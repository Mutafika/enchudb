//! HimoStore — 紐1本分のストレージ。
//!
//! Column（ソースオブトゥルース）+ LockFreeCylinder（検索キャッシュ、lock-free）。
//!
//! ぶら下げる → Column に書く + Cylinder に append
//! 引く       → Cylinder の raw を Column verify で filter（append-only なら skip）
//!
//! #95: 旧 `RwLock<BucketCylinder>` は read↔write が相互排他で、 長い read が write を
//! stall させた。 `LockFreeCylinder` に置換し read を完全 lock-free 化。 削除/更新は
//! Cylinder を触らず（append-only）、 stale は read 側の Column verify で落とす
//! （lazy / conditional verify）。
//!
//! ## Ref の紐の円柱の鍵は場所 (#899)
//!
//! #731 (PR #885) で Ref の cell は 世代 | 場所 (`世代 << S | 場所`、 `S` は DB の場所の bit) を持つ。 値をそのまま鍵にすると、
//! 使い回した行 (世代 > 0) を指す ref の値は 2^S 以上 = 円柱の dense の窓 (#463) の外の sparse に入り、 会社ごとの逆引きが
//! 7.8 倍、 ref の書き換えが 4〜9 倍遅かった。 そこで世代を持つ DB (`S` が立った後) の Ref の紐は:
//!
//! - 円柱の鍵 = 場所 (値 & (2^S − 1))。 dense の窓は世代 0 と同じ所 (指す先の表の eid の始まりから)
//! - entry (bucket / run の u32) = `値の世代 << S | entity` (entity = 列の添字 < 2^S)。 世代 0 の値は鍵 = 値、 entry = entity
//!   で、 世代を持たない DB / 使い回しの無い所は今までと 1 bit も変わらない
//! - 値 v を引く読み ([`pull`](HimoStore::pull)): 鍵 v & mask の bucket を写し、 entry の世代が v の世代のものだけを残して
//!   世代を外す (Column を読まない。 前の世代を指したままの ref と今の世代を指す ref が同じ bucket に混ざっても分かれる)。
//!   古い entry の確かめ (Column) は今まで通り値ちょうどで
//! - 場所を指す全部の世代 (上へ伝える道、 `pull_slot_into`) は bucket 1 つ (前は世代ごとに引いていた)
//! - 古い entry の扱い (`note_stale` / 詰め直しの残す判定) は entry ごとに 「置いた時の値」 (鍵 | entry の世代) で照らす。 同じ
//!   場所の中で世代だけが変わる書き換えも、 古い entry を古くして新しい entry を足す (鍵は同じ)
//! - 位置の印 (#578) は世代 0 の entry だけが位置を持つ (世代 > 0 の entry を足したら entity の位置を忘れる = その bucket の読みは
//!   古い entry を Column で確かめる)
//! - 値の範囲・値の順の読み (`walk_values` / `count_range` / `pull_range*`) と値の一覧 (`unique_values` / `unique_count`) は、
//!   鍵が値の順でないので、 世代 > 0 の entry を置いたことがある紐 (`has_gen`) では列をなめる (Ref の値は entity の番号 =
//!   辞書の鍵で、 範囲・順に意味が無い。 schema は Ref の列で並べるのを断る)
//! - 世代 > 0 の entry を置く書き手は、 置く前に場所の印 (`gen_slots`) と紐の印 (`has_gen`) を立てる。 読み手は bucket を読んだ
//!   **後で** 印を見る (見えた entry を置いた書き手の印は見える)。 数だけを読む `slice_len` は bucket の live を Acquire で読み
//!   (書き手の live の store は Release、 `AppendBucket::live_inc`)、 世代 0 の値で場所の印が無ければ live をそのまま使う (使い回した
//!   場所だけ引いて数える、 PR #907 の読み直し D)
//! - 読み手は場所の bit を写した **後で** 読み直し、 変わっていれば (0 → S) 新しい bit で読み直す (`with_ref_bits`、 読み直し B)。
//!   u32 を越える値は Ref の cell に無い = 空 (`ref_key`、 読み直し A)
//! - 世代を持つ前に、 移った後に場所で切ると別の値になる値 (自分の entity でない値、 2^下限 以上) を円柱に置いた紐は、 開き直すまで
//!   鍵を値のままにする (`ref_mode`、 読み直し C)

use crossbeam_epoch::{self as epoch, Guard};
use parking_lot::{Mutex, MutexGuard};
use std::ops::ControlFlow;
use std::sync::{Arc, OnceLock};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicU8, AtomicUsize, Ordering};

use crate::column::Column;
use crate::lockfree_cylinder::{LockFreeCylinder, Part};
use crate::region::Region;
use crate::value_locks::{HeldAll, ValueLocks};
use crate::write_gate::{IntentGate, IntentHold, IntentPass, WriteGate};

/// column region の取得元 (request23 D2)。
///
/// v10 の DB では himo 1 本 = file 1 本なので、 open 時に全 himo の column を作ると
/// 「そのコマンドが触らない himo」 の分まで `open(2)` + `mmap` を払う。 コード索引の CLI (1 コマンド 1 process) の
/// 実測では 1 コマンドが触る himo は 48 本中 2〜13 本だった。 そこで column を
/// **最初に触ったときに** 組み立てる。
///
/// segment の存在と長さは `SegmentSet::open` が stat で確かめているので、 遅らせても
/// 「欠けた DB を黙って開く」 ことにはならない。
#[cfg(not(target_arch = "wasm32"))]
struct LazyCol {
    set: std::sync::Arc<crate::segments::SegmentSet>,
    kind: crate::segments::SegmentKind,
    /// header が届いていない列を組む時の形 (`Column::load_or_unwritten`)
    max_entities: u32,
    padded: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ValueType {
    /// 共有タグ — Vocabulary を引く (dedupe あり)。複数 entity が同じ tag を共有する hub。
    Tag = 0,
    /// タグなし — u32 をそのまま値として扱う。inline 数値・eid 等。
    Number = 1,
    /// 他 entity への参照 — u32 を eid として扱う。engine は素通しするだけ、FK 制約は schema 層。
    Ref = 2,
    /// 終端タグ — FreeStore を引く (dedupe なし)。1 entity しか繋がらない葉ノード。
    Leaf = 3,
    /// 64 bit の数値 — cell 8B、 値は u64 (`u64::MAX` は空の印で使えない)。 FILE_VERSION 11。
    Number64 = 4,
}

impl ValueType {
    pub fn from_byte(b: u8) -> Self {
        match b {
            0 => Self::Tag,
            2 => Self::Ref,
            3 => Self::Leaf,
            4 => Self::Number64,
            _ => Self::Number,
        }
    }

    /// cell の byte 数 (4 / 8)。
    pub fn width(self) -> u32 {
        match self {
            Self::Number64 => 8,
            _ => 4,
        }
    }

    /// 書ける値の上限 (含む)。 cell には値 + 1 を置く (0 = 未設定) ので幅の最大値は使えない。
    pub fn max_value(self) -> u64 {
        match self {
            Self::Number64 => u64::MAX - 1,
            _ => u32::MAX as u64 - 1,
        }
    }
}

/// tie 系の値の入口。 u8 / u16 / u32 / u64 / usize と、 負でない i32 / i64 / isize を受ける (負の数は
/// `None` = 書かない)。 i32 に実装してあるので数値リテラル (型推論で i32) もそのまま渡せる。 列の幅に
/// 入るか (u32 の列は `u32::MAX` 未満、 64 bit 列は `u64::MAX` 未満) は書く側 (engine) が確かめる。
pub trait CellValue: Copy {
    fn cell_value(self) -> Option<u64>;
}

macro_rules! cell_value_unsigned {
    ($($t:ty),*) => { $(impl CellValue for $t { #[inline] fn cell_value(self) -> Option<u64> { Some(self as u64) } })* };
}
macro_rules! cell_value_signed {
    ($($t:ty),*) => { $(impl CellValue for $t { #[inline] fn cell_value(self) -> Option<u64> { u64::try_from(self).ok() } })* };
}
cell_value_unsigned!(u8, u16, u32, u64, usize);
cell_value_signed!(i32, i64, isize);

// #95 並行性:
//   LockFreeCylinder 自体は「同時に 1 writer」を要求する。 write の呼び出し元は
//   1 本ではない — consumer thread (tie_async) に加えて、 **同期 tie API
//   (`tie_to_by_id` 系、 schema `RowBuilder::commit` の経路) は任意の user thread が
//   &self で直接呼ぶ**。 master ではこれを RwLock の write lock が直列化していた。
//   よって:
//   - set/remove/restore は per-himo `write_lock` で直列化（多 thread 呼び出し可、
//     master の write 直列度と同一。 himo が違えば並列）
//   - pull/slice_len は lock-free read（epoch）。 read は write を一切待たない
//     （write_lock は writer 同士のみ、 reader は一切触らない = #95 の目的は維持）
//   Column の write も write_lock 下に入る（get_value→set の read-modify-write が
//   atomic になる）。 pull の verify は Column を直読みするが、 これは #95 とは
//   別の既知の無同期読みで別 issue（#100 と同時に設計）。
//
//   2026-10-11: cylinder を組んでいない紐の set / remove は write_lock を取らず、 門
//   (`write_gate::WriteGate`) を通って Column だけを書く (同じ cell の書き手どうしは
//   engine の行の lock で並ぶ)。 write_lock を barrier に使う側 (lazy build、 並びの
//   索引の構築、 購読の登録) は lock を取った後で門を閉じ、 中の書き手が出るのを待つ。
//   組んだ後の set / remove は、 古い値と新しい値が配列の中なら値ごとの鍵 (`value_locks`、
//   bucket の書き手 1 本) だけを取る。 sparse に触る書き手と配列を伸ばす書き手は write_lock
//   も取る (伸ばすなら全部の鍵も)。 barrier は組んだ紐なら全部の鍵も取る。

/// test 用の割り込み点: 名前の一致した 1 回だけ、 登録した処理をこの thread で走らせる (`lockfree_cylinder` と同じ形)。
/// 門の中の書き手と、 門を閉じる側の窓を、 thread の運に頼らず踏むため。 test 以外では何もしない。
#[cfg(test)]
pub(crate) mod hook {
    use std::cell::RefCell;

    type Hook = (&'static str, Box<dyn FnOnce()>);

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    pub fn set(at: &'static str, f: impl FnOnce() + 'static) {
        HOOK.with(|h| *h.borrow_mut() = Some((at, Box::new(f))));
    }

    pub fn at(name: &'static str) {
        let hit = HOOK.with(|h| {
            let mut h = h.borrow_mut();
            if h.as_ref().is_some_and(|(at, _)| *at == name) { h.take() } else { None }
        });
        if let Some((_, f)) = hit {
            f();
        }
    }
}

#[cfg(not(test))]
mod hook {
    #[inline(always)]
    pub fn at(_: &'static str) {}
}

/// incremental compaction (request12 P2) の trigger: これ未満の bucket は
/// 組み直さない (小 bucket は verify の方が安い)。stale 率 (len-live)/len >= 1/2
/// と併用。閾値は churn_read ベンチで調整。
const COMPACT_MIN_LEN: usize = 64;

/// 読み手の詰め直し (`HimoStore::compact_if_reread`) を、 書き込みの無い照らしの 2 回目からする bucket の長さ (これより短い bucket
/// は 3 回目から)。 詰め直しには長さによらない手間 (新しい置き場の確保と、 古い置き場の epoch の後始末) があり、 長い bucket では照らす
/// 読み 1 回に比べて小さいので、 2 回目で詰め直してその後読まれなくても損は小さい。 短い bucket では照らす読みの 2 倍ほどかかる
/// ので、 読み直しが続くと分かるまで待つ (dbq の churn の後、 1 万件の bucket の範囲 10% の find は 2 回目からで static の速さ
/// (3 回目からだと 40 本のうち前半が照らしたまま)、 100 件の bucket の範囲 0.1% の find は 2 回目からだと 6〜13% 遅い)。
const REREAD_EARLY_LEN: usize = 1024;

/// #1076: 円柱を組む値段 ÷ 列をなめる値段 (どちらも 1 行あたり)。 組んでいない紐の等値の読み (`pull` 系・`slice_len`・AND) は
/// 組まずに列をなめて答え、 なめた cell の数の合計が 「列の長さ × これ」 に届いたら組む (スキーレンタル: 組んだ後の読みの手間を
/// 0 と見ても、 どの回数で読みが止まっても手間は 「最初から組む」 の高々 2 倍。 1 回で捨てる process は組まない)。
/// 測った 組む ÷ なめる (x86 VM、 7 万〜1000 万行) は Number ≈19・Tag ≈40・Ref ≈54 で、 最小に余裕を持たせた値 (最悪は 1 + 12/19 ≈ 1.63 倍)。
/// 測り方は `examples/issue1076_cold_scan_bench.rs`。
#[doc(hidden)]
pub const COLD_SCAN_BUILD_RATIO: u64 = 12;

/// #1076: 列の cell の atomic な読み手 (幅で分ける。 なめる loop の外で 1 回決める)。
enum Cells<'a> {
    W4(&'a [std::sync::atomic::AtomicU32]),
    W8(&'a [AtomicU64]),
}

impl<'a> Cells<'a> {
    #[inline]
    fn of(col: &'a Column) -> Self {
        if col.value_size == 8 { Cells::W8(col.cells_atomic_u64()) } else { Cells::W4(col.cells_atomic_u32()) }
    }

    #[inline]
    fn len(&self) -> usize {
        match self {
            Cells::W4(c) => c.len(),
            Cells::W8(c) => c.len(),
        }
    }

    /// cell `i` の stored 形式 (0 = 未設定) を Acquire で (`stored_sync` と同じ読み)。
    #[inline(always)]
    fn get(&self, i: usize) -> u64 {
        match self {
            Cells::W4(c) => u64::from(c[i].load(Ordering::Acquire)),
            Cells::W8(c) => c[i].load(Ordering::Acquire),
        }
    }

    /// stored 形式がちょうど `want` の cell の添字を `out` の後ろに eid の順に足す。
    fn eq_into(&self, want: u64, out: &mut Vec<u32>) {
        match self {
            Cells::W4(c) => {
                let Ok(w) = u32::try_from(want) else { return };
                out.extend(c.iter().enumerate().filter(|(_, x)| x.load(Ordering::Acquire) == w).map(|(i, _)| i as u32));
            }
            Cells::W8(c) => {
                out.extend(c.iter().enumerate().filter(|(_, x)| x.load(Ordering::Acquire) == want).map(|(i, _)| i as u32));
            }
        }
    }

    /// stored 形式がちょうど `want` の cell の数。
    fn eq_count(&self, want: u64) -> usize {
        match self {
            Cells::W4(c) => {
                let Ok(w) = u32::try_from(want) else { return 0 };
                c.iter().filter(|x| x.load(Ordering::Acquire) == w).count()
            }
            Cells::W8(c) => c.iter().filter(|x| x.load(Ordering::Acquire) == want).count(),
        }
    }
}

/// #1076: 組んでいない紐の AND (同じ entity の等値の条件 `(紐, 値)` の並び) を、 全部の紐の列を 1 回のなめで同時に見て答える
/// (fused scan)。 eid の昇順。 組んだ紐が条件にある時、 または組む時に届いた紐がある時 (その紐は組む) は `None` (呼び手は組んだ
/// 紐の中で最小の件数の値を軸にし、 組んでいない紐は照らした件数を数える、 `HimoStore::charge_cold_checks`)。 なめた cell の数を
/// 各紐に足す。 条件が 1 つも無ければ `None`。
/// `take` が false を返したらその場で止める。索引を組む判断は全件読む時と同じ。
pub(crate) fn scan_and_cold_while(conds: &[(&HimoStore, u64)], mut take: impl FnMut(u32) -> bool) -> Option<()> {
    if conds.is_empty() {
        return None;
    }
    // 組んだ紐があれば軸はそれ (組んでいない紐はなめずに照らすだけ。 照らした分は呼び手が数える)
    if conds.iter().any(|&(h, _)| h.cyl_built.load(Ordering::Acquire)) {
        return None;
    }
    // 全部の列をなめる: なめると組む値段に届く紐はここで組む (呼び手はそれを軸にする)
    let mut built = false;
    for &(h, _) in conds {
        if !h.cold_budget_left() {
            h.ensure_cylinder_built();
            built = true;
        }
    }
    if built {
        return None;
    }
    // よくある 2 列の AND は、列の幅・長さ・値を外で 1 回だけ解決し、
    // 行ごとに可変長の条件の配列をたどらない。数え方は下の多列の道と同じ。
    if let [(a, x), (b, y)] = *conds {
        let (Some(x), Some(y)) = (x.checked_add(1), y.checked_add(1)) else { return Some(()) };
        let (left, right) = (Cells::of(a.col()), Cells::of(b.col()));
        let n = left.len().min(right.len());
        a.scanned.fetch_add(n as u64, Ordering::Relaxed);
        b.scanned.fetch_add(n as u64, Ordering::Relaxed);
        hook::at("fused_scan");
        for i in 0..n {
            if left.get(i) == x && right.get(i) == y && !take(i as u32) {
                break;
            }
        }
        return Some(());
    }
    let mut want = Vec::with_capacity(conds.len());
    for &(_, v) in conds {
        // 列に書けない値 (stored 形式が溢れる) はどの cell も持たない
        let Some(w) = v.checked_add(1) else { return Some(()) };
        want.push(w);
    }
    let cells: Vec<Cells<'_>> = conds.iter().map(|&(h, _)| Cells::of(h.col())).collect();
    // 列の長さより先の行はその紐の値を持たない = どの条件も満たさない
    let n = cells.iter().map(Cells::len).min().unwrap_or(0);
    for &(h, _) in conds {
        h.scanned.fetch_add(n as u64, Ordering::Relaxed);
    }
    hook::at("fused_scan");
    let (first, rest) = cells.split_first().expect("conds is not empty");
    let (w0, wrest) = want.split_first().expect("conds is not empty");
    for i in 0..n {
        if first.get(i) == *w0 && rest.iter().zip(wrest).all(|(c, &w)| c.get(i) == w) && !take(i as u32) {
            break;
        }
    }
    Some(())
}

pub struct HimoStore {
    /// `load_lazy` で作った store では最初の `col()` まで空 (request23 D2)。
    /// `init` / `load` は構築時に埋まる。
    col: OnceLock<Column>,
    #[cfg(not(target_arch = "wasm32"))]
    lazy: Option<LazyCol>,
    cyl: LockFreeCylinder,
    pub value_type: ValueType,
    /// 初期 bucket サイズのヒント。0 は「ヒントなし、必要時に拡張」。値の上限ではない。
    pub max_values: u32,
    /// cylinder が column から populate 済みか。lazy rebuild 用。
    /// `init`（新規 DB）も `load`（既存 DB）も **false で開始**し、 組む読み (範囲などは最初に引かれた時、 等値の読みは
    /// 列を [`COLD_SCAN_BUILD_RATIO`] 回分なめた後、 #1076) の `ensure_cylinder_built` が立てる。 #270 以降このフラグは「組み済みか」と
    /// **「以後この索引を維持するか」** を兼ねる (= writer の gate、 `cyl_live` 参照)。
    cyl_built: AtomicBool,
    /// cylinder を組む時の dense の窓の始まり ([`LockFreeCylinder::set_low_base`])。 ref の紐は指す先の表の eid の
    /// 始まり (engine が表の定義から置く、 [`set_dense_base_hint`](Self::set_dense_base_hint))。 組んだ後に変えても
    /// 効かない (組み直すまで今の窓のまま)。
    dense_base_hint: AtomicU64,
    /// writer 直列化 lock。 lazy build と restore と、 sparse に触る / 配列を伸ばす set / remove が取る。
    /// reader (pull 系) は一切取らない。 同期 tie / schema commit の多 thread
    /// 呼び出しを master (RwLock write) と同じ直列度で安全にする（#96 レビュー発覚分）。
    /// cylinder を組む前の set / remove は取らずに `gate` を通り、 組んだ後の配列の中の値の
    /// set / remove は取らずに値の鍵 (`vlocks`) を取る。
    write_lock: Mutex<()>,
    /// cylinder を組んでいない間の書き手の門 ([`WriteGate`])。 開いている = 組んでいない。 組む時に
    /// (write_lock の下で) 閉じて、 以後は開けない。 barrier ([`HimoStore::write_guard`]) は閉じて開け直す。
    gate: WriteGate,
    /// cylinder を組んだ後の書き手の値ごとの鍵 ([`ValueLocks`])。 組む時 (`cyl_built` を立てる前) に作る。
    vlocks: OnceLock<ValueLocks>,
    /// 値のある cell の数 ([`PresentCount`])。 `init` は 0 から、 `load` / `load_lazy` は最初に引かれた時に数える。
    present: PresentCount,
    /// 位置の印を持つと宣言されたか ([`declare_marks`](Self::declare_marks)、 engine の `MRK1`)。 円柱を組む時に見る。
    marks: AtomicBool,
    /// WAL に積んで本体に当てる自分の書き込みが積む前に通る門 ([`IntentGate`])。 この紐を長く止める側 (円柱を組む、 `write_guard`)
    /// は `write_lock` を取る前に閉じる。
    intent: IntentGate,
    /// #899: Ref の紐の世代 (engine の `Generations`。 engine が Ref の紐にだけ付ける、 [`attach_generations`](Self::attach_generations))。
    /// 場所の bit が立った後は円柱の鍵を場所にし、 entry に値の世代を載せる (module doc)。 付いていない紐 / 世代を持たない DB は値を
    /// そのまま鍵にする。
    gens: OnceLock<Arc<crate::generation::Generations>>,
    /// #899: 円柱に世代 > 0 の entry を置いたことがあるか (一度立てたら下ろさない)。 置く書き手が置く前に立て、 読み手は bucket を
    /// 読んだ後で見る。 立っていなければ entry は全部世代 0 (= entity そのもの) で、 鍵は値の順。
    has_gen: AtomicBool,
    /// #899: 世代 > 0 の entry を置いたことのある場所 (鍵) の bit ([`GenSlots`]、 最初の世代 > 0 の entry を置く時に作る)。
    /// 数の読み (`slice_len`) は、 印の無い場所の世代 0 の値なら bucket の live をそのまま使う (使い回した場所が 1 つでもあると
    /// 紐の全部の数の読みが bucket を引いていた、 PR #907 の読み直し D)。
    gen_slots: OnceLock<GenSlots>,
    /// #899: Ref の紐の円柱の鍵の決め方 (`REF_KEY_*`)。 DB が世代を持った後、 最初に場所の bit を読む読み手 / 書き手が決め、 開き直す
    /// まで変えない。 世代を持つ前 (bit 0) の間に、 移った後に場所で切ると別の値になりうる値 (他の peer の eid を指す ref など、
    /// 自分の entity でない値) を円柱に置いた紐は、 置く前に 「値を鍵」 に決める ([`put_bits`](HimoStore::put_bits)): その entry は
    /// 鍵 = 値で置いてあるので、 移った後に場所を鍵にすると引けない / 外す時に別の bucket の数を減らす (PR #907 の読み直し C)。
    ref_mode: AtomicU8,
    /// #1076: 円柱を組まずに等値の読みに答えるためになめた cell の数の合計 ([`scan_cold`](HimoStore::scan_cold))。 組む値段
    /// (列の長さ × [`COLD_SCAN_BUILD_RATIO`]) に届いたら組む。
    scanned: AtomicU64,
}

/// 円柱の鍵をまだ決めていない (DB が世代を持つ前、 または持った後にまだ誰も読んでいない)。
const REF_KEY_UNDECIDED: u8 = 0;
/// 鍵 = 場所、 entry = 世代 << S | entity。
const REF_KEY_SLOT: u8 = 1;
/// 鍵 = 値 (世代を持たない時と同じ。 世代 > 0 の値は窓の外 = sparse)。
const REF_KEY_VALUE: u8 = 2;

/// #899: 世代 > 0 の entry を置いたことのある場所の bit。 場所 32768 個 (4 KiB) ごとの page で、 触った page だけを確保する。
/// 立てるだけで下ろさない (詰め直しで世代 > 0 の entry が消えても立ったまま = 数の読みが bucket を引くだけ)。 書き手は entry を
/// 置く **前** に立て、 読み手は bucket (の live) を読んだ **後** で見る (`has_gen` と同じ約束)。
struct GenSlots {
    pages: Box<[OnceLock<Box<[AtomicU64; GEN_PAGE_WORDS]>>]>,
}

const GEN_PAGE_WORDS: usize = 512;
const GEN_PAGE_SHIFT: u32 = 15; // 512 語 × 64 bit = 2^15 場所

impl GenSlots {
    fn new(bits: u32) -> Self {
        let n = ((1u64 << bits) >> GEN_PAGE_SHIFT).max(1) as usize;
        GenSlots { pages: (0..n).map(|_| OnceLock::new()).collect() }
    }

    #[inline]
    fn set(&self, slot: u64) {
        let Some(p) = self.pages.get((slot >> GEN_PAGE_SHIFT) as usize) else { return };
        let page = p.get_or_init(|| Box::new([const { AtomicU64::new(0) }; GEN_PAGE_WORDS]));
        let w = &page[(slot as usize >> 6) & (GEN_PAGE_WORDS - 1)];
        let bit = 1u64 << (slot & 63);
        if w.load(Ordering::Acquire) & bit == 0 {
            w.fetch_or(bit, Ordering::Release);
        }
    }

    /// 立っているか (表の外の場所は立っていると答える)。
    #[inline]
    fn get(&self, slot: u64) -> bool {
        let Some(p) = self.pages.get((slot >> GEN_PAGE_SHIFT) as usize) else { return true };
        p.get().is_some_and(|page| page[(slot as usize >> 6) & (GEN_PAGE_WORDS - 1)].load(Ordering::Acquire) >> (slot & 63) & 1 != 0)
    }
}

/// #899: 値 `value` を引く時の円柱の鍵。 `bits` = 場所の bit (0 = 値をそのまま鍵に)。 世代を持つ時、 u32 を越える値は Ref の
/// cell に無い (どの entry も答えない) ので `None` (場所の bit で切ると、 別の値の場所の bucket を読む、 PR #907 の読み直し A)。
#[inline(always)]
fn ref_key(bits: u32, value: u64) -> Option<u64> {
    if bits == 0 {
        return Some(value);
    }
    (value <= u64::from(u32::MAX)).then(|| value & ((1u64 << bits) - 1))
}

/// #899: 値 `value` の entity `eid` の、 円柱の (鍵, entry)。 `bits` = 場所の bit (0 = 世代を持たない = 値をそのまま鍵に)。
/// 世代を持つ時は 鍵 = 場所、 entry = 値の世代 << bits | eid。
#[inline(always)]
fn ref_entry(bits: u32, eid: u32, value: u64) -> (u64, u32) {
    if bits == 0 {
        return (value, eid);
    }
    let mask = (1u64 << bits) - 1;
    debug_assert!(u64::from(eid) <= mask, "entity {eid} does not fit in {bits} slot bits");
    debug_assert!(value <= u64::from(u32::MAX), "Ref value {value} is wider than u32");
    (value & mask, (value & !mask) as u32 | eid)
}

/// #899: 鍵 `key` の bucket / run の entry `raw` → (entity, その entry を置いた時の値)。 [`ref_entry`] の逆。
#[inline(always)]
fn ref_unpack(bits: u32, raw: u32, key: u64) -> (u32, u64) {
    if bits == 0 {
        return (raw, key);
    }
    let mask = (1u32 << bits) - 1;
    (raw & mask, key | u64::from(raw & !mask))
}

/// 古い entry のある bucket (値 `value`) の eid の列 `eids` から、 今の値がちょうど `value` の entity を 1 回ずつ `out` に足す。
/// 頭の昇順 (広義) の長さは読む時に探す ([`sorted_prefix_len`](crate::append_bucket::sorted_prefix_len)、 昇順の塊は 256 個ごとに
/// 飛ぶので、 entry ごとの確かめの読みより軽い。 書き手は持たない、 #558)。 同じ entity が 2 つ以上あるのは往復した時だけで、
/// 頭の中では隣り合い (昇順)、 頭の後ろの分は頭か後ろのどこかにもう 1 つある。 頭は確かめて隣の重複を落とすだけ (並べない)。
/// 後ろは確かめた分を並べ、 隣の重複と、 頭に入れたものを落とす (頭は昇順なので、 並べた後ろの順に跳びながら探す)。 足した分の順:
/// 頭の分 (昇順) の後ろに後ろの分 (昇順)。
fn push_live_once(col: &Column, value: u64, eids: &[u32], out: &mut Vec<u32>) {
    let head = crate::append_bucket::sorted_prefix_len(eids);
    let want = value + 1;
    let start = out.len();
    let mut last = None;
    for &e in &eids[..head] {
        if last != Some(e) && stored_at(col, e) == want {
            out.push(e);
            last = Some(e);
        }
    }
    let mid = out.len();
    out.extend(eids[head..].iter().copied().filter(|&e| stored_at(col, e) == want));
    if out.len() == mid {
        return;
    }
    let (hd, tl) = out[start..].split_at_mut(mid - start);
    tl.sort_unstable();
    let (mut w, mut at, mut prev) = (0, 0, None);
    for r in 0..tl.len() {
        let e = tl[r];
        if prev == Some(e) {
            continue;
        }
        prev = Some(e);
        at = gallop_ge(hd, at, e);
        if at < hd.len() && hd[at] == e {
            continue;
        }
        tl[w] = e;
        w += 1;
    }
    out.truncate(mid + w);
}

/// eid の重複を落とす (残す順は決めない)。 件数が一番大きい eid の 1/256 以上なら eid の bit の印 (一番大きい eid / 8 byte を作り、
/// 1 件ごとに見て付ける。 並べない)、 少なければ並べて隣を落とす (印を作る手間の方が並べより重い)。
fn dedup_eids(v: &mut Vec<u32>) {
    let top = v.iter().copied().max().map_or(0, |m| m as usize + 1);
    if v.len() * 256 >= top {
        let mut seen = vec![0u64; top.div_ceil(64)];
        v.retain(|&e| {
            let (w, b) = (e as usize / 64, 1u64 << (e % 64));
            let fresh = seen[w] & b == 0;
            seen[w] |= b;
            fresh
        });
    } else {
        v.sort_unstable();
        v.dedup();
    }
}

/// 昇順の `s` の `from` 以降で、 `e` 以上の最初の位置 (無ければ `s.len()`)。 1, 2, 4, .. と跳んで越えたら、 その間を二分探索する
/// (近い所にある時は跳ぶ回数だけ)。
fn gallop_ge(s: &[u32], from: usize, e: u32) -> usize {
    let (mut lo, mut at, mut step) = (from, from, 1);
    while at < s.len() && s[at] < e {
        lo = at + 1;
        at += step;
        step <<= 1;
    }
    let hi = at.min(s.len());
    lo + s[lo..hi].partition_point(|&x| x < e)
}

/// `col.get(eid)` の cell を stored 形式 (0 = 未設定、 N = 値 N-1) で。 列の幅 (4 / 8 byte) はここと
/// `value_at` / `store` だけが見る。
///
/// `col()` が (遅延解決のため) atomic load になったので、 **要素ごとに `self.col()` を
/// 呼ぶとループ外に巻き上げられない**。 hot loop は `let col = self.col();` を 1 回だけ
/// 取って、 この free 関数に渡すこと (request23 D2 の計測で 負荷 harness の phase2_chaos が
/// 82.6s → 91.7s になった原因がこれだった)。
#[inline(always)]
fn stored_at(col: &Column, eid: u32) -> u64 {
    let b = col.get(eid);
    if col.value_size == 8 {
        u64::from_le_bytes(b.try_into().unwrap())
    } else {
        u32::from_le_bytes(b.try_into().unwrap()) as u64
    }
}

/// `stored_at` の atomic な読み (Acquire load)。 組んだ紐の書き手の照合 (詰め直しと配列を伸ばす時の `keep`) で使う:
/// 値の鍵で書く書き手が並んでいる間は、 他の cell を他の書き手が atomic に書いている。 `stored_at` は列全体の `&[u8]`
/// (`Column::get`) を作って読むので、 それと data race になる (Miri が見る。 読み手の `pull` などの同じ読みは前からの
/// 既知の別 issue #100 で、 値の鍵の前の形でも書き手と並ぶと同じ報告になる)。
#[inline(always)]
fn stored_sync(col: &Column, eid: u32) -> u64 {
    if col.value_size == 8 { col.load_u64_acquire(eid) } else { u64::from(col.load_u32_acquire(eid)) }
}

/// 値 `value` の bucket の詰め直しの照らし: `eid` の cell が今 `value` か。 その値の鍵の下で呼ぶ。 読みは Relaxed で足りる:
/// cell を `value` にする書き手も `value` から動かす書き手も同じ鍵を持つので、 その store は鍵の受け渡しで照らしより前に
/// 見えている。 鍵を持つ間に cell を動かす書き手は他の値どうしの間を動かすだけで、 どの値を読んでも答え (`value` でない) は
/// 同じ。 Acquire だと読みが 1 つずつ前の読みを待ち (後の読みを前に出せない)、 後ろに足した分 (eid がばらばら) の cell の
/// 読みが重ならなかった。
#[inline(always)]
fn holds_value(col: &Column, eid: u32, value: u64) -> bool {
    let stored = if col.value_size == 8 { col.load_u64_relaxed(eid) } else { u64::from(col.load_u32_relaxed(eid)) };
    stored == value + 1
}

/// `get_value` の col 受け取り版。
#[inline(always)]
fn value_at(col: &Column, eid: u32) -> Option<u64> {
    if eid >= col.count() {
        return None;
    }
    // #106: Acquire load。 writer の `store_*_release` と対。
    let stored = if col.value_size == 8 { col.load_u64_acquire(eid) } else { col.load_u32_acquire(eid) as u64 };
    if stored == 0 { None } else { Some(stored - 1) }
}

/// cell に stored 形式の値を Release で書く (幅に合わせて)。
#[inline(always)]
fn store_at(col: &Column, eid: u32, stored: u64) {
    if col.value_size == 8 {
        col.store_u64_release(eid, stored);
    } else {
        debug_assert!(stored <= u32::MAX as u64);
        col.store_u32_release(eid, stored as u32);
    }
}

fn ready(col: Column) -> OnceLock<Column> {
    let cell = OnceLock::new();
    let _ = cell.set(col);
    cell
}

/// [`PresentCount`] の塊の数。
const PRESENT_STRIPES: usize = 8;

/// 値のある cell の数 ([`HimoStore::present_count`])。 書き手は 「値無し → 有り」 で 1 足し、 「有り → 無し」 で 1 引く。
/// 足す所は thread ごとに決めた塊 (並んで書く書き手が 1 つの cache line を取り合わない)。 数 = `base` + 塊の和。
///
/// 開いた紐 (`load`) は開いた時の数が分からない (`known` が false)。 最初に引かれた時に書き手を止めて列を数え、
/// `base` = 数 − 塊の和 にする (それまでの書き込みも塊に足してあるので、 以後は足し引きだけで合う)。
struct PresentCount {
    known: AtomicBool,
    base: AtomicI64,
    stripes: [PresentStripe; PRESENT_STRIPES],
}

#[repr(align(128))]
struct PresentStripe(AtomicI64);

impl PresentCount {
    fn new(known: bool) -> Self {
        Self { known: AtomicBool::new(known), base: AtomicI64::new(0), stripes: std::array::from_fn(|_| PresentStripe(AtomicI64::new(0))) }
    }

    /// 書き手が呼ぶ (cell を書いた後、 門・鍵・write_lock の中で。 数える側は書き手を止めてから数える)。
    #[inline(always)]
    fn add(&self, d: i64) {
        self.stripes[present_stripe()].0.fetch_add(d, Ordering::Relaxed);
    }

    fn delta(&self) -> i64 {
        self.stripes.iter().map(|s| s.0.load(Ordering::Relaxed)).sum()
    }

    /// 並んだ書き手の途中で読むと、 先に引いた塊だけが見えて一時的に負になりうるので 0 で止める。
    fn get(&self) -> u64 {
        (self.base.load(Ordering::Relaxed) + self.delta()).max(0) as u64
    }
}

/// この thread が足す [`PresentCount`] の塊 (thread が初めて書いた順に配る)。
#[inline(always)]
fn present_stripe() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static MINE: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
    }
    MINE.with(|m| {
        let s = m.get();
        if s != usize::MAX {
            return s;
        }
        let s = NEXT.fetch_add(1, Ordering::Relaxed) % PRESENT_STRIPES;
        m.set(s);
        s
    })
}

/// 1 つの値の bucket の中の entity を、 置いてある順・重複なしで、 要るなら Column で確かめながら 1 件ずつ出す
/// ([`HimoStore::walk_values`] が渡す)。
///
/// 並べ直さない: 同じ値の中の順は 「置いてある順」 (bucket に足した順。 sparse の値は run ごとの区間をつないだ順)。 eid は辞書の鍵で
/// 順に意味が無い (番号は使い直し・sync で付け替える) ので、 eid の順には並べない。 古い entry が無い bucket は写すだけ。 古い entry の
/// ある bucket は Column で確かめて飛ばし、 行って戻った entity の 2 つ目 (同じ eid が 2 回ある) を出した eid の集合で落とす。 手間は
/// 出した数 + 飛ばした古い entry の数 (古い entry が半分を超えると詰め直すので、 飛ばす数は出した数の高々同じくらい)。
pub(crate) struct BucketIter<'a> {
    raw: &'a [u32],
    at: usize,
    /// 古い印の列 (あれば印の立った entry を飛ばし、 Column で確かめない・集合も使わない)
    marks: Option<&'a [std::sync::atomic::AtomicU64]>,
    /// Column で確かめる時の (列, stored 形式の値 = 値 + 1)。 古い entry の無い bucket は None
    check: Option<(&'a Column, u64)>,
    /// 確かめのある bucket で出した eid (行って戻った entity の 2 つ目を落とす)。 古い entry の無い bucket には重複が無い
    seen: Seen,
}

/// 出した eid の集合。 16 個までは確保の要らない箱で探し、 それを超えたら hash にする (上位 k は k が小さい。 値の種類の多い列は
/// 値 1 つに 1〜2 行で、 値ごとにこの集合を作るので、 確保をしない)。
struct Seen {
    few: [u32; 16],
    n: usize,
    many: Option<std::collections::HashSet<u32>>,
}

impl Seen {
    fn new() -> Self {
        Seen { few: [0; 16], n: 0, many: None }
    }

    /// 初めてなら入れて true。
    #[inline]
    fn insert(&mut self, e: u32) -> bool {
        if let Some(h) = &mut self.many {
            return h.insert(e);
        }
        if self.few[..self.n].contains(&e) {
            return false;
        }
        if self.n < self.few.len() {
            self.few[self.n] = e;
            self.n += 1;
        } else {
            let mut h: std::collections::HashSet<u32> = self.few.iter().copied().collect();
            h.insert(e);
            self.many = Some(h);
        }
        true
    }
}

impl<'a> BucketIter<'a> {
    fn new(raw: &'a [u32], check: Option<(&'a Column, u64)>) -> Self {
        BucketIter { raw, at: 0, marks: None, check, seen: Seen::new() }
    }

    fn marked(raw: &'a [u32], marks: &'a [std::sync::atomic::AtomicU64]) -> Self {
        BucketIter { raw, at: 0, marks: Some(marks), check: None, seen: Seen::new() }
    }
}

impl Iterator for BucketIter<'_> {
    type Item = u32;

    fn next(&mut self) -> Option<u32> {
        while let Some(&e) = self.raw.get(self.at) {
            let i = self.at;
            self.at += 1;
            if let Some(m) = self.marks {
                if (m[i / 64].load(Ordering::Acquire) >> (i % 64)) & 1 != 0 {
                    continue;
                }
                return Some(e);
            }
            if let Some((col, s)) = self.check
                && (stored_at(col, e) != s || !self.seen.insert(e))
            {
                continue;
            }
            return Some(e);
        }
        None
    }
}

// SAFETY: Cylinder の bucket の書き手は値ごとの鍵で 1 本 (組んだ後の書き手、 `value_locks`)、 sparse と配列の差し替えの
// 書き手は write_lock で 1 本 (配列を差し替える書き手は全部の鍵も持つ)、 reader は lock-free（Cylinder は epoch +
// Mutex(sparse)）。 組む前の門の中の書き手は Column の cell (atomic) と count (fetch_max) だけを書く。 Column の read は
// 無同期（既知、 別 issue）。
unsafe impl Sync for HimoStore {}
unsafe impl Send for HimoStore {}

/// 紐の書き手を止めている間持つ ([`HimoStore::write_guard`])。 drop で門を開け直してから、 鍵と write_lock を離す
/// (field の順)。
pub(crate) struct WriteGuard<'a> {
    store: &'a HimoStore,
    /// 組んだ紐なら全部の鍵 (鍵で書く書き手を止める)。
    _all: Option<HeldAll<'a>>,
    _lock: MutexGuard<'a, ()>,
    /// 長く持つ guard (`write_guard`) は、 WAL に積んで当てる書き手の門も閉じている ([`IntentGate`])。 最後に開ける (上の lock と
    /// 鍵を放した後)
    _intent: Option<IntentHold<'a>>,
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        // 持っている間に cylinder を組むことは無い (組む側も write_lock を取る) が、 組んだ後の紐の門は開けない
        if !self.store.cyl_built.load(Ordering::Acquire) {
            self.store.gate.open();
        }
    }
}

impl HimoStore {
    /// `padded` = 列の cell を header から離して置く (#400、 `Column::init`)。
    pub fn init(col_region: Region, ht: ValueType, max_values: u32, max_entities: u32, padded: bool) -> Self {
        let col = Column::init(col_region, ht.width(), max_entities, padded);
        Self {
            col: ready(col),
            #[cfg(not(target_arch = "wasm32"))]
            lazy: None,
            cyl: LockFreeCylinder::new(max_values),
            value_type: ht,
            max_values,
            // 新規 column は空なので「組み済み」で始めてよいが、 **それだと bulk load が
            // 誰も引かない index を育て続ける** (#270: 法令検索の消費側アプリのフルリビルドで 1.5GB /
            // 2,856 万確保)。 false で始めれば writer は cylinder を触らない (`cyl_live`)。
            cyl_built: AtomicBool::new(false),
            dense_base_hint: AtomicU64::new(0),
            write_lock: Mutex::new(()),
            gate: WriteGate::new(),
            vlocks: OnceLock::new(),
            present: PresentCount::new(true),
            marks: AtomicBool::new(false),
            intent: IntentGate::new(),
            gens: OnceLock::new(),
            has_gen: AtomicBool::new(false),
            gen_slots: OnceLock::new(),
            ref_mode: AtomicU8::new(REF_KEY_UNDECIDED),
            scanned: AtomicU64::new(0),
        }
    }

    /// open 時の load。 cylinder は空のまま返し、最初の cyl 触りで
    /// `ensure_cylinder_built` 経由で rebuild する（reopen latency を膨らませないため）。
    /// `max_entities` / `padded` は header が一度も届いていない列を組む時だけ使う (`Column::load_or_unwritten`)。
    /// 列の header が壊れていれば Err (`Column::load_or_unwritten`、 #526)。
    pub fn load(col_region: Region, ht: ValueType, max_values: u32, max_entities: u32, padded: bool) -> Result<Self, String> {
        let col = Column::load_or_unwritten(col_region, ht.width(), max_entities, padded)?;
        Ok(Self {
            col: ready(col),
            #[cfg(not(target_arch = "wasm32"))]
            lazy: None,
            cyl: LockFreeCylinder::new(max_values),
            value_type: ht,
            max_values,
            cyl_built: AtomicBool::new(false),
            dense_base_hint: AtomicU64::new(0),
            write_lock: Mutex::new(()),
            gate: WriteGate::new(),
            vlocks: OnceLock::new(),
            present: PresentCount::new(false),
            marks: AtomicBool::new(false),
            intent: IntentGate::new(),
            gens: OnceLock::new(),
            has_gen: AtomicBool::new(false),
            gen_slots: OnceLock::new(),
            ref_mode: AtomicU8::new(REF_KEY_UNDECIDED),
            scanned: AtomicU64::new(0),
        })
    }

    /// `load` の遅延版 (request23 D2) — column region の mmap を最初の read/write
    /// まで遅らせる。 触られなければ segment file は open すらされない。
    #[cfg(not(target_arch = "wasm32"))]
    pub fn load_lazy(
        set: std::sync::Arc<crate::segments::SegmentSet>,
        kind: crate::segments::SegmentKind,
        ht: ValueType,
        max_values: u32,
        max_entities: u32,
        padded: bool,
    ) -> Self {
        Self {
            col: OnceLock::new(),
            lazy: Some(LazyCol { set, kind, max_entities, padded }),
            cyl: LockFreeCylinder::new(max_values),
            value_type: ht,
            max_values,
            cyl_built: AtomicBool::new(false),
            dense_base_hint: AtomicU64::new(0),
            write_lock: Mutex::new(()),
            gate: WriteGate::new(),
            vlocks: OnceLock::new(),
            present: PresentCount::new(false),
            marks: AtomicBool::new(false),
            intent: IntentGate::new(),
            gens: OnceLock::new(),
            has_gen: AtomicBool::new(false),
            gen_slots: OnceLock::new(),
            ref_mode: AtomicU8::new(REF_KEY_UNDECIDED),
            scanned: AtomicU64::new(0),
        }
    }

    /// `eid` の cell を書けるところまで列を伸ばす。 伸ばせなければ (ディスクの空き不足) false (#316)。
    #[inline]
    pub(crate) fn ensure_room(&self, eid: u32) -> bool {
        let col = self.col();
        col.is_committed_for(eid) || col.ensure_committed_for(eid).is_ok()
    }

    /// column への参照。 遅延 store では初回だけ segment を mmap する。
    #[inline]
    fn col(&self) -> &Column {
        match self.col.get() {
            Some(c) => c,
            #[cfg(not(target_arch = "wasm32"))]
            None => self.col_slow(),
            #[cfg(target_arch = "wasm32")]
            None => unreachable!("HimoStore column is not initialized"),
        }
    }

    /// 列の segment を開いておく (#534)。 書き込みの道 (tie / untie / delete) は列を触る前にこれを呼び、 開けなければ
    /// 何も変えずに書き込みを断る。 [`col`](Self::col) は開けないと panic する (読みの API は `Result` を持たないので、
    /// 握ると 「値が無い」 という間違った答えになる)。 失敗した時は列を組まない (次に触った時にまた開いてみる)。
    pub(crate) fn ensure_loaded(&self) -> std::io::Result<()> {
        if self.col.get().is_some() {
            return Ok(());
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            let lazy = self.lazy.as_ref().expect("HimoStore column is neither loaded nor lazy");
            let region = lazy.set.try_region(lazy.kind)?;
            let built = Column::load_or_unwritten(region, self.value_type.width(), lazy.max_entities, lazy.padded)
                .unwrap_or_else(|e| panic!("himo column segment {:?}: {e}", lazy.kind));
            // 競合して先に組まれていたら、 こちらは捨てる (header を読んだだけで副作用は無い)
            let _ = self.col.set(built);
        }
        Ok(())
    }

    /// 遅延 column の初回組み立て。 競合しても `OnceLock` が 1 本に絞る
    /// (負けた側の `Column::load` は header を読むだけで副作用が無い)。
    #[cold]
    #[cfg(not(target_arch = "wasm32"))]
    fn col_slow(&self) -> &Column {
        let lazy = self
            .lazy
            .as_ref()
            .expect("HimoStore column is neither loaded nor lazy");
        self.col.get_or_init(|| {
            // directory の DB は列を最初に触る時に読むので、 開く時に Err にできない (#526): 壊れた header は panic で止める
            // (そのまま組むと、 幅の合わない cell を読む所で意味の分からない panic になる)
            Column::load_or_unwritten(lazy.set.region(lazy.kind), self.value_type.width(), lazy.max_entities, lazy.padded)
                .unwrap_or_else(|e| panic!("himo column segment {:?}: {e}", lazy.kind))
        })
    }

    /// cylinder を組む時の dense の窓の始まりを置く (ref の紐 = 指す先の表の eid の始まり)。 組んだ後は効かない。
    pub fn set_dense_base_hint(&self, base: u64) {
        self.dense_base_hint.store(base, Ordering::Relaxed);
    }

    /// #899: Ref の紐に DB の世代を付ける (engine が Ref の紐を開く / 作る時に 1 回)。 場所の bit が立った後 (v15) は円柱の鍵を
    /// 場所にする (module doc)。 bit が立つ前に組んだ円柱もそのまま使える (その間の値は全部世代 0 = 鍵 = 値)。
    pub(crate) fn attach_generations(&self, gens: Arc<crate::generation::Generations>) {
        debug_assert_eq!(self.value_type, ValueType::Ref, "attach_generations: Ref の紐だけ");
        let _ = self.gens.set(gens);
    }

    /// #899: 円柱の鍵を場所にする時の場所の bit (0 = 値をそのまま鍵にする: Ref でない紐・世代を持たない DB・値を鍵に決めた紐)。
    /// bit は 0 → S に高々 1 回だけ変わる。 変わる前に置いた値は、 値を鍵に決めた紐 (`ref_mode`) でなければ全部場所の bit の中
    /// (世代 0) なので、 どちらで読んでも鍵と entry は同じ。
    #[inline(always)]
    fn ref_bits(&self) -> u32 {
        let Some(g) = self.gens.get() else { return 0 };
        let b = g.bits();
        if !(1..=31).contains(&b) {
            return 0;
        }
        match self.ref_mode.load(Ordering::Acquire) {
            REF_KEY_SLOT => b,
            REF_KEY_VALUE => 0,
            _ => match self.ref_mode.compare_exchange(REF_KEY_UNDECIDED, REF_KEY_SLOT, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) | Err(REF_KEY_SLOT) => b,
                Err(_) => 0,
            },
        }
    }

    /// #899: 値 `value` の entry を円柱に置く書き手 (と組む側) の場所の bit。 世代を持つ前 (0) に、 移った後に場所で切ると別の値に
    /// なりうる値 (2^下限 以上、 `Generations::floor_bits`。 自分の entity の値は必ず下限の中) を置くなら、 置く前に紐を 「値を鍵」 に
    /// 決める。 移った後の読み手が先に 「場所を鍵」 に決めていたら、 その bit で置く (CAS が SLOT を読んだ = 決めた側が読んだ S は
    /// 見える)。
    #[inline(always)]
    fn put_bits(&self, value: u64) -> u32 {
        let bits = self.ref_bits();
        if bits != 0 {
            return bits;
        }
        let Some(g) = self.gens.get() else { return 0 };
        if value >> g.floor_bits() == 0 {
            return 0;
        }
        match self.ref_mode.compare_exchange(REF_KEY_UNDECIDED, REF_KEY_VALUE, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) | Err(REF_KEY_VALUE) => 0,
            Err(_) => self.ref_bits(),
        }
    }

    /// #899: 世代 > 0 の entry を鍵 (場所) `key` の bucket / run に置く前に印を立てる (場所の印 → 紐の印の順。 読み手は紐の印を
    /// 見てから場所の印を見る)。
    #[inline(always)]
    fn note_gen_entry(&self, bits: u32, key: u64) {
        self.gen_slots.get_or_init(|| GenSlots::new(bits)).set(key);
        if !self.has_gen.load(Ordering::Acquire) {
            self.has_gen.store(true, Ordering::Release);
        }
    }

    /// #899: 場所 `slot` の bucket / run に世代 > 0 の entry を置いたことがあるか (無ければ entry は全部世代 0 = entity そのもの)。
    /// bucket (の live) を読んだ **後** で呼ぶ (読んだ entry を置いた書き手の印は見える)。
    #[inline]
    fn slot_has_gen(&self, slot: u64) -> bool {
        self.has_gen.load(Ordering::Acquire) && self.gen_slots.get().is_none_or(|t| t.get(slot))
    }

    /// #899: 場所の bit を読んで `f(bits)` を呼び、 呼んだ後で読み直して違えば (0 → S に移った) 新しい bit で呼び直す (PR #907 の
    /// 読み直し B: 移る前の bit で鍵を決めて写した bucket に、 移った後の書き手が世代 > 0 の entry を置いていると、 entry を entity
    /// と読む)。 写した entry を置いた書き手は `S` を見ている (書き手が bit を読む → bucket に置く (Release) → 読み手が写す
    /// (Acquire) → 読み手が bit を読む、 の読み読みの整合) ので、 写した後の読みが 0 なら写した entry は全部世代 0。 bit は 0 → S に
    /// 高々 1 回しか変わらない (0 でない bit は変わらない = 読み直さない) ので、 呼び直しは高々 1 回。
    #[inline(always)]
    fn with_ref_bits<R>(&self, mut f: impl FnMut(u32) -> R) -> R {
        let mut bits = self.ref_bits();
        loop {
            hook::at("ref_bits_read");
            let r = f(bits);
            if bits != 0 {
                return r;
            }
            bits = self.ref_bits();
            if bits == 0 {
                return r;
            }
        }
    }

    /// #899: 鍵が値の順でない読み (値の範囲・値の一覧) を列をなめる道に回すか (世代 > 0 の entry を置いたことのある Ref の紐)。
    #[inline]
    fn scan_values(&self) -> bool {
        self.ref_bits() != 0 && self.has_gen.load(Ordering::Acquire)
    }

    /// #899: 値の範囲の読みが `scan_values` を見た後に写した `eids` に、 その後に置かれた最初の世代 > 0 の entry (entity の数
    /// `count` 以上) が混ざっていれば、 それを落とした写し (`Owned`)。 混ざっていなければそのまま。 世代 > 0 の entry を Column の
    /// 添字として読まないため (並んだ書き込みの途中の読み)。 場所の bit は写した後で読む (0 なら写した entry は全部世代 0)。
    fn drop_late_gen<'a>(&self, eids: &'a [u32], count: u32) -> std::borrow::Cow<'a, [u32]> {
        if self.gens.get().is_none() || eids.iter().all(|&e| e < count) {
            return std::borrow::Cow::Borrowed(eids);
        }
        match self.ref_bits() {
            0 => std::borrow::Cow::Borrowed(eids),
            bits => std::borrow::Cow::Owned(eids.iter().copied().filter(|&x| x >> bits == 0).collect()),
        }
    }

    /// #899: 列をなめて、 値が `lo..=hi` の (値, entity) を entity の順に (`scan_values` の紐の値の範囲の読み)。
    fn scan_range(&self, lo: u64, hi: u64) -> Vec<(u64, u32)> {
        hook::at("scan_range");
        let col = self.col();
        (0..col.count())
            .filter_map(|e| {
                let s = stored_at(col, e);
                (s != 0 && lo < s && s - 1 <= hi).then(|| (s - 1, e))
            })
            .collect()
    }

    /// #899: 列をなめて、 値の一覧 (昇順・重複なし)。
    fn scan_unique_values(&self) -> Vec<u64> {
        let col = self.col();
        let mut vals: Vec<u64> = (0..col.count()).filter_map(|e| stored_at(col, e).checked_sub(1)).collect();
        vals.sort_unstable();
        vals.dedup();
        vals
    }

    /// 組んだ cylinder の dense の窓の始まり (診断用。 組む前は 0)。
    pub fn cylinder_low_base(&self) -> u64 {
        self.cyl.low_base()
    }

    /// 組んだ cylinder で値を dense に置いているか (診断用。 組む前は false)。
    pub fn cylinder_is_dense(&self, value: u64) -> bool {
        // #899: Ref の紐は場所の bucket
        self.cyl_built.load(Ordering::Acquire) && ref_key(self.ref_bits(), value).is_some_and(|k| self.cyl.is_dense(k))
    }

    /// cylinder が未 build なら column から rebuild。lazy build の入口。
    /// fast path は AtomicBool::load で即 return。
    ///
    /// #95: build は多数 insert（単一 writer 必須）なので `write_lock` で排他する。
    /// build 中の他 thread は write_lock を待つ（one-time、load 直後の初回のみ）。
    #[inline]
    /// 位置の印 (書き手が置いた位置を覚え、 書き換え・消しの時に古い entry へ bit を立てる。 読みは印の立った entry を飛ばして写す) を
    /// 持つかを宣言する ([`Engine::declare_marks`](crate::Engine::declare_marks))。 円柱を組む前なら次に組む時から効く。 組んだ後に
    /// 付けても、 もう置いてある entry の位置が分からないので効かない (開き直して組み直す時から)。 外すのはいつでも効く (読みは
    /// Column で確かめる道に戻り、 書き手は印を付けない)。 返り値 = 今の円柱で効いているか。
    pub(crate) fn declare_marks(&self, on: bool) -> bool {
        self.marks.store(on, Ordering::Relaxed);
        if !on {
            self.cyl.disable_marks();
            return false;
        }
        self.cyl.marks_on()
    }

    /// 位置の印が宣言されているか (保存する宣言)。
    pub(crate) fn marks_declared(&self) -> bool {
        self.marks.load(Ordering::Relaxed)
    }

    /// 位置の印が今の円柱で効いているか (宣言して組んだ後)。
    #[cfg(test)]
    pub(crate) fn marks_live(&self) -> bool {
        self.cyl.marks_on()
    }

    fn ensure_cylinder_built(&self) {
        if self.cyl_built.load(Ordering::Acquire) {
            return;
        }
        // 列をなめる間、 WAL に積んで当てる書き手を、 積む前に止める (積んだ後に `write_lock` を待たせると、 その record の手前で
        // checkpoint が止まり、 WAL を畳めない)。 `write_lock` の前に (中の書き手が当てる間に `write_lock` を待つことがある)
        let _intent = self.intent.hold();
        let _g = self.write_lock.lock();
        // double-check（build 中に競合した別 thread が先に置いた可能性）
        if self.cyl_built.load(Ordering::Acquire) {
            return;
        }
        // 門の中で書いている書き手 (write_lock を取らない) が出るのを待ってから scan する。 以後は開けない
        // (組んだ cylinder は値ごとの鍵で手入れする、 `set_indexed`)
        self.gate.close();
        hook::at("building_cylinder");
        // 鍵は flag を立てる前に (flag を Acquire で見た書き手は鍵を見る)
        self.vlocks.get_or_init(ValueLocks::new);
        let col = self.col();
        let count = col.count();
        // dense の窓の始まりは組む前に (読み手はまだこの索引を読まない)
        self.cyl.set_low_base(self.dense_base_hint.load(Ordering::Relaxed));
        // 宣言された列だけ、 位置の表 (entity ごとの bucket の中の位置) を列の大きさで取る (16 KiB の page を位置を書いた所だけ作る、 #1080)
        if self.marks.load(Ordering::Relaxed) {
            self.cyl.init_slots(col.max_entities);
        }
        // 全部を見てからまとめて組む (dense / sparse の振り分けを 1 度で決める、 #373)。 #899: Ref の紐は (entry, 場所) で
        // (世代 > 0 の entry の位置は覚えない: 位置の表は列の大きさ ≤ 2^S で、 entry は 2^S 以上 = 表の外)
        // 世代を持つ前 (bit 0) に組む時は、 自分の entity でない値を見たら紐の鍵を決める (`put_bits`。 決める前に出した値は全部
        // 場所の bit の中 = どちらの鍵でも同じ)
        let bits = std::cell::Cell::new(self.ref_bits());
        let wide = self.gens.get().map_or(u64::MAX, |g| 1u64 << g.floor_bits());
        let bits = &bits;
        self.cyl.build(|| {
            (0..count).filter_map(move |eid| {
                let stored = stored_at(col, eid);
                (stored != 0).then(|| {
                    let v = stored - 1;
                    if bits.get() == 0 && v >= wide {
                        bits.set(self.put_bits(v));
                    }
                    let (key, raw) = ref_entry(bits.get(), eid, v);
                    if raw != eid {
                        self.note_gen_entry(bits.get(), key);
                    }
                    (raw, key)
                })
            })
        });
        self.cyl_built.store(true, Ordering::Release);
    }

    /// #1076: 円柱を組んでいない紐を、 今の列の長さでもう 1 回なめても組む値段 (長さ × [`COLD_SCAN_BUILD_RATIO`]) に届かないか。
    #[inline]
    fn cold_budget_left(&self) -> bool {
        let n = u64::from(self.col().count());
        self.scanned.load(Ordering::Relaxed).saturating_add(n) <= n.saturating_mul(COLD_SCAN_BUILD_RATIO)
    }

    /// #1076: 組んだ紐を軸にした AND が、 この (組んでいない) 紐の cell を `checks` 件照らす分を、 なめた数に足す。 照らす 1 件は
    /// 軸の entry を 1 つ写して、 飛び飛びの cell を 1 つ読む (cache line 1 本)。 line に入る cell の数 (4 B 列 16 / 8 B 列 8) で
    /// 数える (測った 1 件の値段は、 列を 1 cell なめる値段の 10〜14 倍: 100 万行・1000 万行、 軸の件数 1% / 50%)。 列の長さで頭打ち
    /// にしない (軸を写す分は列の長さによらない。 頭打ちにすると件数の多い軸で 1 回 5 倍ほど少なく数える)。 多めに数える側に寄せる:
    /// 早く組んでも master (最初の読みで組む) より高くはならず、 少なく数えると 「高々 2 倍」 が崩れる。 足すと組む値段に届くなら
    /// 組んで true (呼び手は軸の候補に入れる)。 組んであれば何もしないで false。
    pub(crate) fn charge_cold_checks(&self, checks: usize) -> bool {
        if self.cyl_built.load(Ordering::Acquire) {
            return false;
        }
        let col = self.col();
        let n = u64::from(col.count());
        let per_line = u64::from(64 / col.value_size.max(1));
        let cells = (checks as u64).saturating_mul(per_line);
        if self.scanned.load(Ordering::Relaxed).saturating_add(cells) > n.saturating_mul(COLD_SCAN_BUILD_RATIO) {
            self.ensure_cylinder_built();
            return true;
        }
        self.scanned.fetch_add(cells, Ordering::Relaxed);
        false
    }

    /// #1076: 等値の読みを、 円柱を組まずに列をなめて答えるか。 なめるなら true (なめる cell の数を足した)。 組んであれば false、
    /// なめると組む値段に届くなら組んで false。 組まない間は門も閉じない (書き手を止めない)。 true を返した後に別の thread が
    /// 組んでも、 列は真なので答えは同じ。
    #[inline]
    fn scan_cold(&self) -> bool {
        if self.cyl_built.load(Ordering::Acquire) {
            return false;
        }
        if !self.cold_budget_left() {
            self.ensure_cylinder_built();
            return false;
        }
        self.scanned.fetch_add(u64::from(self.col().count()), Ordering::Relaxed);
        hook::at("cold_scan");
        true
    }

    /// #1076: 組んでいない紐の等値の読み: 値がちょうど `value` の entity を `out` の後ろに eid の昇順で足す (`pull` と同じ集合。
    /// Ref の紐も cell の値ちょうどで照らすので、 円柱の鍵の決め方 (`ref_mode`) によらない)。
    fn scan_eq_into(&self, value: u64, out: &mut Vec<u32>) {
        if let Some(want) = value.checked_add(1) {
            Cells::of(self.col()).eq_into(want, out);
        }
    }

    /// 円柱を今組む (試験・計測用: 組んだ円柱の道を通すため。 ふつうは読みが組む時を決める、 [`COLD_SCAN_BUILD_RATIO`])。
    #[doc(hidden)]
    pub fn build_index_now(&self) {
        self.ensure_cylinder_built();
    }

    /// 維持対象の cylinder。 **未 build なら `None`** = index 操作は丸ごと no-op (#270)。
    ///
    /// `cyl_built` は「組み済みか」と「以後この索引を維持するか」を兼ねる。 新規 himo は
    /// `false` で始まる (`init`) ので、 bulk load (= `pull` を一度も引かない) は誰も使わない
    /// index を育てない。 読み手が組む時 (#1076: 等値の読みは何回か列をなめた後) に `ensure_cylinder_built` が Column から
    /// 組むので結果は同じ — むしろ stale ゼロで組み上がる。
    ///
    /// **判定は `write_lock` を取った後**でなければならない。 `ensure_cylinder_built` は
    /// 同じ lock の中で scan → flag を立てるので、 `Some` を見たなら build は完了済み
    /// (= writer が自分で index に入れる)、 `None` を見たなら build はまだ lock を取れて
    /// いない (= その後の scan が此の write を拾う)。 どちらかが必ず入れるので取りこぼさない。
    ///
    /// lock の **前** に読むと壊れる: writer が `None` を読む → reader が lock を取り
    /// **write 前の** Column を scan → flag を立てる → writer が lock を取り Column に
    /// 書くが `None` なので index に入れない → その eid は `pull` から永久に消える
    /// (silent lost row)。 `tests/loom_lazy_cylinder_build.rs` がその interleaving を
    /// 全探索で検出する。
    ///
    /// 門 (`gate`) を通る書き手は lock を取らないが、 組む側は lock の下で門を閉じて中の書き手が
    /// 出るのを待ってから scan するので、 門の中で書いた cell は scan に読まれる。 閉じた後に
    /// 来た書き手はこの lock の道に回る (同じ loom model が見る)。 lock を取った後に `Some` を見た
    /// 書き手は lock を離して値の鍵の道 (`set_indexed`) へ行く (組み終わった後の書き込みなので、
    /// 自分で index に入れる)。
    ///
    /// **guard を引数に取るのはこの順序を型で強制するため** — 返り値の lifetime を guard に
    /// 縛ってあるので、 lock の前に呼ぶことも、 guard を先に drop することもできない。
    /// 観測用途 (`cyl_backing_bytes`) は race して良いので flag を直に読む。
    #[inline]
    fn cyl_live<'a>(&'a self, _w: &'a MutexGuard<'_, ()>) -> Option<&'a LockFreeCylinder> {
        self.cyl_built.load(Ordering::Acquire).then_some(&self.cyl)
    }

    // ──── ぶら下げる / 外す ────

    /// cell に値を書く。 **書けなかったら `false`** (#167: growable backing で
    /// commit を伸ばせない = ディスク満杯。 未 commit page に書くと SIGBUS になるので
    /// 書かずに諦める)。 戻り値を無視しても従来どおり動く。
    pub fn set(&self, eid: u32, value: u64) -> bool {
        // 幅に入らない値は書かない (呼び側 = engine の tie 系が先に弾いて fault に積む)
        if value > self.value_type.max_value() {
            debug_assert!(false, "HimoStore::set: value {value} exceeds {:?}", self.value_type);
            return false;
        }
        // cylinder を組んだ紐は値ごとの鍵で書く (`set_indexed`)。 flag は組む側が鍵を作った後に Release で立てる
        if self.cyl_built.load(Ordering::Acquire) {
            return self.set_indexed(eid, value);
        }
        // cylinder を組んでいなければ、 write_lock を取らずに門の中で Column だけを書く (`WriteGate`)
        if let Some(_pass) = self.gate.try_enter() {
            hook::at("inside_gate");
            return self.store_unindexed(eid, value);
        }
        // 門が閉じている = 組んでいる最中か、 書き手を止めている最中。 lock を待ってから決める (#270、 順序契約は
        // `cyl_live` 参照。 組み終わっていれば鍵で書く)
        let w = self.write_lock.lock();
        if self.cyl_live(&w).is_some() {
            drop(w);
            return self.set_indexed(eid, value);
        }
        self.store_unindexed(eid, value)
    }

    /// cylinder を組んだ紐の書き込み ([`crate::value_locks`])。 古い値と新しい値がどちらも配列の中 (bucket で持つ値)
    /// なら、 その 2 つの値の鍵だけを取って書く (違う値の書き手どうしは並ばない)。 どちらかが sparse か、 配列を伸ばす値
    /// なら、 write_lock (sparse と配列の差し替えの書き手は 1 本) も取る。 伸ばすなら全部の鍵も取る。
    ///
    /// 同じ cell の書き手は engine の行の lock で並ぶので、 古い値はこの間動かない。
    ///
    /// #899: Ref の紐は鍵 = 場所、 entry = 世代 << S | eid (module doc)。 同じ場所の中で世代だけが変わる書き換えも、 古い entry を
    /// 古くして新しい entry を足す (鍵は同じ)。
    fn set_indexed(&self, eid: u32, value: u64) -> bool {
        let col = self.col();
        // 位置の表の行を先に cache に載せる (Column の古い値の読みと並んで待つ。 値は鍵を取った後に読み直す)
        self.cyl.prefetch_slot(eid);
        if col.ensure_committed_for(eid).is_err() {
            return false;
        }
        col.ensure_count(eid);
        let old = value_at(col, eid);
        if old == Some(value) {
            return true; // 冗長な re-tie = no-op（bucket に dup を作らない）
        }
        let bits = self.put_bits(value);
        let (key, raw) = ref_entry(bits, eid, value);
        let old_key = old.map(|o| ref_entry(bits, eid, o).0);
        if raw != eid {
            // 置く前に (読み手は bucket を読んだ後で見る)
            self.note_gen_entry(bits, key);
        }
        let (cyl, locks) = (&self.cyl, self.vlocks());
        {
            let guard = epoch::pin();
            // 配列は伸びるだけ (伸ばす書き手は全部の鍵を持つ) なので、 鍵を取る前に中だった値は取った後も中
            if cyl.in_array(key, &guard) && old_key.is_none_or(|o| cyl.in_array(o, &guard)) {
                let _held = locks.lock_pair(old_key, Some(key));
                hook::at("inside_value_locks");
                // 値更新: 旧 value の bucket に stale が残る → その bucket の read は verify する。
                // Column を書き換える **前** に flag を立てる (request12、順序契約は note_stale 参照)
                let stale = old_key.and_then(|o| cyl.note_stale_of_in(o, eid, &guard).map(|s| (o, s)));
                // #106: Release store。 leaf offset を publish する前に書いた LeafStore slot
                // (payload/gen) を、 offset を Acquire で読む reader が必ず観測できるようにする。
                store_at(col, eid, value + 1);
                if old.is_none() {
                    self.present.add(1);
                }
                cyl.push_in_array(raw, key, &guard);
                if raw != eid {
                    // 世代 > 0 の entry は位置を持たない: 前の entry の位置を忘れる (次に古くする時は Column で確かめる印)
                    cyl.forget_slot(eid);
                }
                // compaction は Column 更新の **後** (keep = value_eq が新状態を見るため)。 古い値の鍵の下で
                if let Some((o, (len, live))) = stale {
                    self.maybe_compact(o, len, live, &guard);
                }
                return true;
            }
        }
        // sparse に触るか、 配列を伸ばす。 write_lock の下で決め直す (write_lock を持つ間は配列が伸びない)
        let _w = self.write_lock.lock();
        let guard = epoch::pin();
        let old_in = old_key.filter(|&o| cyl.in_array(o, &guard));
        let new_in = cyl.in_array(key, &guard);
        let grow = !new_in && cyl.would_grow(key, &guard);
        // 伸ばすなら全部の鍵 (配列を写す間に他の書き手が bucket を置くと消える)、 伸ばさないなら配列の中の側の値の鍵
        let _all = grow.then(|| locks.lock_all());
        let _held = (!grow).then(|| locks.lock_pair(old_in, new_in.then_some(key)));
        let stale = old_key.and_then(|o| cyl.note_stale_of_in(o, eid, &guard).map(|s| (o, s)));
        store_at(col, eid, value + 1);
        if old.is_none() {
            self.present.add(1);
        }
        if new_in {
            cyl.push_in_array(raw, key, &guard);
        } else {
            cyl.insert_with(raw, key, grow, |k, r| {
                let (e, v) = ref_unpack(bits, r, k);
                stored_sync(col, e) == v + 1
            });
        }
        if raw != eid {
            cyl.forget_slot(eid);
        }
        if let Some((o, (len, live))) = stale {
            self.maybe_compact(o, len, live, &guard);
        }
        self.maybe_compact_sparse(&self.cyl);
        true
    }

    /// 組んだ後の値ごとの鍵 (`cyl_built` を Acquire で見た後に呼ぶ。 組む側が flag の前に作る)。
    #[inline]
    fn vlocks(&self) -> &ValueLocks {
        self.vlocks.get().expect("HimoStore::vlocks: cylinder を組んだ後に呼ぶ")
    }

    /// cylinder の手入れの無い書き込み (門の中か、 組む前の write_lock の下)。 Column の cell (atomic) と count
    /// (fetch_max) だけを書くので、 同じ紐の書き手が並んで書いてよい (同じ cell の書き手は engine の行の lock で並ぶ)。
    ///
    /// `set` の中に展開する: 別の関数のままだと、 書き手 1 本の書き込みが門の無い形の 0.93〜0.96 倍だった (w1、 交互
    /// 20 回、 p = 0.01〜0.05)。 展開すると 0.98〜1.05 倍 (p = 0.26〜0.96)。
    #[inline(always)]
    fn store_unindexed(&self, eid: u32, value: u64) -> bool {
        let col = self.col();
        if col.ensure_committed_for(eid).is_err() {
            return false;
        }
        col.ensure_count(eid);
        // 冗長な re-tie は書かない (書き出しの dirty を増やさない)
        let old = value_at(col, eid);
        if old != Some(value) {
            // #106: Release store (上と同じ)
            store_at(col, eid, value + 1);
            if old.is_none() {
                self.present.add(1);
            }
        }
        true
    }

    /// sparse (大きな値の run) の古い entry が半分を超えたら Column 基準で組み直す。 write_lock 下・
    /// Column 更新後に。 償却 O(1) / write (組み直すたびに古い entry は 0 に戻る)。
    fn maybe_compact_sparse(&self, cyl: &LockFreeCylinder) {
        if cyl.sparse_needs_compact() {
            let col = self.col();
            // 値の鍵で書く書き手が並んでいるので atomic に読む (`stored_sync`)。 #899: entry ごとに置いた時の値で
            let bits = self.ref_bits();
            cyl.compact_sparse(|k, raw| {
                let (e, v) = ref_unpack(bits, raw, k);
                stored_sync(col, e) == v + 1
            });
        }
    }

    /// この紐の書き手を止める (並びの索引 `OrderIndex` を作る時。 via の紐の書き手と直列にする): write_lock を取り、
    /// 門を閉じて中の書き手が出るのを待つ。 cylinder を組んだ紐なら全部の鍵も取る (鍵で書く書き手が出るのを待つ)。
    /// 持っている間、 この紐の書き手は全部待つ。 drop で門を開け直す (cylinder を組んでいれば閉じたまま) — 開けた後に
    /// 入る書き手 (鍵を取った書き手) は、 持っている間に置いたもの (作った索引) を見る。
    ///
    /// 持つ間は長い (列をなめる) ので、 WAL に積んで当てる書き手は積む前に止める ([`IntentGate`]、 `write_lock` の前に閉じる)。
    pub(crate) fn write_guard(&self) -> WriteGuard<'_> {
        let intent = self.intent.hold();
        let mut g = self.write_guard_inner();
        g._intent = Some(intent);
        g
    }

    fn write_guard_inner(&self) -> WriteGuard<'_> {
        let lock = self.write_lock.lock();
        self.gate.close();
        // 組む側も write_lock を取るので、 持っている間に組んだかどうかは変わらない
        let all = self.cyl_live(&lock).map(|_| self.vlocks().lock_all());
        WriteGuard { store: self, _all: all, _lock: lock, _intent: None }
    }

    /// 書き手を 1 度止めて放すだけ ([`write_guard`](Self::write_guard) を取って離す)。 これより前に write_lock を離した
    /// 書き込みと、 門を出た書き込みは全て見え、 これより後の書き込みは、 これより前に置いたもの (購読の route) を見る
    /// (live query の登録 barrier、 `crate::live` module doc)。
    ///
    /// 短いので、 WAL に積んで当てる書き手の門 ([`IntentGate`]) は閉じない (当てている書き手が少し待つだけ。 閉じると、 中の
    /// 書き手が WAL の空きを待つ間、 購読の登録が待つ)。
    pub fn write_barrier(&self) {
        drop(self.write_guard_inner());
    }

    /// 自動の並び (`deck_spin`) を組む前に: 値 `value` の bucket に足す書き手を 1 度待つ。 これより前に足し終えた行は円柱に見え、 これより後に足す
    /// 書き手は、 これより前に置いたものを見る。 円柱を組んだ紐で呼ぶ。
    pub(crate) fn value_barrier(&self, value: u64) {
        let _w = self.write_lock.lock();
        let key = ref_entry(self.put_bits(value), 0, value).0;
        drop(self.vlocks().lock_pair(Some(key), None));
    }

    /// #850 の後: WAL に積んで本体に当てる自分の書き込みが、 **積む前に** 入る ([`IntentGate`])。 この紐を長く止める側が居れば
    /// 終わるまで待つ。 持っている間 (当て終えるまで) 止める側は始まらない。 当てる前に drop しないこと。
    #[inline]
    pub(crate) fn write_intent(&self) -> IntentPass<'_> {
        self.intent.enter()
    }

    /// [`write_intent`](Self::write_intent) の、 待たず印も返さない版 (いくつもの紐に入る行の削除。 入れなければ入った分を
    /// [`leave_write_intent_raw`](Self::leave_write_intent_raw) で出て [`wait_write_intent`](Self::wait_write_intent))。 入れたら
    /// true (呼び手が同じ thread で出る)。
    #[inline]
    pub(crate) fn try_write_intent_raw(&self) -> bool {
        self.intent.try_enter_raw()
    }

    /// [`try_write_intent_raw`](Self::try_write_intent_raw) で入った門を出る。
    #[inline]
    pub(crate) fn leave_write_intent_raw(&self) {
        self.intent.leave_raw();
    }

    /// この紐の [`IntentGate`] (#896: WAL の空きを待つ間に書き手が出る門、 engine の `GatesStepOut`)。
    #[cfg(not(target_arch = "wasm32"))]
    #[inline]
    pub(crate) fn intent_gate(&self) -> &IntentGate {
        &self.intent
    }

    /// この紐を止めている側が終わるのを待つ。
    pub(crate) fn wait_write_intent(&self) {
        self.intent.wait();
    }

    /// 門が閉じているか (test 用)。
    #[cfg(test)]
    fn gate_is_closed(&self) -> bool {
        self.gate.is_closed()
    }

    pub fn remove(&self, eid: u32) {
        let col = self.col();
        if eid < col.count() {
            // cylinder を組んだ紐は値の鍵で消す (`set` と同じ)
            if self.cyl_built.load(Ordering::Acquire) {
                return self.remove_indexed(eid);
            }
            // cylinder を組んでいなければ門の中で消すだけ (`set` と同じ)
            if let Some(_pass) = self.gate.try_enter() {
                if value_at(col, eid).is_some() {
                    col.clear(eid);
                    self.present.add(-1);
                }
                return;
            }
            let w = self.write_lock.lock();
            if self.cyl_live(&w).is_some() {
                drop(w);
                return self.remove_indexed(eid);
            }
            if value_at(col, eid).is_some() {
                col.clear(eid);
                self.present.add(-1);
            }
        }
    }

    /// cylinder を組んだ紐の削除 (`set_indexed` と同じ鍵の取り方): 古い値が配列の中ならその値の鍵、 sparse なら
    /// write_lock。 旧 bucket に stale が残る（Cylinder は触らない、verify で落とす）。 flag → Column の順 (set と同じ)。
    fn remove_indexed(&self, eid: u32) {
        let col = self.col();
        let Some(o) = value_at(col, eid) else {
            return;
        };
        // #899: Ref の紐は場所の bucket
        let o = ref_entry(self.ref_bits(), eid, o).0;
        let cyl = &self.cyl;
        {
            let guard = epoch::pin();
            if cyl.in_array(o, &guard) {
                let _held = self.vlocks().lock_pair(Some(o), None);
                let stale = cyl.note_stale_of_in(o, eid, &guard);
                cyl.forget_slot(eid);
                col.clear(eid);
                self.present.add(-1);
                if let Some((len, live)) = stale {
                    self.maybe_compact(o, len, live, &guard);
                }
                return;
            }
        }
        // sparse の値。 write_lock の下で見直す (見た後で配列が伸びて中に入っていれば、 その値の鍵も取る。 write_lock を
        // 持つ間は配列は伸びない)
        let _w = self.write_lock.lock();
        let guard = epoch::pin();
        let _held = cyl.in_array(o, &guard).then(|| self.vlocks().lock_pair(Some(o), None));
        let stale = cyl.note_stale_of_in(o, eid, &guard);
        cyl.forget_slot(eid);
        col.clear(eid);
        self.present.add(-1);
        if let Some((len, live)) = stale {
            self.maybe_compact(o, len, live, &guard);
        }
        self.maybe_compact_sparse(cyl);
    }

    /// stale 率が閾値を超えた bucket を Column 基準で組み直す (request12 P2)。
    /// その値の鍵の下 (bucket の書き手 1 本)・Column 更新後に呼ぶこと。trigger は stale 率 50% なので
    /// amortized O(1)/write (Vec doubling と同じ理屈 — 組み直し後の stale は 0、
    /// 次の trigger までに live 相当数の churn が必要)。
    fn maybe_compact(&self, value: u64, len: usize, live: u32, guard: &Guard) {
        if len >= COMPACT_MIN_LEN && (len - live as usize) * 2 >= len {
            let col = self.col();
            hook::at("compacting");
            // 他の値の書き手が並んでいるので atomic に読む (`holds_value`)。 #899: entry ごとに置いた時の値で
            let bits = self.ref_bits();
            self.cyl.compact_bucket_in(value, guard, |raw| {
                let (e, v) = ref_unpack(bits, raw, value);
                holds_value(col, e, v)
            });
        }
    }

    /// bucket 全体を読む時 (`pull` / `pull_into` / `pull_range_unordered`) に、 照らしが要ると分かったら呼ぶ (照らしの要らない読みは
    /// 呼ばない = 速い読みの手間は増やさない)。 今の (len, live) を控え、 書き手がその bucket に触らないまま照らすのが 2 回目
    /// (`REREAD_EARLY_LEN` 件より短い bucket は 3 回目) 以降なら (= 同じ照らしを繰り返している)、 値の鍵が空いていれば詰め直す。
    /// 詰め直したら true で、 呼び手は読み直す (古い entry が無いので照らさずに写すだけ)。 false なら呼び手はそのまま照らして読む。
    ///
    /// 書き手の詰め直しは古い entry が半分を超えた時だけなので、 1 割を書き換えた後の bucket は、 次に書かれるまで読みのたびに
    /// 全部を Column で照らし、 後ろに足した分を並べ直していた (dbq の churn の後: 範囲 10% の find が static の 19 倍)。 詰め直しの
    /// 手間は照らす読み 1〜2 回分で、 照らす前に詰め直すので、 詰め直した読みから静かな時と同じになる。 短い bucket を 2 回目で詰め
    /// 直さないのは、 1 回だけ読み直されてそれきりの bucket (値の種類が多い列をまばらに読む) で無駄にしないため
    /// (`REREAD_EARLY_LEN`)。 書き手と読み手が交互なら間に書き手が触るので詰め直さない。
    /// 鍵は待たない (`try_lock`): 書き手を待たせず、 鍵を持ったまま読む thread でも詰まらない。 詰め直しは書き手の詰め直しと同じ
    /// 約束 (その値の鍵の下、 Column が最新、 読み手は epoch で止まらない)
    fn compact_if_reread(&self, value: u64) -> bool {
        let Some((len, rereads)) = self.cyl.mark_verified(value) else { return false };
        if len < COMPACT_MIN_LEN || rereads < if len >= REREAD_EARLY_LEN { 1 } else { 2 } {
            return false;
        }
        let Some(_held) = self.vlocks().try_lock(value) else { return false };
        let col = self.col();
        hook::at("read_compacting");
        let bits = self.ref_bits();
        self.cyl.compact_bucket(value, |raw| {
            let (e, v) = ref_unpack(bits, raw, value);
            holds_value(col, e, v)
        });
        true
    }

    /// 全 bucket を Column 基準で即時 compaction する明示 API (運用/テスト用)。
    /// reader は停止しない (bucket ごとの epoch swap)。
    pub fn compact_now(&self) {
        // #270: 未 build なら掃除する stale が無いので **組まずに返す**。 ここで
        // `ensure_cylinder_built` を呼ぶと、 掃除 API が index を丸ごと確保した上で
        // 「stale ゼロ」を確認するだけになる (遅延構築は定義上 stale-free)。
        if !self.cyl_built.load(Ordering::Acquire) {
            return;
        }
        // 組み直す間、 WAL に積んで当てる書き手を積む前に止める (`ensure_cylinder_built` と同じ。 積んだ後に鍵 / `write_lock` を
        // 待たせると、 その record の手前で checkpoint が止まる、 #873 の 2 回目のレビュー)。 `write_lock` の前に
        let _intent = self.intent.hold();
        let w = self.write_lock.lock();
        let Some(cyl) = self.cyl_live(&w) else {
            return;
        };
        // 鍵で書く書き手も止める (全部の bucket を組み直す)
        let _all = self.vlocks().lock_all();
        hook::at("compact_now");
        let col = self.col();
        // #899: entry ごとに置いた時の値で照らす
        let bits = self.ref_bits();
        if cyl.sparse_churned() {
            cyl.compact_sparse(|k, raw| {
                let (e, v) = ref_unpack(bits, raw, k);
                stored_at(col, e) == v + 1
            });
        }
        for v in cyl.unique_values().into_iter().filter(|&v| cyl.is_dense(v)) {
            // clean bucket (churn 痕なし) は組み直し不要 — 無条件 swap は巨大 himo で
            // write_lock の長期保持 + 旧 backing の epoch 滞留 (一時 ~2x RSS) を招く
            // (PR #103 レビュー)。write_lock と全部の鍵の下なので flag 判定は正確。
            if cyl.bucket_needs_verify(v) {
                cyl.compact_bucket(v, |raw| {
                    let (e, value) = ref_unpack(bits, raw, v);
                    stored_at(col, e) == value + 1
                });
            }
        }
    }

    /// 現在の unique 値数 (live 基準、churn があっても正確 — request12)。
    ///
    /// dense に置いている値の分は O(1)。 sparse (`SparseRuns`: 大きな値と、 dense の配列をそこまで伸ばしていない
    /// まばらな値、 #373) の分は値ごとの件数を持たないので、 Column と突き合わせて数える (O(sparse の entry 数)) —
    /// 値の種類が多い列 (時刻 / 64 bit ID / 一意な Tag) で書き込みのたびに値ごとの数を保つより、 呼ばれた時に数える方が安い。
    pub fn unique_count(&self) -> u32 {
        self.ensure_cylinder_built();
        // #899: 鍵が場所の紐 (世代 > 0 の entry がある) は bucket の数 ≠ 値の数: 列をなめる
        if self.scan_values() {
            return self.scan_unique_values().len() as u32;
        }
        let col = self.col();
        let mut sparse = self.cyl.sparse_range(0, u64::MAX);
        // #899: entry を置いた時の値で (上の確かめの後に最初の世代 > 0 の entry が来ても、 entry を entity として列を読まない)
        let bits = self.ref_bits();
        let mut vals: Vec<u64> = sparse
            .drain(..)
            .filter_map(|(k, raw)| {
                let (e, v) = ref_unpack(bits, raw, k);
                (stored_at(col, e) == v + 1).then_some(v)
            })
            .collect();
        vals.dedup(); // run ごとに値の順なので、 並べ直してから
        vals.sort_unstable();
        vals.dedup();
        self.cyl.unique_live() + vals.len() as u32
    }

    /// 値のある cell の数 (`entities_with_value().len()` と同じ)。 書き手が足し引きした数を読む (O(1)、 列をなめない)。
    /// 開いた紐は最初の 1 回だけ、 書き手を止めて (`write_guard`) 列を数える。 並んだ書き手の途中で読むと、 書きかけの
    /// 分がずれることがある (`count_range` などほかの数と同じ)。
    pub fn present_count(&self) -> u64 {
        if !self.present.known.load(Ordering::Acquire) {
            self.count_present_cells();
        }
        self.present.get()
    }

    /// 開いた紐の最初の [`present_count`](Self::present_count): 書き手を止めて列を数え、 それまでに書き手が塊に足した分を
    /// 引いて `base` にする。
    #[cold]
    fn count_present_cells(&self) {
        let _g = self.write_guard();
        if self.present.known.load(Ordering::Acquire) {
            return;
        }
        let n = self.scan_present_count();
        self.present.base.store(n as i64 - self.present.delta(), Ordering::Relaxed);
        self.present.known.store(true, Ordering::Release);
    }

    /// 列をなめて値のある cell を数える (O(列の長さ)、 足し引きした数を使わない)。
    pub fn scan_present_count(&self) -> u64 {
        let col = self.col();
        let n = if col.value_size == 4 {
            col.values_u32().iter().filter(|&&v| v != 0).count()
        } else {
            (0..col.count()).filter(|&e| stored_at(col, e) != 0).count()
        };
        n as u64
    }

    // ──── 読む（Column 直読み、Cylinder 非依存）────

    pub fn get_value(&self, eid: u32) -> Option<u64> {
        // #106: Acquire load。 writer の `store_u32_release` と対で、 leaf offset を
        // 掴んだら対応する LeafStore slot の payload/gen も必ず観測できるようにする。
        value_at(self.col(), eid)
    }

    /// [`Self::get_value`] の、 呼び手に inline する版 (#1015: `Engine::get` / `get_by_id` の 1 行の読み。 call を省くと get 1 回が
    /// 0.3 ns ほど速い)。 cell は同じく Acquire で読む (`Engine::read_app_acquired` はこの順に頼る)。
    #[inline(always)]
    pub(crate) fn get_value_inline(&self, eid: u32) -> Option<u64> {
        value_at(self.col(), eid)
    }

    /// u32 の列 (Tag / Leaf / Ref / Number) の値。 vid / leaf offset / local eid を読む engine 内部用。
    ///
    /// # Panics
    /// 64 bit 列 (u32 で読むと値が化ける)。
    #[inline]
    pub fn get_value32(&self, eid: u32) -> Option<u32> {
        let col = self.col();
        assert_eq!(col.value_size, 4, "get_value32 on a 64-bit column ({:?})", self.value_type);
        value_at(col, eid).map(|v| v as u32)
    }

    /// SIMD 集計向け raw stored values への view（stored 形式: 0 = 未設定、N = 値 N-1）。
    ///
    /// # Panics
    /// 64 bit 列 (u32 の集計には使えない)。
    #[inline]
    pub fn stored_slice(&self) -> &[u32] {
        self.col().values_u32()
    }

    /// bulk get-value（stored 形式、buffer reuse）。
    #[inline]
    pub fn get_stored_into(&self, eids: &[enchudb_oplog::EntityId], out: &mut Vec<u32>) {
        let col = self.col();
        assert_eq!(col.value_size, 4, "get_stored_into: 64 bit 列は u32 で読めない");
        let count = col.count();
        out.clear();
        out.reserve(eids.len());
        for &eid in eids {
            let lid = enchudb_oplog::eid_local(eid);
            if lid >= count {
                out.push(0);
                continue;
            }
            out.push(stored_at(col, lid) as u32);
        }
    }

    /// eid の現在値が value か（= lazy verify の primitive、Column 直読み）。
    #[inline(always)]
    pub fn value_eq(&self, eid: u32, value: impl CellValue) -> bool {
        let Some(value) = value.cell_value() else { return false };
        stored_at(self.col(), eid) == value + 1
    }

    /// cell の stored 形式の値 (0 = 未設定)。 `restore` と対。
    pub fn get_raw_stored(&self, eid: u32) -> u64 {
        let col = self.col();
        if eid >= col.count() {
            return 0;
        }
        stored_at(col, eid)
    }

    pub fn restore(&self, eid: u32, stored: u64) {
        let w = self.write_lock.lock();
        // #270: set / remove と同じ gate。 ここで `ensure_cylinder_built` を呼ぶと、
        // rollback 1 回で index が組まれて以後の bulk load 全体が維持モードに戻る。
        let cyl = self.cyl_live(&w);
        // 組んだ紐なら全部の鍵も取る (戻すのはまれなので、 どの値でも配列を伸ばしてよい形で書く)
        let _all = cyl.map(|_| self.vlocks().lock_all());
        // v10: `set` と同じく、 書く cell まで segment の commit を伸ばす (#167: 伸ばせなければ書かない)。
        let col = self.col();
        if col.ensure_committed_for(eid).is_err() {
            return;
        }
        col.ensure_count(eid);
        let old = value_at(col, eid);
        let new = if stored == 0 { None } else { Some(stored - 1) };
        if old == new {
            return; // 同値 restore = no-op (bytes も同一)
        }
        let guard = epoch::pin();
        // #899: Ref の紐は (場所, 世代 << S | eid)。 置く値で鍵の決め方を決める (`put_bits`)
        let bits = new.map_or_else(|| self.ref_bits(), |n| self.put_bits(n));
        let mut stale = None;
        if let (Some(cyl), Some(o)) = (cyl, old) {
            // flag → Column の順 (set と同じ、request12)。 覚えている位置の古い entry に印を立てる
            let o = ref_entry(bits, eid, o).0;
            stale = cyl.note_stale_of_in(o, eid, &guard).map(|s| (o, s));
        }
        let new_entry = new.map(|n| ref_entry(bits, eid, n));
        if let Some((key, _)) = new_entry.filter(|&(_, raw)| raw != eid) {
            self.note_gen_entry(bits, key);
        }
        store_at(col, eid, stored);
        self.present.add(i64::from(new.is_some()) - i64::from(old.is_some()));
        if let (Some(cyl), Some((key, raw))) = (cyl, new_entry) {
            cyl.insert(raw, key, |k, r| {
                let (e, v) = ref_unpack(bits, r, k);
                stored_at(col, e) == v + 1
            });
            if raw != eid {
                cyl.forget_slot(eid);
            }
        } else if let Some(cyl) = cyl {
            // 値が無くなった: bucket の中の位置は無い
            cyl.forget_slot(eid);
        }
        if let Some((o, (len, live))) = stale {
            self.maybe_compact(o, len, live, &guard);
        }
        if let Some(cyl) = cyl {
            self.maybe_compact_sparse(cyl);
        }
    }

    // ──── 引く ────

    /// 値に合致する entity。#95: Cylinder の raw を、削除/更新があった **bucket** でのみ
    /// Column verify + dedup で filter（churn していない bucket は raw 直返し =
    /// fast path。request12 で himo 単位 → bucket 単位に局所化）。
    pub fn pull(&self, value: impl CellValue) -> Vec<u32> {
        let Some(value) = value.cell_value() else { return Vec::new() };
        // #1076: 組んでいない紐は組まずに列をなめる (eid の昇順 = 組んだ直後の円柱の読みと同じ順)
        if self.scan_cold() {
            let mut out = Vec::new();
            self.scan_eq_into(value, &mut out);
            return out;
        }
        // #899: Ref の紐は場所の bucket (鍵)。 bit は写した後で読み直す (`with_ref_bits`)
        let (mut raw, needs_verify, bits) = self.with_ref_bits(|bits| {
            let Some(key) = ref_key(bits, value) else { return (Vec::new(), false, bits) };
            let (mut raw, mut needs_verify, stale) = self.cyl.read_to_vec_marked(key);
            // 古い entry があり、 前に読んだ時から書き込みが無ければ、 詰め直して読み直す (照らさずに済む。 古い entry の無い読みは
            // 見ない。 古い印のそろった bucket も、 読み直しが続けば詰め直す = 印の立った entry を物理的に落とす)
            if stale && self.compact_if_reread(key) {
                (raw, needs_verify, _) = self.cyl.read_to_vec_marked(key);
            }
            (raw, needs_verify, bits)
        });
        if bits != 0 {
            self.keep_generation(bits, value, &mut raw, 0);
        }
        if !needs_verify {
            // この bucket は append-only で全 live・dup なし (古い印のそろった bucket は印の立った entry を飛ばして写した)
            raw
        } else {
            // lazy verify: Column で現在値を確認、churn 由来の dup を除去
            let col = self.col();
            let mut out: Vec<u32> = raw
                .into_iter()
                .filter(|&eid| stored_at(col, eid) == value + 1)
                .collect();
            // bucket は 「組んだ時・組み直した時の昇順 + 後ろに足した順番外」 なので、 後ろだけ並べて混ぜる
            crate::append_bucket::sort_appended(&mut out);
            out.dedup();
            out
        }
    }

    /// 軸以外の条件。索引がない場合と同じ atomic な列を使い、列の末尾より後は当たらない。
    pub(crate) fn check_equal(&self, value: u64) -> impl Fn(u32) -> bool + '_ {
        let cells = Cells::of(self.col());
        let want = value.checked_add(1);
        move |slot| (slot as usize) < cells.len() && Some(cells.get(slot as usize)) == want
    }

    /// `pull` と同じ候補を同じ順に使う。内部の照合と集計だけで使い、外部の関数は呼ばない。
    pub(crate) fn with_equal_rows<R>(&self, value: u64, mut read: impl FnMut(&[u32]) -> R) -> R {
        // Ref の世代、古い entry の照合・整理・重複除去、sparse の並びは既存の読みを通す。
        if self.cylinder_built() && self.value_type != ValueType::Ref
            && let Some(out) = self.cyl.with_clean_dense(value, &mut read)
        {
            return out;
        }
        read(&self.pull(value))
    }

    /// 等値の先頭だけ。索引を組む前は上限に届いたところで止める。
    pub(crate) fn with_equal_prefix<R>(&self, value: u64, limit: usize, mut read: impl FnMut(&[u32]) -> R) -> R {
        if limit != usize::MAX && self.scan_cold() {
            let Some(want) = value.checked_add(1) else { return read(&[]) };
            let cells = Cells::of(self.col());
            let slots: Vec<_> = (0..cells.len()).filter(|&i| cells.get(i) == want).take(limit).map(|i| i as u32).collect();
            return read(&slots);
        }
        self.with_equal_rows(value, |rows| read(&rows[..limit.min(rows.len())]))
    }

    /// [`pull`](Self::pull) の、 呼び手の buffer の後ろに足す版 (多くの値を続けて引く時に、 値ごとの Vec を
    /// 作らない)。 足した分の並びと verify は `pull` と同じ (verify した bucket だけ eid の昇順・重複なし)。
    pub fn pull_into(&self, value: impl CellValue, out: &mut Vec<u32>) {
        let Some(value) = value.cell_value() else { return };
        // #1076: 組んでいない紐は組まずに列をなめる
        if self.scan_cold() {
            return self.scan_eq_into(value, out);
        }
        let start = out.len();
        // #899: Ref の紐は場所の bucket (鍵)。 bit は写した後で読み直す (`with_ref_bits`)
        let (needs_verify, bits) = self.with_ref_bits(|bits| {
            out.truncate(start);
            let Some(key) = ref_key(bits, value) else { return (false, bits) };
            let (mut needs_verify, stale) = self.cyl.read_into_marked(key, out);
            // `pull` と同じ: 古い entry があり、 前に読んだ時から書き込みが無ければ、 詰め直して読み直す
            if stale && self.compact_if_reread(key) {
                out.truncate(start);
                (needs_verify, _) = self.cyl.read_into_marked(key, out);
            }
            (needs_verify, bits)
        });
        if bits != 0 {
            self.keep_generation(bits, value, out, start);
        }
        if needs_verify {
            // lazy verify: Column で現在値を確認、churn 由来の dup を除去 (足した分だけ、 その場で)
            let col = self.col();
            let mut w = start;
            for r in start..out.len() {
                let eid = out[r];
                if stored_at(col, eid) == value + 1 {
                    out[w] = eid;
                    w += 1;
                }
            }
            out.truncate(w);
            crate::append_bucket::sort_appended(&mut out[start..]);
            let mut w = start;
            for r in start..out.len() {
                if w == start || out[r] != out[w - 1] {
                    out[w] = out[r];
                    w += 1;
                }
            }
            out.truncate(w);
        }
    }

    /// #899: 鍵が場所の bucket / run から写した `v[start..]` の entry (`世代 << bits | entity`) のうち、 世代が値 `value` の世代の
    /// ものだけを残して entity にする。 世代 > 0 の entry を置いたことが無く (写した **後** に見る: 写した entry を置いた書き手の
    /// 印は見える)、 値の世代も 0 なら、 entry は全部 entity そのもの = 何もしない。
    #[inline]
    fn keep_generation(&self, bits: u32, value: u64, v: &mut Vec<u32>, start: usize) {
        let want = (value >> bits << bits) as u32;
        // 場所の印は写した後で見る (世代 0 の値で、 その場所に世代 > 0 の entry を置いたことが無ければ全部 entity)
        if want == 0 && !self.slot_has_gen(value) {
            return;
        }
        let mask = (1u32 << bits) - 1;
        let s = &mut v[start..];
        // よくある形 (bucket の entry が全部同じ世代 = 使い回しの後に指し直した会社) は、 分岐なしの 2 回のなめ (確かめと世代を外す)
        // で済ませる (1 回の詰める loop は分岐で、 写しの 2〜3 倍かかった)
        if s.iter().fold(0u32, |acc, &x| acc | (x ^ want)) & !mask == 0 {
            if want != 0 {
                s.iter_mut().for_each(|x| *x &= mask);
            }
            return;
        }
        let mut w = start;
        for r in start..v.len() {
            let x = v[r];
            if x & !mask == want {
                v[w] = x & mask;
                w += 1;
            }
        }
        v.truncate(w);
    }

    /// #899: Ref の紐で、 場所 `slot` を指す値を持つ entity を `out` の後ろに足す (重複なし、 順は決めない)。 `below` = None なら
    /// どの世代の値も (消えた行を指したままの ref も)、 Some(g) なら世代が g 未満の値だけ (前の住人を指す ref)。 鍵が場所なので
    /// bucket 1 つを読む (前は世代ごとに値を引いていた = 世代 > 0 の値は sparse)。 鍵が場所でない紐 (世代を持たない DB・値を鍵に
    /// 決めた紐、 `ref_mode`) は何も足さずに `false` を返す (呼び手が世代ごとの値を引く)。
    pub(crate) fn pull_slot_into(&self, slot: u32, below: Option<u32>, out: &mut Vec<u32>) -> bool {
        let start = out.len();
        // bit は写した後で読み直す (`with_ref_bits`)
        let (verify, bits) = self.with_ref_bits(|bits| {
            out.truncate(start);
            if bits == 0 {
                return (false, 0);
            }
            if below == Some(0) {
                return (false, bits);
            }
            // #1076: 組んでいない紐は組まずに列をなめる (下で世代の条件と照らす)
            if self.scan_cold() {
                let mask = (1u64 << bits) - 1;
                let c = Cells::of(self.col());
                out.extend((0..c.len()).filter(|&e| c.get(e).checked_sub(1).is_some_and(|v| v & mask == u64::from(slot))).map(|e| e as u32));
                return (true, bits);
            }
            self.ensure_cylinder_built();
            let key = u64::from(slot);
            let (mut verify, stale) = self.cyl.read_into_marked(key, out);
            if stale && self.compact_if_reread(key) {
                out.truncate(start);
                (verify, _) = self.cyl.read_into_marked(key, out);
            }
            (verify, bits)
        });
        if bits == 0 {
            return false;
        }
        let mask = (1u32 << bits) - 1;
        // entry を entity に (世代の条件があれば絞る)。 その場所に世代 > 0 の entry を置いたことが無ければ entry = entity (写した
        // 後に見る)
        if below.is_some() || self.slot_has_gen(u64::from(slot)) {
            let mut w = start;
            for r in start..out.len() {
                let x = out[r];
                if below.is_none_or(|b| x >> bits < b) {
                    out[w] = x & mask;
                    w += 1;
                }
            }
            out.truncate(w);
        }
        if verify {
            // 古い entry: 今の値が場所 `slot` (と世代の条件) か。 場所の中で世代だけが変わった entity は entry が 2 つある
            // (古い方は古い印) ので、 重複も落とす
            let col = self.col();
            let mut w = start;
            for r in start..out.len() {
                let e = out[r];
                let s = stored_at(col, e);
                let v = s.wrapping_sub(1) as u32;
                if s != 0 && v & mask == slot && below.is_none_or(|b| v >> bits < b) {
                    out[w] = e;
                    w += 1;
                }
            }
            out.truncate(w);
            out[start..].sort_unstable();
            let mut w = start;
            for r in start..out.len() {
                if w == start || out[r] != out[w - 1] {
                    out[w] = out[r];
                    w += 1;
                }
            }
            out.truncate(w);
        }
        true
    }

    /// 値が `lo..=hi` の entity を値の順 (`desc` なら大きい順) に、 値ごとに `f(値, その値の entity を 1 件ずつ出す
    /// [`BucketIter`])` に渡す。 出すのは Column で確かめた live なものだけで、 置いてある順・重複なし。 `f` が `Break` を返したら
    /// 止める。
    ///
    /// 全部を引いて並べ直さない: 値ごとの bucket (dense) と値の順の run (sparse) を値の順にたどり、 bucket の中も要る分だけ
    /// 出すので、 上位 k・最小 / 最大は k 件で止まる。 dense の空の要素は飛ばす。
    pub(crate) fn walk_values(&self, lo: u64, hi: u64, desc: bool, mut f: impl FnMut(u64, &mut BucketIter<'_>) -> ControlFlow<()>) {
        self.ensure_cylinder_built();
        // #899: 世代 > 0 の entry を置いたことのある Ref の紐は鍵の順 ≠ 値の順: 列をなめて値の順に (置いたことが無ければ鍵 = 値、
        // PR #907 の読み直し E)
        if self.scan_values() {
            let mut pairs = self.scan_range(lo, hi);
            pairs.sort_unstable_by(|a, b| if desc { b.0.cmp(&a.0).then(a.1.cmp(&b.1)) } else { a.cmp(b) });
            let mut i = 0;
            while i < pairs.len() {
                let v = pairs[i].0;
                let j = i + pairs[i..].iter().take_while(|p| p.0 == v).count();
                let eids: Vec<u32> = pairs[i..j].iter().map(|p| p.1).collect();
                if f(v, &mut BucketIter::new(&eids, None)).is_break() {
                    return;
                }
                i = j;
            }
            return;
        }
        hook::at("range_checked");
        let col = self.col();
        let count = col.count();
        self.cyl.walk(lo, hi, desc, |v, raw, verify, marks| {
            // #899: 上で見た後に最初の世代 > 0 の entry が置かれた (鍵 = 場所 v の bucket に、 値 v でない entry が混ざる) 時は、
            // 世代 > 0 の entry を落として Column で確かめる (並んだ書き込みの途中の読み)
            if let std::borrow::Cow::Owned(kept) = self.drop_late_gen(raw, count) {
                return f(v, &mut BucketIter::new(&kept, Some((col, v + 1))));
            }
            // 古い印がそろっていれば、 Column の確かめと出した eid の集合の代わりに印で飛ばす
            let mut iter = match (verify, marks) {
                (true, Some(m)) => BucketIter::marked(raw, m),
                _ => BucketIter::new(raw, verify.then_some((col, v + 1))),
            };
            f(v, &mut iter)
        });
    }

    /// 値が `lo..=hi` の live な entity の数 (`pull_range(lo, hi).len()` と同じ数)。 dense の値は bucket の live の数を
    /// 足すだけで entity を読まない (範囲の中の値の数に比例)。 sparse の値は run から数える (古い entry があれば
    /// Column で確かめる)。
    pub fn count_range(&self, lo: u64, hi: u64) -> usize {
        if lo > hi {
            return 0;
        }
        self.ensure_cylinder_built();
        // #899: 世代 > 0 の entry を置いたことのある Ref の紐は列をなめる
        if self.scan_values() {
            return self.scan_range(lo, hi).len();
        }
        hook::at("range_checked");
        let col = self.col();
        let count = col.count();
        // 世代 > 0 の entry (entity の数より大きい) は Column を読まない
        let n = self.cyl.count_range(lo, hi, |v, e| e < count && stored_at(col, e) == v + 1);
        // 数える間に最初の世代 > 0 の entry が来た (場所の bucket の live を値の数と読みうる): 列で数え直す
        if self.scan_values() {
            return self.scan_range(lo, hi).len();
        }
        n
    }

    /// 値が `lo..=hi` の entity (重複なし、 順は決めない)。 置き場の単位で写す (値の順にたどらない、 全体を並べない):
    /// - 古い entry の無い bucket と sparse の run の区間はそのまま写す (確かめも並べも無い)
    /// - 古い entry のある bucket は、 今の値がちょうどその値かを Column で確かめる。 同じ entity が 2 つあるのは書き換えで
    ///   戻ってきた時 (往復) だけで、 2 つ目は頭 (昇順の部分) より後ろにある。 頭は確かめて隣の重複を落とすだけ、 後ろは
    ///   確かめた分だけ並べて、 後ろの中の重複と頭にあるものを落とす (頭は跳びながら探す)
    /// - 古い entry のある sparse は、 今の値が sparse の区間の中かを Column で確かめ (値の列は読まない)、 通った eid の重複を最後に
    ///   落とす ([`dedup_eids`]: 往復した entity や、 区間の中で値が動いた entity の古い entry も通るので)。 区間どうしは重ならず
    ///   bucket の値とも重ならないので、 ほかの区間・bucket の分と重なることは無い
    ///
    /// ([`pull_range`](Self::pull_range) は全部を Column で確かめ、 全部を eid の順に並べる)。
    pub fn pull_range_unordered(&self, lo: u64, hi: u64) -> Vec<u32> {
        if lo > hi {
            return Vec::new();
        }
        self.ensure_cylinder_built();
        // #899: 世代 > 0 の entry を置いたことのある Ref の紐は列をなめる
        if self.scan_values() {
            return self.scan_range(lo, hi).into_iter().map(|p| p.1).collect();
        }
        hook::at("range_checked");
        let col = self.col();
        let count = col.count();
        let mut out = Vec::new();
        // 古い entry のある sparse で確かめた eid (最後に重複を落とす)
        let mut loose = Vec::new();
        self.cyl.for_each_part(lo, hi, |part| match part {
            Part::Bucket { eids, verify: false, .. } | Part::Run { eids, verify: false, .. } => out.extend_from_slice(eids),
            // 前に照らした時から書き込みの無い bucket は、 詰め直して詰め直した後の版を写す (渡された `eids` は詰め直す前の版。
            // 読み手は epoch で止まらないので、 この閉包の間は前の版も読める)
            Part::Bucket { value, .. } if self.compact_if_reread(value) => {
                let (mut eids, verify) = self.cyl.read_to_vec_verify(value);
                if verify {
                    // 詰め直した後に書き手が触った: `pull` と同じく照らして並べ、 往復の重複を落とす
                    eids.retain(|&e| e < count && stored_at(col, e) == value + 1);
                    crate::append_bucket::sort_appended(&mut eids);
                    eids.dedup();
                }
                out.extend_from_slice(&eids);
            }
            // 古い印がそろった bucket は印の立った entry を飛ばして写す (Column の確かめも重複落としも無い)
            Part::Bucket { eids, verify: true, marks: Some(m), .. } => crate::append_bucket::copy_unmarked(eids, m, &mut out),
            Part::Bucket { value, eids, verify: true, marks: None } => {
                push_live_once(col, value, &self.drop_late_gen(eids, count), &mut out)
            }
            Part::Run { lo, hi, eids, verify: true } => loose.extend(eids.iter().copied().filter(|&e| {
                // #899: 世代 > 0 の entry (entity の数より大きい) は Column を読まない
                let s = if e < count { stored_at(col, e) } else { 0 };
                s != 0 && lo < s && s - 1 <= hi
            })),
        });
        if !loose.is_empty() {
            dedup_eids(&mut loose);
            out.extend_from_slice(&loose);
        }
        // #899: 写す間に最初の世代 > 0 の entry が来た (entry を entity として写しうる): 列で読み直す
        if self.scan_values() {
            return self.scan_range(lo, hi).into_iter().map(|p| p.1).collect();
        }
        out
    }

    /// 値が `lo..=hi` の entity (eid の昇順・重複なし)。 索引の範囲 (dense は bucket を範囲の分、 大きな値は
    /// run の二分探索) を Column の現在値で確かめる。
    pub fn pull_range(&self, lo: u64, hi: u64) -> Vec<u32> {
        if lo > hi {
            return Vec::new();
        }
        self.ensure_cylinder_built();
        // #899: 世代 > 0 の entry を置いたことのある Ref の紐は列をなめる (entity の順・重複なし)
        if self.scan_values() {
            return self.scan_range(lo, hi).into_iter().map(|p| p.1).collect();
        }
        hook::at("range_checked");
        let col = self.col();
        let count = col.count();
        let mut out = self.cyl.range_raw(lo, hi);
        // 写した後に最初の世代 > 0 の entry が来ていたら列で読み直す (写した後に見る)
        if self.scan_values() {
            return self.scan_range(lo, hi).into_iter().map(|p| p.1).collect();
        }
        out.retain(|&eid| {
            // #899: 世代 > 0 の entry (entity の数より大きい) は Column を読まない
            if eid >= count {
                return false;
            }
            let s = stored_at(col, eid);
            // stored = 値 + 1 (0 = 未設定)
            s != 0 && lo < s && s - 1 <= hi
        });
        out.sort_unstable();
        out.dedup();
        out
    }

    /// eid `lo..hi` の値 (`None` = 未設定)。 64 bit 列でも読める集計用の走査 (u32 の SIMD 経路の代わり)。
    pub fn for_each_in(&self, lo: u32, hi: u32, mut f: impl FnMut(u32, u64)) {
        let col = self.col();
        let end = hi.min(col.count());
        for eid in lo..end {
            let s = stored_at(col, eid);
            if s != 0 {
                f(eid, s - 1);
            }
        }
    }

    /// [`for_each_in`](Self::for_each_in) の cell を Acquire で読む形 (cell ごとに [`get_value32`](Self::get_value32) /
    /// `get_by_id` と同じ読み)。 なめた値で答えを決める所が、 なめてから 1 行ずつ読み直さずに済む (#949)。
    pub fn for_each_in_acquire(&self, lo: u32, hi: u32, mut f: impl FnMut(u32, u64)) {
        let col = self.col();
        let end = hi.min(col.count());
        for eid in lo..end {
            let s = stored_sync(col, eid);
            if s != 0 {
                f(eid, s - 1);
            }
        }
    }

    /// 列の長さ (値を書いたことのある一番大きい eid + 1)。 [`entities_with_value`](Self::entities_with_value) がなめる数。
    pub fn column_len(&self) -> u32 {
        self.col().count()
    }

    /// 値が tie された全 entity（= column 非ゼロ走査）。O(next_eid) で重い。
    pub fn entities_with_value(&self) -> Vec<u32> {
        let col = self.col();
        let count = col.count();
        let mut result = Vec::new();
        for eid in 0..count {
            let stored = stored_at(col, eid);
            if stored != 0 {
                result.push(eid);
            }
        }
        result
    }

    /// value の live 件数 (= pull 結果の件数、正確)。planner の pivot 選択用。
    /// request12 で raw (stale 込み over-count) から live 基準に変更 — churn 後も
    /// 最小スライスを正しく選べる。
    pub fn slice_len(&self, value: impl CellValue) -> usize {
        let Some(value) = value.cell_value() else { return 0 };
        // #1076: 組んでいない紐は組まずに列をなめて数える
        if self.scan_cold() {
            return value.checked_add(1).map_or(0, |want| Cells::of(self.col()).eq_count(want));
        }
        // #899: 鍵が場所の紐の bucket の live は世代を問わない数。 live を使うのは、 世代 0 の値 (鍵 = 値) で、 その場所に世代 > 0
        // の entry を置いたことが無い時だけ (それ以外は引いて数える。 使い回した場所の数だけ = 使い回していない場所の数は O(1)、 PR
        // #907 の読み直し D)。 印は live を読んだ **後** で見る (live の store は Release、 ここは Acquire: 最初の世代 > 0 の entry を
        // 数えた live を読んだなら印も見える、 `tests/loom_ref_gen_mark.rs`)。 bit は live を読んだ後で読み直す (`with_ref_bits`)
        if self.gens.get().is_some() {
            let n = self.with_ref_bits(|bits| match ref_key(bits, value) {
                // u32 を越える値は Ref の cell に無い
                None => Some(0),
                Some(key) if key == value => {
                    self.cyl.dense_live_len_acquire(value).filter(|_| bits == 0 || !self.slot_has_gen(value))
                }
                Some(_) => None,
            });
            return n.unwrap_or_else(|| {
                hook::at("slice_len_pulls");
                self.pull(value).len()
            });
        }
        match self.cyl.dense_live_len(value) {
            Some(n) => n,
            // sparse の値は件数を持たない: 引いて数える (sparse に置くのは、 値の種類が多い列か、 配列を伸ばすほど
            // 溜まっていない値なので、 1 値あたりの件数は小さい)
            None => self.pull(value).len(),
        }
    }

    /// 入っている値を列挙（順序保証なし、churn 時は stale 含む近似）。
    pub fn unique_values(&self) -> Vec<u64> {
        self.ensure_cylinder_built();
        // #899: 鍵が場所の紐 (世代 > 0 の entry がある) は鍵 ≠ 値: 列をなめる
        if self.scan_values() {
            return self.scan_unique_values();
        }
        let vals = self.cyl.unique_values();
        // 読む間に最初の世代 > 0 の entry が来た (鍵を値として返しうる): なめ直す
        if self.scan_values() {
            return self.scan_unique_values();
        }
        vals
    }

    /// #255: cylinder を**組まずに**、 column の設定済み cell の値を `f` に渡す (eid 順、
    /// 重複あり)。 `ensure_cylinder_built` と同じ走査を cylinder insert 抜きで行うので、
    /// 集めた集合は `unique_values()` と一致する。 writer open 時の LeafStore free-list
    /// 再構成用 — 以前は `unique_values()` 経由で leaf を持つ全 himo の index を eager に
    /// 組んでいた (117 himo / 9211 entity の DB で open +150 ms / drop +100 ms)。
    ///
    /// 走査は非 atomic な raw view (`values_u32`) なので、 **書き込みと並走しない場面**
    /// (open 直後) でだけ使うこと。
    pub fn for_each_set_value(&self, mut f: impl FnMut(u64)) {
        let col = self.col();
        if col.value_size == 8 {
            for eid in 0..col.count() {
                let stored = stored_at(col, eid);
                if stored != 0 {
                    f(stored - 1);
                }
            }
            return;
        }
        for &stored in col.values_u32() {
            if stored != 0 {
                f(stored as u64 - 1);
            }
        }
    }

    /// `for_each_set_value` の (eid, 値) 版。 同じく書き込みと並走しない場面 (open 直後) でだけ使うこと。
    pub fn for_each_set_cell(&self, mut f: impl FnMut(u32, u64)) {
        let col = self.col();
        for eid in 0..col.count() {
            let stored = stored_at(col, eid);
            if stored != 0 {
                f(eid, stored - 1);
            }
        }
    }

    /// cylinder (in-memory index) が組まれているか = **writer が以後それを維持するか**
    /// (#270)。 観測用 (#255 / #270 の gate)。
    pub fn cylinder_built(&self) -> bool {
        self.cyl_built.load(Ordering::Acquire)
    }

    /// 総件数 (live 基準、churn があっても正確 — request12)。
    pub fn total(&self) -> usize {
        self.ensure_cylinder_built();
        self.cyl.total_live()
    }

    /// Cylinder の eid backing 総 bytes（メモリ観測用、#95）。
    /// **未 build なら組まずに 0** (#270) — 観測 API が観測対象を確保しないため。
    pub fn cyl_backing_bytes(&self) -> usize {
        if !self.cyl_built.load(Ordering::Acquire) {
            return 0;
        }
        self.cyl.backing_bytes()
    }

    pub fn delta_eids(&self) -> &[u32] {
        &[]
    }
    pub fn delta_is_empty(&self) -> bool {
        true
    }
    pub fn delta_needs_rebuild(&self) -> bool {
        false
    }

    pub fn rebuild_cylinder(&self) {}

    pub fn scan(&self, value: impl CellValue) -> Vec<u32> {
        let Some(value) = value.cell_value() else { return Vec::new() };
        let col = self.col();
        let count = col.count();
        let target = value + 1;
        let mut result = Vec::new();
        for eid in 0..count {
            let stored = stored_at(col, eid);
            if stored == target {
                result.push(eid);
            }
        }
        result
    }

    pub fn sync(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    /// heap buffer 上の static backing (grower 無し = 全 commit 済み) の region。 8 byte にそろえる (`u8` の Vec は
    /// 1 byte そろえで、 列の cell と header の atomic の参照が Miri で 「そろっていない」 UB になる。 本物の列は mmap の上)。
    fn heap_region(bytes: usize) -> Region {
        let words = Box::leak(vec![0u64; bytes.div_ceil(8)].into_boxed_slice());
        unsafe { Region::new(words.as_mut_ptr().cast::<u8>(), bytes) }
    }

    /// heap buffer 上に static backing の store を作る。 leaf_store の `make_store` と同じ idiom。
    fn make_store(max_entities: u32) -> HimoStore {
        HimoStore::init(heap_region(64 * 1024), ValueType::Number, 0, max_entities, false)
    }

    /// #1080: 位置の印のある列を組む時の確保が、 列の大きさ (`max_entities`) ではなく書いた行の数に比例する。 前は位置の表を列の
    /// 大きさ × 4 B の匿名 mmap で 1 回で取った (2 億で 800 MB)。 Linux の既定 (overcommit 0) はメモリ + swap を明らかに超える 1 回の
    /// 確保を断り、 取れなければ黙って印なしに落ちた。
    ///
    /// 小さい machine を、 子 process の address space の上限 (今の大きさ + 512 MiB) で作る (印の表の確保は heap を通らない mmap
    /// だったので、 heap を数えるだけでは前の形を落とせない)。 その中で 2 億の列に印を宣言して 1 万行を書き、 組んで、 書き換える。
    /// 印が効いていて、 数えた thread の確保の最大 1 回と生きている量の最大が小さい。
    ///
    /// Linux だけ (review [4]): 今の大きさを `/proc/self/status` の VmSize で読み、 `RLIMIT_AS` で絞る。 macOS は `/proc` が無く、
    /// `RLIMIT_AS` は `RLIMIT_RSS` と同じ番号で address space の上限として効かない (XNU) ので、 前の形 (heap を通らない匿名 mmap)
    /// を落とす測りを置けない。 Windows の libc には `setrlimit` が無い。
    #[test]
    #[cfg(target_os = "linux")]
    fn a_marked_column_of_a_large_reservation_is_built_in_a_small_address_space() {
        const CHILD: &str = "ENCHUDB_TEST_1080_CHILD";
        const NAME: &str = "himo_store::tests::a_marked_column_of_a_large_reservation_is_built_in_a_small_address_space";
        if std::env::var_os(CHILD).is_none() {
            let out = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", NAME, "--nocapture", "--test-threads=1"])
                .env(CHILD, "1")
                .output()
                .unwrap();
            let text = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
            assert!(out.status.success() && text.contains("1 passed"), "子 process の試験が通らない:\n{text}");
            eprint!("{}", text.lines().filter(|l| l.starts_with("#1080")).map(|l| format!("{l}\n")).collect::<String>());
            return;
        }
        let vm = std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| s.lines().find(|l| l.starts_with("VmSize:"))?.split_whitespace().nth(1)?.parse::<u64>().ok())
            .expect("VmSize")
            * 1024;
        let cap = vm + (512 << 20);
        // SAFETY: setrlimit は渡した struct を読むだけ
        let r = unsafe { libc::setrlimit(libc::RLIMIT_AS, &libc::rlimit { rlim_cur: cap, rlim_max: libc::RLIM_INFINITY }) };
        assert_eq!(r, 0, "address space の上限を置けない");
        const MAX: u32 = 200_000_000;
        const N: u32 = 10_000;
        crate::test_alloc::Counting::start();
        let hs = HimoStore::init(heap_region(64 * 1024), ValueType::Number, 0, MAX, false);
        assert!(!hs.declare_marks(true), "組む前は効いていない");
        for e in 0..N {
            assert!(hs.set(e, (e % 20) as u64));
        }
        hs.build_index_now();
        let _ = hs.pull(0u32);
        for e in (0..N).step_by(7) {
            assert!(hs.set(e, ((e + 1) % 20) as u64));
        }
        let got = hs.pull(3u32);
        let counts = crate::test_alloc::Counting::stop();
        assert!(hs.marks_live(), "予約 2 億の列の印が組む時に取れず、 印なしに落ちた");
        let want: Vec<u32> = (0..N).filter(|&e| if e % 7 == 0 { (e + 1) % 20 == 3 } else { e % 20 == 3 }).collect();
        let mut got = got;
        got.sort_unstable();
        assert_eq!(got, want, "書き換えの後の読み");
        eprintln!("#1080: largest single allocation {} B, heap peak {} B", counts.largest, counts.peak);
        assert!(counts.largest < 1 << 20, "予約に比例する 1 回の確保: {} B", counts.largest);
        assert!(counts.peak < 16 << 20, "生きている heap の最大: {} B", counts.peak);
    }

    /// 位置の印を宣言した列だけ、 書き換えの後の読みが Column の確かめを飛ばす (印の立った entry を飛ばして写す)。 答えは
    /// どちらも列をなめた答えと同じ (3 つの読みで)。 宣言した列も読み直しが続けば詰め直す (印の立った entry を物理的に落とす)。
    #[test]
    fn marks_declared_reads_skip_the_column_check() {
        const N: u32 = 12_000;
        for declared in [false, true] {
            let hs = make_store(N);
            if declared {
                assert!(!hs.declare_marks(true), "組む前は効いていない");
            }
            for e in 0..N {
                assert!(hs.set(e, (e % 20) as u64));
            }
            hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
            let _ = hs.pull(0u32); // 索引を組む
            assert_eq!(hs.marks_live(), declared, "宣言した列だけ組む時に印の表を取る");
            // 7 の倍数の行を書き換える (7 と 20 は互いに素なので、 どの値の bucket からも出ていく行がある)
            for e in (0..N).step_by(7) {
                assert!(hs.set(e, ((e / 7) % 20) as u64));
            }
            let value = |e: u32| if e.is_multiple_of(7) { (e / 7) % 20 } else { e % 20 };
            let want: Vec<u32> = (0..N).filter(|&e| value(e) == 3).collect();
            let (raw, needs, stale) = hs.cyl.read_to_vec_marked(3);
            assert!(stale, "[{declared}] 対照: 書き換えの後は古い entry がある");
            assert_eq!(needs, !declared, "[{declared}] 印を宣言した列だけ Column の確かめが要らない");
            if declared {
                let mut r = raw.clone();
                r.sort_unstable();
                assert_eq!(r, want, "印で飛ばした写しは live だけ");
            } else {
                assert!(raw.len() > want.len(), "対照: 宣言が無ければ古い entry 込みで写す");
            }
            for how in 0..4 {
                let mut got = match how {
                    0 | 3 => hs.pull(3u32),
                    1 => {
                        let mut out = Vec::new();
                        hs.pull_into(3u32, &mut out);
                        out
                    }
                    _ => hs.pull_range_unordered(3, 3),
                };
                got.sort_unstable();
                assert_eq!(got, want, "[{declared}] 読み {how}");
            }
            // 書き込みの無いまま読み直すと詰め直す (印のある列も)
            assert!(!hs.cyl.bucket_needs_verify(3), "[{declared}] 読み直しで詰め直す");
            let mut g = hs.pull(3u32);
            g.sort_unstable();
            assert_eq!(g, want, "[{declared}] 詰め直した後");
        }
    }

    /// 位置の印は、 bucket の backing を伸ばしても (古い印を写す) 詰め直しても (組み直した backing も印を持つ) 効いたまま。 伸ばした
    /// backing が印を落とすと、 「印は全部そろっている」 のまま出ていった entity を写す (答えが変わる)。 詰め直した backing が印を
    /// 持たないと、 読みが Column で確かめる道に戻る (答えは同じ、 速さだけ)。
    #[test]
    fn marks_survive_growing_and_compacting_the_bucket() {
        let hs = make_store(64);
        assert!(!hs.declare_marks(true));
        for e in 0..4 {
            assert!(hs.set(e, 1));
        }
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        let _ = hs.pull(1u32); // 索引を組む (値 1 の bucket は 4 件分)
        assert!(hs.marks_live());
        assert!(hs.set(0, 2)); // 位置 0 に古い印
        for e in 4..12 {
            assert!(hs.set(e, 1)); // backing を 4 → 8 → 16 に伸ばす
        }
        let (mut raw, needs, stale) = hs.cyl.read_to_vec_marked(1);
        raw.sort_unstable();
        assert!(stale, "前提: 古い entry がある");
        assert!(!needs, "伸ばした後も印はそろっている");
        assert_eq!(raw, (1..12).collect::<Vec<u32>>(), "伸ばした backing が古い印を落とした");
        hs.compact_now(); // 詰め直す (読み直しの詰め直しと同じ組み直し)
        assert!(!hs.cyl.bucket_needs_verify(1), "前提: 詰め直した");
        assert!(hs.set(1, 2));
        let (mut raw, needs, stale) = hs.cyl.read_to_vec_marked(1);
        raw.sort_unstable();
        assert!(stale, "前提: 古い entry がある");
        assert!(!needs, "詰め直した backing が印を持たない (読みが Column で確かめる道に戻った)");
        assert_eq!(raw, (2..12).collect::<Vec<u32>>());
    }

    /// `walk_values` の値ごとの [`BucketIter`] が、 bucket を写さずに置いてある順・重複なし・Column で確かめた live だけを
    /// 出す: 組んだ後に足した entry、 出ていった古い entry、 同じ値に戻った entity の重複 (往復) を混ぜて、 全部の cell を読んだ
    /// 答えと顔ぶれで比べる (同じ値の中の順は問わない)。 途中で止めた時 (先頭 k 件) も、 k 件ちょうど・重複なし・その値の live。
    #[test]
    fn walk_values_yields_sorted_live_eids_without_copying_the_bucket() {
        let n = if cfg!(miri) { 120u32 } else { 4_000 };
        let hs = make_store(n);
        let mut s = 0x9E37_79B9_7F4A_7C15u64;
        let mut rnd = move || {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            s
        };
        for e in 0..n {
            assert!(hs.set(e, rnd() % 8));
        }
        // 索引を組む (組んだ時の bucket は eid の昇順)
        assert_eq!(hs.count_range(0, 7), n as usize);
        // 書き換え (後ろに順番外で足す + 古い entry)、 往復 (同じ値の bucket に同じ eid が 2 つ)、 消し
        for _ in 0..n / 2 {
            let e = (rnd() % n as u64) as u32;
            assert!(hs.set(e, rnd() % 8));
        }
        for e in (0..n).step_by(37) {
            let v = hs.get_value(e).unwrap();
            assert!(hs.set(e, (v + 1) % 8));
            assert!(hs.set(e, v));
        }
        for e in (0..n).step_by(53) {
            hs.remove(e);
        }
        let want = |v: u64| -> Vec<u32> { (0..n).filter(|&e| hs.get_value(e) == Some(v)).collect() };
        for desc in [false, true] {
            let mut seen = Vec::new();
            hs.walk_values(0, u64::MAX, desc, |v, it| {
                let mut got: Vec<u32> = it.collect();
                got.sort_unstable();
                assert_eq!(got, want(v), "値 {v} (並べ直して比べる。 並べる前の重複は並べた後も隣り合って残る)");
                seen.push(v);
                ControlFlow::Continue(())
            });
            let mut vals: Vec<u64> = (0..8).filter(|&v| !want(v).is_empty()).collect();
            if desc {
                vals.reverse();
            }
            assert_eq!(seen, vals, "値の順 desc={desc}");
        }
        // 先頭 k 件で止める
        for k in [1usize, 5, 50] {
            let mut got = Vec::new();
            hs.walk_values(3, 3, false, |_, it| {
                got.extend(it.take(k));
                ControlFlow::Break(())
            });
            let all = want(3);
            assert_eq!(got.len(), k.min(all.len()), "k={k}: 数");
            let mut uniq = got.clone();
            uniq.sort_unstable();
            uniq.dedup();
            assert_eq!(uniq.len(), got.len(), "k={k}: 重複");
            assert!(got.iter().all(|e| all.contains(e)), "k={k}: 値 3 の live でない eid");
        }
    }

    /// #414: 列の header が一度もディスクに届いていない (作った直後に電源が落ちた = 全部ゼロ) region を開いても
    /// 落ちない。 旧 `Column::load` は value_size 0 の列を組み、 open の Leaf の free-list 再構成
    /// (`for_each_set_value` → `values_u32` の assert) で panic した。 書かれていない列として開き、 書ける。
    #[test]
    fn load_of_never_written_header_is_an_empty_column() {
        for ht in [ValueType::Leaf, ValueType::Number, ValueType::Number64] {
            let hs = HimoStore::load(heap_region(64 * 1024), ht, 0, 64, false).unwrap();
            let mut n = 0;
            hs.for_each_set_value(|_| n += 1);
            assert_eq!(n, 0, "{ht:?}");
            assert!(hs.set(3, 7), "{ht:?}");
            assert_eq!(hs.get_value(3), Some(7), "{ht:?}");
        }
    }

    /// 値のある cell の数 (`present_count`) が、 書き手 3 経路 (`set` / `remove` / `restore`) の組む前・組んだ後と、 開いた
    /// 紐 (`load`。 最初に引いた時に列を数える。 その前に書いた分も入る) で、 書くたびに列を数えた数と合う。 `restore` は
    /// workspace の中に呼び手が無いので、 ここでだけ見る。
    #[test]
    fn present_count_follows_every_writer() {
        let words = Box::leak(vec![0u64; 64 * 1024 / 8].into_boxed_slice());
        let ptr = words.as_mut_ptr().cast::<u8>();
        let region = || unsafe { Region::new(ptr, 64 * 1024) };
        let chk = |hs: &HimoStore, want: u64, at: &str| {
            assert_eq!(hs.entities_with_value().len() as u64, want, "{at}: 対照 (列を数えた数)");
            assert_eq!(hs.present_count(), want, "{at}");
        };
        let hs = HimoStore::init(region(), ValueType::Number, 0, 64, false);
        chk(&hs, 0, "空");
        // 組む前 (門の中の書き手)
        assert!(hs.set(0, 7));
        chk(&hs, 1, "set");
        assert!(hs.set(1, 7));
        chk(&hs, 2, "set 2 つ目");
        assert!(hs.set(1, 8));
        chk(&hs, 2, "書き換え");
        assert!(hs.set(1, 8));
        chk(&hs, 2, "同じ値");
        hs.remove(1);
        chk(&hs, 1, "remove");
        hs.remove(1);
        chk(&hs, 1, "無い値の remove");
        hs.restore(3, 8);
        chk(&hs, 2, "restore で置く");
        hs.restore(3, 9);
        chk(&hs, 2, "restore で書き換え");
        hs.restore(0, 0);
        chk(&hs, 1, "restore で外す");
        // 組んだ後 (配列の中の値と、 sparse の大きな値)
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        assert_eq!(hs.pull(8), vec![3]);
        assert!(hs.cylinder_built());
        assert!(hs.set(4, 7));
        chk(&hs, 2, "組んだ後の set");
        assert!(hs.set(5, 1 << 20));
        chk(&hs, 3, "組んだ後の set (sparse)");
        assert!(hs.set(5, 1 << 21));
        chk(&hs, 3, "sparse の書き換え");
        assert!(hs.set(4, 1 << 22));
        chk(&hs, 3, "配列の値から sparse の値へ");
        hs.remove(4);
        chk(&hs, 2, "組んだ後の remove (sparse)");
        hs.remove(3);
        chk(&hs, 1, "組んだ後の remove (配列の中)");
        hs.restore(6, 3);
        chk(&hs, 2, "組んだ後の restore で置く");
        hs.restore(5, 0);
        chk(&hs, 1, "組んだ後の restore で外す");
        assert!(hs.set(7, 2));
        chk(&hs, 2, "組んだ後の set 2 つ目");
        drop(hs);
        // 開いた紐: 数を引く前に書いた分 (2 足して 1 引く) も入る
        let re = HimoStore::load(region(), ValueType::Number, 0, 64, false).unwrap();
        assert!(re.set(10, 1));
        assert!(re.set(11, 1));
        re.remove(6);
        chk(&re, 3, "開いて書いた後 (値は 7 と 10 と 11)");
        re.restore(12, 5);
        chk(&re, 4, "数えた後の restore");
        re.remove(7);
        chk(&re, 3, "数えた後の remove");

        // 門が閉じている間に来た書き手 (組む前の write_lock の道): 放した後に書く set と remove も数に入る
        let hs = make_store(64);
        assert!(hs.set(1, 5));
        let wait = std::time::Duration::from_millis(100);
        let g = hs.write_guard();
        assert!(!finishes_while(|| hs.remove(1), wait, || drop(g)), "write_guard を持つ間に remove が書いた");
        chk(&hs, 0, "write_lock の道の remove");
        let g = hs.write_guard();
        assert!(!finishes_while(|| assert!(hs.set(2, 6)), wait, || drop(g)), "write_guard を持つ間に set が書いた");
        assert!(!hs.cylinder_built());
        chk(&hs, 1, "write_lock の道の set");
    }

    /// #270: **writer 3 経路 (`set` / `remove` / `restore`) はどれも cylinder を組まない**。
    ///
    /// `restore` は workspace 内に caller が無い (oplog rollback 用の pub API) ので、
    /// gate 漏れを捕まえられるのはこの unit test だけ。 漏れると rollback 1 回で index が
    /// 組まれ、 以後の bulk load 全体が維持モードに戻る (= #270 の 1.2GB が復活する)。
    #[test]
    fn writers_never_build_the_cylinder() {
        let hs = make_store(64);
        assert!(!hs.cylinder_built(), "init は未 build で始まる");

        assert!(hs.set(0, 7));
        assert!(hs.set(1, 7));
        assert!(hs.set(2, 9));
        assert!(!hs.cylinder_built(), "set が組んでいる");

        hs.remove(2);
        assert!(!hs.cylinder_built(), "remove が組んでいる");

        // restore: eid 3 に「元は 7 だった」を書き戻す (stored = value + 1)。
        hs.restore(3, 8);
        assert!(!hs.cylinder_built(), "restore が組んでいる (#270 の gate 漏れ)");

        // 組む前に書いた 3 本 (0/1 は set、 3 は restore) を遅延構築が全部拾う。
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        let mut got = hs.pull(7);
        got.sort_unstable();
        assert_eq!(got, vec![0, 1, 3], "遅延構築が write を取りこぼした");
        assert!(hs.cylinder_built(), "pull で初めて組む");
        assert!(hs.pull(9).is_empty(), "remove した値が残っている");

        // 組んだ後は writer が維持する (= 従来どおり)。
        assert!(hs.set(4, 7));
        let mut got = hs.pull(7);
        got.sort_unstable();
        assert_eq!(got, vec![0, 1, 3, 4], "build 後の write が index に入っていない");
    }

    /// `pull_into` は `pull` と同じ entity を (呼び手が先に積んだ分の後ろに) 足す。 書き換え・外しで古い entry の
    /// ある bucket (verify する経路)、 sparse の値 (2^20 以上)、 組む前 (遅延構築) を含む。
    #[test]
    fn pull_into_matches_pull_and_keeps_the_prefix() {
        let hs = make_store(4096);
        let big = 5_000_000u64; // DENSE_CAP (2^20) 以上 = sparse
        for e in 0..3000u32 {
            let e64 = e as u64;
            assert!(hs.set(e, if e % 5 == 0 { big + e64 % 2 } else { e64 % 7 }));
        }
        let check = |label: &str| {
            for v in (0..7u64).chain([big, big + 1, 99]) {
                let mut want = hs.pull(v);
                want.sort_unstable();
                let mut out = vec![u32::MAX, u32::MAX];
                hs.pull_into(v, &mut out);
                assert_eq!(&out[..2], &[u32::MAX, u32::MAX], "{label}: 先に積んだ分を変えた (値 {v})");
                let mut got = out[2..].to_vec();
                got.sort_unstable();
                assert_eq!(got, want, "{label}: 値 {v}");
            }
        };
        check("組む前");
        // 組んだ後の書き換え (古い entry が残る) と外し
        for e in (0..3000u32).step_by(3) {
            let e64 = e as u64;
            assert!(hs.set(e, if e % 2 == 0 { (e64 + 1) % 7 } else { big + (e64 + 1) % 2 }));
        }
        for e in (1..3000u32).step_by(11) {
            hs.remove(e);
        }
        // 行って戻った (A → B → A) entity: bucket に重複が残る
        for e in (2..3000u32).step_by(13) {
            let v = hs.get_value(e);
            assert!(hs.set(e, 6));
            if let Some(v) = v {
                assert!(hs.set(e, v));
            }
        }
        check("書き換えの後");
    }

    fn make_store64(max_entities: u32) -> HimoStore {
        let bytes = 16 + max_entities as usize * 8 + 64;
        HimoStore::init(heap_region(bytes), ValueType::Number64, 0, max_entities, false)
    }

    /// 大きな値 (sparse run) と小さな値 (dense bucket) を混ぜた書き込み / 書き換え / 削除の後でも、
    /// `pull` / `slice_len` / `unique_count` / `total` が Column の中身と一致する。 sparse の古い entry
    /// が半分を超えるたびに組み直される (件数が膨らまない) こと。
    /// verify の要る bucket の `pull` / `pull_into` は eid の昇順・重複なしで、 列をなめた答えと同じ。 並べるのは bucket の後ろだけ
    /// (`sort_appended`。 bucket は 「組んだ時・組み直した時の昇順 + 後ろに足した順番外」)。 書き換えを続け、 組み直しの前・後の両方で
    /// 見る (verify の要らない読みは追記順のままなので、 中身だけ比べる)。 `pull_into` は前に別の中身が入った buffer の後ろに足す。
    /// 負の対照: verify の要る読みのうち、 並べる前の写し (`read_to_vec_verify`) が昇順でないものがある (後ろだけ並べる道を通る)
    #[test]
    fn verified_pull_is_sorted_after_churn() {
        const N: u32 = 12_000; // make_store の region (64 KB) に入る数
        let hs = make_store(N);
        let mut cells = vec![0u32; N as usize];
        let mut x = 0x2545_f491_4f6c_dd1du64;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for e in 0..N {
            let v = (next() % 20) as u32;
            assert!(hs.set(e, v as u64));
            cells[e as usize] = v;
        }
        let _ = hs.pull(0u32); // 索引を組んでから (以後 writer が維持する)
        let (mut verified, mut unsorted_raw) = (0usize, 0usize);
        for round in 0..8 {
            // 1 round = 人数の半分の書き換え (2 round ほどで、 値ごとの bucket が組み直される)
            for _ in 0..N / 2 {
                let e = (next() % N as u64) as u32;
                let v = (next() % 20) as u32;
                assert!(hs.set(e, v as u64));
                cells[e as usize] = v;
            }
            for v in 0..20u32 {
                let want: Vec<u32> = (0..N).filter(|&i| cells[i as usize] == v).collect();
                let (raw, needs, stale) = hs.cyl.read_to_vec_marked(v as u64);
                let got = hs.pull(v);
                let mut into = vec![u32::MAX, 7];
                hs.pull_into(v, &mut into);
                assert_eq!(&into[..2], &[u32::MAX, 7], "pull_into が前の中身を変えた");
                if stale {
                    verified += 1;
                    unsorted_raw += usize::from(!raw.is_sorted());
                    if needs {
                        assert!(got.windows(2).all(|w| w[0] < w[1]), "round {round} 値 {v}: verify した pull が昇順・重複なしでない");
                        assert!(into[2..].windows(2).all(|w| w[0] < w[1]), "round {round} 値 {v}: verify した pull_into が昇順・重複なしでない");
                    } else {
                        // 古い印で飛ばした読み: 並べないが、 往復した entity の古い方は印で落ちるので重複は無い
                        let mut g = got.clone();
                        g.sort_unstable();
                        assert!(g.windows(2).all(|w| w[0] < w[1]), "round {round} 値 {v}: 印で飛ばした pull に重複");
                        let mut g = into[2..].to_vec();
                        g.sort_unstable();
                        assert!(g.windows(2).all(|w| w[0] < w[1]), "round {round} 値 {v}: 印で飛ばした pull_into に重複");
                    }
                }
                let mut g = got.clone();
                g.sort_unstable();
                assert_eq!(g, want, "round {round} 値 {v}: pull");
                let mut g = into[2..].to_vec();
                g.sort_unstable();
                assert_eq!(g, want, "round {round} 値 {v}: pull_into");
            }
        }
        assert!(verified >= 50 && unsorted_raw >= 10, "負の対照: 古い entry のある読み {verified}・並べる前が昇順でない読み {unsorted_raw} が少ない");
    }

    /// 読み手の詰め直し (`compact_if_reread`): 書き手の詰め直しの線 (古い entry が半分) に届かない churn の後、 書き込みの無いまま
    /// 同じ bucket を 3 回目に読む時に、 先に詰め直してから照らさずに読む。 1・2 回目の読み・間に書き込みのあった読み (入る / 出て
    /// いく)・値の鍵を誰かが持っている時の読みでは詰め直さない (鍵は待たない)。 詰め直すのは読んだ bucket だけ。 どの読みの答えも
    /// 列をなめた答えと同じ。 `pull` / `pull_into` / `pull_range_unordered` の 3 つの読みで。
    #[test]
    fn rereading_a_churned_bucket_compacts_it() {
        const N: u32 = 12_000; // make_store の region (64 KB) に入る数
        for how in ["pull", "pull_into", "pull_range_unordered"] {
            let hs = make_store(N);
            let mut cells = vec![0u32; N as usize];
            let mut x = 0x2545_f491_4f6c_dd1du64;
            let mut next = || {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x
            };
            for e in 0..N {
                cells[e as usize] = e % 20;
                assert!(hs.set(e, (e % 20) as u64));
            }
            hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
            let _ = hs.pull(0u32); // 索引を組んでから (以後 writer が維持する)
            // 1 割を書き換える: 値ごとの bucket の古い entry は 1 割ほど (書き手は詰め直さない)
            for _ in 0..N / 10 {
                let e = (next() % N as u64) as u32;
                let v = (next() % 20) as u32;
                assert!(hs.set(e, v as u64));
                cells[e as usize] = v;
            }
            let read = |v: u32| -> Vec<u32> {
                let mut got = match how {
                    "pull" => hs.pull(v),
                    "pull_into" => {
                        let mut out = vec![u32::MAX];
                        hs.pull_into(v, &mut out);
                        assert_eq!(out[0], u32::MAX, "pull_into が前の中身を変えた");
                        out.split_off(1)
                    }
                    _ => hs.pull_range_unordered(v as u64, v as u64),
                };
                got.sort_unstable();
                got
            };
            let want = |cells: &[u32], v: u32| -> Vec<u32> { (0..N).filter(|&i| cells[i as usize] == v).collect() };
            let v = 3u32;
            assert!(hs.cyl.bucket_needs_verify(v as u64), "[{how}] 対照: churn の後は照らしが要る");
            assert_eq!(read(v), want(&cells, v), "[{how}] 1 回目");
            assert!(hs.cyl.bucket_needs_verify(v as u64), "[{how}] 1 回目では詰め直さない");
            assert_eq!(read(v), want(&cells, v), "[{how}] 2 回目");
            assert!(hs.cyl.bucket_needs_verify(v as u64), "[{how}] 2 回目では詰め直さない");
            // 間に値 v の bucket から出ていく書き込み (live だけが動く)
            let e = (0..N).find(|&i| cells[i as usize] == v).unwrap();
            assert!(hs.set(e, 5));
            cells[e as usize] = 5;
            assert_eq!(read(v), want(&cells, v), "[{how}] 出ていく書き込みの後");
            assert_eq!(read(v), want(&cells, v), "[{how}] 出ていく書き込みの後の 2 回目");
            assert!(hs.cyl.bucket_needs_verify(v as u64), "[{how}] 間に出ていく書き込みがあれば数え直す");
            // 間に値 v の bucket に入る書き込み (len が動く)
            let e = (0..N).find(|&i| cells[i as usize] != v).unwrap();
            assert!(hs.set(e, v as u64));
            cells[e as usize] = v;
            assert_eq!(read(v), want(&cells, v), "[{how}] 入る書き込みの後");
            assert_eq!(read(v), want(&cells, v), "[{how}] 入る書き込みの後の 2 回目");
            assert!(hs.cyl.bucket_needs_verify(v as u64), "[{how}] 間に入る書き込みがあれば数え直す");
            {
                let _held = hs.vlocks().lock_pair(Some(v as u64), None);
                assert_eq!(read(v), want(&cells, v), "[{how}] 鍵を持たれている時の 3 回目");
                assert!(hs.cyl.bucket_needs_verify(v as u64), "[{how}] 鍵を持たれていれば詰め直さない");
            }
            assert_eq!(read(v), want(&cells, v), "[{how}] 書き込みの無い 4 回目");
            assert!(!hs.cyl.bucket_needs_verify(v as u64), "[{how}] 鍵が空いた後の照らしの前に詰め直す");
            assert_eq!(read(v), want(&cells, v), "[{how}] 詰め直した後");
            assert!(hs.cyl.bucket_needs_verify(4), "[{how}] 読んでいない bucket は詰め直さない");
            // 詰め直した後の書き込みは今まで通り (照らしが要る bucket に戻る)
            let e = (0..N).find(|&i| cells[i as usize] == v).unwrap();
            assert!(hs.set(e, 4));
            cells[e as usize] = 4;
            assert!(hs.cyl.bucket_needs_verify(v as u64), "[{how}] 詰め直した後の書き込み");
            assert_eq!(read(v), want(&cells, v), "[{how}] 詰め直した後の書き込みの後");
            assert_eq!(read(4), want(&cells, 4), "[{how}] 値 4");
        }
    }

    /// 長い bucket (`REREAD_EARLY_LEN` 件以上) は、 書き込みの無い照らしの 2 回目で詰め直す (短い bucket は 3 回目、
    /// `rereading_a_churned_bucket_compacts_it`)。 間に書き込みがあれば数え直す。 答えは列をなめた答えと同じ。
    #[test]
    fn long_bucket_compacts_on_the_second_read() {
        const N: u32 = 12_000; // make_store の region (64 KB) に入る数。 値 8 つで 1 値 1500 件
        let hs = make_store(N);
        let mut cells: Vec<u32> = (0..N).map(|e| e % 8).collect();
        for e in 0..N {
            assert!(hs.set(e, (e % 8) as u64));
        }
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        let _ = hs.pull(0u32);
        for e in (0..N).step_by(10) {
            let v = (cells[e as usize] + 1) % 8;
            assert!(hs.set(e, v as u64));
            cells[e as usize] = v;
        }
        let want = |cells: &[u32], v: u32| -> Vec<u32> { (0..N).filter(|&i| cells[i as usize] == v).collect() };
        let read = |v: u32| {
            let mut got = hs.pull(v);
            got.sort_unstable();
            got
        };
        let v = 2u32;
        assert!(want(&cells, v).len() >= REREAD_EARLY_LEN, "前提: 長い bucket");
        assert!(hs.cyl.bucket_needs_verify(v as u64), "前提: 照らしが要る");
        assert_eq!(read(v), want(&cells, v), "1 回目");
        assert!(hs.cyl.bucket_needs_verify(v as u64), "1 回目では詰め直さない");
        let e = (0..N).find(|&i| cells[i as usize] == v).unwrap();
        assert!(hs.set(e, 3));
        cells[e as usize] = 3;
        assert_eq!(read(v), want(&cells, v), "書き込みの後");
        assert!(hs.cyl.bucket_needs_verify(v as u64), "間に書き込みがあれば数え直す");
        // 入りと出が 1 つずつ (live は差し引き同じ、 len だけ動く) でも数え直す
        let e_in = (0..N).find(|&i| cells[i as usize] != v).unwrap();
        assert!(hs.set(e_in, v as u64));
        cells[e_in as usize] = v;
        let e_out = (0..N).find(|&i| cells[i as usize] == v && i != e_in).unwrap();
        assert!(hs.set(e_out, 3));
        cells[e_out as usize] = 3;
        assert_eq!(read(v), want(&cells, v), "入りと出の後");
        assert!(hs.cyl.bucket_needs_verify(v as u64), "入りと出が 1 つずつでも数え直す");
        assert_eq!(read(v), want(&cells, v), "書き込みの無い 2 回目");
        assert!(!hs.cyl.bucket_needs_verify(v as u64), "長い bucket は 2 回目で詰め直す");
        assert_eq!(read(v), want(&cells, v), "詰め直した後");
        assert_eq!(read(3), want(&cells, 3), "値 3");
    }

    /// #1076: 組んでいない紐のなめ (cell を atomic に読む) は、 門を通る書き手 (組んでいない紐の書き手は write_lock を取らない) と
    /// 並んでも data race にならない。 CI の Miri の段で回す (名前は module の道まで書く)。 答えは書く前か後の値を持つ行だけ、
    /// 書き換えない行は揺れない。 なめる間は組まない。 4 B と 8 B の列。
    #[test]
    fn cold_scan_reads_beside_a_writer() {
        let n: u32 = if cfg!(miri) { 48 } else { 4_000 };
        for wide in [false, true] {
            let hs = if wide { make_store64(n) } else { make_store(n) };
            for e in 0..n {
                assert!(hs.set(e, u64::from(10 + e % 2)));
            }
            let evens: Vec<u32> = (0..n).step_by(2).collect();
            std::thread::scope(|s| {
                let hs = &hs;
                s.spawn(move || {
                    for round in 0..3u32 {
                        for e in (1..n).step_by(2) {
                            hs.set(e, u64::from(11 + (round + 1) % 2));
                        }
                    }
                });
                for _ in 0..3 {
                    hs.scanned.store(0, Ordering::Relaxed);
                    assert_eq!(hs.pull(10u64), evens, "書き換えない行が揺れた");
                    assert!(hs.pull(11u64).iter().all(|e| e % 2 == 1), "値 11 を持ったことの無い行");
                    let mut out = vec![u32::MAX];
                    hs.pull_into(12u64, &mut out);
                    assert!(out[1..].iter().all(|e| e % 2 == 1), "値 12 を持ったことの無い行");
                    assert!(hs.slice_len(11u64) <= (n / 2) as usize);
                    assert!(!hs.cylinder_built(), "なめる間に組んだ");
                }
            });
        }
    }

    /// 読み手の詰め直しも書き手の詰め直しと同じく値の鍵の下: 詰め直しの途中 (割り込み点で止めた) に、 別の値の書き手は待たずに
    /// 書け、 同じ値の bucket に触る書き手は詰め直しが終わるまで待つ。 終わった後の cylinder は列と一致する。 CI の Miri の段でも
    /// 回す (詰め直しの照合の読みと、 別の値の書き手の store が並ぶ。 値の鍵だけを取り合い、 parking_lot の lock は取り合わない)。
    #[test]
    fn read_compaction_holds_the_value_lock() {
        // bucket は `COMPACT_MIN_LEN` (64) 件以上
        let n: u32 = if cfg!(miri) { 200 } else { 1_000 };
        let hs = make_store(n + 2);
        for e in 0..n {
            assert!(hs.set(e, 0));
        }
        assert!(hs.set(n, 2));
        assert!(hs.set(n + 1, 3));
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        assert_eq!(hs.pull(0).len(), n as usize); // 索引を組む
        // 値 0 の bucket から 1 割を値 1 へ (書き手は詰め直さない)
        for e in 0..n / 10 {
            assert!(hs.set(e, 1));
        }
        assert!(hs.cyl.bucket_needs_verify(0), "前提: 照らしが要る");
        // 1・2 回目の照らした読み (3 回目の前に詰め直す)
        assert_eq!(hs.pull(0).len(), (n - n / 10) as usize);
        assert_eq!(hs.pull(0).len(), (n - n / 10) as usize);
        let go = std::sync::Arc::new(AtomicBool::new(false));
        let same_done = std::sync::Arc::new(AtomicBool::new(false));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        std::thread::scope(|s| {
            let (hs, go_r) = (&hs, go.clone());
            let reader = s.spawn(move || {
                hook::set("read_compacting", move || {
                    entered_tx.send(()).unwrap();
                    while !go_r.load(Ordering::Acquire) {
                        std::thread::yield_now();
                    }
                });
                // 書き込みの無い 3 回目 = 先に詰め直す。 詰め直した後に下の同じ値の書き手が入りうるので、 答えはどちらか
                let mut got = hs.pull(0);
                got.sort_unstable();
                let before: Vec<u32> = (n / 10..n).collect();
                let mut after = before.clone();
                after.insert(0, n / 10 - 1);
                assert!(got == before || got == after, "詰め直した読みの答え ({} 件)", got.len());
            });
            // 割り込み点に来なかったら (詰め直さなかったら)、 読み手の thread が終わって送り手が消え、 ここで落ちる
            entered_rx.recv().expect("前提: 読み手の詰め直しの割り込み点に来た");
            // 別の値の書き手 (鍵は値 2 と 3) は待たない
            assert!(hs.set(n, 3));
            // 同じ値の bucket に触る書き手 (値 1 → 0、 鍵は値 0 と 1) は詰め直しが終わるまで待つ
            let done = same_done.clone();
            let writer = s.spawn(move || {
                assert!(hs.set(n / 10 - 1, 0));
                done.store(true, Ordering::Release);
            });
            std::thread::sleep(std::time::Duration::from_millis(50));
            assert!(!same_done.load(Ordering::Acquire), "同じ値の書き手は詰め直しの間は待つ");
            go.store(true, Ordering::Release);
            reader.join().unwrap();
            writer.join().unwrap();
        });
        let mut got = hs.pull(0);
        got.sort_unstable();
        let mut want: Vec<u32> = (n / 10..n).collect();
        want.insert(0, n / 10 - 1);
        assert_eq!(got, want, "値 0");
        let mut got = hs.pull(1);
        got.sort_unstable();
        assert_eq!(got, (0..n / 10 - 1).collect::<Vec<_>>(), "値 1");
        assert!(hs.pull(2).is_empty(), "値 2");
        let mut got = hs.pull(3);
        got.sort_unstable();
        assert_eq!(got, vec![n, n + 1], "値 3");
    }

    #[test]
    fn sparse_runs_stay_exact_under_churn() {
        const N: u32 = 400;
        let hs = make_store64(N);
        let mut cells: Vec<Option<u64>> = vec![None; N as usize];
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let vals = [3u64, 9, crate::lockfree_cylinder::DENSE_CAP as u64 + 1, 1 << 33, 1 << 40, u64::MAX - 2];
        let _ = hs.pull(0u32); // 索引を組んでから (以後 writer が維持する)
        for step in 0..20_000 {
            let e = (next() % N as u64) as u32;
            match next() % 5 {
                0 => {
                    hs.remove(e);
                    cells[e as usize] = None;
                }
                1 => {
                    // restore: 別の値の stored 形式を書き戻す
                    let v = vals[(next() % vals.len() as u64) as usize];
                    hs.restore(e, v + 1);
                    cells[e as usize] = Some(v);
                }
                _ => {
                    let v = vals[(next() % vals.len() as u64) as usize];
                    assert!(hs.set(e, v));
                    cells[e as usize] = Some(v);
                }
            }
            if step % 997 == 0 || step == 19_999 {
                for &v in &vals {
                    let want: Vec<u32> = (0..N).filter(|&i| cells[i as usize] == Some(v)).collect();
                    // dense の bucket は verify が要らない時は追記順で返す (並びは約束しない)
                    let mut got = hs.pull(v);
                    got.sort_unstable();
                    assert_eq!(got, want, "step {step}: pull {v}");
                    assert_eq!(hs.slice_len(v), want.len(), "step {step}: slice_len {v}");
                }
                let distinct = vals.iter().filter(|&&v| cells.contains(&Some(v))).count();
                assert_eq!(hs.unique_count() as usize, distinct, "step {step}: unique_count");
                assert_eq!(hs.total(), cells.iter().filter(|c| c.is_some()).count(), "step {step}: total");
            }
        }
        // 古い entry が溜まり続けていない (組み直しが効いている)
        assert!(hs.cyl.sparse_range(0, u64::MAX).len() < 3 * N as usize, "sparse の entry が膨らんでいる");
        hs.compact_now();
        let live = cells.iter().filter(|c| c.is_some_and(|v| v >= crate::lockfree_cylinder::DENSE_CAP as u64)).count();
        assert_eq!(hs.cyl.sparse_range(0, u64::MAX).len(), live, "compact_now 後に古い entry が残る");
    }

    /// #373: dense の配列の窓の中でもまばらな値は sparse に置き、 行が溜まると配列を伸ばして dense へ移す。 その
    /// 移動を書き込み / 書き換え / 削除 / restore の途中で何度も踏んでも、 `pull` / `pull_range` / `slice_len` /
    /// `unique_count` / `total` が Column の中身と一致する (移す時に古い entry・重複を live に数えない)。
    #[test]
    fn values_moving_from_sparse_to_dense_stay_exact_under_churn() {
        const N: u32 = 6_000;
        let hs = make_store64(N);
        let mut cells: Vec<Option<u64>> = vec![None; N as usize];
        let mut x = 0x2545_f491_4f6c_dd1du64;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        // 3 / 9 は最初から dense、 2_000 / 2_003 / 5_000 / 70_000 は窓の中だが遠い (溜まるまで sparse)、 残りは窓の外
        let vals = [3u64, 9, 2_000, 2_003, 5_000, 70_000, crate::lockfree_cylinder::DENSE_CAP as u64 + 1, 1 << 33];
        let _ = hs.pull(0u32); // 索引を組んでから (以後 writer が維持する)
        let mut was_sparse = [false; 3];
        for step in 0..60_000 {
            let e = (next() % N as u64) as u32;
            // 遠い値に寄せる (溜まって配列が伸びるように)
            let pick = |r: u64| vals[if r % 4 == 0 { (r / 4) as usize % vals.len() } else { 2 + (r / 4) as usize % 3 }];
            match next() % 6 {
                0 => {
                    hs.remove(e);
                    cells[e as usize] = None;
                }
                1 => {
                    let v = pick(next());
                    hs.restore(e, v + 1);
                    cells[e as usize] = Some(v);
                }
                _ => {
                    let v = pick(next());
                    assert!(hs.set(e, v));
                    cells[e as usize] = Some(v);
                }
            }
            for (k, v) in [2_000u64, 2_003, 5_000].into_iter().enumerate() {
                was_sparse[k] |= !hs.cyl.is_dense(v);
            }
            if step % 1_499 == 0 || step == 59_999 {
                for &v in &vals {
                    let want: Vec<u32> = (0..N).filter(|&i| cells[i as usize] == Some(v)).collect();
                    let mut got = hs.pull(v);
                    got.sort_unstable();
                    assert_eq!(got, want, "step {step}: pull {v}");
                    assert_eq!(hs.slice_len(v), want.len(), "step {step}: slice_len {v}");
                }
                for (lo, hi) in [(0u64, 2_001), (1_000, 80_000), (2_003, 2_003), (4_000, u64::MAX - 1)] {
                    let want: Vec<u32> = (0..N).filter(|&i| cells[i as usize].is_some_and(|v| lo <= v && v <= hi)).collect();
                    assert_eq!(hs.pull_range(lo, hi), want, "step {step}: pull_range {lo}..={hi}");
                }
                let distinct = vals.iter().filter(|&&v| cells.contains(&Some(v))).count();
                assert_eq!(hs.unique_count() as usize, distinct, "step {step}: unique_count");
                assert_eq!(hs.total(), cells.iter().filter(|c| c.is_some()).count(), "step {step}: total");
            }
        }
        // 前提: 遠い値は最初 sparse に置かれ、 途中で dense に移った
        assert_eq!(was_sparse, [true; 3], "遠い値が最初から dense だった (移動を踏んでいない)");
        for v in [2_000u64, 2_003, 5_000] {
            assert!(hs.cyl.is_dense(v), "{v} が dense に移っていない");
        }
    }

    /// 観測 API が観測対象を確保しない (#270)。
    #[test]
    fn cyl_backing_bytes_does_not_build() {
        let hs = make_store(64);
        assert!(hs.set(0, 7));
        assert_eq!(hs.cyl_backing_bytes(), 0, "未 build なら 0");
        assert!(!hs.cylinder_built(), "観測が cylinder を組んでしまった");
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        let _ = hs.pull(7);
        assert!(hs.cyl_backing_bytes() > 0, "build 後は実 backing を返す");
    }

    /// `f` を別 thread で走らせ、 `wait` の間に終わったか。 終わっていなければ `release` を呼んでから終わるのを待つ。
    fn finishes_while(f: impl FnOnce() + Send, wait: std::time::Duration, release: impl FnOnce()) -> bool {
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            let h = s.spawn(|| {
                f();
                done.store(true, Ordering::SeqCst);
            });
            let deadline = std::time::Instant::now() + wait;
            while !done.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            let finished = done.load(Ordering::SeqCst);
            release();
            h.join().unwrap();
            finished
        })
    }

    /// 2026-10-11: cylinder を組んでいない紐の書き手 (set / remove) は write_lock を取らずに門を通る。
    #[test]
    fn unindexed_writers_pass_the_gate_without_the_lock() {
        let hs = make_store(64);
        assert!(hs.set(1, 5));
        let held = hs.write_lock.lock();
        let ok = finishes_while(
            || {
                assert!(hs.set(2, 6));
                hs.remove(1);
            },
            std::time::Duration::from_secs(2),
            || drop(held),
        );
        assert!(ok, "組んでいない紐の書き手が write_lock を待った");
        assert_eq!((hs.get_value(1), hs.get_value(2)), (None, Some(6)));
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        assert_eq!(hs.pull(6), vec![2]);
        assert!(hs.cylinder_built());
    }

    /// 2026-10-11 (`value_locks`): cylinder を組んだ紐の書き手は、 古い値と新しい値が配列の中なら値の鍵だけを取る
    /// (write_lock を持たれていても書ける)。 対照 3 つ: 同じ値の鍵を持たれていると待つ / 関係の無い値の鍵では待たない /
    /// sparse の値の書き手は write_lock を待つ。
    #[test]
    fn indexed_writers_take_value_locks_not_the_write_lock() {
        let hs = make_store(64);
        assert!(hs.set(1, 5));
        assert!(hs.set(2, 6));
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        assert_eq!(hs.pull(6), vec![2]);
        assert!(hs.cylinder_built());
        let wait = std::time::Duration::from_millis(100);
        let held = hs.write_lock.lock();
        let ok = finishes_while(
            || {
                assert!(hs.set(3, 6));
                assert!(hs.set(1, 6));
                hs.remove(2);
            },
            std::time::Duration::from_secs(2),
            || drop(held),
        );
        assert!(ok, "組んだ紐の、 配列の中の値の書き手が write_lock を待った");
        let mut got = hs.pull(6);
        got.sort_unstable();
        assert_eq!(got, vec![1, 3]);
        assert!(hs.pull(5).is_empty());
        // 前提: 5 と 6 は配列の中 (下の 3 つは鍵だけで書く道を通る)。 鍵の番号は 5 / 6 / 9 で別
        {
            let guard = epoch::pin();
            assert!(hs.cyl.in_array(5, &guard) && hs.cyl.in_array(6, &guard));
        }
        // 対照: 新しい値の鍵を持たれていると待つ
        let held = hs.vlocks().lock_pair(Some(5), None);
        let ok = finishes_while(|| assert!(hs.set(4, 5)), wait, || drop(held));
        assert!(!ok, "対照: 新しい値の鍵を持たれていても書けた");
        // 対照: 古い値の鍵を持たれていると待つ (古い bucket に印を付けて詰め直すのは、 その値の書き手 1 本)
        let held = hs.vlocks().lock_pair(Some(6), None);
        let ok = finishes_while(|| assert!(hs.set(3, 5)), wait, || drop(held));
        assert!(!ok, "対照: 古い値の鍵を持たれていても書けた");
        // 関係の無い値の鍵では待たない
        let held = hs.vlocks().lock_pair(Some(9), None);
        let ok = finishes_while(|| assert!(hs.set(1, 5)), std::time::Duration::from_secs(2), || drop(held));
        assert!(ok, "関係の無い値の鍵で待った");
        // 対照: 配列を伸ばす書き手は全部の鍵を取る (関係の無い値の鍵でも待つ。 配列を写す間に他の書き手が bucket を
        // 置くと、 新しい配列から消える)
        let grow = {
            let guard = epoch::pin();
            (10..1024u64).find(|&v| !hs.cyl.in_array(v, &guard) && hs.cyl.would_grow(v, &guard)).expect("前提: 伸ばす値")
        };
        assert_ne!(grow as usize % crate::value_locks::STRIPES, 9);
        let held = hs.vlocks().lock_pair(Some(9), None);
        let ok = finishes_while(|| assert!(hs.set(6, grow)), wait, || drop(held));
        assert!(!ok, "対照: 配列を伸ばす書き手が全部の鍵を取らなかった");
        assert!(hs.cyl.is_dense(grow), "前提: 配列が伸びた");
        // 対照: sparse の値 (dense の窓 2^20 の外) の書き手は write_lock を待つ
        let far = 1u64 << 30;
        let held = hs.write_lock.lock();
        let ok = finishes_while(|| assert!(hs.set(7, far)), wait, || drop(held));
        assert!(!ok, "対照: sparse の値の書き手が write_lock を待たなかった");
        let mut got = hs.pull(5);
        got.sort_unstable();
        assert_eq!(got, vec![1, 3, 4]);
        assert!(hs.pull(6).is_empty());
        assert_eq!(hs.pull(grow), vec![6]);
        assert_eq!(hs.pull(far), vec![7]);
    }

    /// 組んだ紐の `write_guard` (並びの索引の構築) と `write_barrier` (購読の登録) は、 鍵で書く書き手も止める
    /// (全部の鍵を取る)。 値の鍵の中で書きかけの書き手が居る間は返らない (書き手を鍵の中で止めて窓を踏む)。
    #[test]
    fn barrier_waits_for_a_writer_inside_the_value_locks() {
        let hs = make_store(64);
        assert!(hs.set(1, 5));
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        let _ = hs.pull(5);
        assert!(hs.cylinder_built());
        let g = hs.write_guard();
        let ok = finishes_while(|| assert!(hs.set(2, 5)), std::time::Duration::from_millis(100), || drop(g));
        assert!(!ok, "組んだ紐の write_guard を持つ間に、 鍵で書く書き手が書いた");
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let passed = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            let w = s.spawn(|| {
                hook::set("inside_value_locks", move || {
                    entered_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                });
                assert!(hs.set(3, 5));
            });
            entered_rx.recv().unwrap();
            let b = s.spawn(|| {
                hs.write_barrier();
                passed.store(true, Ordering::SeqCst);
            });
            std::thread::sleep(std::time::Duration::from_millis(50));
            // 書き手を放してから確かめる (先に assert すると、 落ちた時に書き手が止まったままになる)
            let early = passed.load(Ordering::SeqCst);
            go_tx.send(()).unwrap();
            w.join().unwrap();
            b.join().unwrap();
            assert!(!early, "鍵の中の書き手が書き終える前に barrier が返った");
        });
        let mut got = hs.pull(5);
        got.sort_unstable();
        assert_eq!(got, vec![1, 2, 3]);
    }

    /// 消しで古い entry が半分に届いた bucket を 1 回詰め直し、 その後の消しは (古い entry がまた半分に届くまで) 詰め直さない。
    /// 詰め直すかは書き手の len の写し (`AppendBucket::writer_len`) で決めるので、 写しが詰め直した後の長さに戻らないと、
    /// 詰め直した後の消しのたびに詰め直す (組み直しの手間が消しのたびに乗る)。
    #[test]
    fn removes_compact_once_per_half() {
        const N: u32 = 2 * COMPACT_MIN_LEN as u32;
        let hs = make_store(256);
        for e in 0..N {
            assert!(hs.set(e, 0));
        }
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        assert_eq!(hs.pull(0).len(), N as usize);
        assert!(hs.cylinder_built());
        for e in 0..N / 2 - 1 {
            hs.remove(e);
        }
        assert_eq!(hs.cyl.slice_len(0), N as usize, "古い entry が半分に届く前は詰め直さない");
        hs.remove(N / 2 - 1);
        assert_eq!(hs.cyl.slice_len(0), N as usize / 2, "半分に届いた消しで詰め直す");
        for e in N / 2..N / 2 + 10 {
            hs.remove(e);
        }
        assert_eq!(hs.cyl.slice_len(0), N as usize / 2, "詰め直した後の消し 10 本では詰め直さない");
        let mut got = hs.pull(0);
        got.sort_unstable();
        assert_eq!(got, (N / 2 + 10..N).collect::<Vec<_>>());
    }

    /// 組んだ紐の詰め直しは、 他の値の書き手が並んで列を書いている間に、 照合 (`keep`) で列を読む。 列全体の `&[u8]` を
    /// 作る読み (`stored_at`) だと、 並んだ書き手の atomic store と data race になるので、 照合は atomic に読む
    /// (`stored_sync`)。 **Miri の上でだけ意味がある test**: 詰め直しの直前で書き手を止め (割り込み点)、 その間に別の値の
    /// 書き手が書き、 同期を作らずに (Relaxed の印) 詰め直しを進める。 並べて書く test (下) では、 この重なりを Miri が
    /// 踏まなかった (照合を `stored_at` に戻しても通った、 2026-10-11)。
    #[test]
    fn compaction_reads_cells_atomically_while_other_writers_store() {
        const N: u32 = 2 * COMPACT_MIN_LEN as u32;
        let hs = make_store(256);
        for e in 0..N {
            assert!(hs.set(e, 0));
        }
        // 別の値の書き手が書く cell (値 2 → 3)。 3 も組む前に入れておく (配列の外の値だと、 書き手は配列を伸ばす道で
        // 全部の鍵を待ち、 詰め直しの途中で止めた書き手の鍵を待って進まない)
        assert!(hs.set(N, 2));
        assert!(hs.set(N + 1, 3));
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        assert_eq!(hs.pull(0).len(), N as usize);
        assert!(hs.cylinder_built());
        {
            let guard = epoch::pin();
            assert!((0..4).all(|v| hs.cyl.in_array(v, &guard)), "前提: 値 0..4 は配列の中");
        }
        // 値 0 の bucket から半分 − 1 本を値 1 へ (古い entry が半分に届かないので、 まだ詰め直さない)
        for e in 0..N / 2 - 1 {
            assert!(hs.set(e, 1));
        }
        let go = std::sync::Arc::new(AtomicBool::new(false));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        std::thread::scope(|s| {
            let (hs, go_a) = (&hs, go.clone());
            let a = s.spawn(move || {
                hook::set("compacting", move || {
                    entered_tx.send(()).unwrap();
                    // 同期を作らずに待つ (Relaxed): 下の書き手の store と、 詰め直しの照合の読みが並ぶ
                    while !go_a.load(Ordering::Relaxed) {
                        std::thread::yield_now();
                    }
                });
                // 古い entry が半分に届く = 値 0 の bucket を詰め直す (鍵は値 0 と 1)
                assert!(hs.set(N / 2 - 1, 1));
            });
            // 割り込み点に来なかったら (詰め直さなかったら)、 書き手の thread が終わって送り手が消え、 ここで落ちる
            entered_rx.recv().expect("前提: 詰め直しの割り込み点に来た");
            // 別の値の書き手 (鍵は値 2 と 3、 詰め直す側の 0 / 1 と別なので待たない)
            assert!(hs.set(N, 3));
            go.store(true, Ordering::Relaxed);
            a.join().unwrap();
        });
        let mut got = hs.pull(0);
        got.sort_unstable();
        assert_eq!(got, (N / 2..N).collect::<Vec<_>>());
        let mut got = hs.pull(1);
        got.sort_unstable();
        assert_eq!(got, (0..N / 2).collect::<Vec<_>>());
        assert!(hs.pull(2).is_empty());
        let mut got = hs.pull(3);
        got.sort_unstable();
        assert_eq!(got, vec![N, N + 1]);
    }

    /// 組んだ紐の書き手が並んで書いても、 cylinder は列とちょうど一致する。 書き手 4 本が別々の eid を書き換え続ける
    /// (配列の中の値・sparse の値・配列を伸ばす値・消す)。 並んで barrier と全部の bucket の詰め直し (`compact_now`) と
    /// 読み手も回す。 区切りごとに全員を止めて、 cylinder (値ごとの `pull` と件数、 total、 unique_count) を列を
    /// `get_value` でなめる走査と照らす (詰め直しと古い印が重なってできる、 次の古い印で隠れる食い違いも捕まえるため)。
    /// 最後は書き手が最後に書いた値の写し (shadow) とも照らす。 前提 (対照): 途中で配列が伸びた (伸ばす値が最後は dense)。
    #[test]
    fn indexed_writers_racing_keep_the_cylinder_exact() {
        const THREADS: u32 = 4;
        const EIDS: u32 = 2_000;
        let far = 1u64 << 40;
        // 配列の中 (0..4、 少ない値に集めて同じ bucket の書き手を重ねる)、 sparse (窓の外 2 つ)、 窓の中で配列の外
        // (組んだ時の配列の先、 溜まると配列が伸びる)
        let values: Vec<u64> = (0..4).chain([far, far + 1]).chain((0..16).map(|i| 3_000 + i)).collect();
        let rounds = if cfg!(miri) { 1 } else { 10 };
        let phases = if cfg!(miri) { 2 } else { 20 };
        let ops = if cfg!(miri) { 100 } else { 1_000 };
        // 食い違いは panic せずに返す (区切りの途中で panic すると、 他の thread が区切りの barrier で待ち続ける)
        let check = |hs: &HimoStore, at: &str| -> Result<Vec<Vec<u32>>, String> {
            let mut by_cells = 0usize;
            let mut distinct = 0usize;
            let mut out = Vec::new();
            for &v in &values {
                hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
                let mut got = hs.pull(v);
                got.sort_unstable();
                let by_scan: Vec<u32> = (0..EIDS * THREADS).filter(|&e| hs.get_value(e) == Some(v)).collect();
                if got != by_scan {
                    return Err(format!("{at}: cylinder が列と違う (値 {v}: cylinder {} 件 / 列 {} 件)", got.len(), by_scan.len()));
                }
                if hs.slice_len(v) != by_scan.len() {
                    return Err(format!("{at}: 件数 (値 {v}: {} / 列 {})", hs.slice_len(v), by_scan.len()));
                }
                by_cells += by_scan.len();
                distinct += usize::from(!by_scan.is_empty());
                out.push(by_scan);
            }
            if hs.total() != by_cells {
                return Err(format!("{at}: total {} / 列 {by_cells}", hs.total()));
            }
            if hs.unique_count() as usize != distinct {
                return Err(format!("{at}: unique_count {} / 列 {distinct}", hs.unique_count()));
            }
            Ok(out)
        };
        for round in 0..rounds {
            let hs = HimoStore::init(heap_region(128 * 1024), ValueType::Number64, 0, EIDS * THREADS, false);
            assert!(hs.set(0, 1));
            hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
            let _ = hs.pull(1);
            assert!(hs.cylinder_built());
            let was_sparse = !hs.cyl.is_dense(3_000);
            // 区切りの始まりと終わり (書き手 + 横の thread + この thread)
            let (go, done) = (std::sync::Barrier::new(THREADS as usize + 2), std::sync::Barrier::new(THREADS as usize + 2));
            let writing = std::sync::atomic::AtomicU32::new(0);
            let mut failure: Option<String> = None;
            let shadow: Vec<(Vec<Option<u64>>, usize)> = std::thread::scope(|s| {
                let writers: Vec<_> = (0..THREADS)
                    .map(|t| {
                        let (hs, go, done, writing, values) = (&hs, &go, &done, &writing, &values);
                        s.spawn(move || {
                            let mut last = vec![None; EIDS as usize];
                            let mut bad = 0usize;
                            // eid 0 は組む前に書いた (thread 0 の写しにも入れる)
                            if t == 0 {
                                last[0] = Some(1);
                            }
                            let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ (round << 8 | u64::from(t));
                            for _ in 0..phases {
                                go.wait();
                                for _ in 0..ops {
                                    x ^= x << 13;
                                    x ^= x >> 7;
                                    x ^= x << 17;
                                    let i = (x % u64::from(EIDS)) as usize;
                                    let eid = i as u32 * THREADS + t;
                                    if x >> 60 == 0 {
                                        hs.remove(eid);
                                        last[i] = None;
                                    } else {
                                        // 配列の中の値を多めに、 伸ばす値も十分に (溜まって配列が伸びるまで)
                                        let pick = (x >> 32) % 100;
                                        let v = if pick < 60 {
                                            values[(pick % 4) as usize]
                                        } else if pick < 64 {
                                            values[4 + (pick % 2) as usize]
                                        } else {
                                            values[6 + (pick % 16) as usize]
                                        };
                                        // 書けない (false) は数えて後で落とす (ここで panic すると区切りで止まる)
                                        bad += usize::from(!hs.set(eid, v));
                                        last[i] = Some(v);
                                    }
                                }
                                writing.fetch_sub(1, Ordering::SeqCst);
                                done.wait();
                            }
                            (last, bad)
                        })
                    })
                    .collect();
                let side = s.spawn(|| {
                    let mut n = 0u32;
                    for _ in 0..phases {
                        go.wait();
                        while writing.load(Ordering::SeqCst) > 0 {
                            hs.write_barrier();
                            if n.is_multiple_of(8) {
                                hs.compact_now();
                            }
                            // Miri では書き手と並ぶ読み手を回さない: 読み手の照合は列全体の `&[u8]` を作って読む (前からの
                            // 既知の別 issue #100。 値の鍵の前の形でも、 書き手と並ぶと Miri は同じ data race を報告する)
                            if !cfg!(miri) {
                                let _ = hs.pull(u64::from(n % 4));
                            }
                            n += 1;
                            std::thread::yield_now();
                        }
                        done.wait();
                    }
                });
                for phase in 0..phases {
                    writing.store(THREADS, Ordering::SeqCst);
                    go.wait();
                    done.wait();
                    if failure.is_none()
                        && let Err(e) = check(&hs, &format!("round {round} 区切り {phase}"))
                    {
                        failure = Some(e);
                    }
                }
                side.join().unwrap();
                writers.into_iter().map(|w| w.join().unwrap()).collect()
            });
            if let Some(e) = failure {
                panic!("{e}");
            }
            assert_eq!(shadow.iter().map(|(_, bad)| bad).sum::<usize>(), 0, "round {round}: 書けなかった set");
            let by_scan = check(&hs, &format!("round {round} 最後")).unwrap_or_else(|e| panic!("{e}"));
            for (v, scan) in values.iter().zip(&by_scan) {
                let mut by_shadow: Vec<u32> = (0..THREADS)
                    .flat_map(|t| {
                        let last = &shadow[t as usize].0;
                        (0..EIDS).filter(move |&i| last[i as usize] == Some(*v)).map(move |i| i * THREADS + t)
                    })
                    .collect();
                by_shadow.sort_unstable();
                assert_eq!(scan, &by_shadow, "round {round}: 列が書き手の写しと違う (値 {v})");
            }
            if !cfg!(miri) {
                assert!(was_sparse && hs.cyl.is_dense(3_000), "round {round}: 前提: 配列が伸びていない");
            }
        }
    }

    /// `write_guard` を持つ間は書き手が待ち (門が閉じて write_lock の道に回る)、 放すと門が開いて lock を取らない道に
    /// 戻る。 組んだ後の紐の門は放しても閉じたまま。
    #[test]
    fn write_guard_stops_writers_and_reopens_the_gate() {
        let hs = make_store(64);
        let g = hs.write_guard();
        assert!(hs.gate_is_closed());
        let ok = finishes_while(|| assert!(hs.set(1, 5)), std::time::Duration::from_millis(100), || drop(g));
        assert!(!ok, "write_guard を持つ間に書き手が書いた");
        assert_eq!(hs.get_value(1), Some(5));
        assert!(!hs.gate_is_closed(), "放した後に門が閉じたまま");
        hs.write_barrier();
        assert!(!hs.gate_is_closed(), "barrier の後に門が閉じたまま");
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        let _ = hs.pull(5);
        assert!(hs.gate_is_closed(), "組んだのに門が開いている");
        hs.write_barrier();
        assert!(hs.gate_is_closed(), "組んだ紐の門を barrier が開けた");
    }

    /// 組む前の書き手と遅延構築が並んでも、 止まった後の cylinder は列とちょうど一致する (取りこぼし・重複なし)。 書き手
    /// 4 本が別々の eid を書き換え続け (値の書き換え・消す・書き戻す)、 途中で読み手が組む。 答えは列を `get_value` で
    /// なめる走査と、 書き手が最後に書いた値の写し (shadow) の 2 経路。
    #[test]
    fn writers_racing_the_lazy_build_all_reach_the_cylinder() {
        const THREADS: u32 = 4;
        const EIDS: u32 = 2_000;
        const VALUES: u64 = 7;
        for round in 0..30u64 {
            let hs = HimoStore::init(heap_region(64 * 1024), ValueType::Number, 0, EIDS * THREADS, false);
            let start = std::sync::Barrier::new(THREADS as usize + 1);
            let shadow: Vec<Vec<Option<u64>>> = std::thread::scope(|s| {
                let writers: Vec<_> = (0..THREADS)
                    .map(|t| {
                        let (hs, start) = (&hs, &start);
                        s.spawn(move || {
                            let mut last = vec![None; EIDS as usize];
                            let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ (round << 8 | u64::from(t));
                            start.wait();
                            for _ in 0..20_000 {
                                x ^= x << 13;
                                x ^= x >> 7;
                                x ^= x << 17;
                                let i = (x % u64::from(EIDS)) as usize;
                                let eid = i as u32 * THREADS + t;
                                if x >> 60 == 0 {
                                    hs.remove(eid);
                                    last[i] = None;
                                } else {
                                    let v = (x >> 32) % VALUES;
                                    assert!(hs.set(eid, v));
                                    last[i] = Some(v);
                                }
                            }
                            last
                        })
                    })
                    .collect();
                start.wait();
                // 書き手が書いている途中で組む
                std::thread::sleep(std::time::Duration::from_micros(200 + 300 * (round % 5)));
                hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
                let _ = hs.pull(0);
                writers.into_iter().map(|w| w.join().unwrap()).collect()
            });
            assert!(hs.cylinder_built());
            for v in 0..VALUES {
                let mut got = hs.pull(v);
                got.sort_unstable();
                let mut by_scan: Vec<u32> = (0..EIDS * THREADS).filter(|&e| hs.get_value(e) == Some(v)).collect();
                by_scan.sort_unstable();
                let mut by_shadow: Vec<u32> = (0..THREADS)
                    .flat_map(|t| {
                        let last = &shadow[t as usize];
                        (0..EIDS).filter(move |&i| last[i as usize] == Some(v)).map(move |i| i * THREADS + t)
                    })
                    .collect();
                by_shadow.sort_unstable();
                assert_eq!(by_scan, by_shadow, "round {round}: 列が書き手の写しと違う (値 {v})");
                assert_eq!(got, by_scan, "round {round}: cylinder が列と違う (値 {v})");
            }
        }
    }

    /// 門の中で書きかけの書き手が居る間は、 遅延構築は scan しない (出るのを待つ)。 thread の運に頼らずに窓を踏む:
    /// 書き手を門に入った直後 (cell を書く前) で止め、 その間に読み手が組み始める。 組む側が待たないと、 scan は書く前の
    /// cell を読み、 書き手は門の道なので cylinder に入れず、 その eid は `pull` から消える (実測 2026-10-11: 門を閉じても
    /// 待たない形にすると、 この test が落ちる)。
    #[test]
    fn lazy_build_waits_for_a_writer_inside_the_gate() {
        let hs = make_store(64);
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let built = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            let w = s.spawn(|| {
                hook::set("inside_gate", move || {
                    entered_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                });
                assert!(hs.set(3, 9));
            });
            entered_rx.recv().unwrap();
            let r = s.spawn(|| {
                hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
                let got = hs.pull(9);
                built.store(true, Ordering::SeqCst);
                got
            });
            std::thread::sleep(std::time::Duration::from_millis(50));
            // 書き手を放してから確かめる (先に assert すると、 落ちた時に書き手が止まったままになる)
            let early = built.load(Ordering::SeqCst);
            go_tx.send(()).unwrap();
            w.join().unwrap();
            let got = r.join().unwrap();
            assert!(!early, "門の中の書き手が書く前に組み終えた");
            assert_eq!(got, vec![3], "組む前に門の中で書いた cell を取りこぼした");
        });
        assert_eq!(hs.pull(9), vec![3]);
    }

    /// barrier (`write_barrier`、 購読の登録) も門の中の書き手が出るまで返らない。
    #[test]
    fn barrier_waits_for_a_writer_inside_the_gate() {
        let hs = make_store(64);
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let passed = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            let w = s.spawn(|| {
                hook::set("inside_gate", move || {
                    entered_tx.send(()).unwrap();
                    go_rx.recv().unwrap();
                });
                assert!(hs.set(5, 1));
            });
            entered_rx.recv().unwrap();
            let b = s.spawn(|| {
                hs.write_barrier();
                passed.store(true, Ordering::SeqCst);
                hs.get_value(5)
            });
            std::thread::sleep(std::time::Duration::from_millis(50));
            let early = passed.load(Ordering::SeqCst);
            go_tx.send(()).unwrap();
            w.join().unwrap();
            let got = b.join().unwrap();
            assert!(!early, "門の中の書き手が書く前に barrier を抜けた");
            assert_eq!(got, Some(1), "barrier の後に門の中で書いた cell が見えない");
        });
        assert!(!hs.gate_is_closed());
    }

    /// #899: Ref の紐 (世代を持つ DB) の円柱は鍵 = 場所、 entry = 世代 << S | entity。 同じ場所に世代の違う値 (消えた行を指したまま
    /// の ref と、 場所を使い回した行を指す ref) が混ざっても、 値を引く読み・場所の全部の世代 / 前の世代を引く読み・数・値の範囲と
    /// 一覧が列をなめた答えと同じ。 世代を持つ前 (bit 0) に組んだ円柱を、 bit が立った後も使い続ける。 場所の bucket は dense
    /// (場所 3_000_000 は窓の外 = sparse の run で同じ)。 組み直し (`compact_now`)・列から組み直した円柱でも同じ。 位置の印 (#578) を
    /// 宣言した列でも同じ (世代 > 0 の entry は位置を持たない = 前の位置を忘れる)。
    #[test]
    fn ref_slot_keys_keep_generations_apart() {
        for marks in [false, true] {
            ref_slot_keys_case(marks);
        }
    }

    fn ref_slot_keys_case(marks: bool) {
        const N: u32 = 4096;
        const S: u32 = 24;
        let words: &'static mut [u64] = Box::leak(vec![0u64; 64 * 1024 / 8].into_boxed_slice());
        let ptr = words.as_mut_ptr().cast::<u8>();
        let region = || unsafe { Region::new(ptr, 64 * 1024) };
        let gens = Arc::new(crate::generation::Generations::off());
        let hs = HimoStore::init(region(), ValueType::Ref, 0, N, false);
        hs.attach_generations(gens.clone());
        hs.declare_marks(marks);
        let slots: Vec<u32> = (0..8).chain([1500, 1600, 3_000_000]).collect();
        let mut x = 0x2545_F491_4F6C_DD1Du64;
        let mut rnd = |n: u64| {
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            x.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
        };
        // 世代を持つ前: 値 = 場所。 円柱を組む
        for e in 0..2000u32 {
            hs.set(e, u64::from(slots[rnd(slots.len() as u64) as usize]));
        }
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        assert_eq!(hs.pull(0u32).len(), hs.scan(0u32).len());
        assert_eq!(hs.marks_live(), marks, "前提: 位置の印");
        assert!(!hs.has_gen.load(Ordering::Relaxed), "前提: 世代 > 0 の entry はまだ無い");
        // 場所の bit が立つ (v15 に移った)
        gens.start(S);
        assert_eq!(hs.ref_bits(), S);
        let check = |hs: &HimoStore, when: &str| {
            let col: Vec<Option<u64>> = (0..N).map(|e| hs.get_value(e)).collect();
            let with = |f: &dyn Fn(u64) -> bool| -> Vec<u32> { (0..N).filter(|&e| col[e as usize].is_some_and(f)).collect() };
            for &s in &slots {
                for g in 0..4u64 {
                    let v = g << S | u64::from(s);
                    let want = with(&|x| x == v);
                    let mut got = hs.pull(v);
                    got.sort_unstable();
                    assert_eq!(got, want, "{when}: pull 値 {v:#x}");
                    let mut buf = vec![u32::MAX];
                    hs.pull_into(v, &mut buf);
                    buf[1..].sort_unstable();
                    assert_eq!(&buf[1..], &want[..], "{when}: pull_into 値 {v:#x}");
                    assert_eq!(hs.slice_len(v), want.len(), "{when}: slice_len 値 {v:#x}");
                    assert_eq!(hs.cylinder_is_dense(v), s < 2000, "{when}: 場所 {s} の bucket が dense でない");
                }
                let mut all = vec![7];
                hs.pull_slot_into(s, None, &mut all);
                all[1..].sort_unstable();
                assert_eq!(&all[1..], &with(&|x| x & ((1 << S) - 1) == u64::from(s))[..], "{when}: 場所 {s} の全部の世代");
                for below in 0..4u32 {
                    let mut old = Vec::new();
                    hs.pull_slot_into(s, Some(below), &mut old);
                    old.sort_unstable();
                    let want = with(&|x| x & ((1 << S) - 1) == u64::from(s) && ((x >> S) as u32) < below);
                    assert_eq!(old, want, "{when}: 場所 {s} の世代 {below} 未満");
                }
            }
            let (lo, hi) = (1u64 << S, (2u64 << S) + 1600);
            assert_eq!(hs.pull_range(lo, hi), with(&|x| (lo..=hi).contains(&x)), "{when}: pull_range");
            assert_eq!(hs.count_range(lo, hi), with(&|x| (lo..=hi).contains(&x)).len(), "{when}: count_range");
            let mut vals: Vec<u64> = col.iter().flatten().copied().collect();
            vals.sort_unstable();
            vals.dedup();
            let mut uv = hs.unique_values();
            uv.sort_unstable();
            assert_eq!(uv, vals, "{when}: unique_values");
            assert_eq!(hs.unique_count() as usize, vals.len(), "{when}: unique_count");
        };
        check(&hs, "bit が立った直後");
        for round in 0..6 {
            for _ in 0..3000 {
                let e = rnd(u64::from(N)) as u32;
                match rnd(10) {
                    0 => hs.remove(e),
                    // 同じ場所の中で世代だけを変える (消えた行を指したままの ref を、 その場所を使い回した行へ指し直す)
                    1..=3 => {
                        let v = match hs.get_value(e) {
                            Some(v) => (v & ((1 << S) - 1)) | (rnd(4) << S),
                            None => u64::from(slots[0]),
                        };
                        assert!(hs.set(e, v));
                    }
                    _ => assert!(hs.set(e, rnd(4) << S | u64::from(slots[rnd(slots.len() as u64) as usize]))),
                }
            }
            check(&hs, &format!("round {round}"));
            if round % 2 == 1 {
                hs.compact_now();
                check(&hs, &format!("round {round} の compact_now の後"));
            }
        }
        assert!(hs.has_gen.load(Ordering::Relaxed), "前提: 世代 > 0 の entry を置いた");
        // 列から組み直す (開き直した時と同じ: 世代の混ざった列を最初から組む)
        // #1076: 組んでいない紐の等値の読み (列をなめる) も同じ答え。 なめた数は読みごとに 0 に戻す (組む数に届かせない)
        let cold = HimoStore::load(region(), ValueType::Ref, 0, N, false).unwrap();
        cold.attach_generations(gens.clone());
        {
            let col: Vec<Option<u64>> = (0..N).map(|e| cold.get_value(e)).collect();
            let with = |f: &dyn Fn(u64) -> bool| -> Vec<u32> { (0..N).filter(|&e| col[e as usize].is_some_and(f)).collect() };
            let reset = || cold.scanned.store(0, Ordering::Relaxed);
            for &s in &slots {
                for g in 0..4u64 {
                    let v = g << S | u64::from(s);
                    let want = with(&|x| x == v);
                    reset();
                    assert_eq!(cold.pull(v), want, "cold: pull 値 {v:#x} (なめは eid の順)");
                    let mut buf = vec![u32::MAX];
                    reset();
                    cold.pull_into(v, &mut buf);
                    assert_eq!(&buf[1..], &want[..], "cold: pull_into 値 {v:#x}");
                    reset();
                    assert_eq!(cold.slice_len(v), want.len(), "cold: slice_len 値 {v:#x}");
                }
                let mut all = vec![7];
                reset();
                assert!(cold.pull_slot_into(s, None, &mut all));
                assert_eq!(&all[1..], &with(&|x| x & ((1 << S) - 1) == u64::from(s))[..], "cold: 場所 {s} の全部の世代");
                for below in 0..4u32 {
                    let mut old = Vec::new();
                    reset();
                    assert!(cold.pull_slot_into(s, Some(below), &mut old));
                    let want = with(&|x| x & ((1 << S) - 1) == u64::from(s) && ((x >> S) as u32) < below);
                    assert_eq!(old, want, "cold: 場所 {s} の世代 {below} 未満");
                }
            }
            assert!(!cold.cylinder_built(), "前提: なめの道を試した");
        }
        let fresh = HimoStore::load(region(), ValueType::Ref, 0, N, false).unwrap();
        fresh.attach_generations(gens.clone());
        fresh.declare_marks(marks);
        fresh.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        check(&fresh, "列から組み直した円柱");
    }

    /// #899: 古い entry の扱いを、 bucket の 「古い entry がある」 印 (`removed`) の無い状態から 1 つずつ確かめる (上の乱数の試験は
    /// 書き換えが多く、 ほとんどの bucket に印が立ったまま読むので、 印を立て損ねても Column の確かめが隠す)。
    /// - 世代 > 0 の値から動く (書き換え / 外す) 時は、 場所の bucket に古い印を立てる (値そのものを鍵にすると、 窓の外 = sparse の
    ///   古い entry に数えて、 bucket の印が立たない = 引く読みが動いた entity を返す)
    /// - 同じ場所の中で世代だけが変わる書き換えが半分を越えて書き手が詰め直す時、 entry を置いた時の値で照らす (場所だけで照らすと、
    ///   世代の古い entry を残したまま印を下ろす)
    #[test]
    fn ref_slot_keys_note_stale_on_the_slot_bucket() {
        const N: u32 = 4096;
        const S: u32 = 24;
        let gens = Arc::new(crate::generation::Generations::off());
        gens.start(S);
        let g1 = |s: u64| 1u64 << S | s;
        let g2 = |s: u64| 2u64 << S | s;
        let sorted = |mut v: Vec<u32>| {
            v.sort_unstable();
            v
        };
        for how in ["retie", "remove", "same_slot"] {
            let hs = HimoStore::init(heap_region(64 * 1024), ValueType::Ref, 0, N, false);
            hs.attach_generations(gens.clone());
            // 場所 5 を世代 1 で指す entity 0..100、 円柱を組んで印を下ろす (詰め直す)
            for e in 0..100u32 {
                hs.set(e, g1(5));
            }
            assert_eq!(hs.pull(g1(5)).len(), 100);
            hs.compact_now();
            assert!(!hs.cyl.bucket_needs_verify(5), "前提: 場所 5 の bucket に古い entry の印が無い");
            match how {
                // 世代 1 の値から別の場所へ (1 件)
                "retie" => {
                    hs.set(0, g1(6));
                    assert_eq!(sorted(hs.pull(g1(5))), (1..100).collect::<Vec<_>>(), "{how}: 動いた entity を引いた");
                }
                // 世代 1 の値を外す (1 件)
                "remove" => {
                    hs.remove(0);
                    assert_eq!(sorted(hs.pull(g1(5))), (1..100).collect::<Vec<_>>(), "{how}: 外した entity を引いた");
                }
                // 同じ場所の中で世代 1 → 2 (古い entry が bucket の半分に届いた所で書き手が詰め直す。 同じ bucket に足し直すので
                // live は減らず、 99 件目を動かす時に届く: 古い entry 99 件 ≥ (長さ 198) / 2)
                _ => {
                    for e in 0..99u32 {
                        hs.set(e, g2(5));
                    }
                    assert!(!hs.cyl.bucket_needs_verify(5), "前提: 書き手が詰め直して印を下ろした");
                    assert_eq!(hs.pull(g1(5)), vec![99], "{how}: 世代 2 に移った entity を世代 1 で引いた");
                    assert_eq!(sorted(hs.pull(g2(5))), (0..99).collect::<Vec<_>>(), "{how}: 世代 2");
                }
            }
        }
    }

    /// PR #907 の読み直し A: 世代を持つ DB の Ref の紐を u32 を越える値で引くと、 場所の bit で切った鍵 (別の値の場所の bucket) を
    /// 読んでいた (release は場所 5 の今の行を指す entity を `2^32 + 5` の答えとして返し、 debug は `ref_entry` の assert で panic)。
    /// Ref の cell に u32 を越える値は無いので、 どの読みも空 / 0。
    #[test]
    fn ref_slot_keys_wide_value_reads_nothing() {
        const S: u32 = 24;
        let gens = Arc::new(crate::generation::Generations::off());
        let hs = HimoStore::init(heap_region(64 * 1024), ValueType::Ref, 0, 4096, false);
        hs.attach_generations(gens.clone());
        for e in 0..10u32 {
            hs.set(e, 5u64);
        }
        assert_eq!(hs.pull(5u64).len(), 10, "前提: 円柱を組んだ");
        gens.start(S);
        hs.set(10, 1u64 << S | 5);
        for wide in [1u64 << 32 | 5, 1u64 << 32 | 1u64 << S | 5, u64::MAX - 1] {
            assert!(hs.pull(wide).is_empty(), "{wide:#x}: 場所 5 の entity を返した");
            let mut out = vec![7];
            hs.pull_into(wide, &mut out);
            assert_eq!(out, vec![7], "{wide:#x}: pull_into");
            assert_eq!(hs.slice_len(wide), 0, "{wide:#x}: slice_len");
            assert!(!hs.cylinder_is_dense(wide), "{wide:#x}: dense");
        }
        assert_eq!(hs.pull(5u64).len(), 10);
        assert_eq!(hs.pull(1u64 << S | 5), vec![10]);
    }

    /// PR #907 の読み直し B: 読み手が場所の bit (0) で鍵を決めた後、 写す前に DB が世代を持ち (bit = S)、 書き手がその場所の bucket に
    /// 世代 > 0 の entry を置く。 写した後で bit を読み直さないと、 entry (`1 << S | e`) を entity として返す (`GenReader::eids` /
    /// Column を範囲の外で読む)。 値を引く読み (`pull` / `pull_into`)・場所の全部の世代 (`pull_slot_into`)・数 (`slice_len`) のどれも。
    #[test]
    fn ref_slot_keys_reread_bits_after_copy() {
        const S: u32 = 24;
        for how in ["pull", "pull_into", "pull_slot_into", "slice_len"] {
            let gens = Arc::new(crate::generation::Generations::off());
            let hs = Arc::new(HimoStore::init(heap_region(64 * 1024), ValueType::Ref, 0, 4096, false));
            hs.attach_generations(gens.clone());
            for e in 0..3u32 {
                hs.set(e, 5u64);
            }
            hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
            assert_eq!(hs.pull(5u64).len(), 3, "前提: 円柱を組んだ");
            assert_eq!(hs.ref_bits(), 0, "前提: 世代を持つ前");
            let (g, h) = (gens.clone(), hs.clone());
            hook::set("ref_bits_read", move || {
                g.start(S);
                // 場所 5 を使い回した行を指す ref (世代 1)
                h.set(3, 1u64 << S | 5);
            });
            let mut got = match how {
                "pull" => hs.pull(5u64),
                "pull_into" => {
                    let mut out = Vec::new();
                    hs.pull_into(5u64, &mut out);
                    out
                }
                "pull_slot_into" => {
                    let mut out = Vec::new();
                    hs.pull_slot_into(5, None, &mut out);
                    out
                }
                _ => vec![0; hs.slice_len(5u64)],
            };
            assert_eq!(hs.ref_bits(), S, "{how}: 前提: 割り込みが走った");
            got.sort_unstable();
            let want: Vec<u32> = match how {
                "pull_slot_into" => vec![0, 1, 2, 3],
                "slice_len" => vec![0; 3],
                _ => vec![0, 1, 2],
            };
            assert_eq!(got, want, "{how}: 世代 > 0 の entry を entity と読んだ / 数えた");
        }
    }

    /// PR #907 の読み直し D: 世代 > 0 の entry を置いたのは場所 5 だけ。 使い回していない場所 (0) の世代 0 の値の数は bucket の live
    /// をそのまま使う (前は紐に 1 本でも世代 > 0 の entry があると全部の値の数を引いて数えた = 会社の社員数に比例)。 場所 5 の数は
    /// 引いて数える (live は世代を問わない数)。 答えはどちらも列と同じ。
    #[test]
    fn ref_slot_keys_count_unreused_slots_from_live() {
        const S: u32 = 24;
        let gens = Arc::new(crate::generation::Generations::off());
        gens.start(S);
        let hs = HimoStore::init(heap_region(64 * 1024), ValueType::Ref, 0, 4096, false);
        hs.attach_generations(gens.clone());
        for e in 0..300u32 {
            hs.set(e, u64::from(e % 3) * 5); // 場所 0 / 5 / 10
        }
        hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
        assert_eq!(hs.pull(0u64).len(), 100, "前提: 円柱を組んだ");
        for e in (1..300u32).step_by(3).take(40) {
            hs.set(e, 1u64 << S | 5); // 場所 5 を世代 1 で
        }
        assert!(hs.has_gen.load(Ordering::Relaxed), "前提: 世代 > 0 の entry を置いた");
        let pulls = |v: u64| {
            let hit = std::rc::Rc::new(std::cell::Cell::new(false));
            let h = hit.clone();
            hook::set("slice_len_pulls", move || h.set(true));
            let n = hs.slice_len(v);
            hook::set("unused", || {});
            (n, hit.get())
        };
        assert_eq!(pulls(0), (100, false), "使い回していない場所の数を引いて数えた");
        assert_eq!(pulls(10), (100, false), "使い回していない場所の数を引いて数えた");
        assert_eq!(pulls(5), (60, true), "場所 5 (世代 0 と 1 が混ざる) の世代 0 の数");
        assert_eq!(pulls(1u64 << S | 5), (40, true), "場所 5 の世代 1 の数");
        assert!(!hs.slot_has_gen(0) && !hs.slot_has_gen(10) && hs.slot_has_gen(5));
        // 値を引く読みも、 使い回していない場所は世代を確かめない (答えは同じ)
        assert_eq!(hs.pull(10u64).len(), 100);
    }

    /// PR #907 の読み直し E: 値の範囲の読みは、 世代を持つ DB でも世代 > 0 の entry を置いたことの無い Ref の紐では列をなめない
    /// (鍵 = 値)。 範囲を見た後に最初の世代 > 0 の entry が来ても、 entry を entity として返さない / Column の添字にしない。
    #[test]
    fn ref_slot_keys_ranges_without_gen_entries() {
        const S: u32 = 24;
        let gens = Arc::new(crate::generation::Generations::off());
        gens.start(S);
        let fresh = || {
            let hs = Arc::new(HimoStore::init(heap_region(64 * 1024), ValueType::Ref, 0, 4096, false));
            hs.attach_generations(gens.clone());
            for e in 0..300u32 {
                hs.set(e, u64::from(e % 7));
            }
            hs
        };
        let want = |lo: u64, hi: u64| -> Vec<u32> { (0..300u32).filter(|e| (lo..=hi).contains(&u64::from(e % 7))).collect() };
        let scans = std::rc::Rc::new(std::cell::Cell::new(0));
        let sorted = |mut v: Vec<u32>| {
            v.sort_unstable();
            v
        };
        let walk = |hs: &HimoStore| {
            let mut out = Vec::new();
            hs.walk_values(2, 5, false, |_, it| {
                out.extend(it.by_ref());
                ControlFlow::Continue(())
            });
            sorted(out)
        };
        for how in ["pull_range", "pull_range_unordered", "count_range", "walk_values"] {
            let hs = fresh();
            // 世代 > 0 の entry が無い間は列をなめない
            let c = scans.clone();
            hook::set("scan_range", move || c.set(c.get() + 1));
            let got = match how {
                "pull_range" => hs.pull_range(2, 5),
                "pull_range_unordered" => sorted(hs.pull_range_unordered(2, 5)),
                "count_range" => vec![0; hs.count_range(2, 5)],
                _ => walk(&hs),
            };
            hook::set("unused", || {});
            assert_eq!(scans.get(), 0, "{how}: 世代 > 0 の entry の無い紐で列をなめた");
            assert_eq!(got.len(), want(2, 5).len(), "{how}");
            // 範囲を見た後に、 範囲の中の場所 (3) に世代 > 0 の entry が来る
            let h = hs.clone();
            let e = 300;
            hook::set("range_checked", move || {
                h.set(e, 1u64 << S | 3);
            });
            let got = match how {
                "pull_range" => hs.pull_range(2, 5),
                "pull_range_unordered" => sorted(hs.pull_range_unordered(2, 5)),
                "count_range" => vec![0; hs.count_range(2, 5)],
                _ => walk(&hs),
            };
            assert_eq!(hs.get_value(e), Some(1u64 << S | 3), "{how}: 前提: 割り込みが走った");
            if how == "count_range" {
                assert_eq!(got.len(), want(2, 5).len(), "{how}: 世代 > 0 の entry を数えた");
            } else {
                assert_eq!(got, want(2, 5), "{how}: 世代 > 0 の entry を entity として返した");
            }
        }
    }

    /// PR #907 の読み直し C: 世代を持つ前 (bit 0) に、 移った後に場所で切ると別の値になる Ref の値 (他の peer の eid を指す ref = 自分の
    /// entity でない値、 2^24 以上) を組んだ円柱に置く。 前は移った後に鍵を場所にして、 その entry (鍵 = 値に置いた) を引けず、 外す時に
    /// 場所の bucket の数を減らしていた。 置く時に紐を 「値を鍵」 に決める (開き直すまで)。 円柱を組む前に列にあった値も、 組む時に
    /// 決める。 世代を持った後に組む円柱は場所を鍵に (その値は世代 1 の値と読む)。
    #[test]
    fn ref_slot_keys_wide_value_before_generations() {
        const S: u32 = 24;
        let wide = 1u64 << S | 5; // 他の peer の entity の local (2^24 + 5)
        let sorted = |mut v: Vec<u32>| {
            v.sort_unstable();
            v
        };
        for how in ["set", "build", "after"] {
            let gens = Arc::new(crate::generation::Generations::off());
            let hs = HimoStore::init(heap_region(64 * 1024), ValueType::Ref, 0, 4096, false);
            hs.attach_generations(gens.clone());
            for e in 0..10u32 {
                hs.set(e, 5u64);
            }
            match how {
                // 組んだ円柱に置く
                "set" => {
                    hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
                    assert_eq!(hs.pull(5u64).len(), 10, "前提: 円柱を組んだ");
                    hs.set(10, wide);
                    hs.set(11, wide);
                }
                // 列に置いてから組む
                "build" => {
                    hs.set(10, wide);
                    hs.set(11, wide);
                    hs.build_index_now(); // #1076: 読みは組まずになめるので、 組んだ円柱の道を通す
                    assert_eq!(hs.pull(5u64).len(), 10, "前提: 円柱を組んだ");
                }
                // 移った後に組む (場所を鍵、 値は世代 1 の値と読む)
                _ => {
                    hs.set(10, wide);
                    hs.set(11, wide);
                }
            }
            gens.start(S);
            assert_eq!(hs.ref_bits(), if how == "after" { S } else { 0 }, "{how}: 鍵の決め方");
            hs.build_index_now(); // #1076: "after" は移った後に組む (読みは組まずになめる)
            assert_eq!(sorted(hs.pull(wide)), vec![10, 11], "{how}: 移る前に置いた値を引けない");
            assert_eq!(hs.pull(5u64).len(), 10, "{how}");
            hs.set(10, 6u64);
            hs.remove(11);
            assert_eq!(hs.slice_len(5u64), 10, "{how}: 外した値の数を別の bucket から引いた");
            assert_eq!(hs.pull(5u64).len(), 10, "{how}");
            assert!(hs.pull(wide).is_empty(), "{how}: 外した値を引いた");
            assert_eq!(hs.unique_count(), 2, "{how}: 値の数");
            // 値を鍵にした紐は、 場所の全部の世代を bucket 1 つで引かない (呼び手が世代ごとに引く)
            let mut out = Vec::new();
            assert_eq!(hs.pull_slot_into(5, None, &mut out), how == "after", "{how}");
            hs.set(12, wide);
            assert_eq!(hs.pull(wide), vec![12], "{how}: 移った後に置いた値");
        }
        // 枠が 2^24 を越える DB (移る時の S = 25) の自分の entity (2^24 + 5) を指す ref は、 下限 (`raise_floor`) の中 = 値を鍵に決めない
        let gens = Arc::new(crate::generation::Generations::off());
        gens.raise_floor(1 << 25);
        let hs = HimoStore::init(heap_region(64 * 1024), ValueType::Ref, 0, 4096, false);
        hs.attach_generations(gens.clone());
        hs.set(0, wide);
        assert_eq!(hs.pull(wide), vec![0], "前提: 円柱を組んだ");
        gens.start(S + 1);
        assert_eq!(hs.ref_bits(), S + 1, "枠の中の entity を指す ref で値を鍵に決めた");
        assert_eq!(hs.pull(wide), vec![0]);
    }
}
