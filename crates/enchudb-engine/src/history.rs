//! 列の履歴 (SQL:2011 の system-versioned の列): 宣言した列 (`Engine::declare_history`) の書き込みを、 行 (identity =
//! eid の世代 | 場所) ごとの集まりとして持つ。
//!
//! - **本体 = identity ごとの書き込みの集まり** (時刻, 値)。 列 (cell) と円柱は集まりから作る今の値のキャッシュで、 今まで通り
//!   書き手が直に書く (今の読みの速さは変えない)。 ここは cell を書いた後に 1 件足すだけ
//! - 置き場は列ごと: `hist/NNNN.seg` (header 1 page)、 区間の file `hist/NNNN.KKKKKK.sec` (entry 64 B の並び、 足すだけ) と
//!   `hist/NNNN.head.seg` (場所ごとの最新 entry の糸と写し、 48 B / 場所)。 位置・糸・深さは 64 bit (位置は 2^56 件まで、 区間を
//!   捨てても番号は戻さない)
//! - entry は同じ identity の 1 つ前の entry への糸 (`prev`) と、 もっと前への飛び糸 (`jump`、 skew binary、 Myers 1983) を持つ。
//!   identity の最初の entry (`FIRST`) の `jump` は同じ場所の前の住人の最後の entry (場所が使い回されても前の住人の履歴は古い
//!   eid で読める)
//! - 時刻 = WAL の record の HLC を詰めた数 ([`pack`]) + 更新の回数 (`depth` = その identity のその列の何回目の entry か、
//!   宣言の時の値 (`BASE`) / 最初の entry が 0)
//! - 同じ書き込みは (identity, 列, 時刻) で 1 つ: 足す前に同じ時刻の entry を探して、 あれば足さない (WAL の再生・当て直し)
//! - 時点の等値の読み (時点 t に 「列 = v」 だった行の集まり) は、 値ごとの差分の並び (時刻, eid, 入った / 出た) を **最初に
//!   見た時に** entry を全部なめて作り、 後は書き手が足す ([`HistCol::pull_at`])。 見ていない値は並べない
//!
//! ## sync する DB の列 ([`HistCol::set_sync`])
//! 履歴は書き手の HLC の順の書き込みの集まり。 時点 t の値は t 以前で一番新しい書き込みで、 同じ書き込みの集まりを受けた peer は
//! 届いた順によらず同じ答えを返す。
//!
//! - 順は (時刻, 書き手の peer)。確定済みの線の直後に寄せた変更は peer の欄を 0 にし、同じ時刻の本来の変更に先立て、
//!   寄せた変更の中では本体に当てた順にする。 同じ (時刻, peer, 値) の entry
//!   だけを重複として落とし、 値の変わらない書き込みも足す (後から間に届く書き込みがあると変更になる: 落とすと届いた順で答えが割れる)
//! - 最新より前の (時刻, peer) の entry (他の peer の書き込みが遅れて届いた・LWW で負けた) は場所を繋ぎ直して鎖の途中に入れ、 値の
//!   行集合は入れた entry の前後の差分だけを直す (log には外す件 `DECK_UNDIFFS`)。 並びは捨てない
//! - 遅れて届いた削除より後の時刻の、 同じ identity の削除でない entry は外す (削除優先: 削除が先に届いた peer では捨てた書き込み)。
//!   削除より前の時刻の書き込みが削除の後に届いた時は、 消えた行の鎖に入れる (`Engine::hist_note_unapplied`)。 場所が次の住人の
//!   物なら、 糸なしの entry に `PEND` を立てて鎖の頭にしない (繋ぎ直しは今の住人を頭に保つ)。 場所を使い回した他の peer の消えた
//!   行は [`GoneRows`] (`hist/gone.log`) で引く。 2 人以上が別々に消した行の一番古い削除は [`DeleteTimes`] (`hist/dels.log`) で引く
//! - 名前で束ねた行: 消える側の identity の entry を残る側の鎖へ写し (`HistCol::write_copy`、 確定の線以下も)、 消える側は外す
//!   ([`HistCol::void_identity`])
//! - 確定済みの線 [`HistCol::fixed`] = max(始まり, 全 peer が受け取り済みの線)。 これ以下の時刻の entry は足さない (勝った書き込みは
//!   線の直後に 「遅くとも」 で寄せる)。 確定の線 ([`HistCol::settled`]) はこの線そのもの
//! - 古い履歴を捨てる求め (`H_TRIM_REQ`) は min(求め, 確定済みの線) まで当て、 線が進むたびに当て直す。 取り直しを受けた列は始まりを
//!   進める (`H_RESTART`)
//!
//! ## 時刻の分からない entry (`OBSERVED`)
//! 時刻を運べない道 (開く時の突き合わせ・gen.seg の死の完了・WAL の無い内部の書き込み) の entry は 「遅くともこの時刻には
//! こうなっていた」 の印を付け、 時刻は今の時計 (それまでに見た最大 + 1)。 本当の変更はそれ以前のどこか。 読みはこの entry の
//! 前の区間の答えに `uncertain` を立てる。 WAL の無い session のユーザの書き込みは engine の時計で、 印は付けない
//! (`Engine::declare_history` の説明)。
//!
//! ## 順序
//! 書き手は行の lock の下で [`HistCol::note`] を呼ぶ (同じ場所の entry は 1 本ずつ並ぶ = 同じ identity の鎖は足した順)。
//! entry の場所は `len` の fetch_add で取り、 中身を書いてから flags を Release で書き、 その後で場所の最新 (`heads`) を
//! Release で置く。 読み手は heads を Acquire で読んでから entry を読む。 entry は書いた後は変えない (開く時の繋ぎ直し
//! [`HistCol::relink`] だけが、 書き手の居ない所で糸を書き換える)。
//!
//! ## 電源断
//! 書き出し (`Engine::write_out_body` の最後) は header に `len` を書いてから entry の segment と heads を msync する。 きれいに
//! 閉じなかった後に開くと、 WAL の再生の前に entry をなめて鎖と heads を作り直し ([`HistCol::relink`]、 header の `len` より後でも
//! flags の立った entry は拾う)、 再生が entry を足し直し (重複は時刻で落ちる)、 再生の後に cell と突き合わせる
//! (`Engine::settle_history_at_open`)。 entry は flags を最初の 4 B に置き、 最後に書く (書き出しの写しは低い番地から読むので、
//! flags が見えた entry は他の欄も書き終わっている)。

#[cfg(not(target_arch = "wasm32"))]
use crate::segment_map::SegmentMap;
#[cfg(target_arch = "wasm32")]
use wasm::SegmentMap;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

#[path = "history_point.rs"]
mod point;
pub use point::{HistoryPoint, HistoryPointError};

/// entry 1 件の大きさ。 2 の冪で 512 以下 (disk の sector も page もまたがない: 電源断で entry の半分だけ書かれた形を作らない)。
pub const ENTRY: usize = 64;
/// 列の header の file (`NNNN.seg`) の大きさ (1 page)。 entry は区間の file (`NNNN.KKKKKK.sec`) に置く。
const HEADER: usize = 4096;
const MAGIC: &[u8; 4] = b"HIS1";
/// 3: entry 64 B・位置と深さが 64 bit (2 は entry 32 B・位置 32 bit・深さ 24 bit、 1 は 1 本の file)
const VERSION: u32 = 3;
/// 区間の大きさ (entry の数 = 2^shift) の既定: 2^20 件 = 64 MB。 古い履歴は区間ごと捨てる
pub const DEFAULT_SECTION_SHIFT: u32 = 20;
/// 区間の大きさの下限 (試験用に小さくできる)
pub const MIN_SECTION_SHIFT: u32 = 4;
/// 区間の表の大きさ。 表は区間の番号 mod これで引く (捨てた区間の場所を後の区間が使う): 残した区間 (境から末尾まで) がこの数を
/// 越える書き込みは断る
const MAX_SECTIONS: u64 = 1 << 20;

/// 区間 `k` の表の位置 (表の大きさは 2 の冪)。
#[inline]
fn sec_index(k: u64) -> usize {
    (k & (MAX_SECTIONS - 1)) as usize
}

/// 0 で埋めた表 (calloc: 触るまで memory を取らない)。
fn zeroed_table(n: usize) -> Box<[std::sync::atomic::AtomicUsize]> {
    let v = vec![0usize; n].into_boxed_slice();
    // SAFETY: AtomicUsize は usize と同じ大きさ・並び
    unsafe { Box::from_raw(Box::into_raw(v) as *mut [std::sync::atomic::AtomicUsize]) }
}

/// 壁時計の ms (書き込みの道: `SystemTime` の差と `Duration` を通らず、 clock を 1 回読むだけ)。
#[inline]
pub(crate) fn wall_ms() -> u64 {
    #[cfg(all(unix, not(target_arch = "wasm32")))]
    {
        let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `ts` は書ける領域
        if unsafe { libc::clock_gettime(libc::CLOCK_REALTIME, &mut ts) } == 0 && ts.tv_sec >= 0 {
            return ts.tv_sec as u64 * 1000 + ts.tv_nsec as u64 / 1_000_000;
        }
        0
    }
    #[cfg(not(all(unix, not(target_arch = "wasm32"))))]
    {
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
    }
}

/// heads を変えた場所の集まり (書き出しで場所の順に取り出す)。 場所 2^16 ごとの bit の塊: 書き込みのたびに 1 bit を立て、 書き出しは
/// 並べ替えずに順に読む (前は書き込みのたびに Vec に積み、 書き出しで並べ替えて重なりを除いた)。
#[derive(Default)]
struct DirtySlots {
    chunks: Vec<Option<Box<[u64]>>>,
    n: usize,
}

const DIRTY_CHUNK_SHIFT: u32 = 16;

impl DirtySlots {
    #[inline]
    fn insert(&mut self, slot: u32) {
        let c = (slot >> DIRTY_CHUNK_SHIFT) as usize;
        if c >= self.chunks.len() {
            self.chunks.resize_with(c + 1, || None);
        }
        let w = self.chunks[c].get_or_insert_with(|| vec![0u64; 1 << (DIRTY_CHUNK_SHIFT - 6)].into_boxed_slice());
        let i = (slot & ((1 << DIRTY_CHUNK_SHIFT) - 1)) as usize;
        let b = 1u64 << (i & 63);
        if w[i >> 6] & b == 0 {
            w[i >> 6] |= b;
            self.n += 1;
        }
    }

    /// 場所の順に取り出して空にする (塊は次に使う)。
    fn take(&mut self) -> Vec<u32> {
        let mut out = Vec::with_capacity(self.n);
        for (c, w) in self.chunks.iter_mut().enumerate() {
            let Some(w) = w else { continue };
            if out.len() == self.n {
                break;
            }
            for (j, x) in w.iter_mut().enumerate() {
                let mut v = std::mem::take(x);
                while v != 0 {
                    let b = v.trailing_zeros();
                    out.push(((c as u32) << DIRTY_CHUNK_SHIFT) | ((j as u32) << 6) | b);
                    v &= v - 1;
                }
            }
        }
        self.n = 0;
        out
    }

    fn clear(&mut self) {
        let _ = self.take();
    }
}
/// 位置の上限 (糸 = 位置 + 1、 差分の並びは位置 << 1 を持つ)。 越える書き込みは断る (2^56 件 = 4 EB: 届かない)
const MAX_POS: u64 = 1 << 56;
/// 土台の file の magic と 1 件の大きさ
const BASE_MAGIC: &[u8; 4] = b"HIB2";
const BASE_HEADER: usize = 32;
const BASE_REC: usize = 32;
/// 糸の終わり (糸は entry の位置 + 1)。
const NONE: u64 = 0;
/// 値の無い entry (untie / 削除) の値。
pub const ABSENT: u64 = u64::MAX;
/// 「行なし」 ([`HistSet::replay_row`])
pub const NO_ROW: u32 = u32::MAX;
/// 深さ (flags の下の 56 bit)。 深さは位置より小さい (identity の entry の数) ので越えない
const DEPTH_MASK: u64 = (1 << 56) - 1;
const FLAG_SHIFT: u32 = 56;

/// entry の印 (flags の上位 8 bit)。
pub mod flag {
    /// 書き終わった entry (0 の page / 書きかけと見分ける)
    pub const VALID: u32 = 0x80;
    /// 時刻の分からない道の entry: 「遅くともこの時刻には」 (本当の変更はそれ以前)
    pub const OBSERVED: u32 = 0x40;
    /// identity の最初の entry (`jump` = 同じ場所の前の住人の最後の entry)
    pub const FIRST: u32 = 0x20;
    /// 行の削除で外れた
    pub const DELETE: u32 = 0x10;
    /// 宣言の時に在った値 (時刻 = 宣言の時刻 = 始まり)
    pub const BASE: u32 = 0x08;
    /// 開く時の突き合わせで捨てた entry (cell に届かなかった書き込み)。 鎖から外す
    pub const VOID: u32 = 0x04;
    /// 糸なし (`LAZY`) の entry だけに立つ: 場所の前の住人 (消えた行) の entry (sync する DB の、 削除より前の書き込みが削除の後に
    /// 届いた時)。 繋ぐ時に鎖の頭にしない。 繋いだ entry には残らない (繋ぎ直しも落とす。 前の形の 「溜めた」 印も同じ bit)
    pub const PEND: u32 = 0x02;
    /// 書き手が糸なしで足した entry (場所は `jump` に置く)。 裏の係か読み手が位置の順に繋いで落とす (`HistCol::catch_up`)
    pub const LAZY: u32 = 0x01;
}

const LOGICAL_MAX: u32 = (1 << 20) - 1;

#[inline]
fn at_last_tick(time: u64) -> bool {
    time as u32 & LOGICAL_MAX == LOGICAL_MAX
}

// 公開時刻の最終 tick に重なる書き込みだけ、比較に元の logical 全体を使う。
// 通常の変更では下位の peer だけ。線の直後に寄せた変更は両方とも 0。
#[inline]
pub(crate) fn clock_order(h: enchudb_oplog::Hlc) -> u64 {
    let logical = if h.logical >= LOGICAL_MAX { h.logical } else { 0 };
    u64::from(logical) << 32 | u64::from(h.peer)
}

fn packed_order(time: u64, peer: u32) -> u64 {
    let logical = if peer != 0 && at_last_tick(time) { LOGICAL_MAX } else { 0 };
    u64::from(logical) << 32 | u64::from(peer)
}

/// HLC を公開時刻に詰める。wall ms << 20 | min(logical, 2^20 - 1)。
/// 同期時の最後の tick の中の順は別に持つ。時刻で引くとその tick の最後の状態を返す。
pub fn pack(h: enchudb_oplog::Hlc) -> u64 {
    (h.wall << 20) | u64::from(h.logical.min(LOGICAL_MAX))
}

/// [`pack`] の逆 (peer は 0)。
pub fn unpack(t: u64) -> enchudb_oplog::Hlc {
    enchudb_oplog::Hlc { wall: t >> 20, logical: (t & ((1 << 20) - 1)) as u32, peer: 0 }
}

/// 履歴の読みが答えられない理由。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistError {
    /// 紐が無い / 履歴を宣言していない
    NotDeclared,
    /// 時点が履歴の始まり (宣言の時刻 / 古い履歴を捨てた所) より前。 `starts_at` 以後なら答えられる
    TooOld { starts_at: u64 },
    /// 場所ごとの最新が entry と合わない: readonly で開いた process で戻せなかった (書き手が開いている / きれいに閉じていない。
    /// 繋ぎ直せない = entry を書く)、 または書き手で entry を繋げなかった (memory が無い。 次に開く時に繋ぎ直す)。 答えない
    Unavailable,
}

impl From<TooOld> for HistError {
    fn from(t: TooOld) -> Self {
        HistError::TooOld { starts_at: t.starts_at }
    }
}

/// 時点が始まり (宣言の時刻) より前: その時点の値は持っていない。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooOld {
    /// 履歴の始まり (`pack` した時刻): これ以後の時点なら答えられる
    pub starts_at: u64,
}

/// 時点 t の 1 行の答え。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct At {
    /// その時点の値 (None = 値が無い / まだ居ない / 消えた)
    pub value: Option<u64>,
    /// 答えた entry の更新の回数 (identity の最初の entry = 0)。 entry が無ければ None
    pub seq: Option<u64>,
    /// 次の entry が時刻の分からない entry (`OBSERVED`): 本当の変更が t より前だったかもしれない
    pub uncertain: bool,
}

/// 1 回の変更 ([`HistCol::history`])。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Change {
    pub time: u64,
    pub value: Option<u64>,
    pub seq: u64,
    pub observed: bool,
    pub deleted: bool,
    pub base: bool,
}

#[derive(Clone, Copy, Debug)]
struct Entry {
    flags: u32,
    depth: u64,
    eid: u32,
    prev: u64,
    jump: u64,
    time: u64,
    value: u64,
    /// 同時刻の順。最後の tick の logical (上位) と書き手の peer (下位)。
    order: u64,
}

/// entry の欄の offset (64 B): flags << 56 | 深さ (u64、 最後に書く) / eid / prev / jump / 時刻 / 値 / peer / 寄せた書き手 / 最終 tick の logical / 空き 4 B。
/// peer の欄は 0.40.0 では空き (0): sync しない DB の列は 0 のまま (0.40.0 と同じ byte)。
const E_EID: usize = 8;
const E_PREV: usize = 16;
const E_JUMP: usize = 24;
const E_TIME: usize = 32;
const E_VALUE: usize = 40;
const E_PEER: usize = 48;
// 確定の線の直後に寄せた変更だけ、並べる時の peer (0) と元の書き手を別にする。0.42 までは空き。
// 開く時に cell と突き合わせて足した変更 (`note_settled`) は、並べる時の peer と同じ値。
const E_AUTHOR: usize = 52;
// 最終 tick の元の論理時計。0 は 0.42 までの空き、通常の変更、または寄せた変更。
const E_LOGICAL: usize = 56;

/// flags と深さを 1 つの欄に。
#[inline]
fn fd_of(flags: u32, depth: u64) -> u64 {
    (u64::from(flags) << FLAG_SHIFT) | (depth & DEPTH_MASK)
}

/// 値ごとの差分 1 件: (時刻, 入った/出た の bit | entry の位置 << 1, eid)。 並びは (時刻, 位置)。
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Diff {
    time: u64,
    idx_in: u64,
    eid: u32,
    /// entry の書き手の peer (memory の上だけ。 log には置かず、 読む時に entry から戻す: sync しない列は 0)
    peer: u32,
}

impl Diff {
    /// 並びの順 (鎖の順と同じ: 時刻, peer, 位置)。
    #[inline]
    fn key_in(&self, col: Option<&HistCol>) -> (u64, u64, u64) {
        let idx = self.idx_in >> 1;
        // 全ての差分に 8 B 増やさず、必要な tick だけ不変の欄を読む。
        let logical = if self.peer != 0 && at_last_tick(self.time) { col.map_or(0, |c| c.logical_at(idx)) } else { 0 };
        (self.time, u64::from(logical) << 32 | u64::from(self.peer), idx)
    }

    #[cfg(test)]
    fn key(&self) -> (u64, u64, u64) {
        self.key_in(None)
    }
}

/// heads の 1 場所 (48 B): 最新の entry の糸 (u64) と写し (eid / flags | 深さ / jump / 時刻 / 値。 書き手が entry を読まずに済む
/// ように)。 読み手は糸だけを読む。
const HEAD: usize = 48;
const H_EID: usize = 8;
/// 書き手の peer (u32、 eid の後ろの空き。 sync しない DB は 0)
const H_PEER: usize = 12;
const H_FD: usize = 16;
const H_JUMP: usize = 24;
const H_TIME: usize = 32;
const H_VALUE: usize = 40;
const HEADS_MAGIC: &[u8; 4] = b"HIH2";
/// heads の file の header。 中身は header の後ろから private に貼る (mmap の offset は page の倍数: page は 4 KiB / 16 KiB (Apple
/// Silicon) / 64 KiB (一部の arm64 Linux) なので、 その全部の倍数の 64 KiB。 前は 4096 で、 16 KiB の page の機械で貼れずに毎回繋ぎ直していた)
const HEADS_HEADER: usize = 64 * 1024;

/// 場所ごとの最新 (memory の上)。 msync しない (書き出しのたびに page が write-protect に戻り、 書き手が場所ごとに fault を
/// 払うのを避ける)。 きれいに閉じる時だけ file に置き (`persist`)、 開く時は file を貼る (unix は塊ごとに private に map して読まずに
/// 開く、 Windows は読み込む)。 file が無い / 合わない (きれいに閉じなかった) 時は entry から作り直す (`HistCol::relink`)。
///
/// 場所 (u32) を 2^16 ずつの塊に分け、 塊は最初に書く時に作る (場所の数を前もって決めない: engine の枠が宣言の後に伸びても、
/// 予約を OS に断られても、 どの場所も heads を持つ)。 読み手は塊の表を 1 回引いてから場所を読む (作っていない塊 = 空)。
struct Heads {
    /// 塊 c (場所 [c << CHUNK_SHIFT, (c + 1) << CHUNK_SHIFT)) の先頭 (null = まだ作っていない)
    chunks: Box<[AtomicPtr<u8>]>,
    /// 塊を作るのは 1 本ずつ
    grow: Mutex<()>,
    /// 触った場所の上限 + 1
    hi: AtomicU64,
    /// Windows: 塊の anon の map (落とすと返る)
    #[cfg(windows)]
    maps: Mutex<Vec<memmap2::MmapMut>>,
}

unsafe impl Send for Heads {}
unsafe impl Sync for Heads {}

/// heads の塊の大きさ (場所 2^16 = 3 MiB: 64 KiB の倍数なので file の塊を private に貼れる)。
const CHUNK_SHIFT: u32 = 16;
const CHUNK_SLOTS: u64 = 1 << CHUNK_SHIFT;
const CHUNK_BYTES: usize = (CHUNK_SLOTS as usize) * HEAD;

impl Heads {
    #[cfg(not(target_arch = "wasm32"))]
    fn new() -> io::Result<Heads> {
        Ok(Heads {
            chunks: (0..(1u64 << (32 - CHUNK_SHIFT))).map(|_| AtomicPtr::new(std::ptr::null_mut())).collect(),
            grow: Mutex::new(()),
            hi: AtomicU64::new(0),
            #[cfg(windows)]
            maps: Mutex::new(Vec::new()),
        })
    }

    /// wasm は履歴を持てない (置き場は DB の隣の file)。 宣言は断る。
    #[cfg(target_arch = "wasm32")]
    fn new() -> io::Result<Heads> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "history is not supported on this platform (it keeps files next to the DB)"))
    }

    /// 0 で埋まった塊を 1 つ作る (unix は NORESERVE の anon、 Windows は anon の map)。
    #[cfg(unix)]
    fn anon_chunk(&self) -> io::Result<*mut u8> {
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                CHUNK_BYTES,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                -1,
                0,
            )
        };
        if p == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(p as *mut u8)
    }

    #[cfg(windows)]
    fn anon_chunk(&self) -> io::Result<*mut u8> {
        let mut map = memmap2::MmapMut::map_anon(CHUNK_BYTES)?;
        let p = map.as_mut_ptr();
        self.maps.lock().unwrap_or_else(|p| p.into_inner()).push(map);
        Ok(p)
    }

    #[cfg(target_arch = "wasm32")]
    fn anon_chunk(&self) -> io::Result<*mut u8> {
        Err(io::ErrorKind::Unsupported.into())
    }

    /// 塊を返す (unix: 落とす時 / 貼れなかった時)。
    fn free_chunk(&self, p: *mut u8) {
        #[cfg(unix)]
        unsafe {
            libc::munmap(p as *mut libc::c_void, CHUNK_BYTES);
        }
        #[cfg(not(unix))]
        let _ = p;
    }

    /// きれいに閉じた時に置いた heads の file を貼る (印 = その時の entry の数、 `limit` 以下の物だけ)。 貼れたら印。 塊がまだ
    /// 1 つも無い所 (開いた直後) で呼ぶ。
    #[cfg(not(target_arch = "wasm32"))]
    fn load(&self, path: &Path, limit: u64) -> Option<u64> {
        let f = std::fs::File::open(path).ok()?;
        let mut h = [0u8; 24];
        if read_at(&f, &mut h, 0).is_err() || &h[0..4] != HEADS_MAGIC {
            return None;
        }
        let got = u64::from_le_bytes(h[8..16].try_into().unwrap());
        let used = u64::from_le_bytes(h[16..24].try_into().unwrap());
        let flen = f.metadata().map(|m| m.len()).unwrap_or(0);
        let nch = used.div_ceil(CHUNK_SLOTS);
        if got > limit || used > 1u64 << 32 || HEADS_HEADER as u64 + nch * CHUNK_BYTES as u64 > flen {
            return None;
        }
        let mut made: Vec<(usize, *mut u8)> = Vec::with_capacity(nch as usize);
        let mut ok = true;
        for c in 0..nch as usize {
            let off = HEADS_HEADER + c * CHUNK_BYTES;
            #[cfg(unix)]
            let p = {
                use std::os::unix::io::AsRawFd;
                let p = unsafe {
                    libc::mmap(
                        std::ptr::null_mut(),
                        CHUNK_BYTES,
                        libc::PROT_READ | libc::PROT_WRITE,
                        libc::MAP_PRIVATE,
                        f.as_raw_fd(),
                        off as libc::off_t,
                    )
                };
                if p == libc::MAP_FAILED { None } else { Some(p as *mut u8) }
            };
            #[cfg(windows)]
            let p = match self.anon_chunk() {
                Ok(p) => {
                    let dst = unsafe { std::slice::from_raw_parts_mut(p, CHUNK_BYTES) };
                    read_at(&f, dst, off as u64).is_ok().then_some(p)
                }
                Err(_) => None,
            };
            match p {
                Some(p) => made.push((c, p)),
                None => {
                    ok = false;
                    break;
                }
            }
        }
        if !ok {
            for (_, p) in made {
                self.free_chunk(p);
            }
            return None;
        }
        for (c, p) in made {
            self.chunks[c].store(p, Ordering::Release);
        }
        self.hi.store(used, Ordering::Release);
        Some(got)
    }

    #[cfg(target_arch = "wasm32")]
    fn load(&self, _path: &Path, _limit: u64) -> Option<u64> {
        None
    }

    /// file に置く (書き手の居ない所 / 繋ぐ lock の下で)。 header に印 `stamp`。 塊ごとに置く (作っていない塊は 0)。
    fn persist(&self, path: &Path, stamp: u64) -> io::Result<()> {
        let used = self.hi.load(Ordering::Acquire);
        let nch = used.div_ceil(CHUNK_SLOTS) as usize;
        let mut head = vec![0u8; HEADS_HEADER];
        head[0..4].copy_from_slice(HEADS_MAGIC);
        head[8..16].copy_from_slice(&stamp.to_le_bytes());
        head[16..24].copy_from_slice(&used.to_le_bytes());
        let zero = vec![0u8; CHUNK_BYTES];
        let mut parts: Vec<&[u8]> = Vec::with_capacity(1 + nch);
        parts.push(&head);
        for c in 0..nch {
            let p = self.chunks[c].load(Ordering::Acquire);
            parts.push(if p.is_null() { &zero } else { unsafe { std::slice::from_raw_parts(p, CHUNK_BYTES) } });
        }
        // 最終塊の未使用の場所は file を伸ばして 0 を置く。 位置と長さは従来と同じ。
        #[cfg(unix)]
        if used % CHUNK_SLOTS != 0 {
            let keep = (used % CHUNK_SLOTS) as usize * HEAD;
            if CHUNK_BYTES - keep >= 64 * 1024 {
                parts[nch] = &parts[nch][..keep];
                return crate::db_files::write_atomic_padded(path, &parts, (CHUNK_BYTES - keep) as u64);
            }
        }
        write_atomic_parts(path, &parts)
    }

    /// 全部の場所を空にする (繋ぎ直しの前、 繋ぐ lock の下)。
    fn clear(&self) {
        for c in self.chunks.iter() {
            let p = c.load(Ordering::Acquire);
            if !p.is_null() {
                unsafe { std::ptr::write_bytes(p, 0, CHUNK_BYTES) };
            }
        }
        self.hi.store(0, Ordering::Release);
    }

    /// 読み手: 場所 `slot` (塊が無ければ None = 空)。
    #[inline]
    fn slot_ptr(&self, slot: u32) -> Option<*mut u8> {
        let p = self.chunks[(slot >> CHUNK_SHIFT) as usize].load(Ordering::Acquire);
        (!p.is_null()).then(|| unsafe { p.add((u64::from(slot) & (CHUNK_SLOTS - 1)) as usize * HEAD) })
    }

    /// 書く側: 場所 `slot` (塊が無ければ作る)。 作れなければ Err (memory が無い)。
    fn slot_ptr_mut(&self, slot: u32) -> io::Result<*mut u8> {
        if let Some(p) = self.slot_ptr(slot) {
            return Ok(p);
        }
        let _g = self.grow.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(p) = self.slot_ptr(slot) {
            return Ok(p);
        }
        let p = self.anon_chunk()?;
        self.chunks[(slot >> CHUNK_SHIFT) as usize].store(p, Ordering::Release);
        Ok(self.slot_ptr(slot).expect("chunk"))
    }
}

impl Drop for Heads {
    fn drop(&mut self) {
        for c in self.chunks.iter() {
            let p = c.swap(std::ptr::null_mut(), Ordering::AcqRel);
            if !p.is_null() {
                self.free_chunk(p);
            }
        }
    }
}

/// 試験用 (crashsim の build だけ): 値の並びの log の書き出しの段 (`Phase::HistoryDeck`)。 他の build では何もしない。
#[inline(always)]
fn deck_step(step: &'static str) {
    #[cfg(feature = "crashsim")]
    crate::engine::write_out_hook::call(crate::engine::write_out_hook::Phase::HistoryDeck(step));
    #[cfg(not(feature = "crashsim"))]
    let _ = step;
}

/// file を消す。 電源断の模擬 (feature `crashsim`) では消す file の控えを捨てる (Linux は空いた inode の番号をすぐ次に作った file に
/// 渡すので、 捨てないと次の file の page に古い控えが写る。 engine の `remove_sidecar` と同じ)。
fn remove_released(p: &Path) -> io::Result<()> {
    #[cfg(all(feature = "crashsim", unix))]
    {
        enchudb_oplog::crashsim::releasing(p, || std::fs::remove_file(p))
    }
    #[cfg(not(all(feature = "crashsim", unix)))]
    {
        std::fs::remove_file(p)
    }
}

/// `from` を `to` に付け替える (`to` の前の file を手放す。 控えは [`remove_released`] と同じく捨てる)。
fn rename_released(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(all(feature = "crashsim", unix))]
    {
        enchudb_oplog::crashsim::releasing(to, || std::fs::rename(from, to))
    }
    #[cfg(not(all(feature = "crashsim", unix)))]
    {
        std::fs::rename(from, to)
    }
}

#[cfg(test)]
thread_local! {
    /// この thread の [`read_at`] の (回数, byte 数)
    static READS: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
}

/// `f` の `off` から `buf` を埋める (unix の `read_exact_at`、 Windows の `seek_read` を繰り返す)。
#[cfg(not(target_arch = "wasm32"))]
fn read_at(f: &std::fs::File, buf: &mut [u8], off: u64) -> io::Result<()> {
    #[cfg(test)]
    READS.with(|c| c.set((c.get().0 + 1, c.get().1 + buf.len() as u64)));
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::read_exact_at(f, buf, off)
    }
    #[cfg(windows)]
    {
        let mut done = 0;
        while done < buf.len() {
            match std::os::windows::fs::FileExt::seek_read(f, &mut buf[done..], off + done as u64) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => done += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

#[cfg(target_arch = "wasm32")]
fn read_at(_f: &std::fs::File, _buf: &mut [u8], _off: u64) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

/// 書き足す file の件の頭 (16 B: kind・長さ・中身の頭の 8 B) を前から順に読む。 小さい件が続く所は、 続くほど大きい窓 (最大 64 KB) で
/// まとめて読み (件ごとに読むと、 小さい書き出しの溜まった log で開く時間が読みの回数になる: #1132)、 大きい件を飛び越えた先は頭の
/// 16 B だけを読む (並びの中身は読まない)。
struct RecordHeads<'a> {
    f: &'a std::fs::File,
    flen: u64,
    /// 窓の始まりと、 読んだ所
    at: u64,
    buf: Vec<u8>,
    want: usize,
}

impl<'a> RecordHeads<'a> {
    const HEAD: usize = 16;
    const MAX: usize = 64 * 1024;
    const NEAR: u64 = 512;

    fn new(f: &'a std::fs::File, flen: u64) -> Self {
        RecordHeads { f, flen, at: 0, buf: Vec::new(), want: Self::HEAD }
    }

    /// `off` の件の頭 (`off + 16 <= flen`、 `off` は前の呼びより後)。
    fn at(&mut self, off: u64) -> io::Result<[u8; 16]> {
        let end = self.at + self.buf.len() as u64;
        if off < self.at || off + Self::HEAD as u64 > end {
            // 前の窓のすぐ先 (間は小さい件 1 つ) なら窓を 4 倍に、 離れていれば頭だけに戻す
            self.want = if off <= end + Self::NEAR { (self.want * 4).min(Self::MAX) } else { Self::HEAD };
            let n = (self.want as u64).min(self.flen - off) as usize;
            self.buf.resize(n, 0);
            self.at = off;
            if let Err(e) = read_at(self.f, &mut self.buf, off) {
                self.buf.clear();
                return Err(e);
            }
        }
        let o = (off - self.at) as usize;
        Ok(self.buf[o..o + Self::HEAD].try_into().unwrap())
    }
}

/// file の disk の上の大きさ (unix は割り当てた block、 他は長さ)。
fn allocated(p: &Path) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(p).map(|m| m.blocks() * 512).unwrap_or(0)
    }
    #[cfg(not(unix))]
    {
        std::fs::metadata(p).map(|m| m.len()).unwrap_or(0)
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn write_atomic_parts(path: &Path, parts: &[&[u8]]) -> io::Result<()> {
    crate::db_files::write_atomic_parts(path, parts)
}

#[cfg(target_arch = "wasm32")]
fn write_atomic_parts(_path: &Path, _parts: &[&[u8]]) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

/// wasm: 置き場 (DB の隣の file) を持たない。 型だけ在り、 作れない (`Heads::reserve` が先に断るので、 宣言は通らない)。
#[cfg(target_arch = "wasm32")]
mod wasm {
    use std::io;
    use std::path::Path;

    /// 作れない (中身が空の型): method は呼ばれない
    pub(super) struct SegmentMap(std::convert::Infallible);

    impl SegmentMap {
        pub fn create(_path: &Path, _reserve: usize, _initial: usize) -> io::Result<SegmentMap> {
            Err(io::ErrorKind::Unsupported.into())
        }
        pub fn open(_path: &Path, _reserve: usize, _readonly: bool) -> io::Result<SegmentMap> {
            Err(io::ErrorKind::Unsupported.into())
        }
        pub fn grow_amortized(&self, _needed: usize) -> io::Result<()> {
            match self.0 {}
        }
        pub fn base(&self) -> *mut u8 {
            match self.0 {}
        }
        pub fn committed(&self) -> usize {
            match self.0 {}
        }
        pub fn flush(&self, _offset: usize, _len: usize) -> io::Result<()> {
            match self.0 {}
        }
        pub fn flush_all(&self) -> io::Result<()> {
            match self.0 {}
        }
        pub fn mark_dirty(&self, _offset: usize, _len: usize) {
            match self.0 {}
        }
        pub fn flush_pending(&self) -> bool {
            match self.0 {}
        }
        pub fn flush_dirty(&self) -> io::Result<()> {
            match self.0 {}
        }
    }
}

/// 差分の並びの表の hash (値は u64 そのもの。 SipHash は書き手の道に重い)。
#[derive(Default)]
struct U64Hash(u64);
impl std::hash::Hasher for U64Hash {
    fn finish(&self) -> u64 {
        // 下の bit も混ぜる (hashbrown は下の bit で場所、 上の 7 bit で印を取る)
        let h = self.0.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        h ^ (h >> 32)
    }
    // u32 の鍵 (eid) を byte ごとの `write` に落とすと byte の順が逆になり、 小さい eid の下 8 bit がいつも 0 になって場所が重なっていた
    // (eid の HashSet で 1 件 ~850 ns だった)
    fn write_u32(&mut self, v: u32) {
        self.0 = u64::from(v);
    }
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = (self.0 << 8) | u64::from(b);
        }
    }
    fn write_u64(&mut self, v: u64) {
        self.0 = v;
    }
}

/// 測り用の数え口 (`--features column-history-bench` の build だけ)。 thread ごとに数える (裏の係の分は入らない)。
#[cfg(feature = "column-history-bench")]
pub mod probe {
    use std::cell::Cell;
    thread_local! {
        /// 糸をたどって読んだ entry の数 (`HistCol::at`)
        pub static HOPS: Cell<u64> = const { Cell::new(0) };
        /// そのうち時点の床を探す道 (`floor`) の分
        pub static FLOOR_HOPS: Cell<u64> = const { Cell::new(0) };
        /// 読み手が末尾を繋ぐのに係の lock を取った回数と、 繋いだ entry の数
        pub static LOCKS: Cell<u64> = const { Cell::new(0) };
        pub static LINKED: Cell<u64> = const { Cell::new(0) };
    }
    /// (HOPS, FLOOR_HOPS, LOCKS, LINKED) を読んで 0 に戻す。
    pub fn take() -> (u64, u64, u64, u64) {
        (HOPS.with(|c| c.replace(0)), FLOOR_HOPS.with(|c| c.replace(0)), LOCKS.with(|c| c.replace(0)), LINKED.with(|c| c.replace(0)))
    }
    #[inline]
    pub(super) fn bump(c: &'static std::thread::LocalKey<Cell<u64>>, n: u64) {
        c.with(|x| x.set(x.get() + n));
    }
}

#[cfg(feature = "column-history-bench")]
macro_rules! probe {
    ($c:ident, $n:expr) => {
        probe::bump(&probe::$c, $n)
    };
}
#[cfg(not(feature = "column-history-bench"))]
macro_rules! probe {
    ($c:ident, $n:expr) => {};
}

/// 測り用: 値ごとの並びの (値, 差分の数, 差分の容量, 控えの数, 控えの eid の数の合計)。
pub type ValueIndexDetail = (u64, usize, usize, usize, usize);

/// [`HistCol::plan`] の答え: 足す entry の糸と印。
struct Plan {
    prev: u64,
    depth: u64,
    jump: u64,
    flags: u32,
    disordered: bool,
    /// 足した entry を場所の最新にする (今の住人の entry)
    to_head: bool,
    /// 鎖の上の前の値
    old: u64,
}

/// 繋ぎ直しの糸を位置ごとに出す表 (位置 `lo` から)。
struct Linked {
    lo: u64,
    v: Vec<[u64; 3]>,
}

impl Linked {
    fn set(&mut self, idx: u64, x: [u64; 3]) {
        self.v[(idx - self.lo) as usize] = x;
    }
}

/// 書きかけの数を分ける line の数 (thread ごとに 1 つを使う、 越えたら回して使う)。
const STRIPES: usize = 16;
// 控えを取る時にだけ、次の書き手を少し待たせるための印。下の 31 bit は従来通り書きかけの数。
const POINT_PAUSE: u32 = 1 << 31;

/// この thread の書きかけの数の line。
fn stripe() -> usize {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    thread_local! {
        static MINE: usize = NEXT.fetch_add(1, Ordering::Relaxed) % STRIPES;
    }
    MINE.with(|m| *m)
}

/// 書き手の数える atomic (len / 書きかけ) と係の数える atomic (top / 繋いだ所) を別の cache line に置く (同じ line だと係が読むたびに
/// 書き手の次の書き込みが line を取り戻しに行く)。
#[repr(align(64))]
struct Pad<T>(T);

impl<T> std::ops::Deref for Pad<T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &T {
        &self.0
    }
}

/// 試験用の口 (列を受けて呼ぶ)。
#[cfg(test)]
type TestHook = Mutex<Option<Box<dyn Fn(&HistCol) + Send>>>;
/// 試験用の口 (1 回だけ呼ぶ)。
#[cfg(test)]
type TestHookOnce = Mutex<Option<Box<dyn FnOnce(&HistCol) + Send>>>;

/// 宣言した列 1 本の履歴。
pub struct HistCol {
    pub hid: u16,
    /// header の file (`NNNN.seg`、 1 page)
    meta: SegmentMap,
    /// 区間 k の entry の file の map (`Box<Sec>` の pointer、 0 = 無い / 捨てた) を k mod 表の大きさに置く。 位置 i は区間
    /// i >> shift の (i & mask) 番目
    secs: Box<[std::sync::atomic::AtomicUsize]>,
    /// 表に置いた区間の番号の最大 (区間の表をなめる所は境の区間からここまで: 表は 2^20 件 = 8 MiB)
    sec_hi: AtomicU64,
    /// 区間の大きさ (entry 2^shift 件)
    shift: u32,
    /// 区間の file を作るのは 1 本ずつ
    sec_lock: Mutex<()>,
    /// 古い区間を捨てた後の状態 (`Box<Trimmed>`、 null = 捨てていない)。 読み手は掴んでから (`Histories::pin`) 読む。 捨てる側は
    /// 読み手が居なくなってから前の物を落とす
    trim: AtomicPtr<Trimmed>,
    /// 入れ替えた前の `Trimmed` (列を落とすまで放さない: 掴まずに境を読む thread (区間を作る書き手・繋ぐ係・時計) が入れ替えの後も
    /// 前の物を読みうる。 古い区間を捨てるのは稀で、 1 つは土台の大きさ: レビュー 2 回目 C7)
    retired_trims: Mutex<Vec<usize>>,
    heads: Heads,
    /// heads を file から戻せなかった (開いた後に entry から作り直す)
    heads_stale: AtomicBool,
    /// 開く時に heads を file から貼れた
    heads_loaded: AtomicBool,
    dir: PathBuf,
    /// 場所を取った entry の数 (書きかけ・書けなかった穴を含む)
    len: Pad<AtomicU64>,
    /// 始まり (宣言の時刻、 古い区間を捨てたら捨てた entry の時刻の最大)。 これより前の時点は答えない
    horizon: AtomicU64,
    /// 見た最大の時刻 (時刻の分からない entry に付ける今)
    clock: AtomicU64,
    /// entry を `VOID` にした (繋ぎ直しで鎖から外す)
    voided: AtomicBool,
    readonly: bool,
    linked_upto: Pad<AtomicU64>,
    edecks: RwLock<HashMap<u64, EDeck, std::hash::BuildHasherDefault<U64Hash>>>,
    e_observed: AtomicBool,
    /// Leaf の列: 履歴が指しているのに本文の file が無かった鍵 (昇順、 [`Self::lost_payloads`] が最初に 1 回調べる)
    lost_payloads: OnceLock<Box<[u64]>>,
    /// 控えの間隔の下限 (差分の数)。 間隔は max(これ, 前の控えの束の大きさ) = 控えは 1 差分あたり 4 B 以下
    e_kmin: std::sync::atomic::AtomicUsize,
    /// 場所を取って書けなかった穴 (区間を作れなかった / 伸ばせなかった)。 繋ぐ側は穴だけを飛ばし、 他の書きかけは書き終わるのを待つ
    holes: Mutex<std::collections::BTreeSet<u64>>,
    /// 前に足そうとした時、 場所を取って書けなかった。 立っている間は、 次の場所に書けると確かめてから取る ([`Self::alloc`])
    full: AtomicBool,
    linker_stop: AtomicBool,
    /// 係の周期 (µs) と動き出す遅れ (件)。 切り分け用に変えられる
    linker_period_us: std::sync::atomic::AtomicU64,
    linker_start: AtomicU64,
    linker: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// 係の遅れの最大 (len − 繋いだ所、 測り用)
    e_lag_max: Pad<AtomicU64>,
    /// 試験用: 最初の並びの走査と lock の間で係を動かす (その間に繋いだ entry を並びが拾うかを見る)
    #[cfg(test)]
    test_link_mid: AtomicBool,
    /// 試験用: 最初の並びの走査の後・lock の前に呼ぶ
    #[cfg(test)]
    test_observe_mid: TestHook,
    /// 試験用: 値の索引を作る走査で、 最初の entry を見た後に 1 回呼ぶ
    #[cfg(test)]
    test_scan_mid: TestHookOnce,
    /// 試験用: 古い区間を捨てる途中 (始まりを上げる所と境を入れ替える所の間) で呼ぶ
    #[cfg(test)]
    test_drop_mid: TestHook,
    /// 試験用: 読みの始まりを確かめた後・鎖を読む前に 1 回呼ぶ
    #[cfg(test)]
    test_read_mid: TestHookOnce,
    /// 試験用: 場所の鎖をその場で繋ぎ直す途中 (entry を 1 つ書くたび) に呼ぶ
    #[cfg(test)]
    test_relink_mid: TestHook,
    /// 試験用: lock の下の書き直しで、 欄を書いた後・flags の前に呼ぶ
    #[cfg(test)]
    test_rewrite_mid: TestHook,
    /// 試験用 (crashsim の build だけ): engine の時計 (`now`) を壁時計より先に出す ms (列の時計が WAL の時計より先に出た所を作る)
    #[cfg(feature = "crashsim")]
    test_skew_ms: AtomicU64,
    /// 試験用 (crashsim の build だけ): 次の 1 回の cell の書き込みを書けなかった事にする (`live_set` の戻しの道を通す)
    #[cfg(feature = "crashsim")]
    test_fail_cell_write: AtomicBool,
    /// 試験用 (crashsim の build だけ): 古い区間を捨てる途中で落ちる所 (1 = 土台の一時の file を書いた後・付け替えの前、 2 = 付け替えの
    /// 後・区間を消す前、 3 = 区間を 1 つ消した後)
    #[cfg(feature = "crashsim")]
    test_abort_drop: std::sync::atomic::AtomicU8,
    /// 繋ぐのは 1 本ずつ (裏の係・読み手・繋ぎ直し。 同じ場所の entry を順に繋ぐ)
    apply_lock: Mutex<()>,
    /// 書き手で開いてから、 開く道の終わり (再生の後) まで
    opening: AtomicBool,
    /// 開く間に、 削除の後ろに書き込みが並んだ (場所, identity)
    suspects: Mutex<Vec<(u32, u32)>>,
    /// 書きかけ (entry を足してから cell を書き終えるまで) の書き手の数
    inflight: Box<[Pad<AtomicU32>]>,
    /// 履歴の位置を控える側が印を立てている間に来た書き手だけ、ここで印が外れるのを待つ。
    point_gate: parking_lot::RwLock<()>,
    /// 確定の線: 書きかけが 0 に戻った時の時計。 この時刻以下の時点の読みは後から変わらない
    settled: Pad<AtomicU64>,
    /// 繋いだ entry の最大時刻。繋ぐ係が linked_upto を公開する前に進める。
    top: Pad<AtomicU64>,
    /// 古い区間を捨てた列 (WAL の再生が始まり以前の record を足さない)
    trimmed: AtomicBool,
    /// heads を変えた場所 (前の印から。 繋ぐ lock の下で足す)。 書き出しで差分の log に書き足す
    head_dirty: Mutex<DirtySlots>,
    /// 前の印の後に 「繋ぎ直した」 を差分の log に置いた (繋ぐ lock の下で読み書き。 印を取る時に倒す): 置くのは印の間に 1 回
    relink_noted: AtomicBool,
    /// 値の行集合の log に書き足す待ち (繋ぐ lock の下で足す)
    deck_pending: Mutex<Vec<DeckOp>>,
    /// 書き出した印: heads の差分の log がこの位置まで (この位置より前の entry は繋いで書き出した)
    mark: AtomicU64,
    /// 値の行集合の log の印 (None = log が無い / 読めなかった)
    deck_mark: Mutex<Option<u64>>,
    /// 値の行集合の log の末尾 (`DECK_TAIL_*`)
    deck_tail: std::sync::atomic::AtomicU8,
    /// 開く時に log から読んでいない並び (値 → log の件の (offset, 長さ))。 最初に問われた時に読む (開く時に全部を読まない)
    deck_lazy: Mutex<HashMap<u64, Vec<(u64, u32)>>>,
    /// 読んでいない並びに、 開いた後に繋いだ差分 (読む時に足す)
    deck_lazy_tail: Mutex<HashMap<u64, Vec<Diff>>>,
    /// 開く時に heads を戻せた印 (u64::MAX = 戻せず、 全部を繋ぎ直す)
    restored_mark: AtomicU64,
    /// 鎖を書き換える数 (場所の鎖を繋ぎ直す間は奇数)。 lock を取らない読み手は読む前後で見て、 変わっていれば読み直す (繋ぎ直しの
    /// 途中の糸を混ぜない)
    relink_seq: AtomicU64,
    /// 並びを捨てた数 (繋ぐ lock の下で上げる)。 lock の外で並びを作る側は、 作り始めと入れる時で違えば作り直す
    deck_gen: AtomicU64,
    /// 書き出しは 1 本ずつ (印の順)
    ckpt_lock: Mutex<()>,
    /// sync する DB の列 (開く / 宣言の時に engine が決める): 順は (時刻, peer)、 値の変わらない書き込みも足す、 時刻の戻る entry は
    /// 値の行集合を差分で直す ([`Self::set_sync`])
    sync: AtomicBool,
    // 旧版の書き手が最終 tick に置いた変更。後着の変更と重なった時も検出する。
    legacy_ticks: OnceLock<Box<std::collections::HashSet<(u32, u64)>>>,
    ambiguous: AtomicBool,
    /// sync する DB の、 全 peer が受け取り済みの線 (`pack` した時刻、 header の `H_LINE`)。 これ以下の時刻の entry はもう足さない
    line: AtomicU64,
    /// 古い履歴を捨てる求め (`pack` した時刻、 header の `H_TRIM_REQ`)。 sync する列は min(求め, 確定済みの線) まで捨てる
    trim_req: AtomicU64,
    /// この process で求めを当てた所 (min(求め, 確定済みの線))。 これより先へ進んだ時だけ捨て直す
    trim_done: AtomicU64,
    /// 古い区間を捨てる走査が止まった区間 (残した最初の区間) の時刻の最大。 線がそこへ届くまで捨て直さない (区間を毎回なめない)
    trim_block: AtomicU64,
    /// 抜けた行。 印 (`H_GAP`) を立てる / 下ろすのもこの lock の下 (揃えている間に立った印を消さない)
    gap: Mutex<GapSlots>,
    /// 試験用: 書き手が inflight から出た直後に呼ぶ
    #[cfg(test)]
    pub(crate) test_after_write: TestHook,
}

/// header の欄 (0.40.0 では 0): 全 peer が受け取り済みの線 / 古い履歴を捨てる求め / 取り直しで進めた始まり (どれも `pack` した時刻)。
const H_LINE: usize = 128;
const H_TRIM_REQ: usize = 136;
const H_RESTART: usize = 144;
// sync の履歴を旧版の書き手が足した場合も、その分だけ開く時に調べる。
// 0.42 以前は 0。u64::MAX は、順序を直し始めてまだ heads と索引を置き直せていない印。
const H_ORDER_THROUGH: usize = 152;
// ローカルの履歴の控え。初めて控えた時にだけ宣言を識別する番号を作る。
const H_POINT_ID: usize = 160;
const H_POINT_TOP: usize = 168;
// ローカルの列の抜け (#1131): cell は変わったのに履歴に足せなかった一番早い時刻。 0 = 抜けていない (0.43.0 以前も 0。 0.40〜0.43.0 の
// 書き手はこの先を読み書きしないので、 立てた印は残る)。
const H_GAP: usize = 176;
// 揃え終えた抜けの区間 [最初に抜けた時刻, 揃えた時刻]。 何度も抜けたら全部を覆う 1 つの区間。 今は読みの答えに使わない。
const H_GAP_FROM: usize = 184;
const H_GAP_TO: usize = 192;

/// 抜けた行 ([`HistCol::note_gap`]): 開き直さずに揃える時に見る場所。
#[derive(Default)]
struct GapSlots {
    slots: DirtySlots,
    /// どの行が抜けたか分からない (前の session の印 / 揃えている途中): 表の全部の行を見る
    all: bool,
}

impl Drop for HistCol {
    fn drop(&mut self) {
        for k in self.sec_range() {
            let p = self.secs[sec_index(k)].swap(0, Ordering::AcqRel);
            if p != 0 {
                drop(unsafe { Box::from_raw(p as *mut Sec) });
            }
        }
        let t = self.trim.swap(std::ptr::null_mut(), Ordering::AcqRel);
        if !t.is_null() {
            drop(unsafe { Box::from_raw(t) });
        }
        for p in std::mem::take(&mut *self.retired_trims.lock().unwrap_or_else(|p| p.into_inner())) {
            drop(unsafe { Box::from_raw(p as *mut Trimmed) });
        }
    }
}

/// 繋ぐ係が動き出す遅れ (件) と、 末尾から空けておく件数。 書き手の書いている所に近づくと cache line を取り合う (書き手が遅くなる)。
/// 読み手は末尾まで自分で繋ぐ。
const LINKER_START: u64 = 4096;
const LINKER_GAP: u64 = 256;
/// 繋ぐ係が lock を握ったまま繋ぐ件数の上限 (読み手を待たせる長さ)。
const LINK_CHUNK: u64 = 256;

/// 鎖の書き換えの終わり (落とすと書き換えの数を偶数に戻す。 2 つ目は entry の file の header の数 = 別の process の読み手が見る物)。
struct RelinkGuard<'a>(&'a AtomicU64, Option<&'a AtomicU64>);

impl Drop for RelinkGuard<'_> {
    fn drop(&mut self) {
        if let Some(s) = self.1 {
            s.fetch_add(1, Ordering::Release);
        }
        self.0.fetch_add(1, Ordering::Release);
    }
}

/// entry の file の header の、 鎖の書き換えの数 (書き手が書き換える間は奇数)。 readonly の process はこれで読み直す。
const H_RELINK_SEQ: usize = 64;
/// readonly の読み手が奇数 (書き換え中) を待つ長さの上限。 越えたら読む (書き手が書き換えの途中で落ちた像: その後は誰も書き換えない)
const RELINK_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// 区間 1 つ: 番号と map (表は番号 mod 表の大きさで引くので、 引いた物の番号を確かめる)。
struct Sec {
    k: u64,
    m: SegmentMap,
}

/// 値ごとの差分の並び: 差分 (時刻の順) と、 差分の位置 i の時点の束 (eid の昇順) の控え。
#[derive(Default, Clone)]
struct EDeck {
    diffs: Vec<Diff>,
    snaps: Vec<(usize, Vec<u32>)>,
    /// この時刻以下の差分は最初の束に畳んだ (古い区間を捨てた時)。 これ以下の時刻の差分は足さない (繋ぎ直しで同じ物が来る)
    floor: u64,
}

impl EDeck {
    /// 時点 `t` の束。
    fn at(&self, t: u64) -> Vec<u32> {
        self.members_upto(self.diffs.partition_point(|x| x.time <= t))
    }

    /// 差分 [0, k) を当てた束 (手前の控え + 控えより後の差分)。
    fn members_upto(&self, k: usize) -> Vec<u32> {
        let (base, tail) = self.parts(k);
        let mut last: HashMap<u32, bool, std::hash::BuildHasherDefault<U64Hash>> = HashMap::default();
        for d in tail {
            last.insert(d.eid, d.idx_in & 1 == 1);
        }
        let mut out: Vec<u32> = base.iter().copied().filter(|e| last.get(e).is_none_or(|&inn| inn)).collect();
        out.extend(last.iter().filter(|&(e, &inn)| inn && base.binary_search(e).is_err()).map(|(&e, _)| e));
        out
    }

    /// 昇順・重複なしの控えと、それより後に当てる差分だけを取り出す。
    fn parts(&self, k: usize) -> (&[u32], &[Diff]) {
        let i = self.snaps.partition_point(|(pos, _)| *pos <= k);
        let (from, base): (usize, &[u32]) = if i == 0 { (0, &[]) } else { (self.snaps[i - 1].0, &self.snaps[i - 1].1) };
        (base, &self.diffs[from..k])
    }

    /// 各行の最後の出入りと控えでの状態が異なる時だけ足し引きする。
    /// 同じ行の差分が何度あっても、同じ状態を指しても `members_upto` と同じ。
    fn count_at(&self, t: u64) -> usize {
        let (base, tail) = self.parts(self.diffs.partition_point(|x| x.time <= t));
        // 広い範囲に散らばった ID で大きな表を作らない。変更が少なければ控え全体には触れない。
        if tail.len() >= 64
            && let Some(n) = Self::count_bits(base, tail)
        {
            return n;
        }
        let mut incoming = 0;
        let mut touched = 0;
        if tail.len() <= 8 {
            for (i, d) in tail.iter().enumerate() {
                if !tail[i + 1..].iter().any(|later| later.eid == d.eid) {
                    incoming += (d.idx_in & 1) as usize;
                    touched += usize::from(base.binary_search(&d.eid).is_ok());
                }
            }
        } else {
            let mut seen: std::collections::HashSet<u32, std::hash::BuildHasherDefault<U64Hash>> = Default::default();
            for d in tail.iter().rev() {
                if seen.insert(d.eid) { incoming += (d.idx_in & 1) as usize; }
            }
            touched = if seen.len() < base.len() / 8 {
                seen.iter().filter(|eid| base.binary_search(eid).is_ok()).count()
            } else {
                base.iter().filter(|&eid| seen.contains(eid)).count()
            };
        }
        base.len() - touched + incoming
    }

    /// 差分に出る行の最小 ID から最大 ID までだけを開く。外側の行は控えから変わらない。
    /// 読みの間だけ 1 行 1 bit。差分 1 件当たり最大 8 B、全体で最大 256 KiB に抑える。
    fn count_bits(base: &[u32], tail: &[Diff]) -> Option<usize> {
        let mut lo = tail.first()?.eid;
        let mut hi = lo;
        let max_words = tail.len().min(32768);
        for d in tail {
            lo = lo.min(d.eid);
            hi = hi.max(d.eid);
            if ((hi - lo) / 64) as usize >= max_words { return None; }
        }
        let left = base.partition_point(|&e| e < lo);
        let right = base.partition_point(|&e| e <= hi);
        let inside = &base[left..right];
        let outside = base.len() - inside.len();
        let width = (hi - lo) as usize + 1;
        let words = width.div_ceil(64);
        if words == 1 {
            let mut current = 0u64;
            for &e in inside { current |= 1 << (e - lo); }
            for d in tail {
                let mask = 1 << (d.eid - lo);
                if d.idx_in & 1 != 0 { current |= mask; } else { current &= !mask; }
            }
            return Some(outside + current.count_ones() as usize);
        }
        // この範囲全体の初期値を埋めず、最後に触った行だけを印す。
        let mut bits = vec![0u64; words];
        let (mut distinct, mut incoming) = (0usize, 0usize);
        for d in tail.iter().rev() {
            let i = d.eid - lo;
            let mask = 1u64 << (i % 64);
            let word = &mut bits[(i / 64) as usize];
            if *word & mask == 0 {
                *word |= mask;
                distinct += 1;
                incoming += (d.idx_in & 1) as usize;
            }
        }
        let touched = if inside.len() == width {
            distinct
        } else if distinct < inside.len() / 32 {
            let mut hits = 0;
            for (i, &word) in bits.iter().enumerate() {
                let mut w = word;
                while w != 0 {
                    let id = lo + (i * 64) as u32 + w.trailing_zeros();
                    hits += usize::from(inside.binary_search(&id).is_ok());
                    w &= w - 1;
                }
            }
            hits
        } else {
            inside.iter().map(|&id| {
                let i = id - lo;
                ((bits[(i / 64) as usize] >> (i % 64)) & 1) as usize
            }).sum()
        };
        Some(base.len() - touched + incoming)
    }

    /// 差分を 1 つ足す (時刻の順の位置に。 普通は末尾)。 控えより前に入ったら、 そこより後の控えを捨てる。 間隔が来たら控えを置く。
    #[cfg(test)]
    fn push(&mut self, x: Diff, kmin: usize) {
        self.push_in(x, kmin, None)
    }

    fn push_in(&mut self, x: Diff, kmin: usize, col: Option<&HistCol>) {
        if x.time <= self.floor && self.floor > 0 {
            return;
        }
        let key = x.key_in(col);
        let pos = if self.diffs.last().is_none_or(|y| y.key_in(col) < key) {
            self.diffs.len()
        } else {
            let p = self.diffs.partition_point(|y| y.key_in(col) < key);
            if self.diffs.get(p).is_some_and(|y| (y.time, y.idx_in) == (x.time, x.idx_in)) {
                return;
            }
            p
        };
        self.diffs.insert(pos, x);
        if self.snaps.last().is_some_and(|(i, _)| *i > pos) {
            self.snaps.retain(|(i, _)| *i <= pos);
        }
        let (last_i, last_n) = self.snaps.last().map_or((0, 0), |(i, m)| (*i, m.len()));
        if self.diffs.len() - last_i >= kmin.max(last_n) {
            let mut m = self.members_upto(self.diffs.len());
            m.sort_unstable();
            self.snaps.push((self.diffs.len(), m));
        }
    }

    /// 差分を 1 つ外す (sync する DB の列: 時刻の戻る entry が後ろの entry の 「前の値」 を変えた)。 外した位置より後の控えを捨てる。
    #[cfg(test)]
    fn remove(&mut self, x: Diff) {
        self.remove_in(x, None)
    }

    fn remove_in(&mut self, x: Diff, col: Option<&HistCol>) {
        if x.time <= self.floor && self.floor > 0 {
            return;
        }
        let key = x.key_in(col);
        let mut p = self.diffs.partition_point(|y| y.key_in(col) < key);
        while let Some(y) = self.diffs.get(p) {
            if y.key_in(col) != key {
                return;
            }
            if y.idx_in == x.idx_in {
                self.diffs.remove(p);
                if self.snaps.last().is_some_and(|(i, _)| *i > p) {
                    self.snaps.retain(|(i, _)| *i <= p);
                }
                return;
            }
            p += 1;
        }
    }

    /// 時刻の順に並べた差分 `diffs` から作る (`push` を 1 つずつ呼んだのと同じ控え)。 差分は写さず、 控えは 1 回なめる間に今の束を
    /// 保って置く (`push` は控えのたびに手前の控えから数え直す)。
    #[cfg(test)]
    fn from_sorted(diffs: Vec<Diff>, kmin: usize) -> Self {
        Self::from_sorted_with(Vec::new(), diffs, kmin)
    }

    /// [`Self::from_sorted`] の、 最初の束 `init` (古い区間を捨てた後の土台の identity) から始める版。 最初の束は位置 0 の控え。
    fn from_sorted_with(mut init: Vec<u32>, mut diffs: Vec<Diff>, kmin: usize) -> Self {
        diffs.shrink_to_fit();
        let mut snaps: Vec<(usize, Vec<u32>)> = Vec::new();
        let mut now: std::collections::HashSet<u32, std::hash::BuildHasherDefault<U64Hash>> = init.iter().copied().collect();
        if !init.is_empty() {
            init.sort_unstable();
            snaps.push((0, init));
        }
        let (mut last_i, mut last_n) = (0usize, 0usize);
        for (i, d) in diffs.iter().enumerate() {
            if d.idx_in & 1 == 1 {
                now.insert(d.eid);
            } else {
                now.remove(&d.eid);
            }
            let n = i + 1;
            if n - last_i >= kmin.max(last_n) {
                let mut m: Vec<u32> = now.iter().copied().collect();
                m.sort_unstable();
                last_i = n;
                last_n = m.len();
                snaps.push((n, m));
            }
        }
        EDeck { diffs, snaps, floor: 0 }
    }

    /// 時刻 `h` 以下の差分を最初の束に畳む (古い区間を捨てた時: 始まり h 以後の答えは同じ)。
    fn compact(&mut self, h: u64, kmin: usize) {
        let k = self.diffs.partition_point(|x| x.time <= h);
        if k == 0 {
            self.floor = self.floor.max(h);
            return;
        }
        let mut init = self.members_upto(k);
        init.sort_unstable();
        let rest = self.diffs.split_off(k);
        let mut d = EDeck::from_sorted_with(init, rest, kmin);
        d.floor = self.floor.max(h);
        *self = d;
    }

    fn bytes(&self) -> usize {
        self.diffs.len() * std::mem::size_of::<Diff>() + self.snaps.iter().map(|(_, m)| m.len() * 4 + 32).sum::<usize>()
    }
}

fn entry_path(dir: &Path, hid: u16) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.seg"))
}

fn section_path(dir: &Path, hid: u16, k: u64) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.{k:06}.sec"))
}

fn hlog_path(dir: &Path, hid: u16) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.hlog"))
}

fn deck_path(dir: &Path, hid: u16) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.byval"))
}

fn deck_tmp_path(dir: &Path, hid: u16) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.byval.tmp"))
}

/// 書き足す file の 1 件の確かめ (FNV-1a 64)。 途中で切れた / 壊れた書き足しを見分ける。
fn sum64(b: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &x in b {
        h ^= u64::from(x);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// 書き足す file の 1 件: kind・長さ・中身・確かめ。
fn put_record(out: &mut Vec<u8>, kind: u32, payload: &[u8]) {
    out.extend_from_slice(&kind.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
    let mut c = Vec::with_capacity(8 + payload.len());
    c.extend_from_slice(&kind.to_le_bytes());
    c.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    c.extend_from_slice(payload);
    out.extend_from_slice(&sum64(&c).to_le_bytes());
}

/// 書き足す file を頭から読む: (kind, 中身, この件の終わりの offset)。 途中で切れた / 確かめの合わない所で止まる。
fn read_records(b: &[u8], from: usize) -> Vec<(u32, &[u8], usize)> {
    let mut out = Vec::new();
    let mut off = from;
    while off + 8 <= b.len() {
        let kind = u32::from_le_bytes(b[off..off + 4].try_into().unwrap());
        let n = u32::from_le_bytes(b[off + 4..off + 8].try_into().unwrap()) as usize;
        let end = off + 8 + n + 8;
        if end > b.len() || sum64(&b[off..off + 8 + n]) != u64::from_le_bytes(b[off + 8 + n..end].try_into().unwrap()) {
            break;
        }
        out.push((kind, &b[off + 8..off + 8 + n], end));
        off = end;
    }
    out
}

/// heads の差分の log の header と 1 件 (印 from → to、 場所ごとの heads の 32 B)。
const HLOG_MAGIC: &[u8; 4] = b"HIL2";
const HLOG_HEADER: usize = 32;
const HLOG_DELTA: u32 = 1;
/// 場所の鎖をその場で繋ぎ直した (中身は位置 u64)。 これより後に、 その位置より後を印にした差分が無ければ、 開く時に全部を繋ぎ直す
const HLOG_RELINK: u32 = 2;
/// 差分の 1 場所: 場所 4 B・糸 8 B。
const HLOG_REC: usize = 12;
/// 値の行集合の log の header と件の種類。
const DECK_MAGIC: &[u8; 4] = b"HDK2";
const DECK_HEADER: usize = 32;
const DECK_OBSERVE: u32 = 1;
const DECK_DIFFS: u32 = 2;
const DECK_MARK: u32 = 3;
const DECK_RESET: u32 = 4;
/// 差分を外す (sync する DB の列だけ: 時刻の戻る entry が後ろの entry の 「前の値」 を変えた。 0.40.0 は sync する列の log を読まない)
const DECK_UNDIFFS: u32 = 5;
/// log の末尾: 書き出した件と印は fsync したが、 閉じの印 (その後に足す、 同じ位置の印。 [`HistCol::seal_decks`]) はまだ無い。
const DECK_TAIL_OPEN: u8 = 0;
/// log の末尾は印が 2 つ続く: 後の印は、 その前の全部の fsync が返った後に書いた。 開く時に中身を確かめない。
const DECK_TAIL_SEALED: u8 = 1;
/// 書き足し / fsync に失敗した: どこまで届いたか分からない (次の fsync が返っても、 失敗した分が届いたとは言えない)。 書き直すまで
/// 閉じの印を足さない。
const DECK_TAIL_UNSURE: u8 = 2;
/// log の差分 1 件 (時刻 8 B・位置 << 1 | 入った 8 B・eid 4 B)。
const DIFF_REC: usize = 20;

/// 値の行集合の log に書き足す待ちの 1 件 (繋ぐ lock の下で足す)。
enum DeckOp {
    /// 値 v を見始めた (その時の並び: 最初の束 + 差分 + 控えより前を捨てた時刻)
    Observe(u64, EDeck),
    Diff(u64, Diff),
    /// 差分を外した (sync する DB の列)
    Undiff(u64, Diff),
    /// 並びを全部捨てた
    Reset,
}

/// 見始めの件: 値・控えより前を捨てた時刻・差分・控え (開く時は写すだけ: 控えを数え直さない)。
fn observe_payload(v: u64, d: &EDeck) -> Vec<u8> {
    let snap_n: usize = d.snaps.iter().map(|(_, m)| 8 + m.len() * 4).sum();
    let mut p = Vec::with_capacity(24 + d.diffs.len() * DIFF_REC + snap_n);
    p.extend_from_slice(&v.to_le_bytes());
    p.extend_from_slice(&d.floor.to_le_bytes());
    p.extend_from_slice(&(d.diffs.len() as u32).to_le_bytes());
    for x in &d.diffs {
        p.extend_from_slice(&x.time.to_le_bytes());
        p.extend_from_slice(&x.idx_in.to_le_bytes());
        p.extend_from_slice(&x.eid.to_le_bytes());
    }
    p.extend_from_slice(&(d.snaps.len() as u32).to_le_bytes());
    for (i, m) in &d.snaps {
        p.extend_from_slice(&(*i as u32).to_le_bytes());
        p.extend_from_slice(&(m.len() as u32).to_le_bytes());
        for e in m {
            p.extend_from_slice(&e.to_le_bytes());
        }
    }
    p
}

/// [`observe_payload`] を読む。
fn read_observe(pay: &[u8]) -> Option<(u64, EDeck)> {
    let u32_at = |o: usize| -> Option<u32> { Some(u32::from_le_bytes(pay.get(o..o + 4)?.try_into().ok()?)) };
    let u64_at = |o: usize| -> Option<u64> { Some(u64::from_le_bytes(pay.get(o..o + 8)?.try_into().ok()?)) };
    let v = u64_at(0)?;
    let floor = u64_at(8)?;
    let nd = u32_at(16)? as usize;
    let mut o = 20;
    let mut diffs = Vec::with_capacity(nd);
    for _ in 0..nd {
        diffs.push(Diff { time: u64_at(o)?, idx_in: u64_at(o + 8)?, eid: u32_at(o + 16)?, peer: 0 });
        o += DIFF_REC;
    }
    let ns = u32_at(o)? as usize;
    o += 4;
    let mut snaps = Vec::with_capacity(ns);
    for _ in 0..ns {
        let i = u32_at(o)? as usize;
        let n = u32_at(o + 4)? as usize;
        o += 8;
        let mut m = Vec::with_capacity(n);
        for _ in 0..n {
            m.push(u32_at(o)?);
            o += 4;
        }
        snaps.push((i, m));
    }
    Some((v, EDeck { diffs, snaps, floor }))
}

/// 値の行集合の書き足し待ちを log の件に (差分は値ごとにまとめる。 順は保つ: 見始め・全部捨てたの前後で区切る)。
fn encode_deck_ops(ops: &[DeckOp], out: &mut Vec<u8>) {
    let mut run: Vec<(u64, Vec<Diff>)> = Vec::new();
    let diffs_payload = |v: u64, ds: &[Diff]| {
        let mut p = Vec::with_capacity(12 + ds.len() * DIFF_REC);
        p.extend_from_slice(&v.to_le_bytes());
        p.extend_from_slice(&(ds.len() as u32).to_le_bytes());
        for x in ds {
            p.extend_from_slice(&x.time.to_le_bytes());
            p.extend_from_slice(&x.idx_in.to_le_bytes());
            p.extend_from_slice(&x.eid.to_le_bytes());
        }
        p
    };
    let flush = |run: &mut Vec<(u64, Vec<Diff>)>, out: &mut Vec<u8>| {
        for (v, ds) in run.drain(..) {
            put_record(out, DECK_DIFFS, &diffs_payload(v, &ds));
        }
    };
    for op in ops {
        match op {
            DeckOp::Diff(v, x) => match run.iter_mut().find(|(w, _)| w == v) {
                Some((_, ds)) => ds.push(*x),
                None => run.push((*v, vec![*x])),
            },
            DeckOp::Observe(v, d) => {
                flush(&mut run, out);
                put_record(out, DECK_OBSERVE, &observe_payload(*v, d));
            }
            DeckOp::Undiff(v, x) => {
                // 外す件は書き足しの順のまま (前の差分の後に)
                flush(&mut run, out);
                put_record(out, DECK_UNDIFFS, &diffs_payload(*v, std::slice::from_ref(x)));
            }
            DeckOp::Reset => {
                run.clear();
                put_record(out, DECK_RESET, &[]);
            }
        }
    }
    flush(&mut run, out);
}

fn base_path(dir: &Path, hid: u16) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.base"))
}

fn base_tmp_path(dir: &Path, hid: u16) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.base.tmp"))
}

/// 列 `hid` の区間の file の番号 (`hist/NNNN.KKKKKK.sec`)。
fn section_files(dir: &Path, hid: u16) -> Vec<u64> {
    let pre = format!("{hid:04}.");
    let mut v: Vec<u64> = std::fs::read_dir(dir.join("hist"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|d| {
            let n = d.file_name().to_string_lossy().into_owned();
            n.strip_prefix(&pre)?.strip_suffix(".sec")?.parse().ok()
        })
        .collect();
    v.sort_unstable();
    v
}

/// `hist/` に file のある列の番号 (名前の頭の 4 桁)。
pub fn hids_on_disk(dir: &Path) -> std::collections::BTreeSet<u16> {
    std::fs::read_dir(dir.join("hist"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|d| {
            let n = d.file_name().to_string_lossy().into_owned();
            let (h, _) = n.split_once('.')?;
            (h.len() == 4).then(|| h.parse().ok()).flatten()
        })
        .collect()
}

/// 捨てた区間の後の 1 identity の土台: 捨てた区間の中のその identity の最新の entry (時点 `horizon` 以後の読みが鎖を捨てた所まで
/// たどった時の答え)。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BaseRec {
    eid: u32,
    /// flags << 56 | 深さ (entry と同じ)
    fd: u64,
    time: u64,
    value: u64,
}

impl BaseRec {
    fn change(&self) -> Change {
        Change {
            time: self.time,
            value: (self.value != ABSENT).then_some(self.value),
            seq: self.fd & DEPTH_MASK,
            observed: (self.fd >> FLAG_SHIFT) as u32 & flag::OBSERVED != 0,
            deleted: (self.fd >> FLAG_SHIFT) as u32 & flag::DELETE != 0,
            base: true,
        }
    }
}

/// 古い区間を捨てた後の状態: 残した最初の位置 (区間の頭)、 始まり (捨てた entry の時刻の最大)、 土台 (eid の順)。 読み手は 1 回の読みの
/// 間これを 1 つ掴む (境と土台が食い違わない)。
struct Trimmed {
    boundary: u64,
    horizon: u64,
    base: Vec<BaseRec>,
}

/// 試験用: 落とした `Trimmed` の数。
#[cfg(test)]
static TRIMMED_DROPS: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
impl Drop for Trimmed {
    fn drop(&mut self) {
        TRIMMED_DROPS.fetch_add(1, Ordering::Relaxed);
    }
}

impl Trimmed {
    fn get(&self, eid: u32) -> Option<&BaseRec> {
        self.base.binary_search_by_key(&eid, |b| b.eid).ok().map(|i| &self.base[i])
    }

    /// 土台の file を読む (無ければ None、 壊れていれば Err)。
    fn load(path: &Path, hid: u16) -> io::Result<Option<Trimmed>> {
        let b = match std::fs::read(path) {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let bad = || io::Error::new(io::ErrorKind::InvalidData, "hist: broken base file");
        if b.len() < BASE_HEADER || &b[0..4] != BASE_MAGIC || u32::from_le_bytes(b[4..8].try_into().unwrap()) != u32::from(hid) {
            return Err(bad());
        }
        let boundary = u64::from_le_bytes(b[8..16].try_into().unwrap());
        let horizon = u64::from_le_bytes(b[16..24].try_into().unwrap());
        let n = u64::from_le_bytes(b[24..32].try_into().unwrap()) as usize;
        if b.len() != BASE_HEADER + n * BASE_REC {
            return Err(bad());
        }
        let base = (0..n)
            .map(|i| {
                let r = &b[BASE_HEADER + i * BASE_REC..BASE_HEADER + (i + 1) * BASE_REC];
                BaseRec {
                    eid: u32::from_le_bytes(r[0..4].try_into().unwrap()),
                    fd: u64::from_le_bytes(r[8..16].try_into().unwrap()),
                    time: u64::from_le_bytes(r[16..24].try_into().unwrap()),
                    value: u64::from_le_bytes(r[24..32].try_into().unwrap()),
                }
            })
            .collect();
        Ok(Some(Trimmed { boundary, horizon, base }))
    }

    /// 土台の file を置く: 一時の名前に書いて fsync し、 名前を付け替えて dir を fsync する (付け替えが捨てるの確定)。
    fn store(&self, dir: &Path, hid: u16, before_rename: impl FnOnce()) -> io::Result<u64> {
        use std::io::Write;
        let mut b = Vec::with_capacity(BASE_HEADER + self.base.len() * BASE_REC);
        b.extend_from_slice(BASE_MAGIC);
        b.extend_from_slice(&u32::from(hid).to_le_bytes());
        b.extend_from_slice(&self.boundary.to_le_bytes());
        b.extend_from_slice(&self.horizon.to_le_bytes());
        b.extend_from_slice(&(self.base.len() as u64).to_le_bytes());
        for r in &self.base {
            b.extend_from_slice(&r.eid.to_le_bytes());
            b.extend_from_slice(&0u32.to_le_bytes());
            b.extend_from_slice(&r.fd.to_le_bytes());
            b.extend_from_slice(&r.time.to_le_bytes());
            b.extend_from_slice(&r.value.to_le_bytes());
        }
        let tmp = base_tmp_path(dir, hid);
        {
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&b)?;
            f.sync_all()?;
        }
        before_rename();
        rename_released(&tmp, &base_path(dir, hid))?;
        if let Ok(d) = std::fs::File::open(dir.join("hist")) {
            let _ = d.sync_all();
        }
        Ok(b.len() as u64)
    }
}

fn head_path(dir: &Path, hid: u16) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.head.seg"))
}

/// 深さ `d` (≥ 1) の entry の飛び幅: 飛び先の深さは d − 幅 (下の `skew_jump` の規則と同じ。 幅 = d を 2^k − 1 の和に大きい方から
/// 分けた時のいちばん小さい項)。 書き手が飛び先の深さを entry を読まずに出すのに使う。
#[inline]
fn skip_gap(mut d: u64) -> u64 {
    let mut w = 0;
    while d > 0 {
        w = (1u64 << (63 - (d + 1).leading_zeros())) - 1;
        d -= w;
    }
    w
}

/// skew binary の飛び糸: 親 `p` (深さ d) の子 (深さ d + 1) の飛び先。 `p` の飛び先 `j` (深さ dj) と `j` の飛び先 `jj` (深さ djj) の
/// 幅が揃っていれば `jj`、 そうでなければ `p`。 深さ 0 の entry の飛び糸は前の住人を指すので、 ここでは自分 (深さ 0) と見る。
#[inline]
fn skew_jump(p_idx: u64, p_depth: u64, j: Option<(u64, u64)>, jj: Option<(u64, u64)>) -> u64 {
    match (j, jj) {
        (Some((_, dj)), Some((jj_idx, djj))) if p_depth > 0 && dj > 0 && p_depth - dj == dj - djj => jj_idx,
        _ => p_idx,
    }
}

impl HistCol {
    /// 新しく作る (宣言)。 既にあれば消して作り直す (前の宣言を外した残り)。 区間の大きさは既定 (2^20 件)。
    pub fn create(dir: &Path, hid: u16, horizon: u64, slots: u32) -> io::Result<Self> {
        Self::create_with(dir, hid, horizon, slots, DEFAULT_SECTION_SHIFT)
    }

    /// 区間の大きさ (entry 2^`shift` 件) を決めて作る。
    pub fn create_with(dir: &Path, hid: u16, horizon: u64, slots: u32, shift: u32) -> io::Result<Self> {
        let shift = shift.clamp(MIN_SECTION_SHIFT, 31);
        std::fs::create_dir_all(dir.join("hist"))?;
        Self::remove_files(dir, hid);
        let meta = SegmentMap::create(&entry_path(dir, hid), HEADER, HEADER)?;
        // heads は塊を最初に書く時に作る (宣言の後に engine の枠が伸びても (`grow_entity_cap`) どの場所も heads を持つ)
        let _ = slots;
        let heads = Heads::new()?;
        let c = HistCol::new(dir, hid, meta, shift, heads, horizon, false);
        c.write_header(0);
        c.meta.flush(0, HEADER)?;
        // heads の差分の log (土台の heads は空 = 印 0) と値の行集合の log (印 0)
        c.reset_hlog(0)?;
        c.rewrite_decks(0)?;
        c.restored_mark.store(0, Ordering::Release);
        Ok(c)
    }

    /// 古い区間を捨てた列 (始まり以前の書き込みは全部土台に入っている: WAL の再生が始まり以前の record を足さない)。
    pub fn trimmed(&self) -> bool {
        self.trimmed.load(Ordering::Relaxed)
    }

    /// 開く。 header が読めなければ Err (呼び手は宣言を捨てる)。 土台の file があれば読み、 その境より前の区間の file (捨てる途中で
    /// 落ちた残り) を消す。
    pub fn open(dir: &Path, hid: u16, slots: u32, readonly: bool) -> io::Result<Self> {
        let meta = SegmentMap::open(&entry_path(dir, hid), HEADER, readonly)?;
        let _ = slots;
        let heads = Heads::new()?;
        if meta.committed() < HEADER {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "hist: short header"));
        }
        let h = unsafe { std::slice::from_raw_parts(meta.base(), 40) };
        if &h[0..4] != MAGIC || u32::from_le_bytes(h[4..8].try_into().unwrap()) != VERSION {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "hist: bad magic"));
        }
        if !readonly {
            // 前の書き手が書き換えの途中で落ちた (奇数のまま): 偶数に戻す (readonly の読み手を待たせ続けない)
            let seq = unsafe { AtomicU64::from_ptr(meta.base().add(H_RELINK_SEQ) as *mut u64) };
            if seq.load(Ordering::Acquire) & 1 == 1 {
                seq.fetch_add(1, Ordering::AcqRel);
            }
        }
        let stored_hid = u32::from_le_bytes(h[8..12].try_into().unwrap());
        if stored_hid != u32::from(hid) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "hist: himo mismatch"));
        }
        let len = u64::from_le_bytes(h[16..24].try_into().unwrap());
        let horizon = u64::from_le_bytes(h[24..32].try_into().unwrap());
        let shift = u32::from_le_bytes(h[32..36].try_into().unwrap()).clamp(MIN_SECTION_SHIFT, 31);
        if !readonly {
            let _ = remove_released(&base_tmp_path(dir, hid));
        }
        let trim = Trimmed::load(&base_path(dir, hid), hid)?;
        let c = HistCol::new(dir, hid, meta, shift, heads, horizon, readonly);
        c.opening.store(!readonly, Ordering::Relaxed);
        // 前の session の抜け: どの行かは残していない
        c.gap.lock().unwrap_or_else(|p| p.into_inner()).all = c.gap_since() != 0;
        // 0.40.0 の header では 0 (sync しない列の欄)
        let restart = c.meta_u64(H_RESTART);
        c.line.store(c.meta_u64(H_LINE), Ordering::Relaxed);
        c.trim_req.store(c.meta_u64(H_TRIM_REQ), Ordering::Relaxed);
        if restart > horizon {
            c.horizon.store(restart, Ordering::Relaxed);
            c.settled.store(restart, Ordering::Relaxed);
            c.top.store(restart, Ordering::Relaxed);
        }
        let boundary_sec = trim.as_ref().map_or(0, |t| t.boundary >> shift);
        let nsec = c.secs.len() as u64;
        if let Some(t) = trim {
            c.horizon.store(t.horizon.max(horizon).max(restart), Ordering::Relaxed);
            c.trimmed.store(true, Ordering::Relaxed);
            c.trim.store(Box::into_raw(Box::new(t)), Ordering::Release);
        }
        // 区間の file を貼る。 境より前は捨てる途中で落ちた残り: 消す
        let mut end = boundary_sec << shift;
        for k in section_files(dir, hid) {
            let p = section_path(dir, hid, k);
            if k < boundary_sec {
                if !readonly {
                    let _ = remove_released(&p);
                }
                continue;
            }
            if k - boundary_sec >= nsec {
                continue; // 表に入らない (書く時に断った所より先: 無いはず)
            }
            let m = SegmentMap::open(&p, c.sec_bytes(), readonly)?;
            end = end.max((k << shift) + (m.committed() / ENTRY) as u64);
            c.put_sec(k, m);
        }
        let len = len.min(end).max(boundary_sec << shift);
        c.len.store(len, Ordering::Relaxed);
        c.linked_upto.store(len, Ordering::Relaxed);
        // heads: きれいに閉じた時に置いた file (印 S) を貼り、 その後の書き出しごとの差分 (log) を当てて、 最後に書き出した印 M の heads に
        // する。 M より後の entry は開いた後に繋ぎ直す (`finish_open`)。 戻せなければ全部を繋ぎ直す
        let mapped = c.mapped_end().max(len);
        match c.restore_heads(len.max(mapped)) {
            Some(m) => {
                c.restored_mark.store(m, Ordering::Release);
                c.mark.store(m, Ordering::Release);
                if m == len && readonly {
                    c.heads_loaded.store(true, Ordering::Release);
                } else if readonly {
                    // readonly は繋ぎ直せない (entry を書く)
                    c.heads_stale.store(true, Ordering::Release);
                }
            }
            None => c.heads_stale.store(true, Ordering::Release),
        }
        if !readonly {
            let _ = remove_released(&deck_tmp_path(dir, hid));
        }
        let a = std::time::Instant::now();
        c.load_decks();
        if std::env::var_os("ENCHU_HIST_TIMING").is_some() {
            let sz = std::fs::metadata(deck_path(dir, hid)).map(|m| m.len()).unwrap_or(0);
            eprintln!("[hist timing] load decks: {:.0} ms ({} decks, file {:.1} MB)", a.elapsed().as_secs_f64() * 1e3, c.edecks.read().unwrap_or_else(|p| p.into_inner()).len(), sz as f64 / 1e6);
        }
        // 時計は最後の entry まで (readonly でも読む)。 heads の差分は header より先に届く: 戻した印 M が header の len より後なら、 そこまでの
        // entry はもう繋いであって `finish_open` は見ない。 ここで読まないと、 時計と控えの時刻が最後の entry より前に戻る (#1135)
        let len = c.len.load(Ordering::Relaxed);
        let mark = c.restored_mark.load(Ordering::Relaxed);
        let end = if mark == u64::MAX { len } else { len.max(mark) };
        let mut top = c.horizon().max(c.meta_u64(H_POINT_TOP));
        for i in len.saturating_sub(4096).max(c.boundary())..end {
            if let Some(e) = c.valid(i) {
                top = top.max(e.time);
            }
        }
        c.top.store(top, Ordering::Relaxed);
        c.clock.store(top, Ordering::Relaxed);
        Ok(c)
    }

    fn new(dir: &Path, hid: u16, meta: SegmentMap, shift: u32, heads: Heads, horizon: u64, readonly: bool) -> Self {
        let nsec = MAX_SECTIONS as usize;
        HistCol {
            hid,
            meta,
            secs: zeroed_table(nsec),
            sec_hi: AtomicU64::new(0),
            shift,
            sec_lock: Mutex::new(()),
            trim: AtomicPtr::new(std::ptr::null_mut()),
            retired_trims: Mutex::new(Vec::new()),
            heads,
            heads_stale: AtomicBool::new(false),
            heads_loaded: AtomicBool::new(false),
            dir: dir.to_path_buf(),
            len: Pad(AtomicU64::new(0)),
            horizon: AtomicU64::new(horizon),
            clock: AtomicU64::new(horizon),
            voided: AtomicBool::new(false),
            readonly,
            linked_upto: Pad(AtomicU64::new(0)),
            edecks: RwLock::new(HashMap::default()),
            e_observed: AtomicBool::new(false),
            lost_payloads: OnceLock::new(),
            e_kmin: std::sync::atomic::AtomicUsize::new(1024),
            holes: Mutex::new(std::collections::BTreeSet::new()),
            full: AtomicBool::new(false),
            linker_stop: AtomicBool::new(false),
            linker_period_us: std::sync::atomic::AtomicU64::new(200),
            linker_start: AtomicU64::new(LINKER_START),
            linker: Mutex::new(None),
            e_lag_max: Pad(AtomicU64::new(0)),
            #[cfg(test)]
            test_link_mid: AtomicBool::new(false),
            #[cfg(test)]
            test_observe_mid: Mutex::new(None),
            #[cfg(test)]
            test_scan_mid: Mutex::new(None),
            #[cfg(test)]
            test_drop_mid: Mutex::new(None),
            #[cfg(test)]
            test_read_mid: Mutex::new(None),
            #[cfg(test)]
            test_relink_mid: Mutex::new(None),
            #[cfg(test)]
            test_rewrite_mid: Mutex::new(None),
            #[cfg(feature = "crashsim")]
            test_skew_ms: AtomicU64::new(0),
            #[cfg(feature = "crashsim")]
            test_fail_cell_write: AtomicBool::new(false),
            #[cfg(feature = "crashsim")]
            test_abort_drop: std::sync::atomic::AtomicU8::new(0),
            apply_lock: Mutex::new(()),
            opening: AtomicBool::new(false),
            suspects: Mutex::new(Vec::new()),
            inflight: (0..STRIPES).map(|_| Pad(AtomicU32::new(0))).collect(),
            point_gate: parking_lot::RwLock::new(()),
            settled: Pad(AtomicU64::new(horizon)),
            top: Pad(AtomicU64::new(horizon)),
            trimmed: AtomicBool::new(false),
            head_dirty: Mutex::new(DirtySlots::default()),
            relink_noted: AtomicBool::new(false),
            deck_pending: Mutex::new(Vec::new()),
            mark: AtomicU64::new(0),
            deck_mark: Mutex::new(None),
            deck_tail: std::sync::atomic::AtomicU8::new(DECK_TAIL_OPEN),
            deck_lazy: Mutex::new(HashMap::new()),
            deck_lazy_tail: Mutex::new(HashMap::new()),
            restored_mark: AtomicU64::new(u64::MAX),
            relink_seq: AtomicU64::new(0),
            deck_gen: AtomicU64::new(0),
            ckpt_lock: Mutex::new(()),
            sync: AtomicBool::new(false),
            legacy_ticks: OnceLock::new(),
            ambiguous: AtomicBool::new(false),
            line: AtomicU64::new(0),
            trim_req: AtomicU64::new(0),
            trim_done: AtomicU64::new(0),
            trim_block: AtomicU64::new(0),
            gap: Mutex::new(GapSlots::default()),
            #[cfg(test)]
            test_after_write: Mutex::new(None),
        }
    }

    /// sync する DB の列にする (開いた直後・宣言の時、 書き手より前)。 順は (時刻, peer)、 値の変わらない書き込みも足し、 時刻の戻る
    /// entry は値の行集合を差分で直す。 sync しない列にした時は何も変えない (sync を外す道は無い)。
    pub fn set_sync(&self, on: bool) {
        self.sync.store(on, Ordering::Release);
    }

    /// sync する DB の列か。
    #[inline]
    pub fn is_sync(&self) -> bool {
        self.sync.load(Ordering::Relaxed)
    }

    fn meta_u64(&self, off: usize) -> u64 {
        unsafe { AtomicU64::from_ptr(self.meta.base().add(off) as *mut u64) }.load(Ordering::Acquire)
    }

    fn put_meta_u64(&self, off: usize, v: u64) {
        if self.readonly {
            return;
        }
        unsafe { AtomicU64::from_ptr(self.meta.base().add(off) as *mut u64) }.store(v, Ordering::Release);
        self.meta.mark_dirty(off, 8);
    }

    /// 全 peer が受け取り済みの線 (sync する DB、 `pack` した時刻)。
    pub fn line(&self) -> u64 {
        self.line.load(Ordering::Acquire)
    }

    /// 確定済みの線 (sync する DB の列): max(始まり, 全 peer が受け取り済みの線)。 これ以下の時刻の entry は足さない (後から届いた
    /// 古い書き込みは、 LWW で勝てば線の直後に 「遅くとも」 で、 負ければ入れない)。 sync しない列は始まり。
    pub fn fixed(&self) -> u64 {
        if self.is_sync() { self.horizon().max(self.line()) } else { self.horizon() }
    }

    /// 全 peer が受け取り済みの線を `t` へ進める (下げない)。 進んだら true。 header に置く (書き出しで disk へ)。
    pub fn advance_line(&self, t: u64) -> bool {
        if self.line.fetch_max(t, Ordering::AcqRel) >= t {
            return false;
        }
        self.put_meta_u64(H_LINE, self.line());
        true
    }

    /// 古い履歴を捨てる求め (`pack` した時刻、 0 = 無い)。
    pub fn trim_request(&self) -> u64 {
        self.trim_req.load(Ordering::Acquire)
    }

    /// 古い履歴を捨てる求めを `t` へ (下げない、 header に置く)。 求めが進んだら true。
    pub fn request_trim(&self, t: u64) -> bool {
        if self.trim_req.fetch_max(t, Ordering::AcqRel) >= t {
            return false;
        }
        self.put_meta_u64(H_TRIM_REQ, self.trim_request());
        true
    }

    /// 求めを当てる所 (min(求め, 確定済みの線)) が前に当てた所より先なら、 その所 (捨て直す)。
    pub fn trim_due(&self) -> Option<u64> {
        let t = self.trim_request().min(self.fixed());
        (t > 0 && t > self.trim_done.load(Ordering::Acquire) && t >= self.trim_block.load(Ordering::Acquire)).then_some(t)
    }

    /// 求めを `t` まで当てた (捨てる区間が無かった時も)。
    pub fn note_trim_done(&self, t: u64) {
        self.trim_done.fetch_max(t, Ordering::AcqRel);
    }

    /// 始まりを `t` へ進める (取り直しを受けた: それより前の書き込みは届いていないことがある)。 それより前の時点は `TooOld`。
    /// 進んだら true。 header に置く。
    pub fn restart_at(&self, t: u64) -> bool {
        if self.horizon.fetch_max(t, Ordering::AcqRel) >= t {
            return false;
        }
        self.settled.fetch_max(t, Ordering::AcqRel);
        self.clock.fetch_max(t, Ordering::AcqRel);
        self.put_meta_u64(H_RESTART, self.meta_u64(H_RESTART).max(t));
        true
    }

    /// 区間の file 1 本の大きさ (byte)。
    fn sec_bytes(&self) -> usize {
        ENTRY << self.shift
    }

    /// 区間の大きさ (entry の数)。
    pub fn section_entries(&self) -> u64 {
        1 << self.shift
    }

    /// 区間 `k` の map (無い / 捨てたなら None)。
    #[inline]
    fn sec(&self, k: u64) -> Option<&SegmentMap> {
        let p = self.secs[sec_index(k)].load(Ordering::Acquire);
        // SAFETY: 捨てる側は読み手 (掴んだ者) と繋ぐ lock の持ち主が居なくなってから落とす
        let s = (p != 0).then(|| unsafe { &*(p as *const Sec) })?;
        (s.k == k).then_some(&s.m)
    }

    /// 区間 `k` の map を表に置く (作った時 / 開く時)。
    fn put_sec(&self, k: u64, m: SegmentMap) {
        self.secs[sec_index(k)].store(Box::into_raw(Box::new(Sec { k, m })) as usize, Ordering::Release);
        self.sec_hi.fetch_max(k, Ordering::AcqRel);
    }

    /// 表に置きうる区間の番号 (境の区間から置いた最大まで、 表の大きさ以下)。
    fn sec_range(&self) -> std::ops::RangeInclusive<u64> {
        let hi = self.sec_hi.load(Ordering::Acquire);
        let lo = (self.boundary() >> self.shift).max(hi.saturating_sub(MAX_SECTIONS - 1));
        lo..=hi
    }

    /// 位置 `idx` の区間の中の offset (byte)。
    #[inline]
    fn off_in(&self, idx: u64) -> usize {
        (idx & ((1 << self.shift) - 1)) as usize * ENTRY
    }

    /// 古い区間を捨てた後の状態 (掴んだ読み手 / 繋ぐ lock の持ち主だけが読む)。
    #[inline]
    fn trim_state(&self) -> Option<&Trimmed> {
        let p = self.trim.load(Ordering::Acquire);
        (!p.is_null()).then(|| unsafe { &*p })
    }

    /// 残した最初の位置 (これより前の区間は捨てた)。
    pub fn boundary(&self) -> u64 {
        self.trim_state().map_or(0, |t| t.boundary)
    }

    /// identity `eid` の土台 (捨てた区間の中の最新の entry)。
    fn base_of(&self, eid: u32) -> Option<BaseRec> {
        self.trim_state().and_then(|t| t.get(eid).copied())
    }

    /// 列 `hid` の file 2 本 (宣言を外す時に engine が消す。 map は engine が閉じるまで残る)。
    pub fn paths(dir: &Path, hid: u16) -> [PathBuf; 7] {
        [
            entry_path(dir, hid),
            head_path(dir, hid),
            base_path(dir, hid),
            hlog_path(dir, hid),
            deck_path(dir, hid),
            deck_tmp_path(dir, hid),
            base_tmp_path(dir, hid),
        ]
    }

    /// 列 `hid` の file を全部消す (宣言を外した時)。
    pub fn remove_files(dir: &Path, hid: u16) {
        let _ = std::fs::remove_dir_all(dir.join("hist").join(format!("{hid:04}.leaf")));
        for p in Self::paths(dir, hid) {
            let _ = remove_released(&p);
        }
        for k in section_files(dir, hid) {
            let _ = remove_released(&section_path(dir, hid, k));
        }
    }

    #[doc(hidden)]
    pub fn horizon(&self) -> u64 {
        self.horizon.load(Ordering::Acquire)
    }

    /// 列の時計と、繋ぐ係が見た最大時刻の大きい方。まだ繋いでいない末尾は読まない。
    pub fn clock(&self) -> u64 {
        self.clock.load(Ordering::Acquire).max(self.top.load(Ordering::Acquire))
    }

    /// WAL の無い session の書き込みの時刻: 壁時計の ms と、 列の時計 + 1 の大きい方 (同じ列の時刻は戻らない)。 列の時計を進める。
    pub fn now(&self) -> u64 {
        let ms = wall_ms();
        #[cfg(feature = "crashsim")]
        let ms = ms + self.test_skew_ms.load(Ordering::Relaxed);
        let wall = pack(enchudb_oplog::Hlc { wall: ms, logical: 0, peer: 0 });
        // 並行した 2 人が同じ前回の値を読んでも、同じ時刻を渡さない。
        // 時点を確定した直後に、先に読んでいた書き手が追い付く場合も同じ。
        let mut old = self.clock.load(Ordering::Acquire);
        loop {
            let t = wall.max(old.saturating_add(1));
            match self.clock.compare_exchange_weak(old, t, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return t,
                Err(new) => old = new,
            }
        }
    }

    /// 書きかけを始める (WAL に積む前 / entry を足す前)。 数は thread ごとの line に分ける (書き手どうしが 1 つの atomic を取り合わない)。
    /// 始めた thread で [`Self::end_write`] を呼ぶ。
    pub fn begin_write(&self) {
        let count = &self.inflight[stripe()];
        while count.fetch_add(1, Ordering::AcqRel) & POINT_PAUSE != 0 {
            count.fetch_sub(1, Ordering::AcqRel);
            // 既に書きかけの thread に CPU を渡す。再加算の前には何も握らない。
            drop(self.point_gate.read());
        }
    }

    /// 書きかけを終える (cell を書いた後)。 確定の線は動かさない (読み手が [`Self::settled`] で進める)。
    pub fn end_write(&self) {
        self.inflight[stripe()].fetch_sub(1, Ordering::AcqRel);
        #[cfg(test)]
        if let Some(f) = self.test_after_write.lock().unwrap().as_ref() {
            f(self);
        }
    }

    /// 履歴に抜けがあれば、 一番早い抜けの時刻 (0 = 無い)。 書き手の居ない事 (`inflight`) を見た後に読めば、 出た書き手の抜けは必ず見える。
    pub fn gap_since(&self) -> u64 {
        self.meta_u64(H_GAP)
    }

    #[cfg(test)]
    pub(crate) fn put_gap_for_test(&self, time: u64) {
        self.put_meta_u64(H_GAP, time);
    }

    /// 揃え終えた抜けの区間 (最初に抜けた時刻, 揃えた時刻)。 無ければ None。
    pub fn healed_gap(&self) -> Option<(u64, u64)> {
        let to = self.meta_u64(H_GAP_TO);
        (to != 0).then(|| (self.meta_u64(H_GAP_FROM), to))
    }

    /// 場所 `slot` の cell は変わったのに、 時刻 `time` の entry を足せなかった (#1131)。 書き手は inflight から出る前に呼ぶ。
    /// header に置くので、 checkpoint を進める前の書き出し ([`Self::write_out`]) で disk に届く。
    #[cold]
    pub(crate) fn note_gap(&self, slot: u32, time: u64) {
        let mut g = self.gap.lock().unwrap_or_else(|p| p.into_inner());
        g.slots.insert(slot);
        let (old, time) = (self.gap_since(), time.max(1));
        if old == 0 || time < old {
            self.put_meta_u64(H_GAP, time);
        }
    }

    /// 揃え始める: 見る場所を取り出す (None = 表の全部の行)。 [`Self::end_heal`] まで [`Self::close_gap`] は印を下ろさない。
    pub(crate) fn begin_heal(&self) -> Option<Vec<u32>> {
        let mut g = self.gap.lock().unwrap_or_else(|p| p.into_inner());
        let slots = g.slots.take();
        (!std::mem::replace(&mut g.all, true)).then_some(slots)
    }

    /// 揃え終わる: `left` は揃えられなかった場所。
    pub(crate) fn end_heal(&self, left: &[u32]) {
        let mut g = self.gap.lock().unwrap_or_else(|p| p.into_inner());
        g.all = false;
        for &s in left {
            g.slots.insert(s);
        }
    }

    /// 揃え終えていれば、 足した entry を書き出してから印を下ろす。 まだ揃っていない場所があれば何も下ろさず false。
    pub(crate) fn close_gap(&self) -> io::Result<bool> {
        let aligned = |g: &GapSlots| !g.all && g.slots.n == 0 && !self.heads_stale();
        if self.gap_since() == 0 {
            return Ok(true);
        }
        if !aligned(&self.gap.lock().unwrap_or_else(|p| p.into_inner())) {
            return Ok(false);
        }
        enchudb_oplog::io_point("history.gap.entries")?;
        self.write_out(false)?;
        // 揃える時に作った区間の file の名前も届かせる
        crate::db_files::sync_dir(&self.dir.join("hist"))?;
        enchudb_oplog::io_point("history.gap.clear")?;
        {
            let g = self.gap.lock().unwrap_or_else(|p| p.into_inner());
            if !aligned(&g) {
                return Ok(false); // 書き出している間にまた抜けた
            }
            let since = self.gap_since();
            let from = self.healed_gap().map_or(since, |(f, _)| f.min(since));
            self.put_meta_u64(H_GAP_FROM, from);
            self.put_meta_u64(H_GAP_TO, self.clock().max(since));
            self.put_meta_u64(H_GAP, 0);
        }
        enchudb_oplog::io_point("history.gap.header")?;
        self.meta.flush(0, HEADER)?;
        Ok(true)
    }

    /// 確定の線 (この時刻以下の時点の読みは後から変わらない)。 末尾を繋いで時計 `t0` を読んでから書きかけを数え、 無ければ `t0` まで
    /// 進める: `t0` 以下の時刻でまだ足されていない書き込みは、 時刻を取る前から書きかけに数えられている (`t0` の entry は数える前に
    /// 足されていて、 それより前に時刻を取った書き込みはその前に始めている)。 数える途中で始めて終えた書き込みの entry は足されて
    /// いるので、 読みが繋いで見る。
    pub fn settled(&self) -> u64 {
        if !self.readonly {
            self.catch_up();
        }
        // sync する DB の列: 他の peer の書き込みは後から (古い時刻で) 届くので、 確定の線は確定済みの線 (始まり / 全 peer が受け取り
        // 済みの線) そのもの。 それ以下の時刻の entry はもう足さない (書きかけの自分の書き込みも線の直後に寄せる: `note_raw_by`)
        if self.is_sync() {
            return self.fixed();
        }
        let t0 = self.clock();
        if self.inflight.iter().all(|c| c.load(Ordering::Acquire) == 0) {
            self.settled.fetch_max(t0, Ordering::AcqRel);
        }
        self.settled.load(Ordering::Acquire)
    }


    /// 列の時計を `t` まで進める (後に足す entry の時刻は `t` より後)。
    pub fn advance_clock(&self, t: u64) {
        self.clock.fetch_max(t, Ordering::AcqRel);
    }

    /// 時刻の分からない entry に付ける今 (見た最大 + 1)。
    pub fn tick(&self) -> u64 {
        // 末尾 (まだ繋いでいない entry) の時刻も時計に入れてから (書き手は `top` を上げない)
        self.catch_up();
        let t = self.clock() + 1;
        self.clock.fetch_max(t, Ordering::AcqRel);
        t
    }

    /// 場所を取った entry の数。
    pub fn len(&self) -> u64 {
        self.len.load(Ordering::Acquire)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// disk の大きさ (残した区間の entry の分 + heads の commit)。
    pub fn disk_bytes(&self) -> (u64, u64) {
        let hb = std::fs::metadata(head_path(&self.dir, self.hid)).map(|m| m.len()).unwrap_or(0);
        let live = self.len().saturating_sub(self.boundary()) * ENTRY as u64;
        (HEADER as u64 + live, hb.max(self.heads.hi.load(Ordering::Acquire) * HEAD as u64))
    }

    /// 列の file (header・区間・土台) の disk の上の大きさ (割り当てた block)。
    pub fn disk_allocated(&self) -> u64 {
        let size = |p: PathBuf| allocated(&p);
        size(entry_path(&self.dir, self.hid))
            + size(base_path(&self.dir, self.hid))
            + section_files(&self.dir, self.hid).into_iter().map(|k| size(section_path(&self.dir, self.hid, k))).sum::<u64>()
    }

    fn write_header(&self, len: u64) {
        // 宣言の始まりは magic を書く前に読む (初めて書く時は header が空: 今の始まり)
        let decl = self.declared_horizon();
        let h = unsafe { std::slice::from_raw_parts_mut(self.meta.base(), 40) };
        h[0..4].copy_from_slice(MAGIC);
        h[4..8].copy_from_slice(&VERSION.to_le_bytes());
        h[8..12].copy_from_slice(&u32::from(self.hid).to_le_bytes());
        h[12..16].copy_from_slice(&0u32.to_le_bytes());
        h[16..24].copy_from_slice(&len.to_le_bytes());
        // 宣言の始まり (捨てた後の始まりは土台の file)
        h[24..32].copy_from_slice(&decl.to_le_bytes());
        h[32..36].copy_from_slice(&self.shift.to_le_bytes());
        self.meta.mark_dirty(0, 40);
        if self.meta_u64(H_POINT_ID) != 0 {
            // 先に採番した書き手が遅れて末尾に書くことがある。末尾の 4096 件より前にある
            // 最大の時刻も保ち、開き直してから同じ時刻を使わない。
            self.put_meta_u64(H_POINT_TOP, self.top.load(Ordering::Acquire));
        }
    }

    /// 宣言の始まり (header に置いた値。 古い区間を捨てても変わらない: 宣言 (`{db}/tables` の HIS1) と同じ)。
    #[doc(hidden)]
    pub fn declared_horizon(&self) -> u64 {
        let h = unsafe { std::slice::from_raw_parts(self.meta.base(), 32) };
        let stored = u64::from_le_bytes(h[24..32].try_into().unwrap());
        if &h[0..4] == MAGIC { stored } else { self.horizon() }
    }

    /// 位置 `idx` の entry の場所 (区間は在ること: 書き手は `alloc` の後、 繋ぐ側は lock の下で境より後)。
    #[inline]
    fn ptr(&self, idx: u64) -> *mut u8 {
        let m = self.sec(idx >> self.shift).expect("hist: section");
        unsafe { m.base().add(self.off_in(idx)) }
    }

    #[inline]
    fn flags_cell(&self, idx: u64) -> &AtomicU64 {
        unsafe { AtomicU64::from_ptr(self.ptr(idx) as *mut u64) }
    }

    #[inline]
    fn mark_entry_dirty(&self, idx: u64) {
        if let Some(m) = self.sec(idx >> self.shift) {
            m.mark_dirty(self.off_in(idx), ENTRY);
        }
    }

    /// entry `idx` (flags の立った物だけ。 `VOID` も返す)。 区間が無い / 捨てた位置は None。
    ///
    /// 境より前は区間の pointer を読まない: 古い区間を捨てる側は境を見せてから世代を進め、 前の世代の読み手だけを待って区間を外す。
    /// 世代を進めた後に掴んだ読み手も、 鎖をたどる時に境より前の entry を先読みする (`floor` は prev と飛び先を両方先に読む) ので、
    /// pointer を読んだ後に外されると外した map を読む
    #[inline]
    fn valid(&self, idx: u64) -> Option<Entry> {
        if idx < self.boundary() {
            return None;
        }
        let m = self.sec(idx >> self.shift)?;
        let off = self.off_in(idx);
        if off + ENTRY > m.committed() {
            return None;
        }
        let p = unsafe { m.base().add(off) };
        let fd = unsafe { AtomicU64::from_ptr(p as *mut u64) }.load(Ordering::Acquire);
        let flags = (fd >> FLAG_SHIFT) as u32;
        if flags & flag::VALID == 0 {
            return None;
        }
        unsafe {
            Some(Entry {
                flags,
                depth: fd & DEPTH_MASK,
                eid: std::ptr::read(p.add(E_EID) as *const u32),
                prev: std::ptr::read(p.add(E_PREV) as *const u64),
                jump: std::ptr::read(p.add(E_JUMP) as *const u64),
                time: std::ptr::read(p.add(E_TIME) as *const u64),
                value: std::ptr::read(p.add(E_VALUE) as *const u64),
                order: u64::from(std::ptr::read(p.add(E_LOGICAL) as *const u32)) << 32 | u64::from(std::ptr::read(p.add(E_PEER) as *const u32)),
            })
        }
    }

    // 差分の並びを作る時は鎖を繋ぎ直す係と並走する。書き手が公開してから
    // 変えない logical だけを読む。呼び手は列の世代を掴むか、繋ぐ lock を持つ。
    fn logical_at(&self, idx: u64) -> u32 {
        if idx < self.boundary() {
            return 0;
        }
        let Some(m) = self.sec(idx >> self.shift) else { return 0 };
        let off = self.off_in(idx);
        if off + ENTRY > m.committed() {
            return 0;
        }
        // SAFETY: 確保済みの entry (64 B) 内、4 B 境界。差分が引くのは公開済みの位置だけ。
        unsafe { std::ptr::read(m.base().add(off + E_LOGICAL) as *const u32) }
    }

    /// 糸 (位置 + 1) の先の entry。
    #[inline]
    fn at(&self, link: u64) -> Option<(u64, Entry)> {
        if link == NONE {
            return None;
        }
        probe!(HOPS, 1);
        self.valid(link - 1).map(|e| (link - 1, e))
    }

    fn write(&self, idx: u64, e: &Entry) {
        if e.time > self.top.load(Ordering::Relaxed) {
            self.top.store(e.time, Ordering::Release);
        }
        self.rewrite(idx, e);
    }

    /// 繋ぐ lock の下で entry を書き直す (区間は捨てられない)。 汚れの印は flags の後に付ける: 前に付けると、 並んだ書き出しが印を
    /// 使った後の flags が次の書き出しで disk に行かない (レビュー C6)。
    fn rewrite(&self, idx: u64, e: &Entry) {
        let m = self.sec(idx >> self.shift).expect("hist: section");
        let off = self.off_in(idx);
        unsafe {
            let p = m.base().add(off);
            std::ptr::write(p.add(E_EID) as *mut u32, e.eid);
            std::ptr::write(p.add(E_PREV) as *mut u64, e.prev);
            std::ptr::write(p.add(E_JUMP) as *mut u64, e.jump);
            std::ptr::write(p.add(E_TIME) as *mut u64, e.time);
            std::ptr::write(p.add(E_VALUE) as *mut u64, e.value);
            std::ptr::write(p.add(E_PEER) as *mut u32, e.order as u32);
            #[cfg(test)]
            if let Some(f) = self.test_rewrite_mid.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
                f(self);
            }
            AtomicU64::from_ptr(p as *mut u64).store(fd_of(e.flags, e.depth), Ordering::Release);
            m.mark_dirty(off, ENTRY);
        }
    }

    /// `top` は後で繋ぐ係が進める。区間を引くのは 1 回、汚れの印は flags より前に付ける:
    /// flags を書いた後は繋ぐ側がこの entry を越えて区間を捨てうる (書き手は掴んでいない) ので、 flags の後に区間に触らない (汚れの
    /// 印より後・flags より前に書き出しが走っても、 繋ぐ側が糸を書く時にもう一度印を付ける)。
    fn write_body(&self, idx: u64, e: &Entry, moved_author: u32) {
        if e.order != 0 && at_last_tick(e.time) && e.flags & (flag::OBSERVED | flag::BASE) == 0
            && self.legacy_ticks.get().is_some_and(|xs| xs.contains(&(e.eid, e.time)))
        {
            self.mark_ambiguous();
        }
        let m = self.sec(idx >> self.shift).expect("hist: section");
        let off = self.off_in(idx);
        unsafe {
            let p = m.base().add(off);
            std::ptr::write(p.add(E_EID) as *mut u32, e.eid);
            std::ptr::write(p.add(E_PREV) as *mut u64, e.prev);
            std::ptr::write(p.add(E_JUMP) as *mut u64, e.jump);
            std::ptr::write(p.add(E_TIME) as *mut u64, e.time);
            std::ptr::write(p.add(E_VALUE) as *mut u64, e.value);
            std::ptr::write(p.add(E_PEER) as *mut u32, e.order as u32);
            std::ptr::write(p.add(E_AUTHOR) as *mut u32, moved_author);
            std::ptr::write(p.add(E_LOGICAL) as *mut u32, (e.order >> 32) as u32);
            m.mark_dirty(off, ENTRY);
            AtomicU64::from_ptr(p as *mut u64).store(fd_of(e.flags, e.depth), Ordering::Release);
        }
    }

    /// 区間 `k` の map (無ければ file を作って貼る)。 残した区間が表の大きさを越えるなら断る。
    fn ensure_sec(&self, k: u64) -> io::Result<&SegmentMap> {
        if let Some(m) = self.sec(k) {
            return Ok(m);
        }
        let _g = self.sec_lock.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(m) = self.sec(k) {
            return Ok(m);
        }
        let nsec = self.secs.len() as u64;
        if k - (self.boundary() >> self.shift).min(k) >= nsec {
            return Err(io::Error::new(io::ErrorKind::StorageFull, "hist: too many sections kept (drop old history)"));
        }
        if self.secs[sec_index(k)].load(Ordering::Acquire) != 0 {
            // 前に使った区間がまだ外れていない (捨てる途中)
            return Err(io::Error::new(io::ErrorKind::StorageFull, "hist: too many sections kept (drop old history)"));
        }
        let path = section_path(&self.dir, self.hid, k);
        let m = SegmentMap::create(&path, self.sec_bytes(), (64 * ENTRY).min(self.sec_bytes())).inspect_err(|e| {
            // 作った後に伸ばせない / 貼れない: 空の file を残すと、 この区間の残りの書き込みが全部 「もう在る」 で失敗し続ける
            if e.kind() != io::ErrorKind::AlreadyExists {
                let _ = remove_released(&path);
            }
        })?;
        self.put_sec(k, m);
        Ok(self.sec(k).expect("section"))
    }

    /// 場所を取る。 取った後に区間を作れない / 伸ばせない時は、 その場所を穴として控えて Err (繋ぐ側は穴だけを飛ばす。 書きかけの
    /// entry は時間で飛ばさず、 書き終わるのを待つ)。
    ///
    /// 一度断られた後は、 次の場所に書けるようになるまで場所を取らない (#1139: 断った書き込みは空きが戻るまで何度も届き直す。 そのたびに
    /// 穴を作ると、 書かないまま区間を使い切って先の区間へ進む)。
    fn alloc(&self) -> io::Result<u64> {
        if self.full.load(Ordering::Relaxed) {
            self.ensure_room(1)?;
            self.full.store(false, Ordering::Relaxed);
        }
        // SeqCst: 差分の並びを作る側の 「見た」 を立てる → len を読む、 との約束 (`build_deck`。 x86 では lock xadd のまま)
        let idx = self.len.fetch_add(1, Ordering::SeqCst);
        match self.alloc_at(idx) {
            Ok(()) => Ok(idx),
            Err(e) => {
                self.full.store(true, Ordering::Relaxed);
                self.abandon(&[idx]);
                Err(e)
            }
        }
    }

    /// 取った場所 `at` に書くのをやめる (穴にする: 繋ぐ側が待たない)。
    pub(crate) fn abandon(&self, at: &[u64]) {
        self.holes.lock().unwrap_or_else(|p| p.into_inner()).extend(at.iter().filter(|&&i| i < MAX_POS));
    }

    /// 今の末尾から `n` 件を書けるように、 区間の file を作って伸ばす。 場所は取らない (足りなければ何も変えずに Err)。 この後に他の書き手が
    /// 場所を取ることはあるので、 足す側は自分の足しの失敗も見る。
    pub(crate) fn ensure_room(&self, n: usize) -> io::Result<()> {
        let mut at = self.len.load(Ordering::SeqCst);
        let end = at.saturating_add(n as u64);
        while at < end {
            let last = (at | (self.section_entries() - 1)).min(end - 1);
            self.alloc_at(last)?;
            at = last + 1;
        }
        Ok(())
    }

    fn alloc_at(&self, idx: u64) -> io::Result<()> {
        if idx >= MAX_POS {
            return Err(io::Error::new(io::ErrorKind::StorageFull, "hist: 2^56 entries"));
        }
        let m = self.ensure_sec(idx >> self.shift)?;
        let end = self.off_in(idx) + ENTRY;
        if end > m.committed() {
            m.grow_amortized(end)?;
        }
        Ok(())
    }

    /// `idx` は場所を取って書けなかった穴か。
    fn is_hole(&self, idx: u64) -> bool {
        idx >= MAX_POS || self.holes.lock().unwrap_or_else(|p| p.into_inner()).contains(&idx)
    }

    #[inline]
    fn head(&self, slot: u32) -> u64 {
        match self.heads.slot_ptr(slot) {
            Some(p) => unsafe { AtomicU64::from_ptr(p as *mut u64) }.load(Ordering::Acquire),
            None => NONE,
        }
    }

    /// heads の写し (書き手、 行の lock の下): (位置, 最新の entry (prev は 0 = 読まない))。
    #[inline]
    fn head_copy(&self, slot: u32) -> Option<(u64, Entry)> {
        let p = self.heads.slot_ptr(slot)?;
        let link = unsafe { AtomicU64::from_ptr(p as *mut u64) }.load(Ordering::Acquire);
        if link == NONE {
            return None;
        }
        unsafe {
            let fd = std::ptr::read(p.add(H_FD) as *const u64);
            let time = std::ptr::read(p.add(H_TIME) as *const u64);
            let peer = std::ptr::read(p.add(H_PEER) as *const u32);
            let logical = if peer != 0 && at_last_tick(time) { self.logical_at(link - 1) } else { 0 };
            Some((
                link - 1,
                Entry {
                    flags: (fd >> FLAG_SHIFT) as u32,
                    depth: fd & DEPTH_MASK,
                    eid: std::ptr::read(p.add(H_EID) as *const u32),
                    prev: 0,
                    jump: std::ptr::read(p.add(H_JUMP) as *const u64),
                    time,
                    value: std::ptr::read(p.add(H_VALUE) as *const u64),
                    order: u64::from(logical) << 32 | u64::from(peer),
                },
            ))
        }
    }

    /// heads の場所 `p` に写しを書く (糸は書かない)。
    unsafe fn put_head_copy(p: *mut u8, e: &Entry) {
        unsafe {
            std::ptr::write(p.add(H_EID) as *mut u32, e.eid);
            std::ptr::write(p.add(H_PEER) as *mut u32, e.order as u32);
            std::ptr::write(p.add(H_FD) as *mut u64, fd_of(e.flags, e.depth));
            std::ptr::write(p.add(H_JUMP) as *mut u64, e.jump);
            std::ptr::write(p.add(H_TIME) as *mut u64, e.time);
            std::ptr::write(p.add(H_VALUE) as *mut u64, e.value);
        }
    }

    /// 場所 `slot` の最新を entry `link` (`e` はその中身、 None なら空にする) にする。 塊を作れなければ Err (memory が無い)。
    fn set_head(&self, slot: u32, link: u64, e: Option<&Entry>) -> io::Result<()> {
        let p = if e.is_some() {
            self.heads.slot_ptr_mut(slot)?
        } else {
            match self.heads.slot_ptr(slot) {
                Some(p) => p,
                None => return Ok(()), // 塊が無い = もう空
            }
        };
        unsafe {
            if let Some(e) = e {
                Self::put_head_copy(p, e);
            }
            AtomicU64::from_ptr(p as *mut u64).store(if e.is_some() { link } else { NONE }, Ordering::Release);
        }
        // 場所の最大は大体変わらない: 読んで越える時だけ RMW
        if self.heads.hi.load(Ordering::Relaxed) <= u64::from(slot) {
            self.heads.hi.fetch_max(u64::from(slot) + 1, Ordering::AcqRel);
        }
        self.head_dirty.lock().unwrap_or_else(|p| p.into_inner()).insert(slot);
        Ok(())
    }

    /// heads の持てる場所の数 (塊を書く時に作るので、 いつも場所の全部 = 2^32)。
    pub fn heads_reserved_slots(&self) -> u64 {
        1 << 32
    }

    pub fn heads_loaded(&self) -> bool {
        self.heads_loaded.load(Ordering::Acquire)
    }

    pub fn heads_stale(&self) -> bool {
        self.heads_stale.load(Ordering::Acquire)
    }

    pub(crate) fn ambiguous_order(&self) -> bool {
        self.ambiguous.load(Ordering::Acquire)
    }

    /// 読み始めた後、追い付く間に、古い時計との衝突や繋ぎ直しの失敗が判明しうる。
    pub(crate) fn checked_read<T>(&self, answer: T) -> Result<T, HistError> {
        if self.heads_stale() || self.ambiguous_order() { Err(HistError::Unavailable) } else { Ok(answer) }
    }

    fn mark_ambiguous(&self) {
        if !self.ambiguous.swap(true, Ordering::AcqRel) {
            eprintln!(
                "warning: history of himo {}: multiple changes share a truncated legacy logical clock. History reads and trims on this column are unavailable. Current cells remain accessible.",
                self.hid
            );
        }
    }

    fn order_checked(&self, len: u64) {
        // 旧版の logical が分からない位置が残る間は、開き直した時にも調べる。
        self.put_meta_u64(H_ORDER_THROUGH, if self.legacy_ticks.get().is_some() { 0 } else { len });
    }

    /// きれいに閉じる時 (書き手の居ない所): heads を file に置く (印 = 書き出した entry の数)。
    pub fn persist_heads(&self) -> io::Result<()> {
        self.drain();
        if self.readonly {
            return Ok(());
        }
        self.write_out(false)?;
        if self.heads_stale() {
            return Ok(());
        }
        // 土台を置き直して差分の log を空に (次に開く時は土台だけを貼る)
        let _ck = self.ckpt_lock.lock().unwrap_or_else(|p| p.into_inner());
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        let l = self.linked_upto.load(Ordering::Acquire);
        if l != self.mark.load(Ordering::Acquire) {
            return Ok(()); // 書き出しの後に繋いだ (書き手が居た): 差分の log のまま
        }
        // きれいに閉じる時は heads 全体を土台に置いて log を空にする (開く時は貼るだけ: 差分を当てると場所ごとに entry を読む = 場所 60 万で
        // 0.6 s。 閉じるたびに heads 全体 (場所 100 万で 32 MB) を書く値段と取り替える)
        if std::fs::metadata(hlog_path(&self.dir, self.hid)).map(|m| m.len()).unwrap_or(0) > HLOG_HEADER as u64 {
            self.heads.persist(&head_path(&self.dir, self.hid), l)?;
            self.reset_hlog(l)?;
        }
        // 値の行集合の log が並びの 2 倍より大きければ書き直す
        let size = std::fs::metadata(deck_path(&self.dir, self.hid)).map(|m| m.len()).unwrap_or(0);
        let live: usize = self.edecks.read().unwrap_or_else(|p| p.into_inner()).values().map(|d| d.diffs.len() * 16 + 64).sum();
        if size > 2 * live as u64 + 4096 && self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).is_empty() {
            self.rewrite_decks(l)?;
        }
        // 次に開く時に、 最後の書き出しの中身 (値を多く引いた後は並びの全部) を読み直さないように
        self.seal_decks();
        Ok(())
    }

    /// 場所 `slot` の鎖で、 identity `eid` の最新の entry (前の住人へは最初の entry の飛び糸でたどる)。
    fn latest_of(&self, slot: u32, eid: u32) -> Option<(u64, Entry)> {
        let mut cur = self.at(self.head(slot));
        // 住人の数は残した entry の数を越えない (繋ぎ直しと重なった読みが輪をたどっても止まる。 その回は読み直す)
        let mut hops = self.len().saturating_sub(self.boundary()) + 1;
        while let Some((idx, e)) = cur {
            if hops == 0 {
                return None;
            }
            hops -= 1;
            if e.eid == eid {
                return Some((idx, e));
            }
            // この identity の最初の entry まで飛んで、 前の住人へ。 最初の entry を捨てた (前は捨てた区間) なら、 前の住人は残した
            // 区間に居ない (読みは土台へ)
            let (_, first) = self.first_of(idx, e);
            if first.depth > 0 {
                return None;
            }
            cur = self.at(first.jump);
        }
        None
    }

    /// identity の最初の entry (深さ 0) まで飛び糸でたどる。
    fn first_of(&self, mut idx: u64, mut e: Entry) -> (u64, Entry) {
        while e.depth > 0 {
            let next = if e.jump != NONE && e.jump != e.prev { e.jump } else { e.prev };
            match self.at(next) {
                Some((i, n)) if n.depth < e.depth => {
                    idx = i;
                    e = n;
                }
                _ => break,
            }
        }
        (idx, e)
    }

    /// 鎖 (時刻の順) で、 時刻 `t` 以下の最新の entry と、 その次の entry (無ければ None)。 `from` は identity の最新。
    fn floor(&self, from: (u64, Entry), t: u64) -> (Option<(u64, Entry)>, Option<Entry>) {
        let (mut idx, mut e) = from;
        let mut next: Option<Entry> = None;
        loop {
            probe!(FLOOR_HOPS, 1);
            if e.time <= t {
                return (Some((idx, e)), next);
            }
            if e.depth == 0 {
                return (None, Some(e));
            }
            // 飛び先も t より後なら飛ぶ (飛ばした entry のうち一番古い物が 「次」 の候補 = 飛び先の 1 つ後。 飛び先の後は
            // 飛ばした区間の中なので、 次は prev で 1 つずつ戻った時に決める)。 飛び先と prev は互いに依らない場所なので両方を先に
            // 読む (2 つの外れの待ちが重なる。 飛ばない時に飛び先を読んだ待ちが prev の待ちに足されない。 深い履歴で 1 回の読みが
            // 飛び先の読み損 ~1.5 回分の外れを払っていた)
            let jumped = if e.jump != e.prev { self.at(e.jump) } else { None };
            let back = self.at(e.prev);
            if let Some((ji, je)) = jumped
                && je.time > t
                && je.depth < e.depth
            {
                idx = ji;
                e = je;
                next = None;
                continue;
            }
            match back {
                Some((pi, pe)) if pe.depth < e.depth => {
                    next = Some(e);
                    idx = pi;
                    e = pe;
                }
                _ => return (None, Some(e)),
            }
        }
    }

    /// 鎖 (順は (時刻, peer)) で、 (`t`, `peer`) 以下の最新の entry (sync する DB の列)。 `from` は identity の最新。
    fn floor_key(&self, from: (u64, Entry), t: u64, order: u64) -> Option<(u64, Entry)> {
        let (mut fl, _) = self.floor(from, t);
        while let Some((_, f)) = fl {
            if f.time < t || f.order <= order {
                break;
            }
            fl = if f.depth == 0 { None } else { self.at(f.prev).filter(|(_, p)| p.depth < f.depth) };
        }
        fl
    }

    /// 足す entry の糸と印を決める (場所 `slot` の鎖を読む)。 足さない (同じ書き込み / 値が変わらない) なら None。
    #[allow(clippy::too_many_arguments)]
    fn plan(&self, slot: u32, eid: u32, v: u64, time: u64, order: u64, extra: u32, absent: bool) -> Option<Plan> {
        let sync = self.is_sync();
        let hc = self.head_copy(slot);
        let head = hc.map_or(NONE, |(i, _)| i + 1);
        let mut disordered = false;
        // 速い道: 場所の最新がこの identity (heads の写しだけを読む)。 でなければ鎖をたどる (前の住人 / 新しい住人)
        let latest = match hc {
            Some((i, e)) if e.eid == eid => Some((i, e)),
            _ => self.latest_of(slot, eid),
        };
        let (prev, depth, jump, flags) = match latest {
            Some((li, le)) => {
                if sync {
                    // sync する DB の列: 書き込みの集まり (順は (時刻, peer))。 同じ (時刻, peer, 値) の entry (同じ record の再配送・
                    // 再生) だけを落とす。 値の変わらない書き込みも足す (後から間に届く書き込みがあると変更になる: 届いた順で答えを
                    // 変えない)。 最新より前の (時刻, peer) は鎖の途中に入れる (`disordered`: 足した後にその場所を繋ぎ直す)
                    if extra & flag::OBSERVED == 0 && (time, order) <= (le.time, le.order) {
                        let mut same = self.floor_key(self.at(li + 1).unwrap_or((li, le)), time, order);
                        while let Some((_, f)) = same
                            && (f.time, f.order) == (time, order)
                        {
                            if f.value == v && f.flags & flag::OBSERVED == 0 {
                                return None;
                            }
                            same = if f.depth == 0 { None } else { self.at(f.prev).filter(|(_, p)| p.depth < f.depth) };
                        }
                    }
                    disordered = (time, order) < (le.time, le.order);
                } else if extra & flag::OBSERVED == 0 && time <= le.time {
                    // 同じ時刻・同じ値の entry があれば足さない (再生・当て直し)。 時刻だけ同じで値が違うのは別の書き込み: 時刻を詰める
                    // 所で logical を切った (壁時計が戻っていた間、 HLC は wall を止めて logical を増やす) / 時計の entry (`OBSERVED`)
                    let (fl, _) = self.floor(self.at(li + 1).unwrap_or((li, le)), time);
                    // 同じ時刻の entry は 1 つとは限らない (logical を切った所 / 時計の entry): 同じ時刻の entry を全部見る
                    let mut same = fl;
                    while let Some((_, f)) = same
                        && f.time == time
                    {
                        if f.value == v && f.flags & flag::OBSERVED == 0 {
                            return None;
                        }
                        same = if f.depth == 0 { None } else { self.at(f.prev).filter(|(_, p)| p.depth < f.depth) };
                    }
                    // 時刻の戻る entry (再生が、 後の entry まで届いた像に前の書き込みを当て直す): その時刻の前の値と同じなら変更
                    // ではない (書いた時も足さなかった)
                    let before = match fl {
                        Some((_, f)) => f.value,
                        None => self.base_of(eid).filter(|b| b.time <= time).map_or(ABSENT, |b| b.value),
                    };
                    if before == v && extra & flag::BASE == 0 {
                        return None;
                    }
                    // 最新と同じ時刻で値の違う書き込みは、 順に足す (鎖の上で後の entry が勝つ = 書いた順)
                    disordered = time < le.time;
                }
                if !sync && le.value == v && extra & flag::BASE == 0 && time >= le.time {
                    return None; // 値が変わらない (書き直し) は変更ではない
                }
                // 飛び先の深さは深さだけで決まる (d − skip_gap(d))。 幅が揃う時だけ飛び先の entry を読んで、 その飛び先へ
                let jump = if le.depth == 0 {
                    li + 1
                } else {
                    let dj = le.depth - skip_gap(le.depth);
                    let djj = if dj > 0 { dj - skip_gap(dj) } else { 0 };
                    match self.at(le.jump) {
                        Some((_, je)) if dj > 0 && le.depth - dj == dj - djj => je.jump,
                        _ => li + 1,
                    }
                };
                if head != li + 1 {
                    // 前の住人の entry (今の住人の後ろ): 鎖の頭にはできない。 足した後にその場所を繋ぎ直す
                    disordered = true;
                }
                (li + 1, le.depth + 1, jump, 0)
            }
            None => match self.base_of(eid) {
                // 前の entry を捨てた identity (鎖の頭が捨てた区間 / heads が捨てる前の印のまま): 土台から続ける
                Some(b) => {
                    if !sync && b.value == v && extra & flag::BASE == 0 {
                        return None; // 土台と同じ値 = 変更ではない
                    }
                    if hc.is_some_and(|(_, h)| h.eid != eid) {
                        // 前の住人 (鎖の頭は今の住人): 頭にはできない。 足した後にその場所を繋ぎ直す (レビュー 2 回目 C8)
                        disordered = true;
                    }
                    (NONE, (b.fd & DEPTH_MASK) + 1, NONE, 0)
                }
                None => {
                    if absent && !sync {
                        return None; // 値の無い所を外す = 変更ではない (sync する列は足す: 後から前に届く書き込みがありうる)
                    }
                    if sync && extra & flag::PEND != 0 && hc.is_some() {
                        // sync する DB の列: 前の住人 (消えた行) の最初の entry (削除より前の書き込みが削除の後に届いた・場所はもう
                        // 次の住人の物)。 鎖の頭にはできない: 足した後にその場所を繋ぎ直す
                        disordered = true;
                    }
                    (NONE, 0, head, flag::FIRST)
                }
            },
        };
        Some(Plan {
            prev,
            depth,
            jump,
            // `PEND` (前の住人の印) は鎖の形を決めるだけで entry には残さない
            flags: (flags | flag::VALID | extra) & !flag::PEND,
            disordered,
            to_head: match latest {
                None => !disordered,
                Some((li, _)) => head == li + 1,
            },
            old: latest.map(|(_, e)| e.value).or_else(|| self.base_of(eid).map(|b| b.value)).unwrap_or(ABSENT),
        })
    }

    /// 調べ用: identity `eid` の entry を位置の順に全部 (位置, 印, 深さ, prev, 時刻, 値)。
    #[doc(hidden)]
    pub fn raw_entries(&self, eid: u32) -> Vec<(u64, u32, u64, u64, u64, u64)> {
        (self.boundary()..self.len()).filter_map(|i| self.valid(i).filter(|e| e.eid == eid).map(|e| (i, e.flags, e.depth, e.prev, e.time, e.value))).collect()
    }

    /// 控えの間隔の下限。
    pub fn set_e_kmin(&self, k: usize) {
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        self.e_kmin.store(k.max(1), Ordering::Release);
        self.forget_decks();
    }

    /// (係の今の遅れ, 遅れの最大, 差分の並びの memory)。
    pub fn e_stats(&self) -> (u64, u64, usize) {
        let lag = self.len().saturating_sub(self.linked_upto.load(Ordering::Acquire));
        let b = self.edecks.read().unwrap_or_else(|p| p.into_inner()).values().map(|d| d.bytes()).sum();
        (lag, self.e_lag_max.swap(0, Ordering::AcqRel), b)
    }

    /// 測り用: 値ごとの (値, 差分の数, 差分の容量, 控えの数, 控えの eid の数の合計)。
    #[doc(hidden)]
    pub fn e_deck_detail(&self) -> Vec<ValueIndexDetail> {
        let decks = self.edecks.read().unwrap_or_else(|p| p.into_inner());
        let mut v: Vec<_> = decks
            .iter()
            .map(|(&k, d)| (k, d.diffs.len(), d.diffs.capacity(), d.snaps.len(), d.snaps.iter().map(|(_, m)| m.len()).sum()))
            .collect();
        v.sort_unstable();
        v
    }

    /// 測り用: entry の file の random な場所を `n` 回、 前の読みの値で次の場所を決めて読む (糸をたどるのと同じ、 待ちが重ならない読み)。
    /// 1 回の ns。
    #[cfg(feature = "column-history-bench")]
    pub fn probe_dependent_reads(&self, n: u32) -> f64 {
        let lo = self.boundary();
        let len = self.len().saturating_sub(lo).max(1);
        let mut x = 0x2545_F491_4F6C_DD1Du64;
        let t = std::time::Instant::now();
        for _ in 0..n {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let idx = lo + x % len;
            if let Some(e) = self.valid(idx) {
                x ^= e.time; // 次の場所が今の読みに依る
            }
        }
        t.elapsed().as_nanos() as f64 / f64::from(n)
    }

    /// 試験用 (crashsim の build だけ): 次の 1 回の cell の書き込みを書けなかった事にする。
    #[cfg(feature = "crashsim")]
    pub fn test_fail_next_cell_write(&self) {
        self.test_fail_cell_write.store(true, Ordering::Release);
    }

    /// 試験用 (crashsim の build だけ): 書けなかった事にする印を取る (立っていれば true、 倒す)。
    #[cfg(feature = "crashsim")]
    pub fn test_take_fail_cell_write(&self) -> bool {
        self.test_fail_cell_write.swap(false, Ordering::AcqRel)
    }

    /// 試験用 (crashsim の build だけ): engine の時計を壁時計より `ms` 先に出す。
    #[cfg(feature = "crashsim")]
    pub fn test_abort_drop_at(&self, at: u8) {
        self.test_abort_drop.store(at, Ordering::Relaxed);
    }

    /// 試験用: 書きかけを 1 つ持ったまま / 放す (確定の線を止める)。
    #[cfg(feature = "crashsim")]
    pub fn test_hold_write(&self, on: bool) {
        if on {
            self.inflight[0].fetch_add(1, Ordering::AcqRel);
        } else {
            self.inflight[0].fetch_sub(1, Ordering::AcqRel);
        }
    }

    #[cfg(feature = "crashsim")]
    fn test_abort_point(&self, at: u8) {
        if self.test_abort_drop.load(Ordering::Relaxed) == at {
            std::process::abort();
        }
    }

    #[cfg(feature = "crashsim")]
    pub fn test_skew_clock(&self, ms: u64) {
        self.test_skew_ms.store(ms, Ordering::Relaxed);
    }

    /// 試験用: 足して繋ぐ。 entry が鎖に残ったら true (同じ書き込み・値の変わらない書き込みは繋ぐ時に落ちる)。
    #[cfg(test)]
    pub fn note(&self, slot: u32, eid: u32, value: Option<u64>, time: u64, extra: u32) -> io::Result<bool> {
        let idx = self.len.load(Ordering::SeqCst);
        self.note_raw(slot, eid, value, time, extra)?;
        self.catch_up();
        Ok(self.valid(idx).is_some_and(|e| e.flags & flag::VOID == 0))
    }

    /// 書き込み (行の lock の下): entry を糸なし (`LAZY`) で足すだけ。 場所は `jump` に置く (繋ぐ時に使う)。
    pub fn note_raw(&self, slot: u32, eid: u32, value: Option<u64>, time: u64, extra: u32) -> io::Result<bool> {
        self.note_raw_by(slot, eid, value, time, extra, 0)
    }

    /// [`Self::note_raw`] の、 書き手の peer `peer` を持たせる形 (sync する DB の列: 順は (時刻, peer))。
    pub fn note_raw_by(&self, slot: u32, eid: u32, value: Option<u64>, time: u64, extra: u32, peer: u32) -> io::Result<bool> {
        self.note_ordered(slot, eid, value, time, extra, packed_order(time, peer))
    }

    pub(crate) fn note_ordered(&self, slot: u32, eid: u32, value: Option<u64>, time: u64, extra: u32, order: u64) -> io::Result<bool> {
        self.append_ordered(slot, eid, value, time, extra, order, false)
    }

    /// 開く時の突き合わせが足す 「遅くとも」 の entry: cell の版数の書き込みと同じ (時刻, 順) に並べる (sync する DB の列、 #1138)。
    /// 後から届く書き込みとの前後が、 その書き込みが届いていた peer と同じになる (同じ (wall, logical) でも peer で決まる)。 元の書き手を
    /// `E_AUTHOR` にも置き、 0.42 までの寄せた変更 (順を 0 に直す: [`Self::restore_sync_order`]) と見分ける。
    pub(crate) fn note_settled(&self, slot: u32, eid: u32, value: Option<u64>, time: u64, extra: u32, order: u64) -> io::Result<bool> {
        self.append_ordered(slot, eid, value, time, extra, order, true)
    }

    #[allow(clippy::too_many_arguments)]
    fn append_ordered(&self, slot: u32, eid: u32, value: Option<u64>, time: u64, extra: u32, order: u64, settled: bool) -> io::Result<bool> {
        let v = value.unwrap_or(ABSENT);
        let sync = self.is_sync();
        // 書き手の分からない (peer 0) 突き合わせの entry は順を持たない
        let order = if sync && !(settled && order as u32 == 0) { order } else { 0 };
        // sync する DB の列: 確定済みの線以下の時刻の entry は足さない (線の直後に 「遅くとも」 で寄せる。 宣言の時の値は始まりちょうど)。
        // 受けた書き込みの道は呼ぶ前に決めている (LWW で負けた物は入れない): ここは開く時の突き合わせなど時刻を作る道の守り
        // 線の直後に寄せたのは本体に当たった変更だけ。元の時刻の違う書き手を peer 順に並べると、
        // 最後に当てた値より古い値が残る。順を 0 に揃えると位置の順 (行の lock の下で当てた順) に
        // なり、本当にこの時刻を持つ変更 (sync の peer は非 0) より前になる。WAL と cell の版はそのまま。
        let fixed = if sync { self.fixed() } else { 0 };
        let (time, extra, order, author) = if sync && extra & flag::BASE == 0 && time <= fixed {
            (fixed.saturating_add(1), extra | flag::OBSERVED, 0, order as u32)
        } else {
            (time, extra, order, if settled { order as u32 } else { 0 })
        };
        // 古い区間を捨てた列で始まり以下の時刻 (開く時の突き合わせの 「遅くとも」 が tombstone / cell の版数を使う時など): 始まりの直後に
        // 寄せる。 値の索引は始まり以下の差分を畳んだ後なので、 そのまま足すと索引に入らず、 また始まりより前に新しい entry が並ぶ
        // (レビュー A10)
        let (time, extra) = if self.trimmed() && time <= self.horizon() { (self.horizon() + 1, extra | flag::OBSERVED) } else { (time, extra) };
        let idx = self.alloc()?;
        // `top` (見た最大の時刻) は書き手が触らない (書き手どうしが 1 つの line を取り合う)。 繋ぐ係が繋いだ分の最大で上げる
        self.write_body(idx, &Entry { flags: flag::VALID | flag::LAZY | extra, depth: 0, eid, prev: NONE, jump: u64::from(slot), time, value: v, order }, author);
        Ok(true)
    }

    /// 繋ぐ: [繋いだ所, len) を位置の順に繋ぐ。 場所を取ってまだ書いていない entry は書き終わるのを待つ (読み手の答えに、 それより
    /// 後に書き終えた書き込みを落とさない。 取った後に書けなかった穴だけを飛ばす)。 繋いだ数。 読み手も呼ぶ (手伝う)。
    pub fn catch_up(&self) -> usize {
        self.catch_up_behind(0, 0, true)
    }

    /// 繋ぐ係の 1 回: 遅れが `start` 件に届いていなければ何もしない。 繋ぐのは末尾から `gap` 件手前まで (書き手が書いている entry と同じ
    /// cache line を係が読み書きして行き来させないように)。 `wait` でなければ書きかけの entry の手前で戻る (裏の係: 次の回に続ける)。
    fn catch_up_behind(&self, start: u64, gap: u64, wait: bool) -> usize {
        let n = self.len.load(Ordering::SeqCst);
        let from = self.linked_upto.load(Ordering::Acquire);
        if from >= n {
            return 0;
        }
        self.e_lag_max.fetch_max(n - from, Ordering::Relaxed);
        if n - from < start.max(1) {
            return 0;
        }
        // lock は LINK_CHUNK 件ごとに放す (読み手は末尾を繋ぐのに同じ lock を取る: 係の一続きの間ずっと待たせない)。 繋いだ所も
        // 区切りごとに見せる
        let n = self.len.load(Ordering::SeqCst).saturating_sub(gap);
        self.link_until(n, wait)
    }

    /// [0, n) だけを繋ぐ。控えより後の書き込みは待たない。
    fn link_until(&self, n: u64, wait: bool) -> usize {
        let mut done = 0usize;
        loop {
            probe!(LOCKS, 1);
            let pending = {
                let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
                let mut i = self.linked_upto.load(Ordering::Acquire);
                if i >= n {
                    return done;
                }
                let stop = n.min(i.saturating_add(LINK_CHUNK));
                let start = i;
                let mut pending = None;
                let mut top = 0u64;
                while i < stop {
                    let Some(e) = self.valid(i) else {
                        if self.is_hole(i) {
                            i += 1;
                            continue;
                        }
                        // 書き終わっていない (場所を取った書き手が書いている): 時間で飛ばさない (飛ばすと後で書かれた entry が繋がれず、
                        // 繋いだ所がその区間を越えて古い区間を捨てる側が書き手の区間を外しうる)
                        pending = Some(i);
                        break;
                    };
                    if e.flags & flag::LAZY != 0
                        && e.flags & flag::VOID == 0
                        && let Err(err) = self.apply_e(i, e)
                    {
                        self.link_failed(&err);
                    }
                    top = top.max(e.time);
                    i += 1;
                }
                self.top.fetch_max(top, Ordering::AcqRel);
                self.linked_upto.store(i, Ordering::Release);
                if i > start {
                    self.forget_holes(i);
                }
                done += (i - start) as usize;
                probe!(LINKED, i - start);
                if pending.is_none() && i >= n {
                    return done;
                }
                pending
            };
            if let Some(i) = pending {
                if !wait {
                    return done;
                }
                // lock の外で書き終わるのを待つ (書き手は場所を取ってから cell を書くまでの間に lock を取らない)
                // 待つ間に別の者がこの穴を繋ぎ越えると、 穴の控えも捨てられる ([`Self::forget_holes`]): 繋いだ所も見る
                let mut spins = 0u32;
                while self.valid(i).is_none() && !self.is_hole(i) && self.linked_upto.load(Ordering::Acquire) <= i {
                    spins += 1;
                    if spins < 64 {
                        std::hint::spin_loop();
                    } else if spins < 256 {
                        std::thread::yield_now();
                    } else {
                        std::thread::sleep(std::time::Duration::from_micros(50));
                    }
                }
            }
        }
    }

    /// 繋いだ所より前の穴の控えを捨てる。
    fn forget_holes(&self, upto: u64) {
        let mut h = self.holes.lock().unwrap_or_else(|p| p.into_inner());
        if h.first().is_some_and(|&x| x < upto) {
            *h = h.split_off(&upto);
        }
    }

    /// 繋げなかった (heads の塊を作れない = memory が無い): heads は entry と合わない。 読みは答えず (`heads_stale`)、 書き出しは
    /// heads の file を置かない (次に開く時に entry から全部を繋ぎ直す)。
    fn link_failed(&self, err: &io::Error) {
        if !self.heads_stale.swap(true, Ordering::AcqRel) {
            eprintln!("warning: history of himo {}: cannot link an entry ({err}); reads are refused until the DB is reopened", self.hid);
        }
    }

    /// 糸なしの entry `idx` を繋ぎ、 見た値の差分の並びに足す。
    fn apply_e(&self, idx: u64, mut e: Entry) -> io::Result<()> {
        let slot = e.jump as u32;
        let extra = e.flags & (flag::OBSERVED | flag::DELETE | flag::BASE | flag::PEND);
        let Some(pl) = self.plan(slot, e.eid, e.value, e.time, e.order, extra, e.value == ABSENT) else {
            let c = self.flags_cell(idx);
            c.store((c.load(Ordering::Acquire) | (u64::from(flag::VOID) << FLAG_SHIFT)) & !(u64::from(flag::LAZY) << FLAG_SHIFT), Ordering::Release);
            self.mark_entry_dirty(idx);
            if extra & flag::DELETE != 0 && self.is_sync() {
                // sync する DB の列: もう在る削除が届き直した。 削除が保存される前に落ちると、 自分の後の書き込みを WAL が足し直し、 行は削除が
                // 届き直すまで生きる。 届き直した時に、 始めに届いた時と同じくその書き込みを外す (#1093)
                return self.drop_later_writes(slot, &e);
            }
            return Ok(());
        };
        e.flags = pl.flags;
        e.depth = pl.depth;
        e.prev = pl.prev;
        e.jump = pl.jump;
        self.rewrite(idx, &e);
        if pl.disordered {
            if self.is_sync() && e.flags & flag::DELETE != 0 {
                // sync する DB の列: 削除優先。 後から届いた削除より後の時刻の書き込み (削除を知らずに書いた) は、 削除が先に届いた
                // peer では捨てる書き込み。 鎖から外す (cell も削除で落ちた: 履歴の最新 = cell を保つ)
                self.void_after_delete(slot, idx, &e)?;
                return Ok(());
            }
            // sync する DB の列: 今の住人の鎖の途中に入る entry は、 入れた所から後ろだけを繋ぎ直す (場所の entry を全部書き直さない)。
            // 住人の最初より前 / 前の住人に入る形は場所ごと繋ぎ直す
            if !(self.is_sync() && self.insert_in_chain(slot, idx, &e)?) {
                self.relink_slot(slot, idx)?;
            }
            if self.is_sync() {
                // sync する DB の列: 値の行集合は捨てずに、 入れた entry の前後の差分だけを直す (他の peer の書き込みは時刻の戻る
                // entry として普通に届く: そのたびに並びを捨てると、 次の読みが履歴の全部をなめ直す)
                self.deck_insert_delta(slot, idx);
                return Ok(());
            }
        } else if pl.to_head {
            self.set_head(slot, idx + 1, Some(&e))?;
        }
        if self.e_observed.load(Ordering::Acquire) && pl.old != e.value {
            let kmin = self.e_kmin.load(Ordering::Relaxed);
            let mut decks = self.edecks.write().unwrap_or_else(|p| p.into_inner());
            for (val, inn) in [(pl.old, false), (e.value, true)] {
                if val == ABSENT {
                    continue;
                }
                let x = Diff { time: e.time, idx_in: (idx << 1) | u64::from(inn), eid: e.eid, peer: e.order as u32 };
                if !decks.contains_key(&val) && self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).contains_key(&val) {
                    // log にあってまだ読んでいない並び: 読む時に足す差分として持ち、 log にも書き足す
                    self.deck_lazy_tail.lock().unwrap_or_else(|p| p.into_inner()).entry(val).or_default().push(x);
                    self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()).push(DeckOp::Diff(val, x));
                    continue;
                }
                if let Some(d) = decks.get_mut(&val) {
                    d.push_in(x, kmin, Some(self));
                    self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()).push(DeckOp::Diff(val, x));
                }
            }
        }
        Ok(())
    }

    /// 時点 `t` に値 `v` だった eid。 末尾を繋いでから、 値の差分の並び (無ければ係を止めて作る。 書き手は止めない) の手前の控え
    /// + K 以内の差分。
    pub fn pull_at_e(&self, v: u64, t: u64) -> Result<Vec<u32>, TooOld> {
        self.check_horizon(t)?;
        self.drain();
        self.pull_linked(v, t)
    }

    pub(crate) fn count_at_e(&self, v: u64, t: u64) -> Result<usize, TooOld> {
        self.check_horizon(t)?;
        self.drain();
        self.count_linked(v, t)
    }

    // 履歴の位置を照合済みなら、それより後に場所を取った書き手を待たない。
    pub(crate) fn pull_linked(&self, v: u64, t: u64) -> Result<Vec<u32>, TooOld> {
        self.read_linked_deck(v, t, EDeck::at)
    }

    pub(crate) fn count_linked(&self, v: u64, t: u64) -> Result<usize, TooOld> {
        self.read_linked_deck(v, t, EDeck::count_at)
    }

    fn read_linked_deck<T>(&self, v: u64, t: u64, read: impl FnOnce(&EDeck, u64) -> T) -> Result<T, TooOld> {
        self.check_horizon(t)?;
        let mut tries = 0u32;
        let out = loop {
            {
                let decks = self.edecks.read().unwrap_or_else(|p| p.into_inner());
                if let Some(d) = decks.get(&v) {
                    break read(d, t);
                }
            }
            // log にあってまだ読んでいない並び: 読む
            if self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).contains_key(&v) {
                let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
                if self.load_lazy(v) {
                    continue;
                }
            }
            // 最初に見た値: 作る (書き手も係も止めない)。 作った後に形の切り替えで捨てられたら作り直す。 2 回続けて捨てられたら
            // 繋ぐ lock の下で作る (lock の外で作り終わらないことがある: レビュー 2 回目 C3)
            tries += 1;
            self.observe_e_with(&[v], tries > 2);
        };
        // 読む間に古い区間を捨てて始まりが t を越えた (並びを畳んだ): 答えない
        self.check_horizon(t)?;
        Ok(out)
    }

    /// 読んだ後に、 時点 `t` がまだ始まり以後か確かめる。 古い区間を捨てる側は始まりを上げてから境と土台を入れ替えるので、 読みが
    /// 新しい境を見たなら、 ここで新しい始まりが見える。
    #[inline]
    fn check_horizon(&self, t: u64) -> Result<(), TooOld> {
        let h = self.horizon();
        if t < h { Err(TooOld { starts_at: h }) } else { Ok(()) }
    }

    /// 鎖を lock なしで読む `f` を、 場所の鎖の繋ぎ直し ([`Self::relink_slot`]) と重ならなかった回の答えにする (重なったら読み直す)。
    fn stable<T>(&self, f: impl Fn() -> T) -> T {
        // readonly は書き手の process の書き換えの数 (entry の file の header) を見る
        let seq = if self.readonly { self.shared_relink_seq() } else { &self.relink_seq };
        let mut spins = 0u32;
        let mut since: Option<std::time::Instant> = None;
        loop {
            let s0 = seq.load(Ordering::Acquire);
            let odd_too_long = s0 & 1 == 1 && since.is_some_and(|t| t.elapsed() > RELINK_WAIT);
            if s0 & 1 == 0 || odd_too_long {
                let r = f();
                std::sync::atomic::fence(Ordering::Acquire);
                if seq.load(Ordering::Relaxed) == s0 {
                    return r;
                }
            }
            spins += 1;
            if spins > 16 {
                since.get_or_insert_with(std::time::Instant::now);
                std::thread::yield_now();
            }
        }
    }

    /// 値 `vs` (まだ並びの無い物) の差分の並びを 1 回の走査で作る。 作った数を返す。 書き手も係も止めない: 繋いだ所 n0 までを lock の
    /// 外でなめ、 係を止めて (apply_lock) [n0, 繋いだ所) をなめてから入れる (入れた後に繋いだ entry は係が足す)。 なめる間に並びを
    /// 捨てた (糸を書き換えた / 形を変えた) なら入れない (呼び手が作り直す)。
    pub fn observe_e(&self, vs: &[u64]) -> usize {
        self.observe_e_with(vs, false)
    }

    /// 値 `vs` の索引を作る。 `locked` なら繋ぐ lock の下で全部を作る (lock の外で作ると、 その間に並びを捨てられ続けて作り終わら
    /// ないことがある: レビュー 2 回目 C3)。
    fn observe_e_with(&self, vs: &[u64], locked: bool) -> usize {
        {
            let lazy: Vec<u64> = {
                let l = self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner());
                vs.iter().copied().filter(|v| l.contains_key(v)).collect()
            };
            if !lazy.is_empty() {
                let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
                for v in lazy {
                    self.load_lazy(v);
                }
            }
        }
        let want: Vec<u64> = {
            let decks = self.edecks.read().unwrap_or_else(|p| p.into_inner());
            let mut w: Vec<u64> = vs.iter().copied().filter(|v| !decks.contains_key(v)).collect();
            w.sort_unstable();
            w.dedup();
            w
        };
        if want.is_empty() {
            return 0;
        }
        let held = locked.then(|| self.apply_lock.lock().unwrap_or_else(|p| p.into_inner()));
        // 並びを捨てた数を見てから 「見た」 を立てる (捨てる側は 「見た」 を倒してから数を上げる: 数が同じなら 「見た」 は立ったまま)。
        // 古い区間を捨てる側も境を入れ替える時に数を上げる (走査の途中で境が動くと、 境より前の 「出た」 を飛ばす: レビュー 2 回目 C2)
        let g0 = self.deck_gen.load(Ordering::SeqCst);
        self.e_observed.store(true, Ordering::SeqCst);
        // 捨てた区間の後は、 土台がその値の identity を最初の束に (土台は走査より先に 1 回だけ掴む: 数が変わらなければ同じ土台)
        let mut init: Vec<Vec<u32>> = vec![Vec::new(); want.len()];
        if let Some(t) = self.trim_state() {
            for b in &t.base {
                if let Ok(i) = want.binary_search(&b.value) {
                    init[i].push(b.eid);
                }
            }
        }
        let n0 = self.linked_upto.load(Ordering::Acquire);
        let mut raw = vec![Vec::new(); want.len()];
        self.scan_decks(&want, 0, n0, &mut raw);
        // 並べて控えを作るのも lock の外 (値 10 種 × 束 10 万だと秒の桁: 係を止めない)
        let kmin = self.e_kmin.load(Ordering::Relaxed);
        let mut built: Vec<EDeck> = raw
            .into_iter()
            .zip(init)
            .map(|(mut r, init)| {
                r.sort_unstable_by_key(|x| x.key_in(Some(self)));
                EDeck::from_sorted_with(init, r, kmin)
            })
            .collect();
        #[cfg(test)]
        if !locked && self.test_link_mid.load(Ordering::Relaxed) {
            self.catch_up();
        }
        #[cfg(test)]
        if !locked && let Some(f) = self.test_observe_mid.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
            f(self);
        }
        // 係を止めて [n0, 繋いだ所) を足してから入れる (入れた後に繋いだ entry は係が足す)
        let _one = held.unwrap_or_else(|| self.apply_lock.lock().unwrap_or_else(|p| p.into_inner()));
        if self.deck_gen.load(Ordering::SeqCst) != g0 {
            return 0; // なめる間に並びを捨てた: 作った物は古い糸から作った / 「見た」 が倒れている
        }
        let n1 = self.linked_upto.load(Ordering::Acquire);
        let mut tail = vec![Vec::new(); want.len()];
        self.scan_decks(&want, n0, n1, &mut tail);
        let mut decks = self.edecks.write().unwrap_or_else(|p| p.into_inner());
        let mut made = 0;
        for ((v, mut d), mut t) in want.into_iter().zip(built.drain(..)).zip(tail) {
            if decks.contains_key(&v) {
                continue;
            }
            t.sort_unstable_by_key(|x| x.key_in(Some(self)));
            for x in t {
                d.push_in(x, kmin, Some(self));
            }
            self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()).push(DeckOp::Observe(v, d.clone()));
            decks.insert(v, d);
            made += 1;
        }
        made
    }

    /// Leaf の列の履歴が指す鍵のうち、 `have` (在る本文の鍵) に居ない物 (昇順)。 最初の 1 回だけ entry と土台をなめて比べ、 後は覚えた
    /// 答え (なめた後にこの process が足す entry の本文は、 entry より先に置いてある)。 `have` は entry をなめた後に呼ぶ: 先に一覧を
    /// 取ると、 隣の書き手の process がその後に足した本文を 「無い」 と読む。
    pub fn lost_payloads(&self, have: impl FnOnce() -> io::Result<Vec<u64>>) -> io::Result<&[u64]> {
        if let Some(l) = self.lost_payloads.get() {
            return Ok(l);
        }
        self.drain();
        let mut keys: Vec<u64> = self.trim_state().map_or_else(Vec::new, |t| t.base.iter().map(|b| b.value).collect());
        for idx in self.boundary()..self.linked_upto.load(Ordering::Acquire) {
            if let Some(e) = self.valid(idx)
                && e.flags & flag::VOID == 0
            {
                keys.push(e.value);
            }
        }
        keys.sort_unstable();
        keys.dedup();
        let mut have = have()?;
        have.sort_unstable();
        keys.retain(|k| *k != ABSENT && have.binary_search(k).is_err());
        Ok(self.lost_payloads.get_or_init(|| keys.into()))
    }

    /// 読む前に末尾を繋ぐ (末尾が無ければ atomic 2 回)。
    pub fn drain(&self) {
        // 末尾を繋ぐ (係を手伝う)
        self.catch_up();
    }

    /// identity `eid` (場所 `slot`) の時点 `t` の値。 `t` が始まりより前なら [`TooOld`]。
    pub fn value_at(&self, slot: u32, eid: u32, t: u64) -> Result<At, TooOld> {
        self.drain();
        self.value_linked(slot, eid, t)
    }

    /// 呼び手が末尾まで繋いだか、控えた位置まで繋がっていることを確認した時だけ。
    pub(crate) fn value_linked(&self, slot: u32, eid: u32, t: u64) -> Result<At, TooOld> {
        self.check_horizon(t)?;
        #[cfg(test)]
        if let Some(f) = self.test_read_mid.lock().unwrap_or_else(|p| p.into_inner()).take() {
            f(self);
        }
        let at = self.stable(|| self.value_at_now(slot, eid, t));
        self.check_horizon(t)?;
        Ok(at)
    }

    /// [`Self::value_at`] の本体 (繋がず、 1 回読む)。
    fn value_at_now(&self, slot: u32, eid: u32, t: u64) -> At {
        // 鎖を捨てた区間までたどった (残した entry がどれも t より後 / 残した entry が無い) 時の答えは土台 (捨てた中の最新 = 始まり以前)
        let base = |next: Option<Entry>| match self.base_of(eid) {
            Some(b) if b.time <= t => {
                At { value: (b.value != ABSENT).then_some(b.value), seq: Some(b.fd & DEPTH_MASK), uncertain: next.is_some_and(|n| n.flags & flag::OBSERVED != 0) }
            }
            _ => At { value: None, seq: None, uncertain: next.is_some_and(|n| n.flags & flag::OBSERVED != 0) },
        };
        let Some(latest) = self.latest_of(slot, eid) else {
            return base(None);
        };
        // 飛んだ後は必ず prev で 1 歩以上戻ってから止まるので、 floor の返す 「次」 は答えた entry の 1 つ後
        let (fl, next) = self.floor(latest, t);
        let uncertain = next.is_some_and(|n| n.flags & flag::OBSERVED != 0);
        match fl {
            Some((_, e)) => At { value: (e.value != ABSENT).then_some(e.value), seq: Some(e.depth), uncertain },
            None => base(next),
        }
    }

    /// identity `eid` の `n` 回目の entry (最初 = 0)。
    pub fn at_seq(&self, slot: u32, eid: u32, n: u64) -> Option<Change> {
        self.drain();
        self.stable(|| {
            // 土台 (捨てた区間の中の最新): その回の変更として答える。 それより前の回は捨てた
            let from_base = || self.base_of(eid).filter(|b| b.fd & DEPTH_MASK == n).map(|b| b.change());
            let Some((_, mut e)) = self.latest_of(slot, eid) else {
                return from_base();
            };
            if n > e.depth {
                return None;
            }
            while e.depth > n {
                let next = match self.at(e.jump) {
                    Some((_, je)) if e.jump != e.prev && je.depth >= n && je.depth < e.depth => e.jump,
                    _ => e.prev,
                };
                match self.at(next) {
                    Some((_, ne)) if ne.depth < e.depth => e = ne,
                    _ => return from_base(),
                }
            }
            Some(change(&e))
        })
    }

    /// identity `eid` の変更の一覧 (古い順)。 鎖が捨てた区間に届いたら土台がその前の変更 (土台の回が鎖の最後の回のちょうど 1 つ前の時
    /// だけ: 読む間に古い区間を捨てて境が進むと、 たどった entry が新しい土台に入っていることがある)。
    pub fn history(&self, slot: u32, eid: u32) -> Vec<Change> {
        self.drain();
        self.stable(|| {
            let mut out = Vec::new();
            let mut cur = self.latest_of(slot, eid);
            let mut low: Option<u64> = None;
            while let Some((_, e)) = cur {
                out.push(change(&e));
                low = Some(e.depth);
                if e.depth == 0 {
                    break;
                }
                cur = self.at(e.prev).filter(|(_, p)| p.eid == eid && p.depth + 1 == e.depth);
            }
            if let Some(b) = self.base_of(eid) {
                let bd = b.fd & DEPTH_MASK;
                if low.is_none_or(|d| d == bd + 1) {
                    out.push(b.change());
                }
            }
            out.reverse();
            out
        })
    }

    /// [`Self::scan_deck`] の値をいくつも (`vs` は昇順)。 値 `vs[i]` の差分を `out[i]` に。
    fn scan_decks(&self, vs: &[u64], lo: u64, hi: u64, out: &mut [Vec<Diff>]) {
        let pick = |x: u64| if vs.len() == 1 { (vs[0] == x).then_some(0) } else { vs.binary_search(&x).ok() };
        // `hi` は繋いだ所以下: その手前は書き終わった entry か書けなかった穴だけ
        let hz = if self.trimmed() { self.horizon() } else { 0 };
        for idx in lo.max(self.boundary())..hi {
            #[cfg(test)]
            if idx > lo.max(self.boundary())
                && let Some(f) = self.test_scan_mid.lock().unwrap_or_else(|p| p.into_inner()).take()
            {
                f(self);
            }
            let Some(e) = self.valid(idx) else { continue };
            if e.flags & (flag::VOID | flag::LAZY) != 0 {
                continue;
            }
            // 残した区間の始まり以前の entry で、 土台 (捨てた区間の最新) より前の物は土台に畳まれている: 差分にしない (前は土台を前の
            // 値として 「入った」 だけが残った: レビュー 2 回目 C2 の同類)
            if e.time <= hz && self.base_of(e.eid).is_some_and(|b| b.time >= e.time) {
                continue;
            }
            // 前の entry を捨てた区間に置いた entry の前の値は土台
            let old = if e.depth == 0 {
                ABSENT
            } else {
                match self.at(e.prev) {
                    Some((_, p)) => p.value,
                    None => self.base_of(e.eid).map_or(ABSENT, |b| b.value),
                }
            };
            if old == e.value {
                continue;
            }
            if let Some(i) = pick(old) {
                out[i].push(Diff { time: e.time, idx_in: idx << 1, eid: e.eid, peer: e.order as u32 });
            }
            if let Some(i) = pick(e.value) {
                out[i].push(Diff { time: e.time, idx_in: (idx << 1) | 1, eid: e.eid, peer: e.order as u32 });
            }
        }
    }


    // ─── 「ここまで作った」 印 (鎖と値の行集合を file に置き、 開く時は印より後だけを足す) ───

    /// 開く時: heads の土台 (きれいに閉じた時の file、 印 S) を貼り、 差分の log を S から順に当てて最後の印 M を返す。 各差分は当てる前に
    /// entry と突き合わせる (heads の写しと entry が違えば、 そこで止める)。 土台も log も無ければ None。
    fn restore_heads(&self, limit: u64) -> Option<u64> {
        let base = self.heads.load(&head_path(&self.dir, self.hid), limit);
        let log = std::fs::read(hlog_path(&self.dir, self.hid)).ok();
        let log = log.filter(|b| b.len() >= HLOG_HEADER && &b[0..4] == HLOG_MAGIC && u32::from_le_bytes(b[4..8].try_into().unwrap()) == u32::from(self.hid));
        let log_base = log.as_ref().map(|b| u64::from_le_bytes(b[8..16].try_into().unwrap()));
        // 土台: file の印。 file が無ければ空の heads (印 0) を土台にできるのは log の土台が 0 の時だけ
        let mut m: u64 = match (base, log_base) {
            (Some(s), _) => s,
            (None, Some(0)) => 0,
            (None, _) => return None,
        };
        let Some(b) = log else { return Some(m) };
        if log_base != Some(m) {
            // log は別の土台の物 (土台を置き直した後に log を置き直す前に落ちた): 土台だけ
            return Some(m);
        }
        // 場所の鎖をその場で繋ぎ直した位置 (その後の印の差分が無ければ、 印より前の entry の糸も信じない)
        let mut relinked: Option<u64> = None;
        for (kind, pay, _) in read_records(&b, HLOG_HEADER) {
            if kind == HLOG_RELINK && pay.len() == 8 {
                let at = u64::from_le_bytes(pay.try_into().unwrap());
                relinked = Some(relinked.map_or(at, |r| r.max(at)));
                continue;
            }
            if kind != HLOG_DELTA || pay.len() < 16 {
                break;
            }
            let from = u64::from_le_bytes(pay[0..8].try_into().unwrap());
            let to = u64::from_le_bytes(pay[8..16].try_into().unwrap());
            if from != m || to < m || to > limit || (pay.len() - 16) % HLOG_REC != 0 {
                break;
            }
            // (場所, 糸)。 heads の写しは糸の指す entry から作る。 突き合わせ: 糸の指す entry が在って繋いである (印より前の entry は
            // 書き出してから差分を置いた)。 無い / 繋いでいない (印だけ届いた) なら、 そこで止める
            let mut recs: Vec<(u32, u64, Option<Entry>)> = Vec::with_capacity((pay.len() - 16) / HLOG_REC);
            let mut ok = true;
            for c in pay[16..].chunks_exact(HLOG_REC) {
                let slot = u32::from_le_bytes(c[0..4].try_into().unwrap());
                let link = u64::from_le_bytes(c[4..12].try_into().unwrap());
                if link == NONE {
                    recs.push((slot, NONE, None));
                    continue;
                }
                match self.valid(link - 1) {
                    Some(e) if e.flags & (flag::LAZY | flag::VOID) == 0 && link - 1 < to => recs.push((slot, link, Some(e))),
                    _ => {
                        ok = false;
                        break;
                    }
                }
            }
            if !ok {
                break;
            }
            for (slot, link, e) in recs {
                if link == NONE && self.heads.slot_ptr(slot).is_none() {
                    continue; // もう空
                }
                let Ok(p) = self.heads.slot_ptr_mut(slot) else { return None };
                unsafe {
                    if let Some(e) = e {
                        Self::put_head_copy(p, &e);
                    }
                    AtomicU64::from_ptr(p as *mut u64).store(link, Ordering::Release);
                }
                self.heads.hi.fetch_max(u64::from(slot) + 1, Ordering::AcqRel);
            }
            m = to;
            if relinked.is_some_and(|r| to > r) {
                relinked = None; // 繋ぎ直した後に取った印 (繋ぎ直した entry はその前に書き出した)
            }
            if std::env::var_os("ENCHU_HIST_DEBUG").is_some() {
                eprintln!("[hist debug] delta {from} -> {to}");
            }
        }
        if std::env::var_os("ENCHU_HIST_DEBUG").is_some() {
            eprintln!("[hist debug] restore: base {base:?} log base {log_base:?} -> mark {m} (limit {limit}), relinked after the mark {relinked:?}");
        }
        if relinked.is_some() {
            return None;
        }
        Some(m)
    }

    /// heads の差分の log を土台 `base` で置き直す (空にする)。
    fn reset_hlog(&self, base: u64) -> io::Result<()> {
        if self.readonly {
            return Ok(());
        }
        let mut h = vec![0u8; HLOG_HEADER];
        h[0..4].copy_from_slice(HLOG_MAGIC);
        h[4..8].copy_from_slice(&u32::from(self.hid).to_le_bytes());
        h[8..16].copy_from_slice(&base.to_le_bytes());
        write_atomic_parts(&hlog_path(&self.dir, self.hid), &[&h])
    }

    /// 開く時: 値の行集合の log の件の頭だけを最後の印までなめて、 値ごとの件の場所を覚える (中身は最初に問われた時に読む:
    /// [`Self::load_lazy`])。 確かめは最後から 2 つ目の印から後の件だけ: 印の次に何かを書くのは、 その印までの fsync が返った後だけ
    /// (書き出しは 1 回ごとに、 開いた時は下の `seal_decks` の前に)。 きれいに閉じた log は印が 2 つ続いて終わるので、 並びの中身を
    /// 読まない (#1132)。 2 つ目の印は fsync していないことがあるので、 印そのものも確かめる。 印より後の切れた / 壊れた書き足しは捨てる。
    fn load_decks(&self) {
        let path = deck_path(&self.dir, self.hid);
        let Ok(f) = std::fs::File::open(&path) else { return };
        let flen = f.metadata().map(|m| m.len()).unwrap_or(0);
        let mut h = [0u8; 8];
        if flen < DECK_HEADER as u64 || read_at(&f, &mut h, 0).is_err() || &h[0..4] != DECK_MAGIC || u32::from_le_bytes(h[4..8].try_into().unwrap()) != u32::from(self.hid) {
            return;
        }
        // 件の頭: (kind, offset, 長さ, 中身の頭の 8 B = 値 / 印)
        let mut recs: Vec<(u32, u64, u32, u64)> = Vec::new();
        let mut heads = RecordHeads::new(&f, flen);
        let mut off = DECK_HEADER as u64;
        while off + 16 <= flen {
            let Ok(h) = heads.at(off) else { break };
            let kind = u32::from_le_bytes(h[0..4].try_into().unwrap());
            let n = u32::from_le_bytes(h[4..8].try_into().unwrap());
            let end = off + 8 + u64::from(n) + 8;
            // 知らない種類 (届いていない page の 0): ここまで。 後ろに印が見えても、 間の差分が欠けている
            if end > flen || !(DECK_OBSERVE..=DECK_UNDIFFS).contains(&kind) {
                break;
            }
            recs.push((kind, off, n, u64::from_le_bytes(h[8..16].try_into().unwrap())));
            off = end;
        }
        let is_mark = |r: &(u32, u64, u32, u64)| r.0 == DECK_MARK && r.2 == 8;
        let vstart = recs.iter().enumerate().rev().filter(|(_, r)| is_mark(r)).nth(1).map_or(0, |(i, _)| i);
        for i in vstart..recs.len() {
            let (_, o, n, _) = recs[i];
            let mut buf = vec![0u8; 8 + n as usize + 8];
            let good = read_at(&f, &mut buf, o).is_ok() && sum64(&buf[..8 + n as usize]) == u64::from_le_bytes(buf[8 + n as usize..].try_into().unwrap());
            if !good {
                recs.truncate(i);
                break;
            }
        }
        let Some(last) = recs.iter().rposition(is_mark) else { return };
        recs.truncate(last + 1);
        let mut index: HashMap<u64, Vec<(u64, u32)>> = HashMap::new();
        for &(kind, o, n, v) in &recs {
            match kind {
                DECK_OBSERVE => {
                    index.insert(v, vec![(o, n)]);
                }
                DECK_DIFFS | DECK_UNDIFFS => {
                    if let Some(x) = index.get_mut(&v) {
                        x.push((o, n));
                    }
                }
                DECK_RESET => index.clear(),
                _ => {}
            }
        }
        let (_, lo, ln, mark) = recs[last];
        let end = lo + 8 + u64::from(ln) + 8;
        // 印が 2 つ続いて終わる: 後の印の前は fsync が返っている
        let sealed = last > 0 && is_mark(&recs[last - 1]);
        *self.deck_mark.lock().unwrap_or_else(|p| p.into_inner()) = Some(mark);
        if !self.readonly && (end < flen || !sealed) {
            // 最後の印より後 (書き足しの途中で落ちた) を切る。 閉じの印の無い log は、 前の書き手が fsync の前に落ちた物かもしれない
            // (今読めた中身は page cache だけに在る): ここで fsync してから閉じの印を足す
            let cut = std::fs::OpenOptions::new().write(true).open(&path).and_then(|w| {
                if end < flen {
                    w.set_len(end)?;
                }
                w.sync_all()?;
                #[cfg(all(feature = "crashsim", unix))]
                enchudb_oplog::crashsim::file_synced(&path);
                Ok(())
            });
            if cut.is_ok() {
                self.deck_tail.store(if sealed { DECK_TAIL_SEALED } else { DECK_TAIL_OPEN }, Ordering::Release);
                self.seal_decks();
            } else {
                self.deck_tail.store(DECK_TAIL_UNSURE, Ordering::Release);
            }
        } else {
            self.deck_tail.store(DECK_TAIL_SEALED, Ordering::Release);
        }
        if !index.is_empty() {
            self.e_observed.store(true, Ordering::SeqCst);
        }
        *self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()) = index;
    }

    /// 値の行集合の log の末尾に、 今の印と同じ位置の印をもう 1 つ足す (閉じの印)。 前の印までの fsync が返った後だけ呼ぶ: この印が disk に
    /// あれば、 その前は全部届いている (開く時は、 その前の中身を読まない)。 この印は fsync しない: 届かなければ、 次に開く時に最後の
    /// 書き出しの中身を確かめるだけ。 書けなくても同じなので、 失敗は返さない。 呼び手は log に書き足す他の者が居ない所 (開く時 / 書き出しの
    /// lock の下)。
    fn seal_decks(&self) {
        if self.readonly || self.deck_tail.load(Ordering::Acquire) != DECK_TAIL_OPEN {
            return;
        }
        let Some(l) = *self.deck_mark.lock().unwrap_or_else(|p| p.into_inner()) else { return };
        use std::io::Write;
        let mut b = Vec::with_capacity(24);
        put_record(&mut b, DECK_MARK, &l.to_le_bytes());
        let wrote = std::fs::OpenOptions::new().append(true).open(deck_path(&self.dir, self.hid)).and_then(|mut f| {
            let len = f.metadata()?.len();
            // 途中まで書けた印を残さない (後の書き足しがその後ろに続くと、 次に開く時に読めない)
            f.write_all(&b).inspect_err(|_| drop(f.set_len(len)))
        });
        self.deck_tail.store(if wrote.is_ok() { DECK_TAIL_SEALED } else { DECK_TAIL_UNSURE }, Ordering::Release);
        deck_step("sealed");
    }

    /// 値の行集合の log に件と印 `l` を書き足して fsync する (呼び手が書き出しの lock を持つ)。
    fn append_decks(&self, ops: &[DeckOp], l: u64) -> io::Result<()> {
        use std::io::Write;
        let mut b = Vec::new();
        encode_deck_ops(ops, &mut b);
        put_record(&mut b, DECK_MARK, &l.to_le_bytes());
        // 前に失敗した log は、 この書き足しが通っても 「どこまで届いたか分からない」 のまま
        let before = self.deck_tail.swap(DECK_TAIL_UNSURE, Ordering::AcqRel);
        let path = deck_path(&self.dir, self.hid);
        let mut f = std::fs::OpenOptions::new().append(true).open(&path)?;
        f.write_all(&b)?;
        deck_step("appended");
        f.sync_data()?;
        #[cfg(all(feature = "crashsim", unix))]
        enchudb_oplog::crashsim::file_synced(&path);
        deck_step("synced");
        if before != DECK_TAIL_UNSURE {
            self.deck_tail.store(DECK_TAIL_OPEN, Ordering::Release);
        }
        *self.deck_mark.lock().unwrap_or_else(|p| p.into_inner()) = Some(l);
        Ok(())
    }

    /// まだ log から読んでいない値 `v` の並びを読む (呼び手が繋ぐ lock を持つ)。 読んだら true。
    fn load_lazy(&self, v: u64) -> bool {
        let Some(recs) = self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).remove(&v) else { return false };
        let tail = self.deck_lazy_tail.lock().unwrap_or_else(|p| p.into_inner()).remove(&v).unwrap_or_default();
        let kmin = self.e_kmin.load(Ordering::Relaxed);
        let Ok(f) = std::fs::File::open(deck_path(&self.dir, self.hid)) else { return false };
        let mut deck: Option<EDeck> = None;
        for (o, n) in recs {
            let mut buf = vec![0u8; 8 + n as usize + 8];
            if read_at(&f, &mut buf, o).is_err() || sum64(&buf[..8 + n as usize]) != u64::from_le_bytes(buf[8 + n as usize..].try_into().unwrap()) {
                return false; // 壊れた: 並びは作り直す (最初に見た時のように)
            }
            let kind = u32::from_le_bytes(buf[0..4].try_into().unwrap());
            let pay = &buf[8..8 + n as usize];
            match kind {
                DECK_OBSERVE => {
                    deck = read_observe(pay).map(|(_, mut d)| {
                        self.fill_peers(&mut d.diffs);
                        d
                    })
                }
                DECK_DIFFS | DECK_UNDIFFS => {
                    let cnt = u32::from_le_bytes(pay[8..12].try_into().unwrap()) as usize;
                    if let Some(d) = deck.as_mut() {
                        for i in 0..cnt {
                            let o = 12 + i * DIFF_REC;
                            if o + DIFF_REC > pay.len() {
                                return false;
                            }
                            let mut x = [Diff {
                                time: u64::from_le_bytes(pay[o..o + 8].try_into().unwrap()),
                                idx_in: u64::from_le_bytes(pay[o + 8..o + 16].try_into().unwrap()),
                                eid: u32::from_le_bytes(pay[o + 16..o + 20].try_into().unwrap()),
                                peer: 0,
                            }];
                            self.fill_peers(&mut x);
                            if kind == DECK_DIFFS {
                                d.push_in(x[0], kmin, Some(self));
                            } else {
                                d.remove_in(x[0], Some(self));
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        let Some(mut d) = deck else { return false };
        for x in tail {
            d.push_in(x, kmin, Some(self));
        }
        self.edecks.write().unwrap_or_else(|p| p.into_inner()).insert(v, d);
        true
    }

    /// log から読んだ差分に書き手の peer を entry から戻す (sync する DB の列だけ。 log は peer を持たない)。
    fn fill_peers(&self, ds: &mut [Diff]) {
        if !self.is_sync() {
            return;
        }
        for x in ds {
            x.peer = self.valid(x.idx_in >> 1).map_or(0, |e| e.order as u32);
        }
    }

    /// まだ log から読んでいない並びを全部読む (呼び手が繋ぐ lock を持つ: 古い区間を捨てる前 / 書き直す前)。
    fn load_all_lazy(&self) {
        let vs: Vec<u64> = self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).keys().copied().collect();
        for v in vs {
            self.load_lazy(v);
        }
    }

    /// 並びの数 (読んだ物 + log にあってまだ読んでいない物)。
    #[doc(hidden)]
    pub fn deck_count(&self) -> usize {
        self.edecks.read().unwrap_or_else(|p| p.into_inner()).len() + self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    /// 値の行集合の log を今の並び (と印 `l`) で書き直す (呼び手が繋ぐ lock を持つ / 書き手の居ない所)。 書き足し待ちは捨てる (今の並びに入っている)。
    fn rewrite_decks(&self, l: u64) -> io::Result<u64> {
        if self.readonly {
            return Ok(0);
        }
        self.load_all_lazy();
        let mut b = vec![0u8; DECK_HEADER];
        b[0..4].copy_from_slice(DECK_MAGIC);
        b[4..8].copy_from_slice(&u32::from(self.hid).to_le_bytes());
        {
            let decks = self.edecks.read().unwrap_or_else(|p| p.into_inner());
            let mut vs: Vec<&u64> = decks.keys().collect();
            vs.sort_unstable();
            for v in vs {
                let d = &decks[v];
                put_record(&mut b, DECK_OBSERVE, &observe_payload(*v, d));
            }
        }
        // 印と閉じの印: 付け替えの前に全体を fsync するので、 始めから 2 つ書いてよい (次に開く時に中身を読まない)
        put_record(&mut b, DECK_MARK, &l.to_le_bytes());
        put_record(&mut b, DECK_MARK, &l.to_le_bytes());
        let tmp = deck_tmp_path(&self.dir, self.hid);
        {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&b)?;
            f.sync_all()?;
            #[cfg(all(feature = "crashsim", unix))]
            enchudb_oplog::crashsim::file_synced(&tmp);
        }
        deck_step("rewritten");
        rename_released(&tmp, &deck_path(&self.dir, self.hid))?;
        deck_step("replaced");
        if let Ok(d) = std::fs::File::open(self.dir.join("hist")) {
            let _ = d.sync_all();
        }
        self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()).clear();
        *self.deck_mark.lock().unwrap_or_else(|p| p.into_inner()) = Some(l);
        self.deck_tail.store(DECK_TAIL_SEALED, Ordering::Release);
        Ok(b.len() as u64)
    }

    /// 開く時、係と WAL の再生が始まる前。0.42 以前の書き手が寄せた変更を調べる。
    /// 比較だけ変えると、古い heads・値の差分と鎖が食い違い、前の版でも逆引きが壊れる。
    /// 順序欄を直す時だけ、鎖と両方の索引を一緒に作り直す。途中で落ちたら次の書き手が
    /// 全部をやり直す。既に捨てた区間、元から時刻の重なっていた実際の変更は復元できない。
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn restore_sync_order(&self, slot_of: impl Fn(u32) -> u32) -> io::Result<()> {
        let checked = self.meta_u64(H_ORDER_THROUGH);
        let end = self.mapped_end();
        let from = if checked > self.len() { self.boundary() } else { checked.max(self.boundary()) };
        // 開く時の突き合わせの entry (`note_settled`) も順を持つが、 元の書き手の欄が入っている (寄せた変更は 0 のまま)
        let moved = |i: u64, e: Entry| {
            e.flags & (flag::OBSERVED | flag::VOID) == flag::OBSERVED && e.order != 0
                // SAFETY: valid が確かめた 64 B の中
                && unsafe { std::ptr::read(self.ptr(i).add(E_AUTHOR) as *const u32) } == 0
        };
        let mut first = None;
        let mut legacy = std::collections::HashSet::new();
        let exact = |e: Entry| {
            at_last_tick(e.time) && e.flags & (flag::BASE | flag::VOID | flag::OBSERVED) == 0 && e.order != 0
        };
        for i in from..end {
            let Some(e) = self.valid(i) else { continue };
            if first.is_none() && moved(i, e) {
                first = Some(i);
            }
            if exact(e) && e.order >> 32 == 0 {
                legacy.insert((e.eid, e.time));
            }
        }
        if !legacy.is_empty() {
            // 古い 1 件だけなら答えられる。既に確認した新しい形式の範囲も含めて
            // 同じ identity の同じ tick にもう 1 件ある時だけ、順を推測せずに止める。
            let mut seen = std::collections::HashSet::new();
            for i in self.boundary()..end {
                if let Some(e) = self.valid(i).filter(|e| exact(*e))
                    && legacy.contains(&(e.eid, e.time)) && !seen.insert((e.eid, e.time))
                {
                    self.mark_ambiguous();
                    break;
                }
            }
            let _ = self.legacy_ticks.set(Box::new(legacy));
        }
        if first.is_none() && checked != u64::MAX {
            return Ok(());
        }
        if self.readonly {
            // 古い並びの確定値を正しいものとして渡さない。書き手で開き直してから読める。
            eprintln!("warning: history of himo {}: open once with a 0.43 or later writer to rebuild the order of delayed changes", self.hid);
            self.heads_stale.store(true, Ordering::Release);
            return Ok(());
        }
        self.put_meta_u64(H_ORDER_THROUGH, u64::MAX);
        enchudb_oplog::io_point("history.order.mark")?;
        self.meta.flush(0, HEADER)?;
        enchudb_oplog::io_point("history.order.entries")?;
        for idx in first.unwrap_or(end)..end {
            if let Some(e) = self.valid(idx).filter(|e| moved(idx, *e)) {
                // まだ列を公開していない。元の書き手も同じ entry の中に残す。
                // SAFETY: valid が確かめた 64 B の中。列を開いている書き手だけがここで書く。
                let ptr = self.ptr(idx);
                unsafe {
                    std::ptr::write(ptr.add(E_AUTHOR) as *mut u32, e.order as u32);
                    std::ptr::write(ptr.add(E_PEER) as *mut u32, 0);
                }
                self.mark_entry_dirty(idx);
            }
        }
        enchudb_oplog::io_point("history.order.relink")?;
        self.relink(slot_of)?;
        enchudb_oplog::io_point("history.order.rebase")?;
        self.rebase()?;
        enchudb_oplog::io_point("history.order.dir")?;
        crate::db_files::sync_dir(&self.dir.join("hist"))?;
        self.restored_mark.store(self.len(), Ordering::Release);
        self.write_header(self.len());
        enchudb_oplog::io_point("history.order.finish")?;
        self.order_checked(self.len());
        self.meta.flush(0, HEADER)
    }

    /// 開いた後 (書き手、 WAL の再生の前): 戻せた印 M より後の entry を糸なしに戻し (次に繋ぐ)、 値の行集合の印が M より前なら間の差分を
    /// 足す。 戻せなかった時は全部を繋ぎ直し、 土台を置き直す。 (繋ぎ直した数, 全部を繋ぎ直したか)。
    pub fn finish_open(&self, slot_of: impl Fn(u32) -> u32) -> io::Result<(u64, bool)> {
        if self.readonly {
            return Ok((0, false));
        }
        let rm = self.restored_mark.load(Ordering::Acquire);
        // 戻した印が境より前 (古い区間を捨てる途中で落ちた: 土台を付け替えた後・置き直す前) なら、 [印, 境) の差分を当て直せない
        // (境より前は読めない) ので、 印の heads は捨てた区間を指したまま古い: 全部を繋ぎ直す (レビュー C1)
        if rm != u64::MAX && rm >= self.boundary() {
            match self.finish_open_after(rm, &slot_of) {
                Ok(x) => return Ok(x),
                // 印より後を繋げなかった (途中まで繋いだ): 全部を繋ぎ直す
                Err(e) => eprintln!("warning: history of himo {}: relink after the mark failed ({e}); relinking all", self.hid),
            }
        }
        let full = self.relink(&slot_of).and_then(|_| self.rebase());
        if let Err(e) = full {
            // heads は entry と合わない: 読みは答えず、 次に開く時に全部を繋ぎ直す
            self.link_failed(&e);
            return Err(e);
        }
        Ok((self.len(), true))
    }

    /// [`Self::finish_open`] の、 戻せた印 `m` より後を繋ぐ道。
    fn finish_open_after(&self, m: u64, slot_of: &impl Fn(u32) -> u32) -> io::Result<(u64, bool)> {
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        let from = m.max(self.boundary());
        // 1. 印より後の entry を場所ごとに集める (書き出していない page が抜けた穴は飛ばす。 繋いでいた物は slot_of で場所を出す)
        let end = self.mapped_end();
        let mut top = from;
        let mut by_slot: HashMap<u32, Vec<u64>> = HashMap::new();
        for idx in from..end {
            let Some(e) = self.valid(idx) else { continue };
            top = idx + 1;
            if e.flags & flag::VOID != 0 {
                continue;
            }
            // 糸なしの entry も場所は eid から出す: 繋ぐ係は jump を場所から糸へ書き換えて flags を最後に書くので、 電源断で欄だけ
            // 届いて flags が糸なしのままの像では jump は糸 (レビュー C6)
            let slot = slot_of(e.eid);
            by_slot.entry(slot).or_default().push(idx);
        }
        self.len.fetch_max(top, Ordering::AcqRel);
        // 2. 触られた場所ごとに、 印の heads からたどれる鎖 + 印より後の entry を時刻の順に繋ぎ直す (全部を繋ぎ直す時と同じ形を場所
        //    ごとに: 時刻の戻る entry・重複・値の変わらない entry もそこで決まる)
        let mut slots: Vec<u32> = by_slot.keys().copied().collect();
        slots.sort_unstable();
        let mut clock = self.horizon();
        // 速い道: 場所の新しい entry がどれも印の heads の最新より後の時刻 (普通の書き込み) なら、 鎖の頭に順に繋ぐ (書き手の後の係と
        // 同じ)。 時刻の戻る entry のある場所だけ、 鎖ごと繋ぎ直す
        let mut slow: Vec<u32> = Vec::new();
        let mut fast: Vec<u64> = Vec::new();
        for &slot in &slots {
            let head_key = self.head_copy(slot).map_or((0, 0), |(_, e)| (e.time, e.order));
            let ok = by_slot[&slot].iter().all(|&i| self.valid(i).is_some_and(|e| (e.time, e.order) > head_key && e.flags & flag::OBSERVED == 0));
            if ok {
                fast.extend_from_slice(&by_slot[&slot]);
            } else {
                slow.push(slot);
            }
        }
        fast.sort_unstable();
        for idx in fast {
            let Some(e) = self.valid(idx) else { continue };
            clock = clock.max(e.time);
            let raw = if e.flags & flag::LAZY != 0 && e.jump == u64::from(slot_of(e.eid)) {
                e
            } else {
                // 繋いでいた物は糸なしに戻す (印の heads から繋ぎ直す)
                let r = Entry {
                    flags: flag::VALID | flag::LAZY | (e.flags & (flag::OBSERVED | flag::DELETE | flag::BASE)),
                    depth: 0,
                    eid: e.eid,
                    prev: NONE,
                    jump: u64::from(slot_of(e.eid)),
                    time: e.time,
                    value: e.value,
                    order: e.order,
                };
                self.rewrite(idx, &r);
                r
            };
            self.apply_e(idx, raw)?;
        }
        // sync する DB の列: 鎖ごと繋ぎ直す場所では、 印より前の entry の 「前の値」 も変わりうる (時刻の戻る entry が間に入る)。 値の
        // 行集合は捨てて、 次に見た時に作り直す
        if self.is_sync() && !slow.is_empty() {
            self.forget_decks();
        }
        for slot in slow {
            let mut items: Vec<(u32, u64, u64)> = Vec::new();
            let mut seen = std::collections::HashSet::new();
            let mut res = self.at(self.head(slot));
            while let Some((idx, e)) = res {
                let (mut ci, mut ce) = (idx, e);
                loop {
                    if seen.insert(ci) && ce.flags & flag::VOID == 0 {
                        items.push((ce.eid, ce.time, ci));
                    }
                    match self.at(ce.prev) {
                        Some((pi, pe)) if !seen.contains(&pi) => {
                            ci = pi;
                            ce = pe;
                        }
                        _ => break,
                    }
                }
                res = if ce.depth == 0 { self.at(ce.jump).filter(|(ji, _)| !seen.contains(ji)) } else { None };
            }
            for &idx in &by_slot[&slot] {
                if seen.insert(idx)
                    && let Some(e) = self.valid(idx)
                {
                    clock = clock.max(e.time);
                    items.push((e.eid, e.time, idx));
                }
            }
            self.link_slot(slot, &mut items)?;
        }
        self.top.fetch_max(clock, Ordering::AcqRel);
        self.clock.fetch_max(clock, Ordering::AcqRel);
        // header の len まで (len が最後の entry より先: 書き出していない page が抜けた穴。 裏の係が書きかけと見て待たないように飛ばす)
        let top = top.max(self.len());
        self.linked_upto.store(top, Ordering::Release);
        // 繋ぎ直しで外した entry は鎖から外れている (全部を繋ぎ直す要は無い)
        self.voided.store(false, Ordering::Release);
        // 3. 値の行集合: 印より前の所から末尾までの差分を足す (同じ差分は並びが落とす)。 log が無ければ並びは無い
        let dm = *self.deck_mark.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(dm) = dm {
            let vs: Vec<u64> = {
                let mut v: Vec<u64> = self.edecks.read().unwrap_or_else(|p| p.into_inner()).keys().copied().collect();
                v.extend(self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).keys().copied());
                v.sort_unstable();
                v.dedup();
                v
            };
            if !vs.is_empty() && dm.min(from) < top {
                let mut add = vec![Vec::new(); vs.len()];
                self.scan_decks(&vs, dm.min(from), top, &mut add);
                let kmin = self.e_kmin.load(Ordering::Relaxed);
                let mut decks = self.edecks.write().unwrap_or_else(|p| p.into_inner());
                let mut pend = self.deck_pending.lock().unwrap_or_else(|p| p.into_inner());
                for (v, mut a) in vs.into_iter().zip(add) {
                    a.sort_unstable_by_key(|x| x.key_in(Some(self)));
                    if let Some(d) = decks.get_mut(&v) {
                        for x in a {
                            d.push_in(x, kmin, Some(self));
                            pend.push(DeckOp::Diff(v, x));
                        }
                    } else {
                        // まだ読んでいない並び: 読む時に足す (log にも書き足す)
                        let mut tails = self.deck_lazy_tail.lock().unwrap_or_else(|p| p.into_inner());
                        let t = tails.entry(v).or_default();
                        for x in a {
                            t.push(x);
                            pend.push(DeckOp::Diff(v, x));
                        }
                    }
                }
            }
        }
        if top == m {
            self.heads_loaded.store(true, Ordering::Release);
        }
        Ok((top - from, false))
    }

    /// 全部を繋ぎ直した後: 今の heads を土台 (印 = 繋いだ所) に置き、 差分の log と値の行集合の log を置き直す。
    pub fn rebase(&self) -> io::Result<()> {
        if self.readonly {
            return Ok(());
        }
        let _ck = self.ckpt_lock.lock().unwrap_or_else(|p| p.into_inner());
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        let l = self.linked_upto.load(Ordering::Acquire);
        self.flush_sections(false)?;
        self.heads.persist(&head_path(&self.dir, self.hid), l)?;
        self.reset_hlog(l)?;
        self.head_dirty.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.relink_noted.store(false, Ordering::Release);
        self.rewrite_decks(l)?;
        self.mark.store(l, Ordering::Release);
        Ok(())
    }

    /// heads の土台を今の印で置き直して差分の log を空にする (log が大きくなった時 / 古い区間を捨てた後: 差分が捨てた区間の entry を
    /// 指したまま残らないように)。 繋ぐ lock の下で、 印 = 繋いだ所の heads を置く (その前に entry を書き出す)。
    fn rebase_heads(&self) -> io::Result<()> {
        let _ck = self.ckpt_lock.lock().unwrap_or_else(|p| p.into_inner());
        if self.heads_stale() {
            return self.write_out_stale(false);
        }
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        let l = self.linked_upto.load(Ordering::Acquire);
        self.flush_sections(false)?;
        self.heads.persist(&head_path(&self.dir, self.hid), l)?;
        self.reset_hlog(l)?;
        self.head_dirty.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.relink_noted.store(false, Ordering::Release);
        self.mark.store(l, Ordering::Release);
        // 値の行集合の log の印が l より前なら、 書き足し待ちを書いて印を l に (heads と揃える)
        let ops = std::mem::take(&mut *self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()));
        self.append_decks(&ops, l)
    }

    /// 書き出した印 (この位置より前の entry の糸・heads・値の行集合は file にある)。
    pub fn checkpoint_mark(&self) -> u64 {
        self.mark.load(Ordering::Acquire)
    }

    /// 開く時に戻せた印 (None = 全部を繋ぎ直した)。
    pub fn restored_mark(&self) -> Option<u64> {
        let m = self.restored_mark.load(Ordering::Acquire);
        (m != u64::MAX).then_some(m)
    }

    /// 区間の file を書き出す (`all` = commit 済み全域)。 境 (掴んだ時の) より前は触らない。
    fn flush_sections(&self, all: bool) -> io::Result<()> {
        for m in self.live_secs() {
            if all {
                m.flush_all()?;
            } else if m.flush_pending() {
                m.flush_dirty()?;
            }
        }
        Ok(())
    }

    /// 書き出し: 印 L (繋いだ所) を決めて、 entry (区間) → 値の行集合の log (L までの書き足し + 印) → heads の差分の log (L の heads の変わった
    /// 場所だけ + 印) → header の順に書く。 L より前の糸・heads・値の行集合は file に揃う (開く時は L より後だけを繋ぎ直す)。 heads の file は
    /// msync しない (書き出しのたびに page が書き込みを止める形に戻り、 係が場所ごとに fault を払うのを避ける): 変わった場所の 32 B だけを
    /// log に書き足す。
    pub fn write_out(&self, all: bool) -> io::Result<()> {
        if self.readonly {
            return Ok(());
        }
        let _ck = self.ckpt_lock.lock().unwrap_or_else(|p| p.into_inner());
        if self.heads_stale() {
            // 繋げなかった entry がある: heads の file は置かない (次に開く時に entry から全部を繋ぎ直す)。 entry と header だけ書く
            return self.write_out_stale(all);
        }
        // 印 L と、 L までの heads の変わった場所・値の行集合の書き足しを繋ぐ lock の下で取る (係が止まっている = L の状態)
        let (l, slots, recs, ops) = {
            let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
            let l = self.linked_upto.load(Ordering::Acquire);
            // 場所の順 (重なりなし)
            let slots = self.head_dirty.lock().unwrap_or_else(|p| p.into_inner()).take();
            // 印 L の後の繋ぎ直しは、 また 「繋ぎ直した」 を置く (L の差分を書く前に落ちたら、 L より前の印の後の印は無い)
            self.relink_noted.store(false, Ordering::Release);
            // (場所, 糸) の 8 B だけ (写しは開く時に糸の指す entry から作る)
            let mut recs = Vec::with_capacity(slots.len() * HLOG_REC);
            for &sl in &slots {
                recs.extend_from_slice(&sl.to_le_bytes());
                recs.extend_from_slice(&self.head(sl).to_le_bytes());
            }
            let ops = std::mem::take(&mut *self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()));
            (l, slots, recs, ops)
        };
        let res = self.write_out_inner(all, l, &recs, &ops);
        // 差分の log が heads 全体より大きくなったら土台を置き直す (log を空に): 書き出しのたびの書き足しが heads の大きさを越えて溜まらない
        if res.is_ok() {
            let hsize = std::fs::metadata(hlog_path(&self.dir, self.hid)).map(|m| m.len()).unwrap_or(0);
            let used = self.heads.hi.load(Ordering::Acquire) * HEAD as u64;
            if hsize > used.max(1 << 20) {
                drop(_ck);
                return self.rebase_heads();
            }
        }
        if res.is_err() {
            // 書けなかった分は次の書き出しに回す (印は進めない: 次の差分は前の印から)
            let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
            let mut d = self.head_dirty.lock().unwrap_or_else(|p| p.into_inner());
            for s in slots {
                d.insert(s);
            }
            let mut p = self.deck_pending.lock().unwrap_or_else(|p| p.into_inner());
            let later = std::mem::take(&mut *p);
            *p = ops;
            p.extend(later);
        }
        res
    }

    /// heads が entry と合わない時の書き出し: heads の file を消し、 差分の log を 「土台なし」 にして (開く時に戻せない = 全部を
    /// 繋ぎ直す)、 entry と header を書く。
    fn write_out_stale(&self, all: bool) -> io::Result<()> {
        match remove_released(&head_path(&self.dir, self.hid)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        self.reset_hlog(u64::MAX)?;
        self.flush_sections(all)?;
        self.write_header(self.len());
        self.meta.flush_all()?;
        Ok(())
    }

    fn write_out_inner(&self, all: bool, l: u64, recs: &[u8], ops: &[DeckOp]) -> io::Result<()> {
        use std::io::Write;
        // 1. entry (L より前の糸を file に)
        self.flush_sections(all)?;
        // 2. 値の行集合の書き足しと印
        let dm = *self.deck_mark.lock().unwrap_or_else(|p| p.into_inner());
        if !ops.is_empty() || dm != Some(l) {
            self.append_decks(ops, l)?;
        }
        // 3. heads の差分 (前の印 → L)
        let m = self.mark.load(Ordering::Acquire);
        if !recs.is_empty() || m != l {
            let mut pay = Vec::with_capacity(16 + recs.len());
            pay.extend_from_slice(&m.to_le_bytes());
            pay.extend_from_slice(&l.to_le_bytes());
            pay.extend_from_slice(recs);
            let mut b = Vec::new();
            put_record(&mut b, HLOG_DELTA, &pay);
            let path = hlog_path(&self.dir, self.hid);
            let mut f = std::fs::OpenOptions::new().append(true).open(&path)?;
            f.write_all(&b)?;
            f.sync_data()?;
            #[cfg(all(feature = "crashsim", unix))]
            enchudb_oplog::crashsim::file_synced(&path);
            self.mark.store(l, Ordering::Release);
        }
        // 4. header (len)
        self.write_header(self.len());
        if self.is_sync() {
            self.order_checked(l);
        }
        self.meta.flush_all()?;
        Ok(())
    }

    pub fn has_dirty(&self) -> bool {
        self.linked_upto.load(Ordering::Acquire) != self.mark.load(Ordering::Acquire)
            || !self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()).is_empty()
            || self.meta.flush_pending()
            || self.live_secs().any(|m| m.flush_pending())
    }

    /// 残した区間 (境の区間から末尾の区間まで、 作った物だけ)。
    fn live_secs(&self) -> impl Iterator<Item = &SegmentMap> {
        let lo = self.boundary() >> self.shift;
        let hi = self.len().min(MAX_POS).saturating_sub(1) >> self.shift;
        (lo..=hi).filter_map(|k| self.sec(k))
    }

    /// 開く時の突き合わせが使う: 場所 `slot` の住人 (新しい順) の (eid, 最新の値, 最新の時刻, 最初の時刻)。
    pub fn residents(&self, slot: u32) -> Vec<(u32, Option<u64>, u64, u64)> {
        self.drain();
        let mut out = Vec::new();
        let mut cur = self.at(self.head(slot));
        while let Some((idx, e)) = cur {
            let (_, first) = self.first_of(idx, e);
            out.push((e.eid, (e.value != ABSENT).then_some(e.value), e.time, first.time));
            if first.depth > 0 {
                break; // 前は捨てた区間
            }
            cur = self.at(first.jump);
            if out.len() > 1 << 20 {
                break;
            }
        }
        out
    }

    /// 開く時の突き合わせが使う: 場所 `slot` の identity `eid` の最新の entry の (値, 時刻)。
    pub fn latest_value(&self, slot: u32, eid: u32) -> Option<(Option<u64>, u64)> {
        self.drain();
        match self.latest_of(slot, eid) {
            Some((_, e)) => Some(((e.value != ABSENT).then_some(e.value), e.time)),
            // 鎖の entry を全部捨てた identity: 最新は土台
            None => self.base_of(eid).map(|b| ((b.value != ABSENT).then_some(b.value), b.time)),
        }
    }

    /// [`Self::latest_value`] の entry の (時刻, 同じ時刻の中の順)。 土台は順を持たない。
    pub(crate) fn latest_key(&self, slot: u32, eid: u32) -> Option<(u64, u64)> {
        self.drain();
        match self.latest_of(slot, eid) {
            Some((_, e)) => Some((e.time, e.order)),
            None => self.base_of(eid).map(|b| (b.time, 0)),
        }
    }

    /// 開く時の突き合わせ: identity `eid` の entry を新しい方から見て、 `keep` が true の entry に当たるまでの entry を `VOID` に
    /// する。 当たった entry の (値, 時刻) を返す。 当たらなければ、 `void_all` なら全部を `VOID` にし、 でなければ何もしない
    /// (どちらも None)。 外した entry は繋ぎ直し ([`Self::relink`]) が鎖から外す。
    pub fn void_newer(
        &self,
        slot: u32,
        eid: u32,
        void_all: bool,
        keep: impl Fn(Option<u64>, u64) -> bool,
    ) -> Option<(Option<u64>, u64)> {
        let mut cur = self.latest_of(slot, eid);
        let mut list = Vec::new();
        while let Some((idx, e)) = cur {
            let v = (e.value != ABSENT).then_some(e.value);
            if keep(v, e.time) {
                for i in list {
                    self.mark_void(i);
                }
                return Some((v, e.time));
            }
            list.push(idx);
            if e.depth == 0 {
                break;
            }
            cur = self.at(e.prev);
        }
        if void_all {
            for i in list {
                self.mark_void(i);
            }
        }
        None
    }

    /// identity `eid` の時刻 `time` の値 `value` の entry を `VOID` にする (再生が語の番号を付け替えた時の、 前の番号の entry: 後から
    /// 別の語がその番号に入るとその語に読める。 レビュー B7)。 外したら true。 外した entry は繋ぎ直し ([`Self::relink`]) が鎖から外す。
    pub fn void_at(&self, slot: u32, eid: u32, time: u64, value: u64) -> bool {
        self.catch_up();
        let mut cur = self.latest_of(slot, eid);
        let mut hit = false;
        while let Some((idx, e)) = cur {
            if e.time < time {
                break;
            }
            if e.time == time && e.value == value && e.flags & flag::VOID == 0 {
                self.mark_void(idx);
                hit = true;
            }
            if e.depth == 0 {
                break;
            }
            cur = self.at(e.prev);
        }
        hit
    }

    /// sync する DB の列: identity `eid` (場所 `slot`) の鎖の、 削除の entry の (時刻, 書き手の peer) (「遅くとも」 と外した entry は除く)。
    /// 削除より前の書き込みが削除の後に届いた時に、 削除の集まりを他の列からも引く (`Engine::hist_note_unapplied`)。
    pub fn delete_keys(&self, slot: u32, eid: u32) -> Vec<(u64, u32)> {
        self.delete_orders(slot, eid).into_iter().map(|(t, order)| (t, order as u32)).collect()
    }

    pub(crate) fn delete_orders(&self, slot: u32, eid: u32) -> Vec<(u64, u64)> {
        self.ordered_entries(slot, eid).into_iter().filter(|e| e.3 & flag::DELETE != 0 && e.3 & flag::OBSERVED == 0).map(|e| (e.0, e.1)).collect()
    }

    /// identity `eid` (場所 `slot`) の鎖に、 (時刻, 順) の書き込み (`delete` なら削除の entry) がもう在るか。 鎖をたどるので、 足せなかった
    /// 時だけ引く (届き直した record を、 もう在るのに断らない)。
    pub(crate) fn holds(&self, slot: u32, eid: u32, time: u64, order: u64, delete: bool) -> bool {
        self.ordered_entries(slot, eid).iter().any(|e| (e.0, e.1, e.3 & flag::DELETE != 0) == (time, order, delete))
    }

    /// identity `eid` (場所 `slot`) の、 鎖に繋いだ entry の (時刻, 書き手の peer, 値, 印)、 新しい方から。 外した entry は除く。
    pub fn identity_entries(&self, slot: u32, eid: u32) -> Vec<(u64, u32, Option<u64>, u32)> {
        self.ordered_entries(slot, eid).into_iter().map(|(t, order, v, f)| (t, order as u32, v, f)).collect()
    }

    pub(crate) fn ordered_entries(&self, slot: u32, eid: u32) -> Vec<(u64, u64, Option<u64>, u32)> {
        self.drain();
        let mut out = Vec::new();
        let mut cur = self.latest_of(slot, eid);
        while let Some((i, e)) = cur {
            if e.flags & flag::VOID == 0 {
                let author = if e.flags & flag::OBSERVED != 0 && e.order == 0 {
                    // SAFETY: 鎖から読めた entry。公開後は書き換えず、呼び手は列を掴んでいる。
                    u64::from(unsafe { std::ptr::read(self.ptr(i).add(E_AUTHOR) as *const u32) })
                } else {
                    e.order
                };
                out.push((e.time, author, (e.value != ABSENT).then_some(e.value), e.flags));
            }
            if e.depth == 0 {
                break;
            }
            cur = self.at(e.prev).filter(|(_, p)| p.depth < e.depth && p.eid == eid);
        }
        out
    }

    /// sync する DB の列: 束ねた行の消える側 (src) の identity `eid` (場所 `slot`) の entry を全部外し、 場所を繋ぎ直す (書き込みは
    /// 残る側の鎖へ写した後: `Engine::merge_entity_into`)。 値の行集合は捨てる (束ねは稀)。 外した数。
    pub fn void_identity(&self, slot: u32, eid: u32) -> io::Result<usize> {
        self.drain();
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        let mut list = Vec::new();
        let mut cur = self.latest_of(slot, eid);
        while let Some((idx, e)) = cur {
            if e.flags & flag::VOID == 0 {
                list.push(idx);
            }
            if e.depth == 0 {
                break;
            }
            cur = self.at(e.prev).filter(|(_, p)| p.depth < e.depth && p.eid == eid);
        }
        let Some(&last) = list.first() else { return Ok(0) };
        // 書き出した印より前の entry を書き換える前に 「繋ぎ直した」 を置く (`relink_slot` と同じ)
        self.note_relink(last)?;
        for &i in &list {
            let c = self.flags_cell(i);
            c.store(c.load(Ordering::Acquire) | (u64::from(flag::VOID) << FLAG_SHIFT), Ordering::Release);
            self.mark_entry_dirty(i);
        }
        self.relink_slot(slot, last)?;
        self.forget_decks();
        Ok(list.len())
    }

    /// sync する DB の列: 束ねた行の src の書き込みを dst の鎖へ写す場所を `n` 件まとめて取る (`Engine::merge_entity_into`)。 取れなければ
    /// 取った分を穴にして Err (1 件も写していない)。 取った場所は全部 [`Self::write_copy`] で書くか [`Self::abandon`] で返す。 それまで
    /// この列を読まない (読みは、 書きかけの entry が書き終わるのを待つ)。
    pub(crate) fn reserve_copies(&self, n: usize) -> io::Result<Vec<u64>> {
        let mut at = Vec::with_capacity(n);
        for _ in 0..n {
            match self.alloc() {
                Ok(i) => at.push(i),
                Err(e) => {
                    self.abandon(&at);
                    return Err(e);
                }
            }
        }
        Ok(at)
    }

    /// 写す書き込みか: 始まり以下の時刻は入れない。
    pub(crate) fn copies(&self, time: u64) -> bool {
        self.is_sync() && time > self.horizon()
    }

    /// [`Self::reserve_copies`] で取った場所 `idx` に書き込みを写す。 [`Self::note_raw_by`] と違って確定済みの線以下の時刻も寄せない
    /// (束ねは新しい書き込みではなく、 2 つの identity が同じ行だと知った事: 束ねを知る時は peer ごとに違うので、 線で切ると peer で割れる)。
    pub(crate) fn write_copy(&self, idx: u64, slot: u32, eid: u32, value: Option<u64>, time: u64, order: u64) {
        let value = value.unwrap_or(ABSENT);
        self.write_body(idx, &Entry { flags: flag::VALID | flag::LAZY, depth: 0, eid, prev: NONE, jump: u64::from(slot), time, value, order }, 0);
    }

    fn mark_void(&self, idx: u64) {
        let c = self.flags_cell(idx);
        let fd = c.load(Ordering::Acquire);
        c.store(fd | (u64::from(flag::VOID) << FLAG_SHIFT), Ordering::Release);
        self.mark_entry_dirty(idx);
        self.voided.store(true, Ordering::Release);
    }

    /// 繋ぎ直しが要るか (時刻の戻る entry を足した / `VOID` にした)。
    pub fn needs_relink(&self) -> bool {
        self.voided.load(Ordering::Acquire)
    }

    /// 鎖と heads を entry から作り直す (書き手の居ない時、 開く道だけ)。 header の `len` より後でも flags の立った entry は拾う
    /// (書き出した len の後に OS が書いた entry)。 同じ identity の同じ時刻の entry は 1 つにする。 `slot_of` は eid → 場所。
    /// 作り直した entry の数を返す。
    pub fn relink(&self, slot_of: impl Fn(u32) -> u32) -> io::Result<usize> {
        self.relink_upto(slot_of, None)
    }

    /// [`Self::relink`] の、 拾う範囲を [0, `upto`) にする形 (None = commit 済みの全域、 開く道)。 その後ろは裏の係が繋ぐ。 糸なしの
    /// entry も拾って繋ぐ (`LAZY` を落とす)。
    fn relink_upto(&self, slot_of: impl Fn(u32) -> u32, upto: Option<u64>) -> io::Result<usize> {
        // 裏の係と並ばない (どちらも鎖を書き換える)
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        let r = self.relink_locked(slot_of, upto);
        if let Err(e) = &r {
            // heads は空にした後の途中: 読みは答えず、 書き出しは heads の file を置かない (レビュー 2 回目 C4)
            self.link_failed(e);
        }
        r
    }

    /// [`Self::relink_upto`] の本体 (呼び手が `apply_lock` を握っている)。
    fn relink_locked(&self, slot_of: impl Fn(u32) -> u32, upto: Option<u64>) -> io::Result<usize> {
        let _w = self.relink_begin();
        // 拾う範囲: commit 済みの全域 (flags の無い所は飛ばす)
        let lo = self.boundary();
        let cap = upto.unwrap_or_else(|| self.mapped_end());
        let mut all: Vec<(u32, u32, u64, u64)> = Vec::new(); // (場所, eid, 時刻, 位置)
        let mut top = lo;
        for idx in lo..cap {
            let Some(e) = self.valid(idx) else { continue };
            top = idx + 1;
            if e.flags & flag::VOID != 0 {
                continue;
            }
            all.push((slot_of(e.eid), e.eid, e.time, idx));
        }
        all.sort_unstable_by_key(|&(s, _, _, idx)| (s, idx));
        // heads を空にしてから置く
        self.heads.clear();
        let mut rewritten = 0;
        let mut clock = self.horizon();
        // 糸は先に memory に出し (位置 → (flags | 深さ, prev, jump))、 終わりに位置の順に 1 回で書く。 場所の順に書くと file の中を
        // 飛び回って書き、 file が汚れ page の上限 (Linux の dirty_background_ratio) を越える大きさだと、 書き出された page をすぐ
        // また汚して同じ page を何十回も書く (entry 5000 万 = 1.6 GB で 712 s、 43 GB を書いた)
        let mut out = Linked { lo, v: vec![[0; 3]; (top - lo) as usize] };
        for group in all.chunk_by(|a, b| a.0 == b.0) {
            let mut items: Vec<(u32, u64, u64)> = group.iter().map(|&(_, eid, t, idx)| (eid, t, idx)).collect();
            clock = items.iter().fold(clock, |c, x| c.max(x.1));
            rewritten += self.link_slot_into(group[0].0, &mut items, Some(&mut out), None)?;
        }
        drop(all);
        for (i, &[fd, prev, jump]) in out.v.iter().enumerate() {
            if fd == 0 {
                continue;
            }
            let idx = lo + i as u64;
            let p = self.ptr(idx);
            unsafe {
                std::ptr::write(p.add(E_PREV) as *mut u64, prev);
                std::ptr::write(p.add(E_JUMP) as *mut u64, jump);
            }
            self.flags_cell(idx).store(fd, Ordering::Release);
            self.mark_entry_dirty(idx);
        }
        self.top.fetch_max(clock, Ordering::AcqRel);
        self.len.store(top.max(self.len()), Ordering::Release);
        self.linked_upto.store(upto.unwrap_or(self.len()), Ordering::Release);
        self.clock.fetch_max(clock, Ordering::AcqRel);
        self.voided.store(false, Ordering::Release);
        self.heads_stale.store(false, Ordering::Release);
        self.forget_decks();
        Ok(rewritten)
    }

    /// 切り分け用: 書き手と係の触る欄の offset (byte) と cache line。
    pub fn layout() -> Vec<(&'static str, usize)> {
        use std::mem::offset_of;
        vec![
            ("len", offset_of!(HistCol, len)),
            ("top", offset_of!(HistCol, top)),
            ("inflight", offset_of!(HistCol, inflight)),
            ("settled", offset_of!(HistCol, settled)),
            ("clock", offset_of!(HistCol, clock)),
            ("e_observed", offset_of!(HistCol, e_observed)),
            ("linked_upto", offset_of!(HistCol, linked_upto)),
            ("e_lag_max", offset_of!(HistCol, e_lag_max)),
            ("linker_stop", offset_of!(HistCol, linker_stop)),
            ("linker_period_us", offset_of!(HistCol, linker_period_us)),
            ("linker_start", offset_of!(HistCol, linker_start)),
            ("apply_lock", offset_of!(HistCol, apply_lock)),
            ("holes", offset_of!(HistCol, holes)),
            ("secs", offset_of!(HistCol, secs)),
            ("heads", offset_of!(HistCol, heads)),
            ("size", std::mem::size_of::<HistCol>()),
        ]
    }

    /// 作った差分の並び・控えを捨てる (次に見た時に作り直す)。
    #[doc(hidden)]
    pub fn forget_all_decks(&self) {
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        self.forget_decks();
    }

    /// 並びを捨てる (係の lock を持つ所 / 書き手の居ない所から。 糸を書き換えると差分の 「前の値」 が変わりうる)。
    fn forget_decks(&self) {
        self.edecks.write().unwrap_or_else(|p| p.into_inner()).clear();
        self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.deck_lazy_tail.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.e_observed.store(false, Ordering::SeqCst);
        self.deck_gen.fetch_add(1, Ordering::SeqCst);
        // log にも 「全部捨てた」 (前の書き足し待ちは要らない)
        let mut p = self.deck_pending.lock().unwrap_or_else(|p| p.into_inner());
        p.clear();
        p.push(DeckOp::Reset);
    }

    /// 場所 `slot` の entry (`items`: (eid, 時刻, 位置)、 並びは問わない) で、 その場所の鎖と heads を作り直す: identity を最初の
    /// 時刻の順に、 identity の中は時刻の順に並べ、 同じ時刻の entry は 1 つにする (残りは `VOID`)。 繋いだ entry の数。
    fn link_slot(&self, slot: u32, items: &mut [(u32, u64, u64)]) -> io::Result<usize> {
        self.link_slot_into(slot, items, None, None)
    }

    /// 鎖を書き換え始める (繋ぐ lock の下)。 返した物を落とすと終わる。 lock なしの読み手は間の答えを読み直す ([`Self::stable`])。
    fn relink_begin(&self) -> RelinkGuard<'_> {
        self.relink_seq.fetch_add(1, Ordering::Relaxed);
        // 別の process の readonly の読み手にも見せる (heads を貼って lock なしで鎖を読む: レビュー 2 回目 C5)
        let shared = (!self.readonly).then(|| self.shared_relink_seq());
        if let Some(s) = shared {
            s.fetch_add(1, Ordering::Relaxed);
        }
        std::sync::atomic::fence(Ordering::Release);
        RelinkGuard(&self.relink_seq, shared)
    }

    /// entry の file の header の書き換えの数 (map は process の間で同じ page)。
    fn shared_relink_seq(&self) -> &AtomicU64 {
        unsafe { AtomicU64::from_ptr(self.meta.base().add(H_RELINK_SEQ) as *mut u64) }
    }

    /// [`Self::link_slot`]。 `out` があれば entry に書かずに `out[位置]` = (flags | 深さ, prev, jump) に出す (呼び手が位置の順に書く)。
    ///
    /// `keep_last`: この identity を最後の住人 (鎖の頭) に置く (sync する DB の列の普段の繋ぎ直し: 頭は今の住人のまま。 住人の順を
    /// 最初の変更の時刻だけで決めると、 時計の遅れた peer が作った次の住人が、 前の住人の遅れて届いた entry より前に並びうる)。
    fn link_slot_into(&self, slot: u32, items: &mut [(u32, u64, u64)], mut out: Option<&mut Linked>, keep_last: Option<u32>) -> io::Result<usize> {
        // 住人の順 = 最初の変更の時刻。 前の entry を捨てた identity は土台の時刻から (捨てた後に足した前の住人の entry が、 今の住人
        // より後に並んで鎖の頭を取らない: レビュー 2 回目 C8)
        let mut first_time: HashMap<u32, u64> = HashMap::new();
        for &(eid, t, _) in items.iter() {
            let f = first_time.entry(eid).or_insert_with(|| self.base_of(eid).map_or(t, |b| b.time.min(t)));
            *f = (*f).min(t);
        }
        // sync する DB の列: identity の中の順は (時刻, peer) (届いた順 = 位置で決めない)
        let sync = self.is_sync();
        let order_of = |idx: u64| if sync { self.valid(idx).map_or(0, |e| e.order) } else { 0 };
        items.sort_by_cached_key(|&(eid, t, idx)| (keep_last == Some(eid), first_time[&eid], eid, t, order_of(idx), idx));
        let mut rewritten = 0;
        let mut resident_last = NONE;
        let mut last_entry: Option<Entry> = None;
        let mut i = 0;
        while i < items.len() {
            let eid = items[i].0;
            // この identity の鎖: 深さ = 並びの位置。 糸 (位置 + 1) → (深さ, 飛び糸) を引く表
            let mut chain: Vec<u64> = Vec::new(); // 深さ → 位置
            let mut info: HashMap<u64, (u64, u64)> = HashMap::new(); // 糸 → (深さ, 飛び糸)
            // 前の entry を捨てた identity は土台から続ける (深さ・前の値・前の時刻)
            let base = self.base_of(eid);
            let depth0 = base.map_or(0, |b| (b.fd & DEPTH_MASK) + 1);
            let mut last_time: Option<u64> = base.map(|b| b.time);
            let mut last_value: Option<u64> = base.map(|b| b.value);
            let mut last_order: Option<u64> = None;
            // 開く間だけ: この identity の削除の後ろに書き込みが並んだら控える ([`Self::note_suspect`])
            let mut deleted = false;
            while i < items.len() && items[i].0 == eid {
                let (_, t, idx) = items[i];
                i += 1;
                // 境より前 (古い区間を捨てた後に拾った位置) は飛ばす。 境は繋ぐ lock の下で動かないので、 普通は通らない
                let Some(mut e) = self.valid(idx) else { continue };
                // 同じ時刻・同じ値 = 同じ書き込み。 値の変わらない entry (書き手は書き直しも足す) と、 identity の最初の 「値なし」 は
                // 変更ではない。 sync する DB の列は同じ (時刻, peer, 値) だけを落とす (値の変わらない書き込みも書き込みの集まりに残す:
                // 後から間に届く書き込みで変更になる)
                let dup = if sync {
                    last_time == Some(t) && last_order == Some(e.order) && Some(e.value) == last_value && e.flags & flag::OBSERVED == 0
                } else {
                    (last_time == Some(t) && Some(e.value) == last_value)
                        || (e.flags & flag::BASE == 0 && (Some(e.value) == last_value || (last_value.is_none() && e.value == ABSENT)))
                };
                if dup {
                    match out.as_deref_mut() {
                        Some(o) => {
                            o.set(idx, [fd_of(e.flags | flag::VOID, e.depth), e.prev, e.jump]);
                            self.voided.store(true, Ordering::Release);
                        }
                        None => self.mark_void(idx),
                    }
                    continue;
                }
                last_time = Some(t);
                last_value = Some(e.value);
                last_order = (e.flags & flag::OBSERVED == 0).then_some(e.order);
                if e.flags & flag::DELETE != 0 {
                    deleted = true;
                } else if sync && deleted {
                    self.note_suspect(slot, eid);
                }
                let depth = depth0 + chain.len() as u64;
                let (prev, jump) = match chain.last() {
                    // 土台から続ける最初の entry: 前は捨てた区間 (糸なし、 読みは土台へ)
                    None if base.is_some() => (NONE, NONE),
                    None => (NONE, resident_last),
                    Some(&pi) => {
                        let (pd, pj) = info[&(pi + 1)];
                        // 飛び先が鎖の外 (捨てた区間) なら飛ばない
                        let j = if pd > 0 { info.get(&pj).map(|x| (pj, x.0)) } else { None };
                        let jj = j.and_then(|(ji, jd)| if jd > 0 { info.get(&ji).map(|x| x.1) } else { None }).and_then(|jj| info.get(&jj).map(|x| (jj, x.0)));
                        (pi + 1, if pd == 0 { pi + 1 } else { skew_jump(pi + 1, pd, j, jj) })
                    }
                };
                e.flags = (e.flags & !(flag::FIRST | flag::PEND | flag::LAZY)) | if depth == 0 { flag::FIRST } else { 0 };
                e.depth = depth;
                e.prev = prev;
                e.jump = jump;
                match out.as_deref_mut() {
                    Some(o) => o.set(idx, [fd_of(e.flags, e.depth), prev, jump]),
                    None => {
                        self.write(idx, &e);
                        #[cfg(test)]
                        if let Some(f) = self.test_relink_mid.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
                            f(self);
                        }
                    }
                }
                last_entry = Some(e);
                chain.push(idx);
                info.insert(idx + 1, (depth, jump));
                rewritten += 1;
            }
            if let Some(&li) = chain.last() {
                resident_last = li + 1;
            }
        }
        if resident_last != NONE || self.head(slot) != NONE {
            self.set_head(slot, resident_last, last_entry.as_ref().filter(|_| resident_last != NONE))?;
        }
        Ok(rewritten)
    }

    /// 場所 `slot` の鎖を、 鎖でたどれる entry と `also` (鎖から届かない、 今足した entry) から繋ぎ直す (時刻の戻る entry / 前の住人の
    /// entry を足した時、 繋ぐ lock の下)。 開く道の再生・突き合わせのほか、 普段の書き込みも通る (HLC を取ってから行の lock を取る
    /// 書き手が、 後の時刻の書き手に追い越された時)。 entry をその場で書き換えるので:
    /// - lock なしの読み手は書き換えの数 (`relink_seq`) を見て、 重なった読みをやり直す ([`Self::stable`])
    /// - 書き出した印より前の entry も書き換えうる (書き換えた page は印を待たずに OS が書きうる) ので、 書き換える前に heads の
    ///   差分の log に 「繋ぎ直した」 を fsync で置く。 開く時に、 その後の印が無ければ全部を繋ぎ直す ([`Self::restore_heads`])
    fn relink_slot(&self, slot: u32, also: u64) -> io::Result<()> {
        // sync する DB の列: 頭 (今の住人) は頭のまま (前の住人の entry は `PEND` で頭にしない)
        let keep = if self.is_sync() { self.head_copy(slot).map(|(_, e)| e.eid) } else { None };
        self.note_relink(also)?;
        let _w = self.relink_begin();
        let mut seen = std::collections::HashSet::new();
        let mut items: Vec<(u32, u64, u64)> = Vec::new();
        fn take(seen: &mut std::collections::HashSet<u64>, idx: u64, e: &Entry, items: &mut Vec<(u32, u64, u64)>) {
            if seen.insert(idx) && e.flags & flag::VOID == 0 {
                items.push((e.eid, e.time, idx));
            }
        }
        let mut res = self.at(self.head(slot));
        while let Some((idx, e)) = res {
            // この住人の entry を prev でたどる (最初の entry の飛び糸 = 前の住人)
            let (mut ci, mut ce) = (idx, e);
            loop {
                take(&mut seen, ci, &ce, &mut items);
                match self.at(ce.prev) {
                    Some((pi, pe)) if !seen.contains(&pi) => {
                        ci = pi;
                        ce = pe;
                    }
                    _ => break,
                }
            }
            res = if ce.depth == 0 { self.at(ce.jump).filter(|(ji, _)| !seen.contains(ji)) } else { None };
        }
        // `also` は鎖をたどった後に足す: もう鎖に居る (前の住人の最後の) entry を先に 「見た」 にすると、 そこで止まってもっと前の住人を
        // 落とす
        if let Some(e) = self.valid(also) {
            take(&mut seen, also, &e, &mut items);
        }
        // 足した entry から届く前の entry も (前の住人へ足した entry の prev)
        if let Some(mut e) = self.valid(also) {
            while let Some((pi, pe)) = self.at(e.prev) {
                if !seen.insert(pi) {
                    break;
                }
                if pe.flags & flag::VOID == 0 {
                    items.push((pe.eid, pe.time, pi));
                }
                e = pe;
            }
        }
        self.link_slot_into(slot, &mut items, None, keep)?;
        // 糸を書き換えると差分の 「前の値」 が変わりうる。 sync する DB の列は呼び手が入れた entry の前後だけを直す
        // ([`Self::deck_insert_delta`])
        if !self.is_sync() {
            self.forget_decks();
        }
        Ok(())
    }

    /// entry `q` (位置 `qi`) の次に繋ぐ entry の飛び糸 (`plan` の足す道と同じ形: 幅が揃う時だけ `q` の飛び先の飛び先)。
    fn jump_after(&self, qi: u64, q: &Entry) -> u64 {
        if q.depth == 0 {
            return qi + 1;
        }
        let dj = q.depth - skip_gap(q.depth);
        let djj = if dj > 0 { dj - skip_gap(dj) } else { 0 };
        match self.at(q.jump) {
            Some((_, je)) if dj > 0 && q.depth - dj == dj - djj => je.jump,
            _ => qi + 1,
        }
    }

    /// sync する DB の列 (繋ぐ lock の下): 糸なしの entry `x` (位置 `idx`) を、 場所 `slot` の今の住人 (鎖の頭の identity) の鎖の途中に
    /// 入れる。 入れた所 (前 P と後ろ N) から後ろの entry だけの糸と深さを書き直す (前は場所の entry を全部書き直した: 書き換えの多い行で
    /// 遅れて届く書き込み 1 件ごとに行の履歴の全部)。 入れられない形 (住人の最初の entry より前・前の住人) は false (呼び手が場所ごと
    /// 繋ぎ直す)。
    fn insert_in_chain(&self, slot: u32, idx: u64, x: &Entry) -> io::Result<bool> {
        let Some((hi, he)) = self.head_copy(slot) else { return Ok(false) };
        if he.eid != x.eid {
            return Ok(false);
        }
        let xk = (x.time, x.order);
        // 頭から後ろへ: X より後の entry (後で順に書き直す) と、 X の前 P
        let mut later: Vec<(u64, Entry)> = Vec::new();
        let mut cur = self.at(hi + 1);
        let p = loop {
            let Some((ci, ce)) = cur else { return Ok(false) };
            if (ce.time, ce.order) <= xk {
                break (ci, ce);
            }
            if ce.depth == 0 {
                return Ok(false); // 住人の最初より前に入る (最初の entry の飛び糸 = 前の住人を付け替える): 場所ごと
            }
            later.push((ci, ce));
            cur = self.at(ce.prev).filter(|(_, q)| q.depth < ce.depth && q.eid == x.eid);
        };
        if later.is_empty() {
            return Ok(false); // 最新より後 (呼ばれない形)
        }
        // 書き出した印より前の entry を書き換える前に 「繋ぎ直した」 を置く (`relink_slot` と同じ)。 lock なしの読み手は読み直す
        self.note_relink(idx)?;
        let _w = self.relink_begin();
        let mut q = (p.0, p.1);
        let mut nx = *x;
        nx.flags &= !(flag::LAZY | flag::FIRST | flag::PEND);
        nx.depth = q.1.depth + 1;
        nx.prev = q.0 + 1;
        nx.jump = self.jump_after(q.0, &q.1);
        self.rewrite(idx, &nx);
        q = (idx, nx);
        for (ci, mut ce) in later.into_iter().rev() {
            ce.depth = q.1.depth + 1;
            ce.prev = q.0 + 1;
            ce.jump = self.jump_after(q.0, &q.1);
            if let Some(full) = self.valid(ci) {
                // 写しは prev を持たない (heads から読んだ頭): 値などは entry から
                ce = Entry { depth: ce.depth, prev: ce.prev, jump: ce.jump, ..full };
            }
            self.rewrite(ci, &ce);
            q = (ci, ce);
        }
        // 頭 (位置は同じ、 深さが変わった) の写しを置き直す
        self.set_head(slot, q.0 + 1, Some(&q.1))?;
        Ok(true)
    }

    /// 開く間だけ: 場所 `slot` の identity `eid` の鎖で、 削除の後ろに書き込みが並んだ。 繋ぐ所では、 行が本当に消えているかを決めない (再生の
    /// 途中では分からない)。 開く道の終わりに、 消えている行だけ [`Self::drop_writes_after_delete`] で外す。
    fn note_suspect(&self, slot: u32, eid: u32) {
        if self.opening.load(Ordering::Acquire) {
            self.suspects.lock().unwrap_or_else(|p| p.into_inner()).push((slot, eid));
        }
    }

    /// 開く道の終わり: 控えた行 (場所, identity) を渡し、 控えるのを止める。
    pub(crate) fn take_suspects(&self) -> Vec<(u32, u32)> {
        self.opening.store(false, Ordering::Release);
        let mut v = std::mem::take(&mut *self.suspects.lock().unwrap_or_else(|p| p.into_inner()));
        v.sort_unstable();
        v.dedup();
        v
    }

    /// sync する DB の列: 消えた identity `eid` (場所 `slot`) の、 最初の削除より後の書き込みを外す (削除優先。 届いた時に外した書き込みが、
    /// きれいに閉じなかった後の繋ぎ直し・再生で鎖に戻る: #1093)。 行が消えている事は呼び手が確かめる。
    pub(crate) fn drop_writes_after_delete(&self, slot: u32, eid: u32) -> io::Result<()> {
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        let mut first = None;
        let mut cur = self.latest_of(slot, eid);
        while let Some((_, e)) = cur {
            if e.flags & flag::DELETE != 0 {
                first = Some(e);
            }
            cur = if e.depth == 0 { None } else { self.at(e.prev).filter(|(_, p)| p.depth < e.depth && p.eid == eid) };
        }
        match first {
            Some(e) => self.drop_later_writes(slot, &e),
            None => Ok(()),
        }
    }

    /// 鎖に居る削除 `x` (場所 `slot`、 繋ぐ lock の下) より後の書き込みがあれば外す。 無ければ何もしない。
    fn drop_later_writes(&self, slot: u32, x: &Entry) -> io::Result<()> {
        match self.writes_after(slot, x).first() {
            Some(&i) => self.void_after_delete(slot, i, x),
            None => Ok(()),
        }
    }

    /// identity `x.eid` の鎖で、 削除 `x` より後の時刻の、 削除でない entry の位置 (新しい方から)。
    fn writes_after(&self, slot: u32, x: &Entry) -> Vec<u64> {
        let mut later = Vec::new();
        let mut cur = self.latest_of(slot, x.eid);
        while let Some((ci, ce)) = cur {
            if (ce.time, ce.order) <= (x.time, x.order) {
                break;
            }
            if ce.flags & flag::DELETE == 0 {
                later.push(ci);
            }
            if ce.depth == 0 {
                break;
            }
            cur = self.at(ce.prev).filter(|(_, p)| p.depth < ce.depth);
        }
        later
    }

    /// sync する DB の列: 削除 `x` (繋ぐ lock の下。 `idx` は、 鎖の途中に入れた時はその位置) より後の時刻の、 同じ identity の削除でない
    /// entry を外して (`VOID`) 場所を `idx` も足して繋ぎ直す。 値の行集合は捨てる (稀: 削除を知らずに書いた書き込みが削除より先に届いた時だけ)。
    fn void_after_delete(&self, slot: u32, idx: u64, x: &Entry) -> io::Result<()> {
        let later = self.writes_after(slot, x);
        if !later.is_empty() {
            // 書き出した印より前の entry を書き換える前に 「繋ぎ直した」 を置く (`relink_slot` と同じ)
            self.note_relink(idx)?;
            for i in later {
                let c = self.flags_cell(i);
                c.store(c.load(Ordering::Acquire) | (u64::from(flag::VOID) << FLAG_SHIFT), Ordering::Release);
                self.mark_entry_dirty(i);
            }
        }
        self.relink_slot(slot, idx)?;
        self.forget_decks();
        Ok(())
    }

    /// sync する DB の列: 鎖の途中に入れた entry `idx` (場所 `slot` を繋ぎ直した後、 繋ぐ lock の下) の値の行集合の直し。 入れた entry
    /// X の前 P と後ろ N (同じ identity の鎖) で、 N の差分 (P の値 → N の値) を外し、 X (P → X) と N (X → N) を足す (同じ差分は
    /// 触らない)。 並びを捨てない (他の peer の書き込みは時刻の戻る entry として普通に届く)。
    fn deck_insert_delta(&self, slot: u32, idx: u64) {
        // lock の外で並びを作っている読み手は作り直す (なめた糸が繋ぎ直しの前の物)
        self.deck_gen.fetch_add(1, Ordering::SeqCst);
        if !self.e_observed.load(Ordering::Acquire) {
            return;
        }
        let Some(x) = self.valid(idx) else { return };
        if x.flags & flag::VOID != 0 {
            return;
        }
        // 前の値 (`scan_decks` と同じ: 最初の entry は値なし、 前を捨てた entry は土台)
        let pv = if x.depth == 0 {
            ABSENT
        } else {
            match self.at(x.prev) {
                Some((_, p)) => p.value,
                None => self.base_of(x.eid).map_or(ABSENT, |b| b.value),
            }
        };
        // 後ろ: X を prev に持つ同じ identity の entry
        let mut next: Option<(u64, Entry)> = None;
        let mut cur = self.latest_of(slot, x.eid);
        while let Some((ci, ce)) = cur {
            if ci == idx {
                break;
            }
            if ce.prev == idx + 1 {
                next = Some((ci, ce));
                break;
            }
            if ce.depth == 0 {
                break;
            }
            cur = self.at(ce.prev).filter(|(_, p)| p.depth < ce.depth);
        }
        let pairs = |at: u64, e: &Entry, before: u64| -> Vec<(u64, Diff)> {
            if before == e.value {
                return Vec::new();
            }
            [(before, false), (e.value, true)]
                .into_iter()
                .filter(|&(v, _)| v != ABSENT)
                .map(|(v, inn)| (v, Diff { time: e.time, idx_in: (at << 1) | u64::from(inn), eid: e.eid, peer: e.order as u32 }))
                .collect()
        };
        let mut old: Vec<(u64, Diff)> = Vec::new();
        let mut new = pairs(idx, &x, pv);
        if let Some((ni, ne)) = next {
            old.extend(pairs(ni, &ne, pv));
            new.extend(pairs(ni, &ne, x.value));
        }
        let removes: Vec<(u64, Diff)> = old.iter().filter(|o| !new.contains(o)).copied().collect();
        let adds: Vec<(u64, Diff)> = new.iter().filter(|a| !old.contains(a)).copied().collect();
        if removes.is_empty() && adds.is_empty() {
            return;
        }
        // log にあってまだ読んでいない並びは読んでから直す (外す件を読む時の差分に持たない)
        for v in removes.iter().chain(adds.iter()).map(|(v, _)| *v) {
            if self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).contains_key(&v) {
                self.load_lazy(v);
            }
        }
        let kmin = self.e_kmin.load(Ordering::Relaxed);
        let mut decks = self.edecks.write().unwrap_or_else(|p| p.into_inner());
        let mut pend = self.deck_pending.lock().unwrap_or_else(|p| p.into_inner());
        for (v, d) in removes {
            if let Some(dk) = decks.get_mut(&v) {
                dk.remove_in(d, Some(self));
                pend.push(DeckOp::Undiff(v, d));
            }
        }
        for (v, d) in adds {
            if let Some(dk) = decks.get_mut(&v) {
                dk.push_in(d, kmin, Some(self));
                pend.push(DeckOp::Diff(v, d));
            }
        }
    }

    /// 書き出した印より前の entry を書き換える前に、 heads の差分の log に 「位置 `idx` で繋ぎ直した」 を置いて fsync する (開く時に、
    /// これより後に取った印の差分が無ければ heads も鎖も信じない)。 開く道 (印より後をまとめて繋ぎ直す所) は呼ばない。
    ///
    /// 置くのは印の間に 1 回 (開く時は、 「繋ぎ直した」 の後に印の差分が無ければ全部を繋ぎ直す: 同じ印の間の 2 回目からは足すものが
    /// 無い。 印の差分の終わりは、 印を取る前の繋ぎ直しの位置より後)。 fsync は繋ぐ lock の下 (レビュー 2 回目 C9: 時刻の戻る書き込みの
    /// たびに fsync しない)。
    fn note_relink(&self, idx: u64) -> io::Result<()> {
        if self.readonly || self.relink_noted.load(Ordering::Acquire) {
            return Ok(());
        }
        use std::io::Write;
        let mut b = Vec::new();
        put_record(&mut b, HLOG_RELINK, &idx.to_le_bytes());
        let path = hlog_path(&self.dir, self.hid);
        let mut f = std::fs::OpenOptions::new().append(true).open(&path)?;
        f.write_all(&b)?;
        f.sync_data()?;
        #[cfg(all(feature = "crashsim", unix))]
        enchudb_oplog::crashsim::file_synced(&path);
        self.relink_noted.store(true, Ordering::Release);
        Ok(())
    }

    /// 繋いだ所 (この位置より前の entry は繋いだか外した)。
    pub fn linked_upto(&self) -> u64 {
        self.linked_upto.load(Ordering::Acquire)
    }

    /// 書いた最後の区間の終わりの位置 (区間の file の commit 済みの所まで)。
    fn mapped_end(&self) -> u64 {
        let mut end = self.boundary();
        for k in self.sec_range() {
            if let Some(m) = self.sec(k) {
                end = end.max((k << self.shift) + (m.committed() / ENTRY) as u64);
            }
        }
        end
    }

    /// 時点 `t` より古い履歴を区間ごと捨てる (MariaDB の `DELETE HISTORY … BEFORE SYSTEM_TIME` と同じ立場: いつ・どれだけ捨てるかは
    /// 呼び手が決める)。 残した区間は写さない。
    ///
    /// 1. 頭から、 全部が繋いだ・書いた区間で、 entry の時刻の最大が min(t, 確定の線) 以下の区間を数える (捨てる区間)
    /// 2. 捨てる区間の中の identity ごとの最新の entry を土台にする (前の土台に重ねる)。 新しい始まり = 捨てた entry の時刻の最大
    /// 3. 土台の file を置く (一時の名前 → fsync → 付け替え: ここが確定)。 読みに新しい境・土台・始まりを見せる
    /// 4. 前の境を見ていた読み手 (`quiesce` = 掴んだ読み手が居なくなるのを待つ) と繋ぐ係 (lock) が居なくなってから、 区間の map を
    ///    外して file を消す
    ///
    /// 書き手は止めない (書き手は末尾の区間にしか書かない)。 落ちた時: 付け替えの前なら前のまま、 後なら開く時に境より前の区間の
    /// file を消す。
    pub fn drop_before(&self, t: u64, quiesce: impl FnOnce()) -> io::Result<Option<DropReport>> {
        if self.readonly {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "hist: readonly"));
        }
        let t0 = std::time::Instant::now();
        let limit = t.min(self.settled());
        self.trim_block.store(0, Ordering::Release);
        self.catch_up();
        let linked = self.linked_upto.load(Ordering::Acquire);
        let cur = self.trim_state();
        let b0 = cur.map_or(0, |c| c.boundary >> self.shift);
        let mut h = self.horizon();
        // identity ごとの捨てる中の最新: 鎖の順 ((時刻, peer, 位置)。 sync しない列の peer は 0)
        type ChainKey = (u64, u64, u64);
        let mut latest: HashMap<u32, (ChainKey, BaseRec), std::hash::BuildHasherDefault<U64Hash>> = HashMap::default();
        let mut k = b0;
        let mut dropped_entries = 0u64;
        while (k + 1) << self.shift <= linked {
            let lo = k << self.shift;
            let hi = lo + (1 << self.shift);
            let mut sec_max = 0u64;
            let mut recs: Vec<(u64, u64, BaseRec)> = Vec::new();
            // 係が entry を書き換える間に読まないよう、 繋ぐ lock の下で 4096 件ずつ
            let mut i = lo;
            while i < hi {
                let stop = hi.min(i + 4096);
                let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
                while i < stop {
                    if let Some(e) = self.valid(i)
                        && e.flags & flag::VOID == 0
                    {
                        sec_max = sec_max.max(e.time);
                        recs.push((i, e.order, BaseRec { eid: e.eid, fd: fd_of(e.flags, e.depth), time: e.time, value: e.value }));
                    }
                    i += 1;
                }
            }
            if sec_max > limit {
                // 次に捨て直すのは、 線がこの区間の最大へ届いてから (`trim_due`)
                self.trim_block.store(sec_max, Ordering::Release);
                break;
            }
            dropped_entries += recs.len() as u64;
            for (pos, peer, r) in recs {
                let key = (r.time, peer, pos);
                match latest.get(&r.eid) {
                    Some(&(lk, _)) if lk >= key => {}
                    _ => {
                        latest.insert(r.eid, (key, r));
                    }
                }
            }
            h = h.max(sec_max);
            k += 1;
        }
        if k == b0 {
            return Ok(None);
        }
        let scan_ms = t0.elapsed().as_secs_f64() * 1e3;
        // 前の土台に重ねる。 値の無い土台 (外した / 消した) は持たない (読みは値なしで同じ)
        let mut base: Vec<BaseRec> = cur.map(|c| c.base.iter().filter(|b| !latest.contains_key(&b.eid)).copied().collect()).unwrap_or_default();
        base.extend(latest.into_values().map(|(_, r)| r).filter(|r| r.value != ABSENT));
        base.sort_unstable_by_key(|b| b.eid);
        let next = Trimmed { boundary: k << self.shift, horizon: h, base };
        let base_bytes = next.store(&self.dir, self.hid, || {
            #[cfg(feature = "crashsim")]
            self.test_abort_point(1);
        })?;
        #[cfg(feature = "crashsim")]
        self.test_abort_point(2);
        let bases = next.base.len() as u64;
        // 見せる: 始まりを先に上げる (新しい境を見た読みは、 読んだ後に始まりを見直して新しい始まりを見る: 始まりより前の時点を
        // 「値なし」 と答えない)。 境・土台は 1 つの物で入れ替える (読み手は 1 回の読みの間 1 つを掴む)。 入れ替えは繋ぐ lock の下
        // (繋ぐ側・繋ぎ直しが 1 回の lock の間に境の動くのを見ない)
        self.horizon.fetch_max(h, Ordering::AcqRel);
        self.settled.fetch_max(h, Ordering::AcqRel);
        #[cfg(test)]
        if let Some(f) = self.test_drop_mid.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
            f(self);
        }
        let old = {
            let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
            // lock の外で作っている値の索引を捨てさせる (走査が境の動く前後を混ぜる / 土台が違う: レビュー 2 回目 C2)
            self.deck_gen.fetch_add(1, Ordering::SeqCst);
            self.trim.swap(Box::into_raw(Box::new(next)), Ordering::AcqRel)
        };
        self.trimmed.store(true, Ordering::Release);
        let t1 = std::time::Instant::now();
        // 前の境を見ていた読み手が居なくなるのを待ち、 繋ぐ係を止めてから区間を外す
        quiesce();
        let wait_ms = t1.elapsed().as_secs_f64() * 1e3;
        // 区間の pointer を外すのは繋ぐ lock の下 (係が掴んでいない時)。 map を外して file を消すのは lock の外 (32 MB の munmap と
        // unlink は数十 ms: その間読み手の末尾の繋ぎを待たせない。 pointer を外した後は誰も届かない)
        let mut gone: Vec<(u64, Box<Sec>)> = Vec::new();
        {
            let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
            for s in b0..k {
                let c = &self.secs[sec_index(s)];
                let p = c.load(Ordering::Acquire);
                if p != 0 && unsafe { (*(p as *const Sec)).k } == s {
                    c.store(0, Ordering::Release);
                    gone.push((s, unsafe { Box::from_raw(p as *mut Sec) }));
                }
            }
        }
        if !old.is_null() {
            self.retired_trims.lock().unwrap_or_else(|p| p.into_inner()).push(old as usize);
        }
        let mut freed = 0u64;
        for (s, m) in gone {
            drop(m);
            let path = section_path(&self.dir, self.hid, s);
            freed += allocated(&path);
            let _ = remove_released(&path);
            #[cfg(feature = "crashsim")]
            self.test_abort_point(3);
        }
        // 区間の file の無い番号 (作る前に捨てた) は無い: 区間は書いた所までしか作らない
        // 値の行集合は捨てた区間に合わせて古い差分を最初の束に畳み (始まり以後の答えは同じ)、 log を書き直す (並びの大きさ。 履歴全体を
        // なめない)
        {
            let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
            let kmin = self.e_kmin.load(Ordering::Relaxed);
            self.load_all_lazy();
            for d in self.edecks.write().unwrap_or_else(|p| p.into_inner()).values_mut() {
                d.compact(h, kmin);
            }
            let l = self.linked_upto.load(Ordering::Acquire);
            self.rewrite_decks(l)?;
        }
        // heads の差分が捨てた区間の entry を指さないように土台を置き直す
        self.rebase_heads()?;
        Ok(Some(DropReport {
            starts_at: h,
            sections: k - b0,
            entries: dropped_entries,
            bases,
            bytes_freed: freed,
            bytes_written: base_bytes,
            scan_ms,
            wait_ms,
            total_ms: t0.elapsed().as_secs_f64() * 1e3,
        }))
    }

    /// 全部の valid な entry の数 (VOID を除く) と、 時刻の分からない entry の数 (試験・測り用)。
    pub fn counts(&self) -> (u64, u64) {
        self.drain();
        let (mut n, mut obs) = (0, 0);
        for idx in self.boundary()..self.len() {
            if let Some(e) = self.valid(idx)
                && e.flags & flag::VOID == 0
            {
                n += 1;
                if e.flags & flag::OBSERVED != 0 {
                    obs += 1;
                }
            }
        }
        (n, obs)
    }
}

/// [`HistCol::drop_before`] の報告。
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct DropReport {
    /// 新しい履歴の始まり (捨てた entry の時刻の最大)
    pub starts_at: u64,
    /// 捨てた区間の数と entry の数
    pub sections: u64,
    pub entries: u64,
    /// 土台の数 (値のある identity)
    pub bases: u64,
    /// 返った disk (割り当てた block) と、 書いた量 (土台の file)
    pub bytes_freed: u64,
    pub bytes_written: u64,
    /// 捨てる区間をなめた時間、 読み手を待った時間、 全部
    pub scan_ms: f64,
    pub wait_ms: f64,
    pub total_ms: f64,
}

fn change(e: &Entry) -> Change {
    Change {
        time: e.time,
        value: (e.value != ABSENT).then_some(e.value),
        seq: e.depth,
        observed: e.flags & flag::OBSERVED != 0,
        deleted: e.flags & flag::DELETE != 0,
        base: e.flags & flag::BASE != 0,
    }
}

/// engine の持つ履歴の列の集まり。 宣言の無い engine は `any` の読み 1 回で抜ける (表も作らない)。
pub struct Histories {
    any: AtomicBool,
    /// 紐の番号 → 列 (宣言の無い engine では作らない)
    table: OnceLock<Box<[AtomicPtr<HistCol>]>>,
    /// 持ち主 (engine が閉じるまで落とさない: 書き手が掴んだ参照を生かす)
    owned: Mutex<Vec<Arc<HistCol>>>,
    /// きれいに閉じなかった後に開いた: WAL の再生の後に cell と突き合わせる (`Engine::settle_history_at_open`)
    pub repair: AtomicBool,
    /// WAL の再生が当てている、 自分の record の行 (世代 | 場所)。 無ければ [`NO_ROW`]。 場所の世代は後の住人の物でありうるので、 履歴は
    /// この行の変更として足す (前の住人の削除を、 今の住人の履歴に足さない)
    pub replay_row: AtomicU32,
    /// 紐ごとの読み手の印 (古い区間を外す前に、 前の境を見ていた読み手が居なくなるのを待つ)。 宣言した紐だけ作り、 落とさない
    pins: OnceLock<Box<[OnceLock<Box<PinSet>>]>>,
    /// 古い区間を捨てるのは 1 本ずつ
    pub trim_lock: Mutex<()>,
    /// 宣言・外し・宣言を断る設定 (語の回収・replica) を 1 つずつ (レビュー B5: 並ぶと外しの 「宣言なし」 が宣言を上書きした)
    pub decl_lock: Mutex<()>,
    /// 開けなかった / 条件に合わない宣言 (紐, 始まり): 宣言は `tables` に書き続け、 読みは `Unavailable` (レビュー B1 / B3)
    held: Mutex<Vec<(u16, u64)>>,
    /// 外している途中の紐 (`u32::MAX` = なし): `tables` に書く宣言から除く (宣言を書けてから列を外す。 書けなければ何も変えない)
    pub dropping: AtomicU32,
    /// Leaf の本文の置き場 (`hist/NNNN.leaf/`) のうち、 中の名前が全部 disk に届いている紐 (本文を足すのもこの lock の下で 1 つずつ、
    /// `Engine::archive_leaf`)
    pub leaf_dirs_synced: Mutex<std::collections::BTreeSet<u16>>,
    /// 試験用 (crashsim): 宣言 (`tables`) の書き込みを失敗させる
    #[cfg(feature = "crashsim")]
    pub test_fail_decls: AtomicBool,
    /// 試験用 (crashsim): file の version を戻す書き込みを失敗させる
    #[cfg(feature = "crashsim")]
    pub test_fail_unstamp: AtomicBool,
    /// 試験用: 外しが 「残りなし」 を見た後・印を倒す前に呼ぶ
    #[cfg(test)]
    test_remove_mid: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// sync する DB: 場所を使い回した、 他の peer の消えた行 ([`GoneRows`])
    gone: Mutex<GoneRows>,
    /// sync する DB: 2 人以上が別々に消した行の、 削除の時刻の全部 ([`DeleteTimes`])
    dels: Mutex<DeleteTimes>,
    /// 2 つの表の書き出し ([`Histories::gone_sync`]) を 1 本ずつ (足す側は待たない)
    gone_sync_lock: Mutex<()>,
}

/// sync する DB の列の履歴: 2 人以上が別々に消した行の、 受けた削除の時刻の全部 (行の identity (書き手の peer, 書き手の番号) → 削除の
/// HLC の並び)。 削除の版数 (tombstone) は一番新しい削除だけなので、 一番古い削除が届いた時にその行の宣言した列のどれにも値が無かった
/// (作成より先に削除が届いた行も) と、 その時刻が残らなかった。 削除より前の書き込みが後で届いた時に、 一番古い削除で線を引き、
/// 足りない削除の entry を足す (`Engine::hist_note_unapplied`)。
///
/// 受信の削除ごとに、 その削除とそれまでに知っていた削除 (行の削除の版数 / 退避表 / 使い回した行の表) を足す。 memory には 1 件の行も
/// 置き (同じ行への削除が並んで届いた時に、 互いの前を見落とさない)、 file に書くのは 2 件以上になった行だけ (1 件なら削除の版数と同じ:
/// 落ちた後も削除の版数から戻る)。 全 peer が受け取り済みの線が一番新しい削除を越えたら忘れる (その後に届く書き込みは線以下か、 どの
/// 削除よりも後 = どちらも入らない。 その後に届く新しい削除は、 前の削除の版数を一番古い削除の代わりに足す: 線以下の時刻なので答えは
/// 同じ)。
///
/// 置き場は `hist/dels.log` (列の履歴を宣言した sync する DB だけ): 1 件 32 B (行の peer u32 / 行の番号 u32 / 削除の peer u32 /
/// logical u32 / wall u64 / 0 u32 / check u32) を足すだけ (write、 fsync は本体の書き出しで)。 忘れた時は書き直す。
#[derive(Default)]
pub struct DeleteTimes {
    /// 行 → (削除の HLC, file に書いたか) を HLC の順に
    map: HashMap<(u32, u32), Vec<(enchudb_oplog::Hlc, bool)>>,
    path: Option<PathBuf>,
    /// fsync していない件がある
    unsynced: bool,
    // 末尾が壊れているか追記に失敗したら、次の同期でメモリの表から全体を書き直す。
    needs_rewrite: bool,
}

fn del_record(key: (u32, u32), d: enchudb_oplog::Hlc) -> [u8; GONE_REC] {
    let mut b = [0u8; GONE_REC];
    b[0..4].copy_from_slice(&key.0.to_le_bytes());
    b[4..8].copy_from_slice(&key.1.to_le_bytes());
    b[8..12].copy_from_slice(&d.peer.to_le_bytes());
    b[12..16].copy_from_slice(&d.logical.to_le_bytes());
    b[16..24].copy_from_slice(&d.wall.to_le_bytes());
    let c = gone_check(&b);
    b[28..32].copy_from_slice(&c.to_le_bytes());
    b
}

impl DeleteTimes {
    /// 行 `key` に削除 `ds` (0 は飛ばす) を足し、 2 件以上になった行の書いていない件を返す (file に足す分)。
    fn absorb(&mut self, key: (u32, u32), ds: &[enchudb_oplog::Hlc], from_file: bool) -> Vec<enchudb_oplog::Hlc> {
        let v = self.map.entry(key).or_default();
        for &d in ds {
            if d == enchudb_oplog::Hlc::ZERO {
                continue;
            }
            match v.binary_search_by(|x| x.0.cmp(&d)) {
                Ok(i) => v[i].1 |= from_file,
                Err(i) => v.insert(i, (d, from_file)),
            }
        }
        if v.len() < 2 || from_file {
            return Vec::new();
        }
        v.iter_mut().filter(|x| !x.1).map(|x| {
            x.1 = true;
            x.0
        }).collect()
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn append(&mut self, key: (u32, u32), ds: &[enchudb_oplog::Hlc]) -> io::Result<()> {
        use std::io::Write;
        let Some(p) = &self.path else { return Ok(()) };
        let mut b = Vec::with_capacity(ds.len() * GONE_REC);
        for &d in ds {
            b.extend_from_slice(&del_record(key, d));
        }
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(p)?;
        f.write_all(&b)?;
        self.unsynced = true;
        Ok(())
    }

    #[cfg(target_arch = "wasm32")]
    fn append(&mut self, _key: (u32, u32), _ds: &[enchudb_oplog::Hlc]) -> io::Result<()> {
        Ok(())
    }

    fn rewrite(&mut self) -> io::Result<()> {
        let Some(p) = self.path.clone() else { return Ok(()) };
        let mut b = Vec::new();
        // 2 件目が書きかけなら、ログから読めた 1 件目は最新の削除より古いことがある。
        // 再起動後も最初の削除で線を引けるように、読み戻した 1 件も残す。
        let mut keys: Vec<_> = self.map.iter()
            .filter(|(_, v)| v.len() >= 2 || v.first().is_some_and(|x| x.1))
            .collect();
        keys.sort_unstable_by_key(|x| *x.0);
        for (&k, v) in keys {
            for &(d, _) in v {
                b.extend_from_slice(&del_record(k, d));
            }
        }
        write_atomic_parts(&p, &[&b])?;
        for v in self.map.values_mut() {
            if v.len() >= 2 {
                v.iter_mut().for_each(|x| x.1 = true);
            }
        }
        self.needs_rewrite = false;
        self.unsynced = false;
        Ok(())
    }
}

/// sync する DB の列の履歴: 場所を使い回した、 他の peer の消えた行の identity (相手の peer, 相手の番号) → この DB の行の番号
/// (世代 | 場所) と削除の版数。 削除より前の書き込みが削除の後に届いた時に、 消えた行の鎖を引く (写像は使い回す時に外れ、 退避表
/// (`foreign_tombs`) は削除の版数しか持たない)。 使い回す時に足し (`Engine::prepare_reuse`)、 全 peer が受け取り済みの線が削除を
/// 越えたら忘れる (その削除より前の書き込みはもう履歴に入らない)。
///
/// 置き場は `hist/gone.log` (列の履歴を宣言した sync する DB だけ): 1 件 32 B (相手の peer u32 / 相手の番号 u32 / 行の番号 u32 /
/// 削除の HLC の peer u32 / wall u64 / logical u32 / check u32) を足すだけ (write、 fsync は書き出しで)。 忘れた時は書き直す。
#[derive(Default)]
pub struct GoneRows {
    map: HashMap<(u32, u32), (u32, enchudb_oplog::Hlc)>,
    path: Option<PathBuf>,
    /// fsync していない件がある
    unsynced: bool,
    // 末尾が壊れているか追記に失敗したら、次の同期でメモリの表から全体を書き直す。
    needs_rewrite: bool,
}

const GONE_REC: usize = 32;

fn gone_check(b: &[u8]) -> u32 {
    (sum64(&b[..28]) as u32) | 1
}

fn gone_record(key: (u32, u32), row: u32, tomb: enchudb_oplog::Hlc) -> [u8; GONE_REC] {
    let mut b = [0u8; GONE_REC];
    b[0..4].copy_from_slice(&key.0.to_le_bytes());
    b[4..8].copy_from_slice(&key.1.to_le_bytes());
    b[8..12].copy_from_slice(&row.to_le_bytes());
    b[12..16].copy_from_slice(&tomb.peer.to_le_bytes());
    b[16..24].copy_from_slice(&tomb.wall.to_le_bytes());
    b[24..28].copy_from_slice(&tomb.logical.to_le_bytes());
    let c = gone_check(&b);
    b[28..32].copy_from_slice(&c.to_le_bytes());
    b
}

impl GoneRows {
    fn absorb(&mut self, key: (u32, u32), row: u32, tomb: enchudb_oplog::Hlc) -> bool {
        match self.map.get(&key) {
            Some(&(r, t)) if r == row && t >= tomb => false,
            _ => {
                self.map.insert(key, (row, tomb));
                true
            }
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn append(&mut self, rec: &[u8]) -> io::Result<()> {
        use std::io::Write;
        let Some(p) = &self.path else { return Ok(()) };
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(p)?;
        f.write_all(rec)?;
        self.unsynced = true;
        Ok(())
    }

    #[cfg(target_arch = "wasm32")]
    fn append(&mut self, _rec: &[u8]) -> io::Result<()> {
        Ok(())
    }

    fn rewrite(&mut self) -> io::Result<()> {
        let Some(p) = self.path.clone() else { return Ok(()) };
        let mut b = Vec::with_capacity(self.map.len() * GONE_REC);
        let mut keys: Vec<_> = self.map.iter().map(|(&k, &v)| (k, v)).collect();
        keys.sort_unstable_by_key(|x| x.0);
        for (k, (row, t)) in keys {
            b.extend_from_slice(&gone_record(k, row, t));
        }
        write_atomic_parts(&p, &[&b])?;
        self.needs_rewrite = false;
        self.unsynced = false;
        Ok(())
    }
}

/// 紐 1 本の読み手の印: 世代 (入れ替えるたびに 1 つ進む) の偶奇ごとの数 (thread ごとの line に分ける)。
struct PinSet {
    epoch: AtomicU32,
    n: [Box<[Pad<AtomicU32>]>; 2],
}

impl PinSet {
    fn new() -> Self {
        let mk = || (0..STRIPES).map(|_| Pad(AtomicU32::new(0))).collect::<Box<[_]>>();
        PinSet { epoch: AtomicU32::new(0), n: [mk(), mk()] }
    }
}

/// 読み手が掴んだ列 ([`Histories::pin`])。 持つ間、 古い区間を捨てる側はその区間を外さない。
pub struct HistPin<'a> {
    col: &'a HistCol,
    n: &'a AtomicU32,
}

impl std::ops::Deref for HistPin<'_> {
    type Target = HistCol;
    #[inline]
    fn deref(&self) -> &HistCol {
        self.col
    }
}

impl Drop for HistPin<'_> {
    #[inline]
    fn drop(&mut self) {
        self.n.fetch_sub(1, Ordering::Release);
    }
}

impl Drop for Histories {
    fn drop(&mut self) {
        for c in self.owned.lock().unwrap_or_else(|p| p.into_inner()).iter() {
            Self::stop_linker(c);
        }
    }
}

impl Default for Histories {
    fn default() -> Self {
        Histories {
            any: AtomicBool::new(false),
            table: OnceLock::new(),
            owned: Mutex::new(Vec::new()),
            repair: AtomicBool::new(false),
            replay_row: AtomicU32::new(NO_ROW),
            pins: OnceLock::new(),
            trim_lock: Mutex::new(()),
            decl_lock: Mutex::new(()),
            held: Mutex::new(Vec::new()),
            dropping: AtomicU32::new(u32::MAX),
            leaf_dirs_synced: Mutex::new(std::collections::BTreeSet::new()),
            #[cfg(feature = "crashsim")]
            test_fail_decls: AtomicBool::new(false),
            #[cfg(feature = "crashsim")]
            test_fail_unstamp: AtomicBool::new(false),
            #[cfg(test)]
            test_remove_mid: Mutex::new(None),
            gone: Mutex::new(GoneRows::default()),
            dels: Mutex::new(DeleteTimes::default()),
            gone_sync_lock: Mutex::new(()),
        }
    }
}

// 書き手だけが呼ぶ。未完の末尾を残して追記すると、次の open がその先の正常な記録も読めなくなる。
fn read_history_log(path: &Path) -> io::Result<(Vec<u8>, bool)> {
    let mut bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((Vec::new(), false)),
        Err(e) => return Err(e),
    };
    // 長さだけが先に届くと、末尾の数件がまとめて 0 になる。0.41.1 と同じく先頭から読めた分を使う。
    let valid = bytes.chunks_exact(GONE_REC)
        .take_while(|rec| u32::from_le_bytes(rec[28..32].try_into().unwrap()) == gone_check(rec))
        .count() * GONE_REC;
    let torn = valid != bytes.len();
    if torn {
        eprintln!("warning: history: {}: ignoring {} bytes from offset {valid}; will rewrite on sync",
            path.display(), bytes.len() - valid);
        bytes.truncate(valid);
    }
    Ok((bytes, torn))
}

impl Histories {
    /// 既存の呼び出しとの互換用。DB を開く経路は try_gone_attach で読み取りエラーを呼び手に返す。
    pub fn gone_attach(&self, dir: &Path) {
        if let Err(e) = self.try_gone_attach(dir) {
            eprintln!("warning: history: cannot attach history logs ({e})");
        }
    }

    /// 両方のログが読めてから登録する。片方の失敗で次の attach を飛ばさない。
    pub(crate) fn try_gone_attach(&self, dir: &Path) -> io::Result<()> {
        let mut g = self.gone.lock().unwrap_or_else(|p| p.into_inner());
        if g.path.is_some() {
            return Ok(());
        }
        let mut d = self.dels.lock().unwrap_or_else(|p| p.into_inner());
        let gone = dir.join("hist").join("gone.log");
        let dels = dir.join("hist").join("dels.log");
        let mut rows = GoneRows::default();
        let (records, torn) = read_history_log(&gone)?;
        rows.needs_rewrite = torn;
        for rec in records.chunks_exact(GONE_REC) {
            let u = |o: usize| u32::from_le_bytes(rec[o..o + 4].try_into().unwrap());
            let tomb = enchudb_oplog::Hlc { wall: u64::from_le_bytes(rec[16..24].try_into().unwrap()), logical: u(24), peer: u(12) };
            rows.absorb((u(0), u(4)), u(8), tomb);
        }
        drop(records);
        let (records, torn) = read_history_log(&dels)?;
        d.needs_rewrite = torn;
        for rec in records.chunks_exact(GONE_REC) {
            let u = |o: usize| u32::from_le_bytes(rec[o..o + 4].try_into().unwrap());
            let del = enchudb_oplog::Hlc { wall: u64::from_le_bytes(rec[16..24].try_into().unwrap()), logical: u(12), peer: u(8) };
            d.absorb((u(0), u(4)), &[del], true);
        }
        rows.path = Some(gone);
        *g = rows;
        d.path = Some(dels);
        Ok(())
    }

    /// 消えた行の表と削除の時刻の表の file を消す (宣言を全部外した時)。
    pub fn gone_detach(&self) {
        let mut g = self.gone.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(p) = g.path.take() {
            let _ = std::fs::remove_file(p);
        }
        *g = GoneRows::default();
        drop(g);
        let mut d = self.dels.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(p) = d.path.take() {
            let _ = std::fs::remove_file(p);
        }
        *d = DeleteTimes::default();
    }

    /// 行 `key` (書き手の peer, 書き手の番号) に届いた削除 `del` と、 それまでに知っていた削除 `known` (行の削除の版数など、 0 = なし)
    /// を足す ([`DeleteTimes`])。 列の履歴を宣言した sync する DB の受信の削除から。
    pub fn del_note(&self, key: (u32, u32), del: enchudb_oplog::Hlc, known: enchudb_oplog::Hlc) {
        let mut d = self.dels.lock().unwrap_or_else(|p| p.into_inner());
        if d.path.is_none() {
            return; // 宣言の無い間 (attach の前)
        }
        let new = d.absorb(key, &[known, del], false);
        if !new.is_empty()
            && !d.needs_rewrite
            && let Err(e) = d.append(key, &new)
        {
            d.needs_rewrite = true;
            eprintln!("warning: history: cannot record a delete time ({e}); a write between two deletes of a row may enter its history");
        }
    }

    /// 行 `key` の、 知っている削除の全部 (HLC の順。 1 件の行は memory にある間だけ)。
    pub fn del_times(&self, key: (u32, u32)) -> Vec<enchudb_oplog::Hlc> {
        let d = self.dels.lock().unwrap_or_else(|p| p.into_inner());
        d.map.get(&key).map(|v| v.iter().map(|x| x.0).collect()).unwrap_or_default()
    }

    /// 他の peer の消えた行 `key` (相手の peer, 相手の番号) は、 この DB の行 `row` (世代 | 場所)、 削除の版数 `tomb`。
    pub fn gone_note(&self, key: (u32, u32), row: u32, tomb: enchudb_oplog::Hlc) {
        let mut g = self.gone.lock().unwrap_or_else(|p| p.into_inner());
        if g.absorb(key, row, tomb)
            && !g.needs_rewrite
            && let Err(e) = g.append(&gone_record(key, row, tomb))
        {
            g.needs_rewrite = true;
            eprintln!("warning: history: cannot record a removed row ({e}); a write older than its delete may not reach its history");
        }
    }

    /// 他の peer の消えた行 `key` の (行の番号, 削除の版数)。
    pub fn gone_of(&self, key: (u32, u32)) -> Option<(u32, enchudb_oplog::Hlc)> {
        let g = self.gone.lock().unwrap_or_else(|p| p.into_inner());
        if g.map.is_empty() {
            return None;
        }
        g.map.get(&key).copied()
    }

    /// 削除の時刻 (詰めた時刻) が `line` 以下の消えた行を忘れる (その削除より前の書き込みは、 もう履歴に入らない)。
    pub fn gone_forget_upto(&self, line: u64) {
        let mut g = self.gone.lock().unwrap_or_else(|p| p.into_inner());
        let n = g.map.len();
        g.map.retain(|_, (_, t)| pack(*t) > line);
        if g.map.len() != n
            && let Err(e) = g.rewrite()
        {
            eprintln!("warning: history: cannot rewrite the removed rows ({e})");
        }
        drop(g);
        // 削除の時刻: 一番新しい削除が線以下の行を忘れる (その後に届く書き込みは線以下か、 どの削除よりも後)
        let mut d = self.dels.lock().unwrap_or_else(|p| p.into_inner());
        let mut written = false;
        d.map.retain(|_, v| {
            let keep = v.last().is_some_and(|x| pack(x.0) > line);
            written |= !keep && v.iter().any(|x| x.1);
            keep
        });
        if written && let Err(e) = d.rewrite() {
            eprintln!("warning: history: cannot rewrite the delete times ({e})");
        }
    }

    /// 書き出し: 消えた行の表と削除の時刻の表の足した件を fsync する。 本体の書き出しが tomb.seg の前 (使い回しの門を閉じた後、 0 にした
    /// tomb.seg・生きている印より先) と最後に呼ぶ。 通常の追記では表の lock は fsync の間持たない (使い回しを待たせない): 印を下ろしてから書き出し、
    /// 失敗したら印を戻す。 印を下ろした後に足した件は印を立て直す (次の書き出しで届く)。 書き出す側は 1 本ずつ (`gone_sync_lock`):
    /// 並んだ書き出し (consumer の周期と `oplog_sync` の呼び手) の後の方が、 前の方の下ろした印を見て fsync の済む前に返らない。
    /// 未完の末尾や追記の失敗から戻す時だけ、表の lock を持ったまま全体を書き直して同期する。
    pub fn gone_sync(&self) -> io::Result<()> {
        let _one = self.gone_sync_lock.lock().unwrap_or_else(|p| p.into_inner());
        fn sync_one(path: Option<PathBuf>) -> io::Result<()> {
            let Some(p) = path else { return Ok(()) };
            let f = std::fs::OpenOptions::new().append(true).open(&p)?;
            f.sync_data()?;
            #[cfg(all(feature = "crashsim", unix))]
            enchudb_oplog::crashsim::file_synced(&p);
            Ok(())
        }
        let take = |unsynced: &mut bool, path: &Option<PathBuf>| -> Option<Option<PathBuf>> {
            if !*unsynced {
                return None;
            }
            *unsynced = false;
            Some(path.clone())
        };
        let gone = {
            let mut g = self.gone.lock().unwrap_or_else(|p| p.into_inner());
            if g.needs_rewrite {
                g.rewrite()?;
            }
            let GoneRows { unsynced, path, .. } = &mut *g;
            take(unsynced, path)
        };
        if let Some(p) = gone
            && let Err(e) = sync_one(p)
        {
            self.gone.lock().unwrap_or_else(|p| p.into_inner()).unsynced = true;
            return Err(e);
        }
        let dels = {
            let mut d = self.dels.lock().unwrap_or_else(|p| p.into_inner());
            if d.needs_rewrite {
                d.rewrite()?;
            }
            let DeleteTimes { unsynced, path, .. } = &mut *d;
            take(unsynced, path)
        };
        if let Some(p) = dels
            && let Err(e) = sync_one(p)
        {
            self.dels.lock().unwrap_or_else(|p| p.into_inner()).unsynced = true;
            return Err(e);
        }
        Ok(())
    }

    #[inline(always)]
    pub fn get(&self, hid: usize) -> Option<&HistCol> {
        if !self.any.load(Ordering::Acquire) {
            return None;
        }
        self.get_slow(hid)
    }

    #[cold]
    fn get_slow(&self, hid: usize) -> Option<&HistCol> {
        let p = self.table.get()?.get(hid)?.load(Ordering::Acquire);
        // SAFETY: `owned` が engine の寿命の間 Arc を持つ
        (!p.is_null()).then(|| unsafe { &*p })
    }

    pub fn any(&self) -> bool {
        self.any.load(Ordering::Acquire)
    }

    /// 持ち越す宣言を足す (開けなかった / 条件に合わない)。
    pub fn hold(&self, hid: u16, horizon: u64) {
        let mut h = self.held.lock().unwrap_or_else(|p| p.into_inner());
        if !h.iter().any(|&(x, _)| x == hid) {
            h.push((hid, horizon));
        }
    }

    /// 持ち越している宣言 (紐の番号の順)。
    pub fn held(&self) -> Vec<(u16, u64)> {
        let mut h = self.held.lock().unwrap_or_else(|p| p.into_inner()).clone();
        h.sort_unstable();
        h
    }

    pub fn is_held(&self, hid: usize) -> bool {
        self.held.lock().unwrap_or_else(|p| p.into_inner()).iter().any(|&(x, _)| usize::from(x) == hid)
    }

    /// 持ち越した宣言を外す。 外したら true。
    pub fn unhold(&self, hid: usize) -> bool {
        let mut h = self.held.lock().unwrap_or_else(|p| p.into_inner());
        let n = h.len();
        h.retain(|&(x, _)| usize::from(x) != hid);
        h.len() != n
    }

    /// 宣言が 1 つでもある (持ち越しを含む: file の version と `tables` の `HIS1` を決める)。
    pub fn any_declared(&self) -> bool {
        self.any() || !self.held.lock().unwrap_or_else(|p| p.into_inner()).is_empty()
    }

    /// 読み手 (と WAL の無い書き手) の掴み方: 列を掴む間、 古い区間を捨てる側はその区間を外さない (`quiesce`)。 世代を読み → 世代の数を上げ → 世代を読み直し、
    /// 変わっていれば下げてやり直す。 変わっていなければ、 入れ替えた側はこの数を見てから前の列を捨てる。
    ///
    /// WAL の無い書き手は書き込みのたびに通る (宣言した列は掴む): 書き込みの道の中に畳む (前は `#[cold]` の別の関数で、 宣言の
    /// ある DB の書き込みのたびに呼んでいた)。
    #[inline]
    pub fn pin(&self, hid: usize) -> Option<HistPin<'_>> {
        if !self.any.load(Ordering::Acquire) {
            return None;
        }
        let ps = self.pins.get()?.get(hid)?.get()?;
        let t = self.table.get()?;
        let s = stripe();
        loop {
            let g = ps.epoch.load(Ordering::SeqCst);
            let n = &ps.n[(g & 1) as usize][s];
            n.fetch_add(1, Ordering::SeqCst);
            if ps.epoch.load(Ordering::SeqCst) == g {
                let p = t.get(hid)?.load(Ordering::SeqCst);
                if p.is_null() {
                    n.fetch_sub(1, Ordering::Release);
                    return None;
                }
                // SAFETY: 列は `owned` が engine の寿命の間持つ。 掴む間は区間も外さない (`quiesce`)
                return Some(HistPin { col: unsafe { &*p }, n });
            }
            n.fetch_sub(1, Ordering::Release);
        }
    }

    /// 紐 `hid` の列を掴んでいた読み手が居なくなるのを待つ: 世代を進め、 前の世代の数が 0 になるまで待つ (古い区間を外す前。 世代を
    /// 進めた後に掴んだ読み手は新しい境を見る)。
    pub fn quiesce(&self, hid: usize) {
        let Some(ps) = self.pins.get().and_then(|p| p.get(hid)).and_then(|p| p.get()) else { return };
        let parity = (ps.epoch.fetch_add(1, Ordering::SeqCst) & 1) as usize;
        while ps.n[parity].iter().any(|c| c.load(Ordering::SeqCst) != 0) {
            std::thread::sleep(std::time::Duration::from_micros(50));
        }
    }

    /// 切り分け用: 係を止める / 動かす、 周期 (µs) と動き出す遅れ (件) を変える。
    pub fn tune_linker(&self, hid: usize, run: bool, period_us: Option<u64>, start: Option<u64>) {
        let Some(a) = self.owned.lock().unwrap_or_else(|p| p.into_inner()).iter().rev().find(|c| c.hid as usize == hid).cloned() else {
            return;
        };
        if let Some(p) = period_us {
            a.linker_period_us.store(p, Ordering::Relaxed);
        }
        if let Some(s) = start {
            a.linker_start.store(s, Ordering::Relaxed);
        }
        if run && !a.readonly {
            Self::start_linker(&a);
        } else if !run {
            Self::stop_linker(&a);
        }
    }

    fn start_linker(a: &Arc<HistCol>) {
        let mut g = a.linker.lock().unwrap_or_else(|p| p.into_inner());
        if g.is_some() {
            return;
        }
        a.linker_stop.store(false, Ordering::Release);
        let c = a.clone();
        *g = std::thread::Builder::new()
            .name("enchudb-hist-link".into())
            .spawn(move || {
                while !c.linker_stop.load(Ordering::Acquire) {
                    if c.catch_up_behind(c.linker_start.load(Ordering::Relaxed), LINKER_GAP, false) == 0 {
                        std::thread::sleep(std::time::Duration::from_micros(c.linker_period_us.load(Ordering::Relaxed)));
                    }
                }
            })
            .ok();
    }

    fn stop_linker(a: &HistCol) {
        a.linker_stop.store(true, Ordering::Release);
        if let Some(h) = a.linker.lock().unwrap_or_else(|p| p.into_inner()).take() {
            let _ = h.join();
        }
    }

    pub fn insert(&self, col: HistCol) -> &HistCol {
        let hid = col.hid as usize;
        let a = Arc::new(col);
        // 書き手で開いた列は裏の係を動かす (readonly は entry を書かない)
        if !a.readonly {
            Self::start_linker(&a);
        }
        let p = Arc::as_ptr(&a) as *mut HistCol;
        // 表と 「宣言あり」 の印は持ち主の lock の下で変える (外しの 「宣言なし」 と並んで上書きされないように: レビュー B5)
        let mut owned = self.owned.lock().unwrap_or_else(|p| p.into_inner());
        owned.push(a);
        let ps = self.pins.get_or_init(|| (0..=u16::MAX as usize).map(|_| OnceLock::new()).collect());
        ps[hid].get_or_init(|| Box::new(PinSet::new()));
        let t = self.table.get_or_init(|| (0..=u16::MAX as usize).map(|_| AtomicPtr::new(std::ptr::null_mut())).collect());
        t[hid].store(p, Ordering::Release);
        self.any.store(true, Ordering::Release);
        drop(owned);
        unsafe { &*p }
    }

    pub fn remove(&self, hid: usize) -> bool {
        let Some(t) = self.table.get() else { return false };
        // 表と 「宣言あり」 の印は持ち主の lock の下で変える (前は lock の外で 「残りなし」 を見てから印を倒し、 間に入った宣言の印を
        // 上書きした: その列の書き込みが履歴に入らない。 レビュー B5)
        let owned = self.owned.lock().unwrap_or_else(|p| p.into_inner());
        let was = t[hid].swap(std::ptr::null_mut(), Ordering::AcqRel);
        if was.is_null() {
            return false;
        }
        // 外した列の係を止める (持ち主の Arc は engine が閉じるまで残る)
        if let Some(c) = owned.iter().find(|c| std::ptr::eq(Arc::as_ptr(c), was)) {
            Self::stop_linker(c);
        }
        let left = owned.iter().any(|c| !t[c.hid as usize].load(Ordering::Acquire).is_null());
        #[cfg(test)]
        if let Some(f) = self.test_remove_mid.lock().unwrap().take() {
            f();
        }
        if !left {
            self.any.store(false, Ordering::Release);
        }
        true
    }

    /// 宣言した紐の番号 (番号の順)。
    pub fn declared(&self) -> Vec<u16> {
        let Some(t) = self.table.get() else { return Vec::new() };
        self.owned
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|c| c.hid)
            .filter(|&h| !t[h as usize].load(Ordering::Acquire).is_null())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// 宣言した列を全部。
    pub fn cols(&self) -> Vec<HistPin<'_>> {
        self.declared().into_iter().filter_map(|h| self.pin(h as usize)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("enchu_hist_unit_{}_{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    /// 書き終わりを待っている間に、 別の者がその場所を穴として繋ぎ越えても (控えも捨てられる) 待ち続けない。
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn a_waiting_linker_notices_a_hole_someone_else_passed() {
        let d = tmp("passed-hole");
        let c = std::sync::Arc::new(HistCol::create(&d, 1, 10, 64).unwrap());
        c.note_raw(0, 0, Some(1), 11, 0).unwrap();
        let idx = c.len.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = std::sync::mpsc::channel();
        let waiting = c.clone();
        std::thread::spawn(move || {
            waiting.catch_up();
            let _ = tx.send(());
        });
        // 書きかけの手前まで繋いで待ちに入った
        while c.linked_upto() < idx {
            std::thread::yield_now();
        }
        assert!(rx.recv_timeout(std::time::Duration::from_millis(50)).is_err(), "前提: 待っている");
        {
            // 穴の控えを見せずに、 控えて繋ぎ越えた後の形にする
            let _one = c.apply_lock.lock().unwrap();
            c.linked_upto.store(idx + 1, Ordering::Release);
        }
        rx.recv_timeout(std::time::Duration::from_secs(10)).expect("繋ぎ越えた場所を待ち続けた");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn a_later_collision_with_a_legacy_last_tick_is_not_guessed() {
        let d = tmp("legacy-last-tick");
        let t = (4 << 20) - 1;
        {
            let c = HistCol::create(&d, 1, 10, 64).unwrap();
            c.set_sync(true);
            // 旧版の形式。時刻と peer はあるが、logical の上位が落ちているか分からない。
            c.note_ordered(4, 4, Some(1), t, 0, 7).unwrap();
            c.note_ordered(5, 5, Some(2), t, 0, 3).unwrap();
            c.persist_heads().unwrap();
            c.put_meta_u64(H_ORDER_THROUGH, 0);
            c.meta.flush_all().unwrap();
        }
        {
            let c = HistCol::open(&d, 1, 64, false).unwrap();
            c.set_sync(true);
            c.restore_sync_order(|eid| eid).unwrap();
            c.finish_open(|eid| eid).unwrap();
            assert!(!c.ambiguous_order());
            assert_eq!(c.value_at(4, 4, t).unwrap().value, Some(1));
            c.note_raw_by(6, 6, Some(1), t, 0, 8).unwrap();
            assert!(!c.ambiguous_order());
            c.note_raw_by(4, 4, Some(3), t, 0, 9).unwrap();
            assert!(c.ambiguous_order());
            c.persist_heads().unwrap();
        }
        for readonly in [true, false] {
            let c = HistCol::open(&d, 1, 64, readonly).unwrap();
            c.set_sync(true);
            c.restore_sync_order(|eid| eid).unwrap();
            assert!(c.ambiguous_order());
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// #1093: 届いた削除を繋ぐ前に落ちた列は、 開く時に削除の後ろへ書き込みが並ぶ。 その identity を控え、 外すと最初の削除より後の
    /// 書き込みだけが消える (2 つの削除の間の物も)。 外すまでは何も変えない (行が消えているかは engine が決める)。 場所のもっと前の住人と
    /// 次の住人は残る。
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn writes_after_the_first_delete_are_noted_while_opening_and_dropped_on_request() {
        // 場所 4 の住人: 20 (消えた) → 4 (後の書き込みの後に削除が 2 つ届いた) → 36 (今の住人)。 場所は番号の下位 4 bit
        let slot_of = |e: u32| e & 15;
        for residents in [1, 3] {
            let d = tmp("after_first_delete");
            {
                let c = HistCol::create(&d, 1, 10, 64).unwrap();
                c.set_sync(true);
                if residents == 3 {
                    c.note_ordered(4, 20, Some(7), 30, 0, 3).unwrap();
                    c.note_ordered(4, 20, None, 40, flag::DELETE, 3).unwrap();
                }
                for (v, t) in [(3, 78), (4, 123), (5, 150)] {
                    c.note_ordered(4, 4, Some(v), t, 0, 3).unwrap();
                }
                c.catch_up();
                c.persist_heads().unwrap();
                assert!(c.take_suspects().is_empty());
                // 繋ぐ前に落ちた entry
                c.note_ordered(4, 4, None, 82, flag::DELETE, 5).unwrap();
                c.note_ordered(4, 4, None, 200, flag::DELETE, 7).unwrap();
                if residents == 3 {
                    c.note_ordered(4, 36, Some(9), 400, 0, 3).unwrap();
                }
                c.flush_sections(true).unwrap();
            }
            let c = HistCol::open(&d, 1, 64, false).unwrap();
            c.set_sync(true);
            c.finish_open(slot_of).unwrap();
            let times = |eid: u32| c.identity_entries(4, eid).iter().map(|x| x.0).collect::<Vec<_>>();
            assert_eq!(times(4), [200, 150, 123, 82, 78], "行が消えていると決まるまで外さない");
            assert_eq!(c.take_suspects(), [(4, 4)]);
            c.drop_writes_after_delete(4, 4).unwrap();
            assert_eq!(times(4), [200, 82, 78]);
            assert!(c.pull_at_e(4, 130).unwrap().is_empty() && c.pull_at_e(5, 160).unwrap().is_empty());
            assert_eq!(c.value_at(4, 4, 81).unwrap().value, Some(3));
            if residents == 3 {
                assert_eq!((times(20), times(36)), (vec![40, 30], vec![400]), "場所の他の住人");
                c.drop_writes_after_delete(4, 20).unwrap();
                assert_eq!((times(20), times(4), times(36)), (vec![40, 30], vec![200, 82, 78], vec![400]));
            }
            drop(c);
            let _ = std::fs::remove_dir_all(&d);
        }
    }

    /// #1093: もう在る削除が届き直したら、 その後ろに足し直された書き込みを外す。 場所のもっと前の住人は残る。
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn a_delete_that_arrives_again_drops_the_writes_added_after_it() {
        let d = tmp("delete_again");
        let c = HistCol::create(&d, 1, 10, 64).unwrap();
        c.set_sync(true);
        c.note_ordered(4, 20, Some(7), 30, 0, 3).unwrap();
        c.note_ordered(4, 20, None, 40, flag::DELETE, 3).unwrap();
        c.note_ordered(4, 4, Some(3), 78, 0, 3).unwrap();
        c.note_ordered(4, 4, None, 82, flag::DELETE, 5).unwrap();
        c.note_ordered(4, 4, Some(4), 123, 0, 2).unwrap();
        let times = |eid: u32| c.identity_entries(4, eid).iter().map(|x| x.0).collect::<Vec<_>>();
        assert_eq!(times(4), [123, 82, 78]);
        assert_eq!(c.pull_at_e(4, 130).unwrap(), vec![4]);
        for _ in 0..2 {
            c.note_ordered(4, 4, None, 82, flag::DELETE, 5).unwrap();
            assert_eq!(times(4), [82, 78]);
            assert!(c.pull_at_e(4, 130).unwrap().is_empty());
        }
        // 前の住人になった後の外し
        c.note_ordered(4, 4, Some(4), 124, 0, 2).unwrap();
        c.note_ordered(4, 36, Some(9), 400, 0, 3).unwrap();
        c.note_ordered(4, 4, None, 82, flag::DELETE | flag::PEND, 5).unwrap();
        assert_eq!((times(20), times(4), times(36)), (vec![40, 30], vec![82, 78], vec![400]));
        drop(c);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// #1138: 開く時の突き合わせが足した entry の順は、 旧版の寄せた変更を直す見直しに当たっても (書き出す前に落ちた後・旧版の entry の
    /// 残る列) 変わらない。 同じ時刻の、 peer の小さい書き込みは前、 大きい書き込みは後ろに並ぶ。
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn settled_changes_keep_their_place_when_the_order_is_checked_again() {
        let d = tmp("settled_order");
        {
            let c = HistCol::create(&d, 1, 10, 64).unwrap();
            c.set_sync(true);
            c.note_ordered(4, 4, Some(1), 20, 0, 3).unwrap();
            c.note_settled(4, 4, Some(2), 30, flag::OBSERVED, 5).unwrap();
            c.note_settled(5, 5, Some(9), 30, flag::OBSERVED, 0).unwrap(); // 書き手の分からない entry
            c.persist_heads().unwrap();
            c.put_meta_u64(H_ORDER_THROUGH, 0);
            c.meta.flush_all().unwrap();
        }
        {
            let ro = HistCol::open(&d, 1, 64, true).unwrap();
            ro.set_sync(true);
            ro.restore_sync_order(|_| panic!("直す物が無いのに繋ぎ直した")).unwrap();
            assert!(!ro.heads_stale());
        }
        let c = HistCol::open(&d, 1, 64, false).unwrap();
        c.set_sync(true);
        c.restore_sync_order(|_| panic!("直す物が無いのに繋ぎ直した")).unwrap();
        c.finish_open(|e| e).unwrap();
        c.note_ordered(4, 4, Some(3), 30, 0, 4).unwrap();
        assert_eq!(c.value_at(4, 4, 30).unwrap().value, Some(2), "負けた書き込みが後ろに並んだ");
        assert_eq!(c.pull_at_e(2, 30).unwrap(), vec![4]);
        c.note_ordered(4, 4, Some(4), 30, 0, 6).unwrap();
        assert_eq!(c.value_at(4, 4, 30).unwrap().value, Some(4), "勝った書き込みが前に並んだ");
        assert_eq!(c.identity_entries(4, 4).iter().map(|x| x.1).collect::<Vec<_>>(), [6, 5, 4, 3]);
        drop(c);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn delayed_changes_keep_their_authors_and_recover_both_indexes() {
        for interrupted in [false, true] {
            let d = tmp("old_delayed");
            {
                let c = HistCol::create(&d, 1, 10, 64).unwrap();
                c.set_sync(true);
                // 0.42 の形。違う時刻から 11 に寄せた 2 件が peer の順で逆になり、索引にも載っている。
                for (v, peer) in [(1, 7), (2, 3)] {
                    c.note_raw_by(4, 4, Some(v), 11, flag::OBSERVED, peer).unwrap();
                }
                c.drain();
                assert_eq!(c.value_at(4, 4, 11).unwrap().value, Some(1));
                assert_eq!(c.pull_at_e(1, 11).unwrap(), vec![4]);
                assert!(c.pull_at_e(2, 11).unwrap().is_empty());
                c.persist_heads().unwrap();
                if interrupted {
                    // 順序欄は直したが、古い鎖と索引が残っている状態。
                    c.put_meta_u64(H_ORDER_THROUGH, u64::MAX);
                    for i in 0..2 {
                        let e = c.valid(i).unwrap();
                        c.write_body(i, &Entry { order: 0, ..e }, e.order as u32);
                    }
                    c.flush_sections(true).unwrap();
                } else {
                    c.put_meta_u64(H_ORDER_THROUGH, 0);
                }
                c.meta.flush_all().unwrap();
            }
            {
                let ro = HistCol::open(&d, 1, 64, true).unwrap();
                ro.set_sync(true);
                ro.restore_sync_order(|e| e).unwrap();
                assert!(ro.heads_stale());
            }
            let verify = |c: &HistCol| {
                assert!(!c.heads_stale());
                assert_eq!(c.history(4, 4).iter().map(|x| x.value).collect::<Vec<_>>(), [Some(1), Some(2)]);
                assert_eq!(c.identity_entries(4, 4).iter().map(|x| x.1).collect::<Vec<_>>(), [3, 7]);
                assert_eq!(c.value_at(4, 4, 11).unwrap().value, Some(2));
                assert_eq!(c.pull_at_e(2, 11).unwrap(), vec![4]);
                assert!(c.pull_at_e(1, 11).unwrap().is_empty());
            };
            {
                let c = HistCol::open(&d, 1, 64, false).unwrap();
                c.set_sync(true);
                c.restore_sync_order(|e| e).unwrap();
                c.finish_open(|e| e).unwrap();
                verify(&c);
                c.advance_line(12);
                c.note_raw_by(4, 4, Some(3), 10, 0, 9).unwrap();
                c.note_raw_by(4, 4, Some(4), 13, 0, 1).unwrap();
                c.persist_heads().unwrap();
            }
            let c = HistCol::open(&d, 1, 64, true).unwrap();
            c.set_sync(true);
            c.restore_sync_order(|_| panic!("readonly must not relink")).unwrap();
            assert!(!c.heads_stale());
            assert_eq!(c.identity_entries(4, 4).iter().map(|x| x.1).collect::<Vec<_>>(), [1, 9, 3, 7]);
            assert_eq!(c.value_at(4, 4, 11).unwrap().value, Some(2));
            assert_eq!(c.value_at(4, 4, 13).unwrap().value, Some(4));
            assert_eq!(c.pull_at_e(4, 13).unwrap(), vec![4]);
            drop(c);
            let _ = std::fs::remove_dir_all(&d);
        }
    }

    #[test]
    fn heads_keep_their_full_length_and_zero_fill_unused_slots() {
        let d = tmp("padded_heads");
        let path = head_path(&d, 1);
        let chunk = CHUNK_SLOTS as u32;
        for last in [0, chunk - 1, chunk, 2 * chunk + 123] {
            let c = HistCol::create(&d, 1, 10, 4 * chunk).unwrap();
            c.note_raw(last, last, Some(42), 11, 0).unwrap();
            c.drain();
            // 直前の試みが残した中身が 0 埋めの範囲に見えないこと。
            std::fs::write(crate::db_files::tmp_path_for(&path), vec![0xaa; HEADS_HEADER + 3 * CHUNK_BYTES]).unwrap();
            c.persist_heads().unwrap();
            let bytes = std::fs::read(&path).unwrap();
            assert_eq!(bytes.len(), HEADS_HEADER + (last / chunk + 1) as usize * CHUNK_BYTES);
            let pos = HEADS_HEADER + last as usize * HEAD;
            assert!(bytes[HEADS_HEADER..pos].iter().all(|&b| b == 0));
            assert!(bytes[pos + HEAD..].iter().all(|&b| b == 0));
            drop(c);
            let ro = HistCol::open(&d, 1, 4 * chunk, true).unwrap();
            assert!(ro.heads_loaded());
            assert_eq!(ro.value_at(last, last, 11).unwrap().value, Some(42));
            drop(ro);
            HistCol::remove_files(&d, 1);
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 列が素直な模型と同じ答えを返す: 書き込み 15 万回 (場所の使い回し・消すを混ぜる)。 係の代わりに時々繋ぎ (末尾の長さを変える)、
    /// 半分書いた所で値の半分を 1 つずつ、 残りをまとめて見る (以後は係が差分の並びと控えを保つ)。 控えの間隔の下限 K は小さく
    /// (控えの道を何度も通す)。
    #[test]
    fn answers_like_a_model() {
        let d = tmp("model");
        let c = HistCol::create(&d, 1, 10, 4096).unwrap();
        c.set_e_kmin(64);
        // 模型: identity → [(時刻, 値)] (時刻の順)
        let mut model: HashMap<u32, Vec<(u64, Option<u64>)>> = HashMap::new();
        let mut gens = vec![0u32; 2000];
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let mut t = 100u64;
        let mut times = Vec::new();
        let step = |x: &mut u64| {
            *x ^= *x << 13;
            *x ^= *x >> 7;
            *x ^= *x << 17;
            *x
        };
        for i in 0..150_000u32 {
            let slot = (step(&mut x) % 2000) as u32;
            let r = step(&mut x) % 20;
            t += 1;
            let eid = (gens[slot as usize] << 20) | slot;
            let new = if r == 0 { None } else { Some(step(&mut x) % 8) };
            c.note_raw(slot, eid, new, t, 0).unwrap();
            if step(&mut x) % 97 == 0 {
                c.catch_up();
            }
            model.entry(eid).or_default().push((t, new));
            if r == 0 && step(&mut x) % 2 == 0 {
                gens[slot as usize] += 1; // 消えて使い回す
            }
            if i % 4999 == 0 {
                times.push(t);
            }
            if i == 75_000 {
                for v in 0..4u64 {
                    c.pull_at_e(v, t).unwrap();
                }
                assert_eq!(c.observe_e(&[7, 4, 5, 6, 4, 0]), 4);
            }
        }
        let at = |eid: u32, tt: u64| -> Option<u64> { model.get(&eid).and_then(|w| w.iter().rev().find(|(wt, _)| *wt <= tt)).and_then(|(_, v)| *v) };
        for &tt in &times {
            for v in 0..8u64 {
                let mut got = c.pull_at_e(v, tt).unwrap();
                got.sort_unstable();
                let mut want: Vec<u32> = model.keys().copied().filter(|&e| at(e, tt) == Some(v)).collect();
                want.sort_unstable();
                assert_eq!(got, want, "pull_at t={tt} v={v}");
            }
            for s in (0..2000u32).step_by(37) {
                for g in 0..=gens[s as usize] {
                    let e = (g << 20) | s;
                    assert_eq!(c.value_at(s, e, tt).unwrap().value, at(e, tt), "value_at s={s} g={g} t={tt}");
                }
            }
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 値ごとの並び: 差分が時刻の順でなく届く (控えより前に入る) 時も、 時点ごとの束が素直に数えた物と同じ。
    #[test]
    fn edeck_out_of_order_diffs() {
        let mut x = 0x1234_5678_9ABC_DEF0u64;
        let mut step = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for round in 0..20 {
            let mut d = EDeck::default();
            let mut all: Vec<Diff> = Vec::new();
            let mut inside = std::collections::HashSet::new();
            for i in 0..3000u32 {
                let eid = (step() % 200) as u32;
                // 時刻はおおむね増えるが、 時々 (1/8) かなり前の時刻で届く
                let time = if step() % 8 == 0 { u64::from(i).saturating_sub(step() % 500) } else { u64::from(i) };
                let inn = !inside.contains(&eid);
                if inn {
                    inside.insert(eid);
                } else {
                    inside.remove(&eid);
                }
                let df = Diff { time, idx_in: (u64::from(i) << 1) | u64::from(inn), eid, peer: 0 };
                all.push(df);
                d.push(df, 4 + round);
            }
            // 素直に: (時刻, 位置) の順に当てる
            let mut sorted = all.clone();
            sorted.sort_unstable_by_key(Diff::key);
            for t in (0..3000u64).step_by(37) {
                let mut want = std::collections::HashSet::new();
                for y in sorted.iter().take_while(|y| y.time <= t) {
                    if y.idx_in & 1 == 1 {
                        want.insert(y.eid);
                    } else {
                        want.remove(&y.eid);
                    }
                }
                let mut want: Vec<u32> = want.into_iter().collect();
                want.sort_unstable();
                let mut got = d.members_upto(d.diffs.partition_point(|y| y.time <= t));
                got.sort_unstable();
                assert_eq!(got, want, "round {round} t {t}");
            }
            // 並べてから作った物も同じ控え・答え
            let e = EDeck::from_sorted(sorted.clone(), 4 + round);
            for t in (0..3000u64).step_by(53) {
                let mut a = d.members_upto(d.diffs.partition_point(|y| y.time <= t));
                let mut b = e.members_upto(e.diffs.partition_point(|y| y.time <= t));
                a.sort_unstable();
                b.sort_unstable();
                assert_eq!(a, b, "from_sorted round {round} t {t}");
            }
        }
    }

    /// 最初の並び: 走査の後・lock の前に係が繋いだ entry も並びに入る。
    #[test]
    fn edeck_observe_picks_up_links_during_scan() {
        let d = tmp("e_observe_mid");
        let c = HistCol::create(&d.join("a"), 1, 10, 4096).unwrap();
        let mut t = 100u64;
        let mut cell = vec![None::<u64>; 50];
        for i in 0..4000u32 {
            let slot = i % 50;
            let v = u64::from(i / 50 % 3);
            t += 1;
            c.note_raw(slot, slot, Some(v), t, 0).unwrap();
            cell[slot as usize] = Some(v);
            if i == 2000 {
                c.catch_up(); // 前半だけ繋ぐ: 後半は並びを作る途中で係が繋ぐ
            }
        }
        c.test_link_mid.store(true, Ordering::Relaxed);
        assert_eq!(c.observe_e(&[0, 1, 2]), 3);
        c.test_link_mid.store(false, Ordering::Relaxed);
        for v in 0..3u64 {
            let mut got = c.pull_at_e(v, t).unwrap();
            got.sort_unstable();
            let want: Vec<u32> = (0..50u32).filter(|&s| cell[s as usize] == Some(v)).collect();
            assert_eq!(got, want, "value {v}");
        }
    }

    /// 係と読み手は場所を取ってまだ書いていない entry の手前で止まり、 書き終えたら続きから位置の順に繋ぐ。 時間が経っても飛ばさない
    /// (前は 200 ms で飛ばし、 後で書かれた entry が繋がれないまま残った: レビュー A4)。 読み手は書き終わるのを待ってから答える。
    #[test]
    fn linking_waits_for_an_unwritten_entry() {
        let d = tmp("unwritten");
        let c = std::sync::Arc::new(HistCol::create(&d, 1, 10, 4096).unwrap());
        c.note_raw(1, 1, Some(1), 20, 0).unwrap();
        let hole = c.alloc().unwrap(); // 場所を取って、 まだ書いていない書き手
        c.note_raw(2, 2, Some(5), 22, 0).unwrap();
        c.catch_up_behind(0, 0, false);
        assert_eq!(c.linked_upto.load(Ordering::Acquire), hole, "書き終わっていない entry の手前で止まる");
        std::thread::sleep(std::time::Duration::from_millis(300));
        c.catch_up_behind(0, 0, false);
        assert_eq!(c.linked_upto.load(Ordering::Acquire), hole, "時間が経っても書きかけを飛ばさない");
        let (ready, wait) = std::sync::mpsc::channel();
        let w = {
            let c = c.clone();
            std::thread::spawn(move || {
                let before = wait.recv_timeout(std::time::Duration::from_secs(10));
                std::thread::sleep(std::time::Duration::from_millis(100));
                c.write(hole, &Entry { flags: flag::VALID | flag::LAZY, depth: 0, eid: 1, prev: NONE, jump: 1, time: 21, value: 2, order: 0 });
                before.unwrap();
            })
        };
        // 時点を控えた 20 までの照合を終えた読み手は、次の書き込みを待たずに読める。
        assert_eq!(c.value_linked(1, 1, 20).unwrap().value, Some(1));
        assert_eq!(c.count_linked(1, 20).unwrap(), 1);
        assert_eq!(c.pull_linked(1, 20).unwrap(), vec![1]);
        ready.send(()).unwrap();
        // 読み手は書き終わるのを待つ
        assert_eq!(c.value_at(1, 1, 21).unwrap().value, Some(2), "後で書かれた entry も繋がる");
        w.join().unwrap();
        assert_eq!(c.linked_upto.load(Ordering::Acquire), c.len());
        assert_eq!(c.value_at(1, 1, 20).unwrap().value, Some(1));
        assert_eq!(c.value_at(2, 2, 22).unwrap().value, Some(5));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 場所を取った後に区間の file を作れなかった書き込みは穴として控え、 繋ぐ側は穴だけを飛ばす (待ち続けない)。 後の書き込みは繋がる。
    #[test]
    fn a_failed_allocation_leaves_a_hole_that_linking_skips() {
        let d = tmp("hole");
        let c = HistCol::create_with(&d, 1, 10, 4096, 4).unwrap();
        for i in 0..16u64 {
            c.note_raw(1, 1, Some(i), 20 + i, 0).unwrap();
        }
        // 区間 1 の file の名前に dir を置く: 区間を作れない (disk の上の失敗)
        let blocker = section_path(&d, 1, 1);
        std::fs::create_dir_all(&blocker).unwrap();
        assert!(c.note_raw(1, 1, Some(100), 40, 0).is_err(), "前提: 区間を作れない");
        std::fs::remove_dir_all(&blocker).unwrap();
        c.note_raw(1, 1, Some(101), 41, 0).unwrap();
        let t0 = std::time::Instant::now();
        c.catch_up();
        assert!(t0.elapsed() < std::time::Duration::from_millis(100), "穴で待った");
        assert_eq!(c.linked_upto.load(Ordering::Acquire), c.len());
        assert_eq!(c.value_at(1, 1, 41).unwrap().value, Some(101));
        assert_eq!(c.value_at(1, 1, 40).unwrap().value, Some(15));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 1 identity の変更が 2^24 回を越えても答えが合う (深さは前は 24 bit で、 2^24 回目が深さ 0 の entry になり、 時点の読みと
    /// 回の読みが前の住人と取り違えた: レビュー A3)。
    #[test]
    fn more_than_2_pow_24_changes_of_one_row() {
        let d = tmp("deep");
        let c = HistCol::create(&d, 1, 10, 16).unwrap();
        let n = (1u64 << 24) + 6;
        // 前の住人 (場所 3 の世代 0) を置いてから、 世代 1 に n 回書く
        c.note_raw(3, 3, Some(7), 11, 0).unwrap();
        let y = (1 << 20) | 3;
        for i in 0..n {
            c.note_raw(3, y, Some(i % 1000 + 1), 20 + i, 0).unwrap();
            if i % 65536 == 0 {
                c.catch_up();
            }
        }
        c.catch_up();
        for i in [0u64, 1, (1 << 24) - 1, 1 << 24, (1 << 24) + 1, n - 1] {
            assert_eq!(c.value_at(3, y, 20 + i).unwrap().value, Some(i % 1000 + 1), "{i} 回目の時点");
            let ch = c.at_seq(3, y, i).unwrap();
            assert_eq!((ch.time, ch.value), (20 + i, Some(i % 1000 + 1)), "{i} 回目");
        }
        assert_eq!(c.value_at(3, 3, 12).unwrap().value, Some(7), "前の住人");
        assert_eq!(c.value_at(3, y, 15).unwrap().value, None);
        drop(c);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 位置が 2^32 を越えても書けて読める (前は位置が u32 で、 2^32 件で履歴が止まった: レビュー A2)。 2^32 件を書くのは disk も時間も
    /// 試験に入らないので、 その前を全部捨てた形 (境 = 2^32 − 16) から始める。 閉じて開いても同じ。
    #[test]
    fn positions_past_2_pow_32() {
        let d = tmp("wide");
        let start = (1u64 << 32) - 16;
        {
            let c = HistCol::create_with(&d, 1, 10, 64, 4).unwrap();
            let t = Trimmed { boundary: start, horizon: 10, base: Vec::new() };
            t.store(&d, 1, || {}).unwrap();
            c.trim.store(Box::into_raw(Box::new(t)), Ordering::Release);
            c.len.store(start, Ordering::Release);
            c.linked_upto.store(start, Ordering::Release);
            c.write_header(start);
            c.rebase().unwrap();
            for i in 0..100u64 {
                c.note_raw((i % 5) as u32, (i % 5) as u32, Some(i), 20 + i, 0).unwrap();
            }
            c.catch_up();
            assert!(c.len() > 1 << 32);
            for s in 0..5u32 {
                let h = c.history(s, s);
                assert_eq!(h.len(), 20, "row {s}");
                assert_eq!(h.last().unwrap().value, Some(95 + u64::from(s)));
                assert_eq!(c.value_at(s, s, 20 + 50 + u64::from(s)).unwrap().value, Some(50 + u64::from(s)));
            }
            c.persist_heads().unwrap();
        }
        let c = HistCol::open(&d, 1, 64, false).unwrap();
        c.finish_open(|e| e).unwrap();
        assert!(c.heads_loaded(), "heads を戻せた");
        for s in 0..5u32 {
            assert_eq!(c.history(s, s).len(), 20);
            assert_eq!(c.value_at(s, s, 20 + 50 + u64::from(s)).unwrap().value, Some(50 + u64::from(s)));
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// heads は予約の外の場所も持つ (前は OS が大きな予約を断ると枠の 4 倍だけを予約し、 その外の場所の entry は鎖に入らずに読めな
    /// かった: レビュー A1)。 address space を 8 GiB に絞った子 process で (前の形は 128 GiB の予約を断られる)。
    #[cfg(target_os = "linux")]
    #[test]
    fn heads_beyond_a_refused_reservation() {
        if std::env::var_os("HIST_RLIMIT_CHILD").is_none() {
            let out = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["history::tests::heads_beyond_a_refused_reservation", "--exact", "--test-threads=1"])
                .env("HIST_RLIMIT_CHILD", "1")
                .output()
                .unwrap();
            assert!(out.status.success(), "child: {}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
            assert!(String::from_utf8_lossy(&out.stdout).contains("1 passed"), "child did not run the test");
            return;
        }
        let lim = libc::rlimit { rlim_cur: 8 << 30, rlim_max: 8 << 30 };
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_AS, &lim) }, 0);
        let d = tmp("rlimit");
        {
            let c = HistCol::create(&d, 1, 10, 16).unwrap();
            for (k, slot) in [1u32, 70_000, 5_000_000, u32::MAX].into_iter().enumerate() {
                let k = k as u64;
                c.note_raw(slot, slot, Some(k + 1), 20 + k, 0).unwrap();
            }
            c.catch_up();
            assert!(!c.heads_stale());
            for (k, slot) in [1u32, 70_000, 5_000_000, u32::MAX].into_iter().enumerate() {
                assert_eq!(c.value_at(slot, slot, 30).unwrap().value, Some(k as u64 + 1), "slot {slot}");
            }
            c.write_out(false).unwrap();
        }
        let c = HistCol::open(&d, 1, 16, false).unwrap();
        c.finish_open(|e| e).unwrap();
        assert_eq!(c.value_at(5_000_000, 5_000_000, 30).unwrap().value, Some(3));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// heads の塊を作れずに繋げなかった entry は stale を立て、 書き出しは heads の file を置かない (次に開く時に全部を繋ぎ直して
    /// その entry が読める)。 塊の mmap を address space の上限で断らせる子 process で (レビュー A1 の後半)。
    #[cfg(target_os = "linux")]
    #[test]
    fn a_link_that_cannot_make_a_heads_chunk_is_relinked_at_open() {
        if std::env::var_os("HIST_LINKFAIL_CHILD").is_none() {
            let out = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["history::tests::a_link_that_cannot_make_a_heads_chunk_is_relinked_at_open", "--exact", "--test-threads=1"])
                .env("HIST_LINKFAIL_CHILD", "1")
                .output()
                .unwrap();
            assert!(out.status.success(), "child: {}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
            assert!(String::from_utf8_lossy(&out.stdout).contains("1 passed"), "child did not run the test");
            return;
        }
        fn vm_bytes() -> u64 {
            let s = std::fs::read_to_string("/proc/self/status").unwrap();
            let l = s.lines().find(|l| l.starts_with("VmSize:")).unwrap();
            l.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() * 1024
        }
        let d = tmp("linkfail");
        {
            let c = HistCol::create(&d, 1, 10, 16).unwrap();
            c.note_raw(1, 1, Some(1), 20, 0).unwrap();
            c.catch_up();
            // 塊 (3 MiB) を作れない上限 (今の大きさ + 1 MiB)。 上の上限は変えない (後で戻す)
            let mut old = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
            assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_AS, &mut old) }, 0);
            let lim = libc::rlimit { rlim_cur: vm_bytes() + (1 << 20), rlim_max: old.rlim_max };
            assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_AS, &lim) }, 0);
            c.note_raw(5_000_000, 5_000_000, Some(7), 21, 0).unwrap();
            c.catch_up();
            assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_AS, &old) }, 0);
            assert!(c.heads_stale());
            c.persist_heads().unwrap();
        }
        let c = HistCol::open(&d, 1, 16, false).unwrap();
        c.finish_open(|e| e).unwrap();
        assert!(!c.heads_stale());
        assert_eq!(c.value_at(5_000_000, 5_000_000, 30).unwrap().value, Some(7));
        assert_eq!(c.value_at(1, 1, 30).unwrap().value, Some(1));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 開く時の全部の繋ぎ直しが途中で失敗したら stale を立てる (heads は空にした後の途中。 前は stale にならず、 きれいに閉じると
    /// その heads を置いた: レビュー 2 回目 C4)。 塊の mmap を address space の上限で断らせる子 process で。
    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_relink_at_open_is_stale() {
        if std::env::var_os("HIST_RELINKFAIL_CHILD").is_none() {
            let out = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["history::tests::a_failed_relink_at_open_is_stale", "--exact", "--test-threads=1"])
                .env("HIST_RELINKFAIL_CHILD", "1")
                .output()
                .unwrap();
            assert!(out.status.success(), "child: {}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
            assert!(String::from_utf8_lossy(&out.stdout).contains("1 passed"), "child did not run the test");
            return;
        }
        fn vm_bytes() -> u64 {
            let s = std::fs::read_to_string("/proc/self/status").unwrap();
            let l = s.lines().find(|l| l.starts_with("VmSize:")).unwrap();
            l.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() * 1024
        }
        let d = tmp("relinkfail");
        {
            let c = HistCol::create(&d, 1, 10, 16).unwrap();
            c.note_raw(1, 1, Some(1), 20, 0).unwrap();
            c.note_raw(5_000_000, 5_000_000, Some(7), 21, 0).unwrap();
            c.catch_up();
            c.write_out(false).unwrap();
            // 書き出しの後の entry (heads の差分の log に無い = 開いた時に塊の無い場所)
            c.note_raw(9_000_000, 9_000_000, Some(9), 22, 0).unwrap();
            c.catch_up();
            c.flush_sections(true).unwrap();
            // 落ちた: heads の file を置かない
        }
        {
            let c = HistCol::open(&d, 1, 16, false).unwrap();
            let mut old = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
            assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_AS, &mut old) }, 0);
            let lim = libc::rlimit { rlim_cur: vm_bytes() + (1 << 20), rlim_max: old.rlim_max };
            assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_AS, &lim) }, 0);
            let r = c.relink(|e| e);
            assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_AS, &old) }, 0);
            assert!(r.is_err(), "前提: 繋ぎ直しが塊を作れずに失敗した");
            assert!(c.heads_stale());
            c.persist_heads().unwrap();
        }
        let c = HistCol::open(&d, 1, 16, false).unwrap();
        c.finish_open(|e| e).unwrap();
        assert_eq!(c.value_at(9_000_000, 9_000_000, 30).unwrap().value, Some(9));
        assert_eq!(c.value_at(5_000_000, 5_000_000, 30).unwrap().value, Some(7));
        assert_eq!(c.value_at(1, 1, 30).unwrap().value, Some(1));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 書き手の列を作る: 場所 0 の identity 0 に時刻 100, 101, ... で値 1, 2, ... を `n` 回 (区間 16 件)。
    pub(super) fn filled(tag: &str, n: u64) -> (PathBuf, HistCol) {
        let d = tmp(tag);
        let c = HistCol::create_with(&d, 1, 10, 64, 4).unwrap();
        for i in 0..n {
            c.note_raw(0, 0, Some(i + 1), 100 + i, 0).unwrap();
        }
        c.catch_up();
        (d, c)
    }

    /// 古い区間を捨てる時は始まりを上げてから境を入れ替える: 間に読んだ時点 (前の始まり以後・新しい始まりより前) は `TooOld`
    /// (前は境を先に入れ替え、 その間の読みが 「値なし」 を返した: レビュー A5)。
    #[test]
    fn drop_raises_the_start_before_the_boundary_moves() {
        let (d, c) = filled("drop_order", 40);
        let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
        {
            let seen = seen.clone();
            *c.test_drop_mid.lock().unwrap() = Some(Box::new(move |c: &HistCol| {
                seen.lock().unwrap().push(c.value_at(0, 0, 105));
            }));
        }
        let r = c.drop_before(120, || {}).unwrap().expect("dropped");
        assert!(r.starts_at > 105);
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(seen[0].is_err(), "間の読みが答えた: {:?}", seen[0]);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 読みの始まりを確かめた後に古い区間を捨てても、 読んだ後に始まりを確かめ直して `TooOld` にする (新しい境で読むと捨てた時点を
    /// 「値なし」 と答える)。
    #[test]
    fn a_read_overtaken_by_a_drop_answers_too_old() {
        let (d, c) = filled("read_overtaken", 40);
        *c.test_read_mid.lock().unwrap() = Some(Box::new(|c: &HistCol| {
            c.drop_before(120, || {}).unwrap().expect("dropped");
        }));
        let r = c.value_at(0, 0, 105);
        assert!(r.is_err(), "捨てた時点に答えた: {r:?}");
        assert_eq!(c.value_at(0, 0, 139).unwrap().value, Some(40));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 古い区間を 2 回捨てても、 1 回目の `Trimmed` は列を落とすまで放さない (掴まずに境を読む thread が前の物を読みうる: レビュー
    /// 2 回目 C7)。 drop の数は process 全体なので、 この列の前後の差で見る (他の試験と並ぶと増えうるので 「減らない」 ではなく
    /// 「前の物を読める」 を見る)。
    #[test]
    fn a_replaced_trim_stays_until_the_column_is_dropped() {
        let (d, c) = filled("c7", 48);
        c.drop_before(115, || {}).unwrap().expect("dropped 1");
        let first = c.trim.load(Ordering::Acquire) as usize;
        c.drop_before(131, || {}).unwrap().expect("dropped 2");
        assert_ne!(c.trim.load(Ordering::Acquire) as usize, first, "前提: 入れ替えた");
        assert!(c.retired_trims.lock().unwrap().contains(&first), "前の Trimmed を放した");
        // 前の物はまだ読める (境は 1 回目の物)
        let b = unsafe { (*(first as *const Trimmed)).boundary };
        assert_eq!(b, 16);
        let before = TRIMMED_DROPS.load(Ordering::Relaxed);
        drop(c);
        assert!(TRIMMED_DROPS.load(Ordering::Relaxed) >= before + 2, "列を落とした時に放していない");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// readonly の列 (別の process と同じ: entry の file の map を通して見る) は、 書き手が場所の鎖を繋ぎ直す間は読みを返さず、 終わった
    /// 後の鎖を読む (前は書き手の process の中の数しか見ず、 書き換え途中の鎖を読んだ: レビュー 2 回目 C5)。
    #[test]
    fn a_readonly_reader_waits_for_a_relink_in_the_writer() {
        let (d, c) = filled("c5", 10);
        c.persist_heads().unwrap();
        let ro = std::sync::Arc::new(HistCol::open(&d, 1, 64, true).unwrap());
        assert_eq!(ro.value_at(0, 0, 200).unwrap().value, Some(10), "前提: readonly で読める");
        let done = std::sync::Arc::new(AtomicBool::new(false));
        let early = std::sync::Arc::new(AtomicBool::new(false));
        let answer = std::sync::Arc::new(Mutex::new(None));
        {
            let (ro, done, early, answer) = (ro.clone(), done.clone(), early.clone(), answer.clone());
            let once = AtomicBool::new(true);
            *c.test_relink_mid.lock().unwrap() = Some(Box::new(move |_c: &HistCol| {
                if !once.swap(false, Ordering::Relaxed) {
                    return;
                }
                // 書き換えの途中: readonly の読みを始め、 書き換えが終わるまで返らないのを見る
                let (ro2, done2, answer2) = (ro.clone(), done.clone(), answer.clone());
                std::thread::spawn(move || {
                    let r = ro2.value_at(0, 0, 105).map(|a| a.value);
                    *answer2.lock().unwrap() = Some(r);
                    done2.store(true, Ordering::Release);
                });
                std::thread::sleep(std::time::Duration::from_millis(300));
                if done.load(Ordering::Acquire) {
                    early.store(true, Ordering::Release);
                }
            }));
        }
        // 時刻の戻る書き込み: 場所 0 の鎖をその場で繋ぎ直す
        c.note_raw(0, 0, Some(99), 104, 0).unwrap();
        c.catch_up();
        *c.test_relink_mid.lock().unwrap() = None;
        let t0 = std::time::Instant::now();
        while !done.load(Ordering::Acquire) && t0.elapsed() < std::time::Duration::from_secs(10) {
            std::thread::yield_now();
        }
        assert!(!early.load(Ordering::Acquire), "readonly の読みが書き換えの途中で返った");
        assert!(done.load(Ordering::Acquire), "readonly の読みが返らない");
        assert!(answer.lock().unwrap().as_ref().unwrap().is_ok());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 値の索引を作る走査の途中で古い区間を捨てても、 壊れた索引を入れない (前は境より前の 「出た」 を飛ばし、 土台を新しい物から
    /// 作って、 捨てた区間で値の移った行が 「入った」 だけ残った: レビュー 2 回目 C2)。
    #[test]
    fn a_drop_in_the_middle_of_a_value_index_scan() {
        let (d, c) = filled("c2_scan", 16);
        c.note_raw(1, 1, Some(5), 200, 0).unwrap(); // 区間 1 に別の行 (区間 0 だけを捨てる)
        c.catch_up();
        *c.test_scan_mid.lock().unwrap() = Some(Box::new(|c: &HistCol| {
            c.drop_before(150, || {}).unwrap().expect("dropped");
        }));
        // 値 1 は位置 0 で入り位置 1 で出た (走査は位置 0 を見た後に境が動く)
        assert_eq!(c.pull_at_e(1, 300).unwrap(), Vec::<u32>::new());
        assert!(c.test_scan_mid.lock().unwrap().is_none(), "前提: 走査の途中で捨てた");
        assert_eq!(c.pull_at_e(16, 300).unwrap(), vec![0]);
        assert_eq!(c.pull_at_e(5, 300).unwrap(), vec![1]);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 古い区間を捨てた後に初めて作る値の索引: 残した区間の始まり以前の entry (時刻の戻る書き込み) で土台より前の物は、 前の値を
    /// 土台として差分にしない (前は土台の値から 「出た」: レビュー 2 回目 C2 の同類)。
    #[test]
    fn a_value_index_after_a_drop_with_an_old_entry_in_a_kept_section() {
        let (d, c) = filled("c2_kept", 16);
        c.note_raw(1, 1, Some(5), 200, 0).unwrap();
        c.note_raw(0, 0, Some(50), 105, 0).unwrap(); // 時刻の戻る書き込み (区間 1 に置かれる)
        c.catch_up();
        c.drop_before(150, || {}).unwrap().expect("dropped");
        assert!(c.horizon() >= 115, "前提: 始まりが時刻の戻る entry より後");
        assert_eq!(c.value_at(0, 0, 120).unwrap().value, Some(16));
        assert_eq!(c.pull_at_e(16, 120).unwrap(), vec![0]);
        assert_eq!(c.pull_at_e(50, 120).unwrap(), Vec::<u32>::new());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 値の索引を lock の外で作るたびに並びを捨てられても、 作り終わる (前は永遠に作り直した: レビュー 2 回目 C3)。
    #[test]
    fn a_value_index_whose_builds_keep_being_thrown_away() {
        let (d, c) = filled("c3", 20);
        let n = std::sync::Arc::new(AtomicU64::new(0));
        {
            let n = n.clone();
            *c.test_observe_mid.lock().unwrap() = Some(Box::new(move |c: &HistCol| {
                n.fetch_add(1, Ordering::Relaxed);
                let _one = c.apply_lock.lock().unwrap();
                c.forget_decks();
            }));
        }
        let (tx, rx) = std::sync::mpsc::channel();
        let c = std::sync::Arc::new(c);
        let c2 = c.clone();
        std::thread::spawn(move || {
            let _ = tx.send(c2.pull_at_e(20, 200));
        });
        let r = rx.recv_timeout(std::time::Duration::from_secs(20)).expect("作り終わらない");
        assert_eq!(r.unwrap(), vec![0]);
        assert!(n.load(Ordering::Relaxed) >= 1, "前提: 作る途中で捨てた");
        *c.test_observe_mid.lock().unwrap() = None;
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 並びを作る間 (走査の後・入れる前) に並びを捨てても、 入れた並びは後の書き込みを拾う (前は捨てた後に入れた並びが 「見ていない」
    /// のまま残り、 後の差分が足されなかった: レビュー A6)。
    #[test]
    fn a_deck_built_across_a_forget_still_follows_writes() {
        let (d, c) = filled("deck_forget", 20);
        let once = std::sync::Arc::new(AtomicBool::new(true));
        {
            let once = once.clone();
            *c.test_observe_mid.lock().unwrap() = Some(Box::new(move |c: &HistCol| {
                if once.swap(false, Ordering::AcqRel) {
                    c.forget_all_decks();
                }
            }));
        }
        assert_eq!(c.pull_at_e(7, 1000).unwrap(), Vec::<u32>::new());
        *c.test_observe_mid.lock().unwrap() = None;
        // 後の書き込み: 行 5 が 7 になる
        c.note_raw(5, 5, Some(7), 200, 0).unwrap();
        c.catch_up();
        assert_eq!(c.pull_at_e(7, 1000).unwrap(), vec![5]);
        assert_eq!(c.pull_at_e(7, 150).unwrap(), Vec::<u32>::new());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 場所の鎖を繋ぎ直す (時刻の戻る書き込み) のと古い区間を捨てるのが重なっても、 繋ぎ直しは落ちず、 鎖は合う (前は境を lock の外で
    /// 入れ替え、 繋ぎ直しの拾った entry が消えて `expect` で落ちた: レビュー A7)。
    #[test]
    fn relink_and_drop_overlap() {
        let (d, c) = filled("relink_drop", 40);
        let c = std::sync::Arc::new(c);
        let (to_main, at_mid) = std::sync::mpsc::channel::<()>();
        let (go, wait_go) = std::sync::mpsc::channel::<()>();
        let wait_go = Mutex::new(wait_go);
        *c.test_drop_mid.lock().unwrap() = Some(Box::new(move |_c: &HistCol| {
            to_main.send(()).unwrap();
            wait_go.lock().unwrap().recv().unwrap();
        }));
        let dropper = {
            let c = c.clone();
            std::thread::spawn(move || c.drop_before(120, || {}).unwrap().expect("dropped"))
        };
        at_mid.recv().unwrap();
        let go = Mutex::new(Some(go));
        *c.test_relink_mid.lock().unwrap() = Some(Box::new(move |_c: &HistCol| {
            if let Some(g) = go.lock().unwrap().take() {
                g.send(()).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        }));
        // 時刻の戻る書き込み (時刻 135 に 99): 場所 0 の鎖を繋ぎ直す
        c.note_raw(0, 0, Some(99), 135, 0).unwrap();
        c.catch_up();
        *c.test_relink_mid.lock().unwrap() = None;
        let r = dropper.join().unwrap();
        assert_eq!(c.value_at(0, 0, 135).unwrap().value, Some(99));
        assert_eq!(c.value_at(0, 0, 136).unwrap().value, Some(37));
        assert_eq!(c.value_at(0, 0, 139).unwrap().value, Some(40));
        let h = c.history(0, 0);
        // 時刻 135 は前の 36 と足した 99 の 2 つ (書いた順に後の 99 が勝つ)
        assert!(h.windows(2).all(|w| w[0].seq + 1 == w[1].seq && w[0].time <= w[1].time), "{h:?}");
        assert_eq!(h.len(), 41 - 15, "{h:?}");
        assert!(h[0].base && h[0].time <= r.starts_at);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// lock なしの読みは、 場所の鎖の繋ぎ直しと重なったら読み直す (前は途中の糸を混ぜて読んだ: レビュー A8)。
    #[test]
    fn a_lock_free_read_does_not_mix_a_relink() {
        let (d, c) = filled("relink_read", 10);
        let c = std::sync::Arc::new(c);
        // 読み手は先に末尾を繋いでおく (この後の読みは lock を取らない)
        c.drain();
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let reader = {
            let c = c.clone();
            std::thread::spawn(move || {
                rx.recv().unwrap();
                c.stable(|| c.value_at_now(0, 0, 105))
            })
        };
        let n = std::sync::atomic::AtomicU32::new(0);
        let tx = Mutex::new(tx);
        *c.test_relink_mid.lock().unwrap() = Some(Box::new(move |_c: &HistCol| {
            // 鎖の entry を半分ほど書き換えた所で読ませる
            if n.fetch_add(1, Ordering::AcqRel) == 6 {
                tx.lock().unwrap().send(()).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        }));
        // 時刻 104.5 相当の書き込み: 時刻を 2 倍にした列で作り直す代わりに、 時刻 104 と 105 の間が無いので 105 の前の値に戻る形にする
        c.note_raw(0, 0, Some(99), 104, 0).unwrap();
        c.catch_up();
        let got = reader.join().unwrap();
        // 時刻 104 に 99 と 5 の 2 つ: 鎖の後 (書いた順) の 99 が勝つ。 105 は 6
        assert_eq!(got.value, Some(6), "途中の糸を混ぜた: {got:?}");
        assert_eq!(c.value_at(0, 0, 104).unwrap().value, Some(99));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 値の並びの log の試験の台: 場所 `slots` 個、 値 `vals` 種を順に書き、 全部の書き込みを控える (素朴な模型)。
    struct DeckBench {
        d: PathBuf,
        slots: u32,
        vals: u64,
        /// (時刻, 場所, 値)
        writes: Vec<(u64, u32, u64)>,
    }

    impl DeckBench {
        fn new(tag: &str, slots: u32, vals: u64) -> (Self, HistCol) {
            let d = tmp(tag);
            let c = HistCol::create_with(&d, 1, 10, slots, 10).unwrap();
            (DeckBench { d, slots, vals, writes: Vec::new() }, c)
        }

        fn write(&mut self, c: &HistCol, n: u32) {
            for _ in 0..n {
                let k = self.writes.len() as u64;
                let (t, s, v) = (100 + k, (k * 7 % u64::from(self.slots)) as u32, (k * 5 + k / 11) % self.vals);
                c.note_raw(s, s, Some(v), t, 0).unwrap();
                self.writes.push((t, s, v));
            }
            c.catch_up();
        }

        fn open(&self) -> HistCol {
            let c = HistCol::open(&self.d, 1, self.slots, false).unwrap();
            c.finish_open(|e| e).unwrap();
            c
        }

        /// 開く時に並びの log から読んだ (回数, byte 数)
        fn open_reads(&self) -> (u64, u64) {
            READS.with(|c| c.set((0, 0)));
            let c = HistCol::open(&self.d, 1, self.slots, false).unwrap();
            assert_eq!(c.deck_count(), self.vals as usize, "並びが log から戻る");
            READS.with(|c| c.get())
        }

        /// 時点ごとの値の行集合が、 全部の書き込みから数えた物と同じ
        fn check(&self, c: &HistCol, what: &str) {
            let mut cell = vec![None::<u64>; self.slots as usize];
            for (i, &(t, s, v)) in self.writes.iter().enumerate() {
                cell[s as usize] = Some(v);
                if i % 5 != 0 && i + 1 != self.writes.len() {
                    continue;
                }
                for v in 0..self.vals {
                    let mut got = c.pull_at_e(v, t).unwrap();
                    got.sort_unstable();
                    let want: Vec<u32> = (0..self.slots).filter(|&s| cell[s as usize] == Some(v)).collect();
                    assert_eq!(got, want, "{what}: 時点 {t} の値 {v}");
                }
            }
        }

        fn log(&self) -> Vec<u8> {
            std::fs::read(deck_path(&self.d, 1)).unwrap()
        }

        /// log が最後まで読めて、 同じ位置の印 2 つで終わる
        fn assert_sealed(&self, what: &str) {
            let b = self.log();
            let r = read_records(&b, DECK_HEADER);
            assert_eq!(r.last().map(|x| x.2), Some(b.len()), "{what}: 読めない末尾が残った");
            let tail: Vec<_> = r.iter().rev().take(2).map(|x| (x.0, x.1)).collect();
            assert!(tail.len() == 2 && tail[0].0 == DECK_MARK && tail[0] == tail[1], "{what}: 同じ位置の印 2 つで終わらない {tail:?}");
        }
    }

    /// 開く時に並びの中身を読まない (#1132): きれいに閉じた後・書き直した後・印が 1 つの log (0.43.0 以前) を書き手が 1 度開いた後の
    /// どれも、 読むのは値ごとの件の頭 (16 B) と印だけで、 並びの大きさによらない。
    #[test]
    fn opening_reads_only_the_heads_of_the_decks() {
        let vals = 8u64;
        // 値ごとに件の頭 1 つ + header と印
        let limit = 16 * vals + 256;
        for n in [2_000u32, 20_000] {
            let (mut w, c) = DeckBench::new(&format!("open_reads{n}"), 64, vals);
            w.write(&c, n);
            assert_eq!(c.observe_e(&(0..vals).collect::<Vec<_>>()), vals as usize);
            c.persist_heads().unwrap();
            drop(c);
            let size = w.log().len() as u64;
            assert!(size > u64::from(n) * 20, "前提: 並びの中身が log に在る ({size} B)");
            w.assert_sealed("閉じた後");
            let (_, got) = w.open_reads();
            assert!(got <= limit, "閉じた後: {size} B の log を開くのに {got} B 読んだ");

            // 0.43.0 以前の形 (閉じの印が無い): 1 度目は中身を確かめて閉じの印を足し、 2 度目から読まない。 readonly は書かない
            let old = w.log()[..size as usize - 24].to_vec();
            std::fs::write(deck_path(&w.d, 1), &old).unwrap();
            drop(HistCol::open(&w.d, 1, 64, true).unwrap());
            assert_eq!(w.log(), old, "readonly の open が log を書いた");
            let (_, first) = w.open_reads();
            assert!(first > size / 2, "前提: 閉じの印の無い log は中身を確かめる ({first} B)");
            w.assert_sealed("前の形を開いた後");
            let after = w.log();
            let (_, got) = w.open_reads();
            assert!(got <= limit, "前の形の 2 度目: {got} B 読んだ");
            assert_eq!(w.log(), after, "閉じた log を開くだけで書き足した");

            // 書き直した直後
            let c = w.open();
            c.rebase().unwrap();
            drop(c);
            w.assert_sealed("書き直した後");
            let (_, got) = w.open_reads();
            assert!(got <= limit, "書き直した後: {got} B 読んだ");
            w.check(&w.open(), "開き直した後");
            let _ = std::fs::remove_dir_all(&w.d);
        }
    }

    /// 小さい書き出しが続いて件の増えた log は、 件ごとにでなくまとめて読む (#1132)。
    #[test]
    fn opening_reads_small_records_in_bulk() {
        let (mut w, c) = DeckBench::new("open_small", 64, 8);
        w.write(&c, 200);
        c.observe_e(&(0..8).collect::<Vec<_>>());
        for _ in 0..1_500 {
            w.write(&c, 1);
            c.write_out(false).unwrap();
        }
        c.write_out(false).unwrap();
        drop(c);
        // 閉じずに落ちた後 (最後の書き出しだけを確かめる)
        let recs = read_records(&w.log(), DECK_HEADER).len() as u64;
        assert!(recs > 3_000, "前提: 件が多い ({recs})");
        let (calls, _) = w.open_reads();
        assert!(calls < recs / 50, "件 {recs} の log を開くのに {calls} 回読んだ");
        w.check(&w.open(), "件の多い log");
        let _ = std::fs::remove_dir_all(&w.d);
    }

    /// 書き足しの途中で落ちた・壊れた末尾 (#1132): 最後の書き出しと閉じの印を、 どの byte で切っても / どの byte を壊しても / 途中から
    /// 0 (長さだけ届いた) でも / 印だけ届いて中身が 0 でも、 開き直した答えは全部の書き込みから数えた物と同じ。 書き手が開いた後の log は
    /// 最後まで読めて、 その後の書き出しも次に開く時に読める。
    #[test]
    fn a_torn_deck_tail_answers_like_the_writes() {
        for sealed in [false, true] {
            let (mut w, c) = DeckBench::new(&format!("torn_tail{sealed}"), 12, 3);
            w.write(&c, 30);
            c.observe_e(&[0, 1, 2]);
            c.persist_heads().unwrap();
            drop(c);
            w.assert_sealed("前の回");
            let start = w.log().len();
            let c = w.open();
            w.write(&c, 9);
            c.write_out(false).unwrap();
            if sealed {
                c.seal_decks();
            }
            drop(c);
            let good = w.log();
            assert_eq!(good.len() - start, read_records(&good, start).last().unwrap().2 - start);
            let last_mark = good.len() - if sealed { 48 } else { 24 };
            // 開く側の書き換え (印・heads) が次の像に残らないように、 像ごとに directory を写す
            let keep = w.d.with_extension("keep");
            let _ = std::fs::remove_dir_all(&keep);
            crate::engine::copy_db_dir(&w.d, &keep).unwrap();
            let mut images: Vec<(String, Vec<u8>)> = vec![("そのまま".into(), good.clone())];
            for i in start - 24..good.len() {
                images.push((format!("{i} で切れた"), good[..i].to_vec()));
                let mut b = good.clone();
                b[i] ^= 0x15;
                // 中身を確かめない所 (閉じの印より前) は、 印が届いていれば fsync が返っている: 壊れるのは最後の書き出しだけの形で見る
                if !sealed || i >= last_mark + 24 {
                    images.push((format!("{i} を壊した"), b));
                }
                let mut b = good.clone();
                b[i..].fill(0);
                images.push((format!("{i} から 0"), b));
                if !sealed && i >= start && i < last_mark {
                    let mut b = good.clone();
                    b[i..last_mark].fill(0);
                    images.push((format!("{i} から印の前まで 0"), b));
                }
            }
            let n = w.writes.len();
            for (what, b) in images {
                let what = format!("閉じの印 {sealed}、 {what}");
                std::fs::remove_dir_all(&w.d).unwrap();
                crate::engine::copy_db_dir(&keep, &w.d).unwrap();
                std::fs::write(deck_path(&w.d, 1), &b).unwrap();
                let c = w.open();
                w.assert_sealed(&what);
                w.check(&c, &what);
                // 続けて書き出し、 閉じずに落ちる
                w.write(&c, 4);
                c.write_out(false).unwrap();
                drop(c);
                let log = w.log();
                assert_eq!(read_records(&log, DECK_HEADER).last().unwrap().2, log.len(), "{what}: 後の書き出しが読めない");
                w.check(&w.open(), &format!("{what}、 続けて書いた後"));
                w.writes.truncate(n);
            }
            let _ = std::fs::remove_dir_all(&keep);
            let _ = std::fs::remove_dir_all(&w.d);
        }
    }

    /// 閉じた log の途中が 0 (fsync していない写しの page が届かなかった像): 0 を長さ 0 の件と読んで飛び越えず、 そこで止まって前の印から
    /// 差分を足し直す (飛び越えると、 後ろの印が見えるので差分が欠けたまま答える)。
    #[test]
    fn a_hole_in_a_sealed_deck_log_is_not_skipped() {
        let (mut w, c) = DeckBench::new("deck_hole", 12, 3);
        w.write(&c, 30);
        c.observe_e(&[0, 1, 2]);
        c.write_out(false).unwrap();
        for _ in 0..12 {
            w.write(&c, 1);
            c.write_out(false).unwrap();
        }
        c.seal_decks();
        drop(c);
        let good = w.log();
        let recs = read_records(&good, DECK_HEADER);
        // 小さい書き出しの件 [i, j) を 0 に: 長さが 16 の倍数なら、 0 の並びを 「長さ 0 の件」 と読んだ先がちょうど次の件の頭になる
        let ends: Vec<usize> = recs.iter().map(|r| r.2).collect();
        let first = recs.iter().position(|r| r.0 == DECK_DIFFS).unwrap();
        let mut holes = 0;
        for i in first..recs.len() - 2 {
            for j in i + 1..recs.len() - 2 {
                let (lo, hi) = (ends[i - 1], ends[j - 1]);
                if (hi - lo) % 16 != 0 || holes >= 40 {
                    continue;
                }
                holes += 1;
                let mut b = good.clone();
                b[lo..hi].fill(0);
                std::fs::write(deck_path(&w.d, 1), &b).unwrap();
                w.check(&w.open(), &format!("{lo}..{hi} が 0"));
            }
        }
        assert!(holes > 5, "前提: 16 の倍数の穴を作れた ({holes})");
        let _ = std::fs::remove_dir_all(&w.d);
    }

    /// 書き足しに失敗した log には、 書き直すまで閉じの印を足さない (失敗した分が届いたか分からない: #1132)。
    #[test]
    fn a_failed_append_is_not_sealed() {
        let (mut w, c) = DeckBench::new("failed_append", 12, 3);
        w.write(&c, 30);
        c.observe_e(&[0, 1, 2]);
        // log を開けない: 書き出しが失敗する
        let (p, aside) = (deck_path(&w.d, 1), w.d.join("aside"));
        std::fs::rename(&p, &aside).unwrap();
        assert!(c.write_out(false).is_err());
        std::fs::rename(&aside, &p).unwrap();
        c.write_out(false).unwrap();
        c.seal_decks();
        let marks = |b: &[u8]| read_records(b, DECK_HEADER).iter().rev().take_while(|r| r.0 == DECK_MARK).count();
        assert_eq!(marks(&w.log()), 1, "失敗の後の log に閉じの印を足した");
        c.rebase().unwrap();
        w.assert_sealed("書き直した後");
        drop(c);
        w.check(&w.open(), "失敗の後");
        let _ = std::fs::remove_dir_all(&w.d);
    }

    /// 印より前の entry をその場で繋ぎ直した後、 次の印の前に落ちて印より後の entry の page が届かなかった像でも、 開いた後の鎖は
    /// 前の entry を全部持つ (前は印の heads から鎖をたどり、 届かなかった entry で切れた: レビュー A9)。
    #[test]
    fn relink_before_the_mark_then_crash() {
        let (d, c) = filled("relink_crash", 10);
        c.write_out(false).unwrap();
        let m = c.checkpoint_mark();
        // 時刻の戻る書き込み: 印より前の entry の糸を書き換える
        let idx = c.len();
        c.note_raw(0, 0, Some(99), 104, 0).unwrap();
        c.catch_up();
        assert!(idx >= m);
        // 落ちた像: 繋ぎ直した印より前の entry は届き、 印より後の新しい entry の page は届かなかった
        unsafe { std::ptr::write_bytes(c.ptr(idx), 0, ENTRY) };
        c.flush_sections(true).unwrap();
        drop(c);
        let c = HistCol::open(&d, 1, 64, false).unwrap();
        c.finish_open(|e| e).unwrap();
        let h = c.history(0, 0);
        assert_eq!(h.iter().map(|x| x.value.unwrap()).collect::<Vec<_>>(), (1..=10).collect::<Vec<u64>>(), "{h:?}");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 「繋ぎ直した」 は印の間に 1 回だけ差分の log に置く (時刻の戻る書き込みのたびに fsync しない)。 印の後の繋ぎ直しはまた置き、
    /// その後に落ちた像でも鎖は全部の entry を持つ (レビュー 2 回目 C9)。
    #[test]
    fn a_relink_is_noted_once_between_marks() {
        let relinks = |c: &HistCol| {
            let b = std::fs::read(hlog_path(&c.dir, c.hid)).unwrap();
            read_records(&b, HLOG_HEADER).into_iter().filter(|(k, _, _)| *k == HLOG_RELINK).count()
        };
        let (d, c) = filled("relink_once", 10);
        c.write_out(false).unwrap();
        // 場所 0 の最新 (時刻 109) より前の時刻を 2 回: どちらも繋ぎ直す
        c.note_raw(0, 0, Some(98), 104, 0).unwrap();
        c.catch_up();
        c.note_raw(0, 0, Some(99), 105, 0).unwrap();
        c.catch_up();
        assert_eq!(relinks(&c), 1, "同じ印の間の 2 回目は置かない");
        c.write_out(false).unwrap();
        assert_eq!(relinks(&c), 1);
        // 印の後の繋ぎ直し: また置く。 その後の印の前に落ち、 新しい entry の page が届かなかった像
        let idx = c.len();
        c.note_raw(0, 0, Some(97), 103, 0).unwrap();
        c.catch_up();
        assert_eq!(relinks(&c), 2, "印の後の繋ぎ直しは置く");
        unsafe { std::ptr::write_bytes(c.ptr(idx), 0, ENTRY) };
        c.flush_sections(true).unwrap();
        drop(c);
        let c = HistCol::open(&d, 1, 64, false).unwrap();
        c.finish_open(|e| e).unwrap();
        let mut want: Vec<u64> = (1..=10).collect();
        want.extend([98, 99]);
        let mut got: Vec<u64> = c.history(0, 0).iter().map(|x| x.value.unwrap()).collect();
        got.sort_unstable();
        want.sort_unstable();
        assert_eq!(got, want);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// heads を変えた場所の集まり: 場所の順に重なりなく取り出し、 取り出した後は空 (塊をまたぐ場所も)。
    #[test]
    fn dirty_slots_come_out_in_order_once() {
        let mut d = DirtySlots::default();
        for s in [70_000u32, 5, 5, 65_535, 65_536, 0, 1 << 31, 64, 63, 70_000] {
            d.insert(s);
        }
        assert_eq!(d.take(), vec![0, 5, 63, 64, 65_535, 65_536, 70_000, 1 << 31]);
        assert!(d.take().is_empty());
        d.insert(9);
        d.clear();
        assert!(d.take().is_empty());
        d.insert(3);
        assert_eq!(d.take(), vec![3]);
    }

    /// 電源断で、 繋いだ entry の欄 (jump = 糸) は届き flags は糸なし (LAZY) のままの像: 開く時に jump を場所として読まない (前は
    /// 糸の番号の場所の鎖へ繋いだ: レビュー 2 回目 C6)。
    #[test]
    fn a_lazy_flag_with_a_linked_jump_after_power_loss() {
        let (d, c) = filled("lazy_jump", 10);
        c.write_out(false).unwrap();
        let idx = c.len();
        // 場所 0 の最新 (時刻 109) より前の時刻: 場所を取り違えると場所 0 の鎖ごと繋ぎ直す道に入る
        c.note_raw(1000, 1000, Some(7), 50, 0).unwrap();
        c.note_raw(1000, 1000, Some(8), 51, 0).unwrap();
        c.catch_up();
        for i in [idx, idx + 1] {
            let e = c.valid(i).unwrap();
            assert_ne!(e.jump, 1000, "前提: 繋いだ entry の jump は場所でない");
            // flags だけ届かなかった (糸なしのまま)
            c.flags_cell(i).store(fd_of(flag::VALID | flag::LAZY, 0), Ordering::Release);
        }
        c.flush_sections(true).unwrap();
        drop(c);
        let c = HistCol::open(&d, 1, 64, false).unwrap();
        c.finish_open(|e| e).unwrap();
        let h0 = c.history(0, 0);
        assert_eq!(h0.iter().map(|x| x.value.unwrap()).collect::<Vec<_>>(), (1..=10).collect::<Vec<u64>>(), "{h0:?}");
        let h = c.history(1000, 1000);
        assert_eq!(h.iter().map(|x| x.value.unwrap()).collect::<Vec<_>>(), vec![7, 8], "{h:?}");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// lock の下の書き直しは、 汚れの印を flags の後に付ける: 欄を書いた後・flags の前に並んだ書き出しが印を使っても、 flags の
    /// page は次の書き出しで disk に行く (レビュー 2 回目 C6)。
    #[test]
    fn a_rewrite_marks_its_page_after_the_flags() {
        let (d, c) = filled("rewrite_dirty", 4);
        c.flush_sections(false).unwrap();
        let k = 0;
        assert!(!c.sec(k).unwrap().flush_pending(), "前提: 汚れの印が無い");
        let calls = Arc::new(AtomicU64::new(0));
        let n = calls.clone();
        *c.test_rewrite_mid.lock().unwrap() = Some(Box::new(move |c: &HistCol| {
            n.fetch_add(1, Ordering::Relaxed);
            c.flush_sections(false).unwrap();
        }));
        {
            let _one = c.apply_lock.lock().unwrap();
            let e = c.valid(3).unwrap();
            c.rewrite(3, &Entry { flags: e.flags | flag::OBSERVED, ..e });
        }
        *c.test_rewrite_mid.lock().unwrap() = None;
        assert_eq!(calls.load(Ordering::Relaxed), 1, "前提: 書き直しの途中で書き出した");
        assert!(c.sec(k).unwrap().flush_pending(), "書き直した entry の page に汚れの印が無い (flags が次の書き出しで disk に行かない)");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 鎖の entry を全部捨てた identity の最新は土台 (前は 「無い」 と答え、 開く時の突き合わせが行ごとに 1 件足した: レビュー A10)。
    #[test]
    fn latest_value_after_dropping_every_entry() {
        let (d, c) = filled("latest_base", 16);
        c.note_raw(1, 1, Some(5), 200, 0).unwrap(); // 区間 1 に別の行 (区間 0 だけを捨てる)
        c.catch_up();
        c.drop_before(150, || {}).unwrap().expect("dropped");
        assert_eq!(c.latest_value(0, 0), Some((Some(16), 115)));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 前の住人 (entry を全部捨てて土台だけ) への書き込みが、 今の住人の鎖の頭を取らない (前は土台の道で無条件に heads の頭にした:
    /// レビュー 2 回目 C8)。
    #[test]
    fn a_write_to_a_former_resident_with_only_a_base_keeps_the_head() {
        let (d, c) = filled("c8", 16);
        c.note_raw(1, 1, Some(5), 200, 0).unwrap(); // 区間 1 に別の行 (区間 0 だけを捨てる)
        c.catch_up();
        c.drop_before(150, || {}).unwrap().expect("dropped");
        // 場所 0 の今の住人 (identity 2)
        c.note_raw(0, 2, Some(50), 210, 0).unwrap();
        c.catch_up();
        // 前の住人 (identity 0、 土台だけ) への書き込み
        c.note_raw(0, 0, Some(17), 220, 0).unwrap();
        c.catch_up();
        assert_eq!(c.latest_value(0, 2), Some((Some(50), 210)), "今の住人の最新");
        assert_eq!(c.latest_value(0, 0), Some((Some(17), 220)), "前の住人の最新");
        assert_eq!(c.value_at(0, 2, 300).unwrap().value, Some(50));
        assert_eq!(c.value_at(0, 0, 300).unwrap().value, Some(17));
        assert_eq!(c.value_at(0, 0, 215).unwrap().value, Some(16));
        // 今の住人への次の書き込みは鎖の頭から続く
        c.note_raw(0, 2, Some(51), 230, 0).unwrap();
        c.catch_up();
        assert_eq!(c.history(0, 2).iter().map(|x| x.value.unwrap()).collect::<Vec<_>>(), vec![50, 51]);
        assert_eq!(c.head_copy(0).map(|(_, e)| e.eid), Some(2), "heads の頭は今の住人");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 古い区間を捨てた後に始まり以下の時刻で足した entry (開く時の突き合わせの 「遅くとも」 が tombstone / cell の版数を時刻に使う
    /// 時) も値の索引に入る: 始まりの直後に寄せる (前は索引の床以下として落とし、 値で引くと前の値のままだった: レビュー A10)。
    #[test]
    fn an_entry_at_or_before_the_start_after_a_drop_reaches_the_value_index() {
        for at in [110, 115] {
            let (d, c) = filled(&format!("a10_{at}"), 16);
            c.note_raw(1, 1, Some(5), 200, 0).unwrap();
            c.catch_up();
            assert_eq!(c.pull_at_e(16, 300).unwrap(), vec![0], "前提: 索引を作った");
            c.drop_before(150, || {}).unwrap().expect("dropped");
            let hz = c.horizon();
            assert!(at <= hz, "前提: 始まり {hz} 以下の時刻");
            c.note_raw(0, 0, Some(99), at, flag::OBSERVED).unwrap();
            c.catch_up();
            assert_eq!(c.pull_at_e(99, 300).unwrap(), vec![0]);
            assert_eq!(c.pull_at_e(16, 300).unwrap(), Vec::<u32>::new(), "({at}) 前の値の索引に残った");
            assert_eq!(c.latest_value(0, 0), Some((Some(99), hz + 1)));
            assert_eq!(c.value_at(0, 0, hz).unwrap().value, Some(16), "始まりの値は土台のまま");
            let _ = std::fs::remove_dir_all(&d);
        }
    }

    /// 外しが 「残りなし」 を見た後に別の列の宣言が入っても、 宣言の印は倒れない (前は外しが lock の外で倒し、 宣言した列の書き込みが
    /// 履歴に入らなかった: レビュー B5)。
    #[test]
    fn a_declaration_between_a_drop_check_and_its_flag() {
        let d = tmp("b5");
        let hs = std::sync::Arc::new(Histories::default());
        hs.insert(HistCol::create(&d, 1, 10, 64).unwrap());
        let (tx, rx) = std::sync::mpsc::channel();
        *hs.test_remove_mid.lock().unwrap() = Some(Box::new(move || {
            tx.send(()).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(100));
        }));
        let t = {
            let hs = hs.clone();
            std::thread::spawn(move || assert!(hs.remove(1)))
        };
        rx.recv().unwrap();
        hs.insert(HistCol::create(&d, 2, 10, 64).unwrap());
        t.join().unwrap();
        assert!(hs.any(), "宣言した列があるのに 「宣言なし」");
        assert!(hs.get(2).is_some());
        assert!(hs.get(1).is_none());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 同じ時刻 (logical を切った所) に値の違う書き込みが 2 つある時、 前の方の当て直しも重複として落ちる (前は最後の 1 つとだけ比べ、
    /// 当て直すたびに 1 件増えた: レビュー A11)。
    #[test]
    fn replaying_the_earlier_of_two_same_time_writes() {
        let d = tmp("sametime2");
        let c = HistCol::create(&d, 2, 10, 64).unwrap();
        let t = pack(enchudb_oplog::Hlc { wall: 5, logical: u32::MAX, peer: 0 });
        assert!(c.note(3, 3, Some(1), t, 0).unwrap());
        assert!(c.note(3, 3, Some(2), t, 0).unwrap());
        assert!(!c.note(3, 3, Some(1), t, 0).unwrap(), "前の方の当て直しを足した");
        assert_eq!(c.history(3, 3).len(), 2);
        assert_eq!(c.value_at(3, 3, t).unwrap().value, Some(2));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn same_time_different_values() {
        let d = tmp("sametime");
        let c = HistCol::create(&d, 2, 10, 64).unwrap();
        let t = pack(enchudb_oplog::Hlc { wall: 5, logical: u32::MAX, peer: 0 });
        assert_eq!(t, pack(enchudb_oplog::Hlc { wall: 5, logical: (1 << 20) + 7, peer: 0 }), "前提: 切れて同じ時刻");
        assert!(c.note(3, 3, Some(1), t, 0).unwrap());
        assert!(c.note(3, 3, Some(2), t, 0).unwrap(), "同じ時刻で値の違う書き込みを重複として捨てた");
        assert!(!c.note(3, 3, Some(2), t, 0).unwrap(), "同じ時刻・同じ値は重複");
        assert_eq!(c.value_at(3, 3, t).unwrap().value, Some(2));
        assert_eq!(c.history(3, 3).iter().map(|x| x.value).collect::<Vec<_>>(), vec![Some(1), Some(2)]);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn chain_floor_and_jumps() {
        let d = tmp("chain");
        let c = HistCol::create(&d, 3, 10, 1024).unwrap();
        // 行 5 に 200 回書く (時刻 100, 110, ...)
        for i in 0..200u64 {
            assert!(c.note(5, 5, Some(i), 100 + i * 10, 0).unwrap());
        }
        assert!(!c.note(5, 5, Some(77), 100 + 77 * 10, 0).unwrap(), "同じ時刻は足さない");
        for t in [100u64, 105, 109, 110, 1000, 1005, 2090, 99_999] {
            let want = if t < 100 { None } else { Some(((t - 100) / 10).min(199)) };
            assert_eq!(c.value_at(5, 5, t).unwrap().value, want, "t={t}");
        }
        assert_eq!(c.value_at(5, 5, 50).unwrap().value, None);
        assert!(c.value_at(5, 5, 5).is_err());
        assert_eq!(c.history(5, 5).len(), 200);
        for n in [0u64, 1, 2, 63, 64, 100, 199] {
            assert_eq!(c.at_seq(5, 5, n).unwrap().value, Some(n));
        }
        // 場所 5 を世代 1 (eid = 1 << 20 | 5) が使い回す: 前の住人は古い eid で読める
        let y = (1 << 20) | 5;
        assert!(c.note(5, y, Some(1000), 5000, 0).unwrap());
        assert_eq!(c.value_at(5, 5, 4000).unwrap().value, Some(199));
        assert_eq!(c.value_at(5, y, 4000).unwrap().value, None);
        assert_eq!(c.value_at(5, y, 5000).unwrap().value, Some(1000));
        // 値の行集合
        assert_eq!(c.pull_at_e(199, 3000).unwrap(), vec![5]);
        assert!(c.note(5, y, Some(199), 6000, 0).unwrap());
        let mut deck = c.pull_at_e(199, 6000).unwrap();
        deck.sort_unstable();
        assert_eq!(deck, vec![5, y]);
        // 繋ぎ直しても同じ
        c.relink(|e| e & 0xFFFFF).unwrap();
        assert_eq!(c.value_at(5, 5, 1005).unwrap().value, Some(90));
        assert_eq!(c.value_at(5, y, 5500).unwrap().value, Some(1000));
        let _ = std::fs::remove_dir_all(&d);
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod history_log_recovery {
    use super::*;
    use enchudb_oplog::Hlc;
    use std::{fs, io::Write};

    struct Temp(PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn temp() -> Temp {
        let p = std::env::temp_dir().join(format!(
            "enchu-hist-{}",
            format_args!(
                "{}-{:?}-{}",
                std::process::id(),
                std::thread::current().id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            )
        ));
        fs::create_dir(&p).unwrap();
        fs::create_dir(p.join("hist")).unwrap();
        Temp(p)
    }
    const A: Hlc = Hlc {
        peer: 1,
        wall: 100,
        logical: 0,
    };
    const B: Hlc = Hlc {
        peer: 2,
        wall: 200,
        logical: 0,
    };
    fn note(h: &Histories, key: u32) {
        h.del_note((1, key), B, A);
        h.gone_note((1, key), 7, B);
    }
    fn check(h: &Histories, key: u32) {
        assert_eq!(h.del_times((1, key)), vec![A, B]);
        assert_eq!(h.gone_of((1, key)), Some((7, B)));
    }
    #[test]
    fn append_after_torn_tail_survives_reopen() {
        for len in [0, 1, 3, 31, 32, 33, 40, 64, 96, 4096] {
            let t = temp();
            let h = Histories::default();
            h.try_gone_attach(&t.0).unwrap();
            note(&h, 1);
            h.gone_sync().unwrap();
            drop(h);
            for name in ["gone.log", "dels.log"] {
                fs::OpenOptions::new()
                    .append(true)
                    .open(t.0.join("hist").join(name))
                    .unwrap()
                    .write_all(&vec![0; len])
                    .unwrap();
            }
            let h = Histories::default();
            h.try_gone_attach(&t.0).unwrap();
            note(&h, 2);
            h.gone_sync().unwrap();
            drop(h);
            let h = Histories::default();
            h.try_gone_attach(&t.0).unwrap();
            check(&h, 1);
            check(&h, 2);
        }
    }
    #[test]
    fn failed_append_is_retried_by_sync() {
        let t = temp();
        let h = Histories::default();
        h.try_gone_attach(&t.0).unwrap();
        let dir = t.0.join("hist");
        fs::remove_dir(&dir).unwrap();
        fs::write(&dir, []).unwrap();
        note(&h, 1);
        assert!(h.gone_sync().is_err());
        note(&h, 2);
        fs::remove_file(&dir).unwrap();
        fs::create_dir(&dir).unwrap();
        h.gone_sync().unwrap();
        drop(h);
        let h = Histories::default();
        h.try_gone_attach(&t.0).unwrap();
        check(&h, 1);
        check(&h, 2);
    }
    #[test]
    fn corrupt_middle_keeps_prefix_and_defers_rewrite() {
        let t = temp();
        let h = Histories::default();
        h.try_gone_attach(&t.0).unwrap();
        note(&h, 1);
        note(&h, 2);
        note(&h, 3);
        h.gone_sync().unwrap();
        drop(h);
        let paths = [t.0.join("hist/gone.log"), t.0.join("hist/dels.log")];
        let damaged = paths.each_ref().map(|path| {
            let mut b = fs::read(path).unwrap();
            let offset = b.len() / 3;
            b[offset..offset + GONE_REC].fill(0);
            fs::write(path, &b).unwrap();
            b
        });
        let h = Histories::default();
        h.try_gone_attach(&t.0).unwrap();
        check(&h, 1);
        note(&h, 4);
        for (path, old) in paths.iter().zip(damaged) {
            assert_eq!(fs::read(path).unwrap(), old);
        }
        h.gone_sync().unwrap();
        drop(h);
        let h = Histories::default();
        h.try_gone_attach(&t.0).unwrap();
        check(&h, 1);
        check(&h, 4);
    }

    #[test]
    fn unreadable_log_can_be_attached_after_retry() {
        let t = temp();
        let p = t.0.join("hist/dels.log");
        fs::create_dir(&p).unwrap();
        let h = Histories::default();
        assert!(h.try_gone_attach(&t.0).is_err());
        fs::remove_dir(&p).unwrap();
        fs::write(&p, del_record((1, 1), B)).unwrap();
        h.try_gone_attach(&t.0).unwrap();
        assert_eq!(h.del_times((1, 1)), vec![B]);
    }
}

#[cfg(test)]
mod deck_count_tests {
    use super::*;
    use std::collections::BTreeSet;

    fn verify(d: &EDeck, start: &[u32], events: &[Diff], floor: u64) {
        let mut truth: BTreeSet<u32> = start.iter().copied().collect();
        let mut i = 0;
        for t in 0..=97 {
            while i < events.len() && events[i].time <= t {
                let change = events[i];
                if change.idx_in & 1 == 1 {
                    truth.insert(change.eid);
                } else {
                    truth.remove(&change.eid);
                }
                i += 1;
            }
            if t >= floor {
                let ids = d.at(t);
                assert_eq!(d.count_at(t), truth.len(), "時刻 {t}");
                assert_eq!(ids.len(), truth.len());
                assert!(ids.iter().all(|e| truth.contains(e)));
            }
        }
        assert_eq!(d.count_at(u64::MAX), truth.len());
    }

    #[test]
    fn repeated_states_and_late_events() {
        for ids in [0, 1, 8, 63, 64, 65, 257, 2001] {
            for shape in 0..4u32 {
                let id = |j: u32| match shape {
                    0 => j,
                    1 => u32::MAX - j,
                    2 => j.wrapping_mul(0x9e37_79b9),
                    _ => j * 4 + 19,
                };
                let row = |j: u32| id(j % ids.max(1));
                let initial: Vec<_> = (0..ids).filter(|j| j % 3 != 1).map(id).collect();
                let mut state = 2026u64 + ids as u64 + shape as u64;
                let mut next = || {
                    state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                    (state >> 32) as u32
                };
                let raw: Vec<_> = (0..1536u64).map(|i| Diff {
                    time: 1 + u64::from(next() % 96),
                    eid: row(next()),
                    peer: next() % 3,
                    idx_in: 2 * i + u64::from(next() & 1),
                }).collect();
                let mut all = raw.clone();
                all.sort_unstable_by_key(Diff::key);
                for kmin in [1, 128, 4096] {
                    let mut d = EDeck::from_sorted_with(initial.clone(), all.clone(), kmin);
                    verify(&d, &initial, &all, 0);
                    d.compact(39, kmin);
                    verify(&d, &initial, &all, 39);
                    // 39 以前の記録は最初の控えにある。繋ぎ直しと、まだ残っている差分の取り消しを混ぜる。
                    for &x in raw.iter().step_by(11) { d.remove(x); }
                    let mut kept: Vec<_> = all.iter().copied().filter(|x| x.time <= 39 || (x.idx_in >> 1) % 11 != 0).collect();
                    verify(&d, &initial, &kept, 39);
                    for &x in raw.iter().step_by(11) {
                        d.push(x, kmin);
                        d.push(x, kmin);
                        if x.time > 39 { kept.push(x); }
                    }
                    kept.sort_unstable_by_key(Diff::key);
                    verify(&d, &initial, &kept, 39);
                    d.compact(97, kmin);
                    verify(&d, &initial, &kept, 97);
                }
            }
        }
    }

    #[test]
    fn snapshot_and_tail_round_trip() {
        for n in [0, 1, 7, 8, 9, 63, 64, 65, 127, 128, 129, 4096] {
            let mut d = EDeck::default();
            for i in 0..n {
                d.push(Diff { time: i / 13, idx_in: 2 * i + (i % 2), eid: (i % 127) as u32, peer: 0 }, 1024);
            }
            let (_, after) = read_observe(&observe_payload(3, &d)).unwrap();
            for t in 0..=n / 13 + 1 {
                assert_eq!(after.count_at(t), d.at(t).len());
            }
        }
    }
}
