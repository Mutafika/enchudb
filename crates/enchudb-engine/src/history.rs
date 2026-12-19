//! 履歴 (スピン 案 W の試作、 branch `proto/spin-w`): 宣言した列 (`Engine::declare_history`) の書き込みを、 カード (identity =
//! eid の世代 | 場所) ごとの集まりとして持つ。
//!
//! - **本体 = identity ごとの書き込みの集まり** (時刻, 値)。 列 (cell) と円柱は集まりから作る今の値のキャッシュで、 今まで通り
//!   書き手が直に書く (今の読みの速さは変えない)。 ここは cell を書いた後に 1 件足すだけ
//! - 置き場は列ごとの segment 2 本: `hist/NNNN.seg` (header 1 page + entry 32 B の並び、 足すだけ) と `hist/NNNN.head.seg`
//!   (場所ごとの最新 entry の位置、 4 B / 場所)
//! - entry は同じ identity の 1 つ前の entry への糸 (`prev`) と、 もっと前への飛び糸 (`jump`、 skew binary、 Myers 1983) を持つ。
//!   identity の最初の entry (`FIRST`) の `jump` は同じ場所の前の住人の最後の entry (場所が使い回されても前の住人の履歴は古い
//!   eid で読める)
//! - 時刻 = WAL の record の HLC を詰めた数 ([`pack`]) + 更新の回数 (`depth` = その identity のその列の何回目の entry か、
//!   宣言の時の値 (`BASE`) / 最初の entry が 0)
//! - 同じ書き込みは (identity, 列, 時刻) で 1 つ: 足す前に同じ時刻の entry を探して、 あれば足さない (WAL の再生・当て直し)
//! - デッキ単位の読み (時点 t に 「列 = v」 だったカードの束) は、 値ごとの差分の並び (時刻, eid, 入った / 出た) を **最初に
//!   見た時に** entry を全部なめて作り、 後は書き手が足す ([`HistCol::pull_at`])。 見ていない値は並べない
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

use crate::segment_map::SegmentMap;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

/// entry 1 件の大きさ (page をまたがない)。
pub const ENTRY: usize = 32;
/// 列の header の file (`NNNN.seg`) の大きさ (1 page)。 entry は区間の file (`NNNN.KKKKKK.sec`) に置く。
const HEADER: usize = 4096;
const MAGIC: &[u8; 4] = b"HIS1";
/// 2: entry を区間の file に分けた形 (1 は 1 本の file)
const VERSION: u32 = 2;
/// 区間の大きさ (entry の数 = 2^shift) の既定: 2^20 件 = 32 MB。 古い履歴は区間ごと捨てる
pub const DEFAULT_SECTION_SHIFT: u32 = 20;
/// 区間の大きさの下限 (試験用に小さくできる)
pub const MIN_SECTION_SHIFT: u32 = 4;
/// 区間の数の上限 (区間の表の大きさ)。 位置の数は min(2^32, 区間の数 × 区間の大きさ)
const MAX_SECTIONS: u64 = 1 << 20;
/// 土台の file の magic と 1 件の大きさ
const BASE_MAGIC: &[u8; 4] = b"HIB1";
const BASE_HEADER: usize = 32;
const BASE_REC: usize = 24;
/// 糸の終わり (糸は entry の位置 + 1)。
const NONE: u32 = 0;
/// 値の無い entry (untie / 削除) の値。
pub const ABSENT: u64 = u64::MAX;
const DEPTH_MASK: u32 = 0x00FF_FFFF;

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
    /// 宣言の時に在った値 (時刻 = 宣言の時刻 = 地平)
    pub const BASE: u32 = 0x08;
    /// 開く時の突き合わせで捨てた entry (cell に届かなかった書き込み)。 鎖から外す
    pub const VOID: u32 = 0x04;
    /// 使わない (前の試作の 「溜めた」 印。 file の上では立たない。 繋ぎ直しは落とす)
    pub const PEND: u32 = 0x02;
    /// 書き手が糸なしで足した entry (場所は `jump` に置く)。 裏の係か読み手が位置の順に繋いで落とす (`HistCol::catch_up`)
    pub const LAZY: u32 = 0x01;
}

/// HLC を時刻に詰める: wall ms << 20 | logical (logical は 2^20 未満に切る。 1 ms に 100 万回は書かない)。
pub fn pack(h: enchudb_oplog::Hlc) -> u64 {
    (h.wall << 20) | u64::from(h.logical.min((1 << 20) - 1))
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
    /// 時点が地平 (宣言の時刻) より前
    TooOld { horizon: u64 },
    /// readonly で開いた process で、 場所ごとの最新を戻せなかった (書き手が開いている / きれいに閉じていない)。 繋ぎ直せない (entry を
    /// 書く) ので答えない (前は 「値なし」 を Ok で返した)
    Unavailable,
}

impl From<TooOld> for HistError {
    fn from(t: TooOld) -> Self {
        HistError::TooOld { horizon: t.horizon }
    }
}

/// 時点が地平 (宣言の時刻) より前: その時点の値は持っていない。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooOld {
    pub horizon: u64,
}

/// 時点 t の 1 行の答え。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct At {
    /// その時点の値 (None = 値が無い / まだ居ない / 消えた)
    pub value: Option<u64>,
    /// 答えた entry の更新の回数 (identity の最初の entry = 0)。 entry が無ければ None
    pub seq: Option<u32>,
    /// 次の entry が時刻の分からない entry (`OBSERVED`): 本当の変更が t より前だったかもしれない
    pub uncertain: bool,
}

/// 1 回の変更 ([`HistCol::history`])。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Change {
    pub time: u64,
    pub value: Option<u64>,
    pub seq: u32,
    pub observed: bool,
    pub deleted: bool,
    pub base: bool,
}

#[derive(Clone, Copy, Debug)]
struct Entry {
    flags: u32,
    depth: u32,
    eid: u32,
    prev: u32,
    jump: u32,
    time: u64,
    value: u64,
}

/// 値ごとの差分 1 件: (時刻, 入った/出た の bit | entry の位置 << 1, eid)。 並びは (時刻, 位置)。
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Diff {
    time: u64,
    idx_in: u32,
    eid: u32,
}

/// heads の 1 場所 (32 B): 最新の entry の糸と写し (書き手が entry を読まずに済むように)。 読み手は糸だけを読む。
const HEAD: usize = 32;
#[cfg(unix)]
const HEADS_MAGIC: &[u8; 4] = b"HIH1";
/// heads の file の header。 中身は header の後ろから private に貼る (mmap の offset は page の倍数: page は 4 KiB / 16 KiB (Apple
/// Silicon) / 64 KiB (一部の arm64 Linux) なので、 その全部の倍数の 64 KiB。 前は 4096 で、 16 KiB の page の機械で貼れずに毎回繋ぎ直していた)
#[cfg(unix)]
const HEADS_HEADER: usize = 64 * 1024;

/// 場所ごとの最新 (memory の上)。 msync しない (書き出しのたびに page が write-protect に戻り、 書き手が場所ごとに fault を
/// 払うのを避ける)。 きれいに閉じる時だけ file に置き (`persist`)、 開く時は file を private に貼る (読まずに開く)。 file が
/// 無い / 合わない (きれいに閉じなかった) 時は entry から作り直す (`HistCol::relink`)。
struct Heads {
    base: *mut u8,
    len: usize,
    /// 触った場所の上限 + 1
    hi: AtomicU32,
}

unsafe impl Send for Heads {}
unsafe impl Sync for Heads {}

impl Heads {
    /// 場所の全部 (u32、 32 B × 2^32 = 128 GiB の NORESERVE) を予約する。 通らなければ (macOS などで大きな予約を断られた時) `want`
    /// (engine の今の枠) の 4 倍、 それも通らなければ `want` で予約し直す。 予約の外の場所は heads を持たない (書き手が足した entry は
    /// 鎖に入らず、 次に開く時に繋ぎ直す: `heads_stale`)。
    #[cfg(unix)]
    fn reserve(want: u32) -> io::Result<Heads> {
        let mut last = None;
        for slots in [u32::MAX, want.saturating_mul(4).max(1 << 16), want.max(1)] {
            match Self::anon(slots) {
                Ok(h) => return Ok(h),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap())
    }

    /// unix の外 (Windows など) は履歴を持てない (heads の予約と貼りに mmap を使う)。 宣言は断る。
    #[cfg(not(unix))]
    fn reserve(_want: u32) -> io::Result<Heads> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "history is not supported on this platform (it needs a unix target)"))
    }

    /// 予約した場所の数。
    fn slots(&self) -> u64 {
        (self.len / HEAD) as u64
    }

    #[cfg(unix)]
    fn anon(slots: u32) -> io::Result<Heads> {
        let ps = crate::segment_map::runtime_page_size();
        let len = ((slots.max(1) as usize * HEAD).div_ceil(ps)) * ps;
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                -1,
                0,
            )
        };
        if p == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Heads { base: p as *mut u8, len, hi: AtomicU32::new(0) })
    }

    #[cfg(not(unix))]
    fn load(&self, _path: &Path, _limit: u64) -> Option<u64> {
        false
    }

    /// file `path` の中身を private に貼る。 header の印 `stamp` (entry の数) が合う時だけ。 貼れたら true。
    #[cfg(unix)]
    /// きれいに閉じた時に置いた heads の file を貼る (印 = その時の entry の数、 `limit` 以下の物だけ)。 貼れたら印。
    fn load(&self, path: &Path, limit: u64) -> Option<u64> {
        use std::os::unix::io::AsRawFd;
        let f = std::fs::File::open(path).ok()?;
        let mut h = [0u8; 24];
        if std::os::unix::fs::FileExt::read_exact_at(&f, &mut h, 0).is_err() || &h[0..4] != HEADS_MAGIC {
            return None;
        }
        let got = u64::from_le_bytes(h[8..16].try_into().unwrap());
        let used = u64::from_le_bytes(h[16..24].try_into().unwrap()) as usize;
        let flen = f.metadata().map(|m| m.len() as usize).unwrap_or(0);
        if got > limit || used * HEAD > self.len || HEADS_HEADER + used * HEAD > flen {
            return None;
        }
        if used == 0 {
            return Some(got);
        }
        let ps = crate::segment_map::runtime_page_size();
        let map = ((used * HEAD).div_ceil(ps) * ps).min(flen - HEADS_HEADER);
        let p = unsafe {
            libc::mmap(
                self.base as *mut libc::c_void,
                map,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_FIXED,
                f.as_raw_fd(),
                HEADS_HEADER as libc::off_t,
            )
        };
        if p == libc::MAP_FAILED {
            return None;
        }
        self.hi.store(used as u32, Ordering::Release);
        Some(got)
    }

    #[cfg(not(unix))]
    fn persist(&self, _path: &Path, _stamp: u64) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "history is not supported on this platform (it needs a unix target)"))
    }

    /// file に置く (きれいに閉じる時、 書き手の居ない所で)。 header に印 `stamp`。 page の倍数に詰める。
    #[cfg(unix)]
    fn persist(&self, path: &Path, stamp: u64) -> io::Result<()> {
        let used = self.hi.load(Ordering::Acquire) as usize;
        let ps = crate::segment_map::runtime_page_size();
        let mut head = vec![0u8; HEADS_HEADER];
        head[0..4].copy_from_slice(HEADS_MAGIC);
        head[8..16].copy_from_slice(&stamp.to_le_bytes());
        head[16..24].copy_from_slice(&(used as u64).to_le_bytes());
        let body = unsafe { std::slice::from_raw_parts(self.base, used * HEAD) };
        let pad = vec![0u8; (used * HEAD).div_ceil(ps) * ps - used * HEAD];
        crate::db_files::write_atomic_parts(path, &[&head, body, &pad])
    }

    #[inline]
    fn slot_ptr(&self, slot: u32) -> Option<*mut u8> {
        let off = slot as usize * HEAD;
        (off + HEAD <= self.len).then(|| unsafe { self.base.add(off) })
    }
}

impl Drop for Heads {
    fn drop(&mut self) {
        #[cfg(unix)]
        unsafe {
            libc::munmap(self.base as *mut libc::c_void, self.len);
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

/// 測り用の数え口 (`--features spin-w-bench` の build だけ)。 thread ごとに数える (裏の係の分は入らない)。
#[cfg(feature = "spin-w-bench")]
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

#[cfg(feature = "spin-w-bench")]
macro_rules! probe {
    ($c:ident, $n:expr) => {
        probe::bump(&probe::$c, $n)
    };
}
#[cfg(not(feature = "spin-w-bench"))]
macro_rules! probe {
    ($c:ident, $n:expr) => {};
}

/// 測り用: 値ごとの並びの (値, 差分の数, 差分の容量, 控えの数, 控えの eid の数の合計)。
pub type DeckDetail = (u64, usize, usize, usize, usize);

/// [`HistCol::plan`] の答え: 足す entry の糸と印。
struct Plan {
    prev: u32,
    depth: u32,
    jump: u32,
    flags: u32,
    disordered: bool,
    /// 足した entry を場所の最新にする (今の住人の entry)
    to_head: bool,
    /// 鎖の上の前の値
    old: u64,
}

/// 繋ぎ直しの糸を位置ごとに出す表 (位置 `lo` から)。
struct Linked {
    lo: u32,
    v: Vec<[u32; 3]>,
}

impl Linked {
    fn set(&mut self, idx: u32, x: [u32; 3]) {
        self.v[(idx - self.lo) as usize] = x;
    }
}

/// 書きかけの数を分ける line の数 (thread ごとに 1 つを使う、 越えたら回して使う)。
const STRIPES: usize = 16;

/// この thread の書きかけの数の line。
fn stripe() -> usize {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    thread_local! {
        static MINE: usize = NEXT.fetch_add(1, Ordering::Relaxed) % STRIPES;
    }
    MINE.with(|m| *m)
}

/// 書き手の数える atomic (len / top / 書きかけ) と係の数える atomic (繋いだ所) を別の cache line に置く (同じ line だと係が読むたびに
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

/// 宣言した列 1 本の履歴。
pub struct HistCol {
    pub hid: u16,
    /// header の file (`NNNN.seg`、 1 page)
    meta: SegmentMap,
    /// 区間 k の entry の file の map (`Box<SegmentMap>` の pointer、 0 = 無い / 捨てた)。 位置 i は区間 i >> shift の (i & mask) 番目
    secs: Box<[std::sync::atomic::AtomicUsize]>,
    /// 区間の大きさ (entry 2^shift 件)
    shift: u32,
    /// 区間の file を作るのは 1 本ずつ
    sec_lock: Mutex<()>,
    /// 古い区間を捨てた後の状態 (`Box<Trimmed>`、 null = 捨てていない)。 読み手は掴んでから (`Histories::pin`) 読む。 捨てる側は
    /// 読み手が居なくなってから前の物を落とす
    trim: AtomicPtr<Trimmed>,
    heads: Heads,
    /// heads を file から戻せなかった (開いた後に entry から作り直す)
    heads_stale: AtomicBool,
    /// 開く時に heads を file から貼れた
    heads_loaded: AtomicBool,
    dir: PathBuf,
    /// 場所を取った entry の数 (書きかけを含む)
    len: Pad<AtomicU32>,
    /// 地平 (宣言の時刻、 古い区間を捨てたら捨てた entry の時刻の最大)。 これより前の時点は答えない
    horizon: AtomicU64,
    /// 見た最大の時刻 (時刻の分からない entry に付ける今)
    clock: AtomicU64,
    /// 同じ identity の鎖に時刻の戻る entry を足した (開く時の再生・突き合わせ)。 開く道の終わりに繋ぎ直す
    disordered: AtomicBool,
    /// entry を `VOID` にした (繋ぎ直しで鎖から外す)
    voided: AtomicBool,
    readonly: bool,
    linked_upto: Pad<AtomicU32>,
    edecks: RwLock<HashMap<u64, EDeck, std::hash::BuildHasherDefault<U64Hash>>>,
    e_observed: AtomicBool,
    /// 控えの間隔の下限 (差分の数)。 間隔は max(これ, 前の控えの束の大きさ) = 控えは 1 差分あたり 4 B 以下
    e_kmin: std::sync::atomic::AtomicUsize,
    /// 書き終わっていない entry で止まった (位置, いつから)。 長く止まったら (場所を取って書けなかった穴) 飛ばす
    e_stuck: Mutex<Option<(u32, std::time::Instant)>>,
    linker_stop: AtomicBool,
    /// 係の周期 (µs) と動き出す遅れ (件)。 切り分け用に変えられる
    linker_period_us: std::sync::atomic::AtomicU64,
    linker_start: AtomicU32,
    linker: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// 係の遅れの最大 (len − 繋いだ所、 測り用)
    e_lag_max: Pad<AtomicU32>,
    /// 試験用: 最初の並びの走査と lock の間で係を動かす (その間に繋いだ entry を並びが拾うかを見る)
    #[cfg(test)]
    test_link_mid: AtomicBool,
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
    /// 書きかけ (entry を足してから cell を書き終えるまで) の書き手の数
    inflight: Box<[Pad<AtomicU32>]>,
    /// 確定の線: 書きかけが 0 に戻った時の時計。 この時刻以下の時点の読みは後から変わらない
    settled: Pad<AtomicU64>,
    /// 書いた entry の時刻の最大 (書き手が RMW なしで上げる。 時計の読みは末尾をなめない)
    top: Pad<AtomicU64>,
    /// 古い区間を捨てた列 (WAL の再生が地平以前の record を足さない)
    trimmed: AtomicBool,
    /// heads を変えた場所 (前の印から。 繋ぐ lock の下で足す)。 書き出しで差分の log に書き足す
    head_dirty: Mutex<Vec<u32>>,
    /// デッキの log に書き足す待ち (繋ぐ lock の下で足す)
    deck_pending: Mutex<Vec<DeckOp>>,
    /// 書き出した印: heads の差分の log がこの位置まで (この位置より前の entry は繋いで書き出した)
    mark: AtomicU32,
    /// デッキの log の印 (None = log が無い / 読めなかった)
    deck_mark: Mutex<Option<u32>>,
    /// 開く時に log から読んでいない並び (値 → log の件の (offset, 長さ))。 最初に問われた時に読む (開く時に全部を読まない)
    deck_lazy: Mutex<HashMap<u64, Vec<(u64, u32)>>>,
    /// 読んでいない並びに、 開いた後に繋いだ差分 (読む時に足す)
    deck_lazy_tail: Mutex<HashMap<u64, Vec<Diff>>>,
    /// 開く時に heads を戻せた印 (u64::MAX = 戻せず、 全部を繋ぎ直す)
    restored_mark: AtomicU64,
    /// 書き出しは 1 本ずつ (印の順)
    ckpt_lock: Mutex<()>,
}

impl Drop for HistCol {
    fn drop(&mut self) {
        for c in self.secs.iter() {
            let p = c.swap(0, Ordering::AcqRel);
            if p != 0 {
                drop(unsafe { Box::from_raw(p as *mut SegmentMap) });
            }
        }
        let t = self.trim.swap(std::ptr::null_mut(), Ordering::AcqRel);
        if !t.is_null() {
            drop(unsafe { Box::from_raw(t) });
        }
    }
}

/// 案 E の係が動き出す遅れ (件) と、 末尾から空けておく件数。 書き手の書いている所に近づくと cache line を取り合う (書き手が遅くなる)。
/// 読み手は末尾まで自分で繋ぐ。
const LINKER_START: u32 = 4096;
const LINKER_GAP: u32 = 256;
/// 案 E の係が lock を握ったまま繋ぐ件数の上限 (読み手を待たせる長さ)。
const LINK_CHUNK: u32 = 256;

/// 案 E の値ごとの差分の並び: 差分 (時刻の順) と、 差分の位置 i の時点の束 (eid の昇順) の控え。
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
        let si = self.snaps.partition_point(|(i, _)| *i <= k);
        let (from, base): (usize, &[u32]) = if si == 0 { (0, &[]) } else { (self.snaps[si - 1].0, &self.snaps[si - 1].1) };
        let mut last: HashMap<u32, bool, std::hash::BuildHasherDefault<U64Hash>> = HashMap::default();
        for d in &self.diffs[from..k] {
            last.insert(d.eid, d.idx_in & 1 == 1);
        }
        let mut out: Vec<u32> = base.iter().copied().filter(|e| last.get(e).is_none_or(|&inn| inn)).collect();
        out.extend(last.iter().filter(|&(e, &inn)| inn && base.binary_search(e).is_err()).map(|(&e, _)| e));
        out
    }

    /// 差分を 1 つ足す (時刻の順の位置に。 普通は末尾)。 控えより前に入ったら、 そこより後の控えを捨てる。 間隔が来たら控えを置く。
    fn push(&mut self, x: Diff, kmin: usize) {
        if x.time <= self.floor && self.floor > 0 {
            return;
        }
        let key = (x.time, x.idx_in >> 1);
        let pos = if self.diffs.last().is_none_or(|y| (y.time, y.idx_in >> 1) < key) {
            self.diffs.len()
        } else {
            let p = self.diffs.partition_point(|y| (y.time, y.idx_in >> 1) < key);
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

    /// 時刻 `h` 以下の差分を最初の束に畳む (古い区間を捨てた時: 地平 h 以後の答えは同じ)。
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

fn section_path(dir: &Path, hid: u16, k: u32) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.{k:06}.sec"))
}

fn hlog_path(dir: &Path, hid: u16) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.hlog"))
}

fn deck_path(dir: &Path, hid: u16) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.deck"))
}

fn deck_tmp_path(dir: &Path, hid: u16) -> PathBuf {
    dir.join("hist").join(format!("{hid:04}.deck.tmp"))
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
const HLOG_MAGIC: &[u8; 4] = b"HIL1";
const HLOG_HEADER: usize = 32;
const HLOG_DELTA: u32 = 1;
/// デッキの log の header と件の種類。
const DECK_MAGIC: &[u8; 4] = b"HDK1";
const DECK_HEADER: usize = 32;
const DECK_OBSERVE: u32 = 1;
const DECK_DIFFS: u32 = 2;
const DECK_MARK: u32 = 3;
const DECK_RESET: u32 = 4;

/// デッキの log に書き足す待ちの 1 件 (繋ぐ lock の下で足す)。
enum DeckOp {
    /// 値 v を見始めた (その時の並び: 最初の束 + 差分 + 控えより前を捨てた時刻)
    Observe(u64, EDeck),
    Diff(u64, Diff),
    /// 並びを全部捨てた
    Reset,
}

/// 見始めの件: 値・控えより前を捨てた時刻・差分・控え (開く時は写すだけ: 控えを数え直さない)。
fn observe_payload(v: u64, d: &EDeck) -> Vec<u8> {
    let snap_n: usize = d.snaps.iter().map(|(_, m)| 8 + m.len() * 4).sum();
    let mut p = Vec::with_capacity(24 + d.diffs.len() * 16 + snap_n);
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
        diffs.push(Diff { time: u64_at(o)?, idx_in: u32_at(o + 8)?, eid: u32_at(o + 12)? });
        o += 16;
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

/// デッキの書き足し待ちを log の件に (差分は値ごとにまとめる。 順は保つ: 見始め・全部捨てたの前後で区切る)。
fn encode_deck_ops(ops: &[DeckOp], out: &mut Vec<u8>) {
    let mut run: Vec<(u64, Vec<Diff>)> = Vec::new();
    let flush = |run: &mut Vec<(u64, Vec<Diff>)>, out: &mut Vec<u8>| {
        for (v, ds) in run.drain(..) {
            let mut p = Vec::with_capacity(12 + ds.len() * 16);
            p.extend_from_slice(&v.to_le_bytes());
            p.extend_from_slice(&(ds.len() as u32).to_le_bytes());
            for x in ds {
                p.extend_from_slice(&x.time.to_le_bytes());
                p.extend_from_slice(&x.idx_in.to_le_bytes());
                p.extend_from_slice(&x.eid.to_le_bytes());
            }
            put_record(out, DECK_DIFFS, &p);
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
fn section_files(dir: &Path, hid: u16) -> Vec<u32> {
    let pre = format!("{hid:04}.");
    let mut v: Vec<u32> = std::fs::read_dir(dir.join("hist"))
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

/// 捨てた区間の後の 1 identity の土台: 捨てた区間の中のその identity の最新の entry (時点 `horizon` 以後の読みが鎖を捨てた所まで
/// たどった時の答え)。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BaseRec {
    eid: u32,
    /// flags << 24 | 深さ (entry と同じ)
    fd: u32,
    time: u64,
    value: u64,
}

impl BaseRec {
    fn change(&self) -> Change {
        Change {
            time: self.time,
            value: (self.value != ABSENT).then_some(self.value),
            seq: self.fd & DEPTH_MASK,
            observed: (self.fd >> 24) & flag::OBSERVED != 0,
            deleted: (self.fd >> 24) & flag::DELETE != 0,
            base: true,
        }
    }
}

/// 古い区間を捨てた後の状態: 残した最初の位置 (区間の頭)、 地平 (捨てた entry の時刻の最大)、 土台 (eid の順)。 読み手は 1 回の読みの
/// 間これを 1 つ掴む (境と土台が食い違わない)。
struct Trimmed {
    boundary: u32,
    horizon: u64,
    base: Vec<BaseRec>,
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
        let boundary = u32::from_le_bytes(b[8..12].try_into().unwrap());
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
                    fd: u32::from_le_bytes(r[4..8].try_into().unwrap()),
                    time: u64::from_le_bytes(r[8..16].try_into().unwrap()),
                    value: u64::from_le_bytes(r[16..24].try_into().unwrap()),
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
        b.extend_from_slice(&0u32.to_le_bytes());
        b.extend_from_slice(&self.horizon.to_le_bytes());
        b.extend_from_slice(&(self.base.len() as u64).to_le_bytes());
        for r in &self.base {
            b.extend_from_slice(&r.eid.to_le_bytes());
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
        std::fs::rename(&tmp, base_path(dir, hid))?;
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
fn skip_gap(mut d: u32) -> u32 {
    let mut w = 0;
    while d > 0 {
        w = ((1u64 << (63 - (u64::from(d) + 1).leading_zeros())) - 1) as u32;
        d -= w;
    }
    w
}

/// skew binary の飛び糸: 親 `p` (深さ d) の子 (深さ d + 1) の飛び先。 `p` の飛び先 `j` (深さ dj) と `j` の飛び先 `jj` (深さ djj) の
/// 幅が揃っていれば `jj`、 そうでなければ `p`。 深さ 0 の entry の飛び糸は前の住人を指すので、 ここでは自分 (深さ 0) と見る。
#[inline]
fn skew_jump(p_idx: u32, p_depth: u32, j: Option<(u32, u32)>, jj: Option<(u32, u32)>) -> u32 {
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
        // heads は場所の全部 (u32) を予約する (NORESERVE、 触った所だけ memory)。 宣言の後に engine の枠が伸びても (`grow_entity_cap`) 足りる
        let heads = Heads::reserve(slots)?;
        let c = HistCol::new(dir, hid, meta, shift, heads, horizon, false);
        c.write_header(0);
        c.meta.flush(0, HEADER)?;
        // heads の差分の log (土台の heads は空 = 印 0) とデッキの log (印 0)
        c.reset_hlog(0)?;
        c.rewrite_decks(0)?;
        c.restored_mark.store(0, Ordering::Release);
        Ok(c)
    }

    /// 古い区間を捨てた列 (地平以前の書き込みは全部土台に入っている: WAL の再生が地平以前の record を足さない)。
    pub fn trimmed(&self) -> bool {
        self.trimmed.load(Ordering::Relaxed)
    }

    /// 開く。 header が読めなければ Err (呼び手は宣言を捨てる)。 土台の file があれば読み、 その境より前の区間の file (捨てる途中で
    /// 落ちた残り) を消す。
    pub fn open(dir: &Path, hid: u16, slots: u32, readonly: bool) -> io::Result<Self> {
        let meta = SegmentMap::open(&entry_path(dir, hid), HEADER, readonly)?;
        let heads = Heads::reserve(slots)?;
        if meta.committed() < HEADER {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "hist: short header"));
        }
        let h = unsafe { std::slice::from_raw_parts(meta.base(), 40) };
        if &h[0..4] != MAGIC || u32::from_le_bytes(h[4..8].try_into().unwrap()) != VERSION {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "hist: bad magic"));
        }
        let stored_hid = u32::from_le_bytes(h[8..12].try_into().unwrap());
        if stored_hid != u32::from(hid) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "hist: himo mismatch"));
        }
        let len = u64::from_le_bytes(h[16..24].try_into().unwrap());
        let horizon = u64::from_le_bytes(h[24..32].try_into().unwrap());
        let shift = u32::from_le_bytes(h[32..36].try_into().unwrap()).clamp(MIN_SECTION_SHIFT, 31);
        if !readonly {
            let _ = std::fs::remove_file(base_tmp_path(dir, hid));
        }
        let trim = Trimmed::load(&base_path(dir, hid), hid)?;
        let c = HistCol::new(dir, hid, meta, shift, heads, horizon, readonly);
        let boundary_sec = trim.as_ref().map_or(0, |t| t.boundary >> shift);
        if let Some(t) = trim {
            c.horizon.store(t.horizon.max(horizon), Ordering::Relaxed);
            c.trimmed.store(true, Ordering::Relaxed);
            c.trim.store(Box::into_raw(Box::new(t)), Ordering::Release);
        }
        // 区間の file を貼る。 境より前は捨てる途中で落ちた残り: 消す
        let mut end = u64::from(boundary_sec) << shift;
        for k in section_files(dir, hid) {
            let p = section_path(dir, hid, k);
            if k < boundary_sec {
                if !readonly {
                    let _ = std::fs::remove_file(&p);
                }
                continue;
            }
            if u64::from(k) >= c.secs.len() as u64 {
                continue;
            }
            let m = SegmentMap::open(&p, c.sec_bytes(), readonly)?;
            end = end.max((u64::from(k) << shift) + (m.committed() / ENTRY) as u64);
            c.secs[k as usize].store(Box::into_raw(Box::new(m)) as usize, Ordering::Release);
        }
        let len = len.min(end).max(u64::from(boundary_sec) << shift);
        c.len.store(len as u32, Ordering::Relaxed);
        c.linked_upto.store(len as u32, Ordering::Relaxed);
        // heads: きれいに閉じた時に置いた file (印 S) を貼り、 その後の書き出しごとの差分 (log) を当てて、 最後に書き出した印 M の heads に
        // する。 M より後の entry は開いた後に繋ぎ直す (`finish_open`)。 戻せなければ全部を繋ぎ直す
        let mapped = c.mapped_end().max(len as u32);
        match c.restore_heads(len.max(u64::from(mapped))) {
            Some(m) => {
                c.restored_mark.store(u64::from(m), Ordering::Release);
                c.mark.store(m, Ordering::Release);
                if u64::from(m) == len && readonly {
                    c.heads_loaded.store(true, Ordering::Release);
                } else if readonly {
                    // readonly は繋ぎ直せない (entry を書く)
                    c.heads_stale.store(true, Ordering::Release);
                }
            }
            None => c.heads_stale.store(true, Ordering::Release),
        }
        if !readonly {
            let _ = std::fs::remove_file(deck_tmp_path(dir, hid));
        }
        let a = std::time::Instant::now();
        c.load_decks();
        if std::env::var_os("ENCHU_HIST_TIMING").is_some() {
            let sz = std::fs::metadata(deck_path(dir, hid)).map(|m| m.len()).unwrap_or(0);
            eprintln!("[hist timing] load decks: {:.0} ms ({} decks, file {:.1} MB)", a.elapsed().as_secs_f64() * 1e3, c.edecks.read().unwrap_or_else(|p| p.into_inner()).len(), sz as f64 / 1e6);
        }
        // 時計は最後の entry まで (readonly でも読む)
        let n = c.len.load(Ordering::Relaxed);
        let mut top = c.horizon();
        for i in n.saturating_sub(4096).max(c.boundary())..n {
            if let Some(e) = c.valid(i) {
                top = top.max(e.time);
            }
        }
        c.clock.store(top, Ordering::Relaxed);
        Ok(c)
    }

    fn new(dir: &Path, hid: u16, meta: SegmentMap, shift: u32, heads: Heads, horizon: u64, readonly: bool) -> Self {
        let nsec = ((1u64 << 32) >> shift).min(MAX_SECTIONS) as usize;
        HistCol {
            hid,
            meta,
            secs: (0..nsec).map(|_| std::sync::atomic::AtomicUsize::new(0)).collect(),
            shift,
            sec_lock: Mutex::new(()),
            trim: AtomicPtr::new(std::ptr::null_mut()),
            heads,
            heads_stale: AtomicBool::new(false),
            heads_loaded: AtomicBool::new(false),
            dir: dir.to_path_buf(),
            len: Pad(AtomicU32::new(0)),
            horizon: AtomicU64::new(horizon),
            clock: AtomicU64::new(horizon),
            disordered: AtomicBool::new(false),
            voided: AtomicBool::new(false),
            readonly,
            linked_upto: Pad(AtomicU32::new(0)),
            edecks: RwLock::new(HashMap::default()),
            e_observed: AtomicBool::new(false),
            e_kmin: std::sync::atomic::AtomicUsize::new(1024),
            e_stuck: Mutex::new(None),
            linker_stop: AtomicBool::new(false),
            linker_period_us: std::sync::atomic::AtomicU64::new(200),
            linker_start: AtomicU32::new(LINKER_START),
            linker: Mutex::new(None),
            e_lag_max: Pad(AtomicU32::new(0)),
            #[cfg(test)]
            test_link_mid: AtomicBool::new(false),
            #[cfg(feature = "crashsim")]
            test_skew_ms: AtomicU64::new(0),
            #[cfg(feature = "crashsim")]
            test_fail_cell_write: AtomicBool::new(false),
            #[cfg(feature = "crashsim")]
            test_abort_drop: std::sync::atomic::AtomicU8::new(0),
            apply_lock: Mutex::new(()),
            inflight: (0..STRIPES).map(|_| Pad(AtomicU32::new(0))).collect(),
            settled: Pad(AtomicU64::new(horizon)),
            top: Pad(AtomicU64::new(horizon)),
            trimmed: AtomicBool::new(false),
            head_dirty: Mutex::new(Vec::new()),
            deck_pending: Mutex::new(Vec::new()),
            mark: AtomicU32::new(0),
            deck_mark: Mutex::new(None),
            deck_lazy: Mutex::new(HashMap::new()),
            deck_lazy_tail: Mutex::new(HashMap::new()),
            restored_mark: AtomicU64::new(u64::MAX),
            ckpt_lock: Mutex::new(()),
        }
    }

    /// 区間の file 1 本の大きさ (byte)。
    fn sec_bytes(&self) -> usize {
        ENTRY << self.shift
    }

    /// 区間の大きさ (entry の数)。
    pub fn section_entries(&self) -> u32 {
        1 << self.shift
    }

    /// 区間 `k` の map (無い / 捨てたなら None)。
    #[inline]
    fn sec(&self, k: u32) -> Option<&SegmentMap> {
        let p = self.secs.get(k as usize)?.load(Ordering::Acquire);
        // SAFETY: 捨てる側は読み手 (掴んだ者) と繋ぐ lock の持ち主が居なくなってから落とす
        (p != 0).then(|| unsafe { &*(p as *const SegmentMap) })
    }

    /// 古い区間を捨てた後の状態 (掴んだ読み手 / 繋ぐ lock の持ち主だけが読む)。
    #[inline]
    fn trim_state(&self) -> Option<&Trimmed> {
        let p = self.trim.load(Ordering::Acquire);
        (!p.is_null()).then(|| unsafe { &*p })
    }

    /// 残した最初の位置 (これより前の区間は捨てた)。
    pub fn boundary(&self) -> u32 {
        self.trim_state().map_or(0, |t| t.boundary)
    }

    /// identity `eid` の土台 (捨てた区間の中の最新の entry)。 最新が値なし (外した / 消した) の土台は無いとして返す (読み・繋ぎは
    /// 土台の無い identity と同じ)。
    fn base_of(&self, eid: u32) -> Option<BaseRec> {
        self.base_with_absent(eid).filter(|b| b.value != ABSENT)
    }

    /// [`Self::base_of`] の、 値なしの土台も返す版 (時刻で比べる所: 捨てる時に前の土台と比べる、 デッキを作る時に土台より古い entry を
    /// 飛ばす)。
    fn base_with_absent(&self, eid: u32) -> Option<BaseRec> {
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
        for p in Self::paths(dir, hid) {
            let _ = std::fs::remove_file(p);
        }
        for k in section_files(dir, hid) {
            let _ = std::fs::remove_file(section_path(dir, hid, k));
        }
    }

    pub fn horizon(&self) -> u64 {
        self.horizon.load(Ordering::Acquire)
    }

    /// 見た最大の時刻。 書き手は時計を触らない (書き込みの道の RMW を 1 つ減らす): entry は大体時刻の順に足すので、 末尾の entry の
    /// 時刻の最大と覚えた値の大きい方。
    pub fn clock(&self) -> u64 {
        // 書き手は entry を書く時に `top` を (RMW でなく) 上げる。 並んだ書き手の間で少し低く残ることはある (確定の線は低い側 = 安全)
        self.clock.load(Ordering::Acquire).max(self.top.load(Ordering::Acquire))
    }

    /// WAL の無い session の書き込みの時刻: 壁時計の ms と、 列の時計 + 1 の大きい方 (同じ列の時刻は戻らない)。 列の時計を進める。
    pub fn now(&self) -> u64 {
        let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0);
        #[cfg(feature = "crashsim")]
        let ms = ms + self.test_skew_ms.load(Ordering::Relaxed);
        let wall = pack(enchudb_oplog::Hlc { wall: ms, logical: 0, peer: 0 });
        let t = wall.max(self.clock.load(Ordering::Acquire) + 1);
        self.clock.fetch_max(t, Ordering::AcqRel);
        t
    }

    /// 書きかけを始める (WAL に積む前 / entry を足す前)。 数は thread ごとの line に分ける (書き手どうしが 1 つの atomic を取り合わない)。
    /// 始めた thread で [`Self::end_write`] を呼ぶ。
    pub fn begin_write(&self) {
        self.inflight[stripe()].fetch_add(1, Ordering::AcqRel);
    }

    /// 書きかけを終える (cell を書いた後)。 確定の線は動かさない (読み手が [`Self::settled`] で進める)。
    pub fn end_write(&self) {
        self.inflight[stripe()].fetch_sub(1, Ordering::AcqRel);
    }

    /// 確定の線 (この時刻以下の時点の読みは後から変わらない)。 末尾を繋いで時計 `t0` を読んでから書きかけを数え、 無ければ `t0` まで
    /// 進める: `t0` 以下の時刻でまだ足されていない書き込みは、 時刻を取る前から書きかけに数えられている (`t0` の entry は数える前に
    /// 足されていて、 それより前に時刻を取った書き込みはその前に始めている)。 数える途中で始めて終えた書き込みの entry は足されて
    /// いるので、 読みが繋いで見る。
    pub fn settled(&self) -> u64 {
        if !self.readonly {
            self.catch_up();
        }
        let t0 = self.clock();
        if self.inflight.iter().all(|c| c.load(Ordering::Acquire) == 0) {
            self.settled.fetch_max(t0, Ordering::AcqRel);
        }
        self.settled.load(Ordering::Acquire)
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
    pub fn len(&self) -> u32 {
        self.len.load(Ordering::Acquire)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// disk の大きさ (残した区間の entry の分 + heads の commit)。
    pub fn disk_bytes(&self) -> (u64, u64) {
        let hb = std::fs::metadata(head_path(&self.dir, self.hid)).map(|m| m.len()).unwrap_or(0);
        let live = u64::from(self.len().saturating_sub(self.boundary())) * ENTRY as u64;
        (HEADER as u64 + live, hb.max((self.heads.hi.load(Ordering::Acquire) as usize * HEAD) as u64))
    }

    /// 列の file (header・区間・土台) の disk の上の大きさ (割り当てた block)。
    pub fn disk_allocated(&self) -> u64 {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let size = |p: PathBuf| std::fs::metadata(p).map(|m| m.blocks() * 512).unwrap_or(0);
            size(entry_path(&self.dir, self.hid))
                + size(base_path(&self.dir, self.hid))
                + section_files(&self.dir, self.hid).into_iter().map(|k| size(section_path(&self.dir, self.hid, k))).sum::<u64>()
        }
        #[cfg(not(unix))]
        {
            0
        }
    }

    fn write_header(&self, len: u32) {
        // 宣言の地平は magic を書く前に読む (初めて書く時は header が空: 今の地平)
        let decl = self.declared_horizon();
        let h = unsafe { std::slice::from_raw_parts_mut(self.meta.base(), 40) };
        h[0..4].copy_from_slice(MAGIC);
        h[4..8].copy_from_slice(&VERSION.to_le_bytes());
        h[8..12].copy_from_slice(&u32::from(self.hid).to_le_bytes());
        h[12..16].copy_from_slice(&0u32.to_le_bytes());
        h[16..24].copy_from_slice(&u64::from(len).to_le_bytes());
        // 宣言の地平 (捨てた後の地平は土台の file)
        h[24..32].copy_from_slice(&decl.to_le_bytes());
        h[32..36].copy_from_slice(&self.shift.to_le_bytes());
        self.meta.mark_dirty(0, 40);
    }

    /// 宣言の地平 (header に置いた値。 古い区間を捨てても変わらない: 宣言 (`{db}/tables` の HIS1) と同じ)。
    pub fn declared_horizon(&self) -> u64 {
        let h = unsafe { std::slice::from_raw_parts(self.meta.base(), 32) };
        let stored = u64::from_le_bytes(h[24..32].try_into().unwrap());
        if &h[0..4] == MAGIC { stored } else { self.horizon() }
    }

    /// 位置 `idx` の entry の場所 (区間は在ること: 書き手は `alloc` の後、 読み手は `valid` の中)。
    #[inline]
    fn ptr(&self, idx: u32) -> *mut u8 {
        let m = self.sec(idx >> self.shift).expect("hist: section");
        unsafe { m.base().add((idx & ((1 << self.shift) - 1)) as usize * ENTRY) }
    }

    #[inline]
    fn flags_cell(&self, idx: u32) -> &AtomicU32 {
        unsafe { AtomicU32::from_ptr(self.ptr(idx) as *mut u32) }
    }

    #[inline]
    fn mark_entry_dirty(&self, idx: u32) {
        if let Some(m) = self.sec(idx >> self.shift) {
            m.mark_dirty((idx & ((1 << self.shift) - 1)) as usize * ENTRY, ENTRY);
        }
    }

    /// entry `idx` (flags の立った物だけ。 `VOID` も返す)。 区間が無い / 捨てた位置は None。
    #[inline]
    fn valid(&self, idx: u32) -> Option<Entry> {
        let m = self.sec(idx >> self.shift)?;
        let off = (idx & ((1 << self.shift) - 1)) as usize * ENTRY;
        if off + ENTRY > m.committed() {
            return None;
        }
        let p = unsafe { m.base().add(off) };
        let fd = unsafe { AtomicU32::from_ptr(p as *mut u32) }.load(Ordering::Acquire);
        let flags = fd >> 24;
        if flags & flag::VALID == 0 {
            return None;
        }
        unsafe {
            Some(Entry {
                flags,
                depth: fd & DEPTH_MASK,
                eid: std::ptr::read(p.add(4) as *const u32),
                prev: std::ptr::read(p.add(8) as *const u32),
                jump: std::ptr::read(p.add(12) as *const u32),
                time: std::ptr::read(p.add(16) as *const u64),
                value: std::ptr::read(p.add(24) as *const u64),
            })
        }
    }

    /// 糸 (位置 + 1) の先の entry。
    #[inline]
    fn at(&self, link: u32) -> Option<(u32, Entry)> {
        if link == NONE {
            return None;
        }
        probe!(HOPS, 1);
        self.valid(link - 1).map(|e| (link - 1, e))
    }

    fn write(&self, idx: u32, e: &Entry) {
        if e.time > self.top.load(Ordering::Relaxed) {
            self.top.store(e.time, Ordering::Release);
        }
        self.write_body(idx, e);
    }

    /// `top` を見ずに書く (案 E の係: 時刻は書き手が足した時に `top` に入れた)。
    fn write_body(&self, idx: u32, e: &Entry) {
        let p = self.ptr(idx);
        unsafe {
            std::ptr::write(p.add(4) as *mut u32, e.eid);
            std::ptr::write(p.add(8) as *mut u32, e.prev);
            std::ptr::write(p.add(12) as *mut u32, e.jump);
            std::ptr::write(p.add(16) as *mut u64, e.time);
            std::ptr::write(p.add(24) as *mut u64, e.value);
        }
        self.flags_cell(idx).store((e.flags << 24) | (e.depth & DEPTH_MASK), Ordering::Release);
        self.mark_entry_dirty(idx);
    }

    /// 区間 `k` の map (無ければ file を作って貼る)。
    fn ensure_sec(&self, k: u32) -> io::Result<&SegmentMap> {
        if let Some(m) = self.sec(k) {
            return Ok(m);
        }
        let _g = self.sec_lock.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(m) = self.sec(k) {
            return Ok(m);
        }
        let slot = self.secs.get(k as usize).ok_or_else(|| io::Error::new(io::ErrorKind::StorageFull, "hist: sections"))?;
        let m = SegmentMap::create(&section_path(&self.dir, self.hid, k), self.sec_bytes(), (64 * ENTRY).min(self.sec_bytes()))?;
        slot.store(Box::into_raw(Box::new(m)) as usize, Ordering::Release);
        Ok(self.sec(k).expect("section"))
    }

    fn alloc(&self) -> io::Result<u32> {
        // SeqCst: 差分の並びを作る側の 「見た」 を立てる → len を読む、 との約束 (`build_deck`。 x86 では lock xadd のまま)
        let idx = self.len.fetch_add(1, Ordering::SeqCst);
        if idx >= u32::MAX - 1 {
            // 位置が u32 を一周すると糸 0 (= 糸なし) と重なる。 足さない
            self.len.store(u32::MAX - 1, Ordering::SeqCst);
            return Err(io::Error::new(io::ErrorKind::StorageFull, "hist: 2^32 entries"));
        }
        // 伸ばせなければ取った場所は書かない (flags の無い穴。 読みも繋ぎ直しも飛ばす)
        let m = self.ensure_sec(idx >> self.shift)?;
        let end = ((idx & ((1 << self.shift) - 1)) as usize + 1) * ENTRY;
        if end > m.committed() {
            m.grow_amortized(end)?;
        }
        Ok(idx)
    }

    #[inline]
    fn head(&self, slot: u32) -> u32 {
        match self.heads.slot_ptr(slot) {
            Some(p) => unsafe { AtomicU32::from_ptr(p as *mut u32) }.load(Ordering::Acquire),
            None => NONE,
        }
    }

    /// heads の写し (書き手、 行の lock の下): (糸, 最新の entry (prev は 0 = 読まない))。
    #[inline]
    fn head_copy(&self, slot: u32) -> Option<(u32, Entry)> {
        let p = self.heads.slot_ptr(slot)?;
        let link = unsafe { AtomicU32::from_ptr(p as *mut u32) }.load(Ordering::Acquire);
        if link == NONE {
            return None;
        }
        unsafe {
            let fd = std::ptr::read(p.add(8) as *const u32);
            Some((
                link - 1,
                Entry {
                    flags: fd >> 24,
                    depth: fd & DEPTH_MASK,
                    eid: std::ptr::read(p.add(4) as *const u32),
                    prev: 0,
                    jump: std::ptr::read(p.add(12) as *const u32),
                    time: std::ptr::read(p.add(16) as *const u64),
                    value: std::ptr::read(p.add(24) as *const u64),
                },
            ))
        }
    }

    /// 場所 `slot` の最新を entry `link` (`e` はその中身、 None なら空にする) にする。
    fn set_head(&self, slot: u32, link: u32, e: Option<&Entry>) -> io::Result<()> {
        let Some(p) = self.heads.slot_ptr(slot) else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "hist: slot beyond the heads"));
        };
        unsafe {
            if let Some(e) = e {
                std::ptr::write(p.add(4) as *mut u32, e.eid);
                std::ptr::write(p.add(8) as *mut u32, (e.flags << 24) | (e.depth & DEPTH_MASK));
                std::ptr::write(p.add(12) as *mut u32, e.jump);
                std::ptr::write(p.add(16) as *mut u64, e.time);
                std::ptr::write(p.add(24) as *mut u64, e.value);
            }
            AtomicU32::from_ptr(p as *mut u32).store(if e.is_some() { link } else { NONE }, Ordering::Release);
        }
        self.heads.hi.fetch_max(slot + 1, Ordering::AcqRel);
        self.head_dirty.lock().unwrap_or_else(|p| p.into_inner()).push(slot);
        Ok(())
    }

    /// heads を file から戻せなかったか (呼び手は開いた後に [`Self::relink`] する)。
    /// heads に予約した場所の数 (2^32 = 全部。 小さければ大きな予約を断られて予約し直した)。
    pub fn heads_reserved_slots(&self) -> u64 {
        self.heads.slots()
    }

    pub fn heads_loaded(&self) -> bool {
        self.heads_loaded.load(Ordering::Acquire)
    }

    pub fn heads_stale(&self) -> bool {
        self.heads_stale.load(Ordering::Acquire)
    }

    /// きれいに閉じる時 (書き手の居ない所): heads を file に置く (印 = 書き出した entry の数)。
    pub fn persist_heads(&self) -> io::Result<()> {
        self.drain();
        if self.readonly {
            return Ok(());
        }
        self.write_out(false)?;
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
            self.heads.persist(&head_path(&self.dir, self.hid), u64::from(l))?;
            self.reset_hlog(l)?;
        }
        // デッキの log が並びの 2 倍より大きければ書き直す
        let size = std::fs::metadata(deck_path(&self.dir, self.hid)).map(|m| m.len()).unwrap_or(0);
        let live: usize = self.edecks.read().unwrap_or_else(|p| p.into_inner()).values().map(|d| d.diffs.len() * 16 + 64).sum();
        if size > 2 * live as u64 + 4096 && self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).is_empty() {
            self.rewrite_decks(l)?;
        }
        Ok(())
    }

    /// 場所 `slot` の鎖で、 identity `eid` の最新の entry (前の住人へは最初の entry の飛び糸でたどる)。
    fn latest_of(&self, slot: u32, eid: u32) -> Option<(u32, Entry)> {
        let mut cur = self.at(self.head(slot));
        while let Some((idx, e)) = cur {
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
    fn first_of(&self, mut idx: u32, mut e: Entry) -> (u32, Entry) {
        while e.depth > 0 {
            let next = if e.jump != NONE && e.jump != e.prev { e.jump } else { e.prev };
            match self.at(next) {
                Some((i, n)) => {
                    idx = i;
                    e = n;
                }
                None => break,
            }
        }
        (idx, e)
    }

    /// 鎖 (時刻の順) で、 時刻 `t` 以下の最新の entry と、 その次の entry (無ければ None)。 `from` は identity の最新。
    fn floor(&self, from: (u32, Entry), t: u64) -> (Option<(u32, Entry)>, Option<Entry>) {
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
            {
                idx = ji;
                e = je;
                next = None;
                continue;
            }
            match back {
                Some((pi, pe)) => {
                    next = Some(e);
                    idx = pi;
                    e = pe;
                }
                None => return (None, Some(e)),
            }
        }
    }

    /// 足す entry の糸と印を決める (場所 `slot` の鎖を読む)。 足さない (同じ書き込み / 値が変わらない) なら None。
    fn plan(&self, slot: u32, eid: u32, v: u64, time: u64, extra: u32, absent: bool) -> Option<Plan> {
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
                if extra & flag::OBSERVED == 0 && time <= le.time {
                    // 同じ時刻・同じ値の entry があれば足さない (再生・当て直し)。 時刻だけ同じで値が違うのは別の書き込み: 時刻を詰める
                    // 所で logical を切った (壁時計が戻っていた間、 HLC は wall を止めて logical を増やす) / 時計の entry (`OBSERVED`)
                    let (fl, _) = self.floor(self.at(li + 1).unwrap_or((li, le)), time);
                    if fl.is_some_and(|(_, f)| f.time == time && f.value == v && f.flags & flag::OBSERVED == 0) {
                        return None;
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
                if le.value == v && extra & flag::BASE == 0 && time >= le.time {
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
                    if b.value == v && extra & flag::BASE == 0 {
                        return None; // 土台と同じ値 = 変更ではない
                    }
                    (NONE, (b.fd & DEPTH_MASK) + 1, NONE, 0)
                }
                None => {
                    if absent {
                        return None; // 値の無い所を外す = 変更ではない
                    }
                    (NONE, 0, head, flag::FIRST)
                }
            },
        };
        Some(Plan {
            prev,
            depth,
            jump,
            flags: flags | flag::VALID | extra,
            disordered,
            to_head: latest.is_none() || latest.is_some_and(|(li, _)| head == li + 1),
            old: latest.map(|(_, e)| e.value).or_else(|| self.base_of(eid).map(|b| b.value)).unwrap_or(ABSENT),
        })
    }

    /// 調べ用: identity `eid` の entry を位置の順に全部 (位置, 印, 深さ, prev, 時刻, 値)。
    #[doc(hidden)]
    pub fn raw_entries(&self, eid: u32) -> Vec<(u32, u32, u32, u32, u64, u64)> {
        (self.boundary()..self.len()).filter_map(|i| self.valid(i).filter(|e| e.eid == eid).map(|e| (i, e.flags, e.depth, e.prev, e.time, e.value))).collect()
    }

    /// 案 E の控えの間隔の下限。
    pub fn set_e_kmin(&self, k: usize) {
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        self.e_kmin.store(k.max(1), Ordering::Release);
        self.forget_decks();
    }

    /// 案 E: (係の今の遅れ, 遅れの最大, 差分の並びの memory)。
    pub fn e_stats(&self) -> (u32, u32, usize) {
        let lag = self.len().saturating_sub(self.linked_upto.load(Ordering::Acquire));
        let b = self.edecks.read().unwrap_or_else(|p| p.into_inner()).values().map(|d| d.bytes()).sum();
        (lag, self.e_lag_max.swap(0, Ordering::AcqRel), b)
    }

    /// 測り用: 案 E の値ごとの (値, 差分の数, 差分の容量, 控えの数, 控えの eid の数の合計)。
    pub fn e_deck_detail(&self) -> Vec<DeckDetail> {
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
    #[cfg(feature = "spin-w-bench")]
    pub fn probe_dependent_reads(&self, n: u32) -> f64 {
        let lo = self.boundary();
        let len = self.len().saturating_sub(lo).max(1);
        let mut x = 0x2545_F491_4F6C_DD1Du64;
        let t = std::time::Instant::now();
        for _ in 0..n {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let idx = lo + (x % u64::from(len)) as u32;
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
        let v = value.unwrap_or(ABSENT);
        let idx = self.alloc()?;
        // `top` (見た最大の時刻) は書き手が触らない (書き手どうしが 1 つの line を取り合う)。 繋ぐ係が繋いだ分の最大で上げる
        self.write_body(idx, &Entry { flags: flag::VALID | flag::LAZY | extra, depth: 0, eid, prev: NONE, jump: slot, time, value: v });
        Ok(true)
    }

    /// 案 E の係: [繋いだ所, len) を位置の順に繋ぐ (書き終わっていない entry の手前で止まる)。 繋いだ数。 読み手も呼ぶ (手伝う)。
    pub fn catch_up(&self) -> usize {
        self.catch_up_behind(0, 0)
    }

    /// 案 E の係の 1 回: 遅れが `start` 件に届いていなければ何もしない。 繋ぐのは末尾から `gap` 件手前まで (書き手が書いている entry と同じ
    /// cache line を係が読み書きして行き来させないように)。
    fn catch_up_behind(&self, start: u32, gap: u32) -> usize {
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
        let mut done = 0usize;
        loop {
            probe!(LOCKS, 1);
            let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
            let mut i = self.linked_upto.load(Ordering::Acquire);
            if i >= n {
                return done;
            }
            let stop = n.min(i.saturating_add(LINK_CHUNK));
            let start = i;
            let mut stuck = false;
            let mut top = 0u64;
            while i < stop {
                let Some(e) = self.valid(i) else {
                    // 書き終わっていない: 待つ。 長く止まったら場所を取って書けなかった穴として飛ばす
                    let mut st = self.e_stuck.lock().unwrap_or_else(|p| p.into_inner());
                    match *st {
                        Some((at, since)) if at == i && since.elapsed() > std::time::Duration::from_millis(200) => {
                            *st = None;
                            i += 1;
                            continue;
                        }
                        Some((at, _)) if at == i => {}
                        _ => *st = Some((i, std::time::Instant::now())),
                    }
                    stuck = true;
                    break;
                };
                if e.flags & flag::LAZY != 0 && e.flags & flag::VOID == 0 {
                    let _ = self.apply_e(i, e);
                }
                top = top.max(e.time);
                i += 1;
            }
            self.top.fetch_max(top, Ordering::AcqRel);
            self.linked_upto.store(i, Ordering::Release);
            done += (i - start) as usize;
            probe!(LINKED, u64::from(i - start));
            if stuck || i >= n {
                return done;
            }
        }
    }

    /// 案 E: 糸なしの entry `idx` を繋ぎ、 見た値の差分の並びに足す。
    fn apply_e(&self, idx: u32, mut e: Entry) -> io::Result<()> {
        let slot = e.jump;
        let extra = e.flags & (flag::OBSERVED | flag::DELETE | flag::BASE);
        let Some(pl) = self.plan(slot, e.eid, e.value, e.time, extra, e.value == ABSENT) else {
            let c = self.flags_cell(idx);
            c.store((c.load(Ordering::Acquire) | (flag::VOID << 24)) & !(flag::LAZY << 24), Ordering::Release);
            self.mark_entry_dirty(idx);
            return Ok(());
        };
        e.flags = pl.flags;
        e.depth = pl.depth;
        e.prev = pl.prev;
        e.jump = pl.jump;
        self.write_body(idx, &e);
        if pl.disordered {
            self.relink_slot(slot, idx)?;
        } else if pl.to_head {
            self.set_head(slot, idx + 1, Some(&e))?;
        }
        if self.e_observed.load(Ordering::Acquire) && pl.old != e.value {
            let kmin = self.e_kmin.load(Ordering::Relaxed);
            let mut decks = self.edecks.write().unwrap_or_else(|p| p.into_inner());
            for (val, inn) in [(pl.old, false), (e.value, true)] {
                if val != ABSENT
                    && !decks.contains_key(&val)
                    && self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).contains_key(&val)
                {
                    // log にあってまだ読んでいない並び: 読む時に足す差分として持ち、 log にも書き足す
                    let x = Diff { time: e.time, idx_in: (idx << 1) | u32::from(inn), eid: e.eid };
                    self.deck_lazy_tail.lock().unwrap_or_else(|p| p.into_inner()).entry(val).or_default().push(x);
                    self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()).push(DeckOp::Diff(val, x));
                    continue;
                }
                if val != ABSENT
                    && let Some(d) = decks.get_mut(&val)
                {
                    let x = Diff { time: e.time, idx_in: (idx << 1) | u32::from(inn), eid: e.eid };
                    d.push(x, kmin);
                    self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()).push(DeckOp::Diff(val, x));
                }
            }
        }
        Ok(())
    }

    /// 案 E: 時点 `t` に値 `v` だった eid。 末尾を繋いでから、 値の差分の並び (無ければ係を止めて作る。 書き手は止めない) の手前の控え
    /// + K 以内の差分。
    pub fn pull_at_e(&self, v: u64, t: u64) -> Result<Vec<u32>, TooOld> {
        if t < self.horizon() {
            return Err(TooOld { horizon: self.horizon() });
        }
        self.drain();
        loop {
            {
                let decks = self.edecks.read().unwrap_or_else(|p| p.into_inner());
                if let Some(d) = decks.get(&v) {
                    return Ok(d.at(t));
                }
            }
            // log にあってまだ読んでいない並び: 読む
            if self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).contains_key(&v) {
                let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
                if self.load_lazy(v) {
                    continue;
                }
            }
            // 最初に見た値: 作る (書き手も係も止めない)。 作った後に形の切り替えで捨てられたら作り直す
            self.observe_e(&[v]);
        }
    }

    /// 案 E: 値 `vs` (まだ並びの無い物) の差分の並びを 1 回の走査で作る。 作った数を返す。 書き手も係も止めない: 繋いだ所 n0 までを lock の
    /// 外でなめ、 係を止めて (apply_lock) [n0, 繋いだ所) をなめてから入れる (入れた後に繋いだ entry は係が足す)。
    pub fn observe_e(&self, vs: &[u64]) -> usize {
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
        self.e_observed.store(true, Ordering::SeqCst);
        let n0 = self.linked_upto.load(Ordering::Acquire);
        let mut raw = vec![Vec::new(); want.len()];
        self.scan_decks(&want, 0, n0, &mut raw);
        // 捨てた区間の後は、 土台がその値の identity を最初の束に
        let mut init: Vec<Vec<u32>> = vec![Vec::new(); want.len()];
        if let Some(t) = self.trim_state() {
            for b in t.base.iter().filter(|b| b.value != ABSENT) {
                if let Ok(i) = want.binary_search(&b.value) {
                    init[i].push(b.eid);
                }
            }
        }
        // 並べて控えを作るのも lock の外 (値 10 種 × 束 10 万だと秒の桁: 係を止めない)
        let kmin = self.e_kmin.load(Ordering::Relaxed);
        let mut built: Vec<EDeck> = raw
            .into_iter()
            .zip(init)
            .map(|(mut r, init)| {
                r.sort_unstable_by_key(|x| (x.time, x.idx_in >> 1));
                EDeck::from_sorted_with(init, r, kmin)
            })
            .collect();
        #[cfg(test)]
        if self.test_link_mid.load(Ordering::Relaxed) {
            self.catch_up();
        }
        // 係を止めて [n0, 繋いだ所) を足してから入れる (入れた後に繋いだ entry は係が足す)
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        let n1 = self.linked_upto.load(Ordering::Acquire);
        let mut tail = vec![Vec::new(); want.len()];
        self.scan_decks(&want, n0, n1, &mut tail);
        let mut decks = self.edecks.write().unwrap_or_else(|p| p.into_inner());
        let mut made = 0;
        for ((v, mut d), mut t) in want.into_iter().zip(built.drain(..)).zip(tail) {
            if decks.contains_key(&v) {
                continue;
            }
            t.sort_unstable_by_key(|x| (x.time, x.idx_in >> 1));
            for x in t {
                d.push(x, kmin);
            }
            self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()).push(DeckOp::Observe(v, d.clone()));
            decks.insert(v, d);
            made += 1;
        }
        made
    }

    /// 読む前に末尾を繋ぐ (末尾が無ければ atomic 2 回)。
    pub fn drain(&self) {
        // 末尾を繋ぐ (係を手伝う)
        self.catch_up();
    }

    /// identity `eid` (場所 `slot`) の時点 `t` の値。 `t` が地平より前なら [`TooOld`]。
    pub fn value_at(&self, slot: u32, eid: u32, t: u64) -> Result<At, TooOld> {
        self.drain();
        if t < self.horizon() {
            return Err(TooOld { horizon: self.horizon() });
        }
        // 鎖を捨てた区間までたどった (残した entry がどれも t より後 / 残した entry が無い) 時の答えは土台 (捨てた中の最新 = 地平以前)
        let base = |next: Option<Entry>| match self.base_of(eid) {
            Some(b) if b.time <= t => {
                At { value: (b.value != ABSENT).then_some(b.value), seq: Some(b.fd & DEPTH_MASK), uncertain: next.is_some_and(|n| n.flags & flag::OBSERVED != 0) }
            }
            _ => At { value: None, seq: None, uncertain: next.is_some_and(|n| n.flags & flag::OBSERVED != 0) },
        };
        let Some(latest) = self.latest_of(slot, eid) else {
            return Ok(base(None));
        };
        // 飛んだ後は必ず prev で 1 歩以上戻ってから止まるので、 floor の返す 「次」 は答えた entry の 1 つ後
        let (fl, next) = self.floor(latest, t);
        let uncertain = next.is_some_and(|n| n.flags & flag::OBSERVED != 0);
        Ok(match fl {
            Some((_, e)) => At { value: (e.value != ABSENT).then_some(e.value), seq: Some(e.depth), uncertain },
            None => base(next),
        })
    }

    /// identity `eid` の `n` 回目の entry (最初 = 0)。
    pub fn at_seq(&self, slot: u32, eid: u32, n: u32) -> Option<Change> {
        self.drain();
        // 土台 (捨てた区間の中の最新): その回の変更として答える。 それより前の回は捨てた
        let from_base = || self.base_of(eid).filter(|b| b.fd & DEPTH_MASK == n).map(|b| b.change());
        let Some((mut idx, mut e)) = self.latest_of(slot, eid) else {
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
            let Some((i, ne)) = self.at(next) else {
                return from_base();
            };
            idx = i;
            e = ne;
        }
        let _ = idx;
        Some(change(&e))
    }

    /// identity `eid` の変更の一覧 (古い順)。
    pub fn history(&self, slot: u32, eid: u32) -> Vec<Change> {
        self.drain();
        let mut out = Vec::new();
        let mut cur = self.latest_of(slot, eid);
        let mut to_base = cur.is_none();
        while let Some((_, e)) = cur {
            out.push(change(&e));
            if e.depth == 0 {
                break;
            }
            cur = self.at(e.prev);
            // 前を捨てた区間に置いた: 土台が前の変更
            to_base = cur.is_none();
        }
        if to_base && let Some(b) = self.base_of(eid) {
            out.push(b.change());
        }
        out.reverse();
        out
    }

    /// [`Self::scan_deck`] の値をいくつも (`vs` は昇順)。 値 `vs[i]` の差分を `out[i]` に。
    fn scan_decks(&self, vs: &[u64], lo: u32, hi: u32, out: &mut [Vec<Diff>]) {
        let pick = |x: u64| if vs.len() == 1 { (vs[0] == x).then_some(0) } else { vs.binary_search(&x).ok() };
        for idx in lo.max(self.boundary())..hi {
            // 場所を取って書き終わっていない entry は書き終わるのを待って読む (場所を取って書けなかった穴 (伸ばせなかった) は 10 ms で諦める)
            let mut e = self.valid(idx);
            if e.is_none()
                && self.sec(idx >> self.shift).is_some_and(|m| ((idx & ((1 << self.shift) - 1)) as usize + 1) * ENTRY <= m.committed())
            {
                let t0 = std::time::Instant::now();
                while e.is_none() && t0.elapsed() < std::time::Duration::from_millis(10) {
                    std::hint::spin_loop();
                    e = self.valid(idx);
                }
            }
            let Some(e) = e else { continue };
            if e.flags & (flag::VOID | flag::LAZY) != 0 {
                continue;
            }
            // 土台 (捨てた entry の最新) より時刻の古い entry: 地平以後はどの時点でも土台が勝つ (残した区間にある時刻の戻る entry。
            // 鎖でその次の entry は捨てた区間に居て、 抜ける差分が並びに来ない)。 土台が最初の束に入っているので差分を足さない
            if self.base_with_absent(e.eid).is_some_and(|b| b.time > e.time) {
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
                out[i].push(Diff { time: e.time, idx_in: idx << 1, eid: e.eid });
            }
            if let Some(i) = pick(e.value) {
                out[i].push(Diff { time: e.time, idx_in: (idx << 1) | 1, eid: e.eid });
            }
        }
    }


    // ─── 「ここまで作った」 印 (鎖とデッキを file に置き、 開く時は印より後だけを足す) ───

    /// 開く時: heads の土台 (きれいに閉じた時の file、 印 S) を貼り、 差分の log を S から順に当てて最後の印 M を返す。 各差分は当てる前に
    /// entry と突き合わせる (heads の写しと entry が違えば、 そこで止める)。 土台も log も無ければ None。
    fn restore_heads(&self, limit: u64) -> Option<u32> {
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
        let Some(b) = log else { return Some(m as u32) };
        if log_base != Some(m) {
            // log は別の土台の物 (土台を置き直した後に log を置き直す前に落ちた): 土台だけ
            return Some(m as u32);
        }
        for (kind, pay, _) in read_records(&b, HLOG_HEADER) {
            if kind != HLOG_DELTA || pay.len() < 8 {
                break;
            }
            let from = u32::from_le_bytes(pay[0..4].try_into().unwrap());
            let to = u32::from_le_bytes(pay[4..8].try_into().unwrap());
            if u64::from(from) != m || u64::from(to) < m || u64::from(to) > limit || (pay.len() - 8) % 8 != 0 {
                break;
            }
            // (場所, 糸)。 heads の写しは糸の指す entry から作る。 突き合わせ: 糸の指す entry が在って繋いである (印より前の entry は
            // 書き出してから差分を置いた)。 無い / 繋いでいない (印だけ届いた) なら、 そこで止める
            let mut recs: Vec<(u32, u32, Option<Entry>)> = Vec::with_capacity((pay.len() - 8) / 8);
            let mut ok = true;
            for c in pay[8..].chunks_exact(8) {
                let slot = u32::from_le_bytes(c[0..4].try_into().unwrap());
                let link = u32::from_le_bytes(c[4..8].try_into().unwrap());
                if self.heads.slot_ptr(slot).is_none() {
                    ok = false;
                    break;
                }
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
                let p = self.heads.slot_ptr(slot).expect("slot");
                unsafe {
                    if let Some(e) = e {
                        std::ptr::write(p.add(4) as *mut u32, e.eid);
                        std::ptr::write(p.add(8) as *mut u32, (e.flags << 24) | (e.depth & DEPTH_MASK));
                        std::ptr::write(p.add(12) as *mut u32, e.jump);
                        std::ptr::write(p.add(16) as *mut u64, e.time);
                        std::ptr::write(p.add(24) as *mut u64, e.value);
                    }
                    AtomicU32::from_ptr(p as *mut u32).store(link, Ordering::Release);
                }
                self.heads.hi.fetch_max(slot + 1, Ordering::AcqRel);
            }
            m = u64::from(to);
            if std::env::var_os("ENCHU_HIST_DEBUG").is_some() {
                eprintln!("[hist debug] delta {from} -> {to}");
            }
        }
        if std::env::var_os("ENCHU_HIST_DEBUG").is_some() {
            eprintln!("[hist debug] restore: base {base:?} log base {log_base:?} -> mark {m} (limit {limit})");
        }
        Some(m as u32)
    }

    /// heads の差分の log を土台 `base` で置き直す (空にする)。
    fn reset_hlog(&self, base: u32) -> io::Result<()> {
        if self.readonly {
            return Ok(());
        }
        let mut h = vec![0u8; HLOG_HEADER];
        h[0..4].copy_from_slice(HLOG_MAGIC);
        h[4..8].copy_from_slice(&u32::from(self.hid).to_le_bytes());
        h[8..16].copy_from_slice(&u64::from(base).to_le_bytes());
        crate::db_files::write_atomic_parts(&hlog_path(&self.dir, self.hid), &[&h])
    }

    /// 開く時: デッキの log の件の頭だけを最後の印までなめて、 値ごとの件の場所を覚える (中身は最初に問われた時に読む:
    /// [`Self::load_lazy`])。 確かめは最後から 2 つ目の印より後の件だけ (それより前は書き足した時に fsync した)。 印より後の切れた /
    /// 壊れた書き足しは捨てる。
    fn load_decks(&self) {
        use std::os::unix::fs::FileExt;
        let path = deck_path(&self.dir, self.hid);
        let Ok(f) = std::fs::File::open(&path) else { return };
        let flen = f.metadata().map(|m| m.len()).unwrap_or(0);
        let mut h = [0u8; 8];
        if flen < DECK_HEADER as u64 || f.read_exact_at(&mut h, 0).is_err() || &h[0..4] != DECK_MAGIC || u32::from_le_bytes(h[4..8].try_into().unwrap()) != u32::from(self.hid) {
            return;
        }
        // 件の頭: (kind, offset, 長さ)
        let mut recs: Vec<(u32, u64, u32)> = Vec::new();
        let mut off = DECK_HEADER as u64;
        while off + 8 <= flen {
            if f.read_exact_at(&mut h, off).is_err() {
                break;
            }
            let kind = u32::from_le_bytes(h[0..4].try_into().unwrap());
            let n = u32::from_le_bytes(h[4..8].try_into().unwrap());
            let end = off + 8 + u64::from(n) + 8;
            if end > flen {
                break;
            }
            recs.push((kind, off, n));
            off = end;
        }
        let marks: Vec<usize> = recs.iter().enumerate().filter(|(_, r)| r.0 == DECK_MARK).map(|(i, _)| i).collect();
        let vstart = if marks.len() >= 2 { marks[marks.len() - 2] + 1 } else { 0 };
        for i in vstart..recs.len() {
            let (_, o, n) = recs[i];
            let mut buf = vec![0u8; 8 + n as usize + 8];
            let good = f.read_exact_at(&mut buf, o).is_ok() && sum64(&buf[..8 + n as usize]) == u64::from_le_bytes(buf[8 + n as usize..].try_into().unwrap());
            if !good {
                recs.truncate(i);
                break;
            }
        }
        let Some(last) = recs.iter().rposition(|r| r.0 == DECK_MARK) else { return };
        recs.truncate(last + 1);
        let mut index: HashMap<u64, Vec<(u64, u32)>> = HashMap::new();
        let mut mark = 0u32;
        for &(kind, o, n) in &recs {
            let mut v8 = [0u8; 8];
            match kind {
                DECK_OBSERVE if f.read_exact_at(&mut v8, o + 8).is_ok() => {
                    index.insert(u64::from_le_bytes(v8), vec![(o, n)]);
                }
                DECK_DIFFS if f.read_exact_at(&mut v8, o + 8).is_ok() => {
                    if let Some(x) = index.get_mut(&u64::from_le_bytes(v8)) {
                        x.push((o, n));
                    }
                }
                DECK_MARK => {
                    let mut m4 = [0u8; 4];
                    if f.read_exact_at(&mut m4, o + 8).is_ok() {
                        mark = u32::from_le_bytes(m4);
                    }
                }
                DECK_RESET => index.clear(),
                _ => {}
            }
        }
        let (lo, ln) = (recs[last].1, recs[last].2);
        if !self.readonly
            && let Ok(w) = std::fs::OpenOptions::new().write(true).open(&path)
        {
            // 最後の印より後 (書き足しの途中で落ちた) を切る
            let _ = w.set_len(lo + 8 + u64::from(ln) + 8);
            let _ = w.sync_all();
        }
        if !index.is_empty() {
            self.e_observed.store(true, Ordering::SeqCst);
        }
        *self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()) = index;
        *self.deck_mark.lock().unwrap_or_else(|p| p.into_inner()) = Some(mark);
    }

    /// まだ log から読んでいない値 `v` の並びを読む (呼び手が繋ぐ lock を持つ)。 読んだら true。
    fn load_lazy(&self, v: u64) -> bool {
        use std::os::unix::fs::FileExt;
        let Some(recs) = self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).remove(&v) else { return false };
        let tail = self.deck_lazy_tail.lock().unwrap_or_else(|p| p.into_inner()).remove(&v).unwrap_or_default();
        let kmin = self.e_kmin.load(Ordering::Relaxed);
        let Ok(f) = std::fs::File::open(deck_path(&self.dir, self.hid)) else { return false };
        let mut deck: Option<EDeck> = None;
        for (o, n) in recs {
            let mut buf = vec![0u8; 8 + n as usize + 8];
            if f.read_exact_at(&mut buf, o).is_err() || sum64(&buf[..8 + n as usize]) != u64::from_le_bytes(buf[8 + n as usize..].try_into().unwrap()) {
                return false; // 壊れた: 並びは作り直す (最初に見た時のように)
            }
            let kind = u32::from_le_bytes(buf[0..4].try_into().unwrap());
            let pay = &buf[8..8 + n as usize];
            match kind {
                DECK_OBSERVE => deck = read_observe(pay).map(|(_, d)| d),
                DECK_DIFFS => {
                    let cnt = u32::from_le_bytes(pay[8..12].try_into().unwrap()) as usize;
                    if let Some(d) = deck.as_mut() {
                        for i in 0..cnt {
                            let o = 12 + i * 16;
                            d.push(
                                Diff {
                                    time: u64::from_le_bytes(pay[o..o + 8].try_into().unwrap()),
                                    idx_in: u32::from_le_bytes(pay[o + 8..o + 12].try_into().unwrap()),
                                    eid: u32::from_le_bytes(pay[o + 12..o + 16].try_into().unwrap()),
                                },
                                kmin,
                            );
                        }
                    }
                }
                _ => {}
            }
        }
        let Some(mut d) = deck else { return false };
        for x in tail {
            d.push(x, kmin);
        }
        self.edecks.write().unwrap_or_else(|p| p.into_inner()).insert(v, d);
        true
    }

    /// まだ log から読んでいない並びを全部読む (呼び手が繋ぐ lock を持つ: 古い区間を捨てる前 / 書き直す前)。
    fn load_all_lazy(&self) {
        let vs: Vec<u64> = self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).keys().copied().collect();
        for v in vs {
            self.load_lazy(v);
        }
    }

    /// 並びの数 (読んだ物 + log にあってまだ読んでいない物)。
    pub fn deck_count(&self) -> usize {
        self.edecks.read().unwrap_or_else(|p| p.into_inner()).len() + self.deck_lazy.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    /// デッキの log を今の並び (と印 `l`) で書き直す (呼び手が繋ぐ lock を持つ / 書き手の居ない所)。 書き足し待ちは捨てる (今の並びに入っている)。
    fn rewrite_decks(&self, l: u32) -> io::Result<u64> {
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
        put_record(&mut b, DECK_MARK, &l.to_le_bytes());
        let tmp = deck_tmp_path(&self.dir, self.hid);
        {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&b)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, deck_path(&self.dir, self.hid))?;
        if let Ok(d) = std::fs::File::open(self.dir.join("hist")) {
            let _ = d.sync_all();
        }
        self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()).clear();
        *self.deck_mark.lock().unwrap_or_else(|p| p.into_inner()) = Some(l);
        Ok(b.len() as u64)
    }

    /// 開いた後 (書き手、 WAL の再生の前): 戻せた印 M より後の entry を糸なしに戻し (次に繋ぐ)、 デッキの印が M より前なら間の差分を
    /// 足す。 戻せなかった時は全部を繋ぎ直し、 土台を置き直す。 (繋ぎ直した数, 全部を繋ぎ直したか)。
    pub fn finish_open(&self, slot_of: impl Fn(u32) -> u32) -> io::Result<(u32, bool)> {
        if self.readonly {
            return Ok((0, false));
        }
        let rm = self.restored_mark.load(Ordering::Acquire);
        if rm == u64::MAX {
            self.relink(&slot_of)?;
            self.rebase()?;
            return Ok((self.len(), true));
        }
        let m = rm as u32;
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        let from = m.max(self.boundary());
        // 1. 印より後の entry を場所ごとに集める (書き出していない page が抜けた穴は飛ばす。 繋いでいた物は slot_of で場所を出す)
        let end = self.mapped_end();
        let mut top = from;
        let mut by_slot: HashMap<u32, Vec<u32>> = HashMap::new();
        for idx in from..end {
            let Some(e) = self.valid(idx) else { continue };
            top = idx + 1;
            if e.flags & flag::VOID != 0 {
                continue;
            }
            let slot = if e.flags & flag::LAZY != 0 { e.jump } else { slot_of(e.eid) };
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
        let mut fast: Vec<u32> = Vec::new();
        for &slot in &slots {
            let head_time = self.head_copy(slot).map_or(0, |(_, e)| e.time);
            let ok = by_slot[&slot].iter().all(|&i| self.valid(i).is_some_and(|e| e.time > head_time && e.flags & flag::OBSERVED == 0));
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
            let raw = if e.flags & flag::LAZY != 0 {
                e
            } else {
                // 繋いでいた物は糸なしに戻す (印の heads から繋ぎ直す)
                let r = Entry {
                    flags: flag::VALID | flag::LAZY | (e.flags & (flag::OBSERVED | flag::DELETE | flag::BASE)),
                    depth: 0,
                    eid: e.eid,
                    prev: NONE,
                    jump: slot_of(e.eid),
                    time: e.time,
                    value: e.value,
                };
                self.write_body(idx, &r);
                r
            };
            self.apply_e(idx, raw)?;
        }
        for slot in slow {
            let mut items: Vec<(u32, u64, u32)> = Vec::new();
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
        self.disordered.store(false, Ordering::Release);
        // 3. デッキ: 印より前の所から末尾までの差分を足す (同じ差分は並びが落とす)。 log が無ければ並びは無い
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
                    a.sort_unstable_by_key(|x| (x.time, x.idx_in >> 1));
                    if let Some(d) = decks.get_mut(&v) {
                        for x in a {
                            d.push(x, kmin);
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

    /// 全部を繋ぎ直した後: 今の heads を土台 (印 = 繋いだ所) に置き、 差分の log とデッキの log を置き直す。
    pub fn rebase(&self) -> io::Result<()> {
        if self.readonly {
            return Ok(());
        }
        let _ck = self.ckpt_lock.lock().unwrap_or_else(|p| p.into_inner());
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        let l = self.linked_upto.load(Ordering::Acquire);
        self.flush_sections(false)?;
        self.heads.persist(&head_path(&self.dir, self.hid), u64::from(l))?;
        self.reset_hlog(l)?;
        self.head_dirty.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.rewrite_decks(l)?;
        self.mark.store(l, Ordering::Release);
        Ok(())
    }

    /// heads の土台を今の印で置き直して差分の log を空にする (log が大きくなった時 / 古い区間を捨てた後: 差分が捨てた区間の entry を
    /// 指したまま残らないように)。 繋ぐ lock の下で、 印 = 繋いだ所の heads を置く (その前に entry を書き出す)。
    fn rebase_heads(&self) -> io::Result<()> {
        let _ck = self.ckpt_lock.lock().unwrap_or_else(|p| p.into_inner());
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        let l = self.linked_upto.load(Ordering::Acquire);
        self.flush_sections(false)?;
        self.heads.persist(&head_path(&self.dir, self.hid), u64::from(l))?;
        self.reset_hlog(l)?;
        self.head_dirty.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.mark.store(l, Ordering::Release);
        // デッキの log の印が l より前なら、 書き足し待ちを書いて印を l に (heads と揃える)
        let ops = std::mem::take(&mut *self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()));
        let mut b = Vec::new();
        encode_deck_ops(&ops, &mut b);
        put_record(&mut b, DECK_MARK, &l.to_le_bytes());
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new().append(true).open(deck_path(&self.dir, self.hid))?;
            f.write_all(&b)?;
            f.sync_data()?;
        }
        *self.deck_mark.lock().unwrap_or_else(|p| p.into_inner()) = Some(l);
        Ok(())
    }

    /// 書き出した印 (この位置より前の entry の糸・heads・デッキは file にある)。
    pub fn checkpoint_mark(&self) -> u32 {
        self.mark.load(Ordering::Acquire)
    }

    /// 開く時に戻せた印 (None = 全部を繋ぎ直した)。
    pub fn restored_mark(&self) -> Option<u32> {
        let m = self.restored_mark.load(Ordering::Acquire);
        (m != u64::MAX).then_some(m as u32)
    }

    /// 区間の file を書き出す (`all` = commit 済み全域)。 境 (掴んだ時の) より前は触らない。
    fn flush_sections(&self, all: bool) -> io::Result<()> {
        let from = (self.boundary() >> self.shift) as usize;
        for c in self.secs[from..].iter() {
            let p = c.load(Ordering::Acquire);
            if p == 0 {
                continue;
            }
            let m = unsafe { &*(p as *const SegmentMap) };
            if all {
                m.flush_all()?;
            } else if m.flush_pending() {
                m.flush_dirty()?;
            }
        }
        Ok(())
    }

    /// 書き出し: 印 L (繋いだ所) を決めて、 entry (区間) → デッキの log (L までの書き足し + 印) → heads の差分の log (L の heads の変わった
    /// 場所だけ + 印) → header の順に書く。 L より前の糸・heads・デッキは file に揃う (開く時は L より後だけを繋ぎ直す)。 heads の file は
    /// msync しない (書き出しのたびに page が書き込みを止める形に戻り、 係が場所ごとに fault を払うのを避ける): 変わった場所の 32 B だけを
    /// log に書き足す。
    pub fn write_out(&self, all: bool) -> io::Result<()> {
        if self.readonly {
            return Ok(());
        }
        let _ck = self.ckpt_lock.lock().unwrap_or_else(|p| p.into_inner());
        // 印 L と、 L までの heads の変わった場所・デッキの書き足しを繋ぐ lock の下で取る (係が止まっている = L の状態)
        let (l, slots, recs, ops) = {
            let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
            let l = self.linked_upto.load(Ordering::Acquire);
            let mut slots = std::mem::take(&mut *self.head_dirty.lock().unwrap_or_else(|p| p.into_inner()));
            slots.sort_unstable();
            slots.dedup();
            // (場所, 糸) の 8 B だけ (写しは開く時に糸の指す entry から作る)
            let mut recs = Vec::with_capacity(slots.len() * 8);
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
            let used = u64::from(self.heads.hi.load(Ordering::Acquire)) * HEAD as u64;
            if hsize > used.max(1 << 20) {
                drop(_ck);
                return self.rebase_heads();
            }
        }
        if res.is_err() {
            // 書けなかった分は次の書き出しに回す (印は進めない: 次の差分は前の印から)
            let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
            self.head_dirty.lock().unwrap_or_else(|p| p.into_inner()).extend(slots);
            let mut p = self.deck_pending.lock().unwrap_or_else(|p| p.into_inner());
            let later = std::mem::take(&mut *p);
            *p = ops;
            p.extend(later);
        }
        res
    }

    fn write_out_inner(&self, all: bool, l: u32, recs: &[u8], ops: &[DeckOp]) -> io::Result<()> {
        use std::io::Write;
        // 1. entry (L より前の糸を file に)
        self.flush_sections(all)?;
        // 2. デッキの書き足しと印
        let dm = *self.deck_mark.lock().unwrap_or_else(|p| p.into_inner());
        if !ops.is_empty() || dm != Some(l) {
            let mut b = Vec::new();
            encode_deck_ops(ops, &mut b);
            put_record(&mut b, DECK_MARK, &l.to_le_bytes());
            let mut f = std::fs::OpenOptions::new().append(true).open(deck_path(&self.dir, self.hid))?;
            f.write_all(&b)?;
            f.sync_data()?;
            *self.deck_mark.lock().unwrap_or_else(|p| p.into_inner()) = Some(l);
        }
        // 3. heads の差分 (前の印 → L)
        let m = self.mark.load(Ordering::Acquire);
        if !recs.is_empty() || m != l {
            let mut pay = Vec::with_capacity(8 + recs.len());
            pay.extend_from_slice(&m.to_le_bytes());
            pay.extend_from_slice(&l.to_le_bytes());
            pay.extend_from_slice(recs);
            let mut b = Vec::new();
            put_record(&mut b, HLOG_DELTA, &pay);
            let mut f = std::fs::OpenOptions::new().append(true).open(hlog_path(&self.dir, self.hid))?;
            f.write_all(&b)?;
            f.sync_data()?;
            self.mark.store(l, Ordering::Release);
        }
        // 4. header (len)
        self.write_header(self.len());
        self.meta.flush_all()?;
        Ok(())
    }

    pub fn has_dirty(&self) -> bool {
        let from = (self.boundary() >> self.shift) as usize;
        self.linked_upto.load(Ordering::Acquire) != self.mark.load(Ordering::Acquire)
            || !self.deck_pending.lock().unwrap_or_else(|p| p.into_inner()).is_empty()
            || self.meta.flush_pending()
            || self.secs[from..].iter().any(|c| {
            let p = c.load(Ordering::Acquire);
            p != 0 && unsafe { &*(p as *const SegmentMap) }.flush_pending()
        })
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
        self.latest_of(slot, eid).map(|(_, e)| ((e.value != ABSENT).then_some(e.value), e.time))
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

    fn mark_void(&self, idx: u32) {
        let c = self.flags_cell(idx);
        let fd = c.load(Ordering::Acquire);
        c.store(fd | (flag::VOID << 24), Ordering::Release);
        self.mark_entry_dirty(idx);
        self.voided.store(true, Ordering::Release);
    }

    /// 繋ぎ直しが要るか (時刻の戻る entry を足した / `VOID` にした)。
    pub fn needs_relink(&self) -> bool {
        self.disordered.load(Ordering::Acquire) || self.voided.load(Ordering::Acquire)
    }

    /// 鎖と heads を entry から作り直す (書き手の居ない時、 開く道だけ)。 header の `len` より後でも flags の立った entry は拾う
    /// (書き出した len の後に OS が書いた entry)。 同じ identity の同じ時刻の entry は 1 つにする。 `slot_of` は eid → 場所。
    /// 作り直した entry の数を返す。
    pub fn relink(&self, slot_of: impl Fn(u32) -> u32) -> io::Result<usize> {
        self.relink_upto(slot_of, None)
    }

    /// [`Self::relink`] の、 拾う範囲を [0, `upto`) にする形 (None = commit 済みの全域、 開く道)。 その後ろは裏の係が繋ぐ。 糸なしの
    /// entry も拾って繋ぐ (`LAZY` を落とす)。
    fn relink_upto(&self, slot_of: impl Fn(u32) -> u32, upto: Option<u32>) -> io::Result<usize> {
        // 裏の係と並ばない (どちらも鎖を書き換える)
        let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
        self.relink_locked(slot_of, upto)
    }

    /// [`Self::relink_upto`] の本体 (呼び手が `apply_lock` を握っている)。
    fn relink_locked(&self, slot_of: impl Fn(u32) -> u32, upto: Option<u32>) -> io::Result<usize> {
        // 拾う範囲: commit 済みの全域 (flags の無い所は飛ばす)
        let lo = self.boundary();
        let cap = upto.unwrap_or_else(|| self.mapped_end());
        let mut all: Vec<(u32, u32, u64, u32)> = Vec::new(); // (場所, eid, 時刻, 位置)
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
        for s in 0..self.heads.hi.load(Ordering::Acquire) {
            if self.head(s) != NONE {
                self.set_head(s, NONE, None)?;
            }
        }
        let mut rewritten = 0;
        let mut clock = self.horizon();
        // 糸は先に memory に出し (位置 → (flags | 深さ, prev, jump))、 終わりに位置の順に 1 回で書く。 場所の順に書くと file の中を
        // 飛び回って書き、 file が汚れ page の上限 (Linux の dirty_background_ratio) を越える大きさだと、 書き出された page をすぐ
        // また汚して同じ page を何十回も書く (entry 5000 万 = 1.6 GB で 712 s、 43 GB を書いた)
        let mut out = Linked { lo, v: vec![[0; 3]; (top - lo) as usize] };
        for group in all.chunk_by(|a, b| a.0 == b.0) {
            let mut items: Vec<(u32, u64, u32)> = group.iter().map(|&(_, eid, t, idx)| (eid, t, idx)).collect();
            clock = items.iter().fold(clock, |c, x| c.max(x.1));
            rewritten += self.link_slot_into(group[0].0, &mut items, Some(&mut out))?;
        }
        drop(all);
        for (i, &[fd, prev, jump]) in out.v.iter().enumerate() {
            if fd == 0 {
                continue;
            }
            let idx = lo + i as u32;
            let p = self.ptr(idx);
            unsafe {
                std::ptr::write(p.add(8) as *mut u32, prev);
                std::ptr::write(p.add(12) as *mut u32, jump);
            }
            self.flags_cell(idx).store(fd, Ordering::Release);
            self.mark_entry_dirty(idx);
        }
        self.top.fetch_max(clock, Ordering::AcqRel);
        self.len.store(top.max(self.len()), Ordering::Release);
        self.linked_upto.store(upto.unwrap_or(self.len()), Ordering::Release);
        self.clock.fetch_max(clock, Ordering::AcqRel);
        self.disordered.store(false, Ordering::Release);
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
            ("e_stuck", offset_of!(HistCol, e_stuck)),
            ("secs", offset_of!(HistCol, secs)),
            ("heads", offset_of!(HistCol, heads)),
            ("size", std::mem::size_of::<HistCol>()),
        ]
    }

    /// 作った差分の並び・控えを捨てる (次に見た時に作り直す)。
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
        // log にも 「全部捨てた」 (前の書き足し待ちは要らない)
        let mut p = self.deck_pending.lock().unwrap_or_else(|p| p.into_inner());
        p.clear();
        p.push(DeckOp::Reset);
    }

    /// 場所 `slot` の entry (`items`: (eid, 時刻, 位置)、 並びは問わない) で、 その場所の鎖と heads を作り直す: identity を最初の
    /// 時刻の順に、 identity の中は時刻の順に並べ、 同じ時刻の entry は 1 つにする (残りは `VOID`)。 繋いだ entry の数。
    fn link_slot(&self, slot: u32, items: &mut [(u32, u64, u32)]) -> io::Result<usize> {
        self.link_slot_into(slot, items, None)
    }

    /// [`Self::link_slot`]。 `out` があれば entry に書かずに `out[位置]` = (flags | 深さ, prev, jump) に出す (呼び手が位置の順に書く)。
    fn link_slot_into(&self, slot: u32, items: &mut [(u32, u64, u32)], mut out: Option<&mut Linked>) -> io::Result<usize> {
        let mut first_time: HashMap<u32, u64> = HashMap::new();
        for &(eid, t, _) in items.iter() {
            let f = first_time.entry(eid).or_insert(t);
            *f = (*f).min(t);
        }
        items.sort_unstable_by_key(|&(eid, t, idx)| (first_time[&eid], eid, t, idx));
        let mut rewritten = 0;
        let mut resident_last = NONE;
        let mut last_entry: Option<Entry> = None;
        let mut i = 0;
        while i < items.len() {
            let eid = items[i].0;
            // この identity の鎖: 深さ = 並びの位置。 糸 (位置 + 1) → (深さ, 飛び糸) を引く表
            let mut chain: Vec<u32> = Vec::new(); // 深さ → 位置
            let mut info: HashMap<u32, (u32, u32)> = HashMap::new(); // 糸 → (深さ, 飛び糸)
            // 前の entry を捨てた identity は土台から続ける (深さ・前の値・前の時刻)
            let base = self.base_of(eid);
            let depth0 = base.map_or(0, |b| (b.fd & DEPTH_MASK) + 1);
            let mut last_time: Option<u64> = base.map(|b| b.time);
            let mut last_value: Option<u64> = base.map(|b| b.value);
            while i < items.len() && items[i].0 == eid {
                let (_, t, idx) = items[i];
                i += 1;
                let mut e = self.valid(idx).expect("拾った entry");
                // 同じ時刻・同じ値 = 同じ書き込み。 値の変わらない entry (書き手は書き直しも足す) と、 identity の最初の 「値なし」 は
                // 変更ではない
                if (last_time == Some(t) && Some(e.value) == last_value)
                    || (e.flags & flag::BASE == 0 && (Some(e.value) == last_value || (last_value.is_none() && e.value == ABSENT)))
                {
                    match out.as_deref_mut() {
                        Some(o) => {
                            o.set(idx, [((e.flags | flag::VOID) << 24) | (e.depth & DEPTH_MASK), e.prev, e.jump]);
                            self.voided.store(true, Ordering::Release);
                        }
                        None => self.mark_void(idx),
                    }
                    continue;
                }
                last_time = Some(t);
                last_value = Some(e.value);
                let depth = depth0 + chain.len() as u32;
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
                    Some(o) => o.set(idx, [(e.flags << 24) | (e.depth & DEPTH_MASK), prev, jump]),
                    None => self.write(idx, &e),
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

    /// 場所 `slot` の鎖を、 鎖でたどれる entry と `also` (鎖から届かない、 今足した entry) から繋ぎ直す (時刻の戻る entry を足した
    /// 時、 行の lock の下)。 その間の読み手は途中の糸を見うる (開く道の再生・突き合わせだけが通る。 試作の限り)。
    fn relink_slot(&self, slot: u32, also: u32) -> io::Result<()> {
        let mut seen = std::collections::HashSet::new();
        let mut items: Vec<(u32, u64, u32)> = Vec::new();
        fn take(seen: &mut std::collections::HashSet<u32>, idx: u32, e: &Entry, items: &mut Vec<(u32, u64, u32)>) {
            if seen.insert(idx) && e.flags & flag::VOID == 0 {
                items.push((e.eid, e.time, idx));
            }
        }
        if let Some(e) = self.valid(also) {
            take(&mut seen, also, &e, &mut items);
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
            res = self.at(ce.jump).filter(|(ji, _)| !seen.contains(ji));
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
        self.link_slot(slot, &mut items)?;
        self.forget_decks();
        Ok(())
    }

    /// 繋いだ所 (この位置より前の entry は繋いだか外した)。
    pub fn linked_upto(&self) -> u32 {
        self.linked_upto.load(Ordering::Acquire)
    }

    /// 書いた最後の区間の終わりの位置 (区間の file の commit 済みの所まで)。
    fn mapped_end(&self) -> u32 {
        for k in (0..self.secs.len() as u32).rev() {
            if let Some(m) = self.sec(k) {
                return ((u64::from(k) << self.shift) + (m.committed() / ENTRY) as u64).min(u64::from(u32::MAX - 1)) as u32;
            }
        }
        self.boundary()
    }

    /// 時点 `t` より古い履歴を区間ごと捨てる (MariaDB の `DELETE HISTORY … BEFORE SYSTEM_TIME` と同じ立場: いつ・どれだけ捨てるかは
    /// 呼び手が決める)。 残した区間は写さない。
    ///
    /// 1. 頭から、 全部が繋いだ・書いた区間で、 entry の時刻の最大が min(t, 確定の線) 以下の区間を数える (捨てる区間)
    /// 2. 捨てる区間の中の identity ごとの最新の entry を土台にする (前の土台に重ねる)。 新しい地平 = 捨てた entry の時刻の最大
    /// 3. 土台の file を置く (一時の名前 → fsync → 付け替え: ここが確定)。 読みに新しい境・土台・地平を見せる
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
        self.catch_up();
        let linked = self.linked_upto.load(Ordering::Acquire);
        let cur = self.trim_state();
        let b0 = cur.map_or(0, |c| c.boundary >> self.shift);
        let mut h = self.horizon();
        let mut latest: HashMap<u32, (u64, u32, BaseRec), std::hash::BuildHasherDefault<U64Hash>> = HashMap::default();
        let mut k = b0;
        let mut dropped_entries = 0u64;
        while (u64::from(k) + 1) << self.shift <= u64::from(linked) {
            let lo = k << self.shift;
            let hi = lo + (1 << self.shift);
            let mut sec_max = 0u64;
            let mut recs: Vec<(u32, BaseRec)> = Vec::new();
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
                        recs.push((i, BaseRec { eid: e.eid, fd: (e.flags << 24) | (e.depth & DEPTH_MASK), time: e.time, value: e.value }));
                    }
                    i += 1;
                }
            }
            if sec_max > limit {
                break;
            }
            dropped_entries += recs.len() as u64;
            for (pos, r) in recs {
                let key = (r.time, pos);
                match latest.get(&r.eid) {
                    Some(&(lt, lp, _)) if (lt, lp) >= key => {}
                    _ => {
                        latest.insert(r.eid, (r.time, pos, r));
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
        // 前の土台に重ねる: identity ごとに前の土台と今回の最新を (時刻, 位置) で比べて新しい方 (前の土台の位置は今回の entry のどれより
        // 前なので、 時刻が同じなら今回の方)。 区間の順に時刻が進む間は今回の最新がいつも勝つが、 時刻の戻る entry (開く時の再生 /
        // 突き合わせが末尾に足す) が後ろの区間にあると、 前に捨てた entry の方が新しい。 値なしの最新 (外した / 消した) も時刻を持つ
        // 土台として残す (読みには値なし = `base_of` は返さない): 無くすと、 さらに後ろの区間にある古い entry を次に捨てる時に比べる
        // 相手が無く、 古い値が土台になる
        let mut base: Vec<BaseRec> = match cur {
            Some(c) => c.base.iter().filter(|b| latest.get(&b.eid).is_none_or(|&(lt, _, _)| lt < b.time)).copied().collect(),
            None => Vec::new(),
        };
        base.extend(
            latest.into_values().map(|(_, _, r)| r).filter(|r| cur.and_then(|c| c.get(r.eid)).is_none_or(|b| r.time >= b.time)),
        );
        base.sort_unstable_by_key(|b| b.eid);
        let next = Trimmed { boundary: k << self.shift, horizon: h, base };
        let base_bytes = next.store(&self.dir, self.hid, || {
            #[cfg(feature = "crashsim")]
            self.test_abort_point(1);
        })?;
        #[cfg(feature = "crashsim")]
        self.test_abort_point(2);
        let bases = next.base.iter().filter(|b| b.value != ABSENT).count() as u64;
        // 見せる: 境・土台は 1 つの物で入れ替える (読み手は 1 回の読みの間 1 つを掴む)。 地平は後 (地平より後の読みは新しい境で答えられる)
        let old = self.trim.swap(Box::into_raw(Box::new(next)), Ordering::AcqRel);
        self.trimmed.store(true, Ordering::Release);
        self.horizon.fetch_max(h, Ordering::AcqRel);
        self.settled.fetch_max(h, Ordering::AcqRel);
        let t1 = std::time::Instant::now();
        // 前の境を見ていた読み手が居なくなるのを待ち、 繋ぐ係を止めてから区間を外す
        quiesce();
        let wait_ms = t1.elapsed().as_secs_f64() * 1e3;
        // 区間の pointer を外すのは繋ぐ lock の下 (係が掴んでいない時)。 map を外して file を消すのは lock の外 (32 MB の munmap と
        // unlink は数十 ms: その間読み手の末尾の繋ぎを待たせない。 pointer を外した後は誰も届かない)
        let mut gone: Vec<(u32, Box<SegmentMap>)> = Vec::new();
        {
            let _one = self.apply_lock.lock().unwrap_or_else(|p| p.into_inner());
            for s in b0..k {
                let p = self.secs[s as usize].swap(0, Ordering::AcqRel);
                if p != 0 {
                    gone.push((s, unsafe { Box::from_raw(p as *mut SegmentMap) }));
                }
            }
        }
        if !old.is_null() {
            drop(unsafe { Box::from_raw(old) });
        }
        let mut freed = 0u64;
        for (s, m) in gone {
            drop(m);
            let path = section_path(&self.dir, self.hid, s);
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                freed += std::fs::metadata(&path).map(|m| m.blocks() * 512).unwrap_or(0);
            }
            let _ = std::fs::remove_file(&path);
            #[cfg(feature = "crashsim")]
            self.test_abort_point(3);
        }
        // 区間の file の無い番号 (作る前に捨てた) は無い: 区間は書いた所までしか作らない
        // デッキは捨てた区間に合わせて古い差分を最初の束に畳み (地平以後の答えは同じ)、 log を書き直す (並びの大きさ。 履歴全体を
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
            horizon: h,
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
    /// 新しい地平 (捨てた entry の時刻の最大)
    pub horizon: u64,
    /// 捨てた区間の数と entry の数
    pub sections: u32,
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
    /// 紐ごとの読み手の印 (古い区間を外す前に、 前の境を見ていた読み手が居なくなるのを待つ)。 宣言した紐だけ作り、 落とさない
    pins: OnceLock<Box<[OnceLock<Box<PinSet>>]>>,
    /// 古い区間を捨てるのは 1 本ずつ
    pub trim_lock: Mutex<()>,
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
            pins: OnceLock::new(),
            trim_lock: Mutex::new(()),
        }
    }
}

impl Histories {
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

    /// 読み手 (と WAL の無い書き手) の掴み方: 列を掴む間、 古い区間を捨てる側はその区間を外さない (`quiesce`)。 世代を読み → 世代の数を上げ → 世代を読み直し、
    /// 変わっていれば下げてやり直す。 変わっていなければ、 入れ替えた側はこの数を見てから前の列を捨てる。
    #[inline]
    pub fn pin(&self, hid: usize) -> Option<HistPin<'_>> {
        if !self.any.load(Ordering::Acquire) {
            return None;
        }
        self.pin_slow(hid)
    }

    #[cold]
    fn pin_slow(&self, hid: usize) -> Option<HistPin<'_>> {
        let t = self.table.get()?;
        let ps = self.pins.get()?.get(hid)?.get()?;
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

    /// 切り分け用: 案 E のまま係を止める / 動かす、 周期 (µs) と動き出す遅れ (件) を変える。
    pub fn tune_linker(&self, hid: usize, run: bool, period_us: Option<u64>, start: Option<u32>) {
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
                    if c.catch_up_behind(c.linker_start.load(Ordering::Relaxed), LINKER_GAP) == 0 {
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
        self.owned.lock().unwrap_or_else(|p| p.into_inner()).push(a);
        let ps = self.pins.get_or_init(|| (0..=u16::MAX as usize).map(|_| OnceLock::new()).collect());
        ps[hid].get_or_init(|| Box::new(PinSet::new()));
        let t = self.table.get_or_init(|| (0..=u16::MAX as usize).map(|_| AtomicPtr::new(std::ptr::null_mut())).collect());
        t[hid].store(p, Ordering::Release);
        self.any.store(true, Ordering::Release);
        unsafe { &*p }
    }

    pub fn remove(&self, hid: usize) -> bool {
        let Some(t) = self.table.get() else { return false };
        let was = t[hid].swap(std::ptr::null_mut(), Ordering::AcqRel);
        if !was.is_null() {
            // 外した列の係を止める (持ち主の Arc は engine が閉じるまで残る)
            if let Some(c) = self.owned.lock().unwrap_or_else(|p| p.into_inner()).iter().find(|c| std::ptr::eq(Arc::as_ptr(c), was)) {
                Self::stop_linker(c);
            }
        }
        if !was.is_null() && self.declared().is_empty() {
            self.any.store(false, Ordering::Release);
        }
        !was.is_null()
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

    /// 案 E の値の並び: 差分が時刻の順でなく届く (控えより前に入る) 時も、 時点ごとの束が素直に数えた物と同じ。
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
                let df = Diff { time, idx_in: (i << 1) | u32::from(inn), eid };
                all.push(df);
                d.push(df, 4 + round);
            }
            // 素直に: (時刻, 位置) の順に当てる
            let mut sorted = all.clone();
            sorted.sort_unstable_by_key(|y| (y.time, y.idx_in >> 1));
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

    /// 案 E の最初の並び: 走査の後・lock の前に係が繋いだ entry も並びに入る。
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

    /// 係と読み手は場所を取ってまだ書いていない entry の手前で止まり、 書き終えたら続きから位置の順に繋ぐ (飛ばすと、 後で書かれた
    /// entry が繋がれないまま残る)。
    #[test]
    fn linking_waits_for_an_unwritten_entry() {
        let d = tmp("unwritten");
        let c = HistCol::create(&d, 1, 10, 4096).unwrap();
        c.note_raw(1, 1, Some(1), 20, 0).unwrap();
        let hole = c.alloc().unwrap(); // 場所を取って、 まだ書いていない書き手
        c.note_raw(2, 2, Some(5), 22, 0).unwrap();
        c.catch_up();
        assert_eq!(c.linked_upto.load(Ordering::Acquire), hole, "書き終わっていない entry の手前で止まる");
        c.write(hole, &Entry { flags: flag::VALID | flag::LAZY, depth: 0, eid: 1, prev: NONE, jump: 1, time: 21, value: 2 });
        c.catch_up();
        assert_eq!(c.linked_upto.load(Ordering::Acquire), c.len());
        assert_eq!(c.value_at(1, 1, 21).unwrap().value, Some(2), "後で書かれた entry も繋がる");
        assert_eq!(c.value_at(1, 1, 20).unwrap().value, Some(1));
        assert_eq!(c.value_at(2, 2, 22).unwrap().value, Some(5));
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
        for n in [0u32, 1, 2, 63, 64, 100, 199] {
            assert_eq!(c.at_seq(5, 5, n).unwrap().value, Some(n as u64));
        }
        // 場所 5 を世代 1 (eid = 1 << 20 | 5) が使い回す: 前の住人は古い eid で読める
        let y = (1 << 20) | 5;
        assert!(c.note(5, y, Some(1000), 5000, 0).unwrap());
        assert_eq!(c.value_at(5, 5, 4000).unwrap().value, Some(199));
        assert_eq!(c.value_at(5, y, 4000).unwrap().value, None);
        assert_eq!(c.value_at(5, y, 5000).unwrap().value, Some(1000));
        // デッキ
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

    /// 区間の終わりまで場所 2 (identity 2) の entry で埋める (時刻 `*t` から 1 ずつ、 値は毎回違う)。 埋めた後の時刻の最大。
    fn pad_section(c: &HistCol, t: &mut u64, v: &mut u64) -> u64 {
        while !c.len().is_multiple_of(1 << c.shift) {
            *v += 1;
            assert!(c.note(2, 2, Some(*v), *t, 0).unwrap());
            *t += 1;
        }
        *t - 1
    }

    /// 時刻の戻る entry (開く時の再生 / 突き合わせが末尾に足す) が後ろの区間にある時、 2 回に分けて捨てても地平以後の答えは捨てる前と
    /// 同じ。 区間は 16 件 (shift 4、 下限)。 identity 1 (場所 1) の entry:
    ///
    /// - 区間 0: (値の形) 時刻 5・値 50 / (値なしの形) 時刻 1・値 10、 時刻 5・値 50
    /// - 区間 1: 時刻 3 の entry (値の形は値 30、 値なしの形は外した = 値なし)。 `note` で前の時刻を渡すと、 繋ぐ時の計画 (`plan`) が
    ///   「時刻の戻る entry」 と見て場所を繋ぎ直す (`apply_e` → `relink_slot`)。 開く時の WAL の再生 (`hist_replayed` → `note_raw` →
    ///   係が繋ぐ) と同じ道で、 時刻 3 の entry の page だけ電源断で失い、 再生がそれを末尾に足し直した像。 再生は地平より後の時刻しか
    ///   足さないので、 この像は 「捨てる前の session の開く時に足され、 捨てるのはその後」。 crashsim で実際に落とす形より近道だが、
    ///   足した後の entry と鎖は同じ (違いは誰が `note_raw` を呼ぶかだけ)
    ///
    /// 他の identity (場所 2) の entry で区間を埋め、 区間 1 に時刻の大きい entry を置いて 1 回目を区間 0 で止める。 2 回目は区間 1 も
    /// 捨てる。 鎖は 時刻 3 → 時刻 5 の順なので、 地平以後の値は 50。 前の作り方は 2 回目に土台を今回の最新 (時刻 3) で時刻を比べずに
    /// 置き換え、 30 / 値なし を返した。 デッキは捨てる前に見始めた形 (畳む道 `EDeck::compact`) と、 捨てた後に初めて見る形 (残した
    /// 区間をなめて作る道 `observe_e` / `scan_decks`) の両方を見る。
    fn drop_twice_with_an_older_entry_behind(absent: bool, deck_before: bool) {
        let d = tmp(&format!("drop_older_{absent}_{deck_before}"));
        let c = HistCol::create_with(&d, 7, 0, 64, MIN_SECTION_SHIFT).unwrap();
        let tag = format!("absent={absent} deck_before={deck_before}");
        let (mut t, mut v) = (6u64, 100u64);
        // 区間 0
        if absent {
            assert!(c.note(1, 1, Some(10), 1, 0).unwrap());
        }
        assert!(c.note(1, 1, Some(50), 5, 0).unwrap());
        let max0 = pad_section(&c, &mut t, &mut v);
        // 区間 1: 時刻の戻る entry (時刻 3) と、 1 回目を止める時刻の大きい entry
        let older = if absent { None } else { Some(30) };
        assert!(c.note(1, 1, older, 3, 0).unwrap(), "{tag}: 時刻の戻る entry が鎖に残る");
        t = 1000;
        let max1 = pad_section(&c, &mut t, &mut v);
        // 区間 2 (埋めない: 2 回目を区間 1 で止める)
        assert!(c.note(2, 2, Some(1), 5000, 0).unwrap());
        // 前提: 捨てる前、 鎖は 時刻 3 → 時刻 5 の順で地平以後の値は 50、 時点 4 は時刻 3 の entry
        assert_eq!(c.value_at(1, 1, 100).unwrap().value, Some(50), "{tag}: 前提");
        assert_eq!(c.value_at(1, 1, 4).unwrap().value, older, "{tag}: 前提");
        if deck_before {
            assert_eq!(c.pull_at_e(50, 100).unwrap(), vec![1], "{tag}: 前提");
            assert!(c.pull_at_e(30, 100).unwrap().is_empty(), "{tag}: 前提");
            assert!(c.pull_at_e(10, 100).unwrap().is_empty(), "{tag}: 前提");
        }
        let see = |c: &HistCol, when: &str, t: u64| {
            assert_eq!(c.value_at(1, 1, t).unwrap().value, Some(50), "{tag} {when}: value_at t={t}");
            assert_eq!(c.pull_at_e(50, t).unwrap(), vec![1], "{tag} {when}: pull_at 50 t={t}");
            assert!(c.pull_at_e(30, t).unwrap().is_empty(), "{tag} {when}: pull_at 30 t={t}");
            assert!(c.pull_at_e(10, t).unwrap().is_empty(), "{tag} {when}: pull_at 10 t={t}");
            let h = c.history(1, 1);
            assert_eq!(h.last().map(|x| (x.time, x.value)), Some((5, Some(50))), "{tag} {when}: history {h:?}");
        };
        // 1 回目: 区間 0 だけ (区間 1 の最大は 1000 台)
        let r = c.drop_before(500, || {}).unwrap().expect("1 回目");
        assert_eq!((r.sections, r.horizon), (1, max0), "{tag}");
        see(&c, "1 回目の後", max0);
        see(&c, "1 回目の後", 4000);
        c.forget_decks();
        see(&c, "1 回目の後に作り直したデッキ", 4000);
        // 2 回目: 区間 1 も (区間 2 は埋まっていない)
        let r = c.drop_before(4000, || {}).unwrap().expect("2 回目");
        assert_eq!((r.sections, r.horizon), (1, max1), "{tag}");
        see(&c, "2 回目の後", max1);
        see(&c, "2 回目の後", 4000);
        c.forget_decks();
        see(&c, "2 回目の後に作り直したデッキ", 4000);
        assert_eq!(c.history(1, 1).len(), 1, "{tag}: 全部捨てた identity の一覧は土台だけ");
        // 開き直しても同じ (土台は file から)
        c.rebase().unwrap();
        drop(c);
        let c = HistCol::open(&d, 7, 64, false).unwrap();
        c.finish_open(|e| e).unwrap();
        see(&c, "開き直した後", 4000);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn drop_twice_keeps_the_newer_base_over_an_older_entry_behind() {
        for deck_before in [false, true] {
            drop_twice_with_an_older_entry_behind(false, deck_before);
        }
    }

    #[test]
    fn drop_twice_keeps_the_base_over_an_older_untie_behind() {
        for deck_before in [false, true] {
            drop_twice_with_an_older_entry_behind(true, deck_before);
        }
    }

    /// 同じ時刻で値の違う 2 つの entry (時刻を詰める所で logical を切った / 時計の entry) が前と後ろの区間に分かれた時: 鎖は位置の順
    /// (後ろが勝つ) なので、 2 回目に捨てた後も後ろの値。 前の土台と比べる時、 時刻が同じなら今回の方 (位置が後ろ)。 デッキを作る時も
    /// 土台と同じ時刻の entry は飛ばさない。
    #[test]
    fn drop_twice_with_the_same_time_keeps_the_later_entry() {
        for deck_before in [false, true] {
            let d = tmp(&format!("drop_same_time_{deck_before}"));
            let c = HistCol::create_with(&d, 7, 0, 64, MIN_SECTION_SHIFT).unwrap();
            let (mut t, mut v) = (6u64, 100u64);
            assert!(c.note(1, 1, Some(50), 5, 0).unwrap());
            let max0 = pad_section(&c, &mut t, &mut v);
            assert!(c.note(1, 1, Some(30), 5, 0).unwrap(), "同じ時刻で値の違う entry");
            t = 1000;
            let max1 = pad_section(&c, &mut t, &mut v);
            assert!(c.note(2, 2, Some(1), 5000, 0).unwrap());
            assert_eq!(c.value_at(1, 1, 100).unwrap().value, Some(30), "前提");
            if deck_before {
                assert_eq!(c.pull_at_e(30, 100).unwrap(), vec![1], "前提");
            }
            for (cut, horizon) in [(500u64, max0), (4000, max1)] {
                let r = c.drop_before(cut, || {}).unwrap().expect("捨てた");
                assert_eq!((r.sections, r.horizon), (1, horizon));
                assert_eq!(r.bases, 2, "土台は identity ごとに 1 つ (identity 1 と 2)");
                for fresh in [false, true] {
                    if fresh {
                        c.forget_decks();
                    }
                    for at in [horizon, 4000] {
                        let tag = format!("deck_before={deck_before} fresh={fresh} {cut} まで捨てた後 t={at}");
                        assert_eq!(c.value_at(1, 1, at).unwrap().value, Some(30), "{tag}");
                        assert_eq!(c.pull_at_e(30, at).unwrap(), vec![1], "{tag}");
                        assert!(c.pull_at_e(50, at).unwrap().is_empty(), "{tag}");
                    }
                }
                assert_eq!(c.history(1, 1).last().map(|x| x.value), Some(Some(30)));
            }
            let _ = std::fs::remove_dir_all(&d);
        }
    }

    /// 値なしの最新 (外した) が前の土台より新しく、 さらに後ろの区間にそれより古い entry がある時: 3 回に分けて捨てても地平以後は値なし。
    /// 値なしの最新を 「土台なし」 にすると 2 回目で前の土台 (時刻 5) を外した後、 3 回目に時刻 3 の entry と比べる物が無く、 時刻 3 の
    /// 値が土台になる。 値なしも時刻を持つ土台 (読みには値なし) として残す。
    #[test]
    fn drop_three_times_keeps_a_newer_untie_over_an_older_entry_behind() {
        for deck_before in [false, true] {
            let d = tmp(&format!("drop_older_3_{deck_before}"));
            let c = HistCol::create_with(&d, 7, 0, 64, MIN_SECTION_SHIFT).unwrap();
            let (mut t, mut v) = (6u64, 100u64);
            // 区間 0: 時刻 5・値 50
            assert!(c.note(1, 1, Some(50), 5, 0).unwrap());
            let max0 = pad_section(&c, &mut t, &mut v);
            // 区間 1: 時刻 200 で外す
            assert!(c.note(1, 1, None, 200, 0).unwrap());
            t = 201;
            let max1 = pad_section(&c, &mut t, &mut v);
            // 区間 2: 時刻の戻る entry (時刻 3・値 30) と時刻の大きい entry
            assert!(c.note(1, 1, Some(30), 3, 0).unwrap());
            t = 1000;
            let max2 = pad_section(&c, &mut t, &mut v);
            // 区間 3
            assert!(c.note(2, 2, Some(1), 5000, 0).unwrap());
            assert_eq!(c.value_at(1, 1, 300).unwrap().value, None, "前提");
            assert_eq!(c.value_at(1, 1, 100).unwrap().value, Some(50), "前提");
            assert_eq!(c.value_at(1, 1, 4).unwrap().value, Some(30), "前提");
            if deck_before {
                assert!(c.pull_at_e(30, 300).unwrap().is_empty(), "前提");
                assert!(c.pull_at_e(50, 300).unwrap().is_empty(), "前提");
            }
            for (cut, horizon) in [(100u64, max0), (500, max1), (4000, max2)] {
                let r = c.drop_before(cut, || {}).unwrap().expect("捨てた");
                assert_eq!((r.sections, r.horizon), (1, horizon));
                // 持っていたデッキ (畳んだ物) と、 捨てた後に作り直したデッキ (残した区間をなめる)
                for fresh in [false, true] {
                    if fresh {
                        c.forget_decks();
                    }
                    for at in [horizon, 4000] {
                        let tag = format!("deck_before={deck_before} fresh={fresh} {cut} まで捨てた後 t={at}");
                        // 時刻 200 で外すまでは 50
                        let want = (at < 200).then_some(50);
                        assert_eq!(c.value_at(1, 1, at).unwrap().value, want, "{tag}");
                        assert!(c.pull_at_e(30, at).unwrap().is_empty(), "{tag}: pull_at 30");
                        let deck = c.pull_at_e(50, at).unwrap();
                        assert_eq!(deck, if want.is_some() { vec![1] } else { vec![] }, "{tag}: pull_at 50");
                    }
                }
                // 外した所まで捨てた後の一覧は空 (値なしの土台は読みに見せない)
                let h = c.history(1, 1);
                if horizon >= 200 {
                    assert!(h.is_empty(), "deck_before={deck_before} {cut} まで捨てた後: {h:?}");
                } else {
                    assert_eq!(h.last().map(|x| x.value), Some(None), "deck_before={deck_before} {cut} まで捨てた後: {h:?}");
                }
            }
            let _ = std::fs::remove_dir_all(&d);
        }
    }
}
