//! `SegmentMap` — **1 ファイル 1 予約** の mmap primitive ([[request21]] / v10 Phase 0)。
//!
//! # 位置づけ
//!
//! v10 は DB 本体を region ごとの独立ファイル (segment) に分ける。 各 segment は
//! この型 1 個で map され、 **他の segment とファイル長も address も共有しない**。
//! 旧 `GrowableMap` (1 ファイル固定 layout の commit 高水位、 v10 で撤去) が抱えていた
//! 「末尾 region を触ると手前が全部 commit される」 (#172) はファイル長が segment
//! ごとになるので構造的に消える。
//!
//! # 設計 (= 旧 `GrowableMap` の一般化)
//!
//! - open 時に `reserve` byte の仮想アドレスを **読み取り専用の anonymous zero page**
//!   (`PROT_READ`, `MAP_ANON|MAP_PRIVATE|MAP_NORESERVE`) で予約する。 RAM / disk は 0
//!   (実測: 1 TB 予約で RSS 増 0、 64 箇所 read で +1 MB = zero-fill page 分)。
//!   **base は以後不動** — store が握る `Region` の生ポインタを無効化しない
//! - **未 commit 領域の read は 0 を返す** (= 今の sparse mmap と同じ意味論)。 したがって
//!   store の read path は無改修でよく、 **write path だけが `ensure_committed` を要る**
//!   (未 commit page への write は SIGSEGV)。 これが `GrowableMap` の `PROT_NONE` 予約
//!   (read も落ちる) との違いで、 request21 の 「store は無改修」 を成立させる要
//! - ファイルの現在長までを `MAP_FIXED | MAP_SHARED` で予約の上に重ねる (= commit)
//! - 伸長は writer だけ: `ftruncate` → 全 [0..new) を MAP_FIXED で貼り直す
//!   (macOS が隣接 slice の MAP_FIXED を EINVAL にする quirk を避ける、 `GrowableMap` と同じ)
//! - **別 process の reader** は `refresh()` でファイル長を見て自分の commit を伸ばす
//!   (縮めない = SIGBUS しない、 別 process の readonly reader の直読み契約)
//! - fd は **map 後に閉じる**。 macOS GUI app の既定 `ulimit -n 256` に数百 segment を
//!   乗せるため。 伸長 / refresh / 空き容量確認は path から開き直す
//! - #167: 伸長時に 「これから commit する分 + margin」 の空きを statvfs で確認し、
//!   足りなければ **`StorageFull` を Result で返す** (sparse の穴を書いて SIGBUS する経路が無い)
//!
//! 仮想空間の上限は実測で問題にならない (macOS 25.2 / RAM 96 GB で 64 TB の単一予約、
//! 600 × 4 GB の同時予約とも ok — request21 open question 2)。

use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

/// `SegmentMap::dirty` の空 (first = `u32::MAX` page、 last = 0 page)。
const DIRTY_NONE: u64 = (u32::MAX as u64) << 32;
/// `SegmentMap::dirty` の last (下位 32 bit)。
const DIRTY_LAST_MASK: u64 = u32::MAX as u64;

/// reservation を切り上げる単位。 **runtime の page size ではなく、 host が取りうる
/// 最大の page size** を使う。 page size は host ごとに違い (Apple Silicon = 16 KiB /
/// 大半の Linux = 4 KiB / 一部 arm64 Linux = 64 KiB)、 `create` は `initial.max(ps)` で
/// 切り上げるので、 **16 KiB 機が作った segment は宣言 size が小さくてもファイルが 16 KiB**
/// になる。 それを 4 KiB 機で開くと reservation が 4 KiB に丸まり 「file の方が大きい」 と
/// 誤判定して**一切開けない** (#276)。 reservation は address space の予約でしかないので
/// 多めに取る費用は無く、 これで DB は host 間で可搬になる。 「宣言 size より極端に大きい
/// file は壊れている」 という検査は 64 KiB の余裕を挟んだまま残る。
pub(crate) const RESERVE_ALIGN: usize = 64 * 1024;

/// 実行時の hardware page size。 macOS Apple Silicon は **16 KB**、 Linux / macOS x86_64 は
/// 4 KB。 msync の `addr` はこれで page-aligned である必要がある (4096 で揃えると
/// Apple Silicon で EINVAL)。 起動時に sysconf で取って cache。
pub(crate) fn runtime_page_size() -> usize {
    use std::sync::atomic::AtomicUsize as A;
    static CACHED: A = A::new(0);
    let cur = CACHED.load(Ordering::Relaxed);
    if cur != 0 {
        return cur;
    }
    let v = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    let ps = if v > 0 { v as usize } else { 4096 };
    CACHED.store(ps, Ordering::Relaxed);
    ps
}

/// `runtime_page_size` の log2 (page 長は 2 の冪)。 書き込みの度に page 番号を出す `mark_dirty` 用。
#[inline]
fn runtime_page_shift() -> u32 {
    use std::sync::atomic::AtomicU32;
    static CACHED: AtomicU32 = AtomicU32::new(0);
    let cur = CACHED.load(Ordering::Relaxed);
    if cur != 0 {
        return cur;
    }
    let shift = runtime_page_size().trailing_zeros();
    CACHED.store(shift, Ordering::Relaxed);
    shift
}

/// process 全体の grow 回数 / 所要時間 (bench / 診断用)。 grow は稀な経路なので atomic 2 本で十分。
static GROW_COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static GROW_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

struct GrowTimer(std::time::Instant);
impl GrowTimer {
    fn start() -> Self {
        Self(std::time::Instant::now())
    }
}
struct OpenTimer(std::time::Instant);
impl Drop for OpenTimer {
    fn drop(&mut self) {
        OPEN_COUNT.fetch_add(1, Ordering::Relaxed);
        OPEN_NANOS.fetch_add(self.0.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
}

impl Drop for GrowTimer {
    fn drop(&mut self) {
        GROW_COUNT.fetch_add(1, Ordering::Relaxed);
        GROW_NANOS.fetch_add(self.0.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
}

/// これまでの segment commit 伸長 (`grow_to`、 fast path を除く) の (回数, 合計 ns)。
pub fn grow_stats() -> (u64, u64) {
    (GROW_COUNT.load(Ordering::Relaxed), GROW_NANOS.load(Ordering::Relaxed))
}

static OPEN_COUNT: AtomicU64 = AtomicU64::new(0);
static OPEN_NANOS: AtomicU64 = AtomicU64::new(0);

/// これまでの segment file の open (open + fstat + mmap ×2) の (回数, 合計 ns)。
///
/// v10 の open 代は **file 数に比例する定数**なので、 consumer 側の 「1 コマンド 1 process」
/// 「1 process で N 個の DB」 という形だと効き方が大きい (request23)。 その内訳を
/// `examples/open_cost_bench.rs` から観測するための counter。
pub fn open_stats() -> (u64, u64) {
    (OPEN_COUNT.load(Ordering::Relaxed), OPEN_NANOS.load(Ordering::Relaxed))
}

/// 診断 counter を 0 に戻す (bench が phase ごとに測るため)。
#[doc(hidden)]
pub fn reset_stats() {
    OPEN_COUNT.store(0, Ordering::Relaxed);
    OPEN_NANOS.store(0, Ordering::Relaxed);
    GROW_COUNT.store(0, Ordering::Relaxed);
    GROW_NANOS.store(0, Ordering::Relaxed);
}

/// `open` が EMFILE (process の fd soft limit) で落ちたら、 soft limit を hard limit
/// (macOS の unlimited は `OPEN_MAX` 相当の 10240) まで上げて 1 回だけ retry する。
/// GUI app は launchd 既定で soft 256 なので、 himo 250 本超の DB を writer で開くと
/// ここを通る。 上げられなければ元の error をそのまま返す。
fn open_with_fd_retry(open: impl Fn() -> io::Result<File>) -> io::Result<File> {
    match open() {
        Err(e) if e.raw_os_error() == Some(libc::EMFILE) && raise_fd_limit() => open(),
        other => other,
    }
}

/// writer が持ち続ける fd の予算 (process 全体)。 0 = 未初期化。 初回に soft limit を hard まで
/// 上げてから **soft の半分** を予算にする (残り半分は app 自身と reader の都度 open 用)。
/// 予算を超えた segment は fd を持たず、 grow のたびに open / close する (遅いが動く)。
/// hard limit 64 の環境でも himo 定義が EMFILE で止まらないための上限。
static FD_BUDGET: AtomicUsize = AtomicUsize::new(0);
/// 現在保持している fd の数。
static FD_RETAINED: AtomicUsize = AtomicUsize::new(0);
const FD_BUDGET_MIN: usize = 8;
const FD_BUDGET_MAX: usize = 8192;

fn fd_budget() -> usize {
    let cur = FD_BUDGET.load(Ordering::Relaxed);
    if cur != 0 {
        return cur;
    }
    let _ = raise_fd_limit();
    let mut lim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    let soft = if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } == 0 {
        lim.rlim_cur as usize
    } else {
        256
    };
    let budget = (soft / 2).clamp(FD_BUDGET_MIN, FD_BUDGET_MAX);
    // 先に set_fd_budget された値があればそれを尊重
    let _ = FD_BUDGET.compare_exchange(0, budget, Ordering::AcqRel, Ordering::Acquire);
    FD_BUDGET.load(Ordering::Relaxed)
}

/// test / 診断用: 保持 fd の予算を明示する (0 は「次回 getrlimit で再計算」)。
#[doc(hidden)]
pub fn set_fd_budget(n: usize) {
    FD_BUDGET.store(n, Ordering::Release);
}

/// 現在保持している fd の数 (診断用)。
pub fn retained_fds() -> usize {
    FD_RETAINED.load(Ordering::Relaxed)
}

/// 予算内なら fd 1 枠を取る (true)。 満杯なら false。
fn try_reserve_fd_slot() -> bool {
    let budget = fd_budget();
    let mut cur = FD_RETAINED.load(Ordering::Relaxed);
    loop {
        if cur >= budget {
            return false;
        }
        match FD_RETAINED.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(v) => cur = v,
        }
    }
}

/// RLIMIT_NOFILE の soft limit を上げる。 上がったら true。
fn raise_fd_limit() -> bool {
    let mut lim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } != 0 {
        return false;
    }
    const OPEN_MAX_FALLBACK: libc::rlim_t = 10240;
    let target = if lim.rlim_max == libc::RLIM_INFINITY { OPEN_MAX_FALLBACK } else { lim.rlim_max };
    if target <= lim.rlim_cur {
        return false;
    }
    lim.rlim_cur = target;
    unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lim) == 0 }
}

pub(crate) fn align_up(value: usize, align: usize) -> usize {
    (value + align - 1) & !(align - 1)
}

/// fd の載っている filesystem で **非 root user が使える空き byte 数** (#167)。
pub(crate) fn free_bytes_for_fd(fd: libc::c_int) -> io::Result<u64> {
    enchudb_oplog::io_point("segment.statvfs")?;
    let mut vfs: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstatvfs(fd, &mut vfs) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // f_frsize が 0 を返す filesystem があるので f_bsize に落ちる
    let unit = if vfs.f_frsize != 0 { vfs.f_frsize as u64 } else { vfs.f_bsize as u64 };
    Ok((vfs.f_bavail as u64).saturating_mul(unit))
}

/// #317: この fd の filesystem が mmap の page のブロックを **書き出す時に**確保するか (= 書いた直後は
/// `fstatvfs` の空きが減らない)。 true なら、 まだ flush していない分を自分で数えて空きから引く。
///
/// 実測 (256 MB の loop image に mmap で書く、 msync 前の空き):
/// - APFS: 減らない。 空きを超えた分は msync Ok のまま消える (#317)
/// - btrfs: 減らない (fsync の後も。 transaction の commit で反映)。 空きを超えると SIGBUS
/// - ext4: 書いた時点で減る (page fault で予約)。 空きを超えると SIGBUS
///
/// ext4 のように書いた時点で空きに出る filesystem で数えると二重に引く (flush するまで、 実際の空きの
/// 半分ほどで断る) ので数えない。 分からない filesystem は数える側 (断るのが早いだけで、 消えはしない)。
fn fs_defers_allocation(fd: libc::c_int) -> bool {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        let mut fs: libc::statfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstatfs(fd, &mut fs) } == 0 {
            return defers_for_fs_type(fs.f_type as u64);
        }
    }
    let _ = fd;
    true
}

/// Linux の `statfs.f_type` から: page fault でブロックを予約する filesystem なら false。
#[cfg(any(target_os = "linux", target_os = "android", test))]
fn defers_for_fs_type(f_type: u64) -> bool {
    const EXT4: u64 = 0xEF53; // ext2 / ext3 / ext4 (実測)
    const XFS: u64 = 0x5846_5342; // delalloc の予約は page_mkwrite
    const TMPFS: u64 = 0x0102_1994; // page fault で page を取る
    !matches!(f_type, EXT4 | XFS | TMPFS)
}

/// #167: 伸長時に残す空き容量 margin (`GrowableMap` と同じ既定)。
const SPACE_MARGIN: u64 = 32 * 1024 * 1024;

/// 新しく開く / 作る segment の margin の既定値 (`set_default_space_margin`)。
static DEFAULT_SPACE_MARGIN: AtomicU64 = AtomicU64::new(SPACE_MARGIN);

/// 以後に開く / 作る segment の空き容量 margin の既定値 (プロセス全体、 既定 32 MB)。 open の中で伸ばす分
/// (索引の作り直し等) にも効かせたい時に open の前に呼ぶ。 開いた後は `Engine::set_space_margin`。
pub fn set_default_space_margin(bytes: u64) {
    DEFAULT_SPACE_MARGIN.store(bytes, Ordering::Relaxed);
}

/// #317: 伸ばした (疎な segment は初めて触った) のに、 まだ flush (msync + fsync) していない byte の
/// プロセス全体の合計。
///
/// APFS は mmap の page を **書き出す時に**ブロックを確保する (遅延割り当て) ので、 書き出し前の page は
/// `fstatvfs` の空きから引かれていない。 伸ばす時にこの合計も空きから引いて見ないと、 伸ばすたびに
/// 「まだ空いている」 と見えて通り、 空きを超えた分が書き出しで黙って消える (msync は失敗を返さない)。
/// 同じ filesystem の DB は空きを分け合うのでプロセス全体で 1 本 (別の filesystem の分も数えるので
/// その分は厳しめ、 flush のたびに減る)。
static UNFLUSHED: AtomicU64 = AtomicU64::new(0);

/// 試験用: この thread で、 伸ばす時に空きを確かめた量 (segment の path, byte)。 PR #977 の読み直し 4 の [5] (伸ばした範囲の全部を
/// 数えたか) を、 ディスクの実際の空きによらずに見る。
#[cfg(test)]
pub(crate) mod space_probe {
    use std::path::{Path, PathBuf};

    std::thread_local! {
        static ASKED: std::cell::RefCell<Vec<(PathBuf, u64)>> = const { std::cell::RefCell::new(Vec::new()) };
    }

    pub(crate) fn note(path: &Path, n: u64) {
        ASKED.with(|a| a.borrow_mut().push((path.to_path_buf(), n)));
    }

    /// 溜めた分を取り出して空にする。
    pub(crate) fn take() -> Vec<(PathBuf, u64)> {
        ASKED.with(|a| std::mem::take(&mut *a.borrow_mut()))
    }
}

/// #317: 空きがこれ (+ まだ flush していない分) を切ったら、 flush で msync の後に fsync して書き出しの失敗を拾う。
const FSYNC_BELOW: u64 = 1 << 30;

/// 伸ばす時に空きを要る量 (#316 / #317)。
#[derive(Clone, Copy)]
enum Need {
    /// 伸ばす分の全部 (明示の `grow_to`)
    Whole,
    /// この位置から先だけ書く (順に書いていく領域。 先頭の穴 = table の eid の範囲の手前 は書かない)
    From(usize),
    /// 見かけだけ伸ばす (疎な segment、 書くページは `touch_sparse` が 1 ページずつ数える)
    Nothing,
}

/// #1075: [`SegmentMap::track_dirty_pages`] の印 (段ごとに 1 bit = 1 page、 page の表は初めて印を立てる時に作る)。
struct DirtyPages {
    levels: [crate::paged::PagedCounters; DIRTY_LEVELS],
}

/// #1075: 書き出しの段の数 (`prev.seg`: 記録の page の中身 → page の目次 → 目次の目次)。
pub const DIRTY_LEVELS: usize = 3;

impl DirtyPages {
    #[inline]
    fn mark(&self, level: usize, first: usize, last: usize) {
        for page in first..=last {
            let (w, b) = (page / 32, 1u32 << (page % 32));
            let Some(word) = self.levels[level].get_or_create(w) else { continue };
            if word.load(Ordering::Relaxed) & b == 0 {
                word.fetch_or(b, Ordering::AcqRel);
            }
        }
    }
}

/// #1075: page ごとの印の書き出しで、 1 段に打つ msync の数の上限。 続いていない page の組がこれより多ければ、
/// 間の短い所からつないで減らす (つないだ間の汚れていない page も範囲に入る)。 msync は 1 回ごとに file の書き出しを待つ
/// (Linux は 1 回ごとに fsync の手順) ので、 散った page を 1 つずつ書くと回数の分だけ遅い。
const FLUSH_RUNS: usize = 8;

/// 続いた page の組 (並んでいる) を、 間の短い所からつないで `max` 組以下にする。
fn merge_runs(runs: &[(usize, usize)], max: usize) -> Vec<(usize, usize)> {
    let mut out = runs.to_vec();
    if out.len() <= max {
        return out;
    }
    // 間の長さの小さい順に、 組の数が `max` になるまでつなぐ (間の長さの閾を決めてから 1 回で歩く)
    let mut gaps: Vec<usize> = out.windows(2).map(|w| w[1].0 - w[0].1).collect();
    gaps.sort_unstable();
    let limit = gaps[out.len() - max - 1];
    let mut joined: Vec<(usize, usize)> = Vec::with_capacity(max + 1);
    // 間が閾と同じ所は、 閾より短い所をつないだ残りの数だけつなぐ
    let mut extra = out.len() - max - gaps.iter().filter(|&&g| g < limit).count();
    for r in out.drain(..) {
        match joined.last_mut() {
            Some(last) if r.0 - last.1 < limit || (r.0 - last.1 == limit && extra > 0) => {
                if r.0 - last.1 == limit {
                    extra -= 1;
                }
                last.1 = r.1;
            }
            _ => joined.push(r),
        }
    }
    joined
}

pub struct SegmentMap {
    path: PathBuf,
    base: *mut u8,
    /// 予約した仮想アドレス幅。 open 後は不変。 伸長の上限。
    reserved: usize,
    /// `grow_amortized` が先回りして伸ばしてよい上限 (既定は `reserved`)。 宣言 size より広く予約する segment
    /// (辞書、 #381) は宣言 size で止める — 先回りで file が宣言 size を越えると、 宣言 size で予約する旧 binary が
    /// 「file が予約より大きい」 で開けなくなる。 要る位置そのものはこれを越えても伸ばす。
    grow_cap: AtomicUsize,
    /// `grow_amortized` の歩幅を `committed - step_base` で決める (既定 0)。 先頭を大きく空けた segment (#400: cell を
    /// header から離した column) が、 空けた分で最初から最大の歩幅で伸ばさないため — APFS は書いた所に隣り合う 16 MiB
    /// 未満の穴を埋めるので、 先回りで伸ばした末尾の穴は実ディスクになる。
    step_base: AtomicUsize,
    /// file-backed に貼ってある byte 数 (page 単位)。 hot path は lock なしで読む。
    committed: AtomicUsize,
    readonly: bool,
    /// 伸長 / refresh の直列化 (#74 と同じ理由: stale な committed を読んだ 2 本目が
    /// ftruncate で縮めない)。
    grow_lock: Mutex<()>,
    /// 書いた範囲 (`mark_dirty`)。 page 番号の [first, last] (両端を含む) を 1 語に詰める (上位 32 bit = first、
    /// 下位 32 bit = last、 空は `DIRTY_NONE` = last < first)。 1 語なのは読みと取り出しを 1 回にするため: 旧実装は
    /// lo / hi を別々の atomic に置き、 `flush_dirty` が別々に swap していたので、 間に入った `mark_dirty` の片方
    /// だけを取り出し、 残りが 「hi <= lo = 空」 に化けた (その page は次にもっと後ろへ書くまで書き出されない)。
    /// `mark_dirty` の 「もう範囲に入っている」 の判定も lo / hi を別々に読むので、 間に flush と別の印が挟まると
    /// どちらの範囲にも入らない page を入っていると見て飛ばしえた。
    dirty: AtomicU64,
    /// `flush_dirty` を 1 本ずつにする。 後から来た flush が、 前の flush が取り出して msync している最中の
    /// 範囲を 「空」 と見て返ると、 呼び側 (`oplog_sync` / consumer の周期 sync) がまだディスクに届いていない
    /// page を前提に checkpoint を進める (電源断の模擬で、 `oplog_sync` の返った値が消えた)。
    flush_lock: Mutex<()>,
    space_margin: AtomicU64,
    space_denials: AtomicU64,
    /// #317: この segment が `UNFLUSHED` に足している分。
    unflushed: AtomicU64,
    /// #317: filesystem が書き出す時にブロックを確保するか (`fs_defers_allocation`)。 false なら数えない。
    defers_alloc: bool,
    /// #317: 疎な segment で空きを数え済みのページ (`touch_sparse`、 1 bit = 1 ページ)。
    touched: OnceLock<Box<[AtomicU64]>>,
    /// #1075: 印を page ごとに持つ segment ([`Self::track_dirty_pages`])。 無ければ印は `dirty` の 1 つの範囲だけ。
    pages: OnceLock<DirtyPages>,
    /// writer は fd を持ち続ける (reader は `None`、 refresh で都度 open)。
    ///
    /// macOS は **dirty な mmap page を持つ file を write fd で close すると、 その場で
    /// dirty page を書き戻す** (close = 暗黙の msync)。 grow のたびに open / close していた
    /// 旧実装は、 順次 write 中に同じ page を何度もディスクへ書き直していた (grow 1 回
    /// ~100 µs、 cold tie が 0.25.1 の eager DB 比 -25%)。 fd を持てば close は Drop の
    /// 1 回だけ。 保持する fd は process 全体で `fd_budget()` (soft limit の半分) まで。
    /// 超えた分は `None` (都度 open)。 それでも EMFILE なら `raise_fd_limit` して 1 回 retry。
    file: Option<File>,
}

unsafe impl Send for SegmentMap {}
unsafe impl Sync for SegmentMap {}

impl std::fmt::Debug for SegmentMap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegmentMap")
            .field("path", &self.path)
            .field("reserved", &self.reserved)
            .field("committed", &self.committed())
            .field("readonly", &self.readonly)
            .finish()
    }
}

impl SegmentMap {
    /// 新規 segment file を作る。 既に存在すれば `AlreadyExists`。
    /// `initial` byte まで commit した状態で返す (page 切り上げ)。
    pub fn create(path: &Path, reserve: usize, initial: usize) -> io::Result<Self> {
        enchudb_oplog::io_point("segment.create")?;
        let file = open_with_fd_retry(|| {
            OpenOptions::new().read(true).write(true).create_new(true).open(path)
        })?;
        let ps = runtime_page_size();
        // open と同じ基準（`RESERVE_ALIGN`）。作る側と開く側で予約長が食い違わないように。
        let reserve = align_up(reserve.max(ps), RESERVE_ALIGN);
        let initial = align_up(initial.max(ps), ps);
        if initial > reserve {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "initial > reserve"));
        }
        enchudb_oplog::io_point("segment.set_len")?;
        file.set_len(initial as u64)?;
        Self::map_new(path.to_path_buf(), file, reserve, initial, false)
    }

    /// 既存 segment file を開く。 commit はファイルの現在長 (page 切り上げ)。
    /// `readonly` なら `PROT_READ` で貼り、 伸長 API は `PermissionDenied`。
    pub fn open(path: &Path, reserve: usize, readonly: bool) -> io::Result<Self> {
        let _t = OpenTimer(std::time::Instant::now());
        enchudb_oplog::io_point("segment.open")?;
        let file = open_with_fd_retry(|| OpenOptions::new().read(true).write(!readonly).open(path))?;
        let ps = runtime_page_size();
        // ⚠ `ps` ではなく `RESERVE_ALIGN` で切り上げる — 別 page size の機械が作った DB を開くため。
        let reserve = align_up(reserve.max(ps), RESERVE_ALIGN);
        let len = file.metadata()?.len() as usize;
        let committed = align_up(len.max(ps), ps);
        if committed > reserve {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("segment {} is {len} bytes, larger than reservation {reserve}", path.display()),
            ));
        }
        // file 長が page 境界に無い (unpack が data の末尾で切った等) と、 最終 page の EOF より
        // 先への write が書き戻されない。 writer は page 境界まで伸ばしてから map する。
        if !readonly && (len as u64) < committed as u64 {
            file.set_len(committed as u64)?;
        }
        Self::map_new(path.to_path_buf(), file, reserve, committed, readonly)
    }

    fn prot(readonly: bool) -> libc::c_int {
        if readonly {
            libc::PROT_READ
        } else {
            libc::PROT_READ | libc::PROT_WRITE
        }
    }

    fn map_new(
        path: PathBuf,
        file: File,
        reserve: usize,
        committed: usize,
        readonly: bool,
    ) -> io::Result<Self> {
        use std::os::unix::io::AsRawFd;
        enchudb_oplog::io_point("segment.mmap")?;
        // zero page 予約: PROT_READ の anonymous mapping。 read は 0、 write は fault。
        let base = unsafe {
            libc::mmap(
                ptr::null_mut(),
                reserve,
                libc::PROT_READ,
                libc::MAP_PRIVATE | libc::MAP_ANON | libc::MAP_NORESERVE,
                -1,
                0,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let r = unsafe {
            libc::mmap(
                base,
                committed,
                Self::prot(readonly),
                libc::MAP_FIXED | libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if r == libc::MAP_FAILED {
            let e = io::Error::last_os_error();
            unsafe { libc::munmap(base, reserve) };
            return Err(e);
        }
        // writer は予算内なら fd を持ち続ける (struct doc 参照)。 reader と予算超過分は閉じる
        // (mapping は生き続ける。 grow / refresh は都度 open する)。
        let defers_alloc = !readonly && fs_defers_allocation(file.as_raw_fd());
        let file = if !readonly && try_reserve_fd_slot() { Some(file) } else { None };
        Ok(Self {
            path,
            base: base as *mut u8,
            reserved: reserve,
            grow_cap: AtomicUsize::new(reserve),
            step_base: AtomicUsize::new(0),
            committed: AtomicUsize::new(committed),
            readonly,
            grow_lock: Mutex::new(()),
            dirty: AtomicU64::new(DIRTY_NONE),
            pages: OnceLock::new(),
            flush_lock: Mutex::new(()),
            space_margin: AtomicU64::new(DEFAULT_SPACE_MARGIN.load(Ordering::Relaxed)),
            space_denials: AtomicU64::new(0),
            unflushed: AtomicU64::new(0),
            defers_alloc,
            touched: OnceLock::new(),
            file,
        })
    }

    fn reopen(&self) -> io::Result<File> {
        enchudb_oplog::io_point("segment.reopen")?;
        OpenOptions::new().read(true).write(!self.readonly).open(&self.path)
    }

    /// commit を `end` まで伸ばす: **伸びた分 [cur..end) だけ** file-backed で貼る
    /// (lock 下で呼ぶこと)。 [0..cur) は既に file-backed なので触らない — 貼り直すと
    /// 触った page が全部 unmap → 再 fault になり、 順次 write で cold tie が遅くなる。
    fn remap_to(&self, file: &File, end: usize) -> io::Result<()> {
        use std::os::unix::io::AsRawFd;
        debug_assert!(end <= self.reserved);
        let cur = self.committed.load(Ordering::Acquire);
        if end <= cur {
            return Ok(());
        }
        enchudb_oplog::io_point("segment.remap")?;
        #[cfg(test)]
        tests::remap_hook(&self.path)?;
        let r = unsafe {
            libc::mmap(
                self.base.add(cur) as *mut _,
                end - cur,
                Self::prot(self.readonly),
                libc::MAP_FIXED | libc::MAP_SHARED,
                file.as_raw_fd(),
                cur as libc::off_t,
            )
        };
        if r == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        self.committed.store(end, Ordering::Release);
        Ok(())
    }

    /// commit を `new_size` 以上に伸ばす (page 切り上げ、 冪等)。 writer 専用。
    ///
    /// ファイルは **現在長より大きい時だけ** `ftruncate` する (別 process が先に
    /// 伸ばしていた場合に縮めない)。 空き容量が足りなければ `StorageFull` (#167)。
    pub fn grow_to(&self, new_size: usize) -> io::Result<()> {
        self.grow_inner(new_size, Need::Whole)
    }

    /// commit を `new_size` まで伸ばす (先回りしない、 page 切り上げ)。 空きは `write_from` から先の分だけ見る (#970: gen.seg は
    /// 払い出す場所の page と少しの先だけを commit する。 `grow_amortized` の ×2 の先回りは使わない)。
    pub fn grow_window(&self, new_size: usize, write_from: usize) -> io::Result<()> {
        self.grow_inner(new_size, Need::From(write_from))
    }

    /// 疎な書き込み: [start, start + len) だけを書く時 (hash の場所に散る索引の slot)。 見かけは
    /// 伸ばすが、 空きは **初めて触るページの分**だけ見る (#316: 見かけの長さ = 数 GB と比べて断っていた。
    /// #317: 伸ばした先のページを書くたびに数えないと、 空きを超えても気付けない)。
    pub fn touch_sparse(&self, start: usize, len: usize) -> io::Result<()> {
        let end = start + len;
        if end > self.committed.load(Ordering::Acquire) {
            self.grow_inner(end, Need::Nothing)?;
        }
        let ps = runtime_page_size();
        let bits = self.touched.get_or_init(|| {
            (0..self.reserved.div_ceil(ps).div_ceil(64)).map(|_| AtomicU64::new(0)).collect()
        });
        for page in start / ps..=(end - 1) / ps {
            let (w, b) = (page / 64, 1u64 << (page % 64));
            if bits[w].load(Ordering::Acquire) & b != 0 {
                continue;
            }
            self.check_space(ps as u64)?;
            // 同じページを 2 本が同時に数えないよう、 立てた方だけが足す
            if bits[w].fetch_or(b, Ordering::AcqRel) & b == 0 {
                self.add_unflushed(ps as u64);
            }
        }
        Ok(())
    }

    /// 見かけだけ `end` まで伸ばす (空きは見ない)。 穴は読んでも食わないので、 読む範囲を用意する時に使う。
    /// 書く page は `touch_sparse` で数えること (#327)。
    pub fn grow_apparent(&self, end: usize) -> io::Result<()> {
        self.grow_inner(end, Need::Nothing)
    }

    /// `need` byte を新しく書く空きがあるか: 空き < need + margin + まだ flush していない分 なら `StorageFull`。
    fn check_space(&self, need: u64) -> io::Result<()> {
        use std::os::unix::io::AsRawFd;
        let reopened;
        let file: &File = match &self.file {
            Some(f) => f,
            None => {
                reopened = self.reopen()?;
                &reopened
            }
        };
        let Ok(free) = free_bytes_for_fd(file.as_raw_fd()) else { return Ok(()) };
        let margin = self.space_margin.load(Ordering::Relaxed);
        let pending = UNFLUSHED.load(Ordering::Relaxed);
        if free < need.saturating_add(margin).saturating_add(pending) {
            self.space_denials.fetch_add(1, Ordering::Relaxed);
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                format!(
                    "refusing to grow segment {}: {free} bytes free, need {need} + {margin} margin + {pending} not yet flushed (#167 / #317)",
                    self.path.display()
                ),
            ));
        }
        Ok(())
    }

    fn add_unflushed(&self, n: u64) {
        // 書いた時点で空きに出る filesystem では数えない (二重に引く)
        if !self.defers_alloc {
            return;
        }
        // 全体に先に足す: 逆だと、 その間に flush が取り出して全体から引き、 全体が一瞬 0 を割る
        // (= 巨大な値に見えて、 その間の書き込みを空きがあっても断る)
        UNFLUSHED.fetch_add(n, Ordering::AcqRel);
        self.unflushed.fetch_add(n, Ordering::AcqRel);
    }

    fn grow_inner(&self, new_size: usize, need: Need) -> io::Result<()> {
        let aligned = align_up(new_size, runtime_page_size());
        if aligned <= self.committed.load(Ordering::Acquire) {
            return Ok(());
        }
        let _t = GrowTimer::start();
        if self.readonly {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "readonly segment cannot grow (use refresh to follow the writer)",
            ));
        }
        let _g = self.grow_lock.lock().unwrap_or_else(|p| p.into_inner());
        let cur = self.committed.load(Ordering::Acquire);
        if aligned <= cur {
            return Ok(());
        }
        if aligned > self.reserved {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!("grow {aligned} exceeds reservation {} ({})", self.reserved, self.path.display()),
            ));
        }
        let reopened;
        let file: &File = match &self.file {
            Some(f) => f,
            None => {
                reopened = self.reopen()?;
                &reopened
            }
        };
        let file_len = file.metadata()?.len();
        let mut need_bytes = 0;
        let grew_file = file_len < aligned as u64;
        if grew_file {
            need_bytes = match need {
                Need::Whole => aligned as u64 - file_len,
                Need::From(at) => aligned as u64 - file_len.max(at as u64).min(aligned as u64),
                Need::Nothing => 0,
            };
            if need_bytes > 0 {
                #[cfg(test)]
                space_probe::note(&self.path, need_bytes);
                self.check_space(need_bytes)?;
            }
            enchudb_oplog::io_point("segment.grow")?;
            file.set_len(aligned as u64)?;
        }
        if let Err(e) = self.remap_to(file, aligned) {
            // #535: 伸ばした file を元の長さに戻す。 mmap している長さより file が長いまま残ると、 開き直した時の長さ
            // (= file の長さ) がこの session の長さと違い、 封緘した `.crc` (mmap している長さの CRC) が合わない。 伸びた
            // 所は誰も書いていない (mmap できなかった)。 戻すのも失敗したら、 開き直した時に file の長さで mmap するだけ
            if grew_file {
                let _ = file.set_len(file_len);
            }
            return Err(e);
        }
        self.add_unflushed(need_bytes);
        Ok(())
    }

    /// amortized 伸長: 幾何級数 (×2、 最低 +64 KB、 1 回の伸びは `MAX_GROW_STEP` = 16 MB まで)。
    ///
    /// grow 1 回は fstat / fstatfs / ftruncate / mmap で数十 µs なので回数を O(log n) に抑える。
    /// 伸ばすのは **apparent** (sparse の見かけ) だけで、 physical は触った page 分しか増えない。
    /// 旧 `GrowableMap` の 「1 MB 超は +1 MB 線形」 は 64 MB column で 60 回 grow していた。
    /// step の上限は #167 の空き容量 guard (step 分の空きを要求) を緩めすぎないため。
    pub fn grow_amortized(&self, needed: usize) -> io::Result<()> {
        let ps = runtime_page_size();
        let cur = self.committed.load(Ordering::Acquire);
        let needed_aligned = align_up(needed, ps);
        if needed_aligned <= cur {
            return Ok(());
        }
        const MIN_GROW_STEP: usize = 64 * 1024;
        const PADDED_MAX_STEP: usize = 1024 * 1024;
        const MAX_GROW_STEP: usize = 16 * 1024 * 1024;
        let span = match self.step_base.load(Ordering::Relaxed) {
            0 => cur,
            base => {
                // 先頭を空けた segment (#400): 歩幅は 「最初に書いた位置から先の量」 で決め、 1 回 `PADDED_MAX_STEP` まで。
                // 先回りで伸ばした末尾の穴は、 APFS が隣を書いた時に埋める (= 歩幅の分だけ実ディスクになる)。 空けた所の
                // 先 (表の手前の行の分) を量に数えると、 後ろの table の列ほど大きく先回りする
                let base = if cur <= base {
                    // 空けた所を越えて初めて伸ばす = ここから書き始める
                    let first = needed_aligned.saturating_sub(ps).max(base);
                    self.step_base.store(first, Ordering::Relaxed);
                    first
                } else {
                    base
                };
                cur.saturating_sub(base).min(PADDED_MAX_STEP)
            }
        };
        let step = span.clamp(MIN_GROW_STEP, MAX_GROW_STEP);
        let cap = self.grow_cap.load(Ordering::Relaxed).max(needed_aligned);
        let target = cur.saturating_add(step).min(cap).max(needed_aligned).min(self.reserved);
        if target < needed_aligned {
            return Err(io::Error::new(io::ErrorKind::OutOfMemory, "needed exceeds reservation"));
        }
        // 書くのは要る位置の手前 1 ページから先 (#317: 先頭の穴を空きの計算に入れない)
        self.grow_inner(target, Need::From(needed_aligned.saturating_sub(ps)))
    }

    /// ファイルの現在長まで commit を追従させる (reader が writer の伸長を拾う経路。
    /// writer 自身が別 process の先行 grow を拾うのにも使える)。 縮めることはしない。
    /// 戻り値は追従後の commit。
    pub fn refresh(&self) -> io::Result<usize> {
        let _g = self.grow_lock.lock().unwrap_or_else(|p| p.into_inner());
        let reopened;
        let file: &File = match &self.file {
            Some(f) => f,
            None => {
                reopened = self.reopen()?;
                &reopened
            }
        };
        let len = file.metadata()?.len() as usize;
        let ps = runtime_page_size();
        let target = align_up(len.max(ps), ps).min(self.reserved);
        let cur = self.committed.load(Ordering::Acquire);
        if target <= cur {
            return Ok(cur);
        }
        self.remap_to(file, target)?;
        Ok(target)
    }

    /// writer が fd を保持しているか (予算内で開いた segment だけ true)。
    pub fn has_retained_fd(&self) -> bool {
        self.file.is_some()
    }

    pub fn base(&self) -> *mut u8 {
        self.base
    }

    pub fn committed(&self) -> usize {
        self.committed.load(Ordering::Acquire)
    }

    /// `grow_amortized` の歩幅を、 先頭 `bytes` を除いた量で決める (#400)。
    pub fn set_step_base(&self, bytes: usize) {
        self.step_base.store(bytes, Ordering::Relaxed);
    }

    /// `grow_amortized` の先回りを `bytes` (open と同じく `RESERVE_ALIGN` に切り上げ) で止める (#381)。
    pub fn set_grow_cap(&self, bytes: usize) {
        let ps = runtime_page_size();
        self.grow_cap.store(align_up(bytes.max(ps), RESERVE_ALIGN).min(self.reserved), Ordering::Relaxed);
    }

    pub fn reserved(&self) -> usize {
        self.reserved
    }

    pub fn is_readonly(&self) -> bool {
        self.readonly
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// ファイルの現在長 (= 物理消費の上限、 apparent)。 observability 用。
    pub fn file_len(&self) -> io::Result<u64> {
        Ok(std::fs::metadata(&self.path)?.len())
    }

    /// #167: テスト用。 巨大な値で 「空きが足りない」 を決定的に作る。
    pub fn set_space_margin(&self, bytes: u64) {
        self.space_margin.store(bytes, Ordering::Relaxed);
    }

    pub fn space_denials(&self) -> u64 {
        self.space_denials.load(Ordering::Relaxed)
    }

    pub fn free_bytes(&self) -> io::Result<u64> {
        use std::os::unix::io::AsRawFd;
        let file = OpenOptions::new().read(true).open(&self.path)?;
        free_bytes_for_fd(file.as_raw_fd())
    }

    /// [offset, offset+len) を msync (MS_SYNC)。 offset は page aligned であること。
    ///
    /// 範囲の一部だけの書き出しなので、 まだ flush していない分の数え (#317) は減らさない
    /// (減らすと、 書き出していない page の分まで空きに戻して見てしまう)。
    pub fn flush(&self, offset: usize, len: usize) -> io::Result<()> {
        self.flush_range(offset, len, false)
    }

    /// `settle`: この書き出しで、 この segment のまだ flush していない page が全部書き出される
    /// (`flush_all` / `flush_dirty`) なら true — 成功したら数えを減らす。
    fn flush_range(&self, offset: usize, len: usize, settle: bool) -> io::Result<()> {
        let end = offset + len;
        if end > self.committed() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "flush past committed"));
        }
        if len == 0 {
            return Ok(());
        }
        // この flush で書き出す分を先に取り出す (同じ segment の flush が 2 本同時に走っても 2 回引かない。
        // flush の途中で伸ばした分は取り出した後に足されるので残る)
        let flushed = if settle { self.unflushed.swap(0, Ordering::AcqRel) } else { 0 };
        // 電源断の模擬: msync は page 単位で書くので、 末尾も page まで広げて写す (msync の前に)
        #[cfg(feature = "crashsim")]
        let sim = enchudb_oplog::crashsim::active().then(|| {
            let hi = align_up(end, runtime_page_size()).min(self.committed());
            let bytes = unsafe { std::slice::from_raw_parts(self.base.add(offset), hi - offset) };
            enchudb_oplog::crashsim::copy_for_sync(enchudb_oplog::crashsim::Copied::Segment, offset as u64, bytes)
        });
        #[cfg(test)]
        tests::note_flushed(&self.path, offset, len);
        #[cfg(test)]
        let hooked = tests::flush_hook(&self.path);
        #[cfg(not(test))]
        let hooked: io::Result<()> = Ok(());
        let res = hooked.and_then(|()| enchudb_oplog::io_point("segment.msync")).and_then(|()| {
            let rc = unsafe { libc::msync(self.base.add(offset) as *mut _, len, libc::MS_SYNC) };
            // #317: macOS の msync は書き出しの失敗 (空き不足で書けなかった page) を返さない。 fsync は返す。
            // 書き出しで消えうるのは空きが少ない時だけなので、 fsync はその時だけ (sync ごとの fsync は
            // 10 万行 / 100 行ごとの oplog_sync で -21%。 空きの確認は fstatvfs 1 回)
            if rc < 0 {
                Err(io::Error::last_os_error())
            } else if self.space_is_low() {
                self.fsync()
            } else {
                Ok(())
            }
        });
        match res {
            // 書き出した page はブロックが割り当て済み = 空きから引かれた
            Ok(()) => {
                UNFLUSHED.fetch_sub(flushed, Ordering::AcqRel);
                #[cfg(feature = "crashsim")]
                if let Some(copy) = sim {
                    match &self.file {
                        Some(f) => enchudb_oplog::crashsim::data_synced(f, copy),
                        None => {
                            if let Ok(f) = self.reopen() {
                                enchudb_oplog::crashsim::data_synced(&f, copy);
                            }
                        }
                    }
                }
            }
            Err(_) => {
                self.unflushed.fetch_add(flushed, Ordering::Relaxed);
            }
        }
        res
    }

    /// 空き < `FSYNC_BELOW` + まだ flush していない分 か。 空きが読めなければ low 扱い (fsync する側に倒す)。
    fn space_is_low(&self) -> bool {
        use std::os::unix::io::AsRawFd;
        let free = match &self.file {
            Some(f) => free_bytes_for_fd(f.as_raw_fd()),
            None => self.reopen().and_then(|f| free_bytes_for_fd(f.as_raw_fd())),
        };
        match free {
            Ok(free) => free < FSYNC_BELOW.saturating_add(UNFLUSHED.load(Ordering::Acquire)),
            Err(_) => true,
        }
    }

    fn fsync(&self) -> io::Result<()> {
        use std::os::unix::io::AsRawFd;
        let reopened;
        let file: &File = match &self.file {
            Some(f) => f,
            None => {
                reopened = self.reopen()?;
                &reopened
            }
        };
        enchudb_oplog::io_point("segment.fsync")?;
        if unsafe { libc::fsync(file.as_raw_fd()) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// page 境界に拡げて flush。
    pub fn flush_aligned(&self, offset: usize, len: usize) -> io::Result<()> {
        self.flush_aligned_inner(offset, len, false)
    }

    fn flush_aligned_inner(&self, offset: usize, len: usize, settle: bool) -> io::Result<()> {
        if len == 0 {
            return Ok(());
        }
        let ps = runtime_page_size();
        let lo = offset & !(ps - 1);
        let hi = align_up(offset + len, ps).min(self.committed());
        if hi <= lo {
            return Ok(());
        }
        self.flush_range(lo, hi - lo, settle)
    }

    /// commit 済み全域を flush。
    pub fn flush_all(&self) -> io::Result<()> {
        // #1075: 段ごとの印を持つ segment は、 印のある page を段の順に書き出してから全域を
        if self.pages.get().is_some() {
            self.flush_dirty()?;
        }
        self.flush_range(0, self.committed(), true)
    }

    /// #1075: 書いた page を 1 page ずつ、 書き出しの段ごとに覚え、 [`Self::flush_dirty`] は印のある page だけを段の順に書き出す
    /// (`dirty` の 1 つの範囲は 「印があるか」 の目安と、 なめる語の範囲にだけ使う)。 散った所に書く segment (`prev.seg` の場所の
    /// 記録) 用: 範囲 1 つだと、 離れた 2 か所を書いた時に間の汚れていない page まで msync の範囲に入る (macOS の msync は範囲の
    /// 長さの分だけ時間がかかる)。 段 (`mark_dirty` は 0、 [`Self::mark_dirty_level`]) は小さい段から書き出す (`prev.seg` の
    /// 「page の中身 → 目次の語」)。 2 度目以降は何もしない。
    pub fn track_dirty_pages(&self) {
        let ps = runtime_page_size();
        let words = self.reserved.div_ceil(ps).div_ceil(32);
        let _ = self.pages.set(DirtyPages { levels: std::array::from_fn(|_| crate::paged::PagedCounters::new(words)) });
    }

    /// [`Self::mark_dirty`] の、 書き出しの段 `level` (< [`DIRTY_LEVELS`]) を言う版。 段ごとの印を持たない segment は
    /// `mark_dirty` と同じ。
    #[inline]
    pub fn mark_dirty_level(&self, offset: usize, len: usize, level: usize) {
        if len == 0 {
            return;
        }
        let Some(p) = self.pages.get().filter(|_| level > 0) else { return self.mark_dirty(offset, len) };
        let shift = runtime_page_shift();
        let (first, last) = ((offset >> shift) as u64, ((offset + len - 1) >> shift) as u64);
        p.mark(level, first as usize, last as usize);
        let cur = self.dirty.load(Ordering::Relaxed);
        if cur >> 32 <= first && cur & DIRTY_LAST_MASK >= last {
            return;
        }
        self.widen_dirty(cur, first, last);
    }

    /// [`Self::flush_dirty`] の page ごとの形: 範囲 [first, last] の語から段ごとに印を取り出し、 段の順に、 続いた page をまとめて
    /// msync する。 書き出せなかった段 (とその後の段) の page は印に戻す。 呼び手は `flush_lock` を握っている。
    fn flush_dirty_pages(&self, p: &DirtyPages, first: usize, last: usize) -> io::Result<()> {
        let ps = runtime_page_size();
        let mut taken: Vec<Vec<(usize, usize)>> = Vec::with_capacity(DIRTY_LEVELS);
        for bits in &p.levels {
            let mut runs: Vec<(usize, usize)> = Vec::new();
            for w in first / 32..=last / 32 {
                let Some(word) = bits.peek(w) else { continue };
                let mut b = if word.load(Ordering::Relaxed) == 0 { 0 } else { word.swap(0, Ordering::AcqRel) };
                while b != 0 {
                    let page = w * 32 + b.trailing_zeros() as usize;
                    b &= b - 1;
                    match runs.last_mut() {
                        Some((_, end)) if *end == page => *end = page + 1,
                        _ => runs.push((page, page + 1)),
                    }
                }
            }
            taken.push(runs);
        }
        let committed = self.committed();
        let mut failed = None;
        for (level, runs) in taken.iter().enumerate() {
            for &(a, b) in merge_runs(runs, FLUSH_RUNS).iter() {
                let (lo, hi) = (a * ps, (b * ps).min(committed));
                if hi > lo
                    && let Err(e) = self.flush_range(lo, hi - lo, false)
                {
                    failed = Some((level, e));
                    break;
                }
            }
            if failed.is_some() {
                break;
            }
        }
        match failed {
            None => {
                // 印のあった page は全部書き出した (`flush_range` の settle と同じ数え)
                let flushed = self.unflushed.swap(0, Ordering::AcqRel);
                UNFLUSHED.fetch_sub(flushed, Ordering::AcqRel);
                Ok(())
            }
            Some((from, e)) => {
                // 書き出せなかった段とその後の段の page は印に戻す (前の段は書き出した)
                for (level, runs) in taken.iter().enumerate().skip(from) {
                    for &(a, b) in runs {
                        self.mark_dirty_level(a * ps, (b - a) * ps, level);
                    }
                }
                Err(e)
            }
        }
    }

    /// page ごとの印を持つか (test 用)。
    #[cfg(test)]
    pub(crate) fn tracks_dirty_pages(&self) -> bool {
        self.pages.get().is_some()
    }

    /// 書いた範囲を記録する (`flush_dirty` がその範囲だけ msync する)。
    ///
    /// 範囲は **page 単位に丸めて** 持つ。 msync はどうせ page 単位なので情報は落ちず、
    /// 順次 write (tie を eid 順に並べる典型) で cell ごとに `fetch_max` を踏むのが
    /// page 跨ぎの時だけになる (v10 は全 DB が segment 経由なので、 ここが 0.25.1 の
    /// eager DB (= no-op) に対して write hot path の差分だった: 順次 tie 35 → 26 M/s)。
    #[inline]
    pub fn mark_dirty(&self, offset: usize, len: usize) {
        if len == 0 {
            return;
        }
        // 書き込みの度に通る: page 番号は shift で出し、 判定は 1 語の読み 1 回
        let shift = runtime_page_shift();
        let first = (offset >> shift) as u64;
        let last = ((offset + len - 1) >> shift) as u64;
        // #1075: page ごとの印は範囲より先に立てる (`flush_dirty` は範囲を取り出してから page の印を取り出す = 範囲に入った
        // 書き込みの page の印は必ず見える)
        if let Some(p) = self.pages.get() {
            p.mark(0, first as usize, last as usize);
        }
        let cur = self.dirty.load(Ordering::Relaxed);
        if cur >> 32 <= first && cur & DIRTY_LAST_MASK >= last {
            return;
        }
        self.widen_dirty(cur, first, last);
    }

    /// `mark_dirty` の範囲を page [first, last] まで広げる。 範囲の外へ書いた時だけ通る (順に書くなら page を
    /// またぐ時だけ) ので、 書き込みの度に通る部分 (`mark_dirty`) から外に出す。
    #[cold]
    #[inline(never)]
    fn widen_dirty(&self, mut cur: u64, first: u64, last: u64) {
        debug_assert!(last < u64::from(u32::MAX), "segment の page 番号が 32 bit を越えた");
        loop {
            let (cfirst, clast) = (cur >> 32, cur & DIRTY_LAST_MASK);
            // 空 (clast < cfirst) の時、 min / max は [first, last] そのものになる
            let next = if clast < cfirst { (first << 32) | last } else { (cfirst.min(first) << 32) | clast.max(last) };
            if next == cur {
                return;
            }
            match self.dirty.compare_exchange_weak(cur, next, Ordering::Release, Ordering::Relaxed) {
                Ok(_) => return,
                Err(now) => cur = now,
            }
        }
    }

    /// `mark_dirty` の印が付いているか。 書き出す segment を選ぶ時は [`Self::flush_pending`] を使うこと (別の flush が
    /// 書き出している最中の segment は印が無い)。
    pub fn has_dirty(&self) -> bool {
        let d = self.dirty.load(Ordering::Acquire);
        d & DIRTY_LAST_MASK >= d >> 32
    }

    /// 印の付いた範囲の大きさ (byte、 page 単位。 印が無ければ 0)。 書き出しを thread に分けるかを決める目安 (#978、
    /// `SegmentSet::flush_spread`)。 別の flush が書き出している最中の分は入らない。
    pub fn dirty_bytes(&self) -> usize {
        let d = self.dirty.load(Ordering::Acquire);
        let (first, last) = (d >> 32, d & DIRTY_LAST_MASK);
        if last < first {
            return 0;
        }
        ((last - first + 1) as usize).saturating_mul(runtime_page_size())
    }

    /// #801: 書き出す分が残っているか: 印が付いている、 または別の [`Self::flush_dirty`] がこの segment を書き出している最中
    /// (その flush は印を取り出してから msync するので、 その間 [`Self::has_dirty`] は false。 失敗すれば印は戻る)。
    ///
    /// 書き出す segment を選ぶ側はこちらで見る。 `has_dirty()` で選んで飛ばすと、 並んだ書き出しが msync している最中の
    /// segment を 「書くものが無い」 と見て、 その msync が届く (か失敗する) 前に 「全部書き出した」 と返る。 true なら
    /// `flush_dirty` を呼ぶ (前の flush が終わるのを待ち、 失敗して戻った印があれば書き出す)。 false は 「呼ぶ前に印を
    /// 付けた page は全部書き出してある」。
    pub fn flush_pending(&self) -> bool {
        match self.flush_lock.try_lock() {
            // 書き出している flush は無い = 印が全部 (失敗した flush は lock を放す前に印を戻す)
            Ok(_none_in_flight) => self.has_dirty(),
            Err(std::sync::TryLockError::Poisoned(p)) => {
                let _none_in_flight = p.into_inner();
                self.has_dirty()
            }
            Err(std::sync::TryLockError::WouldBlock) => true,
        }
    }

    /// 直近 `mark_dirty` の範囲だけ msync して reset。
    ///
    /// 返った時、 呼ぶ前に印を付けた page は全部書き出してある (同時に走る別の flush が取り出していても、
    /// それが終わるまで待つ)。 書き出しに失敗した範囲は印に戻す (戻さないと次の flush が 「空」 と見て
    /// `Ok` を返し、 呼び側が checkpoint を進める)。
    pub fn flush_dirty(&self) -> io::Result<()> {
        let _one_at_a_time = self.flush_lock.lock().unwrap_or_else(|p| p.into_inner());
        let d = self.dirty.swap(DIRTY_NONE, Ordering::AcqRel);
        let (first, last) = (d >> 32, d & DIRTY_LAST_MASK);
        if last < first {
            return Ok(());
        }
        let ps = runtime_page_size();
        if let Some(p) = self.pages.get() {
            return self.flush_dirty_pages(p, first as usize, last as usize);
        }
        let (lo, hi) = (first as usize * ps, (last as usize + 1) * ps);
        // 書いた page は mark_dirty で dirty の範囲に入るので、 ここで全部書き出される
        let res = self.flush_aligned_inner(lo, hi - lo, true);
        if res.is_err() {
            self.mark_dirty(lo, hi - lo);
        }
        res
    }
}

impl Drop for SegmentMap {
    fn drop(&mut self) {
        UNFLUSHED.fetch_sub(*self.unflushed.get_mut(), Ordering::Relaxed);
        unsafe {
            libc::munmap(self.base as *mut _, self.reserved);
        }
        if self.file.take().is_some() {
            FD_RETAINED.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// #317: 書いた時点でブロックを予約する filesystem では、 まだ flush していない分を数えない。
    #[test]
    fn unflushed_counting_follows_the_filesystem() {
        assert!(!defers_for_fs_type(0xEF53), "ext4");
        assert!(!defers_for_fs_type(0x5846_5342), "xfs");
        assert!(!defers_for_fs_type(0x0102_1994), "tmpfs");
        assert!(defers_for_fs_type(0x9123_683E), "btrfs");
        assert!(defers_for_fs_type(0), "知らない filesystem は数える側");
    }

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("enchu_segmap_{}_{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    const MB: usize = 1024 * 1024;

    type FlushHook = std::sync::Arc<dyn Fn() -> io::Result<()> + Send + Sync>;
    /// `flush_range` が msync の直前に呼ぶ hook (segment の path ごと。 並んで走る他の test の segment は素通り)。
    /// Err を返すと書き出しの失敗を模す。
    static FLUSH_HOOKS: Mutex<Vec<(PathBuf, FlushHook)>> = Mutex::new(Vec::new());

    pub(super) fn flush_hook(path: &Path) -> io::Result<()> {
        let hook = {
            let hooks = FLUSH_HOOKS.lock().unwrap_or_else(|p| p.into_inner());
            match hooks.iter().find(|(p, _)| p == path) {
                Some((_, h)) => h.clone(),
                None => return Ok(()),
            }
        };
        hook()
    }

    pub(crate) fn set_flush_hook(path: &Path, hook: impl Fn() -> io::Result<()> + Send + Sync + 'static) {
        let mut hooks = FLUSH_HOOKS.lock().unwrap_or_else(|p| p.into_inner());
        hooks.retain(|(p, _)| p != path);
        hooks.push((path.to_path_buf(), std::sync::Arc::new(hook)));
    }

    pub(crate) fn clear_flush_hook(path: &Path) {
        FLUSH_HOOKS.lock().unwrap_or_else(|p| p.into_inner()).retain(|(p, _)| p != path);
    }

    /// #1075: msync した範囲を覚える segment (path ごと) と、 その範囲 (offset, len) の並び。
    type Flushed = Vec<(PathBuf, Vec<(usize, usize)>)>;
    static FLUSHED: Mutex<Flushed> = Mutex::new(Vec::new());

    pub(super) fn note_flushed(path: &Path, offset: usize, len: usize) {
        let mut v = FLUSHED.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((_, r)) = v.iter_mut().find(|(p, _)| p == path) {
            r.push((offset, len));
        }
    }

    /// `path` の msync の範囲を覚え始める / ここまでの範囲を取り出す。
    pub(crate) fn take_flushed(path: &Path) -> Vec<(usize, usize)> {
        let mut v = FLUSHED.lock().unwrap_or_else(|p| p.into_inner());
        match v.iter_mut().find(|(p, _)| p == path) {
            Some((_, r)) => std::mem::take(r),
            None => {
                v.push((path.to_path_buf(), Vec::new()));
                Vec::new()
            }
        }
    }

    /// #1075: 続いた page の組を、 間の短い所からつないで上限の数にする (上限以下ならそのまま)。
    #[test]
    fn runs_are_joined_at_the_shortest_gaps() {
        let runs = [(0, 1), (3, 4), (10, 12), (13, 14), (40, 41)];
        assert_eq!(merge_runs(&runs, 5), runs.to_vec());
        assert_eq!(merge_runs(&runs, 4), vec![(0, 1), (3, 4), (10, 14), (40, 41)], "間 1 をつなぐ");
        assert_eq!(merge_runs(&runs, 3), vec![(0, 4), (10, 14), (40, 41)], "間 2 をつなぐ");
        assert_eq!(merge_runs(&runs, 2), vec![(0, 14), (40, 41)]);
        assert_eq!(merge_runs(&runs, 1), vec![(0, 41)]);
        // 同じ長さの間が並ぶ時は、 要る数だけつなぐ (上限より少なくしない)
        let even = [(0, 1), (2, 3), (4, 5), (6, 7)];
        assert_eq!(merge_runs(&even, 3).len(), 3);
        assert_eq!(merge_runs(&even, 2).len(), 2);
    }

    /// #1075: page ごとの印を持つ segment は、 印のある page だけを msync する (離れた 2 か所を書いても間の page を範囲に入れない)。
    /// 段の大きい印の page は小さい段の後に書き出す。 書き出せなかった page は印に戻り、 次の書き出しで書く。
    #[test]
    fn page_wise_marks_flush_only_the_written_pages_level_by_level() {
        let p = dir("page_marks").join("seg");
        let seg = SegmentMap::create(&p, 64 * MB, 4096).unwrap();
        let ps = runtime_page_size();
        seg.grow_to(512 * ps).unwrap();
        seg.track_dirty_pages();
        assert!(seg.tracks_dirty_pages());
        let _ = take_flushed(&p);
        // 段 2 の page 1、 段 1 の page 9、 段 0 の page 300 と 2
        seg.mark_dirty_level(ps + 8, 4, 2);
        seg.mark_dirty_level(9 * ps, 4, 1);
        seg.mark_dirty(300 * ps + 5, 8);
        seg.mark_dirty(2 * ps + 100, 8);
        seg.flush_dirty().unwrap();
        assert_eq!(take_flushed(&p), vec![(2 * ps, ps), (300 * ps, ps), (9 * ps, ps), (ps, ps)], "印のある page だけ、 段の順");
        assert!(!seg.has_dirty());
        seg.flush_dirty().unwrap();
        assert_eq!(take_flushed(&p), vec![], "書き出した後に同じ page をもう一度書いた");
        // 続いた page は 1 回で
        seg.mark_dirty(40 * ps, 3 * ps);
        seg.flush_dirty().unwrap();
        assert_eq!(take_flushed(&p), vec![(40 * ps, 3 * ps)]);
        // 書き出しの失敗: 印は段ごとに戻り、 次に書く
        seg.mark_dirty(50 * ps, 1);
        seg.mark_dirty_level(7 * ps, 1, 1);
        set_flush_hook(&p, || Err(io::Error::other("模した失敗")));
        assert!(seg.flush_dirty().is_err());
        clear_flush_hook(&p);
        let _ = take_flushed(&p);
        assert!(seg.has_dirty(), "書き出せなかった page の印が消えた");
        seg.flush_dirty().unwrap();
        assert_eq!(take_flushed(&p), vec![(50 * ps, ps), (7 * ps, ps)], "戻した印の段が変わった");
        // 全域の書き出しは印のある page を段の順に書いてから全域
        seg.mark_dirty_level(3 * ps, 1, 2);
        seg.mark_dirty(60 * ps, 1);
        seg.flush_all().unwrap();
        assert_eq!(take_flushed(&p), vec![(60 * ps, ps), (3 * ps, ps), (0, 512 * ps)]);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// `remap_to` が伸びた分を mmap する直前に Err を返す segment (path ごと)。 mmap の失敗を模す。
    static REMAP_FAILS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    pub(super) fn remap_hook(path: &Path) -> io::Result<()> {
        if REMAP_FAILS.lock().unwrap_or_else(|p| p.into_inner()).iter().any(|p| p == path) {
            return Err(io::Error::other("模した mmap の失敗"));
        }
        Ok(())
    }

    /// #535: 伸ばす mmap が失敗したら、 file の長さは伸ばす前に戻る (mmap している長さと file の長さが揃ったまま)。
    /// 旧実装は file だけ伸びたまま残り、 開き直すと mmap の長さが変わって、 封緘した `.crc` が合わなかった。
    #[test]
    fn failed_remap_rolls_the_file_length_back() {
        let p = dir("failed_remap").join("seg");
        let seg = SegmentMap::create(&p, 64 * MB, 4096).unwrap();
        let before = std::fs::metadata(&p).unwrap().len();
        assert_eq!(before as usize, seg.committed());
        REMAP_FAILS.lock().unwrap().push(p.clone());
        assert!(seg.grow_to(8 * MB).is_err(), "前提: mmap の失敗で伸ばすのが失敗する");
        REMAP_FAILS.lock().unwrap().retain(|x| x != &p);
        assert_eq!(seg.committed() as u64, before, "前提: mmap している長さは伸びていない");
        assert_eq!(std::fs::metadata(&p).unwrap().len(), before, "file だけ伸びたまま残った");
        // 失敗の後も伸ばせる
        seg.grow_to(8 * MB).unwrap();
        assert_eq!(std::fs::metadata(&p).unwrap().len(), 8 * MB as u64);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// #421: `flush_dirty` が 2 本同時に来たら、 後の方は前の方の msync が終わるまで返らない。 旧実装は
    /// 前の方が範囲を取り出した後の 「空」 を見てすぐ `Ok` を返し、 呼び側 (`oplog_sync`) がまだディスクに
    /// 届いていない page を前提に checkpoint を進めた (電源断の模擬で `oplog_sync` の返った値が消えた)。
    /// 前の方を msync の直前で止め、 後の方がその間に返らないことを見る (旧実装では毎回すぐ返って落ちる)。
    #[test]
    fn concurrent_flush_dirty_waits_for_the_one_in_flight() {
        use std::sync::mpsc;
        let p = dir("concurrent_flush").join("seg");
        let seg = std::sync::Arc::new(SegmentMap::create(&p, 4 * MB, 4 * MB).unwrap());
        unsafe { *seg.base() = 1 };
        seg.mark_dirty(0, 1);
        let (inside_tx, inside_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let (inside_tx, go_rx) = (Mutex::new(inside_tx), Mutex::new(go_rx));
        set_flush_hook(&p, move || {
            let _ = inside_tx.lock().unwrap().send(());
            let _ = go_rx.lock().unwrap().recv();
            Ok(())
        });
        let first = {
            let seg = seg.clone();
            std::thread::spawn(move || seg.flush_dirty())
        };
        inside_rx.recv().unwrap(); // 前の方は範囲を取り出し、 msync の直前で止まっている
        let (done_tx, done_rx) = mpsc::channel();
        let second = {
            let seg = seg.clone();
            std::thread::spawn(move || {
                let r = seg.flush_dirty();
                let _ = done_tx.send(());
                r
            })
        };
        let returned_early = done_rx.recv_timeout(std::time::Duration::from_millis(500)).is_ok();
        go_tx.send(()).unwrap();
        first.join().unwrap().unwrap();
        second.join().unwrap().unwrap();
        clear_flush_hook(&p);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
        assert!(!returned_early, "後から来た flush_dirty が、 前の flush の msync が終わる前に返った");
    }

    /// #801 並んだ書き出しが segment を選ぶ時: 別の flush が msync している最中の segment は印が無い (`has_dirty()` は false) が、
    /// `flush_pending()` は true。 その flush が失敗すると印が戻るので、 `flush_pending()` で選んだ側は自分で書き出す。
    /// 前は `has_dirty()` で選んでいて、 msync の最中の segment を飛ばし、 前の flush が失敗しても (電源が落ちても)
    /// 「全部書き出した」 と返った。
    #[test]
    fn flush_pending_sees_the_flush_in_flight() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::mpsc;
        let p = dir("flush_pending").join("seg");
        let seg = std::sync::Arc::new(SegmentMap::create(&p, 4 * MB, 4 * MB).unwrap());
        assert!(!seg.flush_pending(), "書いていない segment");
        unsafe { *seg.base() = 1 };
        seg.mark_dirty(0, 1);
        assert!(seg.flush_pending());
        let (inside_tx, inside_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let (inside_tx, go_rx) = (Mutex::new(inside_tx), Mutex::new(go_rx));
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        {
            let calls = calls.clone();
            // 1 回目 (前の flush) は msync の直前で止まってから失敗する。 2 回目からは通す
            set_flush_hook(&p, move || {
                if calls.fetch_add(1, Ordering::AcqRel) > 0 {
                    return Ok(());
                }
                let _ = inside_tx.lock().unwrap().send(());
                let _ = go_rx.lock().unwrap().recv();
                Err(io::Error::other("模した書き出しの失敗"))
            });
        }
        let first = {
            let seg = seg.clone();
            std::thread::spawn(move || seg.flush_dirty())
        };
        inside_rx.recv().unwrap();
        // 前提: 前の flush は印を取り出した後 = 印だけを見ると 「書くものが無い」
        assert!(!seg.has_dirty(), "前の flush が印を取り出していない (試験の前提)");
        assert!(seg.flush_pending(), "msync の最中の segment を、 書き出す分が無いと見た");
        let (picked_tx, picked_rx) = mpsc::channel::<bool>();
        let second = {
            let seg = seg.clone();
            std::thread::spawn(move || {
                // 書き出しが segment を選ぶ形 (`Engine::write_out_body`)
                let picked = seg.flush_pending();
                picked_tx.send(picked).unwrap();
                if picked { seg.flush_dirty() } else { Ok(()) }
            })
        };
        assert!(picked_rx.recv().unwrap());
        go_tx.send(()).unwrap();
        assert!(first.join().unwrap().is_err());
        second.join().unwrap().unwrap();
        clear_flush_hook(&p);
        assert_eq!(calls.load(Ordering::Acquire), 2, "前の flush が失敗した範囲を、 後の flush が書き出していない");
        assert_eq!(seg.dirty.load(Ordering::Acquire), DIRTY_NONE);
        assert!(!seg.flush_pending());
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// #421: 書き出しに失敗した範囲は印に戻る。 旧実装は取り出した範囲を捨てたので、 次の flush が
    /// 「空」 と見て `Ok` を返し、 呼び側 (consumer の周期 sync) が書き出していない page のまま checkpoint を
    /// 進めた。
    #[test]
    fn failed_flush_dirty_keeps_the_range_marked() {
        let p = dir("failed_flush").join("seg");
        let seg = SegmentMap::create(&p, 4 * MB, 4 * MB).unwrap();
        unsafe { *seg.base().add(3 * 4096) = 1 };
        seg.mark_dirty(3 * 4096, 1);
        let before = seg.dirty.load(Ordering::Acquire);
        set_flush_hook(&p, || Err(io::Error::other("模した書き出しの失敗")));
        assert!(seg.flush_dirty().is_err());
        clear_flush_hook(&p);
        assert_eq!(seg.dirty.load(Ordering::Acquire), before, "失敗した範囲が印に戻っていない");
        seg.flush_dirty().unwrap();
        assert_eq!(seg.dirty.load(Ordering::Acquire), DIRTY_NONE);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// 印は page 番号の範囲 [first, last] の和 (1 語に詰めても、 前後どちらに広げても範囲が合う)。
    #[test]
    fn mark_dirty_unions_page_ranges() {
        let p = dir("mark_union").join("seg");
        let seg = SegmentMap::create(&p, 64 * MB, 64 * MB).unwrap();
        let ps = runtime_page_size() as u64;
        // (first, last) の page 番号、 両端を含む
        let range = |seg: &SegmentMap| {
            let d = seg.dirty.load(Ordering::Acquire);
            (d >> 32, d & DIRTY_LAST_MASK)
        };
        seg.mark_dirty(5 * ps as usize + 7, 1);
        assert_eq!(range(&seg), (5, 5));
        seg.mark_dirty(ps as usize - 1, 2); // page 0 と 1 にまたがる
        assert_eq!(range(&seg), (0, 5));
        seg.mark_dirty(40 * MB, 1);
        assert_eq!(range(&seg), (0, 40 * MB as u64 / ps));
        seg.mark_dirty(2 * ps as usize, 1); // 中に入る = 変わらない
        assert_eq!(range(&seg), (0, 40 * MB as u64 / ps));
        seg.flush_dirty().unwrap();
        assert_eq!(seg.dirty.load(Ordering::Acquire), DIRTY_NONE);
        seg.mark_dirty(6 * ps as usize, ps as usize); // ちょうど page 6 の 1 枚 (page 7 に触れない)
        assert_eq!(range(&seg), (6, 6));
        seg.flush_dirty().unwrap();
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// #317: 一部の範囲だけの flush (header の先頭 16 byte など) は、 まだ flush していない分の数えを減らさない。
    /// 減らすのは、 その segment の書いた page が全部書き出される `flush_all` / `flush_dirty` の成功だけ。
    #[test]
    fn partial_flush_keeps_the_unflushed_count() {
        let p = dir("partial_flush").join("seg");
        let m = SegmentMap::create(&p, 64 * MB, 4096).unwrap();
        if !m.defers_alloc {
            return; // 書いた時点で空きに出る filesystem (ext4 / tmpfs) では数えない
        }
        m.grow_amortized(8 * MB).unwrap();
        let counted = m.unflushed.load(Ordering::Acquire);
        assert!(counted > 0, "伸ばした分が数えられていない");
        unsafe { *m.base() = 1 };
        m.mark_dirty(0, 1);
        m.flush_aligned(0, 16).unwrap();
        assert_eq!(m.unflushed.load(Ordering::Acquire), counted, "一部の flush で数えを減らした");
        m.flush_dirty().unwrap();
        assert_eq!(m.unflushed.load(Ordering::Acquire), 0, "全部書き出したのに数えが残った");
    }

    #[test]
    fn create_write_reopen_roundtrip() {
        let d = dir("roundtrip");
        let p = d.join("a.seg");
        let base;
        {
            let m = SegmentMap::create(&p, 64 * MB, 4096).unwrap();
            base = m.base() as usize;
            unsafe { *m.base().add(100) = 0xAB };
            m.grow_to(3 * MB).unwrap();
            assert_eq!(m.base() as usize, base, "grow で base が動いた");
            unsafe { *m.base().add(2 * MB + 7) = 0xCD };
            m.flush_all().unwrap();
        }
        let m = SegmentMap::open(&p, 64 * MB, false).unwrap();
        assert!(m.committed() >= 3 * MB);
        assert_eq!(unsafe { *m.base().add(100) }, 0xAB);
        assert_eq!(unsafe { *m.base().add(2 * MB + 7) }, 0xCD);
        // ファイル長は commit 分だけ (予約 64 MB ではない)
        assert!(m.file_len().unwrap() <= (3 * MB + 64 * 1024) as u64);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// 別 process 相当: 同じ file を 2 つの map で開き、 片方の伸長をもう片方が
    /// `refresh` で拾う。 base は動かず、 伸びた領域の内容が読める。
    #[test]
    fn reader_follows_writer_growth_via_refresh() {
        let d = dir("refresh");
        let p = d.join("a.seg");
        let w = SegmentMap::create(&p, 64 * MB, 4096).unwrap();
        let r = SegmentMap::open(&p, 64 * MB, true).unwrap();
        let rbase = r.base() as usize;
        assert!(r.is_readonly());
        assert!(matches!(r.grow_to(MB).unwrap_err().kind(), io::ErrorKind::PermissionDenied));

        w.grow_to(2 * MB).unwrap();
        unsafe { *w.base().add(MB + 5) = 0x77 };
        assert!(r.committed() < 2 * MB, "refresh 前に勝手に伸びている");
        let c = r.refresh().unwrap();
        assert!(c >= 2 * MB);
        assert_eq!(r.base() as usize, rbase, "refresh で base が動いた");
        assert_eq!(unsafe { *r.base().add(MB + 5) }, 0x77);
        // 二度目は no-op
        assert_eq!(r.refresh().unwrap(), c);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// request21 の要: 多数 segment を同時に開き、 ばらばらに伸ばしても
    /// (a) どの base も動かない (b) 他 segment のファイル長が動かない。
    #[test]
    fn many_segments_grow_independently() {
        let d = dir("many");
        let n = 120;
        let maps: Vec<SegmentMap> = (0..n)
            .map(|i| SegmentMap::create(&d.join(format!("{i:04}.seg")), 4 * MB, 4096).unwrap())
            .collect();
        let bases: Vec<usize> = maps.iter().map(|m| m.base() as usize).collect();
        let before: Vec<u64> = maps.iter().map(|m| m.file_len().unwrap()).collect();
        // 奇数番だけ伸ばす
        for (i, m) in maps.iter().enumerate() {
            if i % 2 == 1 {
                m.grow_to(MB + i * 4096).unwrap();
                unsafe { *m.base().add(MB) = i as u8 };
            }
        }
        for (i, m) in maps.iter().enumerate() {
            assert_eq!(m.base() as usize, bases[i], "segment {i} の base が動いた");
            let len = m.file_len().unwrap();
            if i % 2 == 1 {
                assert!(len >= MB as u64, "segment {i} が伸びていない");
                assert_eq!(unsafe { *m.base().add(MB) }, i as u8);
            } else {
                assert_eq!(len, before[i], "触っていない segment {i} のファイル長が動いた");
            }
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// request21 の要 2: 未 commit 領域の read は fault せず 0 を返す (sparse mmap と同じ)。
    /// store の read path を無改修で済ませる前提。
    #[test]
    fn reads_beyond_committed_are_zero_without_fault() {
        let d = dir("zeroread");
        let m = SegmentMap::create(&d.join("a.seg"), 64 * MB, 4096).unwrap();
        let far = 50 * MB;
        assert!(m.committed() < far);
        assert_eq!(unsafe { *m.base().add(far) }, 0, "未 commit 領域が 0 でない");
        // slice として読んでも同じ (Column::values_u32 相当)
        let s = unsafe { std::slice::from_raw_parts(m.base(), 64 * MB) };
        assert_eq!(s[far + 1], 0);
        // その後 commit を伸ばして書けば見える
        m.grow_to(far + 4096).unwrap();
        unsafe { *m.base().add(far) = 9 };
        assert_eq!(s[far], 9);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn grow_past_reservation_fails_and_is_idempotent() {
        let d = dir("reserve");
        let m = SegmentMap::create(&d.join("a.seg"), 2 * MB, 4096).unwrap();
        assert!(matches!(m.grow_to(3 * MB).unwrap_err().kind(), io::ErrorKind::OutOfMemory));
        m.grow_to(MB).unwrap();
        let c = m.committed();
        m.grow_to(MB / 2).unwrap();
        assert_eq!(m.committed(), c, "縮む方向の grow が効いた");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// #167: 空き不足は SIGBUS ではなく StorageFull で返る。
    #[test]
    fn enospc_is_reported_as_error() {
        let d = dir("enospc");
        let m = SegmentMap::create(&d.join("a.seg"), 64 * MB, 4096).unwrap();
        m.set_space_margin(u64::MAX / 2);
        let e = m.grow_to(MB).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::StorageFull);
        assert_eq!(m.space_denials(), 1);
        assert_eq!(m.file_len().unwrap(), runtime_page_size() as u64, "拒否したのにファイルが伸びた");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// #276: **別 page size の機械が作った segment を開ける**こと。
    /// 16 KiB page の機械は `create` の `initial.max(ps)` で最小 16 KiB のファイルを作る。
    /// それを 4 KiB page の機械が開くと、 修正前は reservation が runtime page で 4 KiB に
    /// 丸まって 「file の方が大きい」 と拒否していた (= 16K 機で焼いた DB が 4K 機で一切開かない)。
    ///
    /// runtime の page size は変えられないので **同じ形 = 宣言 size より大きいファイル**を
    /// 直接置いて再現する。 サイズは 16 KiB ではなく `RESERVE_ALIGN` — 16 KiB だと
    /// **16 KiB page の機械では修正前でも通ってしまい** (runtime page が既に覆う)、
    /// 回帰テストとして機能しない。 `RESERVE_ALIGN` なら想定するどの page size でも
    /// 修正前は必ず落ちる。
    #[test]
    fn open_accepts_segment_created_by_larger_page_host() {
        let d = dir("crosspage");
        let p = d.join("a.seg");
        std::fs::write(&p, vec![0u8; RESERVE_ALIGN]).unwrap();
        let m = SegmentMap::open(&p, 4096, true)
            .expect("別 page size の機械が作った segment が開けない (#276)");
        assert!(m.committed() >= RESERVE_ALIGN, "commit が file を覆っていない");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn open_rejects_file_larger_than_reservation() {
        let d = dir("toolarge");
        let p = d.join("a.seg");
        {
            let m = SegmentMap::create(&p, 8 * MB, 4096).unwrap();
            m.grow_to(4 * MB).unwrap();
        }
        assert!(matches!(
            SegmentMap::open(&p, MB, false).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        ));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn dirty_range_flush_only_touches_committed() {
        let d = dir("dirty");
        let m = SegmentMap::create(&d.join("a.seg"), 8 * MB, 4096).unwrap();
        m.grow_to(MB).unwrap();
        m.mark_dirty(10, 100);
        m.mark_dirty(MB - 8, 8);
        m.flush_dirty().unwrap();
        m.flush_dirty().unwrap(); // clean なら no-op
        assert!(m.flush(0, 2 * MB).is_err(), "committed を越えた flush が通った");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn fd_budget_caps_retained_fds_and_growth_still_works() {
        // 予算と保持数は process 全体で共有 (他 test が並走して増減する) ので、 絶対数ではなく
        // 「予算無制限なら持つ / 予算 1 (< 既に持っている数) なら持たない」 で判定する。
        let d = dir("fd_budget");
        set_fd_budget(usize::MAX);
        let a = SegmentMap::create(&d.join("a.seg"), 1 << 20, 4096).unwrap();
        let b = SegmentMap::create(&d.join("b.seg"), 1 << 20, 4096).unwrap();
        assert!(a.has_retained_fd() && b.has_retained_fd(), "予算内なら fd を持つ");
        assert!(retained_fds() >= 2);
        set_fd_budget(1);
        let c = SegmentMap::create(&d.join("c.seg"), 1 << 20, 4096).unwrap();
        assert!(!c.has_retained_fd(), "予算超過なら fd を持たない");
        // fd 無しでも grow は都度 open で動く (write も含めて)
        c.grow_to(64 * 1024).unwrap();
        assert!(c.committed() >= 64 * 1024);
        unsafe { *c.base().add(60 * 1024) = 7 };
        c.flush_all().unwrap();
        assert_eq!(std::fs::read(d.join("c.seg")).unwrap()[60 * 1024], 7);
        let n = retained_fds();
        drop(a);
        assert!(retained_fds() <= n - 1 || retained_fds() < n, "Drop で枠が返る");
        drop(b);
        drop(c);
        set_fd_budget(0);
        let _ = std::fs::remove_dir_all(&d);
    }
}
