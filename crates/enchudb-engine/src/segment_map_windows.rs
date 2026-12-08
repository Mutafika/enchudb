//! `SegmentMap` の Windows 版 ([[request21]] / v10 Phase 1)。 unix 版 (`segment_map.rs`) と
//! 同じ API を **sparse file の全域 map** で実装する:
//!
//! - create 時に `FSCTL_SET_SPARSE` を立てて `set_len(reserve)` → 全域を map する。
//!   NTFS の sparse file は書いた cluster しか実消費しないので、 **物理は書いた分**、
//!   見かけ (apparent) は予約サイズになる (unix 版は見かけも書いた分)
//! - 全域 map なので base 不動 / read は 0 / write は常に可 (`grow_to` は簿記だけ)。
//!   `refresh` も no-op
//! - `growable_map_stub.rs` が Windows を非対応にしていた問題 (#245 の背景) はこれで解消
//!
//! placeholder API (`VirtualAlloc2` + `MapViewOfFile3`、 Win10 1803+) で見かけも書いた分に
//! する版は後続 (request21 open question 3)。 まず動く形を優先。
//!
//! **本 file は macOS 上で `--target x86_64-pc-windows-msvc` の compile check のみ**。
//! 実機 runtime 検証は Phase 1 の完了条件に含める。
//!
//! 既知の差: readonly open で file 長 < reserve のとき (unix writer が作った segment を
//! Windows reader が開く = network share 前提で unsupported) は file 長までしか map
//! できず、 その先の read は fault する。

use std::fs::{File, OpenOptions};
use std::io;
use std::os::windows::io::AsRawHandle;
use std::path::{Path, PathBuf};
use std::ptr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use memmap2::{MmapMut, MmapOptions};

/// unix 版 (`segment_map::grow_stats`) との API parity。 Windows は grow に syscall が無い
/// (reserve 全体を最初から map する) ので回数だけ数え、 時間は 0。
static GROW_COUNT: AtomicU64 = AtomicU64::new(0);

/// これまでの segment commit 伸長要求の (回数, 合計 ns)。
pub fn grow_stats() -> (u64, u64) {
    (GROW_COUNT.load(Ordering::Relaxed), 0)
}
use windows_sys::Win32::Foundation::HANDLE;
use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
use windows_sys::Win32::System::Ioctl::FSCTL_SET_SPARSE;
use windows_sys::Win32::System::IO::DeviceIoControl;

const SPACE_MARGIN: u64 = 32 * 1024 * 1024;

/// 新しく開く / 作る segment の margin の既定値 (`set_default_space_margin`)。
static DEFAULT_SPACE_MARGIN: AtomicU64 = AtomicU64::new(SPACE_MARGIN);

/// 以後に開く / 作る segment の空き容量 margin の既定値 (プロセス全体、 既定 32 MB)。 open の中で伸ばす分
/// (索引の作り直し等) にも効かせたい時に open の前に呼ぶ。 開いた後は `Engine::set_space_margin`。
pub fn set_default_space_margin(bytes: u64) {
    DEFAULT_SPACE_MARGIN.store(bytes, Ordering::Relaxed);
}
const GRANULARITY: usize = 64 * 1024;

/// `mark_dirty` が範囲を持つ単位 (page = 4 KiB)。
const DIRTY_PAGE_SHIFT: u32 = 12;
/// 印が無い (first = u32::MAX > last = 0)。
const DIRTY_NONE: u64 = (u32::MAX as u64) << 32;
/// 書き出しの段の数 (unix 版の `segment_map::DIRTY_LEVELS` と同じ)。
pub const DIRTY_LEVELS: usize = 3;
const DIRTY_LAST_MASK: u64 = u32::MAX as u64;

fn align_up(v: usize, a: usize) -> usize {
    (v + a - 1) & !(a - 1)
}

fn wide(p: &Path) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    p.as_os_str().encode_wide().chain(std::iter::once(0)).collect()
}

fn free_bytes_for_path(p: &Path) -> io::Result<u64> {
    let dir = p.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let w = wide(dir);
    let mut avail: u64 = 0;
    let ok = unsafe { GetDiskFreeSpaceExW(w.as_ptr(), &mut avail, ptr::null_mut(), ptr::null_mut()) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(avail)
}

fn set_sparse(file: &File) -> io::Result<()> {
    let mut returned: u32 = 0;
    let ok = unsafe {
        DeviceIoControl(
            file.as_raw_handle() as HANDLE,
            FSCTL_SET_SPARSE,
            ptr::null(),
            0,
            ptr::null_mut(),
            0,
            &mut returned,
            ptr::null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub struct SegmentMap {
    path: PathBuf,
    map: MmapMut,
    reserved: usize,
    committed: AtomicUsize,
    readonly: bool,
    /// 書いた範囲 (`mark_dirty`)。 unix 版と同じく page 番号の [first, last] (両端を含む) を 1 語に詰める (上位 32 bit = first、
    /// 下位 32 bit = last、 空は `DIRTY_NONE`)。 前は lo / hi を別々の atomic に置いて `flush_dirty` が別々に swap していたので、
    /// 間に入った `mark_dirty` の片方だけを取り出し、 残りが 「空」 に化けた (unix 版は #421 で直した形、 Windows 版に無かった、 #1058)
    dirty: AtomicU64,
    /// #1075: 書き出しの段 1.. の印 ([`Self::mark_dirty_level`]、 `dirty` と同じ 1 語の page 範囲)。 [`Self::flush_dirty`] は
    /// 段 0 (`dirty`) → 段 1 → 段 2 の順に書き出す。 unix 版は page ごとの bit を持つが、 Windows は段ごとの範囲で持つ (段の順は
    /// 同じ。 段を使う `prev.seg` は page を後ろへ詰めて足す形なので、 範囲は使った page の分に収まる)
    later: [AtomicU64; DIRTY_LEVELS - 1],
    /// `flush_dirty` を 1 本ずつにする (unix 版の #421 / #801)。 後から来た flush が、 前の flush が取り出して書き出している最中の
    /// 範囲を 「空」 と見て返ると、 呼び側がまだディスクに届いていない page を前提に checkpoint を進める
    flush_lock: std::sync::Mutex<()>,
    space_margin: AtomicU64,
    space_denials: AtomicU64,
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
    pub fn create(path: &Path, reserve: usize, initial: usize) -> io::Result<Self> {
        let file = OpenOptions::new().read(true).write(true).create_new(true).open(path)?;
        let reserve = align_up(reserve.max(GRANULARITY), GRANULARITY);
        if align_up(initial, GRANULARITY) > reserve {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "initial > reserve"));
        }
        // sparse にしてから伸ばす (逆だと伸ばした分が実体化する fs がある)
        set_sparse(&file)?;
        file.set_len(reserve as u64)?;
        Self::map_whole(path.to_path_buf(), file, reserve, false)
    }

    pub fn open(path: &Path, reserve: usize, readonly: bool) -> io::Result<Self> {
        let file = OpenOptions::new().read(true).write(!readonly).open(path)?;
        let reserve = align_up(reserve.max(GRANULARITY), GRANULARITY);
        let len = file.metadata()?.len() as usize;
        if len > reserve {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("segment {} is {len} bytes, larger than reservation {reserve}", path.display()),
            ));
        }
        if !readonly && len < reserve {
            let _ = set_sparse(&file);
            file.set_len(reserve as u64)?;
        }
        Self::map_whole(path.to_path_buf(), file, reserve, readonly)
    }

    fn map_whole(path: PathBuf, file: File, reserve: usize, readonly: bool) -> io::Result<Self> {
        let len = (file.metadata()?.len() as usize).min(reserve);
        let map = unsafe {
            if readonly {
                // readonly でも型を揃えるため map_copy (private COW) ではなく map_mut を
                // 読み取り専用 handle で開けないので、 書き込み handle 無しの環境では
                // MmapOptions::map_mut が失敗する。 その場合は copy-on-write で読む。
                match MmapOptions::new().len(len).map_mut(&file) {
                    Ok(m) => m,
                    Err(_) => MmapOptions::new().len(len).map_copy(&file)?,
                }
            } else {
                MmapOptions::new().len(len).map_mut(&file)?
            }
        };
        drop(file);
        Ok(Self {
            path,
            map,
            reserved: reserve,
            committed: AtomicUsize::new(len),
            readonly,
            dirty: AtomicU64::new(DIRTY_NONE),
            later: [AtomicU64::new(DIRTY_NONE), AtomicU64::new(DIRTY_NONE)],
            flush_lock: std::sync::Mutex::new(()),
            space_margin: AtomicU64::new(DEFAULT_SPACE_MARGIN.load(Ordering::Relaxed)),
            space_denials: AtomicU64::new(0),
        })
    }

    /// 全域 map 済みなので簿記だけ。 予約超過は Err、 readonly で map 外は Err。
    pub fn grow_to(&self, new_size: usize) -> io::Result<()> {
        let aligned = align_up(new_size, GRANULARITY);
        if aligned <= self.committed.load(Ordering::Acquire) {
            return Ok(());
        }
        if aligned > self.reserved {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!("grow {aligned} exceeds reservation {} ({})", self.reserved, self.path.display()),
            ));
        }
        if self.readonly {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "readonly segment cannot grow (use refresh to follow the writer)",
            ));
        }
        // #167 相当: sparse の穴を書く前に空きを見る (best-effort)。
        if let Ok(free) = free_bytes_for_path(&self.path) {
            let delta = (aligned - self.committed()) as u64;
            let margin = self.space_margin.load(Ordering::Relaxed);
            if free < delta.saturating_add(margin) {
                self.space_denials.fetch_add(1, Ordering::Relaxed);
                return Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    format!(
                        "refusing to grow segment {}: {free} bytes free, need {delta} + {margin} margin (#167)",
                        self.path.display()
                    ),
                ));
            }
        }
        self.committed.store(aligned, Ordering::Release);
        Ok(())
    }

    pub fn grow_amortized(&self, needed: usize) -> io::Result<()> {
        GROW_COUNT.fetch_add(1, Ordering::Relaxed);
        self.grow_to(needed)
    }

    /// unix 版と同じ API (#970)。 Windows は先回りしない `grow_to` と同じ。
    pub fn grow_window(&self, new_size: usize, _write_from: usize) -> io::Result<()> {
        self.grow_to(new_size)
    }

    /// unix 版と同じ API (#327)。 Windows は section の commit が実体を持つので見かけの長さで見る。
    pub fn grow_apparent(&self, end: usize) -> io::Result<()> {
        self.grow_to(end)
    }

    /// unix 版と同じ API (#316 / #317)。 Windows は section の commit が実体を持つので見かけの長さで見る。
    pub fn touch_sparse(&self, start: usize, len: usize) -> io::Result<()> {
        self.grow_amortized(start + len)
    }

    pub fn refresh(&self) -> io::Result<usize> {
        Ok(self.committed())
    }

    pub fn base(&self) -> *mut u8 {
        self.map.as_ptr() as *mut u8
    }
    pub fn committed(&self) -> usize {
        self.committed.load(Ordering::Acquire)
    }
    /// unix 版と同じ API (#381)。 Windows の `grow_amortized` は要る位置までしか伸ばさない (先回りしない) ので何もしない。
    pub fn set_grow_cap(&self, _bytes: usize) {}
    /// unix 版と同じ API (#400)。 Windows の `grow_amortized` は先回りしないので何もしない。
    pub fn set_step_base(&self, _bytes: usize) {}

    pub fn reserved(&self) -> usize {
        self.reserved
    }
    pub fn is_readonly(&self) -> bool {
        self.readonly
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn file_len(&self) -> io::Result<u64> {
        Ok(std::fs::metadata(&self.path)?.len())
    }
    pub fn set_space_margin(&self, bytes: u64) {
        self.space_margin.store(bytes, Ordering::Relaxed);
    }
    pub fn space_denials(&self) -> u64 {
        self.space_denials.load(Ordering::Relaxed)
    }
    pub fn free_bytes(&self) -> io::Result<u64> {
        free_bytes_for_path(&self.path)
    }

    pub fn flush(&self, offset: usize, len: usize) -> io::Result<()> {
        if offset + len > self.map.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "flush past committed"));
        }
        if len == 0 || self.readonly {
            return Ok(());
        }
        self.map.flush_range(offset, len)
    }

    pub fn flush_aligned(&self, offset: usize, len: usize) -> io::Result<()> {
        if len == 0 {
            return Ok(());
        }
        let ps = 4096;
        let lo = offset & !(ps - 1);
        let hi = align_up(offset + len, ps).min(self.map.len());
        if hi <= lo {
            return Ok(());
        }
        self.flush(lo, hi - lo)
    }

    pub fn flush_all(&self) -> io::Result<()> {
        // 段の印を先に順に書き出す (全域の 1 回の書き出しは段の順を守らない)
        self.flush_dirty()?;
        self.flush(0, self.map.len())
    }

    /// #1075: 段ごとの印を持つ (unix 版の `track_dirty_pages`)。 Windows は段の範囲をいつも持つので何もしない。
    pub fn track_dirty_pages(&self) {}

    /// [`Self::mark_dirty`] の、 書き出しの段 `level` (< [`DIRTY_LEVELS`]) を言う版。 段 0 は `mark_dirty` と同じ。
    #[inline]
    pub fn mark_dirty_level(&self, offset: usize, len: usize, level: usize) {
        if len == 0 {
            return;
        }
        let Some(range) = level.checked_sub(1).and_then(|i| self.later.get(i)) else { return self.mark_dirty(offset, len) };
        let first = (offset >> DIRTY_PAGE_SHIFT) as u64;
        let last = ((offset + len - 1) >> DIRTY_PAGE_SHIFT) as u64;
        widen_range(range, range.load(Ordering::Relaxed), first, last);
    }

    /// unix 版と同じく page 単位に丸めて持つ (順次 write で cell ごとに RMW を踏まない)。
    #[inline]
    pub fn mark_dirty(&self, offset: usize, len: usize) {
        if len == 0 {
            return;
        }
        let first = (offset >> DIRTY_PAGE_SHIFT) as u64;
        let last = ((offset + len - 1) >> DIRTY_PAGE_SHIFT) as u64;
        let cur = self.dirty.load(Ordering::Relaxed);
        if cur >> 32 <= first && cur & DIRTY_LAST_MASK >= last {
            return;
        }
        widen_range(&self.dirty, cur, first, last);
    }

    /// `mark_dirty` の印が付いているか (unix 版と同じ。 どの段でも)。 書き出す segment を選ぶ時は [`Self::flush_pending`] を使うこと。
    pub fn has_dirty(&self) -> bool {
        std::iter::once(&self.dirty).chain(&self.later).any(|r| {
            let d = r.load(Ordering::Acquire);
            d & DIRTY_LAST_MASK >= d >> 32
        })
    }

    /// 印の付いた範囲の大きさ (byte。 unix 版と同じ口。 段の範囲の和)。
    pub fn dirty_bytes(&self) -> usize {
        std::iter::once(&self.dirty)
            .chain(&self.later)
            .map(|r| {
                let d = r.load(Ordering::Acquire);
                let (first, last) = (d >> 32, d & DIRTY_LAST_MASK);
                if last < first { 0 } else { ((last - first + 1) as usize).saturating_mul(1 << DIRTY_PAGE_SHIFT) }
            })
            .fold(0usize, usize::saturating_add)
    }

    /// 書き出す分が残っているか (unix 版の `flush_pending` と同じ、 #801): 印が付いている、 または別の [`Self::flush_dirty`] が
    /// この segment を書き出している最中 (その flush は印を取り出してから書き出すので、 その間 `has_dirty` は false)。
    pub fn flush_pending(&self) -> bool {
        match self.flush_lock.try_lock() {
            Ok(_none_in_flight) => self.has_dirty(),
            Err(std::sync::TryLockError::Poisoned(p)) => {
                let _none_in_flight = p.into_inner();
                self.has_dirty()
            }
            Err(std::sync::TryLockError::WouldBlock) => true,
        }
    }

    /// 印の範囲だけ書き出して印を消す (unix 版と同じ約束、 #421)。 返った時、 呼ぶ前に印を付けた page は全部書き出してある
    /// (同時に走る別の flush が取り出していても、 それが終わるまで待つ)。 書き出しに失敗した範囲は印に戻す。
    ///
    /// #1075: 段 0 (`mark_dirty`) → 段 1 → 段 2 ([`Self::mark_dirty_level`]) の順に書き出す。 書き出せなかった段とその後の段は印に
    /// 戻す (前の段は書き出した)。
    pub fn flush_dirty(&self) -> io::Result<()> {
        let _one_at_a_time = self.flush_lock.lock().unwrap_or_else(|p| p.into_inner());
        let ranges: Vec<&AtomicU64> = std::iter::once(&self.dirty).chain(&self.later).collect();
        let taken: Vec<u64> = ranges.iter().map(|r| r.swap(DIRTY_NONE, Ordering::AcqRel)).collect();
        for (level, &d) in taken.iter().enumerate() {
            let (first, last) = (d >> 32, d & DIRTY_LAST_MASK);
            if last < first {
                continue;
            }
            let (lo, hi) = ((first as usize) << DIRTY_PAGE_SHIFT, (last as usize + 1) << DIRTY_PAGE_SHIFT);
            if let Err(e) = self.flush_aligned(lo, hi - lo) {
                for (r, &d) in ranges.iter().zip(&taken).skip(level) {
                    let (first, last) = (d >> 32, d & DIRTY_LAST_MASK);
                    if last >= first {
                        widen_range(r, r.load(Ordering::Relaxed), first, last);
                    }
                }
                return Err(e);
            }
        }
        Ok(())
    }
}

/// 印の範囲 `range` を page [first, last] まで広げる (unix 版と同じ、 1 語の CAS)。
#[cold]
#[inline(never)]
fn widen_range(range: &AtomicU64, mut cur: u64, first: u64, last: u64) {
    debug_assert!(last < u64::from(u32::MAX), "segment の page 番号が 32 bit を越えた");
    loop {
        let (cfirst, clast) = (cur >> 32, cur & DIRTY_LAST_MASK);
        // 空 (clast < cfirst) の時、 min / max は [first, last] そのものになる
        let next = if clast < cfirst { (first << 32) | last } else { (cfirst.min(first) << 32) | clast.max(last) };
        if next == cur {
            return;
        }
        match range.compare_exchange_weak(cur, next, Ordering::Release, Ordering::Relaxed) {
            Ok(_) => return,
            Err(now) => cur = now,
        }
    }
}
