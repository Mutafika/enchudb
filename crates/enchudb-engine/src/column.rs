//! Column — 固定長カラム。Region経由で単一mmapの一部を使う。
//!
//! remap なし。ロックなし。ensure_capacity なし。
//! 仮想アドレス空間だけ確保、物理メモリは書いたページ分だけ。

use std::sync::atomic::{AtomicU32, Ordering};
use crate::region::Region;

const HEADER: usize = 16;

/// Column region 先頭のメタ領域 (count / value_size / max_entities / cell の開始位置)。
/// growable backing で「header を読む前にどこまで commit すべきか」を
/// 呼び側 (engine の v9 version column) が知るために公開する。
pub const HEADER_BYTES: usize = HEADER;

/// #400: cell を header から離して置く時の、 cell の開始位置 (region 先頭から)。
///
/// APFS は、 書いた所に隣り合う **16 MiB 未満の穴**を書いた時に 0 で埋めて実体化する (手元の計測: 64 MiB の file でも
/// 3 MiB 地点に書くと先頭から 3 MiB が実体になる。 穴が 16 MiB をわずかに越えると埋めない)。 cell の位置は DB 全体の
/// 通し eid なので、 後ろの table の列は header (先頭) と自分の行の間が全部穴で、 eid が約 400 万 (u32 の cell) までは
/// その穴が実ディスクになっていた。 cell を header から 17 MiB 離すと、 その穴が埋まらない。 離した分は file の上の穴と
/// 仮想の予約だけで、 実ディスクも RAM も食わない。
pub const CELLS_PAD: usize = 17 << 20;

/// header の cell の開始位置の欄 (u32)。 0 = 旧形式 (`HEADER` の直後から)。
const CELLS_AT: usize = 12;

pub struct Column {
    region: Region,
    count: AtomicU32,
    pub(crate) value_size: u32,
    pub(crate) max_entities: u32,
    /// cell の開始位置 (region 先頭から)。 `HEADER` (旧形式) か `CELLS_PAD` (#400)。
    cells: usize,
}

unsafe impl Sync for Column {}
unsafe impl Send for Column {}

impl Column {
    /// `padded` = cell を header から `CELLS_PAD` 離して置く (#400)。 region は `CELLS_PAD - HEADER` だけ長く取ること。
    pub fn init(region: Region, value_size: u32, max_entities: u32, padded: bool) -> Self {
        let cells = if padded { CELLS_PAD } else { HEADER };
        region.write_at(0, &0u32.to_le_bytes());
        region.write_at(4, &value_size.to_le_bytes());
        region.write_at(8, &max_entities.to_le_bytes());
        region.write_at(CELLS_AT, &Self::cells_field(cells).to_le_bytes());
        // #414: concurrent の書き出し (`flush_dirty`) は印の付いた範囲だけ msync する。 印が無いと、 実行中に
        // 足した列の header は書き出されない (電源断の後に value_size 0 の列になる)
        region.mark_dirty(0, HEADER);
        Self::with_cells(region, 0, value_size, max_entities, cells)
    }

    /// open 時の load。 header の value_size が 0 = header が一度もディスクに届いていない (作った直後に
    /// 電源が落ちた、 #414) なら、 書かれていない列として組む (`init_lazy`、 header は最初の書き込みが書く)。
    /// そのまま `load` すると value_size 0 の列になり、 読みの assert (`values_u32`) で落ちる。
    ///
    /// header が書かれていれば中身を確かめる (#526): 値の幅が `value_size` (紐の型の幅) と同じ、 cell の位置が 2 つの形
    /// (`HEADER` / `CELLS_PAD`) のどちらか、 件数の cell が region に入る。 合わなければ Err (壊れた DB。 そのまま組むと、
    /// 幅の合わない cell を読む所で panic する)。
    pub fn load_or_unwritten(region: Region, value_size: u32, max_entities: u32, padded: bool) -> Result<Self, String> {
        if region.len() < HEADER {
            return Err(format!("column region too small ({} bytes)", region.len()));
        }
        let stored_vs = u32::from_le_bytes(region.slice()[4..8].try_into().unwrap());
        if stored_vs == 0 {
            return Ok(Self::init_lazy(region, value_size, max_entities, padded));
        }
        if stored_vs != value_size {
            return Err(format!("column header corrupt: value size {stored_vs}, expected {value_size}"));
        }
        let col = Self::load(region);
        if col.cells != HEADER && col.cells != CELLS_PAD {
            return Err(format!("column header corrupt: cells at {}", col.cells));
        }
        let end = col.count() as usize * value_size as usize + col.cells;
        if end > col.region.len() {
            return Err(format!(
                "column header corrupt: {} cells end at {end}, past the region ({} bytes)",
                col.count(),
                col.region.len()
            ));
        }
        Ok(col)
    }

    fn cells_field(cells: usize) -> u32 {
        if cells == HEADER { 0 } else { cells as u32 }
    }

    fn with_cells(region: Region, count: u32, value_size: u32, max_entities: u32, cells: usize) -> Self {
        if cells != HEADER {
            // 伸ばす歩幅を cell の量で決める (file の長さで決めると、 離した分で最初から 16 MB ずつ伸ばし、 末尾の穴が
            // 埋められる)
            region.set_grow_base(cells);
        }
        Self { region, count: AtomicU32::new(count), value_size, max_entities, cells }
    }

    /// region を **1 byte も触らずに** 空の column を組み立てる (request18)。
    ///
    /// growable backing では commit が単調 high-water なので、 variable cluster
    /// 末尾に置かれた region (v9 version column / tombstone column) の header を
    /// 読み書きするだけで **手前の vocab_data / content_data / leaf_data が丸ごと
    /// commit される** (100K entity の growable DB で create 直後 1.7 GB)。
    /// header は最初の実書き込み直前に `ensure_header` が書く。
    pub fn init_lazy(region: Region, value_size: u32, max_entities: u32, padded: bool) -> Self {
        let cells = if padded { CELLS_PAD } else { HEADER };
        Self::with_cells(region, 0, value_size, max_entities, cells)
    }

    /// `init_lazy` で作った column の header を確定させる。 既に書かれていれば no-op。
    /// 呼び側は先に `ensure_committed_for` で region 先頭を commit しておくこと。
    #[inline]
    pub fn ensure_header(&self) {
        let stored = u32::from_le_bytes(self.region.slice()[4..8].try_into().unwrap());
        if stored != self.value_size {
            self.region.write_at(4, &self.value_size.to_le_bytes());
            self.region.write_at(8, &self.max_entities.to_le_bytes());
            self.region.write_at(CELLS_AT, &Self::cells_field(self.cells).to_le_bytes());
            self.region.mark_dirty(0, HEADER);
        }
    }

    pub fn load(region: Region) -> Self {
        let mm = region.slice();
        let count = u32::from_le_bytes(mm[0..4].try_into().unwrap());
        let value_size = u32::from_le_bytes(mm[4..8].try_into().unwrap());
        let max_entities = u32::from_le_bytes(mm[8..12].try_into().unwrap());
        let cells = match u32::from_le_bytes(mm[CELLS_AT..CELLS_AT + 4].try_into().unwrap()) {
            0 => HEADER,
            c => c as usize,
        };
        Self::with_cells(region, count, value_size, max_entities, cells)
    }

    pub fn region_size(max_entities: u32, value_size: u32) -> usize {
        HEADER + (max_entities as usize) * (value_size as usize)
    }

    /// cell を `CELLS_PAD` 離して置いているか (#400)。
    pub fn is_padded(&self) -> bool {
        self.cells != HEADER
    }

    /// file の先頭 16 B (column の header) から、 cell の開始位置を読む (#400、 0 = 旧形式の `HEADER`)。
    pub fn cells_offset_of(header: &[u8]) -> usize {
        match header.get(CELLS_AT..CELLS_AT + 4).map(|b| u32::from_le_bytes(b.try_into().unwrap())) {
            Some(c) if c != 0 => c as usize,
            _ => HEADER,
        }
    }

    #[inline]
    pub fn set(&self, entity_id: u32, value: &[u8]) {
        let vs = self.value_size as usize;
        let off = self.cells + (entity_id as usize) * vs;
        let len = value.len().min(vs);
        self.region.write_at(off, &value[..len]);
        self.region.mark_dirty(off, len);
    }

    /// growable backing 用: `entity_id` の cell まで file の commit を伸ばす。
    /// 静的 backing (通常の mmap / memory) では no-op。
    ///
    /// variable cluster の末尾に置かれる region (v9 version column / tombstone
    /// column) は初期 commit の外にあるので、 **書く前に必ず呼ぶこと** —
    /// 呼ばずに触ると未コミット page への書き込みで SIGBUS する。
    #[inline]
    pub fn ensure_committed_for(&self, entity_id: u32) -> std::io::Result<()> {
        let vs = self.value_size.max(1) as usize;
        self.region.ensure_committed(self.cells + (entity_id as usize + 1) * vs)
    }

    /// `entity_id` の cell が commit 済みか (伸ばさない、 atomic の読み 1 回)。
    #[inline]
    pub fn is_committed_for(&self, entity_id: u32) -> bool {
        let vs = self.value_size.max(1) as usize;
        self.region.is_committed(self.cells + (entity_id as usize + 1) * vs)
    }

    #[inline]
    pub fn get(&self, entity_id: u32) -> &[u8] {
        let vs = self.value_size as usize;
        let off = self.cells + (entity_id as usize) * vs;
        let mm = self.region.slice();
        &mm[off..off + vs]
    }

    /// #106: 4B 値を Release で publish する (leaf offset 用)。 `load_u32_acquire` と対で、
    /// この offset を書く *前* の書込 (= LeafStore slot の payload/gen) の可視性を保証する。
    /// これが無いと reader が「新 offset は見えるが leaf slot はまだ stale」を掴み、
    /// seqlock (gen) を stale 値で誤通過して torn read になる。 value_size==4 前提。
    #[inline]
    pub fn store_u32_release(&self, entity_id: u32, v: u32) {
        let off = self.cells + (entity_id as usize) * (self.value_size as usize);
        self.region.as_atomic_u32(off).store(v, Ordering::Release);
        self.region.mark_dirty(off, 4);
    }

    /// #106: 4B 値を Acquire で読む (`store_u32_release` と対)。 value_size==4 前提。
    #[inline]
    pub fn load_u32_acquire(&self, entity_id: u32) -> u32 {
        let off = self.cells + (entity_id as usize) * (self.value_size as usize);
        self.region.as_atomic_u32(off).load(Ordering::Acquire)
    }

    /// 4B 値を Relaxed で読む (atomic だが順序は付けない)。 読む cell の書き手と別の鍵で順序が付いている時だけ使う
    /// (`HimoStore` の詰め直しの照らし)。 value_size==4 前提。
    #[inline]
    pub fn load_u32_relaxed(&self, entity_id: u32) -> u32 {
        let off = self.cells + (entity_id as usize) * (self.value_size as usize);
        self.region.as_atomic_u32(off).load(Ordering::Relaxed)
    }

    /// 64 bit 列の cell を Relaxed で読む (`load_u32_relaxed` の 8B 版)。 value_size==8 前提。
    #[inline]
    pub fn load_u64_relaxed(&self, entity_id: u32) -> u64 {
        debug_assert_eq!(self.value_size, 8);
        let off = self.cells + (entity_id as usize) * 8;
        self.region.as_atomic_u64(off).load(Ordering::Relaxed)
    }

    /// 64 bit 列の cell を Release で書く (`store_u32_release` の 8B 版)。 value_size==8 前提。
    #[inline]
    pub fn store_u64_release(&self, entity_id: u32, v: u64) {
        debug_assert_eq!(self.value_size, 8);
        let off = self.cells + (entity_id as usize) * 8;
        self.region.as_atomic_u64(off).store(v, Ordering::Release);
        self.region.mark_dirty(off, 8);
    }

    /// 64 bit 列の cell を Acquire で読む。 value_size==8 前提。
    #[inline]
    pub fn load_u64_acquire(&self, entity_id: u32) -> u64 {
        debug_assert_eq!(self.value_size, 8);
        let off = self.cells + (entity_id as usize) * 8;
        self.region.as_atomic_u64(off).load(Ordering::Acquire)
    }

    /// 0.8.6: u32 packed value slice。 SIMD 集計 / 全件 scan 用の fast path。
    /// `value_size == 4` (= Number / Tag / Leaf 等の通常 himo) でのみ意味あり。
    /// 戻り値の長さは `count()`、 stored 形式 (= 0 = 未設定、 N = 値 N-1)。
    ///
    /// HEADER (= 16 bytes) は u32 alignment、 mmap region は page-aligned なので
    /// アライン安全。 LE 前提 (aarch64 / x86_64 等の supported target で OK)。
    #[inline]
    /// 先頭 `n` 個 (count まで) の cell の生の byte。 開く時の線形な走査用 (書き込みと並走しない場面でだけ使うこと、
    /// `values_u32` と同じ非 atomic な view)。 count までの cell は書き手が commit してから書いているので読める。
    pub fn cells_raw(&self, n: u32) -> &[u8] {
        let n = n.min(self.count()) as usize;
        let vs = self.value_size as usize;
        let mm = self.region.slice();
        &mm[self.cells..self.cells + n * vs]
    }

    /// 先頭 `count()` 個の cell を atomic の並びで (#1076: 円柱を組まずに書き手と並んでなめる。 `values_u32` / `get` の
    /// `&[u8]` は書き手の atomic な store と data race になる)。 value_size==4 前提。
    #[inline]
    pub fn cells_atomic_u32(&self) -> &[std::sync::atomic::AtomicU32] {
        assert_eq!(self.value_size, 4, "cells_atomic_u32 requires value_size == 4");
        self.region.atomic_u32_slice(self.cells, self.count() as usize)
    }

    /// [`cells_atomic_u32`](Self::cells_atomic_u32) の 8 byte 版。 value_size==8 前提。
    #[inline]
    pub fn cells_atomic_u64(&self) -> &[std::sync::atomic::AtomicU64] {
        assert_eq!(self.value_size, 8, "cells_atomic_u64 requires value_size == 8");
        self.region.atomic_u64_slice(self.cells, self.count() as usize)
    }

    pub fn values_u32(&self) -> &[u32] {
        // 64 bit 列を 4B ずつ読むと値が化ける (黙った破損) ので release でも止める
        assert_eq!(self.value_size, 4, "values_u32 requires value_size == 4");
        let n = self.count() as usize;
        let mm = self.region.slice();
        // SAFETY: HEADER (16) は u32 アラインで、 mmap region は page-aligned。
        // n * 4 <= max_entities * 4 (= region 内 packed 領域の上限)。
        // u32 LE は aarch64 / x86_64 で native u32 と一致。
        let base = unsafe { mm.as_ptr().add(self.cells) as *const u32 };
        unsafe { std::slice::from_raw_parts(base, n) }
    }

    #[inline]
    pub fn clear(&self, entity_id: u32) {
        let vs = self.value_size as usize;
        let off = self.cells + (entity_id as usize) * vs;
        // v10: 未 commit の cell は zero page で既に 0 (= 未設定)。 書くと fault するので触らない。
        if !self.region.is_committed(off + vs) {
            return;
        }
        // #424: 値の cell は lock 無しの読み手が 1 回の atomic load で読む (`load_u32_acquire` / `load_u64_acquire`)。
        // memset で消すと 1 byte ずつ書かれることがあり (macOS)、 途中の 「一部だけ 0」 を書いていない値として読む
        match vs {
            4 => self.region.as_atomic_u32(off).store(0, Ordering::Release),
            8 => self.region.as_atomic_u64(off).store(0, Ordering::Release),
            _ => self.region.fill_at(off, vs, 0),
        }
        self.region.mark_dirty(off, vs);
    }

    pub fn count(&self) -> u32 { self.count.load(Ordering::Relaxed) }

    /// count を eid+1 まで引き上げる（atomic、並列安全）。
    ///
    /// 2026-10-11: cylinder を組んでいない紐の書き手は、 紐の write_lock を取らずに並んで呼ぶ (`write_gate`)。 header の
    /// count も fetch_max で上げる (読んでから書くと、 並んだ書き手の小さい値が大きい値を上書きして count が戻る)。 伸ばさない
    /// 書き込み (ほとんど) は読むだけにして、 並んで書く書き手が count の cache line を取り合わないようにする。
    pub fn ensure_count(&self, eid: u32) {
        let needed = eid + 1;
        if self.count.load(Ordering::Relaxed) < needed {
            self.count.fetch_max(needed, Ordering::Relaxed);
        }
        // mmapヘッダにも書く。 count は rebuild/flush 時に確定するので、ここでは最大値。 自分の cell の分は自分で上げる
        // (別の書き手が上げている最中でも、 その書き手を待たずに header が自分の cell を覆う)
        let header = self.region.as_atomic_u32(0);
        if header.load(Ordering::Relaxed) < needed {
            header.fetch_max(needed, Ordering::Relaxed);
            // #413: 印を付けないと concurrent の書き出し (`flush_dirty`) が header の page を msync しない。
            // 電源断の後に count が古い値に戻り、 書き出し済みの cell が見えなくなる
            self.region.mark_dirty(0, 4);
        }
    }

    /// flush用: 現在のcountをmmapヘッダに書き出す。
    pub fn sync_count(&self) {
        let c = self.count.load(Ordering::Relaxed);
        self.region.write_at(0, &c.to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 並んで count を上げる書き手が居ても、 header の count は一番大きい値で終わる (戻らない)。 版数の列
    /// (`Engine::store_cell_hlc`) は行の lock だけで並んで `ensure_count` を呼び、 2026-10-11 からは円柱を組んでいない紐の
    /// 列も紐の write_lock を取らずに呼ぶ (`write_gate`)。 旧: header を読んでから書いたので、 先に読んだ小さい値が後の
    /// 大きい値を上書きし、 電源断の後に count が戻って書いた cell が見えなくなりえた。
    #[test]
    fn concurrent_growth_never_lowers_the_header_count() {
        const THREADS: u32 = 8;
        const PER: u32 = 4_000;
        let n = THREADS * PER;
        let mut lowered = 0;
        for round in 0..20 {
            let bytes = HEADER + n as usize * 4;
            // 8 byte にそろえた buffer (`u8` の Vec だと atomic の参照が Miri で 「そろっていない」 UB になる)
            let words = Box::leak(vec![0u64; bytes.div_ceil(8)].into_boxed_slice());
            let col = Column::init(unsafe { Region::new(words.as_mut_ptr().cast::<u8>(), bytes) }, 4, n, false);
            let start = std::sync::Barrier::new(THREADS as usize);
            std::thread::scope(|s| {
                for t in 0..THREADS {
                    let (col, start) = (&col, &start);
                    s.spawn(move || {
                        start.wait();
                        // thread ごとに飛び飛びの eid を下から順に (全 thread が同時に末尾を伸ばす)
                        for i in 0..PER {
                            col.ensure_count(i * THREADS + t);
                        }
                    });
                }
            });
            let header = u32::from_le_bytes(col.region.slice()[0..4].try_into().unwrap());
            assert_eq!(col.count(), n, "round {round}: count");
            if header != n {
                lowered += 1;
                eprintln!("round {round}: header {header} < {n}");
            }
        }
        assert_eq!(lowered, 0, "header の count が戻った回数");
    }
}
