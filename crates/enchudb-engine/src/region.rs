//! Region — 単一 mmap ファイル内のスライス。 ロックなし。
//!
//! 通常モードでは `ptr + len` だけ持って raw deref する単純な view だが、
//! `with_grower` で生成した Region は **SegmentMap への back-reference** と
//! **ファイル内オフセット** を保持し、 `ensure_committed(end)` で書き込み境界
//! までの commit を要求できる。 store 側 (vocabulary / content_store / cylinder)
//! が data_end を進める前に呼ぶのが期待されるパターン。

use std::sync::atomic::{AtomicU8, AtomicU32, Ordering};
#[cfg(not(target_arch = "wasm32"))]
use std::sync::Arc;

#[cfg(not(target_arch = "wasm32"))]
use crate::segment_map::SegmentMap;

pub struct Region {
    ptr: *mut u8,
    len: usize,
    /// Optional growth backref (request21 / v10): region が載っている segment。
    /// 未 commit 領域の read は zero page で 0 を返し、 write の前に
    /// `ensure_committed` で file-backed commit を伸ばす。 `None` は `Memory`
    /// backing (packed 1 blob、 全域 commit 済み)。 wasm32 には無い。
    #[cfg(not(target_arch = "wasm32"))]
    grower: Option<Arc<SegmentMap>>,
    /// Offset of this region's start within the underlying file.
    /// Required to translate "end within region" → "end within file"
    /// before calling `SegmentMap::grow_amortized`.
    #[cfg(not(target_arch = "wasm32"))]
    file_offset: usize,
}

unsafe impl Send for Region {}
unsafe impl Sync for Region {}

impl Region {
    /// # Safety
    /// ptr must point to a valid mutable memory region of at least `len`
    /// bytes that outlives this Region.
    pub unsafe fn new(ptr: *mut u8, len: usize) -> Self {
        Self {
            ptr,
            len,
            #[cfg(not(target_arch = "wasm32"))]
            grower: None,
            #[cfg(not(target_arch = "wasm32"))]
            file_offset: 0,
        }
    }

    /// Growable backing 用 ctor。 `grower` の `base() + file_offset` が
    /// この region の先頭。 `len` は region の **論理上限** (= layout 上の
    /// セクション幅)、 実際に commit されているのは `grower.committed()`
    /// と `file_offset` の関係で決まる。 store 側が region 内オフセット
    /// `end_in_region` まで使いたいときに `ensure_committed(end_in_region)`
    /// を呼ぶ。
    ///
    /// # Safety
    /// `grower.base() + file_offset` から `len` バイトが reservation 内に
    /// 収まっていること (caller responsibility)。
    #[cfg(not(target_arch = "wasm32"))]
    pub unsafe fn with_grower(
        grower: Arc<SegmentMap>,
        file_offset: usize,
        len: usize,
    ) -> Self {
        let ptr = unsafe { grower.base().add(file_offset) };
        Self {
            ptr,
            len,
            grower: Some(grower),
            file_offset,
        }
    }

    /// request21 (v10): segment 全体 (offset 0 から `len`) を region にする。
    ///
    /// # Safety
    /// `len <= grower.reserved()` (caller responsibility)。
    #[cfg(not(target_arch = "wasm32"))]
    pub unsafe fn from_segment(seg: Arc<SegmentMap>, len: usize) -> Self {
        debug_assert!(len <= seg.reserved());
        unsafe { Self::with_grower(seg, 0, len) }
    }

    /// region の `base` byte 目から先の量で、 segment を伸ばす歩幅を決めさせる (#400: cell を header から離した column)。
    /// `Memory` backing では何もしない。
    pub fn set_grow_base(&self, base: usize) {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = &self.grower {
            g.set_step_base(self.file_offset + base);
        }
        let _ = base;
    }

    /// 実際に file-backed で commit されている長さ (region 内)。 静的 backing は `len`。
    /// CRC 計算や dump で 「予約全域 (zero page) を舐めない」 ために使う。
    pub fn committed_len(&self) -> usize {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = &self.grower {
            return g.committed().saturating_sub(self.file_offset).min(self.len);
        }
        self.len
    }

    #[inline(always)]
    pub fn slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    /// `off..off+src.len()` に `src` を書く。 `&mut [u8]` を **実体化せず** raw
    /// pointer 経由で書くので、 `slice()` の `&[u8]` や別 slot への書込と並行しても
    /// aliasing *参照* を作らない (issue #83 option 2: `slice_mut(&self) -> &mut [u8]`
    /// の廃止代替)。 `&self` で interior-mutate するのは `as_atomic_u32().store()` と
    /// 同じ扱い (`unsafe impl Sync` = 単一 writer + in-process lock の運用不変式)。
    ///
    /// # Panics
    /// - `off + src.len() > len` なら panic
    #[inline(always)]
    pub fn write_at(&self, off: usize, src: &[u8]) {
        assert!(
            off + src.len() <= self.len,
            "write_at out of range: {} + {} > {}",
            off,
            src.len(),
            self.len
        );
        // SAFETY: 範囲は上の assert 済み。 src (caller buffer) は region 外なので
        // 非重複。 `&mut [u8]` を作らないので aliasing 参照が発生しない。
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), self.ptr.add(off), src.len());
        }
    }

    /// `off..off+len` を `val` で埋める (memset)。 `write_at` と同じく `&mut [u8]`
    /// を作らない (issue #83)。
    ///
    /// # Panics
    /// - `off + len > self.len` なら panic
    #[inline(always)]
    pub fn fill_at(&self, off: usize, len: usize, val: u8) {
        assert!(
            off + len <= self.len,
            "fill_at out of range: {} + {} > {}",
            off,
            len,
            self.len
        );
        // SAFETY: 範囲は上の assert 済み。 `&mut [u8]` を作らない。
        unsafe {
            std::ptr::write_bytes(self.ptr.add(off), val, len);
        }
    }

    /// `off..off+src.len()` を **relaxed-atomic** で書く (#113 seqlock payload 用)。
    /// reader の `read_atomic` と対で、 payload の plain-vs-plain data race (= 形式上 UB、
    /// weak-memory で稀に seqlock を破る #106 残渣) を除去する。 relaxed でも writer 側の
    /// `fence(Release)` + gen の Release store が可視性順序を与えるので seqlock は健全。
    /// 4B aligned の bulk は `AtomicU32`、 端数 (<4B) は `AtomicU8`。
    ///
    /// # Panics
    /// - `off + src.len() > len`、 または `off % 4 != 0` (payload 開始は 4B aligned 前提)
    #[inline]
    pub fn write_atomic(&self, off: usize, src: &[u8]) {
        assert!(
            off + src.len() <= self.len,
            "write_atomic out of range: {} + {} > {}",
            off,
            src.len(),
            self.len
        );
        assert!(off % 4 == 0, "write_atomic off {} not 4-byte aligned", off);
        let n = src.len();
        let words = n / 4;
        for w in 0..words {
            let b = w * 4;
            let v = u32::from_le_bytes([src[b], src[b + 1], src[b + 2], src[b + 3]]);
            self.as_atomic_u32(off + b).store(v, Ordering::Relaxed);
        }
        for b in (words * 4)..n {
            self.as_atomic_u8(off + b).store(src[b], Ordering::Relaxed);
        }
    }

    /// `off..off+len` を **relaxed-atomic** で読み `Vec` に copy する (#113)。 `write_atomic`
    /// と対で payload の data race を除去。 live mmap への参照ではなく copy を返すので
    /// aliasing UB も無い。 4B aligned bulk は `AtomicU32`、 端数は `AtomicU8`。
    ///
    /// # Panics
    /// - `off + len > self.len`、 または `off % 4 != 0`
    #[inline]
    pub fn read_atomic(&self, off: usize, len: usize) -> Vec<u8> {
        assert!(
            off + len <= self.len,
            "read_atomic out of range: {} + {} > {}",
            off,
            len,
            self.len
        );
        assert!(off % 4 == 0, "read_atomic off {} not 4-byte aligned", off);
        let mut out = Vec::with_capacity(len);
        let words = len / 4;
        for w in 0..words {
            let v = self.as_atomic_u32(off + w * 4).load(Ordering::Relaxed);
            out.extend_from_slice(&v.to_le_bytes());
        }
        for b in (words * 4)..len {
            out.push(self.as_atomic_u8(off + b).load(Ordering::Relaxed));
        }
        out
    }

    /// 排他 (`&mut self`) な可変 slice。 `&mut self` を握れる時点でこの Region への
    /// 他参照が無いことを型で保証するので aliasing UB が無い (clippy `mut_from_ref`
    /// も出ない)。 open 時の単一スレッド rebuild など「その瞬間 writer が排他」な
    /// 経路専用 (issue #83 で `slice_mut(&self)` を置き換えた sound 版)。
    #[inline(always)]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: `&mut self` = 排他借用。 ptr..ptr+len は ctor 契約で有効。
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// #1075: 印を page ごとに持たせる (`SegmentMap::track_dirty_pages`)。 grower が無ければ何もしない。
    pub fn track_dirty_pages(&self) {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = &self.grower {
            g.track_dirty_pages();
        }
    }

    /// #1075: region 内 [off_in_region, off_in_region+len) をその場で書き出す (page 境界に広げて msync、 返った時には disk にある)。
    /// grower が無ければ何もしない (`Memory` backing は書き出す先が無い)。
    pub fn flush(&self, off_in_region: usize, len: usize) -> std::io::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = &self.grower {
            return g.flush_aligned(self.file_offset + off_in_region, len);
        }
        let _ = (off_in_region, len);
        Ok(())
    }

    /// region 内 [off_in_region, off_in_region+len) に書き込んだ事を grower に
    /// 通知 (= dirty range 記録)。 grower が無い場合は no-op。
    ///
    /// request3 dirty range tracking: `flush_dirty` の msync 範囲を絞る hint。
    /// 呼び忘れても correctness には影響しない (= OS の遅延 flush に任せる)
    /// が、 hot write 経路 (HimoStore::set / Vocabulary::insert /
    /// EntitySet::allocate / ContentStore::set) からは呼ぶこと。
    #[inline]
    pub fn mark_dirty(&self, off_in_region: usize, len: usize) {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = &self.grower {
            g.mark_dirty(self.file_offset + off_in_region, len);
        }
        let _ = off_in_region;
        let _ = len;
    }

    /// request18: growable backing で `end_in_region` まで commit 済みか。
    /// 静的 backing (通常の mmap / memory) は常に全コミット済みなので true。
    ///
    /// v9 領域は variable cluster の末尾にあるため、 「commit を伸ばさずに
    /// 中身を読めるか」 を先に確かめたい経路 (`ver_column_from_region`) で使う。
    pub fn is_committed(&self, end_in_region: usize) -> bool {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = &self.grower {
            return g.committed() >= self.file_offset + end_in_region;
        }
        let _ = end_in_region;
        true
    }

    /// 別 process の書き手が伸ばした分を写像に取り込む (readonly の読み手用、 #417)。 静的 backing は no-op。
    pub fn refresh(&self) -> std::io::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = &self.grower {
            g.refresh()?;
        }
        Ok(())
    }

    /// Region 内の `end_in_region` byte までを書き込み可能にする (= ファイル
    /// 内 commit を `file_offset + end_in_region` まで進める)。 grower が
    /// 設定されていなければ no-op (静的 backing は既に全コミット済み)。
    ///
    /// 呼び出し側は `data_end.fetch_add` の **直前** で必要 end を渡す。
    /// `grow_amortized` の doubling で次回以降の小さい advance では
    /// 何もせず帰る。
    pub fn ensure_committed(&self, end_in_region: usize) -> std::io::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = &self.grower {
            g.grow_amortized(self.file_offset + end_in_region)?;
        }
        let _ = end_in_region;
        Ok(())
    }

    /// `ensure_committed` の先回りしない版 (#970): commit を `end_in_region` まで伸ばし (page 切り上げ)、 空きは `write_from_in_region`
    /// から先の分だけ見る。 commit 済みなら atomic の load だけ。
    pub fn ensure_committed_window(&self, end_in_region: usize, write_from_in_region: usize) -> std::io::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = &self.grower
            && !self.is_committed(end_in_region)
        {
            g.grow_window(self.file_offset + end_in_region, self.file_offset + write_from_in_region)?;
        }
        let _ = (end_in_region, write_from_in_region);
        Ok(())
    }

    /// 見かけだけ `end_in_region` まで commit する (空きは見ない、 #327)。 読むだけの範囲を用意する時に使い、
    /// 書く page は `ensure_committed_sparse` で数える。
    pub fn ensure_committed_apparent(&self, end_in_region: usize) -> std::io::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = &self.grower
            && !self.is_committed(end_in_region)
        {
            g.grow_apparent(self.file_offset + end_in_region)?;
        }
        let _ = end_in_region;
        Ok(())
    }

    /// `ensure_committed` の疎な書き込み版: `end_in_region` の手前 `touched` byte だけを書く時
    /// (hash の場所に散る索引の slot)。 空き容量は初めて触るページの分だけ見る (#316 / #317)。
    pub fn ensure_committed_sparse(&self, end_in_region: usize, touched: usize) -> std::io::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(g) = &self.grower {
            g.touch_sparse(self.file_offset + end_in_region - touched, touched)?;
        }
        let _ = (end_in_region, touched);
        Ok(())
    }

    /// mmap 上の 4 byte を `AtomicU32` として参照する。
    ///
    /// `MAP_SHARED` で map された region は複数プロセスで **同じ物理ページ**
    /// を共有するので、 ここに atomic u32 を置くと `fetch_add` 等の操作が
    /// プロセス跨ぎで整合する。 cross-process counter (ContentStore::data_end
    /// 等) 用。
    ///
    /// # Panics
    /// - `offset + 4 > len` なら panic
    /// - `offset % 4 != 0` なら panic (AtomicU32 は 4 byte aligned 要求)
    #[inline(always)]
    pub fn as_atomic_u32(&self, offset: usize) -> &AtomicU32 {
        assert!(
            offset + 4 <= self.len,
            "atomic_u32 out of range: {} + 4 > {}",
            offset,
            self.len
        );
        assert!(
            offset % 4 == 0,
            "atomic_u32 offset {} not 4-byte aligned",
            offset
        );
        unsafe { &*(self.ptr.add(offset) as *const AtomicU32) }
    }

    /// `as_atomic_u32` の 8 byte 版 (64 bit 列の cell)。
    ///
    /// # Panics
    /// - `offset + 8 > len` / `offset % 8 != 0`
    #[inline(always)]
    pub fn as_atomic_u64(&self, offset: usize) -> &std::sync::atomic::AtomicU64 {
        assert!(offset + 8 <= self.len, "atomic_u64 out of range: {} + 8 > {}", offset, self.len);
        assert!(offset.is_multiple_of(8), "atomic_u64 offset {} not 8-byte aligned", offset);
        assert!((self.ptr as usize + offset).is_multiple_of(8), "atomic_u64 address not 8-byte aligned");
        unsafe { &*(self.ptr.add(offset) as *const std::sync::atomic::AtomicU64) }
    }

    /// `offset` から `n` 個の 4 byte を `AtomicU32` の並びとして参照する (#1076: 列を書き手と並んでなめる。 cell ごとの
    /// [`as_atomic_u32`](Self::as_atomic_u32) は範囲の確かめを毎回払う)。
    ///
    /// # Panics
    /// - `offset + 4n > len` / address が 4 byte に揃っていない
    #[inline]
    pub fn atomic_u32_slice(&self, offset: usize, n: usize) -> &[AtomicU32] {
        assert!(offset + n * 4 <= self.len, "atomic_u32_slice out of range: {} + 4*{} > {}", offset, n, self.len);
        assert!((self.ptr as usize + offset).is_multiple_of(4), "atomic_u32_slice address not 4-byte aligned");
        // SAFETY: 範囲と揃えは上で確かめた。 region の byte は atomic でしか書かない cell (`as_atomic_u32` と同じ扱い)
        unsafe { std::slice::from_raw_parts(self.ptr.add(offset) as *const AtomicU32, n) }
    }

    /// [`atomic_u32_slice`](Self::atomic_u32_slice) の 8 byte 版 (64 bit 列の cell)。
    #[inline]
    pub fn atomic_u64_slice(&self, offset: usize, n: usize) -> &[std::sync::atomic::AtomicU64] {
        assert!(offset + n * 8 <= self.len, "atomic_u64_slice out of range: {} + 8*{} > {}", offset, n, self.len);
        assert!((self.ptr as usize + offset).is_multiple_of(8), "atomic_u64_slice address not 8-byte aligned");
        // SAFETY: 上と同じ
        unsafe { std::slice::from_raw_parts(self.ptr.add(offset) as *const std::sync::atomic::AtomicU64, n) }
    }

    /// `as_atomic_u32` の 2 byte 版 (#731 の場所ごとの世代 + 「死んでいる」 印)。
    ///
    /// # Panics
    /// - `offset + 2 > len` / address が 2 byte に揃っていない
    #[inline(always)]
    pub fn as_atomic_u16(&self, offset: usize) -> &std::sync::atomic::AtomicU16 {
        assert!(offset + 2 <= self.len, "atomic_u16 out of range: {} + 2 > {}", offset, self.len);
        assert!((self.ptr as usize + offset).is_multiple_of(2), "atomic_u16 address not 2-byte aligned");
        unsafe { &*(self.ptr.add(offset) as *const std::sync::atomic::AtomicU16) }
    }

    /// mmap 上の 1 byte を `AtomicU8` として参照する (`as_atomic_u32` の u8 版)。
    /// u8 なので alignment 制約なし。 vocabulary index slot の flag (0/1/2 の CAS
    /// lock) を `&self` から atomic に触るのに使う。
    ///
    /// # Panics
    /// - `offset >= len` なら panic
    #[inline(always)]
    pub fn as_atomic_u8(&self, offset: usize) -> &AtomicU8 {
        assert!(
            offset < self.len,
            "atomic_u8 out of range: {} >= {}",
            offset,
            self.len
        );
        unsafe { &*(self.ptr.add(offset) as *const AtomicU8) }
    }

    /// region の先頭が `align` byte に揃っているか (範囲を確かめない読み [`Self::as_atomic_u16_unchecked`] の前提を、 region を置く
    /// 時に確かめる)。
    #[inline]
    pub(crate) fn base_aligned(&self, align: usize) -> bool {
        (self.ptr as usize).is_multiple_of(align)
    }

    /// region の先頭の address (#1015: 同じ region の並んだ場所を loop で読む所が、 先頭を loop の外で 1 回だけ読むため)。 読み書きは
    /// 呼び手が範囲を確かめて atomic で行う。
    #[inline(always)]
    pub(crate) fn base_ptr(&self) -> *const u8 {
        self.ptr
    }

    /// [`Self::as_atomic_u8`] の、 範囲を確かめない版 (#1015: 照合の速い道で読む `gen.seg` の page の印)。
    ///
    /// # Safety
    /// `offset < self.len()`。
    #[inline(always)]
    pub(crate) unsafe fn as_atomic_u8_unchecked(&self, offset: usize) -> &AtomicU8 {
        debug_assert!(offset < self.len);
        unsafe { &*(self.ptr.add(offset) as *const AtomicU8) }
    }

    /// [`Self::as_atomic_u16`] の、 範囲と揃いを確かめない版 (#1015: 照合の速い道で読む `gen.seg` の場所の 2 B)。
    ///
    /// # Safety
    /// `offset + 2 <= self.len()` で、 `ptr + offset` が 2 byte に揃っていること。
    #[inline(always)]
    pub(crate) unsafe fn as_atomic_u16_unchecked(&self, offset: usize) -> &std::sync::atomic::AtomicU16 {
        debug_assert!(offset + 2 <= self.len && (self.ptr as usize + offset).is_multiple_of(2));
        unsafe { &*(self.ptr.add(offset) as *const std::sync::atomic::AtomicU16) }
    }
}
