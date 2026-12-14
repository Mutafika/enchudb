//! 32 bit の番号 → 値の疎な表 (3 段の配列: 上 10 bit / 中 14 bit / 葉 8 bit)。 葉と中の段は最初に書く時に作る (触っていない番号の
//! 塊は memory を取らない)。 値 0 は 「無い」。 読みは lock を取らない (atomic の load 3 回)。 作った塊は落とすまで返さない
//! (`clear` は 0 で埋めるだけ: 読み手が塊を指したままでよい)。
//!
//! 列の履歴 (sync する DB) が、 番号の飛び飛びな索引を hash なしで引くのに使う: 他の peer の行の棚の場所 → heads の詰めた場所
//! (`history::Heads`)、 写像の配列の鏡 (`eid_translator`)。

use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::sync::atomic::{AtomicPtr, AtomicU32, AtomicU64, Ordering};

const TOP_BITS: u32 = 10;
const MID_BITS: u32 = 14;
const LEAF_BITS: u32 = 32 - TOP_BITS - MID_BITS;
const TOP: usize = 1 << TOP_BITS;
const MID: usize = 1 << MID_BITS;
const LEAF: usize = 1 << LEAF_BITS;

/// 葉の 1 つの欄 (`AtomicU32` / `AtomicU64`)。 0 で埋めた memory がそのまま 「無い」 の並び。
pub(crate) trait Word: Send + Sync {
    type V: Copy + Eq + Default;
    fn load(&self) -> Self::V;
    fn store(&self, v: Self::V);
    fn cas(&self, cur: Self::V, new: Self::V) -> Result<Self::V, Self::V>;
}

impl Word for AtomicU32 {
    type V = u32;
    #[inline]
    fn load(&self) -> u32 {
        AtomicU32::load(self, Ordering::Acquire)
    }
    #[inline]
    fn store(&self, v: u32) {
        AtomicU32::store(self, v, Ordering::Release)
    }
    #[inline]
    fn cas(&self, cur: u32, new: u32) -> Result<u32, u32> {
        self.compare_exchange(cur, new, Ordering::AcqRel, Ordering::Acquire)
    }
}

impl Word for AtomicU64 {
    type V = u64;
    #[inline]
    fn load(&self) -> u64 {
        AtomicU64::load(self, Ordering::Acquire)
    }
    #[inline]
    fn store(&self, v: u64) {
        AtomicU64::store(self, v, Ordering::Release)
    }
    #[inline]
    fn cas(&self, cur: u64, new: u64) -> Result<u64, u64> {
        self.compare_exchange(cur, new, Ordering::AcqRel, Ordering::Acquire)
    }
}

pub(crate) struct Radix<W: Word> {
    top: Box<[AtomicPtr<AtomicPtr<W>>]>,
    /// 作った葉の数 (memory の測り)
    leaves: AtomicU64,
}

unsafe impl<W: Word> Send for Radix<W> {}
unsafe impl<W: Word> Sync for Radix<W> {}

fn zeroed<T>(n: usize) -> Option<*mut T> {
    let layout = Layout::array::<T>(n).ok()?;
    let p = unsafe { alloc_zeroed(layout) } as *mut T;
    (!p.is_null()).then_some(p)
}

fn free<T>(p: *mut T, n: usize) {
    if let Ok(layout) = Layout::array::<T>(n) {
        unsafe { dealloc(p as *mut u8, layout) };
    }
}

impl<W: Word> Default for Radix<W> {
    fn default() -> Self {
        Self::new()
    }
}

impl<W: Word> Radix<W> {
    pub(crate) fn new() -> Self {
        Radix { top: (0..TOP).map(|_| AtomicPtr::new(std::ptr::null_mut())).collect(), leaves: AtomicU64::new(0) }
    }

    #[inline]
    fn split(k: u32) -> (usize, usize, usize) {
        ((k >> (MID_BITS + LEAF_BITS)) as usize, ((k >> LEAF_BITS) as usize) & (MID - 1), (k as usize) & (LEAF - 1))
    }

    /// 番号 `k` の欄 (塊が無ければ None)。
    #[inline]
    fn cell(&self, k: u32) -> Option<&W> {
        let (t, m, l) = Self::split(k);
        let mid = self.top[t].load(Ordering::Acquire);
        if mid.is_null() {
            return None;
        }
        let leaf = unsafe { &*mid.add(m) }.load(Ordering::Acquire);
        if leaf.is_null() {
            return None;
        }
        Some(unsafe { &*leaf.add(l) })
    }

    /// 番号 `k` の値 (無ければ 0)。
    #[inline]
    pub(crate) fn get(&self, k: u32) -> W::V {
        self.cell(k).map_or_else(W::V::default, |c| c.load())
    }

    /// 番号 `k` の欄 (塊が無ければ作る。 memory が無ければ None)。
    pub(crate) fn cell_mut(&self, k: u32) -> Option<&W> {
        if let Some(c) = self.cell(k) {
            return Some(c);
        }
        let (t, m, l) = Self::split(k);
        let mut mid = self.top[t].load(Ordering::Acquire);
        if mid.is_null() {
            let fresh = zeroed::<AtomicPtr<W>>(MID)?;
            match self.top[t].compare_exchange(std::ptr::null_mut(), fresh, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => mid = fresh,
                Err(cur) => {
                    free(fresh, MID);
                    mid = cur;
                }
            }
        }
        let slot = unsafe { &*mid.add(m) };
        let mut leaf = slot.load(Ordering::Acquire);
        if leaf.is_null() {
            let fresh = zeroed::<W>(LEAF)?;
            match slot.compare_exchange(std::ptr::null_mut(), fresh, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    self.leaves.fetch_add(1, Ordering::Relaxed);
                    leaf = fresh;
                }
                Err(cur) => {
                    free(fresh, LEAF);
                    leaf = cur;
                }
            }
        }
        Some(unsafe { &*leaf.add(l) })
    }

    /// 番号 `k` を `v` にする (memory が無ければ false)。
    pub(crate) fn set(&self, k: u32, v: W::V) -> bool {
        if v == W::V::default() {
            if let Some(c) = self.cell(k) {
                c.store(v);
            }
            return true;
        }
        match self.cell_mut(k) {
            Some(c) => {
                c.store(v);
                true
            }
            None => false,
        }
    }

    /// 全部を 0 に (塊は返さない: lock を取らない読み手が指したままでよい)。
    pub(crate) fn clear(&self) {
        for t in self.top.iter() {
            let mid = t.load(Ordering::Acquire);
            if mid.is_null() {
                continue;
            }
            for m in 0..MID {
                let leaf = unsafe { &*mid.add(m) }.load(Ordering::Acquire);
                if leaf.is_null() {
                    continue;
                }
                for l in 0..LEAF {
                    unsafe { &*leaf.add(l) }.store(W::V::default());
                }
            }
        }
    }

    /// 取っている memory の byte 数 (上の段 + 作った中の段と葉)。
    pub(crate) fn bytes(&self) -> u64 {
        let mids = self.top.iter().filter(|t| !t.load(Ordering::Relaxed).is_null()).count() as u64;
        (TOP * 8) as u64 + mids * (MID * 8) as u64 + self.leaves.load(Ordering::Relaxed) * (LEAF * std::mem::size_of::<W>()) as u64
    }
}

impl<W: Word> Drop for Radix<W> {
    fn drop(&mut self) {
        for t in self.top.iter() {
            let mid = t.swap(std::ptr::null_mut(), Ordering::AcqRel);
            if mid.is_null() {
                continue;
            }
            for m in 0..MID {
                let leaf = unsafe { &*mid.add(m) }.load(Ordering::Acquire);
                if !leaf.is_null() {
                    free(leaf, LEAF);
                }
            }
            free(mid, MID);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_keys_take_only_their_leaves() {
        let r: Radix<AtomicU32> = Radix::new();
        assert_eq!(r.get(0), 0);
        assert_eq!(r.get(u32::MAX), 0);
        for k in [0u32, 1, 1023, 1024, (1 << 21) + 5, u32::MAX] {
            assert!(r.set(k, k.wrapping_add(7) | 1));
        }
        for k in [0u32, 1, 1023, 1024, (1 << 21) + 5, u32::MAX] {
            assert_eq!(r.get(k), k.wrapping_add(7) | 1);
        }
        assert_eq!(r.get(2), 0);
        // 葉 (256 個ずつ) は 5 つ (0 と 1 / 1023 / 1024 / 2^21 + 5 / 最後)
        assert_eq!(r.leaves.load(Ordering::Relaxed), 5);
        r.clear();
        assert_eq!(r.get(1023), 0);
        let w: Radix<AtomicU64> = Radix::new();
        assert!(w.set(77, u64::MAX));
        assert_eq!(w.get(77), u64::MAX);
        assert!(w.cell_mut(78).unwrap().cas(0, 5).is_ok());
        assert_eq!(w.cell_mut(78).unwrap().cas(0, 6), Err(5));
    }
}
