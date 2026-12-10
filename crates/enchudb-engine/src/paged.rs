//! 予約 (場所の数) に比例する u32 の並びを、 page に分けて **初めて書く時に** 作る (#1077 / #1078 で `vocabulary.rs` に置いた形を、
//! #1080 (位置の印の `SlotTable`) と #1075 (`prev.seg` の書き出しを待つ page の印) でも使うので engine の内の module に出した)。
//!
//! 読みは page が無ければ 0 (= 何も書いていない)。 page を置くのは CAS 1 回 (負けた側は自分の page を捨てる)。 開く時 / 作る時に
//! 取るのは page の表 (`ceil(n / 4096)` 個の pointer) だけ。

use std::sync::atomic::{AtomicU32, Ordering};

/// 0 で埋まった `n` 個の参照数 (calloc の 0 ページのまま確保する — 触った分だけ RAM を食う)。
pub(crate) fn zeroed_counters(n: usize) -> Box<[AtomicU32]> {
    let v = std::mem::ManuallyDrop::new(vec![0u32; n]);
    // SAFETY: AtomicU32 は u32 と大きさ・整列が同じで、 0 は正しい値。 `vec![0; n]` は len == capacity
    unsafe { Vec::from_raw_parts(v.as_ptr() as *mut AtomicU32, v.len(), v.capacity()) }.into_boxed_slice()
}

/// #1077: [`PagedCounters`] の 1 page の数え札の数 (16 KiB)。
pub(crate) const COUNTER_PAGE: usize = 4096;

/// #1077: 場所ごとの u32 の数え札を、 [`COUNTER_PAGE`] 個ずつの page に分けて **初めて書く時に** 作る。
///
/// 前 (#708 の stamps、 #385 の heap の参照数) は予約の場所の数 (`offsets_cap`) だけの `vec![0u32; n]` を作る時・開く時に
/// 1 回で取った。 0 埋めなので実メモリは触った page だけだが、 Linux の既定 (overcommit 0) はメモリ + swap を明らかに超える
/// 1 回の確保を断るので、 予約の大きい DB (`max_entities` 2 億 = 4 GB) をメモリの少ない machine で開けなかった。 今は
/// 開く時に取るのは page の表 (`ceil(n / 4096)` 個の pointer) だけで、 page は使った場所の分だけ増える。 表は `MAX_SLOTS`
/// (2^30) でも 2 MiB で頭打ち (`max_entities` 2 億の既定では辞書の予約 = 場所 約 10 億で 2 MB)。
///
/// page を置くのは CAS (null → 新しい page)。 負けた側は自分の page を捨て、 勝った側の page を使う (同じ場所の数え札が
/// 2 つにならない)。 無い page の読みは 0。 page は Drop で返す。
pub(crate) struct PagedCounters {
    pages: Box<[std::sync::atomic::AtomicPtr<AtomicU32>]>,
    pub(crate) len: usize,
}

impl PagedCounters {
    pub(crate) fn new(n: usize) -> Self {
        let pages = (0..n.div_ceil(COUNTER_PAGE)).map(|_| std::sync::atomic::AtomicPtr::new(std::ptr::null_mut())).collect();
        PagedCounters { pages, len: n }
    }

    #[inline]
    pub(crate) fn page(&self, i: usize) -> Option<&[AtomicU32]> {
        let p = self.pages.get(i / COUNTER_PAGE)?.load(Ordering::Acquire);
        // SAFETY: null でない pointer は `page_or_create` が置いた COUNTER_PAGE 個の page。 Drop まで返さない
        (!p.is_null()).then(|| unsafe { std::slice::from_raw_parts(p as *const AtomicU32, COUNTER_PAGE) })
    }

    /// 場所 `i` の数え札。 範囲外か、 page をまだ作っていない (= 値は 0) なら None。
    #[inline]
    pub(crate) fn peek(&self, i: usize) -> Option<&AtomicU32> {
        if i >= self.len {
            return None;
        }
        self.page(i).map(|p| &p[i % COUNTER_PAGE])
    }

    /// 場所 `i` の値 (page が無ければ 0)。
    #[inline]
    pub(crate) fn load(&self, i: usize, order: Ordering) -> u32 {
        self.peek(i).map_or(0, |c| c.load(order))
    }

    /// 場所 `i` の数え札 (書くため)。 page が無ければ作る。 範囲外は None。
    #[inline]
    pub(crate) fn get_or_create(&self, i: usize) -> Option<&AtomicU32> {
        if i >= self.len {
            return None;
        }
        if let Some(p) = self.page(i) {
            return Some(&p[i % COUNTER_PAGE]);
        }
        let slot = &self.pages[i / COUNTER_PAGE];
        let fresh = Box::into_raw(zeroed_counters(COUNTER_PAGE)) as *mut AtomicU32;
        let p = match slot.compare_exchange(std::ptr::null_mut(), fresh, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => fresh,
            Err(won) => {
                // 先に置かれた: 自分の page は捨てる
                // SAFETY: `fresh` は直前に Box から取った COUNTER_PAGE 個の slice で、 誰にも渡していない
                drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(fresh, COUNTER_PAGE)) });
                won
            }
        };
        // SAFETY: `page` と同じ
        Some(unsafe { &*p.add(i % COUNTER_PAGE) })
    }

    /// 作った page の数 (test 用)。
    #[cfg(test)]
    pub(crate) fn pages_made(&self) -> usize {
        self.pages.iter().filter(|p| !p.load(Ordering::Acquire).is_null()).count()
    }
}

impl Drop for PagedCounters {
    fn drop(&mut self) {
        for slot in self.pages.iter_mut() {
            let p = *slot.get_mut();
            if !p.is_null() {
                // SAFETY: `get_or_create` が Box から置いた COUNTER_PAGE 個の slice。 &mut self なので他に読む者は居ない
                drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(p, COUNTER_PAGE)) });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #1077: 数え札の page は書く時に作り、 無い page の値は 0。 範囲外は None。
    #[test]
    fn paged_counters_make_a_page_only_when_written() {
        let c = PagedCounters::new(3 * COUNTER_PAGE + 5);
        assert_eq!(c.pages.len(), 4);
        assert_eq!(c.pages_made(), 0, "作った時は page の表だけ");
        assert!(c.peek(5000).is_none());
        assert_eq!(c.load(5000, Ordering::Acquire), 0, "無い page は 0 と読む");
        assert_eq!(c.pages_made(), 0, "読みでは page を作らない");
        c.get_or_create(5000).unwrap().store(7, Ordering::Release);
        assert_eq!(c.pages_made(), 1, "書いた場所の page だけ作る");
        assert_eq!(c.load(5000, Ordering::Acquire), 7);
        assert_eq!(c.peek(5001).map(|x| x.load(Ordering::Acquire)), Some(0), "同じ page の他の場所は 0");
        assert_eq!(c.load(5000 - COUNTER_PAGE, Ordering::Acquire), 0);
        assert!(std::ptr::eq(c.get_or_create(5000).unwrap(), c.peek(5000).unwrap()), "2 回目は同じ page");
        assert!(c.get_or_create(3 * COUNTER_PAGE + 4).is_some(), "最後の場所");
        assert!(c.get_or_create(3 * COUNTER_PAGE + 5).is_none(), "範囲外");
        assert!(c.peek(usize::MAX).is_none());
        assert_eq!(c.pages_made(), 2);
    }

    /// #1077: 同じ page を何本もの thread が同時に初めて書いても、 page は 1 つに決まり、 どの書きも失われない
    /// (page を CAS でなく store で置くと、 負けた側の page に書いた分が消える)。
    #[test]
    fn paged_counters_concurrent_first_writes_land_on_one_page() {
        const THREADS: usize = 8;
        const ADDS: u32 = 200;
        for round in 0..200 {
            let c = PagedCounters::new(COUNTER_PAGE * 2);
            let go = std::sync::Barrier::new(THREADS);
            std::thread::scope(|s| {
                for t in 0..THREADS {
                    let (c, go) = (&c, &go);
                    s.spawn(move || {
                        go.wait();
                        for k in 0..ADDS {
                            // 皆が同じ場所 + 各自の場所に足す (どちらも page 1)
                            c.get_or_create(COUNTER_PAGE + 1).unwrap().fetch_add(1, Ordering::AcqRel);
                            c.get_or_create(COUNTER_PAGE + 10 + t).unwrap().fetch_add(1, Ordering::AcqRel);
                            if k == 0 {
                                std::thread::yield_now();
                            }
                        }
                    });
                }
            });
            assert_eq!(c.pages_made(), 1, "round {round}");
            assert_eq!(c.load(COUNTER_PAGE + 1, Ordering::Acquire), THREADS as u32 * ADDS, "round {round}: 書きが失われた");
            for t in 0..THREADS {
                assert_eq!(c.load(COUNTER_PAGE + 10 + t, Ordering::Acquire), ADDS, "round {round} thread {t}");
            }
        }
    }
}
