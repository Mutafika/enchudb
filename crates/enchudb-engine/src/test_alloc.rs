//! crate の中の test の確保を数える allocator (#1080)。 数えるのは [`Counting::start`] を呼んだ thread の確保だけ (並べて回る他の
//! test の確保は数えない)。 数えない thread は System にそのまま渡す。

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

/// 数えている thread の、 今の生きている量 / その最大 / 1 回の確保の最大。
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Counts {
    pub(crate) live: isize,
    pub(crate) peak: isize,
    pub(crate) largest: usize,
}

thread_local! {
    static ON: Cell<bool> = const { Cell::new(false) };
    static COUNTS: Cell<Counts> = const { Cell::new(Counts { live: 0, peak: 0, largest: 0 }) };
}

pub(crate) struct Counting;

impl Counting {
    /// この thread の確保を 0 から数え始める。
    pub(crate) fn start() {
        COUNTS.with(|c| c.set(Counts::default()));
        ON.with(|o| o.set(true));
    }

    /// 数えるのをやめて、 数えた量を返す。
    pub(crate) fn stop() -> Counts {
        ON.with(|o| o.set(false));
        COUNTS.with(Cell::get)
    }

    fn note(grow: isize, size: usize) {
        if !ON.try_with(Cell::get).unwrap_or(false) {
            return;
        }
        let _ = COUNTS.try_with(|c| {
            let mut v = c.get();
            v.live += grow;
            v.peak = v.peak.max(v.live);
            v.largest = v.largest.max(size);
            c.set(v);
        });
    }
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            Self::note(l.size() as isize, l.size());
        }
        p
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(l) };
        if !p.is_null() {
            Self::note(l.size() as isize, l.size());
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        Self::note(-(l.size() as isize), 0);
        unsafe { System.dealloc(p, l) };
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        let np = unsafe { System.realloc(p, l, new) };
        if !np.is_null() {
            Self::note(new as isize - l.size() as isize, new);
        }
        np
    }
}

#[global_allocator]
static A: Counting = Counting;
