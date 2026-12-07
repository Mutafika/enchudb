//! loom model — #1077 の、 辞書の回収の数え札 (`vocabulary::PagedCounters`) の page を初めて書く時に置く約束を全
//! interleaving で検証する。
//!
//! 数え札 (#708 の書き出しを待つ印、 #385 の heap の参照数) は 4096 個ずつの page に分け、 page は初めて書く時に作る。
//! 置くのは CAS (null → 自分の page)。 負けた側は自分の page を捨て、 勝った側の page を使う。 無い page の読みは 0。
//!
//! 守る性質: **2 本が同時に同じ page を初めて書いても、 どちらの書きも同じ page に残る** (同じ場所の数え札が 2 つに
//! ならない)。 page を store で置く形 (壊した形) は、 後から置いた側が先の page を上書きし、 先の側の書きが消える
//! (`storing_the_page_loses_the_other_writer` で loom が見つける)。
//!
//! ## 実行
//! ```sh
//! RUSTFLAGS="--cfg loom" cargo test -p enchudb-engine --test loom_vocab_counter_page --release
//! ```
//! 通常の `cargo test` では `#![cfg(loom)]` で空 build。

#![cfg(loom)]

use loom::sync::Arc;
use loom::sync::atomic::{AtomicPtr, AtomicU32, Ordering};
use loom::thread;

/// page 1 つ (模型では 2 場所)
const PAGE: usize = 2;

/// 表 1 段 (page 1 つ分)
struct Counters {
    page: AtomicPtr<AtomicU32>,
}

impl Counters {
    fn new() -> Self {
        Counters { page: AtomicPtr::new(std::ptr::null_mut()) }
    }

    fn fresh() -> *mut AtomicU32 {
        let b: Box<[AtomicU32]> = (0..PAGE).map(|_| AtomicU32::new(0)).collect();
        Box::into_raw(b) as *mut AtomicU32
    }

    fn free(p: *mut AtomicU32) {
        drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(p, PAGE)) });
    }

    /// 場所 `i` の数え札 (書くため)。 page が無ければ作る。 `cas` = false は壊した形 (store で置く)
    fn get_or_create(&self, i: usize, cas: bool) -> &AtomicU32 {
        let cur = self.page.load(Ordering::Acquire);
        let p = if !cur.is_null() {
            cur
        } else if cas {
            let mine = Self::fresh();
            match self.page.compare_exchange(std::ptr::null_mut(), mine, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => mine,
                Err(won) => {
                    Self::free(mine);
                    won
                }
            }
        } else {
            // 壊した形: 先に置かれた page を上書きする (上書きされた page は model の終わりまで残す = 書きが見えなくなる)
            let mine = Self::fresh();
            self.page.store(mine, Ordering::Release);
            mine
        };
        unsafe { &*p.add(i) }
    }

    /// 無い page は 0 と読む
    fn load(&self, i: usize) -> u32 {
        let p = self.page.load(Ordering::Acquire);
        if p.is_null() { 0 } else { unsafe { &*p.add(i) }.load(Ordering::Acquire) }
    }
}

fn model(cas: bool) {
    loom::model(move || {
        let c = Arc::new(Counters::new());
        let hs: Vec<_> = (0..2)
            .map(|t| {
                let c = c.clone();
                thread::spawn(move || {
                    // 同じ場所 0 に 1 を足し、 自分の場所 t に印を立てる (retire の swap と同じ書き)
                    c.get_or_create(0, cas).fetch_add(1, Ordering::AcqRel);
                    c.get_or_create(1, cas).fetch_add(1 << t, Ordering::AcqRel);
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
        assert_eq!(c.load(0), 2, "同じ場所への書きが消えた");
        assert_eq!(c.load(1), 3, "どちらかの印が消えた");
        let p = c.page.load(Ordering::Acquire);
        if cas {
            Counters::free(p);
        }
        // 壊した形の page は漏らす (どれが上書きされたかを模型の外に持ち出さない)
    });
}

#[test]
fn concurrent_first_writes_land_on_one_page() {
    model(true);
}

#[test]
#[should_panic]
fn storing_the_page_loses_the_other_writer() {
    model(false);
}
