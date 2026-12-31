//! A small model for HistoryPoint::capture. A writer can take its time before a second
//! writer and still be the last to append. A successful point must never omit an earlier
//! clock value. The integration test history_points runs the production implementation.
//!
//! The gap models (#1131) cover a writer whose cell changed but whose history entry could
//! not be stored: the column's mark is raised before the writer leaves, the capture reads
//! it after seeing no writer, and settling a gap never clears a mark raised meanwhile.
#![cfg(loom)]

use loom::sync::Arc;
use loom::sync::atomic::{AtomicU32, Ordering::*};
use loom::thread;

const PAUSE: u32 = 1 << 31;

#[derive(Default)]
struct Column {
    clock: AtomicU32,
    writers: AtomicU32,
    len: AtomicU32,
    slots: [AtomicU32; 2],
}

impl Column {
    fn append(&self) -> bool {
        if self.writers.fetch_add(1, AcqRel) & PAUSE != 0 {
            self.writers.fetch_sub(1, AcqRel);
            // The caller retries only after the marker is gone.
            return false;
        }
        let time = self.clock.fetch_add(1, AcqRel) + 1;
        let index = self.len.fetch_add(1, SeqCst);
        self.slots[index as usize].store(time, Release);
        self.writers.fetch_sub(1, AcqRel);
        true
    }

    fn collect(&self, paused: bool, check_writers: bool) -> Option<(u32, u32)> {
        if paused {
            self.writers.fetch_or(PAUSE, AcqRel);
        }
        let mask = if paused { PAUSE } else { 0 };
        let answer = (|| {
            if paused && self.writers.load(Acquire) != mask {
                return None;
            }
            let end = self.len.load(SeqCst);
            let mut top = 0;
            for slot in &self.slots[..end as usize] {
                let t = slot.load(Acquire);
                if t == 0 {
                    return None;
                }
                top = top.max(t);
            }
            if !paused
                && ((check_writers && self.writers.load(Acquire) != 0)
                    || self.len.load(SeqCst) != end)
            {
                return None;
            }
            Some((end, top))
        })();
        if paused {
            self.writers.fetch_and(!PAUSE, Release);
        }
        answer
    }
}

fn clock_model(paused: bool, check_writers: bool) {
    loom::model(move || {
        let col = Arc::new(Column::default());
        let worker = {
            let c = col.clone();
            thread::spawn(move || c.append())
        };
        assert!(col.append());
        let point = col.collect(paused, check_writers);
        if !worker.join().unwrap() {
            assert!(col.append());
        }
        assert_eq!(col.writers.load(Acquire), 0);
        if let Some((end, top)) = point {
            for slot in &col.slots[end as usize..] {
                assert!(slot.load(Acquire) > top, "omitted an earlier time");
            }
        }
    });
}

#[test]
fn an_earlier_clock_cannot_arrive_after_a_successful_point() {
    clock_model(false, true);
    clock_model(true, true);
}

#[test]
#[should_panic(expected = "omitted an earlier time")]
fn lengths_alone_miss_a_reserved_time() {
    clock_model(false, false);
}

#[test]
fn collecting_both_lengths_twice_cannot_split_them_backwards() {
    loom::model(|| {
        let lengths = Arc::new([AtomicU32::new(0), AtomicU32::new(0)]);
        let worker = {
            let l = lengths.clone();
            thread::spawn(move || {
                l[0].fetch_add(1, SeqCst);
                l[1].fetch_add(1, SeqCst);
            })
        };
        let read = || (lengths[0].load(SeqCst), lengths[1].load(SeqCst));
        let first = read();
        if first == read() {
            assert!(first.0 >= first.1);
        }
        worker.join().unwrap();
    });
}

/// `mark_first`: the writer raises the mark before it leaves. `read_last`: the capture
/// reads the mark after it has seen that no writer is inside.
fn gap_model(paused: bool, mark_first: bool, read_last: bool) {
    loom::model(move || {
        let col = Arc::new(Column::default());
        let shared = Arc::new([AtomicU32::new(0), AtomicU32::new(0)]);
        let writer = {
            let (c, s) = (col.clone(), shared.clone());
            thread::spawn(move || {
                let [cell, gap] = &*s;
                if c.writers.fetch_add(1, AcqRel) & PAUSE != 0 {
                    c.writers.fetch_sub(1, AcqRel);
                    return;
                }
                // The history entry could not be stored, the cell changes anyway.
                cell.store(1, Release);
                if mark_first {
                    gap.store(1, Release);
                    c.writers.fetch_sub(1, AcqRel);
                } else {
                    c.writers.fetch_sub(1, AcqRel);
                    gap.store(1, Release);
                }
            })
        };
        let [cell, gap] = &*shared;
        let changed = cell.load(Acquire) == 1;
        let early = gap.load(Acquire);
        let point = col.collect(paused, true);
        let mark = if read_last { gap.load(Acquire) } else { early };
        if changed && point.is_some() {
            assert_eq!(mark, 1, "a point misses a finished change");
        }
        writer.join().unwrap();
    });
}

#[test]
fn a_point_after_a_missing_change_is_refused() {
    gap_model(false, true, true);
    gap_model(true, true, true);
}

#[test]
#[should_panic(expected = "a point misses a finished change")]
fn a_mark_raised_after_leaving_is_missed() {
    gap_model(false, false, true);
}

#[test]
#[should_panic(expected = "a point misses a finished change")]
fn a_mark_read_before_the_writers_is_missed() {
    gap_model(false, true, false);
}

/// Settling takes the rows, aligns each under its row lock, and clears the mark only if no
/// row was added meanwhile. `recheck` = false clears it unconditionally.
fn settle_model(recheck: bool) {
    use loom::sync::Mutex;
    loom::model(move || {
        // (cell, history) under the row lock, (missing rows, mark) under the gap lock.
        let state = Arc::new((Mutex::new((1u32, 0u32)), Mutex::new((1u32, true))));
        let writer = {
            let s = state.clone();
            thread::spawn(move || {
                let mut row = s.0.lock().unwrap();
                row.0 = 2;
                let mut gap = s.1.lock().unwrap();
                *gap = (gap.0 + 1, true);
            })
        };
        let rows = std::mem::take(&mut state.1.lock().unwrap().0);
        if rows != 0 {
            let mut row = state.0.lock().unwrap();
            row.1 = row.0;
        }
        {
            let mut gap = state.1.lock().unwrap();
            if !recheck || gap.0 == 0 {
                gap.1 = false;
            }
        }
        writer.join().unwrap();
        let row = state.0.lock().unwrap();
        assert!(state.1.lock().unwrap().1 || row.0 == row.1, "a gap was forgotten");
    });
}

#[test]
fn settling_keeps_a_mark_raised_meanwhile() {
    settle_model(true);
}

#[test]
#[should_panic(expected = "a gap was forgotten")]
fn clearing_without_a_recheck_forgets_a_gap() {
    settle_model(false);
}
