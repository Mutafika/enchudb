//! A small model for HistoryPoint::capture. A writer can take its time before a second
//! writer and still be the last to append. A successful point must never omit an earlier
//! clock value. The integration test history_points runs the production implementation.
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
