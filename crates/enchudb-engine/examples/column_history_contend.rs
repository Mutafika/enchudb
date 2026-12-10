//! 書き手どうしの取り合いの切り分け: 履歴の列 (`HistCol`) だけで、 N 本の thread が `begin_write` → `note_raw` → `end_write` を回す
//! (WAL も cell も無し = engine の書き込みの他の部分の取り合いを外す)。 裏の係 (繋ぐ) は動かす / 止めるを選ぶ。 1 回の ns (thread ごと) と、
//! 1 本の時の何倍か。
//!
//! `column_history_contend <dir> [secs]`
use enchudb_engine::history::HistCol;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn run(c: &Arc<HistCol>, n: usize, secs: f64) -> f64 {
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hs: Vec<_> = (0..n)
        .map(|k| {
            let (c, stop) = (c.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ (k as u64 + 1);
                let mut t = 1_000_000u64 + k as u64;
                let mut ops = 0u64;
                let a = Instant::now();
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    for _ in 0..256 {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        let slot = (x % 1_000_000) as u32;
                        t += 16;
                        c.begin_write();
                        c.note_raw(slot, slot, Some(x % 1000), t, 0).unwrap();
                        c.end_write();
                    }
                    ops += 256;
                }
                a.elapsed().as_nanos() as f64 / ops as f64
            })
        })
        .collect();
    std::thread::sleep(Duration::from_secs_f64(secs));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut v: Vec<f64> = hs.into_iter().map(|h| h.join().unwrap()).collect();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn main() {
    let dir = std::path::PathBuf::from(std::env::args().nth(1).unwrap_or_else(|| "/tmp/column_history_contend".into()));
    let secs: f64 = std::env::args().nth(2).and_then(|s| s.parse().ok()).unwrap_or(2.0);
    for linker in [false, true] {
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let c = Arc::new(HistCol::create(&dir, 1, 1, 1 << 20).unwrap());
        // 係は engine の `Histories` が動かす: ここでは係の代わりに 1 本で `catch_up` を回す
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let lk = linker.then(|| {
            let (c, stop) = (c.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    if c.catch_up() == 0 {
                        std::thread::sleep(Duration::from_micros(200));
                    }
                }
            })
        });
        let mut line = format!("linker={linker}:");
        let one = run(&c, 1, secs);
        line += &format!(" 1={one:.0} ns");
        for n in [2usize, 4, 8] {
            let x = run(&c, n, secs);
            line += &format!(" {n}={x:.0} ns ({:.2}x)", x / one);
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        if let Some(h) = lk {
            h.join().unwrap();
        }
        println!("{line}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
