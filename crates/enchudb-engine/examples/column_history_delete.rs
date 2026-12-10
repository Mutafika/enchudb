//! 列の履歴の古い履歴を捨てる (`delete_history_before`、 区間ごと) の測り: 捨てた後の disk、 捨てる間の書き手の止まり、 捨てる時に
//! disk へ書いた量、 始まりより前の答え (TooOld)、 時点 t の 1 行 / 値の行集合が捨てる前と同じか。
//!
//! `column_history_delete <dir> [rows] [changes] [--walless] [--fast-writer] [--shift N]`。 既定は行 100 万、 1 行あたり 10 回の変更 (entry 約
//! 1100 万)、 区間 2^20 件。 捨てる間の書き手は既定で 1 回ごとに 50 µs 休む (`--fast-writer` で休まない = 全速)。
//!
//! 1. 行ごとに `changes` 回書き (回ごとに時計を控える)、 静めてから disk (entry の file の割り当てた block) と時点 t の 1 行の読みを測る
//! 2. 書き手 1 本 + 読み手 1 本を動かしたまま、 半分 (回 changes/2 の時点) より前を捨てる。 書き手の 1 回の時間の最大・1 ms を越えた
//!    回数・書けた数 (前 1 秒 / 詰め直しの間 / 後 1 秒)、 読み手の 1 回の最大
//! 3. 捨てた後の disk、 始まりより前は TooOld か、 始まりの時点の答えが捨てる前と同じか、 時点 t の 1 行の読み
//! 4. 続けて 1/10 ずつ 3 回捨てる (アプリが定期に捨てる時の 1 回の値段)
use enchudb_engine::history::HistError;
use enchudb_engine::{Engine, ValueType};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const CAP: usize = 256 * 1024 * 1024;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// `dir/hist` の file の割り当てた block の合計 (byte) と file の名前。
fn du(dir: &std::path::Path) -> (u64, Vec<String>) {
    use std::os::unix::fs::MetadataExt;
    let mut n = 0;
    let mut names = Vec::new();
    for d in std::fs::read_dir(dir.join("hist")).unwrap() {
        let d = d.unwrap();
        n += d.metadata().unwrap().blocks() * 512;
        names.push(d.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    (n, names)
}

fn mb(b: u64) -> String {
    format!("{:.1} MB", b as f64 / 1e6)
}

/// 時点 `t` の 1 行の読み (random な行、 n 回) の中央の ns。
fn read_ns(eng: &Engine, rows: &[u64], t: u64, n: usize) -> f64 {
    let mut r = Rng(0xABCD);
    let mut v: Vec<f64> = Vec::with_capacity(n / 64);
    for _ in 0..n / 64 {
        let a = Instant::now();
        for _ in 0..64 {
            let e = rows[(r.next() % rows.len() as u64) as usize];
            std::hint::black_box(eng.value_at(e, "t.h", t).unwrap());
        }
        v.push(a.elapsed().as_nanos() as f64 / 64.0);
    }
    v.sort_by(|a, b| a.total_cmp(b));
    v[v.len() / 2]
}

/// process が disk に書いた byte (Linux の /proc。 無い OS では 0)。
fn io_written() -> u64 {
    std::fs::read_to_string("/proc/self/io")
        .ok()
        .and_then(|s| s.lines().find(|l| l.starts_with("write_bytes:")).and_then(|l| l.split_whitespace().nth(1)?.parse().ok()))
        .unwrap_or(0)
}

/// 段ごとの書き手の数: (書けた数, 1 回の最大 ns, 1 ms を越えた回数)。
#[derive(Default)]
struct Phase {
    ops: AtomicU64,
    max_ns: AtomicU64,
    over_1ms: AtomicU64,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let walless = args.iter().any(|a| a == "--walless");
    let fast = args.iter().any(|a| a == "--fast-writer");
    let shift: u32 = args.iter().position(|a| a == "--shift").and_then(|i| args.get(i + 1)?.parse().ok()).unwrap_or(20);
    let pos: Vec<&String> = args
        .iter()
        .enumerate()
        .filter(|(i, a)| !a.starts_with("--") && (*i == 0 || args[i - 1] != "--shift"))
        .map(|(_, a)| a)
        .collect();
    let dir = std::path::PathBuf::from(pos.first().map(|s| s.as_str()).unwrap_or("/tmp/column_history_delete"));
    let rows_n: u32 = pos.get(1).and_then(|s| s.parse().ok()).unwrap_or(1_000_000);
    let changes: usize = pos.get(2).and_then(|s| s.parse().ok()).unwrap_or(10);
    let _ = std::fs::remove_dir_all(&dir);
    let mut eng = Engine::create_with_capacity(dir.to_str().unwrap(), rows_n + 1024).unwrap();
    eng.define_table("t", rows_n + 16).unwrap();
    eng.define_himo_in("t", "h", ValueType::Number, 1000).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng: Arc<Engine> = if walless { Arc::new(eng) } else { Engine::concurrentize_with_oplog(eng, CAP).unwrap() };
    let rows: Vec<u64> = (0..rows_n).map(|_| eng.entity_in("t").unwrap()).collect();
    let hid = eng.himo_id("t.h").unwrap() as u16;
    for (i, &e) in rows.iter().enumerate() {
        eng.tie_to_by_id(e, hid, (i % 1000) as u32);
    }
    eng.declare_history_with_sections("t.h", shift).unwrap();
    println!("# column_history_delete rows={rows_n} changes={changes} wal={} fast_writer={fast} section=2^{shift}", !walless);
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut marks = Vec::new();
    let a = Instant::now();
    for _ in 0..changes {
        for _ in 0..rows_n {
            let e = rows[(rng.next() % rows_n as u64) as usize];
            eng.tie_to_by_id(e, hid, (rng.next() % 1000) as u32);
        }
        marks.push(eng.history_clock("t.h").unwrap());
    }
    std::thread::sleep(Duration::from_millis(200));
    println!("write {} changes: {:.1} s", rows_n as usize * changes, a.elapsed().as_secs_f64());
    let (n0, _, seg0, _) = eng.history_stats("t.h").unwrap();
    let (du0, names0) = du(&dir);
    let t_late = marks[changes * 3 / 4];
    let r0 = read_ns(&eng, &rows, t_late, 200_000);
    #[cfg(feature = "column-history-bench")]
    {
        let _ = enchudb_engine::history::probe::take();
        let _ = read_ns(&eng, &rows, t_late, 64_000);
        let (hops, floor, _, _) = enchudb_engine::history::probe::take();
        println!("before: hops per read {:.1} (floor {:.1}), dependent random read {:.0} ns", hops as f64 / 64_000.0, floor as f64 / 64_000.0, eng.history_probe_dependent_reads("t.h", 200_000).unwrap());
    }
    println!("before: entries {n0}, entry file {} (len), hist/ {} allocated {names0:?}", mb(seg0), mb(du0));
    println!("before: value_at (t = round {}) {r0:.0} ns", changes * 3 / 4);

    // 捨てる前の、 始まり (半分) の時点の答え (10 万行)
    let h_mark = marks[changes / 2 - 1];
    let sample: Vec<u64> = (0..100_000).map(|i| rows[(i * 7919) % rows.len()]).collect();
    let want: Vec<Option<u64>> = sample.iter().map(|&e| eng.value_at(e, "t.h", h_mark).unwrap().value).collect();
    let want_late: Vec<Option<u64>> = sample.iter().map(|&e| eng.value_at(e, "t.h", t_late).unwrap().value).collect();
    let mut decks_before: Vec<Vec<u64>> = [7u64, 500, 999]
        .iter()
        .map(|&v| {
            let mut d = eng.pull_at("t.h", v, h_mark).unwrap();
            d.sort_unstable();
            d
        })
        .collect();
    decks_before.extend([7u64, 500].iter().map(|&v| {
        let mut d = eng.pull_at("t.h", v, t_late).unwrap();
        d.sort_unstable();
        d
    }));

    // 書き手 1 本 + 読み手 1 本を動かしたまま捨てる
    let phases: Arc<[Phase; 3]> = Arc::new(Default::default());
    let phase = Arc::new(AtomicU8::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let read_max = Arc::new([AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)]);
    let w = {
        let (eng, rows, phases, phase, stop) = (eng.clone(), rows.clone(), phases.clone(), phase.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut r = Rng(77);
            while !stop.load(Ordering::Relaxed) {
                let e = rows[(r.next() % rows.len() as u64) as usize];
                let a = Instant::now();
                eng.tie_to_by_id(e, hid, (r.next() % 1000) as u32);
                let ns = a.elapsed().as_nanos() as u64;
                let p = &phases[phase.load(Ordering::Relaxed) as usize];
                p.ops.fetch_add(1, Ordering::Relaxed);
                p.max_ns.fetch_max(ns, Ordering::Relaxed);
                if ns > 1_000_000 {
                    p.over_1ms.fetch_add(1, Ordering::Relaxed);
                }
                if !fast {
                    std::thread::sleep(Duration::from_micros(50));
                }
            }
        })
    };
    let rd = {
        let (eng, rows, phase, stop, read_max) = (eng.clone(), rows.clone(), phase.clone(), stop.clone(), read_max.clone());
        std::thread::spawn(move || {
            let mut r = Rng(99);
            while !stop.load(Ordering::Relaxed) {
                let e = rows[(r.next() % rows.len() as u64) as usize];
                let a = Instant::now();
                let _ = std::hint::black_box(eng.value_at(e, "t.h", t_late));
                read_max[phase.load(Ordering::Relaxed) as usize].fetch_max(a.elapsed().as_nanos() as u64, Ordering::Relaxed);
            }
        })
    };
    std::thread::sleep(Duration::from_secs(1));
    phase.store(1, Ordering::Relaxed);
    let a = Instant::now();
    let io0 = io_written();
    let rep = eng.delete_history_before("t.h", h_mark).unwrap().expect("dropped");
    let io1 = io_written();
    let trim_s = a.elapsed().as_secs_f64();
    phase.store(2, Ordering::Relaxed);
    std::thread::sleep(Duration::from_secs(1));
    stop.store(true, Ordering::Relaxed);
    w.join().unwrap();
    rd.join().unwrap();
    println!(
        "drop before round {}: {trim_s:.3} s (scan {:.0} ms, wait readers {:.2} ms), {} sections / {} entries dropped, bases {}, freed {}, base file {}, process wrote {} during the call (writer included)",
        changes / 2,
        rep.scan_ms,
        rep.wait_ms,
        rep.sections,
        rep.entries,
        rep.bases,
        mb(rep.bytes_freed),
        mb(rep.bytes_written),
        mb(io1 - io0)
    );
    for (i, name) in ["before (1 s)", "during trim", "after (1 s)"].iter().enumerate() {
        let p = &phases[i];
        let secs = if i == 1 { trim_s } else { 1.0 };
        println!(
            "  writer {name}: {:.0} writes/s, max {:.2} ms, >1 ms {} times; reader max {:.2} ms",
            p.ops.load(Ordering::Relaxed) as f64 / secs,
            p.max_ns.load(Ordering::Relaxed) as f64 / 1e6,
            p.over_1ms.load(Ordering::Relaxed),
            read_max[i].load(Ordering::Relaxed) as f64 / 1e6
        );
    }
    std::thread::sleep(Duration::from_millis(200));
    let (n1, _, seg1, _) = eng.history_stats("t.h").unwrap();
    let (du1, names1) = du(&dir);
    println!("after: entries {n1}, entry file {} (len), hist/ {} allocated {names1:?} ({:.0}% of before)", mb(seg1), mb(du1), du1 as f64 * 100.0 / du0 as f64);
    let too_old = sample.iter().filter(|&&e| matches!(eng.value_at(e, "t.h", marks[0]), Err(HistError::TooOld { .. }))).count();
    let same = sample.iter().zip(&want).filter(|(e, w)| eng.value_at(**e, "t.h", h_mark).unwrap().value == **w).count();
    let same_late = sample.iter().zip(&want_late).filter(|(e, w)| eng.value_at(**e, "t.h", t_late).unwrap().value == **w).count();
    println!(
        "after: value_at before the horizon (round 1) -> TooOld {too_old}/{n}; at the cut (round {}) same {same}/{n}; at round {} same {same_late}/{n}",
        changes / 2,
        changes * 3 / 4,
        n = sample.len()
    );
    let decks_after: Vec<Vec<u64>> = [(7u64, h_mark), (500, h_mark), (999, h_mark), (7, t_late), (500, t_late)]
        .iter()
        .map(|&(v, t)| {
            let mut d = eng.pull_at("t.h", v, t).unwrap();
            d.sort_unstable();
            d
        })
        .collect();
    println!(
        "after: decks (value 7/500/999 at the cut, 7/500 at round {}) same as before: {:?} (rows {:?})",
        changes * 3 / 4,
        decks_before.iter().zip(&decks_after).map(|(a, b)| a == b).collect::<Vec<_>>(),
        decks_after.iter().map(|d| d.len()).collect::<Vec<_>>()
    );
    println!("after: horizon at {:.0}% of the cut point's distance (dropped whole sections)", 100.0 * (rep.starts_at - marks[0]) as f64 / (h_mark - marks[0]).max(1) as f64);
    let r1 = read_ns(&eng, &rows, t_late, 200_000);
    println!("after: value_at (t = round {}) {r1:.0} ns (before {r0:.0} ns)", changes * 3 / 4);
    std::thread::sleep(Duration::from_secs(5));
    let r2 = read_ns(&eng, &rows, t_late, 200_000);
    println!("after + 5 s: value_at (t = round {}) {r2:.0} ns", changes * 3 / 4);
    #[cfg(feature = "column-history-bench")]
    {
        let _ = enchudb_engine::history::probe::take();
        let _ = read_ns(&eng, &rows, t_late, 64_000);
        let (hops, floor, _, _) = enchudb_engine::history::probe::take();
        println!("after: hops per read {:.1} (floor {:.1}), dependent random read {:.0} ns", hops as f64 / 64_000.0, floor as f64 / 64_000.0, eng.history_probe_dependent_reads("t.h", 200_000).unwrap());
    }

    // 続けて 1/10 ずつ
    for k in [6usize, 7, 8] {
        let m = marks[changes * k / 10 - 1];
        let a = Instant::now();
        let io0 = io_written();
        let rep = eng.delete_history_before("t.h", m).unwrap();
        let io1 = io_written();
        std::thread::sleep(Duration::from_millis(200));
        let (du2, _) = du(&dir);
        match rep {
            Some(rep) => println!(
                "drop before round {}: {:.3} s (scan {:.0} ms), {} sections / {} entries, base file {}, process wrote {}, hist/ {}",
                changes * k / 10,
                a.elapsed().as_secs_f64(),
                rep.scan_ms,
                rep.sections,
                rep.entries,
                mb(rep.bytes_written),
                mb(io1 - io0),
                mb(du2)
            ),
            None => println!("drop before round {}: no whole section older", changes * k / 10),
        }
    }
    drop(eng);
    let _ = std::fs::remove_dir_all(&dir);
}
