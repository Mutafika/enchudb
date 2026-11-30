//! スピン 案 W の残す長さ (詰め直し) の測り: 古い entry を捨てた後の disk、 捨てる間の書き手の止まり、 地平より前の答え (TooOld)。
//!
//! `spin_w_trim <dir> [rows] [changes] [--walless] [--fast-writer]`。 既定は行 100 万、 1 行あたり 10 回の変更 (entry 約 1100 万)。
//! 詰め直しの間の書き手は既定で 1 回ごとに 50 µs 休む (約 2 万回/秒。 `--fast-writer` で休まない = 書き手が写すより速く書く時)。
//!
//! 1. 行ごとに `changes` 回書き (回ごとに時計を控える)、 静めてから disk (entry の file の割り当てた block) と時点 t の 1 行の読みを測る
//! 2. 書き手 1 本 + 読み手 1 本を動かしたまま、 半分 (回 changes/2 の時点) より前を捨てる。 書き手の 1 回の時間の最大・1 ms を越えた
//!    回数・書けた数 (前 1 秒 / 詰め直しの間 / 後 1 秒)、 読み手の 1 回の最大
//! 3. 捨てた後の disk、 地平より前は TooOld か、 地平の時点の答えが捨てる前と同じか、 時点 t の 1 行の読み
//! 4. 続けて 1/10 ずつ 3 回捨てる (残す長さで定期に捨てる時の 1 回の値段)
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
    let pos: Vec<&String> = args.iter().filter(|a| !a.starts_with("--")).collect();
    let dir = std::path::PathBuf::from(pos.first().map(|s| s.as_str()).unwrap_or("/tmp/spin_w_trim"));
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
    eng.declare_history("t.h").unwrap();
    println!("# spin_w_trim rows={rows_n} changes={changes} wal={} fast_writer={fast}", !walless);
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
    #[cfg(feature = "spin-w-bench")]
    {
        let _ = enchudb_engine::history::probe::take();
        let _ = read_ns(&eng, &rows, t_late, 64_000);
        let (hops, floor, _, _) = enchudb_engine::history::probe::take();
        println!("before: hops per read {:.1} (floor {:.1}), dependent random read {:.0} ns", hops as f64 / 64_000.0, floor as f64 / 64_000.0, eng.history_probe_dependent_reads("t.h", 200_000).unwrap());
    }
    println!("before: entries {n0}, entry file {} (len), hist/ {} allocated {names0:?}", mb(seg0), mb(du0));
    println!("before: value_at (t = round {}) {r0:.0} ns", changes * 3 / 4);

    // 捨てる前の、 地平 (半分) の時点の答え (10 万行)
    let h_mark = marks[changes / 2 - 1];
    let sample: Vec<u64> = (0..100_000).map(|i| rows[(i * 7919) % rows.len()]).collect();
    let want: Vec<Option<u64>> = sample.iter().map(|&e| eng.value_at(e, "t.h", h_mark).unwrap().value).collect();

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
    let rep = eng.history_trim_to("t.h", h_mark).unwrap().expect("trimmed");
    let trim_s = a.elapsed().as_secs_f64();
    phase.store(2, Ordering::Relaxed);
    std::thread::sleep(Duration::from_secs(1));
    stop.store(true, Ordering::Relaxed);
    w.join().unwrap();
    rd.join().unwrap();
    println!(
        "trim to round {}: {trim_s:.2} s (build {:.0} ms + chase {} rounds, writers stopped {:.1} ms for {} entries, after {:.1} ms), bases {}, entries {} -> {}",
        changes / 2,
        rep.build_ms,
        rep.chase_rounds,
        rep.stall_ms,
        rep.stall_entries,
        rep.tail_ms,
        rep.bases,
        rep.entries_before,
        rep.entries_after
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
    println!("after: value_at before the horizon -> TooOld {too_old}/{}; at the horizon same as before {same}/{}", sample.len(), sample.len());
    let r1 = read_ns(&eng, &rows, t_late, 200_000);
    println!("after: value_at (t = round {}) {r1:.0} ns (before {r0:.0} ns)", changes * 3 / 4);
    std::thread::sleep(Duration::from_secs(5));
    let r2 = read_ns(&eng, &rows, t_late, 200_000);
    println!("after + 5 s: value_at (t = round {}) {r2:.0} ns", changes * 3 / 4);
    #[cfg(feature = "spin-w-bench")]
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
        let rep = eng.history_trim_to("t.h", m).unwrap().expect("trimmed");
        std::thread::sleep(Duration::from_millis(200));
        let (du2, _) = du(&dir);
        println!(
            "trim to round {}: {:.2} s (build {:.0} ms, writers stopped {:.1} ms), entries {} -> {}, hist/ {}",
            changes * k / 10,
            a.elapsed().as_secs_f64(),
            rep.build_ms,
            rep.stall_ms,
            rep.entries_before,
            rep.entries_after,
            mb(du2)
        );
    }
    drop(eng);
    let _ = std::fs::remove_dir_all(&dir);
}
