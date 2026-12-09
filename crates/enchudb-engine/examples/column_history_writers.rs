//! 列の履歴の書き手と読みの測り: 書き手は糸なしで足すだけ、 裏の係と読み手が繋ぐ、 見た値の並びは係が足す (控え + 差分)。
//!
//! - 書き込みの量: 1 行あたり約 10 回 / 約 50 回の変更の 2 段 (`E_STAGES=10,50`)
//! - 見る値は一部: 値 1000 種のうち 1 / 10 値、 値 10 種のうち 1 値
//! - 数: 書き手の上乗せ (宣言の無い同じ形の列との差、 乱れた行 / 熱い行、 見る前と見た後)、 係の遅れ、 最初の並びの時間と並べた書き手の
//!   最長、 時点 t の値の行集合 (円柱の何倍)、 並びの memory、 時点 t の 1 行
//! - 時点 t の 1 行は順を入れ替えて 2 回: S1 = 並びを持ったまま → 捨てて、 S2 = 捨てて → 作り直して持ったまま (どちらも前に静める)
//! - `--features column-history-bench` の build なら、 1 行の読みの中身: 1 回にたどる entry の数 (そのうち床を探す道)、 読み手が係の lock を
//!   取った回数と繋いだ数、 entry の file の待ちの重ならない random な読み 1 回の ns
//!
//! `column_history_writers <dir>`。 行 100 万、 書き手 1 本。 1 run (2 段) は x86 4 vCPU で約 25 分。
//!
//! `column_history_writers --check-heads <dir>`: 小さな DB で宣言して、 heads に予約できた場所の数を出す (2^32 = 全部、 小さければ OS が大きな予約を
//! 断って予約し直した)。 宣言が通らなければ 1 で終わる。
//!
//! `column_history_writers --writers N <dir>`: 書き手 N 本 (行 100 万、 値 1000 種、 1 行あたり約 10 回まで書いてから)。 宣言の無い列 / 宣言した列を
//! 交互に、 各 3 秒の合わせた書き込みの数と 1 回あたりの ns (書き手 1 本ごとの)、 宣言した列の上乗せ、 係の遅れ、 書いている間の時点 t の
//! 1 行 (読み手 1 本) と、 値 1 つを見た後の同じ数。

use enchudb_engine::{Engine, ValueType};
use std::sync::Arc;
use std::time::{Duration, Instant};

const ROWS: u32 = 1_000_000;
const CAP: usize = 256 * 1024 * 1024;
const N: usize = 20_000;
const PAIRS: usize = 10;
const READ_BUDGET: Duration = Duration::from_secs(2);

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn med(v: &mut [f64]) -> f64 {
    if v.is_empty() {
        return f64::NAN;
    }
    // NaN でも落ちない (macOS で書き手が 1 回も書かずに経過 0 → 0/0 が出た)
    v.sort_by(|a, b| a.total_cmp(b));
    v[v.len() / 2]
}

/// process の CPU 時間 (tick、 Linux の /proc。 無い OS では 0)。
fn cpu_ticks() -> u64 {
    let Ok(s) = std::fs::read_to_string("/proc/self/stat") else { return 0 };
    let rest = &s[s.rfind(')').unwrap() + 2..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    f[11].parse::<u64>().unwrap() + f[12].parse::<u64>().unwrap()
}

/// Dirty + Writeback (kB、 Linux の /proc。 無い OS では 0)。
fn dirty_kb() -> u64 {
    let Ok(m) = std::fs::read_to_string("/proc/meminfo") else { return 0 };
    m.lines()
        .filter(|l| l.starts_with("Dirty:") || l.starts_with("Writeback:"))
        .map(|l| l.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap())
        .sum()
}

/// 裏 (書き出しの msync・係) が静まるまで待つ (`iso-run1.txt`)。 /proc の無い OS では 2 秒待つだけ。
fn quiesce() {
    if !std::path::Path::new("/proc/self/stat").exists() {
        std::thread::sleep(Duration::from_secs(2));
        return;
    }
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(60) {
        let c0 = cpu_ticks();
        std::thread::sleep(Duration::from_millis(200));
        if ((cpu_ticks() - c0) as f64 / 100.0) / 0.2 < 0.15 && dirty_kb() < 32 * 1024 {
            return;
        }
    }
}

fn rewrite(eng: &Engine, rows: &[u64], hid: u16, card: u64, rng: &mut Rng) -> f64 {
    let t = Instant::now();
    for _ in 0..N {
        let e = rows[(rng.next() % rows.len() as u64) as usize];
        eng.tie_to_by_id(e, hid, (rng.next() % card) as u32);
    }
    t.elapsed().as_nanos() as f64 / N as f64
}

/// 宣言なしの列との差の中央値 (静めて温めてから、 宣言なしの列は前と後の平均)。
fn extra(eng: &Engine, rows: &[u64], u: &str, h: &str, card: u64, rng: &mut Rng) -> f64 {
    let (uh, hh) = (eng.himo_id(u).unwrap() as u16, eng.himo_id(h).unwrap() as u16);
    quiesce();
    rewrite(eng, rows, uh, card, rng);
    let mut d = Vec::new();
    for _ in 0..PAIRS {
        let b = rewrite(eng, rows, uh, card, rng);
        let x = rewrite(eng, rows, hh, card, rng);
        d.push(x - (b + rewrite(eng, rows, uh, card, rng)) / 2.0);
    }
    med(&mut d)
}

/// 時点 t の 1 行: (乱れた行 ns, 熱い行の遠い t ns, 中身)。
fn rows_at(eng: &Engine, rows: &[u64], hot: &[u64], h: &str, rng: &mut Rng) -> (f64, f64, String) {
    let clock = eng.history_clock(h).unwrap();
    let h0 = eng.history(rows[1000], h).unwrap()[0].time;
    let span = clock - h0;
    let n = 100_000;
    #[cfg(feature = "column-history-bench")]
    let _ = enchudb_engine::history::probe::take();
    let t = Instant::now();
    for _ in 0..n {
        let e = rows[(rng.next() % rows.len() as u64) as usize];
        std::hint::black_box(eng.value_at(e, h, h0 + rng.next() % (span + 1)).unwrap());
    }
    let row = t.elapsed().as_nanos() as f64 / n as f64;
    #[cfg(feature = "column-history-bench")]
    let inside = {
        let (hops, fl, locks, linked) = enchudb_engine::history::probe::take();
        format!(
            "hops/read={:.1} (floor {:.1}), reader locks={locks} linked={linked}",
            hops as f64 / n as f64,
            fl as f64 / n as f64
        )
    };
    #[cfg(not(feature = "column-history-bench"))]
    let inside = String::new();
    let t = Instant::now();
    for _ in 0..n {
        let e = hot[(rng.next() % hot.len() as u64) as usize];
        std::hint::black_box(eng.value_at(e, h, h0 + 1).unwrap());
    }
    (row, t.elapsed().as_nanos() as f64 / n as f64, inside)
}

/// 時点 t の値の行集合 (見た値から): (中央値 µs, 円柱の何倍、 回数)。
fn decks_at(eng: &Engine, rows: &[u64], h: &str, vals: &[u64], rng: &mut Rng) -> (f64, f64, usize) {
    let clock = eng.history_clock(h).unwrap();
    let h0 = eng.history(rows[1000], h).unwrap()[0].time;
    let span = clock - h0;
    let (mut us, mut ratio) = (Vec::new(), Vec::new());
    let start = Instant::now();
    while us.len() < 500 && start.elapsed() < READ_BUDGET {
        let v = vals[(rng.next() % vals.len() as u64) as usize];
        let tt = h0 + rng.next() % (span + 1);
        let a = Instant::now();
        std::hint::black_box(eng.pull_at(h, v, tt).unwrap());
        let x = a.elapsed().as_nanos() as f64;
        let b = Instant::now();
        std::hint::black_box(eng.pull_raw(h, v as u32));
        let y = b.elapsed().as_nanos() as f64;
        us.push(x / 1000.0);
        ratio.push(x / y.max(1.0));
    }
    let n = us.len();
    (med(&mut us), med(&mut ratio), n)
}

/// 見る値の並びを作る (書き手 1 本を並べる)。 (作った ms, 書き手の書き込み 1 回の最長 ms)
fn first_view(eng: &Arc<Engine>, rows: &[u64], h: &str, card: u64, vals: &[u64]) -> (f64, f64) {
    let hh = eng.himo_id(h).unwrap() as u16;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let w = {
        let (eng, rows, stop) = (eng.clone(), rows.to_vec(), stop.clone());
        std::thread::spawn(move || {
            let mut r = Rng(99);
            let mut worst = 0u128;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let e = rows[(r.next() % rows.len() as u64) as usize];
                let a = Instant::now();
                eng.tie_to_by_id(e, hh, (r.next() % card) as u32);
                worst = worst.max(a.elapsed().as_nanos());
            }
            worst
        })
    };
    std::thread::sleep(Duration::from_millis(20));
    let a = Instant::now();
    eng.history_observe(h, vals).unwrap();
    let ms = a.elapsed().as_secs_f64() * 1000.0;
    std::thread::sleep(Duration::from_millis(20));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    (ms, w.join().unwrap() as f64 / 1e6)
}

fn bulk(eng: &Engine, rows: &[u64], hid: u16, card: u64, n: u64, rng: &mut Rng) {
    for _ in 0..n {
        let e = rows[(rng.next() % rows.len() as u64) as usize];
        eng.tie_to_by_id(e, hid, (rng.next() % card) as u32);
    }
}

/// 書き手 `n` 本が `secs` 秒、 列 `hid` に書く。 (合わせた書き込み/秒, 書き手 1 本の 1 回の ns)
fn writers(eng: &Arc<Engine>, rows: &[u64], hid: u16, n: usize, secs: f64) -> (f64, f64) {
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hs: Vec<_> = (0..n)
        .map(|k| {
            let (eng, rows, stop) = (eng.clone(), rows.to_vec(), stop.clone());
            std::thread::spawn(move || {
                let mut r = Rng(0x9E37_79B9 ^ (k as u64 + 1) * 7919);
                let mut c = 0u64;
                let t = Instant::now();
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    for _ in 0..256 {
                        let e = rows[(r.next() % rows.len() as u64) as usize];
                        eng.tie_to_by_id(e, hid, (r.next() % 1000) as u32);
                    }
                    c += 256;
                }
                (c, t.elapsed().as_secs_f64())
            })
        })
        .collect();
    std::thread::sleep(Duration::from_secs_f64(secs));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let res: Vec<(u64, f64)> = hs.into_iter().map(|h| h.join().unwrap()).collect();
    let total: u64 = res.iter().map(|x| x.0).sum();
    let wall = res.iter().map(|x| x.1).fold(0.0f64, f64::max);
    // 1 回も書かなかった書き手は数えない
    let mut per: Vec<f64> = res.iter().filter(|x| x.0 > 0).map(|x| x.1 * 1e9 / x.0 as f64).collect();
    (total as f64 / wall, med(&mut per))
}

fn check_heads(dir: &str) {
    let _ = std::fs::remove_dir_all(dir);
    let mut eng = Engine::create_with_capacity(dir, 4096).unwrap();
    eng.define_table("t", 1024).unwrap();
    eng.define_himo_in("t", "h", ValueType::Number, 0).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    match eng.declare_history("t.h") {
        Ok(_) => {
            let slots = eng.history_heads_reserved("t.h").unwrap();
            println!(
                "heads reserved slots={slots} ({:.1} GiB virtual){}",
                slots as f64 * 32.0 / f64::from(1u32 << 30),
                if slots >= u64::from(u32::MAX) { "" } else { " — the OS refused the full reservation; fell back to a smaller one" }
            );
            let e = eng.entity_in("t").unwrap();
            eng.tie_to(e, "t.h", 7u32);
            assert_eq!(eng.history(e, "t.h").unwrap().last().unwrap().value, Some(7));
            println!("declare + write + read: ok");
        }
        Err(err) => {
            println!("declare_history failed: {err}");
            std::process::exit(1);
        }
    }
    drop(eng);
    let _ = std::fs::remove_dir_all(dir);
}

fn many_writers(n: usize, dir: &str) {
    let _ = std::fs::remove_dir_all(dir);
    let mut eng = Engine::create_with_capacity(dir, ROWS + 1024).unwrap();
    eng.define_table("t", ROWS + 16).unwrap();
    for c in ["u", "h"] {
        eng.define_himo_in("t", c, ValueType::Number, 1000).unwrap();
    }
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng: Arc<Engine> = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
    let rows: Vec<u64> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
    let (uh, hh) = (eng.himo_id("t.u").unwrap() as u16, eng.himo_id("t.h").unwrap() as u16);
    for hid in [uh, hh] {
        for (i, &e) in rows.iter().enumerate() {
            eng.tie_to_by_id(e, hid, (i % 1000) as u32);
        }
    }
    eng.oplog_sync().unwrap();
    eng.declare_history("t.h").unwrap();
    let t0 = Instant::now();
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    bulk(&eng, &rows, hh, 1000, 9 * u64::from(ROWS), &mut rng);
    println!("writers={n}: bulk to ~10 changes per row {:.0} s", t0.elapsed().as_secs_f64());
    let hot: Vec<u64> = rows[..100].to_vec();
    for phase in ["before view", "after viewing 1 value"] {
        if phase != "before view" {
            eng.history_observe("t.h", &[0]).unwrap();
        }
        let (mut ru, mut rh, mut pu, mut ph) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let _ = eng.history_e_stats("t.h");
        for _ in 0..3 {
            quiesce();
            let (a, b) = writers(&eng, &rows, uh, n, 3.0);
            ru.push(a);
            pu.push(b);
            quiesce();
            let (a, b) = writers(&eng, &rows, hh, n, 3.0);
            rh.push(a);
            ph.push(b);
        }
        let lag = eng.history_e_stats("t.h").unwrap().1;
        // 書き手 n 本が書いている間の時点 t の 1 行 (読み手 1 本)
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let bg = {
            let (eng, rows, stop) = (eng.clone(), rows.clone(), stop.clone());
            std::thread::spawn(move || {
                let hs: Vec<_> = (0..n)
                    .map(|k| {
                        let (eng, rows, stop) = (eng.clone(), rows.clone(), stop.clone());
                        std::thread::spawn(move || {
                            let mut r = Rng(31 + k as u64);
                            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                                let e = rows[(r.next() % rows.len() as u64) as usize];
                                eng.tie_to_by_id(e, hh, (r.next() % 1000) as u32);
                            }
                        })
                    })
                    .collect();
                hs.into_iter().for_each(|h| h.join().unwrap());
            })
        };
        std::thread::sleep(Duration::from_millis(200));
        let (row, far, _) = rows_at(&eng, &rows, &hot, "t.h", &mut rng);
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        bg.join().unwrap();
        let (mu, mh) = (med(&mut ru), med(&mut rh));
        let (qu, qh) = (med(&mut pu), med(&mut ph));
        println!(
            "writers={n} {phase}: undeclared {:.2} M writes/s ({qu:.0} ns/write/thread), declared {:.2} M writes/s ({qh:.0} ns/write/thread), extra {:.0} ns/write/thread ({:.3}x), lag max {lag}, value_at under writers={row:.0} ns far_hot={far:.0} ns",
            mu / 1e6,
            mh / 1e6,
            qh - qu,
            qh / qu
        );
    }
    drop(eng);
    let _ = std::fs::remove_dir_all(dir);
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).is_some_and(|a| a == "--check-heads") {
        check_heads(args.get(2).map_or("/tmp/column_history_heads", |s| s.as_str()));
        return;
    }
    if args.get(1).is_some_and(|a| a == "--writers") {
        let n: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(8);
        many_writers(n, args.get(3).map_or("/tmp/column_history_w", |s| s.as_str()));
        return;
    }
    let dir = args.get(1).cloned().unwrap_or_else(|| "/tmp/column_history_writers".into());
    let stages: Vec<u64> = std::env::var("E_STAGES").map_or(vec![10, 50], |s| s.split(',').map(|x| x.parse().unwrap()).collect());
    let _ = std::fs::remove_dir_all(&dir);
    let mut eng = Engine::create_with_capacity(&dir, ROWS + 1024).unwrap();
    eng.define_table("t", ROWS + 16).unwrap();
    for (c, card) in [("u1000", 1000), ("h1000", 1000), ("u10", 10), ("h10", 10)] {
        eng.define_himo_in("t", c, ValueType::Number, card).unwrap();
    }
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng: Arc<Engine> = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
    let rows: Vec<u64> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
    for (c, card) in [("t.u1000", 1000u64), ("t.h1000", 1000), ("t.u10", 10), ("t.h10", 10)] {
        let hid = eng.himo_id(c).unwrap() as u16;
        for (i, &e) in rows.iter().enumerate() {
            eng.tie_to_by_id(e, hid, (i as u64 % card) as u32);
        }
    }
    eng.oplog_sync().unwrap();
    eng.declare_history("t.h1000").unwrap();
    eng.declare_history("t.h10").unwrap();
    let hot: Vec<u64> = rows[..100].to_vec();
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    let mut done_per_row = 0u64;
    for &per_row in &stages {
        let t0 = Instant::now();
        for (h, card) in [("t.h1000", 1000u64), ("t.h10", 10)] {
            eng.history_forget_value_index(h).unwrap();
            bulk(&eng, &rows, eng.himo_id(h).unwrap() as u16, card, per_row.saturating_sub(done_per_row) * u64::from(ROWS), &mut rng);
        }
        done_per_row = done_per_row.max(per_row);
        println!("== {per_row} changes per row (bulk {:.0} s)", t0.elapsed().as_secs_f64());
        for (card, u, h, views) in [(1000u64, "t.u1000", "t.h1000", &[1usize, 10][..]), (10, "t.u10", "t.h10", &[1][..])] {
            eng.history_forget_value_index(h).unwrap();
            let _ = eng.history_e_stats(h);
            let br = extra(&eng, &rows, u, h, card, &mut rng);
            let bh = extra(&eng, &hot, u, h, card, &mut rng);
            let lag = eng.history_e_stats(h).unwrap().1;
            #[cfg(feature = "column-history-bench")]
            let dep = format!(", dependent random entry read={:.0} ns", eng.history_probe_dependent_reads(h, 1_000_000).unwrap());
            #[cfg(not(feature = "column-history-bench"))]
            let dep = String::new();
            let (n, _, eb, _) = eng.history_stats(h).unwrap();
            println!(
                "card={card} per_row={per_row} before view: write random={br:.0} hot={bh:.0} ns (lag max {lag}), entries={n} ({:.0} MB){dep}",
                eb as f64 / 1e6
            );
            for &nv in views {
                let vals: Vec<u64> = (0..nv as u64).collect();
                eng.history_forget_value_index(h).unwrap();
                let (obs_ms, stall) = first_view(&eng, &rows, h, card, &vals);
                let _ = eng.history_e_stats(h);
                let xr = extra(&eng, &rows, u, h, card, &mut rng);
                let xh = extra(&eng, &hot, u, h, card, &mut rng);
                let (_, lag, dmem) = eng.history_e_stats(h).unwrap();
                let (dus, dx, dn) = decks_at(&eng, &rows, h, &vals, &mut rng);
                // 時点 t の 1 行: S1 = 持ったまま → 捨てて
                quiesce();
                let (held1, far, in1) = rows_at(&eng, &rows, &hot, h, &mut rng);
                eng.history_forget_value_index(h).unwrap();
                let (forgot1, _, _) = rows_at(&eng, &rows, &hot, h, &mut rng);
                // S2 = 捨てたまま → 作り直して持ったまま
                quiesce();
                let (forgot2, _, in2) = rows_at(&eng, &rows, &hot, h, &mut rng);
                eng.history_observe(h, &vals).unwrap();
                quiesce();
                let (held2, _, _) = rows_at(&eng, &rows, &hot, h, &mut rng);
                println!(
                    "card={card} per_row={per_row} view={nv}: first view {obs_ms:.0} ms (writer worst {stall:.1} ms), write after random={xr:.0} hot={xh:.0} ns (lag max {lag}), deck={dus:.1} µs ({dx:.1}x cylinder, {dn} reads), decks {:.0} MB | value_at S1 held={held1:.0} forgot={forgot1:.0} / S2 forgot={forgot2:.0} held={held2:.0} ns, far_hot={far:.0} ns | {in1} | {in2}",
                    dmem as f64 / 1e6
                );
            }
            eng.history_forget_value_index(h).unwrap();
        }
    }
    drop(eng);
    let _ = std::fs::remove_dir_all(&dir);
}
