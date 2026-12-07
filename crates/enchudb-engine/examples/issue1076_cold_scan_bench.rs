//! #1076: 組んでいない列の等値の読み (列をなめる) と、 組む時の決まり (スキーレンタル) の値段。 master と交互に回して比べる
//! (両方にある API だけを呼ぶので、 同じ file を master の worktree の `examples/` に写して組める)。
//!
//! 実行: cargo run --release -p enchudb-engine --example issue1076_cold_scan_bench -- <mode> <db> <n>
//!
//! ```text
//! gen   <db> <rows>        表 t (tag: Tag 1000 語 / r: Ref → u (5000 行) / n: Number 100 種 / id: Number 一意 / h: Number 2 種)
//! first <db> <reps>        開いたばかりの読み手の最初の 1 問 (pull_raw / count / 2 条件の AND)、 中央値と最小
//! long  <db> <reps>        同じ列を 1, 2, 4, .., 64 回引いた合計 (開いてから)、 と組んだ後の pull_raw 1 件
//! stall <db> <writers>     書き手が書いている最中の最初の読みで、 書き手の tie の間の最大 (db に書く。 写しで回す)
//! wcost <db>               tie_to 1 本の値段 (組んでいない列 / 組んだ列) (db に書く。 写しで回す)
//! andlong <db> <reps>      組んだ紐を軸に、 組んでいない一意の列を照らす AND を 1, 2, 4, .., 128 回 (長く生きる process の
//!                          AND: 軸は件数の多い h (50%) と少ない n (1%)。 軸は範囲の数で組ませる = master も branch も組む)
//! andk  <db> <reps> <k>    andlong の k 回だけ (組む回の前後を測る)
//! ```
//!
//! master と比べる時は、 master を別の CARGO_TARGET_DIR で組む (2 つの worktree が 1 つの target dir を使うと、 cargo は
//! workspace の member の成果物に置き場所によらない hash を付けるので互いの lib を上書きし、 相手の source で組んだ lib を使う)。

use enchudb_engine::{Engine, ValueType};
use std::time::{Duration, Instant};

const TAGS: u64 = 1000;
const TARGETS: u64 = 5000;
const NUMS: u64 = 100;

fn ns(d: Duration) -> f64 {
    d.as_secs_f64() * 1e9
}

fn med(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn generate(db: &str, rows: u64) {
    let _ = std::fs::remove_dir_all(db);
    let mut eng = Engine::create_with_capacity(db, (rows + TARGETS + 1024) as u32).unwrap();
    eng.define_table("u", TARGETS as u32).unwrap();
    eng.define_himo_in("u", "x", ValueType::Number, 0).unwrap();
    eng.define_table("t", rows as u32).unwrap();
    eng.define_himo_in("t", "tag", ValueType::Tag, 0).unwrap();
    eng.define_ref_in("t", "r", "u").unwrap();
    eng.define_himo_in("t", "n", ValueType::Number, 0).unwrap();
    eng.define_himo_in("t", "id", ValueType::Number, 0).unwrap();
    eng.define_himo_in("t", "h", ValueType::Number, 0).unwrap();
    let us: Vec<u64> = (0..TARGETS)
        .map(|i| {
            let u = eng.entity_in("u").unwrap();
            eng.tie_to(u, "u.x", i as u32);
            u
        })
        .collect();
    let words: Vec<String> = (0..TAGS).map(|k| format!("word{k}")).collect();
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    for i in 0..rows {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let e = eng.entity_in("t").unwrap();
        eng.tie_text_to(e, "t.tag", &words[(x % TAGS) as usize]);
        eng.tie_ref_to(e, "t.r", us[((x >> 20) % TARGETS) as usize]);
        eng.tie_to(e, "t.n", ((x >> 40) % NUMS) as u32);
        eng.tie_to(e, "t.id", i as u32);
        eng.tie_to(e, "t.h", (x >> 50) as u32 % 2);
    }
    eng.flush().unwrap();
}

/// (列, 値) の問い: Tag / Ref / Number。
fn probes(eng: &Engine) -> Vec<(&'static str, u64)> {
    let tag = u64::from(eng.vocab_id("word7").unwrap());
    // u の 8 番目の行の値 (Ref の cell)
    let r = eng.pull_raw("u.x", 8u32)[0] as u32 as u64;
    vec![("t.tag", tag), ("t.r", r), ("t.n", 7)]
}

fn first(db: &str, reps: usize) {
    let ps = probes(&Engine::open_readonly(db).unwrap());
    for &(col, v) in &ps {
        let mut t_pull = Vec::new();
        let mut t_count = Vec::new();
        let mut t_second = Vec::new();
        let mut built = 0;
        let mut hits = 0;
        for _ in 0..reps {
            let ro = Engine::open_readonly(db).unwrap();
            let t = Instant::now();
            hits = ro.pull_raw(col, v).len();
            t_pull.push(ns(t.elapsed()));
            let t = Instant::now();
            std::hint::black_box(ro.pull_raw(col, v).len());
            t_second.push(ns(t.elapsed()));
            built = ro.himos_with_cylinder_built();
            drop(ro);
            let ro = Engine::open_readonly(db).unwrap();
            let h = ro.himo_id(col).unwrap() as u16;
            let t = Instant::now();
            let c = ro.count_value_by_id(h, v);
            t_count.push(ns(t.elapsed()));
            assert_eq!(c, hits);
        }
        let mn = |v: &Vec<f64>| v.iter().cloned().fold(f64::MAX, f64::min);
        println!("first_pull {col} hits={hits} med_ns={:.0} min_ns={:.0} second_med_ns={:.0} built_after={built}", med(t_pull.clone()), mn(&t_pull), med(t_second));
        println!("first_count {col} med_ns={:.0} min_ns={:.0}", med(t_count.clone()), mn(&t_count));
    }
    // 2 条件の AND (Tag と Number)
    let mut t_and = Vec::new();
    let mut hits = 0;
    for _ in 0..reps {
        let ro = Engine::open_readonly(db).unwrap();
        let q = [(ro.himo_id("t.tag").unwrap() as u16, ps[0].1), (ro.himo_id("t.n").unwrap() as u16, ps[2].1)];
        let t = Instant::now();
        hits = ro.query_by_id64(&q).len();
        t_and.push(ns(t.elapsed()));
    }
    println!("first_and tag&n hits={hits} med_ns={:.0} min_ns={:.0}", med(t_and.clone()), t_and.iter().cloned().fold(f64::MAX, f64::min));
}

fn long(db: &str, reps: usize) {
    let ro0 = Engine::open_readonly(db).unwrap();
    let ps = probes(&ro0);
    drop(ro0);
    for &(col, v0) in &ps {
        let mut k = 1;
        while k <= 64 {
            let mut tot = Vec::new();
            for _ in 0..reps {
                let ro = Engine::open_readonly(db).unwrap();
                // 同じ列の別の値 (Number は 0..100、 Tag / Ref は同じ値)
                let t = Instant::now();
                for i in 0..k {
                    let v = if col == "t.n" { (v0 + i as u64) % NUMS } else { v0 };
                    std::hint::black_box(ro.pull_raw(col, v));
                }
                tot.push(ns(t.elapsed()));
            }
            println!("long {col} k={k} med_ns={:.0}", med(tot));
            k *= 2;
        }
    }
    // 組んだ後の pull_raw 1 件 (一意な列)
    let ro = Engine::open_readonly(db).unwrap();
    for i in 0..200u32 {
        std::hint::black_box(ro.pull_raw("t.id", i));
    }
    let n = 200_000u32;
    let t = Instant::now();
    for i in 0..n {
        std::hint::black_box(ro.pull_raw("t.id", (i * 7) % 60_000));
    }
    println!("built_pull_raw_1row ns_per_op={:.1} built_himos={}", ns(t.elapsed()) / f64::from(n), ro.himos_with_cylinder_built());
}

fn stall(db: &str, writers: usize) {
    let eng = Engine::open(db).unwrap();
    // 書き手が書く行: 表 t の行 (n の値を 7 ⇄ 8 で往復する)。 書く列 = 読む列 (t.n) は組んでいない
    let targets: Vec<u64> = eng.pull_raw("t.id", 0u32).into_iter().chain(eng.pull_raw("t.id", 1u32)).collect();
    assert!(!targets.is_empty());
    let stop = std::sync::atomic::AtomicBool::new(false);
    let read_at = std::sync::Mutex::new(None::<(Instant, Instant)>);
    let results = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for w in 0..writers {
            let (eng, stop, results, targets) = (&eng, &stop, &results, &targets);
            s.spawn(move || {
                let mut gaps: Vec<(Instant, Duration)> = Vec::with_capacity(1 << 20);
                let mut last = Instant::now();
                let mut i = 0u32;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let e = targets[(w + i as usize) % targets.len()];
                    eng.tie_to(e, "t.n", 50 + (i % 2));
                    let now = Instant::now();
                    gaps.push((now, now - last));
                    last = now;
                    i += 1;
                }
                results.lock().unwrap().push(gaps);
            });
        }
        std::thread::sleep(Duration::from_millis(300));
        let t0 = Instant::now();
        let hits = eng.pull_raw("t.n", 7u32).len();
        let t1 = Instant::now();
        *read_at.lock().unwrap() = Some((t0, t1));
        eprintln!("stall: first read {} hits in {:?}", hits, t1 - t0);
        std::thread::sleep(Duration::from_millis(300));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
    });
    let (t0, t1) = read_at.lock().unwrap().unwrap();
    let res = results.lock().unwrap();
    // 読みの間に終わった tie の、 前の tie からの間の最大 (= 書き手が止まった時間) と、 読みの外の最大 (地の揺れ)
    let mut during = Duration::ZERO;
    let mut outside = Duration::ZERO;
    let mut ops = 0usize;
    for g in res.iter() {
        ops += g.len();
        for &(at, gap) in g {
            if at >= t0 && at - gap <= t1 {
                during = during.max(gap);
            } else {
                outside = outside.max(gap);
            }
        }
    }
    println!(
        "stall writers={writers} read_ns={:.0} max_writer_gap_during_read_ns={:.0} max_gap_outside_ns={:.0} ops={ops}",
        ns(t1 - t0),
        ns(during),
        ns(outside)
    );
}

fn wcost(db: &str) {
    let eng = Engine::open(db).unwrap();
    let targets: Vec<u64> = (0..20_000u32).flat_map(|i| eng.pull_raw("t.id", i)).collect();
    let n = 400_000usize;
    let run = |label: &str| {
        let t = Instant::now();
        for i in 0..n {
            eng.tie_to(targets[i % targets.len()], "t.n", (i % 97) as u32);
        }
        println!("wcost {label} ns_per_tie={:.1}", ns(t.elapsed()) / n as f64);
    };
    run("unbuilt");
    // 何回か引いて組ませる (master は 1 回目、 branch は組む数に届いた時)
    for k in 0..64u32 {
        std::hint::black_box(eng.pull_raw("t.n", k % 100));
    }
    run("built");
}

/// 組んだ紐を軸に、 組んでいない一意の列 (t.id) を照らす AND を `k` 回 (開いてから) の合計と、 その後に組んだ紐の数。
fn and_k(db: &str, reps: usize, pivot: &str, pv: u64, k: usize) -> (f64, usize) {
    let mut tot = Vec::new();
    let mut built = 0;
    for _ in 0..reps {
        let ro = Engine::open_readonly(db).unwrap();
        let (hp, hc) = (ro.himo_id(pivot).unwrap() as u16, ro.himo_id("t.id").unwrap() as u16);
        let rows = u64::from(ro.column_len_by_id(hc));
        // 軸は別の読みで組まれている (範囲の数は master も branch も最初に組む)
        std::hint::black_box(ro.count_range_by_id(hp, 0, u64::MAX));
        let t = Instant::now();
        for i in 0..k {
            // 一意の列の別の行 (軸の値を持つかは問わない)
            let id = (rows / 2 + i as u64 * 7) % rows;
            std::hint::black_box(ro.query_by_id64(&[(hp, pv), (hc, id)]));
        }
        tot.push(ns(t.elapsed()));
        built = ro.himos_with_cylinder_built();
    }
    (med(tot), built)
}

const AND_PIVOTS: [(&str, u64); 2] = [("t.h", 0), ("t.n", 7)];

fn andlong(db: &str, reps: usize) {
    for (pivot, pv) in AND_PIVOTS {
        let mut k = 1;
        while k <= 128 {
            let (t, built) = and_k(db, reps, pivot, pv, k);
            println!("andlong {pivot} k={k} med_ns={t:.0} built_himos={built}");
            k *= 2;
        }
    }
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    match a[1].as_str() {
        "gen" => generate(&a[2], a[3].parse().unwrap()),
        "first" => first(&a[2], a[3].parse().unwrap()),
        "long" => long(&a[2], a[3].parse().unwrap()),
        "stall" => stall(&a[2], a[3].parse().unwrap()),
        "wcost" => wcost(&a[2]),
        "andlong" => andlong(&a[2], a[3].parse().unwrap()),
        "andk" => {
            for (pivot, pv) in AND_PIVOTS {
                let k: usize = a[4].parse().unwrap();
                let (t, built) = and_k(&a[2], a[3].parse().unwrap(), pivot, pv, k);
                println!("andlong {pivot} k={k} med_ns={t:.0} built_himos={built}");
            }
        }
        m => panic!("mode {m}"),
    }
}
