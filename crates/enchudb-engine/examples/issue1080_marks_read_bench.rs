//! #1080 / #578: 位置の印を宣言した列の、 書き換えの後の読みと書き換え 1 回の値段 (位置の表を page に分けても変わらないか)。
//!
//! 100 万行の列 v (値 0..100 万) に印を宣言して組み、 10% の行を書き換える (書き換え 1 回の ns)。 その後の範囲 0.1% の
//! `pull_range` と等値の `pull_raw` を回す (中央値)。
//!
//! 実行: cargo run --release -p enchudb-engine --example issue1080_marks_read_bench [rows]

use enchudb_engine::{Engine, GrowableOptions, ValueType};
use std::time::{Duration, Instant};

fn median(mut v: Vec<Duration>) -> f64 {
    v.sort();
    v[v.len() / 2].as_secs_f64() * 1e6
}

fn main() {
    let rows: u32 = std::env::args().nth(1).map_or(1_000_000, |s| s.parse().unwrap());
    let path = std::env::temp_dir().join(format!("enchudb-issue1080-bench-{}", std::process::id()));
    let path = path.to_str().unwrap().to_string();
    let _ = std::fs::remove_dir_all(&path);
    let mut eng =
        Engine::create_growable_opts(&path, GrowableOptions { max_entities: rows + 1024, ..Default::default() }).unwrap();
    eng.define_himo("v", ValueType::Number, 0);
    let ids: Vec<u64> = (0..rows)
        .map(|i| {
            let e = eng.entity().unwrap();
            eng.tie(e, "v", i);
            e
        })
        .collect();
    eng.declare_marks("v").unwrap();
    let _ = eng.pull_range("v", 0u32, 10u32);
    assert!(eng.declare_marks("v").unwrap(), "印が効いていない");
    // 10% を書き換える (値を範囲の外へ)
    let t = Instant::now();
    let mut n = 0u32;
    for (i, &e) in ids.iter().enumerate().step_by(10) {
        eng.tie(e, "v", rows + i as u32);
        n += 1;
    }
    let rewrite = t.elapsed().as_nanos() as f64 / f64::from(n);
    let span = rows / 1000;
    let mut range = Vec::new();
    let mut eq = Vec::new();
    let mut found = 0usize;
    for k in 0..200u32 {
        let lo = (k * 4_999) % (rows - span);
        let t = Instant::now();
        found += eng.pull_range("v", lo, lo + span - 1).len();
        range.push(t.elapsed());
        let t = Instant::now();
        for j in 0..100u32 {
            found += eng.pull_raw("v", (lo + j * 7) % rows).len();
        }
        eq.push(t.elapsed() / 100);
    }
    println!(
        "rows {rows}: rewrite {rewrite:.0} ns/op | range 0.1% median {:.1} us | equality median {:.3} us | ({found})",
        median(range),
        median(eq)
    );
    drop(eng);
    let _ = std::fs::remove_dir_all(&path);
}
