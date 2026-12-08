//! #1077: 語の回収のある DB の `tie_text` の書き手 1 本の速さと、 開いた直後の RSS。
//!
//! 書き出しを待つ印 (#708) と heap の参照数を page に分けた (page を引く 1 段が増えた) 値段を見る。 行ごとに毎回新しい語を
//! 書く (前の語は参照 0 → 書き出しを待つ印 → 書き出しの後に使い回す) ので、 印を立てる・読む道を毎回通る。
//!
//! 実行: cargo run --release -p enchudb-engine --example issue1077_reclaim_tie_bench [max_entities]

use enchudb_engine::{Engine, GrowableOptions, ValueType};
use std::time::Instant;

fn rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| s.lines().find(|l| l.starts_with("VmRSS:")).map(|l| l.split_whitespace().nth(1).unwrap().parse().unwrap()))
        .unwrap_or(0)
}

fn main() {
    let max_entities: u32 = std::env::args().nth(1).map_or(200_000_000, |s| s.parse().unwrap());
    let path = format!("/tmp/enchudb-issue1077-bench-{}", std::process::id());
    let _ = std::fs::remove_dir_all(&path);
    const ROWS: u64 = 20_000;
    const ROUNDS: u64 = 25;
    let rows: Vec<u64> = {
        let mut eng = Engine::create_growable_opts(
            &path,
            GrowableOptions { max_entities, vocab_reclaim: true, ..Default::default() },
        )
        .unwrap();
        eng.define_table("t", ROWS as u32 * 2).unwrap();
        eng.define_himo_in("t", "v", ValueType::Tag, 0).unwrap();
        let rows = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
        eng.body_msync().unwrap();
        rows
    };
    let before = rss_kb();
    let eng = Engine::open_standalone(&path).unwrap();
    let after_open = rss_kb();
    let hid = eng.himo_id("t.v").unwrap() as u16;
    let vals: Vec<Vec<String>> =
        (0..ROUNDS).map(|r| (0..ROWS).map(|i| format!("v{r}-{i}")).collect()).collect();
    let t0 = Instant::now();
    for (r, vs) in vals.iter().enumerate() {
        for (i, &row) in rows.iter().enumerate() {
            eng.tie_text_to_by_id(row, hid, &vs[i]);
        }
        // 前の周の語を使い回せるようにする (毎周 1 回の書き出し)
        if r % 2 == 1 {
            eng.body_msync().unwrap();
        }
    }
    let el = t0.elapsed();
    let n = ROWS * ROUNDS;
    println!(
        "max_entities {max_entities}: tie {:.1} ns/op ({n} ops), vocab entries {}, RSS before open {before} KB, after open {after_open} KB (+{} KB)",
        el.as_nanos() as f64 / n as f64,
        eng.vocab_usage().entries,
        after_open.saturating_sub(before)
    );
    drop(eng);
    let _ = std::fs::remove_dir_all(&path);
}
