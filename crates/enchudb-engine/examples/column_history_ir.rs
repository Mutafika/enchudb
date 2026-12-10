//! 書き込み / 読み 1 回の命令数を数えるための小さな program (宣言しない分は前の版でも build できる API だけ)。 cachegrind の下で回し、
//! 回数 N と 2N の差で 1 回あたりの命令数を出す (作る・開く・埋める分を消す)。
//!
//! `column_history_ir <dir> <n> <op> [wal|nowal] [hist]`
//!
//! - 行 10 万、 Number の列 3 本 (a, b, c、 値 0..1000)、 書き手 1 本。 `wal` (既定) は WAL 付き、 `nowal` は WAL 無し
//! - `hist` (`--features column-history-bench` の build だけ): 列 a に履歴を宣言する
//! - op: `update` (random な行の a を書き換え)、 `read` (`get_by_id`)、 `insert` (行を作って 3 本を書く)、 `delete` (行を消す、
//!   n は 10 万以下)、 `pull` (値 1 つの行の束、 約 100 行)
use enchudb_engine::{Engine, ValueType};

const ROWS: u64 = 100_000;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let dir = a.get(1).cloned().unwrap_or_else(|| "/tmp/column_history_ir".into());
    let n: u64 = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(10_000);
    let op = a.get(3).map_or("update", |s| s.as_str());
    let wal = a.get(4).is_none_or(|s| s != "nowal");
    let hist = a.get(5).is_some_and(|s| s == "hist");
    let _ = std::fs::remove_dir_all(&dir);
    let cap = (ROWS + 2 * n + 1024) as u32;
    let mut eng = Engine::create_with_capacity(&dir, cap).unwrap();
    eng.define_table("t", cap).unwrap();
    for c in ["a", "b", "c"] {
        eng.define_himo_in("t", c, ValueType::Number, 1000).unwrap();
    }
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng = if wal { Engine::concurrentize_with_oplog(eng, 256 << 20).unwrap() } else { Engine::concurrentize(eng) };
    if hist {
        #[cfg(feature = "column-history-bench")]
        eng.declare_history("t.a").unwrap();
        #[cfg(not(feature = "column-history-bench"))]
        panic!("hist needs --features column-history-bench");
    }
    let hids: Vec<u16> = ["t.a", "t.b", "t.c"].iter().map(|c| eng.himo_id(c).unwrap() as u16).collect();
    let rows: Vec<u64> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
    for (i, &e) in rows.iter().enumerate() {
        for &h in &hids {
            eng.tie_to_by_id(e, h, (i as u64 % 1000) as u32);
        }
    }
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let mut sum = 0u64;
    match op {
        "update" => {
            for _ in 0..n {
                let r = next();
                eng.tie_to_by_id(rows[(r % ROWS) as usize], hids[0], (r >> 40) as u32 % 1000);
            }
        }
        "read" => {
            for _ in 0..n {
                sum = sum.wrapping_add(eng.get_by_id(rows[(next() % ROWS) as usize], hids[0]).unwrap_or(0));
            }
        }
        "insert" => {
            for i in 0..n {
                let e = eng.entity_in("t").unwrap();
                for &h in &hids {
                    eng.tie_to_by_id(e, h, (i % 1000) as u32);
                }
            }
        }
        "delete" => {
            // 行を飛び飛びに (並びの先頭からでなく)
            for i in 0..n.min(ROWS) {
                eng.delete(rows[((i * 7919) % ROWS) as usize]);
            }
        }
        "pull" => {
            for _ in 0..n {
                sum += eng.pull_raw("t.a", (next() % 1000) as u32).len() as u64;
            }
        }
        _ => panic!("op: update | read | insert | delete | pull"),
    }
    std::hint::black_box(sum);
    drop(eng);
    let _ = std::fs::remove_dir_all(&dir);
}
