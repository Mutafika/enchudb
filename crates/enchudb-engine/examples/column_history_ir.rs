//! 宣言の無い DB の書き込み 1 回の命令数を数えるための小さな program (v0.38.0 でも build できる API だけ)。 cachegrind の下で回し、
//! 書き込みの回数 N と 2N の差で 1 回あたりの命令数を出す (作る・開く分を消す)。
//!
//! `column_history_ir <dir> <writes> [read]`。 行 1 万、 列 1 本 (値 0..1000)、 WAL 付き、 書き手 1 本。 `read` を付けると、 行に 1 回ずつ
//! 書いてから `get_by_id` を <writes> 回 (読み 1 回の命令数)。 `pull` を付けると、 行に 1 回ずつ書いてから値 1 つの行の束 (`pull_raw`、
//! 約 10 行) を <writes> 回。
use enchudb_engine::{Engine, ValueType};

fn main() {
    let dir = std::env::args().nth(1).unwrap_or_else(|| "/tmp/column_history_ir".into());
    let n: u64 = std::env::args().nth(2).and_then(|s| s.parse().ok()).unwrap_or(100_000);
    let _ = std::fs::remove_dir_all(&dir);
    let mut eng = Engine::create_with_capacity(&dir, 20_000).unwrap();
    eng.define_table("t", 10_016).unwrap();
    eng.define_himo_in("t", "v", ValueType::Number, 1000).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(eng, 64 << 20).unwrap();
    let rows: Vec<u64> = (0..10_000).map(|_| eng.entity_in("t").unwrap()).collect();
    let hid = eng.himo_id("t.v").unwrap() as u16;
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    if std::env::args().nth(3).is_some_and(|a| a == "pull") {
        for (i, &e) in rows.iter().enumerate() {
            eng.tie_to_by_id(e, hid, i as u32 % 1000);
        }
        let mut sum = 0usize;
        for _ in 0..n {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            sum += eng.pull_raw("t.v", (x % 1000) as u32).len();
        }
        std::hint::black_box(sum);
        drop(eng);
        let _ = std::fs::remove_dir_all(&dir);
        return;
    }
    if std::env::args().nth(3).is_some_and(|a| a == "read") {
        for (i, &e) in rows.iter().enumerate() {
            eng.tie_to_by_id(e, hid, i as u32 % 1000);
        }
        let mut sum = 0u64;
        for _ in 0..n {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            sum = sum.wrapping_add(eng.get_by_id(rows[(x % 10_000) as usize], hid).unwrap_or(0));
        }
        std::hint::black_box(sum);
        drop(eng);
        let _ = std::fs::remove_dir_all(&dir);
        return;
    }
    for _ in 0..n {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        eng.tie_to_by_id(rows[(x % 10_000) as usize], hid, (x >> 40) as u32 % 1000);
    }
    drop(eng);
    let _ = std::fs::remove_dir_all(&dir);
}
