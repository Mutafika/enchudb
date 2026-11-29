//! 宣言の無い DB の書き込み 1 回の命令数を数えるための小さな program (v0.38.0 でも build できる API だけ)。 cachegrind の下で回し、
//! 書き込みの回数 N と 2N の差で 1 回あたりの命令数を出す (作る・開く分を消す)。
//!
//! `spin_w_ir <dir> <writes>`。 行 1 万、 列 1 本 (値 0..1000)、 WAL 付き、 書き手 1 本。
use enchudb_engine::{Engine, ValueType};

fn main() {
    let dir = std::env::args().nth(1).unwrap_or_else(|| "/tmp/spin_w_ir".into());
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
    for _ in 0..n {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        eng.tie_to_by_id(rows[(x % 10_000) as usize], hid, (x >> 40) as u32 % 1000);
    }
    drop(eng);
    let _ = std::fs::remove_dir_all(&dir);
}
