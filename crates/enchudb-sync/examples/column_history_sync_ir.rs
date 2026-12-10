//! sync する DB の書き込み / 受信 / 読み 1 回の命令数を数えるための小さな program (宣言しない分は 0.40.0 でも build できる API だけ)。
//! cachegrind の下で回し、 回数 N と 2N の差で 1 回あたりの命令数を出す (作る・開く・埋める分を消す)。
//!
//! `column_history_sync_ir <dir> <n> <op> [hist]`
//!
//! - sync の表と WAL 付きの DB (peer 2)、 表 `t` に行 1 万 (書き手 1 の行を受けて作る)、 Number の列 3 本 (a, b, c)
//! - `hist`: 列 a に履歴を宣言する (0.40.0 の build では宣言が断られるので使わない)
//! - op: `write` (random な行の a を自分で書き換え)、 `read` (`get_by_id`)、 `recv` (書き手 1 の新しい書き込み = LWW で勝つ、
//!   1000 件ずつの pull)、 `lose` (書き手 3 の、 今の値より古い書き込み = LWW で負ける。 履歴では最新の 1 つ前に入る)、
//!   `lose_deep` (同じく、 行ごとに 8 つ前に入る)、 `at` (行ごとに 1 つ `lose` を受けた後の、 時点 t の 1 行の読み)
use std::sync::Arc;

use enchudb_engine::transport::{InMemoryTransport, Transport, WireRecord};
use enchudb_engine::{Engine, ValueType};
use enchudb_oplog::oplog::DecodedOp;
use enchudb_oplog::{Hlc, PeerId};
use enchudb_sync::Syncer;

const ROWS: u32 = 10_000;
const BATCH: usize = 1000;

fn hlc(wall: u64, peer: PeerId) -> Hlc {
    Hlc { wall, logical: 0, peer }
}

fn tie(at: Hlc, eid: u64, himo_id: u16, value: u64) -> WireRecord {
    WireRecord::unsigned(at, at.peer, DecodedOp::Tie { eid, himo_id, value })
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let dir = a.get(1).cloned().unwrap_or_else(|| "/tmp/column_history_sync_ir".into());
    let n: u64 = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(10_000);
    let op = a.get(3).map_or("write", |s| s.as_str()).to_string();
    let hist = a.get(4).is_some_and(|s| s == "hist");
    let _ = std::fs::remove_dir_all(&dir);
    let cap = ROWS * 2 + 1024;
    let mut eng = Engine::create_with_capacity(&dir, cap * 4).unwrap();
    eng.define_table("t", cap).unwrap();
    for c in ["a", "b", "c"] {
        eng.define_himo_in("t", c, ValueType::Number, 1000).unwrap();
    }
    eng.enable_sync_tables().unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(eng, 256 << 20).unwrap();
    eng.set_peer_id(2);
    if hist {
        eng.declare_history("t.a").unwrap();
    }
    let hids: Vec<u16> = ["t.a", "t.b", "t.c"].iter().map(|c| eng.himo_id(c).unwrap() as u16).collect();
    let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let syncer = Syncer::new(eng.clone(), transport.clone());
    let deliver = |recs: Vec<WireRecord>| {
        for chunk in recs.chunks(BATCH) {
            let author = chunk[0].author_peer;
            transport.publish(author, chunk.to_vec());
            syncer.pull_once(author);
        }
    };
    let world = |i: u64| enchudb_oplog::make_eid(1, (i % u64::from(ROWS)) as u32);
    // 時刻は未来の ms から (宣言の始まりより後)。 書き手ごとに HLC の昇順。 書き手 1 の行を受ける (3 本の列): 時刻 t0 ..
    let t0 = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64 + 60_000;
    let mut t1 = t0;
    let mut recs = Vec::new();
    for i in 0..u64::from(ROWS) {
        for &h in &hids {
            t1 += 1;
            recs.push(tie(hlc(t1, 1), world(i), h, i % 1000));
        }
    }
    deliver(recs);
    let rows: Vec<u64> = (0..ROWS).map(|i| eng.resolve_remote_eid_existing(world(u64::from(i))).unwrap()).collect();
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut sum = 0u64;
    match op.as_str() {
        "write" => {
            for _ in 0..n {
                let r = rng.next();
                eng.tie_to_by_id(rows[(r % u64::from(ROWS)) as usize], hids[0], (r >> 40) as u32 % 1000);
            }
        }
        "read" => {
            for _ in 0..n {
                sum = sum.wrapping_add(eng.get_by_id(rows[(rng.next() % u64::from(ROWS)) as usize], hids[0]).unwrap_or(0));
            }
        }
        "recv" => {
            let mut recs = Vec::with_capacity(n as usize);
            for _ in 0..n {
                let r = rng.next();
                t1 += 1;
                recs.push(tie(hlc(t1, 1), world(r), hids[0], (r >> 40) % 1000));
            }
            deliver(recs);
        }
        "lose" | "lose_deep" | "at" => {
            // 書き手 3 の古い書き込みの時刻は (t1, t1 + n + 1]。 書き手 1 は各行にその後の時刻で 1 回 (lose / at) か 8 回 (lose_deep)
            // 書き直してある = 書き手 3 の書き込みは全部負けて、 履歴では最新の 1 つ前 / 8 つ前に入る
            let depth = if op == "lose_deep" { 8 } else { 1 };
            let t3_from = t1;
            t1 += n + 1000;
            let mut newer = Vec::new();
            for _ in 0..depth {
                for i in 0..u64::from(ROWS) {
                    t1 += 1;
                    newer.push(tie(hlc(t1, 1), world(i), hids[0], i % 1000 + 1));
                }
            }
            deliver(newer);
            let m = if op == "at" { u64::from(ROWS) } else { n };
            let late: Vec<WireRecord> = (0..m).map(|k| tie(hlc(t3_from + 1 + k, 3), world(rng.next()), hids[0], 500 + k % 400)).collect();
            deliver(late);
            if op == "at" && hist {
                // 書き手 3 の書き込みの間の時点
                let t = enchudb_engine::history::pack(hlc(t3_from + m / 2, 0));
                for _ in 0..n {
                    let e = rows[(rng.next() % u64::from(ROWS)) as usize];
                    sum = sum.wrapping_add(eng.value_at(e, "t.a", t).unwrap().value.unwrap_or(0));
                }
            }
        }
        other => panic!("unknown op {other}"),
    }
    std::hint::black_box(sum);
    drop(syncer);
    drop(eng);
    let _ = std::fs::remove_dir_all(&dir);
}
