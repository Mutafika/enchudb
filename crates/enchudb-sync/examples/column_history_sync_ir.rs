//! sync する DB の書き込み / 受信 / 読み 1 回の命令数を数えるための小さな program (宣言しない分は 0.40.0 でも build できる API だけ)。
//! cachegrind の下で回し、 回数 N と 2N の差で 1 回あたりの命令数を出す (作る・開く・埋める分を消す)。
//!
//! `column_history_sync_ir <dir> <n> <op> [hist]`
//!
//! - sync の表と WAL 付きの DB (peer 2)、 表 `t` に行 1 万 (書き手 1 の行を受けて作る)、 Number の列 3 本 (a, b, c)
//! - `hist`: 列 a に履歴を宣言する (0.40.0 の build では宣言が断られるので使わない)
//! - op: `write` (random な行の a を自分で書き換え)、 `read` (`get_by_id`)、 `recv` (書き手 1 の新しい書き込み = LWW で勝つ、
//!   1000 件ずつの pull)、 `lose` (書き手 3 の、 今の値より古い書き込み = LWW で負ける。 履歴では最新の 1 つ前に入る)、
//!   `lose_deep` (同じく、 行ごとに 8 つ前に入る)、 `at` (行ごとに 1 つ `lose` を受けた後の、 時点 t の 1 行の読み)、 `late` (書き手 1 が
//!   行を全部消した後に届く、 書き手 3 の削除より前の時刻の書き込み = 履歴では消えた行の削除の前に入る)、 `fold` (主キーのある表 `p`
//!   で、 書き手 1 の行と同じ名前の行を書き手 3 が値を先に書いて作る = 受け手は別の行を払い出してから名前で畳む。 1 回 = 書き手 1 の
//!   行を作る 2 件 + 書き手 3 の 2 件 + 畳み 1 回)
//! - `hist` は列 `p.v` にも宣言する
//! - 削除と使い回し (1 万行の後に、 書き手 4 の行を n 行受けてから): `mk` (n 行を受けるだけ = 下の差し引きの元)、 `del` (n 行を書き手 1
//!   が消す: 宣言した列 a に値のある行)、 `mk_nv` / `del_nv` (同じく、 行は宣言しない列 b だけ = 削除が届いた時に宣言した列に値が
//!   無い)、 `del2_nv` (`del_nv` の後に書き手 5 が別に消す = 2 人目の削除)、 `reuse` (`del` の後に自分の行を n 行作る = 消えた行の場所を
//!   使い回す。 表の枠は 1 万 + n 行)。 1 回あたりは差し引きで出す (`del` − `mk` など、 `sync_ir.sh`)
//! - `flush`: 自分の書き込み 1 件 + 本体の書き出し (`oplog_sync`) を n 回 (宣言した DB の書き出しは、 消えた行の表と削除の時刻の表を見る)。
//!   `FLUSH_PEERS=k` で書き手を k 人に (書き手 10.. の行を 1 行ずつ足す)、 `FLUSH_TOUCH=all` で書き出しごとに k 人の行に 1 件ずつ書く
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
    // 削除と使い回しの op は表の枠を 1 万 + n 行に (使い回しは表が枯れた時)
    let extra = matches!(op.as_str(), "mk" | "del" | "mk_nv" | "del_nv" | "del2_nv" | "reuse");
    let cap = if extra { ROWS + n as u32 } else { ROWS * 2 + 1024 };
    let mut eng = Engine::create_with_capacity(&dir, cap * 4).unwrap();
    eng.define_table("t", cap).unwrap();
    for c in ["a", "b", "c"] {
        eng.define_himo_in("t", c, ValueType::Number, 1000).unwrap();
    }
    eng.define_table("p", cap).unwrap();
    for c in ["k", "v"] {
        eng.define_himo_in("p", c, ValueType::Number, 0).unwrap();
    }
    let pk = eng.himo_id("p.k").unwrap() as u16;
    eng.set_table_pk("p", pk).unwrap();
    eng.enable_sync_tables().unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(eng, 256 << 20).unwrap();
    eng.set_peer_id(2);
    if hist {
        eng.declare_history("t.a").unwrap();
        eng.declare_history("p.v").unwrap();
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
    // RECV_PEERS=k (既定 1): 書き手 1 の行より先に、 書き手 10.. の k − 1 人の行を 1 行ずつ受けておく (宣言した列の棚が k 本、 測る書き手 1 の
    // 棚は最後に足した棚 = 書き手の表を引く値段の大きい側)
    let recv_peers: u32 = std::env::var("RECV_PEERS").ok().and_then(|v| v.parse().ok()).unwrap_or(1).max(1);
    for p in 1..recv_peers {
        deliver(vec![tie(hlc(t0, 9 + p), enchudb_oplog::make_eid(9 + p, 0), hids[0], 1)]);
    }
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
        "late" => {
            // 書き手 3 の書き込みの時刻は (t1, t1 + n]、 書き手 1 はその後の時刻で行を全部消す。 書き手 3 の書き込みは消えた行宛て
            // (cell は捨てる。 宣言した列の履歴は削除の前に入れる)
            let t3_from = t1;
            t1 += n + 1000;
            let dels: Vec<WireRecord> = (0..u64::from(ROWS))
                .map(|i| {
                    t1 += 1;
                    WireRecord::unsigned(hlc(t1, 1), 1, DecodedOp::Delete { eid: world(i) })
                })
                .collect();
            deliver(dels);
            let late: Vec<WireRecord> = (0..n).map(|k| tie(hlc(t3_from + 1 + k, 3), world(rng.next()), hids[0], 500 + k % 400)).collect();
            deliver(late);
        }
        "fold" => {
            let (pk, pv) = (eng.himo_id("p.k").unwrap() as u16, eng.himo_id("p.v").unwrap() as u16);
            // 書き手 1 の行 (名前 i, 値) を先に、 書き手 3 は値を先に書いてから同じ名前 (受け手は 3 の行を払い出してから畳む)
            let mut a = Vec::new();
            let mut c = Vec::new();
            for i in 0..n {
                let w1 = enchudb_oplog::make_eid(1, (1 << 20) + i as u32);
                let w3 = enchudb_oplog::make_eid(3, i as u32);
                t1 += 1;
                a.push(tie(hlc(t1, 1), w1, pk, i));
                t1 += 1;
                a.push(tie(hlc(t1, 1), w1, pv, i % 1000));
                t1 += 1;
                c.push(tie(hlc(t1, 3), w3, pv, i % 1000 + 1));
                t1 += 1;
                c.push(tie(hlc(t1, 3), w3, pk, i));
            }
            deliver(a);
            // 名前を書く record が値の record と同じ pull に入ると、 束ねは払い出す前に済む: 値と名前を別の pull で
            let (vals, names): (Vec<WireRecord>, Vec<WireRecord>) = c.into_iter().partition(|r| matches!(r.op, DecodedOp::Tie { himo_id, .. } if himo_id == pv));
            deliver(vals);
            deliver(names);
        }
        "mk" | "del" | "mk_nv" | "del_nv" | "del2_nv" | "reuse" => {
            let nv = op.ends_with("_nv");
            let w4 = |i: u64| enchudb_oplog::make_eid(4, i as u32);
            let col = if nv { hids[1] } else { hids[0] };
            let mk: Vec<WireRecord> = (0..n)
                .map(|i| {
                    t1 += 1;
                    tie(hlc(t1, 4), w4(i), col, i % 1000)
                })
                .collect();
            deliver(mk);
            if op != "mk" && op != "mk_nv" {
                let dels: Vec<WireRecord> = (0..n)
                    .map(|i| {
                        t1 += 1;
                        WireRecord::unsigned(hlc(t1, 1), 1, DecodedOp::Delete { eid: w4(i) })
                    })
                    .collect();
                deliver(dels);
            }
            if op == "del2_nv" {
                let dels: Vec<WireRecord> = (0..n)
                    .map(|i| {
                        t1 += 1;
                        WireRecord::unsigned(hlc(t1, 5), 5, DecodedOp::Delete { eid: w4(i) })
                    })
                    .collect();
                deliver(dels);
            }
            if op == "reuse" {
                for i in 0..n {
                    let r = eng.entity_in("t").unwrap();
                    eng.tie_to_by_id(r, hids[1], (i % 1000) as u32);
                }
                eng.oplog_commit();
            }
        }
        "flush" => {
            // FLUSH_PEERS=k (既定 1): 書き手 1 の行に加えて、 書き手 10.. の k − 1 人の行を 1 行ずつ受けておく (宣言した列の棚が k 本)。
            // FLUSH_TOUCH=all なら書き出しごとに k 人の行に 1 件ずつ書く (全部の棚を触る)、 でなければ書き手 1 の行に 1 件
            let peers: u32 = std::env::var("FLUSH_PEERS").ok().and_then(|v| v.parse().ok()).unwrap_or(1).max(1);
            let all = std::env::var("FLUSH_TOUCH").is_ok_and(|v| v == "all");
            let mut extra = Vec::new();
            for p in 1..peers {
                let w = enchudb_oplog::make_eid(9 + p, 0);
                deliver(vec![tie(hlc(t1 + 1, 9 + p), w, hids[0], 1)]);
                extra.push(eng.resolve_remote_eid_existing(w).unwrap());
            }
            for i in 0..n {
                eng.tie_to_by_id(rows[(rng.next() % u64::from(ROWS)) as usize], hids[0], (i % 1000) as u32);
                if all {
                    for &r in &extra {
                        eng.tie_to_by_id(r, hids[0], (i % 1000) as u32);
                    }
                }
                eng.oplog_commit();
                eng.oplog_sync().unwrap();
            }
        }
        "write_own" | "at_own" => {
            // 自分の行 1 万 (自分で作って a を書く)。 write_own = 自分の行の a の書き換え、 at_own = 自分の行の時点 t の 1 行
            let own: Vec<u64> = (0..ROWS)
                .map(|i| {
                    let r = eng.entity_in("t").unwrap();
                    eng.tie_to_by_id(r, hids[0], i % 1000);
                    r
                })
                .collect();
            eng.oplog_commit();
            let t = enchudb_engine::history::pack(hlc(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64 + 1, 0));
            for _ in 0..n {
                let r = rng.next();
                let e = own[(r % u64::from(ROWS)) as usize];
                if op == "write_own" {
                    eng.tie_to_by_id(e, hids[0], (r >> 40) as u32 % 1000);
                } else if hist {
                    sum = sum.wrapping_add(eng.value_at(e, "t.a", t).unwrap().value.unwrap_or(0));
                }
            }
        }
        "at_gone" => {
            // 書き手 1 が行を全部消した後の、 消えた行の削除より前の時点 t の 1 行 (行は `history_row_of` で引く)
            let t = enchudb_engine::history::pack(hlc(t1, 0));
            let dels: Vec<WireRecord> = (0..u64::from(ROWS))
                .map(|i| {
                    t1 += 1;
                    WireRecord::unsigned(hlc(t1, 1), 1, DecodedOp::Delete { eid: world(i) })
                })
                .collect();
            deliver(dels);
            if hist {
                let gone: Vec<u64> = (0..u64::from(ROWS)).map(|i| eng.history_row_of(world(i)).unwrap()).collect();
                for _ in 0..n {
                    let e = gone[(rng.next() % u64::from(ROWS)) as usize];
                    sum = sum.wrapping_add(eng.value_at(e, "t.a", t).unwrap().value.unwrap_or(0));
                }
            }
        }
        "pull" => {
            // 書き手 1 が 1000 行の a を 7777 にした後の、 時点 t に 7777 だった行 (束 1000) の 1 回
            let ups: Vec<WireRecord> = (0..1000u64)
                .map(|i| {
                    t1 += 1;
                    tie(hlc(t1, 1), world(i * 7), hids[0], 7777)
                })
                .collect();
            deliver(ups);
            let t = enchudb_engine::history::pack(hlc(t1, 0));
            if hist {
                for _ in 0..n {
                    sum = sum.wrapping_add(eng.pull_at("t.a", 7777, t).unwrap().len() as u64);
                }
                assert_eq!(eng.pull_at("t.a", 7777, t).unwrap().len(), 1000);
            }
        }
        other => panic!("unknown op {other}"),
    }
    std::hint::black_box(sum);
    drop(syncer);
    drop(eng);
    let _ = std::fs::remove_dir_all(&dir);
}
