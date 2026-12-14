//! 別の目のレビュー (#1092): 約束 「宣言の無い DB と sync しない DB は file も 0.41.1 と同じ」 の確かめ用に、 決まった操作で DB を作る。
//! `REVIEW_BYTES_DIR=<dir>` を付けた時だけ動く。 作った DB を `v0.41.1` の tag で作った物と byte で比べる
//! (時計に依る byte は同じ版を 2 回作って外す。 比べる script は #1092 のレビューの報告に書いた)。

use enchudb_engine::engine::Engine;
use enchudb_engine::transport::{InMemoryTransport, Transport, WireRecord};
use enchudb_engine::ValueType;
use enchudb_oplog::oplog::DecodedOp;
use enchudb_oplog::{make_eid, Hlc};
use enchudb_sync::Syncer;
use std::sync::Arc;

const CAP: usize = 4 * 1024 * 1024;

fn schema(path: &str, sync: bool) -> Engine {
    let _ = std::fs::remove_dir_all(path);
    let mut e = Engine::create_with_capacity(path, 4096).unwrap();
    e.define_table("notes", 64).unwrap();
    e.define_himo_in("notes", "note", ValueType::Number, 0).unwrap();
    e.define_himo_in("notes", "aux", ValueType::Number, 0).unwrap();
    if sync {
        e.enable_sync_tables().unwrap();
    }
    e
}

fn own_ops(eng: &Engine, round: u32) {
    let mut rows = Vec::new();
    for i in 0..40u32 {
        let Ok(r) = eng.entity_in("notes") else { break };
        eng.tie_to(r, "notes.note", round * 100 + i);
        eng.tie_to(r, "notes.aux", i % 7);
        eng.oplog_commit();
        rows.push(r);
    }
    for (i, &r) in rows.iter().enumerate() {
        if i % 3 == 0 {
            eng.delete(r);
        } else if i % 3 == 1 {
            eng.untie(r, "notes.aux");
        }
        eng.oplog_commit();
    }
}

#[test]
fn make_dbs() {
    let Ok(dir) = std::env::var("REVIEW_BYTES_DIR") else { return };
    std::fs::create_dir_all(&dir).unwrap();
    // (a) 宣言なし・sync なし
    // (b) 宣言なし・sync あり (他の peer の record を受ける、 削除・使い回し込み)
    // (c) sync しない宣言 (履歴あり)
    for kind in ["plain", "sync", "declared"] {
        let path = format!("{dir}/{kind}");
        let e = schema(&path, kind == "sync");
        let eng = Engine::concurrentize_with_oplog(e, CAP).unwrap();
        eng.set_peer_id(2);
        if kind == "declared" {
            assert_eq!(eng.declare_history("notes.note"), Ok(true));
        }
        let recv = |eng: &Arc<Engine>, round: u64| {
            if kind != "sync" {
                return;
            }
            let t: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
            let s = Syncer::new(eng.clone(), t.clone());
            let base = 2_000_000_000_000u64 + round * 1000;
            for a in [1u32, 3, 5] {
                let mut v = Vec::new();
                for k in 0..10u32 {
                    let w = make_eid(a, k + round as u32 * 16);
                    let at = |d: u64| Hlc { wall: base + d + k as u64 * 10, logical: 0, peer: a };
                    v.push(WireRecord::unsigned(at(0), a, DecodedOp::Tie { eid: w, himo_id: 0, value: (a * 10 + k) as u64 }));
                    v.push(WireRecord::unsigned(at(1), a, DecodedOp::Tie { eid: w, himo_id: 1, value: k as u64 }));
                    if k % 2 == 0 {
                        v.push(WireRecord::unsigned(at(2), a, DecodedOp::Delete { eid: w }));
                    }
                }
                t.publish(a, v);
                s.pull_once(a);
            }
        };
        recv(&eng, 0);
        own_ops(&eng, 1);
        eng.oplog_sync().unwrap();
        recv(&eng, 1);
        own_ops(&eng, 2);
        eng.oplog_sync().unwrap();
        drop(eng);
        // 開き直して、 もう少し書いて閉じる
        let eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
        eng.set_peer_id(2);
        recv(&eng, 2);
        own_ops(&eng, 3);
        eng.oplog_sync().unwrap();
        drop(eng);
    }
}
