//! 列の履歴を宣言した sync する DB で、 他の peer の行を初めて受けた時に作る書き手の棚 (`hist/lane-PPPPPPPP/`) の dir を、 その棚の
//! entry を書き出す前に fsync する。 届かないと、 entry を書き出して WAL の checkpoint が進んだ後の電源断で、 dir の項目が戻る file
//! system では棚ごと失う (WAL の再生も足し直さない)。
//!
//! dir の項目の戻りは crashsim の像では作れないので、 I/O の点 (`enchudb_oplog::io_point`) を通った順で確かめる
//! (`prev_seg_dir_sync_order` と同じ形): 棚を作る受信の中で `hist.lane_dir_sync` を 3 回 (棚の中の `hist/`・棚・本体の `hist/`) 通り、
//! その後の本体の書き出し (棚の entry の区間を書き出す) では通らない。 点の記録 (`ENCHU_FAULT_TRACE`) は process に 1 つなので、
//! この file の試験は 1 本だけ。

#![cfg(all(feature = "crashsim", unix))]

use enchudb_engine::transport::{InMemoryTransport, Transport, WireRecord};
use enchudb_engine::{Engine, ValueType};
use enchudb_oplog::oplog::DecodedOp;
use enchudb_oplog::Hlc;
use enchudb_sync::Syncer;
use std::sync::Arc;

#[test]
fn a_new_shelf_dir_is_synced_before_its_entries_are_written_out() {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let root = std::env::temp_dir().join(format!("enchudb-colhist-lanedir-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let trace = root.join("trace");
    // 点の記録は最初の点で読まれるので、 engine を作る前に置く
    // SAFETY: この test binary の試験は 1 本で、 env を読む thread はまだ無い
    unsafe { std::env::set_var("ENCHU_FAULT_TRACE", &trace) };
    let db = root.join("db");
    let mut e = Engine::create_with_capacity(db.to_str().unwrap(), 1024).unwrap();
    e.define_table("notes", 16).unwrap();
    e.define_himo_in("notes", "note", ValueType::Number, 0).unwrap();
    e.enable_sync_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(e, 4 << 20).unwrap();
    eng.set_peer_id(2);
    assert_eq!(eng.declare_history("notes.note"), Ok(true));
    let hid = eng.himo_id("notes.note").unwrap() as u16;
    eng.oplog_sync().unwrap();
    let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let syncer = Syncer::new(eng.clone(), transport.clone());
    let read = || -> Vec<String> {
        std::fs::read_to_string(&trace)
            .unwrap_or_default()
            .lines()
            .map(|l| l.split('\t').nth(1).unwrap_or_default().to_string())
            .collect()
    };
    let lane = db.join("hist").join("lane-00000001");
    assert!(!lane.exists(), "前提: 書き手 1 の棚はまだ無い");
    let (made, written) = {
        let _hold = eng.hold_consumer();
        let start = read().len();
        let wall = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64 + 5_000;
        let at = Hlc { wall, logical: 0, peer: 1 };
        transport.publish(1, vec![WireRecord::unsigned(at, 1, DecodedOp::Tie { eid: enchudb_oplog::make_eid(1, 0), himo_id: hid, value: 7 })]);
        syncer.pull_once(1);
        assert!(lane.exists(), "前提: 受けた行の書き手の棚を作った");
        let made = read()[start..].to_vec();
        let mid = read().len();
        eng.oplog_sync().unwrap();
        (made, read()[mid..].to_vec())
    };
    drop(syncer);
    drop(eng);
    let _ = std::fs::remove_dir_all(&root);
    let syncs = made.iter().filter(|s| *s == "hist.lane_dir_sync").count();
    assert_eq!(syncs, 3, "棚を作った受信の中で棚の dir (中の hist/・棚・本体の hist/) を fsync していない: {made:?}");
    assert!(written.iter().any(|s| s == "segment.msync"), "前提: その後の本体の書き出しが棚の entry を書き出した: {written:?}");
    assert!(!written.iter().any(|s| s == "hist.lane_dir_sync"), "棚の dir の fsync を書き出しまで遅らせた: {written:?}");
}
