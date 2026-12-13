//! 0.41.1 で作った、 列の履歴を宣言した sync する DB (`tests/fixtures/column_history_041.tgz`、 `examples/column_history_fixture.rs` の
//! `make` を 0.41.1 の tag で組んで作った) をこの版で開く: 他の peer の行の entry を場所の配列から書き手の棚へ移し、 全部の行の時点の
//! 値・版の並び・値ごとの時点の行集合が、 0.41.1 で開いた時の答え (`*.answers`) と同じ。 移した後は v18 (0.41.x は開かない)。
//!
//! - `plain`: 宣言より前に届いた行 (宣言の時の値)・場所の 2 回の使い回し (場所の前の住人の記録は自分の行で、 前の前の住人は消えた行の
//!   表 `gone.log` だけが引く)・削除より前の遅れた書き込み・2 人の削除 (`dels.log`、 削除の時刻が `dels.log` にだけ在る行 E も)・
//!   値の無いまま消えた行・LWW で負けた書き込み・自分の行
//! - `trim`: 同じ形を区間 16 件で宣言し、 確定の線を置いて古い履歴を捨てた DB (土台 `hist/NNNN.base` を持つ)。
//!   0.41.1 は線が削除を越えた後に忘れた消えた行を引けない (`history_row_of`
//!   が None): その行の答えは比べない (棚の形では世界番号で引ける)。 行集合の、 消えた他の peer の行は世界番号で返る (番号の約束)

#![cfg(unix)]

#[path = "../examples/column_history_fixture.rs"]
#[allow(dead_code)]
mod fixture;

fn unpack(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("enchudb-colhist-041-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let tgz = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/column_history_041.tgz");
    let st = std::process::Command::new("tar").arg("xzf").arg(&tgz).arg("-C").arg(&dir).status().expect("tar");
    assert!(st.success(), "fixture を展開できない");
    dir
}

fn version(db: &std::path::Path) -> u32 {
    let b = std::fs::read(db.join("header.seg")).unwrap();
    u32::from_le_bytes(b[4..8].try_into().unwrap())
}

#[test]
fn a_041_sync_db_moves_to_the_shelves_and_answers_the_same() {
    let dir = unpack("plain");
    for name in ["plain", "trim"] {
        let db = dir.join(name);
        assert_eq!(version(&db), 17, "前提: 0.41 の sync する DB の版");
        assert!(db.join("hist/gone.log").exists() || name == "trim", "前提: 0.41 の消えた行の表");
        let (n, bad, renamed) = fixture::check(db.to_str().unwrap());
        assert!(n > 2000, "{name}: 比べた数 {n}");
        assert_eq!(bad, 0, "{name}: 移した後の答えが 0.41.1 と違う");
        if name == "plain" {
            assert_eq!(renamed, 0);
        }
        assert!(db.join("hist/lane-00000001").exists(), "{name}: 棚へ移していない");
        assert!(!db.join("hist/gone.log").exists() && !db.join("hist/dels.log").exists(), "{name}: 0.41 の表が残った");
        assert_eq!(version(&db), 18, "{name}: 移した後は v18");
        // 2 回目に開く (移し終えた DB): 同じ答え
        let (_, bad, _) = fixture::check(db.to_str().unwrap());
        assert_eq!(bad, 0, "{name}: 移した後に開き直した答えが違う");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// 移した後に、 2 人に消された行 E (宣言した列に値の無いまま書き手 1 が t31、 書き手 5 が t36 に消した。 0.41 は削除の時刻を
/// `hist/dels.log` にだけ持つ) へ、 2 つの削除の間の時刻 (t33) の書き込みが届く: 一番古い削除より後なので履歴に入らない (先に値の
/// あった peer は入れない = 削除優先)。 一番古い削除より前 (t30) の書き込みは入る。 移す時に `dels.log` の削除を棚の削除の entry に
/// しないと、 新しい方の削除 (行の削除の版数) より前として消えた行の鎖に入った。
#[test]
fn a_write_between_two_deletes_after_the_move_stays_out() {
    use enchudb_engine::history::pack;
    use enchudb_engine::transport::{InMemoryTransport, Transport, WireRecord};
    use enchudb_oplog::oplog::DecodedOp;
    use enchudb_oplog::Hlc;
    use std::sync::Arc;
    let dir = unpack("dels");
    let db = dir.join("plain");
    assert!(db.join("hist/dels.log").exists(), "前提: 0.41 の削除の時刻の表");
    let text = std::fs::read_to_string(dir.join("plain.answers")).unwrap();
    let base: u64 = text.lines().next().unwrap().strip_prefix("base ").unwrap().parse().unwrap();
    let e = enchudb_oplog::make_eid(1, 3);
    let eng = enchudb_engine::Engine::open_concurrent_with_oplog(db.to_str().unwrap(), 16 * 1024 * 1024).unwrap();
    eng.set_peer_id(2);
    let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let syncer = enchudb_sync::Syncer::new(eng.clone(), transport.clone());
    let note = eng.himo_id("notes.note").unwrap() as u16;
    let at = |wall: u64| Hlc { wall, logical: 0, peer: 7 };
    transport.publish(
        7,
        vec![
            WireRecord::unsigned(at(base + 30), 7, DecodedOp::Tie { eid: e, himo_id: note, value: 41 }),
            WireRecord::unsigned(at(base + 33), 7, DecodedOp::Tie { eid: e, himo_id: note, value: 42 }),
        ],
    );
    syncer.pull_once(7);
    let row = eng.history_row_of(e).expect("E を引けない");
    let t = |dt: u64| pack(Hlc { wall: base + dt, logical: 0, peer: 0 });
    let vs = eng.history(row, "notes.note").unwrap();
    assert_eq!(eng.value_at(row, "notes.note", t(30)).unwrap().value, Some(41), "一番古い削除より前の書き込みが入らない: {vs:?}");
    for dt in [31, 32, 33, 34, 35, 36, 40] {
        assert_eq!(eng.value_at(row, "notes.note", t(dt)).unwrap().value, None, "+{dt}: 2 つの削除の間の書き込みが入った: {vs:?}");
    }
    assert!(vs.iter().all(|c| c.value != Some(42)), "2 つの削除の間の書き込みが入った: {vs:?}");
    drop(syncer);
    drop(eng);
    let _ = std::fs::remove_dir_all(&dir);
}
