//! Local history points use the original row IDs and the selected columns' own clocks.
use enchudb_schema::{Database, HistoryPoint, HistoryPointError, TemporalError, Value};
use std::sync::Arc;

const WAL: usize = 8 << 20;
struct DbDir(String);
impl Drop for DbDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn create(tag: &str, wal: bool) -> (DbDir, Arc<Database>) {
    let dir = std::env::temp_dir().join(format!(
        "enchu-point-{}-{tag}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let dir = DbDir(dir.to_string_lossy().into_owned());
    let mut db = Database::create_with_capacity(&dir.0, 4096).unwrap();
    db.table("item")
        .number("id")
        .number("qty")
        .tag("state")
        .leaf("name")
        .number("other")
        .primary_key("id")
        .with_capacity(32)
        .history("id")
        .history("qty")
        .history("state")
        .history("name")
        .build()
        .unwrap();
    (
        dir,
        if wal {
            db.finish_with_oplog(WAL).unwrap()
        } else {
            Arc::new(db)
        },
    )
}

fn mismatch(e: TemporalError) {
    assert!(
        matches!(e, TemporalError::Point(HistoryPointError::Mismatch)),
        "{e}"
    );
}

#[test]
fn empty_changes_deletion_reuse_and_restart() {
    for wal in [false, true] {
        let (dir, db) = create("versions", wal);
        let t = db.get_table("item").unwrap();
        let cols = ["qty", "id", "name", "state"];
        let empty = t.history_point(&cols).unwrap();
        let first = t
            .insert()
            .set("id", 7)
            .set("name", "大阪")
            .set("qty", 10)
            .set("state", "in")
            .commit()
            .unwrap();
        let a = t.history_point(&cols).unwrap();
        t.history_now_ms("qty").unwrap();
        assert_eq!(a, t.history_point(&["name", "id", "qty", "state"]).unwrap());
        t.entity(first).set("state", "out").commit().unwrap();
        let b = t.history_point(&cols).unwrap();
        t.entity(first)
            .set("qty", 0)
            .set("name", "東京")
            .commit()
            .unwrap();
        let c = t.history_point(&cols).unwrap();
        t.entity(first).delete().unwrap();
        let gone = t.history_point(&cols).unwrap();
        let second = t
            .insert()
            .set("id", 7)
            .set("name", "京都")
            .set("qty", 50)
            .set("state", "in")
            .commit()
            .unwrap();
        assert_ne!(first, second);
        let points = [empty, a, b, c, gone, t.history_point(&cols).unwrap()];
        let saved = HistoryPoint::encode_series(&points).unwrap();
        assert!(saved.len() < points.iter().map(|p| p.to_bytes().len()).sum::<usize>());
        let check = |db: &Database| {
            let t = db.get_table("item").unwrap();
            let decoded = HistoryPoint::decode_series(&saved).unwrap();
            assert_eq!(points.as_slice(), decoded);
            for (i, p) in decoded.iter().enumerate() {
                let at = t.at_history_point(p);
                let ids = at.where_eq("id", 7).unwrap();
                let status = at.get_with_status(first, "name").unwrap();
                assert_eq!(status.value, at.get(first, "name").unwrap());
                assert!(!status.uncertain);
                if i == 0 || i == 4 {
                    assert!(ids.is_empty());
                    assert_eq!(at.get_many(first, &cols).unwrap(), vec![None; 4]);
                    continue;
                }
                let (name, qty, state) = [
                    ("大阪", 10, "in"),
                    ("大阪", 10, "out"),
                    ("東京", 0, "out"),
                    ("京都", 50, "in"),
                ][if i == 5 { 3 } else { i - 1 }];
                let row = if i == 5 { second } else { first };
                assert_eq!(ids, [row]);
                assert_eq!(
                    at.get_many(row, &cols).unwrap(),
                    vec![
                        Some(Value::Number(qty)),
                        Some(Value::Number(7)),
                        Some(Value::Text(name.into())),
                        Some(Value::Text(state.into()))
                    ]
                );
                assert_eq!(at.where_eq("name", name).unwrap(), [row]);
                assert_eq!(at.count_eq("state", state).unwrap(), 1);
                assert_eq!(at.count_eq("state", "never").unwrap(), 0);
                assert_eq!(
                    at.get(if row == first { second } else { first }, "id")
                        .unwrap(),
                    None
                );
            }
        };
        check(&db);
        if wal {
            db.engine().oplog_sync().unwrap();
        } else {
            db.engine().flush_clean().unwrap();
        }
        drop(db);
        let ro = Database::open_readonly(&dir.0).unwrap();
        check(&ro);
        assert!(matches!(
            ro.get_table("item").unwrap().history_point(&cols),
            Err(TemporalError::Point(HistoryPointError::Unsupported))
        ));
        drop(ro);
        // Switch the clock source and write again.
        let reopened = if wal {
            Arc::new(Database::open(&dir.0).unwrap())
        } else {
            Database::open_with_oplog(&dir.0, WAL).unwrap()
        };
        reopened
            .get_table("item")
            .unwrap()
            .entity(second)
            .set("state", "out")
            .set("qty", 4)
            .commit()
            .unwrap();
        check(&reopened);
    }
}

#[test]
fn reject_other_databases_columns_declarations_and_bad_bytes() {
    let (_d, db) = create("first", false);
    let (_other, other) = create("second", false);
    let t = db.get_table("item").unwrap();
    assert!(t.history_point(&[]).is_err());
    assert!(t.history_point(&["id", "id"]).is_err());
    assert!(
        matches!(t.history_point(&["qty", "other"]), Err(TemporalError::NoHistory(c)) if c == "other")
    );
    assert!(t.history_point(&["unknown"]).is_err());
    let p = t.history_point(&["qty", "state"]).unwrap();
    let row = t.insert().set("id", 1).set("qty", 3).commit().unwrap();
    mismatch(t.at_history_point(&p).get(row, "id").unwrap_err());
    mismatch(
        t.at_history_point(&p)
            .where_eq("name", "unknown")
            .unwrap_err(),
    );
    mismatch(
        t.at_history_point(&p)
            .count_eq("name", "unknown")
            .unwrap_err(),
    );
    let u = other.get_table("item").unwrap();
    let _other_point = u.history_point(&["qty", "state"]).unwrap();
    mismatch(u.at_history_point(&p).get(row, "qty").unwrap_err());
    mismatch(
        u.at_history_point(&p)
            .where_eq("state", "unknown")
            .unwrap_err(),
    );
    db.engine().drop_history("item.qty").unwrap();
    db.engine().declare_history("item.qty").unwrap();
    let _new = t.history_point(&["qty", "state"]).unwrap();
    mismatch(t.at_history_point(&p).get(row, "qty").unwrap_err());
    assert_eq!(t.at_history_point(&p).get(row, "state").unwrap(), None);
    let raw = p.to_bytes();
    assert_eq!(HistoryPoint::from_bytes(&raw).unwrap(), p);
    for i in 0..raw.len() {
        assert_eq!(
            HistoryPoint::from_bytes(&raw[..i]),
            Err(HistoryPointError::Invalid)
        );
        let mut bad = raw.clone();
        bad[i] ^= 1;
        assert_eq!(
            HistoryPoint::from_bytes(&bad),
            Err(HistoryPointError::Invalid)
        );
    }
    let mut extra = raw;
    extra.push(0);
    assert_eq!(
        HistoryPoint::from_bytes(&extra),
        Err(HistoryPointError::Invalid)
    );
}
