//! 既存行への update と upsert。途中の列で断るときの値、購読、再 open、同じ行への条件付き更新。
use enchudb_engine::{FaultKind, TieRejected};
use enchudb_schema::{Database, SchemaError, Value};
use std::sync::Arc;

struct Scratch(String);
impl Scratch {
    fn new(label: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "enchu-review-{}-{label}-{}",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        std::fs::create_dir(&p).unwrap();
        Self(p.to_str().unwrap().to_string())
    }
    fn path(&self) -> String {
        format!("{}/db", self.0)
    }
    fn start(&self, wal: bool) -> Arc<Database> {
        let mut db = Database::create_growable_with_capacity(&self.path(), 1 << 20).unwrap();
        db.table("cards")
            .tag("id")
            .tag("status")
            .leaf("text")
            .leaf("memo")
            .number("attempt")
            .primary_key("id")
            .build()
            .unwrap();
        if wal {
            db.finish_with_oplog(8 << 20).unwrap()
        } else {
            drop(db);
            self.open(false)
        }
    }
    fn open(&self, wal: bool) -> Arc<Database> {
        if wal {
            Database::open_with_oplog(&self.path(), 8 << 20).unwrap()
        } else {
            Arc::new(Database::open(&self.path()).unwrap())
        }
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn rejected_edit(wal: bool, col: &str, initial: &str, new: &str) {
    let scratch = Scratch::new(col);
    let db = scratch.start(wal);
    let t = db.get_table("cards").unwrap();
    t.insert().set("id", "other").set("status", "doing").commit().unwrap();
    let a = t
        .insert()
        .set("id", "a")
        .set("status", "todo")
        .set("text", "old title")
        .set("memo", "old instructions")
        .commit()
        .unwrap();
    let q = t.where_eq("status", "doing").subscribe().unwrap();
    let (_, v) = q.snapshot();
    if !wal {
        db.engine().set_space_margin(u64::MAX / 4);
    }
    let result =
        t.entity(a).update().set(col, new).set("memo", "x".repeat(if wal { 5 << 20 } else { 32 << 10 })).commit();
    db.engine().set_space_margin(0);
    let err = result.unwrap_err();
    let expected = if wal { FaultKind::WalSpace } else { FaultKind::DiskSpace };
    assert!(matches!(err, SchemaError::WriteRejected(TieRejected::Fault(k)) if k == expected), "{err:?}");
    let added = q.poll_since(v).unwrap().0.added;
    if wal {
        db.engine().oplog_sync().unwrap();
    }
    drop(q);
    drop(db);
    let db = scratch.open(wal);
    let t = db.get_table("cards").unwrap();
    let after = t.entity(a).get_many(&[col, "memo"]);
    assert_eq!(
        (after, added),
        (vec![Some(Value::from(initial)), Some(Value::from("old instructions"))], vec![]),
        "{err:?}: reopened row and doing additions"
    );
}
#[test]
fn title_and_memo_disk_space() {
    rejected_edit(false, "text", "old title", "new title")
}
#[test]
fn status_and_memo_disk_space() {
    rejected_edit(false, "status", "todo", "doing")
}
#[test]
fn status_and_memo_wal_space() {
    rejected_edit(true, "status", "todo", "doing")
}
#[test]
fn repeated_primary_key_on_error() {
    let scratch = Scratch::new("pk");
    let db = scratch.start(false);
    let t = db.get_table("cards").unwrap();
    let a = t.insert().set("id", "a").commit().unwrap();
    let b = t.insert().set("id", "b").commit().unwrap();
    let err = t.entity(b).update().set("id", "a").set("missing", 2i64).set("id", "c").commit().unwrap_err();
    assert!(matches!(err, SchemaError::UnknownColumn(_)));
    drop(db);
    let db = scratch.open(false);
    let t = db.get_table("cards").unwrap();
    assert_eq!(
        (t.where_eq("id", "a").find().unwrap(), t.where_eq("id", "b").find().unwrap()),
        (vec![a], vec![b]),
        "{err:?}"
    );
}
#[test]
fn existing_upsert_bad_value() {
    let scratch = Scratch::new("upsert");
    let db = scratch.start(false);
    let t = db.get_table("cards").unwrap();
    let a = t.insert().set("id", "a").set("status", "todo").commit().unwrap();
    let err = t.upsert().set("id", "a").set("status", "doing").set("attempt", -1i64).commit().unwrap_err();
    assert_eq!(t.entity(a).get("status"), Some(Value::from("todo")), "{err:?}");
}

#[test]
fn only_the_final_name_is_written() {
    let scratch = Scratch::new("last");
    let db = scratch.start(true);
    let t = db.get_table("cards").unwrap();
    let a = t.insert().set("id", "a").commit().unwrap();
    let b = t.insert().set("id", "b").commit().unwrap();
    t.entity(b).update().set("id", "transient").set("id", "c").commit().unwrap();
    assert!(db.engine().vocab_id("transient").is_none());
    let err = t.entity(b).update().set("id", "b").set("status", "doing").set("id", "a").commit();
    assert!(matches!(err, Err(SchemaError::DuplicatePk)));
    assert_eq!(t.entity(b).get("status"), None);
    assert_eq!(t.where_eq("id", "a").find().unwrap(), vec![a]);
    assert_eq!(t.where_eq("id", "c").find().unwrap(), vec![b]);
}

#[test]
fn rejected_edit_releases_unpublished_leaf_and_can_retry() {
    let scratch = Scratch::new("retry");
    let db = scratch.start(true);
    let t = db.get_table("cards").unwrap();
    let a = t.insert().set("id", "a").set("text", "original").commit().unwrap();
    let before = db.engine().leaf_footprint().unwrap();
    for _ in 0..3 {
        let err = t.upsert().set("id", "a").set("text", "new").set("memo", "z".repeat(5 << 20)).commit();
        assert!(matches!(err, Err(SchemaError::WriteRejected(TieRejected::Fault(FaultKind::WalSpace)))));
        assert_eq!(t.entity(a).get("text"), Some("original".into()));
    }
    // 末尾の未公開 slot を返すと high water は元の位置まで戻る。
    assert_eq!(db.engine().leaf_footprint(), Some(before));
    t.upsert().set("id", "a").set("text", "new").commit().unwrap();
    assert_eq!(t.entity(a).get("text"), Some("new".into()));
}

#[test]
fn exactly_one_writer_claims_a_ready_row() {
    let scratch = Scratch::new("claim");
    let db = scratch.start(true);
    let a = db.get_table("cards").unwrap().insert().set("id", "a").set("status", "ready").commit().unwrap();
    let gate = std::sync::Barrier::new(8);
    let winners = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let db = &db;
                let gate = &gate;
                scope.spawn(move || {
                    let owner = format!("worker-{i}");
                    let t = db.get_table("cards").unwrap();
                    gate.wait();
                    t.entity(a).set("status", &owner).commit_if_eq("status", "ready").unwrap().then_some(owner)
                })
            })
            .collect();
        handles.into_iter().filter_map(|h| h.join().unwrap()).collect::<Vec<_>>()
    });
    assert_eq!(winners.len(), 1);
    db.engine().oplog_sync().unwrap();
    drop(db);
    let db = scratch.open(true);
    let t = db.get_table("cards").unwrap();
    assert_eq!(t.entity(a).get("status"), Some(Value::from(&winners[0])));
    assert!(!t.entity(a).set("status", "ready").commit_if_eq("status", "previous").unwrap());
    assert!(t.entity(a).set("status", "ready").commit_if_eq("status", &winners[0]).unwrap());
}

#[test]
fn condition_checks_missing_values_types_and_leaf_contents() {
    let scratch = Scratch::new("condition");
    let db = scratch.start(false);
    let t = db.get_table("cards").unwrap();
    let a = t.insert().set("id", "a").set("memo", "draft").commit().unwrap();
    assert!(!t.entity(a).set("status", "running").commit_if_eq("attempt", 0).unwrap());
    assert!(matches!(
        t.entity(a).set("status", "running").commit_if_eq("attempt", "0"),
        Err(SchemaError::TypeMismatch(_))
    ));
    assert!(matches!(t.entity(a).set("status", "running").commit_if_eq("typo", 0), Err(SchemaError::UnknownColumn(_))));
    assert!(!t.entity(a).set("status", "running").commit_if_eq("memo", "other").unwrap());
    assert_eq!(t.entity(a).get("status"), None);
    assert!(t.entity(a).update().set("attempt", 1).set("status", "running").commit_if_eq("memo", "draft").unwrap());
    assert!(t.entity(a).set("memo", "final").commit_if_eq("attempt", 1).unwrap());
    t.entity(a).delete().unwrap();
    assert!(matches!(t.entity(a).set("status", "done").commit_if_eq("attempt", 1), Err(SchemaError::BadValue(_))));
}

#[test]
fn mixed_columns_check_types_and_bounds_before_writing() {
    let scratch = Scratch::new("mixed");
    let mut db = Database::create_growable_with_capacity(&scratch.path(), 65536).unwrap();
    let people = db.table("people").number("id").primary_key("id").build().unwrap();
    let person = people.insert().set("id", 1).commit().unwrap();
    let cards = db
        .table("cards")
        .number("id")
        .number("attempt")
        .bigint("stamp")
        .ref_to("owner", "people")
        .tag("status")
        .primary_key("id")
        .build()
        .unwrap();
    let a = cards.insert().set("id", 1).set("stamp", -4i64).set("owner", Value::Ref(person)).commit().unwrap();
    for (col, value) in [
        ("attempt", Value::from("wrong type")),
        ("stamp", Value::Number(i64::MAX)),
        ("owner", Value::Ref(u32::MAX as u64)),
        ("status", Value::Null),
    ] {
        assert!(cards.entity(a).update().set("status", "doing").set(col, value).commit().is_err());
        assert_eq!(cards.entity(a).get("status"), None);
    }
    assert!(cards.entity(a).set("attempt", 1).commit_if_eq("owner", Value::Ref(person)).unwrap());
    assert!(cards.entity(a).set("attempt", 2).commit_if_eq("stamp", -4i64).unwrap());
    assert_eq!(cards.entity(a).get("attempt"), Some(Value::Number(2)));
}
