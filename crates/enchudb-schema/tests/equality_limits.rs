//! Equality queries use the same row order and generation as their unrestricted form.
//! No history declaration is needed. Exercise a cold scan, an index on just one column,
//! the full set of indexes, and indexes that need to verify old entries.
use enchudb_schema::{Database, Query, Value};
use std::collections::BTreeSet;

struct Temp(String);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Copy)]
struct Row {
    eid: u64,
    code: Option<i64>,
    wide: i64,
    owner: u64,
}

fn check<'a>(rows: &[Row], query: impl Fn() -> Query<'a>, matches: impl Fn(&Row) -> bool) {
    let expected: BTreeSet<_> = rows
        .iter()
        .filter(|row| matches(row))
        .map(|r| r.eid)
        .collect();
    let all = query().find().unwrap();
    assert_eq!(all.len(), expected.len());
    assert_eq!(all.iter().copied().collect::<BTreeSet<_>>(), expected);
    assert_eq!(query().find_one().unwrap(), all.first().copied());
    assert_eq!(query().count().unwrap(), expected.len());
    for n in [0, 1, 7, 256, usize::MAX - 1, usize::MAX] {
        let wanted = &all[..all.len().min(n)];
        assert_eq!(query().limit(n).find().unwrap(), wanted);
        assert_eq!(query().limit(n).count().unwrap(), wanted.len());
    }
}

#[test]
fn equality_limits_survive_slot_reuse_and_reopen() {
    const WIDE: i64 = -(1 << 48);
    let dir = std::env::temp_dir().join(format!(
        "enchu-query-limits-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let path = Temp(dir.to_string_lossy().into_owned());
    let mut db = Database::create_with_capacity(&path.0, 4096).unwrap();
    db.table("owners")
        .number("id")
        .primary_key("id")
        .with_capacity(2)
        .build()
        .unwrap();
    db.table("jobs")
        .number("id")
        .number("code")
        .bigint("wide")
        .ref_to("owner", "owners")
        .primary_key("id")
        .with_capacity(256)
        .build()
        .unwrap();
    db.engine().set_peer_id(17);
    let owners = db.get_table("owners").unwrap();
    let old = owners.insert().set("id", 1).commit().unwrap();
    let other = owners.insert().set("id", 2).commit().unwrap();
    let jobs = db.get_table("jobs").unwrap();
    let insert = |key: i64, i: i64, owner| {
        let code = (i % 7 != 0).then_some(i % 3);
        let wide = if i % 2 == 0 { WIDE } else { 1 << 40 };
        let mut job = jobs
            .insert()
            .set("id", key)
            .set("wide", wide)
            .set("owner", Value::Ref(owner));
        if let Some(n) = code {
            job = job.set("code", n);
        }
        Row {
            eid: job.commit().unwrap(),
            code,
            wide,
            owner,
        }
    };
    let mut rows: Vec<_> = (0..256)
        .map(|i| insert(i, i, if i % 5 == 0 { other } else { old }))
        .collect();
    let verify = |db: &Database, rows: &[Row], now| {
        let t = db.get_table("jobs").unwrap();
        assert!(db.engine().history_declarations().is_empty());
        check(
            rows,
            || t.where_eq("code", 1).where_eq("wide", WIDE),
            |r| r.code == Some(1) && r.wide == WIDE,
        );
        check(rows, || t.where_eq("code", 2), |r| r.code == Some(2));
        check(rows, || t.where_eq("wide", WIDE), |r| r.wide == WIDE);
        check(
            rows,
            || t.where_eq("code", 2).where_eq("code", 2),
            |r| r.code == Some(2),
        );
        check(
            rows,
            || t.where_eq("code", 2).where_eq("code", 0),
            |_| false,
        );
        for owner in [old, other, now] {
            check(rows, || t.where_ref("owner", owner), |r| r.owner == owner);
            check(
                rows,
                || {
                    t.where_ref("owner", owner)
                        .where_eq("code", 1)
                        .where_eq("wide", WIDE)
                },
                |r| r.owner == owner && r.code == Some(1) && r.wide == WIDE,
            );
        }
        assert!(
            t.where_eq("code", 1)
                .where_eq("wide", WIDE)
                .order_by("missing")
                .limit(0)
                .count()
                .is_err()
        );
    };
    verify(&db, &rows, old);
    db.engine().build_indexes_now(None);
    owners.entity(old).delete().unwrap();
    let replacement = owners.insert().set("id", 3).commit().unwrap();
    assert_ne!(old, replacement);
    for (i, row) in rows.iter_mut().enumerate().rev() {
        if i % 5 == 0 {
            jobs.entity(row.eid).delete().unwrap();
            let previous = row.eid;
            *row = insert(i as i64, i as i64 + 11, replacement);
            assert_ne!(previous, row.eid);
        } else if i % 3 == 0 {
            for n in [1, 0, 1] {
                jobs.entity(row.eid)
                    .set("code", n)
                    .set("owner", Value::Ref(replacement))
                    .commit()
                    .unwrap();
            }
            row.code = Some(1);
            row.owner = replacement;
        }
    }
    verify(&db, &rows, replacement);
    drop(db);
    let db = Database::open_readonly(&path.0).unwrap();
    db.engine().set_peer_id(17);
    db.engine().build_indexes_now(Some("jobs.code"));
    verify(&db, &rows, replacement);
}
