//! スピン 案 W の試作: schema の時点の読み (SQL:2011 の `FOR SYSTEM_TIME AS OF` / `BETWEEN` / `FROM … TO` / `ALL`)。 時刻は ms。

use enchudb_schema::{Database, RowVersion, TemporalError, Value};

fn tmp(tag: &str) -> String {
    let p = std::env::temp_dir().join(format!("enchu_temporal_{}_{tag}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p.to_str().unwrap().to_string()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64
}

/// 今の ms を返し、 次の ms に進むまで待つ (前の書き込みは返した ms 以前、 後の書き込みはそれより後)。
fn tick() -> u64 {
    let a = now_ms();
    while now_ms() <= a {
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
    a
}

fn text(s: &str) -> Option<Value> {
    Some(Value::Text(s.into()))
}

#[test]
fn as_of_between_and_all() {
    let path = tmp("basic");
    let mut db = Database::create(&path).unwrap();
    let declared_ms = now_ms();
    db.table("ticket").number("id").tag("status").number("prio").number("note").primary_key("id").history("status").history("prio").build().unwrap();
    let t = db.get_table("ticket").unwrap();
    let a = t.insert().set("id", 1).set("status", "open").set("prio", 3).commit().unwrap();
    let b = t.insert().set("id", 2).set("status", "open").set("prio", 1).commit().unwrap();
    let c = t.insert().set("id", 3).set("status", "open").set("prio", 2).commit().unwrap();
    let t0 = tick();
    t.entity(a).set("status", "closed").commit().unwrap();
    t.entity(b).set("prio", 5).commit().unwrap();
    let t1 = tick();
    t.entity(c).delete().unwrap();
    t.entity(b).set("status", "closed").commit().unwrap();
    let t2 = tick();

    // AS OF: 1 行
    let then = t.for_system_time_as_of(t0);
    assert_eq!(then.get(a, "status").unwrap(), text("open"));
    assert_eq!(then.get(b, "prio").unwrap(), Some(Value::Number(1)));
    assert_eq!(then.get_many(c, &["status", "prio"]).unwrap(), vec![text("open"), Some(Value::Number(2))]);
    assert_eq!(t.for_system_time_as_of(t1).get(a, "status").unwrap(), text("closed"));
    // 消えた行も前の eid で読める
    assert_eq!(t.for_system_time_as_of(t1).get(c, "status").unwrap(), text("open"));
    assert_eq!(t.for_system_time_as_of(t2).get(c, "status").unwrap(), None);

    // AS OF: その時に値だった行
    let sorted = |mut v: Vec<u64>| {
        v.sort();
        v
    };
    assert_eq!(sorted(then.where_eq("status", "open").unwrap()), sorted(vec![a, b, c]));
    assert_eq!(t.for_system_time_as_of(t1).count_eq("status", "open").unwrap(), 2);
    assert_eq!(t.for_system_time_as_of(t2).where_eq("status", "open").unwrap(), Vec::<u64>::new());
    assert_eq!(sorted(t.for_system_time_as_of(t2).where_eq("status", "closed").unwrap()), sorted(vec![a, b]));
    // 辞書に無い語はどの時点にも無い
    assert_eq!(then.count_eq("status", "nope").unwrap(), 0);

    // ALL: 版の並び (期間 [start, end))
    let vs = t.for_system_time_all().versions(b, "status").unwrap();
    assert_eq!(vs.len(), 2, "{vs:?}");
    assert_eq!(vs[0].value, text("open"));
    assert_eq!(vs[1].value, text("closed"));
    assert_eq!(vs[0].sys_end_ms, Some(vs[1].sys_start_ms));
    assert_eq!(vs[1].sys_end_ms, None);
    assert!(vs[1].sys_start_ms > t1 && vs[1].sys_start_ms <= t2);
    let vc = t.for_system_time_all().versions(c, "status").unwrap();
    assert!(vc.last().unwrap().deleted && vc.last().unwrap().value.is_none(), "{vc:?}");

    // BETWEEN (両端を含む) / FROM … TO (終わりを含まない)
    let change = vs[1].sys_start_ms;
    let between = t.for_system_time_between(t0, change).versions(b, "status").unwrap();
    assert_eq!(between.len(), 2, "BETWEEN は終わりの時刻に始まる版を含む");
    let from_to = t.for_system_time_from_to(t0, change).versions(b, "status").unwrap();
    assert_eq!(from_to.len(), 1, "FROM … TO は終わりの時刻に始まる版を含まない");
    assert_eq!(from_to[0].value, text("open"));
    let later = t.for_system_time_between(t2, t2 + 10).versions(b, "status").unwrap();
    assert_eq!(later.iter().map(|v| v.value.clone()).collect::<Vec<_>>(), vec![text("closed")]);

    // 宣言していない列 / 宣言より前
    assert!(matches!(then.get(a, "note"), Err(TemporalError::NoHistory(c)) if c == "note"));
    assert!(matches!(t.for_system_time_as_of(1).get(a, "status"), Err(TemporalError::BeforeHorizon { .. })));
    assert!(matches!(t.for_system_time_as_of(1).where_eq("status", "nope"), Err(TemporalError::BeforeHorizon { .. })));
    let starts = t.history_starts_at("status").unwrap();
    assert!(starts >= declared_ms && starts <= t0, "履歴の始まり {starts}");
    let e = t.for_system_time_as_of(starts - 1).get(a, "status").unwrap_err();
    assert!(e.to_string().contains("before the kept history"), "{e}");
    assert!(matches!(then.get(a, "nope"), Err(TemporalError::Schema(_))));
    drop(t);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
}

/// 残す長さ: 古い版を捨てた後、 捨てた時点は BeforeHorizon、 残した時点の答えは前と同じ。 版の最初は 「始まりが履歴の始まり」。
#[test]
fn keep_history_and_trim() {
    let path = tmp("keep");
    let mut db = Database::create(&path).unwrap();
    db.table("acct").number("id").number("balance").primary_key("id").history("balance").build().unwrap();
    let t = db.get_table("acct").unwrap();
    let a = t.insert().set("id", 1).set("balance", 100).commit().unwrap();
    let t0 = tick();
    t.entity(a).set("balance", 80).commit().unwrap();
    let t1 = tick();
    assert!(db.trim_history().is_empty(), "残す長さを決めていないのに捨てた");
    t.keep_history("balance", 1).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    t.entity(a).set("balance", 60).commit().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert_eq!(db.trim_history(), vec!["acct.balance".to_string()]);
    assert!(matches!(t.for_system_time_as_of(t0).get(a, "balance"), Err(TemporalError::BeforeHorizon { horizon_ms }) if horizon_ms > t1));
    let vs: Vec<RowVersion> = t.for_system_time_all().versions(a, "balance").unwrap();
    assert_eq!(vs.len(), 1, "{vs:?}");
    assert!(vs[0].from_horizon);
    assert_eq!(vs[0].value, Some(Value::Number(60)));
    assert_eq!(t.for_system_time_as_of(now_ms()).get(a, "balance").unwrap(), Some(Value::Number(60)));
    drop(t);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
}
