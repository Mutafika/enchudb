//! 列の履歴: schema の時点の読み (SQL:2011 の `FOR SYSTEM_TIME AS OF` / `BETWEEN` / `FROM … TO` / `ALL`)。 時刻は ms。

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
    // 表の作成直後は、両列の書き込みの時刻が壁時計より先の場合がある。
    // 両方の列で、直前の変更を含む ms が確定したところを取る。
    let settled = || {
        let target = ["ticket.status", "ticket.prio"].map(|c| {
            enchudb_engine::history::unpack(db.engine().history_clock(c).unwrap()).wall
        }).into_iter().max().unwrap();
        let start = std::time::Instant::now();
        loop {
            let ms = t.history_now_ms("status").unwrap().min(t.history_now_ms("prio").unwrap());
            if ms >= target { break ms; }
            assert!(start.elapsed() < std::time::Duration::from_secs(1), "history did not settle");
            std::thread::sleep(std::time::Duration::from_micros(100));
        }
    };
    let t0 = settled();
    t.entity(a).set("status", "closed").commit().unwrap();
    t.entity(b).set("prio", 5).commit().unwrap();
    let t1 = settled();
    t.entity(c).delete().unwrap();
    t.entity(b).set("status", "closed").commit().unwrap();
    let t2 = settled();
    assert!(t0 < t1 && t1 < t2);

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
    assert!(matches!(t.for_system_time_as_of(1).get(a, "status"), Err(TemporalError::BeforeHistoryStart { .. })));
    assert!(matches!(t.for_system_time_as_of(1).where_eq("status", "nope"), Err(TemporalError::BeforeHistoryStart { .. })));
    assert!(matches!(t.for_system_time_as_of(1).count_eq("status", "nope"), Err(TemporalError::BeforeHistoryStart { .. })));
    assert!(t.for_system_time_as_of(t2).count_eq("status", 1).is_err());
    assert!(t.for_system_time_as_of(t2).count_eq("no_column", "open").is_err());
    let starts = t.history_starts_at("status").unwrap();
    assert!(starts >= declared_ms && starts <= t0, "履歴の始まり {starts}");
    let e = t.for_system_time_as_of(starts - 1).get(a, "status").unwrap_err();
    assert!(e.to_string().contains("before the kept history"), "{e}");
    assert!(matches!(then.get(a, "nope"), Err(TemporalError::Schema(_))));
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
}

/// `DELETE HISTORY … BEFORE SYSTEM_TIME`: 古い版を区間ごと捨てた後、 始まりより前は BeforeHistoryStart、 始まり以後の答えは前と同じ。 各行の
/// 最初の版は `from_history_start` (本当の時刻のまま)。
#[test]
fn delete_history_before() {
    let path = tmp("delete");
    let mut db = Database::create(&path).unwrap();
    db.table("acct").number("id").number("balance").primary_key("id").build().unwrap();
    // 区間を小さく (16 件) して宣言する (schema の `.history()` は既定の大きさ: entry 100 万件ほど)
    db.engine().declare_history_with_sections("acct.balance", 4).unwrap();
    let t = db.get_table("acct").unwrap();
    let rows: Vec<u64> = (0..4).map(|i| t.insert().set("id", i).set("balance", 100).commit().unwrap()).collect();
    let mut marks = Vec::new();
    for k in 0..12i64 {
        for &e in &rows {
            t.entity(e).set("balance", 100 + k * 10 + (e as i64 % 3)).commit().unwrap();
        }
        marks.push(tick());
    }
    let before: Vec<Vec<Option<Value>>> = marks.iter().map(|&m| rows.iter().map(|&e| t.for_system_time_as_of(m).get(e, "balance").unwrap()).collect()).collect();
    assert_eq!(t.delete_history_before(marks[6]).unwrap(), 1);
    let starts = t.history_starts_at("balance").unwrap();
    assert!(starts <= marks[6], "始まり {starts} は ms {} 以前", marks[6]);
    for (i, &m) in marks.iter().enumerate() {
        for (j, &e) in rows.iter().enumerate() {
            match t.for_system_time_as_of(m).get(e, "balance") {
                Ok(v) => assert_eq!(v, before[i][j], "時点 {i} 行 {j}"),
                Err(TemporalError::BeforeHistoryStart { starts_at_ms }) => assert!(m < starts_at_ms && starts_at_ms == starts),
                Err(x) => panic!("{x}"),
            }
        }
    }
    let vs: Vec<RowVersion> = t.for_system_time_all().versions(rows[0], "balance").unwrap();
    assert!(vs[0].from_history_start && vs.iter().skip(1).all(|v| !v.from_history_start), "{vs:?}");
    assert!(vs.len() < 13, "古い版が残った: {vs:?}");
    assert_eq!(vs.last().unwrap().value, Some(Value::Number(100 + 110)));
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
}

/// 挿入直後の確定済みの ms と、挿入を含む確定済みの ms を両方検査する（B2）。
#[test]
fn readme_example_history_now_ms() {
    for round in 0..30 {
        let path = tmp(&format!("readme{round}"));
        let mut db = Database::create(&path).unwrap();
        db.table("ticket").number("id").tag("status").number("prio").primary_key("id").history("id").history("status").build().unwrap();
        let t = db.get_table("ticket").unwrap();
        let a = t.insert().set("id", 1).set("status", "open").set("prio", 3).commit().unwrap();
        let inserted = t.for_system_time_all().versions(a, "status").unwrap()[0].sys_start_ms;
        let first = t.history_now_ms("status").unwrap();
        let seen = t.for_system_time_as_of(first).get(a, "status").unwrap();
        assert_eq!(seen, if first >= inserted { text("open") } else { None });
        let mut before = first;
        let start = std::time::Instant::now();
        while before < inserted {
            assert!(start.elapsed() < std::time::Duration::from_secs(1), "history did not settle");
            std::thread::sleep(std::time::Duration::from_micros(100));
            before = t.history_now_ms("status").unwrap();
        }
        t.entity(a).set("status", "closed").commit().unwrap();
        assert_eq!(t.for_system_time_as_of(first).get(a, "status").unwrap(), seen);
        assert_eq!(t.for_system_time_as_of(before).get(a, "status").unwrap(), text("open"), "round {round}");
        assert_eq!(t.for_system_time_as_of(before).where_eq("status", "open").unwrap(), vec![a], "round {round}");
        drop(t);
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
    }
}

/// `history_now_ms` 以下の時点の答えは、 その後すぐに書いても変わらない。
#[test]
fn answers_up_to_history_now_ms_do_not_change() {
    let path = tmp("nowstable");
    let mut db = Database::create(&path).unwrap();
    db.table("c").number("id").number("n").primary_key("id").history("n").build().unwrap();
    let t = db.get_table("c").unwrap();
    let a = t.insert().set("id", 1).set("n", 0).commit().unwrap();
    for k in 1..200i64 {
        let now = t.history_now_ms("n").unwrap();
        let seen = t.for_system_time_as_of(now).get(a, "n").unwrap();
        t.entity(a).set("n", k).commit().unwrap();
        assert_eq!(t.for_system_time_as_of(now).get(a, "n").unwrap(), seen, "k {k}: 時点 {now} の答えが後の書き込みで変わった");
    }
    // 壁時計が最後の書き込みの ms を過ぎれば、 その書き込みも入る
    tick();
    tick();
    let now = t.history_now_ms("n").unwrap();
    assert_eq!(t.for_system_time_as_of(now).get(a, "n").unwrap(), Some(Value::Number(199)));
}

/// 端が逆の期間 (BETWEEN の to < from、 FROM-TO の to <= from) は空 (SQL:2011 の ASYMMETRIC: レビュー B10)。 表せない先の ms は今の値
/// (前は wall << 20 があふれて小さい時刻になり、 始まりより前として断った: レビュー B11)。
#[test]
fn reversed_ranges_and_far_future_times() {
    let path = tmp("reversed");
    let mut db = Database::create(&path).unwrap();
    db.table("c").number("id").number("n").primary_key("id").history("n").build().unwrap();
    let t = db.get_table("c").unwrap();
    let a = t.insert().set("id", 1).set("n", 1).commit().unwrap();
    // 変わらない行: 1 つの版が逆の端の両方にまたがる
    let b = t.insert().set("id", 2).set("n", 9).commit().unwrap();
    let t0 = tick();
    t.entity(a).set("n", 2).commit().unwrap();
    let t1 = tick();
    assert_eq!(t.for_system_time_between(t0, t1).versions(b, "n").unwrap().len(), 1);
    assert_eq!(t.for_system_time_between(t1, t0).versions(b, "n").unwrap(), Vec::<RowVersion>::new());
    assert_eq!(t.for_system_time_from_to(t1, t0).versions(b, "n").unwrap(), Vec::<RowVersion>::new());
    assert_eq!(t.for_system_time_from_to(t0, t0).versions(b, "n").unwrap(), Vec::<RowVersion>::new());
    assert_eq!(t.for_system_time_between(t0, t1).versions(a, "n").unwrap().len(), 2);
    assert_eq!(t.for_system_time_between(t1, t0).versions(a, "n").unwrap(), Vec::<RowVersion>::new());
    assert_eq!(t.for_system_time_from_to(t1, t0).versions(a, "n").unwrap(), Vec::<RowVersion>::new());
    assert_eq!(t.for_system_time_from_to(t1, t1).versions(a, "n").unwrap(), Vec::<RowVersion>::new());
    assert_eq!(t.for_system_time_between(t1, t1).versions(a, "n").unwrap().len(), 1, "BETWEEN の両端が同じ時点は 1 点");
    for ms in [u64::MAX, 1 << 44, (1 << 44) - 1, 1 << 50] {
        assert_eq!(t.for_system_time_as_of(ms).get(a, "n").unwrap(), Some(Value::Number(2)), "ms {ms}");
    }
}

/// `.history()` の途中の列で断られたら、 前の列の宣言も残さない (レビュー B12)。
#[test]
fn a_refused_history_column_undoes_the_earlier_ones() {
    let path = tmp("partial");
    let mut db = Database::create(&path).unwrap();
    db.engine().enable_vocab_reclaim().unwrap();
    let r = db.table("ticket").number("id").tag("status").primary_key("id").history("id").history("status").build();
    assert!(r.is_err(), "語を回収する DB の Tag 列に履歴を付けた");
    assert_eq!(db.engine().history_declarations(), Vec::<String>::new(), "断った build の前の列の宣言が残った");
}

/// 宣言の直後で書き込みの無い列の `history_now_ms` (readonly の process も) は始まりより前にならず、 その時点を問える (前は始まりの
/// ms の前を返し、 `as_of` が `BeforeHistoryStart` になった: レビュー 2 回目 D10)。
#[test]
fn history_now_ms_right_after_declaring() {
    for round in 0..20 {
        let path = tmp(&format!("d10_{round}"));
        let mut db = Database::create(&path).unwrap();
        db.table("c").number("id").number("n").primary_key("id").history("n").build().unwrap();
        let ro = Database::open_readonly(&path).unwrap();
        let rt = ro.get_table("c").unwrap();
        let now = rt.history_now_ms("n").unwrap();
        assert!(now >= rt.history_starts_at("n").unwrap(), "round {round}: 今 {now} が始まりより前");
        assert!(rt.for_system_time_as_of(now).where_eq("n", 0).is_ok(), "round {round}: 今 {now} を問えない");
        let t = db.get_table("c").unwrap();
        let wnow = t.history_now_ms("n").unwrap();
        assert!(t.for_system_time_as_of(wnow).where_eq("n", 0).is_ok(), "round {round}: 書き手の今 {wnow} を問えない");
        drop(rt);
        drop(ro);
        drop(t);
        drop(db);
        let _ = std::fs::remove_dir_all(&path);
    }
}

/// sync する DB (`enable_sync` を表より先に): 宣言できて、 時点の読みは今まで通り。 確定の線 (`history_now_ms`) は全 peer が受け取り
/// 済みの線 (まだ無ければ始まり) で、 線を受けるとそこまで進む。
#[test]
fn a_sync_db_takes_history_and_its_now_waits_for_the_peers() {
    let path = tmp("sync");
    let mut db = Database::create(&path).unwrap();
    db.enable_sync().unwrap();
    db.table("ticket").number("id").tag("status").primary_key("id").history("status").build().unwrap();
    let db = db.finish_with_oplog(16 << 20).unwrap();
    db.engine().set_peer_id(7);
    let t = db.get_table("ticket").unwrap();
    let a = t.insert().set("id", 1).set("status", "open").commit().unwrap();
    // WAL は宣言の次の ms に進んでいることがある。両方の変更が同じ ms に入らないようにする。
    let t0 = t.for_system_time_all().versions(a, "status").unwrap()[0].sys_start_ms;
    while now_ms() <= t0 {
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
    t.entity(a).set("status", "closed").commit().unwrap();
    let t1 = t.for_system_time_all().versions(a, "status").unwrap()[1].sys_start_ms;
    assert!(t0 < t1);
    assert_eq!(t.for_system_time_as_of(t0).get(a, "status").unwrap(), text("open"));
    assert_eq!(t.for_system_time_as_of(t1).get(a, "status").unwrap(), text("closed"));
    let start = t.history_starts_at("status").unwrap();
    assert_eq!(t.history_now_ms("status").unwrap(), start, "線を受けるまで、 確定の線は始まり");
    db.engine().set_history_received_line(enchudb_oplog::Hlc { wall: t1 + 1, logical: 0, peer: 0 });
    let now = t.history_now_ms("status").unwrap();
    assert!(now >= t1 && now <= t1 + 1, "受け取り済みの線まで進まない ({now}, t1 {t1})");
    drop(t);
    drop(db);
    let _ = std::fs::remove_dir_all(&path);
}

#[test]
fn leaf_history_after_slot_reuse_and_delete() {
    let path = tmp("leaf");
    let mut db = Database::create(&path).unwrap();
    db.table("task").number("id").leaf("memo").primary_key("id").build().unwrap();
    let a = db.get_table("task").unwrap().insert().set("id", 1).set("memo", "最初").commit().unwrap();
    db.table("task").number("id").leaf("memo").primary_key("id").history("memo").build().unwrap();
    let t = db.get_table("task").unwrap();
    let first = tick();
    t.entity(a).set("memo", "").commit().unwrap();
    let second = tick();
    for n in 0..8 {
        t.entity(a).set("memo", format!("memo {n}")).commit().unwrap();
    }
    t.entity(a).delete().unwrap();
    drop(db);
    let db = Database::open(&path).unwrap();
    let t = db.get_table("task").unwrap();
    assert_eq!(t.for_system_time_as_of(first).get(a, "memo").unwrap(), text("最初"));
    assert_eq!(t.for_system_time_as_of(second).get(a, "memo").unwrap(), text(""));
    assert_eq!(t.for_system_time_as_of(first).where_eq("memo", "最初").unwrap(), vec![a]);
    assert_eq!(t.for_system_time_as_of(first).count_eq("memo", "memo 4").unwrap(), 0);
    let versions = t.for_system_time_all().versions(a, "memo").unwrap();
    assert_eq!(versions[6].value, text("memo 4"));
    assert!(versions.last().unwrap().deleted);
    drop(db);
    let _ = std::fs::remove_dir_all(path);
}

#[test]
fn leaf_history_replay_after_exit() {
    if let Ok(path) = std::env::var("ENCHU_LEAF_CHILD") {
        let db = Database::open_with_oplog(&path, 16 << 20).unwrap();
        let t = db.get_table("task").unwrap();
        let a = t.insert().set("id", 42).set("memo", "one").commit().unwrap();
        t.entity(a).set("memo", "two").commit().unwrap();
        t.entity(a).set("memo", "three").commit().unwrap();
        db.engine().oplog_sync().unwrap();
        std::process::exit(42);
    }
    let path = tmp("leaf_wal");
    let mut db = Database::create_with_capacity(&path, 65536).unwrap();
    db.table("task").number("id").leaf("memo").history("memo").build().unwrap();
    drop(db);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "leaf_history_replay_after_exit"])
        .env("ENCHU_LEAF_CHILD", &path)
        .status().unwrap();
    assert_eq!(status.code(), Some(42));
    for _ in 0..2 {
        let db = Database::open_with_oplog(&path, 16 << 20).unwrap();
        let t = db.get_table("task").unwrap();
        let a = t.where_eq("id", 42).find().unwrap()[0];
        let versions = t.for_system_time_all().versions(a, "memo").unwrap();
        let values: Vec<_> = versions.into_iter().map(|v| v.value).collect();
        assert_eq!(values, [text("one"), text("two"), text("three")]);
    }
    let _ = std::fs::remove_dir_all(path);
}

fn file_version(path: &str) -> u32 {
    let bytes = std::fs::read(std::path::Path::new(path).join("header.seg")).unwrap();
    u32::from_le_bytes(bytes[4..8].try_into().unwrap())
}

/// #1122: Leaf と Tag の履歴をまとめて足して Tag が断られたら、 file の version も元のまま (前は v18 に上がったまま)。
#[test]
fn a_failed_history_declaration_keeps_the_file_version() {
    let path = tmp("partial_leaf");
    let mut db = Database::create_growable_with_capacity(&path, 65536).unwrap();
    db.engine().enable_vocab_reclaim().unwrap();
    db.table("job").number("id").leaf("memo").tag("status").primary_key("id").history("id").build().unwrap();
    assert_eq!(file_version(&path), 16);
    let refused = db.table("job").number("id").leaf("memo").tag("status").primary_key("id").history("memo").history("status").build();
    assert!(refused.is_err());
    assert_eq!(db.engine().history_declarations(), ["job.id"]);
    assert_eq!(file_version(&path), 16);
    drop(db);
    let db = Database::open(&path).unwrap();
    assert_eq!(file_version(&path), 16);
    assert_eq!(db.engine().history_declarations(), ["job.id"]);
    drop(db);
    let _ = std::fs::remove_dir_all(path);
}

/// `hist/NNNN.leaf/` の本文 (file の名前, 中身)。 この DB に Leaf の履歴の列は 1 つ。
fn payloads(path: &str) -> Vec<(std::path::PathBuf, Vec<u8>)> {
    let hist = std::path::Path::new(path).join("hist");
    let dir = std::fs::read_dir(hist).unwrap().flatten().map(|e| e.path()).find(|p| p.is_dir()).expect("Leaf の本文の置き場");
    let mut out: Vec<_> = std::fs::read_dir(dir).unwrap().flatten().map(|e| (e.path(), std::fs::read(e.path()).unwrap())).collect();
    out.sort_by(|a, b| a.1.cmp(&b.1));
    out
}

/// #1123: 後の列が WAL の 1 件の上限で断られたら、 先の列の本文を履歴の置き場に残さない (列の順によらない)。
#[test]
fn a_refused_update_leaves_no_payload_behind() {
    let path = tmp("refused_payload");
    let mut db = Database::create_growable_with_capacity(&path, 65536).unwrap();
    db.table("tasks").tag("key").leaf("memo").leaf("other").number("n").primary_key("key").history("memo").build().unwrap();
    let db = db.finish_with_oplog(8 << 20).unwrap();
    let t = db.get_table("tasks").unwrap();
    let id = t.insert().set("key", "test").set("memo", "original").set("n", 1).commit().unwrap();
    let huge = "a".repeat(5 << 20);
    for i in 0..3 {
        let memo = format!("uncommitted-{i}");
        assert!(t.entity(id).set("memo", memo.as_str()).set("other", huge.as_str()).commit().is_err());
        assert!(t.entity(id).set("other", huge.as_str()).set("memo", memo.as_str()).commit().is_err());
        assert!(t.upsert().set("key", "test").set("memo", memo.as_str()).set("other", huge.as_str()).commit().is_err());
        assert_eq!(t.entity(id).get("memo"), text("original"));
    }
    t.entity(id).set("memo", "changed").set("other", "small").commit().unwrap();
    let bodies = |path: &str| payloads(path).into_iter().map(|(_, b)| String::from_utf8(b).unwrap()).collect::<Vec<_>>();
    assert_eq!(bodies(&path), ["changed", "original"]);
    let versions = t.for_system_time_all().versions(id, "memo").unwrap();
    assert_eq!(versions.into_iter().map(|v| v.value).collect::<Vec<_>>(), [text("original"), text("changed")]);
    db.engine().oplog_sync().unwrap();
    drop(db);
    assert_eq!(bodies(&path), ["changed", "original"]);
    let _ = std::fs::remove_dir_all(path);
}

/// #1124: 過去の本文の file が欠けた / 別の中身に壊れたら、 その版に触る読みはどの API でも Err (前は `where_eq` が 0 件、 壊れた中身は
/// `get` と `versions` がそのまま返した)。 その版に触らない読みは答える。
#[test]
fn a_missing_or_damaged_past_text_is_an_error_everywhere() {
    for damage in ["missing", "same-length", "truncated"] {
        let path = tmp(&format!("payload_{damage}"));
        let mut db = Database::create(&path).unwrap();
        db.table("tasks").number("id").leaf("memo").primary_key("id").history("memo").build().unwrap();
        let t = db.get_table("tasks").unwrap();
        let before = tick();
        let id = t.insert().set("id", 1).set("memo", "original").commit().unwrap();
        let other = t.insert().set("id", 2).set("memo", "other").commit().unwrap();
        let at = tick();
        t.entity(id).set("memo", "changed").commit().unwrap();
        let after = tick();
        drop(db);
        let (file, _) = payloads(&path).into_iter().find(|(_, b)| b == b"original").unwrap();
        match damage {
            "missing" => std::fs::remove_file(&file).unwrap(),
            "same-length" => std::fs::write(&file, b"replaced").unwrap(),
            _ => std::fs::write(&file, b"origina").unwrap(),
        }
        for readonly in [true, false] {
            let db = if readonly { Database::open_immutable(&path) } else { Database::open(&path) }.unwrap();
            let t = db.get_table("tasks").unwrap();
            let then = t.for_system_time_as_of(at);
            assert!(then.get(id, "memo").is_err(), "{damage}: get");
            assert!(then.where_eq("memo", "original").is_err(), "{damage}: where_eq");
            assert!(then.count_eq("memo", "original").is_err(), "{damage}: count_eq");
            assert!(t.for_system_time_all().versions(id, "memo").is_err(), "{damage}: versions");
            // 読めない版に触らない読み
            assert_eq!(then.get(other, "memo").unwrap(), text("other"));
            assert_eq!(then.where_eq("memo", "other").unwrap(), vec![other]);
            assert_eq!(then.where_eq("memo", "never").unwrap(), vec![]);
            assert_eq!(then.where_eq("memo", "replaced").unwrap(), vec![]);
            let now = t.for_system_time_as_of(after);
            assert_eq!(now.get(id, "memo").unwrap(), text("changed"));
            assert_eq!(now.where_eq("memo", "changed").unwrap(), vec![id]);
            assert_eq!(now.where_eq("memo", "original").unwrap(), vec![], "その時点に読めない版の行は居ない");
            if before >= t.history_starts_at("memo").unwrap() {
                assert_eq!(t.for_system_time_as_of(before).where_eq("memo", "original").unwrap(), vec![]);
            }
            assert_eq!(t.entity(id).get("memo"), text("changed"));
        }
        let _ = std::fs::remove_dir_all(path);
    }
}
