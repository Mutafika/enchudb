#![cfg(unix)]
use enchudb_schema::{ColumnDelta, SchemaError, TransactionalDatabase as Store, Value};

struct Scratch(std::path::PathBuf);
impl Scratch {
    fn new() -> Self {
        // 時計が 1 us 刻みの OS (macOS) では、 続けて作ると同じ時刻になる。 process の中は連番で分ける
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        Self(std::env::temp_dir().join(format!(
            "enchu-tx-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        )))
    }
    fn start(&self) -> Store {
        let store = Store::create(&self.0, 1 << 20).unwrap();
        store
            .transaction(|db| {
                db.table("cards")
                    .tag("id")
                    .leaf("memo")
                    .number("n")
                    .primary_key("id")
                    .build()?;
                db.table("runs").tag("id").primary_key("id").build()?;
                let t = db.get_table("cards").unwrap();
                for id in ["a", "b"] {
                    t.insert()
                        .set("id", id)
                        .set("memo", "old")
                        .set("n", 1)
                        .commit()?;
                }
                Ok(())
            })
            .unwrap();
        store
    }
    fn verify(&self, memo: &str, n: i64, runs: usize) {
        Store::open(&self.0)
            .unwrap()
            .read(|db| {
                let t = db.get_table("cards").unwrap();
                for id in ["a", "b"] {
                    let eid = t.where_eq("id", id).find()?[0];
                    assert_eq!(
                        t.entity(eid).get_many(&["memo", "n"]),
                        [Some(Value::from(memo)), Some(Value::Number(n))]
                    );
                }
                assert_eq!(
                    db.get_table("runs")
                        .unwrap()
                        .where_eq("id", "run")
                        .find()?
                        .len(),
                    runs
                );
                Ok(())
            })
            .unwrap()
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn atomic_batch() {
    let s = Scratch::new();
    let store = s.start();
    assert!(Store::create(&s.0, 1 << 20).is_err());
    for abort in [true, false] {
        let result = store.transaction(|db| {
            let t = db.get_table("cards").unwrap();
            for eid in t.where_eq("n", 1).find()? {
                t.entity(eid)
                    .update()
                    .set("memo", "new")
                    .set("n", 2)
                    .commit()?;
            }
            let runs = db.get_table("runs").unwrap();
            runs.insert().set("id", "run").commit()?;
            if abort {
                runs.insert().set("id", "run").commit()?;
            }
            Ok(())
        });
        if abort {
            assert!(
                matches!(result, Err(SchemaError::DuplicatePk)),
                "{result:?}"
            );
            s.verify("old", 1, 0)
        } else {
            result.unwrap();
            s.verify("new", 2, 1)
        }
    }
}

#[test]
fn interrupted() {
    if let Some(path) = std::env::var_os("ENCHU_CHILD_TX") {
        Store::open(path)
            .unwrap()
            .transaction::<()>(|db| {
                let t = db.get_table("cards").unwrap();
                let eid = t.where_eq("id", "a").find()?[0];
                t.entity(eid).set("memo", "partial").commit()?;
                db.engine_mut().unwrap().flush().unwrap();
                std::process::exit(42)
            })
            .unwrap();
        unreachable!();
    }
    let s = Scratch::new();
    let store = s.start();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "interrupted"])
        .env("ENCHU_CHILD_TX", &s.0)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(42));
    s.verify("old", 1, 0);
    store
        .transaction(|db| {
            db.get_table("runs")
                .unwrap()
                .insert()
                .set("id", "run")
                .commit()?;
            Ok(())
        })
        .unwrap();
    s.verify("old", 1, 1);
    std::fs::write(s.0.join("CURRENT"), "../").unwrap();
    assert!(Store::open(&s.0).is_err());
}

#[test]
fn serialized_claim() {
    let s = Scratch::new();
    let store = s.start();
    let threads: Vec<_> = (0..3)
        .map(|_| {
            let db = store.clone();
            std::thread::spawn(move || {
                db.transaction(|db| {
                    let t = db.get_table("cards").unwrap();
                    let eid = t.where_eq("id", "a").find()?[0];
                    t.entity(eid).set("n", 2).commit_if_eq("n", 1)
                })
                .unwrap()
            })
        })
        .collect();
    assert_eq!(
        threads
            .into_iter()
            .map(|t| t.join().unwrap())
            .filter(|x| *x)
            .count(),
        1
    );
}

#[test]
fn watched_columns() {
    let s = Scratch::new();
    s.start()
        .transaction(|db| {
            let t = db.get_table("cards").unwrap();
            assert!(matches!(
                t.where_eq("n", 1).subscribe_columns(&["missing"]),
                Err(SchemaError::UnknownColumn(_))
            ));
            let mut live = t.where_eq("n", 1).subscribe_columns(&["MEMO", "memo"])?;
            let all = live.poll();
            assert_eq!(all.added.len(), 2);
            assert!(all.changed.is_empty());
            let eid = all.added[0];
            t.entity(eid).set("id", "changed").commit()?;
            assert_eq!(live.poll(), ColumnDelta::default());
            t.entity(eid).set("memo", "new").commit()?;
            assert_eq!(live.poll().changed, vec![(eid, vec![String::from("memo")])]);
            t.entity(eid).set("memo", "old").commit()?;
            t.entity(eid).set("memo", "new").commit()?;
            assert_eq!(live.poll(), ColumnDelta::default());
            t.entity(eid).set("n", 2).commit()?;
            assert_eq!(live.poll().removed, vec![eid]);
            Ok(())
        })
        .unwrap()
}

#[test]
fn failed_publication_keeps_previous_generation() {
    let s = Scratch::new();
    let store = s.start();
    std::fs::create_dir(s.0.join("CURRENT.tmp")).unwrap();
    let result = store.transaction(|db| {
        let t = db.get_table("cards").unwrap();
        for eid in t.where_eq("n", 1).find()? {
            t.entity(eid).set("memo", "new").set("n", 2).commit()?;
        }
        Ok(())
    });
    assert!(matches!(result, Err(SchemaError::Io(_))));
    s.verify("old", 1, 0);
}

#[cfg(feature = "crashsim")]
#[test]
fn power_loss_before_and_after_publication() {
    use enchudb_oplog::crashsim::{self, Mode};
    // Run in a separate process since crashsim tracks the entire process.
    if std::env::var_os("ENCHU_TX_LOST").is_none() {
        assert!(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "power_loss_before_and_after_publication"])
                .env("ENCHU_TX_LOST", "1")
                .status()
                .unwrap()
                .success()
        );
        return;
    }
    let s = Scratch::new();
    let old = Scratch::new();
    let new = Scratch::new();
    crashsim::start();
    let store = s.start();
    store
        .transaction(|db| {
            let t = db.get_table("cards").unwrap();
            for (i, eid) in t.where_eq("n", 1).find()?.into_iter().enumerate() {
                t.entity(eid).set("memo", "new").commit()?;
                if i == 0 {
                    crashsim::capture(&s.0, &old.0, Mode::Lost).unwrap();
                }
                t.entity(eid).set("n", 2).commit()?;
            }
            db.get_table("runs")
                .unwrap()
                .insert()
                .set("id", "run")
                .commit()?;
            Ok(())
        })
        .unwrap();
    crashsim::capture(&s.0, &new.0, Mode::Lost).unwrap();
    crashsim::stop();
    old.verify("old", 1, 0);
    new.verify("new", 2, 1);
}

#[test]
fn competing_processes_record_only_the_winning_run() {
    if let Some(path) = std::env::var_os("ENCHU_CLAIM_CHILD") {
        let run = std::env::var("ENCHU_CLAIM_RUN").unwrap();
        let won = Store::open(path)
            .unwrap()
            .transaction(|db| {
                let jobs = db.get_table("jobs").unwrap();
                let eid = jobs.where_eq("id", "a").find_one()?.unwrap();
                if !jobs
                    .entity(eid)
                    .set("owner", run.as_str())
                    .commit_if_eq("owner", "idle")?
                {
                    return Ok(false);
                }
                db.get_table("runs")
                    .unwrap()
                    .insert()
                    .set("id", run.as_str())
                    .set("job", "a")
                    .commit()?;
                Ok(true)
            })
            .unwrap();
        std::process::exit(if won { 41 } else { 42 });
    }
    let s = Scratch::new();
    let store = Store::create(&s.0, 65536).unwrap();
    store
        .transaction(|db| {
            db.table("jobs")
                .tag("id")
                .tag("owner")
                .leaf("memo")
                .history("memo")
                .primary_key("id")
                .build()?;
            db.table("runs")
                .tag("id")
                .tag("job")
                .primary_key("id")
                .build()?;
            db.get_table("jobs")
                .unwrap()
                .insert()
                .set("id", "a")
                .set("owner", "idle")
                .set("memo", "original")
                .commit()?;
            Ok(())
        })
        .unwrap();
    let actors = ["run-1", "run-2"];
    let children = actors.map(|run| {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "competing_processes_record_only_the_winning_run"])
            .env("ENCHU_CLAIM_CHILD", &s.0)
            .env("ENCHU_CLAIM_RUN", run)
            .spawn()
            .unwrap()
    });
    let codes = children.map(|mut child| child.wait().unwrap().code().unwrap());
    assert!(matches!(codes, [41, 42] | [42, 41]), "{codes:?}");
    let winner = actors[codes.iter().position(|&c| c == 41).unwrap()];
    Store::open(&s.0)
        .unwrap()
        .read(|db| {
            let t = db.get_table("jobs").unwrap();
            let eid = t.where_eq("id", "a").find_one()?.unwrap();
            assert_eq!(t.entity(eid).get("owner"), Some(Value::from(winner)));
            let runs = db.get_table("runs").unwrap();
            let recorded = runs.all().find()?;
            assert_eq!(recorded.len(), 1);
            assert_eq!(
                runs.entity(recorded[0]).get("id"),
                Some(Value::from(winner))
            );
            assert_eq!(
                t.for_system_time_all().versions(eid, "memo").unwrap()[0].value,
                Some(Value::from("original"))
            );
            Ok(())
        })
        .unwrap()
}
