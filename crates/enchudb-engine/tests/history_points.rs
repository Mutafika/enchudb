//! Each writer publishes a counter, then a second copy. At any one cut they differ by at most one.
use enchudb_engine::{
    Engine, ValueType,
    history::{HistError, HistoryPoint, HistoryPointError},
};
use std::sync::{Arc, Barrier};

const WAL: usize = 8 << 20;
const X: &str = "t.x";
const Y: &str = "t.y";

struct Db(String);
impl Drop for Db {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn directory(tag: &str) -> Db {
    let path = std::env::temp_dir().join(format!(
        "enchu-points-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    Db(path.to_string_lossy().into_owned())
}

fn create(tag: &str, wal: bool, sync: bool) -> (Db, Arc<Engine>) {
    let d = directory(tag);
    let mut e = Engine::create_with_capacity(&d.0, 4096).unwrap();
    e.define_table("t", 32).unwrap();
    for name in ["x", "y"] {
        e.define_himo_in("t", name, ValueType::Number, 0).unwrap();
    }
    if sync {
        e.enable_sync_tables().unwrap();
    }
    e.flush().unwrap();
    e.persist_tables().unwrap();
    for name in [X, Y] {
        e.declare_history_with_sections(name, if tag == "trim" { 4 } else { 16 })
            .unwrap();
    }
    (
        d,
        if wal {
            Engine::concurrentize_with_oplog(e, WAL).unwrap()
        } else {
            Engine::concurrentize(e)
        },
    )
}

fn counters(e: &Engine, point: &HistoryPoint, rows: &[u64]) -> Vec<[u64; 2]> {
    rows.iter()
        .map(|&r| {
            let [x, y] =
                [X, Y].map(|col| e.value_at_point(r, col, point).unwrap().value.unwrap_or(0));
            assert!(x == y || x == y + 1, "impossible pair at point: {x}, {y}");
            [x, y]
        })
        .collect()
}

#[test]
fn writers_and_reopen() {
    for wal in [false, true] {
        let (d, e) = create("race", wal, false);
        let rows: Vec<_> = (0..4).map(|_| e.entity_in("t").unwrap()).collect();
        let mut seen = Vec::new();
        let mut busy = 0;
        let start = Barrier::new(rows.len() + 1);
        std::thread::scope(|s| {
            let (ready, wait) = std::sync::mpsc::channel();
            for &row in &rows {
                let (e, start, ready) = (&e, &start, ready.clone());
                s.spawn(move || {
                    start.wait();
                    let mut ready = Some(ready);
                    for i in 1..=1024u32 {
                        e.tie_to(row, X, i);
                        if i == 512 {
                            let (resume, go) = std::sync::mpsc::channel();
                            ready.take().unwrap().send(resume).unwrap();
                            if go.recv().is_err() {
                                return;
                            }
                        }
                        e.tie_to(row, Y, i);
                        if i % 8 == 0 {
                            std::thread::yield_now();
                        }
                    }
                });
            }
            drop(ready);
            start.wait();
            for k in 0..512 {
                if k == 256 {
                    let resume: Vec<_> = wait.iter().take(rows.len()).collect();
                    assert_eq!(resume.len(), rows.len());
                    let p = e.history_point(&[X, Y]).unwrap();
                    for tx in resume {
                        tx.send(()).unwrap();
                    }
                    let values = counters(&e, &p, &rows);
                    assert_eq!(values, vec![[512, 511]; 4]);
                    seen.push((p, values));
                }
                match e.history_point(&[Y, X]) {
                    Ok(p) => {
                        let value = counters(&e, &p, &rows);
                        seen.push((p, value));
                    }
                    Err(HistoryPointError::Busy) => busy += 1,
                    Err(err) => panic!("{err}"),
                }
                std::thread::yield_now();
            }
        });
        let p = e.history_point(&[X, Y]).unwrap();
        assert_eq!(counters(&e, &p, &rows), vec![[1024, 1024]; 4]);
        let verify = |e: &Engine| {
            for (point, v) in &seen {
                let q = HistoryPoint::from_bytes(&point.to_bytes()).unwrap();
                assert_eq!(&counters(e, &q, &rows), v);
                let mut xs = e.pull_at_point(X, 512, &q).unwrap();
                assert_eq!(xs.len(), e.count_at_point(X, 512, &q).unwrap());
                xs.sort_unstable();
                assert_eq!(
                    xs,
                    rows.iter()
                        .zip(v)
                        .filter(|(_, pair)| pair[0] == 512)
                        .map(|(&r, _)| r)
                        .collect::<Vec<_>>()
                );
            }
            for col in [X, Y] {
                let mut times = Vec::new();
                for &row in &rows {
                    times.extend(
                        e.history(row, col)
                            .unwrap()
                            .iter()
                            .take(1024)
                            .map(|x| x.time),
                    );
                }
                times.sort_unstable();
                times.dedup();
                assert_eq!(times.len(), 4096);
            }
        };
        assert_eq!(seen.len() + busy, 513);
        verify(&e);
        if wal {
            e.oplog_sync().unwrap();
        } else {
            e.flush_clean().unwrap();
        }
        drop(e);
        let e = Engine::open_concurrent_with_oplog(&d.0, WAL).unwrap();
        e.tie_to(rows[0], X, 9999u32);
        verify(&e);
    }
}

#[test]
fn trimming_checks_each_column_and_keeps_the_boundary() {
    let (_d, e) = create("trim", true, false);
    let r = e.entity_in("t").unwrap();
    let mut points = vec![];
    for n in 1..=65u32 {
        e.tie_to(r, X, n);
        e.tie_to(r, Y, n);
        points.push(e.history_point(&[X, Y]).unwrap());
    }
    let boundary = e.history(r, X).unwrap()[31].time;
    e.delete_history_before(X, boundary).unwrap().unwrap();
    let new_start = e.history_starts_at(X).unwrap();
    assert_eq!(new_start, boundary);
    for (k, p) in points.iter().enumerate() {
        let v = k as u64 + 1;
        let get = e.value_at_point(r, X, p);
        let pull = e.pull_at_point(X, v, p);
        let count = e.count_at_point(X, v, p);
        if k < 31 {
            let err = HistoryPointError::History(HistError::TooOld {
                starts_at: boundary,
            });
            assert_eq!(get.unwrap_err(), err);
            assert_eq!(pull.unwrap_err(), err);
            assert_eq!(count.unwrap_err(), err);
        } else {
            assert_eq!(get.unwrap().value, Some(v));
            assert_eq!(pull.unwrap(), vec![r]);
            assert_eq!(count.unwrap(), 1);
        }
        assert_eq!(e.value_at_point(r, Y, p).unwrap().value, Some(v));
    }
}

/// 電源断で、履歴の書き出しの最後 (header) だけが届かなかった像 (#1135): 行ごとの最新は log から header の件数より先まで戻るので、
/// 控えと列の時計もそこまで進んでいること。前は 1 つ前の書き出しの時刻のままで、控えが最後の変更より前の時点を Ok で返した。
/// 多い方は、header の件数から先が末尾の 4096 件に入らない。
#[test]
fn a_point_covers_changes_newer_than_the_stored_length() {
    for late in [1u32, 5000] {
        let (d, e) = create("old-header", false, false);
        let rows = [e.entity_in("t").unwrap(), e.entity_in("t").unwrap()];
        for i in 0..8u32 {
            rows.iter().for_each(|&r| e.tie_to(r, X, i));
        }
        e.history_point(&[X]).unwrap();
        e.flush_clean().unwrap();
        let header = format!("{}/hist/{:04}.seg", d.0, e.himo_id(X).unwrap());
        let old = std::fs::read(&header).unwrap();
        for i in 0..late {
            e.tie_to(rows[0], X, 100 + i);
        }
        let last = e.history(rows[0], X).unwrap().last().unwrap().time; // 読むと末尾まで繋がる
        e.flush_clean().unwrap();
        drop(e);
        std::fs::write(&header, old).unwrap();

        let e = Engine::open_concurrent_with_oplog(&d.0, WAL).unwrap();
        assert_eq!(e.history(rows[0], X).unwrap().last().unwrap().time, last);
        assert!(e.history_clock(X).unwrap() >= last);
        let p = e.history_point(&[X]).unwrap();
        for (r, v) in [(rows[0], 99 + u64::from(late)), (rows[1], 7)] {
            assert_eq!(e.get(r, X), Some(v));
            assert_eq!(e.value_at_point(r, X, &p).unwrap().value, Some(v));
            assert_eq!(e.pull_at_point(X, v, &p).unwrap(), vec![r]);
        }
    }
}

#[test]
fn no_unconfirmed_point_for_sync() {
    let (_d, e) = create("sync", true, true);
    assert_eq!(e.history_point(&[X]), Err(HistoryPointError::Unsupported));
}

/// A point first requested *after* a flush must itself survive the next flush, even without
/// another write to those columns. Exit the child without clean shutdown or Drop.
#[test]
fn a_synced_point_survives_exit() {
    const CHILD: &str = "ENCHU_POINT_EXIT_CHILD";
    if let Ok(mode) = std::env::var(CHILD) {
        let wal = mode == "wal";
        #[cfg(all(unix, feature = "crashsim"))]
        enchudb_oplog::crashsim::start();
        let (d, e) = create("exit", wal, false);
        let row = e.entity_in("t").unwrap();
        let sync = || {
            if wal {
                e.oplog_sync().unwrap()
            } else {
                e.flush_clean().unwrap()
            }
        };
        e.try_tie_to_by_id(row, e.himo_id(X).unwrap() as u16, 7u32)
            .unwrap();
        sync();
        let first = e.history_point(&[X, Y]).unwrap();
        sync();
        #[cfg(all(unix, feature = "crashsim"))]
        {
            use enchudb_oplog::crashsim::{Mode, capture};
            use std::path::Path;
            capture(Path::new(&d.0), Path::new("after"), Mode::Lost).unwrap();
        }
        e.tie_to(row, X, 8u32);
        e.tie_to(row, Y, 2u32);
        let next = e.history_point(&[X, Y]).unwrap();
        sync();
        #[cfg(all(unix, feature = "crashsim"))]
        {
            use enchudb_oplog::crashsim::{Mode, capture};
            use std::path::Path;
            capture(Path::new(&d.0), Path::new("both"), Mode::Lost).unwrap();
            capture(
                Path::new(&d.0),
                Path::new("mixed"),
                Mode::Mixed { seed: 43 },
            )
            .unwrap();
        }
        std::fs::write(
            "points",
            HistoryPoint::encode_series(&[first, next]).unwrap(),
        )
        .unwrap();
        std::fs::write("row", row.to_le_bytes()).unwrap();
        std::fs::write("path", d.0.as_bytes()).unwrap();
        std::process::exit(43);
    }
    for mode in ["wal", "local"] {
        let root = directory(mode);
        std::fs::create_dir(&root.0).unwrap();
        let path = std::path::Path::new(&root.0);
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .env(CHILD, mode)
            .current_dir(path)
            .args(["--exact", "a_synced_point_survives_exit"])
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(43));
        let d = Db(std::fs::read_to_string(path.join("path")).unwrap());
        let row = u64::from_le_bytes(std::fs::read(path.join("row")).unwrap().try_into().unwrap());
        let points =
            HistoryPoint::decode_series(&std::fs::read(path.join("points")).unwrap()).unwrap();
        let check = |name: &str, last: bool| {
            let e = Engine::open_concurrent_with_oplog(name, WAL).unwrap();
            for (i, expected) in [[Some(7), None], [Some(8), Some(2)]].iter().enumerate() {
                if !last && i == 1 {
                    assert_eq!(
                        e.value_at_point(row, X, &points[i]),
                        Err(HistoryPointError::Mismatch)
                    );
                    break;
                }
                assert_eq!(
                    [X, Y].map(|col| e.value_at_point(row, col, &points[i]).unwrap().value),
                    *expected,
                    "db {name}, mode {mode}"
                );
                assert_eq!(
                    e.pull_at_point(X, expected[0].unwrap(), &points[i])
                        .unwrap(),
                    [row]
                );
            }
        };
        check(&d.0, true);
        #[cfg(all(unix, feature = "crashsim"))]
        for sub in ["after", "both", "mixed"] {
            check(path.join(sub).to_str().unwrap(), sub != "after");
        }
    }
}

#[cfg(feature = "crashsim")]
#[test]
fn a_writer_with_only_a_reserved_time_prevents_capture() {
    let (_d, e) = create("busy", true, false);
    e.history_test_hold_write(X, true).unwrap();
    assert_eq!(e.history_point(&[Y, X]), Err(HistoryPointError::Busy));
    assert!(e.history_point(&[Y]).is_ok());
    e.history_test_hold_write(X, false).unwrap();
    assert!(e.history_point(&[X, Y]).is_ok());
}
