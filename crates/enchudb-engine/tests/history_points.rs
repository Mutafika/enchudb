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

// ── #1131: 履歴に入らなかった変更を列ごとに覚える ──

const Z: &str = "other.z";
const L: &str = "t.l";

/// t.x と t.y と t.l (区間は 16 件) に履歴、other.z は履歴なし。
fn gap_db(tag: &str, wal: bool) -> (Db, Arc<Engine>) {
    let d = directory(tag);
    let e = gap_db_at(&d.0, wal, 4);
    (d, e)
}

/// 区間は 2^`shift` 件。
fn gap_db_at(path: &str, wal: bool, shift: u32) -> Arc<Engine> {
    gap_db_with(path, wal, shift, false)
}

fn gap_db_with(path: &str, wal: bool, shift: u32, sync: bool) -> Arc<Engine> {
    let mut e = Engine::create_with_capacity(path, 4096).unwrap();
    e.define_table("t", 8).unwrap();
    e.define_himo_in("t", "x", ValueType::Number, 0).unwrap();
    e.define_himo_in("t", "y", ValueType::Number, 0).unwrap();
    e.define_himo_in("t", "l", ValueType::Leaf, 0).unwrap();
    e.define_table("other", 256).unwrap();
    e.define_himo_in("other", "z", ValueType::Number, 0).unwrap();
    if sync {
        e.set_peer_id(7);
        e.enable_sync_tables().unwrap();
    }
    e.flush().unwrap();
    e.persist_tables().unwrap();
    for c in [X, Y, L] {
        e.declare_history_with_sections(c, shift).unwrap();
    }
    if wal {
        Engine::concurrentize_with_oplog(e, WAL).unwrap()
    } else {
        Engine::concurrentize(e)
    }
}

/// 列の区間の file の名前を directory で塞ぐ (root でも作れない)。
struct Block(Vec<std::path::PathBuf>);
impl Block {
    fn new(db: &str, e: &Engine, col: &str, sections: std::ops::Range<u32>) -> Self {
        let id = e.himo_id(col).unwrap();
        let paths: Vec<_> = sections
            .map(|k| std::path::Path::new(db).join(format!("hist/{id:04}.{k:06}.sec")))
            .collect();
        for p in &paths {
            std::fs::create_dir(p).unwrap();
        }
        Block(paths)
    }
}
impl Drop for Block {
    fn drop(&mut self) {
        for p in &self.0 {
            let _ = std::fs::remove_dir(p);
        }
    }
}

fn space_faults(e: &Engine) -> u64 {
    e.fault_count(enchudb_engine::engine::FaultKind::DiskSpace)
}

/// 控えの時点の値・値の行集合と、今の時点の履歴の最新が cell と合う (`rows` は書いた行の全部、消えた行も)。
fn agrees(e: &Engine, col: &str, rows: &[u64]) -> HistoryPoint {
    let p = e.history_point(&[col]).unwrap();
    let now = e.history_clock(col).unwrap();
    for &r in rows {
        let cell = if e.is_live(r) { e.get(r, col) } else { None };
        assert_eq!(e.value_at_point(r, col, &p).unwrap().value, cell);
        assert_eq!(e.value_at(r, col, now).unwrap().value, cell);
        assert_eq!(e.history(r, col).unwrap().last().and_then(|c| c.value), cell);
        for v in 0..64 {
            let has = e.pull_at_point(col, v, &p).unwrap().contains(&r);
            assert_eq!(has, cell == Some(v), "row {r:#x} value {v}");
        }
    }
    p
}

/// A: 関係ない表の書き込みが断られても、控えは断らない。
#[test]
fn a_refused_write_elsewhere_does_not_refuse_points() {
    let (_d, e) = gap_db("elsewhere", true);
    let r = e.entity_in("t").unwrap();
    let o = e.entity_in("other").unwrap();
    let id = |c| e.himo_id(c).unwrap() as u16;
    e.try_tie_to_by_id(r, id(X), 1u32).unwrap();
    e.set_space_margin(u64::MAX / 2);
    assert!(e.try_tie_to_by_id(o, id(Z), 1u32).is_err());
    e.set_space_margin(0);
    assert!(space_faults(&e) > 0, "前提: 空き不足で断られた");
    e.try_tie_to_by_id(o, id(Z), 2u32).unwrap();
    e.try_tie_to_by_id(r, id(X), 2u32).unwrap();
    assert_eq!(e.history_gap(X).unwrap(), (0, None));
    agrees(&e, X, &[r]);
}

/// B: 最後の変更が抜けたまま、きれいに閉じて開き直す。選んだ列だけを断り、開く時に揃える。
#[test]
fn a_missing_last_change_is_settled_after_a_clean_reopen() {
    for wal in [false, true] {
        let (d, e) = gap_db("last", wal);
        let rows = [e.entity_in("t").unwrap(), e.entity_in("t").unwrap()];
        e.tie_to(rows[1], X, 60u32);
        let block = Block::new(&d.0, &e, X, 1..4);
        for i in 1..=20u32 {
            e.tie_to(rows[0], X, i);
            e.tie_to(rows[0], Y, i);
        }
        e.try_delete(rows[1]).unwrap();
        assert!(!e.is_live(rows[1]));
        assert_eq!(e.get(rows[0], X), Some(20));
        assert_eq!(e.history(rows[0], X).unwrap().last().unwrap().value, Some(15), "前提: 本当に抜けた");
        assert_eq!(e.history(rows[1], X).unwrap().len(), 1, "前提: 削除も抜けた");
        for cols in [&[X][..], &[Y, X]] {
            assert_eq!(e.history_point(cols), Err(HistoryPointError::Unavailable));
        }
        agrees(&e, Y, &rows[..1]);
        let (since, healed) = e.history_gap(X).unwrap();
        assert!(since > e.history(rows[0], X).unwrap().last().unwrap().time && healed.is_none());
        drop(e);
        drop(block);
        // 印は disk にある
        let id = 0;
        let raw = std::fs::read(format!("{}/hist/{id:04}.seg", d.0)).unwrap();
        assert_eq!(raw[176..184], since.to_le_bytes());
        for _ in 0..2 {
            let e = Engine::open_concurrent_with_oplog(&d.0, WAL).unwrap();
            assert_eq!(e.history_heads_loaded(X), Ok(true), "前提: きれいに閉じた");
            let (left, healed) = e.history_gap(X).unwrap();
            assert_eq!(left, 0);
            let (from, to) = healed.unwrap();
            assert!(from == since && to >= from);
            let p = agrees(&e, X, &rows);
            // 揃えた所は 「遅くとも」
            assert!(e.history(rows[0], X).unwrap().last().unwrap().observed);
            e.tie_to(rows[0], X, 20u32);
            assert_eq!(e.value_at_point(rows[0], X, &p).unwrap().value, Some(20));
            assert_eq!(e.history_gap(Y).unwrap(), (0, None));
        }
    }
}

/// 控えの無い sync する DB: 今の時点の履歴の答えが cell と合う (`rows` は書いた行の全部、消えた行も)。
fn agrees_now(e: &Engine, col: &str, rows: &[u64]) {
    for &r in rows {
        let cell = if e.is_live(r) { e.get(r, col) } else { None };
        assert_eq!(e.value_at(r, col, u64::MAX).unwrap().value, cell, "row {r:#x}");
        assert_eq!(e.history(r, col).unwrap().last().and_then(|c| c.value), cell, "row {r:#x}");
        for v in 0..64 {
            let has = e.pull_at(col, v, u64::MAX).unwrap().contains(&r);
            assert_eq!(has, cell == Some(v), "row {r:#x} value {v}");
        }
    }
}

/// #1138: sync する DB は控えを取れないが、抜けは同じように覚えて、きれいに閉じて開き直した時に揃える。
/// 上書き・外す・行の削除・Leaf の本文。
#[test]
fn a_synced_column_settles_missing_changes_at_the_next_open() {
    let d = directory("synced-gap");
    let e = gap_db_with(&d.0, true, 4, true);
    let rows: Vec<u64> = (0..4).map(|_| e.entity_in("t").unwrap()).collect();
    for i in 0..4u32 {
        rows.iter().for_each(|&r| e.tie_to(r, X, i + 1));
    }
    for i in 0..16 {
        e.tie_text_to(rows[0], L, &format!("text {i}"));
    }
    e.tie_to(rows[0], Y, 5u32);
    let blocks = (Block::new(&d.0, &e, X, 1..2), Block::new(&d.0, &e, L, 1..2));
    e.tie_to(rows[0], X, 40u32);
    e.tie_to(rows[0], X, 41u32);
    e.untie(rows[1], X);
    e.try_delete(rows[2]).unwrap();
    e.tie_text_to(rows[0], L, "last");
    assert!(rows[..3].iter().all(|&r| e.history(r, X).unwrap().len() == 4), "前提: 本当に抜けた");
    assert_eq!(e.history(rows[0], L).unwrap().len(), 16, "前提: Leaf も抜けた");
    assert_ne!(e.history_gap(X).unwrap().0, 0);
    assert_ne!(e.history_gap(L).unwrap().0, 0);
    assert_eq!(e.history_gap(Y).unwrap(), (0, None), "抜けていない列に印が立った");
    assert_eq!(e.history_point(&[X]), Err(HistoryPointError::Unsupported));
    drop(e);
    drop(blocks);
    for _ in 0..2 {
        let e = Engine::open_concurrent_with_oplog(&d.0, WAL).unwrap();
        assert_eq!(e.history_heads_loaded(X), Ok(true), "前提: きれいに閉じた");
        agrees_now(&e, X, &rows);
        assert_eq!(e.get(rows[0], X), Some(41));
        assert_eq!(e.get_text(rows[0], L), Some(&b"last"[..]));
        // 最後の値だけを 1 件足す。抜けていない行と、2 回目に開いた時は増えない
        assert_eq!(rows.iter().map(|&r| e.history(r, X).unwrap().len()).collect::<Vec<_>>(), [5, 5, 5, 4]);
        let body = e.history(rows[0], L).unwrap();
        assert_eq!(body.len(), 17);
        assert_eq!(body[16].value, e.value_at(rows[0], L, u64::MAX).unwrap().value);
        for c in [X, L] {
            let (left, healed) = e.history_gap(c).unwrap();
            assert!(left == 0 && healed.is_some(), "{c}: 揃えたのに印が残った");
        }
        assert_eq!(e.history_gap(Y).unwrap(), (0, None));
    }
}

/// #1138: 揃える時に列の file を開けなくても、開く所で止まらず、印を残して次に開いた時に揃える。
#[cfg(unix)]
#[test]
fn a_synced_column_that_cannot_be_read_keeps_its_gap() {
    let d = directory("synced-unreadable");
    let e = gap_db_with(&d.0, true, 4, true);
    let r = e.entity_in("t").unwrap();
    for i in 0..16u32 {
        e.tie_to(r, X, i);
    }
    let block = Block::new(&d.0, &e, X, 1..2);
    e.tie_to(r, X, 50u32);
    let id = e.himo_id(X).unwrap();
    drop(e);
    drop(block);
    // 大きさは見えるが開けない file (root は開けてしまうので、その環境では確かめられない)
    let file = format!("{}/himo/{id:04}.seg", d.0);
    let mode = |m: u32| std::fs::set_permissions(&file, std::os::unix::fs::PermissionsExt::from_mode(m)).unwrap();
    mode(0);
    if std::fs::File::open(&file).is_ok() {
        return mode(0o644);
    }
    let e = Engine::open_concurrent_with_oplog(&d.0, WAL);
    mode(0o644);
    let e = e.unwrap();
    assert_ne!(e.history_gap(X).unwrap().0, 0, "見ていないのに印を下ろした");
    drop(e);
    let e = Engine::open_concurrent_with_oplog(&d.0, WAL).unwrap();
    assert_eq!(e.history_gap(X).unwrap().0, 0);
    assert_eq!(e.get(r, X), Some(50));
    agrees_now(&e, X, &[r]);
}

/// 開き直さなくても、空きが戻れば次の控えで揃う。まだ戻っていなければ断り続ける。
#[test]
fn a_gap_is_settled_without_reopening() {
    for wal in [false, true] {
        let (d, e) = gap_db("online", wal);
        let mut rows: Vec<u64> = (0..8).map(|_| e.entity_in("t").unwrap()).collect();
        for (i, &r) in rows.iter().enumerate() {
            e.tie_to(r, X, i as u32);
        }
        let block = Block::new(&d.0, &e, X, 1..8);
        for i in 10..14u32 {
            for &r in &rows {
                e.tie_to(r, X, i);
            }
        }
        e.untie(rows[2], X);
        // 消した行と、その場所を使い回した行
        e.try_delete(rows[3]).unwrap();
        let again = e.entity_in("t").unwrap();
        assert_ne!(again, rows[3]);
        rows.push(again);
        e.tie_to(again, X, 33u32);
        let settled = e.history_clock(X).unwrap();
        let before: Vec<_> = rows.iter().map(|&r| e.value_at(r, X, settled).unwrap().value).collect();
        assert_ne!(before[0], e.get(rows[0], X), "前提: 本当に抜けた");
        for _ in 0..3 {
            assert_eq!(e.history_point(&[X]), Err(HistoryPointError::Unavailable));
        }
        drop(block);
        // 行の lock も待たない: 控えている間も書ける
        agrees(&e, X, &rows);
        assert_eq!(e.history_gap(X).unwrap().0, 0);
        // 揃える前の確定の線より前の答えは変えない
        let after: Vec<_> = rows.iter().map(|&r| e.value_at(r, X, settled).unwrap().value).collect();
        assert_eq!(before, after);
        e.tie_to(rows[0], X, 40u32);
        agrees(&e, X, &rows);
        drop(e);
        agrees(&Engine::open_concurrent_with_oplog(&d.0, WAL).unwrap(), X, &rows);
    }
}

/// 開き直しても、まだ揃えられなければ断り続ける (Leaf の本文の置き場を塞いで、開く時の突き合わせを失敗させる)。
#[test]
fn a_gap_stays_until_a_reopened_db_can_settle_it() {
    let (d, e) = gap_db("leaf", true);
    let r = e.entity_in("t").unwrap();
    let id = e.himo_id(L).unwrap();
    for i in 0..16 {
        e.tie_text_to(r, L, &format!("text {i}"));
    }
    let block = Block::new(&d.0, &e, L, 1..2);
    e.tie_text_to(r, L, "last");
    assert_eq!(e.get_text(r, L), Some(&b"last"[..]));
    assert_eq!(e.history(r, L).unwrap().len(), 16, "前提: 本当に抜けた");
    assert_eq!(e.history_point(&[L]), Err(HistoryPointError::Unavailable));
    drop(e);
    drop(block);
    let dir = std::path::Path::new(&d.0).join(format!("hist/{id:04}.leaf"));
    let kept = std::path::Path::new(&d.0).join("kept");
    std::fs::rename(&dir, &kept).unwrap();
    std::fs::write(&dir, b"").unwrap();
    let e = Engine::open_concurrent_with_oplog(&d.0, WAL).unwrap();
    assert_eq!(e.history(r, L).unwrap().len(), 16, "前提: まだ揃えられない");
    for _ in 0..2 {
        assert_eq!(e.history_point(&[L]), Err(HistoryPointError::Unavailable));
    }
    assert!(e.history_point(&[X]).is_ok());
    std::fs::remove_file(&dir).unwrap();
    std::fs::rename(&kept, &dir).unwrap();
    let p = e.history_point(&[L]).unwrap();
    assert_eq!(e.history(r, L).unwrap().len(), 17);
    let last = e.history(r, L).unwrap()[16].value;
    assert!(last.is_some() && e.value_at_point(r, L, &p).unwrap().value == last);
}

/// 書き手と並んで: 控えが取れたら、呼ぶ前に終わっていた書き込みは必ず入っている。
#[test]
fn points_never_miss_a_finished_write_while_gaps_come_and_go() {
    for wal in [false, true] {
        let d = directory("gap-race");
        let e = gap_db_at(&d.0, wal, 8);
        let rows: Vec<_> = (0..3).map(|_| e.entity_in("t").unwrap()).collect();
        for &r in &rows {
            e.tie_to(r, X, 0u32);
        }
        let stop = std::sync::atomic::AtomicBool::new(false);
        let (mut ok, mut refused) = (0, 0);
        std::thread::scope(|s| {
            for &r in &rows {
                let (e, stop) = (&e, &stop);
                s.spawn(move || {
                    for i in 1..200_000u32 {
                        if stop.load(std::sync::atomic::Ordering::Relaxed) {
                            break;
                        }
                        e.tie_to(r, X, i);
                        if i % 4 == 0 {
                            std::thread::yield_now();
                        }
                    }
                });
            }
            let id = e.himo_id(X).unwrap();
            let end = std::time::Instant::now() + std::time::Duration::from_secs(3);
            while std::time::Instant::now() < end {
                // 今の少し先の区間を塞ぐ
                let k = std::fs::read_dir(format!("{}/hist", d.0))
                    .unwrap()
                    .filter_map(|f| {
                        let name = f.unwrap().file_name().into_string().unwrap();
                        name.strip_prefix(&format!("{id:04}."))?.strip_suffix(".sec")?.parse::<u64>().ok()
                    })
                    .max()
                    .unwrap();
                let paths: Vec<_> = (k + 1..k + 4)
                    .map(|k| format!("{}/hist/{id:04}.{k:06}.sec", d.0))
                    .filter(|p| std::fs::create_dir(p).is_ok())
                    .collect();
                for n in 0..60 {
                    if n == 30 {
                        paths.iter().for_each(|p| std::fs::remove_dir(p).unwrap());
                    }
                    let low: Vec<_> = rows.iter().map(|&r| e.get(r, X).unwrap()).collect();
                    match e.history_point(&[X]) {
                        Ok(p) => {
                            ok += 1;
                            for (&r, low) in rows.iter().zip(low) {
                                let v = e.value_at_point(r, X, &p).unwrap().value.unwrap();
                                assert!(v >= low, "控えが終わった書き込みを落とした: {v} < {low}");
                            }
                        }
                        Err(HistoryPointError::Busy) => {}
                        Err(HistoryPointError::Unavailable) => refused += 1,
                        Err(e) => panic!("{e}"),
                    }
                }
            }
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
        });
        assert!(ok > 0 && space_faults(&e) > 0, "前提: 控えも抜けもあった ({ok} / {refused})");
        assert!(e.history_gap(X).unwrap().1.is_some(), "前提: 揃えた");
        let p = e.history_point(&[X]).unwrap();
        for &r in &rows {
            assert_eq!(e.value_at_point(r, X, &p).unwrap().value, e.get(r, X));
        }
    }
}

/// cell も断られた変更は抜けではない。履歴だけに入って戻せなければ抜け。
#[cfg(feature = "crashsim")]
#[test]
fn only_a_changed_cell_makes_a_gap() {
    for wal in [false, true] {
        let (d, e) = gap_db("cell", wal);
        let r = e.entity_in("t").unwrap();
        for i in 0..16u32 {
            e.tie_to(r, X, i);
        }
        let block = Block::new(&d.0, &e, X, 1..2);
        e.history_test_fail_next_cell_write(X).unwrap();
        e.tie_to(r, X, 50u32);
        // 今と同じ値の書き直しも変更ではない
        e.tie_to(r, X, 15u32);
        assert_eq!(e.get(r, X), Some(15));
        assert!(space_faults(&e) >= 2, "前提: 履歴にも足せなかった");
        agrees(&e, X, &[r]);
        assert_eq!(e.history_gap(X).unwrap(), (0, None));
        drop(block);
        for i in 0..15u32 {
            e.tie_to(r, Y, i);
        }
        let _block = Block::new(&d.0, &e, Y, 1..4);
        // 16 件目は入り、戻す 17 件目が入らない
        e.history_test_fail_next_cell_write(Y).unwrap();
        e.tie_to(r, Y, 50u32);
        assert_eq!(e.get(r, Y), Some(14));
        assert_eq!(e.history(r, Y).unwrap().last().unwrap().value, Some(50));
        assert_eq!(e.history_point(&[Y]), Err(HistoryPointError::Unavailable));
    }
}

/// 電源断と I/O の失敗: 抜けた後の書き出し・閉じる・開き直して揃える途中の、どの点でも
/// 「抜けているのに Ok」 が無い。sync する DB は控えが無いので、印が下りた後の今の答えが cell と合う事を見る (#1138)。
#[cfg(all(unix, feature = "crashsim"))]
#[test]
fn power_loss_and_errors_around_a_gap() {
    use std::path::Path;
    const CHILD: &str = "ENCHU_GAP_CHILD";
    const NAME: &str = "power_loss_and_errors_around_a_gap";
    if let Ok(mode) = std::env::var(CHILD) {
        enchudb_oplog::crashsim::start();
        let e = gap_db_with("db", mode != "local", 4, mode == "sync");
        let rows = [e.entity_in("t").unwrap(), e.entity_in("t").unwrap()];
        std::fs::write("rows", rows.map(u64::to_le_bytes).concat()).unwrap();
        for i in 0..8u32 {
            rows.iter().for_each(|&r| e.tie_to(r, X, i));
        }
        let sync = |e: &Engine| if mode == "local" { e.flush_clean() } else { e.oplog_sync() };
        if sync(&e).is_err() {
            std::process::exit(0); // 背景の書き出しの分だけ点がずれ、抜けを作る前に当たった回
        }
        let block = Block::new("db", &e, X, 1..2);
        std::fs::write("gap_at", enchudb_oplog::fault::count().to_string()).unwrap();
        e.tie_to(rows[0], X, 41u32);
        e.tie_to(rows[1], X, 42u32);
        assert_ne!(e.history_gap(X).unwrap().0, 0, "前提: 本当に抜けた");
        let _ = sync(&e);
        e.tie_to(rows[0], X, 43u32);
        drop(e);
        drop(block);
        std::fs::write("reopen_at", enchudb_oplog::fault::count().to_string()).unwrap();
        if mode == "sync" {
            // 1 回だけの失敗: もう一度開けば揃う。列や版数の segment を初めて触る所で開けないと panic する (#534) ので、
            // それも 「開けなかった」 と同じに扱う。答えの比べは外でする (食い違いの panic は隠さない)
            let settled = (0..3).any(|_| {
                let opened = std::panic::catch_unwind(|| {
                    let e = Engine::open_concurrent_with_oplog("db", WAL).ok()?;
                    let _ = (e.get(rows[0], X), e.history_gap(X).unwrap());
                    Some(e)
                });
                let Ok(Some(e)) = opened else { return false };
                let settled = e.history_gap(X).unwrap().0 == 0;
                if settled {
                    agrees_now(&e, X, &rows);
                }
                settled
            });
            assert!(settled, "失敗が無くなっても揃わない");
        } else if let Ok(e) = Engine::open_concurrent_with_oplog("db", WAL) {
            match e.history_point(&[X]) {
                Ok(_) => drop(agrees(&e, X, &rows)),
                // 1 回だけの失敗: もう一度控えれば揃う
                Err(HistoryPointError::Unavailable) => drop(agrees(&e, X, &rows)),
                Err(err) => panic!("{err}"),
            }
        }
        std::process::exit(0);
    }
    let run = |root: &str, mode: &str, fault: &str, at: u64| {
        std::fs::create_dir(root).unwrap();
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", NAME, "--nocapture"])
            .current_dir(root)
            .env(CHILD, mode)
            .env("ENCHU_FAULT_AT", at.to_string())
            .env("ENCHU_FAULT_MODE", fault)
            .env("ENCHU_FAULT_ROOT", "db")
            .env("ENCHU_FAULT_OUT", "image")
            .env("ENCHU_FAULT_TRACE", "trace")
            .output()
            .unwrap();
        (out.status.code(), String::from_utf8_lossy(&out.stderr).into_owned())
    };
    let number = |p: String| std::fs::read_to_string(p).unwrap().parse::<u64>().unwrap();
    for mode in ["wal", "local", "sync"] {
        let d = directory(&format!("gap-loss-{mode}"));
        std::fs::create_dir(&d.0).unwrap();
        let base = format!("{}/base", d.0);
        let (code, err) = run(&base, mode, "error", 0);
        assert_eq!(code, Some(0), "{err}");
        let trace = std::fs::read_to_string(format!("{base}/trace")).unwrap();
        for site in ["history.gap.entries", "history.gap.clear", "history.gap.header"] {
            assert!(trace.contains(site), "前提: {site} を通る");
        }
        let (first, last) = (number(format!("{base}/gap_at")) + 1, trace.lines().count() as u64);
        // 点の名前ごとに、開き直す前と後のそれぞれで均等に 3 つまで。抜けの印の点は全部
        let reopen = number(format!("{base}/reopen_at"));
        let mut sites = std::collections::BTreeMap::<_, Vec<u64>>::new();
        for (n, line) in (1..).zip(trace.lines()).skip(first as usize - 1) {
            sites.entry((n > reopen, line.split_once('\t').unwrap().1)).or_default().push(n);
        }
        let points: Vec<u64> = sites
            .into_iter()
            .flat_map(|((_, site), at)| {
                let k = if site.starts_with("history.") { at.len() } else { at.len().min(3) };
                (0..k).map(|i| at[i * (at.len() - 1) / (k - 1).max(1)]).collect::<Vec<_>>()
            })
            .collect();
        assert!(points.iter().all(|n| (first..=last).contains(n)));
        let next = std::sync::atomic::AtomicUsize::new(0);
        let images = std::sync::atomic::AtomicU64::new(0);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    loop {
                        let Some(&n) = points.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)) else { return };
                        let root = format!("{}/error-{n}", d.0);
                        let (code, err) = run(&root, mode, "error", n);
                        assert_eq!(code, Some(0), "{mode} error #{n}: {err}");
                        std::fs::remove_dir_all(&root).unwrap();
                        let root = format!("{}/lost-{n}", d.0);
                        let (code, err) = run(&root, mode, "lost", n);
                        if code == Some(0) {
                            continue; // 背景の書き出しの分だけ点が少なかった回
                        }
                        assert_eq!(code, Some(enchudb_oplog::fault::EXIT_CODE), "{mode} lost #{n}: {err}");
                        images.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let image = format!("{root}/image");
                        let _ = std::fs::remove_dir(format!("{image}/hist/0000.000001.sec"));
                        if Path::new(&format!("{root}/reopen_at")).exists() {
                            // 開く前の byte: 印が下りているなら、足した entry はもう届いている
                            let gap = &std::fs::read(format!("{image}/hist/0000.seg")).unwrap()[176..184];
                            let mut entries = Vec::new();
                            for f in std::fs::read_dir(format!("{image}/hist")).unwrap() {
                                let p = f.unwrap().path();
                                if p.file_name().unwrap().to_str().unwrap().starts_with("0000.0") {
                                    entries.extend(std::fs::read(p).unwrap());
                                }
                            }
                            let has = |v: u64| entries.chunks_exact(64).any(|x| x[7] & 0x80 != 0 && x[40..48] == v.to_le_bytes());
                            assert!(gap != [0; 8] || (has(43) && has(42)), "{mode} lost #{n}: 揃う前に印が下りた: {err}");
                        }
                        let rows: Vec<u64> = std::fs::read(format!("{root}/rows"))
                            .unwrap()
                            .chunks_exact(8)
                            .map(|b| u64::from_le_bytes(b.try_into().unwrap()))
                            .collect();
                        let e = Engine::open_concurrent_with_oplog(&image, WAL).unwrap();
                        if mode == "sync" {
                            assert_eq!(e.history_gap(X).unwrap().0, 0, "{mode} lost #{n}: 揃わない");
                            agrees_now(&e, X, &rows);
                        } else {
                            agrees(&e, X, &rows);
                        }
                        drop(e);
                        std::fs::remove_dir_all(&root).unwrap();
                    }
                });
            }
        });
        assert!(images.into_inner() >= 20, "前提: 像を撮った");
    }
}
