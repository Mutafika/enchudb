//! #1141: 書き手を閉じた時、 別の thread が起こした子 process が lock file の fd の写しを持っていても、 lock はその場で外れる。
//!
//! 子は fork から exec まで親の fd を全部写して持つ (CLOEXEC が効くのは exec の時)。 flock は写しが全部閉じるまで残るので、
//! close だけに任せると、 閉じた直後の `open_immutable` が 「書き手が居る」 と断り、 次の書き手は子が exec するまで待った。
//! 子を exec の手前で止めて、 その窓を必ず踏む。
#![cfg(unix)]

use enchudb_engine::{Engine, ValueType};
use enchudb_schema::{Database, TransactionalDatabase};
use std::io::{PipeWriter, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Command, ExitStatus};
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;

/// fork した後、 exec の手前で止まっている子。 落とすと exec へ進ませて、 終わるのを待つ。
struct ForkedChild {
    go: PipeWriter,
    spawner: Option<JoinHandle<std::io::Result<ExitStatus>>>,
}

impl ForkedChild {
    /// 今開いている fd を全部写した子を作る (返った時には fork し終えている)。
    fn hold() -> Self {
        let (mut forked, tell_forked) = std::io::pipe().unwrap();
        let (wait_go, go) = std::io::pipe().unwrap();
        let go_fd = go.as_raw_fd();
        let spawner = std::thread::spawn(move || {
            let mut cmd = Command::new("true");
            // SAFETY: fork と exec の間では read / write / close だけを呼ぶ
            unsafe {
                cmd.pre_exec(move || {
                    // 自分の写しを閉じる (親が途中で死んだら、 読みが EOF で返って先へ進む)
                    drop(OwnedFd::from_raw_fd(go_fd));
                    (&tell_forked).write_all(&[1])?;
                    (&wait_go).read(&mut [0]).map(|_| ())
                });
            }
            cmd.status()
        });
        forked.read_exact(&mut [0]).expect("子が fork していない");
        Self { go, spawner: Some(spawner) }
    }
}

impl Drop for ForkedChild {
    fn drop(&mut self) {
        let _ = self.go.write_all(&[1]);
        let status = self.spawner.take().unwrap().join().unwrap();
        if !std::thread::panicking() {
            assert!(status.unwrap().success(), "子が exec できなかった");
        }
    }
}

fn tmp(tag: &str) -> String {
    let path = std::env::temp_dir().join(format!("enchudb-issue1141-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    path.to_str().unwrap().to_string()
}

/// `f` が子を待たずに返る (子は `f` の外で止まったまま)。
fn without_waiting<T: Send + 'static>(what: &str, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || tx.send(f()));
    rx.recv_timeout(Duration::from_secs(20)).unwrap_or_else(|_| panic!("{what} が子の exec を待っている"))
}

/// 閉じた直後の `open_immutable` は、 子が写しを持っていても開ける。
#[test]
fn open_immutable_right_after_close() {
    let path = tmp("immutable");
    let mut db = Database::create(&path).unwrap();
    db.table("t").number("id").primary_key("id").build().unwrap();
    let child = ForkedChild::hold();
    assert!(Database::open_immutable(&path).is_err(), "対照: 書き手が開いている間は断る");
    drop(db);
    Database::open_immutable(&path).map(drop).expect("書き手は閉じたのに断った");
    drop(child);
    let _ = std::fs::remove_dir_all(&path);
}

/// 次の書き手は子を待たずに開け、 WAL の lock も開いている間持つ (取れないと、 record ごとに取る遅い道に落ちる)。
#[test]
fn next_writer_opens_and_holds_the_wal_lock() {
    let path = tmp("writer");
    let mut eng = Engine::create_standalone(&path).unwrap();
    eng.define_himo("n", ValueType::Number, 0);
    let eng = Engine::concurrentize_with_oplog(eng, 1 << 20).unwrap();
    assert!(eng.oplog().unwrap().session_locked());
    let child = ForkedChild::hold();
    drop(eng);
    let p = path.clone();
    let eng = without_waiting("次の書き手", move || Engine::open_concurrent_with_oplog(&p, 1 << 20).unwrap());
    let holds_wal_lock = eng.oplog().unwrap().session_locked();
    // 確かめる前に子を進ませる: WAL の lock が子に残っていると、 engine の最後の書き込みが子を待って止まる
    drop(child);
    drop(eng);
    assert!(holds_wal_lock, "前の書き手の WAL の lock が子に残っている");
    let _ = std::fs::remove_dir_all(&path);
}

/// `TransactionalDatabase` の次の読みも、 子を待たない。
#[test]
fn transactional_read_right_after_a_transaction() {
    let path = tmp("transaction");
    let store = TransactionalDatabase::create(&path, 1_000).unwrap();
    let child = store
        .transaction(|db| {
            db.table("t").number("id").primary_key("id").build()?;
            Ok(ForkedChild::hold())
        })
        .unwrap();
    let s = store.clone();
    let tables = without_waiting("次の読み", move || s.read(|db| Ok(db.list_tables().len())).unwrap());
    assert_eq!(tables, 1);
    drop(child);
    let _ = std::fs::remove_dir_all(&path);
}
