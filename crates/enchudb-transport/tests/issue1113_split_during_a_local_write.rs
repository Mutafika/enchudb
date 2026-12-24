//! #1113: 名前で束ねた行を受信が切り離す間に、 手元の書き手がその行に書いた値を失わない。
//!
//! 切り離しは、 残る側の cell を束ねた identity ごとの控え (カード) に戻す。 前は控えを行の lock の外で取っていたので、 控えを取った後・
//! 行の lock を取る前に書かれた値が古い控えで上書きされた。 書いた端末だけが値を失い、 WAL から配った相手は新しい値を持つ。
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use enchudb::schema::Database;
use enchudb::sync::Syncer;
use enchudb::transport::{InMemoryTransport, Transport};
use enchudb_oplog::Hlc;

struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Peer {
    db: Arc<Database>,
    sync: Syncer,
}

fn make(dir: &Dir, id: u32, tr: &Arc<InMemoryTransport>) -> Peer {
    let mut b = Database::create_with_capacity(dir.0.join(format!("p{id}")).to_str().unwrap(), 1 << 12).unwrap();
    b.table("t").tag("key").tag("title").primary_key("key").build().unwrap();
    b.enable_sync().unwrap();
    let db = b.finish_with_oplog(1 << 20).unwrap();
    db.engine().set_peer_id(id);
    let sync = Syncer::new(db.arc_engine(), tr.clone() as Arc<dyn Transport>);
    Peer { db, sync }
}

impl Peer {
    fn publish(&self) {
        let eng = self.db.engine();
        eng.oplog_commit();
        eng.oplog_sync().unwrap();
        eng.transfer_oplog_to_sync_ops();
        self.sync.publish_since(Hlc::ZERO);
    }
    fn put(&self, key: &str, title: &str) -> u64 {
        self.db.get_table("t").unwrap().upsert().set("key", key).set("title", title).commit().unwrap()
    }
    fn set(&self, row: u64, col: &str, v: &str) {
        self.db.get_table("t").unwrap().entity(row).set(col, v).commit().unwrap();
    }
    fn find(&self, key: &str) -> Option<u64> {
        self.db.get_table("t").unwrap().where_eq("key", key).find().unwrap().first().copied()
    }
    fn rows(&self) -> Vec<String> {
        let t = self.db.get_table("t").unwrap();
        let mut out: Vec<_> =
            t.all().find().unwrap().into_iter().map(|e| format!("{:?}={:?}", t.entity(e).get("key"), t.entity(e).get("title"))).collect();
        out.sort();
        out
    }
}

struct Peers {
    p: [Peer; 3],
    _dir: Dir,
}

fn peers(name: &str) -> Peers {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let dir = Dir(PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("i1113s-{name}-{}-{nanos}", std::process::id())));
    std::fs::create_dir_all(&dir.0).unwrap();
    let tr = Arc::new(InMemoryTransport::new());
    for id in [1, 2, 3] {
        tr.register_peer(id);
    }
    Peers { p: [make(&dir, 1, &tr), make(&dir, 2, &tr), make(&dir, 3, &tr)], _dir: dir }
}

fn later() {
    std::thread::sleep(Duration::from_millis(5));
}

/// 行 `row` を握って `title` を "mine" に書く間に、 端末 3 の record を受ける
fn write_while_receiving(p: &Peer, row: u64) {
    let eng = p.db.arc_engine();
    std::thread::scope(|s| {
        let held = eng.write_row(row);
        let pull = s.spawn(|| p.sync.pull_once(3));
        std::thread::sleep(Duration::from_millis(300)); // 受信が行の lock を待つ所まで
        assert!(!pull.is_finished(), "前提: 受信が行の lock を待っている");
        p.set(row, "title", "mine");
        drop(held);
        pull.join().unwrap();
    });
}

fn all_meet_with(ps: &Peers, want: &[(&str, &str)]) {
    let [p1, p2, p3] = &ps.p;
    for _ in 0..3 {
        for p in &ps.p {
            p.publish();
        }
        for (p, from) in [(p1, [2, 3]), (p2, [1, 3]), (p3, [1, 2])] {
            for f in from {
                p.sync.pull_once(f);
            }
        }
    }
    let want: Vec<String> = want.iter().map(|(k, t)| format!("Some(Text({k:?}))=Some(Text({t:?}))")).collect();
    assert_eq!(p2.rows(), want, "端末 2");
    assert_eq!(p3.rows(), want, "端末 3");
    assert_eq!(p1.rows(), want, "端末 1: 自分が書いた値を失った");
}

/// 改名を受けて切り離す (`split_for_rename`)
#[test]
fn a_local_write_during_a_split_by_rename_is_kept() {
    let ps = peers("rename");
    let [p1, p2, p3] = &ps.p;
    // 端末 1 の k0 を端末 3 が k1 に改名する。 その後に、 どちらも知らない端末 2 が k0 を作る (= 別のデッキ)
    let mine = p1.put("k0", "old");
    p1.publish();
    p3.sync.pull_once(1);
    p3.set(p3.find("k0").expect("前提: 端末 3 に届いた"), "key", "k1");
    later();
    p2.put("k0", "two");
    p2.publish();
    p3.publish();
    // 端末 1 は端末 2 の k0 を先に受けるので、 改名を知るまでは自分の k0 と 1 行に束ねる
    p1.sync.pull_once(2);
    assert_eq!(p1.rows().len(), 1, "前提: 1 行に束ねた");
    write_while_receiving(p1, mine);
    all_meet_with(&ps, &[("k0", "two"), ("k1", "mine")]);
}

/// 束ねた早い方の行の削除を受けて切り離す (`split_later_identities`)
#[test]
fn a_local_write_during_a_split_by_delete_is_kept() {
    let ps = peers("delete");
    let [p1, p2, p3] = &ps.p;
    // 端末 2 の k0 を端末 3 が消す。 その後に、 どちらも知らない端末 1 が k0 を作る (= 別のデッキ)
    p2.put("k0", "two");
    p2.publish();
    p3.sync.pull_once(2);
    let t = p3.db.get_table("t").unwrap();
    t.entity(p3.find("k0").expect("前提: 端末 3 に届いた")).delete().unwrap();
    later();
    let mine = p1.put("k0", "old");
    p3.publish();
    p1.sync.pull_once(2);
    assert_eq!(p1.rows().len(), 1, "前提: 1 行に束ねた");
    write_while_receiving(p1, mine);
    all_meet_with(&ps, &[("k0", "mine")]);
}

/// 改名を受けて、 同じ名前の別の行を畳む (`merge_entity_into`)。 書くのは畳まれる側の行
#[test]
fn a_local_write_during_a_fold_is_kept() {
    let ps = peers("fold");
    let [p1, p2, p3] = &ps.p;
    // 端末 1 の ka を、 kb を知らない端末 3 が kb に改名する。 端末 1 には端末 2 の kb が居る
    p1.put("ka", "own");
    p1.publish();
    p3.sync.pull_once(1);
    p2.put("kb", "two");
    p2.publish();
    p1.sync.pull_once(2);
    later();
    p3.set(p3.find("ka").expect("前提: 端末 3 に届いた"), "key", "kb");
    p3.publish();
    let theirs = p1.find("kb").expect("前提: 端末 2 の行が届いた");
    write_while_receiving(p1, theirs);
    all_meet_with(&ps, &[("kb", "mine")]);
}

/// 手元の改名 / 作成が 「同じ名前の行は無い」 と見てから書くまでの間に、 受信が同じ名前の行を入れる。 名前が同じなら同じ行 (1 行に畳む)
#[test]
fn a_local_rename_racing_with_a_received_name_folds() {
    let ps = peers("dup");
    let [p1, p2, _] = &ps.p;
    let mine = p1.put("a", "mine");
    p2.put("k", "two");
    p2.publish();
    let eng = p1.db.arc_engine();
    std::thread::scope(|s| {
        let held = eng.write_row(mine);
        let rename = s.spawn(|| p1.set(mine, "key", "k")); // 名前を確かめた後、 行の lock で待つ
        std::thread::sleep(Duration::from_millis(300));
        assert!(!rename.is_finished(), "前提: 改名が行の lock を待っている");
        s.spawn(|| p1.sync.pull_once(2)).join().unwrap(); // 行を握った thread からは受信を呼ばない (`write_row` の doc)
        assert!(p1.find("k").is_some(), "前提: 端末 2 の行が入った");
        drop(held);
        rename.join().unwrap();
    });
    assert_eq!(p1.rows().len(), 1, "同じ名前の行が 2 つ残った: {:?}", p1.rows());
}
