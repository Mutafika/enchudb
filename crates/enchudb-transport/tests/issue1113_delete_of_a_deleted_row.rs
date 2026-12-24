//! #1113: 消えた行の番号でもう一度 `delete` を呼んでも、 何も起きない (削除の record を配らない)。
//!
//! 2 本の thread が同じ行を引いてから消すと、 2 本目は消えた行を消す。 前は、 場所の使い回しがまだ無い DB (行の番号に世代が無い) では
//! 2 本目も新しい時刻の Delete を WAL に積んだ。 受け手はその時刻で名前の削除を広げるので、 2 回の削除の間に同じ名前で作り直した行が
//! 片方の端末でだけ消えた。
use std::path::PathBuf;
use std::sync::Arc;

use enchudb::schema::Database;
use enchudb::sync::Syncer;
use enchudb::transport::{InMemoryTransport, Transport};
use enchudb_oplog::{Hlc, oplog::DecodedOp};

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
    fn find(&self, key: &str) -> Option<u64> {
        self.db.get_table("t").unwrap().where_eq("key", key).find().unwrap().first().copied()
    }
    fn delete(&self, row: u64) {
        self.db.get_table("t").unwrap().entity(row).delete().unwrap();
    }
    fn rows(&self) -> Vec<String> {
        let t = self.db.get_table("t").unwrap();
        let mut out: Vec<_> =
            t.all().find().unwrap().into_iter().map(|e| format!("{:?}={:?}", t.entity(e).get("key"), t.entity(e).get("title"))).collect();
        out.sort();
        out
    }
}

/// 送って受けるのを、 受ける物が無くなるまで
fn meet(a: &Peer, b: &Peer) {
    for _ in 0..20 {
        a.publish();
        b.publish();
        if a.sync.pull_once(2).received + b.sync.pull_once(1).received == 0 {
            return;
        }
    }
    panic!("静まらない");
}

fn deletes(tr: &InMemoryTransport) -> usize {
    [1, 2].iter().flat_map(|&a| tr.pull_as_multi(10, a, &[])).filter(|r| matches!(r.op, DecodedOp::Delete { .. })).count()
}

/// `first`: 1 回目に消す端末、 `again`: 作り直す端末。 2 回目に消すのは、 いつも消える前の番号を持っている端末 1
fn second_delete(first: u32, again: u32) {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let dir = Dir(PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("i1113-{}-{first}{again}-{nanos}", std::process::id())));
    std::fs::create_dir_all(&dir.0).unwrap();
    let tr = Arc::new(InMemoryTransport::new());
    for id in [1, 2, 10] {
        tr.register_peer(id);
    }
    let (p1, p2) = (make(&dir, 1, &tr), make(&dir, 2, &tr));
    let at = |id| if id == 1 { &p1 } else { &p2 };

    let old = p1.put("k0", "old");
    meet(&p1, &p2);
    at(first).delete(at(first).find("k0").unwrap());
    meet(&p1, &p2);
    assert_eq!((p1.rows(), p2.rows()), (vec![], vec![]), "前提: 消えた");

    at(again).put("k0", "new");
    meet(&p1, &p2);
    assert_eq!((p1.rows().len(), p2.rows().len()), (1, 1), "前提: 作り直した行が両方に居る");

    p1.delete(old);
    meet(&p1, &p2);
    let want = p1.rows();
    assert_eq!(want.len(), 1, "作り直した行は、 前の行の番号では消えない");
    assert_eq!(want, p2.rows(), "消えた行をもう一度消したら、 端末の答えが割れた");
    assert_eq!(deletes(&tr), 1, "消えた行の 2 回目の削除を配った");
}

#[test]
fn own_row_deleted_twice_and_recreated_here() {
    second_delete(1, 1);
}

#[test]
fn own_row_deleted_twice_and_recreated_there() {
    second_delete(1, 2);
}

#[test]
fn row_deleted_there_then_here_and_recreated_here() {
    second_delete(2, 1);
}

#[test]
fn row_deleted_there_then_here_and_recreated_there() {
    second_delete(2, 2);
}
