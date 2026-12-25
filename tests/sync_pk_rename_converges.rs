//! 主キーの改名 (東京 → 新東京) を混ぜても、 受け手が書き手から pull する順によらず同じ答えになるか (PK_IDENTITY_PLAN.md の 11-1 節)。
//!
//! 答えをどう見せるか (改名を知らずに古い名前で作った行を、 改名した行に束ねるか) はここでは決めず、 順によらないことだけを見る
//! (`sync_delete_before_create::newer_write_after_the_delete_lands_the_same_in_any_order` と同じ)。 書き手どうしも、 互いを
//! pull し合った後に同じ答えになるか見る。
//!
//! 束ねは 「受け取った時の今の名前で、 同じ名前の行を引く」 ので、 名前が変わると届く順で答えが割れうる。

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use enchudb::schema::{Database, Value};
use enchudb::sync::Syncer;
use enchudb::transport::{InMemoryTransport, Transport};
use enchudb_oplog::Hlc;

const T: &str = "t";
const OPLOG: usize = 1 << 20;
/// 書き手は 1..=AUTHORS、 受け手は RECEIVER_BASE 以降
const AUTHORS: u32 = 3;
const RECEIVER_BASE: u32 = 10;

/// test ごとの directory。 Drop で消す (DB と Syncer を落とした後に消えるよう、 最初に作って最後に落とす)。
struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("pk-rename-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }

    fn db(&self, id: u32) -> String {
        self.0.join(format!("p{id}")).to_str().unwrap().to_string()
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Peer {
    db: Arc<Database>,
    sync: Syncer,
    /// この peer が upsert で最初に作った行 (`row_of_any`)
    first_row: std::sync::OnceLock<u64>,
}

fn make(dir: &Dir, id: u32, tr: &Arc<InMemoryTransport>) -> Peer {
    make_sized(dir, id, tr, None)
}

/// 表の枠 (行の数) を決めて作る (場所の使い回しを起こす)。
fn make_sized(dir: &Dir, id: u32, tr: &Arc<InMemoryTransport>, rows: Option<u32>) -> Peer {
    let mut b = Database::create_with_capacity(&dir.db(id), 4096).unwrap();
    let t = b.table(T).tag("key").tag("title").primary_key("key");
    match rows {
        Some(n) => t.with_capacity(n).build().unwrap(),
        None => t.build().unwrap(),
    };
    b.enable_sync().unwrap();
    let db = b.finish_with_oplog(OPLOG).unwrap();
    db.engine().set_peer_id(id);
    let sync = Syncer::new(db.arc_engine(), tr.clone() as Arc<dyn Transport>);
    Peer { db, sync, first_row: std::sync::OnceLock::new() }
}

impl Peer {
    /// `tests/issue141_pk_dedupe.rs` の `publish_all` と同じ手順。
    fn publish(&self) {
        let eng = self.db.engine();
        eng.oplog_commit();
        eng.flush_writes();
        eng.oplog_sync().unwrap();
        eng.transfer_oplog_to_sync_ops();
        self.sync.publish_since(Hlc::ZERO);
        later();
    }

    fn pull(&self, from: u32) {
        self.sync.pull_once(from);
    }

    fn upsert(&self, key: &str, title: &str) {
        let e = self.db.get_table(T).unwrap().upsert().set("key", key).set("title", title).commit().unwrap();
        let _ = self.first_row.set(e);
        self.publish();
    }

    fn row_of(&self, key: &str) -> u64 {
        self.db.engine().rebuild();
        let found = self.db.get_table(T).unwrap().where_eq("key", key).find().unwrap();
        assert_eq!(found.len(), 1, "peer {}: 主キー {key} の行が {} 個", self.db.engine().peer_id(), found.len());
        found[0]
    }

    /// 主キーの値を書き換える (改名)。
    fn rename(&self, from: &str, to: &str) {
        let e = self.row_of(from);
        self.db.get_table(T).unwrap().entity(e).set("key", to).commit().unwrap();
        self.publish();
    }

    fn retitle(&self, key: &str, title: &str) {
        let e = self.row_of(key);
        self.db.get_table(T).unwrap().entity(e).set("title", title).commit().unwrap();
        self.publish();
    }

    /// この peer が upsert で最初に作った行 (消えた後でも番号を引くため、 作った時に覚えておく)。
    fn row_of_any(&self) -> u64 {
        self.first_row.get().copied().expect("まだ行を作っていない")
    }

    fn delete(&self, key: &str) {
        let e = self.row_of(key);
        self.db.get_table(T).unwrap().entity(e).delete().unwrap();
        self.publish();
    }

    /// 表の行 (主キーの無い行も) を (key, title) で並べる。
    fn rows(&self) -> Vec<(Option<Value>, Option<Value>)> {
        self.db.engine().rebuild();
        let t = self.db.get_table(T).unwrap();
        let mut out: Vec<_> = t
            .all()
            .find()
            .unwrap()
            .into_iter()
            .map(|e| {
                let r = t.entity(e);
                (r.get("key"), r.get("title"))
            })
            .collect();
        out.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        out
    }
}

/// HLC の順を作る (同じ process の時計なので、 間を空ければ後に書いた方が新しい)。
fn later() {
    std::thread::sleep(Duration::from_millis(3));
}

fn permutations(n: u32) -> Vec<Vec<u32>> {
    if n == 0 {
        return vec![vec![]];
    }
    let mut out = Vec::new();
    for p in permutations(n - 1) {
        for i in 0..=p.len() {
            let mut q = p.clone();
            q.insert(i, n);
            out.push(q);
        }
    }
    out
}

/// 書き手 1..=AUTHORS に `script` を書かせ、 受け手を書き手の全部の順に 1 台ずつ作って pull させる。 書き手どうしも互いを pull する。
/// 答えが全部同じなら None、 割れたら (順, 答え) の並び。
fn run(tag: &str, script: impl Fn(&[Peer])) -> Option<Vec<(String, Vec<(Option<Value>, Option<Value>)>)>> {
    let answers = answers(tag, script);
    let same = answers.iter().all(|(_, x)| *x == answers[0].1);
    if same {
        eprintln!("{tag}: 揃う {:?}", answers[0].1);
        None
    } else {
        Some(answers)
    }
}

/// `run` の中身: 全部の peer の (誰, 答え)。
fn answers(tag: &str, script: impl Fn(&[Peer])) -> Vec<(String, Vec<(Option<Value>, Option<Value>)>)> {
    let dir = Dir::new(tag);
    let orders = permutations(AUTHORS);
    let tr = Arc::new(InMemoryTransport::new());
    for id in 1..=AUTHORS {
        tr.register_peer(id);
    }
    for k in 0..orders.len() as u32 {
        tr.register_peer(RECEIVER_BASE + k);
    }
    let authors: Vec<Peer> = (1..=AUTHORS).map(|id| make(&dir, id, &tr)).collect();
    script(&authors);

    let mut answers = Vec::new();
    for (k, order) in orders.iter().enumerate() {
        let r = make(&dir, RECEIVER_BASE + k as u32, &tr);
        for &from in order {
            r.pull(from);
        }
        answers.push((format!("受け手 {order:?}"), r.rows()));
    }
    // 書き手どうし: 2 周 pull し合う (1 周目に受けた分の書き戻しは無いが、 念のため)
    for _ in 0..2 {
        for a in &authors {
            for from in 1..=AUTHORS {
                if from != a.db.engine().peer_id() {
                    a.pull(from);
                }
            }
        }
    }
    for a in &authors {
        answers.push((format!("書き手 {}", a.db.engine().peer_id()), a.rows()));
    }
    drop(authors);
    answers
}

/// 全部の peer が揃い、 生きている行の主キーが `keys` (昇順) であること。
fn check_keys(tag: &str, script: impl Fn(&[Peer]), keys: &[&str]) {
    let answers = answers(tag, script);
    for (who, rows) in &answers {
        assert_eq!(rows, &answers[0].1, "{tag}: {who} の値が違う (全部: {answers:?})");
    }
    let want: Vec<Option<Value>> = keys.iter().map(|k| Some(Value::Text((*k).into()))).collect();
    for (who, rows) in &answers {
        let mut got: Vec<Option<Value>> = rows.iter().map(|(k, _)| k.clone()).collect();
        got.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        assert_eq!(got, want, "{tag}: {who} の行が違う (全部: {answers:?})");
    }
}

fn check(tag: &str, script: impl Fn(&[Peer])) {
    if let Some(answers) = run(tag, script) {
        let mut msg = format!("{tag}: 届く順で答えが割れる\n");
        for (who, rows) in &answers {
            msg.push_str(&format!("  {who}: {rows:?}\n"));
        }
        panic!("{msg}");
    }
}

/// 対照: 改名なし。 A と B が別々に z を作る (#141)。
#[test]
fn same_name_from_two_authors() {
    check("same", |p| {
        p[0].upsert("z", "a");
        p[1].upsert("z", "b");
    });
}

/// A が z を作って y に改名。 B は A を見ずに z を作る (改名を知らない作成)。
#[test]
fn unaware_create_after_rename() {
    check("unaware-create", |p| {
        p[0].upsert("z", "a");
        p[0].rename("z", "y");
        p[1].upsert("z", "b");
    });
}

/// B は A の z を受けた後、 A の改名を知らずに z の title を書く (eid で書くので同じ行に届くはず)。
#[test]
fn unaware_write_after_rename() {
    check("unaware-write", |p| {
        p[0].upsert("z", "a");
        p[1].pull(1);
        p[0].rename("z", "y");
        p[1].retitle("z", "b");
    });
}

/// A の z を、 既に B が持つ名前 y に改名する。
#[test]
fn rename_into_an_existing_name() {
    check("into-existing", |p| {
        p[0].upsert("z", "a");
        p[1].upsert("y", "b");
        p[0].rename("z", "y");
    });
}

/// A と B が同じ行を同時に別の名前に改名する。
#[test]
fn concurrent_renames() {
    check("concurrent", |p| {
        p[0].upsert("z", "a");
        p[1].pull(1);
        p[0].rename("z", "y");
        p[1].rename("z", "x");
    });
}

/// A が z を y に改名して消す。 B は A を見ずに z を作る。 C は A の z を受けて (改名を知らずに) title を書く。
#[test]
fn rename_then_delete_with_unaware_writers() {
    check("rename-delete", |p| {
        p[0].upsert("z", "a");
        p[2].pull(1);
        p[0].rename("z", "y");
        p[0].delete("y");
        p[1].upsert("z", "b");
        p[2].retitle("z", "c");
    });
}

/// 改名して戻す (z → y → z)。 B は A を見ずに y を作る。
#[test]
fn rename_back_with_an_unaware_create() {
    check("rename-back", |p| {
        p[0].upsert("z", "a");
        p[0].rename("z", "y");
        p[0].rename("y", "z");
        p[1].upsert("y", "b");
    });
}

/// 前の名前と、 行がその名前を離れた時刻は開き直しても残る (`pkformer`)。 受け手 R が改名を受けてから開き直し、 その後で
/// 改名を知らない B の z (改名の前に作った = 改名した行と同じデッキ) と C の z (改名の後に作った = 新しいデッキ) を受ける。
/// 開き直さない受け手と同じ答え。 前の名前を忘れると B の z が別の行になり、 離れた時刻を忘れると C の z も改名した行に束ねる。
#[test]
fn former_names_survive_a_reopen() {
    let dir = Dir::new("reopen");
    let tr = Arc::new(InMemoryTransport::new());
    for id in [1, 2, 3, 10, 11] {
        tr.register_peer(id);
    }
    let (a, b, c) = (make(&dir, 1, &tr), make(&dir, 2, &tr), make(&dir, 3, &tr));
    let (r, plain) = (make(&dir, 10, &tr), make(&dir, 11, &tr));
    a.upsert("z", "a");
    b.upsert("z", "b");
    a.rename("z", "y");
    c.upsert("z", "c");
    r.pull(1);
    plain.pull(1);
    let path = dir.db(10);
    drop(r);
    let db = Database::open_with_oplog(&path, OPLOG).unwrap();
    db.engine().set_peer_id(10);
    let sync = Syncer::new(db.arc_engine(), tr.clone() as Arc<dyn Transport>);
    let r = Peer { db, sync, first_row: std::sync::OnceLock::new() };
    for from in [2, 3] {
        r.pull(from);
        plain.pull(from);
    }
    let text = |s: &str| Some(Value::Text(s.into()));
    assert_eq!(
        plain.rows(),
        vec![(text("y"), text("b")), (text("z"), text("c"))],
        "前提: B の z は改名した行に束ね、 C の z は新しいデッキ"
    );
    assert_eq!(r.rows(), plain.rows(), "開き直した受け手が前の名前か、 名前を離れた時刻を忘れた");
}

/// 束ねた identity ごとのカードは開き直しても残る (`pkformer`)。 record を手で組んで当てる: 改名の後に作られた C の行 (名前 1) に、
/// 改名の前に作られた A の行 (名前 1) を今の名前で束ねて開き直す。 その後で A の改名 (1 → 2) が届くと、 A の行をカードの値
/// (score 10) で切り離す。 カードを失うと切り離せず、 改名は C の名前の書き込みより古いので負けて 1 行のまま。
#[test]
fn bound_cards_survive_a_reopen() {
    use enchudb_oplog::make_eid;
    use enchudb_oplog::oplog::DecodedOp;
    let dir = Dir::new("cards-reopen");
    let path = dir.db(10);
    let tr = Arc::new(InMemoryTransport::new());
    tr.register_peer(10);
    let rec = |author: u32, wall: u64, op: DecodedOp| enchudb::transport::WireRecord {
        hlc: Hlc { wall, logical: 0, peer: author },
        author_peer: author,
        op,
        signature: [0; 64],
        pubkey_fp: [0; 8],
        signed_bytes: Vec::new(),
    };
    let (row_a, row_c) = (make_eid(1, 5), make_eid(3, 9));
    let rows = |db: &Database| {
        db.engine().rebuild();
        let t = db.get_table(T).unwrap();
        let mut v: Vec<_> = t.all().find().unwrap().into_iter().map(|e| (t.entity(e).get("key"), t.entity(e).get("score"))).collect();
        v.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        v
    };
    let key = {
        let mut b = Database::create_with_capacity(&path, 4096).unwrap();
        b.table(T).number("key").number("score").primary_key("key").build().unwrap();
        b.enable_sync().unwrap();
        let db = b.finish_with_oplog(OPLOG).unwrap();
        db.engine().set_peer_id(10);
        let sync = Syncer::new(db.arc_engine(), tr.clone() as Arc<dyn Transport>);
        let key = db.engine().himo_id("t.key").unwrap() as u16;
        let score = db.engine().himo_id("t.score").unwrap() as u16;
        let tie = |eid, himo_id, value| DecodedOp::Tie { eid, himo_id, value };
        sync.apply_records(&[rec(3, 300, tie(row_c, key, 1)), rec(3, 301, tie(row_c, score, 30))]);
        sync.apply_records(&[rec(1, 100, tie(row_a, key, 1)), rec(1, 101, tie(row_a, score, 10))]);
        let n = |v: i64| Some(Value::Number(v));
        assert_eq!(rows(&db), vec![(n(1), n(30))], "前提: A の行を C の行に今の名前で束ねる");
        db.engine().oplog_sync().unwrap();
        key
    };
    let db = Database::open_with_oplog(&path, OPLOG).unwrap();
    db.engine().set_peer_id(10);
    let sync = Syncer::new(db.arc_engine(), tr.clone() as Arc<dyn Transport>);
    sync.apply_records(&[rec(1, 200, DecodedOp::Tie { eid: row_a, himo_id: key, value: 2 })]);
    let n = |v: i64| Some(Value::Number(v));
    assert_eq!(rows(&db), vec![(n(1), n(30)), (n(2), n(10))], "開き直した受け手が束ねた identity のカードを失った");
}

/// 消えた行の slot を別の行に使い回したら、 その行の前の名前は外す (外さないと、 改名を知らない peer の古い名前の行が、
/// slot を使い回した無関係な行に束なる)。 受け手 R の表は 4 行分: A の行 (z → y に改名して消す) の slot を、 R が自分で
/// 作る 4 行目が使い回す。 その後で B の z を受けても、 R の行 w は書き換わらない。
#[test]
fn a_reused_slot_drops_its_former_names() {
    let dir = Dir::new("reuse");
    let tr = Arc::new(InMemoryTransport::new());
    for id in [1, 2, 10] {
        tr.register_peer(id);
    }
    let (a, b) = (make(&dir, 1, &tr), make(&dir, 2, &tr));
    let r = {
        let mut bl = Database::create_with_capacity(&dir.db(10), 4096).unwrap();
        bl.table(T).tag("key").tag("title").primary_key("key").with_capacity(4).build().unwrap();
        bl.enable_sync().unwrap();
        let db = bl.finish_with_oplog(OPLOG).unwrap();
        db.engine().set_peer_id(10);
        let sync = Syncer::new(db.arc_engine(), tr.clone() as Arc<dyn Transport>);
        Peer { db, sync, first_row: std::sync::OnceLock::new() }
    };
    a.upsert("z", "a");
    a.rename("z", "y");
    a.delete("y");
    b.upsert("z", "b");
    r.pull(1);
    assert_eq!(r.rows(), vec![], "前提: A の行は消えた");
    // #731: 場所で比べる (使い回した行の eid は世代が違う。 既定の DB の場所は下 24 bit)
    let slot = |e: u64| enchudb::eid_local(e) & 0xFF_FFFF;
    let a_slot = r.db.engine().resolve_remote_eid_existing(a.row_of_any()).map(slot);
    assert!(a_slot.is_some(), "前提: R に A の行の写像がある");
    let t = r.db.get_table(T).unwrap();
    let mut mine = Vec::new();
    for k in ["p", "q", "s", "w"] {
        mine.push(t.insert().set("key", k).set("title", "own").commit().unwrap());
    }
    assert_eq!(mine.last().map(|e| slot(*e)), a_slot, "前提: R の 4 行目 (w) が A の行の slot を使い回す ({mine:?})");
    r.pull(2);
    let rows = r.rows();
    let text = |s: &str| Some(Value::Text(s.into()));
    assert!(rows.contains(&(text("w"), text("own"))), "使い回した slot の行が B の z に書き換わった: {rows:?}");
    assert!(rows.contains(&(text("z"), text("b"))), "B の z が無い: {rows:?}");
}

/// #551: 改名を知らない B が古い名前の行を消す。 C は何も見ずに新しい名前 y で作る (削除より前)。 C の y は改名後の A の行と
/// 同じ名前 = 同じデッキなので、 削除で一緒に消える。 改名と削除のどちらを先に受けても同じ答えになるか。
#[test]
fn unaware_delete_after_rename_kills_the_new_name() {
    check("unaware-delete-new", |p| {
        p[0].upsert("z", "a");
        p[1].pull(1);
        p[0].rename("z", "y");
        p[2].upsert("y", "c");
        p[1].delete("z");
    });
}

/// #551: 上と同じで、 C は前の名前 z で作る (改名の後、 削除の前)。 前の名前も同じデッキを指すので一緒に消える。
#[test]
fn unaware_delete_after_rename_kills_the_former_name() {
    check("unaware-delete-former", |p| {
        p[0].upsert("z", "a");
        p[1].pull(1);
        p[0].rename("z", "y");
        p[2].upsert("z", "c");
        p[1].delete("z");
    });
}

/// #551: 改名した A が新しい名前で消す。 C は何も見ずに前の名前 z で作る (削除の前)。
#[test]
fn delete_by_new_name_kills_the_former_name() {
    check("delete-new-former", |p| {
        p[0].upsert("z", "a");
        p[0].rename("z", "y");
        p[2].upsert("z", "c");
        p[0].delete("y");
    });
}

/// #551: 消えた行への改名が後から届いても、 削除の後にその名前で足し直した行 (消した B が足した y) は消さない。
#[test]
fn a_late_rename_to_a_deleted_row_spares_a_row_added_after_the_delete() {
    check("late-rename-readd", |p| {
        p[0].upsert("z", "a");
        p[1].pull(1);
        p[0].rename("z", "y");
        p[1].delete("z");
        p[1].upsert("y", "b");
    });
}

/// #551: 2 人が別々に同じ行を消す (B は改名を知らずに古い名前で、 A は後から新しい名前で)。 名前の削除の時刻は遅い方の削除で、
/// その間に作られた同じ名前の行 (C の y) も消える。 改名を消えた後に受けた peer も、 後の削除で新しい名前の時刻を上げる。
#[test]
fn a_second_delete_raises_a_name_learned_after_the_first() {
    check("second-delete", |p| {
        p[0].upsert("z", "a");
        p[1].pull(1);
        p[0].rename("z", "y");
        p[1].delete("z");
        p[2].upsert("y", "c");
        p[0].delete("y");
    });
}

/// #1095 の再現 A: A が k2 で作って k1 に改名した後、 B が知らずに k2 で作って消す。 名前の削除は作った時の名前 (削除より前に
/// その名前だったことのある行) で見るので、 A の行 (今は k1) も消える。 前は B だけ A の行を消し、 他の peer は k1 で残した。
#[test]
fn a_delete_reaches_a_row_renamed_away_from_the_name() {
    check_keys(
        "renamed-away",
        |p| {
            p[0].upsert("k2", "a");
            p[0].rename("k2", "k1");
            p[1].upsert("k2", "b");
            p[1].delete("k2");
        },
        &[],
    );
}

/// #1095 の再現 B: B は A の前の名前 k0 で作り (改名の後)、 A が消すと一緒に消える。 B の後の改名 (削除より後) は消えた行宛て。
#[test]
fn a_rename_after_the_delete_does_not_revive_a_row_named_by_the_former_name() {
    check_keys(
        "former-then-rename",
        |p| {
            p[1].upsert("k0", "a");
            p[1].rename("k0", "k1");
            p[2].upsert("k0", "b");
            p[1].delete("k1");
            p[2].rename("k0", "k2");
        },
        &[],
    );
}

/// #1095 の再現 C: 改名で A の行に束ねた後の削除。 A の後の改名 (削除より後) は消えた行宛て。
#[test]
fn a_rename_after_a_delete_of_a_bound_row_is_dropped() {
    check_keys(
        "bound-then-rename",
        |p| {
            p[2].upsert("k1", "a");
            p[0].upsert("k2", "b");
            p[2].rename("k1", "k2");
            p[2].delete("k2");
            p[0].rename("k2", "k0");
        },
        &[],
    );
}

/// #1102: 名前の削除は 1 段だけ広がる。 Q は q で作って x に、 D は d で作って e に改名する。 R は d で作り (D はもう e なので束ねない)、
/// q に改名する (Q はもう x なので束ねない)。 D を消すと、 前に d だった R は消えるが、 R の別の名前 q だった Q は残る (0.41.3 は連鎖で消した)。
#[test]
fn a_delete_spreads_one_step_only() {
    check_keys(
        "one-step",
        |p| {
            p[0].upsert("q", "Q");
            p[0].rename("q", "x");
            p[1].upsert("d", "D");
            p[1].rename("d", "e");
            p[2].upsert("d", "R");
            p[2].rename("d", "q");
            p[1].delete("e");
        },
        &["x"],
    );
}

/// #1102: C の削除は同じ名前 k0 だった A を消すが、 A の前の名前 k2 だった B へは広がらない (A の削除が後から届いても答えは同じ)。
#[test]
fn issue1102_a_row_taken_by_a_name_does_not_spread() {
    check_keys(
        "1102-min",
        |p| {
            p[0].upsert("k2", "A");
            p[0].rename("k2", "k0");
            p[1].pull(1);
            p[1].delete("k0");
            p[2].upsert("k2", "B");
            p[2].upsert("k0", "C");
            p[2].delete("k0");
        },
        &["k2"],
    );
}

/// #1102: 1 つに束ねた行を消したら、 束ねた物は全部消える。 C (k0) の宛名の削除だけでは X (k2) に届かない。
#[test]
fn issue1102_deleting_a_bound_row_deletes_every_member() {
    check_keys(
        "1102-bound",
        |p| {
            p[0].upsert("k2", "A");
            p[1].upsert("k2", "X");
            p[0].pull(2);
            p[0].rename("k2", "k0");
            p[2].upsert("k0", "C");
            p[2].pull(1);
            p[2].pull(2);
            p[2].delete("k0");
        },
        &[],
    );
}

/// #1102: 束ねた行を消した直後 (bridge が削除を写す前) に場所を使い回しても、 束ねた物の全部宛ての削除が配られる。
#[test]
fn issue1102_deleting_a_bound_row_then_reusing_its_slot() {
    let dir = Dir::new("1102-bound-reuse");
    let tr = Arc::new(InMemoryTransport::new());
    for id in [1, 2, 3, 10, 11] {
        tr.register_peer(id);
    }
    let (a, x, c) = (make(&dir, 1, &tr), make(&dir, 2, &tr), make_sized(&dir, 3, &tr, Some(4)));
    a.upsert("k2", "A");
    x.upsert("k2", "X");
    a.pull(2);
    a.rename("k2", "k0");
    c.upsert("k0", "C");
    c.pull(1);
    c.pull(2);
    let t = c.db.get_table(T).unwrap();
    let old = c.row_of("k0");
    t.entity(old).delete().unwrap();
    let slot = |e: u64| enchudb::eid_local(e) & 0xFF_FFFF;
    let mut mine = Vec::new();
    let reused = (0..8).any(|i| {
        let w = format!("w{i}");
        mine.push((Some(Value::Text(w.clone())), Some(Value::Text("W".into()))));
        slot(t.insert().set("key", w.as_str()).set("title", "W").commit().unwrap()) == slot(old)
    });
    assert!(reused, "前提: 消した行の場所を使い回す");
    c.publish();
    for (id, order) in [(10, [1, 2, 3]), (11, [3, 2, 1])] {
        let r = make(&dir, id, &tr);
        for from in order {
            r.pull(from);
        }
        assert_eq!(r.rows(), mine, "受け手 {order:?}");
    }
    assert_eq!(c.rows(), mine, "消した本人");
}

/// #1102: 巻き添えで消えた行 A (2 → 0 に改名) の前の名前 2 は消した名前でない (後から届いた B の 2 は生きる)。 A 自身の削除が後から届けば、
/// 巻き添えの時刻より古くても 2 へ広がり B が消える。 場所を使い回した後・開き直した後も、 A が C と別の行 (0 からさらに 5 へ改名した後に
/// C が 0 で作られた) でも同じ。
#[test]
fn issue1102_a_late_direct_delete_spreads_after_reuse_and_reopen() {
    use enchudb_oplog::make_eid;
    use enchudb_oplog::oplog::DecodedOp;
    for case in 0..8 {
        let (reuse, reopen, apart) = (case & 1 != 0, case & 2 != 0, case & 4 != 0);
        let tag = format!("1102-late-{reuse}-{reopen}-{apart}");
        let dir = Dir::new(&tag);
        let path = dir.db(10);
        let tr = Arc::new(InMemoryTransport::new());
        tr.register_peer(10);
        let rec = |author: u32, wall: u64, op: DecodedOp| enchudb::transport::WireRecord {
            hlc: Hlc { wall, logical: 0, peer: author },
            author_peer: author,
            op,
            signature: [0; 64],
            pubkey_fp: [0; 8],
            signed_bytes: Vec::new(),
        };
        let (a, b, c) = (make_eid(1, 5), make_eid(2, 7), make_eid(3, 9));
        let mut bl = Database::create_with_capacity(&path, 4096).unwrap();
        bl.table(T).number("key").tag("title").primary_key("key").with_capacity(1).build().unwrap();
        bl.enable_sync().unwrap();
        let mut db = bl.finish_with_oplog(OPLOG).unwrap();
        db.engine().set_peer_id(10);
        let key = db.engine().himo_id("t.key").unwrap() as u16;
        let tie = |eid, value| DecodedOp::Tie { eid, himo_id: key, value };
        let apply = |db: &Arc<Database>, batch: &[enchudb::transport::WireRecord]| {
            Syncer::new(db.arc_engine(), tr.clone() as Arc<dyn Transport>).apply_records(batch);
        };
        apply(&db, &[rec(1, 100, tie(a, 2)), rec(1, 150, tie(a, 0))]);
        if apart {
            apply(&db, &[rec(1, 155, tie(a, 5))]);
        }
        apply(&db, &[rec(3, 160, tie(c, 0))]);
        assert_eq!(db.get_table(T).unwrap().all().count().unwrap(), 1 + apart as usize, "{tag}: 前提: 別の行か");
        apply(&db, &[rec(3, 300, DecodedOp::Delete { eid: c })]);
        let keys = |db: &Arc<Database>| {
            db.engine().rebuild();
            let t = db.get_table(T).unwrap();
            let mut k: Vec<_> = t.all().find().unwrap().into_iter().map(|e| format!("{:?}", t.entity(e).get("key"))).collect();
            k.sort();
            k
        };
        assert_eq!(keys(&db), Vec::<String>::new(), "{tag}: 前提: C の削除で A も消える");
        if reuse {
            db.get_table(T).unwrap().insert().set("key", 8i64).set("title", "w").commit().unwrap();
        }
        let base = keys(&db);
        if reopen {
            db.engine().oplog_sync().unwrap();
            drop(db);
            db = Database::open_with_oplog(&path, OPLOG).unwrap();
            db.engine().set_peer_id(10);
        }
        apply(&db, &[rec(2, 120, tie(b, 2))]);
        assert_eq!(keys(&db).len(), base.len() + 1, "{tag}: 巻き添えの行の前の名前で B が消えた");
        apply(&db, &[rec(1, 200, DecodedOp::Delete { eid: a })]);
        assert_eq!(keys(&db), base, "{tag}: A 自身の削除が B に広がらない");
        if apart && !reopen {
            // A2 は A と同じ道 (4 → 6 → 9) をたどって D (6) の巻き添えで消える。 A2 自身の削除 (740) は 9 に改名する (755) より前なので、 前から 9
            // だった E には広がらず、 4 だった F にだけ広がる
            let (a2, d, e, f) = (make_eid(1, 15), make_eid(3, 19), make_eid(2, 17), make_eid(2, 18));
            apply(&db, &[rec(1, 700, tie(a2, 4)), rec(1, 750, tie(a2, 6)), rec(1, 755, tie(a2, 9)), rec(3, 760, tie(d, 6))]);
            apply(&db, &[rec(3, 900, DecodedOp::Delete { eid: d })]);
            assert_eq!(keys(&db), base, "{tag}: 前提: D の削除で A2 も消える");
            if reuse {
                let t = db.get_table(T).unwrap();
                for i in 0..4i64 {
                    t.insert().set("key", 20 + i).set("title", "w").commit().unwrap();
                }
            }
            let n = keys(&db).len();
            apply(&db, &[rec(2, 720, tie(f, 4)), rec(2, 730, tie(e, 9))]);
            assert_eq!(keys(&db).len(), n + 2, "{tag}: 前提: E と F は生きる");
            apply(&db, &[rec(1, 740, DecodedOp::Delete { eid: a2 })]);
            let left = keys(&db);
            assert_eq!(left.len(), n + 1, "{tag}: F だけが消える: {left:?}");
            assert!(left.iter().any(|k| k.contains('9')), "{tag}: 削除より後の名前へ広がって E が消えた: {left:?}");
        }
    }
}

/// #1102: アプリが 「同じ行」 と言って畳んだ行 (名前 7 の X を名前 1 の K に) は、 名前がつながらなくても、 片方宛ての削除で一緒に消える。
#[test]
fn issue1102_a_row_folded_by_the_app_goes_as_one() {
    use enchudb_oplog::make_eid;
    use enchudb_oplog::oplog::DecodedOp;
    let dir = Dir::new("1102-folded");
    let tr = Arc::new(InMemoryTransport::new());
    tr.register_peer(1);
    let p = make(&dir, 1, &tr);
    p.upsert("k1", "K");
    p.upsert("k7", "X");
    let (keep, x) = (p.row_of("k1"), p.row_of("k7"));
    p.db.engine().merge_entity_into(x, keep).unwrap();
    assert_eq!(p.rows().len(), 1, "前提: 1 行に畳んだ");
    let hlc = Hlc { wall: u64::MAX / 4, logical: 0, peer: 3 };
    p.sync.apply_records(&[enchudb::transport::WireRecord {
        hlc,
        author_peer: 3,
        op: DecodedOp::Delete { eid: make_eid(1, enchudb::eid_local(x)) },
        signature: [0; 64],
        pubkey_fp: [0; 8],
        signed_bytes: Vec::new(),
    }]);
    assert_eq!(p.rows(), vec![], "畳んだ行の片方が残った");
}

/// 乱択で割れた手順の 1 手 (`up` / `ren` / `del` / `pull`、 書き手は 1 から)。
fn play(p: &[Peer], script: &str) {
    for (i, step) in script.split(" / ").enumerate() {
        let w: Vec<&str> = step.split(' ').collect();
        let at = |s: &str| &p[s.parse::<usize>().unwrap() - 1];
        match w[0] {
            "up" => at(w[1]).upsert(w[2], &format!("s{i}")),
            "del" => at(w[1]).delete(w[2]),
            "ren" => {
                let (from, to) = w[2].split_once("->").unwrap();
                at(w[1]).rename(from, to);
            }
            "pull" => {
                let (to, from) = w[1].split_once("<-").unwrap();
                at(to).pull(from.parse().unwrap());
            }
            other => panic!("知らない手: {other}"),
        }
    }
}

#[test]
fn issue1102_seed_2() {
    check("1102-s2", |p| {
        play(p, "up 3 k2 / ren 3 k2->k0 / del 3 k0 / up 3 k2 / up 1 k0 / pull 2<-1 / ren 1 k0->k1 / del 2 k0 / up 1 k1 / del 1 k1")
    });
}

#[test]
fn issue1102_seed_20() {
    check("1102-s20", |p| {
        play(p, "up 2 k2 / up 3 k1 / pull 3<-1 / ren 3 k1->k0 / ren 2 k2->k0 / pull 2<-1 / ren 2 k0->k1 / del 2 k1 / up 2 k2 / up 1 k0 / del 3 k0 / ren 1 k0->k2 / up 1 k2 / pull 1<-2")
    });
}

#[test]
fn issue1102_seed_277() {
    check("1102-s277", |p| {
        play(p, "pull 1<-2 / up 2 k2 / up 1 k2 / del 1 k2 / up 3 k0 / del 3 k0 / up 1 k2 / pull 1<-2 / up 3 k0 / ren 2 k2->k0 / del 3 k0 / up 1 k2 / up 1 k0")
    });
}

/// #1102: 改名 (削除より後) を先に受けた行を消し、 後から届いたより新しい直接の削除が、 その改名先の名前へも広がる。
#[test]
fn issue1102_seed_419() {
    check("1102-s419", |p| {
        play(p, "pull 2<-1 / up 1 k2 / pull 2<-1 / pull 3<-2 / del 2 k2 / pull 3<-1 / pull 2<-3 / up 1 k1 / up 2 k2 / ren 3 k2->k1 / del 1 k2")
    });
}

#[test]
fn issue1102_seed_478() {
    check("1102-s478", |p| {
        play(p, "up 2 k1 / up 3 k0 / del 2 k1 / up 1 k0 / pull 2<-1 / up 1 k2 / ren 3 k0->k1 / del 1 k2 / up 3 k1 / up 2 k1 / up 1 k0 / up 1 k2 / ren 1 k2->k1 / up 3 k0 / del 2 k1")
    });
}

/// #1102: 消えた行の改名を通してだけ一緒だった行は、 その行が消えたら別の行に戻る。
#[test]
fn issue1102_seed_520() {
    check("1102-s520", |p| {
        play(p, "pull 2<-3 / up 3 k0 / pull 3<-1 / pull 2<-3 / del 2 k0 / up 1 k0 / up 2 k1 / up 1 k2 / up 2 k1 / ren 3 k0->k2 / up 3 k2 / up 1 k1 / pull 3<-1 / pull 2<-1")
    });
}

/// #1102: 間に居た改名した行が消えたら、 そのせいで別々だった同じ名前の行は 1 つになる。
#[test]
fn issue1102_seed_434() {
    check("1102-s434", |p| {
        play(p, "pull 3<-1 / up 2 k1 / del 2 k1 / up 2 k1 / up 1 k1 / del 1 k1 / up 3 k2 / ren 2 k1->k2 / ren 2 k2->k1 / up 3 k0 / up 3 k1 / pull 2<-3 / up 2 k2 / pull 1<-2")
    });
}

/// #1102: 名前で束ねた行の、 間をつないだ物が先に抜けた途中の状態で削除が届いても、 残る行を巻き込まない。
#[test]
fn issue1102_seed_733() {
    check("1102-s733", |p| {
        play(p, "up 3 k1 / pull 1<-3 / up 3 k0 / up 2 k1 / up 3 k1 / ren 2 k1->k2 / pull 3<-2 / del 3 k2 / up 2 k1 / ren 1 k1->k0 / pull 2<-3 / up 1 k0 / del 2 k0")
    });
}

/// #1102: 別の行も前に持った名前 (k0) を、 自分の削除が落とさずに広げる。
#[test]
fn issue1102_seed_1852() {
    check("1102-s1852", |p| {
        play(p, "up 1 k1 / ren 1 k1->k0 / pull 1<-2 / ren 1 k0->k2 / up 1 k2 / ren 1 k2->k1 / pull 2<-1 / up 3 k0 / ren 3 k0->k2 / pull 2<-3 / up 2 k0 / up 1 k2 / del 2 k1 / ren 1 k1->k0 / up 3 k0")
    });
}

#[test]
fn issue1096_rename_through_a_third_deck() {
    check_keys("1096-D", |p| {
        p[1].upsert("k2", "a");
        p[0].upsert("k0", "b");
        p[2].upsert("k0", "c");
        p[2].rename("k0", "k1");
        p[0].rename("k0", "k2");
        p[1].rename("k2", "k0");
    }, &["k0"]);
}

#[test]
fn issue1096_overlapping_former_names() {
    check_keys("1096-E", |p| {
        p[2].upsert("k1", "a");
        p[2].rename("k1", "k2");
        p[0].upsert("k1", "b");
        p[0].rename("k1", "k2");
        p[1].upsert("k2", "c");
        p[1].rename("k2", "k1");
        p[2].pull(2);
    }, &["k1"]);
}

/// #1097: B does not know X is dead. Its later rename must not delete L,
/// including when a receiver already merged X and L under the same key.
#[test]
fn issue1097_post_delete_rename_spares_an_existing_holder() {
    check_keys("1097-overlap", |p| {
        p[0].upsert("x", "X");
        p[1].pull(1);
        p[2].upsert("y", "L");
        p[0].delete("x");
        p[1].rename("x", "y");
    }, &["y"]);
}

#[test]
fn issue1097_post_delete_rename_spares_a_former_holder() {
    check_keys("1097-former", |p| {
        p[0].upsert("x", "X");
        p[1].pull(1);
        p[2].upsert("y", "L");
        p[0].delete("x");
        p[2].rename("y", "z");
        p[1].rename("x", "y");
    }, &["z"]);
}

/// #1096: 後から届いた A の作成と改名が、 C の行 (改名の前に k2) と、 改名の後に k2 で作られた D のどちらと同じデッキかは、 重なった
/// 時刻で決まる (C)。 前は届いた場所の順に畳み、 [3, 2, 1] と [2, 3, 1] で k0 の行が消えた。
#[test]
fn issue1096_overlap_is_decided_by_time() {
    check_keys("1096-time", |p| {
        p[0].upsert("k0", "A");
        p[0].rename("k0", "k2");
        p[0].upsert("k1", "B");
        p[2].upsert("k2", "C");
        p[2].rename("k2", "k0");
        p[1].upsert("k2", "D");
    }, &["k0", "k1", "k2"]);
}

/// #1096: 3 つの行が改名で 1 つのデッキになった後に、 空いた名前で新しい行を作る。
#[test]
fn issue1096_three_rows_meet_by_rename() {
    check_keys("1096-meet", |p| {
        p[1].upsert("k1", "A");
        p[0].upsert("k0", "B");
        p[1].rename("k1", "k2");
        p[1].upsert("k0", "C");
        p[0].rename("k0", "k2");
        p[2].upsert("k1", "D");
    }, &["k1", "k2"]);
}

/// #1097: 2 台が同じ行を消し、 それを知らない 3 台目が改名する。 改名はどちらの削除よりも後なので、 改名先の名前の行は残る (前は 1 人目の
/// 削除 → 改名 → 2 人目の削除の順に受けた時だけ、 2 人目の削除を改名先の名前にも広げた)。
#[test]
fn issue1097_second_delete_does_not_follow_a_later_rename() {
    check_keys("1097-double", |p| {
        p[0].upsert("x", "X");
        p[1].pull(1);
        p[2].pull(1);
        p[0].upsert("y", "Y");
        p[0].delete("x");
        p[1].delete("x");
        p[2].rename("x", "y");
    }, &["y"]);
}

/// 上の対照: 改名が 2 人目の削除より前なら、 改名先の名前の行も 2 人目の削除で消える。
#[test]
fn issue1097_second_delete_follows_an_earlier_rename() {
    check_keys("1097-between", |p| {
        p[0].upsert("x", "X");
        p[1].pull(1);
        p[2].pull(1);
        p[0].upsert("y", "Y");
        p[0].delete("x");
        p[2].rename("x", "y");
        p[1].delete("x");
    }, &[]);
}

/// #1097: 前の名前の削除に巻き込まれる行 (X2) が、 削除より後の改名で別の行 (Y) と束なっている。 消えるのは X2 だけ。
#[test]
fn issue1097_chained_delete_spares_a_row_bound_by_a_later_rename() {
    check_keys("1097-chain", |p| {
        p[0].upsert("x", "X");
        p[0].rename("x", "a");
        p[1].upsert("x", "X2");
        p[2].upsert("y", "Y");
        p[0].delete("a");
        p[1].rename("x", "y");
    }, &["y"]);
}

/// #1096: 2 の持つ k1 の行 (改名して k0 → k1) に、 3 の作った k1 (前に k1 だった 2 の別の行 (今は k2) と同じデッキ) が届く。 受けた行を今の k1
/// から切り離した後、 切り離した側と k2 の行が同じデッキだと決め直す。
#[test]
fn issue1096_a_split_row_finds_its_own_deck() {
    check_keys("1096-split", |p| {
        p[1].upsert("k0", "A");
        p[2].upsert("k1", "B");
        p[1].upsert("k1", "C");
        p[1].rename("k1", "k2");
        p[0].pull(3);
        p[1].rename("k0", "k1");
        p[0].rename("k1", "k0");
    }, &["k0", "k1"]);
}

/// #1096 の残り: 束ねた行を切り離した後、 切り離した先の行も続けて見る (前は残った行だけを見て、 同じデッキの別の行と 1 つにしなかった)。
#[test]
fn issue1096_seed_511_a_split_goes_on_from_both_rows() {
    check_keys("1096-s511", |p| {
        play(p, "pull 2<-1 / up 3 k1 / up 2 k2 / up 1 k1 / ren 2 k2->k1 / up 1 k2 / ren 1 k2->k0 / ren 2 k1->k2 / pull 1<-3 / pull 3<-2")
    }, &["k0", "k2"]);
}

#[test]
fn issue1096_seed_1784_a_split_goes_on_from_both_rows() {
    check_keys("1096-s1784", |p| {
        play(p, "up 1 k0 / pull 1<-3 / pull 1<-3 / up 2 k2 / pull 2<-3 / ren 2 k2->k1 / pull 2<-3 / pull 1<-2 / up 3 k0 / ren 2 k1->k2 / up 2 k2 / ren 3 k0->k1 / pull 2<-1 / up 1 k0")
    }, &["k1", "k2"]);
}

/// #1096 の残り: 束ねた行に LWW で負ける改名が届いた時、 その identity が改名の前に別の名前だったことを年表に残す。
#[test]
fn issue1096_seed_553_a_losing_rename_keeps_the_name_before_it() {
    check_keys("1096-s553", |p| {
        play(p, "up 2 k1 / pull 1<-2 / up 1 k1 / up 3 k2 / ren 2 k1->k0 / ren 2 k0->k1 / up 3 k2 / ren 3 k2->k0 / ren 1 k1->k2 / pull 3<-1 / up 2 k1")
    }, &["k0", "k2"]);
}

/// #1096 の残り: 作成より先に改名が届いた行の、 改名より前の別の列の時刻を、 その名前になった時刻と読まない。
#[test]
fn issue1096_seed_490_another_column_does_not_date_the_name() {
    check_keys("1096-s490", |p| {
        play(p, "up 1 k2 / pull 1<-2 / up 2 k0 / pull 1<-3 / pull 3<-1 / up 3 k2 / up 2 k2 / pull 1<-3 / pull 1<-2 / ren 3 k2->k0 / up 3 k1 / ren 1 k2->k1 / up 3 k1 / pull 1<-2")
    }, &["k1"]);
}

#[test]
fn issue1096_seed_1088_a_rename_by_another_peer_before_the_create() {
    check_keys("1096-s1088", |p| {
        play(p, "pull 3<-2 / pull 3<-2 / pull 1<-3 / up 2 k2 / up 1 k1 / up 2 k0 / pull 3<-2 / ren 3 k0->k1 / ren 3 k1->k0 / ren 1 k1->k2 / up 1 k1 / up 2 k1 / up 2 k1 / up 3 k1")
    }, &["k1", "k2"]);
}

#[test]
fn issue1096_seed_2227_a_delete_spares_a_later_row_bound_through_a_rename() {
    check_keys("1096-s2227", |p| {
        play(p, "up 3 k1 / up 1 k1 / pull 2<-1 / up 2 k1 / up 3 k1 / ren 1 k1->k0 / up 1 k0 / del 1 k0 / up 2 k1 / ren 3 k1->k0 / pull 3<-1 / up 2 k0 / ren 2 k1->k2 / up 1 k1 / up 3 k2")
    }, &["k0", "k1", "k2"]);
}

/// #1096: 1 の作った行を 2 が改名し、 作成より先に届いて名前で束なる。 張るのは 1 の番号の写像だけ (前は 2 の同じ番号に張り、 2 の無関係な
/// 行宛ての書き込みが束ねた行に入りえた)。
#[test]
fn issue1096_a_rename_by_another_peer_maps_the_owner_of_the_row() {
    let dir = Dir::new("1096-owner");
    let tr = Arc::new(InMemoryTransport::new());
    for id in [1, 2, 3, RECEIVER_BASE] {
        tr.register_peer(id);
    }
    let p: Vec<Peer> = (1..=AUTHORS).map(|id| make(&dir, id, &tr)).collect();
    play(&p, "up 3 k0 / up 1 k1 / pull 2<-1 / ren 2 k1->k0");
    let row = enchudb::eid_local(p[0].row_of_any());
    let r = make(&dir, RECEIVER_BASE, &tr);
    r.pull(3);
    r.pull(2);
    let at = |peer| r.db.engine().resolve_remote_eid_existing(enchudb::make_eid(peer, row));
    assert_eq!(at(1), Some(r.row_of("k0")), "1 の行が束ねた行を指さない");
    assert_eq!(at(2), None, "2 の、 まだ無い行の番号が束ねた行を指す");
}

/// #1096: 作成を受けていない行を、 削除より後の改名だけで束ねていても、 その行への直接の削除で消す (前は、 削除の後に作られた行と読んで
/// 残し、 束ねた相手の行を消しえた)。
#[test]
fn issue1096_a_delete_takes_a_row_known_only_by_a_later_rename() {
    check_keys("1096-direct", |p| {
        play(p, "up 1 k1 / pull 2<-1 / pull 3<-1 / up 3 k0 / del 3 k1 / ren 2 k1->k0")
    }, &["k0"]);
}

/// 削除より前からある行 (名前の削除で一緒に消える) と、 削除の後に作り直した行が 1 つになっている時に、 遅れて削除を受ける。 削除を知らない peer が
/// 消えた行に書いた値は、 作り直した行に残さない。 答えの (名前, 値) も固定する。
fn check_remade(tag: &str, script: &str, want: (&str, &str)) {
    let want = vec![(Some(Value::Text(want.0.into())), Some(Value::Text(want.1.into())))];
    for (who, rows) in answers(tag, |p| play(p, script)) {
        assert_eq!(rows, want, "{tag}: {who}");
    }
}

#[test]
fn a_write_to_a_row_gone_by_name_does_not_reach_the_remade_row() {
    check_remade("remade-331", "up 1 k0 / up 3 k0 / del 3 k0 / up 2 k0 / up 1 k0", ("k0", "s3"));
}

#[test]
fn a_write_to_a_row_gone_by_a_renamed_name_does_not_reach_the_remade_row() {
    check_remade("remade-314", "up 2 k2 / ren 2 k2->k0 / up 3 k0 / del 2 k0 / up 1 k0 / up 3 k0", ("k0", "s4"));
}

#[test]
fn a_write_to_a_row_gone_by_a_former_name_does_not_reach_the_remade_row() {
    check_remade("remade-2270", "up 3 k0 / ren 3 k0->k1 / up 1 k0 / del 3 k1 / up 2 k0 / up 1 k0", ("k0", "s4"));
}

/// #1107: 名前で 1 つになった行のうち、 削除より前に作られた方だけを切り離して消す時も、 その名前は、 前にその名前だった別の行 (今は別の名前)
/// へ広がる。
#[test]
fn a_delete_that_splits_a_bound_row_still_spreads_its_name() {
    check_remade("spread-2735", "up 1 k2 / ren 1 k2->k1 / ren 1 k1->k2 / up 2 k1 / del 2 k1 / up 3 k1", ("k1", "s5"));
}

/// #1107: 消えた行へ後から届いた名前は、 同じ名前で消えた別の行があっても、 その行へのより新しい削除で広がる。
#[test]
fn a_newer_delete_spreads_a_name_shared_by_two_dead_rows() {
    let script = "up 3 k1 / up 1 k0 / del 1 k0 / ren 3 k1->k0 / pull 1<-3 / pull 2<-3 / del 2 k0 / up 2 k0 / del 1 k0";
    for (who, rows) in answers("spread-2568", |p| play(p, script)) {
        assert_eq!(rows, vec![], "{who}");
    }
}

/// #1107: 消された名前で作られた行の作成が、 その行の後の改名より遅れて届く。 作り直した行に畳んだままにせず、 その行だけを消す。
#[test]
fn a_late_creation_under_a_deleted_name_does_not_stay_in_the_remade_row() {
    let script = "up 3 k0 / up 1 k0 / del 3 k0 / up 3 k0 / ren 1 k0->k2 / ren 3 k0->k1 / pull 2<-1 / ren 2 k2->k0";
    check_remade("late-3917", script, ("k1", "s3"));
}

/// 束ねた行が消えた後に、 その一員への改名が届いても、 その一員への直接の削除は、 束ねた名前 (改名の前の名前) へも広がる。 名前を受けて消した peer
/// (4630) と、 自分の行に束ねて消した peer (4861) の 2 つの形。
#[test]
fn a_delete_of_a_dead_bound_row_spreads_its_name_from_before_a_late_rename() {
    for (tag, script) in [
        ("dead-4630", "up 3 k1 / up 2 k1 / del 2 k1 / pull 1<-3 / ren 1 k1->k0 / up 2 k1 / del 1 k0"),
        ("dead-4861", "up 3 k0 / up 2 k0 / pull 1<-3 / pull 3<-2 / del 1 k0 / ren 2 k0->k1 / up 1 k0 / del 2 k1"),
    ] {
        for (who, rows) in answers(tag, |p| play(p, script)) {
            assert_eq!(rows, vec![], "{tag}: {who}");
        }
    }
}

/// 改名と、 その行の削除が 1 回の受信で届く時も、 改名で切り離した行に、 別の名前で束なっていた行を付けて行かない (削除の道連れにしない)。
#[test]
fn a_rename_and_delete_in_one_batch_leave_a_row_bound_by_another_name() {
    let script = "up 3 k0 / up 3 k2 / up 2 k1 / del 3 k0 / ren 3 k2->k0 / up 1 k2 / del 3 k0 / ren 1 k2->k1";
    check_remade("batch-4501", script, ("k1", "s2"));
}

/// 改名した端末が、 空いた前の名前で作った行は別の行: 片方の削除で、 もう片方は消えない (届いた順によらず)。
fn check_freed(cases: &[(&str, &str, &[&str])]) {
    for (tag, script, keys) in cases {
        check_keys(tag, |p| play(p, script), keys);
    }
}

/// 仮の名前で作って改名、 を 2 行。 どちらを消しても、 もう片方は残る。
#[test]
fn rows_made_under_the_same_temporary_name_are_separate() {
    check_freed(&[
        ("temp-first", "up 1 tmp / ren 1 tmp->a / up 1 tmp / ren 1 tmp->b / del 1 a", &["b"]),
        ("temp-last", "up 1 tmp / ren 1 tmp->a / up 1 tmp / ren 1 tmp->b / del 1 b", &["a"]),
        ("temp-by-other", "up 1 tmp / ren 1 tmp->a / up 1 tmp / ren 1 tmp->b / pull 2<-1 / del 2 a", &["b"]),
    ]);
}

/// 仮の名前で作り、 古い行を消してから、 その名前に改名する (置き換え)。
#[test]
fn a_row_replaced_through_a_temporary_name_stays() {
    check_freed(&[
        ("replace", "up 1 tmp / ren 1 tmp->doc / up 1 tmp / del 1 doc / ren 1 tmp->doc", &["doc"]),
        ("replace-2", "up 1 t / ren 1 t->d / up 1 t / del 1 d / ren 1 t->d / up 1 t / del 1 d / ren 1 t->d", &["d"]),
    ]);
}

/// 改名して、 空いた名前で新しい行を作る。
#[test]
fn a_row_made_under_the_former_name_is_separate() {
    check_freed(&[
        ("reuse-old", "up 1 a / ren 1 a->b / up 1 a / del 1 b", &["a"]),
        ("reuse-new", "up 1 a / ren 1 a->b / up 1 a / del 1 a", &["b"]),
        ("reuse-by-other", "up 1 a / ren 1 a->b / up 1 a / pull 2<-1 / del 2 b / up 3 c", &["a", "c"]),
    ]);
}

/// 他の端末の作った行を改名して、 空いた名前を使う。
#[test]
fn a_name_freed_on_a_row_of_another_peer_can_be_reused() {
    check_freed(&[
        ("reuse-of-other", "up 2 x / pull 1<-2 / ren 1 x->y / up 1 x / pull 2<-1 / del 2 y", &["x"]),
        // 2 台が同じ名前で作って 1 行になった後に、 改名して空いた名前を使う
        ("reuse-of-bound", "up 1 x / up 2 x / pull 1<-2 / ren 1 x->y / up 1 x / del 1 y", &["x"]),
        // 束ねた相手が消えた後の改名と使い回し (乱択 4861 の元の形)
        ("reuse-4861", "up 3 k0 / up 2 k0 / pull 1<-3 / pull 3<-2 / del 1 k0 / ren 2 k0->k1 / up 2 k0 / del 2 k1", &["k0"]),
    ]);
}

/// 1 つになっていた行が削除で分かれた後に、 名前を手放した改名が遅れて届いても、 空いた名前で作った行は残る (乱択で見つけた 2 つの形)。
#[test]
fn a_reused_name_survives_a_split_seen_before_the_rename() {
    // 消した行と作り直した行を 1 つにしてから削除を受けると、 消えた側がいつその名前になったかを忘れ、 分からない削除として消していた
    let script = "up 2 k1 / pull 3<-2 / ren 3 k1->k2 / up 3 k1 / pull 1<-2 / del 1 k1 / pull 2<-1 / up 2 k1 / pull 1<-3 / ren 1 k1->k0";
    check_remade("freed-split", script, ("k0", "s7"));
    // 作成より先に削除の届いた行の作成が、 後の行と 1 つになった 「空いた名前で作った行」 を、 名前でつながらないのに消していた
    let script = "up 1 k2 / up 3 k2 / pull 1<-3 / ren 1 k2->k0 / up 1 k2 / del 1 k0 / ren 1 k2->k0 / up 2 k0 / up 1 k0";
    check_remade("freed-unborn", script, ("k0", "s8"));
}

/// 1 つになって消えた 2 行の片方だけに、 別の端末のより新しい削除が届いても、 もう片方が直接消された時刻は変わらない (後から届いた行や名前へ、
/// 同じ答えで広がる)。
#[test]
fn a_newer_delete_of_one_bound_row_keeps_the_time_of_the_other() {
    check_freed(&[
        ("both-new-row", "up 1 k1 / up 3 k2 / pull 2<-3 / pull 3<-1 / ren 1 k1->k2 / up 1 k0 / pull 1<-3 / del 3 k1 / ren 1 k0->k1 / up 3 k1 / del 1 k2 / del 2 k2", &["k1"]),
        ("both-late-name", "up 2 k1 / up 3 k1 / up 2 k0 / pull 1<-3 / pull 3<-2 / ren 1 k1->k0 / del 3 k1 / pull 2<-1 / del 2 k1 / pull 3<-2", &[]),
    ]);
}

/// 対照: 改名を知らない端末が前の名前で書いた行は、 改名した行の削除で一緒に消える (改名した端末が、 その後に同じ名前で作った行は残る)。
#[test]
fn a_row_named_without_knowing_the_rename_still_goes_with_the_delete() {
    check_freed(&[
        ("unaware", "up 1 a / ren 1 a->b / up 2 a / del 1 b", &[]),
        ("unaware-reverse", "up 1 a / ren 1 a->b / up 2 a / del 2 a", &[]),
        ("unaware-third", "up 1 a / ren 1 a->b / up 2 a / pull 3<-1 / del 3 b", &[]),
        ("aware-but-did-not-free", "up 1 a / ren 1 a->b / pull 2<-1 / up 2 a / del 1 b", &[]),
    ]);
}
