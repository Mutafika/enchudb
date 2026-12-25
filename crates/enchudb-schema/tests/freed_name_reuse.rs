//! 改名した端末が、 空いた前の名前で作った行は別の行: 片方を消しても、 もう片方は残る (sync する DB)。 場所の使い回しと、 開き直しをはさんでも
//! 同じ。 届いた順の試験は `tests/sync_pk_rename_converges.rs`。

use std::sync::Arc;

use enchudb_schema::Database;

const T: &str = "t";
const OPLOG: usize = 4 << 20;

struct Dir(std::path::PathBuf);

impl Dir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("enchudb-freed-name-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Dir(p)
    }

    fn db(&self) -> String {
        self.0.join("db").to_str().unwrap().to_string()
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn create(path: &str, rows: Option<u32>) -> Arc<Database> {
    let mut b = Database::create_growable_with_capacity(path, 10_000).unwrap();
    let t = b.table(T).tag("name").number("v").primary_key("name");
    match rows {
        Some(n) => t.with_capacity(n).build().unwrap(),
        None => t.build().unwrap(),
    };
    b.enable_sync().unwrap();
    b.finish_with_oplog(OPLOG).unwrap()
}

fn insert(db: &Database, name: &str, v: i64) -> u64 {
    db.get_table(T).unwrap().insert().set("name", name).set("v", v).commit().unwrap()
}

fn rename(db: &Database, e: u64, to: &str) {
    db.get_table(T).unwrap().entity(e).set("name", to).commit().unwrap();
}

fn delete(db: &Database, e: u64) {
    db.get_table(T).unwrap().entity(e).delete().unwrap();
}

fn count(db: &Database, name: &str) -> usize {
    db.get_table(T).unwrap().where_eq("name", name).find().unwrap().len()
}

#[test]
fn rows_made_under_a_temporary_name_are_separate() {
    let dir = Dir::new("temp");
    let db = create(&dir.db(), None);
    let a = insert(&db, "tmp", 1);
    rename(&db, a, "a");
    let b = insert(&db, "tmp", 2);
    rename(&db, b, "b");
    delete(&db, a);
    assert_eq!((count(&db, "a"), count(&db, "b")), (0, 1));
}

/// 仮の名前で作り、 古い行を消して、 その名前に改名する (file の置き換えと同じ手順) を繰り返す。
#[test]
fn replacing_a_row_through_a_temporary_name_keeps_the_new_row() {
    let dir = Dir::new("replace");
    let db = create(&dir.db(), None);
    let mut old = insert(&db, "tmp", 0);
    rename(&db, old, "doc");
    for v in 1..20 {
        let new = insert(&db, "tmp", v);
        delete(&db, old);
        rename(&db, new, "doc");
        assert_eq!((count(&db, "doc"), count(&db, "tmp")), (1, 0), "{v} 回目");
        assert_eq!(db.get_table(T).unwrap().all().count().unwrap(), 1, "{v} 回目");
        old = new;
    }
}

#[test]
fn a_new_row_under_the_former_name_is_separate() {
    for delete_new in [false, true] {
        let dir = Dir::new(if delete_new { "former-new" } else { "former-old" });
        let db = create(&dir.db(), None);
        let a = insert(&db, "a", 1);
        rename(&db, a, "b");
        let new = insert(&db, "a", 2);
        delete(&db, if delete_new { new } else { a });
        assert_eq!((count(&db, "a"), count(&db, "b")), if delete_new { (0, 1) } else { (1, 0) });
    }
}

/// 満杯の表で、 消した行の場所を使い回しながら。
#[test]
fn reused_slots_keep_the_rows_separate() {
    let dir = Dir::new("slots");
    let db = create(&dir.db(), Some(4));
    let mut kept = std::collections::VecDeque::new();
    for i in 0..40 {
        if kept.len() == 3 {
            delete(&db, kept.pop_front().unwrap());
        }
        let e = insert(&db, "tmp", i);
        rename(&db, e, &format!("k{i}"));
        kept.push_back(e);
        let alive: Vec<usize> = (0..=i).map(|j| count(&db, &format!("k{j}"))).collect();
        let want: Vec<usize> = (0..=i).map(|j| (j + 3 > i) as usize).collect();
        assert_eq!(alive, want, "{i} 行目");
    }
}

/// 改名と新しい行の後に開き直しても、 誰がいつその名前で書いたかを覚えている。
#[test]
fn the_rows_stay_separate_after_a_reopen() {
    let dir = Dir::new("reopen");
    let path = dir.db();
    let a = {
        let db = create(&path, None);
        let a = insert(&db, "a", 1);
        rename(&db, a, "b");
        insert(&db, "a", 2);
        a
    };
    let db = Database::open_with_oplog(&path, OPLOG).unwrap();
    delete(&db, a);
    assert_eq!((count(&db, "a"), count(&db, "b")), (1, 0));
}
