//! 列の履歴 (system-versioned の列、 `declare_history`) と、 DB の他の仕組みとの組み合わせ:
//!
//! - file version: 宣言のある DB だけ v16 (旧 binary に開かせない)、 宣言を全部外すと元の version に戻る (宣言の無い DB は 1 byte も
//!   変わらない)。 宣言のある間に上がった他の印 (v15 の世代) は外した後も残る
//! - 組んでいない列 (#1081: 円柱を組まずに列をなめて答える): 時点の読み (`pull_at` / `value_at`) は円柱を読まず、 今の時点の値の行集合が
//!   列をなめた答え・組んだ後の答えと同じ。 履歴の読みが円柱を組ませない
//! - 写し (`snapshot_export`) を書き手と並べて取っても、 写し先の履歴の最新 = 写し先の cell

use enchudb_engine::{Engine, ValueType};
use enchudb_oplog::{EntityId, eid_local};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const CAP: usize = 4 * 1024 * 1024;
const V: &str = "t.v";

struct Scratch(PathBuf);
impl Scratch {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("enchu_colhist_compat_{}_{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Scratch(p)
    }
    fn db(&self) -> PathBuf {
        self.0.join("db")
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn create(db: &Path, rows: u32) -> Arc<Engine> {
    let p = db.to_str().unwrap();
    let mut eng = Engine::create_with_capacity(p, 1 << 16).unwrap();
    eng.define_table("t", rows).unwrap();
    eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
    eng.define_himo_in("t", "w", ValueType::Number, 0).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    Engine::concurrentize_with_oplog(eng, CAP).unwrap()
}

fn reopen(db: &Path) -> Arc<Engine> {
    Engine::open_concurrent_with_oplog(db.to_str().unwrap(), CAP).unwrap()
}

/// `{db}/header.seg` の (version, 履歴で上げる前の version の控え)。
fn header_version(db: &Path) -> (u32, u32) {
    let b = std::fs::read(db.join("header.seg")).unwrap();
    (u32::from_le_bytes(b[4..8].try_into().unwrap()), u32::from_le_bytes(b[108..112].try_into().unwrap()))
}

fn tables_bytes(db: &Path) -> Vec<u8> {
    std::fs::read(db.join("tables")).unwrap_or_default()
}

#[test]
fn version_goes_up_only_while_declared() {
    let s = Scratch::new("version");
    let p = s.db();
    let eng = create(&p, 64);
    let rows: Vec<EntityId> = (0..10).map(|_| eng.entity_in("t").unwrap()).collect();
    for (i, &e) in rows.iter().enumerate() {
        eng.tie_to(e, V, i as u32);
    }
    eng.body_msync().unwrap();
    let (before, _) = header_version(&p);
    assert!(before < 16, "前提: 宣言の前は v16 より下 ({before})");
    let tables_before = tables_bytes(&p);

    assert_eq!(eng.declare_history(V), Ok(true));
    assert_eq!(header_version(&p), (16, before), "宣言で v16 に上がり、 前の version を控える");
    eng.tie_to(rows[0], V, 100u32);
    drop(eng);

    // 開き直しても v16 のまま、 履歴も読める
    let eng = reopen(&p);
    assert_eq!(header_version(&p).0, 16);
    assert_eq!(eng.history(rows[0], V).unwrap().last().unwrap().value, Some(100));

    // 宣言を外すと戻る。 閉じた後の DB は宣言の前と同じ version・同じ tables (旧 binary が開ける)
    assert_eq!(eng.drop_history(V), Ok(true));
    assert_eq!(header_version(&p), (before, 0), "外すと控えた version に戻る");
    drop(eng);
    assert_eq!(header_version(&p), (before, 0));
    let t = tables_bytes(&p);
    assert!(!t.windows(4).any(|w| w == b"HIS1"), "外した後の tables に宣言 (HIS1) が無い");
    assert_eq!(t.len(), tables_before.len(), "外した後の tables は宣言の前と同じ形 (行の数の欄だけ進む)");
    assert!(!p.join("hist").read_dir().map(|mut d| d.next().is_some()).unwrap_or(false), "外すと hist/ に file が残らない");
    let eng = reopen(&p);
    assert!(eng.history_declarations().is_empty());
    assert_eq!(header_version(&p), (before, 0), "開き直しても上げない");
}

/// 宣言の無い DB は開いて書いて閉じても version も控えの欄も変わらない。
#[test]
fn undeclared_db_keeps_its_version() {
    let s = Scratch::new("undeclared");
    let p = s.db();
    let eng = create(&p, 64);
    let e = eng.entity_in("t").unwrap();
    eng.tie_to(e, V, 1u32);
    drop(eng);
    let v0 = header_version(&p);
    let eng = reopen(&p);
    eng.tie_to(e, V, 2u32);
    drop(eng);
    assert_eq!(header_version(&p), v0);
    assert_eq!(v0.1, 0);
}

/// 宣言のある間に場所を使い回す (v15 の世代に移る): 外した後に戻す version は v15 (v14 以下に戻すと旧 binary が世代を読まない)。
#[test]
fn a_mark_raised_while_declared_survives_the_drop() {
    let s = Scratch::new("raise");
    let p = s.db();
    let eng = create(&p, 4);
    let (before, _) = header_version(&p);
    assert!(before < 15, "前提: 世代に移る前 ({before})");
    assert_eq!(eng.declare_history(V), Ok(true));
    // 表の枠 4 行を埋めて消し、 場所を使い回す
    for round in 0..3u32 {
        let rows: Vec<EntityId> = (0..4).map(|_| eng.entity_in("t").unwrap()).collect();
        for &e in &rows {
            eng.tie_to(e, V, round);
        }
        for &e in &rows {
            eng.delete(e);
        }
    }
    eng.body_msync().unwrap();
    let (v, below) = header_version(&p);
    assert_eq!(v, 16);
    assert_eq!(below, 15, "宣言のある間に移った世代の印は控えの方に上がる");
    assert_eq!(eng.drop_history(V), Ok(true));
    assert_eq!(header_version(&p), (15, 0));
    drop(eng);
    let eng = reopen(&p);
    assert_eq!(header_version(&p), (15, 0));
    drop(eng);
}

/// 宣言の file だけを消した DB (v16 を刻んだ後・宣言を書く前に落ちた像): 書き手で開くと宣言が無いので戻す。
#[test]
fn stray_v16_without_declarations_goes_back_on_open() {
    let s = Scratch::new("stray");
    let p = s.db();
    let eng = create(&p, 16);
    let (before, _) = header_version(&p);
    let tables_before = tables_bytes(&p);
    assert_eq!(eng.declare_history(V), Ok(true));
    drop(eng);
    assert_eq!(header_version(&p).0, 16);
    // 宣言を書く前の像: tables を宣言の前に戻し、 hist/ を消す
    std::fs::write(p.join("tables"), &tables_before).unwrap();
    std::fs::remove_dir_all(p.join("hist")).unwrap();
    let eng = reopen(&p);
    assert!(eng.history_declarations().is_empty());
    assert_eq!(header_version(&p), (before, 0));
    drop(eng);
}

/// #1081: 組んでいない列 (円柱を組まずに列をなめる) でも、 時点の読みは円柱に頼らない。 今の時点の値の行集合は列をなめた `pull` と同じで、
/// 履歴の読みは円柱を組ませない。 組んだ後も同じ答え。
#[test]
fn history_reads_on_an_unbuilt_column() {
    let s = Scratch::new("cold");
    let p = s.db();
    let eng = create(&p, 4096);
    assert_eq!(eng.declare_history(V), Ok(true));
    let rows: Vec<EntityId> = (0..3000).map(|_| eng.entity_in("t").unwrap()).collect();
    let mut x = 7u64;
    let mut rnd = |n: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % n
    };
    for _ in 0..20_000 {
        let e = rows[rnd(rows.len() as u64) as usize];
        eng.tie_to(e, V, rnd(10) as u32);
    }
    let check = |eng: &Engine, label: &str| {
        let now = eng.history_clock(V).unwrap();
        for v in 0..10u64 {
            let mut at: Vec<u32> = eng.pull_at(V, v, now).unwrap().into_iter().map(eid_local).collect();
            at.sort_unstable();
            let mut cur = eng.pull(V, v as u32);
            cur.sort_unstable();
            assert_eq!(at, cur, "{label}: 値 {v} の今の時点の値の行集合 = 今の列");
        }
        for &e in rows.iter().step_by(97) {
            let want = eng.history(e, V).unwrap().last().and_then(|c| c.value);
            assert_eq!(eng.value_at(e, V, now).unwrap().value, want, "{label}: 1 行の今");
        }
    };
    assert!(!eng.cylinder_built(V), "前提: 組んでいない列");
    check(&eng, "組む前");
    // 履歴の読みだけでは組まない (pull は列のなめの数えで組みうるので、 pull を呼ばずに見る)
    let fresh = {
        drop(eng);
        reopen(&p)
    };
    assert!(!fresh.cylinder_built(V), "前提: 開き直した後は組んでいない");
    let now = fresh.history_clock(V).unwrap();
    for v in 0..10u64 {
        let _ = fresh.pull_at(V, v, now).unwrap();
    }
    for &e in &rows {
        let _ = fresh.value_at(e, V, now).unwrap();
    }
    assert!(!fresh.cylinder_built(V), "履歴の読みが円柱を組ませた");
    // 組んだ後も同じ。 組んだ後の書き込みも
    fresh.build_indexes_now(Some(V));
    assert!(fresh.cylinder_built(V));
    check(&fresh, "組んだ後");
    for _ in 0..5_000 {
        let e = rows[rnd(rows.len() as u64) as usize];
        fresh.tie_to(e, V, rnd(10) as u32);
    }
    check(&fresh, "組んだ後に書いた後");
}

/// 書き手と並べて取った写し: 写し先の各行の履歴の最新 = 写し先の cell (写しは本体の書き出しの後に履歴を書き出す)。
#[test]
fn snapshot_beside_a_writer() {
    let s = Scratch::new("snapw");
    let p = s.db();
    let eng = create(&p, 4096);
    assert_eq!(eng.declare_history(V), Ok(true));
    let rows: Vec<EntityId> = (0..500).map(|_| eng.entity_in("t").unwrap()).collect();
    let stop = Arc::new(AtomicBool::new(false));
    let w = {
        let (eng, rows, stop) = (eng.clone(), rows.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut i = 0u64;
            // 書き込みの上限 (debug の build で写しが遅い時に disk を埋めない)
            while !stop.load(Ordering::Relaxed) && i < 1_000_000 {
                let e = rows[(i.wrapping_mul(2654435761) % rows.len() as u64) as usize];
                eng.tie_to(e, V, (i % 13) as u32);
                i += 1;
            }
        })
    };
    std::thread::sleep(std::time::Duration::from_millis(50));
    let snap = s.0.join("snap");
    eng.snapshot_export(snap.to_str().unwrap()).unwrap();
    stop.store(true, Ordering::Relaxed);
    w.join().unwrap();
    drop(eng);
    let c = reopen(&snap);
    assert_eq!(c.history_declarations(), vec![V.to_string()]);
    assert_eq!(header_version(&snap).0, 16, "写し先も v16");
    for &e in &rows {
        let cell = c.get(e, V);
        let top = c.history(e, V).unwrap().last().and_then(|ch| ch.value);
        assert_eq!(top, cell, "行 {e:#x}: 写し先の履歴の最新 = cell");
    }
}

#[test]
fn leaf_history_blocks_older_writers_and_cleans_up() {
    let s = Scratch::new("leaf_version");
    let p = s.db();
    let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 65536).unwrap();
    eng.define_table("t", 64).unwrap();
    let hid = eng.define_himo_in("t", "body", ValueType::Leaf, 0).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let (before, _) = header_version(&p);
    eng.declare_history("t.body").unwrap();
    assert_eq!(header_version(&p), (18, before));
    let id = eng.entity_in("t").unwrap();
    eng.tie_text_to(id, "t.body", "first");
    let archive = p.join("hist").join(format!("{hid:04}.leaf"));
    assert!(archive.is_dir());
    drop(eng);
    let eng = reopen(&p);
    assert_eq!(header_version(&p), (18, before));
    assert_eq!(eng.drop_history("t.body"), Ok(true));
    assert_eq!(header_version(&p), (before, 0));
    assert!(!archive.exists());
}

/// #1122: 最後の Leaf の宣言を外したら、 残りの宣言に合う version まで下げる (前は v18 のまま = 0.41.3 で開けない)。 控えはそのまま。
#[test]
fn dropping_the_last_leaf_history_lowers_the_version() {
    for sync in [false, true] {
        let s = Scratch::new(if sync { "leaf_lower_sync" } else { "leaf_lower" });
        let p = s.db();
        let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 65536).unwrap();
        eng.define_table("t", 64).unwrap();
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        eng.define_himo_in("t", "a", ValueType::Leaf, 0).unwrap();
        eng.define_himo_in("t", "b", ValueType::Leaf, 0).unwrap();
        if sync {
            eng.enable_sync_tables().unwrap();
        }
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
        let eng = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
        let (before, _) = header_version(&p);
        let plain = if sync { 17 } else { 16 };
        eng.declare_history(V).unwrap();
        assert_eq!(header_version(&p), (plain, before));
        eng.declare_history("t.a").unwrap();
        eng.declare_history("t.b").unwrap();
        assert_eq!(header_version(&p), (18, before));
        eng.drop_history("t.a").unwrap();
        assert_eq!(header_version(&p), (18, before), "Leaf の宣言が残っているのに下げた");
        eng.drop_history("t.b").unwrap();
        assert_eq!(header_version(&p), (plain, before));
        drop(eng);
        let eng = reopen(&p);
        assert_eq!(header_version(&p), (plain, before));
        assert_eq!(eng.history_declarations(), [V]);
        eng.drop_history(V).unwrap();
        assert_eq!(header_version(&p), (before, 0));
    }
}

/// #1122: 開けずに持ち越している Leaf の宣言 (`hist/` を落とした写し) がある間は v18 のまま。 外せば下がる。
#[test]
fn a_held_leaf_declaration_keeps_the_version() {
    let s = Scratch::new("leaf_held");
    let p = s.db();
    let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 65536).unwrap();
    eng.define_table("t", 64).unwrap();
    eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
    let hid = eng.define_himo_in("t", "body", ValueType::Leaf, 0).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let (before, _) = header_version(&p);
    eng.declare_history(V).unwrap();
    eng.declare_history("t.body").unwrap();
    drop(eng);
    for f in std::fs::read_dir(p.join("hist")).unwrap().flatten() {
        if f.file_name().to_string_lossy().starts_with(&format!("{hid:04}.")) && f.path().is_file() {
            std::fs::remove_file(f.path()).unwrap();
        }
    }
    let eng = reopen(&p);
    assert!(eng.history_starts_at("t.body").is_err(), "前提: 宣言を持ち越した");
    assert_eq!(eng.history_declarations(), [V, "t.body"]);
    assert_eq!(header_version(&p), (18, before));
    eng.drop_history("t.body").unwrap();
    assert_eq!(header_version(&p), (16, before));
}
