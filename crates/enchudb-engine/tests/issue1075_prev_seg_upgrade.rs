//! #1075: 前の形 `PRV4` の `prev.seg` (場所ごとの配列を場所の並びで持つ、 0.38.x) を持つ DB を開く。
//!
//! 書ける open は `prev.seg` を開く前に `PRV5` (使い回した場所の page だけを持つ形) へ写して上げ、 前の住人の記録 (開く時に戻す
//! 削除・再生の守り・場所の記録) を落とさない。 manifest (segment の長さの下限) が前の形の長さを覚えていても、 上げた後に開ける。
//! readonly の open は前の形のまま読む。
//!
//! 前の形の像は、 今の binary で作った落ちた像 (kill = page cache は残る) の `prev.seg` を、 前の形の並びに byte で組み直して作る
//! (header の 0..24 は同じ、 magic を `PRV4` に、 配列の件 (32 B) を場所の並びの位置 `4 KiB + 2 MiB + 32 × 場所` に)。
//!
//! unix だけ (Windows は `PRV4` のまま使い、 上げない)。
#![cfg(unix)]

use enchudb_engine::engine::Engine;
use enchudb_engine::ValueType;
use enchudb_oplog::Hlc;
use enchudb_oplog::oplog::DecodedOp;
use std::path::Path;
use std::sync::Arc;

const WAL: usize = 4 * 1024 * 1024;
/// header と log の 2 区画 (前の形の配列 / 今の形の目次の目次の始まり)
const ARRAY_OFF: usize = 4096 + 2 * 1024 * 1024;
const PAGE: usize = 4096;
const PAGE_SLOTS: usize = 128;
const LEAF_WORDS: usize = 1024;
const LEAF_SLOTS: usize = PAGE_SLOTS * LEAF_WORDS;

fn tmp_path(tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("enchudb-issue1075-up-{tag}-{}-{nanos}", std::process::id())).to_str().unwrap().to_string()
}

struct Cleanup(Vec<String>);
impl Drop for Cleanup {
    fn drop(&mut self) {
        for p in &self.0 {
            let _ = std::fs::remove_dir_all(p);
        }
    }
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    let mut entries: Vec<std::fs::DirEntry> = std::fs::read_dir(from).unwrap().map(|e| e.unwrap()).collect();
    // `pkformer` のまとめ直しは `pkformer` → log の順に置き換える (tests/prev_seg.rs と同じ)
    entries.sort_by_key(|e| e.file_name() == "pkformer");
    for entry in entries {
        let dest = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &dest);
        } else if !entry.file_name().to_string_lossy().ends_with(".tmp") {
            std::fs::copy(entry.path(), dest).unwrap();
        }
    }
}

/// 表 t (枠 `cap`、 名前 k = Number) の sync する DB (WAL 付き、 peer 1)。
fn create(path: &str, cap: u32) -> Arc<Engine> {
    let mut eng = Engine::create_with_capacity(path, 1024).unwrap();
    eng.define_table("t", cap).unwrap();
    eng.define_himo_in("t", "k", ValueType::Number, 0).unwrap();
    let k = eng.himo_id("t.k").unwrap() as u16;
    eng.set_table_pk("t", k).unwrap();
    eng.enable_sync_tables().unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(eng, WAL).unwrap();
    eng.set_peer_id(1);
    eng
}

fn open(path: &str) -> Arc<Engine> {
    let eng = Engine::open_concurrent_with_oplog(path, WAL).unwrap();
    eng.set_peer_id(1);
    eng
}

fn add(eng: &Engine, k: u32) -> u64 {
    let e = eng.entity_in("t").unwrap();
    eng.tie_to(e, "t.k", k);
    eng.oplog_commit();
    e
}

/// 行 x を消して名前 `k` の行で場所を使い回す。 (新しい行, x の削除の版数)。
fn reuse(eng: &Engine, x: u64, k: u32) -> (u64, Hlc) {
    eng.delete(x);
    eng.oplog_commit();
    let tomb = eng.tombstone_hlc(x);
    let y = add(eng, k);
    assert_eq!(eng.eid_slot(y), eng.eid_slot(x), "前提: 場所を使い回した");
    (y, tomb)
}

fn u32_at(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(b[off..off + 4].try_into().unwrap())
}

/// DB `db` の `PRV5` の `prev.seg` を前の形 `PRV4` に組み直し、 manifest の `prev.seg` の長さを前の形の長さにする (前の binary が書いた
/// manifest と同じ)。 組み直した配列の件の数。
fn to_prv4(db: &str) -> usize {
    let path = Path::new(db).join("prev.seg");
    let new = std::fs::read(&path).unwrap();
    assert_eq!(&new[..4], b"PRV5", "前提: 今の形");
    let slots = u32_at(&new, 24) as usize;
    let top_len = (slots.div_ceil(LEAF_SLOTS) * 4).div_ceil(PAGE) * PAGE;
    let data = ARRAY_OFF + top_len;
    let page = |n: u32| (n != 0).then(|| data + (n as usize - 1) * PAGE).filter(|&o| o + PAGE <= new.len());
    let mut entries: Vec<(usize, &[u8])> = Vec::new();
    for t in 0..slots.div_ceil(LEAF_SLOTS) {
        let Some(leaf) = page(u32_at(&new, ARRAY_OFF + 4 * t)) else { continue };
        for i in 0..LEAF_WORDS {
            let Some(p) = page(u32_at(&new, leaf + 4 * i)) else { continue };
            for k in 0..PAGE_SLOTS {
                let e = &new[p + 32 * k..p + 32 * k + 32];
                if e.iter().any(|&b| b != 0) {
                    entries.push(((t * LEAF_WORDS + i) * PAGE_SLOTS + k, e));
                }
            }
        }
    }
    let end = entries.iter().map(|&(s, _)| ARRAY_OFF + 32 * (s + 1)).max().unwrap_or(ARRAY_OFF);
    let mut old = vec![0u8; end];
    old[..ARRAY_OFF].copy_from_slice(&new[..ARRAY_OFF]);
    old[..4].copy_from_slice(b"PRV4");
    old[24..32].fill(0);
    for &(s, e) in &entries {
        old[ARRAY_OFF + 32 * s..ARRAY_OFF + 32 * s + 32].copy_from_slice(e);
    }
    std::fs::write(&path, &old).unwrap();
    // manifest (`segments`: 1 行目 = 版、 `<file> <長さ>` の行、 最後に `end <行の数>`) に前の形の長さを置く
    let manifest = Path::new(db).join("segments");
    let text = std::fs::read_to_string(&manifest).unwrap();
    let mut lines: Vec<String> =
        text.lines().filter(|l| !l.starts_with("prev.seg ") && !l.starts_with("end ")).map(String::from).collect();
    lines.push(format!("prev.seg {end}"));
    lines[1..].sort();
    let n = lines.len() - 1;
    lines.push(format!("end {n}"));
    std::fs::write(&manifest, lines.join("\n") + "\n").unwrap();
    entries.len()
}

fn magic(db: &str) -> Vec<u8> {
    std::fs::read(Path::new(db).join("prev.seg")).unwrap()[..4].to_vec()
}

/// 書き出していない周期の使い回し (自分の行 X の場所を Y で) を持つ落ちた像の `prev.seg` を前の形にしても、 書ける open は `PRV5` に上げて
/// X の削除を記録から戻す (`.eidmap` に無い削除)。 readonly の open は前の形のまま記録を読む。 上げた後も開き直せる (manifest)。
#[test]
fn a_prv4_crash_image_is_upgraded_and_restores_the_former_resident() {
    let (p, img) = (tmp_path("restore"), tmp_path("restore-img"));
    let _c = Cleanup(vec![p.clone(), img.clone()]);
    let (x, y, tomb) = {
        let eng = create(&p, 2);
        let x = add(&eng, 7);
        add(&eng, 1);
        eng.oplog_sync().unwrap();
        eng.persist_sync_state().unwrap();
        let hold = eng.hold_consumer();
        let (y, tomb) = reuse(&eng, x, 7);
        assert!(eng.eidmap_disk_diff().unwrap().is_some(), "前提: 移した削除は `.eidmap` に無い");
        eng.oplog_sync().unwrap();
        copy_dir(Path::new(&p), Path::new(&img));
        drop(hold);
        (x, y, tomb)
    };
    assert_eq!(to_prv4(&img), 1, "前提: 配列の記録が 1 件");
    let slot = enchudb_oplog::eid_local(y) & 0x00FF_FFFF;
    let want = Some((1, enchudb_oplog::eid_local(x), tomb, true));
    {
        let ro = Engine::open_readonly(&img).unwrap();
        assert_eq!(ro.prev_seg_form(), Some((true, 0)), "readonly の open が前の形を使わない");
        assert_eq!(ro.prev_resident_of_slot(ro.eid_slot(y)), want, "readonly の open が前の形の記録を読まない");
    }
    assert_eq!(magic(&img), b"PRV4", "readonly の open が上げた");
    let deletes_of = |eng: &Engine| -> Vec<Hlc> {
        let (records, _) = eng.state_records();
        records
            .iter()
            .filter_map(|r| match r.op {
                DecodedOp::Delete { eid } if eid == x => Some(r.hlc),
                _ => None,
            })
            .collect()
    };
    let eng = open(&img);
    assert_eq!(magic(&img), b"PRV5", "書ける open が上げていない");
    // 上げた直後に落ちた像 (manifest を書き直す前) も開ける: manifest が前の形の長さを覚えていると 「途中で切れた segment」 で断る
    let killed = tmp_path("restore-killed");
    let _k = Cleanup(vec![killed.clone()]);
    copy_dir(Path::new(&img), Path::new(&killed));
    assert!(
        Engine::open_concurrent_with_oplog(&killed, WAL).is_ok(),
        "上げた直後の像を開けない (manifest が前の形の長さのまま)"
    );
    assert_eq!(eng.prev_seg_form(), Some((false, 2)), "上げた形 (目次の page と記録の page)");
    assert_eq!(eng.eid_slot(y), slot);
    assert_eq!(eng.prev_resident_of_slot(slot), want, "上げた後に場所の記録が引けない");
    assert_eq!(eng.prev_residents_restored(), 1, "上げた後に X の削除を記録から戻していない");
    assert_eq!(deletes_of(&eng), vec![tomb], "state の X の Delete");
    assert_eq!(eng.get(y, "t.k"), Some(7));
    drop(eng);
    let eng = open(&img);
    assert_eq!(eng.prev_resident_of_slot(slot), want, "開き直した後に場所の記録が引けない");
    assert_eq!(eng.prev_seg_form(), Some((false, 2)));
}

/// review946c [D] の形を前の形の `prev.seg` で: 1 回目の使い回し (X → Y) の周期は書き出し済み、 2 回目 (Y → Z) は書き出していない。
/// 上げた後も、 再生は X の Delete を Z の場所に当てない (log に残る 1 回目の記録の守り) し、 戻すのは 2 回目だけ。
#[test]
fn a_prv4_crash_image_keeps_the_replay_guard_after_the_upgrade() {
    let (p, img) = (tmp_path("guard"), tmp_path("guard-img"));
    let _c = Cleanup(vec![p.clone(), img.clone()]);
    let eng = create(&p, 1);
    let hk = eng.himo_id("t.k").unwrap() as u16;
    let x = add(&eng, 7);
    eng.oplog_sync().unwrap();
    eng.persist_sync_state().unwrap();
    let z = {
        let _hold = eng.hold_consumer();
        let (y, _) = reuse(&eng, x, 8);
        eng.persist_sync_state().unwrap();
        let (z, _) = reuse(&eng, y, 9);
        copy_dir(Path::new(&p), Path::new(&img));
        z
    };
    drop(eng);
    to_prv4(&img);
    let eng = open(&img);
    assert_eq!(magic(&img), b"PRV5");
    assert_eq!(eng.prev_residents_restored(), 1, "開く時に戻すのは 2 回目 (書き出していない周期) の記録だけ");
    assert_eq!(eng.get(z, "t.k"), Some(9), "開いた像で Z が生きている");
    assert!(!eng.is_live(x));
    assert_eq!(eng.deleted_name_version(hk, 9), None, "再生した X の Delete が Z の名前 9 を消した名前にした");
}
