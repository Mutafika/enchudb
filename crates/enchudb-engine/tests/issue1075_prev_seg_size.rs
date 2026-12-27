//! #1075: `prev.seg` (場所を使い回した時の前の住人の記録) の大きさは、 使い回した場所の page の数に比例する。
//!
//! 前は場所ごとの配列 (32 B / 場所) を **使い回した場所の最大** まで伸ばした: 表 10 個 (各 100 万) の後ろの表で 1 行使い回しただけで
//! 見かけ 290 MB、 表の中に散った使い回しは APFS が穴を実体化して表ごとに約 32 MB。 今は 128 場所 (4 KiB) の page を使い回した
//! 場所の分だけ file の後ろへ詰めて足す (引くのは log の後ろの目次の目次 (予約 131072 場所ごとに 4 B) → 目次の page → 記録の page。
//! 目次の page も足した page の 1 つ)。
//!
//! 形は issue の測りと同じ: 前に表 9 個 (各 100 万) を置き、 後ろの表 t9 を埋めてから、 1 行 / 100 行 / 1 万行を散らして消して足す
//! (t9 の枠は 2 万に縮めた。 場所は 900 万の後ろで同じ)。 見るのは file の見かけの長さと実ディスク (`st_blocks`) の上限。
//!
//! unix だけ (Windows は `prev.seg` を `PRV4` のまま使い、 見かけは予約の長さ)。 実ディスクの上限は Linux だけで見る (review [5]):
//! APFS は書いた所に挟まれた 16 MiB 未満の穴を実体化する (#400) ので、 log の 2 区画の書いていない所 (各 1 MiB 弱) も実ディスクに
//! なる見込み (確かめていない)。
#![cfg(unix)]

use enchudb_engine::{Engine, ValueType};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;

const BEFORE: u32 = 9;
const FRONT_CAP: u32 = 1_000_000;
const CAP: u32 = 20_000;
/// `prev.seg` の header と log の 2 区画
const LOG_END: u64 = 4096 + 2 * 1024 * 1024;
/// 記録の page (128 場所)
const PAGE: u64 = 4096;
const PAGE_SLOTS: u32 = 128;
/// 目次の page 1 つが覆う場所
const LEAF_SLOTS: u32 = 128 * 1024;

/// OS の page の大きさ (`SegmentMap` は segment をこの境まで伸ばす)。
fn os_page() -> u64 {
    // SAFETY: 引数の無い問い合わせ
    unsafe { libc::sysconf(libc::_SC_PAGESIZE) as u64 }
}

struct Db(String);

impl Drop for Db {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch(tag: &str) -> Db {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let path = format!("{}/enchudb-issue1075-{tag}-{}-{nanos}", std::env::temp_dir().display(), std::process::id());
    let _ = std::fs::remove_dir_all(&path);
    Db(path)
}

/// 表 t0..t8 (各 100 万、 空) と後ろの表 t9 (枠 2 万、 名前 k) の sync する DB。 t9 を埋めて返す。
fn filled(db: &Db) -> (Arc<Engine>, Vec<u64>) {
    let mut eng = Engine::create_with_capacity(&db.0, BEFORE * FRONT_CAP + CAP + 4096).unwrap();
    for t in 0..BEFORE {
        eng.define_table(&format!("t{t}"), FRONT_CAP).unwrap();
        eng.define_himo_in(&format!("t{t}"), "k", ValueType::Number, 0).unwrap();
    }
    eng.define_table("t9", CAP).unwrap();
    eng.define_himo_in("t9", "k", ValueType::Number, 0).unwrap();
    let k = eng.himo_id("t9.k").unwrap() as u16;
    eng.set_table_pk("t9", k).unwrap();
    eng.enable_sync_tables().unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(eng, 16 << 20).unwrap();
    eng.set_peer_id(1);
    let rows: Vec<u64> = (0..CAP)
        .map(|v| {
            let e = eng.entity_in("t9").unwrap();
            eng.tie_to(e, "t9.k", v);
            e
        })
        .collect();
    eng.oplog_commit();
    eng.oplog_sync().unwrap();
    (eng, rows)
}

/// `prev.seg` の (見かけの長さ, 実ディスク, header の予約の場所の数)。
fn prev_seg_size(db: &Db) -> (u64, u64, u32) {
    let p = Path::new(&db.0).join("prev.seg");
    let md = std::fs::metadata(&p).unwrap();
    let bytes = std::fs::read(&p).unwrap();
    let slots = u32::from_le_bytes(bytes[24..28].try_into().unwrap());
    (md.len(), md.blocks() * 512, slots)
}

#[test]
fn prev_seg_grows_with_the_pages_of_the_reused_slots() {
    for n in [1u32, 100, 10_000] {
        let db = scratch(&format!("n{n}"));
        let (eng, rows) = filled(&db);
        let stride = (CAP / n) as usize;
        let mut slots = std::collections::BTreeSet::new();
        for (i, &x) in rows.iter().step_by(stride).take(n as usize).enumerate() {
            eng.delete(x);
            eng.oplog_commit();
            let y = eng.entity_in("t9").unwrap();
            eng.tie_to(y, "t9.k", CAP + i as u32);
            assert_eq!(eng.eid_slot(y), eng.eid_slot(x), "前提: 場所を使い回した (表は満杯)");
            assert!(eng.prev_resident_of_slot(eng.eid_slot(y)).is_some(), "前提: 前の住人を記録した");
            slots.insert(eng.eid_slot(y));
        }
        eng.oplog_commit();
        eng.oplog_sync().unwrap();
        let first = *slots.first().unwrap();
        assert!(first >= BEFORE * FRONT_CAP, "前提: 後ろの表の場所 ({first})");
        let distinct = |per: u32| slots.iter().map(|s| s / per).collect::<std::collections::BTreeSet<_>>().len() as u64;
        let pages = distinct(PAGE_SLOTS) + distinct(LEAF_SLOTS);
        assert_eq!(eng.prev_seg_form(), Some((false, pages as u32)), "n {n}: 記録の page の数");
        let (len, disk, reserve) = prev_seg_size(&db);
        // 目次の目次 (予約 131072 場所ごとに 4 B、 page の境まで)
        let dir = (u64::from(reserve.div_ceil(LEAF_SLOTS)) * 4).div_ceil(PAGE) * PAGE;
        // 先回りの 64 KiB の後、 OS の page の境まで切り上げる (macOS の arm64 は 16 KiB、 #1127)
        let apparent_max = (LOG_END + dir + pages * PAGE + 64 * 1024).next_multiple_of(os_page());
        // 実ディスク: header・log に積んだ件 (48 B)・目次の目次・page と、 先回りの分
        let disk_max = 128 * 1024 + u64::from(n) * 48 + dir + pages * PAGE;
        eprintln!("n {n}: pages {pages}, prev.seg {len} B apparent / {disk} B on disk (max {apparent_max} / {disk_max})");
        assert!(len <= apparent_max, "n {n}: prev.seg の見かけ {len} B が使い回した page の分 ({apparent_max} B) を越えた");
        if cfg!(target_os = "linux") {
            assert!(disk <= disk_max, "n {n}: prev.seg の実ディスク {disk} B が使い回した page の分 ({disk_max} B) を越えた");
        }
        // 開き直しても記録が引ける
        let last = *slots.last().unwrap();
        let rec = eng.prev_resident_of_slot(last);
        drop(eng);
        let eng = Engine::open_concurrent_with_oplog(&db.0, 16 << 20).unwrap();
        assert_eq!(eng.prev_resident_of_slot(last), rec, "n {n}: 開き直した後に記録が引けない");
        assert_eq!(eng.prev_seg_form(), Some((false, pages as u32)));
    }
}
