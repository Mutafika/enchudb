//! 別の目のレビュー (#1092): 差分の試験 (`review_hist_diff`) で見つけた物の、 小さい再現。

use enchudb_engine::engine::Engine;
use enchudb_engine::history::pack;
use enchudb_engine::transport::{InMemoryTransport, Transport, WireRecord};
use enchudb_engine::ValueType;
use enchudb_oplog::oplog::DecodedOp;
use enchudb_oplog::{make_eid, EntityId, Hlc, PeerId};
use enchudb_sync::Syncer;
use std::sync::Arc;

const CAP: usize = 16 * 1024 * 1024;
const COL: &str = "notes.note";

fn tmp_path(tag: &str) -> String {
    format!(
        "/tmp/enchudb-review-repro-{}-{}-{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
    )
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64
}

struct Peer {
    eng: Arc<Engine>,
    transport: Arc<dyn Transport>,
    syncer: Syncer,
}

fn make(path: &str, id: PeerId, cap: u32) -> Peer {
    let _ = std::fs::remove_dir_all(path);
    let mut e = Engine::create_with_capacity(path, 4096).unwrap();
    e.define_table("notes", cap).unwrap();
    e.define_himo_in("notes", "note", ValueType::Number, 0).unwrap();
    e.enable_sync_tables().unwrap();
    let rest = e.remaining_eid_capacity();
    if rest > 0 {
        e.define_table("pad", rest).unwrap();
    }
    let eng = Engine::concurrentize_with_oplog(e, CAP).unwrap();
    eng.set_peer_id(id);
    assert_eq!(eng.declare_history(COL), Ok(true));
    wrap(eng)
}

fn wrap(eng: Arc<Engine>) -> Peer {
    let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let syncer = Syncer::new(eng.clone(), transport.clone());
    Peer { eng, transport, syncer }
}

impl Peer {
    fn receive(&self, recs: &[WireRecord]) {
        self.transport.publish(recs[0].author_peer, recs.to_vec());
        self.syncer.pull_once(recs[0].author_peer);
    }
    fn versions(&self, world: EntityId, base: u64) -> Vec<(i64, Option<u64>, bool)> {
        let Some(row) = self.eng.history_row_of(world) else { return Vec::new() };
        self.eng.history(row, COL).unwrap().into_iter().map(|c| ((c.time >> 20) as i64 - base as i64, c.value, c.deleted)).collect()
    }
}

fn tie(wall: u64, a: PeerId, w: EntityId, hid: u16, v: u64) -> WireRecord {
    WireRecord::unsigned(Hlc { wall, logical: 0, peer: a }, a, DecodedOp::Tie { eid: w, himo_id: hid, value: v })
}

fn del(wall: u64, a: PeerId, w: EntityId) -> WireRecord {
    WireRecord::unsigned(Hlc { wall, logical: 0, peer: a }, a, DecodedOp::Delete { eid: w })
}

/// 削除より後の時刻の書き込みが先に届き、 その後に削除が届く (履歴は削除より後の書き込みを外す)。 そのまま **書き出して
/// (`oplog_sync`) から落ちる** (abort: page cache は残る)。 開き直すと、 外した書き込みが履歴に戻っている。 時刻の順に受けた peer
/// (削除が先に届き、 後の書き込みを捨てる) と答えが割れる。
///
/// `REVIEW_VARIANT`: `sync` (書き出してから落ちる) / `nosync` (書き出さずに落ちる) / `clean` (きれいに閉じる)。
#[test]
fn writes_voided_by_a_late_delete_come_back_after_a_crash() {
    let w = make_eid(3, 0);
    if let Ok(path) = std::env::var("REVIEW_REPRO_CHILD") {
        let base: u64 = std::env::var("REVIEW_REPRO_BASE").unwrap().parse().unwrap();
        let variant = std::env::var("REVIEW_REPRO_VARIANT").unwrap();
        let b = make(&path, 2, 8);
        let hid = b.eng.himo_id(COL).unwrap() as u16;
        let has = |k: &str| std::env::var("REVIEW_REPRO_OPTS").is_ok_and(|o| o.split(',').any(|x| x == k));
        if has("own") {
            // 自分の行を作って消す
            let r = b.eng.entity_in("notes").unwrap();
            b.eng.tie_to(r, COL, 100u32);
            b.eng.oplog_commit();
            b.eng.delete(r);
            b.eng.oplog_commit();
        }
        b.receive(&[tie(base + 78, 3, w, hid, 3), tie(base + 123, 3, w, hid, 4)]);
        if has("pull") {
            let _ = b.eng.pull_at(COL, 3, u64::MAX >> 1);
        }
        if has("midsync") {
            b.eng.oplog_sync().unwrap();
        }
        if has("kmin") {
            b.eng.history_set_kmin(COL, 2).unwrap();
        }
        if has("pull2") {
            let _ = b.eng.pull_at(COL, 2, u64::MAX >> 1);
        }
        if has("fill") {
            for i in 0..16u32 {
                let Ok(r) = b.eng.entity_in("notes") else { break };
                b.eng.tie_to(r, COL, 100 + i % 5);
                b.eng.oplog_commit();
            }
        }
        if has("more") {
            b.receive(&[tie(base + 146, 3, w, hid, 5), tie(base + 148, 3, w, hid, 6)]);
        }
        b.receive(&[del(base + 82, 5, w)]);
        assert_eq!(b.versions(w, base), vec![(78, Some(3), false), (82, None, true)], "前提: 落ちる前は削除より後の書き込みを外している");
        match variant.as_str() {
            "sync" => b.eng.oplog_sync().unwrap(),
            "nosync" => {
                b.eng.oplog_commit();
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            _ => {
                b.eng.oplog_sync().unwrap();
                drop(b);
                std::process::exit(0);
            }
        }
        std::process::abort();
    }
    let mut bad = Vec::new();
    for variant in ["clean", "sync", "nosync"] {
        let base = now_ms() + 600_000;
        let path = tmp_path(variant);
        let st = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "writes_voided_by_a_late_delete_come_back_after_a_crash", "--nocapture", "--test-threads", "1"])
            .env("REVIEW_REPRO_CHILD", &path)
            .env("REVIEW_REPRO_BASE", base.to_string())
            .env("REVIEW_REPRO_VARIANT", variant)
            .status()
            .unwrap();
        assert_eq!(st.success(), variant == "clean", "{variant}: 子の終わり方");
        let eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
        eng.set_peer_id(2);
        let b = wrap(eng);
        let got = b.versions(w, base);
        let at = b.eng.history_row_of(w).map(|r| b.eng.value_at(r, COL, pack(Hlc { wall: base + 130, logical: 0, peer: 0 })).unwrap().value);
        eprintln!("{variant}: 開き直した後の版 {got:?}、 +130 の値 {at:?}");
        if got != vec![(78, Some(3), false), (82, None, true)] {
            bad.push(format!("{variant}: {got:?}"));
        }
        drop(b);
        let _ = std::fs::remove_dir_all(&path);
    }
    assert!(bad.is_empty(), "外した書き込みが戻った: {bad:?}");
}

fn make3(path: &str, id: PeerId, cap: u32) -> Peer {
    let _ = std::fs::remove_dir_all(path);
    let mut e = Engine::create_with_capacity(path, 4096).unwrap();
    e.define_table("notes", cap).unwrap();
    e.define_himo_in("notes", "note", ValueType::Number, 0).unwrap();
    e.define_himo_in("notes", "aux", ValueType::Number, 0).unwrap();
    e.define_himo_in("notes", "plain", ValueType::Number, 0).unwrap();
    e.enable_sync_tables().unwrap();
    let rest = e.remaining_eid_capacity();
    if rest > 0 {
        e.define_table("pad", rest).unwrap();
    }
    let eng = Engine::concurrentize_with_oplog(e, CAP).unwrap();
    eng.set_peer_id(id);
    assert_eq!(eng.declare_history(COL), Ok(true));
    if std::env::var("REVIEW_NO_AUX").is_err() {
        assert_eq!(eng.declare_history("notes.aux"), Ok(true));
    }
    if std::env::var("REVIEW_NO_KMIN").is_err() {
        eng.history_set_kmin(COL, 2).unwrap();
    }
    wrap(eng)
}

/// 差分の試験の seed 98 (crash) を縮めた形。 `REVIEW_OMIT` = 抜く record の番号 (0..12) / 手 (p = 値の行集合を引く、 f = 埋める) の並び。
#[test]
fn seed98_reduced() {
    let omit = |k: &str| std::env::var("REVIEW_OMIT").is_ok_and(|o| o.split(',').any(|x| x == k));
    let cap: u32 = std::env::var("REVIEW_CAP").ok().and_then(|c| c.parse().ok()).unwrap_or(10);
    let (w30, w31, w50, w70, w10) = (make_eid(3, 0), make_eid(3, 1), make_eid(5, 0), make_eid(7, 0), make_eid(1, 0));
    let recs = |base: u64| -> (Vec<WireRecord>, Vec<WireRecord>) {
        let a = vec![
            tie(base + 7, 3, w30, 2, 5),
            tie(base + 60, 3, w70, 0, 6),
            tie(base + 76, 3, w70, 2, 1),
            tie(base + 78, 3, w31, 0, 3),
            del(base + 116, 3, w50),
            tie(base + 123, 3, w31, 0, 3),
        ];
        let b = vec![
            tie(base + 1, 5, w50, 0, 2),
            tie(base + 13, 5, w30, 0, 2),
            del(base + 26, 5, w50),
            del(base + 35, 5, w70),
            tie(base + 51, 5, w10, 0, 6),
            del(base + 82, 5, w31),
        ];
        let keep = |v: Vec<WireRecord>, off: usize| v.into_iter().enumerate().filter(|(i, _)| !omit(&(i + off).to_string())).map(|x| x.1).collect();
        (keep(a, 0), keep(b, 6))
    };
    if let Ok(path) = std::env::var("REVIEW_REPRO_CHILD") {
        let base: u64 = std::env::var("REVIEW_REPRO_BASE").unwrap().parse().unwrap();
        let b = make3(&path, 2, cap);
        let (a, c) = recs(base);
        b.receive(&a);
        if !omit("p") {
            let _ = b.eng.pull_at(COL, 2, u64::MAX >> 1);
        }
        if !omit("f") {
            for i in 0..64u32 {
                let Ok(r) = b.eng.entity_in("notes") else { break };
                b.eng.tie_to(r, COL, 100 + i % 5);
                b.eng.oplog_commit();
            }
        }
        b.receive(&c);
        if std::env::var("REVIEW_READ_BEFORE").is_ok() {
            eprintln!("落ちる前の版 {:?}", b.versions(w31, base));
        }
        b.eng.oplog_sync().unwrap();
        if omit("abort") {
            drop(b);
            std::process::exit(0);
        }
        std::process::abort();
    }
    let base = now_ms() + 600_000;
    let path = tmp_path("s98");
    if std::env::var("REVIEW_PARENT_FIRST").is_ok() {
        // 親が同じ path に先に DB を作って、 同じ事をして、 きれいに閉じる (子は消して作り直す)
        let b = make3(&path, 2, cap);
        let (a, c) = recs(base);
        b.receive(&a);
        let _ = b.eng.pull_at(COL, 2, u64::MAX >> 1);
        for i in 0..64u32 {
            let Ok(r) = b.eng.entity_in("notes") else { break };
            b.eng.tie_to(r, COL, 100 + i % 5);
            b.eng.oplog_commit();
        }
        b.receive(&c);
        drop(b);
        eprintln!("親が閉じた後の file: {:?}", std::fs::read_dir("/tmp").unwrap().filter_map(|e| e.ok()).map(|e| e.file_name().into_string().unwrap()).filter(|n| n.contains("review-repro-s98")).collect::<Vec<_>>());
    }
    let _ = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "seed98_reduced", "--nocapture", "--test-threads", "1"])
        .env("REVIEW_REPRO_CHILD", &path)
        .env("REVIEW_REPRO_BASE", base.to_string())
        .status()
        .unwrap();
    let eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
    eng.set_peer_id(2);
    let b = wrap(eng);
    let got = b.versions(w31, base);
    eprintln!("開き直した後の版 {got:?}");
    drop(b);
    let _ = std::fs::remove_dir_all(&path);
    assert_eq!(got, vec![(78, Some(3), false), (82, None, true)], "外した書き込みが戻った");
}

/// **見つけた物 1 (最小の形)**: 書き手 3 が行 w に t78・t123 と書き、 受け手が値の行集合を 1 回引く (`pull_at`)。 その後に書き手 5 の
/// 削除 (t82: t123 より前) が届く。 履歴は t123 の書き込みを外す (削除優先の線)。 `oplog_sync` で書き出してから process が落ちる
/// (abort: page cache は残る。 電源断ではない)。 開き直すと:
/// - 途中で表を自分の行で埋めていない時: w の履歴が **空** になる
/// - 埋めていた時: 外したはずの t123 の書き込みが戻り、 **t123 の削除の entry** (本当の削除は t82) が増える
/// 時刻の順に受けた peer は [t78, 削除 t82]。 きれいに閉じた時と、 落ちる前に `history` を 1 回読んだ時は正しい。
#[test]
fn a_late_delete_after_pull_at_is_lost_by_a_crash() {
    let w = make_eid(3, 0);
    if let Ok(path) = std::env::var("REVIEW_REPRO_CHILD") {
        let base: u64 = std::env::var("REVIEW_REPRO_BASE").unwrap().parse().unwrap();
        let variant = std::env::var("REVIEW_REPRO_VARIANT").unwrap();
        let has = |k: &str| variant.split('+').any(|x| x == k);
        let b = make(&path, 2, 8);
        let hid = b.eng.himo_id(COL).unwrap() as u16;
        b.receive(&[tie(base + 78, 3, w, hid, 3), tie(base + 123, 3, w, hid, 4)]);
        if has("pull") {
            let _ = b.eng.pull_at(COL, 9, u64::MAX >> 1);
        }
        if has("fill") {
            for i in 0..16u32 {
                let Ok(r) = b.eng.entity_in("notes") else { break };
                b.eng.tie_to(r, COL, 100 + i % 5);
                b.eng.oplog_commit();
            }
        }
        if !has("nodel") {
            b.receive(&[del(base + 82, 5, w)]);
        }
        if has("read") {
            let _ = b.versions(w, base);
        }
        if has("nosync") {
            b.eng.oplog_commit();
            std::thread::sleep(std::time::Duration::from_millis(50));
        } else {
            b.eng.oplog_sync().unwrap();
        }
        if has("clean") {
            drop(b);
            std::process::exit(0);
        }
        std::process::abort();
    }
    let want = vec![(78, Some(3), false), (82, None, true)];
    let mut bad = Vec::new();
    for variant in ["pull", "pull+fill", "pull+nosync", "pull+fill+nosync", "fill", "none", "pull+clean", "pull+fill+clean", "pull+read", "pull+fill+read", "pull+nodel", "nodel", "pull+nodel+nosync"] {
        let base = now_ms() + 600_000;
        let path = tmp_path("late-del");
        let _ = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_late_delete_after_pull_at_is_lost_by_a_crash", "--nocapture", "--test-threads", "1"])
            .env("REVIEW_REPRO_CHILD", &path)
            .env("REVIEW_REPRO_BASE", base.to_string())
            .env("REVIEW_REPRO_VARIANT", variant)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        let eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
        eng.set_peer_id(2);
        let b = wrap(eng);
        let got = b.versions(w, base);
        let row = b.eng.history_row_of(w);
        let at = |d: u64| row.map(|r| b.eng.value_at(r, COL, pack(Hlc { wall: base + d, logical: 0, peer: 0 })).unwrap().value);
        let ok = got == want;
        if !ok {
            for id in [Some(w), b.eng.resolve_remote_eid_existing(w)].into_iter().flatten() {
                let raw: Vec<_> = b.eng.history_raw(id, COL).into_iter().map(|r| ((r.0 >> 20) as i64 - base as i64, r.1, r.2, r.3, r.4, r.5)).collect();
                eprintln!("     {variant}: raw({id:x}) {raw:?}");
            }
        }
        if let Some(l) = b.eng.resolve_remote_eid_existing(w) {
            let by_local: Vec<_> = b.eng.history(l, COL).unwrap().into_iter().map(|c| ((c.time >> 20) as i64 - base as i64, c.value, c.deleted)).collect();
            if by_local != got {
                eprintln!("     {variant}: この DB の番号 {l:x} で読んだ版 {by_local:?} / raw {:?}", b.eng.history_raw(l, COL).len());
            }
        }
        eprintln!(
            "{} {variant:18}: 版 {got:?} / row_of {row:x?} / 写像 {:x?} / +80 の値 {:?} / +130 の値 {:?}",
            if ok { "ok  " } else { "割れ" },
            b.eng.resolve_remote_eid_existing(w),
            at(80),
            at(130)
        );
        if !ok {
            bad.push(variant);
        }
        drop(b);
        let _ = std::fs::remove_dir_all(&path);
    }
    assert!(bad.is_empty(), "開き直した後の履歴が、 時刻の順に受けた peer の答え {want:?} と違う: {bad:?}");
}

/// 他の peer の行を自分で消す / 自分の行を消して場所を使い回す → **書き出さずに** process が落ちる (abort) → 開き直す (WAL の再生)。
/// 落ちる前に読んだ版の並びと、 開き直した後の版の並びを比べる (同じ DB の中で、 落ちる前後で答えが変わらない事)。
#[test]
fn own_deletes_replayed_after_a_crash() {
    let w = make_eid(3, 0);
    let dump = |b: &Peer, base: u64, own: &[EntityId]| -> String {
        let mut s = format!("w={:?}", b.versions(w, base));
        for &r in own {
            let v: Vec<_> = b.eng.history(r, COL).unwrap().into_iter().map(|c| ((c.time >> 20) as i64 - base as i64, c.value, c.deleted)).collect();
            s += &format!(" {r:x}={v:?}");
        }
        s
    };
    if let Ok(path) = std::env::var("REVIEW_REPRO_CHILD") {
        let base: u64 = std::env::var("REVIEW_REPRO_BASE").unwrap().parse().unwrap();
        let variant = std::env::var("REVIEW_REPRO_VARIANT").unwrap();
        let has = |k: &str| variant.split('+').any(|x| x == k);
        let b = make(&path, 2, 4);
        let hid = b.eng.himo_id(COL).unwrap() as u16;
        b.receive(&[tie(base + 10, 3, w, hid, 3)]);
        if has("presync") {
            b.eng.oplog_sync().unwrap();
        }
        let mut own = Vec::new();
        let fill = |own: &mut Vec<EntityId>| {
            for i in 0..8u32 {
                let Ok(r) = b.eng.entity_in("notes") else { break };
                b.eng.tie_to(r, COL, 100 + i);
                b.eng.oplog_commit();
                own.push(r);
            }
        };
        if has("owndel") {
            let row = b.eng.resolve_remote_eid_existing(w).unwrap();
            b.eng.delete(row);
            b.eng.oplog_commit();
        }
        if has("latedel") {
            // 自分の削除より前の時刻の、 他の peer の削除が後から届く
            b.receive(&[del(base + 20, 5, w)]);
        }
        fill(&mut own);
        if has("drain") {
            for &r in &own {
                b.eng.delete(r);
                b.eng.oplog_commit();
            }
            fill(&mut own);
            if has("drain2") {
                let n = own.len();
                for &r in &own[n.saturating_sub(4)..] {
                    b.eng.delete(r);
                    b.eng.oplog_commit();
                }
            }
            if has("fill3") {
                fill(&mut own);
            }
        }
        let ids: Vec<String> = own.iter().map(|r| format!("{r:x}")).collect();
        std::fs::write(format!("{path}.before"), format!("{}\n{}", ids.join(","), dump(&b, base, &own))).unwrap();
        b.eng.oplog_commit();
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::process::abort();
    }
    let mut bad = Vec::new();
    for variant in ["owndel", "owndel+latedel", "owndel+drain", "owndel+drain+drain2", "drain", "drain+drain2", "drain+drain2+fill3", "presync+drain+drain2+fill3", "presync+owndel+drain+drain2", "presync+owndel+latedel+drain+drain2"] {
        let base = now_ms() + 600_000;
        let path = tmp_path("own-del");
        let _ = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "own_deletes_replayed_after_a_crash", "--nocapture", "--test-threads", "1"])
            .env("REVIEW_REPRO_CHILD", &path)
            .env("REVIEW_REPRO_BASE", base.to_string())
            .env("REVIEW_REPRO_VARIANT", variant)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        let before = std::fs::read_to_string(format!("{path}.before")).unwrap();
        let (ids, before) = before.split_once('\n').unwrap();
        let own: Vec<EntityId> = ids.split(',').filter(|x| !x.is_empty()).map(|x| u64::from_str_radix(x, 16).unwrap()).collect();
        let eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
        eng.set_peer_id(2);
        let b = wrap(eng);
        let after = dump(&b, base, &own);
        let ok = before == after;
        eprintln!("{} {variant}", if ok { "ok  " } else { "割れ" });
        if !ok {
            eprintln!("     落ちる前 {before}\n     開いた後 {after}");
            bad.push(variant);
        }
        drop(b);
        let _ = std::fs::remove_dir_all(&path);
        let _ = std::fs::remove_file(format!("{path}.before"));
    }
    assert!(bad.is_empty(), "落ちる前と開き直した後で履歴が違う: {bad:?}");
}

/// 書き手の peer が 64 を越える DB (棚は書き手の peer ごとに 1 本、 上限 64)。 `REVIEW_PEERS` 人 (既定 70) の書き手から 1 行ずつ受け、
/// きれいに閉じて開き直す。 全部の行の履歴が読める事・書き手で開ける事。
#[test]
fn more_than_64_writers() {
    let n: u32 = std::env::var("REVIEW_PEERS").ok().and_then(|x| x.parse().ok()).unwrap_or(70);
    let path = tmp_path("peers");
    let base = now_ms() + 600_000;
    let b = make(&path, 2, 256);
    let hid = b.eng.himo_id(COL).unwrap() as u16;
    let authors: Vec<PeerId> = (0..n).map(|k| 10 + k as PeerId).collect();
    for &a in &authors {
        b.receive(&[tie(base + a as u64, a, make_eid(a, 0), hid, a as u64)]);
    }
    let faults = b.eng.fault_total();
    let read = |b: &Peer| -> Vec<PeerId> {
        authors.iter().copied().filter(|&a| b.versions(make_eid(a, 0), base) != vec![(a as i64, Some(a as u64), false)]).collect()
    };
    let missing = read(&b);
    eprintln!("受けた直後: 履歴の読めない書き手 {} 人 {:?} / fault {faults}", missing.len(), &missing[..missing.len().min(8)]);
    b.eng.oplog_sync().unwrap();
    drop(b);
    let lanes = std::fs::read_dir(format!("{path}/hist")).map(|d| d.filter_map(|e| e.ok()).filter(|e| e.file_name().to_string_lossy().starts_with("lane-")).count()).unwrap_or(0);
    eprintln!("棚の dir: {lanes} 本");
    let opened = Engine::open_concurrent_with_oplog(&path, CAP);
    let msg = match &opened {
        Ok(_) => "開けた".to_string(),
        Err(e) => format!("開けない: {e}"),
    };
    eprintln!("開き直し: {msg}");
    let after = opened.ok().map(|eng| {
        eng.set_peer_id(2);
        let b = wrap(eng);
        let m = read(&b);
        let declared = b.eng.history_declarations();
        eprintln!("開き直した後: 履歴の読めない書き手 {} 人 / 宣言 {declared:?} / value_at {:?}", m.len(), b.eng.value_at(make_eid(10, 0), COL, u64::MAX >> 1).map(|a| a.value));
        m
    });
    let _ = std::fs::remove_dir_all(&path);
    assert!(missing.is_empty(), "受けた直後に履歴の読めない書き手: {missing:?}");
    assert!(after.as_ref().is_some_and(|m| m.is_empty()), "開き直した後: {msg} / 読めない書き手 {after:?}");
}
