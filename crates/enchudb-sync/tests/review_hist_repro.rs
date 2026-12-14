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
        if std::env::var("REVIEW_RAW").is_ok() {
            let raw: Vec<_> = b.eng.history_raw_shelf(w, COL).into_iter().map(|r| (r.0, r.1, r.2, r.3, (r.4 >> 20) as i64 - base as i64, r.5)).collect();
            eprintln!("child shelf raw {raw:?}");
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
    let only = std::env::var("REVIEW_VARIANTS").ok();
    for variant in ["pull", "pull+fill", "pull+nosync", "pull+fill+nosync", "fill", "none", "pull+clean", "pull+fill+clean", "pull+read", "pull+fill+read", "pull+nodel", "nodel", "pull+nodel+nosync"] {
        if only.as_deref().is_some_and(|o| !o.split(',').any(|x| x == variant)) {
            continue;
        }
        // 削除を届けない形の答えは、 2 つの書き込み
        let want = if variant.split('+').any(|x| x == "nodel") { vec![(78, Some(3), false), (123, Some(4), false)] } else { want.clone() };
        let base = now_ms() + 600_000;
        let path = tmp_path("late-del");
        let _ = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_late_delete_after_pull_at_is_lost_by_a_crash", "--nocapture", "--test-threads", "1"])
            .env("REVIEW_REPRO_CHILD", &path)
            .env("REVIEW_REPRO_BASE", base.to_string())
            .env("REVIEW_REPRO_VARIANT", variant)
            .stdout(std::process::Stdio::null())
            .stderr(if std::env::var("REVIEW_RAW").is_ok() { std::process::Stdio::inherit() } else { std::process::Stdio::null() })
            .status()
            .unwrap();
        let eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
        eng.set_peer_id(2);
        let b = wrap(eng);
        let got = b.versions(w, base);
        let row = b.eng.history_row_of(w);
        let at = |d: u64| row.map(|r| b.eng.value_at(r, COL, pack(Hlc { wall: base + d, logical: 0, peer: 0 })).unwrap().value);
        let ok = got == want;
        if std::env::var("REVIEW_RAW").is_ok() {
            let raw: Vec<_> = b.eng.history_raw_shelf(w, COL).into_iter().map(|r| (r.0, r.1, r.2, r.3, (r.4 >> 20) as i64 - base as i64, r.5)).collect();
            eprintln!("parent shelf raw {raw:?}");
        }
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
        if has("mixed") {
            // 自分の行 → 消す → 他の peer の行が同じ場所を使う → 消える → 自分の行 → 消す → 自分の行 …
            for round in 0..4u64 {
                let n0 = own.len();
                fill(&mut own);
                for &r in &own[n0..] {
                    b.eng.delete(r);
                    b.eng.oplog_commit();
                }
                let fs: Vec<EntityId> = (0..3).map(|k| make_eid(5, (round * 8 + k) as u32)).collect();
                let t = base + 100 + round * 10;
                b.receive(&fs.iter().map(|&f| tie(t, 5, f, hid, 7)).collect::<Vec<_>>());
                b.receive(&fs.iter().map(|&f| del(t + 1, 5, f)).collect::<Vec<_>>());
            }
            fill(&mut own);
        }
        let ids: Vec<String> = own.iter().map(|r| format!("{r:x}")).collect();
        std::fs::write(format!("{path}.before"), format!("{}\n{}", ids.join(","), dump(&b, base, &own))).unwrap();
        b.eng.oplog_commit();
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::process::abort();
    }
    let mut bad = Vec::new();
    for variant in ["owndel", "owndel+latedel", "owndel+drain", "owndel+drain+drain2", "mixed", "presync+mixed", "drain", "drain+drain2", "drain+drain2+fill3", "presync+drain+drain2+fill3", "presync+owndel+drain+drain2", "presync+owndel+latedel+drain+drain2"] {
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
    // 表の枠は書き手の数より大きく (埋まった表に届いた作成は捨てる: 前からの決まり。 ここで見るのは棚の数)
    let b = make(&path, 2, (n + 64).max(256));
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

/// 3 周目の再生の直し (`hist_replayed_gone`) の隣: 他の peer の行 X に自分で書く → X が消える (書き手の削除を受ける) →
/// **場所は使い回さない** → 本体の書き出しの途中 (場所の世代は届き、 履歴の置き場は届かない段) で電源が落ちた像を開く。
/// 時刻の順に受けた peer は [X の書き込み, 自分の書き込み, 削除]。 `REVIEW_PL_REUSE=1` なら場所を使い回す (3 周目の試験の形)。
#[cfg(all(feature = "crashsim", unix))]
#[test]
fn an_own_write_to_a_dead_row_that_was_not_reused_survives_power_loss() {
    use enchudb_engine::engine::write_out_hook::{self, Phase};
    use enchudb_oplog::crashsim::{self, Mode};
    let world = make_eid(1, 0);
    let mut bad = Vec::new();
    for (own_delete, reuse, phase) in [
        (false, false, Phase::BeforeHistory),
        (false, false, Phase::DeletesClosed),
        (true, false, Phase::BeforeHistory),
        (true, false, Phase::DeletesClosed),
        (false, true, Phase::BeforeHistory),
        (true, true, Phase::BeforeHistory),
    ] {
        let what = format!("自分で消す={own_delete} 使い回す={reuse} 段={phase:?}");
        let base = now_ms() + 600_000;
        crashsim::start();
        let path = tmp_path("pl");
        let img = format!("{path}-img");
        let b = make(&path, 2, 4);
        let hid = b.eng.himo_id(COL).unwrap() as u16;
        b.receive(&[tie(base, 1, world, hid, 1)]);
        b.eng.oplog_sync().unwrap();
        let hold = b.eng.hold_consumer();
        let row = b.eng.resolve_remote_eid_existing(world).unwrap();
        let mine = if own_delete {
            b.eng.delete(row);
            b.eng.oplog_commit();
            let t = b.eng.history(b.eng.history_row_of(world).unwrap(), COL).unwrap().last().unwrap().time;
            let mut r = del(0, 2, world);
            r.hlc = Hlc { peer: 2, ..enchudb_engine::history::unpack(t) };
            r
        } else {
            b.eng.tie_to(row, COL, 50u32);
            b.eng.oplog_commit();
            let mut r = tie(0, 2, world, hid, 50);
            r.hlc = b.eng.cell_hlc(row, hid);
            r
        };
        if !own_delete {
            b.receive(&[del(base + 20, 1, world)]);
        }
        if reuse {
            for i in 0..8u32 {
                let Ok(r) = b.eng.entity_in("notes") else { break };
                b.eng.tie_to(r, COL, 100 + i);
                b.eng.oplog_commit();
            }
        }
        let before = b.versions(world, base);
        let captured = Arc::new(std::sync::Mutex::new(false));
        {
            let (live, img2, c2) = (path.clone(), img.clone(), captured.clone());
            write_out_hook::set(Some(Arc::new(move |p: Phase| {
                let name = std::thread::current().name().map(str::to_string).unwrap_or_default();
                let mut c = c2.lock().unwrap();
                if name == "rv-sync" && p == phase && !*c {
                    crashsim::capture(std::path::Path::new(&live), std::path::Path::new(&img2), Mode::Lost).unwrap();
                    *c = true;
                }
            })));
            let e2 = b.eng.clone();
            std::thread::Builder::new().name("rv-sync".into()).spawn(move || e2.oplog_sync().unwrap()).unwrap().join().unwrap();
            write_out_hook::set(None);
        }
        let got_image = *captured.lock().unwrap();
        drop(hold);
        drop(b);
        crashsim::stop();
        if !got_image {
            eprintln!("像を撮れなかった: {what}");
            bad.push(format!("{what}: 像を撮れなかった"));
            continue;
        }
        let eng = Engine::open_concurrent_with_oplog(&img, CAP).unwrap();
        eng.set_peer_id(2);
        let b = wrap(eng);
        let after = b.versions(world, base);
        // 時刻の順に受けた peer
        let rpath = tmp_path("pl-ref");
        let r = make(&rpath, 9, 64);
        r.receive(&[tie(base, 1, world, hid, 1)]);
        r.receive(std::slice::from_ref(&mine));
        if !own_delete {
            r.receive(&[del(base + 20, 1, world)]);
        }
        let want = r.versions(world, base);
        let ok = after == want;
        eprintln!("{} {what}\n     落ちる前 {before:?}\n     像を開く {after:?}\n     基準     {want:?}", if ok { "ok  " } else { "割れ" });
        if !ok {
            bad.push(what);
        }
        drop(b);
        drop(r);
        for p in [&path, &img, &rpath] {
            let _ = std::fs::remove_dir_all(p);
        }
    }
    assert!(bad.is_empty(), "電源断の像を開いた後の履歴が、 時刻の順に受けた peer と違う: {bad:?}");
}

/// 鏡 (lock なしの読み) と場所の使い回しの並び。 書き手 1 の行 k (値 1000 + k、 行ごとに違う値) を受けては消し、 枠 2 の表で場所を
/// 使い回し続ける thread と、 `value_at` (生きていた時のこの DB の番号で) / `pull_at` を読み続ける thread。 読みが **別の行の値 / 別の行の
/// 番号** を返したら数える (「何も無い」 は数えない)。 `REVIEW_RACE_SECS` 秒 (既定 4)。
#[test]
fn reads_race_with_slot_reuse() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    // 既定は CI 向けに短く (レビューの時は 20 秒)
    let secs: u64 = std::env::var("REVIEW_RACE_SECS").ok().and_then(|x| x.parse().ok()).unwrap_or(4);
    let path = tmp_path("race");
    let base = now_ms() + 600_000;
    let b = make(&path, 2, 2);
    let hid = b.eng.himo_id(COL).unwrap() as u16;
    let stop = Arc::new(AtomicBool::new(false));
    // (k << 32 | この DB の番号の下 32 bit) を配る
    let cur = Arc::new(AtomicU64::new(u64::MAX));
    let t_of = move |k: u64| pack(Hlc { wall: base + 10 * k + 1, logical: 0, peer: 0 });
    let mut readers = Vec::new();
    for which in 0..3 {
        let (eng, stop, cur) = (b.eng.clone(), stop.clone(), cur.clone());
        readers.push(std::thread::spawn(move || {
            let (mut wrong_value, mut wrong_row, mut reads) = (Vec::new(), Vec::new(), 0u64);
            while !stop.load(Ordering::Relaxed) {
                let c = cur.load(Ordering::Acquire);
                if c == u64::MAX {
                    continue;
                }
                let (k, local) = (c >> 32, c & 0xffff_ffff);
                let id = make_eid(2, local as u32);
                reads += 1;
                if which < 2 {
                    if let Ok(at) = eng.value_at(id, COL, t_of(k)) {
                        if at.value.is_some_and(|v| v != 1000 + k) && wrong_value.len() < 5 {
                            wrong_value.push((k, at.value));
                        }
                    }
                } else {
                    // 返った番号は行 k の番号のどれか: 世界番号 (消えた後) か、 引く前後の `history_row_of` (生きていた間のこの DB の番号。
                    // 返した後に場所が使い回されると、 その番号の履歴は次の住人の物になる: 返した時に正しかった番号を別の行と数えない)
                    let w = make_eid(1, k as u32);
                    let before = eng.history_row_of(w);
                    if let Ok(rows) = eng.pull_at(COL, 1000 + k, t_of(k)) {
                        let after = eng.history_row_of(w);
                        for r in rows {
                            // 別の行の番号 = 前後の行 (k − 1 / k + 1: 同じ場所を使い回す行) の、 引いた後の `history_row_of` と同じ番号。 行 k の
                            // 古い番号 (消す途中・使い回す途中に返した、 生きていた間の番号) は別の行と数えない
                            let other = [k.wrapping_sub(1), k + 1]
                                .into_iter()
                                .filter(|&j| j != u64::MAX)
                                .any(|j| eng.history_row_of(make_eid(1, j as u32)) == Some(r));
                            let ok = !other;
                            if !ok && wrong_row.len() < 5 {
                                if wrong_row.is_empty() {
                                    eprintln!("別の行の番号: k {k} r {r:x} 世界 {w:x} 前 {before:x?} 後 {after:x?}");
                                }
                                wrong_row.push((k, r));
                            }
                        }
                    }
                }
            }
            (wrong_value, wrong_row, reads)
        }));
    }
    let end = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    let mut k = 0u64;
    while std::time::Instant::now() < end {
        let w = make_eid(1, k as u32);
        b.receive(&[tie(base + 10 * k, 1, w, hid, 1000 + k)]);
        // 生きている間のこの DB の番号 (`history_row_of`: 世代込み) を配る
        if let Some(l) = b.eng.history_row_of(w) {
            cur.store(k << 32 | (l & 0xffff_ffff), Ordering::Release);
        }
        b.receive(&[del(base + 10 * k + 5, 1, w)]);
        k += 1;
    }
    stop.store(true, Ordering::Relaxed);
    let mut bad = Vec::new();
    for r in readers {
        let (wv, wr, reads) = r.join().unwrap();
        eprintln!("読み {reads} 回 / 別の行の値 {wv:?} / 別の行の番号 {wr:x?}");
        if !wv.is_empty() || !wr.is_empty() {
            bad.push((wv, wr));
        }
    }
    eprintln!("行 {k} 本を受けて消した");
    drop(b);
    let _ = std::fs::remove_dir_all(&path);
    assert!(bad.is_empty(), "並んだ読みが別の行の答えを返した: {bad:x?}");
}

/// 棚を作る途中で電源が落ちた像の模擬: 棚の file の dir の項目と長さ (0 の page) は届き、 header は届いていない。 棚の file の
/// 頭 4096 byte を 0 にして開く (`REVIEW_TORN` = 0 にする file の名前の末尾。 既定は全部の棚の file)。 開けるか・他の行 (自分の行) の
/// 履歴が読めるか・その後の受信が履歴に入るかを見る。
#[test]
fn a_torn_shelf_file() {
    let path = tmp_path("torn");
    let base = now_ms() + 600_000;
    let (w1, w3) = (make_eid(1, 0), make_eid(3, 0));
    let own;
    {
        let b = make(&path, 2, 8);
        let hid = b.eng.himo_id(COL).unwrap() as u16;
        own = b.eng.entity_in("notes").unwrap();
        b.eng.tie_to(own, COL, 100u32);
        b.eng.oplog_commit();
        b.receive(&[tie(base, 1, w1, hid, 1)]);
        b.eng.oplog_sync().unwrap();
    }
    let suffix = std::env::var("REVIEW_TORN").unwrap_or_default();
    let mut torn = Vec::new();
    let mut all = Vec::new();
    let lane = format!("{path}/hist/lane-00000001");
    let mut stack = vec![std::path::PathBuf::from(&lane)];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap().filter_map(|e| e.ok()) {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            let name = p.strip_prefix(&lane).unwrap().to_string_lossy().to_string();
            all.push(format!("{name} ({} B)", e.metadata().unwrap().len()));
            if name.ends_with(&suffix) {
                let mut bytes = std::fs::read(&p).unwrap();
                let n = bytes.len().min(4096);
                bytes[..n].fill(0);
                std::fs::write(&p, bytes).unwrap();
                torn.push(name);
            }
        }
    }
    eprintln!("棚の file: {all:?}\n0 にした: {torn:?}");
    let opened = Engine::open_concurrent_with_oplog(&path, CAP);
    let msg = match &opened {
        Ok(_) => "開けた".to_string(),
        Err(e) => format!("開けない: {e}"),
    };
    eprintln!("開き直し: {msg}");
    let mut bad = Vec::new();
    if let Ok(eng) = opened {
        eng.set_peer_id(2);
        let b = wrap(eng);
        let hid = b.eng.himo_id(COL).unwrap() as u16;
        let mine = b.eng.history(own, COL).map(|h| h.len()).map_err(|e| format!("{e:?}"));
        b.receive(&[tie(base + 10, 3, w3, hid, 3), tie(base + 20, 1, w1, hid, 2)]);
        let h3 = b.eng.history_row_of(w3).map(|r| b.eng.history(r, COL).map(|h| h.len()).map_err(|e| format!("{e:?}")));
        let h1 = b.eng.history_row_of(w1).map(|r| b.eng.history(r, COL).map(|h| h.len()).map_err(|e| format!("{e:?}")));
        eprintln!("自分の行の履歴 {mine:?} / 開いた後に受けた書き手 3 の行 {h3:?} / 書き手 1 の行 {h1:?} / 宣言 {:?} / fault {}", b.eng.history_declarations(), b.eng.fault_total());
        if mine != Ok(1) {
            bad.push(format!("自分の行の履歴 {mine:?}"));
        }
        if h3 != Some(Ok(1)) {
            bad.push(format!("書き手 3 の行の履歴 {h3:?}"));
        }
    } else {
        bad.push(msg);
    }
    let _ = std::fs::remove_dir_all(&path);
    assert!(bad.is_empty(), "作りかけの棚の file で: {bad:?}");
}

/// 約束 6 の確かめ用: `REVIEW_KEEP_DIR=<path>` に宣言した sync の DB (他の peer の行 1 つ) を作って残す / `REVIEW_OPEN_DIR=<path>` を
/// 書き手で開いて結果を出す (別の版の binary で開く)。
#[test]
fn keep_or_open_a_db() {
    if let Ok(path) = std::env::var("REVIEW_KEEP_DIR") {
        let base = now_ms() + 600_000;
        let b = make(&path, 2, 8);
        let hid = b.eng.himo_id(COL).unwrap() as u16;
        b.receive(&[tie(base, 1, make_eid(1, 0), hid, 1)]);
        b.eng.oplog_sync().unwrap();
    }
    if let Ok(path) = std::env::var("REVIEW_OPEN_DIR") {
        match Engine::open_concurrent_with_oplog(&path, CAP) {
            Ok(eng) => {
                let w = make_eid(1, 0);
                let h = eng.history_row_of(w).map(|r| eng.history(r, COL).map(|h| h.len()).map_err(|e| format!("{e:?}")));
                eprintln!("OPEN: 開けた。 宣言 {:?}、 書き手 1 の行の履歴 {h:?}", eng.history_declarations());
            }
            Err(e) => eprintln!("OPEN: 開けない: {e}"),
        }
    }
}
