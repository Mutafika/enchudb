//! 列の履歴をホストの形の sync で (system-versioned の列、 sync の版)。
//!
//! ホスト 1 + client 2 が同じ行の列に、 sync の間を空けて交ざった時刻で書く。 受け手は書き込みを違う順で受ける (ホストは client の
//! 受けた順、 client は自分の書き込みの後にホストから) が、 全員の履歴 (版の並び・時点 t の値・値の行集合) が同じになる。 ホストの
//! 忘れてよい線は全員の確定の線になり、 ホストで呼んだ古い履歴を捨てる求めは client にも届いて min(求め, 線) まで捨てる。

use std::sync::Arc;

use enchudb::ValueType;
use enchudb::engine::Engine;
use enchudb::sync::Syncer;
use enchudb::history::pack;
use enchudb_oplog::{EntityId, Hlc, PeerId};
use enchudb_transport::host::{HttpHost, HttpHostTransport};

const HOST: PeerId = 100;
const V: &str = "notes.v";

fn tmp(tag: &str) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("/tmp/enchudb-colhist-host-{tag}-{}-{nanos}", std::process::id())
}

/// 名前 `k` (主キー) と `v` (履歴を宣言) の表 `notes` の sync の DB。 区間は 16 件 (古い履歴を捨てる試験のため小さく)。
fn db(path: &str, peer: PeerId) -> Arc<Engine> {
    {
        let mut e = Engine::create_with_cell_version(path, 65_536).unwrap();
        e.define_table("notes", 4096).unwrap();
        e.define_himo_in("notes", "k", ValueType::Number, 0).unwrap();
        e.define_himo_in("notes", "v", ValueType::Number, 0).unwrap();
        let k = e.himo_id("notes.k").unwrap() as u16;
        e.set_table_pk("notes", k).unwrap();
        e.enable_sync_tables().unwrap();
        e.flush().unwrap();
    }
    let e = Engine::open_concurrent_with_oplog(path, 16 << 20).unwrap();
    e.set_peer_id(peer);
    assert_eq!(e.declare_history_with_sections(V, 4), Ok(true));
    // 値の行集合の控えを小さい間隔で (差分を外す / 足す時に控えを捨てる道を通す)
    e.history_set_kmin(V, 2).unwrap();
    e
}

struct Client {
    eng: Arc<Engine>,
    t: Arc<HttpHostTransport>,
    s: Syncer,
}

fn client(eng: Arc<Engine>, url: &str) -> Client {
    let t = Arc::new(HttpHostTransport::connect(url.to_string(), eng.peer_id()).unwrap());
    let s = Syncer::new(eng.clone(), t.clone());
    s.serve_state();
    Client { eng, t, s }
}

impl Client {
    fn create(&self, k: u32, v: u32) {
        let e = self.eng.entity_in("notes").unwrap();
        self.eng.tie_to(e, "notes.k", k);
        self.eng.tie_to(e, V, v);
        self.eng.oplog_commit();
    }

    fn set(&self, k: u32, v: u32) {
        let e = row(&self.eng, k);
        self.eng.tie_to(e, V, v);
        self.eng.oplog_commit();
    }

    fn sync(&self) {
        self.eng.oplog_sync().unwrap();
        self.s.publish_since(Hlc::ZERO);
        let out = self.s.pull_once(self.t.host_id());
        assert!(!out.history_truncated, "peer {}: {out:?}", self.eng.peer_id());
    }
}

fn row(e: &Engine, k: u32) -> EntityId {
    let l = e.pull_raw("notes.k", k);
    assert_eq!(l.len(), 1, "行 {k} が 1 つでない");
    l[0]
}

/// 行 `k` の版の並び (時刻, 値, 消えた)。
fn versions(e: &Engine, k: u32) -> Vec<(u64, Option<u64>, bool)> {
    e.history(row(e, k), V).unwrap().into_iter().map(|c| (c.time, c.value, c.deleted)).collect()
}

fn cleanup(paths: &[&String]) {
    for p in paths {
        let _ = std::fs::remove_dir_all(p);
        let _ = std::fs::remove_file(format!("{p}.cursors"));
        let _ = std::fs::remove_file(format!("{p}.cursors.clients"));
    }
}

/// 小さな擬似乱数 (試験の再現のため決まった種)。
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// 2 人が同じ行に交ざった時刻で書き、 sync の順を乱数で変える。 全員の版の並び・時点 t の値・値の行集合が同じ。
#[test]
fn host_and_clients_keep_the_same_history_of_concurrent_writes() {
    let (hp, p1, p2) = (tmp("host"), tmp("c1"), tmp("c2"));
    let host_eng = db(&hp, HOST);
    let host = HttpHost::start("127.0.0.1:0", host_eng.clone(), Some(format!("{hp}.cursors").into())).unwrap();
    let url = format!("http://{}", host.addr());
    let (c1, c2) = (client(db(&p1, 1), &url), client(db(&p2, 2), &url));
    const ROWS: u32 = 4;
    for k in 0..ROWS {
        c1.create(k, 1000 + k);
    }
    c1.sync();
    c2.sync();
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for round in 0..40u32 {
        // 書き込みは sync を挟まずに何回か: 2 人の時刻が交ざる (値は少ない種類で、 同じ値の書き直しも起きる)
        for _ in 0..(rng.next() % 4) {
            let k = (rng.next() % u64::from(ROWS)) as u32;
            let v = (rng.next() % 5) as u32;
            if rng.next().is_multiple_of(2) { c1.set(k, v) } else { c2.set(k, v) }
        }
        // 時点 t の値の行集合を途中で見る (並びを作ってから、 時刻の戻る entry を差分で直す道を通す)
        if round % 7 == 3 {
            for e in [&host_eng, &c1.eng, &c2.eng] {
                let _ = e.pull_at(V, rng.next() % 5, pack(Hlc { wall: u64::MAX >> 21, logical: 0, peer: 0 }));
            }
        }
        match rng.next() % 3 {
            0 => {
                c1.sync();
                c2.sync();
            }
            1 => {
                c2.sync();
                c1.sync();
            }
            _ => c1.sync(),
        }
    }
    for _ in 0..3 {
        c1.sync();
        c2.sync();
    }
    let engines = [&host_eng, &c1.eng, &c2.eng];
    for k in 0..ROWS {
        let vs = versions(&host_eng, k);
        assert!(vs.len() > 1, "前提: 行 {k} に書き込みがある");
        for e in engines {
            assert_eq!(versions(e, k), vs, "peer {} の行 {k} の版の並びがホストと違う", e.peer_id());
            assert_eq!(e.get(row(e, k), V), vs.last().unwrap().1, "peer {} の行 {k} の cell が履歴の最新と違う", e.peer_id());
        }
        // 時点 t の値 (版の時刻の前後) と値の行集合 (値 0..5)
        let mut ts: Vec<u64> = vs.iter().flat_map(|v| [v.0 - 1, v.0, v.0 + 1]).collect();
        ts.sort_unstable();
        ts.dedup();
        for &t in &ts {
            let want = host_eng.value_at(row(&host_eng, k), V, t).unwrap();
            for e in engines {
                let got = e.value_at(row(e, k), V, t).unwrap();
                assert_eq!((got.value, got.seq), (want.value, want.seq), "peer {} の行 {k} の時点 {t} の値が違う", e.peer_id());
            }
        }
    }
    let mut ts: Vec<u64> = (0..ROWS).flat_map(|k| versions(&host_eng, k)).map(|v| v.0).collect();
    ts.sort_unstable();
    for &t in ts.iter().step_by(3) {
        for v in 0..5u64 {
            let names = |e: &Engine| -> Vec<u64> {
                let mut n: Vec<u64> = e.pull_at(V, v, t).unwrap().into_iter().map(|r| e.get(r, "notes.k").unwrap()).collect();
                n.sort_unstable();
                n
            };
            let want = names(&host_eng);
            for e in engines {
                assert_eq!(names(e), want, "peer {} の時点 {t} の値 {v} の行が違う", e.peer_id());
            }
        }
    }
    drop((c1, c2, host));
    cleanup(&[&hp, &p1, &p2]);
}

/// ホストの忘れてよい線が全員の確定の線になる。 ホストで呼んだ古い履歴を捨てる求めは client にも届き、 全員 min(求め, 線) まで捨てる。
#[test]
fn the_forget_line_settles_history_and_trims_reach_the_clients() {
    let (hp, p1, p2) = (tmp("line-host"), tmp("line-c1"), tmp("line-c2"));
    let host_eng = db(&hp, HOST);
    let host = HttpHost::start("127.0.0.1:0", host_eng.clone(), Some(format!("{hp}.cursors").into())).unwrap();
    let url = format!("http://{}", host.addr());
    let (c1, c2) = (client(db(&p1, 1), &url), client(db(&p2, 2), &url));
    let engines = [&host_eng, &c1.eng, &c2.eng];
    let starts: Vec<u64> = engines.iter().map(|e| e.history_starts_at(V).unwrap()).collect();
    for e in engines {
        assert_eq!(e.history_clock(V).unwrap(), e.history_starts_at(V).unwrap(), "線を受けるまで確定の線は始まり");
    }
    c1.create(1, 0);
    c1.sync();
    c2.sync();
    // 区間 (16 件) を何本か埋める
    for i in 0..80u32 {
        if i % 2 == 0 { c1.set(1, i) } else { c2.set(1, i) }
        if i % 8 == 7 {
            c1.sync();
            c2.sync();
            host_eng.reclaim_sync_ops();
        }
    }
    for _ in 0..4 {
        c1.sync();
        c2.sync();
        host_eng.reclaim_sync_ops();
    }
    let f = host.forget_line();
    assert!(f > Hlc::ZERO, "前提: 忘れてよい線が進む");
    for e in engines {
        let line = e.history_received_line(V).unwrap();
        assert!(line > 0 && line < pack(f), "peer {}: 受け取り済みの線が置かれていない ({line})", e.peer_id());
        assert_eq!(e.history_clock(V).unwrap(), line.max(e.history_starts_at(V).unwrap()));
    }
    // ホストで捨てる (今の時刻まで = 線で止まる)
    let now = pack(Hlc { wall: u64::MAX >> 21, logical: 0, peer: 0 });
    let r = host_eng.delete_history_before(V, now).unwrap();
    assert!(r.is_some(), "前提: ホストで捨てる区間がある");
    assert!(host_eng.history_starts_at(V).unwrap() <= host_eng.history_clock(V).unwrap(), "線より先まで捨てた");
    c1.sync();
    c2.sync();
    for (e, s0) in engines.iter().zip(&starts) {
        let s = e.history_starts_at(V).unwrap();
        assert!(s > *s0, "peer {}: 求めが届いて捨てていない", e.peer_id());
        assert!(s <= e.history_clock(V).unwrap(), "peer {}: 線より先まで捨てた", e.peer_id());
    }
    // 残した区間の答えは全員同じ
    let vs = versions(&host_eng, 1);
    for e in engines {
        let w = versions(e, 1);
        let from = w.len().saturating_sub(vs.len().min(w.len()));
        let common = vs.len().min(w.len());
        assert_eq!(&w[from..], &vs[vs.len() - common..], "peer {} の残した版が違う", e.peer_id());
    }
    drop((c1, c2, host));
    cleanup(&[&hp, &p1, &p2]);
}

/// 行 `world` (書き手の世界番号) のこの peer での番号の版の並び (消えた行も)。
fn versions_of(e: &Engine, world: EntityId) -> Vec<(u64, Option<u64>, bool)> {
    let r = e.history_row_of(world).unwrap_or_else(|| panic!("peer {}: 行 {world:#x} を引けない", e.peer_id()));
    e.history(r, V).unwrap().into_iter().map(|c| (c.time, c.value, c.deleted)).collect()
}

/// 全員の、 行 `world` の版の並びと、 版の時刻の前後の時点の値が同じ。
fn assert_one_history(engines: &[&Arc<Engine>], world: EntityId) -> Vec<(u64, Option<u64>, bool)> {
    let vs = versions_of(engines[0], world);
    for e in engines {
        assert_eq!(versions_of(e, world), vs, "peer {} の版の並びが peer {} と違う", e.peer_id(), engines[0].peer_id());
    }
    let mut ts: Vec<u64> = vs.iter().flat_map(|v| [v.0 - 1, v.0, v.0 + 1]).collect();
    ts.sort_unstable();
    ts.dedup();
    for &t in &ts {
        let want = engines[0].value_at(engines[0].history_row_of(world).unwrap(), V, t).unwrap();
        for e in engines {
            let got = e.value_at(e.history_row_of(world).unwrap(), V, t).unwrap();
            assert_eq!((got.value, got.seq), (want.value, want.seq), "peer {} の時点 {t} の値が違う", e.peer_id());
        }
    }
    vs
}

/// c2 が c1 の行に書き (sync しない)、 c1 がその行を消して sync する。 ホストと c1 は c2 の書き込み (削除より前の時刻) を削除の後に
/// 受ける (ホストは client から、 c1 はホストの中継で)。 全員の履歴が 「作る・c2 の書き込み・削除」 で同じ (消える直前の値を聞ける)。
#[test]
fn a_write_before_a_delete_reaches_every_peer_after_the_delete() {
    let (hp, p1, p2) = (tmp("bd-host"), tmp("bd-c1"), tmp("bd-c2"));
    let host_eng = db(&hp, HOST);
    let host = HttpHost::start("127.0.0.1:0", host_eng.clone(), Some(format!("{hp}.cursors").into())).unwrap();
    let url = format!("http://{}", host.addr());
    let (c1, c2) = (client(db(&p1, 1), &url), client(db(&p2, 2), &url));
    c1.create(1, 10);
    let world = row(&c1.eng, 1);
    c1.sync();
    c2.sync();
    c2.set(1, 20);
    std::thread::sleep(std::time::Duration::from_millis(5));
    c1.eng.delete(world);
    c1.eng.oplog_commit();
    c1.sync();
    c2.sync();
    c1.sync();
    c2.sync();
    let engines = [&host_eng, &c1.eng, &c2.eng];
    for e in engines {
        assert!(e.pull_raw("notes.k", 1).is_empty(), "peer {}: 消えた行が生き返った", e.peer_id());
    }
    let vs = assert_one_history(&engines, world);
    let vals: Vec<(Option<u64>, bool)> = vs.iter().map(|v| (v.1, v.2)).collect();
    assert_eq!(vals, vec![(Some(10), false), (Some(20), false), (None, true)], "削除より前の書き込みが履歴に無い");
    drop((c1, c2, host));
    cleanup(&[&hp, &p1, &p2]);
}

/// 2 人がオフラインで同じ名前 (k = 7) の行を作り、 書く。 c2 は名前より先に値を書く (ホストと c1 は c2 の行を別の行として払い出して
/// から、 名前が届いた時に畳む。 c2 は c1 の行を名前で最初から束ねる)。 束ねた行の履歴は 2 人の書き込みを HLC の順に合わせた物で、
/// 全員同じ。
#[test]
fn rows_bound_by_name_have_one_history_on_every_peer() {
    let (hp, p1, p2) = (tmp("bind-host"), tmp("bind-c1"), tmp("bind-c2"));
    let host_eng = db(&hp, HOST);
    let host = HttpHost::start("127.0.0.1:0", host_eng.clone(), Some(format!("{hp}.cursors").into())).unwrap();
    let url = format!("http://{}", host.addr());
    let (c1, c2) = (client(db(&p1, 1), &url), client(db(&p2, 2), &url));
    let gap = || std::thread::sleep(std::time::Duration::from_millis(3));
    c1.create(7, 10);
    let world = row(&c1.eng, 7);
    gap();
    let e2 = c2.eng.entity_in("notes").unwrap();
    c2.eng.tie_to(e2, V, 20u32);
    c2.eng.oplog_commit();
    gap();
    c2.eng.tie_to(e2, "notes.k", 7u32);
    c2.eng.oplog_commit();
    gap();
    c1.set(7, 11);
    gap();
    c2.set(7, 21);
    for _ in 0..3 {
        c1.sync();
        c2.sync();
    }
    let engines = [&host_eng, &c1.eng, &c2.eng];
    for e in engines {
        assert_eq!(e.pull_raw("notes.k", 7).len(), 1, "peer {}: 名前 7 の行が 1 つでない", e.peer_id());
    }
    let vs = assert_one_history(&engines, world);
    let vals: Vec<Option<u64>> = vs.iter().map(|v| v.1).collect();
    assert_eq!(vals, vec![Some(10), Some(20), Some(11), Some(21)], "2 人の書き込みを HLC の順に合わせた履歴でない");
    // 値の行集合も 1 行
    for &(t, v, _) in &vs {
        for e in engines {
            let got = e.pull_at(V, v.unwrap(), t).unwrap();
            assert_eq!(got, vec![e.history_row_of(world).unwrap()], "peer {} の時点 {t} の値 {v:?} の行集合", e.peer_id());
        }
    }
    drop((c1, c2, host));
    cleanup(&[&hp, &p1, &p2]);
}

/// 2 人が別々に消した行で、 削除が届いた時に宣言した列 (`v`) に値が無い (行は名前の列 `k` だけ)。 c3 はオフラインで、 一番古い削除
/// (c2) より前と、 2 つの削除の間 (c1 の削除より前) に `v` を書く。 c3 の書き込みは全員に削除の後で届く: 全員の履歴が 「c3 の 1 つ目の
/// 書き込み + 2 つの削除」 で同じ (前は、 一番古い削除の時刻が削除の版数に残らず、 ホストと c1 / c2 が 2 つ目の書き込みも入れた)。
#[test]
fn a_write_between_two_deletes_of_a_row_without_values_stays_out_everywhere() {
    let (hp, p1, p2, p3) = (tmp("dd-host"), tmp("dd-c1"), tmp("dd-c2"), tmp("dd-c3"));
    let host_eng = db(&hp, HOST);
    let host = HttpHost::start("127.0.0.1:0", host_eng.clone(), Some(format!("{hp}.cursors").into())).unwrap();
    let url = format!("http://{}", host.addr());
    let (c1, c2, c3) = (client(db(&p1, 1), &url), client(db(&p2, 2), &url), client(db(&p3, 3), &url));
    let gap = || std::thread::sleep(std::time::Duration::from_millis(3));
    let e = c1.eng.entity_in("notes").unwrap();
    c1.eng.tie_to(e, "notes.k", 1u32);
    c1.eng.oplog_commit();
    let world = row(&c1.eng, 1);
    for c in [&c1, &c2, &c3] {
        c.sync();
    }
    gap();
    c3.set(1, 5);
    gap();
    let r2 = row(&c2.eng, 1);
    c2.eng.delete(r2);
    c2.eng.oplog_commit();
    gap();
    c3.set(1, 6);
    gap();
    c1.eng.delete(world);
    c1.eng.oplog_commit();
    // 削除が先に全員へ (c3 を除く)、 その後に c3
    c2.sync();
    c1.sync();
    c2.sync();
    for _ in 0..2 {
        c3.sync();
        c1.sync();
        c2.sync();
    }
    let engines = [&host_eng, &c1.eng, &c2.eng, &c3.eng];
    for e in engines {
        assert!(e.pull_raw("notes.k", 1).is_empty(), "peer {}: 消えた行が生き返った", e.peer_id());
    }
    let vs = assert_one_history(&engines, world);
    let vals: Vec<(Option<u64>, bool)> = vs.iter().map(|v| (v.1, v.2)).collect();
    assert_eq!(vals, vec![(Some(5), false), (None, true), (None, true)], "2 つの削除の間の書き込みが入った / 削除が足りない");
    drop((c1, c2, c3, host));
    cleanup(&[&hp, &p1, &p2, &p3]);
}

/// #1139: ホストの履歴が一杯の間に、 今の値より前の書き込みが届く。 ホストは受けたことにせず、 空きが戻れば client が送り直して、 3 台とも同じ
/// 履歴になる (前はホストが受けたことにして、 ホストの履歴だけから恒久に抜けた)。 断られた client のその後の書き込みは、 空きが戻るまで待つ。
#[test]
fn a_past_write_the_host_could_not_record_arrives_later() {
    let (hp, p1, p2) = (tmp("full-host"), tmp("full-c1"), tmp("full-c2"));
    let host_eng = db(&hp, HOST);
    let host = HttpHost::start("127.0.0.1:0", host_eng.clone(), Some(format!("{hp}.cursors").into())).unwrap();
    let url = format!("http://{}", host.addr());
    let (a, b) = (client(db(&p1, 1), &url), client(db(&p2, 2), &url));
    a.create(7, 1);
    b.create(8, 1);
    a.sync();
    b.sync();
    a.sync();
    a.set(7, 2); // ホストへは後で届く
    std::thread::sleep(std::time::Duration::from_millis(5));
    b.set(7, 3);
    b.sync();
    // ホストの今の区間を自分の行の書き込みで埋め、 次の区間の file を作れなくする
    let len = || host_eng.history_stats(V).unwrap().0;
    let own = host_eng.entity_in("notes").unwrap();
    host_eng.tie_to(own, "notes.k", 9u32);
    for v in 0..16u32 {
        if len() % 16 != 0 {
            host_eng.tie_to(own, V, v);
        }
    }
    host_eng.oplog_commit();
    let next = std::path::Path::new(&hp).join(format!("hist/{:04}.{:06}.sec", host_eng.himo_id(V).unwrap(), len() / 16));
    std::fs::create_dir(&next).unwrap();
    for _ in 0..3 {
        a.sync();
        b.sync();
    }
    assert_eq!(versions(&host_eng, 7).len(), 2, "前提: ホストは足せない");
    a.create(10, 5);
    a.sync();
    assert!(host_eng.pull_raw("notes.k", 10).is_empty(), "断った書き込みより後の物を先に当てた");
    std::fs::remove_dir(&next).unwrap();
    for _ in 0..3 {
        a.sync();
        b.sync();
    }
    let all = versions(&host_eng, 7);
    assert_eq!(all.iter().map(|v| v.1).collect::<Vec<_>>(), [Some(1), Some(2), Some(3)]);
    for e in [&host_eng, &a.eng, &b.eng] {
        assert_eq!(versions(e, 7), all, "peer {}", e.peer_id());
        assert_eq!(e.get(row(e, 7), V), Some(3), "peer {}", e.peer_id());
        assert_eq!(e.get(row(e, 10), V), Some(5), "peer {}", e.peer_id());
    }
    drop((a, b, host));
    cleanup(&[&hp, &p1, &p2]);
}

// ─── Leaf の列 ───

const BODY: &str = "notes.body";

/// 名前 `k` と本文 `body` (Leaf、 履歴を宣言) の表 `notes` の sync の DB。
fn leaf_db(path: &str, peer: PeerId) -> Arc<Engine> {
    {
        let mut e = Engine::create_with_cell_version(path, 65_536).unwrap();
        e.define_table("notes", 64).unwrap();
        e.define_himo_in("notes", "k", ValueType::Number, 0).unwrap();
        e.define_himo_in("notes", "body", ValueType::Leaf, 0).unwrap();
        let k = e.himo_id("notes.k").unwrap() as u16;
        e.set_table_pk("notes", k).unwrap();
        e.enable_sync_tables().unwrap();
        e.flush().unwrap();
    }
    let e = Engine::open_concurrent_with_oplog(path, 16 << 20).unwrap();
    e.set_peer_id(peer);
    assert_eq!(e.declare_history(BODY), Ok(true));
    e
}

/// 行 `k` の本文の版 (古い順)。
fn bodies(e: &Engine, k: u32) -> Vec<String> {
    let hid = e.himo_id(BODY).unwrap() as u16;
    let versions = e.history(row(e, k), BODY).unwrap();
    versions.into_iter().map(|c| String::from_utf8(e.history_leaf_bytes(hid, c.value.unwrap()).unwrap()).unwrap()).collect()
}

/// #1121: 今の値より前の本文を、 ホストが一度だけ置けなかった。 ホストは受けたことにせず、 client が送り直して、 3 台とも同じ履歴になる
/// (前はホストの履歴だけから恒久に抜けた)。
#[test]
fn a_past_text_the_host_could_not_save_arrives_later() {
    const ROW: u32 = 7;
    let (hp, p1, p2) = (tmp("leaf-host"), tmp("leaf-c1"), tmp("leaf-c2"));
    let host_eng = leaf_db(&hp, HOST);
    let host = HttpHost::start("127.0.0.1:0", host_eng.clone(), Some(format!("{hp}.cursors").into())).unwrap();
    let url = format!("http://{}", host.addr());
    let (a, b) = (client(leaf_db(&p1, 1), &url), client(leaf_db(&p2, 2), &url));
    let write = |c: &Client, body: &str| {
        c.eng.tie_text_to(row(&c.eng, ROW), BODY, body);
        c.eng.oplog_commit();
    };
    let e = a.eng.entity_in("notes").unwrap();
    a.eng.tie_to(e, "notes.k", ROW);
    write(&a, "tokyo");
    a.sync();
    b.sync();
    write(&a, "osaka");
    std::thread::sleep(std::time::Duration::from_millis(5));
    write(&b, "kyoto");
    b.sync();
    // ホストの本文の置き場を file に差し替える間だけ、 置けない
    let hid = host_eng.himo_id(BODY).unwrap();
    let dir = std::path::Path::new(&hp).join("hist").join(format!("{hid:04}.leaf"));
    let saved = dir.with_extension("saved");
    std::fs::rename(&dir, &saved).unwrap();
    std::fs::write(&dir, b"temporarily unavailable").unwrap();
    a.eng.oplog_sync().unwrap();
    a.s.publish_since(Hlc::ZERO);
    std::fs::remove_file(&dir).unwrap();
    std::fs::rename(&saved, &dir).unwrap();
    assert_eq!(bodies(&host_eng, ROW), ["tokyo", "kyoto"], "前提: ホストは一度置けなかった");
    for _ in 0..3 {
        a.sync();
        b.sync();
    }
    for e in [&host_eng, &a.eng, &b.eng] {
        assert_eq!(bodies(e, ROW), ["tokyo", "osaka", "kyoto"], "peer {}", e.peer_id());
        assert_eq!(e.get_text_owned(row(e, ROW), BODY).as_deref(), Some(&b"kyoto"[..]), "peer {}", e.peer_id());
    }
    drop((a, b, host));
    cleanup(&[&hp, &p1, &p2]);
}
