//! 列の履歴を sync する DB で (system-versioned の列、 sync の版)。
//!
//! 履歴は 「書き手の HLC の順の書き込みの集まり」: 時点 t の値は t 以前で一番新しい書き込み。 同じ書き込みの集まりを違う順で
//! 受けた peer が、 どの時点を聞いても同じ答え (`value_at` / 版の並び / `pull_at`) を返すこと。 LWW で負けた書き込みも履歴に
//! 入り、 削除優先で捨てた書き込みは入らない。 全 peer が受け取り済みの線 (確定の線) と、 古い履歴を捨てる求めの当て方も。
//!
//! 書き手は作った record (`WireRecord::unsigned`) で表す (書き手の HLC と peer を自由に決める)。 受け手は本物の engine + `Syncer`
//! で、 `InMemoryTransport` から書き手ごとに pull する順を変える。

use enchudb_engine::engine::Engine;
use enchudb_engine::history::{pack, At};
use enchudb_engine::transport::{InMemoryTransport, Transport, WireRecord};
use enchudb_engine::ValueType;
use enchudb_oplog::oplog::DecodedOp;
use enchudb_oplog::{EntityId, Hlc, PeerId};
use enchudb_sync::Syncer;
use std::sync::Arc;

const CAP: usize = 16 * 1024 * 1024;
const COL: &str = "notes.note";

fn tmp_path(tag: &str) -> String {
    format!(
        "/tmp/enchudb-colhist-sync-{}-{}-{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
    )
}

fn cleanup(path: &str) {
    let _ = std::fs::remove_dir_all(path);
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64
}

/// 受け手の peer: sync の表 → WAL 付き → 履歴の宣言。
struct Peer {
    eng: Arc<Engine>,
    transport: Arc<dyn Transport>,
    syncer: Syncer,
    /// 最後に落とす (engine を閉じてから directory を消す)
    _dir: Dir,
}

struct Dir(String);

impl Drop for Dir {
    fn drop(&mut self) {
        cleanup(&self.0);
    }
}

impl Peer {
    fn new(tag: &str, id: PeerId) -> Peer {
        let path = tmp_path(tag);
        Peer::create(path, id)
    }

    fn create(path: String, id: PeerId) -> Peer {
        cleanup(&path);
        let mut e = Engine::create_with_cell_version(&path, 65_536).unwrap();
        e.define_table("notes", 1000).unwrap();
        e.define_himo_in("notes", "note", ValueType::Number, 0).unwrap();
        e.enable_sync_tables().unwrap();
        let eng = Engine::concurrentize_with_oplog(e, CAP).unwrap();
        eng.set_peer_id(id);
        assert_eq!(eng.declare_history(COL), Ok(true), "sync する DB で履歴を宣言できない");
        // 値の行集合の控えを小さい間隔で (差分を外す / 足す時に控えを捨てる道を通す)
        eng.history_set_kmin(COL, 2).unwrap();
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng.clone(), transport.clone());
        Peer { eng, transport, syncer, _dir: Dir(path) }
    }

    /// 開き直す (宣言は `tables` から戻る)。
    fn open(path: String, id: PeerId) -> Peer {
        let eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
        eng.set_peer_id(id);
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng.clone(), transport.clone());
        Peer { eng, transport, syncer, _dir: Dir(path) }
    }

    fn hid(&self) -> u16 {
        self.eng.himo_id(COL).unwrap() as u16
    }

    /// 書き手 `author` の record を受ける (書き手ごとに HLC の順)。
    fn receive(&self, author: PeerId, recs: &[WireRecord]) {
        self.transport.publish(author, recs.to_vec());
        let out = self.syncer.pull_once(author);
        assert!(!out.history_truncated, "前提: 取り直しにならない");
    }

    /// 書き手の行 `world` のこの peer での eid。
    fn row(&self, world: EntityId) -> EntityId {
        self.eng.resolve_remote_eid_existing(world).expect("行が届いていない")
    }

    fn at(&self, world: EntityId, t: u64) -> At {
        self.eng.value_at(self.row(world), COL, t).unwrap()
    }

    fn versions(&self, world: EntityId) -> Vec<(u64, Option<u64>, bool)> {
        self.eng.history(self.row(world), COL).unwrap().into_iter().map(|c| (c.time, c.value, c.deleted)).collect()
    }
}


fn h(wall: u64, logical: u32, peer: PeerId) -> Hlc {
    Hlc { wall, logical, peer }
}

fn tie(at: Hlc, author: PeerId, world: EntityId, hid: u16, value: u64) -> WireRecord {
    WireRecord::unsigned(at, author, DecodedOp::Tie { eid: world, himo_id: hid, value })
}

fn untie(at: Hlc, author: PeerId, world: EntityId, hid: u16) -> WireRecord {
    WireRecord::unsigned(at, author, DecodedOp::Untie { eid: world, himo_id: hid })
}

fn delete(at: Hlc, author: PeerId, world: EntityId) -> WireRecord {
    WireRecord::unsigned(at, author, DecodedOp::Delete { eid: world })
}

/// 時点の全部 (書き込みの時刻の前後と間) で 2 つの peer の答えが同じ。 版の並びも同じ。
fn assert_same_answers(a: &Peer, b: &Peer, world: EntityId, times: &[u64]) {
    let mut ts: Vec<u64> = times.iter().flat_map(|&t| [t - 1, t, t + 1]).collect();
    ts.sort_unstable();
    ts.dedup();
    for &t in &ts {
        let (x, y) = (a.at(world, t), b.at(world, t));
        assert_eq!(x.value, y.value, "時点 {t} の値が peer で割れた ({x:?} vs {y:?})");
        assert_eq!(x.seq, y.seq, "時点 {t} の回の数が peer で割れた");
    }
    assert_eq!(a.versions(world), b.versions(world), "版の並びが peer で割れた");
}

/// 2 人の書き手 (1 と 3) が同じ行に、 時刻の交ざった書き込みをする。 受け手 B は 1 → 3、 C は 3 → 1 の順に受ける (C では 1 の
/// 書き込みの多くが LWW で負けて、 時刻の戻る entry として届く)。 同じ (wall, logical) の別の peer の書き込みは peer の順。
#[test]
fn peers_that_receive_the_writes_in_a_different_order_answer_the_same() {
    let b = Peer::new("order-b", 2);
    let c = Peer::new("order-c", 4);
    let hid = b.hid();
    assert_eq!(hid, c.hid());
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 5_000;
    let a_recs = vec![
        tie(h(base, 0, 1), 1, world, hid, 10),
        tie(h(base + 20, 0, 1), 1, world, hid, 20),
        tie(h(base + 30, 0, 1), 1, world, hid, 20), // 値の変わらない書き込み: 間に届く書き込みで変更になる
    ];
    let c_recs = vec![
        tie(h(base + 10, 0, 3), 3, world, hid, 30),
        tie(h(base + 20, 0, 3), 3, world, hid, 40), // 書き手 1 と同じ (wall, logical): 順は peer
        tie(h(base + 25, 0, 3), 3, world, hid, 50),
    ];
    b.receive(1, &a_recs);
    // 値の行集合を見てから残りを受ける (時刻の戻る entry の差分の直しを通す)
    let p = |t: u64| pack(h(t, 0, 0));
    assert_eq!(b.eng.pull_at(COL, 20, p(base + 25)).unwrap().len(), 1);
    b.receive(3, &c_recs);
    c.receive(3, &c_recs);
    assert_eq!(c.eng.pull_at(COL, 50, p(base + 26)).unwrap().len(), 1);
    c.receive(1, &a_recs);

    let times: Vec<u64> = (0..=30).step_by(5).map(|d| p(base + d)).collect();
    assert_same_answers(&b, &c, world, &times);
    // 書き込みの集まり (時刻の順): 10, 30, 20 (peer 1), 40 (peer 3), 50, 20
    let want = [10, 30, 40, 50, 20];
    let at = |d: u64| b.at(world, p(base + d)).value;
    assert_eq!([at(0), at(10), at(20), at(25), at(30)], want.map(Some), "書き込みの集まりの順の答えでない");
    assert_eq!(b.versions(world).len(), 6, "値の変わらない書き込みも版に入る: {:?}", b.versions(world));
    // 今の値 (cell) = 履歴の最新
    for peer in [&b, &c] {
        assert_eq!(peer.eng.get(peer.row(world), COL), Some(20));
    }
    // 時点 t の値の行集合: 先に作った並びを差分で直した答え = 作り直した答え
    for peer in [&b, &c] {
        for d in [0, 10, 15, 20, 22, 25, 30] {
            for v in [10, 20, 30, 40, 50] {
                let got = peer.eng.pull_at(COL, v, p(base + d)).unwrap().len();
                let want = usize::from(peer.at(world, p(base + d)).value == Some(v));
                assert_eq!(got, want, "pull_at({v}, +{d}) が値の答えと合わない");
            }
        }
        let before: Vec<Vec<usize>> = [10u64, 20, 30, 40, 50]
            .iter()
            .map(|&v| (0..=30).map(|d| peer.eng.pull_at(COL, v, p(base + d)).unwrap().len()).collect())
            .collect();
        peer.eng.history_forget_value_index(COL).unwrap();
        let after: Vec<Vec<usize>> = [10u64, 20, 30, 40, 50]
            .iter()
            .map(|&v| (0..=30).map(|d| peer.eng.pull_at(COL, v, p(base + d)).unwrap().len()).collect())
            .collect();
        assert_eq!(before, after, "差分で直した値の行集合が作り直した物と違う");
    }
}

/// LWW で負けた書き込みは cell を変えずに履歴に入る。 同じ record の再配送は重複で落ちる。
#[test]
fn a_write_that_loses_lww_enters_the_history_without_changing_the_cell() {
    let b = Peer::new("lose", 2);
    let hid = b.hid();
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 5_000;
    let p = |t: u64| pack(h(t, 0, 0));
    b.receive(1, &[tie(h(base, 0, 1), 1, world, hid, 1), tie(h(base + 30, 0, 1), 1, world, hid, 3)]);
    // 書き手 3 の、 1 の最新より古い書き込み
    b.receive(3, &[tie(h(base + 10, 0, 3), 3, world, hid, 2)]);
    assert_eq!(b.eng.get(b.row(world), COL), Some(3), "負けた書き込みが cell を変えた");
    assert_eq!(b.at(world, p(base + 15)).value, Some(2), "負けた書き込みが履歴に無い");
    assert_eq!(b.at(world, p(base + 30)).value, Some(3));
    let n = b.versions(world).len();
    // 同じ record をもう一度 (別の transport から: cursor を通らない再配送)
    let t2: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let s2 = Syncer::new(b.eng.clone(), t2.clone());
    t2.publish(3, vec![tie(h(base + 10, 0, 3), 3, world, hid, 2)]);
    s2.pull_once(3);
    assert_eq!(b.versions(world).len(), n, "同じ record の再配送が版を足した");
}

/// 削除優先: 消した行への書き込み (削除の後に届いた) は履歴に入らない。 削除より後の時刻の書き込みが削除より先に届いた peer
/// でも、 削除が届いたらその書き込みを履歴から外す (cell も削除で落ちる)。 2 人が別々に消した行も届いた順によらない。
#[test]
fn deletes_win_and_the_answer_does_not_depend_on_the_order() {
    let b = Peer::new("del-b", 2);
    let c = Peer::new("del-c", 4);
    let hid = b.hid();
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 5_000;
    let p = |t: u64| pack(h(t, 0, 0));
    let a_recs = vec![tie(h(base, 0, 1), 1, world, hid, 1), delete(h(base + 20, 0, 1), 1, world)];
    // 書き手 3 は削除を知らずに書き (削除より後の時刻)、 さらに別に消す
    let c_recs = vec![tie(h(base + 10, 0, 3), 3, world, hid, 2), tie(h(base + 30, 0, 3), 3, world, hid, 4), delete(h(base + 40, 0, 3), 3, world)];
    b.receive(1, &a_recs);
    b.receive(3, &c_recs);
    c.receive(1, &a_recs[..1]);
    c.receive(3, &c_recs);
    c.receive(1, &a_recs);
    for peer in [&b, &c] {
        assert_eq!(peer.at(world, p(base + 35)).value, None, "削除の後の書き込みが履歴に残った: {:?}", peer.versions(world));
        assert_eq!(peer.at(world, p(base + 5)).value, Some(1));
    }
    // B は 1 の削除を先に受けたので 3 の base+10 の書き込みを捨てた (削除優先)。 C は先に受けた。 削除優先で捨てた書き込みは入れない
    // (決めたこと) ので、 その間だけは答えが違う。 削除の後は同じ
    assert_eq!(b.at(world, p(base + 15)).value, Some(1));
    assert_eq!(c.at(world, p(base + 15)).value, Some(2));
    for t in [20u64, 25, 30, 35, 40, 45] {
        assert_eq!(b.at(world, p(base + t)).value, c.at(world, p(base + t)).value, "削除の後の時点 +{t} の答えが割れた");
    }
    // 削除の後の版 (2 つの削除) も同じ
    let after = |x: &Peer| x.versions(world).into_iter().filter(|v| v.0 >= p(base + 20)).collect::<Vec<_>>();
    assert_eq!(after(&b), after(&c));
    assert_eq!(after(&b).len(), 2, "2 人の削除が両方とも版に無い: {:?}", b.versions(world));
}

/// 全 peer が受け取り済みの線: 確定の線はそれを越えず、 線以下の時刻の書き込みは確定した区間を変えない (勝てば線の直後に
/// 「遅くとも」、 負ければ入れない)。 古い履歴を捨てる求めは min(求め, 線) まで。
#[test]
fn the_received_line_caps_the_settled_line_and_freezes_the_past() {
    let b = Peer::new("line", 2);
    let hid = b.hid();
    let w1 = enchudb_oplog::make_eid(1, 0);
    let w2 = enchudb_oplog::make_eid(1, 1);
    let base = now_ms() + 5_000;
    let p = |t: u64| pack(h(t, 0, 0));
    let start = b.eng.history_starts_at(COL).unwrap();
    assert_eq!(b.eng.history_clock(COL).unwrap(), start, "線を受けるまで確定の線は始まり");
    b.receive(1, &[tie(h(base, 0, 1), 1, w1, hid, 1), tie(h(base + 10, 0, 1), 1, w1, hid, 2), tie(h(base + 10, 0, 1), 1, w2, hid, 7)]);
    b.eng.set_history_received_line(h(base + 20, 0, 1));
    let clock = b.eng.history_clock(COL).unwrap();
    assert!(clock < p(base + 20) && clock >= p(base + 19), "確定の線が受け取り済みの線に揃わない ({clock})");
    // 列の時計 (書き込みの最大 = base+10) より先でも、 線以下の時刻の答えは確定
    assert!(clock > p(base + 10));
    let before = b.versions(w1);
    // 線より古い時刻の書き込み (線を配った後に戻ってきた peer): 負ける物 (w1 は base+10 に書かれている) は入れない
    b.receive(3, &[tie(h(base + 5, 0, 3), 3, w1, hid, 9)]);
    assert_eq!(b.versions(w1), before, "確定した区間に負けた書き込みが入った");
    // 勝つ物 (w2 は base+10 より後に書かれていない): cell には当て、 履歴は線の直後に 「遅くとも」
    b.receive(3, &[tie(h(base + 15, 0, 3), 3, w2, hid, 8)]);
    assert_eq!(b.eng.get(b.row(w2), COL), Some(8));
    assert_eq!(b.at(w2, p(base + 15)).value, Some(7), "確定した区間の答えが変わった");
    let last = *b.versions(w2).last().unwrap();
    assert_eq!(last.1, Some(8));
    assert!(last.0 > clock, "勝った古い書き込みが線より前に入った");
    assert!(b.eng.history(b.row(w2), COL).unwrap().last().unwrap().observed, "線の直後の書き込みに 「遅くとも」 が無い");
    // 線の後の書き込みは普通に入る
    b.receive(1, &[tie(h(base + 30, 0, 1), 1, w1, hid, 3)]);
    assert_eq!(b.at(w1, p(base + 30)).value, Some(3));
}

/// 取り直し (state) を受けた後は、 宣言した列の始まりが取り直しの `as_of` へ進む (それより前は穴があるかもしれない)。
#[test]
fn a_restart_moves_the_start() {
    let b = Peer::new("restart", 2);
    let hid = b.hid();
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 5_000;
    b.receive(1, &[tie(h(base, 0, 1), 1, world, hid, 1)]);
    b.eng.history_restart_at(h(base + 100, 0, 1));
    let start = b.eng.history_starts_at(COL).unwrap();
    assert_eq!(start, pack(h(base + 100, 0, 1)));
    assert!(matches!(b.eng.value_at(b.row(world), COL, pack(h(base + 50, 0, 0))), Err(enchudb_engine::history::HistError::TooOld { .. })));
    assert_eq!(b.at(world, pack(h(base + 150, 0, 0))).value, Some(1), "始まりの値は始まり以前の最新");
    // 始まりより前の時刻の書き込みは入れない (勝てば始まりの直後に 「遅くとも」)
    b.receive(3, &[tie(h(base + 50, 0, 3), 3, world, hid, 2)]);
    assert_eq!(b.at(world, start).value, Some(1));
    assert_eq!(b.eng.get(b.row(world), COL), Some(2));
}

/// 書き込みの交ざった列 (書き手 1 と 3、 同じ行)。 `peers_that_receive_..` と同じ形を長くした物。
fn interleaved(world: EntityId, hid: u16, base: u64) -> (Vec<WireRecord>, Vec<WireRecord>) {
    let mut a = Vec::new();
    let mut c = Vec::new();
    for i in 0..24u64 {
        let v = i % 4;
        if i % 3 == 0 {
            c.push(tie(h(base + 10 * i + 5, 0, 3), 3, world, hid, v + 100));
        }
        a.push(tie(h(base + 10 * i, 0, 1), 1, world, hid, v));
        if i % 5 == 4 {
            c.push(tie(h(base + 10 * i, 0, 3), 3, world, hid, v + 200)); // 書き手 1 と同じ (wall, logical)
        }
        if i % 7 == 6 {
            c.push(untie(h(base + 10 * i + 7, 0, 3), 3, world, hid)); // 外す (負けて届く物もある)
        }
    }
    // 書き手の record は HLC の順に届く
    c.sort_by_key(|r| r.hlc);
    (a, c)
}

/// 落ちた後に開いても (時刻の戻る entry を書き出しの印の前後に持つ)、 順に受けた peer と同じ答え。 子の process が受けて落ちる。
#[test]
fn the_answers_survive_a_crash_after_receiving_out_of_order() {
    if let Ok(path) = std::env::var("COLHIST_SYNC_CHILD") {
        let base: u64 = std::env::var("COLHIST_SYNC_BASE").unwrap().parse().unwrap();
        let b = Peer::create(path, 2);
        let hid = b.hid();
        let world = enchudb_oplog::make_eid(1, 0);
        let (a, c) = interleaved(world, hid, base);
        // 値の行集合を作ってから受ける (差分の直しを log に書く道)
        b.receive(3, &c[..c.len() / 2]);
        let _ = b.eng.pull_at(COL, 101, pack(h(base + 100, 0, 0)));
        b.receive(1, &a[..a.len() / 2]);
        b.eng.history_checkpoint(COL).unwrap();
        b.receive(3, &c[c.len() / 2..]);
        b.receive(1, &a[a.len() / 2..]);
        b.eng.oplog_sync().unwrap();
        std::process::abort();
    }
    let path = tmp_path("crash");
    let base = now_ms() + 5_000;
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "the_answers_survive_a_crash_after_receiving_out_of_order", "--nocapture", "--test-threads", "1"])
        .env("COLHIST_SYNC_CHILD", &path)
        .env("COLHIST_SYNC_BASE", base.to_string())
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let b = Peer::open(path, 2);
    let r = Peer::new("crash-ref", 4);
    let hid = r.hid();
    let world = enchudb_oplog::make_eid(1, 0);
    let (a, c) = interleaved(world, hid, base);
    r.receive(1, &a);
    r.receive(3, &c);
    let times: Vec<u64> = (0..=240).step_by(5).map(|d| pack(h(base + d, 0, 0))).collect();
    assert_same_answers(&b, &r, world, &times);
    assert_eq!(b.eng.get(b.row(world), COL), r.eng.get(r.row(world), COL));
    for v in [0u64, 1, 2, 3, 100, 101, 102, 103, 200, 201, 202, 203] {
        for &t in times.iter().step_by(4) {
            assert_eq!(b.eng.pull_at(COL, v, t).unwrap().len(), r.eng.pull_at(COL, v, t).unwrap().len(), "落ちた後の値 {v} の時点 {t} の行集合が違う");
        }
    }
}

/// きれいに閉じて開き直しても同じ答え (heads・値の行集合の log を貼る道)。
#[test]
fn the_answers_survive_a_reopen() {
    let path = tmp_path("reopen");
    let base = now_ms() + 5_000;
    let world = enchudb_oplog::make_eid(1, 0);
    let times: Vec<u64> = (0..=240).step_by(5).map(|d| pack(h(base + d, 0, 0))).collect();
    let before: Vec<At> = {
        let b = Peer::create(path.clone(), 2);
        let (a, c) = interleaved(world, b.hid(), base);
        b.receive(3, &c[..c.len() / 2]);
        for v in [0u64, 1, 2, 3, 100, 101, 102, 103, 200, 201, 202, 203] {
            let _ = b.eng.pull_at(COL, v, times[30]);
        }
        b.receive(1, &a[..a.len() / 2]);
        let r: Vec<At> = times.iter().map(|&t| b.at(world, t)).collect();
        std::mem::forget(b._dir); // 閉じても消さない
        r
    };
    let b = Peer::open(path, 2);
    let after: Vec<At> = times.iter().map(|&t| b.at(world, t)).collect();
    assert_eq!(before, after);
    // 開き直した後に残りを受ける (log から読む値の行集合に、 時刻の戻る entry の差分の直しを足す)
    let (a, c) = interleaved(world, b.hid(), base);
    b.receive(3, &c[c.len() / 2..]);
    b.receive(1, &a[a.len() / 2..]);
    let r = Peer::new("reopen-ref", 4);
    let (a, c) = interleaved(world, r.hid(), base);
    r.receive(1, &a);
    r.receive(3, &c);
    assert_same_answers(&b, &r, world, &times);
    for v in [0u64, 1, 2, 3, 100, 101, 102, 103, 200, 201, 202, 203] {
        for &t in times.iter().step_by(2) {
            assert_eq!(b.eng.pull_at(COL, v, t).unwrap().len(), r.eng.pull_at(COL, v, t).unwrap().len(), "開き直した後の値 {v} の時点 {t} の行集合が違う");
        }
    }
}

/// `Syncer` の取り直し (書き手の state) を受けた peer は、 宣言した列の始まりを state の `as_of` へ進める。
#[test]
fn a_bootstrap_restarts_the_history_at_its_as_of() {
    let a = Peer::new("boot-a", 1);
    let b = Peer::new("boot-b", 2);
    a.syncer.serve_state();
    let e = a.eng.entity_in("notes").unwrap();
    a.eng.tie_to(e, COL, 5u32);
    a.eng.oplog_commit();
    a.eng.oplog_sync().unwrap();
    let before = b.eng.history_starts_at(COL).unwrap();
    let sb = Syncer::new(b.eng.clone(), a.transport.clone());
    let out = sb.bootstrap_pull(1).expect("前提: state が届く");
    let start = b.eng.history_starts_at(COL).unwrap();
    assert!(start > before, "取り直しで始まりが進まない");
    assert_eq!(start, pack(out.as_of));
    let row = b.row(e);
    assert_eq!(b.eng.value_at(row, COL, start).unwrap().value, Some(5), "始まりの値は state の値");
}

/// 場所の使い回し: 消えた行 (書き手 1 の行) の場所を新しい行が使った後に、 前の住人宛ての遅い書き込みが届いても、 新しい行の履歴には
/// 入らない (受信の照合の後に足す)。 前の住人の履歴も変わらない (削除優先で捨てる)。
#[test]
fn a_late_write_to_a_previous_resident_does_not_enter_the_new_rows_history() {
    let path = tmp_path("reuse");
    cleanup(&path);
    // 枠 4 の表 + 残りの eid を全部持つ表 (表が枯れると、 消えた行の場所を使い回す)
    let mut e = Engine::create_with_capacity(&path, 4096).unwrap();
    e.define_table("notes", 4).unwrap();
    e.define_himo_in("notes", "note", ValueType::Number, 0).unwrap();
    e.enable_sync_tables().unwrap();
    let rest = e.remaining_eid_capacity();
    if rest > 0 {
        e.define_table("pad", rest).unwrap();
    }
    let eng = Engine::concurrentize_with_oplog(e, CAP).unwrap();
    eng.set_peer_id(2);
    eng.declare_history(COL).unwrap();
    let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let b = Peer { eng: eng.clone(), transport: transport.clone(), syncer: Syncer::new(eng.clone(), transport.clone()), _dir: Dir(path) };
    let hid = b.hid();
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 5_000;
    let p = |t: u64| pack(h(t, 0, 0));
    b.receive(1, &[tie(h(base, 0, 1), 1, world, hid, 1), delete(h(base + 20, 0, 1), 1, world)]);
    let gone_slot = b.eng.eid_slot(b.row(world));
    // 表を埋めて場所を使い回させる (枠 4 の表に自分の行を足し続ける)
    let mut mine = Vec::new();
    for v in 0..4u32 {
        let Ok(r) = b.eng.entity_in("notes") else { break };
        b.eng.tie_to(r, COL, 100 + v);
        b.eng.oplog_commit();
        mine.push(r);
    }
    let reused: Vec<EntityId> = mine.iter().copied().filter(|&r| b.eng.eid_slot(r) == gone_slot).collect();
    assert!(!reused.is_empty(), "前提: 消えた行の場所を使い回した");
    let new_row = *reused.last().unwrap();
    let before = b.eng.history(new_row, COL).unwrap();
    // 前の住人宛ての遅い書き込み (削除より前の時刻) と、 削除の後の時刻の書き込み
    b.receive(3, &[tie(h(base + 10, 0, 3), 3, world, hid, 7), tie(h(base + 30, 0, 3), 3, world, hid, 8)]);
    assert_eq!(b.eng.history(new_row, COL).unwrap(), before, "前の住人宛ての書き込みが新しい行の履歴に入った");
    assert_eq!(b.eng.get(new_row, COL), before.last().unwrap().value);
    let _ = p;
}
