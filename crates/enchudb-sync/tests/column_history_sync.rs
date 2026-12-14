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

    /// 書き手の行 `world` のこの peer での eid (消えた行も: 履歴の読みに渡す番号)。
    fn row(&self, world: EntityId) -> EntityId {
        self.eng.history_row_of(world).expect("行が届いていない")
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

/// 削除優先は cell の決まり。 履歴は削除の HLC で線を引く: 削除より後の時刻の書き込みは入らない (削除より先に届いた peer でも、
/// 削除が届いたら外す)。 削除より前の時刻の書き込みは、 削除の後に届いても入る (cell は変えず、 行は死んだまま)。 2 人が別々に消した
/// 行も届いた順によらない。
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
        // 削除より前の書き込み (B には削除の後に届いた) も入る。 cell は死んだまま
        assert_eq!(peer.at(world, p(base + 15)).value, Some(2), "削除より前の書き込みが履歴に無い: {:?}", peer.versions(world));
        assert_eq!(peer.eng.get(peer.row(world), COL), None);
    }
    assert_same_answers(&b, &c, world, &[0, 10, 20, 30, 40].map(|d| p(base + d)));
    let after = |x: &Peer| x.versions(world).into_iter().filter(|v| v.0 >= p(base + 20)).collect::<Vec<_>>();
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

// ─── 削除の前後 (削除より前の書き込みが削除の後に届く) ───

/// 枠の小さい表の peer (表が枯れると、 消えた行の場所を使い回す)。 `pk` なら名前の列 `key` を主キーにする。
fn small_peer(tag: &str, id: PeerId, cap: u32, pk: bool) -> Peer {
    small_peer_at(tmp_path(tag), id, cap, pk)
}

fn small_peer_at(path: String, id: PeerId, cap: u32, pk: bool) -> Peer {
    cleanup(&path);
    let mut e = Engine::create_with_capacity(&path, 4096).unwrap();
    e.define_table("notes", cap).unwrap();
    e.define_himo_in("notes", "note", ValueType::Number, 0).unwrap();
    e.define_himo_in("notes", "aux", ValueType::Number, 0).unwrap();
    // 履歴を宣言しない列 (宣言した列に値の無いまま消える行を作る)
    e.define_himo_in("notes", "plain", ValueType::Number, 0).unwrap();
    if pk {
        e.define_himo_in("notes", "key", ValueType::Number, 0).unwrap();
        let k = e.himo_id("notes.key").unwrap() as u16;
        e.set_table_pk("notes", k).unwrap();
    }
    e.enable_sync_tables().unwrap();
    let rest = e.remaining_eid_capacity();
    if rest > 0 {
        e.define_table("pad", rest).unwrap();
    }
    let eng = Engine::concurrentize_with_oplog(e, CAP).unwrap();
    eng.set_peer_id(id);
    assert_eq!(eng.declare_history(COL), Ok(true));
    assert_eq!(eng.declare_history(AUX), Ok(true));
    eng.history_set_kmin(COL, 2).unwrap();
    let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let syncer = Syncer::new(eng.clone(), transport.clone());
    Peer { eng, transport, syncer, _dir: Dir(path) }
}

/// 枠の小さい表の 2 本目の宣言した列
const AUX: &str = "notes.aux";

/// 表を自分の行で埋める (消えた行の場所があれば使い回す)。 値は 100 から (書き手の値と重ならない)。
fn fill(p: &Peer) {
    fill_eng(&p.eng);
}

fn fill_eng(eng: &Engine) {
    for i in 0..8u32 {
        let Ok(r) = eng.entity_in("notes") else { break };
        eng.tie_to(r, COL, 100 + i);
        eng.oplog_commit();
    }
}

/// 書き手ごとの塊の数 `counts` の列を交ぜた並び (塊を出す書き手の番号の並び) を全部。
fn merges(counts: &[usize]) -> Vec<Vec<usize>> {
    if counts.iter().all(|&c| c == 0) {
        return vec![Vec::new()];
    }
    let mut out = Vec::new();
    for k in 0..counts.len() {
        if counts[k] == 0 {
            continue;
        }
        let mut rest = counts.to_vec();
        rest[k] -= 1;
        for mut m in merges(&rest) {
            m.insert(0, k);
            out.push(m);
        }
    }
    out
}

/// 2 つの peer の、 行 `world` の時点の値・回の数・版の並び・値の行集合 (`values` の値ごと) が同じ。
fn assert_same_everywhere(a: &Peer, b: &Peer, world: EntityId, times: &[u64], values: &[u64], what: &str) {
    let mut ts: Vec<u64> = times.iter().flat_map(|&t| [t - 1, t, t + 1]).collect();
    ts.sort_unstable();
    ts.dedup();
    let (ra, rb) = (a.row(world), b.row(world));
    for &t in &ts {
        let (x, y) = (a.at(world, t), b.at(world, t));
        assert_eq!((x.value, x.seq), (y.value, y.seq), "{what}: 時点 {t} の答えが peer で割れた ({:?} vs {:?})", a.versions(world), b.versions(world));
        for &v in values {
            let (pa, pb) = (a.eng.pull_at(COL, v, t).unwrap(), b.eng.pull_at(COL, v, t).unwrap());
            assert_eq!(
                (pa.len(), pa.contains(&ra)),
                (pb.len(), pb.contains(&rb)),
                "{what}: 値 {v} の時点 {t} の行集合が peer で割れた"
            );
            assert_eq!(pa.contains(&ra), x.value == Some(v), "{what}: 値 {v} の時点 {t} の行集合が値の答えと合わない");
            assert!(pa.len() <= 1, "{what}: 値 {v} の時点 {t} の行集合に 2 行 ({pa:?}、 行は {ra:#x})");
        }
    }
    assert_eq!(a.versions(world), b.versions(world), "{what}: 版の並びが peer で割れた");
}

/// 書き手 1 が行を作って (t0、 2 本目の列 `aux` だけに書く) 消す (t2)。 書き手 3 は削除を知らずに t1 に `note` を書き (削除より前)、
/// t3 に書く (削除より後)。 書き手 5 は t4 に別に消す。 受け手は書き手ごとの塊 (1: [作る] [消す]、 3: [t1] [t3]、 5: [消す]) を交ぜた
/// 全部の並びで受け、 途中の 1 か所で表を自分の行で埋める (消えていれば場所を使い回す)。 どの並びでも行の履歴は 「削除より前の全部の
/// 書き込み + 2 つの削除」 で同じ答え (`note` に値の無いまま消えた行も、 削除の entry は他の列から引く)。
#[test]
fn a_write_before_a_delete_enters_the_history_in_every_order() {
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 300_000; // 受け手を 180 作る間も始まりより後
    let p = |t: u64| pack(h(t, 0, 0));
    let mk = |eng: &Engine| {
        let (note, aux) = (eng.himo_id(COL).unwrap() as u16, eng.himo_id(AUX).unwrap() as u16);
        vec![
            vec![vec![tie(h(base, 0, 1), 1, world, aux, 9)], vec![delete(h(base + 20, 0, 1), 1, world)]],
            vec![vec![tie(h(base + 10, 0, 3), 3, world, note, 2)], vec![tie(h(base + 30, 0, 3), 3, world, note, 4)]],
            vec![vec![delete(h(base + 40, 0, 5), 5, world)]],
        ]
    };
    // 基準: 時刻の順に受け、 埋めない
    let r = small_peer("bd-ref", 9, 4, false);
    let recs = mk(&r.eng);
    for (k, i) in [(0, 0), (1, 0), (0, 1), (1, 1), (2, 0)] {
        r.receive(recs[k][i][0].author_peer, &recs[k][i]);
    }
    assert_eq!(r.at(world, p(base + 15)).value, Some(2));
    assert_eq!(r.at(world, p(base + 25)).value, None);
    assert_eq!(r.versions(world).len(), 3, "t1・2 つの削除: {:?}", r.versions(world));
    let times: Vec<u64> = (0..=50).step_by(5).map(|d| p(base + d)).collect();
    let mut n = 0;
    for m in merges(&[2, 2, 1]) {
        for fill_at in 0..=m.len() {
            let b = small_peer(&format!("bd-{n}"), 2, 4, false);
            n += 1;
            let recs = mk(&b.eng);
            let mut next = [0usize; 3];
            let mut order = Vec::new();
            for (i, &k) in m.iter().enumerate() {
                if i == fill_at && b.eng.resolve_remote_eid_existing(world).is_some() {
                    fill(&b);
                    order.push("fill".to_string());
                }
                let chunk = &recs[k][next[k]];
                next[k] += 1;
                order.push(format!("{}{}", ["a", "c", "e"][k], next[k]));
                b.receive(chunk[0].author_peer, chunk);
            }
            if fill_at == m.len() {
                fill(&b);
                order.push("fill".to_string());
            }
            assert_eq!(b.eng.get(b.row(world), COL), None, "{order:?}: 消えた行が生き返った");
            assert_same_everywhere(&b, &r, world, &times, &[2, 4], &format!("{order:?}"));
            let aux = |x: &Peer| x.eng.history(x.row(world), AUX).unwrap().into_iter().map(|c| (c.time, c.value, c.deleted)).collect::<Vec<_>>();
            assert_eq!(aux(&b), aux(&r), "{order:?}: aux の版の並びが割れた");
        }
    }
}

/// 3 人が別々に消した行で、 削除が届いた時に宣言した列のどれにも値が無い (行は宣言しない列 `plain` だけに書かれた。 作成より先に
/// 削除が届く並びもある)。 書き手 1 が作って (t0) 消し (t20)、 書き手 7 が t25、 書き手 5 が t40 に消す。 書き手 3 は t10 と t30 に
/// `note` を書く (t30 は一番古い削除より後)。 受け手は書き手ごとの塊を交ぜた全部の並びで受け、 並びごとに途中の 1 か所で表を自分の
/// 行で埋める (消えていれば場所を使い回す)。 どの並びでも 「t10 + 3 つの削除」 で同じ答え (前は、 一番古い削除の時刻が削除の版数に
/// 残らず、 削除の後に届いた t30 を入れる並びがあった)。
#[test]
fn a_row_deleted_by_three_peers_without_values_answers_the_same_in_every_order() {
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 300_000;
    let p = |t: u64| pack(h(t, 0, 0));
    let mk = |eng: &Engine| {
        let (note, plain) = (eng.himo_id(COL).unwrap() as u16, eng.himo_id("notes.plain").unwrap() as u16);
        vec![
            vec![vec![tie(h(base, 0, 1), 1, world, plain, 9)], vec![delete(h(base + 20, 0, 1), 1, world)]],
            vec![vec![tie(h(base + 10, 0, 3), 3, world, note, 2)], vec![tie(h(base + 30, 0, 3), 3, world, note, 4)]],
            vec![vec![delete(h(base + 40, 0, 5), 5, world)]],
            vec![vec![delete(h(base + 25, 0, 7), 7, world)]],
        ]
    };
    let r = small_peer("d3-ref", 9, 4, false);
    let recs = mk(&r.eng);
    for (k, i) in [(0, 0), (1, 0), (0, 1), (3, 0), (1, 1), (2, 0)] {
        r.receive(recs[k][i][0].author_peer, &recs[k][i]);
    }
    assert_eq!(r.at(world, p(base + 15)).value, Some(2));
    assert_eq!(r.at(world, p(base + 30)).value, None);
    assert_eq!(r.versions(world).len(), 4, "t10・3 つの削除: {:?}", r.versions(world));
    let times: Vec<u64> = (0..=50).step_by(5).map(|d| p(base + d)).collect();
    for (n, m) in merges(&[2, 2, 1, 1]).into_iter().enumerate() {
        let fill_at = n % (m.len() + 2); // m.len() + 1 = 埋めない
        let b = small_peer(&format!("d3-{n}"), 2, 4, false);
        let recs = mk(&b.eng);
        let mut next = [0usize; 4];
        let mut order = Vec::new();
        for (i, &k) in m.iter().enumerate() {
            if i == fill_at && b.eng.resolve_remote_eid_existing(world).is_some() {
                fill(&b);
                order.push("fill".to_string());
            }
            let chunk = &recs[k][next[k]];
            next[k] += 1;
            order.push(format!("{}{}", ["a", "c", "e", "g"][k], next[k]));
            b.receive(chunk[0].author_peer, chunk);
        }
        if fill_at == m.len() {
            fill(&b);
            order.push("fill".to_string());
        }
        assert_eq!(b.eng.get(b.row(world), COL), None, "{order:?}: 消えた行が生き返った");
        assert_same_everywhere(&b, &r, world, &times, &[2, 4], &format!("{order:?}"));
        let aux = |x: &Peer| x.eng.history(x.row(world), AUX).unwrap().into_iter().map(|c| (c.time, c.value, c.deleted)).collect::<Vec<_>>();
        assert_eq!(aux(&b), aux(&r), "{order:?}: aux の版の並びが割れた");
    }
}

/// 同じ (wall, logical) の 2 つの削除 (書き手 5 と 7) と、 その間の peer の順の書き込み (書き手 6、 同じ (wall, logical))。 行は宣言
/// しない列だけに書かれた。 HLC の順は (wall, logical, peer) なので、 書き手 6 の書き込みは 5 の削除より後 = 入らない。 書き手 3 の
/// 書き込み (それより前) は入る。 どの並びでも同じ答え。
#[test]
fn deletes_at_the_same_wall_and_logical_answer_the_same_in_every_order() {
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 300_000;
    let mk = |eng: &Engine| {
        let (note, plain) = (eng.himo_id(COL).unwrap() as u16, eng.himo_id("notes.plain").unwrap() as u16);
        vec![
            vec![vec![tie(h(base, 0, 1), 1, world, plain, 9)]],
            vec![vec![tie(h(base + 10, 0, 3), 3, world, note, 2)]],
            vec![vec![delete(h(base + 20, 1, 5), 5, world)]],
            vec![vec![tie(h(base + 20, 1, 6), 6, world, note, 4)]],
            vec![vec![delete(h(base + 20, 1, 7), 7, world)]],
        ]
    };
    let r = small_peer("dsame-ref", 9, 4, false);
    let recs = mk(&r.eng);
    for rec in &recs {
        r.receive(rec[0][0].author_peer, &rec[0]);
    }
    assert_eq!(r.versions(world).len(), 3, "t10・2 つの削除: {:?}", r.versions(world));
    let times: Vec<u64> = (0..=30).step_by(5).map(|d| pack(h(base + d, 0, 0))).chain([pack(h(base + 20, 1, 0))]).collect();
    for (n, m) in merges(&[1, 1, 1, 1, 1]).into_iter().enumerate() {
        let b = small_peer(&format!("dsame-{n}"), 2, 4, false);
        let recs = mk(&b.eng);
        for &k in &m {
            b.receive(recs[k][0][0].author_peer, &recs[k][0]);
        }
        assert_same_everywhere(&b, &r, world, &times, &[2, 4], &format!("{m:?}"));
    }
}

/// 削除の時刻の表 (`hist/dels.log`) が、 きれいに閉じた後・落ちた後 (子の process) の開き直しを越える: 値の無いまま 2 人に消された
/// 行に、 開き直した後で 2 つの削除の間の書き込みが届いても入らない。
#[test]
fn the_delete_times_survive_reopen_and_crash() {
    let base: u64 = std::env::var("COLHIST_DT_BASE").ok().and_then(|b| b.parse().ok()).unwrap_or_else(|| now_ms() + 5_000);
    let world = enchudb_oplog::make_eid(1, 0);
    let recs = |eng: &Engine| {
        let (note, plain) = (eng.himo_id(COL).unwrap() as u16, eng.himo_id("notes.plain").unwrap() as u16);
        (
            vec![tie(h(base, 0, 1), 1, world, plain, 9), delete(h(base + 20, 0, 1), 1, world)],
            vec![delete(h(base + 40, 0, 5), 5, world)],
            vec![tie(h(base + 10, 0, 3), 3, world, note, 2), tie(h(base + 30, 0, 3), 3, world, note, 4)],
        )
    };
    let open_small = |path: String| -> Peer {
        let eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
        eng.set_peer_id(2);
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng.clone(), transport.clone());
        Peer { eng, transport, syncer, _dir: Dir(path) }
    };
    if let Ok(path) = std::env::var("COLHIST_DT_CHILD") {
        // 子: 作る・2 つの削除を受けて落ちる
        let b = small_peer_at(path, 2, 4, false);
        let (a, e, _) = recs(&b.eng);
        b.receive(1, &a);
        b.receive(5, &e);
        b.eng.oplog_sync().unwrap();
        std::process::abort();
    }
    let r = small_peer("dt-ref", 9, 4, false);
    let (a, e, c) = recs(&r.eng);
    r.receive(1, &a[..1]);
    r.receive(3, &c[..1]);
    r.receive(1, &a[1..]);
    r.receive(3, &c[1..]);
    r.receive(5, &e);
    let times: Vec<u64> = (0..=50).step_by(5).map(|d| pack(h(base + d, 0, 0))).collect();
    {
        let mut b = small_peer("dt-reopen", 2, 4, false);
        let (a, e, c) = recs(&b.eng);
        b.receive(1, &a);
        b.receive(5, &e);
        let path = b._dir.0.clone();
        // 試作 (世界番号の棚): 削除の時刻は棚の削除の entry (`hist/dels.log` は無い)
        std::mem::forget(std::mem::replace(&mut b._dir, Dir(String::new())));
        drop(b);
        let b = open_small(path);
        b.receive(3, &c);
        assert_same_everywhere(&b, &r, world, &times, &[2, 4], "開き直し");
    }
    let path = tmp_path("dt-crash");
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "the_delete_times_survive_reopen_and_crash", "--nocapture", "--test-threads", "1"])
        .env("COLHIST_DT_CHILD", &path)
        .env("COLHIST_DT_BASE", base.to_string())
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let b = open_small(path);
    let (_, _, c) = recs(&b.eng);
    b.receive(3, &c);
    assert_same_everywhere(&b, &r, world, &times, &[2, 4], "落ちた後");
}

/// 削除の時刻の表は、 全 peer が受け取り済みの線が一番新しい削除を越えるまで残る (線が一番古い削除だけを越えた間に届いた、 線より後・
/// 一番新しい削除より前の書き込みは入らない)。 越えたら忘れて file を書き直す。 その後の新しい削除は前の削除の版数と一緒に足す (線より
/// 後の書き込みは入らない)。
#[test]
fn the_delete_times_are_kept_until_the_line_passes_the_newest_delete() {
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 5_000;
    let b = small_peer("dt-line", 2, 4, false);
    let (note, plain) = (b.hid(), b.eng.himo_id("notes.plain").unwrap() as u16);
    // 試作 (世界番号の棚): 削除の時刻は棚の削除の entry (`hist/dels.log` は無いので file の大きさは見ない)
    b.receive(1, &[tie(h(base, 0, 1), 1, world, plain, 9), delete(h(base + 20, 0, 1), 1, world)]);
    b.receive(5, &[delete(h(base + 40, 0, 5), 5, world)]);
    // 線が一番古い削除を越え、 一番新しい削除の前: 残る
    b.eng.set_history_received_line(h(base + 30, 0, 0));
    b.receive(3, &[tie(h(base + 35, 0, 3), 3, world, note, 4)]);
    assert!(b.eng.history(b.row(world), COL).unwrap().is_empty(), "一番古い削除より後の書き込みが入った: {:?}", b.versions(world));
    // 越えた: 忘れる
    b.eng.set_history_received_line(h(base + 45, 0, 0));
    // その後の新しい削除と、 線より後・新しい削除より前の書き込み
    b.receive(7, &[delete(h(base + 60, 0, 7), 7, world)]);
    b.receive(3, &[tie(h(base + 50, 0, 3), 3, world, note, 5)]);
    assert!(b.eng.history(b.row(world), COL).unwrap().is_empty(), "線より後の書き込みが入った: {:?}", b.versions(world));
}

/// 場所を使い回した後に、 消えた行宛ての削除より前の書き込みが届き、 その identity に削除を書き戻した新しい死んだ場所が払い出される
/// (表に空きがある)。 その後に届いた 2 人目の削除も、 消えた行の鎖に入る (時刻の順に受けた peer と同じ版の並び)。
#[test]
fn a_second_delete_after_a_late_write_reaches_the_reused_rows_history() {
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 5_000;
    let mk = |eng: &Engine| {
        let (note, aux) = (eng.himo_id(COL).unwrap() as u16, eng.himo_id(AUX).unwrap() as u16);
        (
            vec![tie(h(base, 0, 1), 1, world, aux, 9), delete(h(base + 20, 0, 1), 1, world)],
            vec![tie(h(base + 10, 0, 3), 3, world, note, 2)],
            vec![delete(h(base + 40, 0, 5), 5, world)],
        )
    };
    let r = small_peer("d2-ref", 9, 4, false);
    let (a, c, e) = mk(&r.eng);
    r.receive(1, &a[..1]);
    r.receive(3, &c);
    r.receive(1, &a[1..]);
    r.receive(5, &e);
    let b = small_peer("d2", 2, 4, false);
    let (a, c, e) = mk(&b.eng);
    b.receive(1, &a);
    fill(&b);
    let gone_slot = b.eng.eid_slot(b.row(world));
    // 使い回した行でない自分の行を 1 つ消して、 表に空きを作る
    let mine: Vec<EntityId> = b.eng.pull_raw(COL, 100).into_iter().chain(b.eng.pull_raw(COL, 101)).collect();
    let free = mine.into_iter().find(|&x| b.eng.eid_slot(x) != gone_slot).expect("前提: 自分の行");
    b.eng.delete(free);
    b.eng.oplog_commit();
    b.receive(3, &c);
    b.receive(5, &e);
    let times: Vec<u64> = (0..=50).step_by(5).map(|d| pack(h(base + d, 0, 0))).collect();
    assert_same_everywhere(&b, &r, world, &times, &[2], "使い回しの後の 2 人目の削除");
}

/// 自分の行 (B が作って消し、 場所を使い回した) に、 他の peer が削除より前に書いた書き込みと、 その peer の別の削除が後から届く。
/// 使い回す前に届いた形と同じ答え。
#[test]
fn a_late_write_to_an_own_row_that_was_deleted_and_reused() {
    let run = |late: bool| -> (Peer, EntityId, u64, u64) {
        let b = small_peer(if late { "own-late" } else { "own-early" }, 2, 4, false);
        let hid = b.hid();
        let r = b.eng.entity_in("notes").unwrap();
        b.eng.tie_to(r, COL, 1u32);
        b.eng.oplog_commit();
        let made = b.eng.cell_hlc(r, hid);
        // 書き手 3 の書き込み: B の作った後・消す前の時刻
        let x = tie(Hlc { wall: made.wall, logical: made.logical + 1, peer: 3 }, 3, r, hid, 2);
        std::thread::sleep(std::time::Duration::from_millis(3));
        if !late {
            b.receive(3, std::slice::from_ref(&x));
        }
        b.eng.delete(r);
        b.eng.oplog_commit();
        // 書き手 3 も別に消す (B の削除より後の時刻)
        let d3 = delete(Hlc { wall: made.wall + 10_000, logical: 0, peer: 3 }, 3, r);
        if !late {
            b.receive(3, std::slice::from_ref(&d3));
        }
        fill(&b);
        assert!(b.eng.is_gone_own_eid(r), "前提: 消えた行の場所を使い回した");
        if late {
            b.receive(3, &[x.clone(), d3]);
        }
        (b, r, pack(made), pack(x.hlc))
    };
    let v = |b: &Peer, r: EntityId| b.eng.history(r, COL).unwrap().into_iter().map(|c| (c.value, c.deleted)).collect::<Vec<_>>();
    let mut shapes = Vec::new();
    for late in [false, true] {
        let (b, r, t0, t1) = run(late);
        assert_eq!(b.eng.value_at(r, COL, t0).unwrap().value, Some(1), "late={late}");
        assert_eq!(b.eng.value_at(r, COL, t1).unwrap().value, Some(2), "late={late}: 削除より前の書き込みが無い: {:?}", b.eng.history(r, COL));
        assert_eq!(b.eng.get(r, COL), None);
        shapes.push(v(&b, r));
    }
    assert_eq!(shapes[0], shapes[1]);
    assert_eq!(shapes[1], vec![(Some(1), false), (Some(2), false), (None, true), (None, true)]);
}

/// 削除の後に届いた削除より前の書き込みが、 きれいに閉じた後・落ちた後 (子の process) の開き直しでも同じ答え。 場所を使い回した
/// 後に届く形 (消えた行の表 `hist/gone.log` を開き直しで戻す)。
#[test]
fn a_late_write_after_a_reuse_survives_reopen_and_crash() {
    // 子の process は後で DB を作って宣言する (宣言の始まりより後の時刻にする: file の試験を並べて重いと 5 秒では越えた)
    let base: u64 = std::env::var("COLHIST_BD_BASE").ok().and_then(|b| b.parse().ok()).unwrap_or_else(|| now_ms() + 60_000);
    let world = enchudb_oplog::make_eid(1, 0);
    let recs = |hid: u16| {
        (
            vec![tie(h(base, 0, 1), 1, world, hid, 1), delete(h(base + 20, 0, 1), 1, world)],
            vec![tie(h(base + 10, 0, 3), 3, world, hid, 2), tie(h(base + 30, 0, 3), 3, world, hid, 4)],
            vec![tie(h(base + 12, 0, 5), 5, world, hid, 3)],
        )
    };
    let open_small = |path: String| -> Peer {
        let eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
        eng.set_peer_id(2);
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng.clone(), transport.clone());
        Peer { eng, transport, syncer, _dir: Dir(path) }
    };
    if let Ok(path) = std::env::var("COLHIST_BD_CHILD") {
        // 子: 作る・消す → 埋める (使い回す) → 書き手 3 の遅い書き込みを受けて落ちる
        let b = small_peer_at(path, 2, 4, false);
        let (a, c, _) = recs(b.hid());
        b.receive(1, &a);
        fill(&b);
        b.receive(3, &c);
        b.eng.oplog_sync().unwrap();
        std::process::abort();
    }
    let r = small_peer("bd-crash-ref", 9, 4, false);
    let (a, c, e) = recs(r.hid());
    r.receive(1, &a[..1]);
    r.receive(3, &c[..1]);
    r.receive(5, &e);
    r.receive(1, &a[1..]);
    r.receive(3, &c[1..]);
    let times: Vec<u64> = (0..=40).step_by(2).map(|d| pack(h(base + d, 0, 0))).collect();
    // きれいに閉じて開き直す: 使い回しの後に閉じ、 開いた後に遅い書き込みを受ける
    {
        let mut b = small_peer("bd-reopen", 2, 4, false);
        let (a, c, e) = recs(b.hid());
        b.receive(1, &a);
        fill(&b);
        b.receive(3, &c);
        let path = b._dir.0.clone();
        std::mem::forget(std::mem::replace(&mut b._dir, Dir(String::new())));
        drop(b);
        let b = open_small(path);
        b.receive(5, &e);
        assert_same_everywhere(&b, &r, world, &times, &[1, 2, 3, 4], "開き直し");
    }
    // 落ちた後
    let path = tmp_path("bd-crash");
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "a_late_write_after_a_reuse_survives_reopen_and_crash", "--nocapture", "--test-threads", "1"])
        .env("COLHIST_BD_CHILD", &path)
        .env("COLHIST_BD_BASE", base.to_string())
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let b = open_small(path);
    b.receive(5, &e);
    assert_same_everywhere(&b, &r, world, &times, &[1, 2, 3, 4], "落ちた後");
}

// ─── 名前で束ねた行 ───

/// 書き手 1 と 3 が、 オフラインで同じ名前 (key = 7) の行を作って書く。 受け手は書き手ごとの塊を交ぜた全部の並びで受ける。
/// `note_first`: 書き手 3 は名前より先に値を書く (受け手は 3 の行を別の行として払い出し、 名前が届いた時に束ねる = 畳む)。 でなければ
/// 名前が先 (受け手は届いた時に名前で束ねる)。 束ねた行の履歴は 2 つの identity の書き込みを HLC の順に合わせた物で、 どの並びでも
/// 同じ (束ねた行は時点によらず 1 行として答える)。
#[test]
fn rows_bound_by_name_answer_the_same_in_every_order() {
    for note_first in [true, false] {
        let w1 = enchudb_oplog::make_eid(1, 0);
        let w3 = enchudb_oplog::make_eid(3, 0);
        let base = now_ms() + 5_000;
        let p = |t: u64| pack(h(t, 0, 0));
        let mk = |eng: &Engine| {
            let note = eng.himo_id(COL).unwrap() as u16;
            let key = eng.himo_id("notes.key").unwrap() as u16;
            let a = vec![
                vec![tie(h(base, 0, 1), 1, w1, key, 7), tie(h(base + 10, 0, 1), 1, w1, note, 1)],
                vec![tie(h(base + 50, 0, 1), 1, w1, note, 3)],
            ];
            let c = if note_first {
                vec![vec![tie(h(base + 20, 0, 3), 3, w3, note, 2)], vec![tie(h(base + 30, 0, 3), 3, w3, key, 7), tie(h(base + 40, 0, 3), 3, w3, note, 4)]]
            } else {
                vec![vec![tie(h(base + 20, 0, 3), 3, w3, key, 7), tie(h(base + 25, 0, 3), 3, w3, note, 2)], vec![tie(h(base + 40, 0, 3), 3, w3, note, 4)]]
            };
            (a, c)
        };
        let times: Vec<u64> = (0..=60).step_by(5).map(|d| p(base + d)).collect();
        let mut first: Option<Peer> = None;
        for (n, m) in merges(&[2, 2]).into_iter().enumerate() {
            let b = small_peer(&format!("bind-{note_first}-{n}"), 2, 64, true);
            let (a, c) = mk(&b.eng);
            let (mut ia, mut ic) = (0, 0);
            for &k in &m {
                let from_a = k == 0;
                let recs = if from_a {
                    ia += 1;
                    &a[ia - 1]
                } else {
                    ic += 1;
                    &c[ic - 1]
                };
                b.receive(recs[0].author_peer, recs);
            }
            assert_eq!(b.row(w1), b.row(w3), "{m:?}: 名前で 1 行に束ねていない");
            assert_eq!(b.eng.pull_raw("notes.key", 7).len(), 1, "{m:?}: 名前 7 の行が 1 つでない");
            let want = [(10, Some(1)), (20, None), (25, Some(2)), (40, Some(4)), (50, Some(3))];
            for (d, v) in want {
                if d == 20 && !note_first {
                    continue;
                }
                let at = b.at(w1, p(base + d)).value;
                if d == 20 {
                    assert_eq!(at, Some(2), "{note_first} {m:?}");
                } else {
                    assert_eq!(at, v, "{note_first} {m:?}: 時点 +{d}: {:?}", b.versions(w1));
                }
            }
            match &first {
                None => first = Some(b),
                Some(f) => assert_same_everywhere(&b, f, w1, &times, &[1, 2, 3, 4], &format!("{note_first} {m:?}")),
            }
        }
    }
}

/// 名前で束ねた後の、 消える側の世界番号と、 束ねた場所の使い回し。 書き手 3 の行 w3 は名前より先に値を書き (受け手は別の行を払い
/// 出す)、 名前が届いて書き手 1 の行 w1 に畳む (w3 の前の場所は逆写像を外して手放す)。 表を自分の行で埋めて (w3 の前の場所を使い回す)
/// から、 書き手 1 が束ねた行を消し、 もう一度埋める (束ねた場所を使い回す: 別名を外す)。 w1 と w3 のどちらの世界番号で読んでも、
/// 使い回さない peer と同じ答え。 自分の行の履歴に w1 / w3 の書き込みは入らない。
#[test]
fn a_bound_row_reads_the_same_by_either_world_number_after_reuse() {
    let w1 = enchudb_oplog::make_eid(1, 0);
    let w3 = enchudb_oplog::make_eid(3, 0);
    let base = now_ms() + 5_000;
    let p = |t: u64| pack(h(t, 0, 0));
    let mk = |eng: &Engine| {
        let note = eng.himo_id(COL).unwrap() as u16;
        let key = eng.himo_id("notes.key").unwrap() as u16;
        (
            vec![tie(h(base, 0, 1), 1, w1, key, 7), tie(h(base + 10, 0, 1), 1, w1, note, 1)],
            vec![tie(h(base + 20, 0, 3), 3, w3, note, 2)],
            vec![tie(h(base + 30, 0, 3), 3, w3, key, 7), tie(h(base + 40, 0, 3), 3, w3, note, 4)],
            vec![delete(h(base + 50, 0, 1), 1, w1)],
        )
    };
    let r = small_peer("bind-reuse-ref", 9, 64, true);
    let (a, c1, c2, d) = mk(&r.eng);
    for (who, recs) in [(1, &a), (3, &c1), (3, &c2), (1, &d)] {
        r.receive(who, recs);
    }
    let b = small_peer("bind-reuse", 2, 4, true);
    let mine = |b: &Peer| {
        let hid = b.hid();
        let mut rows = Vec::new();
        for i in 0..8u32 {
            let Ok(x) = b.eng.entity_in("notes") else { break };
            b.eng.tie_to(x, COL, 100 + i);
            b.eng.tie_to(x, "notes.key", 1000 + i);
            b.eng.oplog_commit();
            rows.push((x, b.eng.eid_slot(x), b.eng.cell_hlc(x, hid)));
        }
        rows
    };
    let (a, c1, c2, d) = mk(&b.eng);
    b.receive(1, &a);
    b.receive(3, &c1);
    let (s1, s3) = (b.eng.eid_slot(b.row(w1)), b.eng.eid_slot(b.row(w3)));
    assert_ne!(s1, s3, "前提: w3 は別の行");
    b.receive(3, &c2);
    assert_eq!(b.row(w1), b.row(w3), "前提: 名前で 1 行に束ねた");
    let bound_slot = b.eng.eid_slot(b.row(w1));
    let vanished = if bound_slot == s1 { s3 } else { s1 };
    let mut own = mine(&b);
    assert!(
        own.iter().any(|&(_, s, _)| s == vanished),
        "前提: 畳んだ側の前の場所を自分の行で使い回した: {vanished} / {:?}",
        own.iter().map(|o| o.1).collect::<Vec<_>>()
    );
    b.receive(1, &d);
    let more = mine(&b);
    assert!(more.iter().any(|&(_, s, _)| s == bound_slot), "前提: 束ねた行の場所を自分の行で使い回した");
    own.extend(more);
    let times: Vec<u64> = (0..=60).step_by(5).map(|d| p(base + d)).collect();
    assert_same_everywhere(&b, &r, w1, &times, &[1, 2, 4], "束ねた場所を使い回した後 (w1)");
    // 消える側の世界番号: 値と版の並び (行集合の返す番号は w1 の物なので見ない)
    assert_same_everywhere(&b, &r, w3, &times, &[], "束ねた場所を使い回した後 (w3)");
    for (k, (x, _, t)) in own.iter().enumerate() {
        let vs: Vec<Option<u64>> = b.eng.history(*x, COL).unwrap().into_iter().filter(|c| !c.deleted).map(|c| c.value).collect();
        assert!(vs.iter().all(|v| v.is_some_and(|v| v >= 100)), "自分の行 {k} の履歴に他の peer の書き込みが入った: {vs:?}");
        assert_eq!(b.eng.value_at(*x, COL, pack(*t)).unwrap().value, b.eng.get(*x, COL).map(u64::from).or(vs.last().copied().flatten()), "自分の行 {k}");
    }
    for v in [1u64, 2, 4] {
        for &t in &times {
            let got = b.eng.pull_at(COL, v, t).unwrap();
            assert!(own.iter().all(|(x, _, _)| !got.contains(x)), "値 {v} の時点 {t} の行集合に自分の行が入った: {got:?}");
        }
    }
}

/// 束ねが全 peer の受け取り済みの線より後に起きても (線以下の時刻の書き込みを持つ行を畳む)、 写す entry は本当の時刻のまま入る
/// (束ねを知る時は peer ごとに違うので、 線で切ると peer で割れる)。 線を置かずに受けた peer と同じ答え。
#[test]
fn a_fold_after_the_received_line_keeps_the_true_times() {
    let w1 = enchudb_oplog::make_eid(1, 0);
    let w3 = enchudb_oplog::make_eid(3, 0);
    let base = now_ms() + 5_000;
    let p = |t: u64| pack(h(t, 0, 0));
    let mk = |eng: &Engine| {
        let note = eng.himo_id(COL).unwrap() as u16;
        let key = eng.himo_id("notes.key").unwrap() as u16;
        (
            vec![tie(h(base, 0, 1), 1, w1, key, 7), tie(h(base + 10, 0, 1), 1, w1, note, 1)],
            vec![tie(h(base + 20, 0, 3), 3, w3, note, 2)],
            vec![tie(h(base + 30, 0, 3), 3, w3, key, 7), tie(h(base + 40, 0, 3), 3, w3, note, 4)],
        )
    };
    let run = |tag: &str, line: bool| -> Peer {
        let b = small_peer(tag, 2, 64, true);
        let (a, c1, c2) = mk(&b.eng);
        b.receive(1, &a);
        b.receive(3, &c1);
        if line {
            b.eng.set_history_received_line(h(base + 25, 0, 9));
        }
        b.receive(3, &c2);
        b
    };
    let (r, b) = (run("fold-line-ref", false), run("fold-line", true));
    assert_eq!(b.row(w1), b.row(w3), "前提: 畳んだ");
    assert_eq!(b.at(w1, p(base + 15)).value, Some(1), "線以下の書き込みが本当の時刻で写っていない: {:?}", b.versions(w1));
    let times: Vec<u64> = (0..=50).step_by(5).map(|d| p(base + d)).collect();
    assert_same_everywhere(&b, &r, w1, &times, &[1, 2, 4], "線の後の束ね");
}

// ─── 電源断 (`--features crashsim`) ───

/// 電源断の模擬 (`crashsim`) と書き出しの段の hook は process に 1 つ: それを使う試験は 1 本ずつ
#[cfg(all(feature = "crashsim", unix))]
static CRASHSIM: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// 場所を使い回した後の本体の書き出しの途中で電源が落ちた像 (page cache を失う) を開き、 削除より前の遅れた書き込みを受ける: 消えた
/// 行の鎖に入る (時刻の順に受けた peer と同じ答え)。 前は `hist/gone.log` を本体の書き出しの最後 (履歴の置き場と一緒) まで書き出さず、
/// 使い回し (gen.seg / prev.seg / entities / tomb.seg) だけが届いた像で件を失った。 使い回しは書き出しの前と、 書き出しの途中
/// (`prev.seg` の段の後) の 2 つ。 像は表を書き出す前の段と本体の書き出しの途中。 表を書き出す前の
/// 像では、 WAL の再生が使い回しをやり直す所 (`redo_reuse_eviction`) で表の件を戻す。
#[cfg(all(feature = "crashsim", unix))]
#[test]
fn a_late_write_after_a_reuse_survives_power_loss() {
    let _one = CRASHSIM.lock().unwrap_or_else(|p| p.into_inner());
    use enchudb_engine::engine::write_out_hook::{self, Phase};
    use enchudb_oplog::crashsim::{self, Mode};
    use std::sync::atomic::{AtomicU32, Ordering};
    struct Stop;
    impl Drop for Stop {
        fn drop(&mut self) {
            write_out_hook::set(None);
            crashsim::stop();
        }
    }
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 300_000; // 像を 6 つ撮る間も始まりより後
    let recs = |hid: u16| {
        (
            vec![tie(h(base, 0, 1), 1, world, hid, 1), delete(h(base + 20, 0, 1), 1, world)],
            vec![tie(h(base + 10, 0, 3), 3, world, hid, 2), tie(h(base + 30, 0, 3), 3, world, hid, 4)],
            vec![tie(h(base + 12, 0, 5), 5, world, hid, 3), delete(h(base + 40, 0, 5), 5, world)],
        )
    };
    let r = small_peer("pl-ref", 9, 4, false);
    let (a, c, e) = recs(r.hid());
    r.receive(1, &a[..1]);
    r.receive(3, &c[..1]);
    r.receive(5, &e[..1]);
    r.receive(1, &a[1..]);
    r.receive(3, &c[1..]);
    r.receive(5, &e[1..]);
    let times: Vec<u64> = (0..=45).step_by(2).map(|d| pack(h(base + d, 0, 0))).collect();
    // (像を撮る段, その段の何回目か, 使い回しを書き出しの途中 (`prev.seg` の段の後) でするか)
    let cases = [
        (Phase::BeforeGoneRows, 1, false),
        (Phase::BeforeGoneRows, 2, false),
        (Phase::DeletesClosed, 1, false),
        (Phase::BeforeVersions, 1, false),
        (Phase::BeforeHistory, 1, false),
        (Phase::BeforeVersions, 1, true),
        (Phase::BeforeHistory, 1, true),
    ];
    for (i, (phase, nth, mid)) in cases.into_iter().enumerate() {
        let what = format!("電源断 {phase:?} #{nth} 途中の使い回し={mid}");
        crashsim::start();
        let _stop = Stop;
        let b = small_peer(&format!("pl-{i}"), 2, 4, false);
        let path = b._dir.0.clone();
        let img = format!("{path}-img");
        cleanup(&img);
        let _img_dir = Dir(img.clone());
        let (a, _, _) = recs(b.hid());
        b.receive(1, &a);
        b.eng.oplog_sync().unwrap();
        // consumer の周期の書き出しを止める (並んだ書き出しが段を先に通ると、 像を撮る書き出しが段を数え損ねた)
        let hold = b.eng.hold_consumer();
        if !mid {
            fill(&b);
        }
        // 失敗した時の手がかり: 像を撮るまでの書き出しの段 (thread: 段) と、 像と生きた DB の `gone.log` の長さ
        let trail = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let captured = Arc::new(std::sync::Mutex::new(false));
        {
            let (live, img, eng) = (path.clone(), img.clone(), b.eng.clone());
            let captured2 = captured.clone();
            let seen = AtomicU32::new(0);
            let filled = std::sync::atomic::AtomicBool::new(!mid);
            let trail2 = trail.clone();
            write_out_hook::set(Some(Arc::new(move |p: Phase| {
                let name = std::thread::current().name().map(str::to_string).unwrap_or_default();
                if !*captured2.lock().unwrap() {
                    trail2.lock().unwrap().push(format!("{name}:{p:?}"));
                }
                if name != "pl-sync" {
                    return;
                }
                if p == Phase::PrevWrittenOut && !filled.swap(true, Ordering::Relaxed) {
                    fill_eng(&eng);
                }
                if p == phase && seen.fetch_add(1, Ordering::Relaxed) + 1 == nth {
                    crashsim::capture(std::path::Path::new(&live), std::path::Path::new(&img), Mode::Lost).unwrap();
                    *captured2.lock().unwrap() = true;
                    let len = |d: &str| std::fs::metadata(format!("{d}/hist/gone.log")).map(|m| m.len() as i64).unwrap_or(-1);
                    trail2.lock().unwrap().push(format!("captured: gone.log live {} img {}", len(&live), len(&img)));
                }
            })));
            let e2 = b.eng.clone();
            std::thread::Builder::new().name("pl-sync".into()).spawn(move || e2.oplog_sync().unwrap()).unwrap().join().unwrap();
            write_out_hook::set(None);
        }
        assert!(std::path::Path::new(&img).exists(), "{what}: 像を撮れなかった。 段 {:?}", trail.lock().unwrap());
        drop(hold);
        drop(b);
        crashsim::stop();
        let eng = Engine::open_concurrent_with_oplog(&img, CAP).unwrap();
        eng.set_peer_id(2);
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng.clone(), transport.clone());
        let b = Peer { eng, transport, syncer, _dir: Dir(String::new()) };
        let (_, c, e) = recs(b.hid());
        assert!(b.eng.resolve_remote_eid_existing(world).is_none(), "{what}: 前提: 使い回しが像に届いた (写像が外れた)");
        b.receive(3, &c);
        b.receive(5, &e);
        assert!(b.eng.history_row_of(world).is_some(), "{what}: 消えた行を引けない (`gone.log` の件を失った)。 段 {:?}", trail.lock().unwrap());
        assert_same_everywhere(&b, &r, world, &times, &[1, 2, 3, 4], &what);
    }
}

/// 他の peer の行 X (書き手 1) に自分で書く / 自分で消す。 X が消えて場所を使い回した後の本体の書き出しの途中 (場所の世代と前の住人の
/// 記録 `prev.seg` は届き、 履歴の置き場は届かない段) で電源が落ちた像を開く: WAL の再生は自分の record の行 (場所の前の住人) の
/// 世界番号を `prev.seg` の記録から引いて X の棚に足す。 場所を使い回すのは書き手 5 の行 (場所の今の住人は他の peer の行) と自分の
/// 行の 2 通り。 時刻の順に受けた peer と同じ答え。
#[cfg(all(feature = "crashsim", unix))]
#[test]
fn an_own_write_to_a_previous_resident_survives_power_loss() {
    let _one = CRASHSIM.lock().unwrap_or_else(|p| p.into_inner());
    use enchudb_engine::engine::write_out_hook::{self, Phase};
    use enchudb_oplog::crashsim::{self, Mode};
    use std::sync::atomic::{AtomicU32, Ordering};
    struct Stop;
    impl Drop for Stop {
        fn drop(&mut self) {
            write_out_hook::set(None);
            crashsim::stop();
        }
    }
    let world = enchudb_oplog::make_eid(1, 0);
    let fillers: Vec<EntityId> = (0..4).map(|k| enchudb_oplog::make_eid(5, k)).collect();
    // (自分で消す, 場所を書き手 5 の行で使い回す, 像を撮る段)
    let mut cases = Vec::new();
    for own_delete in [false, true] {
        for remote_fill in [true, false] {
            for phase in [Phase::BeforeHistory, Phase::DeletesClosed] {
                cases.push((own_delete, remote_fill, phase));
            }
        }
    }
    for (i, (own_delete, remote_fill, phase)) in cases.into_iter().enumerate() {
        let what = format!("電源断 {phase:?} 自分で消す={own_delete} 書き手 5 の行で使い回す={remote_fill}");
        let base = now_ms() + 300_000;
        crashsim::start();
        let _stop = Stop;
        let b = small_peer(&format!("own-pl-{i}"), 2, 4, false);
        let hid = b.hid();
        let path = b._dir.0.clone();
        let img = format!("{path}-img");
        cleanup(&img);
        let _img_dir = Dir(img.clone());
        b.receive(1, &[tie(h(base, 0, 1), 1, world, hid, 1)]);
        b.eng.oplog_sync().unwrap();
        // consumer の周期の書き出しを止める: 自分の record の entry は像を撮る書き出しまで disk に届かない (届くと WAL の checkpoint が
        // 進み、 再生の道を通らない)
        let hold = b.eng.hold_consumer();
        let row = b.row(world);
        let gone_slot = b.eng.eid_slot(row);
        // 自分の record (WAL にだけ在り、 履歴の置き場は次の書き出しまで届かない)
        let mine = if own_delete {
            b.eng.delete(row);
            b.eng.oplog_commit();
            let t = b.versions(world).last().unwrap().0;
            delete(enchudb_engine::history::unpack(t), 2, world)
        } else {
            b.eng.tie_to(row, COL, 50u32);
            b.eng.oplog_commit();
            tie(b.eng.cell_hlc(row, hid), 2, world, hid, 50)
        };
        if !own_delete {
            b.receive(1, &[delete(h(base + 20, 0, 1), 1, world)]);
        }
        let fill_recs: Vec<WireRecord> =
            fillers.iter().enumerate().map(|(k, &f)| tie(h(base + 30 + k as u64, 0, 5), 5, f, hid, 200 + k as u64)).collect();
        if remote_fill {
            b.receive(5, &fill_recs);
            let reused = fillers.iter().any(|&f| b.eng.resolve_remote_eid_existing(f).is_some_and(|l| b.eng.eid_slot(l) == gone_slot));
            assert!(reused, "{what}: 前提: 書き手 5 の行が消えた行の場所を使い回した");
        } else {
            fill(&b);
        }
        assert!(b.eng.resolve_remote_eid_existing(world).is_none(), "{what}: 前提: 使い回した (写像が外れた)");
        let captured = Arc::new(std::sync::Mutex::new(false));
        let trail = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        {
            let (live, img) = (path.clone(), img.clone());
            let (captured2, trail2) = (captured.clone(), trail.clone());
            let seen = AtomicU32::new(0);
            write_out_hook::set(Some(Arc::new(move |p: Phase| {
                let name = std::thread::current().name().map(str::to_string).unwrap_or_default();
                if !*captured2.lock().unwrap() {
                    trail2.lock().unwrap().push(format!("{name}:{p:?}"));
                }
                if name == "own-pl-sync" && p == phase && seen.fetch_add(1, Ordering::Relaxed) == 0 {
                    crashsim::capture(std::path::Path::new(&live), std::path::Path::new(&img), Mode::Lost).unwrap();
                    *captured2.lock().unwrap() = true;
                }
            })));
            let e2 = b.eng.clone();
            std::thread::Builder::new().name("own-pl-sync".into()).spawn(move || e2.oplog_sync().unwrap()).unwrap().join().unwrap();
            write_out_hook::set(None);
        }
        assert!(*captured.lock().unwrap(), "{what}: 像を撮れなかった。 段 {:?}", trail.lock().unwrap());
        drop(hold);
        drop(b);
        crashsim::stop();
        let eng = Engine::open_concurrent_with_oplog(&img, CAP).unwrap();
        eng.set_peer_id(2);
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng.clone(), transport.clone());
        let b = Peer { eng, transport, syncer, _dir: Dir(String::new()) };
        // 時刻の順に受けた peer
        let r = small_peer(&format!("own-pl-ref-{i}"), 9, 4, false);
        r.receive(1, &[tie(h(base, 0, 1), 1, world, hid, 1)]);
        r.receive(2, std::slice::from_ref(&mine));
        if !own_delete {
            r.receive(1, &[delete(h(base + 20, 0, 1), 1, world)]);
        }
        r.receive(5, &fill_recs);
        let mut times: Vec<u64> = (0..=40).step_by(2).map(|d| pack(h(base + d, 0, 0))).collect();
        times.push(pack(mine.hlc));
        assert_same_everywhere(&b, &r, world, &times, &[1, 50], &what);
        let want = if own_delete { Some(1) } else { Some(50) };
        let before = pack(mine.hlc) - 1;
        assert_eq!(b.at(world, before).value, Some(1), "{what}: {:?}", b.versions(world));
        assert_eq!(b.at(world, pack(mine.hlc)).value, if own_delete { None } else { want }, "{what}: 自分の record が棚に無い: {:?}", b.versions(world));
    }
}

/// 名前で束ねた後の本体の書き出しが、 消える側の棚 (書き手 3) の外した印も disk に届ける: 束ねは残る側の棚に entry を足し、 消える側の
/// 棚の entry は書き足さずに印だけ変える (外す)。 書き出しが 「変わっていない棚」 と見て飛ばすと、 書き出しの後 (WAL の checkpoint が
/// 束ねを越えた後) の電源断の像で外した印が戻り、 消える側の entry が値の行集合に戻る。 時刻の順に受けた peer と同じ答え。
#[cfg(all(feature = "crashsim", unix))]
#[test]
fn a_fold_survives_power_loss_after_the_write_out() {
    let _one = CRASHSIM.lock().unwrap_or_else(|p| p.into_inner());
    use enchudb_oplog::crashsim::{self, Mode};
    struct Stop;
    impl Drop for Stop {
        fn drop(&mut self) {
            crashsim::stop();
        }
    }
    let w1 = enchudb_oplog::make_eid(1, 0);
    let w3 = enchudb_oplog::make_eid(3, 0);
    let base = now_ms() + 300_000;
    let p = |t: u64| pack(h(t, 0, 0));
    let mk = |eng: &Engine| {
        let note = eng.himo_id(COL).unwrap() as u16;
        let key = eng.himo_id("notes.key").unwrap() as u16;
        (
            vec![tie(h(base, 0, 1), 1, w1, key, 7), tie(h(base + 10, 0, 1), 1, w1, note, 1)],
            vec![tie(h(base + 20, 0, 3), 3, w3, note, 2)],
            vec![tie(h(base + 30, 0, 3), 3, w3, key, 7), tie(h(base + 40, 0, 3), 3, w3, note, 4)],
        )
    };
    let r = small_peer("fold-pl-ref", 9, 64, true);
    let (a, c1, c2) = mk(&r.eng);
    r.receive(1, &a);
    r.receive(3, &c1);
    r.receive(3, &c2);
    crashsim::start();
    let _stop = Stop;
    let b = small_peer("fold-pl", 2, 64, true);
    let path = b._dir.0.clone();
    let img = format!("{path}-img");
    cleanup(&img);
    let _img_dir = Dir(img.clone());
    let (a, c1, c2) = mk(&b.eng);
    b.receive(1, &a);
    b.receive(3, &c1);
    b.eng.oplog_sync().unwrap();
    {
        let _hold = b.eng.hold_consumer();
        b.receive(3, &c2);
        assert_eq!(b.row(w1), b.row(w3), "前提: 名前で束ねた");
        b.eng.oplog_sync().unwrap();
        // 書き出しの後 (checkpoint は束ねを越えた) の電源断
        crashsim::capture(std::path::Path::new(&path), std::path::Path::new(&img), Mode::Lost).unwrap();
    }
    drop(b);
    crashsim::stop();
    let eng = Engine::open_concurrent_with_oplog(&img, CAP).unwrap();
    eng.set_peer_id(2);
    let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let syncer = Syncer::new(eng.clone(), transport.clone());
    let b = Peer { eng, transport, syncer, _dir: Dir(String::new()) };
    let times: Vec<u64> = (0..=50).step_by(5).map(|d| p(base + d)).collect();
    assert_same_everywhere(&b, &r, w1, &times, &[1, 2, 4], "束ねの書き出しの後の電源断");
}

/// 試作 (世界番号の棚): 書き手が自分の場所を使い回した行 (書き手の番号の世代違い = 書き手の棚の同じ場所の住人)。 書き手 1 が前の
/// 世代の行 `old` を作って (t0) 消し (t20)、 同じ場所の次の世代の行 `new` を作って書く (t30, t40)。 書き手 3 は削除を知らずに `old` へ
/// t10 に書く (削除より前)。 どの届く順でも、 t10 は `old` の鎖に入り、 `new` の答えは変わらない。
#[test]
fn a_late_write_to_a_writers_previous_generation_stays_in_its_row() {
    let old = enchudb_oplog::make_eid(1, 5);
    let new = enchudb_oplog::make_eid(1, (1 << 24) | 5);
    let base = now_ms() + 60_000;
    let mk = |eng: &Engine| {
        let note = eng.himo_id(COL).unwrap() as u16;
        vec![
            vec![
                vec![tie(h(base, 0, 1), 1, old, note, 1)],
                vec![delete(h(base + 20, 0, 1), 1, old)],
                vec![tie(h(base + 30, 0, 1), 1, new, note, 2)],
                vec![tie(h(base + 40, 0, 1), 1, new, note, 4)],
            ],
            vec![vec![tie(h(base + 10, 0, 3), 3, old, note, 7)]],
        ]
    };
    let r = small_peer("wgen-ref", 9, 8, false);
    let recs = mk(&r.eng);
    for k in [0, 1] {
        for c in &recs[k] {
            r.receive(c[0].author_peer, c);
        }
    }
    let times: Vec<u64> = (0..=50).step_by(5).map(|d| pack(h(base + d, 0, 0))).collect();
    for (n, m) in merges(&[4, 1]).into_iter().enumerate() {
        let b = small_peer(&format!("wgen-{n}"), 2, 8, false);
        let recs = mk(&b.eng);
        let mut next = [0usize; 2];
        for &k in &m {
            let c = &recs[k][next[k]];
            next[k] += 1;
            b.receive(c[0].author_peer, c);
        }
        assert_same_everywhere(&b, &r, old, &times, &[1, 7], &format!("old {m:?}"));
        assert_same_everywhere(&b, &r, new, &times, &[2, 4], &format!("new {m:?}"));
        assert_eq!(b.versions(old).len(), 3, "old {m:?}: {:?}", b.versions(old));
    }
}

/// 書き手の場所の bit が 24 を越える書き手 (書き手の `max_entities` > 2^24): 下の 24 bit が同じで上の bit だけ違う 2 つの生きている行
/// (書き手の別の場所) と、 番号の 32 bit の端の行。 棚の場所は書き手の番号の 32 bit 全部なので、 互いの履歴・行集合に混ざらない。
/// どの届く順でも、 時刻の順に受けた peer と同じ答え。
#[test]
fn rows_whose_writer_slots_exceed_24_bits_stay_apart() {
    let lo = enchudb_oplog::make_eid(1, 5);
    let hi = enchudb_oplog::make_eid(1, (1 << 24) | 5);
    let top = enchudb_oplog::make_eid(1, u32::MAX);
    let base = now_ms() + 60_000;
    let mk = |eng: &Engine| {
        let note = eng.himo_id(COL).unwrap() as u16;
        vec![
            vec![
                vec![tie(h(base, 0, 1), 1, lo, note, 1)],
                vec![tie(h(base + 10, 0, 1), 1, hi, note, 2)],
                vec![tie(h(base + 20, 0, 1), 1, lo, note, 3), tie(h(base + 21, 0, 1), 1, top, note, 6)],
                vec![delete(h(base + 30, 0, 1), 1, hi)],
            ],
            vec![vec![tie(h(base + 15, 0, 3), 3, hi, note, 4)], vec![tie(h(base + 25, 0, 3), 3, lo, note, 5)]],
        ]
    };
    let r = small_peer("wide-ref", 9, 8, false);
    let recs = mk(&r.eng);
    let mut all: Vec<&Vec<WireRecord>> = recs.iter().flatten().collect();
    all.sort_by_key(|c| c[0].hlc);
    for c in all {
        r.receive(c[0].author_peer, c);
    }
    assert_eq!(r.at(lo, pack(h(base + 22, 0, 0))).value, Some(3));
    assert_eq!(r.at(hi, pack(h(base + 22, 0, 0))).value, Some(4));
    assert_eq!(r.at(top, pack(h(base + 22, 0, 0))).value, Some(6));
    let times: Vec<u64> = (0..=40).step_by(5).map(|d| pack(h(base + d, 0, 0))).collect();
    for (n, m) in merges(&[4, 2]).into_iter().enumerate() {
        let b = small_peer(&format!("wide-{n}"), 2, 8, false);
        let recs = mk(&b.eng);
        let mut next = [0usize; 2];
        for &k in &m {
            let c = &recs[k][next[k]];
            next[k] += 1;
            b.receive(c[0].author_peer, c);
        }
        assert_same_everywhere(&b, &r, lo, &times, &[1, 3, 5], &format!("lo {m:?}"));
        assert_same_everywhere(&b, &r, hi, &times, &[2, 4], &format!("hi {m:?}"));
        assert_same_everywhere(&b, &r, top, &times, &[6], &format!("top {m:?}"));
    }
}

/// 他の peer の行を受けた後に履歴を宣言する (写像の配列の鏡は宣言の時に今の写像を写す): 宣言の時の値が棚に入り、 この DB の番号で
/// 時点の値・行集合を引ける。 その後の書き込みも。
#[test]
fn a_declaration_after_rows_arrived_reads_them_by_the_local_number() {
    let path = tmp_path("decl-after");
    cleanup(&path);
    let mut e = Engine::create_with_capacity(&path, 4096).unwrap();
    e.define_table("notes", 16).unwrap();
    e.define_himo_in("notes", "note", ValueType::Number, 0).unwrap();
    e.enable_sync_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(e, CAP).unwrap();
    eng.set_peer_id(2);
    let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let syncer = Syncer::new(eng.clone(), transport.clone());
    let b = Peer { eng, transport, syncer, _dir: Dir(path) };
    let hid = b.eng.himo_id(COL).unwrap() as u16;
    let now = now_ms();
    let (x, y) = (enchudb_oplog::make_eid(1, 0), enchudb_oplog::make_eid(1, 1));
    b.receive(1, &[tie(h(now - 500, 0, 1), 1, x, hid, 3), tie(h(now - 400, 0, 1), 1, y, hid, 4)]);
    assert_eq!(b.eng.declare_history(COL), Ok(true));
    let later = now + 5_000;
    b.receive(1, &[tie(h(later, 0, 1), 1, y, hid, 5)]);
    let rx = b.eng.resolve_remote_eid_existing(x).expect("行 x");
    let ry = b.eng.resolve_remote_eid_existing(y).expect("行 y");
    let t = pack(h(later - 1, 0, 0));
    assert_eq!(b.eng.value_at(rx, COL, t).unwrap().value, Some(3), "宣言の時の値");
    assert_eq!(b.eng.value_at(ry, COL, t).unwrap().value, Some(4));
    assert_eq!(b.eng.value_at(ry, COL, pack(h(later + 1, 0, 0))).unwrap().value, Some(5));
    assert_eq!(b.eng.pull_at(COL, 3, t).unwrap(), vec![rx], "行集合はこの DB の番号");
    assert_eq!(b.eng.pull_at(COL, 5, pack(h(later + 1, 0, 0))).unwrap(), vec![ry]);
}

/// 4 周目 (レビュー 1): 書き手の peer が 64 を越える DB。 棚の数に上限は無い (前は 65 人目の棚を一覧に足せず、 その行の履歴が黙って
/// 抜け、 次から書き手で開けなかった)。 `COLHIST_PEERS` 人 (既定 70) の書き手から 1 行ずつ受け、 きれいに閉じて開き直し、 全部の行の
/// 履歴が読める。
#[test]
fn more_than_64_writers_stay_readable_after_reopen() {
    let n: u32 = std::env::var("COLHIST_PEERS").ok().and_then(|x| x.parse().ok()).unwrap_or(70);
    assert!(n <= 900, "表の枠 (1000) に収まる数");
    let base = now_ms() + 60_000;
    let authors: Vec<PeerId> = (0..n).map(|k| 10 + k).collect();
    let b = Peer::new("many-writers", 2);
    let hid = b.hid();
    for &a in &authors {
        b.receive(a, &[tie(h(base + u64::from(a), 0, a), a, enchudb_oplog::make_eid(a, 0), hid, u64::from(a))]);
    }
    let want = |a: PeerId| vec![(pack(h(base + u64::from(a), 0, a)), Some(u64::from(a)), false)];
    let bad: Vec<PeerId> = authors.iter().copied().filter(|&a| b.versions(enchudb_oplog::make_eid(a, 0)) != want(a)).collect();
    assert!(bad.is_empty(), "受けた直後に履歴の読めない書き手: {bad:?}");
    b.eng.oplog_sync().unwrap();
    let path = b._dir.0.clone();
    std::mem::forget(b._dir);
    drop(b.syncer);
    drop(b.eng);
    let b = Peer::open(path, 2);
    let bad: Vec<PeerId> = authors.iter().copied().filter(|&a| b.versions(enchudb_oplog::make_eid(a, 0)) != want(a)).collect();
    assert!(bad.is_empty(), "開き直した後に履歴の読めない書き手: {bad:?}");
}

/// 4 周目 (レビュー 2、 #1093): 削除 (t82) より後の時刻の書き込み (t123) が先に届き、 値の行集合を引いて (`pull_at`: 繋ぎを追いつかせる)
/// から削除が届き、 削除の entry を繋ぐ前に process が落ちる。 開く時の繋ぎ直しも削除優先 (削除より後の書き込みを外す) で繋ぎ、 時刻の
/// 順に受けた peer と同じ [t78 値 3, t82 削除]。 前は繋ぎ直しが t123 を鎖に残し、 突き合わせが 「遅くとも」 の削除を足した (棚の形では
/// 本体の列の時計で足して、 未来の時刻の棚の entry の前に入り、 行の履歴が空になった)。
#[test]
fn a_late_delete_after_pull_at_survives_a_crash() {
    let w = enchudb_oplog::make_eid(3, 0);
    if let Ok(path) = std::env::var("COLHIST_LATE_DEL_CHILD") {
        let base: u64 = std::env::var("COLHIST_LATE_DEL_BASE").unwrap().parse().unwrap();
        let variant = std::env::var("COLHIST_LATE_DEL_VARIANT").unwrap();
        let has = |k: &str| variant.split('+').any(|x| x == k);
        let b = small_peer_at(path, 2, 8, false);
        let hid = b.hid();
        b.receive(3, &[tie(h(base + 78, 0, 3), 3, w, hid, 3), tie(h(base + 123, 0, 3), 3, w, hid, 4)]);
        let _ = b.eng.pull_at(COL, 9, u64::MAX >> 1);
        if has("fill") {
            for i in 0..16u32 {
                let Ok(r) = b.eng.entity_in("notes") else { break };
                b.eng.tie_to(r, COL, 100 + i % 5);
                b.eng.oplog_commit();
            }
        }
        b.receive(5, &[delete(h(base + 82, 0, 5), 5, w)]);
        if has("nosync") {
            b.eng.oplog_commit();
            std::thread::sleep(std::time::Duration::from_millis(50));
        } else {
            b.eng.oplog_sync().unwrap();
        }
        std::process::abort();
    }
    let p = |d: u64, base: u64| pack(h(base + d, 0, 0));
    for variant in ["pull", "pull+fill", "pull+nosync", "pull+fill+nosync"] {
        let base = now_ms() + 600_000;
        let path = tmp_path("late-del-crash");
        let st = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_late_delete_after_pull_at_survives_a_crash", "--nocapture", "--test-threads", "1"])
            .env("COLHIST_LATE_DEL_CHILD", &path)
            .env("COLHIST_LATE_DEL_BASE", base.to_string())
            .env("COLHIST_LATE_DEL_VARIANT", variant)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(!st.success(), "前提: 子が落ちた ({variant})");
        let b = Peer::open(path, 2);
        let want = vec![(pack(h(base + 78, 0, 3)), Some(3), false), (pack(h(base + 82, 0, 5)), None, true)];
        assert_eq!(b.versions(w), want, "{variant}: 落ちた後の版の並び");
        assert_eq!(b.at(w, p(80, base)).value, Some(3), "{variant}: 削除より前の値");
        assert_eq!(b.at(w, p(130, base)).value, None, "{variant}: 削除より後 (外した書き込みの後) の値");
    }
}

/// 棚 (`hist/lane-00000001/`) の entry の file の header を 0 にする (`garbage` なら 0 でない壊れた中身)。
fn tear_shelf_header(path: &str, garbage: bool) {
    let dir = std::path::Path::new(path).join("hist").join("lane-00000001").join("hist");
    for e in std::fs::read_dir(&dir).unwrap().filter_map(|e| e.ok()) {
        let name = e.file_name().to_string_lossy().to_string();
        // entry の file (`NNNN.seg`)。 heads の file (`NNNN.head.seg`) は触らない
        if name.ends_with(".seg") && !name.ends_with(".head.seg") {
            let mut bytes = std::fs::read(e.path()).unwrap();
            let n = bytes.len().min(4096);
            bytes[..n].fill(if garbage { 0x5a } else { 0 });
            std::fs::write(e.path(), bytes).unwrap();
        }
    }
}

/// 4 周目 (レビュー 3): 書き手の棚の entry の file の header が disk に届いていない (0 の) 像を開く。 その棚だけ header を本体の列から
/// 作り直して entry から繋ぎ直し、 本体 (自分の行)・他の棚・その棚の行の履歴が読める。 前は列の履歴が全部 `Unavailable` になった。
#[test]
fn a_shelf_whose_header_never_reached_disk_is_rebuilt() {
    let w1 = enchudb_oplog::make_eid(1, 0);
    let w3 = enchudb_oplog::make_eid(3, 0);
    let base = now_ms() + 60_000;
    let b = Peer::new("torn-shelf", 2);
    let hid = b.hid();
    let own = b.eng.entity_in("notes").unwrap();
    b.eng.tie_to(own, COL, 100u32);
    b.eng.oplog_commit();
    b.receive(1, &[tie(h(base, 0, 1), 1, w1, hid, 1)]);
    b.receive(3, &[tie(h(base + 5, 0, 3), 3, w3, hid, 5)]);
    b.eng.oplog_sync().unwrap();
    let path = b._dir.0.clone();
    std::mem::forget(b._dir);
    drop(b.syncer);
    drop(b.eng);
    tear_shelf_header(&path, false);
    let b = Peer::open(path, 2);
    assert_eq!(b.eng.history(own, COL).map(|h| h.len()), Ok(1), "自分の行");
    assert_eq!(b.versions(w3), vec![(pack(h(base + 5, 0, 3)), Some(5), false)], "他の棚の行");
    assert_eq!(b.versions(w1), vec![(pack(h(base, 0, 1)), Some(1), false)], "header を作り直した棚の行");
    b.receive(1, &[tie(h(base + 20, 0, 1), 1, w1, hid, 2)]);
    assert_eq!(b.versions(w1).len(), 2, "作り直した棚に後の受信が入る");
}

/// header が 0 でなく壊れた棚 (自分の書いた順の電源断では作られない像 = disk の壊れ) は作り直さない: 列の履歴は `Unavailable` (前と
/// 同じ。 戻し方は `drop_history` → 宣言し直し)。 作り直す (黙って entry を信じる) 形にすると落ちる。
#[test]
fn a_shelf_with_a_damaged_header_is_not_rebuilt() {
    let w1 = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 60_000;
    let b = Peer::new("damaged-shelf", 2);
    let hid = b.hid();
    b.receive(1, &[tie(h(base, 0, 1), 1, w1, hid, 1)]);
    b.eng.oplog_sync().unwrap();
    let path = b._dir.0.clone();
    std::mem::forget(b._dir);
    drop(b.syncer);
    drop(b.eng);
    tear_shelf_header(&path, true);
    let b = Peer::open(path, 2);
    assert!(b.eng.history(b.row(w1), COL).is_err(), "壊れた header の棚を作り直した");
}

/// 4 周目 (レビュー 3): 新しい書き手の棚を作る受信の途中の電源断の像 (棚の file の書き出しごとに撮る) を開く。 どの像でも列の履歴が
/// 読め (自分の行・その後に届け直した書き手の行)、 書き手で開ける。 棚は一時の名前で作って header を届けてから棚の名前にする。
#[cfg(all(feature = "crashsim", unix))]
#[test]
fn a_shelf_being_made_survives_power_loss() {
    let _one = CRASHSIM.lock().unwrap_or_else(|p| p.into_inner());
    use enchudb_oplog::crashsim::{self, Copied, Mode};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    struct Stop;
    impl Drop for Stop {
        fn drop(&mut self) {
            crashsim::set_after_copy_hook(None);
            crashsim::stop();
        }
    }
    let w1 = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 60_000;
    crashsim::start();
    let _stop = Stop;
    let b = Peer::new("shelf-make-pl", 2);
    let hid = b.hid();
    let own = b.eng.entity_in("notes").unwrap();
    b.eng.tie_to(own, COL, 100u32);
    b.eng.oplog_sync().unwrap();
    let path = b._dir.0.clone();
    let on = Arc::new(AtomicBool::new(false));
    let k = Arc::new(AtomicUsize::new(0));
    {
        let (on, k, path) = (on.clone(), k.clone(), path.clone());
        crashsim::set_after_copy_hook(Some(Arc::new(move |what| {
            // hook は process に 1 つ (並んだ他の試験の書き出しでも呼ばれる)。 一時の dir の rename と重なって撮れなかった像は捨てる
            if what == Copied::Segment && on.load(Ordering::Acquire) {
                let i = k.fetch_add(1, Ordering::AcqRel);
                let img = format!("{path}-img{i}");
                cleanup(&img);
                if crashsim::capture(std::path::Path::new(&path), std::path::Path::new(&img), Mode::Lost).is_err() {
                    cleanup(&img);
                }
            }
        })));
    }
    {
        let _hold = b.eng.hold_consumer();
        on.store(true, Ordering::Release);
        b.receive(1, &[tie(h(base, 0, 1), 1, w1, hid, 1)]);
        on.store(false, Ordering::Release);
    }
    crashsim::set_after_copy_hook(None);
    let n = k.load(Ordering::Acquire);
    assert!(n > 0, "前提: 棚を作る間に書き出しがあった");
    drop(b);
    crashsim::stop();
    for i in 0..n {
        let img = format!("{path}-img{i}");
        if !std::path::Path::new(&img).exists() {
            continue;
        }
        let _d = Dir(img.clone());
        let b = Peer::open(img.clone(), 2);
        assert_eq!(b.eng.history(own, COL).map(|h| h.len()), Ok(1), "像 {i}: 自分の行の履歴");
        // 届いていなかった受信は届け直す (この peer の cursor は新しい)
        b.receive(1, &[tie(h(base, 0, 1), 1, w1, hid, 1)]);
        assert_eq!(b.versions(w1), vec![(pack(h(base, 0, 1)), Some(1), false)], "像 {i}: 書き手 1 の行");
        let lanes: Vec<String> = std::fs::read_dir(std::path::Path::new(&img).join("hist")).unwrap().filter_map(|e| e.ok()).map(|e| e.file_name().to_string_lossy().to_string()).filter(|n| n.ends_with(".new")).collect();
        assert!(lanes.is_empty(), "像 {i}: 作る途中の一時の dir が残った: {lanes:?}");
    }
}
