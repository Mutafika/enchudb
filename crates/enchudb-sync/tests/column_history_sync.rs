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
    // 並んだ試験が同じ tag を同じ時刻に取ることがある (Mac の時計は µs 刻み)
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("/tmp/enchudb-colhist-sync-{tag}-{}-{nanos}-{n}", std::process::id())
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
                assert_eq!(peer.eng.count_at(COL, v, p(base + d)).unwrap(), got);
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

/// #1138: 受けた書き込みで cell は変わったのに履歴に足せなかった (空き不足) 受け手は、 きれいに閉じて開き直した時に揃える。 揃えた後は、
/// 今の時点の答えが抜けなかった受け手と同じ。 配り直しと、 負ける書き込み (勝った書き込みと同じ (wall, logical) の物も) が後から届いても
/// 割れない。
#[test]
fn a_received_change_missing_from_the_history_is_settled_at_the_next_open() {
    let create = |path: String, id: PeerId| {
        cleanup(&path);
        let mut e = Engine::create_with_cell_version(&path, 65_536).unwrap();
        e.define_table("notes", 1000).unwrap();
        e.define_himo_in("notes", "note", ValueType::Number, 0).unwrap();
        e.enable_sync_tables().unwrap();
        let eng = Engine::concurrentize_with_oplog(e, CAP).unwrap();
        eng.set_peer_id(id);
        assert_eq!(eng.declare_history_with_sections(COL, 4), Ok(true)); // 区間は 16 件
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng.clone(), transport.clone());
        Peer { eng, transport, syncer, _dir: Dir(path) }
    };
    let path = tmp_path("gap");
    let (b, c) = (create(path.clone(), 8), create(tmp_path("gap-ref"), 9));
    let hid = b.hid();
    let base = now_ms() + 5_000;
    let p = |d: u64| pack(h(base + d, 0, 0));
    let worlds = [0, 1, 2, 3].map(|i| enchudb_oplog::make_eid(3, i));
    let [set, cleared, deleted, tied] = worlds;
    let mut first: Vec<_> = worlds.iter().map(|&w| tie(h(base, 0, 3), 3, w, hid, 1)).collect();
    first.extend((1..=11).map(|i| tie(h(base + i, 0, 3), 3, set, hid, i + 1)));
    let last = [
        tie(h(base + 20, 0, 3), 3, set, hid, 40),
        untie(h(base + 21, 0, 3), 3, cleared, hid),
        delete(h(base + 22, 0, 3), 3, deleted),
        tie(h(base + 23, 0, 3), 3, set, hid, 41),
        tie(h(base + 24, 0, 3), 3, tied, hid, 51), // 履歴に入った 50 と同じ (wall, logical)
    ];
    // 次の区間の file 名の所に directory を置くと、 17 件目から足せない
    let block = std::path::Path::new(&path).join(format!("hist/{hid:04}.000001.sec"));
    std::fs::create_dir(&block).unwrap();
    for peer in [&b, &c] {
        peer.receive(3, &first);
        peer.receive(2, &[tie(h(base + 24, 0, 2), 2, tied, hid, 50)]);
        peer.receive(3, &last);
        assert_eq!(peer.eng.get(peer.row(set), COL), Some(41));
    }
    assert_eq!(b.versions(set).len(), 12, "前提: 本当に抜けた");
    assert_eq!(c.versions(set).len(), 14);
    assert_ne!(b.eng.history_gap(COL).unwrap().0, 0);
    assert_eq!(c.eng.history_gap(COL).unwrap(), (0, None));
    std::fs::remove_dir(&block).unwrap();
    // きれいに閉じて開き直す
    let mut dirs = Vec::new();
    let mut reopen = |b: Peer| {
        let Peer { eng, syncer, transport, _dir } = b;
        drop((syncer, transport, eng));
        dirs.push(_dir);
        Peer::open(path.clone(), 8)
    };
    let settled = |b: &Peer, what: &str| {
        for (w, want) in [(set, Some(41)), (cleared, None), (deleted, None), (tied, Some(51))] {
            for peer in [b, &c] {
                assert_eq!(peer.eng.get(peer.row(w), COL), want, "{what}: {w:#x} の今の値");
                for t in [p(24), u64::MAX] {
                    assert_eq!(peer.at(w, t).value, want, "{what}: {w:#x} の時点 {t}: {:?}", peer.versions(w));
                }
                for v in [1, 12, 15, 40, 41, 50, 51] {
                    let has = peer.eng.pull_at(COL, v, u64::MAX).unwrap().contains(&peer.row(w));
                    assert_eq!(has, want == Some(v), "{what}: {w:#x} 値 {v}");
                }
            }
        }
    };
    let b = reopen(b);
    settled(&b, "揃えた後");
    assert_eq!(b.eng.history_gap(COL).unwrap().0, 0);
    let b = reopen(b); // 揃えた版の順は、 もう一度開いても変わらない
    settled(&b, "もう一度開いた後");
    // 抜けていた間の答えは入らなかった版 (40) を含まず、 「不確か」 の印が立つ
    assert_eq!((b.at(set, p(20)).value, b.at(set, p(20)).uncertain), (Some(12), true));
    // 同じ record が配り直されれば、 入らなかった版も戻る
    b.receive(3, &last);
    settled(&b, "配り直し");
    assert_eq!(b.at(set, p(20)).value, Some(40));
    // 負ける書き込み: 抜けていた間の時刻と、 勝った書き込みと同じ (wall, logical) (順は peer: 1 < 3)
    let losers = [(cleared, 21), (set, 22), (deleted, 22), (set, 23), (tied, 24)];
    for peer in [&b, &c] {
        peer.receive(1, &losers.map(|(w, d)| tie(h(base + d, 0, 1), 1, w, hid, 15)));
        assert_eq!(peer.at(set, p(22)).value, Some(15), "前提: 負けた書き込みも履歴に入る");
    }
    settled(&b, "負けた書き込み");
    let b = reopen(b);
    settled(&b, "負けた書き込みの後に開き直し");
    // 勝つ書き込み: 揃えた版と同じ (wall, logical) で、 peer が大きい (5 > 3)
    for peer in [&b, &c] {
        peer.receive(5, &[(set, 23, 60), (cleared, 21, 61), (tied, 24, 62)].map(|(w, d, v)| tie(h(base + d, 0, 5), 5, w, hid, v)));
        for (w, v) in [(set, 60), (cleared, 61), (tied, 62)] {
            assert_eq!(peer.eng.get(peer.row(w), COL), Some(v));
            assert_eq!(peer.at(w, u64::MAX).value, Some(v), "勝った書き込み: {w:#x}: {:?}", peer.versions(w));
            assert!(peer.eng.pull_at(COL, v, u64::MAX).unwrap().contains(&peer.row(w)));
        }
    }
    drop(b);
}

/// 取り直した state の `as_of` が今の始まりより後なら、そこまで進める。
#[test]
fn a_bootstrap_restarts_the_history_at_its_as_of() {
    let a = Peer::new("boot-a", 1);
    let b = Peer::new("boot-b", 2);
    // 宣言は ms の末尾。速い環境では送る側がその ms の途中にいるので、先へ進む場合を明示する。
    let mark = b.eng.history_starts_at(COL).unwrap();
    a.eng.oplog().unwrap().observe_hlc(enchudb_engine::history::unpack(mark + 1));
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

/// 書き手の時刻が受け手の始まりより前なら、確定した時点を変えない。
#[test]
fn bootstrap_before_the_current_horizon_preserves_it() {
    let a = Peer::new("boot-a-old", 1);
    let b = Peer::new("boot-b-ahead", 2);
    b.eng.history_restart_at(Hlc { wall: now_ms() + 60_000, logical: 0, peer: 0 });
    let before = b.eng.history_starts_at(COL).unwrap();
    a.syncer.serve_state();
    let e = a.eng.entity_in("notes").unwrap();
    a.eng.tie_to(e, COL, 5u32);
    a.eng.oplog_commit();
    a.eng.oplog_sync().unwrap();
    let sb = Syncer::new(b.eng.clone(), a.transport.clone());
    let out = sb.bootstrap_pull(1).unwrap();
    assert!(pack(out.as_of) < before);
    assert_eq!(b.eng.history_starts_at(COL).unwrap(), before);
    let row = b.row(e);
    assert_eq!(b.eng.get(row, COL), Some(5));
    assert_eq!(b.eng.value_at(row, COL, before).unwrap().value, None);
    let versions = b.eng.history(row, COL).unwrap();
    assert_eq!(versions.len(), 1);
    assert!(versions[0].observed);
    assert_eq!(versions[0].time, before + 1);
    assert_eq!(b.eng.value_at(row, COL, before + 1).unwrap().value, Some(5));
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
            assert_eq!(a.eng.count_at(COL, v, t).unwrap(), pa.len());
            assert_eq!(b.eng.count_at(COL, v, t).unwrap(), pb.len());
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
    // 子は親の検証が終わってから履歴を宣言する。両方が同じ時刻を読めるよう余裕を取る。
    let base: u64 = std::env::var("COLHIST_DT_BASE").ok().and_then(|b| b.parse().ok()).unwrap_or_else(|| now_ms() + 60_000);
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
        assert!(std::fs::metadata(format!("{path}/hist/dels.log")).is_ok_and(|m| m.len() == 64), "前提: 2 つの削除を書いた");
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
    let path = b._dir.0.clone();
    let log = || std::fs::metadata(format!("{path}/hist/dels.log")).map(|m| m.len()).unwrap_or(0);
    b.receive(1, &[tie(h(base, 0, 1), 1, world, plain, 9), delete(h(base + 20, 0, 1), 1, world)]);
    b.receive(5, &[delete(h(base + 40, 0, 5), 5, world)]);
    assert_eq!(log(), 64);
    // 線が一番古い削除を越え、 一番新しい削除の前: 残る
    b.eng.set_history_received_line(h(base + 30, 0, 0));
    assert_eq!(log(), 64, "一番新しい削除の前で忘れた");
    b.receive(3, &[tie(h(base + 35, 0, 3), 3, world, note, 4)]);
    assert!(b.eng.history(b.row(world), COL).unwrap().is_empty(), "一番古い削除より後の書き込みが入った: {:?}", b.versions(world));
    // 越えた: 忘れる
    b.eng.set_history_received_line(h(base + 45, 0, 0));
    assert_eq!(log(), 0, "線が一番新しい削除を越えても忘れない");
    // その後の新しい削除と、 線より後・新しい削除より前の書き込み
    b.receive(7, &[delete(h(base + 60, 0, 7), 7, world)]);
    assert_eq!(log(), 64, "新しい削除と前の削除の版数を書く");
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
    // 子は親の検証が終わってから履歴を宣言する。両方が同じ時刻を読めるよう余裕を取る。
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
        // 全受信側の履歴の宣言を終えてから共通の時刻を決める。DB の作成時間に依存させない。
        let cases: Vec<_> = merges(&[2, 2]).into_iter().enumerate()
            .map(|(n, order)| (order, small_peer(&format!("bind-{note_first}-{n}"), 2, 64, true)))
            .collect();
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
        for (m, b) in cases {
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

/// 場所を使い回した後の本体の書き出しの途中で電源が落ちた像 (page cache を失う) を開き、 削除より前の遅れた書き込みを受ける: 消えた
/// 行の鎖に入る (時刻の順に受けた peer と同じ答え)。 前は `hist/gone.log` を本体の書き出しの最後 (履歴の置き場と一緒) まで書き出さず、
/// 使い回し (gen.seg / prev.seg / entities / tomb.seg) だけが届いた像で件を失った。 使い回しは書き出しの前と、 書き出しの途中
/// (`prev.seg` の段の後) の 2 つ。 像は表を書き出す前の段と本体の書き出しの途中。 表を書き出す前の
/// 像では、 WAL の再生が使い回しをやり直す所 (`redo_reuse_eviction`) で表の件を戻す。
#[cfg(all(feature = "crashsim", unix))]
#[test]
fn a_late_write_after_a_reuse_survives_power_loss() {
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
        assert!(std::path::Path::new(&img).exists(), "{what}: 像を撮れなかった");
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

/// 電源断で長さだけ届き、末尾の 2 件が 0 でも DB を開いて履歴を使い続けられる。
#[test]
fn open_with_two_unwritten_history_records() {
    let Peer { eng, transport, syncer, _dir: dir } = Peer::new("torn-logs", 2);
    eng.oplog_sync().unwrap();
    drop((syncer, transport, eng));
    for name in ["gone.log", "dels.log"] {
        std::fs::write(format!("{}/hist/{name}", dir.0), [0u8; 64]).unwrap();
    }
    let eng = Engine::open_concurrent_with_oplog(&dir.0, CAP).unwrap();
    assert!(eng.history_declarations().iter().any(|c| c == COL));
    eng.oplog_sync().unwrap();
    drop(eng);
    for name in ["gone.log", "dels.log"] {
        assert_eq!(std::fs::metadata(format!("{}/hist/{name}", dir.0)).unwrap().len(), 0);
    }
}

/// 2 件目の削除が途中で切れた全パターン。最新の削除は本体にあるが、古い方はログにしかない。
/// 復旧の同期と再起動を挟んでも、最初の削除の前の書き込みだけが履歴に入る。
#[test]
fn valid_first_delete_survives_repair_and_another_reopen() {
    let base = now_ms() + 300_000;
    let world = enchudb_oplog::make_eid(1, 0);
    for len in (32..=64).rev() {
        let b = small_peer("dt-prefix", 2, 4, false);
        let note = b.hid();
        let plain = b.eng.himo_id("notes.plain").unwrap() as u16;
        b.receive(
            1,
            &[
                tie(h(base, 0, 1), 1, world, plain, 9),
                delete(h(base + 20, 0, 1), 1, world),
            ],
        );
        b.receive(5, &[delete(h(base + 40, 0, 5), 5, world)]);
        b.eng.oplog_sync().unwrap();
        let Peer {
            eng,
            transport,
            syncer,
            _dir: dir,
        } = b;
        drop((syncer, transport, eng));
        let log = format!("{}/hist/dels.log", dir.0);
        let original = std::fs::read(&log).unwrap();
        assert_eq!(original.len(), 64);
        assert_eq!(
            u64::from_le_bytes(original[16..24].try_into().unwrap()),
            base + 20
        );
        std::fs::write(&log, &original[..len]).unwrap();
        let eng = Engine::open_concurrent_with_oplog(&dir.0, CAP).unwrap();
        eng.oplog_sync().unwrap();
        drop(eng);
        let restored = std::fs::metadata(&log).unwrap().len();
        let b = Peer::open(dir.0.clone(), 2);
        b.receive(
            3,
            &[
                tie(h(base + 10, 0, 3), 3, world, note, 2),
                tie(h(base + 30, 0, 3), 3, world, note, 4),
            ],
        );
        assert_eq!(b.at(world, pack(h(base + 15, 0, 0))).value, Some(2));
        let v = b.at(world, pack(h(base + 35, 0, 0))).value;
        assert_eq!(restored, (len / 32 * 32) as u64, "復旧前の長さ {len}");
        assert_eq!(v, None, "log {len} -> {restored}");
    }
}

// ─── Leaf の列 ───

const BODY: &str = "notes.memo";

/// Leaf の列に履歴を宣言した受け手 (peer 2)。 `slots` = 表 `notes` の枠、 `full` なら残りの枠を別の表に渡して足せなくする。
fn leaf_peer(path: &str, slots: u32, full: bool) -> Arc<Engine> {
    let mut e = Engine::create_with_capacity(path, 4096).unwrap();
    e.define_table("notes", slots).unwrap();
    e.define_himo_in("notes", "memo", ValueType::Leaf, 0).unwrap();
    e.enable_sync_tables().unwrap();
    let rest = e.remaining_eid_capacity();
    if full && rest > 0 {
        e.define_table("pad", rest).unwrap();
    }
    let eng = Engine::concurrentize_with_oplog(e, CAP).unwrap();
    eng.set_peer_id(2);
    eng.declare_history(BODY).unwrap();
    eng
}

fn tie_leaf(at: Hlc, world: EntityId, bytes: &[u8]) -> WireRecord {
    WireRecord::unsigned(at, at.peer, DecodedOp::TieLeaf {
        eid: world,
        himo_name: BODY.into(),
        himo_kind: ValueType::Leaf as u8,
        bytes: bytes.to_vec(),
    })
}

/// 行 `row` の本文の版 (古い順、 `None` = 消えた)。
fn bodies(eng: &Engine, row: EntityId) -> Vec<Option<String>> {
    let hid = eng.himo_id(BODY).unwrap() as u16;
    eng.history(row, BODY)
        .unwrap()
        .into_iter()
        .map(|c| c.value.map(|k| String::from_utf8(eng.history_leaf_bytes(hid, k).unwrap()).unwrap()))
        .collect()
}

fn some(s: &str) -> Option<String> {
    Some(s.into())
}

/// #1120: 消えた他の peer の行の場所を使い回し、 表に空きが無い (写像を作り直せない) 所へ、 削除より前の Leaf が届く。 数の列と同じく
/// 消えた行の履歴に入る。 削除より後の本文は入らず、 場所の今の行は変わらない。
#[test]
fn a_delayed_leaf_reaches_the_deleted_row_when_the_table_is_full() {
    for reopen_first in [false, true] {
        let path = tmp_path("leaf-full");
        let _dir = Dir(path.clone());
        let mut eng = leaf_peer(&path, 4, true);
        let tr = Arc::new(InMemoryTransport::new());
        let world = enchudb_oplog::make_eid(1, 0);
        let base = now_ms() + 5_000;
        tr.publish(1, vec![tie_leaf(h(base, 0, 1), world, b"first"), delete(h(base + 20, 0, 1), 1, world)]);
        assert_eq!(Syncer::new(eng.clone(), tr.clone()).pull_once(1).received, 2);
        let old = eng.history_row_of(world).unwrap();
        let mut new = None;
        for _ in 0..4 {
            let r = eng.entity_in("notes").unwrap();
            eng.tie_text_to(r, BODY, "fresh");
            if eng.eid_slot(r) == eng.eid_slot(old) {
                new = Some(r);
            }
        }
        let new = new.expect("前提: 消えた行の場所を使い回した");
        assert!(eng.resolve_remote_eid_existing(world).is_none(), "前提: 写像が無い");
        if reopen_first {
            drop(eng);
            eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
            eng.set_peer_id(2);
        }
        tr.publish(3, vec![tie_leaf(h(base + 10, 0, 3), world, b"delayed"), tie_leaf(h(base + 30, 0, 3), world, b"too late")]);
        assert_eq!(Syncer::new(eng.clone(), tr.clone()).pull_once(3).received, 2);
        let check = |db: &Engine| {
            assert_eq!(db.history_row_of(world), Some(old));
            assert_eq!(bodies(db, old), [some("first"), some("delayed"), None]);
            assert_eq!(db.get_text_owned(new, BODY).as_deref(), Some(&b"fresh"[..]));
            assert_eq!(bodies(db, new), [some("fresh")]);
        };
        check(&eng);
        drop(eng);
        let eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
        eng.set_peer_id(2);
        check(&eng);
    }
}

/// 遅れて届く本文 `b"B"` (時刻 +20) が入る所。
#[derive(Clone, Copy, Debug, PartialEq)]
enum Late {
    /// 今の値より前
    BeforeCurrent,
    /// 削除より前 (行は消えている)
    BeforeDelete,
    /// 削除より前で、 場所は使い回されて表に空きが無い (#1120 の道)
    BeforeDeleteReused,
    /// 削除より後 (履歴に要らない)
    AfterDelete,
}

/// #1121: 履歴にだけ入る本文を置けなかった時は、 当てたことにせず cursor を止める。 置けるようになった後の pull で 1 回だけ入る。
/// 履歴に要らない本文では止めない。
#[test]
fn a_delayed_leaf_is_redelivered_after_an_archive_error() {
    for late in [Late::BeforeCurrent, Late::BeforeDelete, Late::BeforeDeleteReused, Late::AfterDelete] {
        let path = tmp_path("leaf-retry");
        let _dir = Dir(path.clone());
        let reused = late == Late::BeforeDeleteReused;
        let eng = leaf_peer(&path, if reused { 4 } else { 64 }, reused);
        let hid = eng.himo_id(BODY).unwrap();
        let tr = Arc::new(InMemoryTransport::new());
        let sync = Syncer::new(eng.clone(), tr.clone());
        let world = enchudb_oplog::make_eid(1, 0);
        let base = now_ms() + 5_000;
        let last = match late {
            Late::BeforeCurrent => tie_leaf(h(base + 30, 0, 1), world, b"C"),
            Late::AfterDelete => delete(h(base + 10, 0, 1), 1, world),
            _ => delete(h(base + 30, 0, 1), 1, world),
        };
        tr.publish(1, vec![tie_leaf(h(base, 0, 1), world, b"A"), last]);
        assert_eq!(sync.pull_once(1).received, 2);
        let row = eng.history_row_of(world).unwrap();
        if reused {
            for _ in 0..4 {
                let r = eng.entity_in("notes").unwrap();
                eng.tie_text_to(r, BODY, "fresh");
            }
            assert!(eng.resolve_remote_eid_existing(world).is_none(), "前提: 写像が無い");
        }
        tr.publish(3, vec![tie_leaf(h(base + 20, 0, 3), world, b"B")]);
        // 本文の置き場を file に差し替える間だけ、 置けない
        let dir = std::path::Path::new(&path).join("hist").join(format!("{hid:04}.leaf"));
        let saved = dir.with_extension("saved");
        std::fs::rename(&dir, &saved).unwrap();
        std::fs::write(&dir, b"temporarily unavailable").unwrap();
        let failed = sync.pull_once(3);
        std::fs::remove_file(&dir).unwrap();
        std::fs::rename(&saved, &dir).unwrap();
        let expected = match late {
            Late::BeforeCurrent => vec![some("A"), some("B"), some("C")],
            Late::AfterDelete => vec![some("A"), None],
            _ => vec![some("A"), some("B"), None],
        };
        if late == Late::AfterDelete {
            assert_eq!(failed.rejected_capacity, 0, "履歴に要らない本文で止まった");
        } else {
            assert_eq!(failed.rejected_capacity, 1, "{late:?}: 置けなかった本文を当てたことにした");
            assert_eq!(failed.min_rejected_hlc, Some(h(base + 20, 0, 3)));
            assert!(sync.cursors_of(3).is_empty());
            assert_eq!(sync.pull_once(3).received, 1, "{late:?}");
        }
        assert_eq!(sync.pull_once(3).received, 0, "{late:?}");
        assert_eq!(bodies(&eng, row), expected, "{late:?}");
        // 同じ record がもう一度届いても (cursor を持たない受け手)、 版は増えない
        assert_eq!(Syncer::new(eng.clone(), tr.clone()).pull_once(3).received, 1);
        assert_eq!(bodies(&eng, row), expected, "{late:?}: 配り直しで版が増えた");
        drop(sync);
        drop(eng);
        let eng = Engine::open_concurrent_with_oplog(&path, CAP).unwrap();
        eng.set_peer_id(2);
        assert_eq!(bodies(&eng, row), expected, "{late:?}: 開き直した後");
    }
}

// These examples require no clock manipulation or sleeps. At declaration,
// the history starts at the last packed tick of a millisecond.
fn received_case(tag: &str) -> (Peer, EntityId, u64, u64) {
    let c = Peer::new(tag, 19);
    let world = enchudb_oplog::make_eid(7, 17);
    let start = c.eng.history_starts_at(COL).unwrap();
    let ms = start >> 20;
    assert_eq!(start + 1, pack(h(ms + 1, 0, 0)));
    c.receive(7, &[tie(h(ms - 3, 0, 7), 7, world, c.hid(), 1)]);
    assert_eq!(c.at(world, start).value, None);
    assert!(c.at(world, start).uncertain);
    assert_eq!(c.at(world, start + 1).value, Some(1));
    assert_eq!(
        c.eng.pull_at(COL, 1, start + 1).unwrap(),
        vec![c.row(world)]
    );
    (c, world, start, ms)
}

fn assert_received(c: &Peer, world: EntityId, start: u64, answer: Option<u64>) {
    let row = c.row(world);
    assert_eq!(c.eng.get(row, COL), answer);
    c.eng.set_history_received_line(h((start >> 20) + 1, 2, 19));
    assert!(c.eng.history_clock(COL).unwrap() >= start + 1);
    assert_eq!(c.at(world, start).value, None);
    assert!(c.at(world, start).uncertain);
    for at in [start + 1, u64::MAX] {
        assert_eq!(c.at(world, at).value, answer);
        for val in 1..=4 {
            let ids = c.eng.pull_at(COL, val, at).unwrap();
            assert_eq!(
                ids,
                if answer == Some(val) {
                    vec![row]
                } else {
                    vec![]
                }
            );
        }
    }
}

#[test]
fn receipt_two_earlier_winners() {
    let (c, world, start, ms) = received_case("older-wins");
    c.receive(3, &[tie(h(ms - 1, 0, 3), 3, world, c.hid(), 2)]);
    assert_received(&c, world, start, Some(2));
}

#[test]
fn receipt_earlier_clear() {
    let (c, world, start, ms) = received_case("older-clear");
    c.receive(3, &[untie(h(ms - 1, 0, 3), 3, world, c.hid())]);
    assert_received(&c, world, start, None);
}

#[test]
fn receipt_first_exact_tick_follows_earlier_value() {
    let (c, world, start, ms) = received_case("next-exact");
    c.receive(3, &[tie(h(ms + 1, 0, 3), 3, world, c.hid(), 2)]);
    assert_received(&c, world, start, Some(2));
}

#[test]
fn receipt_equal_exact_ticks_still_use_peer() {
    let (c, world, start, ms) = received_case("equal-real");
    c.receive(5, &[tie(h(ms + 1, 0, 5), 5, world, c.hid(), 3)]);
    c.receive(3, &[tie(h(ms + 1, 0, 3), 3, world, c.hid(), 2)]);
    assert_received(&c, world, start, Some(3));
    let values: Vec<_> = c.versions(world).into_iter().map(|x| x.1).collect();
    assert_eq!(values, [Some(1), Some(2), Some(3)]);
}

#[test]
fn receipt_same_value_after_two_changes() {
    let (c, world, start, ms) = received_case("same-again");
    c.receive(3, &[tie(h(ms - 2, 0, 3), 3, world, c.hid(), 4)]);
    c.receive(2, &[tie(h(ms - 1, 0, 2), 2, world, c.hid(), 1)]);
    assert_received(&c, world, start, Some(1));
    let values: Vec<_> = c.versions(world).into_iter().map(|x| x.1).collect();
    assert_eq!(values, [Some(1), Some(4), Some(1)]);
}

// 従来の書き手からは上位 12 bit の立った logical も来る。packed 時刻が同じでも
// logical → peer の順に入れ、初めから見ていた値の索引も同じ順に保つ。
#[test]
fn received_last_tick_preserves_the_full_logical_clock() {
    for order in [[0, 1, 2, 3], [3, 2, 1, 0], [0, 3, 1, 2]] {
        let path = tmp_path("last-tick");
        let c = Peer::create(path.clone(), 19);
        let world = enchudb_oplog::make_eid(7, 17);
        let wall = (c.eng.history_starts_at(COL).unwrap() >> 20) + 500;
        let last = (1 << 20) - 1;
        let changes = [(last, 7, 1), (last, 9, 2), (last + 1, 5, 1), (u32::MAX, 3, 3)];
        let t = pack(h(wall, last, 0));
        let check = |c: &Peer, received: &[usize]| {
            let row = c.row(world);
            let mut want = received.to_vec();
            want.sort_unstable();
            let value = changes[*want.last().unwrap()].2;
            assert_eq!(c.eng.get(row, COL), Some(value));
            assert_eq!(c.at(world, t - 1).value, None);
            assert_eq!(c.at(world, t).value, Some(value));
            assert_eq!(c.versions(world), want.iter().map(|&i| (t, Some(changes[i].2), false)).collect::<Vec<_>>());
            for (seq, &i) in want.iter().enumerate() {
                assert_eq!(c.eng.value_at_seq(row, COL, seq as u64).unwrap().unwrap().value, Some(changes[i].2));
            }
            for v in 1..=3 {
                let ids = if v == value { vec![row] } else { vec![] };
                assert_eq!(c.eng.pull_at(COL, v, t).unwrap(), ids);
                assert_eq!(c.eng.count_at(COL, v, t).unwrap(), ids.len());
            }
        };
        for (n, &i) in order.iter().enumerate() {
            let (logical, author, v) = changes[i];
            c.receive(author, &[tie(h(wall, logical, author), author, world, c.hid(), v)]);
            check(&c, &order[..=n]);
        }
        c.eng.set_history_received_line(h(wall + 1, 0, 19));
        c.eng.oplog_sync().unwrap();
        let Peer { eng, syncer, _dir, .. } = c;
        drop((eng, syncer));
        let reopened = Peer::open(path, 19);
        check(&reopened, &order);
        drop((reopened, _dir));
    }
}

// ─── 履歴に足せない間に届いた書き込み (#1139) ───

const KEY: &str = "notes.key";
/// 履歴を埋めるための、 受け手の自分の行の名前 ([`Full::of`])。
const FILLER: u32 = 99_999;
/// 足せない間に引く回数。 1 回ごとに場所を使うと、 区間 1 つ (16 件) を使い切る。
const PULLS: usize = 20;

/// 履歴の区間を 16 件にした受け手 (次の区間を作れなくして、 足せない状態を作る)。 `note` と `aux` に宣言する。 `cap` は表の枠、 `pk` なら
/// 名前の列 `key` を主キーにする。
fn tiny_peer(tag: &str, cap: u32, pk: bool) -> Peer {
    let path = tmp_path(tag);
    let mut e = Engine::create_with_capacity(&path, 4096).unwrap();
    e.define_table("notes", cap).unwrap();
    for c in ["note", "aux", "key"] {
        e.define_himo_in("notes", c, ValueType::Number, 0).unwrap();
    }
    if pk {
        let k = e.himo_id(KEY).unwrap() as u16;
        e.set_table_pk("notes", k).unwrap();
    }
    e.enable_sync_tables().unwrap();
    let rest = e.remaining_eid_capacity();
    if rest > 0 {
        e.define_table("pad", rest).unwrap();
    }
    let eng = Engine::concurrentize_with_oplog(e, CAP).unwrap();
    eng.set_peer_id(2);
    for c in [COL, AUX] {
        assert_eq!(eng.declare_history_with_sections(c, 4), Ok(true));
    }
    eng.tie_to(eng.entity_in("notes").unwrap(), KEY, FILLER);
    let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let syncer = Syncer::new(eng.clone(), transport.clone());
    Peer { eng, transport, syncer, _dir: Dir(path) }
}

/// 閉じて開き直した peer。
fn reopened(p: Peer) -> Peer {
    let Peer { eng, transport, syncer, _dir } = p;
    drop((syncer, transport, eng));
    let b = Peer::open(_dir.0.clone(), 2);
    std::mem::forget(_dir); // 消すのは開き直した peer
    b
}

/// 列 `col` の履歴の区間 `k` の file。
fn section(p: &Peer, col: &str, k: u64) -> std::path::PathBuf {
    std::path::Path::new(&p._dir.0).join(format!("hist/{:04}.{k:06}.sec", p.eng.himo_id(col).unwrap()))
}

/// 列 `note` の履歴に足せない間。 今の区間を自分の行の書き込みで残り `left` 件まで埋め、 次の区間の file の名前に directory を置く (空き不足で
/// file を作れないのと同じ形)。 [`Full::free`] で空きが戻る。
struct Full {
    next: u64,
    dir: std::path::PathBuf,
}

impl Full {
    fn of(p: &Peer, left: u32) -> Full {
        let row = p.eng.pull_raw(KEY, FILLER)[0];
        let write = |i: u32| p.eng.tie_to(row, COL, 1_000 + i);
        // 新しい区間の file が出来た所 = その区間の 1 件目を使った所
        let now = (0..).find(|&k| !section(p, COL, k).exists()).unwrap();
        for i in 0..16 {
            if !section(p, COL, now).exists() {
                write(i);
            }
        }
        assert!(section(p, COL, now).exists(), "前提: 区間 1 つ分を書いた");
        (left..15).for_each(write);
        p.eng.oplog_commit();
        let dir = section(p, COL, now + 1);
        std::fs::create_dir(&dir).unwrap();
        Full { next: now + 1, dir }
    }

    fn free(&self) {
        std::fs::remove_dir(&self.dir).unwrap();
    }
}

/// 足せない間に [`PULLS`] 回引き、 空きが戻ってからもう一度引く。 (断った回数, 空きが戻った後に届いた数)。
///
/// 断っている間は、 行 `rows` の履歴は 1 件も変わらない (途中までを足すと、 削除の無い版や片方の列だけの削除が読める)。 何度届き直しても、
/// 履歴の区間を使い切らない: 足せない列は場所だけを取って先の区間へ進まず、 空きのある列 `aux` にも足し直さない。
fn receive_while_full(p: &Peer, left: u32, author: PeerId, rec: &WireRecord, rows: &[EntityId]) -> (usize, usize) {
    let full = Full::of(p, left);
    let all = || rows.iter().map(|&w| [COL, AUX].map(|c| p.eng.history(p.row(w), c).unwrap())).collect::<Vec<_>>();
    let before = all();
    p.transport.publish(author, vec![rec.clone()]);
    let refused = (0..PULLS).map(|_| p.syncer.pull_once(author).rejected_capacity).sum();
    if refused == PULLS {
        assert_eq!(all(), before, "断っている間に履歴が変わった");
    }
    full.free();
    let again = p.syncer.pull_once(author).received;
    assert_eq!(p.syncer.pull_once(author).received, 0, "空きが戻った後も同じ record が届き続ける");
    assert!(!section(p, COL, full.next + 1).exists(), "断った書き込みが先の区間まで場所を使った");
    assert!(!section(p, AUX, 1).exists(), "届き直すたびに、 空きのある列へ同じ entry を足した");
    (refused, again)
}

/// 足せない間に届くもの。
#[derive(Clone, Copy, Debug, PartialEq)]
enum Refused {
    /// 今の値より前の Tie (LWW で負ける)
    Tie,
    /// 今の値より前の Untie
    Untie,
    /// 消えた行宛ての、 削除より前の Tie
    Late,
    /// 同じく。 行はこの列に値の無いまま消えた (削除の entry も一緒に足す)
    LateFirst,
    /// 2 人目の削除
    Delete,
}

/// #1139: 履歴に足せない間に、 cell を変えない書き込みが届く。 断って cursor を止め、 空きが戻れば 1 回だけ届き直して、 足せた peer と同じ
/// 答えになる (開き直した後も)。 `reuse`: 消えた行の場所を使い回した後に届く。 `left`: 今の区間の残り。
fn refused_case(what: Refused, reuse: bool, left: u32) {
    let (r, b) = (tiny_peer("full-ref", 4, false), tiny_peer("full", 4, false));
    let world = enchudb_oplog::make_eid(1, 0);
    let base = now_ms() + 5_000;
    let mk = |eng: &Engine| {
        let (note, aux) = (eng.himo_id(COL).unwrap() as u16, eng.himo_id(AUX).unwrap() as u16);
        let first = tie(h(base, 0, 1), 1, world, if what == Refused::LateFirst { aux } else { note }, 1);
        let end = h(base + 20, 0, 1);
        let end = if matches!(what, Refused::Tie | Refused::Untie) { tie(end, 1, world, note, 2) } else { delete(end, 1, world) };
        let x = match what {
            Refused::Untie => untie(h(base + 10, 0, 3), 3, world, note),
            Refused::Delete => delete(h(base + 30, 0, 3), 3, world),
            _ => tie(h(base + 10, 0, 3), 3, world, note, 7),
        };
        ([first, tie(h(base + 1, 0, 1), 1, world, aux, 5), end], x)
    };
    let (a, x) = mk(&r.eng);
    r.receive(1, &a);
    r.receive(3, std::slice::from_ref(&x));
    b.receive(1, &a);
    if reuse {
        fill(&b);
        assert!(b.eng.resolve_remote_eid_existing(world).is_none(), "前提: 消えた行の場所を使い回した");
    }
    let (refused, again) = receive_while_full(&b, left, 3, &x, &[world]);
    let what = format!("{what:?} (使い回し {reuse}、 残り {left}、 断った {refused}、 届き直した {again})");
    let times: Vec<u64> = (0..=40).step_by(5).map(|d| pack(h(base + d, 0, 0))).collect();
    let aux = |x: &Peer| x.eng.history(x.row(world), AUX).unwrap();
    assert_same_everywhere(&b, &r, world, &times, &[1, 2, 7], &what);
    assert_eq!(aux(&b), aux(&r), "{what}");
    assert_eq!((refused, again), (PULLS, 1), "{what}");
    // もう在る record が足せない間にまた届いても (cursor を持たない受け手)、 断らず、 版も増えない
    let full = Full::of(&b, 0);
    let out = Syncer::new(b.eng.clone(), b.transport.clone()).pull_once(3);
    assert_eq!((out.received, out.rejected_capacity), (1, 0), "{what}: 履歴にもう在る record を断った");
    full.free();
    assert_same_everywhere(&b, &r, world, &times, &[1, 2, 7], &format!("{what} もう一度届いた後"));
    let b = reopened(b);
    assert_same_everywhere(&b, &r, world, &times, &[1, 2, 7], &format!("{what} 開き直した後"));
    assert_eq!(aux(&b), aux(&r), "{what} 開き直した後");
}

#[test]
fn a_losing_tie_refused_by_a_full_history_is_delivered_again() {
    refused_case(Refused::Tie, false, 0);
}

#[test]
fn a_losing_untie_refused_by_a_full_history_is_delivered_again() {
    refused_case(Refused::Untie, false, 0);
}

#[test]
fn a_write_to_a_deleted_row_refused_by_a_full_history_is_delivered_again() {
    refused_case(Refused::Late, false, 0);
    refused_case(Refused::Late, true, 0);
    // 書き込みは足せて、 削除の entry は足せない
    refused_case(Refused::LateFirst, false, 1);
}

#[test]
fn a_second_delete_refused_by_a_full_history_is_delivered_again() {
    refused_case(Refused::Delete, false, 0);
    refused_case(Refused::Delete, true, 0);
}

/// 2 行が同じ行だと分かる道。
#[derive(Clone, Copy, Debug, PartialEq)]
enum Bind {
    /// 書き手 3 の行に、 書き手 1 の行と同じ名前が付く
    Name,
    /// 書き手 1 の行は今は別の名前 (改名より前に同じ名前だった)
    Renamed,
    /// 書き手 3 の行は、 書き手 1 がもう別の名前に改名した (作成の時の名前が遅れて届き、 LWW で負ける)
    Older,
    /// 主キーの無い表で、 「同じ行」 の知らせ
    Alias,
}

/// 書き手 1 の行 (名前 7、 版 3 つ) と書き手 3 の行 (版 2 つ: 残り 1 件には収まらない) の書き込みと、 2 行が同じ行だと分かる record。
fn two_rows(eng: &Engine, base: u64, bind: Bind) -> (Vec<WireRecord>, Vec<WireRecord>, WireRecord) {
    let (w1, w3) = (enchudb_oplog::make_eid(1, 0), enchudb_oplog::make_eid(3, 0));
    let [note, aux, key] = [COL, AUX, KEY].map(|c| eng.himo_id(c).unwrap() as u16);
    let t = |d: u64, p: PeerId, w: EntityId, hid: u16, v: u64| tie(h(base + d, 0, p), p, w, hid, v);
    let mut a = vec![t(0, 1, w1, key, 7), t(2, 1, w1, aux, 5), t(10, 1, w1, note, 1), t(25, 1, w1, note, 4)];
    match bind {
        Bind::Renamed => a.push(t(40, 1, w1, key, 8)),
        Bind::Older => a.push(t(35, 1, w3, key, 9)),
        Bind::Name | Bind::Alias => {}
    }
    a.push(t(50, 1, w1, note, 3));
    let c = vec![t(18, 3, w3, note, 1), t(20, 3, w3, note, 2), t(21, 3, w3, aux, 6)];
    let same = match bind {
        Bind::Alias => WireRecord::unsigned(h(base + 30, 0, 3), 3, DecodedOp::Alias { eid: w3, same_as: w1 }),
        _ => t(30, 3, w3, key, 7),
    };
    (a, c, same)
}

/// #1139: 2 行を 1 つに畳む時に、 消える行の書き込みを残る行の履歴へ写せない。 畳まずに cursor を止め、 空きが戻れば届き直して畳む (前は
/// 写せないまま畳み、 消える行の過去の版が全部消えた)。
#[test]
fn a_fold_refused_by_a_full_history_is_done_again() {
    let (w1, w3) = (enchudb_oplog::make_eid(1, 0), enchudb_oplog::make_eid(3, 0));
    for bind in [Bind::Name, Bind::Renamed, Bind::Older, Bind::Alias] {
        let [r, b0, b1] = ["fold-ref", "fold-0", "fold-1"].map(|tag| tiny_peer(tag, 64, bind != Bind::Alias));
        let base = now_ms() + 5_000;
        let times: Vec<u64> = (0..=60).step_by(5).map(|d| pack(h(base + d, 0, 0))).collect();
        let (a, c, same) = two_rows(&r.eng, base, bind);
        r.receive(1, &a);
        r.receive(3, &c);
        r.receive(3, std::slice::from_ref(&same));
        assert_eq!(r.row(w1), r.row(w3), "{bind:?}: 前提: 畳んだ");
        assert_eq!(r.at(w1, pack(h(base + 22, 0, 0))).value, Some(2), "{bind:?}: 前提: 空きがあれば写る");
        for (left, b) in [(0, b0), (1, b1)] {
            b.receive(1, &a);
            b.receive(3, &c);
            let (refused, again) = receive_while_full(&b, left, 3, &same, &[w1, w3]);
            let what = format!("{bind:?} (残り {left}、 断った {refused}、 届き直した {again})");
            assert_eq!(b.row(w1), b.row(w3), "{what}: 1 行になっていない");
            let aux = |x: &Peer| x.eng.history(x.row(w1), AUX).unwrap();
            let same_as_ref = |b: &Peer, what: &str| {
                assert_same_everywhere(b, &r, w1, &times, &[1, 2, 3, 4], what);
                assert_eq!(aux(b), aux(&r), "{what}");
                for col in [COL, AUX, KEY] {
                    assert_eq!(b.eng.get(b.row(w1), col), r.eng.get(r.row(w1), col), "{what}: {col}");
                }
            };
            same_as_ref(&b, &what);
            assert_eq!((refused, again), (PULLS, 1), "{what}");
            same_as_ref(&reopened(b), &format!("{what} 開き直した後"));
        }
    }
}

/// 再配送の無い道 (手元の書き込みの後の畳み) は、 履歴に写せなくても畳む: 同じ名前の生きた行を 2 つ残さない。 アプリが直に呼ぶ
/// `merge_entity_into` は、 何も変えずに Err。
#[test]
fn a_local_fold_does_not_leave_two_rows_with_one_name() {
    let (w1, w3) = (enchudb_oplog::make_eid(1, 0), enchudb_oplog::make_eid(3, 0));
    let b = tiny_peer("fold-local", 64, true);
    let (a, c, same) = two_rows(&b.eng, now_ms() + 5_000, Bind::Name);
    b.receive(1, &a);
    b.receive(3, &c);
    let full = Full::of(&b, 0);
    b.transport.publish(3, vec![same]);
    assert_eq!(b.syncer.pull_once(3).rejected_capacity, 1);
    let before = b.versions(w1);
    assert_eq!(b.eng.pull_raw(KEY, 7).len(), 2, "前提: 断った間は 2 行");
    assert!(b.eng.merge_entity_into(b.row(w3), b.row(w1)).is_err());
    assert_eq!((b.eng.pull_raw(KEY, 7).len(), b.versions(w1)), (2, before), "断った畳みが何かを変えた");
    assert_eq!(b.eng.fold_rows_with_same_pk(b.row(w3), b.eng.himo_id(KEY).unwrap() as u16, 7, None), 1);
    assert_eq!(b.eng.pull_raw(KEY, 7).len(), 1);
    full.free();
    assert_eq!(b.syncer.pull_once(3).rejected_capacity, 0);
    assert_eq!(b.syncer.pull_once(3).received, 0, "畳み終えた record が届き続ける");
    assert_eq!(b.row(w1), b.row(w3));
}

// ─── 削除より後の書き込みが、 落ちた後に履歴へ戻らない (#1093) ───

/// 落ちる子 process の役 (変数があれば)。 削除 (t82) より後の時刻の書き込みが先に入り、 値の行集合を引いて鎖に繋がれた後に削除が届き、
/// きれいに閉じずに落ちる。 `own`: 後の書き込みが相手の t123 でなく自分の書き込み (WAL に載り、 `sync` でなければ開く時に再生される)。
fn late_delete_child() {
    let Ok(path) = std::env::var("COLHIST_LATE_DEL_CHILD") else { return };
    let base: u64 = std::env::var("COLHIST_LATE_DEL_BASE").unwrap().parse().unwrap();
    let variant = std::env::var("COLHIST_LATE_DEL_VARIANT").unwrap();
    let has = |k: &str| variant.split('+').any(|x| x == k);
    let w = enchudb_oplog::make_eid(3, 0);
    let b = small_peer_at(path, 2, 8, false);
    let hid = b.hid();
    b.receive(3, &[tie(h(base + 78, 0, 3), 3, w, hid, 3)]);
    if has("own") {
        // 時計を先の時刻へ進めてから書く (自分の書き込みの時刻は t123 より後)
        b.receive(3, &[tie(h(base + 123, 0, 3), 3, enchudb_oplog::make_eid(3, 1), hid, 9)]);
        assert!(b.eng.try_tie_to_by_id(b.row(w), hid, 4u32).is_ok());
        b.eng.oplog_commit();
    } else {
        b.receive(3, &[tie(h(base + 123, 0, 3), 3, w, hid, 4)]);
    }
    assert_eq!(b.versions(w).len(), 2, "前提: 後の書き込みが履歴に入っている");
    let _ = b.eng.pull_at(COL, 9, u64::MAX >> 1);
    if has("fill") {
        while let Ok(r) = b.eng.entity_in("notes") {
            b.eng.tie_to(r, COL, 100u32);
        }
    }
    b.receive(5, &[delete(h(base + 82, 0, 5), 5, w)]);
    if has("twice") {
        // 2 人目の削除は後の書き込みより後の時刻 (最新の削除とだけ比べると、 間の書き込みが戻る)
        b.receive(7, &[delete(h(base + 400_000, 0, 7), 7, w)]);
    }
    if has("read") {
        assert!(b.versions(w).iter().all(|v| v.1 != Some(4)), "前提: 落ちる前は外れている");
    }
    if has("sync") {
        b.eng.oplog_sync().unwrap();
    }
    std::process::abort();
}

/// 削除が届いた後に落ちて開き直しても、 削除より後の書き込みは履歴に戻らず、 時刻の順に受けた peer と同じ版が並ぶ。
///
/// 削除が保存される前に落ちた自分の書き込み (`own` + `nosync`) だけは、 WAL の再生が行ごと生かす (履歴の最新 = cell)。 保存される前に
/// 落ちた削除は相手から届き直し (読んだ位置も戻っている)、 その時に行も履歴も消える。
#[test]
fn a_write_removed_by_a_late_delete_stays_removed_after_a_crash() {
    late_delete_child();
    let w = enchudb_oplog::make_eid(3, 0);
    for variant in [
        "sync", "sync+fill", "nosync", "nosync+fill", "sync+twice", "nosync+twice+read",
        "own+sync", "own+nosync", "own+nosync+read", "own+nosync+fill+read", "own+nosync+twice+read",
    ] {
        let base = now_ms() + 600_000;
        let path = tmp_path("late-del-crash");
        let st = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_write_removed_by_a_late_delete_stays_removed_after_a_crash", "--test-threads", "1"])
            .env("COLHIST_LATE_DEL_CHILD", &path)
            .env("COLHIST_LATE_DEL_BASE", base.to_string())
            .env("COLHIST_LATE_DEL_VARIANT", variant)
            .output()
            .unwrap();
        let b = Peer::open(path, 2);
        #[cfg(unix)]
        assert_eq!(std::os::unix::process::ExitStatusExt::signal(&st.status), Some(6), "前提: 子が最後に落ちた ({variant}): {}", String::from_utf8_lossy(&st.stdout));
        let mut want = vec![(pack(h(base + 78, 0, 3)), Some(3), false), (pack(h(base + 82, 0, 5)), None, true)];
        if variant.contains("twice") {
            want.push((pack(h(base + 400_000, 0, 7)), None, true));
        }
        for again in [false, true] {
            if again {
                b.receive(5, &[delete(h(base + 82, 0, 5), 5, w)]);
                if variant.contains("twice") {
                    b.receive(7, &[delete(h(base + 400_000, 0, 7), 7, w)]);
                }
            } else if variant.contains("own+nosync") {
                assert_eq!(b.versions(w).last().unwrap().1, b.eng.get(b.row(w), COL), "{variant}: 履歴の最新と cell");
                continue;
            }
            assert!(!b.eng.is_live(b.row(w)), "{variant}: 行が生きている");
            assert_eq!(b.versions(w), want, "{variant} (届き直した {again}): 版の並び");
            assert_eq!(b.at(w, pack(h(base + 80, 0, 0))).value, Some(3), "{variant}: 削除より前の値");
            for t in [90, 130, 300_000] {
                assert_eq!(b.at(w, pack(h(base + t, 0, 0))).value, None, "{variant}: 削除より後 (+{t}) の値");
            }
            for v in [3, 4] {
                assert!(!b.eng.pull_at(COL, v, pack(h(base + 300_000, 0, 0))).unwrap().contains(&b.row(w)), "{variant}: 値 {v} の行集合に消えた行が居る");
            }
        }
    }
}

/// 子: 自分の行を書いて書き出した後、 消して同じ場所を使い回すのを繰り返して落ちる。 間に受信を挟む (読んだ位置の書き出しが、 使い回しの
/// 記録 `prev.seg` を進める)。 WAL には、 作った record も使い回しの記録も残っていない前の住人の削除・外しが残る。
fn former_row_child() {
    let Ok(path) = std::env::var("COLHIST_FORMER_CHILD") else { return };
    let base: u64 = std::env::var("COLHIST_FORMER_BASE").unwrap().parse().unwrap();
    let has = |k: &str| std::env::var("COLHIST_FORMER_HOW").unwrap().contains(k);
    let b = small_peer_at(path, 2, 8, false);
    fill(&b);
    b.eng.oplog_sync().unwrap();
    for i in 0..4u64 {
        for v in 100..108 {
            for e in b.eng.pull_raw(COL, v) {
                if i == 0 {
                    println!("ROW {e} {v}");
                }
                if has("untie") {
                    b.eng.untie(e, COL);
                }
                b.eng.delete(e);
            }
        }
        b.eng.oplog_commit();
        b.receive(3, &[tie(h(base + i, 0, 3), 3, enchudb_oplog::make_eid(3, i as u32), b.hid(), 9)]);
        if i < 3 || !has("empty") {
            fill(&b);
        }
    }
    b.eng.oplog_commit();
    std::process::abort();
}

/// 落ちた後の再生は、 場所の前の住人の削除・外しを、 前の住人の履歴に足す。 同じ場所に居る今の住人 (`empty`: 開き直した後に入る次の
/// 住人) の履歴には足さない (前の版は今の住人の履歴の頭に 「消えた」 を足した)。
#[test]
fn a_replayed_delete_of_a_former_row_is_not_added_to_the_current_row() {
    former_row_child();
    for how in ["delete", "untie", "delete+empty", "untie+empty"] {
        let path = tmp_path("former-row");
        let st = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_replayed_delete_of_a_former_row_is_not_added_to_the_current_row", "--nocapture", "--test-threads", "1"])
            .env("COLHIST_FORMER_CHILD", &path)
            .env("COLHIST_FORMER_BASE", (now_ms() + 60_000).to_string())
            .env("COLHIST_FORMER_HOW", how)
            .output()
            .unwrap();
        let out = String::from_utf8_lossy(&st.stdout);
        let former: Vec<(u64, u64)> = out
            .lines()
            .filter_map(|l| l.split_once("ROW ")?.1.split_once(' '))
            .map(|(e, v)| (e.parse().unwrap(), v.trim().parse().unwrap()))
            .collect();
        assert!(!st.status.success() && former.len() > 4, "前提: 子が行を書いて落ちた ({how}): {out}");
        let b = Peer::open(path, 2);
        let rows = || (100..108u64).flat_map(|v| b.eng.pull_raw(COL, v as u32).into_iter().map(move |e| (e, v))).collect::<Vec<_>>();
        if how.contains("empty") {
            assert!(rows().is_empty(), "前提: 場所が空いたまま落ちた ({how})");
            fill(&b);
        }
        let versions = |e: u64| b.eng.history(e, COL).unwrap().iter().map(|c| (c.value, c.deleted)).collect::<Vec<_>>();
        assert!(!rows().is_empty(), "前提: 生きた行がある ({how})");
        for (e, v) in rows() {
            assert!(former.iter().all(|f| f.0 != e), "前提: 場所の次の住人");
            assert_eq!(versions(e), [(Some(v), false)], "生きた行 {e:x} ({how})");
        }
        for (e, v) in former {
            // 外した後に消した行の 「消えた」 が入るかは問わない (#1144)
            assert_eq!(versions(e)[..2], [(Some(v), false), (None, how.contains("delete"))], "前の住人 {e:x} ({how})");
        }
    }
}
