//! 別の目のレビュー (#1092): 列の履歴を世界番号で引く形の、 差分の試験。
//!
//! 書き手 4 人 (1 / 3 / 5 / 7、 作った record) + 受け手 (peer 2、 自分でも書く)。 seed から乱数で書き込み・外す・削除 (他の peer の
//! 行宛ても、 作成より先も、 2 人以上の削除も) を作り、
//! - 受け手 (小さい表: 場所を使い回す) には書き手ごとの塊を乱数の順で届け、 途中に 「表を自分の行で埋める / 自分の行を消す /
//!   他の peer の行に自分で書く・消す / 値の行集合を引く / 書き出す / 閉じて開き直す / 落ちて開き直す (子 process)」 を混ぜる
//! - 基準 (大きい表、 使い回さない) には、 受け手の自分の record も含めた全部の record を HLC の順に 1 件ずつ届ける
//!
//! 両方の `value_at` / `history` / `pull_at` を全部の行 (世界番号)・全部の時点で比べる。
//!
//! 回し方: `REVIEW_SEEDS=0..200 REVIEW_MODE=plain|reopen|crash cargo test --release -p enchudb-sync --test review_hist_diff -- --nocapture`
//! 1 つの seed だけ: `REVIEW_SEEDS=17..18`。 失敗は seed と一緒に出る (panic せずに数えて最後に落とす)。

use enchudb_engine::engine::Engine;
use enchudb_engine::history::pack;
use enchudb_engine::transport::{InMemoryTransport, Transport, WireRecord};
use enchudb_engine::ValueType;
use enchudb_oplog::oplog::DecodedOp;
use enchudb_oplog::{make_eid, EntityId, Hlc, PeerId};
use enchudb_sync::Syncer;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const CAP: usize = 16 * 1024 * 1024;
const COL: &str = "notes.note";
const AUX: &str = "notes.aux";
const AUTHORS: [PeerId; 4] = [1, 3, 5, 7];
const ME: PeerId = 2;

struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03)
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
}

fn tmp_path(tag: &str) -> String {
    format!(
        "/tmp/enchudb-review-diff-{}-{}-{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
    )
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64
}

struct Dir(String);
impl Drop for Dir {
    fn drop(&mut self) {
        if !self.0.is_empty() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

struct Peer {
    eng: Arc<Engine>,
    transport: Arc<dyn Transport>,
    syncer: Syncer,
    /// 書き手ごとの、 この transport に置いた record の数
    sent: BTreeMap<PeerId, usize>,
}

fn make(path: &str, id: PeerId, cap: u32, pk: bool) -> Peer {
    let _ = std::fs::remove_dir_all(path);
    let mut e = Engine::create_with_capacity(path, 4096).unwrap();
    e.define_table("notes", cap).unwrap();
    e.define_himo_in("notes", "note", ValueType::Number, 0).unwrap();
    e.define_himo_in("notes", "aux", ValueType::Number, 0).unwrap();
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
    wrap(eng)
}

fn wrap(eng: Arc<Engine>) -> Peer {
    let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
    let syncer = Syncer::new(eng.clone(), transport.clone());
    Peer { eng, transport, syncer, sent: BTreeMap::new() }
}

fn open(path: &str, id: PeerId) -> Peer {
    let eng = Engine::open_concurrent_with_oplog(path, CAP).unwrap();
    eng.set_peer_id(id);
    wrap(eng)
}

impl Peer {
    /// 書き手 `author` の record を `upto` 件目まで届ける (この transport にまだ置いていない分を置いて pull)。
    fn receive_upto(&mut self, author: PeerId, all: &[WireRecord], upto: usize) {
        let sent = self.sent.entry(author).or_insert(0);
        if upto > *sent {
            self.transport.publish(author, all[*sent..upto].to_vec());
            *sent = upto;
        }
        let out = self.syncer.pull_once(author);
        assert!(!out.history_truncated, "前提: 取り直しにならない");
    }

    /// この peer の自分の record の全部 (別の transport に配って拾う)。
    fn own_records(&self) -> Vec<WireRecord> {
        // 自分の record を配る表 (`_sync_ops`) へ写すのは裏の係: 書き出して待つ
        self.eng.oplog_sync().unwrap();
        let t: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let s = Syncer::new(self.eng.clone(), t.clone());
        s.publish_since(Hlc::ZERO);
        let me = self.eng.peer_id();
        let mut v = t.pull(me, Hlc::ZERO);
        v.retain(|r| r.author_peer == me);
        v.sort_by_key(|r| r.hlc);
        v
    }
}

/// 作った筋書き: 書き手ごとの record (HLC の順) と、 出てくる世界番号・値。
struct Script {
    by_author: BTreeMap<PeerId, Vec<WireRecord>>,
    worlds: Vec<EntityId>,
}

fn hlc(wall: u64, logical: u32, peer: PeerId) -> Hlc {
    Hlc { wall, logical, peer }
}

/// seed から筋書きを作る。 `ids` は (note, aux, plain, key) の列の番号。 `pk` なら名前の列も書く。
fn script(seed: u64, base: u64, ids: (u16, u16, u16, Option<u16>), rows_per_author: u32, steps: u32) -> Script {
    let mut rng = Rng::new(seed);
    let (note, aux, plain, key) = ids;
    let mut by_author: BTreeMap<PeerId, Vec<WireRecord>> = AUTHORS.iter().map(|&a| (a, Vec::new())).collect();
    // 行: (世界番号, 作った step, 作り手が消した step)。 書き手の番号は小さい物と、 上の bit の立った物 (世代違い) を混ぜる
    let mut rows: Vec<(EntityId, PeerId)> = Vec::new();
    // 書き手ごとの、 その書き手が消した行 (消した後は書かない)
    let mut deleted_by: BTreeMap<PeerId, BTreeSet<EntityId>> = BTreeMap::new();
    let mut created: BTreeMap<PeerId, u32> = BTreeMap::new();
    let mut last_wall: BTreeMap<PeerId, (u64, u32)> = BTreeMap::new();
    let mut unnamed: Vec<(EntityId, PeerId)> = Vec::new();
    let mut wall = base;
    for _ in 0..steps {
        // 時刻: 進む (たまに同じ wall のまま = 別の書き手と同じ (wall, logical))
        if !rng.chance(15) {
            wall += 1 + rng.below(9);
        }
        let a = AUTHORS[rng.below(AUTHORS.len() as u64) as usize];
        let (lw, ll) = last_wall.get(&a).copied().unwrap_or((0, 0));
        let logical = if lw == wall { ll + 1 } else { 0 };
        last_wall.insert(a, (wall, logical));
        let at = hlc(wall, logical, a);
        let n = created.entry(a).or_insert(0);
        let mine: Vec<EntityId> = rows.iter().filter(|r| r.1 == a).map(|r| r.0).collect();
        let dead = deleted_by.entry(a).or_default();
        // 名前のまだ無い自分の行に名前を付ける
        if let Some(k) = key
            && let Some(i) = unnamed.iter().position(|u| u.1 == a)
            && rng.chance(30)
        {
            let (w, _) = unnamed.remove(i);
            by_author.get_mut(&a).unwrap().push(WireRecord::unsigned(at, a, DecodedOp::Tie { eid: w, himo_id: k, value: 1 + rng.below(3) }));
            continue;
        }
        let mut push = |op: DecodedOp| by_author.get_mut(&a).unwrap().push(WireRecord::unsigned(at, a, op));
        // 新しい行を作る (書き手の番号: 場所 k、 たまに世代の bit を立てる)
        if (mine.is_empty() || rng.chance(12)) && *n < rows_per_author {
            let slot = if rng.chance(30) && *n > 0 { rng.below(*n as u64) as u32 } else { *n };
            let generation = if slot < *n { 1 + rng.below(3) as u32 } else { 0 };
            let local = (generation << 24) | slot;
            let w = make_eid(a, local);
            *n += 1;
            if rows.iter().any(|r| r.0 == w) {
                continue;
            }
            rows.push((w, a));
            let which = rng.below(10);
            let v = 1 + rng.below(6);
            match which {
                0..=5 => push(DecodedOp::Tie { eid: w, himo_id: note, value: v }),
                6..=7 => push(DecodedOp::Tie { eid: w, himo_id: aux, value: v }),
                _ => push(DecodedOp::Tie { eid: w, himo_id: plain, value: v }),
            }
            if let Some(k) = key {
                // 名前: 半分は作った時に続けて付ける (同じ wall の次の logical)、 残りは後の手で付ける
                if rng.chance(50) {
                    let at2 = hlc(wall, logical + 1, a);
                    last_wall.insert(a, (wall, logical + 1));
                    by_author.get_mut(&a).unwrap().push(WireRecord::unsigned(at2, a, DecodedOp::Tie { eid: w, himo_id: k, value: 1 + rng.below(3) }));
                } else {
                    unnamed.push((w, a));
                }
            }
            continue;
        }
        // 宛ての行: 自分の行か、 他の書き手の行 (その書き手がまだ作っていない番号のこともある = 作成より先)
        let candidates: Vec<EntityId> = rows.iter().map(|r| r.0).filter(|w| !dead.contains(w)).collect();
        if candidates.is_empty() {
            continue;
        }
        let w = if rng.chance(60) && mine.iter().any(|w| !dead.contains(w)) {
            let live: Vec<EntityId> = mine.iter().copied().filter(|w| !dead.contains(w)).collect();
            live[rng.below(live.len() as u64) as usize]
        } else {
            candidates[rng.below(candidates.len() as u64) as usize]
        };
        let v = 1 + rng.below(6);
        match rng.below(100) {
            0..=49 => push(DecodedOp::Tie { eid: w, himo_id: note, value: v }),
            50..=59 => push(DecodedOp::Tie { eid: w, himo_id: aux, value: v }),
            60..=66 => push(DecodedOp::Tie { eid: w, himo_id: plain, value: v }),
            67..=76 => push(DecodedOp::Untie { eid: w, himo_id: note }),
            _ if key.is_some() => push(DecodedOp::Tie { eid: w, himo_id: aux, value: v }),
            _ => {
                push(DecodedOp::Delete { eid: w });
                dead.insert(w);
            }
        }
    }
    Script { by_author, worlds: rows.into_iter().map(|r| r.0).collect() }
}


/// record を抜く (切り分け用。 `REVIEW_DROP_REC` = 「書き手:番号」 の並び)。 並び (`steps`) を作った後に呼ぶ。
fn drop_records(sc: &mut Script) {
    let by_author = &mut sc.by_author;
    if let Ok(d) = std::env::var("REVIEW_DROP_REC") {
        let drop: BTreeSet<(PeerId, usize)> =
            d.split(',').filter_map(|x| x.split_once(':')).filter_map(|(a, i)| Some((a.parse().ok()?, i.parse().ok()?))).collect();
        for (a, v) in by_author.iter_mut() {
            let mut i = 0;
            v.retain(|_| {
                i += 1;
                !drop.contains(&(*a, i - 1))
            });
        }
    }
}

/// 受け手にする事の並び。
#[derive(Clone, Debug)]
enum Step {
    /// 書き手の record を `upto` 件目まで届ける
    Recv(PeerId, usize),
    /// 表を自分の行で埋める (消えた行の場所を使い回す)
    Fill,
    /// 自分の行を `keep` 行だけ残して消す
    Drain(usize),
    /// 生きている他の peer の行 (n 番目) に自分で書く
    OwnWrite(u64, u32),
    /// 生きている他の peer の行 (n 番目) を自分で消す
    OwnDelete(u64),
    /// 値の行集合を引く (控えを作る)
    Pull(u64),
    /// 書き出す
    Sync,
    /// きれいに閉じて開き直す
    Reopen,
    /// 落ちて開き直す (子 process がここまでをやって abort)
    Crash,
    /// 落ちずに、 cursor だけ失う: 新しい transport で全部の書き手を最初から届け直す
    Redeliver,
}

fn steps(seed: u64, sc: &Script, mode: &str, own: bool) -> Vec<Step> {
    let mut rng = Rng::new(seed ^ 0x5EED_5EED);
    let mut next: BTreeMap<PeerId, usize> = AUTHORS.iter().map(|&a| (a, 0)).collect();
    let total: usize = sc.by_author.values().map(|v| v.len()).sum();
    let mut done = 0;
    let mut out = Vec::new();
    let special_at = if total > 4 { 2 + rng.below(total as u64 - 3) as usize } else { usize::MAX };
    let mut special_done = false;
    while done < total {
        let a = AUTHORS[rng.below(AUTHORS.len() as u64) as usize];
        let have = sc.by_author[&a].len();
        let n = next[&a];
        if n >= have {
            continue;
        }
        let take = (1 + rng.below(4) as usize).min(have - n);
        next.insert(a, n + take);
        done += take;
        out.push(Step::Recv(a, n + take));
        if rng.chance(25) {
            out.push(Step::Fill);
            out.push(Step::Drain(rng.below(3) as usize));
        }
        if own && rng.chance(20) {
            out.push(Step::OwnWrite(rng.next(), 50 + rng.below(4) as u32));
        }
        if own && rng.chance(6) {
            out.push(Step::OwnDelete(rng.next()));
        }
        if rng.chance(15) {
            out.push(Step::Pull(1 + rng.below(6)));
        }
        if rng.chance(15) {
            out.push(Step::Sync);
        }
        if !special_done && done >= special_at {
            special_done = true;
            match mode {
                "reopen" => out.push(Step::Reopen),
                "crash" | "crash-redeliver" => out.push(Step::Crash),
                "redeliver" => out.push(Step::Redeliver),
                _ => {}
            }
        }
    }
    out.push(Step::Fill);
    out.push(Step::Drain(1));
    // 手を抜く (切り分け用。 抜く前の番号)
    if let Ok(d) = std::env::var("REVIEW_DROP") {
        let drop: BTreeSet<usize> = d.split(',').filter_map(|x| x.parse().ok()).collect();
        let mut i = 0;
        out.retain(|_| {
            i += 1;
            !drop.contains(&(i - 1))
        });
    }
    // 落ちる所を動かす (切り分け用)
    if let Some(n) = std::env::var("REVIEW_CRASH_AT").ok().and_then(|n| n.parse::<usize>().ok()) {
        out.retain(|s| !matches!(s, Step::Crash));
        out.insert(n.min(out.len()), Step::Crash);
    }
    // 筋書きをここで切る (切り分け用)
    if let Some(n) = std::env::var("REVIEW_CUT_AT").ok().and_then(|n| n.parse::<usize>().ok()) {
        out.truncate(n);
    }
    out
}

struct Subject {
    p: Option<Peer>,
    path: String,
    own_rows: Vec<EntityId>,
    fill_n: u32,
}

impl Subject {
    fn p(&mut self) -> &mut Peer {
        self.p.as_mut().unwrap()
    }

    fn run(&mut self, sc: &Script, st: &Step) {
        match st {
            Step::Recv(a, upto) => {
                let all = &sc.by_author[a];
                self.p().receive_upto(*a, all, (*upto).min(all.len()));
            }
            Step::Fill => {
                for _ in 0..64 {
                    let Ok(r) = self.p().eng.entity_in("notes") else { break };
                    self.fill_n += 1;
                    let v = 100 + self.fill_n % 5;
                    self.p().eng.tie_to(r, COL, v);
                    if pk() {
                        let name = 1000 + self.fill_n;
                        self.p().eng.tie_to(r, "notes.key", name);
                    }
                    self.p().eng.oplog_commit();
                    self.own_rows.push(r);
                }
            }
            Step::Drain(keep) => {
                while self.own_rows.len() > *keep {
                    let r = self.own_rows.remove(0);
                    self.p().eng.delete(r);
                    self.p().eng.oplog_commit();
                }
            }
            Step::OwnWrite(n, v) => {
                if let Some(row) = self.live_foreign(sc, *n) {
                    self.p().eng.tie_to(row, COL, *v);
                    self.p().eng.oplog_commit();
                }
            }
            Step::OwnDelete(_) if pk() => {}
            Step::OwnDelete(n) => {
                if let Some(row) = self.live_foreign(sc, *n) {
                    self.p().eng.delete(row);
                    self.p().eng.oplog_commit();
                }
            }
            Step::Pull(v) => {
                let _ = self.p().eng.pull_at(COL, *v, u64::MAX >> 1);
            }
            Step::Sync => self.p().eng.oplog_sync().unwrap(),
            Step::Reopen => {
                self.p().eng.oplog_sync().unwrap();
                self.p = None;
                self.p = Some(open(&self.path, ME));
            }
            Step::Crash | Step::Redeliver => unreachable!("呼び手が分ける"),
        }
    }

    fn live_foreign(&mut self, sc: &Script, n: u64) -> Option<EntityId> {
        let eng = self.p().eng.clone();
        let live: Vec<EntityId> =
            sc.worlds.iter().filter_map(|&w| eng.resolve_remote_eid_existing(w)).filter(|&l| eng.is_live(l)).collect();
        (!live.is_empty()).then(|| live[(n % live.len() as u64) as usize])
    }
}

type Versions = Vec<(u64, Option<u64>, bool)>;

fn versions(p: &Peer, world: EntityId, col: &str) -> Option<Versions> {
    let row = p.eng.history_row_of(world)?;
    Some(p.eng.history(row, col).unwrap().into_iter().map(|c| (c.time, c.value, c.deleted)).collect())
}

/// 2 つの peer を全部の行・全部の時点で比べ、 違いを文で返す。
fn compare(b: &Peer, r: &Peer, worlds: &[EntityId], times: &[u64], values: &[u64]) -> Vec<String> {
    let mut bad = Vec::new();
    // 今の値 (cell): 生きている行の値と、 生きているかどうか
    for &w in worlds {
        let cell = |p: &Peer| -> Option<(Option<u64>, Option<u64>)> {
            let me = p.eng.peer_id();
            // 生きている行はこの DB の番号 (世代 | 場所) が返る
            let l = if enchudb_oplog::eid_peer(w) == me { w } else { p.eng.history_row_of(w)? };
            (enchudb_oplog::eid_peer(l) == me && p.eng.is_live(l)).then(|| (p.eng.get(l, COL), p.eng.get(l, AUX)))
        };
        let (x, y) = (cell(b), cell(r));
        if x != y {
            bad.push(format!("cell({w:#x}) が割れた (生きていれば (note, aux)): 受け手 {x:?} 基準 {y:?}"));
        }
    }
    for col in [COL, AUX] {
        for &w in worlds {
            let (vb, vr) = (versions(b, w, col).unwrap_or_default(), versions(r, w, col).unwrap_or_default());
            if vb != vr {
                bad.push(format!("history({w:#x}, {col}) が割れた:\n    受け手 {vb:?}\n    基準   {vr:?}"));
                continue;
            }
            let (Some(rb), Some(rr)) = (b.eng.history_row_of(w), r.eng.history_row_of(w)) else { continue };
            for &t in times {
                let (x, y) = (b.eng.value_at(rb, col, t), r.eng.value_at(rr, col, t));
                let (x, y) = (x.map(|a| (a.value, a.seq)).map_err(|e| format!("{e:?}")), y.map(|a| (a.value, a.seq)).map_err(|e| format!("{e:?}")));
                if x != y {
                    bad.push(format!("value_at({w:#x}, {col}, {t}) が割れた: 受け手 {x:?} 基準 {y:?} (版 {vb:?})"));
                    break;
                }
            }
        }
        // 値の行集合: 返った番号を世界番号の集まりに直して比べる
        let ids = |p: &Peer| -> BTreeMap<EntityId, BTreeSet<EntityId>> {
            let mut m: BTreeMap<EntityId, BTreeSet<EntityId>> = BTreeMap::new();
            for &w in worlds {
                if let Some(id) = p.eng.history_row_of(w) {
                    m.entry(id).or_default().insert(w);
                }
            }
            m
        };
        let (ib, ir) = (ids(b), ids(r));
        'outer: for &v in values {
            for &t in times {
                let back = |p: &Peer, m: &BTreeMap<EntityId, BTreeSet<EntityId>>| -> Result<(BTreeSet<EntityId>, usize, usize), String> {
                    let got = p.eng.pull_at(col, v, t).map_err(|e| format!("{e:?}"))?;
                    let n = got.len();
                    let uniq: BTreeSet<EntityId> = got.iter().copied().collect();
                    let mut ws = BTreeSet::new();
                    let mut unknown = 0;
                    for id in &uniq {
                        match m.get(id) {
                            Some(s) => ws.extend(s.iter().copied()),
                            None => unknown += 1,
                        }
                    }
                    Ok((ws, unknown, n - uniq.len()))
                };
                let (x, y) = (back(b, &ib), back(r, &ir));
                if x != y || x.as_ref().is_ok_and(|x| x.1 != 0 || x.2 != 0) {
                    bad.push(format!("pull_at({col}, {v}, {t}) が割れた (行の世界番号, 引けない番号の数, 同じ番号の重なり): 受け手 {x:x?} 基準 {y:x?}"));
                    break 'outer;
                }
            }
        }
    }
    bad
}

/// seed ごとの形: (表の枠, 書き手ごとの行の数, 筋書きの長さ)。 枠は 「他の peer の行の全部 + 自分の行 2」: 表が埋まって
/// 作成を捨てる事は無い (埋まった表は宛ての行を払い出せずに record を捨てる。 それは別の話)。 自分の行で埋めるたびに消えた行の
/// 場所を使い回す。
fn shape(seed: u64) -> (u32, u32, u32) {
    let rows = 2 + (seed % 2) as u32;
    (rows * AUTHORS.len() as u32 + 2, rows, 40 + (seed % 5) as u32 * 10)
}

/// `REVIEW_PK=1`: 名前の列 (主キー) を持つ表で、 書き手が同じ名前の行を別々に作る (受け手は名前で束ねる)。 束ねを解く形
/// (CHANGELOG の 「残り」) を避けるため、 この形では書き手は行を消さない (受け手の自分の行だけ消える)。
fn pk() -> bool {
    std::env::var("REVIEW_PK").is_ok()
}

fn seeds() -> std::ops::Range<u64> {
    let s = std::env::var("REVIEW_SEEDS").unwrap_or_else(|_| "0..8".into());
    let (a, b) = s.split_once("..").expect("REVIEW_SEEDS=a..b");
    a.parse().unwrap()..b.parse().unwrap()
}

/// 1 つの seed を回して違いを返す。 `mode`: plain / reopen / crash。
fn one(seed: u64, mode: &str, base: u64, verbose: bool) -> Vec<String> {
    let (cap, rows_per_author, len) = shape(seed);
    let own = seed % 3 != 0;
    let path = tmp_path(&format!("s{seed}-{mode}"));
    let _d = Dir(path.clone());
    let b = make(&path, ME, cap, pk());
    let hid = |e: &Engine, n: &str| e.himo_id(n).unwrap() as u16;
    let ids = (hid(&b.eng, COL), hid(&b.eng, AUX), hid(&b.eng, "notes.plain"), pk().then(|| hid(&b.eng, "notes.key")));
    let mut sc = script(seed, base, ids, rows_per_author, len);
    let plan = steps(seed, &sc, mode, own);
    drop_records(&mut sc);
    if verbose {
        for (a, v) in &sc.by_author {
            for r in v {
                eprintln!("  書き手 {a}: +{} l{} {:x?}", r.hlc.wall - base, r.hlc.logical, r.op);
            }
        }
        eprintln!("  並び (cap {cap}): {plan:?}");
    }
    let mut s = Subject { p: Some(b), path: path.clone(), own_rows: Vec::new(), fill_n: 0 };
    let mut i = 0;
    while i < plan.len() {
        if matches!(plan[i], Step::Crash) {
            // ここまでを子 process でやり直して落とす (DB は作り直す)
            s.p = None;
            let st = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "child", "--nocapture", "--test-threads", "1"])
                .env("REVIEW_CHILD", &path)
                .env("REVIEW_CHILD_SEED", seed.to_string())
                .env("REVIEW_CHILD_BASE", base.to_string())
                .env("REVIEW_CHILD_UPTO", i.to_string())
                .env("REVIEW_CHILD_SYNC", if std::env::var("REVIEW_CHILD_NOSYNC").is_err() && (seed % 2 == 0 || mode == "crash") { "1" } else { "0" })
                .stdout(std::process::Stdio::null())
                .stderr(if std::env::var("REVIEW_CHILD_STDERR").is_ok() { std::process::Stdio::inherit() } else { std::process::Stdio::null() })
                .status()
                .unwrap();
            assert!(!st.success(), "前提: 子が落ちた");
            if std::env::var("REVIEW_CHILD_STDERR").is_ok() {
                eprintln!("---- 子が落ちた。 開き直す");
            }
            s.p = Some(open(&path, ME));
            // 開き直した後の自分の行は追わない (子の物)
            s.own_rows.clear();
            let upto_of = |a: PeerId| plan[..i].iter().filter_map(|st| if let Step::Recv(x, u) = st { (*x == a).then_some(*u) } else { None }).max().unwrap_or(0);
            if mode == "crash-redeliver" {
                // cursor は失った: 全部の書き手を最初から届け直す
                for (&a, _) in &sc.by_author {
                    s.p().receive_upto(a, &sc.by_author[&a], upto_of(a));
                }
            } else {
                // 続きだけ届ける
                s.p().sent = AUTHORS.iter().map(|&a| (a, upto_of(a))).collect();
            }
            if let Some(w) = std::env::var("REVIEW_TRACE").ok().and_then(|w| u64::from_str_radix(&w, 16).ok()) {
                let p = s.p();
                if let Some(r) = p.eng.history_row_of(w) {
                    let raw: Vec<_> = p.eng.history_raw(r, COL).into_iter().map(|x| (x.0, format!("{:x}", x.1), x.2, x.3, (x.4 >> 20) as i64 - base as i64, x.4 & 0xfffff, x.5)).collect();
                    eprintln!("  raw({r:x}) {raw:?}");
                }
                eprintln!(
                    "  [{i}] 落ちて開き直した → row_of {:x?} 写像 {:x?} 版 {:?}",
                    p.eng.history_row_of(w),
                    p.eng.resolve_remote_eid_existing(w),
                    versions(p, w, COL).map(|v| v.into_iter().map(|(t, v, d)| ((t >> 20) as i64 - base as i64, v, d)).collect::<Vec<_>>())
                );
            }
        } else if matches!(plan[i], Step::Redeliver) {
            let eng = s.p().eng.clone();
            s.p = Some(wrap(eng));
            for (&a, _) in &sc.by_author {
                let upto = plan[..i].iter().filter_map(|st| if let Step::Recv(x, u) = st { (*x == a).then_some(*u) } else { None }).max().unwrap_or(0);
                s.p().receive_upto(a, &sc.by_author[&a], upto);
            }
        } else {
            let before_reopen = matches!(plan[i], Step::Reopen);
            s.run(&sc, &plan[i]);
            if let Some(w) = std::env::var("REVIEW_TRACE").ok().and_then(|w| u64::from_str_radix(&w, 16).ok()) {
                let p = s.p();
                let touched: Vec<String> = match &plan[i] {
                    Step::Recv(a, upto) => sc.by_author[a][..*upto]
                        .iter()
                        .rev()
                        .take(4)
                        .rev()
                        .map(|r| format!("+{} {:x?}", r.hlc.wall - base, r.op))
                        .collect(),
                    _ => Vec::new(),
                };
                eprintln!(
                    "  [{i}] {:?} (末尾 {touched:?})\n      → row_of {:x?} 写像 {:x?} 版 {:?}",
                    plan[i],
                    p.eng.history_row_of(w),
                    p.eng.resolve_remote_eid_existing(w),
                    versions(p, w, COL).map(|v| v.into_iter().map(|(t, v, d)| ((t >> 20) as i64 - base as i64, v, d)).collect::<Vec<_>>())
                );
            }
            if before_reopen {
                // 開き直した後の transport は空: 届け直さず、 続きだけ届ける (cursor は無いが、 前の分は置かない)
                let sent: BTreeMap<PeerId, usize> = AUTHORS
                    .iter()
                    .map(|&a| (a, plan[..i].iter().filter_map(|st| if let Step::Recv(x, u) = st { (*x == a).then_some(*u) } else { None }).max().unwrap_or(0)))
                    .collect();
                s.p().sent = sent;
            }
        }
        i += 1;
    }
    let b = s.p.take().unwrap();
    // 基準: 全部の record (受け手の自分の record も) を HLC の順に 1 件ずつ
    let own_recs = b.own_records();
    let rpath = tmp_path(&format!("s{seed}-{mode}-ref"));
    let _rd = Dir(rpath.clone());
    let mut r = make(&rpath, 9, 1024, pk());
    let mut all: Vec<WireRecord> = sc.by_author.values().flatten().cloned().collect();
    all.extend(own_recs.iter().cloned());
    all.sort_by_key(|x| x.hlc);
    let mut per: BTreeMap<PeerId, Vec<WireRecord>> = BTreeMap::new();
    for rec in &all {
        let v = per.entry(rec.author_peer).or_default();
        v.push(rec.clone());
        let n = v.len();
        let v = v.clone();
        r.receive_upto(rec.author_peer, &v, n);
    }
    let mut worlds = sc.worlds.clone();
    let mut values: BTreeSet<u64> = (1..=6).collect();
    for rec in &own_recs {
        match &rec.op {
            DecodedOp::Tie { eid, value, .. } => {
                worlds.push(*eid);
                values.insert(*value);
            }
            DecodedOp::Untie { eid, .. } | DecodedOp::Delete { eid } => worlds.push(*eid),
            _ => {}
        }
    }
    worlds.sort_unstable();
    worlds.dedup();
    let mut times: Vec<u64> = all.iter().flat_map(|x| [pack(x.hlc) - 1, pack(x.hlc), pack(x.hlc) + 1]).collect();
    times.push(pack(hlc(base + 100_000, 0, 0)));
    times.sort_unstable();
    times.dedup();
    let values: Vec<u64> = values.into_iter().collect();
    let bad = compare(&b, &r, &worlds, &times, &values);
    if verbose && !bad.is_empty() {
        for rec in &own_recs {
            eprintln!("  自分 (2): {} l{} {:x?}", rec.hlc.wall as i64 - base as i64, rec.hlc.logical, rec.op);
        }
    }
    bad
}

/// 子 process: 筋書きの `upto` 手前までをやって落ちる。
#[test]
fn child() {
    let Ok(path) = std::env::var("REVIEW_CHILD") else { return };
    let seed: u64 = std::env::var("REVIEW_CHILD_SEED").unwrap().parse().unwrap();
    let base: u64 = std::env::var("REVIEW_CHILD_BASE").unwrap().parse().unwrap();
    let upto: usize = std::env::var("REVIEW_CHILD_UPTO").unwrap().parse().unwrap();
    let (cap, rows_per_author, len) = shape(seed);
    let own = seed % 3 != 0;
    let b = make(&path, ME, cap, pk());
    let hid = |e: &Engine, n: &str| e.himo_id(n).unwrap() as u16;
    let ids = (hid(&b.eng, COL), hid(&b.eng, AUX), hid(&b.eng, "notes.plain"), pk().then(|| hid(&b.eng, "notes.key")));
    let mut sc = script(seed, base, ids, rows_per_author, len);
    let plan = steps(seed, &sc, "crash", own);
    drop_records(&mut sc);
    let mut s = Subject { p: Some(b), path, own_rows: Vec::new(), fill_n: 0 };
    for st in &plan[..upto] {
        s.run(&sc, st);
    }
    // 落ちる前に全部の行の履歴を 1 回読む (読むと繋ぎが追いつく: 「遅れた削除の後に落ちる」 の穴を避けて、 残りを見る)
    if std::env::var("REVIEW_CHILD_READ").is_ok() {
        for &w in &sc.worlds {
            for col in [COL, AUX] {
                let _ = versions(s.p(), w, col);
            }
        }
    }
    if std::env::var("REVIEW_CHILD_SYNC").as_deref() == Ok("1") {
        s.p().eng.oplog_sync().unwrap();
    } else {
        // 書き出さずに落ちる (WAL の再生の道)
        s.p().eng.oplog_commit();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    std::process::abort();
}

#[test]
fn differential() {
    if std::env::var("REVIEW_CHILD").is_ok() {
        return;
    }
    let mode = std::env::var("REVIEW_MODE").unwrap_or_else(|_| "plain".into());
    let verbose = std::env::var("REVIEW_VERBOSE").is_ok();
    let mut failed = Vec::new();
    let range = seeds();
    let n = range.end - range.start;
    for seed in range {
        // 受け手を作ってから届けるまでの間も、 宣言の始まりより後
        let base = now_ms() + 600_000;
        let bad = one(seed, &mode, base, verbose);
        if !bad.is_empty() {
            eprintln!("seed {seed} ({mode}): {} 件", bad.len());
            for b in bad.iter().take(if verbose { 50 } else { 3 }) {
                eprintln!("  {b}");
            }
            failed.push(seed);
        }
    }
    assert!(failed.is_empty(), "{mode}: {} / {n} の seed で割れた: {failed:?}", failed.len());
}
