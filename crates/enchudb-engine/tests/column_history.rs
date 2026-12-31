//! 列の履歴 (`declare_history`): 宣言した列の書き込みを identity ごとに持つ履歴を、 素朴な模型 (全部の書き込みを時刻の順に
//! 当てた真実) と比べる。
//!
//! - 書き込み・外す・行の削除・場所の使い回し・開き直し・宣言の無い列への書き込みを random に混ぜ、 各 identity の変更の一覧 /
//!   時点 t の値 / 更新の回数で引いた値 / 時点 t の値の行集合 を模型と比べる
//! - WAL の無い session は履歴の列を持つ表の行に書けない (何も変えずに断る)
//! - 電源断 (`--features crashsim`): 書き出しの途中・後の像を開いて、 集まりの最新と cell が揃うこと、 届いた書き込み (oplog を書き出した
//!   後の分) が 「遅くとも」 でない entry で残ること

use enchudb_engine::engine::FaultKind;
use enchudb_engine::history::HistError;
use enchudb_engine::{Engine, ValueType};
use enchudb_oplog::EntityId;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// 子 process を落とす (閉じずに死ぬ。 page cache は残る)。 abort にしないのは core を吐かせないため: heads の予約 (場所の全部 × 32 B
/// = 128 GiB の NORESERVE) を抱えた process の core は、 core を pipe で受ける machine (CI の runner) で長くかかって disk を埋める
fn die() -> ! {
    #[cfg(unix)]
    unsafe {
        libc::_exit(101)
    }
    #[cfg(not(unix))]
    std::process::abort()
}

const CAP: usize = 4 * 1024 * 1024;
const V: &str = "t.v";
const W: &str = "t.w";
/// 表の行の数 (小さくして場所を使い回させる)
const ROWS: u32 = 8;
/// 止めの印まで書き続ける書き手の書き込みの上限 (1 本あたり、 entry 32 MB)。 debug の build で並びの相手 (宣言・捨てる) が遅い時に、
/// 書き手が disk を埋めない (CI で 3 本 × 1 億件を書いて runner の disk を使い切った)
const WRITER_CAP: u32 = 1_000_000;
const VALUES: u64 = 5;

struct Scratch(PathBuf);
impl Scratch {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("enchu_colhist_{}_{tag}", std::process::id()));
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

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// 表 t (列 v = 履歴あり、 w = 履歴なし) を作り、 WAL 付きにして v に履歴を宣言する。
fn create(db: &Path, versions: bool) -> Arc<Engine> {
    create_sections(db, versions, None)
}

/// [`create`] の、 履歴の区間の大きさ (entry 2^shift 件) を決める版 (古い区間を捨てる試験)。
fn create_sections(db: &Path, versions: bool, shift: Option<u32>) -> Arc<Engine> {
    let p = db.to_str().unwrap();
    let mut eng = if versions { Engine::create_with_cell_version(p, 4096).unwrap() } else { Engine::create_with_capacity(p, 4096).unwrap() };
    eng.define_table("t", ROWS).unwrap();
    eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
    eng.define_himo_in("t", "w", ValueType::Number, 0).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
    match shift {
        Some(k) => assert_eq!(eng.declare_history_with_sections(V, k), Ok(true)),
        None => assert_eq!(eng.declare_history(V), Ok(true)),
    }
    assert_eq!(eng.declare_history(V), Ok(false));
    eng
}

fn reopen(db: &Path) -> Arc<Engine> {
    Engine::open_concurrent_with_oplog(db.to_str().unwrap(), CAP).unwrap()
}

/// 既に使っている WAL の採番が履歴の 20 bit の末尾を越える時も、確定時点を保つ。
#[test]
fn wal_clock_crosses_history_logical_boundary() {
    check_wal_clock_boundary(false);
    check_wal_clock_boundary(true);
}

fn check_wal_clock_boundary(commit_between: bool) {
    let tmp = Scratch::new("logical-carry");
    let path = tmp.db();
    let e = create(&path, false);
    let row = e.entity_in("t").unwrap();
    // 周期の Commit も時計を 1 つ使う。自動の分を止め、間に入る場合もここで順を決める。
    let hold = e.hold_consumer();
    let wall = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64 + 60_000;
    let before = enchudb_oplog::Hlc { wall, logical: (1 << 20) - 2, peer: 0 };
    e.oplog().unwrap().observe_hlc(before);
    e.tie_to(row, V, 1u32);
    let cut = e.history_clock(V).unwrap();
    assert_eq!(cut, enchudb_engine::history::pack(before) + 1);
    assert_eq!(e.value_at(row, V, cut).unwrap().value, Some(1));
    if commit_between {
        let (_, stamp) = e.oplog().unwrap().append_with_hlc(enchudb_oplog::oplog::Op::Commit).unwrap();
        assert_eq!(enchudb_engine::history::pack(stamp), cut + 1);
    }
    e.tie_to(row, V, 2u32);
    drop(hold);
    let second = cut + 1 + u64::from(commit_between);
    let check = |eng: &Engine| {
        assert_eq!(eng.value_at(row, V, cut).unwrap().value, Some(1));
        assert_eq!(eng.pull_at(V, 1, cut).unwrap(), vec![row]);
        let h = eng.history(row, V).unwrap();
        assert_eq!(h.len(), 2);
        assert_eq!(h[0].time, cut);
        assert_eq!(h[1].time, second);
        assert_eq!(eng.value_at(row, V, second - 1).unwrap().value, Some(1));
        assert_eq!(eng.value_at(row, V, second).unwrap().value, Some(2));
    };
    check(&e);
    e.oplog_sync().unwrap();
    drop(e);
    check(&reopen(&path));
}

/// 模型: identity ごとの (時刻, 値) の並び (時刻の順)。 始まり = 宣言の時刻。
#[derive(Default, Clone)]
struct Model {
    horizon: u64,
    /// 古い区間を捨てた (履歴は模型の並びの後ろの部分。 最初は土台のことがある)
    trimmed: bool,
    /// identity → 変更の並び
    cards: BTreeMap<EntityId, Vec<(u64, Option<u64>)>>,
    /// 生きている行
    live: BTreeSet<EntityId>,
    /// 全部の変更の時刻 (全体の順)
    times: Vec<u64>,
    /// identity ごとに、 v への最後の書き込みが変更だったか (同じ値の書き直しなら false: cell の版数は進むが entry は増えない)
    last_changed: BTreeMap<EntityId, bool>,
    /// 値の変わらない書き込みで時計が進んだ時の (identity, 時刻, 値) (書き手は書き直しも entry を足す。 像で前の entry が消えると残りうる)
    rewrites: Vec<(EntityId, u64, Option<u64>)>,
}

impl Model {
    fn cur(&self, e: EntityId) -> Option<u64> {
        self.cards.get(&e).and_then(|c| c.last()).and_then(|x| x.1)
    }
    fn at(&self, e: EntityId, t: u64) -> Option<u64> {
        self.cards.get(&e).and_then(|c| c.iter().rev().find(|x| x.0 <= t)).and_then(|x| x.1)
    }
    fn deck(&self, v: u64, t: u64) -> BTreeSet<EntityId> {
        self.cards.keys().copied().filter(|&e| self.at(e, t) == Some(v)).collect()
    }
}

/// 書き込みの後: 変更なら時計が進んだ時刻を模型に足す (時刻は全体で増える)。 変更でなければ時計は動かない。
fn record(eng: &Engine, m: &mut Model, e: EntityId, new: Option<u64>) {
    let clock = eng.history_clock(V).unwrap();
    let last = m.times.last().copied().unwrap_or(m.horizon);
    m.last_changed.insert(e, m.cur(e) != new);
    if m.cur(e) == new {
        // 変更でない書き込み: 書き手は足して、 繋ぐ時に落とすので時計は進みうる (戻らない)
        assert!(clock >= last, "時計が戻った ({clock} < {last}, 始まり {})", m.horizon);
        if clock > last {
            m.rewrites.push((e, clock, new));
        }
        return;
    }
    assert!(clock > last, "変更の時刻が進まない ({clock} <= {last})");
    m.times.push(clock);
    m.cards.entry(e).or_default().push((clock, new));
}

/// engine の履歴を模型と全部比べる。
fn check(eng: &Engine, m: &Model, rng: &mut Rng) {
    for (&e, card) in &m.cards {
        let h = eng.history(e, V).unwrap();
        let got: Vec<(u64, Option<u64>)> = h.iter().map(|c| (c.time, c.value)).collect();
        // 古い区間を捨てた後: 残した版は模型の並びの後ろ (最初の版は土台 = 捨てた中の最新のことがある)。 回の数は通しの数のまま
        let off = card.len().checked_sub(got.len()).unwrap_or_else(|| panic!("identity {e:#x}: 模型より版が多い {h:?} / {card:?}"));
        assert!(m.trimmed || off == 0, "捨てていないのに版が欠けた (identity {e:#x})");
        assert_eq!(got, card[off..], "identity {e:#x} の変更の一覧 (捨てた後は後ろの部分)");
        for (i, c) in h.iter().enumerate() {
            assert_eq!(c.seq, (off + i) as u64, "更新の回数 (identity {e:#x}, {h:?})");
            assert!(!c.observed, "時刻の分からない entry がある (identity {e:#x}): {h:?}");
            assert!(!c.base || i == 0, "土台は最初の版だけ");
            assert!(!c.base || c.time <= m.horizon, "土台は始まり以前");
            assert_eq!(eng.value_at_seq(e, V, (off + i) as u64).unwrap().map(|x| (x.time, x.value)), Some(card[off + i]), "{i} 回目");
        }
        for j in 0..off {
            assert_eq!(eng.value_at_seq(e, V, j as u64).unwrap(), None, "捨てた回 {j}");
        }
        assert_eq!(eng.value_at_seq(e, V, card.len() as u64).unwrap(), None);
        for &(t, _) in card {
            for tt in [t - 1, t, t + 1] {
                if tt < m.horizon {
                    assert!(matches!(eng.value_at(e, V, tt), Err(HistError::TooOld { .. })));
                    continue;
                }
                assert_eq!(eng.value_at(e, V, tt).unwrap().value, m.at(e, tt), "identity {e:#x} 時点 {tt}");
            }
        }
    }
    // 生きている行の最新 = cell。 版数のある DB は、 最新の entry の時刻 = cell の版数 (WAL の record の HLC を詰めた物。 時刻を
    // 時計から独立に確かめる)
    let hid = eng.himo_id(V).unwrap() as u16;
    for &e in &m.live {
        assert_eq!(eng.get(e, V), m.cur(e), "cell と模型");
        let ver = eng.cell_hlc(e, hid);
        // 詰め直しの土台 (時刻 = 始まり) は cell の版数より後でよい (始まりの時点の値)
        if ver != enchudb_oplog::Hlc::ZERO
            && let Some(last) = m.cards.get(&e).and_then(|c| c.last())
            && last.0 != m.horizon
        {
            let pv = enchudb_engine::history::pack(ver);
            assert!(last.0 <= pv, "identity {e:#x}: 最新の entry の時刻が cell の版数より後");
            if m.last_changed.get(&e) == Some(&true) {
                assert_eq!(
                pv,
                last.0,
                "identity {e:#x}: 最新の entry の時刻と cell の版数 {ver:?} (履歴 {:?})",
                eng.history(e, V).unwrap()
                );
            }
        }
    }
    // 時点 t の値の行集合 (時刻を少し選ぶ + 今)
    let mut ts: Vec<u64> = if m.times.is_empty() { Vec::new() } else { (0..6).map(|_| m.times[rng.below(m.times.len() as u64) as usize]).collect() };
    ts.retain(|&t| t >= m.horizon);
    ts.push(eng.history_clock(V).unwrap());
    ts.push(m.horizon);
    for t in ts {
        for v in 0..VALUES {
            let got: BTreeSet<EntityId> = eng.pull_at(V, v, t).unwrap().into_iter().collect();
            assert_eq!(eng.count_at(V, v, t).unwrap(), got.len());
            assert_eq!(got, m.deck(v, t), "時点 {t} に v = {v} だった行");
        }
    }
}

/// random な操作を `n` 回。 時々閉じて開き直す (`trim` なら時々詰め直す)。
fn run(seed: u64, n: usize, versions: bool) {
    run_with(seed, n, versions, false)
}

fn run_with(seed: u64, n: usize, versions: bool, trim: bool) {
    let s = Scratch::new(&format!("model_{seed}_{versions}_{trim}"));
    let db = s.db();
    // 捨てる試験は区間を 16 件に (1500 回の操作で区間がいくつもできる)
    let mut eng = create_sections(&db, versions, trim.then_some(4));
    let mut m = Model { horizon: eng.history_clock(V).unwrap(), ..Default::default() };
    let mut rng = Rng(seed | 1);
    let mut reused = 0;
    let mut trims = 0;
    let mut slots_seen: BTreeSet<u32> = BTreeSet::new();
    for step in 0..n {
        let k = rng.below(100);
        let pick = |m: &Model, rng: &mut Rng| -> Option<EntityId> {
            (!m.live.is_empty()).then(|| *m.live.iter().nth(rng.below(m.live.len() as u64) as usize).unwrap())
        };
        match k {
            0..=14 => {
                if (m.live.len() as u32) < ROWS {
                    let e = eng.entity_in("t").unwrap();
                    if !slots_seen.insert(eng.eid_slot(e)) {
                        reused += 1;
                    }
                    assert!(!m.cards.contains_key(&e), "新しい行の eid が前の住人と同じ");
                    m.live.insert(e);
                }
            }
            15..=59 => {
                if let Some(e) = pick(&m, &mut rng) {
                    let v = rng.below(VALUES);
                    eng.tie_to(e, V, v as u32);
                    record(&eng, &mut m, e, Some(v));
                }
            }
            60..=67 => {
                if let Some(e) = pick(&m, &mut rng) {
                    eng.untie(e, V);
                    record(&eng, &mut m, e, None);
                }
            }
            68..=77 => {
                if let Some(e) = pick(&m, &mut rng) {
                    eng.tie_to(e, W, rng.below(100) as u32);
                    let cur = m.cur(e);
                    let lc = m.last_changed.get(&e).copied();
                    record(&eng, &mut m, e, cur); // 履歴の無い列: 変更なし
                    match lc {
                        Some(x) => m.last_changed.insert(e, x),
                        None => m.last_changed.remove(&e),
                    };
                }
            }
            78..=88 => {
                if let Some(e) = pick(&m, &mut rng) {
                    eng.try_delete(e).unwrap();
                    record(&eng, &mut m, e, None);
                    m.live.remove(&e);
                }
            }
            89..=94 => check(&eng, &m, &mut rng),
            95..=97 if trim => {
                // 古い区間を捨てる: 今までの変更の時刻のどれか (か今) より古い区間
                let t = if m.times.is_empty() || rng.below(4) == 0 {
                    eng.history_clock(V).unwrap()
                } else {
                    m.times[rng.below(m.times.len() as u64) as usize]
                };
                if let Some(r) = eng.delete_history_before(V, t).unwrap() {
                    assert!(r.starts_at <= t && r.starts_at >= m.horizon, "新しい始まり {} (t {t}, 前 {})", r.starts_at, m.horizon);
                    assert!(r.sections > 0 && r.entries > 0);
                    m.horizon = r.starts_at;
                    m.trimmed = true;
                    trims += 1;
                }
                check(&eng, &m, &mut rng);
            }
            _ => {
                drop(eng);
                eng = reopen(&db);
                assert_eq!(eng.history_declarations(), vec![V.to_string()]);
                // きれいに閉じた後は場所ごとの最新を file から貼る (繋ぎ直さない。 レビュー 1 回目の 1: page の大きさで貼れないと毎回繋ぎ直す)
                assert_eq!(eng.history_heads_loaded(V), Ok(true), "きれいに閉じた後に heads を貼れていない");
                check(&eng, &m, &mut rng);
            }
        }
        if step % 97 == 0 {
            check(&eng, &m, &mut rng);
        }
    }
    check(&eng, &m, &mut rng);
    assert!(reused > 0, "前提: 場所を使い回した");
    assert!(!trim || trims > 0, "前提: 詰め直した");
    let (n_entries, observed, _, _) = eng.history_stats(V).unwrap();
    assert_eq!(observed, 0);
    let total = m.cards.values().map(|c| c.len()).sum::<usize>();
    if m.trimmed {
        // 捨てた区間の entry は数えない (土台は entry でない)
        assert!((n_entries as usize) < total, "{n_entries} / {total}");
    } else {
        assert_eq!(n_entries as usize, total);
    }
}

/// 残す長さ: 詰め直し (始まりより古い変更を始まりの時点の値に畳む) を混ぜても模型と合う。 開き直しも混ぜる (始まりは `{db}/tables` と
/// file の header に残る)。
#[test]
fn model_random_with_trims() {
    for seed in [3, 11, 99] {
        run_with(seed, 1500, true, true);
        run_with(seed + 1, 1500, false, true);
    }
}

#[test]
fn model_random_with_versions() {
    for seed in [1, 7, 42] {
        run(seed, 1500, true);
    }
}

#[test]
fn model_random_without_versions() {
    for seed in [3, 9] {
        run(seed, 1500, false);
    }
}

/// 宣言の時に値のある行は宣言の時刻 (始まり) の entry を持ち、 始まりより前は TooOld。
#[test]
fn declaration_takes_the_values_at_the_horizon() {
    let s = Scratch::new("horizon");
    let p = s.db();
    let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 1024).unwrap();
    eng.define_table("t", 16).unwrap();
    eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
    eng.define_himo_in("t", "w", ValueType::Number, 0).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
    let a = eng.entity_in("t").unwrap();
    let b = eng.entity_in("t").unwrap();
    eng.tie_to(a, V, 3u32);
    eng.declare_history(V).unwrap();
    let h0 = eng.history_clock(V).unwrap();
    let ha = eng.history(a, V).unwrap();
    assert_eq!(ha.len(), 1);
    assert!(ha[0].base && ha[0].time == h0 && ha[0].value == Some(3));
    assert!(eng.history(b, V).unwrap().is_empty());
    assert!(matches!(eng.value_at(a, V, h0 - 1), Err(HistError::TooOld { .. })));
    assert_eq!(eng.value_at(a, V, h0).unwrap().value, Some(3));
    assert_eq!(eng.pull_at(V, 3, h0).unwrap(), vec![a]);
    assert!(matches!(eng.value_at(a, W, h0), Err(HistError::NotDeclared)));
}

/// WAL は任意: WAL の無い session (単独で開く) の書き込み・外す・削除も、 engine の時計 (壁時計の ms と列の時計の大きい方) で
/// 印なしの entry になる。 1 ms の中に多く書いて時計が壁時計より先に出た後に WAL 付きで開いて書いても、 時刻は戻らない。
#[test]
fn walless_session_writes_with_engine_clock() {
    let s = Scratch::new("walless");
    let p = s.db();
    let (a, b) = {
        let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 1024).unwrap();
        eng.define_table("t", 16).unwrap();
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
        let eng = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
        let a = eng.entity_in("t").unwrap();
        let b = eng.entity_in("t").unwrap();
        eng.tie_to(a, V, 1u32);
        eng.declare_history(V).unwrap();
        eng.tie_to(a, V, 2u32);
        (a, b)
    };
    let mut want: Vec<Option<u64>> = vec![Some(1), Some(2)];
    {
        let eng = Engine::open_standalone(p.to_str().unwrap()).unwrap();
        assert_eq!(eng.history_declarations(), vec![V.to_string()]);
        let before = eng.fault_count(FaultKind::NoWal);
        // 1 ms の中に何千回も書く (列の時計が壁時計より先に出る)
        for i in 0..5000u32 {
            eng.tie_to(a, V, 3 + i % 2);
            want.push(Some(u64::from(3 + i % 2)));
        }
        eng.untie(a, V);
        want.push(None);
        eng.tie_to(b, V, 7u32);
        eng.try_delete(b).unwrap();
        assert_eq!(eng.fault_count(FaultKind::NoWal), before, "WAL の無い書き込みを断った");
        let h = eng.history(a, V).unwrap();
        assert!(h.iter().all(|c| !c.observed), "WAL の無い書き込みに 「遅くとも」 の印");
        let hb = eng.history(b, V).unwrap();
        assert_eq!(hb.iter().map(|c| c.value).collect::<Vec<_>>(), vec![Some(7), None]);
        assert!(hb[1].deleted && !hb[1].observed);
    }
    // WAL 付きで開き直して同じ行に書く: 時刻は前の entry より後
    let eng = reopen(&p);
    eng.tie_to(a, V, 9u32);
    want.push(Some(9));
    let h = eng.history(a, V).unwrap();
    assert_eq!(h.iter().map(|c| c.value).collect::<Vec<_>>(), want, "変更の並び");
    for w in h.windows(2) {
        assert!(w[0].time < w[1].time, "時刻が戻った: {:?} → {:?}", w[0], w[1]);
    }
    for (i, c) in h.iter().enumerate() {
        assert_eq!(eng.value_at(a, V, c.time).unwrap().value, c.value, "{i} 回目の時点の値");
        assert_eq!(c.seq, i as u64);
    }
}

/// WAL の無い session の書き込みの時刻 (engine の時計) が壁時計より先に出ていても、 後で WAL 付きで開いて書いた時刻はそれより後
/// (`observe_history_clock` が WAL の時計を履歴の時計より先へ進める)。 engine の時計を 60 秒先に出して作る (crashsim の build だけ)。
#[test]
#[cfg(feature = "crashsim")]
fn wal_clock_moves_past_a_history_clock_ahead_of_the_wall() {
    let s = Scratch::new("skew");
    let p = s.db();
    let a = {
        let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 1024).unwrap();
        eng.define_table("t", 16).unwrap();
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
        let eng = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
        let a = eng.entity_in("t").unwrap();
        eng.tie_to(a, V, 1u32);
        eng.declare_history(V).unwrap();
        a
    };
    {
        let eng = Engine::open_standalone(p.to_str().unwrap()).unwrap();
        eng.history_test_skew_clock(V, 60_000).unwrap();
        eng.tie_to(a, V, 2u32);
        eng.tie_to(a, V, 3u32);
    }
    let eng = reopen(&p);
    eng.tie_to(a, V, 4u32);
    let h = eng.history(a, V).unwrap();
    assert_eq!(h.iter().map(|c| c.value).collect::<Vec<_>>(), vec![Some(1), Some(2), Some(3), Some(4)], "変更の並び");
    for w in h.windows(2) {
        assert!(w[0].time < w[1].time, "時刻が戻った: {:?} → {:?}", w[0], w[1]);
    }
    assert_eq!(eng.value_at(a, V, eng.history_clock(V).unwrap()).unwrap().value, Some(4));
}

/// 時刻を運ばない道 (行を畳む `merge_entity_into`) の書き込みは engine の時計で置く: WAL の時計もそこまで進め、 後の WAL の書き込みの
/// 時刻が前にならない (前は WAL の時計を進めず、 engine の時計が壁時計より先に出ていると変更の並びの時刻が戻った: レビュー B13)。
#[test]
#[cfg(feature = "crashsim")]
fn engine_clock_writes_move_the_wal_clock() {
    let s = Scratch::new("mergeclock");
    let p = s.db();
    let eng = create(&p, false);
    let (a, b) = (eng.entity_in("t").unwrap(), eng.entity_in("t").unwrap());
    eng.tie_to(b, V, 5u32);
    eng.history_test_skew_clock(V, 60_000).unwrap();
    assert!(eng.merge_entity_into(b, a).unwrap() > 0, "前提: 畳んで a に値が入った");
    eng.tie_to(a, V, 6u32);
    let h = eng.history(a, V).unwrap();
    assert_eq!(h.iter().map(|c| c.value).collect::<Vec<_>>(), vec![Some(5), Some(6)], "変更の並び {h:?}");
    assert!(h[0].time < h[1].time, "時刻が戻った: {h:?}");
    assert_eq!(eng.value_at(a, V, eng.history_clock(V).unwrap()).unwrap().value, Some(6));
}

/// 写した DB にも履歴が付いて行く: 開いている engine の `snapshot_export` と、 閉じた DB の `copy_db_dir`。 写し先を開くと宣言があり、
/// 行ごとの変更の並びと時点 t の値・値の行集合が元と同じ。
#[test]
fn copies_carry_the_history() {
    let s = Scratch::new("copies");
    let p = s.db();
    let eng = create(&p, false);
    let rows: Vec<EntityId> = (0..200).map(|_| eng.entity_in("t").unwrap()).collect();
    let mut rng = Rng(5);
    for _ in 0..3000 {
        let e = rows[rng.below(rows.len() as u64) as usize];
        eng.tie_to(e, V, rng.below(VALUES) as u32);
    }
    let mid = eng.history_clock(V).unwrap();
    for _ in 0..1000 {
        let e = rows[rng.below(rows.len() as u64) as usize];
        eng.tie_to(e, V, rng.below(VALUES) as u32);
    }
    let want: Vec<Vec<enchudb_engine::history::Change>> = rows.iter().map(|&e| eng.history(e, V).unwrap()).collect();
    let mut want_deck = eng.pull_at(V, 1, mid).unwrap();
    want_deck.sort_unstable();
    let snap = s.0.join("snap");
    eng.snapshot_export(snap.to_str().unwrap()).unwrap();
    drop(eng);
    let copy = s.0.join("copy");
    enchudb_engine::copy_db_dir(&p, &copy).unwrap();
    for dst in [&snap, &copy] {
        let c = reopen(dst);
        assert_eq!(c.history_declarations(), vec![V.to_string()], "{}: 宣言", dst.display());
        for (i, &e) in rows.iter().enumerate() {
            assert_eq!(c.history(e, V).unwrap(), want[i], "{}: 行 {e:#x} の変更の並び", dst.display());
            assert_eq!(c.value_at(e, V, mid).unwrap().value, want[i].iter().rev().find(|ch| ch.time <= mid).and_then(|ch| ch.value));
        }
        let mut d = c.pull_at(V, 1, mid).unwrap();
        d.sort_unstable();
        assert_eq!(d, want_deck, "{}: 時点 t の値の行集合", dst.display());
    }
}

/// cell を書けなかった書き込み: entry は cell より先に足してあるので、 履歴を cell の値に 「遅くとも」 で戻す (時刻は列の時計 = 書けな
/// かった書き込みより後)。 集まりの最新 = cell、 戻しの entry は書けなかった書き込みの後ろ。 書けなかった事にする口は crashsim の build だけ。
#[test]
#[cfg(feature = "crashsim")]
fn failed_cell_write_rolls_the_history_back_to_the_cell() {
    let s = Scratch::new("failcell");
    let p = s.db();
    let eng = create(&p, false);
    let a = eng.entity_in("t").unwrap();
    eng.tie_to(a, V, 1u32);
    eng.tie_to(a, V, 2u32);
    eng.history_test_fail_next_cell_write(V).unwrap();
    eng.tie_to(a, V, 3u32);
    assert_eq!(eng.get(a, V), Some(2), "cell は書けなかった");
    let h = eng.history(a, V).unwrap();
    let vals: Vec<Option<u64>> = h.iter().map(|c| c.value).collect();
    assert_eq!(vals, vec![Some(1), Some(2), Some(3), Some(2)], "書けなかった書き込みの後に cell の値へ戻す");
    assert!(h[3].observed, "戻しの entry は 「遅くとも」");
    for w in h.windows(2) {
        assert!(w[0].time < w[1].time, "時刻が戻った: {:?} → {:?}", w[0], w[1]);
    }
    assert_eq!(eng.value_at(a, V, eng.history_clock(V).unwrap()).unwrap().value, Some(2));
    eng.tie_to(a, V, 4u32);
    assert_eq!(eng.history(a, V).unwrap().last().unwrap().value, Some(4));
}

/// 宣言した列が 2 本ある行を消す (WAL 付き): 書きかけを 2 本とも数えて 2 本とも終える。 終えないと確定の線 (`history_clock`) が
/// 止まり、 後の書き込みの時点が読めなくなる。
#[test]
fn deleting_a_row_with_two_declared_columns_settles_both() {
    let s = Scratch::new("tworow");
    let p = s.db();
    let eng = create(&p, false);
    assert_eq!(eng.declare_history("t.w"), Ok(true));
    let a = eng.entity_in("t").unwrap();
    let b = eng.entity_in("t").unwrap();
    eng.tie_to(a, V, 1u32);
    eng.tie_to(a, "t.w", 2u32);
    eng.try_delete(a).unwrap();
    eng.tie_to(b, V, 3u32);
    eng.tie_to(b, "t.w", 4u32);
    for (col, want) in [(V, 3u64), ("t.w", 4)] {
        let clock = eng.history_clock(col).unwrap();
        let last = eng.history(b, col).unwrap().last().unwrap().time;
        assert!(clock >= last, "{col}: 確定の線 {clock} が後の書き込み {last} に届かない (書きかけが残っている)");
        assert_eq!(eng.value_at(b, col, clock).unwrap().value, Some(want));
        let h = eng.history(a, col).unwrap();
        assert!(h.last().unwrap().deleted, "{col}: 消した行の最後は削除");
    }
}

/// 宣言の無い DB の `{db}/tables` に HIS1 は無い。 宣言を外すと消え、 file も消える。
#[test]
fn tables_file_carries_his1_only_when_declared() {
    let s = Scratch::new("his1");
    let p = s.db();
    let eng = create(&p, false);
    let tables = p.join("tables");
    let with = std::fs::read(&tables).unwrap();
    assert!(with.windows(4).any(|w| w == b"HIS1"));
    assert!(p.join("hist").join(format!("{:04}.seg", eng.himo_id(V).unwrap())).exists());
    assert_eq!(eng.drop_history(V), Ok(true));
    assert_eq!(eng.drop_history(V), Ok(false));
    let without = std::fs::read(&tables).unwrap();
    assert!(!without.windows(4).any(|w| w == b"HIS1"));
    assert!(!p.join("hist").join(format!("{:04}.seg", eng.himo_id(V).unwrap())).exists());
    drop(eng);
    let eng = reopen(&p);
    assert!(eng.history_declarations().is_empty());
    assert!(matches!(eng.history(1, V), Err(HistError::NotDeclared)));
}

/// 宣言の可否と順序。 履歴のある DB は sync を有効にできない。
#[test]
fn declarations_that_are_refused() {
    let s = Scratch::new("refuse");
    let p = s.db();
    let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 1024).unwrap();
    eng.define_table("t", 16).unwrap();
    eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
    eng.define_himo_in("t", "l", ValueType::Leaf, 0).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    assert_eq!(eng.declare_history("t.l"), Ok(true));
    assert!(eng.declare_history("nope").is_err());
    eng.declare_history(V).unwrap();
    // sync は宣言より先に有効にする (宣言した後の sync の有効化は断る)
    assert!(eng.enable_sync_tables().is_err(), "宣言した後に sync を有効にした");
    let s2 = Scratch::new("refuse_sync");
    let p2 = s2.db();
    let mut e2 = Engine::create_with_capacity(p2.to_str().unwrap(), 1024).unwrap();
    e2.define_table("t", 16).unwrap();
    e2.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
    e2.enable_sync_tables().unwrap();
    assert_eq!(e2.declare_history(V), Ok(true), "sync する DB (sync を先に有効にした) は宣言できる");
}

/// レビュー 1 回目の 2: WAL の無い session の途中の flush は 「きれいに閉じた」 の印を立てる。 その後に書いて (閉じずに) 落ちても、
/// 次に開く時に前の heads を貼らない (書き手で開いた時に heads の file を外す)。
#[test]
fn standalone_flush_then_crash_keeps_history() {
    // 子 process: 単独で開いて flush した後に書き、 閉じずに落ちる (abort)
    if let Ok(dir) = std::env::var("COLHIST_FLUSHCRASH_CHILD") {
        let a: EntityId = std::env::var("COLHIST_ROW").unwrap().parse().unwrap();
        let mut eng = Engine::open_standalone(&dir).unwrap();
        eng.flush().unwrap();
        eng.tie_to(a, V, 2u32);
        eng.tie_to(a, V, 3u32);
        die();
    }
    let s = Scratch::new("flushcrash");
    let p = s.db();
    let a = {
        let eng = create(&p, false);
        let a = eng.entity_in("t").unwrap();
        eng.tie_to(a, V, 1u32);
        a
    };
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "standalone_flush_then_crash_keeps_history", "--nocapture", "--test-threads", "1"])
        .env("COLHIST_FLUSHCRASH_CHILD", p.to_str().unwrap())
        .env("COLHIST_ROW", a.to_string())
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let eng = Engine::open_standalone(p.to_str().unwrap()).unwrap();
    assert_eq!(eng.get(a, V), Some(3), "前提: 子の書き込みが cell に在る");
    assert_eq!(eng.history_heads_loaded(V), Ok(false), "落ちた後に前の heads を貼った");
    let vals: Vec<Option<u64>> = eng.history(a, V).unwrap().iter().map(|c| c.value).collect();
    assert_eq!(vals, vec![Some(1), Some(2), Some(3)]);
    assert_eq!(eng.value_at(a, V, u64::MAX >> 1).unwrap().value, Some(3));
}

/// レビュー 1 回目の 4: 宣言の後に engine の枠を伸ばしても、 伸ばした場所の行の履歴が読める。
#[test]
fn grow_after_declare() {
    let s = Scratch::new("grow");
    let p = s.db();
    let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 64).unwrap();
    eng.define_table("t", 32).unwrap();
    eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
    eng.declare_history(V).unwrap();
    eng.grow_entity_cap(100_000).unwrap();
    let mut last = None;
    for _ in 0..5000 {
        let e = eng.entity_in("t").unwrap();
        eng.tie_to(e, V, 4u32);
        last = Some(e);
    }
    let e = last.unwrap();
    assert!(eng.eid_slot(e) >= 64, "前提: 伸ばした場所の行");
    assert_eq!(eng.history(e, V).unwrap().len(), 1);
    assert_eq!(eng.value_at(e, V, eng.history_clock(V).unwrap()).unwrap().value, Some(4));
    assert_eq!(eng.fault_count(FaultKind::DiskSpace), 0);
}

/// レビュー 1 回目の 8: readonly で開いた process は、 書き手が開いている (heads の file が無い) 間は答えない。
#[test]
fn readonly_without_heads_refuses() {
    let s = Scratch::new("ro");
    let p = s.db();
    let eng = create(&p, false);
    let a = eng.entity_in("t").unwrap();
    eng.tie_to(a, V, 1u32);
    eng.oplog_sync().unwrap();
    let ro = Engine::open_readonly(p.to_str().unwrap()).unwrap();
    assert_eq!(ro.history(a, V), Err(HistError::Unavailable));
    drop(ro);
    drop(eng);
    let ro = Engine::open_readonly(p.to_str().unwrap()).unwrap();
    assert_eq!(ro.history(a, V).unwrap().len(), 1, "きれいに閉じた後は読める");
}

/// レビュー 1 回目の 5: 宣言は書き手と並んでも、 宣言の後の全部の行で集まりの最新 = cell。 行 5 万 (宣言が書き手を止める間を
/// 長くする) × 3 回。 止まった書き手は 「履歴なし」 を見て cell を書いた後に見直す / 始まりより前の時刻を始まりに寄せる、 のどちらかを通る。
#[test]
fn declare_while_writers_run() {
    for round in 0..3u64 {
        let s = Scratch::new(&format!("declrace{round}"));
        let p = s.db();
        let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 65_536).unwrap();
        eng.define_table("t", 60_000).unwrap();
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
        let eng = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
        let rows: Vec<EntityId> = (0..50_000).map(|_| eng.entity_in("t").unwrap()).collect();
        for &e in &rows {
            eng.tie_to(e, V, 0u32);
        }
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hs: Vec<_> = (0..3u64)
            .map(|k| {
                let (eng, rows, stop) = (eng.clone(), rows.clone(), stop.clone());
                std::thread::spawn(move || {
                    let mut r = Rng(k * 7919 + round * 31 + 1);
                    for _ in 0..WRITER_CAP {
                        if stop.load(std::sync::atomic::Ordering::Relaxed) {
                            break;
                        }
                        let e = rows[r.below(rows.len() as u64) as usize];
                        eng.tie_to(e, V, r.below(VALUES) as u32);
                    }
                })
            })
            .collect();
        std::thread::sleep(std::time::Duration::from_millis(20));
        eng.declare_history(V).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        hs.into_iter().for_each(|h| h.join().unwrap());
        for &e in &rows {
            let h = eng.history(e, V).unwrap();
            assert_eq!(h.last().and_then(|c| c.value), eng.get(e, V), "row {e:#x}: 集まりの最新と cell ({h:?})");
            for w in h.windows(2) {
                assert!(w[0].time <= w[1].time);
            }
        }
    }
}

/// レビュー 1 回目の 5 (WAL の無い書き手): 単独で開いた engine を書き手 3 本で共有し、 その間に宣言する。 WAL の無い書き手は 「WAL に積む前」
/// の門を通らないので、 宣言が止める前に 「履歴なし」 を見て cell の lock で止まり、 放された後に見直して足す。
#[test]
fn declare_while_walless_writers_run() {
    for round in 0..3u64 {
        let s = Scratch::new(&format!("declrace_sa{round}"));
        let p = s.db();
        let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 65_536).unwrap();
        eng.define_table("t", 60_000).unwrap();
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
        let rows: Vec<EntityId> = (0..50_000).map(|_| eng.entity_in("t").unwrap()).collect();
        for &e in &rows {
            eng.tie_to(e, V, 0u32);
        }
        let eng = Arc::new(eng);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hs: Vec<_> = (0..3u64)
            .map(|k| {
                let (eng, rows, stop) = (eng.clone(), rows.clone(), stop.clone());
                std::thread::spawn(move || {
                    let mut r = Rng(k * 7919 + round * 31 + 5);
                    for _ in 0..WRITER_CAP {
                        if stop.load(std::sync::atomic::Ordering::Relaxed) {
                            break;
                        }
                        let e = rows[r.below(rows.len() as u64) as usize];
                        eng.tie_to(e, V, r.below(VALUES) as u32);
                    }
                })
            })
            .collect();
        std::thread::sleep(std::time::Duration::from_millis(20));
        eng.declare_history(V).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        hs.into_iter().for_each(|h| h.join().unwrap());
        for &e in &rows {
            let h = eng.history(e, V).unwrap();
            assert_eq!(h.last().and_then(|c| c.value), eng.get(e, V), "row {e:#x}: 集まりの最新と cell ({h:?})");
        }
    }
}

/// WAL の無い書き手 3 本が書いている間に読み手が末尾を繋ぐ (裏の係と並ぶ)。 書き終えた後、 各行の集まりの最新 = cell、 時刻は増え、
/// 値の変わらない entry は無い。
#[test]
fn reads_link_while_walless_writers_run() {
    for round in 0..3u64 {
        let s = Scratch::new(&format!("lazyrace{round}"));
        let p = s.db();
        let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 65_536).unwrap();
        eng.define_table("t", 60_000).unwrap();
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
        let rows: Vec<EntityId> = (0..20_000).map(|_| eng.entity_in("t").unwrap()).collect();
        eng.declare_history(V).unwrap();
        let eng = Arc::new(eng);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hs: Vec<_> = (0..3u64)
            .map(|k| {
                let (eng, rows, stop) = (eng.clone(), rows.clone(), stop.clone());
                std::thread::spawn(move || {
                    let mut r = Rng(k * 7919 + round * 31 + 9);
                    for _ in 0..WRITER_CAP {
                        if stop.load(std::sync::atomic::Ordering::Relaxed) {
                            break;
                        }
                        let e = rows[r.below(rows.len() as u64) as usize];
                        eng.tie_to(e, V, r.below(VALUES) as u32);
                    }
                })
            })
            .collect();
        std::thread::sleep(std::time::Duration::from_millis(30));
        let _ = eng.history(rows[0], V).unwrap(); // 読み = 末尾を繋ぐ (係と並ぶ)
        std::thread::sleep(std::time::Duration::from_millis(30));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        hs.into_iter().for_each(|h| h.join().unwrap());
        for &e in &rows {
            let h = eng.history(e, V).unwrap();
            if h.last().and_then(|c| c.value) != eng.get(e, V) {
                eprintln!("RAW {e:#x}: {:?}", eng.history_raw(e, V));
            }
            assert_eq!(h.last().and_then(|c| c.value), eng.get(e, V), "row {e:#x}: 集まりの最新と cell ({h:?})");
            for w in h.windows(2) {
                assert!(w[0].time < w[1].time, "row {e:#x}: 時刻の順");
                assert_ne!(w[0].value, w[1].value, "row {e:#x}: 値の変わらない entry");
            }
        }
    }
}

/// レビュー 1 回目の 4: 宣言の後に語の回収を有効にさせない (Tag の列の番号が使い回されると、 履歴の値が別の語を指す)。
#[test]
fn vocab_reclaim_after_declare_is_refused() {
    let s = Scratch::new("reclaim");
    let p = s.db();
    let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 1024).unwrap();
    eng.define_table("t", 16).unwrap();
    eng.define_himo_in("t", "g", ValueType::Tag, 0).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
    eng.declare_history("t.g").unwrap();
    assert!(eng.enable_vocab_reclaim().is_err(), "履歴の Tag の列があるのに語の回収を有効にした");
}

/// 並んだ書き手 (4 本、 重なる行): 終わった後に、 各行の集まりの最新 = cell、 時刻は鎖の上で増える、 時点 t の値の行集合は 1 行の読みと合う。
#[test]
fn concurrent_writers() {
    let s = Scratch::new("conc");
    let p = s.db();
    let eng = create(&p, false);
    let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
    // 書いている間に 「確定の線」 の時点で読んだ答えを控え、 書き終わった後に読み直して同じこと (レビュー 1 回目の 6)
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sampler = {
        let (eng, rows, done) = (eng.clone(), rows.clone(), done.clone());
        std::thread::spawn(move || {
            // (時点, 確定の線, 値の行集合, 行ごとの値)
            type Seen = (u64, u64, BTreeSet<EntityId>, Vec<Option<u64>>);
            let mut seen: Vec<Seen> = Vec::new();
            let mut k = 0u64;
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                let c = eng.history_clock(V).unwrap();
                let v = k % VALUES;
                let deck: BTreeSet<EntityId> = eng.pull_at(V, v, c).unwrap().into_iter().collect();
                let vals: Vec<Option<u64>> = rows.iter().map(|&e| eng.value_at(e, V, c).unwrap().value).collect();
                seen.push((c, v, deck, vals));
                k += 1;
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            seen
        })
    };
    let hs: Vec<_> = (0..4u64)
        .map(|k| {
            let (eng, rows) = (eng.clone(), rows.clone());
            std::thread::spawn(move || {
                let mut r = Rng(k * 104_729 + 3);
                for i in 0..20_000 {
                    let e = rows[r.below(rows.len() as u64) as usize];
                    if i % 17 == 0 {
                        eng.untie(e, V);
                    } else {
                        eng.tie_to(e, V, r.below(VALUES) as u32);
                    }
                }
            })
        })
        .collect();
    hs.into_iter().for_each(|h| h.join().unwrap());
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    let seen = sampler.join().unwrap();
    assert!(seen.len() > 3, "前提: 書いている間に読めた");
    for (c, v, deck, vals) in &seen {
        let now: BTreeSet<EntityId> = eng.pull_at(V, *v, *c).unwrap().into_iter().collect();
        assert_eq!(&now, deck, "確定の線 {c} の値の行集合 v = {v} が後から変わった");
        let now_vals: Vec<Option<u64>> = rows.iter().map(|&e| eng.value_at(e, V, *c).unwrap().value).collect();
        assert_eq!(&now_vals, vals, "確定の線 {c} の値が後から変わった");
    }
    let mut times = Vec::new();
    for &e in &rows {
        let h = eng.history(e, V).unwrap();
        assert_eq!(h.last().and_then(|c| c.value), eng.get(e, V));
        for w in h.windows(2) {
            assert!(w[0].time < w[1].time, "row {e:#x}: 時刻の順");
            assert_ne!(w[0].value, w[1].value, "row {e:#x}: 値の変わらない entry");
        }
        times.extend(h.iter().map(|c| c.time));
    }
    times.sort_unstable();
    for t in times.iter().step_by(times.len() / 50 + 1) {
        for v in 0..VALUES {
            let got: BTreeSet<EntityId> = eng.pull_at(V, v, *t).unwrap().into_iter().collect();
            let want: BTreeSet<EntityId> = rows.iter().copied().filter(|&e| eng.value_at(e, V, *t).unwrap().value == Some(v)).collect();
            assert_eq!(got, want, "時点 {t} v = {v}");
        }
    }
}

// ─────────────────────────── 電源断 ───────────────────────────

#[cfg(all(feature = "crashsim", unix))]
mod power_loss {
    use super::*;
    use enchudb_engine::engine::write_out_hook::{self, Phase};
    use enchudb_oplog::crashsim::{self, Mode};
    use std::sync::Mutex;

    static SERIAL: Mutex<()> = Mutex::new(());

    struct Stop;
    impl Drop for Stop {
        fn drop(&mut self) {
            write_out_hook::set(None);
            crashsim::stop();
        }
    }

    /// 像を開いて確かめる: (1) 生きている行の集まりの最新 = cell、 (2) 各 identity の entry のうち 「遅くとも」 でない物は、 模型の
    /// 並びの (時刻, 値) の部分列で時刻の順、 (3) `sure` (oplog を書き出した後の模型) の変更は 「遅くとも」 でない entry で全部ある。
    fn check_image(img: &Path, m: &Model, sure: &Model) -> (u64, u64) {
        let eng = reopen(img);
        let mut observed = 0;
        for (&e, card) in &m.cards {
            let h = eng.history(e, V).unwrap();
            let exact: Vec<(u64, Option<u64>)> = h.iter().filter(|c| !c.observed).map(|c| (c.time, c.value)).collect();
            observed += h.iter().filter(|c| c.observed).count() as u64;
            let mut it = card.iter();
            for x in &exact {
                assert!(it.any(|y| y == x), "identity {e:#x}: entry {x:?} は模型に無い / 順が違う (像の entry {exact:?} / 模型 {card:?})");
            }
            if let Some(sc) = sure.cards.get(&e) {
                for x in sc {
                    assert!(exact.contains(x), "identity {e:#x}: oplog を書き出した後の変更 {x:?} が無い (像 {exact:?})");
                }
            }
            for w in h.windows(2) {
                assert!(w[0].time < w[1].time, "時刻の順");
            }
            for (i, c) in h.iter().enumerate() {
                assert_eq!(c.seq, i as u64);
            }
        }
        // 生きている行: 集まりの最新 = cell (像で生きている行を数える: 模型の生きている行のうち像に居る物)
        let mut checked = 0;
        for (&e, _) in &m.cards {
            let cell = eng.get(e, V);
            let h = eng.history(e, V).unwrap();
            let last = h.last().and_then(|c| c.value);
            if eng.is_live(e) {
                assert_eq!(last, cell, "identity {e:#x}: 集まりの最新と cell {h:?} marks {:?} raw {:?}", eng.history_marks(V), eng.history_raw(e, V));
                checked += 1;
            } else {
                assert_eq!(last, None, "identity {e:#x}: 消えた行の最新に値が残る {h:?} marks {:?} raw {:?} slot-live {}", eng.history_marks(V), eng.history_raw(e, V), eng.is_live(e));
            }
        }
        let (_, obs, _, _) = eng.history_stats(V).unwrap();
        assert!(obs >= observed, "列の 「遅くとも」 の数 {obs} < identity ごとの和 {observed}");
        deck_agrees(&eng, m);
        deck_agrees(&eng, m);
        drop(eng);
        (observed, checked)
    }

    /// 像を開いた engine で、 時点 t の値の行集合が各 identity の時点 t の値と合う (値の行集合と 1 行の読みが同じ履歴を見ている)。
    fn deck_agrees(eng: &Engine, m: &Model) {
        let mut ts: Vec<u64> = m.times.iter().step_by(37).copied().collect();
        ts.push(eng.history_clock(V).unwrap());
        for t in ts {
            for v in 0..VALUES {
                let got: BTreeSet<EntityId> = eng.pull_at(V, v, t).unwrap().into_iter().collect();
                assert_eq!(eng.count_at(V, v, t).unwrap(), got.len());
                let want: BTreeSet<EntityId> =
                    m.cards.keys().copied().filter(|&e| eng.value_at(e, V, t).unwrap().value == Some(v)).collect();
                if got != want {
                    for e in got.symmetric_difference(&want) {
                        eprintln!(
                            "diff {e:#x}: live={} cell={:?} hist={:?}",
                            eng.is_live(*e),
                            eng.get(*e, V),
                            eng.history(*e, V).unwrap()
                        );
                    }
                }
                assert_eq!(got, want, "像: 時点 {t} の値の行集合 v = {v} と 1 行の読み");
            }
        }
    }

    /// 書く → oplog を書き出す (sure) → 書く → 書き出しの `phase` で像を撮る、 を `mode` で。
    fn image_at(phase: Phase, mode: Mode, versions: bool, seed: u64) -> (u64, u64) {
        let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let s = Scratch::new(&format!("pl_{phase:?}_{versions}_{seed}"));
        let db = s.db();
        std::fs::create_dir_all(&s.0).unwrap();
        crashsim::start();
        let _stop = Stop;
        let eng = create(&db, versions);
        let mut m = Model { horizon: eng.history_clock(V).unwrap(), ..Default::default() };
        let mut rng = Rng(seed | 1);
        let mut rows = Vec::new();
        for _ in 0..ROWS {
            let e = eng.entity_in("t").unwrap();
            m.live.insert(e);
            rows.push(e);
        }
        let mut step = |eng: &Engine, m: &mut Model, rng: &mut Rng| {
            let live: Vec<EntityId> = m.live.iter().copied().collect();
            if live.is_empty() {
                let e = eng.entity_in("t").unwrap();
                m.live.insert(e);
                return;
            }
            let e = live[rng.below(live.len() as u64) as usize];
            match rng.below(10) {
                0 => {
                    eng.try_delete(e).unwrap();
                    record(eng, m, e, None);
                    m.live.remove(&e);
                    if let Ok(n) = eng.entity_in("t") {
                        m.live.insert(n);
                    }
                }
                1 => {
                    eng.untie(e, V);
                    record(eng, m, e, None);
                }
                _ => {
                    let v = rng.below(VALUES);
                    eng.tie_to(e, V, v as u32);
                    record(eng, m, e, Some(v));
                }
            }
        };
        for _ in 0..200 {
            step(&eng, &mut m, &mut rng);
        }
        eng.oplog_sync().unwrap();
        let sure = m.clone();
        for _ in 0..200 {
            step(&eng, &mut m, &mut rng);
        }
        let img = s.0.join("img");
        {
            let (live, img) = (db.clone(), img.join("db"));
            let once = Mutex::new(true);
            write_out_hook::set(Some(Arc::new(move |p: Phase| {
                if p == phase && std::thread::current().name() == Some("hist-sync") && std::mem::take(&mut *once.lock().unwrap()) {
                    crashsim::capture(&live, &img, mode).unwrap();
                }
            })));
            let e2 = eng.clone();
            std::thread::Builder::new().name("hist-sync".into()).spawn(move || e2.oplog_sync().unwrap()).unwrap().join().unwrap();
            write_out_hook::set(None);
        }
        // 書き出しが返った後の像 (checkpoint を進めた後)
        let after = s.0.join("after");
        crashsim::capture(&db, &after.join("db"), mode).unwrap();
        crashsim::stop();
        drop(eng);
        assert!(img.join("db").exists(), "前提: 段 {phase:?} で像を撮れた");
        let a = check_image(&img.join("db"), &m, &sure);
        // 書き出しの後の像は、 全部の変更が 「遅くとも」 でなく残る
        let b = check_image(&after.join("db"), &m, &m);
        assert_eq!(b.0, 0, "書き出しの後の像に 「遅くとも」 の entry");
        a
    }

    /// 書き出しをせずに撮る像 (WAL も本体も OS が勝手に書いた page だけ届く): 履歴の page が WAL の record より先に届いた書き込み
    /// (再生されない) や、 本体の cell だけ届いた書き込みを、 開く時の突き合わせが cell に揃える。
    fn image_without_sync(seed: u64, versions: bool) -> (u64, u64) {
        let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let s = Scratch::new(&format!("nosync_{versions}_{seed}"));
        let db = s.db();
        crashsim::start();
        let _stop = Stop;
        let eng = create(&db, versions);
        let mut m = Model { horizon: eng.history_clock(V).unwrap(), ..Default::default() };
        let mut rng = Rng(seed | 1);
        for _ in 0..ROWS {
            let e = eng.entity_in("t").unwrap();
            m.live.insert(e);
        }
        let mut sure = None;
        for i in 0..400 {
            if i == 150 {
                eng.oplog_sync().unwrap();
                sure = Some(m.clone());
            }
            let live: Vec<EntityId> = m.live.iter().copied().collect();
            let e = live[rng.below(live.len() as u64) as usize];
            match rng.below(10) {
                0 => {
                    eng.try_delete(e).unwrap();
                    record(&eng, &mut m, e, None);
                    m.live.remove(&e);
                    let n = eng.entity_in("t").unwrap();
                    m.live.insert(n);
                }
                1 => {
                    eng.untie(e, V);
                    record(&eng, &mut m, e, None);
                }
                _ => {
                    let v = rng.below(VALUES);
                    eng.tie_to(e, V, v as u32);
                    record(&eng, &mut m, e, Some(v));
                }
            }
        }
        let img = s.0.join("img").join("db");
        crashsim::capture(&db, &img, Mode::Mixed { seed }).unwrap();
        crashsim::stop();
        let slot_of = |e: EntityId| eng.eid_slot(e);
        // 本当に在った書き込み: (場所, 時刻, 値)
        let mut real: BTreeSet<(u32, u64, Option<u64>)> =
            m.cards.iter().flat_map(|(&e, c)| c.iter().map(move |&(t, v)| (e, t, v))).map(|(e, t, v)| (slot_of(e), t, v)).collect();
        real.extend(m.rewrites.iter().map(|&(e, t, v)| (slot_of(e), t, v)));
        let slots: BTreeMap<EntityId, u32> = m.cards.keys().map(|&e| (e, slot_of(e))).collect();
        drop(eng);
        check_image_loose(&img, &m, sure.as_ref().unwrap(), &real, &slots)
    }

    /// 書き出しをしない像は、 場所の世代の上げが届かずに使い回した行が前の identity に見えることがある (engine の identity がそうなる)。
    /// そこで: 「遅くとも」 でない entry は本当に在った書き込み (場所・時刻・値) であること、 時刻の順、 生きている行の最新 = cell、
    /// 消えた行の最新に値が無いこと、 oplog を書き出した時までの変更が全部あること。
    fn check_image_loose(
        img: &Path,
        m: &Model,
        sure: &Model,
        real: &BTreeSet<(u32, u64, Option<u64>)>,
        slots: &BTreeMap<EntityId, u32>,
    ) -> (u64, u64) {
        let eng = reopen(img);
        let mut observed = 0;
        let mut checked = 0;
        for (&e, _) in &m.cards {
            let h = eng.history(e, V).unwrap();
            observed += h.iter().filter(|c| c.observed).count() as u64;
            for c in h.iter().filter(|c| !c.observed) {
                assert!(real.contains(&(slots[&e], c.time, c.value)), "identity {e:#x}: entry {c:?} は在った書き込みでない");
            }
            for w in h.windows(2) {
                assert!(w[0].time < w[1].time, "時刻の順");
            }
            if let Some(sc) = sure.cards.get(&e) {
                let exact: Vec<(u64, Option<u64>)> = h.iter().filter(|c| !c.observed).map(|c| (c.time, c.value)).collect();
                for x in sc {
                    assert!(exact.contains(x), "identity {e:#x}: oplog を書き出した後の変更 {x:?} が無い (像 {exact:?})");
                }
            }
            let last = h.last().and_then(|c| c.value);
            if eng.is_live(e) {
                assert_eq!(last, eng.get(e, V), "identity {e:#x}: 集まりの最新と cell {h:?} marks {:?} raw {:?}", eng.history_marks(V), eng.history_raw(e, V));
                checked += 1;
            } else {
                assert_eq!(last, None, "identity {e:#x}: 消えた行の最新に値が残る {h:?} marks {:?} raw {:?} slot-live {}", eng.history_marks(V), eng.history_raw(e, V), eng.is_live(e));
            }
        }
        drop(eng);
        (observed, checked)
    }

    /// 像の試験は自分だけの子 process で回す。 記録 (`crashsim::start`) は process の全部の書き出しを inode ごとに控えるので、 並んで
    /// 走る他の試験が消した file の inode を像の DB の新しい file が引き継ぐと、 他の試験の控えが像に写る (他の DB の行が値の行集合に出た)
    fn alone(test: &str) -> bool {
        if std::env::var("COLHIST_PL_CHILD").is_ok() {
            return false;
        }
        let st = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture", "--test-threads", "1"])
            .env("COLHIST_PL_CHILD", "1")
            .status()
            .unwrap();
        assert!(st.success(), "子 process の {test} が落ちた ({st})");
        true
    }

    /// WAL の無い書き手が書いている間に写す: 写しの各行の履歴に、 実在しない戻り (後の値の後に前の値の 「遅くとも」) が無い。 写す途中
    /// (top level の entry を 1 つ写すごと) に全部の行を書き換える。 履歴 (`hist/`) を先に写すので、 cell は履歴と同じか後 (前は写す順が
    /// 決まらず、 cell を先に写すと履歴が cell より後になり、 開く時の突き合わせが前の値を足した: レビュー B9)。
    #[test]
    fn a_copy_taken_while_writing_without_a_wal() {
        let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let s = Scratch::new("copywrite");
        let p = s.db();
        let rows: Vec<EntityId> = {
            let eng = create(&p, false);
            (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect()
        };
        let eng = Arc::new(Engine::open_standalone(p.to_str().unwrap()).unwrap());
        let next = Arc::new(std::sync::atomic::AtomicU32::new(1));
        for &e in &rows {
            eng.tie_to(e, V, 0u32);
        }
        {
            let (eng, rows, next) = (eng.clone(), rows.clone(), next.clone());
            write_out_hook::set(Some(Arc::new(move |ph: Phase| {
                if ph == Phase::CopiedEntry {
                    let v = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    for &e in &rows {
                        eng.tie_to(e, V, v);
                    }
                }
            })));
        }
        let to = s.0.join("copy");
        // 写し先を先に作る: 無いと APFS では directory ごと clone して、 1 つずつ写す道 (`CopiedEntry`) を通らない (#1126)
        std::fs::create_dir(&to).unwrap();
        let r = eng.snapshot_export(to.to_str().unwrap());
        write_out_hook::set(None);
        r.unwrap();
        assert!(next.load(std::sync::atomic::Ordering::Relaxed) > 3, "前提: 写す途中で書いた");
        drop(eng);
        let c = Engine::open_standalone(to.to_str().unwrap()).unwrap();
        for &e in &rows {
            let h = c.history(e, V).unwrap();
            let mut last_exact = None;
            for x in &h {
                if x.observed {
                    assert!(last_exact.is_none_or(|l| x.value > l), "row {e:#x}: 後の値の後に前の値の 「遅くとも」: {h:?}");
                } else {
                    assert!(last_exact.is_none_or(|l| x.value > l), "row {e:#x}: 値が戻った {h:?}");
                    last_exact = Some(x.value);
                }
            }
            assert_eq!(h.last().unwrap().value, c.get(e, V), "row {e:#x}: 最新 = cell");
        }
    }

    /// WAL の無い session: flush の後に書いて電源が落ちた像 (page cache は残らない)。 開く時に cell と履歴を突き合わせ、 生きている行の
    /// 履歴の最新 = cell (前は途中の flush が 「きれい」 の印を立て、 その後の書き込みが倒さないので突き合わせが走らなかった:
    /// レビュー B4)。
    #[test]
    fn walless_flush_then_power_loss_reconciles() {
        if alone("power_loss::walless_flush_then_power_loss_reconciles") {
            return;
        }
        let mut mismatched_cells = 0;
        for seed in 1..=8u64 {
            let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
            let s = Scratch::new(&format!("walless_pl_{seed}"));
            let db = s.db();
            crashsim::start();
            let _stop = Stop;
            let rows: Vec<EntityId> = {
                let eng = create(&db, false);
                let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
                for &e in &rows {
                    eng.tie_to(e, V, 0u32);
                }
                rows
            };
            let mut eng = Engine::open_standalone(db.to_str().unwrap()).unwrap();
            let mut rng = Rng(seed | 1);
            for _ in 0..100 {
                let e = rows[rng.below(rows.len() as u64) as usize];
                eng.tie_to(e, V, 1 + rng.below(VALUES - 1) as u32);
            }
            eng.flush().unwrap();
            for _ in 0..300 {
                let e = rows[rng.below(rows.len() as u64) as usize];
                eng.tie_to(e, V, 1 + rng.below(VALUES - 1) as u32);
            }
            let img = s.0.join("img").join("db");
            crashsim::capture(&db, &img, Mode::Mixed { seed }).unwrap();
            crashsim::stop();
            drop(eng);
            let eng = Engine::open_standalone(img.to_str().unwrap()).unwrap();
            for &e in &rows {
                let cell = eng.get(e, V);
                let last = eng.history(e, V).unwrap().last().and_then(|c| c.value);
                if last != cell {
                    mismatched_cells += 1;
                    eprintln!("seed {seed} row {e:#x}: 履歴の最新 {last:?} と cell {cell:?}");
                }
            }
        }
        assert_eq!(mismatched_cells, 0, "WAL の無い session の flush の後に書いて落ちた像で、 履歴の最新が cell と違う");
    }

    /// WAL の無い session で、 宣言より前の途中の flush が立てた 「きれい」 の印: 宣言で倒す (前は倒れず、 宣言の後に書いて電源が
    /// 落ちると突き合わせが走らなかった: レビュー 2 回目 D2)。
    #[test]
    fn walless_flush_before_declaring_then_power_loss_reconciles() {
        if alone("power_loss::walless_flush_before_declaring_then_power_loss_reconciles") {
            return;
        }
        let mut mismatched_cells = 0;
        for seed in 1..=8u64 {
            let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
            let s = Scratch::new(&format!("walless_d2_{seed}"));
            let db = s.db();
            crashsim::start();
            let _stop = Stop;
            {
                let mut eng = Engine::create_with_capacity(db.to_str().unwrap(), 4096).unwrap();
                eng.define_table("t", ROWS).unwrap();
                eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
                eng.flush().unwrap();
                eng.persist_tables().unwrap();
            }
            let mut eng = Engine::open_standalone(db.to_str().unwrap()).unwrap();
            let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
            for &e in &rows {
                eng.tie_to(e, V, 0u32);
            }
            // 途中の flush (宣言の前: 「きれい」 の印を立てる)
            eng.flush().unwrap();
            assert_eq!(eng.declare_history(V), Ok(true));
            let mut rng = Rng(seed | 1);
            for _ in 0..300 {
                let e = rows[rng.below(rows.len() as u64) as usize];
                eng.tie_to(e, V, 1 + rng.below(VALUES - 1) as u32);
            }
            let img = s.0.join("img").join("db");
            crashsim::capture(&db, &img, Mode::Mixed { seed }).unwrap();
            crashsim::stop();
            drop(eng);
            let eng = Engine::open_standalone(img.to_str().unwrap()).unwrap();
            for &e in &rows {
                let cell = eng.get(e, V);
                let last = eng.history(e, V).unwrap().last().and_then(|c| c.value);
                if last != cell {
                    mismatched_cells += 1;
                    eprintln!("seed {seed} row {e:#x}: 履歴の最新 {last:?} と cell {cell:?}");
                }
            }
        }
        assert_eq!(mismatched_cells, 0, "宣言の前に flush した WAL の無い session で、 履歴の最新が cell と違う");
    }

    /// 版数の無い cell の突き合わせが足す 「遅くとも X」 は、 本当の書き込みより前の時刻にならない (前は列の時計 + 1 で、 落ちた
    /// 書き込みの entry より前の時刻を 「遅くとも」 と言った: レビュー 2 回目 D3)。
    #[test]
    fn an_observed_time_is_not_before_the_lost_write() {
        if alone("power_loss::an_observed_time_is_not_before_the_lost_write") {
            return;
        }
        let mut observed = 0;
        let mut early = Vec::new();
        for seed in 1..=64u64 {
            if observed >= 2 * ROWS as usize {
                break;
            }
            let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
            let s = Scratch::new(&format!("d3_{seed}"));
            let db = s.db();
            crashsim::start();
            let _stop = Stop;
            let rows: Vec<EntityId> = {
                let eng = create(&db, false);
                let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
                for &e in &rows {
                    eng.tie_to(e, V, 0u32);
                }
                rows
            };
            let mut eng = Engine::open_standalone(db.to_str().unwrap()).unwrap();
            eng.flush().unwrap();
            // 書き出した entry より十分後の時刻で書き、 書き出さずに落ちる
            std::thread::sleep(std::time::Duration::from_millis(30));
            let mut rng = Rng(seed | 1);
            for &e in &rows {
                eng.tie_to(e, V, 1 + rng.below(VALUES - 1) as u32);
            }
            let real: Vec<u64> = rows.iter().map(|&e| eng.history(e, V).unwrap().last().unwrap().time).collect();
            let img = s.0.join("img").join("db");
            crashsim::capture(&db, &img, Mode::Mixed { seed }).unwrap();
            crashsim::stop();
            drop(eng);
            let eng = Engine::open_standalone(img.to_str().unwrap()).unwrap();
            for (i, &e) in rows.iter().enumerate() {
                let h = eng.history(e, V).unwrap();
                let last = h.last().unwrap();
                if last.observed && last.value == eng.get(e, V) && eng.get(e, V) != Some(0) {
                    observed += 1;
                    if last.time < real[i] {
                        early.push((seed, e, last.time, real[i]));
                    }
                }
            }
        }
        assert!(observed > 0, "前提: 「遅くとも」 を足した像がある");
        assert!(early.is_empty(), "「遅くとも」 の時刻が本当の書き込みより前: {early:?}");
    }

    #[test]
    fn power_loss_images_without_sync_reconcile() {
        if alone("power_loss::power_loss_images_without_sync_reconcile") {
            return;
        }
        let mut observed = 0;
        for versions in [false, true] {
            for seed in 1..=12u64 {
                eprintln!("nosync versions={versions} seed={seed}");
                observed += image_without_sync(seed, versions).0;
            }
        }
        // 前提: 突き合わせが 「遅くとも」 の entry を足す像があった (届いた順の食い違いを作れている)
        assert!(observed > 0, "前提: 食い違いのある像を作れていない");
    }

    /// 値の並びの log の件: (種類, 中身, 確かめが合う)。 長さが読めなくなった所で止まる。
    fn deck_log(db: &Path) -> Vec<(u32, Vec<u8>, bool)> {
        let b = std::fs::read(db.join("hist").join("0000.byval")).unwrap();
        let mut out = Vec::new();
        let mut off = 32;
        while off + 16 <= b.len() {
            let n = u32::from_le_bytes(b[off + 4..off + 8].try_into().unwrap()) as usize;
            let end = off + 16 + n;
            if end > b.len() {
                break;
            }
            let sum = b[off..off + 8 + n].iter().fold(0xcbf2_9ce4_8422_2325u64, |h, &x| (h ^ u64::from(x)).wrapping_mul(0x0000_0100_0000_01b3));
            out.push((u32::from_le_bytes(b[off..off + 4].try_into().unwrap()), b[off + 8..off + 8 + n].to_vec(), sum.to_le_bytes() == b[end - 8..end]));
            off = end;
        }
        out
    }

    /// 閉じの印の決まり (#1132): 印の次に印が在れば、 その前の件は全部届いている (開く時に確かめない)。 並びの無い間の
    /// 書き出しは印だけを足すので、 位置の違う印が続くこともある (前の書き出しの fsync の後なので同じ決まり)。 続く印が在ったら true。
    fn sealed_means_durable(db: &Path, what: &str) -> bool {
        const MARK: u32 = 3;
        let recs = deck_log(db);
        let mut sealed = false;
        for i in 1..recs.len() {
            if recs[i].0 == MARK && recs[i].2 && recs[i - 1].0 == MARK {
                assert!(recs[..i].iter().all(|r| r.2), "{what}: 閉じの印より前に届いていない件がある");
                sealed = true;
            }
        }
        sealed
    }

    /// 値の並びの log の書き出しの段ごとの像 (#1132): 書き足した後・fsync の後・閉じの印の後・書き直しの付け替えの前後。 閉じの印が届いて
    /// いれば前の件は全部届いていて、 開き直した答え (時点の値の行集合) は 1 行ごとの履歴・模型と合う。
    #[test]
    fn deck_log_images_at_every_step() {
        if alone("power_loss::deck_log_images_at_every_step") {
            return;
        }
        let mut seen: BTreeMap<&'static str, u32> = BTreeMap::new();
        let mut with_seal = 0;
        for seed in 1..=3u64 {
            let s = Scratch::new(&format!("pl_deck{seed}"));
            let db = s.db();
            crashsim::start();
            let _stop = Stop;
            let mut eng = create(&db, false);
            let mut m = Model { horizon: eng.history_clock(V).unwrap(), ..Default::default() };
            let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
            m.live.extend(rows.iter().copied());
            let mut rng = Rng(seed | 1);
            // 試験の thread の書き出しだけを撮る (consumer の周期の書き出しは、 模型を控える間と重なる)
            let me = std::thread::current().id();
            let shots: Arc<Mutex<Vec<(&'static str, PathBuf)>>> = Arc::default();
            {
                let (shots, live, out) = (shots.clone(), db.clone(), s.0.clone());
                let next = std::sync::atomic::AtomicU32::new(0);
                write_out_hook::set(Some(Arc::new(move |p: Phase| {
                    let Phase::HistoryDeck(step) = p else { return };
                    if std::thread::current().id() != me {
                        return;
                    }
                    let mut v = shots.lock().unwrap();
                    for mode in [Mode::Lost, Mode::Mixed { seed }, Mode::Mixed { seed: seed + 100 }] {
                        let img = out.join(format!("img{}", next.fetch_add(1, std::sync::atomic::Ordering::Relaxed))).join("db");
                        crashsim::capture(&live, &img, mode).unwrap();
                        v.push((step, img));
                    }
                })));
            }
            // 直前の回までに oplog を書き出した変更は、 像に全部ある
            let mut sure = m.clone();
            let mut images: Vec<(&'static str, PathBuf, Model, Model)> = Vec::new();
            for round in 0..4 {
                for _ in 0..250 {
                    let e = rows[rng.below(rows.len() as u64) as usize];
                    let v = rng.below(VALUES);
                    eng.tie_to(e, V, v as u32);
                    record(&eng, &mut m, e, Some(v));
                }
                if round == 0 {
                    eng.history_observe(V, &(0..VALUES).collect::<Vec<_>>()).unwrap();
                }
                if round == 1 {
                    // 並びを捨てて作り直す: 閉じる時に log を書き直す
                    eng.history_forget_value_index(V).unwrap();
                }
                eng.oplog_sync().unwrap();
                eng.history_checkpoint(V).unwrap();
                drop(eng);
                images.extend(shots.lock().unwrap().drain(..).map(|(step, p)| (step, p, m.clone(), sure.clone())));
                sure = m.clone();
                eng = reopen(&db);
            }
            write_out_hook::set(None);
            crashsim::stop();
            drop(eng);
            for (step, img, m, sure) in images {
                *seen.entry(step).or_default() += 1;
                with_seal += u32::from(sealed_means_durable(&img, &format!("seed {seed} 段 {step}")));
                check_image(&img, &m, &sure);
                std::fs::remove_dir_all(img.parent().unwrap()).unwrap();
            }
        }
        for step in ["appended", "synced", "sealed", "rewritten", "replaced"] {
            assert!(seen.contains_key(step), "前提: 段 {step} の像を撮れた ({seen:?})");
        }
        assert!(with_seal > 0, "前提: 閉じの印の在る像があった");
    }

    /// 閉じの印の無い log は、 前の書き手が fsync の前に落ちた物かもしれない (今読める中身は page cache だけに在る)。 書き手が開いて
    /// 閉じの印を足した直後の電源断で、 印だけ届いて中身の無い log にならない (#1132)。
    #[test]
    fn opening_syncs_the_deck_log_before_sealing_it() {
        if alone("power_loss::opening_syncs_the_deck_log_before_sealing_it") {
            return;
        }
        let s = Scratch::new("pl_deck_open");
        let db = s.db();
        let eng = create(&db, false);
        let mut m = Model { horizon: eng.history_clock(V).unwrap(), ..Default::default() };
        let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
        m.live.extend(rows.iter().copied());
        let mut rng = Rng(9);
        for _ in 0..3000 {
            let e = rows[rng.below(rows.len() as u64) as usize];
            let v = rng.below(VALUES);
            eng.tie_to(e, V, v as u32);
            record(&eng, &mut m, e, Some(v));
        }
        eng.history_observe(V, &(0..VALUES).collect::<Vec<_>>()).unwrap();
        drop(eng);
        // 閉じの印を外す = 件と印を書いて、 fsync の前に落ちた process が残した file
        let log = db.join("hist").join("0000.byval");
        assert!(sealed_means_durable(&db, "閉じた後"), "前提: 閉じの印がある");
        let len = std::fs::metadata(&log).unwrap().len();
        assert!(len > 8 * 4096, "前提: 並びが何 page もある ({len} B)");
        std::fs::OpenOptions::new().write(true).open(&log).unwrap().set_len(len - 24).unwrap();
        // seed 0 は届いた分だけの像
        for seed in 0..=4u64 {
            let mode = if seed == 0 { Mode::Lost } else { Mode::Mixed { seed } };
            let (one, img) = (s.0.join("one"), s.0.join("img"));
            let _ = std::fs::remove_dir_all(&one);
            let _ = std::fs::remove_dir_all(&img);
            copy_all(&db, &one);
            crashsim::start();
            let _stop = Stop;
            // 他の file は全部届いている。 並びの log だけ、 何も届いていない
            sync_all_but(&one, "0000.byval");
            let shot = Arc::new(Mutex::new(false));
            {
                let (shot, live, img) = (shot.clone(), one.clone(), img.clone());
                write_out_hook::set(Some(Arc::new(move |p: Phase| {
                    let mut done = shot.lock().unwrap();
                    if p == Phase::HistoryDeck("sealed") && !*done {
                        crashsim::capture(&live, &img, mode).unwrap();
                        *done = true;
                    }
                })));
            }
            let eng = reopen(&one);
            write_out_hook::set(None);
            crashsim::stop();
            drop(eng);
            assert!(*shot.lock().unwrap(), "前提: 開いた時に閉じの印を足した");
            if seed == 0 {
                // 閉じの印を足した時、 その前の byte は全部届いている
                let (now, then) = (std::fs::read(&log).unwrap(), std::fs::read(img.join("hist").join("0000.byval")).unwrap());
                assert_eq!(then.len(), len as usize);
                assert!(now[..] == then[..now.len()], "閉じの印より前に届いていない byte がある");
            }
            sealed_means_durable(&img, &format!("seed {seed}"));
            check_image(&img, &m, &m);
        }
    }

    fn copy_all(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for e in std::fs::read_dir(from).unwrap() {
            let e = e.unwrap();
            if e.file_type().unwrap().is_dir() {
                copy_all(&e.path(), &to.join(e.file_name()));
            } else {
                std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
            }
        }
    }

    fn sync_all_but(dir: &Path, name: &str) {
        for e in std::fs::read_dir(dir).unwrap() {
            let e = e.unwrap();
            if e.file_type().unwrap().is_dir() {
                sync_all_but(&e.path(), name);
            } else if e.file_name() != name {
                crashsim::file_synced(&e.path());
            }
        }
    }

    #[test]
    fn power_loss_images_reconcile() {
        if alone("power_loss::power_loss_images_reconcile") {
            return;
        }
        for versions in [false, true] {
            for phase in [Phase::BeforeGate, Phase::BeforeVersions, Phase::BeforeHistory] {
                image_at(phase, Mode::Lost, versions, 5);
                for seed in 1..=4u64 {
                    image_at(phase, Mode::Mixed { seed }, versions, seed + 10);
                }
            }
        }
    }
}

/// `hist/` の file の名前。
fn hist_files(db: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(db.join("hist")).unwrap().map(|d| d.unwrap().file_name().to_string_lossy().into_owned()).collect();
    v.sort();
    v
}

/// 書き手 (WAL あり / なし) と読み手が動く間に古い区間を捨てる: 書き手は止まらず書け、 読み手の時点の答えは変わらず、 終わった後は
/// 各行の最新 = cell、 始まりより前は TooOld、 始まりの時点の答えは捨てる前と同じ、 捨てた区間の file は消え、 disk が減る。
#[test]
fn drop_while_writers_and_readers_run() {
    for (round, wal) in [(0u64, true), (1, false), (2, true), (3, false)] {
        let s = Scratch::new(&format!("droprace{round}"));
        let p = s.db();
        let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 65_536).unwrap();
        eng.define_table("t", 30_000).unwrap();
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
        let rows: Vec<EntityId> = (0..20_000).map(|_| eng.entity_in("t").unwrap()).collect();
        let eng = if wal { Engine::concurrentize_with_oplog(eng, CAP).unwrap() } else { Arc::new(eng) };
        eng.declare_history_with_sections(V, 12).unwrap();
        // 前の分: 1 行 10 回ほど (区間 4096 件 × 約 50)
        let mut r = Rng(round + 17);
        for _ in 0..200_000 {
            let e = rows[r.below(rows.len() as u64) as usize];
            eng.tie_to(e, V, r.below(VALUES) as u32);
        }
        let mid = eng.history_clock(V).unwrap();
        let before: Vec<Option<u64>> = rows.iter().map(|&e| eng.value_at(e, V, mid).unwrap().value).collect();
        let deck_before: Vec<BTreeSet<EntityId>> = (0..VALUES).map(|v| eng.pull_at(V, v, mid).unwrap().into_iter().collect()).collect();
        let files_before = hist_files(&p);
        std::thread::sleep(std::time::Duration::from_millis(3));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut hs: Vec<_> = (0..3u64)
            .map(|k| {
                let (eng, rows, stop, writes) = (eng.clone(), rows.clone(), stop.clone(), writes.clone());
                std::thread::spawn(move || {
                    let mut r = Rng(k * 7919 + round * 31 + 3);
                    for _ in 0..WRITER_CAP {
                        if stop.load(std::sync::atomic::Ordering::Relaxed) {
                            break;
                        }
                        let e = rows[r.below(rows.len() as u64) as usize];
                        eng.tie_to(e, V, r.below(VALUES) as u32);
                        writes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                })
            })
            .collect();
        let (eng2, rows2, stop2, before2) = (eng.clone(), rows.clone(), stop.clone(), before.clone());
        hs.push(std::thread::spawn(move || {
            let mut r = Rng(round + 5);
            while !stop2.load(std::sync::atomic::Ordering::Relaxed) {
                let i = r.below(rows2.len() as u64) as usize;
                let got = eng2.value_at(rows2[i], V, mid).unwrap().value;
                assert_eq!(got, before2[i], "読み手: 時点 mid の答えが変わった");
            }
        }));
        std::thread::sleep(std::time::Duration::from_millis(20));
        let w0 = writes.load(std::sync::atomic::Ordering::Relaxed);
        let rep = eng.delete_history_before(V, mid).unwrap().expect("捨てた");
        std::thread::sleep(std::time::Duration::from_millis(5));
        let w1 = writes.load(std::sync::atomic::Ordering::Relaxed);
        assert!(w1 > w0, "捨てる間に書けなかった");
        assert!(rep.starts_at <= mid && rep.sections > 10, "{rep:?}");
        std::thread::sleep(std::time::Duration::from_millis(20));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        hs.into_iter().for_each(|h| h.join().unwrap());
        assert!(rep.bytes_freed > 0, "{rep:?}");
        let hz = rep.starts_at;
        for (i, &e) in rows.iter().enumerate() {
            let h = eng.history(e, V).unwrap();
            assert_eq!(h.last().and_then(|c| c.value), eng.get(e, V), "row {e:#x}: 最新と cell ({h:?})");
            for w in h.windows(2) {
                assert!(w[0].time < w[1].time, "row {e:#x}: 時刻の順 {h:?}");
                assert_eq!(w[0].seq + 1, w[1].seq, "row {e:#x}: 回の数 {h:?}");
            }
            assert!(h.iter().skip(1).all(|c| !c.base));
            assert!(matches!(eng.value_at(e, V, hz - 1), Err(HistError::TooOld { .. })));
            assert_eq!(eng.value_at(e, V, mid).unwrap().value, before[i], "row {e:#x}: 時点 mid の値");
        }
        // 時点 mid の値の行集合も捨てる前と同じ (土台から作り直す)
        for v in 0..VALUES {
            let got: BTreeSet<EntityId> = eng.pull_at(V, v, mid).unwrap().into_iter().collect();
            assert_eq!(got, deck_before[v as usize], "時点 mid に v = {v} だった行");
        }
        let after = hist_files(&p);
        assert!(after.iter().any(|n| n.ends_with(".base")), "土台の file が無い: {after:?}");
        let secs_before = files_before.iter().filter(|n| n.ends_with(".sec")).count();
        let secs_after_old: Vec<&String> = after.iter().filter(|n| n.ends_with(".sec") && files_before.contains(n)).collect();
        assert_eq!(secs_after_old.len(), secs_before - rep.sections as usize, "捨てた区間の file が残った: {after:?}");
        // 開き直しても同じ
        if wal {
            drop(eng);
            let eng = reopen(&p);
            for (i, &e) in rows.iter().enumerate().step_by(97) {
                assert_eq!(eng.value_at(e, V, mid).unwrap().value, before[i]);
                assert!(matches!(eng.value_at(e, V, hz - 1), Err(HistError::TooOld { .. })));
            }
        }
    }
}

/// 古い区間を捨てた後に閉じずに落ちる (WAL 付き): 開き直すと、 WAL の再生は始まり以前の書き込みを足さず (土台か残した区間に入っている)、
/// 始まりより後の書き込みは残り、 各行の最新 = cell、 始まりの時点の答えは捨てる前と同じ。
#[test]
fn drop_then_crash_replays_only_after_the_horizon() {
    if let Ok(dir) = std::env::var("COLHIST_DROPCRASH_CHILD") {
        let eng = reopen(Path::new(&dir));
        let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
        for k in 0..12u32 {
            for &e in &rows {
                eng.tie_to(e, V, k % VALUES as u32);
            }
        }
        let mid = eng.history_clock(V).unwrap();
        let want: Vec<String> = rows.iter().map(|&e| format!("{}:{}", e, eng.value_at(e, V, mid).unwrap().value.unwrap())).collect();
        for k in 1..4u32 {
            for &e in &rows {
                eng.tie_to(e, V, k);
            }
        }
        let r = eng.delete_history_before(V, mid).unwrap().unwrap();
        for &e in &rows[..4] {
            eng.tie_to(e, V, 4u32);
        }
        std::fs::write(Path::new(&dir).join("want.txt"), format!("{} {mid} {}", r.starts_at, want.join(","))).unwrap();
        die();
    }
    let s = Scratch::new("dropcrash");
    let p = s.db();
    drop(create_sections(&p, false, Some(4)));
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "drop_then_crash_replays_only_after_the_horizon", "--nocapture", "--test-threads", "1"])
        .env("COLHIST_DROPCRASH_CHILD", p.to_str().unwrap())
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let txt = std::fs::read_to_string(p.join("want.txt")).unwrap();
    let mut it = txt.split(' ');
    let hz: u64 = it.next().unwrap().parse().unwrap();
    let mid: u64 = it.next().unwrap().parse().unwrap();
    let want: Vec<(EntityId, u64)> = it
        .next()
        .unwrap()
        .split(',')
        .map(|x| {
            let (a, b) = x.split_once(':').unwrap();
            (a.parse().unwrap(), b.parse().unwrap())
        })
        .collect();
    let eng = reopen(&p);
    for (i, &(e, at_mid)) in want.iter().enumerate() {
        let h = eng.history(e, V).unwrap();
        let w = if i < 4 { 4 } else { 3 };
        assert_eq!(eng.get(e, V), Some(w));
        assert_eq!(h.last().unwrap().value, Some(w), "row {e:#x}: {h:?}");
        for x in h.windows(2) {
            assert!(x[0].time < x[1].time && x[0].seq + 1 == x[1].seq, "row {e:#x}: {h:?}");
            assert_ne!(x[0].value, x[1].value, "row {e:#x}: 重複 {h:?}");
        }
        assert!(h.iter().all(|c| !c.observed), "row {e:#x}: 遅くとも の entry {h:?}");
        let tail: Vec<Option<u64>> = h.iter().rev().take(if i < 4 { 4 } else { 3 }).rev().map(|c| c.value).collect();
        let expect: Vec<Option<u64>> = if i < 4 { vec![Some(1), Some(2), Some(3), Some(4)] } else { vec![Some(1), Some(2), Some(3)] };
        assert_eq!(tail, expect, "row {e:#x}: 始まりの後の変更 ({h:?})");
        assert!(matches!(eng.value_at(e, V, hz - 1), Err(HistError::TooOld { .. })));
        assert_eq!(eng.value_at(e, V, mid).unwrap().value, Some(at_mid), "row {e:#x}: 時点 mid");
    }
}

/// 古い区間を捨てる途中で落ちる (crashsim の口): 1 = 土台の一時の file を書いた後・付け替えの前 (前のまま)、 2 = 付け替えの後・区間を
/// 消す前、 3 = 区間を 1 つ消した後 (どちらも捨てた後の形: 開く時に境より前の区間の file を消す)。 どの像でも、 答えられる時点の答えは
/// 捨てる前と同じ。
#[test]
#[cfg(feature = "crashsim")]
fn crash_in_the_middle_of_dropping() {
    if let Ok(dir) = std::env::var("COLHIST_DROPMID_CHILD") {
        let at: u8 = std::env::var("COLHIST_DROPMID_AT").unwrap().parse().unwrap();
        let eng = reopen(Path::new(&dir));
        let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
        let mut times = Vec::new();
        for k in 0..20u32 {
            for &e in &rows {
                eng.tie_to(e, V, (k * 7 + e as u32) % VALUES as u32);
            }
            times.push(eng.history_clock(V).unwrap());
        }
        // 答えを控える (どの時点も)
        let mut lines = Vec::new();
        for &t in &times {
            for &e in &rows {
                lines.push(format!("{e} {t} {}", eng.value_at(e, V, t).unwrap().value.map_or(-1, |v| v as i64)));
            }
        }
        std::fs::write(Path::new(&dir).join("answers.txt"), lines.join("\n")).unwrap();
        // 書き出してから落とす (WAL の再生に頼らない像も作る)
        eng.history_test_abort_drop_at(V, at).unwrap();
        let _ = eng.delete_history_before(V, times[12]);
        unreachable!("落ちなかった");
    }
    for at in [1u8, 2, 3] {
        let s = Scratch::new(&format!("dropmid{at}"));
        let p = s.db();
        drop(create_sections(&p, false, Some(4)));
        let st = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "crash_in_the_middle_of_dropping", "--nocapture", "--test-threads", "1"])
            .env("COLHIST_DROPMID_CHILD", p.to_str().unwrap())
            .env("COLHIST_DROPMID_AT", at.to_string())
            .status()
            .unwrap();
        assert!(!st.success(), "前提: 子が落ちた ({at})");
        let files = hist_files(&p);
        let eng = reopen(&p);
        let (_, boundary) = eng.history_sections(V).unwrap();
        let hz = eng.history_starts_at(V).unwrap();
        if at == 1 {
            assert_eq!(boundary, 0, "付け替えの前に落ちたのに捨てた ({files:?})");
        } else {
            assert!(boundary > 0, "付け替えの後に落ちたのに捨てていない ({files:?})");
        }
        let left = hist_files(&p);
        assert!(!left.iter().any(|n| n.ends_with(".tmp")), "一時の file が残った: {left:?}");
        let n_sec_below = left
            .iter()
            .filter_map(|n| n.strip_prefix(&format!("{:04}.", eng.himo_id(V).unwrap()))?.strip_suffix(".sec")?.parse::<u64>().ok())
            .filter(|&k| (k << 4) < boundary)
            .count();
        assert_eq!(n_sec_below, 0, "境より前の区間の file が残った: {left:?}");
        let answers = std::fs::read_to_string(p.join("answers.txt")).unwrap();
        let mut checked = 0;
        for line in answers.lines() {
            let mut it = line.split(' ');
            let e: EntityId = it.next().unwrap().parse().unwrap();
            let t: u64 = it.next().unwrap().parse().unwrap();
            let v: i64 = it.next().unwrap().parse().unwrap();
            match eng.value_at(e, V, t) {
                Ok(a) => {
                    assert_eq!(a.value.map_or(-1, |x| x as i64), v, "({at}) row {e:#x} 時点 {t}");
                    checked += 1;
                }
                Err(HistError::TooOld { .. }) => assert!(t < hz, "({at}) 始まり {hz} 以後の {t} が TooOld"),
                Err(x) => panic!("{x:?}"),
            }
        }
        assert!(checked > 0);
        // 最新 = cell
        for line in answers.lines().take(ROWS as usize) {
            let e: EntityId = line.split(' ').next().unwrap().parse().unwrap();
            assert_eq!(eng.history(e, V).unwrap().last().and_then(|c| c.value), eng.get(e, V));
        }
    }
}

/// 古い区間を捨てる途中 (土台の付け替えの後・heads の置き直しの前) で落ち、 きれいに閉じた時の heads の印が新しい境より前: 開く
/// 時に印の heads (捨てた区間の entry を最新と見る) から続けて繋がない (前は残した最初の entry を 「値の変わらない」 として外し、
/// 値が違っても回の数が前と重なった: レビュー 2 回目 C1)。
#[test]
#[cfg(feature = "crashsim")]
fn crash_in_a_drop_past_the_clean_mark() {
    if let Ok(dir) = std::env::var("COLHIST_DROPMARK_CHILD") {
        let dir = Path::new(&dir);
        let mut eng = reopen(dir);
        let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
        let mut times = Vec::new();
        for k in 0..24u32 {
            if k == 6 {
                // きれいに閉じる: heads をこの印で置く
                drop(eng);
                eng = reopen(dir);
            }
            for &e in &rows {
                eng.tie_to(e, V, (k * 7 + e as u32) % VALUES as u32);
            }
            times.push(eng.history_clock(V).unwrap());
        }
        let mut lines = Vec::new();
        for &e in &rows {
            let h = eng.history(e, V).unwrap();
            lines.push(format!("{e} {}", h.iter().map(|c| format!("{}:{}", c.time, c.value.map_or(-1, |v| v as i64))).collect::<Vec<_>>().join(",")));
        }
        std::fs::write(dir.join("cards.txt"), lines.join("\n")).unwrap();
        // WAL を畳む (開く時の再生が外された entry を足し直さない像)
        eng.oplog_sync().unwrap();
        eng.history_test_abort_drop_at(V, 2).unwrap();
        let _ = eng.delete_history_before(V, times[19]);
        unreachable!("落ちなかった");
    }
    let s = Scratch::new("dropmark");
    let p = s.db();
    drop(create_sections(&p, false, Some(4)));
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_in_a_drop_past_the_clean_mark", "--nocapture", "--test-threads", "1"])
        .env("COLHIST_DROPMARK_CHILD", p.to_str().unwrap())
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let eng = reopen(&p);
    let (_, boundary) = eng.history_sections(V).unwrap();
    assert!(boundary > 0, "前提: 付け替えの後に落ちた");
    let hz = eng.history_starts_at(V).unwrap();
    let cards = std::fs::read_to_string(p.join("cards.txt")).unwrap();
    for line in cards.lines() {
        let (e, rest) = line.split_once(' ').unwrap();
        let e: EntityId = e.parse().unwrap();
        // 始まりより後の変更は落ちる前と同じ並び (外された entry が無い)
        let want: Vec<(u64, i64)> = rest
            .split(',')
            .map(|x| {
                let (t, v) = x.split_once(':').unwrap();
                (t.parse().unwrap(), v.parse().unwrap())
            })
            .filter(|&(t, _)| t > hz)
            .collect();
        let h = eng.history(e, V).unwrap();
        let got: Vec<(u64, i64)> = h.iter().filter(|c| c.time > hz).map(|c| (c.time, c.value.map_or(-1, |v| v as i64))).collect();
        assert_eq!(got, want, "row {e:#x}: 始まり {hz} より後の変更 ({h:?})");
        for x in h.windows(2) {
            assert!(x[0].seq + 1 == x[1].seq, "row {e:#x}: 回の数が重なる {h:?}");
        }
        assert_eq!(h.last().and_then(|c| c.value), eng.get(e, V));
    }
}

/// 捨てる始まりは確定の線より先に出ない: 先の時刻を渡しても、 確定の線より後の entry を含む区間は捨てない。 今の時点の読みは答え、 後の
/// 書き込みは始まりより後に並ぶ。
#[test]
fn drop_to_the_future_stops_at_the_settled_line() {
    let s = Scratch::new("dropfuture");
    let db = s.db();
    let eng = create_sections(&db, false, Some(4));
    let e = eng.entity_in("t").unwrap();
    for k in 0..40u32 {
        eng.tie_to(e, V, k % 3);
    }
    let now = eng.history_clock(V).unwrap();
    let r = eng.delete_history_before(V, u64::MAX >> 2).unwrap().expect("捨てた");
    assert!(r.starts_at <= now, "始まりが確定の線を越えた");
    assert_eq!(eng.value_at(e, V, now).unwrap().value, Some(39 % 3));
    eng.tie_to(e, V, 7u32);
    let h = eng.history(e, V).unwrap();
    assert_eq!(h.last().map(|c| (c.value, c.observed)), Some((Some(7), false)), "{h:?}");
    assert!(h.last().unwrap().time > r.starts_at);
    assert_eq!(eng.value_at(e, V, eng.history_clock(V).unwrap()).unwrap().value, Some(7));
}

/// 捨てた後も 「行を消した」 版は残る (始まりより後)。 消した行の土台 (捨てた中の最新が値なし) は持たない: 始まりの後の時点は値なし。
#[test]
fn drop_keeps_the_delete_mark() {
    let s = Scratch::new("dropdel");
    let db = s.db();
    let eng = create_sections(&db, false, Some(4));
    let a = eng.entity_in("t").unwrap();
    let b = eng.entity_in("t").unwrap();
    for k in 0..40u32 {
        eng.tie_to(b, V, k % 3);
    }
    eng.tie_to(a, V, 1u32);
    eng.try_delete(a).unwrap();
    for k in 0..40u32 {
        eng.tie_to(b, V, k % 3 + 3);
    }
    let mid = eng.history_clock(V).unwrap();
    eng.tie_to(b, V, 9u32);
    let c = eng.entity_in("t").unwrap();
    eng.tie_to(c, V, 2u32);
    eng.try_delete(c).unwrap();
    eng.delete_history_before(V, mid).unwrap().expect("捨てた");
    // a は全部捨てた区間: 値なしの土台は持たない
    assert!(eng.history(a, V).unwrap().is_empty());
    assert_eq!(eng.value_at(a, V, mid).unwrap().value, None);
    // c は残した区間で消した
    let h = eng.history(c, V).unwrap();
    let got: Vec<(Option<u64>, bool)> = h.iter().map(|x| (x.value, x.deleted)).collect();
    assert_eq!(got, vec![(Some(2), false), (None, true)], "{h:?}");
}

/// 捨てた後の file: 区間 (`.sec`) は境より後だけ、 土台 (`.base`) が 1 つ、 `{db}/tables` は宣言 (HIS1) だけ (残す長さ HIK1 は無い)。
/// 開き直しても境・始まり・土台は同じ。
#[test]
fn drop_survives_reopen() {
    let s = Scratch::new("dropreopen");
    let db = s.db();
    let eng = create_sections(&db, false, Some(4));
    let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
    for k in 0..10u32 {
        for &e in &rows {
            eng.tie_to(e, V, k % VALUES as u32);
        }
    }
    let mid = eng.history_clock(V).unwrap();
    for &e in &rows {
        eng.tie_to(e, V, 4u32);
    }
    let r = eng.delete_history_before(V, mid).unwrap().expect("捨てた");
    let (_, b0) = eng.history_sections(V).unwrap();
    type Hist = Vec<Vec<(u64, Option<u64>, u64, bool)>>;
    let h0: Hist =
        rows.iter().map(|&e| eng.history(e, V).unwrap().iter().map(|c| (c.time, c.value, c.seq, c.base)).collect()).collect();
    drop(eng);
    let tables = std::fs::read(db.join("tables")).unwrap();
    assert!(tables.windows(4).any(|w| w == b"HIS1") && !tables.windows(4).any(|w| w == b"HIK1"));
    let eng = reopen(&db);
    assert_eq!(eng.history_sections(V).unwrap().1, b0);
    assert_eq!(eng.history_starts_at(V).unwrap(), r.starts_at);
    let h1: Hist =
        rows.iter().map(|&e| eng.history(e, V).unwrap().iter().map(|c| (c.time, c.value, c.seq, c.base)).collect()).collect();
    assert_eq!(h0, h1);
    assert!(h1.iter().all(|h| h[0].3), "最初の版は土台");
}

/// 落ちた後の繋ぎ直しは値の変わらない entry (書き直し) を外す (`VOID`): 数えた entry の数は変更の数。
#[test]
fn crash_relink_voids_rewrites() {
    if let Ok(dir) = std::env::var("COLHIST_REWRITE_CHILD") {
        let eng = reopen(Path::new(&dir));
        let a = eng.entity_in("t").unwrap();
        eng.tie_to(a, V, 1u32);
        eng.tie_to(a, V, 1u32);
        eng.tie_to(a, V, 2u32);
        eng.tie_to(a, V, 2u32);
        eng.tie_to(a, V, 3u32);
        std::fs::write(Path::new(&dir).join("row.txt"), a.to_string()).unwrap();
        die();
    }
    let s = Scratch::new("rewritecrash");
    let p = s.db();
    drop(create(&p, false));
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_relink_voids_rewrites", "--nocapture", "--test-threads", "1"])
        .env("COLHIST_REWRITE_CHILD", p.to_str().unwrap())
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let a: EntityId = std::fs::read_to_string(p.join("row.txt")).unwrap().parse().unwrap();
    let eng = reopen(&p);
    // 裏の書き出しが印を末尾まで進めていれば繋ぎ直す entry は無い (それでも答えは同じ)
    let vals: Vec<Option<u64>> = eng.history(a, V).unwrap().iter().map(|c| c.value).collect();
    assert_eq!(vals, vec![Some(1), Some(2), Some(3)]);
    let (n, observed, _, _) = eng.history_stats(V).unwrap();
    assert_eq!((n, observed), (3, 0), "書き直しの entry が外れていない");
    let t = eng.history_clock(V).unwrap();
    assert_eq!(eng.pull_at(V, 3, t).unwrap(), vec![a]);
    assert!(eng.pull_at(V, 1, t).unwrap().is_empty());
}


/// 書きかけがある間は確定の線が止まる: 捨てるのは確定の線以下の entry だけの区間 (先の時刻を渡しても、 書きかけの後に書いた entry の
/// 区間は捨てない)。
#[test]
#[cfg(feature = "crashsim")]
fn drop_stops_at_the_settled_line_while_a_write_is_in_flight() {
    let s = Scratch::new("dropinflight");
    let db = s.db();
    let eng = create_sections(&db, false, Some(4));
    let e = eng.entity_in("t").unwrap();
    for k in 0..40u32 {
        eng.tie_to(e, V, k % 3);
    }
    let settled = eng.history_clock(V).unwrap();
    eng.history_test_hold_write(V, true).unwrap();
    for k in 0..40u32 {
        eng.tie_to(e, V, k % 3 + 3);
    }
    assert_eq!(eng.history_clock(V).unwrap(), settled, "前提: 確定の線が止まっている");
    let r = eng.delete_history_before(V, u64::MAX >> 2).unwrap().expect("捨てた");
    assert!(r.starts_at <= settled, "確定の線 {settled} より後の entry の区間を捨てた (始まり {})", r.starts_at);
    eng.history_test_hold_write(V, false).unwrap();
    let now = eng.history_clock(V).unwrap();
    let h = eng.history(e, V).unwrap();
    // 書きかけの後の 40 回は全部残る
    assert!(h.iter().filter(|c| c.time > settled).count() >= 39, "{h:?}");
    assert_eq!(eng.value_at(e, V, now).unwrap().value, Some(39 % 3 + 3));
}

/// 捨てた後に、 土台と同じ値の書き直し + 新しい値 (行 a) と、 値を外す (行 b) を書いて閉じずに落ちる: 開き直すと、 繋ぎ直しは土台の値を
/// 前の値として続け (b の外しを 「最初の値なし」 として落とさない)、 WAL の再生の書き直しは土台と同じ値なので足さない。
#[test]
fn drop_then_crash_keeps_rewrites_and_removals() {
    if let Ok(dir) = std::env::var("COLHIST_DROPREWRITE_CHILD") {
        let eng = reopen(Path::new(&dir));
        let a = eng.entity_in("t").unwrap();
        let b = eng.entity_in("t").unwrap();
        eng.tie_to(a, V, 1u32);
        eng.tie_to(b, V, 2u32);
        let rows: Vec<EntityId> = (0..ROWS - 2).map(|_| eng.entity_in("t").unwrap()).collect();
        for k in 0..12u32 {
            for &e in &rows {
                eng.tie_to(e, V, k % VALUES as u32);
            }
        }
        let mid = eng.history_clock(V).unwrap();
        for &e in &rows {
            eng.tie_to(e, V, 4u32);
        }
        let r = eng.delete_history_before(V, mid).unwrap().unwrap();
        assert!(eng.history(a, V).unwrap()[0].base && eng.history(b, V).unwrap()[0].base, "前提: a と b の前は捨てた");
        eng.tie_to(a, V, 1u32); // 土台と同じ値の書き直し
        eng.tie_to(a, V, 3u32);
        eng.untie(b, V);
        std::fs::write(Path::new(&dir).join("rows.txt"), format!("{a} {b} {}", r.starts_at)).unwrap();
        die();
    }
    let s = Scratch::new("droprewrite");
    let p = s.db();
    drop(create_sections(&p, false, Some(4)));
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "drop_then_crash_keeps_rewrites_and_removals", "--nocapture", "--test-threads", "1"])
        .env("COLHIST_DROPREWRITE_CHILD", p.to_str().unwrap())
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let txt = std::fs::read_to_string(p.join("rows.txt")).unwrap();
    let v: Vec<u64> = txt.split(' ').map(|x| x.parse().unwrap()).collect();
    let (a, b) = (v[0], v[1]);
    let eng = reopen(&p);
    let ha: Vec<(Option<u64>, bool, bool)> = eng.history(a, V).unwrap().iter().map(|c| (c.value, c.base, c.observed)).collect();
    assert_eq!(ha, vec![(Some(1), true, false), (Some(3), false, false)], "行 a");
    let hb: Vec<(Option<u64>, bool, bool)> = eng.history(b, V).unwrap().iter().map(|c| (c.value, c.base, c.observed)).collect();
    assert_eq!(hb, vec![(Some(2), true, false), (None, false, false)], "行 b");
    assert_eq!(eng.get(b, V), None);
}

/// 印 (書き出した所まで作った鎖と値の行集合) の試験の道具: 子が書いて書き出して、 さらに書いて落ちる。 親は答え (時点ごとの 1 行・値の行集合) を
/// 子が控えた物と比べる。
mod marks {
    use super::*;

    const VALS: u64 = VALUES;

    /// 子: 行 ROWS、 `rounds` 回書く。 `ckpt_at` 回目の後に書き出す (印)。 値 0..VALUES の値の行集合を見ておく。 終わりに答えを控えて落ちる。
    fn child(dir: &Path, rounds: u32, ckpt_at: u32, drop_at: Option<u32>) -> ! {
        let eng = reopen(dir);
        let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
        let vs: Vec<u64> = (0..VALS).collect();
        let mut times = Vec::new();
        for k in 0..rounds {
            for (i, &e) in rows.iter().enumerate() {
                eng.tie_to(e, V, ((k as usize * 3 + i) % VALS as usize) as u32);
            }
            if k == 1 {
                eng.history_observe(V, &vs).unwrap();
            }
            times.push(eng.history_clock(V).unwrap());
            if Some(k) == drop_at {
                eng.delete_history_before(V, times[k as usize / 2]).unwrap();
            }
            if k == ckpt_at {
                eng.history_checkpoint(V).unwrap();
            }
        }
        let hz = eng.history_starts_at(V).unwrap();
        let mut lines = vec![format!("{hz}")];
        for &t in times.iter().filter(|&&t| t >= hz) {
            for &e in &rows {
                lines.push(format!("r {e} {t} {}", eng.value_at(e, V, t).unwrap().value.map_or(-1, |v| v as i64)));
            }
            for v in 0..VALS {
                let mut d = eng.pull_at(V, v, t).unwrap();
                d.sort_unstable();
                lines.push(format!("d {v} {t} {}", d.iter().map(|x| x.to_string()).collect::<Vec<_>>().join(",")));
            }
        }
        std::fs::write(dir.join("answers.txt"), lines.join("\n")).unwrap();
        die();
    }

    fn run_child(test: &str, p: &Path, rounds: u32, ckpt_at: u32, drop_at: Option<u32>) {
        let st = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture", "--test-threads", "1"])
            .env("COLHIST_MARK_CHILD", p.to_str().unwrap())
            .env("COLHIST_MARK_ARGS", format!("{rounds} {ckpt_at} {}", drop_at.map_or(-1, i64::from)))
            .status()
            .unwrap();
        assert!(!st.success(), "前提: 子が落ちた");
    }

    fn maybe_child() {
        if let Ok(dir) = std::env::var("COLHIST_MARK_CHILD") {
            let a: Vec<i64> = std::env::var("COLHIST_MARK_ARGS").unwrap().split(' ').map(|x| x.parse().unwrap()).collect();
            child(Path::new(&dir), a[0] as u32, a[1] as u32, (a[2] >= 0).then_some(a[2] as u32));
        }
    }

    /// 子の控えた答えと開き直した engine を比べる。
    fn check(eng: &Engine, p: &Path) {
        let txt = std::fs::read_to_string(p.join("answers.txt")).unwrap();
        let mut it = txt.lines();
        let hz: u64 = it.next().unwrap().parse().unwrap();
        assert_eq!(eng.history_starts_at(V).unwrap(), hz);
        let mut n = 0;
        for line in it {
            let f: Vec<&str> = line.split(' ').collect();
            match f[0] {
                "r" => {
                    let (e, t, v): (EntityId, u64, i64) = (f[1].parse().unwrap(), f[2].parse().unwrap(), f[3].parse().unwrap());
                    assert_eq!(eng.value_at(e, V, t).unwrap().value.map_or(-1, |x| x as i64), v, "row {e:#x} 時点 {t}");
                }
                _ => {
                    let (v, t): (u64, u64) = (f[1].parse().unwrap(), f[2].parse().unwrap());
                    let want: Vec<u64> = f.get(3).filter(|s| !s.is_empty()).map_or(Vec::new(), |s| s.split(',').map(|x| x.parse().unwrap()).collect());
                    let mut got = eng.pull_at(V, v, t).unwrap();
                    got.sort_unstable();
                    assert_eq!(got, want, "値の行集合 v = {v} 時点 {t}");
                }
            }
            n += 1;
        }
        assert!(n > 0);
    }

    fn file(p: &Path, suffix: &str) -> PathBuf {
        p.join("hist").join(format!("{:04}.{suffix}", 0))
    }

    /// 書き出した後に書いて落ちる: 開く時は印より後だけを繋ぎ直し (戻せた印 = 書き出した印)、 値の行集合は log から戻る。 答えは落ちる前と
    /// 同じ。 その後きれいに閉じて開けば、 繋ぎ直さずに heads と値の行集合が戻る。
    #[test]
    fn crash_after_a_checkpoint_relinks_only_after_the_mark() {
        maybe_child();
        let s = Scratch::new("mark_crash");
        let p = s.db();
        drop(create_sections(&p, false, Some(6)));
        run_child("marks::crash_after_a_checkpoint_relinks_only_after_the_mark", &p, 20, 12, None);
        let eng = reopen(&p);
        let (_, restored, decks) = eng.history_marks(V).unwrap();
        let restored = restored.expect("印から戻せた");
        assert!(restored > 0, "書き出した印が戻らない");
        assert_eq!(decks, VALS as usize, "値の行集合が log から戻らない");
        check(&eng, &p);
        drop(eng);
        let eng = reopen(&p);
        assert_eq!(eng.history_heads_loaded(V), Ok(true), "きれいに閉じた後に繋ぎ直した");
        assert_eq!(eng.history_marks(V).unwrap().2, VALS as usize);
        check(&eng, &p);
    }

    /// 書き足しの途中で落ちた像 (中身だけ届いた): 値の行集合の log と heads の差分の log の末尾を切る / 確かめを壊す。 前の印に戻り、 答えは同じ。
    #[test]
    fn torn_logs_fall_back_to_the_previous_mark() {
        maybe_child();
        for cut in [1usize, 7, 40] {
            let s = Scratch::new(&format!("mark_torn{cut}"));
            let p = s.db();
            drop(create_sections(&p, false, Some(6)));
            run_child("marks::torn_logs_fall_back_to_the_previous_mark", &p, 16, 10, None);
            for f in ["byval", "hlog"] {
                let path = file(&p, f);
                let len = std::fs::metadata(&path).unwrap().len();
                let f2 = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
                f2.set_len(len.saturating_sub(cut as u64).max(32)).unwrap();
            }
            let eng = reopen(&p);
            check(&eng, &p);
        }
    }

    /// 印だけ届いた像: heads の差分が指す entry が file に無い (entry の page が届かなかった)。 差分の突き合わせで外れ、 前の印 (無ければ
    /// 全部を繋ぎ直す) に戻る。 答えは同じ。
    #[test]
    fn mark_without_content_is_rejected() {
        maybe_child();
        let s = Scratch::new("mark_nocontent");
        let p = s.db();
        drop(create_sections(&p, false, Some(6)));
        run_child("marks::mark_without_content_is_rejected", &p, 16, 10, None);
        // 最後の差分を書き換えて確かめも合わせて書き直す
        let path = file(&p, "hlog");
        let mut b = std::fs::read(&path).unwrap();
        let mut off = 32;
        let mut last = None;
        while off + 8 <= b.len() {
            let n = u32::from_le_bytes(b[off + 4..off + 8].try_into().unwrap()) as usize;
            if off + 8 + n + 8 > b.len() {
                break;
            }
            last = Some((off, n));
            off += 8 + n + 8;
        }
        let (o, n) = last.expect("差分がある");
        assert!(n >= 16 + 12, "前提: 差分に場所がある");
        // 差分 = (前の印 u64, 印 u64, (場所 u32, 糸 u64)...)。 1 つ目の場所の糸を印より後の entry に向ける (= 印より前の entry が
        // 届いていない像: 糸の先が繋いでいない / 無い)
        let to = u64::from_le_bytes(b[o + 8 + 8..o + 8 + 16].try_into().unwrap());
        b[o + 8 + 16 + 4..o + 8 + 16 + 12].copy_from_slice(&(to + 3).to_le_bytes());
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        for &x in &b[o..o + 8 + n] {
            h ^= u64::from(x);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        b[o + 8 + n..o + 16 + n].copy_from_slice(&h.to_le_bytes());
        std::fs::write(&path, &b).unwrap();
        let eng = reopen(&p);
        // 差分は捨てた: 戻せた印はその差分の印より前
        let restored = eng.history_marks(V).unwrap().1.expect("前の印に戻る");
        assert!(restored < to, "印だけ届いた差分を当てた (戻せた印 {restored} / 差分の印 {to})");
        check(&eng, &p);
    }

    /// 古い区間を捨てた (値の行集合の古い差分を畳んで log を書き直した) 後に書いて落ちる: 開き直しの答えと値の行集合は同じ。
    #[test]
    fn decks_survive_a_drop_and_a_crash() {
        maybe_child();
        let s = Scratch::new("mark_drop");
        let p = s.db();
        drop(create_sections(&p, false, Some(5)));
        run_child("marks::decks_survive_a_drop_and_a_crash", &p, 24, 18, Some(14));
        let eng = reopen(&p);
        assert!(eng.history_sections(V).unwrap().1 > 0, "前提: 捨てた");
        check(&eng, &p);
    }
}

/// 書き出した後に、 cell を書けなかった書き込み (戻しの 「遅くとも」 の entry が足される) をして落ちる: 開く時、 印より後に 「遅くとも」 の
/// entry のある場所は鎖ごと繋ぎ直す (遅い道)。 書き込みと戻しが両方とも鎖に入る。
#[test]
#[cfg(feature = "crashsim")]
fn crash_after_a_rolled_back_write_relinks_the_slot() {
    if let Ok(dir) = std::env::var("COLHIST_ROLLBACK_CHILD") {
        let eng = reopen(Path::new(&dir));
        let a = eng.entity_in("t").unwrap();
        eng.tie_to(a, V, 1u32);
        eng.tie_to(a, V, 2u32);
        eng.history_checkpoint(V).unwrap();
        eng.history_test_fail_next_cell_write(V).unwrap();
        eng.tie_to(a, V, 3u32);
        std::fs::write(Path::new(&dir).join("row.txt"), a.to_string()).unwrap();
        die();
    }
    let s = Scratch::new("rollbackcrash");
    let p = s.db();
    drop(create(&p, false));
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_after_a_rolled_back_write_relinks_the_slot", "--nocapture", "--test-threads", "1"])
        .env("COLHIST_ROLLBACK_CHILD", p.to_str().unwrap())
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let a: EntityId = std::fs::read_to_string(p.join("row.txt")).unwrap().parse().unwrap();
    let eng = reopen(&p);
    // WAL の再生が書き込み (3) を当て直すので cell は 3 になりうる。 鎖には書き込みと戻しが両方入り、 最新 = cell
    let h: Vec<(Option<u64>, bool)> = eng.history(a, V).unwrap().iter().map(|c| (c.value, c.observed)).collect();
    assert_eq!(h[..2], [(Some(1), false), (Some(2), false)], "{h:?}");
    assert!(h.contains(&(Some(3), false)), "書けなかった書き込みが鎖に無い: {h:?}");
    assert!(h.contains(&(Some(2), true)), "戻しの 「遅くとも」 が鎖に無い: {h:?}");
    assert_eq!(h.last().unwrap().0, eng.get(a, V), "最新 = cell: {h:?}");
}

/// 宣言を外して `tables` を書いた後・file を消す前に落ちる (Windows は開いている map の file を消せず、 同じく file だけが残る):
/// 次に書き手で開いた時に、 宣言の無い列の file を消す。 宣言のある列の file と答えは残る (レビュー A13)。
#[test]
#[cfg(feature = "crashsim")]
fn files_left_by_an_interrupted_drop_are_removed_at_open() {
    if let Ok(dir) = std::env::var("COLHIST_DROPDECL_CHILD") {
        let eng = reopen(Path::new(&dir));
        assert_eq!(eng.declare_history(W), Ok(true));
        let e = eng.entity_in("t").unwrap();
        for k in 0..5u32 {
            eng.tie_to(e, V, k);
            eng.tie_to(e, W, k);
        }
        std::fs::write(Path::new(&dir).join("row.txt"), e.to_string()).unwrap();
        let _ = eng.drop_history(W);
        unreachable!("drop_history は落ちるはず");
    }
    let s = Scratch::new("dropdecl");
    let p = s.db();
    drop(create_sections(&p, false, None));
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "files_left_by_an_interrupted_drop_are_removed_at_open", "--nocapture", "--test-threads", "1"])
        .env("COLHIST_DROPDECL_CHILD", p.to_str().unwrap())
        .env("ENCHU_TEST_ABORT_AFTER_DROP_DECL", "1")
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let eng = reopen(&p);
    let (v, w) = (eng.himo_id(V).unwrap(), eng.himo_id(W).unwrap());
    assert_eq!(eng.history_declarations(), vec![V.to_string()], "前提: 外した宣言は書けていた");
    let pre_v = format!("{v:04}.");
    let pre_w = format!("{w:04}.");
    let left = hist_files(&p);
    assert!(!left.iter().any(|n| n.starts_with(&pre_w)), "外した列の file が残った: {left:?}");
    assert!(left.iter().any(|n| n.starts_with(&pre_v)), "宣言のある列の file まで消した: {left:?}");
    let e: EntityId = std::fs::read_to_string(p.join("row.txt")).unwrap().parse().unwrap();
    let h = eng.history(e, V).unwrap();
    assert_eq!(h.last().unwrap().value, Some(4));
    assert_eq!(eng.declare_history(W), Ok(true), "外した列は宣言し直せる");
    assert_eq!(eng.history(e, W).unwrap().len(), 1, "宣言し直した列は今の値だけから始まる");
}

fn create_with_tag(p: &Path) -> Arc<Engine> {
    let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 1024).unwrap();
    eng.define_table("t", 16).unwrap();
    eng.define_himo_in("t", "g", ValueType::Tag, 0).unwrap();
    eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    Engine::concurrentize_with_oplog(eng, CAP).unwrap()
}

/// 語の回収は次に開いた時から効く: 同じ session で回収を入れた後の Tag 列の宣言も断る (前は memory の印だけを見て通し、 開き直すと
/// Tag 列に履歴のある回収 DB になった: レビュー B1)。
#[test]
fn declare_after_vocab_reclaim_in_the_same_session_is_refused() {
    let s = Scratch::new("reclaim2");
    let p = s.db();
    let eng = create_with_tag(&p);
    eng.enable_vocab_reclaim().unwrap();
    let r = eng.declare_history("t.g");
    assert!(r.is_err(), "回収を入れた後に Tag 列を宣言した: {r:?}");
    assert_eq!(eng.declare_history(V), Ok(true), "Tag でない列は宣言できる");
    drop(eng);
    let eng = reopen(&p);
    assert_eq!(eng.history_declarations(), vec![V.to_string()]);
}

/// 書き手で開く時に宣言した列の file を開けない (一時の失敗): 開くのを断り、 宣言も file も変えない。 readonly は開いて読みを
/// `Unavailable` にする。 file が戻れば前の履歴のまま開ける (前は宣言ごと捨てて `HIS1` の無い tables を書いた: レビュー B3)。
#[test]
fn a_declaration_that_cannot_be_opened_is_kept() {
    let s = Scratch::new("cannotopen");
    let p = s.db();
    let eng = create(&p, false);
    let e = eng.entity_in("t").unwrap();
    for k in 0..4u32 {
        eng.tie_to(e, V, k);
    }
    let id = eng.himo_id(V).unwrap();
    drop(eng);
    // 開けない像: 列の entry の file の所を別の物 (directory) にする
    let seg = p.join("hist").join(format!("{id:04}.seg"));
    let aside = p.join("seg.aside");
    std::fs::rename(&seg, &aside).unwrap();
    std::fs::create_dir(&seg).unwrap();
    let r = Engine::open_concurrent_with_oplog(p.to_str().unwrap(), CAP);
    assert!(r.is_err(), "開けない宣言のまま書き手で開いた");
    drop(r);
    {
        let ro = Engine::open_readonly(p.to_str().unwrap()).unwrap();
        assert_eq!(ro.history_declarations(), vec![V.to_string()]);
        assert!(matches!(ro.history(e, V), Err(HistError::Unavailable)), "{:?}", ro.history(e, V).map(|h| h.len()));
    }
    std::fs::remove_dir(&seg).unwrap();
    std::fs::rename(&aside, &seg).unwrap();
    let eng = reopen(&p);
    assert_eq!(eng.history_declarations(), vec![V.to_string()], "宣言が消えた");
    let h: Vec<Option<u64>> = eng.history(e, V).unwrap().iter().map(|c| c.value).collect();
    assert_eq!(h, vec![Some(0), Some(1), Some(2), Some(3)]);
}

/// 列の file が無い (backup が hist/ を落とした) / 壊れた (magic): 書き手でも開き、 宣言は持ち越して読みは `Unavailable`、
/// `drop_history` で外して宣言し直せる (前は書き手で二度と開けず、 外す道も無かった: レビュー 2 回目 D1)。
#[test]
fn missing_or_damaged_history_files_are_kept_as_a_declaration() {
    for damage in ["missing", "magic"] {
        let s = Scratch::new(&format!("d1_{damage}"));
        let p = s.db();
        let eng = create(&p, false);
        let e = eng.entity_in("t").unwrap();
        for k in 0..4u32 {
            eng.tie_to(e, V, k);
        }
        let id = eng.himo_id(V).unwrap();
        drop(eng);
        let seg = p.join("hist").join(format!("{id:04}.seg"));
        match damage {
            "missing" => {
                for n in hist_files(&p) {
                    std::fs::remove_file(p.join("hist").join(n)).unwrap();
                }
            }
            _ => {
                let mut b = std::fs::read(&seg).unwrap();
                b[0..4].copy_from_slice(b"XXXX");
                std::fs::write(&seg, b).unwrap();
            }
        }
        let eng = reopen(&p);
        assert_eq!(eng.history_declarations(), vec![V.to_string()], "({damage}) 宣言が消えた");
        assert!(matches!(eng.history(e, V), Err(HistError::Unavailable)), "({damage})");
        assert_eq!(eng.get(e, V), Some(3), "({damage}) 今の値");
        eng.tie_to(e, V, 7u32);
        assert_eq!(eng.drop_history(V), Ok(true), "({damage}) 外せない");
        assert_eq!(eng.declare_history(V), Ok(true), "({damage}) 宣言し直せない");
        eng.tie_to(e, V, 8u32);
        let h: Vec<Option<u64>> = eng.history(e, V).unwrap().iter().map(|c| c.value).collect();
        assert_eq!(h.last(), Some(&Some(8)), "({damage}) {h:?}");
        drop(eng);
        let eng = reopen(&p);
        assert_eq!(eng.history(e, V).unwrap().last().unwrap().value, Some(8), "({damage})");
    }
}

/// WAL の無い DB の `history_settle_now` は宣言した列の時計を全部進める: 返した時刻の後に別の宣言列へ書いた分は、 返した時刻より
/// 後に並ぶ (前は名を挙げた列だけを進め、 同じ ms に別の列へ書いた分が返した時刻以下に入った: レビュー 2 回目 D4)。
#[test]
fn settle_now_without_a_wal_moves_every_declared_column() {
    let s = Scratch::new("d4");
    let p = s.db();
    {
        let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 4096).unwrap();
        eng.define_table("t", ROWS).unwrap();
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        eng.define_himo_in("t", "w", ValueType::Number, 0).unwrap();
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
    }
    let eng = Engine::open_standalone(p.to_str().unwrap()).unwrap();
    assert_eq!(eng.declare_history(V), Ok(true));
    assert_eq!(eng.declare_history("t.w"), Ok(true));
    let e = eng.entity_in("t").unwrap();
    for k in 0..200u32 {
        let t = eng.history_settle_now(V).unwrap();
        eng.tie_to(e, "t.w", k + 1);
        let last = eng.history(e, "t.w").unwrap().last().unwrap().time;
        assert!(last > t, "({k}) 返した時刻 {t} の後の書き込みが {last} に並んだ");
    }
}

/// replica は列の履歴を持たない: replica で宣言を断り、 宣言のある DB を replica にするのも断る (レビュー B6)。
#[test]
fn replica_mode_and_history_refuse_each_other() {
    let s = Scratch::new("replica");
    let p = s.db();
    let eng = create(&p, false);
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| eng.set_replica_mode(true)));
    assert!(r.is_err(), "宣言のある DB を replica にした");
    assert!(!eng.is_replica());
    assert_eq!(eng.drop_history(V), Ok(true));
    eng.set_replica_mode(true);
    assert!(eng.declare_history(V).is_err(), "replica で宣言した");
    eng.set_replica_mode(false);
    assert_eq!(eng.declare_history(V), Ok(true));
    drop(eng);
    assert!(Engine::open_concurrent_replica(p.to_str().unwrap(), CAP).is_err(), "宣言のある DB を replica で開いた");
}

/// 宣言 (`tables`) を書けない時: 宣言は Err で何も残さず、 外しは Err で宣言も file も残す (前は宣言は Ok を返して次に開くと消え、
/// 外しは書けなくても列を外した: レビュー B8)。
#[test]
#[cfg(feature = "crashsim")]
fn declarations_that_cannot_be_written() {
    let s = Scratch::new("declwrite");
    let p = s.db();
    let eng = create(&p, false);
    let e = eng.entity_in("t").unwrap();
    eng.tie_to(e, W, 7u32);
    let w = eng.himo_id(W).unwrap();
    eng.history_test_fail_declarations(true);
    assert!(eng.declare_history(W).is_err(), "宣言を書けないのに宣言した");
    assert_eq!(eng.history_declarations(), vec![V.to_string()]);
    assert!(!hist_files(&p).iter().any(|n| n.starts_with(&format!("{w:04}."))), "断った宣言の file が残った");
    assert!(eng.drop_history(V).is_err(), "宣言を書けないのに外した");
    eng.tie_to(e, V, 3u32);
    assert_eq!(eng.history(e, V).unwrap().last().unwrap().value, Some(3), "外せなかった列は書き込みを続けて足す");
    eng.history_test_fail_declarations(false);
    drop(eng);
    let eng = reopen(&p);
    assert_eq!(eng.history_declarations(), vec![V.to_string()]);
    assert_eq!(eng.history(e, V).unwrap().last().unwrap().value, Some(3));
}

/// 外しが宣言・列・file を外した後に version を戻せなくても Ok (前は Err を返し、 呼び直すと Ok(false): 「書けなければ何も変えずに
/// Err」 と食い違った。 version は次に書き手で開いた時に戻す: レビュー 2 回目 D8)。
#[test]
#[cfg(feature = "crashsim")]
fn a_drop_whose_version_cannot_be_set_back() {
    let s = Scratch::new("d8_unstamp");
    let p = s.db();
    let eng = create(&p, false);
    let e = eng.entity_in("t").unwrap();
    eng.tie_to(e, V, 1u32);
    let v = eng.himo_id(V).unwrap();
    eng.history_test_fail_unstamp(true);
    assert_eq!(eng.drop_history(V), Ok(true), "外し終えたのに Err");
    assert!(eng.history_declarations().is_empty());
    assert!(!hist_files(&p).iter().any(|n| n.starts_with(&format!("{v:04}."))), "外した列の file が残った");
    assert_eq!(eng.drop_history(V), Ok(false));
    eng.history_test_fail_unstamp(false);
    drop(eng);
    let eng = reopen(&p);
    assert!(eng.history_declarations().is_empty());
    assert_eq!(eng.declare_history(V), Ok(true));
}
