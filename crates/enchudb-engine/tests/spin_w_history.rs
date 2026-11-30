//! スピン 案 W の試作 (`declare_history`): 宣言した列の書き込みを identity ごとに持つ履歴を、 素朴な模型 (全部の書き込みを時刻の順に
//! 当てた真実) と比べる。
//!
//! - 書き込み・外す・行の削除・場所の使い回し・開き直し・宣言の無い列への書き込みを random に混ぜ、 各 identity の変更の一覧 /
//!   時点 t の値 / 更新の回数で引いた値 / 時点 t のデッキ を模型と比べる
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

const CAP: usize = 4 * 1024 * 1024;
const V: &str = "t.v";
const W: &str = "t.w";
/// 表の行の数 (小さくして場所を使い回させる)
const ROWS: u32 = 8;
const VALUES: u64 = 5;

struct Scratch(PathBuf);
impl Scratch {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!("enchu_spin_w_{}_{tag}", std::process::id()));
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
    let p = db.to_str().unwrap();
    let mut eng = if versions { Engine::create_with_cell_version(p, 4096).unwrap() } else { Engine::create_with_capacity(p, 4096).unwrap() };
    eng.define_table("t", ROWS).unwrap();
    eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
    eng.define_himo_in("t", "w", ValueType::Number, 0).unwrap();
    eng.flush().unwrap();
    eng.persist_tables().unwrap();
    let eng = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
    assert_eq!(eng.declare_history(V), Ok(true));
    assert_eq!(eng.declare_history(V), Ok(false));
    eng
}

fn reopen(db: &Path) -> Arc<Engine> {
    Engine::open_concurrent_with_oplog(db.to_str().unwrap(), CAP).unwrap()
}

/// 模型: identity ごとの (時刻, 値) の並び (時刻の順)。 地平 = 宣言の時刻。
#[derive(Default, Clone)]
struct Model {
    horizon: u64,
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
        assert!(clock >= last, "時計が戻った");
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
        assert_eq!(got, *card, "identity {e:#x} の変更の一覧");
        for (i, c) in h.iter().enumerate() {
            assert_eq!(c.seq, i as u32, "更新の回数");
            assert!(!c.observed, "時刻の分からない entry がある (identity {e:#x}): {h:?}");
            assert_eq!(eng.value_at_seq(e, V, i as u32).unwrap().map(|x| (x.time, x.value)), Some(card[i]), "{i} 回目");
        }
        assert_eq!(eng.value_at_seq(e, V, card.len() as u32).unwrap(), None);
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
        // 詰め直しの土台 (時刻 = 地平) は cell の版数より後でよい (地平の時点の値)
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
    // 時点 t のデッキ (時刻を少し選ぶ + 今)
    let mut ts: Vec<u64> = if m.times.is_empty() { Vec::new() } else { (0..6).map(|_| m.times[rng.below(m.times.len() as u64) as usize]).collect() };
    ts.retain(|&t| t >= m.horizon);
    ts.push(eng.history_clock(V).unwrap());
    ts.push(m.horizon);
    for t in ts {
        for v in 0..VALUES {
            let got: BTreeSet<EntityId> = eng.pull_at(V, v, t).unwrap().into_iter().collect();
            assert_eq!(got, m.deck(v, t), "時点 {t} に v = {v} だった行");
        }
    }
}

/// 模型を詰め直す: 地平 `h` より前の変更を、 `h` の時点の値 (あれば) 1 つに畳む。
fn trim_model(m: &mut Model, h: u64) {
    m.horizon = h;
    for card in m.cards.values_mut() {
        let at = card.iter().rev().find(|x| x.0 <= h).and_then(|x| x.1);
        card.retain(|x| x.0 > h);
        if let Some(v) = at {
            card.insert(0, (h, Some(v)));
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
    let mut eng = create(&db, versions);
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
                // 詰め直す: 地平を今までの変更の時刻のどれか (か今) に
                let t = if m.times.is_empty() || rng.below(4) == 0 {
                    eng.history_clock(V).unwrap()
                } else {
                    m.times[rng.below(m.times.len() as u64) as usize]
                };
                if let Some(r) = eng.history_trim_to(V, t).unwrap() {
                    assert!(r.horizon <= t && r.horizon > m.horizon, "新しい地平 {} (t {t}, 前 {})", r.horizon, m.horizon);
                    trim_model(&mut m, r.horizon);
                    trims += 1;
                } else {
                    assert!(t <= m.horizon, "詰め直さなかった (t {t} > 地平 {})", m.horizon);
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
    assert_eq!(n_entries as usize, m.cards.values().map(|c| c.len()).sum::<usize>());
}

/// 残す長さ: 詰め直し (地平より古い変更を地平の時点の値に畳む) を混ぜても模型と合う。 開き直しも混ぜる (地平は `{db}/tables` と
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

/// 宣言の時に値のある行は宣言の時刻 (地平) の entry を持ち、 地平より前は TooOld。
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
        assert_eq!(c.seq, i as u32);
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

/// 写した DB にも履歴が付いて行く: 開いている engine の `snapshot_export` と、 閉じた DB の `copy_db_dir`。 写し先を開くと宣言があり、
/// 行ごとの変更の並びと時点 t の値・デッキが元と同じ。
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
        assert_eq!(d, want_deck, "{}: 時点 t のデッキ", dst.display());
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

/// 断る宣言: Leaf の列・sync する DB。 履歴のある DB は sync を有効にできない。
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
    assert!(eng.declare_history("t.l").is_err());
    assert!(eng.declare_history("nope").is_err());
    eng.declare_history(V).unwrap();
    assert!(eng.enable_sync_tables().is_err(), "履歴のある DB は sync しない");
    let s2 = Scratch::new("refuse_sync");
    let p2 = s2.db();
    let mut e2 = Engine::create_with_capacity(p2.to_str().unwrap(), 1024).unwrap();
    e2.define_table("t", 16).unwrap();
    e2.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
    e2.enable_sync_tables().unwrap();
    assert!(e2.declare_history(V).is_err(), "sync する DB は宣言できない");
}

/// レビュー 1 回目の 2: WAL の無い session の途中の flush は 「きれいに閉じた」 の印を立てる。 その後に書いて (閉じずに) 落ちても、
/// 次に開く時に前の heads を貼らない (書き手で開いた時に heads の file を外す)。
#[test]
fn standalone_flush_then_crash_keeps_history() {
    // 子 process: 単独で開いて flush した後に書き、 閉じずに落ちる (abort)
    if let Ok(dir) = std::env::var("SPINW_FLUSHCRASH_CHILD") {
        let a: EntityId = std::env::var("SPINW_ROW").unwrap().parse().unwrap();
        let mut eng = Engine::open_standalone(&dir).unwrap();
        eng.flush().unwrap();
        eng.tie_to(a, V, 2u32);
        eng.tie_to(a, V, 3u32);
        std::process::abort();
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
        .env("SPINW_FLUSHCRASH_CHILD", p.to_str().unwrap())
        .env("SPINW_ROW", a.to_string())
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
/// 長くする) × 3 回。 止まった書き手は 「履歴なし」 を見て cell を書いた後に見直す / 地平より前の時刻を地平に寄せる、 のどちらかを通る。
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
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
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
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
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
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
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

/// 並んだ書き手 (4 本、 重なる行): 終わった後に、 各行の集まりの最新 = cell、 時刻は鎖の上で増える、 時点 t のデッキは 1 行の読みと合う。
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
            // (時点, 確定の線, デッキ, 行ごとの値)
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
        assert_eq!(&now, deck, "確定の線 {c} のデッキ v = {v} が後から変わった");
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
                assert_eq!(c.seq, i as u32);
            }
        }
        // 生きている行: 集まりの最新 = cell (像で生きている行を数える: 模型の生きている行のうち像に居る物)
        let mut checked = 0;
        for (&e, _) in &m.cards {
            let cell = eng.get(e, V);
            let h = eng.history(e, V).unwrap();
            let last = h.last().and_then(|c| c.value);
            if eng.is_live(e) {
                assert_eq!(last, cell, "identity {e:#x}: 集まりの最新と cell");
                checked += 1;
            } else {
                assert_eq!(last, None, "identity {e:#x}: 消えた行の最新に値が残る");
            }
        }
        let (_, obs, _, _) = eng.history_stats(V).unwrap();
        assert!(obs >= observed, "列の 「遅くとも」 の数 {obs} < identity ごとの和 {observed}");
        deck_agrees(&eng, m);
        deck_agrees(&eng, m);
        drop(eng);
        (observed, checked)
    }

    /// 像を開いた engine で、 時点 t のデッキが各 identity の時点 t の値と合う (デッキと 1 行の読みが同じ履歴を見ている)。
    fn deck_agrees(eng: &Engine, m: &Model) {
        let mut ts: Vec<u64> = m.times.iter().step_by(37).copied().collect();
        ts.push(eng.history_clock(V).unwrap());
        for t in ts {
            for v in 0..VALUES {
                let got: BTreeSet<EntityId> = eng.pull_at(V, v, t).unwrap().into_iter().collect();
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
                assert_eq!(got, want, "像: 時点 {t} のデッキ v = {v} と 1 行の読み");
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
                if p == phase && std::thread::current().name() == Some("spin-w-sync") && std::mem::take(&mut *once.lock().unwrap()) {
                    crashsim::capture(&live, &img, mode).unwrap();
                }
            })));
            let e2 = eng.clone();
            std::thread::Builder::new().name("spin-w-sync".into()).spawn(move || e2.oplog_sync().unwrap()).unwrap().join().unwrap();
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
                assert_eq!(last, eng.get(e, V), "identity {e:#x}: 集まりの最新と cell");
                checked += 1;
            } else {
                assert_eq!(last, None, "identity {e:#x}: 消えた行の最新に値が残る");
            }
        }
        drop(eng);
        (observed, checked)
    }

    #[test]
    fn power_loss_images_without_sync_reconcile() {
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

    #[test]
    fn power_loss_images_reconcile() {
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

/// 書き手 (WAL あり / なし) と読み手が動く間に詰め直す: 終わった後、 各行の最新 = cell、 地平より前は TooOld、 鎖の時刻は地平以上で増え、
/// 前の file (`.old` / `.trim`) は残らず、 disk が減る。 書き手は詰め直しの間に止まらずに書ける。
#[test]
fn trim_while_writers_and_readers_run() {
    for (round, wal) in [(0u64, true), (1, false), (2, true), (3, false)] {
        let s = Scratch::new(&format!("trimrace{round}"));
        let p = s.db();
        let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 65_536).unwrap();
        eng.define_table("t", 30_000).unwrap();
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
        let rows: Vec<EntityId> = (0..20_000).map(|_| eng.entity_in("t").unwrap()).collect();
        let eng = if wal { Engine::concurrentize_with_oplog(eng, CAP).unwrap() } else { Arc::new(eng) };
        eng.declare_history(V).unwrap();
        // 前の分: 1 行 10 回ほど
        let mut r = Rng(round + 17);
        for _ in 0..200_000 {
            let e = rows[r.below(rows.len() as u64) as usize];
            eng.tie_to(e, V, r.below(VALUES) as u32);
        }
        let mid = eng.history_clock(V).unwrap();
        let before: Vec<Option<u64>> = rows.iter().map(|&e| eng.value_at(e, V, mid).unwrap().value).collect();
        std::thread::sleep(std::time::Duration::from_millis(3));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut hs: Vec<_> = (0..3u64)
            .map(|k| {
                let (eng, rows, stop, writes) = (eng.clone(), rows.clone(), stop.clone(), writes.clone());
                std::thread::spawn(move || {
                    let mut r = Rng(k * 7919 + round * 31 + 3);
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        let e = rows[r.below(rows.len() as u64) as usize];
                        eng.tie_to(e, V, r.below(VALUES) as u32);
                        writes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        std::thread::sleep(std::time::Duration::from_micros(20));
                    }
                })
            })
            .collect();
        // 読み手: 詰め直しの前の時点 (地平より後) の答えは変わらない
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
        let rep = eng.history_trim_to(V, mid).unwrap().expect("詰め直した");
        let w1 = writes.load(std::sync::atomic::Ordering::Relaxed);
        assert!(w1 > w0, "詰め直しの間に書けなかった");
        assert_eq!(rep.horizon, mid);
        std::thread::sleep(std::time::Duration::from_millis(20));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        hs.into_iter().for_each(|h| h.join().unwrap());
        assert!(rep.entries_after < rep.entries_before, "{rep:?}");
        assert!(rep.bytes_after < rep.bytes_before, "{rep:?}");
        for (i, &e) in rows.iter().enumerate() {
            let h = eng.history(e, V).unwrap();
            assert_eq!(h.last().and_then(|c| c.value), eng.get(e, V), "row {e:#x}: 最新と cell ({h:?})");
            assert!(h.iter().all(|c| c.time >= mid), "row {e:#x}: 地平より前の entry");
            for w in h.windows(2) {
                assert!(w[0].time < w[1].time, "row {e:#x}: 時刻の順 {h:?}");
            }
            assert!(matches!(eng.value_at(e, V, mid - 1), Err(HistError::TooOld { .. })));
            assert_eq!(eng.value_at(e, V, mid).unwrap().value, before[i], "row {e:#x}: 地平の時点の値");
        }
        let left: Vec<String> = std::fs::read_dir(p.join("hist"))
            .unwrap()
            .map(|d| d.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".old") || n.contains(".trim"))
            .collect();
        assert!(left.is_empty(), "残った file: {left:?}");
    }
}

/// 残す長さは `{db}/tables` (`HIK1`) に残り、 開き直した後の `history_trim` が使う。 残す長さを決めない DB の `tables` に HIK1 は無い。
#[test]
fn keep_length_survives_reopen() {
    let s = Scratch::new("keep");
    let db = s.db();
    let eng = create(&db, false);
    let e = eng.entity_in("t").unwrap();
    eng.tie_to(e, V, 1u32);
    let tables = || std::fs::read(db.join("tables")).unwrap();
    let has = |b: &[u8], m: &[u8]| b.windows(4).any(|w| w == m);
    assert!(has(&tables(), b"HIS1") && !has(&tables(), b"HIK1"));
    assert_eq!(eng.history_trim(V), Ok(None), "残す長さが無いのに詰め直した");
    eng.history_set_keep(V, 1).unwrap();
    assert!(has(&tables(), b"HIK1"));
    std::thread::sleep(std::time::Duration::from_millis(5));
    eng.tie_to(e, V, 2u32);
    let t2 = eng.history_clock(V).unwrap();
    drop(eng);
    let eng = reopen(&db);
    std::thread::sleep(std::time::Duration::from_millis(5));
    let r = eng.history_trim(V).unwrap().expect("残す長さで詰め直す");
    // 地平は 今 − 残す長さ と確定の線 (= 最後の変更) の小さい方
    assert!(r.horizon >= t2, "地平 {} は最後の変更 {t2} 以後", r.horizon);
    let h = eng.history(e, V).unwrap();
    assert_eq!(h.len(), 1, "{h:?}");
    assert!(h[0].base && h[0].value == Some(2));
    assert!(matches!(eng.value_at(e, V, r.horizon - 1), Err(HistError::TooOld { .. })));
    drop(eng);
    let eng = reopen(&db);
    assert_eq!(eng.history(e, V).unwrap().len(), 1);
    assert_eq!(eng.value_at(e, V, r.horizon).unwrap().value, Some(2));
    assert!(eng.history_maintain().is_empty() || eng.history(e, V).unwrap().len() == 1);
}

/// 詰め直した後に閉じずに落ちる (WAL 付き): 開き直すと、 WAL の再生は地平以前の書き込みを足さず (土台に入っている)、 地平より後の書き込みは
/// 残り、 各行の最新 = cell、 前の file は残らない。
#[test]
fn trim_then_crash_replays_only_after_the_horizon() {
    if let Ok(dir) = std::env::var("SPINW_TRIMCRASH_CHILD") {
        let eng = reopen(Path::new(&dir));
        let rows: Vec<EntityId> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
        for k in 0..6u32 {
            for &e in &rows {
                eng.tie_to(e, V, k % VALUES as u32);
            }
        }
        let mid = eng.history_clock(V).unwrap();
        for k in 1..4u32 {
            for &e in &rows {
                eng.tie_to(e, V, k);
            }
        }
        let r = eng.history_trim_to(V, mid).unwrap().unwrap();
        for &e in &rows[..4] {
            eng.tie_to(e, V, 4u32);
        }
        std::fs::write(Path::new(&dir).join("horizon.txt"), format!("{} {}", r.horizon, rows.iter().map(|e| e.to_string()).collect::<Vec<_>>().join(","))).unwrap();
        std::process::abort();
    }
    let s = Scratch::new("trimcrash");
    let p = s.db();
    drop(create(&p, false));
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "trim_then_crash_replays_only_after_the_horizon", "--nocapture", "--test-threads", "1"])
        .env("SPINW_TRIMCRASH_CHILD", p.to_str().unwrap())
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let txt = std::fs::read_to_string(p.join("horizon.txt")).unwrap();
    let (hz, rows) = txt.split_once(' ').unwrap();
    let hz: u64 = hz.parse().unwrap();
    let rows: Vec<EntityId> = rows.split(',').map(|x| x.parse().unwrap()).collect();
    let eng = reopen(&p);
    for (i, &e) in rows.iter().enumerate() {
        let h = eng.history(e, V).unwrap();
        assert!(h.iter().all(|c| c.time >= hz), "row {e:#x}: 地平より前の entry ({h:?})");
        assert!(h[0].base, "row {e:#x}: 最初は土台 ({h:?})");
        let want = if i < 4 { 4 } else { 3 };
        assert_eq!(eng.get(e, V), Some(want));
        assert_eq!(h.last().unwrap().value, Some(want), "row {e:#x}: {h:?}");
        let vals: Vec<Option<u64>> = h.iter().filter(|c| !c.base).map(|c| c.value).collect();
        let expect: Vec<Option<u64>> = if i < 4 { vec![Some(1), Some(2), Some(3), Some(4)] } else { vec![Some(1), Some(2), Some(3)] };
        assert_eq!(vals, expect, "row {e:#x}: 地平の後の変更 ({h:?})");
        assert!(matches!(eng.value_at(e, V, hz - 1), Err(HistError::TooOld { .. })));
    }
    let left: Vec<String> = std::fs::read_dir(p.join("hist"))
        .unwrap()
        .map(|d| d.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".old") || n.contains(".trim"))
        .collect();
    assert!(left.is_empty(), "残った file: {left:?}");
}

/// 詰め直しの地平は確定の線より先に出ない: 先の時刻を渡しても地平は今まで。 今の時点の読みは答え、 後の書き込みは地平より後に並ぶ。
#[test]
fn trim_to_the_future_stops_at_the_settled_line() {
    let s = Scratch::new("trimfuture");
    let db = s.db();
    let eng = create(&db, false);
    let e = eng.entity_in("t").unwrap();
    eng.tie_to(e, V, 1u32);
    eng.tie_to(e, V, 2u32);
    let now = eng.history_clock(V).unwrap();
    let r = eng.history_trim_to(V, u64::MAX >> 2).unwrap().expect("trimmed");
    assert_eq!(r.horizon, now, "地平が確定の線を越えた");
    assert_eq!(eng.value_at(e, V, now).unwrap().value, Some(2));
    eng.tie_to(e, V, 3u32);
    let h = eng.history(e, V).unwrap();
    let vals: Vec<(Option<u64>, bool, bool)> = h.iter().map(|c| (c.value, c.base, c.observed)).collect();
    assert_eq!(vals, vec![(Some(2), true, false), (Some(3), false, false)], "{h:?}");
    assert_eq!(eng.value_at(e, V, eng.history_clock(V).unwrap()).unwrap().value, Some(3));
}

/// 詰め直しは地平より後の 「行を消した」 印を写す: 消した版は詰め直しの後も `deleted`。
#[test]
fn trim_keeps_the_delete_mark() {
    let s = Scratch::new("trimdel");
    let db = s.db();
    let eng = create(&db, false);
    let a = eng.entity_in("t").unwrap();
    eng.tie_to(a, V, 1u32);
    let mid = eng.history_clock(V).unwrap();
    eng.tie_to(a, V, 2u32);
    eng.try_delete(a).unwrap();
    eng.history_trim_to(V, mid).unwrap().expect("trimmed");
    let h = eng.history(a, V).unwrap();
    let got: Vec<(Option<u64>, bool, bool)> = h.iter().map(|c| (c.value, c.base, c.deleted)).collect();
    assert_eq!(got, vec![(Some(1), true, false), (Some(2), false, false), (None, false, true)], "{h:?}");
}

/// 落ちた後の繋ぎ直しは値の変わらない entry (書き直し) を外す (`VOID`): 数えた entry の数は変更の数。
#[test]
fn crash_relink_voids_rewrites() {
    if let Ok(dir) = std::env::var("SPINW_REWRITE_CHILD") {
        let eng = reopen(Path::new(&dir));
        let a = eng.entity_in("t").unwrap();
        eng.tie_to(a, V, 1u32);
        eng.tie_to(a, V, 1u32);
        eng.tie_to(a, V, 2u32);
        eng.tie_to(a, V, 2u32);
        eng.tie_to(a, V, 3u32);
        std::fs::write(Path::new(&dir).join("row.txt"), a.to_string()).unwrap();
        std::process::abort();
    }
    let s = Scratch::new("rewritecrash");
    let p = s.db();
    drop(create(&p, false));
    let st = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_relink_voids_rewrites", "--nocapture", "--test-threads", "1"])
        .env("SPINW_REWRITE_CHILD", p.to_str().unwrap())
        .status()
        .unwrap();
    assert!(!st.success(), "前提: 子が落ちた");
    let a: EntityId = std::fs::read_to_string(p.join("row.txt")).unwrap().parse().unwrap();
    let eng = reopen(&p);
    assert_eq!(eng.history_heads_loaded(V), Ok(false), "前提: 繋ぎ直した");
    let vals: Vec<Option<u64>> = eng.history(a, V).unwrap().iter().map(|c| c.value).collect();
    assert_eq!(vals, vec![Some(1), Some(2), Some(3)]);
    let (n, observed, _, _) = eng.history_stats(V).unwrap();
    assert_eq!((n, observed), (3, 0), "書き直しの entry が外れていない");
    let t = eng.history_clock(V).unwrap();
    assert_eq!(eng.pull_at(V, 3, t).unwrap(), vec![a]);
    assert!(eng.pull_at(V, 1, t).unwrap().is_empty());
}
