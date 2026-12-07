//! #1076: 円柱を組んでいない紐の等値の読みは、 組まずに列をなめて答える。 なめた cell の数が 「列の長さ × 組む値段 ÷ なめる値段」
//! に届いたら組む。
//!
//! 守ること:
//! - **答えが同じ**: 「なめの答え」 (開いたばかりの読み手 = 組んでいない) と 「組んだ円柱の答え」 (組む口で組んだ書き手) と
//!   「素朴な模型」 (生きている行ごとに今の値を `get` で読む) が、 集合として同じ。 random な書き込み・外す・削除・書き換え・
//!   場所の使い回し (v15 の世代)・開き直し・`open_readonly` の上で、 Number / Number64 / BigInt の符号化 / Tag / Ref (世代あり・なし)
//!   の列。 等値の読み (`pull_raw` / `pull_in` / `count_value_by_id`) と AND (`query_by_id64`)。 なめの答えは場所の順 (組み直した直後の円柱と同じ)
//! - **本当になめた**: 確かめた後に、 読み手の紐が組まれていないことを見る (組まれていれば円柱の道を試しただけになる)
//! - **組む時**: k 回目で組まれる / 組まれた後は円柱の道 / 1 回で捨てる process は組まない / AND は 1 回のなめで全部の紐を見る
//!
//! 書き手と並ぶなめ (data race が無い・答えは前か後の値) は `cold_scan_runs_beside_writers`。

use enchudb_engine::engine::Engine;
use enchudb_engine::ValueType;
use enchudb_engine::himo_store::COLD_SCAN_BUILD_RATIO;

fn tmp_path(tag: &str) -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    std::env::temp_dir()
        .join(format!("enchudb-coldscan-{tag}-{}-{seq}-{nanos}", std::process::id()))
        .to_str()
        .unwrap()
        .to_string()
}

struct Cleanup(String);
impl Drop for Cleanup {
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

/// 試す列 (表 `t` の列名)。
const COLS: [&str; 5] = ["t.n", "t.n64", "t.big", "t.tag", "t.r"];
const N: usize = 0;
const N64: usize = 1;
const BIG: usize = 2;
const TAG: usize = 3;
const REF: usize = 4;
/// 値の種類 (少ないほど同じ値の行が多い)。
const DOMAIN: u64 = 6;

/// BigInt の符号化 (schema の `bigint_raw` と同じ: 符号 bit を反転)。
fn big(v: i64) -> u64 {
    (v as u64) ^ (1 << 63)
}

fn n64(k: u64) -> u64 {
    (1u64 << 40) + k * 0x1_0001
}

fn word(k: u64) -> String {
    format!("w{k}")
}

/// 表 `t` (枠 `t_cap`) の 5 列と、 ref の指す先の表 `u` (枠 `u_cap`)。
fn create(path: &str, t_cap: u32, u_cap: u32) -> Engine {
    let mut eng = Engine::create_with_capacity(path, 65_536).unwrap();
    eng.define_table("u", u_cap).unwrap();
    eng.define_himo_in("u", "x", ValueType::Number, 0).unwrap();
    eng.define_table("t", t_cap).unwrap();
    eng.define_himo_in("t", "n", ValueType::Number, 0).unwrap();
    eng.define_himo_in("t", "n64", ValueType::Number64, 0).unwrap();
    eng.define_himo_in("t", "big", ValueType::Number64, 0).unwrap();
    eng.define_himo_in("t", "tag", ValueType::Tag, 0).unwrap();
    eng.define_ref_in("t", "r", "u").unwrap();
    eng
}

/// 列 `c` の k 番目の値を書く。 Ref は `u` の行 `targets[k]`。
fn tie(eng: &Engine, row: u64, c: usize, k: u64, targets: &[u64]) {
    match c {
        N => eng.tie_to(row, COLS[N], k as u32),
        N64 => eng.tie_to(row, COLS[N64], n64(k)),
        BIG => eng.tie_to(row, COLS[BIG], big(k as i64 - 3)),
        TAG => eng.tie_text_to(row, COLS[TAG], &word(k)),
        _ => {
            if let Some(&t) = targets.get(k as usize % targets.len().max(1)) {
                eng.tie_ref_to(row, COLS[REF], t);
            }
        }
    }
}

/// 列 `c` を引く値 (engine 上の u64) の候補: 値の種類の全部 + 誰も持たない値。 Tag は語の vocab id (無い語は引かない)、 Ref は
/// 指す先の行の今の値 (生きている行と消えた行の両方) を `refs` から。
fn probe_values(eng: &Engine, c: usize, refs: &[u64]) -> Vec<u64> {
    match c {
        N => (0..=DOMAIN).collect(),
        N64 => (0..=DOMAIN).map(n64).collect(),
        BIG => (0..=DOMAIN).map(|k| big(k as i64 - 3)).collect(),
        TAG => (0..DOMAIN).filter_map(|k| eng.vocab_id(&word(k)).map(u64::from)).collect(),
        _ => refs.to_vec(),
    }
}

/// 素朴な模型: 生きている行ごとに今の値を読んで、 値 `v` の行 (eid の昇順)。
fn model(eng: &Engine, live: &[u64], conds: &[(usize, u64)]) -> Vec<u64> {
    let mut out: Vec<u64> = live.iter().copied().filter(|&e| conds.iter().all(|&(c, v)| eng.get(e, COLS[c]) == Some(v))).collect();
    out.sort_unstable();
    out
}

fn sorted(mut v: Vec<u64>) -> Vec<u64> {
    v.sort_unstable();
    v
}

/// 1 つの engine (`who`) に同じ問いを投げて、 模型の答え (`want`) と比べる。 `cold` なら、 問いの後で紐が組まれていない (本当に
/// なめた) ことと、 なめの答えが eid の順であることも見る。
fn check(eng: &Engine, who: &str, want: &Answers, cold: bool) {
    // 場所の順 (組み直した直後の円柱の読みと同じ順。 世代を持つ DB の eid は 世代 << S | 場所 なので eid の数の順とは違う)
    let bits = eng.slot_bits();
    let slot = |e: u64| if bits == 0 { e as u32 } else { (e as u32) & ((1u32 << bits) - 1) };
    let in_slot_order = |v: &[u64]| v.windows(2).all(|p| slot(p[0]) < slot(p[1]));
    let hid = |c: usize| eng.himo_id(COLS[c]).unwrap() as u16;
    for (c, v, w) in &want.eq {
        let got = eng.pull_raw(COLS[*c], *v);
        if cold {
            assert!(in_slot_order(&got), "{who}: なめの答えが場所の順でない ({} = {v:#x})", COLS[*c]);
        }
        assert_eq!(sorted(got), *w, "{who}: pull_raw {} = {v:#x}", COLS[*c]);
        assert_eq!(eng.count_value_by_id(hid(*c), *v), w.len(), "{who}: count {} = {v:#x}", COLS[*c]);
    }
    for (conds, w) in &want.and {
        let q: Vec<(u16, u64)> = conds.iter().map(|&(c, v)| (hid(c), v)).collect();
        let got = eng.query_by_id64(&q);
        if cold {
            assert!(in_slot_order(&got), "{who}: AND のなめの答えが場所の順でない");
        }
        assert_eq!(sorted(got), *w, "{who}: AND {conds:x?}");
    }
    if let Some((vals, w)) = &want.pull_in {
        assert_eq!(sorted(eng.pull_in(COLS[N], vals)), *w, "{who}: pull_in");
    }
    if cold {
        for c in COLS {
            assert!(!eng.cylinder_built(c), "{who}: {c} を組んだ (なめの道を試していない)");
        }
    }
}

/// AND の問い (条件の並び (列, 値)) と答え
type AndAnswer = (Vec<(usize, u64)>, Vec<u64>);

struct Answers {
    eq: Vec<(usize, u64, Vec<u64>)>,
    and: Vec<AndAnswer>,
    pull_in: Option<(Vec<u32>, Vec<u64>)>,
}

/// 問いと模型の答えを作る。 問いの数は、 1 回開いた読み手が 1 つの紐を組む回数 (`COLD_SCAN_BUILD_RATIO`) に届かない数にする。
fn questions(eng: &Engine, live: &[u64], refs: &[u64], rng: &mut Rng) -> Answers {
    let mut eq = Vec::new();
    for c in 0..COLS.len() {
        let cand = probe_values(eng, c, refs);
        if cand.is_empty() {
            continue;
        }
        // 値ごとに pull + count = 2 回なめる。 値 3 つ + AND 2 つ + pull_in 2 = 10 < 組む回数
        for _ in 0..3 {
            let v = cand[rng.below(cand.len() as u64) as usize];
            eq.push((c, v, model(eng, live, &[(c, v)])));
        }
    }
    let pick = |c: usize, rng: &mut Rng| -> Option<u64> {
        let cand = probe_values(eng, c, refs);
        (!cand.is_empty()).then(|| cand[rng.below(cand.len() as u64) as usize])
    };
    let mut and = Vec::new();
    for (a, b) in [(N, TAG), (N64, REF), (BIG, N)] {
        if let (Some(x), Some(y)) = (pick(a, rng), pick(b, rng)) {
            let conds = vec![(a, x), (b, y)];
            let w = model(eng, live, &conds);
            and.push((conds, w));
        }
    }
    // 3 条件 (表の印の代わりに値の多い条件を混ぜる)
    if let (Some(x), Some(y), Some(z)) = (pick(TAG, rng), pick(BIG, rng), pick(N64, rng)) {
        let conds = vec![(TAG, x), (BIG, y), (N64, z)];
        let w = model(eng, live, &conds);
        and.push((conds, w));
    }
    let vals = vec![rng.below(DOMAIN) as u32, rng.below(DOMAIN) as u32];
    let mut w = model(eng, live, &[(N, u64::from(vals[0]))]);
    w.extend(model(eng, live, &[(N, u64::from(vals[1]))]));
    w.sort_unstable();
    w.dedup();
    Answers { eq, and, pull_in: Some((vals, w)) }
}

/// random な書き込みの道を `steps` 歩回し、 区切りごとに 3 つの答えを比べる。 `reuse` = 表を小さくして場所を使い回す (v15 の世代、
/// Ref は消えた行を指したままの ref と使い回した行を指す ref が混ざる)。
fn run(seed: u64, reuse: bool) {
    let path = tmp_path(if reuse { "reuse" } else { "plain" });
    let _c = Cleanup(path.clone());
    let (t_cap, u_cap) = if reuse { (40, 6) } else { (4096, 4096) };
    let mut eng = create(&path, t_cap, u_cap);
    let mut rng = Rng(seed | 1);
    let mut live: Vec<u64> = Vec::new();
    let mut targets: Vec<u64> = Vec::new();
    // 指したことのある `u` の行の値 (消えた行を指す ref も引く)
    let mut refs: Vec<u64> = Vec::new();
    for _ in 0..4 {
        let u = eng.entity_in("u").unwrap();
        eng.tie_to(u, "u.x", 1u32);
        targets.push(u);
    }
    let mut checkpoints = 0;
    for step in 0..1500 {
        match rng.below(100) {
            // 行を足す
            0..=24 => {
                if let Ok(row) = eng.entity_in("t") {
                    for c in 0..COLS.len() {
                        if rng.below(4) != 0 {
                            tie(&eng, row, c, rng.below(DOMAIN), &targets);
                        }
                    }
                    live.push(row);
                }
            }
            // 書き換え / 書き足し
            25..=59 if !live.is_empty() => {
                let row = live[rng.below(live.len() as u64) as usize];
                tie(&eng, row, rng.below(COLS.len() as u64) as usize, rng.below(DOMAIN), &targets);
            }
            // 外す
            60..=71 if !live.is_empty() => {
                let row = live[rng.below(live.len() as u64) as usize];
                eng.untie(row, COLS[rng.below(COLS.len() as u64) as usize]);
            }
            // 消す (表が小さければ場所を使い回す)
            72..=84 if !live.is_empty() => {
                let i = rng.below(live.len() as u64) as usize;
                eng.delete(live.swap_remove(i));
            }
            // 指す先を消して足す (使い回した場所を指す ref と、 消えた行を指したままの ref)
            85..=89 if reuse && targets.len() > 1 => {
                let i = rng.below(targets.len() as u64) as usize;
                eng.delete(targets.swap_remove(i));
                if let Ok(u) = eng.entity_in("u") {
                    eng.tie_to(u, "u.x", 2u32);
                    targets.push(u);
                }
            }
            _ => {}
        }
        // 指したことのある値を覚える (`get` の値 = cell の今の値)
        for &row in live.iter().rev().take(2) {
            if let Some(v) = eng.get(row, COLS[REF])
                && !refs.contains(&v)
            {
                refs.push(v);
            }
        }
        if step % 150 != 149 {
            continue;
        }
        checkpoints += 1;
        eng.flush().unwrap();
        let want = questions(&eng, &live, &refs, &mut rng);
        // なめの答え: 開いたばかりの読み手 (何も組んでいない)
        {
            let ro = Engine::open_readonly(&path).unwrap();
            check(&ro, &format!("seed {seed} step {step}: readonly"), &want, true);
        }
        // 開き直した書き手も、 組むまではなめる (3 回に 1 回)
        if checkpoints % 3 == 0 {
            drop(eng);
            eng = Engine::open_standalone(&path).unwrap();
            check(&eng, &format!("seed {seed} step {step}: reopened writer"), &want, true);
        }
        // 組んだ円柱の答え (組んだ後は書き手が維持する)
        eng.build_indexes_now(None);
        check(&eng, &format!("seed {seed} step {step}: built"), &want, false);
    }
    if reuse {
        assert!(eng.slot_bits() > 0, "前提: 場所を使い回して世代を持った (v15)");
        let b = eng.slot_bits();
        assert!(refs.iter().any(|&v| v >> b != 0), "前提: 世代 > 0 の行を指す ref を引いた");
    } else {
        assert_eq!(eng.slot_bits(), 0, "前提: 世代を持たない");
    }
}

#[test]
fn cold_scan_matches_cylinder_and_model_without_generations() {
    for seed in [1, 0x9E37_79B9, 0xDEAD_BEEF] {
        run(seed, false);
    }
}

#[test]
fn cold_scan_matches_cylinder_and_model_with_slot_reuse() {
    for seed in [7, 0x1234_5678, 0xC0FF_EE11] {
        run(seed, true);
    }
}

/// 1 列の DB (表 `t` の `t.n` に `rows` 行、 値は `i % 7`)。
fn one_column(path: &str, rows: u32) -> Engine {
    let mut eng = Engine::create_with_capacity(path, 65_536).unwrap();
    eng.define_table("t", 65_536).unwrap();
    eng.define_himo_in("t", "n", ValueType::Number, 0).unwrap();
    eng.define_himo_in("t", "m", ValueType::Number, 0).unwrap();
    for i in 0..rows {
        let e = eng.entity_in("t").unwrap();
        eng.tie_to(e, "t.n", i % 7);
        eng.tie_to(e, "t.m", i % 3);
    }
    eng.flush().unwrap();
    eng
}

/// 組む時の規則: 列を `COLD_SCAN_BUILD_RATIO` 回なめるまでは組まず、 次の読みで組む。 組んだ後は円柱の道 (なめた数は増えない =
/// 答えは円柱から)。 1 回で捨てる process は組まない。
#[test]
fn builds_after_ratio_scans_and_not_before() {
    let path = tmp_path("rule");
    let _c = Cleanup(path.clone());
    drop(one_column(&path, 1000));
    let want: Vec<u64> = {
        let ro = Engine::open_readonly(&path).unwrap();
        let w = ro.pull_raw("t.n", 3u32);
        assert!(!ro.cylinder_built("t.n"), "1 回の読みで組んだ");
        w
    };
    assert_eq!(want.len(), 1000 / 7 + usize::from(1000 % 7 > 3));
    let ro = Engine::open_readonly(&path).unwrap();
    for k in 1..=COLD_SCAN_BUILD_RATIO {
        assert_eq!(ro.pull_raw("t.n", 3u32), want, "{k} 回目");
        assert!(!ro.cylinder_built("t.n"), "{k} 回目 (組む回数 {COLD_SCAN_BUILD_RATIO} の前) で組んだ");
    }
    assert_eq!(ro.pull_raw("t.n", 3u32), want);
    assert!(ro.cylinder_built("t.n"), "{} 回目で組んでいない", COLD_SCAN_BUILD_RATIO + 1);
    assert!(!ro.cylinder_built("t.m"), "引いていない紐を組んだ");
    // 数の読みも同じ数に足す (pull と slice_len の混ざった読み)
    let ro = Engine::open_readonly(&path).unwrap();
    let hn = ro.himo_id("t.n").unwrap() as u16;
    for k in 0..COLD_SCAN_BUILD_RATIO {
        if k % 2 == 0 {
            assert_eq!(ro.count_value_by_id(hn, 3), want.len());
        } else {
            assert_eq!(ro.pull_raw("t.n", 3u32).len(), want.len());
        }
    }
    assert!(!ro.cylinder_built("t.n"));
    assert_eq!(ro.count_value_by_id(hn, 3), want.len());
    assert!(ro.cylinder_built("t.n"), "数の読みが数に足していない");
}

/// AND は組んでいない紐を 1 回のなめで全部見る (条件ごとに数えない): 2 条件の AND を k 回引くと、 どちらの紐も k 回なめた数に
/// なる (条件ごとに slice_len でなめると 2k 回 + 軸の pull)。 組んだ紐があれば、 組んでいない紐は軸にしない (なめない)。
#[test]
fn cold_and_scans_once_for_all_conditions() {
    let path = tmp_path("and");
    let _c = Cleanup(path.clone());
    drop(one_column(&path, 2100));
    let ro = Engine::open_readonly(&path).unwrap();
    let (hn, hm) = (ro.himo_id("t.n").unwrap() as u16, ro.himo_id("t.m").unwrap() as u16);
    let want: Vec<u64> = sorted(ro.pull_raw("t.n", 2u32)).into_iter().filter(|&e| ro.get(e, "t.m") == Some(1)).collect();
    assert_eq!(want.len(), 100, "前提: 2100 行の i%7==2 かつ i%3==1 は 100 行");
    // pull を 1 回引いたので t.n の残りは RATIO - 1 回
    for k in 1..COLD_SCAN_BUILD_RATIO {
        assert_eq!(ro.query_by_id64(&[(hn, 2), (hm, 1)]), want, "{k} 回目");
        assert!(!ro.cylinder_built("t.n") && !ro.cylinder_built("t.m"), "{k} 回目の AND で組んだ (条件ごとになめている)");
    }
    // t.n はもう組む数に届いた: 次の AND が t.n を組んで軸にする。 t.m は軸の件数 (300) だけ照らす分 (× 16 cell = 4800) を足され、
    // fused scan の RATIO - 1 回分 (列の長さ 2100 ずつ) と合わせて組む値段 (2100 × RATIO) を越えるので、 同じ AND で組んで軸の候補に入る
    assert_eq!(ro.query_by_id64(&[(hn, 2), (hm, 1)]), want);
    assert!(ro.cylinder_built("t.n"), "組む数に届いた紐を組んでいない");
    assert!(ro.cylinder_built("t.m"), "照らした数を足していない (組んだ紐を軸にした AND では組まれない)");
    for _ in 0..3 {
        assert_eq!(ro.query_by_id64(&[(hm, 1), (hn, 2)]), want);
    }
}

/// 組んだ紐 A を軸に、 組んでいない紐 B を照らす AND を繰り返す (長く生きる process で、 A は別の読みで組まれ、 B は 1 条件では
/// 引かれない)。 照らした件数 (cell の読み 1 件 = cache line 1 本 = 16 cell) を B のなめた数に足し、 「列の長さ × RATIO」 を
/// 越える回で B を組む (以後は B の 1 件を軸にする)。 軸の件数が多い形 (2 回目で組む) と少ない形 (もっと後) の両方。 組む前も後も
/// 答えは同じ。
#[test]
fn and_with_a_built_pivot_builds_the_checked_column() {
    const N: u32 = 24_000;
    let path = tmp_path("and_pivot");
    let _c = Cleanup(path.clone());
    let rows: Vec<u64> = {
        let mut eng = Engine::create_with_capacity(&path, 65_536).unwrap();
        eng.define_table("t", 65_536).unwrap();
        for c in ["a", "s", "b", "b2"] {
            eng.define_himo_in("t", c, ValueType::Number, 0).unwrap();
        }
        let rows = (0..N)
            .map(|i| {
                let e = eng.entity_in("t").unwrap();
                eng.tie_to(e, "t.a", i % 2);
                eng.tie_to(e, "t.s", i % 100);
                eng.tie_to(e, "t.b", i);
                eng.tie_to(e, "t.b2", i);
                e
            })
            .collect();
        eng.flush().unwrap();
        rows
    };
    let ro = Engine::open_readonly(&path).unwrap();
    // 軸の紐は別の読みで組まれている
    ro.build_indexes_now(Some("t.a"));
    ro.build_indexes_now(Some("t.s"));
    let id = |c: &str| ro.himo_id(c).unwrap() as u16;
    for (pivot, pv, checked, hits) in [("t.a", 0u64, "t.b", N / 2), ("t.s", 4, "t.b2", N / 100)] {
        let (hp, hc) = (id(pivot), id(checked));
        let n = u64::from(ro.column_len_by_id(hc));
        let per = u64::from(hits) * 16;
        // k 回目の前の数は (k - 1) × per。 k × per > n × RATIO になる k で組む
        let k_build = n * COLD_SCAN_BUILD_RATIO / per + 1;
        let want = vec![rows[4]];
        for k in 1..=k_build + 2 {
            assert_eq!(ro.query_by_id64(&[(hp, pv), (hc, 4)]), want, "{pivot} を軸に {checked} を照らす {k} 回目");
            assert_eq!(ro.cylinder_built(checked), k >= k_build, "{checked}: {k} 回目 (組むのは {k_build} 回目)");
        }
        assert_eq!(ro.query_by_id64(&[(hc, 4), (hp, pv)]), want, "組んだ後 (条件の順を入れ替えても)");
    }
}

/// AND の条件に列に書けない値 (stored 形式の +1 が溢れる `u64::MAX`) があれば、 どの行も満たさない。 値の無い行 (cell 0) に当たらない
/// (溢れを折り返すと stored 0 = 値の無い行を拾う)。
#[test]
fn cold_and_with_an_unwritable_value_matches_nothing() {
    let path = tmp_path("and_max");
    let _c = Cleanup(path.clone());
    {
        let mut eng = Engine::create_with_capacity(&path, 1024).unwrap();
        eng.define_table("t", 1024).unwrap();
        eng.define_himo_in("t", "a", ValueType::Number, 0).unwrap();
        eng.define_himo_in("t", "b", ValueType::Number64, 0).unwrap();
        for i in 0..100u32 {
            let e = eng.entity_in("t").unwrap();
            eng.tie_to(e, "t.b", 1u32);
            if i % 2 == 0 {
                eng.tie_to(e, "t.a", 5u32);
            }
        }
        eng.flush().unwrap();
    }
    let ro = Engine::open_readonly(&path).unwrap();
    let (ha, hb) = (ro.himo_id("t.a").unwrap() as u16, ro.himo_id("t.b").unwrap() as u16);
    assert_eq!(ro.query_by_id64(&[(ha, 5), (hb, 1)]).len(), 50, "対照");
    assert!(ro.query_by_id64(&[(ha, u64::MAX), (hb, 1)]).is_empty());
    assert!(ro.query_by_id64(&[(hb, 1), (ha, u64::MAX)]).is_empty());
    assert!(ro.query_by_id64(&[(hb, u64::MAX), (ha, 5)]).is_empty());
    assert!(ro.pull_raw("t.a", u64::MAX).is_empty());
    assert_eq!(ro.count_value_by_id(ha, u64::MAX), 0);
    assert!(!ro.cylinder_built("t.a") && !ro.cylinder_built("t.b"), "前提: なめの道");
}

/// 書き手と並ぶなめ: 書き手 2 本が組んでいない紐を書き換え続ける間に、 読み手がなめる。 なめの答えの行は、 読む前か読んだ後の
/// どちらかで値を持っていた行だけ (書き手は行ごとに値 a ⇄ b を往復し、 決まった行 (偶数) は値 a のまま)。 なめる間、 書き手は
/// 止まらない (組まない = 門を閉じない)。 data race は lib の `himo_store::tests::cold_scan_reads_beside_a_writer` を Miri で見る (cell は atomic に読む)。
#[test]
fn cold_scan_runs_beside_writers() {
    let path = tmp_path("writers");
    let _c = Cleanup(path.clone());
    let mut eng = Engine::create_with_capacity(&path, 65_536).unwrap();
    eng.define_table("t", 65_536).unwrap();
    eng.define_himo_in("t", "n", ValueType::Number, 0).unwrap();
    let rows: Vec<u64> = (0..4000u32)
        .map(|i| {
            let e = eng.entity_in("t").unwrap();
            eng.tie_to(e, "t.n", if i % 2 == 0 { 10u32 } else { 11 });
            e
        })
        .collect();
    let eng = Engine::concurrentize_with_oplog(eng, 4 * 1024 * 1024).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    let max_gap = std::sync::Mutex::new(std::time::Duration::ZERO);
    // 読み手の assert が落ちても書き手を止める (止めないと scope が書き手を待ち続ける)
    struct StopOnDrop<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for StopOnDrop<'_> {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
    std::thread::scope(|s| {
        for w in 0..2usize {
            let (eng, rows, stop, max_gap) = (&eng, &rows, &stop, &max_gap);
            s.spawn(move || {
                let mut flip = 0u32;
                let mut last = std::time::Instant::now();
                let mut worst = std::time::Duration::ZERO;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    // 奇数の行だけを書き換える (書き手ごとに半分ずつ)
                    for &e in rows.iter().skip(1 + 2 * w).step_by(4) {
                        eng.tie_to(e, "t.n", 11 + flip % 2);
                        let now = std::time::Instant::now();
                        worst = worst.max(now - last);
                        last = now;
                    }
                    flip += 1;
                }
                let mut m = max_gap.lock().unwrap();
                *m = (*m).max(worst);
            });
        }
        let _stop = StopOnDrop(&stop);
        let evens: Vec<u64> = rows.iter().copied().step_by(2).collect();
        let odds: std::collections::BTreeSet<u64> = rows.iter().copied().skip(1).step_by(2).collect();
        // 1 回に 3 回なめる: 組む数に届かない回数だけ
        for _ in 0..COLD_SCAN_BUILD_RATIO / 3 {
            assert_eq!(eng.pull_raw("t.n", 10u32), evens, "書き換えていない行の答えが揺れた");
            let got = eng.pull_raw("t.n", 11u32);
            assert!(got.iter().all(|e| odds.contains(e)), "値 11 を持ったことの無い行を答えた");
            let got12 = eng.pull_raw("t.n", 12u32);
            assert!(got12.iter().all(|e| odds.contains(e)));
            assert!(!eng.cylinder_built("t.n"), "書き手のいる間のなめが組んだ");
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
    });
    eprintln!("cold_scan_runs_beside_writers: 書き手の tie の間の最大 {:?}", max_gap.lock().unwrap());
}
