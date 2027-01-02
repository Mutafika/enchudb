//! 自動の並び: 読まれたデッキだけが持つ木 (`deck_spin`) の検査。
use enchudb_engine::deck_spin::Knobs;
use enchudb_engine::{Engine, GrowableOptions, ValueType};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
    }
}

struct Dir(String);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(tag: &str) -> (Dir, Engine, u16, u16) {
    open_as(tag, ValueType::Ref, ValueType::Number, 1 << 16)
}

fn open_as(tag: &str, via: ValueType, key: ValueType, cap: u32) -> (Dir, Engine, u16, u16) {
    let p = std::env::temp_dir().join(format!("deck_spin_{tag}_{}", std::process::id())).to_string_lossy().to_string();
    let _ = std::fs::remove_dir_all(&p);
    let mut eng = Engine::create_growable_opts(&p, GrowableOptions { max_entities: cap, ..Default::default() }).unwrap();
    eng.define_himo("company", via, 0);
    eng.define_himo("age", key, 0);
    let (c, a) = (eng.himo_id("company").unwrap() as u16, eng.himo_id("age").unwrap() as u16);
    (Dir(p), eng, c, a)
}

const ALL: u64 = u32::MAX as u64 - 1;

fn knobs(build_reads: u32, min_deck: u32, leaf: u32, keep: u32) -> Knobs {
    Knobs { build_reads, min_deck, leaf, keep, steps: 4, step_min: 16, limit: 1 << 30 }
}

/// 書き換え・外し・削除・作り直しと読みを混ぜて、 毎回素朴な答えと比べる。 組む / 割る / 畳むが全部起きたことも見る。
#[test]
fn reads_match_a_plain_scan_under_random_writes() {
    for seed in 1..=6u64 {
        let via = [ValueType::Ref, ValueType::Tag, ValueType::Number][seed as usize % 3];
        let wide = seed % 2 == 0;
        // 場所を使い回す (#731 の世代) 小さい DB と、 使い回さない DB
        let cap = if seed <= 3 { 1 << 16 } else { 640 };
        let (_d, eng, hc, ha) = open_as(&format!("seq{seed}"), via, if wide { ValueType::Number64 } else { ValueType::Number }, cap);
        let big = if wide { 1u64 << 40 } else { 0 };
        let knobs = knobs(2, 4, [2, 3, 5, 8, 20, 63][seed as usize - 1], 1);
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ seed << 7);
        // Ref = 行、 Tag = 語、 Number = 飛び飛びの数
        let mut comps: Vec<u32> = (0..6u32)
            .map(|i| match via {
                ValueType::Ref => eng.entity().unwrap() as u32,
                ValueType::Tag => {
                    let e = eng.entity().unwrap();
                    eng.try_tie_text_to_by_id(e, hc, &format!("c{i}")).unwrap();
                    eng.vocab_id(&format!("c{i}")).unwrap()
                },
                _ => i * 700_000_001 % 4_000_000_000,
            })
            .collect();
        comps.sort_unstable();
        // (行, 会社, 年齢)
        let mut rows: Vec<(u64, Option<u32>, Option<u64>)> = Vec::new();
        let span = [20, 1000, 1_000_000][seed as usize % 3];
        let put = |rng: &mut Rng| {
            let e = eng.entity().unwrap();
            let (c, a) = (comps[rng.below(6) as usize], big + rng.below(span));
            eng.try_tie_to_by_id(e, hc, c).unwrap();
            eng.try_tie_to_by_id(e, ha, a).unwrap();
            (e, Some(c), Some(a))
        };
        for _ in 0..600 {
            rows.push(put(&mut rng));
        }
        eng.spin_test_knobs(knobs);
        let mut out = Vec::new();
        for step in 0..30_000u32 {
            // 時々、 読まずに書き続ける (畳む)
            let quiet = step / 2500 % 3 == 2;
            let i = rng.below(rows.len() as u64) as usize;
            match rng.below(20) {
                0 => {
                    eng.untie_by_id(rows[i].0, ha);
                    rows[i].2 = None;
                }
                1 => {
                    eng.untie_by_id(rows[i].0, hc);
                    rows[i].1 = None;
                }
                2 => {
                    eng.delete(rows[i].0);
                    rows.swap_remove(i);
                    rows.push(put(&mut rng));
                }
                3..=6 => {
                    let c = comps[rng.below(6) as usize];
                    eng.try_tie_to_by_id(rows[i].0, hc, c).unwrap();
                    rows[i].1 = Some(c);
                }
                _ => {
                    let a = big + rng.below(span);
                    eng.try_tie_to_by_id(rows[i].0, ha, a).unwrap();
                    rows[i].2 = Some(a);
                }
            }
            if quiet || rng.below(3) != 0 {
                continue;
            }
            let c = comps[rng.below(6) as usize];
            let (x, y) = (big + rng.below(span), big + rng.below(span));
            let (lo, hi) = match rng.below(8) {
                0 => (0, big + ALL),
                1 => (x, big + ALL),
                2 => (x, x),
                _ => (x.min(y), x.max(y)),
            };
            out.clear();
            out.push(7);
            eng.spin_test_read(2, hc, ha, c, lo, hi, &mut out);
            assert_eq!(out[0], 7);
            let mut got = out[1..].to_vec();
            got.sort_unstable();
            let mut want: Vec<u32> = rows
                .iter()
                .filter(|r| r.1 == Some(c) && r.2.is_some_and(|a| (lo..=hi).contains(&a)))
                .map(|r| eng.eid_slot(r.0))
                .collect();
            want.sort_unstable();
            assert_eq!(got, want, "seed {seed} step {step}: 会社 {c} の {lo}..={hi}");
            // 件数 (木がある時だけ答える)
            if let Some(b) = eng.spin_best(&[(hc, u64::from(c))], &[(ha, lo, hi)]) {
                assert_eq!(b.n, want.len(), "seed {seed} step {step}: 件数");
            }
        }
        let (n, sizes) = (eng.spin_test_counters(), eng.auto_index_stats());
        for (what, x) in [("組む", &n.builds), ("割る", &n.splits), ("畳む", &n.collapses)] {
            assert!(x.load(Ordering::Relaxed) > 0, "seed {seed}: {what} が 1 度も起きていない {n:?} {sizes:?}");
        }
    }
}

/// 書き手 3 本と読み手 2 本を並べる。 範囲の中だけを動く行は、 いつ読んでもちょうど 1 回出る。 範囲の外だけを動く行は出ない。
/// 会社を行き来する行は 2 回出ない。 最後に止めて全部比べる。
#[test]
fn rows_moving_inside_the_range_are_read_exactly_once() {
    let (_d, eng, hc, ha) = open("par");
    let comps: Vec<u32> = (0..4).map(|_| eng.entity().unwrap() as u32).collect();
    const N: usize = 1200;
    let rows: Vec<u64> = (0..N).map(|_| eng.entity().unwrap()).collect();
    // 種類 0 = 範囲の中を動く / 1 = 外を動く / 2 = 会社を行き来する (key は中)、 3 = 動かない (中)
    let key = |i: usize, r: &mut Rng| match i % 4 {
        1 => if r.below(2) == 0 { r.below(300) as u32 } else { 700 + r.below(300) as u32 },
        _ => 300 + r.below(400) as u32,
    };
    let mut r0 = Rng(5);
    for (i, &e) in rows.iter().enumerate() {
        eng.try_tie_to_by_id(e, hc, comps[i / 4 % 4]).unwrap();
        eng.try_tie_to_by_id(e, ha, key(i, &mut r0)).unwrap();
    }
    eng.spin_test_knobs(knobs(1, 8, 8, 1));
    let idx: std::collections::HashMap<u32, usize> = rows.iter().enumerate().map(|(i, &e)| (e as u32, i)).collect();
    let eng = Arc::new(eng);
    let (stop, reads) = (AtomicBool::new(false), AtomicU64::new(0));
    let secs = std::env::var("DECK_SPIN_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(3);
    std::thread::scope(|s| {
        for t in 0..3usize {
            let (eng, rows, comps, stop) = (&eng, &rows, &comps, &stop);
            s.spawn(move || {
                let mut r = Rng(77 + t as u64);
                while !stop.load(Ordering::Relaxed) {
                    // 波: しばらく書いて、 しばらく休む (畳む / 組む を行き来させる)
                    for _ in 0..20_000 {
                        let i = r.below((N / 3) as u64) as usize * 3 + t;
                        match i % 4 {
                            2 => eng.try_tie_to_by_id(rows[i], hc, comps[r.below(4) as usize]).unwrap(),
                            3 => {}
                            _ => eng.try_tie_to_by_id(rows[i], ha, key(i, &mut r)).unwrap(),
                        }
                    }
                    std::thread::sleep(std::time::Duration::from_micros(200));
                }
            });
        }
        for t in 0..2u64 {
            let (eng, comps, stop, reads, idx) = (&eng, &comps, &stop, &reads, &idx);
            s.spawn(move || {
                let mut r = Rng(991 + t);
                let mut out = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let k = r.below(4) as usize;
                    out.clear();
                    // 狭い範囲も読んで割らせる
                    if r.below(3) == 0 {
                        let x = 300 + r.below(380);
                        eng.spin_test_read(2, hc, ha, comps[k], x, x + 20, &mut out);
                        continue;
                    }
                    let tree = eng.spin_test_read(2, hc, ha, comps[k], 300, 699, &mut out);
                    out.sort_unstable();
                    assert!(out.windows(2).all(|w| w[0] != w[1]), "同じ行が 2 回出た (木 {tree})");
                    let mut n = 0;
                    for e in &out {
                        let i = idx[e];
                        assert_ne!(i % 4, 1, "範囲の外の行 {i} が出た");
                        if i % 4 != 2 {
                            assert_eq!(i / 4 % 4, k, "別の会社の行 {i}");
                            n += 1;
                        }
                    }
                    assert_eq!(n, (0..N).filter(|i| i % 4 != 1 && i % 4 != 2 && i / 4 % 4 == k).count(), "範囲の中の行が欠けた");
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        std::thread::sleep(std::time::Duration::from_secs(secs));
        stop.store(true, Ordering::Relaxed);
    });
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for &c in &comps {
        for (lo, hi) in [(0, ALL), (300, 699), (310, 512), (0, 299), (700, ALL)] {
            a.clear();
            b.clear();
            eng.spin_test_read(2, hc, ha, c, lo, hi, &mut a);
            eng.spin_test_read(0, hc, ha, c, lo, hi, &mut b);
            a.sort_unstable();
            b.sort_unstable();
            assert_eq!(a, b, "止めた後: 会社 {c} {lo}..={hi}");
        }
    }
    let (n, sizes) = (eng.spin_test_counters(), eng.auto_index_stats());
    println!("読み {} {n:?} {sizes:?}", reads.load(Ordering::Relaxed));
    assert!(n.builds.load(Ordering::Relaxed) > 0 && n.splits.load(Ordering::Relaxed) > 0);
    assert!(reads.load(Ordering::Relaxed) > 200);
}

/// 書き手 4 本が年齢・異動・外すを混ぜて書き、 読み手 2 本が読み続ける。 1 回 2 ms ほどごとに全員を止めて、 全部の会社を素朴な答えと比べる
/// (控えから漏れた書き込みは、 止めた後も残る)。 波の長さを変えて、 組む / 当てる / 畳む を行き来させる。
#[test]
fn nothing_is_lost_at_quiet_points() {
    let (_d, eng, hc, ha) = open("quiet");
    eng.spin_test_knobs(knobs(1, 4, 6, 1));
    const N: usize = 1500;
    const C: usize = 5;
    const WRITERS: usize = 4;
    let comps: Vec<u32> = (0..C).map(|_| eng.entity().unwrap() as u32).collect();
    let rows: Vec<u64> = (0..N).map(|_| eng.entity().unwrap()).collect();
    let mut r0 = Rng(5);
    for &e in &rows {
        eng.try_tie_to_by_id(e, hc, comps[r0.below(C as u64) as usize]).unwrap();
        eng.try_tie_to_by_id(e, ha, r0.below(1000) as u32).unwrap();
    }
    let secs = std::env::var("DECK_SPIN_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(3);
    let until = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    let (mut a, mut b, mut round) = (Vec::new(), Vec::new(), 0u64);
    // 組む / 当てる / 畳む がどれも起きるまで続ける (混んだ機械では時間だけで決めない)
    let busy = |n: &enchudb_engine::deck_spin::Counters| [&n.builds, &n.applies, &n.collapses].iter().all(|x| x.load(Ordering::Relaxed) > 20);
    let give_up = until + std::time::Duration::from_secs(60);
    while std::time::Instant::now() < until || ((round <= 5 || !busy(eng.spin_test_counters())) && std::time::Instant::now() < give_up) {
        round += 1;
        let ops = [300, 1500, 6000][round as usize % 3];
        let left = AtomicU64::new(WRITERS as u64);
        std::thread::scope(|s| {
            for t in 0..WRITERS {
                let (eng, rows, comps, left) = (&eng, &rows, &comps, &left);
                s.spawn(move || {
                    let mut r = Rng(round * 31 + t as u64 + 1);
                    for _ in 0..ops {
                        // 前半は 1 行 1 書き手、 後半の行は全員が取り合う
                        let i = r.below(N as u64) as usize;
                        let e = rows[if i < N / 2 { i / WRITERS * WRITERS + t } else { i }];
                        match r.below(16) {
                            0 => eng.untie_by_id(e, ha),
                            1 => eng.untie_by_id(e, hc),
                            2..=8 => eng.try_tie_to_by_id(e, hc, comps[r.below(C as u64) as usize]).unwrap(),
                            _ => eng.try_tie_to_by_id(e, ha, r.below(1000) as u32).unwrap(),
                        }
                    }
                    left.fetch_sub(1, Ordering::Release);
                });
            }
            for t in 0..2u64 {
                let (eng, comps, left) = (&eng, &comps, &left);
                s.spawn(move || {
                    let (mut r, mut out) = (Rng(round * 17 + t + 9), Vec::new());
                    while left.load(Ordering::Acquire) > 0 {
                        let x = r.below(900);
                        out.clear();
                        eng.spin_test_read(2, hc, ha, comps[r.below(C as u64) as usize], x, x + 60, &mut out);
                        out.sort_unstable();
                        assert!(out.windows(2).all(|w| w[0] != w[1]), "同じ行が 2 回出た");
                        if r.below(4) == 0 {
                            std::thread::yield_now();
                        }
                    }
                });
            }
        });
        for &c in &comps {
            // 2 回目は木から (1 回目で長い控えを当てる)
            for pass in 0..3 {
                a.clear();
                b.clear();
                eng.spin_test_read(2, hc, ha, c, 0, ALL, &mut a);
                eng.spin_test_read(0, hc, ha, c, 0, ALL, &mut b);
                a.sort_unstable();
                b.sort_unstable();
                assert_eq!(a, b, "{round} 回目の止めた所 ({pass}): 会社 {c}");
            }
        }
    }
    let (n, sizes) = (eng.spin_test_counters(), eng.auto_index_stats());
    println!("止めた回数 {round} {n:?} {sizes:?}");
    assert!(round > 5 && busy(n), "{round} {n:?} {sizes:?}");
}

/// 書き終えた書き込みは、 その後に始めた読みに必ず見える (書き手が自分の行をすぐ読み返す)。 横で読み手が会社全体を読み続け、 人数が
/// いつもちょうど (控えを当てている最中の木を読んでいない)。 書き込みは読みと同じくらいの速さ = 読み手の多くが鍵なしの道を通る。
#[test]
fn a_finished_write_is_read_back() {
    read_back("back", 4);
}

/// 同じ事を、 書くたびに木が捨てられる形で (畳まれたばかりの木を読まない)。
#[test]
fn a_finished_write_is_read_back_from_collapsing_trees() {
    read_back("back0", 0);
}

fn read_back(tag: &str, keep: u32) {
    let (_d, eng, hc, ha) = open(tag);
    eng.spin_test_knobs(knobs(1, 4, 6, keep));
    const N: usize = 400;
    let comp = eng.entity().unwrap() as u32;
    let rows: Vec<u64> = (0..N).map(|_| eng.entity().unwrap()).collect();
    for (i, &e) in rows.iter().enumerate() {
        eng.try_tie_to_by_id(e, hc, comp).unwrap();
        eng.try_tie_to_by_id(e, ha, i as u32).unwrap();
    }
    let (stop, full) = (AtomicBool::new(false), AtomicU64::new(0));
    let secs = std::env::var("DECK_SPIN_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(3);
    std::thread::scope(|s| {
        for t in 0..2usize {
            let (eng, rows, stop) = (&eng, &rows, &stop);
            s.spawn(move || {
                let (mut r, mut out) = (Rng(3 + t as u64), Vec::new());
                while !stop.load(Ordering::Relaxed) {
                    let e = rows[r.below(N as u64 / 2) as usize * 2 + t];
                    let x = r.below(1000);
                    eng.try_tie_to_by_id(e, ha, x as u32).unwrap();
                    out.clear();
                    eng.spin_test_read(2, hc, ha, comp, x, x, &mut out);
                    assert!(out.contains(&(e as u32)), "書き終えた書き込みが見えない");
                }
            });
        }
        for _ in 0..2 {
            let (eng, stop, full) = (&eng, &stop, &full);
            s.spawn(move || {
                let mut out = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    out.clear();
                    eng.spin_test_read(2, hc, ha, comp, 0, ALL, &mut out);
                    out.sort_unstable();
                    out.dedup();
                    assert_eq!(out.len(), N, "会社の人数が合わない");
                    full.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        std::thread::sleep(std::time::Duration::from_secs(secs));
        stop.store(true, Ordering::Relaxed);
    });
    let n = eng.spin_test_counters();
    println!("全体の読み {} {n:?}", full.load(Ordering::Relaxed));
    let many = if keep == 0 { &n.collapses } else { &n.applies };
    assert!(full.load(Ordering::Relaxed) > 200 && many.load(Ordering::Relaxed) > 200, "{keep} {full:?} {n:?}");
}

/// 読み取り専用で開いた側は、 別の書き手の書き込みを木では追えない: 木を持たずに、 いつも今の中身を読む。
#[test]
fn a_readonly_reader_never_serves_a_stale_tree() {
    let (d, eng, hc, ha) = open("ro");
    let comps: Vec<u32> = (0..3).map(|_| eng.entity().unwrap() as u32).collect();
    let rows: Vec<u64> = (0..900).map(|_| eng.entity().unwrap()).collect();
    for (i, &e) in rows.iter().enumerate() {
        eng.try_tie_to_by_id(e, hc, comps[i % 3]).unwrap();
        eng.try_tie_to_by_id(e, ha, i as u32).unwrap();
    }
    let mut eng = eng;
    eng.flush().unwrap();
    let ro = Engine::open_readonly(&d.0).unwrap();
    ro.spin_test_knobs(knobs(1, 4, 8, 1));
    let read = |mode: u8| {
        let mut v = Vec::new();
        ro.spin_test_read(mode, hc, ha, comps[1], 100, 400, &mut v);
        v.sort_unstable();
        v
    };
    for _ in 0..50 {
        assert_eq!(read(2), read(0));
    }
    for i in (1..900).step_by(3) {
        eng.try_tie_to_by_id(rows[i], ha, 10_000 + i as u32).unwrap();
    }
    for _ in 0..50 {
        assert_eq!(read(2), read(0));
    }
    assert_eq!(ro.auto_index_stats().decks, 0);
}

/// 列 4 本: `g` と `h` はデッキの列で、 `h` は `g` のデッキの中の並びの列にもなる (逆も)。 `k` は 32 bit、 `w` は 64 bit の並び。
struct Multi {
    eng: Engine,
    cols: [u16; 4],
    _d: Dir,
}

/// (デッキの列, 並びの列)
const PAIRS: [(usize, usize); 6] = [(0, 2), (0, 3), (0, 1), (1, 0), (1, 2), (1, 3)];
const SPANS: [u64; 4] = [5, 4, 300, 1 << 40];

fn multi(tag: &str, knobs: Knobs) -> Multi {
    let (_d, mut eng, g, h) = open_as(tag, ValueType::Number, ValueType::Number, 1 << 14);
    eng.define_himo("k", ValueType::Number, 0);
    eng.define_himo("w", ValueType::Number64, 0);
    eng.spin_test_knobs(knobs);
    let cols = [g, h, eng.himo_id("k").unwrap() as u16, eng.himo_id("w").unwrap() as u16];
    Multi { eng, cols, _d }
}

impl Multi {
    fn tie(&self, e: u64, c: usize, x: u64) {
        if c == 3 { self.eng.try_tie_to_by_id(e, self.cols[c], x).unwrap() } else { self.eng.try_tie_to_by_id(e, self.cols[c], x as u32).unwrap() }
    }
    fn read(&self, mode: u8, (via, key): (usize, usize), v: u64, lo: u64, hi: u64) -> Vec<u32> {
        let mut out = Vec::new();
        self.eng.spin_test_read(mode, self.cols[via], self.cols[key], v as u32, lo, hi, &mut out);
        out.sort_unstable();
        out
    }
    /// 上限を 0 にすると全部捨て、 数えている byte もちょうど 0 に戻る。
    fn drop_all(&self) {
        self.eng.set_auto_index_limit(0);
        let s = self.eng.auto_index_stats();
        assert_eq!((s.decks, s.trees, s.leaves, s.bytes), (0, 0, 0, 0), "捨てた後に残った物がある");
    }
}

/// 1 つのデッキを何通りにも並べる: 書き換え・外し・作り直しと読みを混ぜて、 どの並びも素朴な答えと同じ。
#[test]
fn several_orders_of_one_deck_match_a_plain_scan() {
    for seed in 1..=4u64 {
        let m = multi(&format!("multi{seed}"), knobs(2, 4, [3, 5, 8, 41][seed as usize - 1], 1));
        let mut rng = Rng(0x51ed_270b * seed);
        let mut rows: Vec<(u64, [Option<u64>; 4])> = (0..500).map(|_| (m.eng.entity().unwrap(), [None; 4])).collect();
        for (e, at) in &mut rows {
            for c in 0..4 {
                let x = rng.below(SPANS[c]);
                m.tie(*e, c, x);
                at[c] = Some(x);
            }
        }
        let mut most = 0;
        for step in 0..30_000u32 {
            let quiet = step / 2500 % 4 == 3;
            let i = rng.below(rows.len() as u64) as usize;
            let c = rng.below(4) as usize;
            match rng.below(24) {
                0..=2 => {
                    m.eng.untie_by_id(rows[i].0, m.cols[c]);
                    rows[i].1[c] = None;
                }
                3 => {
                    m.eng.delete(rows[i].0);
                    rows[i] = (m.eng.entity().unwrap(), [None; 4]);
                }
                _ => {
                    let x = rng.below(SPANS[c]);
                    m.tie(rows[i].0, c, x);
                    rows[i].1[c] = Some(x);
                }
            }
            if step % 7919 == 7918 {
                m.drop_all();
                m.eng.set_auto_index_limit(1 << 30);
            }
            if quiet || rng.below(2) != 0 {
                continue;
            }
            let p = PAIRS[rng.below(6) as usize];
            let v = rng.below(SPANS[p.0]);
            let (x, y) = (rng.below(SPANS[p.1]), rng.below(SPANS[p.1]));
            let (lo, hi) = if rng.below(4) == 0 { (0, u64::MAX - 1) } else { (x.min(y), x.max(y)) };
            let want = |f: &dyn Fn(&[Option<u64>; 4]) -> bool| {
                let mut w: Vec<u32> = rows.iter().filter(|r| f(&r.1)).map(|r| m.eng.eid_slot(r.0)).collect();
                w.sort_unstable();
                w
            };
            let w = want(&|r| r[p.0] == Some(v) && r[p.1].is_some_and(|a| (lo..=hi).contains(&a)));
            assert_eq!(m.read(2, p, v, lo, hi), w, "seed {seed} step {step} {p:?}: {v} の {lo}..={hi}");
            // 条件 3 つ: 2 つの等値と範囲。 どのデッキのどの並びから読んでも同じ
            let (g, h) = (rng.below(SPANS[0]), rng.below(SPANS[1]));
            let (eq, r) = ([(m.cols[0], g), (m.cols[1], h)], [(m.cols[2], x.min(y) % 300, x.max(y) % 300)]);
            if let Some(a) = m.eng.spin_best(&eq, &r) {
                let mut got: Vec<u32> = m.eng.spin_rows(a, &eq, &r).unwrap().iter().map(|&e| m.eng.eid_slot(e)).collect();
                got.sort_unstable();
                let w = want(&|c| c[0] == Some(g) && c[1] == Some(h) && c[2].is_some_and(|a| (r[0].1..=r[0].2).contains(&a)));
                assert_eq!(got, w, "seed {seed} step {step}: {a:?}");
            }
            if step % 97 == 0 {
                let s = m.eng.auto_index_stats();
                most = most.max(s.trees - s.decks);
            }
        }
        let n = m.eng.spin_test_counters();
        // 全部のデッキ (5 + 4) が 3 本ずつ持つ所まで行く
        assert!(most >= 12 && n.collapses.load(Ordering::Relaxed) > 0, "seed {seed}: {most} {n:?}");
        m.drop_all();
    }
}

/// 同じ形で書き手 4 本と読み手 2 本を並べ、 時々上限を 0 にする。 止めるたびに全部の並びを比べる。
#[test]
fn several_orders_of_one_deck_lose_nothing_at_quiet_points() {
    const N: usize = 1200;
    const WRITERS: usize = 4;
    let m = multi("multipar", knobs(1, 4, 6, 1));
    let rows: Vec<u64> = (0..N).map(|_| m.eng.entity().unwrap()).collect();
    let mut r0 = Rng(11);
    rows.iter().for_each(|&e| (0..4).for_each(|c| m.tie(e, c, r0.below(SPANS[c]))));
    let secs = std::env::var("DECK_SPIN_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(3);
    let until = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    let give_up = until + std::time::Duration::from_secs(60);
    let busy = || [&m.eng.spin_test_counters().applies, &m.eng.spin_test_counters().collapses].iter().all(|x| x.load(Ordering::Relaxed) > 50);
    let (mut round, mut most) = (0u64, 0);
    while std::time::Instant::now() < until || (!busy() && std::time::Instant::now() < give_up) {
        round += 1;
        let ops = [300, 1500, 6000][round as usize % 3];
        let left = AtomicU64::new(WRITERS as u64);
        std::thread::scope(|s| {
            for t in 0..WRITERS {
                let (m, rows, left) = (&m, &rows, &left);
                s.spawn(move || {
                    let mut r = Rng(round * 131 + t as u64 + 1);
                    for _ in 0..ops {
                        let (e, c) = (rows[r.below(N as u64) as usize], r.below(4) as usize);
                        if r.below(8) == 0 { m.eng.untie_by_id(e, m.cols[c]) } else { m.tie(e, c, r.below(SPANS[c])) }
                    }
                    left.fetch_sub(1, Ordering::Release);
                });
            }
            for t in 0..2u64 {
                let (m, left) = (&m, &left);
                s.spawn(move || {
                    let mut r = Rng(round * 17 + t + 9);
                    while left.load(Ordering::Acquire) > 0 {
                        let p = PAIRS[r.below(6) as usize];
                        let x = r.below(SPANS[p.1]);
                        let out = m.read(2, p, r.below(SPANS[p.0]), x, x + SPANS[p.1] / 8);
                        assert!(out.windows(2).all(|w| w[0] != w[1]), "同じ行が 2 回出た");
                        if t == 0 && round % 5 == 0 && r.below(40) == 0 {
                            m.eng.set_auto_index_limit(0);
                            m.eng.set_auto_index_limit(1 << 30);
                        }
                    }
                });
            }
        });
        for p in PAIRS {
            for v in 0..SPANS[p.0] {
                for pass in 0..3 {
                    assert_eq!(m.read(2, p, v, 0, u64::MAX - 1), m.read(0, p, v, 0, u64::MAX - 1), "{round} 回目の止めた所 ({pass}): {p:?} {v}");
                }
            }
        }
        let s = m.eng.auto_index_stats();
        most = most.max(s.trees - s.decks);
    }
    assert!(busy() && most >= 12, "{round} {most} {:?}", m.eng.spin_test_counters());
    m.drop_all();
}

/// 上限: 40 社の木を順に少しずつ組む。 始める時はどれも収まって見えるが、 全部が育つと上限の数倍になる。 どの読みの後も上限を越えず、
/// 間に何度も読む 0 番の会社の木は残って答える。
#[test]
fn the_limit_holds_while_many_trees_grow_together() {
    const COMPANIES: u64 = 40;
    const PEOPLE: u64 = 1000;
    const LIMIT: u64 = 150_000;
    let (_d, eng, hc, ha) = open_as("limit", ValueType::Number, ValueType::Number, 1 << 17);
    eng.spin_test_knobs(Knobs { build_reads: 1, min_deck: 128, leaf: 63, keep: 1, steps: 32, step_min: 1, limit: LIMIT });
    for i in 0..COMPANIES * PEOPLE {
        let e = eng.entity().unwrap();
        eng.tie_to_by_id(e, hc, (i % COMPANIES) as u32);
        eng.tie_to_by_id(e, ha, (i / COMPANIES) as u32);
    }
    let (mut most, mut served, mut out) = (0, 0u64, Vec::new());
    let rounds = 120;
    for round in 0..rounds {
        for c in (0..COMPANIES).flat_map(|c| [0, c]) {
            out.clear();
            let tree = eng.spin_test_read(2, hc, ha, c as u32, 100, 119, &mut out);
            served += u64::from(tree && c == 0);
            assert_eq!(out.len(), 20, "{round} 周目の {c}");
            let s = eng.auto_index_stats();
            assert!(s.bytes <= LIMIT, "{round} 周目の {c}: {s:?}");
            most = most.max(s.bytes);
        }
    }
    assert!(most > LIMIT / 2, "上限の近くまで使わなかった: {most}");
    assert!(served > rounds * COMPANIES / 2, "よく読む会社の木が残らない: {served}");
}
