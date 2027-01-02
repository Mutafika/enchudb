//! 自動の並びの測り: 有り無しを、 schema 層の普通の問い合わせで交互に。 答えが同じことも毎回見る。
//! `auto_index <dir> [what]` what = read | write | worst | all (この 3 つ) | pairs (並びの組を増やした時の書き込み)
use enchudb_engine::deck_spin::Knobs;
use enchudb_schema::{Database, Table};
type EntityId = u64;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Instant;

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
    }
}
fn env(k: &str, d: u64) -> u64 {
    std::env::var(k).ok().and_then(|s| s.parse().ok()).unwrap_or(d)
}
const T0: i64 = 1_790_000_000_000;
const STATUS: [&str; 5] = ["open", "done", "hold", "spam", "draft"];

fn make(dir: &str, on: bool, rows: u64, authors: u64) -> (Database, Vec<EntityId>) {
    let p = format!("{dir}/app{}", on as u8);
    let _ = std::fs::remove_dir_all(&p);
    let mut db = Database::create_growable_with_options(&p, 1 << 22, 64 << 20).unwrap();
    db.table("posts").number("id").number("author").bigint("at").tag("status").number("score").primary_key("id").build().unwrap();
    let d = Knobs::default();
    db.engine().spin_test_knobs(Knobs { limit: if on { env("BUDGET", d.limit) } else { 0 }, build_reads: env("K_BUILD", u64::from(d.build_reads)) as u32, ..d });
    let t = db.get_table("posts").unwrap();
    let mut r = Rng(11);
    let es = (0..rows).map(|i| insert(&t, i, &mut r, authors)).collect();
    (db, es)
}
fn insert(t: &Table, i: u64, r: &mut Rng, authors: u64) -> EntityId {
    // 書き手の偏り: 半分は上位 1% の人
    let a = if r.below(2) == 0 { r.below((authors / 100).max(1)) } else { r.below(authors) };
    t.insert()
        .set("id", i as i64)
        .set("author", a as i64)
        .set("at", T0 + (i * 1000 + r.below(900_000)) as i64)
        .set("status", STATUS[(r.below(100) as usize / 24).min(4)])
        .set("score", r.below(100_000) as i64)
        .commit()
        .unwrap()
}
const Q: [&str; 4] = ["点の範囲 2%", "状態の AND", "期間の件数", "範囲 + 状態"];
fn ask(t: &Table, q: usize, a: u64, x: u64, rows: u64) -> Vec<u64> {
    let a = a as i64;
    let p = |v: Vec<EntityId>| v.into_iter().collect::<Vec<u64>>();
    match q {
        0 => p(t.where_eq("author", a).where_range("score", (x % 98_000) as i64, (x % 98_000 + 2000) as i64).find().unwrap()),
        1 => p(t.where_eq("author", a).where_eq("status", "draft").find().unwrap()),
        2 => {
            let lo = T0 + (x % rows) as i64 * 1000;
            vec![t.where_eq("author", a).where_range("at", lo, lo + 50_000_000).count().unwrap() as u64]
        }
        _ => p(t.where_eq("author", a).where_range("score", (x % 90_000) as i64, (x % 90_000 + 10_000) as i64).where_eq("status", "open").find().unwrap()),
    }
}
/// 並びの組を増やした時の書き込み。 1000 の組分けのうち 10 (行の 1%) だけが木を持つ。 DB 1 つの中で、 組 0 / 1 / 3 / 6 を交互に作り直して
/// 比べる (DB ごとの置き場所の差を除く)。 書き込みは細かく刻み、 速い方から 1 割の所を見る (機械の揺れに当たった刻みを捨てる)。
fn pairs(dir: &str) {
    let (rows, groups, chunk) = (env("ROWS", 300_000), 1000u64, 500u64);
    const K: [&str; 6] = ["k0", "k1", "k2", "k3", "k4", "k5"];
    const ORDERS: [usize; 4] = [0, 1, 3, 6];
    let p = format!("{dir}/pairs");
    let _ = std::fs::remove_dir_all(&p);
    let mut db = Database::create_growable_with_options(&p, 1 << 22, 64 << 20).unwrap();
    K.iter().fold(db.table("t").number("id").number("g").number("other"), |b, k| b.number(k)).primary_key("id").build().unwrap();
    db.engine().spin_test_knobs(Knobs { build_reads: 1, steps: 1, ..Knobs::default() });
    let t = db.get_table("t").unwrap();
    let mut r = Rng(3);
    for i in 0..rows {
        let w = t.insert().set("id", i as i64).set("g", r.below(groups) as i64).set("other", 0i64);
        K.iter().fold(w, |w, k| w.set(k, r.below(100_000) as i64)).commit().unwrap();
    }
    let read = |n: usize| {
        for (g, k) in (0..10i64).flat_map(|g| K[..n].iter().map(move |k| (g, k))) {
            std::hint::black_box(t.where_eq("g", g).where_range(k, 0, 2000).count().unwrap());
        }
    };
    let group = |g: i64| t.where_eq("g", g).find().unwrap();
    let cold: Vec<u64> = (10..groups as i64).step_by(7).flat_map(group).collect();
    let hot: Vec<u64> = (0..10i64).flat_map(group).collect();
    for (w, label) in ["関係ない列", "並びの列 (木の無い組分け)", "組分けの付け替え (木の無い同士)", "並びの列 (木の在る組分け)", "組分けの付け替え (木の在る同士)"].iter().enumerate() {
        let mut v = [const { vec![] }; ORDERS.len()];
        for round in 0..env("ROUNDS", 8) as usize {
            for d in 0..ORDERS.len() {
                // 1 回おきに逆の順 (書き進むほど索引の形が変わる分を、 組の数に偏らせない)
                let d = if round % 2 == 0 { d } else { ORDERS.len() - 1 - d };
                db.engine().set_auto_index_limit(0);
                // 組の数によらず、 同じ読みをしてから (読みが索引を詰め直す)
                read(K.len());
                db.engine().set_auto_index_limit(64 << 20);
                (0..8).for_each(|_| read(ORDERS[d]));
                assert_eq!(db.engine().auto_index_stats().trees, ORDERS[d] * 10);
                for _ in 0..env("CHUNKS", 60) {
                    let s = Instant::now();
                    for _ in 0..chunk {
                        let from = if w < 3 { &cold } else { &hot };
                        let row = t.entity(from[r.below(from.len() as u64) as usize]);
                        match w {
                            0 => row.set("other", r.below(100_000) as i64),
                            1 | 3 => row.set("k0", r.below(100_000) as i64),
                            2 => row.set("g", 10 + r.below(groups - 10) as i64),
                            _ => row.set("g", r.below(10) as i64),
                        }
                        .commit()
                        .unwrap();
                    }
                    v[d].push((s.elapsed().as_nanos() as u64 * 10 / chunk) as u32);
                    // 読まれ続けている組分け: 溜まった控えを、 測らない所で当てる
                    if w >= 3 {
                        read(ORDERS[d]);
                    }
                }
            }
        }
        print!("{label}:");
        for (v, n) in v.iter_mut().zip(ORDERS) {
            print!("  組 {n} = {:.1} ({:.1})", f64::from(pct(v, 0.1)) / 10.0, f64::from(pct(v, 0.5)) / 10.0);
        }
        println!(" ns (速い方から 1 割、 括弧は中央)");
    }
    drop(db);
    let _ = std::fs::remove_dir_all(&p);
}

fn stats(db: &Database, label: &str) {
    let (n, s) = (db.engine().spin_test_counters(), db.engine().auto_index_stats());
    let g = |x: &std::sync::atomic::AtomicU64| x.load(Relaxed);
    println!(
        "  [{label}] デッキ {} 木 {} 葉 {} {:.1} MB / 組む {} 回 ({} 歩) 当てる {} 件 畳む {} 捨てる {} 断る {}",
        s.decks, s.trees, s.leaves, s.bytes as f64 / 1e6, g(&n.builds), g(&n.steps), g(&n.applied), g(&n.collapses), g(&n.evicts), g(&n.refused)
    );
}
fn pct(v: &mut [u32], f: f64) -> u32 {
    v.sort_unstable();
    v[((v.len() - 1) as f64 * f) as usize]
}
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (dir, what) = (&a[1], a.get(2).map_or("all", |s| s.as_str()));
    if what == "pairs" {
        return pairs(dir);
    }
    let (rows, authors) = (env("ROWS", 1_000_000), env("AUTHORS", 1000));
    println!("{rows} 行 / {authors} 人 (半分の行は上位 1% の人)");
    let dbs = [make(dir, false, rows, authors), make(dir, true, rows, authors)];
    let t = [dbs[0].0.get_table("posts").unwrap(), dbs[1].0.get_table("posts").unwrap()];
    if what == "read" || what == "all" {
        // 列の円柱は先に組ませる (両方の DB に同じだけ掛かる)
        for t in &t {
            for q in (0..Q.len()).cycle().take(Q.len() * 15) {
                ask(t, q, authors - 1 - q as u64, 5, rows);
            }
        }
        let top = (authors / 100).max(1);
        for (label, from, people, n) in [("大きい人 (5 万行)", 0, top, env("N", 1500)), ("普通の人 (500 行)", top, 50, env("N", 1500) * 4)] {
            println!("-- {label} {people} 人を {} 回ずつ", n / people);
            for (q, name) in Q.iter().enumerate() {
                let mut lat = [vec![], vec![]];
                let mut r = Rng(7 + q as u64);
                for i in 0..n {
                    let (who, x) = (from + r.below(people), r.below(1 << 40));
                    let mut ans = [vec![], vec![]];
                    for k in 0..2 {
                        let m = (k + i as usize) % 2;
                        let s = Instant::now();
                        ans[m] = ask(&t[m], q, who, x, rows);
                        lat[m].push(s.elapsed().as_nanos() as u32);
                    }
                    // 並べない問い合わせの順は決まっていない
                    ans.iter_mut().for_each(|a| a.sort_unstable());
                    assert!(ans[0] == ans[1], "{} {who} {x}: {} 件と {} 件", name, ans[0].len(), ans[1].len());
                }
                let sum = |v: &[u32]| v.iter().map(|&x| u64::from(x)).sum::<u64>() as f64 / 1e6;
                print!("{:<12} 合計 {:>6.1} → {:>6.1} ms |", name, sum(&lat[0]), sum(&lat[1]));
                let mut tail = lat.clone().map(|v| v[n as usize * 3 / 4..].to_vec());
                for f in [0.5, 0.99] {
                    print!(" 慣れた後 p{:<2} {:>7} → {:>7} ns |", (f * 100.0) as u32, pct(&mut tail[0], f), pct(&mut tail[1], f));
                }
                println!(" 最大 {:>5} → {:>5} µs", pct(&mut lat[0], 1.0) / 1000, pct(&mut lat[1], 1.0) / 1000);
            }
        }
        stats(&dbs[1].0, "読んだ後");
    }
    if what == "write" || what == "all" {
        // 木がある所で書く: 点の更新 / 人の付け替え / 新しい行
        let m = env("WRITES", 100_000);
        for (w, label) in ["点の更新", "人の付け替え", "新しい行"].iter().enumerate() {
            let mut v = [vec![], vec![]];
            for round in 0..env("ROUNDS", 7) {
                for k in 0..2 {
                    let d = (k + round as usize) % 2;
                    let mut r = Rng(round * 31 + 5);
                    let s = Instant::now();
                    for i in 0..m {
                        let e = dbs[d].1[r.below(rows) as usize];
                        match w {
                            0 => t[d].entity(e).set("score", r.below(100_000) as i64).commit().unwrap(),
                            1 => t[d].entity(e).set("author", r.below(authors) as i64).commit().unwrap(),
                            _ => _ = insert(&t[d], rows + round * (m / 10) + i, &mut r, authors),
                        }
                        if w == 2 && i + 1 == m / 10 {
                            break;
                        }
                    }
                    v[d].push((s.elapsed().as_nanos() as u64 / if w == 2 { m / 10 } else { m }) as u32);
                    // 読み続けられている形: 上位の人を読む
                    for a in 0..10 {
                        for q in 0..Q.len() {
                            ask(&t[d], q, a, round * 977, rows);
                        }
                    }
                }
            }
            println!("書き {label}: なし {} / {} ns  自動 {} / {} ns (最小 / 中央)", pct(&mut v[0], 0.0), pct(&mut v[0], 0.5), pct(&mut v[1], 0.0), pct(&mut v[1], 0.5));
        }
        stats(&dbs[1].0, "書いた後");
    }
    if what == "worst" || what == "all" {
        // 意地の悪い形: 組む値段にちょうど届いたら、 その人を二度と読まない
        let mut sum = [0u64; 2];
        let per = env("PER", 40);
        for who in authors / 100..authors.min(authors / 100 + 300) {
            for m in 0..2 {
                let s = Instant::now();
                for i in 0..per {
                    std::hint::black_box(ask(&t[m], 0, who, i * 999, rows));
                }
                sum[m] += s.elapsed().as_nanos() as u64;
            }
        }
        println!("1 人 {per} 回だけ読んで次へ: なし {:.1} ms  自動 {:.1} ms = {:.2}x", sum[0] as f64 / 1e6, sum[1] as f64 / 1e6, sum[1] as f64 / sum[0] as f64);
        stats(&dbs[1].0, "意地悪の後");
    }
    drop(dbs);
    for m in 0..2 {
        let _ = std::fs::remove_dir_all(format!("{dir}/app{m}"));
    }
}
