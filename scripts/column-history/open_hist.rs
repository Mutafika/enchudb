//! 履歴を宣言した DB を開く時間の測り (`open.sh` が前の版とこの tree に組む、 #1132)。
//!
//!   open_hist build DIR 行数 変更の回数 宣言する列の数 引く値の数 後の書き出しの回数 [後の回で値を読まない (lazy)]
//!   open_hist open  DIR 回数          … 開いて閉じるを繰り返し、 開く時間 (ms) の最初・中央値・最小・最大
//!   open_hist write DIR 行数 回数     … 値を引いた列の書き換えと `oplog_sync` の値段
//!
//! `build` の 「後の書き出し」 は 1 回ごとに 1 行を書き換えて履歴を書き出す (件が増える形)。 `lazy` を付けると、 値を引いた後に一度
//! 閉じて開き直してから書く (並びを読んでいないので、 閉じる時に書き直さない = 件が残る)。
use enchudb_engine::{Engine, ValueType};
use std::time::Instant;

const CAP: usize = 256 * 1024 * 1024;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn deck_bytes(dir: &str) -> u64 {
    std::fs::read_dir(format!("{dir}/hist"))
        .map(|d| d.flatten().filter(|f| f.file_name().to_string_lossy().ends_with(".byval")).map(|f| f.metadata().unwrap().len()).sum())
        .unwrap_or(0)
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let num = |i: usize| a[i].parse::<u64>().unwrap();
    let dir = &a[2];
    match a[1].as_str() {
        "build" => {
            let (rows, rewrites, cols, seen, after) = (num(3) as u32, num(4), num(5), num(6), num(7));
            let lazy = a.get(8).is_some_and(|x| x == "lazy");
            let _ = std::fs::remove_dir_all(dir);
            let mut eng = Engine::create_with_capacity(dir, rows + 1024).unwrap();
            eng.define_table("t", rows + 16).unwrap();
            let n = cols.max(1);
            for c in 0..n {
                eng.define_himo_in("t", &format!("h{c}"), ValueType::Number, 1000).unwrap();
            }
            eng.flush().unwrap();
            eng.persist_tables().unwrap();
            let mut eng = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
            let r: Vec<u64> = (0..rows).map(|_| eng.entity_in("t").unwrap()).collect();
            let name = |c: u64| format!("t.h{c}");
            let ids: Vec<u16> = (0..n).map(|c| eng.himo_id(&name(c)).unwrap() as u16).collect();
            for (i, &e) in r.iter().enumerate() {
                for &h in &ids {
                    eng.tie_to_by_id(e, h, (i % 1000) as u32);
                }
            }
            eng.oplog_sync().unwrap();
            for c in 0..cols {
                eng.declare_history(&name(c)).unwrap();
            }
            let mut x = Rng(0x2545_F491_4F6C_DD1D);
            for _ in 0..rewrites {
                let e = r[(x.next() % r.len() as u64) as usize];
                for &h in &ids {
                    eng.tie_to_by_id(e, h, (x.next() % 1000) as u32);
                }
            }
            eng.oplog_sync().unwrap();
            for c in 0..cols {
                let h0 = eng.history(r[0], &name(c)).unwrap()[0].time;
                for k in 0..seen {
                    eng.pull_at(&name(c), k, h0 + 1).unwrap();
                }
            }
            if lazy {
                drop(eng);
                eng = Engine::open_concurrent_with_oplog(dir, CAP).unwrap();
            }
            for _ in 0..after {
                eng.tie_to_by_id(r[(x.next() % r.len() as u64) as usize], ids[0], (x.next() % 1000) as u32);
                if cols > 0 {
                    eng.history_checkpoint("t.h0").unwrap();
                }
            }
            drop(eng);
            println!("deck_MB={:.1}", deck_bytes(dir) as f64 / 1e6);
        }
        "open" => {
            let mut o: Vec<f64> = (0..num(3))
                .map(|_| {
                    let t = Instant::now();
                    let e = Engine::open_concurrent_with_oplog(dir, CAP).unwrap();
                    let ms = t.elapsed().as_secs_f64() * 1e3;
                    drop(e);
                    ms
                })
                .collect();
            let first = o[0];
            o.sort_by(f64::total_cmp);
            println!("first={first:.2} median={:.2} min={:.2} max={:.2}", o[o.len() / 2], o[0], o[o.len() - 1]);
        }
        "write" => {
            let (rows, n) = (num(3) as u32, num(4));
            let eng = Engine::open_concurrent_with_oplog(dir, CAP).unwrap();
            let id = eng.himo_id("t.h0").unwrap() as u16;
            // 表は先頭の 1 本だけ、 行は消していない: 行の番号は 0..rows
            let base = eng.entity_in("t").unwrap() - u64::from(rows);
            let mut x = Rng(0x9E37_79B9_7F4A_7C15);
            let t = Instant::now();
            for _ in 0..n {
                eng.tie_to_by_id(base + x.next() % u64::from(rows), id, (x.next() % 1000) as u32);
            }
            let tie = t.elapsed().as_nanos() as f64 / n as f64;
            eng.oplog_sync().unwrap();
            let mut s: Vec<f64> = (0..300)
                .map(|_| {
                    for _ in 0..10 {
                        eng.tie_to_by_id(base + x.next() % u64::from(rows), id, (x.next() % 1000) as u32);
                    }
                    let t = Instant::now();
                    eng.oplog_sync().unwrap();
                    t.elapsed().as_secs_f64() * 1e6
                })
                .collect();
            s.sort_by(f64::total_cmp);
            println!("tie_ns={tie:.0} oplog_sync_us median={:.0} p90={:.0}", s[150], s[270]);
        }
        x => panic!("{x}?"),
    }
}
