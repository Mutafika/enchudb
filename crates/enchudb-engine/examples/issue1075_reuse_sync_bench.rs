//! #1075 / #1018: 満杯の名前のある表で場所を使い回し続ける sync する DB の書き出しの値段。
//!
//! 表 t (枠 `rows`、 名前 k、 値 v) を埋めてから 「いちばん古い行を消して、 新しい名前の行を足す」 (= 場所の使い回し。 前の住人を
//! `prev.seg` に書く) を回す。 見るのは:
//!
//! - batch: 300 件ごとに消費者の周期 (`oplog_sync` を測り、 ack と `_sync_ops` の片付けは測らない) (p50 / p90)。 もう 1 組の 300 件ごとに本体の書き出し (`body_msync`) だけ (p50 / p90)
//! - 並ぶ形: 書き手の thread が消して足すを 1 万回/秒で回す間に、 呼んだ thread が消費者の周期を続けて回す (p50 / p90、 1 回あたりの件数)
//! - 書き手: 使い回し 1 回 (消して足す) の時間
//!
//! 実行: cargo run --release -p enchudb-engine --example issue1075_reuse_sync_bench [rows] [rounds]

use enchudb_engine::{Engine, ValueType};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

fn pct(v: &mut [Duration], p: f64) -> f64 {
    v.sort();
    v[((v.len() - 1) as f64 * p) as usize].as_secs_f64() * 1e3
}

static NEXT: AtomicU64 = AtomicU64::new(0);

fn add(eng: &Engine) -> u64 {
    let n = NEXT.fetch_add(1, Ordering::Relaxed) as u32;
    let e = eng.entity_in("t").unwrap();
    eng.tie_to(e, "t.k", n);
    eng.tie_to(e, "t.v", n);
    eng.oplog_commit();
    e
}

fn churn(eng: &Engine, live: &mut VecDeque<u64>) {
    let old = live.pop_front().unwrap();
    eng.delete(old);
    eng.oplog_commit();
    live.push_back(add(eng));
}

/// 消費者の周期: `oplog_sync` (測る) のあと、 消費した分を ack して `_sync_ops` を片付ける (測らない)
fn consume(eng: &Engine) -> Duration {
    let t = Instant::now();
    eng.oplog_sync().unwrap();
    let d = t.elapsed();
    eng.ack_sync(2, eng.current_sync_lsn()).unwrap();
    eng.reclaim_sync_ops();
    d
}

fn main() {
    let rows: u32 = std::env::args().nth(1).map_or(100_000, |s| s.parse().unwrap());
    let rounds: usize = std::env::args().nth(2).map_or(100, |s| s.parse().unwrap());
    let path = std::env::temp_dir().join(format!("enchudb-issue1075-bench-{}", std::process::id()));
    let path = path.to_str().unwrap().to_string();
    let _ = std::fs::remove_dir_all(&path);
    let eng = {
        let mut eng = Engine::create_with_capacity(&path, rows + 4096).unwrap();
        eng.define_table("t", rows).unwrap();
        eng.define_himo_in("t", "k", ValueType::Number, 0).unwrap();
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        let k = eng.himo_id("t.k").unwrap() as u16;
        eng.set_table_pk("t", k).unwrap();
        eng.enable_sync_tables().unwrap();
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
        let eng = Engine::concurrentize_with_oplog(eng, 256 << 20).unwrap();
        eng.set_peer_id(1);
        eng
    };
    let mut live = VecDeque::new();
    for i in 0..rows {
        live.push_back(add(&eng));
        if i % 300 == 299 {
            consume(&eng);
        }
    }
    consume(&eng);
    eng.persist_sync_state().unwrap();
    // 1 周 (全部の場所を 1 回使い回す) して、 `prev.seg` の page を全部作っておく
    for i in 0..rows {
        churn(&eng, &mut live);
        if i % 300 == 299 {
            consume(&eng);
        }
    }
    consume(&eng);
    // batch
    const BATCH: usize = 300;
    let (mut sync, mut body, mut op) = (Vec::new(), Vec::new(), Vec::new());
    for _ in 0..rounds {
        let t = Instant::now();
        for _ in 0..BATCH {
            churn(&eng, &mut live);
        }
        op.push(t.elapsed() / BATCH as u32);
        sync.push(consume(&eng));
        for _ in 0..BATCH {
            churn(&eng, &mut live);
        }
        let t = Instant::now();
        eng.body_msync().unwrap();
        body.push(t.elapsed());
    }
    consume(&eng);
    // 並ぶ形
    let eng2 = Arc::clone(&eng);
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let writer = {
        let (stop, done) = (stop.clone(), done.clone());
        let mut live = std::mem::take(&mut live);
        std::thread::spawn(move || {
            // #1018 の形: 消して足す 1 万回/秒
            let start = Instant::now();
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                churn(&eng2, &mut live);
                n += 1;
                done.fetch_add(1, Ordering::Relaxed);
                let due = Duration::from_micros(n * 100);
                let el = start.elapsed();
                if due > el {
                    std::thread::sleep(due - el);
                }
            }
        })
    };
    let mut par = Vec::new();
    let before = done.load(Ordering::Relaxed);
    for _ in 0..rounds * 2 {
        par.push(consume(&eng));
    }
    let per = (done.load(Ordering::Relaxed) - before) as f64 / par.len() as f64;
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    let prev = std::fs::metadata(std::path::Path::new(&path).join("prev.seg")).map(|m| m.len()).unwrap_or(0);
    println!(
        "rows {rows}: batch oplog_sync p50 {:.3} ms p90 {:.3} | body_msync p50 {:.3} ms p90 {:.3} | parallel oplog_sync p50 {:.3} ms p90 {:.3} ({per:.0} reuses / sync) | reuse {:.2} us/op | prev.seg {prev} B",
        pct(&mut sync, 0.5),
        pct(&mut sync, 0.9),
        pct(&mut body, 0.5),
        pct(&mut body, 0.9),
        pct(&mut par, 0.5),
        pct(&mut par, 0.9),
        pct(&mut op, 0.5) * 1e3,
    );
    drop(eng);
    let _ = std::fs::remove_dir_all(&path);
}
