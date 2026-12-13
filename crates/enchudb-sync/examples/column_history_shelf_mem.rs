//! 他の peer の行の履歴の棚の memory と disk (試作の測り)。
//!
//! `column_history_shelf_mem <dir> <rows> <layout>`: sync の表と WAL 付きの DB (peer 2)、 列 a に履歴を宣言し、 書き手 1 の行を
//! `rows` 行受ける (1 行 1 件)。 layout: `dense` (書き手の番号 0..rows)、 `stride16` (番号 = i * 16: 書き手の場所 16M に散る)、
//! `gens` (番号 = (i % 8) << 24 | i / 8: 書き手の世代 0..8 の行)、 `wide` (番号 = i * 4099: 書き手の場所の bit が 24 を越え、
//! 番号が 32 bit 全部に散る)。 受けた後と、 きれいに閉じて開き直した後の
//! RSS (VmRSS)、 履歴の置き場の file の大きさ (見かけ / 割り当て) を出す。
use std::sync::Arc;

use enchudb_engine::transport::{InMemoryTransport, Transport, WireRecord};
use enchudb_engine::{Engine, ValueType};
use enchudb_oplog::oplog::DecodedOp;
use enchudb_oplog::Hlc;
use enchudb_sync::Syncer;

fn rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| s.lines().find(|l| l.starts_with("VmRSS:")).and_then(|l| l.split_whitespace().nth(1)?.parse().ok()))
        .unwrap_or(0)
}

fn du(dir: &std::path::Path) -> (u64, u64, Vec<(String, u64, u64)>) {
    use std::os::unix::fs::MetadataExt;
    let (mut a, mut b) = (0, 0);
    let mut files = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&d) else { continue };
        for e in rd.flatten() {
            let m = e.metadata().unwrap();
            if m.is_dir() {
                stack.push(e.path());
            } else {
                a += m.len();
                b += m.blocks() * 512;
                files.push((e.path().strip_prefix(dir).unwrap().display().to_string(), m.len(), m.blocks() * 512));
            }
        }
    }
    files.sort();
    (a, b, files)
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let dir = a.get(1).cloned().unwrap_or_else(|| "/tmp/shelf_mem".into());
    let rows: u32 = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(1_000_000);
    let layout = a.get(3).cloned().unwrap_or_else(|| "dense".into());
    let _ = std::fs::remove_dir_all(&dir);
    let cap = rows + 1024;
    {
        let mut eng = Engine::create_with_capacity(&dir, cap * 2).unwrap();
        eng.define_table("t", cap).unwrap();
        eng.define_himo_in("t", "a", ValueType::Number, 1000).unwrap();
        eng.enable_sync_tables().unwrap();
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
        let eng = Engine::concurrentize_with_oplog(eng, 1 << 30).unwrap();
        eng.set_peer_id(2);
        eng.declare_history("t.a").unwrap();
        let h = eng.himo_id("t.a").unwrap() as u16;
        let rss0 = rss_kb();
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng.clone(), transport.clone());
        let t0 = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64 + 60_000;
        let num = |i: u32| match layout.as_str() {
            "stride16" => i * 16,
            "gens" => ((i % 8) << 24) | (i / 8),
            // 書き手の場所の bit が 24 を越える (番号が 32 bit 全部に散る)
            "wide" => i.wrapping_mul(4099),
            _ => i,
        };
        let mut recs = Vec::with_capacity(1000);
        for i in 0..rows {
            let at = Hlc { wall: t0 + u64::from(i), logical: 0, peer: 1 };
            recs.push(WireRecord::unsigned(at, 1, DecodedOp::Tie { eid: enchudb_oplog::make_eid(1, num(i)), himo_id: h, value: u64::from(i % 1000) }));
            if recs.len() == 1000 {
                transport.publish(1, std::mem::take(&mut recs));
                syncer.pull_once(1);
            }
        }
        if !recs.is_empty() {
            transport.publish(1, recs);
            syncer.pull_once(1);
        }
        eng.oplog_sync().unwrap();
        // 読みで末尾まで繋ぐ
        let _ = eng.history_clock("t.a");
        let _ = eng.value_at(eng.resolve_remote_eid_existing(enchudb_oplog::make_eid(1, num(0))).unwrap(), "t.a", u64::MAX >> 1);
        println!("{layout} rows={rows}: RSS after receive +{} MB", (rss_kb() - rss0) / 1024);
        if let Ok((ix, mirror)) = eng.history_index_bytes("t.a") {
            println!("{layout} rows={rows}: shelf heads index {:.1} MB, mapping mirror {:.1} MB", ix as f64 / 1e6, mirror as f64 / 1e6);
        }
        drop(syncer);
        eng.flush_clean().ok();
        drop(eng);
    }
    let (app, alloc, files) = du(&std::path::Path::new(&dir).join("hist"));
    println!("{layout} rows={rows}: hist/ apparent {:.1} MB, allocated {:.1} MB", app as f64 / 1e6, alloc as f64 / 1e6);
    for (f, x, y) in files {
        if y > 1 << 20 || x > 1 << 24 {
            println!("  {f}: {:.1} MB / {:.1} MB", x as f64 / 1e6, y as f64 / 1e6);
        }
    }
    let rss0 = rss_kb();
    let eng = Engine::open_concurrent_with_oplog(&dir, 1 << 30).unwrap();
    let rss1 = rss_kb();
    let at = eng.value_at(eng.resolve_remote_eid_existing(enchudb_oplog::make_eid(1, 0)).unwrap_or(0), "t.a", u64::MAX >> 1);
    println!("{layout} rows={rows}: reopen RSS +{} MB (after a read +{} MB) {:?}", (rss1 - rss0) / 1024, (rss_kb() - rss0) / 1024, at.map(|x| x.value));
    drop(eng);
    let _ = std::fs::remove_dir_all(&dir);
}
