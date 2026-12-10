//! 列の履歴の開き直した後の値段 (鎖と値の行集合を 「ここまで作った」 印つきで file に置いた後): 開く時間と、 開いた後の最初の読み
//! (時点 t の 1 行 / 時点 t の値の行集合)、 落ちた後に開く時間 (印の後の量を変えて)、 書き出し・閉じる時に書き足す量。
//!
//! `column_history_reopen <dir> [entries_millions]` (既定 10)。 行 100 万、 1 行あたり entries/100 万 回の変更 (WAL 付き)。 値 11 個の値の行集合を
//! 見てから閉じる。
//!
//! 1. 作って、 見て、 きれいに閉じる (閉じる時に書いた量)
//! 2. きれいに閉じた後に開く: 開く時間、 最初の時点 t の 1 行・1 万回の中央、 最初の値の行集合 (見ていた値 / 見ていない値)、 10 値まとめて。
//!    page cache から落とした後 (Linux の `posix_fadvise(DONTNEED)`) / 温まった後
//! 3. 落ちた後に開く: 子が開いて書き出し (印) をしてから N 件書いて (書き出さずに) 落ちる。 N = 0 / 10 万 / 100 万 / 500 万。 開く時間
//!    (印の後の繋ぎ直しを含む)、 戻せた印、 最初の値の行集合。 子は 100 万件の後の書き出しで書き足した量も控える
use enchudb_engine::{Engine, ValueType};
use std::path::Path;
use std::time::Instant;

const CAP: usize = 256 * 1024 * 1024;
const ROWS: u32 = 1_000_000;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// db の file を全部 page cache から落とす (Linux。 書き出し済みの page だけ落ちる)。 落とせたら true。
fn drop_cache(dir: &Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        fn walk(p: &Path, n: &mut u64) {
            for d in std::fs::read_dir(p).into_iter().flatten().flatten() {
                let path = d.path();
                if path.is_dir() {
                    walk(&path, n);
                } else if let Ok(f) = std::fs::File::open(&path) {
                    let _ = f.sync_all();
                    unsafe {
                        libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
                    }
                    *n += 1;
                }
            }
        }
        let mut n = 0;
        walk(dir, &mut n);
        n > 0
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = dir;
        false
    }
}

fn ms(a: Instant) -> f64 {
    a.elapsed().as_secs_f64() * 1e3
}

/// `hist/` の heads の差分の log と値の行集合の log の大きさ。
fn log_sizes(dir: &Path) -> (u64, u64) {
    let f = |n: &str| std::fs::metadata(Path::new(dir).join("hist").join(n)).map(|m| m.len()).unwrap_or(0);
    (f("0000.hlog"), f("0000.byval"))
}

/// process が disk に書いた byte (Linux の /proc)。
fn io_written() -> u64 {
    std::fs::read_to_string("/proc/self/io")
        .ok()
        .and_then(|s| s.lines().find(|l| l.starts_with("write_bytes:")).and_then(|l| l.split_whitespace().nth(1)?.parse().ok()))
        .unwrap_or(0)
}

/// 開いた後の最初の読み。
fn first_reads(eng: &Engine, rows: &[u64], t: u64, label: &str) {
    let mut r = Rng(0x5151);
    let a = Instant::now();
    let _ = eng.value_at(rows[(r.next() % rows.len() as u64) as usize], "t.h", t).unwrap();
    let first = a.elapsed().as_nanos() as f64 / 1e3;
    let mut v = Vec::new();
    for _ in 0..10_000 {
        let e = rows[(r.next() % rows.len() as u64) as usize];
        let a = Instant::now();
        std::hint::black_box(eng.value_at(e, "t.h", t).unwrap());
        v.push(a.elapsed().as_nanos() as f64);
    }
    v.sort_by(|a, b| a.total_cmp(b));
    let a = Instant::now();
    let n1 = eng.pull_at("t.h", 7, t).unwrap().len();
    let deck1 = a.elapsed().as_nanos() as f64 / 1e3;
    let a = Instant::now();
    let _ = eng.pull_at("t.h", 7, t).unwrap();
    let deck1b = a.elapsed().as_nanos() as f64 / 1e3;
    let a = Instant::now();
    for v in 100..110u64 {
        std::hint::black_box(eng.pull_at("t.h", v, t).unwrap());
    }
    let deck10 = ms(a);
    let a = Instant::now();
    let n_new = eng.pull_at("t.h", 555, t).unwrap().len();
    let deck_new = ms(a);
    println!(
        "  {label}: first value_at {first:.1} µs, then median {:.0} ns / p99 {:.0} ns; first deck (watched value, {n1} rows) {deck1:.0} µs, again {deck1b:.0} µs; 10 more watched values {deck10:.1} ms; a value not watched before ({n_new} rows) {deck_new:.0} ms",
        v[v.len() / 2],
        v[v.len() * 99 / 100]
    );
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(|s| s.as_str()) == Some("--crash-child") {
        // 子: 開いて書き出し (印) をして、 N 件書いて (書き出さずに) 落ちる。 100 万件の後に書き出した量を控える
        let dir = &args[1];
        let n: u64 = args[2].parse().unwrap();
        let eng = Engine::open_concurrent_with_oplog(dir, CAP).unwrap();
        let hid = eng.himo_id("t.h").unwrap() as u16;
        let rows: Vec<u64> = std::fs::read_to_string(&args[3]).unwrap().split(',').map(|x| x.parse().unwrap()).collect();
        eng.history_checkpoint("t.h").unwrap();
        let mut r = Rng(0x7777 ^ n);
        let mut done = 0u64;
        if n >= 1_000_000 {
            let (h0, d0) = log_sizes(Path::new(dir));
            let w0 = io_written();
            for _ in 0..1_000_000 {
                let e = rows[(r.next() % rows.len() as u64) as usize];
                eng.tie_to_by_id(e, hid, (r.next() % 1000) as u32);
            }
            let a = Instant::now();
            eng.history_checkpoint("t.h").unwrap();
            let (h1, d1) = log_sizes(Path::new(dir));
            println!(
                "  checkpoint after 1M changes: {:.0} ms, heads log +{:.1} MB, deck log +{:.2} MB, process wrote {:.1} MB in the checkpoint (entries msync included)",
                ms(a),
                (h1 - h0) as f64 / 1e6,
                (d1 - d0) as f64 / 1e6,
                (io_written() - w0) as f64 / 1e6
            );
            done = 1_000_000;
        }
        for _ in done..n {
            let e = rows[(r.next() % rows.len() as u64) as usize];
            eng.tie_to_by_id(e, hid, (r.next() % 1000) as u32);
        }
        std::process::abort();
    }
    let dir = args.first().cloned().unwrap_or_else(|| "/tmp/column_history_reopen".into());
    let millions: usize = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(10);
    let _ = std::fs::remove_dir_all(&dir);
    let (rows, t) = {
        let mut eng = Engine::create_with_capacity(&dir, ROWS + 1024).unwrap();
        eng.define_table("t", ROWS + 16).unwrap();
        eng.define_himo_in("t", "h", ValueType::Number, 1000).unwrap();
        eng.flush().unwrap();
        eng.persist_tables().unwrap();
        let eng = Engine::concurrentize_with_oplog(eng, CAP).unwrap();
        let rows: Vec<u64> = (0..ROWS).map(|_| eng.entity_in("t").unwrap()).collect();
        let hid = eng.himo_id("t.h").unwrap() as u16;
        for (i, &e) in rows.iter().enumerate() {
            eng.tie_to_by_id(e, hid, (i % 1000) as u32);
        }
        eng.declare_history("t.h").unwrap();
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let a = Instant::now();
        let mut t = 0;
        for k in 0..millions {
            for _ in 0..ROWS {
                let e = rows[(rng.next() % ROWS as u64) as usize];
                eng.tie_to_by_id(e, hid, (rng.next() % 1000) as u32);
            }
            if k == millions / 2 {
                t = eng.history_clock("t.h").unwrap();
            }
        }
        let (n, _, seg, _) = eng.history_stats("t.h").unwrap();
        println!("# column_history_reopen entries {n} ({:.0} MB), written in {:.1} s; t = middle", seg as f64 / 1e6, a.elapsed().as_secs_f64());
        // 見る: 値 7 と 100..110 (11 値)
        let a = Instant::now();
        let mut vs = vec![7u64];
        vs.extend(100..110);
        eng.history_observe("t.h", &vs).unwrap();
        println!("watch 11 values (first decks, one scan): {:.0} ms", ms(a));
        let (h0, d0) = log_sizes(Path::new(&dir));
        let w0 = io_written();
        let a = Instant::now();
        drop(eng);
        let (h1, d1) = log_sizes(Path::new(&dir));
        println!(
            "close (clean): {:.0} ms, process wrote {:.1} MB; heads log {:.1} -> {:.1} MB, deck log {:.1} -> {:.1} MB",
            ms(a),
            (io_written() - w0) as f64 / 1e6,
            h0 as f64 / 1e6,
            h1 as f64 / 1e6,
            d0 as f64 / 1e6,
            d1 as f64 / 1e6
        );
        (rows, t)
    };

    for cold in [true, false] {
        let dropped = cold && drop_cache(Path::new(&dir));
        let a = Instant::now();
        let eng = Engine::open_concurrent_with_oplog(&dir, CAP).unwrap();
        let open = ms(a);
        println!(
            "clean open ({}): {open:.1} ms, heads loaded {:?}, marks {:?}",
            if dropped { "cold" } else { "warm" },
            eng.history_heads_loaded("t.h"),
            eng.history_marks("t.h")
        );
        first_reads(&eng, &rows, t, "after clean open");
        drop(eng);
    }

    let rows_file = format!("{dir}.rows");
    std::fs::write(&rows_file, rows.iter().map(|x| x.to_string()).collect::<Vec<_>>().join(",")).unwrap();
    let rows_arg = rows_file.clone();
    let mut sizes = vec![0u64, 100_000, 1_000_000];
    if millions >= 10 {
        sizes.push(5_000_000);
    }
    for n in sizes {
        let st = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--crash-child", &dir, &n.to_string(), &rows_arg])
            .status()
            .unwrap();
        assert!(!st.success(), "child did not crash");
        let a = Instant::now();
        let eng = Engine::open_concurrent_with_oplog(&dir, CAP).unwrap();
        let open = ms(a);
        println!("open after crash, {n} changes after the mark: {open:.0} ms (relinks after the mark), marks {:?}", eng.history_marks("t.h"));
        first_reads(&eng, &rows, t, "after crash open");
        drop(eng);
    }
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&rows_file);
}
