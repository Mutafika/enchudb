//! スピン 案 W の開き直した後の値段: 開く時間と、 開いた後の最初の読み (時点 t の 1 行 / 時点 t のデッキ)。 デッキ (値ごとの差分の並び)
//! は memory だけに持つので、 開くたびに最初に見た値で作り直す。 file に置くべきかを決めるための数。
//!
//! `spin_w_reopen <dir> [entries_millions]` (既定 10)。 行 100 万、 1 行あたり entries/100 万 回の変更 (WAL 付き)。
//!
//! 1. 作って、 きれいに閉じる
//! 2. きれいに閉じた後に開く (heads を file から貼る): 開く時間、 最初の時点 t の 1 行、 1 万回の中央、 最初のデッキ (値 1000 種のうち 1 値 /
//!    10 値まとめて)、 2 回目のデッキ。 page cache から落とした (Linux の `posix_fadvise(DONTNEED)`) 後 / 温まった後の 2 通り
//! 3. 落ちた後に開く (子 process が開いて 1 回書いて abort): 鎖を entry から繋ぎ直す時間を含む開く時間と同じ読み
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

/// 開いた後の最初の読み。 (開く ms は呼び手が出す)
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
    let deck1 = ms(a);
    let a = Instant::now();
    let _ = eng.pull_at("t.h", 7, t).unwrap();
    let deck1b = a.elapsed().as_nanos() as f64 / 1e3;
    let vals: Vec<u64> = (100..110).collect();
    let a = Instant::now();
    eng.history_observe("t.h", &vals).unwrap();
    let deck10 = ms(a);
    println!(
        "  {label}: first value_at {first:.1} µs, then median {:.0} ns / p99 {:.0} ns; first deck (1 value, {n1} rows) {deck1:.0} ms, again {deck1b:.0} µs; 10 more values at once {deck10:.0} ms",
        v[v.len() / 2],
        v[v.len() * 99 / 100]
    );
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(|s| s.as_str()) == Some("--crash-child") {
        // 子: 開いて 1 回書いて閉じずに落ちる
        let eng = Engine::open_concurrent_with_oplog(&args[1], CAP).unwrap();
        let e: u64 = args[2].parse().unwrap();
        eng.tie_to(e, "t.h", 1u32);
        std::process::abort();
    }
    if args.first().map(|s| s.as_str()) == Some("--crash-open") {
        // 切り分け用: 残した DB (`SPINW_KEEP=1` で作った物) を落として開くだけ。 行は最初の行 (eid は作った時の物を引数で)
        let dir = &args[1];
        let st = std::process::Command::new(std::env::current_exe().unwrap()).args(["--crash-child", dir, &args[2]]).status().unwrap();
        assert!(!st.success());
        let a = Instant::now();
        let eng = Engine::open_concurrent_with_oplog(dir, CAP).unwrap();
        println!("open after crash: {:.0} ms", ms(a));
        drop(eng);
        return;
    }
    let dir = args.first().cloned().unwrap_or_else(|| "/tmp/spin_w_reopen".into());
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
        println!("# spin_w_reopen entries {n} ({:.0} MB), written in {:.1} s; t = middle", seg as f64 / 1e6, a.elapsed().as_secs_f64());
        let a = Instant::now();
        drop(eng);
        println!("close (clean): {:.0} ms", ms(a));
        (rows, t)
    };
    let heads_mb = std::fs::read_dir(Path::new(&dir).join("hist"))
        .unwrap()
        .flatten()
        .filter(|d| d.file_name().to_string_lossy().contains("head"))
        .map(|d| d.metadata().unwrap().len())
        .sum::<u64>() as f64
        / 1e6;
    println!("heads file {heads_mb:.0} MB");
    if std::env::var_os("SPINW_KEEP").is_some() {
        println!("kept {dir} (first row {})", rows[0]);
        return;
    }

    for cold in [true, false] {
        let dropped = cold && drop_cache(Path::new(&dir));
        if cold && !dropped {
            println!("(page cache を落とせない OS: 温まったまま)");
        }
        let a = Instant::now();
        let eng = Engine::open_concurrent_with_oplog(&dir, CAP).unwrap();
        let open = ms(a);
        println!("clean open ({}): {open:.0} ms, heads loaded {:?}", if dropped { "cold" } else { "warm" }, eng.history_heads_loaded("t.h"));
        first_reads(&eng, &rows, t, "after clean open");
        let a = Instant::now();
        drop(eng);
        println!("  close: {:.0} ms", ms(a));
    }

    for cold in [true, false] {
        let st = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--crash-child", &dir, &rows[0].to_string()])
            .status()
            .unwrap();
        assert!(!st.success(), "child did not crash");
        let dropped = cold && drop_cache(Path::new(&dir));
        let a = Instant::now();
        let eng = Engine::open_concurrent_with_oplog(&dir, CAP).unwrap();
        let open = ms(a);
        println!("open after crash ({}): {open:.0} ms (relinks the chains), heads loaded {:?}", if dropped { "cold" } else { "warm" }, eng.history_heads_loaded("t.h"));
        first_reads(&eng, &rows, t, "after crash open");
        drop(eng);
    }
    let _ = std::fs::remove_dir_all(&dir);
}
