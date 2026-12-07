//! #1077: 語の回収を有効にした DB (`vocab_reclaim: true`) を作る時・開く時の heap の確保が、 DB の予約 (`max_entities`) で
//! なく使った場所の数に比例すること。
//!
//! 0.38.0 は #708 の 「書き出しを待つ印」 (`Vocabulary::defer_reuse`) が予約の場所の数だけの `vec![0u32; n]` を 1 回で取った
//! (`max_entities` 2 億で 4 GB、 100 万で 256 MB)。 0 埋めなので実メモリは触った page だけだが、 Linux の既定 (overcommit 0)
//! はメモリ + swap を明らかに超える 1 回の確保を断るので、 メモリ 1 GB + swap 2 GB の server で開けずに abort した。
//!
//! issue の再現と同じ手順 (作る → 1 行書く → 閉じる → `open_with_oplog` で開く) を、 1 回の確保の最大と heap の峰を数える
//! allocator の下で回す。 この binary の test はこの 1 本だけ (allocator の数を他の test と分けない)。

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Counting;

/// 1 回の確保の最大 (byte)
static MAX_ONE: AtomicUsize = AtomicUsize::new(0);
/// 今の heap (byte)
static LIVE: AtomicUsize = AtomicUsize::new(0);
/// heap の峰 (byte)
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grew(size: usize) {
    MAX_ONE.fetch_max(size, Ordering::Relaxed);
    let now = LIVE.fetch_add(size, Ordering::Relaxed) + size;
    PEAK.fetch_max(now, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        grew(l.size());
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        grew(l.size());
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size(), Ordering::Relaxed);
        unsafe { System.dealloc(p, l) };
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        LIVE.fetch_sub(l.size(), Ordering::Relaxed);
        grew(new);
        unsafe { System.realloc(p, l, new) }
    }
}

#[global_allocator]
static A: Counting = Counting;

use enchudb_schema::{Database, GrowableOptions};

/// (1 回の確保の最大、 heap の峰 − 始めた時の heap) を測り直す。
fn reset() -> usize {
    MAX_ONE.store(0, Ordering::Relaxed);
    let base = LIVE.load(Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
    base
}

fn measured(base: usize) -> (usize, usize) {
    (MAX_ONE.load(Ordering::Relaxed), PEAK.load(Ordering::Relaxed).saturating_sub(base))
}

/// 1 回の確保・heap の峰の上限。 予約に比例する確保は 100 万でも 256 MB あった
const LIMIT: usize = 16 << 20;

fn create_then_open(max_entities: u32) -> ((usize, usize), (usize, usize)) {
    let path = format!(
        "/tmp/enchudb-issue1077-{max_entities}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
    );
    let base = reset();
    {
        let opts = GrowableOptions { max_entities, vocab_reclaim: true, ..Default::default() };
        let mut b = Database::create_growable_with(&path, opts).unwrap();
        b.table("t").tag("k").primary_key("k").build().unwrap();
        let db = b.finish_with_oplog(64 << 20).unwrap();
        db.get_table("t").unwrap().insert().set("k", "x").commit().unwrap();
    }
    let create = measured(base);
    let base = reset();
    {
        let db = Database::open_with_oplog(&path, 64 << 20).unwrap();
        // 開いた DB で回収が働いている (書き換えて語を外し、 もう 1 行書ける)
        let t = db.get_table("t").unwrap();
        t.insert().set("k", "y").commit().unwrap();
    }
    let open = measured(base);
    let _ = std::fs::remove_dir_all(&path);
    let _ = std::fs::remove_file(&path);
    (create, open)
}

#[test]
fn a_reclaiming_db_with_a_large_reservation_opens_without_a_reservation_sized_allocation() {
    for max_entities in [1_000_000u32, 200_000_000] {
        let ((c_one, c_peak), (o_one, o_peak)) = create_then_open(max_entities);
        eprintln!(
            "max_entities {max_entities}: create max one {c_one} B / peak {c_peak} B, open max one {o_one} B / peak {o_peak} B"
        );
        for (what, v) in [("create max one", c_one), ("create peak", c_peak), ("open max one", o_one), ("open peak", o_peak)] {
            assert!(v < LIMIT, "max_entities {max_entities}: {what} = {v} B (limit {LIMIT} B)");
        }
    }
}
