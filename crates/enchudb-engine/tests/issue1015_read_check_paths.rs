//! #1015 (0.39): lock を取らない読みの入口 (`Engine::read_app_in`) は、 世代 0 の eid を読む前に照合せず、 読んだ後の照合 (page の印 →
//! 場所の 2 B) だけで決める。 世代 ≠ 0 の eid は今まで通り読む前にも照合する。 どちらの道でも、 前の世代の eid の読み (`get` /
//! `get_by_id` / `get_text` / `read_row` の中の読み) は None (消えた行) のまま。
//!
//! - 速い道: 印の無い page の世代 0 の eid (使い回しの無い所)
//! - 遅い道: 印のある page (同じ page の別の場所を使い回した) の世代 0 の eid と、 世代 ≠ 0 の eid
//! - 並行: 読み手が世代 0 / 世代 1 の古い eid を読み続ける横で、 書き手が行を消して場所を使い回す。 古い eid の読みは、 次の住人の値を
//!   返さない (印を立てる前に使い回しが見える並びが無い)

use enchudb_engine::engine::Engine;
use enchudb_engine::ValueType;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

fn tmp_path(tag: &str) -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir()
        .join(format!("enchudb-1015-{tag}-{}-{seq}-{nanos}", std::process::id()))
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

/// 場所の bit 24 (既定の小さい DB)。
fn slot(eid: u64) -> u32 {
    (eid as u32) & ((1 << 24) - 1)
}

fn generation(eid: u64) -> u32 {
    (eid as u32) >> 24
}

/// 表 `notes` (枠 `cap`、 Number `n` と Tag `tag`) と、 v15 に移すための表 `full` (枠 1)。 `full` で 1 回使い回して v15 にする
/// (`notes` の page には印が立たない)。
fn create_v15(path: &str, cap: u32) -> Arc<Engine> {
    let mut eng = Engine::create_with_capacity(path, 1 << 20).unwrap();
    eng.define_table("full", 1).unwrap();
    eng.define_himo_in("full", "x", ValueType::Number, 0).unwrap();
    // `full` の場所と `notes` の場所を別の page (2^13 場所) に置く
    eng.define_table("pad", 3 * 8192).unwrap();
    eng.define_table("notes", cap).unwrap();
    eng.define_himo_in("notes", "n", ValueType::Number, 0).unwrap();
    eng.define_himo_in("notes", "tag", ValueType::Tag, 0).unwrap();
    let eng = Engine::concurrentize(eng);
    let a = eng.entity_in("full").unwrap();
    eng.tie_to(a, "full.x", 1u32);
    eng.delete(a);
    let b = eng.entity_in("full").unwrap();
    assert_ne!(a, b);
    assert_ne!(eng.slot_bits(), 0, "前提: v15 に移った");
    eng
}

fn add_row(eng: &Engine, v: u32) -> u64 {
    let e = eng.entity_in("notes").unwrap();
    eng.tie_to(e, "notes.n", v);
    eng.tie_text_to(e, "notes.tag", &format!("t{v}"));
    e
}

/// 古い eid のどの読みも None (消えた行)。
fn misses(eng: &Engine, old: u64) {
    let hid = eng.himo_id("notes.n").unwrap() as u16;
    assert_eq!(eng.get(old, "notes.n"), None, "古い eid の get が値を返した");
    assert_eq!(eng.get_by_id(old, hid), None, "古い eid の get_by_id が値を返した");
    assert_eq!(eng.get_text(old, "notes.tag"), None, "古い eid の get_text が値を返した");
    assert_eq!(eng.read_row(old, || eng.get_by_id(old, hid)), None, "古い eid の read_row の中の読みが値を返した");
    assert!(!eng.is_live(old));
}

fn hits(eng: &Engine, e: u64, v: u32) {
    let hid = eng.himo_id("notes.n").unwrap() as u16;
    assert_eq!(eng.get(e, "notes.n"), Some(v as u64));
    assert_eq!(eng.get_by_id(e, hid), Some(v as u64));
    assert_eq!(eng.get_text(e, "notes.tag"), Some(format!("t{v}").as_bytes()));
    assert_eq!(eng.read_row(e, || eng.get_by_id(e, hid)), Some(v as u64));
}

/// 速い道 (印の無い page の世代 0 の eid): 読める。 その行を消すと None、 場所を使い回した後も None。
#[test]
fn a_generation_zero_eid_on_an_unmarked_page_reads_and_then_misses_after_delete_and_reuse() {
    let path = tmp_path("fast");
    let _c = Cleanup(path.clone());
    let eng = create_v15(&path, 4);
    let rows: Vec<u64> = (0..4).map(|i| add_row(&eng, 10 + i)).collect();
    for (i, &e) in rows.iter().enumerate() {
        assert_eq!(generation(e), 0);
        assert!(!eng.generation_page_marked(e), "前提: notes の page に印は無い");
        hits(&eng, e, 10 + i as u32);
    }
    let old = rows[1];
    eng.delete(old);
    assert!(eng.generation_page_marked(old), "消す道が page の印を立てる");
    misses(&eng, old);
    let new = add_row(&eng, 99);
    assert_eq!(slot(new), slot(old), "前提: 満杯の表は消えた場所を使い回す");
    assert_eq!(generation(new), 1);
    misses(&eng, old);
    hits(&eng, new, 99);
    // 同じ page の他の世代 0 の eid (印のある page = 遅い道) も今まで通り読める
    hits(&eng, rows[0], 10);
    hits(&eng, rows[3], 13);
}

/// 遅い道: 印のある page の世代 0 の eid と、 世代 ≠ 0 の eid。 どちらも消して使い回すと None。
#[test]
fn eids_on_a_marked_page_miss_after_delete_and_reuse() {
    let path = tmp_path("slow");
    let _c = Cleanup(path.clone());
    let eng = create_v15(&path, 4);
    let rows: Vec<u64> = (0..4).map(|i| add_row(&eng, 20 + i)).collect();
    // rows[0] の場所を使い回して page に印を立てる
    eng.delete(rows[0]);
    let g1 = add_row(&eng, 30);
    assert_eq!(generation(g1), 1);
    assert!(eng.generation_page_marked(rows[2]), "前提: 同じ page に印がある");
    // 世代 0 の eid (印のある page) を消して使い回す
    let old0 = rows[2];
    hits(&eng, old0, 22);
    eng.delete(old0);
    misses(&eng, old0);
    let n0 = add_row(&eng, 31);
    assert_eq!(slot(n0), slot(old0));
    misses(&eng, old0);
    hits(&eng, n0, 31);
    // 世代 1 の eid を消して使い回す (世代 2)
    hits(&eng, g1, 30);
    eng.delete(g1);
    misses(&eng, g1);
    let g2 = add_row(&eng, 32);
    assert_eq!((slot(g2), generation(g2)), (slot(g1), 2));
    misses(&eng, g1);
    misses(&eng, rows[0]);
    hits(&eng, g2, 32);
}

/// 並行: 読み手は古い eid (世代 0 = 速い道で始まる / 世代 1) を読み続け、 書き手はその行を消して場所を使い回し、 次の住人に別の値を
/// 書く。 古い eid の読みは、 消える前の値か None だけを返す (次の住人の値を返さない)。 新しい eid の読みは、 前の住人の値を返さない。
#[test]
fn concurrent_delete_and_reuse_never_hands_the_next_residents_value_to_an_old_eid() {
    const ROUNDS: u32 = 300;
    for round in 0..ROUNDS {
        let path = tmp_path("stress");
        let _c = Cleanup(path.clone());
        let eng = create_v15(&path, 2);
        let hid = eng.himo_id("notes.n").unwrap() as u16;
        // 前の住人の値は 1、 次の住人の値は 2 (世代 0 の場所) / 3 (世代 1 の場所)
        let a = add_row(&eng, 1);
        let b = add_row(&eng, 1);
        if round % 2 == 1 {
            // b の場所を 1 回使い回して世代 1 にし、 a の page にも印を立てる (遅い道)
            eng.delete(b);
            let b1 = add_row(&eng, 1);
            assert_eq!(generation(b1), 1);
            run_round(&eng, hid, b1, 3);
        } else {
            assert!(!eng.generation_page_marked(a), "前提: 印の無い page (速い道)");
            run_round(&eng, hid, a, 2);
        }
    }
}

fn run_round(eng: &Arc<Engine>, hid: u16, old: u64, next_value: u32) {
    let stop = Arc::new(AtomicBool::new(false));
    let handed = Arc::new(AtomicU64::new(0));
    let readers: Vec<_> = (0..2)
        .map(|_| {
            let (eng, stop, handed) = (eng.clone(), stop.clone(), handed.clone());
            std::thread::spawn(move || {
                let mut n = 0u64;
                while !stop.load(Ordering::Relaxed) || n < 2000 {
                    let got = eng.get_by_id(old, hid);
                    assert!(got.is_none() || got == Some(1), "古い eid の読みが次の住人の値 {got:?} を返した");
                    let got = eng.get(old, "notes.n");
                    assert!(got.is_none() || got == Some(1), "古い eid の get が次の住人の値 {got:?} を返した");
                    let new = handed.load(Ordering::Relaxed);
                    if new != 0 {
                        let got = eng.get_by_id(new, hid);
                        assert!(got != Some(1), "新しい eid の読みが前の住人の値を返した");
                    }
                    n += 1;
                }
            })
        })
        .collect();
    eng.delete(old);
    let new = eng.entity_in("notes").unwrap();
    assert_eq!(slot(new), slot(old));
    eng.tie_to_by_id(new, hid, next_value);
    handed.store(new, Ordering::Relaxed);
    std::thread::yield_now();
    stop.store(true, Ordering::Relaxed);
    for r in readers {
        r.join().unwrap();
    }
    assert_eq!(eng.get_by_id(old, hid), None);
    assert_eq!(eng.get_by_id(new, hid), Some(next_value as u64));
}
