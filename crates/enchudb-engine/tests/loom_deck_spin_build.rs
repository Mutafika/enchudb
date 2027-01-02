//! loom model — `deck_spin` の 「組む・畳む」 と並んだ書き手。 約束を 1 つずつ外した対照 (`should_panic`) が、
//! この model で窓が見えることの確かめ。
//!
//! 1. 会社に入って来る行: 書き手は 「円柱に足す (値の鍵の下) → 会社の bit を見る」、 組む側は 「bit を立てる → 値の鍵を 1 度取って放す →
//!    円柱を写す」。 どちらかが必ず相手を見る。 鍵を取らないと両方が見落とす (store と load の入れ替わり、 実行ではまず出ない)
//! 2. 居る行の key: 組む側は行の lock の下で 「bit を立てて key を写す」。 lock なしだと、 bit を見ずに書いた新しい key を写し損なう
//! 3. 出て行った行: 畳む側はその行の bit に触らない。 下ろして立て直すと、 その間の書き込みが今居る会社の控えから漏れる
//! 4. 書き終えた書き込みは、 その後に始めた読みに必ず見える。 控えを受け取る側は 「版を奇数に → 控えの数を 0 に」 の順。 逆だと、 控えが
//!    空で版も変わらないまま、 まだ当てていない木を読む
//! 5. 少しずつ組む: 写した行を木に入れてから、 溜まった控えを当てる。 逆だと、 写した後に書き換わった行の古い key が後から入る
//! 6. 控えを当ててから読む道: 木の鍵を取った後に、 畳まれていないかを見直す。 見直さないと、 控えごと捨てられた古い木を読む
//! 7. もう木を持つデッキに 2 本目を足す (行の bit は立っている): 書き手に 2 本目の分も控えさせてから写す。 逆だと、 写した後・頼む前の
//!    書き込みが 2 本目から漏れる
//! 8. 印を見た後に畳まれて組み直し始めたデッキへ key の書き込みを控えたら、 印も立てる。 立てないと次の書き込みが漏れ、 控えた値が木に残る
//! 9. 木を 2 本持つデッキを畳む側は、 1 行の印を 1 度だけ下ろす。 木ごとに下ろすと、 1 度目を見て (待たずに) 次のデッキへ移った行の印を
//!    2 度目が消す
//!
//! ```sh
//! RUSTFLAGS="--cfg loom" cargo test -p enchudb-engine --test loom_deck_spin_build --release
//! ```
#![cfg(loom)]
use loom::sync::atomic::{AtomicBool, AtomicU32, Ordering, fence};
use loom::sync::{Arc, Mutex};
use loom::thread;

/// 会社の控え (None = 木が無い)。
type Log = Mutex<Option<Vec<u32>>>;

fn coming_in(barrier: bool) {
    loom::model(move || {
        struct S {
            row: Mutex<()>,
            value: Mutex<()>,
            bucket: AtomicBool,
            seen: AtomicBool,
            deck: Log,
        }
        let s = Arc::new(S { row: Mutex::new(()), value: Mutex::new(()), bucket: AtomicBool::new(false), seen: AtomicBool::new(false), deck: Mutex::new(None) });
        let w = s.clone();
        let t = thread::spawn(move || {
            let _r = w.row.lock().unwrap();
            {
                let _v = w.value.lock().unwrap();
                w.bucket.store(true, Ordering::Release);
            }
            if w.seen.load(Ordering::Relaxed)
                && let Some(l) = w.deck.lock().unwrap().as_mut()
            {
                l.push(1);
            }
        });
        {
            let mut d = s.deck.lock().unwrap();
            *d = Some(vec![]);
            s.seen.store(true, Ordering::Release);
        }
        if barrier {
            drop(s.value.lock().unwrap());
        }
        let copied = s.bucket.load(Ordering::Acquire);
        t.join().unwrap();
        let logged = !s.deck.lock().unwrap().as_ref().unwrap().is_empty();
        assert!(copied || logged, "入って来た行が写しにも控えにも無い");
    });
}

#[test]
fn a_row_coming_in_is_copied_or_logged() {
    coming_in(true);
}

#[test]
#[should_panic(expected = "写しにも控えにも無い")]
fn without_the_value_lock_both_sides_miss() {
    coming_in(false);
}

fn key_write(hold: bool) {
    loom::model(move || {
        struct S {
            row: Mutex<()>,
            on: AtomicBool,
            key: AtomicU32,
            deck: Log,
        }
        let s = Arc::new(S { row: Mutex::new(()), on: AtomicBool::new(false), key: AtomicU32::new(1), deck: Mutex::new(Some(vec![])) });
        let w = s.clone();
        let t = thread::spawn(move || {
            let _r = w.row.lock().unwrap();
            let on = w.on.load(Ordering::Relaxed);
            w.key.store(2, Ordering::Release);
            if on {
                w.deck.lock().unwrap().as_mut().unwrap().push(2);
            }
        });
        let mut k = {
            let _r = hold.then(|| s.row.lock().unwrap());
            s.on.store(true, Ordering::Relaxed);
            s.key.load(Ordering::Acquire)
        };
        t.join().unwrap();
        // 控えを当てる
        k = s.deck.lock().unwrap().as_ref().unwrap().last().copied().unwrap_or(k);
        assert_eq!(k, 2, "新しい key が木に無い");
    });
}

#[test]
fn a_key_write_is_copied_or_logged() {
    key_write(true);
}

#[test]
#[should_panic(expected = "新しい key が木に無い")]
fn copying_without_the_row_lock_loses_a_key() {
    key_write(false);
}

fn leaving(clear_then_set: bool) {
    loom::model(move || {
        struct S {
            on: AtomicBool,
            a: Log,
            b: Log,
        }
        // 行は a (木あり) に居る。 b にも木がある
        let s = Arc::new(S { on: AtomicBool::new(true), a: Mutex::new(Some(vec![])), b: Mutex::new(Some(vec![])) });
        let w = s.clone();
        let t = thread::spawn(move || {
            // 同じ行の書き込み 2 回 (行の lock で並ぶので 1 本の thread に置く): a → b、 その後 key
            if let Some(l) = w.a.lock().unwrap().as_mut() {
                l.push(0);
            }
            {
                let mut b = w.b.lock().unwrap();
                w.on.store(true, Ordering::Relaxed);
                b.as_mut().unwrap().push(1);
            }
            if w.on.load(Ordering::Relaxed) {
                w.b.lock().unwrap().as_mut().unwrap().push(2);
            }
        });
        {
            let mut a = s.a.lock().unwrap();
            let left = !a.as_ref().unwrap().is_empty();
            if !left || clear_then_set {
                s.on.store(false, Ordering::Relaxed);
            }
            if left && clear_then_set {
                s.on.store(true, Ordering::Relaxed);
            }
            *a = None;
        }
        t.join().unwrap();
        assert_eq!(s.b.lock().unwrap().as_ref().unwrap().last(), Some(&2), "書き込みが今居る会社の控えに無い");
    });
}

#[test]
fn collapse_leaves_the_bit_of_a_row_that_left() {
    leaving(false);
}

#[test]
#[should_panic(expected = "今居る会社の控えに無い")]
fn clearing_and_setting_the_bit_again_loses_a_write() {
    leaving(true);
}

fn taking_over(odd_first: bool) {
    loom::model(move || {
        struct S {
            log: Mutex<Vec<u32>>,
            pending: AtomicU32,
            seq: AtomicU32,
            tree: AtomicU32,
        }
        // 書き終えた書き込み 2 が控えに在り、 木はまだ 1
        let s = Arc::new(S { log: Mutex::new(vec![2]), pending: AtomicU32::new(1), seq: AtomicU32::new(0), tree: AtomicU32::new(1) });
        let w = s.clone();
        let t = thread::spawn(move || {
            let odd = || {
                w.seq.store(1, Ordering::Relaxed);
                fence(Ordering::Release);
            };
            if odd_first {
                odd();
            }
            let got = {
                let mut l = w.log.lock().unwrap();
                w.pending.store(0, Ordering::Release);
                std::mem::take(&mut *l)
            };
            if !odd_first {
                odd();
            }
            got.into_iter().for_each(|x| w.tree.store(x, Ordering::Relaxed));
            w.seq.store(2, Ordering::Release);
        });
        let s1 = s.seq.load(Ordering::Acquire);
        if s1 % 2 == 0 && s.pending.load(Ordering::Acquire) == 0 {
            let got = s.tree.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            if s.seq.load(Ordering::Relaxed) == s1 {
                assert_eq!(got, 2, "書き終えた書き込みが見えない");
            }
        }
        t.join().unwrap();
    });
}

#[test]
fn a_finished_write_is_seen_by_later_reads() {
    taking_over(true);
}

#[test]
#[should_panic(expected = "書き終えた書き込みが見えない")]
fn emptying_the_log_before_the_odd_version_hides_a_write() {
    taking_over(false);
}

fn one_step(copy_first: bool) {
    loom::model(move || {
        struct S {
            row: Mutex<()>,
            on: AtomicBool,
            key: AtomicU32,
            log: Mutex<Vec<(u32, u32)>>,
        }
        let s = Arc::new(S { row: Mutex::new(()), on: AtomicBool::new(false), key: AtomicU32::new(1), log: Mutex::new(vec![]) });
        let w = s.clone();
        let t = thread::spawn(move || {
            let _r = w.row.lock().unwrap();
            let on = w.on.load(Ordering::Relaxed);
            w.key.store(2, Ordering::Release);
            if on {
                w.log.lock().unwrap().push((1, 2));
            }
        });
        // 木 = 在る key の集まり (本物と同じく、 前の key が在れば外し、 今の key が無ければ足す)
        let mut tree: Vec<u32> = vec![];
        let apply = |tree: &mut Vec<u32>| {
            for (o, n) in std::mem::take(&mut *s.log.lock().unwrap()) {
                tree.retain(|&x| x != o);
                if !tree.contains(&n) {
                    tree.push(n);
                }
            }
        };
        let copied = {
            let _r = s.row.lock().unwrap();
            s.on.store(true, Ordering::Relaxed);
            s.key.load(Ordering::Acquire)
        };
        if !copy_first {
            apply(&mut tree);
        }
        if !tree.contains(&copied) {
            tree.push(copied);
        }
        if copy_first {
            apply(&mut tree);
        }
        t.join().unwrap();
        apply(&mut tree);
        assert_eq!(tree, [2], "木に古い key が残った");
    });
}

#[test]
fn a_step_inserts_the_copy_before_the_log() {
    one_step(true);
}

#[test]
#[should_panic(expected = "木に古い key が残った")]
fn applying_the_log_before_the_copy_keeps_an_old_key() {
    one_step(false);
}

fn lock_then_look(again: bool) {
    loom::model(move || {
        struct S {
            tree: Mutex<u32>,
            log: Log,
            ready: AtomicBool,
            pending: AtomicU32,
        }
        // 書き終えた書き込み 2 が控えに在り、 木はまだ 1。 横で、 控えが長すぎると見た書き手がデッキを畳む
        let s = Arc::new(S { tree: Mutex::new(1), log: Mutex::new(Some(vec![2])), ready: AtomicBool::new(true), pending: AtomicU32::new(1) });
        let w = s.clone();
        let t = thread::spawn(move || {
            let _t = w.tree.lock().unwrap();
            let mut l = w.log.lock().unwrap();
            w.ready.store(false, Ordering::Relaxed);
            w.pending.store(0, Ordering::Relaxed);
            *l = None;
        });
        if s.ready.load(Ordering::Acquire) && s.pending.load(Ordering::Acquire) != 0 {
            let mut tree = s.tree.lock().unwrap();
            if !again || s.ready.load(Ordering::Relaxed) {
                if let Some(x) = s.log.lock().unwrap().as_mut().and_then(|l| l.pop()) {
                    *tree = x;
                }
                assert_eq!(*tree, 2, "畳まれた木を読んだ");
            }
        }
        t.join().unwrap();
    });
}

#[test]
fn a_collapsed_tree_is_not_read_under_its_lock() {
    lock_then_look(true);
}

#[test]
#[should_panic(expected = "畳まれた木を読んだ")]
fn not_looking_again_under_the_lock_reads_a_collapsed_tree() {
    lock_then_look(false);
}

fn second_tree(ask_first: bool) {
    loom::model(move || {
        struct S {
            row: Mutex<()>,
            key: AtomicU32,
            /// (2 本目も控えるか, 2 本目の控え)
            log: Mutex<(bool, Vec<u32>)>,
        }
        let s = Arc::new(S { row: Mutex::new(()), key: AtomicU32::new(1), log: Mutex::new((false, vec![])) });
        let w = s.clone();
        let t = thread::spawn(move || {
            let _r = w.row.lock().unwrap();
            w.key.store(2, Ordering::Release);
            let mut l = w.log.lock().unwrap();
            if l.0 {
                l.1.push(2);
            }
        });
        let ask = || s.log.lock().unwrap().0 = true;
        if ask_first {
            ask();
        }
        let copied = {
            let _r = s.row.lock().unwrap();
            s.key.load(Ordering::Acquire)
        };
        if !ask_first {
            ask();
        }
        t.join().unwrap();
        let k = s.log.lock().unwrap().1.last().copied().unwrap_or(copied);
        assert_eq!(k, 2, "書き込みが 2 本目の木に無い");
    });
}

#[test]
fn a_second_tree_is_asked_for_before_the_copy() {
    second_tree(true);
}

#[test]
#[should_panic(expected = "書き込みが 2 本目の木に無い")]
fn copying_before_asking_loses_a_write_from_the_second_tree() {
    second_tree(false);
}

fn logged_while_off(set_on: bool) {
    loom::model(move || {
        struct S {
            row: Mutex<()>,
            on: AtomicBool,
            key: AtomicU32,
            log: Mutex<Vec<(u32, u32)>>,
        }
        // 畳まれて印は下り、 組み直し始めた (行はまだ写していない)。 1 つ目の書き込みは畳まれる前に印を見ている
        let s = Arc::new(S { row: Mutex::new(()), on: AtomicBool::new(false), key: AtomicU32::new(1), log: Mutex::new(vec![]) });
        let w = s.clone();
        let t = thread::spawn(move || {
            {
                let _r = w.row.lock().unwrap();
                w.key.store(2, Ordering::Release);
                let mut l = w.log.lock().unwrap();
                if set_on {
                    w.on.store(true, Ordering::Relaxed);
                }
                l.push((1, 2));
            }
            let _r = w.row.lock().unwrap();
            let on = w.on.load(Ordering::Relaxed);
            w.key.store(3, Ordering::Release);
            if on {
                w.log.lock().unwrap().push((2, 3));
            }
        });
        let mut tree: Vec<u32> = vec![];
        let apply = |tree: &mut Vec<u32>| {
            for (o, n) in std::mem::take(&mut *s.log.lock().unwrap()) {
                tree.retain(|&x| x != o);
                if !tree.contains(&n) {
                    tree.push(n);
                }
            }
        };
        // 1 歩目 (他の行だけ) → 2 歩目でこの行を写す
        apply(&mut tree);
        let copied = {
            let _r = s.row.lock().unwrap();
            s.on.store(true, Ordering::Relaxed);
            s.key.load(Ordering::Acquire)
        };
        if !tree.contains(&copied) {
            tree.push(copied);
        }
        apply(&mut tree);
        t.join().unwrap();
        apply(&mut tree);
        assert_eq!(tree, [3], "同じ行が木に 2 つ在る");
    });
}

#[test]
fn a_logged_key_write_sets_the_bit() {
    logged_while_off(true);
}

#[test]
#[should_panic(expected = "同じ行が木に 2 つ在る")]
fn logging_a_key_write_without_the_bit_leaves_two_entries() {
    logged_while_off(false);
}

fn leaving_two_trees(once: bool) {
    loom::model(move || {
        struct S {
            on: AtomicBool,
            a: Log,
            b: Log,
        }
        let s = Arc::new(S { on: AtomicBool::new(true), a: Mutex::new(Some(vec![])), b: Mutex::new(Some(vec![])) });
        let w = s.clone();
        let t = thread::spawn(move || {
            // a → b、 その後 key (同じ行なので 1 本の thread)
            if w.on.load(Ordering::Relaxed)
                && let Some(l) = w.a.lock().unwrap().as_mut()
            {
                l.push(0);
            }
            {
                let mut b = w.b.lock().unwrap();
                w.on.store(true, Ordering::Relaxed);
                b.as_mut().unwrap().push(1);
            }
            if w.on.load(Ordering::Relaxed) {
                w.b.lock().unwrap().as_mut().unwrap().push(2);
            }
        });
        {
            let mut a = s.a.lock().unwrap();
            if a.as_ref().unwrap().is_empty() {
                s.on.store(false, Ordering::Relaxed);
                if !once {
                    s.on.store(false, Ordering::Relaxed);
                }
            }
            *a = None;
        }
        t.join().unwrap();
        assert_eq!(s.b.lock().unwrap().as_ref().unwrap().last(), Some(&2), "次のデッキの控えから漏れた");
    });
}

#[test]
fn a_collapse_clears_each_bit_once() {
    leaving_two_trees(true);
}

#[test]
#[should_panic(expected = "次のデッキの控えから漏れた")]
fn clearing_a_bit_once_per_tree_loses_a_write() {
    leaving_two_trees(false);
}
