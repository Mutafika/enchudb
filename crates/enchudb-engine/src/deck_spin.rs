//! 自動の並び: 「列 `via` の値が v の行」 (デッキ: 会社 c の社員、 人 u の投稿、 東京の住人 …) を、 別の列 (年齢、 時刻、 状態 …) の順に並べた
//! 小さな木を、 **読まれたデッキだけ** が持つ。 宣言は無い。 どの列のどのデッキを、 どの列の順に並べるかは、 読みが無駄に見た行の数で決まる
//! ([`SpinReg::charge`])。 列から作り直せるメモリ上のキャッシュで、 保存しない。 宣言する索引 ([`crate::order_index`]) との違い:
//!
//! - 目盛りも列の組も宣言しない。 読まれていないデッキは何も持たない。 書き手は行ごとの 1 bit ([`Decks::is_on`]) か、 値の印
//!   ([`Decks::maybe`]) を見て抜ける。 誰も並べていない列は load 2 回
//! - 葉が並びの値を持つので、 読み手は列を読まない。 範囲・件数・等値どうしの AND が同じ木で答えられる
//! - 組むのは少しずつ: 読みのたびに 1 / `steps` ずつ進める (大きなデッキでも 1 回の読みを長く止めない)
//! - 木の大きさの合計に上限があり、 越えたらしばらく読まれていないデッキから捨てる
//!
//! ## 形
//!
//! デッキ 1 つ ([`Deck`]) が、 並びの列ごとの木を 0〜[`MAX_TREES`] 本持つ。 書き手の控え ([`Log`])・行の印・版はデッキに 1 つ: 並べ方が
//! 何本あっても、 関係ない行の書き手が見るのは列 `via` ごとに 1 bit、 デッキを移る行の書き手が取る鍵は出る側と入る側の 2 回だけ。
//!
//! ## 約束
//!
//! - 書き手は木を動かさない。 列を書く **前** のその列の値を控えておき、 書いた後にデッキの控えに (行, 木, 前の値 → 今の値) を足すだけ
//!   (行の lock と控えの鍵の下。 同じ行の控えは書いた順に並ぶ)。 1 回の書き込みで変わる列は 1 つなので、 他の列は書いた後に読んでよい
//! - 木を動かすのは読み手: 読む前に控えが在れば、 木の鍵を取って控えを丸ごと受け取り (控えの鍵は入れ替える間だけ = 書き手は木の直しを
//!   待たない)、 順に当てる (前の entry が在れば外し、 今の entry が無ければ足す)。 そのまま木の鍵の下で読む (書き手が速くても 1 回で済む)。
//!   誰も読まないまま控えが (デッキの人数 × 木の数) の `keep` 倍を超えたら、 書き手がデッキごと捨てる (控えの鍵を持って木の鍵を try_lock)
//! - 鍵の順: 木 → 行 → 控え。 書き手 (行 → 控え) は木の鍵を待たない
//! - 木を 1 本組む: デッキを置いて値の印を立てる → 控えの鍵の下で、 その木の分も控えるように印を立てる ([`Log::trees`]) → via のその値の鍵を
//!   1 度取って放す (ここまでに円柱に足された行は円柱の写しに見え、 後で足す書き手にはデッキが見える) → 円柱の行を 1 行ずつ **行の lock
//!   の下で** 写して行の bit を立てる (並びの列の書き手は、 前なら列に新しい値があり、 後なら行の bit が見えて控えに足す) → 木に足す →
//!   **その後で** 控えを当てる (先に当てると、 写した時の古い値が後から入る)。 全部写したら見せる。 書き手全体は止めない
//! - 控えが空なら、 鍵なしで版 (seqlock) の前後で比べて読む。 控えを受け取る側は 「版を奇数に → 控えの数を 0 に」 の順なので、 受け取った
//!   後・当てる前の木を読んだ読み手は版で気付く。 揃わなければ None (呼び手は今までの道で読む)。 木はその場で書き換える (全部 atomic)。
//!   外した根・葉・デッキは epoch で捨てる
//! - 「組む・畳む」 と書き手の並びは `tests/loom_deck_spin_build.rs`

use crate::lockfree_cylinder::hook;
use crate::order_index::{FAN, Radix};
use crate::paged::{PagedCounters, zeroed_counters};
use crossbeam_epoch::{self as epoch, Guard};
// Linux の Miri は parking_lot の待ちの呼び方を UB と判定する (`order_index` と同じ)
#[cfg(miri)]
use crate::order_index::Mutex;
#[cfg(not(miri))]
use parking_lot::Mutex;
use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::collections::VecDeque;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, Ordering, fence};

const READ_TRIES: usize = 8;
/// 控え 1 件を当てる値段 (列で確かめる行の数に直して)。
const APPLY_ROWS: u64 = 8;
const SPIN_LIMIT: usize = 1 << 12;
/// デッキ 1 つが持てる木の数 (列 1 つの中を並べる列の数)。
pub(crate) const MAX_TREES: usize = 8;
/// 1 つの列の書き手が見る物の数の上限。
const MAX_WATCH: usize = 16;
/// 値の印の数。
const SEEN: usize = 1 << 14;
/// 払った分の置き場の数。
const PAID: usize = 1 << 14;
/// 控えの 「無し」 (列の最大値は空の印なので、 どの値とも重ならない)。
const NONE: u64 = u64::MAX;
/// これより少ない行しか見ない読みは払わない。
pub const MIN_ROWS: usize = if cfg!(feature = "spin-eager") { 1 } else { 64 };

/// つまみ (製品は既定のまま。 試験が小さくする)。
#[derive(Clone, Copy, Debug)]
pub struct Knobs {
    /// 無駄に見た行の合計が デッキの人数 × これ に届いたら組む。
    pub build_reads: u32,
    /// これより小さいデッキは組まない。
    pub min_deck: u32,
    /// 葉 1 枚に入れる行の数 (葉の大きさまで)。
    pub leaf: u32,
    /// 読まれないまま控えが デッキの人数 × 木の数 × これ を超えたら畳む。
    pub keep: u32,
    /// 組むのを何回の読みに分けるか (大きなデッキだけ)。
    pub steps: u32,
    /// 1 回に写す行の数の下限。
    pub step_min: u32,
    /// 木の合計の上限 (byte)。 0 なら何も組まない。
    pub limit: u64,
}

impl Default for Knobs {
    /// `spin-eager` (試験用の feature) は、 ほぼ毎回の読みで組む: 全部の試験が木を通るようにする。
    fn default() -> Self {
        if cfg!(feature = "spin-eager") {
            Knobs { build_reads: 1, min_deck: 1, leaf: 4, keep: 1, steps: 2, step_min: 4, limit: 1 << 30 }
        } else {
            Knobs { build_reads: 16, min_deck: 128, leaf: 63, keep: 1, steps: 32, step_min: 1024, limit: 64 << 20 }
        }
    }
}

/// 数え口 (試験と測り用、 読みの速い道では数えない)。
#[derive(Default, Debug)]
pub struct Counters {
    pub builds: AtomicU64,
    pub steps: AtomicU64,
    pub splits: AtomicU64,
    pub collapses: AtomicU64,
    pub evicts: AtomicU64,
    pub refused: AtomicU64,
    pub applies: AtomicU64,
    pub applied: AtomicU64,
    pub retries: AtomicU64,
    pub gave_up: AtomicU64,
}

/// 木に置く物 = (key, 行) の昇順。 32 bit の key は 8 B に詰め、 64 bit の key は 12 B。
pub(crate) trait Ent: Copy + Ord + Send + Sync + 'static {
    const CAP: usize;
    const MAX_KEY: u64;
    type Cells: Send + Sync;
    type Cell: Send + Sync;
    fn new(k: u64, e: u32) -> Self;
    fn row(self) -> u32;
    fn zeroed() -> Self::Cells;
    fn get(c: &Self::Cells, i: usize) -> Self;
    fn set(c: &Self::Cells, i: usize, x: Self);
    fn load(c: &Self::Cell) -> Self;
    fn store(c: &Self::Cell, x: Self);
}

impl Ent for u64 {
    const CAP: usize = 63;
    const MAX_KEY: u64 = u32::MAX as u64 - 1;
    type Cells = [AtomicU64; 63];
    type Cell = AtomicU64;
    #[inline]
    fn new(k: u64, e: u32) -> u64 {
        k << 32 | u64::from(e)
    }
    #[inline]
    fn row(self) -> u32 {
        self as u32
    }
    fn zeroed() -> Self::Cells {
        [const { AtomicU64::new(0) }; 63]
    }
    #[inline]
    fn get(c: &Self::Cells, i: usize) -> u64 {
        c[i].load(Ordering::Relaxed)
    }
    #[inline]
    fn set(c: &Self::Cells, i: usize, x: u64) {
        c[i].store(x, Ordering::Relaxed);
    }
    #[inline]
    fn load(c: &AtomicU64) -> u64 {
        c.load(Ordering::Relaxed)
    }
    #[inline]
    fn store(c: &AtomicU64, x: u64) {
        c.store(x, Ordering::Relaxed);
    }
}

/// 64 bit の key (時刻など)。 (key, 行) の順。
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Wide(u64, u32);

impl Ent for Wide {
    const CAP: usize = 41;
    const MAX_KEY: u64 = u64::MAX - 1;
    type Cells = ([AtomicU64; 41], [AtomicU32; 41]);
    type Cell = (AtomicU64, AtomicU32);
    #[inline]
    fn new(k: u64, e: u32) -> Wide {
        Wide(k, e)
    }
    #[inline]
    fn row(self) -> u32 {
        self.1
    }
    fn zeroed() -> Self::Cells {
        ([const { AtomicU64::new(0) }; 41], [const { AtomicU32::new(0) }; 41])
    }
    #[inline]
    fn get(c: &Self::Cells, i: usize) -> Wide {
        Wide(c.0[i].load(Ordering::Relaxed), c.1[i].load(Ordering::Relaxed))
    }
    #[inline]
    fn set(c: &Self::Cells, i: usize, x: Wide) {
        c.0[i].store(x.0, Ordering::Relaxed);
        c.1[i].store(x.1, Ordering::Relaxed);
    }
    #[inline]
    fn load(c: &Self::Cell) -> Wide {
        Wide(c.0.load(Ordering::Relaxed), c.1.load(Ordering::Relaxed))
    }
    #[inline]
    fn store(c: &Self::Cell, x: Wide) {
        c.0.store(x.0, Ordering::Relaxed);
        c.1.store(x.1, Ordering::Relaxed);
    }
}

#[repr(C, align(64))]
struct Leaf<E: Ent> {
    n: AtomicU32,
    rows: E::Cells,
}

impl<E: Ent> Leaf<E> {
    fn alloc() -> *mut Self {
        Box::into_raw(Box::new(Leaf { n: AtomicU32::new(0), rows: E::zeroed() }))
    }

    #[inline]
    fn len(&self) -> usize {
        (self.n.load(Ordering::Relaxed) as usize).min(E::CAP)
    }

    #[inline]
    fn get(&self, i: usize) -> E {
        E::get(&self.rows, i)
    }

    #[inline]
    fn set(&self, i: usize, c: E) {
        E::set(&self.rows, i, c);
    }

    /// `c` 以上の最初の位置。
    #[inline]
    fn lower(&self, c: E) -> usize {
        let (mut a, mut b) = (0, self.len());
        while a < b {
            let m = (a + b) / 2;
            if self.get(m) < c { a = m + 1 } else { b = m }
        }
        a
    }
}

struct Slot<E: Ent> {
    lo: E::Cell,
    leaf: AtomicPtr<Leaf<E>>,
}

/// 木の根: 頭のすぐ後ろに `cap` 個の [`Slot`] が続く (1 回の確保、 飛ぶ回数を減らす)。 `slots[i]` = `lo[i]` 以上 `lo[i+1]` 未満。
#[repr(C, align(64))]
struct Root<E: Ent> {
    cap: u32,
    n: AtomicU32,
    _own: std::marker::PhantomData<E>,
}

impl<E: Ent> Root<E> {
    fn layout(cap: usize) -> (Layout, usize) {
        let (l, at) = Layout::new::<Self>().extend(Layout::array::<Slot<E>>(cap).unwrap()).unwrap();
        (l.pad_to_align(), at)
    }

    /// 空の葉 1 枚の根。
    fn alloc(cap: usize) -> *mut Self {
        let (l, _) = Self::layout(cap);
        // SAFETY: 大きさは 0 でない。 全部 0 は Slot (0 と null) と Root の正しい中身
        unsafe {
            let p = alloc_zeroed(l) as *mut Self;
            if p.is_null() {
                handle_alloc_error(l);
            }
            (*p).cap = cap as u32;
            p
        }
    }

    /// SAFETY: `p` は `alloc` した生きている根 (`'a` の間)。
    #[inline]
    unsafe fn slots<'a>(p: *const Self) -> &'a [Slot<E>] {
        // SAFETY: 呼び手の約束。 `alloc` が頭の後ろに cap 個置いた
        unsafe { std::slice::from_raw_parts((p as *const u8).add(Self::layout((*p).cap as usize).1) as *const Slot<E>, (*p).cap as usize) }
    }

    /// SAFETY: 誰も使っていないこと。 `leaves` なら葉も捨てる。
    unsafe fn free(p: *mut Self, leaves: bool) {
        // SAFETY: 呼び手の約束
        unsafe {
            if leaves {
                for s in &Self::slots(p)[..(*p).n.load(Ordering::Relaxed) as usize] {
                    drop(Box::from_raw(s.leaf.load(Ordering::Relaxed)));
                }
            }
            dealloc(p as *mut u8, Self::layout((*p).cap as usize).0);
        }
    }

    /// 使っている slot (**木の鍵の下か、 後で版を比べる読み手**)。
    #[inline]
    fn used<'a>(p: *const Self) -> &'a [Slot<E>] {
        // SAFETY: 呼び手が鍵か epoch で根を生かしている
        unsafe { &Self::slots(p)[..((*p).n.load(Ordering::Acquire) as usize).min((*p).cap as usize)] }
    }

    #[inline]
    fn locate(s: &[Slot<E>], c: E) -> usize {
        s.partition_point(|x| E::load(&x.lo) <= c).saturating_sub(1)
    }

    /// SAFETY の約束は [`used`](Self::used) と同じ (根に在った葉は、 外された後も epoch が過ぎるまで捨てられない)。
    #[inline]
    fn leaf(s: &Slot<E>) -> &Leaf<E> {
        // SAFETY: 上の約束
        unsafe { &*s.leaf.load(Ordering::Acquire) }
    }

    /// `a..=b` の行を足す。
    fn scan(p: *const Self, a: E, b: E, out: &mut Vec<u32>) {
        let s = Self::used(p);
        let first = Self::locate(s, a);
        for (i, x) in s[first..].iter().enumerate() {
            if i > 0 && E::load(&x.lo) > b {
                break;
            }
            let l = Self::leaf(x);
            let n = l.len();
            out.reserve(n);
            // SAFETY: n 個ぶん確保した。 書いた所までを長さにする
            unsafe {
                let mut w = out.len();
                let to = out.as_mut_ptr();
                for j in 0..n {
                    let c = l.get(j);
                    *to.add(w) = c.row();
                    w += usize::from((a <= c) & (c <= b));
                }
                out.set_len(w);
            }
        }
    }

    /// `a..=b` の件数。
    fn count(p: *const Self, a: E, b: E) -> usize {
        let s = Self::used(p);
        let (i, j) = (Self::locate(s, a), Self::locate(s, b));
        // b の行の番号は u32::MAX = 居ない行なので、 b より小さい物だけを数えればよい
        let upto = |l: &Leaf<E>| l.lower(b);
        if s.is_empty() || j < i {
            return 0;
        }
        let (x, y) = (Self::leaf(&s[i]), Self::leaf(&s[j]));
        if i == j {
            return upto(x).saturating_sub(x.lower(a));
        }
        (x.len() - x.lower(a).min(x.len())) + s[i + 1..j].iter().map(|q| Self::leaf(q).len()).sum::<usize>() + upto(y)
    }

    /// `c` の入る葉 (**木の鍵の下**)。
    #[inline]
    fn leaf_of<'a>(at: &AtomicPtr<Self>, c: E) -> (&'a [Slot<E>], usize, &'a Leaf<E>) {
        let s = Self::used(at.load(Ordering::Relaxed));
        let i = Self::locate(s, c);
        (s, i, Self::leaf(&s[i]))
    }

    /// 同じ葉の中で `o` を `c` に置き直す (間を 1 つずらすだけ)。 葉が違う / `o` が無い / `c` がもう在るなら何もせず false。
    fn shift(at: &AtomicPtr<Self>, o: E, c: E) -> bool {
        let (s, i, l) = Self::leaf_of(at, o);
        if c < E::load(&s[i].lo) || s.get(i + 1).is_some_and(|x| c >= E::load(&x.lo)) {
            return false;
        }
        let (n, p, q) = (l.len(), l.lower(o), l.lower(c));
        if p >= n || l.get(p) != o || (q < n && l.get(q) == c) {
            return false;
        }
        if q > p {
            (p..q - 1).for_each(|j| l.set(j, l.get(j + 1)));
            l.set(q - 1, c);
        } else {
            (q..p).rev().for_each(|j| l.set(j + 1, l.get(j)));
            l.set(q, c);
        }
        true
    }

    /// 在れば外す (**木の鍵の下、 読み手が居るなら版が奇数の間**)。 空になった葉は捨てる。
    fn remove(reg: &SpinReg, at: &AtomicPtr<Self>, c: E, guard: &Guard) {
        let (s, i, l) = Self::leaf_of(at, c);
        let (n, p) = (l.len(), l.lower(c));
        if p >= n || l.get(p) != c {
            return;
        }
        (p..n - 1).for_each(|j| l.set(j, l.get(j + 1)));
        l.n.store(n as u32 - 1, Ordering::Relaxed);
        if n == 1 && s.len() > 1 {
            let dead = s[i].leaf.load(Ordering::Relaxed);
            for j in i..s.len() - 1 {
                E::store(&s[j].lo, E::load(&s[j + 1].lo));
                s[j].leaf.store(s[j + 1].leaf.load(Ordering::Relaxed), Ordering::Release);
            }
            E::store(&s[0].lo, E::new(0, 0));
            // SAFETY: 鍵の下
            unsafe { &*at.load(Ordering::Relaxed) }.n.store(s.len() as u32 - 1, Ordering::Release);
            reg.bytes.fetch_sub(std::mem::size_of::<Leaf<E>>() as u64, Ordering::Relaxed);
            // SAFETY: 根から外した。 読み手は guard の間だけ使う
            unsafe { guard.defer_unchecked(move || drop(Box::from_raw(dead))) };
        }
    }

    /// 無ければ足す (**木の鍵の下、 読み手が居るなら版が奇数の間**)。 あふれた葉は割る。
    fn insert(reg: &SpinReg, at: &AtomicPtr<Self>, c: E, guard: &Guard) {
        let (s, i, mut l) = Self::leaf_of(at, c);
        let (mut n, mut p) = (l.len(), l.lower(c));
        if p < n && l.get(p) == c {
            return;
        }
        if n == (reg.knobs.leaf as usize).min(E::CAP) {
            // 順に足している時 (時刻の列) は後ろの 1/4 だけ、 普段は半分を新しい葉へ
            let keep = if p == n && i + 1 == s.len() { n - (n / 4).max(1) } else { n / 2 };
            let r = Leaf::<E>::alloc();
            // SAFETY: まだ誰も見ていない
            let rl = unsafe { &*r };
            (keep..n).for_each(|j| rl.set(j - keep, l.get(j)));
            rl.n.store((n - keep) as u32, Ordering::Relaxed);
            let mid = rl.get(0);
            Self::add_slot(reg, at, i + 1, mid, r, guard);
            l.n.store(keep as u32, Ordering::Relaxed);
            reg.n.splits.fetch_add(1, Ordering::Relaxed);
            (_, _, l) = Self::leaf_of(at, c);
            (n, p) = (l.len(), l.lower(c));
        }
        (p..n).rev().for_each(|j| l.set(j + 1, l.get(j)));
        l.set(p, c);
        l.n.store(n as u32 + 1, Ordering::Relaxed);
    }

    /// 根の `i` 番に葉を足す (**木の鍵の下**)。 根が一杯なら倍の根に写す。
    fn add_slot(reg: &SpinReg, at: &AtomicPtr<Self>, i: usize, lo: E, leaf: *mut Leaf<E>, guard: &Guard) {
        let p = at.load(Ordering::Relaxed);
        // SAFETY: 鍵の下
        let (r, s) = unsafe { (&*p, Self::slots(p)) };
        let n = r.n.load(Ordering::Relaxed) as usize;
        reg.bytes.fetch_add(std::mem::size_of::<Leaf<E>>() as u64, Ordering::Relaxed);
        let copy = |from: &Slot<E>, to: &Slot<E>| {
            E::store(&to.lo, E::load(&from.lo));
            to.leaf.store(from.leaf.load(Ordering::Relaxed), Ordering::Release);
        };
        let put = |to: &Slot<E>| {
            E::store(&to.lo, lo);
            to.leaf.store(leaf, Ordering::Release);
        };
        if n < s.len() {
            (i..n).rev().for_each(|j| copy(&s[j], &s[j + 1]));
            put(&s[i]);
            r.n.store(n as u32 + 1, Ordering::Release);
            return;
        }
        let q = Self::alloc(n * 2);
        reg.bytes.fetch_add((Self::layout(n * 2).0.size() - Self::layout(n).0.size()) as u64, Ordering::Relaxed);
        // SAFETY: まだ誰も見ていない
        let (w, t) = unsafe { (&*q, Self::slots(q)) };
        (0..i).for_each(|j| copy(&s[j], &t[j]));
        put(&t[i]);
        (i..n).for_each(|j| copy(&s[j], &t[j + 1]));
        w.n.store(n as u32 + 1, Ordering::Relaxed);
        at.store(q, Ordering::Release);
        // SAFETY: 差し替えた。 葉は新しい根が持つ
        unsafe { guard.defer_unchecked(move || Self::free(p, false)) };
    }

    /// 控え 1 件を当てる (**木の鍵の下、 版が奇数の間**): 前の entry が在れば外し、 今の entry が無ければ足す。
    fn apply(reg: &SpinReg, at: &AtomicPtr<Self>, m: &Move, guard: &Guard) {
        let ent = |k: u64| (k != NONE).then(|| E::new(k, m.row));
        let (o, c) = (ent(m.was), ent(m.now));
        if let (Some(o), Some(c)) = (o, c)
            && Self::shift(at, o, c)
        {
            return;
        }
        if let Some(o) = o {
            Self::remove(reg, at, o, guard);
        }
        if let Some(c) = c {
            Self::insert(reg, at, c, guard);
        }
    }

    /// 大きさ (byte、 **木の鍵の下**)。
    fn bytes(at: &AtomicPtr<Self>) -> u64 {
        let p = at.load(Ordering::Relaxed);
        // SAFETY: 鍵の下
        let (cap, n) = unsafe { ((*p).cap as usize, (*p).n.load(Ordering::Relaxed) as usize) };
        (Self::layout(cap).0.size() + n * std::mem::size_of::<Leaf<E>>()) as u64
    }
}

/// 書き込み 1 つが木 1 本に効く分: 行 `row` の並びの値が `was` から `now` に ([`NONE`] = デッキに居ない / 値が無い)。
#[derive(Clone, Copy)]
struct Move {
    row: u32,
    tree: u32,
    was: u64,
    now: u64,
}

/// まだ木に当てていない書き込み。
struct Log {
    /// 控える木 (bit、 組んでいる途中も)。 0 = デッキは木を持たない (置いたばかりか、 畳んだ後) ので、 書き手は足さない。
    trees: u32,
    v: Vec<Move>,
}

/// 書き手の触る側 (読み手の側と cache line を分ける)。
#[repr(align(64))]
struct Writers {
    log: Mutex<Log>,
    /// 控えの数 (読み手が鍵なしで見る)。 控えの鍵の下で書く。
    pending: AtomicU32,
}

/// 木の鍵の中身。
struct Hand {
    /// 控えと入れ替える空の置き場。
    spare: Vec<Move>,
    /// 組んでいる途中の木と、 写す行と、 写した数。
    building: Option<usize>,
    todo: Vec<u32>,
    done: usize,
}

/// デッキ 1 つ (組み始めてから畳むまで)。
#[repr(align(64))]
struct Deck {
    w: Writers,
    hand: Mutex<Hand>,
    /// 版 (奇数 = 書き換えの最中)。 木の鍵の下で書く。
    seq: AtomicU64,
    /// 全部写した (読める) 木 (bit)。 木の鍵の下で書く。
    ready: AtomicU32,
    /// 組む値段が払われて、 まだ読めない木 (bit)。
    want: AtomicU32,
    /// 64 bit の並びの木 (bit)。 木を置く前に書く。
    wide: AtomicU32,
    /// 最後に組み始めた時の人数。
    size: AtomicU32,
    /// 前に見回ってから読まれたか。
    used: AtomicBool,
    v: u32,
    /// 木の根 (`Root<u64>` か `Root<Wide>`)。
    trees: [AtomicPtr<()>; MAX_TREES],
}

/// 木 `i` の幅 (`$w`) で同じ事をする。
macro_rules! by_width {
    ($w:expr, $E:ident => $x:expr) => {
        if $w {
            type $E = Wide;
            $x
        } else {
            type $E = u64;
            $x
        }
    };
}

fn bits(mut m: u32) -> impl Iterator<Item = usize> {
    std::iter::from_fn(move || {
        let i = m.trailing_zeros();
        (m != 0).then(|| {
            m &= m - 1;
            i as usize
        })
    })
}

impl Deck {
    fn new(v: u32) -> Self {
        Deck {
            w: Writers { log: Mutex::new(Log { trees: 0, v: Vec::new() }), pending: AtomicU32::new(0) },
            hand: Mutex::new(Hand { spare: Vec::new(), building: None, todo: Vec::new(), done: 0 }),
            seq: AtomicU64::new(0),
            ready: AtomicU32::new(0),
            want: AtomicU32::new(0),
            wide: AtomicU32::new(0),
            size: AtomicU32::new(u32::MAX),
            used: AtomicBool::new(true),
            v,
            trees: [const { AtomicPtr::new(std::ptr::null_mut()) }; MAX_TREES],
        }
    }

    #[inline]
    fn is_wide(&self, i: usize) -> bool {
        self.wide.load(Ordering::Relaxed) >> i & 1 == 1
    }

    #[inline]
    fn is_ready(&self, i: usize) -> bool {
        self.ready.load(Ordering::Acquire) >> i & 1 == 1
    }

    /// 木 `i` の根の置き場。 `E` は木の幅に合わせること。
    #[inline]
    fn tree<E: Ent>(&self, i: usize) -> &AtomicPtr<Root<E>> {
        // SAFETY: AtomicPtr は指す型によらず pointer 1 つ
        unsafe { &*(&raw const self.trees[i]).cast() }
    }

    /// 置いてある木 (**木の鍵の下か排他**)。
    fn placed(&self) -> impl Iterator<Item = usize> {
        (0..MAX_TREES).filter(|&i| !self.trees[i].load(Ordering::Relaxed).is_null())
    }

    /// 木の大きさの合計 (**木の鍵の下**)。
    fn bytes(&self) -> u64 {
        self.placed().map(|i| by_width!(self.is_wide(i), E => Root::<E>::bytes(self.tree(i)))).sum::<u64>() + std::mem::size_of::<Deck>() as u64
    }
}

impl Drop for Deck {
    fn drop(&mut self) {
        for i in self.placed() {
            // SAFETY: drop は排他。 根は `start` が置いた
            by_width!(self.is_wide(i), E => unsafe { Root::<E>::free(self.tree(i).load(Ordering::Relaxed), true) });
        }
    }
}

struct Ptrs(Box<[AtomicPtr<Deck>]>);

impl Drop for Ptrs {
    fn drop(&mut self) {
        for d in self.0.iter_mut() {
            let p = *d.get_mut();
            if !p.is_null() {
                // SAFETY: drop は排他。 置いた時の Box
                drop(unsafe { Box::from_raw(p) });
            }
        }
    }
}

/// 書き換えの間だけ版を奇数にする (木の鍵の下)。
struct Odd<'a>(&'a AtomicU64);

impl<'a> Odd<'a> {
    fn begin(seq: &'a AtomicU64) -> Self {
        seq.store(seq.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
        fence(Ordering::Release);
        Odd(seq)
    }
}

impl Drop for Odd<'_> {
    fn drop(&mut self) {
        self.0.store(self.0.load(Ordering::Relaxed) + 1, Ordering::Release);
    }
}

/// engine に頼む事。
pub(crate) trait Env {
    type Held;
    /// 列 `via` の値 `v` の鍵を 1 度取って放してから、 円柱の行を返す。
    fn rows(&self, via: u16, v: u32) -> Vec<u32>;
    /// 行の lock (待たない: 読みが別の行の lock を持ったまま来ることがある)。
    fn hold(&self, e: u32) -> Option<Self::Held>;
    /// 列の今の値。
    fn get(&self, himo: u16, e: u32) -> Option<u64>;
}

/// 1 行の並びの値を、 要る時に 1 度だけ読む。
struct Keys<'a, N: Env> {
    of: &'a Decks,
    env: &'a N,
    e: u32,
    at: [Option<u64>; MAX_TREES],
}

impl<N: Env> Keys<'_, N> {
    fn get(&mut self, i: usize) -> u64 {
        *self.at[i].get_or_insert_with(|| self.env.get(self.of.key(i).0, self.e).unwrap_or(NONE))
    }
}

/// 列 `via` のデッキ全部。
pub(crate) struct Decks {
    via: u16,
    /// 木を持つデッキの数 (0 なら書き手は何も見ない)。
    live: AtomicU32,
    /// 行が木を持つデッキに居るか (並びの列の書き手の速い抜け道、 行 32 個で 1 語、 触った page だけ)。 立てるのは行の lock の下、 下ろす
    /// のはデッキの控えの鍵の下。 木を畳んだ後に余分に残りうる (次の書き込みで下りる)。
    on: PagedCounters,
    /// 値 (を丸めた番号) ごとの、 木を持つデッキの数 (via の書き手の速い抜け道)。
    seen: Box<[AtomicU32]>,
    /// 木 i の並びの列と、 64 bit か。 足すだけ。
    keys: [OnceLock<(u16, bool)>; MAX_TREES],
    at: Radix<Ptrs>,
}

#[inline]
fn seen_at(v: u32) -> usize {
    (v ^ v >> 14) as usize % SEEN
}

fn bounds<E: Ent>(lo: u64, hi: u64) -> Option<(E, E)> {
    (lo <= hi && lo <= E::MAX_KEY).then(|| (E::new(lo, 0), E::new(hi.min(E::MAX_KEY), u32::MAX)))
}

fn log_bytes(v: &Vec<Move>) -> u64 {
    (v.capacity() * std::mem::size_of::<Move>()) as u64
}

impl Decks {
    #[inline]
    fn any(&self) -> bool {
        self.live.load(Ordering::Relaxed) != 0
    }

    /// 行 `e` が木を持つデッキに居るか。 立てるのは行の lock の下なので、 行の lock を持つ書き手には途中で立たない。 **今居るデッキの木か控えに
    /// 行の entry が在りうる間は立っている** (下りていれば、 書き手は並びの値の書き込みを控えない)。
    #[inline]
    pub(crate) fn is_on(&self, e: u32) -> bool {
        self.any() && self.on.load(e as usize / 32, Ordering::Relaxed) >> (e % 32) & 1 == 1
    }

    fn set_on(&self, e: u32) {
        let w = self.on.get_or_create(e as usize / 32).expect("枠の中の行");
        if w.load(Ordering::Relaxed) >> (e % 32) & 1 == 0 {
            w.fetch_or(1 << (e % 32), Ordering::Relaxed);
        }
    }

    fn set_off(&self, e: u32) {
        if let Some(w) = self.on.peek(e as usize / 32) {
            w.fetch_and(!(1 << (e % 32)), Ordering::Relaxed);
        }
    }

    /// 値 `v` のデッキが木を持つかもしれないか。 円柱に足す時にその値の鍵を取った (組む側も印を立ててから同じ鍵を取る) ので、 組む側の
    /// 円柱の写しに自分が居ないなら、 ここで印が見える (Relaxed で足りる)。
    #[inline]
    pub(crate) fn maybe(&self, v: u32) -> bool {
        self.any() && self.seen[seen_at(v)].load(Ordering::Relaxed) != 0
    }

    fn mark(&self, v: u32) {
        self.live.fetch_add(1, Ordering::Relaxed);
        self.seen[seen_at(v)].fetch_add(1, Ordering::Release);
    }

    fn unmark(&self, v: u32) {
        self.seen[seen_at(v)].fetch_sub(1, Ordering::Relaxed);
        self.live.fetch_sub(1, Ordering::Relaxed);
    }

    fn key(&self, i: usize) -> (u16, bool) {
        *self.keys[i].get().expect("置いた木の列")
    }

    #[inline]
    pub(crate) fn tree_of(&self, key: u16) -> Option<usize> {
        self.keys.iter().map_while(|k| k.get()).position(|k| k.0 == key)
    }

    #[inline]
    fn slot(&self, v: u32) -> Option<&AtomicPtr<Deck>> {
        Some(&self.at.get(v)?.0[v as usize & (FAN - 1)])
    }

    #[inline]
    fn deck<'g>(&self, v: u32, _: &'g Guard) -> Option<&'g Deck> {
        // SAFETY: 外したデッキは epoch が過ぎるまで捨てない
        unsafe { self.slot(v)?.load(Ordering::Acquire).as_ref() }
    }

    /// 行 `e` の、 木 `i` の並びの列が `was` から `now` に変わった (**行の lock の下**、 列を書いた後。 [`is_on`](Self::is_on) の行だけ)。
    pub(crate) fn key_changed(&self, reg: &SpinReg, e: u32, i: usize, was: Option<u64>, env: &impl Env) {
        let guard = epoch::pin();
        if let Some(d) = env.get(self.via, e).and_then(|v| self.deck(v as u32, &guard)) {
            let mut log = d.w.log.lock();
            if log.trees != 0 {
                if log.trees >> i & 1 == 1 {
                    // 印を見た後に畳まれて、 組み直し始めたデッキかもしれない (印は下りている)。 控えたら印も立てる: 立てないと次の書き込みが
                    // 控えから漏れ、 いま控えた値が木に残る
                    self.set_on(e);
                    let m = Move { row: e, tree: i as u32, was: was.unwrap_or(NONE), now: env.get(self.key(i).0, e).unwrap_or(NONE) };
                    self.append(reg, d, &mut log, std::iter::once(m), &guard);
                }
                return;
            }
        }
        self.set_off(e);
    }

    /// 行 `e` が値 `was` のデッキから `now` のデッキに移った (**行の lock の下**、 列を書いた後)。 出る側の控えが先: 前のデッキを畳む側は、
    /// 出て行ったと控えに在る行の bit には触らない。
    pub(crate) fn via_changed(&self, reg: &SpinReg, e: u32, was: Option<u32>, now: Option<u32>, env: &impl Env) {
        if was == now {
            return;
        }
        let guard = epoch::pin();
        // 並びの値は鍵を取る前に読んでおく (鍵の下では、 その間に増えた木の分だけ)
        let mut keys = Keys { of: self, env, e, at: [None; MAX_TREES] };
        self.keys.iter().take_while(|k| k.get().is_some()).enumerate().for_each(|(i, _)| _ = keys.get(i));
        // bit が下りていれば、 前のデッキはこの行を持たない: まだ写していない (写す側が列を見て飛ばす) か、 畳んでいる最中でもう下ろした
        if self.is_on(e)
            && let Some(d) = was.and_then(|v| self.deck(v, &guard))
        {
            let mut log = d.w.log.lock();
            let all = bits(log.trees).map(|i| Move { row: e, tree: i as u32, was: keys.get(i), now: NONE });
            self.append(reg, d, &mut log, all, &guard);
        }
        if let Some(d) = now.filter(|&v| self.maybe(v)).and_then(|v| self.deck(v, &guard)) {
            let mut log = d.w.log.lock();
            if log.trees != 0 {
                self.set_on(e);
                let all = bits(log.trees).map(|i| Move { row: e, tree: i as u32, was: NONE, now: keys.get(i) });
                self.append(reg, d, &mut log, all, &guard);
                return;
            }
        }
        if self.is_on(e) {
            self.set_off(e);
        }
    }

    /// 控えに足す (**控えの鍵の下**)。 何も変えない分は足さない。 読まれないまま長くなったら畳む。
    #[inline]
    fn append(&self, reg: &SpinReg, d: &Deck, log: &mut Log, moves: impl Iterator<Item = Move>, guard: &Guard) {
        let cap = log.v.capacity();
        for m in moves {
            if m.was != m.now {
                log.v.push(m);
            }
        }
        if log.v.capacity() != cap {
            reg.bytes.fetch_add(((log.v.capacity() - cap) * std::mem::size_of::<Move>()) as u64, Ordering::Relaxed);
        }
        d.w.pending.store(log.v.len() as u32, Ordering::Release);
        let keep = d.size.load(Ordering::Relaxed) as usize * log.trees.count_ones() as usize * reg.knobs.keep as usize;
        // 木の鍵が取れないのは、 読み手が当てている最中 (= 読まれている) か組んでいる最中なので畳まない
        if log.v.len() > keep
            && let Some(mut h) = d.hand.try_lock()
        {
            self.collapse(reg, d, log, &mut h, guard);
            reg.n.collapses.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// 控えを受け取って木に当てる (**木の鍵の下**)。 書き手が待つのは入れ替える間だけ。
    fn catch_up(&self, reg: &SpinReg, d: &Deck, got: &mut Vec<Move>, guard: &Guard) {
        // ここで見落とした控えは次の読みが見る (順は変わらない)
        if d.w.pending.load(Ordering::Relaxed) == 0 {
            return;
        }
        let _s = Odd::begin(&d.seq);
        {
            let mut log = d.w.log.lock();
            std::mem::swap(&mut log.v, got);
            d.w.pending.store(0, Ordering::Release);
        }
        for m in got.iter() {
            let i = m.tree as usize;
            by_width!(d.is_wide(i), E => Root::<E>::apply(reg, d.tree(i), m, guard));
        }
        reg.n.applied.fetch_add(got.len() as u64, Ordering::Relaxed);
        reg.n.applies.fetch_add(1, Ordering::Relaxed);
        if got.capacity() > 256 {
            reg.bytes.fetch_sub(log_bytes(got), Ordering::Relaxed);
            *got = Vec::new();
        } else {
            got.clear();
        }
    }

    /// デッキを、 控えを当てずに捨てる (**控えの鍵と木の鍵の下、 木がある時**)。
    #[cold]
    fn collapse(&self, reg: &SpinReg, d: &Deck, log: &mut Log, h: &mut Hand, guard: &Guard) {
        let _s = Odd::begin(&d.seq);
        d.ready.store(0, Ordering::Relaxed);
        d.w.pending.store(0, Ordering::Relaxed);
        // まだこのデッキに居る行: 木に在る行と、 控えに在る行 (その行の最後の動きで決める。 出て行く行は、 値のある木の全部に 「無し」 を足すので、
        // 最後の動きが 「無し」 でない行はまだ居る)
        let mut here = crate::live::PageBits::default();
        for i in d.placed() {
            by_width!(d.is_wide(i), E => {
                for x in Root::<E>::used(d.tree(i).load(Ordering::Relaxed)) {
                    let l = Root::leaf(x);
                    (0..l.len()).for_each(|j| here.set(l.get(j).row()));
                }
            });
        }
        log.v.iter().for_each(|m| if m.now != NONE { here.set(m.row) } else { here.clear(m.row) });
        // 1 行の bit は **1 度だけ** 下ろす: 下りたのを見た書き手は、 こちらの終わりを待たずに次のデッキで立て直す。 2 度目はそれを消す。
        // 出て行った (か並びの値を外した) 行の bit には触らない: 今は木を持つ別のデッキに居るかもしれず、 一瞬でも下ろすとその間の書き込みが
        // そちらの控えから漏れる。 余分に立って残るのは無害 (その行の次の書き込みが、 デッキに木が無いのを見て下ろす)
        here.iter().for_each(|e| self.set_off(e));
        hook::at("collapse_cleared");
        reg.bytes.fetch_sub(d.bytes() + log_bytes(&log.v) + log_bytes(&h.spare), Ordering::Relaxed);
        *log = Log { trees: 0, v: Vec::new() };
        h.spare = Vec::new();
        // 外すのは bit を下ろした後 (次に組む側が同じ行の bit を立てるのは、 空いた置き場に新しいデッキを置いた後)
        let dead = self.slot(d.v).expect("置いたデッキ").swap(std::ptr::null_mut(), Ordering::AcqRel);
        debug_assert!(std::ptr::eq(dead, d));
        self.unmark(d.v);
        // SAFETY: 置き場から外した。 鍵を待っている書き手も読み手も guard の間だけ使う
        unsafe { guard.defer_unchecked(move || drop(Box::from_raw(dead))) };
    }

    /// デッキ `v` に木 `i` を頼み、 組むのを 1 回ぶん進める (組み終えていれば、 長い控えを当てる)。 デッキを新しく置いたら true。
    fn advance(&self, reg: &SpinReg, v: u32, i: usize, env: &impl Env) -> bool {
        let guard = epoch::pin();
        let mut fresh = false;
        let (d, mut h) = match self.deck(v, &guard) {
            // 誰かが組んでいるか当てている最中なら任せる
            Some(d) => match d.hand.try_lock() {
                // 鍵を待つ間に畳まれた
                Some(_) if d.w.log.lock().trees == 0 => return false,
                Some(h) => (d, h),
                None => return false,
            },
            None => {
                let new = Box::into_raw(Box::new(Deck::new(v)));
                // SAFETY: 今作った。 置いた後は epoch が守る
                let d = unsafe { &*new };
                let h = d.hand.lock();
                self.mark(v);
                let slot = &self.at.get_or_insert(v, || Ptrs((0..FAN).map(|_| AtomicPtr::new(std::ptr::null_mut())).collect())).0[v as usize & (FAN - 1)];
                if slot.compare_exchange(std::ptr::null_mut(), new, Ordering::AcqRel, Ordering::Acquire).is_err() {
                    self.unmark(v);
                    drop(h);
                    // SAFETY: 置けなかったので誰も見ていない
                    drop(unsafe { Box::from_raw(new) });
                    return false;
                }
                reg.bytes.fetch_add(std::mem::size_of::<Deck>() as u64, Ordering::Relaxed);
                fresh = true;
                (d, h)
            }
        };
        if d.trees[i].load(Ordering::Relaxed).is_null() {
            d.want.fetch_or(1 << i, Ordering::Relaxed);
        }
        if h.building.is_none()
            && let Some(i) = bits(d.want.load(Ordering::Relaxed)).next()
        {
            self.start(reg, d, &mut h, i, env);
        }
        if let Some(i) = h.building {
            by_width!(d.is_wide(i), E => self.step::<E>(reg, d, &mut h, i, env, &guard));
        }
        self.catch_up(reg, d, &mut h.spare, &guard);
        if let Some(i) = h.building.filter(|_| h.done == h.todo.len()) {
            (h.building, h.todo, h.done) = (None, Vec::new(), 0);
            d.want.fetch_and(!(1 << i), Ordering::Relaxed);
            // ここから読める
            d.ready.fetch_or(1 << i, Ordering::Release);
        }
        fresh
    }

    /// 木 `i` を組み始める (**木の鍵の下**): 空の木を置き、 書き手に控えさせてから、 写す行を控える。
    fn start(&self, reg: &SpinReg, d: &Deck, h: &mut Hand, i: usize, env: &impl Env) {
        fn empty<E: Ent>(at: &AtomicPtr<Root<E>>, rows: usize) -> u64 {
            let root = Root::<E>::alloc((rows * 2 / E::CAP).next_power_of_two().max(8));
            // SAFETY: まだ誰も見ていない
            unsafe {
                Root::slots(root)[0].leaf.store(Leaf::alloc(), Ordering::Relaxed);
                (*root).n.store(1, Ordering::Relaxed);
            }
            at.store(root, Ordering::Release);
            Root::bytes(at)
        }
        d.w.log.lock().trees |= 1 << i;
        h.todo = env.rows(self.via, d.v);
        h.done = 0;
        h.building = Some(i);
        let wide = self.key(i).1;
        d.wide.fetch_or(u32::from(wide) << i, Ordering::Relaxed);
        let b = by_width!(wide, E => empty::<E>(d.tree(i), h.todo.len()));
        d.size.store((h.todo.len() as u32).max(256), Ordering::Relaxed);
        reg.bytes.fetch_add(b, Ordering::Relaxed);
        reg.n.builds.fetch_add(1, Ordering::Relaxed);
    }

    /// 組んでいる木 `i` に 1 回ぶん写す (**木の鍵の下**)。
    fn step<E: Ent>(&self, reg: &SpinReg, d: &Deck, h: &mut Hand, i: usize, env: &impl Env, guard: &Guard) {
        let key = self.key(i).0;
        let n = h.todo.len();
        let end = (h.done + (n / reg.knobs.steps.max(1) as usize).max(reg.knobs.step_min.max(1) as usize)).min(n);
        let rows = h.todo[h.done..end].to_vec();
        // 列の読みを先にまとめて済ませる (1 行ずつ鍵を取りながらだと cache の外れを 1 つずつ待つ)
        std::hint::black_box(rows.iter().fold(0, |a, &e| a ^ env.get(self.via, e).unwrap_or(0) ^ env.get(key, e).unwrap_or(0)));
        let mut all = Vec::with_capacity(rows.len());
        for &e in &rows {
            let Some(_r) = env.hold(e) else {
                // 取れなかった行は後ろに回す (次の回で)
                h.todo.push(e);
                continue;
            };
            // もう別のデッキに居れば、 その行の書き手が控えに足している
            if env.get(self.via, e) == Some(u64::from(d.v)) {
                self.set_on(e);
                all.extend(env.get(key, e).map(|k| E::new(k, e)));
            }
        }
        all.sort_unstable();
        // 他の木は読まれているが、 この木はまだ誰も読まない
        all.iter().for_each(|&c| Root::insert(reg, d.tree(i), c, guard));
        reg.n.steps.fetch_add(1, Ordering::Relaxed);
        h.done = end;
    }

    /// デッキ `v` の木 `i` を `f` で読む。 読める木が無い / 揃わない時は None (`f` は読み直しで何度か呼ばれうる)。
    #[inline]
    fn with<E: Ent, R>(&self, reg: &SpinReg, v: u32, i: usize, mut f: impl FnMut(*const Root<E>) -> R) -> Option<R> {
        let guard = epoch::pin();
        let d = self.deck(v, &guard)?;
        if !d.used.load(Ordering::Relaxed) {
            d.used.store(true, Ordering::Relaxed);
        }
        let (mut tries, mut spins) = (0, 0);
        loop {
            let s1 = d.seq.load(Ordering::Acquire);
            if s1 & 1 == 1 {
                spins += 1;
                if spins > SPIN_LIMIT {
                    break;
                }
                std::hint::spin_loop();
                continue;
            }
            if !d.is_ready(i) {
                return None;
            }
            let late = d.w.pending.load(Ordering::Acquire);
            if late != 0 {
                // 控えが長ければ、 この読みは今までの道で (呼び手が払い、 届いたら当てる)
                if u64::from(late) * APPLY_ROWS > u64::from(d.size.load(Ordering::Relaxed)) {
                    return None;
                }
                hook::at("read_before_the_lock");
                if let Some(mut h) = d.hand.try_lock() {
                    // 鍵を取る前に畳まれたかもしれない
                    if !d.is_ready(i) {
                        return None;
                    }
                    self.catch_up(reg, d, &mut h.spare, &guard);
                    let r = f(d.tree(i).load(Ordering::Relaxed));
                    drop(h);
                    reg.trim();
                    return Some(r);
                }
                spins += 16;
                if spins > SPIN_LIMIT {
                    break;
                }
                (0..16).for_each(|_| std::hint::spin_loop());
                continue;
            }
            let r = f(d.tree(i).load(Ordering::Acquire));
            fence(Ordering::Acquire);
            if d.seq.load(Ordering::Relaxed) == s1 {
                return Some(r);
            }
            tries += 1;
            reg.n.retries.fetch_add(1, Ordering::Relaxed);
            if tries >= READ_TRIES {
                break;
            }
        }
        reg.n.gave_up.fetch_add(1, Ordering::Relaxed);
        None
    }

    fn read<E: Ent>(&self, reg: &SpinReg, v: u32, i: usize, lo: u64, hi: u64, out: &mut Vec<u32>) -> Option<()> {
        let Some((a, b)) = bounds::<E>(lo, hi) else { return Some(()) };
        let start = out.len();
        let r = self.with::<E, _>(reg, v, i, |p| {
            out.truncate(start);
            Root::scan(p, a, b, out);
        });
        if r.is_none() {
            out.truncate(start);
        }
        r
    }

    fn count<E: Ent>(&self, reg: &SpinReg, v: u32, i: usize, lo: u64, hi: u64) -> Option<usize> {
        let Some((a, b)) = bounds::<E>(lo, hi) else { return Some(0) };
        self.with::<E, _>(reg, v, i, |p| Root::count(p, a, b))
    }

    /// 見回り: 前の見回りから読まれていなければ (`force` なら必ず) 畳む。 在って残したなら true。
    fn sweep(&self, reg: &SpinReg, v: u32, force: bool) -> bool {
        let guard = epoch::pin();
        let Some(d) = self.deck(v, &guard) else { return false };
        if d.used.swap(false, Ordering::Relaxed) && !force {
            return true;
        }
        let mut h = match d.hand.try_lock() {
            Some(h) => h,
            None if force => d.hand.lock(),
            None => return true,
        };
        let mut log = d.w.log.lock();
        if log.trees != 0 {
            self.collapse(reg, d, &mut log, &mut h, &guard);
            reg.n.evicts.fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    /// (デッキ, 木, 葉) の数を足す。
    fn stat(&self, out: &mut AutoIndexStats) {
        let guard = epoch::pin();
        self.at.for_each(|l| {
            for s in l.0.iter() {
                // SAFETY: guard の間は生きている
                let Some(d) = (unsafe { s.load(Ordering::Acquire).as_ref() }) else { continue };
                let _h = d.hand.lock();
                // 鍵を待つ間に畳まれた
                if d.w.log.lock().trees == 0 {
                    continue;
                }
                out.decks += 1;
                for i in d.placed() {
                    out.trees += 1;
                    out.leaves += by_width!(d.is_wide(i), E => Root::<E>::used(d.tree(i).load(Ordering::Relaxed)).len());
                }
            }
        });
        drop(guard);
    }
}

/// 今持っている並び ([`Engine::auto_index_stats`](crate::engine::Engine::auto_index_stats))。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AutoIndexStats {
    /// 木を持つデッキの数。
    pub decks: usize,
    /// 木の数 (デッキ 1 つが、 並びの列ごとに 1 本)。
    pub trees: usize,
    /// 葉の数。
    pub leaves: usize,
    /// 使っているメモリ (byte、 まだ当てていない控えも)。
    pub bytes: u64,
    /// 上限 (byte)。
    pub limit: u64,
}

/// 1 つの列の書き手が見る物: その列のデッキ (`tree` = None) か、 別の列のデッキの中をこの列の順に並べた木。
pub(crate) struct Watch {
    decks: *const Decks,
    pub(crate) tree: Option<usize>,
}

impl Watch {
    #[inline]
    pub(crate) fn decks(&self) -> &Decks {
        // SAFETY: `SpinReg::all` の物は drop まで捨てない。 一覧も同じ所が持つ
        unsafe { &*self.decks }
    }
}

type WatchList = Vec<Watch>;

/// 組んだデッキの輪 (列のデッキ, 値)。
struct Ring(VecDeque<(*const Decks, u32)>);

/// DB 1 つの全部。
pub struct SpinReg {
    pub(crate) knobs: Knobs,
    limit: AtomicU64,
    /// 紐ごとの、 書き手が見る物。 差し替えて伸ばし、 古い一覧は閉じるまで残す。
    cols: Box<[AtomicPtr<WatchList>]>,
    /// 置いた `Decks` と一覧 (どちらも `Box::into_raw` したまま持ち、 drop で返す: `Box` で持つと、 動かすたびに他の pointer が使えなくなる)。
    all: Mutex<(Vec<*mut Decks>, Vec<*mut WatchList>)>,
    paid: Box<[AtomicU32]>,
    bytes: AtomicU64,
    /// 木を持つデッキ (組んだ順、 見回りの輪。 もう無いデッキも残りうる)。
    ring: Mutex<Ring>,
    entity_cap: u32,
    pub n: Counters,
}

// SAFETY: 生の pointer は `all` が持つ `Decks` と一覧を指すだけで、 どちらも drop まで捨てない
unsafe impl Send for SpinReg {}
// SAFETY: 同上。 中身は atomic と鍵
unsafe impl Sync for SpinReg {}

impl Drop for SpinReg {
    fn drop(&mut self) {
        let (decks, lists) = std::mem::take(self.all.get_mut());
        // SAFETY: どちらも `Box::into_raw` で置いた物、 drop は排他
        lists.into_iter().for_each(|p| drop(unsafe { Box::from_raw(p) }));
        // SAFETY: 同上
        decks.into_iter().for_each(|p| drop(unsafe { Box::from_raw(p) }));
    }
}

impl SpinReg {
    pub(crate) fn new(himos: usize, entity_cap: u32, knobs: Knobs) -> Self {
        SpinReg {
            limit: AtomicU64::new(knobs.limit),
            knobs,
            cols: (0..himos).map(|_| AtomicPtr::new(std::ptr::null_mut())).collect(),
            all: Mutex::new((Vec::new(), Vec::new())),
            paid: zeroed_counters(PAID),
            bytes: AtomicU64::new(0),
            ring: Mutex::new(Ring(VecDeque::new())),
            entity_cap,
            n: Counters::default(),
        }
    }

    #[inline]
    pub(crate) fn limit(&self) -> u64 {
        self.limit.load(Ordering::Relaxed)
    }

    /// 上限を変える。 下げたら、 収まるまで捨てる。
    pub(crate) fn set_limit(&self, limit: u64) {
        self.limit.store(limit, Ordering::Relaxed);
        self.shrink();
    }

    fn shrink(&self) {
        while self.bytes.load(Ordering::Relaxed) > self.limit() {
            let Some((p, v)) = self.ring.lock().0.pop_front() else { break };
            // SAFETY: `all` の物は drop まで捨てない
            unsafe { &*p }.sweep(self, v, true);
        }
    }

    /// 組んでいる途中の木や、 書き込みで育った木と控えが上限を越えていたら、 読まれていないデッキを捨てる。
    #[inline]
    fn trim(&self) {
        if self.bytes.load(Ordering::Relaxed) > self.limit() {
            self.room(0);
        }
    }

    /// 紐 `hid` の書き手が見る物。
    #[inline]
    pub(crate) fn watches(&self, hid: usize) -> &[Watch] {
        let p = self.cols.get(hid).map_or(std::ptr::null_mut(), |c| c.load(Ordering::Acquire));
        // SAFETY: 置いた一覧は drop まで捨てない
        unsafe { p.as_ref() }.map_or(&[], |l| l)
    }

    /// 紐 `via` のデッキ。
    #[inline]
    pub(crate) fn decks(&self, via: u16) -> Option<&Decks> {
        self.watches(via as usize).iter().find(|w| w.tree.is_none()).map(|w| w.decks())
    }

    /// 紐 `via` のデッキの、 紐 `key` の順の木の番号。
    #[inline]
    pub(crate) fn tree(&self, via: u16, key: u16) -> Option<(&Decks, usize)> {
        let d = self.decks(via)?;
        Some((d, d.tree_of(key)?))
    }

    fn make(&self, via: u16, key: u16, wide: bool) -> Option<(&Decks, usize)> {
        let mut all = self.all.lock();
        if let Some(x) = self.tree(via, key) {
            return Some(x);
        }
        let room = |h: u16| (h as usize) < self.cols.len() && self.watches(h as usize).len() < MAX_WATCH;
        let old = self.decks(via);
        let i = old.map_or(0, |d| d.keys.iter().take_while(|k| k.get().is_some()).count());
        if i == MAX_TREES || !room(key) || (old.is_none() && !room(via)) {
            return None;
        }
        let watch = |all: &mut (Vec<*mut Decks>, Vec<*mut WatchList>), h: u16, decks: *const Decks, tree: Option<usize>| {
            let mut list: WatchList = self.watches(h as usize).iter().map(|w| Watch { decks: w.decks, tree: w.tree }).collect();
            list.push(Watch { decks, tree });
            let l = Box::into_raw(Box::new(list));
            all.1.push(l);
            self.cols[h as usize].store(l, Ordering::Release);
        };
        let d: *const Decks = match old {
            Some(d) => d,
            None => {
                let p = Box::into_raw(Box::new(Decks {
                    via,
                    live: AtomicU32::new(0),
                    on: PagedCounters::new((self.entity_cap as usize).div_ceil(32)),
                    seen: zeroed_counters(SEEN),
                    keys: [const { OnceLock::new() }; MAX_TREES],
                    at: Radix::new(),
                }));
                all.0.push(p);
                watch(&mut all, via, p, None);
                p
            }
        };
        // SAFETY: `all` の物は drop まで捨てない
        let d = unsafe { &*d };
        // 番号の列が先 (一覧を見た書き手が引く)
        d.keys[i].set((key, wide)).expect("空いている番号");
        watch(&mut all, key, d, Some(i));
        Some((d, i))
    }

    /// (via = v) の `n` 行のうち `waste` 行を無駄に見た、 と払う。 組む (続ける / 長い控えを当てる) 値段に届いたら true (呼び手が
    /// [`advance`](Self::advance))。
    #[inline]
    pub(crate) fn charge(&self, via: u16, key: u16, v: u32, n: usize, waste: usize) -> bool {
        if n < self.knobs.min_deck as usize || self.limit() == 0 || waste == 0 {
            return false;
        }
        let h = (u64::from(v) << 32 | u64::from(via) << 16 | u64::from(key)).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 50;
        let paid = &self.paid[h as usize % PAID];
        let sum = paid.load(Ordering::Relaxed).saturating_add(waste.min(u32::MAX as usize) as u32);
        let build = n as u64 * u64::from(self.knobs.build_reads);
        let price = match self.tree(via, key).filter(|(d, _)| d.maybe(v)) {
            Some((d, i)) => match d.deck(v, &epoch::pin()) {
                Some(d) if d.is_ready(i) => u64::from(d.w.pending.load(Ordering::Relaxed)) * APPLY_ROWS,
                // 値段は払われている: 読みのたびに 1 回ぶん進める
                Some(d) if d.want.load(Ordering::Relaxed) >> i & 1 == 1 => 0,
                _ => build,
            },
            None => build,
        };
        if u64::from(sum) < price {
            paid.store(sum, Ordering::Relaxed);
            return false;
        }
        paid.store(0, Ordering::Relaxed);
        true
    }

    /// デッキ (via = v, 人数 `n`) を key の順に組む / 続ける。 上限を越えるなら、 しばらく読まれていないデッキを先に捨てる。
    pub(crate) fn advance(&self, via: u16, key: u16, wide: bool, v: u32, n: usize, env: &impl Env) {
        let known = self.tree(via, key);
        let begun = known.is_some_and(|(d, i)| {
            d.deck(v, &epoch::pin()).is_some_and(|d| (d.ready.load(Ordering::Relaxed) | d.want.load(Ordering::Relaxed)) >> i & 1 == 1)
        });
        let refuse = || _ = self.n.refused.fetch_add(1, Ordering::Relaxed);
        if !begun && !self.room(n as u64 * if wide { 20 } else { 13 } + 1024) {
            return refuse();
        }
        let Some((d, i)) = known.or_else(|| self.make(via, key, wide)) else { return refuse() };
        if d.advance(self, v, i, env) {
            let mut ring = self.ring.lock();
            ring.0.push_back((d, v));
            // 輪に入る前に上限が 0 になっていたかもしれない
            if self.limit() == 0 {
                drop(ring);
                return self.shrink();
            }
            // 書き手が畳んだデッキの分が溜まったら除く (組み直したデッキが 2 度居るのも)
            if ring.0.len() > 64 + 2 * self.all_live() {
                let mut all: Vec<_> = ring.0.drain(..).collect();
                all.sort_unstable();
                all.dedup();
                let guard = epoch::pin();
                // SAFETY: `all` の物は drop まで捨てない
                all.retain(|&(d, v)| unsafe { &*d }.deck(v, &guard).is_some());
                ring.0 = all.into();
            }
        }
        // 始める時に見た空きは見積もりで、 何本も少しずつ組んでいる間に埋まる
        self.trim();
    }

    fn all_live(&self) -> usize {
        // SAFETY: `all` の物は drop まで捨てない
        self.all.lock().0.iter().map(|&d| unsafe { &*d }.live.load(Ordering::Relaxed) as usize).sum()
    }

    /// `need` byte を足しても上限に収まるようにする。 輪を高々 1 周半見回り、 前の見回りから読まれていないデッキを畳む。
    fn room(&self, need: u64) -> bool {
        let limit = self.limit();
        let fits = || self.bytes.load(Ordering::Relaxed) + need <= limit;
        if fits() {
            return true;
        }
        if need > limit / 2 {
            return false;
        }
        // 1 回の読みで見回る数にも上限を置く
        let mut left = (self.ring.lock().0.len() * 3 / 2).min(256);
        while left > 0 && !fits() {
            left -= 1;
            let Some((p, v)) = self.ring.lock().0.pop_front() else { break };
            // SAFETY: `all` の物は drop まで捨てない
            if unsafe { &*p }.sweep(self, v, false) {
                self.ring.lock().0.push_back((p, v));
            }
        }
        fits()
    }

    pub(crate) fn read(&self, (d, i): (&Decks, usize), v: u32, lo: u64, hi: u64, out: &mut Vec<u32>) -> Option<()> {
        d.maybe(v).then_some(())?;
        by_width!(d.key(i).1, E => d.read::<E>(self, v, i, lo, hi, out))
    }

    pub(crate) fn count(&self, (d, i): (&Decks, usize), v: u32, lo: u64, hi: u64) -> Option<usize> {
        d.maybe(v).then_some(())?;
        by_width!(d.key(i).1, E => d.count::<E>(self, v, i, lo, hi))
    }

    pub(crate) fn stats(&self) -> AutoIndexStats {
        let all = self.all.lock().0.clone();
        let mut s = AutoIndexStats { bytes: self.bytes.load(Ordering::Relaxed), limit: self.limit(), ..Default::default() };
        for d in all {
            // SAFETY: `all` の物は drop まで捨てない
            unsafe { &*d }.stat(&mut s);
        }
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// engine の代わり: 列 3 本 (0 = デッキの列、 1 と 2 = 並びの列、 2 は 64 bit) と行の鍵と、 円柱の値の鍵 1 本。
    struct Mini {
        cols: [Vec<AtomicU64>; 3],
        rows: Vec<Mutex<()>>,
        value: Mutex<()>,
        reg: SpinReg,
    }

    const SPAN: [u64; 3] = [3, 40, 1 << 40];

    #[cfg(miri)]
    type Hold<'a> = std::sync::MutexGuard<'a, ()>;
    #[cfg(not(miri))]
    type Hold<'a> = parking_lot::MutexGuard<'a, ()>;

    impl<'a> Env for &'a Mini {
        type Held = Hold<'a>;
        fn rows(&self, via: u16, v: u32) -> Vec<u32> {
            drop(self.value.lock());
            (0..self.rows.len() as u32).filter(|&e| self.get(via, e) == Some(u64::from(v))).collect()
        }
        fn hold(&self, e: u32) -> Option<Hold<'a>> {
            let m: &'a Mini = self;
            m.rows[e as usize].try_lock()
        }
        fn get(&self, himo: u16, e: u32) -> Option<u64> {
            Some(self.cols[himo as usize][e as usize].load(Ordering::Acquire)).filter(|&x| x != NONE)
        }
    }

    fn rng(x: &mut u64) -> u64 {
        *x ^= *x << 13;
        *x ^= *x >> 7;
        *x ^= *x << 17;
        *x >> 8
    }

    impl Mini {
        fn new(n: usize, knobs: Knobs) -> Self {
            let m = Mini {
                cols: std::array::from_fn(|_| (0..n).map(|_| AtomicU64::new(NONE)).collect()),
                rows: (0..n).map(|_| Mutex::new(())).collect(),
                value: Mutex::new(()),
                reg: SpinReg::new(3, n as u32, knobs),
            };
            let mut x = 0x1234_5678_9abc_def1;
            for e in 0..n as u32 {
                (0..3).for_each(|c| m.write(e, c, Some(rng(&mut x) % SPAN[c])));
            }
            m
        }
        /// engine の書き手と同じ順: 行の鍵 → 前の値 → 列 (円柱は値の鍵の下) → 控え。
        fn write(&self, e: u32, c: usize, x: Option<u64>) {
            let _r = self.rows[e as usize].lock();
            let cell = &self.cols[c][e as usize];
            let was = self.reg.watches(c).iter().any(|w| w.decks().is_on(e)).then(|| cell.load(Ordering::Relaxed));
            {
                let _v = self.value.lock();
                cell.store(x.unwrap_or(NONE), Ordering::Release);
            }
            let old = was.filter(|&w| w != NONE);
            for w in self.reg.watches(c) {
                match w.tree {
                    None if was.is_some() || x.is_some_and(|v| w.decks().maybe(v as u32)) => {
                        w.decks().via_changed(&self.reg, e, old.map(|v| v as u32), x.map(|v| v as u32), &self)
                    }
                    Some(i) if was.is_some() && w.decks().is_on(e) => w.decks().key_changed(&self.reg, e, i, old, &self),
                    _ => {}
                }
            }
        }
        fn plain(&self, key: u16, v: u32, lo: u64, hi: u64) -> Vec<u32> {
            let all = (&self).rows(0, v).into_iter();
            all.filter(|&e| (&self).get(key, e).is_some_and(|k| lo <= k && k <= hi)).collect()
        }
        /// 木から (無ければ払って、 素朴に)。 木から読めたか。
        fn read(&self, key: u16, v: u32, lo: u64, hi: u64) -> (Vec<u32>, bool) {
            let mut out = Vec::new();
            if let Some(t) = self.reg.tree(0, key)
                && self.reg.read(t, v, lo, hi, &mut out).is_some()
            {
                out.sort_unstable();
                return (out, true);
            }
            let n = (&self).rows(0, v).len();
            if self.reg.charge(0, key, v, n, n) {
                self.reg.advance(0, key, key == 2, v, n, &self);
            }
            (self.plain(key, v, lo, hi), false)
        }
    }

    fn small() -> Knobs {
        Knobs { build_reads: 1, min_deck: 1, leaf: 3, keep: 2, steps: 2, step_min: 4, limit: 1 << 20 }
    }

    /// 木 2 本のデッキへの読み書きを乱数で並べ、 どの読みも素朴な答えと同じ。 種ごとに別の試験にして並べて回す (Miri では 1 本が長い)。
    fn two_orders_match_a_plain_scan(seed: u64) {
        let (n, steps) = if cfg!(miri) { (24, 150) } else { (200, 60_000) };
        let m = Mini::new(n, small());
        let (mut x, mut from_tree) = (seed, 0);
        for step in 0..steps {
            let (e, c) = ((rng(&mut x) % n as u64) as u32, (rng(&mut x) % 3) as usize);
            m.write(e, c, (!rng(&mut x).is_multiple_of(9)).then(|| rng(&mut x) % SPAN[c]));
            if step % 400 > 300 {
                continue;
            }
            let (key, v) = (1 + (rng(&mut x) % 2) as u16, (rng(&mut x) % SPAN[0]) as u32);
            let (a, b) = (rng(&mut x) % SPAN[key as usize], rng(&mut x) % SPAN[key as usize]);
            let (got, tree) = m.read(key, v, a.min(b), a.max(b));
            from_tree += usize::from(tree);
            assert_eq!(got, m.plain(key, v, a.min(b), a.max(b)), "step {step}");
        }
        assert!(from_tree > steps / 5, "{from_tree} {:?}", m.reg.n);
        m.reg.set_limit(0);
        assert_eq!(m.reg.stats(), AutoIndexStats::default());
    }

    #[test]
    fn two_orders_of_a_deck_match_a_plain_scan() {
        two_orders_match_a_plain_scan(77);
    }

    #[test]
    fn two_orders_of_a_deck_match_a_plain_scan_again() {
        two_orders_match_a_plain_scan(0x5eed);
    }

    /// 書き手 2 本と読み手 1 本。 読みは同じ行を 2 度返さず、 止めた後は素朴な答えと同じ。
    #[test]
    fn writers_beside_a_reader() {
        let (n, rounds, per) = if cfg!(miri) { (16, 3, 25) } else { (200, 20, 3000) };
        let m = Mini::new(n, small());
        for round in 0..rounds {
            std::thread::scope(|s| {
                for t in 0..3u64 {
                    let m = &m;
                    s.spawn(move || {
                        let mut x = 0x9e37_79b9 * (round * 3 + t + 1);
                        for _ in 0..per {
                            let (r, e) = (rng(&mut x), (rng(&mut x) % n as u64) as u32);
                            if t < 2 {
                                let c = (r % 3) as usize;
                                m.write(e, c, (r % 7 != 0).then(|| rng(&mut x) % SPAN[c]));
                            } else {
                                let got = m.read(1 + (r % 2) as u16, (r / 2 % SPAN[0]) as u32, 0, NONE - 1).0;
                                assert!(got.windows(2).all(|w| w[0] < w[1]), "同じ行が 2 回");
                            }
                        }
                    });
                }
            });
            for (key, v) in (1..3).flat_map(|k| (0..SPAN[0] as u32).map(move |v| (k, v))) {
                for _ in 0..3 {
                    assert_eq!(m.read(key, v, 0, NONE - 1).0, m.plain(key, v, 0, NONE - 1), "round {round}");
                }
            }
        }
        m.reg.set_limit(0);
        assert_eq!(m.reg.stats(), AutoIndexStats::default());
    }

    /// 割り込み点の試験の行の数 (Miri は 1 行ずつが重い)。
    const ROWS: u32 = if cfg!(miri) { 16 } else { 40 };

    /// 並びの窓を、 割り込み点で必ず踏む試験の形: 全部の行がデッキ 0 に居る。 勝手には畳まず、 少しずつ組む。
    fn stepwise() -> std::sync::Arc<Mini> {
        let m = Mini::new(ROWS as usize, Knobs { build_reads: 1, min_deck: 1, leaf: 3, keep: 1000, steps: 8, step_min: 1, limit: 1 << 20 });
        (0..ROWS).for_each(|e| m.write(e, 0, Some(0)));
        std::sync::Arc::new(m)
    }

    /// デッキ `v` の木 2 本を組み終えるまで読む。 どちらも素朴な答えと同じ。
    fn built(m: &Mini, v: u32) {
        for key in 1..3 {
            let (got, _) = (0..100).map(|_| m.read(key, v, 0, NONE - 1)).find(|r| r.1).expect("木が組み上がる");
            assert_eq!(got, m.plain(key, v, 0, NONE - 1), "デッキ {v} の列 {key}");
            // 行ごとの並びの値も (古い値のまま残った行は、 全部の範囲では見分けられない)
            for e in got {
                let k = m.cols[key as usize][e as usize].load(Ordering::Relaxed);
                assert!(m.read(key, v, k, k).0.contains(&e), "デッキ {v} の列 {key}: 行 {e} が {k} に居ない");
            }
        }
    }

    /// 書き手が印を見た後にデッキが畳まれ、 組み直しが始まり、 まだ写されていない行の書き込みがその控えに入る。 その後の書き込みも漏れない。
    #[test]
    fn a_write_logged_into_a_rebuilding_deck_is_followed() {
        let m = stepwise();
        built(&m, 0);
        let (decks, i) = m.reg.tree(0, 1).unwrap();
        let e = ROWS - 1;
        let old = (&*m).get(1, e);
        m.cols[1][e as usize].store(38, Ordering::Release);
        m.reg.set_limit(0);
        m.reg.set_limit(1 << 20);
        m.reg.advance(0, 1, false, 0, ROWS as usize, &&*m);
        assert!(!decks.is_on(e) && decks.deck(0, &epoch::pin()).is_some_and(|d| !d.is_ready(i)), "まだ写していない");
        decks.key_changed(&m.reg, e, i, old, &&*m);
        m.reg.advance(0, 1, false, 0, ROWS as usize, &&*m);
        m.write(e, 1, Some(7));
        built(&m, 0);
    }

    /// 木 2 本のデッキを捨てている途中 (行の印を下ろした所) で、 行が別のデッキに移る。 移った先で立てた印を、 捨てる側がもう触らない。
    #[test]
    fn a_row_leaving_while_its_deck_is_thrown_away_is_followed() {
        let m = stepwise();
        (ROWS / 2..ROWS).for_each(|e| m.write(e, 0, Some(1)));
        built(&m, 0);
        built(&m, 1);
        let (c, t) = (m.clone(), std::sync::Arc::new(Mutex::new(None)));
        let keep = t.clone();
        hook::set("collapse_cleared", move || {
            let (tx, rx) = std::sync::mpsc::channel();
            *keep.lock() = Some(std::thread::spawn(move || {
                c.write(3, 0, Some(1));
                _ = tx.send(());
            }));
            // 印が下りているので待たずに移れる (待つ形でも止まらない)
            _ = rx.recv_timeout(std::time::Duration::from_millis(100));
        });
        m.reg.decks(0).unwrap().sweep(&m.reg, 0, true);
        t.lock().take().expect("割り込んだ").join().unwrap();
        m.write(3, 1, Some(5));
        built(&m, 1);
    }

    /// もう別のデッキに移った行 (控えはまだ当てていない) の居たデッキを捨てる。 捨てている途中の、 移った先への書き込みが漏れない。
    #[test]
    fn throwing_a_deck_away_leaves_the_rows_that_left() {
        let m = stepwise();
        (ROWS / 2..ROWS).for_each(|e| m.write(e, 0, Some(1)));
        built(&m, 0);
        built(&m, 1);
        m.write(3, 0, Some(1));
        let c = m.clone();
        hook::set("collapse_cleared", move || c.write(3, 1, Some(5)));
        m.reg.decks(0).unwrap().sweep(&m.reg, 0, true);
        built(&m, 1);
    }

    /// 読み手が木の鍵を取る直前に、 デッキが捨てられて次の書き込みが来る。 捨てられた木を読まない。
    #[test]
    fn a_reader_does_not_serve_a_deck_thrown_away_before_its_lock() {
        let m = stepwise();
        built(&m, 0);
        m.write(3, 1, Some(5));
        let c = m.clone();
        hook::set("read_before_the_lock", move || {
            c.reg.decks(0).unwrap().sweep(&c.reg, 0, true);
            c.write(4, 1, Some(6));
        });
        let (got, tree) = m.read(1, 0, 0, NONE - 1);
        assert_eq!((got, tree), (m.plain(1, 0, 0, NONE - 1), false));
    }
}
