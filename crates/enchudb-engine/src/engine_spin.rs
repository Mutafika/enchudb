//! 自動の並び ([`crate::deck_spin`]) と engine の間: 書き手の口、 読みの口、 無駄の払い。
use super::*;
use crate::deck_spin::{AutoIndexStats, Counters, Knobs, MIN_ROWS, SpinReg, Watch};

/// 等値 1 つの中を別の列の順に並べた木の、 1 続きの範囲 (列 `via` が `v` で、 列 `key` が `lo..=hi` の `n` 行)。
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct SpinArc {
    pub via: u16,
    pub key: u16,
    pub v: u32,
    pub lo: u64,
    pub hi: u64,
    pub n: usize,
}

impl Engine {
    /// 自動の並びの使うメモリの上限を変える (既定 64 MiB)。 越えた分は、 しばらく読まれていない物から捨てる
    /// (捨てるのは読みの時。 書き込みが続く間は、 次の読みまでその控えの分だけ越えうる)。 0 なら使わない。
    ///
    /// 自動の並び: 「この会社の、 30 歳以上の社員」 のような読みが、 同じ会社の要らない行を何度も見ていると、 engine がその会社の社員だけを年齢の順に
    /// 並べて持ち、 次からは要る行だけを読む。 宣言は要らず、 答えも変わらない。 メモリの上だけにあり、 保存しない。 読み取り専用で開いて書き手と
    /// 並んで読む DB は持たない。
    pub fn set_auto_index_limit(&self, bytes: u64) {
        if self.spin_allowed() {
            self.spin_reg().set_limit(bytes);
        }
    }

    /// 今持っている自動の並びの数と大きさ ([`set_auto_index_limit`](Self::set_auto_index_limit))。
    pub fn auto_index_stats(&self) -> AutoIndexStats {
        self.live.spin.get().map_or_else(|| AutoIndexStats { limit: self.spin_knobs(Knobs::default()).limit, ..Default::default() }, |s| s.stats())
    }

    /// 列 `hid` を書く **前** (行の lock の下): 行が木を持つデッキに居れば、 今の値を控える。 誰も並べていない列は load 2 回。
    #[inline]
    pub(super) fn spin_was(&self, hid: usize, local: u32) -> Option<Option<u64>> {
        let s = self.live.spin.get()?;
        s.watches(hid).iter().any(|w| w.decks().is_on(local)).then(|| self.himos[hid].get_value(local))
    }

    /// 列を書いた後。 `value` = 書いた値 (外したら None)。 見る物の一覧は書いた後に読み直す (書く前に無かったデッキが、 今は在りうる。
    /// 行の lock を持つ間は新しく bit が立たないので、 控えていない行は 「入って来た」 だけを見ればよい)。
    #[inline]
    pub(super) fn spin_note(&self, hid: usize, local: u32, was: Option<Option<u64>>, value: Option<u64>) {
        let Some(s) = self.live.spin.get() else { return };
        for w in s.watches(hid) {
            if was.is_some() || (w.tree.is_none() && value.is_some_and(|v| w.decks().maybe(v as u32))) {
                self.spin_note_slow(s, w, local, was.flatten(), value);
            }
        }
    }

    #[inline(never)]
    fn spin_note_slow(&self, s: &SpinReg, w: &Watch, local: u32, was: Option<u64>, value: Option<u64>) {
        let d = w.decks();
        match w.tree {
            None => d.via_changed(s, local, was.map(|v| v as u32), value.map(|v| v as u32), &SpinEnv(self)),
            Some(i) if d.is_on(local) => d.key_changed(s, local, i, was, &SpinEnv(self)),
            Some(_) => {}
        }
    }

    /// 読み取り専用で開いた DB は、 別の process の書き込みがこちらの木に届かないので持たない (書き手の来ない `open_immutable` は持つ)。
    fn spin_allowed(&self) -> bool {
        !self.is_readonly() || self.is_immutable()
    }

    fn spin_knobs(&self, knobs: Knobs) -> Knobs {
        if self.spin_allowed() { knobs } else { Knobs { limit: 0, ..knobs } }
    }

    fn spin_new(&self, knobs: Knobs) -> Box<SpinReg> {
        Box::new(SpinReg::new(self.max_himos as usize, self.reserve_entities(), self.spin_knobs(knobs)))
    }

    fn spin_reg(&self) -> &SpinReg {
        self.live.spin.get_or_init(|| self.spin_new(Knobs::default()))
    }

    /// 列 `hid` がデッキの列 (`via`) / 並びの列になれるか。 デッキは 32 bit の値の列、 並びは順か等しさのある列 (Leaf は行ごとに別の番号
    /// なので外す)。
    fn spin_col(&self, hid: u16, via: bool) -> bool {
        match self.himos.get(hid as usize).map(|h| h.value_type) {
            Some(ValueType::Number | ValueType::Tag | ValueType::Ref) => true,
            Some(ValueType::Number64) => !via,
            _ => false,
        }
    }

    /// 等値 `eq` の 1 つの中を、 別の条件の順に並べた木があれば、 一番絞れる物。 件数は正確。
    #[doc(hidden)]
    pub fn spin_best(&self, eq: &[(u16, u64)], ranges: &[(u16, u64, u64)]) -> Option<SpinArc> {
        let s = self.live.spin.get()?;
        let mut best: Option<SpinArc> = None;
        for (i, &(via, v)) in eq.iter().enumerate() {
            let Some(d) = s.decks(via) else { continue };
            let Some(v) = u32::try_from(v).ok().filter(|&v| d.maybe(v)) else { continue };
            let others = eq.iter().enumerate().filter(|(j, _)| *j != i).map(|(_, &(k, x))| (k, x, x));
            for (key, lo, hi) in ranges.iter().copied().chain(others) {
                if let Some(t) = d.tree_of(key)
                    && let Some(n) = s.count((d, t), v, lo, hi)
                    && best.is_none_or(|b| n < b.n)
                {
                    best = Some(SpinArc { via, key, v, lo, hi, n });
                }
            }
        }
        best
    }

    /// 木の範囲の行 (場所の順 = 木が無い時と同じ並び)。
    pub(super) fn spin_slots(&self, a: SpinArc) -> Option<Vec<u32>> {
        let s = self.live.spin.get()?;
        let mut out = Vec::with_capacity(a.n + 64);
        s.read(s.tree(a.via, a.key)?, a.v, a.lo, a.hi, &mut out)?;
        out.sort_unstable();
        Some(out)
    }

    /// 木の範囲 `a` を読み、 残りの条件を列で確かめた行。
    #[doc(hidden)]
    pub fn spin_rows(&self, a: SpinArc, eq: &[(u16, u64)], ranges: &[(u16, u64, u64)]) -> Option<Vec<enchudb_oplog::EntityId>> {
        let mut slots = self.spin_slots(a)?;
        let rest: Vec<_> = eq
            .iter()
            .map(|&(h, v)| (h, v, v))
            .chain(ranges.iter().copied())
            .filter(|&c| c != (a.via, u64::from(a.v), u64::from(a.v)) && c != (a.key, a.lo, a.hi))
            .map(|(h, lo, hi)| (&self.himos[h as usize], lo, hi))
            .collect();
        for (h, lo, hi) in rest {
            slots.retain(|&e| h.get_value(e).is_some_and(|x| lo <= x && x <= hi));
        }
        Some(self.eids_of_slots_in(Some(a.via as usize), slots))
    }

    /// 見た `seen` 行のうち、 条件 `key` の木があれば見なくて済んだ行の数。 条件が 2 つなら答え以外の全部、 3 つ以上なら key の条件だけで
    /// 落ちる割合 (列全体での割合) から見積もる (他の条件で落ちる分は、 この木では減らない)。
    #[doc(hidden)]
    pub fn spin_waste(&self, seen: usize, hits: usize, key: u16, matching: Option<usize>, conds: usize) -> usize {
        let waste = seen.saturating_sub(hits);
        let Some(m) = matching.filter(|_| conds > 2) else { return waste };
        let all = (self.column_len_by_id(key) as usize).max(1);
        waste.min((seen as u128 * all.saturating_sub(m) as u128 / all as u128) as usize)
    }

    /// (via = v) の `n` 行を引いて、 条件 key で `waste` 行が要らなかった、 と数える。 組む値段に届いていれば木を組む / 続ける。
    #[doc(hidden)]
    #[inline]
    pub fn spin_charge(&self, via: u16, v: u64, key: u16, n: usize, waste: usize) {
        if waste > 0 && n >= MIN_ROWS {
            self.spin_charge_slow(via, v, key, n, waste);
        }
    }

    #[inline(never)]
    fn spin_charge_slow(&self, via: u16, v: u64, key: u16, n: usize, waste: usize) {
        let Ok(v) = u32::try_from(v) else { return };
        if via == key || !self.spin_col(via, true) || !self.spin_col(key, false) {
            return;
        }
        let s = self.spin_reg();
        if s.charge(via, key, v, n, waste) {
            let wide = self.himos[key as usize].value_type == ValueType::Number64;
            s.advance(via, key, wide, v, n, &SpinEnv(self));
        }
    }

    /// 等値の AND `conds` を、 `best` 番の条件の `seen` 行を全部照らして `hits` 行だった、 と払う。 並びの列は残りの条件のうち件数の少ない列。
    pub(super) fn spin_charge_and(&self, conds: &[(usize, u64)], best: usize, seen: usize, hits: usize) {
        let len = |i: usize| {
            let (h, v) = conds[i];
            self.himos[h].cylinder_built().then(|| self.himos[h].slice_len(v))
        };
        let Some((other, n)) = (0..conds.len()).filter(|&i| i != best).map(|i| (i, len(i))).min_by_key(|x| x.1.unwrap_or(usize::MAX)) else { return };
        let ((via, v), key) = (conds[best], conds[other].0 as u16);
        self.spin_charge(via as u16, v, key, seen, self.spin_waste(seen, hits, key, n, conds.len()));
    }

    /// 試験用: つまみを置く (最初の読みより前に)。
    #[doc(hidden)]
    pub fn spin_test_knobs(&self, knobs: Knobs) {
        assert!(self.live.spin.set(self.spin_new(knobs)).is_ok(), "最初の読みより前に");
    }

    /// 試験用の数え口。
    #[doc(hidden)]
    pub fn spin_test_counters(&self) -> &Counters {
        &self.spin_reg().n
    }

    /// 試験用の読み: 列 via が `v` で列 key が `lo..=hi` の行 (場所)。 `mode` 0 = 全員を引いて列で確かめる、 1 = 宣言した並び、 2 = 木 (無ければ 0 の
    /// 道で読んで払う)。 木から読んだら true。
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn spin_test_read(&self, mode: u8, via: u16, key: u16, v: u32, lo: u64, hi: u64, out: &mut Vec<u32>) -> bool {
        use crate::live::CellReader;
        let (vh, kh) = (&self.himos[via as usize], &self.himos[key as usize]);
        let start = out.len();
        let mut skip = false;
        if mode == 2 {
            let s = self.spin_reg();
            if let Some(t) = s.tree(via, key)
                && s.read(t, v, lo, hi, out).is_some()
            {
                return true;
            }
            vh.build_index_now();
        }
        match (mode == 1).then(|| CellReader::order_arc_into(self, via, key, v, lo, hi, false, out)).flatten() {
            Some(exact) => skip = exact,
            None => CellReader::pull_into(self, via, u64::from(v), out),
        }
        let n = out.len() - start;
        if !skip {
            let mut w = start;
            for r in start..out.len() {
                let e = out[r];
                out[w] = e;
                w += usize::from(kh.get_value(e).is_some_and(|k| lo <= k && k <= hi));
            }
            out.truncate(w);
        }
        if mode == 2 {
            self.spin_charge(via, u64::from(v), key, n, n);
        }
        false
    }
}

/// 木を組む側が engine に頼む事。
struct SpinEnv<'a>(&'a Engine);

impl<'a> crate::deck_spin::Env for SpinEnv<'a> {
    type Held = crate::row_lock::RowWrite<'a>;
    fn rows(&self, via: u16, v: u32) -> Vec<u32> {
        let h = &self.0.himos[via as usize];
        h.build_index_now();
        h.value_barrier(u64::from(v));
        let mut r = Vec::new();
        crate::live::CellReader::pull_into(self.0, via, u64::from(v), &mut r);
        r
    }
    fn hold(&self, e: u32) -> Option<Self::Held> {
        (0..64).find_map(|_| {
            let r = self.0.row_locks.try_write(e);
            if r.is_none() {
                std::hint::spin_loop();
            }
            r
        })
    }
    #[inline]
    fn get(&self, himo: u16, e: u32) -> Option<u64> {
        self.0.himos[himo as usize].get_value(e)
    }
}
