//! engine 側の履歴 (スピン 案 W の試作、 置き場と読みは [`crate::history`])。 宣言・書き手の道からの 1 件・WAL の無い書き込みの
//! 断り・開く時の戻し / 繋ぎ直し / cell との突き合わせ・書き出し・読み。
//!
//! ## 決めたこと (時刻の分からない道)
//! - **WAL の無い session のユーザの書き込みは engine の時計** (`HistCol::now`: 壁時計の ms と、 列の時計 (見た最大) + 1 の大きい方)。
//!   WAL は任意なので、 WAL なしで開くアプリ (`open_standalone` / build phase / schema の `Database::open`) も履歴の列に書ける。
//!   印は付けない (その書き込みの時刻として正しい)。 WAL が無いので電源断の後の足し直しは無く、 履歴は本体と同じく書き出した所まで
//!   (開く時の cell との突き合わせは効く)。 後で WAL 付きで開いた時は WAL の時計を履歴の時計より先へ進める (`observe_history_clock`)
//! - **engine の中の時刻の分からない道は 「遅くとも」 の印** (`OBSERVED`、 呼び手は [`HIST_NO_TIME`] を渡す): 開く時の後始末
//!   (gen.seg の突き合わせで完了させた死・前の住人の残りの cell)、 sync の畳み・改名の分け (sync する DB は宣言を断るので今は通らない)、
//!   開く時の cell との突き合わせ。 時刻は列の時計で、 本当の変更はそれ以前
use super::*;
use crate::history::{self, flag, At, Change, HistCol, HistError};
use enchudb_oplog::Hlc;

/// 突き合わせの足す entry の時刻に立てる 「遅くとも」 の bit (時刻は 2^63 未満)。
const OBSERVED_AT: u64 = 1 << 63;

/// 時刻を運べない engine の中の道が履歴に渡す印 (`ZERO` は WAL の無い session のユーザの書き込み = engine の時計)。
pub(super) const HIST_NO_TIME: Hlc = Hlc { wall: 0, logical: 1, peer: u32::MAX };

impl Engine {
    /// 書き手の道 (`live_set` / `live_remove`、 行の lock の下) から: 列 `h` の場所 `slot` の identity に 1 件足す。 `hlc` が `ZERO`
    /// (時刻を運べない道) なら 「遅くとも」 の印を付けて列の時計で置く。 書き手は糸なしで足すだけ (裏の係と読み手が繋ぐ)。
    pub(super) fn hist_note(&self, h: &HistCol, slot: u32, value: Option<u64>, hlc: Hlc, deleting: bool) {
        // 行の削除は場所の世代を上げる前に cell を落とす (今の住人)。 開く時の後始末 (死んだ場所の残りの cell) は最後の行
        let eid = if deleting { self.last_local_of_slot(slot) } else { self.generations().local(slot) };
        let (time, mut extra) = if hlc == Hlc::ZERO {
            // WAL の無い session のユーザの書き込み: engine の時計 (印なし)
            (h.now(), 0)
        } else if hlc == HIST_NO_TIME {
            let t = h.tick();
            // 後の本当の書き込みの時刻がこれより前にならないように WAL の時計も進める
            if let Some(w) = self.oplog.as_ref() {
                w.observe_hlc(history::unpack(t));
            }
            (t, flag::OBSERVED)
        } else {
            (history::pack(hlc), 0)
        };
        if deleting {
            extra |= flag::DELETE;
        }
        // 詰め直した列の地平以前の時刻の書き込み (WAL の再生): 土台に入っている (詰め直しは確定の線以下で切る: 生きた書き手の時刻は
        // 地平より後)
        if h.trimmed() && extra & flag::OBSERVED == 0 && time <= h.horizon() {
            return;
        }
        // 宣言より前の時刻 (宣言が書き手を止めた時に、 WAL に積んで待っていた書き込み): 地平に寄せて 「遅くとも」 (宣言の時の値の後に並ぶ)
        let (time, extra) = if time <= h.horizon() { (h.horizon(), extra | flag::OBSERVED) } else { (time, extra) };
        if h.note_raw(slot, eid, value, time, extra).is_err() {
            self.record_fault(FaultKind::DiskSpace, "history: cannot grow the history segment — the change is not in the history");
        }
    }

    /// WAL の再生から: record の identity `eid` (世代 | 場所) の書き込みを、 cell が当てたかによらず足す (cell の版数が先に届いた像では
    /// LWW が弾くが、 書き込みは在った)。 同じ時刻の entry は重複で落ちる。
    pub(super) fn hist_replayed(&self, slot: u32, eid: u32, hid: usize, value: Option<u64>, hlc: Hlc, deleting: bool) {
        let Some(h) = self.hist.get(hid) else { return };
        if hlc == Hlc::ZERO {
            return;
        }
        // 地平 (宣言 / 詰め直しの時刻) 以下の書き込みは土台に入っている (詰め直しは確定の線以下で切り、 その前に file を書き出した)
        if history::pack(hlc) <= h.horizon() {
            return;
        }
        let _row = self.row_locks.write(slot);
        if h.note_raw(slot, eid, value, history::pack(hlc), if deleting { flag::DELETE } else { 0 }).is_err() {
            self.record_fault(FaultKind::DiskSpace, "history: cannot grow the history segment — the change is not in the history");
        }
    }

    fn hist_table_of(&self, hid: u16) -> Option<&TableDef> {
        self.himo_table_get(hid as usize).filter(|&t| t != ANONYMOUS_TABLE).and_then(|t| self.tables.get(t as usize))
    }

    /// 列 (紐) に履歴を持たせる (スピン 案 W の試作): 以後の書き込み・外す・行の削除を、 行の identity (eid = 世代 | 場所) ごとの
    /// 集まりに (時刻, 値) で足す。 宣言の時に値のある行は、 その値を宣言の時刻 (地平) で入れる。 宣言したら true、 もう宣言して
    /// あれば false。
    ///
    /// - 書き手の居ない時に呼ぶ (宣言の時の値をなめる間の書き込みは、 順序が前後しうる)
    /// - 時刻は書き込みの WAL の record の HLC。 WAL の無い session の書き込みは engine の時計 (壁時計の ms と列の時計の大きい方)
    /// - 断る: sync する DB (`enable_sync_tables`)・Leaf の列・語を回収する DB の Tag の列・表に属さない紐 / 予約の表の紐・
    ///   packed / memory の DB・readonly
    /// - 宣言は `{db}/tables` (`HIS1`、 ANS1 の後ろ) に保存する。 置き場は `{db}/hist/NNNN.seg` と `NNNN.head.seg`
    pub fn declare_history(&self, himo: &str) -> Result<bool, String> {
        let id = self.himo_id(himo).ok_or_else(|| format!("declare_history: unknown column '{himo}'"))?;
        if self.hist.get(id).is_some() {
            return Ok(false);
        }
        if self.is_readonly() {
            return Err("declare_history: the DB is open readonly; history can only be declared by a writer".into());
        }
        if self.sync_tables_on() || self.sync_tables_enabled() {
            return Err("declare_history: this DB syncs tables between peers (enable_sync), and history does not sync yet".into());
        }
        match self.value_types[id] {
            ValueType::Leaf => return Err(format!("declare_history: '{himo}' is a Leaf column; Leaf values are not kept per row, so they cannot keep history")),
            ValueType::Tag if self.vocab.reclaim_enabled() => {
                return Err(format!("declare_history: '{himo}' is a Tag column of a DB that reclaims unused words; old values would read back as other words"));
            }
            _ => {}
        }
        let Some(t) = self.hist_table_of(id as u16) else {
            return Err(format!("declare_history: '{himo}' does not belong to a table (history is per table row)"));
        };
        if t.is_reserved() {
            return Err(format!("declare_history: '{himo}' belongs to a reserved (internal) table"));
        }
        let Backing::Segments(set) = &self.backing else {
            return Err("declare_history: history is kept in files next to the DB; a packed or in-memory DB cannot keep history".into());
        };
        let horizon = match self.oplog.as_ref() {
            Some(w) => history::pack(w.mint_hlc()),
            None => {
                let ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0);
                history::pack(Hlc { wall: ms, logical: 0, peer: 0 })
            }
        };
        let col = HistCol::create(set.dir(), id as u16, horizon, self.max_entities()).map_err(|e| format!("declare_history: {e}"))?;
        {
            // 列の書き手を止める (レビュー 1 回目の 5: 前は書き手と並んで走り、 走査の後・登録の前の書き込みを落とした)。 止めている間に
            // 宣言の時の値を入れて登録する。 止める前に 「履歴なし」 を見て止まった書き手は、 cell を書いた後に見直して足す (`live_set`)
            let _w = self.himos[id].write_guard();
            let mut cells = Vec::new();
            self.himos[id].for_each_set_cell(|slot, v| cells.push((slot, v)));
            for (slot, v) in cells {
                if !self.entities.is_live(slot) {
                    continue;
                }
                col.note_raw(slot, self.generations().local(slot), Some(v), horizon, flag::BASE).map_err(|e| format!("declare_history: {e}"))?;
            }
            // 宣言の時の値を繋いでから登録する (係は登録で動き出す)
            col.catch_up();
            col.write_out(true).map_err(|e| format!("declare_history: {e}"))?;
            self.hist.insert(col);
        }
        self.try_persist_tables();
        Ok(true)
    }

    /// 履歴 ([`declare_history`](Self::declare_history)) を外す。 外したら true。 置き場の file は消す (開いている間の map は残る)。
    pub fn drop_history(&self, himo: &str) -> Result<bool, String> {
        let id = self.himo_id(himo).ok_or_else(|| format!("drop_history: unknown himo '{himo}'"))?;
        if !self.hist.remove(id) {
            return Ok(false);
        }
        self.try_persist_tables();
        if let Backing::Segments(set) = &self.backing {
            for p in HistCol::paths(set.dir(), id as u16) {
                let _ = std::fs::remove_file(&p);
            }
        }
        Ok(true)
    }

    /// 履歴を宣言した紐の名前 (紐の番号の順)。
    pub fn history_declarations(&self) -> Vec<String> {
        self.hist.declared().into_iter().map(|h| self.himo_name_at(h as usize).unwrap_or_default().to_string()).collect()
    }

    /// `{db}/tables` に書く宣言 (紐, 地平)。
    pub(super) fn hist_decls_raw(&self) -> Vec<HistDecl> {
        self.hist.cols().into_iter().map(|c| (c.hid, c.horizon(), c.keep_ms())).collect()
    }

    /// 開く時 (`{db}/tables` を読んだ後、 WAL の再生の前): 列の file を開く。 きれいに閉じなかった後は鎖を entry から繋ぎ直し
    /// (再生の重複落としが鎖を引く)、 再生の後に cell と突き合わせる印を立てる。 開けない宣言は警告して捨てる。
    pub(super) fn restore_history(&self, decls: Vec<HistDecl>, readonly: bool) {
        let Backing::Segments(set) = &self.backing else { return };
        let unclean = self.himo_reg.rebuilt_on_load || self.generations().session_dirty();
        for (h, horizon, keep) in decls {
            if self.himos.get(h as usize).is_none() {
                eprintln!("warning: dropped a stored history declaration (himo {h}): no such himo");
                continue;
            }
            match HistCol::open(set.dir(), h, self.max_entities(), readonly) {
                Ok(c) => {
                    if c.horizon() != horizon {
                        eprintln!("warning: history of himo {h}: the horizon in the file differs from the declaration");
                    }
                    c.set_keep_ms(keep);
                    let c = self.hist.insert(c);
                    // 書き手で開いた: heads の file を外す (閉じる時に置き直す。 レビュー 1 回目の 2)
                    if !readonly {
                        let _ = std::fs::remove_file(c.unlink_heads_file());
                    }
                    // heads を file から戻せなかった (きれいに閉じていない / 置く前に落ちた) 時も繋ぎ直す。 readonly は繋ぎ直せない
                    // (entry を書く) ので、 その process の読みは鎖の頭を持たない (試作の限り)
                    if readonly && c.heads_stale() {
                        eprintln!("warning: history of himo {h}: heads were not stored at the last close; readonly reads see no history");
                    }
                    let a = std::time::Instant::now();
                    if (unclean || c.heads_stale())
                        && !readonly
                        && let Err(e) = c.relink(|eid| self.generations().split(eid).0)
                    {
                        eprintln!("warning: history of himo {h}: relink failed: {e}");
                    }
                    if std::env::var_os("ENCHU_HIST_TIMING").is_some() {
                        eprintln!("[hist timing] restore relink {:.0} ms", a.elapsed().as_secs_f64() * 1e3);
                    }
                }
                Err(e) => eprintln!("warning: dropped a stored history declaration (himo {h}): {e}"),
            }
        }
        if unclean && !readonly && self.hist.any() {
            self.hist.repair.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    /// 開く道の終わり (WAL の再生と後始末の後、 書き出しの前): きれいに閉じなかった後なら、 宣言した列ごとに cell と集まりの最新を
    /// 突き合わせて揃える ([`Self::reconcile_history`])。 再生や突き合わせが鎖に時刻の戻る entry を足したら繋ぎ直す。
    pub(super) fn settle_history_at_open(&self) {
        if !self.hist.any() || self.is_readonly() {
            return;
        }
        let repair = self.hist.repair.swap(false, std::sync::atomic::Ordering::AcqRel);
        let timing = std::env::var_os("ENCHU_HIST_TIMING").is_some();
        for h in self.hist.cols() {
            // 再生で足した entry を繋ぐ
            let a = std::time::Instant::now();
            h.catch_up();
            let b = std::time::Instant::now();
            if repair {
                self.reconcile_history(&h);
            }
            let c = std::time::Instant::now();
            let relink = h.needs_relink();
            if relink
                && let Err(e) = h.relink(|eid| self.generations().split(eid).0)
            {
                eprintln!("warning: history of himo {}: relink failed: {e}", h.hid);
            }
            if timing {
                let ms = |x: std::time::Instant, y: std::time::Instant| (y - x).as_secs_f64() * 1e3;
                let d = std::time::Instant::now();
                eprintln!("[hist timing] settle: catch_up {:.0} ms, reconcile {:.0} ms, relink again ({relink}) {:.0} ms", ms(a, b), ms(b, c), ms(c, d));
            }
        }
    }

    /// cell (今の値) と集まりの最新を場所ごとに突き合わせる (電源断の後。 門に頼らず開く時に揃える)。 cell が正しい:
    ///
    /// - 生きている行: 最新の entry の値 = cell の値 なら何もしない。 食い違えば cell の値を 「遅くとも」 で 1 件足す。 entry は外さない
    ///   (entry だけ届いた書き込みも手元で在った書き込み)。 時刻は cell の版数が最新の entry より後ならそれ、 でなければ時計
    /// - 死んだ場所: 最後の行の最新の entry に値が残っていれば、 削除の 「遅くとも」 の entry を足す (時刻は tombstone の版数があれば
    ///   それ)
    fn reconcile_history(&self, h: &HistCol) {
        let hid = h.hid as usize;
        let Some(t) = self.hist_table_of(h.hid) else { return };
        let has_ver = self.has_cell_version();
        // (場所, eid, 値, 時刻 (None = 遅くとも), 削除)
        type Append = (u32, u32, Option<u64>, Option<u64>, bool);
        let mut appends: Vec<Append> = Vec::new();
        for slot in 0..self.max_entities() {
            if !t.contains(slot) {
                continue;
            }
            let live = self.entities.is_live(slot);
            let eid = if live { self.generations().local(slot) } else { self.last_local_of_slot(slot) };
            // 前の住人 (今 / 最後の行より前) は消えている: 最新に値が残っていれば削除の 「遅くとも」 を足す (削除の record が再生で
            // 当たらない像: 場所の使い回しまで届いた本体に、 前の住人の削除の entry だけ届かなかった)。 時刻は次の住人の最初の時刻
            let res = h.residents(slot);
            for (i, &(r, v, last, _)) in res.iter().enumerate() {
                if r == eid || v.is_none() {
                    continue;
                }
                let next_first = i.checked_sub(1).map(|j| res[j].3).filter(|&nf| nf > last);
                appends.push((slot, r, None, next_first.map(|nf| nf | OBSERVED_AT), true));
            }
            let want = if live { self.himos[hid].get_value(slot) } else { None };
            let top = h.latest_value(slot, eid);
            match top {
                Some((v, _)) if v == want => continue,
                None if want.is_none() => continue,
                _ => {}
            }
            if !live {
                let tomb = self.tombstone_version_of(slot);
                let at = (tomb != Hlc::ZERO).then(|| history::pack(tomb) | OBSERVED_AT).filter(|&x| top.is_some_and(|(_, tt)| x & !OBSERVED_AT > tt));
                appends.push((slot, eid, None, at, true));
                continue;
            }
            // 外さずに足すだけ: entry だけ届いた書き込みも手元で在った書き込み。 cell の値を 「遅くとも」 で足す (時刻は cell の版数が
            // 最新の entry より後ならそれ、 でなければ時計)。 前は cell の版数より新しい entry / cell と同じ値より新しい entry を外していたが、
            // 書き出しをしない像では cell の版数や値が別の書き込み (使い回しで消した版数・別の住人の値) を指すことがあり、 書き出しの済んだ
            // entry まで外した
            let ver = if has_ver { self.version_of(slot, h.hid) } else { Hlc::ZERO };
            let at = (ver != Hlc::ZERO)
                .then(|| history::pack(ver))
                .filter(|&vt| top.is_none_or(|(_, tt)| vt > tt))
                .map(|vt| vt | OBSERVED_AT);
            appends.push((slot, eid, want, at, false));
        }
        if appends.is_empty() && !h.needs_relink() {
            return;
        }
        if h.needs_relink()
            && let Err(e) = h.relink(|eid| self.generations().split(eid).0)
        {
            eprintln!("warning: history of himo {}: relink failed: {e}", h.hid);
            return;
        }
        for (slot, eid, value, at, deleting) in appends {
            let (time, mut extra) = match at {
                Some(x) if x & OBSERVED_AT != 0 => (x & !OBSERVED_AT, flag::OBSERVED),
                Some(x) => (x, 0),
                None => (h.tick(), flag::OBSERVED),
            };
            if deleting {
                extra |= flag::DELETE;
            }
            let _ = h.note_raw(slot, eid, value, time, extra);
        }
        h.catch_up();
    }

    /// WAL を付ける時 (`spawn_consumer_with_oplog`): WAL の時計を、 宣言した列の時計 (見た最大の時刻) より先へ進める。
    pub(super) fn observe_history_clock(&self, wal: &enchudb_oplog::oplog::OpLog) {
        if !self.hist.any() {
            return;
        }
        let top = self.hist.cols().into_iter().map(|h| h.clock()).max().unwrap_or(0);
        wal.observe_hlc(history::unpack(top));
    }

    /// きれいに閉じる時 (`sync_and_mark_clean_with` の closing、 書き手の居ない所): 宣言した列ごとに場所の最新 (heads) を file に置く。
    /// 置けなければ次に開く時に entry から作り直す (遅くなるだけ)。
    pub(super) fn persist_history_heads(&self) {
        if !self.hist.any() || self.is_readonly() {
            return;
        }
        for h in self.hist.cols() {
            // 場所ごとの最新を置く前に末尾まで繋ぐ
            h.catch_up();
            if let Err(e) = h.persist_heads() {
                eprintln!("warning: history of himo {}: heads not stored ({e}); the next open rebuilds them", h.hid);
            }
        }
    }

    /// 本体の書き出しの最後 (`write_out_body`): 宣言した列の置き場を書き出す (`all` = 全域)。
    pub(super) fn write_out_history(&self, all: bool) -> io::Result<()> {
        if !self.hist.any() {
            return Ok(());
        }
        for h in self.hist.cols() {
            if all || h.has_dirty() {
                h.write_out(all)?;
            }
        }
        Ok(())
    }

    fn hist_col(&self, himo: &str) -> Result<history::HistPin<'_>, HistError> {
        let h = self.himo_id(himo).and_then(|id| self.hist.pin(id)).ok_or(HistError::NotDeclared)?;
        if self.is_readonly() && h.heads_stale() {
            return Err(HistError::Unavailable);
        }
        Ok(h)
    }

    /// 控えの間隔の下限 K (差分の数、 測り用。 既定 1024)。 作った並びは今の K のまま (次に作る並びから効く)。
    #[doc(hidden)]
    pub fn history_set_kmin(&self, himo: &str, kmin: usize) -> Result<(), HistError> {
        self.hist_col(himo)?.set_e_kmin(kmin);
        Ok(())
    }

    /// 値 `values` のデッキの差分の並びを 1 回の走査でまとめて作る (最初に見る値がいくつもある時に、 値ごとに全部をなめずに済む)。
    /// 作った数を返す。
    #[doc(hidden)]
    pub fn history_observe(&self, himo: &str, values: &[u64]) -> Result<usize, HistError> {
        let h = self.hist_col(himo)?;
        h.drain();
        Ok(h.observe_e(values))
    }

    /// 測り用: 作ったデッキの差分の並び・控えを捨てる (memory を返す。 次に見た時に作り直す)。
    #[doc(hidden)]
    pub fn history_forget_decks(&self, himo: &str) -> Result<(), HistError> {
        self.hist_col(himo)?.forget_all_decks();
        Ok(())
    }

    /// 切り分け用: 案 E の係を止める / 動かす、 周期 (µs) と動き出す遅れ (件) を変える。
    #[doc(hidden)]
    pub fn history_tune_linker(&self, himo: &str, run: bool, period_us: Option<u64>, start: Option<u32>) -> Result<(), HistError> {
        let id = self.himo_id(himo).ok_or(HistError::NotDeclared)?;
        self.hist.get(id).ok_or(HistError::NotDeclared)?;
        self.hist.tune_linker(id, run, period_us, start);
        Ok(())
    }

    /// 切り分け用: 履歴の列の欄の offset。
    #[doc(hidden)]
    pub fn history_layout() -> Vec<(&'static str, usize)> {
        history::HistCol::layout()
    }

    /// 測り用: 案 E の値ごとの (値, 差分の数, 差分の容量, 控えの数, 控えの eid の数の合計)。
    #[doc(hidden)]
    pub fn history_e_deck_detail(&self, himo: &str) -> Result<Vec<history::DeckDetail>, HistError> {
        Ok(self.hist_col(himo)?.e_deck_detail())
    }

    /// 測り用: entry の file の待ちの重ならない random な読み 1 回の ns (`HistCol::probe_dependent_reads`)。
    #[cfg(feature = "spin-w-bench")]
    #[doc(hidden)]
    pub fn history_probe_dependent_reads(&self, himo: &str, n: u32) -> Result<f64, HistError> {
        Ok(self.hist_col(himo)?.probe_dependent_reads(n))
    }

    /// 試験用 (crashsim の build だけ): 列 `himo` の engine の時計 (WAL の無い書き込みの時刻) を壁時計より `ms` 先に出す。
    #[cfg(feature = "crashsim")]
    #[doc(hidden)]
    pub fn history_test_skew_clock(&self, himo: &str, ms: u64) -> Result<(), HistError> {
        self.hist_col(himo)?.test_skew_clock(ms);
        Ok(())
    }

    /// heads に予約した場所の数 (2^32 = 全部。 小さければ OS が大きな予約を断って予約し直した)。
    #[doc(hidden)]
    pub fn history_heads_reserved(&self, himo: &str) -> Result<u64, HistError> {
        Ok(self.hist_col(himo)?.heads_reserved_slots())
    }

    /// 試験用 (crashsim の build だけ): 列 `himo` の次の 1 回の cell の書き込みを書けなかった事にする (履歴は cell の値に戻す道を通る)。
    #[cfg(feature = "crashsim")]
    #[doc(hidden)]
    pub fn history_test_fail_next_cell_write(&self, himo: &str) -> Result<(), HistError> {
        self.hist_col(himo)?.test_fail_next_cell_write();
        Ok(())
    }

    /// 調べ用: 行 `eid` の entry を位置の順に全部。
    #[doc(hidden)]
    pub fn history_raw(&self, eid: enchudb_oplog::EntityId, himo: &str) -> Vec<(u32, u32, u32, u32, u64, u64)> {
        let h = self.himo_id(himo).and_then(|id| self.hist.get(id)).unwrap();
        h.raw_entries(enchudb_oplog::eid_local(eid))
    }

    /// (係の今の遅れ, 前に聞いてからの遅れの最大, 差分の並びの memory)。
    #[doc(hidden)]
    pub fn history_e_stats(&self, himo: &str) -> Result<(u32, u32, usize), HistError> {
        let h = self.himo_id(himo).and_then(|id| self.hist.get(id)).ok_or(HistError::NotDeclared)?;
        Ok(h.e_stats())
    }

    /// 列 `himo` の場所ごとの最新を、 開く時に file から戻せたか (試験用: 戻せなければ entry から繋ぎ直した)。
    #[doc(hidden)]
    pub fn history_heads_loaded(&self, himo: &str) -> Result<bool, HistError> {
        Ok(self.hist_col(himo)?.heads_loaded())
    }

    /// 行 `eid` (世代 | 場所) の列 `himo` の、 時点 `t` (`history::pack` した HLC) の値。 地平より前は `TooOld`。 場所が使い回された後も、
    /// 前の住人の eid で前の住人の値を読む。
    pub fn value_at(&self, eid: enchudb_oplog::EntityId, himo: &str, t: u64) -> Result<At, HistError> {
        let h = self.hist_col(himo)?;
        let local = enchudb_oplog::eid_local(eid);
        Ok(h.value_at(self.slot_unchecked(eid), local, t)?)
    }

    /// 行 `eid` の列 `himo` の `n` 回目の変更 (宣言の時の値 / 最初の書き込み = 0)。
    pub fn value_at_seq(&self, eid: enchudb_oplog::EntityId, himo: &str, n: u32) -> Result<Option<Change>, HistError> {
        let h = self.hist_col(himo)?;
        Ok(h.at_seq(self.slot_unchecked(eid), enchudb_oplog::eid_local(eid), n))
    }

    /// 行 `eid` の列 `himo` の変更の一覧 (古い順)。
    pub fn history(&self, eid: enchudb_oplog::EntityId, himo: &str) -> Result<Vec<Change>, HistError> {
        let h = self.hist_col(himo)?;
        Ok(h.history(self.slot_unchecked(eid), enchudb_oplog::eid_local(eid)))
    }

    /// 時点 `t` に列 `himo` が `value` だった行 (eid、 順不同)。 値ごとに、 最初に見た時に差分の並びを作り、 後は裏の係が足す。
    pub fn pull_at(&self, himo: &str, value: u64, t: u64) -> Result<Vec<enchudb_oplog::EntityId>, HistError> {
        let h = self.hist_col(himo)?;
        // 今 (列の時計) 以後の時点のデッキは今の円柱そのもの (cell = 集まりの最新)。 差分の並びを読まない
        h.drain();
        // 今の円柱の近道 (t ≥ 時計) は外した: cell を書いた後・entry を足す前に読むと後の変更を含み、 entry が足された後は消えた (レビュー
        // 1 回目の 6)。 今は entry を cell より先に足し、 確定の線 (`history_clock`) 以下の時点の答えは後から変わらない
        let peer = self.peer_id();
        Ok(h.pull_at_e(value, t)?.into_iter().map(|l| enchudb_oplog::make_eid(peer, l)).collect())
    }

    /// 列 `himo` の確定の線: この時刻以下の時点の読み (`value_at` / `pull_at`) は後から変わらない。 書きかけが無ければ見た最大の時刻
    /// (= 今)。 書き手が並んで書き続ける間は遅れうる。
    pub fn history_clock(&self, himo: &str) -> Result<u64, HistError> {
        Ok(self.hist_col(himo)?.settled())
    }

    /// 列 `himo` の履歴の大きさ: (entry の数 (外した物を除く), 「遅くとも」 の entry の数, entry の segment の byte, heads の byte)。
    pub fn history_stats(&self, himo: &str) -> Result<(u64, u64, u64, u64), HistError> {
        let h = self.hist_col(himo)?;
        let (n, obs) = h.counts();
        let (eb, hb) = h.disk_bytes();
        Ok((n, obs, eb, hb))
    }

    /// 列 `himo` の地平 (`history::pack` した時刻): これより前の時点の読みは `TooOld`。
    pub fn history_horizon(&self, himo: &str) -> Result<u64, HistError> {
        Ok(self.hist_col(himo)?.horizon())
    }

    /// 列 `himo` の残す長さ (ms、 0 = 全部残す) を決めて宣言に置く。 古い entry を捨てるのは [`Self::history_trim`] /
    /// [`Self::history_maintain`] (置いただけでは捨てない)。
    pub fn history_set_keep(&self, himo: &str, keep_ms: u64) -> Result<(), HistError> {
        self.hist_col(himo)?.set_keep_ms(keep_ms);
        self.try_persist_tables();
        Ok(())
    }

    /// 列 `himo` を残す長さ (`history_set_keep`) で詰め直す: 今 − 残す長さ より古い entry を捨てる。 残す長さが 0 なら何もしない (None)。
    pub fn history_trim(&self, himo: &str) -> Result<Option<TrimReport>, String> {
        let keep = self.hist_col(himo).map_err(|e| format!("history_trim: {e:?}"))?.keep_ms();
        if keep == 0 {
            return Ok(None);
        }
        self.history_trim_to(himo, history::pack(Hlc { wall: now_ms().saturating_sub(keep), logical: 0, peer: 0 }))
    }

    /// 残す長さを決めた列のうち、 地平が 今 − 残す長さ × 1.25 より古い列を詰め直す (1 回で残す長さの 1/4 ほどを捨てる: 毎回全部を
    /// 書き直さない)。 詰め直した列の報告。
    pub fn history_maintain(&self) -> Vec<(String, TrimReport)> {
        let mut out = Vec::new();
        for hid in self.hist.declared() {
            let name = self.himo_name_at(hid as usize).unwrap_or_default().to_string();
            let Some(c) = self.hist.pin(hid as usize) else { continue };
            let keep = c.keep_ms();
            let horizon_ms = history::unpack(c.horizon()).wall;
            drop(c);
            if keep == 0 || horizon_ms + keep + keep / 4 >= now_ms() {
                continue;
            }
            match self.history_trim(&name) {
                Ok(Some(r)) => out.push((name, r)),
                Ok(None) => {}
                Err(e) => eprintln!("warning: history of {name}: trim failed: {e}"),
            }
        }
        out
    }

    /// 列 `himo` の時点 `t` (`history::pack`) より古い entry を捨てる (詰め直し)。 新しい地平は `t` と確定の線の小さい方: 各行の
    /// 地平の時点の値を土台 (`BASE`) にし、 地平より新しい entry だけを新しい file に写して入れ替える。 地平より前を問うと `TooOld`。
    ///
    /// 1. 書き手を止めずに、 前の列の鎖から土台を作り、 繋いだ所までを写して書き出す
    /// 2. 列の書き手を止めて (`write_guard`)、 残りの末尾を写し、 file の名前を付け替えて列を入れ替える
    /// 3. 書き手を放した後、 前の列を読む読み手と、 入れ替えの前に始めた書き手 (WAL の無い書き手は止める前に entry を足す) が居なく
    ///    なるのを待ち、 遅れて足された entry を写す。 その間は新しい列の確定の線を止める。 前の列を捨てる (disk が返る)
    pub fn history_trim_to(&self, himo: &str, t: u64) -> Result<Option<TrimReport>, String> {
        let id = self.himo_id(himo).ok_or_else(|| format!("history_trim: unknown himo '{himo}'"))?;
        if self.is_readonly() {
            return Err("history_trim: the engine is readonly".into());
        }
        let Backing::Segments(set) = &self.backing else {
            return Err("history_trim: a packed / memory DB has no history".into());
        };
        let _one = self.hist.trim_lock.lock().unwrap_or_else(|p| p.into_inner());
        let old = self.hist.pin(id).ok_or_else(|| format!("history_trim: '{himo}' has no history"))?;
        if old.heads_stale() {
            return Err("history_trim: heads are not rebuilt".into());
        }
        let h = t.min(old.settled());
        if h <= old.horizon() {
            return Ok(None);
        }
        let slot_of = |eid: u32| self.generations().split(eid).0;
        let mut r = TrimReport { horizon: h, entries_before: old.len(), bytes_before: old.disk_allocated(), ..Default::default() };
        let io = |e: std::io::Error| format!("history_trim: {e}");
        let new = HistCol::create_trim(set.dir(), id as u16, h, self.max_entities()).map_err(io)?;
        let t0 = std::time::Instant::now();
        let (mut q, bases) = old.trim_bases(&new, h, slot_of).map_err(io)?;
        r.bases = bases;
        // 作る間に足された末尾を、 書き手を止めずに追いかける (止めて写す分を小さくする)。 繋いだ所までを写す
        let chase = std::time::Instant::now();
        loop {
            old.catch_up();
            let upto = old.linked_upto();
            // 残りが小さくなるまで (書き手が写すより速く書き続ける時は 2 秒で打ち切り、 残りを止めて写す)
            if upto.saturating_sub(q) < 4096 || chase.elapsed() > std::time::Duration::from_secs(2) {
                break;
            }
            r.chase_rounds += 1;
            old.trim_copy(&new, q, upto, h, slot_of).map_err(io)?;
            q = upto;
            new.catch_up();
        }
        new.catch_up();
        new.write_out(true).map_err(io)?;
        r.build_ms = t0.elapsed().as_secs_f64() * 1e3;
        let t1 = std::time::Instant::now();
        let (prev, parity, l) = {
            let _w = self.himos[id].write_guard();
            let l = old.len();
            r.stall_entries = old.trim_copy(&new, q, l, h, slot_of).map_err(io)?;
            new.catch_up();
            new.trim_adopt(&old);
            new.write_out(false).map_err(io)?;
            new.trim_install(&old).map_err(io)?;
            new.trim_hold();
            let (prev, parity) = self.hist.replace(id, new).ok_or("history_trim: the declaration went away")?;
            (prev, parity, l)
        };
        r.stall_ms = t1.elapsed().as_secs_f64() * 1e3;
        drop(old);
        let t2 = std::time::Instant::now();
        self.hist.wait_readers(id, parity);
        prev.wait_writers();
        {
            let cur = self.hist.pin(id).ok_or("history_trim: the declaration went away")?;
            let late = prev.trim_copy(&cur, l, prev.len(), h, slot_of);
            cur.trim_release();
            late.map_err(io)?;
            cur.catch_up();
            cur.write_out(false).map_err(io)?;
            r.entries_after = cur.len();
        }
        self.hist.retire(prev);
        HistCol::trim_unlink_old(set.dir(), id as u16);
        if let Some(cur) = self.hist.pin(id) {
            r.bytes_after = cur.disk_allocated();
        }
        r.tail_ms = t2.elapsed().as_secs_f64() * 1e3;
        self.try_persist_tables();
        Ok(Some(r))
    }
}

/// 詰め直し ([`Engine::history_trim_to`]) の報告。
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct TrimReport {
    /// 新しい地平
    pub horizon: u64,
    pub entries_before: u32,
    pub entries_after: u32,
    /// 足した土台の数
    pub bases: u64,
    /// entry の file の disk の上の大きさ (割り当てた block)
    pub bytes_before: u64,
    pub bytes_after: u64,
    /// 書き手を止めずに作った時間
    pub build_ms: f64,
    /// 書き手を止めた時間 (止めるのを待つ間を含む)
    pub stall_ms: f64,
    /// 放した後の待ちと遅れた entry の写し
    pub tail_ms: f64,
    /// 書き手を止めずに末尾を追いかけた回数
    pub chase_rounds: u32,
    /// 書き手を止めて写した entry の数
    pub stall_entries: u64,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}
