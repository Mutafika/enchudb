//! engine 側の履歴 (列の履歴、 置き場と読みは [`crate::history`])。 宣言・書き手の道からの 1 件・WAL の無い書き込みの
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
        // 詰め直した列の始まり以前の時刻の書き込み (WAL の再生): 土台に入っている (詰め直しは確定の線以下で切る: 生きた書き手の時刻は
        // 始まりより後)
        if h.trimmed() && extra & flag::OBSERVED == 0 && time <= h.horizon() {
            return;
        }
        // 宣言より前の時刻 (宣言が書き手を止めた時に、 WAL に積んで待っていた書き込み): 始まりに寄せて 「遅くとも」 (宣言の時の値の後に並ぶ)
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
        // 始まり (宣言 / 詰め直しの時刻) 以下の書き込みは土台に入っている (詰め直しは確定の線以下で切り、 その前に file を書き出した)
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

    /// 列 (紐) に履歴を持たせる (SQL:2011 の system-versioned の列): 以後の書き込み・外す・行の削除を、 行の identity (eid = 世代 | 場所) ごとの
    /// 集まりに (時刻, 値) で足す。 宣言の時に値のある行は、 その値を宣言の時刻 (始まり) で入れる。 宣言したら true、 もう宣言して
    /// あれば false。
    ///
    /// - 書き手の居ない時に呼ぶ (宣言の時の値をなめる間の書き込みは、 順序が前後しうる)
    /// - 時刻は書き込みの WAL の record の HLC。 WAL の無い session の書き込みは engine の時計 (壁時計の ms と列の時計の大きい方)
    /// - 断る: sync する DB (`enable_sync_tables`)・Leaf の列・語を回収する DB の Tag の列・表に属さない紐 / 予約の表の紐・
    ///   packed / memory の DB・readonly
    /// - 宣言のある DB は format v16 (0.38 以前の binary は開かない)。 宣言を全部外すと ([`Self::drop_history`]) 元の format に戻る
    /// - 宣言は `{db}/tables` (`HIS1`、 ANS1 の後ろ) に保存する。 置き場は `{db}/hist/NNNN.seg` と `NNNN.head.seg`
    pub fn declare_history(&self, himo: &str) -> Result<bool, String> {
        self.declare_history_with_sections(himo, history::DEFAULT_SECTION_SHIFT)
    }

    /// [`Self::declare_history`] の、 区間の大きさ (entry 2^`shift` 件、 `history::MIN_SECTION_SHIFT` 以上) を決める版 (試験・測り用。
    /// 古い履歴は区間ごと捨てる)。
    #[doc(hidden)]
    pub fn declare_history_with_sections(&self, himo: &str, shift: u32) -> Result<bool, String> {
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
        #[cfg(target_arch = "wasm32")]
        {
            let _ = shift;
            return Err("declare_history: history is kept in files next to the DB, which wasm does not have".into());
        }
        #[cfg(not(target_arch = "wasm32"))]
        let Backing::Segments(set) = &self.backing else {
            return Err("declare_history: history is kept in files next to the DB; a packed or in-memory DB cannot keep history".into());
        };
        #[cfg(not(target_arch = "wasm32"))]
        self.declare_history_in(id, set.dir(), shift)
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn declare_history_in(&self, id: usize, dir: &std::path::Path, shift: u32) -> Result<bool, String> {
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
        let col = HistCol::create_with(dir, id as u16, horizon, self.max_entities(), shift).map_err(|e| format!("declare_history: {e}"))?;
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
            // 宣言 (`HIS1`) を書く前に version を上げる (旧 binary に開かせない)。 上げた後・宣言を書く前に落ちても、 次に書き手で
            // 開いた時に宣言が無ければ戻す (`settle_history_version`)
            self.stamp_history_version(true).map_err(|e| format!("declare_history: {e}"))?;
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
        let persisted = self.try_persist_tables();
        // 宣言を全部外したら version を上げる前に戻す (旧 binary で開ける)。 宣言 (`tables`) を書けなかった時は戻さない
        // (`HIS1` が残る DB を旧 binary に開かせない。 次に書き手で開いた時に合わせる)
        if !self.hist.any() && persisted {
            self.stamp_history_version(false).map_err(|e| format!("drop_history: {e}"))?;
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Backing::Segments(set) = &self.backing {
            HistCol::remove_files(set.dir(), id as u16);
        }
        Ok(true)
    }

    /// header の version を履歴の宣言に合わせる: `on` なら v16 (上げる前の version を控える)、 でなければ控えた version に戻す。
    /// 既に合っていれば何もしない。 header の他の書き手 (紐の定義・枠の伸ばし・世代への移り) と並べる。
    pub(super) fn stamp_history_version(&self, on: bool) -> io::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if matches!(self.backing, Backing::Segments(_)) {
            let _def = self.himo_def_lock.lock().unwrap_or_else(|p| p.into_inner());
            // header は backing 越しに書く。 書き込みの lock で header の他の書き手 (layout を書きで取る) と並べる
            #[allow(clippy::readonly_write_lock)]
            let layout = self.layout.write().unwrap();
            let buf = self.backing.header_mut(layout.header_size);
            let cur = u32::from_le_bytes(buf[H_VERSION..H_VERSION + 4].try_into().unwrap());
            if on == (cur == FILE_VERSION_HISTORY) {
                return Ok(());
            }
            if on {
                buf[H_HISTORY_BELOW..H_HISTORY_BELOW + 4].copy_from_slice(&cur.to_le_bytes());
                buf[H_VERSION..H_VERSION + 4].copy_from_slice(&FILE_VERSION_HISTORY.to_le_bytes());
            } else {
                let below = u32::from_le_bytes(buf[H_HISTORY_BELOW..H_HISTORY_BELOW + 4].try_into().unwrap());
                buf[H_VERSION..H_VERSION + 4].copy_from_slice(&below.clamp(FILE_VERSION, FILE_VERSION_GEN).to_le_bytes());
                buf[H_HISTORY_BELOW..H_HISTORY_BELOW + 4].fill(0);
            }
            write_header_crc(buf);
            self.backing.flush_header(layout.header_size)?;
        }
        let _ = on;
        Ok(())
    }

    /// 開く道の終わり (書き手): version を宣言に合わせる (宣言を version に刻む前の形で作った DB / 上げた後・宣言を書く前に落ちた DB)。
    pub(super) fn settle_history_version(&self) {
        if self.is_readonly() {
            return;
        }
        if let Err(e) = self.stamp_history_version(self.hist.any()) {
            eprintln!("warning: history: cannot set the file version for the history declarations: {e}");
        }
    }

    /// 履歴を宣言した紐の名前 (紐の番号の順)。
    pub fn history_declarations(&self) -> Vec<String> {
        self.hist.declared().into_iter().map(|h| self.himo_name_at(h as usize).unwrap_or_default().to_string()).collect()
    }

    /// `{db}/tables` に書く宣言 (紐, 始まり)。
    pub(super) fn hist_decls_raw(&self) -> Vec<HistDecl> {
        self.hist.cols().into_iter().map(|c| (c.hid, c.declared_horizon())).collect()
    }

    /// 開く時 (`{db}/tables` を読んだ後、 WAL の再生の前): 列の file を開く。 きれいに閉じなかった後は鎖を entry から繋ぎ直し
    /// (再生の重複落としが鎖を引く)、 再生の後に cell と突き合わせる印を立てる。 開けない宣言は警告して捨てる。
    pub(super) fn restore_history(&self, decls: Vec<HistDecl>, readonly: bool) {
        #[cfg(target_arch = "wasm32")]
        let _ = (decls, readonly);
        #[cfg(not(target_arch = "wasm32"))]
        self.restore_history_in(decls, readonly);
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn restore_history_in(&self, decls: Vec<HistDecl>, readonly: bool) {
        let Backing::Segments(set) = &self.backing else { return };
        let unclean = self.himo_reg.rebuilt_on_load || self.generations().session_dirty();
        for (h, horizon) in decls {
            if self.himos.get(h as usize).is_none() {
                eprintln!("warning: dropped a stored history declaration (himo {h}): no such himo");
                continue;
            }
            match HistCol::open(set.dir(), h, self.max_entities(), readonly) {
                Ok(c) => {
                    if c.declared_horizon() != horizon {
                        eprintln!("warning: history of himo {h}: the horizon in the file differs from the declaration");
                    }
                    let c = self.hist.insert(c);
                    // heads は きれいに閉じた時の土台 + 書き出しごとの差分の log で 「最後に書き出した印」 まで戻る。 書き手で開いた時は、
                    // 印より後の entry を繋ぎ直す (戻せなければ全部を繋ぎ直す)。 readonly は繋ぎ直せない (entry を書く) ので、 印が末尾で
                    // なければその process の読みは答えない
                    if readonly && c.heads_stale() {
                        eprintln!("warning: history of himo {h}: heads are not up to date (the writer did not close cleanly); readonly reads see no history");
                    }
                    let a = std::time::Instant::now();
                    if !readonly {
                        match c.finish_open(|eid| self.generations().split(eid).0) {
                            Ok((n, full)) => {
                                if std::env::var_os("ENCHU_HIST_TIMING").is_some() {
                                    eprintln!(
                                        "[hist timing] restore: {} {n} entries, {:.0} ms",
                                        if full { "full relink" } else { "relink after the mark" },
                                        a.elapsed().as_secs_f64() * 1e3
                                    );
                                }
                            }
                            Err(e) => eprintln!("warning: history of himo {h}: relink failed: {e}"),
                        }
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
        self.settle_history_version();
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
            if relink {
                if let Err(e) = h.relink(|eid| self.generations().split(eid).0) {
                    eprintln!("warning: history of himo {}: relink failed: {e}", h.hid);
                } else if let Err(e) = h.rebase() {
                    eprintln!("warning: history of himo {}: heads not stored after relink: {e}", h.hid);
                }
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
        if h.needs_relink() {
            if let Err(e) = h.relink(|eid| self.generations().split(eid).0) {
                eprintln!("warning: history of himo {}: relink failed: {e}", h.hid);
                return;
            }
            let _ = h.rebase();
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

    /// 値 `values` の値の行集合の差分の並びを 1 回の走査でまとめて作る (最初に見る値がいくつもある時に、 値ごとに全部をなめずに済む)。
    /// 作った数を返す。
    #[doc(hidden)]
    pub fn history_observe(&self, himo: &str, values: &[u64]) -> Result<usize, HistError> {
        let h = self.hist_col(himo)?;
        h.drain();
        Ok(h.observe_e(values))
    }

    /// 測り用: 作った値の行集合の差分の並び・控えを捨てる (memory を返す。 次に見た時に作り直す)。
    #[doc(hidden)]
    pub fn history_forget_decks(&self, himo: &str) -> Result<(), HistError> {
        self.hist_col(himo)?.forget_all_decks();
        Ok(())
    }

    /// 切り分け用: 繋ぐ係を止める / 動かす、 周期 (µs) と動き出す遅れ (件) を変える。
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

    /// 測り用: 値ごとの (値, 差分の数, 差分の容量, 控えの数, 控えの eid の数の合計)。
    #[doc(hidden)]
    pub fn history_e_deck_detail(&self, himo: &str) -> Result<Vec<history::DeckDetail>, HistError> {
        Ok(self.hist_col(himo)?.e_deck_detail())
    }

    /// 測り用: entry の file の待ちの重ならない random な読み 1 回の ns (`HistCol::probe_dependent_reads`)。
    #[cfg(feature = "column-history-bench")]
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

    /// 試験用 (crashsim の build だけ): 列 `himo` の次の `delete_history_before` を途中で落とす (1 = 土台の一時の file の後・付け替えの
    /// 前、 2 = 付け替えの後・区間を消す前、 3 = 区間を 1 つ消した後)。
    #[cfg(feature = "crashsim")]
    #[doc(hidden)]
    pub fn history_test_abort_drop_at(&self, himo: &str, at: u8) -> Result<(), HistError> {
        self.hist_col(himo)?.test_abort_drop_at(at);
        Ok(())
    }

    /// 試験用 (crashsim の build だけ): 列 `himo` の書きかけを 1 つ持ったまま (`on`) / 放す。 持つ間は確定の線が進まない。
    #[cfg(feature = "crashsim")]
    #[doc(hidden)]
    pub fn history_test_hold_write(&self, himo: &str, on: bool) -> Result<(), HistError> {
        self.hist_col(himo)?.test_hold_write(on);
        Ok(())
    }

    /// 列 `himo` を書き出す (試験・測り用: 印を進める。 普段は本体の書き出しが呼ぶ)。
    #[doc(hidden)]
    pub fn history_checkpoint(&self, himo: &str) -> Result<(), String> {
        self.hist_col(himo).map_err(|e| format!("{e:?}"))?.write_out(false).map_err(|e| e.to_string())
    }

    /// 列 `himo` の (書き出した印, 開く時に戻せた印 (None = 全部を繋ぎ直した), 値の行集合の並びの数) (試験・測り用)。
    #[doc(hidden)]
    pub fn history_marks(&self, himo: &str) -> Result<(u32, Option<u32>, usize), HistError> {
        let h = self.hist_col(himo)?;
        Ok((h.checkpoint_mark(), h.restored_mark(), h.deck_count()))
    }

    /// 列 `himo` の区間の大きさ (entry の数) と、 残した最初の位置 (試験・測り用)。
    #[doc(hidden)]
    pub fn history_sections(&self, himo: &str) -> Result<(u32, u32), HistError> {
        let h = self.hist_col(himo)?;
        Ok((h.section_entries(), h.boundary()))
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

    /// 行 `eid` (世代 | 場所) の列 `himo` の、 時点 `t` (`history::pack` した HLC) の値。 始まりより前は `TooOld`。 場所が使い回された後も、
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
        // 今 (列の時計) 以後の時点の値の行集合は今の円柱そのもの (cell = 集まりの最新)。 差分の並びを読まない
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

    /// 列 `himo` の始まり (`history::pack` した時刻): これより前の時点の読みは `TooOld`。
    pub fn history_horizon(&self, himo: &str) -> Result<u64, HistError> {
        Ok(self.hist_col(himo)?.horizon())
    }

    /// 列 `himo` の時点 `t` (`history::pack`) より古い履歴を区間ごと捨てる (MariaDB の `DELETE HISTORY … BEFORE SYSTEM_TIME`)。
    /// いつ・どれだけ捨てるか (何日分・1 行あたり何回) はアプリが決めて呼ぶ。 entry の時刻が全部 min(t, 確定の線) 以下の区間だけを
    /// 捨てる (区間は既定 2^20 件)。 新しい始まりは捨てた entry の時刻の最大 (≤ t): それより前の時点は `TooOld`。 捨てる区間が無ければ
    /// None。 書き手は止めない。
    pub fn delete_history_before(&self, himo: &str, t: u64) -> Result<Option<history::DropReport>, String> {
        let id = self.himo_id(himo).ok_or_else(|| format!("delete_history_before: unknown column '{himo}'"))?;
        if self.is_readonly() {
            return Err("delete_history_before: the DB is open readonly".into());
        }
        let _one = self.hist.trim_lock.lock().unwrap_or_else(|p| p.into_inner());
        // 列は engine の寿命の間生きる (`Histories::owned`)。 掴まない (掴むと自分を待つ)
        let h = self.hist.get(id).ok_or_else(|| format!("delete_history_before: '{himo}' has no history"))?;
        if h.heads_stale() {
            return Err("delete_history_before: heads are not rebuilt".into());
        }
        h.drop_before(t, || self.hist.quiesce(id)).map_err(|e| format!("delete_history_before: {e}"))
    }
}
#[allow(dead_code)]
fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}
