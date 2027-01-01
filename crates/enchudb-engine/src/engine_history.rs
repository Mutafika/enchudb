//! engine 側の履歴 (列の履歴、 置き場と読みは [`crate::history`])。 宣言・書き手の道からの 1 件・WAL の無い書き込みの
//! 断り・開く時の戻し / 繋ぎ直し / cell との突き合わせ・書き出し・読み。
//!
//! ## 決めたこと (時刻の分からない道)
//! - **WAL の無い session のユーザの書き込みは engine の時計** (`HistCol::now`: 壁時計の ms と、 列の時計 (見た最大) + 1 の大きい方)。
//!   WAL は任意なので、 WAL なしで開くアプリ (`open_standalone` / build phase / schema の `Database::open`) も履歴の列に書ける。
//!   印は付けない (その書き込みの時刻として正しい)。 WAL が無いので電源断の後の足し直しは無く、 履歴は本体と同じく書き出した所まで
//!   (開く時の cell との突き合わせは効く)。 後で WAL 付きで開いた時は WAL の時計を履歴の時計より先へ進める (`observe_history_clock`)
//! - **engine の中の時刻の分からない道は 「遅くとも」 の印** (`OBSERVED`、 呼び手は [`HIST_NO_TIME`] を渡す): 開く時の後始末
//!   (gen.seg の突き合わせで完了させた死・前の住人の残りの cell)、 改名の分け (束ねた行の値の付け替え)、
//!   開く時の cell との突き合わせ。 時刻は列の時計で、 本当の変更はそれ以前
//!
//! ## sync する DB (`enable_sync_tables` の後に宣言した列)
//! - 受けた書き込みは record の書き手の HLC で刻む (受けた時刻ではない)。 LWW で勝った物は cell を書く道 (`live_set`) で、 負けた物は
//!   `hist_note_lost` で履歴にだけ足す
//! - cell を変えない書き込み (負けた物・消えた行宛て・2 つ目の削除) と名前の束ねの写しを履歴に足せない (空き不足) 間は、 受け取ったことに
//!   しない (`RemoteApply::RejectedCapacity`、 #1139 / #1121): cell に残らないので後から揃えられず、 cursor を越えると二度と届かない。
//!   空きが戻れば届き直して入る。 cell を変える書き込みは足せなくても当て、 抜けの印 (`hist_gap`) から揃える
//! - 削除優先は cell の決まり。 履歴は削除の HLC で線を引く: 消えた行宛てで当たらなかった書き込みは、 一番古い削除より前の時刻なら
//!   消えた行の鎖に入れる (`hist_note_unapplied`、 `Syncer` と WAL の中継の再生が渡す)。 より後の物は入れない。 消えた行は宛名から
//!   引く (`history_row_of`: 写像のある行は場所の最後の行、 場所を使い回した他の peer の行は使い回す時に覚えた表 `hist/gone.log`、
//!   自分の行は宛名の番号)
//! - もう消えた行への別の peer の削除も、 値の履歴のある列にその時刻の 「消えた」 を足す (2 人が別々に消した行: 届いた順によらない)
//! - 確定の線は全 peer が受け取り済みの線 (ホストの忘れてよい線、 `set_history_received_line`)。 線以下の時刻の書き込みは確定した区間を
//!   変えない: 勝てば線の直後に 「遅くとも」、 負ければ入れない
//! - 古い履歴を捨てる求めはホストで置いて client に配る (`history_trim_requests` / `apply_history_trim_requests`)。 各 peer は
//!   min(求め, 線) まで捨てる。 取り直し (state) を受けたら始まりを `as_of` へ (`history_restart_at`)
//! - 名前で束ねた行 (`merge_entity_into`: `pkformer` / `Alias` / #612 の別名): 消える側の書き込みを残る側の鎖へ写し
//!   (`hist_fold_copy`、 確定の線以下も本当の時刻で)、 消える側の entry は外す (`hist_fold_void`)。 束ねた行は時点によらず 1 行
//! - 改名の分け (#765、 束ねた行を 2 つに戻す) の値の付け替えは、 今まで通り 「遅くとも」 の entry (届いた順で答えが割れうる)
use super::*;
use crate::history::{self, flag, At, Change, HistCol, HistError, HistoryPoint, HistoryPointError};
use enchudb_oplog::Hlc;

/// 突き合わせの足す entry の時刻に立てる 「遅くとも」 の bit (時刻は 2^63 未満)。
const OBSERVED_AT: u64 = 1 << 63;

/// 時刻を運べない engine の中の道が履歴に渡す印 (`ZERO` は WAL の無い session のユーザの書き込み = engine の時計)。
pub(super) const HIST_NO_TIME: Hlc = Hlc { wall: 0, logical: 1, peer: u32::MAX };

/// 突き合わせで足す entry: (場所, eid, 値, (時刻, 同じ時刻の中の順) (None = 今の時計で 「遅くとも」), 削除)
type HistAppend = (u32, u32, Option<u64>, Option<(u64, u64)>, bool);

impl Engine {
    /// 書き手の道 (`live_set` / `live_remove`、 行の lock の下) から: 列 `h` の場所 `slot` の identity に 1 件足す。 `hlc` が `ZERO`
    /// (時刻を運べない道) なら 「遅くとも」 の印を付けて列の時計で置く。 書き手は糸なしで足すだけ (裏の係と読み手が繋ぐ)。
    ///
    /// 足せなければ Err (足せなかった時刻)。 cell も変わったら、 呼び手は inflight から出る前に [`Self::hist_gap`] で印を立てる。
    #[must_use = "a change that is not in the history must be marked with hist_gap"]
    pub(super) fn hist_note(&self, h: &HistCol, slot: u32, value: Option<u64>, hlc: Hlc, deleting: bool) -> Result<(), u64> {
        // 行の削除は場所の世代を上げる前に cell を落とす (今の住人)。 開く時の後始末 (死んだ場所の残りの cell) は最後の行
        let Ok(value) = value.map(|raw| self.history_cell(h.hid, raw)).transpose() else {
            self.record_fault(FaultKind::DiskSpace, "history: cannot archive Leaf");
            return Err(if hlc == Hlc::ZERO || hlc == HIST_NO_TIME { h.clock() } else { history::pack(hlc) });
        };
        let replayed = self.hist.replay_row.load(std::sync::atomic::Ordering::Relaxed);
        let eid = if replayed != history::NO_ROW && self.generations().split(replayed).0 == slot {
            replayed
        } else if deleting {
            self.last_local_of_slot(slot)
        } else {
            self.generations().local(slot)
        };
        let (time, mut extra) = if hlc == Hlc::ZERO {
            // WAL の無い session のユーザの書き込み / 時刻を運ばない道 (行を畳む等): engine の時計 (印なし)。 WAL があれば WAL の時計も
            // 進める (後の WAL の書き込みの時刻がこれより前にならない。 レビュー B13)
            let t = h.now();
            if let Some(w) = self.oplog.as_ref() {
                w.observe_hlc(history::unpack(t));
            }
            (t, 0)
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
        if h.is_sync() {
            // sync する DB の列: 順は (時刻, 書き手の peer)。 cell に当てる書き込み (LWW の勝ち) が確定済みの線 (始まり / 全 peer が
            // 受け取り済みの線) 以下の時刻なら、 確定した区間は変えずに線の直後に 「遅くとも」 で置く (cell = 履歴の最新を保つ。
            // 寄せるのは `note_raw_by`)
            let order = if hlc == Hlc::ZERO || hlc == HIST_NO_TIME { 0 } else { history::clock_order(hlc) };
            return h.note_ordered(slot, eid, value, time, extra, order).map(|_| ()).map_err(|_| self.hist_not_added(time));
        }
        // 詰め直した列の始まり以前の時刻の書き込み (WAL の再生): 土台に入っている (詰め直しは確定の線以下で切る: 生きた書き手の時刻は
        // 始まりより後)
        if h.trimmed() && extra & flag::OBSERVED == 0 && time <= h.horizon() {
            return Ok(());
        }
        // 宣言より前の時刻 (宣言が書き手を止めた時に、 WAL に積んで待っていた書き込み): 始まりに寄せて 「遅くとも」 (宣言の時の値の後に並ぶ)
        let (time, extra) = if time <= h.horizon() { (h.horizon(), extra | flag::OBSERVED) } else { (time, extra) };
        h.note_raw(slot, eid, value, time, extra).map(|_| ()).map_err(|_| self.hist_not_added(time))
    }

    #[cold]
    fn hist_not_added(&self, time: u64) -> u64 {
        self.record_fault(FaultKind::DiskSpace, "history: cannot grow the history segment — the change is not in the history");
        time
    }

    /// 受けた変更を履歴に足せない (呼び手は当てたことにせず、 再配送させる)。 いつも false。
    #[cold]
    fn hist_refused(&self) -> bool {
        self.record_fault(FaultKind::DiskSpace, "history: cannot grow the history segment — the received change waits for redelivery");
        false
    }

    /// 列 `h` の場所 `slot` の cell は変わったのに、 時刻 `time` の変更が履歴に入らなかった (#1131): 列に抜けの印を立てる。 書き手は
    /// inflight から出る前に呼ぶ。 印は 2 つを決める: 控え (`history_point`) を断るかと、 きれいに閉じた後でも次に書き手で開く時に
    /// 揃えるか ([`Self::settle_history_at_open`])。 sync する DB の列は控えを取れないが、 揃えるために立てる (#1138)。
    #[cold]
    pub(super) fn hist_gap(&self, h: &HistCol, slot: u32, time: u64) {
        h.note_gap(slot, time);
    }

    /// 紐 `hid` の cell を `value` に変える前に足せなかった (`time`): cell がもう同じ値なら変更ではない (抜けない) ので None。
    #[cold]
    pub(super) fn hist_missed(&self, hid: usize, slot: u32, value: Option<u64>, time: u64) -> Option<u64> {
        (self.himos[hid].get_value(slot) != value).then_some(time)
    }

    /// sync する DB の受信から (行の lock の下): LWW で負けた書き込み (cell は変えない) を履歴にだけ足す。 履歴は書き込みの集まりで、
    /// 時点 t の値は t 以前で一番新しい書き込み (どの peer で聞いても同じ答え: 届いた順によらない)。 足さないのは、 削除優先で捨てた
    /// 書き込み (消した行・削除より前の版数)、 同じ record の当て直し、 確定済みの線以下の時刻 (確定した区間は変えない)。 要るのに
    /// 足せなければ false (#1139: 受信はその record を再配送させる)。
    #[must_use = "a change that is not in the history must be delivered again"]
    pub(super) fn hist_note_lost(&self, local: u32, himo_id: u16, value: Option<u64>, hlc: Hlc) -> bool {
        self.hist_note_lost_with(local, himo_id, hlc, || value.map(|raw| self.history_cell(himo_id, raw)).transpose())
    }

    /// [`Self::hist_note_lost`] の、 値を後から作る形 (Leaf: 負けた TieLeaf は bytes だけを持つ)。 `value` は行・削除・確定の線を
    /// 確かめて、 履歴に要ると決まってから呼ぶ。
    #[must_use = "a change that is not in the history must be delivered again"]
    pub(super) fn hist_note_lost_with(
        &self, local: u32, himo_id: u16, hlc: Hlc, value: impl FnOnce() -> io::Result<Option<u64>>,
    ) -> bool {
        let hid = himo_id as usize;
        if hlc == Hlc::ZERO || self.hist.get(hid).is_none_or(|h| !h.is_sync()) {
            return true;
        }
        // 削除優先: 消した行 / 削除より古い書き込み
        if self.slot_is_dead(local) {
            return true;
        }
        let tomb = self.tombstone_version_of(local);
        if tomb != Hlc::ZERO && hlc < tomb {
            return true;
        }
        // 同じ record の当て直し (cell の版数と同じ): 履歴にはもう在る
        if self.version_of(local, himo_id) == hlc {
            return true;
        }
        // 古い区間を捨てる側が入れ替える列を掴んでから足す (`live_set` の WAL の無い書き手と同じ)
        let Some(h) = self.hist.pin(hid) else { return true };
        let t = history::pack(hlc);
        if t <= h.fixed() {
            return true;
        }
        let (eid, order) = (self.generations().local(local), history::clock_order(hlc));
        let noted = value().and_then(|value| h.note_ordered(local, eid, value, t, 0, order)).is_ok();
        // 足せなくても、 もう在る (負けた record の当て直し・中継の record の再生) なら欠けない
        noted || h.holds(local, eid, t, order, false) || self.hist_refused()
    }

    /// sync する DB の受信から (行の lock の下): もう消えている行 `local` (最後の行) への、 別の peer の削除 (2 人が別々に消した)。
    /// 本体には何もしないが、 履歴は削除の集まりにも順によらない答えを返す: 値の履歴がある列に、 その時刻の 「消えた」 を足す (先に
    /// 届いた削除より前の時刻なら鎖の途中に入る)。 足せなければ false (#1139: 再配送させる)。
    #[must_use = "a delete that is not in the history must be delivered again"]
    pub(super) fn hist_note_dead_delete(&self, local: u32, hlc: Hlc) -> bool {
        self.hist_note_delete_of(local, self.last_local_of_slot(local), hlc, 0)
    }

    /// 消えた行 `row` (場所 `slot`、 行の lock の下) の、 値の履歴がある列の全部に、 時刻 `hlc` の 「消えた」 を足す。 1 本でも足せない列が
    /// あれば、 どの列にも足さずに false (届き直すたびに、 空きのある列へ同じ entry を足さない)。
    fn hist_note_delete_of(&self, slot: u32, row: u32, hlc: Hlc, extra: u32) -> bool {
        if hlc == Hlc::ZERO || !self.hist.any() {
            return true;
        }
        let (t, order) = (history::pack(hlc), history::clock_order(hlc));
        let mut cols: Vec<_> = self
            .hist
            .declared()
            .into_iter()
            .filter_map(|hid| self.hist.pin(hid as usize))
            .filter(|h| h.is_sync() && t > h.fixed() && h.latest_value(slot, row).is_some())
            .collect();
        let room = |cols: &[history::HistPin<'_>]| cols.iter().all(|h| h.ensure_room(1).is_ok());
        if !room(&cols) {
            // 同じ削除がもう在る列 (当て直し・中継の record の再生) には足さなくてよい
            cols.retain(|h| !h.holds(slot, row, t, order, true));
        }
        let note = |h: &HistCol| h.note_ordered(slot, row, None, t, flag::DELETE | extra, order).is_ok();
        room(&cols) && cols.iter().all(|h| note(h)) || self.hist_refused()
    }

    /// 列 `himo` が列の履歴を宣言した sync する DB の列か (当たらなかった書き込みを履歴に渡すかの見分け)。
    #[inline]
    pub fn hist_wants(&self, himo: u16) -> bool {
        self.hist.any() && self.hist.get(himo as usize).is_some_and(|h| h.is_sync())
    }

    /// sync する DB の受信から: 当たらなかった (宛ての行が消えている) 書き込み (宛名 `world`、 列 `himo`、 値 `value`、 版数 `hlc`)。
    /// 削除優先は cell の決まりのまま (行は死んだまま) だが、 履歴は削除の HLC で線を引く: **削除より前の時刻**の書き込みは、 消えた
    /// 行の鎖に入れる (削除の後に届いても。 削除より後の時刻の物は入れない)。 よって消えた行の履歴は、 届いた順によらず 「削除より前の
    /// 全部の書き込み + 削除」。
    ///
    /// 消えた行は宛名から引く ([`Self::history_row_of`]: 写像のある行は場所の最後の行、 場所を使い回した他の peer の行は使い回す時に
    /// 覚えた表、 自分の行は宛名の番号)。 削除の集まりは、 その行の宣言した sync の列の削除の entry と、 削除の版数 (2 人が別々に消した
    /// 行は一番新しい削除)。 書き込みが一番古い削除より前の時だけ入れ、 この列に無い削除の entry も足す (この列に値の無い時に消えた行)。
    ///
    /// 呼び手は `Syncer` の当て込み (Tie / TieRef / TieNamed / Untie が当たらなかった時と、 もう無い自分の行宛ての record) と、 WAL の
    /// 中継の record の再生。 宣言の無い DB は atomic 1 回で戻る。
    ///
    /// 履歴に要るのに足せなければ `RejectedCapacity` (#1139: 呼び手は当てたことにせず、 再配送させる)。 足した / 要らないなら `Stale`。
    #[inline]
    #[must_use = "a change that is not in the history must be delivered again"]
    pub fn hist_note_unapplied(&self, world: enchudb_oplog::EntityId, himo: u16, value: Option<u64>, hlc: Hlc) -> RemoteApply {
        if !self.hist.any() || self.hist_note_unapplied_with(world, himo, hlc, || Ok(value)) {
            RemoteApply::Stale
        } else {
            RemoteApply::RejectedCapacity
        }
    }

    /// [`Self::hist_note_unapplied`] の、 値を後から作る形。 `value` は履歴に要ると決まってから呼ぶ。 要るのに足せなければ false。
    #[cold]
    pub(super) fn hist_note_unapplied_with(
        &self,
        world: enchudb_oplog::EntityId,
        himo: u16,
        hlc: Hlc,
        value: impl FnOnce() -> io::Result<Option<u64>>,
    ) -> bool {
        let hid = himo as usize;
        if hlc == Hlc::ZERO || self.hist.get(hid).is_none_or(|h| !h.is_sync()) {
            return true;
        }
        let Some((row, tomb)) = self.hist_dead_row_of(world) else { return true };
        if tomb == Hlc::ZERO {
            return true;
        }
        let slot = self.generations().split(row).0;
        let t = history::pack(hlc);
        let _row = self.row_locks.write(slot);
        let Some(h) = self.hist.pin(hid) else { return true };
        if t <= h.fixed() {
            return true;
        }
        // 削除の集まり: 削除の版数 (一番新しい削除)・受けた削除の時刻の表 (2 人以上が別々に消した行: 一番古い削除が届いた時に宣言した
        // 列のどれにも値が無くても残る)・宣言した sync の列の削除の entry
        let mut dels = vec![(history::pack(tomb), history::clock_order(tomb))];
        let key = (enchudb_oplog::eid_peer(world), enchudb_oplog::eid_local(world));
        dels.extend(self.hist.del_times(key).into_iter().map(|d| (history::pack(d), history::clock_order(d))));
        for c in self.hist.declared() {
            if let Some(o) = self.hist.pin(c as usize)
                && o.is_sync()
            {
                dels.extend(o.delete_orders(slot, row));
            }
        }
        dels.sort_unstable();
        dels.dedup();
        // 一番古い削除より後の書き込みは入れない (その削除を先に受けた peer は捨てた: 削除優先。 削除の版数 = 一番新しい削除も
        // 集まりに居るので、 どの削除よりも後の書き込みもここで落ちる)
        if dels.first().is_some_and(|&d| d <= (t, history::clock_order(hlc))) {
            return true;
        }
        // この列に無い削除の entry (この列に値の無いまま消えた行): 足す。 確定済みの線以下は足さない (削除はその前に入っている)
        let have = h.delete_orders(slot, row);
        dels.retain(|d| d.0 > h.fixed() && !have.contains(d));
        let order = history::clock_order(hlc);
        // 全部を足せる時だけ足す (届き直すたびに、 途中までを足し直さない)
        let value = h.ensure_room(1 + dels.len()).and_then(|()| value());
        let Ok(value) = value else {
            return dels.is_empty() && h.holds(slot, row, t, order, false) || self.hist_refused();
        };
        // 場所の最後の行でない (使い回した場所の前の住人): 鎖の頭にしない
        let prev = if self.last_local_of_slot(slot) != row { history::flag::PEND } else { 0 };
        let note = |value, extra, t, order| h.note_ordered(slot, row, value, t, extra | prev, order).is_ok();
        note(value, 0, t, order) && dels.iter().all(|d| note(None, flag::DELETE, d.0, d.1)) || self.hist_refused()
    }

    /// sync する DB の受信の削除 (宛名 `world`、 版数 `hlc`) を当てる前に: その削除と、 それまでに知っていた削除 (行の削除の版数 /
    /// 使い回した行の表 / 退避表) を削除の時刻の表に足す (`history::DeleteTimes`)。 2 人以上が別々に消した行の一番古い削除を、 その行の
    /// 書き込みが届きうる間 (全 peer が受け取り済みの線が一番新しい削除を越えるまで) 引けるようにする: 一番古い削除が届いた時に宣言
    /// した列のどれにも値が無い (作成より先に削除が届いて、 この DB にまだ行の番号が無いのも) と、 削除の版数 (一番新しい削除だけ) からは
    /// 消えていた。 宣言の無い DB は呼ばない (呼び手が `hist.any()` を見る)。
    pub(super) fn hist_note_received_delete(&self, world: enchudb_oplog::EntityId, hlc: Hlc) {
        if hlc == Hlc::ZERO || !self.hist_sync() {
            return;
        }
        let (peer, number) = (enchudb_oplog::eid_peer(world), enchudb_oplog::eid_local(world));
        let known = match self.hist_dead_row_of(world) {
            Some((_, t)) => t,
            None => self.foreign_tombstone_of(peer, number).unwrap_or(Hlc::ZERO),
        };
        self.hist.del_note((peer, number), hlc, known);
    }

    /// sync する DB の受信から: 消えて場所を使い回した行 (宛名 `world`) への削除 (2 人が別々に消した)。 値の履歴がある列に、 その
    /// 時刻の 「消えた」 を足す ([`Self::hist_note_dead_delete`] の、 写像の外れた行の形)。 足せなければ false (再配送させる)。
    #[must_use = "a delete that is not in the history must be delivered again"]
    pub(super) fn hist_note_gone_delete(&self, world: enchudb_oplog::EntityId, hlc: Hlc) -> bool {
        if hlc == Hlc::ZERO || !self.hist.any() {
            return true;
        }
        let Some((row, _)) = self.hist_dead_row_of(world) else { return true };
        let slot = self.generations().split(row).0;
        let prev = if self.last_local_of_slot(slot) != row { history::flag::PEND } else { 0 };
        let _row = self.row_locks.write(slot);
        self.hist_note_delete_of(slot, row, hlc, prev)
    }

    /// 宛名 `world` (相手から届いた record の宛名と同じ世界番号) の行の、 この DB の番号 (世代 | 場所)。 消えた行も引く: 履歴の読み
    /// (`value_at` / `history`) に渡せば、 削除より前の値を聞ける (監査)。 生きた行は今の行、 引けなければ None。
    ///
    /// - 他の peer の行: 写像があればその場所の最後の行。 場所を使い回して写像が外れた行は、 列の履歴を宣言した sync する DB だけ
    ///   使い回す時に覚えた表 (`hist/gone.log`、 全 peer が受け取り済みの線が削除を越えるまで)
    /// - 自分の行: 宛名の番号 (畳んだ自分の行は残した行)
    pub fn history_row_of(&self, world: enchudb_oplog::EntityId) -> Option<enchudb_oplog::EntityId> {
        let self_peer = self.peer_id();
        if let Some((row, _)) = self.hist_dead_row_of(world) {
            return Some(enchudb_oplog::make_eid(self_peer, row));
        }
        let l = self.resolve_remote_eid_existing(world)?;
        let slot = self.slot_unchecked(l);
        Some(enchudb_oplog::make_eid(self_peer, self.last_local_of_slot(slot)))
    }

    /// 宛名 `world` の行が消えていれば (行の番号, 削除の版数)。 生きている / 引けなければ None。
    pub(super) fn hist_dead_row_of(&self, world: enchudb_oplog::EntityId) -> Option<(u32, Hlc)> {
        let peer = enchudb_oplog::eid_peer(world);
        let number = enchudb_oplog::eid_local(world);
        let dead_slot = |slot: u32| -> Option<(u32, Hlc)> {
            if !self.slot_is_dead(slot) {
                return None;
            }
            Some((self.last_local_of_slot(slot), self.tombstone_version_of(slot)))
        };
        if peer == self.peer_id() {
            return match self.resolve_remote_eid_existing(world) {
                Some(l) => dead_slot(self.slot_unchecked(l)),
                // もう無い自分の行 (場所を使い回した): 宛名の番号が行の番号、 削除の版数は使い回す時に移した物 (#914)
                None => self.foreign_tombstone_of(peer, number).map(|t| (number, t)),
            };
        }
        // 場所を使い回した他の peer の行 (写像が外れた。 後から写像が作り直されても (作成より先に届いた削除と同じ形の、 退避した
        // 削除を書き戻した場所) 前の行を指す)
        if let Some(x) = self.hist.gone_of((peer, number)) {
            return Some(x);
        }
        dead_slot(self.slot_unchecked(self.resolve_remote_eid_existing(world)?))
    }

    /// 場所を使い回す時 (`prepare_reuse`、 列の履歴を宣言した sync する DB): 写像を外した他の peer の identity `ids` は、 消えた行
    /// `gone` (削除の版数 `tomb`)。 削除より前の書き込みが後で届いた時に、 その行の鎖を引く ([`Self::hist_dead_row_of`])。
    pub(super) fn hist_note_gone_ids(&self, ids: &[(enchudb_oplog::PeerId, u32)], gone: u32, tomb: Hlc) {
        if tomb == Hlc::ZERO || !self.hist.any() || !self.hist_sync() {
            return;
        }
        let fixed = self.hist.declared().into_iter().filter_map(|h| self.hist.get(h as usize).map(|c| c.fixed())).min().unwrap_or(0);
        if history::pack(tomb) <= fixed {
            return; // その削除より前の書き込みは、 もう履歴に入らない
        }
        for &key in ids {
            self.hist.gone_note(key, gone, tomb);
        }
    }

    /// きれいに閉じなかった後に開く時 (宣言した列を開いた後、 `.eidmap` を読む前): `prev.seg` の書き出していない使い回しの記録 `records`
    /// のうち翻訳した行の物を、 消えた行の表に戻す。 記録は 「identity (相手の peer, 相手の番号) は行 `gone` で、 削除の版数 `tomb`」
    /// で、 使い回しが disk に届いたかによらず正しい。 表の件は使い回す時に足すが、 書き出す前に電源が落ちると失う: 使い回しの記録
    /// が届いた像 (開く時の写像の見分け `prev_evicted` が写像を外す像も、 WAL の再生がやり直す前に外れている像も) で戻す。 書き出し
    /// 済みの周期の記録は、 sidecar の書き出しの頭で表を書き出してある。
    pub(super) fn hist_restore_gone_rows(&self, records: &[(u32, crate::prev_slots::PrevRecord)]) {
        if !self.hist.any() || !self.hist_sync() {
            return;
        }
        for (_, r) in records {
            if r.kind == crate::prev_slots::PrevKind::Translated {
                self.hist_note_gone_ids(&[(r.peer, r.number)], r.gone, r.tomb);
            }
        }
    }

    /// 名前で束ねる時 (`merge_entity_into`、 sync する DB の宣言した列): 消える行 `s` の書き込みを残る行 `d` の鎖へ 1 件ずつ写す
    /// (遅れて届いた書き込みを何件かまとめて当てるのと同じ: 鎖の途中に入る)。 束ねた行の履歴は 2 つの identity の書き込みを書き手の
    /// HLC の順に合わせた物 (束ねを知る時は peer ごとに違う。 名前で最初から束ねた peer では消える側の行が一度も無い)。 写さないのは
    /// 宣言の時の値・「遅くとも」 (時刻が peer ごと)・削除と外した entry。 2 行の lock は呼び手が握っている。
    ///
    /// 写せない列があれば false (#1139)。 `whole` なら、 その時はどの列にも 1 件も写さない (呼び手は畳まない)。 でなければ、 写せる列だけ写す。
    #[must_use = "the folded row's entries are dropped after the fold"]
    pub(super) fn hist_fold_copy(&self, s: u32, d: u32, whole: bool) -> bool {
        if !self.hist.any() {
            return true;
        }
        debug_assert!(self.row_locks.held_by_me(s) && self.row_locks.held_by_me(d), "行 {s} / {d} の lock を握っていない");
        let (srow, drow) = (self.generations().local(s), self.generations().local(d));
        let left_out = flag::BASE | flag::OBSERVED | flag::DELETE;
        // 先に全部の列を読む (場所を取った後は読まない: [`HistCol::reserve_copies`])
        let mut cols = Vec::new();
        for h in self.hist.declared().into_iter().filter_map(|hid| self.hist.pin(hid as usize)).filter(|h| h.is_sync()) {
            let mut entries = h.ordered_entries(s, srow);
            entries.retain(|&(time, _, _, flags)| flags & left_out == 0 && h.copies(time));
            if !entries.is_empty() {
                cols.push((h, entries));
            }
        }
        if whole && !cols.iter().all(|(h, entries)| h.ensure_room(entries.len()).is_ok()) {
            return self.hist_refused();
        }
        let taken: Vec<_> = cols.iter().map(|(h, entries)| h.reserve_copies(entries.len()).ok()).collect();
        let full = taken.iter().any(Option::is_none);
        for ((h, entries), at) in cols.iter().zip(&taken) {
            let Some(at) = at else { continue };
            if full && whole {
                h.abandon(at);
                continue;
            }
            for (&idx, &(time, order, value, _)) in at.iter().zip(entries.iter().rev()) {
                h.write_copy(idx, d, drow, value, time, order);
            }
        }
        if full && whole {
            return self.hist_refused();
        }
        if full {
            self.hist_not_added(0);
        }
        !full
    }

    /// 名前で束ねた後 (`merge_entity_into` が消える行 `s` (行の番号 `srow`) を落とした後): その identity の entry を外す (書き込みは
    /// 残る行に写してある。 束ねた行は時点によらず 1 行として答える)。
    pub(super) fn hist_fold_void(&self, s: u32, srow: u32) {
        if !self.hist.any() {
            return;
        }
        for hid in self.hist.declared() {
            let Some(h) = self.hist.pin(hid as usize) else { continue };
            if !h.is_sync() {
                continue;
            }
            let _r = self.row_locks.write(s);
            if let Err(e) = h.void_identity(s, srow) {
                eprintln!("warning: history of himo {hid}: cannot drop the folded row's entries ({e})");
            }
        }
    }

    /// WAL の再生から: record の identity `eid` (世代 | 場所) の書き込みを、 cell が当てたかによらず足す (cell の版数が先に届いた像では
    /// LWW が弾くが、 書き込みは在った)。 同じ時刻の entry は重複で落ちる。
    pub(super) fn hist_replayed(&self, slot: u32, eid: u32, hid: usize, value: Option<u64>, hlc: Hlc, deleting: bool) {
        self.hist_replayed_renamed(slot, eid, hid, value, None, hlc, deleting);
    }

    /// [`Self::hist_replayed`] の、 再生が語の番号を `renamed_from` から付け替えた書き込み: 前の番号で足してあった entry (落ちる前に
    /// 履歴だけ届いた) を外す (残すと、 後からその番号に入った別の語として読める。 レビュー B7)。
    #[allow(clippy::too_many_arguments)]
    pub(super) fn hist_replayed_renamed(
        &self,
        slot: u32,
        eid: u32,
        hid: usize,
        value: Option<u64>,
        renamed_from: Option<u64>,
        hlc: Hlc,
        deleting: bool,
    ) {
        let Some(h) = self.hist.get(hid) else { return };
        if hlc == Hlc::ZERO {
            return;
        }
        // 始まり (宣言 / 詰め直しの時刻) 以下の書き込みは土台に入っている (詰め直しは確定の線以下で切り、 その前に file を書き出した)。
        // sync する DB の列は確定済みの線 (全 peer が受け取り済みの線) 以下も足さない (当てた時に足していれば線の直後の 「遅くとも」、
        // 負けていれば入れない: 再生で真の時刻に足すと確定した区間が変わる)
        if history::pack(hlc) <= h.fixed() {
            return;
        }
        let _row = self.row_locks.write(slot);
        if let Some(old) = renamed_from {
            h.void_at(slot, eid, history::pack(hlc), old);
        }
        if h.note_ordered(slot, eid, value, history::pack(hlc), if deleting { flag::DELETE } else { 0 }, history::clock_order(hlc)).is_err() {
            self.hist_gap(h, slot, self.hist_not_added(history::pack(hlc)));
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
    /// - 断る: 語を回収する DB の Tag の列・表に属さない紐 / 予約の表の紐・packed / memory の DB・readonly・replica
    /// - sync する DB (`enable_sync_tables` を宣言より先に呼ぶ) は、 受けた書き込みを書き手の HLC で刻み、 LWW で負けた書き込みも
    ///   入れる (届いた順によらない答え)。 確定の線は全 peer が受け取り済みの線まで (module doc の 「sync する DB」)
    /// - 宣言のある DB は format v16 (sync する DB は v17、 0.39 以前の binary は v16 を、 0.40 以前は v17 を開かない)。 宣言を全部外すと
    ///   ([`Self::drop_history`]) 元の format に戻る
    /// - 宣言は `{db}/tables` (`HIS1`、 ANS1 の後ろ) に保存する。 置き場は `{db}/hist/NNNN.seg` と `NNNN.head.seg`
    pub fn declare_history(&self, himo: &str) -> Result<bool, String> {
        self.declare_history_with_sections(himo, history::DEFAULT_SECTION_SHIFT)
    }

    /// [`Self::declare_history`] の、 区間の大きさ (entry 2^`shift` 件、 `history::MIN_SECTION_SHIFT` 以上) を決める版 (試験・測り用。
    /// 古い履歴は区間ごと捨てる)。
    #[doc(hidden)]
    pub fn declare_history_with_sections(&self, himo: &str, shift: u32) -> Result<bool, String> {
        let id = self.himo_id(himo).ok_or_else(|| format!("declare_history: unknown column '{himo}'"))?;
        // 宣言・外し・語の回収・replica を 1 つずつ (レビュー B5)
        let _decl = self.hist.decl_lock.lock().unwrap_or_else(|p| p.into_inner());
        if self.hist.get(id).is_some() {
            return Ok(false);
        }
        if self.hist.is_held(id) {
            return Err(format!("declare_history: '{himo}' has a stored declaration that could not be opened; drop_history it first"));
        }
        if self.is_readonly() {
            return Err("declare_history: the DB is open readonly; history can only be declared by a writer".into());
        }
        if self.is_replica() {
            return Err("declare_history: the DB is in replica mode; history can only be declared by the primary writer".into());
        }
        if let Some(why) = self.hist_refusal(id) {
            return Err(format!("declare_history: '{himo}' {why}"));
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

    /// sync する DB か (宣言した列を sync の形にする: 順は (時刻, 書き手の peer)、 LWW で負けた書き込みも足す、 確定の線は全 peer が
    /// 受け取り済みの線まで)。 sync の表は宣言より前に作る (`enable_sync_tables` は宣言のある DB を断る)。
    pub(super) fn hist_sync(&self) -> bool {
        self.sync_tables_on() || self.sync_tables_enabled()
    }

    /// 列 `id` に履歴を持たせられない理由 (宣言の時と開く時に見る)。
    fn hist_refusal(&self, id: usize) -> Option<String> {
        match self.value_types.get(id)? {
            // 語の回収は次に開いた時から効く: 同じ session で回収を入れた後も断る (header を見る。 レビュー B1)
            ValueType::Tag if self.vocab.reclaim_enabled() || self.vocab_reclaim_stamped() => {
                return Some("is a Tag column of a DB that reclaims unused words; old values would read back as other words".into());
            }
            _ => {}
        }
        let Some(t) = self.hist_table_of(id as u16) else {
            return Some("does not belong to a table (history is per table row)".into());
        };
        if t.is_reserved() {
            return Some("belongs to a reserved (internal) table".into());
        }
        None
    }

    /// header に語の回収の印がある (`enable_vocab_reclaim` を呼んだ: 効くのは次に開いた時から)。
    pub(super) fn vocab_reclaim_stamped(&self) -> bool {
        #[cfg(not(target_arch = "wasm32"))]
        if matches!(self.backing, Backing::Segments(_)) {
            let hs = self.layout.read().unwrap().header_size;
            let h = self.backing.header_mut(hs);
            return u32::from_le_bytes(h[H_VOCAB_RECLAIM..H_VOCAB_RECLAIM + 4].try_into().unwrap()) != 0;
        }
        false
    }

    /// `tables` の書き出しの lock (宣言の表を変えてから書き終えるまで握る: 並んだ `persist_tables` が、 書けずに戻す途中の表を
    /// 書かない。 レビュー 2 回目 D8)。
    pub(super) fn hist_decls_guard(&self) -> Option<std::sync::MutexGuard<'_, ()>> {
        (!self.path.is_empty()).then(|| self.sidecar_persist_lock.lock().unwrap_or_else(|p| p.into_inner()))
    }

    /// 宣言 (`tables` の `HIS1`) を今書く (`g` は [`Self::hist_decls_guard`] で握った lock)。 書けなければ Err (宣言・外しは何も
    /// 変えずに断る。 レビュー B8)。
    pub(super) fn persist_hist_decls_under(&self, g: &Option<std::sync::MutexGuard<'_, ()>>) -> io::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if g.is_some() {
            #[cfg(feature = "crashsim")]
            if self.hist.test_fail_decls.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(io::Error::other("test: tables not written"));
            }
            return self.persist_tables_file();
        }
        let _ = g;
        Ok(())
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn declare_history_in(&self, id: usize, dir: &std::path::Path, shift: u32) -> Result<bool, String> {
        // 始まりは宣言した ms の終わり: 後の書き込みは次の ms 以後 (WAL の時計も進める)。 宣言の直後に書き込みの無い列の確定の線は
        // その ms の終わりなので、 `history_now_ms` (readonly も) が始まりより前の ms を返さない (前は ms の途中を始まりにし、 確定の線の
        // 前の ms を返して `as_of` が始まりより前になった: レビュー 2 回目 D10)
        let ms = match self.oplog.as_ref() {
            Some(w) => w.mint_hlc().wall.max(now_ms()),
            None => now_ms(),
        };
        let next = Hlc { wall: ms.saturating_add(1), logical: 0, peer: 0 };
        if let Some(w) = self.oplog.as_ref() {
            w.observe_history_hlc(next);
        }
        let horizon = history::pack(next) - 1;
        let col = HistCol::create_with(dir, id as u16, horizon, self.max_entities(), shift).map_err(|e| format!("declare_history: {e}"))?;
        col.set_sync(self.hist_sync());
        if self.hist_sync() {
            self.hist.try_gone_attach(dir).map_err(|e| {
                HistCol::remove_files(dir, id as u16);
                format!("declare_history: {e}")
            })?;
        }
        let g;
        {
            // 列の書き手を止める (レビュー 1 回目の 5: 前は書き手と並んで走り、 走査の後・登録の前の書き込みを落とした)。 止めている間に
            // 宣言の時の値を入れて登録する。 止める前に 「履歴なし」 を見て止まった書き手は、 cell を書いた後に見直して足す (`live_set`)
            let _w = self.himos[id].write_guard();
            let mut cells = Vec::new();
            self.himos[id].for_each_set_cell(|slot, v| cells.push((slot, v)));
            let undo = |e: String| {
                HistCol::remove_files(dir, id as u16);
                e
            };
            for (slot, v) in cells {
                if !self.entities.is_live(slot) {
                    continue;
                }
                let v = self.history_cell(id as u16, v).map_err(|e| undo(format!("declare_history: {e}")))?;
                col.note_raw(slot, self.generations().local(slot), Some(v), horizon, flag::BASE).map_err(|e| undo(format!("declare_history: {e}")))?;
            }
            // 宣言の時の値を繋いでから登録する (係は登録で動き出す)
            col.catch_up();
            col.write_out(true).map_err(|e| undo(format!("declare_history: {e}")))?;
            // WAL の無い engine: この session の途中の flush が立てた 「きれい」 の印を倒して書き出す (宣言の後の書き込みは印を倒さない
            // ので、 その後に落ちると開く時の cell と履歴の突き合わせが走らない: レビュー 2 回目 D2)
            if self.oplog.is_none() {
                self.himo_reg.mark_index_clean(false);
                self.backing.flush_kind(crate::segments::SegmentKind::HimoregData, 0, 16).map_err(|e| undo(format!("declare_history: {e}")))?;
            }
            // 宣言 (`HIS1`) を書く前に version を上げる (旧 binary に開かせない)。 上げた後・宣言を書く前に落ちても、 次に書き手で
            // 開いた時に宣言が無ければ戻す (`settle_history_version`)
            self.stamp_history_version_for(true, self.value_types[id] == ValueType::Leaf).map_err(|e| undo(format!("declare_history: {e}")))?;
            g = self.hist_decls_guard();
            self.hist.insert(col);
        }
        // 宣言を書けなければ宣言しない (前は書けなくても Ok を返し、 次に開くと宣言が消えていた: レビュー B8)
        if let Err(e) = self.persist_hist_decls_under(&g) {
            self.hist.remove(id);
            HistCol::remove_files(dir, id as u16);
            let _ = self.stamp_history_version(self.hist.any_declared());
            return Err(format!("declare_history: cannot write the declaration to the tables file: {e}"));
        }
        Ok(true)
    }

    /// 履歴 ([`declare_history`](Self::declare_history)) を外す。 外したら true。 置き場の file は消す (開いている間の map は残る。
    /// 消せなかった file は次に書き手で開いた時に消す)。 宣言を書けなければ何も変えずに Err。
    pub fn drop_history(&self, himo: &str) -> Result<bool, String> {
        let id = self.himo_id(himo).ok_or_else(|| format!("drop_history: unknown himo '{himo}'"))?;
        let _decl = self.hist.decl_lock.lock().unwrap_or_else(|p| p.into_inner());
        if self.is_readonly() {
            return Err("drop_history: the DB is open readonly".into());
        }
        let held = self.hist.is_held(id);
        if self.hist.get(id).is_none() && !held {
            return Ok(false);
        }
        // 宣言を書けてから列を外す (レビュー B8)。 外しの印から列を外すまで `tables` の書き出しの lock を握る (並んだ書き出しが、 書けずに
        // 戻す途中の表を書かない: レビュー 2 回目 D8)
        {
            let g = self.hist_decls_guard();
            self.hist.dropping.store(id as u32, std::sync::atomic::Ordering::Release);
            if let Err(e) = self.persist_hist_decls_under(&g) {
                self.hist.dropping.store(u32::MAX, std::sync::atomic::Ordering::Release);
                return Err(format!("drop_history: cannot write the declarations to the tables file (nothing changed): {e}"));
            }
            if held {
                self.hist.unhold(id);
            } else {
                self.hist.remove(id);
            }
            self.hist.dropping.store(u32::MAX, std::sync::atomic::Ordering::Release);
        }
        // 試験用: 宣言を書いた後・file を消す前に落ちる (file が消せない Windows の map と同じく、 file だけが残る像)
        #[cfg(feature = "crashsim")]
        if std::env::var_os("ENCHU_TEST_ABORT_AFTER_DROP_DECL").is_some() {
            std::process::abort();
        }
        // version を残りの宣言に合わせる (旧 binary で開ける): 全部外したら上げる前に戻し、 最後の Leaf の宣言を外したら v18 から
        // v16 / v17 に下げる (#1122: 前は下げず、 断られた宣言の巻き戻しの後も v18 のままだった)。 戻せなくても file は消す (前は
        // ここで抜けて残した: レビュー B8)。 戻せなかった version は次に書き手で開いた時に合わせる (`settle_history_version`)
        let stamped = self.stamp_history_version(self.hist.any_declared());
        #[cfg(not(target_arch = "wasm32"))]
        if let Backing::Segments(set) = &self.backing {
            HistCol::remove_files(set.dir(), id as u16);
        }
        // 消えた行の表 (sync する DB) も、 宣言が無くなれば消す
        if !self.hist.any_declared() {
            self.hist.gone_detach();
        }
        // 外し終えた (宣言・列・file)。 version を戻せなかったのは Err にしない (呼び直すと Ok(false) になり、 「書けなければ何も変えずに
        // Err」 と食い違った: レビュー 2 回目 D8)。 次に書き手で開いた時に戻す
        if let Err(e) = stamped {
            eprintln!("warning: drop_history: dropped, but the file version could not be set back yet ({e}); it is set back the next time a writer opens the DB");
        }
        Ok(true)
    }

    /// header の version を履歴の宣言に合わせる: `on` なら v16 (sync する DB は v17、 Leaf の列の宣言があれば v18。 上げる前の version
    /// を控える)、 でなければ控えた version に戻す。 既に合っていれば何もしない。 header の他の書き手 (紐の定義・枠の伸ばし・世代への
    /// 移り) と並べる。
    pub(super) fn stamp_history_version(&self, on: bool) -> io::Result<()> {
        self.stamp_history_version_for(on, false)
    }

    /// `adding_leaf` = これから Leaf の列の宣言を足す (まだ宣言の一覧に居ない)。
    fn stamp_history_version_for(&self, on: bool, adding_leaf: bool) -> io::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if matches!(self.backing, Backing::Segments(_)) {
            // 今ある宣言 (開けずに持ち越した物も) から決める: 今の version からは決めない (#1122)
            let leaf = adding_leaf || self.hist_decls_raw().iter().any(|&(h, _)| self.value_types.get(h as usize) == Some(&ValueType::Leaf));
            let _def = self.himo_def_lock.lock().unwrap_or_else(|p| p.into_inner());
            // header は backing 越しに書く。 書き込みの lock で header の他の書き手 (layout を書きで取る) と並べる
            #[allow(clippy::readonly_write_lock)]
            let layout = self.layout.write().unwrap();
            let buf = self.backing.header_mut(layout.header_size);
            let cur = u32::from_le_bytes(buf[H_VERSION..H_VERSION + 4].try_into().unwrap());
            let target = if leaf { FILE_VERSION_HISTORY_LEAF } else if self.hist_sync() { FILE_VERSION_HISTORY_SYNC } else { FILE_VERSION_HISTORY };
            if (on && cur == target) || (!on && !is_history_version(cur)) {
                return Ok(());
            }
            #[cfg(feature = "crashsim")]
            if !on && self.hist.test_fail_unstamp.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(io::Error::other("test: version not set back"));
            }
            if on {
                // もう履歴の version (v16 ↔ v17 の付け替え) なら控えはそのまま
                if !is_history_version(cur) {
                    buf[H_HISTORY_BELOW..H_HISTORY_BELOW + 4].copy_from_slice(&cur.to_le_bytes());
                }
                buf[H_VERSION..H_VERSION + 4].copy_from_slice(&target.to_le_bytes());
            } else {
                let below = u32::from_le_bytes(buf[H_HISTORY_BELOW..H_HISTORY_BELOW + 4].try_into().unwrap());
                buf[H_VERSION..H_VERSION + 4].copy_from_slice(&below.clamp(FILE_VERSION, FILE_VERSION_GEN).to_le_bytes());
                buf[H_HISTORY_BELOW..H_HISTORY_BELOW + 4].fill(0);
            }
            write_header_crc(buf);
            self.backing.flush_header(layout.header_size)?;
        }
        let _ = (on, adding_leaf);
        Ok(())
    }

    /// 開く道の終わり (書き手): version を宣言に合わせる (宣言を version に刻む前の形で作った DB / 上げた後・宣言を書く前に落ちた DB)。
    pub(super) fn settle_history_version(&self) {
        if self.is_readonly() {
            return;
        }
        if let Err(e) = self.stamp_history_version(self.hist.any_declared()) {
            eprintln!("warning: history: cannot set the file version for the history declarations: {e}");
        }
    }

    /// 履歴の宣言がある (持ち越しを含む)。
    pub(super) fn history_declared(&self) -> bool {
        self.hist.any_declared()
    }

    /// 履歴を宣言した紐の名前 (紐の番号の順)。
    pub fn history_declarations(&self) -> Vec<String> {
        let mut ids = self.hist.declared();
        ids.extend(self.hist.held().into_iter().map(|(h, _)| h));
        ids.sort_unstable();
        ids.dedup();
        ids.into_iter().map(|h| self.himo_name_at(h as usize).unwrap_or_default().to_string()).collect()
    }

    /// `{db}/tables` に書く宣言 (紐, 始まり)。
    pub(super) fn hist_decls_raw(&self) -> Vec<HistDecl> {
        let dropping = self.hist.dropping.load(std::sync::atomic::Ordering::Acquire);
        let mut v: Vec<HistDecl> = self
            .hist
            .cols()
            .into_iter()
            .filter(|c| u32::from(c.hid) != dropping)
            .map(|c| (c.hid, c.declared_horizon()))
            .chain(self.hist.held().into_iter().filter(|&(h, _)| u32::from(h) != dropping))
            .collect();
        v.sort_unstable();
        v
    }

    /// 開く時 (`{db}/tables` を読んだ後、 WAL の再生の前): 列の file を開く。 きれいに閉じなかった後は鎖を entry から繋ぎ直し
    /// (再生の重複落としが鎖を引く)、 再生の後に cell と突き合わせる印を立てる。 開けない宣言は警告して捨てる。
    pub(super) fn restore_history(&self, decls: Vec<HistDecl>, readonly: bool) -> io::Result<()> {
        #[cfg(target_arch = "wasm32")]
        {
            let _ = (decls, readonly);
            Ok(())
        }
        #[cfg(not(target_arch = "wasm32"))]
        self.restore_history_in(decls, readonly)
    }

    /// 開く時: 宣言ごとに条件 (型・語の回収・sync・表) を見直して列を開く。
    ///
    /// - 条件に合わない宣言 (前の build が通した Tag 列 + 語の回収など) は持ち越す: `tables` に書き続け、 読みは `Unavailable`。
    ///   `drop_history` で外せる (レビュー B1)
    /// - 書き手で file を開けない (EMFILE / ENOMEM / EIO 等): 開くのを断る (前は宣言ごと捨てて version を戻し、 一時の失敗で
    ///   履歴を失った: レビュー B3)。 readonly は持ち越して読みを `Unavailable` にする
    /// - file が無い / 壊れた (NotFound / InvalidData): 書き手でも持ち越して開く (`drop_history` で外せる。 レビュー 2 回目 D1)
    #[cfg(not(target_arch = "wasm32"))]
    fn restore_history_in(&self, decls: Vec<HistDecl>, readonly: bool) -> io::Result<()> {
        let Backing::Segments(set) = &self.backing else { return Ok(()) };
        let unclean = self.himo_reg.rebuilt_on_load || self.generations().session_dirty();
        // 宣言の無い列の file を消す (外した時に消せなかった残り: Windows は開いている map の file を消せない。 消す前に落ちた時も)
        if !readonly {
            let listed: std::collections::BTreeSet<u16> = decls.iter().map(|&(h, _)| h).collect();
            for h in history::hids_on_disk(set.dir()) {
                if !listed.contains(&h) {
                    HistCol::remove_files(set.dir(), h);
                }
            }
        }
        for (h, horizon) in decls {
            if self.himos.get(h as usize).is_none() {
                eprintln!("warning: dropped a stored history declaration (himo {h}): no such himo");
                continue;
            }
            if let Some(why) = self.hist_refusal(h as usize) {
                eprintln!("warning: history of himo {h}: the column {why}; the declaration is kept but history reads are unavailable (drop_history to remove it)");
                self.hist.hold(h, horizon);
                continue;
            }
            match HistCol::open(set.dir(), h, self.max_entities(), readonly) {
                Ok(c) => {
                    // sync する DB の列 (順は (時刻, peer)): 繋ぎ直しより前に決める
                    c.set_sync(self.hist_sync());
                    if c.is_sync() {
                        c.restore_sync_order(|eid| self.generations().split(eid).0)?;
                    }
                    if self.hist_sync() && !readonly {
                        self.hist.try_gone_attach(set.dir())?;
                    }
                    if c.declared_horizon() != horizon {
                        eprintln!("warning: history of himo {h}: the start in the file differs from the declaration");
                    }
                    let c = self.hist.insert(c);
                    // heads は きれいに閉じた時の土台 + 書き出しごとの差分の log で 「最後に書き出した印」 まで戻る。 書き手で開いた時は、
                    // 印より後の entry を繋ぎ直す (戻せなければ全部を繋ぎ直す)。 readonly は繋ぎ直せない (entry を書く) ので、 印が末尾で
                    // なければその process の読みは答えない
                    if readonly && c.heads_stale() {
                        eprintln!("warning: history of himo {h}: open with a writer to restore the history indexes before reading this column");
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
                Err(e) if readonly => {
                    eprintln!("warning: history of himo {h}: cannot open its files ({e}); history reads are unavailable in this process");
                    self.hist.hold(h, horizon);
                }
                // file が無い (backup / 写しが hist/ を落とした) / 壊れた (magic・版・土台の file): 開き直しても通らない。 宣言は持ち越し
                // (読みは `Unavailable`、 `drop_history` で外して宣言し直せる) て開く (前は書き手で二度と開けなかった: レビュー 2 回目 D1)
                Err(e) if matches!(e.kind(), io::ErrorKind::NotFound | io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof) => {
                    eprintln!(
                        "warning: history of himo {h}: its files are missing or damaged ({e}); the declaration is kept but history reads are unavailable (drop_history, then declare_history again to start a new history)"
                    );
                    self.hist.hold(h, horizon);
                }
                Err(e) => {
                    return Err(io::Error::new(
                        e.kind(),
                        format!(
                            "history of himo {h}: cannot open its files, refusing to open for writing (fix the cause, e.g. the file descriptor limit, memory or disk errors, and open again; the history is kept): {e}"
                        ),
                    ));
                }
            }
        }
        if unclean && !readonly && self.hist.any() {
            self.hist.repair.store(true, std::sync::atomic::Ordering::Release);
        }
        Ok(())
    }

    /// 開く道の終わり (WAL の再生と後始末の後、 書き出しの前): きれいに閉じなかった後なら、 宣言した列ごとに cell と集まりの最新を
    /// 突き合わせて揃える ([`Self::reconcile_history`])。 再生や突き合わせが鎖に時刻の戻る entry を足したら繋ぎ直す。
    /// 抜けの印のある列 (#1131) は、 きれいに閉じた後でも揃え、 書き出してから印を下ろす。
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
            // sync する DB の列: 削除の後ろに書き込みが並んだ行のうち、 本当に消えている行は、 削除より後の書き込みを外す (#1093)。 生きた
            // 行は触らない (前の版が、 前の住人の削除を今の住人の履歴に足した DB がある)
            for (slot, eid) in h.take_suspects() {
                if (self.last_local_of_slot(slot) != eid || self.slot_is_dead(slot))
                    && let Err(e) = h.drop_writes_after_delete(slot, eid)
                {
                    eprintln!("warning: history of himo {}: cannot drop the writes after the delete of a row: {e}", h.hid);
                }
            }
            let b = std::time::Instant::now();
            if repair || h.gap_since() != 0 {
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
            if let Err(e) = h.close_gap() {
                eprintln!("warning: history of himo {}: changes missing from the history could not be settled ({e}); the next open by a writer or the next history point tries again", h.hid);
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
        let Some(t) = self.hist_table_of(h.hid) else { return };
        // 全部の行を見る: 抜けの印は、 ここで揃えられなかった行だけに残す (途中で抜けたら印は残る)
        h.begin_heal();
        if let Err(e) = self.hist_open_column(h.hid) {
            self.record_fault(FaultKind::SegmentIo, &format!("history: cannot compare the column with its history ({e})"));
            h.note_gap(0, h.clock()); // どの行かは分からない (`end_heal` を呼ばないので、 次は全部の行を見る)
            return;
        }
        let mut left = Vec::new();
        let mut appends: Vec<HistAppend> = Vec::new();
        for slot in 0..self.max_entities() {
            if t.contains(slot) && self.hist_differences(h, slot, &mut appends).is_err() {
                self.record_fault(FaultKind::DiskSpace, "history: cannot reconcile Leaf");
                left.push(slot);
            }
        }
        for slot in left {
            self.hist_gap(h, slot, h.clock());
        }
        if h.needs_relink() {
            if let Err(e) = h.relink(|eid| self.generations().split(eid).0) {
                eprintln!("warning: history of himo {}: relink failed: {e}", h.hid);
                return;
            }
            let _ = h.rebase();
        }
        // 時刻の分からない 「遅くとも」 は、 列の時計の次と開いた時の壁時計の遅い方 (本当の書き込みは開く前: 列の時計は落ちた entry の
        // 時刻まで進んでいないことがある。 前は列の時計の次で、 本当の書き込みより前の時刻を 「遅くとも」 と言った: レビュー 2 回目 D3)
        let wall = history::pack(Hlc { wall: now_ms(), logical: 0, peer: 0 });
        for (slot, eid, value, at, deleting) in appends {
            let (time, order, mut extra) = match at {
                Some((x, order)) if x & OBSERVED_AT != 0 => (x & !OBSERVED_AT, order, flag::OBSERVED),
                Some((x, order)) => (x, order, 0),
                None => (h.tick().max(wall), 0, flag::OBSERVED),
            };
            if deleting {
                extra |= flag::DELETE;
            }
            if h.note_settled(slot, eid, value, time, extra, order).is_err() {
                self.hist_gap(h, slot, self.hist_not_added(time));
            }
        }
        h.catch_up();
        h.end_heal(&[]);
    }

    /// 紐 `hid` の列を開く: 初めて触る読みは開けないと panic する (#534) ので、 揃える前に開いてみる。
    fn hist_open_column(&self, hid: u16) -> io::Result<()> {
        self.himos[hid as usize].ensure_loaded()?;
        #[cfg(not(target_arch = "wasm32"))]
        if let Backing::Segments(set) = &self.backing {
            set.try_segment(crate::segments::SegmentKind::Ver(u32::from(hid)))?;
        }
        Ok(())
    }

    /// 場所 `slot` の cell と履歴の最新の違いを、 足す entry にして `appends` に積む ([`Self::reconcile_history`] の 1 行分)。
    fn hist_differences(&self, h: &HistCol, slot: u32, appends: &mut Vec<HistAppend>) -> io::Result<()> {
        let hid = h.hid as usize;
        let has_ver = self.has_cell_version();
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
            appends.push((slot, r, None, next_first.map(|nf| (nf | OBSERVED_AT, 0)), true));
        }
        let want = if live { self.himos[hid].get_value(slot) } else { None };
        let want = want.map(|raw| self.history_cell(h.hid, raw)).transpose()?;
        let top = h.latest_value(slot, eid);
        match top {
            Some((v, _)) if v == want => return Ok(()),
            None if want.is_none() => return Ok(()),
            _ => {}
        }
        // 版数 `ver` の書き込みの (時刻, 順)。 最新の entry より後の時だけ。 sync する DB の列は順 (書き手) も揃える: 後から届く、 同じ
        // (wall, logical) の別の peer の書き込みとの前後が、 その書き込みの届いていた peer と同じになる (#1138)
        let at_version = |ver: Hlc, first: bool| {
            let key = (history::pack(ver), if h.is_sync() { history::clock_order(ver) } else { 0 });
            let newer = match h.latest_key(slot, eid) {
                Some(top) => key > top,
                None => first,
            };
            (ver != Hlc::ZERO && newer).then_some((key.0 | OBSERVED_AT, key.1))
        };
        if !live {
            let tomb = self.tombstone_version_of(slot);
            appends.push((slot, eid, None, at_version(tomb, false), true));
            return Ok(());
        }
        // 外さずに足すだけ: entry だけ届いた書き込みも手元で在った書き込み。 cell の値を 「遅くとも」 で足す (時刻は cell の版数が
        // 最新の entry より後ならそれ、 でなければ時計)。 前は cell の版数より新しい entry / cell と同じ値より新しい entry を外していたが、
        // 書き出しをしない像では cell の版数や値が別の書き込み (使い回しで消した版数・別の住人の値) を指すことがあり、 書き出しの済んだ
        // entry まで外した
        let ver = if has_ver { self.version_of(slot, h.hid) } else { Hlc::ZERO };
        appends.push((slot, eid, want, at_version(ver, true), false));
        Ok(())
    }

    /// 抜けの印のある列 (#1131) を開き直さずに揃える ([`Self::history_point`] から、 宣言の lock の下)。 書き手は止めない: 抜けた行を
    /// 1 つずつ、 待たずに握れた時だけ握り、 cell と違えば今の値を 「遅くとも」 で足す (時刻は今: 確定の線より前の答えを変えない)。
    /// 全部揃ったら書き出して印を下ろす。
    fn heal_history(&self, h: &HistCol) -> Result<(), HistoryPointError> {
        let Some(t) = self.hist_table_of(h.hid) else { return Err(HistoryPointError::Unavailable) };
        self.hist_open_column(h.hid).map_err(|_| HistoryPointError::Unavailable)?;
        let slots = h.begin_heal().unwrap_or_else(|| (0..self.max_entities()).filter(|&s| t.contains(s)).collect());
        let mut left = Vec::new();
        let mut result = Ok(());
        for (i, &slot) in slots.iter().enumerate() {
            let Some(_row) = (0..64).find_map(|_| {
                let row = self.row_locks.try_write(slot);
                if row.is_none() {
                    std::thread::yield_now();
                }
                row
            }) else {
                left.push(slot);
                result = Err(HistoryPointError::Busy);
                continue;
            };
            h.begin_write();
            let healed = self.heal_history_slot(h, slot);
            h.end_write();
            if healed.is_err() {
                // まだ空きが無い: 残りも試さない
                left.extend_from_slice(&slots[i..]);
                result = Err(HistoryPointError::Unavailable);
                break;
            }
        }
        h.end_heal(&left);
        result?;
        match h.close_gap() {
            Ok(true) => Ok(()),
            Ok(false) => Err(HistoryPointError::Busy),
            Err(_) => Err(HistoryPointError::Unavailable),
        }
    }

    fn heal_history_slot(&self, h: &HistCol, slot: u32) -> io::Result<()> {
        let mut appends = Vec::new();
        self.hist_differences(h, slot, &mut appends)?;
        for (slot, eid, value, _, deleting) in appends {
            let time = h.tick().max(history::pack(Hlc { wall: now_ms(), logical: 0, peer: 0 }));
            // 後の本当の書き込みの時刻がこれより前にならないように (`hist_note` と同じ)
            h.advance_clock(time);
            if let Some(w) = self.oplog.as_ref() {
                w.observe_hlc(history::unpack(time));
            }
            h.note_raw(slot, eid, value, time, flag::OBSERVED | if deleting { flag::DELETE } else { 0 })?;
        }
        Ok(())
    }

    /// WAL を付ける時 (`spawn_consumer_with_oplog`): WAL の時計を、 宣言した列の時計 (見た最大の時刻) より先へ進める。
    pub(super) fn observe_history_clock(&self, wal: &enchudb_oplog::oplog::OpLog) {
        if !self.hist.any() {
            return;
        }
        // 同期では確定済みの線までに起きた変更が遅れて届くと、履歴は線の直後に置く。
        // この位置を後続のローカル書込みにも渡すと、同じ時刻で peer 番号順に逆転し得る。
        // 既に WAL がある所で declare_history した場合と同じく、次の採番はその先にする。
        let top = self.hist.cols().into_iter().map(|h| {
            if h.is_sync() { h.clock().max(h.fixed().saturating_add(1)) } else { h.clock() }
        }).max().unwrap_or(0);
        wal.observe_history_hlc(history::unpack(top));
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
        self.hist.gone_sync()
    }

    fn hist_col(&self, himo: &str) -> Result<history::HistPin<'_>, HistError> {
        let id = self.himo_id(himo).ok_or(HistError::NotDeclared)?;
        let Some(h) = self.hist.pin(id) else {
            // 持ち越した宣言 (開けなかった / 条件に合わない): 宣言はあるが答えない
            return Err(if self.hist.is_held(id) { HistError::Unavailable } else { HistError::NotDeclared });
        };
        // heads が entry と合わない (readonly で戻せなかった / 書き手で繋げなかった): 答えない
        h.checked_read(())?;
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
    pub fn history_forget_value_index(&self, himo: &str) -> Result<(), HistError> {
        self.hist_col(himo)?.forget_all_decks();
        Ok(())
    }

    /// 切り分け用: 繋ぐ係を止める / 動かす、 周期 (µs) と動き出す遅れ (件) を変える。
    #[doc(hidden)]
    pub fn history_tune_linker(&self, himo: &str, run: bool, period_us: Option<u64>, start: Option<u64>) -> Result<(), HistError> {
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
    pub fn history_value_index_detail(&self, himo: &str) -> Result<Vec<history::ValueIndexDetail>, HistError> {
        Ok(self.hist_col(himo)?.e_deck_detail())
    }

    /// 測り用: entry の file の待ちの重ならない random な読み 1 回の ns (`HistCol::probe_dependent_reads`)。
    #[cfg(feature = "column-history-bench")]
    #[doc(hidden)]
    pub fn history_probe_dependent_reads(&self, himo: &str, n: u32) -> Result<f64, HistError> {
        Ok(self.hist_col(himo)?.probe_dependent_reads(n))
    }

    /// 試験用 (crashsim の build だけ): file の version を戻す書き込みを失敗させる (`on`) / 戻す。
    #[cfg(feature = "crashsim")]
    #[doc(hidden)]
    pub fn history_test_fail_unstamp(&self, on: bool) {
        self.hist.test_fail_unstamp.store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// 試験用 (crashsim の build だけ): 宣言 (`tables` の `HIS1`) の書き込みを失敗させる (`on`) / 戻す。
    #[cfg(feature = "crashsim")]
    #[doc(hidden)]
    pub fn history_test_fail_declarations(&self, on: bool) {
        self.hist.test_fail_decls.store(on, std::sync::atomic::Ordering::Relaxed);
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
    pub fn history_marks(&self, himo: &str) -> Result<(u64, Option<u64>, usize), HistError> {
        let h = self.hist_col(himo)?;
        Ok((h.checkpoint_mark(), h.restored_mark(), h.deck_count()))
    }

    /// 列 `himo` の区間の大きさ (entry の数) と、 残した最初の位置 (試験・測り用)。
    #[doc(hidden)]
    pub fn history_sections(&self, himo: &str) -> Result<(u64, u64), HistError> {
        let h = self.hist_col(himo)?;
        Ok((h.section_entries(), h.boundary()))
    }

    /// 列 `himo` の抜け (試験・調べ用): (まだ揃えていない抜けの一番早い時刻 (0 = 無い), 揃え終えた抜けの区間)。
    #[doc(hidden)]
    pub fn history_gap(&self, himo: &str) -> Result<(u64, Option<(u64, u64)>), HistError> {
        let h = self.hist_col(himo)?;
        Ok((h.gap_since(), h.healed_gap()))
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
    pub fn history_raw(&self, eid: enchudb_oplog::EntityId, himo: &str) -> Vec<(u64, u32, u64, u64, u64, u64)> {
        // 掴んで読む (古い区間を捨てる側が読んでいる区間を外さない)
        match self.himo_id(himo).and_then(|id| self.hist.pin(id)) {
            Some(h) => h.raw_entries(enchudb_oplog::eid_local(eid)),
            None => Vec::new(),
        }
    }

    /// (係の今の遅れ, 前に聞いてからの遅れの最大, 差分の並びの memory)。
    #[doc(hidden)]
    pub fn history_e_stats(&self, himo: &str) -> Result<(u64, u64, usize), HistError> {
        let h = self.himo_id(himo).and_then(|id| self.hist.get(id)).ok_or(HistError::NotDeclared)?;
        Ok(h.e_stats())
    }

    /// 列 `himo` の場所ごとの最新を、 開く時に file から戻せたか (試験用: 戻せなければ entry から繋ぎ直した)。
    #[doc(hidden)]
    pub fn history_heads_loaded(&self, himo: &str) -> Result<bool, HistError> {
        Ok(self.hist_col(himo)?.heads_loaded())
    }

    /// ローカルの履歴を持つ列の位置を一度に控える。WAL の有無を問わない。
    /// 書き手が並行していても、成功したら全列の履歴に共通の一時点。書き込みと重なって
    /// 確かめられなければ [`HistoryPointError::Busy`]。複数の書き込みを 1 つの取引にはしない。
    ///
    /// 控えを外に渡す前に DB を書き出すこと。控えは DB の書き出しも履歴の保護もしない。
    /// 同じ宣言のまま履歴を残し、元の行番号を使う。同期する DB は別の時刻の変更が後から入るので対象外。
    ///
    /// 空き不足などで、cell は書けたのに履歴に入らなかった変更がある列を選ぶと、まず抜けた行の今の値を
    /// 「遅くともこの時刻」の変更として足し、書き出してから控える (書き手は止めない)。まだ足せなければ
    /// [`HistoryPointError::Unavailable`]。印は DB に残るので開き直しても忘れず、書き手で開く時にも揃える。
    /// 他の列や表の書き込みの失敗では断らない。揃えた後も、抜けていた間の時刻の読みは入らなかった変更を含まない。
    /// 0.43.0 以前の書き手が抜かした変更には印が無く、分からない。
    pub fn history_point(&self, himos: &[&str]) -> Result<HistoryPoint, HistoryPointError> {
        if self.is_readonly() || self.is_replica() || self.hist_sync() {
            return Err(HistoryPointError::Unsupported);
        }
        let _decl = self.hist.decl_lock.lock().unwrap_or_else(|p| p.into_inner());
        let mut cols = himos.iter().map(|name| self.hist_col(name)).collect::<Result<Vec<_>, _>>()?;
        cols.sort_unstable_by_key(|h| h.hid);
        for h in cols.iter().filter(|h| h.gap_since() != 0) {
            self.heal_history(h)?;
        }
        HistoryPoint::capture(&cols)
    }

    /// [`Self::history_point`] で控えた時点の値。削除前の行も元の eid で読める。
    pub fn value_at_point(&self, eid: enchudb_oplog::EntityId, himo: &str, point: &HistoryPoint) -> Result<At, HistoryPointError> {
        let h = self.hist_col(himo)?;
        let t = point.time(&h)?;
        Ok(h.value_linked(self.slot_unchecked(eid), enchudb_oplog::eid_local(eid), t).map_err(HistError::from)?)
    }

    /// [`Self::history_point`] で控えた時点に `value` を持っていた行 (順不同)。
    pub fn pull_at_point(&self, himo: &str, value: u64, point: &HistoryPoint) -> Result<Vec<enchudb_oplog::EntityId>, HistoryPointError> {
        let h = self.hist_col(himo)?;
        let t = point.time(&h)?;
        if value == history::ABSENT {
            return Ok(Vec::new());
        }
        let peer = self.peer_id();
        Ok(h.pull_linked(value, t).map_err(HistError::from)?.into_iter().map(|l| enchudb_oplog::make_eid(peer, l)).collect())
    }

    /// [`Self::pull_at_point`] と同じ時点の件数。結果の行番号を列挙しない。
    pub fn count_at_point(&self, himo: &str, value: u64, point: &HistoryPoint) -> Result<usize, HistoryPointError> {
        let h = self.hist_col(himo)?;
        let t = point.time(&h)?;
        if value == history::ABSENT {
            return Ok(0);
        }
        Ok(h.count_linked(value, t).map_err(HistError::from)?)
    }

    /// 行 `eid` (世代 | 場所) の列 `himo` の、 時点 `t` (`history::pack` した HLC) の値。 始まりより前は `TooOld`。 場所が使い回された後も、
    /// 前の住人の eid で前の住人の値を読む。
    pub fn value_at(&self, eid: enchudb_oplog::EntityId, himo: &str, t: u64) -> Result<At, HistError> {
        let h = self.hist_col(himo)?;
        let local = enchudb_oplog::eid_local(eid);
        h.checked_read(h.value_at(self.slot_unchecked(eid), local, t)?)
    }

    /// 行 `eid` の列 `himo` の `n` 回目の変更 (宣言の時の値 / 最初の書き込み = 0)。
    pub fn value_at_seq(&self, eid: enchudb_oplog::EntityId, himo: &str, n: u64) -> Result<Option<Change>, HistError> {
        let h = self.hist_col(himo)?;
        h.checked_read(h.at_seq(self.slot_unchecked(eid), enchudb_oplog::eid_local(eid), n))
    }

    /// 行 `eid` の列 `himo` の変更の一覧 (古い順)。
    pub fn history(&self, eid: enchudb_oplog::EntityId, himo: &str) -> Result<Vec<Change>, HistError> {
        let h = self.hist_col(himo)?;
        h.checked_read(h.history(self.slot_unchecked(eid), enchudb_oplog::eid_local(eid)))
    }

    /// 時点 `t` に列 `himo` が `value` だった行 (eid、 順不同)。 値ごとに、 最初に見た時に差分の並びを作り、 後は裏の係が足す。
    pub fn pull_at(&self, himo: &str, value: u64, t: u64) -> Result<Vec<enchudb_oplog::EntityId>, HistError> {
        let h = self.hist_col(himo)?;
        // 今の円柱の近道 (t ≥ 時計) は外した: cell を書いた後・entry を足す前に読むと後の変更を含み、 entry が足された後は消えた (レビュー
        // 1 回目の 6)。 今は entry を cell より先に足し、 確定の線 (`history_clock`) 以下の時点の答えは後から変わらない
        let peer = self.peer_id();
        h.checked_read(h.pull_at_e(value, t)?.into_iter().map(|l| enchudb_oplog::make_eid(peer, l)).collect())
    }

    /// schema 用。`pull_at` と同じ行の数。過去の行 ID の一覧は作らない。
    #[doc(hidden)]
    pub fn count_at(&self, himo: &str, value: u64, t: u64) -> Result<usize, HistError> {
        let h = self.hist_col(himo)?;
        h.checked_read(h.count_at_e(value, t)?)
    }

    /// 列 `himo` の確定の線: この時刻以下の時点の読み (`value_at` / `pull_at`) は後から変わらない。 書きかけが無ければ見た最大の時刻
    /// (= 今)。 書き手が並んで書き続ける間は遅れうる。 sync する DB は、 さらに全 peer が受け取り済みの線
    /// ([`Self::set_history_received_line`]、 まだ無ければ始まり) を越えない (他の peer の書き込みは後から古い時刻で届く)。
    pub fn history_clock(&self, himo: &str) -> Result<u64, HistError> {
        Ok(self.hist_col(himo)?.settled())
    }

    /// 列 `himo` の今の確定の線を、 書きかけが無ければ壁時計の今の ms の終わりより後まで進めて返す: 列の時計と WAL の時計を次の ms の
    /// 始まりまで進めてから ([`Self::history_clock`] と同じに) 書きかけを数える。 後の書き込みの時刻は次の ms 以後なので、 返した時刻の
    /// ms までの時点の読みは後から変わらない (時計を進めずに確定の線だけを返すと、 同じ ms の後の書き込みがその ms の読みに入った:
    /// レビュー B2)。 readonly は進めない。
    pub fn history_settle_now(&self, himo: &str) -> Result<u64, HistError> {
        let h = self.hist_col(himo)?;
        if !self.is_readonly() {
            let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0);
            let next = Hlc { wall: ms.saturating_add(1), logical: 0, peer: 0 };
            let t = history::pack(next);
            // 宣言した列の時計を全部進める (WAL の無い DB は列ごとの時計で刻む: 名を挙げた列だけを進めると、 別の列へ同じ ms に書いた
            // 分が返した時刻以下に入った: レビュー 2 回目 D4)
            for c in self.hist.cols() {
                if t > c.clock() {
                    c.advance_clock(t);
                }
            }
            if let Some(w) = self.oplog.as_ref() {
                w.observe_hlc(next);
            }
        }
        Ok(h.settled())
    }

    /// 列 `himo` の履歴の大きさ: (entry の数 (外した物を除く), 「遅くとも」 の entry の数, entry の segment の byte, heads の byte)。
    pub fn history_stats(&self, himo: &str) -> Result<(u64, u64, u64, u64), HistError> {
        let h = self.hist_col(himo)?;
        let (n, obs) = h.counts();
        let (eb, hb) = h.disk_bytes();
        Ok((n, obs, eb, hb))
    }

    /// 列 `himo` の始まり (`history::pack` した時刻): これより前の時点の読みは `TooOld`。
    pub fn history_starts_at(&self, himo: &str) -> Result<u64, HistError> {
        Ok(self.hist_col(himo)?.horizon())
    }

    /// 列 `himo` の時点 `t` (`history::pack`) より古い履歴を区間ごと捨てる (MariaDB の `DELETE HISTORY … BEFORE SYSTEM_TIME`)。
    /// いつ・どれだけ捨てるか (何日分・1 行あたり何回) はアプリが決めて呼ぶ。 entry の時刻が全部 min(t, 確定の線) 以下の区間だけを
    /// 捨てる (区間は既定 2^20 件)。 新しい始まりは捨てた entry の時刻の最大 (≤ t): それより前の時点は `TooOld`。 捨てる区間が無ければ
    /// None。 書き手は止めない。
    ///
    /// sync する DB: 求め `t` を列に置き、 min(t, 全 peer が受け取り済みの線) まで捨てる (線が後で進めばそこでまた捨てる)。 ホストで
    /// 呼ぶと、 ホストは求めを client に配る (`enchudb-transport` の `HttpHost`、 client は受けた求めを同じく min(t, 線) で当てる)。
    /// client で呼んだ求めは配らない (その client だけ)。
    pub fn delete_history_before(&self, himo: &str, t: u64) -> Result<Option<history::DropReport>, String> {
        let id = self.himo_id(himo).ok_or_else(|| format!("delete_history_before: unknown column '{himo}'"))?;
        if self.is_readonly() {
            return Err("delete_history_before: the DB is open readonly".into());
        }
        let _one = self.hist.trim_lock.lock().unwrap_or_else(|p| p.into_inner());
        // 列は engine の寿命の間生きる (`Histories::owned`)。 掴まない (掴むと自分を待つ)
        let h = self.hist.get(id).ok_or_else(|| format!("delete_history_before: '{himo}' has no history"))?;
        if h.ambiguous_order() {
            return Err("delete_history_before: the order of legacy clocks is ambiguous".into());
        }
        if h.heads_stale() {
            return Err("delete_history_before: heads are not rebuilt".into());
        }
        if h.is_sync() {
            // sync する DB: 求めを置いて (ホストは client に配る、 `history_trim_requests`)、 min(t, 確定済みの線) まで捨てる。 線が後で
            // 進めば、 そこでまた捨てる (`set_history_received_line`)
            h.request_trim(t);
            let at = t.min(h.fixed());
            let r = h.drop_before(at, || self.hist.quiesce(id)).map_err(|e| format!("delete_history_before: {e}"))?;
            h.note_trim_done(at);
            return Ok(r);
        }
        h.drop_before(t, || self.hist.quiesce(id)).map_err(|e| format!("delete_history_before: {e}"))
    }
}
#[allow(dead_code)]
fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

// ─── sync する DB の線 (確定の線・古い履歴を捨てる求め・取り直し) ───

impl Engine {
    /// sync する DB: 全 peer が受け取り済みの線 `line` (HLC がこれ以下の record は、 数える全部の peer が受け取った) を宣言した列に
    /// 置く。 ホストは自分の忘れてよい線 (`forget_deletes_before` に渡す線)、 client はホストから受けた線で呼ぶ (`enchudb-transport`
    /// の `HttpHost` と `Syncer::pull_once` が呼ぶ。 自分で組んだ形の sync はアプリが呼ぶ)。 下げない。
    ///
    /// 宣言した列の確定の線 ([`Self::history_clock`]) は min(列の確定の線, この線)、 この線以下の時刻の書き込みはもう履歴に足さない
    /// (線を配った後に戻ってきた peer の古い書き込み: LWW で勝てば今の値には当て、 履歴は線の直後に 「遅くとも」 で置く。 負ければ
    /// 入れない)。 線が進んで、 古い履歴を捨てる求め ([`Self::delete_history_before`]) が残っていれば、 min(求め, 線) まで捨てる。
    pub fn set_history_received_line(&self, line: Hlc) {
        if !self.hist.any() || line == Hlc::ZERO || self.is_readonly() {
            return;
        }
        // 線と同じ ms・logical で peer の大きい record はまだ届きうる: 詰めた時刻の 1 つ手前まで
        let t = history::pack(line).saturating_sub(1);
        if let Some(w) = self.oplog.as_ref() {
            w.observe_hlc(line);
        }
        for h in self.hist.declared() {
            let Some(c) = self.hist.get(h as usize) else { continue };
            if c.is_sync() {
                c.advance_line(t);
            }
        }
        // 線を越えた削除の消えた行は忘れる (その削除より前の書き込みは、 もう履歴に入らない)
        self.hist.gone_forget_upto(t);
        self.apply_history_trims();
    }

    /// 列 `himo` の、 全 peer が受け取り済みの線 (`history::pack` した時刻、 sync しない列は 0)。
    pub fn history_received_line(&self, himo: &str) -> Result<u64, HistError> {
        Ok(self.hist_col(himo)?.line())
    }

    /// 古い履歴を捨てる求めのうち、 当てられる所 (min(求め, 確定済みの線)) が前に当てた所より先の列を捨て直す。
    fn apply_history_trims(&self) {
        for h in self.hist.declared() {
            let id = h as usize;
            let Some(c) = self.hist.get(id) else { continue };
            let Some(t) = c.trim_due() else { continue };
            let _one = self.hist.trim_lock.lock().unwrap_or_else(|p| p.into_inner());
            if c.heads_stale() || c.ambiguous_order() {
                continue;
            }
            match c.drop_before(t, || self.hist.quiesce(id)) {
                Ok(_) => c.note_trim_done(t),
                Err(e) => eprintln!("warning: history of himo {h}: cannot drop old history before {t}: {e}"),
            }
        }
    }

    /// sync する DB の、 古い履歴を捨てる求め (列の名前, `history::pack` した時刻)。 ホストはこれを client に配る (`HttpHost` の pull の
    /// 返事、 求めた client だけ)。 求めは [`Self::delete_history_before`] がホストで置く。
    pub fn history_trim_requests(&self) -> Vec<(String, u64)> {
        if !self.hist.any() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for h in self.hist.declared() {
            let Some(c) = self.hist.get(h as usize) else { continue };
            let t = c.trim_request();
            if c.is_sync() && t > 0 {
                out.push((self.himo_name_at(h as usize).unwrap_or_default().to_string(), t));
            }
        }
        out
    }

    /// ホストから受けた、 古い履歴を捨てる求め (列の名前, 時刻) を当てる: 宣言した sync の列は求めを置いて min(求め, 確定済みの線) まで
    /// 捨てる (線が後で進めば、 そこでまた捨てる)。 宣言していない列・知らない列は何もしない。
    pub fn apply_history_trim_requests(&self, reqs: &[(String, u64)]) {
        if !self.hist.any() || self.is_readonly() {
            return;
        }
        let mut any = false;
        for (name, t) in reqs {
            let Some(id) = self.himo_id(name) else { continue };
            let Some(c) = self.hist.get(id) else { continue };
            if c.is_sync() {
                any |= c.request_trim(*t);
            }
        }
        if any {
            self.apply_history_trims();
        }
    }

    /// sync する DB: 取り直し (truncation → state) を受けた。 `as_of` より前の書き込みは届いていないことがある (履歴に穴が空く) ので、
    /// 宣言した列の始まりを `as_of` へ進める (それより前の時点は `TooOld`、 `Syncer` の state の取り直しが呼ぶ)。
    pub fn history_restart_at(&self, as_of: Hlc) {
        if !self.hist.any() || as_of == Hlc::ZERO || self.is_readonly() {
            return;
        }
        let t = history::pack(as_of);
        for h in self.hist.declared() {
            let Some(c) = self.hist.get(h as usize) else { continue };
            if c.is_sync() {
                // 始まりまでの今の書き込みを繋いでから (始まりの値は始まり以前の最新の entry)
                c.catch_up();
                c.restart_at(t);
            }
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod wal_history_boundary {
    use super::*;

    struct Temp(std::path::PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    // 実時間を変えずに、宣言の直後に同じ ms で WAL を付ける場合と同じ時計を用意する。
    // 以前の時点の答えと、その後の全版の順序の両方を確かめる。
    fn check_boundary(tag: &str, at_end: bool) {
        let root = std::env::temp_dir().join(format!("enchu_history_handoff_{}_{tag}_{}", std::process::id(), now_ms()));
        std::fs::create_dir(&root).unwrap();
        let tmp = Temp(root);
        let path = tmp.0.join("db");
        let path = path.to_str().unwrap();
        let mut e = Engine::create_with_capacity(path, 4096).unwrap();
        e.define_table("t", 32).unwrap();
        e.define_himo_in("t", "v", crate::ValueType::Number, 0).unwrap();
        e.flush().unwrap();
        e.persist_tables().unwrap();
        let name = "t.v";
        assert!(e.declare_history(name).unwrap());
        let row = e.entity_in("t").unwrap();
        let wall = now_ms() + 60_000;
        let before = if at_end {
            history::pack(Hlc { wall: wall + 1, logical: 0, peer: 0 }) - 1
        } else {
            history::pack(Hlc { wall, logical: 42, peer: 0 })
        };
        e.hist_col(name).unwrap().advance_clock(before);
        assert_eq!(e.history_clock(name).unwrap(), before);
        assert_eq!(e.value_at(row, name, before).unwrap().value, None);
        assert!(e.pull_at(name, 32, before).unwrap().is_empty());

        let e = Engine::concurrentize_with_oplog(e, 4 << 20).unwrap();
        for value in 1..=32u32 {
            e.tie_to(row, name, value);
        }
        let check = |e: &Engine| {
            let changes = e.history(row, name).unwrap();
            assert_eq!(changes.len(), 32);
            assert_eq!(e.value_at(row, name, before).unwrap().value, None, "a settled answer changed after attaching the WAL");
            assert!(e.pull_at(name, 32, before).unwrap().is_empty());
            let mut previous = before;
            for (i, c) in changes.into_iter().enumerate() {
                assert!(!c.observed && c.time > previous);
                assert_eq!(history::unpack(c.time).wall, wall + u64::from(at_end));
                assert_eq!(c.value, Some(i as u64 + 1));
                assert_eq!(e.value_at_seq(row, name, i as u64).unwrap(), Some(c));
                assert_eq!(e.value_at(row, name, c.time).unwrap().seq, Some(i as u64));
                assert_eq!(e.pull_at(name, i as u64 + 1, c.time).unwrap(), vec![row]);
                previous = c.time;
            }
        };
        check(&e);
        e.oplog_sync().unwrap();
        drop(e);
        let e = Engine::open_concurrent_with_oplog(path, 4 << 20).unwrap();
        check(&e);
    }

    #[test]
    fn last_tick_remains_settled_when_wal_attaches() {
        check_boundary("last", true);
    }

    #[test]
    fn ordinary_tick_does_not_advance_to_another_millisecond() {
        check_boundary("middle", false);
    }
}

#[cfg(test)]
mod gap_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// #1131: 印だけが変わっても、 次の書き出しがその列を飛ばさない (`write_out_history` は `has_dirty` の列だけを書く)。
    #[test]
    fn a_mark_alone_makes_the_column_dirty() {
        let dir = std::env::temp_dir().join(format!("enchu-gap-dirty-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut e = Engine::create_with_capacity(dir.to_str().unwrap(), 4096).unwrap();
        e.define_table("t", 8).unwrap();
        e.define_himo_in("t", "x", ValueType::Number, 0).unwrap();
        e.persist_tables().unwrap();
        e.declare_history("t.x").unwrap();
        e.flush_clean().unwrap();
        drop(e);
        let e = Engine::open(dir.to_str().unwrap()).unwrap();
        let h = e.hist.get(e.himo_id("t.x").unwrap()).unwrap();
        assert!(!h.has_dirty(), "前提: 開き直した直後は書き出すものが無い");
        h.note_gap(0, 7);
        assert!(h.has_dirty());
        drop(e);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1131: 書き手が inflight から出た時には、 抜けの印がもう立っている (控える側は、 書き手の居ない事を見た後に印を読む)。
    #[test]
    fn a_gap_is_marked_before_the_writer_leaves() {
        for wal in [false, true] {
            let dir = std::env::temp_dir().join(format!("enchu-gap-order-{wal}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let mut e = Engine::create_with_capacity(dir.to_str().unwrap(), 4096).unwrap();
            e.define_table("t", 8).unwrap();
            e.define_himo_in("t", "x", ValueType::Number, 0).unwrap();
            e.persist_tables().unwrap();
            e.declare_history_with_sections("t.x", 4).unwrap();
            let e = if wal { Engine::concurrentize_with_oplog(e, 1 << 20).unwrap() } else { Engine::concurrentize(e) };
            let r = e.entity_in("t").unwrap();
            let id = e.himo_id("t.x").unwrap();
            for i in 0..16u32 {
                e.tie_to(r, "t.x", i);
            }
            std::fs::create_dir(dir.join(format!("hist/{id:04}.000001.sec"))).unwrap();
            let h = e.hist.get(id).unwrap();
            let seen = std::sync::Arc::new(AtomicU64::new(u64::MAX));
            let s = seen.clone();
            *h.test_after_write.lock().unwrap() = Some(Box::new(move |h: &HistCol| s.store(h.gap_since(), Ordering::SeqCst)));
            e.tie_to(r, "t.x", 16u32);
            assert_eq!(e.history(r, "t.x").unwrap().len(), 16, "前提: 本当に抜けた");
            let marked = seen.swap(u64::MAX, Ordering::SeqCst);
            assert!(marked != 0 && marked != u64::MAX, "書き込み: 出た後に印が無い (wal {wal})");
            // 外す道も同じ: 印を下ろした所から
            h.put_gap_for_test(0);
            e.untie(r, "t.x");
            let marked = seen.swap(u64::MAX, Ordering::SeqCst);
            assert!(marked != 0 && marked != u64::MAX, "外し: 出た後に印が無い (wal {wal})");
            *h.test_after_write.lock().unwrap() = None;
            std::fs::remove_dir(dir.join(format!("hist/{id:04}.000001.sec"))).unwrap();
            drop(e);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// #1139: 中継した record の WAL の再生。 LWW で負けた Tie / Untie と 2 人目の削除を履歴に足せなければ、 開くのを断る印を立てる (WAL を
    /// 畳むと二度と届かない)。 履歴にもう在る物 (本体が WAL より先に書き出された形) は、 空きが無くても断らない。
    #[test]
    fn replaying_a_relayed_change_the_history_cannot_take_refuses_the_open() {
        use enchudb_oplog::oplog::DecodedOp;
        let dir = std::env::temp_dir().join(format!("enchu-gap-replay-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut e = Engine::create_with_capacity(dir.to_str().unwrap(), 4096).unwrap();
        e.define_table("t", 64).unwrap();
        e.define_himo_in("t", "x", ValueType::Number, 0).unwrap();
        e.enable_sync_tables().unwrap();
        let e = Engine::concurrentize_with_oplog(e, 1 << 20).unwrap();
        e.set_peer_id(2);
        e.declare_history_with_sections("t.x", 4).unwrap();
        let hid = e.himo_id("t.x").unwrap();
        let x = hid as u16;
        let wall = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64 + 5_000;
        let at = |d: u64, peer: u32| Hlc { wall: wall + d, logical: 0, peer };
        let (live, dead) = (enchudb_oplog::make_eid(1, 0), enchudb_oplog::make_eid(1, 1));
        let tie = |eid, value| DecodedOp::Tie { eid, himo_id: x, value };
        for (op, t) in [
            (tie(live, 1), 0),
            (tie(dead, 1), 1),
            (tie(live, 3), 20),
            (DecodedOp::Delete { eid: dead }, 21),
        ] {
            e.replay_relayed_op(&op, at(t, 1), 1);
        }
        assert!(!e.generations().take_replay_unraised(), "前提: 空きがある");
        let h = e.hist.get(hid).unwrap();
        let filler = e.entity_in("t").unwrap();
        let full = || {
            for i in 0..16u32 {
                if i == 0 || !h.len().is_multiple_of(16) {
                    e.tie_to(filler, "t.x", 100 + i);
                }
            }
            let next = dir.join(format!("hist/{hid:04}.{:06}.sec", h.len() / 16));
            std::fs::create_dir(&next).unwrap();
            next
        };
        let changes = [
            ("負けた Tie", tie(live, 2), at(10, 3)),
            ("負けた Untie", DecodedOp::Untie { eid: live, himo_id: x }, at(11, 3)),
            ("消えた行宛ての Tie", tie(dead, 2), at(12, 3)),
            ("2 人目の削除", DecodedOp::Delete { eid: dead }, at(30, 3)),
        ];
        let rows = [live, dead].map(|w| e.generations().split(e.history_row_of(w).map(enchudb_oplog::eid_local).unwrap()));
        let entries = || rows.map(|(slot, _)| h.identity_entries(slot, e.last_local_of_slot(slot)).len());
        let before = entries();
        let next = full();
        for (what, op, t) in &changes {
            e.replay_relayed_op(op, *t, 3);
            assert!(e.generations().take_replay_unraised(), "{what}: 履歴に足せないのに開く");
        }
        assert_eq!(entries(), before, "前提: 足せていない");
        std::fs::remove_dir(&next).unwrap();
        for (what, op, t) in &changes {
            e.replay_relayed_op(op, *t, 3);
            assert!(!e.generations().take_replay_unraised(), "{what}: 空きがあるのに断る");
        }
        assert_eq!(entries(), [before[0] + 2, before[1] + 2]);
        let next = full();
        for (what, op, t) in &changes {
            e.replay_relayed_op(op, *t, 3);
            assert!(!e.generations().take_replay_unraised(), "{what}: 履歴にもう在るのに開くのを断る");
        }
        std::fs::remove_dir(&next).unwrap();
        drop(e);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
