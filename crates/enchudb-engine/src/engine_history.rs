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
//! - 削除優先は cell の決まり。 履歴は削除の HLC で線を引く: 消えた行宛てで当たらなかった書き込みは、 一番古い削除より前の時刻なら
//!   消えた行の鎖に入れる (`hist_note_unapplied`、 `Syncer` と WAL の中継の再生が渡す)。 より後の物は入れない。 消えた行は宛名から
//!   引く (`history_row_of`: 生きている行はこの DB の番号、 消えた他の peer の行は世界番号 (棚)、 自分の行は宛名の番号)
//! - 他の peer の行は世界番号の棚 (`HistCol::lane_or_make`)。 受けた削除・自分の削除は宣言した sync の列の全部の棚に足す (2 人が
//!   別々に消した行: 届いた順によらない)
//! - 確定の線は全 peer が受け取り済みの線 (ホストの忘れてよい線、 `set_history_received_line`)。 線以下の時刻の書き込みは確定した区間を
//!   変えない: 勝てば線の直後に 「遅くとも」、 負ければ入れない
//! - 古い履歴を捨てる求めはホストで置いて client に配る (`history_trim_requests` / `apply_history_trim_requests`)。 各 peer は
//!   min(求め, 線) まで捨てる。 取り直し (state) を受けたら始まりを `as_of` へ (`history_restart_at`)
//! - 名前で束ねた行 (`merge_entity_into`: `pkformer` / `Alias` / #612 の別名): 消える側の書き込みを残る側の鎖へ写し
//!   (`hist_fold_copy`、 確定の線以下も本当の時刻で)、 消える側の entry は外す (`hist_fold_void`)。 束ねた行は時点によらず 1 行
//! - 改名の分け (#765、 束ねた行を 2 つに戻す) の値の付け替えは、 今まで通り 「遅くとも」 の entry (届いた順で答えが割れうる)
use super::*;
use crate::history::{self, flag, At, Change, HistCol, HistError};
use enchudb_oplog::Hlc;

thread_local! {
    /// WAL の再生が当てている Delete の (場所, record の行) ([`Engine::deleted_row_of`])
    pub(super) static REPLAY_DELETE_ROW: std::cell::Cell<Option<(u32, u32)>> = const { std::cell::Cell::new(None) };
}

/// 突き合わせの足す entry の時刻に立てる 「遅くとも」 の bit (時刻は 2^63 未満)。
const OBSERVED_AT: u64 = 1 << 63;

/// 0.41 の sync する DB の列を棚へ移した数 ([`Engine::hist_move_to_lanes`])。
#[derive(Default, Debug)]
pub(super) struct MoveReport {
    /// 棚へ移した他の peer の行
    pub rows: u64,
    /// 写した entry
    pub entries: u64,
    /// 世界番号を引けずに場所の配列に残した、 場所の前の住人の行
    pub kept_unknown: u64,
}

/// 時刻を運べない engine の中の道が履歴に渡す印 (`ZERO` は WAL の無い session のユーザの書き込み = engine の時計)。
pub(super) const HIST_NO_TIME: Hlc = Hlc { wall: 0, logical: 1, peer: u32::MAX };

impl Engine {
    /// 書き手の道 (`live_set` / `live_remove`、 行の lock の下) から: 列 `h` の場所 `slot` の identity に 1 件足す。 `hlc` が `ZERO`
    /// (時刻を運べない道) なら 「遅くとも」 の印を付けて列の時計で置く。 書き手は糸なしで足すだけ (裏の係と読み手が繋ぐ)。
    pub(super) fn hist_note(&self, h: &HistCol, slot: u32, value: Option<u64>, hlc: Hlc, deleting: bool) {
        // 行の削除は場所の世代を上げる前に cell を落とす (今の住人)。 開く時の後始末 (死んだ場所の残りの cell) は最後の行
        let eid = if deleting { self.deleted_row_of(slot) } else { self.generations().local(slot) };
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
            let peer = if hlc == Hlc::ZERO || hlc == HIST_NO_TIME { 0 } else { hlc.peer };
            // 他の peer の行は書き手の棚 (世界番号で引く)
            let Some((c, s, e)) = self.hist_shelf(h, slot, eid, true) else { return };
            if c.note_raw_by(s, e, value, time, extra, peer).is_err() {
                self.record_fault(FaultKind::DiskSpace, "history: cannot grow the history segment — the change is not in the history");
            }
            return;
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

    // ─── 他の peer の行の棚 (世界番号で引く) ───
    //
    // sync する DB の列は、 他の peer の行の履歴を、 この DB の場所 (使い回される) でなく世界番号 (書き手の peer, 書き手の番号) で
    // 引く棚に置く (`HistCol::lane_or_make`: 書き手の peer ごとの列、 場所 = 書き手の番号の場所)。 消えた行も、 削除だけ届いた行も、
    // 場所を使い回した後も同じ棚なので、 消えた行を引く表・削除の時刻の表は要らない。 自分の行は今の場所の配列のまま。

    /// 場所 `slot` の行 `row` (この DB の番号) が他の peer の行なら、 その世界番号 (書き手の peer, 書き手の番号)。 写像 (逆写像) は場所の
    /// 今の行の物: `row` が場所の最後の行でなければ (使い回した場所の前の住人、 WAL の再生) 場所の前の住人の記録 (`prev.seg`) から。
    #[inline]
    fn hist_world_of(&self, slot: u32, row: u32) -> Option<(enchudb_oplog::PeerId, u32)> {
        let w = self.eid_translator.reverse_fast(slot);
        // 場所の今の行 (生きている行 / 最後の行): 写像が答え (写像が無ければ自分の行)
        if row == self.generations().local(slot) || row == self.last_local_of_slot(slot) {
            return w;
        }
        self.hist_world_of_prev(slot, row)
    }

    #[cold]
    fn hist_world_of_prev(&self, slot: u32, row: u32) -> Option<(enchudb_oplog::PeerId, u32)> {
        let r = self.generations().prev.record_of(slot, row)?;
        (r.kind == crate::prev_slots::PrevKind::Translated).then_some((r.peer, r.number))
    }

    /// 列 `h` (sync する DB の列) の、 場所 `slot` の行 `row` の棚: 他の peer の行なら (書き手の棚, 書き手の場所, 書き手の番号)。 自分の
    /// 行 / sync しない列は (列, 場所, 番号) のまま。 `make` なら棚が無ければ作る (書き手の道)。
    #[inline]
    fn hist_shelf<'a>(&self, h: &'a HistCol, slot: u32, row: u32, make: bool) -> Option<(&'a HistCol, u32, u32)> {
        if !h.is_sync() {
            return Some((h, slot, row));
        }
        match self.hist_world_of(slot, row) {
            None => Some((h, slot, row)),
            Some((peer, w)) => self.hist_lane(h, peer, w, make),
        }
    }

    /// 世界番号 (`peer`, `w`) の棚。
    fn hist_lane<'a>(&self, h: &'a HistCol, peer: enchudb_oplog::PeerId, w: u32, make: bool) -> Option<(&'a HistCol, u32, u32)> {
        let l = if make {
            match h.lane_or_make(peer) {
                Ok(l) => l,
                Err(_) => {
                    self.record_fault(FaultKind::DiskSpace, "history: cannot make the shelf of a peer — the change is not in the history");
                    return None;
                }
            }
        } else {
            h.lane(peer)?
        };
        Some((l, HistCol::lane_slot(w), w))
    }

    /// 世界番号 `world` の棚 (他の peer の行は書き手の棚、 自分の行は場所の配列: 番号 = 世代 | 場所)。 自分の行の場所が次の住人の
    /// 物なら `PEND` (鎖の頭にしない)。
    fn hist_world_shelf<'a>(&self, h: &'a HistCol, world: enchudb_oplog::EntityId, make: bool) -> Option<(&'a HistCol, u32, u32, u32)> {
        let (peer, number) = (enchudb_oplog::eid_peer(world), enchudb_oplog::eid_local(world));
        if peer != self.peer_id() {
            return self.hist_lane(h, peer, number, make).map(|(c, s, e)| (c, s, e, 0));
        }
        // 自分の行: 畳んだ自分の行は残した行 (別名)
        let row = match self.resolve_remote_eid_existing(world) {
            Some(l) => {
                let slot = self.slot_unchecked(l);
                if self.eid_translator.reverse_fast(slot).is_some() {
                    // 自分の行を他の peer の行へ畳んだ (残した行は他の peer の行): その棚
                    let (p, w) = self.eid_translator.reverse_fast(slot)?;
                    return self.hist_lane(h, p, w, make).map(|(c, s, e)| (c, s, e, 0));
                }
                self.last_local_of_slot(slot)
            }
            None => number,
        };
        let slot = self.generations().split(row).0;
        let pend = if self.last_local_of_slot(slot) != row { history::flag::PEND } else { 0 };
        Some((h, slot, row, pend))
    }

    /// sync する DB の受信から (行の lock の下): LWW で負けた書き込み (cell は変えない) を履歴にだけ足す。 履歴は書き込みの集まりで、
    /// 時点 t の値は t 以前で一番新しい書き込み (どの peer で聞いても同じ答え: 届いた順によらない)。 足さないのは、 削除優先で捨てた
    /// 書き込み (消した行・削除より前の版数)、 同じ record の当て直し、 確定済みの線以下の時刻 (確定した区間は変えない)。
    pub(super) fn hist_note_lost(&self, local: u32, himo_id: u16, value: Option<u64>, hlc: Hlc) {
        let hid = himo_id as usize;
        if hlc == Hlc::ZERO || self.hist.get(hid).is_none_or(|h| !h.is_sync()) {
            return;
        }
        // 削除優先: 消した行 / 削除より古い書き込み
        if self.slot_is_dead(local) {
            return;
        }
        let tomb = self.tombstone_version_of(local);
        if tomb != Hlc::ZERO && hlc < tomb {
            return;
        }
        // 同じ record の当て直し (cell の版数と同じ): 履歴にはもう在る
        if self.version_of(local, himo_id) == hlc {
            return;
        }
        // 古い区間を捨てる側が入れ替える列を掴んでから足す (`live_set` の WAL の無い書き手と同じ)
        let Some(h) = self.hist.pin(hid) else { return };
        let t = history::pack(hlc);
        if t <= h.fixed() {
            return;
        }
        let eid = self.generations().local(local);
        let Some((c, s, e)) = self.hist_shelf(&h, local, eid, true) else { return };
        if c.note_raw_by(s, e, value, t, 0, hlc.peer).is_err() {
            self.record_fault(FaultKind::DiskSpace, "history: cannot grow the history segment — the change is not in the history");
        }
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
    /// 消えた行は世界番号の棚で引く (他の peer の行は書き手の棚、 自分の行は宛名の番号の場所)。 削除の集まりは棚の削除の entry (受けた
    /// 削除・自分の削除は宣言した sync の列の全部の棚に足してある: [`Self::hist_note_delete`]) と削除の版数。 書き込みが一番古い削除
    /// より前の時だけ入れる。
    ///
    /// 呼び手は `Syncer` の当て込み (Tie / TieRef / TieNamed / Untie が当たらなかった時と、 もう無い自分の行宛ての record) と、 WAL の
    /// 中継の record の再生。 宣言の無い DB は atomic 1 回で戻る。
    #[inline]
    pub fn hist_note_unapplied(&self, world: enchudb_oplog::EntityId, himo: u16, value: Option<u64>, hlc: Hlc) {
        if self.hist.any() {
            self.hist_note_unapplied_slow(world, himo, value, hlc);
        }
    }

    #[cold]
    fn hist_note_unapplied_slow(&self, world: enchudb_oplog::EntityId, himo: u16, value: Option<u64>, hlc: Hlc) {
        let hid = himo as usize;
        if hlc == Hlc::ZERO || self.hist.get(hid).is_none_or(|h| !h.is_sync()) {
            return;
        }
        let Some(h) = self.hist.pin(hid) else { return };
        let t = history::pack(hlc);
        if t <= h.fixed() {
            return;
        }
        let Some((c, s, e, pend)) = self.hist_world_shelf(&h, world, true) else { return };
        // 削除の集まり: 棚の削除の entry と削除の版数 (一番新しい削除)
        let mut dels = c.delete_keys(s, e);
        if let Some(tomb) = self.hist_tomb_of(world) {
            dels.push((history::pack(tomb), tomb.peer));
        }
        // 削除の無い行 (宛ての行を払い出せなかった等): 入れない
        let Some(&first) = dels.iter().min() else { return };
        // 一番古い削除より後の書き込みは入れない (その削除を先に受けた peer は捨てた: 削除優先)
        if first <= (t, hlc.peer) {
            return;
        }
        let _row = (c.lane_peer() == 0).then(|| self.row_locks.write(s));
        if c.note_raw_by(s, e, value, t, pend, hlc.peer).is_err() {
            self.record_fault(FaultKind::DiskSpace, "history: cannot grow the history segment — the change is not in the history");
        }
    }

    /// 古い区間を捨てた後: 列の始まりを本体と棚で揃える (一番進んだ始まりへ。 それより前の時点はどの行も `TooOld`: 行が他の peer の
    /// 物かで始まりが割れない)。
    fn hist_even_starts(h: &HistCol) {
        let m = h.lanes().map(|l| l.horizon()).fold(h.horizon(), u64::max);
        h.restart_at(m);
    }

    /// 宛名 `world` の行の削除の版数 (消えていれば)。
    fn hist_tomb_of(&self, world: enchudb_oplog::EntityId) -> Option<Hlc> {
        let (peer, number) = (enchudb_oplog::eid_peer(world), enchudb_oplog::eid_local(world));
        if let Some(l) = self.resolve_remote_eid_existing(world) {
            let slot = self.slot_unchecked(l);
            if self.slot_is_dead(slot) {
                return Some(self.tombstone_version_of(slot)).filter(|&t| t != Hlc::ZERO);
            }
            if peer != self.peer_id() {
                return None;
            }
        }
        self.foreign_tombstone_of(peer, number)
    }

    /// 削除 (版数 `hlc`) を、 宣言した sync の列の全部の棚に足す (値の無い列も: 2 人以上が別々に消した行の一番古い削除を、 後から届く
    /// 削除より前の書き込みが引く。 削除だけの鎖は読みでは 「何も無い」)。 `at` は棚 (列ごとに引く)。 確定済みの線以下は足さない。
    fn hist_note_delete_with(&self, hlc: Hlc, at: impl Fn(&HistCol) -> Option<(&HistCol, u32, u32, u32)>) {
        let t = history::pack(hlc);
        for hid in self.hist.declared() {
            let Some(h) = self.hist.pin(hid as usize) else { continue };
            if !h.is_sync() || t <= h.fixed() {
                continue;
            }
            let Some((c, s, e, pend)) = at(&h) else { continue };
            if c.note_raw_by(s, e, None, t, flag::DELETE | pend, hlc.peer).is_err() {
                self.record_fault(FaultKind::DiskSpace, "history: cannot grow the history segment — the change is not in the history");
            }
        }
    }

    /// 場所 `slot` を消す道が履歴の削除を足す行 (identity): 場所の最後の行。 WAL の再生の Delete は record の行 (場所の世代が disk に
    /// 届いていない像では、 record の行 (次の世代) が再生で生きないまま消える: 場所の最後の行 = 前の世代の行に足すと、 その行の履歴に
    /// 次の世代の削除の版が増えた)。
    pub(super) fn deleted_row_of(&self, slot: u32) -> u32 {
        if let Some((s, row)) = REPLAY_DELETE_ROW.with(|c| c.get())
            && s == slot
        {
            return row;
        }
        self.last_local_of_slot(slot)
    }

    /// 行 `local` を消す道 (`apply_delete_gated`、 行の lock の下、 自分の削除も受けた削除も): 削除を宣言した sync の列のうち、 値の
    /// 無い列の棚に足す (値のある列は cell を落とす道 `live_remove` が足す)。 古い削除 (行の削除の版数より前) も足す。
    pub(super) fn hist_note_delete(&self, local: u32, hlc: Hlc) {
        if hlc == Hlc::ZERO || !self.hist_sync() {
            return;
        }
        let row = self.deleted_row_of(local);
        let live = !self.slot_is_dead(local);
        self.hist_note_delete_with(hlc, |h| {
            if live && self.himos[h.hid as usize].get_value(local).is_some() {
                return None;
            }
            self.hist_shelf(h, local, row, true).map(|(c, s, e)| (c, s, e, 0))
        });
    }

    /// sync する DB の受信の削除 (宛名 `world`、 版数 `hlc`): この DB に写像の無い行 (作成より先に届いた削除・場所を使い回した消えた
    /// 行・もう無い自分の行) の削除を、 宣言した sync の列の全部の棚に足す。 写像のある行は消す道 ([`Self::hist_note_delete`]) が足す。
    pub(super) fn hist_note_received_delete(&self, world: enchudb_oplog::EntityId, hlc: Hlc) {
        if hlc == Hlc::ZERO || !self.hist_sync() {
            return;
        }
        if self.resolve_remote_eid_existing(world).is_some() {
            return;
        }
        self.hist_note_delete_with(hlc, |h| self.hist_world_shelf(h, world, true));
    }

    /// 宛名 `world` (相手から届いた record の宛名と同じ世界番号) の行の、 この DB の番号。 履歴の読み (`value_at` / `history`) に渡す。
    ///
    /// - 生きている行: この DB の番号 (世代 | 場所)
    /// - 消えた他の peer の行: 世界番号そのもの (棚は世界番号で引く。 場所を使い回した後も同じ)
    /// - 消えた自分の行: 宛名の番号 (畳んだ自分の行は残した行)
    pub fn history_row_of(&self, world: enchudb_oplog::EntityId) -> Option<enchudb_oplog::EntityId> {
        let self_peer = self.peer_id();
        let peer = enchudb_oplog::eid_peer(world);
        match self.resolve_remote_eid_existing(world) {
            Some(l) => {
                let slot = self.slot_unchecked(l);
                if peer != self_peer && self.slot_is_dead(slot) {
                    return Some(world);
                }
                Some(enchudb_oplog::make_eid(self_peer, self.last_local_of_slot(slot)))
            }
            None if peer != self_peer => (self.foreign_tombstone_of(peer, enchudb_oplog::eid_local(world)).is_some()
                || self.hist.cols().iter().any(|h| h.lane(peer).is_some()))
            .then_some(world),
            None => Some(world),
        }
    }

    /// 名前で束ねる時 (`merge_entity_into`、 sync する DB の宣言した列): 消える行 `s` の書き込みを残る行 `d` の鎖へ 1 件ずつ写す
    /// (遅れて届いた書き込みを何件かまとめて当てるのと同じ: 鎖の途中に入る)。 束ねた行の履歴は 2 つの identity の書き込みを書き手の
    /// HLC の順に合わせた物 (束ねを知る時は peer ごとに違う。 名前で最初から束ねた peer では消える側の行が一度も無い)。 写さないのは
    /// 宣言の時の値・「遅くとも」 (時刻が peer ごと)・削除と外した entry。 消える側が他の peer の行なら、 その棚の entry はここで外す
    /// (写像はこの後に外れる)。 行の lock は呼び手が持たない。
    pub(super) fn hist_fold_copy(&self, s: u32, d: u32) {
        if !self.hist.any() {
            return;
        }
        let (srow, drow) = (self.generations().local(s), self.generations().local(d));
        for hid in self.hist.declared() {
            let Some(h) = self.hist.pin(hid as usize) else { continue };
            if !h.is_sync() {
                continue;
            }
            let Some((sc, ss, se)) = self.hist_shelf(&h, s, srow, false) else { continue };
            let entries = {
                let _r = self.row_locks.write(s);
                sc.identity_entries(ss, se)
            };
            let Some((dc, ds, de)) = self.hist_shelf(&h, d, drow, true) else { continue };
            let _w = self.row_locks.write(d);
            for (time, peer, value, flags) in entries.into_iter().rev() {
                if flags & (history::flag::BASE | history::flag::OBSERVED | history::flag::DELETE) != 0 {
                    continue;
                }
                if dc.note_copy(ds, de, value, time, 0, peer).is_err() {
                    self.record_fault(FaultKind::DiskSpace, "history: cannot grow the history segment — the change is not in the history");
                }
            }
            if sc.lane_peer() != 0
                && let Err(e) = sc.void_identity(ss, se)
            {
                eprintln!("warning: history of himo {hid}: cannot drop the folded row's entries ({e})");
            }
        }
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

    /// WAL の再生が当てない record (`replay_slot` が `None`: 場所を使い回した前の住人宛て) のうち、 他の peer の行宛ての自分の
    /// record を書き手の棚に足す (世界番号は場所の前の住人の記録 `prev.seg` から)。 本体の書き出しが場所の世代と記録を disk に届け、
    /// 履歴の置き場を届ける前に落ちた像で、 自分の書き込み / 削除が他の peer の行の履歴から抜けた (cell は当てないが書き込みは在った)。
    /// 記録の無い行 (同じ書き出しの窓で 2 回使い回した場所の前の前の住人) と自分の行は足さない (module doc の 「塞いでいない窓」)。
    pub(super) fn hist_replayed_gone(&self, eid: u32, hid: usize, value: Option<u64>, renamed_from: Option<u64>, hlc: Hlc, deleting: bool) {
        if self.hist.get(hid).is_none_or(|h| !h.is_sync()) {
            return;
        }
        let slot = self.generations().split(eid).0;
        if eid == self.generations().local(slot) || eid == self.last_local_of_slot(slot) || self.hist_world_of_prev(slot, eid).is_none() {
            return;
        }
        self.hist_replayed_renamed(slot, eid, hid, value, renamed_from, hlc, deleting);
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
        // 他の peer の行は書き手の棚 (record の行が場所の前の住人なら、 その記録の世界番号)
        let Some((h, slot, eid)) = self.hist_shelf(h, slot, eid, true) else { return };
        if let Some(old) = renamed_from {
            h.void_at(slot, eid, history::pack(hlc), old);
        }
        if h.note_raw_by(slot, eid, value, history::pack(hlc), if deleting { flag::DELETE } else { 0 }, hlc.peer).is_err() {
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
    /// - 断る: Leaf の列・語を回収する DB の Tag の列・表に属さない紐 / 予約の表の紐・packed / memory の DB・readonly・replica
    /// - sync する DB (`enable_sync_tables` を宣言より先に呼ぶ) は、 受けた書き込みを書き手の HLC で刻み、 LWW で負けた書き込みも
    ///   入れる (届いた順によらない答え)。 確定の線は全 peer が受け取り済みの線まで (module doc の 「sync する DB」)
    /// - 宣言のある DB は format v16 (sync する DB は v18、 0.39 以前の binary は v16 を、 0.41 以前は v18 を開かない)。 宣言を全部外すと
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
            ValueType::Leaf => return Some("is a Leaf column; Leaf values are not kept per row, so they cannot keep history".into()),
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
            w.observe_hlc(next);
        }
        let horizon = history::pack(next) - 1;
        let col = HistCol::create_with(dir, id as u16, horizon, self.max_entities(), shift).map_err(|e| format!("declare_history: {e}"))?;
        col.set_sync(self.hist_sync());
        // 写像の配列の鏡 (履歴の読みが行ごとに写像を引く所を hash なしに)。 新しい列は他の peer の行を初めから棚に置く
        if self.hist_sync() {
            self.eid_translator.enable_mirror();
            col.set_lanes_form().map_err(|e| format!("declare_history: {e}"))?;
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
                // 他の peer の行は書き手の棚
                let Some((c, s, e)) = self.hist_shelf(&col, slot, self.generations().local(slot), true) else {
                    return Err(undo("declare_history: cannot make the shelf of a peer".into()));
                };
                c.note_raw(s, e, Some(v), horizon, flag::BASE).map_err(|e| undo(format!("declare_history: {e}")))?;
            }
            // 宣言の時の値を繋いでから登録する (係は登録で動き出す)
            col.catch_up_all();
            col.write_out(true).map_err(|e| undo(format!("declare_history: {e}")))?;
            // WAL の無い engine: この session の途中の flush が立てた 「きれい」 の印を倒して書き出す (宣言の後の書き込みは印を倒さない
            // ので、 その後に落ちると開く時の cell と履歴の突き合わせが走らない: レビュー 2 回目 D2)
            if self.oplog.is_none() {
                self.himo_reg.mark_index_clean(false);
                self.backing.flush_kind(crate::segments::SegmentKind::HimoregData, 0, 16).map_err(|e| undo(format!("declare_history: {e}")))?;
            }
            // 宣言 (`HIS1`) を書く前に version を上げる (旧 binary に開かせない)。 上げた後・宣言を書く前に落ちても、 次に書き手で
            // 開いた時に宣言が無ければ戻す (`settle_history_version`)
            self.stamp_history_version(true).map_err(|e| undo(format!("declare_history: {e}")))?;
            g = self.hist_decls_guard();
            self.hist.insert(col);
        }
        // 宣言を書けなければ宣言しない (前は書けなくても Ok を返し、 次に開くと宣言が消えていた: レビュー B8)
        if let Err(e) = self.persist_hist_decls_under(&g) {
            self.hist.remove(id);
            HistCol::remove_files(dir, id as u16);
            if !self.hist.any_declared() {
                let _ = self.stamp_history_version(false);
            }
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
        // 宣言を全部外したら version を上げる前に戻す (旧 binary で開ける)。 戻せなくても file は消す (前はここで抜けて残した:
        // レビュー B8)。 戻せなかった version は次に書き手で開いた時に合わせる (`settle_history_version`)
        let stamped = if self.hist.any_declared() { Ok(()) } else { self.stamp_history_version(false) };
        #[cfg(not(target_arch = "wasm32"))]
        if let Backing::Segments(set) = &self.backing {
            HistCol::remove_files(set.dir(), id as u16);
        }
        self.remove_legacy_hist_tables();
        // 外し終えた (宣言・列・file)。 version を戻せなかったのは Err にしない (呼び直すと Ok(false) になり、 「書けなければ何も変えずに
        // Err」 と食い違った: レビュー 2 回目 D8)。 次に書き手で開いた時に戻す
        if let Err(e) = stamped {
            eprintln!("warning: drop_history: dropped, but the file version could not be set back yet ({e}); it is set back the next time a writer opens the DB");
        }
        Ok(true)
    }

    /// header の version を履歴の宣言に合わせる: `on` なら v16 (sync する DB は v18、 上げる前の version を控える)、 でなければ控えた
    /// version に戻す。 既に合っていれば何もしない。 header の他の書き手 (紐の定義・枠の伸ばし・世代への移り) と並べる。
    pub(super) fn stamp_history_version(&self, on: bool) -> io::Result<()> {
        #[cfg(not(target_arch = "wasm32"))]
        if matches!(self.backing, Backing::Segments(_)) {
            let _def = self.himo_def_lock.lock().unwrap_or_else(|p| p.into_inner());
            // header は backing 越しに書く。 書き込みの lock で header の他の書き手 (layout を書きで取る) と並べる
            #[allow(clippy::readonly_write_lock)]
            let layout = self.layout.write().unwrap();
            let buf = self.backing.header_mut(layout.header_size);
            let cur = u32::from_le_bytes(buf[H_VERSION..H_VERSION + 4].try_into().unwrap());
            let target = if self.hist_sync() { FILE_VERSION_HISTORY_LANES } else { FILE_VERSION_HISTORY };
            if (on && cur == target) || (!on && !is_history_version(cur)) {
                return Ok(());
            }
            #[cfg(feature = "crashsim")]
            if !on && self.hist.test_fail_unstamp.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(io::Error::other("test: version not set back"));
            }
            if on {
                // もう履歴の version (v16 ↔ v18 の付け替え、 v17 → v18) なら控えはそのまま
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
        let _ = on;
        Ok(())
    }

    /// 開く道の終わり (書き手): version を宣言に合わせる (宣言を version に刻む前の形で作った DB / 上げた後・宣言を書く前に落ちた DB)。
    /// 刻めなければ false (0.41 の sync する DB の列を棚へ移さない: 移した DB を v17 のまま残すと 0.41.x が開いて読み違える)。
    pub(super) fn settle_history_version(&self) -> bool {
        if self.is_readonly() {
            return true;
        }
        if let Err(e) = self.stamp_history_version(self.hist.any_declared()) {
            eprintln!("warning: history: cannot set the file version for the history declarations: {e}");
            return false;
        }
        true
    }

    /// 0.41 の消えた行の表 (`hist/gone.log` / `hist/dels.log`) を、 移す列が残っていなければ消す (開く道・宣言を外した時)。 移し終えた
    /// open が消す前に落ちた / 宣言を外した DB でも、 次の機会に消す。 開けずに持ち越した宣言があれば消さない (その列がまだ移していない
    /// 0.41 の列かもしれない)。
    pub(super) fn remove_legacy_hist_tables(&self) {
        if self.is_readonly() || !self.hist.held().is_empty() {
            return;
        }
        if self.hist.cols().iter().any(|h| h.is_sync() && !h.lanes_form()) {
            return;
        }
        if let Backing::Segments(set) = &self.backing {
            for f in ["gone.log", "dels.log"] {
                let p = set.dir().join("hist").join(f);
                if p.exists() {
                    let _ = std::fs::remove_file(&p);
                }
            }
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
            match HistCol::open(set.dir(), h, self.max_entities(), readonly).and_then(|c| c.open_lanes().map(|_| c)) {
                Ok(c) => {
                    // sync する DB の列 (順は (時刻, peer)): 繋ぎ直しより前に決める
                    c.set_sync(self.hist_sync());
                    if self.hist_sync() {
                        self.eid_translator.enable_mirror();
                    }
                    if c.declared_horizon() != horizon {
                        eprintln!("warning: history of himo {h}: the start in the file differs from the declaration");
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
    pub(super) fn settle_history_at_open(&self) {
        let stamped = self.settle_history_version();
        if !self.hist.any() || self.is_readonly() {
            return;
        }
        let repair = self.hist.repair.swap(false, std::sync::atomic::Ordering::AcqRel);
        let timing = std::env::var_os("ENCHU_HIST_TIMING").is_some();
        // 0.41 の sync する DB: 他の peer の行の entry を場所の配列から書き手の棚へ移す (列ごと。 移し終えたら `gone.log` / `dels.log` を消す)
        let mut moved_all = true;
        let mut moved_any = false;
        for h in self.hist.cols() {
            if !h.is_sync() || h.lanes_form() {
                continue;
            }
            if !stamped {
                moved_all = false;
                eprintln!("warning: history of himo {}: the file version is not set, so the rows of other peers are not moved to the per-peer shelves; history reads are unavailable until the next open", h.hid);
                continue;
            }
            h.catch_up_all();
            let a = std::time::Instant::now();
            match self.hist_move_to_lanes(&h) {
                Ok(r) => {
                    moved_any = true;
                    if timing || r.kept_unknown > 0 {
                        eprintln!(
                            "[hist] himo {}: moved {} rows of other peers ({} entries) to the per-peer shelves in {:.0} ms; {} former residents of reused slots were not found (their history stays under their local number)",
                            h.hid,
                            r.rows,
                            r.entries,
                            a.elapsed().as_secs_f64() * 1e3,
                            r.kept_unknown
                        );
                    }
                }
                Err(e) => {
                    moved_all = false;
                    eprintln!("warning: history of himo {}: cannot move the rows of other peers to the per-peer shelves ({e}); history reads are unavailable until the next open", h.hid);
                }
            }
        }
        let _ = (moved_any, moved_all);
        self.remove_legacy_hist_tables();
        for h in self.hist.cols() {
            // 再生で足した entry を繋ぐ
            let a = std::time::Instant::now();
            h.catch_up_all();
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

    /// 0.41 の sync する DB の列 `h` (開く道、 書き手、 WAL の再生の後): 他の peer の行の entry を、 場所の配列から書き手の棚へ移す。
    ///
    /// - identity (この DB の行の番号 = 世代 | 場所) ごとに世界番号を引く: 場所の今の行 / 最後の行は写像 (逆写像)、 場所の前の住人は
    ///   0.41 の `hist/gone.log` (世界番号 → 行の番号) と `prev.seg` の記録 (場所ごとに最後の使い回し 1 件)。 写像の無い今の行は自分の行
    ///   (場所の配列に残す)
    /// - 世界番号の引けた他の peer の行は、 土台 (古い区間を捨てた列) を棚の土台に置き、 entry を古い順に棚へ写して (時刻・peer・値・
    ///   削除 / 「遅くとも」 / 宣言の時の値の印をそのまま)、 場所の配列の entry を外す (`VOID`)
    /// - 場所の前の住人で、 `gone.log` にも `prev.seg` にも無い行 (2 回以上使い回した場所の前の前の住人 / 0.41.0 で `gone.log` の無い
    ///   使い回し) は自分の行か他の peer の行か分からない: 場所の配列に残す (この DB の行の番号では今までどおり読める。 世界番号では
    ///   引けない)
    /// - `hist/dels.log` (2 人以上が別々に消した行の削除の時刻) は、 宣言した sync の列の棚に削除の entry として足す
    ///
    /// 落ちた時: 移した印 (header の `H_LANES`) は書き出してから置くので、 次に開く時に残りを移し直す (写した entry の重複は同じ
    /// (時刻, peer, 値) の entry を落とす所で落ちる)。
    pub(super) fn hist_move_to_lanes(&self, h: &HistCol) -> io::Result<MoveReport> {
        let Backing::Segments(set) = &self.backing else { return Ok(MoveReport::default()) };
        let dir = set.dir().join("hist");
        let self_peer = self.peer_id();
        // 0.41 の消えた行の表: 行の番号 → 世界番号 (行の番号の順の並び、 二分探索)
        let mut gone: Vec<(u32, u32, u32)> = Vec::new();
        if let Ok(b) = std::fs::read(dir.join("gone.log")) {
            for r in b.chunks_exact(32) {
                if !history::legacy_record_ok(r) {
                    continue;
                }
                let u = |o: usize| u32::from_le_bytes(r[o..o + 4].try_into().unwrap());
                gone.push((u(8), u(0), u(4)));
            }
        }
        gone.sort_unstable();
        let mut rep = MoveReport::default();
        // (peer, 書き手の番号, 場所, 行の番号)
        let mut moves: Vec<(u32, u32, u32, u32)> = Vec::new();
        for eid in h.identities() {
            let slot = self.generations().split(eid).0;
            let world = if eid == self.generations().local(slot) || eid == self.last_local_of_slot(slot) {
                self.eid_translator.reverse_fast(slot)
            } else {
                let g = gone.binary_search_by_key(&eid, |x| x.0).ok().map(|i| (gone[i].1, gone[i].2));
                match g {
                    Some(w) => Some(w),
                    None => match self.generations().prev.record_of(slot, eid) {
                        Some(r) if r.kind == crate::prev_slots::PrevKind::Translated => Some((r.peer, r.number)),
                        Some(_) => None,
                        None => {
                            rep.kept_unknown += 1;
                            None
                        }
                    },
                }
            };
            if let Some((p, w)) = world
                && p != self_peer
            {
                moves.push((p, w, slot, eid));
            }
        }
        moves.sort_unstable();
        // 1. identity ごとの entry (新しい方から) を読み、 棚の始まりより前の entry は土台に畳む (古い区間を捨てた列: 残した区間にも始まり
        //    より前の時刻の entry が在りうる。 棚は始まりより前の entry を足さない。 前は足さずに本体から外して値が変わりえた)
        let mut plan: Vec<(u32, u32, u32, u32, Vec<(u64, u32, Option<u64>, u32, u64)>)> = Vec::with_capacity(moves.len());
        for group in moves.chunk_by(|a, b| a.0 == b.0) {
            let lane = h.lane_or_make(group[0].0)?;
            let start = lane.lane_horizon();
            let mut bases: Vec<(u32, u64, u64, u64)> = Vec::new();
            for &(p, w, slot, eid) in group {
                let mut entries = h.identity_entries_with_depth(slot, eid);
                let mut base = h.base_raw(eid).map(|(fd, t, v)| (t, 0u32, fd, v));
                entries.retain(|&(t, peer, v, f, d)| {
                    if t >= start {
                        return true;
                    }
                    let cand = (t, peer, HistCol::base_fd(f, d), v.unwrap_or(history::ABSENT));
                    if base.is_none_or(|b| (b.0, b.1) < (cand.0, cand.1)) {
                        base = Some(cand);
                    }
                    false
                });
                if let Some((t, _, fd, v)) = base {
                    bases.push((w, fd, t, v));
                }
                plan.push((p, w, slot, eid, entries));
            }
            // 土台を先に (棚の鎖の回の数は土台の深さから続く)
            lane.adopt_bases(bases)?;
        }
        // 2. 棚へ写す。 移し直し (前の open が途中で落ちた) では、 棚に同じ entry (時刻・peer・値・印) が在れば足さない (「遅くとも」 は
        //    繋ぐ道の重複落としから外れるので、 ここで落とす)
        for (p, w, _, _, entries) in &plan {
            let lane = h.lane_or_make(*p)?;
            let have = lane.identity_entries_with_depth(HistCol::lane_slot(*w), *w);
            for &(time, peer, value, flags, _) in entries.iter().rev() {
                let key = flags & (flag::DELETE | flag::OBSERVED | flag::BASE);
                if have.iter().any(|x| x.0 == time && x.1 == peer && x.2 == value && x.3 & (flag::DELETE | flag::OBSERVED | flag::BASE) == key) {
                    continue;
                }
                if lane.note_moved(HistCol::lane_slot(*w), *w, value, time, flags, peer)? {
                    rep.entries += 1;
                }
            }
        }
        // 3. 写した棚を書き出してから本体の entry を外す (前は外した印の page が先に disk に届いた像で、 次の open が移し直さずに棚に
        //    無い entry を失った)
        for group in moves.chunk_by(|a, b| a.0 == b.0) {
            if let Some(lane) = h.lane(group[0].0) {
                lane.write_out_now()?;
            }
        }
        for &(_, _, slot, eid) in &moves {
            h.void_identity(slot, eid)?;
            rep.rows += 1;
        }
        // 本体の土台から移した identity を外す (値の行集合が本体と棚の両方から数えない)
        let mut moved: Vec<u32> = moves.iter().map(|m| m.3).collect();
        moved.sort_unstable();
        h.drop_bases(&moved)?;
        // 0.41 の削除の時刻の表: 削除の entry として棚 (自分の行は場所の配列) に足す
        if let Ok(b) = std::fs::read(dir.join("dels.log")) {
            for r in b.chunks_exact(32) {
                if !history::legacy_record_ok(r) {
                    continue;
                }
                let u = |o: usize| u32::from_le_bytes(r[o..o + 4].try_into().unwrap());
                let hlc = Hlc { peer: u(8), logical: u(12), wall: u64::from_le_bytes(r[16..24].try_into().unwrap()) };
                let world = enchudb_oplog::make_eid(u(0), u(4));
                let t = history::pack(hlc);
                if t <= h.fixed() {
                    continue;
                }
                if let Some((c, s, e, pend)) = self.hist_world_shelf(h, world, true) {
                    c.note_raw_by(s, e, None, t, flag::DELETE | pend, hlc.peer)?;
                }
            }
        }
        h.catch_up_all();
        // 写した entry・外した印を書き出してから印を置く
        h.write_out(true)?;
        h.set_lanes_form()?;
        Ok(rep)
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
        // (列 (棚), 場所, eid, 値, 時刻 (None = 遅くとも), 削除)
        type Append<'a> = (&'a HistCol, u32, u32, Option<u64>, Option<u64>, bool);
        let mut appends: Vec<Append> = Vec::new();
        for slot in 0..self.max_entities() {
            if !t.contains(slot) {
                continue;
            }
            let live = self.entities.is_live(slot);
            let eid = if live { self.generations().local(slot) } else { self.last_local_of_slot(slot) };
            // 前の住人 (今 / 最後の行より前) は消えている: 最新に値が残っていれば削除の 「遅くとも」 を足す (削除の record が再生で
            // 当たらない像: 場所の使い回しまで届いた本体に、 前の住人の削除の entry だけ届かなかった)。 時刻は次の住人の最初の時刻
            // 他の peer の行は書き手の棚 (場所の前の住人は場所の配列に居ない)
            let Some((c, cs, ce)) = self.hist_shelf(h, slot, eid, true) else { continue };
            if c.lane_peer() == 0 {
                let res = h.residents(slot);
                for (i, &(r, v, last, _)) in res.iter().enumerate() {
                    if r == eid || v.is_none() {
                        continue;
                    }
                    let next_first = i.checked_sub(1).map(|j| res[j].3).filter(|&nf| nf > last);
                    appends.push((h, slot, r, None, next_first.map(|nf| nf | OBSERVED_AT), true));
                }
            }
            let want = if live { self.himos[hid].get_value(slot) } else { None };
            let top = c.latest_value(cs, ce);
            match top {
                Some((v, _)) if v == want => continue,
                None if want.is_none() => continue,
                _ => {}
            }
            if !live {
                let tomb = self.tombstone_version_of(slot);
                let at = (tomb != Hlc::ZERO).then(|| history::pack(tomb) | OBSERVED_AT).filter(|&x| top.is_some_and(|(_, tt)| x & !OBSERVED_AT > tt));
                appends.push((c, cs, ce, None, at, true));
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
            appends.push((c, cs, ce, want, at, false));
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
        // 時刻の分からない 「遅くとも」 は、 列の時計の次と開いた時の壁時計の遅い方 (本当の書き込みは開く前: 列の時計は落ちた entry の
        // 時刻まで進んでいないことがある。 前は列の時計の次で、 本当の書き込みより前の時刻を 「遅くとも」 と言った: レビュー 2 回目 D3)
        let wall = history::pack(Hlc { wall: now_ms(), logical: 0, peer: 0 });
        for (c, slot, eid, value, at, deleting) in appends {
            // 時計は足す先の列 (棚) の物も見る: 他の peer の行の時刻は本体の時計より先にありうる (書き手の時計)。 本体の時計だけだと
            // 「遅くとも」 が棚の最新より前に入り、 削除なら後の entry を全部外した (#1093 の #1092 での形: 行の履歴が空)
            let (time, mut extra) = match at {
                Some(x) if x & OBSERVED_AT != 0 => (x & !OBSERVED_AT, flag::OBSERVED),
                Some(x) => (x, 0),
                None => (if c.lane_peer() != 0 { h.tick().max(c.tick()) } else { h.tick() }.max(wall), flag::OBSERVED),
            };
            if deleting {
                extra |= flag::DELETE;
            }
            let _ = c.note_raw(slot, eid, value, time, extra);
        }
        h.catch_up_all();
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
            h.catch_up_all();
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
        let id = self.himo_id(himo).ok_or(HistError::NotDeclared)?;
        let Some(h) = self.hist.pin(id) else {
            // 持ち越した宣言 (開けなかった / 条件に合わない): 宣言はあるが答えない
            return Err(if self.hist.is_held(id) { HistError::Unavailable } else { HistError::NotDeclared });
        };
        // heads が entry と合わない (readonly で戻せなかった / 書き手で繋げなかった): 答えない。 0.41 の sync する DB の列を readonly で
        // 開いた (他の peer の行をまだ棚へ移していない: 移すのは書き手で開いた時) 時も答えない
        if h.heads_stale() || (h.is_sync() && !h.lanes_form()) {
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

    /// heads に予約した場所の数 (2^32 = 全部。 小さければ OS が大きな予約を断って予約し直した)。
    #[doc(hidden)]
    pub fn history_heads_reserved(&self, himo: &str) -> Result<u64, HistError> {
        Ok(self.hist_col(himo)?.heads_reserved_slots())
    }

    /// 測り用: (列 `himo` の棚の heads の索引の memory, 写像の配列の鏡の memory) の byte 数。
    #[doc(hidden)]
    pub fn history_index_bytes(&self, himo: &str) -> Result<(u64, u64), HistError> {
        Ok((self.hist_col(himo)?.lanes_index_bytes(), self.eid_translator.mirror_bytes()))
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

    /// 調べ用: 他の peer の行 `world` (書き手の peer, 書き手の番号) の、 書き手の棚の entry を位置の順に全部 (位置, 印, 深さ, prev, 時刻, 値)。
    #[doc(hidden)]
    pub fn history_raw_shelf(&self, world: enchudb_oplog::EntityId, himo: &str) -> Vec<(u64, u32, u64, u64, u64, u64)> {
        match self.himo_id(himo).and_then(|id| self.hist.pin(id)) {
            Some(h) => h.lane(enchudb_oplog::eid_peer(world)).map(|l| l.raw_entries(enchudb_oplog::eid_local(world))).unwrap_or_default(),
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

    /// 行 `eid` (世代 | 場所) の列 `himo` の、 時点 `t` (`history::pack` した HLC) の値。 始まりより前は `TooOld`。 場所が使い回された後も、
    /// 前の住人の eid で前の住人の値を読む。
    pub fn value_at(&self, eid: enchudb_oplog::EntityId, himo: &str, t: u64) -> Result<At, HistError> {
        let h = self.hist_col(himo)?;
        match self.hist_read_shelf(&h, eid) {
            Some((c, s, e)) => Ok(c.value_at(s, e, t)?),
            None => {
                h.value_at(0, u32::MAX, t)?;
                Ok(At { value: None, seq: None, uncertain: false })
            }
        }
    }

    /// 読みの棚: 行 `eid` (この DB の番号、 消えた他の peer の行は世界番号 = [`Self::history_row_of`]) の (列, 場所, identity)。
    /// 他の peer の行は書き手の棚 (無ければ None = 何も無い)。
    fn hist_read_shelf<'a>(&self, h: &'a HistCol, eid: enchudb_oplog::EntityId) -> Option<(&'a HistCol, u32, u32)> {
        let peer = enchudb_oplog::eid_peer(eid);
        let local = enchudb_oplog::eid_local(eid);
        if peer != self.peer_id() && peer != 0 {
            if !h.is_sync() {
                return Some((h, self.slot_unchecked(eid), local));
            }
            return self.hist_lane(h, peer, local, false);
        }
        let slot = self.slot_unchecked(eid);
        // 速い道 (sync する DB の列): 場所の今の行は写像の鏡だけで決まる (他の peer の行は書き手の棚、 写像が無ければ自分の行)
        if h.is_sync() && self.eid_translator.has_mirror() && local == self.generations().local(slot) {
            return match self.eid_translator.reverse_fast(slot) {
                Some((p, w)) => Some((h.lane(p)?, HistCol::lane_slot(w), w)),
                None => Some((h, slot, local)),
            };
        }
        self.hist_shelf(h, slot, local, false)
    }

    /// 行 `eid` の列 `himo` の `n` 回目の変更 (宣言の時の値 / 最初の書き込み = 0)。
    pub fn value_at_seq(&self, eid: enchudb_oplog::EntityId, himo: &str, n: u64) -> Result<Option<Change>, HistError> {
        let h = self.hist_col(himo)?;
        Ok(self.hist_read_shelf(&h, eid).and_then(|(c, s, e)| c.at_seq(s, e, n)))
    }

    /// 行 `eid` の列 `himo` の変更の一覧 (古い順)。
    pub fn history(&self, eid: enchudb_oplog::EntityId, himo: &str) -> Result<Vec<Change>, HistError> {
        let h = self.hist_col(himo)?;
        Ok(self.hist_read_shelf(&h, eid).map(|(c, s, e)| c.history(s, e)).unwrap_or_default())
    }

    /// 時点 `t` に列 `himo` が `value` だった行 (eid、 順不同)。 値ごとに、 最初に見た時に差分の並びを作り、 後は裏の係が足す。
    pub fn pull_at(&self, himo: &str, value: u64, t: u64) -> Result<Vec<enchudb_oplog::EntityId>, HistError> {
        let h = self.hist_col(himo)?;
        // 今 (列の時計) 以後の時点の値の行集合は今の円柱そのもの (cell = 集まりの最新)。 差分の並びを読まない
        h.drain();
        // 今の円柱の近道 (t ≥ 時計) は外した: cell を書いた後・entry を足す前に読むと後の変更を含み、 entry が足された後は消えた (レビュー
        // 1 回目の 6)。 今は entry を cell より先に足し、 確定の線 (`history_clock`) 以下の時点の答えは後から変わらない
        let peer = self.peer_id();
        let mut out: Vec<enchudb_oplog::EntityId> = h.pull_at_e(value, t)?.into_iter().map(|l| enchudb_oplog::make_eid(peer, l)).collect();
        // 他の peer の行 (棚): 世界番号で集め、 生きている行はこの DB の番号に戻す (消えた行は世界番号 = `history_row_of`)
        for l in h.lanes() {
            l.drain();
            let lp = l.lane_peer();
            let ws = l.pull_at_e(value, t)?;
            // 生きている場所の今の行はその世代 (写像の先は場所)。 消えていれば世界番号。 世代と 「死んでいる」 印は 1 回の読みで取り、 印の
            // 立った場所 (消す道は世代を上げて印を立ててから生きている印を下ろす) は場所の最後の行 (`history_row_of` と同じ) にする: 今の
            // 世代を返すと、 どの行の番号でもない次の世代の番号を返した (並んだ読みの試験で見つけた)
            let gens = self.generations();
            let bits = gens.bits();
            let row_of = |w: u32, m: Option<u32>| match m {
                Some(slot) if self.entities.is_live(slot) => match gens.state(slot) {
                    (now, false) if (1..32).contains(&bits) => enchudb_oplog::make_eid(peer, (now << bits) | slot),
                    (_, false) => enchudb_oplog::make_eid(peer, slot),
                    (_, true) => enchudb_oplog::make_eid(peer, self.last_local_of_slot(slot)),
                },
                Some(slot) if !self.slot_is_dead(slot) => enchudb_oplog::make_eid(peer, self.last_local_of_slot(slot)),
                _ => enchudb_oplog::make_eid(lp, w),
            };
            out.reserve(ws.len());
            match self.eid_translator.mirror_fwd(lp) {
                // 写像の配列の鏡 (宣言した sync の DB): 行ごとに配列を引く
                Some(r) => {
                    for &w in &ws {
                        out.push(row_of(w, r.and_then(|r| r.get(w).checked_sub(1))));
                    }
                }
                // 写像は lock 1 回でまとめて引く
                None => {
                    for (&w, m) in ws.iter().zip(self.eid_translator.get_many(lp, &ws)) {
                        out.push(row_of(w, m));
                    }
                }
            }
        }
        Ok(out)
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
        if h.heads_stale() {
            return Err("delete_history_before: heads are not rebuilt".into());
        }
        if h.is_sync() {
            // sync する DB: 求めを置いて (ホストは client に配る、 `history_trim_requests`)、 min(t, 確定済みの線) まで捨てる。 線が後で
            // 進めば、 そこでまた捨てる (`set_history_received_line`)
            h.request_trim(t);
            let at = t.min(h.fixed());
            let r = h.drop_before(at, || self.hist.quiesce(id)).map_err(|e| format!("delete_history_before: {e}"))?;
            // 棚 (他の peer の行) も同じ所まで
            for l in h.lanes() {
                l.drop_before(at, || self.hist.quiesce(id)).map_err(|e| format!("delete_history_before: {e}"))?;
            }
            Self::hist_even_starts(h);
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
            if c.heads_stale() {
                continue;
            }
            match c.drop_before(t, || self.hist.quiesce(id)).and_then(|r| {
                for l in c.lanes() {
                    l.drop_before(t, || self.hist.quiesce(id))?;
                }
                Self::hist_even_starts(c);
                Ok(r)
            }) {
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
