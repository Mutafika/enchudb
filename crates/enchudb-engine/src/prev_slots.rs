//! 場所を使い回した時の前の住人の記録 (`prev.seg`、 file version 15 の DB だけ。 計画は repo 直下の `EID_REUSE_PLAN.md` の
//! 「決まった事 (2026-11-15 夜)」 = 案 C)。
//!
//! 使い回す時 (`Engine::prepare_reuse`、 場所を生かす前) は、 前の住人 (消えた行) の削除の版数と名前を identity に移す (自分の行は
//! #914 / #915 の (自分の peer, 世代 | 場所)、 翻訳した行は #166 の写像を外した (相手の peer, 相手の番号))。 移した先 (`foreign_tombs`
//! と名前の記録) は sidecar の次の書き出し (`.eidmap` / `pktombs` / `pkformer` / `eidalias`) まで memory にだけあり、 場所の削除の
//! 版数 (tomb.seg) は使い回しがその場で 0 にする。 その間に落ちると前の住人の削除がどこにも残らない (kill = page cache は残るので、
//! 本体には 0 にした tomb.seg が届く。 review921 [4] / review930 [Q4])。
//!
//! そこで使い回す時に、 tomb.seg を 0 にする前に前の住人を書く (mmap に書くだけ、 system call なし)。 log の 1 件は 48 B:
//!
//! ```text
//! 語 0     前の住人の行の番号 (この DB の 世代 | 場所)
//! 語 1     identity の peer (自分の行 = 使い回した時の自分の peer、 翻訳した行 = 相手の peer)
//! 語 2     identity の番号 (自分の行 = 語 0 と同じ、 翻訳した行 = 相手の番号)
//! 語 3..7  削除の版数 (HLC: wall u64 / logical u32 / peer u32)
//! 語 7     場所
//! 語 8     周期 (epoch、 下) の下位 32 bit
//! 語 9     印 (1 = 自分の行、 2 = 翻訳した行)
//! 語 10    周期の上位 32 bit
//! 語 11    語 0..11 の check (0 にしない。 書きかけ / 書き出しの途中の page を記録と読まない)
//! ```
//!
//! 場所ごとの配列の 1 件は 32 B (場所は並びの位置、 行の番号は世代だけを持つ。 世代 | 場所の場所の bit は header に置く):
//!
//! ```text
//! 語 0     世代 (上 8 bit) | 印 (2 bit) | check (下 22 bit、 0 にしない。 場所と語 0..8 (check を除く) の check)
//! 語 1     identity の peer
//! 語 2     identity の番号
//! 語 3..7  削除の版数
//! 語 7     周期の下位 32 bit (開く時に配列をなめるのは、 書き出した周期の次から一杯だった周期までの窓の中の件だけ = 窓との
//!          差で比べる)
//! ```
//!
//! header (4 KiB、 `PRV5`): 0..4 magic、 4..8 行の番号の場所の bit、 8..16 書き出した周期 (u64)、 16..24 log の区画が一杯だった
//! 周期の最大 (u64)、 24..28 page の目次が覆う場所の数 (DB の予約)、 28..32 足した page の数。 周期は u64 (review946c [F]: u32 は受けた batch ごとに書き出すホストで数か月〜年であふれ、 黙って記録を
//! 戻さなくなった。 前の形 `PRV3` は件の形が同じなので、 書ける open が header を写して続ける (review946d [N3]。 `PRV1` / `PRV2` は
//! 0 から始める))。 `PRV4` (#1075 の前) は header の 0..24 が同じで、 場所ごとの配列を場所の並びのまま持った (下)。
//!
//! check は語ごとに別の奇数を掛けて足す (掛け算が互いに独立 = 依存の鎖にならない。 前の 「語ごとに混ぜる」 は 11 段の鎖で、 使い回し
//! 1 回の値段の 1/4 ほどだった)。
//!
//! 置き場は 2 つ (file の中の並び: header 4 KiB → log の区画 A / B (各 1 MiB) → page の目次 → 記録の page):
//!
//! - **log** (開く時に戻す元): 使い回しのたびに今の周期の区画に 1 件積む。 周期は sidecar の書き出しごとに進む
//!   ([`PrevSlots::begin_persist`]: 門を閉じて中の使い回しを待ってから進める = 周期 e の記録の memory の効果は、 e + 1 に進めた後に
//!   取る sidecar の写しに全部入る)。 sidecar は WAL に書き込みのある consumer の周期で書くほか、 書き出していない記録が残っていれば
//!   暇な周期でも書く (`Engine::persist_prev_if_pending`。 `oplog_sync()` の後に暇になった DB で周期が止まらない。 1 秒に 1 回まで、
//!   review946c [G])。 sidecar を書けたら DB の directory を fsync し (rename を disk へ、 review946c [C])、 header に 「書き出した周期」
//!   を置いて header の page を書き出す ([`PrevSlots::end_persist`])。 開く時は書き出した周期より後の記録だけ戻す = 書き出し済みの記録・忘れてよい線 (`forget_deletes_before`)
//!   で忘れた記録は戻さない (review946 [2])。 同じ場所を 1 つの周期で 2 回使い回しても、 2 件とも順に残る (場所ごとの配列は上書き)。
//!   区画は周期の偶奇で交互に使い、 前の周期の区画を頭から使い直すのは、 その周期が書き出し済みの時だけ。 開く時になめるのは 2 つの
//!   区画の commit 済みの所 (場所の数によらない、 review946 [4]。 全部 0 の件 = 並んだ書き手の穴は飛ばす、 review946c [B])
//! - **場所ごとの配列** (引く元): 場所の最後の使い回しの記録 (bridge の宛名、 #924 の Ref、 再生の守り、 開く時の写像の見分け)。
//!   #1075: 128 場所 (4 KiB) ずつの page に分け、 使い回した場所の page だけを持つ。 引くのは 2 段: log の後ろの目次の目次
//!   (1 語 = 131072 場所の目次の page の番号) → 目次の page (1 語 = 128 場所の記録の page の番号) → 記録の page。 番号は 1 から、
//!   0 = page なし = 記録なし。 目次の page と記録の page は足した順に file の後ろへ詰める (初めて書く時に足し、 header の page
//!   の数を進めてから指す語を置く)。 目次を 1 段にすると、 予約 (既定 2^28 場所) の 1/32 = 8 MiB の目次が log と page の間の穴に
//!   なる (APFS は書いた所に隣り合う 16 MiB 未満の穴を実体化する)。 前 (`PRV4`) は場所の並びの配列を使い回した場所の最大まで
//!   伸ばし、 後ろの表で 1 行使い回すと見かけ数百 MiB、 表の中に散った使い回しは APFS が穴を実体化して表ごとに約 32 MB になった。
//!   書き出しは印のある page だけ (`SegmentMap::track_dirty_pages`)。 書き出しの順には頼らない (msync の中の順も、 kernel が
//!   先に書き戻す page も決まらない = 足した page の中身・page の数・指す語のどれが先に disk へ届くかは決まらない)。 正しさは 2 つで
//!   持つ: (1) 書ける open は、 page の数より後の page を指す語を 0 に戻して書き出してから page を足す
//!   ([`PrevSlots::attach`]。 読む時も page の数より後は記録なし)、 (2) 足す位置に前の open の page の中身が残っていれば、 0 に
//!   戻して書き出してから足す ([`PrevSlots::add_page`])。 (1) か (2) の書き出しが失敗した open は、 その後 page を足さない (2 回目の
//!   review [1]: 0 に戻した memory は書き出せなくても 0 のままなので、 次に足す時に確かめを素通りする)。 よって 1 つの番号は配った
//!   open の 1 つの場所の page で、 その page の disk の中身は 0 か、 その場所の記録。 例外は、 書き出しの失敗 (I/O の誤り) の後に
//!   OS を起こし直さずに開き直した open: page cache は 0 に戻した中身のまま、 disk は前の中身や語のままのことがあり、 memory を見る
//!   (1) と (2) はそれに気付かない (msync の失敗の後に page cache と disk が食い違うのは、 他の segment でも同じ)。
//!   落ちた像では、 書き出しの済んでいない記録は届いていないことがある。 log に積んだ記録は前と同じ。 区画が一杯の周期 (1 周期
//!   (consumer の 100 ms) に 21845 回より多く使い回した / 書き出しが続けて失敗した間など) は配列にだけ書き、 header に 「一杯
//!   だった周期」 を置く (開く時はその周期が書き出し済みでなければ配列もなめる。 なめるのは場所ごとに語 0 と周期の 2 語、 書き出した
//!   周期の記録は残りを読まない)。 この配列にだけ書いた記録は、 `PRV4` より失う像が少し多い: 新しく足した page の記録は、 中身が
//!   届いても page の数か指す語が届かなければ失う (`PRV4` は 32 B の件と file の長さで読めた)。 page を足さない open では、 新しい場所の
//!   記録は log にだけ書き、 区画が一杯なら書けない ([`PrevSlots::unrecorded_reason`])
//!
//! - きれいに閉じなかった後に開く時:
//!   - `.eidmap` の写像の面が、 配列の記録か書き出していない周期の記録 (`.eidmap` を読む前に読む、 review946c [A]) の identity
//!     (翻訳した行) のまま場所を指していて、 使い回しが本体に届いている (場所の最後の行が記録の行でない) なら、 写像を戻さず削除の
//!     版数を identity に退避する (`Engine::prev_evicted`、 #925 の推測より先に決める)
//!   - 書き出していない記録の identity の削除が退避表に無ければ戻す (`Engine::restore_prev_residents`。 前の住人の削除が本体に届いて
//!     いない像 = 場所の最後の行が記録の行で生きている、 は戻さない。 名前は今まで通り sidecar から、 `move_stale_slot_names`)
//!   - WAL の再生は、 記録の行 (使い回した前の住人) 宛ての record を当てない (`Engine::replay_slot`)。 引くのは配列と log に残る
//!     記録の全部 (書き出した周期の記録も = sidecar の書き出しが WAL の checkpoint より先に周期を進めた像、 review946c [D])。 死んだ
//!     場所を次の住人の record で生かす所で使い回しの後始末をやり直す (`Engine::redo_reuse_eviction`、 記録が届いていない像も)
//! - bridge は、 覚え (`FormerAddresses`) の無い前の住人の record の宛名を配列と log に残る記録から引く (`Engine::bridge_row_address`)
//! - 書き出しの順: 本体の書き出し (`write_out_body`) は `prev.seg` を生きている印 (entities / gen.seg) と tomb.seg より先に書き出す。
//!   使い回しは記録を書いてから門 ([`PrevSlots::enter`]) の中で tomb.seg を 0 にし、 書き出しは門を閉じて (門を通った書き手が
//!   居れば) `prev.seg` をもう一度書き出してから tomb.seg を書き出す (#656 の 「中身 → 列」 と同じ並べ方)。 0 にした tomb.seg が
//!   届いた像には記録も届いている。 生きている印より先なのはこの書き出しの前の使い回しだけで、 `prev.seg` の書き出しの後・entities /
//!   gen.seg の書き出しの前の使い回しは、 生きている印だけが届いて記録が無い像がある (review946 [3]、 残す)
//! - commit は書いた所まで伸ばす (先回りは 64 KiB まで。 #1075: 倍々の歩幅は page を詰めて足す file の後ろに穴を作る)。 page を
//!   足す時の先回りは 0.38.x の予約 ([`old_reserve`]) で止める (0.38.x が予約より長い file を開けないので、 review [3])。 上げられずに
//!   前の形のまま使う open も同じ (Unix の予約は `PRV5` の長さなので、 歩幅で伸ばすと越える。 2 回目の review [2])
//! - 前の形 (`PRV4` / `PRV3`) は、 書ける open が `prev.seg` を開く前に横の file へ写して rename で置き換える ([`upgrade_file`])。
//!   上げられなかった open と readonly の open は前の形のまま使う
//! - Windows は `PRV4` のまま (0 から作る形も、 [`PAGED_FORM`]。 上げない)。 Windows の segment は予約の長さの file を全部 map
//!   するので、 予約を 0.38.x より長くすると 0.38.x が開けない (review [3])。 `PRV5` の file (Unix で作った DB) は読む
//! - 記録は sync する DB (`sync_tables_on`) の使い回しで、 移した削除がある時だけ書く。 `prev.seg` を作るのも sync する v15 の DB
//!   だけ (review946c [I])。 世代を持たない DB (v14 以下 / packed / wasm / 予約の表) は作らない・書かない
//! - 0 から始める時 (header の合わない `prev.seg`) は、 0 に戻した中身を書き出してから header を書く (前の形の件を新しい header の
//!   下で読まない、 review946c [I])。 前の中身があれば warning を出す

use crate::region::Region;
use enchudb_oplog::{Hlc, PeerId};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

/// `prev.seg` の先頭の header の長さ。
pub(crate) const PREV_HEADER: usize = 4096;
/// `PRV5`: 場所ごとの配列を、 使い回した場所の page だけ持つ形に (#1075)。 `PRV4` / `PRV3` は書ける open が file ごと写して上げる
/// ([`upgrade_file`])。 上げられなかった / readonly の open は `PRV4` を前の形のまま使う
const MAGIC: [u8; 4] = *b"PRV5";
/// 前の形 `PRV4` (場所ごとの配列を場所の並びで持つ、 32 B × 使い回した場所の最大)。 header の 0..24 は `PRV5` と同じ
const MAGIC_PRV4: [u8; 4] = *b"PRV4";
/// header: 行の番号 (世代 | 場所) の場所の bit (配列の記録は世代だけを持つ)
const H_BITS: usize = 4;
/// header: 書き出した周期 (u64。 この周期までの記録の効果は sidecar にある)
const H_PERSISTED: usize = 8;
/// header: log の区画が一杯で配列にだけ書いた周期の最大 (u64)
const H_OVERFLOW: usize = 16;
/// header (`PRV5`): page の目次が覆う場所の数 (DB の予約、 目次の目次の長さと page の始まりを決める)
const H_SLOTS: usize = 24;
/// header (`PRV5`): 足した page の数 (記録の page と目次の page。 次に足す page の位置)。 disk の上では目次の語より遅れうる
/// (書き出しの順は無い): 書ける open が、 この数より後の page を指す語を 0 に戻す ([`PrevSlots::attach`])
const H_PAGES: usize = 28;
/// 前の形 `PRV3` (周期 u32。 件の形は `PRV4` と同じ = 開く時に header を写す、 review946d [N3]): 4 = 書き出した周期、 8 = 一杯だった
/// 周期、 12 = 場所の bit
const MAGIC_PRV3: [u8; 4] = *b"PRV3";
const PRV3_PERSISTED: usize = 4;
const PRV3_OVERFLOW: usize = 8;
const PRV3_BITS: usize = 12;
/// log の 1 件の長さ。
pub(crate) const ENTRY: usize = 48;
const WORDS: usize = ENTRY / 4;
/// 場所ごとの配列の 1 件の長さ。
const SLOT_ENTRY: usize = 32;
const SLOT_WORDS: usize = SLOT_ENTRY / 4;
/// 配列の語 0 の check の bit
const SLOT_CHECK: u32 = (1 << 22) - 1;
/// log の 1 区画の長さ。
const LOG_HALF: usize = 1 << 20;
/// 1 区画の件数。
const LOG_ENTRIES: u32 = (LOG_HALF / ENTRY) as u32;
/// log の後ろ (`PRV5` は page の目次の始まり、 `PRV4` は場所ごとの配列の始まり)。
const ARRAY_OFF: usize = PREV_HEADER + 2 * LOG_HALF;
/// `PRV5` の目次の目次の始まり (1 語 = 目次の page の番号、 1 から。 0 = 目次の page なし)。 目次の page の 1 語 = 記録の page
/// の番号 (1 から、 0 = page なし)。 page の番号は記録の page と目次の page で 1 つの並び (足した順)。
const TOP_OFF: usize = ARRAY_OFF;
/// `PRV5` の page (記録の page と目次の page) の長さ。
const PAGE: usize = 4096;
/// 記録の page 1 つの場所の数。
const PAGE_SLOTS: u32 = (PAGE / SLOT_ENTRY) as u32;
/// 目次の page 1 つの語の数 (記録の page の数)。
const LEAF_WORDS: u32 = (PAGE / 4) as u32;
/// 目次の page 1 つが覆う場所の数。
const LEAF_SLOTS: u32 = PAGE_SLOTS * LEAF_WORDS;
/// commit を伸ばす時の先回りの上限 (log と page。 歩幅で倍々に伸ばすと、 page を詰めて足す file の後ろに数 MB の穴を作る)。
const GROW_AHEAD: usize = 64 * 1024;

const KIND_OWN: u32 = 1;
const KIND_TRANSLATED: u32 = 2;

/// 場所 `slots` 個を覆う page の数 (記録の page と目次の page)。
fn max_pages(slots: u32) -> usize {
    slots.div_ceil(PAGE_SLOTS) as usize + slots.div_ceil(LEAF_SLOTS) as usize
}

/// 目次の目次の長さ (page の境まで。 予約 2^28 場所で 8 KiB、 u32 の全部で 128 KiB)。
fn top_len(slots: u32) -> usize {
    (slots.div_ceil(LEAF_SLOTS) as usize * 4).div_ceil(PAGE) * PAGE
}

/// page の始まり (目次の目次の後ろ)。
fn data_off(slots: u32) -> usize {
    TOP_OFF + top_len(slots)
}

/// この binary が 0 から作る `prev.seg` を `PRV5` にするか (review [3])。 Windows は `PRV4` のまま: Windows の segment は予約の長さの
/// sparse file を全部 map し、 開く時に予約の長さまで伸ばす (`segment_map_windows`) ので、 予約を 0.38.x (`PRV4` の長さ) より大きく
/// すると、 一度開いただけで 0.38.x が 「予約より長い」 と `prev.seg` を開けなくなる。 `PRV5` を `PRV4` の予約に収めると、 全部の
/// 場所の page を足した時 (予約 = 枠の DB を枠いっぱいで使い回す形。 Windows の予約は枠と同じ) に目次の分が収まらない。
const PAGED_FORM: bool = !cfg!(windows);

/// 0.38.x の segment の予約の切り上げ (unix の `RESERVE_ALIGN`、 Windows の `GRANULARITY`)。
const OLD_RESERVE_ALIGN: usize = 64 * 1024;

/// `prev.seg` の大きさの上限 (予約)。 [`PAGED_FORM`] の形の分。
pub(crate) fn segment_len(entities: u32) -> usize {
    segment_len_in(entities, PAGED_FORM)
}

/// `paged` (`PRV5`): header + log の 2 区画 + 目次の目次 + 全部の page (= 32 B / 場所 + 目次)。 file は使った page の分だけ伸び、
/// 0.38.x の予約 ([`old_reserve`]) を越えるのは、 page の数がそれを越えた時だけ (先回りの commit は越えない、 [`commit_to`])。
/// 前の形 (`PRV4`) もこの中に収まる。 `!paged` (`PRV4`): header + log + 32 B × 場所 (0.38.x と同じ)。
fn segment_len_in(entities: u32, paged: bool) -> usize {
    if paged { data_off(entities) + max_pages(entities) * PAGE } else { ARRAY_OFF + SLOT_ENTRY * entities as usize }
}

/// 0.38.x が `prev.seg` を開く時の予約 (`PRV4` の長さを 64 KiB に切り上げ。 これより長い file を 0.38.x は開けない)。
fn old_reserve(entities: u32) -> usize {
    segment_len_in(entities, false).div_ceil(OLD_RESERVE_ALIGN) * OLD_RESERVE_ALIGN
}

/// `PRV4` の場所 `slot` の件の位置。
#[inline]
fn legacy_off(slot: u32) -> usize {
    ARRAY_OFF + SLOT_ENTRY * slot as usize
}

#[inline]
fn log_off(half: u32, i: u32) -> usize {
    PREV_HEADER + half as usize * LOG_HALF + ENTRY * i as usize
}

/// commit を `end` まで (先回りは [`GROW_AHEAD`] まで、 region の外と `ahead_to` の先へは先回りしない)。 commit 済みなら atomic の
/// load だけ。
fn commit_to(r: &Region, end: usize, ahead_to: usize) -> std::io::Result<()> {
    if r.is_committed(end) {
        return Ok(());
    }
    if end > r.len() {
        return Err(std::io::Error::new(std::io::ErrorKind::OutOfMemory, "prev.seg: past the reservation"));
    }
    r.ensure_committed_window((end + GROW_AHEAD).min(r.len()).min(ahead_to).max(end), end.saturating_sub(SLOT_ENTRY.max(ENTRY)))
}

/// (場所, 記録) の並び。
pub(crate) type Records = Vec<(u32, PrevRecord)>;

/// 開く時に戻すかを WAL の再生の後に回した記録 (場所, 記録, 退避が書き出し済みか)。
pub(crate) type Deferred = (u32, PrevRecord, bool);

/// 前の住人が自分の行か、 翻訳した行 (受けた他の peer の行) か。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PrevKind {
    Own,
    Translated,
}

/// 場所の前の住人の記録。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PrevRecord {
    pub(crate) kind: PrevKind,
    /// 前の住人の行の番号 (この DB の 世代 | 場所)
    pub(crate) gone: u32,
    /// identity の peer
    pub(crate) peer: PeerId,
    /// identity の番号 (自分の行 = `gone`、 翻訳した行 = 相手の番号)
    pub(crate) number: u32,
    /// 削除の版数
    pub(crate) tomb: Hlc,
}

/// 語の並びを 64 bit に混ぜる: 語ごとに別の奇数を掛けて足し (掛け算は互いに独立 = 依存の鎖にならない。 前の 「語ごとに xor して
/// 掛ける」 は 11 段の鎖で、 使い回し 1 回の値段の 1/4 ほどだった)、 最後に混ぜる。 1 語だけ違う並びの和は必ず違う (奇数を掛けるのは
/// 2^64 を法に可逆。 語に 1 を足すので 0 の語も数える)。 最後の混ぜは可逆なので、 違いが残るのは取り出す bit の衝突だけ。
#[inline]
fn mix(w: &[u32]) -> u64 {
    const K: [u64; 12] = [
        0x9e37_79b9_7f4a_7c15,
        0xbf58_476d_1ce4_e5b9,
        0x94d0_49bb_1331_11eb,
        0xd6e8_feb8_6659_fd93,
        0xa076_1d64_78bd_642f,
        0xe703_7ed1_a0b4_28db,
        0x8ebc_6af0_9c88_c6e3,
        0x5899_65cc_7537_4cc3,
        0x1d8e_4e27_c47d_124f,
        0xc2b2_ae3d_27d4_eb4f,
        0x1656_67b1_9e37_79f9,
        0x27d4_eb2f_1656_67c5,
    ];
    debug_assert!(w.len() <= K.len());
    let mut h = 0u64;
    for (&x, k) in w.iter().zip(K) {
        h = h.wrapping_add((u64::from(x) + 1).wrapping_mul(k));
    }
    h ^= h >> 31;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^ (h >> 27)
}

/// log の語 0..11 の check (0 にしない)。
fn check(w: &[u32]) -> u32 {
    ((mix(w) >> 32) as u32).max(1)
}

fn kind_word(k: PrevKind) -> u32 {
    match k {
        PrevKind::Own => KIND_OWN,
        PrevKind::Translated => KIND_TRANSLATED,
    }
}

/// 配列の check (22 bit、 0 にしない): 場所と、 語 0 (check を除く) .. 語 7。
fn slot_check(slot: u32, w: &[u32; SLOT_WORDS]) -> u32 {
    let mut v = [0u32; SLOT_WORDS + 1];
    v[0] = slot;
    v[1] = w[0] & !SLOT_CHECK;
    v[2..].copy_from_slice(&w[1..]);
    ((mix(&v) >> 42) as u32 & SLOT_CHECK).max(1)
}

/// 配列の 1 件 (場所 `slot`、 行の番号の場所の bit `bits`)。
fn encode_slot(slot: u32, bits: u32, epoch: u64, r: &PrevRecord) -> [u32; SLOT_WORDS] {
    debug_assert_eq!(r.gone & low_mask(bits), slot, "前の住人の行の番号の場所が記録の場所と違う");
    let generation = r.gone.checked_shr(bits).unwrap_or(0);
    debug_assert!(generation < 256, "世代が 8 bit を越えた");
    let mut w = [
        (generation << 24) | (kind_word(r.kind) << 22),
        r.peer,
        r.number,
        r.tomb.wall as u32,
        (r.tomb.wall >> 32) as u32,
        r.tomb.logical,
        r.tomb.peer,
        epoch as u32,
    ];
    w[0] |= slot_check(slot, &w);
    w
}

/// 配列の 1 件を読む (周期の下位 32 bit, 記録)。 書いていない / 書きかけ / 版数 0 は None。
fn decode_slot(slot: u32, bits: u32, w: &[u32; SLOT_WORDS]) -> Option<(u32, PrevRecord)> {
    if w[0] & SLOT_CHECK == 0 || w[0] & SLOT_CHECK != slot_check(slot, w) {
        return None;
    }
    let kind = match (w[0] >> 22) & 3 {
        KIND_OWN => PrevKind::Own,
        KIND_TRANSLATED => PrevKind::Translated,
        _ => return None,
    };
    let tomb = Hlc { wall: u64::from(w[3]) | (u64::from(w[4]) << 32), logical: w[5], peer: w[6] };
    if tomb == Hlc::ZERO {
        return None;
    }
    let gone = (w[0] >> 24).checked_shl(bits).unwrap_or(0) | slot;
    Some((w[7], PrevRecord { kind, gone, peer: w[1], number: w[2], tomb }))
}

#[inline]
fn low_mask(bits: u32) -> u32 {
    1u32.checked_shl(bits).map_or(u32::MAX, |b| b - 1)
}

fn encode(slot: u32, epoch: u64, r: &PrevRecord) -> [u32; WORDS] {
    let kind = kind_word(r.kind);
    let mut w = [
        r.gone,
        r.peer,
        r.number,
        r.tomb.wall as u32,
        (r.tomb.wall >> 32) as u32,
        r.tomb.logical,
        r.tomb.peer,
        slot,
        epoch as u32,
        kind,
        (epoch >> 32) as u32,
        0,
    ];
    w[WORDS - 1] = check(&w[..WORDS - 1]);
    w
}

/// (場所, 周期, 記録)。 書いていない / 書きかけ / 版数 0 は None。
fn decode(w: &[u32; WORDS]) -> Option<(u32, u64, PrevRecord)> {
    if w[WORDS - 1] != check(&w[..WORDS - 1]) {
        return None;
    }
    let kind = match w[9] {
        KIND_OWN => PrevKind::Own,
        KIND_TRANSLATED => PrevKind::Translated,
        _ => return None,
    };
    let tomb = Hlc { wall: u64::from(w[3]) | (u64::from(w[4]) << 32), logical: w[5], peer: w[6] };
    if tomb == Hlc::ZERO {
        return None;
    }
    Some((w[7], u64::from(w[8]) | (u64::from(w[10]) << 32), PrevRecord { kind, gone: w[0], peer: w[1], number: w[2], tomb }))
}

// [`upgrade_file`] の途中で止める所 (test 用。 `Some(n)`: n 番目の段で Err を返す。 0 = 写しを書く途中の失敗 (横の file を消して
// 返る)、 1 = 写しを rename する前で落ちる (横の file は残る)、 2 = rename の後・directory の fsync の前で落ちる)。
#[cfg(test)]
thread_local! {
    pub(crate) static UPGRADE_STOP: std::cell::Cell<Option<u8>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn upgrade_stop(at: u8) -> std::io::Result<()> {
    if UPGRADE_STOP.with(|s| s.get()) == Some(at) {
        return Err(std::io::Error::other(format!("test: prev.seg upgrade stops at step {at}")));
    }
    Ok(())
}

/// 前の形 (`PRV4` / `PRV3`) の `prev.seg` を `PRV5` に上げる (書ける open が `prev.seg` を開く前に、 #1075)。 上げたら Ok(true)。
/// 前の形でない / 場所の bit が合わない (開く時に 0 から始める) / unix でない時は Ok(false)。
///
/// 写しを横の file (`prev.seg.up`) に作って fsync し、 `before_replace` (manifest から `prev.seg` の長さを外す: 写しは前の file より
/// 短い。 manifest は segment の長さの下限で、 短い file を 「途中で切れた写し」 と見て DB を開かない) の後に rename で置き換えて
/// directory を fsync する。 どこで落ちても `prev.seg` は前の形か上げた形のどちらか (落ちて残った横の file は次に開く時に消す。
/// 失敗して返る時は、 その場で消す、 review [8])。 写すのは header の周期 (書き出した周期・一杯だった周期)、 log の 2 区画 (そのまま)、
/// 配列の読める件 (場所の page に、 場所の順に詰める。 目次の page は要る所で足す)。
/// 配列の読めない件 (書きかけ / check の合わない件) は写さない (前の形でも記録なしと読んだ)。
///
/// Err は rename の前か rename の失敗 = `prev.seg` は前の形のまま。 rename の後の directory の fsync の失敗は警告して Ok(true)
/// (file はもう上げた形、 2 回目の review [3])。
///
/// 上げる前から開いている readonly の process は、 rename で外れた前の形の file (古い inode) を開いたまま読み続け、 上げた後に書いた
/// 記録は見えない (開き直すと見える。 2 回目の review [6])。
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn upgrade_file(
    path: &std::path::Path,
    bits: u32,
    slots: u32,
    before_replace: impl FnOnce() -> std::io::Result<()>,
) -> std::io::Result<bool> {
    #[cfg(unix)]
    {
        upgrade_file_unix(path, bits, slots, before_replace)
    }
    #[cfg(not(unix))]
    {
        let _ = (path, bits, slots, before_replace);
        Ok(false)
    }
}

#[cfg(all(unix, not(target_arch = "wasm32")))]
fn upgrade_file_unix(
    path: &std::path::Path,
    bits: u32,
    slots: u32,
    before_replace: impl FnOnce() -> std::io::Result<()>,
) -> std::io::Result<bool> {
    use std::os::unix::fs::FileExt;
    let up = path.with_extension("seg.up");
    match std::fs::remove_file(&up) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let old = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    let len = old.metadata()?.len() as usize;
    if len < PREV_HEADER {
        return Ok(false);
    }
    let mut header = vec![0u8; PREV_HEADER];
    old.read_exact_at(&mut header, 0)?;
    let u32_at = |off: usize| u32::from_le_bytes(header[off..off + 4].try_into().unwrap());
    let u64_at = |off: usize| u64::from_le_bytes(header[off..off + 8].try_into().unwrap());
    let (persisted, overflow) = match &header[..4] {
        m if m == MAGIC_PRV4 && u32_at(H_BITS) == bits => (u64_at(H_PERSISTED), u64_at(H_OVERFLOW)),
        m if m == MAGIC_PRV3 && u32_at(PRV3_BITS) == bits => (u64::from(u32_at(PRV3_PERSISTED)), u64::from(u32_at(PRV3_OVERFLOW))),
        _ => return Ok(false),
    };
    // review [8]: 写しを作れなければ横の file を消して返る (前は次の open まで残した)
    if let Err(e) = write_upgraded(&old, len, &up, bits, slots, persisted, overflow) {
        let _ = std::fs::remove_file(&up);
        return Err(e);
    }
    drop(old);
    #[cfg(test)]
    upgrade_stop(1)?;
    let replaced = before_replace().and_then(|()| enchudb_oplog::io_point("prev.upgrade_rename")).and_then(|()| {
        // 電源断の模擬: 置き換えで手放す前の形の file の控えを捨てる (inode の番号は次に作った file に渡る)
        #[cfg(feature = "crashsim")]
        {
            enchudb_oplog::crashsim::releasing(path, || std::fs::rename(&up, path))
        }
        #[cfg(not(feature = "crashsim"))]
        {
            std::fs::rename(&up, path)
        }
    });
    if let Err(e) = replaced {
        let _ = std::fs::remove_file(&up);
        return Err(e);
    }
    #[cfg(test)]
    upgrade_stop(2)?;
    // 2 回目の review [3]: rename の後は file がもう `PRV5` なので、 dir の fsync の失敗は 「上げられなかった (前の形のまま)」 では
    // ない。 上げた (Ok(true)) と返し、 ここで事実を警告する。 rename は後の dir の fsync (書き出しの周期の `prev.dir_sync`) で disk
    // に届く。 その前の電源断では前の形の file が戻りうる (次の書ける open が上げ直す。 この open の記録は戻らない)
    if let Some(d) = path.parent() {
        let synced = crate::db_files::sync_dir_plain(d, "prev.upgrade_dir_sync");
        #[cfg(test)]
        let synced = synced.and_then(|()| upgrade_stop(3));
        if let Err(e) = synced {
            eprintln!(
                "warning: prev.seg was upgraded to PRV5, but the directory could not be synced ({e}); until a later directory \
                 sync, a power loss can bring back the previous form (upgraded again on the next open)"
            );
        }
    }
    Ok(true)
}

/// [`upgrade_file`] の写し: 前の形の file `old` (長さ `len`) の log と配列の読める件を、 上げた形で `up` (新しく作る) に書いて
/// fsync する。 並び: header → log → 目次の目次 → page (目次の page と記録の page を、 場所の順に要る所で足す)。
///
/// review [6]: memory は一定 (読む塊と、 続いた page を束ねて書く buffer、 今の目次の page と記録の page。 合わせて 0.5 MiB ほど)。
/// 前は読める件の全部 (36 B × 件) と page の全部 (4 KiB × page) を memory に組んでから書き、 大きな DB で GB 級の確保になった
/// (取れなければ abort)。 page は場所の順に 1 つずつ終わる (記録の page は次の page の場所に進んだ時、 目次の page は次の目次の
/// page の場所に進んだ時) ので、 終わった page から書く。
#[cfg(all(unix, not(target_arch = "wasm32")))]
fn write_upgraded(
    old: &std::fs::File,
    len: usize,
    up: &std::path::Path,
    bits: u32,
    slots: u32,
    persisted: u64,
    overflow: u64,
) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    let file = std::fs::OpenOptions::new().write(true).create_new(true).open(up)?;
    // log の 2 区画: 書いてある 4 KiB だけ写す (書いていない所は穴のまま。 file の長さの先は 0)
    let mut block = vec![0u8; PAGE];
    let mut at = PREV_HEADER;
    while at < len.min(ARRAY_OFF) {
        let n = PAGE.min(len - at);
        old.read_exact_at(&mut block[..n], at as u64)?;
        block[n..].fill(0);
        if block.iter().any(|&b| b != 0) {
            file.write_all_at(&block, at as u64)?;
        }
        at += PAGE;
    }
    // 配列の読める件 (場所の順)。 穴 (書いていない所) は飛ばして読む
    let mut out = PageRun { file: &file, base: data_off(slots), first: 0, buf: Vec::with_capacity(PAGE_RUN) };
    let mut leaf = vec![0u8; PAGE];
    let mut data = vec![0u8; PAGE];
    // (目次の page の目次の目次の位置, 番号)、 (記録の page の場所 / 128, 番号)。 番号は足した順 (1 から)
    let (mut leaf_of, mut data_of) = (None::<(u32, u32)>, None::<(u32, u32)>);
    let mut pages = 0u32;
    let end = len.min(legacy_off(slots));
    let mut chunk = vec![0u8; READ_CHUNK];
    let mut at = ARRAY_OFF;
    while at < end {
        let next = next_data(old, at, end);
        if next >= end {
            break;
        }
        // 件の境に揃える
        let from = ARRAY_OFF + (next - ARRAY_OFF) / SLOT_ENTRY * SLOT_ENTRY;
        let n = chunk.len().min(end - from);
        old.read_exact_at(&mut chunk[..n], from as u64)?;
        for (i, e) in chunk[..n].chunks_exact(SLOT_ENTRY).enumerate() {
            let slot = ((from - ARRAY_OFF) / SLOT_ENTRY + i) as u32;
            let mut w = [0u32; SLOT_WORDS];
            for (k, x) in w.iter_mut().enumerate() {
                *x = u32::from_le_bytes(e[4 * k..4 * k + 4].try_into().unwrap());
            }
            if w[0] & SLOT_CHECK == 0 || decode_slot(slot, bits, &w).is_none() {
                continue;
            }
            let (t, p) = (slot / LEAF_SLOTS, slot / PAGE_SLOTS);
            if leaf_of.is_none_or(|(q, _)| q != t) {
                // 前の目次の page は終わった (その記録の page も)
                if let Some((_, d)) = data_of.take() {
                    out.put(d, &data)?;
                    data.fill(0);
                }
                if let Some((_, l)) = leaf_of {
                    out.put(l, &leaf)?;
                    leaf.fill(0);
                }
                pages += 1;
                leaf_of = Some((t, pages));
                file.write_all_at(&pages.to_le_bytes(), (TOP_OFF + 4 * t as usize) as u64)?;
            }
            if data_of.is_none_or(|(q, _)| q != p) {
                if let Some((_, d)) = data_of {
                    out.put(d, &data)?;
                    data.fill(0);
                }
                pages += 1;
                data_of = Some((p, pages));
                let w = 4 * (p % LEAF_WORDS) as usize;
                leaf[w..w + 4].copy_from_slice(&pages.to_le_bytes());
            }
            let o = SLOT_ENTRY * (slot % PAGE_SLOTS) as usize;
            data[o..o + SLOT_ENTRY].copy_from_slice(e);
        }
        at = from + n;
    }
    if let Some((_, d)) = data_of {
        out.put(d, &data)?;
    }
    if let Some((_, l)) = leaf_of {
        out.put(l, &leaf)?;
    }
    out.flush()?;
    let mut h = vec![0u8; PREV_HEADER];
    h[..4].copy_from_slice(&MAGIC);
    h[H_BITS..H_BITS + 4].copy_from_slice(&bits.to_le_bytes());
    h[H_PERSISTED..H_PERSISTED + 8].copy_from_slice(&persisted.to_le_bytes());
    h[H_OVERFLOW..H_OVERFLOW + 8].copy_from_slice(&overflow.to_le_bytes());
    h[H_SLOTS..H_SLOTS + 4].copy_from_slice(&slots.to_le_bytes());
    h[H_PAGES..H_PAGES + 4].copy_from_slice(&pages.to_le_bytes());
    file.write_all_at(&h, 0)?;
    #[cfg(test)]
    upgrade_stop(0)?;
    enchudb_oplog::io_point("prev.upgrade_sync")?;
    file.sync_all()?;
    // 電源断の模擬: 上げた file は write で書いたので、 書き出した中身をここで控える (mmap の msync の控えはこの後に重なる)
    #[cfg(feature = "crashsim")]
    enchudb_oplog::crashsim::file_synced(up);
    Ok(())
}

/// [`write_upgraded`] が前の形の配列を読む塊の長さ。
#[cfg(all(unix, not(target_arch = "wasm32")))]
const READ_CHUNK: usize = 256 * 1024;
/// [`PageRun`] が束ねる長さ (続いた page をまとめて 1 回の write に)。
#[cfg(all(unix, not(target_arch = "wasm32")))]
const PAGE_RUN: usize = 256 * 1024;

/// [`write_upgraded`] の page の書き手: 番号の続いた page を [`PAGE_RUN`] まで束ねて 1 回で書く (記録の page は番号の順に来る。
/// 目次の page は後から来るので、 そこで束を切る)。
#[cfg(all(unix, not(target_arch = "wasm32")))]
struct PageRun<'a> {
    file: &'a std::fs::File,
    /// page 1 の位置
    base: usize,
    /// 束の最初の page の番号
    first: u32,
    buf: Vec<u8>,
}

#[cfg(all(unix, not(target_arch = "wasm32")))]
impl PageRun<'_> {
    fn put(&mut self, n: u32, page: &[u8]) -> std::io::Result<()> {
        if !self.buf.is_empty() && (n as usize != self.first as usize + self.buf.len() / PAGE || self.buf.len() >= PAGE_RUN) {
            self.flush()?;
        }
        if self.buf.is_empty() {
            self.first = n;
        }
        self.buf.extend_from_slice(page);
        Ok(())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        use std::os::unix::fs::FileExt;
        if !self.buf.is_empty() {
            self.file.write_all_at(&self.buf, (self.base + (self.first as usize - 1) * PAGE) as u64)?;
            self.buf.clear();
        }
        Ok(())
    }
}

/// `at` 以降で最初に中身のある位置 (`end` まで。 穴を飛ばす。 分からなければ `at`)。
#[cfg(all(unix, not(target_arch = "wasm32")))]
fn next_data(f: &std::fs::File, at: usize, end: usize) -> usize {
    use std::os::fd::AsRawFd;
    // SAFETY: 開いている file の fd を渡すだけ (位置を動かすが、 この file は read_at でしか読まない)
    let r = unsafe { libc::lseek(f.as_raw_fd(), at as libc::off_t, libc::SEEK_DATA) };
    if r < 0 {
        // ENXIO = 後ろに中身が無い
        return if std::io::Error::last_os_error().raw_os_error() == Some(libc::ENXIO) { end } else { at };
    }
    (r as usize).max(at)
}

/// `prev.seg` (世代を持たない DB / 開けなかった DB は off = 書かない・読むと None)。 [`crate::generation::Generations`] が持つ
/// (Engine に欄を足すと書き手の欄と同じ cache line に並びうる、 generation.rs の `Engine::generations` の doc)。
pub(crate) struct PrevSlots {
    region: OnceLock<Region>,
    /// 使い回しの tomb.seg を 0 にする書き込みと本体の書き出しの順 (列は 0 の 1 本だけ使う)
    gate: crate::publish_gate::PublishGate,
    /// 使い回しの後始末 (memory の効果と記録) と周期を進める sidecar の書き出しの順 (列は 0 の 1 本だけ使う)。 tomb.seg の門と
    /// 別に持つ (門ごとに閉じる側を 1 本にする lock があり、 本体の書き出しが tomb.seg を書き出す間、 周期を進められなくなる)
    epoch_gate: crate::publish_gate::PublishGate,
    /// 今の周期 (1 から)。 門の中で読む (門を閉じている間だけ進む)
    epoch: AtomicU64,
    /// 行の番号 (世代 | 場所) の場所の bit (header と同じ。 配列の記録は世代だけを持つ)
    bits: AtomicU32,
    /// page の目次が覆う場所の数 (header と同じ、 `PRV5`)
    slots: AtomicU32,
    /// 前の形 `PRV4` のまま使う (上げられなかった / readonly の open。 場所ごとの配列は場所の並び)
    legacy: std::sync::atomic::AtomicBool,
    /// page を足す書き手を 1 本にする (足すのは page を初めて使う時だけ)
    grow: std::sync::Mutex<()>,
    /// page を足さない (`PRV5` を開く時に、 page の数より後を指す目次の語を 0 に戻して書き出せなかった。 足すと、 戻せなかった語と
    /// 同じ番号の page を別の場所に配りうる。 記録は log にだけ書く)
    no_new_pages: std::sync::atomic::AtomicBool,
    /// 今の周期の区画に次に積む場所
    head: AtomicU32,
    /// 区画ごとの記録の周期の最大
    half_max: [AtomicU64; 2],
    /// 書き出した周期 (header と同じ)
    persisted: AtomicU64,
    /// 開く時に記録から退避を戻した数 (観測・試験用)
    restored: AtomicU32,
    /// log の区画が一杯で配列にだけ書いた数 (観測用)
    log_full: AtomicU64,
    /// 開く時に読んだ記録 ((場所, 前の住人の行) の順、 記録の周期と。 log に残る全部と、 書き出していない周期の配列の件)。 WAL の
    /// 再生・bridge が、 場所ごとの配列で上書きされた前の住人 (同じ場所を 2 回使い回した 1 回目) も引く ([`Self::record_of`])
    replay: std::sync::Mutex<Vec<(u32, PrevRecord, u64)>>,
    /// 開く時に記録から戻した前の住人の削除 (前の住人の行, 削除の版数)。 #451 の作り直しが WAL に無い Delete を載せる
    /// ([`Self::take_restored_deletes`]、 review946c [E]。 #1035: 自分の行だけでなく翻訳した行も。 作り直しが載せるのは版数が自分の
    /// 時計の物 = 自分が消した行だけ)
    restored_deletes: std::sync::Mutex<Vec<(u32, Hlc)>>,
    /// 開く時に戻すかを WAL の再生の後に回した記録 (場所, 記録, 退避が書き出し済みか)。 review946d [N1]
    /// (`Engine::finish_prev_restores`)
    deferred: std::sync::Mutex<Vec<Deferred>>,
    /// 読み直し 2 [B2] (#969 / #968 の PR): きれいに閉じなかった後に開く道が、 前の住人の後始末 (記録から戻す・WAL の再生のやり直し・
    /// 後に回した戻し) を memory に作り終えるまで立てる ([`Self::hold_open`] / [`Self::release_open`])。 立っている間の
    /// [`Self::begin_persist`] は周期を進めない (書き出した周期の記録の効果が sidecar に全部ある、 という約束を開く道の途中の書き出し
    /// = 再生する TieNamed / TieLeaf の紐の定義が破らない)
    open_hold: std::sync::atomic::AtomicBool,
    /// [R2] (#969 / #968 の PR): WAL の再生の間だけ持つ、 退避表 (`Engine::foreign_tombs`) の削除の版数 → それを持つ identity の数。
    /// 再生の後始末のやり直し (`redo_reuse_eviction`) が 「退避表に同じ版数の identity があるか」 を record ごとに引く ([`Self::tomb_held`])。
    /// 前は record ごとに退避表の全部をなめた (開く時 O(record の数 × 退避表の大きさ))。 None = 作っていない (最初に引く時に作る)
    tomb_index: std::sync::Mutex<Option<std::collections::HashMap<Hlc, u32>>>,
    /// `tomb_index` を持っている間 (退避表を書く道が数を合わせる)。 持っていない間の書く道は atomic 1 回
    tomb_index_on: std::sync::atomic::AtomicBool,
}

impl PrevSlots {
    pub(crate) fn off() -> Self {
        Self {
            region: OnceLock::new(),
            gate: crate::publish_gate::PublishGate::new(),
            epoch_gate: crate::publish_gate::PublishGate::new(),
            epoch: AtomicU64::new(1),
            bits: AtomicU32::new(0),
            slots: AtomicU32::new(0),
            legacy: std::sync::atomic::AtomicBool::new(false),
            grow: std::sync::Mutex::new(()),
            no_new_pages: std::sync::atomic::AtomicBool::new(false),
            head: AtomicU32::new(0),
            half_max: [AtomicU64::new(0), AtomicU64::new(0)],
            persisted: AtomicU64::new(0),
            restored: AtomicU32::new(0),
            log_full: AtomicU64::new(0),
            replay: std::sync::Mutex::new(Vec::new()),
            restored_deletes: std::sync::Mutex::new(Vec::new()),
            deferred: std::sync::Mutex::new(Vec::new()),
            open_hold: std::sync::atomic::AtomicBool::new(false),
            tomb_index: std::sync::Mutex::new(None),
            tomb_index_on: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// 読み直し 2 [B2]: きれいに閉じなかった後に開く道の初め (`prev.seg` の記録を読む前)。 [`Self::release_open`] まで周期を進めない。
    pub(crate) fn hold_open(&self) {
        self.open_hold.store(true, Ordering::Release);
    }

    /// 読み直し 2 [B2]: 開く道が前の住人の後始末を memory に作り終えた (`Engine::finish_open_restores`)。 この後の sidecar の書き出しが
    /// 周期を進める (その写しは開く道が作った後始末を全部含む)。
    pub(crate) fn release_open(&self) {
        self.open_hold.store(false, Ordering::Release);
    }

    /// [`Self::hold_open`] から [`Self::release_open`] までの間か。
    pub(crate) fn opening(&self) -> bool {
        self.open_hold.load(Ordering::Acquire)
    }

    /// [R2]: 退避表に削除の版数 `h` を持つ identity があるか。 開く道の後始末の間だけ (記録から戻す道・WAL の再生・その後の別名の外し。
    /// 1 本の thread、 退避表を書く者は他に居ない) 呼ぶ。 索引が無ければ `values` (退避表の今の版数の全部、 退避表の read lock を取る)
    /// で作り、 開く道の仕上げ ([`Self::drop_tomb_index`]) まで退避表を書く道 ([`Self::tomb_index_moved`]) と数を合わせる。 `values` は
    /// 索引の lock の外で呼ぶ (書く道の lock の順は 退避表 → 索引)。
    pub(crate) fn tomb_held(&self, h: Hlc, values: impl FnOnce() -> Vec<Hlc>) -> bool {
        if let Some(idx) = self.tomb_index.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
            return idx.contains_key(&h);
        }
        let vs = values();
        let mut g = self.tomb_index.lock().unwrap_or_else(|p| p.into_inner());
        let idx = g.get_or_insert_with(|| {
            let mut m = std::collections::HashMap::with_capacity(vs.len());
            for v in vs {
                if v != Hlc::ZERO {
                    *m.entry(v).or_insert(0u32) += 1;
                }
            }
            self.tomb_index_on.store(true, Ordering::Release);
            m
        });
        idx.contains_key(&h)
    }

    /// [R2]: 退避表の 1 identity の削除の版数が `old` から `new` に変わった (ZERO = 無い)。 索引を持っていない間は何もしない。
    /// 呼び手は退避表の write lock を握っている (lock の順は 退避表 → 索引、 索引を作る側は退避表の lock を放してから索引の lock)。
    #[inline]
    pub(crate) fn tomb_index_moved(&self, old: Hlc, new: Hlc) {
        if old == new || !self.tomb_index_on.load(Ordering::Acquire) {
            return;
        }
        let mut g = self.tomb_index.lock().unwrap_or_else(|p| p.into_inner());
        let Some(idx) = g.as_mut() else { return };
        if old != Hlc::ZERO
            && let std::collections::hash_map::Entry::Occupied(mut e) = idx.entry(old)
        {
            *e.get_mut() -= 1;
            if *e.get() == 0 {
                e.remove();
            }
        }
        if new != Hlc::ZERO {
            *idx.entry(new).or_insert(0) += 1;
        }
    }

    /// [R2]: 開く道の仕上げ (`Engine::finish_open_restores`) で索引を捨てる (その後は引かない)。
    pub(crate) fn drop_tomb_index(&self) {
        self.tomb_index_on.store(false, Ordering::Release);
        *self.tomb_index.lock().unwrap_or_else(|p| p.into_inner()) = None;
    }

    /// 開く時に読んだ記録 ([`Self::open_records`] の 2 つ目) を、 WAL の再生・bridge・#924 の Ref が引けるように置く
    /// ([`Self::record_of`])。 `.eidmap` を読む前に置く (review946c [A])。
    pub(crate) fn keep_for_replay(&self, records: &[(u32, PrevRecord, u64)]) {
        let mut v = records.to_vec();
        v.sort_unstable_by_key(|&(slot, r, epoch)| (slot, r.gone, epoch));
        *self.replay.lock().unwrap_or_else(|p| p.into_inner()) = v;
    }

    /// PR #1006 の読み直し [1]: 場所 `slot` を使い回した記録のうち、 前の住人の行の世代が `agen` 以上の物があるか (場所ごとの配列 =
    /// 最後の使い回しか、 開く時に読んだ記録)。 あれば世代 `agen` の行は使い回しで場所を離れた (その後に別の行が住んだ)。 開く道が
    /// 死んだ場所の別名を前の住人の物と見るかを決める (`Engine::alias_row_left_slot`): 死んだ場所の世代は、 開く時の突き合わせが削除を
    /// 完了させる時に 2 つ上がる (`Engine::reconcile_generations` の 1.) ので、 場所の最後の行より下の世代でも使い回しの証にならない。
    pub(crate) fn evicted_at_or_after(&self, slot: u32, agen: u32) -> bool {
        let bits = self.bits.load(Ordering::Relaxed);
        let gen_of = |gone: u32| if bits == 0 || bits >= 32 { 0 } else { gone >> bits };
        if self.read(slot).is_some_and(|r| gen_of(r.gone) >= agen) {
            return true;
        }
        let v = self.replay.lock().unwrap_or_else(|p| p.into_inner());
        let i = v.partition_point(|&(s, _, _)| s < slot);
        v[i..].iter().take_while(|&&(s, _, _)| s == slot).any(|&(_, r, _)| gen_of(r.gone) >= agen)
    }

    /// 場所 `slot` の前の住人が行 `gone` だった使い回しの記録: 場所ごとの配列 (最後の使い回し) か、 開く時に読んだ記録 (同じ場所の
    /// 前の使い回し。 log に残る全部 = 書き出した周期の記録も、 review946c [D])。
    pub(crate) fn record_of(&self, slot: u32, gone: u32) -> Option<PrevRecord> {
        self.record_at(slot, gone).map(|(r, _)| r)
    }

    /// [`Self::record_of`] と、 その記録の周期が書き出し済みか (= その使い回しの memory の効果は sidecar に全部ある、
    /// [`Self::end_persist`])。 読み直し [A1] (#969 / #968 の PR): 再生の後始末のやり直し (`Engine::redo_reuse_eviction`) は、
    /// 書き出し済みの記録の後始末をやり直さない。
    ///
    /// 同じ (場所, 前の住人の行) の記録が配列と log / 周期の違う log の件に 2 つ以上ある時 (開いた後にもう一度落ちて、 開く道が前の
    /// session の記録を書き直していた像など) は、 1 件でも書き出した周期の物なら書き出し済み (読み直し 2 [B7]: 前は並べ方で任意の
    /// 1 件を引いた)。 返す記録は配列の件 (無ければ周期のいちばん新しい件)。
    pub(crate) fn record_at(&self, slot: u32, gone: u32) -> Option<(PrevRecord, bool)> {
        let array = self.read_slot(slot).filter(|(_, r)| r.gone == gone).map(|(lo, r)| (r, self.slot_epoch_written(lo)));
        let persisted = self.persisted.load(Ordering::Relaxed);
        let v = self.replay.lock().unwrap_or_else(|p| p.into_inner());
        let i = v.partition_point(|&(s, r, _)| (s, r.gone) < (slot, gone));
        // 並びは (場所, 前の住人の行, 周期) の順 = 最後が周期のいちばん新しい件
        let (last, logged_written) = v[i..]
            .iter()
            .take_while(|&&(s, r, _)| s == slot && r.gone == gone)
            .fold((None, false), |(_, w), &(_, r, epoch)| (Some(r), w || epoch <= persisted));
        match (array, last) {
            (Some((r, w)), _) => Some((r, w || logged_written)),
            (None, Some(r)) => Some((r, logged_written)),
            (None, None) => None,
        }
    }

    /// 配列の件の周期 (下位 32 bit `lo`) が書き出した周期以下か: 書き出した周期より後・今の周期以下の窓の中なら書き出していない
    /// (窓との差で比べる = [`Self::open_records`] の配列の窓と同じ。 窓の外の件は書き出した周期の物)。
    fn slot_epoch_written(&self, lo: u32) -> bool {
        let persisted = self.persisted.load(Ordering::Relaxed);
        let width = self.epoch.load(Ordering::Acquire).saturating_sub(persisted);
        let d = lo.wrapping_sub(persisted as u32);
        d == 0 || u64::from(d) > width
    }

    /// 場所 `slot` の記録を全部 (場所ごとの配列と、 `sorted` ((場所, 前の住人の行) の順に並べた記録) の場所 `slot` の件。 同じ記録が
    /// 2 度来うる)。 review946c [A]: 開く時の写像の見分けは、 同じ場所を 1 つの周期で 2 回使い回した 1 回目 (配列は 2 回目に上書き)
    /// の記録も見る。
    pub(crate) fn for_each_record_at(&self, sorted: &[(u32, PrevRecord)], slot: u32, mut f: impl FnMut(PrevRecord)) {
        if let Some(r) = self.read(slot) {
            f(r);
        }
        let i = sorted.partition_point(|&(s, _)| s < slot);
        for &(_, r) in sorted[i..].iter().take_while(|&&(s, _)| s == slot) {
            f(r);
        }
    }

    /// 開く時に記録から退避を戻した数を足す / 読む (観測・試験用)。
    pub(crate) fn note_restored(&self, n: u32) {
        self.restored.fetch_add(n, Ordering::Relaxed);
    }

    /// 開く時に記録から前の住人の行 `gone` の削除 (版数 `tomb`) を戻した (自分の行・翻訳した行、 #1035)。
    pub(crate) fn note_restored_delete(&self, gone: u32, tomb: Hlc) {
        self.restored_deletes.lock().unwrap_or_else(|p| p.into_inner()).push((gone, tomb));
    }

    /// 開く時に記録から戻した前の住人の削除 (取り出す)。 tomb.seg のなめと同じ (版数, 行) を含みうる (呼び手の #451 の作り直しが
    /// 重ねを落とす、 review946d [N2])。
    pub(crate) fn take_restored_deletes(&self) -> Vec<(u32, Hlc)> {
        std::mem::take(&mut *self.restored_deletes.lock().unwrap_or_else(|p| p.into_inner()))
    }

    /// 開く時に戻すかを WAL の再生の後に回す (review946d [N1])。 外す別名は戻す時に世代で決める (#993 / #994。 前は再生の前の場所の
    /// 別名を控えた、 読み直し 2 [B3])。
    pub(crate) fn defer_restore(&self, slot: u32, rec: PrevRecord, written: bool) {
        self.deferred.lock().unwrap_or_else(|p| p.into_inner()).push((slot, rec, written));
    }

    /// 後に回した記録 (取り出す、 回した順)。
    pub(crate) fn take_deferred(&self) -> Vec<Deferred> {
        std::mem::take(&mut *self.deferred.lock().unwrap_or_else(|p| p.into_inner()))
    }

    pub(crate) fn restored(&self) -> u32 {
        self.restored.load(Ordering::Relaxed)
    }

    /// log の区画が一杯で配列にだけ書いた数 (観測用)。
    pub(crate) fn log_full(&self) -> u64 {
        self.log_full.load(Ordering::Relaxed)
    }

    /// 開いた v15 の DB の `prev.seg` (行の番号の場所の bit は `bits`、 DB の予約は `slots` 場所)。 header が合わない (作った直後に
    /// 落ちた / 前の binary の残り / 前の形 `PRV1` / `PRV2` / 場所の bit か予約が違う) 時は、 `writable` なら中身を 0 に戻して使う
    /// (記録なし、 [`Self::prepare`])、 readonly なら使わない。 前の形 `PRV4` (場所の bit が合う) は前の形のまま使う (書ける open は
    /// 先に [`upgrade_file`] で `PRV5` に上げる。 ここに来るのは上げられなかった時と readonly)。 `PRV3` は、 `writable` なら header を
    /// `PRV4` の形に写して使う (review946d [N3])。 使えない時は None、 header を書き換えた (0 に戻した / 写した) 時は Some(true)
    /// (呼び手は header の page を書き出す)。 `flush` は `prev.seg` の範囲 (off, len) を書き出す。
    ///
    /// review [1]: 書ける open の `PRV5` は、 page の数 (header) より後の page を指す目次の語を 0 に戻して書き出す
    /// ([`Self::drop_dangling_words`])。 書き出せなければこの open では page を足さない。
    pub(crate) fn attach(
        &self,
        region: Region,
        writable: bool,
        bits: u32,
        slots: u32,
        flush: impl Fn(usize, usize) -> std::io::Result<()>,
    ) -> Option<bool> {
        let committed = region.committed_len() >= PREV_HEADER;
        let magic = if committed { region.read_atomic(0, 4) } else { Vec::new() };
        let bits_ok = committed && region.as_atomic_u32(H_BITS).load(Ordering::Relaxed) == bits;
        if magic == MAGIC && bits_ok && region.as_atomic_u32(H_SLOTS).load(Ordering::Relaxed) == slots {
            self.use_region(region, bits, slots, false);
            if writable && let Err(e) = self.drop_dangling_words(&flush) {
                eprintln!("warning: prev.seg directory could not be cleaned up ({e}); no page is added in this open");
                self.no_new_pages.store(true, Ordering::Relaxed);
            }
            return Some(false);
        }
        if magic == MAGIC_PRV4 && bits_ok {
            self.use_region(region, bits, slots, true);
            return Some(false);
        }
        if !writable {
            return None;
        }
        // review946d [N3]: `PRV3` は件の形 (log の 48 B・配列の 32 B・check) が `PRV4` と同じで、 header の 3 欄 (周期 u32 → u64 と
        // 場所の bit の位置) だけ違う。 header を写して続ける (0 から始めると、 その binary で書いてきれいに閉じなかった DB の記録を
        // 全部落とした)
        if magic == MAGIC_PRV3 && region.as_atomic_u32(PRV3_BITS).load(Ordering::Relaxed) == bits {
            Self::upgrade_prv3_header(&region, bits);
            self.use_region(region, bits, slots, true);
            return Some(true);
        }
        // review946c [I]: 前の中身 (前の形の header / 場所の bit の違う header) を捨てる時は言う
        if committed && region.as_atomic_u32(0).load(Ordering::Relaxed) != 0 {
            // 場所の bit の位置は形ごと (`PRV1` / `PRV2` は持たない)
            let their_bits = match magic.as_slice() {
                m if m == MAGIC || m == MAGIC_PRV4 => Some(H_BITS),
                m if m == MAGIC_PRV3 => Some(PRV3_BITS),
                _ => None,
            }
            .map_or_else(String::new, |off| format!(", slot bits {}", region.as_atomic_u32(off).load(Ordering::Relaxed)));
            let their_slots = if magic == MAGIC {
                format!(", {} slots", region.as_atomic_u32(H_SLOTS).load(Ordering::Relaxed))
            } else {
                String::new()
            };
            eprintln!(
                "warning: prev.seg ({}{their_bits}{their_slots}) does not match this binary ({}, slot bits {bits}, {slots} slots); \
                 starting it over (reuse records of an unclean shutdown before this open are dropped)",
                String::from_utf8_lossy(&magic),
                String::from_utf8_lossy(if PAGED_FORM { &MAGIC } else { &MAGIC_PRV4 }),
            );
        }
        self.prepare(region, bits, slots, flush).is_ok().then_some(true)
    }

    /// 開いた (header の合う) region を使う: `PRV5` は印を page ごとに持たせ (散った page の書き出しを絞る)、 周期を決める。
    fn use_region(&self, region: Region, bits: u32, slots: u32, legacy: bool) {
        if !legacy {
            region.track_dirty_pages();
        }
        let _ = self.region.set(region);
        self.bits.store(bits, Ordering::Relaxed);
        self.slots.store(slots, Ordering::Relaxed);
        self.legacy.store(legacy, Ordering::Relaxed);
        self.load_state();
    }

    /// 書けなかった記録 ([`Self::write`] が false) の理由 (engine の fault の文)。 2 回目の review [4]: page を足さない open (開く時の
    /// 目次の後始末か、 前の中身を 0 に戻した page を書き出せなかった) では、 新しい場所の記録は log にだけ書き、 log の区画が一杯なら
    /// 書けない。 空き不足 (commit を伸ばせない) とは原因が違うので分けて言う。
    pub(crate) fn unrecorded_reason(&self) -> &'static str {
        if self.no_new_pages.load(Ordering::Relaxed) {
            "prev.seg: the former resident of a reused slot was not recorded (the log section is full, and no page is added in \
             this open because a write-out of prev.seg failed)"
        } else {
            "prev.seg: the former resident of a reused slot was not recorded"
        }
    }

    /// 前の形 `PRV4` のまま使っているか (観測・試験用)。
    pub(crate) fn is_legacy(&self) -> bool {
        self.legacy.load(Ordering::Relaxed)
    }

    /// review946d [N3]: `PRV3` の header (4 = 書き出した周期 u32、 8 = 一杯だった周期 u32、 12 = 場所の bit) を `PRV4` の形に写す
    /// ([`upgrade_file`] で `PRV5` に上げられなかった時。 次の書ける open がもう一度上げる)。
    /// 3 欄を読んでから新しい位置に置き、 magic を最後に書く (header の page は呼び手が書き出す)。 書き換えの途中の page が先に disk に
    /// 届いた像 (magic は `PRV3`、 場所の bit の位置に周期の上位 = 0) は、 次に開く時に場所の bit が合わず 0 から始める (前と同じ)。
    fn upgrade_prv3_header(region: &Region, bits: u32) {
        let persisted = u64::from(region.as_atomic_u32(PRV3_PERSISTED).load(Ordering::Relaxed));
        let overflow = u64::from(region.as_atomic_u32(PRV3_OVERFLOW).load(Ordering::Relaxed));
        region.as_atomic_u64(H_OVERFLOW).store(overflow, Ordering::Relaxed);
        region.as_atomic_u64(H_PERSISTED).store(persisted, Ordering::Relaxed);
        region.as_atomic_u32(H_BITS).store(bits, Ordering::Relaxed);
        region.write_atomic(0, &MAGIC_PRV4);
        region.mark_dirty(0, PREV_HEADER);
    }

    /// 0 から始める (前の残りは消す): v15 に移る時 / 開いた `prev.seg` の header が合わない時。 header の page は呼び手が書き出す
    /// (書き出す前に落ちると、 記録の page だけ届いて header の無い像になり、 開く時に記録を捨てる、 review946 [10])。
    ///
    /// review946c [I]: 0 に戻した中身 (header の page も) を `flush` で書き出してから header を書く。 前は header の page だけを
    /// 呼び手が書き出し、 0 に戻した区画と配列は次の本体の書き出しまで disk に前の中身が残った (その間に落ちると、 新しい header の
    /// 下で前の形の件を読みえた)。 書き出せなければ Err (header を書かない = 次に開く時にもう一度 0 から)。
    ///
    /// 作る形は [`PAGED_FORM`] (Windows は `PRV4`、 review [3])。
    pub(crate) fn prepare(
        &self,
        region: Region,
        bits: u32,
        slots: u32,
        flush: impl Fn(usize, usize) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        self.prepare_as(region, bits, slots, flush, PAGED_FORM)
    }

    /// [`Self::prepare`] の、 作る形 (`paged` = `PRV5`、 でなければ `PRV4`) を言う版。
    fn prepare_as(
        &self,
        region: Region,
        bits: u32,
        slots: u32,
        flush: impl Fn(usize, usize) -> std::io::Result<()>,
        paged: bool,
    ) -> std::io::Result<()> {
        region.ensure_committed(PREV_HEADER)?;
        // review [9]: page ごとの印は印を立てる前に持たせる (後にすると、 前に立てた header の印は page ごとの書き出しに見えず、
        // 呼び手の header の書き出しが失敗した時に次の書き出しで再び書かれない)
        if paged {
            region.track_dirty_pages();
        }
        let used = region.committed_len();
        if used > 0 {
            region.fill_at(0, used, 0);
            region.mark_dirty(0, used);
            flush(0, used)?;
        }
        region.write_atomic(0, if paged { &MAGIC } else { &MAGIC_PRV4 });
        region.as_atomic_u32(H_BITS).store(bits, Ordering::Relaxed);
        if paged {
            region.as_atomic_u32(H_SLOTS).store(slots, Ordering::Relaxed);
        }
        region.mark_dirty(0, PREV_HEADER);
        let _ = self.region.set(region);
        self.bits.store(bits, Ordering::Relaxed);
        self.slots.store(slots, Ordering::Relaxed);
        self.legacy.store(!paged, Ordering::Relaxed);
        self.no_new_pages.store(false, Ordering::Relaxed);
        self.epoch.store(1, Ordering::Relaxed);
        self.head.store(0, Ordering::Relaxed);
        self.persisted.store(0, Ordering::Relaxed);
        for m in &self.half_max {
            m.store(0, Ordering::Relaxed);
        }
        Ok(())
    }

    /// `prev.seg` を持つか。
    #[inline]
    pub(crate) fn active(&self) -> bool {
        self.region.get().is_some()
    }

    fn header_u64(&self, off: usize) -> &AtomicU64 {
        self.region.get().expect("prev.seg").as_atomic_u64(off)
    }

    /// 1 件 (`N` 語) を読む (範囲の外 / commit の外は None)。
    fn words_at<const N: usize>(r: &Region, off: usize) -> Option<[u32; N]> {
        if off + 4 * N > r.len() || !r.is_committed(off + 4 * N) {
            return None;
        }
        let mut w = [0u32; N];
        for (i, x) in w.iter_mut().enumerate() {
            *x = r.as_atomic_u32(off + 4 * i).load(Ordering::Relaxed);
        }
        Some(w)
    }

    fn put_words<const N: usize>(r: &Region, off: usize, w: &[u32; N]) {
        for (i, &x) in w.iter().enumerate() {
            r.as_atomic_u32(off + 4 * i).store(x, Ordering::Relaxed);
        }
        r.mark_dirty(off, 4 * N);
    }

    /// 区画 `half` の書いた所 (最後の 0 でない件の次) と記録の周期の最大 (件数, 周期)。 区画の commit 済みの所を全部なめる: 全部の語が
    /// 0 の件 (一度も書いていない) と書きかけの件は飛ばして続ける。
    ///
    /// review946c [B]: 前は最初の全部 0 の件で止まった。 書き手は位置を取ってから (`head.fetch_add`) commit を伸ばして書くので、 別の表の
    /// 使い回しが並ぶと、 前の位置が書かれる前に後ろの位置が書き終わる (commit を伸ばせなかった位置は区画を使い直すまで 0 のまま)。
    /// その穴で止まると、 kill / 電源断の像で穴の後ろの記録を戻さず、 開いた後はその上に積んだ。
    fn scan_half(r: &Region, half: u32, mut each: impl FnMut(u32, u32, u64, PrevRecord)) -> (u32, u64) {
        let (mut end, mut max) = (0, 0);
        for i in 0..LOG_ENTRIES {
            let Some(w) = Self::words_at::<WORDS>(r, log_off(half, i)) else { break };
            if w.iter().all(|&x| x == 0) {
                continue;
            }
            end = i + 1;
            if let Some((slot, epoch, rec)) = decode(&w) {
                max = max.max(epoch);
                each(i, slot, epoch, rec);
            }
        }
        (end, max)
    }

    /// 開いた `prev.seg` の周期を決める: 今の周期 = 書き出した周期と記録の周期の最大の次。 今の周期の区画は書いた所の後ろから積む
    /// (書き出していない前の記録を上書きしない。 区画を頭から使い直すのは、 次の sidecar の書き出しがそれを覆ってから)。
    fn load_state(&self) {
        let Some(r) = self.region.get() else { return };
        let persisted = self.header_u64(H_PERSISTED).load(Ordering::Relaxed);
        let overflow = self.header_u64(H_OVERFLOW).load(Ordering::Relaxed);
        let mut seen = persisted.max(overflow);
        let mut ends = [0u32; 2];
        for half in 0..2u32 {
            let (end, max) = Self::scan_half(r, half, |_, _, _, _| {});
            ends[half as usize] = end;
            self.half_max[half as usize].store(max, Ordering::Relaxed);
            seen = seen.max(max);
        }
        let epoch = seen + 1;
        self.persisted.store(persisted, Ordering::Relaxed);
        self.epoch.store(epoch, Ordering::Relaxed);
        self.head.store(ends[(epoch % 2) as usize], Ordering::Relaxed);
    }

    /// 場所 `slot` の配列の件の位置 (読む時)。 `PRV5` は目次の目次 → 目次の page → 記録の page と引く: page の無い場所 (使い回した
    /// 記録の無い場所) / 範囲の外 / commit の外は None (記録なし)。
    fn slot_at(&self, r: &Region, slot: u32) -> Option<usize> {
        if self.legacy.load(Ordering::Relaxed) {
            let off = legacy_off(slot);
            return (off + SLOT_ENTRY <= r.len() && r.is_committed(off + SLOT_ENTRY)).then_some(off);
        }
        let slots = self.slots.load(Ordering::Relaxed);
        if slot >= slots {
            return None;
        }
        let leaf = Self::page_off(r, slots, Self::load_word(r, Self::top_word(slot))?)?;
        let page = Self::page_off(r, slots, r.as_atomic_u32(Self::leaf_word(leaf, slot)).load(Ordering::Acquire))?;
        Some(page + SLOT_ENTRY * (slot % PAGE_SLOTS) as usize)
    }

    /// 場所 `slot` の目次の目次の語の位置。
    fn top_word(slot: u32) -> usize {
        TOP_OFF + 4 * (slot / LEAF_SLOTS) as usize
    }

    /// 目次の page `leaf` の、 場所 `slot` の記録の page の語の位置。
    fn leaf_word(leaf: usize, slot: u32) -> usize {
        leaf + 4 * ((slot / PAGE_SLOTS) % LEAF_WORDS) as usize
    }

    /// 語 (commit の外は None)。
    fn load_word(r: &Region, off: usize) -> Option<u32> {
        r.is_committed(off + 4).then(|| r.as_atomic_u32(off).load(Ordering::Acquire))
    }

    /// page の番号 `n` の page の位置。 0 (page なし) / 足した page の外 / commit の外は None。
    fn page_off(r: &Region, slots: u32, n: u32) -> Option<usize> {
        if n == 0 || n as usize > max_pages(slots) || n > r.as_atomic_u32(H_PAGES).load(Ordering::Acquire) {
            return None;
        }
        let off = data_off(slots) + (n as usize - 1) * PAGE;
        (off + PAGE <= r.len() && r.is_committed(off + PAGE)).then_some(off)
    }

    /// file の後ろに 0 の page を 1 つ足し、 header の page の数を進める。 (番号, 位置)。 足せない (予約の外 / 空き不足 / 開く時の
    /// 目次の後始末を書き出せなかった / 前の中身を 0 に戻して書き出せない) は None。 `grow` を握って呼ぶ。
    ///
    /// review [2]: 足す位置に前の中身 (前に落ちた open が足した page の中身だけ disk に届き、 page の数が届かなかった) が残っていれば、
    /// 0 に戻してその場で書き出してから足す。 書き出しの順は約束が無い (msync の中の順も、 kernel が先に書き戻す page も決まらない)
    /// ので、 指す語の page が先に disk へ届きうる。 その像で前の中身 (同じ場所の page なら check も合う) を記録と読まないため。
    /// 0 の page (足す位置の多く = 穴) は memory と disk が同じなので書き出さない (同じ番号の page を 1 つの open で 2 度配らない =
    /// この open で足す位置の memory は書いていない)。
    fn add_page(&self, r: &Region, slots: u32) -> Option<(u32, usize)> {
        if self.no_new_pages.load(Ordering::Relaxed) {
            return None;
        }
        let n = r.as_atomic_u32(H_PAGES).load(Ordering::Relaxed) + 1;
        if n as usize > max_pages(slots) {
            return None;
        }
        let page = data_off(slots) + (n as usize - 1) * PAGE;
        // 先回りで 0.38.x の予約を越えない (越えた file を 0.38.x は開けない、 review [3])
        commit_to(r, page + PAGE, old_reserve(slots)).ok()?;
        if r.atomic_u64_slice(page, PAGE / 8).iter().any(|w| w.load(Ordering::Relaxed) != 0) {
            r.fill_at(page, PAGE, 0);
            r.mark_dirty(page, PAGE);
            if r.flush(page, PAGE).is_err() {
                // 2 回目の review [1]: memory はもう 0 なので、 次に足す時は確かめを素通りして、 前の中身の残る disk の page を書き出さずに
                // 配ってしまう。 この open では page を足さない (開く時の後始末を書き出せなかった時と同じ)
                self.no_new_pages.store(true, Ordering::Relaxed);
                return None;
            }
        }
        r.as_atomic_u32(H_PAGES).store(n, Ordering::Release);
        r.mark_dirty(H_PAGES, 4);
        Some((n, page))
    }

    /// review [1]: 開いた `PRV5` (書ける open) の目次の語 (目次の目次と、 page の数の中の目次の page) のうち、 page の数 (header)
    /// より後の page を指す語を 0 に戻し、 戻した page をその場で書き出す。 戻した語の数。 書き出せなければ Err。
    ///
    /// 書き出しの順は約束が無いので、 前の open が足した page を指す語だけ disk に届き、 page の数が届かなかった像がある。 読む時は
    /// page の数より後を記録なしと読むが ([`Self::page_off`])、 この open が同じ番号の page を別の場所に足すと、 残った語がその
    /// page を指し直す (前の場所の書き込みが今の場所の記録を上書きする)。 page を足す前に disk の上から消す。 page の数の中の
    /// 語は、 番号を配った open の物 (配った後の open は page の数を越えた番号だけを配り直し、 その前にその番号を指す語を消している)。
    /// なめるのは目次の目次と目次の page だけ (予約 2^28 場所で 8 KiB と、 目次の page 1 つが 13 万場所)。
    fn drop_dangling_words(&self, flush: &impl Fn(usize, usize) -> std::io::Result<()>) -> std::io::Result<u32> {
        let Some(r) = self.region.get() else { return Ok(0) };
        let slots = self.slots.load(Ordering::Relaxed);
        let pages = r.as_atomic_u32(H_PAGES).load(Ordering::Relaxed).min(max_pages(slots) as u32);
        let mut touched: Vec<usize> = Vec::new();
        let mut dropped = 0;
        let mut clear = |w: usize, page: usize| {
            r.as_atomic_u32(w).store(0, Ordering::Relaxed);
            r.mark_dirty(w, 4);
            if touched.last() != Some(&page) {
                touched.push(page);
            }
            dropped += 1;
        };
        for t in 0..slots.div_ceil(LEAF_SLOTS) {
            let top = Self::top_word(t * LEAF_SLOTS);
            let Some(n) = Self::load_word(r, top) else { break };
            if n == 0 {
                continue;
            }
            if n > pages {
                clear(top, top / PAGE * PAGE);
                continue;
            }
            let Some(leaf) = Self::page_off(r, slots, n) else { continue };
            for i in 0..LEAF_WORDS as usize {
                if r.as_atomic_u32(leaf + 4 * i).load(Ordering::Relaxed) > pages {
                    clear(leaf + 4 * i, leaf);
                }
            }
        }
        touched.sort_unstable();
        touched.dedup();
        for page in touched {
            flush(page, PAGE)?;
        }
        Ok(dropped)
    }

    /// 場所 `slot` の配列の件の位置 (書く時)。 `PRV5` で場所の page が無ければ足して (目次の page が無ければそれも、
    /// [`Self::add_page`])、 指す語を置く。 書き出しの順には頼らない (page の数より先に語が disk へ届いた像は、 開く時に語を消す)。
    /// 足せない (予約の外 / 空き不足) は None。
    fn slot_for_write(&self, r: &Region, slot: u32) -> Option<usize> {
        if self.legacy.load(Ordering::Relaxed) {
            // 前の形: 場所の並びのまま。 2 回目の review [2]: Unix の予約は `PRV5` の長さ (0.38.x より長い) なので、 歩幅で伸ばす
            // (`ensure_committed`) と先回りが 0.38.x の予約を越え、 0.38.x がその file を開けない。 先回りは 0.38.x の予約で止める
            // (前の形の件は全部その中)
            let off = legacy_off(slot);
            let slots = self.slots.load(Ordering::Relaxed);
            return (off + SLOT_ENTRY <= r.len() && commit_to(r, off + SLOT_ENTRY, old_reserve(slots)).is_ok()).then_some(off);
        }
        if let Some(off) = self.slot_at(r, slot) {
            return Some(off);
        }
        let slots = self.slots.load(Ordering::Relaxed);
        if slot >= slots {
            return None;
        }
        let _one = self.grow.lock().unwrap_or_else(|p| p.into_inner());
        // 待つ間に同じ page を別の書き手が足した
        if let Some(off) = self.slot_at(r, slot) {
            return Some(off);
        }
        let top = Self::top_word(slot);
        let leaf = match Self::page_off(r, slots, Self::load_word(r, top).unwrap_or(0)) {
            Some(leaf) => leaf,
            None => {
                let (n, leaf) = self.add_page(r, slots)?;
                r.as_atomic_u32(top).store(n, Ordering::Release);
                r.mark_dirty(top, 4);
                leaf
            }
        };
        let (n, page) = self.add_page(r, slots)?;
        let w = Self::leaf_word(leaf, slot);
        r.as_atomic_u32(w).store(n, Ordering::Release);
        r.mark_dirty(w, 4);
        Some(page + SLOT_ENTRY * (slot % PAGE_SLOTS) as usize)
    }

    /// 配列の件を全部なめる (場所, 位置)。 `PRV5` は目次にある page だけ、 `PRV4` は commit 済みの範囲。
    fn each_slot_entry(&self, r: &Region, mut f: impl FnMut(u32, usize)) {
        if self.legacy.load(Ordering::Relaxed) {
            let len = r.committed_len().min(r.len());
            let end = (len.saturating_sub(ARRAY_OFF) / SLOT_ENTRY).min(u32::MAX as usize) as u32;
            for slot in 0..end {
                f(slot, legacy_off(slot));
            }
            return;
        }
        let slots = self.slots.load(Ordering::Relaxed);
        for t in 0..slots.div_ceil(LEAF_SLOTS) {
            let first = t * LEAF_SLOTS;
            let Some(leaf) = Self::load_word(r, Self::top_word(first)).and_then(|n| Self::page_off(r, slots, n)) else {
                continue;
            };
            for i in 0..LEAF_WORDS {
                let base = first + i * PAGE_SLOTS;
                if base >= slots {
                    break;
                }
                let n = r.as_atomic_u32(leaf + 4 * i as usize).load(Ordering::Acquire);
                let Some(page) = Self::page_off(r, slots, n) else { continue };
                for k in 0..PAGE_SLOTS.min(slots - base) {
                    f(base + k, page + SLOT_ENTRY * k as usize);
                }
            }
        }
    }

    /// 足した page の数 (`PRV5`、 観測・試験用)。
    pub(crate) fn pages(&self) -> u32 {
        match self.region.get() {
            Some(r) if !self.legacy.load(Ordering::Relaxed) => r.as_atomic_u32(H_PAGES).load(Ordering::Relaxed),
            _ => 0,
        }
    }

    /// 使い回しの後始末 (memory の効果と [`Self::write`]) の間持つ ([`Self::begin_persist`] が周期を進める間は待つ)。 `prev.seg` が
    /// 無ければ None。
    #[inline]
    pub(crate) fn enter_epoch(&self, slot: u32) -> Option<crate::publish_gate::Pass<'_>> {
        self.active().then(|| self.epoch_gate.enter(0, slot))
    }

    /// 場所 `slot` に前の住人を書く: 場所ごとの配列 (上書き) と、 今の周期の log の区画 (積む。 一杯なら配列にだけ書いて header に
    /// 一杯だった周期を置く)。 mmap に書くだけ (commit を伸ばす時だけ file を伸ばす、 歩幅は `grow_amortized`)。 書けたか (書けない =
    /// `prev.seg` が無い / 範囲の外 / 空き不足)。 使い回しは [`Self::enter_epoch`] の中で呼ぶ (開く時の再生は 1 本)。 呼び手は場所を
    /// 握っている (行の lock と空きの一覧から取り出した場所 = 同じ場所の書き手は 1 本)。
    pub(crate) fn write(&self, slot: u32, rec: &PrevRecord) -> bool {
        let Some(r) = self.region.get() else { return false };
        // 門の中: 周期は動かない (閉じている間だけ進む)
        let epoch = self.epoch.load(Ordering::Acquire);
        // #1075: 場所の page を引く (無ければ file の後ろに足す)。 前は場所の並びの配列を、 使い回した場所の最大まで歩幅で伸ばした
        let off = self.slot_for_write(r, slot);
        let in_array = off.is_some();
        if let Some(off) = off {
            Self::put_words(r, off, &encode_slot(slot, self.bits.load(Ordering::Relaxed), epoch, rec));
        }
        let half = (epoch % 2) as u32;
        // 一杯の区画は読むだけ (一杯の後に書き手ごとに積む位置を取り合わない)
        let i = if self.head.load(Ordering::Relaxed) < LOG_ENTRIES {
            self.head.fetch_add(1, Ordering::Relaxed)
        } else {
            LOG_ENTRIES
        };
        let in_log = i < LOG_ENTRIES && commit_to(r, log_off(half, i) + ENTRY, ARRAY_OFF).is_ok();
        if in_log {
            Self::put_words(r, log_off(half, i), &encode(slot, epoch, rec));
            let m = &self.half_max[half as usize];
            if m.load(Ordering::Relaxed) != epoch {
                m.store(epoch, Ordering::Relaxed);
            }
        } else {
            // 観測用の数 (書き手が並ぶと数え落としうる。 一杯の後の書き込みごとに 1 語の RMW を取り合わない)
            self.log_full.store(self.log_full.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
            // 開く時に配列もなめる (この周期を書き出す前に落ちた時)。 一杯の周期の残りの書き込みは読むだけ
            let w = self.header_u64(H_OVERFLOW);
            if in_array && w.load(Ordering::Relaxed) < epoch {
                w.fetch_max(epoch, Ordering::Relaxed);
                r.mark_dirty(0, PREV_HEADER);
            }
        }
        in_array || in_log
    }

    /// 場所 `slot` の配列の記録 (無い / 書きかけ / 範囲の外は None)。
    pub(crate) fn read(&self, slot: u32) -> Option<PrevRecord> {
        self.read_slot(slot).map(|(_, rec)| rec)
    }

    /// [`Self::read`] と、 記録の周期の下位 32 bit。
    fn read_slot(&self, slot: u32) -> Option<(u32, PrevRecord)> {
        let r = self.region.get()?;
        let off = self.slot_at(r, slot)?;
        // 書いていない場所 (check の欄が 0) は残りを読まない
        if r.as_atomic_u32(off).load(Ordering::Relaxed) & SLOT_CHECK == 0 {
            return None;
        }
        decode_slot(slot, self.bits.load(Ordering::Relaxed), &Self::words_at::<SLOT_WORDS>(r, off)?)
    }

    /// 書き出していない周期の記録 (場所, 記録) を周期の順 (同じ周期は積んだ順、 配列の分は後) に ([`Self::open_records`] の 1 つ目)。
    #[cfg(test)]
    pub(crate) fn unpersisted(&self) -> Vec<(u32, PrevRecord)> {
        self.open_records().0
    }

    /// 開く時 (きれいに閉じなかった後だけ) に読む記録: (書き出していない周期の記録を周期の順 (同じ周期は積んだ順、 配列の分は後) に、
    /// log に残る記録の全部 (周期によらない) と書き出していない周期の配列の件 (記録の周期と))。 1 つ目は退避を戻す元、 2 つ目は WAL の
    /// 再生の守り・bridge が引く元 ([`Self::keep_for_replay`]。 review946c [D]: 書き出した周期の記録も、 区画を使い直すまで log に残る。
    /// pull の sidecar の書き出しが WAL の checkpoint より先に周期を進めた像で、 再生する前の住人宛ての record を守る)。
    ///
    /// 配列をなめるのは、 log の区画が一杯で配列にだけ書いた周期が書き出されていない時だけ。 配列の件は周期の下位 32 bit しか持た
    /// ないので、 書き出した周期の次から一杯だった周期までの窓の中の件だけ取る (窓との差で比べる = 周期の下位 bit が一周しても比べ
    /// 違えない。 窓の外の古い件と下位 32 bit が窓の中で重なるのは、 2^32 周期の間その場所を使い回さなかった件だけ)。
    pub(crate) fn open_records(&self) -> (Records, Vec<(u32, PrevRecord, u64)>) {
        let Some(r) = self.region.get() else { return (Vec::new(), Vec::new()) };
        let persisted = self.persisted.load(Ordering::Relaxed);
        // 並びの鍵 = (周期, 置き場 (0 = log、 1 = 配列), 区画, 順)
        type Order = (u64, u32, u32, u32);
        let mut out: Vec<(Order, u32, PrevRecord)> = Vec::new();
        let mut logged: Vec<(u32, PrevRecord, u64)> = Vec::new();
        for half in 0..2u32 {
            Self::scan_half(r, half, |i, slot, epoch, rec| {
                logged.push((slot, rec, epoch));
                if epoch > persisted {
                    out.push(((epoch, 0, half, i), slot, rec));
                }
            });
        }
        let overflow = self.header_u64(H_OVERFLOW).load(Ordering::Relaxed);
        if overflow > persisted {
            let bits = self.bits.load(Ordering::Relaxed);
            let width = (overflow - persisted).min(u64::from(u32::MAX)) as u32;
            // 周期の下位 32 bit `lo` が窓 (書き出した周期, 一杯だった周期] の中なら、 その周期
            let in_window = |lo: u32| {
                let d = lo.wrapping_sub(persisted as u32);
                (d != 0 && d <= width).then(|| persisted + u64::from(d))
            };
            self.each_slot_entry(r, |slot, off| {
                // 書いていない場所 (check の欄が 0) と窓の外の周期の記録は残りを読まない
                if r.as_atomic_u32(off).load(Ordering::Relaxed) & SLOT_CHECK == 0
                    || in_window(r.as_atomic_u32(off + SLOT_ENTRY - 4).load(Ordering::Relaxed)).is_none()
                {
                    return;
                }
                if let Some((epoch, rec)) = Self::words_at::<SLOT_WORDS>(r, off)
                    .and_then(|w| decode_slot(slot, bits, &w))
                    .and_then(|(lo, rec)| in_window(lo).map(|e| (e, rec)))
                {
                    out.push(((epoch, 1, 0, slot), slot, rec));
                    logged.push((slot, rec, epoch));
                }
            });
        }
        out.sort_unstable_by_key(|&(k, _, _)| k);
        (out.into_iter().map(|(_, slot, rec)| (slot, rec)).collect(), logged)
    }

    /// 書き出していない周期の記録があるか (sidecar を書けば周期が進む)。
    pub(crate) fn pending(&self) -> bool {
        if self.region.get().is_none() {
            return false;
        }
        let p = self.persisted.load(Ordering::Relaxed);
        self.half_max.iter().any(|m| m.load(Ordering::Relaxed) > p) || self.header_u64(H_OVERFLOW).load(Ordering::Relaxed) > p
    }

    /// sidecar (`.eidmap` / `eidalias` / `pktombs` / `pkformer`) を書き出す前 (呼び手は書き出しを 1 本に並べる lock を握っている)。
    /// 門を閉じて中の使い回しを待ち、 前の周期の区画が書き出し済みなら周期を進める (その区画を頭から使い直す)。 返すのは、 この後に
    /// 取る sidecar の写しが覆う周期 (書けたら [`Self::end_persist`] に渡す)。 書き出していない記録が無ければ None。
    ///
    /// 進めた時は今の周期まで覆う (門を閉じて待ったので、 今の周期の使い回しの memory の効果は全部見える)。 前の周期の区画に書き出して
    /// いない記録が残っている時 (前の書き出しが失敗した / 開いた直後) は進めず、 前の周期まで覆う。
    ///
    /// 読み直し 2 [B2]: きれいに閉じなかった後に開く道の途中 ([`Self::hold_open`] 〜 [`Self::release_open`]) は None (覆わない)。
    /// 開く道は書き出していない周期の記録の効果を memory に作り直している途中 (記録から戻す道・再生のやり直し・後に回した戻し) で、
    /// その途中の写しが周期を覆うと、 まだ作り直していない記録が 「書き出し済み」 になる: 再生のやり直しが後始末を飛ばし (前の住人の
    /// 削除がどこにも残らない)、 途中の書き出しの後に落ちた次の open も記録から戻さない。 前は再生する TieNamed / TieLeaf が本体に無い
    /// 紐を定義する時の書き出し (`ensure_himo_dynamic_in` → `try_persist_tables`) が周期を進めた。
    pub(crate) fn begin_persist(&self) -> Option<u64> {
        self.region.get()?;
        if self.opening() {
            return None;
        }
        let _closed = self.epoch_gate.close([0]);
        let epoch = self.epoch.load(Ordering::Acquire);
        let persisted = self.persisted.load(Ordering::Relaxed);
        let (cur, other) = ((epoch % 2) as usize, ((epoch + 1) % 2) as usize);
        let overflow = self.header_u64(H_OVERFLOW).load(Ordering::Relaxed);
        let other_pending = self.half_max[other].load(Ordering::Relaxed) > persisted;
        if !other_pending && self.half_max[cur].load(Ordering::Relaxed) <= persisted && overflow <= persisted {
            return None;
        }
        if other_pending {
            return Some(epoch - 1);
        }
        self.head.store(0, Ordering::Relaxed);
        self.epoch.store(epoch + 1, Ordering::Release);
        Some(epoch)
    }

    /// sidecar を全部書けた (覆う周期 `covered` = [`Self::begin_persist`] の返り)。 header の書き出した周期を進めたか (呼び手は header
    /// の page を書き出す: 忘れてよい線で外した identity の `.eidmap` が、 その記録の周期より前の header と一緒に届かないように)。
    pub(crate) fn end_persist(&self, covered: u64) -> bool {
        if self.region.get().is_none() || covered <= self.persisted.load(Ordering::Relaxed) {
            return false;
        }
        self.persisted.store(covered, Ordering::Relaxed);
        self.header_u64(H_PERSISTED).fetch_max(covered, Ordering::Relaxed);
        self.region.get().expect("prev.seg").mark_dirty(0, PREV_HEADER);
        true
    }

    /// 使い回しが tomb.seg を 0 にする間持つ (記録を書いた後)。 書き出しが門を閉じていれば開くまで待つ。
    #[inline]
    pub(crate) fn enter(&self, slot: u32) -> crate::publish_gate::Pass<'_> {
        self.gate.enter(0, slot)
    }

    /// 書き出しが tomb.seg を書き出す間閉じる。 返った後は、 門の中で 0 にした tomb.seg の前に書いた記録が全部見える。 印
    /// ([`Self::take_written`]) が立っていれば `prev.seg` をもう一度書き出してから tomb.seg を書き出す。
    pub(crate) fn close(&self) -> crate::publish_gate::Closed<'_> {
        self.gate.close([0])
    }

    /// 前に閉じてから門を通った使い回しが居たか (印を下ろす。 閉じている間に呼ぶ)。
    pub(crate) fn take_written(&self) -> bool {
        self.gate.take_written(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// [R2]: 再生の間の退避表の版数の索引は、 作った時の版数の全部を数え、 退避表を書く道の動き (上げる / 外す) に数を合わせる。
    /// 作る前と捨てた後は動きを無視する (atomic 1 回)。
    #[test]
    fn the_tomb_index_follows_the_moves_while_it_is_held() {
        let p = PrevSlots::off();
        let h = |w: u64| Hlc { wall: w, logical: 0, peer: 1 };
        p.tomb_index_moved(Hlc::ZERO, h(9)); // 作る前: 無視
        assert!(p.tomb_held(h(1), || vec![h(1), h(1), h(2), Hlc::ZERO]));
        assert!(!p.tomb_held(h(9), || unreachable!("作った後は作り直さない")));
        assert!(!p.tomb_held(Hlc::ZERO, || unreachable!()));
        p.tomb_index_moved(h(1), h(3)); // 2 つの identity の 1 つが h(1) → h(3)
        assert!(p.tomb_held(h(1), || unreachable!()), "h(1) を持つ identity がまだ 1 つある");
        assert!(p.tomb_held(h(3), || unreachable!()));
        p.tomb_index_moved(h(1), Hlc::ZERO); // 残りの 1 つを外す (忘れてよい線)
        assert!(!p.tomb_held(h(1), || unreachable!()), "h(1) を持つ identity は無い");
        p.tomb_index_moved(Hlc::ZERO, h(4)); // 新しい identity
        assert!(p.tomb_held(h(4), || unreachable!()));
        p.drop_tomb_index();
        p.tomb_index_moved(Hlc::ZERO, h(5)); // 捨てた後: 無視
        assert!(!p.tomb_held(h(4), || vec![h(5)]), "捨てた後は今の版数で作り直す");
        assert!(p.tomb_held(h(5), || unreachable!()));
    }

    fn region(v: &mut [u64]) -> Region {
        unsafe { Region::new(v.as_mut_ptr() as *mut u8, v.len() * 8) }
    }

    fn no_flush(_: usize, _: usize) -> std::io::Result<()> {
        Ok(())
    }

    /// 場所 `slot` の配列の件の位置 (page のある場所)。
    fn off_of(p: &PrevSlots, slot: u32) -> usize {
        p.slot_at(p.region.get().unwrap(), slot).expect("場所の page がある")
    }

    fn own(slot: u32, g: u32, wall: u64) -> PrevRecord {
        PrevRecord {
            kind: PrevKind::Own,
            gone: (g << 24) | slot,
            peer: 7,
            number: (g << 24) | slot,
            tomb: Hlc { wall, logical: 0, peer: 7 },
        }
    }

    /// #1075 の値段: bridge の宛名の引き (`record_of`) 1 回。 場所 2^20 の 1 万か所に記録がある segment を、 記録のある場所と無い場所で
    /// 引く。 `cargo test --release -p enchudb-engine --lib prev_slots::tests::bench_record_of -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_record_of() {
        const SLOTS: u32 = 1 << 20;
        let mut buf = vec![0u64; segment_len(SLOTS).div_ceil(8)];
        let p = PrevSlots::off();
        p.prepare(region(&mut buf), 24, SLOTS, no_flush).unwrap();
        let slot = |i: u32| i.wrapping_mul(2_654_435_761) % SLOTS;
        for i in 0..10_000 {
            assert!(p.write(slot(i), &own(slot(i), 1, 1)));
        }
        for (name, f) in [("hit", &(|i: u32| slot(i % 10_000)) as &dyn Fn(u32) -> u32), ("miss", &|i: u32| slot(10_000 + i % 100_000))] {
            let n = 4_000_000u32;
            let t = std::time::Instant::now();
            let mut found = 0u32;
            for i in 0..n {
                let s = f(i);
                found += u32::from(std::hint::black_box(p.record_of(s, (1 << 24) | s)).is_some());
            }
            println!("record_of {name}: {:.1} ns ({found} found)", t.elapsed().as_nanos() as f64 / f64::from(n));
        }
    }

    #[test]
    fn a_record_reads_back_and_a_torn_one_does_not() {
        let mut buf = vec![0u64; segment_len(64).div_ceil(8)];
        let p = PrevSlots::off();
        p.prepare(region(&mut buf), 24, 64, no_flush).unwrap();
        assert_eq!(p.read(3), None, "書いていない場所は記録なし");
        let rec = own(3, 2, 1_234);
        assert!(p.write(3, &rec));
        assert_eq!(p.read(3), Some(rec));
        let tr = PrevRecord {
            kind: PrevKind::Translated,
            gone: (1 << 24) | 3,
            peer: 9,
            number: 11,
            tomb: Hlc { wall: 99, logical: 0, peer: 9 },
        };
        assert!(p.write(3, &tr), "上書き");
        assert_eq!(p.read(3), Some(tr));
        assert_eq!(p.unpersisted(), vec![(3, rec), (3, tr)], "log には 2 件とも順に残る");
        // 書きかけ (版数の 1 byte だけ違う) は記録と読まない
        let r = p.region.get().unwrap();
        r.write_at(off_of(&p, 3) + 13, &[0xAA]);
        assert_eq!(p.read(3), None, "check の合わない記録を読んだ");
        r.write_at(log_off(1, 0) + 13, &[0xAA]);
        assert_eq!(p.unpersisted(), vec![(3, tr)], "check の合わない log の件を読んだ");
        assert!(p.write(64, &tr), "範囲の外の場所も log には積む");
        assert_eq!(p.read(64), None);
    }

    /// 読み直し [A1] (#969 / #968 の PR): 記録は周期が書き出し済みかを言う。 配列の件は周期の下位 32 bit を 「書き出した周期より後・
    /// 今の周期以下」 の窓と比べ、 開く時に読んだ log の件 (配列は後の使い回しで上書きされた) は周期で比べる。
    #[test]
    fn a_record_says_whether_its_epoch_was_written_out() {
        let mut buf = vec![0u64; segment_len(64).div_ceil(8)];
        let p = PrevSlots::off();
        p.prepare(region(&mut buf), 24, 64, no_flush).unwrap();
        let (a, b) = (own(3, 1, 10), own(4, 1, 20));
        assert!(p.write(3, &a));
        assert_eq!(p.record_at(3, a.gone), Some((a, false)), "書き出していない周期の記録");
        assert_eq!(p.record_at(3, own(3, 2, 10).gone), None, "前の住人の違う記録");
        let covered = p.begin_persist().expect("書き出していない記録がある");
        assert!(p.write(4, &b), "次の周期の使い回し");
        assert!(p.end_persist(covered));
        assert_eq!(p.record_at(3, a.gone), Some((a, true)), "書き出した周期の記録");
        assert_eq!(p.record_at(4, b.gone), Some((b, false)), "書き出した周期の後の記録");
        // 開く時に読んだ log の件 (場所 5 の配列は後の使い回し d で上書き、 場所 6 は配列に無い)
        let (c, d, e) = (own(5, 1, 30), own(5, 2, 40), own(6, 1, 50));
        assert!(p.write(5, &d));
        p.keep_for_replay(&[(5, c, covered), (6, e, covered + 1)]);
        assert_eq!(p.record_at(5, c.gone), Some((c, true)), "log の書き出した周期の件");
        assert_eq!(p.record_at(6, e.gone), Some((e, false)), "log の書き出していない周期の件");
        assert_eq!(p.record_at(5, d.gone), Some((d, false)), "配列の件が先");
        // 読み直し 2 [B6]: 配列の件の周期の下位 32 bit が書き出した周期より前 (窓 (書き出した周期, 今の周期] との差が折り返す) なら
        // 書き出し済み。 場所 3 の a は周期 1、 2 回書き出して書き出した周期は 2 以上
        let e2 = p.begin_persist().expect("書き出していない記録がある");
        assert!(p.end_persist(e2));
        assert!(p.persisted.load(Ordering::Relaxed) > 1, "前提: 書き出した周期が a の周期より後");
        assert_eq!(p.record_at(3, a.gone), Some((a, true)), "書き出した周期より前の配列の件を書き出していないと読んだ");
        // 読み直し 2 [B7]: 同じ (場所, 前の住人の行) の記録が周期違いで 2 件 (log の書き出した周期の件と書き出していない周期の件) あれば、
        // 1 件でも書き出し済みなら書き出し済み (並べ方によらない)
        let f = own(7, 1, 60);
        let persisted = p.persisted.load(Ordering::Relaxed);
        for logged in [[(7, f, persisted), (7, f, persisted + 1)], [(7, f, persisted + 1), (7, f, persisted)]] {
            p.keep_for_replay(&logged);
            assert_eq!(p.record_at(7, f.gone), Some((f, true)), "書き出した周期の件があるのに書き出していないと読んだ: {logged:?}");
        }
        p.keep_for_replay(&[(7, f, persisted + 1), (7, f, persisted + 2)]);
        assert_eq!(p.record_at(7, f.gone), Some((f, false)), "どの件も書き出していない");
        // 配列の件が書き出していない周期でも、 log に書き出した周期の同じ記録があれば書き出し済み
        assert!(p.write(7, &f));
        p.keep_for_replay(&[(7, f, persisted)]);
        assert_eq!(p.record_at(7, f.gone), Some((f, true)), "log の書き出した周期の件を配列の件が隠した");
    }

    /// 読み直し 2 [B2]: きれいに閉じなかった後に開く道の途中 (`hold_open` 〜 `release_open`) の書き出しは周期を覆わない (書き出した
    /// 周期を進めない = 開く道がまだ作り直していない記録を 「書き出し済み」 にしない)。 放した後は今まで通り覆う。
    #[test]
    fn a_persist_during_the_open_does_not_cover_the_records() {
        let mut buf = vec![0u64; segment_len(16).div_ceil(8)];
        let p = PrevSlots::off();
        p.prepare(region(&mut buf), 24, 16, no_flush).unwrap();
        let a = own(3, 1, 10);
        assert!(p.write(3, &a));
        p.hold_open();
        assert!(p.opening());
        assert_eq!(p.begin_persist(), None, "開く道の途中の書き出しが周期を覆った");
        assert_eq!(p.record_at(3, a.gone), Some((a, false)));
        assert_eq!(p.unpersisted(), vec![(3, a)]);
        p.release_open();
        assert!(!p.opening());
        let e = p.begin_persist().expect("放した後は覆う");
        assert!(p.end_persist(e));
        assert_eq!(p.record_at(3, a.gone), Some((a, true)));
    }

    /// 配列の 1 件 (32 B) は行の番号を世代だけで持ち、 場所は並びの位置: 世代と場所の bit が変わっても読み戻せる。 check は場所も
    /// 覆う (別の場所の位置に写した件を読まない)。 どの語の書き換えも記録と読まない (log の件も)。
    #[test]
    fn an_array_record_keeps_the_generation_and_any_changed_word_is_rejected() {
        for bits in [24u32, 26] {
            let mut buf = vec![0u64; segment_len(64).div_ceil(8)];
            let p = PrevSlots::off();
            p.prepare(region(&mut buf), bits, 64, no_flush).unwrap();
            let top = (1u32 << (32 - bits)) - 1;
            let tr = PrevRecord {
                kind: PrevKind::Translated,
                gone: (top << bits) | 5,
                peer: 9,
                number: u32::MAX - 1,
                tomb: Hlc { wall: u64::MAX - 7, logical: 3, peer: 9 },
            };
            assert!(p.write(5, &tr));
            assert_eq!(p.read(5), Some(tr), "場所の bit {bits}");
            let r = p.region.get().unwrap();
            // 別の場所の位置に写した件
            let entry = r.read_atomic(off_of(&p, 5), SLOT_ENTRY);
            r.write_at(off_of(&p, 6), &entry);
            assert_eq!(p.read(6), None, "別の場所に写した件を読んだ");
            // 語ごとに 1 bit 変えた件
            for i in 0..SLOT_WORDS {
                let w = r.as_atomic_u32(off_of(&p, 5) + 4 * i);
                let old = w.load(Ordering::Relaxed);
                w.store(old ^ (1 << 7), Ordering::Relaxed);
                assert_eq!(p.read(5), None, "配列の語 {i} を変えた件を読んだ");
                w.store(old, Ordering::Relaxed);
            }
            assert_eq!(p.read(5), Some(tr));
            for i in 0..WORDS {
                let w = r.as_atomic_u32(log_off(1, 0) + 4 * i);
                let old = w.load(Ordering::Relaxed);
                w.store(old ^ (1 << 7), Ordering::Relaxed);
                assert_eq!(p.unpersisted(), vec![], "log の語 {i} を変えた件を読んだ");
                w.store(old, Ordering::Relaxed);
            }
            assert_eq!(p.unpersisted(), vec![(5, tr)]);
        }
    }

    #[test]
    fn attach_starts_over_a_segment_without_the_header_only_when_writable() {
        let mut buf = vec![0u64; segment_len(8).div_ceil(8)];
        let p = PrevSlots::off();
        assert_eq!(p.attach(region(&mut buf), false, 24, 8, no_flush), None, "readonly で header の無い segment を使った");
        assert!(!p.active());
        let q = PrevSlots::off();
        assert_eq!(q.attach(region(&mut buf), true, 24, 8, no_flush), Some(true));
        let rec = PrevRecord { kind: PrevKind::Translated, gone: 1, peer: 2, number: 5, tomb: Hlc { wall: 1, logical: 0, peer: 2 } };
        assert!(q.write(1, &rec));
        // もう一度開く (header がある) と記録が読める
        let again = PrevSlots::off();
        assert_eq!(again.attach(region(&mut buf), false, 24, 8, no_flush), Some(false));
        assert_eq!(again.read(1), Some(rec));
        assert_eq!(again.unpersisted(), vec![(1, rec)]);
    }

    /// 周期: sidecar を書けた周期の記録は開く時に戻さない。 前の周期の区画は、 その周期を書き出した後にだけ頭から使い直す。 書けな
    /// かった周期の記録は残る。 開き直すと周期は記録の最大の次から、 今の区画は書いた所の後ろから積む。
    #[test]
    fn only_records_after_the_persisted_epoch_come_back() {
        let mut buf = vec![0u64; segment_len(16).div_ceil(8)];
        let p = PrevSlots::off();
        p.prepare(region(&mut buf), 24, 16, no_flush).unwrap();
        assert_eq!(p.begin_persist(), None, "記録が無ければ覆う物は無い");
        let (a, b, c, d) = (own(1, 1, 10), own(1, 2, 20), own(2, 1, 30), own(3, 1, 40));
        assert!(p.write(1, &a)); // 周期 1
        let e1 = p.begin_persist().unwrap();
        assert_eq!(e1, 1, "周期 1 を覆って 2 に進む");
        assert!(p.write(1, &b)); // 周期 2
        assert!(p.end_persist(e1));
        assert_eq!(p.unpersisted(), vec![(1, b)], "書き出した周期 1 の記録を戻す");
        // 周期 2 の sidecar は書けなかった (end_persist を呼ばない)。 次の書き出しは区画 1 (周期 1、 書き出し済み) を使い直して 3 に進む
        assert_eq!(p.begin_persist(), Some(2));
        assert!(p.write(2, &c)); // 周期 3 (区画 1 を頭から)
        // 周期 3 も書けない。 次は区画 0 (周期 2、 書き出していない) を使い直せない = 進めず、 周期 2 まで覆う
        assert_eq!(p.begin_persist(), Some(2));
        assert!(p.write(3, &d)); // 周期 3 のまま
        assert_eq!(p.unpersisted(), vec![(1, b), (2, c), (3, d)]);
        // 開き直す: 周期は記録の最大 (3) の次 = 4 (区画 0)。 区画 0 の書き出していない周期 2 の記録の後ろから積む
        let again = PrevSlots::off();
        assert_eq!(again.attach(region(&mut buf), true, 24, 16, no_flush), Some(false));
        assert_eq!(again.unpersisted(), vec![(1, b), (2, c), (3, d)]);
        let e = own(4, 1, 50);
        assert!(again.write(4, &e));
        assert_eq!(again.unpersisted(), vec![(1, b), (2, c), (3, d), (4, e)], "開いた後に積んで前の記録を消した");
        // 区画 1 (周期 3) が書き出されるまで進めない
        assert_eq!(again.begin_persist(), Some(3));
        assert!(again.end_persist(3));
        assert_eq!(again.unpersisted(), vec![(4, e)]);
        assert_eq!(again.begin_persist(), Some(4), "区画 1 は書き出し済み = 進む");
        assert!(again.end_persist(4));
        assert_eq!(again.unpersisted(), vec![]);
    }

    /// review946c [B]: 区画の途中に一度も書いていない件 (並んだ書き手が位置を取ってまだ書いていない / commit を伸ばせなかった位置) が
    /// あっても、 その後ろの記録を戻し、 開き直した後は後ろの記録の後から積む (穴で止まって後ろを上書きしない)。
    #[test]
    fn a_hole_in_the_log_does_not_hide_the_records_behind_it() {
        let mut buf = vec![0u64; segment_len(16).div_ceil(8)];
        let p = PrevSlots::off();
        p.prepare(region(&mut buf), 24, 16, no_flush).unwrap();
        let recs: Vec<PrevRecord> = (0..4).map(|s| own(s, 1, u64::from(s) + 10)).collect();
        for (s, r) in recs.iter().enumerate() {
            assert!(p.write(s as u32, r));
        }
        // 件 1 を一度も書いていない件にする (周期 1 = 区画 1)
        let r = p.region.get().unwrap();
        r.fill_at(log_off(1, 1), ENTRY, 0);
        let mut want: Vec<(u32, PrevRecord)> = [0usize, 2, 3].iter().map(|&s| (s as u32, recs[s])).collect();
        assert_eq!(p.unpersisted(), want, "穴の後ろの記録を戻さない");
        // 周期 2 (区画 0) に 1 件積んで、 書き出す前に開き直す: 周期 3 = 区画 1 (穴のある区画) の続きから積む
        assert_eq!(p.begin_persist(), Some(1));
        let x = own(8, 1, 80);
        assert!(p.write(8, &x));
        want.push((8, x));
        let again = PrevSlots::off();
        assert_eq!(again.attach(region(&mut buf), true, 24, 16, no_flush), Some(false));
        assert_eq!(again.unpersisted(), want);
        assert_eq!(again.head.load(Ordering::Relaxed), 4, "開き直した後に積む位置が穴の後ろの記録より前");
        for s in [5u32, 6] {
            let e = own(s, 1, u64::from(s) * 10);
            assert!(again.write(s, &e));
            want.push((s, e));
        }
        assert_eq!(again.unpersisted(), want, "開き直した後に穴の後ろの記録の上に積んだ");
    }

    /// review946c [F]: 周期は u64 (u32 の下位 bit が一周しても記録を戻す)。 前は `epoch + 1` が u32 であふれた (debug は panic、
    /// release は 0 に戻り、 書き出した周期との比べが全部偽 = 記録を戻さなくなった)。 配列は周期の下位 32 bit だけ持つので、 開く時に
    /// 配列をなめる窓 (書き出した周期, 一杯だった周期] は差で比べる: 一周をまたぐ窓の件を取り、 窓の外の古い件は取らない。
    #[test]
    fn epochs_past_u32_still_come_back() {
        let n = LOG_ENTRIES + 2;
        let mut buf = vec![0u64; segment_len(n + 8).div_ceil(8)];
        let p = PrevSlots::off();
        p.prepare(region(&mut buf), 24, n + 8, no_flush).unwrap();
        // 古い件: 周期 1 の配列の記録 (書き出し済み)
        let old = own(n + 1, 1, 5);
        assert!(p.write(n + 1, &old));
        assert_eq!(p.begin_persist(), Some(1));
        assert!(p.end_persist(1));
        // 周期を u32::MAX - 1 まで進めた像
        let top = u64::from(u32::MAX) - 1;
        p.epoch.store(top, Ordering::Relaxed);
        assert!(p.write(1, &own(1, 1, 10))); // 周期 u32::MAX - 1
        assert_eq!(p.begin_persist(), Some(top));
        assert!(p.end_persist(top));
        assert!(p.write(2, &own(2, 1, 20))); // 周期 u32::MAX
        assert_eq!(p.begin_persist(), Some(top + 1), "周期を 2^32 へ");
        assert!(p.end_persist(top + 1));
        // 周期 2^32 (下位 32 bit は 0 = 書き出した周期の下位 bit より小さい) の区画を一杯にして配列にだけ書く
        for s in 0..n {
            assert!(p.write(s, &own(s, 2, u64::from(s) + 100)));
        }
        assert_eq!(p.log_full(), 2, "前提: 区画が一杯で配列にだけ書いた");
        let check = |q: &PrevSlots| {
            let back = q.unpersisted();
            assert_eq!(back.len(), (LOG_ENTRIES + n) as usize, "u32 の一周をまたいだ周期の記録 (log の全部 + 配列の全部)");
            assert!(back.contains(&(n - 1, own(n - 1, 2, u64::from(n) + 99))), "一周をまたいだ周期の配列の記録を戻さない");
            assert!(!back.contains(&(n + 1, old)), "窓の外の古い配列の記録を戻した");
        };
        check(&p);
        let again = PrevSlots::off();
        assert_eq!(again.attach(region(&mut buf), true, 24, n + 8, no_flush), Some(false));
        check(&again);
        assert_eq!(again.epoch.load(Ordering::Relaxed), (1 << 32) + 1, "開き直した周期");
        let e = again.begin_persist().unwrap();
        assert!(again.end_persist(e));
        assert_eq!(again.unpersisted(), vec![], "書き出した後に戻した");
    }

    /// review946c [I]: 0 から始める時は、 0 に戻した中身を書き出してから header を書く (前の形の件が新しい header の下で残らない)。
    #[test]
    fn starting_over_writes_out_the_cleared_content_before_the_header() {
        let mut buf = vec![0u64; segment_len(8).div_ceil(8)];
        {
            let p = PrevSlots::off();
            p.prepare(region(&mut buf), 24, 8, no_flush).unwrap();
            assert!(p.write(3, &own(3, 1, 7)));
        }
        // 前の形の header (`PRV2`、 件の形が違う) と前の件
        let r = region(&mut buf);
        r.write_atomic(0, b"PRV2");
        let base = buf.as_ptr() as usize;
        let len = buf.len() * 8;
        let flushed = std::cell::Cell::new(0usize);
        let flush = |off: usize, n: usize| {
            // SAFETY: buf は生きている (この test の中)
            let bytes = unsafe { std::slice::from_raw_parts(base as *const u8, len) };
            assert_eq!(off, 0);
            assert!(bytes[..4] != MAGIC[..], "header を書いてから中身を書き出した");
            assert!(bytes[..n].iter().all(|&b| b == 0), "0 に戻す前に書き出した");
            flushed.set(n);
            Ok(())
        };
        let q = PrevSlots::off();
        assert_eq!(q.attach(r, true, 24, 8, flush), Some(true));
        assert!(flushed.get() > log_off(1, 0), "前提: 前の件の所まで書き出した");
        assert_eq!(q.unpersisted(), vec![], "前の形の件を読んだ");
        assert_eq!(q.read(3), None);
    }

    /// 前の形 `PRV4` の像 (場所の並びの配列、 `slots` 場所): header だけ置いて前の形のまま開き、 前の形の書き手 (場所の並びに書く)
    /// で記録を書く。 場所 3 (周期 1、 書き出す) と、 場所 5 と遠い場所 (周期 2、 書き出していない)。 (像, 書き出していない記録,
    /// 遠い場所)。
    fn prv4_image(slots: u32) -> (Vec<u64>, Vec<(u32, PrevRecord)>, u32) {
        let mut buf = vec![0u64; segment_len(slots).div_ceil(8)];
        let far = slots - 2;
        let r = region(&mut buf);
        r.write_atomic(0, &MAGIC_PRV4);
        r.as_atomic_u32(H_BITS).store(24, Ordering::Relaxed);
        let p = PrevSlots::off();
        assert_eq!(p.attach(r, true, 24, slots, no_flush), Some(false));
        assert!(p.is_legacy(), "前提: 前の形のまま開いた");
        assert!(p.write(3, &own(3, 1, 7))); // 周期 1 (書き出す)
        let e = p.begin_persist().unwrap();
        assert!(p.end_persist(e));
        assert!(p.write(5, &own(5, 1, 9))); // 周期 2 (書き出していない = 落ちた像で戻す)
        assert!(p.write(far, &own(far, 2, 11)));
        let want = p.unpersisted();
        assert_eq!(want, vec![(5, own(5, 1, 9)), (far, own(far, 2, 11))]);
        // 前の形の配列は場所の並び
        assert_eq!(p.slot_at(p.region.get().unwrap(), far), Some(legacy_off(far)));
        (buf, want, far)
    }

    /// #1075: 前の形 `PRV4` は、 上げられなかった書ける open と readonly の open が前の形のまま使う (記録を落とさない)。
    #[test]
    fn a_prv4_segment_is_used_in_its_form_until_it_is_upgraded() {
        let (mut buf, want, far) = prv4_image(4096);
        for writable in [false, true] {
            let q = PrevSlots::off();
            assert_eq!(q.attach(region(&mut buf), writable, 24, 4096, no_flush), Some(false), "writable {writable}");
            assert!(q.is_legacy());
            assert_eq!(q.unpersisted(), want);
            assert_eq!(q.read(3), Some(own(3, 1, 7)));
            assert_eq!(q.read(far), Some(own(far, 2, 11)));
            assert_eq!(q.epoch.load(Ordering::Relaxed), 3);
        }
        // 場所の bit が違う `PRV4` は readonly なら使わない、 書けるなら 0 から始める (`PRV5`)
        assert_eq!(PrevSlots::off().attach(region(&mut buf), false, 20, 4096, no_flush), None);
        let other = PrevSlots::off();
        assert_eq!(other.attach(region(&mut buf), true, 20, 4096, no_flush), Some(true));
        assert!(!other.is_legacy());
        assert_eq!(other.unpersisted(), vec![]);
        assert_eq!(other.read(3), None);
    }

    /// review946d [N3]: 前の形 `PRV3` (周期 u32) の file は、 書ける open が header を `PRV4` の形に写して記録ごと使う (件の形は `PRV4`
    /// と bit まで同じ。 #1075: `PRV5` へは file ごと写して上げる [`upgrade_file`] が先に上げる。 ここに来るのは上げられなかった時)。
    /// 場所の bit が違う `PRV3` と readonly は今まで通り (0 から始める / 使わない)。
    #[test]
    fn a_prv3_file_keeps_its_records() {
        let (mut buf, want, _) = prv4_image(64);
        // header を `PRV3` の形に書き直す (4 = 書き出した周期 u32、 8 = 一杯だった周期 u32、 12 = 場所の bit)
        let to_prv3 = |buf: &mut [u64], bits: u32| {
            let r = region(buf);
            let persisted = r.as_atomic_u64(H_PERSISTED).load(Ordering::Relaxed);
            let overflow = r.as_atomic_u64(H_OVERFLOW).load(Ordering::Relaxed);
            r.as_atomic_u64(H_OVERFLOW).store(0, Ordering::Relaxed);
            r.as_atomic_u32(PRV3_PERSISTED).store(persisted as u32, Ordering::Relaxed);
            r.as_atomic_u32(PRV3_OVERFLOW).store(overflow as u32, Ordering::Relaxed);
            r.as_atomic_u32(PRV3_BITS).store(bits, Ordering::Relaxed);
            r.write_atomic(0, &MAGIC_PRV3);
        };
        let saved = buf.clone();
        to_prv3(&mut buf, 24);
        assert_eq!(PrevSlots::off().attach(region(&mut buf), false, 24, 64, no_flush), None, "readonly で `PRV3` を使った");
        let q = PrevSlots::off();
        assert_eq!(q.attach(region(&mut buf), true, 24, 64, no_flush), Some(true), "写した header を書き出させない");
        assert!(q.is_legacy());
        assert_eq!(q.unpersisted(), want, "`PRV3` の書き出していない記録を落とした");
        assert_eq!(q.read(3), Some(own(3, 1, 7)), "`PRV3` の配列の記録を落とした");
        assert_eq!(q.epoch.load(Ordering::Relaxed), 3, "写した後の周期");
        assert_eq!(buf, saved, "写した header が `PRV4` の header と違う");
        // 開き直しても同じ (`PRV4` として開く)
        let again = PrevSlots::off();
        assert_eq!(again.attach(region(&mut buf), true, 24, 64, no_flush), Some(false));
        assert_eq!(again.unpersisted(), want);
        // 場所の bit が違う `PRV3` は 0 から始める
        to_prv3(&mut buf, 20);
        let other = PrevSlots::off();
        assert_eq!(other.attach(region(&mut buf), true, 24, 64, no_flush), Some(true));
        assert_eq!(other.unpersisted(), vec![], "場所の bit が違う `PRV3` の記録を読んだ");
        assert_eq!(other.read(3), None);
    }

    #[cfg(unix)]
    fn scratch(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("enchu_prevslots_{}_{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// file `path` を `slots` 場所の予約の大きさの buffer に読む (残りは 0)。
    #[cfg(unix)]
    fn load(path: &std::path::Path, slots: u32) -> Vec<u64> {
        let bytes = std::fs::read(path).unwrap();
        let mut buf = vec![0u64; segment_len(slots).div_ceil(8)];
        region(&mut buf).write_at(0, &bytes);
        buf
    }

    #[cfg(unix)]
    fn bytes_of(buf: &[u64], len: usize) -> Vec<u8> {
        buf.iter().flat_map(|w| w.to_le_bytes()).take(len).collect()
    }

    /// #1075: `PRV4` / `PRV3` の file を `PRV5` に写して上げる: 周期・log・配列の記録 (書き出した / 書き出していない) が同じに読め、
    /// 配列は記録のある場所の page だけになる (遠い場所の記録で file が伸びない)。 写しの途中 (rename の前 / 後) で止まっても、 file は
    /// 前の形か上げた形のどちらかで、 次の open がやり直す / そのまま使う。 場所の bit の違う file と `PRV5` は触らない。
    #[test]
    #[cfg(unix)]
    fn a_previous_form_file_is_upgraded_by_a_copy_and_a_rename() {
        const SLOTS: u32 = 1_000_000;
        let dir = scratch("upgrade");
        let path = dir.join("prev.seg");
        let (buf, want, far) = prv4_image(SLOTS);
        let legacy_len = legacy_off(far) + SLOT_ENTRY;
        let legacy = bytes_of(&buf, legacy_len);
        let check = |path: &std::path::Path| {
            let mut b = load(path, SLOTS);
            let q = PrevSlots::off();
            assert_eq!(q.attach(region(&mut b), true, 24, SLOTS, no_flush), Some(false), "上げた file を `PRV5` として開けない");
            assert!(!q.is_legacy());
            assert_eq!(q.pages(), 4, "記録のある場所の page (場所 3 / 5 の page と遠い場所の page) と、 その目次の page だけ");
            assert_eq!(q.unpersisted(), want, "書き出していない記録が変わった");
            assert_eq!(q.read(3), Some(own(3, 1, 7)), "書き出した周期の配列の記録を落とした");
            assert_eq!(q.read(5), Some(own(5, 1, 9)));
            assert_eq!(q.read(far), Some(own(far, 2, 11)));
            assert_eq!(q.read(4), None);
            assert_eq!(q.read(far - PAGE_SLOTS), None);
            assert_eq!(q.epoch.load(Ordering::Relaxed), 3, "周期が変わった");
            assert_eq!(q.persisted.load(Ordering::Relaxed), 1, "書き出した周期が変わった");
        };
        let replaced = std::cell::Cell::new(0);
        let before = || {
            replaced.set(replaced.get() + 1);
            Ok(())
        };
        // rename の前で止まる: 前の形のまま、 横の写しだけ残る。 次の open が消して上げ直す
        std::fs::write(&path, &legacy).unwrap();
        UPGRADE_STOP.with(|s| s.set(Some(1)));
        assert!(upgrade_file(&path, 24, SLOTS, before).is_err());
        UPGRADE_STOP.with(|s| s.set(None));
        assert_eq!(std::fs::read(&path).unwrap(), legacy, "rename の前に止まったのに前の形の file が変わった");
        assert!(path.with_extension("seg.up").exists(), "前提: 横の写しが残る");
        assert_eq!(replaced.get(), 0, "rename の前に manifest を下げた");
        assert!(upgrade_file(&path, 24, SLOTS, before).unwrap());
        assert_eq!(replaced.get(), 1, "rename の前に manifest を下げていない");
        assert!(!path.with_extension("seg.up").exists(), "横の写しが残った");
        check(&path);
        let len = std::fs::metadata(&path).unwrap().len() as usize;
        assert_eq!(len, data_off(SLOTS) + 4 * PAGE, "上げた file の長さ");
        assert!(len < legacy_len, "前提: 遠い場所の記録で伸びた前の形より短い");
        assert!(!upgrade_file(&path, 24, SLOTS, before).unwrap(), "`PRV5` をもう一度上げた");
        // rename の後で止まる: 上げた形 (次の open はそのまま使う)
        std::fs::write(&path, &legacy).unwrap();
        UPGRADE_STOP.with(|s| s.set(Some(2)));
        assert!(upgrade_file(&path, 24, SLOTS, || Ok(())).is_err());
        UPGRADE_STOP.with(|s| s.set(None));
        assert!(!upgrade_file(&path, 24, SLOTS, || Ok(())).unwrap());
        check(&path);
        // 2 回目の review [3]: rename の後の dir の fsync が失敗しても、 file はもう上げた形。 「上げられなかった (前の形のまま)」 と
        // 返さない (呼び手はそれを前の形のままと警告する)
        std::fs::write(&path, &legacy).unwrap();
        UPGRADE_STOP.with(|s| s.set(Some(3)));
        let up = upgrade_file(&path, 24, SLOTS, || Ok(()));
        UPGRADE_STOP.with(|s| s.set(None));
        assert!(up.expect("rename の後の dir の fsync の失敗を、 上げられなかったと返した"), "上げたと返さない");
        assert!(!upgrade_file(&path, 24, SLOTS, || Ok(())).unwrap(), "前提: 上げた形");
        check(&path);
        // `PRV3` も上げる
        let mut b3 = buf.clone();
        {
            let r = region(&mut b3);
            let (persisted, overflow) = (1u32, 0u32);
            r.as_atomic_u64(H_PERSISTED).store(0, Ordering::Relaxed);
            r.as_atomic_u32(PRV3_PERSISTED).store(persisted, Ordering::Relaxed);
            r.as_atomic_u32(PRV3_OVERFLOW).store(overflow, Ordering::Relaxed);
            r.as_atomic_u32(PRV3_BITS).store(24, Ordering::Relaxed);
            r.write_atomic(0, &MAGIC_PRV3);
        }
        std::fs::write(&path, bytes_of(&b3, legacy_len)).unwrap();
        assert!(upgrade_file(&path, 24, SLOTS, || Ok(())).unwrap());
        check(&path);
        // 場所の bit の違う file は触らない (開く時に 0 から始める)
        std::fs::write(&path, &legacy).unwrap();
        assert!(!upgrade_file(&path, 20, SLOTS, || panic!("上げない file で manifest を下げた")).unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), legacy);
        // manifest を下げられなければ置き換えない (review [8]: 横の写しはその場で消す)
        assert!(upgrade_file(&path, 24, SLOTS, || Err(std::io::Error::other("下げられない"))).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), legacy, "manifest を下げられないのに置き換えた");
        assert!(!path.with_extension("seg.up").exists(), "置き換えなかった横の写しが残った");
        // 写しを書く途中の失敗も、 横の写しを消して返る
        UPGRADE_STOP.with(|s| s.set(Some(0)));
        let failed = upgrade_file(&path, 24, SLOTS, || panic!("写しを書けないのに manifest を下げた"));
        UPGRADE_STOP.with(|s| s.set(None));
        assert!(failed.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), legacy);
        assert!(!path.with_extension("seg.up").exists(), "書けなかった横の写しが残った");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// review [6]: 上げる時の memory は記録と page の数によらない (前は読める件の全部と page の全部を memory に組んでから書いた)。
    /// 2048 個の page (8 MiB) に 1 件ずつ記録のある `PRV4` を上げて、 数えた thread の heap の最大と 1 回の確保の最大を見る。
    #[test]
    #[cfg(unix)]
    fn an_upgrade_does_not_hold_the_pages_in_memory() {
        use std::os::unix::fs::FileExt;
        const BLOCKS: u32 = 2048;
        const SLOTS: u32 = BLOCKS * PAGE_SLOTS;
        let dir = scratch("upgrade_memory");
        let path = dir.join("prev.seg");
        {
            // 前の形の像: header と、 page ごとに 1 件 (場所の並びの位置。 書いた所だけの sparse file)
            let f = std::fs::File::create(&path).unwrap();
            let mut h = vec![0u8; PREV_HEADER];
            h[..4].copy_from_slice(&MAGIC_PRV4);
            h[H_BITS..H_BITS + 4].copy_from_slice(&24u32.to_le_bytes());
            f.write_all_at(&h, 0).unwrap();
            for b in 0..BLOCKS {
                let slot = b * PAGE_SLOTS + b % PAGE_SLOTS;
                let w = encode_slot(slot, 24, 1, &own(slot, 1, u64::from(b) + 1));
                let bytes: Vec<u8> = w.iter().flat_map(|x| x.to_le_bytes()).collect();
                f.write_all_at(&bytes, legacy_off(slot) as u64).unwrap();
            }
            f.sync_all().unwrap();
        }
        crate::test_alloc::Counting::start();
        let up = upgrade_file(&path, 24, SLOTS, || Ok(()));
        let counts = crate::test_alloc::Counting::stop();
        assert!(up.unwrap(), "上げない");
        eprintln!("upgrade of {BLOCKS} pages: heap peak {} B, largest {} B", counts.peak, counts.largest);
        assert!(counts.peak < 1 << 20, "上げる時の heap の最大 {} B が page の数に比例した", counts.peak);
        assert!(counts.largest <= READ_CHUNK.max(PAGE_RUN), "1 回の確保 {} B", counts.largest);
        let mut b = load(&path, SLOTS);
        let q = PrevSlots::off();
        assert_eq!(q.attach(region(&mut b), false, 24, SLOTS, no_flush), Some(false));
        assert_eq!(q.pages(), BLOCKS + SLOTS.div_ceil(LEAF_SLOTS), "記録の page と目次の page");
        for blk in [0, 1, 1023, 1024, BLOCKS - 1] {
            let slot = blk * PAGE_SLOTS + blk % PAGE_SLOTS;
            assert_eq!(q.read(slot), Some(own(slot, 1, u64::from(blk) + 1)), "場所 {slot} の記録");
            assert_eq!(q.read(slot ^ 1), None);
        }
        drop(q);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// review [3]: Windows の形 (`PRV4` を作る) は予約を 0.38.x と同じ長さに置く (Windows は予約の長さの file を全部 map するので、
    /// 長くすると 0.38.x が `prev.seg` を開けない)。 予約の最後の場所まで記録を書けて、 開き直しても `PRV4` のまま読む。
    #[test]
    fn the_windows_form_keeps_the_reservation_of_0_38() {
        for e in [1u32, 64, 10_000, 100_000, 1 << 20, 1 << 28] {
            assert_eq!(segment_len_in(e, false), ARRAY_OFF + SLOT_ENTRY * e as usize, "0.38.x の予約と違う (e = {e})");
            assert!(segment_len_in(e, true) >= segment_len_in(e, false), "`PRV5` の予約に `PRV4` が収まらない (e = {e})");
        }
        assert_eq!(segment_len(10_000), segment_len_in(10_000, !cfg!(windows)));
        const SLOTS: u32 = 10_000;
        let mut buf = vec![0u64; segment_len_in(SLOTS, false).div_ceil(8)];
        let p = PrevSlots::off();
        p.prepare_as(region(&mut buf), 24, SLOTS, no_flush, false).unwrap();
        assert!(p.is_legacy(), "Windows の形で `PRV5` を作った");
        assert_eq!(region(&mut buf).read_atomic(0, 4), MAGIC_PRV4.to_vec());
        for s in [0, 3, SLOTS - 1] {
            assert!(p.write(s, &own(s, 1, u64::from(s) + 1)), "予約の中の場所 {s} に書けない");
        }
        let q = PrevSlots::off();
        assert_eq!(q.attach(region(&mut buf), true, 24, SLOTS, no_flush), Some(false));
        assert!(q.is_legacy());
        assert_eq!(q.read(SLOTS - 1), Some(own(SLOTS - 1, 1, u64::from(SLOTS))));
        assert_eq!(q.read(3), Some(own(3, 1, 4)));
    }

    /// review [3]: `PRV5` の file は、 page の数が 0.38.x の予約に収まる間は 0.38.x の予約で開ける長さに留まる (page を足す時の
    /// 先回りの commit は 0.38.x の予約を越えない)。 越えるのは page がそれ以上要る時 (予約のほぼ全部の場所に page を足した時) だけ。
    #[test]
    #[cfg(unix)]
    fn a_prv5_file_stays_openable_with_the_reservation_of_0_38() {
        const SLOTS: u32 = 10_000;
        let dir = scratch("old_reserve");
        let path = dir.join("prev.seg");
        let seg = std::sync::Arc::new(crate::segment_map::SegmentMap::create(&path, segment_len_in(SLOTS, true), 4096).unwrap());
        let p = PrevSlots::off();
        p.prepare_as(unsafe { Region::from_segment(seg.clone(), seg.reserved()) }, 24, SLOTS, |o, l| seg.flush_aligned(o, l), true)
            .unwrap();
        // 0.38.x の予約に収まる page の数 (目次の page 1 つと記録の page)
        let fit = ((old_reserve(SLOTS) - data_off(SLOTS)) / PAGE) as u32;
        assert!(fit < max_pages(SLOTS) as u32, "前提: 全部の page は 0.38.x の予約に収まらない");
        let opens_in_0_38 = || {
            seg.flush_all().unwrap();
            crate::segment_map::SegmentMap::open(&path, segment_len_in(SLOTS, false), true).is_ok()
        };
        for b in 0..fit - 1 {
            assert!(p.write(b * PAGE_SLOTS, &own(b * PAGE_SLOTS, 1, 5)));
            assert!(opens_in_0_38(), "page {} で 0.38.x の予約より長くなった", p.pages());
        }
        assert_eq!(p.pages(), fit);
        assert!(p.write((fit - 1) * PAGE_SLOTS, &own((fit - 1) * PAGE_SLOTS, 1, 6)));
        assert!(!opens_in_0_38(), "前提: page がそれ以上要る時は越える");
        drop(p);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 2 回目の review [2]: 上げられずに前の形 (`PRV4`) のまま使う open も、 Unix の予約 (`PRV5` の長さ、 0.38.x より長い) の中で
    /// 伸ばす先回りを 0.38.x の予約で止める (歩幅で伸ばすと越え、 0.38.x がその file を開けない)。
    #[test]
    #[cfg(unix)]
    fn a_prv4_file_kept_in_the_previous_form_stays_openable_with_the_reservation_of_0_38() {
        const SLOTS: u32 = 10_000;
        let dir = scratch("legacy_reserve");
        let path = dir.join("prev.seg");
        {
            // 0.38.x の作った `PRV4` (予約は 0.38.x の長さ)
            let seg =
                std::sync::Arc::new(crate::segment_map::SegmentMap::create(&path, segment_len_in(SLOTS, false), 4096).unwrap());
            let p = PrevSlots::off();
            let r = unsafe { Region::from_segment(seg.clone(), seg.reserved()) };
            p.prepare_as(r, 24, SLOTS, |o, l| seg.flush_aligned(o, l), false).unwrap();
            assert!(p.write(3, &own(3, 1, 5)));
            seg.flush_all().unwrap();
        }
        // この版の Unix の開き方 (予約は `PRV5` の長さ)。 上げずに前の形のまま使う
        let seg = std::sync::Arc::new(crate::segment_map::SegmentMap::open(&path, segment_len_in(SLOTS, true), false).unwrap());
        let q = PrevSlots::off();
        let r = unsafe { Region::from_segment(seg.clone(), seg.reserved()) };
        assert_eq!(q.attach(r, true, 24, SLOTS, |o, l| seg.flush_aligned(o, l)), Some(false));
        assert!(q.is_legacy(), "前提: 前の形のまま使う");
        for s in [100, 5_000, SLOTS - 1] {
            assert!(q.write(s, &own(s, 2, u64::from(s))));
            seg.flush_all().unwrap();
            let len = std::fs::metadata(&path).unwrap().len() as usize;
            assert!(len <= old_reserve(SLOTS), "場所 {s} を書いて {len} B (0.38.x の予約 {} B を越えた)", old_reserve(SLOTS));
            assert!(
                crate::segment_map::SegmentMap::open(&path, segment_len_in(SLOTS, false), true).is_ok(),
                "場所 {s} を書いた file を 0.38.x の予約で開けない"
            );
        }
        assert_eq!(q.read(3), Some(own(3, 1, 5)));
        assert_eq!(q.read(SLOTS - 1), Some(own(SLOTS - 1, 2, u64::from(SLOTS - 1))));
        drop(q);
        drop(seg);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1075: 記録は使い回した場所の page にだけ書き、 page (と、 その目次の page) は file の後ろへ詰めて足す (場所の最大で伸びない)。
    /// page の無い場所は記録なし。 同じ page の場所は同じ page に。
    #[test]
    fn records_take_a_page_only_where_a_slot_was_reused() {
        const SLOTS: u32 = 10_000_000;
        let mut buf = vec![0u64; segment_len(SLOTS).div_ceil(8)];
        let p = PrevSlots::off();
        p.prepare(region(&mut buf), 24, SLOTS, no_flush).unwrap();
        let far = SLOTS - 1;
        assert_eq!(p.read(far), None);
        assert!(p.write(far, &own(far, 1, 5)));
        assert_eq!(p.pages(), 2, "目次の page と記録の page");
        assert_eq!(
            p.slot_at(p.region.get().unwrap(), far),
            Some(data_off(SLOTS) + PAGE + SLOT_ENTRY * (far % PAGE_SLOTS) as usize),
            "目次の page の次の page"
        );
        assert!(p.write(3, &own(3, 1, 6)));
        assert!(p.write(4, &own(4, 1, 7)));
        assert_eq!(p.pages(), 4, "同じ page の場所に page を足した");
        assert!(p.write(far - 1, &own(far - 1, 1, 8)));
        assert!(p.write(PAGE_SLOTS * 2, &own(PAGE_SLOTS * 2, 1, 9)));
        assert_eq!(p.pages(), 5, "目次の page のある場所に目次の page を足した");
        assert_eq!(p.read(far), Some(own(far, 1, 5)));
        assert_eq!(p.read(3), Some(own(3, 1, 6)));
        assert_eq!(p.read(far - PAGE_SLOTS), None, "page の無い場所を記録と読んだ");
        assert_eq!(p.read(PAGE_SLOTS), None);
        assert_eq!(p.read(5), None);
        assert!(!p.write(SLOTS, &own(SLOTS, 1, 9)) || p.read(SLOTS).is_none(), "予約の外の場所を配列に書いた");
        // 開き直しても同じ
        let again = PrevSlots::off();
        assert_eq!(again.attach(region(&mut buf), true, 24, SLOTS, no_flush), Some(false));
        assert_eq!(again.pages(), 5);
        assert_eq!(again.read(far - 1), Some(own(far - 1, 1, 8)));
        assert_eq!(again.read(4), Some(own(4, 1, 7)));
        // 予約の違う `PRV5` は 0 から始める (page の始まりが違う)
        let other = PrevSlots::off();
        assert_eq!(other.attach(region(&mut buf), true, 24, SLOTS / 2, no_flush), Some(true));
        assert_eq!(other.read(4), None);
    }

    /// #1075: 足す page は 0 にする。 前に落ちた時に page の中身だけ届いて目次と page の数が届かなかった像 (書き出しの順は決まらない)
    /// では、 同じ位置に次の page を足す。 0 にしないと、 前の page の場所の記録が残り、 同じ場所の page なら check も合う (書いて
    /// いない場所の記録を読む)。 disk の上で 0 にするのは `a_stale_page_is_zeroed_on_disk_before_it_is_dealt_again`。
    #[test]
    fn a_new_page_does_not_inherit_a_stale_page_left_behind() {
        let mut buf = vec![0u64; segment_len(1024).div_ceil(8)];
        {
            let p = PrevSlots::off();
            p.prepare(region(&mut buf), 24, 1024, no_flush).unwrap();
            assert!(p.write(130, &own(130, 1, 5)));
            assert!(p.write(131, &own(131, 1, 6)));
            assert_eq!(p.pages(), 2, "目次の page と記録の page");
        }
        // 目次の語と page の数が記録の page の分だけ届かなかった像 (page の中身は残る)
        let r = region(&mut buf);
        let leaf = data_off(1024);
        r.as_atomic_u32(leaf + 4).store(0, Ordering::Relaxed);
        r.as_atomic_u32(H_PAGES).store(1, Ordering::Relaxed);
        let q = PrevSlots::off();
        assert_eq!(q.attach(r, true, 24, 1024, no_flush), Some(false));
        assert_eq!(q.read(131), None, "目次の無い page の記録を読んだ");
        assert!(q.write(130, &own(130, 2, 9)));
        assert_eq!(q.pages(), 2, "前提: 同じ位置に page を足した");
        assert_eq!(q.read(130), Some(own(130, 2, 9)));
        assert_eq!(q.read(131), None, "足した page に前の page の記録が残った");
    }

    /// #1075: 書き出しは印のある page だけ (遠い場所の記録の間の page を msync の範囲に入れない)。 0 の位置に page を足す書き込みは
    /// その場では書き出さない (system call なし)。
    #[test]
    #[cfg(unix)]
    fn only_the_written_pages_are_written_out() {
        const SLOTS: u32 = 1_000_000;
        let dir = scratch("marks");
        let path = dir.join("prev.seg");
        let seg = std::sync::Arc::new(crate::segment_map::SegmentMap::create(&path, segment_len(SLOTS), 4096).unwrap());
        let r = unsafe { Region::from_segment(seg.clone(), seg.reserved()) };
        let p = PrevSlots::off();
        p.prepare(r, 24, SLOTS, |off, len| seg.flush_aligned(off, len)).unwrap();
        seg.flush_dirty().unwrap();
        let _ = crate::segment_map::tests::take_flushed(&path);
        let ps = crate::segment_map::runtime_page_size();
        for (i, slot) in [3u32, SLOTS - 1, 4 * PAGE_SLOTS].into_iter().enumerate() {
            assert!(p.write(slot, &own(slot, 1, 5 + i as u64)));
            assert_eq!(crate::segment_map::tests::take_flushed(&path), vec![], "0 の位置に page を足して書き出した");
            seg.flush_dirty().unwrap();
            let flushed = crate::segment_map::tests::take_flushed(&path);
            let r = p.region.get().unwrap();
            let page = p.slot_at(r, slot).unwrap();
            let leaf = PrevSlots::page_off(r, SLOTS, r.as_atomic_u32(PrevSlots::top_word(slot)).load(Ordering::Relaxed)).unwrap();
            let has = |o: usize| flushed.iter().any(|&(a, n)| a <= o / ps * ps && o < a + n);
            for o in [page, H_PAGES, PrevSlots::leaf_word(leaf, slot)] {
                assert!(has(o), "{o:#x} を書き出していない: {flushed:x?}");
            }
            // 目次の page を足した書き込みは目次の目次も
            assert!(i == 2 || has(PrevSlots::top_word(slot)), "目次の目次を書き出していない: {flushed:x?}");
            let total: usize = flushed.iter().map(|&(_, n)| n).sum();
            assert!(total <= 6 * ps, "書き出した範囲が広い ({total} B): {flushed:x?}");
        }
        assert!(
            std::fs::metadata(&path).unwrap().len() as usize <= data_off(SLOTS) + 5 * PAGE + GROW_AHEAD,
            "file が使った page より伸びた"
        );
        drop(p);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// review [9]: 0 から始めた後の header の書き出し (呼び手が明示で書く) が失敗しても、 header の印は残り、 次の書き出しが書く。
    #[test]
    #[cfg(unix)]
    fn a_header_write_that_failed_after_starting_over_is_sent_again() {
        let dir = scratch("header_again");
        let path = dir.join("prev.seg");
        let seg = std::sync::Arc::new(crate::segment_map::SegmentMap::create(&path, segment_len(1024), 4096).unwrap());
        let p = PrevSlots::off();
        p.prepare(unsafe { Region::from_segment(seg.clone(), seg.reserved()) }, 24, 1024, |o, l| seg.flush_aligned(o, l)).unwrap();
        crate::segment_map::tests::set_flush_hook(&path, || Err(std::io::Error::other("模した失敗")));
        assert!(seg.flush_aligned(0, PREV_HEADER).is_err(), "前提: header の書き出しが失敗した");
        crate::segment_map::tests::clear_flush_hook(&path);
        let _ = crate::segment_map::tests::take_flushed(&path);
        seg.flush_dirty().unwrap();
        let flushed = crate::segment_map::tests::take_flushed(&path);
        assert!(flushed.iter().any(|&(a, _)| a == 0), "header の page を書き出し直さない: {flushed:x?}");
        drop(p);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// review [1]: 前の open が足した page を指す語だけ disk に届き、 page の数 (header) が届かなかった像 (書き出しの順は決まらない)。
    /// 書ける open は、 page の数より後を指す語を 0 に戻してその場で書き出す。 残すと、 この open が同じ番号の page を別の場所に
    /// 足した時に、 残った語がその page を指し直す (前の場所の書き込みが今の場所の記録を上書きする)。
    #[test]
    fn a_word_past_the_page_count_is_dropped_before_its_number_is_dealt_again() {
        const SLOTS: u32 = 1024;
        let (x, y) = (130, 130 + 2 * PAGE_SLOTS); // 別の page の、 page の中の同じ位置
        let image = || {
            let mut buf = vec![0u64; segment_len(SLOTS).div_ceil(8)];
            let p = PrevSlots::off();
            p.prepare(region(&mut buf), 24, SLOTS, no_flush).unwrap();
            assert!(p.write(x, &own(x, 1, 5)));
            assert_eq!(p.pages(), 2, "目次の page (1) と x の page (2)");
            // header の page だけ、 x の page を足す前の像 (page の数 1)。 目次の page の語 (→ 2) は届いた
            region(&mut buf).as_atomic_u32(H_PAGES).store(1, Ordering::Relaxed);
            buf
        };
        let leaf = data_off(SLOTS);
        let mut buf = image();
        let flushed = std::cell::RefCell::new(Vec::new());
        let q = PrevSlots::off();
        let flush = |off: usize, len: usize| {
            flushed.borrow_mut().push((off, len));
            Ok(())
        };
        assert_eq!(q.attach(region(&mut buf), true, 24, SLOTS, flush), Some(false));
        assert_eq!(*flushed.borrow(), vec![(leaf, PAGE)], "0 に戻した語の page を書き出していない");
        assert_eq!(q.read(x), None, "page の数より後の page の記録を読んだ");
        let r = q.region.get().unwrap();
        assert_eq!(r.as_atomic_u32(PrevSlots::leaf_word(leaf, x)).load(Ordering::Relaxed), 0, "語が残った");
        // 同じ番号 (2) の page を y に足し、 x にもう一度書く: x は別の page に (y の記録を上書きしない)
        assert!(q.write(y, &own(y, 2, 7)));
        assert!(q.write(x, &own(x, 2, 9)));
        assert_eq!(q.pages(), 3);
        assert_eq!(q.read(y), Some(own(y, 2, 7)), "前の open の語が y の page を指し直した");
        assert_eq!(q.read(x), Some(own(x, 2, 9)));
        // readonly の open は書かない (page の数より後は読まないだけ)
        let mut ro = image();
        let saved = ro.clone();
        let q = PrevSlots::off();
        assert_eq!(q.attach(region(&mut ro), false, 24, SLOTS, |_, _| panic!("readonly で書き出した")), Some(false));
        assert_eq!(q.read(x), None);
        assert_eq!(ro, saved, "readonly の open が像を書き換えた");
        // 0 に戻した語を書き出せなければ、 この open では page を足さない (記録は log にだけ)
        let mut buf = image();
        let q = PrevSlots::off();
        assert_eq!(q.attach(region(&mut buf), true, 24, SLOTS, |_, _| Err(std::io::Error::other("模した失敗"))), Some(false));
        assert!(q.write(y, &own(y, 2, 7)), "log には書く");
        assert_eq!(q.pages(), 1, "目次の後始末を書き出せないのに page を足した");
        assert_eq!(q.read(y), None);
        assert_eq!(q.unpersisted(), vec![(x, own(x, 1, 5)), (y, own(y, 2, 7))]);
        // 2 回目の review [4]: その open で log の区画が一杯になると、 記録はどこにも書けない。 理由は空き不足と分けて言う
        let mut n = 0u64;
        while q.write(y, &own(y, 3, n)) {
            n += 1;
            assert!(n <= u64::from(LOG_ENTRIES), "log の区画が一杯にならない");
        }
        assert!(q.unrecorded_reason().contains("no page is added"), "空き不足と同じ文: {}", q.unrecorded_reason());
        let fine = PrevSlots::off();
        let mut b = vec![0u64; segment_len(SLOTS).div_ceil(8)];
        fine.prepare(region(&mut b), 24, SLOTS, no_flush).unwrap();
        assert!(!fine.unrecorded_reason().contains("no page is added"), "page を足せる open で page の理由を言った");
    }

    /// review [2]: 足す位置に前の open の page の中身が残る像 (page の中身は届き、 page の数と指す語は届かなかった) で page を足す時は、
    /// 0 に戻してその場で書き出してから足す (指す語と page の数が先に disk へ届いても、 前の中身を記録と読まない)。 書き出せなければ
    /// 足さない。 0 の位置 (穴) は書き出さない。
    #[test]
    #[cfg(unix)]
    fn a_stale_page_is_zeroed_on_disk_before_it_is_dealt_again() {
        const SLOTS: u32 = 1024;
        let dir = scratch("stale");
        let path = dir.join("prev.seg");
        let len = segment_len(SLOTS);
        let page2 = data_off(SLOTS) + PAGE;
        let image = || {
            let _ = std::fs::remove_file(&path);
            let seg = std::sync::Arc::new(crate::segment_map::SegmentMap::create(&path, len, 4096).unwrap());
            let p = PrevSlots::off();
            p.prepare(unsafe { Region::from_segment(seg.clone(), seg.reserved()) }, 24, SLOTS, |o, l| seg.flush_aligned(o, l))
                .unwrap();
            assert!(p.write(130, &own(130, 1, 5)));
            assert!(p.write(131, &own(131, 1, 6)));
            assert_eq!(p.slot_at(p.region.get().unwrap(), 130), Some(page2 + 2 * SLOT_ENTRY), "前提: 場所 130 の page は 2");
            // 目次の語と page の数だけ届かなかった像 (page 2 の中身は disk にある)
            let r = p.region.get().unwrap();
            r.as_atomic_u32(PrevSlots::leaf_word(data_off(SLOTS), 130)).store(0, Ordering::Relaxed);
            r.as_atomic_u32(H_PAGES).store(1, Ordering::Relaxed);
            seg.flush_all().unwrap();
        };
        let open = || {
            let seg = std::sync::Arc::new(crate::segment_map::SegmentMap::open(&path, len, false).unwrap());
            let q = PrevSlots::off();
            let r = unsafe { Region::from_segment(seg.clone(), seg.reserved()) };
            assert_eq!(q.attach(r, true, 24, SLOTS, |o, l| seg.flush_aligned(o, l)), Some(false));
            (seg, q)
        };
        let ps = crate::segment_map::runtime_page_size();
        // 書き出せない: 足さない (0 に戻した memory は page cache に残るので、 次は像を作り直す)
        image();
        let (_seg, q) = open();
        let _ = crate::segment_map::tests::take_flushed(&path);
        crate::segment_map::tests::set_flush_hook(&path, || Err(std::io::Error::other("模した失敗")));
        let wrote = q.write(130, &own(130, 2, 9));
        crate::segment_map::tests::clear_flush_hook(&path);
        assert!(wrote, "log には書く");
        assert_eq!(q.pages(), 1, "前の中身を disk で 0 に戻せないのに page を足した");
        assert_eq!(q.read(130), None);
        // 2 回目の review [1]: 同じ open の次の page も足さない (memory はもう 0 なので、 確かめを素通りして disk の前の中身の page を
        // 書き出さずに配る。 落ちた像で page の数・指す語・前の中身が並んで届き、 前の記録を読む)
        let _ = crate::segment_map::tests::take_flushed(&path);
        assert!(q.write(130, &own(130, 2, 10)), "log には書く");
        assert_eq!(q.pages(), 1, "前の中身を disk で 0 に戻せなかった page を、 同じ open で書き出さずに配った");
        assert_eq!(q.read(131), None);
        assert_eq!(crate::segment_map::tests::take_flushed(&path), vec![], "page を足さないのに書き出した");
        drop((_seg, q));
        // 書き出せる: 0 に戻して書き出してから足す
        image();
        let (_seg, q) = open();
        let _ = crate::segment_map::tests::take_flushed(&path);
        assert!(q.write(130, &own(130, 2, 9)));
        assert_eq!(q.pages(), 2, "前提: 同じ位置に page を足した");
        let flushed = crate::segment_map::tests::take_flushed(&path);
        assert!(
            flushed.iter().any(|&(a, n)| a <= page2 / ps * ps && page2 + PAGE <= a + n),
            "前の中身を 0 に戻した page を足す前に書き出していない: {flushed:x?}"
        );
        assert_eq!(q.read(130), Some(own(130, 2, 9)));
        assert_eq!(q.read(131), None, "足した page に前の page の記録が残った");
        // 0 の位置 (穴) に足す時は書き出さない
        assert!(q.write(300, &own(300, 2, 10)));
        assert_eq!(q.pages(), 3);
        assert_eq!(crate::segment_map::tests::take_flushed(&path), vec![], "0 の page を足して書き出した");
        drop((_seg, q));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// log の区画が一杯の周期は配列にだけ書き、 その周期を書き出す前に開くと配列から戻す。
    #[test]
    fn a_full_log_half_falls_back_to_the_array() {
        let n = LOG_ENTRIES + 2;
        let mut buf = vec![0u64; segment_len(n).div_ceil(8)];
        let p = PrevSlots::off();
        p.prepare(region(&mut buf), 24, n, no_flush).unwrap();
        for s in 0..n {
            assert!(p.write(s, &own(s, 1, u64::from(s) + 1)));
        }
        assert_eq!(p.log_full(), 2);
        let back = p.unpersisted();
        assert_eq!(back.len(), (LOG_ENTRIES + n) as usize, "log の全部 + 配列の全部 (戻すのは冪等)");
        assert!(back.contains(&(n - 1, own(n - 1, 1, u64::from(n)))), "一杯の後の記録が戻らない");
        let e = p.begin_persist().unwrap();
        assert!(p.end_persist(e));
        assert_eq!(p.unpersisted(), vec![], "書き出した後に配列をなめた");
    }
}
