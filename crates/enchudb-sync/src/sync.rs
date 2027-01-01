//! Sync — peer 間で WAL レコードを pull して本体に LWW apply する。
//!
//! # 使い方
//!
//! ```
//! use std::sync::Arc;
//! use enchudb_engine::Engine;
//! use enchudb_engine::transport::{InMemoryTransport, Transport};
//! use enchudb_sync::Syncer;
//!
//! let path = format!("/tmp/enchudb-sync-doc-{}.db", std::process::id());
//! let _ = enchudb_engine::db_files::remove_db(&path);
//! // Sync を使う場合は必ず WAL + sync tables 有効な Engine を使う。
//! {
//!     let mut eng_init = Engine::create_standalone(&path).unwrap();
//!     eng_init.enable_sync_tables().unwrap();
//!     eng_init.flush().unwrap();
//! }
//! let eng_a = Engine::open_concurrent_with_oplog(&path, 4 * 1024 * 1024).unwrap();
//!
//! let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
//! let syncer = Syncer::new(eng_a.clone(), transport);
//! let out = syncer.pull_once(2); // 未知の peer から pull、0 件
//! assert_eq!(out.received, 0);
//! # drop(eng_a);
//! # let _ = enchudb_engine::db_files::remove_db(&path);
//! ```
//!
//! # LWW 規則
//!
//! 受信 op を `HlcStore` の既存 HLC と比較して:
//!
//! - `(eid, himo)` ペアの既存 HLC より受信 HLC が**厳密に大きい** → apply
//! - それ以外(等しい、または既存が大きい) → skip
//!
//! Delete は特殊: himo を持たないため per-himo の比較はせず、 **tombstone slot
//! (sentinel himo_id = `u16::MAX`) との LWW** で判定する。 apply されると
//! tombstone HLC が記録され、 行の cell は版数によらず全部消える。
//!
//! **削除優先** (ユーザの決め、 2026-10-21): 消した行 (eid) 宛ての書き込みは、 削除より新しくても捨てる
//! (`Engine::slot_is_dead`。 削除を知らずに書き換えた peer の書き込みで、 消した行が戻らない)。 消した後に新しく足した
//! 行 (新しい eid) は残る。 「新しい Tie の後に古い Delete」 が届いた場合も、 Delete は行ごと消す (前は Delete より新しい
//! 版の cell を残し、 名前の無い塊が残った、 #514 / #547)。
//!
//! 名前で 1 行に束ねた後に削除が届いた時も同じ (#714): 削除より後に作られたデッキを切り離す時、 どの書き込みがどちらの
//! デッキ宛てかは宛名 (record の eid) で決める。 消えたデッキ宛ての書き込み (削除を知らない peer の改名・書き換え) は、
//! 削除より新しくても、 残るデッキには写さない (`Engine::remote_delete_apply`。 削除を先に受けた peer は、 その書き込みを
//! 消えた行宛てとして捨てている)。
//!
//! 作成より先に届いた Delete (まだ写像の無い entity 宛て。 A が作った行を B が消し、 A より先に
//! B から pull した時) も捨てない。 削除版数を覚えておき、 後から作成が届いて slot を払い出す時に
//! 死んだ slot にする (#490、 `Engine::remote_delete_apply_foreign`)。
//!
//! 主キーのある表では、 主キーが同じなら同じ行 (#141 で束ねる)。 削除はその主キーの行を、 どの author のものでも消す:
//! 受け手は主キーのある行を消すとその主キーを覚え、 その削除より前に作られた同じ主キーの行は死なせる。 削除の後に作られた
//! 行 (消したのを見て足し直した行) は生きる (#513、 `Engine::reserve_remote_eid_for_pk` の `created`)。 消える entity を、
//! その削除より後に作られた行に束ねない・畳まない (同じ batch の後ろの Delete も見る)。
//!
//! 主キーは書き換えられる (改名)。 届く順で答えを変えないよう、 受け手は前の名前も覚え (`pk_former.rs`)、 今その名前の
//! 行が無ければ前にその名前だった生きた行に束ねる (前の名前 = 同じ物)。 主キーの Tie を当てて同じ主キーの行が 2 つに
//! なったら 1 つに畳む (`Engine::fold_rows_with_same_pk`)。
//!
//! 消した名前は、 消した行が持った名前の全部 (#551): 削除は今の名前と前の名前を覚え、 消えた行への改名 (書き込みは捨てる) の
//! 名前も覚えて、 その名前を今持つ行のうち削除より前にその名前になった行を一緒に消す (`Engine::name_given_to_dead_row`。 改名を
//! 先に受けた peer では、 改名で畳んでから削除で消している)。 消えた行に別の author のより新しい削除が届いた時も、 その時刻で
//! 同じように消す。

use std::path::{Path, PathBuf};
use std::sync::Arc;

use enchudb_engine::engine::{Engine, PkValue, RemoteApply};
use enchudb_engine::hlc_store::HlcStore;
use enchudb_engine::transport::{Transport, WireRecord};
use enchudb_oplog::oplog::DecodedOp;
use enchudb_oplog::{Hlc, PeerId};

use crate::subscription::{AllRecords, SubscriptionFilter};

pub struct Syncer {
    engine: Arc<Engine>,
    transport: Arc<dyn Transport>,
    /// 各 pull 先 (link) から最後に pull した地点。 #216: relay の stream は
    /// 複数 author の merge で HLC 非単調なので、 cursor は **link × author** の
    /// 2 段 map — author ごとの substream は relay を何 hop 挟んでも単調、 が
    /// この粒度を健全にする不変式。 relay を使わない 1-hop 構成では
    /// `{link: {author=link: hlc}}` の 1 entry で従来と同一挙動。
    /// `cursor_path` が設定されていれば update のたびにディスクに保存し、
    /// `Syncer::new` 時にロードして差分同期を継続する。
    ///
    /// `Arc`: state の配布元 (`refresh_state_providers`) が、 replica の state の `as_of` に読む (#710)。
    last_pulled: Arc<
        std::sync::Mutex<std::collections::HashMap<PeerId, std::collections::HashMap<PeerId, Hlc>>>,
    >,
    /// `last_pulled` の永続化先。 `None` ならメモリのみ。
    cursor_path: std::sync::RwLock<Option<PathBuf>>,
    /// Phase C: true なら署名検証を強制。未署名 or 検証失敗 op は reject。
    require_signature: std::sync::atomic::AtomicBool,
    /// request4: per-peer subscription filter。 default は `AllRecords` (全送り、
    /// 旧 `publish_since` の挙動)。 `set_subscription_filter` で差し替え可。
    subscription_filter: std::sync::RwLock<Arc<dyn SubscriptionFilter>>,
    /// #9 foot-gun ガード: self_peer == 0 で foreign record を apply した事の一度だけ警告。
    warned_unconfigured_peer: std::sync::atomic::AtomicBool,
    /// #216 observability: `pull_once` が `history_truncated` を返した回数。
    /// 「単調増加しているのに bootstrap 成功が無い」= 回復経路が塞がっている
    /// (state provider 不在等) の運用 signal。
    truncated_pulls: std::sync::atomic::AtomicU64,
    /// #783: ホストが、 取り直した state の遅れて載った record のために、 書き手の floor を上げた回数 (観測用)。
    late_state_floors: std::sync::atomic::AtomicU64,
    /// #216: 「truncated なのに transport が state を運べない (fetch_state = None)」
    /// の一度だけ警告 — この構成では truncation が回復経路の無い行き止まりになる。
    warned_no_state_provider: std::sync::atomic::AtomicBool,
    /// #226: `serve_state` で state 配布に opt-in 済みか、 および既に provider を
    /// 登録した author 一覧。 relay は pull のたびに新しい author を持ちうるので、
    /// opt-in 済みなら差分を自動で登録し直す (app 側の儀式を増やさない)。
    served_authors: std::sync::Mutex<Option<std::collections::HashSet<PeerId>>>,
    /// #784: ホストから受けた 「忘れてよい線」 の最大 (memory だけ)。 自分の state に入れる自分の行の削除を、 この線より後の物に絞る
    /// ([`own_state_records`])。
    forget_seen: Arc<std::sync::Mutex<Hlc>>,
    /// #219: `SubscriptionFilter` が **target 別に落とした record** の author 別
    /// 最大 HLC (`{target: {author: hlc}}`)。 落とした record は puller の cursor が
    /// 飛び越えるので差分 pull では二度と届かない — その事実を publisher 側で
    /// 観測可能にする ([`Syncer::suppressed_since`])。
    ///
    /// in-memory only。 永続する意味が薄いため (プロセスを跨いだら 「この target に
    /// 何を配らなかったか」 は filter 自身の state から再構成すべきもので、
    /// Syncer が持つ写しは常に部分的)。
    suppressed_since:
        std::sync::Mutex<std::collections::HashMap<PeerId, std::collections::HashMap<PeerId, Hlc>>>,
    /// #219: filter が落とした record の累計 (観測用)。 `AllRecords` なら常に 0。
    suppressed_records: std::sync::atomic::AtomicU64,
    /// #762: 中継 (ホストでない) が取り直した state を当てて載せ、 ring に写し終えるまで (write) と、 自分の ring を読んで配る間
    /// (read、 `collect_records_since`) を分ける。 state の record は HLC の順に並ばないので、 途中まで載った所を配ると、
    /// 受け手の書き手ごとの cursor が、 まだ載っていない (版数の小さい) record を越える。 ホストは自分の口の gate で同じ事を
    /// する (#753)
    state_relay: std::sync::RwLock<()>,
    /// `state_relay` を write で持っている thread。 その thread 自身が ring を読む時 (`bootstrap_pull_via` の中の `oplog_sync` が
    /// 呼んだ changefeed の listener が、 その場で publish する形) は待たない (待つと自分を待つ)。 listener が呼ばれるのは ring に
    /// 写し終えた後
    state_relay_owner: std::sync::Mutex<Option<std::thread::ThreadId>>,
    /// ホスト (全員が経由する DB の peer) として動くか ([`Syncer::set_host`])。
    host: Arc<std::sync::atomic::AtomicBool>,
    /// #698 (ホスト): 中継に載せた record のうち、 その link の cursor がまだ越えていない物 (`{link: {(author, HLC)}}`)。
    /// cursor が進まずに同じ record が届き直した時 (reject で止まった batch / 書き出しの失敗)、 LWW で負けた record を
    /// 2 度載せないために見る。 cursor が越えたら外す (cursor より前の record は当てる前に落ちるので届かない)。 memory だけ
    ///
    /// #823 (ホストでない中継): 指す Tie がその batch に無いまま載せた、 登録済みの Vocab も同じに覚える
    relay_held: std::sync::Mutex<
        std::collections::HashMap<PeerId, std::collections::HashSet<(PeerId, Hlc)>>,
    >,
    /// #964: cursor の置き場を `pull_once` / `bootstrap_pull_via` の中で書かない ([`Syncer::hold_cursor_file`])。
    hold_cursor_file: std::sync::atomic::AtomicBool,
    /// #964: 置き場に書いた cursor (link × author の最大)。 [`Syncer::save_cursors_through`] は写しをこれに足してから書く (書いた
    /// 位置より下げない)。 lock は置き場を書く順も並べる。
    cursors_saved: std::sync::Mutex<CursorMap>,
    // 0.9.0: 旧 Content reorder buffer (`pending_ops`) は削除 — content は
    // TieNamed で運ばれ、 自力で entity 写像を作れるため退避が不要になった。
}

/// link × author の cursor。
type CursorMap = std::collections::HashMap<PeerId, std::collections::HashMap<PeerId, Hlc>>;

/// #964: ある時点の cursor の写し ([`Syncer::cursor_mark`])。 WAL の書き出しを始める前に取り、 書き出しが返ったら
/// [`Syncer::save_cursors_through`] に渡す。
#[derive(Debug, Clone, Default)]
pub struct CursorMark(CursorMap);

/// 1 回の pull-apply サイクルの結果。
#[derive(Debug, Clone, Default)]
pub struct SyncOutcome {
    /// 受信総数。
    pub received: usize,
    /// LWW で新規/上書きされた op 数。
    pub applied: usize,
    /// **LWW で古いと判定して skip した op 数**。 正常系の counter。
    ///
    /// 「相手より自分の方が新しい」だけなので、 再配送は不要。 宛先を解決できずに
    /// 捨てた分は [`SyncOutcome::dropped_unresolved`] に分けてある (両者を合算すると、
    /// 無視して良い LWW noise に本物の欠落が紛れる)。
    pub skipped: usize,
    /// **宛先を解決できずに捨てた op 数**。 pull cursor はこれを越えて前進するので、
    /// **二度と再配送されない**。
    ///
    /// 内訳は「entity 写像が引けない」「himo を定義できない (予算枯渇)」
    /// 「ref の target を解決できない」。 予期しない増加は配送欠落の兆候。
    ///
    /// #490: 一度も sync されていない foreign entity 宛の `Delete` (= 作成より先に届いた
    /// Delete) は、 前はここに数えて捨てていた。 捨てると後から届いた作成で行が生き返るので、
    /// 今は削除版数を覚えて [`SyncOutcome::applied`] に数える ([`Engine::remote_delete_apply_foreign`])。
    ///
    /// 「配送で落ちた」のか「自分のゲートで止めた」のかを caller が切り分けるための
    /// counter。 **vocab 未翻訳は [`SyncOutcome::dropped_vocab`] に分けてある** —
    /// 背景値のあるこの counter に、 定常 0 であるべき値を混ぜると閾値が引けない。
    pub dropped_unresolved: usize,
    /// **author の vocab id を local vid に翻訳できず、 書かずに捨てた op 数**。
    ///
    /// text 値 (Tag/Leaf) は `(author_peer, remote_vid) → local_vid` の写像でしか
    /// 意味を持たない。 写像は `.vocabmap` sidecar で永続するが、 ring buffer の
    /// 巻き込みで `Vocab` op 自体を取り逃した場合は欠ける。 欠けた vid を**生値の
    /// まま cell に書く**と、 その番号が指す**無関係な local 文字列**が入る
    /// (実地発現: `path` 列に別行の PK、 `size` 列に mtime、 `key` 列に hash)。
    /// 黙って壊すより書かない方が良いのでここで数える。
    ///
    /// [`SyncOutcome::dropped_unresolved`] と**分けてある**: あちらは宛先を引けずに
    /// 捨てた op を数える。 こちらは**定常状態で 0 であるべき**値で、 > 0 なら当該 cell は
    /// **古いまま**なので、 caller は再 author / bootstrap で埋め直すこと。
    pub dropped_vocab: usize,
    /// Phase C: 署名検証で reject した op 数。
    pub rejected_signature: usize,
    /// Phase C: ACL で reject した op 数。
    pub rejected_acl: usize,
    /// #210: **容量が足りず apply を拒否した op 数** (ディスク満杯 / content 天井)。
    ///
    /// 値は一切書いていないので、 [`SyncOutcome::skipped`] (= LWW で古い、 再配送不要)
    /// とは意味が真逆で、 **空きが出てからの再配送が必要**。 そのため
    /// [`SyncOutcome::min_rejected_hlc`] にも計上して cursor を止める。
    ///
    /// > 0 なら engine 側の `FaultKind::DiskSpace` / `ContentSpace` も同時に立っている。
    pub rejected_capacity: usize,
    /// #78 (0.9.0): reject された record の最小 HLC。 pull cursor は
    /// これを越えて前進しない — pubkey 登録との race 窓で reject された record が
    /// 永久に再配送されない silent gap を防ぐ (次回 pull で再検証される)。
    ///
    /// #210: 署名 / ACL に加えて **容量拒否** ([`SyncOutcome::rejected_capacity`]) も
    /// ここに計上する。 どちらも 「今は入れられないが、 条件が変われば入る」 ので
    /// cursor を越えさせてはいけない。
    pub min_rejected_hlc: Option<Hlc>,
    /// #140: **自分の cursor より新しい履歴が publisher 側で既に reclaim されていた**。
    ///
    /// `_sync_ops` は ring buffer なので、 登録済み全 peer が consume した分は捨てられる。
    /// 未登録の新規 peer や長期オフラインの peer は、 差分 pull では**追いつけない**
    /// (部分履歴を全履歴として適用すると store が黙って不完全になる = #140)。
    ///
    /// `true` のとき **records は一切適用していない**。 caller は差分 pull を諦めて
    /// [`Syncer::bootstrap_pull`] (author が `serve_state` 済みの transport) か
    /// `GET /bootstrap` (replica 型の snapshot 取得) からやり直す必要がある。
    pub history_truncated: bool,
    /// #226: `history_truncated` を立てた **author** の一覧。
    ///
    /// relay 経由の pull は 1 本の link に複数 author の stream が乗るので、
    /// 「link が truncated」 だけでは**どの author を bootstrap すればいいか**
    /// 決まらない。 caller は各 author について
    /// [`Syncer::bootstrap_pull_via`]`(link, author)` を呼ぶ。
    ///
    /// 空 かつ `history_truncated` = author を特定できない広域 truncation
    /// (author 別 floor を運べない transport、 または legacy baseline 由来)。
    /// この場合は link 自身 (= 1-hop 構成なら author) を bootstrap するしかない。
    pub truncated_authors: Vec<PeerId>,
}

/// #140: [`Syncer::bootstrap_pull`] の結果。
#[derive(Debug, Clone)]
pub struct BootstrapOutcome {
    /// state record 適用の内訳 (LWW 冪等なので再 bootstrap では applied が減る)。
    pub outcome: SyncOutcome,
    /// ghost sweep で削除した entity 数 (= state に現れなかった author の行)。
    pub swept: usize,
    /// state 合成時点の HLC。 適用後の pull cursor はここに揃っている。
    pub as_of: Hlc,
}

/// `apply_one` の結果。
///
/// 「LWW で古いから適用しない」と「宛先を解決できないから捨てる」を **bool 1 本で
/// 返していたため合算されていた**。 前者は正常系で再配送も不要、 後者は cursor が
/// 越えるので二度と来ない — 監視上まったく別物なので型で分ける。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ApplyResult {
    /// 適用した。
    Applied,
    /// LWW で古いと判定した (または既に適用済みの重複)。 再配送は不要。
    SkippedOlder,
    /// **宛先を解決できず捨てた**。 cursor は越えるので二度と再配送されない。
    Dropped,
    /// **author の vocab id を翻訳できず捨てた**。 `Dropped` と分けるのは、
    /// あちらが正常系でも立つ背景値を持つのに対し、 こちらは定常 0 であるべき
    /// = 監視上の意味が逆だから ([`SyncOutcome::dropped_vocab`])。
    DroppedVocab,
    /// #210: **容量が足りず apply を拒否した**。 値は書いていないので、
    /// `SkippedOlder` (再配送不要) ではなく **cursor を止めて再配送させる**。
    /// #1121 / #1139: LWW で負けた / 消えた行宛ての record を、 列の履歴に足せない時も。
    RejectedCapacity,
    /// PR #977 の読み直し 5 の [B]: 当てた (`Applied`) 後の続き (名前の削除優先で、 その名前より後に消された行を消す時の名前の束ねの
    /// 切り離し) が容量で断られた。 record は当たっているので中継の一覧に当たった物として積み (ホストでない中継も載せる)、 続きを
    /// 当て直すために cursor だけを止めて再配送させる (届き直した record は同じ版数・同じ中身で LWW が飛ばし、 #614 の確かめが消し
    /// 直す)。 `RejectedCapacity` (= 何も当てていない、 #210) と分ける: 前は `RejectedCapacity` を返し、 ホストでない中継が当たった
    /// record を配らず、 届き直した時は LWW で飛ばして配らない = 下流がその行の名前の書き込みを一度も受けなかった。
    ///
    /// 切り離しの方は今の束ねの規則では起きない (束ねた identity の作成はその名前の書き込みの版数 = 行の名前の cell の版数以下なので、
    /// 当たった名前の書き込みより後に消された名前の行に、 その削除より後に作られた identity は居ない = 切り離しは払い出さない) 守り。
    /// #1139: 同じ名前の行を畳むのに、 列の履歴を写す空きが無い時も (名前は当たり、 届き直した時に畳む)。
    AppliedRedeliver,
}

impl From<RemoteApply> for ApplyResult {
    fn from(r: RemoteApply) -> Self {
        match r {
            RemoteApply::Applied => ApplyResult::Applied,
            RemoteApply::Stale => ApplyResult::SkippedOlder,
            RemoteApply::RejectedCapacity => ApplyResult::RejectedCapacity,
        }
    }
}

impl ApplyResult {
    /// cell への書き込みの結果が `self` の record の、 続き (名前で切り離す / 畳む / 消す) が `refused` で断られた時の結果。
    fn then_refused(self, refused: RemoteApply) -> Self {
        if self == ApplyResult::Applied { ApplyResult::AppliedRedeliver } else { ApplyResult::from(refused) }
    }
}

/// #784: 自分の state ([`Engine::state_records`]) から、 `forget` (ホストが配った 「忘れてよい線」) より前の、 自分の行の削除を
/// 外した物。 線より前の自分の record は全部ホストに当たっている (線の約束、 `HOST_PLAN.md`) = その削除はホストがもう受けて
/// いるので、 state で運ばなくてよい (消した行の数だけ state が大きくなるのを、 線の後の分に抑える)。 線の約束が破れていても、
/// state に現れずホストで生きている行は、 今までどおりホストの掃除が消す。 線を知らなければ (`ZERO`) 何も外さない。
fn own_state_records(engine: &Engine, forget: Hlc) -> (Vec<WireRecord>, Hlc) {
    let me = engine.peer_id();
    let (mut records, as_of) = engine.state_records();
    if forget > Hlc::ZERO {
        records.retain(|r| {
            !(r.hlc < forget
                && r.author_peer == me
                && matches!(&r.op, DecodedOp::Delete { eid } if enchudb_oplog::eid_peer(*eid) == me))
        });
    }
    (records, as_of)
}

impl Syncer {
    /// WAL 無しの Engine で Syncer を作ると panic する。
    ///
    /// Sync は WAL に commit 済みレコードを追記し、`publish_since` でそれを
    /// 他 peer に流す設計。`Engine::open` / `Engine::create` で開いた
    /// 旧来の WAL 無し Engine を渡すと `publish_since` は常に 0 件配送する
    /// silent footgun を作るので、ここで loud に止める。
    ///
    /// WAL 有効な Engine を作るには `Engine::open_concurrent_with_oplog` /
    /// `Engine::create_concurrent_with_oplog` を使うこと。
    pub fn new(engine: Arc<Engine>, transport: Arc<dyn Transport>) -> Self {
        match Self::try_new(engine, transport) {
            Ok(s) => s,
            Err(e) => panic!("{e}"),
        }
    }

    /// [`Syncer::new`] の非 panic 版 (#59)。
    ///
    /// `new` の 2 つの前提 (WAL 有効 / sync tables 有効) は 「使い方の誤り」 なので
    /// loud に止めるのが既定だが、 embedded DB を host app に埋め込む caller は
    /// process を殺さずに判断したい。 前提を満たさなければ `Err` を返す。
    pub fn try_new(
        engine: Arc<Engine>,
        transport: Arc<dyn Transport>,
    ) -> Result<Self, String> {
        let Some(wal) = engine.oplog_arc() else {
            return Err(
                "Syncer requires a WAL-enabled Engine. \
                 Use Engine::open_concurrent_with_oplog / create_concurrent_with_oplog \
                 instead of Engine::open / create."
                    .to_string(),
            );
        };
        // 0.8.0: sync 配信の primary は `_sync_ops` 一本、 legacy oplog iter
        // fallback は撤去。 `Database::enable_sync()` (= `enable_sync_tables`) を
        // 呼んでない engine で Syncer を attach するのは fatal。
        if !engine.sync_tables_enabled() {
            return Err(
                "Syncer requires sync tables (_sync_ops / _sync_peers). \
                 Call Database::enable_sync() / Engine::enable_sync_tables() before \
                 attaching Syncer."
                    .to_string(),
            );
        }
        // 0.8.0: oplog auto_reset を OFF にする hack は撤去。 publish path が
        // `_sync_ops` 経由になったので、 oplog ring buffer は通常通り自然 reset
        // して構わない (= transfer 自動化で `_sync_ops` に bridge 済の record
        // だけが oplog に残る、 全 peer ack 後の reclaim は `_sync_ops` 側で行う)。
        let _ = wal; // unused after 0.8.0 fallback removal
        let syncer = Self {
            engine: engine.clone(),
            transport,
            last_pulled: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            cursor_path: std::sync::RwLock::new(None),
            require_signature: std::sync::atomic::AtomicBool::new(false),
            subscription_filter: std::sync::RwLock::new(Arc::new(AllRecords)),
            warned_unconfigured_peer: std::sync::atomic::AtomicBool::new(false),
            truncated_pulls: std::sync::atomic::AtomicU64::new(0),
            late_state_floors: std::sync::atomic::AtomicU64::new(0),
            warned_no_state_provider: std::sync::atomic::AtomicBool::new(false),
            served_authors: std::sync::Mutex::new(None),
            forget_seen: Arc::new(std::sync::Mutex::new(Hlc::ZERO)),
            suppressed_since: std::sync::Mutex::new(std::collections::HashMap::new()),
            suppressed_records: std::sync::atomic::AtomicU64::new(0),
            state_relay: std::sync::RwLock::new(()),
            state_relay_owner: std::sync::Mutex::new(None),
            host: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            relay_held: std::sync::Mutex::new(std::collections::HashMap::new()),
            hold_cursor_file: std::sync::atomic::AtomicBool::new(false),
            cursors_saved: std::sync::Mutex::new(CursorMap::new()),
        };
        // request17 step 6: **v9 DB では hydrate しない**。
        //
        // v9 (per-cell version column) では LWW の版数が cell と一緒に永続するので、
        // 「配送バッファ (`_sync_ops`) から揮発 HashMap を再構築する」必要が無い。
        // この再構築こそが #140 / #154 / #160 の共通の根 (= 配れる履歴が reclaim
        // されたら記憶も消える) だったので、 v9 では経路ごと通らない。
        //
        // pre-v9 DB (v8 以前で作られ、 migration していない DB) は版数の置き場が
        // 揮発 `HlcStore` のままなので、 従来どおり hydrate する。 pre-v9 の
        // サポートを落とす時にこの分岐ごと消える。
        //
        // request18: v9 DB でも **版数がまだ 1 つも載っていない**なら hydrate する。
        // v10 では `enable_sync_tables()` が版数 segment をその場で作るので #243 の窓は
        // 無いが、 「segment を作る前に crash した DB を次の open が回収した」 場合と
        // packed (`from_bytes`) backing は同じ形になるので残す。 ここで復元しないと
        // 陳腐 record が再 apply される (#154 の再来)。 一度でも版数が載れば
        // `cell_versions_are_empty` は false になるので、 常態では走らない。
        if !engine.has_cell_version() || engine.cell_versions_are_empty() {
            syncer.hydrate_hlc_store(&engine);
        }
        Ok(syncer)
    }

    /// ホスト (全員が経由する、 DB を持つ peer) として動く。 ホストは受けた record を自分の DB と ring に持つ (record の置き場の
    /// 権威) ので、 client への ack を下流の消化で丸めない (#227 の丸めは、 中継が権威でない時の安全策)。 丸めると、 止まった
    /// client が 1 台いるだけで全員の `_sync_ops` の回収が止まる。 ホストの口 (`enchudb-transport` の `HttpHost`) が立てる
    ///
    /// #698: ホストは、 受けた record を **LWW で負けた物も** 中継に載せる (`pull_once`)。 client はホストからしか record を
    /// 受けないので、 ホストで負けた record を配らないと、 相手から直に pull する形 (record を全部受ける) と答えが割れる:
    /// 負けた名前のカード (主キーの Tie) は 「この世界番号はこの名前のデッキ」 を運ぶ唯一の record で、 受けていない client は
    /// その世界番号宛ての後の書き込み・削除・改名を自分の行に結べない。 ホストの `_sync_ops` は 「ホストが当てた record」 では
    /// なく 「ホストが受けた record」 の列になる (LWW は受け手がそれぞれ自分でする)。 ホストを通る形は星形 (client は中継
    /// しない) なので、 負けた record を載せても反響しない。 ホストでない中継 (`set_gossip_remote_apply` だけ) は今までどおり
    /// 当たった record だけ載せる (閉路の反響を LWW で止める)
    pub fn set_host(&self, on: bool) {
        self.host.store(on, std::sync::atomic::Ordering::Release);
    }

    /// [`Syncer::set_host`] で立てたか。
    pub fn is_host(&self) -> bool {
        self.host.load(std::sync::atomic::Ordering::Acquire)
    }

    /// 受けた ack を取り込んで回収を回し (`absorb_pull_acks`)、 floor を transport に広告する。 `publish_since` の頭と同じ
    /// (record を集めて配る部分を除いた) 拍。 record を自分から配らないホストが、 ack を受けるたびに呼ぶ
    pub fn reclaim_beat(&self) -> usize {
        let n = self.absorb_pull_acks();
        self.advertise_history_floor();
        n
    }

    /// `link` から受けた author ごとの cursor (`last_pulled[link]`)。
    pub fn cursors_of(&self, link: PeerId) -> Vec<(PeerId, Hlc)> {
        let guard = self.last_pulled.lock().unwrap();
        guard.get(&link).map(|m| m.iter().map(|(a, h)| (*a, *h)).collect()).unwrap_or_default()
    }

    /// `last_pulled` の永続化先を設定し、 既存ファイルから cursor をロードする。
    /// `pull_once` で cursor が前進すると自動的にこのパスへ atomic write する。
    /// `None` に戻したい場合は `Syncer::new` で作り直す。
    pub fn with_cursor_path(self, path: PathBuf) -> Self {
        self.load_cursors(&path);
        *self.cursor_path.write().unwrap() = Some(path);
        self
    }

    fn load_cursors(&self, path: &Path) {
        let Ok(s) = std::fs::read_to_string(path) else { return };
        let mut guard = self.last_pulled.lock().unwrap();
        for line in s.lines() {
            let parts: Vec<&str> = line.split_whitespace().collect();
            // #216 v2 書式: `link author wall logical hlc_peer` (5 field)。
            // legacy 4 field (`link wall logical hlc_peer`) は author=link の
            // cursor として読む — 他 author は Hlc::ZERO 起点になり再配送されるが
            // apply は LWW で冪等。 旧 scalar cursor が silent drop した relayed
            // record は、 この再配送で自己修復される。
            let (link, author, rest) = match parts.len() {
                5 => {
                    let Ok(l) = parts[0].parse::<PeerId>() else { continue };
                    let Ok(a) = parts[1].parse::<PeerId>() else { continue };
                    (l, a, &parts[2..])
                }
                4 => {
                    let Ok(l) = parts[0].parse::<PeerId>() else { continue };
                    (l, l, &parts[1..])
                }
                _ => continue,
            };
            let Ok(wall) = rest[0].parse::<u64>() else { continue };
            let Ok(logical) = rest[1].parse::<u32>() else { continue };
            let Ok(peer) = rest[2].parse::<PeerId>() else { continue };
            guard
                .entry(link)
                .or_default()
                .insert(author, Hlc { wall, logical, peer });
        }
        // #964: 置き場にある位置 (`save_cursors_through` はこれより下げない)
        *self.cursors_saved.lock().unwrap() = guard.clone();
    }

    /// `last_pulled` を atomic write でディスクに保存。 `cursor_path` 未設定なら no-op。
    /// 書式 (#216 v2): 1 行 1 エントリ、 `link author wall logical hlc_peer`
    /// (空白区切り)。 失敗しても sync は続行 (cursor は次回ロードで古いまま、
    /// multi-apply は LWW で吸収)。
    ///
    /// #964: [`Syncer::hold_cursor_file`] が立っていれば書かない (呼び手が WAL を書き出してから
    /// [`Syncer::save_cursors_through`] で書く)。
    fn save_cursors(&self) {
        if self.hold_cursor_file.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        self.save_cursors_through(self.cursor_mark());
    }

    /// #964: cursor の置き場 ([`Syncer::with_cursor_path`]) を `pull_once` / `bootstrap_pull_via` の中で書かない (memory の cursor
    /// だけ進める)。 呼び手は、 当てた record を WAL に書き出してから [`Syncer::save_cursors_through`] で書く。
    ///
    /// ホスト (`enchudb-transport` の `HttpHost`) が立てる: ホストは受けた record を中継として自分の WAL に載せ (LWW で負けた物も、
    /// #698)、 WAL を書き出すのは当てた後 (client に ack を返す前)。 当てた時に置き場を書くと、 その間に電源が落ちた像で、 置き場は
    /// 「受けた」 と言い、 載せた record は WAL ごと消える。 開き直したホストは client の送り直しを cursor で落とし、 client は ack を
    /// 受けていないのに record はどこにも届かない。
    pub fn hold_cursor_file(&self, on: bool) {
        self.hold_cursor_file.store(on, std::sync::atomic::Ordering::Release);
    }

    /// #964: 今の cursor の写し。 WAL の書き出しを**始める前**に取る (写しに入った位置までの record は、 当てた時に WAL に載って
    /// いる = その書き出しが覆う)。
    pub fn cursor_mark(&self) -> CursorMark {
        CursorMark(self.last_pulled.lock().unwrap().clone())
    }

    /// #964: WAL の書き出しが返った後に、 写し `mark` の位置までを置き場に書く。 置き場に書いた位置より下げない (並んで書き出した
    /// 呼び手の写しが前後して届いても、 link × author ごとに大きい方)。 置き場が無い / 位置が上がらなければ何もしない。 書けなかった
    /// 回は書いた位置を上げない (review965 F3: 次に呼んだ時、 同じ写しでも書き直す)。
    pub fn save_cursors_through(&self, mark: CursorMark) {
        let Some(path) = self.cursor_path.read().unwrap().clone() else { return };
        // 置き場を書く順もこの lock で並べる
        let mut saved = self.cursors_saved.lock().unwrap();
        let at = |link: &PeerId, author: &PeerId| saved.get(link).and_then(|m| m.get(author)).copied().unwrap_or(Hlc::ZERO);
        if !mark.0.iter().any(|(link, authors)| authors.iter().any(|(author, h)| *h > at(link, author))) {
            return;
        }
        let mut next = saved.clone();
        for (link, authors) in mark.0 {
            let into = next.entry(link).or_default();
            for (author, h) in authors {
                let cur = into.entry(author).or_insert(Hlc::ZERO);
                *cur = (*cur).max(h);
            }
        }
        let mut buf = String::new();
        for (link, authors) in next.iter() {
            for (author, h) in authors.iter() {
                buf.push_str(&format!("{} {} {} {} {}\n", link, author, h.wall, h.logical, h.peer));
            }
        }
        let tmp = path.with_extension("tmp");
        if std::fs::write(&tmp, buf).is_ok() && std::fs::rename(&tmp, &path).is_ok() {
            *saved = next;
        }
    }

    /// engine の WAL と `_sync_ops` を読んで HlcStore に LWW entry を再構築する。
    /// `Syncer::new` 内から呼ばれる。 Delete は sentinel (`u16::MAX`) で残す
    /// (= tombstone) ので、 後で来る古い HLC の Tie/Untie/Content が `apply_one`
    /// 内の tombstone check で skip される。
    ///
    /// #154: WAL だけでは足りない。 WAL ring は bridge 済み領域を fold する
    /// (`Engine::wal_fold_safe`) ので、 **fold された record の HLC は reopen 後の
    /// hydrate で復元されない**。 その状態で cursor を持たない caller が `Hlc::ZERO`
    /// から pull すると、 相手 ring の陳腐 record が「未知」と判定されて再 apply され、
    /// ローカルのより新しい行が巻き戻る (tombstone の記憶も消えるので削除済み entity の
    /// 復活にもなる)。 fold で WAL から消えた record は bridge 先の `_sync_ops`
    /// (永続) に残っているので、 そちらも歩く。
    /// **pre-v9 DB 専用の legacy 経路** (request17 step 6)。 v9 DB は版数を cell と
    /// 一緒に永続するので呼ばれない (`Syncer::new` の分岐を参照)。
    fn hydrate_hlc_store(&self, engine: &Engine) {
        let store = engine.hlc_store();
        // 1. WAL の生存範囲 (fold されていない分)
        if let Some(wal) = engine.oplog_arc() {
            for rec in wal.iter_committed() {
                Self::hydrate_one(engine, store, &rec);
            }
        }
        // 2. #154: bridge 先の `_sync_ops` (fold 済み record はここにしか残っていない)
        for payload in engine.pending_sync_ops(0) {
            if let Some(rec) = enchudb_oplog::oplog::decode_sync_ops_payload(&payload) {
                Self::hydrate_one(engine, store, &rec);
            }
        }
    }

    /// hydrate の 1 record 分。 2 つの source (WAL / `_sync_ops`) から呼ばれるので
    /// **monotonic max** (`try_set`) で merge する — 片方の古い entry が
    /// もう片方の新しい entry を潰さないため (旧実装は単一 source 前提の `force_set`)。
    ///
    /// #154: eid は必ず `resolve_remote_eid_existing` を通す。 `_sync_ops` の record は
    /// **逆写像で元 owner の世界番号に宛名が書き戻されている** (request10 / #76) ため、
    /// 生の eid を key にすると apply 側 (= local eid で lookup) と一致せず、
    /// hydrate したのに LWW が効かないという silent な取りこぼしになる。
    /// 写像は `.eidmap` で永続化されているので reopen 後も引ける。 写像が無い
    /// foreign eid は「local に一度も届いていない entity」なので hydrate 不要。
    fn hydrate_one(engine: &Engine, store: &HlcStore, rec: &enchudb_oplog::oplog::Record) {
        let Some(local_eid) = (match &rec.op {
            DecodedOp::Tie { eid, .. }
            | DecodedOp::Untie { eid, .. }
            | DecodedOp::Delete { eid }
            | DecodedOp::Content { eid, .. }
            | DecodedOp::TieNamed { eid, .. }
            | DecodedOp::TieLeaf { eid, .. }
            | DecodedOp::TieRef { eid, .. } => engine.resolve_remote_eid_existing(*eid),
            // #178: 版数を持たない (cell を書かない)
            DecodedOp::Commit | DecodedOp::Vocab { .. } | DecodedOp::Alias { .. } => None,
        }) else {
            return;
        };
        // request18: 復元先は engine に委ねる (`remember_version`)。 v9 DB なら
        // version / tombstone column、 まだ column が無い DB なら揮発 `HlcStore`。
        // 直接 `HlcStore` へ書くと、 v9 化した DB では `version_of` が column しか
        // 見ないので復元が読まれず #154 が再発する。
        let _ = store;
        match &rec.op {
            DecodedOp::Tie { himo_id, .. }
            | DecodedOp::Untie { himo_id, .. }
            | DecodedOp::TieRef { himo_id, .. } => {
                engine.remember_version(local_eid, *himo_id, rec.hlc);
            }
            DecodedOp::Delete { .. } => {
                engine.remember_version(local_eid, u16::MAX, rec.hlc);
            }
            DecodedOp::Content { key, .. } => {
                let key_hash = enchudb_oplog::content_key_hash15(key);
                engine.remember_version(local_eid, key_hash | 0x8000, rec.hlc);
            }
            // 0.9.0 / 0.12.0 (#88): 名前を local hid に解決できる場合のみ LWW entry を
            // 張る (未定義 = local に一度も届いていない himo は hydrate 不要)。
            DecodedOp::TieNamed { himo_name, .. } | DecodedOp::TieLeaf { himo_name, .. } => {
                if let Some(hid) = engine.himo_id(himo_name) {
                    engine.remember_version(local_eid, hid as u16, rec.hlc);
                }
            }
            DecodedOp::Commit | DecodedOp::Vocab { .. } | DecodedOp::Alias { .. } => {}
        }
    }

    /// Phase C: 署名検証を必須にする。未署名 or 検証失敗 op は reject される。
    pub fn set_require_signature(&self, on: bool) {
        self.require_signature.store(on, std::sync::atomic::Ordering::Release);
    }

    /// 0.7.0 (Phase 5): peer に対する initial sync 完了マーク。 user code が
    /// (1) transport.bootstrap_to 等で peer の snapshot を local に copy
    /// (2) その時点での peer の `current_sync_lsn()` を別 RPC / shake-hands で取得
    /// (3) 本 API で「ここまで配信済み」 を engine の `_sync_peers` に記録
    /// (4) 以降は通常の pull_once / publish_since で incremental sync
    ///
    /// 0.7.0 では transport wire の bootstrap response に lsn を入れる拡張は
    /// 入れていない (= example で「user が別経路で lsn を取る」 pattern を提示)。
    /// 0.8.0 で transport API を拡張して 1 行に纏める想定。
    pub fn mark_initial_sync_complete(&self, peer: PeerId, snapshot_lsn: u32) -> Result<(), String> {
        self.engine.ack_sync(peer, snapshot_lsn)
    }

    /// #140: 自 engine の live state を transport に配布登録する (author 側)。
    ///
    /// 登録後、 truncated puller は `bootstrap_pull` で現在状態を取得できる。
    /// provider は呼ばれるたびに `Engine::state_records` で合成する (常に最新)。
    /// state を運べない transport (default 実装) では no-op。
    ///
    /// #216: relay / reclaim が回る topology では **実質必須** — reclaim は floor を
    /// 上げ、 floor を跨いだ puller の唯一の回復経路が bootstrap になるため。
    /// provider 不在だと `history_truncated` は回復経路の無い行き止まりになる
    /// (`bootstrap_pull` が once-warn を出し、 `Syncer::truncated_pulls` で観測可)。
    ///
    /// #226: relay (gossip) なら、 自分が replica を持っている **他 author の分も**
    /// 配布登録する。 relay topology では author に直接届かない follower の唯一の
    /// 回復経路がこれ。 replica 発の batch は `complete: false` — relay が author の
    /// live state を全部持っている保証は無い (途中から relay を始めた場合) ので、
    /// 受信側の ghost sweep は走らせない。 **亡霊掃除は author 直 bootstrap の
    /// 特権**として残る (relay 経由 bootstrap は内容だけ回復する)。
    ///
    /// 一度呼べば opt-in が残り、 以降 `pull_once` / `bootstrap_pull` で新しい
    /// author を取り込むたびに自動で登録が追加される (app 側に儀式を増やさない)。
    /// 何度呼んでも冪等。
    pub fn serve_state(&self) {
        {
            let mut g = self.served_authors.lock().unwrap();
            if g.is_none() {
                *g = Some(std::collections::HashSet::new());
            }
        }
        self.refresh_state_providers();
    }

    /// `serve_state` で opt-in 済みなら、 未登録の author 分の provider を張る。
    /// opt-in していなければ no-op。
    fn refresh_state_providers(&self) {
        // pull ごとに呼ばれる。 opt-in していなければ engine に一切触れずに返す。
        if self.served_authors.lock().unwrap().is_none() {
            return;
        }
        let self_peer = self.engine.peer_id();
        let mut authors: Vec<PeerId> = vec![self_peer];
        // relay でない peer は他 author の行を転送しないので、 replica として
        // 名乗らない (持っていても配送経路が無い)。
        if self.engine.gossip_remote_apply() {
            for a in self.engine.replicated_authors() {
                if a != self_peer {
                    authors.push(a);
                }
            }
            // #783: 行の写像を持たない書き手 (他の peer の行に書くだけで、 自分の行を作っていない) も、 record を受けていれば
            // 配布元として名乗る。 その書き手の state は 「他の行への、 その書き手の時計の版数の書き込み」 で、 名乗らないと、
            // その書き手の floor (遅れて載った state / 回収) で抜けを言われた下の受け手が取り直せない
            let guard = self.last_pulled.lock().unwrap();
            for a in guard.values().flat_map(|m| m.keys()) {
                if *a != self_peer && !authors.contains(a) {
                    authors.push(*a);
                }
            }
        }
        let fresh: Vec<PeerId> = {
            let mut g = self.served_authors.lock().unwrap();
            let Some(seen) = g.as_mut() else { return };
            authors.into_iter().filter(|a| seen.insert(*a)).collect()
        };
        for author in fresh {
            // Weak 必須: transport は peer より長生きする。 強参照で capture すると、
            // restart で drop したはずの engine (background consumer 込み) が provider の
            // 中で生き続け、 同一 DB file を再 open した新 engine と並走して sidecar
            // persist が衝突する (負荷 harness の chaos restart で実測)。
            let engine = Arc::downgrade(&self.engine);
            let is_self = author == self_peer;
            // #236: replica batch が cell 単位で欠けていたら一度だけ warn する。
            // provider は transport から何度も呼ばれるので flag は provider ごとに持つ。
            let warned_incomplete = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let last_pulled = self.last_pulled.clone();
            let forget_seen = self.forget_seen.clone();
            let host = self.host.clone();
            self.transport.register_state_provider_for(
                author,
                self_peer,
                Arc::new(move || {
                    let eng = engine.upgrade()?;
                    let before = eng.state_records_dropped();
                    // #710: replica の state の `as_of` は、 **author 自身の record をどこまで受けたか** (自分の cursor)。 受け手は
                    // `cursor[author] = as_of` にして、 以後その author の record を as_of より後だけ受ける。 engine の `as_of`
                    // (出した record の版数の最大) は、 author の行を他の peer が書き換えていると他人の時計の版数になり、 author が
                    // それより前に書いてまだ出していない record を受け手の cursor が越える (二度と届かない)。 state を作る**前**に読む
                    // (作る間に当たった record は as_of より後 = 差分で届く)
                    let received = (!is_self)
                        .then(|| {
                            let g = last_pulled.lock().unwrap();
                            g.values().filter_map(|m| m.get(&author)).copied().max()
                        })
                        .flatten();
                    let (records, as_of) = if is_self {
                        own_state_records(&eng, *forget_seen.lock().unwrap())
                    } else {
                        eng.state_records_for(author)
                    };
                    // cursor の無い author (自分の cursor を通らずに入った行) は今までどおり
                    let as_of = received.unwrap_or(as_of);
                    let dropped = eng.state_records_dropped().saturating_sub(before);
                    // #236: `complete: false` は 「row が足りないかも」 としか読まれない。
                    // cell 単位の欠けは受信側からは絶対に見えない (欠けた cell は
                    // batch に現れないだけ) ので、 配る側で一度だけ声を上げる。
                    if dropped > 0
                        && !warned_incomplete.swap(true, std::sync::atomic::Ordering::Relaxed)
                    {
                        eprintln!(
                            "[enchudb] sync: replica state for author {author} is \
                             incomplete at cell granularity — dropped {dropped} cell(s) \
                             (undeliverable: ZERO version / unmapped Tag vid / \
                             unresolvable Ref). Followers bootstrapping via this replica \
                             will be missing them. Where followers can reach the author \
                             directly, a direct bootstrap from the author recovers them; \
                             behind a host there is no such path, and the cells stay \
                             missing until they are written again — see #236 / #711"
                        );
                    }
                    // #783: ホストは、 record を受けた書き手 (cursor がある) の state が空でも配る。 ホストはその書き手の
                    // record を cursor まで全部受けていて、 配布元はホストだけ (譲る先が無い)。 空 = その書き手の書いた cell /
                    // untie / 削除が、 今は 1 つも残っていない (全部他の peer が書き換えた)。 配らないと、 その書き手の floor
                    // で抜けを言われた下の受け手が、 取り直せずに抜けを言われ続ける
                    let host_has_all = received.is_some() && host.load(std::sync::atomic::Ordering::Acquire);
                    if !is_self && records.is_empty() && !host_has_all {
                        // 何も持っていない replica は None を返して次の候補に譲る。
                        // 空 batch でも `Some` を返すと、 caller は「state を受け取った
                        // = 回復した」と見なして truncation を解除してしまう。
                        // (self の空 batch は「author に行が無い」の正しい表明なので別)
                        return None;
                    }
                    Some(enchudb_engine::transport::StateBatch {
                        records,
                        as_of,
                        complete: is_self,
                    })
                }),
            );
        }
    }

    /// 自分の state (`serve_state` が自分の分として配る物と同じ中身、 `complete: true`)。 観測・試験用。
    pub fn own_state(&self) -> enchudb_engine::transport::StateBatch {
        let (records, as_of) = own_state_records(&self.engine, *self.forget_seen.lock().unwrap());
        enchudb_engine::transport::StateBatch { records, as_of, complete: true }
    }

    /// #140: truncation からの復旧経路 — author の live state を取得して適用する。
    ///
    /// `pull_once` が `history_truncated` を返した peer に対して呼ぶ。
    /// 1. `Transport::fetch_state(from)` で StateBatch 取得 (None = 運べない transport
    ///    または author 未登録 → 復旧不能、 None を返す)
    /// 2. 通常の apply 経路 (LWW、 冪等) で適用 + durable barrier
    /// 3. **ghost sweep**: 自 store に居る author の行のうち state に現れなかった
    ///    entity を削除 — author の現在状態に無い = author 側で削除済み。 truncated
    ///    期間に tombstone を取り逃した亡霊 (#140 の原症状) をここで吸収する。
    ///    sweep の Delete は自分の oplog にも載って伝播する (受け手の今の時刻の削除)。
    ///    author の state は author の行の削除を誰が消した物でもその版数で運ぶので、
    ///    他の peer が消した author の行は state の Delete で消え、 掃除の対象にならない。
    ///    何も当たっていない生きた行 (Ref の的として払い出しただけ) は消さない (#923:
    ///    author が消した証でなく、 自分の行の削除を運ばない state = 0.37.4 以前の author
    ///    からの守り)。 0.37.4 以前の author の state では、 何かの record が当たった行を
    ///    他の peer が消していると、 今の時刻の削除として名前の削除優先 (#551) を通り、
    ///    その削除の後に同じ名前で足した行を巻き込みうる (author を上げると直る)
    /// 4. cursor を `as_of` へ前進 (後退はさせない) — 以降は通常の差分 pull
    pub fn bootstrap_pull(&self, from: PeerId) -> Option<BootstrapOutcome> {
        self.bootstrap_pull_via(from, from)
    }

    /// #226: `link` 経由で `author` の state を bootstrap する — relay topology 用の
    /// `bootstrap_pull` 一般形 (`bootstrap_pull(p)` = `bootstrap_pull_via(p, p)`)。
    ///
    /// author に直接 pull していない follower は cursor を `last_pulled[link][author]`
    /// に持つ。 link と author を同一視したままだと、 bootstrap が誰も pull しない
    /// link の下に cursor を書いてしまい **前進が効かない**。 ここを分けることで
    /// 「relay から author の state をもらい、 以降は relay からの差分で追う」が成立する。
    ///
    /// `fetch_state` は author 名で引く (どの provider が応じるかは transport の
    /// 責務 — `InMemoryTransport` は本人発を優先し、 次に replica 発)。
    pub fn bootstrap_pull_via(&self, link: PeerId, author: PeerId) -> Option<BootstrapOutcome> {
        let Some(batch) = self.transport.fetch_state(author) else {
            // #216: この構成では truncation が回復経路の無い行き止まり — silent に
            // しない。 relay topology (reclaim が回る構成) では author 側の
            // `serve_state` 登録が実質必須。
            if !self
                .warned_no_state_provider
                .swap(true, std::sync::atomic::Ordering::Relaxed)
            {
                eprintln!(
                    "[enchudb] sync: bootstrap_pull({author}) failed — the transport carries \
                     no state for this peer (no serve_state provider?). History-truncated \
                     pulls from it cannot recover; in relay/reclaim topologies serve_state \
                     is effectively mandatory. (warned once)"
                );
            }
            return None;
        };
        let gossip = self.engine.gossip_remote_apply();
        let host = gossip && self.is_host();
        // #762 (ホストでない中継): state を当てて、 載せて、 ring に写し終えるまで、 自分の ring を配らない
        // (`collect_records_since` が read で待つ)。 ホストは自分の口の gate が同じ事をする (#753)
        let relaying = (gossip && !host).then(|| self.state_relay.write().unwrap_or_else(|p| p.into_inner()));
        let later = self.records_left_to_the_diff(link, author, &batch, gossip && !host);
        let records: &[WireRecord] = later.as_deref().unwrap_or(&batch.records);
        // #784: もう同じ版数で記録してある、 author 自身の削除は、 当て直しても載せない。 Delete は同じ版数でも 「当たった」 と返る
        // (本体の除去をやり直すため、 `apply_delete_in`) ので、 見ないと、 書き手の state に入っている自分の行の削除を、
        // 取り直すたびに全部載せ直す。
        //
        // 載せないのは、 版数が **取り直す前の** `cursor[link][author]` 以下の物だけ = 記録した時に載せてある: cursor 以下の
        // author の record は、 差分で受けた (受けた / 当たった時に載せた) か、 前の state で as_of 以下として当てて載せた。 cursor
        // より後で記録済みの削除は、 前の state が as_of より後として当てて **載せなかった** 物 (#753、 差分に任せた) で、 その差分が
        // 届く前にもう一度取り直すと、 cursor がその版数を越えて差分では二度と届かない = ここで載せる
        let cursor_before =
            self.last_pulled.lock().unwrap().get(&link).and_then(|m| m.get(&author)).copied().unwrap_or(Hlc::ZERO);
        let settled: std::collections::HashSet<usize> = if gossip {
            records
                .iter()
                .enumerate()
                .filter(|(_, r)| {
                    r.author_peer == author
                        && r.hlc <= cursor_before
                        && matches!(&r.op, DecodedOp::Delete { eid } if self.engine.remote_delete_is_recorded(*eid, r.hlc))
                })
                .map(|(i, _)| i)
                .collect()
        } else {
            Default::default()
        };
        let mut relay_accepted: Vec<(usize, bool)> = Vec::new();
        let outcome = self.apply_records_impl(records, gossip.then_some(&mut relay_accepted));
        // #802 (ホストだけ): **当たらなかった**が載せる record = 前の state が as_of より後として当てて、 載せなかった物 (#753、
        // 差分に任せた)。 その差分が届く前にもう一度取り直すと、 同じ record は同じ版数でもう当たっているので当たらず、 「当たった
        // 物だけ載せる」 では載らない。 cursor は今回の as_of (その record より後) に進むので、 差分でも二度と受けない = ホストと
        // 書き手にだけある書き込みになった。
        //
        // 見分け: author 自身の record (書き手も版数の時計も author) で、 版数が **取り直す前の** `cursor[link][author]` より後、
        // cell の版数がその record の版数と同じ。 cursor より後の author の record をホストが持つ道は、 前の state が当てた、
        // だけ (差分で受けた record は cursor 以下)。 as_of より後の物は今回も載せない (下の条件、 次の差分か次の state)。
        // cursor の無い author (初めての state / cursor の置き場の無いホストを開き直した後) では見ない: cursor が無いと
        // 「差分で受けて載せてある」 物と見分けられず、 state の全部を載せ直す。 Delete は #784 の `settled` が同じ事を見ている
        // (同じ版数でも 「当たった」 と返る)
        let unrelayed = |r: &WireRecord| {
            if !host || cursor_before == Hlc::ZERO || r.author_peer != author || r.hlc.peer != author || r.hlc <= cursor_before {
                return false;
            }
            let (eid, himo) = match &r.op {
                DecodedOp::Tie { eid, himo_id, .. } | DecodedOp::TieRef { eid, himo_id, .. } | DecodedOp::Untie { eid, himo_id } => {
                    (*eid, Some(*himo_id))
                }
                DecodedOp::TieNamed { eid, himo_name, .. } | DecodedOp::TieLeaf { eid, himo_name, .. } => {
                    (*eid, self.engine.himo_id(himo_name).and_then(|h| u16::try_from(h).ok()))
                }
                _ => return false,
            };
            himo.zip(self.engine.resolve_remote_eid_existing(eid)).is_some_and(|(h, local)| self.engine.cell_hlc(local, h) == r.hlc)
        };

        // #209: relay が bootstrap で取った state も原型のまま relay stream へ —
        // これで新規 relay も author の複製 + 配布点として立ち上がれる。
        // state の record は当たった物だけ (#698 の 「負けた record も載せる」 は差分の流れだけ): state の record の HLC は
        // cell の版数で、 書き手の record の順に並ばない (他の peer の時計の版数も混ざる)。 負けた分まで載せると、 受け手の
        // 書き手ごとの cursor がその版数まで進む record を増やす
        //
        // #753 (ホストだけ): `as_of` より後の版数の record は載せない。 ホストが受ける state は書き手が自分で作った物で、 `as_of` は
        // 作り始めた時の書き手の時計、 ホストの `cursor[author]` も `as_of` になる (以後その書き手の record は as_of より後だけ
        // 受ける)。 作っている間に書かれた cell は as_of より後の版数で state に入る。 それを載せると、 受け手の `cursor[author]`
        // が as_of を越え、 同じ間に書かれて state に入らなかった (走査の済んだ cell の) record が、 後で差分で届いても cursor の
        // 手前で落ちた。 載せなかった cell は、 書き手自身の書き込みなら差分 (as_of より後) で届いてそこで載り、 他の client の
        // 書き込み (書き手が作っている間にホストから受けた物) は、 ホストがもう持っていて当たらない
        //
        // #762 (ホストでない中継): 負けた record を載せない中継は、 「当てて載せない」 では済まない (後で差分で届いた時に負けて、
        // 載らないまま)。 書き手自身の、 取り直した後の cursor より後の record は **当てずに** 差分に任せる
        // (`records_left_to_the_diff`、 上で `records` から外した)
        //
        // #769 (ホストだけ): 載せない record の中の Vocab (語の写像) は、 版数を付け替えて載せる。 state の中で Vocab は語ごとに
        // 1 回だけ、 最初に走査した cell の版数で出る。 その cell が作っている間に書かれた物だと Vocab も as_of より後で、
        // 載せないと (1) 同じ語を持つ、 載せる Tie (as_of 以前の cell) を下の受け手が翻訳できずに捨て、 (2) その cell の Tie が
        // 後で差分で届いて載っても、 差分の Vocab はホストがもう写像を持っているので載らない (`apply_records_impl`: 当たった
        // Vocab は載せた、 が前提)。 付け替える先は、 その語を指す最初の載せる Tie の版数 (state が普段出す形 = Vocab と Tie が
        // 同じ版数で並ぶ)、 指す Tie を載せなければ state の最後に as_of (版数の無い cell が state で持つのと同じ版数)。
        // どちらも as_of 以下なので、 受け手の cursor は as_of を越えない。 語の写像は版数によらず、 state の record は書き手が
        // 署名していない合成なので、 付け替えても同じ意味
        let mut late_relay = false;
        if gossip {
            let mut relayed = false;
            // 当たった Vocab のうち、 まだ載せていない物: (書き手, 番号) → `records` の中の位置
            let mut withheld: std::collections::HashMap<(PeerId, u32), usize> = std::collections::HashMap::new();
            // #780: 登録済みの Vocab (当たらなかった)。 載せる Tie が指す時だけ、 その Tie の版数で前に載せる (`withheld` と同じ形)。
            // 前は載せず (「前に載せた」)、 その 1 回が回収された後に来て中継の state で取り直した受け手が、 state の Tie を
            // 翻訳できなかった。 指す Tie を載せなければ載せない (下の受け手に要る Tie が無い)
            let mut known: std::collections::HashMap<(PeerId, u32), usize> = std::collections::HashMap::new();
            // #787: **版数の昇順に並べて**載せる (同じ版数は state の順)。 state の順 (列ごと) のまま載せると、 途中まで載った所を
            // 受けた下の受け手の cursor が、 まだ載っていない (版数の小さい) record を越える。 gate (#753 / #762) は ring に写し
            // 終えるまで配るのを止めるが、 ring に空きが足りないと bridge は入る所まで写して止まり (空くのは下の受け手が受けて
            // ack した後)、 途中まで載った所が配られた。 昇順なら、 どこで切れても cursor は載った所までしか進まない (差分の
            // 流れと同じ性質)。 Vocab は先に全部控える (並べ直すと、 それを指す Tie の後ろに来うる): 当たった物は `withheld`
            // (指す最初の載せる Tie の版数でその前に、 無ければ最後に as_of)、 登録済みの物は `known`
            let mut order: Vec<usize> = Vec::with_capacity(relay_accepted.len());
            for &(i, applied) in &relay_accepted {
                let r = &records[i];
                if let DecodedOp::Vocab { vid, .. } = &r.op {
                    if applied { &mut withheld } else { &mut known }.insert((r.author_peer, *vid), i);
                } else if (applied || unrelayed(r)) && !settled.contains(&i) && !(host && r.hlc > batch.as_of) {
                    order.push(i);
                }
            }
            order.sort_by_key(|&i| records[i].hlc);
            // #783: author 自身の record で、 版数が取り直す前の cursor 以下の物を、 今初めて載せる (差分で受けていれば
            // 当たらない = ここに居ない)。 下の受け手の `cursor[author]` はもうその版数を越えているかもしれない
            late_relay = host
                && cursor_before > Hlc::ZERO
                && order.iter().any(|&i| {
                    let r = &records[i];
                    r.author_peer == author && r.hlc <= cursor_before && !matches!(r.op, DecodedOp::Vocab { .. })
                });
            for i in order {
                let r = &records[i];
                if (!withheld.is_empty() || !known.is_empty())
                    && let Some(vid) = self.vocab_of(r)
                    && let Some(v) = withheld.remove(&(r.author_peer, vid)).or_else(|| known.remove(&(r.author_peer, vid)))
                {
                    relayed |= self.engine.relay_record(&WireRecord { hlc: r.hlc, ..records[v].clone() });
                }
                relayed |= self.engine.relay_record(r);
            }
            let mut rest: Vec<usize> = withheld.into_values().collect();
            rest.sort_unstable();
            for v in rest {
                relayed |= self.engine.relay_record(&WireRecord { hlc: batch.as_of, ..records[v].clone() });
            }
            // 載せた record を ring に写し終えてから、 配るのを通す
            if relayed && relaying.is_some() {
                *self.state_relay_owner.lock().unwrap() = Some(std::thread::current().id());
                let _ = self.engine.oplog_sync();
                *self.state_relay_owner.lock().unwrap() = None;
            }
        }
        drop(relaying);

        // pull_once と同じ barrier: 派生 state (eidmap / vocabmap / tables) が
        // durable になる前に cursor を進めない。
        // #755: 1 件も当たらなかった state でも、 派生 state に書き出していない変化があれば通す (pull_once と同じ)
        let derived = !batch.records.is_empty() && self.engine.sync_state_dirty();
        if (outcome.applied > 0 || derived) && !self.persist_applied_state(link) {
            return Some(BootstrapOutcome { outcome, swept: 0, as_of: batch.as_of });
        }

        let mut swept = 0usize;
        if batch.complete {
            let covered: std::collections::HashSet<u32> = batch
                .records
                .iter()
                .filter_map(|r| match &r.op {
                    DecodedOp::Tie { eid, .. }
                    | DecodedOp::Untie { eid, .. }
                    | DecodedOp::Delete { eid }
                    | DecodedOp::Content { eid, .. }
                    | DecodedOp::TieNamed { eid, .. }
                    | DecodedOp::TieLeaf { eid, .. }
                    | DecodedOp::TieRef { eid, .. } => {
                        // #761: author の行の record だけ数える。 author の state には、 author が他の peer の行に書いた cell
                        // も入る (宛名はその行の世界番号)。 番号 (local) だけで数えると、 同じ番号の author の消した行が
                        // 「state にある」 ことになって掃除されない
                        //
                        // #766: author の state の Untie は author の生きている行の外した cell (自分の行なら数える = cell が
                        // 全部外れた行も、 生きていれば残す)、 Delete は author が消した他の peer の行。 他の peer の行宛ての
                        // Untie / Delete は上の理由で数えない
                        //
                        // #784 / #800: author の行の Delete は数える = 上でその削除の版数で消してあり、 掃除が今の時刻で消し直さない
                        // (今の時刻の削除は、 その削除の後に同じ名前で足された行まで消す)。 author の state は、 他の peer が消した
                        // author の行の削除も author の record で運ぶ (#923 の残り)
                        (enchudb_oplog::eid_peer(*eid) == author).then(|| enchudb_oplog::eid_local(*eid))
                    }
                    // #178: 行の state ではない (state 転写には現れない)
                    DecodedOp::Commit | DecodedOp::Vocab { .. } | DecodedOp::Alias { .. } => None,
                })
                .collect();
            for (foreign_local, local) in self.engine.translated_locals_of(author) {
                if covered.contains(&foreign_local) {
                    continue;
                }
                // #782: もう消えている行 (生きていなくて、 削除の版数がある) は消し直さない。 author が前に消して、 その削除が
                // もう届いている行は state に無くて当たり前で、 掃除がする事は無い。 前は state を取り直すたびに今の時刻の
                // 新しい Delete で消し直していて、 その行の名前の削除の時刻が上がり (#551)、 前の削除の後に同じ名前で足し直された
                // 行 (新しいデッキ) が、 掃除の Delete を受けた peer で消えた。 削除の版数の無い、 生きていない slot は今までどおり
                // 消す (版数を置いて、 後から届く古い書き込みで行ができないようにする)。 生きていて何も当たっていない行は下 (#923)
                // #731: 翻訳した行の場所の今の住人の eid で (アプリの入口の `is_live` / `delete` は世代を照合する。 世代 0 の eid では
                // 使い回した場所に載った行を生きていないと読み、 消さずに数えだけ進めた)
                let row = self.engine.slot_eid(local);
                let live = self.engine.is_live(row);
                if !live && self.engine.tombstone_hlc(row) != Hlc::ZERO {
                    continue;
                }
                // #923: 何も当たっていない生きた行 (値も版数のある cell も削除の版数も無い = Ref の解決で的として払い出しただけ) は
                // 消さない。 author の state にある Ref の的が state に無いのは、 author が持つその行に中身が無いから (他の peer が
                // 消した / 中身を書いていない) で、 author が消した証ではない (author の削除は state の Delete で運ぶ、 #784)。 前は
                // 今の時刻の新しい Delete で消して配り、 他の peer の時計で消えていた行では、 より新しい削除として名前の削除優先 (#551)
                // を通り、 その削除の後に同じ名前で足した行を受け手以外の全員で消した。 中身の無い生きた行では author の行が消えた。
                // 他の peer の削除は、 その peer の差分 / state (#766) で届く
                if live && self.engine.slot_untouched(local) {
                    continue;
                }
                self.engine.delete(row);
                swept += 1;
            }
        }

        // cursor := max(現行, as_of)。 進んだら永続 + pull-as-ack (#149) も記録。
        // #216: StateBatch は author 単一なので author の entry のみ前進させ、
        // ack は author 別 cursor の vector を送る (pull_once と同じ)。
        // #226: cursor が住むのは **link** の下 — 以降その author を追うのは link
        // からの差分 pull なので、 author の下に書いても誰も見ない。
        let self_peer = self.engine.peer_id();
        let (advanced, cursors) = {
            let mut guard = self.last_pulled.lock().unwrap();
            let link_map = guard.entry(link).or_default();
            let cur = link_map.entry(author).or_insert(Hlc::ZERO);
            let advanced = if batch.as_of > *cur {
                *cur = batch.as_of;
                true
            } else {
                false
            };
            let cursors: Vec<(PeerId, Hlc)> = link_map.iter().map(|(a, h)| (*a, *h)).collect();
            (advanced, cursors)
        };
        if advanced {
            self.save_cursors();
            // #227: relay なら下流の消化で丸めてから ack する。
            let cursors = self.cap_ack_by_downstream(cursors);
            self.transport.record_pull_ack_multi(link, self_peer, &cursors);
            // 列の履歴: 取り直しの前の cursor から `as_of` までの author の書き込みは届いていないことがある (state は今の値だけ)。
            // 宣言した列の始まりを `as_of` へ進める (それより前の時点は答えない)
            self.engine.history_restart_at(batch.as_of);
        }
        // #783 (ホストだけ): 取り直した state が、 自分の `cursor[author]` 以下の版数の record を載せた (書き手が WAL に載せられずに
        // 落として、 その後の record を先に配っていた、 など)。 下の受け手は書き手ごとの cursor より後しか受けないので、 その
        // record は ring に載っても配られない。 author の floor を今の cursor (= as_of) に上げて、 下の受け手に抜けを知らせる
        // (受け手は、 このホストの持つ author の state を取り直す)。 上げるのは cursor を進めた後 (受け手が取り直す state の
        // as_of = この cursor が、 floor に届いているように)
        if late_relay {
            let cur = self.last_pulled.lock().unwrap().get(&link).and_then(|m| m.get(&author)).copied().unwrap_or(Hlc::ZERO);
            if self.engine.raise_history_floor(author, cur) {
                self.late_state_floors.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        // #226: relay が bootstrap で新しい author を取り込んだ → その author の
        // 配布元としても名乗る (opt-in 済みなら)。
        self.refresh_state_providers();

        Some(BootstrapOutcome { outcome, swept, as_of: batch.as_of })
    }

    /// record が指す語の番号 (書き手 `author_peer` の空間): Tag の列の `Tie` と、 名前で運ぶ Tag / Leaf の `TieNamed`。 語を
    /// 指さない record は None。 中継が、 載せる Tie の前にその語の Vocab を載せるために見る (#769 / #780)。
    fn vocab_of(&self, r: &WireRecord) -> Option<u32> {
        match &r.op {
            DecodedOp::Tie { himo_id, value, .. }
                if self.engine.value_type_at(*himo_id as usize) == Some(enchudb_engine::ValueType::Tag) =>
            {
                u32::try_from(*value).ok()
            }
            DecodedOp::TieNamed { himo_kind, value, .. }
                if *himo_kind == enchudb_engine::ValueType::Tag as u8 || *himo_kind == enchudb_engine::ValueType::Leaf as u8 =>
            {
                u32::try_from(*value).ok()
            }
            _ => None,
        }
    }

    /// #762: ホストでない中継が取り直した state のうち、 **当てずに差分に任せる** record を外した列 (外す物が無ければ None)。
    ///
    /// 外すのは、 書き手 `author` 自身の record (`author_peer` も版数の時計も `author`) で、 版数が取り直した後の
    /// `cursor[link][author]` (= max(今の cursor, `as_of`)) より後の物 = 書き手が state を作っている間に書いた cell。 その record は
    /// cursor より後なので、 差分で必ず届き、 そこで当たって載る (書き手ごとに HLC の昇順)。 state から当てて載せると、 下の
    /// 受け手の `cursor[author]` が `as_of` を越え、 同じ間に書かれて state に入らなかった (走査の済んだ cell の) record が、
    /// 後で差分で届いて載っても cursor の手前で落ちる (#753 の形 1 の、 中継の版)。
    ///
    /// #825 / #786: **別の peer k の時計の版数**の record (書き手の行を k が書き換えた cell。 `author_peer` は書き手か、 Tag の
    /// 書き手の語彙に無い語なら k = #711) も、 k の元の record が `link` の差分で届く時は外す。 当てて載せると、 自分は k の record を
    /// そこまで受けていないのに、 下の受け手の cursor がその版数まで進む:
    /// - `author_peer` が k の record → 下の `cursor[k]` が進み、 k がそれより前に書いて自分にまだ届いていない record が、 後で
    ///   差分で届いて載っても落ちる。 外すのは、 版数が自分の `cursor[link][k]` より後の物
    /// - `author_peer` が書き手の record → 下の `cursor[author]` が進む。 外すのは、 版数が取り直した後の `cursor[link][author]`
    ///   より後の物 (それ以下なら、 書き手の record はもうそこまで載せてある)
    ///
    /// 「差分で届く」 と見るのは、 `link` から k の record を受けたことがあり (`cursor[link][k]` がある)、 版数がその cursor より後で、
    /// `link` が広告する k の floor (回収した record の最大) より後の時。 k の元の record は、 k 自身の順 (HLC の昇順) で届いて
    /// 当たって載る。 それ以外 (`link` が k の record を運ばない / もう回収した / cursor がもう越えている) は、 state の他に届く道が
    /// 無いので今までどおり当てて載せる (`author_peer` が書き手で版数が cursor より後なら、 #786 の越えが残る)。 自分の時計の
    /// 版数の record (自分が書いた cell) は外さない
    ///
    /// 外した Vocab を、 残した Tie が指す時 (同じ語を持つ古い cell。 Vocab は state の中で語ごとに 1 回、 最初に出た cell の
    /// 版数で出る) は、 その Vocab を Tie の版数に付け替えて Tie の前に残す (語の写像は版数によらない。 state の record は
    /// 書き手が署名していない合成なので、 付け替えても同じ意味)。
    fn records_left_to_the_diff(
        &self,
        link: PeerId,
        author: PeerId,
        batch: &enchudb_engine::transport::StateBatch,
        relay: bool,
    ) -> Option<Vec<WireRecord>> {
        if !relay {
            return None;
        }
        let cursors: std::collections::HashMap<PeerId, Hlc> =
            self.last_pulled.lock().unwrap().get(&link).cloned().unwrap_or_default();
        let resume = cursors.get(&author).copied().unwrap_or(Hlc::ZERO).max(batch.as_of);
        let self_peer = self.engine.peer_id();
        // `link` が広告する、 回収した record の最大 (書き手ごと。 書き手の分からない下限は全員に効く)
        let floors = self.transport.history_floor_multi(link);
        let scalar_floor = self.transport.history_floor(link);
        let floor_of = |k: PeerId| match &floors {
            Some(f) => f.iter().filter(|(a, _)| *a == k || *a == u32::MAX).map(|(_, h)| *h).max().unwrap_or(Hlc::ZERO),
            None => scalar_floor.unwrap_or(Hlc::ZERO),
        };
        let left = |r: &WireRecord| {
            let k = r.hlc.peer;
            if k == author {
                return r.author_peer == author && r.hlc > resume;
            }
            if k == self_peer || !(r.author_peer == k || (r.author_peer == author && r.hlc > resume)) {
                return false;
            }
            cursors.get(&k).is_some_and(|c| r.hlc > *c) && r.hlc > floor_of(k)
        };
        if !batch.records.iter().any(left) {
            return None;
        }
        let mut kept: Vec<WireRecord> = Vec::with_capacity(batch.records.len());
        // 外した Vocab ((書き手, vid) → record)
        let mut vocab: std::collections::HashMap<(PeerId, u32), &WireRecord> = std::collections::HashMap::new();
        for r in &batch.records {
            if left(r) {
                if let DecodedOp::Vocab { vid, .. } = &r.op {
                    vocab.insert((r.author_peer, *vid), r);
                }
                continue;
            }
            if !vocab.is_empty()
                && let DecodedOp::Tie { himo_id, value, .. } = &r.op
                && self.engine.value_type_at(*himo_id as usize) == Some(enchudb_engine::ValueType::Tag)
                && let Ok(vid) = u32::try_from(*value)
                && let Some(v) = vocab.remove(&(r.author_peer, vid))
            {
                kept.push(WireRecord { hlc: r.hlc, ..v.clone() });
            }
            kept.push(r.clone());
        }
        Some(kept)
    }

    /// #830: 中継が載せうる record (`relay_accepted` = 当てようとした record) の中に、 同じ (書き手, 版数) の物が 2 つ以上あるか。
    fn has_same_version_group(records: &[WireRecord], relay_accepted: &[(usize, bool)]) -> bool {
        let mut keys: Vec<(PeerId, Hlc)> = relay_accepted.iter().map(|&(i, _)| (records[i].author_peer, records[i].hlc)).collect();
        keys.sort_unstable();
        keys.windows(2).any(|w| w[0] == w[1])
    }

    /// 指定 peer から未取得レコードを 1 回 pull して本体に apply。
    /// request4: `pull_as(self_peer, from, since)` 経由で broadcast log +
    /// (from, self_peer) targeted log を両方拾う。 partial sync 対応 transport
    /// (InMemoryTransport 等) では targeted 経由の per-peer record も受信できる。
    pub fn pull_once(&self, from: PeerId) -> SyncOutcome {
        // #216: cursor は link × author の vector — relay の stream は複数 author の
        // merge で HLC 非単調なので、 scalar cursor は relay された古い HLC の
        // record を永久に落とす (silent data loss)。 author substream は単調なので
        // author 粒度の cursor が健全。
        let since: Vec<(PeerId, Hlc)> = {
            let guard = self.last_pulled.lock().unwrap();
            guard
                .get(&from)
                .map(|m| m.iter().map(|(a, h)| (*a, *h)).collect())
                .unwrap_or_default()
        };
        let self_peer = self.engine.peer_id();
        let floors_multi = self.transport.history_floor_multi(from);
        let floor = self.transport.history_floor(from);

        // #140: publisher が広告した履歴の下限より自分の cursor が古いなら、 差分では
        // 埋められない穴がある。 部分履歴をそのまま適用すると store が黙って不完全に
        // なる (削除 record を取りこぼせば削除済み entity が復活する) ので、 **何も
        // 適用せず** truncation を通知して caller に bootstrap を促す。
        //
        // cursor が floor 以上なら、 落ちた分は既に自分が consume 済みなので安全。
        //
        // #216: author 別 floor が広告されていればそちらで判定する —
        // `cursor[a] < effective_floor[a]` の author がいる時だけ truncation。
        // scalar floor に対する min 判定は、 relay 混在 ring の定常運転 (relay 自身の
        // row の cursor は古いまま、 中継分の reclaim で floor が上がる) で恒常
        // false positive になる。 未知 author (cursor 無し = ZERO) の floor entry も
        // truncation — その author の履歴の一部は受け取る前に消えている。
        //
        // `(u32::MAX, h)` entry = 無帰属 baseline (legacy scalar 由来、 全 author への
        // 下限として畳み込む)。 これを分けずに scalar max へ落とすと、 legacy floor を
        // 持つ既存 DB で per-author 判定が一生有効化されない (review 指摘)。
        let baseline = floors_multi
            .as_ref()
            .and_then(|f| f.iter().find(|(a, _)| *a == u32::MAX).map(|(_, h)| *h))
            .unwrap_or(Hlc::ZERO);
        let mut truncated_authors: Vec<PeerId> = Vec::new();
        let truncated_by_floor = if let Some(floors) = &floors_multi {
            let cursor_of_a = |a: PeerId| {
                since
                    .iter()
                    .find(|(p, _)| *p == a)
                    .map(|(_, h)| *h)
                    .unwrap_or(Hlc::ZERO)
            };
            let violates = |a: PeerId| {
                let f = floors
                    .iter()
                    .find(|(p, _)| *p == a)
                    .map(|(_, h)| *h)
                    .unwrap_or(Hlc::ZERO);
                cursor_of_a(a) < f.max(baseline)
            };
            // #226: どの author が穴を空けたかを caller に渡す — relay link には
            // 複数 author の stream が乗るので、 bool だけでは bootstrap 対象が
            // 決まらない。
            for (a, _) in floors.iter().filter(|(a, _)| *a != u32::MAX) {
                if violates(*a) && !truncated_authors.contains(a) {
                    truncated_authors.push(*a);
                }
            }
            for (a, _) in since.iter() {
                if violates(*a) && !truncated_authors.contains(a) {
                    truncated_authors.push(*a);
                }
            }
            // 初回 pull (cursor 無し) で reclaim 済み link → 従来どおり truncation
            // (baseline-only の floor では上の走査対象が無いので明示する。 author を
            // 特定できないので `truncated_authors` は空のまま = 広域 truncation)。
            let fresh_puller = since.is_empty() && !floors.is_empty();
            fresh_puller || !truncated_authors.is_empty()
        } else if let Some(floor) = floor {
            // scalar floor は author を判別できない → 広域 truncation。
            let link_min = since.iter().map(|(_, h)| *h).min().unwrap_or(Hlc::ZERO);
            link_min < floor
        } else {
            false
        };
        if truncated_by_floor {
            self.truncated_pulls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return SyncOutcome {
                history_truncated: true,
                truncated_authors,
                ..SyncOutcome::default()
            };
        }

        let fetched = self.transport.pull_as_multi(self_peer, from, &since);
        // ホストの形: 全部の書き手が出し終え、 全部の受け手が受け終えた線より前の削除の記録は、 もう誰も要らない (`HOST_PLAN.md`)。
        // **この返事を当てる前に**忘れる: 返事にはホストが線で忘れた後に受けた record (線より前の作成) が入りうる。 忘れずに当てると、
        // 忘れた後に当てたホストと答えが割れる。 線は時計にも入れる (以後の自分の書き込みは線より後)
        if let Some(line) = self.transport.forget_horizon(from) {
            if let Some(wal) = self.engine.oplog_arc() {
                wal.observe_hlc(line);
            }
            {
                let mut seen = self.forget_seen.lock().unwrap();
                *seen = (*seen).max(line);
            }
            if self.engine.forget_deletes_before(line) > 0 {
                let _ = self.engine.persist_sync_state();
            }
            // 列の履歴: 同じ線が全 peer の受け取り済みの線 (確定の線)。 返事を当てる前に置く (返事の中の線より前の record は、 ホストでも
            // 線を置いた後に当てた遅い書き込み: 同じく確定した区間を変えない)
            self.engine.set_history_received_line(line);
        }
        // 列の履歴: ホストが配った、 古い履歴を捨てる求め (min(求め, 線) で捨てる)
        let trims = self.transport.history_trims(from);
        if !trims.is_empty() {
            self.engine.apply_history_trim_requests(&trims);
        }
        // #216: default 実装 transport (全量 fetch fallback) 向けの受信側 filter。
        // per-author filter 済み transport (InMemory) では素通り。
        let cursor_of = |author: PeerId| {
            since
                .iter()
                .find(|(p, _)| *p == author)
                .map(|(_, h)| *h)
                .unwrap_or(Hlc::ZERO)
        };
        let records: Vec<WireRecord> = fetched
            .into_iter()
            .filter(|r| r.hlc > cursor_of(r.author_peer))
            .collect();

        // #216: 新 author の record が「reclaim 済みの link」に現れた場合、 その
        // author の古い record は既に ring から落ちている可能性がある。 適用と
        // cursor 前進は行った上で truncation を通知し、 app に当該 author の
        // bootstrap を促す — 次回以降は author が map に載るので clean diff に戻る。
        // 発火条件は 2 つ:
        // - scalar floor しか無い link (author 別に判別できない → 保守的に全新 author)
        // - author 別 floor に無帰属 baseline (legacy) がある link (baseline 以前の
        //   purge は帰属不明 → 新 author の過去分が消えていても entry に現れない)
        // author 別 floor のみ (baseline 無し) なら、 entry のある新 author は
        // pre-fetch 判定が拾い、 entry の無い新 author は reclaim されていない =
        // clean なので flag 不要。
        let mut new_authors: Vec<PeerId> = Vec::new();
        if (floors_multi.is_none() && floor.is_some()) || baseline > Hlc::ZERO {
            for r in &records {
                if !since.iter().any(|(p, _)| *p == r.author_peer)
                    && !new_authors.contains(&r.author_peer)
                {
                    new_authors.push(r.author_peer);
                }
            }
        }
        let new_author_on_reclaimed_link = !new_authors.is_empty();
        let gossip = self.engine.gossip_remote_apply();
        let mut relay_accepted: Vec<(usize, bool)> = Vec::new();
        let mut outcome =
            self.apply_records_impl(&records, gossip.then_some(&mut relay_accepted));
        if new_author_on_reclaimed_link {
            outcome.history_truncated = true;
            // #226: この経路は author を特定できる (新規に現れた author そのもの)。
            outcome.truncated_authors = new_authors;
            self.truncated_pulls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }

        // #209: relay (gossip) — accept した record を**原型のまま** (原 eid / 原
        // value / 原 HLC / 原署名) 自分の WAL へ。 翻訳後の姿を relay すると
        // direct 経路との混在で row 重複 / vocab 写像汚染になる。 append は
        // barrier より前: crash で append が飛んでも cursor 未前進なら再 pull で
        // 再適用+再判定される。 既知の狭い窓 (apply 済み・append 前の crash で
        // 当該 record が relay stream から漏れる) は #209 に記録済み — 下流の
        // 回収路は author 直 bootstrap。
        //
        // #698: ホストは LWW で負けた record も載せる ([`Syncer::set_host`])。 batch の順のまま 1 回で載せる (書き手ごとに HLC の
        // 昇順 = 途中まで載った所で client が pull しても、 その書き手の cursor は載った所までしか進まない)。 負けた record は、
        // cursor が進まずに届き直した時に 2 度載せない (`relay_held`)。 当たった record は今までどおり必ず載せる。
        // 容量で断った record の後ろの同じ書き手の record は、 そもそも当てていない (#754、 `apply_records_impl`)
        //
        // #780: 登録済みの Vocab (当たらなかった)。 ホストは他の当たらなかった record と同じに載せる (受けた record の全部)。
        // ホストでない中継は、 後ろの**載せる Tie が指す物**を載せる (当たった Tie 1 つにつき高々 1 つ = 閉路の反響は今までどおり
        // Tie の LWW で止まる)。 中継の流れでも、 Tag の Tie の前には必ずその語の Vocab がある
        //
        // #823: 指す Tie が**この batch に無い** Vocab も載せる。 Vocab と Tie は別の pull に分かれて届きうる (Tie だけ容量で断った
        // = #754 / 書き手の bridge がその間で切れた / その間に pull した)。 前は載せずに cursor が Vocab を越え、 次の pull の Tie が
        // Vocab なしで載った (写像を持たない下の受け手は Tie を翻訳できずに捨てる)。 載せないのは、 指す record がこの batch に
        // あって、 どれも当たらなかった物だけ (届き直し・閉路の反響 = 下の受け手に要る Tie が無い)。 載せる場所は Vocab 自身の
        // 位置 (書き手ごとに HLC の昇順のまま = 途中まで載った所を受けた下の受け手の cursor が、 後で載る Vocab を越えない)。
        // cursor が進まずに届き直した時 (断った Tie の手前で止まっている間) は 2 度載せない (`relay_held`、 ホストと同じ)
        let host = gossip && self.is_host();
        let mut relayed = 0usize;
        // #830: ホストでない中継が、 同じ (書き手, 版数) の record を 2 つ以上載せる batch (上流が state で載せた組: Tag の cell の
        // Vocab と Tie、 版数の無い cell の `as_of`) は、 載せて ring に写し終えるまで自分の ring を配らない (state の道
        // `bootstrap_pull_via` と同じ、 #762)。 1 つずつ載せている間に WAL が書き出されて (consumer の周期 / 他の thread の
        // `oplog_sync`) 組の前半だけが ring に写り、 そこを配ると、 受け手の `cursor[書き手]` がその版数に進んで、 後から載る
        // 後半が `hlc > cursor` を通らなかった。 組の無い batch (ふつうの差分) は止めない (書き手ごとに版数の昇順で載る)
        let relaying = (gossip && !host && Self::has_same_version_group(&records, &relay_accepted))
            .then(|| self.state_relay.write().unwrap_or_else(|p| p.into_inner()));
        if gossip {
            let mut held = self.relay_held.lock().unwrap();
            let held = held.entry(from).or_default();
            // ホストでない中継: 載せる登録済みの Vocab。 `records` の中の位置 → 指す record がこの batch にあるか
            let mut known: std::collections::HashMap<usize, bool> = std::collections::HashMap::new();
            if !host {
                // (書き手, 番号) → 後ろにその語を指す record があり、 当たった物があるか
                let mut pointed: std::collections::HashMap<(PeerId, u32), bool> = std::collections::HashMap::new();
                for &(i, applied) in relay_accepted.iter().rev() {
                    let r = &records[i];
                    if let DecodedOp::Vocab { vid, .. } = &r.op {
                        if !applied {
                            match pointed.get(&(r.author_peer, *vid)) {
                                Some(false) => {}
                                at => {
                                    known.insert(i, at.is_some());
                                }
                            }
                        }
                    } else if let Some(vid) = self.vocab_of(r) {
                        *pointed.entry((r.author_peer, vid)).or_insert(false) |= applied;
                    }
                }
            }
            for &(i, applied) in &relay_accepted {
                let r = &records[i];
                let key = (r.author_peer, r.hlc);
                if !applied && !host {
                    if let Some(&pointed) = known.get(&i)
                        && (pointed || !held.contains(&key))
                        && self.engine.relay_record(r)
                    {
                        relayed += 1;
                        if !pointed {
                            held.insert(key);
                        }
                    }
                    continue;
                }
                if !applied && held.contains(&key) {
                    continue;
                }
                if self.engine.relay_record(r) {
                    relayed += 1;
                    if host {
                        held.insert(key);
                    }
                }
            }
        }
        // #830: 載せた組を ring に写し終えてから、 配るのを通す
        if relaying.is_some() && relayed > 0 {
            *self.state_relay_owner.lock().unwrap() = Some(std::thread::current().id());
            let _ = self.engine.oplog_sync();
            *self.state_relay_owner.lock().unwrap() = None;
        }
        drop(relaying);

        // **cursor は、 それが消費した state より先に durable になってはいけない。**
        //
        // 適用は cell (mmap) のほかに 3 つの派生 state を動かす: `.tables` の
        // next_local、 `.eidmap` の entity 写像、 `.vocabmap` の text 写像。 後ろ 2 つは
        // memory から消えると復元手段が無い (受信 op は自分の WAL に残らない)。
        //
        // 先に cursor を落とすと「cursor は消費済みと言うが写像は無い」が確定し、
        // 差分 pull では**二度と埋まらない** (cursor が越えているので当該 record は
        // 再配送されない)。 実地では text cell に無関係な文字列が入り、 相手が消した
        // 行がこちらで生き残った。
        //
        // caller 側では直せない — `pull_once` が return した時点で cursor は既に
        // 落ちているため。 だから barrier はここに置く。 失敗したら cursor を進めず、
        // 次の pull で同じ record を再適用する (apply は冪等: LWW と `get_or_insert`)。
        //
        // 条件が `applied > 0` なのは、 何も書いていない pull で fsync しないため。
        // 「写像だけ確保して drop した」 record (例: ref の target が引けない Tie) は
        // 未永続の slot を残しうるが、 その slot には何も書かれていないので crash で
        // 失われても **leak であって破損ではない** (次に同じ entity が来たら別 slot に
        // 張り直る)。
        //
        // #698: ホストが負けた record だけを載せた batch (applied = 0) も通す。 負けた名前のカードは束ねた写像を作っていて、
        // 中継の record は WAL の再生で当て直される (`replay_relayed_op` は名前で束ねない) ので、 写像が残っていないと
        // 再生が新しい行を払い出す
        //
        // #755: ホストでない peer も同じ。 1 件も当たらなかった batch でも、 派生 state に書き出していない変化があれば通す
        // (負けた名前のカードが束ねた写像は、 その世界番号宛ての後の record を自分の行に結ぶのに要る。 cursor が先に進むと、
        // 落ちた後は名前のカードがもう届かない = 後の record が名前の無い別の行になる)。 record の無い pull と、 変化の無い batch は
        // 今までどおり何も書かない
        let derived = !records.is_empty() && self.engine.sync_state_dirty();
        if (outcome.applied > 0 || (host && relayed > 0) || derived)
            && !self.persist_applied_state(from)
        {
            return outcome;
        }

        // last_pulled を進める(空 pull でも既存のままで OK)。 進んだら disk に保存。
        // #78 (0.9.0): reject (署名/ACL) された record を cursor が越えない。
        // 旧実装は reject 込みで max HLC まで前進し、 pubkey 登録との race 窓の
        // record が永久に再配送されない silent gap を作っていた。 reject があった
        // 場合は「最小 reject HLC 未満の accepted record」までしか進めない
        // (= reject 分は次回 pull で再配送・再検証される)。
        // #216: 前進は author 別。 minrej は batch 全体の scalar を全 author に
        // 適用する (author を跨いで保守側に倒すだけ — reject は稀な例外経路)。
        //
        // #219: **ここが 「受け取った = 消化した」 を仮定している唯一の点**。
        // publisher 側の `SubscriptionFilter` が落とした record は、 そもそも
        // `records` に現れないまま同 author の後続 record が cursor を押し上げるので、
        // 差分 pull では二度と届かない。 cursor は author 粒度で、 scope 粒度ではない。
        // 契約と回復手段は `SubscriptionFilter` の doc を参照。
        let mut advanced = false;
        {
            let mut guard = self.last_pulled.lock().unwrap();
            let link = guard.entry(from).or_default();
            for r in &records {
                if let Some(minrej) = outcome.min_rejected_hlc {
                    if r.hlc >= minrej {
                        continue;
                    }
                }
                let cur = link.entry(r.author_peer).or_insert(Hlc::ZERO);
                if r.hlc > *cur {
                    *cur = r.hlc;
                    advanced = true;
                }
            }
        }
        if advanced {
            self.save_cursors();
        }
        if gossip {
            // cursor が越えた record はもう届かない (当てる前に cursor で落ちる)
            let guard = self.last_pulled.lock().unwrap();
            let link = guard.get(&from);
            let cursor = |a: PeerId| link.and_then(|m| m.get(&a)).copied().unwrap_or(Hlc::ZERO);
            if let Some(held) = self.relay_held.lock().unwrap().get_mut(&from) {
                held.retain(|(a, h)| *h > cursor(*a));
            }
        }

        // #149: 確定 cursor を pull-as-ack として transport に記録する。 cursor は
        // 上の durable barrier を通過した後にしか前進しないので、 そのまま
        // 「ここまで消化済み」の到達証明として使える。 truncation / persist 失敗の
        // early return はここに来ない (= 未消化の cursor を ack しない)。
        // 空 pull でも既存 cursor を再記録する — author 側が ack 状態を失っても、
        // pull が回っている限り watermark が自然回復する。
        //
        // #216: ack は author 別 cursor の **vector** をそのまま送る。 publisher 側は
        // `ack_sync_up_to_cursors` の per-row 述語で消化を判定する — relay 混在
        // ring では relayed row の消化は vector でしか証明できない (scalar min は
        // 未知 author の row を消化済みと誤判定する over-ack)。 vector を運べない
        // transport は default 実装が author=link の entry だけを scalar 経路に
        // 落とす (保守側、 relay 経路の reclaim は回らない)。
        let cursors: Vec<(PeerId, Hlc)> = {
            let guard = self.last_pulled.lock().unwrap();
            guard
                .get(&from)
                .map(|m| m.iter().map(|(a, h)| (*a, *h)).collect())
                .unwrap_or_default()
        };
        let cursors = self.cap_ack_by_downstream(cursors);
        if !cursors.is_empty() {
            self.transport.record_pull_ack_multi(from, self_peer, &cursors);
        }

        // #226: relay が新しい author を取り込んだら、 その author の state 配布元
        // としても名乗る (`serve_state` で opt-in 済みなら)。
        self.refresh_state_providers();

        outcome
    }

    /// #227: **transitive watermark** — relay が上流に返す ack を、 自分の下流が
    /// 消化し切った位置で丸める。
    ///
    /// pull-as-ack (#149) は「自分が apply した位置」を author に返す。 1-hop なら
    /// それが消化証明そのものだが、 **relay では「配った」でしかない**。 reclaim の
    /// 安全条件は「全 follower が apply し切った」なので、 relay が配った直後に
    /// 恒久消失すると author は履歴を捨て、 下流は永久欠落する (#191 の裏返しで
    /// 1 段深い)。
    ///
    /// `ack[a] = min(自分の cursor[a], 下流全員が消化し切った位置[a])`。 tree の
    /// どの深さでも規則は同じ (「直接の下流の min」) なので、 hop を跨いで
    /// transitive に成立する。 reclaim が遅れるのは正しいトレードオフ (ring 圧力は
    /// 50% gate 側で調整する)。
    ///
    /// 丸めるのは **relay (gossip) の時だけ**:
    /// - 非 relay は他 author の row を転送しないので、 下流がそれを待つはずが無い
    /// - 下流ゼロ (`sync_delivered_cursors` = `None`) の葉ノードで丸めると、
    ///   author の reclaim を永久に止める
    ///
    /// 既知の縮退 (どれも「欠落」ではなく「reclaim 遅延」側):
    /// - SubscriptionFilter で一部 author しか見ない下流がいると、 その row で
    ///   `ack_sync_prefix` が止まり watermark が上がらない → 上流への ack も
    ///   上がらない。 根は #219
    /// - 下流が恒久消失すると ack が固定される。 author 側で dead follower が
    ///   watermark を固定するのと同じ性質で、 新しい露出ではない
    /// - 「pull はしたが 1 件も消化していない下流」は `_sync_peers` に現れないので
    ///   丸めが効かない (#227 に記録)。 受け皿は floor + bootstrap (#140/#226)
    fn cap_ack_by_downstream(&self, cursors: Vec<(PeerId, Hlc)>) -> Vec<(PeerId, Hlc)> {
        if !self.engine.gossip_remote_apply() || self.is_host() {
            return cursors;
        }
        let Some(delivered) = self.engine.sync_delivered_cursors() else {
            return cursors;
        };
        cursors
            .into_iter()
            .map(|(author, hlc)| {
                let d = delivered
                    .iter()
                    .find(|(p, _)| *p == author)
                    .map(|(_, h)| *h)
                    .unwrap_or(Hlc::ZERO);
                (author, hlc.min(d))
            })
            .collect()
    }

    /// #216 observability: `pull_once` が `history_truncated` を返した累計回数。
    /// 単調増加しているのに bootstrap 成功が無いなら、 回復経路が塞がっている
    /// (state provider 不在、 または app が bootstrap を呼んでいない)。
    pub fn truncated_pulls(&self) -> u64 {
        self.truncated_pulls.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// #783: ホストが、 取り直した state の中の 「自分の cursor 以下の版数の、 初めて受けた record」 のために、 その書き手の
    /// floor を上げた回数。 上げるたびに、 下の受け手は全員その書き手の state を取り直す。
    pub fn late_state_floors(&self) -> u64 {
        self.late_state_floors.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// 適用した state を durable にする。 失敗したら `false` (= cursor を進めない)。
    ///
    /// 進めないだけで data は memory 上に載っているので、 次の pull で同じ record が
    /// 再配送され再適用される (apply は冪等)。 永続できない状態が続く限り cursor は
    /// 止まったままで、 これは 「黙って先へ進んで欠落を作る」 より望ましい。
    fn persist_applied_state(&self, from: PeerId) -> bool {
        match self.engine.persist_sync_state() {
            Ok(()) => true,
            Err(e) => {
                eprintln!(
                    "[enchudb] sync: persist_sync_state failed ({}), holding pull cursor for \
                     peer {} — the same records will be re-applied on the next pull.",
                    e, from
                );
                false
            }
        }
    }

    /// request4: subscription filter を差し替える (起動時 1 度設定する想定)。
    /// default は `AllRecords` (全送り、 旧 `publish_since` の挙動 = SaaS 用)。
    /// SNS partial sync の caller は自前 struct で `impl SubscriptionFilter` する。
    pub fn set_subscription_filter(&self, filter: Arc<dyn SubscriptionFilter>) {
        *self.subscription_filter.write().unwrap() = filter;
    }

    /// #149: transport に溜まった pull ack を消化し、 ring に圧力があれば reclaim を回す。
    ///
    /// puller が `pull_once` で記録した cursor (HLC) を `ack_sync_up_to_hlc` で
    /// `_sync_peers.consumed_lsn` に写す (= watermark は常に最新)。 ただし
    /// **reclaim は `_sync_ops` の使用率が 50% を超えている時だけ**呼ぶ。
    ///
    /// 履歴は容量が許す限り保持するのが正しい: reclaim すると floor が上がり、
    /// **その author をまだ一度も pull していない follower** (作成直後 / 長期 offline)
    /// は cursor < floor で truncation 行きになる。 bootstrap (#140) が受け皿だが、
    /// 差分で追いつけるならその方が安いので、 reclaim は「容量管理」であって
    /// 「消化済みの掃除」ではない。 eager に回すと、 round 1 個ずれて参加した
    /// follower が即 bootstrap 送りになる (負荷 harness の Phase 2 chaos で実測)。
    ///
    /// `publish_since` の冒頭から自動で呼ばれるので、 app は publish/pull を
    /// 回すだけで良い。 publish しない caller (pull 専用 hub 等) が明示的に
    /// 回せるよう pub。 戻り値は consumed_lsn が前進した peer 数。
    pub fn absorb_pull_acks(&self) -> usize {
        let self_peer = self.engine.peer_id();
        let multi = self.transport.take_pull_acks_multi(self_peer);
        let acks = self.transport.take_pull_acks(self_peer);
        if multi.is_empty() && acks.is_empty() {
            return 0;
        }
        let mut advanced = 0usize;
        // #216: vector ack (author 別 cursor) — relay 混在 ring の完全形。
        for (by, cursors) in multi {
            if by == self_peer {
                continue;
            }
            if let Ok(lsn) = self.engine.ack_sync_up_to_cursors(by, &cursors)
                && lsn > 0
            {
                advanced += 1;
            }
        }
        // scalar ack (vector を運べない transport の退化形) — self-author 行のみの
        // 消化証明として #217 の prefix walk に乗る。
        for (by, cursor) in acks {
            // self row は sync_watermark から除外されるが、 そもそも作らない
            if by == self_peer {
                continue;
            }
            if let Ok(lsn) = self.engine.ack_sync_up_to_hlc(by, cursor)
                && lsn > 0
            {
                advanced += 1;
            }
        }
        if advanced > 0
            && let Some(usage) = self.engine.table_eid_usage("_sync_ops")
            && usage.live * 2 >= usage.capacity
        {
            self.engine.reclaim_sync_ops();
        }
        advanced
    }

    /// 自 peer の commit 済み ops を transport に publish
    /// (source は `_sync_ops` ring — [`Syncer::collect_records_since`] 参照)。
    /// 戻り値は transport に渡した record の数 (broadcast は 1 回分、 peer 別は宛先ごとの和)。 #955: transport が送る前に捨てる位置
    /// ([`Transport::publish_floor`]) を言う時、 その位置以下の record は集めないので数えない (渡した後に transport が捨てた record は
    /// 数える = 実際に送った数とは限らない)。
    ///
    /// request4: transport が `known_peers()` を返すなら **per-peer 経路** (=
    /// `publish_since_for_peer` を全 peer に対して呼ぶのと同じ配り方。 #949: record を
    /// 集めるのは 1 回で、 peer の間で使い回す) で配信。 known_peers が
    /// 空なら **broadcast 経路** (= 旧 `publish_since` の挙動) にフォールバック。
    /// = 既存 caller (broadcast 前提) は API 不変で動く。
    pub fn publish_since(&self, since: Hlc) -> usize {
        // #149: publish の beat で pull ack を消化して reclaim を回す。 absorb →
        // advertise の順序が要: reclaim で上がった floor を同じ beat で広告する。
        self.absorb_pull_acks();
        self.advertise_history_floor();
        let peers = self.transport.known_peers();
        if peers.is_empty() {
            // backward compat: known_peers 未実装 transport (HTTP/WS push 等) は
            // 旧 broadcast 経路。 filter は無視される。
            self.note_published_through();
            let filtered = self.collect_records_since(since);
            // #57: 集めた後にも広告する (engine の bridge は WAL に載らなかった record のために
            // floor を上げてから後続を転写する。 集める前の広告だけだと、 その後続を古い floor と
            // 一緒に配り、 puller の cursor が floor を越えて bootstrap に回らない)
            self.advertise_history_floor();
            let count = filtered.len();
            let self_peer = self.engine.peer_id();
            self.transport.publish(self_peer, filtered);
            return count;
        }
        let self_peer = self.engine.peer_id();
        let peers: Vec<PeerId> = peers.into_iter().filter(|&p| p != self_peer).collect(); // 自分には送らない
        if peers.is_empty() {
            return 0;
        }
        // #949: record を集めるのは beat に 1 回 (前は peer ごとに `publish_since_for_peer` が ring を読み直した)。 伝える → 集める →
        // 広告する の順は `publish_since_for_peer` と同じ。 peer ごとの `SubscriptionFilter` と配らなかった分の記録 (#219) も同じ。
        // #955: filter は beat に 1 回読む (集める前に、 全部を通す filter かを見るため)
        let filter = self.subscription_filter.read().unwrap().clone();
        self.note_published_through();
        let floor = self.publish_floor(&*filter, &peers);
        let mut records = self.collect_records_above(since, &floor);
        self.advertise_history_floor();
        let last = peers.len() - 1;
        let mut total = 0usize;
        for (i, &p) in peers.iter().enumerate() {
            if i == last {
                let filtered = self.pick_for_peer(&*filter, p, std::mem::take(&mut records));
                total += filtered.len();
                self.transport.publish_to(self_peer, p, filtered);
            } else {
                // #955: 最後の宛先の前は借りて渡す (transport が持つなら transport が写す、 `Transport::publish_to_refs`)
                let filtered = self.pick_refs_for_peer(&*filter, p, &records);
                total += filtered.len();
                self.transport.publish_to_refs(self_peer, p, &filtered);
            }
        }
        total
    }

    /// #955: `filter` が全部を通す時だけ、 transport が送る前に捨てる位置 ([`Transport::publish_floor`]) を宛先ごとに聞き、 書き手ごとに
    /// 全部の宛先の最小を返す (答えない宛先がある → 空 = 絞らない。 どこかの宛先の答えに無い書き手は絞らない)。 その位置以下の record は
    /// transport がどの宛先にも送らないので、 集める時に写さない (送る record は同じ)。 落とす record がありうる filter の時は聞かない
    /// (聞いて絞ると、 配らなかった記録 #219 から、 その位置以下の record が消える)。 聞くのと、 集めた record を `publish_to` に渡すのは
    /// 同じ thread で (位置が下がりうる transport は、 thread ごとに聞いた時を控えて、 下がる前に集めた batch を送らない。 review965 F1)。
    fn publish_floor(&self, filter: &dyn SubscriptionFilter, peers: &[PeerId]) -> Vec<(PeerId, Hlc)> {
        if !filter.sends_all() {
            return Vec::new();
        }
        let me = self.engine.peer_id();
        let mut acc: Option<Vec<(PeerId, Hlc)>> = None;
        for &p in peers {
            let Some(f) = self.transport.publish_floor(me, p) else { return Vec::new() };
            acc = Some(match acc {
                None => f,
                Some(a) => a
                    .into_iter()
                    .filter_map(|(x, h)| f.iter().find(|(y, _)| *y == x).map(|(_, g)| (x, h.min(*g))))
                    .collect(),
            });
        }
        acc.unwrap_or_default()
    }

    /// ホストの形: 自分の書き込みがどこまで `_sync_ops` に載っているか ([`Engine::sync_published_through`]) を、 record を集める**前**に
    /// transport に伝える (集めた record がその時刻以下の自分の record を全部含む)。 使わない transport には何もしない
    fn note_published_through(&self) {
        if self.transport.uses_published_through()
            && let Some(t) = self.engine.sync_published_through()
        {
            self.transport.note_published_through(self.engine.peer_id(), t);
        }
    }

    /// #140: 自分の `_sync_ops` が reclaim 済みなら、 配れる履歴の下限を transport に広告する。
    ///
    /// #191: 下限は「reclaim で消えた record の最大 HLC」。 cursor >= floor の puller は
    /// 消えた分を全部消化済みなので差分 pull を続けて良い。 cursor < floor の puller だけが
    /// 差分で埋められない穴を持つ = bootstrap 対象。 reclaim が起きていなければ
    /// 何も広告しない (= 全履歴が配れる)。
    fn advertise_history_floor(&self) {
        // #191: 以前の「生存 record の最小 HLC (空なら Hlc::MAX)」は、 消化完了直後の
        // 正常な cursor (max_reclaimed <= cursor < min_alive) まで gap と誤認し、
        // reclaim 1 回で既追従 follower 全員が bootstrap 行きになっていた。
        //
        // #216: author 別 floor があればそれも広告する (scalar は互換のため常に併記)。
        // relay 混在 ring では scalar floor だけだと「author a の cursor は新しいのに
        // author b の reclaim で恒常 truncation」の false positive が定常運転で出る。
        if let Some(floors) = self.engine.sync_reclaimed_floors()
            && !floors.is_empty()
        {
            self.transport
                .set_history_floor_multi(self.engine.peer_id(), &floors);
            if let Some(max) = floors.iter().map(|(_, h)| *h).max() {
                self.transport.set_history_floor(self.engine.peer_id(), max);
            }
            return;
        }
        if let Some(floor) = self.engine.sync_reclaimed_floor() {
            self.transport.set_history_floor(self.engine.peer_id(), floor);
            return;
        }
        // fallback: fix 前に reclaim してから reopen した既存 DB (floor 未記録)。
        // 正確な下限は失われているので過大側 (min alive / MAX) に倒す —
        // silent gap より余分な bootstrap 誘導の方が安全。
        if !self.engine.sync_history_reclaimed() {
            return;
        }
        // #955: 集める時と同じ読み (`collect_records_since(Hlc::ZERO)` の版数の最小) を、 record を写さずに (書き手, 版数) だけ読んで
        let floor = {
            let _relaying = self.state_relay_gate();
            self.engine.settled_sync_min_hlc(|_, hlc| hlc > Hlc::ZERO)
        };
        let floor = floor.unwrap_or(Hlc { wall: u64::MAX, logical: u32::MAX, peer: u32::MAX });
        self.transport.set_history_floor(self.engine.peer_id(), floor);
    }

    /// #762: 中継が取り直した state を ring に載せている間は読まない (`bootstrap_pull_via` が write で持つ。 載せている thread 自身は通す)。
    fn state_relay_gate(&self) -> Option<std::sync::RwLockReadGuard<'_, ()>> {
        let mine = *self.state_relay_owner.lock().unwrap() == Some(std::thread::current().id());
        (!mine).then(|| self.state_relay.read().unwrap_or_else(|p| p.into_inner()))
    }

    /// 0.8.0: `since` HLC より新しい WireRecord を集める。 `_sync_ops` 経由
    /// (= publish の primary source、 legacy oplog iter fallback は 0.8.0 で
    /// 撤去、 `Syncer::new` で `sync_tables_enabled` チェック済み)。
    fn collect_records_since(&self, since: Hlc) -> Vec<WireRecord> {
        self.collect_records_above(since, &[])
    }

    /// [`Self::collect_records_since`] から、 さらに書き手ごとの位置 `floor` 以下の record を除いた物 (#955: transport が送らずに捨てる
    /// 位置、 [`Self::publish_floor`])。 絞りは (書き手, 版数) だけで決まるので組 (#828 / #830) は割らない。
    fn collect_records_above(&self, since: Hlc, floor: &[(PeerId, Hlc)]) -> Vec<WireRecord> {
        // #216: relay (gossip) の ring は HLC 非単調 — relayed record が原 HLC の
        // まま後から乗るので、 scalar since での間引きは relayed 分を落とす。
        // gossip 有効時は常に全量 collect し、 重複は transport 側の dedupe
        // ((peer, hlc) 一意) に任せる。
        let since = if self.engine.gossip_remote_apply() { Hlc::ZERO } else { since };
        let _relaying = self.state_relay_gate();
        // #828: 同じ (書き手, 版数) の組が ring の端で割れている間、 その組は出さない
        // #949: 版数で絞ってから写す (前は ring の全部の行を写して decode してから絞った)。 絞りは版数だけで決まるので組は割らない
        self.engine.settled_sync_records(|author, hlc| {
            hlc > since && floor.iter().find(|(p, _)| *p == author).is_none_or(|(_, f)| hlc > *f)
        })
    }

    /// request4: `target_peer` 限定で publish。 `SubscriptionFilter::should_send`
    /// で per-peer に絞った record のみを `transport.publish_to(self_peer,
    /// target_peer, ...)` で送る。 戻り値は transport に渡した record の数 ([`Self::publish_since`] と同じ: #955 の
    /// [`Transport::publish_floor`] が言う位置以下は集めないので数えない、 渡した後に transport が捨てた record は数える)。
    ///
    /// SaaS の full sync (= AllRecords filter) では `since` フィルタ後の全 record
    /// を target に送る (= 旧 broadcast 経路の挙動を per-peer 化したもの)。
    /// SNS partial sync では `SubscriptionFilter::should_send` で「target が
    /// 関心ある record か」 を判定してから送る。
    pub fn publish_since_for_peer(&self, target_peer: PeerId, since: Hlc) -> usize {
        let self_peer = self.engine.peer_id();
        let filter = self.subscription_filter.read().unwrap().clone();
        self.note_published_through();
        let floor = self.publish_floor(&*filter, &[target_peer]);
        let collected = self.collect_records_above(since, &floor);
        let filtered = self.pick_for_peer(&*filter, target_peer, collected);
        // #57: 集めた後に広告する (`publish_since` の broadcast 経路と同じ理由)
        self.advertise_history_floor();
        let count = filtered.len();
        self.transport.publish_to(self_peer, target_peer, filtered);
        count
    }

    /// 集めた record のうち `target_peer` に配る物 (`SubscriptionFilter::should_send`、 並びはそのまま)。 配らなかった record は
    /// 書き手ごとの最大版数を覚える (#219)。 `publish_since` は集めた record を peer の間で使い回す (最後の peer は写さずに渡す、 その前の
    /// peer は [`Self::pick_refs_for_peer`])。 全部を通す filter (`SubscriptionFilter::sends_all`) は `should_send` を呼ばずにそのまま返す。
    fn pick_for_peer(&self, filter: &dyn SubscriptionFilter, target_peer: PeerId, records: Vec<WireRecord>) -> Vec<WireRecord> {
        if filter.sends_all() {
            return records;
        }
        let (filtered, dropped): (Vec<WireRecord>, Vec<WireRecord>) =
            records.into_iter().partition(|r| filter.should_send(target_peer, r));
        self.note_suppressed(target_peer, dropped.iter());
        filtered
    }

    /// [`Self::pick_for_peer`] の、 借りて渡す形 (#955)。
    fn pick_refs_for_peer<'a>(
        &self,
        filter: &dyn SubscriptionFilter,
        target_peer: PeerId,
        records: &'a [WireRecord],
    ) -> Vec<&'a WireRecord> {
        if filter.sends_all() {
            return records.iter().collect();
        }
        let (filtered, dropped): (Vec<&WireRecord>, Vec<&WireRecord>) =
            records.iter().partition(|r| filter.should_send(target_peer, r));
        self.note_suppressed(target_peer, dropped.into_iter());
        filtered
    }

    /// `target_peer` に配らなかった record を、 書き手ごとの最大版数で覚える (#219)。
    fn note_suppressed<'a>(&self, target_peer: PeerId, dropped: impl Iterator<Item = &'a WireRecord>) {
        // #219: 落とした record は **puller の cursor が飛び越える** (cursor は
        // 受け取った record の author 別 max HLC で進む) ので、 差分 pull では
        // 二度と届かない。 契約は `SubscriptionFilter` の doc 参照。 ここでは
        // 「誰に何をどこまで配らなかったか」 を author 別に記録して、 少なくとも
        // publisher 側から観測できるようにする。
        let mut suppressed: std::collections::HashMap<PeerId, Hlc> =
            std::collections::HashMap::new();
        for r in dropped {
            let e = suppressed.entry(r.author_peer).or_insert(Hlc::ZERO);
            if r.hlc > *e {
                *e = r.hlc;
            }
            self.suppressed_records
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if !suppressed.is_empty() {
            let mut guard = self.suppressed_since.lock().unwrap();
            let per_target = guard.entry(target_peer).or_default();
            for (author, hlc) in suppressed {
                let e = per_target.entry(author).or_insert(Hlc::ZERO);
                if hlc > *e {
                    *e = hlc;
                }
            }
        }
    }

    /// #219: `SubscriptionFilter` が `target_peer` 向けに落とした record の
    /// **author 別最大 HLC**。 一度も落としていない target は `None`。
    ///
    /// 用途は 「subscription scope を広げるとき、 広げた分の過去を bootstrap で
    /// 回収する必要があるか」 の判定。 entry がある author については、 その HLC 以下に
    /// **差分 pull では二度と届かない record がある**と考えること
    /// (詳細は `SubscriptionFilter` の doc)。
    ///
    /// この Syncer が publish した分の記録なので、 プロセス再起動で消える。
    /// 「配らなかったもの」の正準な source は filter 自身の subscription state であって
    /// ここではない — これはあくまで観測窓。
    pub fn suppressed_since(&self, target_peer: PeerId) -> Option<Vec<(PeerId, Hlc)>> {
        let guard = self.suppressed_since.lock().unwrap();
        let per_target = guard.get(&target_peer)?;
        if per_target.is_empty() {
            return None;
        }
        let mut out: Vec<(PeerId, Hlc)> = per_target.iter().map(|(a, h)| (*a, *h)).collect();
        out.sort_by_key(|(a, _)| *a);
        Some(out)
    }

    /// #219: `SubscriptionFilter` が落とした record の累計 (全 target 合算、 観測用)。
    /// default の `AllRecords` を使っている限り常に 0。
    pub fn suppressed_records(&self) -> u64 {
        self.suppressed_records
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// #141: PK の Tie を当てる直前の **PK bind**。
    ///
    /// `resolve_remote_eid` は `(author, remote_eid)` 写像しか見ないので、 初見の
    /// foreign entity には無条件で新規 local eid を払い出す。 その結果、 2 台が同じ
    /// 自然キーの row を **独立に** 作ってから相互 sync すると、 同一 PK の entity が
    /// author ごとに二重化し、 恒久チャーンループ → WAL 膨張 → oplog リング一周
    /// (#140 の tombstone 消失) まで連鎖する。
    ///
    /// そこで PK himo への Tie を当てる直前に、 「その PK 値を今持っている local entity」 を
    /// 引いて、 写像をそこへ固定する (`bind_remote_eid`)。 以降の `resolve_remote_eid` は
    /// 払い出しではなくその entity を返すので、 LWW は himo 単位で通常どおり効いて 1 row に収束する。
    ///
    /// 照合は batch の前にまとめてせず、 record を順に当てる途中でする: 同じ batch の前の record
    /// (同じ PK の行を消す Delete など) を当てた後の状態で引く。 batch の前にまとめると、 同じ
    /// author が 1 batch の中で行を消して同じ PK で作り直した時、 作り直した行が消える前の古い行に
    /// 束ねられ、 古い行への別の peer の更新が新しい行に入って author と恒久に食い違った (1 件ずつ
    /// 届けた時は起きない = batch の切れ目で答えが変わった、 #508)。
    ///
    /// 行の最初の record が PK でない Tie などの時 (schema の `commit()` は set した順に書くので、 主キーを後に set した行)
    /// は、 同じ batch の後ろにある PK Tie (`pk_ties`) で、 その record を当てる前に束ねる (#544: #509 で 1 件ずつの照合に
    /// した時にこの形が抜け、 最初の record で払い出してしまい、 後の PK Tie は写像済みで束ねなかった)。 その PK Tie は
    /// `admits` (ACL・署名) を通る物だけ使う (通らない record の主キーで、 通った record の行き先を決めない)。
    ///
    /// **既知の制約**: bind できるのは、 PK Tie が entity の最初の record と同じ batch か、 それより前に届く場合だけ。
    /// ある row の PK Tie と非 PK Tie が別 batch に分かれ、 かつ非 PK 側が先に届くと、 その時点で新規 eid が払い出されて
    /// 束ね損なう。 1 row の insert は 1 commit = 同 batch に載るのが通常なので実運用の主経路は塞がるが、 完全ではない
    /// (既に二重化した store の修復も別途必要 — #141 参照)。
    ///
    /// 戻り値: 束ねた / 払い出した local eid (#513: 呼び手はそのまま当て、 写像を引き直さない)。 束ねなかった時は `Ok(None)`
    /// (呼び手が今までどおり引く)。 写像の鍵は entity の産みの親の番号 (#1096: PK Tie の書き手とは限らない。 前は書き手の番号で張り、
    /// 作成より先に届いた別の peer の改名で、 entity が別の場所にもう一度払い出され、 書き手の同じ番号の無関係な行がこの行に当たった)。
    /// #970 (PR #977 の読み直し 4 の [1]): 払い出し / 一緒に消す行の切り離しが空きの不足で断られた時は `Err(RejectedCapacity)`
    /// (呼び手は record を当てずに再配送させる)。
    fn bind_by_primary_key(
        &self,
        idx: usize,
        batch: &[WireRecord],
        pk_ties: &std::collections::HashMap<enchudb_oplog::EntityId, usize>,
        deletes: &[usize],
        dying: &std::collections::HashMap<enchudb_oplog::EntityId, Hlc>,
        admits: impl Fn(&WireRecord) -> bool,
    ) -> Result<Option<enchudb_oplog::EntityId>, RemoteApply> {
        let rec = &batch[idx];
        let rec = match &rec.op {
            DecodedOp::Tie { himo_id, .. } if self.engine.is_pk_himo(*himo_id) => rec,
            op => {
                let Some(row) = Self::row_of(op) else { return Ok(None) };
                let Some(&at) = pk_ties.get(&row) else { return Ok(None) };
                let pk = &batch[at];
                // 写像を先に見る (行の 2 件目からは写像があるので、 PK Tie の署名を確かめ直さない)
                if self.engine.resolve_remote_eid_existing(row).is_some() || !admits(pk) {
                    return Ok(None);
                }
                // #1113: 名前までの間に削除があれば、 先回りして束ねない (名前が当たった時に畳む)。 前は、 削除で消える行に、 削除より後の名前で
                // 束ねた。 名前をまだ書いていない identity が居ると、 削除で消える identity を名前の時刻で分けられず、 残るはずの物まで消した
                if deletes.get(deletes.partition_point(|&d| d < idx)).is_some_and(|&d| d < at) {
                    return Ok(None);
                }
                pk
            }
        };
        let DecodedOp::Tie { eid, himo_id, value } = &rec.op else { return Ok(None) };
        // 既に写像がある foreign entity は触らない (先に確定した束ね先を優先)。 自分の行も束ねない (#731 段 4: もう無い自分の行の
        // 番号は写像を引けないが、 自分の行を名前で他の行に束ねることは無い)
        if enchudb_oplog::eid_peer(*eid) == self.engine.peer_id() || self.engine.resolve_remote_eid_existing(*eid).is_some() {
            return Ok(None);
        }
        // PK は Tag / Number 想定 (Ref を PK にはしない)。 remote vocab vid を
        // local vid に翻訳してから引く。 **未翻訳の生 vid で引いてはいけない** —
        // vid は author ローカル番号で、 fresh store 同士は intern 順が対称なので
        // ほぼ必ず数値衝突し、 無関係な row へ誤 bind → 上書き → 恒久チャーンに
        // なる (0.17.0 リグレッション。 新規文字列の Vocab record は同 batch 内で
        // 未適用のため translate_remote_vid の fallback 生値が漏れていた)。
        let local_value = match self.engine.try_translate_remote_vid(rec.author_peer, *himo_id, *value) {
            Some(v) => v,
            None => {
                // mapping 未登録 = この vid の Vocab record は同 batch のまだ当てていない所に
                // 居るはず。 その bytes で local vocab を引き、 同じ文字列が local に
                // 既存ならその vid で照合する。 bytes ごと未知なら、 この PK
                // 文字列を持つ既存 row は存在し得ない → bind せず払い出しに任せる。
                let Some(bytes) = batch.iter().find_map(|r| match &r.op {
                    DecodedOp::Vocab { vid, bytes } if r.author_peer == rec.author_peer && *vid as u64 == *value => {
                        Some(bytes)
                    }
                    _ => None,
                }) else {
                    return Ok(None);
                };
                match self.engine.vocab_id_bytes(bytes) {
                    Some(v) => v as u64,
                    None => {
                        // #513: その主キーの行を前に消していれば (辞書の回収で文字列が辞書から消えていても)、 削除を当てる
                        return Ok(self
                            .engine
                            .try_reserve_remote_eid_for_pk(*eid, *himo_id, PkValue::Text(bytes), rec.hlc)?);
                    }
                }
            }
        };
        // 索引は書く時に並べるので、 同じ batch で前に当てた record も引ける。 名前の持ち主は時刻で決める: 改名より前に作られた
        // 行は、 前にその名前だった行 (改名した行) に束ねる (PK_IDENTITY_PLAN 11-1: 改名を知らずに古い名前で作った行を、 届く順に
        // よらず同じ行にする)。 改名より後に作られた行は、 今その名前の行に束ねる (無ければ新しいデッキ)。 改名の後にその名前で
        // 作られた行が先に届いていても、 改名より前に作られた行はそちらに束ねない
        let created = rec.hlc;
        let reserve = || -> Result<Option<enchudb_oplog::EntityId>, RemoteApply> {
            self.engine.try_reserve_remote_eid_for_pk(*eid, *himo_id, PkValue::Local(local_value), created)
        };
        // #939: 引いた行が束ねる前に消えた (場所を使い回された) 時は、 名前で引き直す (引いた後の削除で答えが変わる: 削除より前に
        // 作られた entity は消えたデッキ、 使い回した行が同じ名前なら足し直した行)。 回るのは、 引いてから行の lock までの間に
        // その名前の行が消えた / 改名された時と、 引いた行を他の書き手が握っていた時 (#974 の読み直し [A]: 束ねは `alloc_lock` を
        // 握ったまま行を待たず、 放してから握っている書き手が離すのを待って `None` を返す = 回るたびに待つので空回りしない) だけ。
        // 読み直し [A2]: 名前の索引から引くのは生きている行だけ (`query_by_id64` は生きているかを見ない。
        // 消えた行の名前の cell が列に残っていると (列の書き込みが落ちた後など)、 束ねが毎回 `None` を返して回り続ける)
        loop {
            let existing = self.engine.former_pk_holder(*himo_id, PkValue::Local(local_value), created).or_else(|| {
                self.engine
                    .query_by_id64(&[(*himo_id, local_value)])
                    .into_iter()
                    .find(|&e| self.engine.is_live_unchecked(e))
            });
            // 削除優先 (2026-10-21): この entity が消えた時刻 (作成より先に届いた削除 / 作成より後のその主キーの削除) と、 この batch の
            // 後ろで消える時刻。 消える entity を、 その削除より後に作られた行 (消したのを見て足し直した行) に束ねると、 足し直した行まで
            // 消える (届く順で答えが割れる)
            let direct = self.engine.deleted_before_create(*eid);
            let dead_at =
                direct.or_else(|| self.engine.name_death_of_write(*himo_id, PkValue::Local(local_value), created, None));
            if let (Some(l), Some(t)) = (existing, dead_at.or_else(|| dying.get(eid).copied())) {
                // #614: 改名した行は、 その名前を持ち始めた時刻で見る (名前の cell の版数は、 後の改名の版数)
                if created > t || self.engine.name_held_from(l, *himo_id, local_value) > t {
                    // 足し直した行: 束ねない。 消えた entity は死んだ slot、 この batch で消える entity は普通の払い出し (後の削除で消える)
                    return if dead_at.is_some() { reserve() } else { Ok(None) };
                }
                if dead_at.is_some() {
                    // その削除より前からある行は同じ行: 一緒に消える (先に束ねてから削除を受けた peer と同じ)
                    // 読み直し [B4]: 引いた行の番号 (世代 | 場所、 `query_by_id64` / `former_pk_holder` の返す形) を渡し、 行の lock の下で
                    // 場所の最後の行と比べる (前は照合なしで消し、 引いた後に消して場所を使い回した新しい行を消した)
                    #[cfg(test)]
                    apply_hook::call();
                    // #970 (読み直し 4 の [1]): 一緒に消す行の切り離しが場所を払い出せなければ、 この record ごと再配送させる (消さずに
                    // 払い出すと、 消えるはずの行が残る)
                    let row = enchudb_oplog::eid_local(l);
                    let r = match direct {
                        Some(_) => self.engine.named_delete_apply_of_unborn(l, row, *himo_id, local_value, created, t),
                        None => self.engine.named_delete_apply_at_result(l, row, *himo_id, local_value),
                    };
                    if r == RemoteApply::RejectedCapacity {
                        return Err(RemoteApply::RejectedCapacity);
                    }
                    return reserve();
                }
            }
            let Some(existing) = existing else {
                // 同じ PK の row は今は無い → 通常の払い出しに任せる。 #513: ただし、 その主キーの行を前に消していれば、
                // 払い出す slot に削除の版数を載せる (削除より前に作られた entity なら死んだ slot、 削除優先)
                return reserve();
            };
            // #513: 束ねた行にも、 その主キーの行を消した削除を当てる (削除の後に作り直された行に束ねる時、 削除より古い
            // 書き込みを残さない)
            // #581: 束ねた identity と作成を覚える (後から届いた削除で、 削除の後に作られた identity を切り離すため)
            // #939: 行の lock の下で、 引いた行 (番号 = 世代 | 場所) がまだ場所に生きているかを確かめてから覚えて束ねる (前は確かめずに
            // 束ね、 引いた後に消して場所を使い回した新しい行に、 この entity の写像と束ねた identity を載せた)
            #[cfg(test)]
            apply_hook::call();
            let owner = enchudb_oplog::eid_peer(*eid);
            if let Some(bound) = self.engine.bind_remote_eid_by_pk_at(owner, *eid, existing, *himo_id, local_value, created) {
                return Ok(Some(bound));
            }
        }
    }

    /// #544: batch の中の、 foreign entity ごとの最初の PK Tie の位置 (`bind_by_primary_key` が、 行の最初の record が PK で
    /// ない時に使う)。
    fn primary_key_ties(&self, batch: &[WireRecord]) -> std::collections::HashMap<enchudb_oplog::EntityId, usize> {
        let mut out = std::collections::HashMap::new();
        for (i, r) in batch.iter().enumerate() {
            if let DecodedOp::Tie { eid, himo_id, .. } = &r.op
                && self.engine.is_pk_himo(*himo_id)
            {
                out.entry(*eid).or_insert(i);
            }
        }
        out
    }

    /// 写像の無い foreign entity に slot を払い出す record (`apply_one` で `resolve_remote_eid` を呼ぶ物) の entity。
    fn row_of(op: &DecodedOp) -> Option<enchudb_oplog::EntityId> {
        match op {
            DecodedOp::Tie { eid, .. }
            | DecodedOp::TieRef { eid, .. }
            | DecodedOp::Untie { eid, .. }
            | DecodedOp::TieNamed { eid, .. }
            | DecodedOp::TieLeaf { eid, .. } => Some(*eid),
            _ => None,
        }
    }

    /// 受信 record 列を LWW で適用する (Phase C: 署名検証 + ACL も通す)。 `pull_once` の中身であり、
    /// transport を介さず record を直接持っている caller (WS push など) の入口でもある (そのために public)。
    ///
    /// **注意**: 自前で cursor を持つ caller は、 cursor を永続する
    /// 前に [`Engine::persist_sync_state`] を呼ぶこと。 適用が作った写像
    /// (`.eidmap` / `.vocabmap`) より先に cursor が durable になると、 その間の
    /// crash で「消費済みと言うが写像は無い」が確定し、 差分 pull では埋まらない。
    /// `pull_once` はこの順序を内側で守っている。
    pub fn apply_records(&self, records: &[WireRecord]) -> SyncOutcome {
        self.apply_records_impl(records, None)
    }

    /// #209: `relay_accepted` が Some なら、 relay (gossip) の候補の record を `(index, 当たったか)` で集める (batch の順)。
    /// **apply が accept (Applied) したもの** は中継が必ず載せる — LWW gate が cyclic topology の echo を止める栓なので、
    /// ホストでない中継は skip した record を relay してはいけない。 Commit (dedupe identity なし) と自 author の record
    /// (発信元に戻ってきた echo) も除外する。
    ///
    /// #698: 当たらなかった record (LWW で負けた / 消えた行宛て / 宛先を解決できない) も `(index, false)` で集める。 載せるかは
    /// 呼び手が決める (ホストだけが載せる、 [`Syncer::set_host`])。 検査 (ACL・署名) と容量で断った record は集めない
    /// (cursor を止めて届き直させる物)。
    ///
    /// #780: 登録済みの Vocab (同じ書き手・番号・語を前に当てた) も `(index, false)` で集める。 前は 「前に載せた」 として
    /// 集めなかった = ある語の Vocab は中継の流れに最初の 1 回しか載らず、 その 1 回が ring から回収された後に来て中継の state
    /// (今 cell にある語だけ) で取り直した受け手は、 書き手が前に使った語をもう一度使った時に Tie だけを受けて翻訳できなかった。
    /// 載せ方は呼び手: ホストは他の当たらなかった record と同じに載せる。 ホストでない中継は、 載せる Tie が指す物だけを
    /// その Tie の前に載せる ([`Syncer::vocab_of`])。
    ///
    /// #754 (中継だけ = `relay_accepted` が Some): **容量で**断った record より後 (HLC) の、 同じ書き手の record は、 この batch
    /// では**当てずに飛ばす** (載せもしない)。 断った record は cursor を止めるので、 飛ばした record も一緒に届き直し、 空きが
    /// 戻って断った record が通った batch で、 順に当たって載る。 前は後ろを先に当てて載せていて、 下の受け手の
    /// `cursor[author]` が断った record を越え、 それが後で通って載っても届かなかった (受け手の cursor は 「この書き手の
    /// record はここまで受けた」 で、 中継が書き手ごとに HLC の順に載せることに頼る)。 飛ばした record は `received` にだけ
    /// 数える。 中継しない peer は今までどおり後ろも当てる (自分の DB に当てるだけなら順は要らない、 LWW)。
    ///
    /// 飛ばすのは batch の順で後ろの record だけ (容量で断るかは当てて初めて分かる。 書き手ごとに HLC の昇順で届く約束)。
    /// ACL と署名で断った record の後ろは今までどおり当てて載せる: ACL と鍵の未登録は書き手ごとなので、 同じ書き手の後ろの
    /// record も同じに断られる。 record ごとに署名が欠けている形 (後ろだけ通る) は、 断った record が後で通ること自体が
    /// 設定の変更 (`set_require_signature(false)`) でしか起きず、 その時は今も届かない (#754 に残した)
    fn apply_records_impl(
        &self,
        records: &[WireRecord],
        mut relay_accepted: Option<&mut Vec<(usize, bool)>>,
    ) -> SyncOutcome {
        let mut out = SyncOutcome::default();
        // #9 foot-gun ガード: self_peer 未設定 (= 0) で foreign record を apply すると、
        // author 0 == self 0 が `resolve_remote_eid` の identity 分岐に落ち、 翻訳されず
        // #9 の衝突 (自分の entity をサイレント上書き) が再発する。 sync には必ず非 0 の
        // peer_id が要る。 一度だけ loud に警告する。
        if !records.is_empty()
            && self.engine.peer_id() == 0
            && !self
                .warned_unconfigured_peer
                .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            eprintln!(
                "warning: Syncer applying foreign records with peer_id == 0; call \
                 Engine::set_peer_id(<non-zero>) before sync or foreign entities can \
                 collide with local ones (#9)."
            );
        }
        let store = self.engine.hlc_store().clone();
        let require_sig = self.require_signature.load(std::sync::atomic::Ordering::Acquire);
        let pubkeys = self.engine.pubkeys().clone();
        let acl = self.engine.acl().clone();
        let note_reject = |out: &mut SyncOutcome, hlc: Hlc| {
            if out.min_rejected_hlc.map_or(true, |m| hlc < m) {
                out.min_rejected_hlc = Some(hlc);
            }
        };
        let self_peer = self.engine.peer_id();
        enum Reject {
            Acl,
            Signature,
        }
        // ACL (未定義なら全員通す) と署名
        let rejects = |rec: &WireRecord| -> Option<Reject> {
            if !acl.is_writer(rec.author_peer) {
                return Some(Reject::Acl);
            }
            let signed = !require_sig
                || (rec.signature != [0u8; 64]
                    && pubkeys.get(rec.author_peer).is_some()
                    && pubkeys.verify(rec.author_peer, &rec.signed_bytes, &rec.signature)
                    // #568: 署名を確かめた bytes と、 当てる中身 (wire の op・HLC・author の欄) が同じ record であること。
                    // 見ないと、 本物の署名付き record の欄だけ書き換えた record が通る (relay は bytes の方を中継する)
                    && enchudb_oplog::oplog::decode_signed_bytes(&rec.signed_bytes)
                        .is_some_and(|(hlc, author, op)| hlc == rec.hlc && author == rec.author_peer && op == rec.op));
            (!signed).then_some(Reject::Signature)
        };
        let pk_ties = self.primary_key_ties(records);
        // 削除優先: この batch で消える entity (束ねの判断に使う)
        let dying: std::collections::HashMap<enchudb_oplog::EntityId, Hlc> = records
            .iter()
            .filter_map(|r| match &r.op {
                DecodedOp::Delete { eid } => Some((*eid, r.hlc)),
                _ => None,
            })
            .collect();
        let deletes: Vec<usize> =
            records.iter().enumerate().filter(|(_, r)| matches!(r.op, DecodedOp::Delete { .. })).map(|(i, _)| i).collect();
        // #754 (中継だけ): 書き手ごとの、 容量で断った record の HLC の最小。 その後ろは当てずに飛ばす
        let hold_behind_refused = relay_accepted.is_some();
        // 中継だけ: この batch で名前の行に束ねた / 払い出した entity
        let mut named_here: std::collections::HashSet<enchudb_oplog::EntityId> = std::collections::HashSet::new();
        let mut refused_from: std::collections::HashMap<PeerId, Hlc> = std::collections::HashMap::new();
        for (idx, rec) in records.iter().enumerate() {
            out.received += 1;
            if let Some(r) = rejects(rec) {
                match r {
                    Reject::Acl => out.rejected_acl += 1,
                    Reject::Signature => out.rejected_signature += 1,
                }
                note_reject(&mut out, rec.hlc);
                continue;
            }
            let behind_refused =
                |r: &WireRecord| refused_from.get(&r.author_peer).is_some_and(|m| r.hlc > *m);
            if behind_refused(rec) {
                continue;
            }
            // 束ねに使う名前のカードは、 この batch で当たる物だけ (断った物と、 その後ろで飛ばす物は使わない)
            // #970 (PR #977 の読み直し 4 の [1]): 束ねが空きの不足で断られた (払い出せない / 一緒に消す行の切り離しが払い出せない) なら
            // 当てずに再配送させる
            let bound = self.bind_by_primary_key(idx, records, &pk_ties, &deletes, &dying, |r| rejects(r).is_none() && !behind_refused(r));
            if relay_accepted.is_some()
                && matches!(bound, Ok(Some(_)))
                && let Some(row) = Self::row_of(&rec.op)
            {
                named_here.insert(row);
            }
            let result = match bound {
                Ok(bound) => self.apply_one(&store, rec, bound, &dying),
                Err(r) => ApplyResult::from(r),
            };
            if let Some(list) = relay_accepted.as_deref_mut() {
                // #1096: 別の peer の作った行を、 作成より先に届いた改名で束ねた時、 その名前の Tie は LWW で負けても 「この世界番号は
                // この名前のデッキ」 を運ぶ (#698)。 行の作成がこの先へ運ばれるとは限らないので、 ホストでない中継も当たった物として載せる
                let names_a_foreign_row = matches!(&rec.op, DecodedOp::Tie { eid, himo_id, .. }
                    if self.engine.is_pk_himo(*himo_id) && enchudb_oplog::eid_peer(*eid) != rec.author_peer && named_here.contains(eid));
                let relayable = !matches!(rec.op, DecodedOp::Commit) && rec.author_peer != self_peer;
                let applied = matches!(result, ApplyResult::Applied | ApplyResult::AppliedRedeliver);
                let passed_over = match result {
                    ApplyResult::SkippedOlder | ApplyResult::Dropped | ApplyResult::DroppedVocab => true,
                    ApplyResult::Applied | ApplyResult::RejectedCapacity | ApplyResult::AppliedRedeliver => false,
                };
                if relayable && (applied || passed_over) {
                    list.push((idx, applied || names_a_foreign_row));
                }
            }
            match result {
                ApplyResult::Applied => out.applied += 1,
                ApplyResult::SkippedOlder => out.skipped += 1,
                ApplyResult::Dropped => out.dropped_unresolved += 1,
                ApplyResult::DroppedVocab => out.dropped_vocab += 1,
                ApplyResult::RejectedCapacity | ApplyResult::AppliedRedeliver => {
                    // #210: 「今は容量が無い」 だけなので cursor を止めて再配送させる。 読み直し 5 の [B]: 当てた後の続きが断られた
                    // record も (当てた分は `applied` にも数える = 派生 state を書き出してから cursor を決める)
                    if result == ApplyResult::AppliedRedeliver {
                        out.applied += 1;
                    }
                    out.rejected_capacity += 1;
                    note_reject(&mut out, rec.hlc);
                    if hold_behind_refused {
                        let m = refused_from.entry(rec.author_peer).or_insert(rec.hlc);
                        *m = (*m).min(rec.hlc);
                    }
                }
            }
        }
        out
    }

    // 0.9.0: 旧 Content reorder buffer (`buffer_pending` / `drain_pending`) は削除。
    // content は TieNamed で運ばれ、 TieNamed 自身が entity 写像を作れるため
    // 「Tie より先に届いた Content の退避」という問題が構造的に消えた。
    // (旧 buffer の既知バグ: in-memory のみで cursor だけ永続前進 → 再起動で
    //  buffered record が恒久喪失 / eviction が「最古」でなく任意 bucket を破棄)

    /// #928 の読み直し [5] / #1034 の読み直し [F1]: 当てた結果 `r` の record の行 `row` (`remote_row_of`) が、 もう場所に居ないか (引いた
    /// 後に消えて場所が使い回された / 写像が別の場所へ付け替わった (`split_for_rename` / `split_later_identities` の切り離し・畳み))。
    /// 真なら呼び手は入口からもう一度通す (Tie と同じ。 使い回しなら写像の無い行 = 退避した削除で死んだ場所に当たり、 付け替えなら
    /// 付け替わった先に当たる)。 偽なら当たった / LWW で負けた record で、 束ねた identity のカードに積む。 場所に居るかの lock の外の
    /// 比べは当たらなかった時だけ (当たったなら居た)。 前は TieRef / Untie / TieNamed / TieLeaf が引き直さずに落とした。
    fn gone_after_resolve(&self, r: ApplyResult, local_eid: enchudb_oplog::EntityId, row: u32) -> bool {
        r == ApplyResult::SkippedOlder && !self.engine.remote_row_holds(local_eid, row)
    }

    /// 列の履歴 (sync する DB): もう無い自分の行宛ての record (引かずに捨てる) の書き込みを、 削除より前なら消えた行の鎖へ
    /// (`Engine::hist_note_unapplied`)。 列が宣言されていなければ値を訳さない (行も払い出さない)。
    ///
    /// 返すのは record の結果: 普段は `r` のまま、 履歴に要るのに足せなかったら `RejectedCapacity` (#1121 / #1139: cursor を止めて
    /// 再配送させる)。
    fn note_unapplied_history(&self, rec: &WireRecord, r: ApplyResult) -> ApplyResult {
        let (eid, hid, value) = match &rec.op {
            DecodedOp::Tie { eid, himo_id, value } if self.engine.hist_wants(*himo_id) => {
                let v = if self.engine.himo_is_ref(*himo_id) {
                    let Ok(foreign) = u32::try_from(*value) else { return r };
                    match self.engine.try_resolve_remote_ref_value(rec.author_peer, foreign, *himo_id) {
                        Ok(Some(v)) => u64::from(v),
                        _ => return r,
                    }
                } else {
                    let Some(v) = self.engine.try_translate_remote_vid(rec.author_peer, *himo_id, *value) else { return r };
                    v
                };
                (*eid, *himo_id, Some(v))
            }
            DecodedOp::TieRef { eid, himo_id, target } if self.engine.hist_wants(*himo_id) => {
                match self.engine.try_resolve_remote_ref_value(enchudb_oplog::eid_peer(*target), enchudb_oplog::eid_local(*target), *himo_id) {
                    Ok(Some(v)) => (*eid, *himo_id, Some(u64::from(v))),
                    _ => return r,
                }
            }
            DecodedOp::TieNamed { eid, himo_name, value, .. } => {
                let Some(h) = self.engine.himo_id(himo_name).and_then(|h| u16::try_from(h).ok()) else { return r };
                if !self.engine.hist_wants(h) {
                    return r;
                }
                let Some(v) = self.engine.try_translate_remote_vid(rec.author_peer, h, *value) else { return r };
                (*eid, h, Some(v))
            }
            DecodedOp::TieLeaf { eid, himo_name, bytes, .. } => {
                let Some(h) = self.engine.himo_id(himo_name) else { return r };
                return Self::or_redeliver(r, self.engine.hist_note_unapplied_leaf(*eid, h as u16, bytes, rec.hlc));
            }
            DecodedOp::Untie { eid, himo_id } => (*eid, *himo_id, None),
            _ => return r,
        };
        Self::or_redeliver(r, self.engine.hist_note_unapplied(eid, hid, value, rec.hlc))
    }

    /// 当たらなかった record の結果 `r` を、 履歴に足す所 `noted` が容量で断っていれば再配送に替える。
    fn or_redeliver(r: ApplyResult, noted: RemoteApply) -> ApplyResult {
        if noted == RemoteApply::RejectedCapacity { ApplyResult::RejectedCapacity } else { r }
    }

    /// 列の履歴 (sync する DB): 当てた結果が `r` の書き込み (宛名 `world`、 当てた行 `local_eid`) が、 消えた行宛てで削除より前なら、 その行の
    /// 鎖へ。 返すのは record の結果 ([`Self::note_unapplied_history`] と同じ)。
    fn note_dead_row_history(
        &self,
        r: ApplyResult,
        local_eid: enchudb_oplog::EntityId,
        world: enchudb_oplog::EntityId,
        himo: u16,
        value: Option<u64>,
        hlc: Hlc,
    ) -> ApplyResult {
        if r != ApplyResult::SkippedOlder || !self.engine.hist_wants(himo) || self.engine.is_live_unchecked(local_eid) {
            return r;
        }
        Self::or_redeliver(r, self.engine.hist_note_unapplied(world, himo, value, hlc))
    }

    /// `bound`: `bind_by_primary_key` が束ねた / 払い出した local eid (Tie だけ。 あれば写像を引き直さない)。
    /// `dying`: この batch で消える entity (削除優先、 名前で畳む時に、 消える行へ削除の後に作られた行を畳まない)。
    fn apply_one(
        &self,
        store: &HlcStore,
        rec: &WireRecord,
        bound: Option<enchudb_oplog::EntityId>,
        dying: &std::collections::HashMap<enchudb_oplog::EntityId, Hlc>,
    ) -> ApplyResult {
        // #731 (段 4): もう無い自分の行 (消して場所を使い回した前の住人) 宛ての record。 相手はその行の削除をまだ受けていない
        // (書いた後に削除を受ける) だけで、 こちらではその行は消えている = 削除優先で捨てる (前の住人の場所が死んでいる時と同じ)。
        // 宛名を引くと今の住人に当たるので、 引く前に外す
        //
        // #915: ただし削除と名前の書き込みは、 捨てる前に名前の削除優先 (#551) を通す (場所を使い回す時に、 その行の削除の版数と
        // 名前を identity に移してある、 `Engine::keep_gone_own_delete`): より新しい削除は名前の削除の時刻を上げ、 名前の書き込みは
        // 消えた行への改名と同じ扱い。 その行の削除を先に受けた peer と同じ答えにする
        if let Some(eid) = Self::row_of(&rec.op).or(match &rec.op {
            DecodedOp::Delete { eid } | DecodedOp::Content { eid, .. } => Some(*eid),
            _ => None,
        }) && self.engine.is_gone_own_eid(eid)
        {
            match &rec.op {
                DecodedOp::Delete { .. } => {
                    return ApplyResult::from(self.engine.remote_delete_apply_foreign_result(eid, rec.hlc));
                }
                DecodedOp::Tie { himo_id, value, .. } if self.engine.is_pk_himo(*himo_id) => {
                    if let Some(v) = self.engine.try_translate_remote_vid(rec.author_peer, *himo_id, *value) {
                        self.engine.name_given_to_gone_own_row_at(eid, *himo_id, v, rec.hlc);
                    }
                }
                _ => {}
            }
            // 列の履歴 (sync する DB): 削除より前の書き込みは、 消えた行の鎖へ (削除の後に届いても)
            return self.note_unapplied_history(rec, ApplyResult::SkippedOlder);
        }
        match &rec.op {
            DecodedOp::Tie { eid, himo_id, value } => {
                // #9: foreign eid を自分の eid 空間の local eid に翻訳 (初見なら払い出し)。
                // 以降の LWW bookkeeping (HlcStore) と body apply を全て local_eid で行う。
                // NOTE(#9): gossip_remote_apply が ON のとき remote_tie_apply は local_eid
                // で relayed append する。 gossip 転送の正しさには元の foreign eid で
                // append すべきで、 別 commit で body-eid / relay-eid を分離する。 現状
                // gossip は default off。
                // table-less (himo を closed table に解決できない) なら確保先が無いので
                // skip。 entity / ref value を先に解決してから LWW を更新する。
                // #970: 払い出しが空きの不足で断られた (`RejectedCapacity`) なら落とさず再配送させる (PR #977 の読み直し 3 の [1])
                let local_eid = match bound.map_or_else(|| self.engine.try_resolve_remote_eid(*eid, *himo_id), |e| Ok(Some(e))) {
                    Ok(Some(e)) => e,
                    Ok(None) => {
                        // 列の履歴 (sync する DB): 行を払い出せない (表が一杯) 消えた行宛ての書き込みも、 削除より前ならその行の鎖へ
                        return self.note_unapplied_history(rec, ApplyResult::Dropped);
                    }
                    Err(r) => return ApplyResult::from(r),
                };
                // #917: 当てる行は引いた直後に取る (#925: 値を引く間に、 その行が消えて場所が使い回されても、 使い回した新しい行を
                // 取らない。 Ref の値の払い出しが同じ表の、 その行の消えた場所を使い回す事もある)
                #[cfg(test)]
                resolved_hook::call();
                let row = self.engine.remote_row_of(*eid, local_eid);
                // #9: entity 写像ができたので、 この foreign entity 宛に Tie より先に届いて
                // 退避していた Content を drain して apply する (= 配送順序ロス防止)。
                // #9: Ref himo は value 自体が foreign target eid なので、 ref の target
                // table 空間の local eid に翻訳 (確保できなければ skip)。 それ以外
                // (Tag/Symbol) は remote vocab vid を local vid に変換 (Number は identity)。
                let value = if self.engine.himo_is_ref(*himo_id) {
                    // Ref の列は u32 (local eid)。 入らない値は target を導けない
                    let Ok(foreign) = u32::try_from(*value) else { return ApplyResult::Dropped };
                    match self.engine.try_resolve_remote_ref_value(rec.author_peer, foreign, *himo_id) {
                        Ok(Some(v)) => v as u64,
                        Ok(None) => return ApplyResult::Dropped,
                        Err(r) => return ApplyResult::from(r),
                    }
                } else {
                    // 未翻訳の生値を書くと**無関係な local 文字列**が cell に入る
                    // (`SyncOutcome::dropped_vocab` 参照)。 書かずに捨てる。
                    match self.engine.try_translate_remote_vid(rec.author_peer, *himo_id, *value) {
                        Some(v) => v,
                        None => return ApplyResult::DroppedVocab,
                    }
                };
                // 改名の時刻: 名前で束ねた行の名前を書き換える時、 改名より後に作られた identity (改名を先に受けた peer では
                // 別のデッキ) を切り離してから当てる
                // #970 (PR #977 の読み直し 4 の [1]): 切り離す先の slot を払い出せない (空きの不足) なら、 改名を当てずに再配送させる
                // (前は 「切り離さない」 と読んで束ねた行に改名を当てた)
                let split = if self.engine.is_pk_himo(*himo_id) {
                    match self.engine.split_for_rename(local_eid, *eid, *himo_id, value, rec.hlc) {
                        Ok(s) => s,
                        Err(r) => return ApplyResult::from(r),
                    }
                } else {
                    None
                };
                // #917: 当てる行 (引いた後・行の lock の前にその行が消えて場所が使い回されたら、 engine が lock の下で外す)。 切り離した
                // 時は切り離した先の行
                let (local_eid, row) = match split {
                    Some(e) => (e, self.engine.remote_row_of(*eid, e)),
                    None => (local_eid, row),
                };
                #[cfg(test)]
                apply_hook::call();
                // request17 step 5: LWW / tombstone の判定は engine (`set_cell`) の
                // 内側だけ。 ここで判定して別関数で適用する形は、 呼び忘れれば黙って
                // 壊れる (実際 ローカル write 経路がそうなっていた = #154/#160 の根)。
                // #1113: 当ててからカードを積むまで行を握る
                let Some(held) = self.engine.hold_remote_row(*eid, local_eid) else {
                    return self.apply_one(store, rec, None, dying); // 引いた後に付け替わった: 引き直す
                };
                let mut r = ApplyResult::from(self.engine.remote_tie_apply_at(local_eid, row, *himo_id, value, rec.hlc));
                // #917: その行がもう場所に居ない (引いた後に消えて使い回された) なら、 消えた行宛ての record。 入口からもう一度通す
                // (引く前に消えていた時と同じ扱い): 自分の行は入口の照合で必ず返る。 他の peer の行は、 使い回す道が写像を場所を生かす
                // 前に外す (#925 の C2) ので、 写像の無い行として引き直す (#166 の退避で死んだ場所 → 消えた行への改名の名前の扱い、
                // #925 の [B3]。 前は何もせずに捨て、 名前がその行の削除の時刻に消した名前にならなかった)
                if r == ApplyResult::SkippedOlder && !self.engine.remote_row_holds(local_eid, row) {
                    drop(held);
                    return self.apply_one(store, rec, None, dying);
                }
                r = self.note_dead_row_history(r, local_eid, *eid, *himo_id, Some(value), rec.hlc);
                // 当てた後に (LWW で負けても) 束ねた identity のカードと名前の年表に積む (最初の改名は、 当てる前のカードから
                // 年表を作る)
                self.engine.note_bound_write(local_eid, *eid, *himo_id, Some(value), rec.hlc);
                drop(held);
                if let Err(refused) = self.engine.note_name_write(local_eid, *eid, *himo_id, value, rec.hlc) {
                    return r.then_refused(refused);
                }
                // #1107: 名前を年表に載せた時に、 同じ時刻に同じ名前だった別の行へ畳まれることがある。 下の名前の削除の確かめは畳んだ先の行で見る
                // (前は畳んで無くなった行を見て何もせず、 消されたデッキの一員が、 作り直した行に混ざったまま残った)
                // #1113: 改名で切り離した時は、 名前の削除を確かめる前に名前の時刻で揃える。 切り離しは改名の前の名前だけで分けるので、 別の名前で
                // 束なっていた identity も仮に付いて来る。 前は揃える前に名前の削除を当て、 付いて来ただけの identity まで消した
                let split = split.is_some();
                if split
                    && let Some(e) = self.engine.resolve_remote_eid_existing(*eid)
                    && let Err(refused) = self.engine.settle_names(e, *himo_id)
                {
                    return r.then_refused(refused);
                }
                let (local_eid, row) = match self.engine.resolve_remote_eid_existing(*eid) {
                    Some(e)
                        if self.engine.is_pk_himo(*himo_id)
                            && (split || !self.engine.is_live_unchecked(local_eid) && self.engine.is_live_unchecked(e)) =>
                    {
                        (e, self.engine.remote_row_of(*eid, e))
                    }
                    _ => (local_eid, row),
                };
                // 主キーが変わって (改名)、 同じ主キーの別の行があれば 1 つに畳む (主キーが同じなら同じ行、 PK_IDENTITY_PLAN 11-1)
                // #1139: 当たった後に畳みが断られて届き直した record も (行の今の名前が、 この書き込みのまま)
                let refold = || r == ApplyResult::SkippedOlder && self.engine.cell_hlc(local_eid, *himo_id) == rec.hlc;
                if self.engine.is_pk_himo(*himo_id) && (r == ApplyResult::Applied || refold()) {
                    // 削除優先 (総当たりで見つけた形): その名前がこの書き込みより後に消されていれば、 この行もその削除で消える
                    // (その名前で作られた / 改名した時点で、 消されたデッキの一員)。 名前の書き込みより先に他の列が別の配りで
                    // 届いて slot を払い出していると、 束ねの時の確かめ (`bind_by_primary_key`) を通らないので、 ここで見る。
                    // 消える行は畳まない (畳むと、 削除の後に作られた同じ名前の行まで巻き込む)
                    match self.engine.name_death_of_write(*himo_id, PkValue::Local(value), rec.hlc, Some((local_eid, *eid))) {
                        Some(_) => {
                            // #970 (読み直し 4 の [1]): 切り離しが場所を払い出せなければ、 この record を再配送させる (届き直すと同じ名前の
                            // 書き込みとして下の #614 の確かめが消し直す)。 読み直し 5 の [B]: 名前の書き込みは当たっている = `AppliedRedeliver`
                            // (中継は載せる。 前は `RejectedCapacity` で、 ホストでない中継が配らなかった)
                            let refused = RemoteApply::RejectedCapacity;
                            if self.engine.named_delete_apply_at_result(local_eid, row, *himo_id, value) == refused {
                                return r.then_refused(refused);
                            }
                        }
                        _ => {
                            let dies_at = dying.get(eid).copied();
                            if let Err(refused) = self.engine.fold_rows_with_same_pk_result(local_eid, *himo_id, value, dies_at) {
                                return r.then_refused(refused);
                            }
                        }
                    }
                }
                // 削除優先 (#551 / #1097): 削除より前の改名だけ、 その名前も消した名前にする
                if r == ApplyResult::SkippedOlder && self.engine.is_pk_himo(*himo_id) {
                    // review930 [5]: 当てた後に、 その行が消えて場所が使い回された (行の lock の下で見る) なら、 入口からもう一度 (上の
                    // #917 と同じ。 前は lock を取らずに 「消えているか」 を見てから名前を足し、 その間に使い回されると新しい行の場所に
                    // 前の名前を付けた)
                    #[cfg(test)]
                    dead_name_hook::call();
                    if self.engine.name_given_to_dead_row_by(local_eid, row, *eid, *himo_id, value, rec.hlc).is_none() {
                        return self.apply_one(store, rec, None, dying);
                    }
                    // #614: 生きた行への、 今の名前より古い名前の書き込み (後の改名を先に受けた)。 その名前がこの書き込みより後に
                    // 消されていれば、 この行はその時刻にその名前だった = 消されたデッキの一員 (当たった名前の書き込みと同じ確かめ。
                    // 書き込みを順に受けた peer では、 作成を当てた時か束ねた時に消している)
                    if self.engine.is_live_unchecked(local_eid)
                        && self.engine.name_death_of_write(*himo_id, PkValue::Local(value), rec.hlc, Some((local_eid, *eid))).is_some()
                        && self.engine.named_delete_apply_at_result(local_eid, row, *himo_id, value) == RemoteApply::RejectedCapacity
                    {
                        return ApplyResult::RejectedCapacity;
                    }
                }
                // #1096: 名前の書き込みが 1 つ増えたので、 名前でつながる行を時刻の順の答えに揃える (この batch で消える行は、 後の削除が
                // 時刻で切り離す。 ただし改名で切り離した時は揃える: 切り離しは改名の前の名前だけで分けるので、 別の名前で束なった
                // identity が消える側に付いて行き、 削除の道連れになった)
                if self.engine.is_pk_himo(*himo_id)
                    && (split || !dying.contains_key(eid))
                    && let Some(e) = self.engine.resolve_remote_eid_existing(*eid)
                    && let Err(refused) = self.engine.settle_names(e, *himo_id)
                {
                    return r.then_refused(refused);
                }
                r
            }
            DecodedOp::TieRef { eid, himo_id, target } => {
                // #183: Ref 値の target を**世界番号 (u64) 同乗**で運ぶ Tie。author の
                // bridge が「translated foreign entity への Ref write」を書き換えた形。
                // 行 eid は通常の翻訳、target は「産みの親」key (0.11 semantics =
                // eid_peer が author) で ref target table 空間の local eid へ翻訳する。
                // 自分が target の産みの親なら identity、第三者 peer なら target 自身の
                // Tie と同じ写像に収束する (resolve_remote_ref_value の key 空間共有)。
                let local_eid = match self.engine.try_resolve_remote_eid(*eid, *himo_id) {
                    Ok(Some(e)) => e,
                    Ok(None) => {
                        return self.note_unapplied_history(rec, ApplyResult::Dropped);
                    }
                    Err(r) => return ApplyResult::from(r),
                };
                // #917: Tie と同じ (当てる行は引いた直後に取り、 lock の下で確かめる)
                #[cfg(test)]
                resolved_hook::call();
                let row = self.engine.remote_row_of(*eid, local_eid);
                let value = match self.engine.try_resolve_remote_ref_value(
                    enchudb_oplog::eid_peer(*target),
                    enchudb_oplog::eid_local(*target),
                    *himo_id,
                ) {
                    Ok(Some(v)) => v,
                    Ok(None) => return ApplyResult::Dropped,
                    Err(r) => return ApplyResult::from(r),
                };
                // #917: 当てる行は上で引いた直後に取った物 (Ref の的の払い出しがその行の消えた場所を使い回しても、 的の行に当てない)。
                // lock の下で確かめる。 引いた直後の lock の外の確かめは、 lock の下と同じ事を見るので置かない = 読み直し [P]
                #[cfg(test)]
                apply_hook::call();
                // #1113: 当ててからカードを積むまで行を握る
                let Some(held) = self.engine.hold_remote_row(*eid, local_eid) else {
                    return self.apply_one(store, rec, None, dying); // 引いた後に付け替わった: 引き直す
                };
                let mut r = ApplyResult::from(self.engine.remote_tie_apply_at(local_eid, row, *himo_id, value, rec.hlc));
                // #1034 の読み直し [F1]: その行がもう場所に居ない (引いた後に消えて使い回された / 写像が別の場所へ付け替わった) なら、
                // 入口からもう一度 (Tie と同じ)
                if self.gone_after_resolve(r, local_eid, row) {
                    drop(held);
                    return self.apply_one(store, rec, None, dying);
                }
                r = self.note_dead_row_history(r, local_eid, *eid, *himo_id, Some(u64::from(value)), rec.hlc);
                // #928 の読み直し [5]: 束ねた identity のカードは当てた後に積む (Tie と同じ)
                self.engine.note_bound_write(local_eid, *eid, *himo_id, Some(value as u64), rec.hlc);
                drop(held);
                r
            }
            DecodedOp::Untie { eid, himo_id } => {
                // #9: foreign eid を翻訳 (table-less なら確保先が無いので skip)。
                let local_eid = match self.engine.try_resolve_remote_eid(*eid, *himo_id) {
                    Ok(Some(e)) => e,
                    Ok(None) => {
                        return self.note_unapplied_history(rec, ApplyResult::Dropped);
                    }
                    Err(r) => return ApplyResult::from(r),
                };
                // #917: Tie と同じ (当てる行を lock の下で確かめる、 読み直し [P])
                #[cfg(test)]
                resolved_hook::call();
                let row = self.engine.remote_row_of(*eid, local_eid);
                #[cfg(test)]
                apply_hook::call();
                // #1113: 当ててからカードを積むまで行を握る
                let Some(held) = self.engine.hold_remote_row(*eid, local_eid) else {
                    return self.apply_one(store, rec, None, dying); // 引いた後に付け替わった: 引き直す
                };
                let mut r = ApplyResult::from(self.engine.remote_untie_apply_at_result(local_eid, row, *himo_id, rec.hlc));
                // #1034 の読み直し [F1]: TieRef と同じ
                if self.gone_after_resolve(r, local_eid, row) {
                    drop(held);
                    return self.apply_one(store, rec, None, dying);
                }
                r = self.note_dead_row_history(r, local_eid, *eid, *himo_id, None, rec.hlc);
                // #928 の読み直し [5]: カードは当てた後に (TieRef と同じ)
                self.engine.note_bound_write(local_eid, *eid, *himo_id, None, rec.hlc);
                drop(held);
                r
            }
            DecodedOp::Delete { eid } => {
                // #9: Delete は himo を持たず table を導けないので、 写像を払い出さない。
                // Delete は全 himo に波及。 tombstone 版数は engine が
                // (v9 なら tombstone column に永続で) 記録する。 後続の古い HLC の
                // Tie/Untie/Content は engine 側の tombstone 判定で skip され、
                // 削除済み entity が復活しない。
                // #490: 写像が無い (= 作成より先に届いた) Delete も捨てない。 engine が削除版数を退避表に載せ、
                // 後から作成が届いて slot を払い出す時に書き戻す (捨てると、 cursor が Delete を越えているので
                // 二度と届かず、 後から届いた作成で行が生き返る)。
                // #970 (PR #977 の読み直し 4 の [1]): 名前の束ねの切り離しが場所を払い出せない (空きの不足) 時は再配送させる
                ApplyResult::from(self.engine.remote_delete_apply_foreign_result(*eid, rec.hlc))
            }
            DecodedOp::TieNamed { eid, himo_name, himo_kind, value } => {
                // 0.9.0: 動的 himo (content 互換層の `_c_{key}`) は id が peer 間で
                // 揃わないため名前で解決する。 受信側に未定義なら lazy 定義 —
                // これで Content 専用の reorder buffer / key hash が不要になる
                // (mapping は Tie と同じ resolve_remote_eid で作られる)。
                let local_hid = match self.engine.ensure_himo_named(himo_name, *himo_kind) {
                    Ok(h) => h,
                    Err(_) => return ApplyResult::Dropped, // himo 予算枯渇等 — 適用不能
                };
                let local_eid = match self.engine.try_resolve_remote_eid(*eid, local_hid) {
                    Ok(Some(e)) => e,
                    Ok(None) => {
                        return self.note_unapplied_history(rec, ApplyResult::Dropped);
                    }
                    Err(r) => return ApplyResult::from(r),
                };
                // #917: Tie と同じ (当てる行は引いた直後に取り、 lock の下で確かめる)
                #[cfg(test)]
                resolved_hook::call();
                let row = self.engine.remote_row_of(*eid, local_eid);
                // 値は author-local vid → local vid に変換 (Leaf/Tag のみ、 Number は identity)。
                // Tie と同じく、 翻訳できないなら書かない (`SyncOutcome::dropped_vocab`)。
                let value = match self.engine.try_translate_remote_vid(rec.author_peer, local_hid, *value) {
                    Some(v) => v,
                    None => return ApplyResult::DroppedVocab,
                };
                // #917: 当てる行は上で引いた直後に取った物。 lock の下で確かめる (読み直し [P])
                #[cfg(test)]
                apply_hook::call();
                // #1113: 当ててからカードを積むまで行を握る
                let Some(held) = self.engine.hold_remote_row(*eid, local_eid) else {
                    return self.apply_one(store, rec, None, dying); // 引いた後に付け替わった: 引き直す
                };
                let mut r = ApplyResult::from(self.engine.remote_tie_apply_at(local_eid, row, local_hid, value, rec.hlc));
                // #1034 の読み直し [F1]: TieRef と同じ
                if self.gone_after_resolve(r, local_eid, row) {
                    drop(held);
                    return self.apply_one(store, rec, None, dying);
                }
                r = self.note_dead_row_history(r, local_eid, *eid, local_hid, Some(value), rec.hlc);
                // #928 の読み直し [5]: カードは当てた後に (TieRef と同じ)
                self.engine.note_bound_write(local_eid, *eid, local_hid, Some(value), rec.hlc);
                drop(held);
                r
            }
            DecodedOp::TieLeaf { eid, himo_name, himo_kind, bytes } => {
                // 0.12.0 (#88): Leaf payload を bytes 同乗で受信。 名前で himo 解決 →
                // eid 翻訳 → LWW → LeafStore.insert + cell set (vid mapping 不要)。
                let local_hid = match self.engine.ensure_himo_named(himo_name, *himo_kind) {
                    Ok(h) => h,
                    Err(_) => return ApplyResult::Dropped,
                };
                let local_eid = match self.engine.try_resolve_remote_eid(*eid, local_hid) {
                    Ok(Some(e)) => e,
                    // 列の履歴: 行を払い出せない (表が一杯) 消えた行宛てでも、 削除より前ならその行の鎖へ (Tie と同じ、 #1120)
                    Ok(None) => return self.note_unapplied_history(rec, ApplyResult::Dropped),
                    Err(r) => return ApplyResult::from(r),
                };
                // #917: Tie と同じ (当てる行を lock の下で確かめる、 読み直し [P])
                #[cfg(test)]
                resolved_hook::call();
                let row = self.engine.remote_row_of(*eid, local_eid);
                #[cfg(test)]
                apply_hook::call();
                // #1113: 当ててからカードを積むまで行を握る
                let Some(held) = self.engine.hold_remote_row(*eid, local_eid) else {
                    return self.apply_one(store, rec, None, dying); // 引いた後に付け替わった: 引き直す
                };
                let mut r = ApplyResult::from(self.engine.remote_tieleaf_apply_at(local_eid, row, local_hid, bytes, rec.hlc));
                // #1034 の読み直し [F1]: TieRef と同じ
                if self.gone_after_resolve(r, local_eid, row) {
                    drop(held);
                    return self.apply_one(store, rec, None, dying);
                }
                // #928 の読み直し [5]: カードは当てた後に (TieRef と同じ)
                if r == ApplyResult::SkippedOlder {
                    r = self.note_unapplied_history(rec, r);
                }
                self.engine.note_bound_leaf(local_eid, *eid, local_hid, bytes, rec.hlc);
                drop(held);
                r
            }
            DecodedOp::Content { eid, key, data } => {
                // legacy (pre-0.9): 0.9.0 以降は content が TieNamed で運ばれるため、
                // この arm はアップグレード移行期の旧 WAL 残渣にのみ到達する。
                // 旧実装が持っていた reorder buffer (未着 Tie 待ち退避) は TieNamed が
                // 自力で写像を作ることで構造的に不要になったため削除 — 写像が無い
                // legacy Content は skip (= 一度も Tie されない entity 宛で、 旧経路
                // でも実質死んでいたデータ)。
                let local_eid = match self.engine.resolve_remote_eid_existing(*eid) {
                    Some(e) => e,
                    None => return ApplyResult::Dropped,
                };
                // legacy Content は cell を持たないので key 単位の LWW だけここに残す
                // (tombstone 判定は engine 側 `remote_content_apply` が行う)。
                let slot = enchudb_oplog::content_key_hash15(key) | 0x8000;
                // #210: HLC の記録は **apply が成功してから**。 先に `try_set` すると、
                // 容量拒否で 1 byte も書けなかった record の HLC だけが残り、 空きが
                // 出た後の再配送が 「新しくない」 と judge されて永久に入らなくなる。
                if store.get(local_eid, slot).is_some_and(|cur| rec.hlc <= cur) {
                    return ApplyResult::SkippedOlder;
                }
                let r = ApplyResult::from(self.engine.remote_content_apply(local_eid, key, data, rec.hlc));
                if r == ApplyResult::Applied {
                    store.try_set(local_eid, slot, rec.hlc);
                }
                r
            }
            DecodedOp::Commit => ApplyResult::Applied, // boundary marker、apply は不要
            // #178: 「2 つの世界番号は同じ entity」。 2 行を畳む / 別名を張る。 何も変えなければ (もう同じ行 / どちらも無い)
            // 当て済みと同じ扱い (中継しない = 閉路で反響しない)
            DecodedOp::Alias { eid, same_as } => {
                ApplyResult::from(self.engine.apply_alias_result(*eid, *same_as))
            }
            DecodedOp::Vocab { vid, bytes } => {
                // 0.8.4 issue #30: 既に同 (author_peer, vid, bytes) を登録済みなら
                // skip。 これが無いと gossip_remote_apply ON で同じ vocab record が
                // 再 apply され続け、 caller (Syncer) の applied counter が永久に
                // 0 に戻らず amplification loop の見かけになる。
                if self.engine.has_remote_vocab(rec.author_peer, *vid, bytes) {
                    return ApplyResult::SkippedOlder;
                }
                // author_peer の (vid, bytes) を受信。
                // Engine 側の remote_vocab_apply に委譲 (peer 別 vid mapping を構築)。
                self.engine.remote_vocab_apply(rec.author_peer, *vid, bytes);
                ApplyResult::Applied
            }
        }
    }
}

/// test 用の割り込み点: 受信の当て込み (`apply_one`) が宛名を引いて当てる行を取った後・engine に当てる前 (#917)、 名前で束ねる時
/// (`bind_by_primary_key`) に消える行を引いた後・消す前 (読み直し [B4])。 この thread で 1 回だけ呼ぶ。
#[cfg(test)]
mod apply_hook {
    use std::cell::RefCell;

    thread_local! {
        static HOOK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    pub(super) fn set(f: impl FnOnce() + 'static) {
        HOOK.with(|h| *h.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn call() {
        if let Some(f) = HOOK.with(|h| h.borrow_mut().take()) {
            f();
        }
    }
}

/// test 用の割り込み点: 受信の当て込み (`apply_one`) が宛名を写像で引いた後・当てる行 (`remote_row_of`) を取る前 (0.38 前 review の B3)。
/// この thread で 1 回だけ呼ぶ。
#[cfg(test)]
mod resolved_hook {
    use std::cell::RefCell;

    thread_local! {
        static HOOK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    pub(super) fn set(f: impl FnOnce() + 'static) {
        HOOK.with(|h| *h.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn call() {
        if let Some(f) = HOOK.with(|h| h.borrow_mut().take()) {
            f();
        }
    }
}

/// test 用の割り込み点: Tie が当たらなかった (消えた行への名前の書き込み) 後・`name_given_to_dead_row` の前 (review930 [5])。 1 回だけ呼ぶ。
#[cfg(test)]
mod dead_name_hook {
    use std::cell::RefCell;

    thread_local! {
        static HOOK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    pub(super) fn set(f: impl FnOnce() + 'static) {
        HOOK.with(|h| *h.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn call() {
        if let Some(f) = HOOK.with(|h| h.borrow_mut().take()) {
            f();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use enchudb_engine::{ValueType};
    use enchudb_oplog::PeerId;
    use enchudb_engine::transport::InMemoryTransport;

    /// 落とすと DB の directory を消す (engine と syncer より先に束ねる = 後に落ちる。 前提で落ちても残さない)。
    struct Rm(String);
    impl Drop for Rm {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// 枠 1 の表 t (列 v / w、 Leaf の n、 Ref の r、 `named` なら名前 k) と、 r の指す先の表 u の sync の DB (peer 1) と Syncer。
    fn reuse_engine(tag: &str, named: bool) -> (Rm, Arc<Engine>, Syncer) {
        let path = format!("/tmp/enchudb_sync_917_{tag}_{}", std::process::id());
        let _ = std::fs::remove_dir_all(&path);
        let rm = Rm(path.clone());
        let mut eng = Engine::create_with_capacity(&path, 65_536).unwrap();
        eng.define_table("t", 1).unwrap();
        if named {
            let k = eng.define_himo_in("t", "k", ValueType::Number, 0).unwrap() as u16;
            eng.set_table_pk("t", k).unwrap();
        }
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        eng.define_himo_in("t", "w", ValueType::Number, 0).unwrap();
        eng.define_himo_in("t", "n", ValueType::Leaf, 0).unwrap();
        eng.define_himo_in("t", "r", ValueType::Ref, 0).unwrap();
        eng.define_table("u", 4).unwrap();
        eng.define_himo_in("u", "a", ValueType::Number, 0).unwrap();
        eng.enable_sync_tables().unwrap();
        let eng = Engine::concurrentize_with_oplog(eng, 16 * 1024 * 1024).unwrap();
        eng.set_peer_id(1);
        let syncer = Syncer::new(eng.clone(), Arc::new(InMemoryTransport::new()));
        (rm, eng, syncer)
    }

    #[test]
    fn leaf_history_keeps_out_of_order_bytes_up_to_the_delete() {
        let (_rm, eng, syncer) = reuse_engine("leaf_history", false);
        eng.declare_history("t.n").unwrap();
        let hid = eng.himo_id("t.n").unwrap() as u16;
        let eid = enchudb_oplog::make_eid(2, 42);
        let base = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64 + 50;
        let time = |n: u64| Hlc { wall: base + n, logical: 0, peer: 2 };
        let write = |n: u64| WireRecord::unsigned(time(n), 2, DecodedOp::TieLeaf {
            eid, himo_name: "t.n".into(), himo_kind: ValueType::Leaf as u8, bytes: vec![n as u8],
        });
        for op in [write(3), write(1), WireRecord::unsigned(time(4), 2, DecodedOp::Delete { eid }), write(2), write(5)] {
            syncer.apply_records(&[op]);
        }
        let row = eng.history_row_of(eid).unwrap();
        let versions = eng.history(row, "t.n").unwrap();
        let values: Vec<_> = versions.iter().map(|c| c.value.map(|v| eng.history_leaf_bytes(hid, v).unwrap())).collect();
        assert_eq!(values, [Some(vec![1]), Some(vec![2]), Some(vec![3]), None]);
        assert!(versions.last().unwrap().deleted);
    }

    fn now_ns() -> u64 {
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as u64
    }

    fn slot24(eid: u64) -> u32 {
        eid as u32 & ((1 << 24) - 1)
    }

    /// #917 [D]: 受信の当て込みが行 X 宛ての record を引いた後・行の lock の前に、 アプリが X を消して場所を Y が使い回す。 X 宛ての
    /// Tie / Untie / TieNamed / TieLeaf / TieRef は Y に当たらない (前は入口の照合だけで、 行の lock の下では tombstone しか見ず Y に書いた /
    /// 外した)。 X は自分の行 (宛名は自分の世界番号) と、 peer 2 から受けた翻訳した行 (読み直し [B5]: 番号は `remote_row_of` の
    /// 「場所の最後の行」 の枝で取る) の両方。
    ///
    /// falsify: engine の `remote_*_apply_in` の、 行の lock の下の 「その行がまだ場所に居るか」 を外す / sync が行を渡さない
    /// (`_at` でない形) と落ちる。
    #[test]
    fn a_received_write_does_not_hit_the_row_that_reused_the_slot_after_resolving() {
        for translated in [false, true] {
            for kind in ["tie", "untie", "named", "leaf", "ref"] {
                let (_rm, eng, syncer) = reuse_engine(&format!("{kind}_{translated}"), false);
                let v = eng.himo_id("t.v").unwrap() as u16;
                let (world, app_x) = if translated {
                    // peer 2 の行 F を受ける (場所は表 t の 1 つだけの枠)
                    let f = enchudb_oplog::make_eid(2, 100);
                    let t0 = Hlc { wall: 1_000_000, logical: 0, peer: 2 };
                    let w = eng.himo_id("t.w").unwrap() as u16;
                    let out = syncer.apply_records(&[
                        WireRecord::unsigned(t0, 2, DecodedOp::Tie { eid: f, himo_id: v, value: 1 }),
                        WireRecord::unsigned(t0, 2, DecodedOp::Tie { eid: f, himo_id: w, value: 1 }),
                        WireRecord::unsigned(
                            t0,
                            2,
                            DecodedOp::TieLeaf { eid: f, himo_name: "t.n".into(), himo_kind: 3, bytes: b"f".to_vec() },
                        ),
                    ]);
                    assert_eq!(out.applied, 3, "前提: F を受けた ({out:?})");
                    let internal = eng.resolve_remote_eid_existing(f).unwrap();
                    (f, eng.slot_eid(slot24(internal)))
                } else {
                    let x = eng.entity_in("t").unwrap();
                    eng.tie_to(x, "t.v", 1u32);
                    eng.tie_to(x, "t.w", 1u32);
                    eng.tie_text_to(x, "t.n", "x");
                    (x, x)
                };
                assert_eq!(eng.get(app_x, "t.v"), Some(1), "前提: X の値");
                let (z1, z2) = (eng.entity_in("u").unwrap(), eng.entity_in("u").unwrap());
                let y = std::rc::Rc::new(std::cell::Cell::new(0u64));
                let (e, yy) = (eng.clone(), y.clone());
                apply_hook::set(move || {
                    e.delete(app_x);
                    let y = e.entity_in("t").unwrap();
                    e.tie_to(y, "t.v", 2u32);
                    e.tie_to(y, "t.w", 2u32);
                    e.tie_text_to(y, "t.n", "y");
                    e.tie_ref_to(y, "t.r", z2);
                    yy.set(y);
                });
                let r = eng.himo_id("t.r").unwrap() as u16;
                let op = match kind {
                    "tie" => DecodedOp::Tie { eid: world, himo_id: v, value: 9 },
                    "untie" => DecodedOp::Untie { eid: world, himo_id: v },
                    "named" => DecodedOp::TieNamed { eid: world, himo_name: "t.v".into(), himo_kind: 1, value: 9 },
                    "ref" => DecodedOp::TieRef { eid: world, himo_id: r, target: z1 },
                    _ => DecodedOp::TieLeaf { eid: world, himo_name: "t.n".into(), himo_kind: 3, bytes: b"z".to_vec() },
                };
                // Y の書き込みより新しい版数 (版数では弾かれない)
                let after = now_ns() + 10_000_000_000;
                let out = syncer.apply_records(&[WireRecord::unsigned(Hlc { wall: after, logical: 0, peer: 3 }, 3, op)]);
                let y = y.get();
                let case = format!("{kind}, translated = {translated}");
                assert_ne!(y, 0, "前提: 割り込み点を通った ({case})");
                assert_eq!(slot24(y), slot24(app_x), "前提: Y は X の場所を使い回した ({case})");
                assert_ne!(y, app_x, "前提: Y の世代は X より新しい ({case})");
                assert_eq!(out.applied, 0, "消えた行宛ての record を当てた ({case}, {out:?})");
                assert_eq!(eng.get(y, "t.v"), Some(2), "X 宛ての受信が、 場所を使い回した Y に当たった ({case})");
                assert_eq!(eng.get_text_owned(y, "t.n").as_deref(), Some(&b"y"[..]), "X 宛ての受信が Y の Leaf に当たった ({case})");
                assert_eq!(eng.get(y, "t.r"), Some(eng.ref_value(z2)), "X 宛ての受信が Y の Ref に当たった ({case})");
            }
        }
    }

    /// 0.38 前 review の B3: 受信の当て込みが翻訳した行 F (peer 2 の行) 宛ての record の宛名を写像で引いた後・当てる行 (`remote_row_of`)
    /// を取る前に、 アプリが F を消して場所を Y が使い回す。 F 宛ての Tie / Untie / TieNamed / TieLeaf / TieRef は Y に当たらない。
    ///
    /// 前は `remote_row_of` が使い回した後の場所の最後の行 = Y を取り、 行の lock の下の照合 (Y がまだ場所の最後の行か) も通って Y に
    /// 書いた / 外した (#917 の試験 `a_received_write_does_not_hit_the_row_that_reused_the_slot_after_resolving` の割り込み点は
    /// `remote_row_of` の後で、 この窓を通らない)。
    ///
    /// falsify: engine の `remote_row_of` の、 世代を読んだ後に写像がまだ場所を指すかの引き直しを外すと、 Y が書き換わる。
    #[test]
    fn b3_a_received_write_resolved_before_the_slot_is_reused_does_not_hit_the_new_row() {
        let mut hit = Vec::new();
        for kind in ["tie", "untie", "named", "leaf", "ref"] {
            let (_rm, eng, syncer) = reuse_engine(&format!("b3{kind}"), false);
            let (v, w) = (eng.himo_id("t.v").unwrap() as u16, eng.himo_id("t.w").unwrap() as u16);
            let f = enchudb_oplog::make_eid(2, 100);
            let t0 = Hlc { wall: 1_000_000, logical: 0, peer: 2 };
            let out = syncer.apply_records(&[
                WireRecord::unsigned(t0, 2, DecodedOp::Tie { eid: f, himo_id: v, value: 1 }),
                WireRecord::unsigned(t0, 2, DecodedOp::Tie { eid: f, himo_id: w, value: 1 }),
                WireRecord::unsigned(t0, 2, DecodedOp::TieLeaf { eid: f, himo_name: "t.n".into(), himo_kind: 3, bytes: b"f".to_vec() }),
            ]);
            assert_eq!(out.applied, 3, "前提: F を受けた ({out:?})");
            let app_f = eng.slot_eid(slot24(eng.resolve_remote_eid_existing(f).unwrap()));
            let (z1, z2) = (eng.entity_in("u").unwrap(), eng.entity_in("u").unwrap());
            let y = std::rc::Rc::new(std::cell::Cell::new(0u64));
            let (e, yy) = (eng.clone(), y.clone());
            resolved_hook::set(move || {
                e.delete(app_f);
                let y = e.entity_in("t").unwrap();
                e.tie_to(y, "t.v", 2u32);
                e.tie_to(y, "t.w", 2u32);
                e.tie_text_to(y, "t.n", "y");
                e.tie_ref_to(y, "t.r", z2);
                yy.set(y);
            });
            let r = eng.himo_id("t.r").unwrap() as u16;
            let op = match kind {
                "tie" => DecodedOp::Tie { eid: f, himo_id: v, value: 9 },
                "untie" => DecodedOp::Untie { eid: f, himo_id: v },
                "named" => DecodedOp::TieNamed { eid: f, himo_name: "t.v".into(), himo_kind: 1, value: 9 },
                "ref" => DecodedOp::TieRef { eid: f, himo_id: r, target: z1 },
                _ => DecodedOp::TieLeaf { eid: f, himo_name: "t.n".into(), himo_kind: 3, bytes: b"z".to_vec() },
            };
            // Y の書き込みより新しい版数 (版数では弾かれない)
            let after = now_ns() + 10_000_000_000;
            let out = syncer.apply_records(&[WireRecord::unsigned(Hlc { wall: after, logical: 0, peer: 3 }, 3, op)]);
            let y = y.get();
            assert_ne!(y, 0, "前提: 割り込み点を通った ({kind})");
            assert_eq!(slot24(y), slot24(app_f), "前提: Y は F の場所を使い回した ({kind})");
            // 全部の形を見てから落とす (どの形が当たったかを 1 回で出す)
            if out.applied != 0
                || eng.get(y, "t.v") != Some(2)
                || eng.get_text_owned(y, "t.n").as_deref() != Some(&b"y"[..])
                || eng.get(y, "t.r") != Some(eng.ref_value(z2))
            {
                hit.push(kind);
            }
        }
        assert!(hit.is_empty(), "F 宛ての受信が、 写像を引いた後に場所を使い回した Y に当たった: {hit:?}");
    }

    /// #1034 の読み直し [F1]: 受信の当て込みが翻訳した行 F 宛ての record の宛名を写像で引いた後・当てる行を取る前に、 F の写像が生きている
    /// 別の行 Z へ付け替わる (名前の束ねの切り離し `split_for_rename` / `split_later_identities` が identity を新しい場所へ移す形を、
    /// 写像の付け替えだけで作る)。 5 つの op とも、 入口から引き直して付け替わった先の Z に当たる (付け替えの後に届いた時と同じ)。
    ///
    /// 前は Tie だけが引き直し、 TieRef / Untie / TieNamed / TieLeaf は 「引いた行はもう場所に居ない」 (`no_row`) を見て何もせずに
    /// SkippedOlder を返した (その受け手でだけ F への書き込みが欠け、 cursor は進むので届き直さない)。
    ///
    /// falsify: sync の `apply_one` の TieRef / Untie / TieNamed / TieLeaf の、 外れた時の入口からの引き直しを外すと、 その 4 つで Z が
    /// 変わらない。
    #[test]
    fn f1_a_received_write_whose_mapping_moves_after_resolving_lands_on_the_new_place() {
        let mut missed = Vec::new();
        for kind in ["tie", "untie", "named", "leaf", "ref"] {
            let (_rm, eng, syncer) = reuse_engine(&format!("f1{kind}"), false);
            let v = eng.himo_id("t.v").unwrap() as u16;
            // 世代を持つ DB (v15) にする (F の払い出しが、 消した自分の行 A の場所を使い回す)。 世代を持たない DB (v14) は行の番号 = 場所
            // で、 「引いた行はもう場所に居ない」 を番号で渡せない (前からの形、 この試験の外)
            let a = eng.entity_in("t").unwrap();
            eng.delete(a);
            let f = enchudb_oplog::make_eid(2, 100);
            let t0 = Hlc { wall: 1_000_000, logical: 0, peer: 2 };
            let out = syncer.apply_records(&[
                WireRecord::unsigned(t0, 2, DecodedOp::Tie { eid: f, himo_id: v, value: 1 }),
                WireRecord::unsigned(t0, 2, DecodedOp::TieLeaf { eid: f, himo_name: "t.n".into(), himo_kind: 3, bytes: b"f".to_vec() }),
            ]);
            assert_eq!(out.applied, 2, "前提: F を受けた ({out:?})");
            let app_f = eng.slot_eid(slot24(eng.resolve_remote_eid_existing(f).unwrap()));
            assert_eq!(slot24(app_f), slot24(a), "前提: F は A の場所を使い回した (v15)");
            assert_ne!(app_f, a, "前提: F の世代は A より新しい");
            let (z1, z2) = (eng.entity_in("u").unwrap(), eng.entity_in("u").unwrap());
            // 付け替える先の Z (生きている、 表 t の別の場所)
            let z = eng.entity_in("t").unwrap();
            eng.tie_to(z, "t.v", 2u32);
            eng.tie_text_to(z, "t.n", "y");
            eng.tie_ref_to(z, "t.r", z2);
            assert_ne!(slot24(z), slot24(app_f), "前提: Z は F と別の場所");
            let moved = std::rc::Rc::new(std::cell::Cell::new(false));
            let (e, m) = (eng.clone(), moved.clone());
            resolved_hook::set(move || {
                e.eid_translator().alias(2, 100, slot24(z), (z as u32) >> 24);
                m.set(true);
            });
            let r = eng.himo_id("t.r").unwrap() as u16;
            let op = match kind {
                "tie" => DecodedOp::Tie { eid: f, himo_id: v, value: 9 },
                "untie" => DecodedOp::Untie { eid: f, himo_id: v },
                "named" => DecodedOp::TieNamed { eid: f, himo_name: "t.v".into(), himo_kind: 1, value: 9 },
                "ref" => DecodedOp::TieRef { eid: f, himo_id: r, target: z1 },
                _ => DecodedOp::TieLeaf { eid: f, himo_name: "t.n".into(), himo_kind: 3, bytes: b"z".to_vec() },
            };
            let after = now_ns() + 10_000_000_000;
            let out = syncer.apply_records(&[WireRecord::unsigned(Hlc { wall: after, logical: 0, peer: 3 }, 3, op)]);
            assert!(moved.get(), "前提: 割り込み点を通った ({kind})");
            assert_eq!(eng.resolve_remote_eid_existing(f).map(slot24), Some(slot24(z)), "前提: F の写像は Z を指す ({kind})");
            let landed = match kind {
                "tie" | "named" => eng.get(z, "t.v") == Some(9),
                "untie" => eng.get(z, "t.v").is_none(),
                "ref" => eng.get(z, "t.r") == Some(eng.ref_value(z1)),
                _ => eng.get_text_owned(z, "t.n").as_deref() == Some(&b"z"[..]),
            };
            if out.applied != 1 || !landed {
                missed.push((kind, out.applied));
            }
            assert_eq!(eng.get(app_f, "t.v"), Some(1), "付け替える前の F の場所に当たった ({kind})");
        }
        assert!(missed.is_empty(), "写像が付け替わった F 宛ての受信が、 付け替わった先の Z に当たらない ((op, 当たった数)): {missed:?}");
    }

    /// review919-922 の [B3] (#925 の C2 の後に安全になった所): 受信の当て込みが、 消えた翻訳した行 F0 (C の行) 宛ての改名を引いた後・
    /// 行の lock の前に、 アプリが F0 の場所を Y で使い回しても、 その改名は使い回しの後に届いた時と同じく、 消えた行への改名として
    /// 名前を F0 の削除の時刻に消した名前にする (#551)。 Y には当たらない。
    ///
    /// 前は行の lock の下で 「もう場所に居ない」 と分かると、 自分の行でなければ何もせずに捨てた (名前が消した名前にならない)。
    #[test]
    fn a_rename_of_a_translated_row_reused_after_resolving_names_the_deleted_deck() {
        let path = format!("/tmp/enchudb_sync_b3_{}_{}", std::process::id(), line!());
        let _ = std::fs::remove_dir_all(&path);
        struct Rm(String);
        impl Drop for Rm {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _rm = Rm(path.clone());
        let mut eng = Engine::create_with_capacity(&path, 65_536).unwrap();
        eng.define_table("t", 1).unwrap();
        let k = eng.define_himo_in("t", "k", ValueType::Number, 0).unwrap() as u16;
        eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
        eng.set_table_pk("t", k).unwrap();
        eng.enable_sync_tables().unwrap();
        let eng = Engine::concurrentize_with_oplog(eng, 16 * 1024 * 1024).unwrap();
        eng.set_peer_id(1);
        let syncer = Syncer::new(eng.clone(), Arc::new(InMemoryTransport::new()));
        let f0 = enchudb_oplog::make_eid(3, 100);
        let base = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64;
        let made = WireRecord::unsigned(Hlc { wall: base, logical: 0, peer: 3 }, 3, DecodedOp::Tie { eid: f0, himo_id: k, value: 1 });
        let deleted = Hlc { wall: base + 1, logical: 0, peer: 3 };
        let gone = WireRecord::unsigned(deleted, 3, DecodedOp::Delete { eid: f0 });
        let out = syncer.apply_records(&[made, gone]);
        assert_eq!(out.applied, 2, "前提: F0 を作って消した ({out:?})");
        let y = std::rc::Rc::new(std::cell::Cell::new(0u64));
        let (e, yy) = (eng.clone(), y.clone());
        apply_hook::set(move || {
            let y = e.entity_in("t").unwrap();
            e.tie_to(y, "t.v", 70u32);
            yy.set(y);
        });
        // B が (C の削除を知らずに) F0 を名前 5 に改名した
        let rename = WireRecord::unsigned(Hlc { wall: base, logical: 1, peer: 2 }, 2, DecodedOp::Tie { eid: f0, himo_id: k, value: 5 });
        let out = syncer.apply_records(&[rename]);
        let y = y.get();
        assert_ne!(y, 0, "前提: 割り込み点を通った");
        assert_eq!(out.applied, 0, "消えた行への改名を当てた ({out:?})");
        assert!(eng.is_live(y), "改名が使い回した Y を消した");
        assert_eq!(eng.get(y, "t.v"), Some(70));
        assert_eq!(eng.get(y, "t.k"), None, "消えた F0 への改名が、 場所を使い回した Y に当たった");
        assert_eq!(
            eng.name_deleted_at(k, PkValue::Local(5)),
            Some(deleted),
            "引いた後に場所を使い回された F0 への改名の名前 5 が、 F0 の削除の時刻に消した名前にならない"
        );
    }

    /// review930 [5]: 自分の消えた行 X (名前 1) 宛ての改名 (名前 5、 X の削除を知らない B の) が当たらなかった後・消えた行への改名の名前の
    /// 扱い (`name_given_to_dead_row`) の前に、 アプリが X の場所を Y で使い回しても、 名前 5 は X の削除の時刻に消した名前になる (使い回しの
    /// 後に届いた時と同じ = 入口からもう一度、 もう無い自分の行への改名として扱う)。 Y の名前にも前の名前にもならない。
    ///
    /// 前は lock を取らずに 「消えているか」 を見て、 生きている (Y) と何もせず (名前 5 が消した名前にならない)、 見た後に使い回されると
    /// 名前 5 を Y の場所の前の名前にした。
    #[test]
    fn a_rename_of_a_dead_row_whose_slot_is_reused_before_the_name_is_noted_names_the_deleted_deck() {
        let (_rm, eng, syncer) = reuse_engine("deadname", true);
        let k = eng.himo_id("t.k").unwrap() as u16;
        let x = eng.entity_in("t").unwrap();
        eng.tie_to(x, "t.k", 1u32);
        eng.delete(x);
        eng.oplog_commit();
        let deleted = eng.tombstone_hlc(x);
        assert_ne!(deleted, Hlc::ZERO, "前提: X の削除の版数");
        let y = std::rc::Rc::new(std::cell::Cell::new(0u64));
        let (e, yy) = (eng.clone(), y.clone());
        dead_name_hook::set(move || {
            let y = e.entity_in("t").unwrap();
            e.tie_to(y, "t.v", 70u32);
            yy.set(y);
        });
        // B が (X の削除を知らずに、 削除より後の時刻で) X を名前 5 に改名した
        let before = Hlc { wall: deleted.wall - 1, logical: 0, peer: 2 };
        let out = syncer.apply_records(&[WireRecord::unsigned(before, 2, DecodedOp::Tie { eid: x, himo_id: k, value: 5 })]);
        let y = y.get();
        assert_ne!(y, 0, "前提: 割り込み点を通った");
        assert_eq!(slot24(y), slot24(x), "前提: Y は X の場所を使い回した");
        assert_eq!(out.applied, 0, "消えた行への改名を当てた ({out:?})");
        assert!(eng.is_live(y), "改名が使い回した Y を消した");
        assert_eq!(eng.get(y, "t.k"), None, "消えた X への改名が Y に当たった");
        assert_eq!(eng.former_pk_holder(k, PkValue::Local(5), Hlc::ZERO), None, "名前 5 が使い回した Y の前の名前になった");
        assert_eq!(
            eng.name_deleted_at(k, PkValue::Local(5)),
            Some(deleted),
            "名前を足す前に場所を使い回された X への改名の名前 5 が、 X の削除の時刻に消した名前にならない"
        );
    }

    /// #939 (review930 [7]): 名前で束ねる受信が名前 5 の生きた行 L (自分の行) を引いた後・束ねる前に、 アプリが L を消す (場所を Y で
    /// 使い回す)。 束ねは、 消えた L にも Y にも写像を載せない (使い回しの写像外しは束ねの前に済んでいるので、 載せると誰も外さない。
    /// 消えた L に束ねると、 束ねの 「生きている扱い」 が L の場所を生かす)。 名前で引き直して、 引いた時と同じ規則で決める
    /// (W = peer 2 の名前 5 の行):
    ///
    /// | case | W の作成 | Y | 答え |
    /// |---|---|---|---|
    /// | `old` | L の削除より前 | 名前 5 | W は消えたデッキ (消える)。 Y (削除の後に足した行) に束ねない。 後の W 宛ての書き込みも Y に当たらない |
    /// | `new` | 削除より後 | 名前 6 | W は名前 5 の新しいデッキ (別の生きた行)。 Y の名前と値はそのまま |
    /// | `new-translated` | 同上 | 同上 | `new` の L が peer 3 の行 (受けた翻訳した行) |
    /// | `same` | 削除より後 | 名前 5 | W と Y は削除の後の名前 5 = 同じデッキ (Y に束ねる) |
    /// | `gone` | 削除より前 | 無し | W は消えたデッキ。 L の場所を生かさない |
    /// | `fresh` | 削除より後 | 無し | W は新しいデッキ (生きた行) |
    ///
    /// 直す前 (確かめずに束ねる): 束ねが (2, 100) → L の場所を載せ、 `old` は W を Y に束ね (アプリの書いた行に束ねた数え #178 が 1)、
    /// `new` / `new-translated` は W の作成が Y の名前と値を書き換えた。 `same` / `gone` / `fresh` は直す前も同じ答え (`gone` は束ねが L の場所を生かした後、
    /// 名前の削除より前の名前の書き込みとして消える)。 引き直しの規則と、 生きているかの確かめ (`fresh`: 消えた L に束ねると W の
    /// 書き込みが捨てられる) を見る。
    #[test]
    fn a_bind_does_not_land_on_the_row_that_reused_the_slot_after_lookup() {
        for (case, after, y_name) in [
            ("old", false, Some(5u32)),
            ("new", true, Some(6)),
            ("new-translated", true, Some(6)),
            ("same", true, Some(5)),
            ("gone", false, None),
            ("fresh", true, None),
        ] {
            let (_rm, eng, syncer) = reuse_engine(&format!("bind939_{case}"), true);
            let (k, v) = (eng.himo_id("t.k").unwrap() as u16, eng.himo_id("t.v").unwrap() as u16);
            // HLC の壁時計は ms。 W の作成は L の削除 (割り込み点の中、 今の時計) の前か、 後 (相手の時計が 10 秒先)
            let now = now_ns() / 1_000_000;
            let l = if case == "new-translated" {
                // L は peer 3 の行 (受けた翻訳した行)。 引く番号は場所の今の世代 (`query_by_id64` の形)
                let f = enchudb_oplog::make_eid(3, 100);
                let t0 = Hlc { wall: now - 5_000, logical: 0, peer: 3 };
                let out = syncer.apply_records(&[
                    WireRecord::unsigned(t0, 3, DecodedOp::Tie { eid: f, himo_id: k, value: 5 }),
                    WireRecord::unsigned(t0, 3, DecodedOp::Tie { eid: f, himo_id: v, value: 1 }),
                ]);
                assert_eq!(out.applied, 2, "前提: peer 3 の L を受けた ({out:?})");
                eng.slot_eid(slot24(eng.resolve_remote_eid_existing(f).unwrap()))
            } else {
                let l = eng.entity_in("t").unwrap();
                eng.tie_to(l, "t.k", 5u32);
                eng.tie_to(l, "t.v", 1u32);
                eng.oplog_commit();
                l
            };
            assert_eq!(eng.pull_raw("t.k", 5u32), vec![l], "前提: 名前 5 の行は L ({case})");
            let created = if after { now + 10_000 } else { now - 1_000 };
            let y = std::rc::Rc::new(std::cell::Cell::new(0u64));
            let deleted = std::rc::Rc::new(std::cell::Cell::new(Hlc::ZERO));
            let (e, yy, dd) = (eng.clone(), y.clone(), deleted.clone());
            apply_hook::set(move || {
                e.delete(l);
                dd.set(e.tombstone_hlc(l));
                if let Some(name) = y_name {
                    let y = e.entity_in("t").unwrap();
                    e.tie_to(y, "t.k", name);
                    e.tie_to(y, "t.v", 70u32);
                    yy.set(y);
                }
                e.oplog_commit();
            });
            let w = enchudb_oplog::make_eid(2, 100);
            let at = |wall: u64| Hlc { wall, logical: 0, peer: 2 };
            let out = syncer.apply_records(&[
                WireRecord::unsigned(at(created), 2, DecodedOp::Tie { eid: w, himo_id: k, value: 5 }),
                WireRecord::unsigned(at(created), 2, DecodedOp::Tie { eid: w, himo_id: v, value: 9 }),
            ]);
            let deleted = deleted.get();
            assert_ne!(deleted, Hlc::ZERO, "前提: 割り込み点で L を消した ({case})");
            assert_eq!(created > deleted.wall, after, "前提: W の作成と L の削除の前後 ({case}: {created} / {deleted:?})");
            let y = y_name.map(|_| y.get());
            if let Some(y) = y {
                assert_eq!(slot24(y), slot24(l), "前提: Y は L の場所を使い回した ({case})");
                assert_ne!(y, l, "前提: Y の世代は L より新しい ({case})");
            }
            // W 宛ての、 Y の書き込みより新しい書き込み
            syncer.apply_records(&[WireRecord::unsigned(at(now + 20_000), 2, DecodedOp::Tie { eid: w, himo_id: v, value: 99 })]);
            let w_slot = eng.resolve_remote_eid_existing(w).map(slot24);
            let w_row = w_slot.map(|s| eng.slot_eid(s)).filter(|&e| eng.is_live(e));
            eprintln!("#939 {case}: {out:?}、 W の場所 {w_slot:?} (生きた行 {w_row:x?})、 L の場所 {}", slot24(l));
            let fives: Vec<u64> = eng.pull_raw("t.k", 5u32);
            match case {
                "old" | "gone" => {
                    assert_eq!(w_row, None, "削除より前に作られた W が生きた行になった ({case})");
                    assert_eq!(fives, y.filter(|_| y_name == Some(5)).into_iter().collect::<Vec<_>>(), "名前 5 の行 ({case})");
                }
                "new" | "new-translated" | "fresh" => {
                    let w_row = w_row.unwrap_or_else(|| panic!("削除の後に作られた W が生きた行にならない ({case})"));
                    assert_ne!(Some(w_row), y, "W が Y に束なった ({case})");
                    assert_eq!((eng.get(w_row, "t.k"), eng.get(w_row, "t.v")), (Some(5), Some(99)), "W の行の中身 ({case})");
                }
                _ => {
                    assert_eq!(w_row, y, "削除の後に足した同じ名前の Y に W が束ならない ({case})");
                    assert_eq!(eng.get(y.unwrap(), "t.v"), Some(99), "W の書き込みが同じデッキの Y に当たらない ({case})");
                }
            }
            if case != "same" {
                if let Some(y) = y {
                    assert!(eng.is_live(y), "Y が消えた ({case})");
                    assert_ne!(w_slot, Some(slot24(y)), "W の identity が、 引いた後に場所を使い回した Y に束なった ({case})");
                    assert_eq!(eng.get(y, "t.k"), y_name.map(u64::from), "W の書き込みが Y の名前に当たった ({case})");
                    assert_eq!(eng.get(y, "t.v"), Some(70), "W の書き込みが Y の値に当たった ({case})");
                }
                // 束ねた先は、 アプリが書いた行 (Y) でない (#178 の数え: 自分が書いた行に相手の identity を束ねた回数)
                assert_eq!(eng.bind_over_local_writes(), 0, "W の identity を、 アプリが書いた行に束ねた ({case})");
            }
            if case == "gone" {
                assert!(!eng.is_live(eng.slot_eid(slot24(l))), "消えた L の場所を、 束ねが生かした ({case})");
            }
        }
    }

    /// #939 の読み直し [A3]: 名前で束ねる受信が名前 5 の生きた行 L (自分の行) を引いた後・束ねる前 (割り込み点 `apply_hook`) に、 アプリが
    /// L を名前 6 に改名する。 改名より後に作られた W (peer 2 の名前 5 の行) は L に束ねない (今その名前の行は無い = 名前 5 の新しいデッキ)。
    /// 改名より前 (L が名前 5 を持った後) に作られた W は L に束ねる (改名を知らずに古い名前で作った行は同じデッキ)。
    ///
    /// 直す前 (行の lock の下で 「生きている + 場所の最後の行」 だけを見る): `after` で W を L に束ね、 W の名前の書き込み (改名より新しい)
    /// が L の名前を 5 に書き戻した。 `before` は直す前も同じ答え (前の名前の持ち主の確かめが要ることを見る)。
    #[test]
    fn a_bind_does_not_land_on_a_row_renamed_after_lookup() {
        for (case, after) in [("after", true), ("before", false)] {
            let (_rm, eng, syncer) = reuse_engine(&format!("bind939_rename_{case}"), true);
            let (k, v) = (eng.himo_id("t.k").unwrap() as u16, eng.himo_id("t.v").unwrap() as u16);
            let l = eng.entity_in("t").unwrap();
            eng.tie_to(l, "t.k", 5u32);
            eng.tie_to(l, "t.v", 1u32);
            eng.oplog_commit();
            let named = eng.cell_hlc(l, k);
            // 改名 (割り込み点の中、 今の時計) は名前 5 を持ってから 50 ms 以上後。 W の作成はその間か、 改名の 10 秒後
            std::thread::sleep(std::time::Duration::from_millis(50));
            let created = if after { now_ns() / 1_000_000 + 10_000 } else { named.wall + 10 };
            let renamed = std::rc::Rc::new(std::cell::Cell::new(Hlc::ZERO));
            let (e, rr) = (eng.clone(), renamed.clone());
            apply_hook::set(move || {
                e.tie_to(l, "t.k", 6u32);
                e.oplog_commit();
                rr.set(e.cell_hlc(l, k));
            });
            let w = enchudb_oplog::make_eid(2, 100);
            let at = |wall: u64| Hlc { wall, logical: 0, peer: 2 };
            let out = syncer.apply_records(&[
                WireRecord::unsigned(at(created), 2, DecodedOp::Tie { eid: w, himo_id: k, value: 5 }),
                WireRecord::unsigned(at(created), 2, DecodedOp::Tie { eid: w, himo_id: v, value: 9 }),
            ]);
            let renamed = renamed.get();
            assert!(renamed.wall > named.wall, "前提: 割り込み点で L を改名した ({case}: {named:?} → {renamed:?})");
            assert_eq!(created > renamed.wall, after, "前提: W の作成と改名の前後 ({case}: {created} / {renamed:?})");
            assert!(created > named.wall, "前提: W は L が名前 5 を持った後に作られた ({case})");
            let w_slot = eng.resolve_remote_eid_existing(w).map(slot24);
            let w_row = w_slot.map(|s| eng.slot_eid(s)).filter(|&e| eng.is_live(e));
            eprintln!("#939 [A3] {case}: {out:?}、 W の場所 {w_slot:?} (生きた行 {w_row:x?})、 L の場所 {}", slot24(l));
            assert_eq!(eng.get(l, "t.k"), Some(6), "W の名前の書き込みが改名した L の名前を書き戻した ({case})");
            if after {
                let w_row = w_row.unwrap_or_else(|| panic!("改名の後に作られた W が生きた行にならない ({case})"));
                assert_ne!(w_row, l, "改名の後に作られた W を、 引いた後に改名した L に束ねた ({case})");
                assert_eq!((eng.get(w_row, "t.k"), eng.get(w_row, "t.v")), (Some(5), Some(9)), "W の行の中身 ({case})");
                assert_eq!(eng.get(l, "t.v"), Some(1), "W の書き込みが L に当たった ({case})");
            } else {
                assert_eq!(w_row, Some(l), "改名の前に作られた W が、 改名した L (同じデッキ) に束ならない ({case})");
            }
        }
    }

    /// #939 の読み直し [A4]: 名前で束ねる受信が名前 5 の生きた行 L を引いた後・束ねる前 (割り込み点 `apply_hook`) に、 別の受信 (並んだ
    /// link) が同じ W の名前の無い書き込みで場所 S を払い出し、 W の削除で S を消す。 束ねは先にある写像 S を返し、 S を生かさない (W の
    /// 削除が戻らない)。 前は束ねが S を生かし、 中身の無い生きた行が残った。
    #[test]
    fn a_bind_that_finds_a_mapping_made_meanwhile_does_not_revive_it() {
        let (_rm, eng, syncer) = reuse_engine("bind939_mapped", true);
        let (k, v) = (eng.himo_id("t.k").unwrap() as u16, eng.himo_id("t.v").unwrap() as u16);
        let l = eng.entity_in("t").unwrap();
        eng.tie_to(l, "t.k", 5u32);
        eng.tie_to(l, "t.v", 1u32);
        eng.oplog_commit();
        let now = now_ns() / 1_000_000;
        let w = enchudb_oplog::make_eid(2, 100);
        let at = |wall: u64| Hlc { wall, logical: 0, peer: 2 };
        let e = eng.clone();
        apply_hook::set(move || {
            // 並んだ link の受信 (`apply_one` と同じ道): W の名前の無い書き込みで場所を払い出し、 W の削除を当てる
            let s = e.resolve_remote_eid(w, v).expect("前提: W に場所を払い出した");
            e.remote_tie_apply(s, v, 8, at(now + 2));
            assert!(e.remote_delete_apply_foreign(w, at(now + 5)), "前提: W の削除が当たった");
        });
        syncer.apply_records(&[
            WireRecord::unsigned(at(now + 1), 2, DecodedOp::Tie { eid: w, himo_id: k, value: 5 }),
            WireRecord::unsigned(at(now + 1), 2, DecodedOp::Tie { eid: w, himo_id: v, value: 9 }),
        ]);
        let s = eng.resolve_remote_eid_existing(w).expect("前提: W の写像は並んだ受信の場所");
        assert_ne!(slot24(s), slot24(l), "前提: W の写像は L でない");
        assert!(!eng.is_live_unchecked(s), "束ねが、 並んだ受信が消した W の場所を生かした");
        // W (名前 5) は消えたデッキ 5 の一員 = L も消える (並ばずに W の削除を先に受けた時と同じ答え: 束ねが削除優先で L を消す)
        assert!(!eng.is_live(l), "W の削除 (名前 5 のデッキ) の後も L が生きている");
        assert!(eng.pull_raw("t.k", 5u32).is_empty());
    }

    /// #925: 消えた翻訳した行 F0 (C の行) 宛ての、 同じ表を指す Ref の Tie (F0 の削除を知らない B の書き込み) が届き、 Ref の的 (初めて
    /// 見る B の行 T) の払い出しが、 満杯の表で F0 の場所を使い回しても、 その Tie は T に当たらない (F0 は消えている = 削除優先で捨てる)。
    ///
    /// 前は当てる行を値を引いた後に取っていて、 F0 の場所の最後の行 = 払い出したばかりの T に、 F0 宛ての書き込み (T を指す ref) を
    /// 当てた。
    #[test]
    fn a_ref_write_to_a_deleted_row_does_not_hit_the_target_that_reused_its_slot() {
        // 素の Tie (Ref の値 = 書き手の行の番号) と、 的の世界番号を同乗させた TieRef の両方
        for tie_ref in [false, true] {
            let path = format!("/tmp/enchudb_sync_refreuse_{}_{}_{}", tie_ref, std::process::id(), line!());
            let _ = std::fs::remove_dir_all(&path);
            struct Rm(String);
            impl Drop for Rm {
                fn drop(&mut self) {
                    let _ = std::fs::remove_dir_all(&self.0);
                }
            }
            let _rm = Rm(path.clone());
            let mut eng = Engine::create_with_capacity(&path, 65_536).unwrap();
            eng.define_table("t", 1).unwrap();
            eng.define_himo_in("t", "v", ValueType::Number, 0).unwrap();
            eng.define_ref_in("t", "next", "t").unwrap();
            eng.enable_sync_tables().unwrap();
            let eng = Engine::concurrentize_with_oplog(eng, 16 * 1024 * 1024).unwrap();
            eng.set_peer_id(1);
            let (v, next) = (eng.himo_id("t.v").unwrap() as u16, eng.himo_id("t.next").unwrap() as u16);
            let syncer = Syncer::new(eng.clone(), Arc::new(InMemoryTransport::new()));
            let f0 = enchudb_oplog::make_eid(3, 100);
            let base = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64;
            let made = WireRecord::unsigned(Hlc { wall: base, logical: 0, peer: 3 }, 3, DecodedOp::Tie { eid: f0, himo_id: v, value: 1 });
            let gone = WireRecord::unsigned(Hlc { wall: base + 1, logical: 0, peer: 3 }, 3, DecodedOp::Delete { eid: f0 });
            let out = syncer.apply_records(&[made, gone]);
            assert_eq!(out.applied, 2, "前提: F0 を作って消した ({out:?})");
            let f0_slot = eng.eid_slot(eng.resolve_remote_eid_existing(f0).unwrap());
            // B が (C の削除を知らずに) F0.next を B の行 T (番号 200、 まだ誰も知らない) に向けた
            let op = if tie_ref {
                DecodedOp::TieRef { eid: f0, himo_id: next, target: enchudb_oplog::make_eid(2, 200) }
            } else {
                DecodedOp::Tie { eid: f0, himo_id: next, value: 200 }
            };
            let out = syncer.apply_records(&[WireRecord::unsigned(Hlc { wall: base + 2, logical: 0, peer: 2 }, 2, op)]);
            let t = eng.resolve_remote_eid_existing(enchudb_oplog::make_eid(2, 200)).expect("前提: T に場所を払い出した");
            assert_eq!(eng.eid_slot(t), f0_slot, "前提: T は F0 の場所を使い回した (tie_ref = {tie_ref})");
            assert_eq!(out.applied, 0, "消えた F0 宛ての書き込みを当てた (tie_ref = {tie_ref}, {out:?})");
            assert_eq!(eng.get(t, "t.next"), None, "消えた F0 宛ての書き込みが、 F0 の場所を使い回した T に当たった (tie_ref = {tie_ref})");
        }
    }

    /// 読み直し [B4]: 名前で束ねる時 (`bind_by_primary_key`)、 作成より先に削除の届いた peer 3 の行 F (名前 7) の作成を受け、 名前 7 の
    /// 自分の行 L (その削除より前からある = 同じ行) を一緒に消す。 L を引いた後・消す前に、 アプリが L を消して場所を M が使い回す。
    /// M は消えない。
    ///
    /// falsify: 照合なしで消す (`remote_delete_apply(l, t)`、 前の形) と M が消える。
    #[test]
    fn binding_by_name_does_not_delete_the_row_that_reused_the_slot() {
        let (_rm, eng, syncer) = reuse_engine("b4bind", true);
        let k = eng.himo_id("t.k").unwrap() as u16;
        let l = eng.entity_in("t").unwrap();
        eng.tie_to(l, "t.k", 7u32);
        let now = now_ns();
        let f = enchudb_oplog::make_eid(3, 5);
        // F の削除が作成より先に届く (写像が無い = 退避表に載る)
        let deleted = Hlc { wall: now + 5_000_000_000, logical: 0, peer: 3 };
        syncer.apply_records(&[WireRecord::unsigned(deleted, 3, DecodedOp::Delete { eid: f })]);
        assert_eq!(eng.deleted_before_create(f), Some(deleted), "前提: F の削除が退避表にある");
        let m = std::rc::Rc::new(std::cell::Cell::new(0u64));
        let (e, mm) = (eng.clone(), m.clone());
        apply_hook::set(move || {
            e.delete(l);
            let m = e.entity_in("t").unwrap();
            e.tie_to(m, "t.v", 1u32);
            mm.set(m);
        });
        let created = Hlc { wall: now + 4_000_000_000, logical: 0, peer: 3 };
        syncer.apply_records(&[WireRecord::unsigned(created, 3, DecodedOp::Tie { eid: f, himo_id: k, value: 7 })]);
        let m = m.get();
        assert_ne!(m, 0, "前提: 割り込み点を通った");
        assert_eq!(slot24(m), slot24(l), "前提: M は L の場所を使い回した");
        assert!(eng.is_live(m), "名前で束ねる時の 「一緒に消える」 が、 L を引いた後に場所を使い回した M を消した");
        assert_eq!(eng.get(m, "t.v"), Some(1));
    }

    /// 読み直し [B4] の守り: 名前で束ねる時の 「一緒に消える」 行が、 前の名前の持ち主 (`former_pk_holder`、 改名した行) で、 場所を使い回した
    /// 行 (世代 1) の時も消える (`former_pk_holder` は番号を世代込みで返す。 場所だけを返すと、 lock の下の比べで 「もう居ない行」 と
    /// 読まれて消えない)。
    ///
    /// falsify: `former_pk_holder` が場所だけ (世代 0) の eid を返すと、 改名した行 L が残る。
    #[test]
    fn binding_by_a_former_name_deletes_the_renamed_row_on_a_reused_slot() {
        let (_rm, eng, syncer) = reuse_engine("b4former", true);
        let k = eng.himo_id("t.k").unwrap() as u16;
        let x0 = eng.entity_in("t").unwrap();
        eng.delete(x0);
        let l = eng.entity_in("t").unwrap();
        assert_ne!(l >> 24 & 0xFF, 0, "前提: L は場所を使い回した行 (世代 > 0)");
        eng.tie_to(l, "t.k", 7u32);
        let named7 = eng.cell_hlc(l, k);
        eng.tie_to(l, "t.k", 8u32);
        // peer 3 の行 F は L が名前 7 だった間に作られ (改名の前)、 作成より先に削除が届く
        let created = Hlc { wall: named7.wall, logical: named7.logical, peer: 3 };
        assert!(
            eng.former_pk_holder(k, PkValue::Local(7), created).is_some_and(|h| slot24(h) == slot24(l)),
            "前提: 名前 7 の前の持ち主は L"
        );
        let f = enchudb_oplog::make_eid(3, 5);
        let deleted = Hlc { wall: now_ns() + 5_000_000_000, logical: 0, peer: 3 };
        syncer.apply_records(&[WireRecord::unsigned(deleted, 3, DecodedOp::Delete { eid: f })]);
        syncer.apply_records(&[WireRecord::unsigned(created, 3, DecodedOp::Tie { eid: f, himo_id: k, value: 7 })]);
        assert!(!eng.is_live(l), "作成より先に消えた F と同じ行 (前に名前 7 だった L) が消えなかった");
    }

    /// #928 の読み直し [4]: 名前で束ねる時 (`bind_remote_eid_by_pk`)、 束ねた行にその名前の削除 (#513) を当てる前に、 引いた行 L をアプリが
    /// 消して (名前 7 の削除を覚える) 場所を M (名前なし) が使い回す。 M は消えない (L 宛ての削除を M に当てない)。
    ///
    /// falsify: 照合なしで消す (前の形) と、 M の名前の版数 (無し) が削除より古いので M が消える。
    #[test]
    fn binding_by_name_does_not_apply_the_names_deletion_to_the_row_that_reused_the_slot() {
        let (_rm, eng, syncer) = reuse_engine("b4pk", true);
        let k = eng.himo_id("t.k").unwrap() as u16;
        let l = eng.entity_in("t").unwrap();
        eng.tie_to(l, "t.k", 7u32);
        let m = std::rc::Rc::new(std::cell::Cell::new(0u64));
        let (e, mm) = (eng.clone(), m.clone());
        apply_hook::set(move || {
            e.delete(l);
            let m = e.entity_in("t").unwrap();
            e.tie_to(m, "t.v", 1u32);
            mm.set(m);
        });
        // peer 3 の行 F (名前 7) の作成。 L の削除より後に作られた (名前の削除で F は消えない)
        let created = Hlc { wall: now_ns() + 10_000_000_000, logical: 0, peer: 3 };
        let f = enchudb_oplog::make_eid(3, 5);
        syncer.apply_records(&[WireRecord::unsigned(created, 3, DecodedOp::Tie { eid: f, himo_id: k, value: 7 })]);
        let m = m.get();
        assert_ne!(m, 0, "前提: 割り込み点を通った");
        assert_eq!(slot24(m), slot24(l), "前提: M は L の場所を使い回した");
        assert_ne!(eng.deleted_primary_key_count(), 0, "前提: 名前 7 の削除を覚えている");
        assert!(eng.is_live(m), "束ねた行への名前の削除 (#513) が、 L を引いた後に場所を使い回した M を消した");
        assert_eq!(eng.get(m, "t.v"), Some(1));
    }

    /// #1113: 1 行に束ねた peer 2 の行 F1・F2 のうち、 F2 宛ての書き込みの行を引いた後・行の lock の前に、 別の書き手が F1 と F2 を切り離す。
    /// 書き込みは F2 の新しい行に当たる (F1 の行には書かない)。
    ///
    /// falsify: `hold_remote_row` の付け替わったかの確かめを外すと、 F1 の行の列が変わる。
    #[test]
    fn a_write_follows_its_row_when_split_off_after_resolving() {
        let (_rm, eng, syncer) = reuse_engine("i1113mv", true);
        let (k, v) = (eng.himo_id("t.k").unwrap() as u16, eng.himo_id("t.v").unwrap() as u16);
        let at = |wall| Hlc { wall, logical: 0, peer: 2 };
        let (f1, f2) = (enchudb_oplog::make_eid(2, 5), enchudb_oplog::make_eid(2, 6));
        let tie = |t, eid, himo_id, value| WireRecord::unsigned(at(t), 2, DecodedOp::Tie { eid, himo_id, value });
        syncer.apply_records(&[tie(1_000, f1, k, 7), tie(3_000, f2, k, 7)]);
        let row = eng.resolve_remote_eid_existing(f1).unwrap();
        assert_eq!(eng.resolve_remote_eid_existing(f2), Some(row), "前提: 同じ名前の 2 行を 1 行に束ねた");
        let e = eng.clone();
        apply_hook::set(move || {
            // F1 は F2 が作られる前に改名していた
            assert!(e.split_for_rename(row, f1, k, 8, at(2_000)).unwrap().is_some(), "前提: 切り離した");
        });
        syncer.apply_records(&[tie(4_000, f2, v, 42)]);
        let (r1, r2) = (eng.resolve_remote_eid_existing(f1).unwrap(), eng.resolve_remote_eid_existing(f2).unwrap());
        assert_ne!(r1, r2, "前提: 割り込み点を通った");
        assert_eq!((eng.get(r1, "t.v"), eng.get(r2, "t.v")), (None, Some(42)), "切り離した後の書き込みが、 別の identity の行に当たった");
    }

    /// 読み直し [B5] (#921 と #922 の組): peer 2 の、 自分の行 X 宛ての名前の書き込み (改名 8) を引いた後・行の lock の前に、 アプリが X を
    /// 消して場所を Y が使い回す。 その書き込みは、 使い回しの後に届いた時 (入口で捨てる) と同じく消えた行への改名として扱い、 名前 8 も
    /// X の削除の時刻に消した名前にする (`name_given_to_gone_own_row`)。
    ///
    /// falsify: `!holds` の枝で入口からもう一度通さずに捨てると、 名前 8 が消した名前にならない。
    #[test]
    fn a_name_write_to_a_row_reused_after_resolving_is_handled_like_at_the_entry() {
        let (_rm, eng, syncer) = reuse_engine("b5name", true);
        let k = eng.himo_id("t.k").unwrap() as u16;
        let x = eng.entity_in("t").unwrap();
        eng.tie_to(x, "t.k", 7u32);
        let seen = std::rc::Rc::new(std::cell::Cell::new((0u64, Hlc::ZERO)));
        let (e, ss) = (eng.clone(), seen.clone());
        apply_hook::set(move || {
            e.delete(x);
            let t = e.tombstone_hlc(x);
            let y = e.entity_in("t").unwrap();
            e.tie_to(y, "t.k", 1u32);
            ss.set((y, t));
        });
        let before = eng.cell_hlc(x, k).wall - 1;
        let out = syncer.apply_records(&[WireRecord::unsigned(
            Hlc { wall: before, logical: 0, peer: 2 },
            2,
            DecodedOp::Tie { eid: x, himo_id: k, value: 8 },
        )]);
        let (y, t_x) = seen.get();
        assert_ne!(y, 0, "前提: 割り込み点を通った");
        assert_eq!(slot24(y), slot24(x), "前提: Y は X の場所を使い回した");
        assert_ne!(t_x, Hlc::ZERO, "前提: X の削除の版数");
        assert_eq!(out.applied, 0, "消えた行への名前の書き込みを当てた ({out:?})");
        assert_eq!(
            eng.name_deleted_at(k, PkValue::Local(8)),
            Some(t_x),
            "引いた後に使い回された X への改名 8 を、 消えた行への改名として扱わなかった"
        );
        // #1097: the same address, but written *after* the tombstone.
        syncer.apply_records(&[WireRecord::unsigned(
            Hlc { wall: t_x.wall + 1, logical: 0, peer: 2 },
            2,
            DecodedOp::Tie { eid: x, himo_id: k, value: 9 },
        )]);
        assert_eq!(eng.name_deleted_at(k, PkValue::Local(9)), None);
        assert!(eng.is_live(y), "Y が消えた");
        assert_eq!(eng.get(y, "t.k"), Some(1));
    }

    /// 固定 path だと並列 test run (別 binary / 前回 run の残骸) と衝突するため pid を混ぜる
    fn test_path(name: &str) -> String {
        format!("/tmp/enchudb_sync_{}_{}.db", name, std::process::id())
    }

    fn new_eng(path: &str, peer: PeerId) -> Arc<Engine> {
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(format!("{}.oplog", path));
        let _ = std::fs::remove_file(format!("{}.tables", path));
        let _ = std::fs::remove_file(format!("{}.crc", path));
        let _ = std::fs::remove_file(format!("{}.db.lock", path));
        {
            let mut eng = Engine::create_standalone(path).unwrap();
            // 0.8.0: user table 経路で使う (= anonymous は enable_sync_tables で
            // 閉じるため)。 既存 test の "rows.val" himo は "rows.val" 名前空間に。
            eng.define_table("rows", 1000).unwrap();
            eng.define_himo_in("rows", "val", ValueType::Number, 100).unwrap();
            // vid 翻訳が要るのは text (Tag/Leaf) だけ。 `dropped_vocab` の test 用。
            eng.define_himo_in("rows", "name", ValueType::Tag, 100).unwrap();
            eng.enable_sync_tables().unwrap();
            eng.flush().unwrap();
        }
        let eng = Engine::open_concurrent_with_oplog(path, 4 * 1024 * 1024).unwrap();
        eng.set_peer_id(peer);
        eng
    }

    #[test]
    fn lww_newer_wins() {
        let path_a = test_path("a");
        let eng_a = new_eng(&path_a, 1);
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng_a.clone(), transport.clone());

        // peer 2 からの古い op
        let eid = enchudb_oplog::make_eid(2, 7);
        let rec_old = WireRecord::unsigned(Hlc { wall: 100, logical: 0, peer: 2 }, 2, DecodedOp::Tie { eid, himo_id: 0, value: 10 });
        let rec_new = WireRecord::unsigned(Hlc { wall: 200, logical: 0, peer: 2 }, 2, DecodedOp::Tie { eid, himo_id: 0, value: 20 });
        let out = syncer.apply_records(&[rec_new.clone(), rec_old.clone()]);
        assert_eq!(out.applied, 1);
        assert_eq!(out.skipped, 1);

        // より古い HLC で再送しても skip
        let out2 = syncer.apply_records(&[rec_old.clone()]);
        assert_eq!(out2.applied, 0);
        assert_eq!(out2.skipped, 1);

        let _ = std::fs::remove_dir_all(&path_a); // v10: DB は directory
        let _ = std::fs::remove_file(path_a);
    }

    /// **翻訳できない remote vid を cell に書かない。**
    ///
    /// text の vid は author ローカルな番号でしかない。 `Vocab` op を受け損ねた
    /// (ring buffer の巻き込み / プロセスを跨いだ) 状態で生値のまま書くと、 その番号が
    /// 指す**無関係な local 文字列**が入る。 実地では `path` 列に別行の PK、
    /// `size` 列に mtime、 `key` 列に hash が現れた (15962 行中 12 行)。
    ///
    /// ここでは local に文字列を 1 つ intern してから、 その vid を「remote の vid」と
    /// して Vocab 無しで送りつける。 旧実装はこれを素通しして local 文字列を書いていた。
    #[test]
    fn untranslatable_remote_vid_is_dropped_not_written() {
        let path_a = test_path("vocabgap_a");
        let eng_a = new_eng(&path_a, 1);
        let hid = eng_a.himo_id("rows.name").expect("rows.name") as u16;

        // local に 1 つ intern → この vid が「無関係な既存文字列」の役。
        let local_eid = enchudb_oplog::make_eid(1, 1);
        eng_a.tie_text_to(local_eid, "rows.name", "LOCAL-ONLY");
        let colliding_vid = eng_a.vocab_id_bytes(b"LOCAL-ONLY").expect("interned");

        // peer 2 が同じ番号を自分の vid として使った体で、 Vocab 無しに Tie だけ送る。
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng_a.clone(), transport.clone());
        let remote_eid = enchudb_oplog::make_eid(2, 9);
        let rec = WireRecord::unsigned(
            Hlc { wall: 100, logical: 0, peer: 2 },
            2,
            DecodedOp::Tie { eid: remote_eid, himo_id: hid, value: colliding_vid as u64 },
        );
        let out = syncer.apply_records(&[rec]);

        assert_eq!(out.applied, 0, "翻訳不能な vid は適用しない");
        assert_eq!(out.dropped_vocab, 1, "捨てたことを数える");
        // 相手の entity に local 文字列が漏れていない。
        if let Some(local) = eng_a.resolve_remote_eid_existing(remote_eid) {
            assert_eq!(
                eng_a.get_text_owned(local, "rows.name"),
                None,
                "未翻訳 vid の生値が書かれてはいけない"
            );
        }

        // Vocab が届けば通る。
        let recs = vec![
            WireRecord::unsigned(
                Hlc { wall: 200, logical: 0, peer: 2 },
                2,
                DecodedOp::Vocab { vid: colliding_vid, bytes: b"REMOTE-VALUE".to_vec() },
            ),
            WireRecord::unsigned(
                Hlc { wall: 201, logical: 0, peer: 2 },
                2,
                DecodedOp::Tie { eid: remote_eid, himo_id: hid, value: colliding_vid as u64 },
            ),
        ];
        let out2 = syncer.apply_records(&recs);
        assert_eq!(out2.dropped_vocab, 0);
        let local = eng_a.resolve_remote_eid_existing(remote_eid).expect("mapping");
        assert_eq!(
            eng_a.get_text_owned(local, "rows.name").as_deref(),
            Some(&b"REMOTE-VALUE"[..])
        );

        let _ = std::fs::remove_dir_all(&path_a); // v10: DB は directory
        let _ = std::fs::remove_file(path_a);
    }

    #[test]
    fn two_peer_pull_and_apply() {
        let path_a = test_path("2peer_a");
        let eng_a = new_eng(&path_a, 1);
        let transport = Arc::new(InMemoryTransport::new());

        // peer 2 が tie した体で transport に直接 publish
        let eid_b = enchudb_oplog::make_eid(2, 3);
        transport.publish(2, vec![
            WireRecord::unsigned(Hlc { wall: 100, logical: 0, peer: 2 }, 2, DecodedOp::Tie { eid: eid_b, himo_id: 0, value: 42 }),
        ]);

        let syncer = Syncer::new(eng_a.clone(), transport.clone() as Arc<dyn Transport>);
        let out = syncer.pull_once(2);
        assert_eq!(out.applied, 1);

        // #9: peer A は foreign eid をそのまま使わず、 自分の eid 空間の local eid に
        // 翻訳して置く。 元の foreign local (=3) ではなく翻訳後の eid で値を引く。
        let local = eng_a
            .resolve_remote_eid_existing(eid_b)
            .expect("translation mapping should exist after apply");
        let v = eng_a.get(local, "rows.val");
        assert_eq!(v, Some(42));

        let _ = std::fs::remove_dir_all(&path_a); // v10: DB は directory
        let _ = std::fs::remove_file(path_a);
    }

    #[test]
    fn pull_incremental_advances_cursor() {
        let path_a = test_path("cursor_a");
        let eng_a = new_eng(&path_a, 1);
        let transport = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng_a.clone(), transport.clone() as Arc<dyn Transport>);

        // 1st round
        transport.publish(2, vec![WireRecord::unsigned(Hlc { wall: 100, logical: 0, peer: 2 }, 2, DecodedOp::Tie { eid: enchudb_oplog::make_eid(2, 1), himo_id: 0, value: 10 })]);
        let out1 = syncer.pull_once(2);
        assert_eq!(out1.received, 1);

        // 2nd pull should see only new records
        transport.publish(2, vec![WireRecord::unsigned(Hlc { wall: 200, logical: 0, peer: 2 }, 2, DecodedOp::Tie { eid: enchudb_oplog::make_eid(2, 2), himo_id: 0, value: 20 })]);
        let out2 = syncer.pull_once(2);
        assert_eq!(out2.received, 1);
        assert_eq!(out2.applied, 1);

        let _ = std::fs::remove_dir_all(&path_a); // v10: DB は directory
        let _ = std::fs::remove_file(path_a);
    }

    // ──────────────── request4: SubscriptionFilter / per-peer publish ────────────────

    /// SubscriptionFilter 未設定 (= default AllRecords) で、 publish_since が
    /// 旧 broadcast 経路と等価に動く事を確認。
    #[test]
    fn default_filter_is_backward_compatible() {
        let path_a = test_path("default_filter");
        let eng_a = new_eng(&path_a, 1);
        let transport = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng_a.clone(), transport.clone() as Arc<dyn Transport>);

        // peer 2/3 を transport に register (known_peers 経由で per-peer publish される)
        transport.register_peer(2);
        transport.register_peer(3);

        // peer 1 で書き込み → publish_since で他 peer に配信
        let e = eng_a.entity_in("rows").unwrap();
        eng_a.tie_async(e, "rows.val", 42);
        eng_a.flush_writes();
        eng_a.oplog_sync().unwrap();
        // 0.8.0: publish path が _sync_ops 経由になったので transfer を明示発火
        // (= 通常運用では consumer thread の fsync interval で自動だが、 test
        // では同期的に進める)
        eng_a.transfer_oplog_to_sync_ops();
        let count = syncer.publish_since(Hlc::ZERO);
        assert!(count > 0, "should publish at least the tie record");

        // peer 2 と peer 3 が pull_as すると同じ records を受信できる (default filter)
        let recs_2 = transport.pull_as(2, 1, Hlc::ZERO);
        let recs_3 = transport.pull_as(3, 1, Hlc::ZERO);
        assert_eq!(recs_2.len(), recs_3.len(), "default filter should send same set to all peers");
        assert!(recs_2.iter().any(|r| matches!(r.op, DecodedOp::Tie { value: 42, .. })));

        let _ = std::fs::remove_dir_all(&path_a); // v10: DB は directory
        let _ = std::fs::remove_file(path_a);
    }

    /// 自前 SubscriptionFilter で peer 別に絞った配信ができる事を確認。
    #[test]
    fn custom_filter_can_partition_records_per_peer() {
        use crate::subscription::SubscriptionFilter;

        let path_a = test_path("partition_filter");
        let eng_a = new_eng(&path_a, 1);
        let transport = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng_a.clone(), transport.clone() as Arc<dyn Transport>);

        transport.register_peer(2);
        transport.register_peer(3);

        // 「peer 2 にだけ送る」 filter
        struct OnlyToPeer2;
        impl SubscriptionFilter for OnlyToPeer2 {
            fn should_send(&self, target: PeerId, _r: &WireRecord) -> bool {
                target == 2
            }
        }
        syncer.set_subscription_filter(Arc::new(OnlyToPeer2));

        let e = eng_a.entity_in("rows").unwrap();
        eng_a.tie_async(e, "rows.val", 77);
        eng_a.flush_writes();
        eng_a.oplog_sync().unwrap();
        eng_a.transfer_oplog_to_sync_ops();
        syncer.publish_since(Hlc::ZERO);

        let recs_2 = transport.pull_as(2, 1, Hlc::ZERO);
        let recs_3 = transport.pull_as(3, 1, Hlc::ZERO);
        // peer 2 は受信、 peer 3 は 0 件
        assert!(recs_2.iter().any(|r| matches!(r.op, DecodedOp::Tie { value: 77, .. })));
        assert!(recs_3.iter().all(|r| !matches!(r.op, DecodedOp::Tie { value: 77, .. })),
            "peer 3 should not see value=77 (filter excludes)");

        let _ = std::fs::remove_dir_all(&path_a); // v10: DB は directory
        let _ = std::fs::remove_file(path_a);
    }

    /// #964: `hold_cursor_file` の間、 cursor が進んでも置き場は書かない。 `save_cursors_through` は写しの位置まで書き、 置き場の
    /// 位置を下げない (並んだ書き出しの写しが前後して届いても、 link × author ごとに大きい方)。 開き直すと書いた位置から読む。
    #[test]
    fn save_cursors_through_never_lowers_the_file() {
        let path = test_path("cursorfile");
        let eng = new_eng(&path, 2);
        let file = std::path::PathBuf::from(format!("{path}.cursors"));
        let _ = std::fs::remove_file(&file);
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng.clone(), transport.clone()).with_cursor_path(file.clone());
        syncer.hold_cursor_file(true);
        let at = |wall: u64| Hlc { wall, logical: 0, peer: 1 };
        let set = |link: PeerId, author: PeerId, h: Hlc| {
            syncer.last_pulled.lock().unwrap().entry(link).or_default().insert(author, h);
        };
        set(1, 1, at(10));
        let m10 = syncer.cursor_mark();
        set(1, 1, at(20));
        set(1, 3, at(5));
        let m20 = syncer.cursor_mark();
        syncer.save_cursors();
        assert!(!file.exists(), "hold の間に置き場を書いた");
        syncer.save_cursors_through(m20);
        syncer.save_cursors_through(m10);
        // 別の link だけの写し: 書いた位置は残す
        let only7 = CursorMark([(7, [(7, at(3))].into_iter().collect())].into_iter().collect());
        syncer.save_cursors_through(only7);
        // 1 つが上がり 1 つが下がる写し: 上がった方を書き、 下がった方は書いた位置を残す
        let mixed = CursorMark([(1, [(1, at(10)), (3, at(6))].into_iter().collect())].into_iter().collect());
        syncer.save_cursors_through(mixed);
        drop(syncer);
        let back = Syncer::new(eng.clone(), transport).with_cursor_path(file.clone());
        let mut got = back.cursors_of(1);
        got.sort();
        assert_eq!(got, vec![(1, at(20)), (3, at(6))], "置き場の位置が下がった / 書いていない");
        assert_eq!(back.cursors_of(7), vec![(7, at(3))]);
        drop(back);
        drop(eng);
        let _ = std::fs::remove_file(&file);
        let _ = std::fs::remove_dir_all(&path);
    }

    /// review965 F3: 置き場を書けなかった回は、 書いた位置を上げない。 書けるようになったら、 同じ位置の写しでも書く (前は書けなかった
    /// 位置を 「書いた」 と覚え、 位置が次に上がるまで書き直さなかった)。
    #[test]
    fn save_cursors_through_retries_after_a_failed_write() {
        let path = test_path("cursorfail");
        let eng = new_eng(&path, 2);
        let dir = std::path::PathBuf::from(format!("{path}.cursordir"));
        let _ = std::fs::remove_dir_all(&dir);
        let file = dir.join("cursors");
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng.clone(), transport.clone()).with_cursor_path(file.clone());
        syncer.hold_cursor_file(true);
        let at = Hlc { wall: 10, logical: 0, peer: 1 };
        syncer.last_pulled.lock().unwrap().entry(1).or_default().insert(1, at);
        let mark = syncer.cursor_mark();
        // 置き場の directory が無い: 書けない
        syncer.save_cursors_through(mark.clone());
        assert!(!file.exists(), "前提: 置き場を書けなかった");
        std::fs::create_dir_all(&dir).unwrap();
        syncer.save_cursors_through(mark);
        drop(syncer);
        let back = Syncer::new(eng.clone(), transport).with_cursor_path(file.clone());
        let got = back.cursors_of(1);
        drop(back);
        drop(eng);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&path);
        assert_eq!(got, vec![(1, at)], "書けなかった位置を書いたと覚え、 書けるようになっても書き直さない");
    }

    /// #762: 中継が取り直した state から差分に任せる record を外す時、 外した Vocab を残した Tie が指していれば、 その Vocab は
    /// Tie の版数に付け替えて残る (同じ語を持つ、 as_of より前の cell)。 Number の列の同じ値は語ではない。 中継でなければ何も
    /// 外さない。 cursor が as_of より先なら cursor まで残す。
    #[test]
    fn records_left_to_the_diff_keeps_a_vocab_a_kept_tie_needs() {
        use enchudb_engine::transport::StateBatch;
        let path = test_path("leftdiff");
        let eng = new_eng(&path, 2);
        let transport: Arc<dyn Transport> = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng.clone(), transport);
        let (val, name) = (eng.himo_id("rows.val").unwrap() as u16, eng.himo_id("rows.name").unwrap() as u16);
        let at = |wall: u64, peer: PeerId| Hlc { wall, logical: 0, peer };
        let eid = |l: u32| enchudb_oplog::make_eid(1, l);
        let rec = |h: Hlc, by: PeerId, op: DecodedOp| WireRecord::unsigned(h, by, op);
        let as_of = at(100, 1);
        let records = vec![
            // 書き手が state を作っている間に書いた cell (語 7 が最初に出る)
            rec(at(130, 1), 1, DecodedOp::Vocab { vid: 7, bytes: b"word".to_vec() }),
            rec(at(130, 1), 1, DecodedOp::Tie { eid: eid(1), himo_id: name, value: 7 }),
            // Number の列の 7 (語ではない)
            rec(at(50, 1), 1, DecodedOp::Tie { eid: eid(3), himo_id: val, value: 7 }),
            // 同じ語を持つ古い cell
            rec(at(60, 1), 1, DecodedOp::Tie { eid: eid(2), himo_id: name, value: 7 }),
            rec(at(70, 1), 1, DecodedOp::Tie { eid: eid(4), himo_id: name, value: 7 }),
            // 別の peer の時計の版数 (as_of より後でも残す)
            rec(at(140, 9), 1, DecodedOp::Tie { eid: eid(5), himo_id: val, value: 1 }),
            // as_of より後、 cursor の手前
            rec(at(110, 1), 1, DecodedOp::Tie { eid: eid(6), himo_id: val, value: 2 }),
            rec(at(125, 1), 1, DecodedOp::Tie { eid: eid(7), himo_id: val, value: 3 }),
        ];
        let batch = StateBatch { records, as_of, complete: true };
        let shape = |v: &[WireRecord]| -> Vec<(u64, PeerId, String)> {
            v.iter()
                .map(|r| {
                    let what = match &r.op {
                        DecodedOp::Vocab { vid, .. } => format!("vocab {vid}"),
                        DecodedOp::Tie { eid, .. } => format!("tie {}", enchudb_oplog::eid_local(*eid)),
                        _ => "other".to_string(),
                    };
                    (r.hlc.wall, r.hlc.peer, what)
                })
                .collect()
        };
        assert!(syncer.records_left_to_the_diff(1, 1, &batch, false).is_none(), "中継でなければ外さない");
        let kept = syncer.records_left_to_the_diff(1, 1, &batch, true).expect("as_of より後の書き手の record がある");
        assert_eq!(
            shape(&kept),
            vec![
                (50, 1, "tie 3".to_string()),
                (60, 1, "vocab 7".to_string()),
                (60, 1, "tie 2".to_string()),
                (70, 1, "tie 4".to_string()),
                (140, 9, "tie 5".to_string()),
            ]
        );
        // cursor が as_of より先 (120): そこまでの record は差分でもう届かないので残す
        syncer.last_pulled.lock().unwrap().entry(1).or_default().insert(1, at(120, 1));
        let kept = syncer.records_left_to_the_diff(1, 1, &batch, true).unwrap();
        assert!(shape(&kept).contains(&(110, 1, "tie 6".to_string())), "cursor の手前の record は残す");
        assert!(!shape(&kept).contains(&(125, 1, "tie 7".to_string())), "cursor より後の書き手の record は差分に任せる");
        // 外す物が無ければ写しを作らない
        let quiet = StateBatch { records: batch.records[2..5].to_vec(), as_of, complete: true };
        assert!(syncer.records_left_to_the_diff(1, 1, &quiet, true).is_none());

        drop(syncer);
        drop(eng);
        let _ = std::fs::remove_dir_all(&path);
    }

    /// #949: publish が配る record (peer ごと、 `SubscriptionFilter` 込み、 並びも)・数・配らなかった記録 (#219) が、 直す前の集め方
    /// (配ってよい行の payload を全部写して decode し、 版数で絞る。 peer ごとに集め直す) から作った参照と同じ。 ring の書き手は 3 人
    /// (自分の Tie と Vocab、 中継した 2 人の Vocab。 中継した版数は自分の版数の前と後に散る)。 broadcast の道 (peer の居ない
    /// transport) と、 peer 1 人 (自分だけ) / 複数の道、 `publish_since_for_peer`。
    ///
    /// #955: filter は落とす物 (`Pick`) と全部を通す物 (`AllRecords`)、 transport は借りて受ける形を上書きする / しない、 宛先ごとに違う
    /// 捨てる位置 (`publish_floor`、 ホストの client の形) を持つ / 持たない、 の組で。 全部を通す filter の時だけ、 集める前に全部の宛先の
    /// 捨てる位置の最小で絞る (配る record と配らなかった記録は同じ。 数は transport に渡した数)。
    ///
    /// #962: 位置を言わない宛先がある組 (集める前に絞らない) と、 書き手の位置を言わない宛先がある組 (その書き手は絞らない) も。
    #[test]
    fn publish_hands_out_what_the_full_copy_did() {
        use std::sync::Mutex;
        /// 受けた record を宛先ごとに覚える (broadcast は `u32::MAX`)。 #955: `floors` があれば、 宛先ごとにその位置以下の record を
        /// 送らずに捨て (ホストの client の transport と同じ形)、 `publish_floor` で先に言う。 `refs` なら借りて受ける形を上書きする
        struct Rec {
            peers: Vec<PeerId>,
            got: Mutex<Vec<(PeerId, Vec<WireRecord>)>>,
            floors: Vec<(PeerId, Vec<(PeerId, Hlc)>)>,
            refs: bool,
            ref_calls: std::sync::atomic::AtomicUsize,
        }
        impl Rec {
            fn new(peers: Vec<PeerId>, floors: Vec<(PeerId, Vec<(PeerId, Hlc)>)>, refs: bool) -> Arc<Self> {
                Arc::new(Rec { peers, got: Mutex::new(Vec::new()), floors, refs, ref_calls: Default::default() })
            }
            fn floor_of(&self, to: PeerId) -> Option<&Vec<(PeerId, Hlc)>> {
                self.floors.iter().find(|(p, _)| *p == to).map(|(_, f)| f)
            }
            fn sends(&self, to: PeerId, r: &WireRecord) -> bool {
                self.floor_of(to).is_none_or(|f| f.iter().find(|(a, _)| *a == r.author_peer).is_none_or(|(_, h)| r.hlc > *h))
            }
        }
        impl Transport for Rec {
            fn pull(&self, _from: PeerId, _since: Hlc) -> Vec<WireRecord> {
                Vec::new()
            }
            fn publish(&self, _peer: PeerId, records: Vec<WireRecord>) {
                self.got.lock().unwrap().push((u32::MAX, records));
            }
            fn publish_to(&self, _from: PeerId, to: PeerId, records: Vec<WireRecord>) {
                self.got.lock().unwrap().push((to, records.into_iter().filter(|r| self.sends(to, r)).collect()));
            }
            fn publish_to_refs(&self, from: PeerId, to: PeerId, records: &[&WireRecord]) {
                if !self.refs {
                    return self.publish_to(from, to, records.iter().map(|r| (*r).clone()).collect());
                }
                self.ref_calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.got.lock().unwrap().push((to, records.iter().filter(|r| self.sends(to, r)).map(|r| (*r).clone()).collect()));
            }
            fn publish_floor(&self, _from: PeerId, to: PeerId) -> Option<Vec<(PeerId, Hlc)>> {
                self.floor_of(to).cloned()
            }
            fn known_peers(&self) -> Vec<PeerId> {
                self.peers.clone()
            }
        }
        struct Pick;
        impl SubscriptionFilter for Pick {
            fn should_send(&self, to: PeerId, r: &WireRecord) -> bool {
                match to {
                    5 => true,
                    6 => r.author_peer != 7,
                    7 => r.hlc.logical.is_multiple_of(2),
                    _ => false,
                }
            }
        }
        type Key = (Hlc, PeerId, [u8; 64], [u8; 8], Vec<u8>);
        let key = |r: &WireRecord| -> Key { (r.hlc, r.author_peer, r.signature, r.pubkey_fp, r.signed_bytes.clone()) };

        let path = test_path("949publish");
        let _rm = Rm(path.clone());
        let eng = new_eng(&path, 1);
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64;
        let rows: Vec<_> = (0..20).map(|_| eng.entity_in("rows").unwrap()).collect();
        for i in 0..300u32 {
            let e = rows[(i % 20) as usize];
            match i % 6 {
                0 => eng.tie_text_async(e, "rows.name", &format!("w{i}")),
                2 | 5 => {
                    let author = if i % 4 == 0 { 7 } else { 9 };
                    let wall = if i % 3 == 0 { 100 + u64::from(i) } else { now + 1_000_000 + u64::from(i % 13) };
                    let rec = WireRecord::unsigned(
                        Hlc { wall, logical: i % 5, peer: author },
                        author,
                        DecodedOp::Vocab { vid: i, bytes: format!("r{i}").into_bytes() },
                    );
                    assert!(eng.relay_record(&rec), "前提: 中継した record を WAL に載せた");
                }
                _ => eng.tie_async(e, "rows.val", i),
            }
        }
        eng.oplog_commit();
        eng.oplog_sync().unwrap();
        while eng.transfer_oplog_to_sync_ops() > 0 {}
        // 直す前の集め方
        let old = |since: Hlc| -> Vec<WireRecord> {
            eng.settled_sync_ops()
                .iter()
                .filter_map(|p| enchudb_oplog::oplog::decode_sync_ops_payload(p))
                .filter(|r| r.hlc > since)
                .map(WireRecord::from)
                .collect()
        };
        let all = old(Hlc::ZERO);
        let mut authors: Vec<PeerId> = all.iter().map(|r| r.author_peer).collect();
        authors.sort_unstable();
        authors.dedup();
        assert_eq!(authors, vec![1, 7, 9], "前提: ring の書き手");
        assert!(all.windows(2).any(|w| w[0].hlc > w[1].hlc), "前提: ring の並び (lsn) と版数の並びがずれている");
        let mut hlcs: Vec<Hlc> = all.iter().map(|r| r.hlc).collect();
        hlcs.sort();
        let mut cuts = vec![Hlc::ZERO, Hlc { wall: u64::MAX, logical: 0, peer: 0 }];
        cuts.extend(hlcs.iter().step_by(hlcs.len() / 8).copied());
        cuts.push(hlcs[hlcs.len() - 1]);
        // #955: 宛先ごとに違う捨てる位置 (書き手 1 と 9 だけ。 7 は捨てない)
        let at = |i: usize| hlcs[(i * hlcs.len() / 7).min(hlcs.len() - 1)];
        type Floors = Vec<(PeerId, Vec<(PeerId, Hlc)>)>;
        let floors: Floors = [5, 6, 7, 8].iter().enumerate().map(|(i, &p)| (p, vec![(1, at(i + 1)), (9, at(5 - i))])).collect();
        // #962: 宛先の一部 (5 と 6) だけが位置を言う組 (言わない宛先がある → 集める前に絞らない) と、 宛先 7 が書き手 9 の位置を言わない
        // 組 (書き手 9 は絞らない)。 どちらも、 他の宛先の位置で絞ると、 位置を言わない宛先にその位置以下の record が届かない
        let some: Floors = floors.iter().filter(|(p, _)| [5, 6].contains(p)).cloned().collect();
        let holes: Floors = floors
            .iter()
            .map(|(p, f)| (*p, f.iter().filter(|(a, _)| !(*p == 7 && *a == 9)).copied().collect()))
            .collect();
        let floor_of = |set: &Floors, to: PeerId| set.iter().find(|(p, _)| *p == to).map(|(_, f)| f.clone());
        let above = |f: &[(PeerId, Hlc)], r: &WireRecord| f.iter().find(|(a, _)| *a == r.author_peer).is_none_or(|(_, h)| r.hlc > *h);
        let mut partial = 0;
        for &since in &cuts {
            let want_all = old(since);
            if !want_all.is_empty() && want_all.len() < all.len() {
                partial += 1;
            }
            for (fname, filter) in [("Pick", Arc::new(Pick) as Arc<dyn SubscriptionFilter>), ("AllRecords", Arc::new(AllRecords))] {
                let sets: [(&str, &Floors, bool); 5] =
                    [("none", &vec![], false), ("none", &vec![], true), ("all", &floors, true), ("some", &some, true), ("holes", &holes, true)];
                for (fset, set, refs) in sets {
                    let what = format!("since {since:?} filter {fname} floors {fset} refs {refs}");
                    for peers in [vec![], vec![1], vec![1, 5], vec![5, 1, 6, 7, 8]] {
                        let tr = Rec::new(peers.clone(), set.clone(), refs);
                        let syncer = Syncer::new(eng.clone(), tr.clone() as Arc<dyn Transport>);
                        syncer.set_subscription_filter(filter.clone());
                        let n = syncer.publish_since(since);
                        let got: Vec<(PeerId, Vec<Key>)> =
                            tr.got.lock().unwrap().iter().map(|(p, v)| (*p, v.iter().map(key).collect())).collect();
                        // 参照: peer の居ない transport は broadcast (filter なし)、 居れば自分以外の peer ごとに filter、 transport が
                        // その宛先の捨てる位置以下を捨てる
                        let targets: Vec<PeerId> = peers.iter().copied().filter(|&p| p != 1).collect();
                        let mut want: Vec<(PeerId, Vec<Key>)> = Vec::new();
                        if peers.is_empty() {
                            want.push((u32::MAX, want_all.iter().map(key).collect()));
                        }
                        for &p in &targets {
                            let f = floor_of(set, p).unwrap_or_default();
                            want.push((p, want_all.iter().filter(|r| filter.should_send(p, r) && above(&f, r)).map(key).collect()));
                        }
                        assert!(got == want, "{what} peers {peers:?}: 配った record が直す前と違う");
                        // 数は transport に渡した数: 全部を通す filter は、 全部の宛先が位置を言った時だけ、 全部の宛先が言った書き手の
                        // 位置の最小以下を集めない
                        let handed: usize = if peers.is_empty() {
                            want_all.len()
                        } else {
                            let answers: Option<Vec<Vec<(PeerId, Hlc)>>> = targets.iter().map(|&p| floor_of(set, p)).collect();
                            let least: Vec<(PeerId, Hlc)> = match answers {
                                Some(a) if filter.sends_all() && !a.is_empty() => [1, 7, 9]
                                    .iter()
                                    .filter_map(|&w| {
                                        let each: Option<Vec<Hlc>> =
                                            a.iter().map(|f| f.iter().find(|(x, _)| *x == w).map(|(_, h)| *h)).collect();
                                        each.map(|hs| (w, hs.into_iter().min().unwrap()))
                                    })
                                    .collect(),
                                _ => vec![],
                            };
                            targets.iter().map(|&p| want_all.iter().filter(|r| filter.should_send(p, r) && above(&least, r)).count()).sum()
                        };
                        assert_eq!(n, handed, "{what} peers {peers:?}: 数");
                        if refs {
                            let calls = tr.ref_calls.load(std::sync::atomic::Ordering::Relaxed);
                            assert_eq!(calls, targets.len().saturating_sub(1), "{what} peers {peers:?}: 最後の前の宛先は借りて渡す");
                        }
                        for &p in &targets {
                            let mut w: std::collections::BTreeMap<PeerId, Hlc> = std::collections::BTreeMap::new();
                            for r in want_all.iter().filter(|r| !filter.should_send(p, r)) {
                                let e = w.entry(r.author_peer).or_insert(Hlc::ZERO);
                                *e = (*e).max(r.hlc);
                            }
                            let mut s = syncer.suppressed_since(p).unwrap_or_default();
                            s.sort();
                            assert_eq!(s, w.into_iter().collect::<Vec<_>>(), "{what} peers {peers:?}: 配らなかった記録 (peer {p})");
                        }
                    }
                    // peer を名指しする道
                    let tr = Rec::new(vec![], set.clone(), refs);
                    let syncer = Syncer::new(eng.clone(), tr.clone() as Arc<dyn Transport>);
                    syncer.set_subscription_filter(filter.clone());
                    let f6 = floor_of(set, 6).unwrap_or_default();
                    let least6 = if filter.sends_all() { f6.clone() } else { vec![] };
                    assert_eq!(
                        syncer.publish_since_for_peer(6, since),
                        want_all.iter().filter(|r| filter.should_send(6, r) && above(&least6, r)).count(),
                        "{what}: publish_since_for_peer の数"
                    );
                    let got: Vec<(PeerId, Vec<Key>)> =
                        tr.got.lock().unwrap().iter().map(|(p, v)| (*p, v.iter().map(key).collect())).collect();
                    assert!(
                        got == vec![(6, want_all.iter().filter(|r| filter.should_send(6, r) && above(&f6, r)).map(key).collect())],
                        "{what}: publish_since_for_peer"
                    );
                }
            }
        }
        assert!(partial >= 4, "前提: 一部だけ配る since がある ({partial})");
        drop(eng);
    }

    /// publish_since_for_peer を直接呼んだ場合の動作確認。
    #[test]
    fn publish_since_for_peer_targets_one_peer_only() {
        let path_a = test_path("pubsincefor");
        let eng_a = new_eng(&path_a, 1);
        let transport = Arc::new(InMemoryTransport::new());
        let syncer = Syncer::new(eng_a.clone(), transport.clone() as Arc<dyn Transport>);

        let e = eng_a.entity_in("rows").unwrap();
        eng_a.tie_async(e, "rows.val", 99);
        eng_a.flush_writes();
        eng_a.oplog_sync().unwrap();
        eng_a.transfer_oplog_to_sync_ops();

        // peer 5 のみに publish (filter default AllRecords)
        let n = syncer.publish_since_for_peer(5, Hlc::ZERO);
        assert!(n > 0);

        let recs_5 = transport.pull_as(5, 1, Hlc::ZERO);
        let recs_6 = transport.pull_as(6, 1, Hlc::ZERO);
        assert!(recs_5.iter().any(|r| matches!(r.op, DecodedOp::Tie { value: 99, .. })));
        assert!(recs_6.iter().all(|r| !matches!(r.op, DecodedOp::Tie { value: 99, .. })));

        let _ = std::fs::remove_dir_all(&path_a); // v10: DB は directory
        let _ = std::fs::remove_file(path_a);
    }
}
