//! Live query (クエリ購読) — 「この条件に当てはまる entity 集合」 の **差分** を購読する。
//!
//! 普通の query は 1 回聞いて 1 回答えが返る。 live query は 1 回登録すると、 以降の
//! 書き込みで答えが変わった分だけを [`LiveQuery::poll`] が返す。 結果集合は空から
//! 始まり、 poll が返す差分 (added / removed) を順に積めば常に 「今 find したら返る集合」
//! に一致する (DBSP の Z-set 積分と同じ見方。 初回 poll は登録時点の全件を added で返す)。
//!
//! # 条件の形
//!
//! 条件は根の entity `x0` についての AND。 各条件は
//!
//! - `x0` 自身の紐 1 本への条件 (`Eq` / `EqText` / `Range` / `In` / `Present`)、 または
//! - ref 紐を順にたどった先の entity の紐への条件 (`Via`)。 例: 「所属会社の所在地が東京」 =
//!   `Via { path: [users.company], pred: Eq(companies.city, 東京) }`
//!
//! `Via` は同じ ref の並びを共有するものが 1 本の道にまとまり、 購読は **ref の木** になる
//! (根 = `x0`、 枝 = ref 紐、 各節 = その先の entity への条件)。
//!
//! `Or` は AND の OR (枝) に展開し (`Via` の中の `Or` は外に出す)、 枝ごとに AND の購読を張る。
//! `Or` の購読は枝の差分を枝ごとの集合に積み、 「どの枝にも居ない ↔ どれかに居る」 をまたいだら出入り
//! (`Union`)。 同じ形の枝 (`city = 東京 OR city = 大阪`) は同じ family の member なので、
//! 書き込みのコストは AND の購読と変わらない。
//!
//! # 仕組み — 書き込みで印、 poll で展開
//!
//! ref は 「その entity からは 1 本だけ」 (関数従属) なので、 会社の所在地の値は会社の entity に
//! 1 個ぶら下がっているだけ。 書き込み時に社員全員へ配る必要は無い:
//!
//! 1. **書き込み** — Column の `(himo, eid)` を書いたら、 その紐を条件 (または枝) に持つ節に
//!    `eid` の印を付けるだけ (O(1)、 評価しない)
//! 2. **poll** (と `count` / `contains` / `members` / [`LiveGroup::poll`]) — 深い節から順に、
//!    印の付いた entity を **現在の Column 状態で** 評価し直す。 根でない節は 「その entity から
//!    下の部分条件の答え」 を節ごとに記録し、 **答えが変わった entity だけ** を ref 紐の常設
//!    逆引き索引 (その entity を指している親) で 1 段上に展開して印を付ける。 根では結果集合を
//!    更新し、 最後の poll で返した状態との差を差分として返す
//!
//! join 用の索引は作らない — 逆引きは engine の常設索引 (Cylinder) をそのまま使う。
//!
//! 答えの変わらない書き換え (条件が 「東京」 の時に京都 → 大阪) は展開しない。 根に条件が
//! 無ければ、 展開した数 = 結果の変化数 (出力に比例)。 根にも条件がある (「東京の会社 かつ
//! 30 歳以上」) と、 会社の答えが変わった時に配下全員を評価するので、 展開数は結果の変化数より
//! 多くなりうる。 **ref の先の条件が別々の枝に 2 本以上ある** (会社が東京 かつ 部署が営業) と、
//! 答えの変化が片方の枝だけで起きても配下を評価する — このクラスには既知の下限があり
//! (OMv 予想の下で更新と列挙の両方を劣線形にはできない)、 動くが上の比例は保証しない。
//!
//! # 購読の共有 (family)
//!
//! 形が同じで値だけ違う購読 (`company.city = 東京` と `company.city = 大阪`) は engine の中で
//! 1 本に束ねる。 `Eq` / `EqText` の値と `Range` の両端を **穴** とみなし、 穴以外が同じ条件を
//! 1 つの family にまとめ、 購読 1 本 = family の member (穴の値の並び = 鍵) にする:
//!
//! - 印付け・評価・記録は family で 1 回だけ。 節の答えは真偽でなく **鍵** (その節から下の穴の
//!   値の並びを id にしたもの、 偽 = なし)。 根の鍵が member の鍵と一致する根がその member の結果
//! - 鍵の表には member の鍵の射影だけを載せる。 購読の無い値は表に無い = 偽 と同じに扱うので、
//!   購読の無い値どうしの書き換え (東京だけを購読している時の 京都 → 大阪) は展開しない
//! - 書き込み 1 回のコストは購読の数によらない。 [`LiveGroup::poll`] は出入りのあった member
//!   だけを返す (購読を 1 本ずつ poll すると、 その呼び出し自体が購読の数に比例する)
//! - 鍵の表には **今居る** member の鍵だけを載せる (使っている member の数を数えて 0 で外す)。
//!   購読を張り替え続けても表・状態は伸びない。 鍵の id は使い回さない
//! - `In` は値の穴の選択肢: member が鍵を値の数だけ持つ (`city IN (A, B)` と `city = A` は同じ
//!   family)。 同じ形 (と同じ範囲) の `Or` の枝も鍵を複数持つ 1 つの member に束ねる。 根の鍵が
//!   member の鍵のどれかなら集合に居て、 自分の鍵の間を動いた根は出入りしない。 集計 / 上位 k 件の
//!   family では `In` は値を固定した条件 (member の鍵は 1 つ)
//! - 2 本目以降の `Range` は穴にしていない (範囲が違えば別の family)
//!
//! ## 範囲の穴
//!
//! `Range` は 1 本目 (正規形の順) だけを穴にする。 値の穴と違い、 1 つの値が多数の member の範囲に
//! 同時に入るので、 範囲は節の鍵に入れない:
//!
//! - 範囲の穴の節は **値そのもの** を答えに持ち、 根までの道の上の節がそれを運ぶ (`Family::on_path`)。
//!   根では 「鍵が一致し、 値が範囲に入る」 member の集合に居る
//! - 値の軸を全 member の範囲の端で区切った **帯** (`Slabs`) の中では、 どの member にとっても
//!   値の区別が付かない。 道の上の節は 「鍵か帯が変わった時だけ」 親へ展開する。 どの member の
//!   範囲にも入らない帯の値は偽と同じ
//! - 根で鍵を共有する member は範囲の索引 (`Ivs`) を持つ。 値が同じ鍵の中で動いたら、 端が旧値と
//!   新値の間にある member だけ (か、 両方の値を含む member の突き合わせの安い方) が出入りする
//!   (入れ子の閾値 `age > k` を多数張っても、 1 歳動いた時に触るのはその間の端の member だけ)
//! - 範囲の穴は 1 本まで: 2 本あると member の範囲が 2 次元の箱になり、 根の振り分けが 1 次元の
//!   区間の索引で済まない
//!
//! # 会社単位の購読 ([`GroupedLiveQuery`])
//!
//! `Via` の条件の結果を ref の 1 段目の先 (会社) 単位で持つ。 購読の中身は 「会社への購読」 と 「根
//! (社員) への条件」 の組で、 差分は会社の eid、 社員は必要な時に常設の逆引き索引から引く。 会社の
//! 所在地を 1 個書き換えた時の差分は会社 1 件 (配下が何人でも O(1))、 社員の付け替えは印を付けない。
//!
//! # 見直す場所だけ返す購読 ([`TouchedLiveQuery`])
//!
//! 会社単位の購読に、 **根の紐 (所属会社の ref と根への条件の紐) が書かれた根の entity** を足して返す。 family に見直しの
//! 節 (添字 `nodes.len()` の番兵) を 1 つ足し、 根の紐から route を張る — 書き手は今と同じく (family, 節) に印を置くだけで、
//! settle が番兵の印を member の `touched` に渡す。 根の entity ごとの答えは持たず評価もしない (呼び手が引き直す)。 group が
//! 居るかの判定は最後の poll で渡した集合 (`reported`) で決める — poll の間に入って出た group は差分に出ないので、 今の集合で
//! 答えると呼び手は外すきっかけを失う。 `LiveGroup` にはまだ入れられない。
//!
//! # 否定 ([`LivePred::Not`])
//!
//! 単一紐の条件の否定は節の値を固定した条件 (`Pred::Not`、 値ごとに別の family)。 値が無い entity も真
//! (`Not(Present)` = IS NULL)。 route は中身の紐に張るので、 値が外れた (untie) 時の印で真になる。
//! 否定は索引から候補を引けないので、 登録時の候補 (`walk`) は否定でない条件から引き、 否定だけの
//! 枝は `dnf` が断る (schema 層は table の代表列の `Present` を足す)。
//!
//! # 存在 ([`LivePred::Exists`])
//!
//! 「この entity を ref 紐 `via` で指し、 中身の条件を満たす entity がある」 は、 中身の条件を
//! `via` で group 分けした集計の購読 (内部の [`LiveCounts`]) の件数が 1 以上か、 に置き換える。 family は
//! 中身の条件ごとに 1 本の集計の購読を持ち (`Family::exists`、 中身が違えば別の family)、 件数が
//! 1 以上の entity を `Settled::exists` のビットで持つ。 settle の最初に集計を poll し、 0 ↔ 1 以上を
//! またいだ entity に印を付ける (有効化の候補もこのビットから引くので有効化より前)。 指す側の
//! 書き込みは集計の購読の route で届くので、 `Exists` 自体は route を張らない。 `Not(Exists)` は
//! 否定と同じく候補を引けない。 集計の購読は編集の lock の外で作り、 外で捨てる (作る・捨てる時に
//! registry の lock を取るので)。
//!
//! 値で結ぶ存在 ([`LivePred::ExistsEq`]) は group が自分の列の値 (`Settled::exists` は値の集合)、 件数の閾値
//! ([`LivePred::CountAtLeast`]、 `HAVING COUNT(*) >= min`) は 「1 以上」 を 「`min` 以上」 にしただけ。 dnf が
//! 3 つとも `CountAtLeast` に揃える (`Exists` = `min: 1`)。 `min` は形の符号に入る (閾値が違えば別の family、
//! 中身の集計の購読は共有)。 和の閾値 ([`LivePred::SumAtLeast`]、 `HAVING SUM(col) >= min`) は中身の集計の購読に
//! 和の列を持たせ、 「件数が 1 以上で和が `min` 以上」 で判定する (内部の `Threshold`)。
//!
//! # 鍵付きの購読 ([`LiveKeyed`])
//!
//! 集合への出入りに加えて、 集合に居る entity の鍵 (列の値、 ref の先でもよい) の変化も差分に出す。 集計の
//! 購読と同じく鍵の列を 「値を根まで運ぶ穴」 (`HoleVal::Group(KEYED)`) にし、 根の答え (鍵 id, 値) が
//! 変わった entity を member の印に積む (出入りの印と同じ `changed` / `left`)。 取り出す時に今の値と報告済みの
//! 値 (`KeyedState`) を比べる。 1 段目の部分和 (会社の所在地を配下を評価せずに移す) は使わない — 配下の
//! 1 人ずつの鍵の変化を出すため。 組を返す JOIN (schema の `join_ref` / `join_eq`) の片側。
//!
//! # 集計の購読 ([`LiveCounts`])
//!
//! 結果を group の列の値ごとに数えた件数の live 版。 group の列を 「値を根まで運ぶ穴」 にする
//! (範囲の穴と同じ道。 ただし帯で刈り込まず、 値が変わるたびに運ぶ)。 件数は根の鍵ごとに
//! `値 → 件数` で持ち、 根の答えが変わった時に旧値の件数を減らして新値の件数を増やす — 記録と同じ
//! 所で動かすので、 登録と並行した書き込みでも件数と記録が食い違わない。 同じ鍵の集計の購読は件数を
//! 共有し、 購読ごとには 「動いた group」 と 「最後に渡した件数」 だけを持つ。
//!
//! group の列が ref の先 (`company.city`) なら、 根は group の値でなく 1 段目の先 (会社) を
//! 記録し、 件数は 「会社ごとに、 その会社を指して数えている根の数と、 今数えている group」 の
//! 部分和で持つ (`Partial`)。 会社の所在地が変わったら部分和をまとめて移す = 配下が何人でも
//! O(鍵の数)。 根が出入りした時はその会社の今の group で数える。 登録時に 1 段目の先にも印を
//! 付けて記録を作る (記録の無い会社が最初に変わると配下を全部評価し直すことになるので)。
//!
//! 合計も持つ購読 ([`Engine::subscribe_sums`](crate::engine::Engine::subscribe_sums)) は、 件数と
//! 同じ所で根の列の値の和も動かす ([`Agg`])。 根が今数えている値は `Settled::summand` に持ち (出る時に
//! 引く値)、 合計の列に根への route を張る — 値が書き換わった根は答えが同じでも数え直す。 部分和も
//! (件数, 合計) で持つので、 会社の所在地が変わった時に移すのは変わらず O(鍵の数)。
//!
//! # 上位 k 件の購読 ([`Engine::subscribe_top`](crate::engine::Engine::subscribe_top))
//!
//! 並びの列も 「値を根まで運ぶ穴」 にし (値が変わるたびに運ぶ)、 根の鍵ごとに (並びの値, eid) の
//! 順序 (`RootKey::order`、 降順は値を反転して昇順で持つ) を持つ。 購読ごとには k と **k 番目の
//! 要素 (境界)** だけを持ち、 根が順序に入る / 出る時に境界の前後 1 つずつを出し入れする
//! (`order_insert` / `order_remove`、 O(log n))。 k の違う購読も同じ family・同じ順序を
//! 共有する。 `In` / 同じ形の `Or` の購読は鍵を複数持ち、 境界は鍵たちの順序の和 (根の鍵は 1 つなので
//! 素な和) の上で動かす (`OrderView`、 前後の 1 つ = 鍵ごとの前後の最小 / 最大)。 差分は普通の購読と同じく集合 (先頭 k 件) への出入り、 並びは `ranked`。
//! 並びの列に値の無い entity は入らない。 並びの列が ref の先なら、 根は 1 段目の先 (会社) を記録し、
//! 順序は 「会社を値の順に並べ、 会社ごとに根を eid の順に持つ」 塊 (`OrderIndex::Blocks`、 全体の
//! 順序は (値, eid) のまま)。 会社の値が変わったら塊を付け替え、 境界を 「上位に居た / 入る配下の数」
//! だけ動かす (`move_block`) — 上位 k 件から遠い会社の変化は O(log)。
//!
//! # 状態の大きさ
//!
//! member ごとの状態 (最後に報告した集合など) は、 疎なうちは要素数に比例する集合 (roaring と
//! 同じ形)、 密になったら平らな bitset。 節ごとの記録と根の現在の鍵は family に 1 つ。 購読
//! 1 本あたりのメモリは entity 空間の広さでなく結果の大きさで決まる。
//!
//! # 正しさの根拠
//!
//! **印の付いた entity は現在の Column を読み直して評価する** (旧値を引き回さない) ので、 poll
//! 間で打ち消し合う変化は自動で消える。 各書き込みは Column に出た後に印を付けるので、 印を消費
//! した後の評価は必ずその書き込みを見ている。 印の付いた entity は必ず次の poll で評価される。
//!
//! 親を評価する時、 子の答えは **子の記録を使う** (記録が不明な時だけ Column から評価し直す)。
//! 記録が現在の Column とずれるのは、 記録の後に子が書き換わった時だけで、 その書き込みは子に
//! 印を付けている → 次の poll が子を評価し直し、 答えが変わっていれば親へ展開する。 よって
//! 「答えが変わった時だけ展開」 でも、 親は常に子の最新の記録と整合する。 記録は 「印を消費して
//! 評価した時」 にだけ書く。
//!
//! 子の記録が **不明で今が偽** の時は、 その子を真と読んで答えに入った根が居る時だけ展開する
//! (`Settled::seen_true`)。 根の評価は記録の無い子を Column から評価し直すだけで記録しないので、 記録が
//! 不明でも配下が子の真に頼っていることがある。 子を真と読んだ評価 (記録の無い子を Column から読んだ時と、
//! settle で節の entity を真と評価した時) は必ず印を立て、 印は偽になって親を引き直した時にしか下ろさない。
//! よって子の真に頼る根が居る間は印が立っている (`forget_stale` / `forget_regions` で記録が不明に戻っても
//! 印は残る)。 印が無ければ親の答えは子の今の偽と同じで、 展開しても何も変わらない (登録の後に初めて書かれた
//! 会社の、 答えの変わらない書き換えで配下を全員評価し直さない。 test `unrecorded_parent_expands_only_if_read_as_true`、
//! `forgotten_true_record_still_expands`)。
//!
//! 記録の意味が変わるもう 1 つの場合は **鍵の表が増えた時** (購読の無かった値が購読された):
//! 「偽」 と記録した entity が今は真でありうる。 member を有効化する時、 その member の各穴の値を
//! 持つ entity から根の手前まで遡って記録を不明に戻す (`Family::forget_stale`)。
//!
//! 既にある鍵に後から加わった member の初回の報告は **記録で** その鍵に居る根から積む。 Column から
//! 引いた候補だけで積むと、 登録の直前に行って戻った書き込み (記録は変わらず、 展開もされない) の
//! 根が漏れる。 記録が Column とずれている根は経路のどこかに未処理の印があるので、 有効化の後の
//! settle 1 回だけ答えが変わらなくても展開し、 評価した根のうち新しい member に居るものを積む
//! (`Settled::fresh` / `force`、 test `late_member_gets_roots_recorded_across_a_flip_and_back`)。
//!
//! 範囲の穴では、 道の上の節の記録の値は 「子の今の値と同じ帯のどこか」 (帯の中の変化は運ばない)。
//! member が増えて帯が割れると、 両者が別の帯に分かれうる。 有効化する時、 割れた帯と新しく範囲に
//! 入った値の entity を範囲の穴の節から根の手前まで不明に戻し、 評価し直させる
//! (`Family::forget_regions`、 test `range_split_refreshes_values_carried_up_within_a_slab`)。
//! member が外れて帯が併さる時は、 記録の値は併さった帯の中に居続けるので直さなくてよい。
//!
//! 登録と並行する書き込みの取りこぼしは、 登録側が 「購読を route に載せる → 条件の全紐の
//! 書き手を 1 度止めて放す (barrier、 `HimoStore::write_barrier`: write_lock を取り、 門を閉じて
//! 中の書き手が出るのを待ち、 円柱を組んだ紐なら全部の値の鍵も取り、 鍵を離して門を開けて lock を離す) →
//! 初期候補を数える」 の順で塞ぐ:
//!
//! - 書き込み W の lock (円柱を組んでいない紐は門に入るの、 組んだ紐は値の鍵) が barrier より先 → barrier は
//!   W が lock を離す (門を出る、 鍵を離す) のを待つので、 W の Column 書き込みは初期候補の走査に見える
//! - W の lock が barrier より後 → barrier の unlock が W の lock に同期するので、 W は
//!   route 上の購読を必ず見て印を付ける。 門に入るのが後なら、 W の門に入る RMW が barrier の
//!   門を開ける RMW に同期する (閉じている間に来た W は lock の道に回る)。 値の鍵も同じ (鍵の受け渡し)
//!
//! **この保証は lock 順序が根拠であって、 並行 test の緑が根拠ではない** — 実コードの並行
//! test は barrier を外しても落ちなかった (10 run 中 0 回)。 barrier の gate は loom model
//! `tests/loom_live_subscribe.rs`。
//!
//! 印付け (書き込み側) と評価 (poll 側) は別の lock なので、 大きな展開をしている poll の
//! 最中も書き込みは待たない。 印の置き場は書き手の thread ごとに分けた shard で、 書き手どうしも
//! 同じ lock を取り合わない。 poll は印の付いた shard だけを開ける — 書き手は印を置いて lock を
//! 離した後に shard の bit を立て、 poll は bit を落としてから shard を開ける (この順序の gate は
//! loom model `tests/loom_live_dirty.rs`)。 書き込み側は route の一覧を epoch で読む (共有の
//! lock の counter に書かない)。
//!
//! # 追うもの / 追わないもの
//!
//! - 追う: **集合への出入り**
//! - 追わない: 集合に入ったままの entity の **中身の変化** (条件に無い紐の書き換え、 条件を
//!   満たしたままの値変更)。 中身が要るなら poll 後に読む
//! - 条件の紐が書かれた瞬間に集合に入る。 row の他の紐はまだ書かれていないことがある
//!   (insert は紐を 1 本ずつ書く / sync は op を順に適用する)。 書き込み呼び出しが返った後の
//!   poll なら揃っている
//! - 状態はメモリ上だけ。 reopen 後は購読し直し、 初回 poll は全件を added で返す
//! - 削除された eid の slot が poll の間に再利用されて再び条件を満たした場合は、 同じ eid が
//!   `removed` と `added` の両方に出る (別 entity になった可能性があるので、 読み直しを促す)。
//!   適用順は removed → added

use crossbeam_epoch as epoch;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use crate::change_log::Truncated;
use enchudb_oplog::EntityId;

/// live query の条件 1 個。 全部 **根の entity についての AND** として組み合わさる。
///
/// himo は `himo_id` (= `Engine::himo_id`、 schema 層は build 時 resolve 済みの id) で指す。
/// 値の意味は `query_by_id64` と同じ (Number / Number64 は値そのもの、 Tag は vocab id、 Ref は local eid)。
/// 値は u64 (64 bit 列の値もそのまま)。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LivePred {
    /// 値が `value` と等しい。
    Eq { himo_id: u16, value: u64 },
    /// Tag 紐の値が文字列 `text`。 **まだ vocab に無い文字列でもよい** — 後から誰かが
    /// その文字列をぶら下げた時点で一致し始める (登録時に vocab を汚さない)。
    EqText { himo_id: u16, text: String },
    /// `lo <= 値 <= hi` (両端含む)。 `lo > hi` は常に偽。
    Range { himo_id: u16, lo: u64, hi: u64 },
    /// 値が `values` のどれか。
    In { himo_id: u16, values: Vec<u64> },
    /// 値が何か tie されている (= その紐を持つ全 entity)。
    Present { himo_id: u16 },
    /// ref 紐 `path` を順にたどった先の entity で `pred` が真。 ref が張られていない / 先の
    /// entity に値が無ければ偽。 `path` の紐は全部 Ref 型であること。
    Via { path: Vec<u16>, pred: Box<LivePred> },
    /// 単一紐の条件 (`Eq` / `EqText` / `In` / `Range` / `Present`) が偽 — **値が無い entity も真**
    /// (`Not(Present)` = 値が無い、 `Not(Eq)` = 値が無いか違う)。 ref の先の列には `Via` の中に書く
    /// (`Via { company, Not(city = 東京) }` = 会社はあって、 その会社の city が東京でない)。
    /// 否定は候補を引けないので、 枝 (AND) ごとに否定でない条件が 1 つ以上要る。 否定の中身は
    /// family で束ねない (値ごとに別の family)。
    Not(Box<LivePred>),
    /// この entity を ref 紐 `via` で指している entity のうち、 `preds` (その entity への条件の AND) を
    /// 満たすものが 1 つ以上ある (SQL の `EXISTS (SELECT .. WHERE x.via = this AND ..)`)。
    /// `Not(Exists)` = 1 つも無い。 中の件数は `via` で group 分けした集計の購読が持つ。
    Exists { via: u16, preds: Vec<LivePred> },
    /// この entity の `mine` 列の値と、 `theirs` 列の値が等しい entity のうち、 `preds` を満たすものが 1 つ
    /// 以上ある (値で結ぶ準結合、 SQL の `EXISTS (SELECT .. WHERE x.theirs = this.mine AND ..)`)。 `mine` と
    /// `theirs` は同じ型の列 (Tag どうしは vocab id が共通)。 `Not(ExistsEq)` = 1 つも無い。 中の件数は
    /// `theirs` の値で group 分けした集計の購読が持つ。
    ExistsEq { mine: u16, theirs: u16, preds: Vec<LivePred> },
    /// `preds` を満たす entity が **`min` 個以上** ある (SQL の `HAVING COUNT(*) >= min`)。 `mine` = None なら
    /// この entity を ref 紐 `via` で指している entity を数える (`Exists` の件数版)、 `Some(m)` ならこの entity の
    /// `m` 列の値を `via` 列に持つ entity を数える (`ExistsEq` の件数版)。 `min` は 1 以上 (`Exists` = `min: 1`)。
    /// `Not(CountAtLeast)` = `min` 個未満 (0 個も含む)。
    CountAtLeast { via: u16, mine: Option<u16>, min: u64, preds: Vec<LivePred> },
    /// `preds` を満たす entity が 1 つ以上あり、 その `sum_himo` の値の和が **`min` 以上** (SQL の `HAVING SUM(col) >= min`、
    /// 行の無い group は SQL と同じく偽)。 `via` / `mine` は `CountAtLeast` と同じ。 値の無い entity は 0 として足す。
    /// `signed` = 値を 2^63 ずらして載せる列 (schema の BigInt、 `v ^ 2^63`) — 和を元の値の和に戻して比べる。
    /// `Not(SumAtLeast)` = 1 つも無いか、 和が `min` 未満。
    SumAtLeast { via: u16, mine: Option<u16>, sum_himo: u16, min: i128, signed: bool, preds: Vec<LivePred> },
    /// 枝のどれかが真 (各枝は条件の AND)。 `Via` の中にも書ける (`company.city = 東京 OR
    /// company.city = 大阪` = `Via { company, Or([[city = 東京], [city = 大阪]]) }`)。 枝も枝の中の
    /// AND も空は不可。 展開した枝 (AND の OR に直した数) は [`MAX_BRANCHES`] まで。
    Or(Vec<Vec<LivePred>>),
}

/// `Or` を AND の OR に展開した枝の数の上限 (`(a OR b) AND (c OR d) AND ...` は枝が掛け算で増える)。
pub const MAX_BRANCHES: usize = 64;

impl LivePred {
    /// 条件に出てくる全ての紐 (ref の道を含む)。
    pub fn himos(&self) -> Vec<u16> {
        let mut out = Vec::new();
        self.collect_himos(&mut out);
        out
    }

    fn collect_himos(&self, out: &mut Vec<u16>) {
        match self {
            LivePred::Eq { himo_id, .. }
            | LivePred::EqText { himo_id, .. }
            | LivePred::Range { himo_id, .. }
            | LivePred::In { himo_id, .. }
            | LivePred::Present { himo_id } => out.push(*himo_id),
            LivePred::Via { path, pred } => {
                out.extend_from_slice(path);
                pred.collect_himos(out);
            }
            LivePred::Not(p) => p.collect_himos(out),
            LivePred::Exists { via, preds } => {
                out.push(*via);
                for p in preds {
                    p.collect_himos(out);
                }
            }
            LivePred::ExistsEq { mine, theirs, preds } => {
                out.push(*mine);
                out.push(*theirs);
                for p in preds {
                    p.collect_himos(out);
                }
            }
            LivePred::CountAtLeast { via, mine, preds, .. } => {
                out.push(*via);
                out.extend(*mine);
                for p in preds {
                    p.collect_himos(out);
                }
            }
            LivePred::SumAtLeast { via, mine, sum_himo, preds, .. } => {
                out.push(*via);
                out.push(*sum_himo);
                out.extend(*mine);
                for p in preds {
                    p.collect_himos(out);
                }
            }
            LivePred::Or(branches) => {
                for p in branches.iter().flatten() {
                    p.collect_himos(out);
                }
            }
        }
    }

    /// ref の道 (`Via` の `path`) に出てくる紐。 engine が Ref 型かを検証する用。
    pub fn ref_himos(&self) -> Vec<u16> {
        let mut out = Vec::new();
        self.collect_ref_himos(&mut out);
        out
    }

    /// 枝 `branch` (DNF の 1 本) が ref 紐 `via` を、 根への条件の範囲でだけ逆に引くか: `via` が根の段の `Via` の 1 段目に
    /// だけ出て (それより深い所や `Exists` などの中には出ない)、 根に `has_order(key)` の範囲の条件 (`Range { himo_id: key }`)
    /// がある。 その時 `via` の逆引きは並びの索引の範囲の帯だけで読めるので、 購読の登録は円柱を作らない
    /// (`Engine::warm_ref`。 外れても、 円柱は最初に読む時に作られる)。
    pub(crate) fn reads_via_only_by_range(branch: &[LivePred], via: u16, has_order: impl Fn(u16) -> bool) -> bool {
        let mut first_hop = false;
        for p in branch {
            match p {
                LivePred::Via { path, pred } if path.first() == Some(&via) => {
                    if path[1..].contains(&via) || pred.ref_himos().contains(&via) {
                        return false;
                    }
                    first_hop = true;
                }
                _ if p.ref_himos().contains(&via) => return false,
                _ => {}
            }
        }
        first_hop && branch.iter().any(|p| matches!(p, LivePred::Range { himo_id, .. } if has_order(*himo_id)))
    }

    /// 条件に出てくる和の列 (`SumAtLeast` の `sum_himo`、 中身の中も)。 engine が Number / Number64 かを検証する用。
    pub fn sum_himos(&self) -> Vec<u16> {
        fn walk(p: &LivePred, out: &mut Vec<u16>) {
            match p {
                LivePred::Via { pred, .. } | LivePred::Not(pred) => walk(pred, out),
                LivePred::Exists { preds, .. } | LivePred::ExistsEq { preds, .. } | LivePred::CountAtLeast { preds, .. } => {
                    preds.iter().for_each(|q| walk(q, out))
                }
                LivePred::SumAtLeast { sum_himo, preds, .. } => {
                    out.push(*sum_himo);
                    preds.iter().for_each(|q| walk(q, out));
                }
                LivePred::Or(bs) => bs.iter().flatten().for_each(|q| walk(q, out)),
                _ => {}
            }
        }
        let mut out = Vec::new();
        walk(self, &mut out);
        out
    }

    /// 条件に出てくる値で結ぶ組 `(mine, theirs)` (`ExistsEq`、 中身の中も)。
    pub fn value_joins(&self) -> Vec<(u16, u16)> {
        let mut out = Vec::new();
        self.collect_value_joins(&mut out);
        out
    }

    fn collect_value_joins(&self, out: &mut Vec<(u16, u16)>) {
        match self {
            LivePred::Via { pred, .. } | LivePred::Not(pred) => pred.collect_value_joins(out),
            LivePred::Exists { preds, .. } => preds.iter().for_each(|p| p.collect_value_joins(out)),
            LivePred::ExistsEq { mine, theirs, preds } => {
                out.push((*mine, *theirs));
                preds.iter().for_each(|p| p.collect_value_joins(out));
            }
            LivePred::CountAtLeast { via, mine, preds, .. } | LivePred::SumAtLeast { via, mine, preds, .. } => {
                if let Some(m) = mine {
                    out.push((*m, *via));
                }
                preds.iter().for_each(|p| p.collect_value_joins(out));
            }
            LivePred::Or(bs) => bs.iter().flatten().for_each(|p| p.collect_value_joins(out)),
            _ => {}
        }
    }

    fn collect_ref_himos(&self, out: &mut Vec<u16>) {
        match self {
            LivePred::Via { path, pred } => {
                out.extend_from_slice(path);
                pred.collect_ref_himos(out);
            }
            LivePred::Not(p) => p.collect_ref_himos(out),
            LivePred::Exists { via, preds } => {
                out.push(*via);
                for p in preds {
                    p.collect_ref_himos(out);
                }
            }
            LivePred::ExistsEq { preds, .. } => {
                for p in preds {
                    p.collect_ref_himos(out);
                }
            }
            LivePred::CountAtLeast { via, mine, preds, .. } | LivePred::SumAtLeast { via, mine, preds, .. } => {
                if mine.is_none() {
                    out.push(*via);
                }
                for p in preds {
                    p.collect_ref_himos(out);
                }
            }
            LivePred::Or(branches) => {
                for p in branches.iter().flatten() {
                    p.collect_ref_himos(out);
                }
            }
            _ => {}
        }
    }
}

/// 条件 (AND) を `Or` の無い AND の OR (枝) に展開する。 `Via` の中の `Or` は外に出す
/// (`Via(p, a OR b)` = `Via(p, a) OR Via(p, b)`)。
pub(crate) fn dnf(preds: Vec<LivePred>) -> Result<Vec<Vec<LivePred>>, String> {
    let out = dnf_inner(preds)?;
    // 否定は候補 (索引から引く entity) を作れないので、 どの枝にも否定でない条件が要る
    if let Some(b) = out.iter().find(|b| !b.iter().any(LivePred::positive)) {
        return Err(format!("a branch has only Not conditions ({b:?}) — add a positive condition (e.g. Present)"));
    }
    Ok(out)
}

impl LivePred {
    /// 否定でない条件を含むか (`Via` の中まで)。
    fn positive(&self) -> bool {
        match self {
            LivePred::Not(_) => false,
            LivePred::Via { pred, .. } => pred.positive(),
            LivePred::Or(bs) => bs.iter().all(|b| b.iter().any(LivePred::positive)),
            _ => true,
        }
    }
}

fn dnf_inner(preds: Vec<LivePred>) -> Result<Vec<Vec<LivePred>>, String> {
    let mut out: Vec<Vec<LivePred>> = vec![Vec::new()];
    for p in preds {
        let alts = alternatives(p)?;
        let mut next = Vec::with_capacity(out.len() * alts.len());
        for base in &out {
            for alt in &alts {
                let mut b = base.clone();
                b.extend(alt.iter().cloned());
                next.push(b);
            }
        }
        if next.len() > MAX_BRANCHES {
            return Err(format!("Or expands to more than {MAX_BRANCHES} branches"));
        }
        out = next;
    }
    Ok(out)
}

/// `Exists` の中身が集計の購読にできる形か (枝が全部同じ形、 否定だけの枝が無い)。
fn check_exists(via: u16, preds: &[LivePred]) -> Result<(), String> {
    if preds.is_empty() {
        return Err("Exists needs at least one condition on the referencing entity".into());
    }
    one_shape(dnf(preds.to_vec())?, (Vec::new(), via, HoleVal::Group(0)), "Exists").map(|_| ())
}

/// `Exists` / `ExistsEq` を `CountAtLeast` (`min: 1`) に揃え、 中身を検査する (dnf の後は `CountAtLeast` だけ)。
fn count_at_least(p: LivePred) -> Result<LivePred, String> {
    let (via, mine, min, preds) = match p {
        LivePred::Exists { via, preds } => (via, None, 1, preds),
        LivePred::ExistsEq { mine, theirs, preds } => (theirs, Some(mine), 1, preds),
        LivePred::CountAtLeast { via, mine, min, preds } => (via, mine, min, preds),
        LivePred::SumAtLeast { via, mine, sum_himo, min, signed, preds } => {
            check_exists(via, &preds)?;
            return Ok(LivePred::SumAtLeast { via, mine, sum_himo, min, signed, preds });
        }
        other => return Ok(other),
    };
    if min == 0 {
        return Err("CountAtLeast needs min >= 1 (min 0 is always true)".into());
    }
    check_exists(via, &preds)?;
    Ok(LivePred::CountAtLeast { via, mine, min, preds })
}

/// 条件 1 個の選択肢 (それぞれ AND)。
fn alternatives(p: LivePred) -> Result<Vec<Vec<LivePred>>, String> {
    Ok(match p {
        LivePred::Or(branches) => {
            if branches.is_empty() {
                return Err("Or with no branches".into());
            }
            let mut out = Vec::new();
            for b in branches {
                if b.is_empty() {
                    return Err("Or with an empty branch".into());
                }
                out.extend(dnf_inner(b)?);
                if out.len() > MAX_BRANCHES {
                    return Err(format!("Or expands to more than {MAX_BRANCHES} branches"));
                }
            }
            out
        }
        LivePred::Via { path, pred } => alternatives(*pred)?
            .into_iter()
            .map(|conj| conj.into_iter().map(|q| LivePred::Via { path: path.clone(), pred: Box::new(q) }).collect())
            .collect(),
        LivePred::Not(inner) => match *inner {
            LivePred::Via { .. } | LivePred::Or(_) | LivePred::Not(_) => {
                return Err("Not wraps a single-column condition (write Via { path, Not(..) } for a column behind a ref)".into());
            }
            p @ (LivePred::Exists { .. } | LivePred::ExistsEq { .. } | LivePred::CountAtLeast { .. } | LivePred::SumAtLeast { .. }) => {
                vec![vec![LivePred::Not(Box::new(count_at_least(p)?))]]
            }
            leaf => vec![vec![LivePred::Not(Box::new(leaf))]],
        },
        p @ (LivePred::Exists { .. } | LivePred::ExistsEq { .. } | LivePred::CountAtLeast { .. } | LivePred::SumAtLeast { .. }) => {
            vec![vec![count_at_least(p)?]]
        }
        leaf => vec![vec![leaf]],
    })
}

/// [`LiveQuery::poll`] の戻り値。 前回 poll からの結果集合の差分。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LiveDelta {
    /// 集合に入った entity (eid 昇順)。
    pub added: Vec<EntityId>,
    /// 集合から出た entity (eid 昇順)。 同じ eid が `added` にも居たら 「出て、 別物として
    /// 入り直した」 (slot 再利用など)。 適用順は removed → added。
    pub removed: Vec<EntityId>,
}

impl LiveDelta {
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty()
    }
}

/// [`TouchedLiveQuery::poll`] の差分: group (ref の先の entity) の出入りと、 見直すべき根の entity。
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TouchedDelta {
    /// 条件を満たすようになった group (eid 昇順)。 中身は [`TouchedLiveQuery::members`] などで引く。
    pub added: Vec<EntityId>,
    /// 条件を満たさなくなった group (eid 昇順)。
    pub removed: Vec<EntityId>,
    /// 前回 poll 以降に根の紐 (via の ref、 根への条件の紐) が書かれた / 外された根の entity (eid 昇順、 削除も含む)。
    /// 答えに入ったか出たかは判定していない — 呼び手が [`TouchedLiveQuery::group_of`] で引き直す。 同じ値の書き直しも含む。
    pub touched: Vec<EntityId>,
}

impl TouchedDelta {
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty() && self.touched.is_empty()
    }
}

/// 評価に要る engine 側の読み口。 engine 本体と unit test の両方が実装する。
/// 値は u64 (64 bit 列の値もそのまま)、 entity は local の u32。 Ref の列の値は local eid (u32 に収まる) —
/// ref をたどる所は [`CellReader::ref_cell`] で読む。
pub(crate) trait CellReader {
    fn cell(&self, himo_id: u16, eid: u32) -> Option<u64>;
    fn vocab_lookup(&self, text: &str) -> Option<u32>;
    /// #381: `vocab_lookup` して番号を押さえる (購読が覚える番号を、 購読が生きている間は回収させない)。 押さえた番号は
    /// `vocab_unpin` で返す。 回収しない辞書では `vocab_lookup` と同じ。
    fn vocab_pin(&self, text: &str) -> Option<u32> {
        self.vocab_lookup(text)
    }
    /// #381: `vocab_pin` で押さえた番号を返す。
    fn vocab_unpin(&self, _vid: u32) {}
    /// #381: 番号がまだその語を指しているか (回収されて世代が進んでいないか)。
    fn vocab_current(&self, _vid: u32) -> bool {
        true
    }
    /// `himo_id` の値が `value` である entity (常設逆引き索引)。
    fn pull(&self, himo_id: u16, value: u64) -> Vec<u32>;
    /// `pull(himo_id, value)` を `out` の後ろに足す (多くの値を続けて引く時に、 値ごとの Vec を作らない)。
    fn pull_into(&self, himo_id: u16, value: u64, out: &mut Vec<u32>) {
        out.extend(self.pull(himo_id, value));
    }
    /// `himo_id` に何か値を持つ entity。
    fn with_himo(&self, himo_id: u16) -> Vec<u32>;
    /// `himo_id` の値が `lo..=hi` の entity (順不同)。
    fn pull_range(&self, himo_id: u16, lo: u64, hi: u64) -> Vec<u32>;
    /// `pull(himo_id, value)` の件数 (O(1))。
    fn pull_len(&self, himo_id: u16, value: u64) -> usize;
    /// Ref の列の値が指している場所。 u32 に収まらない値は ref として読めない (None)。 #731: engine は値の世代を照合する (消えた
    /// 行 / 場所を使い回す前の行を指す ref は None。 その ref の先の条件は [`Self::ref_target`] で 「中身の無い行」 として決める)。
    #[inline]
    fn ref_cell(&self, himo_id: u16, eid: u32) -> Option<u32> {
        self.cell(himo_id, eid).and_then(|v| u32::try_from(v).ok())
    }
    /// #731: Ref の列の値の先。 `None` = ref が無い、 `Some(Some(場所))` = 今の住人、 `Some(None)` = 消えた行 (前の世代) を指す
    /// ref。 消えた行を指す ref は、 中身の無い行を指す ref と同じに読む (master の 「消した行を指したままの ref」 と同じ:
    /// `company.city is null` は真、 `company.city = X` は偽)。 世代を持たない DB は消えた行も場所のまま (中身は消してある)。
    #[inline]
    fn ref_target(&self, himo_id: u16, eid: u32) -> Option<Option<u32>> {
        self.ref_cell(himo_id, eid).map(Some)
    }
    /// #731: 場所 `e` の今の住人を指す Ref の列の値 (via で逆に引く時の値)。 engine は 今の世代 | 場所。
    #[inline]
    fn ref_val(&self, e: u32) -> u64 {
        e as u64
    }
    /// #731: 場所 `e` を指す Ref の値を持つ entity を `out` の後ろに足す。 **どの世代の値も** (消えた行を指したままの ref も):
    /// 場所 `e` の行が変わった (消えた / 使い回された) 時に、 上の節へ伝える道が使う (前の世代を指す ref は中身の無い行を指す
    /// ref に変わる)。 読み (今の住人の配下) は [`Self::ref_val`] で引く。
    fn pull_ref_into(&self, via: u16, e: u32, out: &mut Vec<u32>) {
        self.pull_into(via, self.ref_val(e), out);
    }
    /// #731: 場所 `e` を **前の世代で** 指す Ref の値を持つ entity を `out` の後ろに足す (今の世代は含まない)。
    fn pull_ref_stale_into(&self, _via: u16, _e: u32, _out: &mut Vec<u32>) {}
    /// #731: 場所 `e` を前の世代で指す ref がありうるか (並びの索引の速い道は今の世代の値しか引かない)。
    fn ref_reused(&self, _e: u32) -> bool {
        false
    }
    /// ref 紐 `via` を紐 `key` の帯で分けた並びの索引 ([`crate::order_index::OrderIndex`]) があるか。
    fn has_order(&self, _via: u16, _key: u16) -> bool {
        false
    }
    /// 並びの索引から、 `via` の値が `val` で `key` の値が `lo..=hi` の帯に居る entity を `out` の後ろに足す (stale は確かめ済み、
    /// 順不同。 `sorted` なら帯ごとの一覧を混ぜ合わせて番号の昇順に近い形で)。 `val` は Ref の値 (世代 | 場所): 場所の今の住人を
    /// 指す値なら [`Self::ref_val`]、 group の eid の行を指す値ならその eid の local。 返り値 = 帯が範囲とちょうど一致するか (一致
    /// すれば範囲の条件は確かめなくてよい、 しなければ帯の分だけ広い)。 索引が無い / 使えない時は None (何も足さない、 呼び手は
    /// `pull` を使う)。
    #[allow(clippy::too_many_arguments)]
    fn order_arc_into(
        &self,
        _via: u16,
        _key: u16,
        _val: u32,
        _lo: u64,
        _hi: u64,
        _sorted: bool,
        _out: &mut Vec<u32>,
    ) -> Option<bool> {
        None
    }
    /// 並びの索引の帯が範囲とちょうど一致する時、 `via` の値が `val` の entity の件数 (O(帯の数))。 それ以外は None。
    fn order_arc_len(&self, _via: u16, _key: u16, _val: u32, _lo: u64, _hi: u64) -> Option<usize> {
        None
    }
}

// ─────────────────────────── 疎な状態 ───────────────────────────

/// entity の集合。 疎なうちは [`Roaring`] (大きさが要素数に比例し、 entity 空間の広さに
/// よらない — 購読 1 本の報告状態が結果の大きさで済む)、 要素が範囲の 1/16 を超えたら平らな
/// bitset に切り替える (密な集合は添字 1 回で引ける方が速く、 大きさも同程度)。 1/64 を
/// 下回ったら疎に戻す。
enum Bits {
    Sparse(Roaring, usize),
    Flat(Vec<u64>, usize),
}

impl Default for Bits {
    fn default() -> Self {
        Bits::Sparse(Roaring::default(), 0)
    }
}

impl Bits {
    #[inline]
    fn get(&self, i: u32) -> bool {
        match self {
            Bits::Sparse(r, _) => r.get(i),
            Bits::Flat(w, _) => w.get((i >> 6) as usize).is_some_and(|w| w & (1u64 << (i & 63)) != 0),
        }
    }

    #[inline]
    fn put(&mut self, i: u32, on: bool) {
        match self {
            Bits::Sparse(r, n) => {
                if r.put(i, on) {
                    if on {
                        *n += 1;
                        if *n > 4096 && *n * 16 >= r.span() {
                            self.make_flat();
                        }
                    } else {
                        *n -= 1;
                    }
                }
            }
            Bits::Flat(w, n) => {
                let wi = (i >> 6) as usize;
                let m = 1u64 << (i & 63);
                if wi >= w.len() {
                    if !on {
                        return;
                    }
                    w.resize(wi + 1, 0);
                }
                let was = w[wi] & m != 0;
                if on && !was {
                    w[wi] |= m;
                    *n += 1;
                } else if !on && was {
                    w[wi] &= !m;
                    *n -= 1;
                    // 範囲 (w.len() * 64) の 1/64 を下回ったら
                    if *n < w.len() && *n < 2048 {
                        self.make_sparse();
                    }
                }
            }
        }
    }

    #[cold]
    fn make_flat(&mut self) {
        let Bits::Sparse(r, n) = self else { return };
        let mut w: Vec<u64> = Vec::new();
        for i in r.iter() {
            let wi = (i >> 6) as usize;
            if wi >= w.len() {
                w.resize(wi + 1, 0);
            }
            w[wi] |= 1u64 << (i & 63);
        }
        *self = Bits::Flat(w, *n);
    }

    #[cold]
    fn make_sparse(&mut self) {
        let Bits::Flat(_, n) = self else { return };
        let n = *n;
        let mut r = Roaring::default();
        for i in self.iter() {
            r.put(i, true);
        }
        *self = Bits::Sparse(r, n);
    }

    fn iter(&self) -> Box<dyn Iterator<Item = u32> + '_> {
        match self {
            Bits::Sparse(r, _) => Box::new(r.iter()),
            Bits::Flat(w, _) => Box::new(w.iter().enumerate().flat_map(|(wi, &w)| {
                let mut w = w;
                std::iter::from_fn(move || {
                    if w == 0 {
                        return None;
                    }
                    let b = w.trailing_zeros();
                    w &= w - 1;
                    Some(((wi as u32) << 6) | b)
                })
            })),
        }
    }
}

/// 65536 entity ごとの chunk を、 疎なうちは昇順の下位 16 bit 列、 4096 個を超えたら bitmap
/// で持つ集合 (roaring と同じ形)。
#[derive(Default)]
struct Roaring(Vec<(u16, Chunk)>);

enum Chunk {
    Sparse(Vec<u16>),
    /// bitmap と立っている bit 数。
    Dense(Box<[u64; 1024]>, u32),
}

const SPARSE_MAX: usize = 4096;

impl Chunk {
    #[inline]
    fn get(&self, lo: u16) -> bool {
        match self {
            Chunk::Sparse(v) => v.binary_search(&lo).is_ok(),
            Chunk::Dense(b, _) => b[(lo >> 6) as usize] & (1u64 << (lo & 63)) != 0,
        }
    }

    /// 立てる / 落とす。 (変わったか, 空になったか)。
    fn put(&mut self, lo: u16, on: bool) -> (bool, bool) {
        let mut changed = false;
        match self {
            Chunk::Sparse(v) => match (v.binary_search(&lo), on) {
                (Err(i), true) => {
                    changed = true;
                    v.insert(i, lo);
                    if v.len() > SPARSE_MAX {
                        let mut b = Box::new([0u64; 1024]);
                        for &x in v.iter() {
                            b[(x >> 6) as usize] |= 1u64 << (x & 63);
                        }
                        *self = Chunk::Dense(b, (SPARSE_MAX + 1) as u32);
                    }
                }
                (Ok(i), false) => {
                    changed = true;
                    v.remove(i);
                }
                _ => {}
            },
            Chunk::Dense(b, n) => {
                let (w, m) = ((lo >> 6) as usize, 1u64 << (lo & 63));
                let was = b[w] & m != 0;
                if on && !was {
                    changed = true;
                    b[w] |= m;
                    *n += 1;
                } else if !on && was {
                    changed = true;
                    b[w] &= !m;
                    *n -= 1;
                    if (*n as usize) <= SPARSE_MAX / 2 {
                        let v = Chunk::dense_iter(b).collect();
                        *self = Chunk::Sparse(v);
                    }
                }
            }
        }
        let empty = match self {
            Chunk::Sparse(v) => v.is_empty(),
            Chunk::Dense(_, n) => *n == 0,
        };
        (changed, empty)
    }

    fn dense_iter(b: &[u64; 1024]) -> impl Iterator<Item = u16> + '_ {
        b.iter().enumerate().flat_map(|(wi, &w)| {
            let mut w = w;
            std::iter::from_fn(move || {
                if w == 0 {
                    return None;
                }
                let bit = w.trailing_zeros();
                w &= w - 1;
                Some(((wi as u16) << 6) | bit as u16)
            })
        })
    }
}

impl Roaring {
    /// chunk の位置。 chunk が 0 から隙間なく並んでいる間は添字 = 上位 16 bit なので、 探索
    /// せずに当てる。
    #[inline]
    fn chunk(&self, hi: u16) -> Result<usize, usize> {
        if self.0.get(hi as usize).is_some_and(|(h, _)| *h == hi) {
            return Ok(hi as usize);
        }
        self.0.binary_search_by_key(&hi, |(h, _)| *h)
    }

    /// 要素が入りうる範囲の大きさ (最後の chunk の終わり)。
    fn span(&self) -> usize {
        self.0.last().map_or(0, |(h, _)| (*h as usize + 1) << 16)
    }

    #[inline]
    fn get(&self, i: u32) -> bool {
        match self.chunk((i >> 16) as u16) {
            Ok(k) => self.0[k].1.get(i as u16),
            Err(_) => false,
        }
    }

    /// 変わったら true。
    #[inline]
    fn put(&mut self, i: u32, on: bool) -> bool {
        let hi = (i >> 16) as u16;
        let k = match self.chunk(hi) {
            Ok(k) => k,
            Err(k) => {
                if !on {
                    return false;
                }
                self.0.insert(k, (hi, Chunk::Sparse(Vec::new())));
                k
            }
        };
        let (changed, empty) = self.0[k].1.put(i as u16, on);
        if empty {
            self.0.remove(k);
        }
        changed
    }

    fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        self.0.iter().flat_map(|(hi, c)| {
            let base = (*hi as u32) << 16;
            let it: Box<dyn Iterator<Item = u16> + '_> = match c {
                Chunk::Sparse(v) => Box::new(v.iter().copied()),
                Chunk::Dense(b, _) => Box::new(Chunk::dense_iter(b)),
            };
            it.map(move |lo| base | lo as u32)
        })
    }
}

/// 1024 entity を 1 page にした u32 配列 (0 = 未設定)。 触った page だけ確保する。
#[derive(Default)]
struct Words(Vec<Option<Box<[u32; 1024]>>>);

impl Words {
    #[inline]
    fn get(&self, i: u32) -> u32 {
        match self.0.get((i >> 10) as usize) {
            Some(Some(p)) => p[(i & 1023) as usize],
            _ => 0,
        }
    }

    #[inline]
    fn put(&mut self, i: u32, v: u32) {
        let pi = (i >> 10) as usize;
        if pi >= self.0.len() {
            if v == 0 {
                return;
            }
            self.0.resize_with(pi + 1, || None);
        }
        let slot = &mut self.0[pi];
        if slot.is_none() && v == 0 {
            return;
        }
        slot.get_or_insert_with(|| Box::new([0; 1024]))[(i & 1023) as usize] = v;
    }

    fn iter(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.0
            .iter()
            .enumerate()
            .filter_map(|(pi, p)| p.as_ref().map(|p| (pi as u32, p)))
            .flat_map(|(pi, p)| {
                p.iter().enumerate().filter(|(_, v)| **v != 0).map(move |(i, &v)| ((pi << 10) | i as u32, v))
            })
    }
}

/// entity → 値 (0 = なし) の page。 `Words` と同じ形で、 u32 に収まる間は 4 B、 収まらない値
/// (64 bit 列) が来たら全 page を 8 B に作り直す — u32 の列だけの購読の状態は大きくならない。
enum ValWords {
    Narrow(Words),
    Wide(Vec<Option<Box<[u64; 1024]>>>),
}

impl Default for ValWords {
    fn default() -> Self {
        ValWords::Narrow(Words::default())
    }
}

impl ValWords {
    #[inline]
    fn get(&self, i: u32) -> u64 {
        match self {
            ValWords::Narrow(w) => w.get(i) as u64,
            ValWords::Wide(p) => match p.get((i >> 10) as usize) {
                Some(Some(p)) => p[(i & 1023) as usize],
                _ => 0,
            },
        }
    }

    #[inline]
    fn put(&mut self, i: u32, v: u64) {
        if let ValWords::Narrow(w) = self {
            match u32::try_from(v) {
                Ok(v) => return w.put(i, v),
                Err(_) => self.widen(),
            }
        }
        let ValWords::Wide(pages) = self else { unreachable!("widened above") };
        let pi = (i >> 10) as usize;
        if pi >= pages.len() {
            if v == 0 {
                return;
            }
            pages.resize_with(pi + 1, || None);
        }
        let slot = &mut pages[pi];
        if slot.is_none() && v == 0 {
            return;
        }
        slot.get_or_insert_with(|| Box::new([0; 1024]))[(i & 1023) as usize] = v;
    }

    #[cold]
    fn widen(&mut self) {
        let ValWords::Narrow(w) = self else { return };
        let pages = w
            .0
            .iter()
            .map(|p| {
                p.as_ref().map(|p| {
                    let mut q = Box::new([0u64; 1024]);
                    for (d, &s) in q.iter_mut().zip(p.iter()) {
                        *d = s as u64;
                    }
                    q
                })
            })
            .collect();
        *self = ValWords::Wide(pages);
    }
}

/// 印リスト。 追記するだけで、 重複は取り出す時 (と溜まりすぎた時) に畳む — 印は poll の
/// たびに空になる一時的な集合なので、 付けるたびに整列した集合へ挿入するより安い。 大きさは
/// 印の付いた entity の数の高々 4 倍 + 16384 (途中で畳む回数を減らす。 畳むたびに全体を整列するので、
/// 2 倍 + 64 では 1 回の poll の印 1000 件を 4〜5 回分整列していた)。
/// 中身は eid (既定) か、 集計の group の値 (u64)。
struct Marks<T = u32> {
    list: Vec<T>,
    /// 最後に畳んだ時の長さ。
    clean: usize,
}

impl<T> Default for Marks<T> {
    fn default() -> Self {
        Marks { list: Vec::new(), clean: 0 }
    }
}

/// 印の整列。 eid (u32) は基数 sort — 印は 「会社 1 社の配下」 のような eid の飛んだ昇順の run が
/// 入り組んだ連なりになり、 比較 sort では run の併合に log(run 数) 段かかる (batch で書いてから poll
/// すると run が増える)。
trait MarkKey: Ord + Copy {
    fn sort(list: &mut Vec<Self>);
}

impl MarkKey for u64 {
    fn sort(list: &mut Vec<u64>) {
        list.sort_unstable();
    }
}

impl MarkKey for u32 {
    fn sort(list: &mut Vec<u32>) {
        if list.len() < 256 {
            list.sort_unstable();
            return;
        }
        if list.is_sorted() {
            return;
        }
        // 下の桁 (8 bit) から 4 回の安定な振り分け。 全部が同じ桁の回は飛ばす (eid の上位は揃いやすい)
        let mut buf = vec![0u32; list.len()];
        for shift in [0u32, 8, 16, 24] {
            let mut count = [0usize; 256];
            for &x in list.iter() {
                count[((x >> shift) & 0xff) as usize] += 1;
            }
            if count.contains(&list.len()) {
                continue;
            }
            let mut at = 0;
            for c in count.iter_mut() {
                let n = *c;
                *c = at;
                at += n;
            }
            for &x in list.iter() {
                let d = &mut count[((x >> shift) & 0xff) as usize];
                buf[*d] = x;
                *d += 1;
            }
            std::mem::swap(list, &mut buf);
        }
    }
}

impl<T: MarkKey> Marks<T> {
    #[inline]
    fn add(&mut self, eid: T) {
        self.list.push(eid);
        if self.full() {
            self.compact();
        }
    }

    /// 畳む所まで溜まった。
    #[inline]
    fn full(&self) -> bool {
        self.list.len() > 4 * self.clean + 16384
    }

    fn compact(&mut self) {
        T::sort(&mut self.list);
        self.list.dedup();
        self.clean = self.list.len();
    }

    /// 昇順・重複なしで取り出して空にする。
    fn take(&mut self) -> Vec<T> {
        self.compact();
        self.take_raw()
    }

    /// 整列せずに取り出して空にする (書き込み側の lock の下で呼ぶ — 整列は lock の外で)。
    fn take_raw(&mut self) -> Vec<T> {
        self.clean = 0;
        std::mem::take(&mut self.list)
    }

    /// 昇順・重複なしに畳んで中身を見せる ([`clear`](Self::clear) で空にする)。
    fn sorted(&mut self) -> &[T] {
        self.compact();
        &self.list
    }

    /// 空にする。 小さい buffer は次の印に使い回す (購読ごとの印は poll のたびに空になるので、 取り出して捨てると購読 1 万本で
    /// 1 書き込みあたり 2 回の確保と解放が乗っていた)。 大きい buffer (印の多い poll の後) は手放す。
    fn clear(&mut self) {
        self.clean = 0;
        if self.list.capacity() > 64 {
            self.list = Vec::new();
        } else {
            self.list.clear();
        }
    }

    fn is_empty(&self) -> bool {
        self.list.is_empty()
    }
}

/// 昇順・重複なしの短い並び。 1 つまでは heap を使わない (値の違う等値の購読を束ねた family では、 鍵の member も member の
/// 根の鍵も 1 つが普通。 根の出入りのたびに 「鍵 → member の並び → member」 と、 差分を取り出す時に 「member → 根の鍵」 と
/// 読む鎖が、 heap の分だけ 1 段ずつ短くなる)。
#[derive(Default)]
enum Few<T> {
    #[default]
    Zero,
    One(T),
    Many(Vec<T>),
}

impl<T> std::ops::Deref for Few<T> {
    type Target = [T];
    #[inline]
    fn deref(&self) -> &[T] {
        match self {
            Few::Zero => &[],
            Few::One(x) => std::slice::from_ref(x),
            Few::Many(v) => v,
        }
    }
}

impl<'a, T> IntoIterator for &'a Few<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<T: Ord + Copy> Few<T> {
    /// 足す (もう居れば何もしない)。 足したら true。
    fn insert(&mut self, x: T) -> bool {
        let Err(p) = self.binary_search(&x) else { return false };
        *self = match std::mem::take(self) {
            Few::Zero => Few::One(x),
            Few::One(y) => Few::Many(if p == 0 { vec![x, y] } else { vec![y, x] }),
            Few::Many(mut v) => {
                v.insert(p, x);
                Few::Many(v)
            }
        };
        true
    }

    /// `keep` が false のものを外す。
    fn retain(&mut self, mut keep: impl FnMut(&T) -> bool) {
        *self = match std::mem::take(self) {
            Few::One(x) if keep(&x) => Few::One(x),
            Few::Many(mut v) => {
                v.retain(|x| keep(x));
                match v.len() {
                    0 => Few::Zero,
                    1 => Few::One(v[0]),
                    _ => Few::Many(v),
                }
            }
            _ => Few::Zero,
        };
    }
}

/// 書き手が置く印 (shard ごと・節ごと)。 少ないうちは [`Marks`] の列。 poll されずに溜まって列を畳む所まで来たら、
/// 印の entity を [`PageBits`] (4096 entity ごとの page の bit) に移し、 その後は bit を立てるだけにする。 bit は
/// 書く時に eid の順に並ぶので、 書き手は整列しない (bit の方が列より大きくなる疎な印は、 今まで通り列を畳む)。
///
/// 旧: 書き手が行の鍵と shard の鍵を持ったまま列全体を整列して畳み、 印が 100 万 entity に届くと長いもので 1 回
/// 4〜17 ms かかった (機械の混み方で違う)。 その間、 行の鍵の同じ stripe に当たった他の書き手が止まった (w1、 書き手
/// 8 本・社員単位の購読・1 本 300 万回で、 1 ms 以上の行の鍵の待ちが 70〜100 回、 待ちの合計の半分以上)。 列は
/// 「印の付いた entity の数の 4 倍 + 16384」 まで伸びるので、 同じ w1 の最大 RSS は 610 MB (bit に移すと 410 MB)。
#[derive(Default)]
struct PendingMarks {
    marks: Marks,
    bits: Option<PageBits>,
}

impl PendingMarks {
    #[inline]
    fn add(&mut self, eid: u32) {
        if let Some(b) = &mut self.bits {
            b.set(eid);
            return;
        }
        self.marks.list.push(eid);
        if self.marks.full() {
            self.spill();
        }
    }

    #[cold]
    fn spill(&mut self) {
        let list = &self.marks.list;
        if PageBits::size_for(list) <= std::mem::size_of_val(list.as_slice()) {
            let mut b = PageBits::default();
            for &e in list {
                b.set(e);
            }
            self.bits = Some(b);
            self.marks = Marks::default();
        } else {
            self.marks.compact();
        }
    }

    /// 整列せずに取り出して空にする: 列と、 bit に移っていれば bit (shard の鍵の下で呼ぶ — 持ち替えるだけ。 bit を読み
    /// 出すのは鍵の外で)。
    ///
    /// 列は、 次の印のために取り出した数 (1024 まで) の列を先に取っておく: 空の列から始めると、 書き手が 1 → 2 → 4 … と
    /// 伸ばし直す (100 件まとめの poll で、 書き込みの時間の 3% が realloc だった)。 印の来なかった列は何も取らない。
    fn take_raw(&mut self) -> (Vec<u32>, Option<PageBits>) {
        let next = Vec::with_capacity(self.marks.list.len().min(1024));
        let list = std::mem::replace(&mut self.marks.list, next);
        self.marks.clean = 0;
        (list, self.bits.take())
    }
}

/// entity の集合を 4096 entity (512 B) ごとの page の bit で持つ。 触った page だけ確保する。 立てるだけで、 読むと
/// 昇順。
#[derive(Default)]
pub(crate) struct PageBits(Vec<Option<Box<[u64; 64]>>>);

impl PageBits {
    /// `list` の entity を移した時の大きさ (byte): page の表と、 触る page。
    fn size_for(list: &[u32]) -> usize {
        let Some(&max) = list.iter().max() else { return 0 };
        let pages = (max >> 12) as usize + 1;
        let mut seen = vec![0u64; pages.div_ceil(64)];
        let mut touched = 0;
        for &e in list {
            let p = (e >> 12) as usize;
            let m = 1u64 << (p & 63);
            if seen[p >> 6] & m == 0 {
                seen[p >> 6] |= m;
                touched += 1;
            }
        }
        pages * std::mem::size_of::<Option<Box<[u64; 64]>>>() + touched * std::mem::size_of::<[u64; 64]>()
    }

    #[inline]
    pub(crate) fn clear(&mut self, e: u32) {
        if let Some(Some(page)) = self.0.get_mut((e >> 12) as usize) {
            page[(e as usize >> 6) & 63] &= !(1u64 << (e & 63));
        }
    }

    #[inline]
    pub(crate) fn set(&mut self, e: u32) {
        let p = (e >> 12) as usize;
        if p >= self.0.len() {
            self.0.resize_with(p + 1, || None);
        }
        self.0[p].get_or_insert_with(|| Box::new([0; 64]))[(e as usize >> 6) & 63] |= 1u64 << (e & 63);
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        let pages = self.0.iter().enumerate().filter_map(|(p, page)| page.as_deref().map(|page| ((p as u32) << 12, page)));
        pages.flat_map(|(base, page)| {
            page.iter().enumerate().flat_map(move |(wi, &w)| {
                let mut w = w;
                std::iter::from_fn(move || {
                    if w == 0 {
                        return None;
                    }
                    let b = w.trailing_zeros();
                    w &= w - 1;
                    Some(base | ((wi as u32) << 6) | b)
                })
            })
        })
    }
}

/// 根でない節の entity の記録値。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Rec {
    Unknown,
    /// `None` = 部分条件が偽、 `Some(k)` = 真で鍵 id `k`。
    Known(Option<u32>),
}

/// 節ごとの entity → 記録。 鍵 id が 0 しか無い間 (その節から下に値の穴が無い、 または
/// member の値が 1 種類) は 2 bit/entity、 鍵が増えたら u32/entity に広げる。
///
/// 根では 「現在の鍵」 を持つ (`key` / `set_root`)。 根は偽と不明を区別しないので、 偽のために
/// page を確保しない = 根の状態は結果の大きさに比例する。
enum KeyStore {
    Bits { known: Bits, yes: Bits },
    /// 0 = 不明、 1 = 偽、 2 + k = 真で鍵 id k。
    Ids(Words),
}

impl Default for KeyStore {
    fn default() -> Self {
        KeyStore::Bits { known: Bits::default(), yes: Bits::default() }
    }
}

impl KeyStore {
    #[inline]
    fn get(&self, e: u32) -> Rec {
        match self {
            KeyStore::Bits { known, yes } => {
                if known.get(e) {
                    Rec::Known(yes.get(e).then_some(0))
                } else {
                    Rec::Unknown
                }
            }
            KeyStore::Ids(w) => match w.get(e) {
                0 => Rec::Unknown,
                1 => Rec::Known(None),
                v => Rec::Known(Some(v - 2)),
            },
        }
    }

    #[inline]
    fn set(&mut self, e: u32, v: Option<u32>) {
        self.widen(v);
        match self {
            KeyStore::Bits { known, yes } => {
                known.put(e, true);
                yes.put(e, v.is_some());
            }
            KeyStore::Ids(w) => w.put(e, v.map_or(1, |k| k + 2)),
        }
    }

    #[inline]
    fn forget(&mut self, e: u32) {
        match self {
            KeyStore::Bits { known, .. } => known.put(e, false),
            KeyStore::Ids(w) => w.put(e, 0),
        }
    }

    /// 根: 現在の鍵 (偽 / 未評価は `None`)。
    #[inline]
    fn key(&self, e: u32) -> Option<u32> {
        match self {
            KeyStore::Bits { yes, .. } => yes.get(e).then_some(0),
            KeyStore::Ids(w) => w.get(e).checked_sub(2),
        }
    }

    #[inline]
    fn set_root(&mut self, e: u32, v: Option<u32>) {
        self.widen(v);
        match self {
            KeyStore::Bits { yes, .. } => yes.put(e, v.is_some()),
            KeyStore::Ids(w) => w.put(e, v.map_or(0, |k| k + 2)),
        }
    }

    /// 根: 鍵が `ks` (昇順) のどれかの entity (昇順)。
    fn with_keys(&self, ks: &[u32]) -> Vec<u32> {
        match self {
            KeyStore::Bits { yes, .. } if ks.first() == Some(&0) => yes.iter().collect(),
            KeyStore::Bits { .. } => Vec::new(),
            KeyStore::Ids(w) => w.iter().filter(|&(_, v)| v >= 2 && ks.binary_search(&(v - 2)).is_ok()).map(|(e, _)| e).collect(),
        }
    }

    #[inline]
    fn widen(&mut self, v: Option<u32>) {
        if matches!(v, Some(k) if k >= 1) && matches!(self, KeyStore::Bits { .. }) {
            self.widen_slow();
        }
    }

    #[cold]
    fn widen_slow(&mut self) {
        let KeyStore::Bits { known, yes } = self else { return };
        let mut w = Words::default();
        for e in known.iter() {
            w.put(e, 1);
        }
        for e in yes.iter() {
            w.put(e, 2);
        }
        *self = KeyStore::Ids(w);
    }
}

/// 節の鍵 (穴の値 + 子の鍵 id の並び) → 鍵 id。 **今居る** member の鍵の射影だけを載せる
/// (射影を使う member の数を数え、 0 になったら外す — 購読の無くなった値を表に残すと、 その値
/// どうしの書き換えも展開されるようになる)。 節の鍵の長さは節ごとに一定なので、 鍵を昇順に詰めた
/// 1 本の配列を二分探索する (hash 不使用、 探索が連続したメモリの上で済む)。
///
/// id は使い回さない (記録に残った古い id が別の鍵と取り違えられないように)。 同じ鍵が外れた後に
/// また載ると新しい id になる — 古い id の記録は `Family::forget_stale` と候補の評価し直しが直す。
#[derive(Default)]
struct KeyTable {
    width: usize,
    /// 昇順の鍵を `width` 個ずつ詰めたもの (穴の値 / 子の鍵 id)。
    keys: Vec<u64>,
    /// `keys` の i 番目の鍵の id。
    ids: Vec<u32>,
    /// `keys` の i 番目の鍵を使っている member の数。
    refs: Vec<u32>,
    /// 次に振る id (= これまでに振った id の数)。
    next: u32,
}

impl KeyTable {
    fn new(width: usize) -> Self {
        KeyTable { width, ..Default::default() }
    }

    #[inline]
    fn search(&self, k: &[u64]) -> Result<usize, usize> {
        debug_assert_eq!(k.len(), self.width);
        let w = self.width;
        if w == 0 {
            return if self.ids.is_empty() { Err(0) } else { Ok(0) };
        }
        if w == 1 {
            // 鍵が 1 語 (穴 1 つ / 穴のある子 1 本) なら u64 の並びをそのまま引く (根の評価ごとに節の数だけ引くので、
            // 下の slice の比較の loop は購読 1 万本で 1 書き込みあたり 145 ns かかっていた)
            return self.keys.binary_search(&k[0]);
        }
        let (mut lo, mut hi) = (0, self.ids.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.keys[mid * w..mid * w + w].cmp(k) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(mid),
            }
        }
        Err(lo)
    }

    #[inline]
    fn find(&self, k: &[u64]) -> Option<u32> {
        self.search(k).ok().map(|i| self.ids[i])
    }

    /// 鍵を載せ (使う member を 1 増やし)、 id を返す。
    fn intern(&mut self, k: &[u64]) -> u32 {
        match self.search(k) {
            Ok(i) => {
                self.refs[i] += 1;
                self.ids[i]
            }
            Err(i) => {
                let id = self.next;
                self.next += 1;
                self.keys.splice(i * self.width..i * self.width, k.iter().copied());
                self.ids.insert(i, id);
                self.refs.insert(i, 1);
                id
            }
        }
    }

    /// 使う member を 1 減らし、 0 になったら外す。
    fn release(&mut self, k: &[u64]) {
        let Ok(i) = self.search(k) else { return };
        self.refs[i] -= 1;
        if self.refs[i] == 0 {
            let w = self.width;
            self.keys.drain(i * w..i * w + w);
            self.ids.remove(i);
            self.refs.remove(i);
        }
    }

    /// 載っている鍵の数。
    #[cfg(test)]
    fn len(&self) -> usize {
        self.ids.len()
    }
}

/// 範囲の穴の値の軸を、 member の範囲の端 (lo と hi + 1) で区切った帯。 帯の中の値は全 member に
/// とって区別が付かない (どの member の範囲にも同時に入るか同時に外れる) ので、 値が帯の中で
/// 動いても展開しない。 帯ごとに 「その帯を含む member の数」 を持ち、 0 の帯の値は偽と同じに扱う。
#[derive(Default)]
struct Slabs {
    /// 帯の始まり (昇順)。 帯 i = [starts[i], starts[i + 1])、 最後の帯は上限なし。
    starts: Vec<u64>,
    /// starts[i] を端に持つ member の数 (0 になったら外す)。
    refs: Vec<u32>,
    /// 帯 i を含む member の数。
    cover: Vec<u32>,
}

impl Slabs {
    /// `v` を含む帯 (最初の端より下なら None)。
    #[inline]
    fn slab(&self, v: u64) -> Option<usize> {
        self.starts.partition_point(|&b| b <= v).checked_sub(1)
    }

    /// `v` を範囲に含む member が居るか。
    #[inline]
    fn covered(&self, v: u64) -> bool {
        self.slab(v).is_some_and(|i| self.cover[i] > 0)
    }

    /// 同じ帯か (帯の外どうしも同じとみなす)。
    #[inline]
    fn same(&self, a: u64, b: u64) -> bool {
        self.slab(a) == self.slab(b)
    }

    /// 端 `b` を 1 つ足す。 帯を新しく割ったら、 割られた帯の値の範囲 (両端含む) を返す。
    fn add_end(&mut self, b: u64) -> Option<(u64, u64)> {
        match self.starts.binary_search(&b) {
            Ok(i) => {
                self.refs[i] += 1;
                None
            }
            Err(i) => {
                // 新しい帯 [b, 次の端) は割られた帯と同じ member に含まれる
                let cover = if i > 0 { self.cover[i - 1] } else { 0 };
                self.starts.insert(i, b);
                self.refs.insert(i, 1);
                self.cover.insert(i, cover);
                let hi = self.starts.get(i + 1).map_or(u64::MAX - 1, |&n| n - 1);
                (i > 0).then(|| (self.starts[i - 1], hi))
            }
        }
    }

    /// 端 `b` を 1 つ外す (0 になったら帯を前の帯に併せる)。
    fn remove_end(&mut self, b: u64) {
        let Ok(i) = self.starts.binary_search(&b) else { return };
        self.refs[i] -= 1;
        if self.refs[i] == 0 {
            // この端を持つ member が居ない = 前後の帯は同じ member に含まれる
            debug_assert!(i == 0 || self.cover[i - 1] == self.cover[i]);
            self.starts.remove(i);
            self.refs.remove(i);
            self.cover.remove(i);
        }
    }

    /// `[lo, hi]` の member を 1 つ足す / 外す。
    fn add(&mut self, lo: u64, hi: u64) -> Vec<(u64, u64)> {
        if lo > hi {
            return Vec::new();
        }
        let mut split: Vec<(u64, u64)> = self.add_end(lo).into_iter().collect();
        if hi < u64::MAX - 1 {
            split.extend(self.add_end(hi + 1));
        }
        self.recover(lo, hi, true);
        split
    }

    fn remove(&mut self, lo: u64, hi: u64) {
        if lo > hi {
            return;
        }
        self.recover(lo, hi, false);
        self.remove_end(lo);
        if hi < u64::MAX - 1 {
            self.remove_end(hi + 1);
        }
    }

    fn recover(&mut self, lo: u64, hi: u64, add: bool) {
        let a = self.starts.partition_point(|&b| b < lo);
        let z = self.starts.partition_point(|&b| b <= hi);
        for c in &mut self.cover[a..z] {
            if add {
                *c += 1;
            } else {
                *c -= 1;
            }
        }
    }
}

/// 根の鍵 1 つを共有する member の範囲の索引 (範囲の穴のある family 用)。 member が変わったら
/// 作り直す (`RootKey::ivs`)。
struct Ivs {
    /// (lo, hi, member の slot)、 lo 昇順。 空の範囲 (lo > hi) は載せない。
    items: Vec<(u64, u64, usize)>,
    /// items の添字を hi 昇順に。
    by_hi: Vec<usize>,
    /// items の上の segment tree (葉 = items、 節 = 部分木の hi の最大)。
    max_hi: Vec<u64>,
    leaves: usize,
}

impl Ivs {
    fn new(mut items: Vec<(u64, u64, usize)>) -> Self {
        items.retain(|x| x.0 <= x.1);
        items.sort_unstable();
        let mut by_hi: Vec<usize> = (0..items.len()).collect();
        by_hi.sort_unstable_by_key(|&i| items[i].1);
        let leaves = items.len().next_power_of_two();
        let mut max_hi = vec![0u64; 2 * leaves];
        for (i, x) in items.iter().enumerate() {
            max_hi[leaves + i] = x.1;
        }
        for n in (1..leaves).rev() {
            max_hi[n] = max_hi[2 * n].max(max_hi[2 * n + 1]);
        }
        Ivs { items, by_hi, max_hi, leaves }
    }

    /// `v` を含む member の slot を `f` に渡す (出力の数 × log)。
    fn stab(&self, v: u64, f: &mut impl FnMut(usize)) {
        let k = self.items.partition_point(|x| x.0 <= v);
        if k > 0 {
            self.stab_in(1, 0, self.leaves, k, v, f);
        }
    }

    fn stab_in(&self, n: usize, l: usize, r: usize, k: usize, v: u64, f: &mut impl FnMut(usize)) {
        if l >= k || self.max_hi[n] < v {
            return;
        }
        if r - l == 1 {
            f(self.items[l].2);
            return;
        }
        let m = (l + r) / 2;
        self.stab_in(2 * n, l, m, k, v, f);
        self.stab_in(2 * n + 1, m, r, k, v, f);
    }

    /// `v` を含む区間の数 (O(log))。
    fn count_at(&self, v: u64) -> usize {
        self.items.partition_point(|x| x.0 <= v) - self.by_hi.partition_point(|&i| self.items[i].1 < v)
    }

    /// 値が `a` から `b` に動いた時に出入りする member (`f(slot, 入ったか)`)。 端が `a` と `b` の
    /// 間にある区間だけを見る (間の端の数) か、 `a` を含む区間と `b` を含む区間を突き合わせる
    /// (両方の数) かの安い方 — 入れ子の閾値 (`age > k`) で近くに動くなら前者、 狭い範囲が多数並ぶ所を
    /// 遠くに飛ぶなら後者が小さい。
    fn cross(&self, a: u64, b: u64, f: &mut impl FnMut(usize, bool)) {
        let (x, y) = if a < b { (a, b) } else { (b, a) };
        let between = self.items.partition_point(|it| it.0 <= y) - self.items.partition_point(|it| it.0 <= x)
            + self.by_hi.partition_point(|&i| self.items[i].1 < y)
            - self.by_hi.partition_point(|&i| self.items[i].1 < x);
        if between > self.count_at(a) + self.count_at(b) {
            let (mut sa, mut sb) = (Vec::new(), Vec::new());
            self.stab(a, &mut |i| sa.push(i));
            self.stab(b, &mut |i| sb.push(i));
            sa.sort_unstable();
            sb.sort_unstable();
            let (mut i, mut j) = (0, 0);
            while i < sa.len() || j < sb.len() {
                match (sa.get(i), sb.get(j)) {
                    (Some(p), Some(q)) if p == q => {
                        i += 1;
                        j += 1;
                    }
                    (Some(&p), q) if q.is_none_or(|&q| p < q) => {
                        f(p, false);
                        i += 1;
                    }
                    (_, Some(&q)) => {
                        f(q, true);
                        j += 1;
                    }
                    _ => unreachable!(),
                }
            }
            return;
        }
        let has = |i: usize, v: u64| self.items[i].0 <= v && v <= self.items[i].1;
        let mut visit = |i: usize| {
            let (ia, ib) = (has(i, a), has(i, b));
            if ia != ib {
                f(self.items[i].2, ib);
            }
        };
        // lo が (x, y] = 片方だけを含みうる
        let s = self.items.partition_point(|it| it.0 <= x);
        let e = self.items.partition_point(|it| it.0 <= y);
        for i in s..e {
            visit(i);
        }
        // hi が [x, y) (lo が (x, y] のものは上で見た)
        let s = self.by_hi.partition_point(|&i| self.items[i].1 < x);
        let e = self.by_hi.partition_point(|&i| self.items[i].1 < y);
        for &i in &self.by_hi[s..e] {
            let lo = self.items[i].0;
            if !(x < lo && lo <= y) {
                visit(i);
            }
        }
    }
}

// ─────────────────────────── 条件の形 ───────────────────────────

/// 値を固定した単一紐条件 (家族の形の一部)。
enum Pred {
    Range(u16, u64, u64),
    Present(u16),
    /// 値が並びのどれか (昇順・重複なし)。 否定の中身にだけ使う (肯定の `In` は値の穴)。
    In(u16, Vec<u64>),
    /// Tag の値が文字列 (vocab に現れたら id を覚える)。 否定の中身にだけ使う。
    /// 覚えた id は `id + 1` (0 = まだ)。 #381: 回収で古くなった id は引き直す。
    Text(u16, String, std::sync::atomic::AtomicU64),
    /// 中身が偽 (値が無い entity も真)。
    Not(Box<Pred>),
    /// この entity を `via` で指し `preds` を満たす entity がある (`LivePred::Exists`、 `mine` = None)、 または
    /// この entity の `mine` 列の値を `via` 列に持ち `preds` を満たす entity がある (`LivePred::ExistsEq`)。
    /// `idx` = family の `exists` / `Settled::exists` の添字 (`number_exists` が振る)。
    /// `th` を満たす group だけが真 (`LivePred::CountAtLeast` / `SumAtLeast`)。
    Exists { via: u16, mine: Option<u16>, th: Threshold, preds: Vec<LivePred>, idx: usize },
}

/// `Exists` の group が真になる閾値。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Threshold {
    /// 件数が `min` 以上 (`Exists` = 1)。
    Count(u64),
    /// 件数が 1 以上で、 `himo` の値の和が `min` 以上 (`signed` = 値を 2^63 ずらして載せる列)。
    Sum { himo: u16, min: i128, signed: bool },
}

impl Threshold {
    #[inline]
    fn holds(&self, a: Agg) -> bool {
        match *self {
            Threshold::Count(min) => a.count >= min,
            Threshold::Sum { min, signed, .. } => {
                let sum = if signed { a.sum as i128 - ((a.summed as i128) << 63) } else { a.sum as i128 };
                a.count > 0 && sum >= min
            }
        }
    }

    /// 集計の購読で和も持つ列。
    fn sum_himo(&self) -> Option<u16> {
        match *self {
            Threshold::Count(_) => None,
            Threshold::Sum { himo, .. } => Some(himo),
        }
    }

    /// 形の符号に入れる値 (閾値が違えば別の family)。
    fn sig(&self) -> [u64; 4] {
        match *self {
            Threshold::Count(min) => [0, min, 0, 0],
            Threshold::Sum { himo, min, signed } => [1 + signed as u64, himo as u64, min as u64, (min >> 64) as u64],
        }
    }
}

/// `Exists` の件数が `min` 以上の group: 指されている entity (`Eids`)、 値で結ぶ時は値 (`Vals`、 64 bit の値もある)。
enum ExSet {
    Eids(Bits),
    Vals(std::collections::BTreeSet<u64>),
}

impl ExSet {
    fn new(by_value: bool) -> Self {
        if by_value { ExSet::Vals(Default::default()) } else { ExSet::Eids(Bits::default()) }
    }

    #[inline]
    fn has(&self, g: u64) -> bool {
        match self {
            ExSet::Eids(b) => u32::try_from(g).is_ok_and(|e| b.get(e)),
            ExSet::Vals(s) => s.contains(&g),
        }
    }

    fn put(&mut self, g: u64, on: bool) {
        match self {
            ExSet::Eids(b) => b.put(g as u32, on),
            ExSet::Vals(s) => {
                if on {
                    s.insert(g);
                } else {
                    s.remove(&g);
                }
            }
        }
    }

    fn groups(&self) -> Vec<u64> {
        match self {
            ExSet::Eids(b) => b.iter().map(u64::from).collect(),
            ExSet::Vals(s) => s.iter().copied().collect(),
        }
    }
}

impl Pred {
    /// route を張る紐 (`Exists` は値で結ぶ時の自分の列だけ — 中身の変化は集計の購読から来る)。
    fn himo(&self) -> Option<u16> {
        match self {
            Pred::Range(h, ..) | Pred::Present(h) | Pred::In(h, _) | Pred::Text(h, ..) => Some(*h),
            Pred::Not(p) => p.himo(),
            Pred::Exists { mine, .. } => *mine,
        }
    }

    /// 索引から候補を引ける (否定でない) か。
    fn positive(&self) -> bool {
        !matches!(self, Pred::Not(_))
    }

    /// `ex` = `Settled::exists` (`Exists` の件数が 1 以上の entity)。
    #[inline]
    fn matches(&self, r: &impl CellReader, ex: &[ExSet], eid: u32) -> bool {
        match self {
            Pred::Range(h, lo, hi) => matches!(r.cell(*h, eid), Some(v) if *lo <= v && v <= *hi),
            Pred::Present(h) => r.cell(*h, eid).is_some(),
            Pred::In(h, vs) => matches!(r.cell(*h, eid), Some(v) if vs.binary_search(&v).is_ok()),
            Pred::Text(h, t, id) => {
                let cached = id.load(Ordering::Acquire);
                let id = match cached.checked_sub(1).map(|x| x as u32) {
                    Some(x) if r.vocab_current(x) => x,
                    _ => match r.vocab_lookup(t) {
                        Some(x) => {
                            id.store(x as u64 + 1, Ordering::Release);
                            x
                        }
                        None => return false,
                    },
                };
                r.cell(*h, eid) == Some(id as u64)
            }
            Pred::Not(p) => !p.matches(r, ex, eid),
            Pred::Exists { idx, mine: None, .. } => ex[*idx].has(eid as u64),
            Pred::Exists { idx, mine: Some(m), .. } => r.cell(*m, eid).is_some_and(|v| ex[*idx].has(v)),
        }
    }

    /// #731: 中身の無い行 (消えた行) で真か ([`Family::eval_void`])。 否定だけが真になりうる。
    fn matches_void(&self) -> bool {
        match self {
            Pred::Not(p) => !p.matches_void(),
            _ => false,
        }
    }
}

/// 穴に入る値。 `Id` / `Text` は `Eq` / `EqText` (`Text` は vocab に現れた時点で id に解決する)、
/// `Range` は `Range` の両端 (family に 1 個まで、 `canonical`)。
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum HoleVal {
    Id(u64),
    /// `In` の値 (昇順・重複なし)。 値の穴の選択肢 = member の鍵が値の数だけある。
    Ids(Vec<u64>),
    Text(String),
    Range(u64, u64),
    /// 集計の group の列 ([`LiveCounts`])。 値は持たない (全ての値が group)。 中身は合計する根の列
    /// (紐 + 1、 0 = 合計しない — 件数だけ)。
    Group(u32),
    /// 上位 k 件の購読の並びの列 (`true` = 降順)。 k は member ごと ([`Engine::subscribe_top`](crate::engine::Engine::subscribe_top))。
    Order(bool),
}

/// 根まで運ぶ値の種類 (family に高々 1 つ)。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CarryKind {
    /// 範囲の穴: 帯が変わった時だけ運ぶ。
    Range,
    /// 集計の group の列: 値が変わるたびに運ぶ。
    Group,
    /// 上位 k 件の並びの列 (`true` = 降順): 値が変わるたびに運ぶ。
    Order(bool),
}

enum Leaf {
    Hole(u16, HoleVal),
    Fixed(Pred),
}

/// 根からの ref の道 + 単一紐条件 1 個。
struct Flat {
    path: Vec<u16>,
    /// 形の符号 (穴の値を含まない)。
    sig: Vec<u64>,
    leaf: Leaf,
}

impl Flat {
    fn hole(&self) -> Option<&HoleVal> {
        match &self.leaf {
            Leaf::Hole(_, v) => Some(v),
            Leaf::Fixed(_) => None,
        }
    }
}

fn flatten(p: LivePred, path: &mut Vec<u16>, out: &mut Vec<Flat>) {
    let (tail, leaf) = match p {
        LivePred::Via { path: seg, pred } => {
            let n = path.len();
            path.extend_from_slice(&seg);
            flatten(*pred, path, out);
            path.truncate(n);
            return;
        }
        LivePred::Eq { himo_id, value } => (vec![0, himo_id as u64], Leaf::Hole(himo_id, HoleVal::Id(value))),
        LivePred::EqText { himo_id, text } => (vec![0, himo_id as u64], Leaf::Hole(himo_id, HoleVal::Text(text))),
        // 範囲の穴。 2 本目以降は canonical が値を固定した条件に戻す
        LivePred::Range { himo_id, lo, hi } => (vec![1, himo_id as u64], Leaf::Hole(himo_id, HoleVal::Range(lo, hi))),
        // 値の穴の選択肢 (`Eq` と同じ形 = `city = A` と `city IN (A, B)` は同じ family)
        LivePred::In { himo_id, mut values } => {
            values.sort_unstable();
            values.dedup();
            (vec![0, himo_id as u64], Leaf::Hole(himo_id, HoleVal::Ids(values)))
        }
        LivePred::Present { himo_id } => (vec![3, himo_id as u64], Leaf::Fixed(Pred::Present(himo_id))),
        // 否定は値を固定した条件 (値ごとに別の family)。 形の符号に中身の値まで入れる
        // dnf が `CountAtLeast` に揃えるが、 registry へ直に渡された条件 (dnf を通らない) も同じに
        p @ (LivePred::Exists { .. } | LivePred::ExistsEq { .. } | LivePred::CountAtLeast { .. } | LivePred::SumAtLeast { .. }) => {
            let (t, p) = exists_of(p);
            (t, Leaf::Fixed(p))
        }
        LivePred::Not(inner) => {
            let (tail, p) = match *inner {
                p @ (LivePred::Exists { .. } | LivePred::ExistsEq { .. } | LivePred::CountAtLeast { .. } | LivePred::SumAtLeast { .. }) => {
                    exists_of(p)
                }
                LivePred::Eq { himo_id, value } => (vec![0, himo_id as u64, value], Pred::In(himo_id, vec![value])),
                LivePred::In { himo_id, mut values } => {
                    values.sort_unstable();
                    values.dedup();
                    let mut t = vec![0, himo_id as u64];
                    t.extend_from_slice(&values);
                    (t, Pred::In(himo_id, values))
                }
                LivePred::EqText { himo_id, text } => {
                    let mut t = vec![1, himo_id as u64, text.len() as u64];
                    t.extend(text.bytes().map(u64::from));
                    (t, Pred::Text(himo_id, text, std::sync::atomic::AtomicU64::new(0)))
                }
                LivePred::Range { himo_id, lo, hi } => (vec![2, himo_id as u64, lo, hi], Pred::Range(himo_id, lo, hi)),
                LivePred::Present { himo_id } => (vec![3, himo_id as u64], Pred::Present(himo_id)),
                other => unreachable!("dnf が単一紐の否定だけを通す: {other:?}"),
            };
            let mut t = vec![8, tail.len() as u64];
            t.extend(tail);
            (t, Leaf::Fixed(Pred::Not(Box::new(p))))
        }
        LivePred::Or(_) => unreachable!("Or は dnf で枝に展開してから flatten する"),
    };
    let mut sig = Vec::with_capacity(1 + path.len() + tail.len());
    sig.push(path.len() as u64);
    sig.extend(path.iter().map(|&h| h as u64));
    sig.extend(tail);
    out.push(Flat { path: path.clone(), sig, leaf });
}

/// `Exists` の形の符号と条件 (中身の条件と `min` まで符号に入れる = 違えば別の family)。 `mine` = 値で結ぶ時の
/// 自分の列 (None = `via` で指されている)。
fn exists_leaf(via: u16, mine: Option<u16>, th: Threshold, preds: Vec<LivePred>) -> (Vec<u64>, Pred) {
    let text = format!("{preds:?}");
    let mut t = vec![9, via as u64, mine.map_or(0, |m| m as u64 + 1)];
    t.extend(th.sig());
    t.push(text.len() as u64);
    t.extend(text.bytes().map(u64::from));
    (t, Pred::Exists { via, mine, th, preds, idx: usize::MAX })
}

/// 存在 / 件数 / 和の条件の形の符号と条件 (dnf を通らない条件も同じに扱う)。
fn exists_of(p: LivePred) -> (Vec<u64>, Pred) {
    match p {
        LivePred::Exists { via, preds } => exists_leaf(via, None, Threshold::Count(1), preds),
        LivePred::ExistsEq { mine, theirs, preds } => exists_leaf(theirs, Some(mine), Threshold::Count(1), preds),
        LivePred::CountAtLeast { via, mine, min, preds } => exists_leaf(via, mine, Threshold::Count(min), preds),
        LivePred::SumAtLeast { via, mine, sum_himo, min, signed, preds } => {
            exists_leaf(via, mine, Threshold::Sum { himo: sum_himo, min, signed }, preds)
        }
        other => unreachable!("存在の条件でない: {other:?}"),
    }
}

/// 条件の中の `Exists` に添字を振り、 (via, mine, 閾値, 中身) を添字の順に返す。
fn number_exists(flats: &mut [Flat]) -> Vec<(u16, Option<u16>, Threshold, Vec<LivePred>)> {
    fn visit(p: &mut Pred, out: &mut Vec<(u16, Option<u16>, Threshold, Vec<LivePred>)>) {
        match p {
            Pred::Not(q) => visit(q, out),
            Pred::Exists { via, mine, th, preds, idx } => {
                *idx = out.len();
                out.push((*via, *mine, *th, preds.clone()));
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    for f in flats {
        if let Leaf::Fixed(p) = &mut f.leaf {
            visit(p, &mut out);
        }
    }
    out
}

/// 条件を正規形 (道と条件の辞書順) に並べ、 形の符号と穴の値の並び (= member の鍵) を返す。
/// 同じ条件の集合なら書き順によらず同じ形・同じ鍵になる。
///
/// `Range` を穴にするのは正規形で最初の 1 本だけ (範囲の穴が 2 本あると、 member の範囲が
/// 多次元の箱になり、 根での振り分けが 1 次元の区間の索引で済まなくなる)。 残りは値を固定した
/// 条件 = 範囲が違えば別の family。
///
/// `carry` (集計の group の列 / 上位 k 件の並びの列: ref の道 + 紐 + `HoleVal::Group` か
/// `HoleVal::Order`) があれば、 その列を値を運ぶ穴にする (範囲の穴は作らない — 根まで運ぶ値は 1 つ)。
fn canonical(preds: Vec<LivePred>, carry: Option<(Vec<u16>, u16, HoleVal)>) -> (Vec<u64>, Vec<Flat>, Vec<HoleVal>) {
    let mut flats = Vec::new();
    for p in preds {
        flatten(p, &mut Vec::new(), &mut flats);
    }
    let grouped = carry.is_some();
    if let Some((path, h, hv)) = carry {
        let mut sig = vec![path.len() as u64];
        sig.extend(path.iter().map(|&x| x as u64));
        match hv {
            HoleVal::Order(desc) => sig.extend([7, h as u64, desc as u64]),
            HoleVal::Group(sum) => sig.extend([6, h as u64, sum as u64]),
            _ => sig.extend([6, h as u64]),
        }
        flats.push(Flat { path, sig, leaf: Leaf::Hole(h, hv) });
    }
    let order = |a: &Flat, b: &Flat| a.sig.cmp(&b.sig).then_with(|| a.hole().cmp(&b.hole()));
    flats.sort_by(order);
    let mut first = !grouped;
    for f in &mut flats {
        if let Leaf::Hole(h, HoleVal::Range(lo, hi)) = f.leaf {
            if !first {
                f.sig.truncate(1 + f.path.len());
                f.sig.extend([5, h as u64, lo, hi]);
                f.leaf = Leaf::Fixed(Pred::Range(h, lo, hi));
            }
            first = false;
        }
    }
    flats.sort_by(order);
    let mut sig = Vec::new();
    for f in &flats {
        sig.push(f.sig.len() as u64);
        sig.extend_from_slice(&f.sig);
    }
    let key = flats.iter().filter_map(|f| f.hole().cloned()).collect();
    (sig, flats, key)
}

/// 束ねた形: (形, 条件, 枝ごとの鍵の選択肢)。
type Shape = (Vec<u64>, Vec<Flat>, Vec<Vec<HoleVal>>);

/// 枝 (`Or` 展開済み) を運ぶ穴 `carry` 付きで 1 つの形に束ねる: (形, 条件, 枝ごとの鍵の選択肢)。
/// 形の違う枝があれば Err (集計 / 上位 k 件は鍵を複数持つ 1 つの member にしかできない)。
fn one_shape(
    branches: Vec<Vec<LivePred>>,
    carry: (Vec<u16>, u16, HoleVal),
    what: &str,
) -> Result<Shape, String> {
    let mut shape: Option<(Vec<u64>, Vec<Flat>)> = None;
    let mut alts = Vec::new();
    for b in branches {
        let (mut sig, flats, key) = canonical(b, Some(carry.clone()));
        sig.insert(0, 0);
        match &shape {
            Some((s0, _)) if *s0 != sig => return Err(format!("{what}: Or branches must have the same shape")),
            Some(_) => {}
            None => shape = Some((sig, flats)),
        }
        alts.push(key);
    }
    let (sig, flats) = shape.ok_or(format!("{what}: no condition"))?;
    Ok((sig, flats, alts))
}

/// 購読の木の節。 節 0 が根 (`x0`)。
struct Node {
    /// 親の節 (根は `usize::MAX`)。
    parent: usize,
    /// 親の entity からこの節の entity へ張られた ref 紐 (根は未使用)。
    via: u16,
    depth: u32,
    /// この節の entity 自身への値を固定した条件。
    local: Vec<Pred>,
    /// この節の entity の値の穴 (`Eq` / `EqText`): (紐, member の鍵の添字)。
    holes: Vec<(u16, usize)>,
    /// この節の entity の範囲の穴: (紐, member の鍵の添字)。 family に高々 1 個。 節の鍵には
    /// 入れず、 値そのものを記録に持って根まで運ぶ (`Family::range`)。
    range: Option<(u16, usize)>,
    children: Vec<usize>,
    /// この節から下に穴があるか (無ければ鍵は常に id 0)。
    has_holes: bool,
    /// 節の鍵の長さ = 穴の数 + 穴を持つ子の数。
    key_len: usize,
}

fn build_tree(flats: Vec<Flat>) -> Vec<Node> {
    let node = |parent, via, depth| Node {
        parent,
        via,
        depth,
        local: Vec::new(),
        holes: Vec::new(),
        range: None,
        children: Vec::new(),
        has_holes: false,
        key_len: 0,
    };
    let mut nodes = vec![node(usize::MAX, 0, 0)];
    let mut slot = 0;
    for f in flats {
        let mut cur = 0;
        for &seg in &f.path {
            cur = match nodes[cur].children.iter().copied().find(|&c| nodes[c].via == seg) {
                Some(c) => c,
                None => {
                    let depth = nodes[cur].depth + 1;
                    nodes.push(node(cur, seg, depth));
                    let id = nodes.len() - 1;
                    nodes[cur].children.push(id);
                    id
                }
            };
        }
        match f.leaf {
            Leaf::Hole(h, HoleVal::Range(..) | HoleVal::Group(_) | HoleVal::Order(_)) => {
                nodes[cur].range = Some((h, slot));
                slot += 1;
            }
            Leaf::Hole(h, _) => {
                nodes[cur].holes.push((h, slot));
                slot += 1;
            }
            Leaf::Fixed(p) => nodes[cur].local.push(p),
        }
    }
    // 子は親より後に作られる = 添字の逆順が深い順
    for n in (0..nodes.len()).rev() {
        let keyed = nodes[n].children.iter().filter(|&&c| nodes[c].has_holes).count();
        nodes[n].has_holes = !nodes[n].holes.is_empty() || keyed > 0;
        nodes[n].key_len = nodes[n].holes.len() + keyed;
    }
    nodes
}

// ─────────────────────────── family ───────────────────────────

/// 書き込み側の印の置き場の数。 書き手の thread ごとに 1 つを使う (書き手が多い時に 1 個の
/// lock を取り合わない)。
const SHARDS: usize = 16;

/// この thread が印を置く shard。
#[inline]
fn shard_index() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static IDX: usize = NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS;
    }
    IDX.with(|i| *i)
}

/// shard 1 個 (隣の shard と cache line を共有しない)。
#[repr(align(128))]
struct Shard(Mutex<Pending>);

/// 書き込み側が付ける印。
struct Pending {
    /// 節ごと: 条件の紐が書かれた entity。
    nodes: Vec<PendingMarks>,
    /// 解放された entity (slot 再利用で別 entity になりうる)。
    freed: PendingMarks,
    /// #731: 見直しの節を持つ family (`notice`) だけ: 解放された場所と、 消えた行の世代 (世代を持つ DB の時)。 `touched` にアプリが
    /// 持つ eid (消えた行の世代) を出すため (`Member::touched_first`)。
    freed_gens: Vec<(u32, u32)>,
}

/// 節の答え: (鍵 id, 範囲の穴の値)。 値は根と範囲の穴の節を結ぶ道の上の節だけが持つ (他は 0)。
type Ans = (u32, u64);

/// 購読 1 本ぶんの報告状態。
struct Member {
    /// engine 内で一意な購読 id ([`LiveQuery::id`])。
    id: u64,
    /// まだ有効化していない鍵の選択肢 (穴の値の並び。 `Or` の同じ形の枝を束ねると複数)。 text が
    /// vocab にまだ無い選択肢は、 現れるまでここに残る。
    alts: Vec<Vec<HoleVal>>,
    /// 有効化した鍵の根の鍵 id (昇順)。 根の鍵がどれかに一致すれば集合に居る。
    root_keys: Few<u32>,
    /// 範囲の穴の範囲 (family に範囲の穴がある時。 束ねる枝は範囲が同じもの)。
    range: Option<(u64, u64)>,
    /// 範囲を帯に載せたか。
    range_on: bool,
    /// 有効化した鍵の組 (表から外す時に射影を計算し直す)。
    tuples: Vec<Vec<u64>>,
    /// 最後の poll で呼び手に渡した集合 (= 呼び手が積分済みの集合)。
    reported: Bits,
    /// #731: 渡した eid の世代 (0 は持たない)。
    reported_gen: GenMap,
    /// 今の集合 (最後の settle までの答え = 根の記録から引いた答えと同じ)。 束 × 購読 ([`LiveQuery::members_in`]) に初めて使った時に
    /// 根の記録から作り、 以後は根の記録が動いて出入りした時と初回の報告の時に立て直す ([`Settled::apply_root_cached`])。 使わない
    /// 購読と、 集計・鍵付き・上位 k の member は持たない (`None`)。
    now: Option<Bits>,
    /// 最後の poll 以降に一度でも集合を出た eid。 報告済みかつ今も集合に居ても、 これが
    /// 立っていれば 「出て入り直した」 として removed + added の両方を出す。
    left: Marks,
    /// 最後の poll 以降に集合への出入りがありえた eid。
    changed: Marks,
    /// family の `ready` に載っているか。
    queued: bool,
    /// `Or` の購読の枝なら、 その購読と枝の番号 (差分は呼び手でなくこちらに積む)。
    union: Option<(std::sync::Weak<Union>, usize)>,
    /// 集計の購読 ([`LiveCounts`]) なら group の報告状態 (entity の出入りは積まない)。
    grp: Option<GroupState>,
    /// 鍵付きの購読 ([`LiveKeyed`]) なら報告済みの鍵。 出入りと鍵の変化は `changed` / `left` に積む。
    keyed: Option<KeyedState>,
    /// 上位 k 件の購読なら k と境界。
    topk: Option<TopK>,
    /// 上位 k 件の並びが降順か。
    order_desc: bool,
    /// 入っている [`LiveGroup`] の id (0 = どこにも入っていない)。 group の poll はこの値が同じ member
    /// だけを取り出し、 他は ready に残す (他の部品が持つ購読の差分を横取りしない)。
    group: u64,
    /// #381: 鍵の text を解決した時に押さえた辞書の番号 (購読を外す時に返す)。
    pins: Vec<u32>,
    /// 見直しの節を持つ family の member ([`TouchedLiveQuery`]) なら、 最後の poll 以降に根の紐が書かれた根の entity。
    touched: Option<Marks>,
    /// #731: 見直しの節を持つ member の、 最後の poll 以降に消えた行の場所 → その中でいちばん古い行の世代。 poll の `touched` に、
    /// アプリが持つ eid (消えた行の世代) から今の住人までを出す (場所を使い回した後に poll しても)。
    touched_first: GenMap,
    /// 渡した差分の記録 (版付き。 [`LiveQuery::poll_since`])。 `drain` のたびに積む (on の時だけ)。
    log: DeltaLog<LiveDelta>,
}

/// 上位 k 件の購読の境界。 鍵の順序 (`RootKey::order`、 (並びの値, eid) の昇順。 降順の購読は
/// 値を反転して持つ) の先頭 k 個が集合。 `th` = k 番目の要素 (要素が k 個未満なら None = 全部)。
#[derive(Clone, Copy)]
struct TopK {
    k: usize,
    th: Option<(u64, u32)>,
}

impl TopK {
    #[inline]
    fn holds(&self, x: (u64, u32)) -> bool {
        self.th.is_none_or(|th| x <= th)
    }
}

/// group 1 つの集計: 根の数と、 合計する列の値の和 (値の無い根は足さない = SQL の SUM)。
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct Agg {
    pub count: u64,
    /// 合計 (64 bit の値を足しても溢れないよう u128)。
    pub sum: u128,
    /// 合計の列に値のある根の数 (`sum` に足した数)。 値を符号化して載せる列 (schema の BigInt) が
    /// 合計を元の値に戻すのに使う。
    pub summed: u64,
}

impl Agg {
    /// 根 1 つ。 `stored` = 合計する列の値 + 1 (0 = 値が無い)。
    #[inline]
    fn one(stored: u64) -> Agg {
        match stored {
            0 => Agg { count: 1, sum: 0, summed: 0 },
            s => Agg { count: 1, sum: (s - 1) as u128, summed: 1 },
        }
    }

    #[inline]
    fn add(&mut self, o: Agg) {
        self.count = self.count.wrapping_add(o.count);
        self.sum = self.sum.wrapping_add(o.sum);
        self.summed = self.summed.wrapping_add(o.summed);
    }

    #[inline]
    fn sub(&mut self, o: Agg) {
        self.count = self.count.wrapping_sub(o.count);
        self.sum = self.sum.wrapping_sub(o.sum);
        self.summed = self.summed.wrapping_sub(o.summed);
    }
}

/// `HoleVal::Group` の印: 鍵付きの購読 ([`LiveKeyed`]、 合計の列の代わり)。
const KEYED: u32 = u32::MAX;

/// 鍵付きの購読 1 本ぶんの報告状態: 最後に渡した各 entity の鍵 (`v + 1`、 0 = 渡していない)。
#[derive(Default)]
struct KeyedState {
    reported: ValWords,
    /// #731: 渡した eid の世代 (0 は持たない)。
    reported_gen: GenMap,
}

/// 集計の購読 1 本ぶんの報告状態。 件数そのものは根の鍵が持ち (同じ鍵の購読で共有)、 ここは
/// 「どの group の件数が動いたか」 と 「最後に渡した件数」 だけ。
#[derive(Default)]
struct GroupState {
    changed: Marks<u64>,
    reported: std::collections::BTreeMap<u64, Agg>,
    /// 渡した差分の記録 (動いた group の値、 版付き。 [`LiveCounts::poll_since`])。
    log: DeltaLog<Vec<u64>>,
}

impl GroupState {
    /// 動いた group の今の集計 (最後に渡したものと違うものだけ、 値の昇順。 件数 0 = group が消えた)。
    /// 渡した差分は記録にも残す (`log` が on の時)。
    fn drain(&mut self, groups: &std::collections::BTreeMap<u64, Agg>) -> Vec<(u64, Agg)> {
        let mut out = Vec::new();
        for v in self.changed.take() {
            let now = groups.get(&v).copied().unwrap_or_default();
            let was = self.reported.get(&v).copied().unwrap_or_default();
            if now != was {
                out.push((v, now));
                if now.count == 0 {
                    self.reported.remove(&v);
                } else {
                    self.reported.insert(v, now);
                }
            }
        }
        self.log.record_groups(&out);
        out
    }
}

impl Member {
    /// 根の答えが `rec` の entity がこの member の集合に居るか。
    #[inline]
    fn has(&self, e: u32, rec: Option<Ans>) -> bool {
        Member::probe(&self.root_keys, self.range, self.topk.map(|t| (t, self.order_desc)))(e, rec)
    }

    /// `eid` の出入りを記録し、 changed が空でなくなったら family の `ready` に載せる。
    #[inline]
    fn note(&mut self, slot: usize, ready: &mut Vec<usize>, eid: u32, left: bool) {
        if left {
            self.left.add(eid);
        }
        self.changed.add(eid);
        if !self.queued {
            self.queued = true;
            ready.push(slot);
        }
    }

    /// 今の集合の bit を `on` にする (持つ member だけ)。
    #[inline]
    fn set_now(&mut self, eid: u32, on: bool) {
        if let Some(b) = self.now.as_mut() {
            b.put(eid, on);
        }
    }

    /// changed を消費して差分を返し、 報告済みの集合を進める。 `root` = 根の答え。 渡した差分は記録にも残す (`log` が on の時)。
    fn drain(&mut self, root: impl Fn(u32) -> Option<Ans>, peer: Exit<'_>) -> LiveDelta {
        self.queued = false;
        let probe = Member::probe(&self.root_keys, self.range, self.topk.map(|t| (t, self.order_desc)));
        let d = drain_marks(&mut self.changed, &mut self.left, &mut self.reported, &mut self.reported_gen, |e| probe(e, root(e)), peer);
        self.log.record_delta(&d);
        d
    }

    /// 鍵付きの購読: changed を消費して `(eid, 鍵)` の差分を返す。 `root` = 根の答え (値 = 鍵)。 `left` に居る eid
    /// は、 報告済みで今も居ても 「出て入り直した」 (鍵が同じでも removed + added)。
    fn drain_keyed(&mut self, root: impl Fn(u32) -> Option<Ans>, peer: Exit<'_>) -> KeyedDelta {
        self.queued = false;
        let mut delta = KeyedDelta::default();
        let probe = Member::probe(&self.root_keys, self.range, None);
        let Some(ks) = self.keyed.as_mut() else { return delta };
        let left_set = self.left.sorted();
        let mut li = 0;
        for &eid in self.changed.sorted() {
            let a = root(eid);
            let now = a.filter(|_| probe(eid, a)).map(|a| a.1);
            let was = ks.reported.get(eid).checked_sub(1);
            while li < left_set.len() && left_set[li] < eid {
                li += 1;
            }
            // #731: 渡した世代と今の世代 (場所を使い回していれば違う = 出て入り直した)
            let g_was = if was.is_some() { ks.reported_gen.get(&eid).copied().unwrap_or(0) } else { 0 };
            let g_now = if now.is_some() { peer.gen_now(eid) } else { 0 };
            let left = left_set.get(li) == Some(&eid) || (was.is_some() && now.is_some() && g_was != g_now);
            if was == now && !left {
                continue;
            }
            let (old, new) = (peer.eid_at(eid, g_was), peer.eid_at(eid, g_now));
            if let Some(w) = was {
                delta.removed.push((old, w));
            }
            if let Some(n) = now {
                delta.added.push((new, n));
            }
            if left && was.is_some() && now.is_some() {
                delta.reentered.push(new);
            }
            ks.reported.put(eid, now.map_or(0, |n| n + 1));
            if g_now != 0 {
                ks.reported_gen.insert(eid, g_now);
            } else if g_was != 0 {
                ks.reported_gen.remove(&eid);
            }
        }
        self.left.clear();
        self.changed.clear();
        // #731: 差分は eid の昇順 (世代の付いた eid の順は場所の順と違いうる)
        if peer.reorders() {
            delta.added.sort_unstable_by_key(|x| x.0);
            delta.removed.sort_unstable_by_key(|x| x.0);
            delta.reentered.sort_unstable();
        }
        delta
    }

    /// `has` の、 member 全体を借用しない版。
    fn probe(keys: &[u32], range: Option<(u64, u64)>, topk: Option<(TopK, bool)>) -> impl Fn(u32, Option<Ans>) -> bool + '_ {
        move |e, rec| match rec {
            Some((id, v)) => {
                (if keys.len() == 1 { keys[0] == id } else { keys.binary_search(&id).is_ok() })
                    && range.is_none_or(|(lo, hi)| lo <= v && v <= hi)
                    && topk.is_none_or(|(t, desc)| t.holds((order_val(v, desc), e)))
            }
            None => false,
        }
    }
}

/// 並びの値を鍵の順序に載せる形に (降順は反転して昇順で持つ)。
#[inline]
fn order_val(v: u64, desc: bool) -> u64 {
    if desc { u64::MAX - v } else { v }
}

/// #731: 差分・集合の出口。 `Raw` = 中で使う形 (場所のまま。 `Or` の購読の枝の差分)、 `App` = アプリに渡す形 (peer と世代を付ける)。
#[derive(Clone, Copy)]
pub(crate) enum Exit<'a> {
    Raw,
    App { peer: u32, gens: &'a crate::generation::Generations },
}

/// 場所ごとの、 最後に渡した eid の世代 (0 は持たない)。 removed にはアプリに渡した eid を出す (場所を使い回した後に poll しても)。
pub(crate) type GenMap = std::collections::BTreeMap<u32, u32>;

impl Exit<'_> {
    /// 世代の付いた eid を出しうる (出口で並べ直す) か。
    #[inline]
    fn reorders(self) -> bool {
        matches!(self, Exit::App { gens, .. } if gens.active())
    }

    /// 場所の今の住人の eid。
    #[inline]
    pub(crate) fn eid(self, slot: u32) -> EntityId {
        match self {
            Exit::Raw => slot as EntityId,
            Exit::App { peer, gens } => enchudb_oplog::make_eid(peer, gens.local(slot)),
        }
    }

    /// 場所の並びの今の住人の eid (#899: 並べて写す時は page の印を 256 個ずつ見る `GenReader::eids`。 1 個ずつの [`eid`](Self::eid)
    /// は使い回しの無い所でも場所ごとに印を読む)。
    pub(crate) fn eids(self, slots: &[u32]) -> Vec<EntityId> {
        match self {
            Exit::Raw => slots.iter().map(|&s| s as EntityId).collect(),
            Exit::App { peer, gens } => gens.reader().eids(peer, slots),
        }
    }

    /// 場所の今の世代 (`Raw` は 0)。
    #[inline]
    fn gen_now(self, slot: u32) -> u32 {
        match self {
            Exit::Raw => 0,
            Exit::App { gens, .. } => gens.get(slot),
        }
    }

    /// 場所の (今の世代, 「死んでいる」 印) を 2 B の 1 回の読みで (`Raw` は (0, false))。
    #[inline]
    fn state_now(self, slot: u32) -> (u32, bool) {
        match self {
            Exit::Raw => (0, false),
            Exit::App { gens, .. } => gens.state(slot),
        }
    }

    /// local (世代 | 場所) の eid (照合しない)。
    #[inline]
    pub(crate) fn eid_of_local(self, local: u32) -> EntityId {
        match self {
            Exit::Raw => local as EntityId,
            Exit::App { peer, .. } => enchudb_oplog::make_eid(peer, local),
        }
    }

    /// 世代 `g` の、 場所 `slot` の eid。
    #[inline]
    fn eid_at(self, slot: u32, g: u32) -> EntityId {
        match self {
            Exit::Raw => slot as EntityId,
            Exit::App { peer, gens } => match gens.bits() {
                0 | 32.. => enchudb_oplog::make_eid(peer, slot),
                b => enchudb_oplog::make_eid(peer, (g << b) | slot),
            },
        }
    }

    /// eid → (場所, 世代) (照合しない)。
    #[inline]
    pub(crate) fn split(self, eid: EntityId) -> (u32, u32) {
        match self {
            Exit::Raw => (enchudb_oplog::eid_local(eid), 0),
            Exit::App { gens, .. } => gens.split(enchudb_oplog::eid_local(eid)),
        }
    }

    /// 最後の poll で渡した集合 (`reported` と渡した世代 `rg`) に `eid` が居るか。
    #[inline]
    fn reported(self, reported: &Bits, rg: &GenMap, eid: EntityId) -> bool {
        let (slot, g) = self.split(eid);
        reported.get(slot) && rg.get(&slot).copied().unwrap_or(0) == g
    }

    /// アプリの eid → 場所 (世代が違えば None = 消えた行)。 `Raw` は local をそのまま。
    #[inline]
    pub(crate) fn slot(self, eid: EntityId) -> Option<u32> {
        match self {
            Exit::Raw => Some(enchudb_oplog::eid_local(eid)),
            Exit::App { gens, .. } => {
                let (slot, g) = gens.split(enchudb_oplog::eid_local(eid));
                (!gens.active() || gens.get(slot) == g).then_some(slot)
            }
        }
    }
}

/// changed を消費して差分を返し、 報告済みの集合を進める (member と `Or` の購読で共通)。
/// `now(e)` = 今集合に居るか。 `left` に居る eid は、 報告済みで今も居ても 「出て入り直した」。
fn drain_marks(
    changed: &mut Marks,
    left: &mut Marks,
    reported: &mut Bits,
    reported_gen: &mut GenMap,
    now: impl Fn(u32) -> bool,
    peer: Exit<'_>,
) -> LiveDelta {
    let mut delta = LiveDelta::default();
    if changed.is_empty() {
        return delta;
    }
    // changed も left も昇順なので、 left は突き合わせで引く
    let left_set = left.sorted();
    let mut li = 0;
    for &eid in changed.sorted() {
        let now = now(eid);
        let was = reported.get(eid);
        while li < left_set.len() && left_set[li] < eid {
            li += 1;
        }
        // #731: 渡した世代と今の世代 (場所を使い回していれば違う = 出て入り直した)
        let g_was = if was { reported_gen.get(&eid).copied().unwrap_or(0) } else { 0 };
        let g_now = if now { peer.gen_now(eid) } else { 0 };
        let left = left_set.get(li) == Some(&eid) || (was && now && g_was != g_now);
        let (old, new) = (peer.eid_at(eid, g_was), peer.eid_at(eid, g_now));
        match (was, now) {
            (false, true) => delta.added.push(new),
            (true, false) => delta.removed.push(old),
            (true, true) if left => {
                delta.removed.push(old);
                delta.added.push(new);
            }
            _ => {}
        }
        reported.put(eid, now);
        if g_now != 0 {
            reported_gen.insert(eid, g_now);
        } else if g_was != 0 {
            reported_gen.remove(&eid);
        }
    }
    left.clear();
    changed.clear();
    // #731: 差分は eid の昇順 (世代の付いた eid の順は場所の順と違いうる)
    if peer.reorders() {
        delta.added.sort_unstable();
        delta.removed.sort_unstable();
    }
    delta
}

/// 節 `n` の記録 (`None` = 不明)。 範囲の値は `vals` に `v + 1` で持つ (0 = なし)。
#[inline]
fn rec_at(recs: &[KeyStore], vals: &[ValWords], n: usize, e: u32) -> Option<Option<Ans>> {
    match recs[n].get(e) {
        Rec::Unknown => None,
        Rec::Known(k) => Some(k.map(|id| (id, vals[n].get(e).saturating_sub(1)))),
    }
}

/// 根の答え。
#[inline]
fn root_at(recs: &[KeyStore], vals: &[ValWords], e: u32) -> Option<Ans> {
    recs[0].key(e).map(|id| (id, vals[0].get(e).saturating_sub(1)))
}

/// settle の根の評価を置く数 (`Settled::nows` の大きさの上限)。 この数ずつ評価してから当てる。
const SETTLE_CHUNK: usize = 1024;

/// poll 側だけが触る状態 (評価 lock の下)。
struct Settled {
    /// 節ごとの記録 (添字 0 = 根の現在の鍵)。
    recs: Vec<KeyStore>,
    /// 根でない節ごと: 評価でこの entity の部分条件を真と読んだことがある。 根の評価は子の記録が無いと子を Column から
    /// 評価し直すだけで記録しないので、 記録が不明でも、 答えに入っている根がこの entity の真に頼っていることがある。
    /// 真と読んだ時 (評価で子を Column から読んだ時と、 settle で節の entity を評価した時) に立て、 偽になって親を引き直した
    /// 時に下ろす。 記録が不明で今が偽の entity は、 これが立っていなければ親を引かない (登録の後に初めて書かれた会社の、
    /// 答えの変わらない書き換えで、 配下の社員を全員評価し直していた)。 評価は `&Settled` から呼ぶので RefCell
    seen_true: std::cell::RefCell<Vec<Bits>>,
    /// 節ごとの範囲の穴の値 (範囲の穴から根への道の上の節だけ使う)。
    vals: Vec<ValWords>,
    /// 範囲の穴の値の帯。
    slabs: Slabs,
    /// 今までに有効にした member の範囲を全部含む範囲 (やめた member の分も、 #1147)。 やめた member の範囲に居た根の記録は真のまま残る
    /// ので、 子の答えが変わった時に見直す根は、 今の member の範囲でなくこの範囲から引く。
    hull: Option<(u64, u64)>,
    /// 節ごとの鍵の表。
    tables: Vec<KeyTable>,
    /// 今表に載っている根の鍵 (id 昇順)。 id は使い回さないので、 id 添字の配列にすると購読の
    /// 張り替えのたびに伸び続ける — 生きている鍵だけを並べて二分探索で引く。 根の記録に外れた鍵の
    /// id が残っていても、 ここに無ければ無視する。
    keys: Vec<RootKey>,
    /// `keys` の id だけを同じ順に並べたもの。 id から添字を引く二分探索はこちらを引く (`RootKey` は大きいので、
    /// 鍵が 1 万あると `keys` の上の二分探索は段ごとに別の cache line を読む)。 `keys` と一緒に足し / 外す
    key_ids: Vec<u32>,
    members: Vec<Option<Member>>,
    /// 未有効化の member (登録直後 / text が vocab にまだ無い)。
    dormant: Vec<usize>,
    /// changed が空でない (かもしれない) member。 `LiveRegistry::poll_group` はここだけを見る。
    ready: Vec<usize>,
    /// 集計の部分和 (`Family::partial`): 1 段目の先の entity → その entity を指して数えられている根。
    partial: std::collections::BTreeMap<u32, Partial>,
    /// 既にある鍵に加わって、 初回の報告を次の settle で積む member (`Family::activate_tuple`)。
    fresh: Vec<usize>,
    /// 次の settle は答えが変わらなくても展開する (`fresh` の初回の報告のため)。
    force: bool,
    /// settle の根の loop の、 評価した答えの置き場 (poll のたびに確保し直さない。 1 件ずつ poll すると確保と解放が効く)。
    /// [`SETTLE_CHUNK`] 人ずつ使うので、 それより大きくならない。
    nows: Vec<(u32, Option<Ans>)>,
    /// 合計する列のある集計の family: 根ごとに、 今数えている合計の値 + 1 (0 = 値が無い、 `Family::sum`)。
    summand: ValWords,
    /// `Exists` ごと: 指している entity (中身を満たすもの) が 1 つ以上ある entity。 `Family::exists` の
    /// 集計の購読の差分で動かす。
    exists: Vec<ExSet>,
    /// 上位 k 件で並びの列が根でない family (`Family::order_part`): 根の記録は (鍵, 1 段目の先) で、
    /// 並びの値は `opart` から引く。
    order_view: Option<()>,
    /// 1 段目の先 → (今の並びの値, その先の根が居る鍵)。
    opart: std::collections::BTreeMap<u32, OrderPart>,
}

/// 上位 k 件の塊 (1 段目の先 = 会社) の値と、 塊のある鍵。
struct OrderPart {
    v: u64,
    keys: Vec<u32>,
}

/// member の条件に当てる根の答え (鍵, 範囲 / 並びの値)。 並びの列が根でない上位 k 件では記録の
/// 1 段目の先を今の並びの値に引き直す。
#[inline]
fn view_at(recs: &[KeyStore], vals: &[ValWords], opart: &std::collections::BTreeMap<u32, OrderPart>, ov: Option<()>, e: u32) -> Option<Ans> {
    let a = root_at(recs, vals, e)?;
    match ov {
        // この形では記録の値は 1 段目の先の entity (u32)
        Some(()) => Some((a.0, opart.get(&(a.1 as u32)).map_or(0, |p| p.v))),
        None => Some(a),
    }
}

/// 集計で 1 段目の先の entity `t` (会社) を指している根の部分和。
struct Partial {
    /// `t` の根を今数えている group の値。
    g: u64,
    /// 根の鍵 id → その鍵で `t` を指して数えている根の集計。
    n: Vec<(u32, Agg)>,
}

/// 根の答えの当て方。
#[derive(Clone, Copy, PartialEq, Eq)]
enum RootMode {
    /// 根の鍵が一致すれば member の集合に居る。
    Plain,
    /// 範囲の穴: 鍵が一致し、 値が member の範囲に入れば居る。
    Ranged,
    /// 集計: 鍵ごと・値 (group) ごとの件数を数える。
    Grouped,
    /// 鍵付きの購読: 値 (鍵) の変化を entity の印にするだけ (group ごとの件数は読む人が居ないので数えない)。
    Keyed,
    /// 上位 k 件: 鍵ごとに (値, eid) の順序を持ち、 member ごとの k 番目を動かす (`true` = 降順)。
    Ordered(bool),
}

/// 鍵 id → `Settled::keys` の添字の直近 2 件 (`apply_root_cached`)。 `keys` が変わる
/// (install / uninstall) をまたいで使わないこと。
#[derive(Default)]
struct KeyCache {
    slots: [Option<(u32, Option<usize>)>; 2],
    /// 次に上書きする slot。
    next: usize,
}

impl KeyCache {
    #[inline]
    fn find(&mut self, key_ids: &[u32], id: u32) -> Option<usize> {
        if let Some((_, i)) = self.slots.iter().flatten().find(|(k, _)| *k == id) {
            return *i;
        }
        let i = key_ids.binary_search(&id).ok();
        self.slots[self.next] = Some((id, i));
        self.next ^= 1;
        i
    }
}

/// 根の鍵 1 つ: その鍵の member と、 現在その鍵の根の数。
struct RootKey {
    id: u32,
    members: Few<usize>,
    count: usize,
    /// 範囲の穴のある family: member の範囲の索引 (member が変わったら None に戻して作り直す)。
    ivs: Option<Ivs>,
    /// 範囲の穴のある family: 帯 (`Slabs`) ごとに、 その帯を範囲に含む member (`members` の添字) の bit。 member が 64 以下の鍵
    /// だけ ([`RootKey::ensure_bands`])。 member が変わった時と帯が変わった時に None に戻して作り直す。
    bands: Option<Vec<u64>>,
    /// 集計の family: group の値 → その値の根の集計 (根の数 0 の group は載せない)。
    groups: std::collections::BTreeMap<u64, Agg>,
    /// 上位 k 件の family: この鍵の根を (並びの値 (降順は反転), eid) の昇順で。
    order: OrderIndex,
}

/// 上位 k 件の順序 ((並びの値, eid) の昇順)。
enum OrderIndex {
    /// 根ごとに値を持つ。
    Flat(FlatSet),
    /// 並びの列が ref の先の時: 1 段目の先 (会社) を値の順に並べ、 会社ごとに根を eid の昇順で持つ。
    /// 全体の順序は (会社の値, 根の eid) = `Flat` と同じ。 会社の値が変わっても会社 1 つを付け替える
    /// だけで、 配下の根を 1 件ずつ動かさない (`RootKey::move_block`)。
    Blocks(Blocks),
}

/// `(並びの値, eid)` の昇順の集合。 値が基準 (`base`) から 2^32 未満の間は `(値 - base) << 32 | eid` の
/// u64 1 つ (8 B) で持ち、 外れる値が来たら組 (16 B) に作り直す (u32 の列の索引を u64 化前の大きさに保つ)。
/// 基準は最初の値で決める: 昇順の u32 の値は 0、 降順 (`u64::MAX - v`) の u32 の値は `u64::MAX - u32::MAX`。
enum FlatSet {
    Narrow { base: u64, set: std::collections::BTreeSet<u64> },
    Wide(std::collections::BTreeSet<(u64, u32)>),
}

const NARROW_HI: u64 = u64::MAX - u32::MAX as u64;

impl FlatSet {
    fn new() -> Self {
        FlatSet::Narrow { base: 0, set: std::collections::BTreeSet::new() }
    }

    /// 詰めた形 (`base` の窓に入らなければ None)。
    #[inline]
    fn pack(base: u64, x: (u64, u32)) -> Option<u64> {
        let d = x.0.checked_sub(base)?;
        (d <= u32::MAX as u64).then_some((d << 32) | x.1 as u64)
    }

    #[inline]
    fn unpack(base: u64, k: u64) -> (u64, u32) {
        (base + (k >> 32), k as u32)
    }

    fn insert(&mut self, x: (u64, u32)) {
        if let FlatSet::Narrow { base, set } = self {
            if set.is_empty() {
                *base = if x.0 >= NARROW_HI { NARROW_HI } else { 0 };
            }
            if let Some(k) = Self::pack(*base, x) {
                set.insert(k);
                return;
            }
            let b = *base;
            *self = FlatSet::Wide(set.iter().map(|&k| Self::unpack(b, k)).collect());
        }
        let FlatSet::Wide(w) = self else { unreachable!("widened above") };
        w.insert(x);
    }

    fn remove(&mut self, x: (u64, u32)) -> bool {
        match self {
            FlatSet::Narrow { base, set } => Self::pack(*base, x).is_some_and(|k| set.remove(&k)),
            FlatSet::Wide(w) => w.remove(&x),
        }
    }

    fn len(&self) -> usize {
        match self {
            FlatSet::Narrow { set, .. } => set.len(),
            FlatSet::Wide(w) => w.len(),
        }
    }

    fn first(&self) -> Option<(u64, u32)> {
        match self {
            FlatSet::Narrow { base, set } => set.first().map(|&k| Self::unpack(*base, k)),
            FlatSet::Wide(w) => w.first().copied(),
        }
    }

    fn last(&self) -> Option<(u64, u32)> {
        match self {
            FlatSet::Narrow { base, set } => set.last().map(|&k| Self::unpack(*base, k)),
            FlatSet::Wide(w) => w.last().copied(),
        }
    }

    /// `x` より後の最初の要素 (`x` は集合に無くてよい)。
    fn succ(&self, x: (u64, u32)) -> Option<(u64, u32)> {
        match self {
            FlatSet::Narrow { base, set } => {
                if x.0 < *base {
                    return self.first();
                }
                let k = Self::pack(*base, x)?; // 窓より上 = 後ろに要素は無い
                set.range((std::ops::Bound::Excluded(k), std::ops::Bound::Unbounded)).next().map(|&k| Self::unpack(*base, k))
            }
            FlatSet::Wide(w) => w.range((std::ops::Bound::Excluded(x), std::ops::Bound::Unbounded)).next().copied(),
        }
    }

    /// `x` より前の最後の要素 (`x` は集合に無くてよい)。
    fn pred(&self, x: (u64, u32)) -> Option<(u64, u32)> {
        match self {
            FlatSet::Narrow { base, set } => {
                if x.0 < *base {
                    return None;
                }
                match Self::pack(*base, x) {
                    Some(k) => set.range(..k).next_back().map(|&k| Self::unpack(*base, k)),
                    None => self.last(), // 窓より上 = 全部が前
                }
            }
            FlatSet::Wide(w) => w.range(..x).next_back().copied(),
        }
    }

    fn first_k(&self, k: usize) -> Vec<(u64, u32)> {
        match self {
            FlatSet::Narrow { base, set } => set.iter().take(k).map(|&x| Self::unpack(*base, x)).collect(),
            FlatSet::Wide(w) => w.iter().take(k).copied().collect(),
        }
    }
}

#[derive(Default)]
struct Blocks {
    /// (会社の値, 会社)。 根の居る会社だけ。
    by_val: std::collections::BTreeSet<(u64, u32)>,
    /// 会社 → その会社を指す根 (昇順)。
    rows: std::collections::BTreeMap<u32, Vec<u32>>,
    len: usize,
}

impl Blocks {
    /// 値 `v` の会社の根の列。
    fn at(&self, v: u64) -> impl Iterator<Item = &Vec<u32>> {
        self.by_val.range((v, 0)..=(v, u32::MAX)).filter_map(|(_, t)| self.rows.get(t))
    }

    fn succ(&self, x: (u64, u32)) -> Option<(u64, u32)> {
        let same = self.at(x.0).filter_map(|r| r.get(r.partition_point(|&e| e <= x.1)).copied()).min();
        if let Some(e) = same {
            return Some((x.0, e));
        }
        let v = self.by_val.range((x.0.checked_add(1)?, 0)..).next()?.0;
        self.at(v).filter_map(|r| r.first().copied()).min().map(|e| (v, e))
    }

    fn pred(&self, x: (u64, u32)) -> Option<(u64, u32)> {
        let same = self.at(x.0).filter_map(|r| r.partition_point(|&e| e < x.1).checked_sub(1).map(|i| r[i])).max();
        if let Some(e) = same {
            return Some((x.0, e));
        }
        let v = self.by_val.range(..(x.0, 0)).next_back()?.0;
        self.at(v).filter_map(|r| r.last().copied()).max().map(|e| (v, e))
    }

    fn first(&self) -> Option<(u64, u32)> {
        let v = self.by_val.first()?.0;
        self.at(v).filter_map(|r| r.first().copied()).min().map(|e| (v, e))
    }

    fn last(&self) -> Option<(u64, u32)> {
        let v = self.by_val.last()?.0;
        self.at(v).filter_map(|r| r.last().copied()).max().map(|e| (v, e))
    }
}

impl OrderIndex {
    /// `x` を足す (`t` = 1 段目の先、 `Blocks` の時だけ使う)。
    fn insert(&mut self, x: (u64, u32), t: u32) {
        match self {
            OrderIndex::Flat(s) => s.insert(x),
            OrderIndex::Blocks(b) => {
                b.by_val.insert((x.0, t));
                let r = b.rows.entry(t).or_default();
                if let Err(p) = r.binary_search(&x.1) {
                    r.insert(p, x.1);
                    b.len += 1;
                }
            }
        }
    }

    /// `x` を外す。 あったら true。
    fn remove(&mut self, x: (u64, u32), t: u32) -> bool {
        match self {
            OrderIndex::Flat(s) => s.remove(x),
            OrderIndex::Blocks(b) => {
                let Some(r) = b.rows.get_mut(&t) else { return false };
                let Ok(p) = r.binary_search(&x.1) else { return false };
                r.remove(p);
                b.len -= 1;
                if r.is_empty() {
                    b.rows.remove(&t);
                    b.by_val.remove(&(x.0, t));
                }
                true
            }
        }
    }

    fn len(&self) -> usize {
        match self {
            OrderIndex::Flat(s) => s.len(),
            OrderIndex::Blocks(b) => b.len,
        }
    }

    fn first(&self) -> Option<(u64, u32)> {
        match self {
            OrderIndex::Flat(s) => s.first(),
            OrderIndex::Blocks(b) => b.first(),
        }
    }

    fn last(&self) -> Option<(u64, u32)> {
        match self {
            OrderIndex::Flat(s) => s.last(),
            OrderIndex::Blocks(b) => b.last(),
        }
    }

    /// `x` より後の最初の要素。
    fn succ(&self, x: (u64, u32)) -> Option<(u64, u32)> {
        match self {
            OrderIndex::Flat(s) => s.succ(x),
            OrderIndex::Blocks(b) => b.succ(x),
        }
    }

    /// `x` より前の最後の要素。
    fn pred(&self, x: (u64, u32)) -> Option<(u64, u32)> {
        match self {
            OrderIndex::Flat(s) => s.pred(x),
            OrderIndex::Blocks(b) => b.pred(x),
        }
    }

    /// 先頭 `k` 個。
    fn first_k(&self, k: usize) -> Vec<(u64, u32)> {
        match self {
            OrderIndex::Flat(s) => s.first_k(k),
            OrderIndex::Blocks(b) => {
                let mut out = Vec::with_capacity(k.min(b.len));
                let mut cur = b.first();
                while let Some(x) = cur.filter(|_| out.len() < k) {
                    out.push(x);
                    cur = b.succ(x);
                }
                out
            }
        }
    }
}

impl RootKey {
    fn new(id: u32) -> Self {
        RootKey {
            id,
            members: Few::Zero,
            count: 0,
            ivs: None,
            bands: None,
            groups: std::collections::BTreeMap::new(),
            order: OrderIndex::Flat(FlatSet::new()),
        }
    }

}

/// member から見た順序: member の鍵たちの順序の和 (根の鍵は 1 つなので素な和)。 鍵 1 つならその順序。
enum OrderView<'a> {
    One(&'a OrderIndex),
    Many(Vec<&'a OrderIndex>),
}

impl<'a> OrderView<'a> {
    /// member `m` の順序 (鍵の無い member は空)。
    fn of(keys: &'a [RootKey], m: &Member) -> OrderView<'a> {
        OrderView::of_ids(keys, &m.root_keys)
    }

    /// 鍵 id `ids` の順序の和。
    fn of_ids(keys: &'a [RootKey], ids: &[u32]) -> OrderView<'a> {
        let find = |k: &u32| keys.binary_search_by_key(k, |x| x.id).ok().map(|i| &keys[i].order);
        match ids {
            [k] => match find(k) {
                Some(o) => OrderView::One(o),
                None => OrderView::Many(Vec::new()),
            },
            ks => OrderView::Many(ks.iter().filter_map(find).collect()),
        }
    }

    fn len(&self) -> usize {
        match self {
            OrderView::One(o) => o.len(),
            OrderView::Many(os) => os.iter().map(|o| o.len()).sum(),
        }
    }

    fn first(&self) -> Option<(u64, u32)> {
        match self {
            OrderView::One(o) => o.first(),
            OrderView::Many(os) => os.iter().filter_map(|o| o.first()).min(),
        }
    }

    fn last(&self) -> Option<(u64, u32)> {
        match self {
            OrderView::One(o) => o.last(),
            OrderView::Many(os) => os.iter().filter_map(|o| o.last()).max(),
        }
    }

    fn succ(&self, x: (u64, u32)) -> Option<(u64, u32)> {
        match self {
            OrderView::One(o) => o.succ(x),
            OrderView::Many(os) => os.iter().filter_map(|o| o.succ(x)).min(),
        }
    }

    fn pred(&self, x: (u64, u32)) -> Option<(u64, u32)> {
        match self {
            OrderView::One(o) => o.pred(x),
            OrderView::Many(os) => os.iter().filter_map(|o| o.pred(x)).max(),
        }
    }

    /// 先頭 `k` 個。
    fn first_k(&self, k: usize) -> Vec<(u64, u32)> {
        if let OrderView::One(o) = self {
            return o.first_k(k);
        }
        let mut out = Vec::with_capacity(k.min(self.len()));
        let mut cur = self.first();
        while let Some(x) = cur.filter(|_| out.len() < k) {
            out.push(x);
            cur = self.succ(x);
        }
        out
    }
}

/// 鍵 `i` の順序に `x` を足し、 鍵の各 member の境界を動かして出入りに印を付ける (`t` = 1 段目の先)。
fn order_insert(keys: &mut [RootKey], i: usize, x: (u64, u32), t: u32, members: &mut [Option<Member>], ready: &mut Vec<usize>) {
    keys[i].order.insert(x, t);
    let keys = &*keys;
    for &slot in &keys[i].members {
        let Some(m) = members[slot].as_mut() else { continue };
        let Some(mut tk) = m.topk else { continue };
        let view = OrderView::of(keys, m);
        match tk.th {
            // 入れる前は k 個未満 = x は入る。 k 個になったら境界 = 最後
            None => {
                m.note(slot, ready, x.1, false);
                if view.len() == tk.k {
                    tk.th = view.last();
                }
            }
            // 境界より前に入ったら、 境界の要素が押し出され、 その 1 つ前が新しい境界
            Some(th) if x < th => {
                m.note(slot, ready, x.1, false);
                m.note(slot, ready, th.1, false);
                tk.th = view.pred(th);
            }
            Some(_) => {}
        }
        m.topk = Some(tk);
    }
}

/// 鍵 `i` の順序から `x` を外し、 鍵の各 member の境界を動かして出入りに印を付ける。
fn order_remove(keys: &mut [RootKey], i: usize, x: (u64, u32), t: u32, members: &mut [Option<Member>], ready: &mut Vec<usize>) {
    if !keys[i].order.remove(x, t) {
        return;
    }
    let keys = &*keys;
    for &slot in &keys[i].members {
        let Some(m) = members[slot].as_mut() else { continue };
        let Some(mut tk) = m.topk else { continue };
        match tk.th {
            None => m.note(slot, ready, x.1, false),
            // 境界以前が抜けたら、 境界の次が入って新しい境界 (次が無ければ k 個未満 = 全部)
            Some(th) if x <= th => {
                m.note(slot, ready, x.1, false);
                let next = OrderView::of(keys, m).succ(th);
                if let Some(n) = next {
                    m.note(slot, ready, n.1, false);
                }
                tk.th = next;
            }
            Some(_) => {}
        }
        m.topk = Some(tk);
    }
}

/// 鍵 `i` の会社 `t` (`Blocks`) の値が `v1` → `v2` になった: 会社 1 つを付け替え、 鍵の各 member の
/// 境界を動かす。 触るのは上位 k 件に居た / 入る配下と境界の前後だけ (出力の数 × log)。 上位 k 件から
/// 遠い会社の変化は O(log)。
fn move_block(keys: &mut [RootKey], i: usize, t: u32, v1: u64, v2: u64, members: &mut [Option<Member>], ready: &mut Vec<usize>) {
    let OrderIndex::Blocks(b) = &mut keys[i].order else { return };
    let Some(rows) = b.rows.remove(&t) else { return };
    b.by_val.remove(&(v1, t));
    b.len -= rows.len();
    // 外す: 境界以前に居た c1 人が抜け、 境界が c1 個後ろへ
    let le = |v: u64, th: (u64, u32)| {
        if v < th.0 {
            rows.len()
        } else if v > th.0 {
            0
        } else {
            rows.partition_point(|&e| e <= th.1)
        }
    };
    {
        let keys = &*keys;
        for &slot in &keys[i].members {
            let Some(m) = members[slot].as_mut() else { continue };
            let Some(mut tk) = m.topk else { continue };
            let Some(mut th) = tk.th else { continue }; // k 個未満 = 全部居る、 付け替えても変わらない
            let c1 = le(v1, th);
            if c1 == 0 {
                continue;
            }
            for &e in &rows[..c1] {
                m.note(slot, ready, e, false);
            }
            let view = OrderView::of(keys, m);
            let mut next = Some(th);
            for _ in 0..c1 {
                next = view.succ(th);
                match next {
                    Some(n) => {
                        m.note(slot, ready, n.1, false);
                        th = n;
                    }
                    None => break,
                }
            }
            tk.th = next;
            m.topk = Some(tk);
        }
    }
    // 付ける: 境界より前に入る m 人が入り、 境界が m 個前へ (押し出された分が抜ける)
    let OrderIndex::Blocks(b) = &mut keys[i].order else { return };
    b.by_val.insert((v2, t));
    b.len += rows.len();
    let placed = rows.clone();
    b.rows.insert(t, rows);
    let lt = |v: u64, th: (u64, u32)| {
        if v < th.0 {
            placed.len()
        } else if v > th.0 {
            0
        } else {
            placed.partition_point(|&e| e < th.1)
        }
    };
    let keys = &*keys;
    for &slot in &keys[i].members {
        let Some(m) = members[slot].as_mut() else { continue };
        let Some(mut tk) = m.topk else { continue };
        let view = OrderView::of(keys, m);
        match tk.th {
            None => {
                // 付ける前は k 個未満: 全員入り、 k 個を超えたら k 番目より後が抜ける
                for &e in &placed {
                    m.note(slot, ready, e, false);
                }
                if view.len() >= tk.k {
                    let first = view.first_k(tk.k);
                    let th = first[tk.k - 1];
                    let mut cur = view.succ(th);
                    while let Some(x) = cur {
                        m.note(slot, ready, x.1, false);
                        cur = view.succ(x);
                    }
                    tk.th = Some(th);
                }
            }
            Some(mut th) => {
                let c2 = lt(v2, th);
                for &e in &placed[..c2] {
                    m.note(slot, ready, e, false);
                }
                for _ in 0..c2 {
                    m.note(slot, ready, th.1, false);
                    match view.pred(th) {
                        Some(p) => th = p,
                        None => break,
                    }
                }
                tk.th = Some(th);
            }
        }
        m.topk = Some(tk);
    }
}

impl RootKey {
    /// 帯ごとの member の bit (`bands`) を (無ければ作って) 用意する。 member が 64 を超える鍵は作らずに false (範囲の索引を使う)。
    /// どの member の範囲も両端を帯の端に持つ (`Slabs::add`) ので、 帯の始まりの値が範囲に入れば帯全体が入る。
    fn ensure_bands(&mut self, members: &[Option<Member>], slabs: &Slabs) -> bool {
        if self.members.len() > 64 {
            return false;
        }
        if self.bands.is_none() {
            let ranges: Vec<(u64, u64)> =
                self.members.iter().map(|&slot| members[slot].as_ref().and_then(|m| m.range).unwrap_or((1, 0))).collect();
            self.bands = Some(
                slabs
                    .starts
                    .iter()
                    .map(|&b| ranges.iter().enumerate().fold(0u64, |m, (j, &(lo, hi))| if lo <= b && b <= hi { m | 1 << j } else { m }))
                    .collect(),
            );
        }
        true
    }

    /// 値 `v` の帯を範囲に含む member の bit (`ensure_bands` の後に呼ぶ)。
    #[inline]
    fn band_mask(&self, slabs: &Slabs, v: u64) -> u64 {
        match (self.bands.as_ref(), slabs.slab(v)) {
            (Some(b), Some(i)) => b[i],
            _ => 0,
        }
    }

    /// 範囲の索引を (無ければ作って) 返す。
    fn ivs(&mut self, members: &[Option<Member>]) -> &Ivs {
        self.ivs.get_or_insert_with(|| {
            Ivs::new(
                self.members
                    .iter()
                    .filter_map(|&slot| members[slot].as_ref()?.range.map(|(lo, hi)| (lo, hi, slot)))
                    .collect(),
            )
        })
    }
}

impl Settled {
    #[inline]
    fn key(&mut self, id: u32) -> Option<&mut RootKey> {
        let i = self.key_ids.binary_search(&id).ok()?;
        Some(&mut self.keys[i])
    }

    /// `widths` = 節ごとの鍵の長さ。
    fn new(widths: &[usize]) -> Self {
        Settled {
            recs: widths.iter().map(|_| KeyStore::default()).collect(),
            seen_true: std::cell::RefCell::new(widths.iter().map(|_| Bits::default()).collect()),
            vals: widths.iter().map(|_| ValWords::default()).collect(),
            slabs: Slabs::default(),
            hull: None,
            tables: widths.iter().map(|&w| KeyTable::new(w)).collect(),
            keys: Vec::new(),
            key_ids: Vec::new(),
            members: Vec::new(),
            dormant: Vec::new(),
            ready: Vec::new(),
            partial: std::collections::BTreeMap::new(),
            fresh: Vec::new(),
            force: false,
            nows: Vec::new(),
            summand: ValWords::default(),
            exists: Vec::new(),
            order_view: None,
            opart: std::collections::BTreeMap::new(),
        }
    }

    #[inline]
    fn view(&self, e: u32) -> Option<Ans> {
        view_at(&self.recs, &self.vals, &self.opart, self.order_view, e)
    }

    /// 上位 k 件の塊の family: 根 `eid` の答えを `now` (鍵, 1 段目の先 `t`) にする。 `v` = 今の
    /// `t` の並びの値 (`t` の塊がまだ無い時だけ使う。 ずれは `t` の評価し直しで `move_order` が直す)。
    fn apply_root_order_part(&mut self, eid: u32, now: Option<Ans>, v: u64, desc: bool) {
        let was = self.root(eid);
        if was == now {
            return;
        }
        self.recs[0].set_root(eid, now.map(|a| a.0));
        self.vals[0].put(eid, now.map_or(0, |a| a.1 + 1));
        let Settled { keys, members, ready, opart, .. } = self;
        // この形では記録の値は 1 段目の先の entity (u32)
        if let Some((k, t)) = was.map(|(k, t)| (k, t as u32))
            && let Ok(i) = keys.binary_search_by_key(&k, |x| x.id)
        {
            let tv = opart.get(&t).map_or(0, |p| p.v);
            keys[i].count -= 1;
            order_remove(keys, i, (order_val(tv, desc), eid), t, members, ready);
            let gone = matches!(&keys[i].order, OrderIndex::Blocks(b) if !b.rows.contains_key(&t));
            if gone && let Some(p) = opart.get_mut(&t) {
                p.keys.retain(|&x| x != k);
                if p.keys.is_empty() {
                    opart.remove(&t);
                }
            }
        }
        if let Some((k, t)) = now.map(|(k, t)| (k, t as u32))
            && let Ok(i) = keys.binary_search_by_key(&k, |x| x.id)
        {
            let p = opart.entry(t).or_insert_with(|| OrderPart { v, keys: Vec::new() });
            if !p.keys.contains(&k) {
                p.keys.push(k);
            }
            let tv = p.v;
            keys[i].count += 1;
            order_insert(keys, i, (order_val(tv, desc), eid), t, members, ready);
        }
    }

    /// 1 段目の先 `t` の並びの値が `v` になった: 塊を全部の鍵で付け替える (配下の根を評価しない)。
    fn move_order(&mut self, t: u32, v: u64, desc: bool) {
        let Settled { keys, members, ready, opart, .. } = self;
        let Some(p) = opart.get_mut(&t) else { return };
        if p.v == v {
            return;
        }
        let old = std::mem::replace(&mut p.v, v);
        for &k in &p.keys {
            if let Ok(i) = keys.binary_search_by_key(&k, |x| x.id) {
                move_block(keys, i, t, order_val(old, desc), order_val(v, desc), members, ready);
            }
        }
    }

    /// 根の鍵 `k` の group `g` に `d` を足す (`add` = false なら引く)。 鍵の member に 「g が動いた」 を積む。
    fn bump_group(keys: &mut [RootKey], members: &mut [Option<Member>], k: u32, g: u64, d: Agg, add: bool) {
        let Ok(i) = keys.binary_search_by_key(&k, |x| x.id) else { return };
        let rk = &mut keys[i];
        let c = rk.groups.entry(g).or_default();
        if add {
            c.add(d);
        } else {
            c.sub(d);
        }
        if c.count == 0 {
            rk.groups.remove(&g);
        }
        for &slot in &rk.members {
            if let Some(gs) = members[slot].as_mut().and_then(|m| m.grp.as_mut()) {
                gs.changed.add(g);
            }
        }
    }

    /// 1 段目の先 `t` の group の値が `g` になった: `t` を指して数えている根を全部まとめて移す
    /// (根を 1 件ずつ評価しない)。
    fn move_partial(&mut self, t: u32, g: u64) {
        let Settled { partial, keys, members, .. } = self;
        let Some(p) = partial.get_mut(&t) else { return };
        if p.g == g {
            return;
        }
        for &(k, n) in &p.n {
            Settled::bump_group(keys, members, k, p.g, n, false);
            Settled::bump_group(keys, members, k, g, n, true);
        }
        p.g = g;
    }

    /// 集計の部分和の family で、 根 `eid` の答えを `now` (鍵, 1 段目の先 `t`) にする。 `g` = 今の
    /// `t` の group の値 (`t` の部分和がまだ無い時だけ使う)。
    ///
    /// `t` の根は常に部分和の `g` で数える (評価で読んだ値とずれていても — ずれるのは `t` より
    /// 下が書き換わった時で、 その印で `t` を評価し直した時に `move_partial` が全部移す)。
    ///
    /// `x` = 根の合計する列の今の値 (合計しない family では 0)。
    fn apply_root_partial(&mut self, eid: u32, now: Option<Ans>, g: u64, x: u64) {
        let was = self.root(eid);
        let wx = self.summand.get(eid);
        let x = if now.is_some() { x } else { 0 };
        if was == now && wx == x {
            return;
        }
        self.recs[0].set_root(eid, now.map(|a| a.0));
        self.vals[0].put(eid, now.map_or(0, |a| a.1 + 1));
        self.summand.put(eid, x);
        let Settled { partial, keys, members, .. } = self;
        // この形では記録の値は 1 段目の先の entity (u32)
        if let Some((k, t)) = was.map(|(k, t)| (k, t as u32)) {
            if let Ok(i) = keys.binary_search_by_key(&k, |x| x.id) {
                keys[i].count -= 1;
            }
            if let Some(p) = partial.get_mut(&t) {
                let pg = p.g;
                if let Some(j) = p.n.iter().position(|x| x.0 == k) {
                    p.n[j].1.sub(Agg::one(wx));
                    if p.n[j].1.count == 0 {
                        p.n.swap_remove(j);
                    }
                }
                if p.n.is_empty() {
                    partial.remove(&t);
                }
                Settled::bump_group(keys, members, k, pg, Agg::one(wx), false);
            }
        }
        if let Some((k, t)) = now.map(|(k, t)| (k, t as u32)) {
            if let Ok(i) = keys.binary_search_by_key(&k, |x| x.id) {
                keys[i].count += 1;
            }
            let p = partial.entry(t).or_insert_with(|| Partial { g, n: Vec::new() });
            match p.n.iter_mut().find(|y| y.0 == k) {
                Some(y) => y.1.add(Agg::one(x)),
                None => p.n.push((k, Agg::one(x))),
            }
            let pg = p.g;
            Settled::bump_group(keys, members, k, pg, Agg::one(x), true);
        }
    }

    #[inline]
    fn root(&self, e: u32) -> Option<Ans> {
        root_at(&self.recs, &self.vals, e)
    }

    /// 根 `eid` の答えを `now` にし、 出入りした member に印を付ける (集計の family では group の
    /// 件数を動かす)。
    #[inline]
    ///
    /// `x` = 根の合計する列の今の値 (集計で合計する family 以外は 0)。
    fn apply_root_cached(&mut self, eid: u32, now: Option<Ans>, x: u64, mode: RootMode, cache: &mut KeyCache, fresh: &[usize]) {
        let was = self.root(eid);
        // 既にある鍵に加わったばかりの member: 集合に居る根を初回の報告に積む (遷移しない根も)
        if now.is_some() {
            for &slot in fresh {
                if let Some(m) = self.members[slot].as_mut().filter(|m| m.has(eid, now)) {
                    m.note(slot, &mut self.ready, eid, false);
                    m.set_now(eid, true);
                }
            }
        }
        let (wx, x) = (self.summand.get(eid), if now.is_some() { x } else { 0 });
        if was == now && wx == x {
            return;
        }
        self.summand.put(eid, x);
        self.recs[0].set_root(eid, now.map(|a| a.0));
        if mode != RootMode::Plain {
            self.vals[0].put(eid, now.map_or(0, |a| a.1 + 1));
        }
        let ranged = mode == RootMode::Ranged;
        let Settled { keys, key_ids, members, ready, slabs, .. } = self;
        let iw = was.and_then(|a| cache.find(key_ids, a.0));
        let inw = now.and_then(|a| cache.find(key_ids, a.0));
        if let RootMode::Ordered(desc) = mode {
            for (k, ans, enter) in [(iw, was, false), (inw, now, true)] {
                let (Some(i), Some((_, v))) = (k, ans) else { continue };
                let x = (order_val(v, desc), eid);
                if enter {
                    keys[i].count += 1;
                    order_insert(keys, i, x, 0, members, ready);
                } else {
                    keys[i].count -= 1;
                    order_remove(keys, i, x, 0, members, ready);
                }
            }
            return;
        }
        if mode == RootMode::Keyed {
            // 出入りも鍵の変化も entity の印 (旧鍵と新鍵の両方の member に)
            for (k, ans, enter) in [(iw, was, false), (inw, now, true)] {
                let (Some(i), Some(_)) = (k, ans) else { continue };
                let rk = &mut keys[i];
                if enter {
                    rk.count += 1;
                } else {
                    rk.count -= 1;
                }
                for &slot in &rk.members {
                    if let Some(m) = members[slot].as_mut() {
                        m.note(slot, ready, eid, false);
                    }
                }
            }
            return;
        }
        if mode == RootMode::Grouped {
            for (k, ans, y, enter) in [(iw, was, wx, false), (inw, now, x, true)] {
                let (Some(i), Some((_, v))) = (k, ans) else { continue };
                let rk = &mut keys[i];
                let c = rk.groups.entry(v).or_default();
                if enter {
                    rk.count += 1;
                    c.add(Agg::one(y));
                } else {
                    rk.count -= 1;
                    c.sub(Agg::one(y));
                    if c.count == 0 {
                        rk.groups.remove(&v);
                    }
                }
                for &slot in &rk.members {
                    if let Some(m) = members[slot].as_mut() {
                        match (m.grp.as_mut(), m.keyed.is_some()) {
                            (Some(g), _) => g.changed.add(v),
                            // 鍵付き: 出入りも鍵の変化も entity の印 (旧鍵と新鍵の両方の member に)
                            (None, true) => m.note(slot, ready, eid, false),
                            _ => {}
                        }
                    }
                }
            }
            return;
        }
        if let (Some(i), Some(j), Some((_, a)), Some((_, b))) = (iw, inw, was, now)
            && i == j
        {
            // 同じ鍵の中で範囲の値だけが動いた: 端をまたいだ member だけが出入りする (帯の bit の違い)
            let rk = &mut keys[i];
            if rk.ensure_bands(members, slabs) {
                let (ma, mb) = (rk.band_mask(slabs, a), rk.band_mask(slabs, b));
                let mut d = ma ^ mb;
                while d != 0 {
                    let j = d.trailing_zeros() as usize;
                    d &= d - 1;
                    let (slot, enter) = (rk.members[j], mb >> j & 1 == 1);
                    if let Some(m) = members[slot].as_mut() {
                        m.note(slot, ready, eid, !enter);
                        m.set_now(eid, enter);
                    }
                }
                return;
            }
            rk.ivs(members);
            if let Some(ivs) = &rk.ivs {
                ivs.cross(a, b, &mut |slot, enter| {
                    if let Some(m) = members[slot].as_mut() {
                        m.note(slot, ready, eid, !enter);
                        m.set_now(eid, enter);
                    }
                });
            }
            return;
        }
        // 旧鍵で居た member と新鍵で居る member (昇順)。 両方に居る member (鍵を複数持つ member が
        // 自分の鍵の間を動いた) は出入りしない (有効化の時に記録から初回の報告を積んでいるので、
        // 両方に居る member はその根を既に積んでいる)
        for (k, enter) in [(iw, false), (inw, true)] {
            if let Some(i) = k {
                if enter {
                    keys[i].count += 1;
                } else {
                    keys[i].count -= 1;
                }
            }
        }
        // 旧鍵の側と新鍵の側の member の並び (slot の昇順)。 範囲の family は値の帯を範囲に含む member: 帯の bit から取り出す (Vec を
        // 作らない)。 member が 64 を超える鍵は範囲の索引で引いて並べる
        let mut stabbed: [Vec<usize>; 2] = [Vec::new(), Vec::new()];
        let mut masks = [None::<(usize, u64)>; 2];
        if ranged {
            for (side, (k, ans)) in [(iw, was), (inw, now)].into_iter().enumerate() {
                let (Some(i), Some((_, v))) = (k, ans) else { continue };
                let rk = &mut keys[i];
                if rk.ensure_bands(members, slabs) {
                    masks[side] = Some((i, rk.band_mask(slabs, v)));
                    continue;
                }
                rk.ivs(members);
                if let Some(ivs) = &rk.ivs {
                    ivs.stab(v, &mut |slot| stabbed[side].push(slot));
                }
                stabbed[side].sort_unstable();
                stabbed[side].dedup();
            }
        }
        let seq = |side: usize, k: Option<usize>| -> SlotSeq<'_> {
            match masks[side] {
                Some((i, m)) => SlotSeq { mask: m, members: &keys[i].members, list: &[], pos: 0 },
                None if ranged => SlotSeq { mask: 0, members: &[], list: &stabbed[side], pos: 0 },
                None => SlotSeq { mask: 0, members: &[], list: k.map_or(&[][..], |i| &keys[i].members[..]), pos: 0 },
            }
        };
        let (mut old, mut new) = (seq(0, iw), seq(1, inw));
        loop {
            let (slot, enter) = match (old.peek(), new.peek()) {
                (Some(a), Some(b)) if a == b => {
                    old.advance();
                    new.advance();
                    continue;
                }
                (Some(a), b) if b.is_none_or(|b| a < b) => {
                    old.advance();
                    (a, false)
                }
                (_, Some(b)) => {
                    new.advance();
                    (b, true)
                }
                _ => break,
            };
            if let Some(m) = members[slot].as_mut() {
                m.note(slot, ready, eid, !enter);
                m.set_now(eid, enter);
            }
        }
    }
}

/// 出入りを突き合わせる member の並び (slot の昇順): 鍵の member のうち `mask` の bit の立った添字 (`mask` が 0 でない間)、
/// そうでなければ `list`。
struct SlotSeq<'a> {
    mask: u64,
    members: &'a [usize],
    list: &'a [usize],
    pos: usize,
}

impl SlotSeq<'_> {
    #[inline]
    fn peek(&self) -> Option<usize> {
        if self.mask != 0 { Some(self.members[self.mask.trailing_zeros() as usize]) } else { self.list.get(self.pos).copied() }
    }

    #[inline]
    fn advance(&mut self) {
        if self.mask != 0 {
            self.mask &= self.mask - 1;
        } else {
            self.pos += 1;
        }
    }
}

/// 形 (値の穴以外が同じ条件) を共有する購読の束。 書き込みの印付け・評価・記録は family で
/// 1 回だけやり、 結果は根の鍵 (穴の値の並び) ごとに member へ振り分ける。
pub(crate) struct Family {
    id: u64,
    sig: Vec<u64>,
    nodes: Vec<Node>,
    /// 深い節から順に並べた節の添字 (根が最後)。
    order: Vec<usize>,
    /// route を張る (himo, 節) の組。
    routes: Vec<(u16, usize)>,
    /// 見直しの節 (添字 `nodes.len()` の番兵) を持つか ([`TouchedLiveQuery`])。 根の紐 (via の ref と根への条件の紐) が
    /// 書かれた根の entity を、 評価せずに印のまま member の `touched` へ渡す。
    notice: bool,
    /// 書き込み側が付ける印 (shard ごと)。 評価 lock とは別 — poll の最中も書き込みは待たない。
    pending: Box<[Shard]>,
    /// 最後に印を取り出してから印が付いた shard (bit i = shard i)。 書き手は印を置いて lock を
    /// 離した **後** に自分の bit を立て、 poll は全 bit を落としてから立っていた shard だけを
    /// 取り出す (逆順だと、 取り出した後に置かれた印が 「印なし」 のまま残る — gate は
    /// `tests/loom_live_dirty.rs`)。 印の無い shard の lock は取らない。
    dirty: AtomicU32,
    settled: Mutex<Settled>,
    /// ablation 用: 真偽 (鍵) が変わらなくても常に展開する。
    expand_always: AtomicBool,
    /// 値を根まで運ぶ穴 (範囲の穴か集計の group の列): (節, 紐)。
    range: Option<(usize, u16)>,
    /// 運ぶ値の種類 (`range` が Some の時だけ意味がある)。
    kind: CarryKind,
    /// 集計で group の列が根でない時: 根の子のうち道の上の節 (1 段目)。 根は group の値でなく
    /// 1 段目の先の entity を記録し、 件数は 1 段目の先ごとの部分和で持つ — 1 段目の先の group の
    /// 値が変わっても根を評価せず部分和を移すだけ (`Settled::move_partial`)。
    partial: Option<usize>,
    /// 鍵付きの購読の family (形の署名に `KEYED` が入るので、 集計の購読とは混ざらない)。
    keyed: bool,
    /// 上位 k 件で並びの列が根でない時: 根の子のうち道の上の節 (1 段目)。 根は 1 段目の先の entity を
    /// 記録し、 順序は会社ごとの塊 (`OrderIndex::Blocks`) — 会社の値が変わっても塊を付け替えるだけ。
    order_part: Option<usize>,
    /// 節ごと: 範囲の穴の節から根への道の上か (その節の答えは範囲の値を運ぶ)。
    on_path: Vec<bool>,
    /// 集計で group ごとに値の和も持つ根の列 (`Settled::summand`)。 根に route を張る。
    sum: Option<u16>,
    /// `Exists` ごとの集計の購読。 family が要らなくなったら `LiveRegistry::unregister` が edit lock の外で drop する
    /// (drop は集計の購読の解除 = edit lock を取る)。
    exists: Mutex<Vec<ExistsSub>>,
}

/// family の `Exists` 1 つ分。
struct ExistsSub {
    /// 中身の件数を `via` の値 (指されている entity、 値で結ぶ時は値) ごとに持つ集計の購読。
    counts: LiveCounts,
    /// `Exists` のある節。
    node: usize,
    /// 値で結ぶ時の自分の列。
    mine: Option<u16>,
    /// 真になる閾値。
    th: Threshold,
}

/// 穴の値を解決して鍵の組 (穴の値の並び) を返す。 `In` の穴は値の数だけ組が増える (組の掛け算)。
/// 範囲の穴などの位置は 0 (範囲は `range_of`)。 text が vocab に無ければ None。
fn resolve(r: &impl CellReader, key: &[HoleVal]) -> Option<Vec<Vec<u64>>> {
    let mut out: Vec<Vec<u64>> = vec![Vec::with_capacity(key.len())];
    for v in key {
        let choices: Vec<u64> = match v {
            HoleVal::Id(x) => vec![*x],
            HoleVal::Ids(xs) => xs.clone(),
            HoleVal::Text(t) => vec![r.vocab_lookup(t)? as u64],
            HoleVal::Range(..) | HoleVal::Group(_) | HoleVal::Order(_) => vec![0],
        };
        out = if choices.len() == 1 {
            out.into_iter().map(|mut t| {
                t.push(choices[0]);
                t
            }).collect()
        } else {
            out.iter().flat_map(|t| choices.iter().map(move |&c| {
                let mut t = t.clone();
                t.push(c);
                t
            })).collect()
        };
    }
    Some(out)
}

/// `resolve` の、 text の穴の番号を押さえる版 (#381、 購読の鍵)。 押さえた番号は `pins` に足す。 解決できなければ
/// (text がまだ辞書に無い) この呼び出しで押さえた分を返して None。
fn resolve_pinned(r: &impl CellReader, key: &[HoleVal], pins: &mut Vec<u32>) -> Option<Vec<Vec<u64>>> {
    let start = pins.len();
    let mut ids = Vec::new();
    for v in key {
        if let HoleVal::Text(t) = v {
            match r.vocab_pin(t) {
                Some(id) => {
                    pins.push(id);
                    ids.push(id as u64);
                }
                None => {
                    for &p in &pins[start..] {
                        r.vocab_unpin(p);
                    }
                    pins.truncate(start);
                    return None;
                }
            }
        }
    }
    // 押さえた番号で解決する (押さえる前に引いた番号と違わないように)
    let mut it = ids.into_iter();
    let key: Vec<HoleVal> = key
        .iter()
        .map(|v| match v {
            HoleVal::Text(_) => HoleVal::Id(it.next().expect("pinned id per text hole")),
            other => other.clone(),
        })
        .collect();
    resolve(r, &key)
}

/// member 1 本の鍵の組の数の上限 (`In` の値の数の掛け算、 `Or` の同じ形の枝の和)。
pub const MAX_KEYS: usize = 4096;

/// 条件 (AND、 `Or` 展開済み) の鍵の組の数 (`In` の値の数の掛け算)。
pub(crate) fn key_count(preds: &[LivePred]) -> usize {
    fn one(p: &LivePred) -> usize {
        match p {
            LivePred::In { values, .. } => {
                let mut v = values.clone();
                v.sort_unstable();
                v.dedup();
                v.len().max(1)
            }
            LivePred::Via { pred, .. } => one(pred),
            _ => 1,
        }
    }
    preds.iter().map(one).fold(1usize, |a, b| a.saturating_mul(b))
}

fn range_of(key: &[HoleVal]) -> Option<(u64, u64)> {
    key.iter().find_map(|v| match v {
        HoleVal::Range(lo, hi) => Some((*lo, *hi)),
        _ => None,
    })
}

impl Family {
    /// `exists` = `number_exists` が返した順の集計の購読 (中身の件数)。
    fn new(id: u64, sig: Vec<u64>, flats: Vec<Flat>, exists: Vec<LiveCounts>, notice: &[u16]) -> Self {
        let kind = flats
            .iter()
            .find_map(|f| match f.leaf {
                Leaf::Hole(_, HoleVal::Group(_)) => Some(CarryKind::Group),
                Leaf::Hole(_, HoleVal::Order(desc)) => Some(CarryKind::Order(desc)),
                _ => None,
            })
            .unwrap_or(CarryKind::Range);
        let sum = flats.iter().find_map(|f| match f.leaf {
            Leaf::Hole(_, HoleVal::Group(x)) if x > 0 && x != KEYED => Some((x - 1) as u16),
            _ => None,
        });
        // 鍵付きの購読は根ごとの鍵の変化を報告するので、 1 段目の部分和 (根を評価しない移し替え) は使わない
        let keyed = flats.iter().any(|f| matches!(f.leaf, Leaf::Hole(_, HoleVal::Group(KEYED))));
        let nodes = build_tree(flats);
        // `Exists` の添字 → 節
        let mut ex_node = vec![(0usize, None, Threshold::Count(1)); exists.len()];
        fn find_ex(p: &Pred, n: usize, out: &mut [(usize, Option<u16>, Threshold)]) {
            match p {
                Pred::Not(q) => find_ex(q, n, out),
                // 1 回だけの評価 (`find_branch`) は集計の購読を持たない
                Pred::Exists { idx, mine, th, .. } if *idx < out.len() => out[*idx] = (n, *mine, *th),
                _ => {}
            }
        }
        for (i, n) in nodes.iter().enumerate() {
            for p in &n.local {
                find_ex(p, i, &mut ex_node);
            }
        }
        let ex_by_value: Vec<bool> = ex_node.iter().map(|x| x.1.is_some()).collect();
        let exists: Vec<ExistsSub> = exists
            .into_iter()
            .zip(ex_node)
            .map(|(counts, (node, mine, th))| ExistsSub { counts, node, mine, th })
            .collect();
        let mut order: Vec<usize> = (0..nodes.len()).collect();
        order.sort_by_key(|&n| std::cmp::Reverse(nodes[n].depth));
        let mut routes = Vec::new();
        for (i, n) in nodes.iter().enumerate() {
            for p in &n.local {
                if let Some(h) = p.himo() {
                    routes.push((h, i));
                }
            }
            for &(h, _) in &n.holes {
                routes.push((h, i));
            }
            // 子への ref 紐はこの節の entity に張られている
            for &c in &n.children {
                routes.push((nodes[c].via, i));
            }
        }
        let range = nodes.iter().enumerate().find_map(|(i, n)| n.range.map(|(h, _)| (i, h)));
        let mut on_path = vec![false; nodes.len()];
        if let Some((mut n, h)) = range {
            routes.push((h, n));
            loop {
                on_path[n] = true;
                if n == 0 {
                    break;
                }
                n = nodes[n].parent;
            }
        }
        if let Some(h) = sum {
            routes.push((h, 0));
        }
        // 見直しの節: 根の紐の書き込みを番兵の節 (`nodes.len()`) に積む
        for &h in notice {
            routes.push((h, nodes.len()));
        }
        routes.sort_unstable();
        routes.dedup();
        let nodes_partial = nodes[0].children.iter().copied().find(|&c| on_path[c]);
        let n = nodes.len();
        let widths: Vec<usize> = nodes.iter().map(|x| x.key_len).collect();
        Self {
            id,
            sig,
            nodes,
            order,
            routes,
            notice: !notice.is_empty(),
            pending: (0..SHARDS)
                .map(|_| {
                    let nodes = (0..n + usize::from(!notice.is_empty())).map(|_| PendingMarks::default()).collect();
                    Shard(Mutex::new(Pending { nodes, freed: PendingMarks::default(), freed_gens: Vec::new() }))
                })
                .collect(),
            dirty: AtomicU32::new(0),
            settled: Mutex::new({
                let mut st = Settled::new(&widths);
                st.exists = ex_by_value.iter().map(|&v| ExSet::new(v)).collect();
                if matches!(kind, CarryKind::Order(_)) && nodes_partial.is_some() {
                    st.order_view = Some(());
                }
                st
            }),
            expand_always: AtomicBool::new(false),
            partial: if kind == CarryKind::Group && !keyed { nodes_partial } else { None },
            keyed,
            order_part: if matches!(kind, CarryKind::Order(_)) { nodes_partial } else { None },
            range,
            kind,
            on_path,
            sum,
            exists: Mutex::new(exists),
        }
    }

    #[inline]
    fn mark(&self, node: usize, eid: u32) {
        let i = shard_index();
        self.pending[i].0.lock().nodes[node].add(eid);
        self.set_dirty(i);
    }

    #[inline]
    fn mark_freed(&self, eid: u32, row_gen: Option<u32>) {
        let i = shard_index();
        {
            let mut p = self.pending[i].0.lock();
            p.freed.add(eid);
            if let Some(g) = row_gen.filter(|_| self.notice) {
                p.freed_gens.push((eid, g));
            }
        }
        self.set_dirty(i);
    }

    /// #731: 見直しの節を持つ family に、 場所 `eid` の行の世代 `row_gen` を覚えさせる (解放の印は付けない。 v15 に移る時に、 v14 の間に
    /// 消えた場所の世代を上げる前に呼ぶ)。
    fn note_gen(&self, eid: u32, row_gen: u32) {
        if !self.notice {
            return;
        }
        let i = shard_index();
        self.pending[i].0.lock().freed_gens.push((eid, row_gen));
        self.set_dirty(i);
    }

    /// shard `i` に印を置いて lock を離した後に呼ぶ。 立っていれば書かない (poll の間の書き込みは
    /// 読むだけで済み、 cache line を取り合わない)。 立てるのが `store` でなく RMW なのは loom
    /// model と同じ形にするため (`tests/loom_live_dirty.rs` の doc)。
    #[inline]
    fn set_dirty(&self, i: usize) {
        let bit = 1u32 << i;
        if self.dirty.load(Ordering::Acquire) & bit == 0 {
            self.dirty.fetch_or(bit, Ordering::AcqRel);
        }
    }

    /// member `slot` に未 poll の変化がありうるか (評価しない)。
    fn member_dirty(&self, slot: usize) -> bool {
        if self.dirty.load(Ordering::Acquire) != 0 || self.exists_dirty() {
            return true;
        }
        let s = self.settled.lock();
        s.members[slot].as_ref().is_some_and(|m| {
            !m.changed.is_empty() || m.touched.as_ref().is_some_and(|t| !t.is_empty()) || s.dormant.contains(&slot)
        })
    }

    fn add_member(
        &self,
        id: u64,
        alts: Vec<Vec<HoleVal>>,
        union: Option<(std::sync::Weak<Union>, usize)>,
        limit: Option<usize>,
    ) -> usize {
        let mut s = self.settled.lock();
        let first = alts.first().map(Vec::as_slice).unwrap_or_default();
        let keyed = first.iter().any(|v| matches!(v, HoleVal::Group(KEYED))).then(KeyedState::default);
        let grp = first.iter().any(|v| matches!(v, HoleVal::Group(x) if *x != KEYED)).then(GroupState::default);
        let order_desc = first.iter().any(|v| matches!(v, HoleVal::Order(true)));
        let range = range_of(first);
        let topk = limit.map(|k| TopK { k, th: None });
        let m = Member {
            id,
            alts,
            root_keys: Few::Zero,
            range,
            range_on: false,
            tuples: Vec::new(),
            reported: Bits::default(),
            reported_gen: GenMap::new(),
            now: None,
            left: Marks::default(),
            changed: Marks::default(),
            queued: false,
            grp,
            keyed,
            topk,
            order_desc,
            union,
            group: 0,
            pins: Vec::new(),
            touched: self.notice.then(Marks::default),
            touched_first: GenMap::new(),
            log: DeltaLog::off(),
        };
        let slot = match s.members.iter().position(Option::is_none) {
            Some(i) => {
                s.members[i] = Some(m);
                i
            }
            None => {
                s.members.push(Some(m));
                s.members.len() - 1
            }
        };
        s.dormant.push(slot);
        slot
    }

    /// 残りの member 数を返す。 member が押さえていた辞書の番号 (#381) は `unpins` に積む。
    fn remove_member(&self, slot: usize, unpins: &Mutex<Vec<u32>>) -> usize {
        let mut s = self.settled.lock();
        if let Some(m) = s.members[slot].take() {
            if !m.pins.is_empty() {
                unpins.lock().extend_from_slice(&m.pins);
            }
            for &k in &m.root_keys {
                if let Some(rk) = s.key(k) {
                    rk.members.retain(|&x| x != slot);
                    rk.ivs = None;
                    rk.bands = None;
                }
            }
            for t in &m.tuples {
                self.uninstall(&mut s, t);
            }
            // 端が減って帯が併さるだけ = 記録の値は同じ帯に居続けるので直さなくてよい
            if let (true, Some((lo, hi))) = (m.range_on, m.range) {
                let ends = s.slabs.starts.len();
                s.slabs.remove(lo, hi);
                // 帯の端が減った = どの鍵の帯の bit も並びが変わる
                if s.slabs.starts.len() != ends {
                    for k in s.keys.iter_mut() {
                        k.bands = None;
                    }
                }
            }
        }
        s.dormant.retain(|&x| x != slot);
        s.ready.retain(|&x| x != slot);
        s.members.iter().filter(|m| m.is_some()).count()
    }

    /// 節 `n` の entity `e` から下の部分条件を評価し、 真なら節の答え (鍵 id, 範囲の値) を返す。
    /// 子は **記録があれば記録を使い**、 不明な時だけ Column から評価し直す (module doc
    /// 「正しさの根拠」)。
    fn eval(&self, r: &impl CellReader, s: &Settled, n: usize, e: u32) -> Option<Ans> {
        self.eval_known(r, s, n, e, None)
    }

    /// `eval` の、 子 1 本の答えが分かっている版。 `known = (子の節, 子の答え)` の子は ref も
    /// Column も読まずにその答えを使う (その子の entity から逆引きで来た `e` 用 — `e` の ref は
    /// その entity を指している)。
    fn eval_known(&self, r: &impl CellReader, s: &Settled, n: usize, e: u32, known: Option<(usize, Option<Ans>)>) -> Option<Ans> {
        let node = &self.nodes[n];
        if !node.local.iter().all(|p| p.matches(r, &s.exists, e)) {
            return None;
        }
        // 範囲の値 (範囲の穴の節では自分の値、 道の上の節では道の子の値)。 どの member の範囲にも
        // 入らない値は偽と同じ (購読の無い値と同じく、 そこでの書き換えを展開しない)
        let mut v = 0;
        if let Some((h, _)) = node.range {
            v = r.cell(h, e)?;
            if self.kind == CarryKind::Range && !s.slabs.covered(v) {
                return None;
            }
        }
        let mut stack = [0u64; 8];
        let mut heap = Vec::new();
        let buf: &mut [u64] = if node.key_len <= stack.len() {
            &mut stack[..node.key_len]
        } else {
            heap.resize(node.key_len, 0);
            &mut heap
        };
        let mut i = 0;
        for &(h, _) in &node.holes {
            buf[i] = r.cell(h, e)?;
            i += 1;
        }
        for &c in &node.children {
            let (id, cv) = match known {
                Some((kc, ans)) if kc == c => ans,
                _ => match r.ref_target(self.nodes[c].via, e)? {
                    Some(t) => match rec_at(&s.recs, &s.vals, c, t) {
                        Some(ans) => ans,
                        None => {
                            let ans = self.eval(r, s, c, t);
                            // 記録の無い子を真と読んだ = これから答えに入る根が、 記録の無いまま子の真に頼る (`Settled::seen_true`)
                            if ans.is_some() {
                                s.seen_true.borrow_mut()[c].put(t, true);
                            }
                            ans
                        }
                    },
                    // #731: 消えた行 (前の世代) を指す ref = 中身の無い行を指す ref。 答えは変わらない (記録も印も要らない)
                    None => self.eval_void(s, c),
                },
            }?;
            if self.on_path[c] {
                v = cv;
            }
            if self.nodes[c].has_holes {
                buf[i] = id as u64;
                i += 1;
            }
        }
        s.tables[n].find(buf).map(|id| (id, v))
    }

    /// #731: 節 `n` の答えを、 中身の無い行 (消えた行) で決める。 消えた行 (前の世代) を指す ref の先 = 世代を持たない DB の
    /// 「消した行を指したままの ref」 の先 (中身は消してある) と同じ答え: 値の要る条件 (穴・範囲・Present / Eq など) と ref の先
    /// (子の節) は偽、 否定は真。 `Exists` (指している row がある) は偽 (消えた行を指す row は数えない)。
    fn eval_void(&self, s: &Settled, n: usize) -> Option<Ans> {
        let node = &self.nodes[n];
        if node.range.is_some() || !node.holes.is_empty() || !node.children.is_empty() {
            return None;
        }
        if !node.local.iter().all(Pred::matches_void) {
            return None;
        }
        s.tables[n].find(&[]).map(|id| (id, 0))
    }

    /// member の鍵の射影を各節の表に載せ、 根の鍵 id を返す。
    fn install(&self, s: &mut Settled, vals: &[u64]) -> u32 {
        let mut ids = vec![0u32; self.nodes.len()];
        let mut buf: Vec<u64> = Vec::new();
        for &n in &self.order {
            let node = &self.nodes[n];
            buf.clear();
            buf.extend(node.holes.iter().map(|&(_, slot)| vals[slot]));
            buf.extend(node.children.iter().filter(|&&c| self.nodes[c].has_holes).map(|&c| ids[c] as u64));
            ids[n] = s.tables[n].intern(&buf);
        }
        if s.key(ids[0]).is_none() {
            // id は昇順に振られるので末尾に足せば並びが保たれる
            debug_assert!(s.keys.last().is_none_or(|k| k.id < ids[0]));
            let mut rk = RootKey::new(ids[0]);
            if self.order_part.is_some() {
                rk.order = OrderIndex::Blocks(Blocks::default());
            }
            s.keys.push(rk);
            s.key_ids.push(ids[0]);
        }
        ids[0]
    }

    /// `install` の逆: member の鍵の射影を各節の表から 1 つ外す。
    fn uninstall(&self, s: &mut Settled, vals: &[u64]) {
        let mut ids = vec![0u32; self.nodes.len()];
        let mut buf: Vec<u64> = Vec::new();
        for &n in &self.order {
            let node = &self.nodes[n];
            buf.clear();
            buf.extend(node.holes.iter().map(|&(_, slot)| vals[slot]));
            buf.extend(node.children.iter().filter(|&&c| self.nodes[c].has_holes).map(|&c| ids[c] as u64));
            ids[n] = s.tables[n].find(&buf).unwrap_or(u32::MAX);
            s.tables[n].release(&buf);
            let gone = n == 0 && s.tables[0].find(&buf).is_none();
            if let Some(i) = gone.then(|| s.key_ids.binary_search(&ids[0]).ok()).flatten() {
                s.keys.remove(i);
                s.key_ids.remove(i);
                // 外れた鍵の部分和 (根の記録には外れた鍵の id が残るが、 部分和に無ければ動かさない)
                if self.partial.is_some() {
                    let k = ids[0];
                    s.partial.retain(|_, p| {
                        p.n.retain(|x| x.0 != k);
                        !p.n.is_empty()
                    });
                }
                if self.order_part.is_some() {
                    let k = ids[0];
                    s.opart.retain(|_, p| {
                        p.keys.retain(|&x| x != k);
                        !p.keys.is_empty()
                    });
                }
            }
        }
    }

    /// 鍵 `vals` (範囲の穴は `range`) の結果を含む根の上位集合。 値の穴があれば一番浅い穴の値で
    /// 索引を引いて根まで遡る (結果の根は全ての穴で値が一致するので、 どの穴から遡っても漏れない)。
    /// 無ければ範囲の穴の範囲、 それも無ければ索引で引ける条件 (無ければ条件の紐を持つ全 entity)
    /// から遡る。
    fn walk(&self, r: &impl CellReader, vals: &[u64], range: Option<(u64, u64)>, ex: &[ExSet]) -> Vec<u32> {
        let hole = self
            .order
            .iter()
            .rev()
            .find_map(|&n| self.nodes[n].holes.first().map(|&(h, slot)| (n, r.pull(h, vals[slot]))));
        let pick = hole
            .or_else(|| {
                let ((n, h), (lo, hi)) = (self.range?, range?);
                Some((n, r.pull_range(h, lo, hi)))
            })
            .or_else(|| {
                self.order.iter().rev().find_map(|&n| {
                    self.nodes[n].local.iter().find(|p| p.positive()).map(|p| {
                        let ents = match (p, p.himo()) {
                            // 指している entity がある = 件数が 1 以上の entity (値で結ぶ時はその値を持つ entity)
                            (Pred::Exists { idx, mine: None, .. }, _) => ex[*idx].groups().into_iter().map(|g| g as u32).collect(),
                            (Pred::Exists { idx, mine: Some(m), .. }, _) => {
                                ex[*idx].groups().into_iter().flat_map(|v| r.pull(*m, v)).collect()
                            }
                            (_, Some(h)) => r.with_himo(h),
                            (_, None) => Vec::new(),
                        };
                        (n, ents)
                    })
                })
            });
        let Some((n, ents)) = pick else { return Vec::new() };
        // 根に範囲の穴があれば、 根へ降りる最後の段は並びの索引の範囲の帯だけ読む (返すのは上位集合で、 根の条件は呼び手が
        // 評価する。 範囲に当たらない根は結果に入らない)
        let root_arc = match (self.range, range) {
            (Some((0, key)), Some((lo, hi))) => Some((key, lo, hi)),
            _ => None,
        };
        let (_, mut ents) = self.climb(r, n, ents, 0, root_arc, |_, _| {});
        ents.sort_unstable();
        ents.dedup();
        ents
    }

    /// 節 `n` の entity `ents` から、 それを (ref の道で) 指している節 `to` の entity まで遡る。
    /// 途中の各節 (`n` を含み `to` を含まない) で `f(節, entity)` を呼ぶ。 `root_arc` = (紐 key, lo, hi) なら、 根へ降りる
    /// 段は並びの索引 (via, key) の `lo..=hi` の帯だけ読む (索引が無い / 答えられない時は全員。 どちらも上位集合)。
    fn climb(
        &self,
        r: &impl CellReader,
        mut n: usize,
        mut ents: Vec<u32>,
        to: usize,
        root_arc: Option<(u16, u64, u64)>,
        mut f: impl FnMut(usize, &[u32]),
    ) -> (usize, Vec<u32>) {
        while n != to && n != 0 {
            f(n, &ents);
            let via = self.nodes[n].via;
            let arc = root_arc.filter(|&(key, ..)| self.nodes[n].parent == 0 && r.has_order(via, key));
            let mut up: Vec<u32> = Vec::new();
            for &e in &ents {
                // #731: 使い回した場所は前の世代を指す ref も伝える (索引の速い道は今の世代だけ)
                let from_order = !r.ref_reused(e)
                    && arc.is_some_and(|(key, lo, hi)| r.order_arc_into(via, key, r.ref_val(e) as u32, lo, hi, false, &mut up).is_some());
                if !from_order {
                    r.pull_ref_into(via, e, &mut up);
                }
            }
            up.sort_unstable();
            up.dedup();
            ents = up;
            n = self.nodes[n].parent;
        }
        (n, ents)
    }

    /// 節 `n` の entity `ents` から根の手前まで (ref の道で) 遡り、 途中の各節 (`n` を含み根を含まない) で `f(節, entity)`
    /// を呼ぶ。 [`climb`](Self::climb) と同じ道だが、 根の entity は集めない (根の手前の節で止める)。 記録を不明に戻す
    /// [`forget_stale`](Self::forget_stale) / [`forget_regions`](Self::forget_regions) は根の entity を使わない
    /// (2026-10-11 まではここでも根まで引いていて、 合う会社の全員を引いて捨てる手間と、 そのための円柱が要った)。
    fn visit_up(&self, r: &impl CellReader, mut n: usize, mut ents: Vec<u32>, mut f: impl FnMut(usize, &[u32])) {
        while n != 0 {
            f(n, &ents);
            let parent = self.nodes[n].parent;
            if parent == 0 {
                break;
            }
            let via = self.nodes[n].via;
            let mut up: Vec<u32> = Vec::new();
            for &e in &ents {
                r.pull_ref_into(via, e, &mut up);
            }
            up.sort_unstable();
            up.dedup();
            ents = up;
            n = parent;
        }
    }

    /// 鍵の表が増えると、 増える前に 「偽」 と記録した節の entity が今は真でありうる (購読の
    /// 無かった値が購読された)。 評価は子の記録を信じるので、 各穴の値を持つ entity から根の
    /// 手前まで遡って記録を不明に戻す (test `late_member_sees_hub_recorded_while_unsubscribed`)。
    /// 記録の意味が変わりうるのは、 部分木の穴が全部この member の値と一致する entity だけ =
    /// どの穴から遡っても含まれる。
    fn forget_stale(&self, r: &impl CellReader, s: &mut Settled, vals: &[u64]) {
        for (n, node) in self.nodes.iter().enumerate().skip(1) {
            for &(h, slot) in &node.holes {
                self.visit_up(r, n, r.pull(h, vals[slot]), |m, ents| {
                    for &e in ents {
                        s.recs[m].forget(e);
                    }
                });
            }
        }
    }

    /// 範囲の穴が根でない節にある時、 帯が変わった値の範囲 `regions` の entity の記録を範囲の穴の
    /// 節から根の手前まで不明に戻し、 範囲の穴の節で評価し直させる。 直すのは 2 つ:
    /// - どの member にも含まれなかった帯が含まれた → 「偽」 と記録した entity が今は真でありうる
    /// - 帯が割れた → 道の上の節は 「帯が変わった時だけ」 親へ展開するので、 親の記録の値は子の値と
    ///   同じ帯のどこかにある (帯の中では区別が要らない)。 帯が割れると両者が別の帯に分かれうる
    ///
    /// 道の上を全部不明に戻すので、 評価し直した値は根まで展開される。
    fn forget_regions(&self, r: &impl CellReader, s: &mut Settled, regions: &[(u64, u64)]) {
        let Some((rn, h)) = self.range.filter(|&(n, _)| n != 0) else { return };
        let mut ents: Vec<u32> = regions.iter().flat_map(|&(lo, hi)| r.pull_range(h, lo, hi)).collect();
        ents.sort_unstable();
        ents.dedup();
        if ents.is_empty() {
            return;
        }
        self.visit_up(r, rn, ents.clone(), |m, es| {
            for &e in es {
                s.recs[m].forget(e);
            }
        });
        self.push_marks(rn, ents);
    }

    /// 節 `n` に印を積む (poll 側から)。
    fn push_marks(&self, n: usize, ents: Vec<u32>) {
        let i = shard_index();
        {
            let mut p = self.pending[i].0.lock();
            for e in ents {
                p.nodes[n].add(e);
            }
        }
        self.set_dirty(i);
    }

    /// 未有効化の member を有効化する: 鍵の選択肢を解決して表に載せ、 初期候補を根の印と member の
    /// changed に積む (text が vocab にまだ無い選択肢は残し、 member は dormant のまま)。
    fn activate(&self, r: &impl CellReader, s: &mut Settled) {
        if s.dormant.is_empty() {
            return;
        }
        for slot in std::mem::take(&mut s.dormant) {
            let Some(m) = s.members[slot].as_mut() else { continue };
            let alts = std::mem::take(&mut m.alts);
            let (mut ready_tuples, mut pending) = (Vec::new(), Vec::new());
            for alt in alts {
                match resolve_pinned(r, &alt, &mut m.pins) {
                    Some(ts) => ready_tuples.extend(ts),
                    None => pending.push(alt),
                }
            }
            m.alts = pending;
            let (range, range_on) = (m.range, m.range_on);
            if !m.alts.is_empty() {
                s.dormant.push(slot);
            }
            if range_on || range.is_none() || ready_tuples.is_empty() {
                // 範囲は最初に鍵を載せる時に 1 回だけ帯に載せる
            } else if let Some((lo, hi)) = range {
                let ends = s.slabs.starts.len();
                let mut regions = s.slabs.add(lo, hi);
                // 帯の端が増えた = どの鍵の帯の bit も並びが変わる
                if s.slabs.starts.len() != ends {
                    for k in s.keys.iter_mut() {
                        k.bands = None;
                    }
                }
                if lo <= hi {
                    regions.push((lo, hi));
                    s.hull = Some(s.hull.map_or((lo, hi), |h| (h.0.min(lo), h.1.max(hi))));
                }
                self.forget_regions(r, s, &regions);
                if let Some(m) = s.members[slot].as_mut() {
                    m.range_on = true;
                }
            }
            ready_tuples.sort_unstable();
            ready_tuples.dedup();
            for tuple in ready_tuples {
                if s.members[slot].as_ref().is_some_and(|m| m.tuples.contains(&tuple)) {
                    continue;
                }
                self.activate_tuple(r, s, slot, tuple, range);
            }
        }
    }

    /// member `slot` に鍵の組 `tuple` を 1 つ足す (有効化の本体)。
    fn activate_tuple(&self, r: &impl CellReader, s: &mut Settled, slot: usize, tuple: Vec<u64>, range: Option<(u64, u64)>) {
        let known_before = s.tables[0].next as usize;
        let id = self.install(s, &tuple);
        let new_key = id as usize >= known_before;
        self.forget_stale(r, s, &tuple);
        let roots = self.walk(r, &tuple, range, &s.exists);
        if let Some(rk) = s.key(id)
            && rk.members.insert(slot)
        {
            rk.ivs = None;
            rk.bands = None;
        }
        let Settled { members, ready, keys, fresh, force, .. } = &mut *s;
        let Some(m) = members[slot].as_mut() else { return };
        m.root_keys.insert(id);
        m.tuples.push(tuple);
        if let Some(g) = m.grp.as_mut() {
            // 集計: 件数は鍵が持つ。 既にある鍵なら今の group を全部初回の報告に積む
            if let Ok(i) = keys.binary_search_by_key(&id, |k| k.id) {
                for &v in keys[i].groups.keys() {
                    g.changed.add(v);
                }
            }
            // 部分和の節 (1 段目) の entity にも印を付けて記録を作っておく。 根の評価は子の記録が
            // 無いと子を評価し直すだけで記録しない (記録は印を消費した時だけ書く) ので、 記録の無い
            // 1 段目の先は最初に書き換わった時に 「前が不明」 = 配下の根を全部評価し直す (live query の消費側で
            // 大きな市区町村の最初の都道府県変更が ms 級)。 登録の時に 1 回払っておく
            if let Some(c1) = self.partial {
                let mut ts: Vec<u32> = roots.iter().filter_map(|&e| r.ref_cell(self.nodes[c1].via, e)).collect();
                ts.sort_unstable();
                ts.dedup();
                self.push_marks(c1, ts);
            }
        } else if let Some(tk) = m.topk.as_mut() {
            // 上位 k 件: 境界 = 鍵の順序の k 番目、 先頭 k 個を初回の報告に積む (新しい鍵なら
            // 順序は空で、 候補を評価した時の遷移が境界を動かす)。 塊の family は集計と同じく 1 段目の
            // 先にも印を付けて記録を作る
            if let Some(c1) = self.order_part {
                let mut ts: Vec<u32> = roots.iter().filter_map(|&e| r.ref_cell(self.nodes[c1].via, e)).collect();
                ts.sort_unstable();
                ts.dedup();
                self.push_marks(c1, ts);
            }
            // 鍵を複数持つ member (In / 同じ形の Or) は鍵たちの順序の和の先頭 k 個。 足す前の先頭 k 個から
            // 押し出される分に印は要らない: 鍵を足すのは dormant の有効化 (settle の頭) だけで、 足す鍵の
            // 順序が空でないのは同じ有効化で足す鍵 (他の購読が持つ鍵) の時だけ = 足す前の先頭 k 個の印は
            // まだ poll されずに残っている (後から vocab に現れた text の鍵は必ず新しい鍵 = 順序は空)
            let first = OrderView::of_ids(keys, &m.root_keys).first_k(tk.k);
            tk.th = (first.len() == tk.k).then(|| first[tk.k - 1]);
            for x in first {
                m.note(slot, ready, x.1, false);
            }
        } else if !new_key {
            // 新しい鍵なら今その鍵の根は居ない — 候補を評価した時の遷移 (apply_root) が
            // この member に届く。 既にある鍵 (同じ条件の購読が他に居る / 居た) なら、 今その鍵を
            // 記録している根は遷移しないので、 次の settle で評価した根のうちこの member に居るものを
            // 初回の報告に積む (`Settled::fresh`)。 評価されるのは Column から引いた候補 (下で根に
            // 印を付ける) と、 記録が Column と違う根 = 経路のどこかに未処理の印がある根 (次の settle は
            // 答えが変わらなくても展開する、 `Settled::force`)。 Column から引いた候補だけで積むと、
            // 登録の直前に行って戻った書き込み (記録は変わらず展開もされない) の根が漏れる
            // (test `late_member_gets_roots_recorded_across_a_flip_and_back`)
            *force = true;
            if !fresh.contains(&slot) {
                fresh.push(slot);
            }
        }
        self.push_marks(0, roots);
    }

    /// `Exists` の集計の購読の差分を取り、 件数が `min` 以上の entity を更新する。 真偽の変わった entity を
    /// 節ごとに返す (その節で評価し直す)。 集計の family の lock はこの family の lock の中で取る
    /// (中身の `Exists` はさらに内側 = lock の順は入れ子の深さの順で、 輪にならない)。
    fn poll_exists(&self, r: &impl CellReader, s: &mut Settled) -> Vec<(usize, Vec<u32>)> {
        let ex = self.exists.lock();
        let mut out = Vec::new();
        for (i, ExistsSub { counts, node, mine, th }) in ex.iter().enumerate() {
            let mut flipped = Vec::new();
            for (g, a) in counts.poll_with(r) {
                // group は ref の列 (指している entity)、 値で結ぶ時は値 = その値を持つ entity 全部が動く
                let now = th.holds(a);
                if s.exists[i].has(g) != now {
                    s.exists[i].put(g, now);
                    match mine {
                        None => flipped.push(g as u32),
                        Some(m) => flipped.extend(r.pull(*m, g)),
                    }
                }
            }
            if !flipped.is_empty() {
                out.push((*node, flipped));
            }
        }
        out
    }

    /// この family と、 `Exists` の集計の購読 (入れ子も) が route を張る紐。
    fn all_himos(&self) -> Vec<u16> {
        let mut hs: Vec<u16> = self.routes.iter().map(|&(h, _)| h).collect();
        for x in self.exists.lock().iter() {
            hs.extend(x.counts.himos());
        }
        hs
    }

    /// 有効化 (`Exists` の集計の購読を先に)。
    fn seed(&self, r: &impl CellReader) {
        for x in self.exists.lock().iter() {
            x.counts.seed(r);
        }
        let mut s = self.settled.lock();
        self.activate(r, &mut s);
    }

    /// `Exists` の集計の購読に未 poll の変化がありうるか。
    fn exists_dirty(&self) -> bool {
        self.exists.lock().iter().any(|x| x.counts.is_dirty())
    }

    /// 印を消費して評価し直す。 深い節から: 答えが変わった entity を親へ展開、 根で集合を更新。
    fn settle(&self, r: &impl CellReader, s: &mut Settled) {
        // `Exists` の中身の件数が 0 ↔ 1 以上をまたいだ entity (有効化の候補も引くので先に)
        let ex_marks = self.poll_exists(r, s);
        self.activate(r, s);
        let force = std::mem::take(&mut s.force);
        let fresh = std::mem::take(&mut s.fresh);
        let mask = self.dirty.swap(0, Ordering::AcqRel);
        if mask == 0 && ex_marks.is_empty() {
            return;
        }
        let mut work: Vec<Vec<u32>> = vec![Vec::new(); self.nodes.len()];
        for (n, es) in ex_marks {
            work[n].extend(es);
        }
        let mut freed = Vec::new();
        let mut touched = Vec::new();
        let mut freed_gens: Vec<(u32, u32)> = Vec::new();
        // bit に移った印 (印が多い時) は shard の鍵の下では持ち替えるだけにして、 読み出すのは鍵を離してから (鍵の下で
        // 読むと、 その shard の書き手が行の鍵を持ったまま次の印で待つ)。 受け手: 節 0..n、 見直しの節 n、 解放 n + 1
        let n = self.nodes.len();
        let mut late: Vec<(usize, PageBits)> = Vec::new();
        for (i, sh) in self.pending.iter().enumerate() {
            if mask & (1 << i) == 0 {
                continue;
            }
            let mut p = sh.0.lock();
            // 見直しの節 (番兵、 `notice` の時だけある) は節の後ろ (dirty の bit はもう落としてある)
            for (k, m) in p.nodes.iter_mut().enumerate() {
                let (mut list, bits) = m.take_raw();
                let w = if k < n { &mut work[k] } else { &mut touched };
                if w.is_empty() {
                    *w = list;
                } else {
                    w.append(&mut list);
                }
                late.extend(bits.map(|b| (k, b)));
            }
            let (mut list, bits) = p.freed.take_raw();
            freed.append(&mut list);
            freed_gens.append(&mut p.freed_gens);
            late.extend(bits.map(|b| (n + 1, b)));
        }
        for (k, b) in late {
            let w = match k {
                k if k < n => &mut work[k],
                k if k == n => &mut touched,
                _ => &mut freed,
            };
            w.extend(b.iter());
        }
        if !touched.is_empty() {
            touched.sort_unstable();
            touched.dedup();
            for m in s.members.iter_mut().flatten() {
                if let Some(t) = m.touched.as_mut() {
                    for &e in &touched {
                        t.add(e);
                    }
                }
            }
        }
        if !freed_gens.is_empty() {
            for m in s.members.iter_mut().flatten() {
                if m.touched.is_some() {
                    for &(e, g) in &freed_gens {
                        m.touched_first.entry(e).and_modify(|x| *x = (*x).min(g)).or_insert(g);
                    }
                }
            }
        }
        // #731: 解放された entity (行が消えた場所)。 根でない節でも、 その場所を指していた ref は前の世代を指す ref (= 中身の無い行を
        // 指す ref、 `Family::eval_void`) に変わるので、 答えが変わらなくても親へ伝える (下の `changed`)
        let mut freed_sorted = freed.clone();
        freed_sorted.sort_unstable();
        freed_sorted.dedup();
        for e in freed {
            // 報告済みの根が解放された = 呼び手の持つ eid は別物になりうる。 今の鍵と違う
            // member の報告済みは、 鍵が変わった時点で left + changed を積まれている
            if let Some(i) = s.recs[0].key(e).and_then(|k| s.key_ids.binary_search(&k).ok()) {
                let Settled { keys, members, ready, .. } = &mut *s;
                for &slot in &keys[i].members {
                    if let Some(m) = members[slot]
                        .as_mut()
                        .filter(|m| m.reported.get(e) || m.keyed.as_ref().is_some_and(|k| k.reported.get(e) > 0))
                    {
                        m.note(slot, ready, e, true);
                    }
                }
            }
        }
        let always = self.expand_always.load(Ordering::Relaxed);
        let mode = match (self.range.is_some(), self.kind) {
            (false, _) => RootMode::Plain,
            (true, CarryKind::Range) => RootMode::Ranged,
            (true, CarryKind::Group) if self.keyed => RootMode::Keyed,
            (true, CarryKind::Group) => RootMode::Grouped,
            (true, CarryKind::Order(desc)) => RootMode::Ordered(desc),
        };
        // 根の子が 1 本なら、 その子の entity から逆引きした根は 「子の答え = その entity の新しい
        // 記録」 と分かっているので、 評価で ref と子の記録を読み直さない (会社 1 社の移転で配下
        // 数十万人が動く時、 1 人あたりの評価がほぼ根自身の条件だけになる)
        let single_child = (self.nodes[0].children.len() == 1).then(|| self.nodes[0].children[0]);
        // 根に範囲の穴 (年齢など) があって並びの索引があれば、 会社から社員を引く時に member の範囲の和の帯だけ読む
        // (範囲に当たらない社員は答えが偽のまま変わらない。 読んだ社員は今まで通り根の条件で評価する)
        let order_range = match (self.range, self.kind, self.partial, self.order_part, single_child) {
            (Some((0, key)), CarryKind::Range, None, None, Some(c)) if r.has_order(self.nodes[c].via, key) => {
                // 今の member の範囲でなく、 やめた member の分も入れた範囲から引く (`Settled::hull`)
                let all = s.members.iter().flatten().all(|m| m.range.is_some());
                s.hull.filter(|_| all).map(|(lo, hi)| (key, lo, hi))
            }
            _ => None,
        };
        let mut via_child: Vec<(Option<Ans>, u32, Vec<u32>)> = Vec::new();
        // 合計する列の今の値 (合計しない family では読まない)
        // 合計する列の値 + 1 (0 = 値が無い)。 `Settled::summand` もこの形で持つ
        let summand = |e: u32| self.sum.and_then(|h| r.cell(h, e)).map_or(0, |v| v + 1);
        let root_plain = self.nodes[0].local.is_empty() && self.nodes[0].holes.is_empty() && self.nodes[0].range.is_none();
        for &n in &self.order {
            let mut list = std::mem::take(&mut work[n]);
            list.sort_unstable();
            list.dedup();
            if n == 0 {
                let mut cache = KeyCache::default();
                for (ans, t, ents) in via_child.drain(..) {
                    let known = Some((single_child.unwrap_or(usize::MAX), ans));
                    // 根自身に条件も穴も無ければ答えは子の答えだけで決まる = 全員同じ
                    let same = root_plain.then(|| self.eval_known(r, s, 0, 0, known));
                    for e in ents {
                        let now = same.unwrap_or_else(|| self.eval_known(r, s, 0, e, known));
                        match (self.partial, self.order_part, mode) {
                            (Some(_), _, _) => s.apply_root_partial(e, now.map(|a| (a.0, t as u64)), now.map_or(0, |a| a.1), summand(e)),
                            (_, Some(_), RootMode::Ordered(desc)) => {
                                s.apply_root_order_part(e, now.map(|a| (a.0, t as u64)), now.map_or(0, |a| a.1), desc)
                            }
                            _ => s.apply_root_cached(e, now, summand(e), mode, &mut cache, &fresh),
                        }
                    }
                }
                // 印の付いた根 (ref や根の条件の紐が書かれた) は全部読み直し、 上の近道より後に
                // 当てる (逆引きの後に ref が書き換わった根は、 こちらの今の Column の答えが勝つ)。
                // 先に評価してから当てる: 根の評価は根の記録・鍵・member を読まないので、 当てる順は変わらない。 1 人ずつ
                // 評価と当てを交互にすると、 どちらも heap の別々の所を読みに行く待ちが 1 人ずつ直列に並ぶ (分けると各 loop が
                // 短くなり、 次の人の読みが前の人の待ちに重なる)。 評価の置き場は [`SETTLE_CHUNK`] 人ずつ (根の全員を置くと、
                // 登録の後の最初の poll や大きい書き込みの後に、 置き場が根の数だけ一時に膨らむ。 100 万人の行の購読で heap の峰
                // +9 MB・RSS の峰 +22 MB だった)
                if list.is_empty() {
                    continue;
                }
                let mut nows = std::mem::take(&mut s.nows);
                for chunk in list.chunks(SETTLE_CHUNK) {
                    nows.clear();
                    nows.extend(chunk.iter().map(|&e| (e, self.eval(r, s, 0, e))));
                    for &(e, now) in &nows {
                        match (self.partial.or(self.order_part), mode) {
                            (Some(c1), _) => {
                                let g = now.map_or(0, |a| a.1);
                                let t = now.and_then(|_| r.cell(self.nodes[c1].via, e));
                                let now = now.and_then(|a| Some((a.0, t?)));
                                match mode {
                                    RootMode::Ordered(desc) => s.apply_root_order_part(e, now, g, desc),
                                    _ => s.apply_root_partial(e, now, g, summand(e)),
                                }
                            }
                            (None, _) => s.apply_root_cached(e, now, summand(e), mode, &mut cache, &fresh),
                        }
                    }
                }
                nows.clear();
                s.nows = nows;
                continue;
            }
            let (parent, via, path) = (self.nodes[n].parent, self.nodes[n].via, self.on_path[n]);
            for e in list {
                let now = self.eval(r, s, n, e);
                let prev = rec_at(&s.recs, &s.vals, n, e);
                s.recs[n].set(e, now.map(|a| a.0));
                if path {
                    s.vals[n].put(e, now.map_or(0, |a| a.1 + 1));
                }
                // 範囲の値は帯が変わった時だけ運ぶ (帯の中の違いはどの member にも区別が付かない)。
                // 集計の部分和の節では group の値は運ばない (部分和を移す)
                let partial_node = self.partial == Some(n) || self.order_part == Some(n);
                let seen = s.seen_true.get_mut();
                let changed = match (prev, now) {
                    (Some(Some((pi, pv))), Some((ni, nv))) => {
                        pi != ni
                            || (path
                                && !partial_node
                                && if self.kind == CarryKind::Range { !s.slabs.same(pv, nv) } else { pv != nv })
                    }
                    (Some(None), None) => false,
                    // 記録が不明で今は偽: 真と読んだことが無ければ、 この entity の真に頼る根は居ない (親の答えは変わらない)
                    (None, None) => seen[n].get(e),
                    _ => true,
                } || (!freed_sorted.is_empty() && freed_sorted.binary_search(&e).is_ok());
                if now.is_some() {
                    seen[n].put(e, true);
                } else if always || force || changed {
                    // 下で親を引き直す = 頼っていた根は、 今の偽を記録から読んで評価し直される
                    seen[n].put(e, false);
                }
                if partial_node && let Some((_, nv)) = now {
                    match mode {
                        RootMode::Ordered(desc) => s.move_order(e, nv, desc),
                        _ => s.move_partial(e, nv),
                    }
                }
                if always || force || changed {
                    // 今の住人を指す ref (今の世代の値) で引いた親は、 子の答えが `now` と分かっている
                    let up = match order_range {
                        Some((key, lo, hi)) if parent == 0 && single_child == Some(n) => {
                            let mut up = Vec::new();
                            match r.order_arc_into(via, key, r.ref_val(e) as u32, lo, hi, false, &mut up) {
                                Some(_) => up,
                                None => r.pull(via, r.ref_val(e)),
                            }
                        }
                        _ => r.pull(via, r.ref_val(e)),
                    };
                    // #731: 前の世代を指す ref (消えた行を指したまま) の親は、 中身の無い行を指す ref に変わる = 子の答えを使わず評価し直す
                    let mut stale = Vec::new();
                    r.pull_ref_stale_into(via, e, &mut stale);
                    if parent == 0 && single_child == Some(n) {
                        via_child.push((now, e, up));
                    } else {
                        work[parent].extend(up);
                    }
                    work[parent].extend(stale);
                }
            }
        }
    }
}

/// 購読せずに条件を 1 回だけ評価する (`Engine::find_by`)。 枝 (`dnf` の結果) ごとに候補を
/// 数えて全条件で評価し、 和を取る。
pub(crate) fn find_once(r: &impl CellReader, branches: Vec<Vec<LivePred>>) -> Vec<u32> {
    let mut out: Vec<u32> = branches.into_iter().flat_map(|b| find_branch(r, b)).collect();
    out.sort_unstable();
    out.dedup();
    out
}

fn find_branch(r: &impl CellReader, preds: Vec<LivePred>) -> Vec<u32> {
    let (sig, mut flats, key) = canonical(preds, None);
    let specs = number_exists(&mut flats);
    let fam = Family::new(0, sig, flats, Vec::new(), &[]);
    let Some(tuples) = resolve(r, &key) else { return Vec::new() };
    let range = range_of(&key);
    let mut s = Settled::new(&fam.nodes.iter().map(|x| x.key_len).collect::<Vec<_>>());
    // `Exists`: 中身を満たす entity を 1 回引き、 それが指している entity (値で結ぶ時はその値) ごとに数えて、
    // `min` 以上の group に印
    s.exists = specs
        .into_iter()
        .map(|(via, mine, th, preds)| {
            let kids = dnf(preds).map(|bs| find_once(r, bs)).unwrap_or_default();
            // (group, 和の列の値 + 1 (0 = 値が無い))
            let mut gs: Vec<(u64, u64)> = kids
                .into_iter()
                .filter_map(|x| {
                    let g = match mine {
                        None => r.ref_cell(via, x).map(u64::from),
                        Some(_) => r.cell(via, x),
                    }?;
                    Some((g, th.sum_himo().and_then(|h| r.cell(h, x)).map_or(0, |v| v + 1)))
                })
                .collect();
            gs.sort_unstable();
            let mut b = ExSet::new(mine.is_some());
            for run in gs.chunk_by(|a, b| a.0 == b.0) {
                if th.holds(agg_of(run.iter().map(|x| x.1))) {
                    b.put(run[0].0, true);
                }
            }
            b
        })
        .collect();
    if let Some((lo, hi)) = range {
        s.slabs.add(lo, hi);
    }
    let mut root_keys: Vec<u32> = tuples.iter().map(|t| fam.install(&mut s, t)).collect();
    root_keys.sort_unstable();
    root_keys.dedup();
    let probe = Member::probe(&root_keys, range, None);
    let mut roots: Vec<u32> = tuples.iter().flat_map(|t| fam.walk(r, t, range, &s.exists)).collect();
    roots.sort_unstable();
    roots.dedup();
    roots.into_iter().filter(|&e| probe(e, fam.eval(r, &s, 0, e))).collect()
}

type Route = (Arc<Family>, usize);

/// route と family の一覧。 登録・解除のたびに作り直して差し替え (copy-on-write)、 書き込み側は
/// epoch で読む — 書き込みごとに共有の lock (RwLock の read も共有の counter への RMW) を取ると、
/// 書き手が多い時にその cache line を取り合う。
#[derive(Clone, Default)]
struct Snapshot {
    /// himo_id → その紐に印を付ける (family, 節)。
    routes: Vec<Vec<Route>>,
    /// 登録中の全 family (形の照合と entity 解放の通知用)。
    families: Vec<Arc<Family>>,
}

/// engine 1 個につき 1 つ。 himo_id → その紐を条件に含む (family, 節)。
pub(crate) struct LiveRegistry {
    /// 登録中の family 数。 0 なら touch は即 return (書き込み hot path のコスト = これ 1 回)。
    active: AtomicUsize,
    /// 今の [`Snapshot`] (null = まだ登録が無い)。
    snap: epoch::Atomic<Snapshot>,
    /// 登録・解除 (snapshot の作り直し) を 1 本ずつにする。
    edit: Mutex<()>,
    /// 枝の差分を積んだが呼び手にまだ渡していない `Or` の購読 (`count` などが積んだ分。
    /// `poll_group` が拾う)。
    ready_unions: Mutex<Vec<Arc<Union>>>,
    next_id: AtomicUsize,
    next_member_id: std::sync::atomic::AtomicU64,
    /// [`LiveGroup`] の id (1 から、 0 = どこにも入っていない)。
    next_group: AtomicU64,
    /// poll が返す EntityId の peer prefix (`Engine::set_peer_id` が追従させる)。
    peer: AtomicU32,
    /// #731: 場所ごとの世代 (engine と共有)。 差分・集合の出口で eid に世代を付ける。
    gens: Arc<crate::generation::Generations>,
    /// #381: 外した購読が押さえていた辞書の番号。 engine が `take_unpins` で取り出して返す。
    unpins: Mutex<Vec<u32>>,
    /// 並びの索引 (`Engine::declare_order`)。 via の紐 1 本に 1 つまで、 全部で [`MAX_ORDERS`] まで。 枠は足すだけ (外す時は
    /// 索引に `retired` を立てるだけで、 枠も中身も閉じるまで残す) なので、 読み手 (全部の書き込みの `order_note`、 購読の
    /// 読み) は `n_orders` までを lock なしで読む (共有の数を書き換えない = 書き手が何本居ても cache line を奪い合わない)。
    /// 足す / 外すのは `orders_add` の下で、 足す時は置いてから `n_orders` を Release で進める。
    orders: [std::sync::OnceLock<Box<crate::order_index::OrderIndex>>; MAX_ORDERS],
    n_orders: AtomicUsize,
    /// 自動の並び ([`crate::deck_spin`])。 最初に要る時に作る。
    pub(crate) spin: std::sync::OnceLock<Box<crate::deck_spin::SpinReg>>,
    orders_add: Mutex<()>,
}

/// 並びの索引の上限 (via の紐 1 本に 1 つなので、 ref の紐の数より多くは要らない)。 外した索引も、 閉じるまで枠を使う。
pub(crate) const MAX_ORDERS: usize = 64;

impl Drop for LiveRegistry {
    fn drop(&mut self) {
        // SAFETY: &mut self = 他に snapshot を読んでいる thread は無い
        unsafe {
            let s = self.snap.load(Ordering::Relaxed, epoch::unprotected());
            if !s.is_null() {
                drop(s.into_owned());
            }
        }
    }
}

impl LiveRegistry {
    /// #381: 外した購読が押さえていた辞書の番号を取り出す (engine が返す)。
    pub(crate) fn take_unpins(&self) -> Vec<u32> {
        let mut u = self.unpins.lock();
        if u.is_empty() { Vec::new() } else { std::mem::take(&mut *u) }
    }

    /// #385: まだ居る購読が押さえている辞書の番号を全部取り出す (engine が閉じる時に返し、 参照数を cell の数だけにして
    /// file に残す)。 取り出した購読は以後何も押さえていない扱い (外しても返さない)。
    pub(crate) fn drain_pins(&self) -> Vec<u32> {
        let mut out = Vec::new();
        for f in self.families() {
            let mut s = f.settled.lock();
            for m in s.members.iter_mut().flatten() {
                out.append(&mut m.pins);
            }
        }
        out
    }

    #[cfg(test)]
    pub(crate) fn new(peer: u32) -> Self {
        Self::new_with(peer, Arc::new(crate::generation::Generations::off()))
    }

    /// #731: engine の場所ごとの世代 (`gens`) を見る registry (出口で eid に世代を付ける)。
    pub(crate) fn new_with(peer: u32, gens: Arc<crate::generation::Generations>) -> Self {
        Self {
            gens,
            active: AtomicUsize::new(0),
            snap: epoch::Atomic::null(),
            edit: Mutex::new(()),
            ready_unions: Mutex::new(Vec::new()),
            next_id: AtomicUsize::new(0),
            next_member_id: std::sync::atomic::AtomicU64::new(0),
            next_group: AtomicU64::new(1),
            peer: AtomicU32::new(peer),
            unpins: Mutex::new(Vec::new()),
            orders: std::array::from_fn(|_| std::sync::OnceLock::new()),
            n_orders: AtomicUsize::new(0),
            spin: std::sync::OnceLock::new(),
            orders_add: Mutex::new(()),
        }
    }

    /// 並びの索引を足す。 同じ via の索引が既にあれば、 key と目盛りが同じなら何もしない、 違えば古い方を外して足す
    /// (置き換え)。 [`MAX_ORDERS`] を超えるのは Err (古い宣言はそのまま)。 戻り値は足したか。
    pub(crate) fn add_order(&self, o: crate::order_index::OrderIndex) -> Result<bool, String> {
        let _g = self.orders_add.lock();
        let old = self.orders().find(|x| x.via == o.via);
        if old.is_some_and(|x| x.key == o.key && x.declared() == o.declared()) {
            return Ok(false);
        }
        let n = self.n_orders.load(Ordering::Acquire);
        if n == MAX_ORDERS {
            return Err(format!("too many orders (max {MAX_ORDERS}, retired ones included until the engine is reopened)"));
        }
        // 外すのは足せると決まってから。 外してから足すまでの間の読み手は索引を見つけず、 普通の逆引きを使う
        if let Some(x) = old {
            x.retire();
        }
        // `orders_add` の下なので n 番はまだ空
        let _ = self.orders[n].set(Box::new(o));
        self.n_orders.store(n + 1, Ordering::Release);
        Ok(true)
    }

    /// via の紐の並びの索引を外す。 外したか (無ければ false)。
    pub(crate) fn remove_order(&self, via: u16) -> bool {
        let _g = self.orders_add.lock();
        self.orders().find(|x| x.via == via).inspect(|x| x.retire()).is_some()
    }

    /// 並びの索引が 1 つでもあるか (書き込みの速い道。 外した索引も数える)。
    #[inline]
    pub(crate) fn has_orders(&self) -> bool {
        self.n_orders.load(Ordering::Acquire) != 0
    }

    /// 今の (外していない) 並びの索引 (lock なし)。
    #[inline]
    pub(crate) fn orders(&self) -> impl Iterator<Item = &crate::order_index::OrderIndex> {
        let n = self.n_orders.load(Ordering::Acquire);
        self.orders[..n].iter().filter_map(|o| o.get().map(|b| &**b)).filter(|o| !o.is_retired())
    }

    /// (via, key) の並びの索引。
    #[inline]
    pub(crate) fn order_for(&self, via: u16, key: u16) -> Option<&crate::order_index::OrderIndex> {
        self.orders().find(|o| o.via == via && o.key == key)
    }

    /// 紐 `himo` (via か key) が書かれたら置き直す並びの索引。
    #[inline]
    pub(crate) fn orders_on(&self, himo: u16) -> impl Iterator<Item = &crate::order_index::OrderIndex> {
        self.orders().filter(move |o| o.via == himo || o.key == himo)
    }

    /// #731: 場所ごとの世代 (engine と共有)。
    #[inline]
    pub(crate) fn gens(&self) -> &crate::generation::Generations {
        &self.gens
    }

    /// #899: 同じ世代の共有の参照 (Ref の紐の円柱が場所の bit を読む、 `HimoStore::attach_generations`)。
    #[inline]
    pub(crate) fn gens_arc(&self) -> &Arc<crate::generation::Generations> {
        &self.gens
    }

    /// #731: アプリに渡す出口 (peer と場所の世代)。
    #[inline]
    pub(crate) fn exit(&self) -> Exit<'_> {
        Exit::App { peer: self.peer.load(Ordering::Acquire), gens: &self.gens }
    }

    pub(crate) fn set_peer(&self, peer: u32) {
        self.peer.store(peer, Ordering::Release);
    }

    /// 今の snapshot を `f` に渡す。
    #[inline]
    fn with_snap<T>(&self, f: impl FnOnce(&Snapshot) -> T) -> Option<T> {
        let guard = epoch::pin();
        let s = self.snap.load(Ordering::Acquire, &guard);
        // SAFETY: snapshot は Owned から作って差し替え、 古いものは defer_destroy で guard の
        // 外まで生きる
        unsafe { s.as_ref() }.map(f)
    }

    /// 登録中の全 family。
    fn families(&self) -> Vec<Arc<Family>> {
        self.with_snap(|s| s.families.clone()).unwrap_or_default()
    }

    /// snapshot を作り直して差し替える (`edit` を持って呼ぶ)。
    fn replace_snap(&self, f: impl FnOnce(&mut Snapshot)) {
        let guard = epoch::pin();
        let cur = self.snap.load(Ordering::Acquire, &guard);
        // SAFETY: with_snap と同じ
        let mut next = unsafe { cur.as_ref() }.cloned().unwrap_or_default();
        f(&mut next);
        let old = self.snap.swap(epoch::Owned::new(next), Ordering::AcqRel, &guard);
        if !old.is_null() {
            // SAFETY: 差し替え済み = 以後この snapshot を新しく読む thread は無い
            unsafe { guard.defer_destroy(old) };
        }
    }

    /// Column の `(himo_id, eid)` を書き換えた **後** (himo の write_lock を離した後 / 門を出た後 / 値の鍵を離した後) に呼ぶ。
    /// 評価はしない — 印を付けるだけ。
    #[inline]
    pub(crate) fn touch(&self, himo_id: u16, eid: u32) {
        if self.active.load(Ordering::Acquire) == 0 {
            return;
        }
        self.touch_slow(himo_id, eid);
    }

    #[cold]
    fn touch_slow(&self, himo_id: u16, eid: u32) {
        self.with_snap(|s| {
            if let Some(fams) = s.routes.get(himo_id as usize) {
                for (f, node) in fams {
                    f.mark(*node, eid);
                }
            }
        });
    }

    /// entity の slot を解放した **後** に呼ぶ (slot 再利用の検出用)。
    ///
    /// `row_gen` = 消えた行の世代 (世代を持つ DB の時)。 見直しの購読 ([`TouchedLiveQuery`]) が `touched` にアプリの持つ eid を出すのに使う。
    #[inline]
    pub(crate) fn freed(&self, eid: u32, row_gen: Option<u32>) {
        if self.active.load(Ordering::Acquire) == 0 {
            return;
        }
        self.with_snap(|s| {
            for f in &s.families {
                f.mark_freed(eid, row_gen);
            }
        });
    }

    /// #731: v15 に移る時、 v14 の間に消えた場所 `eid` の世代を上げる前に呼ぶ (その場所の消えた行の世代 = `row_gen`)。 見直しの購読だけが
    /// 覚える (解放の印は v14 の間に付けてある)。
    pub(crate) fn note_gen(&self, eid: u32, row_gen: u32) {
        if self.active.load(Ordering::Acquire) == 0 {
            return;
        }
        self.with_snap(|s| {
            for f in &s.families {
                f.note_gen(eid, row_gen);
            }
        });
    }

    /// 購読を登録する (登録手順の 1 段目、 module doc 参照)。 同じ形の family があればそこに
    /// member として加わり、 無ければ family を作って route に載せる。 barrier と初期候補は
    /// 呼び手 (engine) がこの後にやる。
    ///
    /// `expand_always` (ablation / 計測用) の購読は、 同じ形でも既定の購読とは別の family になる。
    pub(crate) fn register(self: &Arc<Self>, preds: Vec<LivePred>, expand_always: bool) -> LiveQuery {
        let id = self.next_member_id.fetch_add(1, Ordering::Relaxed);
        let (family, slot) = self.register_member(id, preds, None, expand_always, None, None);
        LiveQuery { kind: Kind::One { family, slot }, id, registry: self.clone() }
    }

    /// [`TouchedLiveQuery`] の中身の購読を登録する: `preds` (group の側の条件) の family に、 見直しの節を足す。 `notice` =
    /// 書かれたら根の entity を見直しに積む紐 (昇順・重複なし)。 見直しの節は family の形に入るので、 見直しの紐の違う購読や
    /// 普通の購読とは family を共有しない。
    pub(crate) fn register_touched(self: &Arc<Self>, preds: Vec<LivePred>, notice: &[u16]) -> LiveQuery {
        let id = self.next_member_id.fetch_add(1, Ordering::Relaxed);
        let (mut sig, flats, key) = canonical(preds, None);
        // 先頭は普通の購読の expand_always (0 / 1) と同じ場所。 2 = 見直しの節あり
        sig.insert(0, 2);
        sig.push(notice.len() as u64);
        sig.extend(notice.iter().map(|&h| h as u64));
        let (family, slot) = self.register_alts(id, sig, flats, vec![key], false, None, None, notice);
        LiveQuery { kind: Kind::One { family, slot }, id, registry: self.clone() }
    }

    /// 上位 k 件の購読を登録する: `branches` (`Or` 展開済み) の結果を `order` (ref の道 + 紐 + 降順か)
    /// で並べた先頭 `limit` 件。 枝は全部同じ形であること (鍵を複数持つ 1 つの member に束ね、 鍵たちの
    /// 順序の和の先頭 k 個を持つ)。 形の違う枝があれば Err。
    pub(crate) fn register_top(
        self: &Arc<Self>,
        branches: Vec<Vec<LivePred>>,
        order: (Vec<u16>, u16, bool),
        limit: usize,
    ) -> Result<LiveQuery, String> {
        let (sig, flats, alts) = one_shape(branches, (order.0, order.1, HoleVal::Order(order.2)), "subscribe_top")?;
        let id = self.next_member_id.fetch_add(1, Ordering::Relaxed);
        let (family, slot) = self.register_alts(id, sig, flats, alts, false, None, Some(limit), &[]);
        Ok(LiveQuery { kind: Kind::One { family, slot }, id, registry: self.clone() })
    }

    /// 集計の購読を登録する: `branches` (`Or` 展開済み) の結果を `group` (ref の道 + 紐) の値ごとに
    /// 数える。 枝は全部同じ形であること (鍵を複数持つ 1 つの member に束ねる — 根の鍵は 1 つなので
    /// group の件数は鍵ごとの和)。 形の違う枝があれば Err。
    /// `sum` = 根の列 (group ごとに値の和も持つ、 [`LiveCounts::poll_sums`])。
    pub(crate) fn register_counts(
        self: &Arc<Self>,
        branches: Vec<Vec<LivePred>>,
        group: (Vec<u16>, u16),
        sum: Option<u16>,
    ) -> Result<LiveCounts, String> {
        let carry = HoleVal::Group(sum.map_or(0, |h| h as u32 + 1));
        let (sig, flats, alts) = one_shape(branches, (group.0, group.1, carry), "subscribe_counts")?;
        let id = self.next_member_id.fetch_add(1, Ordering::Relaxed);
        let (family, slot) = self.register_alts(id, sig, flats, alts, false, None, None, &[]);
        Ok(LiveCounts { family, slot, id, registry: self.clone(), handed: Default::default() })
    }

    /// 鍵付きの購読を登録する: `branches` の結果を、 各 entity の `key` (ref の道 + 紐) の値と一緒に持つ。
    /// 枝は全部同じ形であること (`register_counts` と同じ)。
    pub(crate) fn register_keyed(self: &Arc<Self>, branches: Vec<Vec<LivePred>>, key: (Vec<u16>, u16)) -> Result<LiveKeyed, String> {
        let (sig, flats, alts) = one_shape(branches, (key.0, key.1, HoleVal::Group(KEYED)), "subscribe_keyed")?;
        let id = self.next_member_id.fetch_add(1, Ordering::Relaxed);
        let (family, slot) = self.register_alts(id, sig, flats, alts, false, None, None, &[]);
        Ok(LiveKeyed { family, slot, id, registry: self.clone() })
    }

    /// `Or` の購読を登録する。 形 (と範囲の穴の範囲) が同じ枝は鍵を複数持つ 1 つの member に束ね
    /// (`city = A OR city = B` = 鍵 2 つの member 1 つ = AND の購読と同じコスト)、 束ねた member が
    /// 2 つ以上なら、 member の差分を積む [`Union`] にする。
    pub(crate) fn register_any(self: &Arc<Self>, branches: Vec<Vec<LivePred>>, expand_always: bool) -> LiveQuery {
        let id = self.next_member_id.fetch_add(1, Ordering::Relaxed);
        // (形, 条件, 範囲, 鍵の選択肢)
        type Group = (Vec<u64>, Vec<Flat>, Option<(u64, u64)>, Vec<Vec<HoleVal>>);
        let mut groups: Vec<Group> = Vec::new();
        for b in branches {
            let (mut sig, flats, key) = canonical(b, None);
            sig.insert(0, expand_always as u64);
            let rg = range_of(&key);
            match groups.iter_mut().find(|g| g.0 == sig && g.2 == rg) {
                Some(g) => g.3.push(key),
                None => groups.push((sig, flats, rg, vec![key])),
            }
        }
        if groups.len() == 1 {
            let (sig, flats, _, alts) = groups.pop().unwrap_or_default();
            let (family, slot) = self.register_alts(id, sig, flats, alts, expand_always, None, None, &[]);
            return LiveQuery { kind: Kind::One { family, slot }, id, registry: self.clone() };
        }
        let n = groups.len();
        let u = Arc::new_cyclic(|w| Union {
            id,
            branches: groups
                .into_iter()
                .enumerate()
                .map(|(i, (sig, flats, _, alts))| {
                    let bid = self.next_member_id.fetch_add(1, Ordering::Relaxed);
                    self.register_alts(bid, sig, flats, alts, expand_always, Some((w.clone(), i)), None, &[])
                })
                .collect(),
            state: Mutex::new(UnionState::new(n)),
            group: AtomicU64::new(0),
        });
        LiveQuery { kind: Kind::Any(u), id, registry: self.clone() }
    }

    fn register_member(
        self: &Arc<Self>,
        id: u64,
        preds: Vec<LivePred>,
        carry: Option<(Vec<u16>, u16, HoleVal)>,
        expand_always: bool,
        union: Option<(std::sync::Weak<Union>, usize)>,
        limit: Option<usize>,
    ) -> (Arc<Family>, usize) {
        let (mut sig, flats, key) = canonical(preds, carry);
        sig.insert(0, expand_always as u64);
        self.register_alts(id, sig, flats, vec![key], expand_always, union, limit, &[])
    }

    /// 形 `sig` の family (無ければ作る) に、 鍵の選択肢 `alts` の member を加える。
    #[allow(clippy::too_many_arguments)]
    fn register_alts(
        self: &Arc<Self>,
        id: u64,
        sig: Vec<u64>,
        flats: Vec<Flat>,
        alts: Vec<Vec<HoleVal>>,
        expand_always: bool,
        union: Option<(std::sync::Weak<Union>, usize)>,
        limit: Option<usize>,
        notice: &[u16],
    ) -> (Arc<Family>, usize) {
        let mut flats = flats;
        let specs = number_exists(&mut flats);
        // `Exists` の中身の集計の購読は edit lock の外で作る (作るのも edit lock を取る)。 同じ形の family が
        // 既にあって使わなかった分は、 edit lock を離してから drop する
        let mut exists: Vec<LiveCounts> = specs
            .into_iter()
            .map(|(via, _, th, preds)| {
                let branches = dnf(preds).expect("Exists の中身は dnf (check_exists) で検査済み");
                self.register_counts(branches, (Vec::new(), via), th.sum_himo()).expect("check_exists で検査済み")
            })
            .collect();
        let (family, slot) = self.register_alts_locked(id, sig, flats, &mut exists, alts, expand_always, union, limit, notice);
        drop(exists);
        (family, slot)
    }

    #[allow(clippy::too_many_arguments)]
    fn register_alts_locked(
        &self,
        id: u64,
        sig: Vec<u64>,
        flats: Vec<Flat>,
        exists: &mut Vec<LiveCounts>,
        alts: Vec<Vec<HoleVal>>,
        expand_always: bool,
        union: Option<(std::sync::Weak<Union>, usize)>,
        limit: Option<usize>,
        notice: &[u16],
    ) -> (Arc<Family>, usize) {
        let _edit = self.edit.lock();
        let family = match self.families().into_iter().find(|f| f.sig == sig) {
            Some(f) => f,
            None => {
                let ex = std::mem::take(exists);
                let f = Arc::new(Family::new(self.next_id.fetch_add(1, Ordering::Relaxed) as u64, sig, flats, ex, notice));
                f.expand_always.store(expand_always, Ordering::Relaxed);
                self.replace_snap(|s| {
                    for &(h, node) in &f.routes {
                        let h = h as usize;
                        if s.routes.len() <= h {
                            s.routes.resize_with(h + 1, Vec::new);
                        }
                        s.routes[h].push((f.clone(), node));
                    }
                    s.families.push(f.clone());
                });
                // route を載せてから active を上げる (Release)。 touch は active (Acquire) →
                // snapshot (Acquire) の順なので、 active を見た touch は必ずこの route を見る。
                self.active.fetch_add(1, Ordering::Release);
                f
            }
        };
        let slot = family.add_member(id, alts, union, limit);
        (family, slot)
    }

    /// group `gid` の購読のうち、 前回から出入りのあったものの差分 (`(id, 差分)`、 id 昇順)。 他の
    /// group / どこにも入っていない購読の差分は取り出さずに残す。
    pub(crate) fn poll_group(&self, r: &impl CellReader, gid: u64) -> Vec<(u64, LiveDelta)> {
        let peer = self.exit();
        let fams = self.families();
        let mut out = Vec::new();
        // `Or` の枝の差分 (呼び手でなく枝の購読に積む — Or の購読がどの group でも枝は積んでおく)
        let mut branch: Vec<(Arc<Union>, usize, LiveDelta)> = Vec::new();
        for f in fams {
            let mut guard = f.settled.lock();
            f.settle(r, &mut guard);
            let Settled { recs, vals, members, ready, opart, order_view, .. } = &mut *guard;
            out.reserve(ready.len());
            // 先に各 member の報告済みの集合を、 最初の印の entity の所まで読んでおく (集合は heap を 2 段たどるので、 member を 1 つ
            // ずつ取り出すと、 その待ちが member の数だけ直列に並ぶ。 読むだけの短い loop なら待ちが重なる)
            let mut touch = false;
            for &slot in ready.iter() {
                if let Some(m) = members[slot].as_ref()
                    && let Some(&e) = m.changed.list.first()
                {
                    touch ^= m.reported.get(e);
                }
            }
            std::hint::black_box(touch);
            for slot in std::mem::take(ready) {
                let Some(m) = members[slot].as_mut() else { continue };
                let union = m.union.as_ref().map(|(w, i)| (w.upgrade(), *i));
                if union.is_none() && m.group != gid {
                    // 別の持ち主の購読: 印は残したまま (queued のまま) ready に戻す
                    ready.push(slot);
                    continue;
                }
                let d = m.drain(|e| view_at(recs, vals, opart, *order_view, e), if union.is_some() { Exit::Raw } else { peer });
                match union {
                    Some((Some(u), i)) if !d.is_empty() => branch.push((u, i, d)),
                    Some(_) => {}
                    None if !d.is_empty() => out.push((m.id, d)),
                    None => {}
                }
            }
        }
        // family の lock を離してから Or の購読の lock を取る (Or 側は Or → family の順に取らない)
        let (mine, others): (Vec<Arc<Union>>, Vec<Arc<Union>>) =
            std::mem::take(&mut *self.ready_unions.lock()).into_iter().partition(|u| u.group.load(Ordering::Acquire) == gid);
        self.ready_unions.lock().extend(others);
        branch.extend(mine.into_iter().map(|u| (u, 0, LiveDelta::default())));
        branch.sort_by_key(|(u, _, _)| u.id);
        let mut i = 0;
        while i < branch.len() {
            let u = branch[i].0.clone();
            let mut st = u.state.lock();
            while i < branch.len() && branch[i].0.id == u.id {
                st.absorb(branch[i].1, std::mem::take(&mut branch[i].2));
                i += 1;
            }
            if u.group.load(Ordering::Acquire) != gid {
                // 積んだ枝の差分は別の持ち主の Or の購読のもの: その poll / group に届くよう載せておく
                if !st.changed.is_empty() && !st.queued {
                    st.queued = true;
                    self.ready_unions.lock().push(u.clone());
                }
                continue;
            }
            let d = st.drain(peer);
            if !d.is_empty() {
                out.push((u.id, d));
            }
        }
        sort_by_id(out)
    }

    fn unregister(&self, family: &Arc<Family>, slot: usize) {
        let dead = {
            let _edit = self.edit.lock();
            if family.remove_member(slot, &self.unpins) > 0 {
                return;
            }
            self.replace_snap(|s| {
                for fs in s.routes.iter_mut() {
                    fs.retain(|(f, _)| f.id != family.id);
                }
                s.families.retain(|f| f.id != family.id);
            });
            self.active.fetch_sub(1, Ordering::Release);
            std::mem::take(&mut *family.exists.lock())
        };
        // `Exists` の集計の購読の解除は edit lock を取るので、 離してから
        drop(dead);
    }
}

/// `(id, 差分)` を id の昇順に。 要素は 56 B あるので、 (id, 添字) の組を整列してから並べ替える (要素ごと整列すると、 購読 1 万本の
/// 100 件まとめで 1 書き込みあたり 0.03 µs かかっていた)。
fn sort_by_id(out: Vec<(u64, LiveDelta)>) -> Vec<(u64, LiveDelta)> {
    if out.is_sorted_by_key(|(id, _)| *id) {
        return out;
    }
    let mut ord: Vec<(u64, u32)> = out.iter().enumerate().map(|(i, (id, _))| (*id, i as u32)).collect();
    ord.sort_unstable();
    let mut slots: Vec<Option<(u64, LiveDelta)>> = out.into_iter().map(Some).collect();
    ord.into_iter().filter_map(|(_, i)| slots[i as usize].take()).collect()
}

/// `Or` の購読: 枝 (AND の購読、 family の member) の差分を積んで、 どれかの枝に居る entity の
/// 集合を持つ。 枝ごとに枝に居る entity を持ち、 どの枝にも居ない ↔ どれかに居る をまたいだら出入り。
///
/// 枝の差分は枝の member の報告状態として 1 回だけ流れる (このこちら側で積む)。 同じ枝の差分に
/// 同じ eid が removed と added の両方で来たら (枝で出て入り直した = slot 再利用など)、 この購読
/// でも出て入り直したとして扱う。
pub(crate) struct Union {
    id: u64,
    branches: Vec<(Arc<Family>, usize)>,
    state: Mutex<UnionState>,
    /// 入っている [`LiveGroup`] の id (0 = どこにも)。
    group: AtomicU64,
}

struct UnionState {
    /// 枝ごと: 枝の報告状態で枝に居る entity (枝の差分を積んだもの)。 entity ごとの数を配列で
    /// 持つと entity 空間の広さに比例する (結果が散らばると購読 1 本で page を全部確保する) —
    /// 疎な集合を枝の数だけ持てば結果の大きさに比例する。
    branches: Vec<Bits>,
    /// どれかの枝に居る entity の数。
    size: usize,
    reported: Bits,
    /// #731: 渡した eid の世代 (0 は持たない)。
    reported_gen: GenMap,
    left: Marks,
    changed: Marks,
    /// `LiveRegistry::ready_unions` に載っているか。
    queued: bool,
    /// 渡した差分の記録 (版付き。 [`LiveQuery::poll_since`])。
    log: DeltaLog<LiveDelta>,
}

impl UnionState {
    fn new(n: usize) -> Self {
        UnionState {
            branches: (0..n).map(|_| Bits::default()).collect(),
            size: 0,
            reported: Bits::default(),
            reported_gen: GenMap::new(),
            left: Marks::default(),
            changed: Marks::default(),
            queued: false,
            log: DeltaLog::off(),
        }
    }

    /// どれかの枝に居るか。
    #[inline]
    fn has(&self, e: u32) -> bool {
        self.branches.iter().any(|b| b.get(e))
    }

    /// 枝 `b` の差分 (eid は local) を積む。
    fn absorb(&mut self, b: usize, d: LiveDelta) {
        let (mut ai, mut ri) = (0, 0);
        // 同じ枝で removed と added の両方 = 出て入り直した (両方昇順)
        while ai < d.added.len() && ri < d.removed.len() {
            match d.added[ai].cmp(&d.removed[ri]) {
                std::cmp::Ordering::Less => ai += 1,
                std::cmp::Ordering::Greater => ri += 1,
                std::cmp::Ordering::Equal => {
                    self.left.add(d.added[ai] as u32);
                    ai += 1;
                    ri += 1;
                }
            }
        }
        for (list, on) in [(&d.removed, false), (&d.added, true)] {
            for &e in list {
                let e = e as u32;
                let was = self.has(e);
                self.branches[b].put(e, on);
                let now = self.has(e);
                if was != now {
                    if now {
                        self.size += 1;
                    } else {
                        self.size -= 1;
                    }
                }
                self.changed.add(e);
            }
        }
    }

    fn drain(&mut self, peer: Exit<'_>) -> LiveDelta {
        self.queued = false;
        let branches = &self.branches;
        let d = drain_marks(
            &mut self.changed,
            &mut self.left,
            &mut self.reported,
            &mut self.reported_gen,
            |e| branches.iter().any(|b| b.get(e)),
            peer,
        );
        self.log.record_delta(&d);
        d
    }

    /// どれかの枝に居る entity (昇順)。
    fn members(&self) -> Vec<u32> {
        let mut out: Vec<u32> = self.branches.iter().flat_map(|b| b.iter()).collect();
        out.sort_unstable();
        out.dedup();
        out
    }
}

impl Union {
    /// 枝を全部 settle して差分を積む。 family の lock と自分の lock を同時に持たない
    /// (`poll_group` は family → 自分 の順に取るので、 逆順に重ねると deadlock)。
    fn settle(self: &Arc<Self>, r: &impl CellReader) -> parking_lot::MutexGuard<'_, UnionState> {
        let mut ds = Vec::with_capacity(self.branches.len());
        for (i, (f, slot)) in self.branches.iter().enumerate() {
            let mut g = f.settled.lock();
            f.settle(r, &mut g);
            let Settled { recs, vals, members, opart, order_view, .. } = &mut *g;
            if let Some(m) = members[*slot].as_mut() {
                ds.push((i, m.drain(|e| view_at(recs, vals, opart, *order_view, e), Exit::Raw)));
            }
        }
        let mut st = self.state.lock();
        for (i, d) in ds {
            st.absorb(i, d);
        }
        st
    }

    fn is_dirty(&self) -> bool {
        self.branches.iter().any(|(f, slot)| f.member_dirty(*slot)) || !self.state.lock().changed.is_empty()
    }
}

enum Kind {
    /// AND の購読 = family の member 1 つ。
    One { family: Arc<Family>, slot: usize },
    /// `Or` を含む購読。
    Any(Arc<Union>),
}

/// 登録済みの live query。 drop で購読解除。
///
/// 評価は engine の索引を引くので、 読み出し系 (`poll` / `count` / `contains` / `members`)
/// は購読した engine を引数に取る (schema 層の `LiveQuery` は engine を抱えていて引数不要)。
/// engine を借用しないので struct に入れて持ち回れる。 `Send + Sync`。
pub struct LiveQuery {
    kind: Kind,
    id: u64,
    registry: Arc<LiveRegistry>,
}

impl LiveQuery {
    fn parts(&self) -> Vec<(&Arc<Family>, usize)> {
        match &self.kind {
            Kind::One { family, slot } => vec![(family, *slot)],
            Kind::Any(u) => u.branches.iter().map(|(f, s)| (f, *s)).collect(),
        }
    }

    /// 条件に出てくる全ての紐 (engine の barrier 用)。
    pub(crate) fn himos(&self) -> Vec<u16> {
        let mut hs: Vec<u16> = self.parts().into_iter().flat_map(|(f, _)| f.all_himos()).collect();
        hs.sort_unstable();
        hs.dedup();
        hs
    }

    /// 有効化する (登録手順の 3 段目): 鍵を表に載せ、 初期候補を根に印付けする。 候補に居ない
    /// 根は、 barrier 後の書き込みなら印が、 barrier 前の書き込みなら候補の走査が拾っている。
    /// 呼ばなくても最初の poll が有効化する。
    pub(crate) fn seed(&self, r: &impl CellReader) {
        for (f, _) in self.parts() {
            f.seed(r);
        }
    }

    fn check_engine(&self, r: &crate::engine::Engine) {
        assert!(
            Arc::ptr_eq(&self.registry, r.live_registry()),
            "LiveQuery: 購読した engine とは別の engine が渡された"
        );
    }

    /// 前回 poll からの差分を返し、 それを 「呼び手に渡した」 状態として記録する。
    /// 初回は登録時点の結果全体が `added` に入る。 eid は `query_by_id` / schema の `find()`
    /// と同じ形 (peer prefix 付き)。
    ///
    /// 他 thread の書き込み途中に呼ぶと、 条件の紐だけ書かれて残りの紐がまだの row が
    /// `added` に出うる (module doc 「追うもの / 追わないもの」)。
    ///
    /// `eng` は購読した engine (別の engine を渡すと panic)。
    pub fn poll(&self, eng: &crate::engine::Engine) -> LiveDelta {
        self.check_engine(eng);
        self.poll_with(eng)
    }

    /// `pos` (前に受け取った版) から今までの差分と、 今の版。 `pos` が今の版なら空。
    ///
    /// [`Truncated`] = `pos` から先を組めない: 記録が始まる前の版 (開き直した後に前の process の版を渡した時も)、 記録の大きさ
    /// ([`crate::engine::Engine::set_answer_log_limit`]) を越えて捨てた、 今の版より先。 その時は [`snapshot`](Self::snapshot) で今の
    /// 全体と版を取り直す (`from` は組める最古の版 / 今の版)。
    ///
    /// - 宣言された答え ([`crate::engine::Engine::declare_answer`]) は登録時から記録し、 他の購読は最初の `poll_since` / `snapshot`
    ///   から (その前に `poll` で渡した差分は組めない)
    /// - 版は差分を 1 つ記録するたびに +1 (空の poll は進めない)。 開き直すと前の process より大きい始まりから = 版は process を
    ///   跨いで単調 (前の版を渡せば `Truncated`)
    /// - `poll` / 束 ([`LiveGroup`]) の poll で渡した差分も記録に残る = どの道で受けても `pos` からの差分は同じ
    /// - 差分は entity ごとに最初と最後の出入りで決める: 入って出た entity は出ない、 出て入り直した entity は removed と added の
    ///   両方 (別物として入り直した)、 他は最後の出入り。 removed → added の順に積めば `pos` の時点の集合から今の集合になる
    pub fn poll_since(&self, eng: &crate::engine::Engine, pos: u64) -> Result<(LiveDelta, u64), Truncated> {
        self.check_engine(eng);
        let cap = eng.answer_log_limit();
        let peer = self.registry.exit();
        match &self.kind {
            Kind::One { family, slot } => {
                let mut guard = family.settled.lock();
                family.settle(eng, &mut guard);
                let Settled { recs, vals, members, opart, order_view, .. } = &mut *guard;
                let Some(m) = members[*slot].as_mut() else { return Ok((LiveDelta::default(), 0)) };
                m.log.enable(cap);
                let _ = m.drain(|e| view_at(recs, vals, opart, *order_view, e), peer);
                m.log.since(pos)
            }
            Kind::Any(u) => {
                let mut st = u.settle(eng);
                st.log.enable(cap);
                let _ = st.drain(peer);
                st.log.since(pos)
            }
        }
    }

    /// 今の結果全体 (eid 昇順) と今の版。 ここから [`poll_since`](Self::poll_since) を続けられる (この時点までの差分は渡した
    /// 扱い = 次の `poll` も空から)。 [`Truncated`] の後の取り直しに。
    pub fn snapshot(&self, eng: &crate::engine::Engine) -> (Vec<EntityId>, u64) {
        self.check_engine(eng);
        let cap = eng.answer_log_limit();
        let peer = self.registry.exit();
        match &self.kind {
            Kind::One { family, slot } => {
                let mut s = family.settled.lock();
                family.settle(eng, &mut s);
                let version = {
                    let Settled { recs, vals, members, opart, order_view, .. } = &mut *s;
                    let Some(m) = members[*slot].as_mut() else { return (Vec::new(), 0) };
                    m.log.enable(cap);
                    let _ = m.drain(|e| view_at(recs, vals, opart, *order_view, e), peer);
                    m.log.version
                };
                let Some(m) = s.members[*slot].as_ref() else { return (Vec::new(), version) };
                let out = if m.topk.is_some() {
                    let mut out: Vec<EntityId> = Self::ranked_in(&s, m).into_iter().map(|e| peer.eid(e)).collect();
                    out.sort_unstable();
                    out
                } else {
                    let mut out: Vec<EntityId> =
                        s.recs[0].with_keys(&m.root_keys).into_iter().filter(|&e| m.has(e, s.root(e))).map(|e| peer.eid(e)).collect();
                    out.sort_unstable(); // #731
                    out
                };
                (out, version)
            }
            Kind::Any(u) => {
                let mut st = u.settle(eng);
                st.log.enable(cap);
                let _ = st.drain(peer);
                let mut out: Vec<EntityId> = st.members().into_iter().map(|e| peer.eid(e)).collect();
                out.sort_unstable(); // #731
                (out, st.log.version)
            }
        }
    }

    /// 差分の記録を今から始める (宣言された答えの登録時に engine が呼ぶ。 既に始めていれば何もしない)。
    pub(crate) fn enable_log(&self, cap: usize) {
        match &self.kind {
            Kind::One { family, slot } => {
                if let Some(m) = family.settled.lock().members[*slot].as_mut() {
                    m.log.enable(cap);
                }
            }
            Kind::Any(u) => u.state.lock().log.enable(cap),
        }
    }

    pub(crate) fn poll_with(&self, r: &impl CellReader) -> LiveDelta {
        let peer = self.registry.exit();
        match &self.kind {
            Kind::One { family, slot } => {
                let mut guard = family.settled.lock();
                family.settle(r, &mut guard);
                let Settled { recs, vals, members, opart, order_view, .. } = &mut *guard;
                match members[*slot].as_mut() {
                    Some(m) => m.drain(|e| view_at(recs, vals, opart, *order_view, e), peer),
                    None => LiveDelta::default(),
                }
            }
            Kind::Any(u) => u.settle(r).drain(peer),
        }
    }

    /// [`TouchedLiveQuery::poll`] の中身: group の差分と、 見直しの節に積まれた根の entity (local、 昇順・重複なし)。
    pub(crate) fn poll_touched(&self, eng: &crate::engine::Engine) -> (LiveDelta, Vec<EntityId>) {
        self.check_engine(eng);
        let peer = self.registry.exit();
        let Kind::One { family, slot } = &self.kind else {
            return (LiveDelta::default(), Vec::new());
        };
        let mut guard = family.settled.lock();
        family.settle(eng, &mut guard);
        let Settled { recs, vals, members, opart, order_view, .. } = &mut *guard;
        match members[*slot].as_mut() {
            Some(m) => {
                let d = m.drain(|e| view_at(recs, vals, opart, *order_view, e), peer);
                let t = m.touched.as_mut().map(Marks::take).unwrap_or_default();
                let first = std::mem::take(&mut m.touched_first);
                (d, touched_eids(eng, peer, &t, &first))
            }
            None => (LiveDelta::default(), Vec::new()),
        }
    }

    /// engine 内で一意な購読 id。 [`LiveGroup::poll`] の
    /// 差分がどの購読のものかを表す。
    pub fn id(&self) -> u64 {
        self.id
    }

    /// 未 poll の変化がありうるか (false なら `poll` は空を返す)。 評価はしないので軽い。
    pub fn is_dirty(&self) -> bool {
        match &self.kind {
            Kind::One { family, slot } => family.member_dirty(*slot),
            Kind::Any(u) => u.is_dirty(),
        }
    }

    /// 現在の結果件数 (poll 済みかどうかに関係なく、 今 find したら返る件数)。 O(1)。 ただし
    /// `Range` を含む購読は、 範囲の違う購読と件数を共有できないので結果を数える (`members` と同じ)。
    pub fn count(&self, eng: &crate::engine::Engine) -> usize {
        self.check_engine(eng);
        self.count_with(eng)
    }

    pub(crate) fn count_with(&self, r: &impl CellReader) -> usize {
        let (family, slot) = match &self.kind {
            Kind::One { family, slot } => (family, *slot),
            Kind::Any(u) => return self.settle_union(u, r).size,
        };
        let mut s = family.settled.lock();
        family.settle(r, &mut s);
        let Some(m) = s.members[slot].as_ref() else { return 0 };
        let find = |k: &u32| s.keys.binary_search_by_key(k, |x| x.id).ok();
        if let Some(tk) = m.topk {
            return OrderView::of(&s.keys, m).len().min(tk.k);
        }
        if m.range.is_some() {
            // 根の鍵を範囲の違う member と共有するので、 鍵ごとの件数は使えない
            return s.recs[0].with_keys(&m.root_keys).into_iter().filter(|&e| m.has(e, s.root(e))).count();
        }
        // 根は鍵を 1 つしか持たないので、 鍵ごとの件数の和
        m.root_keys.iter().filter_map(find).map(|i| s.keys[i].count).sum()
    }

    /// 上位 k 件の購読: 今の集合を並びの順に (先頭が 1 位)。 他の購読は `members` と同じ (eid 昇順)。
    pub fn ranked(&self, eng: &crate::engine::Engine) -> Vec<EntityId> {
        self.check_engine(eng);
        let peer = self.registry.exit();
        let Kind::One { family, slot } = &self.kind else { return self.members(eng) };
        let mut s = family.settled.lock();
        family.settle(eng, &mut s);
        let Some(m) = s.members[*slot].as_ref() else { return Vec::new() };
        if m.topk.is_none() {
            drop(s);
            return self.members(eng);
        }
        Self::ranked_in(&s, m).into_iter().map(|e| peer.eid(e)).collect()
    }

    fn ranked_in(s: &Settled, m: &Member) -> Vec<u32> {
        let Some(tk) = m.topk else { return Vec::new() };
        OrderView::of(&s.keys, m).first_k(tk.k).into_iter().map(|x| x.1).collect()
    }

    /// `Or` の購読の枝を settle して積む。 積んだ差分は `poll_group` が拾えるように登録する。
    fn settle_union<'u>(&self, u: &'u Arc<Union>, r: &impl CellReader) -> parking_lot::MutexGuard<'u, UnionState> {
        let mut st = u.settle(r);
        if !st.changed.is_empty() && !st.queued {
            st.queued = true;
            self.registry.ready_unions.lock().push(u.clone());
        }
        st
    }

    /// `eid` が現在の結果に含まれるか。
    pub fn contains(&self, eng: &crate::engine::Engine, eid: EntityId) -> bool {
        self.check_engine(eng);
        let Some(e) = self.registry.exit().slot(eid) else { return false };
        let (family, slot) = match &self.kind {
            Kind::One { family, slot } => (family, *slot),
            Kind::Any(u) => return self.settle_union(u, eng).has(e),
        };
        let mut s = family.settled.lock();
        family.settle(eng, &mut s);
        s.members[slot].as_ref().is_some_and(|m| m.has(e, s.view(e)))
    }

    /// 最後の poll で呼び手に渡した集合 (= 呼び手が積分済みの集合) に `eids` が居るか。 settle しない — 次の poll までの
    /// 変化は見ない。 `Or` の購読は扱わない (全部 false)。
    pub(crate) fn reported_many(&self, eng: &crate::engine::Engine, eids: &[EntityId]) -> Vec<bool> {
        self.check_engine(eng);
        let Kind::One { family, slot } = &self.kind else { return vec![false; eids.len()] };
        let s = family.settled.lock();
        let Some(m) = s.members[*slot].as_ref() else { return vec![false; eids.len()] };
        let x = self.registry.exit();
        eids.iter().map(|&e| x.reported(&m.reported, &m.reported_gen, e)).collect()
    }

    /// 複数の eid について [`contains`](Self::contains) (lock と settle は 1 回)。
    pub(crate) fn contains_many(&self, eng: &crate::engine::Engine, eids: &[EntityId]) -> Vec<bool> {
        self.check_engine(eng);
        let (family, slot) = match &self.kind {
            Kind::One { family, slot } => (family, *slot),
            Kind::Any(u) => {
                let st = self.settle_union(u, eng);
                let x = self.registry.exit();
                return eids.iter().map(|&eid| x.slot(eid).is_some_and(|e| st.has(e))).collect();
            }
        };
        let mut s = family.settled.lock();
        family.settle(eng, &mut s);
        let Some(m) = s.members[slot].as_ref() else { return vec![false; eids.len()] };
        let x = self.registry.exit();
        eids.iter().map(|&eid| x.slot(eid).is_some_and(|e| m.has(e, s.view(e)))).collect()
    }

    /// `deck` (タグや値で引いた束など、 呼び手が引いた eid の列) のうち、 今の結果に入るもの (`deck` の順のまま、 eid の形も
    /// `deck` のまま)。 条件の列は読まない。 「タグ = x かつ この購読」 を、 デッキ × 購読のスピンで答える。 poll の状態は変えない。
    ///
    /// lock と settle は 1 回。 カードごとに今の集合の bit (`Member::now`) を見るだけ。 bit はこの購読を初めて束 × 購読に使った時に
    /// 根の記録から作り (答えの大きさに比例、 1 回だけ)、 以後は settle で出入りのたびに立て直す (使わない購読は持たない)。 集計・
    /// 鍵付き・上位 k の購読は bit を持たず、 最後の poll の後に出入りがありえた (`changed` に印がある) カードは購読の記録 (family の
    /// 根の記録) を引いて確かめ、 それ以外は最後の poll で渡した集合 (`reported`) の bit を見る (出入りがありえないので、 それが今の答え)。
    pub fn members_in(&self, eng: &crate::engine::Engine, deck: &[EntityId]) -> Vec<EntityId> {
        self.check_engine(eng);
        let (family, slot) = match &self.kind {
            Kind::One { family, slot } => (family, *slot),
            Kind::Any(u) => {
                let st = self.settle_union(u, eng);
                let x = self.registry.exit();
                return deck.iter().copied().filter(|&eid| x.slot(eid).is_some_and(|e| st.has(e))).collect();
            }
        };
        let mut guard = family.settled.lock();
        family.settle(eng, &mut guard);
        let Settled { recs, vals, members, .. } = &mut *guard;
        let Some(m) = members[slot].as_mut() else { return Vec::new() };
        if m.grp.is_none() && m.keyed.is_none() && m.topk.is_none() {
            // 初めて束 × 購読に使う購読は、 根の記録から今の集合の bit を作る (以後は出入りのたびに立て直す)
            let now = m.now.get_or_insert_with(|| {
                let mut b = Bits::default();
                for e in recs[0].with_keys(&m.root_keys) {
                    if Member::probe(&m.root_keys, m.range, None)(e, root_at(recs, vals, e)) {
                        b.put(e, true);
                    }
                }
                b
            });
            let x = self.registry.exit();
            return deck.iter().copied().filter(|&eid| x.slot(eid).is_some_and(|e| now.get(e))).collect();
        }
        let s = &mut *guard;
        let Some(m) = s.members[slot].as_mut() else { return Vec::new() };
        // 印を畳んで (昇順・重複なし) 二分探索で引けるようにする (poll の drain と同じ畳み方。 印は消さない)
        m.changed.compact();
        let m = &*m;
        let changed = &m.changed.list;
        let probe = Member::probe(&m.root_keys, m.range, m.topk.map(|t| (t, m.order_desc)));
        let (recs, vals, opart, ov) = (&s.recs, &s.vals, &s.opart, s.order_view);
        let x = self.registry.exit();
        deck.iter()
            .copied()
            .filter(|&eid| {
                let Some(e) = x.slot(eid) else { return false };
                if !changed.is_empty() && changed.binary_search(&e).is_ok() {
                    probe(e, view_at(recs, vals, opart, ov, e))
                } else {
                    m.reported.get(e)
                }
            })
            .collect()
    }

    /// 現在の結果全体 (eid 昇順)。 poll の状態は変えない。
    pub fn members(&self, eng: &crate::engine::Engine) -> Vec<EntityId> {
        self.check_engine(eng);
        let peer = self.registry.exit();
        let (family, slot) = match &self.kind {
            Kind::One { family, slot } => (family, *slot),
            Kind::Any(u) => {
                let st = self.settle_union(u, eng);
                let mut out: Vec<EntityId> = st.members().into_iter().map(|e| peer.eid(e)).collect();
                out.sort_unstable(); // #731: 世代の付いた eid の順 (場所の順と違いうる)
                return out;
            }
        };
        let mut s = family.settled.lock();
        family.settle(eng, &mut s);
        let Some(m) = s.members[slot].as_ref() else { return Vec::new() };
        if m.topk.is_some() {
            let mut out: Vec<EntityId> = Self::ranked_in(&s, m).into_iter().map(|e| peer.eid(e)).collect();
            out.sort_unstable();
            return out;
        }
        let mut out: Vec<EntityId> =
            s.recs[0].with_keys(&m.root_keys).into_iter().filter(|&e| m.has(e, s.root(e))).map(|e| peer.eid(e)).collect();
        out.sort_unstable(); // #731: 世代の付いた eid の順 (場所の順と違いうる)
        out
    }
}

/// 購読の束 ([`Engine::live_group`](crate::engine::Engine::live_group))。 [`add`](Self::add) した購読の
/// うち、 前回から出入りのあったものの差分だけを [`poll`](Self::poll) でまとめて受け取る。 コストは購読の
/// 数でなく出入りの数に比例する (購読が数千本ある時向け)。
///
/// 束に入れていない購読 (同じ engine を使う他の部品が持つもの) の差分は取り出さない — engine 全体の
/// 差分を 1 か所で取ると、 他の部品が自分の購読の `poll` で受け取るはずの差分を横取りしてしまう。
/// 束に入れた購読の `poll` も使えるが、 報告状態を共有するので同じ差分はどちらか一方にだけ届く。
/// 購読は 1 つの束にしか入らない (後から入れた束に移る)。
pub struct LiveGroup {
    id: u64,
    registry: Arc<LiveRegistry>,
}

impl LiveGroup {
    pub(crate) fn new(registry: &Arc<LiveRegistry>) -> Self {
        LiveGroup { id: registry.next_group.fetch_add(1, Ordering::Relaxed), registry: registry.clone() }
    }

    /// 購読 `q` をこの束に入れる。 以降の差分は [`poll`](Self::poll) にも届く。
    pub fn add(&self, q: &LiveQuery) {
        assert!(Arc::ptr_eq(&self.registry, &q.registry), "LiveGroup: 別の engine の購読は入れられない");
        match &q.kind {
            Kind::One { family, slot } => {
                if let Some(m) = family.settled.lock().members[*slot].as_mut() {
                    m.group = self.id;
                }
            }
            Kind::Any(u) => u.group.store(self.id, Ordering::Release),
        }
    }

    /// 会社単位の購読を入れる (差分は group の eid)。
    pub fn add_grouped(&self, q: &GroupedLiveQuery) {
        self.add(&q.inner);
    }

    /// 束の購読のうち、 前回から出入りのあったものの差分 (`(LiveQuery::id, 差分)`、 id 昇順)。
    pub fn poll(&self, eng: &crate::engine::Engine) -> Vec<(u64, LiveDelta)> {
        assert!(Arc::ptr_eq(&self.registry, eng.live_registry()), "LiveGroup: 作った engine とは別の engine が渡された");
        self.registry.poll_group(eng, self.id)
    }

    #[cfg(test)]
    pub(crate) fn poll_with(&self, r: &impl CellReader) -> Vec<(u64, LiveDelta)> {
        self.registry.poll_group(r, self.id)
    }
}

impl std::fmt::Debug for LiveGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveGroup").field("id", &self.id).finish()
    }
}

impl Drop for LiveQuery {
    fn drop(&mut self) {
        for (f, slot) in self.parts() {
            self.registry.unregister(f, slot);
        }
    }
}

impl std::fmt::Debug for LiveQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let branches = self.parts().len();
        f.debug_struct("LiveQuery").field("id", &self.id).field("branches", &branches).finish()
    }
}

// ─────────────────────────── 集計の購読 ───────────────────────────

/// 条件に当てはまる entity を **group の列の値ごとに数えた件数** の live 版
/// ([`Engine::subscribe_counts`](crate::engine::Engine::subscribe_counts))。
///
/// 例: 「営業中の法人の都道府県別の件数」。 [`poll`](Self::poll) は前回から件数が変わった group と
/// 今の件数 (0 = その group が消えた) を返す。 積分 = 値で上書き。 初回は登録時点の全 group。
///
/// - group の列は ref の先でもよい (`company.city` ごと)。 会社の所在地が変わると配下の件数が
///   まとめて移る (社員を 1 人ずつ報告しない)
/// - group の列に値の無い entity は数えない (SQL の `GROUP BY` の NULL の group は無い)
/// - 件数は同じ条件の集計の購読どうしで共有する (条件の値だけ違う購読は同じ family)
pub struct LiveCounts {
    family: Arc<Family>,
    slot: usize,
    id: u64,
    registry: Arc<LiveRegistry>,
    /// 上の層 (schema の `LiveCounts`) が group ごとに最後に渡した (件数, 合計) を置く所 (#703)。 engine は読まない。
    /// 購読と同じ寿命で 1 つ: 宣言された答えは同じ購読を何本もの handle が指す (`Arc`) ので、 handle ごとに持つと
    /// 取り直した handle が他の handle の渡した値を知らない。 std の Mutex (poll の時だけ取る、 書き手の道には無い)
    handed: std::sync::Mutex<std::collections::BTreeMap<u64, (u64, i128)>>,
}

impl LiveCounts {
    pub(crate) fn himos(&self) -> Vec<u16> {
        let mut hs: Vec<u16> = self.family.all_himos();
        hs.sort_unstable();
        hs.dedup();
        hs
    }

    pub(crate) fn seed(&self, r: &impl CellReader) {
        self.family.seed(r);
    }

    fn check_engine(&self, r: &crate::engine::Engine) {
        assert!(
            Arc::ptr_eq(&self.registry, r.live_registry()),
            "LiveCounts: 購読した engine とは別の engine が渡された"
        );
    }

    /// settle して `f(この購読の報告状態, 鍵の group の件数, 鍵の件数)`。
    fn with<T>(&self, r: &impl CellReader, f: impl FnOnce(&mut GroupState, &std::collections::BTreeMap<u64, Agg>, usize) -> T) -> T {
        let mut guard = self.family.settled.lock();
        self.family.settle(r, &mut guard);
        let Settled { members, keys, .. } = &mut *guard;
        let Some(m) = members[self.slot].as_mut() else { return f(&mut GroupState::default(), &Default::default(), 0) };
        let empty = std::collections::BTreeMap::new();
        let mut merged;
        let found: Vec<usize> = m.root_keys.iter().filter_map(|&k| keys.binary_search_by_key(&k, |x| x.id).ok()).collect();
        // 鍵が 1 つならその件数を、 複数 (In / 同じ形の Or) なら鍵ごとの和 (根の鍵は 1 つ = 重複しない)
        let (groups, count) = match found.as_slice() {
            [] => (&empty, 0),
            [i] => (&keys[*i].groups, keys[*i].count),
            many => {
                merged = std::collections::BTreeMap::new();
                for &i in many {
                    for (&v, &c) in &keys[i].groups {
                        merged.entry(v).or_insert_with(Agg::default).add(c);
                    }
                }
                (&merged, many.iter().map(|&i| keys[i].count).sum())
            }
        };
        match m.grp.as_mut() {
            Some(g) => f(g, groups, count),
            None => f(&mut GroupState::default(), groups, count),
        }
    }

    /// 前回 poll から件数が変わった group と今の件数 (値の昇順、 0 = group が消えた)。 値は
    /// `query_by_id` と同じ (Number は値、 Tag は vocab id、 Ref は local eid)。 合計も持つ購読
    /// (`Engine::subscribe_sums`) では合計だけが動いた group も今の件数で届く ([`poll_sums`](Self::poll_sums))。
    pub fn poll(&self, eng: &crate::engine::Engine) -> Vec<(u64, u64)> {
        self.check_engine(eng);
        self.poll_with(eng).into_iter().map(|(v, a)| (v, a.count)).collect()
    }

    /// `poll` の、 件数と合計の両方を返す版 (前回 poll から件数か合計が動いた group、 件数 0 = group が
    /// 消えた)。 `poll` と報告状態を共有する。 合計しない購読では合計は 0。
    pub fn poll_sums(&self, eng: &crate::engine::Engine) -> Vec<(u64, Agg)> {
        self.check_engine(eng);
        self.poll_with(eng)
    }

    /// `pos` (前に受け取った版) から今までに件数か合計が動いた group と今の集計 (値の昇順、 件数 0 = 消えた)、 今の版。
    /// [`Truncated`] と記録の決まりは [`LiveQuery::poll_since`] と同じ。 記録に残すのは動いた group の値だけで、 集計は今の値で
    /// 返す (動いて戻った group も届く = 値で上書きすれば今の集計)。
    pub fn poll_since(&self, eng: &crate::engine::Engine, pos: u64) -> Result<(Vec<(u64, Agg)>, u64), Truncated> {
        self.check_engine(eng);
        let cap = eng.answer_log_limit();
        self.with(eng, |g, groups, _| {
            g.log.enable(cap);
            let _ = g.drain(groups);
            let (vs, version) = g.log.groups_since(pos)?;
            Ok((vs.into_iter().map(|v| (v, groups.get(&v).copied().unwrap_or_default())).collect(), version))
        })
    }

    /// 今の全 group と件数・合計 (値の昇順) と今の版 (ここから [`poll_since`](Self::poll_since) を続けられる、 この時点までの
    /// 差分は渡した扱い)。 [`Truncated`] の後の取り直しに。
    pub fn snapshot(&self, eng: &crate::engine::Engine) -> (Vec<(u64, Agg)>, u64) {
        self.check_engine(eng);
        let cap = eng.answer_log_limit();
        self.with(eng, |g, groups, _| {
            g.log.enable(cap);
            let _ = g.drain(groups);
            (groups.iter().map(|(&v, &c)| (v, c)).collect(), g.log.version)
        })
    }

    /// 差分の記録を今から始める (宣言された答えの登録時に engine が呼ぶ。 既に始めていれば何もしない)。
    pub(crate) fn enable_log(&self, cap: usize) {
        if let Some(g) = self.family.settled.lock().members[self.slot].as_mut().and_then(|m| m.grp.as_mut()) {
            g.log.enable(cap);
        }
    }

    pub(crate) fn poll_with(&self, r: &impl CellReader) -> Vec<(u64, Agg)> {
        self.with(r, |g, groups, _| g.drain(groups))
    }

    /// group `value` の今の件数 (poll の状態は変えない)。
    pub fn get(&self, eng: &crate::engine::Engine, value: u64) -> u64 {
        self.get_agg(eng, value).count
    }

    /// group `value` の今の件数と合計 (poll の状態は変えない)。
    pub fn get_agg(&self, eng: &crate::engine::Engine, value: u64) -> Agg {
        self.check_engine(eng);
        self.with(eng, |_, groups, _| groups.get(&value).copied().unwrap_or_default())
    }

    /// 今の全 group と件数 (値の昇順)。
    pub fn all(&self, eng: &crate::engine::Engine) -> Vec<(u64, u64)> {
        self.all_sums(eng).into_iter().map(|(v, a)| (v, a.count)).collect()
    }

    /// 今の全 group と件数・合計 (値の昇順)。
    pub fn all_sums(&self, eng: &crate::engine::Engine) -> Vec<(u64, Agg)> {
        self.check_engine(eng);
        self.all_with(eng)
    }

    pub(crate) fn all_with(&self, r: &impl CellReader) -> Vec<(u64, Agg)> {
        self.with(r, |_, groups, _| groups.iter().map(|(&v, &c)| (v, c)).collect())
    }

    /// 全 group の件数の和 (= 条件に当てはまり、 group の列に値のある entity の数)。
    pub fn total(&self, eng: &crate::engine::Engine) -> usize {
        self.check_engine(eng);
        self.with(eng, |_, _, count| count)
    }

    /// engine 内で一意な購読 id。
    pub fn id(&self) -> u64 {
        self.id
    }

    /// 上の層が最後に渡した (件数, 合計) の表 (#703、 欄の doc)。 握ったまま poll してよい (engine はこの lock を取らない)。
    #[doc(hidden)]
    pub fn handed(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<u64, (u64, i128)>> {
        self.handed.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// 未 poll の変化がありうるか (評価しない)。
    pub fn is_dirty(&self) -> bool {
        if self.family.dirty.load(Ordering::Acquire) != 0 || self.family.exists_dirty() {
            return true;
        }
        let s = self.family.settled.lock();
        s.members[self.slot].as_ref().is_some_and(|m| m.grp.as_ref().is_some_and(|g| !g.changed.is_empty()) || s.dormant.contains(&self.slot))
    }
}

impl Drop for LiveCounts {
    fn drop(&mut self) {
        self.registry.unregister(&self.family, self.slot);
    }
}

impl std::fmt::Debug for LiveCounts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveCounts").field("id", &self.id).finish()
    }
}

// ─────────────────────────── 鍵付きの購読 ───────────────────────────

/// [`LiveKeyed::poll`] の戻り値。 前回 poll からの `(entity, 鍵)` の差分 (eid 昇順)。 積分 = `removed` を
/// 抜いて `added` を足す。 鍵が変わった entity は旧鍵で `removed`、 新鍵で `added` に居る。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyedDelta {
    pub added: Vec<(EntityId, u64)>,
    pub removed: Vec<(EntityId, u64)>,
    /// 報告済みの entity が削除され、 同じ eid が別の entity として入り直したもの (昇順)。 `removed` と `added`
    /// の両方に居る eid のうち、 鍵が変わっただけのものと区別する用。
    pub reentered: Vec<EntityId>,
}

/// 条件に当てはまる entity を、 **その entity の鍵の列 (ref の先でもよい) の値と一緒に** 持つ live 版
/// ([`Engine::subscribe_keyed`](crate::engine::Engine::subscribe_keyed))。 普通の購読は集合への出入りしか
/// 追わないが、 これは集合に居る entity の鍵の変化も差分に出す — 組を返す JOIN の片側。
///
/// - 鍵の列に値の無い entity は入らない
/// - 鍵が ref の先 (`company.city`) なら、 会社の所在地が変わると配下が全員 (旧鍵 → 新鍵で) 届く
///   (集計の購読のような部分和の移し替えはしない)
/// - 値は `query_by_id64` と同じ (Number は値、 Tag は vocab id、 Ref は local eid)
pub struct LiveKeyed {
    family: Arc<Family>,
    slot: usize,
    id: u64,
    registry: Arc<LiveRegistry>,
}

impl LiveKeyed {
    pub(crate) fn himos(&self) -> Vec<u16> {
        let mut hs: Vec<u16> = self.family.all_himos();
        hs.sort_unstable();
        hs.dedup();
        hs
    }

    pub(crate) fn seed(&self, r: &impl CellReader) {
        self.family.seed(r);
    }

    /// 前回 poll からの差分。 初回は登録時点の全 `(entity, 鍵)` が `added`。
    pub fn poll(&self, eng: &crate::engine::Engine) -> KeyedDelta {
        assert!(Arc::ptr_eq(&self.registry, eng.live_registry()), "LiveKeyed: 購読した engine とは別の engine が渡された");
        self.poll_with(eng)
    }

    pub(crate) fn poll_with(&self, r: &impl CellReader) -> KeyedDelta {
        let peer = self.registry.exit();
        let mut guard = self.family.settled.lock();
        self.family.settle(r, &mut guard);
        let Settled { recs, vals, members, .. } = &mut *guard;
        match members[self.slot].as_mut() {
            Some(m) => m.drain_keyed(|e| root_at(recs, vals, e), peer),
            None => KeyedDelta::default(),
        }
    }

    /// 最後の poll までに `eid` について渡した鍵 (集合に居なければ None)。 poll はしない。
    pub fn reported_key(&self, eid: EntityId) -> Option<u64> {
        let guard = self.family.settled.lock();
        let m = guard.members[self.slot].as_ref()?;
        let ks = m.keyed.as_ref()?;
        let x = self.registry.exit();
        let (slot, g) = x.split(eid);
        if ks.reported_gen.get(&slot).copied().unwrap_or(0) != g {
            return None;
        }
        ks.reported.get(slot).checked_sub(1)
    }

    /// 渡し済みの鍵を引く関数を `f` に渡す (その間ロックを持つ)。 引く回数が多く、 まとめて渡せない時用 (親をたどる等)。
    pub fn with_reported<R>(&self, f: impl FnOnce(&dyn Fn(EntityId) -> Option<u64>) -> R) -> R {
        let guard = self.family.settled.lock();
        let ks = guard.members[self.slot].as_ref().and_then(|m| m.keyed.as_ref());
        let x = self.registry.exit();
        let get = |e: EntityId| {
            let (slot, g) = x.split(e);
            ks.filter(|k| k.reported_gen.get(&slot).copied().unwrap_or(0) == g).and_then(|k| k.reported.get(slot).checked_sub(1))
        };
        f(&get)
    }

    /// [`reported_key`](Self::reported_key) をまとめて (ロック 1 回)。 `eids` と同じ順。
    pub fn reported_keys(&self, eids: &[EntityId]) -> Vec<Option<u64>> {
        let guard = self.family.settled.lock();
        let Some(ks) = guard.members[self.slot].as_ref().and_then(|m| m.keyed.as_ref()) else { return vec![None; eids.len()] };
        let x = self.registry.exit();
        eids.iter()
            .map(|&e| {
                let (slot, g) = x.split(e);
                if ks.reported_gen.get(&slot).copied().unwrap_or(0) != g {
                    return None;
                }
                ks.reported.get(slot).checked_sub(1)
            })
            .collect()
    }

    /// engine 内で一意な購読 id。
    pub fn id(&self) -> u64 {
        self.id
    }

    /// 未 poll の変化がありうるか (評価しない)。
    pub fn is_dirty(&self) -> bool {
        self.family.member_dirty(self.slot)
    }
}

impl Drop for LiveKeyed {
    fn drop(&mut self) {
        self.registry.unregister(&self.family, self.slot);
    }
}

impl std::fmt::Debug for LiveKeyed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveKeyed").field("id", &self.id).finish()
    }
}

// ─────────────────────────── 会社単位の購読 ───────────────────────────

/// `Via` を含む条件を 「ref の 1 段目の先 (group) への購読」 + 「根への条件」 に分ける。
/// 全ての `Via` が同じ ref 紐から始まること。
pub(crate) fn split_grouped(preds: Vec<LivePred>) -> Result<(u16, Vec<LivePred>, Vec<LivePred>), String> {
    let mut via = None;
    let (mut inner, mut filter) = (Vec::new(), Vec::new());
    for p in preds {
        match p {
            LivePred::Via { path, pred } => {
                let Some((&first, rest)) = path.split_first() else {
                    return Err("Via with an empty path".into());
                };
                match via {
                    None => via = Some(first),
                    Some(v) if v != first => {
                        return Err(format!(
                            "grouped subscription needs every Via to start with the same ref himo ({v} vs {first})"
                        ));
                    }
                    _ => {}
                }
                inner.push(if rest.is_empty() { *pred } else { LivePred::Via { path: rest.to_vec(), pred } });
            }
            LivePred::Or(_) => return Err("grouped subscription does not support Or".into()),
            leaf => filter.push(leaf),
        }
    }
    match via {
        Some(v) => Ok((v, inner, filter)),
        None => Err("grouped subscription needs at least one Via condition".into()),
    }
}

/// 根の数と和の列の値 (`値 + 1`、 0 = 値が無い) から集計を作る。
fn agg_of(stored: impl Iterator<Item = u64>) -> Agg {
    let mut a = Agg::default();
    for x in stored {
        a.add(Agg::one(x));
    }
    a
}

/// 紐 `via` に値 `g` を持つ entity のうち、 `preds` を満たすものの集計 (和の列は `sum`)。
fn agg_matches(r: &impl CellReader, via: u16, g: u64, preds: &[LivePred], sum: Option<u16>) -> Agg {
    let kids: Vec<u32> = dnf(preds.to_vec()).map(|bs| find_once(r, bs)).unwrap_or_default();
    agg_of(
        r.pull(via, g)
            .into_iter()
            .filter(|x| kids.binary_search(x).is_ok())
            .map(|x| sum.and_then(|h| r.cell(h, x)).map_or(0, |v| v + 1)),
    )
}

/// 根への単一紐条件 (`Via` 以外) を 1 entity に当てる。
fn matches_leaf(r: &impl CellReader, p: &LivePred, e: u32) -> bool {
    match p {
        LivePred::Eq { himo_id, value } => r.cell(*himo_id, e) == Some(*value),
        LivePred::EqText { himo_id, text } => {
            r.vocab_lookup(text).is_some_and(|v| r.cell(*himo_id, e) == Some(v as u64))
        }
        LivePred::Range { himo_id, lo, hi } => matches!(r.cell(*himo_id, e), Some(v) if *lo <= v && v <= *hi),
        LivePred::In { himo_id, values } => matches!(r.cell(*himo_id, e), Some(v) if values.contains(&v)),
        LivePred::Present { himo_id } => r.cell(*himo_id, e).is_some(),
        LivePred::Not(p) => !matches_leaf(r, p, e),
        // 指している entity (値で結ぶ時は自分の値を持つ entity) を引いて中身を 1 回評価し、 数える
        // (会社単位の購読の根への条件用)
        p @ (LivePred::Exists { .. } | LivePred::ExistsEq { .. } | LivePred::CountAtLeast { .. } | LivePred::SumAtLeast { .. }) => {
            let Pred::Exists { via, mine, th, preds, .. } = exists_of(p.clone()).1 else { return false };
            let g = match mine {
                None => Some(e as u64),
                Some(m) => r.cell(m, e),
            };
            g.is_some_and(|g| th.holds(agg_matches(r, via, g, &preds, th.sum_himo())))
        }
        LivePred::Via { .. } | LivePred::Or(_) => false,
    }
}

/// 根への単一紐条件を、 多くの entity に当てる前に 1 回だけ組み立てたもの ([`matches_leaf`] と同じ答え)。
/// 語の条件 (`EqText`) は組み立てる時に 1 回だけ辞書を引き、 `In` は整列して二分探索にする。 中身を数える
/// 条件 (`Exists` 系) は今まで通り 1 entity ずつ解釈する。
enum RootTest {
    Eq(u16, u64),
    /// まだ辞書に無い語の `EqText` (どの entity も満たさない)
    Never,
    Range(u16, u64, u64),
    /// 昇順・重複なし
    In(u16, Vec<u64>),
    Present(u16),
    Not(Box<RootTest>),
    Other(LivePred),
}

impl RootTest {
    fn new(r: &impl CellReader, p: &LivePred) -> Self {
        match p {
            LivePred::Eq { himo_id, value } => RootTest::Eq(*himo_id, *value),
            LivePred::EqText { himo_id, text } => match r.vocab_lookup(text) {
                Some(v) => RootTest::Eq(*himo_id, v as u64),
                None => RootTest::Never,
            },
            LivePred::Range { himo_id, lo, hi } => RootTest::Range(*himo_id, *lo, *hi),
            LivePred::In { himo_id, values } => {
                let mut vs = values.clone();
                vs.sort_unstable();
                vs.dedup();
                RootTest::In(*himo_id, vs)
            }
            LivePred::Present { himo_id } => RootTest::Present(*himo_id),
            LivePred::Not(p) => RootTest::Not(Box::new(RootTest::new(r, p))),
            p => RootTest::Other(p.clone()),
        }
    }

    #[inline]
    fn holds(&self, r: &impl CellReader, e: u32) -> bool {
        match self {
            RootTest::Eq(h, v) => r.cell(*h, e) == Some(*v),
            RootTest::Never => false,
            RootTest::Range(h, lo, hi) => matches!(r.cell(*h, e), Some(v) if *lo <= v && v <= *hi),
            RootTest::In(h, vs) => matches!(r.cell(*h, e), Some(v) if vs.binary_search(&v).is_ok()),
            RootTest::Present(h) => r.cell(*h, e).is_some(),
            RootTest::Not(t) => !t.holds(r, e),
            RootTest::Other(p) => matches_leaf(r, p, e),
        }
    }
}

/// `members` の並べ直し: 昇順なら何もしない (円柱の一覧と、 並びの索引の帯を混ぜ合わせた一覧はたいてい昇順)。 そうで
/// なければ並んだ区間をつなぐ sort (stable の sort。 帯ごとの一覧の、 書き込みで後ろに足された所だけが崩れた形や、 帯を
/// つないだだけの形を、 全部を並べ直すより軽く並べる)。
fn sort_members(v: &mut [u32]) {
    if !v.is_sorted() {
        v.sort();
    }
}

/// ref をたどる条件の結果を **group (ref の 1 段目の先の entity) 単位** で持つ live query。
///
/// 例: 「所属会社の所在地が東京の社員」 を、 差分は 「東京になった会社 / 東京でなくなった会社」、
/// 社員は必要な時に会社から逆引きする形で持つ。 会社の所在地を 1 個書き換えた時の差分は会社
/// 1 件で、 配下の社員が何人いても書き込み + poll は O(1)。 社員の異動 (ref の付け替え) は
/// この購読の書き込みコストに乗らない (group の購読は ref の先の紐にしか印を付けない)。
///
/// - [`poll`](Self::poll) の差分は group の eid。 積分した集合 = 今条件を満たす group
/// - [`members`](Self::members) は group を指している根のうち、 根への条件 (`age > 30` など) を
///   満たすもの。 **いつ引いても今の中身** — 社員の異動や根の条件の変化は差分には出ず、
///   members / count を引いた時点の状態が返る
/// - 平らにした集合 (全 group の members の和) は、 同じ条件の [`LiveQuery`] の結果と同じ
pub struct GroupedLiveQuery {
    inner: LiveQuery,
    via: u16,
    filter: Vec<LivePred>,
}

impl GroupedLiveQuery {
    pub(crate) fn new(inner: LiveQuery, via: u16, filter: Vec<LivePred>) -> Self {
        GroupedLiveQuery { inner, via, filter }
    }

    /// 前回 poll からの group の差分 (初回は登録時点の全 group が `added`)。
    pub fn poll(&self, eng: &crate::engine::Engine) -> LiveDelta {
        self.inner.poll(eng)
    }

    /// 今条件を満たす group (eid 昇順)。 poll の状態は変えない。
    pub fn groups(&self, eng: &crate::engine::Engine) -> Vec<EntityId> {
        self.inner.members(eng)
    }

    /// `group` を指していて根への条件を満たす entity (eid 昇順)。 `group` が今条件を満たして
    /// いなければ空。
    pub fn members(&self, eng: &crate::engine::Engine, group: EntityId) -> Vec<EntityId> {
        if !self.inner.contains(eng, group) {
            return Vec::new();
        }
        group_check_hook();
        let mut out = self.members_one(eng, group_val(group));
        sort_members(&mut out);
        self.eids_of(&out)
    }

    /// 複数の group の [`members`](Self::members) をまとめて引く (返り値は `groups` と同じ並び)。 「今条件を
    /// 満たすか」 の確認 (lock と settle) は全部で 1 回、 根への条件の組み立ても 1 回、 一覧を読む buffer は
    /// 使い回す。 小さい group が多い時の 1 group ごとの手間を減らす。
    pub fn members_many(&self, eng: &crate::engine::Engine, groups: &[EntityId]) -> Vec<Vec<EntityId>> {
        self.members_many_where(eng, groups, self.inner.contains_many(eng, groups))
    }

    /// [`members_many`](Self::members_many) の中身: `live[i]` が偽の group は空。
    fn members_many_where(&self, eng: &crate::engine::Engine, groups: &[EntityId], live: Vec<bool>) -> Vec<Vec<EntityId>> {
        let tests = self.tests(eng);
        let ord = self.order_range(eng);
        let mut buf = Vec::new();
        groups
            .iter()
            .zip(live)
            .map(|(&g, ok)| {
                if !ok {
                    return Vec::new();
                }
                buf.clear();
                self.members_into(eng, group_val(g), &tests, ord, &mut buf);
                sort_members(&mut buf);
                self.eids_of(&buf)
            })
            .collect()
    }

    /// `group` の [`members`](Self::members) の数 (列は作らない)。 `group` が今条件を満たしていなければ 0。
    pub fn count_in(&self, eng: &crate::engine::Engine, group: EntityId) -> usize {
        if !self.inner.contains(eng, group) {
            return 0;
        }
        group_check_hook();
        self.count_one(eng, group_val(group))
    }

    /// group の行を指す via の値 `g` ([`group_val`]) の members の数 (group が居るかは見ない)。 根への条件が並びの索引の範囲
    /// 1 本だけで帯とちょうど合えば、 帯の件数の和 (O(帯の数))。
    fn count_one(&self, eng: &crate::engine::Engine, g: u32) -> usize {
        if self.filter.is_empty() {
            return CellReader::pull_len(eng, self.via, u64::from(g));
        }
        if let Some(n) = self.order_count(eng, g, self.order_range(eng)) {
            return n;
        }
        self.members_one(eng, g).len()
    }

    /// 平らにした結果の件数。 根への条件が無ければ group ごとの逆引きの件数の和、 あれば group ごとに
    /// 一覧を読んで数える (buffer は使い回し、 列は作らない)。 どちらも group 数に比例する。
    pub fn count(&self, eng: &crate::engine::Engine) -> usize {
        let tests = self.tests(eng);
        let ord = self.order_range(eng);
        let mut buf = Vec::new();
        self.inner
            .members(eng)
            .iter()
            .map(|&g| self.count_of(eng, group_val(g), &tests, ord, &mut buf))
            .sum()
    }

    /// 平らにした結果全体 (eid 昇順)。 全 group の一覧を 1 本の buffer に読み、 最後に 1 回だけ並べる。
    pub fn flatten(&self, eng: &crate::engine::Engine) -> Vec<EntityId> {
        let tests = self.tests(eng);
        let ord = self.order_range(eng);
        let mut out = Vec::new();
        for g in self.inner.members(eng) {
            self.members_into(eng, group_val(g), &tests, ord, &mut out);
        }
        out.sort_unstable();
        // 1 entity の ref は 1 つなので、 止まっている時は重ならない。 並行の付け替えで 2 つの group の一覧に
        // 同時に見えた entity は 1 回にする
        out.dedup();
        self.eids_of(&out)
    }

    /// 根への条件を組み立てる (語の条件は辞書を 1 回だけ引く)。 多くの group を続けて読む時に使う (1 つだけ読む時は
    /// 組み立てる手間の方が大きいので [`members_one`](Self::members_one))。
    fn tests(&self, eng: &crate::engine::Engine) -> Vec<RootTest> {
        self.filter.iter().map(|p| RootTest::new(eng, p)).collect()
    }

    /// 根の entity `e` (local) が根への条件を満たすか。
    fn root_holds(&self, eng: &crate::engine::Engine, e: u32) -> bool {
        self.filter.iter().all(|p| matches_leaf(eng, p, e))
    }

    /// 根への条件のうち、 並びの索引 (`Engine::declare_order`) がある紐の範囲: (条件の位置, 紐, lo, hi)。
    fn order_range(&self, eng: &crate::engine::Engine) -> Option<(usize, u16, u64, u64)> {
        self.filter.iter().enumerate().find_map(|(i, p)| match *p {
            LivePred::Range { himo_id, lo, hi } if CellReader::has_order(eng, self.via, himo_id) => Some((i, himo_id, lo, hi)),
            _ => None,
        })
    }

    /// 根への条件が並びの索引の範囲 1 本だけで、 帯と範囲がちょうど合えば、 group の行を指す via の値 `g` の数 (帯の件数の和)。
    fn order_count(&self, eng: &crate::engine::Engine, g: u32, ord: Option<(usize, u16, u64, u64)>) -> Option<usize> {
        match ord {
            Some((0, key, lo, hi)) if self.filter.len() == 1 => CellReader::order_arc_len(eng, self.via, key, g, lo, hi),
            _ => None,
        }
    }

    /// group の行を指す via の値 `g` ([`group_val`]) の members を 1 つだけ読む (順不同)。 条件は組み立てずに [`matches_leaf`] で当てる
    /// (0.31.4 までの `members_of` と同じ読み方)。 並びの索引があれば範囲の帯だけ読む。
    fn members_one(&self, eng: &crate::engine::Engine, g: u32) -> Vec<u32> {
        if let Some((i, key, lo, hi)) = self.order_range(eng) {
            let mut out = Vec::new();
            if let Some(exact) = CellReader::order_arc_into(eng, self.via, key, g, lo, hi, true, &mut out) {
                // 帯が範囲とちょうど合えば、 その範囲の条件は確かめない
                if self.filter.len() > usize::from(exact) {
                    out.retain(|&e| self.filter.iter().enumerate().all(|(j, p)| (exact && j == i) || matches_leaf(eng, p, e)));
                }
                return out;
            }
        }
        let mut out = Vec::new();
        CellReader::pull_into(eng, self.via, u64::from(g), &mut out);
        if !self.filter.is_empty() {
            out.retain(|&e| self.filter.iter().all(|p| matches_leaf(eng, p, e)));
        }
        out
    }

    /// via の値が `g` ([`group_val`]) で `tests` を満たす entity を `out` の後ろに足す (順不同)。 `ord` (並びの索引の
    /// 範囲) があれば範囲の帯だけ読み、 帯が範囲とちょうど合えばその範囲の条件は確かめない。
    fn members_into(
        &self,
        eng: &crate::engine::Engine,
        g: u32,
        tests: &[RootTest],
        ord: Option<(usize, u16, u64, u64)>,
        out: &mut Vec<u32>,
    ) {
        let start = out.len();
        let mut skip = None;
        let from_order = match ord {
            Some((i, key, lo, hi)) => match CellReader::order_arc_into(eng, self.via, key, g, lo, hi, true, out) {
                Some(exact) => {
                    skip = exact.then_some(i);
                    true
                }
                None => false,
            },
            None => false,
        };
        if !from_order {
            CellReader::pull_into(eng, self.via, u64::from(g), out);
        }
        if tests.len() <= usize::from(skip.is_some()) {
            return;
        }
        let mut w = start;
        for r in start..out.len() {
            let e = out[r];
            if tests.iter().enumerate().all(|(j, t)| Some(j) == skip || t.holds(eng, e)) {
                out[w] = e;
                w += 1;
            }
        }
        out.truncate(w);
    }

    /// via の値 `g` ([`group_val`]) の members の数。 `buf` は読むための使い回しの buffer。
    fn count_of(
        &self,
        eng: &crate::engine::Engine,
        g: u32,
        tests: &[RootTest],
        ord: Option<(usize, u16, u64, u64)>,
        buf: &mut Vec<u32>,
    ) -> usize {
        if tests.is_empty() {
            return CellReader::pull_len(eng, self.via, u64::from(g));
        }
        if let Some(n) = self.order_count(eng, g, ord) {
            return n;
        }
        buf.clear();
        self.members_into(eng, g, tests, ord, buf);
        buf.len()
    }

    fn eids_of(&self, local: &[u32]) -> Vec<EntityId> {
        self.inner.registry.exit().eids(local)
    }

    /// 未 poll の group の変化がありうるか。
    pub fn is_dirty(&self) -> bool {
        self.inner.is_dirty()
    }

    /// engine 内で一意な購読 id (`LiveGroup::poll` の差分の宛先。 差分は group の eid)。
    pub fn id(&self) -> u64 {
        self.inner.id()
    }
}

impl std::fmt::Debug for GroupedLiveQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupedLiveQuery").field("inner", &self.inner).field("via", &self.via).finish()
    }
}

/// group の eid → その行を指す via (Ref の列) の値 (= eid の local、 世代 | 場所)。 group の中身はこの値で引く (#1039: 前は eid から
/// 場所だけを取って場所の今の世代を付け直したので、 消えた group の eid で引くと、 その場所を使い回した後の住人の配下を返した。
/// 見直しの購読の `members` は 「居るか」 を最後の poll で渡した集合で決めるので、 poll の後に消えた group の eid が来る)。
#[inline]
fn group_val(group: EntityId) -> u32 {
    enchudb_oplog::eid_local(group)
}

/// test 用の割り込み点 (#1039): group の購読の読み (`members` / `count_in` / `group_of`) が group を確かめた後・中身を引く前。
#[inline(always)]
fn group_check_hook() {
    #[cfg(test)]
    if let Some(f) = GROUP_CHECK_HOOK.with(|h| h.borrow_mut().take()) {
        f();
    }
}

#[cfg(test)]
thread_local! {
    /// [`group_check_hook`] で 1 回だけ走らせる処理 (呼んだ thread だけ)。
    static GROUP_CHECK_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

/// test 用: 呼んだ thread の次の [`group_check_hook`] で `f` を 1 回走らせる。
#[cfg(test)]
pub(crate) fn set_group_check_hook(f: impl FnOnce() + 'static) {
    GROUP_CHECK_HOOK.with(|h| *h.borrow_mut() = Some(Box::new(f)));
}

/// test 用の割り込み点 (#1040 の読み直し A): `touched_eids` が場所の生きている印を読んだ後・世代と死の印を読む前。
#[inline(always)]
fn touched_read_hook() {
    #[cfg(test)]
    if let Some(f) = TOUCHED_READ_HOOK.with(|h| h.borrow_mut().take()) {
        f();
    }
}

#[cfg(test)]
thread_local! {
    /// [`touched_read_hook`] で 1 回だけ走らせる処理 (呼んだ thread だけ)。
    static TOUCHED_READ_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

/// test 用: 呼んだ thread の次の [`touched_read_hook`] で `f` を 1 回走らせる。
#[cfg(test)]
pub(crate) fn set_touched_read_hook(f: impl FnOnce() + 'static) {
    TOUCHED_READ_HOOK.with(|h| *h.borrow_mut() = Some(Box::new(f)));
}

/// #731: 見直しの購読の `touched` の eid。 場所ごとに、 最後の poll 以降に消えた行の世代 (`first`) から今の住人の世代までを出す
/// (アプリは前の poll / `members` で受けた eid を持つ。 消して使い回した後でも、 その eid を外せる)。 死んだ場所の今の世代は次の住人
/// なので出さない (v15 に移る前に消えた場所は、 移る時に [`Registry::note_gen`] で世代 0 を覚える)。 余分な eid は `group_of` が None
/// を返すだけ (アプリは持っていない eid を外す)。
fn touched_eids(eng: &crate::engine::Engine, peer: Exit<'_>, slots: &[u32], first: &GenMap) -> Vec<EntityId> {
    if !peer.reorders() {
        return slots.iter().map(|&e| peer.eid(e)).collect();
    }
    let mut out = Vec::with_capacity(slots.len());
    for &e in slots {
        // #1040: 消す道は 世代と死の印 (1 回の store) → 生きている印を下ろす (AcqRel の RMW) → 解放の印 (`Registry::freed`、 `first` に
        // 入る) の順なので、 その間に poll すると、 生きている印は立ったまま世代はもう次の住人の物で、 消えた行の記録 (`first`) もまだ
        // 無い。 生きている印だけで 「生きている」 と読むと、 今の世代 (どの行でもない次の住人) の eid を出して消えた行の eid を出さず、
        // 次の poll は解放の印だけで見直しの印が無い場所を回らないので、 アプリは消えた行を外せなかった。 死の印のある場所は消えた行と
        // して出す。
        //
        // 読む順は 生きている印 (Acquire) → 世代と死の印 (同じ 2 B を 1 回)。 逆の順 (世代を先に) では、 2 つの読みの間に消す道の kill と
        // free が入ると (古い世代 g, 死の印なし, 生きている印なし) になり、 死んだ場所として g − 1 (前の住人) を出して、 消えた行 g を出さ
        // なかった (#1040 の読み直し A、 世代 ≥ 1 の行)。 下りた印を Acquire で見た読みは、 その前の kill を後の 2 B の読みで必ず見る
        let marked = eng.slot_is_live_acquire(e);
        touched_read_hook();
        let (now, dead) = peer.state_now(e);
        let live = !dead && marked;
        match first.get(&e) {
            Some(&f) if f < now => {
                for g in f..=now {
                    if g < now || live {
                        out.push(peer.eid_at(e, g));
                    }
                }
            }
            // 消えた記録が無い: 生きていれば今の住人、 死んでいれば前の poll より前に消えた行 (世代 今 − 1、 #1008: 開く時の突き合わせが
            // 2 つ上げた場所は 今 − 2)
            _ if live || now == 0 => out.push(peer.eid_at(e, now)),
            _ => out.push(peer.eid_at(e, eng.dead_slot_row_gen(e, now))),
        }
    }
    out
}

/// 根への条件が 1 列で決まるなら、 その紐 (`subscribe_touched` が見直しの節を張る紐)。 中身を数える条件 (`Exists` 系) は
/// 別の entity の紐を読むので、 根の entity に印を付けても見直す場所にならない (None)。
pub(crate) fn root_leaf_himo(p: &LivePred) -> Option<u16> {
    match p {
        LivePred::Eq { himo_id, .. }
        | LivePred::EqText { himo_id, .. }
        | LivePred::Range { himo_id, .. }
        | LivePred::In { himo_id, .. }
        | LivePred::Present { himo_id } => Some(*himo_id),
        LivePred::Not(p) => root_leaf_himo(p),
        _ => None,
    }
}

/// 見直す場所だけを返す購読 ([`crate::engine::Engine::subscribe_touched`])。
///
/// 「所属会社の所在地が東京の 30 歳以上の社員」 を、 会社単位の購読 ([`GroupedLiveQuery`]) と同じく group (会社) の出入りで
/// 持ち、 それに加えて **前回 poll 以降に根の紐 (所属会社の ref、 年齢) が書かれた社員** を返す。 社員ごとの答えは覚えず、
/// 計算もしない — 呼び手は `touched` の社員を [`group_of`](Self::group_of) で引き直す。 書き込み 1 回のコストは印 1 つ
/// (社員が何人いても、 会社の所在地の書き換えは会社 1 件の差分)。
///
/// 呼び手の持ち方 (社員 → 会社 の表): poll ごとに、 `removed` の会社の社員を外し、 `added` の会社の社員を
/// [`members_many`](Self::members_many) で足し、 `touched` の社員を `group_of` で引き直して置き直す (None なら外す)。
/// これで表は毎回 「今の答え」 と一致する (行って戻った書き込み・削除・slot の使い回しも、 引き直すだけで今の状態になる)。
///
/// `group_of` / `contains` / `members` / `members_many` / `count_in` の 「group が居るか」 は、 **最後の poll で渡した
/// group の集合** で決める (今の集合ではない)。 poll と poll の間に group が入って出ると、 次の poll の差分には出ない
/// (差し引き 0)。 その間に今の集合で 「居る」 と答えると、 呼び手は外すきっかけを失う (並行の書き込みの test で見つけた)。
/// `groups` / `count` / `flatten` は今の集合 (ぜんぶ引き直す時用)。
pub struct TouchedLiveQuery {
    g: GroupedLiveQuery,
}

impl TouchedLiveQuery {
    pub(crate) fn new(g: GroupedLiveQuery) -> Self {
        TouchedLiveQuery { g }
    }

    /// 前回 poll からの group の差分と、 見直すべき根の entity (初回は登録時点の全 group が `added`)。
    pub fn poll(&self, eng: &crate::engine::Engine) -> TouchedDelta {
        let (d, touched) = self.g.inner.poll_touched(eng);
        TouchedDelta { added: d.added, removed: d.removed, touched }
    }

    /// 根の entity `eid` が答えに居るなら、 その group (ref の 1 段目の先)。 ref と根への条件は今の値、 group が居るかは
    /// 最後の poll で渡した集合で決める (型の doc)。 居なければ None (削除された entity も None)。
    pub fn group_of(&self, eng: &crate::engine::Engine, eid: EntityId) -> Option<EntityId> {
        let peer = self.g.inner.registry.exit();
        let e = peer.slot(eid)?;
        // ref の値 (世代 | 場所) を 1 回だけ読み、 その値で 「今の住人を指すか」 (消えた行を指す ref は None) と group の eid の
        // 両方を決める (#1039: 前は今の住人かを確かめた後に場所の今の世代で eid を作り直したので、 間で会社が消えて場所が使い回されると
        // 新しい住人の eid を返しえた)
        let v = u32::try_from(CellReader::cell(eng, self.g.via, e)?).ok()?;
        let ge = peer.eid_of_local(v);
        peer.slot(ge)?;
        group_check_hook();
        (self.g.inner.reported_many(eng, &[ge])[0] && self.g.root_holds(eng, e)).then_some(ge)
    }

    /// 根の entity `eid` が答えに居るか ([`group_of`](Self::group_of) が Some か)。
    pub fn contains(&self, eng: &crate::engine::Engine, eid: EntityId) -> bool {
        self.group_of(eng, eid).is_some()
    }

    /// 今条件を満たす group (eid 昇順)。
    pub fn groups(&self, eng: &crate::engine::Engine) -> Vec<EntityId> {
        self.g.groups(eng)
    }

    /// `group` を指していて根への条件を満たす entity (eid 昇順)。 `group` が最後の poll で渡した集合に居なければ空。
    ///
    /// 「`group` を指す」 は `group` の eid の行 (その世代) を指す ref (#1039)。 最後の poll の後に `group` が消えていれば、 それを
    /// 指したままの entity (場所を使い回した後の住人を指す entity は入らない)。
    pub fn members(&self, eng: &crate::engine::Engine, group: EntityId) -> Vec<EntityId> {
        self.members_many(eng, &[group]).pop().unwrap_or_default()
    }

    /// 複数の group の [`members`](Self::members) をまとめて引く (返り値は `groups` と同じ並び)。
    pub fn members_many(&self, eng: &crate::engine::Engine, groups: &[EntityId]) -> Vec<Vec<EntityId>> {
        self.g.members_many_where(eng, groups, self.g.inner.reported_many(eng, groups))
    }

    /// `group` の [`members`](Self::members) の数 (列は作らない)。
    pub fn count_in(&self, eng: &crate::engine::Engine, group: EntityId) -> usize {
        if !self.g.inner.reported_many(eng, &[group])[0] {
            return 0;
        }
        self.g.count_one(eng, group_val(group))
    }

    /// [`GroupedLiveQuery::count`] と同じ。
    pub fn count(&self, eng: &crate::engine::Engine) -> usize {
        self.g.count(eng)
    }

    /// [`GroupedLiveQuery::flatten`] と同じ。
    pub fn flatten(&self, eng: &crate::engine::Engine) -> Vec<EntityId> {
        self.g.flatten(eng)
    }

    /// 未 poll の group の変化か見直しがありうるか。
    pub fn is_dirty(&self) -> bool {
        self.g.is_dirty()
    }

    /// engine 内で一意な購読 id。
    pub fn id(&self) -> u64 {
        self.g.id()
    }
}

impl std::fmt::Debug for TouchedLiveQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TouchedLiveQuery").field("grouped", &self.g).finish()
    }
}

// ─────────────────────────── 宣言された答え ───────────────────────────

/// 宣言された答えの形 ([`Engine::declare_answer`](crate::engine::Engine::declare_answer))。 条件は engine の形
/// ([`LivePred`]、 紐は番号) で持ち、 `{db}/tables` の `ANS1` block に保存して開き直すと戻る。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AnswerSpec {
    /// 条件に当てはまる entity の集合 ([`Engine::subscribe`](crate::engine::Engine::subscribe) と同じ)。
    Set { preds: Vec<LivePred> },
    /// ref の道 `group_path` をたどった先の紐 `group_himo` の値ごとの件数と、 根の紐 `sum_himo` の和
    /// ([`Engine::subscribe_counts`](crate::engine::Engine::subscribe_counts) /
    /// [`subscribe_sums`](crate::engine::Engine::subscribe_sums) と同じ)。
    Counts { preds: Vec<LivePred>, group_path: Vec<u16>, group_himo: u16, sum_himo: Option<u16> },
    /// ref の道 `order_path` をたどった先の紐 `order_himo` の値で並べた先頭 `limit` 件
    /// ([`Engine::subscribe_top`](crate::engine::Engine::subscribe_top) と同じ)。
    Top { preds: Vec<LivePred>, order_path: Vec<u16>, order_himo: u16, desc: bool, limit: u32 },
}

/// 宣言された答えの購読。 engine が持ち (開いている間ずっと生きる)、 [`Engine::answer`](crate::engine::Engine::answer) は
/// 同じ購読を指す clone を返す (poll の状態は 1 つ = 同じ差分はどれか 1 つの clone にだけ届く)。
#[derive(Clone)]
pub enum AnswerHandle {
    /// `Set` / `Top` の購読。
    Query(Arc<LiveQuery>),
    /// `Counts` の購読。
    Counts(Arc<LiveCounts>),
}

impl AnswerHandle {
    /// 条件に出てくる全ての紐 (engine の barrier 用)。
    pub(crate) fn himos(&self) -> Vec<u16> {
        match self {
            AnswerHandle::Query(q) => q.himos(),
            AnswerHandle::Counts(c) => c.himos(),
        }
    }

    /// 購読の id ([`LiveQuery::id`] / [`LiveCounts::id`])。
    pub fn id(&self) -> u64 {
        match self {
            AnswerHandle::Query(q) => q.id(),
            AnswerHandle::Counts(c) => c.id(),
        }
    }
}

impl std::fmt::Debug for AnswerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AnswerHandle::Query(q) => f.debug_tuple("Query").field(q).finish(),
            AnswerHandle::Counts(c) => f.debug_tuple("Counts").field(c).finish(),
        }
    }
}

// ─────────────────────── 差分の位置 (版付きの記録、 poll_since) ───────────────────────

/// 版の始まり: 今の時刻 (µs) を 12 bit 上げた値。 記録を始める (開き直す) たびに新しい始まりになるので、 前の process の版は
/// この process の版の範囲に入らない (`poll_since` は [`Truncated`] で答える)。 同じ µs に 2 回始める / 1 µs に 4096 回より多く
/// 差分を記録することは無い。
fn version_base() -> u64 {
    let us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0);
    us << 12
}

/// poll ごとに渡した差分を版付きで残す記録 ([`LiveQuery::poll_since`] / [`LiveCounts::poll_since`])。 `T` は 1 回の差分
/// (集合は [`LiveDelta`]、 集計は動いた group の値)。
///
/// - 版は差分を 1 つ記録するたびに +1 (空の差分は記録しない)。 始まりは [`version_base`] (開き直すと前より大きい)
/// - `from` = ここから先の差分を組める最古の版 (記録の先頭の 1 つ前)。 大きさが `cap` を越えたら古い方から捨てて `from` を
///   進める (いちばん新しい 1 つは残す = 続けて poll する呼び手の差分は必ず組める)
/// - on でない記録は何もしない (宣言された答えは登録時に、 他の購読は最初の `poll_since` / `snapshot` で on になる)
struct DeltaLog<T> {
    on: bool,
    version: u64,
    from: u64,
    /// (版, 大きさ (byte、 概算), 差分)。 版の昇順。
    entries: std::collections::VecDeque<(u64, usize, T)>,
    bytes: usize,
    cap: usize,
}

impl<T> Default for DeltaLog<T> {
    fn default() -> Self {
        Self::off()
    }
}

impl<T> DeltaLog<T> {
    const fn off() -> Self {
        DeltaLog { on: false, version: 0, from: 0, entries: std::collections::VecDeque::new(), bytes: 0, cap: 0 }
    }

    /// 記録を始める (既に始めていれば何もしない)。
    fn enable(&mut self, cap: usize) {
        if !self.on {
            self.on = true;
            self.cap = cap;
            self.version = version_base();
            self.from = self.version;
        }
    }

    /// 差分を 1 つ記録する (空の差分は呼ばない)。
    fn record(&mut self, size: usize, delta: T) {
        if !self.on {
            return;
        }
        self.version += 1;
        self.entries.push_back((self.version, size, delta));
        self.bytes += size;
        while self.bytes > self.cap && self.entries.len() > 1 {
            if let Some((v, s, _)) = self.entries.pop_front() {
                self.bytes -= s;
                self.from = v;
            }
        }
    }

    /// `pos` から先の差分を組めるか。 組めなければ [`Truncated`] (`from` = 組める最古の版。 `pos` が今の版より先なら今の版)。
    fn check(&self, pos: u64) -> Result<(), Truncated> {
        if pos < self.from {
            Err(Truncated { from: self.from })
        } else if pos > self.version {
            Err(Truncated { from: self.version })
        } else {
            Ok(())
        }
    }

    /// `pos` より後の記録 (版の昇順)。
    fn after(&self, pos: u64) -> impl Iterator<Item = &T> {
        let start = self.entries.partition_point(|(v, _, _)| *v <= pos);
        self.entries.range(start..).map(|(_, _, d)| d)
    }
}

impl DeltaLog<LiveDelta> {
    fn record_delta(&mut self, d: &LiveDelta) {
        if self.on && !d.is_empty() {
            self.record((d.added.len() + d.removed.len()) * std::mem::size_of::<EntityId>(), d.clone());
        }
    }

    /// `pos` から今までの差分を 1 つに組む (eid 昇順)。 entity ごとに最初と最後の出入りで決める: 入って出た = 何もなし、
    /// 出て入った = removed と added の両方 (別物として入り直した)、 他は最後の出入り。
    fn since(&self, pos: u64) -> Result<(LiveDelta, u64), Truncated> {
        self.check(pos)?;
        let mut it = self.after(pos);
        let Some(first) = it.next() else { return Ok((LiveDelta::default(), self.version)) };
        let Some(second) = it.next() else { return Ok((first.clone(), self.version)) };
        // (eid, 順番, 入った) を eid の順に並べ、 entity ごとに最初と最後を見る (removed → added の順が 1 回の差分の中の順)
        let mut ops: Vec<(EntityId, usize, bool)> = Vec::new();
        let mut seq = 0usize;
        for d in [first, second].into_iter().chain(it) {
            for &e in &d.removed {
                ops.push((e, seq, false));
                seq += 1;
            }
            for &e in &d.added {
                ops.push((e, seq, true));
                seq += 1;
            }
        }
        ops.sort_unstable();
        let mut out = LiveDelta::default();
        let mut i = 0;
        while i < ops.len() {
            let e = ops[i].0;
            let mut j = i + 1;
            while j < ops.len() && ops[j].0 == e {
                j += 1;
            }
            match (ops[i].2, ops[j - 1].2) {
                (true, true) => out.added.push(e),
                (false, false) => out.removed.push(e),
                (true, false) => {}
                (false, true) => {
                    out.removed.push(e);
                    out.added.push(e);
                }
            }
            i = j;
        }
        Ok((out, self.version))
    }
}

impl DeltaLog<Vec<u64>> {
    fn record_groups(&mut self, out: &[(u64, Agg)]) {
        if self.on && !out.is_empty() {
            self.record(out.len() * std::mem::size_of::<u64>(), out.iter().map(|(v, _)| *v).collect());
        }
    }

    /// `pos` から今までに動いた group の値 (昇順、 重複なし) と今の版。
    fn groups_since(&self, pos: u64) -> Result<(Vec<u64>, u64), Truncated> {
        self.check(pos)?;
        let mut vs: Vec<u64> = self.after(pos).flat_map(|g| g.iter().copied()).collect();
        vs.sort_unstable();
        vs.dedup();
        Ok((vs, self.version))
    }
}

#[cfg(test)]
mod delta_log_tests {
    use super::*;

    fn d(removed: &[u64], added: &[u64]) -> LiveDelta {
        LiveDelta { added: added.to_vec(), removed: removed.to_vec() }
    }

    fn log(cap: usize) -> DeltaLog<LiveDelta> {
        let mut l = DeltaLog::off();
        l.enable(cap);
        l
    }

    /// 記録する前の版は空、 1 つなら差分そのもの、 2 つ以上は entity ごとに最初と最後の出入りで組む。
    #[test]
    fn composes_first_and_last_moves_per_entity() {
        let mut l = log(1 << 20);
        let v0 = l.version;
        assert_eq!(l.since(v0), Ok((LiveDelta::default(), v0)));
        l.record_delta(&d(&[], &[1, 2, 3]));
        let v1 = l.version;
        assert_eq!(v1, v0 + 1);
        assert_eq!(l.since(v0), Ok((d(&[], &[1, 2, 3]), v1)));
        // 2: 入って出た (何もなし)、 3: 出て入った (両方)、 1: 居続ける、 4: 入った、 5: 出た
        l.record_delta(&d(&[2, 3], &[4, 5]));
        l.record_delta(&d(&[5], &[3]));
        let v3 = l.version;
        assert_eq!(v3, v1 + 2);
        assert_eq!(l.since(v0), Ok((d(&[], &[1, 3, 4]), v3)));
        assert_eq!(l.since(v1), Ok((d(&[2, 3], &[3, 4]), v3)));
        assert_eq!(l.since(v3 - 1), Ok((d(&[5], &[3]), v3)));
        assert_eq!(l.since(v3), Ok((LiveDelta::default(), v3)));
        // 同じ差分の中の removed + added (別物として入り直した) も両方のまま
        l.record_delta(&d(&[4], &[4]));
        assert_eq!(l.since(v3), Ok((d(&[4], &[4]), v3 + 1)));
        // 4 は v1 の時点では居なかった = 出て入り直しても added だけ
        assert_eq!(l.since(v1), Ok((d(&[2, 3], &[3, 4]), v3 + 1)));
    }

    /// 空の差分は版を進めず記録しない。 off の記録は何もしない。
    #[test]
    fn empty_deltas_and_off_logs_record_nothing() {
        let mut l = log(1 << 20);
        let v0 = l.version;
        l.record_delta(&LiveDelta::default());
        assert_eq!(l.version, v0);
        assert!(l.entries.is_empty());
        let mut off: DeltaLog<LiveDelta> = DeltaLog::off();
        off.record_delta(&d(&[], &[1]));
        assert_eq!((off.version, off.entries.len()), (0, 0));
        // enable は 1 回だけ (2 回目は版も cap も変えない)
        let cap = l.cap;
        l.enable(1);
        assert_eq!((l.version, l.cap), (v0, cap));
    }

    /// 上限を越えたら古い方から捨てて from を進める (いちばん新しい 1 つは残す)。 捨てた版と先の版は Truncated。
    #[test]
    fn evicts_oldest_past_cap_and_reports_truncated() {
        // 1 件 8 byte: 上限 20 byte = 2 件まで
        let mut l = log(20);
        let v0 = l.version;
        l.record_delta(&d(&[], &[1]));
        l.record_delta(&d(&[], &[2]));
        assert_eq!(l.since(v0), Ok((d(&[], &[1, 2]), v0 + 2)));
        l.record_delta(&d(&[], &[3]));
        assert_eq!(l.from, v0 + 1);
        assert_eq!(l.since(v0), Err(Truncated { from: v0 + 1 }));
        assert_eq!(l.since(v0 + 1), Ok((d(&[], &[2, 3]), v0 + 3)));
        assert_eq!(l.since(v0 + 4), Err(Truncated { from: v0 + 3 }));
        // 上限より大きい 1 つは残る (その前は全部捨てる)
        l.record_delta(&d(&[], &[4, 5, 6, 7]));
        assert_eq!(l.entries.len(), 1);
        assert_eq!(l.from, v0 + 3);
        assert_eq!(l.since(v0 + 3), Ok((d(&[], &[4, 5, 6, 7]), v0 + 4)));
        assert_eq!(l.since(v0 + 2), Err(Truncated { from: v0 + 3 }));
    }

    /// 集計の記録は動いた group の値の和集合 (昇順、 重複なし)。
    #[test]
    fn groups_since_unions_changed_values() {
        let mut l: DeltaLog<Vec<u64>> = DeltaLog::off();
        l.enable(1 << 20);
        let v0 = l.version;
        let a = Agg { count: 1, sum: 0, summed: 0 };
        l.record_groups(&[(5, a), (2, a)]);
        l.record_groups(&[]);
        l.record_groups(&[(2, a), (9, a)]);
        assert_eq!(l.version, v0 + 2);
        assert_eq!(l.groups_since(v0), Ok((vec![2, 5, 9], v0 + 2)));
        assert_eq!(l.groups_since(v0 + 1), Ok((vec![2, 9], v0 + 2)));
        assert_eq!(l.groups_since(v0 + 2), Ok((vec![], v0 + 2)));
        assert_eq!(l.groups_since(v0.wrapping_sub(1)), Err(Truncated { from: v0 }));
    }

    /// 版の始まりは時刻から = 後で始めた記録の始まりは前より大きい。
    #[test]
    fn later_logs_start_at_larger_versions() {
        let a = log(1);
        std::thread::sleep(std::time::Duration::from_micros(5));
        let b = log(1);
        assert!(b.version > a.version, "{} <= {}", b.version, a.version);
    }
}

/// `ANS1` の byte 列を読む小さな読み手 (範囲を越えたら None)。
struct AnsReader<'a> {
    buf: &'a [u8],
    off: usize,
}

impl<'a> AnsReader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let s = self.buf.get(self.off..self.off.checked_add(n)?)?;
        self.off += n;
        Some(s)
    }
    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }
    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_le_bytes(self.take(2)?.try_into().ok()?))
    }
    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }
    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }
    fn i128(&mut self) -> Option<i128> {
        Some(i128::from_le_bytes(self.take(16)?.try_into().ok()?))
    }
    fn flag(&mut self) -> Option<bool> {
        match self.u8()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }
    fn opt_u16(&mut self) -> Option<Option<u16>> {
        Some(if self.flag()? { Some(self.u16()?) } else { None })
    }
    /// 残りの byte 数 (壊れた count で大きく確保しないための上限)。
    fn left(&self) -> usize {
        self.buf.len().saturating_sub(self.off)
    }
    fn path(&mut self) -> Option<Vec<u16>> {
        let n = self.u32()? as usize;
        let mut out = Vec::with_capacity(n.min(self.left() / 2));
        for _ in 0..n {
            out.push(self.u16()?);
        }
        Some(out)
    }
}

/// 入れ子 (`Via` / `Not` / `Exists` / `Or`) の深さの上限 (壊れた入力で stack を使い切らない)。
const ANS_MAX_DEPTH: usize = 64;

fn encode_u16s(out: &mut Vec<u8>, p: &[u16]) {
    out.extend_from_slice(&(p.len() as u32).to_le_bytes());
    for &h in p {
        out.extend_from_slice(&h.to_le_bytes());
    }
}

fn encode_preds(out: &mut Vec<u8>, preds: &[LivePred]) {
    out.extend_from_slice(&(preds.len() as u32).to_le_bytes());
    for p in preds {
        p.encode(out);
    }
}

fn decode_preds(r: &mut AnsReader<'_>, depth: usize) -> Option<Vec<LivePred>> {
    let n = r.u32()? as usize;
    // 1 件は最低 3 byte (tag + 紐)
    let mut out = Vec::with_capacity(n.min(r.left() / 3));
    for _ in 0..n {
        out.push(LivePred::decode(r, depth)?);
    }
    Some(out)
}

impl LivePred {
    /// `ANS1` の形: tag 1 byte + 中身 (数は little endian、 紐は u16、 値は u64、 文字は長さ u32 + UTF-8)。
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        match self {
            LivePred::Eq { himo_id, value } => {
                out.push(0);
                out.extend_from_slice(&himo_id.to_le_bytes());
                out.extend_from_slice(&value.to_le_bytes());
            }
            LivePred::EqText { himo_id, text } => {
                out.push(1);
                out.extend_from_slice(&himo_id.to_le_bytes());
                out.extend_from_slice(&(text.len() as u32).to_le_bytes());
                out.extend_from_slice(text.as_bytes());
            }
            LivePred::Range { himo_id, lo, hi } => {
                out.push(2);
                out.extend_from_slice(&himo_id.to_le_bytes());
                out.extend_from_slice(&lo.to_le_bytes());
                out.extend_from_slice(&hi.to_le_bytes());
            }
            LivePred::In { himo_id, values } => {
                out.push(3);
                out.extend_from_slice(&himo_id.to_le_bytes());
                out.extend_from_slice(&(values.len() as u32).to_le_bytes());
                for v in values {
                    out.extend_from_slice(&v.to_le_bytes());
                }
            }
            LivePred::Present { himo_id } => {
                out.push(4);
                out.extend_from_slice(&himo_id.to_le_bytes());
            }
            LivePred::Via { path, pred } => {
                out.push(5);
                encode_u16s(out, path);
                pred.encode(out);
            }
            LivePred::Not(p) => {
                out.push(6);
                p.encode(out);
            }
            LivePred::Exists { via, preds } => {
                out.push(7);
                out.extend_from_slice(&via.to_le_bytes());
                encode_preds(out, preds);
            }
            LivePred::ExistsEq { mine, theirs, preds } => {
                out.push(8);
                out.extend_from_slice(&mine.to_le_bytes());
                out.extend_from_slice(&theirs.to_le_bytes());
                encode_preds(out, preds);
            }
            LivePred::CountAtLeast { via, mine, min, preds } => {
                out.push(9);
                out.extend_from_slice(&via.to_le_bytes());
                encode_opt_u16(out, *mine);
                out.extend_from_slice(&min.to_le_bytes());
                encode_preds(out, preds);
            }
            LivePred::SumAtLeast { via, mine, sum_himo, min, signed, preds } => {
                out.push(10);
                out.extend_from_slice(&via.to_le_bytes());
                encode_opt_u16(out, *mine);
                out.extend_from_slice(&sum_himo.to_le_bytes());
                out.extend_from_slice(&min.to_le_bytes());
                out.push(*signed as u8);
                encode_preds(out, preds);
            }
            LivePred::Or(branches) => {
                out.push(11);
                out.extend_from_slice(&(branches.len() as u32).to_le_bytes());
                for b in branches {
                    encode_preds(out, b);
                }
            }
        }
    }

    /// [`encode`](Self::encode) の逆。 途中で切れている / 知らない tag / 深すぎる入れ子なら None。
    fn decode(r: &mut AnsReader<'_>, depth: usize) -> Option<Self> {
        if depth > ANS_MAX_DEPTH {
            return None;
        }
        Some(match r.u8()? {
            0 => LivePred::Eq { himo_id: r.u16()?, value: r.u64()? },
            1 => {
                let himo_id = r.u16()?;
                let n = r.u32()? as usize;
                let text = std::str::from_utf8(r.take(n)?).ok()?.to_string();
                LivePred::EqText { himo_id, text }
            }
            2 => LivePred::Range { himo_id: r.u16()?, lo: r.u64()?, hi: r.u64()? },
            3 => {
                let himo_id = r.u16()?;
                let n = r.u32()? as usize;
                let mut values = Vec::with_capacity(n.min(r.left() / 8));
                for _ in 0..n {
                    values.push(r.u64()?);
                }
                LivePred::In { himo_id, values }
            }
            4 => LivePred::Present { himo_id: r.u16()? },
            5 => {
                let path = r.path()?;
                LivePred::Via { path, pred: Box::new(LivePred::decode(r, depth + 1)?) }
            }
            6 => LivePred::Not(Box::new(LivePred::decode(r, depth + 1)?)),
            7 => {
                let via = r.u16()?;
                LivePred::Exists { via, preds: decode_preds(r, depth + 1)? }
            }
            8 => {
                let mine = r.u16()?;
                let theirs = r.u16()?;
                LivePred::ExistsEq { mine, theirs, preds: decode_preds(r, depth + 1)? }
            }
            9 => {
                let via = r.u16()?;
                let mine = r.opt_u16()?;
                let min = r.u64()?;
                LivePred::CountAtLeast { via, mine, min, preds: decode_preds(r, depth + 1)? }
            }
            10 => {
                let via = r.u16()?;
                let mine = r.opt_u16()?;
                let sum_himo = r.u16()?;
                let min = r.i128()?;
                let signed = r.flag()?;
                LivePred::SumAtLeast { via, mine, sum_himo, min, signed, preds: decode_preds(r, depth + 1)? }
            }
            11 => {
                let n = r.u32()? as usize;
                let mut branches = Vec::with_capacity(n.min(r.left() / 4));
                for _ in 0..n {
                    branches.push(decode_preds(r, depth + 1)?);
                }
                LivePred::Or(branches)
            }
            _ => return None,
        })
    }
}

fn encode_opt_u16(out: &mut Vec<u8>, v: Option<u16>) {
    match v {
        Some(h) => {
            out.push(1);
            out.extend_from_slice(&h.to_le_bytes());
        }
        None => out.push(0),
    }
}

impl AnswerSpec {
    /// 条件 (根への AND)。
    pub fn preds(&self) -> &[LivePred] {
        match self {
            AnswerSpec::Set { preds } | AnswerSpec::Counts { preds, .. } | AnswerSpec::Top { preds, .. } => preds,
        }
    }

    /// `ANS1` の 1 件分の形 (名前は呼び手が書く): 種類 1 byte + 中身。
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        match self {
            AnswerSpec::Set { preds } => {
                out.push(0);
                encode_preds(out, preds);
            }
            AnswerSpec::Counts { preds, group_path, group_himo, sum_himo } => {
                out.push(1);
                encode_u16s(out, group_path);
                out.extend_from_slice(&group_himo.to_le_bytes());
                encode_opt_u16(out, *sum_himo);
                encode_preds(out, preds);
            }
            AnswerSpec::Top { preds, order_path, order_himo, desc, limit } => {
                out.push(2);
                encode_u16s(out, order_path);
                out.extend_from_slice(&order_himo.to_le_bytes());
                out.push(*desc as u8);
                out.extend_from_slice(&limit.to_le_bytes());
                encode_preds(out, preds);
            }
        }
    }

    /// `buf[*off..]` から 1 件読み、 `off` を進める。 途中で切れている / 知らない種類なら None (`off` は進めない)。
    pub(crate) fn decode(buf: &[u8], off: &mut usize) -> Option<Self> {
        let mut r = AnsReader { buf, off: *off };
        let spec = match r.u8()? {
            0 => AnswerSpec::Set { preds: decode_preds(&mut r, 0)? },
            1 => {
                let group_path = r.path()?;
                let group_himo = r.u16()?;
                let sum_himo = r.opt_u16()?;
                AnswerSpec::Counts { preds: decode_preds(&mut r, 0)?, group_path, group_himo, sum_himo }
            }
            2 => {
                let order_path = r.path()?;
                let order_himo = r.u16()?;
                let desc = r.flag()?;
                let limit = r.u32()?;
                AnswerSpec::Top { preds: decode_preds(&mut r, 0)?, order_path, order_himo, desc, limit }
            }
            _ => return None,
        };
        *off = r.off;
        Some(spec)
    }
}

/// 宣言された答えの形 (`ANS1`) の読み書き: 全部の種類の条件が元に戻る、 どこで切れても None (panic しない)、 知らない
/// 種類 / tag は None、 深すぎる入れ子は None。
#[cfg(test)]
mod answer_spec_tests {
    use super::*;

    fn every_pred() -> Vec<LivePred> {
        vec![
            LivePred::Eq { himo_id: 1, value: 30 },
            LivePred::EqText { himo_id: 2, text: "東京".into() },
            LivePred::Range { himo_id: 3, lo: 10, hi: u64::MAX - 1 },
            LivePred::In { himo_id: 4, values: vec![1, 2, 3] },
            LivePred::Present { himo_id: 5 },
            LivePred::Via { path: vec![6, 7], pred: Box::new(LivePred::Not(Box::new(LivePred::EqText { himo_id: 8, text: String::new() }))) },
            LivePred::Exists { via: 9, preds: vec![LivePred::Eq { himo_id: 10, value: 1 }] },
            LivePred::ExistsEq { mine: 11, theirs: 12, preds: vec![LivePred::Present { himo_id: 13 }] },
            LivePred::CountAtLeast { via: 14, mine: None, min: 50, preds: vec![LivePred::Range { himo_id: 15, lo: 31, hi: u64::MAX }] },
            LivePred::CountAtLeast { via: 14, mine: Some(16), min: 3, preds: vec![LivePred::Present { himo_id: 15 }] },
            LivePred::SumAtLeast { via: 17, mine: Some(18), sum_himo: 19, min: -(1i128 << 70), signed: true, preds: vec![LivePred::Present { himo_id: 20 }] },
            LivePred::Or(vec![vec![LivePred::Eq { himo_id: 21, value: 1 }], vec![LivePred::Eq { himo_id: 21, value: 2 }, LivePred::Present { himo_id: 22 }]]),
        ]
    }

    fn specs() -> Vec<AnswerSpec> {
        vec![
            AnswerSpec::Set { preds: every_pred() },
            AnswerSpec::Counts { preds: vec![LivePred::Present { himo_id: 1 }], group_path: vec![2, 3], group_himo: 4, sum_himo: None },
            AnswerSpec::Counts { preds: every_pred(), group_path: vec![], group_himo: 4, sum_himo: Some(5) },
            AnswerSpec::Top { preds: vec![LivePred::Eq { himo_id: 1, value: 0 }], order_path: vec![9], order_himo: 6, desc: true, limit: 10 },
            AnswerSpec::Top { preds: every_pred(), order_path: vec![], order_himo: 6, desc: false, limit: u32::MAX },
        ]
    }

    #[test]
    fn round_trips_every_variant() {
        for spec in specs() {
            let mut bytes = vec![0xAA, 0xBB]; // 前に何かあっても (off から読む)
            spec.encode(&mut bytes);
            bytes.extend_from_slice(&[0xCC]); // 後ろに何かあっても (読んだ所で止まる)
            let mut off = 2;
            let back = AnswerSpec::decode(&bytes, &mut off).expect("decode");
            assert_eq!(back, spec);
            assert_eq!(off, bytes.len() - 1, "読んだ byte 数");
        }
    }

    #[test]
    fn any_truncation_is_none_without_panic() {
        for spec in specs() {
            let mut bytes = Vec::new();
            spec.encode(&mut bytes);
            for cut in 0..bytes.len() {
                let mut off = 0;
                assert!(AnswerSpec::decode(&bytes[..cut], &mut off).is_none(), "{cut} byte で切れた入力が読めてしまう");
            }
        }
    }

    #[test]
    fn unknown_kind_or_tag_is_none() {
        let mut off = 0;
        assert!(AnswerSpec::decode(&[7, 0, 0, 0, 0], &mut off).is_none(), "知らない種類");
        // Set に知らない tag の条件
        let mut bytes = vec![0, 1, 0, 0, 0, 200, 1, 0];
        bytes.extend_from_slice(&[0; 16]);
        assert!(AnswerSpec::decode(&bytes, &mut off).is_none(), "知らない tag");
        // 真偽の byte が 0 / 1 以外
        let mut bytes = Vec::new();
        AnswerSpec::Top { preds: vec![LivePred::Present { himo_id: 1 }], order_path: vec![], order_himo: 2, desc: true, limit: 1 }.encode(&mut bytes);
        bytes[1 + 4 + 2] = 2; // 種類 + 道の数 + 紐 の次が desc
        assert!(AnswerSpec::decode(&bytes, &mut off).is_none(), "壊れた真偽");
    }

    #[test]
    fn nesting_deeper_than_the_limit_is_none() {
        let mut p = LivePred::Present { himo_id: 1 };
        for _ in 0..ANS_MAX_DEPTH {
            p = LivePred::Not(Box::new(p));
        }
        let ok = AnswerSpec::Set { preds: vec![p.clone()] };
        let mut bytes = Vec::new();
        ok.encode(&mut bytes);
        let mut off = 0;
        assert_eq!(AnswerSpec::decode(&bytes, &mut off), Some(ok), "上限ちょうどは読める");
        let too_deep = AnswerSpec::Set { preds: vec![LivePred::Not(Box::new(p))] };
        let mut bytes = Vec::new();
        too_deep.encode(&mut bytes);
        let mut off = 0;
        assert!(AnswerSpec::decode(&bytes, &mut off).is_none(), "上限を越えた入れ子は None");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// Column の代わり。 (himo, eid) → value。
    #[derive(Default)]
    struct Fake {
        cells: BTreeMap<(u16, u32), u64>,
        vocab: Vec<String>,
        /// 並行書き込みの再現用: この cell の読みは列の値を順に返す (尽きたら通常の値)。
        script: Option<((u16, u32), std::collections::VecDeque<u64>)>,
        /// `pull` を呼ばれた (紐, 値) の順 (逆引きで配下を引いたかを見る test 用)。
        pulls: Vec<(u16, u64)>,
    }

    impl CellReader for Mutex<Fake> {
        fn cell(&self, h: u16, e: u32) -> Option<u64> {
            let mut f = self.lock();
            if let Some(v) = f.script.as_mut().filter(|(k, _)| *k == (h, e)).and_then(|(_, seq)| seq.pop_front()) {
                return Some(v);
            }
            f.cells.get(&(h, e)).copied()
        }
        fn vocab_lookup(&self, t: &str) -> Option<u32> {
            self.lock().vocab.iter().position(|v| v == t).map(|i| i as u32)
        }
        fn pull(&self, h: u16, v: u64) -> Vec<u32> {
            let mut f = self.lock();
            f.pulls.push((h, v));
            f.cells.iter().filter(|&(k, vv)| k.0 == h && *vv == v).map(|(k, _)| k.1).collect()
        }
        fn with_himo(&self, h: u16) -> Vec<u32> {
            self.lock().cells.keys().filter(|&&(hh, _)| hh == h).map(|&(_, e)| e).collect()
        }
        fn pull_len(&self, h: u16, v: u64) -> usize {
            self.pull(h, v).len()
        }
        fn pull_range(&self, h: u16, lo: u64, hi: u64) -> Vec<u32> {
            self.lock().cells.iter().filter(|&(k, v)| k.0 == h && lo <= *v && *v <= hi).map(|(k, _)| k.1).collect()
        }
    }

    fn write(reg: &LiveRegistry, f: &Mutex<Fake>, h: u16, e: u32, v: Option<u64>) {
        match v {
            Some(v) => f.lock().cells.insert((h, e), v),
            None => f.lock().cells.remove(&(h, e)),
        };
        reg.touch(h, e);
    }

    #[test]
    fn delta_consolidates_and_flags_reentry() {
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        let q = reg.register(vec![LivePred::Eq { himo_id: 0, value: 30 }], false);
        write(&reg, &f, 0, 1, Some(30));
        write(&reg, &f, 0, 2, Some(30));
        assert_eq!(q.poll_with(&f), LiveDelta { added: vec![1, 2], removed: vec![] });
        // 出て戻る: poll の間に評価されない往復は現在の状態だけを見る = 変化なし
        write(&reg, &f, 0, 1, Some(31));
        write(&reg, &f, 0, 1, Some(30));
        assert!(q.poll_with(&f).is_empty());
        // 出たのを評価 (count が settle する) してから戻る = removed + added
        write(&reg, &f, 0, 1, Some(31));
        assert_eq!(q.count_with(&f), 1);
        write(&reg, &f, 0, 1, Some(30));
        assert_eq!(q.poll_with(&f), LiveDelta { added: vec![1], removed: vec![1] });
        // 入って出る (未報告のまま) = 打ち消し → 何も出ない
        write(&reg, &f, 0, 3, Some(30));
        write(&reg, &f, 0, 3, None);
        assert!(q.poll_with(&f).is_empty());
        assert_eq!(q.count_with(&f), 2);
    }

    /// 差分を取り出したら member の印 (changed / left) は空になる。 残すと次の poll で同じ entity を見直し続け (差分は同じでも
    /// 手間が溜まる)、 left に残った entity は、 後で集合に居たまま印が付いた時に 「出て入り直した」 と誤って出うる。
    /// 印の buffer は使い回すので (`Marks::clear`)、 空にし忘れても差分の答えはほぼ変わらない — 状態を直に見る。
    #[test]
    fn drain_empties_member_marks() {
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        let q = reg.register(vec![LivePred::Eq { himo_id: 0, value: 30 }], false);
        let k = reg.register_keyed(vec![vec![LivePred::Eq { himo_id: 0, value: 30 }]], (vec![], 1)).unwrap();
        let empty = |fam: &Family, slot: usize| {
            let s = fam.settled.lock();
            let m = s.members[slot].as_ref().unwrap();
            m.changed.is_empty() && m.left.is_empty()
        };
        let Kind::One { family, slot } = &q.kind else { panic!("AND の購読") };
        write(&reg, &f, 0, 1, Some(30));
        write(&reg, &f, 1, 1, Some(5));
        write(&reg, &f, 0, 2, Some(30));
        assert_eq!(q.poll_with(&f).added, vec![1, 2]);
        assert!(empty(family, *slot), "初回の報告の後");
        // 出たのを評価してから戻る (left が立つ)
        write(&reg, &f, 0, 1, Some(31));
        assert_eq!(q.count_with(&f), 1);
        write(&reg, &f, 0, 1, Some(30));
        assert_eq!(q.poll_with(&f), LiveDelta { added: vec![1], removed: vec![1] });
        assert!(empty(family, *slot), "出て入り直した後");
        assert_eq!(k.poll_with(&f).added, vec![(1, 5)]);
        assert!(empty(&k.family, k.slot), "鍵付きの初回の報告の後");
        write(&reg, &f, 1, 1, Some(6));
        let d = k.poll_with(&f);
        assert_eq!((d.added, d.removed), (vec![(1, 6)], vec![(1, 5)]));
        assert!(empty(&k.family, k.slot), "鍵付きの鍵の変化の後");
        // 解放 (鍵付きにも left が立つ)
        write(&reg, &f, 0, 1, None);
        reg.freed(1, None);
        write(&reg, &f, 0, 1, Some(30));
        assert_eq!(k.poll_with(&f).reentered, vec![1]);
        assert!(empty(&k.family, k.slot), "鍵付きの出て入り直した後");
    }

    /// 解放された報告済みの根が、 poll の間に同じ eid で条件を満たし直したら removed + added。
    #[test]
    fn freed_root_reported_as_leave_and_reenter() {
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        let q = reg.register(vec![LivePred::Eq { himo_id: 0, value: 30 }], false);
        write(&reg, &f, 0, 1, Some(30));
        assert_eq!(q.poll_with(&f).added, vec![1]);
        write(&reg, &f, 0, 1, None);
        reg.freed(1, None);
        write(&reg, &f, 0, 1, Some(30));
        assert_eq!(q.poll_with(&f), LiveDelta { added: vec![1], removed: vec![1] });
    }

    #[test]
    fn eq_text_matches_after_vocab_appears() {
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        let q = reg.register(vec![LivePred::EqText { himo_id: 4, text: "東京".into() }], false);
        f.lock().vocab.push("大阪".into());
        write(&reg, &f, 4, 9, Some(0));
        assert!(q.poll_with(&f).is_empty());
        f.lock().vocab.push("東京".into());
        write(&reg, &f, 4, 9, Some(1));
        assert_eq!(q.poll_with(&f).added, vec![9]);
    }

    /// user(紐 0 = company ref) → company(紐 1 = city)。 会社の city を書くと配下が出入りし、
    /// 真偽の変わらない書き換えでは展開しない。
    #[test]
    fn via_expands_only_when_truth_flips() {
        const COMPANY: u16 = 0;
        const CITY: u16 = 1;
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        // 会社 100 (city=1) に user 1..=3、 会社 200 (city=2) に user 4
        write(&reg, &f, CITY, 100, Some(1));
        write(&reg, &f, CITY, 200, Some(2));
        for u in 1..=3 {
            write(&reg, &f, COMPANY, u, Some(100));
        }
        write(&reg, &f, COMPANY, 4, Some(200));
        let q = reg.register(vec![LivePred::Via {
            path: vec![COMPANY],
            pred: Box::new(LivePred::Eq { himo_id: CITY, value: 1 }),
        }], false);
        q.seed(&f);
        assert_eq!(q.poll_with(&f).added, vec![1, 2, 3]);
        // 会社 100 が移転 → 3 人とも出る
        write(&reg, &f, CITY, 100, Some(3));
        assert_eq!(q.poll_with(&f).removed, vec![1, 2, 3]);
        // 会社 200 が city 2 → 5 (どちらも偽): 記録値が確定したので展開しない
        write(&reg, &f, CITY, 200, Some(5));
        q.poll_with(&f);
        write(&reg, &f, CITY, 200, Some(6));
        q.poll_with(&f);
        // user 4 を会社 100 に付け替え、 会社 100 が戻る → 4 人入る
        write(&reg, &f, COMPANY, 4, Some(100));
        write(&reg, &f, CITY, 100, Some(1));
        assert_eq!(q.poll_with(&f).added, vec![1, 2, 3, 4]);
        assert_eq!(q.count_with(&f), 4);
    }

    /// 登録の後に初めて書かれた会社 (記録が不明) の、 答えの変わらない書き換えでは配下を引かない。 根の評価で Column から
    /// 真と読んだだけの会社 (記録が無いまま配下が答えに入っている) は、 初めて偽になった時に配下を引いて出す
    /// (`Settled::seen_true`)。
    #[test]
    fn unrecorded_parent_expands_only_if_read_as_true() {
        const COMPANY: u16 = 0;
        const CITY: u16 = 1;
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        // 会社 100 (city=1) に user 1..=3、 会社 200 (city=2) に user 4..=6
        write(&reg, &f, CITY, 100, Some(1));
        write(&reg, &f, CITY, 200, Some(2));
        for u in 1..=6 {
            write(&reg, &f, COMPANY, u, Some(if u <= 3 { 100 } else { 200 }));
        }
        let q = reg.register(vec![LivePred::Via {
            path: vec![COMPANY],
            pred: Box::new(LivePred::Eq { himo_id: CITY, value: 1 }),
        }], false);
        q.seed(&f);
        assert_eq!(q.poll_with(&f).added, vec![1, 2, 3]);
        // 会社 200: 2 → 5 (偽 → 偽)。 記録は不明だが、 真と読んだ根は居ない → 配下を引かない
        f.lock().pulls.clear();
        write(&reg, &f, CITY, 200, Some(5));
        assert!(q.poll_with(&f).is_empty());
        assert!(!f.lock().pulls.contains(&(COMPANY, 200)), "答えの変わらない会社の配下を引いた: {:?}", f.lock().pulls);
        // 会社 100: 1 → 3 (真 → 偽)。 記録は不明 (根の評価で Column から真と読んだだけ) → 配下を引いて出す
        write(&reg, &f, CITY, 100, Some(3));
        assert_eq!(q.poll_with(&f).removed, vec![1, 2, 3]);
        // 会社 200 が真になる → 入る。 会社 100 が真に戻る → 入る
        write(&reg, &f, CITY, 200, Some(1));
        assert_eq!(q.poll_with(&f).added, vec![4, 5, 6]);
        write(&reg, &f, CITY, 100, Some(1));
        assert_eq!(q.poll_with(&f).added, vec![1, 2, 3]);
        // 偽にして親を引き直した後 (真と読んだ印が下りた後) も、 真に戻って根が頼り直せば次の偽で出す
        write(&reg, &f, CITY, 100, Some(4));
        assert_eq!(q.poll_with(&f).removed, vec![1, 2, 3]);
        assert_eq!(q.count_with(&f), 3);
    }

    /// settle で真と評価して記録した会社の記録が、 同じ形の購読が足されて不明に戻されても (`forget_stale`)、 その会社が
    /// 偽になれば配下を出す (根は記録 = 真を使って答えに入ったので、 Column からは読んでいない)。
    #[test]
    fn forgotten_true_record_still_expands() {
        const COMPANY: u16 = 0;
        const CITY: u16 = 1;
        const SIZE: u16 = 2;
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        // 会社 100 (city=2、 size=10) に user 1..=3
        write(&reg, &f, CITY, 100, Some(2));
        write(&reg, &f, SIZE, 100, Some(10));
        for u in 1..=3 {
            write(&reg, &f, COMPANY, u, Some(100));
        }
        let via = |h: u16, v: u64| LivePred::Via { path: vec![COMPANY], pred: Box::new(LivePred::Eq { himo_id: h, value: v }) };
        let q1 = reg.register(vec![via(CITY, 1), via(SIZE, 10)], false);
        q1.seed(&f);
        assert!(q1.poll_with(&f).is_empty());
        // 会社 100 が真になる: settle が会社を評価して記録 = 真、 配下は記録の答えで入る
        write(&reg, &f, CITY, 100, Some(1));
        assert_eq!(q1.poll_with(&f).added, vec![1, 2, 3]);
        // 同じ形で値の違う購読 (city=5、 size=10) を足す = size=10 の会社の記録を不明に戻す (`forget_stale` は全部の穴から遡る)。
        // 登録の時に根まで遡る `walk` は 1 つ目の穴 (city=5) の値で引くので会社 100 に当たらず、 配下は評価し直さない
        // (記録だけが不明に戻り、 誰も会社 100 を Column から読まない)
        let q2 = reg.register(vec![via(CITY, 5), via(SIZE, 10)], false);
        q2.seed(&f);
        assert!(q2.poll_with(&f).is_empty());
        assert!(q1.poll_with(&f).is_empty());
        // 会社 100 が偽になる: 記録は不明だが、 真と評価したことがある → 配下を出す
        write(&reg, &f, CITY, 100, Some(3));
        assert_eq!(q1.poll_with(&f).removed, vec![1, 2, 3]);
        assert_eq!(q1.count_with(&f), 0);
    }

    /// 2 段 (user → company → region) でも同じ: 記録の無い地域の答えの変わらない書き換えは配下を引かず、 根の評価で真と
    /// 読んだだけの地域が偽になれば、 その地域の会社と社員を出す。
    #[test]
    fn unrecorded_grandparent_expands_only_if_read_as_true() {
        const COMPANY: u16 = 0;
        const REGION: u16 = 1;
        const NAME: u16 = 2;
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        // 地域 1000 (name=7) に会社 100、 地域 2000 (name=8) に会社 200。 会社 100 に user 1..=2、 会社 200 に user 3..=4
        write(&reg, &f, NAME, 1000, Some(7));
        write(&reg, &f, NAME, 2000, Some(8));
        write(&reg, &f, REGION, 100, Some(1000));
        write(&reg, &f, REGION, 200, Some(2000));
        for u in 1..=4 {
            write(&reg, &f, COMPANY, u, Some(if u <= 2 { 100 } else { 200 }));
        }
        let q = reg.register(vec![LivePred::Via {
            path: vec![COMPANY, REGION],
            pred: Box::new(LivePred::Eq { himo_id: NAME, value: 7 }),
        }], false);
        q.seed(&f);
        assert_eq!(q.poll_with(&f).added, vec![1, 2]);
        f.lock().pulls.clear();
        write(&reg, &f, NAME, 2000, Some(9));
        assert!(q.poll_with(&f).is_empty());
        assert!(!f.lock().pulls.contains(&(REGION, 2000)), "答えの変わらない地域の配下を引いた: {:?}", f.lock().pulls);
        write(&reg, &f, NAME, 1000, Some(9));
        assert_eq!(q.poll_with(&f).removed, vec![1, 2]);
        write(&reg, &f, NAME, 2000, Some(7));
        assert_eq!(q.poll_with(&f).added, vec![3, 4]);
    }

    /// 親は子の記録を使う (Column を読み直さない)。 記録の後に子が書き換わっても、 その書き込みの
    /// 印で次の settle が子を評価し直し、 鍵が変わっていれば親へ展開する。
    ///
    /// 決定論再現: poll k の中で hub (会社 100) を評価して記録 = 真にした **後** に並行書き込みで
    /// city が偽の値になる。 同じ poll の根 (user 1) は記録 (真) を使うので集合に残る — その書き込み
    /// の印を消費する poll k+1 で hub が偽になり、 user 1 が出る。
    #[test]
    fn parent_uses_record_and_later_change_expands() {
        const COMPANY: u16 = 0;
        const CITY: u16 = 1;
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        write(&reg, &f, CITY, 100, Some(1));
        write(&reg, &f, COMPANY, 1, Some(100));
        let q = reg.register(vec![LivePred::Via {
            path: vec![COMPANY],
            pred: Box::new(LivePred::Eq { himo_id: CITY, value: 1 }),
        }], false);
        q.seed(&f);
        assert_eq!(q.poll_with(&f).added, vec![1]);
        // hub の記録を確定させる
        write(&reg, &f, CITY, 100, Some(1));
        assert!(q.poll_with(&f).is_empty());

        // poll k: hub と user 1 の両方に印。 hub の評価は 1 (真) を読む。 2 番目の読み (= 並行
        // 書き込み後の値) は、 根が記録を使うので poll k では読まれない
        reg.touch(CITY, 100);
        reg.touch(COMPANY, 1);
        f.lock().script = Some(((CITY, 100), [1, 2].into()));
        assert!(q.poll_with(&f).is_empty(), "根は hub の記録 (真) を使う");
        assert_eq!(f.lock().script.as_ref().map(|(_, v)| v.len()), Some(1), "根が hub の Column を読み直した");
        // 並行書き込みの印が届く → hub が偽 → 配下が出る
        reg.touch(CITY, 100);
        assert_eq!(q.poll_with(&f).removed, vec![1]);
        // 真に戻る
        f.lock().script = None;
        reg.touch(CITY, 100);
        assert_eq!(q.poll_with(&f).added, vec![1]);
        assert_eq!(q.count_with(&f), 1);
    }

    /// 同じ形の購読は 1 本の family に束ねられ、 値ごとに振り分けられる。 購読の無い値は鍵の表に
    /// 無い = hub の記録は 「偽」。 その値を後から購読すると、 記録した 「偽」 は今は真 — 記録を
    /// 直さないと、 hub が別の (購読の無い) 値に移った時に 「偽 → 偽」 で展開されず、 配下が
    /// 後から加わった購読に残り続ける。
    /// 上位 k 件の順序 (`FlatSet`) は BTreeSet<(値, eid)> と同じ答えを返す: u32 の値は昇順 / 降順とも 8 B で
    /// 持ち、 窓 (基準から 2^32) の外の値が来たら組に作り直す。 問いの `x` は窓の下 / 中 / 上のどれでも。
    #[test]
    fn flat_set_matches_btreeset() {
        let mut seed = 7u64;
        let mut rnd = move || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            seed >> 11
        };
        for case in 0..4 {
            let mut f = FlatSet::new();
            let mut o: std::collections::BTreeSet<(u64, u32)> = std::collections::BTreeSet::new();
            // 0: 昇順の u32 の値、 1: 降順の u32 の値、 2: 途中で大きな値が来る、 3: 降順に大きな値
            let val = |r: u64, i: usize| -> u64 {
                let v = r % 5000;
                match case {
                    0 => v,
                    1 => u64::MAX - v,
                    2 => if i == 300 { 1 << 40 } else { v },
                    _ => if i == 300 { u64::MAX - (1 << 40) } else { u64::MAX - v },
                }
            };
            for i in 0..600 {
                // 窓の端: 降順の値 0 (= u64::MAX) は基準 + u32::MAX ちょうど
                let x = if i == 0 { (val(0, 0), 1) } else { (val(rnd(), i), (rnd() % 64) as u32) };
                if i != 300 && rnd() % 3 == 0 && !o.is_empty() {
                    let y = *o.iter().nth((rnd() as usize) % o.len()).unwrap();
                    assert_eq!(f.remove(y), o.remove(&y));
                } else {
                    f.insert(x);
                    o.insert(x);
                }
                assert!(!f.remove((x.0 ^ (1 << 63), x.1)) || o.remove(&(x.0 ^ (1 << 63), x.1)), "無い要素を外した");
                assert_eq!(f.len(), o.len());
                assert_eq!(f.first(), o.first().copied());
                assert_eq!(f.last(), o.last().copied());
                for q in [x, (0, 0), (u64::MAX, u32::MAX), (5000, 0), (u64::MAX - 5000, 0), (1 << 40, 3), (NARROW_HI - 1, 9)] {
                    assert_eq!(f.succ(q), o.range((std::ops::Bound::Excluded(q), std::ops::Bound::Unbounded)).next().copied(), "succ {q:?}");
                    assert_eq!(f.pred(q), o.range(..q).next_back().copied(), "pred {q:?}");
                }
                assert_eq!(f.first_k(5), o.iter().take(5).copied().collect::<Vec<_>>());
            }
            let narrow = matches!(f, FlatSet::Narrow { .. });
            assert_eq!(narrow, case < 2, "case {case}: u32 の値だけなら 8 B のまま、 窓の外の値で組に");
        }
    }

    /// 印の整列 (u32 は基数 sort) は sort_unstable + dedup と同じ集合を返す: 入り組んだ昇順の run、 上位
    /// の桁が揃った値 / 散った値、 重複、 整列済み、 短い列。 途中で畳む閾値をまたぐ量も入れる。
    #[test]
    fn marks_take_sorts_and_dedups() {
        let mut seed = 11u64;
        let mut rnd = move || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as u32
        };
        for case in 0..40 {
            let n = [0, 1, 200, 300, 5000, 40_000][case % 6];
            let input: Vec<u32> = match case / 6 % 4 {
                // 会社 c の配下 = c, c + 1000, c + 2000, .. の run を入り組ませる
                0 => (0..n as u32).map(|i| (i % 7) + 1000 * (i / 7) + (rnd() % 3)).collect(),
                1 => (0..n).map(|_| rnd()).collect(),
                2 => (0..n).map(|_| rnd() % 50).collect(),
                _ => (0..n as u32).collect(),
            };
            let mut m: Marks = Marks::default();
            for &x in &input {
                m.add(x);
            }
            let mut want = input.clone();
            want.sort_unstable();
            want.dedup();
            assert_eq!(m.take(), want, "case {case}");
            assert!(m.is_empty());
        }
    }

    /// 書き手の印 (`PendingMarks`): 畳む所まで溜まった時、 bit の方が列より小さければ bit に移り、 その後は bit を
    /// 立てるだけ。 疎な印 (bit の page の表が列より大きい) は今まで通り列を畳む。 取り出すと置いた entity の集合で、
    /// bit の分は昇順・重複なし。 取り出した後は列から始め直す。 `size_for` は移した後の大きさと一致する。
    #[test]
    fn pending_marks_move_to_bits_only_when_smaller() {
        let mut seed = 7u64;
        let mut rnd = move || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as u32
        };
        // (名前, 件数, 値, bit に移るか)
        type Gen = fn(u32) -> u32;
        // 1 回目の満杯は 16385 件 (65540 B)。 100 万の範囲に散ると page 245 枚 (127400 B) で列より大きいので畳み、
        // 2 回目の満杯 (畳んだ数の 4 倍 + 16384 件) で移る
        let cases: [(&str, usize, Gen, bool); 7] = [
            ("密", 100_000, |r| r % 50_000, true),
            ("密・番号が大きい", 100_000, |r| 3_000_000 + r % 50_000, true),
            ("同じ値ばかり", 40_000, |r| r % 7, true),
            ("閾値ちょうど", 16_385, |r| r % 100_000, true),
            ("閾値の手前", 16_384, |r| r % 50_000, false),
            ("2 回目の満杯で移る", 200_000, |r| r % 1_000_000, true),
            ("疎 (1 page に 1 個)", 100_000, |r| (r % 200_000) << 13, false),
        ];
        for (name, n, value, to_bits) in cases {
            let input: Vec<u32> = (0..n).map(|_| value(rnd())).collect();
            let mut pm = PendingMarks::default();
            for &x in &input {
                pm.add(x);
            }
            assert_eq!(pm.bits.is_some(), to_bits, "[{name}] bit に移ったか");
            let mut want = input.clone();
            want.sort_unstable();
            want.dedup();
            if let Some(b) = &pm.bits {
                assert!(pm.marks.list.is_empty(), "[{name}] 移した後に列が残った");
                let size = b.0.len() * std::mem::size_of::<Option<Box<[u64; 64]>>>()
                    + b.0.iter().flatten().count() * std::mem::size_of::<[u64; 64]>();
                assert_eq!(PageBits::size_for(&input), size, "[{name}] size_for と移した後の大きさ");
                let got: Vec<u32> = b.iter().collect();
                assert_eq!(got, want, "[{name}] bit の読み出し (昇順・重複なし)");
            }
            let (mut out, bits) = pm.take_raw();
            out.extend(bits.iter().flat_map(PageBits::iter));
            out.sort_unstable();
            out.dedup();
            assert_eq!(out, want, "[{name}] 取り出した集合");
            assert!(pm.bits.is_none() && pm.marks.list.is_empty(), "[{name}] 取り出した後が空でない");
            pm.add(5);
            assert!(pm.bits.is_none() && pm.marks.list == [5], "[{name}] 取り出した後は列から");
        }
        // 移した後に取り出すと、 列は空で bit だけ (移す前の列の印も bit に入っている)。 bit は昇順
        let mut pm = PendingMarks::default();
        for x in (0..20_000u32).rev() {
            pm.add(x);
        }
        let (list, bits) = pm.take_raw();
        assert!(list.is_empty());
        let got: Vec<u32> = bits.expect("bit に移った").iter().collect();
        assert_eq!(got, (0..20_000u32).collect::<Vec<_>>());
    }

    #[test]
    fn late_range_member_forgets_stale_64_bit_values_in_the_last_band() {
        // ref の先の範囲の穴: 値が同じ帯の中で動いても展開しない (根の記録は古い値のまま)。 後から張った範囲が
        // 帯を割ったら、 割られた帯の領域 (最後の帯なら値の最大 u64::MAX - 1 まで) の記録を忘れさせる。
        // 忘れさせないと、 古い値が新しい範囲に入り今の値が入らない根を新しい member が拾う
        const COMPANY: u16 = 0;
        const BIG: u16 = 1;
        let via = |lo: u64, hi: u64| vec![LivePred::Via { path: vec![COMPANY], pred: Box::new(LivePred::Range { himo_id: BIG, lo, hi }) }];
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        write(&reg, &f, COMPANY, 1, Some(100));
        write(&reg, &f, BIG, 100, Some(1 << 40));
        // 最後の帯 [20, ∞) を含む member
        let a = reg.register(via(20, u64::MAX - 1), false);
        a.seed(&f);
        assert_eq!(a.poll_with(&f).added, vec![1]);
        // 同じ帯の中で動く: 展開しない (a の結果は変わらない)
        write(&reg, &f, BIG, 100, Some((1 << 40) + 1000));
        assert!(a.poll_with(&f).is_empty());
        // 古い値 2^40 を含み、 今の値を含まない範囲
        let b = reg.register(via((1 << 40) - 5, (1 << 40) + 5), false);
        assert_eq!(reg.families().len(), 1, "範囲だけが違う = 同じ family");
        assert!(b.poll_with(&f).added.is_empty(), "根の古い値の記録で新しい member に入った");
        assert_eq!(b.count_with(&f), 0);
        drop((a, b));
    }

    #[test]
    fn late_member_sees_hub_recorded_while_unsubscribed() {
        const COMPANY: u16 = 0;
        const CITY: u16 = 1;
        let via = |v| vec![LivePred::Via { path: vec![COMPANY], pred: Box::new(LivePred::Eq { himo_id: CITY, value: v }) }];
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        write(&reg, &f, COMPANY, 1, Some(100));
        let a = reg.register(via(1), false);
        a.seed(&f);
        assert!(a.poll_with(&f).is_empty());
        // 購読の無い値 5 に移転 → hub を評価して 「偽」 を記録
        write(&reg, &f, CITY, 100, Some(5));
        assert!(a.poll_with(&f).is_empty());
        assert_eq!(reg.families().len(), 1);

        let b = reg.register(via(5), false);
        assert_eq!(reg.families().len(), 1, "同じ形は同じ family");
        assert_eq!(b.poll_with(&f).added, vec![1]);
        // 購読の無い値 7 へ: b から出る
        write(&reg, &f, CITY, 100, Some(7));
        assert_eq!(b.poll_with(&f).removed, vec![1], "hub の古い 「偽」 の記録で展開が止まった");
        assert!(a.poll_with(&f).is_empty());
        // 同じ鍵の重複購読は、 既に集合に居る根を初回 poll で受け取る
        write(&reg, &f, CITY, 100, Some(1));
        assert_eq!(a.poll_with(&f).added, vec![1]);
        let a2 = reg.register(via(1), false);
        assert_eq!(a2.poll_with(&f).added, vec![1]);
        assert_eq!(a2.count_with(&f), 1);
        drop((a, b, a2));
        assert_eq!(reg.active.load(Ordering::Acquire), 0);
        assert!(reg.families().is_empty());
    }

    /// 購読が外れた値は鍵の表からも外れる (購読の無い値どうしの書き換えは展開しない状態に戻る)。
    /// 同じ値をまた購読すると新しい id になるが、 古い id の記録 (hub の記録・根の現在の鍵) が
    /// 残っていても新しい購読に正しく届く。
    #[test]
    fn unsubscribed_key_leaves_table_and_resubscribe_works() {
        const COMPANY: u16 = 0;
        const CITY: u16 = 1;
        let via = |v| vec![LivePred::Via { path: vec![COMPANY], pred: Box::new(LivePred::Eq { himo_id: CITY, value: v }) }];
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        write(&reg, &f, CITY, 100, Some(5));
        write(&reg, &f, COMPANY, 1, Some(100));
        let a = reg.register(via(1), false);
        let b = reg.register(via(5), false);
        assert_eq!(b.poll_with(&f).added, vec![1]);
        // hub の記録を確定させる (記録 = 鍵 (5) の id)
        write(&reg, &f, CITY, 100, Some(5));
        assert!(b.poll_with(&f).is_empty());
        let fam = reg.families()[0].clone();
        assert_eq!(fam.settled.lock().tables[1].len(), 2, "前提: 会社の節に (1) と (5)");
        drop(b);
        assert_eq!(fam.settled.lock().tables[1].len(), 1, "外れた値が表に残っている");
        assert_eq!(fam.settled.lock().tables[0].len(), 1);

        // 書き込み無しで同じ値をまた購読: 根の現在の鍵も hub の記録も古い id のまま
        let c = reg.register(via(5), false);
        assert_eq!(c.poll_with(&f).added, vec![1], "古い id を持つ根が新しい購読に届かない");
        write(&reg, &f, CITY, 100, Some(6));
        assert_eq!(c.poll_with(&f).removed, vec![1], "古い id の hub の記録で展開が止まった");
        assert!(a.poll_with(&f).is_empty());
        write(&reg, &f, CITY, 100, Some(5));
        assert_eq!(c.poll_with(&f).added, vec![1]);
        assert_eq!(c.count_with(&f), 1);
    }

    /// 範囲の違う購読は 1 本の family に束ねられる。 範囲が 2 本ある形は 1 本目だけが穴で、
    /// 2 本目の範囲が違えば別の family。
    #[test]
    fn ranges_share_one_family() {
        let reg = Arc::new(LiveRegistry::new(0));
        let age = |lo, hi| LivePred::Range { himo_id: 0, lo, hi };
        let qs: Vec<LiveQuery> = (0..50).map(|k| reg.register(vec![age(k, k + 10)], false)).collect();
        assert_eq!(reg.families().len(), 1, "範囲の違う購読が別 family になった");
        let two = |k| vec![age(k, k + 5), LivePred::Range { himo_id: 1, lo: 0, hi: k }];
        let a = reg.register(two(1), false);
        let b = reg.register(two(1), false);
        assert_eq!(reg.families().len(), 2, "2 本目の範囲が同じ = 同じ family");
        let c = reg.register(two(2), false);
        assert_eq!(reg.families().len(), 3, "2 本目の範囲が違えば別 family");
        drop((qs, a, b, c));
        assert!(reg.families().is_empty());
    }

    /// ref の先の範囲: 道の上の節は 「帯が変わった時だけ」 範囲の値を親へ運ぶので、 根の記録の値は
    /// 子の今の値と同じ帯のどこか。 購読が増えて帯が割れると両者が別の帯に分かれうる — 割れた帯の
    /// entity を評価し直さないと、 根の古い値で新しい購読の集合が決まる。
    ///
    /// 決定論再現: 売上 75 → 65 ([0, 100] の帯の中なので根は 75 のまま) → [70, 100] を購読
    /// (帯が 70 で割れる。 新しい購読の候補 = 売上 70〜100 の会社には入らないので、 候補の評価
    /// でも直らない)。
    #[test]
    fn range_split_refreshes_values_carried_up_within_a_slab() {
        const COMPANY: u16 = 0;
        const REV: u16 = 1;
        let via = |lo, hi| vec![LivePred::Via { path: vec![COMPANY], pred: Box::new(LivePred::Range { himo_id: REV, lo, hi }) }];
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        write(&reg, &f, REV, 100, Some(75));
        write(&reg, &f, COMPANY, 1, Some(100));
        let a = reg.register(via(0, 100), false);
        assert_eq!(a.poll_with(&f).added, vec![1]);
        write(&reg, &f, REV, 100, Some(65));
        assert!(a.poll_with(&f).is_empty());
        let b = reg.register(via(70, 100), false);
        assert!(b.poll_with(&f).is_empty(), "根の古い値 (75) で新しい購読に入った");
        assert_eq!(b.count_with(&f), 0, "根の古い値 (75) で数えた");
        write(&reg, &f, REV, 100, Some(90));
        assert_eq!(b.poll_with(&f).added, vec![1]);
        assert!(a.poll_with(&f).is_empty());
        write(&reg, &f, REV, 100, Some(69));
        assert_eq!(b.poll_with(&f).removed, vec![1]);
        assert!(a.poll_with(&f).is_empty());
        assert_eq!((a.count_with(&f), b.count_with(&f)), (1, 0));
    }

    #[test]
    fn dnf_distributes_via_and_multiplies() {
        let eq = |h, v| LivePred::Eq { himo_id: h, value: v };
        let or = |a, b| LivePred::Or(vec![vec![a], vec![b]]);
        // Via(1, a OR b) AND (c OR d) = 4 枝、 Via は枝の中に配られる
        let b = dnf(vec![LivePred::Via { path: vec![1], pred: Box::new(or(eq(2, 0), eq(2, 1))) }, or(eq(3, 0), eq(3, 1))]).unwrap();
        assert_eq!(b.len(), 4);
        assert!(b.iter().all(|c| c.len() == 2 && matches!(&c[0], LivePred::Via { path, pred } if path == &vec![1] && matches!(**pred, LivePred::Eq { himo_id: 2, .. }))));
        // 7 個の OR (2 択) の AND = 128 枝 > 上限
        assert!(dnf((0..7).map(|h| or(eq(h, 0), eq(h, 1))).collect()).is_err());
        assert!(dnf((0..6).map(|h| or(eq(h, 0), eq(h, 1))).collect()).is_ok());
        assert!(dnf(vec![LivePred::Or(vec![])]).is_err());
        assert!(dnf(vec![LivePred::Or(vec![vec![]])]).is_err());
    }

    /// `Or`: 両方の枝に居る entity は片方から出ても残り、 両方から出たら出る。 差分は枝の id でなく
    /// `Or` の購読の id で届き、 `count` が先に枝の差分を積んでも束の poll に届く。
    #[test]
    fn or_counts_rows_held_by_several_branches() {
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        let q = reg.register_any(
            vec![vec![LivePred::Eq { himo_id: 0, value: 1 }], vec![LivePred::Eq { himo_id: 1, value: 1 }]],
            false,
        );
        write(&reg, &f, 0, 7, Some(1));
        write(&reg, &f, 1, 7, Some(1));
        assert_eq!(q.poll_with(&f), LiveDelta { added: vec![7], removed: vec![] });
        write(&reg, &f, 0, 7, Some(2));
        assert!(q.poll_with(&f).is_empty(), "もう片方の枝に居るのに出た");
        assert_eq!(q.count_with(&f), 1);
        write(&reg, &f, 1, 7, None);
        let g = LiveGroup::new(&reg);
        g.add(&q);
        // count が枝の差分を積む → 束の poll は Or の購読の id で返す (枝の id は出さない)
        assert_eq!(q.count_with(&f), 0);
        assert_eq!(g.poll_with(&f), vec![(q.id(), LiveDelta { added: vec![], removed: vec![7] })]);
        write(&reg, &f, 1, 8, Some(1));
        assert_eq!(g.poll_with(&f), vec![(q.id(), LiveDelta { added: vec![8], removed: vec![] })]);
        assert!(q.poll_with(&f).is_empty());
    }

    /// 否定だけの節からは候補を引かない: 根に条件が無く、 否定だけの節 (ref 0 の先に値が無い) が肯定の節
    /// (ref 1 の先に値がある) より先に訪れられる形でも、 候補は肯定の節から引く。
    #[test]
    fn candidates_come_from_positive_conditions() {
        // 節を訪れる順は ref の紐の番号で決まるので、 両方の割り当てで
        for (pos, neg) in [(1u16, 0u16), (0, 1)] {
            let reg = Arc::new(LiveRegistry::new(0));
            let f = Mutex::new(Fake::default());
            // 張る前の中身 (登録時の候補を引く = walk を通る)
            write(&reg, &f, 2, 10, Some(5)); // 10 は値がある
            write(&reg, &f, pos, 1, Some(10));
            write(&reg, &f, neg, 1, Some(20)); // 20 には値が無い
            let q = reg.register(
                vec![
                    LivePred::Via { path: vec![pos], pred: Box::new(LivePred::Present { himo_id: 2 }) },
                    LivePred::Via { path: vec![neg], pred: Box::new(LivePred::Not(Box::new(LivePred::Present { himo_id: 3 }))) },
                ],
                false,
            );
            q.seed(&f);
            assert_eq!(q.poll_with(&f).added, vec![1], "肯定の節 = ref {pos}");
            write(&reg, &f, 3, 20, Some(7));
            assert_eq!(q.poll_with(&f).removed, vec![1], "否定の先に値が入ったのに出ない");
            write(&reg, &f, 3, 20, None);
            assert_eq!(q.poll_with(&f).added, vec![1], "否定の先の値が外れたのに入らない");
        }
        // 否定だけの枝は断る
        assert!(dnf(vec![LivePred::Not(Box::new(LivePred::Present { himo_id: 3 }))]).is_err());
        assert!(dnf(vec![LivePred::Not(Box::new(LivePred::Via { path: vec![0], pred: Box::new(LivePred::Present { himo_id: 2 }) }))]).is_err());
    }

    /// `Exists` だけの条件は、 指されている entity を候補にする (schema 層は代表列の `Present` を
    /// 足すのでここを通らない。 engine を直接叩いた時の経路)。
    #[test]
    fn exists_alone_takes_candidates_from_referenced_entities() {
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        write(&reg, &f, 0, 20, Some(10)); // 20 → 10、 20 は中身を満たす
        write(&reg, &f, 1, 20, Some(5));
        write(&reg, &f, 0, 21, Some(11)); // 21 → 11、 21 は満たさない
        write(&reg, &f, 1, 21, Some(6));
        let ex = || vec![LivePred::Exists { via: 0, preds: vec![LivePred::Eq { himo_id: 1, value: 5 }] }];
        assert_eq!(find_once(&f, vec![ex()]), vec![10]);
        let q = reg.register(ex(), false);
        q.seed(&f);
        assert_eq!(q.poll_with(&f).added, vec![10]);
        write(&reg, &f, 1, 21, Some(5));
        assert_eq!(q.poll_with(&f).added, vec![11]);
    }

    /// 束の poll は、 束に入れていない購読 (他の部品が持つもの) の差分を取り出さない — 同じ family の
    /// member でも、 Or の購読の枝でも。 束に入れていない購読は自分の poll で全部受け取れる。
    #[test]
    fn group_poll_leaves_other_subscriptions_alone() {
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        let eq = |v| vec![LivePred::Eq { himo_id: 0, value: v }];
        let mine = reg.register(eq(1), false);
        let theirs = reg.register(eq(1), false); // 同じ family・同じ鍵
        let their_or = reg.register_any(vec![eq(1), vec![LivePred::Eq { himo_id: 1, value: 1 }]], false);
        let g = LiveGroup::new(&reg);
        g.add(&mine);
        write(&reg, &f, 0, 7, Some(1));
        write(&reg, &f, 1, 8, Some(1));
        assert_eq!(g.poll_with(&f), vec![(mine.id(), LiveDelta { added: vec![7], removed: vec![] })]);
        assert!(g.poll_with(&f).is_empty());
        assert_eq!(theirs.poll_with(&f).added, vec![7], "束の poll が他の購読の差分を取り出した");
        assert_eq!(their_or.poll_with(&f).added, vec![7, 8], "束の poll が他の Or の購読の差分を取り出した");
        // 他の束も互いに干渉しない
        let g2 = LiveGroup::new(&reg);
        g2.add(&theirs);
        write(&reg, &f, 0, 9, Some(1));
        assert_eq!(g.poll_with(&f), vec![(mine.id(), LiveDelta { added: vec![9], removed: vec![] })]);
        assert_eq!(g2.poll_with(&f), vec![(theirs.id(), LiveDelta { added: vec![9], removed: vec![] })]);
        assert_eq!(their_or.poll_with(&f).added, vec![9]);
        // 別の束の poll が Or の枝の差分を先に積んでも、 Or の購読の束に届く
        let g3 = LiveGroup::new(&reg);
        g3.add(&their_or);
        write(&reg, &f, 1, 10, Some(1));
        assert!(g.poll_with(&f).is_empty());
        assert_eq!(g3.poll_with(&f), vec![(their_or.id(), LiveDelta { added: vec![10], removed: vec![] })]);
    }

    /// `Or`: 報告済みの entity の slot が解放されて同じ eid で入り直したら removed + added
    /// (枝がそう報告するのを、 枝の数が 1 のまま = 0 をまたがなくても伝える)。
    #[test]
    fn or_reports_reentry_of_freed_slot() {
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        let q = reg.register_any(
            vec![vec![LivePred::Eq { himo_id: 0, value: 1 }], vec![LivePred::Eq { himo_id: 1, value: 1 }]],
            false,
        );
        write(&reg, &f, 0, 3, Some(1));
        assert_eq!(q.poll_with(&f).added, vec![3]);
        write(&reg, &f, 0, 3, None);
        reg.freed(3, None);
        write(&reg, &f, 0, 3, Some(1));
        assert_eq!(q.poll_with(&f), LiveDelta { added: vec![3], removed: vec![3] });
        drop(q);
        assert!(reg.families().is_empty());
    }

    /// 同じ形の `Or` の枝は鍵を 2 つ持つ member 1 つになり (Union を作らない)、 自分の鍵の間を
    /// 動いた entity は出入りしない。 `In` は `Eq` と同じ family。
    #[test]
    fn same_shape_or_is_one_member_with_two_keys() {
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        let eq = |v| vec![LivePred::Eq { himo_id: 0, value: v }];
        let q = reg.register_any(vec![eq(1), eq(2)], false);
        assert!(matches!(q.kind, Kind::One { .. }), "同じ形の枝が Union になった");
        let inq = reg.register(vec![LivePred::In { himo_id: 0, values: vec![2, 3, 2] }], false);
        let one = reg.register(eq(3), false);
        assert_eq!(reg.families().len(), 1, "In / Or / Eq が別 family になった");
        write(&reg, &f, 0, 7, Some(1));
        assert_eq!(q.poll_with(&f).added, vec![7]);
        assert!(inq.poll_with(&f).is_empty());
        // 1 → 2 は q の鍵の間の移動 = 出入りなし (removed + added も出さない)
        write(&reg, &f, 0, 7, Some(2));
        assert!(q.poll_with(&f).is_empty(), "自分の鍵の間の移動で出入りした");
        assert_eq!(inq.poll_with(&f).added, vec![7]);
        write(&reg, &f, 0, 7, Some(3));
        assert_eq!(q.poll_with(&f).removed, vec![7]);
        assert!(inq.poll_with(&f).is_empty(), "In の鍵の間の移動で出入りした");
        assert_eq!(one.poll_with(&f).added, vec![7]);
        assert_eq!((q.count_with(&f), inq.count_with(&f), one.count_with(&f)), (0, 1, 1));
        drop((q, inq, one));
        assert!(reg.families().is_empty());
    }

    /// 束ねた枝のうち text がまだ vocab に無い枝は、 現れた時点で鍵に加わる (他の枝は先に効く)。
    #[test]
    fn or_branch_with_unknown_text_joins_later() {
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        let txt = |t: &str| vec![LivePred::EqText { himo_id: 4, text: t.into() }];
        f.lock().vocab.push("東京".into());
        write(&reg, &f, 4, 1, Some(0));
        let q = reg.register_any(vec![txt("東京"), txt("札幌")], false);
        assert_eq!(q.poll_with(&f).added, vec![1], "解決できる枝が効いていない");
        f.lock().vocab.push("札幌".into());
        write(&reg, &f, 4, 2, Some(1));
        assert_eq!(q.poll_with(&f).added, vec![2]);
        write(&reg, &f, 4, 1, Some(1));
        assert!(q.poll_with(&f).is_empty(), "後から加わった鍵への移動で出入りした");
        assert_eq!(q.count_with(&f), 2);
    }

    /// 既にある鍵に後から加わった member は、 その鍵を **記録している** 根を初回に受け取る。
    ///
    /// 決定論再現: hub の city 1 → 2 (poll しない) → 同じ条件 (city = 1) の購読 B を有効化 (Column
    /// から引く候補に配下は居ない) → city 2 → 1 (poll しない)。 次の poll で hub は評価し直されるが
    /// 記録 (鍵 1) は変わらないので展開されず、 配下の根も遷移しない — 候補で初回の報告を積むと
    /// B に配下が永久に届かない (Or / In で鍵を複数持つ member でも同じ形で起きた)。
    #[test]
    fn late_member_gets_roots_recorded_across_a_flip_and_back() {
        const COMPANY: u16 = 0;
        const CITY: u16 = 1;
        let via = |v| vec![LivePred::Via { path: vec![COMPANY], pred: Box::new(LivePred::Eq { himo_id: CITY, value: v }) }];
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        write(&reg, &f, CITY, 100, Some(1));
        write(&reg, &f, COMPANY, 1, Some(100));
        let a = reg.register(via(1), false);
        assert_eq!(a.poll_with(&f).added, vec![1]);
        write(&reg, &f, CITY, 100, Some(1));
        assert!(a.poll_with(&f).is_empty(), "前提: hub の記録 = 鍵 (1)");
        write(&reg, &f, CITY, 100, Some(2));
        let b = reg.register(via(1), false);
        b.seed(&f);
        write(&reg, &f, CITY, 100, Some(1));
        assert_eq!(b.poll_with(&f).added, vec![1], "記録で鍵 (1) に居る根が後から加わった購読に届かない");
        assert!(a.poll_with(&f).is_empty());
        assert_eq!((a.count_with(&f), b.count_with(&f)), (1, 1));
    }

    /// 後から加わった member の初回の報告は、 同じ鍵の他の member の 「報告済み」 だけでなく
    /// 「印は付いたがまだ poll していない」 根も含む (他の member が count で settle しただけの時)。
    #[test]
    fn late_member_gets_roots_noted_but_not_yet_polled_by_others() {
        const COMPANY: u16 = 0;
        const CITY: u16 = 1;
        let via = |v| vec![LivePred::Via { path: vec![COMPANY], pred: Box::new(LivePred::Eq { himo_id: CITY, value: v }) }];
        let reg = Arc::new(LiveRegistry::new(0));
        let f = Mutex::new(Fake::default());
        write(&reg, &f, CITY, 100, Some(1));
        write(&reg, &f, COMPANY, 1, Some(100));
        let a = reg.register(via(1), false);
        assert_eq!(a.poll_with(&f).added, vec![1]);
        write(&reg, &f, COMPANY, 2, Some(100));
        assert_eq!(a.count_with(&f), 2, "前提: settle 済み (2 は a の印にあり、 報告はまだ)");
        let b = reg.register(via(1), false);
        assert_eq!(b.poll_with(&f).added, vec![1, 2], "他の member が poll していない根が届かない");
        assert_eq!(a.poll_with(&f).added, vec![2]);
    }

    /// `Bits` (roaring の疎 ↔ bitmap chunk、 roaring ↔ 平らな bitset の切り替え込み) が
    /// BTreeSet と同じ集合を持つ。
    #[test]
    fn bits_matches_btreeset_across_mode_switches() {
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut modes = std::collections::BTreeSet::new();
        // (範囲, 付けるか)。 A: 広い範囲に疎 → 1 chunk に密 (bitmap chunk) → 落とす。
        // B: 狭い範囲に密 (平ら) → 落として疎に戻る
        let scenarios: [&[(u32, bool)]; 2] = [
            &[(u32::MAX, true), (9_000, true), (9_000, false)],
            &[(200_000, true), (200_000, true), (200_000, false), (200_000, false), (200_000, false)],
        ];
        for (si, rounds) in scenarios.iter().enumerate() {
            let mut b = Bits::default();
            let mut o = std::collections::BTreeSet::new();
            for (round, &(span, on)) in rounds.iter().enumerate() {
                for _ in 0..40_000 {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let i = if span == 9_000 { 70_000 + (x >> 8) as u32 % span } else { (x >> 8) as u32 % span };
                    b.put(i, on);
                    if on {
                        o.insert(i);
                    } else {
                        o.remove(&i);
                    }
                }
                modes.insert(match &b {
                    Bits::Sparse(r, _) if r.0.iter().any(|(_, c)| matches!(c, Chunk::Dense(..))) => "sparse+dense-chunk",
                    Bits::Sparse(..) => "sparse",
                    Bits::Flat(..) => "flat",
                });
                let at = format!("scenario {si} round {round}");
                assert!(o.iter().all(|&i| b.get(i)), "{at}");
                assert_eq!(b.iter().collect::<Vec<_>>(), o.iter().copied().collect::<Vec<_>>(), "{at}");
                let n = match &b {
                    Bits::Sparse(r, n) => {
                        assert!(r.0.iter().all(|(_, c)| !matches!(c, Chunk::Sparse(v) if v.is_empty())), "{at}: 空 chunk");
                        *n
                    }
                    Bits::Flat(_, n) => *n,
                };
                assert_eq!(n, o.len(), "{at}: 要素数");
            }
            if si == 1 {
                // 100 個まで落とすと疎に戻る
                assert!(matches!(b, Bits::Flat(..)), "前提: 平ら");
                let drop: Vec<u32> = o.iter().copied().skip(100).collect();
                for i in drop {
                    b.put(i, false);
                    o.remove(&i);
                }
                assert!(matches!(b, Bits::Sparse(_, 100)), "疎に戻っていない");
                assert_eq!(b.iter().collect::<Vec<_>>(), o.iter().copied().collect::<Vec<_>>());
            }
        }
        assert_eq!(modes.len(), 3, "全ての形を通っていない: {modes:?}");
    }

    #[test]
    fn drop_unregisters() {
        let reg = Arc::new(LiveRegistry::new(0));
        let q = reg.register(vec![LivePred::Via {
            path: vec![1, 2],
            pred: Box::new(LivePred::Present { himo_id: 3 }),
        }], false);
        assert_eq!(reg.active.load(Ordering::Acquire), 1);
        drop(q);
        assert_eq!(reg.active.load(Ordering::Acquire), 0);
        assert!(reg.with_snap(|s| s.routes.iter().all(Vec::is_empty)).unwrap_or(true));
    }

    /// 並びの索引の一覧: [`MAX_ORDERS`] まで足せて、 その先は Err (古い宣言はそのまま)。 同じ via への同じ宣言は何もしない、
    /// 違う宣言は置き換える。 外した索引は一覧から消えるが、 枠は使ったまま。
    #[test]
    fn add_order_caps_at_max_orders() {
        use crate::order_index::OrderIndex;
        let reg = LiveRegistry::new(0);
        assert!(!reg.has_orders());
        for v in 0..MAX_ORDERS as u16 - 2 {
            assert!(reg.add_order(OrderIndex::new(v, 999, &[30], 1000, 0)).unwrap());
        }
        assert!(reg.has_orders());
        assert!(!reg.add_order(OrderIndex::new(3, 999, &[30], 1000, 0)).unwrap(), "同じ宣言は足さない");
        assert!(reg.add_order(OrderIndex::new(3, 999, &[40], 1000, 0)).unwrap(), "同じ via に違う目盛り = 置き換え");
        assert_eq!(reg.orders().find(|o| o.via == 3).map(|o| o.declared().to_vec()), Some(vec![40]));
        assert!(reg.add_order(OrderIndex::new(3, 998, &[30], 1000, 0)).unwrap(), "同じ via に違う key = 置き換え");
        assert!(reg.order_for(3, 998).is_some() && reg.order_for(3, 999).is_none(), "古い方は見えない");
        assert_eq!(reg.orders().count(), MAX_ORDERS - 2, "置き換えで数は増えない");
        assert!(reg.add_order(OrderIndex::new(4, 999, &[50], 1000, 0)).is_err(), "枠の先 (外した 2 つも枠を使う)");
        assert_eq!(reg.orders().find(|o| o.via == 4).map(|o| o.declared().to_vec()), Some(vec![30]), "足せない時は古い宣言のまま");
        assert_eq!(reg.orders_on(999).count(), MAX_ORDERS - 3, "key の紐からは全部 (via 3 は key 998 に移った)");
        assert_eq!(reg.orders_on(5).map(|o| o.via).collect::<Vec<_>>(), vec![5], "via の紐からは 1 つ");
        assert!(reg.remove_order(5) && !reg.remove_order(5), "外せるのは 1 回");
        assert!(reg.orders_on(5).next().is_none() && reg.orders().count() == MAX_ORDERS - 3);
    }

    /// [`Few`] は昇順・重複なしの並びとして `BTreeSet` と同じに振る舞い、 0 / 1 個の時は heap を持たない形 (`Zero` / `One`) に戻る。
    #[test]
    fn few_matches_a_sorted_set() {
        let mut seed = 11u64;
        let mut rnd = move || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as u32
        };
        let mut few: Few<u32> = Few::default();
        let mut want = std::collections::BTreeSet::new();
        for step in 0..20_000 {
            let x = rnd() % 6;
            match rnd() % 3 {
                0 | 1 => assert_eq!(few.insert(x), want.insert(x), "step {step}: insert {x}"),
                _ => {
                    few.retain(|&y| y != x);
                    want.remove(&x);
                }
            }
            assert!(few.iter().copied().eq(want.iter().copied()), "step {step}: {:?} vs {want:?}", &*few);
            let shape_ok = match &few {
                Few::Zero => want.is_empty(),
                Few::One(_) => want.len() == 1,
                Few::Many(v) => v.len() >= 2,
            };
            assert!(shape_ok, "step {step}: 形が数と合わない ({} 個)", want.len());
        }
    }

    /// [`Marks::sorted`] は昇順・重複なし、 [`Marks::clear`] は空にして、 小さい buffer だけを次に使い回す。
    #[test]
    fn marks_clear_keeps_only_small_buffers() {
        let mut m: Marks = Marks::default();
        for e in [5, 3, 5, 9, 3] {
            m.add(e);
        }
        assert_eq!(m.sorted(), &[3, 5, 9]);
        m.clear();
        assert!(m.is_empty() && m.clean == 0);
        assert!(m.list.capacity() > 0, "小さい buffer は残す");
        for e in 0..1000 {
            m.add(e);
        }
        m.clear();
        assert!(m.is_empty() && m.list.capacity() == 0, "大きい buffer は手放す");
        m.add(7);
        assert_eq!(m.sorted(), &[7], "空にした後も使える");
    }

    /// 書き手の印 (`PendingMarks`) を取り出すと、 列は空で、 取り出した数 (1024 まで) の容量を残す (次の poll までの印を
    /// 伸ばし直さずに置ける)。 印の来なかった列は容量を手放す。 取り出したものは置いた印のまま。
    #[test]
    fn pending_marks_keep_room_for_the_next_poll() {
        let mut pm = PendingMarks::default();
        for e in [9, 3, 9, 1] {
            pm.add(e);
        }
        let (list, bits) = pm.take_raw();
        assert_eq!((list, bits.is_none()), (vec![9, 3, 9, 1], true));
        assert!(pm.marks.list.is_empty() && pm.marks.clean == 0);
        assert!(pm.marks.list.capacity() >= 4, "取り出した数の容量: {}", pm.marks.list.capacity());
        let at = pm.marks.list.as_ptr();
        for e in 0..4 {
            pm.add(e);
        }
        assert_eq!(pm.marks.list.as_ptr(), at, "残した容量の中に置く (伸ばし直さない)");
        let _ = pm.take_raw();
        let (list, _) = pm.take_raw();
        assert!(list.is_empty());
        assert_eq!(pm.marks.list.capacity(), 0, "印の来なかった列は容量を手放す");
        for e in 0..5000 {
            pm.add(e);
        }
        let (list, bits) = pm.take_raw();
        assert_eq!((list.len(), bits.is_none()), (5000, true));
        assert_eq!(pm.marks.list.capacity(), 1024, "残す容量は 1024 まで");
    }
}
