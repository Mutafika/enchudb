# Changelog

EnchuDB の主要 release ごとの変更を時系列で記録。 0.x 段階につき **semver 厳密
ではない**が、 patch (z) は非 breaking、 minor (y) は API/format 変更を含む方針。

## Unreleased

列の履歴を sync する DB (ホストも) で使えるようにする。 **sync する DB で履歴を宣言すると file version 17** になり 0.40.0 以前の
binary で開けない (戻す手順は下の 「互換」)。 宣言の無い DB は 1 byte も変わらず、 oplog・record の wire 形式も 0.40.0 と同じ。
ホストの pull の返事は、 この版の client が求めた時だけ後ろに古い履歴を捨てる求めが付く (0.40.0 以前の client / ホストとの返事の形は
変わらない)。

### Added: sync する DB の列の履歴

`enable_sync_tables` (schema は `enable_sync`) の後に宣言した列は、 履歴を 「書き手の HLC の順の書き込みの集まり」 として持つ。
時点 t の値は t 以前で一番新しい書き込みで、 同じ書き込みの集まりを受けた peer は届いた順によらず同じ答え (`value_at` /
`versions` / `pull_at`) を返す。

- 受けた書き込みは record の書き手の HLC で刻む (受けた時刻ではない)。 順は (wall, logical, 書き手の peer)。 同じ (wall, logical) の
  別の peer の書き込みも peer の順で 1 つに決まる
- LWW で負けた書き込み・外しも履歴に入る (cell は変えない、 時点 t の答えは負けた書き込みも見る)。 同じ record の再配送・再生は重複で
  落ちる
- 削除優先は cell (今の状態) の決まりのまま。 履歴は削除の HLC で線を引く: **削除より前の時刻**の書き込みは、 削除の後に届いても
  消えた行の履歴に入る (cell は変えず、 行は死んだまま)。 **削除より後の時刻**の書き込みは入らない (削除より先に届いた peer では、
  削除が届いた時に履歴から外す)。 2 人が別々に消した行は両方の削除が版に入り、 書き込みは一番古い削除より前の時だけ入る。 よって
  消えた行の履歴は、 どの peer でも 「削除より前の全部の書き込み + 削除」 (消される直前の値を、 どの peer に聞いても同じに答える)。
  自分の行・他の peer の行・ホストの中継・state・WAL の再生・開き直し・落ちた後のどれでも同じ。 消えた行の場所を次の行が使い回した
  後に届いても、 消えた行の鎖に入る (新しい行の履歴には入らない)
- 名前で束ねた行 (同じ主キーの行を別々に作って sync で 1 行にした行。 届いた時に名前で束ねる形も、 別の行として払い出してから
  畳む形 (`pkformer` / `Alias` / #612 の別名) も): 履歴は 2 つの identity の書き込みを書き手の HLC の順に合わせた物。 畳む時に消える
  側の鎖の entry を残る側の鎖へ 1 件ずつ差し込み (遅れて届いた書き込みをまとめて当てるのと同じ)、 消える側の entry は外す。 束ねる前に
  片方だけに届いていた書き込みも、 束ねた後に消える側の宛名 (別名で残る側へ) で遅れて届く書き込みも同じ答え。 値の行集合
  (`pull_at`) は時点によらず束ねた行 1 つとして答える (勧めの 「束ねる前の時点は 2 行」 は取らない: 名前で届いた時に束ねる peer
  では消える側の行が一度も無く、 束ねを知る時も peer ごとに違うので、 「束ねる前」 を peer で揃えられない)。 束ねは新しい書き込みでは
  なく 2 つの identity が同じ行だと知った事なので、 写す entry は確定の線以下でもそのまま差し込む (線で切ると、 束ねを知る時の違う
  peer で割れる): **束ねた行の、 確定の線以下の答えは束ねた時に変わりうる** (確定の線の約束の例外)
- `Engine::history_row_of(world)`: 書き手の世界番号 (相手から届く record の宛名と同じ) の行の、 この DB の番号 (消えた行も)。
  `value_at` / `history` に渡せば、 消えた行の削除より前の値を聞ける
- 値の変わらない書き込みも版になる (sync しない列は落とす): 間に後から別の peer の書き込みが届くと変更になるので、 落とすと届いた
  順で答えが割れる。 `versions` には同じ値の版が並びうる (SQL:2011 の、 同じ値の UPDATE が版を作るのと同じ)
- 確定の線 (`Engine::history_clock` / schema の `history_now_ms`) は **全 peer が受け取り済みの線** (ホストの削除を忘れてよい線、
  client はホストから受けた線)。 線を受けるまでは履歴の始まり。 線以下の時刻の答えは後から変わらない: 線を配った後に届いた線以下の
  時刻の書き込み (戻ってきた client など) は、 LWW で勝てば今の値に当てて履歴は線の直後に 「遅くとも」 (`observed`) で置き、
  負ければ履歴に入れない。 自分で組んだ形の sync は `Engine::set_history_received_line(hlc)` で線を置く
- 古い履歴を捨てる (`delete_history_before`): ホストで呼ぶと求めを列に置き、 ホストは pull の返事で client に配る。 各 peer は
  min(求め, 全 peer が受け取り済みの線) まで捨て、 線が進むたびにその先まで捨て直す。 client で呼んだ求めは配らない (その client
  だけ)。 長く来ない client はホストの忘れてよい線と同じ扱い (線を止めず、 戻ったら取り直し)
- 取り直し (truncation → state) を受けた peer は、 宣言した列の始まりを state の `as_of` へ進める (それより前は
  `BeforeHistoryStart` / `TooOld`: 届かなかった書き込みの分の穴を答えない)。 ホストが client の state を受けた時も同じ
- 宣言は peer ごと (`tables` の `HIS1`、 揃える仕組みは作らない)。 宣言した peer は、 宣言より前の時刻の書き込みが後から届いても
  履歴に入れない (勝つ物は始まりの直後に 「遅くとも」)
- engine の API: `set_history_received_line` / `history_received_line` / `history_trim_requests` / `apply_history_trim_requests` /
  `history_restart_at` / `history_row_of` / `hist_note_unapplied` (`Syncer` が当たらなかった書き込みを渡す) / `hist_wants`。
  `Transport::history_trims` (default は空)
- 列ごとの宣言 (`enable_sync_tables`) は宣言より先: 宣言した後の `enable_sync_tables` は今まで通り断る

### 形 (wire / file)

- 履歴の entry (64 B) の空き 48..52 に書き手の peer (u32)、 heads の写し (48 B) の eid の後ろの空き 12..16 に同じ。 sync しない列は
  0 のまま (0.40.0 と同じ byte)。 列の header の 128.. に、 全 peer が受け取り済みの線・古い履歴を捨てる求め・取り直しで進めた始まり
  (0.40.0 では 0)。 値の行集合の log に差分を外す件 (kind 5、 sync する列だけ)
- `hist/gone.log` (列の履歴を宣言した sync する DB だけ、 #1088 から足した file): 場所を使い回した他の peer の消えた行の identity →
  この DB の行の番号と削除の版数 (1 件 32 B: 相手の peer / 相手の番号 / 行の番号 / 削除の HLC / check)。 使い回す時に足し (write、
  fsync は書き出しで)、 全 peer が受け取り済みの線が削除を越えたら忘れて書き直す。 宣言を全部外すと消す
- 糸なしの entry の印 `PEND` (0x02、 0.40.0 の 「使わない」 bit): 場所の前の住人 (消えた行) の entry を鎖の頭にしない印。 繋いだ entry
  には残らない (落ちて繋ぐ前の entry にだけ disk に残り、 開く時の繋ぎ直しが落とす)
- **file version 17**: 列の履歴を宣言した sync する DB。 0.40.0 は sync する DB の宣言を持ち越すだけ (読みは `Unavailable`) で、
  開いている間の書き込みを履歴に足さずに宣言を残すので、 次にこの版で開くとその間の書き込みの抜けた履歴を気づかずに答える。 それで
  開かせない。 控え (header の 108) と戻し方は v16 と同じ (宣言を全部外すと宣言の前の version へ)。 sync しない DB の宣言は v16 のまま
- ホストの pull (`POST /v2/pull`): client が query に `hist=1` を付けた時だけ、 返事の後ろ (`[配り終えの線][忘れてよい線]`) に印の
  byte (0 / `STALE`) を必ず置き、 その後ろに古い履歴を捨てる求めの列 (`[数 u32]([名前の長さ u16][名前][時刻 u64])*`) を付ける。
  付けない client (0.40.0 以前) への返事は今まで通り。 0.40.0 以前のホストは `hist` を読まずに今まで通りの返事を返す (この版の
  client は求めを受けないだけ: 線は今まで通りの忘れてよい線から取る)

### 互換

- 宣言の無い DB: file・WAL・record・ホストの返事 (`hist=1` を付けない client) は 0.40.0 と同じ。 0.40.0 の peer / ホストと混ぜて
  動く (sync の動きは今まで通り)
- 宣言した sync する DB を 0.40.0 に戻す: 宣言を全部 `drop_history` してから閉じる (v16 と同じ手順)
- 0.40.0 の client (`hist=1` を付けない) とこの版のホスト: client は捨てる求めを受けないだけ (0.40.0 の client は sync する DB で
  宣言できない)。 この版の client と 0.40.0 のホスト: client は捨てる求めを受けない (自分で `delete_history_before` を呼べば、
  min(t, 線) まで捨てる)。 線は両方の版の返事にある

### 外す物 (この版では作らない)

- 改名の分け (#765、 束ねた行を 2 つに戻す道 `split_for_rename` / `split_later_identities`): 今まで通り 「遅くとも」 の entry (時刻は
  列の時計)。 合わせた entry をどちらの identity の物か分けるには entry に元の identity を残す判断が要る。 分けが起きた行の履歴は
  届いた順で答えが割れうる。 束ねる時に消える側の行に削除の版数が載っていた (前の版の DB の生き残り・途中で切れた削除の跡) 行の、
  残る側の cell を落とす所も 「遅くとも」 のまま
- 束ねる時に写さない entry: 宣言の時の値 (peer ごとの始まり)・「遅くとも」 (時刻が peer ごと)・古い履歴を捨てた区間 (土台)
- 削除の前後の残り: (1) 2 人が別々に消した行で、 一番古い削除が届いた時に、 その peer の宣言した列のどれにも値が無かった (作成より先に
  削除が届いた #490 の行を含む) 時、 その削除の時刻は削除の版数 (一番新しい削除だけ) に残らないので、 両方の削除の間の時刻の、 削除の
  後に届いた書き込みを入れてしまう。 (2) `hist/gone.log` の足した件は書き出しまで fsync しない: 電源断でその間の
  件を失うと、 その後に届く削除より前の書き込みは消えた行の鎖に入らない (process が落ちただけなら残る)
- 新しく加わった peer への昔の履歴の配り (履歴の state)。 取り直しを受けた peer は始まりが進む
- replica (`set_replica_mode`) は今まで通り断る。 Leaf の列、 語を回収する DB の Tag の列、 packed / memory、 wasm も 0.40.0 と同じ

### 値段

命令数は cachegrind (Linux arm64 の VM、 全 thread、 `crates/enchudb-sync/examples/column_history_sync_ir.rs`: sync の表と WAL 付きの
DB、 行 1 万、 Number の列 3 本、 書き手の record を `Syncer` で 1000 件ずつ受ける、 回数 N と 2N の差、 3 回の中央値。
`scripts/column-history/sync_ir.sh`)。 手元の x86 / arm64 の機械の数は取っていない。

| 1 回あたりの命令数 | v0.40.0 | 宣言の無い sync する DB | 宣言した列 |
|---|---|---|---|
| 自分の書き込み (WAL 付き) | 10529 | 10412 | — |
| `get_by_id` | 91 | 87 | — |
| 受信 1 件 (LWW で勝つ) | 48820 | 48279 | 49040 |
| 受信 1 件 (LWW で負ける、 最新の 1 つ前に入る) | 25714 | 25463 | 27406 |
| 受信 1 件 (LWW で負ける、 8 つ前に入る) | — | — | 30195 |
| 遅れて届いた書き込みの後の時点 t の 1 行 (`value_at`) | — | — | 563 |

- 宣言の無い sync する DB は v0.40.0 と同じ水準 (差は −1〜−2%、 置き場所の揺れ。 足したのは負けの道の宣言の有無の読み 1 回と、 pull
  ごとの線の置き (宣言が無ければ atomic の読み 1 回))
- 宣言した列の受信の上乗せ: 勝つ物 +760 (+1.6%)、 負ける物 +1940 (+7.6%: entry を足して鎖の途中に入れ、 後ろの 1 件を書き直す)、
  8 つ前に入る物 +4730 (後ろの 8 件を書き直す = 入れた所から後ろの数に比例)
- 宣言した sync しない列の書き換え (`column_history_ir update`、 同じ VM): WAL なし 1539 → 1567 (+28)、 WAL 付き 2489 → 2516 (+27)
  (sync の列かの読みと、 entry の peer の欄の書き込み)

## 0.40.0 — 2026-12-10

minor。 列の履歴 (system-versioned の列、 sync しない DB だけ) を足す (#1083)。 **履歴を宣言した DB だけ file version 16** になり
0.39.0 以前の binary で開けない (戻す手順は下の 「互換」)。 宣言の無い DB は 1 byte も変わらず、 oplog v5・wire 形式・既存の公開 API は
0.39.0 と同じ。

### Added: 列の履歴 (system-versioned の列)

列ごとに変更を全部残し、 過去の時点で読む。 読みの形は SQL:2011 の system-versioned table (`FOR SYSTEM_TIME AS OF / BETWEEN /
FROM ... TO / ALL`) と MariaDB の `DELETE HISTORY ... BEFORE SYSTEM_TIME`。 時刻は UNIX epoch の ms。 sync しない DB だけ。

- 宣言: engine の `Engine::declare_history(col)` / `drop_history(col)` / `history_declarations()`、 schema の
  `TableBuilder::history(col)` (表を作る時。 外すのは engine の `drop_history`)。 履歴は宣言した時から (既に値のある行は
  その値から始まる)。 それより前を聞くと `TemporalError::BeforeHistoryStart`。 WAL は要らない (WAL の無い書き込みは engine の時計で刻む)
- 読み: 1 行の時点 t の値 (`Engine::value_at` / schema の `for_system_time_as_of(t).get(eid, col)`)、 時点 t にその値だった行の集合
  (`pull_at` / `.where_eq(col, v)`、 後で消えた行も入る)、 1 行の版の並び (`history` / `for_system_time_all()` /
  `for_system_time_between(t1, t2)` / `for_system_time_from_to(t1, t2)` の `.versions(eid, col)`: 値・`sys_start_ms`・`sys_end_ms`・
  消えたか)。 版は列ごと (SQL:2011 は行ごと。 行の時点 t の版 = 各列の時点 t の版)。 版に 「誰が」 は持たない (要るならアプリの列に
  履歴を付ける)
- 確定の線: `Engine::history_clock(col)` / schema の `history_now_ms(col)` (engine は `Engine::history_settle_now(col)`)。 この時刻
  以下の時点の答えは後から変わらない (書きかけの書き込みがある間、 壁時計より数 ms 遅れうる)。 `history_now_ms` は ms の単位で、
  同じ ms の後の書き込みも入らない (宣言した列の時計と WAL の時計を次の ms へ進めてから取る)。 その副作用で、 直後に同じ ms に
  書いた変更は次の ms の時刻で刻まれる (壁時計より最大 1 ms 先): 自分の書き込みを `SystemTime::now()` の ms で問うと見えないことが
  ある (書いた後に `history_now_ms` を取り直す)。 履歴の始まりは宣言した ms の終わり (宣言の直後に書き込みの無い列の今も始まり以後)
- `for_system_time_between` / `from_to` の端が逆なら空 (SQL:2011 の ASYMMETRIC)。 表せない先の ms (2^44 − 1 以上) は今の値
- 古い履歴を捨てる: `Engine::delete_history_before(col, t)` / schema の `Table::delete_history_before(t_ms)`。 残す長さは DB が持た
  ない (いつ・どれだけはアプリ)。 entry 約 100 万件の区間ごとに頭から捨てるので、 t より少し古い版が残りうる (`history_starts_at`
  が今の始まり)。 書き手は止めない
- 写し: `copy_to` / `snapshot_export` は `hist/` を写し、 写し先の `tables` に宣言 (`HIS1`) を書く。 写し先は写した時点の
  本体と履歴が揃う (書き手と並べて取っても、 写し先の各行の履歴の最新 = 写し先の cell)
- 電源断・落ちた後に開く時は、 履歴の糸 (同じ行の鎖・行ごとの最新・値の行集合) を 「ここまで作った」 印から戻し、 WAL の再生の後に
  cell と突き合わせる。 cell と違う行は cell の値を 「遅くとも」 の印 (`uncertain`) 付きで足す (時刻は cell の版数、 無ければ
  列の時計の次と開いた時の壁時計の遅い方)
- readonly の process は、 生きた書き手と並んでも履歴を揃った形で読む (書き手が行の鎖を繋ぎ直す間は待つ。 書き換えの数を
  entry の file の header に置く)
- WAL の無い DB で宣言した後は、 `flush` / `flush_clean` が 「きれい」 の印を立てない (印を立てるのは engine を落とす時): `flush_clean`
  で終えて engine を落とさない process の次の open は、 紐名の索引の作り直しと履歴の突き合わせ (表の行 × 宣言した列) を払う
- 断る (宣言が理由付きの `Err`): sync する DB (`enable_sync`、 ホストも)、 Leaf の列、 語を回収する DB (`vocab_reclaim`) の Tag の
  列 (同じ session で `enable_vocab_reclaim` を呼んだ後も)、 packed / memory の DB、 replica (宣言のある DB は replica で開けず、
  `set_replica_mode(true)` は panic)、 wasm (wasm は build はできて、 宣言が断る)。 readonly で開いた process は、 書き手がきれいに
  閉じていない間は履歴の読みが `Unavailable` (今の値の読みは今まで通り)
- 宣言 / 外しは `tables` を書けなければ何も変えずに `Err`。 外しが宣言・列・file を外した後に version を戻せなかった時は `Ok` (警告を
  出し、 次に書き手で開いた時に戻す)
- 開く時に使えない宣言は持ち越す (読みは `Unavailable`、 `drop_history` で外して宣言し直せる): 列の file が無い / 壊れた (backup が
  `hist/` を落とした・magic / 版 / 土台の file が壊れた)、 条件に合わない列 (型・語の回収・sync・表)。 書き手で開くのを断るのは、 file が
  在って開けない時 (EMFILE / ENOMEM / EIO 等) だけ (宣言は捨てない。 原因を直して開き直す)

### 互換

- **宣言のある DB は file version 16** (`header.seg`)。 0.39.0 以前の binary は開かない (`unsupported EnchuDB file version 16`)。
  旧 binary に開かせると書き込みを履歴に足さず、 `tables` を書き直す時に宣言 (`HIS1`) を落としうるため
- 上げる前の version を header の 108 byte 目 (u32) に控える。 宣言のある間に他の理由で上がる印 (v15 の世代など) は控えの方を
  上げる。 宣言を全部外す (`drop_history`) と控えた version に戻し、 欄を 0 に戻す。 **宣言の無い DB は 1 byte も変わらない**
  (version も 108 の欄も、 `tables` の形も)
- 旧 binary に戻す手順: 宣言を全部 `drop_history` してから閉じる。 `hist/` の file は消え、 `tables` から宣言が落ち、 version が
  宣言の前に戻る。 0.38.2 の binary で、 v16 の DB を断り、 外して閉じた後の DB を開いて書けることを確かめた
- v16 を刻んだ後・宣言を `tables` に書く前に落ちた DB や、 外した後に version を戻せなかった DB (宣言の無い v16) は、 この版の
  書き手で 1 度開けば控えへ戻る

### 値段

命令数は cachegrind / callgrind (x86 VM 4 vCPU、 `column_history_ir`: 行 10 万、 Number の列 3 本、 書き手 1 本、 回数 N と 2N の差、
3 回の中央値)。 「全 thread」 は繋ぐ係と WAL の裏の thread も込み。 WAL 付きの数は裏の thread の働く時機で ±100 ほど揺れる。

| 1 回あたりの命令数 | v0.39.0 | 宣言の無い DB | 宣言した列 (書き手 / 全 thread) |
|---|---|---|---|
| `get_by_id` | 99 | 100 | 100 / 100 |
| 1 列の書き換え、 WAL なし | 794 | 813 | 1166 / 1581 |
| 1 列の書き換え、 WAL 付き | 1664 | 1708 〜 1786 | 1986 / 2400 |
| insert (3 列)、 WAL なし | 3146 | 3160 | 3652 / 4089 |
| insert (3 列)、 WAL 付き | 5746 | 5548 〜 5826 | 6164 / 6690 |
| 削除 (3 列)、 WAL なし | 2400 | 2491 | 3010 / 3417 |
| 削除 (3 列)、 WAL 付き | 3511 | 3608 〜 3743 | 4097 / 4504 |

- 宣言した列の書き換えの上乗せ (全 thread): WAL なし +1014 → +768、 WAL 付き +869 → +692 (この版で減らした分: 書き込みの時刻は
  clock を 1 回読むだけ、 列を掴む道を書き込みの道に畳む、 heads を変えた場所を bit で控えて書き出しで並べ替えない、 「繋ぎ直した」
  の fsync を印の間に 1 回、 区間の表の mod → mask)。 残りは entry を足す (書き手 約 350) と繋ぐ係 (約 400)
- 宣言の無い DB: WAL なしの書き換え +2.4%、 insert +0.4%、 削除 +3.8% (列の外しの道に宣言の有無の読みが 2 回)。 読みは同じ
- 時間 (v0.39.0 と交互に 5 run、 行 100 万、 中央値。 VM の揺れが ±10%): 書き込み 847 → 794 ns、 読み 19.6 → 18.7 ns、 値 1 つの
  行の束 15.1 → 15.5 µs、 開く 0.7 → 0.6 ms
- 宣言した列 (3 run): 書き換えの上乗せ 82〜112 ns (値の行集合を見た後 94〜178 ns。 時間は揺れが大きいので命令数で見る)。 disk は
  変更 1 回 64 B (測りで 64.1 B) と行ごとの最新 48 B / 行 (heads は場所 2^16 ごとの塊を初めて書く時に作る)
- 時点 t の 1 行 0.39〜0.42 µs、 時点 t の値の行集合 (約 1000 行) 26〜35 µs、 値を最初に見た時だけ並びを作る 69〜85 ms、 宣言 1 回
  (100 万行) 208〜248 ms、 entry 240 万件の DB を開く 8〜12 ms
- 別の機械で確かめ (Linux arm64 の VM、 cachegrind、 全 thread、 行 10 万、 回数 N と 2N の差): 1 列の書き換えは v0.39.0 → 宣言の無い DB
  → 宣言した列が WAL なし 773 → 798 → 1583、 場所を使い回した DB 866 → 892 → 1710、 WAL 付き 1673 → 1718 → 2530。 `get_by_id` は
  93 / 93 / 93 (使い回した DB 126 / 126 / 126)。 宣言した列の上乗せ +810〜857 は x86 の数と同じ水準、 宣言の無い DB は +2.7〜3.2%
- 書き手 8 本では entry の場所を取る取り合いの上乗せがある (既知の値段。 直すなら WAL に積む所で場所を決める形)

### 外す物 (この版では作らない)

- sync する DB の履歴 (受けた書き込みの時刻・LWW で負けた書き込みの扱い・peer の間の始まりの揃えが要る)
- Leaf の列、 語を回収する DB の Tag の列、 packed / memory の DB

## 0.39.0 — 2026-12-10

minor。 sync する v15 の DB の `prev.seg` の形が `PRV5` に変わる (#1075、 下の Changed。 書ける open が前の形から上げる)。 本体の
file の版 (v15)・oplog v5・wire 形式・公開 API は 0.38.2 と同じ (足したのは `#[doc(hidden)]` の試験の口だけ)。 0.37.x から上げる時の
注意は 0.38.0 の節の 「上げる時の注意」 のまま。 0.38.0 で 「次の版で直す」 とした `prev.seg` の大きさ (#1075)、 位置の印の列の予約 × 4 B
の確保 (#1080)、 0.38 で上がった読み・書き手 1 本・bridge の値段の取り戻し (#1015 / #1016 / #1018)。

0.38.2 と交互に回した時間 (Linux arm64 の VM、 表 100 万行 Number 3 列、 7 run の中央値): 場所を使い回した DB (全 page に印) の
`get_by_id` 5.7 → 4.8 ns (0.84)、 1 行 3 列の読み 22.4 → 19.7 ns (0.88)。 使い回しの無い DB の読みと、 書き込み (1 列の書き換え・
insert・削除) は 0.38.2 と揺れの中で見分けがつかない。 同じ VM の命令数 (cachegrind、 表 10 万行): `get_by_id` (使い回しあり) 149 → 126、 WAL なしの
1 列の書き換え 838 → 773 (0.92)、 WAL あり 1691 → 1674 (0.99)

### Fixed

- **sync する v15 の DB の `prev.seg` が、 使い回した場所の最大まで伸びていた** (#1075)。 場所ごとの配列 (1 場所 32 B) を予約の場所の
  並びのまま置いていたので、 後ろの表で 1 行使い回しただけで数百 MiB の file になり、 APFS は散った使い回しの穴を表 1 つにつき約 32 MB
  実体化した (sparse を保たない写しでは見かけの大きさがそのまま実体)。 配列を 128 場所 = 4 KiB の page に分け、 使い回した場所の page
  だけを file の後ろへ詰めて足す (2 段の目次: 予約 131072 場所ごとに 4 B の目次の目次 → 1024 語の目次の page → 記録の page)。
  表 10 個 (前の 9 個は枠 100 万) の sync する DB で、 後ろの表 (枠 2 万、 満杯) の中の場所を使い回した時の `prev.seg` (Linux / ext4):

  | 使い回し | 0.38.2 見かけ / 実ディスク | この版 見かけ / 実ディスク |
  |---|---|---|
  | 1 行 | 290,103,296 B / 12 KiB | 2,179,072 B / 20 KiB |
  | 100 行を散らして | 306,880,512 B / 572 KiB | 2,527,232 B / 420〜424 KiB |
  | 1 万行を散らして | 306,880,512 B / 1,084 KiB | 2,805,760 B / 848〜1,004 KiB |

  見かけの大きさは header 4 KiB + log 2 MiB + 目次の目次 (既定の予約 2^28 で 8 KiB) + 使った page の数 × 4 KiB (+ 伸ばす先回り
  64 KiB まで)。 実ディスクの数は ext4 の物 (log に積んだ件と使った page の分。 1 万行の分は log に積む件の数で run ごとに
  動く)。 APFS は確かめていない: 書いた所に挟まれた 16 MiB 未満の穴を実体化する (#400) なら、 log の 2 区画の書いていない所
  (各 1 MiB 弱) も実体化し、 `prev.seg` 1 つで約 2 MiB + 使った page の数 × 4 KiB の見込み (0.38.2 は同じ log の穴に加えて、
  散った使い回しのある表ごとに約 32 MB)
  - 書き出しの順には頼らない (msync の中の順も、 kernel が先に書き戻す page も決まらないので、 足した page の中身・header の page
    の数・指す目次の語は、 どの組み合わせでも disk に届きうる)。 正しさは 2 つで持つ: 書ける open は、 page の数より後の page を
    指す目次の語を 0 に戻してその場で書き出してから page を足す。 足す位置に前の open の page の中身が残っていれば、 0 に戻して
    その場で書き出してから足す (足す位置の多くは穴なので書き出さない)。 どちらかの書き出しが失敗した open は、 その後 page を
    足さない (新しい場所の記録は log にだけ)。 読みは page の数の外・0・commit の外の番号を 「記録なし」 と読む。 よって 1 つの
    page の番号を 2 つの場所が指す像と、 前の open の page の中身を記録と読む像は無い。 ただし書き出しの失敗 (I/O の誤り) の後に
    OS を起こし直さずに開き直した open は、 page cache と disk の食い違い (memory は 0 に戻した中身、 disk は前の中身) に気付かない
    (msync の失敗の後は他の segment でも同じ)
  - page を足さない open (上の書き出しが失敗した) で log の区画が一杯になる (1 周期に 21845 回より多く使い回す) と、 新しい場所の
    使い回しの記録は書けない (`FaultKind::DiskSpace` を数え、 文で空き不足と分ける)。 区画が一杯の周期に配列にだけ書いた記録は、
    新しく足した page の中身が届いても page の数か指す目次の語が届かなければ失う (`PRV4` より失う像が少し多い)
  - `prev.seg` の書き出し (`tomb.seg` の前の 2 回の msync とも) は印の付いた 4 KiB page だけ (続いた page をまとめて 8 本まで)
  - 記録の確かめ (場所を含む 22 bit の check)・書き出しの順 (`prev.seg` → 生きている印 → `tomb.seg`)・開く時の窓と戻し・bridge の
    宛名 (`Engine::bridge_row_address`)・log の 2 区画の交互は前のまま
- **位置の印を宣言した列を組む時に、 列の予約 × 4 B を 1 回で取っていた** (#1080)。 `.marks(col)` (#578) の位置の表を
  `max_entities` × 4 B の匿名 mmap で取り (`MAP_NORESERVE` なし = Linux の overcommit の勘定に入る。 2 億で列 1 本 800 MB)、 取れ
  なければ黙って印なしに落ちた (書き換えの後の読みの得が消える)。 #1077 の数え札と同じ 4096 件 = 16 KiB の page に分け、 位置を書く
  時に作る (CAS 1 回)。 組む時に取るのは page の表 (2 億で 390 KB) だけ。 予約 2 億の列に印を宣言して 1 万行を組んで書き換えた時の
  確保: 1 回の最大 390,632 B、 生きている heap の最大 775,208 B (Linux で address space を今 + 512 MiB に絞った process で印が効く)

### Changed

- **`prev.seg` の形が `PRV5` になる** (#1075)。 本体の file の版 (v15)・oplog・wire は変わらない
  - 書ける open は `PRV4` / `PRV3` の `prev.seg` を `PRV5` に上げる: 読める記録 (配列の件・log の 2 区画・書き出した周期と溢れの
    印) を `prev.seg.up` に写して fsync → manifest (`segments`) の `prev.seg` の長さを外して書き出す (縮んだ file を 「切れた」 と読ま
    ない) → rename → dir の fsync。 写しは終わった page から書く (memory は記録の数によらず 0.5 MiB ほど)。 途中で落ちても、 次の
    open は前の形のまま読むか上げ直す (落ちて残った `.up` は消す。 失敗して返る時はその場で消す)。 上げる間に別の process が
    開くと、 manifest を外す前に読み、 置き換えた後の短い file を見ることがある: 「切れた」 と読んだ時は manifest を 1 度読み直して
    確かめ直す (書き手は manifest を置き換えより先に書き出す。 本当に切れた segment は前と同じく開かない)。 上げられなければ警告
    して前の形のまま使う (伸ばす先回りは 0.38.x の予約で止める)。 readonly の open は `PRV4` をそのまま読む (上げない)。 上げる前から
    開いている readonly の process は、 置き換えで外れた前の形の file を読み続け、 上げた後の記録は開き直すまで見えない
  - **0.38.x で `PRV5` の DB を開くと**、 0.38.x は `prev.seg` を 「この binary の形ではない」 と警告して `PRV4` で作り直す
    (0.38.2 で確かめた: DB は開ける)。 その時に入っていた使い回しの記録 (前の住人) は 0 から始まる: 落ちた後に開く時の前の住人の
    戻し、 再生の守り (前の住人宛ての record を新しい住人に当てない)、 bridge の前の住人の宛名が、 その時に記録のあった場所の分だけ
    効かない。 0.38.x に戻すなら、 きれいに閉じてから (落ちた後の戻しに要る記録を残さない。 bridge の宛名の分は残る)
  - 0.38.x が作り直した `PRV4` は、 この版で次に書ける open をした時にまた `PRV5` に上がる
  - `PRV5` の予約 (address space) は目次の分だけ 0.38.x より大きい。 file は使った page の分だけ伸び、 0.38.x の予約 (header + log
    + 32 B × 予約の場所、 64 KiB に切り上げ) を越えるのは、 足した page がそれに収まらなくなった時 (予約のほぼ全部の 128 場所の組に
    page を足した時 = 予約が枠と同じ DB を枠いっぱいで使い回した時) だけ (伸ばす先回りは 0.38.x の予約で止める)。 越えた file は
    0.38.x が開けない (「予約より長い」 と警告して、 使い回しの記録なしで DB を開く。 file は消さないので、 その間の記録は残らない)。
    この file の DB を 0.38.x に戻すなら、 きれいに閉じて `prev.seg` を消してから開く (0.38.x が `PRV4` で作り直す)
- **Windows は `prev.seg` を `PRV4` のまま使う** (#1075 は Windows では直らない)。 Windows の segment は予約の長さの sparse file を
  全部 map し、 開く時に予約の長さまで伸ばす。 `PRV5` の予約 (0.38.x より大きい) にすると、 一度開いただけで 0.38.x が `prev.seg`
  を開けなくなる。 予約は 0.38.x と同じ長さのままにし、 0 から作る `prev.seg` も `PRV4`、 上げる道も無い (前と同じ)。 Windows の
  `prev.seg` は前から見かけが予約の長さ (sparse) で、 実ディスクは書いた所 (NTFS の sparse の割り当ての単位ごと)。 Unix で作った
  `PRV5` の DB を写して開くと読む (予約の中の page まで。 予約より長い file は前と同じく開けない = 使い回しの記録なし)

### 値段 (0.38.2 との比、 x86 VM 4 vCPU、 交互に回した run の中央値。 run の数を書いていない行は 5 run)

| 測り | 0.38.2 | この版 |
|---|---|---|
| 満杯の名前のある表 (10 万行) で消して足す sync する DB: 300 件ごとの `oplog_sync` p50 (#1018 の形、 15 run) | 3.74 ms | 3.69 ms |
| 同じ形の本体の書き出し (`body_msync`) p50 (15 run) | 1.74 ms | 1.71 ms |
| 同じ形で書き手 1 本 (1 万回/秒) の横で回す `oplog_sync` p50 (15 run) | 2.27 ms | 2.26 ms |
| 使い回し 1 回 (消して足す、 page を引く段が増える、 15 run) | 4.48 µs | 4.54 µs |
| bridge の前の住人の宛名の引き (`record_of`、 記録あり / なし) | 40 / 24 ns | 46 / 39 ns |
| 位置の印のある列 100 万行の書き換え 1 回 (#578、 10 run) | 765 ns | 803 ns |
| 同じ列の書き換えの後の範囲 0.1% の読み (10 run) | 23.2 µs | 24.4 µs |

- 宛名の引きは目次の 2 段を読む分 (+6〜15 ns)。 位置の印のある列の書き換えは +5% (page の表を引く分。 位置の表を使わない範囲の
  読みも同じ build 同士で +5% 動いたので、 build の差が混ざっている)

### Changed — 値段 (#1015 / #1016 / #1018)

答えは変えず、 0.38 で増えた値段を 0.37.4 の側へ戻した 3 つ。 数は x86 の VM (4 vCPU) の命令数 (cachegrind、 回数の違う 2 回の差)。

- 世代を持つ DB (v15) の lock を取らない読み (`get` / `get_by_id` / 行の読み) は、 世代 0 の eid (使い回したことの無い場所の行)
  なら読む前の照合をしない (#1015)。 読んだ後の照合は今まで通りで、 古い eid が次の住人の値を返さないことは変わらない (使い回した
  場所の eid は世代が 0 でないので読む前も照合する)。 `get_by_id` 1 回の命令数 (読みの loop 込み、 100 万行): 使い回し 1 つの DB で
  172 → 157 (0.38.2 比 0.91、 0.37.4 は 107)、 全 page に印のある DB で 180 → 161 (0.89)。 1 行 3 列の読み 455 → 396 (0.87、 0.37.4 は 236)
- 書き手 1 本 (#1016): 自分の書き込みの入れ子の深さと門を別の thread-local に分け (深さ 0 → 1 の時だけ門を書く)、 WAL の無い engine は
  印と門の用意をしない、 `tie_to_by_id` が eid の転送を 2 回していたのを 1 回に。 命令数: WAL なしの 1 列の書き換え 878 → 808
  (0.92、 0.37.4 は 718)、 WAL ありの 1 列の書き換え 1706 → 1687 (0.99)、 schema の insert (Number 3 列) WAL なし 4683 → 4437 (0.95、
  0.37.4 は 3672)・WAL あり 7135 → 7084 (0.99、 0.37.4 は 5742)。 残りは #731 の lock の下の照合のやり直し、 #873 の印と門、 #1066 の断り、
  #914 の束ねの確かめで、 答えを変えずには外せない
- bridge (`_sync_ops` へ写す所、 #1018 の内訳の 2): ring の行の 5 列を、 アプリの書き込みの道 (`tie_to_by_id`: 世代の照合と lock の下の
  やり直し・別名・名前の束ね・辞書の押さえ) でなく、 予約の表の行の書き込みで書く。 満杯の名前のある表で場所を使い回し続ける sync する
  DB で、 bridge の 1 件あたりの命令 30.6k → 25.3k (0.83、 0.37.4 は 25.7k)、 bridge の間の minor fault 59 → 37 (0.37.4 は 35)。
  `oplog_sync` 全体は Linux で 0.98 倍ほどで、 差の残り (`prev.seg` の msync #1075、 `pkformer.log` の fsync) は変えていない

## 0.38.2 — 2026-12-07

patch。 on-disk 形式 (本体の file・oplog v5)・wire 形式・公開 API は 0.38.1 と同じ (足したのは `#[doc(hidden)]` の試験・計測の口だけ)。
0.37.x から上げる時の注意は 0.38.0 の節の 「上げる時の注意」 のまま。 短命な読み手 (1 問ごとに process を立てる CLI など) の最初の読みを
速くした 1 つ:

- 開いたばかりの DB の最初の等値の読み (`pull_raw` / `pull_in` / 値の数 `count_value_by_id` / 等値の AND `query_by_id64` など)
  が、 円柱 (値 → eid の索引) を組まずに列をなめて答える (#1076)。 同じ紐の等値の読みが列を何回か分 (列の長さ × 内部の定数 12)
  なめたら組み、 その後は円柱で答える (どの回数で読みが止まっても、 手間は前の 「最初の読みで組む」 の高々 2 倍)。 1 回だけ読んで
  閉じる process は組まない。 70k 行の最初の 1 問が 1.2〜2.1 ms → 45〜61 µs、 1000 万行で 200〜344 ms → 5.6〜7.8 ms
  (x86 VM)。 組まない間は書き手を止めない (前は最初の読みが組む間、 同じ紐の書き手が止まった: 1000 万行で 260 ms ほど)
- 等値の AND は、 円柱を組んだ紐が条件に無ければ全条件の列を 1 回のなめで同時に見る。 組んだ紐があれば、 組んだ紐の中で件数の
  最小の値を軸にし、 組んでいない紐は照らした件数を数えて、 組む値段に届いたら組んで軸の候補に入れる (件数の多い紐を軸に照らし
  続けない。 長く生きる process の AND も前の高々 2 倍、 測って 1.62 倍まで)
- 主キーのある表の insert は重複の確かめで主キーの列を等値で引くので、 開いた後の最初の十数回の insert は主キーの列をなめてから
  組む (1000 万行の表で 1 回数 ms。 合計は前の 「最初の insert で組む」 の高々 2 倍)
- 範囲・`unique_*`・`walk_values`・`total`・`count_range` と live query の購読は今まで通り最初に組む
- 組む前の等値の読みの答えの並びは場所の昇順 (組み立てたばかりの円柱と同じ)。 並びは前から約束ではない (組んだ後に書いた行は後ろに付く)
- 版数と file の形は変わらない

## 0.38.1 — 2026-12-07

patch。 on-disk 形式 (本体の file・oplog v5)・wire 形式・公開 API は 0.38.0 と同じ。 0.37.x から上げる時の注意は 0.38.0 の節の
「上げる時の注意」 のまま。 0.38.0 で入った退行の直し 1 つ:

- 0.38.0 で、 語の回収を有効にした DB (`vocab_reclaim: true`) を作る時・開く時に、 辞書の予約の場所の数 × 4 B を 1 回で確保して
  いた (#708 の 「書き出しを待つ印」。 `max_entities` 2 億で 4 GB、 100 万でも 256 MB)。 Linux の既定 (overcommit 0) はメモリ +
  swap を明らかに超える 1 回の確保を断るので、 予約の大きい DB がメモリの少ない machine で開けずに abort した (#1077)。 印と heap の
  参照数 (#385、 参照数の file を持てない時) を 4096 個 = 16 KiB の page に分け、 page は初めて書く時に作る。 作る時・開く時に取るのは
  page の表 (2 億の既定で 2 MB、 上限 2 MiB) だけになり、 0.37.3 と同じく予約の大きい DB を小さい machine で開ける。 DB の形は
  変わらない

## 0.38.0 — 2026-11-23

minor。 **本体の DB の file が v15 になりうる** (最初に消えた行の場所を使い回した時。 0.37.4 で開けない) のと、 **oplog (WAL) の
file が v5 になる** (0.37.x 以前で開けない) のが大きい変化。 v15 の DB は `gen.seg` (形 `GEN3`)・`prev.seg` (sync する DB)・
`eidalias` 版 2 を持つ (v14 以下の DB の本体の file の形は変わらない)。 wire の batch の形は同じで、 ホストとの間に 2 つ印が増えた
(publish の query `acked` と返事の印 `BEHIND`、 pull の返事の後ろの `STALE` 1 byte)。 どちらも古い相手は読まないだけで、
0.37.4 の peer / ホストと混ぜて sync できる (下の 「切る前の確かめ」 で 8 通り × 2 つの筋書きを回した)。 使い方の変化で大きいのは、
**sync を有効にした DB は WAL 付きの session でしかユーザの表の行を書けなくなる** こと (#1066、 下の 「上げる時の注意」 の頭)。
v0.37.4 の後に master へ入った PR 157 本 (#721〜#1073)。 最後の 12 本は 0.38 を切る前の全体の読み直し (review) とその直し。

- 消えた行の場所を使い回した後、 古い eid への読み書きが使い回した別の行に当たっていた (#731)。 eid の local を 世代 | 場所 にし
  (file v15、 `gen.seg`)、 sync の相手にも使い回した行が新しい行として届くようにした (#863)
- 書き出し (checkpoint) が、 WAL に積んだだけで cell にまだ当てていない record を越え、 落ちると changefeed の記録と `_sync_ops`
  にあって本体に無い値ができた (#850、 0.34 から)
- 電源断の後に、 前の周の record を正しい record として再生し、 `oplog_sync()` の返った値が前に戻ることがあった (#851、 0.36.0 から。
  oplog v5)。 ほかに電源断・落ちた後に開く時の穴を塞いだ (#705 #706 #707 #708 #709 #801 #806 #813 #856 #857 #858 #864 #880 #881 #884
  #992 #1008 …)
- sync / ホスト: ホストの中継・state の取り直し・cursor の進め方で、 record が黙って届かない / 行が割れる形を直した。 書き手の
  state に入る物を広げた (下の 「state の約束」)
- sync する DB の削除が落とした cell が tombstone (`tomb.seg`) より先に disk に届き、 電源断の後に行が名前の無い行として生き返る /
  手元でだけ黙って消えて相手と食い違った (#978)。 本体の書き出しの段の間、 削除は cell を落とす前で待つ (削除の門、 #997。 削除の p99 が
  上がる、 下の 「値段」)
- WAL 付きの open が、 WAL の file の stat の一時の失敗を 「WAL が無い」 と読み、 WAL を作り直して再生していない record を黙って捨てていた
  (0.37.x 以前から、 #986)
- sync の ring (`_sync_ops`) を読む道を表の枠だけにし、 配る側を (書き手, 版数) で先に絞る (ring 100 万行・生きている行 60 万の DB で、 最後の 1 万件を配る beat が peer 30 本で 1.3 s → 23 ms)
- 0.38 を切る前の読み直しで、 この版で入った道 (場所の使い回し・受信・changefeed・開く道) の穴 20 件ほどを直した (#1032 #1048 #1049
  #1051 #1061 #1065 #1068 #1069)。 sync する DB の WAL なしの書き込み (版数が付かず相手に配られない) を断り (#1066)、 開く時の突き合わせ (v15 の DB)
  が完了させた削除を削除の時刻の下限の tombstone で配る (#1046 / #1047)
- この版の途中で入った退行のうち、 `get` (v14 の DB) と書き手 8 本の削除を 0.37.4 に戻し (#1020 / #1022)、 満杯の名前のある表の名前の記録の
  書き出しを一部戻した (#1028、 残りは下の 「値段」)。 eid の並びを受ける集計は、 v14 の表と v15 で消したことの無い表では eid ごとの照合を省く (#1064 / #1072 / #1073)。
  書き手 1 本の書き込みと、 場所を使い回した DB (v15) の読みと集計は 0.37.4 より遅いまま (下の 「値段」)

**上げる時の注意 (互換)**:

いちばん大きい 2 つ:

- **sync を有効にした DB (`enable_sync_tables` / schema の `enable_sync`) は、 WAL 付きの session でしかユーザの表の行を書けない**
  (#1066、 PR #1069)。 build phase (`finish_with_oplog` / `concurrentize_with_oplog` の前)・`open_standalone`・schema の `Database::open`・
  WAL なしの `finish_concurrent`・WAL を持てない engine (`from_bytes` の Memory backing / wasm) では、 行の払い出し (`entity_in` / insert)・
  書き込み (`tie*` / `try_tie*` / update / `content` / `untie`)・削除 (`delete` / `try_delete`) を何も変えずに断る (`FaultKind::NoWal`。
  schema は `SchemaError::WriteRejected(TieRejected::Fault(FaultKind::NoWal))`、 戻り値の無い道は fault を数えて何もしない)。 前はその書き込みに
  版数が付かず、 bridge にも #451 の作り直しにも拾われないので **相手に一度も配られなかった** (消した行は tombstone なしで死に、 遅れた受信で
  生き返った)。 **初期の行は `finish_with_oplog` / `open_with_oplog` の後に書くこと**。 断らないもの: 予約の表 (`_sync_ops` / `_sync_peers` /
  `_cursors` / `define_reserved_table`)・相手から受けた書き込み・開く時の修復と WAL の再生・sync の表の無い DB・読み。 query_lang の
  `~` / `-` は断られたら `Error` を返す (前は偽の成功。 CLI は `open_standalone` で開く)
- **場所を使い回した sync の DB (v15) が電源断の後に開いて、 自分の行の削除を仕上げた時、 相手はその書き手の state を取り直す** (#1046 /
  #1047、 PR #1068)。 開く時の突き合わせ (`gen.seg` と生きている印を比べる、 v15 の DB だけ = 場所を使い回したことの無い v14 の DB では起きない)
  が完了させた削除 (`gen.seg` だけ死んでいた削除 / 生きている印だけ届いた削除) は、 tombstone を削除の時刻の下限 (その行の cell の版数の最大の
  直後) で置き、 #451 が作り直す。 下限は配った版数以下のことが多いので record を載せずに floor を上げ、 相手は floor で抜けを知って `bootstrap_pull` で
  state 全体を取り直す (ホストの形では、 ホストが書き手の state を受けて下の client 全員に floor を配る = 全員が取り直す)。 **0.37.4 の
  ホストは floor を下の client に配らないので、 その下の client にこの削除は届かない。 ホストから先に上げる**。 (0.37.4 にはこの突き合わせ
  自体が無い。 この版の途中の開発版は、 `gen.seg` だけ死んでいた削除を今の時刻の Delete 1 件で配り (名前の削除優先で、 本当の削除の後に同じ名前で
  足し直した行まで消しえた = #923 の形)、 生きている印だけ届いた削除は何も配らなかった)

形式の変化と、 0.37.4 に下げる手順 (「切る前の確かめ」 で 0.37.4 と 0.38 の binary で確かめた所に (確かめた) と書いた):

| 形式 | 変わる時 | 0.37.4 で開くと | 0.37.4 に下げる手順 |
|---|---|---|---|
| oplog file v5 (#860) | 0.38 が書き手として開いた WAL を最初に畳む時 (A の区画が空なら開いてすぐ)。 0.37.4 の DB を 0.38 で開いて書いて閉じると v5 (確かめた) | `WAL version 5 unsupported (expected 4, 3 or 2)` で断る。 DB の file は 1 byte も変えない (確かめた) | **0.38 できれいに閉じてから `{db}/oplog` を消す** (確かめた: 消した後の 0.37.4 は同じ中身を読み、 書けて、 WAL は v4 で作り直す。 また 0.38 で開くと v5 に戻る)。 0.38 が畳む前に落ちた DB の WAL は v4 のままで、 0.37.4 がそのまま開いて 0.38 の record を再生する (確かめた。 ただし下の `pkformer.log` は読まない) |
| 本体の file v15 (#885) | 最初に場所を使い回した時だけ (枠を使い切った表で消して足す時など)。 消しただけ・使い回しの無い DB は v14 以下のまま | `unsupported EnchuDB file version 15` で断る (`{db}/oplog` を消しても同じ)。 DB の file は変えない (確かめた) | **戻せない** (v15 → v14 の手順は無い) |
| `gen.seg` の形 `GEN3` (#1012) | v15 の DB だけ。 0.37.4 の後の開発版 (#885〜#1012 の前の master) が作った `GEN2` は、 0.38 の書き手の open で `GEN3` に上がる (readonly は書かない) | (v15 なので開けない) | 戻せない (v15 と同じ)。 開発版の binary は `GEN3` を断る (`gen.seg: not a generation segment`) |
| `prev.seg` (#946) | sync する v15 の DB だけ (使い回した場所の前の住人の記録) | (v15 なので開けない) | 戻せない (v15 と同じ) |
| `eidalias` 版 2 (#1006) | v15 に移り終えた DB だけ。 v14 以下の DB は版 1 のまま (0.37.4 と同じ byte) | (v15 なので開けない) | 戻せない (v15 と同じ)。 v15 に移る途中で落ちた DB (header が v14) は版 1 のまま |
| `pkformer.log` (#750 / #987) | 名前のある表の名前の記録 (`pkformer`) が変わった時 (v14 の DB でもできる) | 開ける。 log の分を読まない (落ちた後の DB を 0.37.4 で開くと前の名前の一部を失い、 0.37.4 が `pkformer` を書き直すと log の分は消える) | **0.38 で一度開いてきれいに閉じてから** (log が header だけ 24 B になり、 中身は `pkformer` に移る。 確かめた)、 `{db}/oplog` を消して 0.37.4 で開く |

v15 に上がるのを止める設定は無い。 場所を使い回す (= v15 に上がる) のは、 枠を使い切った表 (と `max_entities` に届いた anonymous の `entity()`)
に消した場所がある時だけで、 枠に余地があれば消した場所は使い回さない。 0.37.4 に下げる道を残したいなら、 枠を使い切る前に足しておく
(`grow_table` / schema の `with_capacity`)。

本体の file (DB の directory):

- **file v15 (#885、 #731)**: 上がるのは **最初に場所を使い回した時だけ**。 v15 は場所ごとの世代の segment `gen.seg` (2 B / 場所) を持つ
- v15 の DB を書き手として開く時、 払い出し済みの場所まで `gen.seg` を伸ばせない (ディスクの空き不足) と開かない (`StorageFull`)。
  読むだけなら `open_readonly` / `open_immutable` は伸ばさずに開ける。 `gen.seg` の大きさは払い出した場所の **最大** に比例する (場所の
  数ではない。 表 10 個 × 枠 100 万で後ろの表に行がある DB は 17.6 MiB) (#977、 #970)
- **`gen.seg` の形 `GEN3` (#1012、 #992 / #1008)**: 場所ごとの 2 B の空き bit に 「開く時の突き合わせの後始末待ち」・「場所の最後の行は
  今 − 2」・「場所の最後の行は使い回しの途中の行だった (相手に配っていない)」 の印を置く (前は後始末を memory にだけ持ち、 その途中で落ちる /
  開くのを断ると、 死んだ場所の cell が値の引きに出続け、 tombstone の届いていない削除の Delete が作り直されなかった。 世代を 2 つ上げた
  場所の最後の行を実在しない番号で読んだ)。 `GEN2` は読めて、 書き手として開く時に `GEN3` に上がる (readonly は書かない)
- **`prev.seg` (#946)**: sync する v15 の DB だけに、 使い回した場所の前の住人の記録 (magic `PRV4`、 header 4 KiB + log 2 区画 各 1 MiB +
  場所ごとの配列 32 B) ができる。 v14 以下・packed・sync しない DB には作らない
  - 場所ごとの配列は、 使い回した場所の最大まで伸びる (32 B × 場所)。 表 10 個・各枠 100 万の DB で後ろの表で 1 行使い回すと、 見かけ 277 MiB /
    実ディスク 48 KiB。 使い回しが表の中に散るとその表 1 つで実ディスク約 32 MB (APFS が書いた所の間の穴を埋める、 #400 と同じ)。 sparse を
    保たない写し (`cp`・バックアップ) は見かけの大きさになる。 直すのは次の版 (#1075)
- **`eidalias` 版 2 (#1006、 #993 / #994)**: v15 の DB の sidecar `eidalias` (名前で畳んだ他の peer の行の別名) は、 別名ごとに指す行の世代を
  持つ (1 件 12 → 16 B)。 新しい binary は両方を読む
- HTTP の `GET /bootstrap` (DB の file を丸ごと写して replica を始める) は、 元の DB が v15 なら 0.37.4 の replica が開く時にエラーになるはず
  (黙らない。 確かめていない) (#885)
- **`pkformer.log` (#750、 #987)**: 名前の記録 `pkformer` の変わった分の追記 (`pkformer` 自身の形 (版 4) は同じ)。 きれいに閉じると header だけに
  なる。 `/bootstrap/pkformer` は log を当てた形を配る
  - #987 から、 `pkformer` の無い DB の最初の書き出しは `pkformer.log` だけを書き、 consumer の次の周期 (≤ 100 ms) で `pkformer` に
    まとめ直す。 0.37.4 から上げた DB の最初の書き出しも、 `pkformer` を並べ直さずに続きの log を作る。 その間に落ちて、 0.38 で開く前に
    0.37.4 で開くと前の名前を 1 つも読まない (その 0.37.4 の session が場所を使い回した後に 0.38 で開き直すと、 log の前の名前が今の住人に
    当たる)。 落ちた後に 0.38 で開けば、 開いた session の最初の周期で `pkformer` に並べる
  - まとめ直しの途中で落ちると一時 file `pktombs.compact.tmp` / `pkformer.compact.tmp` / `pkformer.log.compact.tmp` が残る (次のまとめ直しが
    上書きする。 DB の写し (`copy_db_dir`) には入らない) (#987)
- sync の表を持つ DB が file v14 (0.30 以前で開けない) に上がるのが、 最初の bridge でなく、 WAL 付きの書き手として開いた時になる (#855。
  0.37 の書き手が開いた DB は WAL が v4 なので、 0.36 以前ではもともと開けない)
- ホストの置き場 `<cursor_path>.clients` に行 `T <ms>` (ホストが動いていた時間) が増える。 0.37.4 は読み飛ばす (#745)

oplog (WAL) の file:

- **oplog file v5 (#860、 #851)**: record の周の印に record の CRC を結ぶ。 配置と大きさは v4 と同じで、 違うのは header の版だけ。
  **0.37.x 以前の binary では開けない**。 下げる手順は上の表 (v3 / v4 の時と同じ。 閉じた時点で中身は全部本体に当たっている)
- v4 以前の file は読めて、 畳む時に v5 になる: 2 区画の形では A を畳んだ時か A が空の時 (B を畳む時に A が書き足し中なら v4 のまま、
  次に A を畳んだ所で v5)。 v5 に結ぶ前の区画には今まで通りの形の印を書くので、 v4 のままの WAL は 0.37.4 が読める。 穴のある v4 の file は、
  開く時に新しい区画を畳む道 (#663) で開いただけで v5 になることがある。 32 KiB 未満の WAL は 1 区画の形で版の数は 6
  (`OPLOG_FILE_VERSION_ONE_HALF`)
- 0.37.4 が電源断の像 (#706 / #707 の形) を作って落ちた oplog は開けるが、 その 1 回は古い値を当てる (見分ける手掛かりが file に無い) (#729)

wire とホスト (上げる順は **ホストから**):

- **publish の `acked` と印 `BEHIND` (#965、 #961)**: client は `POST /v2/publish` の query に 「ホストが受けた」 と思う位置
  (`acked=peer:wall.logical.peer,...`、 64 個まで) を付け、 ホストは自分の cursor がそこまで届いていなければ当てずに返事の 1 byte 目に印
  `BEHIND` (= 4。 `NEED_STATE` = 1 / `STALE` = 2 と同じ欄) と今の位置を返す。 0.37.4 のホストは query を読まない、 0.37.4 の client には
  `BEHIND` を返さない。 **直るのはホストと client の両方を上げた時で、 他の 3 通りは前と同じ答え (壊れる組み合わせは無い)**。 要求の数は
  増えない。 query を作り直す proxy を挟むと確かめが黙って止まる (誤って `BEHIND` にはならない側)。 `HttpHostTransport` は
  `publish_since(Hlc::ZERO)` で回すこと
- **pull の返事の後ろの `STALE` (#744、 #712)**: 外された client (と外された後に戻った client) の時だけ、 `POST /v2/pull` の返事の後ろに印 1 byte。
  印の無い返事は今までと同じ byte 列。 直るのは両方を上げた時。 0.37.4 の client は印の付いた返事の線を ZERO と読む (何も忘れない、
  `rebase_required` は立たない = 今までと同じ)
- ホストが当てた後の WAL の書き出しに失敗した publish の返事は 503 (前は 200 + ack) (#963)。 0.37.4 の client も 200 でない返事は読まない
- ホストは求めていない `POST /v2/state` を 409 で断る (#721、 #699)
- wire の自分の行の世界番号が 世代 | 場所 になる (#910、 #863)。 形 (u64) は同じ。 0.37.4 は他の peer の番号を写像の鍵としてだけ使うので、
  0.37.4 の peer / ホストと混ぜても届く。 0.37.4 の書き手が使い回した行は今まで通り相手に現れない
- changefeed / `audit` の record の eid は世代込み (アプリの eid と同じ形) (#885)

混ぜて動かす時 (どの直しがどちらを上げると効くか):

| 直し | 直るのは |
|---|---|
| ホストが負けた record も中継する (#698)、 replica の state の `as_of` (#710)、 別の peer が書き換えた Tag の cell (#711)、 求めていない state を断る (#699)、 抜けを floor で知らせる (#783 の 2 つ目)、 何も当たっていない行を掃除で消さない (#923 の一部) | ホストを上げた時 (client は 0.37.4 でよい) |
| state に他の peer の行への書き込み・外した cell・自分の行の削除・他の peer が消した自分の行の削除を入れる (#761 #766 #784 #800 #923) | state を作る書き手 (author) を上げた時 (0.37.4 のホストでは、 下の 「ホストから先に上げる」 の形が残る) |
| 使い回した行が相手に現れる (#863)、 消えた行を指す ref が使い回した行を指さない (#731)、 使い回した自分の消えた行の削除と名前 (#914 #915) | 使い回す書き手を上げた時 (ホスト・受け手は 0.37.4 でよい) |
| 作り直した / 戻したホストに送り直す (#961)、 外された client の `STALE` (#712) | 両方を上げた時 |
| v15 の DB で開く時の突き合わせが仕上げた削除が下の client に届く (#1046 / #1047。 floor で取り直させる) | 書き手とホストの両方を上げた時 (0.37.4 のホストは floor を下に配らない) |

- 混ぜた sync で、 どの組み合わせでもエラー・拒否・panic は出ていない (各 PR 本文の #860 の 8 通り、 #910 / #921 の 5 通り、 #942 / #951 の
  6 通り、 #963 / #965 の 4〜6 通りと、 この版を切る前の 8 通り × 2 つの筋書き)
- **ホストから先に上げる**: 0.37.4 の受け手 (ホスト) の掃除は宛名の番号だけで数えるので、 新しい書き手の state の 「他の peer の行宛ての
  Tie / Untie / Delete」 が、 同じ番号の書き手の消した行を 「state にある」 ことにして掃除を止め、 その行が古い受け手に残る (#767、 #773)
- 版を混ぜている間は、 古い側が直していない形 (上の表) はそのまま残る

state の約束 (書き手の state に入る物を広げた。 wire の形・`StateBatch` の形・record の種類は同じ):

- 書き手の state (`Engine::state_records`) に、 自分の行の cell に加えて:
  - 他の peer の行のうち版数が自分の時計の cell (宛名は行の世界番号) (#767、 #761)。 rustdoc の 「書き手の state は書き手が作った行だけ」
    を変えた。 ホストを置かない形で書き手から直に取り直す peer では、 その行をまだ持たない peer にその cell だけの行ができる (行の持ち主の
    record が届くと名前で束なる)
  - 自分が外した cell の `Untie` と、 自分が消した他の peer の行の `Delete` (#773、 #766)
  - 自分の行の削除の `Delete` (版数は削除の版数) (#804、 #784 / #800)。 `Syncer` が配る自分の state は、 ホストから受けた 「忘れてよい線」
    より前の自分の行の削除を外す
  - **他の peer が消した自分の行の削除** (書き手は自分、 版数はその削除の版数) と、 消えた自分の行を指す Ref (#951、 #921、 #923 の残り)
- replica (ホスト) が配る author a の state: a の行を別の peer が書き換えた Tag の cell は書いた peer の record の形 (`author_peer != a`)
  (#743、 #711)。 版数の時計が a の物を全部 a の record の形で (他の行への書き込み・untie・削除・この replica の行を指す ref) (#822)。
  `as_of` は replica が a の record を受けた位置 (#739、 #710)
- ホストの `_sync_ops` は 「ホストが当てた record」 から 「ホストが受けた record」 になる (LWW で負けた record も batch の順のまま中継する)
  (#740、 #698)。 ホストでない中継は今まで通り当たった record だけ
- state が大きくなる: 消して足した後の state の合成で 30 万 → 50 万 record (#921 の測り)、 untie / 削除 1 件 111 B (#822 の測り)

engine / schema の API の約束が変わる所:

- **concurrent の DB (`finish_with_oplog` / `open_with_oplog` / WAL なしの `finish_concurrent` の後) では、 schema の `enable_sync` /
  `prepare_cursors` / 新しい表の `db.table(..).build()` / 既にある表に Ref 列を足す `build()` が `SchemaError::Internal` を返す** (#1027、 #1024)。
  前は consumer が走っている横で `&mut Engine` を取っていた (`Arc::get_mut` で唯一の持ち主になった時。 本物の data race)。 WAL なしの
  `finish_concurrent` の DB は背景の thread を持たないので前は安全に通っていたが、 doc どおり (`finish_*` の後は呼べない) に揃えた。
  **build phase (`Database::create*` / `Database::open` の後、 `finish_*` の前) で呼ぶこと**。 既にある表の再宣言 (Ref でない列を足す) は今まで通り
  通る。 concurrent の DB の `add_column` は engine を `flush` しない (書き出しは consumer の周期と閉じる時)。 sync する DB は上の #1066 と
  合わせて、 build phase では表の宣言と `enable_sync` だけをし、 行は `finish_with_oplog` の後に書く
- schema の `entity(e).delete()` は、 WAL が満杯 (`Fault(WalSpace)`)・列の I/O の失敗 (`Fault(SegmentIo)`)・WAL なしの sync する DB (`Fault(NoWal)`)・
  時計が戻った (`OlderThanCell`) 時に `Err(WriteRejected(..))` を返す (前はどれも `Ok`)。 もう無い行 (`DeadRow`) は今まで通り `Ok`。 engine の
  `delete` は今まで通り戻り値なし、 断りを見るなら新しい `Engine::try_delete` (#1069)
- **listener (changefeed) の居る engine の `oplog_sync()`** (#1053 / #1054 / #1055、 PR #1061):
  - 記録 (`changefeed.seg`) の無い listener に渡すのは、 書き出しの返った所までに Commit で閉じた record だけ (前は fsync 前の record や本体に
    まだ当てていない record も渡した、 0.37.4 から)。 書き出しの後に閉じた commit は次の書き出し (consumer の周期 100 ms 以内 / `oplog_sync()`)
    の後に渡る
  - `oplog_sync()` は Commit を打った後、 自分の Commit より前に積んで当てている途中の書き手が当て終えるのを **最大 100 ms** 待ってから
    書き出す (前は手前で切って自分の commit を配らずに返ることがあった)。 越えたら今まで通り手前で切り、 残りは通知係が配る。 listener の
    居ない DB は待たない
  - 記録のある DB の `oplog_sync()` は 「自分の commit まで配った時」 に返る (前は 「新しい entry が無くなった時」 で、 遅い listener と休まない
    書き手が居ると返らなかった)。 その後に写し足された分は通知係が配る
- 書く open (`open_concurrent_with_oplog` / `open_standalone` / schema の `open*`) と `concurrentize_with_oplog` は、 書き始める前に倒す
  「きれいに閉じた」 の印を書き出せないと `Err` で断る (#1057、 PR #1061。 空き 0 の APFS / EIO を返す disk)。 前は失敗を捨てて開き、
  その session の後の照合を飛ばしえた。 WAL の fsync が 1 度でも失敗した session は、 閉じても 「きれいに閉じた」 にしない (#991 の別の入口)
- 回収する辞書 (`vocab_reclaim`) の書き込みの入口は、 別の書き手が語の場所を取りかけて戻している間、 **最大 1 秒** その決着を待つ (#1042、
  PR #1049。 前は即座に `StaleValue` で断った = 正しい書き込みを断った)。 越えたら前と同じく断る
- 見直しの購読 (`subscribe_touched`) の `members(消えた会社)` / `members_many` / `count_in` は、 その会社を指したままの社員を返す (#1039、
  PR #1049。 型の doc の約束どおり)。 前は使い回していなければ空、 使い回していれば **使い回した別の会社の社員** を返した。 `subscribe_grouped` の
  `members` / `count_in` / `group_of` も同じ
- 行を足す (`entity_in` / anonymous の `entity()` / schema の insert) は、 払い出した場所の行の lock を握ってから生かし、 eid を作るまで握る
  (#1037、 PR #1048。 払い出し 1 回 +4〜5 ns、 schema の insert は握った lock をそのまま列の書き込みに使う)。 前は返す前に `entities()` で行を
  見た書き手に消されると、 次の住人の eid を返した
- schema の再宣言で途中の列 (Ref 列など) を断る時、 1 列も足さない (#1044、 PR #1049。 前は前の列だけ足して `.schema` に書かず、 開き直すと
  消えた)。 紐の上限 (`max_himos`) も前もって数える (`Engine::himo_room()`)
- 動いている engine (WAL 付き) に紐を足すと、 名前を見せる前に列の header・紐名の辞書・DB の header を書き出し、 その前に `{db}/himo` (と `ver`)
  の directory を fsync する (#1043、 PR #1049。 前は電源断でその紐への書き込みが再生で捨てられた)。 紐を足す 1 回の手間は master で 5〜40 ms
  の中で見分けられない
- 消えた行への `entity(e).set(..)` / `update()` の `commit()` は `Err(BadValue)` (前は Ok で、 名前の無い行ができた) (#724、 #701)
- v15 の DB では、 使い回した場所の行の eid は前の住人の eid と違う (前は同じ eid が戻った)。 前の世代の eid への get は None、 書き込みと
  delete は何もしない (消えた行と同じ)。 消えた行を指したままの ref は 「中身の無い行を指す ref」 (`company.city is null` は真、
  `company is null` は偽 = 0.37.4 の消した行を指す ref と同じ)。 `table_eid_usage().free` は世代を使い切って引退した場所と、 開く時の突き合わせの
  後始末待ちの場所を数えない (#885、 #1012)
- engine を直に使う時、 世代を持つ DB の Ref の紐を u32 を越える値で引くと空 / 0 (`pull_raw` / `pull` / `query_by_id64` / `count_value_by_id`、
  query_lang。 schema からは届かない) (#907)。 Ref の cell の値は v15 では 世代 | 場所 なので、 行の eid と Ref の値を行き来するには
  `eid_local(eid)` でなく `Engine::ref_value(eid)` / `ref_eid(value)` を使う (#885。 schema は内部でこれに替えた)
- `Engine::set_cell` / `clear_cell` / `remote_*_apply` の LWW が 「同じ HLC は不採用」 から 「同じ HLC で中身も同じなら不採用」 になる (#747、 #705)
- `add_change_listener` は、 changefeed の配る分の取り出しや WAL の畳み (`change_emit` を書き出しの間も持つ) の最中なら、 それが終わるまで待つ
  (前も初めの 1 つは同じ lock を取っていた) (#1032、 #1031)
- `oplog_sync()` は listener の panic を呼び手に伝えない (panic した listener だけ外して `on_detached`。 `panic = "abort"` は今まで通り) (#726、 #718)
- 2 つの engine が別々の thread で、 互いの listener の中から相手の `oplog_sync()` を呼び合うと、 5 秒 (`LISTENER_WAIT`) で配らずに返る (#730、 #719)
- oplog 付きの engine の途中の `flush_clean()` は 「きれいに閉じた」 にならない (立てるのは Drop と standalone だけ) (#749、 #709)
- 版数なしで消した行が `tables` の sidecar より先にある間、 `oplog_sync()` は checkpoint を進めない (その間 `stats().oplog_checkpoint` は
  head の手前、 次の consumer の周期 = 100 ms 以内に進む) (#866、 #857)。 `tables` を書けない間 (空き不足など) は consumer の周期も
  進めず、 WAL が満杯になれば書き込みは `TieRejected::Fault(FaultKind::WalSpace)` で断る (#876、 #870)
- 満杯の表が枠を足す時に `tables` を書けなければ、 `entity_in` / `grow_table` は `Err` (足さない) (#886、 #881)
- `Engine::flush` は `tables` を書けなければ `Err` (前は Ok)。 build phase の defer の間も `tables` を書く (#891、 #884)
- WAL 付きで書いて落ちた DB を単独 (`Engine::open_standalone` / schema の `Database::open`) で開くと、 WAL に再生する record がある時と、
  きれいに閉じなかった sync の DB は、 WAL 付きの open で再生して閉じてから開き直す。 往復の後も WAL を書き出せなければ `Err` (#892、 #880)
- `Arc` から取り出した engine (`Arc::try_unwrap` / `into_inner`) を落とすと release でも abort (前は SIGSEGV か黙って壊れる)。 debug build は
  取り出した engine の API で panic。 schema の `finish_with_oplog` / `finish_concurrent` は裏の thread を持つ engine を取り出さず `Err` (#834、 #833)
- debug build は、 紐の門に入ったままの thread が同じ紐を止めようとすると panic する (release は止まる) (#873)。 `write_row` で行を握った
  まま受信の API (写像を払い出す道) を呼ぶ形 (doc が禁じる形) も debug build で止まる (#975)
- v15 の DB の insert / `entity()` / `entity_in` は、 払い出す場所の `gen.seg` の page を伸ばせない (ディスクの空き不足) 時に `Err` (列を伸ばせない
  時と同じ。 schema の insert は `SchemaError::WriteRejected(TieRejected::Fault(FaultKind::DiskSpace))`)。 最初の使い回しで v15 に移る insert も
  同じ。 消す操作は今まで通り断らない (#977、 #970)
- sync の受信が同じ理由で場所を払い出せない時は record を落とさず `rejected_capacity` で再配送させる (空きが戻れば当たる。 前は世代を上げずに
  使い回すか、 名前の束ねの切り離しを諦めて行を丸ごと消した / cursor を進めた)。 それに伴い (#977):
  - `Engine::remote_delete_apply` / `remote_delete_apply_at` / `remote_delete_apply_foreign` の `false` は 「LWW で負けた / もう無い行」 に加えて
    「空きが無く何も変えていない (再配送が要る)」 も含む (分けるなら新しい `*_result`)
  - `Engine::reserve_remote_eid_for_pk` / `resolve_remote_eid` / `resolve_remote_ref_value` の `None` は 「今は空きが無い」 も含む (分けるなら新しい `try_*`)
  - `SyncOutcome`: 当てた後の続き (名前の削除優先の切り離し) が容量で断られた record は `applied` と `rejected_capacity` の両方に数える
    (中継は配る、 cursor は止める)
- 開く時の WAL の再生が場所の世代を上げられない (空き不足) 時と、 中継した record を空き不足で当てられない時は開くのを断る (前は前の住人の
  世代のまま行を生かした / その record を飛ばして開いた)。 空きを作って開き直せば再生し直す (#977、 #979)。 開く時の突き合わせの書き出し
  (`gen.seg`) に失敗した時も開くのを断る (次の open がもう一度拾う、 #1012)
- 開く時の WAL の読み (#986、 #989):
  - WAL 付きの open (`open_concurrent_with_oplog` / `Engine::open` / schema の `open_with_oplog`) と `concurrentize_with_oplog` (schema の
    `finish_with_oplog`) は、 WAL の file の stat が失敗すると `Err` (前は 「WAL が無い」 と読んで WAL を作り直した)。 既にある WAL を開けない時も
    本体を開く前に `Err` (何も書かない)
  - 単独の open (`open_standalone` / schema の `Database::open`) は 「WAL に再生する record があるか」 を聞けない時 (一時の I/O の失敗・権限) に
    何も書かずに `Err` (開き直せばよい)。 壊れた / 切り詰められた WAL (`InvalidData`) は今まで通り警告して WAL を見ずに開く
  - WAL に再生する record が残っている (または、 きれいに閉じなかった sync の) DB で、 **WAL の file だけ書けない** (権限など) と、 単独の open が
    `Err` になる (前は WAL を黙って無視して開けた。 きれいに閉じた DB は今まで通り開ける)
  - header (32 B) より短い WAL の file の sync する DB を単独で開くと panic した (WAL 付きにする途中で落ちた形)。 既定の容量 (16 MiB) で作り直す。
    `OpLog::create` は header より小さい capacity を `InvalidInput` で断る (前は panic)
- 名前の記録 (`pktombs` / `pkformer`) のまとめ直しは consumer の周期が始める別の thread で非同期に走る: 記録が増えすぎた書き出しの後、 file が
  縮むのは consumer の次の周期 (≤ 100 ms) の後 (consumer の居ない engine は今まで通り書き出しの中)。 書けなかった後は 1 秒から倍々 (64 秒まで)
  間を空けて試し直す。 置き換える file は呼び手が付けた mode を保つ。 `hold_consumer` はまとめ直しの thread も待つ (#987、 #959)
- macOS では、 続けて書き出す名前の記録の組 (`eidmap.log` → `pktombs` → `pkformer.log`) の途中を `F_BARRIERFSYNC` (順の印)、 最後の 1 つを
  `F_FULLFSYNC` で書き出す。 組を終えた時に全部が disk に届いているのは今まで通り (#1028)。 sidecar を DB の directory の外 (別の volume) に
  symlink すると、 最後の `F_FULLFSYNC` が前の分を届けない。 macOS 以外は変わらない (1 つずつ `sync_all`)
- 回収する辞書 (`vocab_reclaim`) は、 空いた場所を書き出しの後に使い回す。 辞書が使う場所は 生きている値 + 書き出し 1 回の間に空いた分。
  `vocab_usage().reclaimable_entries` は待っている場所も数える (#748、 #708)。 書き手が書き出しの済んだ語を確かめるのは、 当てる間に語を返した
  時だけ (#1021。 前は書き込みのたび)。 空きの少ない辞書に新しい語を足し続ける時だけ、 「辞書が一杯」 の断りが前より早く出うる (使い回しは
  consumer の 100 ms の書き出しが拾う)
- changefeed の記録の header が壊れていた時、 番号は残っている entry の最大 + 1 + 2^32 から振る (番号を u32 で持つアプリは合わなくなる。
  `_cursors.pos` は Number64 で入る) (#736、 #717)
- `_cursors` に同じ名前の行が重複している DB (0.36〜0.37.4 が作った): `cursor_get` は eid のいちばん小さい行を読み、 その名前の次の
  `cursor_set` が残りを消す (#737、 #704)
- sync: `BootstrapOutcome::swept` は 0 になる (state の Delete が当たった数は `outcome.applied`) (#785 / #804)。 `BootstrapOutcome::outcome`
  の数に差分に任せた record は入らない (#770)。 取り直し (`bootstrap_pull_via`) を呼ばないアプリは、 ホストが floor を上げた後
  `history_truncated` を返し続け、 ホストからの受け取りが止まる (#822)。 ring が満杯で同じ (書き手, 版数) の組の途中で止まっている間、
  pull / publish はその組と後ろの行を返さない (#832)
- ホストが client の state を当てている間、 他の client の pull は待つ (#759)。 ホストでない中継が state を取り直している間、 同じ
  `Syncer` の publish は待ち、 取り直しの終わりに fsync が 1 回増える (#770)
- `publish_since` / `publish_since_for_peer` の戻り値は、 transport が捨てる位置を言う時 (`HttpHostTransport`) その位置以下を数えない。
  宛先ごとの publish は filter を beat に 1 回読む (#957)
- `table_eid_usage("_sync_ops").allocated` は開き直した後いつも枠。 落ちた直後の manifest (`segments`) は最大 1 秒古いことがある (#855)
- `InMemoryTransport::known_peers` は `register_peer` した peer と `publish_to` の両端だけを返す (#854、 #831)
- 消したデッキ宛ての書き込みは、 名前で束ねた後に削除が届いた peer でも、 どの届く順でも捨てる。 0.36.0 の既知の残り 「削除を知らない
  書き手が、 削除より後に消えた identity 宛てに書いた cell は、 残る identity の側に残る」 は無くなる (#746、 #714)

形の変わった公開の関数・型:

- **`FaultKind` に `NoWal` (#1069)、 `TieRejected` に `DeadRow` (#885) が増えた**。 どちらの enum も `#[non_exhaustive]` でないので、 網羅的に
  `match` しているアプリは腕を足さないと組めない
- **`EidTranslator::alias` / `insert` に引数 `agen: u32` (張った時の住人の世代) が増え、 `alias_snapshot` は `Vec<(PeerId, u32, u32, u32)>` を返す**
  (#1006)。 この 3 つを呼ぶ code は組めなくなる
- `EntitySet::ensure_live` は 「生きている印を立てたのがこの呼び出しか」 を `bool` で返す (#918)。 `EntitySet::allocate_at` も `bool` を返す (#887)
- `Engine::former_pk_holder` は行の eid を世代込み (`query_by_id64` と同じ形) で返す (前は場所だけ) (#928)
- `Engine::name_given_to_dead_row(eid, himo, value) -> usize` は `(eid, row, himo, value) -> Option<usize>` に (#930)
- `Engine::split_for_rename` は `Result<Option<EntityId>, RemoteApply>` を返す (#977)
- `DecodedOp` が `Hash` を持つ (#829)
- `Transport` trait に既定の実装付きの `publish_floor` / `publish_to_refs` (#957)。 今の実装はそのまま組める
- crashsim / 試験の口 (crashsim feature か test だけ): `write_out_hook::Phase` に段が増え (#747 #946 #997 #1012 ほか)、 hook の module
  (`name_compact_hook` / `apply_point_hook` / `open_space_margin_hook`)、 `SegmentKind::Prev` (#946)、 `crashsim::Copied::OplogHeader` (#1004) が増えた。
  I/O の点 (`fault`) は聞く道が `oplog.probe` (前は `oplog.open`)、 ほかに `oplog.stat`・`gen.reconcile.msync`・`sidecar.chain_sync`・`sidecar.compact_*` が増えた
- `OpLog::set_sync_on_reset` は何もしない関数として残る (#729)
- `enchudb-oplog` の memmap2 の下限を 0.9.8 に (#986)

増えた公開 API: `Engine::try_delete` (#1069)、 `Engine::himo_room` (#1049)、 `Engine::try_entity_in_row` (#1048)、 `EntitySet::is_live_acquire` (#1049)、
`Engine::ref_value` / `ref_eid` / `eid_slot` / `slot_eid` (#885)、 `Engine::is_gone_own_eid` (#910)、 `Engine::remote_row_holds` (#922)、
`Syncer::own_state` (#804)、 `enchudb_sync::CursorMark` (#965、 `cursor_mark` の戻り値)、
`OpLog::sync_failed` / `applied_before` / `position_of_lsn` / `iter_committed_from_with_end_upto` (#1061)、 `db_files::sync_dir` (#1051)、
`Engine::remote_row_of` / `remote_tie_apply_at` / `remote_untie_apply_at` / `remote_tieleaf_apply_at` /
`remote_delete_apply_at` (#922)、 `Engine::name_given_to_gone_own_row` (#921)、 `Engine::settled_sync_ops` (#832)、
`Engine::settled_sync_records` (#954)、 `Engine::settled_sync_min_hlc` (#957)、 `SubscriptionFilter::sends_all` (#957)、
`Engine::has_background_threads` (#834)、 `Engine::sync_state_dirty` (#758)、 `Engine::pkformer_for_bootstrap` (#750)、
`Engine::remote_delete_is_recorded` (#804)、 `Engine::raise_history_floor` (#822)、 `RowLocks::try_write` (#930)、
`EidTranslator::remove_local_unless` (#930) / `translated_local_bits` (#842)、 `enchudb_engine::transport::merge_new_records` / `dedup_records` (#829)、
`Syncer::hold_cursor_file` / `cursor_mark` / `save_cursors_through` (#965)、 `OPLOG_FILE_VERSION_ONE_HALF` / `OPLOG_FILE_VERSION_V4` (#860)、
`OpLog::applied_through` / `applying` / `append_or_dropped_applying` / `append_with_hlc_applying` (#873)、 `SegmentMap::flush_pending` (#803)、
`SegmentSet::flush_all_spread` (#845)、
`Engine::try_entity_in` (空きの不足を `FaultKind::DiskSpace` で分ける) / `try_resolve_remote_eid` / `try_resolve_remote_ref_value` /
`try_reserve_remote_eid_for_pk` / `remote_delete_apply_at_result` / `remote_delete_apply_foreign_result` (`RemoteApply::RejectedCapacity`) (#977)、
`enchudb_engine::eid_translator::Alloc` (`Got` / `Skip` / `Busy` / `Retry`、 `Retry` は #977) / `EidTranslator::get_or_insert_waiting` / `RowLocks::wait_released` /
`RowLocks::holds_user_row_by_me` (#975)、 `OpLog::probe_replay(path) -> ReplayProbe` / `OpLog::has_records_to_replay` (#986)、
`Engine::sync_ring_min_hlc` / `sync_ring_min_below` (#995)、
観測用の `Engine::wal_drop_bridge_holds` (#820) / `sync_ring_scans` (#848) / `bridge_wal_records_read` (#852) / `Syncer::late_state_floors` (#822) /
`Engine::sync_ring_min_scans` (#995) / `delete_gate_waits` / `delete_gate_wait_max_ns` / `delete_gate_yields` / `delete_gate_closed_ns` (#997)。
低い層の pub module (`segments` / `segment_map` / `vocabulary` / `eid_translator` / `entity_set` / `himo_store` / `row_lock` / `sync_payload_ring` /
`oplog` / `db_files` / `change_log`) に、 engine の中で使う pub fn と定数が増えた (名前は省く)。
`#[doc(hidden)]`: `Table::upsert_relookups` (#724)、 `LiveCounts::handed` (#727)、 `Engine::cursor_create_races` (#737)、 `Engine::pkformer_disk_diff` (#750)、
`Engine::bind_remote_eid_by_pk_at` / `slot_untouched` (#942)、 `oplog::wal_reads` (#986)、 試験用の `Engine::hold_consumer` (#853) / `set_relay_hook` (#867) /
`set_state_scan_hook` (#895) / `himo_index_rebuilt_on_load` (#894) / `free_slot_scans` (#872) / `compact_name_records_now` / `pktombs_disk_diff` /
`name_compaction_rounds` / `name_compaction_failures` (#987) / `resumed_cleanups` (#1012) / `OpLog::fail_next_syncs` (#1061)、 schema の `Database::exclusive_engine_takes_while_concurrent` (#1027)

**値段 (遅くなった所)**:

0.37.4 と 0.38 (master a5578d51) を同じ bench で交互に測った数 (Apple M4 Max、 他の build / test / bench なし、 1 本ごとに
他の組の rustc / cargo / test binary が居ないことと 1 分の負荷 < 6 を待ってから回した = 負荷 2.2〜6.0、 交互 5 回 (版の順は回ごとに入れ替え。
ホストに削除を送る形だけ 1 回を捨てて 4 回) の 「同じ回の比」 の中央値、 括弧は回の幅)。 時間の比は 1 より大きいと 0.38 が遅い、 処理量の比は 1 より小さいと 0.38 が遅い。 各 PR の項に書いた
数は、 その PR とその時の master の比べ。

- **書き手 1 本の書き込みは 0.37.4 の 1.06〜1.23 倍の時間 (処理量 0.78〜0.91 倍)**。 WAL の有無によらない (どれも sync の表の無い DB で測った。
  sync の表のある DB の書き込みは測り直していない、 下の #818 の測りは 0.84〜0.87 倍)

  | 1 回の時間 | 0.37.4 → 0.38 | 比 |
  |---|---|---|
  | engine の insert 1 行 (`entity_in` + 3 列、 WAL) | 384 → 405 ns | 1.06 (0.98〜1.13) |
  | engine の update 1 列 (WAL) | 97 → 119 ns | 1.23 |
  | engine の delete 1 行 (3 列、 WAL、 書き手 1 本) | 290 → 353 ns | 1.15 |
  | schema の insert 5 列 + `commit()` (WAL あり / なし) | 755 → 842 ns / 443 → 489 ns | 1.11 / 1.11 |
  | 既にある行への upsert 1 列 + `commit()` (WAL) | 349 → 405 ns | 1.12 |

  - 処理量: 社員 100 万人の表を 1 行 1 列 1 commit で書き換える書き手 1 本は WAL なし 0.79 倍 (15.5 → 12.0 M/s) / WAL あり 0.82 倍 (7.4 → 6.2 M/s)。
    書き手 8 本は WAL なし 0.83 倍、 WAL あり 1.13 倍 (速い)。 live の購読のある書き込み (社員 100 万人、
    書き手 1 本 2000 万回、 購読なし / 会社単位 / 社員単位) は 0.78 / 0.91 / 0.81 倍、 購読なしの書き手 8 本は 0.84 倍
  - 原因は #873 (#850 の紐の門と積んだ位置の印) と #885 (#731 の eid の世代の照合)。 #1021 は削除の確保と辞書の書き出しの見張りだけを戻した。
    門と印を丸ごと外しても取り戻せるのは 5〜7% まで (#1021 の測り)。 残りは #1016。 #1048 (払い出しが場所の行の lock を握る) は 1 回 +4〜5 ns
- **`get` は v14 の DB で 0.37.4 と同じか速い** (`get_by_id` 0.86 倍、 名前で 0.91 倍。 #1020 で戻した)
  - **一度でも消えた行の場所を使い回した DB (v15) では遅い**: 1 行使い回した DB で `get_by_id` 5.2 → 7.5 ns (1.43 倍、 1.28〜1.63)。 全部の page で
    使い回した DB は #1020 の測りで 1.8〜2.0 倍 (命令 76 → 143)
  - v14 の DB の円柱から引く `pull_raw` / `query` (2 条件) は 0.78〜0.99 倍。 4% を消した後の `pull_raw` は 1.12 倍
  - 主キーで引いて列を読む負荷 (schema の表 100 万行、 書き換え 9 割 + 読み 1 割、 20 秒。 枠を使い切った表で消して足すので、 すぐに全部の
    page で使い回した v15 になる) は処理量 0.84 倍 (0.82〜0.84)、 書き込み 1 回 1.12 倍、 読み 1 回 1.24 倍
  - 原因は #885 (場所ごとの世代の照合と、 出口で場所ごとに今の世代を付ける写し)。 #1020 が約半分を戻した。 残りは file の形か円柱の形を
    変える (#1015)
- **eid の並びを受ける集計** (`sum` / `min` / `max` / `avg` / `count` / `distinct` / `group_*` / `sum64` / `min64` / `max64` / `histogram_eids` と
  並列の版、 schema の `Query::sum` / `count` / `group_*` の道) (#1041 の照合、 #1064 / #1072 / #1073 の速い道):
  - **v14 の表と、 v15 の DB で消したことの無い表は速い道** (eid ごとに照合しない): 0.37.4 の 0.84〜1.19 倍 (`sum` 1.00、 `count` 0.84、 `min` /
    `max` 1.06〜1.07、 `group_sum` / `group_avg` 1.19)。 並列の版は 1.15〜1.5 倍 (`sum_eids_par` 1.18、 `group_sum_eids_par` 1.51、 幅が広い)
  - **v15 の DB で 1 行でも消した表は照合つき**: 1 行だけ消して足した表で 1.2〜2.2 倍 (`sum` 1.90、 `count` 1.68、 `group_sum` 1.70、 `histogram_eids`
    1.39、 `distinct` 1.22)、 全部の行を使い回した表で 1.3〜2.4 倍 (`distinct` 1.26)。 並列の版は 2.5〜4.1 倍。 (照合を eid ごとにしていた #1041 の前の
    master との比では +16〜45%、 #1064 の測り)
  - anonymous の表が速い道に乗るのは v14 の DB と、 v15 では消したことの無い閉じた anonymous。 表に足した枠の 33 個目より先の行は照合つき
    (最初の枠 + 足した枠 32 個まで。 schema の既定の枠 100 万の表なら 3,300 万行まで当たらない)
- **sync しない DB の削除**: 書き手 1 本は 1.14 倍 (p50、 幅 0.78〜1.33、 #873)。 書き手 8 本は 0.37.4 より速い (処理量 1.06 倍、 #1022)。 枠に余地の
  ある表で消して足す書き手 1 本 (使い回しなし) は処理量 0.74 倍 (1 本の 「足す」 側 = #873 / #885)、 8 本 (終わりの 1 割は枠を使い切って消した
  場所を使い回す) は 1.02 倍 (p99 1.45 倍)
- **値のある列の多い行の削除** (#873): 削除は値のある紐の全部の門に入る。 #873 の測りで値のある列 100 の行 2.71 → 4.15 µs (1.53 倍)、
  10 列 0.77 → 0.85 µs (1.11 倍)、 1 列 0.65 → 0.68 µs (1.04 倍)
- **sync する DB の削除** (#997、 削除の門): 本体の書き出しと重なる形で **p99 が 0.37.4 の 2〜5 倍**
  - 本体の書き出しが中身を指す列・生きている印・場所の世代・残りの列を msync する間、 削除は行の cell を落とす前で待つ (待ちは書き出しの
    窓 1〜2 つ分まで、 phase-fair)。 削除が無くても窓は書き出しのたびに閉じる (1 回 p50 0.14〜0.16 ms、 削除が続く形で 0.3 ms)

    | 形 | 削除 1 回: 0.37.4 → 0.38 | 比 |
    |---|---|---|
    | Sync mode の書き手 4 本 (それぞれ 「削除 1 つ → `oplog_sync`」) | p99 29 → 87 µs | 3.0 (1.2〜7.6) |
    | Sync mode の書き手 8 本 | p50 12 → 47 µs / p99 299 → 540 µs | 4.2 / 2.0 |
    | 別の thread が 「1 cell 書く → `oplog_sync`」 を回す横で 50 µs ごとに削除 | p99 64 → 321 µs (p90 18 倍) | 4.9 |
    | 同じ形で Tag 16 列の表 (main が 1 行の全部の Tag 列に書き出し済みの語 → `oplog_sync`、 150 µs ごとに削除) | p99 46 → 154 µs (p90 8 倍) | 3.3 |
    | 同じ形で Tag 4 列の表 | p99 73 → 189 µs (p90 16 倍) | 2.6 |

  - 同じ形の `oplog_sync` は 0.82〜0.95 倍、 Sync mode の消せた速さは 1.07〜1.23 倍 (速い)。 `oplog_sync` を回さない sync する DB の書き手 8 本の
    削除は処理量 0.98 倍・p99 0.98 倍 (p50 は 1.15 倍)。 ホストに削除を送る client の往復の処理量は 2.07 倍 (速い)
  - msync の遅いディスク / 他の process の I/O が多い間は、 門の待ちが msync 1 回分まで伸びる (#997 の測りの最大 350 ms)
  - 待つ削除は行の lock と値のある紐の書き込みの門を持ったまま待つ。 同じ stripe (4096) に当たる他の行の読み書き、 その紐の円柱を組む最初の
    読み・並びの索引を作る・最初の count と、 その間のその紐の書き手も同じだけ待ちうる
  - sync しない DB と版数の列の無い DB は変わらない
- **満杯の名前のある表で場所を使い回し続ける sync する DB** (#946 / #987、 #1028 で一部を戻した): 10 万行の表で消して足す 1 万回/秒の横で
  アプリが `oplog_sync` → `persist_sync_state` を回す形で、 `oplog_sync` p50 1.40 倍 (6.4 → 9.0 ms)・p99 1.38 倍・最大 1.65 倍、 `persist_sync_state` p50
  1.10 倍・p99 2.2 倍。 1 回の書き出しに積む量を 300 件に揃えると `oplog_sync` p50 1.17 倍。
  残りは `prev.seg` の msync・bridge (#779 の前の宛名の覚え)・名前の記録の順の印 (#1018)。 Linux は #1028 の直しが効かない (1 つずつ
  `sync_all`、 測っていない)。 消して足す 1 回は 76 → 4 µs (0.37.4 は足すたびに枠をなめていた)。 枠に余地のある表は `oplog_sync` /
  `persist_sync_state` とも 0.92〜1.02 倍 (同じ)
- **ホストの publish p50 1.09 倍** (29.4 → 31.8 ms、 p99 1.38 倍、 #984: 受信を締め出さずに忘れてよい線を決める)。 pull p50 は 0.83 倍で、
  1 往復は 0.94 倍・処理量 1.08 倍 (変わらないか速い)
- **sync の受信の当て込み** (写像のある翻訳した行への署名なしの Tie を batch で当てる、 #922 / #1051): v14 の DB 1 record 77 → 83 ns (1.08 倍)、
  v15 の DB 78 → 94 ns (1.20 倍。 #1051 の写像の引き直し)。 署名の確かめ (ed25519) や中継の WAL の積みが乗る実際の受信では 1 % を大きく下回る
- **listener の居る `oplog_sync()`** (#1053 / #1054 / #1055): 1 本 / 8 本が 「1 cell 書く → `oplog_sync()`」 を回す形で p50 は 0.87 倍 (速い)、 処理量
  1.13〜1.18 倍。 当てている途中の書き手を待つ上限は 100 ms (最悪の時)。 listener の居ない DB の 8 本は p50 1.13 倍 (幅 0.80〜1.71)
- **v15 の DB の払い出しと開き直し** (#977 / #1048): 余地のある表への `entity_in` + tie (v15、 書き手 1 本) 76 → 104 ns (1.31 倍。 上の書き込みの
  値段を含む)、 書き手 8 本は 1.10 倍速い。 きれいに閉じた v15 の DB を開くのは、 WAL 付きで 1.22 → 0.66 ms (速い)、 `open_standalone` で
  0.78 → 0.82 ms (1.06 倍、 揺れ 0.86〜1.23)。 満杯の表の消して足す 1 回は 741 → 0.63 µs (速い)
- **開く時間** (11-19 の測り、 0.37.4 と #1028 の後の master。 この版では測り直していない): 書きかけで kill した DB を書き手が開くのは 1.03〜1.06 倍 (10 万行 × 3 列 sync あり 116 →
  124 ms)。 きれいに閉じた DB を書き手が開くのは 0.61〜0.66 倍 (warm、 当てる record の無い DB は WAL を fsync しない #796 / #817。 その分、 開いた
  後の最初の書き込みが header の page の msync を払う 54 → 873 µs)。 暇にして kill した DB は 0.94〜0.99 倍。 きれいに閉じなかった後の最初の
  書き出し 1 回は全域の msync (#814)。 落ちた後の単独の open は WAL 付きの open と閉じる分が足される (#892)。 `prev.seg` の記録が残っている時の
  開く時間 (#946)。 開く時の突き合わせが削除を完了させた DB は、 束ねた名前の多い DB で仕上げに 60〜90 ms (束ね 1〜3 万、 #1068 の測り)
- **WAL に積むだけ** (#860、 oplog v5): 書き手 1 本 32.4 → 34.0 ns (+1〜1.6 ns、 #860 の測り)
- **Ref の紐** (#907): 使い回しの無い `tie_ref_to` 書き手 1 本 +0.3〜3%。 前の世代を指す ref と今の世代を指す ref が同じ場所に混ざった bucket の
  読みは、 使い回しの無い時の 2〜3 倍。 世代 > 0 の値を置いたことのある Ref の紐の値の範囲・値の順・値の一覧・`himo_cardinality` は列をなめる (O(列))
- **回収する辞書** (#748、 `vocab_reclaim` の DB だけ): 1 つの cell を毎回一意な語に書き換える書き手は 1〜3 割遅い (820〜1,125 → 970〜1,390 ns/回、
  負荷の高い中の目安)。 待つ場所が溜まると書き手が自分で `body_msync` する
- **ホスト**: ring に載る行が増える (LWW で負けた record (#740)、 Tag を書くたびの Vocab (#781))。 ホストが書き手の行の無い DB で state を作る
  時、 全部の cell の版数を見る (0.19 → 4.9〜5.0 ms、 #822。 #842 で他の行の cell を hash と lock なしで外す)。 client の置き場 (`.clients`) を
  client の出入りと last_seen の幅ごとに fsync で書く (#1051、 往復は master と区別つかず)
- 切る前に測り直していない物 (各 PR の本文が 0.37.4 と測った数): sync の表のある DB の update (書き手 1 本 / 8 本) 0.84〜0.87 倍 (#818 の測り、
  原因未特定)、 Tag の列のある表の `state_records()` 0.79〜0.88 倍 (#816 / #842)、 `_sync_ops` の ring と WAL が満杯で落ちた DB の、 開いた後の
  最初の `oplog_sync()` 93.7 → 116.6 ms (#848)、 開く時間 (上の 11-19 の数)。 Linux・遅いディスクでは測っていない (msync の遅いディスクでは
  削除の門の待ちが伸びる)

### Changed / Fixed — 消えた行の場所を使い回すと、 古い eid が新しい行に当たった (#731、 #863、 #885、 #907、 #909、 #910、 #946、 #977、 #1006、 #1012、 #1048、 #1049、 #1051、 #1068 ほか)

枠を使い切った表 (満杯の表) は、 消えた行の場所を使い回して新しい行を足す。 前は使い回した行の eid が消えた行と同じだったので、 消えた行を
指したままの handle / ref / 購読の removed が新しい行に当たり (#731)、 sync では削除を受けた相手が新しい行を 「消えた行宛ての書き込み」
として捨て、 新しい行が相手に現れなかった (#863)。

- eid の local (u32) を **世代 << S | 場所** にした (#885)。 S = max(24, max_entities の bit 数) を最初の使い回しで header に焼き、 file v15 に
  上がる (上の互換)。 世代 0 の eid は今と同じ。 v15 になった後は消す時に世代を上げ、 v14 の間に消した場所は v15 に移る時に 1 回だけ上げる。
  世代を使い切った場所は二度と渡さない
- 入口 (get / 書き込み / delete / `is_live` / content / text / 行の lock / 集計) は世代を照合し、 前の世代の eid は 「消えた行」。 出口
  (find / pull / query / range / order / recent / entities / 購読の差分) は今の世代を付ける。 購読の removed は渡した時の世代、
  `subscribe_touched` の touched は消えた行の世代も出す。 配下 / 到達 (`under` / `above` / `reachable`) の row も 世代 | 場所
- Ref の cell も 世代 | 場所 (幅は u32 のまま)。 Ref の紐の円柱は 鍵 = 場所、 entry = 値の世代 << S | entity にした (#907、 #899)。 鍵を値の
  ままにすると、 使い回した会社を指す ref が円柱の dense の窓 (#463) の外に入り、 会社ごとの逆引きが 0.22 → 1.61 ms、 ref の書き換え
  (書き手 8 本) が 204〜387 → 1859 ns になっていた。 直した後 (会社 1000 社 × 社員 100 万人、 会社を全部使い回した後): `pull_raw`
  1.58〜1.66 → 0.269〜0.284 ms、 `subscribe_grouped` の `members` 1.69〜1.77 → 0.374〜0.384 ms、 `tie_ref_to` 書き手 8 本 1700〜1788 → 177〜186 ns
- get の照合で場所の bit と region を 1 回だけ読む (#909)。 世代を持たない DB と別名の無い行だけを hot path に置き、 出口の写しは世代 0 の
  eid を先に写して印のある塊だけ世代を足す (#1020、 #1015。 世代 ≠ 0 の eid の読む前の照合は Acquire のまま、 出口は返す前に fence 1 回。
  loom `loom_read_app_generation`)
- WAL の record の eid も世代込み。 再生は record の世代で `gen.seg` を上げる。 きれいに閉じなかった後に開く時、 `gen.seg` と生きている印を
  突き合わせ、 どちらかが死んでいれば削除を完了する (死が勝つ)。 packed (`pack_dir` / `from_bytes`) は世代を運ぶ
- **開く時の突き合わせの後始末を `gen.seg` に置く** (#1012、 #992 / #1008): 突き合わせが削除を完了させた場所の後始末 (死んだ場所に残った
  cell を落とす・tombstone の届いていない完了に tombstone を置く・#451 の作り直しの Delete の宛名) を memory にだけ持っていたので、 その途中で
  engine を捨てる / 落ちる / 開くのを断る (#880 の往復・#977 の再生の後の断り・WAL を作れない open・開く道の最初の書き出しの途中の電源断) と
  二度と走らず、 死んだ場所の cell が値の引きに出続け、 相手にその行の Delete が配られなかった (#992)。 世代を 2 つ上げて完了させた場所の最後の
  行を、 開いた後に実在しない番号 (今 − 1) で読んでいた (Delete の宛名・次の使い回しの前の住人・購読の touched、 #1008)。 → `gen.seg` の場所ごとの
  空き bit に 「後始末待ち」 (後始末を書き出した後に落とす。 次の open が拾い直す。 後始末待ちの場所は使い回さない)・「最後の行は 今 − 2」・
  「最後の行は使い回しの途中だった」 を置く (`GEN3`)。 tombstone を作り直すのは、 突き合わせが場所の最後の行の削除を完了させ、 tombstone が
  届いていない時だけ (前は受けた削除を 「届いていない」 と読み、 今の時刻の tombstone と自分を author とする Delete を配って、 名前の削除優先が
  足し直した行を消しえた)。 sync する DB は `prev.seg` の記録で、 書き出しの間に同じ場所を 2 回使い回した像の最後の行を見分ける
- **wire** (#910、 #863): 自分の行の世界番号を 世代 | 場所 で出す (bridge・state の宛名・Ref・Untie・Delete)。 受ける側は場所の最後の住人の
  番号と照合し、 違えばもう無い行宛ての古い書き込み (`SkippedOlder`) として捨てる (前は今の住人に当たっていた)。 中の identity (名前の年表・
  束ねた identity・版数の鍵) は (自分の peer, 場所) のまま
- 使い回す時に、 前の住人が自分の消えた行なら、 その削除の版数と名前を identity に移す (#921、 #914 / #915)。 前は使い回しが場所の削除の
  版数を消し、 削除を取りこぼした peer が state で取り直すと名前で新しい行を消えた行に束ねて消した (#914)、 他の peer が消えた行に送った
  削除・改名が自分の入口で捨てられ名前の削除優先が自分でだけ効かなかった (#915)
- 使い回しの後始末 (前の宛名の覚え・退避・翻訳した行の写像を外す) を場所を生かす前に済ませ、 使い回しは場所の行を握ってから生かす
  (#930、 #925 / #931)。 前は間に届いた受信が新しい行を消し、 アプリの insert が死んだ行の eid を返すことがあった (#931)。 翻訳した行の場所を
  使い回した直後に kill されると、 外した写像が `.eidmap` から戻った (#925。 開く時に見分ける)
- **`prev.seg`** (#946): 移した前の住人の削除の版数と名前は sidecar の次の書き出しまでメモリだけで、 その前に落ちる (kill / 電源断) と残らな
  かった。 sync する v15 の DB は使い回す時に前の住人を `prev.seg` に書き、 きれいに閉じなかった後に開く時、 sidecar に書き出していない分を戻す。
  WAL にだけ届いた像は再生が後始末をやり直す。 本体の書き出しは `prev.seg` を生きている印と `tomb.seg` より先に書き出す。 sidecar の書き出しは
  DB の directory を fsync してから周期を進める。 ホストが翻訳した行の場所を 1 回使い回した後も、 replica 版の state がその行を指す Ref を出す
  (#924 の 1 回の形)
- 同じ道の窓 (多くは 0.37.4 の後に入った使い回しの道の上で見つけた物): 生かす道は読んだ 2 B のままの時だけ死の印を落とす (#911、 #901)。
  受信・束ねの道は行の lock の下で生かす (#918、 #913)。 受信の当て込みと state の合成は、 引いた後に使い回された新しい行に当てない / 宛てない
  (#922、 #917)。 消えた自分の行の record / ref が、 その場所を受信で使い回した相手の行に当たらない (#919、 #916)。 受信の当て込みの残りと名前で
  引いて消す道を行の lock の下で (#928)。 名前の削除を載せている最中に 「無い」 と答える窓 (#936、 #934)。 前の宛名の覚えを外す境目が 1 つずれ、
  受け手に幻の行ができた (#953、 #952)。 名前で束ねる受信が、 引いた行が消えた / 使い回された後に写像を載せた (#942、 #939)
- **世代を書けない時** (#977、 #970 / #979): ディスクの空き不足で `gen.seg` を伸ばせない時に行を消すと、 世代を上げられないまま次の insert が
  その場所を消えた行と同じ eid で使い回した (#731 の取り違えが戻る)。 場所を生かす前にその場所の `gen.seg` の page を伸ばしておき (払い出す時・
  v15 に移る時・開く時・受信で生かす時)、 消す道は世代を書き損ねない。 伸ばせない時は払い出す側を断る (上の互換)。 開く時の再生で世代を
  上げられない時も、 再生した行が前の住人の世代のまま生きた (#979) → 開くのを断る。 同じ PR の中で見つけた窓: 名前の束ねの切り離しが空ける
  場所を枯渇した表へ足した行が同じ eid で受け取った、 v14 → v15 に移る途中の anonymous の `entity()` が世代を上げる前に場所を生かした、
  再生が断る時に払い出した中継の行の写像を置かず開き直すと同じ名前の行が 2 つになった、 語を訳せない中継の record のために値の無い行を払い出した
- **受信の払い出しの待ち** (#975、 #974。 #885 から、 0.37.4 では起きない): 満杯の表の消えた行の場所を受信が使い回す時、 その場所の行を他の書き手が
  握っていると写像の lock (`alloc_lock`) を握ったまま待ち、 その間 engine の中の写像を払い出す受信が表によらず全部止まった。 名前の束ねも同じ。
  lock を放してから待つ
- **前の住人の別名** (#976、 #1006、 #969 / #993 / #994): 名前で畳んだ他の peer の行の別名 (`eidalias`) が、 場所を使い回した後も前の住人を指したまま
  残り、 その別名宛ての書き込み・削除・ref が新しい住人に当たる形が、 きれいに閉じなかった後に開く時に残っていた: 再生が使い回しの後始末を
  やり直す道が別名を外さなかった (#969)、 `.eidmap` を書いた後・`eidalias` を書く前に止まった像、 忘れてよい線が退避を忘れた後・使い回しの後に
  次の住人に畳んだ別名・`.eidmap` の写像を上書きした古い別名 (#993 / #994)。 v15 の `eidalias` に指す行の世代を持たせ (版 2)、 開く時は生きている
  場所なら世代で、 死んだ場所なら `prev.seg` の記録で外す。 再生は中継の record の宛名・Ref の値・`Alias` の両側を、 前の住人の別名経由で今の住人に
  当てない。 世代を 2 つ上げた場所の消えた行の別名を次のきれいでない open で外していた (外れた別名宛ての書き込みが新しい行になった) のも直した
- **再生が生き返らせた削除** (#976、 #968): 本体にだけ (tombstone まで) 届いた削除の行を WAL の再生が古い record で生き返らせた時、 開いた session の
  間その行が名前も値も無く生き、 #451 の作り直しが配った Delete と食い違った (state で取り直した peer では消えない、 開き直すと黙って消えた)。
  再生の後に削除を完了させる。 同じ PR で、 同じ場所を 2 回使い回した後に落ちた像で再生が `prev.seg` の記録を前の前の住人で上書きした、 開く道の
  途中の sidecar の書き出しが戻していない記録を 「書き出し済み」 にした、 再生 (中継した `Alias`) が新しい住人に張った別名まで外した、 も直した
- **0.38 を切る前の読み直しで見つけた窓** (どれも 0.37.4 の後に入った使い回しの道):
  - 払い出しの位置の道 (`entity_in` / anonymous の `entity()`) が、 生かした行を返す前に `entities()` で見た書き手に消されると、 消す道が上げた
    世代で eid を作り、 枯渇した後の使い回しが同じ eid を別の行に渡した (#1037、 #1048)。 anonymous の位置の道が開く時の後始末待ちと引退した
    場所を飛ばさなかった (#1038、 #1048)
  - 見直しの購読 (`subscribe_touched` / `subscribe_grouped`) の `members` / `count_in` / `group_of` が場所の今の世代で引き、 消えた会社の eid で
    使い回した別の会社の社員を返した (#1039)。 行を消す途中に poll すると `touched` から消えた行の eid が落ちた (#1040)。 `get_content_owned` /
    `get_entity_owned` と eid の並びを受ける集計が読んだ後に世代を照合せず、 読みの間に使い回した行の値を返した (#1041) (#1049)
  - 受信が他の peer の行の宛名を写像で引いた後・世代を読む前に場所が使い回されると、 新しい行に当たった (#1034)。 自分が消した受けた行の
    削除が、 使い回した直後の電源断で WAL から落ちると相手に届かなかった (#1035)。 Ref の値の宛名が `prev.seg` を見ず、 覚えの無い時に幻の行を
    作った (#1036) (#1051)
  - 開く時の突き合わせが、 生きている印だけ届いた削除を完了させる時に tombstone を置かず、 遅れた受信が次の世代で行を生き返らせた (#1046)。
    最後の世代の場所でそれを完了させると今の時刻で Delete を作り直した (#1047) → `gen.seg` だけ死んでいた削除も生きている印だけ届いた削除も、
    削除の時刻の下限で tombstone と Delete (#1068、 上の互換)。
    作り直すのは自分の行の場所だけ (翻訳した行の場所と、 自分の行どうしの畳み #612 の src は作らない)
- 世代を持たない物: `define_reserved_table` で作った表、 packed / wasm の v14 の DB (#731 が残る)。 readonly の open は突き合わせない

### Fixed — 書き出しが、 WAL に積んだ後・cell に当てる前の record を越えた (#850、 #873、 #897)

書き出し (consumer の周期 / `oplog_sync` / WAL の空け作り) は覆う位置を WAL に積んだ所まで取り、 本体を msync して checkpoint を進めていた。
書き手が WAL に積んだだけでまだ cell に当てていない record (行の lock は握ったまま) は本体に入っていないのに、 checkpoint がそれを越え、
changefeed の記録も番号を振り、 2 区画の WAL ではその区画も畳まれた。 そこで落ちると再生は checkpoint の後からなので、 **記録 (と `_sync_ops`)
にあって本体に無い** 値ができた (0.34 から、 0.37.4 にもある)。

→ 書き手の 「積んでまだ当てていない位置」 を thread ごとの印に置き、 書き出す側は覆う位置を印の最小までに切る (待たない、
`OpLog::applied_through`)。 自分の書き込みは行の lock の後・積む前に紐ごとの門に入り、 長く止める側 (円柱を組む・並びの索引を作る・
`compact_now`) は門を閉じて中の書き手を待つ。 辞書 / Leaf の書き出しは当てた後に回す。 書き手は WAL の空きを待つ間だけ門を出る (#897、 #896:
門の中で空きを待つと、 最初の pull / count / 並びの索引 / 購読の登録が最大 5 秒待った)。 crashsim で直しの無い binary 332 回中 5 回 → 0 回。
値段は上の 「値段」 (書き手 1 本の書き込み)。 CI の loom に `loom_intent_gate` / `loom_wal_applied_through`。

### Fixed — sync する DB の削除が落とした cell が、 tombstone より先に disk に届いた (#978、 #997)

sync する DB で行を消した後、 本体の書き出しの途中 (削除が落とした cell / 下ろした生きている印は届き、 `tomb.seg` が届く前) で電源が落ちると、
開いた時に WAL の再生が行を **名前の無い行** として生かし直した (書き換えた値だけが残る)。 checkpoint の後ろに record の無い行は手元でだけ黙って
消えた。 どちらも Delete が配られず (#451 の作り直しの手掛かりも disk に無い)、 差分で受けた相手・state で取り直した相手と永久に食い違った。

→ 削除は tombstone を置いてから門に入って cell を落とし、 門を出てから生きている印を下ろす。 本体の書き出しは、 列・生きている印・場所の世代を
msync する段の前ごとに門を閉じ、 中の削除が出た後に `tomb.seg` を書き出してから msync する (削除が落とした cell・下ろした生きている印は tombstone
より先に disk に届かない)。 その像では再生が行を生かし直しても、 開く時の sweep (#976) が削除を完了させ、 #451 が tombstone の版数で Delete を配る。
#419 (中身を指す cell は中身より先に届かない) と同じ形の約束で、 待つのは削除だけ。 値段は上の 「値段」。 sync しない DB は変わらない。

### Fixed — 電源断の後に、 前の周の record を再生して値が前に戻った (#851、 #864、 #860 = oplog v5、 #706 / #707、 #729)

- **#851** (0.36.0 から): WAL の record の周の印は周だけを見ていたので、 今の周が前の周の record と同じ位置・同じ長さの record を書き、 中身の
  page だけ前のまま残って印だけ届くと、 「前の周の中身 (CRC は合う) + 今の周の印」 が正しい record に見え、 再生が当てた。 版数の列の無い DB
  (sync しない既定の形) では `oplog_sync()` の返った値が前の周の値に戻り、 sync の DB では古い record が `_sync_ops` に 1 回余分に積まれた。
  書く順では防げない。 → 印の 2 語目に record の CRC を結ぶ (`[lap][lap ^ salt ^ max(crc32, 1)]`、 oplog file v5)
- **#864** (0.37.0 から): 1 区画の WAL を 2 区画にする時、 畳んだ A の header より先に B の header を書いていて、 書き出しの返った 300 が 240 に
  戻る像があった。 → A の header を先に届ける
- **#707 / #706** (#729): 畳んだ header を書き出さないまま新しい周の record が前の周を上書きした (#707)、 開いた session が前の session の届かな
  かった record の残る区画に同じ周で書き足した (#706) ので、 電源断の後に古い値に戻った。 → 畳んだ区画には header が disk に届くまで書かない、
  開いた session は自分が置いた周の区画にしか書かない。 changefeed の DB が畳むたびにしていた header の fsync (`set_sync_on_reset`) はこれに置き換えた

### Fixed — 電源断・落ちた後に開く時 (engine)

- 本体の書き出しは 列 → 版数の列 の順なので、 その間の書き込みは版数だけ disk に届き、 電源断の後に配り直された同じ record を受け手が 「同じ
  HLC は不採用」 で弾き、 自分の再生も弾いた (値は古いまま) (#705、 #747)。 → 版数が同じでも中身が違えば当てる
- 並んだ書き出しが、 別の書き出しが msync している最中の segment を飛ばして Ok を返した (0.36.2 から)。 電源断の像で Leaf が None・Tag が前の値
  (#801、 #803)
- sync の DB で process が落ちて開き直した後、 `oplog_sync()` が返っても、 OS が書き戻す前の電源断で前の session の書き込みが消えた (#813、 #814)。
  → きれいに閉じなかった後に開いてから最初の書き出しは全域。 その段の msync を 8 本までの thread に分ける (#845、 #841)
- session の途中の `flush_clean()` が 「きれいに閉じた」 の印を立て、 その後に本体にだけ届いた書き込みの照合 (#451) が電源断の後に飛ばされ、
  相手に永久に届かなかった (#709、 #749)
- 消した行の eid を、 落ちた後に開いた DB がもう一度払い出した (sync しない DB / sync の DB とも)。 2 peer では削除を受けた相手に新しい行が
  現れなかった (#857、 #866)。 数え方の穴 (delete を WAL に積む前に数える、 anonymous の表は数えない、 #877 / #878、 #888)、 `tables` を書けない
  間も consumer が checkpoint を進めていた (#870、 #876)、 止めた `oplog_sync` が changefeed の記録の listener に即時に配らなかった (#879、 #889)
- WAL 付きで書いて落ちた DB を単独で開くと、 WAL にだけある値を黙って失った (x を 1 → 2 にして x = 1) (#880、 #892、 #894)
- WAL 付きの open と `concurrentize_with_oplog` が WAL の file の有無を `Path::exists` で見ていて、 stat が一時に失敗すると (EIO / ESTALE / ENOMEM)
  WAL が無いと読み、 **WAL を作り直して再生していない record を黙って捨てた** (0.37.x 以前から、 #986)。 単独の open の #451 の往復の要否も同じ読み
  違いで往復を飛ばし、 閉じると clean の印が立って作り直しを飛ばした。 「WAL に再生する record があるか」 を聞く道が一時の失敗で 「無い」 と
  読んだ (#989)。 WAL 付きの open が既にある WAL を開けずに失敗した時、 本体を開いた後だったので Drop が clean の印を立て、 次の open が #451 の
  作り直しと突き合わせの仕上げを飛ばした (#991 の一部)。 → どれも何も書かずに断る (上の互換)
- その聞く道は WAL を読み書きで開いて全部を解いていた (区画の header の直しも本当の open の前に file に書いた)。 読むだけで開いて最初の
  当てる record で止まる (`OpLog::probe_replay`)。 単独の open で WAL を全部解く回数が 2〜4 回 → 1 回 (256 MiB の WAL で 1 回あたり CPU 0.2〜0.3 秒)
  (#986、 #972)
- 開く時の突き合わせの後始末を memory にだけ持っていた (#992)、 世代を 2 つ上げた場所の最後の行を実在しない番号で読んだ (#1008) → 上の
  「消えた行の場所を使い回す」 の節 (#1012)
- 満杯の表が枠を足す時、 枠を見せてから `tables` を書いて失敗を捨てていた。 `tables` を書けない間に足して書いた行が、 落ちた後に表から見えず、
  同じ eid がもう一度払い出された (元から) (#881、 #886)
- `tables` の小さい穴 3 つ: local-only の表の消した行の eid を落ちた後に払い出した、 `flush` が `tables` を書けたかを見なかった、 rename の後に
  directory を fsync しなかった (ext4 / xfs で `tables` が前の中身に戻りえた。 素の fsync、 F_FULLFSYNC にしない) (#884、 #891)。 その directory
  の fsync だけが失敗すると次の書き出しが飛ばし、 外した宣言が開き直すと戻った (#902、 #905)
- sync の DB で、 sidecar の ring の `next_local` が古いまま行が ack で消えて落ちると、 開いた後の bridge が tombstone の付いた slot を払い出し、
  もう一度開いた時に 「途中で切れた削除」 と読まれて **まだ配っていない行が消えた** (#856、 #855)。 lsn の列の page だけ先に届いた像で、 同じ
  ring の slot を 2 回払い出して record が相手に黙って届かなかった (#858、 #865)
- 満杯の WAL を空ける書き出しが、 `tables` / manifest の作り直しと最初の bridge の file 作りで秒単位に延び、 空きを待つ書き手が 5 秒の上限に
  当たった (0.37.4 から、 #847 の一部、 #855)。 1 秒以上の周 532 (0.37.4) → 287、 上限に当たった書き手 1 → 0。 尾の最大は 4.9 → 4.4 秒で、
  残り (本体の msync) は #847
- 回収する辞書 (`vocab_reclaim`): 空いたばかりの語の場所を書き出しの前に使い回し、 電源断で返った Tag の値が読めなくなった (#708、 #748)。
  落ちた後に開くと WAL の Tag の書き込みが消えることがあった (#806、 #809)。 相手の空文字 `""` の値が一度回収された後は受け取れなかった (#808、 #810)
- 名前の記録の書き出しの組で、 consumer の周期は `pktombs` を書けなかった時も `pkformer` を書いていた (`pkformer` だけが届く像を作りえた、
  前から) (#1028)
- WAL を持つ engine に足した紐の定義が WAL の fsync の後にしか書き出されず、 間の電源断で WAL にあるその紐への書き込みが再生で捨てられた
  (同じ group の他の列は戻る) (#1043、 #1049)
- WAL の fsync が失敗した session (開く時の再生・#451 の作り直しの後・consumer・`oplog_sync`・空け作り・区画の header) でも、 閉じる時に
  「きれいに閉じた」 の印を立て、 次の open が照合を飛ばしえた (#991 の別の入口、 #1061)。 書き始める前に倒す 「きれいに閉じた」 の印の
  書き出しの失敗を捨てていた (#1057、 #1061)
- Windows の segment の書いた範囲の印に #421 / #801 の直しが無かった (#1058、 #1061。 試験は Windows で回していない、 cross の check だけ)

### Fixed — sync / ホスト

ホストの中継と state:

- ホストは LWW で当たった record だけ中継していたので、 負けた名前のカードが他の client に届かず、 名前の無い塊・当たらない削除・3 通りに
  割れる改名ができた (#698、 #740)。 負けた record だけの batch の後に写像を書き出さずに cursor を進めていた (#755、 #758)
- client が送った state を中継する道で、 state を作っている間の書き込みと載せている途中の pull が、 受け手の cursor にまだ届いていない record を
  越えさせた (#753、 #759、 #769 / #772)。 ホストでない中継の取り直しの道も同じ形 (#762、 #770)。 state を版数の昇順に載せる (ring が途中で
  満杯になった時、 6,000 行の state で 3,807 行欠けた) (#787、 #788)。 前の state が当てて載せなかった record を次の取り直しで載せる (#802、 #821)。
  中継の state の別の peer の時計の cell は、 差分で届く時は差分に任せる (#825、 #826)
- 中継の流れでも Tag の Tie の前にその語の Vocab を載せる (前は語ごとに最初の 1 回だけで、 回収された後に取り直した受け手が Tie を捨てた)
  (#780、 #781)。 ホストでない中継が、 指す Tie の無い batch で届いた登録済みの Vocab も載せる (#823、 #824)
- 中継が容量で断った record の後ろの同じ書き手の record を先に載せ、 受け手の cursor が越えた (#754 の容量の形、 #760。 署名の形は残る)
- 同じ (書き手, 版数) の record の組 (state の Vocab と Tie など) が ring の端・中継の中継・開き直した後の写し直しで割れ、 前半を受けた受け手に
  後半が届かなかった (既定のホストの形で起きた) (#828、 #832、 #830、 #835、 #836)。 transport が重複を落とす鍵を版数でなく record の中身に
  (#827、 #829)
- 配る側の読み (`Syncer` の publish・ホストの pull の `settled_sync_records`、 古い DB の floor の広告) が、 payload が辞書にある `_sync_ops` の行
  (ring の 1 件の上限を越える大きな record / ring を持たない DB) の lsn を確かめず、 なめた後に場所が回収・使い回されると新しい record を古い
  位置で配った (同じ書き手の版数の小さい record より前に出て、 受け手の cursor が間を越えうる) (#971、 #973)
- WAL から落ちた書き込みの後の record が floor を上げる前に配られ、 ホストの下の client が抜けを知らなかった: bridge は floor を上げる前に写さ
  ない (#820)、 ホストは state で cursor 以下の record を初めて受けたらその書き手の floor を下の client に配る (#822) (#783)

state の取り直しと掃除:

- 書き手の state に入らなかった物が、 ホストが state を当てた後 (as_of より前を差分で受けない) どこにも乗らず失われた: 他の peer の行への
  書き込み (#761、 #767)、 外した cell と他の peer の行の削除 (#766、 #773)、 as_of より前に版数を採ってまだ cell に着いていない書き込み (#776、 #777)
- 掃除 (complete な state に無い行を消す) が今の時刻の Delete で消し、 名前の削除優先で同じ名前で足し直した行を他の peer で消した: もう消えている
  行を消し直す (#782、 #785)、 書き手の行の削除が state に無かった (#784 / #800、 #804)、 何も当たっていない行 (Ref の的として払い出しただけの行) を
  消した (#923、 #942)、 他の peer が消した書き手の行が state に無かった (#923 の残り、 #951)
- ホストの state の `as_of` が出した record の版数の最大で、 別の client が書き換えた行の書き手の未配の record が届かなかった (#710、 #739)。
  別の peer が書き換えた Tag の cell が replica の state から落ちていた (#711、 #743)

名前と identity:

- 削除を知らない改名が、 削除の後に作られた同じ名前の行を改名した (届く順で割れた) (#714、 #746)
- 改名して元の名前に戻す形で、 戻す改名を作成より先に受けた受け手だけ行が 2 つに割れた (0.36.0 から) (#751、 #757)
- 束ねた identity の並びの先頭を元の identity と読み、 開き直すと取り違えて自分の行の世界番号が変わった (#756、 #764)。 切り離した identity の
  宛名 (#765、 #768) と生き返る slot (#775、 #778) が開き直すと変わった。 bridge が宛名を bridge する時の逆写像で決め、 書いた後に slot の住人が
  変わると別の宛名で出た (#779、 #790)

ホスト:

- 求めていない `POST /v2/state` を受け、 空で complete な state 1 つで author の行を全部消して全 client に配った (署名必須 + ACL でも通った) (#699、 #721)
- 沈黙の上限 (既定 30 日) を壁時計で数え、 長く止めたホストを開き直すと全 client が外れた (#713、 #745)
- 外された client が戻って受けるだけの時に `rebase_required` が立たなかった (#712、 #744)。 外した / 戻った client の ack を回収の数に入れ、
  回収の線が止まって ring が満杯になりホスト経由の配送が全員分止まった (#798、 #799)
- ホストが WAL を書き出せなかった publish に ack を返し、 client が ring から消した (#961 の一部、 #963)。 ホストを同じ URL の裏で作り直した /
  古い控えから戻した時、 前のホストに ack 済みの record が新しいホストにも他の client にも届かなかった (#961、 #965)。 client ごとの cursor の
  置き場を当てた時に書いていて、 電源断の後に送り直しを落とした (#964、 #965。 控えから戻す時は置き場も DB と同じ時か古い物を使う)
- `InMemoryTransport::known_peers` が broadcast で publish しただけの peer を返し、 2 回目から何も出さなかった (#831、 #854)
- client の publish を当てる受信がホストの行の lock を待つ間 (アプリが `write_row` で握る行・WAL の空きを待つ書き手の行など)、 別の client の
  要求が忘れてよい線を進めようとすると、 後から来た全 client の publish / pull / ack がその行が放されるまで止まった (#980、 #984)。 線は当てて
  いる受信を待たずに、 その受信の record の版数までで抑えて進める。 client の state を当てる間も差分の受信は止めない (state の間 pull を止めるのは
  今まで通り)
- 忘れてよい線を ring に残るいちばん古い record で抑える間、 client の要求 (publish / pull / ack) のたびに ring の全部の行を写して decode して
  いた (100 万行で 1 回 60〜110 ms、 その行が回収されるまで続く)。 engine が ring の版数の最小を覚え、 最小の行が消えた後だけ読み直す (#985、 #995。
  100 万行・client 1 本で publish p50 88〜121 → 18〜68 ms、 pull p50 161〜170 → 24〜35 ms)
- ホストの client の置き場 (`<cursor_path>.clients`) を fsync せず、 しかも削除の記録を忘れた後に書いていた (#966 の電源断の入口、 #1051)。
  忘れてよい線 F を進める (削除を忘れる・F を配る) 前に置き場を書き (中身を fsync → rename → directory を fsync)、 書けなければその回は
  進めない。 置き場を書くのは client の出入りと外した / 戻った印が変わった時と、 last_seen の幅 (min(1 時間, 沈黙の上限 / 4)) ごとだけ。
  落ちた後は沈黙を最大でこの幅だけ長く数える (#966 の元の入口 = ホストを作り直す / 古い控えから戻す、 は残る)

WAL なしの書き込み:

- sync する DB を WAL なしで開いた engine (build phase / `open_standalone` / schema の `Database::open` / `finish_concurrent`) の書き込みは
  版数が付かず、 bridge にも #451 の作り直しにも拾われないので、 削除に限らず相手に一度も配られなかった。 消した行は tombstone なしで死に
  遅れた受信で生き返り (#1046)、 削除が state に載らないので受け手の掃除が今の時刻で消して配った (#923 の形) (#1066、 #1069) → 断る (上の互換)

### Fixed — changefeed

- 記録への写しを rayon の global pool で並べていて、 アプリの書き手が global pool の上で WAL の空きを待つと互いを待ち、 5 秒で `WalSpace` (#700、
  #722。 専用の pool `enchudb-cflog-N`)。 rayon の worker の上から `oplog_sync()` を呼ぶと thread が返らなくなった (#811、 #812)
- 並行の形にする前 (build phase) に付けた listener に、 記録のある DB では 1 件も届かず (#702、 #723)、 記録の無い DB では前の session の record
  が届いた (#732、 #741)
- 記録の無い DB で、 配る分の取り出しが listener の一覧を写した後・WAL を読む前に listener を足すと、 足した後の commit がその listener に二度と
  届かなかった。 初めの listener を足す途中に別の thread の `oplog_sync()` が取り出すと、 足す前の commit を渡した (#1031、 #1032)。 一覧を写すのと
  WAL を読んで cursor を進めるのを同じ lock (`change_emit`) の下でし、 足すのと初回の cursor 合わせも同じ lock の下でする。 記録の有無を
  lock の外で見ていて、 `enable_change_log` と重なった listener に何も届かない / 付ける前の record が渡る形も同じ直しで塞いだ
- 記録の無い changefeed が、 書き出していない (fsync 前の) record と本体にまだ当てていない record を渡した (0.37.4 から、 #1053)。 畳む前に溜めへ
  移す道も同じ。 `oplog_sync()` が、 前に積んで当てている途中の書き手が居ると自分の commit を配らずに返った (#1054)。 記録のある DB で、 遅い
  listener と休まない書き手が居ると `oplog_sync()` が返らなかった (#1055) (#1061、 振る舞いの変化は上の互換)
- listener の panic で通知係が終わり、 以後どの listener にも届かなかった (#718、 #726)
- listener の中で別の engine の `oplog_sync()` が配らずに返った (#719、 #730)
- 壊れた header の記録が番号を 0 から振り直し、 古い record を新しい番号で渡した (#717、 #736)
- listener の中で書いて `oplog_sync()` した record が、 次の書き込みまで渡らなかった (#742、 #763、 #789、 #791)

### Fixed — schema / live / `_cursors`

- concurrent の DB で、 schema の `enable_sync` / `prepare_cursors` / 新しい表の `build()` / Ref 列を足す `build()` / `add_column` の書き出しが、
  `Arc::get_mut` で取れた `&mut Engine` を consumer が走っている横で使っていた (`Engine::tables` の push と consumer の `tables` のなめが重なる =
  解放済みの buffer を読みうる) (#1024、 #1027)。 → 断る / `&self` で済ませる (上の互換)。 `open_with_oplog` の schema の読み直しも、 engine が
  既に持つ表と relation には `&mut` を取らない
- upsert が行を引いた後・握る前に delete が消すと、 消えた行に名前以外の列を書いて Ok を返した (名前の無い行)。 満杯の表では別の名前の行に
  書いた (#701、 #724)。 その引き直しが、 消えた行に名前の cell が残る DB で返らなかった (#797、 #815)
- insert / upsert で名前の列を 2 回 `set` すると、 確かめは最初の値・書くのは最後の値で、 同じ名前の 2 行目ができた (#715、 #725)
- 宣言された答えの集計を取り直した handle が、 group が消えた報告と元の値に戻った報告を捨てた (#703、 #727)
- `cursor_set` の最初の 1 回が並ぶと同じ名前の行が 2〜4 行でき、 開き直した後に古い位置が返った (#704、 #737)
- 再宣言で途中の列 (Ref 列) を断ると前の列だけが足され、 `.schema` に書かれず開き直すと消えた (#1044、 #1049)
- 見直しの購読の `members` などが消えた会社の eid で使い回した別の会社の社員を返した (#1039)、 消す途中の poll で `touched` から eid が落ちた
  (#1040) → 上の 「消えた行の場所を使い回す」 の節

### Fixed — engine のその他

- 満杯の表への並行の insert が同じ消えた eid を 2 回払い出し、 2 つの insert の列が 1 行に混ざった (0.18.2 から) (#733、 #734)。 同じ slot を
  2 回払い出す窓 2 つ (#882 / #883、 #887)
- 満杯の表で消して足すたびに枠の全部をなめていた (100 万行で 1 回 543〜981 µs → 0.33〜1.42 µs) (#868、 #872)。 枯渇した表への insert ごとに
  `next_local` が枠の先へ伸び、 u32 の一周で生きている slot をもう一度払い出しえた (#871、 #872)
- `Arc` から取り出した engine で裏の thread が放された memory を読み SIGSEGV になった (safe な code で踏めた、 0.37.4 にもある)。 見つけて止める
  形にした (根の直しは #833 に残す) (#833、 #834)
- 回収する辞書で語の場所を取りかけて戻す間に、 生きている語の番号への書き込みが `StaleValue` で断られた (#1042、 #1049)
- 「consumer が居る」 を consumer の thread が動き出してから立てていたので、 開いた直後の書き出しが名前の記録のまとめ直しをアプリの thread で
  した (#1023、 #1065。 値は失わない。 CI で `issue720_pkformer_log` が落ちた形)

### Performance — この版の途中で入った退行を戻す (#1020、 #1021、 #1022、 #1028、 #1064、 #1072、 #1073)

0.37.4 と並べた切る前の比べ (上の 「値段」) の前に、 二分探索で原因を決めて戻した物:

- **get と行ごとの読みの世代の照合** (#1020、 #1015): `get_by_id` は v14 の DB で 0.37.4 の 1.31 → 1.01 倍、 1 行使い回した v15 で 2.17 → 1.35 倍、
  全部の page に印のある v15 で 2.98 → 1.98 倍 (命令 105 / 157 / 182 → 87 / 130 / 143、 0.37.4 は 76)。 v15 の `pull_raw` 1 万件 2.20 → 1.30 倍、
  主キーで引いて列を読む負荷の処理量 0.75 → 0.84 倍。 file の形・wire は同じ
- **行の削除の確保** (#1021、 #1016): 削除のたびに値のある紐の並びと入った門を `Vec` 2 つに確保していたのを stack に置く。 辞書の書き出しの見張りは
  語を返した時だけ。 #1021 の測りで engine の delete 0.93 倍、 schema の insert (WAL 付き) 0.97 倍 (master 比)。 1 列の書き込みの道は変えていない
- **消す書き手を並べた時の取り合い** (#1022、 #1017): sync しない DB で書き手 8 本が並んで消すと処理量が 0.37.4 の 0.69 倍・1 回の中央値 1.5 →
  4.5 µs だった。 削除 1 回に layout の read lock (`has_cell_version()`) を 4 回・表の extent の read lock (`TableDef::local_of`) を 3 回取り、 数えの
  RMW と合わせて 8 本が同じ cache line を取り合っていた。 写しを lock なしで読み、 答えの変わらない数えは読むだけにした (#857 / #870 / #877 /
  #878 の約束は同じ)。 0.37.4 と同じ速さに戻った (この版の 0.37.4 の分の lock も取らなくなった)。 extent を 32 個越えて足した表 (最初の枠 + 32 個。
  schema の既定の枠 100 万の表なら 3,300 万行を越えた表) は 33 個目から今まで通り lock を取る
- **満杯の名前のある表の名前の記録の書き出し** (#1028、 #1018): 場所を使い回すたびに前の住人の名前を移すので、 `oplog_sync` の中の名前の記録が
  `pktombs` と `pkformer.log` の 2 つとも disk まで書き出していた (macOS の `F_FULLFSYNC` 1 回 4〜5 ms)。 組の途中を `F_BARRIERFSYNC` に (上の互換)。
  `oplog_sync` p50 は 0.37.4 の 2.04 → 1.36 倍、 `persist_sync_state` p50 1.62 → 1.02 倍 (#1028 の測り)
- **eid の並びを受ける集計の照合** (#1064 / #1072 / #1073、 #1041 の値段): 0.38 の読み直しの #1041 で、 集計が読んだ後に eid ごとに世代を照合する
  ようにした (前は読みの間に使い回した行の値を数えた) ので、 v14 の DB でも `min` / `group_*` が 16〜28% 遅くなっていた (照合の 3 つの道が loop に
  展開されて register が足りない)。 集計の loop を 1 つの形にまとめ、 読む紐の表に世代 > 0 の場所が無く (v14 の DB はいつも無い)、 畳んだ自分の
  行の別名 (#612) も無ければ、 表の枠の中の eid を照合せずに読み、 終わりにもう一度確かめて印が立っていれば照合つきでやり直す。 表に足した枠
  (先頭 32 個までを lock なしの写しから二分探索で引く) と anonymous の表にも広げた。 答えは同じ。 0.37.4 との比は上の 「値段」。 loom の model
  `loom_aggregate_fast_path` (順: 印の RMW → 世代 → … → cell の Release / 印 → cell の Acquire → 印)

### Performance — sync の ring と配る側 (#940、 #943、 #947、 #949、 #955)

答え (配る record の集合と並び) と形は同じ。 アプリの表の後ろに ring 100 万行 (生きている行 60 万) の DB で:

- `_sync_ops` の ring と `_sync_peers` の行をなめる所を表の枠だけにした (前は列を場所 0 から): reclaim 10.5 → 3.6 ms、 同期の係の 1 周 7.5 → 2.6 ms
  (#941)、 peer の ack 1 回 3.5〜9 → 1.3〜2 ms・peer 30 本の 1 周 199〜402 → 52〜119 ms (#945)、 `pending_sync_ops` 3.7〜5.0 → 0.73〜0.95 ms・
  `sync_delivered_cursors` 3.1〜4.2 → 0.39〜0.52 ms (#948)
- ring の walk は payload を写さず (author, HLC) だけ読む: 開いた後の最初の ack 100 ms 前後 → 50 ms 前後 (#950)
- 配る側は ring の上で (書き手, 版数) で絞ってから写す (`Engine::settled_sync_records`)、 peer ごとの publish は beat に 1 回集める: 最後の 1 万件を
  配る beat peer 1 本 44 → 16 ms / 30 本 1.3 s → 23 ms、 全部を配る beat peer 30 本 2.1〜3.1 s → 0.74〜1.05 s、 `min_sync_ops_lsn` 2.9 → 0.5 ms (#954、 #956)
- ホストの client の publish はホストが受けた位置を先に聞いてその位置以下を写さない (`Transport::publish_floor`)、 宛先ごとの publish は 2 本目から
  借りて渡す (`publish_to_refs`): ホストの client の beat 68〜72 → 11〜13 ms (#957)
- ring が満杯で止まった bridge が周ごとに ring の全行を読んでいた (#843、 #848)、 止まっている間 WAL を読み直し続けた (ring と WAL が満杯の
  落ちた DB で、 何も書かない 5 秒の CPU 2.39〜2.62 → 0.004〜0.005 秒、 書き込み 1 回 59.9〜82.1 → 0.32 ms、 0.37.4 と master の 6 回 → この版)
  (#846、 #852。 0.37.4 から)

### Performance — その他

- 満杯の表の消して足す: 0.37.4 の 1 回 741 µs → 0.63 µs (切る前の測り、 上の 「値段」。 0.37.4 は足すたびに枠をなめていた。 #872 の測りは上の
  「engine のその他」)
- state を作る走査で、 出さない行の cell を hash と lock なしで外す: ホストが 1 人分の state を作る 3.49 (0.37.4) → 2.95 ms、 client の
  `state_records()` 3.96 (0.37.4) → 3.08 ms (#838 / #839、 #842)。 外した cell の走査で値のある cell を握らずに落とす (#794、 #816)
- 自分の名前の書き込みで #751 の判定を通らない: sync の表のある DB の書き手 8 本の insert 0.93〜0.96 → 0.994〜1.001 (0.37.4 比) (#793、 #818)
- 当てる record の無い DB を開く道は WAL を fsync しない: 100 万行 × 3 列を開く 3.84 (0.37.4) → 2.80 ms (#796、 #817。 最初の書き込みに付け替え)
- 既にある行への upsert の当たる道を一直線に (#792 は少しだけ戻る、 #815)
- 満杯の名前のある表で 「消して足す」 を続けると、 書き手が 1 回 20〜40 ms 止まった (consumer の書き出しが名前の記録 (`pktombs` / `pkformer`) の
  書き込みの lock を握ったまま全部を並べ直していた)。 lock の下では取り出すだけにし、 まとめ直しは追記の済んだ disk から別の
  thread で作る (#959、 #987)。 1 回の最大の中央値 22.6〜23.5 → 6.1〜9.6 ms、 書き手が名前の記録の lock を待った最大 11.6 ms → 300 µs 未満
- きれいに閉じなかった後の open で、 再生の後始末のやり直しが record ごとに退避表の全部をなめていた (退避表 10 万 + 使い回し 1 万で 2.1〜2.5 s →
  39 ms) (#976)。 開く時に WAL を何度も解いていた件は上の 「電源断・落ちた後に開く時」 (#986)

### Tests・CI・文書

- 時間に頼る試験の前提を状態 (割り込み点・`hold_consumer`・印) で作る: #771、 #853 (#735)、 #867 (#861)、 #869 (#859 / #862)、 #874、 #895 (#890)、
  #920 (#912)、 #927 (#926)、 #932 (#929)、 #937 (#935)、 #936 の #933、 #953 の #944、 #960 (#958)、 #1030 (#1023: `issue720_pkformer_log` の
  log の無い `pkformer` の試験が consumer の周期のまとめ直しと重なった)。 `fault_matrix` が背景の書き出しの失敗を 「削除を断った」 と読んでいた
  (#844、 #849)。 #898 の試験だけ (#904)。 配る側の本番の道を守る試験 (#956)。 `oplog_sync` の後に checkpoint が head に届く前提を consumer を
  止めて作る (#982、 #981)
- crashsim: WAL の区画の header の page だけの書き出しを全体の fsync と同じ種類で控えていて、 止める hook が lock を持った書き出しで止まり、
  `power_loss` の 4 本が止まり続けた (#1004、 #1000。 engine の挙動は変わらない)。 #997 の merge で止まった `power_loss` も hook を lock の外で
  落とす形に (#997)。 `power_loss` に #992 / #1008 の像 (engine が作る像・手で組んだ像) の試験 (#1012)、 #1043 / #1035 / #1046 / #1047 の像 (#1049 /
  #1051 / #1068)
- 0.38 を切る前の読み直しの直しは、 どれも直しを外して落ちる試験と変異を付けた (#1048 #1049 #1051 #1061 #1068 #1069)。 `OpLog::fsync` の失敗の
  印の単体試験 (#1067)
- 決まった `/tmp` の path の試験に pid / 連番 / 時刻 (#906、 #908)。 新しい cargo の置き場で `crash_writer` を組めなかった (#805、 #807)
- CI: miri の段を 2 job に (31 → 21 分、 #903)。 loom に `loom_vocab_retire_stamp` (#748)・`loom_intent_gate` / `loom_wal_applied_through` (#873)・
  `loom_eid_generation_move` (#885)・`loom_ref_gen_mark` (#907)・`loom_delete_gate` (#997)・`loom_read_app_generation` (#1020、 対照 7 本は #1026)・
  `loom_aggregate_fast_path` (#1072 / #1073)、
  `loom_row_lock` に model 1 本 (#975)。 crashsim の段に `issue813_unclean_open_writes_out_previous_session` (#814)・
  `issue880_standalone_open_replays_wal` (#894)・`issue902_tables_dir_sync_failure` / `issue884_tables_dir_sync_order` (#905)・
  `prev_seg_dir_sync_order` (#946)
- 文書: changefeed の記録の大きさは 1 回の書き出しの量より大きく取る (目安: Number64 の Tie 1 件で約 208 B) (#716、 #728)。 README / ホストの doc
  に `with_cursor_path` (#739)。 新しい世代の eid の読む前の照合の例外 (#1025) を doc に (#1026)。 schema の `add_column` の doc に concurrent の時の
  約束 (#1027)。 changefeed の module doc に 「付けた後の commit」 の約束 (#1032)、 `oplog_sync()` の待ちの上限 (#1061)。 docs/architecture.md と
  `from_bytes` / `enable_sync_tables` / `FaultKind::NoWal` の rustdoc に、 sync する DB は WAL 付きでしか書けないこと (#1069)

### 既知の残り

利用者に関わる物 (開いている issue)。 括弧の 「読み」 = コードを読んで見つけ、 まだ再現していない / 「推測」 = 起きうる道を考えたが確かめて
いない / 「疑い」 = 怪しいが本物か決まっていない:

- 電源断・落ちた後に開く時:
  - 開く時の再生が自分の TieLeaf の容量の断り (Leaf / 列 / `gen.seg` の空き不足) を捨て、 書き出しの返った値を失いうる (#1009、 読み)。
    名前の束ねの切り離しの中の列の書き込みも容量の断りを捨てる (#1010、 読み)
  - 本体の書き出しの 「中身を指す列の段の後」 に走った普通の削除で電源が落ちると、 死んだ場所に Tag の cell が残り値の引きに出る (#1013。
    相手とは #451 で揃う)
  - 名前のある行を消して名前の削除の記録 (`pktombs`) を書き出す前に落ちると、 名前の削除を失う (#1014)。 `persist_name_records` の lock なしの
    早道が別の thread の書き出しの最中に 「書く物なし」 と読み、 名前の記録が disk に届く前に `oplog_sync` が返りうる (#1029、 読み)。 電源断の像で
    消した名前の記録の削除の版数が新しくなる名前がある (#999)
  - 削除の後に場所を使い回した記録 (`prev.seg`) と 0 にした `tomb.seg` だけが届いた像で、 再生が前の住人を名前の無い行として生かす (#996、
    #978 の残り)。 v14 の DB の開く時の再生が、 中継した行のために v14 の間に消した場所を使い回して v15 に移ると、 行が消えた行の eid で生き
    値を失う (#1003)。 開く時の突き合わせが消した、 使い回しの途中の受けた行は、 送り直されても手元で生き返らない (#1019、 前の版も同じ)
  - WAL 付きの open / `concurrentize_with_oplog` が本体を開いた後の残りの `Err` の道で、 Drop が clean の印を立てる (#991。 既にある WAL を
    開けない形は #986、 WAL の fsync の失敗の入口は #1061 で直した。 突き合わせの後始末は #1012 で次の open が拾う)
  - ディスクの空き不足で `tomb.seg` を伸ばせないと tombstone を記録せずに削除が cell を落とす (#983、 推測。 #997 の削除の門もこの形は守らない)。
    stat の一時の失敗を 「file が無い」 と読んで作り直す道が WAL の外に残る (秘密鍵の `Keypair::load_or_create`・`sync.payload.seg`・
    `changefeed.seg`) (#1002、 読み)
  - OS が msync の前に列 / 生きている印の page を先に書き出した像は防いでいない (#419 と同じ棚、 #997 の削除の門も同じ)。 版数だけ届く像 (#705) は
    直した。 逆の像 (値だけ届いて版数が古い) は直さない (#752)
  - きれいに閉じなかった後の open で、 WAL の穴を探す読み (`drop_records_after_a_hole`) が record を全部写す (再生の decode と同じ桁、 #988)
  - WAL の無い engine の `flush` が、 足した紐の列の file の directory (`himo/` `ver/`) を fsync せず、 電源断で開けない DB になりうる (#1062、
    前から。 WAL のある道は #1043 で直した)。 `pktombs` / `pkformer` を rename で置き換えた後に directory を fsync しない (#1059、 疑い)
  - 開く時の突き合わせの下限の削除 (#1068): 自分の行どうしの畳み (#612) の後に `eidalias` が本体より遅れた像で、 OS が entities の page を先に
    書いた時などに、 畳んだ src の Delete を作り直し、 相手で残す行を消しうる (#1071)。 floor / state で配る古い版数の削除が、 ホストの忘れてよい
    線で退避表から忘れられ、 遅れた受け手の取り直しで #923 の形になりうる (#1070)
- v15 (このリリースで入った道):
  - v14 の間に死んだ場所へ書かれた cell を、 使い回す道が生かした後に落とすので、 新しい eid の get がその値を返しうる (#1025、 #885 の形から同じ)
  - 同じ場所を 2 回以上使い回した後の replica の Ref (#924)。 退避表に削除のある identity の払い出しと使い回しが重なると写像が新しい行を指す
    (#938、 読み)。 前の住人の別名の外しの残りの像 (#714 の切り離しの後の `.eidmap` の写像の戻し、 二度の電源断で死んだ場所に残る上の世代の
    別名など。 #1006 の本文の 「残り」)
  - `prev.seg` の log の区画が一杯の周期 (1 周期に毎秒 22 万回を越えて使い回す) は配列にだけ書き、 同じ場所を 1 周期で 2 回使い回した 1 回目は
    残らない (#946)
  - anonymous の高水位が開く時に生きている印へ直らず、 高水位の先の生きている場所を `entity()` がもう一度渡しうる (#1052、 疑い)。 見直しの
    購読の `touched_first` が、 消す → 解放 → 次の住人の払い出しまで進んだ後の poll で消えた行の eid を出さない (#1063、 疑い、 #1040 の残り)
  - 受信の `Alias` の当て込み (`merge_entity_into`) と legacy の Content に、 写像を引いた後に場所が使い回されると新しい行に当たる窓が残る
    (#1056、 疑い、 #1034 と同じ根)
  - `prev.seg` の場所ごとの配列が使い回した場所の最大まで伸び、 枠の大きい DB で見かけ数百 MB・散った使い回しで表ごとに実ディスク数十 MB になる
    (#1075、 数は上の互換の `prev.seg`)
- sync / ホスト:
  - 署名で断った record の後ろの record が先に中継される形 (#754、 運用中に `set_require_signature(false)` に切り替えた時だけ。 直さないと決めた)
  - ホストでない中継が取り直した state の、 link が運ばない別の peer の時計の cell (#786、 根の直しは wire を変える。 既定のホストの形では起きない)
  - 並べた publish の配り終えの線を送る時に読むので、 後の batch が落ちると線が進みうる (#967、 読み)。 ホストを作り直すと `.clients` を失い、
    戻った古い書き手が `STALE` にならない (#966、 推測。 電源断の入口は #1051 で塞いだ)。 忘れてよい線で削除の記録を忘れた後に、 その削除を知らずに書いた client の遅い書き込みが
    届くと、 ホストで行が生き返りうる (#990、 推測)。 ホストの忘れてよい線は、 ring が満杯で bridge が止まった時 (#846 / #783) と `oplog_sync` が
    失敗した時、 受信の登録を外した後も record が WAL にだけあって線に見えない (#984 の本文、 読み)
  - ホストにまだ要求を出していない client の分の record が早く回収され、 その client は最初に取り直しになる (#1007)。 ホストの pull が pull の
    たびに ring の全部の行の header を読む (100 万行で p50 約 60 ms、 #998)
- changefeed: 1 回の書き出しの間に記録の大きさより多く書くと、 遅れていない listener も外れる (#716)。 #718 で listener が全部外れた後、 溜めに
  残った record が次に付けた初めの listener に渡る (#1033)
- schema: 再宣言で主キーを足すと schema の表だけが主キーを持ち、 engine の table に降りない (#1045、 0.38 の差ではない)
- engine: `Arc` から取り出す件の根の直し (#833、 今は見つけて止める)。 満杯の WAL を空ける書き出しが FS の混みで秒単位になり、 空きを待つ書き手が
  5 秒の上限に当たりうる (#847)。 Tag の辞書は語を回収しない (#381、 opt-in の回収あり)。 古い版から持ち越した DB の `entity_count()` が実数より
  大きいまま直らない (#1050)
- 値段: 書き手 1 本の書き込み 1.06〜1.23 倍 (#873 / #885、 #1016)。 v15 の DB の `get` 1.4〜2.0 倍 (#885、 #1015)、 v15 で消したことのある表の集計
  1.2〜2.4 倍 (並列の版 2.5〜4 倍)。 sync する DB の削除の p99 2〜5 倍 (#997)。 満杯の名前のある表の `oplog_sync` 1.40 倍 (`prev.seg` と bridge、 #1018)。
  受信の当て込み v15 1.20 倍 (#1051)。 ホストの publish p50 1.09 倍 (#984)
- 試験: CI で確率的に落ちる試験の記録 (#735、 #1011)。 `power_loss` の `writes_dropped_from_a_full_wal_...` が前提 (残り 100 B) で落ちることがある
  (#1005)。 `issue806_vocab_reclaim_replay` の 1 本が #880 の後の前提で落ちる (CI の段に入っていない、 #1001)

### 切る前の確かめ

この版の commit (master a5578d51 + version) で回した:

- 試験: `cargo test --workspace --no-fail-fast` (debug、 Mac): 446 suite・2,662 本通過・失敗 0・ignored 63。 crashsim (`--release --features crashsim`):
  `power_loss` 153・`changefeed_log_power_loss` 5 (+1 ignored)・`issue813_unclean_open_writes_out_previous_session` 4・`issue880_standalone_open_replays_wal` 10・
  `issue902_tables_dir_sync_failure` 3・`issue884_tables_dir_sync_order` 1・`prev_seg_dir_sync_order` 1・`fault_matrix` 8 (`--test-threads=1`) が全部通過。
  master a5578d51 の CI 10 本と coverage は 1 回目で通過
- 版の比べ: 上の 「値段」 (0.37.4 と a5578d51 を交互に 5 回)。 答え合わせ (書いた値と読んだ値の不一致など) は全部 0、 失敗した run は 0
- 版を混ぜた sync (実 process + HTTP のホスト、 置き場あり、 毎回開き直す。 0.37.4 = tag v0.37.4、 0.38 = この版。 sync の表は build phase で作り、
  行は `finish_with_oplog` の後に書く):
  - 筋書き 1 (使い回しを含む): client A が表 (枠 4、 名前・Tag・Leaf・Ref) に 4 行を作り、 B が受けて書き換え・足す。 A が 1 を消して 9 を足す
    (1 の場所を使い回す、 0.38 は file v15 に上がる)、 B が 9 を書き換えて 3 を消す。 ホスト / A / B の版の 8 通り: **A が 0.38 の 4 通りは A・B・
    ホストの中身が全部同じ** (行 2 の `next` は消えた 1 を指す 「中身の無い行を指す ref」)。 A が 0.37.4 の 4 通りは、 0.37.4 だけの時と同じ答え
    (#731: A の行 2 の `next` が使い回した 9 を指す、 #863: 9 が B とホストに届かない)。 どの組み合わせでも拒否・落とし・取り直し・panic は 0
  - 筋書き 2 (#923 / #951 の state の掃除。 ホストを空の新しいホストに替えて state を取り直す、 client 3 本): 8 通りで、 state を作る A が 0.38 なら
    全員の答えが正しい (`1=10->(空) 7=77`)。 A が 0.37.4 なら 0.37.4 だけの時と同じ (足し直した 7 が消える)。 エラー・panic は 0
- 上げ下げ (同じ 2 つの binary):
  - 0.37.4 が作った DB (v14 / oplog v4) を 0.38 で開くと中身が同じで、 書いて閉じると v14 のまま・oplog は v5。 それを 0.37.4 で開くと
    `WAL version 5 unsupported (expected 4, 3 or 2)` で断り、 DB の file は 1 byte も変わらない。 `{db}/oplog` を消すと 0.37.4 が開けて中身も同じで、
    書けて、 また 0.38 で開ける
  - 0.38 で場所を使い回して v15 (`gen.seg` `GEN3`・`prev.seg` `PRV4`) に上がった DB は、 0.37.4 が `unsupported EnchuDB file version 15` で断る
    (`{db}/oplog` を消しても同じ)。 DB の file は 1 byte も変わらず、 その後 0.38 でそのまま開ける
  - 0.37.4 が WAL に record を残して落ちた DB (v4) を 0.38 で開くと、 落ちる前の書き込みが全部戻る
  - 0.37.4 が作った DB を 0.38 で開いて書き、 WAL を畳む前に落ちた DB は、 WAL が v4 のままで、 0.37.4 がそのまま開いて 0.38 の書き込みを再生する
    (値も同じ)。 その後 0.38 で開いても同じ
  - 名前を変えた後に落ちた DB (`pkformer.log` に record) を 0.38 で開いてきれいに閉じると `pkformer.log` は header だけ (24 B) になり、
    `{db}/oplog` を消して 0.37.4 で開けて中身も同じ
  - v14 の DB の `eidalias` が 0.37.4 と同じ byte (版 1) なことは engine の単体 `eidalias_format_tests::version_1_is_the_0_37_4_bytes` が見る
- 確かめていない物: v15 のホストから 0.37.4 の replica への `GET /bootstrap` (断るはず)、 Linux / 遅いディスクでの速さ、 開く時間の測り直し

## 0.37.4 — 2026-11-03

patch。 on-disk 形式 (oplog v4・changefeed.seg)・wire 形式は 0.37.3 と同じ。 API は記録への写しの部品が増えただけ (`enchudb-oplog` の
`oplog::RecordRef` / `OpLog::scan_refs_for_change_log`、 `enchudb-engine` の `change_log::Entries` / `ChangeLog::append_from`)。
changefeed の記録のある DB の止まりの直し 2 つ、 sync の警告の直し 1 つと、 試験の直し:

- changefeed の記録 (`enable_change_log`) のある DB で、 書き手が速いと (書き手 1 本で 1 秒 350 万件ほど) WAL の区画を埋めるたびに
  書き手が 30〜60 ms 止まっていた (#683、 #686 / #687)。 0.37.3 の 「上げる時の注意」 に書いた残りの止まり。 速い状態の測りで 10 ms を越えた
  止まりが 12 run で 72 回 → 0 回、 最大 5〜50 ms → 3 ms 以下
- sync の bridge が止まった時の警告 (#268 の形) が、 止まっていないのに出ていた (#694、 #695)。 30 秒を越える暇な時間の後の最初の書き込みと、
  書かない peer を閉じる時

**上げる時の注意**:

- 形式を変える変更は無い (#686 / #687 は形式を変えない。 記録の bytes が前の道と同じことは `change_log::tests::wal_records_lay_out_the_same_bytes_as_wire_records`
  が見る)。 今回は版を混ぜた sync と上げ下げを回していない
- changefeed の記録のある DB で書き手が全力の時、 書き込み 1 件の p99 は 0.37.3 より 0.13〜0.2 µs 長い (666〜709 → 834〜875 ns、 12 組全部で)。
  中央値は同じか短く (167〜208 ns)、 最大は 5〜50 ms → 3 ms 以下。 原因は測っていない (記録への写しの印を並べて取る #686 の rayon は候補だが
  確かめていない)
- 全力の書き手で、 consumer の写しが追いつかずに空け作りに落ちる回がまだまれにある (速い状態の master だけの 39 run で 2 回、 1 回 8〜11 ms)

### Performance — 書き手が速いと、 記録のある DB が WAL の区画ごとに止まる (#683、 #686 / #687)

段ごとの時刻 (`scripts/fast-writer-stall-2026-11-01/` の `probe.patch`) で 2 つが分かった。

1. 畳むたびに WAL 全体を fsync していた (`set_sync_on_reset`、 append の lock を持ったまま)。 守りたいのは 「頭に戻した header が次の周の record
   より先に届く」 ことだけだが、 2 区画の形では書き手がもう一方の区画に積んだ分も書くので、 1 回 4〜5 ms 書き手を止めた
2. consumer が WAL の record を記録に写す仕事 (1 件約 245 ns) が書き手に追いつかず、 空け作り (#388) に落ちて書き手が待った

→ #686: 畳んだ印は畳んだ区画の header の page だけ書き出す (lock を持つ時間 p50 4,050 → 26〜46 µs)。 写す時の印 (wal_id) を、 entry の crc と
同じく 4096 件以上の回は rayon で並べて取る。
→ #687: WAL の record を写さずに mmap から借りて読み (`RecordRef`)、 記録の置き場所へ直接符号化する (`ChangeLog::append_from`)。 写し 1 件
225〜230 → 116〜118 ns。 借りた record は `change_emit` を持つ間だけ使い、 畳む道はどちらも `change_emit` を持ったまま写してから畳む。

速い状態 (常駐アプリを閉じた Mac、 記録なしの全力で 4 秒 1,900 万件ほど) で 0.37.3 と交互に (`foldstall`、 書き手 1 本の upsert + `commit()`、
表 10 万行、 WAL 64 MiB、 記録 64 MiB、 全力 4 秒、 12 seed、 負荷 2.0〜3.8、 Apple M4 Max):

| | 0.37.3 | 0.37.4 |
|---|---|---|
| 記録ありの書けた数 (中央値) | 1446 万 | 1578 万 (比の中央値 1.096、 1.047〜1.117) |
| 最大の止まり | 5.1〜50.5 ms | 2.8〜3.0 ms |
| 10 ms を越えた止まり | 9 / 12 run で計 72 回 (1,846 ms) | 0 回 |
| 空け作り | 0〜25 回 | 0 回 |
| 書き込み 1 件の p50 / p99 | 167〜208 / 666〜709 ns | 167〜208 / 834〜875 ns |
| 記録なしの書けた数 (中央値) | 1914 万 | 1955 万 (比の中央値 1.006、 揺れの範囲) |

この止まりは書き手が速い時の形 (0.37.3 を切った時の測りで残ったのもこの速さの時)。 測る Mac の常駐アプリが CPU を使い続けると性能コアの
クロックが下がり (3.85 GHz、 閉じると 4.45 GHz)、 この速さが出ない。 各 PR の測りは `scripts/fast-writer-stall-2026-11-01/README.md`。

### Fixed — #268 の警告が、 止まっていない bridge で出ていた (#694、 #695)

#268 の再発を拾う警告 (`sync bridge has returned 0 for N consecutive scans ...`) は、 空の読みが 256 回続き、 30 秒を越え、 WAL の head が
bridge の位置より先にある時に出る。 その episode の始まりと 「鳴らした」 印が、 転送が成立した時にしか戻らなかった。 そのため 30 秒を越える
暇な時間の後、 最初の書き込みを Commit の前に読んだ瞬間 (Commit が入れば次の読みで運ばれる) や、 書かない peer を閉じる時の Commit (120 B)
で、 止まっていないのに鳴った。 → 追いついた読み (head ≤ 位置) で episode を閉じる。 鳴るのは head が先にある読みが 30 秒続いた時だけ。

### #268 の soak (#696)

`crates/enchudb-sync/examples/bridge_soak.rs` (書き続ける peer から pull する peer へ、 配布が止まらず全部届くかを長く回す。 止まり・落ち・
取りこぼし・truncation で exit 1) と、 その結果 `scripts/bridge-soak-2026-11-03/` を置いた。 0.37.3 の後の master で 30 分 × 4 本 (WAL 1 MiB /
256 KiB、 2 万 / 10 万件/秒、 署名あり、 合わせて約 2,000 万回の書き換え・約 3 万周) が全部 0 で、 #268 を閉じた。 出たのは上の偽の警告だけ。

### Tests — 混んだ機械 / coverage でたまに落ちる試験と、 試験が `/tmp` に残す DB

- `fold_copy_tests::an_open_tail_folded_in_place_reaches_the_listener_*` の 2 本: 空け作りの回数を足す前に確かめていた (#684、 #685。 coverage で 1 回)
- `engine::fold_copy_tests` の空け作りを試す 3 本: consumer の別の畳みが先に空けて前提が崩れた (#689、 #690)。 その試験の間だけ consumer の畳みを切る
- `tests/wal_full_fold.rs`: 1 回だけ見る判定が、 背景の consumer の書き出し・bridge・空け作りの途中の値を拾った (#691、 #693。 12 本並べて
  144 回中 5 回)。 満杯を ring の空きでも見る / 一度でも通るかで見る
- 17 本の試験 file が `/tmp/enchudb-{名前}-{pid}-{時刻}` の DB を消さずに増え続けた (#688、 #692)。 試験の終わり (落ちた時も) に消す

### 切る前の確かめ

- 版の比べは上の Performance の表 (#683 の測り)。 記録の無い DB (書き手 1 本) は #686 / #687 の測りでも各 PR の前と揺れの範囲 (比 0.992 /
  1.017)。 書き手 8 本 (dbw)・版を混ぜた sync・上げ下げは今回回していない (変えたのは記録のある DB の道だけで、 形式も同じ)
- 試験: `cargo test --workspace --no-fail-fast` (debug) 1,924 本通過・失敗 0、 ignored 61。 crashsim `--release --test power_loss
  --test changefeed_log_power_loss --test fault_matrix`: 31 + 4 + 8 本通過

## 0.37.3 — 2026-10-31

patch。 on-disk 形式 (oplog v4)・wire 形式は 0.37.2 と同じ。 API は試験用の `Engine::set_wal_fold_on_tick()` (doc(hidden)) が増えただけ。
changefeed の記録のある DB の写しの直し 1 つと、 試験の直し:

- changefeed の記録 (`enable_change_log`) に WAL の record を写す時、 書き出した所で止まらずに WAL の head まで全部を解いていた (#678、 #679)。
  写しの scan の時間が半分ほどになる

**上げる時の注意**:

- 0.37.2 との間は、 上げても下げても何もしなくてよい (file も wire も同じ。 下の 「切る前の確かめ」)
- changefeed の記録のある DB で書き手が全力で速い時 (書き手 1 本で 1 秒 300 万件ほど) は、 区画を埋めるたびの止まりがまだ残る。 0.37.3 で
  回は減るが、 1 回は 20〜65 ms ほど (下の 「切る前の確かめ」。 0.37.2 の節の 「最大 5〜6 ms」 は書き手がもっと遅い時の数)

### Performance — changefeed の記録への写しが、 書き出した所の先の record まで解いていた (#678、 #679)

consumer が WAL の record を記録に写す時 (`OpLog::scan_for_change_log(start, limit, with_tail = false)`)、 `limit` (書き出した所 = checkpoint)
で止まらず、 WAL の head まで全部の record を解いて (crc・decode・署名の範囲の写し) から `limit` で切り捨てていた。 返す物は正しいが、
特に畳む直前の 2 回目の写し (cursor がもう checkpoint に居て写す物が 0 件) は、 書き手が今の区画に積んだ分 (WAL 64 MiB で約 25 万件) を全部
解いて捨てていた。 この写しは畳む前の道 (書き手が新しい区画を埋めると、 古い区画が畳まれるのを待つ) の上にある。

→ `scan_range(start, limit)` で `limit` より先の record を読まない。 `limit` は record の境目なので、 `limit` より前に始まる record は `limit`
までに終わる。 後ろの切り (`limit` 以下の最後の Commit まで) は前のままなので、 返す物は同じ。

全力の書き手 1 本 (`upsert` + `commit()`、 WAL 64 MiB、 listener なし、 開き直して 3 秒書く、 0.37.2 の後の master と交互に、 seed 12 組、 Apple M4 Max):

| | 記録 16 MiB 前 | 記録 16 MiB 後 | 記録 64 MiB 前 | 記録 64 MiB 後 |
|---|---|---|---|---|
| 0 件の写しの scan (中央値) | 10.9 ms | 0.00 ms | 8.4 ms | 0.00 ms |
| 1 run の写しの scan の和 (中央値) | 1028 ms | 552 ms | 845 ms | 466 ms |
| 書き手の最大の止まり (中央値 / 75% 点 / 最大) | 70.5 / 95 / 210 ms | 59.5 / 83 / 179 ms | 45.5 / 79 / 118 ms | 45.5 / 62 / 69 ms |
| 書いた件数 (中央値) | 646.6 万 | 673.9 万 | 511.3 万 | 518.1 万 |

書き手の止まりの差は、 この測りでは読めない (良くなったのは記録 16 MiB で 12 組中 7 組。 両方の版とも 1 回 100〜200 ms の止まりが出る回があり、
畳む時の fsync・I/O の揺れの方が大きい)。 悪くなる向きの差も見えていない。

### Tests — CI でたまに落ちる試験 3 本と、 試験が `/tmp` に残す DB

- `issue450_orphan_group_floor` の 2 本: 同じ process で並んで始まり、 DB の path が同じ µs に同じになって片方が断られるか消された (#671、 #672)。
  path に process の中の通し番号を足した
- `live_members_in_concurrent`: 前提 (書く間に読み手が 10 回より多く読む) が時間に頼っていて、 混んだ機械で読み手が 7〜9 回しか読まなかった
  (#674、 #675)。 書き手が 1,000 回ごとに読み手が進むのを待つ
- coverage (計装した debug build) で前提が外れた 2 本 (#676、 #677): `durable_cut_tests::the_cut_waits_while_a_floor_is_being_written` は満杯の
  状態を作る間に consumer の周期の書き出しが割り込んだ (作る間は consumer を周期の頭で止める)。 `issue388_wal_backpressure` の空け作りを踏む回は、
  書き手が遅いと consumer の周期の畳みが先に古い区画を空けた (その回は `Engine::set_wal_fold_on_tick(false)` で周期の畳みを切る)。 切る印は
  `set_wal_fold_on_switch` の印と同じ 1 byte の bit の欄にした (Engine の並びは変わらない)。 既定の動きは変わらない
- `v10_dir_tests` (engine の単体) が `/tmp/enchu_v10dir_*` に DB と写しを残していた (1 回 87 個・4.47 GiB、 #680、 #681)。 試験の終わり (落ちた時も)
  に消す

### 切る前の確かめ

- 版の比べ (0.37.2 と交互に、 Mac、 電源):
  - changefeed の道 (#679 が変えた所): `foldstall` (`scripts/fold-stall-2026-10-29/`、 書き手 1 本の upsert + `commit()`、 WAL 64 MiB、
    記録 64 MiB、 listener の溜めの上限 4 GiB、 4 秒 × seed 4、 負荷 4.0〜11.6) の形 4 つ × 速さ 2 つ。 記録のある形は全力で書けた数が増え、
    止まりの合計が減った。 changefeed なし・listener だけ・50 万件/秒は揺れの範囲

    | 速さ | 形 | 書けた数 (万) 0.37.2 → 0.37.3 | 最大 (ms) | 10 ms 超えの計 (ms) | 空け作り |
    |---|---|---|---|---|---|
    | 全力 | changefeed なし | 1664〜1907 → 1646〜1864 | 2.8〜3.0 → 2.8〜5.1 | 0 → 0 | 0 → 0 |
    | 全力 | 記録 | 1136〜1244 → **1225〜1381** | 30.7〜45.9 → 18.2〜65.3 | 314〜535 → **18〜135** | 19〜22 → **1〜12** |
    | 全力 | 記録 + 何もしない listener | 978〜1128 → **1215〜1321** | 34.5〜75.1 → 6.0〜40.9 | 602〜879 → **0〜272** | 17〜22 → 0〜20 |
    | 全力 | listener だけ | 1395〜1677 → 1442〜1647 | 3.0 → 2.8〜3.0 | 0 → 0 | 0 → 0 |
    | 50 万件/秒 | 4 つとも | 200 → 200 | 2.8〜3.8 ms で同じ | 0 → 0 | 0 → 0 |

  - この測りの時は書き手が 0.37.2 の節の測りより速く (changefeed なしで 4 秒 1650〜1900 万件、 0.37.2 の節は 1150〜1280 万件)、 記録のある
    全力では **0.37.2 でも区画を埋めるたびに止まった** (4 秒で空け作り 19〜22 回、 10 ms を越えた止まり 17〜23 回、 最大 31〜46 ms。
    0.37.2 の節の 「最大 5〜6 ms」 は書き手がもっと遅い時の数)。 0.37.3 は 10 ms を越えた止まりが 1〜6 回に減るが、 最大は 18〜65 ms で
    同じ程度 (4 seed 中 3 つで 0.37.2 より長い)
  - changefeed なしの全力は、 seed を足すと 0.37.3 が 2% ほど少なかった (seed 12 組の比の中央値 0.975〜0.98)。 #679 が変えた道はこの形では
    呼ばれない (記録への写しは記録がある時だけ)。 段ごとに組むと差は #679 の段に出るが、 関数とループの頭を 64 B に揃えて組むと向きが
    逆になる (比の中央値 1.013) ので、 機械語の並びの差と見た。 製品のコードが同じで置き場所の path だけ違う組でも中央値 0.990 (0.96〜1.05)
  - WAL ありの書き手 (dbw の enchu-oplog、 changefeed なし、 社員 100 万人、 WAL 64 MiB、 負荷 3.5〜9.4): 書き手 1 本は seed 12 組の比の
    中央値 1.009 倍 (0.985〜1.10)、 版ごとの最速どうし 1.02 倍。 書き手 8 本は 6 組の中央値 0.993 倍 (0.92〜1.23)、 最速どうし 0.985 倍。
    答え合わせの崩れ 0
- 版を混ぜた sync (2 台 + relay、 A / B / relay の版の 8 通り): 8 通りとも 2 台の答えが同じで、 拒否・落ちは 0
- 上げ下げ: 0.37.2 が書いた DB を 0.37.3 で、 0.37.3 が書いた DB を 0.37.2 で開くと、 どちらもそのまま読めて答えが同じ (oplog は v4 のまま)
- 試験: `cargo test --workspace --no-fail-fast` (debug) 1,921 本通過・失敗 0、 ignored 61。 crashsim `--release --test power_loss
  --test changefeed_log_power_loss --test fault_matrix`: 31 + 2 + 8 本通過

## 0.37.2 — 2026-10-30

patch。 on-disk 形式 (oplog v4)・wire 形式は 0.37.1 と同じ。 API は `enchudb-oplog` の `OpLog::set_switch_hook()` と、 試験用の
`Engine::set_wal_fold_on_switch()` (doc(hidden)) が増えただけ。 0.37 の 2 区画の WAL の直し 2 つ:

- changefeed の記録 (`enable_change_log`) のある DB で、 全力の書き手が WAL の区画を埋めるたびに止まっていた (#667、 #668)。 0.37.1 の
  注意に書いた 「1 回 50 ms ほど」 は WAL 64 MiB の数で、 256 MiB では 1 回 200〜500 ms だった。 最大の止まりが WAL 64 MiB で
  62〜265 → 5〜6 ms、 256 MiB で 225〜447 → 12〜20 ms
- 電源断の後に開くと、 開いた後の書き込みが WAL から読めないことがあった (#669、 #670。 0.37.0 から)。 区画を移った直後の電源断で、
  古い区画の閉じの Commit が header (head) だけ届いて中身が届かなかった像。 本体には当たるが、 WAL を読む道 (sync の bridge・changefeed の
  記録・`audit`・次に開いた時の再生) が読めない record で止まって届かなかった

**上げる時の注意**:

- 0.37.1 との間は、 上げても下げても何もしなくてよい (file も wire も同じ。 下の 「切る前の確かめ」)
- #669 の直しは、 開く時の再生が止まった所で WAL を切る。 0.37.1 以前でこの像を開いて書き、 その後の書き出しで checkpoint が読めない record の
  先へ進んだ DB は、 0.37.2 で開いても切らない

### Performance — changefeed の記録のある DB で、 全力の書き手が WAL の区画を埋めるたびに止まった (#667、 #668)

0.37.1 (#664) で写しを `append_lock` の外へ出した後も、 全力の書き手 (1 件 p50 約 0.3 µs) は区画を埋めるたびに止まった。 写し 1 件
約 0.65 µs が書き手より遅く、 書き手が新しい区画を埋める方が古い区画を写し終えるより速かった。 段ごとに測ると (WAL 256 MiB で 1 回の
畳みの写し約 99 万件)、 WAL を読む 81〜184 ms・符号化 72〜106 ms・記録に足す 500〜660 ms で、 その 7 割ほどが FNV-1a (1 byte ずつの
掛け算の連鎖): 記録が捨てる古い entry の中身の crc と、 新しい entry の crc。

- **記録が古い entry を捨てる時は中身の crc を取らない** (`ChangeLog::dropped_at`)。 捨てるのに要るのは header の番号と長さだけで、
  長さが壊れていないかは次の entry の番号が 1 つ先かで確かめる (壊れていれば前と同じく、 それより古い entry を全部捨てる)。 捨てる最後の
  1 件 (次が今回置く entry) だけは今まで通り crc で見る
- **新しい entry の crc を、 1 回に 4096 件以上置く時は rayon で並べて取る** (native だけ)。 形式は変えない
- **書き手が区画を移ったら consumer を起こし、 100 ms を待たずに書き出して古い区画を畳む** (`OpLog::set_switch_hook`)。 写しを速くしても
  WAL 64 MiB では、 consumer の tick (仕事込みで 200〜430 ms 間隔) の間に書き手が次の区画も埋め、 空け作りが区画 1 つ分を 1 回で写して
  いた。 空け作り (`make_wal_room`) は通さない (畳めなかった試しが `wal_room_blocked` に数えられ、 空きを待つ書き手を諦めさせうるので)
- **記録がある時は、 tick ごとに書き出した所まで写す** (畳めるかによらず。 前は listener が居なければ畳む時しか写さなかった)

書き手 1 本が upsert を回し続け、 1 件ごとの `commit()` の時間を取る (表 10 万行、 記録 64 MiB、 全力、 4 秒 × seed 3 つ、 Apple M4 Max、
release、 `scripts/change-log-copy-2026-10-29/`):

| WAL | 版 | 書けた数 (万) | 最大 | 10 ms 超えの計 (4 秒) | 空け作り |
|---|---|---|---|---|---|
| 64 MiB | 0.37.1 | 691〜715 | 62〜265 ms | 1.37〜1.63 秒 | 13〜14 回 |
| 64 MiB | 0.37.2 | **976〜1004** | **5.3〜5.7 ms** | **0** | 0 |
| 256 MiB | 0.37.1 | 726〜777 | 225〜447 ms | 1.29〜1.44 秒 | 3 回 |
| 256 MiB | 0.37.2 | **1018〜1076** | **12〜20 ms** | **0.03〜0.08 秒** | 0〜1 回 |

0.37.1 の表の形 (WAL 64 MiB、 0.37.1 と交互に):

| 速さ | 形 | 書けた数 (万) 0.37.1 → 0.37.2 | 最大 0.37.1 → 0.37.2 | 10 ms 超えの計 0.37.1 → 0.37.2 |
|---|---|---|---|---|
| 全力 | changefeed なし | 1150〜1273 → 1165〜1277 | 7.7〜10.2 → 3.0〜3.1 ms | 0〜10 ms → 0 |
| 全力 | 記録 | 691〜702 → **939〜966** | 63〜90 → **5.9〜8.0 ms** | 1.19〜1.41 秒 → **0** |
| 全力 | 記録 + 何もしない listener | 630〜643 → 888〜936 | 75〜89 → 5.6〜29 ms | 1.51〜1.59 秒 → 0〜96 ms |
| 全力 | listener だけ | 933〜981 → 1014〜1091 | 51 → 3.0 ms | 0.24〜0.44 秒 → 0 |
| 50 万件/秒 | 4 つとも | 200 → 200 | 2.9〜3.7 ms で同じ | 0 → 0 |

50 万件/秒・記録ありの p99 は 0.37.1 1291〜1417 ns、 0.37.2 1375〜1417 ns (中央値 1333 → 1396 ns、 揺れの範囲と重なる)。 tick ごとに
写す (4 つ目) は WAL 64 MiB で書けた数を約 4% 減らすが、 256 MiB の止まりを 1/2〜1/3 にするので入れた。

### Fixed — 電源断の後に開くと、 開いた後の書き込みが WAL から読めないことがあった (#669、 #670)

区画を移る時、 書き手は古い区画の終わりに閉じの Commit を置いてから、 古い区画の header の page だけを書き出す (0.37.1 の #665、
`sync_half_header`)。 その直後に電源が落ちると、 header の head は閉じの Commit の後ろを指すのに、 閉じの Commit の中身 (別の page) は
届いていない像ができる。 開くと再生は閉じの Commit で正しく止まる (その手前の閉じていない group も当てる) が、 head は header の値のままで:

- 区画に空きがあれば (入らない大きな record で移った時)、 開いた後の書き込みは届かなかった閉じの Commit の後ろに積まれ、 WAL を読む道
  (`iter_committed`・changefeed の記録への写し・sync の bridge・`audit`・次に開いた時の再生) が届かなかった
- 空きが無ければ新しい区画に積まれるが、 古い区画の読みが閉じの Commit で止まるので、 その手前の group は閉じていない扱いのまま、 古い
  区画を畳む時に初めて changefeed の記録に写った

→ 開く時 (`OpLog::drop_records_after_a_hole`、 engine が再生の直後に呼ぶ)、 checkpoint から読んで止まったら、 止まった区画の head・
書き終えた所・checkpoint を読めた所 (最後に読めた record の終端。 再生で当てた閉じていない末尾を含む) まで戻して fsync する。 戻した後の
最初の Commit がその group を閉じる。 古い区画で止まった時は、 今まで通り新しい区画を畳む (#663)。

#668 の CI (Linux) で `changefeed_log_power_loss` (像 60 枚) が 3〜6 枚この形で落ちて見つかった (#668 で区画を移った直後に畳むように
なったので、 再生した直後に記録が進んで listener が外れた)。 #668 と #670 を合わせた tree は Linux (Docker の `rust:1-bookworm`) で
10 回とも通る (#668 だけでは 6 回中 4 回落ちた)。

### Tests

- `change_log` の単体: 捨てる時に中身を見ず、 長さの壊れは拾う (`dropping_skips_the_body_but_catches_a_damaged_length`)、 1 回に 6000 件
  置いて並べた crc で読み戻す (`entries_of_a_large_append_read_back_with_parallel_crcs`)。 oplog の単体 `the_switch_hook_runs_once_per_switch`
- oplog の単体 `a_torn_closing_commit_is_trimmed_on_open` (file を書き換えて閉じの Commit の頭を 0 にした像) と、 電源断の模擬
  `writes_after_a_torn_closing_commit_are_read_from_the_wal` (sync の DB、 区画を移った直後の Lost の像を開いて書き、 audit と sync の
  配る分にある)
- 区画を移った直後の畳みで前提が外れた試験 (2 区画の WAL で満杯の状態を手で作るもの) は `set_wal_fold_on_switch(false)` で元の前提の
  まま試す。 `issue388` は既定のままの 1 回 (前提は 「区画を 4 回以上移った」) も足した
- `changefeed_log_power_loss` の再生に、 足りない時だけ段ごとの WAL の位置と記録の範囲を出す診断
- 変異 (`scripts/mutate.py`): #668 は 8 本中 4 本が落ち、 残る 4 本は守りの確かめ 1 本と時の取り方だけの 3 本 (効き目は上の表)。 #670 は
  6 本中 4 本が落ち、 残る 2 本は守り (`scripts/torn-tail-2026-10-30/README.md`)

### 切る前の確かめ

- 版の比べ: 変えたのは consumer の動く時・changefeed の記録・開く時だけなので、 WAL を使わない道の nq / w1 / relw は回していない。 WAL ありの
  書き手 (dbw の enchu-oplog、 changefeed なし、 社員 100 万人、 WAL 64 MiB、 0.37.1 と交互に、 Mac、 電源、 負荷 6.8〜9.6): 書き手 1 本は
  seed 12 組の比 (0.37.2 / 0.37.1) の中央値 1.08 倍 (1.04〜1.15)、 版ごとの最速どうし 1.07 倍 (5.46 vs 5.13 M 回/秒)。 書き手 8 本は 6 組の
  中央値 1.09 倍 (1.07〜1.10)、 最速どうし 1.09 倍。 区画を移るたびに古い区画を畳むので、 空きを待つ書き手が減った。 答え合わせの崩れ 0
- 版を混ぜた sync (2 台 + relay、 A / B / relay の版の 8 通り): 8 通りとも 2 台の答えが同じで、 拒否・落ちは 0
- 上げ下げ: 0.37.1 が書いた DB を 0.37.2 で、 0.37.2 が書いた DB を 0.37.1 で開くと、 どちらもそのまま読めて答えが同じ (oplog は v4 のまま)
- 試験: `cargo test --workspace --no-fail-fast` (debug) 1,920 本通過・失敗 0、 ignored 61。 crashsim `--release --test power_loss
  --test changefeed_log_power_loss --test fault_matrix`: 31 + 2 + 8 本通過

## 0.37.1 — 2026-10-29

patch。 on-disk 形式 (oplog v4)・wire 形式は 0.37.0 と同じ。 API は `enchudb-oplog` の `OpLog::written_head()` /
`drop_records_after_a_hole()` / `iter_from_with_tail_upto()` が増えただけ。 0.37.0 の 2 区画の WAL の直し 2 つ:

- changefeed (記録 `enable_change_log` / listener) のある DB では、 WAL の区画を畳むたびに書き手が止まっていた (#662、 #664)。 0.37.0 の
  「畳む間も書き手を止めない」 は changefeed の無い DB でしか効いていなかった。 書き手 1 本が 1 秒に 50 万件書く時の最大の止まりが
  144〜216 → 3〜5 ms
- 電源断の後に開くと、 changefeed の記録の続きが崩れていた (#663、 #665)。 原因は changefeed だけでなく WAL の側にあった (区画を移った後の
  古い区画の header、 開く時の再生の穴の後の record、 書いている最中の record を覆う checkpoint)。 0.37.0 では電源断の試験 9 回が
  9 回とも落ち、 0.37.1 では 60 回とも通る

**上げる時の注意**:

- 0.37.0 との間は、 上げても下げても何もしなくてよい (file も wire も同じ。 下の 「切る前の確かめ」)
- 0.37.0 の時に電源断を経て、 既に changefeed の記録 (`changefeed.seg`) に入った食い違い (同じ record が 2 度 / 間が飛ぶ / 本体に無い値) は、
  0.37.1 で開いても直さない。 0.37.0 で電源断の後にまだ開いていない DB を 0.37.1 で開くと、 下の Fixed の 2 (穴の後の新しい区画を捨てる) は
  効くが、 1 (古い区画の header が古いまま届いた像) は 0.37.0 が書いた形なので、 読みは今まで通り間を飛ばす
- 書き手が全力の時 (1 本で 1 秒に約 300 万件) は、 記録のある DB で今も 1 回 50 ms ほど止まる。 記録への写し (1 件約 1 µs) が書き手より
  遅く、 写し終えるまで区画が空かない (lock の下で写しているのではない)。 この release では変えていない

### Performance — changefeed のある DB で、 WAL の区画を畳むたびに書き手が止まった (#662、 #664)

畳む 2 つの道 (consumer の 100 ms ごとの書き出しの後の `try_fold_with_changes` と、 空きが 1/4 を切った時の空け作り `make_wal_room_inner`) は、
どちらも `append_lock` の下 (`try_reset_if` の述語) で changefeed の写し (`spill_changes_for_fold`) を呼び、 cursor から **今の区画の head まで
全部** を写していた。 記録のある DB は changefeed.seg に、 listener だけの DB は溜め (`WireRecord`) に。 その間、 WAL に書く書き手は全員待った。
listener が居ない記録の cursor は畳む時しか進まないので、 1 回で古い区画の全部 + 今の区画の全部を写した。 この写しは checkpoint を見ないので、
今の区画の書き出す前の record まで記録に番号を振っていた (電源断で 「記録にあって WAL に無い」 record になる、 #663 の 「重なる」 形)。

- **畳む前に lock の外で写す** (`move_changes_before_fold`、 `change_emit` を持ったまま。 書き手の道は `change_emit` を取らない)。 記録には
  書き出した所までの Commit で閉じた group、 溜めには Commit で閉じた record。 100 ms ごとの書き出しの後は checkpoint まで、 空け作り
  (sync の表の無い DB が書き出してすぐ畳む形) は書き出しが返った直後 (`checkpoint_and_reset` の `sync` の中) に書き出した head まで。
  1 区画の形はここも lock の下 (書き出してから畳むまで append を止める形のまま)
- **lock の下では、 畳む区画の終わり (`through`) まで届いたかを見る**。 古い区画は移る時に閉じの Commit を置いた後は誰も書き足さないので、
  先の写しで読み切れる。 届いていない時 (今の区画をその場で畳む時の閉じていない末尾 / 先の写しで記録に書けなかった時) だけ、 閉じていない
  末尾も含めて写す
- **lock の下の写しは `through` まで** (WAL の読みに上限の位置: `OpLog::scan_range` / `iter_from_with_tail_upto`)。 今の区画の record は
  畳んでも WAL に残るので、 後で配る道が書き出した後に写す

書き手 1 本が upsert を回し続け、 1 件ごとの `commit()` の時間を取る (表 10 万行、 WAL 64 MiB、 記録 64 MiB、 4 秒)。 0.37.0 と交互に seed 3 つ、
Apple M4 Max、 release、 負荷 4.6〜12.7 (`scripts/fold-stall-2026-10-29/`):

| 速さ | 形 | 書けた数 (万) 0.37.0 → 0.37.1 | 最大 0.37.0 → 0.37.1 | 10 ms 超えの計 0.37.0 → 0.37.1 |
|---|---|---|---|---|
| 50 万件/秒 | 記録 | 198〜200 → 200 | 144〜216 ms → **3.0〜5.1 ms** | 0.87〜1.29 秒 → **0** |
| 50 万件/秒 | 記録 + 何もしない listener | 199〜200 → 200 | 30〜32 ms → 3.0〜12.4 ms | 0.20〜0.22 秒 → 0〜12 ms |
| 50 万件/秒 | listener だけ | 200 → 200 | 6.9〜12.8 ms → 2.9〜7.5 ms | 0〜22 ms → 0 |
| 全力 | 記録 | 419〜451 → **691〜710** | 169〜268 ms → **51〜54 ms** | 2.25〜2.39 秒 → **1.14〜1.15 秒** |
| 全力 | 記録 + 何もしない listener | 438〜444 → 617〜641 | 159〜181 ms → 78〜130 ms | 2.33〜2.36 秒 → 1.37〜1.47 秒 |
| 全力 | listener だけ | 763〜848 → 602〜958 | 44 ms → 29〜39 ms | 0.82〜0.88 秒 → 0.19〜0.30 秒 |
| 全力 | changefeed なし | 888〜1104 → 914〜1063 | 7.1〜7.4 ms → 6.1〜7.9 ms | 0 → 0 |

listener だけの形は、 溜めの上限を 4 GiB にして測った (既定の 64 MiB だと、 書き手が全力の時は最初に畳んだ時に越えて listener が外され、
その後は止まらない)。 p99 は両版とも 0.8〜4.4 µs で変わらない。 畳む時の WAL 全体の fsync (`sync_on_reset`、 lock の下) を header の page
だけにする試しは、 止まりの計が約 1 割減って最大は変わらなかったので入れていない。

### Fixed — 2 区画の WAL の電源断の後、 changefeed の記録の続きが崩れた (#663、 #665)

`changefeed_log_power_loss` (CI で回していなかった) の合わない像を開かずに読み (区画の header と record の周の印)、 形ごとに元を探した。
「重なる」 形は上の #664 で消えた。 残りの 3 つは WAL の側の誤り:

1. **区画を移った後、 古い区画の header が古いまま届く像で、 読みが穴を飛ばした**。 古い区画の header (head) は、 移った後に書き出すまで
   page cache にしか無い。 古い区画の終わりの record が届かず新しい区画の record が届いた像 (OS が先に書いた page) では、 開いた後の読みが
   古い区画を前の head で読み終え、 新しい区画へ進んで間を飛ばした (再生も同じ)。 → 区画を移る時、 新しい区画に書く前に古い区画の header の
   page を書き出す (`OpLog::sync_half_header`、 `switch_locked` の中。 区画の頭は 16 KiB にそろっているので 16 KiB を msync)
2. **開く時の再生が古い区画の穴で止まっても、 穴の後の新しい区画の record が残った**。 再生は正しく穴で止まる (前だけを当てる) が、 新しい
   区画の record (本体に当てていない) は WAL に残り、 開いた後に古い区画を畳むと読めるようになって changefeed の記録に入った。 sync の
   bridge と `audit()` も同じ WAL を読むので、 同じ record を受けうる (試験で確かめたのは changefeed)。 1 区画の時は穴の後の record も同じ
   区画にあり、 その場で畳まれて消えた。 → 開く時、 再生が古い区画の途中で止まり新しい区画に record があれば、 新しい区画を畳む
   (`OpLog::drop_records_after_a_hole`、 engine の 2 つの開く道の再生の直後)。 古い区画を全部書き出してあれば (再生が新しい区画から
   始まれば) 捨てない
3. **checkpoint が書いている最中の record を覆った** (1 区画の頃からの形)。 consumer の tick・閉じる時・`oplog_sync`・空け作りは、 書き出し
   (fsync) の前に `wal.head()` を取って checkpoint に渡していた。 append は場所を取って head を進めてから中身を書くので、 head は書いている
   最中の 1 件を含みうる。 fsync がその中身を写す前だと、 書き出していない record を checkpoint が覆い、 記録に写した。 → 書き終えた所
   (`OpLog::written_head`) で取る

試験の側も 1 つ直した: 再生 (`replay`) は記録の最古の番号から listener を付けてから `oplog_sync` を呼んでいた。 一周した記録では、 再生した
末尾の group を写す Commit で最古の番号が押し出されて listener が外れ、 0 件を受けた (0.37.0 でも出ていた)。

`changefeed_log_power_loss` (2 本、 像 60 枚ずつ、 Apple M4 Max、 release) を回した数:

| 版 | 回 | 2 本とも通った回 |
|---|---|---|
| 0.36.2 | 15 | 15 |
| 0.37.0 | 9 | 0 |
| 0.37.1 | 60 | **60** |

3 は確率でしか当たらない (書いている最中の 1 件を fsync が写す前に覆う窓): head で取ると 30 回中 2 回 1 件ずれて落ち、 書き終えた所で取ると
60 回とも通った。

1 の値段は区画を移るたびに 16 KiB の msync を 1 回 (append の lock の下)。 区画を 1 秒に約 650 回移る 1 MiB の WAL で書き手 1 本が全力で
upsert しても、 書けた数・p50・p99 は揺れの中 (#665 の本文)。

### Tests

- engine の単体 `fold_copy_tests` (test 用の割り込み点 `change_copy_hook` = 記録 / 溜めに写し始める所): 写している間に別の thread が WAL に
  積めるか (記録 / 溜め × 100 ms ごとの書き出しの後 / 空け作り、 4 本。 lock の下で写す形では積めずに落ちる)、 1 区画の WAL でその場で畳んだ
  閉じていない末尾が listener に届く (記録 / 溜め、 前から試験の無かった道)、 畳む時に書き出す前の record に番号を振らない (100 ms ごと /
  空け作り)
- oplog の単体: 上限つきの読み (`copies_for_a_fold_stop_at_the_end_of_the_old_half`、 区画の途中の上限も)、 古い区画の途中の穴で新しい区画を
  捨てる / 穴が無い・書き出し済みなら捨てない (`a_hole_in_the_old_half_drops_the_new_half_on_open`)
- 電源断の模擬 (`power_loss.rs`) に `switching_wal_halves_writes_out_the_old_header_first` (区画を移った後の書き出し済みの page だけの像で、
  古い区画の header が最後の head を持つ)
- CI の crashsim の段に `--test changefeed_log_power_loss` を足した
- 変異 (`scripts/mutate.py`): #664 は 18 本のうち 12 本が落ち、 残る 6 本は等価 (理由は #664 の本文)。 #665 は 5 本とも落ちる

### 切る前の確かめ

- 版の比べ: 変えたのは WAL を畳む道・区画を移る所・開く時・書き出しの前に読む位置だけなので、 WAL を使わない道の nq / w1 / relw は
  回していない。 WAL ありの書き手 (dbw の enchu-oplog、 社員 100 万人、 WAL 64 MiB、 0.37.0 と交互に seed 1〜6、 Mac、 電源): 書き手 1 本は seed 18 組の比 (0.37.1 / 0.37.0) の中央値 1.00 倍 (0.86〜1.07。 0.37.0 の側だけ 1.6 M 回/秒に落ちた 1 組を除く)、 版ごとの
  最速どうし 0.99 倍 (4.97 vs 5.01 M 回/秒)。 書き手 8 本は 6 組の中央値 1.00 倍 (0.86〜1.17)、 最速どうし 1.01 倍。 同じ機械で別の仕事が
  走っていて負荷 7〜12 で、 組ごとの揺れが大きい。 書き手の道で変わったのは区画を移る時の 16 KiB の msync だけ。 答え合わせの崩れ 0
- 版を混ぜた sync (2 台 + relay、 A / B / relay の版の 8 通り): 8 通りとも 2 台の答えが同じで、 拒否・落ちは 0
- 上げ下げ: 0.37.0 が書いた DB を 0.37.1 で、 0.37.1 が書いた DB を 0.37.0 で開くと、 どちらもそのまま読めて答えが同じ (oplog は v4 のまま)

## 0.37.0 — 2026-10-26

minor。 oplog (WAL) の file の形が v4 になる (0.36 以前の binary で開けない)。 WAL を 2 つの区画に分けて交互に使い、 WAL が埋まって
空きを作る間も書き手を止めない (#388 の空き作り、 #660)。 msync を 1 回 5 ms 遅らせた Linux で、 Tag 16 列の表の commit の p99.9 が
158〜183 → 19〜22 ms。 sync の配り方・wire 形式・本体の file の形は 0.36.2 と同じ。

**上げる時の注意**:

- oplog の file v4 は 0.36 以前の binary で開けない (`WAL version 4 unsupported`)。 下げるには、 きれいに閉じてから `{db}/oplog` を消す
  (閉じた時点で中身は全部本体に当たっている。 v3 の時と同じ)。 0.36 の v3 の file はそのまま開けて 1 区画のまま読み書きし、 最初に畳む時に
  v4 になる。 32 KiB 未満の WAL は今までどおり v3 の 1 区画
- **1 件の record の上限が WAL の半分になる** (1 区画の大きさ)。 `Engine::create` / `open` の既定の 16 MiB の WAL で 8 MiB を越える 1 件の `content()` / Leaf の値は
  `FaultKind::WalSpace` (schema は `WriteRejected`) で断る (前は WAL 全体の大きさまで載った)。 画像などの大きな bytes は BlobStore へ
- WAL の中の位置の形が `(周 << 32) | 区画の中の offset` になる (`enchudb_oplog::oplog::wal_pos` / `wal_pos_lap` / `wal_pos_offset`):
  `OpLog::head()` / `checkpoint()`、 `Engine::oplog_head()` / `oplog_checkpoint()` / `sync_ops_bridge_offset()`、 `EngineStats::oplog_head` /
  `oplog_checkpoint`。 大小は積んだ順のまま。 byte の差を取っていた所は `OpLog::usage()` / `EngineStats::oplog_lag_bytes`、 「WAL が空か」 は
  `head() == HEADER_SIZE` でなく `OpLog::is_empty()`
- この crate を直に使う時: `OpLog::try_reset_if` / `checkpoint_and_reset` の述語が、 畳む区画の終わりの位置を受け取る
  (`FnOnce(u64) -> bool`、 `checkpoint_and_reset` は `FnMut`)。 `OPLOG_FILE_VERSION` は 4 (1 区画の版は `OPLOG_FILE_VERSION_V3`)
- 0.35 以前の binary が作った 4 GiB 以上の WAL (v2) は開かない (位置が区画の中の offset を 32 bit に置く)。 前の版できれいに閉じてから
  `{db}/oplog` を消す
- sync の wire 形式・本体の file・bootstrap (packed は oplog を含まない) は 0.36.2 と同じ。 0.36.2 の peer / relay と混ぜて sync してよい
- 新しい観測: `Engine::wal_switches()` / `OpLog::switches()` (区画を移った回数)、 `OpLog::two_halves()` / `half_capacity()` / `is_empty()`

### Performance — WAL が埋まるたびに、 書き出しの間 WAL に書く書き手が全員止まった (#388 の空き作り、 #660)

WAL は 1 本の決まった大きさの file で、 全部が本体に届いた時に丸ごと先頭へ巻き戻す (畳む) しかなかった。 書き手が休まず書くと、
書き出した直後に次の record が入るので畳める瞬間が来ない。 空きが 1/4 を切ると consumer が append を止めて全部を書き出してから畳んで
いた (0.29.2 の #388)。 その間、 WAL に書く書き手は全員待つ。 msync の遅いディスクでは 1 回 170〜190 ms 止まった (#656 の bench で
9.5 秒ごと、 0.30 にも同じ待ち)。

file を 2 つの区画に分ける (区画 = capacity / 2 を 16 KiB に切り下げ)。 書き手は今の区画が埋まると、 開いている group を閉じの Commit で
閉じてもう一方の区画へ移る。 移った後の古い区画には誰も書き足さないので、 consumer は書き出しを append を止めずに済ませて古い区画を
畳む。 書き手が待つのは、 もう一方をまだ畳めていないのに今の区画も埋まった時だけ (書き出しが書く速さに追いつかない / sync の bridge が
読み切っていない)。 周 (lap、 #608) は 2 つの区画を通して 1 本の数で、 大きい方が新しい。 どちらが今の区画かは保存せず、 開く時に header の
周から決める (record のある区画のうち周の新しい方。 再生は古い区画から)。 開いた後に置く周は header の最大の 16 先 (前の process が置いて
header の届かなかった周を使い直さない)。 畳む判定は区画の終わりまで、 sync の DB は本体の書き出しが届かせた bridge の位置が区画の終わりを
越えた時 (#440 を位置で見る。 写した行の数は、 書き続ける間は追いつかない)。

#656 の bench (書き手 24 本 × 毎秒 50 件 × 20 秒、 WAL 64 MiB)、 Docker の ext4、 msync / fsync を 1 回 5 ms 遅らせる shim、 0.36.2 と交互に
3 回 (回ごとの最小〜最大、 ms):

| 表 | 0.36.2 p99 | 0.37.0 p99 | 0.36.2 p99.9 | 0.37.0 p99.9 | 0.36.2 最大 | 0.37.0 最大 |
|---|---|---|---|---|---|---|
| wide (Tag 16 列) | 10.6〜14.5 | 9.5〜12.7 | 158.1〜182.9 | **19.1〜22.0** | 162.3〜185.8 | **21.3〜47.4** |
| tagged (Tag 4 + Leaf 1) | 12.5〜15.6 | 13.9〜18.2 | 18.8〜38.3 | 18.9〜39.1 | 19.7〜42.1 | 26.9〜49.6 |
| plain (Number 3 列) | 0.38〜0.63 | 0.46〜0.63 | 1.7〜2.2 | 1.8〜2.1 | 3.0〜4.0 | 6.4〜21.2 |

tagged / plain は 20 秒の間に空き作りも区画の切り替えも起きない (plain の最大は回ごとに揺れる。 その前の 3 回は 0.37.0 3.6〜11.3 / 0.36.2
2.2〜8.6)。 WAL ありの書き込みの速さ (dbw の enchu-oplog、 社員 100 万人、 Mac、 交互に seed 1〜6): 書き手 1 本 1.003 倍、 8 本 1.070 倍。
oplog だけの bench (`lane_bench`、 書き手 8 本) は 1.17〜1.22 倍、 書き手 1 本は 0.94〜0.98 倍 (1 件 0.6〜1.6 ns、 dbw では見えない)。

0.36.2 との版の比べ (Mac、 電源、 2 版を交互に、 答え合わせの崩れ 0。 同じ機械で別の build が走っていて負荷 4.5〜10。 nq / w1 / relw は
どれも WAL を使わない道): nq の読み 32 種類は中央値 1.02 倍、 書き込みは insert / update とも 0.99 倍。 0.95 倍を切った 3 種類のうち
`churn/c_eq` / `static/c_in` は seed を 6 つ足すと 0.99 / 0.96 倍に戻り、 残った `churn/f_eq_rng` (9 seed で 0.90 倍) は 2 版とも関数を
64 B にそろえて組むと 0.97 倍 (最速は 21.6 µs で同じ) = コードの置き場所の差。 w1 (書き手 1 / 8 本 × 購読 3 種) は 0.96〜1.02 倍。
書き手 8 本の購読なし / 社員単位の購読が最初 0.90 / 0.93 倍 (1 回 25 ms) だったので、 1 回を 10 倍にして交互に回し直すと 1.005 倍
(6 回) / 0.98 倍 (16 回、 版ごとの中央値 45.5 vs 45.7 M ops/s)。 relw (社員の表 100 万行に混ぜた書き込みと読み) は最初の 3 回が
0.74〜0.97 倍だったが、 遅かった回は途中で別の build が始まり、 5 秒ごとの速さが回の最速の 0.16〜0.29 倍まで落ちていた。 回ごとの
最速の 5 秒の比は 1.03 倍 (3 回) / 1.01 倍 (もう 6 回)、 全体の最速どうし 91.2 万 vs 89.6 万 ops/s。

版を混ぜた sync (2 台 + relay、 書き込み・書き換え・削除を 2 台で交互に、 A / B / relay の版の 8 通り): 8 通りとも 2 台の答えが同じで、
拒否・落ちは 0。 上げ下げ: 0.36.2 が書いた DB (oplog v3) を 0.37.0 で開くとそのまま読めて、 閉じた後は v4。 0.37.0 が書いた DB を
0.36.2 で開くと `WAL version 4 unsupported (expected 3 or 2)` で断り、 `{db}/oplog` を消すと開けて答えも同じ (oplog は v3 で作り直され、
また 0.37.0 で開くと v4 になる)。

### Changed — WAL が満杯で閉じの Commit が入らなかった group (#450)

1 区画の形では、 閉じの Commit が入らなかった group (孤児) を満杯の死区間で畳む時に、 その write の floor を上げて相手に bootstrap で取り直させる
(#450、 今までどおり)。 2 区画の形では、 次の Commit がもう一方の区画に入って group を閉じるので孤児にならず、 普通の差分で届く (floor を
上げない)。 区画を移る時に閉じの Commit が入らなければ (閉じの Commit の分の空きは今も残すので、 test の API でしか起きない)、 閉じずに移り、
読み手は group を区画をまたいで読む。

### Tests

- oplog の単体 11 本: 切り替えと 2 区画を積んだ順に読む、 古い区画だけを畳む・今の区画をその場で畳む、 両方の区画に record がある時の
  開き直し (古い区画から再生、 周を飛ばす)、 畳んだ区画を指す位置から読む、 v3 → v4、 小さい WAL は v3、 区画より大きい 1 件、 両方が満杯の
  時だけ載らない、 配り済みの印の位置から区画をまたいで読む、 書き手 4 本 + 読み手 + 畳む係を並べて全部の record が 1 回ずつ届く、 読み手が
  2 つの区画の終端を読む間の切り替え (hook: 前は古い区画の残りを飛ばした)、 書き出しの最中の切り替え (前は畳めず、 空きを待つ書き手が書き込みを
  断った)
- loom `tests/loom_wal_halves.rs` (CI の loom の段): 新しい区画の終端を先に読めば古い区画の残りを飛ばさない。 古い区画を先に読む形・Relaxed の
  形の対照は loom が窓を見つける
- 電源断の模擬 (crashsim) に 3 本: 小さい WAL (1 区画 64 KiB / 128 KiB) で書いている間に区画を何十回も切り替える oplog の書き込み (像 71〜78 枚)
  と sync の書き込み (像 169 枚)、 本体の書き出しの後に bridge が写した行では畳まない (hook `Phase::WrittenOut`)
- sync: `issue450_orphan_group_floor` を 1 区画の形 (#450) と 2 区画の形 (孤児にならず普通に届く) の 2 本に
- 試験の前提を 2 区画に合わせた: 「head が 32 に戻った = 畳んだ」 → `is_empty` / `wal_pos_offset`、 ちょうどの残りまで埋める試験は先に B へ
  移る、 1 区画の道 (空き作りのやり直し・死区間・#450) を試す試験は 24 KiB の WAL
- 変異 6 本 (読み手が古い区画の終端を先に読む / 書き出し中に移っても書き出し直さない / 空の新しい区画の頭へ位置を進める / 書き出した bridge の
  位置で畳まない / bridge の位置を書き出しの後に読む / 畳む区画の行がまだでも書き出さない) は全部落ちる
- 作る途中で、 OpLog の欄が増えて並びが変わり、 待つ書き手が回って読む `append_lock` が持ち手の record ごとに書く数と同じ cache line に入って
  書き手 8 本の合計が 0.80〜0.88 倍に落ちた。 持ち手が書く欄を 1 本の line (`Hot`、 `#[repr(C, align(128))]`) に、 `append_lock` を別の line に
  置いた

## 0.36.2 — 2026-10-26

patch。 on-disk 形式・wire 形式は 0.36.1 と同じ。 API は観測用の `Engine::publish_gate_waits()` / `publish_gate_closed_ns()` が増えただけ。
書き込みが続く間に Tag / Leaf 列へ書く `commit()` が、 本体の書き出し (msync) を待つ時間を縮めた (#656、 #657)。 msync の遅いディスクで
効く (msync を 1 回 5 ms 遅らせた Linux で、 Tag 列 16 本の表の p99 が 127〜135 → 8.5〜12 ms)。 名前のある表の delete 1 行が 0.78〜0.83 倍に
なった (#655)。

**上げる時の注意**:

- 0.36.1 との間は、 上げても下げても何もしなくてよい (file も wire も同じ)
- WAL が 3/4 まで埋まった時の空き作り (#388) の間は、 今も WAL に書く書き手が全員待つ (msync の遅いディスクで 1 回 170〜190 ms、 0.30 にも
  同じ待ちがある)。 この release では変えていない
- 新しい語 (一意な id など) と Leaf の値を書く書き手は、 今も書き出しのたびに自分の列の門で msync 2 回分を待つ (下の表の tagged に残る約
  12 ms)。 #419 の約束 (中身を指す cell は中身より先にディスクに届かない) を守る限り、 これより短くできない

### Performance — 書き込みが続くと、 Tag / Leaf 列への commit が書き出しの msync を待った (#656、 #657)

0.31.2 で #419 を直した時、 本体の書き出し (`write_out_body`、 consumer の 100 ms ごと) は、 中身 (辞書の語 / Leaf の slot) を書き出した後に
門を 1 つ閉じ、 中身をもう一度と **中身を指す列の全部** を 1 本ずつ msync してから開く形にした。 その間、 Tag / Leaf 列への書き込みは全部
門で待つ。 0.31.2 の CHANGELOG はこの待ちを書いていなかった。 msync 1 回が ms 単位のディスク (VM の btrfs / loop の ext4) では、 Tag 列が
16 本の表の書き手は書き出しのたびに 16 回 + 中身の msync を待ち、 p99 が 0.30 の 10〜200 倍になった。 Mac (APFS) と Docker Desktop の
Linux (ext4) では msync が速く、 差は出ない。

- **書き出しの済んだ語を指す cell は門を通らない** (先に届いても中身はディスクにある)。 辞書が境目 (`Vocabulary::durable_mark` /
  `is_durable`、 配り済みの印の `Engine::durable_mark` とは別) を持つ: 書き出しの前に data の終わりを読み、 版を 1 つ進め、 前の版で語を
  置いている書き手が出るのを待ち、 書き出しが返ってから境目を進める。 版と書き手の数は 1 語の atomic で、 書き手は今の版に 1 を足す CAS で
  入る。 書き手は cell を書く前に、 語の位置・長さ・世代が境目の内側かを見る (語の回収で場所を使い回した新しい語は data の末尾に置くので
  外側)。 Leaf の slot は書くたびに新しい中身なので、 今まで通り門を通る
- **門を列ごとに閉じる** (列の番号で 64 組)。 門を通った書き手は列に印を立てる。 書き出しは印のある列をまとめて閉じ、 cell が読む中身
  (辞書の data と offsets / Leaf の slot) を書き出し直してから列を書き出す。 残りの中身を指す列は 1 本ずつ閉じて書き出す (閉じる前に門を
  通った書き手が居れば書き出し直す。 書いた範囲の無い列は閉じない)。 書き手が待つのは自分の列の門が閉じている間だけ
- 門を閉じている間の書き出しを、 segment ごとの thread で並べる (書くもののある segment が 2 つ以上の時だけ)
- 辞書の索引は門の中で書き出し直さない (電源断の後に開くと data から作り直すので、 cell を読むのに要らない)

issue の bench (書き手 24 本 × 毎秒 50 件 × 20 秒)、 0.30.0 / 0.36.1 / 0.36.2 を交互、 Docker `rust:1-bookworm` の ext4 の volume、
msync / fsync を 1 回 5 ms 遅らせる LD_PRELOAD の shim を挟んで 3 回 (回ごとの最小〜最大、 ms):

| 表 | 0.30.0 p99 | 0.36.1 p99 | 0.36.2 p99 | 0.30.0 p99.9 | 0.36.1 p99.9 | 0.36.2 p99.9 |
|---|---|---|---|---|---|---|
| wide (Tag 16 列) | 3.9〜19.0 | 126.5〜135.4 | **8.5〜12.1** | 14.9〜88.4 | 175.8〜195.0 | 174.8〜188.6 |
| tagged (Tag 4 + Leaf 1) | 1.3〜1.6 | 54.0〜59.8 | **12.1〜13.7** | 1.8〜9.6 | 72.3〜88.3 | **15.9〜21.0** |
| plain (Number 3 列) | 0.5〜0.7 | 0.1〜0.5 | 0.1〜0.4 | 1.2〜1.5 | 0.8〜1.8 | 1.3〜1.6 |

wide の p99.9 (約 180 ms) は門ではなく #388 の WAL の空き作り (遅い commit を記録すると 9.5 秒ごとに書き手 24 本が同時に止まり、 その間の
I/O は列の segment の全域と WAL の全域の msync)。 遅らせない ext4 (2 回) の p99: wide 0.30.0 10.0〜24.1 / 0.36.1 3.8〜4.0 / 0.36.2 0.95〜1.11、
tagged 1.2 / 1.2〜1.7 / 0.6〜1.1。 Mac で書き手 8 本が全力で書く速さ (0.36.2 / 0.36.1、 8 秒 × 3 回): tagged 0.98 / 1.08 / 1.10、 wide 0.87 /
1.02 / 1.13 (混んだ machine で散る、 落ちてはいない)。

### Fixed — 前の session が書き出さずに落ちた語を指す cell が、 語より先にディスクに届きえた (#657)

process が落ちると、 書いた語は page cache に残っても書き出しの印が無い。 開き直した後の書き出しは印の付いた範囲しか書き出さず、 その語を
指す新しい cell だけが届きえた (電源断の時だけ。 前からの穴で、 #657 の試験で見つけた)。 開いてから最初の書き出しは中身の全域を書き出す (境目を進めるにもその
page が要る)。

### Performance — 名前のある表の delete (#603 の後) の一部を直した (#655)

0.36.0 に書いた退行 (名前のある表の delete 1 行が 0.35.0 の約 1.8 倍) の一部。 書き換え・消しは、 古い値の bucket に古い印を付けてから、
その bucket を詰め直すかを (len, live) で決める。 len は bucket の中身の置き場 (backing) を読んでいて、 値がみな違う列 (名前の列、 bucket が
行の数だけある) では 1 行ごとに cache の外を 1 回引いた。 bucket の頭に書き手だけが使う len の写し (`wlen`、 u32) を置き、 詰め直しの判定は
それを読む (bucket の大きさは 32 B のまま、 読み手の道は変えていない)。

- `examples/delete_time.rs` (この PR で足した、 100 万行、 10 回交互): delete 1 行 875 → 727 ns (**0.83 倍**)
- dbq (100 万行、 WAL なし、 seed 1〜6 を交互): delete 803 → 640 ns (**0.78 倍**)、 insert 1.02 倍、 update 0.98 倍、 問い 30 種類の中央値
  1.01 倍。 WAL ありの delete は 1% の delete の間に WAL を畳む回が入るかどうかで seed ごとの比が 0.28〜2.37 と散るので数に使わない
- 残りの差 (名前なしの表に対して約 240 ns) は、 値の枠から bucket の頭を引く 2 回の外れと名前の扱い。 消すには 1 件の bucket を値の枠に
  直に置く形 (大きい変更) が要る

0.36.1 を切る前と同じ版の比べ (nq / w1 / relw、 どれも WAL を使わない道、 0.36.1 と交互、 電源、 負荷 3.3〜6.2、 答え合わせの崩れ 0):
書き込みは nq の insert 1.01 倍・update 1.02 倍、 w1 (書き手 1 / 8 本 × 購読 3 種) 0.95〜1.08 倍、 relw 1.00 倍 (RSS 479 → 458 MB)。 nq の
読み 32 種類は中央値 1.00 倍で、 0.95 倍を切ったのは 2 種類 (`static/top_scd` 0.93、 `churn/f_rng_eq` 0.95)。 読みの道は変えておらず、
0.36.1 の時もこの 2 種類が置き場所の揺れで 0.95 倍を切っていた。

### Tests

- 電源断の模擬 (`power_loss.rs`、 crashsim) に 3 本: 門を閉じた所で書き出しを止め、 済んだ語を書く書き手は待たず、 新しい語を書く書き手は
  待つ (`a_cell_of_a_written_out_word_does_not_wait_at_the_gate`)。 1 本ずつの列の書き出しで止め、 その列の書き手だけ待つ
  (`a_writer_waits_only_while_its_own_column_is_written_out`)。 子 process が語を書いて書き出さずに exit → 開き直してその語を指す cell を
  書く → 書き出しの後の像で cell が辞書に無い語を指さない (`words_left_unwritten_by_a_crashed_session_reach_disk_before_cells`、 全域の
  書き出しを外すと落ちる)
- engine `tests/loom_publish_gate_durable.rs` (CI の loom の段に足した): 境目 (終わりを読んでから版を進める) と列の印 (閉じて書き手が
  出るのを待ってから下ろす)。 対照 2 本 (終わりを版の後に読む / 印を閉じる前に下ろす) は loom が窓を見つける。 初めは版と書き手の数を
  別の atomic に置いて SeqCst で読み直す形だったが、 loom は SeqCst を AcqRel として扱うので正しい順でも窓を報告し、 確かめられなかった
  (1 語にしたのはそのため)
- 単体: 辞書の境目 (境目の後の語・境目ちょうどの空の語・使い回した場所・世代違い、 data を書いて offsets を書く前の insert を待つ)、 門
  (別の組の列は待たない / 同じ組は一緒に閉じる、 列の印、 待った数と閉じた時間)、 bucket の len の写し (`writer_len_follows_len`、
  `removes_compact_once_per_half`)
- 変異 (`scripts/mutate.py`): #657 の電源断の試験で 10 本中 10 本、 辞書の単体で 6 本中 5 本 (残る 1 本 = 版を進めた後に終わりを読む は
  決まった順で踏めない窓で、 loom の対照が見る)、 #655 の単体で 5 本中 5 本を検出

## 0.36.1 — 2026-10-25

patch。 on-disk 形式・wire 形式は 0.36.0 と同じ (WAL の record の形も、 積む順 = LSN・HLC の順も変わらない)。 API は観測用の
`OpLog::combined_appends()` が増えただけ。 oplog (WAL) のある DB で書き手を並べた時の書き込みが速くなった: 書き手 8 本の合計が
0.36.0 の 2.6〜2.8 倍 (#647)。 書き手 1 本は変わらない。

**上げる時の注意**:

- 0.36.0 との間は、 上げても下げても何もしなくてよい (file も wire も同じ)
- `enchudb-oplog` が `lock_api` 0.4 と `parking_lot_core` 0.9 を直接使う (どちらも `parking_lot` の下で前から入っていた crate で、
  `Cargo.lock` に増える crate は無い)
- 書き手 8 本の合計は、 まだ書き手 1 本の 0.7〜0.9 倍 (log は 1 本の順のまま)。 書く量がいちばん大事なら、 WAL のある DB は今も
  1 本で書くのが速い (README の 「Concurrency」 の段落も直した)

### Performance — WAL のある DB で書き手を並べると、 record ごとに lock を受け渡していた (#506、 #647)

WAL の record は 1 本の log に `append_lock` の下で 1 件ずつ積む。 書き手 8 本が列の書き込みを挟みながら積むと、 record ごとに lock が
別の core へ渡り、 その受け渡し (1 回 ≈ 275 ns、 M4 Max) が積む仕事 (35 ns) より重かった。 書き手 8 本の合計は 1 本の 0.2〜0.4 倍だった。

lock を取れなかった書き手は、 自分の置き場 (thread ごとに 1 つ、 128 B の line 1 本、 64 個) に頼みを書いて待つ。 lock を持つ書き手は
自分の分を積んだ後に置き場を見回り、 置かれた頼みをまとめて積んで結果を返す (flat combining、 1 回 lock を持つ間に 2 周まで)。 lock の
受け渡しが record ごとでなく束ごとになる。 積む順は持つ書き手が積んだ順で、 同じ cell の書き手は行の lock を持ったまま頼むので、 WAL の
順と本体に当てる順もそろったまま (#503)。 頼んだ書き手は、 待つ間に lock が空けば頼みを下げて自分で積み、 長く待てば lock を寝て待つ。
置き場の無い thread (同時に 64 本を超えた分) は今まで通り lock を待つ。 積む途中で panic したら、 その頼みだけを失敗で返す (残りは
次の持ち手が積む)。 頼みの置かれていない間 (書き手 1 本) は置き場を見ない。

ほかに: `append_lock` を、 try_lock が CAS 1 回の lock にした (手順は parking_lot の Mutex と同じ、 `parking_lot_core` の上)。 観測用の
「書きかけの append の数」 を書き手ごとの line に分けた (1 つの数を全員が足し引きすると、 まとめ書きの 8 本が 5.5 → 3.4 M/s)。 WAL に
積む内側の関数が op を値で受けていて、 呼び手が append のたびに写しを作っていたのを、 参照で受ける形にした (書き手 1 本の append
36 → 34.5 ns、 oplog だけの bench)。

dbw / dbc (enchu の system だけを写した書き込みの bench)、 0.36.0 と交互に 6 通りの並びで 1 回ずつ、 負荷 < 12、 答え合わせの崩れ 0・
WAL 落ち 0。 「揺れ」 は 0.36.0 をもう 1 本並べた時の比:

| 種類 | 内容 | 0.36.0 (M/s) | 0.36.1 / 0.36.0 | 揺れ |
|---|---|---|---|---|
| W1o | schema の update、 WAL あり、 書き手 1 本 | 5.55 | 1.025 | 1.007 |
| W8o | 同じ、 8 本 | 1.76 | **2.768** | 1.003 |
| E1o | engine 直、 WAL あり、 1 本 | 6.77 | 1.023 | 0.988 |
| E8o | 同じ、 8 本 | 1.90 | **2.558** | 1.010 |
| R1o | engine 直、 100 万行に乱数の順、 1 本 | 6.47 | 1.024 | 0.989 |
| R8o | 同じ、 8 本 | 1.80 | **2.700** | 1.001 |
| E1 | engine 直、 WAL なし、 1 本 | 18.2 | 0.983 | 0.943 |
| E8 | 同じ、 8 本 | 83.7 | 1.002 | 1.006 |
| cell8o | 8 本が同じ cell に、 WAL あり | 6.87 | 0.986 | 1.009 |
| sync1 | sync の表あり、 1 本 | 12.0 | 0.992 | 1.001 |

E1 と cell8o は最初の測りで 0.902 / 0.967 と線 (0.98) を外れたので、 決めてあった通り 1 回を 3 倍に長くして測り直した数 (E1 は WAL を
使わない道で、 版によらず回ごとに 12〜19 M/s と揺れた)。 oplog だけの bench (append の間に書き手ごとの仕事 113 / 266 ns を挟む) の
8 本は 2.31 / 1.72 → 6.02 / 5.62 M/s、 1 本は 0.98〜1.02 倍。

0.36.0 を切る前と同じ版の比べ (nq / w1 / relw、 どれも WAL を使わない道、 0.36.0 と交互、 電源、 負荷 < 12、 答え合わせの崩れ 0):
書き込みは nq の insert 1.00 倍・update 0.99 倍、 w1 (書き手 1 / 8 本 × 購読 3 種) 0.99〜1.13 倍、 relw 1.00 倍 (RSS 423 → 384 MB)。
nq の読み 32 種類は中央値 0.99 倍で、 最初の 3 seed では 9 種類が 0.95 倍を切った。 読みのコードは 2 版で同じなので、 seed を 6 つ足し、
同じ 2 版を関数の揃え方だけ変えて組んだ組 (`-C llvm-args=-align-all-functions=6`) も並べた: 0.95 倍を切る種類は、 ふつうに組んだ組で 4、
揃え方を変えた組で 5 で、 顔ぶれが入れ替わる (`top_scd` 0.91〜0.93 → 0.98〜0.99、 `static/c_in` 0.90 → 1.06、 `churn/f_rng01` 1.03 → 0.85)。
同じ source の 0.36.0 どうしでも揃え方だけで 1 割前後動くので、 置き場所の揺れと見ている。

### Tests

- oplog の単体: lock を持つ書き手が、 lock を待つ書き手 4 本の頼み (Tie / 借用した bytes の Content / 事前採番の HLC / 中継の header)
  を積み、 各書き手が自分の record の (LSN, HLC) を受け取る (`holder_appends_requests_left_in_slots`)。 積む途中の panic はその頼みだけを
  失敗で返し、 残りは次の持ち手が積む (`panic_while_appending_a_request_fails_only_that_request`)。 置き場の番号は同時に生きている thread
  の間で重ならず、 終わった thread の番号を使い回す (`slot_index_is_unique_among_live_threads_and_reused`)。 8 本 × 2 万回で各書き手が
  自分の record を受け取り、 WAL の順に LSN・HLC が増える (`concurrent_appends_get_back_their_own_record`)
- `wal_lock` の単体: 8 本 × 5 万回の排他 (持ったまま止まって他を寝かせる、 `lock_excludes_and_wakes_sleepers`)、 try_lock は持たれて
  いれば取らず、 寝ている書き手だけの時は取る (`try_lock_takes_a_free_lock_even_with_sleepers`)
- oplog `tests/combine_many_threads.rs`: 置き場 (64) より多い 72 本が同時に積む (番号 64 以上の thread は lock を待つ道)
- engine `tests/loom_wal_combine_slots.rs` (CI の loom の段に足した): 置き場の受け渡し (使い回しを含む) に race が無く、 どの頼みも
  1 回だけ積まれる。 頼みとして積まれた並びを辿ったことも見る。 対照 4 本 (結果より先に DONE / Relaxed の PENDING / fence なし /
  積まれたかを見ずに頼みを下げる) は全部落ちる。 変異 (oplog の試験) は 15 本中 14 本を検出、 残った 1 本 (寝る前に寝る印を立てない) は
  寝ずに回り直すだけ (遅くなるが誤らない)
- 並べて回すと落ちた試験の前提を直した (どれも試験だけ、 master でも落ちていた): `issue449_drop_floor_on_close` と `durable_mark` の
  落ちた write の試験は、 WAL を埋める前に consumer の周期の Commit が割り込むと残りの見積りが外れていた (#648、 #650)。 `durable_mark`
  の開き直しの試験は、 閉じる時の書き出しで印がもう 1 歩進むのを見ていなかった (#649、 #651)。 `durable_mark` の落ちた write の試験は、
  floor が上がった後、 consumer が WAL を畳む前に次の write を書くと、 それも WAL に載らずに落ちていた (#652、 #653)

## 0.36.0 — 2026-10-24

minor。 oplog (WAL) の file が v3 になり、 0.35 以前の binary では開けない (#609)。 本体の segment の形は 0.35.0 と同じで、 DB directory
に file が増える (`eidmap.log`・`eidalias`・`pkformer`・`leaf.free`、 宣言した DB だけ `changefeed.seg`)。 wire の batch の形は同じで、
知らない op を読み飛ばしてよい印 (#525) と、 設定した時だけ流れる `Op::Alias` (#531) が増えた。 sync の当て方の決まりを変えた:
消した行宛ての書き込みは削除より新しくても捨てる (削除優先、 #577)、 改名の前の名前も同じ行で、 改名の前後は時刻で決める (#569、 #617)、
相手の改名で同じ名前になった自分の行どうしも畳む (#625)。 書き手 3 台の乱数の手順を、 受ける順を全部変えて回す総当たりで、 改名を混ぜて
1,000 回とも peer の答えが揃う (#606、 #625)。 schema の insert は、 名前 (主キー) の無い行と、 既にある名前の行を断る (#575、 #603)。 WAL
を畳んだ直後の電源断で書き出しの返った値が前の値に戻る穴 (#608) と、 畳めているのに WAL の空きを待つ書き手が諦めて record を落とす穴
(#552、 0.35.0 の既知の残り) を塞ぎ、 WAL に載らない書き込みは断って本体に当てない (#595)。 sync の DB を暇な時に kill した後の open が
888 → 70 ms (10 万行 × 10 列、 cold、 #623)。 宣言された答え・差分の位置・changefeed の記録 (#607、 #615、 #610) と、 sync のホスト
(#634、 #635) を足した。

**上げる時の注意**:

- oplog (WAL) の file が v3 になる (新しく作る oplog は初めから、 0.35 の v2 の file は最初に畳んだ時から)。 0.35 以前の binary
  では開けない (`WAL version 3 unsupported`)。 下げるには、 きれいに閉じてから `{db}/oplog` を消す
  (閉じた時点で中身は全部本体に当たっている。 sync の DB は配り終えてから)。 WAL は 4 GiB 未満 (`create_concurrent_with_oplog` などの
  capacity。 越えると断る)。 record が周の印の 8 B 大きい (数の Tie 128 → 136 B、 Commit 112 → 120 B) ので、 同じ大きさの WAL に入る
  record は 6〜7% 少なく、 その分だけ畳む回数が増える (sync の DB は #632 で purge の Delete が WAL に載らなくなり、 全体の量は減る)。
  record の大きさは `OwnedOp::record_size()` / `OpLog::record_size_of()` が印込みで返す (#609)
- `eidmap.log` (sync の DB、 #629): `eidmap` の後に変わった写像と削除の版数の追記 (1 record 32 B)。 きれいに閉じると `eidmap`
  にまとめ直して空になるので、 0.35 で開いても全部ある。 落ちた後 (log に record が残っている) に 0.35 で開くと、 log
  の分の写像と削除を読まない (再 sync で行が重複しうる)。 下げるなら、 0.36 で一度開いてきれいに閉じてから。 0.35 の relay が 0.36
  の書いている DB を配ると、 log を当てない `eidmap` を配る。 0.36 の `/bootstrap/eidmap` は log を当てた形を配り、 log 自身は配らない
- `eidalias` (#529、 #625): 同じ entity の 2 つ目の世界番号 (畳んだ行の世界番号の行き先)。 行を畳んだ DB にだけでき、
  別名が無くなると消える。 0.35 は読まない (畳んだ行の世界番号宛ての record を新しい行として払い出す)。 0.35 の relay は
  `/bootstrap/eidalias` に 404 を返し、 受け手は無しで続ける
- `pkformer` (#569、 #588、 #606、 #617): 名前の改名の記録 (前の名前・名前の年表・束ねた identity のカード。 file の版 4、 1〜3 も読む)。
  sync の DB で名前を書き換えた時・名前で束ねた時などにでき、 書き出す時と閉じる時に書く。 0.35 は読まない (今の名前でだけ束ねる = 0.35
  の動き)
- `leaf.free` (#598): きれいに閉じた時の Leaf の空き一覧。 紐名の辞書の clean flag の新しい値 (`CLEAN_LEAF` = 4) が立っている時だけ使い、
  それ以外 (kill・電源断・途中の flush の後) は今まで通り列から作り直す。 0.35 の binary はこの値を知らないので、
  汚れた終了の後と同じく紐名の索引を作り直し (sync の DB では #451 の照合も走る)、 閉じる時に前の値 (`CLEAN_GEN`) を書く (= 0.35
  が書いた後の `leaf.free` は 0.36 が信じない)。 bootstrap には入れない。 0.36 できれいに閉じて `{db}/oplog` を消した sync の DB を 0.35
  で開いて相手と配り合っても、 #451 の照合は何も作り直さず、 答えも相手が受ける record の数も 0.36 のまま開いた時と同じ
  (作成・書き換え・削除を配り合った DB で確かめた)
- `changefeed.seg` (#610): `Engine::enable_change_log(cap)` を呼んだ DB だけ。 0.35 で開いて書いた間の record は記録に入らない
  (開き直した後、 WAL に残っていない分が抜ける)。 snapshot には載り、 relay の bootstrap (`pack_dir`) には載らない
- `db_files::ALL` に `EIDMAP_LOG`・`EIDALIAS`・`PKFORMER`・`LEAFFREE`、 `BOOTSTRAP` に `EIDALIAS`・`PKFORMER` が入った。 0.35 の複製
  (`is_copyable_entry`) は `eidmap.log`・`eidalias`・`pkformer`・`leaf.free` を運ばない
- `{db}/tables` の後ろに block が 2 つ増える: 位置の印の宣言 `MRK1` (#578) と宣言された答え `ANS1` (#607)。 宣言した DB だけで、
  宣言の無い DB は 1 byte も変わらない。 0.35 の binary は読まずに開け、 table 定義を書き直すと宣言は消える
- `sync.payload.seg` の header の空き (16..56) に配り済みの印を置く (file の版は上げない、 #623)。 0.35 の binary は読まない
  (汚れた終了の後に全部を照合する = 前と同じ)。 0.35 が ring を作り直すと印は消える
- `_cursors` (#615) は `prepare_cursors` を呼んだ DB にだけ生える local-only の表 (`{db}/tables` の普通の表の定義、 file の形は変えない)。
  ホストは client ごとの状態と削除を忘れてよい線を `<cursor_path>.clients` に置く (#635)
- schema の insert で、 その名前の生きた行が既にあれば `Err(SchemaError::DuplicatePk)` (何も書かない。 SQL の INSERT が UNIQUE
  で失敗するのと同じ)。 名前の書き換え (`EntityUpdate::commit`) で、 別の生きた行が既にその名前なら `DuplicatePk` (同じ commit
  の他の列も書かない)。 upsert は今まで通りその行に当たる (#603)
- 名前の列のある表で、 名前を書かずに新しい行を作る (insert / 当たる行の無い upsert / 名前に Null) と `Err(SchemaError::BadValue)`
  (何も書かず、 eid も払い出さない)。 行を書く時は `.set()` の順によらず名前のカードを最初に書く (WAL の最初の Tie が名前) (#575)
- upsert が名前で当たった行と、 名前を同じ値で書く update は、 名前のカードを書かない (名前の版数 = その名前になった時刻が変わらない)
  (#606)
- 新しく作る表の名前の列が Leaf なら `build()` が `BadValue` (表は残らない)。 既にある表は今まで通り開ける (#576)
- WAL に載らない書き込みは断って本体に当てない: WAL より大きい 1 件はどの DB でも、 sync の表の無い DB は満杯の WAL を畳めない時
  (書き出しの失敗) も。 `try_tie_*` は `Err(TieRejected::Fault(FaultKind::WalSpace))`、 schema の `commit()` は `WriteRejected`、
  戻り値の無い `untie` / `delete` / `tie_bytes_to_by_id` は fault を数えて何も変えない。 0.35.0 までは Ok を返して本体にだけ書いた。 sync
  の表のある DB の満杯は今まで通り落として、 相手に取り直させる (#57) (#595)
- 列の segment (`himo/NNNN.seg`) を開いた後に初めて触る I/O が失敗すると、 書き込み (tie / untie / delete) は何も変えずに断る
  (`FaultKind::SegmentIo`。 結果を返す API は `Err`、 schema は `WriteRejected`)。 読みは今まで通り panic する (lock を離してから)。
  開く途中で Leaf の列を読めなければ open が `Err` (#543)
- 開く時に sidecar (tables / eidmap / eidalias / pktombs / vocabmap) の読み込みが I/O エラー (無い file と壊れた中身は今まで通り) なら、
  open が `Err` で、 何も書かずに閉じる。 0.35.0 までは無いものとして開き、 次の保存で正しい file を空の中身で上書きした。
  一時的な読みのエラーでも開けない (開き直せば読める) (#542)
- 紐名の辞書に名前を入れられない列の定義は `Err` (0.35.0 は成功を返し、 開き直すと列を名前で引けなかった)。 `tie` などの
  「無ければ列を作る」 道では、 その時 panic する (#541)
- 0.35.0 と 0.36.0 の peer は relay 越しに配り合える (作成・書き換え・削除の基本の形で、 relay
  をどちらの版にしても同じ答えになることを確かめた)。 ただし削除優先 (#577) や改名の時刻 (#617) など当て方が変わった所は、
  入れ違いの順によって版ごとに答えが違いうるので、 全 peer をそろえて上げるのがよい。 変わった当て方: 消した行 (eid)
  宛ての書き込みは削除より新しくても捨て、 削除より前に作られた同じ名前の行も一緒に消える (#577)。 改名の前の名前も同じ行で、
  改名より前に前の名前で作った行は改名した行、 後に作った行は新しい行 (#569、 #617)。 相手の改名で同じ名前になった自分の行どうしも 1
  つに畳み、 畳まれた行の eid での読み書きは残す行に届く (転送。 その slot は使い回さない) (#625)。 名前で束ねても、 行に書いた record
  の宛名は行の元の identity のまま (#628)
- sync の既定の形をホスト (DB を持つ peer、 `enchudb_transport::HttpHost` と client の `HttpHostTransport`) にした (#634)。 `HttpRelay` /
  `HttpTransport` は残る。 前の client (`HttpTransport`) もホストと送り合えるが、 その client の ack はホストに届かず (その client
  の分のホストの `_sync_ops` は回収されない)、 その client が来ている間は削除を忘れてよい線も進まない (#635)
- `Op::Alias` (「2 つの世界番号は同じ entity」 の知らせ、 #531) は `Engine::set_emit_alias(true)` の時だけ書く (既定は書かない)。 0.35
  以前の peer はこの op で止まる (wire は batch ごと Err で、 HTTP の client は同じ batch を取り直し続ける。 oplog の scan は打ち切り)
  ので、 全部の peer を 0.36 にしてから有効にする。 0.36 は、 知らない op でも上の bit (`op_type::SKIPPABLE` = `0x80`) の立った物はその
  record だけ読み飛ばして数える (`OpLog::skipped_ops()`、 `transport::skipped_records()`) (#525)
- 署名を求める受け手 (`Syncer::set_require_signature(true)`) は、 署名した bytes から読んだ HLC・author・op が wire の欄と違う record を
  `rejected_signature` で弾く (cursor を止める) (#570)
- WAL を付ける前に `set_peer_id` を呼んだ DB と、 peer id を決めて開き直した DB の WAL の record は、 engine の peer id で載る (0.35.0
  は書き手 0 で載った)。 既に書き手 0 で WAL / `_sync_ops` に載った record はそのまま (#633)
- change listener に渡していない record の溜めに上限 (既定 64 MiB、 `Engine::set_change_backlog_limit`)。 越えたら溜めを捨てて listener
  を全部外し、 `ChangeListener::on_detached(lost_from)` を呼ぶ (書き手は止めない)。 外れた listener に渡らなかった record は WAL
  から畳まれていて、 `audit` でも取り直せないことがある (今の状態から読み直して付け直す)。 `changefeed.seg` のある DB
  はメモリの溜めを使わない (#597、 #610)
- `oplog_sync()` は、 通知係が止まった listener に配っているのを 5 秒まで待ち、 越えたら配らずに返る (警告 1 回。 残りは通知係が配る)
  (#599)。 engine の Drop は、 5 秒の間に 1 度も返らない listener を待たずに返る (残りは listener が戻った後に通知係が配る。
  `changefeed.seg` があれば記録に残る)。 返り続ける listener (遅いだけ) は今まで通り配り終えるまで待つ (#638)
- `_` で始まる local-only の表の書き込みは change listener に渡さない (配り・畳む時の溜め・`changefeed.seg` のどれにも) (#616)
- `ChangeListener` に `on_changes_at(first, records)` / `on_detached(lost_from)` が増え (既定の実装付き)、 `on_changes` にも既定
  (何もしない) が付いた。 今の実装はそのまま動く (#597、 #610)
- `changefeed.seg` を使う DB は、 WAL を畳むたびに header の page を 1 回 fsync する (`OpLog::set_sync_on_reset`)。 記録の 1/4 より大きい
  record は番号だけを使って中身を残さず、 その番号を読む listener は外れる (#610)
- `OpLog::lock_session` は WAL の flock を待たずに試し、 取れなければ `ErrorKind::WouldBlock` (engine は警告を出し、 record ごとに flock
  を取る) (#592)
- peer を設定した DB の `Ravn::follow` (query 言語の follow も) は peer の頭の付いた eid を返す (#584)。 `enchudb-cli` の stats は、 0.34
  から常に 0 の `queue_len` / `pushed` / `applied` を出さない (`EngineStats` の欄は残る) (#586)
- 名前のある表で、 名前で一度も引かない (insert しかしない) 表の delete は遅くなる: insert のたびに名前を確かめる (#603)
  ので名前の索引が必ず組まれ、 delete はその bucket に古い印を付ける。 dbq (100 万行、 WAL なし) の delete 1 行は 636 ns
  (名前を確かめない形は 385 ns)。 名前で引く・upsert する表は 0.35.0 でも索引を組んでいて同じ手間を払っていた (#645)。 名前のある表の
  insert は 0.35.0 より速い (dbq の 1 行 309〜318 → 285 ns) (#521、 #645)
- メモリ: 値がみな違う列 (名前など) の索引の bucket は 1 個あたり 76.7 → 92.7 B (読み直しの数え (#520) と位置の印の pointer (#578)。 #641
  の測り)
- 位置の印を宣言した列の書き換えは 1 列あたり +20〜40 ns (#578)。 改名を覚える sync の DB で、 名前の列の書き込みは +1.5〜2 ns (#569)。
  engine の `get_by_id` は +0.5 ns (畳んだ行の転送の確かめ、 #625)
- enum に variant が増えた (`#[non_exhaustive]` でないので、 全部を並べる `match` は直す): `FaultKind::SegmentIo` (#543) /
  `FaultKind::WalSpace` (#595)、 `Op::Alias` / `DecodedOp::Alias` (#531)、 `ScanStop::BadLap` / `ScanStop::StaleLap` (#609)
- 形の変わった公開の関数: `column::Column::load_or_unwritten` と `himo_store::HimoStore::load` は `Result` を返す (#528)、
  `Engine::reserve_remote_eid_for_pk` は作成の版数 `created` を受ける (#577)、 `EidTranslator::remove_local` は `Vec<Key>` を返す (#529)、
  `leaf_store::LeafStore::rebuild_free_list` は `Vec<u32>` を受ける (#594)。 `Transport` trait に既定の実装付きの `note_published_through`
  / `uses_published_through` / `forget_horizon` が増えた (#635)
- 公開 API が増えた: `op_type::SKIPPABLE` / `op_type::skippable`、 `OpLog::skipped_ops`、 `transport::skipped_records` (#525)、
  `Engine::merge_entity_into`、 `EidTranslator::alias` / `unalias` / `aliases_of` / `alias_snapshot` / `mapped_local`、
  `db_files::EIDALIAS` (#529)、 `Engine::set_emit_alias` / `apply_alias`、 `op_type::ALIAS` (#531)、 `SegmentSet::try_segment` /
  `try_region` (#543)、 `Engine::former_pk_holder` / `fold_rows_with_same_pk`、 `db_files::PKFORMER` (#569)、 `oplog::decode_signed_bytes`
  (#570)、 `Engine::deleted_before_create` / `name_deleted_at` (#577)、 `Engine::declare_marks` / `drop_marks` / `marks_declarations`、
  schema の `TableBuilder::marks` (#578)、 `Engine::name_given_to_dead_row` (#582)、 `Engine::set_change_backlog_limit` /
  `change_listeners_detached`、 `DEFAULT_CHANGE_BACKLOG_LIMIT`、 `ChangeListener::on_detached` (#597)、 `Engine::leaf_free_bytes` /
  `leaf_free_list_from_file`、 `LeafStore::free_list_bytes` / `install_free_list` / `free_list_from_file`、 `db_files::LEAFFREE` (#598)、
  `Engine::verify_invariants`、 `Invariants`、 `LeafStore::holes_snapshot` / `bounds_words` (#602)、 `Engine::note_bound_identity`
  (#606)、 engine の `AnswerSpec` / `AnswerHandle`、 `Engine::declare_answer` / `answer` / `answer_spec` / `drop_answer` /
  `answer_declarations`、 schema の `Query::answer` / `answer_counts` / `answer_sums`、 `Database::answer` / `answers` / `drop_answer`、
  `Answer` (#607)、 `OpLog::lap` / `file_version` / `record_size_of`、 `oplog::LAP_TRAILER` / `OPLOG_FILE_VERSION_V2` (#609)、
  `Engine::enable_change_log` / `change_log_range` / `add_change_listener_from`、 `ChangeListener::on_changes_at`、 `change_log` module、
  `Truncated`、 `OpLog::scan_for_change_log` / `set_sync_on_reset` (#610)、 engine と schema の `LiveQuery::poll_since` /
  `snapshot`・`LiveCounts::poll_since` / `snapshot`、 `Engine::prepare_cursors` / `cursors_ready` / `cursor_get` / `cursor_set` /
  `answer_log_limit` / `set_answer_log_limit`、 `Cursor`、 `CURSOR_ANSWER` / `CURSOR_CHANGEFEED` / `CURSORS_TABLE` /
  `DEFAULT_ANSWER_LOG_LIMIT`、 schema の `Database::prepare_cursors` / `cursors_ready` / `cursor_get` / `cursor_set`、 `GroupSums`
  (#615)、 `Engine::note_name_write` / `note_bound_write` / `note_bound_leaf` / `split_for_rename` (#617)、
  `Engine::wal_room_wait_timeouts` (#618)、 `Engine::name_held_from` (#621)、 `Engine::durable_mark` / `durable_mark_publishes`、
  `OpLog::durable_cut_for` / `dropped_gen` / `visit_record_headers_with_tail`、 `DurableCutPoint`、 `sync_payload_ring::DurableMark`
  (#623)、 `Engine::forward_eid` (#625)、 `Engine::eidmap_for_bootstrap` / `eidmap_disk_diff`、 `db_files::EIDMAP_LOG` (#629)、
  `Syncer::set_host` / `is_host` / `reclaim_beat` / `cursors_of`、 `enchudb_transport::HttpHost` / `HttpHostTransport` (#634)、
  `Engine::forget_deletes_before` / `forget_sync_peer` / `sync_published_through`、 `OpLog::quiet_since` / `quiet_without_mark`、
  `HttpHost::set_silence_limit` / `forget_line`、 `HttpHostTransport::rebase_required` (#635)、 test 用の `enchudb_oplog::io_point` と
  `fault` module (feature `crashsim` の時だけ働く、 #538)

### Changed — schema: 名前の無い行と、 既にある名前の行を作らない (#548、 #575、 #551、 #576、 #601、 #603)

0.35.0 では、 名前 (表で名前と決めた列) を書かずに行を作れた。 その行は表の全部を引く時 (`all()` / `count()` / `recent()`) に出ず、
他の列で引く・数える時 (`where_*`、 `Table::min` / `max`) に出た (`where_range(x).count() > all().count()` が起きた)。 同じ名前の insert
や別の行の名前への改名で、 名前が同じ生きた行が 1 つの DB に 2 つ以上できた (`SchemaError::DuplicatePk` は定義だけで、 返す所が無かった)。
Leaf の列を名前にした表も作れ、 upsert が毎回新しい行を作り、 sync で束ねず、 消した名前を覚えなかった。

名前の列を持つ表に名前を書かずに新しい行を作ると `BadValue` で、 行を書く時は `.set()` の順によらず名前のカードを最初に書く (sync
で分かれて届いても、 受け手は名前より先に他のカードを受けない) (#575)。 insert の名前が既にあれば `DuplicatePk`、
別の行の名前への書き換えも `DuplicatePk`。 確かめと書き込みは名前の値 (文字なら bytes) で選ぶ 64 本の lock で並べる (0.35.0 は表ごとに 1
本で upsert だけが取り、 違う名前の upsert も並び、 insert は並ばなかった)。 並んだ書き手 8 本 (insert 4 本 + upsert 4 本) が同じ 64
個の名前を書いても、 名前ごとに 1 行 (#603)。 名前の列が Leaf の新しい表は `build()` で `BadValue` (#576)。 値段は ↓ の 「schema
の書き込み」 と上げる時の注意の delete。

### Fixed — WAL を畳んだ直後の電源断で前の周の record を再生し、 書き出しの返った値が前の値に戻った (#608、 #609)

WAL (ring) を畳むと head / checkpoint を頭に戻すだけで、 前の周の record は file に残る。 OS が header の page (header +
新しい周の最初の数 record) を data の page より先に書き出した所で電源が落ちると、 前の周の record が CRC
の合う続きとして読めることがあり、 開く時の再生が前の周の古い値を当て直した (`oplog_sync` の返った値が前に戻る)。 oplog の file を v3
にし、 header に ring の周 (畳むたびに +1)、 record ごとに payload の後ろに周の印 8 B (`[lap][lap ^ salt]`、 署名 / CRC の外) を置く。
scan (再生・bridge・changefeed・audit) は header の周と違う record で止まる (`ScanStop::StaleLap`)。 畳む時は周を head / checkpoint
より先に書く。 v2 の file は印なしで読め、 最初に畳む時に v3 になる (version → capacity → 周の順に書く)。 電源断の像の試験で、 直す前は 60
枚中 2 枚落ち、 直した後は 5 回とも 0 枚。

### Fixed — WAL に載らない書き込みが Ok を返し、 本体にだけ書かれた (#553、 #554、 #595)

WAL より大きい 1 件は、 空の ring にも入らないのに空きを上限の 5 秒まで待ち (consumer を約 2 万回起こした)、 落ちた record
として覚えて本体にだけ書いた (sync の相手には取り直させた)。 sync の表の無い DB で WAL を畳めない時 (書き出しの失敗) も、
載らない書き込みを本体にだけ書いた。 どちらも断って本体に当てない (`FaultKind::WalSpace`。 Leaf の slot は返し、 辞書の押さえは外す)。 Tag
の新しい語は Vocab と Tie の 2 件で、 Vocab が載らなければ Tie も積まない。 WAL より大きい 1 件は待たずに断り、 落ちた record に数えない。
64 KiB の WAL に 100 KiB の文字を書くと、 sync の表の有無によらず 1 秒以内に断る。

### Fixed — 畳めているのに、 WAL の空きを待つ書き手が諦めて record を落とした (#552、 #565、 #571、 #572)

0.35.0 の既知の残り 「書き手を 4・8 本にして WAL の満杯をくり返すと、 sync の表の有無によらず落ちる回がある」 の正体。 空きを待つ書き手は
consumer が 2 回試したら諦め、 その数に畳んだ試しも入れていた (= consumer は畳めたが、
空きを他の書き手に食われた時に飢えた書き手を落とした)。 append は待ち手が空けた後に 1 回しか書き直さず、
その前に他の書き手が空きを埋めるとその場で落とした (#565)。 満杯で載らなかった後、 待ち手に頼む前に畳まれて空いていた時も、
満杯でない失敗と読んで諦めた (#572)。 数えるのは畳めない状態だった試しだけにし、 3 つの append (`append` / `append_many` /
`append_relayed_verbatim`) は載るか待ち手が諦めるまで書き直す。 諦めるのは今まで通り、 畳めない状態 (bridge の backpressure / 書き出しの
I/O 失敗)・閉じる時・上限 (5 秒) の時。

sync の表の無い DB で WAL 64 KiB に書き手 32 本 / 64 本、 各 4 回で落ち 0 (直しを戻すと書き手 32 本の 1 回目で 15〜32 件)。 debug で 6
本同時に回すと、 直す前は 18 回中 2 回で 1 件落ち、 直した後は 60 回中 0 回 (#572)。 sync の DB の同じ形の試験の許容 (各回 1000 件未満) も
0 にした。

### Changed — sync: 消した行宛ての書き込みは、 削除より新しくても捨てる (削除優先) (#547、 #577、 #549、 #583)

0.35.0 までは 「後に書いた方が勝つ」 で、 削除を知らずに書いた、 削除より新しい cell が残り、 名前の消えた塊になった (#514 の生き残り)。
例 (買い物リスト、 スマホ 2 台): 10:00 に母が 「牛乳」 を消し、 10:05 に電波の無い父が (消えたのを知らずに) 牛乳を ×2 に書き換えると、
つながった後も牛乳は消えたまま。 削除は行の cell を版数によらず全部消して行を死なせ、 受け取った書き込み (Tie・TieLeaf・content)
は消えた行に当てない (自分の書き込みと WAL の再生は今まで通り版数で決める)。 名前の削除より前に作られた同じ名前の行は一緒に消え、
削除の後に足した行 (新しい eid) は残る。 作成より先に削除を受けた entity に払い出す slot は生かさない (0.35.0 の既知の残りの、 cell の無い
slot が live で残って表の枠を食う形も起きない、 #549)。

書き手 3 台・受け手が pull する順 6 通り・書き手どうしの pull し合いの 9 つの答えが、 7 つの形
(削除を知らない書き換え・削除を見てからの足し直し・作成より先の削除・2 人が別々に足し直す・Leaf の書き換えなど) のどれでも決めた答えになる
(直す前は 3 つの形で名前の無い塊が残った)。

### Fixed — sync: 消した名前が削除の時の今の名前だけで、 改名や slot の使い回しの後に答えが割れた (#551、 #582、 #588、 #606、 #621)

消した名前の記録 (`pktombs`) は、 削除を当てた時に行が持っていた今の名前だけだった。 改名を当てた peer と当てていない peer
で消した名前が違い、 その後に届く同じ名前の行の生き死にが届く順で割れた。 消した名前を 「消した行が持った名前の全部」 にする:
行を消す時に前の名前も覚え、 消えた行への改名が届いたらその名前も消した名前にして、 削除より前にその名前になった行を一緒に消す。 2
人が別々に同じ行を消した時も、 後の削除で同じように消す (#582)。 消えた行の slot を使い回す時は、 その行の名前を identity (作った peer
とその番号) に移し、 後から届いた写像の無い削除でもその名前を消す (#545、 #588)。 名前で束ねた identity とその作成の時刻を覚え、
削除の後に作られた identity は、 束ねた後に届いた削除で巻き込まずに切り離す (#581、 #606)。
削除の後に改名でその名前になった行は削除の時にその名前でなかったので、 改名より前の書き込みを捨てない (#614、 #621)。
名前のカードが他の列より遅れて届いた時も、 その名前の削除を確かめる (#606)。

収束の総当たり `tests/sync_converge_fuzz.rs` を足した (#606): 書き手 3 台の乱数の手順 (upsert / 改名 / 削除 / 書き換え / pull) を、
受ける順 6 通りと pull し合いの全部で回し、 全部の peer の答えと `verify_invariants()` を比べ、 割れたら手順を縮めて出す。
見つけた割れを縮めた手順はそのまま試験に残した。 CI では種を固定して 32 回 (手で回す時は `ENCHU_FUZZ_CASES` / `ENCHU_FUZZ_SEED`) (#625)。

### Changed — sync: 改名の前の名前も同じ行、 改名の前後は時刻で決める (#569、 #617、 #620、 #622、 #613、 #628)

名前が同じなら同じ行 (#141 / #513)。 受け手は行を受けた時の今の名前で同じ名前の行を引いていたので、 名前を書き換える (改名、 東京 →
新東京) と届く順で答えが割れた (書き手 3 台・受け手 6 通りの順・pull し合いの 9 つの答えで、 7 つの形のうち 3 つ)。 前の名前を覚え
(`pkformer`)、 今その名前の行が無ければ前にその名前だった行に束ね、 名前の Tie を当てた後に同じ名前の別の行があれば 1 つに畳む (#569)。
改名した行は名前の年表 (名前のカードへの書き込みを identity・値・版数ごと、 LWW で負けた書き込みも) を持ち、
改名より前に前の名前で作った行は改名した行、 後に作った行は新しい行にする (改名した本人が前の名前で作り直すと、 本人では 2 行・他の peer
では 1 行になっていた) (#617)。 改名で離れた名前に後から改名で入った行は、 前の持ち主と同じ時刻に同じ名前だったことがないので切り離す
(#620、 #622)。 名前で束ねても、 行に書いた record の宛名 (逆写像) は行の元の identity のまま (前は束ねた相手の identity に替え、 その
identity の作成を受けていない受け手で別の行になった)。 このため、 束ねていた間の書き込みは、 後で改名の時刻で切り離した時に行の元の
identity の側に残る (前は最後に束ねた identity の側) (#613、 #628)。

改名を覚える sync の DB で、 名前の列の書き込み (同じ値の書き直し) は 20.6〜22.4 → 22.4〜24.4 ns (前の値を読む分)、 名前でない列は
0.95〜1.03 倍 (10 万行、 WAL なし、 交互に 8 回) (#569)。

### Fixed — 相手の改名で同じ名前になった自分の行どうしが、 自分の peer でだけ 2 行のまま残った (#612、 #625)

他の peer はその 2 行を 1 つに畳むが、 `merge_entity_into` が翻訳した行しか畳めなかった (自分の行は、 その世界番号宛ての record
がこの先も届くのに転送先を持たない)。 自分の行どうしも畳み、 畳んだ行の世界番号を残す行の別名にする (`eidalias` に保存)。
相手が畳まれた行宛てに書いた record・削除・ref の値は残す行に届き、 engine の eid を受け取る公開の関数 (tie / untie / delete / get /
get_text / content / read_row / write_row / is_live / `*_async` など 45 個) と ref の target も入口で別名を引く (アプリが持つ畳まれた行の
eid での読み書きも残す行に届く)。 畳んだ行の slot は使い回さない。 自分の行どうしを畳んだことのない DB は atomic の読み 1 回で素通りする。

改名を混ぜた総当たりが何も飛ばさずに 1,000 回通り、 総当たりを普段の試験に戻した。 各 100 万回 (交互に 3 回ずつ): engine の `get_by_id`
1.7〜1.8 → 2.2〜2.3 ns、 `tie_to_by_id` 20.8〜21.3 → 21.0〜21.8 ns、 schema の `entity(e).set` 46.4〜46.5 → 44.6〜45.4 ns、
`entity(e).get` 6.7〜7.2 → 7.0〜8.0 ns。

### Fixed — 2 台が同じ名前の行を別々に作ると、 同じ名前の行が 2 つ残った (#178、 #525、 #529、 #531、 #546、 #567)

束ねる前に出て行った書き込みが相手で別の行として払い出され、 同じ名前の行が 2 つになった (束ねた側は数えるだけだった、
`bind_over_local_writes`)。 同じ entity の 2 行を畳む `Engine::merge_entity_into(src, dst)` を足し (src の cell を版数ごと LWW で dst
に当て、 src の世界番号を dst の別名にする。 別名は新しい file `eidalias` に置く) (#529)、 名前の Tie が届いた時に同じ名前の行を畳む
(#569)。 名前の無い record しか届かない世界番号のために、 束ねた側が 「この 2 つの世界番号は同じ entity」 を配る `Op::Alias` を足した
(`Engine::set_emit_alias(true)` の時だけ書く) (#531)。 その前段として、 op の上の bit (`0x80`) を 「知らない版は読み飛ばしてよい」
印にし、 wire と oplog の scan がその record だけ飛ばす (#525。 0.35.0 は知らない op で、 wire は batch ごと Err になり HTTP の client
は同じ batch を取り直し続けて黙って止まり、 oplog の scan は後ろの record を全部捨てた)。 知らせが作成より先に届いても、
先に届いた削除を当てる (#546、 #567)。

### Fixed — 名前を後に set した行を、 受け手が名前で束ねなかった (#544、 #566)

`upsert().set("title", ..).set("key", ..)` のように名前を後に set すると、 行の最初の record が名前でない Tie になり、
受け手はそれで新しい slot を払い出して、 後から来た名前の Tie を束ねなかった (#509 の退行)。 2 台が同じ名前の行をこの形で作ると受け手に 2
行残り、 0.35.0 の 「削除は、 その名前の行の、 削除より古い書き込みを、 どの author のものでも消す」 も黙って効かなかった。 batch
を当てる前に entity ごとの最初の名前の Tie を引いておき、 写像の無い entity の最初の record を当てる前にそれで束ねる (使うのは ACL
と署名を通る名前の Tie だけ)。 schema の書き込みは #575 から名前を最初に書く。

### Fixed — 署名を求める受け手が、 署名を確かめた bytes と違う中身を当てた (#568、 #570)

`Syncer::set_require_signature(true)` でも、 受け手は署名を `signed_bytes` で確かめ、 当てるのは wire の別の欄 (op / HLC / author)
だった。 署名を持つ peer の record を 1 つ手に入れれば、 その peer を名乗って任意の op (任意の行・列・値・Delete) を当てられ、 relay
は当てた中身と違う `signed_bytes` を次の peer に流した。 `signed_bytes` から HLC・author・op を読み (`oplog::decode_signed_bytes`)、 wire
の欄と違えば署名の失敗 (`rejected_signature`、 cursor を止める) として弾く。 正しい流れでは必ず一致する。 署名を見ない設定 (既定)
は変えない。

### Fixed — WAL を付ける前に peer id を決めた DB と、 開き直した DB で、 自分の書き込みが書き手 0 で配られた (#631、 #633)

engine の peer id は DB の header に残り、 開き直すと engine は戻すが、 WAL に渡すのは `set_peer_id` (WAL が付いている時) と #451
の作り直しだけだった。 `create*` → `set_peer_id` → `concurrentize_with_oplog` (schema の build phase → `finish_with_oplog`) の形と、 peer
id を決めた DB を開き直して `set_peer_id` を呼び直さない形で、 record が書き手 0 で WAL に載り、 書き手 1
で作った行の書き換えが相手で別の新しい行に割れた。 WAL を engine に付ける所で engine の peer id を渡す。

### Added — ホスト: DB を持つ peer の HTTP の口を sync の既定の形に (#634)

0.35.0 の HTTP は、 record を memory に預かる掲示板 (`HttpRelay`) と、 `pull` / `publish` だけの client (`HttpTransport`) だった。 ack /
floor / state / 書き手ごとの cursor を運ばないので、 HTTP で同期すると `_sync_ops` が回収されず、 抜けの検出 (#140) と取り直しも起きず、
掲示板を再起動すると record が全部消えた。 ホスト (`enchudb_transport::HttpHost` = 中継の印を立てた `Engine` + HTTP の口) と、
ホストと話す client の transport (`HttpHostTransport`) を足し、 sync の既定の形にした。 全 client がホストに送り、 ホストから受け、 record
の置き場はホストの DB だけ (再起動を越える)。 `POST /v2/publish?peer=c` は c の record を `pull_once(c)` と同じ道で当てて中継し、 WAL
を書き出してから ack を返す。 `POST /v2/pull?to=c` は書き手ごとの cursor より後のホストの `_sync_ops` (c 自身の record を除く) と floor
を返し、 cursor が ack を兼ねる。 ほかに `/v2/ack`・`/v2/floor`・`GET /v2/floors`・`/v2/state`、 前の `GET /pull` / `POST /publish`
も受ける。 ホストは client への ack を下流の消化で丸めない (`Syncer::set_host`。 丸めると止まった client が 1
台いるだけで全員の回収が止まる)。

### Added — ホストが削除を忘れてよい線を配る (#560、 #635)

消した名前の記録 (`pktombs`) と、 写像を外した後の相手の行の削除の記録 (`foreign_tombs`) は、 消した数だけ増え続けた (0.35.0
の既知の残り)。 忘れてよいのは 「全部の書き手が削除より前の自分の書き込みを出し終え、 全部の受け手がそれを受け終えた」 時だけで、
中心の無い形では決められない。 ホストがその線を配る: client は publish に 「HLC がここまでの自分の書き込みは全部 `_sync_ops`
に載っている」 時刻 (`Engine::sync_published_through`) を付け、 前の返事を全部当てた時だけ次の pull に受け終えた線を付ける。
ホストは数える client ごとの小さい方を取り、 自分の ring に残る record を越えない線 (下がらない) を pull の返事に載せる。 ホストと client
はその線より前の削除の記録を捨てる (`Engine::forget_deletes_before`。 client は返事を当てる前に忘れる)。

一度も publish していない client は線を止める (まだ出していないオフラインの行を持ちうる。 送る record が無くても publish は線を言う)。 30
日 (`HttpHost::set_silence_limit`) 黙った client は、 線とホストの `_sync_ops` の回収から外す (`Engine::forget_sync_peer`)。 戻ってきたら
pull はできるが、 自分の record のある publish は全部 `STALE` で断る (`HttpHostTransport::rebase_required()`。
留守の間に消えた行を持ったままなので、 新しい peer id の DB にホストから取り直してから書き直す)。 初めて来た client は断らない。 client
ごとの状態と線は `<cursor_path>.clients` に置き、 `cursor_path` の無いホストは線を配らない (忘れない)。

### Changed — change listener の溜めと待ちに上限 (#560、 #597、 #599、 #636、 #638)

0.35.0 では、 止まった・遅すぎる listener の間、 WAL を畳むたびに ring の残りを `append_lock` の下で写して溜めに積み、
溜めは無制限に増えた (256 MB の WAL なら畳み 1 回で最大 256 MB 分、 その間書き手は止まる)。 `oplog_sync()` は通知係の配りを待つので
listener と一緒に止まり (2 秒止まる listener で 3.8 秒)、 engine の Drop は通知係を join するので永久に返らなかった。

溜めに上限を置き (既定 64 MiB)、 越えたら溜めを捨てて listener を全部外し、 `on_detached(lost_from)` (渡せなかった最初の record の HLC)
を呼ぶ。 溜めは全 listener で 1 本なので、 1 本の遅い listener で全部が外れる (#597)。 `oplog_sync()` は 5 秒まで待って、
越えたら配らずに返る (#599)。 Drop のために、 通知係と engine が分け合うもの (配る鍵・門・起こす係・印) を engine の外 (`ChangeNotifier`)
に移し、 通知係は engine に触る所 (配る分を取り出す所) だけを門の下で行う。 Drop は 5 秒の間に 1 度も返らない listener を待たずに、
門を持ったまま残りを取り出して先へ進み、 通知係は listener が戻った後に engine に触らずに残りを配って終わる (`changefeed.seg`
がある時は残りは記録に残る)。 listener の中で engine の最後の参照を落とすと、 Drop が通知係の thread の上で自分を join して panic
していたのも直した。 ASan の下で changefeed の試験 19 本が通り、 通知係が門を見ずに engine に触る変異は `heap-use-after-free` で落ちる
(#638)。

### Fixed — I/O エラーで、 書き出しの返った table が消えた・開けなくなった・panic した (#533〜#537、 #539〜#543)

決まった書き込みの流れの全部の I/O の点で、 I/O エラー・process の死・電源断を起こして開き直す試験 (fault matrix、 #538) が 5
つを見つけた。

- 開く時に sidecar の読み込みが `EIO` だと無いものとして開き、 次の保存で正しい file を上書きした (書き出しの返った table が消えた)。 open
  を `Err` にし、 開くのをやめた engine は何も書かずに閉じる (#533、 #542)
- 列の segment を初めて開く I/O が失敗すると、 lock を持ったまま panic して lock を毒し、 consumer の thread も panic した。
  書き込みは断り (`untie` / `delete` は WAL に積む前に断り、 delete は途中まで消さない)、 読みは lock を離してから panic する (#534、
  #543)
- 伸ばす mmap が失敗すると file だけ伸び、 その後に封緘した `.crc` が開く時に合わなかった。 file の長さを戻す (別の process の readonly
  の読み手が、 伸ばしてから戻すまでの間に伸びた所まで mmap していると、 戻した後にそこを読めば SIGBUS になりうる。
  伸びた所は誰も書いていないので普通の読みは触らない) (#535、 #540)
- `.crc` をその場で上書きしていたので、 書く途中のエラー / 落ちた後に開けなかった。 tmp に書いて書き出してから rename する (#536、 #539)
- 列の定義が紐名の辞書に名前を入れられなくても成功を返し、 開き直すと列を名前で引けなかった。 定義を失敗させる (#537、 #541)

継続 fuzzing (#527) の `packed_open` が 60 秒で、 壊れた packed DB (`Engine::from_bytes`、 relay の bootstrap / wasm の入口)
が開けてしまい読みで panic する形を見つけた (header の CRC が覆わない欄が壊れて列の region がずれ、 列の header
の値の幅を確かめていなかった)。 列の header (値の幅・cell の位置・件数) を開く時に確かめて `column header corrupt` の `Err` にする。
directory の DB は列を最初に触る時に同じ検査で、 何が壊れているかを言う panic にした (#526、 #528)。

### Fixed — 消した名前と前の名前の記録が、 `oplog_sync()` の返った後の電源断で消えた (#550、 #585)

消した名前の記録 (`pktombs`) と前の名前 (`pkformer`) は、 consumer の周期 (checkpoint を進めた後) か flush / Drop でしか書いていなかった。
`oplog_sync` が返った後の周期 1 つ分 (最大 100 ms) の電源断で記録を失い、 本体に届いた削除は名前の cell が消えているので、
再生でも再配送でも名前を引き直せなかった (0.35.0 の既知の残り)。 WAL を書き出した後・本体を書き出す前に書く (`oplog_sync`、 consumer と
WAL の空け作りの書き出し、 受けた削除の後、 開く時の再生の後)。 電源断の像の試験は、 直す前は 5 回とも落ち、 直した後は 5 回とも通る。

### Fixed — consumer が寝ると決めた直後に書かれた record が、 次の書き込みまで書き出されなかった (#555、 #564)

consumer は 「WAL は空」 と見てから寝る印を立てて park する。 その間に書き手が append すると、 書き手は consumer
が起きていると見て起こさず、 record は次の append / 閉じる時 / `oplog_sync()` まで fsync も配信もされなかった (sync の表の無い DB は #500
で 1 秒の見回りが無いので、 listener は burst の最後を受け取らないまま)。 空と見た時だけ、 印を立てた後に WAL の head をもう一度見る。

### Fixed — 汚れた終了の後、 時計が戻っていると、 sync の表の無い DB のローカルの書き込みが弾かれた (#557、 #587)

開く時の HLC の種は WAL に残った record だけで、 畳んだ直後 (WAL が空) に汚れた終了をして壁時計が戻っていると、
開いた後のローカルの書き込みが前に書いた cell より古い版数を採り、 `OlderThanCell` (schema は `WriteRejected`) で弾かれた (record は WAL
に載った後)。 sync の表の無い v9 の DB (cell の版数あり) も、 汚れた終了の後に開く時は cell と tombstone の版数の最大で時計を進める。

### Performance — 開く時間 (#594、 #596、 #598、 #600、 #623)

writer で開くたびに走る仕事を減らした。 測りの道具 `examples/open_time.rs` (#594) と `examples/answer_time.rs` (#607) を入れた (子 process
に書かせて止め、 APFS の clone を新しい process で開く。 clone は page cache が別なので cold、 warm は写しを全部読んでから)。

- Leaf の空き一覧の作り直しを 1 pass に (HashSet をやめて sort + dedup、 slot ごとに header を 1 回読む): 100 万行 × 3 列 (Leaf 1 列) の
  warm の open 53.8 / 54.6 → 21.5 / 21.7 ms、 × 10 列 (Leaf 3 列) 139.9 / 140.3 → 56.9 / 56.9 ms (#594)
- きれいに閉じた時に Leaf の空き一覧を `leaf.free` に残し、 次の open は検証して入れるだけ (合わなければ作り直す): 100 万行 × 10 列 cold
  352 / 353 → 32.5 / 32.8 ms、 warm 48.3 / 50.4 → 6.4 / 6.6 ms。 kill の後は今まで通り作り直す (#598)
- 途中で切れた delete の掃除を tombstone の列の線形な走査に: 100 万 entity (削除 2 万) 4.0 → 1.3 ms (#596)
- sync の DB の `next_sync_lsn` の復元を列の 1 回の走査に: 配る分 100 万行 3.3 → 0.7 ms (#600)
- 配り済みの印: 汚れた終了の後の sync の DB は、 開くたびに 「本体にあって oplog / `_sync_ops` に無い自分の write」 を作り直す照合 (#451)
  をしていた。 書き出しのたびに、 HLC が W 以下の自分の write は全部 record が disk にある印 (W と `_sync_ops` の lsn S) を
  `sync.payload.seg` の header に置き、 開く時は印より後の cell と行だけを見る (oplog は header だけを印の位置から)。 暇な時に kill した後
  (スマホの background の kill) の open: 10 万行 × 3 列 cold 147 → 27 ms・warm 51 → 6.5 ms、 × 10 列 cold 888 → 70 ms・warm 440 → 13 ms。
  書いている最中の kill は × 10 列 cold 365.7 / 367.4 → 310.9 / 313.5 ms。 きれいに閉じた後と sync の無い DB は変わらない。 落ちた write
  (#57 / #450) の floor がまだ無い間は印を進めない (#623)

### Added — 宣言された答え: 名前を付けた購読の形を DB に残し、 開き直すと engine が張り直す (#607)

購読 (集合 / group の件数・合計 / 上位 k 件) に名前を付けて宣言すると (schema の `Query::answer(name)` / `answer_counts(name, col)` /
`answer_sums(name, col, sum_col)`。 返るのは `subscribe*` と同じ購読)、 形 (条件・group・並び) を `{db}/tables` の `ANS1` block に残し、
開き直すと engine が開く時 (WAL の再生の前) に購読を張り直す。 アプリは `Database::answer(name)` (`Answer::Query` / `Answer::Counts`)
で取るだけで、 条件を書き直さない。 開く時に張るのは route だけで、 種 (表の走査) は最初の poll が作るので、
開く時間は宣言の有無で変わらない (4 つ宣言した DB の open は宣言なしと同じ、 warm 0.7 ms・cold 2 ms ほど)。 最初の poll までの時間は、
開いてから `subscribe*` で張るのと同じ。 handle は engine が持つ購読の clone で、 落としても購読は残り、 同じ名前を 2 回取ると poll
の状態は 1 つ。 同じ名前に同じ形は何もせず、 違う形は置き換える。 readonly で開いた process の宣言は保存しない。 閉じずに落ちた後も、 WAL
の再生で戻った行が答えに入る。

### Added — 差分の位置: `poll_since(版)` / `snapshot` と、 名前付きの位置を置く local-only の表 `_cursors` (#615)

購読が渡した差分に版を付け (差分を記録するたびに +1、 始まりは時刻 (µs) << 12)、 `LiveQuery::poll_since(pos)` は版 pos
からの差分と今の版を返す (入って出た row は出ない、 出て入った row は removed と added の両方)。 `LiveCounts::poll_since` は動いた group
と今の (件数, 合計)。 続けられなければ `Err(Truncated { from })` で、 `snapshot()` で全体から取り直す。 「ここまで処理した」 版は、
`Database::prepare_cursors()` (build phase で 1 回) で作る local-only の表 `_cursors` に `cursor_set(name, Cursor { kind, pos, hlc })`
で置き、 開き直した後に `cursor_get(name)` で読む (WAL に載り、 peer には配らない)。 処理の書き込みの後に位置を置けば、 再生された DB
に位置だけが在って処理が無いことは無い (逆は在りうる = もう一度処理する、 at-least-once)。 記録は 1 購読 16 MiB まで
(`set_answer_log_limit`。 越えたら古い方から捨てて `from` を進める)。 宣言された答えは宣言時 (開く時) から、 `subscribe` の購読は最初の
`poll_since` / `snapshot` から記録する。 記録する購読の最初の poll は差分の clone が 1 つ増える (100 万行の集合の種 = 737k 行で +0.2〜1.2
ms、 ≈2%)。 `Truncated` は changefeed の記録 (#610) と共用。

### Added — changefeed の記録 `changefeed.seg`: 番号付きで残し、 開き直した後も続きから受け直す (#610、 #616)

0.35.0 では、 落ちた consumer が処理した所の続きから受け直す手が `audit(from_hlc)` だけで、 畳んだ record はそこにも出なかった。
`Engine::enable_change_log(cap)` を一度呼ぶと、 listener に渡す record を `{db}/changefeed.seg` に番号付きで残し (以後は開くたびに使う)、
番号は `ChangeListener::on_changes_at(first, records)` で渡る (既定は `on_changes` を呼ぶ)。 アプリは処理と一緒に 「次の番号」
を置いておき (`_cursors` の `CURSOR_CHANGEFEED`)、 開き直した後に `add_change_listener_from(listener, 次の番号)`
で落ちる前の続きから受け直す。 記録が捨てた番号は `Err(Truncated { from })`。 写すのは書き出した record (checkpoint までに閉じた group)
だけなので、 落ちても同じ record に同じ番号が付く。 listener が居ない間に畳んだ record も残る。 呼ばない DB には file を作らず、
動きも今のまま。

local-only の表 (`_` で始まる表) の書き込みは listener に渡さない (配り・畳む時の溜め・記録の全部、 #616)。 0.35.0
は全部を渡していたので、 listener の中で位置を local-only の表に書くと、 その書き込みが次の配りでまた届き、
書き手が止まっても配りが止まらなかった。

### Added — 位置の印: 書き換えの多い列ごとの宣言 `.marks(col)` (#578、 #640、 #641)

書き換え・削除で出ていった entity の古い entry は、 bucket を読むたびに Column と照らしていた。 `TableBuilder::marks(col)` (engine は
`declare_marks`) で宣言した列は、 書き手が置いた位置を entity ごとに覚え (匿名 mmap の位置の表、 1 件 4 B)、 書き換え・消しの時に古い
entry へ印を立てる。 印のそろった bucket の読みは、 印の立った entry を飛ばして写すだけ (Column で確かめない・往復の重複落としも無い)。
100 万行の 10% を書き換えた後、 範囲 0.1% の find 0.25 倍、 等値 + 範囲 0.54 倍、 範囲 + 等値 0.62 倍、 上位 10 件 0.83〜0.87 倍。
宣言した列の書き換えは 1 列あたり +20〜40 ns (位置の表を引いて bit を立てる)。 宣言は `{db}/tables` の `MRK1` block に残り、
開き直すと戻る。 build のたびに書いた印がその表の印の全部 (書かなければ外れる、 handle だけの build は変えない)。 円柱を組む前 (起動時の
build) に宣言すること (組んだ後の宣言は開き直してから効く)。 Leaf の列は断る。

宣言の無い列は前と同じ道を通る。 0.36 を切る前の測りで、 宣言の無い列の bucket も印の置き場を持っていたのを外した (値がみな違う列 20
万行の bucket 1 個あたり 116.7 → 92.7 B、 0.35.0 は 76.7 B。 社員の表 100 万行の RSS 395 / 399 → 361 / 373 MB、 #578 の前は 363 MB)
(#640、 #641)。

### Performance — sync の記録: `.eidmap` の追記・消した名前の記録の大きさ・purge の WAL (#560、 #629、 #630、 #561、 #632)

pull で何か当てるたびの書き出しが `.eidmap` を毎回全部組み直していた (新しい行を 1 件受けただけでも写像の数に比例)。 変わった key
の今の中身だけを `eidmap.log` に追記し (1 record 32 B、 FNV-1a 32 付き)、 record が生きている記録の 2 倍 + 1024 を越えた時・log
が信用できない時・きれいに閉じる時にまとめ直す。 新しい行を 1 件受けた pull の後の書き出しは、 写像 1 万 9 → 8.9 ms、 10 万 12 → 8.9 ms、
100 万 40 → 9.1 ms (残りは他の sidecar と本体の書き出し)。 ついでに、 逆写像を別の key に張り替えた時に前の key の前向きの写像が残り、
slot を使い回した後にその世界番号宛ての record が新しい住人に入った穴 (0.35.0 にもある) を直した (#629)。

消した名前の記録は 1 つ 32 B (8 byte 以下の名前はその中、 長い名前だけ別の置き場) にし、 名前 → 番号を開番地の表に、 受け手が lock
を取らずに弾く bit の表を名前 1 つに 16 bit 以上を保って作り直す形にした (file の形は同じ)。 数の名前 100 万で 1 つあたり 147 → 75 B (slot
を外した後 42 B)、 文字の名前 (~11 B) 147 → 94 B、 引く (当たり) 98 → 64 ns、 bit の表の素通り 10 万鍵 17.4 → 1.0 %・100 万鍵 85.2 → 1.5 %
(#630)。

`_sync_ops` の行を消す purge だけが `Op::Delete` を WAL に積んでいた (行を書く Tie は積まない)。 落ち着いた sync の DB では自分の record 1
つにつき後から Delete 128 B が載り (3 列の upsert 528 B に 512 B、 +97 %)、 WAL が満杯で Delete が落ちると自分の floor を上げて相手全員を
bootstrap に回した。 purge は WAL に積まず、 削除の版数は WAL の時計から採る。 汚れた終了の後の照合 (#451) は engine 内部の表の slot
の削除を見ない (#632)。 同じ purge の、 引けない行を `delete()` に落とす道 (内部の行は WAL の空きを待たない約束を破る唯一の道) も外した
(#592)。

### Performance — schema の書き込み (#521、 #644、 #645)

書き込みの builder は `set(col, val)` のたびに列の名前を `String` に写して積み、 commit で引き直していた (1 行 5 列の insert
で確保と解放が 9 回ずつ)。 set の時に列を引いて、 列への参照と値だけを積む。 dbq (100 万行、 1 行 1 commit、 6 seed) の insert_row 309.0 →
190.9 ns (1.62 倍)、 insert_bulk 305.2 → 189.1 ns で、 SQLite の 1 transaction の insert (in-memory 196.0 ns、 file・同期なし 229.4 ns)
より速い。 列の名前の大文字小文字・知らない列の `UnknownColumn` などの振る舞いは変えていない (#521)。

名前の確かめ (#603) と名前のカードを最初に書く並び (#575) で、 名前のある表の insert は 1 行 381〜389 ns になっていた (0.35.0 は 309〜318
ns、 #644)。 値がみな違う名前の bucket を初めから 4 件分で作り (空の backing を作ってすぐ捨てていた)、 並びは Vec を作らず名前の列 →
残りの列の 2 回なめる形にした。 dbq (3 回の中央値) の insert 1 行 (WAL なし) 389 → 285 ns、 まとめ 382 → 276 ns、 WAL あり 760 → 650 ns
(名前を確かめない形は 290 / 276 / 671 ns)、 1 行の heap の確保 8.03 → 6.01 回 (0.35.0 は 5.00 回)。 delete 1 行は 631 → 636 ns
で変わらない (↑ 上げる時の注意) (#645)。 #521 の数は別の日の測り。

### Performance — 索引の読み (#520、 #522、 #524、 #558、 #574)

古い entry の印のある bucket は、 次に書かれるまで読みのたびに全部を Column と照らし続けた (1 割の行を書き換えた後の範囲 10% の find が
static の 19 倍)。 書き手が触らないまま照らすのが 2 回目 (1024 件より短い bucket は 3 回目) 以降なら、
読み手がその値の鍵を待たずに取れた時に詰め直してから写すだけで読む。 dbq (100 万行) の churn の後の範囲 10% の find 391.7 → 25.3 µs (15.5
倍、 static の 20 µs に並ぶ)。 上位 k 件・最小 / 最大と sparse の run は詰め直さない (#520)。

値の順の読み (上位 k 件・最小 / 最大) の確保と二分探索を減らした: bigint の ts の churn の後の上位 10 件 755 → 431 ns (1.75 倍、 SQLite
in-memory 492 ns)、 最大 234 → 132 ns (1.78 倍、 SQLite 197 ns)、 age (dense の bucket) の上位 10 件 1.4〜1.5 倍 (#522)。
書き換えの多い列の bucket の詰め直し (512 件以上の整列を基数 sort に、 照らしを分岐なしに、 照らした列をそのまま backing に) と書き手の印
(epoch の pin を 1 回に、 印の列の容量を残す) を軽くした: live の noop-flip の 100 件まとめ 1.22〜1.25 倍、 1 件ずつ (F=10) 1.32 倍、
churn の後の [読む 読む 書く] 1.32 倍 (#524)。

bucket の 「頭の昇順の長さ」 を書き手が push ごとに保つのをやめ、 範囲の読みが読む時に探す (#481 の後は範囲の読みしか使っていなかった)。
書き手 1 本の insert 156.5 → 132.8 ns (0.85 倍)、 書き手 4 本は揺れの中。 0.33.0 の節の 「上位 10 件 363 ns、 最小 100 ns (#479)」
は当時の経路の記録 (#558、 #574)。

### Performance — live の購読 (#518、 #519、 #532、 #642、 #643)

記録の無い親 (登録の後に一度も評価していない会社) の書き換えで、 答えが変わらないのに配下を全員評価し直していた。 「評価でこの entity
を真と読んだ」 印を節ごとに持ち、 印が無ければ引かない。 会社への 1 回目の書き込み + poll: 社員 1 万人 49584 → 167 ns、 live の bench の
noop-flip F=1000 1 件ずつ 4.92 → 0.17 µs (#518)。

束ねた family の poll を軽くした (鍵の表を u64 の二分探索で引く、 印の buffer の使い回し、 短い並びを heap に置かない、 評価と当てを 2
段に、 差分の整列を (id, 添字) で): 購読 1 万本・100 件まとめ 0.770 → 0.482 µs (1.60 倍、 DD 0.592 µs) (#519)。 2
段にした時に評価の置き場に根の全員分を一度に置き、 最初の poll と大きい書き込みの後の RSS の峰を上げていた (社員 100 万人の行の購読で 58 →
80 MB) ので、 1024 人ずつに区切った: 80.7 → 58.7 MB、 書き手 8 本 125.4 → 86.1 MB (常に持つ heap は同じ) (#642、 #643)。

3 つ以上の table の組 (`LiveMultiJoin`) の段ごとの置き場を、 1 本の木から 2 本の鎖 (同じ前の段の組を持つ兄弟 / 同じ row) にした: user 100
万 × 会社 1 万 × 店 2000 の 1 万件まとめ 123〜137k → 268〜272k ops/s (DBSP 8 worker のいちばん良かった回 184k の 1.46〜1.48 倍。 0.35.0 は
0.85 倍で負け)、 100 件まとめ 65〜76k → 143〜158k、 1 件ずつ 73〜75k → 142〜149k。 長く回した形 (300 万 op を 10 秒で打ち切り) は
108〜111k → 192〜198k (DBSP 8 worker 160〜177k) (#532)。

### Added — 不変量の検査 `Engine::verify_invariants` (#602)

`verify_invariants() -> Invariants { violations, warnings }` (O(DB の大きさ)、 書き手と並走しない所で呼ぶ): Leaf の cell の slot
が全部読める・空きの一覧が範囲の中で重ならない・空きの中に live の slot が無い、 途中で切れた delete が無い、 Tag の cell
の語が辞書にある、 EntitySet の生きている数と bitmap が合う。 表ごとの名前の重複は警告。 収束の総当たり・電源断の像の検証・調査に使う。

### その他

- `Ravn::follow` が、 peer を設定した DB で頭なしの eid を返していた (`reverse_follow` と食い違い、 `bfs` は輪で戻った始点を別の entity
  と見て再訪した)。 `make_eid(peer_id, v)` で返す。 `Engine::get` の Ref の値と `Engine::pull` は doc 通り頭なしのまま (#556、 #584)
- `OpLog::lock_session` は `append_lock` を持ったまま待つ flock を取っていたので、 同じ process で同じ WAL を開いた前の `OpLog`
  が残っていると開き直しが永久に止まった。 待たずに試す (#561、 #592)
- `enchudb-cli` の stats は、 0.34 から常に 0 の `queue_len` / `pushed` / `applied` を出さない (#562、 #586)

### Tests・CI・文書

- 継続 fuzzing (`fuzz/`、 cargo-fuzz + AddressSanitizer、 外から届く bytes を読む 5 つの入口を毎日 10 分) と coverage の地図 (master
  ごと、 gate はしない。 最初の地図は行 89.47%) (#98、 #527、 #530)
- I/O の点ごとの故障の試験 (fault injection と crash matrix、 `tests/fault_matrix.rs`、 feature `crashsim`) (#98、 #538)
- loom で `row_lock.rs` の code そのものを走らせる (#563、 #591)。 同じ cell の書き手の WAL の順と当てる順を割り込み点で確かめる (#563、
  #590)。 WAL の割り込み点の置き場を WAL ごとに (#579、 #580)。 作成より先に削除を受けた行の slot が生きたまま残らない (#549、 #583)
- 揺れていた試験: #604 / #605、 #611、 #618 (`Engine::wal_room_wait_timeouts()` を足し、 reclaim
  の時間でなく空きの待ちが上限に達した回数で見る)、 #619、 #523 / #626、 #637 / #639
- 文書: cli の stats・`crash_writer`・changefeed の module doc (#562、 #586)、 `order_by` の同じ値の中の順と page の境目 (#559、 #589)、
  `append_bucket` の並行契約の comment (#562、 #593)、 README の同期の節 (削除優先・改名の時刻・自分の行の畳み、 #624、 #627)

### 既知の残り

- WAL 付きで書き手の thread を増やしても速くならない (0.35.0 と同じ、 #506)
- 名前のある表で、 名前で一度も引かない表の delete は、 名前を確かめない形より遅い (636 ns と 385 ns、 #645)
- engine を直に使う書き手 (名前でない列を先に tie する、 名前の列を untie する) は名前の無い行を作れる (#575)。 名前の Tie が、 entity
  の最初の record より後の別の batch で届くと、 受け手は名前で束ねない (#566)
- `Op::Alias` を受けた時に 2 つの世界番号のどちらにも行が無い peer は何もしない。 その後に 2 つの世界番号の record が別々に届くと 2
  行になりうる (#531)
- live-state の bootstrap (state record で行を運ぶ形) は前の名前を運ばない (HTTP の bootstrap の sidecar は運ぶ)。 `merge_entity_into`
  で畳む間に src に当たる他の書き込みは失われうる (sync の当ての中で呼ぶので、 当ては止まっている) (#569)
- 改名の後に前の名前で作った行も、 前の行の削除より前に作られていれば一緒に消える (改名より先に削除を受けた peer に合わせる)。
  名前の年表と束ねた identity のカードは書き出す時と閉じる時に `pkformer` に書くので、 落ちた後に残るのは書き出した所まで。 語を回収する
  DB では、 年表の Tag の値が古い番号になりうる (#617)
- 削除を知らない書き手が、 削除より後に消えた identity 宛てに書いた cell は、 残る identity の側に残る (#606)
- 畳まれた自分の行を指す ref の cell は書き換えない: 読みは転送で残す行に届くが、 `where_ref(col, 残す行)` の逆引きには出ない (#625)
- ホストは pull のたびに `_sync_ops` を全部読む (100 万行で重い)。 ホスト 1 つ = DB 1 つ (#634)。 ホストを通さない形 (peer
  直・`HttpRelay`) では削除の記録 (`pktombs` / `foreign_tombs`) は減らず、 線を知らない古い client がホストに来ている間も線は進まない
  (#635)
- 宣言された答えの状態はメモリだけなので、 開き直した後の `poll_since` は必ず `Truncated` (状態を region に置く形はまだ) (#607、 #615)
- 列の segment を初めて開く失敗は、 汚れた終わり方の後に開く途中で走る所 (索引の組み直し・oplog
  に載っていない書き込みの作り直し・途中で切れた delete の仕上げ) と、 sync で届いた Delete を当てる道では今まで通り panic する (#543)
- 故障の試験が点を置いていない I/O: sync の payload の ring、 辞書の参照数、 pack / unpack / migrate / snapshot、 BlobStore、
  `Path::exists()` が飲み込む stat のエラー (#538)。 header の CRC は `[0..64)` しか覆わない (後ろの欄の破損は列の header の検査で止まる、
  #528)
- OS が msync の前に本体の page を先に書いた所で落ちた時は、 消した名前の記録を書く順では防げない (#419 と同じ扱い、 #585)
- 3 つ以上の table の組の購読は、 長く回すと出力の組の `Vec` の確保と解放が約 3 割 (公開 API の形
  `TupleDelta { added: Vec<Vec<EntityId>> }` の差、 #532)。 live の noop-flip の 100 件まとめは DD の 0.65〜0.68 倍 (#524)
- `order_by` の同じ値の中の順は決めない。 決めた順 (値, eid) で並べる・keyset で page を切る手段は無い (#589)

## 0.35.0 — 2026-10-19

minor。 on-disk 形式 (segment・`.eidmap`・WAL の record) と wire 形式は 0.34.0 と同じ (開き直しも sync もそのまま)。 sync の表を持つ DB で
主キーのある行を消すと、 DB directory に新しい file `pktombs` ができる (0.34.0 の binary は読まずに開ける)。 sync の答えが peer ごとに
恒久に割れる穴を 3 つ塞いだ: 同じ author が 1 回の配りの中で行を消して同じ主キーで作り直した時 (#508)、 作成より先に Delete が届いた
時 (#490)、 違う author が同じ主キーの行を作って片方が消した時 (#513)。 sync の表を持つ DB で、 WAL が一度満杯になるとその後の record
がほぼ全部配りから落ちていたのを直した (#511、 #515)。 並行の書き込みで、 同じ cell の書き手どうしの WAL の順と当てる順のずれ (#503)
と、 sync の DB で WAL が満杯の時に行を握った書き込みが 5 秒止まる所 (#502) を直した。 WAL に積む所の lock と時計を軽くした (#506 の一部)。

**上げる時の注意**:

- 主キーのある表の削除は、 sync で 「主キーが同じなら同じ行」 として当たる: 削除は、 その主キーの行の、 削除より古い書き込みを、
  どの author のものでも消す。 削除より新しい書き込みは残る (主キーの cell の無い行として)。 0.34.0 までは、 違う author が別々に
  作った同じ主キーの行が、 peer によって残ったり消えたりした (#514)
- sync の表があり、 `_` で始まらない表に主キーがある DB で主キーのある行を消すと、 消した主キーと削除の版数を DB directory の
  `pktombs` に覚える (追記。 減らさない = 消した主キーの数だけ増える。 見積もり: 主キーの違う行 100 万件で memory 約 110 MB・
  file 約 40 MB)。 `db_files::PKTOMBS` が増え、 `db_files::ALL`・`BOOTSTRAP` と `snapshot_export` に入る。 0.34.0 の binary は
  `pktombs` を読まない (開いても壊れないが、 その間に消した主キーは覚えない)。 0.34.0 の複製 (`is_copyable_entry`) と旧 client の
  bootstrap は `pktombs` を運ばない (#514)
- sync の DB で主キーのある行を消す速さは 0.96〜0.98 倍 (50 万行の schema の `delete()`。 主キーの無い表と sync の無い DB は 0.98 倍
  以上) (#514)
- 作成より先に届いた Delete (写像の無い Delete) は捨てずに覚え、 `SyncOutcome` の `dropped_unresolved` でなく `applied` に数える
  (#510)
- WAL の data の record は、 末尾の閉じの Commit 1 つ分 (112 byte) の空きを使わない。 同じ大きさの WAL に入る record はその分だけ
  少ない (#512)
- sync の表を持つ DB で WAL が満杯になると、 書き手は畳むのを待って書く (sync の表の無い DB と同じ。 0.34.0 までは record を WAL に
  載せずに落とし、 #57 の取り直しに回していた) (#512、 #516)
- 同じ cell を並行に書いた時に読める値は、 WAL の最後の record と同じになる (開き直した後・change listener の写しとも同じ)。 sync の
  表のある DB で、 並行のローカルの書き込みが `Err(OlderThanCell)` で弾かれなくなる。 WAL 付きの engine 直の書き手 8 本 (別々の行)
  は 0.88 倍 (#505)
- oplog の crate が parking_lot 0.12 に依存する。 Apple の aarch64 (macOS / iOS) では、 HLC の時刻を thread ごとに counter
  (`cntvct_el0`) で進め、 1 ms ごとに `SystemTime::now()` で読み直す (HLC の決まり = WAL の順に単調・重複なし は同じ) (#507)
- 公開 API が増えた: `Engine::remote_delete_apply_foreign`、 `EidTranslator::if_unmapped` (#510)、 `Engine::bind_remote_eid_by_pk`、
  `Engine::reserve_remote_eid_for_pk`、 `PkValue`、 `Engine::deleted_primary_key_count`、 `db_files::PKTOMBS` (#514)、 test 用の
  `OpLog::keep_commit_room_for_test` (`#[doc(hidden)]`、 #512)

### Fixed — 違う author の同じ主キーの行と削除が入れ違うと、 peer が恒久に食い違った (#513、 #514)

主キーのある表で、 A が行 z を作り、 B が (A の z を見ずに) 同じ主キーの z を作り、 A が z を消すと、 A は後から届いた B の z (A の
削除より古い) を、 束ねる行がもう無いので新しい行として生かした。 B の z を先に受けた peer では、 A の削除が束ねた行ごと消すので z は
無い。 消した主キーと削除の版数を覚え、 後から届いた同じ主キーの行に当てる (受け手が生きた行を持てば束ねた行に、 無ければ払い出す
slot に)。 作成より先に届いた削除 (#490) も、 その主キーの削除として覚える。 削除の道では主キーを読んで積むだけで (表に載せるのは
引く時と書き出す時)、 受け手は覚えた主キーを 64 KiB の bit の表で先に弾く。

pull の順を変えた peer どうし・再起動・同じ主キーへの 2 つの削除の順などの 8 本の test で、 どの peer も同じ答え (0.34.0 では対照の
1 本以外の 7 本が落ちる)。 sync の DB で主キーのある行を消す速さは 0.964 倍 (主キー = number)・0.976 倍 (tag) (50 万行。 削除の
たびに主キーを読んで積む十数 ns)、 主キーの無い表は 0.981 倍、 sync の無い DB は 0.993 倍。 受け手が当てる速さは 0.986〜1.004 倍。

### Fixed — 作成より先に届いた Delete で、 消えた行が受け手で生き返った (#490、 #510)

A が作った行を B が消し、 3 台目が A より先に B から pull すると、 3 台目は写像の無い Delete を捨て、 後から A の作成を受けて行が
生き返った (pull する順だけで peer が恒久に食い違う)。 写像の無い Delete の削除版数を #166 の退避表 (`foreign_tombs`。 `.eidmap` に
残るので再起動も越える) に載せ、 作成が届いて slot を払い出す時に書き戻す。 削除より古い record は tombstone の判定で弾かれ、 新しい
record は当たる (LWW は写像のある Delete と同じ)。 受け手が同じ主キーの行を持つ時 (#141 で束ねる) は、 束ねた行に削除を当てる。
受け手が当てる速さは 4 種類とも 0.986〜1.033 倍。

### Fixed — 同じ author が 1 回の配りの中で消して作り直した行が、 受け手で割れた (#508、 #509)

受け手は主キーの照合 (#141) を batch を当てる前にまとめてしていたので、 同じ batch の前の record (同じ主キーの行を消す Delete など)
を当てる前の状態で引いた。 主キーのある表で、 同じ author が 1 回の配りの中で行を消して同じ主キーで作り直すと、 受け手の行の集まりが
author と違った。 record を当てる直前に 1 件ずつ照合する (1 件ずつ届けた時とまとめて届けた時で答えがそろう)。 受け手が当てる道の仕事は
同じ (主キーのある表の insert は、 batch ごとに呼んでいた何もしない `rebuild()` が減る)。 速さの測りは揺れが大きく、 1・2 回目は
同じ版どうしも 1 回ごとに 0.39〜2.70 倍動いて決まらず、 測り方を変えた 3 回目 (受け手を 5 回作り直して一番速い回) で 3 種類とも
0.98 倍以上。

### Fixed — sync の DB で WAL が一度満杯になると、 その後の record がほぼ全部配りから落ちた (#511、 #512、 #515、 #516)

sync の表を持つ DB は、 WAL の空きを待つ書き手がいると畳まず、 満杯の時に空きが閉じの Commit (112 byte) より小さいと開いた group を
閉じられず、 畳む時に孤児の group として配りから落とした。 一度満杯になると、 その後の record がほぼ全部落ちた (WAL 256 KiB に
書き手 1 本で 20 万回書くと 197,953 件。 本体には当たり、 #57 で相手が取り直す)。 data の record は閉じの Commit 1 つ分の空きを
残し、 空きを待つ書き手がいても畳む。 書き手が積み続けていて畳めなかった時は、 閉じ直して畳み直す (4 回まで)。 やり直しが尽きても、
書き手が積み続けていたせいなら 「畳めなかった」 と覚えない (覚えると、 その後 10 ms の間に満杯にぶつかった書き手が待たずに、 1 回で
数千件落とした。 #515)。 `_sync_ops` の purge は、 bridge と同じ lock を握る前に WAL の空きを待つ (握ったまま待つと互いを待った)。 畳む時に落とした
孤児の group の record も `wal_dropped_records()` に数える。

同じ形 (WAL 256 KiB に 20 万回) の落ちは、 0.34.0 の 195,906〜197,953 件 (書き手 1・4・8 本) から、 書き手 1 本で 0、 4 本で 0〜68 件、
8 本で 0〜189 件に (CPU が混んでいるほど増える。 書き手 4・8 本の落ちは sync の表の無い DB にもある形、 既知の残り)。 書き込みの速さは変わらない (#512 と #516 のどちらも、 書き手 1 本・8 本、 sync の表あり・なしの
4 種類とも 0.98 倍以上)。

### Fixed — WAL がある時、 同じ cell を並行に書くと WAL の順と当てる順がずれた (#503、 #505)

書き込みは WAL に積んでから、 当てる間だけ行の lock を握っていた。 同じ cell を並行に書く書き手どうしで、 WAL の順 (= HLC の順) と
当てる順が入れ替わり、 読める値と WAL の最後の record が違った (開き直すと値が変わる。 change listener の写しとも違う)。 sync の表の
ある DB では、 後から当てる古い版の書き込みが `Err(OlderThanCell)` で弾かれた (誤報の警告つき)。 WAL がある時は行の lock を握って
から積み、 当て終えてから離す (`try_tie_to_by_id`、 `try_tie_text_to_by_id` と `tie_bytes_to_by_id` の Tag の道、
`try_tie_ref_to_by_id`、 `untie_by_id`、 `delete`)。 WAL の無い engine は今まで通り当てる間だけ握る。 書き手 8 本が同じ cell に
1 回ずつ × 1 万回: 0.34.0 は 26〜44 回ずれた → 0。 WAL 付きで書き手 8 本が同じ cell を取り合う形は 2.7 倍。 WAL 付きの engine 直の
書き手 8 本 (別々の行) は 0.88 倍、 ほかの書き込み (書き手 1 本、 schema、 WAL なし) は 0.98 倍以上。

### Fixed — sync の DB で WAL が満杯の時、 行を握った書き込みが 5 秒止まった (#502、 #504)

sync の書き出し係 (bridge) が `_sync_ops` / `_sync_peers` の行に書く時、 ユーザの行と同じ stripe の lock を使っていた。 ユーザの行を
握った書き込み (schema の `commit()`・Leaf の書き込み・`write_row` の中の書き込み) が WAL の空きを待つと、 空きを作る bridge が、
下位 bit の同じ内部の表の行でその lock を待ち、 書き込みは待ちの上限 (5 秒) まで止まった。 内部の表の行は後ろの別の stripe (256 本)
を使い、 握る順は 「ユーザの行 → 内部の表の行」 だけになる。 sync の DB (WAL 256 KiB) で行を握った書き込みと Leaf の書き込みを
5 万回ずつ: 0.34.0 は 2 本とも 5.0 秒止まった → 一番長い止まりが 0.2 秒。 書き込みの速さは 8 種類とも 0.98 倍以上 (1 種類は 1 回を
長くした測り直しで)。

### Changed — WAL に積む所の lock と時計を軽くする (#506 の一部、 #507)

`OpLog` の `append_lock` と `hlc_state` を parking_lot の `Mutex` にした (std の `Mutex` は macOS では pthread の mutex で、 取り合う
たびに待つのも起こすのも system call だった)。 Apple の aarch64 では、 HLC の時刻 (ms) を thread ごとに 「前に読んだ時刻 +
`cntvct_el0` の進み」 で出し、 1 ms ごとに `SystemTime::now()` で読み直す (ほかの target は今まで通り毎回読む)。 鍵を持たない時は、
append のたびに鍵の `RwLock` を読まない。 1 つずつ前の段と比べて: lock で WAL 付きの書き手 8 本が 1.13〜1.20 倍、 時計で WAL 付きの
書き込みが 1.06〜1.13 倍 (同じ cell を 8 本で取り合う形は 1.22 倍)、 鍵の印で WAL 付きの engine 直の書き手 1 本が 1.035 倍。

### 既知の残り

- WAL 付きで書き手の thread を増やしても速くならない: 書き手 8 本の合計は 1 本の 0.2〜0.4 倍 (WAL を 1 本にして順に積む限り、
  record ごとの lock の受け渡しが残る。 #506、 README の Concurrency)
- 消した主キーの記録 (`pktombs`) は減らない
- 同じ entity の主キーでない Tie が主キーの Tie より先に届くと、 主キーで束ねられず、 削除も当たらない (#141 と同じ制約)。 行の主キー
  を書き換える形と、 text (Leaf) の主キーは扱わない
- 削除が本体に書き出された後、 覚えた主キーが書き出される前に電源断・強制終了が来ると、 その主キーは覚えていない (その主キーは
  0.34.0 の動きに戻る)
- 作成より先に Delete を受けた entity に、 後から削除より古い作成が届くと、 空の slot が live で残る (`Engine::entity_count` が 1 多い。
  表の行・where には出ない)。 作成が最後まで届かない entity 宛ての Delete も退避表に残り続ける
- 書き手を 4・8 本にして WAL の満杯をくり返すと、 sync の表の有無によらず落ちる回があり、 CPU が混んでいるほど増える (WAL 256 KiB に
  20 万回で、 sync の表の無い DB は負荷 11 の時に書き手 8 本で 20 回中 5 回・最大 9 件、 負荷 20〜38 の時に 0〜55 件。 sync の表ありは
  負荷 20〜38 の時に 0〜189 件)。 sync の表の無い DB の落ちは 0.34.0 にもある形 (同じ条件で 0.34.0 と交互に回して同じくらい)。 sync の
  相手は #57 で取り直す。 WAL を大きくすると満杯になりにくい

## 0.34.0 — 2026-10-17

minor。 on-disk 形式・wire 形式は 0.33.1 と同じ (開き直しも sync もそのまま)。 非同期の名前の書き込み (`tie_async` など) は、 呼んだ
thread がその場で書くようになった (返った時に読める)。 書き込みの queue と、 それを当てる裏の thread の仕事を外し、 WAL の無い engine
は裏の thread を持たない。 並行の形にする時に確保していた queue の分のメモリ (max_entities が既定の 16M なら、 WAL 付きの DB
1 つで約 128 MB) を使わない。 change listener が遅い・止まっていても WAL を畳めるようにした: 0.33.1 までは、 listener を登録した DB
で書き込みが続くと、 WAL の record の 2〜7 割が listener に届かなかった (#499)。 `wal_dropped_records()` が同期の書き込みの WAL 落ちも
数える (#454)。

**上げる時の注意**:

- `*_async` (`tie_async` / `tie_text_async` / `tie_bytes_async_by_id` / `tie_ref_async` / `untie_async` / `delete_async` /
  `content_async` と `_by_id` の形) は、 返った時に本体に当たっていて、 WAL 付きなら WAL にも載っている。 書く仕事は呼んだ thread が
  する。 WAL が満杯に近い時は、 同期の書き込みと同じく裏の thread が畳むのを待つ (最大 5 秒)。 build phase (並行の形にする前) でも
  書ける (前は tie 系が panic、 untie / delete は黙って何もしなかった)。 `delete_async` は同期の `delete` と同じになる (その場で振った
  版で消すので、 答えは同じ) (#497)
- 互換のために残すもの (中身は空): `flush_writes` は何もしない、 `pending_writes` は 0、 `write_queue_capacity` は None、
  `EngineStats` の `queue_len` / `pushed` / `applied` は 0。 queue の cap を取る口 (engine の `create_concurrent_with_oplog_queue_cap` /
  `open_concurrent_with_oplog_queue` / `concurrentize_with_oplog_queue` / `concurrentize_queue`、 schema の
  `open_with_oplog_with_queue` / `finish_with_oplog_with_queue` / `finish_concurrent_with_queue`) は cap を受け付けて使わない (#498)
- `enchudb_engine::write_queue` module (`WriteQueue` / `Op` / `DEFAULT_WRITE_QUEUE_CAP`) は無くなった (#498)
- WAL の無い並行の engine (`concurrentize` / `create_concurrent` など) は裏の thread を持たない (#498)
- change listener の `on_changes` は、 通知係の thread (`enchudb-notifier`、 WAL 付きの並行の形で listener が居る時だけ居る) と、
  `oplog_sync()` を呼んだ thread から呼ばれる (前は WAL の書き出し係の thread)。 まだ渡していない record はメモリに溜まる (止まった
  ままの listener の間は増え続ける。 `Engine::change_backlog_len()` で見える) (#500)
- `wal_dropped_records()` は同期の書き込み・辞書の record・中継の WAL 落ちも数える。 0.33.1 までは 0 のままだった DB でも、 0 で
  なくなることがある (#497)
- 公開 API が増えた: `Engine::change_backlog_len`、 `OpLog::iter_from_with_tail` (#500)

### Fixed — change listener が WAL を畳むのを止め、 書き込みが待たされ、 record が listener に届かなかった (#499、 #500)

listener の callback を WAL の書き出し係 (consumer) が呼んでいて、 callback の間は WAL を畳めなかった。 また listener が居る DB は、
listener に配り終えるまで畳まず (#337)、 畳む道も append の途中の書き手が 1 本でも居ると畳まない形だった。 書き手が動いている間は
畳めず、 空きを待つ書き手はすぐ諦めて、 record を WAL に載せずに落とした (本体には当たっている。 listener と同期の相手には届かない。
相手は #57 の floor で取り直しに回る)。

配信を通知係の thread に移し、 畳む時は、 まだ渡していない record をメモリの溜めへ移す (listener には溜めから先に、 順に 1 回ずつ
渡す。 Commit で閉じていない末尾は、 その group が閉じた時に頭として渡す)。 sync の bridge が無ければ、 listener が居ても append を
止めたまま畳む。 `oplog_sync()` が自分の分を配り終えてから返る約束は同じ。

WAL 64 MB、 listener 1 つ、 書き手 1 本が 200 万回書く (100 回ごとに commit): 0.33.1 は listener (0 µs / 1 ms) に 200 万件中 104〜156
万件しか届かなかった (3 回。 60 秒待っても届かない。 0.33.1 は同期の書き込みの WAL 落ちを数えないので `wal_dropped_records()` は
0)。 #498 の engine では 48 回とも 44〜148 万件 (中央値 96 万件) が落ちた。 直した後は 24 回とも落ち 0 で、 200 万件が順に 1 回ずつ
33〜35 ms (中央値) で届く。 1 回 5 ms の listener (WAL 256 KiB、 20 万回): 前は 1 回も畳めず 19.8 万件が落ちた → 98 回畳んで落ち 0。
止まった listener: 前は書き手が 30 秒止まった → 書き手は止まらない (11 ms)。 listener の居ない書き込みは変わらない (0.987〜1.021 倍)。

### Changed — 非同期の名前の書き込みを呼んだ thread がその場で書く (#496、 #497)

0.33.1 までは `*_async` を write queue に積んで返り、 裏の thread (consumer) が後から当てて WAL に載せていた (返った後の読みは
`flush_writes` で待つ)。 書き手が裏の thread を待つ所 (queue が満杯の時・`flush_writes`・Drop) があり、 WAL 付きでは consumer が
まとめて載せる所で WAL が満杯になると、 その束を落とした (WAL 64 MB に 110 万個の値を `tie_async_by_id` などで書くと、 24 回中 18 回、
最初の束だけで 53.8〜69.8 万件)。 呼んだ thread がその場で同期の道 (`tie_to` などと同じ) で書く形にした。 範囲の確かめ (entity が紐の
table の外なら panic) は今まで通り。 1 回の時間 (flush まで) は WAL 付き 103.4 → 90.7 ns、 WAL 無し 26.8 → 20.1 ns。 落ちる束は無く
なった。

### Fixed — 同期の書き込みの WAL 落ちを数えていなかった (#454、 #497)

`wal_dropped_records()` は consumer がまとめて載せる道の失敗だけを数えていて、 同期の書き込み (`tie_to` など)・辞書の record・中継の
失敗は数えていなかった。 全部数える。 doc を #57 の後に合わせた (落ちた record は floor を上げて相手に取り直させるので、 届かない
ままにはならない)。

### Changed — 書き込みの queue と consumer の適用を外す (#496、 #498)

`*_async` もその場で書くので、 write queue と、 それを当てる仕事が無くなった。 queue 2 本・積んだ数と当てた数・`apply_op`・consumer の
取り出し・Drop の当て終わり待ちと、 並行の形で entity を払い出すたびに足していた共有の数え 2 つを外した。 WAL の無い engine は
裏の thread を持たない。 WAL 付きの裏の thread (100 ms ごとの書き出し、 満杯に近い時に畳む) は今まで通り。

DB を 8 個 (max_entities は既定の 16M) 開いたまま持つと、 1 個あたりの最大 RSS が WAL 付き 128.6 → 0.54 MB、 WAL 無し 40.5 → 0.50 MB。
並行の形にする時間は 18.1 → 9.4 ms / 12.2 → 9.2 ms。 書き込みの道は変わらない (0.98〜1.01 倍)。 並行の形での insert (WAL 無し、
書き手 8 本) は 1.08 倍。

## 0.33.1 — 2026-10-16

patch。 on-disk 形式・wire 形式・答えは 0.33.0 と同じ。 schema の handle が表を `Arc` で数えずに借りるようになり、 書き手や読み手を
並べた時の取り合いが無くなった (書き手 8 本 6.5 倍、 読み手 8 本 18 倍)。 書き手の engine は WAL の flock を開いている間 1 回だけ
取るようになり、 WAL 付きの書き込みが 3〜5 倍速くなった。 辞書の索引を空き不足で伸ばせない間、 insert のたびに今の表をなめ直して
いたのを直した (#488)。

**上げる時の注意**:

- WAL 付きで開いた書き手の engine は、 閉じるまで WAL の file の flock を持つ (前は record ごとに取って外した)。 同じ WAL に別の
  process が record ごとの flock で追記しようとすると、 閉じるまで待つ (書き手の process は `.db.lock` で 1 つなので、 今までも
  そういう process は居ない) (#494)
- oplog の公開 API が増えた: `OpLog::lock_session` / `OpLog::session_locked` (#494)

### Fixed — 辞書の索引を空き不足で伸ばせない間、 insert のたびに今の表をなめ直していた (#488、 #489)

辞書の索引は、 語数が今の表の半分を超えると、 新しい語の insert のたびに表を伸ばそうとする。 新しい表を書く空きを、 今の表を全部
なめて語を集めた後で確かめていたので、 空き不足 (`set_space_margin` の線) で伸ばせない間は、 insert のたびに表を全部なめてから
諦めていた (debug の build で 32768 slot の表をなめて 1 回 2 ms)。 新しい表の形 (大きさと置き場) は語数だけで決まるので、 先に
決めて空きを確かめ、 足りなければなめずに戻る。 `issue317_sparse_pages` は 1 回 8 秒 → 0.15 秒。 この test は、 走っている間に
ほかの process がディスクの空きを動かした回をやり直す形にした。 新しい Tag の値を入れ続ける insert は 0.993 倍、 同じ値を回す
insert は 0.947 倍 (300 万行)。

### Performance — schema の handle が表を借りる (#491、 #492)

`Table` / `RowBuilder` / `Query` / `EntityRef` / `EntityUpdate` は `Arc<TableInner>` を持ち、 `get_table` / `insert` / `upsert` /
`where_*` / `all` / `entity` のたびに clone して、 落とす時に数を戻していた。 全部の thread が同じ参照数 (1 本の cache line) を
atomic に足し引きするので、 書き手や読み手を並べると取り合いになり、 1 本の時より遅くなった (書き手 8 本で 1 本の 0.86 倍)。
handle は `Database` の持つ表を借りる (`&'a TableInner`)。 公開の型の形は変わらない。

社員 100 万人の表 (`finish_concurrent()`): 書き手 8 本 (1 行 1 列の update) 5.25 → 32.1 M 回/秒 (6.49 倍)、 読み手 8 本
(`where_eq().count()` と `entity().get()`) 3.78 → 68.0 M 回/秒 (17.9 倍)、 読み手 1 本 1.17 倍、 書き手 1 本 1.053 倍、 insert の
1 行 0.999 倍、 1 本の問い (100 万行、 15 種類) の p50 0.980 倍。

### Performance — 書き手の engine は WAL の flock を開いている間 1 回だけ取る (#493、 #494)

WAL への追記は、 record を 1 件書くたびに WAL の file の flock を取って外していた (system call 2 回。 schema の 1 行の insert は
record が 5 件で 10 回)。 この flock は別の process の同時 append 除けで (process の中の直列化は `append_lock`)、 書き手の process は
`.db.lock` で 1 つなので、 書き手の engine が開いている間は要らない。 `OpLog::lock_session()` で開いている間ずっと持ち、 record
ごとには取らない。 flock は開いた file ごとの lock で数えないので、 record ごとの guard が外すと開いている間の lock ごと外れる —
「持っている」 印は `append_lock` の下で立て、 append も `append_lock` の下で見る。 engine は書き手の lock を持つ時だけ使う。

社員 100 万人の表を WAL 付き (`finish_with_oplog(64 MB)`) で: 書き手 1 本 0.663 → 3.068 M 回/秒 (4.58 倍)、 書き手 8 本 0.191 →
0.606 M 回/秒 (3.18 倍)。 1 行 1 commit の insert (5 列) 7047 → 1368 ns、 update (4 列) 8117 → 2537 ns、 delete 3134 → 1055 ns。
WAL 付きの書き手 8 本は、 まだ 1 本より遅い (`append_lock` の取り合い)。

## 0.33.0 — 2026-10-16

minor。 on-disk 形式・wire 形式は 0.32.3 と同じ (開き直しも sync もそのまま)。 order_by の決まり、 範囲の find の答えの並び、 範囲
だけの条件の find / count に入る row、 和が 0 の group、 名前で引く読みの eid が変わる (下の 「上げる時の注意」)。 schema の問い
合わせの件数・範囲・order_by + limit・最小 / 最大・条件の無い件数を索引で答えるようになり (100 万行で ms → µs)、 書き換えのあった
値の読み、 RAG の絞り込み付きの検索、 n-gram の AND が速くなった。 live 購読に、 引いた束のうち購読の今の答えに入るものを返す
`LiveQuery::members_in` を足した。 cardinality の hint 以上の値の group が、 group 集計で panic するか黙って落ちていたのを直した
(#474)。

**上げる時の注意**:

- order_by の同じ値の中の順は決めない (0.32.3 は eid の昇順)。 Tag・Ref・Leaf の列の order_by は `BadValue` で断る (0.32.3 は
  Tag の列を辞書に入った順、 Ref の列を entity の番号の順に並べていた)。 順が要る時は数の列で並べる。 ref の道の先の数の列で
  並べるのは今まで通り (#481)
- 範囲の条件の find (schema の `find()`、 engine の `pull_range_by_id`) の答えは eid の順に並ばない (中身は同じ集合)。 engine の
  `pull_range` は eid の昇順のまま (#483)
- 範囲だけの条件 (等値・IN の無い) の `find()` / `count()` に、 主キー (代表列) の無い row も入る (等値・IN の条件と同じ 「条件に
  合う entity」 にそろえた。 条件の無い `all()` は今まで通り主キーのある row だけ) (#475)
- 範囲・並び・最小 / 最大の読みは、 最初の 1 回でその列の索引 (円柱) を作る (等値の読みと同じ)。 索引のある列は書き換えのたびに
  索引も手入れするので、 その列の update が重くなる (schema の bench の 4 列の update で 1.76〜2.40 倍。 全部の列の索引を前もって
  作ってから比べると 1.02 倍) (#475)
- group の和は、 値のある row が 1 つでもある group を、 和が 0 でも返す (0.32.3 は cardinality の hint のある列の範囲・並列の道
  だけが返さず、 `Query::group_sum` の答えが件数 64000 を境に変わった) (#476)
- peer を設定した DB (sync) で、 `Engine::pull_raw` / `pull_range` / `query` の返す eid に peer の頭が付く (0.32.3 は頭が 0 の
  local の番号で、 ほかの eid を返す API と食い違っていた。 peer を設定していない DB では前と同じ) (#485)
- engine の公開 API が増えた: `count_value_by_id` / `count_range_by_id` / `pull_range_by_id` / `ordered_by_id` / `first_by_id` /
  `column_len_by_id` (#475)、 `count_present_by_id` (#478)。 engine と schema の `LiveQuery::members_in` (#486)

### Added — 引いた束のうち購読の今の答えに入るもの: `LiveQuery::members_in` (#486)

`q.members_in(&deck)` は、 呼び手が引いた束 (例: `t.where_eq("addr", x).find()`) のうち、 購読 `q` の今の結果に入るものを束の順
のまま返す (「タグ = x かつ この購読」)。 条件の列は読まない。 lock と settle は 1 回、 poll の状態は変えない。 購読ごとの今の
集合の bit は、 その購読を初めて `members_in` に使った時に根の記録から作り (答えの大きさに比例、 1 回だけ)、 以後は settle で
出入りのたびに立て直す (使わない購読は持たない)。 集計・鍵付き・上位 k の購読は bit を持たず、 最後の poll の後に出入りが
ありえたカードを記録で確かめる。 100 万行・束 2.1 万人で、 10% を書き換えた後 (poll していない) の 「束を引いて `members_in`」
は同じ問いの find の 0.26 倍、 `members_in` だけで 0.11 倍。

### Changed — order_by の同じ値の中の順を決めない / 順の無い値の列の order_by を断る (#481)

order_by は 「同じ値は eid の昇順」 だった。 eid は辞書の鍵 (entity → 置き場) で、 番号は使い直し・sync で付け替えるので、 その
順に意味は無い。 それでもその順を守るために、 書き換えで bucket の後ろに足された entry を読むたびに並べ直していた。 同じ値の中
の順は決めず (同じ値の中ならどの row を選んでも正しい答え)、 値の順にたどる道は bucket を置いてある順に写す (古い entry の
ある bucket は Column で確かめ、 行って戻った entity の 2 つ目は落とす)。 引いて並べる道は (値, eid) で並べ、 購読の上位 k は
中で eid の小さい方を残す (今のまま) ので、 同じ問いでも道や購読によって、 境目の値の中で選ぶ row が違うことがある。 LAG
(1 つ前の row の組) は全体の順が要るので、 今のまま eid を決め手にする。

Tag の列の値は辞書の番号、 Ref の列の値は entity の番号で、 どちらも番号の順に意味が無い (Tag の列で並べると辞書に入った順に
なっていた)。 order_by は数の列 (Number / BigInt) だけを受け、 Tag・Ref・Leaf の列は理由を添えて `BadValue` で断る (`find` /
`count` / 購読。 ref の道の先が Tag の列でも同じ)。

1 つ前の形との比 (100 万行、 10% を書き換えた後): 上位 10 件 1405 → 363 ns、 `Query` の最小 1076 → 100 ns、 `Table` の最小
1067 → 63 ns (10 万行 → 100 万行の伸びは 3.0〜5.8 倍 → 1.00〜1.04 倍)。 書き換えの無い表の上位 k・最小は 0.86〜0.92 倍。

### Performance — schema の問い合わせの件数・範囲・order_by + limit・最小 / 最大を索引で答える (#475、 #478、 #479、 #480)

0.32.3 の schema の `Query` / `Table` は、 範囲の条件の `count()` / `find()`、 `order_by(..).limit(k)`、 `min` / `max`、 条件の
無い `count()` を、 索引 (円柱) を使わずに表の row を全部なめて答えていた (100 万行で 0.5〜38 ms)。

- `count()`: 条件が 1 つの列だけなら索引の数 (等値は O(1)、 IN は値の数、 範囲は範囲の中の値の数に比例) (#475)。 条件の無い
  `count()` は、 列ごとに値のある row の数を書き手が持ち O(1) (#478)。 並びのある `count()` は `find().len()` と同じ数 (#477)
- `find()`: 範囲は範囲の索引を引く。 条件が 2 種類以上なら、 索引の数が一番少ない条件を種にして残りを列で確かめる。 種が範囲で
  当たりが列の半分を超える時は列をなめる (#475)
- `order_by` (+ `limit`)、 `min` / `max` / `min_i64` / `max_i64` / `Table::min` / `Table::max`: 列を値の順にたどって limit 件で
  止める (#475)。 bucket の 「頭の昇順の長さ」 は書き手 (dense) と置き場 (sparse) が渡し、 読みは探さない (#479、 #480)
- `Engine::distinct` は見た値を HashSet で引く (答えの中身と並びは同じ) (#475)

それぞれの PR の時の master と比べて (100 万行、 書き換えの無い表):

| 読み | 前 | 後 |
|---|---|---|
| `where_range(score, 10 値).count()` (当たり 0.1%) | 8.3 ms | 0.14 µs (#475) |
| `where_range(score, 10 値).find()` (当たり 0.1%) | 7.3 ms | 12 µs (#475) |
| `where_in(grp, 5 値).count()` | 43 µs | 0.19 µs (#475) |
| `all().order_by(age).limit(10).find()` | 35 ms | 0.91 µs (#475) → 320 ns (#479) |
| `all().order_by_desc(score).limit(10).find()` | 38 ms | 0.33 µs (#475) |
| `all().min(age)` | 1.17 ms | 0.67 µs (#475) → 103 ns (#479) |
| `t.min(age)` | 0.56 ms | 0.65 µs (#475) → 63 ns (#479) |
| `all().count()` | 1.18 ms | 15 ns (#478) |

### Performance — 書き換えのあった値の読み (#473、 #483)

- bucket の組み直し (出ていった entry が半分になった bucket を列の今の値で組み直す) は、 重複を探すためだけに並べて並びを捨て
  ていた。 組み直した bucket を eid の昇順にし、 verify した `pull` / `pull_into` は後ろ (足した順番外) だけ並べて混ぜる (#473)。
  100 万人で書き換え 10% の後の `Engine::pull` が 0.34〜0.50 倍、 実際に近い混ぜ方 (社員の表 100 万行に 60 秒) で読み 0.835 倍・
  全体の op/s 1.17 倍、 書き込みは変わらない。 前の昇順の所が 1 割以下の bucket では、 並べる手間が最大 24% 遅い
- 範囲の find (`pull_range_by_id`) を置き場の単位で写す (dense は値ごとの bucket、 sparse は run ごとの区間。 全体を eid の順に
  並べず、 古い entry の無い所は写すだけ) (#483)。 100 万行・当たり 10% の範囲で、 書き換えの無い表 1023 → 21 µs、 書き換えの後
  1173 → 402 µs

### Performance — live: 範囲の購読の出入りを帯の bit で決める (#486)

範囲の穴の family (範囲の違う購読を同じ形で共有) は、 根の値が動くたびに、 どの購読の範囲をまたいだかを区間の索引 (二分探索と
Vec) で求めていた。 鍵ごとに、 帯ごとの 「その帯を範囲に含む member」 の bit を持ち (member 64 本まで、 超える鍵は今まで通り)、
出入りは 2 つの帯の bit の XOR で決める (Vec を作らない)。 100 万行で、 書き換えの後の最初の読み (たまった印の評価) が 0.75〜
0.95 倍 (同じ形の購読 8 本で 4.72 → 3.56 ms)、 購読の登録が 0.80〜0.90 倍。 書き込みは変わらない。

### Performance — RAG の絞り込み付きの検索 (#482)

`RagStore::search` / `hybrid_search` は、 絞り込みのたびに生きている entity の一覧 (100 万件で 1 ms) を作り、 AND は子を全部
引いて並べていた。 一覧は要る時だけ作り、 AND は件数の一番少ない子だけを引いて残りは候補ごとに確かめる (AND の中の NOT も)。
100 万件で、 tenant 1 つ (約 1000 件) 955 → 58 µs、 tenant AND NOT lang 4.04 ms → 57 µs。 答えと API は同じ。

### Performance — n-gram の AND (#484)

`NgramIndex::candidates` は AND のたびに全部の gram の list を写して並べていた。 メモリの list は書く時に昇順に保ち (順の崩れた
list だけ印を付けて `compact` で並べる)、 AND は一番短い list を種にして、 残りは跳びながら探す。 mmap の list は writer が昇順・
重複なしで書いているのを形式の決まりとして module doc に書き、 写さずに mmap の上で探す。 30 万文書で、 まれな語 + よく出る語が
メモリ 0.42 倍・mmap 0.18 倍。 答えと file の形式は同じ。

### Fixed — cardinality の hint 以上の値の group が、 group 集計で panic するか黙って落ちていた (#474、 #476)

`TableBuilder::cardinality(n)` の hint は値の上限ではない (超えても tie できる) のに、 group 集計の dense の道は、 group の値が
hint 以上の row を、 逐次の 5 関数では配列の外を引いて panic し、 範囲・並列の 9 関数では黙って捨てていた (`Query::group_*` /
`Table::group_*` / query_lang の group がここを通る)。 hint 以上の group は同じ集計の中の HashMap に回し、 group の昇順にして
後ろに足す。 hint の中の値だけの時の速さは変わらない。 hint の外の値が 100 行に 1 行ある時は、 hint の外の値が無い時と比べて
逐次の版 1.09〜1.15 倍、 範囲の版 1.34〜1.63 倍、 並列の版 1.9〜3.2 倍。

### Fixed — 名前で引く `pull_raw` / `pull_range` / `query` の eid に peer の頭が無かった (#485)

この 3 つは `HimoStore` の local の番号をそのまま広げて返していたので、 peer を設定した DB では、 同じ entity がほかの eid を返す
API (`entities()`、 `query_by_id`、 `pull_in`、 `pull_range_by_id`、 `entities_with_himo`) と違う番号で返っていた (集合の差を取る
RAG の NOT などで食い違う)。 `make_eid(peer, e)` で頭を付ける。 読みは 0.964〜1.021 倍。

### Tests

- engine の単体 `compact_sorts_by_eid` / `sort_appended_matches_sort_unstable`、 `verified_pull_is_sorted_after_churn` (#473)
- engine の単体 `walk_and_count_range_match_cells_across_regions` / `walk_values_yields_sorted_live_eids_without_copying_the_bucket` /
  `ordered_and_counts_match_column_scan`、 schema `tests/query_index_paths.rs` (3000 行の写しと 30 種類ほどの問い合わせを比べる
  `index_paths_match_mirror`、 `index_paths_keep_errors`、 `wide_range_find_scans_the_column`) (#475)。 `order_by_a_column_without_order_is_an_error`
  (#481)。 範囲の find の往復・頭の重複を `ordered_and_counts_match_column_scan` に足した (#483)
- engine `tests/group_beyond_hint.rs` / `tests/group_zero_sum.rs`、 schema `group_cardinality.rs` の `group_values_beyond_hint_are_kept` /
  `zero_sum_groups_are_returned` (#476)
- engine `tests/present_count.rs` と単体 `present_count_follows_every_writer`、 schema `tests/query_count_matches_find.rs` (#478)
- engine の単体 `sorted_head_is_kept_by_the_writer` / `concurrent_readers_see_a_sorted_head` (書き手の持つ頭の昇順の長さが探した長さと
  同じ、 読み手が控えた頭がいつも昇順、 #479)、 `walk_reports_the_sorted_head_of_each_value` (sparse の置き場が渡す長さ、 #480)
- rag `tests/filter_eval.rs` (#482)、 ngram `tests/and_matches_gram_scan.rs` (#484)、 engine `tests/name_pulls_peer_prefix.rs` (#485)
- schema `tests/live_members_in.rs` / `tests/live_members_in_concurrent.rs` (#486)
- example `batch_read_under_rebuild` の entity の枠を 800 万 → 3200 万にし、 DB を閉じてから消す (0.32.3 でも枠を使い切って panic
  していた) (#473)

## 0.32.3 — 2026-10-12

patch。 on-disk 形式・wire 形式・API は 0.32.2 と同じ。 書き手を並べ、 購読を張ったまま poll の間を空けて書き続けた時の書き込みが
速くなり、 社員単位の購読ではメモリも減った (#471)。

**上げる時の注意**:

- メモリ: 円柱を組んだ紐 1 本あたり 8 KB → 128 KB (値の鍵 64 本 → 1024 本、 組む時に作る)

### Performance — poll されずに溜まった購読の印を、 書き手が行の lock を持ったまま畳んでいた (#471)

購読があると、 書き手は見直す entity の印を置く (shard ごと・節ごと)。 印は poll されるまで列に溜まり、 列が 「印の付いた entity
の数の 4 倍 + 16384」 まで伸びると、 書き手が列全体を整列して畳んでいた。 poll の間が空くと印が 100 万 entity に届き、 畳み 1 回が
長いもので 4〜17 ms、 しかも行の lock と shard の lock を持ったまま。 その間、 同じ stripe の行に当たった他の書き手が止まった
(書き手 8 本・社員単位の購読で、 1 ms を超える行の lock の待ちが 70〜100 回、 待ちの合計の半分以上)。 畳む所まで溜まった時、
entity の bit (4096 entity ごとの page、 触った page だけ確保) の方が列より小さければ bit に移し、 その後は bit を立てるだけにする
(書く時に eid の順に並ぶので整列しない)。 bit の方が大きくなる疎な印は今まで通り列を畳む。 poll は bit を shard の lock の外で
読み出す。

### Performance — 円柱を組んだ紐の値の鍵を 64 本から 1024 本に (#471)

円柱を組んだ紐の書き手は、 値ごとの鍵 (値の下位 bit で選ぶ) で並ぶ (0.32.1、 #467)。 64 本だと会社 1000 社のうち 16 社ほどが
鍵 1 本に乗り、 書き手 8 本で書き続けると (印の直しの後で数えて) 書き手の時間の 13〜16% が鍵の待ちだった (ほとんどは 1 µs 以下の衝突。 長いのは
bucket の詰め直し (1 回 40 µs ほど) の間に、 同じ鍵の別の会社の書き手が待つ分)。 1024 本で 1.7〜3.4% に減った。

w1 (100 万人、 会社 1000 社、 年齢 80% / 異動 20%) を 0.32.2 と交互に (電源、 中央値):

| 書き手 | 購読 | 1 本 300 万回 (poll しない、 交互 5 回) | 最大 RSS |
|---|---|---|---|
| 8 本 | 社員単位 | 1.48〜1.72 倍 | 610 MB → 408〜416 MB |
| 8 本 | 会社単位 | 1.20〜1.27 倍 | 変わらない |
| 8 本 | なし | 0.98〜1.00 倍 | 変わらない |

いつもの w1 (1 本 20 万回、 書き手 8 本、 bin の順番を回ごとにずらして交互 30 回) では、 社員単位 1.03〜1.20 倍、 会社単位
0.99〜1.06 倍、 購読なし 0.95〜1.04 倍 (遅い側に p < 0.05 の組は無い)。 書き手 1 本と、 書き込みのたびに poll する読みは変わら
ない (書き手 1 本・1 本 100 万回の w1 で 0.965〜1.046 倍、 `subscribe_touched` の表を保つ読みは 1.05 倍。 同じく遅い側に
p < 0.05 の組は無い)。

### Tests

- engine の単体 `pending_marks_move_to_bits_only_when_smaller`: 密 / 番号が大きい / 同じ値ばかり / 閾値ちょうど / 閾値の手前 /
  2 回目の満杯で移る / 疎 の 7 通りで、 bit に移るか・取り出した集合・`size_for` が移した後の大きさと一致
- engine `tests/live_query.rs` の `unpolled_bursts_deliver_every_mark`: 書き手 4 本で poll せずに印を溜め (bit に移る)、 社員単位の
  購読の積分が全件走査と、 `subscribe_touched` の `touched` の和が書いた社員とちょうど一致。 `unpolled_reuse_burst_reports_leave_and_reenter`:
  解放の印が bit に移っても、 作り直した slot は 「出て入った」 と返る

## 0.32.2 — 2026-10-12

patch。 on-disk 形式・wire 形式・API は 0.32.1 と同じ。 書き手が休まず書いて WAL が満杯に近い時、 consumer が WAL を空けに
来て開いている group を閉じる Commit が満杯で打てないと、 「打てなかった Commit」 に数えて警告を出していた (0.32.0 からの
`issue388_wal_backpressure` の test が数 % で落ちていた原因) のを直した (#469)。

### Fixed — consumer が WAL を空けに来た時の Commit が満杯で打てないと、 「打てなかった Commit」 に数えていた (#469)

consumer は WAL の空きが 1/4 を切ると、 書き出して畳む前に開いている group を Commit で閉じる (`make_wal_room_inner`)。 この
Commit は満杯なら打たない (本体に書き出してから畳むので復旧に要らない) が、 「満杯でない」 と見てから打つまでの間に、 書き手の
thread が直接打つ Commit が残りを埋めることがあった。 その時の append は待ち手に回るが、 待ち手は consumer 自身 = 畳んでいる最中
なので何もせず、 Commit は落ちて `wal_commit_failures()` に数わり、 警告 (`WAL commit marker append failed`) が 1 行出た。 満杯で
落ちた時は打たなかったのと同じに扱い、 数えない (満杯以外の失敗は今まで通り数える)。 打てなかった Commit は満杯で打たない時と
同じ扱いなので、 中身は失っていない。

もう 1 つ (読んで見つけた。 観測はしていない): 入れ子の待ち手は 「畳めなかった」 印を付けていた。 外側はこの後畳むのに印は残り、
10 ms の間 consumer は畳みに行かず、 待っている書き手も 「今は畳めない」 と見て諦めた (その間に WAL がまた埋まると、 書き手の
record が落ちうる)。 畳んでいる最中なら何もせず、 印も付けない。

### Tests

- engine の単体 `room_commit_lost_to_a_full_wal_is_neither_a_failure_nor_a_failed_fold`: test 用の割り込み点で、 「満杯でない」 と
  見た後・Commit を打つ前に WAL を満杯まで埋めて窓を必ず踏む (数えない / 印を付けない / 外側は畳む / 書いた値は残る)。 直しを
  1 つずつ戻すと落ちる

## 0.32.1 — 2026-10-11

patch。 on-disk 形式・wire 形式は 0.32.0 と同じ。 Engine / schema の API は変わらない (診断用の
`Engine::himo_cylinder_low_base` / `himo_value_is_dense` (doc hidden) が増えた)。 同じ紐の書き手を増やした時の書き込みと、
3 つ目以降に作った表を指す ref の読みが速くなった。 並びを宣言した ref の範囲の無い読みは、 宣言しない時と同じ円柱から読む
(0.32.0 は帯を混ぜ合わせていた)。 0.32.0 以前からあった、 並んだ書き手で列の件数が戻りうる不具合を直した (#466)。

**上げる時の注意**:

- 並びを宣言した ref の `pull` の並びは、 宣言が無い時 (0.31.4) と同じ番号の順に戻る (0.32.0 は帯の順。 並びは約束して
  いない)。 範囲の無い読み (`pull` / `query` / 根に範囲の条件の無い購読) をすると、 その ref の円柱も作って保つ (宣言しない
  時と同じメモリと書き込みの手入れ)。 範囲でしか読まない使い方は 0.32.0 と同じ (索引だけ) (#464)
- メモリ: 紐 1 本あたり 2 KB (書き手の門)、 円柱を組んだ紐 1 本あたり 8 KB (値の鍵、 組む時に作る)、 並びの索引 1 つあたり
  8 KB → 128 KB (置き場の鍵 1024 本)
- 診断用の `HimoStore::total` / `LockFreeCylinder::total` / `total_live` は、 読む時に bucket と sparse を数える (前は書き込みの
  たびに数えていた数を返した。 返す値は同じ)

### Fixed — 並んだ書き手で、 列の件数 (header の count) が戻りえた (#466)

`Column::ensure_count` は header の count を読んでから書いていたので、 並んだ書き手の小さい値が大きい値を上書きし、 count が
戻りえた。 版数の列 (`Engine::store_cell_hlc`) は前から行の lock だけで並んで呼んでいたので、 0.32.0 以前でも起きうる (電源断
の後に開くと、 戻った count より後の版数が見えなくなる)。 count は fetch_max で上げる (伸ばさない書き込みは読むだけ)。

### Performance — 同じ紐の書き手を増やすと、 合計の書き込みが遅くなっていた (#466、 #467)

書き手は紐ごとの `write_lock` で 1 本ずつ並んでいた。 w1 (100 万人、 年齢 80% / 異動 20%) で、 書き手 1 本 18〜20 M 回/秒 →
8 本 4.3〜4.5 M 回/秒 (書き手の時間の 82% が lock の取り合い)。 購読があると、 8 本で 1 本より遅かった。

- 円柱を組んでいない紐の書き手は、 `write_lock` を取らずに門 (`write_gate`) を通る。 円柱を組む時・並びの索引を作る時・購読を
  登録する時は、 門を閉じて中の書き手が出るのを待つ (#466)
- 円柱を組んだ紐 (購読を張った紐、 値から引いた紐) の書き手は、 古い値と新しい値の鍵 (値の下位 bit で選ぶ 64 本) だけを取る。
  sparse に触る書き手は `write_lock` も、 配列を伸ばす書き手は `write_lock` と全部の鍵を取る。 購読の登録と並びの索引の構築は
  全部の鍵も取る (#467)
- 円柱の総数 (`total` / `stale_total`) を書き込みのたびに数えない (全部の書き手が同じ cache line で足し引きしていた) (#467)
- 並びの索引の置き場の鍵を 64 本から 1024 本に (書き手 8 本で、 書き手の時間の 35〜40% がこの鍵の取り合いだった) (#467)

1 つ前の形との比 (w1、 交互の中央値): #466 で書き手 8 本・購読なし 4.3〜4.8 → 72〜83 M 回/秒。 #467 で書き手 8 本・宣言なし・
購読あり 5.5〜6.3 → 34〜43 M 回/秒、 宣言あり・購読あり 1.32〜1.43 倍、 書き手 4 本 1.9〜3.1 倍。 書き手 1 本と読みは変わらない
(書き手 1 本は交互 20 回と、 関数を 64 B にそろえた build で確かめた)。

### Performance — 3 つ目以降に作った表を指す ref の円柱を dense に置く (#463)

円柱の dense の窓 (値ごとの bucket の配列) は値 0 から 2^20 までだった。 表は既定で 100 万 eid を確保するので、 表を 3 つ
作ると後ろの表の eid は 2^20 の先になり、 その表を指す ref の値は全部 sparse に入って、 会社ごとの読みが遅かった。 ref の円柱
の窓を、 指す先の表の eid の始まりから置く (`define_ref_in` と、 開いて表の定義を採る時)。 値の件数は 1 回の pin で読む。

100 万人、 宣言なし、 表 3 つの並べ方で 0.32.0 と比べて: 件数 9.7〜36 倍、 1 社の `pull` 2.5〜20 倍、 範囲なしの members
1.2〜2.0 倍、 範囲つきの members 1.1〜1.9 倍、 異動 2 割の書き込みは 0.65〜0.68 倍の時間、 最大 RSS 11〜25 MB 減。

### Changed — 並びの索引を 「足すだけ」 に: 範囲の無い逆引きは宣言しても円柱から読む (#464)

0.32.0 は、 並びを宣言した ref の逆引きを全部索引から読み、 その ref の円柱を作らなかった。 範囲の条件の無い読み (番号の順で
返す所) は、 読むたびに帯ごとの一覧を混ぜ合わせて、 宣言しない時の 1.3〜1.6 倍かかった。 書く時に円柱 (会社 → 全員) と索引
(会社 × 帯) の 2 つの並びを持ち、 読みはそれぞれ合う方を写すだけにする。

- 範囲の無い逆引き (`pull` / `pull_raw` / `pull_in` / `query` と、 購読の中の範囲の無い逆引き) は円柱から。 範囲の条件の付いた読み
  (会社単位の購読の範囲つきの members / count、 社員単位の購読の settle、 `find_by` の Via + 範囲) は今まで通り索引の帯だけ
- 購読の登録は、 その購読が読む並びだけを作る (根への条件の範囲でだけ逆に引く購読は索引だけ、 範囲の無い購読は円柱だけ)。
  もう片方は、 それを読む読みが来た時に作る
- 登録の 「記録を不明に戻す」 段は根の手前で止める (前は根まで遡って、 合う会社の全員を範囲なしで引いて捨てていた)

宣言ありで 0.32.0 と比べて (#463 と合わせた形): 範囲なしの読み 1.0〜3.0 倍速い、 範囲つきの読み 0.95〜1.25 倍、 最大 RSS
8〜20 MB 減。

### Tests

- `issue450_orphan_group_floor` が CI でたまに落ちた (master でも 300 回に 3 回): 準備の途中に裏の consumer の Commit が入った
  時 (残りがちょうど 112 B ずれた時) だけ、 DB を作り直してやり直す (#465)
- loom: 遅延構築・並びの索引の構築・購読の登録の model に門と値の鍵を写し、 対照を足した。 CI の loom の段に
  `loom_live_subscribe` を足した (#466)。 CI の miri の段に `value_locks` と、 詰め直しの照合が並んだ書き手と data race に
  ならないことの test を足した (#467)
- 単体: 列の件数の並行の試験 (#466)、 門と値の鍵の割り込み点の試験・並べて書く試験 (#466、 #467)、 `tests/write_gate.rs` 3 本、
  `tests/ref_cylinder_dense_base.rs` 3 本 (#463)

## 0.32.0 — 2026-10-11

minor。 **API が増えた**: 並びの索引 (`Engine::declare_order` / `drop_order` / `order_declarations`、 schema の
`TableBuilder::order`)、 見直す場所だけ返す購読 (`Engine::subscribe_touched` / schema の `Query::subscribe_touched`)、 会社単位の
購読のまとめ読み (`GroupedLiveQuery::members_many` / `count_in`)。 on-disk 形式は、 並びを宣言した DB だけ `{db}/tables` の後ろに
`DIA1` の block が付く (宣言の無い DB は 1 byte も変わらない)。 wire 形式は 0.31.4 と同じ。 0.31.4 にあった、 値が 2^20 以上の
ref を並行の書き込み中に引くと、 もう別の値に移った entity を返しうる不具合を直した (#457)。

**上げる時の注意**:

- 並びの索引は宣言した時だけ働く。 宣言しない DB は `{db}/tables` が変わらず、 書き込みは宣言があるかを atomic で 1 回見るだけ
- 並びを宣言した DB を古い binary (0.31.4 以前) で開いても壊れない (`DIA1` の手前で読むのをやめ、 table / 主キー / extent は
  今まで通り読む。 0.31.4 で build した binary で確かめた)。 ただし古い binary が rw で開いて閉じると table 定義を書き直すので、
  宣言は消える (答えは変わらない。 新しい binary で宣言し直せば戻る)
- 宣言した ref の列 (via) について (数字は 100 万人での実測):
  - `pull` で返る並びが帯の順になる (0.31.4 は、 確かめた時は eid の昇順だった。 並びは約束していない)。 order_by の無い
    `limit` は別の部分集合を返しうる
  - 範囲の条件なしで昇順に読む所 (会社単位の購読の、 根への条件が無い `members` など) は、 宣言しない時の 1.3〜1.6 倍の時間が
    かかる (会社を先に作る並べ方。 会社の eid が 2^20 を超える並べ方では 0.8〜1.1 倍)。 小さい会社の `pull` は 1 回
    +0.04〜0.08 µs
  - 索引を作った後は、 via / key を書くたびに帯を置き直す。 年齢だけを書き続けると、 書き手 1 本で 1 回 49〜52 → 132〜168 ns、
    処理量は書き手 4 本で 0.52〜0.64 倍、 8 本で 0.68〜0.71 倍。 購読を張るとその時に索引を作るので、 **範囲の条件で絞って
    引く ref にだけ宣言する**
  - メモリ (最大 RSS、 宣言 1 本): 会社を先に作る並べ方で +1〜+22 MB、 表 3 つの並べ方で −16〜+10 MB (会社 10 万社を範囲なしで
    全部引く時は −108 MB)。 索引そのものは 8〜21 MB で、 via の円柱 (4〜16 MB) を作らなくなる
- schema の `.order(...)`: build のたびに、 書いた並びがその表の並びの全部になる (目盛りを変えれば作り直し、 書かなければ
  外れる)。 列も並びも書かない `build()` (handle を取るだけ) は何も変えない
- 宣言の枠は DB 全体で 64。 置き換えた / 外した索引も、 開き直すまで枠とメモリを使う

### Fixed — 値が 2^20 以上の ref を並行の書き込み中に引くと、 もう別の値に移った entity を返しえた (#457)

`LockFreeCylinder` の sparse (値が 2^20 以上の run) の読みは、 run を読んだ **後** に 「古い entry があるか」 を見て、 列で
確かめるかを決めていた。 読んだ直後に書き手が sparse を組み直す (古い entry を落とした版を出して数を 0 に戻す) と、 読み手は
組み直す前の版を持ったまま 0 を見て、 古い entry を確かめずに返した。 読む **前** に数を見る (組み直しは版を出してから
Release で 0 に戻すので、 0 を見た後に読む版は組み直した後のもの)。

影響: 値が 2^20 以上の ref (3 つ目以降に作った表を指す ref など) を `pull` する所 (会社単位の購読の `members`、 ref の値での
検索) が、 並行の書き込み中に、 もう別の値に移った entity を返しえた。

### Added — 並びの索引: ref の逆引きを key の帯ごとに分けて持ち、 範囲で絞る読みを帯だけで答える (#460、 #461)

`Engine::declare_order(via, key, ticks)` / schema の `TableBuilder::order(via, key, &[ticks])`: ref の列 via の逆引き (「会社 c
を指している社員」) を、 数の列 key (年齢など) の値の帯 (目盛りの間) ごとに分けて持つ。 「会社 c の 30 歳以上は誰 / 何人」 を、
会社の全員をなめずに、 範囲に当たる帯だけを読む / 帯の件数を足すだけで答える。

```rust
db.table("users").ref_to("company", "companies").number("age").order("company", "age", &[30, 65]).build()?;
```

- 使う所: 会社単位の購読 (`subscribe_grouped` / `subscribe_touched`) の `members` / `members_many` / `count_in` / `count` /
  `flatten`、 社員単位の購読の 「会社の答えが変わった時に社員を引く」 所、 `find_by` の会社から社員へ降りる所。 範囲の両端が
  目盛りとちょうど合えば、 範囲の条件を社員ごとに確かめない
- 宣言した via の逆引き (`pull` / `pull_in` / `query` / 購読の展開と登録) は全部この索引から読み、 via の円柱は作らない
  (`pull_range` と、 値の一覧・件数の集計は今まで通り円柱)
- 宣言だけでは作らず、 最初に読む時 (購読の登録を含む) に作る。 ref の先が相手の表の始まりより前の時と、 値が散りすぎている
  時は、 索引をやめて普通の逆引きに戻る
- 同じ via への違う宣言は置き換え。 `drop_order` で外し、 `order_declarations` で一覧を見る。 宣言は `{db}/tables` の `DIA1` に
  保存し、 開き直すと engine が戻す (中身は最初に読む時に作り直す。 戻すだけでは保存を書き直さない)。 snapshot にも乗る。
  壊れた `DIA1` と戻せない宣言は捨てる (索引は列から作り直せる)

範囲の条件つきの読みの速さ (100 万人、 索引なしとの比): 会社単位の購読の `count` 3.2〜3127 倍、 会社ごとの `members`
1.6〜189 倍、 `members_many` 1.6〜261 倍、 `flatten` 1.6〜66 倍、 毎回の `find_by` (Via + 範囲) 1.6〜59 倍。

### Added — 見直す場所だけ返す購読 `subscribe_touched` (#459)

`Engine::subscribe_touched(preds)` / schema の `Query::subscribe_touched()` → `TouchedLiveQuery`。 poll は
`TouchedDelta { added, removed, touched }`: group (ref の 1 段目の先、 会社など) の出入りと、 前回の poll 以降に根の紐 (via の
ref と根への条件の紐) が書かれた根の entity (削除・同じ値の書き直しも含む)。 根ごとの答えは持たず、 アプリが引き直す
(removed の会社の社員を外し、 added の会社を `members_many` で足し、 touched を `group_of` で引き直す)。

- group が居るかの判定 (`group_of` / `contains` / `members` / `members_many` / `count_in`) は、 最後の poll で渡した集合で決める
- 根への条件は 1 列で決まるもの (`Eq` / `EqText` / `In` / `Range` / `Present` / その `Not`) だけ、 ref の先は `Or` の無い 1 本。
  それ以外は `InvalidInput` (schema は `BadValue`)。 `LiveGroup` にはまだ入れられない

アプリの表を最新に保つ DB 側の手間 (100 万人、 1 書き込みあたり、 引き直しを含む): 会社の city の書き換えは社員単位の購読より
1.7〜9.3 倍速い (並びの索引と合わせると、 索引なしの 1.1〜163 倍)。 社員の書き込み (異動・年齢) は社員単位の購読と同程度
(引き直しの分 0.05〜0.15 µs 多い)。

### Added — 会社単位の購読のまとめ読み `members_many` / `count_in` (#458)

`GroupedLiveQuery::members_many(&[group])` は、 「今条件を満たすか」 の確認と根への条件の組み立てを全部で 1 回にして、 一覧を
使い回しの buffer に読む。 `count_in(group)` は 1 つの group の数 (列を作らない)。 `count` / `flatten` も全 group を 1 本の
buffer に読み、 並べるのは最後に 1 回。 schema の `GroupedLiveQuery` にも足した。 低い所の `HimoStore::pull_into` /
`CellReader::pull_into` は、 値ごとの Vec を作らずに呼び手の buffer に足す。

100 万人・30 歳以上 1%: `count` / `flatten` 1.22〜1.86 倍、 全 group を `members_many` で引くと 1 つずつの `members` より
1.23〜1.81 倍 (小さい会社が多いほど効く)。 1 つだけの `members` と書き込みは変わらない (0.98〜1.03 倍)。

### Tests

- `tests/order_index.rs` 14 本 (書き込み 9 種のたびに購読の読みと `find_by` を shadow と比べる、 並べ方 3 種、 並行の書き込みと
  作成)、 `tests/order_persist.rs` 6 本 (開き直し、 WAL の replay の後、 宣言しない DB、 置き換えと外す、 snapshot、 並行)、
  schema の `tests/order_decl.rs` 4 本、 `tests/touched.rs` 5 本、 `tests/grouped_batch.rs` 4 本
- loom の `tests/loom_order_index_build.rs` (索引を作るのと、 並行の書き込み・宣言・読み手。 6 model)。 CI に loom (order index
  build) と Miri (order_index) の段を足した。 Miri の時だけ置き場の鍵を std の Mutex にする (parking_lot_core 0.9.12 の futex の
  呼び方を、 新しい nightly の Miri が UB と判定するため。 普段の build は parking_lot のまま)
- #457: 読んだ直後に sparse を組み直す決定的な試験 (`sparse_reader_checks_stale_before_reading`)

## 0.31.4 — 2026-10-10

patch。 on-disk 形式・wire 形式は 0.31.3 と同じ。 Engine / schema の API は変わらない (観測用の
`Engine::unlogged_writes_relogged` が増えた。 低レベルの `OpLog` に `records_with_tail` / `note_uncommitted_tail_dropped`、
`oplog::sync_ops_payload_author_hlc` が増えた。 試験専用の feature `crashsim` は `copy_for_sync` と `set_after_copy_hook` の
hook に、 写したものの種類 (`Copied`) の引数が増えた)。 sync する DB で、 本体には届いているのに相手の peer に永久に届かない
write の 3 件 (#57 の WAL が満杯の時の続きと、 電源断の後)。

**上げる時の注意**:

- sync する DB (cell の版数 + `enable_sync_tables`) を、 きれいに閉じなかった後 (process の死 / 電源断) に開くと、 cell の
  版数の列・oplog・`_sync_ops` の行を全部読んで突き合わせる (#451)。 その分開くのが遅くなる (20 万行 × 3 列、 配る分 76 万行の
  DB で 12 ms → 124 ms)。 きれいに閉じた後は読まないので変わらない
- 開く時に作り直した record には署名が無い (開いた時点では鍵がまだ無い)。 `require_signature` の相手は受け取らない (#140 の
  state 転写と同じ)。 作り直した / floor を上げた時は stderr に 1 行の警告 (`[enchudb] open after an unclean shutdown: ...`)
- WAL が満杯で write が落ちてすぐ閉じた DB、 孤児の group を畳んだ DB、 開く時に作り直せなかった DB は floor を上げる。 その
  相手は次の差分 pull で `history_truncated` になり、 bootstrap で取り直す (旧: 何も知らされず、 永久にずれたままだった)

### Fixed — 電源断の後、 oplog の fsync と本体の書き出しの間に書いた write が本体にだけ残り、 相手に永久に届かなかった (#451、 #455)

書き出しは 「oplog を fsync → 本体を msync」 の順で、 その間に別の thread が書いた write は本体にだけ届く (OS が本体の page を
先に書き出した時も同じ)。 電源断の後、 その write は本体にあるのに oplog に無く、 bridge が `_sync_ops` に写さないので、 相手に
永久に届かなかった (floor も上がらない)。 下の #449 / #450 で、 floor を上げる前 / 畳む前に電源が落ちた分も同じ形。

きれいに閉じなかった後に開く時 (oplog の再生の後、 consumer を起こす前)、 自分の cell の版数と削除の印 (tombstone) を、 配る
経路が知っている自分の HLC (oplog の record、 `_sync_ops` の行の payload、 floor 以下) と突き合わせる。 どれにも無い write は
作り直して oplog に載せ、 開いた後の bridge が配る分に写す。

- 値のある cell / untie した cell: 新しい HLC で作り直し (Number / Ref = Tie、 Tag = 語 + Tie、 Leaf = TieLeaf、 untie = Untie)、
  cell の版数もその HLC に上げる。 元の HLC のままだと Tag の語の record に付ける HLC が無く、 相手の cursor が元の HLC を越えて
  いると届かない
- delete: 元の HLC のまま (新しい HLC にすると、 削除の後に書いた cell を相手側で消す)。 元の HLC が配った分の最大以下の delete
  がある時は、 作り直さずに floor を上げる
- oplog が満杯で載らない時: floor を上げる (floor = 開いた時の今 は自分の write を全部覆う、 相手は取り直す)
- きれいに閉じたかは紐名の辞書の clean flag で見る。 `concurrentize_with_oplog` で書き始める時もこの flag を倒す (旧: create →
  flush → concurrentize の DB は、 新しい語 / 紐を足すまで 「きれいに閉じた」 の印のまま書いていた)
- 対象外: 中継した他人の cell (author の署名を作れない)、 配らない table、 content

### Fixed — WAL が満杯で落ちた write の floor を閉じる時に上げず、 落ちてすぐ閉じるとその write が相手に永久に届かなかった (#449、 #452)

WAL が満杯で載らなかった write (#57) の floor を上げるのは、 満杯の episode が終わった周 (落ちなくなって 100 ms) か、 最初に
落ちてから 5 秒後で、 閉じる時 (consumer の最後の bridge) もその条件で待った。 落ちたことはメモリにしか無いので、 落ちてすぐ
閉じると floor が残らず、 落ちた write は本体にあるのに相手は bootstrap にも回らなかった。 閉じる時は待たずに上げる。

### Fixed — WAL が満杯で閉じの Commit が入らなかった group (孤児) を畳む時に floor を上げず、 その write が相手に永久に届かなかった (#450、 #453)

孤児の group は Commit で閉じていないので bridge が `_sync_ops` に写さず、 満杯の死区間では 「残りが孤児の group だけなら
畳んでよい」 (#268 の brick を防ぐ例外) として畳んだ。 その write は本体に当たっているのに floor を上げなかった (後に続く
write が落ちれば自分の author は floor で覆われたが、 後が続かない時 = 閉じの Commit だけが入らない時と、 中継した他人の
record (floor は author 別) は覆われなかった)。 畳む直前に、 bridge が写していない閉じていない record を WAL に載らなかった
write と同じに覚え (author と HLC)、 bridge が floor を上げる。

### Tests

- 電源断の模擬 (`tests/power_loss.rs`、 feature `crashsim`) に #451 の決定的な試験を 3 本: 本体にだけ届いた 5 種 (Number /
  新しい語の Tag / Leaf / untie / delete) を作り直して配る分に載せる、 全部が oplog / `_sync_ops` にある時ときれいに閉じた後は
  何もしない、 WAL が満杯で作り直せない時は floor で覆う
- 書き出しを止めている間に consumer の周期の書き出しが試験の前提を崩した (CI の loom job = `--cfg loom` で、 Linux 2 CPU で
  10 回中 9 回撮り直し) ので、 consumer も次に oplog を写した所で止める。 そのため crashsim の hook に写したものの種類
  (`Copied::Oplog` / `Segment`) を渡す
- `issue449_drop_floor_on_close.rs` / `issue450_orphan_group_floor.rs` (sync crate、 決定的)

## 0.31.3 — 2026-10-10

patch。 on-disk 形式・wire 形式は 0.31.2 と同じ。 Engine / schema の API は変わらない (低レベルの `PayloadRing` に `holds` が
増えた。 試験専用の feature `crashsim` は `data_synced` の引数が変わり、 `copy_for_sync` / `SyncCopy` / `set_after_copy_hook` が
増えた)。 sync する DB の電源断の後の durability (電源断の模擬に sync する DB を足して見つけた 3 件) と、 模擬そのものの誤り。

**上げる時の注意**:

- sync する DB は、 bridge が `_sync_ops` に写した行と payload を本体に書き出してから oplog を畳む (`wal_fold_safe` はそれまで
  false)。 畳む所 (consumer の周期 / 閉じる時 / WAL の空き作り) は、 畳める時に先に書き出す (書き出しが 1 回増える)。 oplog を
  小さくして WAL が溢れ続ける使い方では、 WAL に載らずに落ちる record (#57、 相手に取り直させる) が増える (64 KiB の oplog に
  書き続けると、 中央値で 2.4 万件中 1.15 万 → 1.43 万件)
- bridge した直後の `wal_fold_safe()` を 「畳める」 の印にしている試験 / 監視は、 その前に `body_msync()` を挟む

### Fixed — sync する DB で、 電源断の後に書き出しが返った書き込みの sync の record が消えた (#440、 #444)

oplog を畳む条件 (`wal_fold_safe`) は 「bridge が head まで読んだ」 だけで、 bridge が `_sync_ops` に写した行と payload を
書き出したかを見なかった。 `oplog_sync` も consumer の周期も bridge を本体の書き出しの後に回し、 consumer は bridge した
直後に畳んだ。 畳んだ oplog には次の record が上書きされるので、 その間に電源が落ちると、 書き出しが返った書き込みの record が
oplog にも `_sync_ops` にも無くなった。 本体の値は残るので相手の peer とだけ永久にずれ、 floor も上がらないので bootstrap にも
ならない (電源断の模擬で、 書き込みの途中の像の約半分)。

- bridge は写した record の数を数え、 本体の書き出し (`body_msync` / flush) は始めに読んだ数を、 成功した時に 「届いた数」 と
  して置く (#414 の旧 Leaf slot と同じ形)。 届いた数が追いつくまで畳まない
- 畳む所は、 畳める時 (head == checkpoint) だけ先に書き出す
- 本体の書き出しは payload の ring を `_sync_ops` の行より先に msync する (旧は行が先で、 payload の無い行ができた → 下の #442)

### Fixed — payload の ring を作った直後に電源が落ちると、 ring を二度と開けず、 以後 payload を辞書に置き続けた (#441、 #443)

ring (`sync.payload.seg`、 0.31.0 の #410) を置く名前で作り、 header を書き出さずに使っていた。 file を作ったことは中身より
先に届くので、 その間に電源が落ちると header の無い file が残り、 開くたびに `bad magic` で断って payload を辞書に置いた (#410
で直した辞書の膨張が戻る。 その ring を指す行も読めない)。 別の名前で作って header を書き出し、 rename で置く。 file version 14
は ring を作る前に刻む。 0.31.0〜0.31.2 でこの形になった DB (ring を作った最初の bridge の数 ms に電源が落ちた DB) は、 これまで
通り辞書に置き続ける (header だけ壊れた ring と見分けられず、 作り直すと届いている record を捨てるため)。

### Fixed — payload の届かなかった `_sync_ops` の行があると、 開いた時に ring が一杯に見えて bridge が止まった (#442、 #445)

開いた時の ring の位置合わせ (`PayloadRing::restore`) と、 満杯の時の数え直しが、 entry の読めない行 (電源断で行だけ届いて
payload が届かなかった行) も数えた。 最大 lsn の行の entry が読めないと書き込み位置を先頭に戻し、 ring を一周していなければ
「満杯」 で bridge が止まった (一周した ring なら、 生きている entry を上書きしうる)。 entry が読める行だけを見る
(`PayloadRing::holds`)。

### Tests

- 電源断の模擬 (`tests/power_loss.rs`、 feature `crashsim`) に sync する DB を足した: 書き出しが返った書き込みが、 開き直して
  bridge し直した後の配る分に全部あるか。 上の 3 件はここで見つかった
- 電源断の模擬の控えが、 重なった書き出しの古い写しで巻き戻っていた (#446、 #447)。 oplog の fsync は consumer と
  `oplog_sync` の呼び手が同時に呼ぶので、 先に写した方が後で終わると控えが時間を遡り、 開いた像が書き出しの返った untie /
  書き直しの前の値を当て直した (Linux だけ、 54 run 中 5 回)。 engine のバグではない (本物の msync はディスクの中身を古い方へ
  戻さない)。 控えは page ごとに後に写した中身を残す (`crashsim::copy_for_sync` → `data_synced`)
- `ENCHU_POWER_LOSS_KEEP=1` で残す像は、 検証の前の写しを隣の `imgNNN.raw` に置く (検証は像を開いて再生する)

## 0.31.2 — 2026-10-09

patch。 on-disk 形式・wire 形式は 0.31.1 と同じ。 Engine / schema の API は変わらない (低レベルの `LeafStore` / `SegmentSet` /
`db_files` / `OpLog` / `filelock` に関数・定数が増えた。 消えたものは無い)。 電源断 / process の死の後の durability の続き
(0.31.1 で残った #414 / #419 / #415 と、 その途中で見つけた再生の誤り)、 並行の読み手の誤読、 Leaf の書き換えの速さの修正。

**上げる時の注意**:

- Leaf の書き換え / untie / delete で cell が指さなくなった slot は、 次の本体の書き出し (consumer の周期 / `oplog_sync` /
  flush) が終わるまで使い回さない。 Leaf 領域がその間隔ぶん大きくなる (書き換えの多いベンチで high water 8.3 → 11.8 MiB)。
  書き出しの無い使い方 (standalone / oplog の無い concurrent) は、 待つ slot が 「4 MiB と Leaf 領域の 1/4 の大きい方」 を
  越えると書き手が自分で `body_msync` する。 Leaf 領域の footprint を見るテストは flush を挟むこと
- 本体の書き出しの間、 Tag / Leaf の cell の書き手は、 中身を指す列を msync する間だけ待つ。 書き出しが consumer の
  100 ms ごとなら差は無い。 何本もの thread から `oplog_sync` を連発すると遅くなる (書き手 4 本が 10 回書くごとに
  `oplog_sync`: +16 %、 別の thread が `oplog_sync` を回し続ける: +33 %)
- create は最後に全 segment を msync する (数 ms)。 作る途中で落ちた directory (作成中の印 `creating` が残る) は、 開くと
  `incomplete` で断り、 次の create がその場で作り直す。 空の directory への create は、 その directory に作る (0.31.1 は
  `AlreadyExists`)

### Fixed — 書き出しが返った Leaf の値が、 後の書き換えに巻き込まれて電源断で消えた (#414、 #428)

Leaf の書き換え / untie / delete で cell が指さなくなった slot を、 cell を付け替えた直後に空きに戻していた。 同じ batch の
別の値がその slot を使い回し、 その中身が cell の付け替えより先にディスクに届くと、 電源断の後に書き出しの返った値が別の
行の値 / 空になった (flush も consumer の書き出しも Leaf 領域を列より先に msync するし、 OS の書き出しも順を選べない)。
その後に始まった本体の書き出しが成功してから空きに戻す (`LeafStore::retire` → `durable_begin` / `durable_end`)。

- まとめて空きに戻す時は offset の順に並べ、 隣り合う slot を 1 つの空きにまとめる (1 つずつ戻すと 1.6 倍かかった)
- Memory backing (`from_bytes`) と、 一度も cell に載せていない slot (断った書き込み) は今まで通りすぐ空きに戻す
- 待っている slot は永続化しない。 開く時の空きは生きている slot の隙間から作る (#420) ので、 次の open で空きになる

電源断の模擬 (standalone で Leaf / Tag の書き換え・untie・delete を混ぜる) で、 旧 103 枚中 30 枚の失敗 → 10 run 失敗 0。

### Fixed — 書き出しが Tag / Leaf の cell を中身より先にディスクへ届かせた (#419、 #433)

Tag / Leaf の cell は中身 (辞書の語 / Leaf の slot) を指す。 本体の書き出しは中身の segment を列より先に msync していたが、
並行の書き手は書き出しの間も書くので、 中身の msync の後に書いた cell が列の msync で届くと、 電源断の後に cell の指す先に
中身が無かった (書き出しの返った旧い値も消える)。 本体の書き出し (`body_msync` / flush / close) を 「中身 → 門を閉じる
(`PublishGate`、 中身を指す cell の書き手を待たせる) → 中身をもう一度 → 中身を指す列 → 門を開く → 残り」 の順にした。

OS が書き出し (msync) より前に cell の page だけを先に書いた場合は防いでいない。 防ぐには同期の書き込みごとに中身の msync
が要る (1 回 20 µs、 同期の Tag / Leaf の書き込みが 50 倍遅くなる)。 書き出しは 100 ms ごとなので、 その間に OS が cell の
page だけを書くのは主にメモリの逼迫時。

書き出しを段の切れ目で止める試験 (`write_out_never_persists_a_cell_without_its_content`、 crashsim の hook
`engine::write_out_hook`) が、 修正を外す変異 5 種を全部検出する。

### Fixed — 落ちた後の oplog の再生が、 untie の後に書き直した Leaf の値を消した (#429、 #430)

開く時の oplog の再生は、 自分が書いた TieLeaf を 「本体にある」 として当てず、 同じ cell の Untie / Delete は当て直して
いた。 [Untie, TieLeaf] の順に並ぶと Untie だけが当たり、 cell が空になった。 cell の版数の無い DB (sync しない DB の既定)
で、 **電源断でなく process の死 (abort / SIGKILL) でも**、 周期の書き出し (100 ms) より前の書き直しに起きた (旧: 10 回中
10 回)。 自分の TieLeaf も当て直す (受信の `remote_tieleaf_apply` と同じ処理)。

### Fixed — 電源断の後の oplog の再生が、 新しい語を書いた Tag の値を空 (別の語) にした (#431、 #432)

開く時の再生は、 自分が書いた Vocab を 「辞書にある」 として当てず、 Tie は当て直していた。 書き出しは oplog の fsync →
本体の msync の順なので、 その間に電源が落ちると oplog には Vocab と Tie があるのに本体の辞書に語が無く、 再生した Tie の
番号の先が空 (後で別の語が入るとその語) になった。 自分の Vocab も当て (在れば同じ番号)、 番号が変わったら後の Tie を
その番号に引き直す。

### Fixed — 作った直後に電源が落ちると、 開けず作り直しもできなかった (#415、 #434、 #437、 #438)

create は header だけを書き出して返し、 辞書 / entity / Leaf 領域の header は最初の flush まで書き出さなかった。 その間に
電源が落ちると 「壊れている」 で開けず、 directory はあるので create し直しも断られた。 oplog も、 consumer の最初の fsync
(100 ms) より前に落ちると `bad WAL magic` で開けなかった。

- create は mkdir の直後に writer lock を取り (待ち続けない。 約 20 ms 取り直して取れなければ、 別の create が作っている →
  `AlreadyExists`)、 作成中の印 (`creating`) を置き、 作った中身を全部書き出してから印を消す。 印の残った directory は、 開くと `incomplete` で断り
  (`probe` は `Incomplete`)、 次の create がその場で作り直す。 mkdir の直後に落ちた空の directory も同じ
- 作り直すのは、 中身が全部 create の置く名前 (segment / sidecar / `lock` / `creating`) の directory だけ
- oplog は作った時に header を書き出す。 一度も書き出されていない oplog は開く側が作り直す (`OpLog::was_never_written`)

#434 の最初の形は lock を取る前に印を置いていたので、 同じ path への同時の create が作成中の directory を残骸と見て消し、
勝った側が作り終えた DB を負けた側が後から消した (#437、 リリース前に #438 で直した)。

### Fixed — sync で届いた Leaf の値が新しい書き込みに負けた時、 cell の slot を空きに戻した (#435、 #436)

`remote_tieleaf_apply` は、 行の lock の中で版数に負けて書かなかった (`set_cell_local` が false) のに、 cell の旧い slot (=
勝った書き込みの slot) を空きに戻して `Applied` を返していた。 その slot が使い回されると、 cell が別の値を読んだ。 cell の
版数のある DB (sync する DB) だけで起きる。 負けたら insert した slot だけを空きに戻して `Stale` を返す。

### Fixed — untie / delete が cell を 1 byte ずつ消し、 並行の読み手が書いていない値を読んだ (#424、 #425)

`Column::clear` (untie / delete) が memset で cell を消していた。 macOS の memset は 4 B を 1 byte ずつ書くので、 lock 無しで
同じ cell を読む読み手が 「一部だけ 0」 = 書いていない値 (別の entity / 別の語 / slot の境目からずれた Leaf の offset) を
読んだ (読みのおよそ 5 %)。 4 B / 8 B の cell は 1 回の atomic store で消す。 版数の列 (16 B) は memset のまま。

### Performance — Leaf の空き探しが空きの数に比例して遅かった (#426、 #427)

Leaf 領域の空きを大きさの順 (`BTreeSet<(size, offset)>`) でも持ち、 best-fit を 1 回の範囲引きにした (旧: insert のたびに
空きを全部走査)。 選ぶ空きは旧と同じ。 長さの違う値で書き換えると、 分割の余りが小さな空きとして溜まり、 空きの数が行の
数の桁になっていた。 Leaf 10 万行を 40 B / 80 B で交互に 100 万回書き換え: standalone 58.6 s → 0.47 s (124x)、 concurrent +
oplog 50.4 s → 1.4 s (35x)、 書き手 8 本 × 15 万回 15.6 s → 1.7 s (9x)。

### Tests

- 電源断の模擬 (`tests/power_loss.rs`、 feature `crashsim`): concurrent の engine に同期の API で書き、 周期の書き出しと
  `oplog_sync` を回し続ける形 (#419 / #429 / #431 はここで見つかった)、 書き出しの段の切れ目で止める決定的な試験、 新しい語の
  Tag。 最初の書き出しが返る前の像は、 開けるか、 「作成中 / 無い」 と言って同じ path に作り直せることを確かめる
- 同じ path への同時の create (thread / 別 process) で、 勝つのが 1 本だけで、 勝者の DB が残ること (#437)

## 0.31.1 — 2026-10-09

patch。 on-disk 形式は 0.31.0 と同じ。 Engine / schema の API は変わらない (低レベルの `HimoStore::load` / `load_lazy` は列の形の
引数が 2 つ増え、 `LeafStore::rebuild_free_list` は壊れた slot の offset を返す)。 電源断 (page cache ごと失う) の後の
durability の修正をまとめた版。 下の電源断の模擬 (crashsim) が見つけた。

### Fixed — 書き出しが 2 本同時に走ると、 書き出していない page のまま oplog の checkpoint が進んだ (#421、 #422)

`SegmentMap::flush_dirty` (consumer の周期 sync と `oplog_sync` が本体を書き出す所) が `Ok` を返した時に、 呼ぶ前に印を付けた
page がまだディスクに届いていないことがあった。 呼び側はその前提で checkpoint を進めるので、 その後に電源が落ちると
`oplog_sync()` が返った値が消えた (checkpoint より前の record は replay されない)。

- consumer の周期 sync と `oplog_sync` (書き手の thread) が同じ segment を同時に書き出すと、 後の方は前の方が範囲を取り出した
  後の 「空」 を見てすぐ返った → flush を segment ごとに 1 本ずつにした
- 書いた範囲を lo / hi の 2 つの atomic に置き、 別々に swap / 読みしていたので、 同時の印の片方だけを取り出して残りが空に
  化けた / どちらの範囲にも入らない page を入っていると見て飛ばしえた → page 番号の範囲を 1 語 (`AtomicU64`) に詰め、 印は
  CAS、 取り出しは 1 回の swap
- 書き出しに失敗した範囲を捨てていたので、 #317 の 「失敗したら checkpoint を進めない」 が次の周期で破れていた → 印に戻す

電源断の模擬 (Linux、 page 4 KiB) で 16 run 中 2 回 → 40 run 連続 0 回。 書き込みの度に通る `mark_dirty` は旧版と同等
(単体 0.655 / 0.654 ns、 単一 thread の順次 tie は中央値 -1.4%)。 取り出しの契約は loom の model (`tests/loom_flush_dirty.rs`)
でも見る (CI の loom job)。

### Fixed — 列の件数 (count) が書き出しの印に入っていなかった (#413、 #416)

`Column::ensure_count` が header の count を書くのに印 (`mark_dirty`) を付けていなかった。 concurrent の書き出しは印の付いた
範囲だけ msync するので、 count の page が書き出されないまま checkpoint が進み、 電源断の後に count が古い値 (多くは 0) に
戻って、 `oplog_sync()` が返った値が `get` で `None` になった。 同じ印の漏れを、 実行中に足した列の header (`Column::init`)、
Leaf の slot を分割した余りの header、 解放した slot の印でも直した (#420)。

### Fixed — 電源断の後に開くと panic した (#414 の一部、 #420)

- Leaf の空き一覧の作り直しが、 生きていない slot の header の size を信じて領域を歩いていた。 届かなかった header (ゼロ) で
  assert が落ち、 分割前の旧い大きな size が残っていると生きている slot を飛び越して空きにした (次の insert が値を上書き)。
  空き = 生きている slot の隙間 にした。 確かめられない slot (size が読めない / 次の slot を越える / 解放済みの印) を指す
  cell は外して警告を出す (値は届いていない)
- 作った直後に落ちて header が一度も届いていない列 (value_size 0) を開くと、 読みの assert で落ちた。 書かれていない列として
  開く
- 空き一覧の作り直しを table の定義 (sidecar) を読んだ後へ移した (前は engine 内部の table の Leaf 列 = 辞書の番号を
  Leaf の offset と見ていた)

書き出しが返った Leaf の値が電源断で消える件 (#414 の本体) はまだ直っていない。

### Fixed — readonly の Engine が、 書き手の伸ばした Leaf 領域の値を空で返した (#417、 #418)

`open_readonly` の写像は開いた時の file 長までで、 その先はゼロの page。 `LeafStore::try_read` はゼロの header を 「空の旧形式の
slot」 として `Ok(空)` を返していた (`None` でないので呼び側は区別できない)。 写像に無い所と、 旧形式で最小の 8 B に満たない
header は読み直しにし、 readonly は Leaf の segment を `refresh` して取り込んでから読む。

### Tests — 電源断の模擬 (feature `crashsim`、 テスト専用) (#413、 #416)

SIGKILL のテストは page cache が残るので msync の漏れを通してしまう。 `enchudb_oplog::crashsim` が書き出し (segment の msync /
oplog の fsync / sidecar の `sync_all`) の済んだ page を控え、 書き手の横で 「今電源が落ちた」 像を撮って子 process で開く
(`tests/power_loss.rs`、 CI の loom job で走る)。 feature を引かない build には何も入らない。 控えは (device, inode) ごとで、
Linux は空いた inode の番号をすぐ次の file に渡すので、 控えのある file を手放す所 (sidecar の rename での置き換え) は
`crashsim::releasing` を通す (通さないと、 古い sidecar の控えが後から作った列の page に写る)。

## 0.31.0 — 2026-10-07

minor。 **on-disk 形式が増えた** (file version 14)。 API は増えただけ (`Engine::sync_ops_payload`)。

**上げる時の注意**:

- sync を有効にした DB は、 この版で最初に bridge した時に `sync.payload.seg` を作って **file version 14 になり、 0.30 以前の
  binary で開けなくなる**。 旧 binary は ring に置いた payload を読めず、 その row を壊れた row として消して未配送の record を
  失う (#217 の dead row の掃除) ので、 開かせない。 下げる予定のある DB は上げる前に控えを取る
- sync をしていない DB は何も変わらない (version も上がらない)
- wire 形式 / `_sync_ops` の lsn / ack の意味は不変。 0.30 の peer とそのまま sync できる
- 既存の sync DB はそのまま開ける。 前の版で bridge した row は辞書から読み、 以後の record は ring に置く
- packed (`pack_dir`) は ring の file を含めない。 packed にした DB では ring の row は壊れた row になる (従来の bootstrap の経路)

### Fixed — sync DB の辞書が、 bridge した record の数だけ伸び続けた (#410、 #411)

`_sync_ops.payload` は engine 内部の table の Leaf なので LeafStore に載らず、 辞書 (vocab) に置かれていた。 辞書は値の byte を
回収しない (#381 の回収も番号だけ) ので、 record 1 件ごとに 100 B 前後が一生残り、 ack / reclaim しても戻らなかった。 書き込みの
多い sync DB は、 生きている行の量によらず `vocab_data_size` (既定 512 MiB) に着いて、 全 table の新しい Tag の値が書けなくなる
(下流の Windows 機: 生きている行 約 11 万で辞書 4,325,886 語 / 536,870,907 B、 相手から届いた record も当てられずに捨てた)。

payload を専用の循環バッファ `sync.payload.seg` に置く。 lsn の順に足して古い方から捨てる待ち行列なので、 head に足し、 生きて
いる row のうち最小 lsn の entry を tail とする (個別の解放も空き一覧も無い)。 row は新しい列 `_sync_ops.payload_at` に場所を
持ち、 読む時は entry の lsn と row の lsn が一致するかを確かめる。 場所は row を取る前に確保し、 取れなければ row の枠が埋まった
時と同じく bridge が待つ (#152)。 大きさは `_sync_ops` の行数 × 256 B (16 MiB〜1 GiB)。 ring の 1/4 を越える payload と、 ring を
持てない DB (packed / readonly / file を開けない) は従来どおり辞書。 ring の file を開けない間は、 ring に payload を置いた row を
消さない (壊れているのは置き場の方で、 消すと未配送の record を失う)。

1 つの cell を 3,000 回書き換え、 毎回 bridge、 100 回ごとに ack + reclaim した時の辞書の伸び: 3,030 語 / 384,720 B → 30 語 / 720 B
(残る 30 語は reclaim ごとの `_sync_peers.reclaimed_floor`、 record の数ではなく reclaim の回数で伸びる)。

`Engine::migrate_column_pad` は version を下げない (v14 の DB を移しても v14 のまま。 13 に書くと 0.30 の binary が開けてしまう)。

## 0.30.2 — 2026-10-05

patch。 on-disk 形式は 0.30.1 と同じ。 API の変更なし。

### Fixed — WAL が満杯の時、 `oplog_sync` が満杯で打てなかった Commit の Err を返すことがあった (#407、 #408)

`oplog_sync` は Commit marker が WAL 満杯で打てなかった時は Err を返さない (満杯は checkpoint → fold で回復する経路、 #268)。
満杯かどうかを Commit が失敗した後に読み直していたので、 間に consumer が WAL を畳むと満杯が解けていて、 Err を返していた。
満杯で打てなかったかを失敗の種類 (容量 = `OutOfMemory`) で決める。 テスト用の `OpLog::fail_next_commits` は満杯でない WAL の
失敗を作るものなので、 error を `OutOfMemory` 以外にした。

### Tests — CI でたまに落ちるテスト 3 本

- `issue57_wal_drop_bootstrap`: floor が最初に上がった時に、 溢れて落ちた write を全部覆っていると仮定していた。 遅い機械では
  途中で 1 度上がる。 全部を覆うまで待つ (#398、 #405)
- `crash_recovery` の SIGKILL の署名テスト: kill の瞬間に WAL が畳まれた直後だと署名 record が残らない (負荷の下で 24 回中 17 回)。
  子を changefeed の配信の所で止めてから kill する (#377、 #406)
- `wal_full_fold`: consumer が先に WAL を畳んでいると fold できるかの assert が落ちた (#407、 #408)

## 0.30.1 — 2026-10-05

patch。 on-disk 形式は 0.30.0 と同じ。 API の変更なし。

### Fixed — 辞書に同じ値を同時に入れると、 負けた側の番号と data が残った (#378、 #403)

辞書は番号と data を取ってから索引に入れていたので、 同じ値を同時に入れた側はどちらも番号と data を取り、 索引に入れ
られなかった側の分が使われずに残った (書き方によっては値の 4〜5 倍、 その分だけ早く `vocab_max_entries` /
`vocab_data_size` に着く)。 先に索引の slot に 「入れている途中」 を置き、 置けた側だけが番号を取る。 同じ値を入れようと
する側は確定を待って、 先に入った番号を使う。

8 thread が同じ値をずらして Tag 列に書く形で、 値 12,000 個に番号 12,825〜12,869 個 → 12,000 個。 書き込みの速さは差なし。

## 0.30.0 — 2026-10-05

minor。 **on-disk 形式が増えた** (file version 13)。

**上げる時の注意**:

- この版で macOS / Linux / Android に**新しく作った DB は 0.29 以前の binary で開けない** (file version 13)。 旧 binary でも
  開ける DB が要るなら `GrowableOptions { column_pad: Some(false), .. }`。 iOS 系と Windows は既定で旧形式のまま
- 既存 DB はそのまま開けて、 形も変わらない。 縮めるなら `Engine::migrate_column_pad(path)` (offline、 移すと version 13)
- `unpack_to_dir` で展開した DB も、 この OS の既定の形になる。 packed (`pack_dir`) は旧形式 (v12 以下) のまま
- `GrowableOptions::column_pad` / `Engine::migrate_column_pad` / `column::CELLS_PAD` が増えた

### Fixed — 後ろの table の列が、 先頭から自分の行までの 0 を実ディスクに抱えた (macOS、 #400、 #401)

APFS は書いた所に隣り合う 16 MiB 未満の穴を 0 で埋めて実体化する。 列の cell は DB 全体の通し eid の位置にあるので、 後ろの
table の列は header と自分の行の間が実ディスクになっていた (列 1 本最大約 16 MB、 eid 約 400 万まで)。 列の cell を header から
17 MiB 離して、 その穴を埋めさせない (離した分は file の上の穴と仮想の予約だけ)。 列は自分の header で形を名乗るので、 1 つの
DB に新旧の形が混ざってよい。 先回りして伸ばす歩幅も、 その列の行の量 (1 回 1 MiB まで) で決める。

列 (`himo/`) の実ディスク (macOS):

| 表 × 行 × 列 | 0.29.4 | 0.30.0 (新規 DB) | 0.29.4 の DB を移行 |
|---|---:|---:|---:|
| 8 × 10 万 × 5 | 115.8 MB | 26.9 MB | 17.4 MB |
| 30 × 2 万 × 6 | 421.0 MB | 30.5 MB | 20.5 MB |
| 2 × 300 万 × 4 | 180.0 MB | 102.9 MB | 96.2 MB |

Linux / Windows の DB は元から穴のままなので、 実ディスクは変わらない。

## 0.29.4 — 2026-10-05

patch。 on-disk 形式は 0.29.3 と同じ。

**上げる時の注意**:

- `Engine::open_immutable` / `Database::open_immutable` / `Engine::is_immutable` / `enchudb_oplog::filelock::exclusive_held` が増えた

### Fixed — 0.28.5 から open 後に索引を組むとヒープ・footprint が膨らんだ (#394、 #396)

0.28.5 (#373) の索引の組み立ては、 `(eid, 値)` の並びと添字を全部 Vec に集め (1,500 万行で 360 MB の一時確保、 macOS は
解放後も footprint に残る)、 1 回の pin を持ったまま bucket を倍々で伸ばしていた (伸ばすたびの古い backing が epoch を
過ぎず、 readonly で読むだけの process では残り続けた)。 1 回目に値ごとの件数を数え、 2 回目に件数ちょうどの bucket へ入れる。

行 1,500 万 / 値 24 万種の Number 列を readonly で開いて 1 回引いた時:

| | 0.28.4 | 0.29.3 | 0.29.4 |
|---|---:|---:|---:|
| ヒープ増分 | +81 MB | +197 MB | +78 MB |
| 組む間の峰 | +81 MB | +581 MB | +82 MB |
| footprint | 90 MB | 569 MB | 88 MB |
| 1 回目の `pull_raw` | 214〜229 ms | 313〜319 ms | 162〜169 ms |

### Added — 書き手の居ない DB を複数の読み手で開く `open_immutable` (#395、 #397)

作り終えて公開した DB (次の版は別の directory に作って差し替える) を複数 process から読む開き方。 `open_readonly` と同じく
lock を取らず (読み手は何本でも、 書き手も待たせない)、 書き込み API は拒む。 違いは Leaf の借用の読み (`get_text` /
`get_content` / `get_entity`) を debug build で止めないこと (#107)。

- 開く時に書き手が居れば `ErrorKind::WouldBlock`
- debug build は借用の読みのたびに書き手が居ないかを見て (共有 lock を待たずに試してすぐ外す)、 居れば panic

## 0.29.3 — 2026-10-05

patch。 on-disk 形式は 0.29.2 と同じ。

**上げる時の注意**:

- `Engine::consumer_wakeups` / `OpLog::set_append_hook` が増えた
- 何もしていない間、 consumer thread は寝ている (sync / changefeed を使う DB は 1 秒ごとに起きる)

### Fixed — 何も書いていない DB でも consumer が 1 ms ごとに起きた (#391、 #392)

consumer は queue が空だと 1 ms 眠っては見回っていた。 何もしない DB 1 つで 1 秒に約 500 回起き、 開いた DB の数に
比例して CPU を使っていた。

- 仕事が無い間は寝て、 書き手が queue に積んだ / WAL に書いた / 閉じる / WAL の空きを待つ時に起こされる (park / unpark)。
  書き手のコストは atomic を 1 回読むだけ
- 時間で起きるのは書き出し・畳みが残っている間 (100 ms の書き出しの周期まで) だけ。 sync / changefeed の DB は 1 秒ごと

| | 0.29.2 | 0.29.3 |
|---|---:|---:|
| 待機中の CPU (DB 32 個) | 231 ms/s (1 core の 23 %) | 0.00 ms/s |
| 1 つ書いて適用を待つ往復 | 1.25 ms | 4〜47 µs |
| 同期の書き込み 200 万行 (#388 の再現) | 12.0〜12.2 s | 12.1 s |

### Fixed — 0.29.2 の WAL の満杯で Commit marker の失敗が数わることがあった (#388 の残り、 #392)

- 満杯の時に consumer が畳み始めると、 最初に打つ Commit marker が満杯で落ち、 `wal_commit_failures` に数わっていた。
  満杯なら打たない (本体を書き出してから畳むので復旧には要らない)
- 空いている時の試みを 「畳めなかった」 と覚え、 待っている書き手がそれを見て諦めていた
- どちらも落ちるのは Commit marker の計数と警告だけで、 行の中身は失われない

### Fixed — WAL が満杯の間に sync の floor を上げ続けることがあった (#57、 #392)

floor (相手に bootstrap を促す印) は 「前に bridge が見た時から新しく落ちていなければ満杯の episode は終わった」 で上げて
いて、 bridge を回す間隔で答えが変わった。 「最後に落ちてから 100 ms 落ちなかったら終わった」 で決める。

## 0.29.2 — 2026-10-04

patch。 on-disk 形式は 0.29.1 と同じ。

**上げる時の注意**:

- WAL (oplog) が埋まってきた時、 WAL に直接書く書き手 (Commit marker など) は落ちずに待つようになった (最大 5 秒、 畳めない時は
  すぐ諦める)。 書き込みが一瞬止まりうる
- `OpLog::set_room_waiter` / `OpLog::checkpoint_and_reset` / `OpLog::capacity` / `OwnedOp::record_size` /
  `Engine::wal_room_folds` が増えた

### Fixed — 1 thread の書き込みでも WAL が溢れて Commit marker が落ちた (#388、 #389)

WAL は ring で、 空きを作るのは consumer の 100 ms ごとの tick の 「書き出し (oplog fsync + 本体 msync) → checkpoint を
進める → 畳む」 だけだった。 書き出しから畳むまでの間に次の record が入ると畳めないので、 書き手が休まず書く間は ring が
満杯まで埋まり、 Commit marker の append が落ちていた (sync を使わない DB でも)。

- 書き出しから畳むまで append を止める (`OpLog::checkpoint_and_reset`)。 consumer は ring の空きが 1/4 を切ったら、 apply を
  終えた直後にこれを呼ぶ。 自分の append が満杯にぶつかった時もその場で畳んで書き直す
- consumer 以外の書き手は満杯にぶつかったら、 consumer が空けるのを待って書き直す。 consumer が 1 回試して空かなければ
  (sync の bridge / changefeed が配り終えていない等) 待たずに諦める (今までどおり落ちて #57 の floor → bootstrap)
- README の Durability に、 何が落ちうるか (kill では残る / 電源断は書き出し後に残る / 配れない sync の DB) を書いた

| WAL 64 MiB、 1 thread で 200 万行 (insert + 古い行の delete) | 0.29.1 | 0.29.2 |
|---|---:|---:|
| 打てなかった Commit | 19 | 0 |
| WAL の空きの最小 (50 万行ごと) | 11 B | 34 MB |
| 時間 | 10.4〜10.5 s | 11.0 s |

## 0.29.1 — 2026-10-04

patch。 on-disk 形式は 0.29.0 と同じ (file version 12)。 回収する DB の directory に参照数の file
(`vocab.refs.seg`) が増える。

**上げる時の注意**:

- 0.29.1 が閉じた回収する DB を 0.29.0 で開くと、 辞書の索引を作り直す (開くのが遅くなるだけで壊れない)。 その後 0.29.1
  で開くと参照数を 1 回数え直す
- `Engine::build_vocab_refs()` は何もしなくなった (開いた時に回収が始まっているので呼ばなくてよい)

### Fixed — 回収する DB を開くたびに、 払い出した eid の最大値に比例する時間がかかった (#385、 #386)

0.29.0 の回収する DB は、 開くたびに既存の cell を local 0 から払い出し位置まで 1 つずつ数え直していた (行の無い slot も
行の lock を取って全 Tag 列を読む)。 表の eid 区間は pool に散るので、 entity cap の大きい DB では行が少なくても遅く、
数え終えるまで回収も始まらなかった (実構成: cap 2 億、 行 20 万で 29.7 秒)。

参照数は書き手が張る / 外すたびに増減しているので、 それを file に残すようにした:

- 参照数は DB の directory の `vocab.refs.seg` (mmap)。 きれいに閉じた後は、 開く時に数え直さずにそのまま使う
- 落ちた後 / 0.29.0 が書いた後 / file が無い時だけ、 開く時に生きている行の cell を数え直す (時間は 行の数 × 辞書を使う
  列の数、 空いた eid は生存 bitmap の 64 個単位で飛ばす)。 書き手が動く前に数えるので、 開いた直後から回収している

| entity cap 2 億 | 0.29.0 (数えるだけ) | 0.29.1 (開く全体、 きれいに閉じた後) | 0.29.1 (開く全体、 数え直し) |
|---|---:|---:|---:|
| 最後の表に 1,000 行 | 507 ms | 3.3 ms | 4.2 ms |
| 16 表に 16,000 行 | 997 ms | 3.4 ms | 5.5 ms |

書き込みの速さは変わらない (新しい値の `tie_text` は 0.29.0 と交互に計測して 131〜163 ns vs 133〜157 ns)。

## 0.29.0 — 2026-10-04

minor。 公開 API の追加と、 opt-in の **file version 12** (辞書の語の回収)。

**上げる時の注意**:

- 何もしなければ on-disk 形式は 0.28.6 と同じ (回収を有効にした DB だけが v12)
- 回収を有効にした DB (`GrowableOptions::vocab_reclaim` / `Engine::enable_vocab_reclaim`) は **0.28 以前の binary で
  開けない** (unsupported version で断る)。 有効にする前に、 その DB を開く全ての process / peer を 0.29 に上げること
- `FaultKind` に `StaleValue` が増えた (網羅的に match しているコードは腕を足す)
- `GrowableOptions` に `vocab_reclaim` が増えた (`..Default::default()` を使わない struct literal は欄を足す)
- `VocabUsage` (新しい型) は欄が増えうる

### Added — 辞書 (Tag の値) の語の回収 (#381、 #383)

Tag の値の辞書は全 table 共通で、 値は行を消しても戻らなかった。 一意な ID を Tag の主キーに持ち、 古い行から消す
表は、 生きている行が少なくても作った行の数だけ辞書を使い、 上限 (`vocab_max_entries`) に着くと DB の全ての表で
Tag が書けなくなった (再現: 生きている行 100 で、 上限 16,000 の DB が 16,000 個目で止まる)。

回収を有効にした DB では、 行から参照されなくなった値の場所を使い回す:

- 番号 = 世代 (上位 2 bit) | 場所 (下位 30 bit)。 使い回すたびに世代を進めるので、 古い番号 (アプリが持っていた
  `vocab_id` の戻り値など) は**該当なし**になる (別の値に当たらない)。 **番号は値が生きている間だけ有効**
- 空いた場所はいちばん昔に空いたものから使い回す (同じ番号が戻るのは 「空き場所の数 × 4」 回の破棄の後)
- 有効化: 作る時 `GrowableOptions { vocab_reclaim: true, .. }`、 既存 DB は `Engine::enable_vocab_reclaim()`
  (**次に開いた時から**効く)
- 開いた後、 既存の cell は書き込みのたびに少しずつ数え、 数え終えるまで回収しない (開くのは待たせない)。 一気に
  数えるなら `Engine::build_vocab_refs()`
- 購読 (live query) は条件の text の番号を押さえるので、 使い回しで別の値に向かない
- 古い番号での書き込みは oplog に積む前に断る (`FaultKind::StaleValue`)
- sync: peer ごとの番号の対応は世代込みの番号で持つので、 両方の peer が使い回しても混ざらない
- `VocabUsage` に `reclaim` / `reclaim_ready` / `reclaimable_entries` / `reclaimed`

回収しない DB の速さは変わらない。 回収する DB は新しい値の `tie_text` が数 ns 増え、 作っては消す負荷では辞書が
大きくならない分 速くなる (語 20 万個、 0.28.6 と交互に計測):

| | 0.28.6 | 0.29.0 回収なし | 0.29.0 回収あり |
|---|---:|---:|---:|
| 新しい値の `tie_text` | 98〜120 ns | 104〜128 ns | 110〜123 ns |
| `vocab_id` | 18〜23 ns | 17〜24 ns | 17〜24 ns |
| `get_text` | 6 ns | 6〜7 ns | 6〜7 ns |
| 削除 + 新しい値の書き込み | 233〜263 ns | 221〜316 ns | 186〜220 ns |

**まだ**: 値の byte (辞書の data) は回収しない。 使い回した値の byte も末尾に足すので、 data は入れた値の総量で
増える (id 1 つ約 20 B なら既定 512 MiB で約 2,600 万個)。 `vocab_usage()` で残りを見て `grow_vocab` で伸ばす。

### Added — 辞書の上限を開いたまま伸ばす / 使用量を軽く見る (#381、 #382)

- `Engine::vocab_usage()`: 語数・data の使用量と上限、 開いたまま伸ばせる幅を O(1) で返す (今までは列を全部
  走査する `vocab_orphan_stats` しか無かった)
- `Engine::grow_vocab(max_entries, data_size)`: `vocab_max_entries` / `vocab_data_size` を開いたまま伸ばし、 header に
  書く。 辞書の segment は宣言の 4 倍を予約するので (仮想アドレスだけ、 RAM / disk は書いた分)、 開いた時の上限の
  4 倍まで伸ばせる。 開き直すと伸ばした値の 4 倍まで。 Windows は予約を広げない (segment の file が予約の長さに
  なるため) ので、 伸ばせるのは 64 KiB の切り上げの端数だけ
- 予約を広げても、 file は宣言 size を越えて伸ばさない (宣言 size で予約する旧 binary が開けなくならないように)

### Fixed

- 辞書の data の上限に着いた時の報告が `DiskSpace` (空き不足) だったのを `VocabSpace` (辞書が一杯) に (#382)
- 開き直すと辞書の語数の上限が header の値でなく領域の長さ (64 KiB の切り上げ) で決まり、 作った時と食い違っていた (#382)
- 並行 insert でも辞書の data が上限を越えない (#382)

## 0.28.6 — 2026-10-03

patch。 公開 API の変更なし。 **辞書の索引の on-disk 形式が変わる** (下記、 migration は自動)。

**上げる時の注意**:

- 0.28.5 以前の DB は、 書き手が最初に開いた時に辞書の索引を作り直す (語数に比例する時間、 1 回だけ)
- 0.28.6 で書いた DB を 0.28.5 以前で開いても正しく読める (旧版は索引を全域の表として作り直す)。 その後 0.28.6 で
  開くと、 また作り直す
- readonly で開いている別 process は、 書き手が作り直した後も (新しい表を見て) 引ける

### Fixed — 辞書の索引が予約した領域の全域に散り、 引くたびに page cache を食う (#374)

辞書 (Tag の値 → 番号) の索引は、 作成時に予約した領域 (`vocab_max_entries` の次の 2 の冪 × 13 B、 entity cap
1,600 万なら 3.49 GB、 sparse) の全域を 1 つのハッシュ表にしていた。 語が少なくても slot は全域に散るので、
引く・入れるたびに別のページを触り、 page cache が 「語数 × ページの大きさ」 で膨らんだ。 メモリの小さい箱では
`lookup` のたびに読み直しになり、 実機で書き込み 1 回が 2〜9 ms → 5〜16 秒に跳ねた。

今は表を語数に合わせて持つ:

- 最初は 1024 slot (13 KB)。 語数が表の半分を超えたら、 倍の表を今の表の直後に作って移す。 古い表は書き換えない
  ので、 移す間も読み手は止まらない
- 直後に置けない (語数が領域の約 1/4 を超えた) 時だけ、 領域全体の表に組み直す。 この時は読み手を一瞬待たせる。
  辞書の上限は今までと同じ
- 形式は magic `VIX4`、 graceful close の印は clean flag `2` (旧版は `1`)

実測 (0.28.5 と交互に):

| | 0.28.5 | 0.28.6 |
|---|---:|---:|
| 語 2 万個の `vocab.index.seg` の実体 (entity cap 1,600 万) | 367 MB | 1.7 MB |
| `tie_text` 1 回 (語 20 万個、 cap 1,600 万) | 1,883〜2,156 ns | 98〜102 ns |
| `tie_text` 1 回 (語 20 万個、 cap 30 万) | 223〜228 ns | 95 ns |
| `vocab_id` ある語 (語 20 万個、 cap 1,600 万) | 54〜62 ns | 41 ns |
| `vocab_id` ある語 (語 2 万個、 cap 30 万) | 16〜17 ns | 18 ns |

語が少ない小さな DB の 「ある語を引く」 だけ 1〜2 ns 遅い (header の表を読む atomic の load が 2 つ増えた)。
実機の 1 GB 箱での page cache の量は測っていない。

### Known

- 同じ値を複数 thread で同時に辞書に入れると、 負けた側の番号と data が残る (書き方によっては値の 4〜5 倍の番号を
  使う)。 0.28.5 以前から同じ (#378)
- `crash_recovery` の SIGKILL 試験が CI で時々落ちる (#377)

## 0.28.5 — 2026-10-02

patch。 on-disk format・wire は不変、 migration 不要。 公開 API の変更なし。 索引 (メモリ上、 open 後に Column から
組む) の持ち方だけが変わる。

### Fixed — Tag 列の索引が、 辞書 ID の範囲まで配列を伸ばしていた (#373、 #358 の残り)

索引 (`LockFreeCylinder`) の値ごとの bucket の配列は、 値 = 辞書 ID の位置に要素を置く。 辞書は DB で 1 つなので、
他の表の行が辞書 ID を進めると、 1 つの列の値は少なくても配列は辞書全体の大きさまで伸びた (空の要素 1 つ 8 B)。
索引のメモリが 「Tag 列の数 × これまでに作られた一意な値の数」 で単調に増え、 行を消しても縮まず、 再起動でも
戻らない (開き直すと同じ大きさに組み直す)。 0.28.3 で空の要素に bucket を作らなくした (#358) 後の残りがこれ。

今は、 値が**配列の今の長さ未満なら配列、 それ以外は値の順の run** (`SparseRuns`、 1 件 12 B — 時刻や 64 bit の ID の
列で使っていた形) に置く。

- 配列を伸ばすのは、 伸ばした後も中身が 1/4 以上詰まる時だけ (1024 要素までは無条件)。 まばらな値は run に置く
- 1 つの値に行が溜まると (遠い辞書 ID を多くの行が持つ列)、 配列を伸ばして run から bucket へ移す
- open 後に索引を組む時は、 全部を見てから振り分け、 run は 1 本にまとめて作る

実測 (1M 行、 表 T 個 (`id` tag 主キー + `kind` tag) を順に回して insert、
`cargo run --release -p enchudb-schema --example tag_index_bench 1000000 1 4 16 64`、 0.28.4 と交互に 2 回ずつ):

| 表 T | 索引のヒープ | where_eq(id) | open 後の初回 where_eq(id) (索引を組む) |
|---:|---:|---:|---:|
| 1 | 84.6 → 84.6 MB | 850〜878 → 826〜835 ns | 53 → 41 ms |
| 4 | 119.2 → 16.4 MB | 853〜878 → 863〜875 ns | 91 → 30〜56 ms |
| 16 | 264.4 → 16.5 MB | 838〜843 → **920〜963 ns** | 230〜234 → 148〜154 ms |
| 64 | 836.1 → 16.8 MB | 818〜906 → 718〜834 ns | 1502〜1524 → 1006〜1010 ms |

- 表 16 個の等値検索は約 1 割遅い (bucket の直接引き → run の二分探索)。 値の詰まった列 (配列のまま) の読みは
  criterion で差なし (`pull_raw/single_value` 70.7〜71.5 → 70.8〜71.5 ns)
- run に置いた値は値ごとの件数・種類数を O(1) で持たない: `himo_cardinality` / `slice_len` はその分を run から
  引いて数える (前から 2^20 以上の値はそうだった)
- 実機の負荷試験 (表 30 個以上) では測っていない。 手元の再現で配列の分が消えることまで

**残っているもの**: 表 1 個の一意な `id` 列のように値が詰まった列は、 今も値ごとの bucket で 1 行約 84 B
(run なら 12 B だが、 等値検索が二分探索になる)。

### Docs

- CHANGELOG / コメント / テストから消費側アプリの名前を外した (#372)

## 0.28.4 — 2026-10-02

patch。 on-disk format・wire は不変、 migration 不要。 公開 API の変更なし。

**上げる時に 1 つだけ注意**: sync の ring (`_sync_ops`) が、 枠を自動では足さなくなった (#368)。 ack が来ない間に
ring に溜められる record の数は、 「entity cap の残り全部」 から 「ring の大きさ」 (`enable_sync_tables` が決める、
残りの eid 空間の半分で最大 1 M 行) に戻る — 0.25 までと同じ。 満杯になると bridge が止まって ack + reclaim を待ち、
運べない record は WAL で待つ (WAL も一杯なら floor を上げて bootstrap、 #57)。 もっと溜めたい時は
`Engine::grow_table("_sync_ops", n)`。

### Fixed — ack が来ないと、 sync の ring が空いている eid 空間を全部取っていた (#368)

`_sync_ops` は満杯になったら bridge が止まる作りの ring だが、 0.26.0 で入った枠の自動追加 (table が枠を使い切ると、
どの table にも割り当てていない eid 空間から枠を足す) が ring にも効いていた。 ack が来ない間は、 空いている eid 空間を
全部取るまで止まらない。 取られた後は user の table が枠を足せず、 `entity_in` が `exhausted` を返す。 user の行が
増えていなくても起きる (同じ 1 行を書き換え続けるだけで、 書き換えの record が ring に溜まる)。

実測 (entity cap 1024、 `notes` の枠 8、 ring の最初の枠 508、 残りの eid 空間 445。 ack なしで `notes` の 1 行を
書き換え続けた後):

| | ring の枠 | 残りの eid 空間 | `notes` に入る行 |
|---|---|---|---|
| 0.28.3 | `[(8, 516), (579, 1024)]` | 0 | 8 |
| 0.28.4 | `[(8, 516)]` | 445 | 453 |

- 足さないのは ring だけ。 `_sync_peers` (peer ごとに 1 行)、 アプリの reserved table、 user の table は今まで通り伸びる
- 明示の `Engine::grow_table("_sync_ops", n)` は効く。 足した分だけ、 待っていた record が運ばれる
- 満杯の ring の error は効く手を言う: `ring is full (N eids — ack_sync + reclaim_sync_ops frees it,
  Engine::grow_table enlarges it)`。 今までの文面は `grow_entity_cap` を勧めていたが、 entity cap を伸ばしても
  ring は空かない
- **0.26.0 〜 0.28.3 で既に伸びた ring はそのまま** (枠は縮めない)。 eid 空間を取られた DB は
  `Engine::grow_entity_cap` で足す

測ったのは小さい DB だけ。 既定の大きさ (entity cap 16 M、 ring 1 M) では測っていない (経路は同じ)。

### Fixed — release build で dead_code の警告が 1 つ出ていた (0.28.3 の regression)

0.28.3 の `enchudb-engine` は release build で `field borrow_watch is never read` を出す。 #107 の番人は debug build
だけ中身を持つ型で、 release build では読む所が全部消えて field だけが残っていた。 動きには影響しない
(空の型で、 大きさも変わらない)。

### Fixed — `TableEidUsage` の doc: 「枠は固定で伸ばせない」 は 0.26.0 から誤り (#364)

`free == 0` は 「次の `entity_in` が枠を足す」 であって、 満杯ではない。 満杯 (`entity_in` が `Err`) は
`remaining_eid_capacity() == 0` かつ `free == 0` — 書き手が動いている間に見るなら、 この順に見る (逆の順だと、
2 つの読みの間に枠が足されて満杯に見える)。 `_sync_ops` は上の通り枠を足さないので、 `free == 0` が満杯。

この doc の通りに 「空き 0 = 満杯」 と読んでいた engine の test 2 本が、 枠が伸びる直前の一瞬を踏んで CI で時々
落ちていた (#364、 `full_ring_backpressures_instead_of_dropping`)。 枠を足す直前に 60 ms 眠らせると 3 回中 3 回、
CI と同じ文面で落ちる。 同じ状況で `reopened_store_recovers_reclaimed_slots_and_keeps_bridging` は、 肝心の
reopen 後の自己修復を外しても通っていた (前提が黙って抜ける)。 今は ring が伸びないので、 どちらも起きない。

### CI

- `check (release profile)`: `RUSTFLAGS="-D unused" cargo check --release --workspace`。 `cfg(debug_assertions)` の
  付いたコードは debug の test / clippy では全部 compile されるので、 release build でだけ出るものは信号が無かった
  (上の警告がそれ)。 `-D warnings` でなく `-D unused` なのは、 toolchain が上がって lint が増えた時に関係ない PR を
  赤くしないため

## 0.28.3 — 2026-10-01

patch。 on-disk format・wire は不変、 migration 不要。 公開 API は追加だけ (`Table::recent` / `Engine::recent_by_id` /
`Engine::recent` / `Engine::get_entity_owned` / `EntityValueOwned`)。

**上げる時に 1 つだけ注意**: debug build に、 Leaf を借用で読む API (`get_text` / `get_content` / `get_entity`) の
番人が入った (#107)。 書き手が同時に動きうる状況でこれらを呼んでいるコードは、 debug build (test を含む) で panic
する — copy 版 (`get_text_owned` / `get_content_owned` / `get_entity_owned`) に替える。 release build は不変。

### Fixed — Tag 列の索引が、 辞書 ID の範囲まで空の bucket を作っていた (#358)

`LockFreeCylinder` の dense 配列は、 値が配列の外なら伸ばす。 その時に間の全要素へ空の bucket (`Arc` と `Buf` の
確保で約 90 B) を作っていた。 Tag の値は DB で 1 つの辞書の ID なので、 配列は 「その列にある値の数」 でなく
「辞書 ID の範囲」 まで伸びる — 表の多い DB では、 他の表が進めた辞書 ID の分まで全部の列が空の bucket を抱え、
ヒープが 「Tag 列の数 × 辞書の大きさ」 で増えた (マルチユーザーのサーバ構成の負荷試験で 1,000 人ごとに 150〜190 MB)。
今は配列の要素が bucket への pointer か null で、 bucket は値が最初に入った時に作る。

実測 (issue の再現手順、 64,000 行、 表 1 / 4 / 8 / 16 個でのヒープの増分):

| | 1 | 4 | 8 | 16 |
|---|---|---|---|---|
| 0.28.2 | 5.5 MB | 22.8 MB | 48.7 MB | 99.4 MB |
| 0.28.3 | 5.4 MB | 7.6 MB | 10.8 MB | 17.1 MB |

**残るもの**: 配列そのもの (空の要素 1 つ 8 B) は辞書 ID の範囲まで伸びる (倍々で伸ばすので最大その 2 倍、 上限は
1 列 8 MB)。 表 1 個につき約 0.8 MB の増え方はこれで、 「Tag 列の数 × 辞書の大きさ」 の形は係数が約 90 B →
8〜16 B になって残っている。 消すには値のまばらな列を値の順の run に回す変更が要る (#358 は実機の確認が
取れるまで open)。

読みの経路に足されたのは load 1 つと分岐 1 つ。 前後の binary を交互に回した criterion は `pull_raw/single_value`
177 → 182 ns、 `tie/plain_value` 31.7 → 30.6 ns — 計測中の load average が 40〜150 で、 差は雑音の幅の中
(「速くも遅くもなっていない」 以上のことは言えない)。

### Fixed — `decode_batch` が、 相手から届いた件数をそのまま確保していた (#362)

`decode_batch` は先頭 4 byte (件数) をそのまま `Vec::with_capacity` に渡していた。 大きな件数だと record を 1 件も
読む前に 「件数 × record の大きさ」 を確保しようとし、 Linux では確保に失敗して**プロセスごと abort する** (panic で
ないので拾えない)。 sync の pull で相手から届いた bytes を読む入口なので、 壊れた応答や悪意のある相手の 4 byte で
受け側が落ちる。 今は確保する件数を 「残りの bytes に入りうる件数」 (record 1 件 = 長さ 4 byte + 最小 98 byte) で
頭打ちにする。 wire format は不変。

root crate の test (`fuzz_like_parsing`) は元からこの入力を食わせていたが、 CI で回っておらず (下の CI の項)、
macOS は大きな確保を触るまで実体化しないので手元でも通っていた。 CI に足した最初の実行で
`memory allocation of 180490557696 bytes failed` として出た。

### Changed — Leaf を借用で読む API を、 書き手が動きうる状況で debug build が止める (#107)

`get_text` / `get_content` / `get_entity` は live mmap への借用 (`&[u8]`) を返す。 Leaf の値 (content も Leaf) は、
返した後に書き手が張り直す / 外すと手元の中身が変わる (#106)。 0.28.1 の実測: 読み手 4 本が `get_text` で読み、
書き手が 100 万回張り直すと、 壊れた中身 487 回 + 範囲外 panic 149 回。

debug build は次の時に panic する (release build は何もしない):

- `open_readonly` の engine で Leaf を借用で読んだ (別 process の書き手と共存するための開き方)
- 借用の読みが始まった後に、 その読み手でない thread が Leaf を書いた engine で Leaf を借用で読んだ
  (並行の書き手 / `tie_text_async` を適用する consumer / sync の apply)

止めないもの: 1 本の thread で書いて読む、 書き終えてから複数の thread で読むだけ、 Tag の列。 見逃すもの: 最初の
1 回、 1 本の thread が借用を持ったまま自分で書く場合。 止めすぎるもの: 別々の thread が時間をずらして読んで書く場合。

- **`Engine::get_entity_owned` / `EntityValueOwned`** を追加 (`get_entity` の copy 版)
- CLI の `--readonly` の `.entity` / `.dump` が借用版を使っていたのを copy 版に替えた

### Added — 直近 N 件を table の大きさによらずに取る (#21)

```rust
let latest = posts.recent(80);        // schema: 新しい順 (insert の逆順) に最大 80 件
eng.recent_by_id(himo_id, 80);        // engine: 列に値のある row を新しい順に
eng.recent("posts.ts", 80);
```

列の table の払い出し済みの末尾から逆にたどり、 n 件そろった所で止まる。 `Table::recent` は `all()` と同じ代表列。

実測 (`cargo run --release --example recent_bench`、 直近 80 件、 中央値、 M2 Max、 load average 60〜80 の中):

| rows | `entities_with_himo().rev().take` | `order_by_desc().limit` | `Table::recent` | SQLite `ORDER BY id DESC LIMIT` |
|---|---|---|---|---|
| 50,000 | 94〜105 µs | 584〜647 µs | 0.54〜0.58 µs | 7.0〜7.1 µs |
| 1,000,000 | 1,990〜2,661 µs | 73,006〜76,317 µs | 0.54〜0.58 µs | 7.0 µs |

順序は **eid を払い出した順**の逆で、 次の時は書き込みの順とずれる: table の枠を使い切った後に削除済みの eid が
使い直された時、 sync で届いた row (届いた順)、 table に属さない列で削除がある時。 時刻で並べるなら時刻の列で
`order_by_desc(col).limit(n)`。

### CI — test を全 crate に広げ、 今通っている wasm の組を check で固定 (#98 / #230)

`test` job は core 5 crate (oplog / engine / schema / sql / sync) だけで、 残りは壊れても信号が出なかった。 3 job 足した。

- `test (periphery crates)`: connect / kafka / ngram / textsearch / transport / ffi / cli / rag
- `test (root crate)`: root crate — 最初の実行で #362 を見つけた
- `check (wasm cross)`: `wasm32-unknown-unknown` (ngram / textsearch) と `wasm32-wasip1` (ngram / textsearch / oplog)。
  cfg gate を 1 行外すと PR #194 の初版と同じエラーで落ちることを確かめた。 engine の wasm は通らないまま (#230)

### Known

- `sync_ops_freelist_reopen` の `full_ring_backpressures_instead_of_dropping` が CI (Linux) で落ちることがある (#364)。
  同じ commit の 2 回の実行で 1 回だけ落ちた。 手元 (macOS) では 40 回回して再現せず、 原因は未確定

## 0.28.2 — 2026-09-30

patch。 on-disk format・公開 API・wire は不変、 migration 不要。

### Fixed — `grow_entity_cap` の後も列が伸びず、 書き込みが `WriteRejected(DiskSpace)` で断られる (#355)

create / 列の定義で作る himo 列・版数列・tombstone 列の segment を、 reservation 分でなく **作成時の cap 分**で
予約していた (予約は 64 KB 切り上げなので、 cap 4,096 の Tag 列は 16,379 行目で頭打ち)。 `grow_entity_cap` は
header と entity の bitset しか伸ばさないので、 cap を広げても列が予約の端で止まり、 `needed exceeds reservation`
が空き不足 (`FaultKind::DiskSpace`) として返っていた (ディスクの空きとは無関係、 tmpfs でも起きる)。 open は元から
reservation 分で開くので、 **同じ process で作った列だけ**の問題 — 0.28.1 以前でも grow の後に開き直せば書ける。
今は create / define も open と同じ reservation 分で予約する。 仮想予約は reopen 後の今の状態と同じで、 iOS /
Windows (reservation = cap) は挙動不変。

検証: 倍々に grow しながら 4 万行、 先に 100 万まで grow + sync (版数・tombstone 列) + delete + reopen で全行
読める。 直す前は 16,379 行目 / 6,463 行目で `WriteRejected(DiskSpace)`。

既知の残ギャップ: Tag の辞書の上限 (`vocab_max_entries`、 既定 = 作成時の cap × 16) は header 焼き込みで grow に
追従しない。 小さく作って grow で伸ばす DB は、 一意な Tag 値が多いと `VocabSpace` で止まる
(`GrowableOptions { vocab_max_entries, .. }` で create 時に上げる)。

## 0.28.1 — 2026-09-29

patch。 on-disk format・公開 API・wire は不変、 migration 不要。

### Fixed — 途中で切れた delete の修復と local-only table の片付けが row lock を取っていなかった (#349)

`repair_interrupted_deletes` / open 時の `finish_interrupted_deletes` (→ 本体を消す処理) と
`clear_local_only_tables` は、 行の cell を 1 列ずつ消すのに row lock (#135) を取っていなかった。 他の cell の
書き手は全部 row lock の中なので、 `read_row` / `get_many` (#206) で 1 行をそろって読む相手に、 消している途中の
行 (片方の列だけ在る) が見えた。 #131 の 「握って読む間は cell が動かない」 前提も同じ理由で崩れていた。
今は行を握って消す (delete から来た時は入れ子で素通り)。 test は読み手 7 本で 1.5 秒、 直す前は片方だけの組が
clear で 14,485、 修復で 15,313〜28,275 (毎回落ちる)、 直した後は 0。

### Tests — reclaim + reopen の後も LWW の記憶が残る (#160)

#160 (揮発の `HlcStore` を配送バッファから作り直すので、 reclaim 済みの範囲の版数が reopen で消え、 ローカルの
より新しい行が古い record で巻き戻る) は v9 (per-cell version column、 #173) で構造ごと直っていた。 issue の
再現手順 (受けた行をローカルで書き換え → 配送バッファを reclaim → reopen → 新品の transport で古い record) を
そのまま test にした (`version_of` が揮発の store を引く変異で落ちる)。 削除の復活の方は #140 の test。

### Docs — `GrowableOptions::max_himos` の default は 256 (#118)

field の doc が 「default 4096」 のままだった (実際は 256、 上げない理由は `DEFAULT_MAX_HIMOS` の doc — 列の領域が
max_himos 倍になる)。 列の多い schema は create 時に `GrowableOptions { max_himos, .. }` で上げる。

## 0.28.0 — 2026-09-29

**oplog の record を v3 にした minor** (#58)。 あわせて、 WAL が満杯で載らなかった write が相手に届かない穴 (#57) と、
Leaf の読みが原理的に返らないことがある穴 (#131) を塞いだ。 **on-disk の oplog record の形式が変わる** (下の
「互換」)。 DB 本体の形式と公開 API の既存部分は不変、 migration 不要。

### 互換 — oplog の record v3 (#58)

- **新版は v3 の record を書き、 v2 も読む** (旧 binary が書いた WAL、 旧版の peer が署名した中継 record)。 v2 の
  署名もそのまま検証できる
- **旧 binary は v3 の record を読めない**。 新版で書いた `.oplog` を旧版で開くと、 checkpoint より後の v3 record は
  scan が止まって当てられない。 **下げる時は `oplog_sync()` / `flush()` してから**
- **旧版の peer は v3 の record を受け取って当てられる** (受け手は op を `WireRecord` から取り、 署名は bytes のまま
  検証する)。 ただし **旧版の peer は v3 の record を bytes のまま中継 (gossip) できない** (`unsupported record
  version` で弾く)。 relay を挟む構成は relay から先に上げること
- sync の wire format、 `_sync_ops` の形は不変

### Fixed — oplog の record header が CRC の対象外 (#58)

record の CRC は payload だけで、 header (op / len / lsn / hlc / author) が壊れても magic が残っていれば scan を
通った。 WAL は ring を使い回すので、 crash で header の後半の page だけ前の周の bytes が残ると、 前の周の中身を
今の lsn / HLC で recovery・bridge・audit・publish に流しえた。 v3 は CRC に header の値も混ぜる (payload の FNV-1a に
4 byte ずつ xor → 掛け算)。 `OpLog::append` は 527 → 544 ns (+3%)。

(#58 の残り 2 つ — `pending_writes` の漏れと、 短い `.oplog` での open の panic — は以前の版で直っていた)

### Fixed — WAL が満杯で載らなかった write が相手に永久に届かない (#57)

WAL に載らなかった write はローカルの表には書かれるが `_sync_ops` に入らず、 差分 pull では二度と届かなかった
(#268 で数えて警告するようにはなっていた)。 既存の 「history floor より前の cursor の puller は bootstrap で live
state を受け取る」 (#140) に乗せた:

- OpLog が載らなかった record の (author, HLC) を覚え (`take_dropped`)、 bridge がその author の floor を上げる。
  自分の write は max(今, 落ちた HLC)、 中継した他人の record は落ちた record の HLC
- 上げるのは満杯の episode が終わった周 (新しく落ちなかった周) か、 最初に落ちてから 5 秒後。 それまでに配った
  record は上げる時の 「今」 より小さい HLC なので、 その puller も bootstrap に回る
- publish は record を集めた後にも floor を広告する (`publish_since_for_peer` は広告していなかった)
- 同期 write が WAL に載らなかった時も cell に版数を付ける (旧: `Hlc::ZERO` で、 後から届く古い write に負けた)
- 観測: `Engine::wal_drop_floor_bumps()`

WAL が満杯になると、 その episode ごとに相手は 1 回 bootstrap する。

### Fixed — Leaf の読みのやり直しに上限が無い (#131)

`get_text_owned` / `get_content_owned` の Leaf の読みは、 #128 で 「進捗の無い連敗だけ数える」 形になっていて、
書き手が同じ cell を書き換え続ける限り原理的に返らなかった。 揃った版を 64 回掴めなかったら、 その行の row lock
(#135) を **書き手より先に**握って 1 回で読む (Leaf の cell を書き換える経路は row lock の中)。

- readonly の Engine (別 process の読み手) は握らない (row lock は process の中だけ。 握って 1 回で諦めると、 値が
  あるのに None が返る)。 別の行を握っている thread も握らない (互いを待って止まるので)。 どちらも従来の読み直し
- `read_row` / `get_many` の握って読む経路も、 書き手より先に握るようにした
- `tie_to_by_id` は 12.79 → 12.91 ns (row lock の stripe を 1 つの構造に並べた)

### 既知の残り

- 別の行を握っている thread の Leaf の読みには、 今も上限が無い
- WAL が満杯で record を落としてから、 floor を上げるまで (次の bridge、 満杯の間は最大 5 秒) の間に process が
  落ちると、 floor が上がらない
- changefeed の listener (WsPushHub など) は WAL から直接配るので、 WAL に載らなかった write は届かない
- `clear_local_only_tables` / `repair_interrupted_deletes` が row lock を取らない (#349)

## 0.27.6 — 2026-09-28

**Leaf 列の untie / delete と並行する読みに、 別の行の値が返る穴を塞いだ patch** (#343)。 on-disk format /
公開 API は**不変**、 migration 不要。 **Leaf 列 (本文など) を並行に読み書きする consumer は上げること**。

### Fixed — Leaf 列の untie / delete と並行する読みに、 別の行の値が返る (#343)

Leaf 列の値を untie / delete すると、 並行して `get_text_owned` / `get_content_owned` で読んでいる thread に
**別の行の値**が返ることがあった (読み手 1 本で 3 秒に 5,117〜8,554 回)。

untie / delete / consumer が当てる delete / `clear_local_only_tables` の 4 経路が、 **slot を返してから**列を
消していた。 その間に別の行の書き込みが同じ長さの slot を再利用すると、 lock 無しの読み手は 「列はまだ旧 offset、
その slot は別の行の値で揃っている」 状態を見て確定した。 書き換え (re-tie) は #119 で 「置く → 列に出す → 旧 slot
を返す」 の順に直していたが、 消す側が残っていた。

4 経路とも 「列を消す → slot を返す」 の順にした (#119 と同じ)。 LWW で負けた untie / delete は従来どおり slot を
返さない。 列を消してから slot を返すまでの間に落ちても、 空き slot の一覧は open 時に live な cell から作り直すので、
漏れも破損も無い。

### 検証

x の値を書いては外す thread、 y を同じ長さの別の値で書き換え続ける thread、 x を読む読み手 4 本を 3 秒回し、 x の値
か None 以外が返ったら落とす。

| 経路 | 旧順序での検出 |
|---|---|
| untie (`tests/issue343_leaf_free_after_clear.rs`) | 8/8 回 (1 回 4,931〜62,239 件) |
| delete (同上) | 8/8 回 (215〜12,825 件) |
| consumer の delete (`apply_op`) | 8/8 回 (167〜1,820 件) |

### 既知の残り

- 読み手が確かめるのは 「列の offset が変わっていない」 だけなので、 読み手が止まっている間に同じ slot が別の行を
  経由して元の行に戻る順序 (ABA) では、 別の行の値を返しうる (re-tie の #119 と同じ穴、 起きる窓はずっと狭い)
- `clear_local_only_tables` と実行中に呼べる `repair_interrupted_deletes` は行の lock を取らない

### Tests / Docs

- 固定の `sleep` / 壁時計に頼るテストを、 条件が成り立つまで待つ形にした (#341: #336 / #273 / #274 / #278 / #272)
- `number64` の oplog の確認を audit から listener に替えた (#340: consumer が WAL を畳むと audit は空になる、 #335)
- `enchudb-schema` の README のサンプルを今の API に合わせた (#347、 #288)

## 0.27.5 — 2026-09-28

**changefeed の listener に commit 済みの record が届かない穴を塞いだ patch** (#337)。 on-disk format / 公開
API は**不変**、 migration 不要。 **`add_change_listener` を使う consumer (WsPushHub を含む) は上げること**。

### Fixed — changefeed の listener が commit 済み record を取りこぼす (#337)

`oplog_sync()` は Commit → fsync → checkpoint を進める → (bridge) → listener へ配信、 の順に進む。 途中で
consumer の tick が来ると、 tick は `head == checkpoint` なので配らずに WAL を畳み (fold の条件は bridge しか
見ていなかった)、 listener の cursor を先頭に戻す。 配信は lock も CAS も無く最後に cursor を上書きするので、
巻き戻しを古い終端で潰し、 cursor が新しい ring の head より先に居座って、 そこまでの record が届かなかった
(#196 と同じ lost update)。

- 2 万回の tie + `oplog_sync` で 8 回中 1 回、 1,184 件が届かない
- listener の処理に 200 µs かかると、 5,000 件中 **3,192〜4,715 件**が届かない (5/5 回)。 配信先へ書く listener
  (WsPushHub) では大半を落とす

直し方:

- 配信 (cursor の読み → 配る → 進める) と fold を lock で直列にする
- listener が居れば、 配り終える (cursor >= head) まで WAL を畳まない。 例外は bridge と同じ満杯の死区間
  (閉じられない孤児の group しか残っていなければ畳む)
- consumer は fold の前に毎 tick listener に追いつかせる

### Changed

- **配信は 1 本ずつ**になった。 `oplog_sync()` は、 他の thread が配っている最中ならそれを待ってから自分の commit
  を配り、 配り終えてから返る (戻った時点で配り終えている、 という doc の約束は変わらない)
- listener の中から `oplog_sync()` を呼んでよい (その呼び出しは配らずに返り、 残りは呼び出し元の配信か consumer
  が配る)。 **listener の中で別の thread の `oplog_sync()` を待たないこと** (その thread はこちらの配信が終わるのを
  待っているので、 互いに待って止まる)
- listener が遅いと、 配り終えるまで WAL を畳まない分、 WAL の使用量が増えうる

### 検証 (`tests/issue337_changefeed_fold.rs`)

| | 結果 |
|---|---|
| 修正前 | 5/5 回落ちる (3,192〜4,715 / 5,000 件が届かない) |
| 修正後 | 5/5 回通る |
| 配信の lock だけ残す | 4/4 回落ちる (2,864〜4,749 件) |
| 配信の lock + fold 側の lock | 2/3 回落ちる (2〜3 件、 配る前に畳む窓) |

- `oplog_sync_returns_after_its_records_are_delivered`: consumer の配信と重なる形で 3000 回、 戻った時点で届いて
  いるか。 `oplog_sync` を待たない形 (`try_lock`) に戻すと落ちる
- `oplog_sync_inside_a_listener_does_not_block`: listener の中の `oplog_sync` で止まらないか。 再入の見分けを外すと
  30 秒の上限で落ちる

### 既知の残り

- テストで当てられていない手当てが 2 つある (fold 側の lock / fold 前の追いつき)。 コードから必要と判断して残した
- #335 (`number64` の audit が空) は、 `oplog_sync` と audit の間に consumer が WAL を畳むだけのテストの前提の
  問題と判明 (本体のバグではない)。 テストの修正は別

### Tooling

- `scripts/mutate.py`: 変異試験の runner (#334)。 1 run ごとに時間の上限を置き、 返ってこない変異はプロセス
  グループごと kill する。 SIGKILL で戻せなかった file は次の起動で戻す (その間に編集されていれば戻さずに止まる)

## 0.27.4 — 2026-09-28

**sync の bridge が WAL を畳んだ直後に止まり、 開き直すまで何も送らなくなる穴を塞いだ patch** (#268 の 2 回目の
再発)。 on-disk format / 公開 API は**不変**、 migration 不要。 **sync を使う consumer は上げること**。

### Fixed — WAL を畳んだ後、 前の周の Commit を読んで bridge が止まる (#268)

v0.26.14 で 71 時間止まった再発の機序。 報告の値 (cursor = 256 = 32 + 112 × 2 で固定、 head / checkpoint だけ
25 MB 進む、 再起動で滞留 81,946 件が一括で出る) と合う。

1. 畳む (`try_reset_if`) のは header の head / checkpoint を 32 に戻すだけで、 ring の中の前の周の record は残る
2. append は head を先に進めてから payload → 署名 → header を書く。 書いている最中の record の header 位置には、
   前の周の record の header がまだ見える
3. bridge の scan (lock-free) がその窓で読むと、 前の周の Commit (payload 0 = CRC が必ず合う) で group を閉じた
   つもりになり、 cursor を今の周の record の境目でない位置へ進める。 以後そこから読むと毎回 bad magic で空の
   scan が続く (cursor < head なので #196 の検出は鳴らない)

`OpLog` に**書き終えた終端**を持たせ (append の 3 経路は `append_lock` の下で書き終えてから置く。 畳む / 
`reset_to_checkpoint` / open でも揃える)、 scan は head ではなくそこまでしか読まない。

放っておくと WAL が満杯まで進み、 `wal_fold_safe` がずれた cursor からの空 scan を 「閉じられなかった孤児」 と
読んで畳み、 bridge していない record が sync から永久に消えうる (コードからの推論、 未実測)。

### 検証

`issue268_stale_record`: 毎周、 前の周の Commit を ring の先頭に残して畳み、 bridge と同じ形の scan を別 thread で
回しながら署名付き record と Commit を書く。

| | 3000 周中、 止まった周 |
|---|---|
| 修正前 | 2976 / 2998 / 2978 (cursor が 144 で固定、 1 件も運ばない) |
| 修正後 | 0 / 0 / 0 |

### 既知の残り

- この版より前に cursor がずれた稼働中のプロセスは自力では戻らない (開き直せば戻る)
- #268 は soak で再発しないことを確かめるまで open のまま

## 0.27.3 — 2026-09-27

**並行書き込みで別の cell の値が化ける穴と、 辞書の番号の二重払い出しを塞いだ patch** (#135 / #206 /
#327 / #328)。 on-disk format は**不変**、 migration 不要。 **複数 thread から同じ行 (特に Leaf 列) を書く
consumer、 空きの少ない環境で使う consumer は上げること**。 API は足すだけ (下の Added)。

### Fixed — 同じ Leaf の cell を並行に書き直すと、 関係ない cell の値が化ける (#135)

同じ cell を複数 thread から `tie_*` で書き直すと、 2 本が同じ旧 Leaf slot を読んでどちらも free し、 その
slot が 2 度払い出されて**別の cell の中身を上書きした**。 8 thread で回すと、 関係ない 16 万 cell のうち
29,011 個が他の値に化けた (5/5 回)。 issue の記述 (silent None) はこの症状の一部だった。

- 行ごとの書き込みの版 (`row_lock`) を足した。 local id の下位 12 bit で選ぶ 4096 本の stripe に seqlock を
  置き、 cell を書く経路 (`set_cell_local` / `clear_cell_local*` / `apply_delete_local` / Leaf の書き直し /
  consumer の `apply_op` / 受信 TieLeaf) はすべて握る = 同じ cell の書き手は重ならない
- 版は process の中だけに持つ (mmap に置かない)。 形式は不変で、 crash で握ったまま残ることも無い

### Fixed — `commit()` 1 回で書いた行を読むと、 同時には無かった列の組を掴む (#206)

2 列を同じ値で書き換え続けた再現で、 1,350 万回の読みのうち 360 万回がずれた。 schema の insert / update /
upsert の `commit()` は行を握って書き、 新しい `EntityRef::get_many(&[cols])` / `Engine::read_row` は
途中の書き込みに当たったら読み直す (書き手が休まず書き続けて 128 回揃わない時は握って読む = 飢えない)。

### Fixed — open 時の辞書の索引の作り直しが空き不足を無視する (#327)

前回正常に閉じていない DB を開くと辞書の索引を作り直すが、 伸ばす失敗を捨てて全域に書いていた (伸ばせな
ければ SIGBUS、 伸ばせても索引の散ったページを数えずに書くので #317 と同じく消えうる)。

- 索引は見かけだけ伸ばし、 読むだけで書く slot を決め (正常な落ち方なら 0 件)、 書くページの空きを確かめて
  から書く。 **足りなければ書かずに open をエラーにする**
- 作り直しの probe を index_cap 回で打ち切る (旧: 索引が満杯なら永久 loop)
- open より前に効く margin の既定値 `enchudb_engine::segment_map::set_default_space_margin` を足した

### Fixed — 辞書の採番が並行 insert で同じ番号を 2 回配りうる (#328)

番号を取った後に data / offsets を伸ばせないと `count` を巻き戻していた。 その間に次の番号を取った insert が
居ると同じ番号が再び配られ、 offsets が上書きされる (前の値を指していた cell が別の値を読む)。 0.27.2 の
#316 / #317 で 「伸ばせずに断る」 経路が実際に通るようになって顕在化しうる。

- 番号は巻き戻さずに捨てる (捨てた番号は空の値として読める)。 捨てる数を減らすため、 番号を取る前に伸ばせるかを見る
- header の件数 / data の終わりを `fetch_max` で書く (旧: 並行 insert が逆順に終わると件数が戻り、 開き直した
  後に使用済みの番号を配り直しえた)

### Added

- `Engine::write_row(eid)` (行を 1 回の書き込みとして書く guard、 同じ thread は入れ子可) /
  `Engine::read_row(eid, f)` / `EntityRef::get_many(&[cols])`
- `enchudb_engine::segment_map::set_default_space_margin`

### Changed

- 前回正常に閉じていない DB を、 索引の作り直しに要る空きが無い状態で開くと、 open が `Err` を返す (旧: SIGBUS
  か黙って消えうる)
- engine の tie 1 回が 10.2-11.0 ns → 13.1-13.7 ns (行の版を握る分)。 schema の insert / update は揺れの幅と同程度
  (insert 4 列 233-266 → 244-274 ns/row、 8 thread で別々の行を update 335-353 → 339-360 ns/row)

### 検証

- `issue135_concurrent_retie`: guard を外すと 5/5 回落ち (29,011 cell が化ける)、 入れると 5/5 回通る
- `issue206_row_boundary`: 書く側の `write_row` を外しても、 読む側の `read_row` を外しても 3/3 回落ちる
- `issue327_rebuild_space`: 空きを確かめるループを外すと落ちる。 `failed_take_is_not_reissued` (#328):
  巻き戻しを戻すと落ちる

### 既知の残り

- `get` を 1 列ずつ呼ぶ読みは、 今までどおり行の境界を保証しない (`get_many` / `read_row` を使う)
- sync で届いた行は op ごとに書くので、 送り手の `commit()` 1 回ぶんの境界は持たない
- `write_row` を握ったまま `tie_async` → `flush_writes` を呼ぶとデッドロックする (consumer が同じ stripe で待つ)
- 同じ stripe に当たる別の行は、 書き手が待ち、 読み手が読み直す (結果は正しい、 遅くなるだけ)
- #328 の header の `fetch_max` はコードを読んでの直しで、 並行ストレスでは元の形でも再現しなかった

## 0.27.2 — 2026-09-27

**ディスクの空きが少ない時に、 書き込みが Ok のまま消える穴を塞いだ patch** (#316 / #317)。
on-disk format は**不変**、 migration 不要。 **空きの少ない環境 (モバイル / 小さいボリューム) で使う
consumer は上げること**。 挙動変更が 3 つある (下の Changed)。

### Fixed — 空きが少ないと Tag 列の値が commit Ok のまま消える (#316)

64 MB の APFS RAM ディスクで 30 万行 insert すると、 commit は全部 Ok なのに **8,358 行の Tag 列が
None** で、 reopen しても戻らなかった (本体 disk の空きが数 GB 以下でも schema のテスト 24 本が同じ形で落ちた)。

- 辞書の索引 (疎なファイル、 slot が全体に散る) を伸ばす時、 見かけの長さ (最大 3.4 GB) と空きを比べて
  断っていた → 触るページの分だけ見る
- 空き不足で断られたのを 「vocabulary is full」 と報告していた → `FaultKind::DiskSpace` に分ける
- engine の `tie_*_to_by_id` は拒否を返さず、 schema の `commit()` は常に Ok だった →
  `try_tie_to_by_id` / `try_tie_text_to_by_id` / `try_tie_ref_to_by_id` が `TieRejected` を返し、
  schema の `commit()` は `SchemaError::WriteRejected` を返す (新しい row なら書きかけを消す)
- 列の本体を伸ばせない時、 oplog に積んだ Tie だけが peer に届いていた → 伸ばせるかを oplog に積む前に確かめる
- **sync で受け取った Tie** を、 列を伸ばせない時に 「適用済み」 と数えて cursor を進めていた (受け手で
  黙って恒久的に消える) → `remote_tie_apply_result` が `RemoteApply::RejectedCapacity` を返し、 sync は
  cursor を止めて再配送させる。 `remote_tieleaf_apply` も同じ。 `set_cell_local` は列を伸ばせなかったら
  版数も記録しない

旧 30 万行中 8,358 行消失 → 新 200 万行で 0 行。

### Fixed — macOS / btrfs: 空きを超えた mmap の書き込みが flush Ok のまま消える (#317)

APFS は mmap の page を **書き出す時に**ブロックを確保するので、 書き出し前の page は `fstatvfs` の空きから
引かれない。 #167 の判定は伸ばすたびに 「まだ空いている」 と見えて通り、 macOS の msync は書き出しの失敗を
返さない。 64 MB の RAM ディスクに 200 万行入れると commit も flush も Ok のまま、 unmount 後に開くと列の
header すら無かった。

- まだ flush していない分をプロセス全体で数え、 伸ばす時に空きから引いて見る (断れるようにする)。 flush が
  成功したら引く。 一部の範囲だけの flush (header の先頭など) では引かない
- 空きが 1 GiB + まだ flush していない分 を切ったら、 flush で msync の後に fsync して失敗を `Err` にする
- Leaf の high_water は伸ばせた時だけ進める (旧: 進めてから諦め、 次の open が `leaf store corrupt` で panic)

**filesystem で切り替える**: 256 MB の loop image で実測すると、 書いた直後に空きが減らないのは APFS と
btrfs (btrfs は transaction の commit で反映、 空きを超えると SIGBUS)。 ext4 は書いた時点で減る (page fault
で予約) ので、 数えると二重に引く。 segment を map する時に `fstatfs` の `f_type` を見て、 ext4 / xfs / tmpfs
では数えない。 macOS と知らない filesystem は数える (断るのが早いだけで、 消えはしない側)。 256 MB の ext4 で
commit が拒否されるまでの行数: 数える 20,268 → 数えない 41,209 (2.03x)、 Leaf が多い形 372,520 → 740,441。

64 MB の APFS RAM ディスク (unmount → mount 後に別プロセスで verify): Tag が多い形は 1,954 行で
`WriteRejected(DiskSpace)`、 1,954 行とも残る。 Leaf が多い形は 91,980 行で Err、 全部残る (旧: 200 万行 Ok
のまま大半が消えた)。

### Fixed — create が途中で落ちると、 header が 0 の directory が残って抜けられない (#323)

create は segment を作ってから header (magic) を最後に書く。 その前に失敗すると (#320 の iOS の ENOMEM で
発生) header が全部 0 の directory が残り、 open は `not an EnchuDB file`、 create は `AlreadyExists`、
`probe` は `Damaged` を返して、 enchudb の API では抜けられなかった。

- create は header を書き終えるまでに失敗したら、 自分が作った directory を消す
- 既に残っている残骸 (0.26.0〜0.27.1 / kill で落ちた create): header が全部 0 で commit されたものが何も無い
  (tables sidecar / segments manifest / himo・ver の segment が無い) 形だけを残骸と見なし、 `probe` は
  `Incomplete`、 create は消して作り直す。 別プロセスが作成中 (writer lock を保持) なら触らない。 header
  だけが 0 になった中身のある DB は `Damaged` のまま
- enchudb-oplog: `filelock::try_lock_exclusive` (block しない試し取り)

### Changed

- **schema の `commit()` が書き込みの拒否を `Err(SchemaError::WriteRejected(..))` で返す** (ディスクの空き
  不足 / 辞書が一杯 / 時計が戻って LWW で負けた)。 これまでは Ok を返して値が消えていた。 新しい row なら
  書きかけを消す。 既存 row の upsert は拒否された列より前が書かれたまま残る (row 単位で atomic ではない)。
  `SchemaError` に variant が 1 つ増えた (網羅 match は腕を足す)
- **ディスクが満杯の間は checkpoint を進めない**: oplog の fsync か本体の書き出しに失敗したら、 周期 fsync /
  終了時 / open 時の復旧で checkpoint を据え置く (進めると oplog が畳まれ、 本体を復旧する record も消える)。
  Commit marker すら入らない状態 (`append_dead`) でも同じなので、 WAL が満杯のまま止まり、 空きが戻れば
  自力で回復する。 失敗は `FaultKind::DiskSpace`
- insert (Tag / Leaf / Number / BigInt の 5 列、 100 万行) が 3-6% 遅い (列ごとに commit 済みかを atomic で
  1-2 回読む)。 100 行ごとの `oplog_sync` は -5% (揺れの幅と同程度)

### 既知の残り

- fsync で失敗に気付いても、 その時点で書き出せなかった page は戻らない (checkpoint を進めないので oplog から
  replay できるが、 oplog 自体も同じディスク)。 防ぐ方 (数えて断る) が本体
- btrfs は flush の後も空きの表示に反映されるまで数秒かかるので、 その間は数えから外れる
- 新しい Tag の値ごとに辞書の索引の別ページ (16 KB) を食う (索引の置き方の footprint の問題)

## 0.27.1 — 2026-09-27

**iOS で新しい DB を作れなかった regression の patch** (#320)。 on-disk format は**不変**、
migration 不要、 公開 API の変更なし。 **iOS / tvOS / watchOS / visionOS の consumer は上げること**。

### Fixed — iOS 系で create が ENOMEM で失敗する (#320)

0.26.0 (request20 案 B) から、 unix では create 時に既定で 2^28 entity 分を予約していた
(`grow_entity_cap` で伸ばせる上限)。 予約は仮想領域だけだが **列ごとに 1〜4 GB** (Column 4 B /
版数 16 B) かかり、 列の数だけ積み重なる。 iOS はプロセスの仮想アドレス空間に上限がある
(extended-virtual-addressing の entitlement が無い場合) ので、 実機 (iPhone 17) で
`create_growable_with_capacity(path, 65_536)` が `Cannot allocate memory (os error 12)` になった。
macOS / Android では起きない。 0.26.0〜0.27.0 のすべてが該当する。

iOS / tvOS / watchOS / visionOS では、 Windows と同じく既定の予約を `max_entities` にした
(= `grow_entity_cap` で cap を伸ばせない。 伸ばしたい時は予約を明示する)。 v9 からの migrate の
既定も同じ扱い。 macOS で同じ形 (Tag 12 列 + Number 2 列 + sync) の DB を作った時の仮想領域:

| | 仮想領域の増分 |
|---|---|
| 既定 (2^28 予約) | +34,393 MB |
| 予約 = cap | +1,597 MB |

予約を明示したい時は、 schema からも既存の API で渡せる:

```rust
Database::create_growable_with(path, GrowableOptions {
    max_entities: 65_536,
    reserve_entities: Some(65_536),
    ..Default::default()
})?;
```

- 既に作った DB の予約は header に焼かれている (open 時もその値で予約する)。 macOS 等で作った DB を
  iOS に持ち込む構成では、 作る側で `reserve_entities` を明示すること
- 検証: 判定の unit test を iOS simulator (`aarch64-apple-ios-sim`) でも実行、 `cargo check
  --target aarch64-apple-ios` 通過。 simulator には端末の仮想アドレス空間の上限がかからないので、
  実機での解消は consumer 側で確認する

## 0.27.0 — 2026-09-27

**live query (クエリ購読) と 64 bit 列を入れた minor release。** `find()` を呼び直す代わりに
query を 1 回購読し、 結果集合の差分を `poll()` で受け取る。 条件・ref の道・OR / In・否定 /
EXISTS・集計と HAVING・上位 k 件・JOIN (ref / 値 / 範囲 / 3 table 以上)・再帰 (`WITH RECURSIVE`
の上下)・グラフの到達・`LAG` まで、 書き込み 1 回あたり µs 以下で差分を保つ。 あわせて値の
u32 上限を列単位で外す 64 bit 列 (schema `BigInt` / SQL `BIGINT`、 新しい SQL の表の
`INTEGER`) を足した。

**既存の DB はそのまま開ける** (v10 のまま、 旧 binary でも開ける)。 v11 になるのは 64 bit 列を
define した DB だけ。 **API は breaking** — live / 値の型が u64 に広がった (下の移行ガイド)。

対 DBSP (Feldera のエンジン、 `dbsp` 0.354 を in-process、 書き込み 1 回ごと、 出力の件数は全部一致、
bench は repo 外の比較用 harness):

| 機能 | enchu | DBSP |
|---|---|---|
| ref をたどる購読 (社員単位) | 0.6〜2.4 µs | 39〜43 µs |
| OR (購読 1 万本まで) | 1.2〜2.1 µs | 86〜165 µs |
| 集計 (live query の消費側・577 万法人、 都道府県別): 閉鎖 / 都道府県変更 | 0.8 / 0.96 µs | 85 / 3002 µs |
| 上位 k 件 (自分の値 / 会社の値で並べる) | 0.8 / 0.6 µs | 34〜100 / 84〜154 µs |
| 超大 batch (100 万件書いて 1 回 poll) | 0.21〜0.27 µs | 0.45〜0.50 µs |

メモリは全条件で enchu が 2〜4 倍少ない。 購読の無い DB の書き込みコストは不変 (`tie_to`
200k entity: 購読 0 本 = 0.26.14 と差なし / 別の列に購読 +2 ns / 同じ列に購読 +25 ns)。

### Breaking — 移行ガイド

- **`LivePred::{Eq, Range, In}` の値が u64** (u32 の変数は `.into()`)。 `LiveCounts::poll` 等の
  group も u64、 `Agg.sum` は u128 (+ field `Agg.summed` = 値のあった根の数)
- **engine の `get` / `get_by_id` が列の幅によらず `Option<u64>`** (`get64` / `get_by_id64` は
  吸収して削除)。 Ref を eid に戻す所は `make_eid(peer, v as u32)`。 Ravn の `path` / `extract` /
  `select`、 enchudb-rag の `meta_value` も u64
- **`translate_remote_vid` / `try_translate_remote_vid` / `remote_tie_apply` / `set_cell` 系の値が
  u64** (`remote_tie_apply` は `CellValue`)
- **enum に variant が増えた**: `ValueType::Number64` / `EntityValue::Num64` / `ColumnType::BigInt`
  (網羅 match は腕を足す)
- schema: `LiveCounts::poll_sums` / `all_sums` / `get_sum` の合計が i128、 `where_gt` /
  `where_range` 系は `Into<Value>` (u32 / i32 リテラルはそのまま通る)
- **SQL: 新しく作る表の整数型 (`INTEGER` / `INT` / `SMALLINT` / `TINYINT` / `BIGINT` / unsigned 系)
  は i64 の列になる** (SQLite と同じ 64 bit、 型名 `BIGINT` で保存、 値域 `i64::MIN..=i64::MAX - 1`)。
  旧版で作った表の `INTEGER` 列は u32 のまま開く (`SqlType::Integer` はそのためだけに残る)
- ⚠️ **64 bit 列を define した DB は FILE_VERSION 11** になり、 0.26 以前の binary では開けない。
  u32 に入らない値は oplog / wire の新しい op (`Tie64`) で運ぶので、 **64 bit 列を持つ table を
  sync する peer は全員 0.27 以上に揃えること**。 SQL で新しい表を作ると整数列が 64 bit なので
  v11 になる点に注意 (binary の更新を先に)

### Added — live query (#289 / #290 / #292 / #300 / #302〜#309 / #312 / #313)

```rust
let tokyo = users.where_eq("city", "Tokyo").subscribe()?;
let d = tokyo.poll();        // d.added / d.removed
```

- **条件**: 等値 / 範囲 / In / OR (#289, #290)、 ref の道 (`company.city`)、 否定 (`where_ne` /
  `where_not_in` / `where_null` / `where_not_null`)、 EXISTS / NOT EXISTS (`where_exists`、 #292)、
  値で結ぶ準結合 (`where_exists_eq`、 #300)、 件数 / 和の閾値 (`where_count_ge` / `where_sum_ge` /
  `subscribe_having*`、 #302 / #304)
- **集計**: `subscribe_counts` / `subscribe_sums` (GROUP BY + COUNT / SUM)、 上位 k 件
  (`order_by*(..).limit(k).subscribe()`)、 会社単位の購読 (`subscribe_grouped`)
- **JOIN**: 組を返す `join_ref` / `join_eq` (#303)、 組の上の集計 (#305)、 3 table 以上
  (`then_ref` / `then_eq`、 #306)、 範囲で結ぶ `join_range` (#312)、 engine の土台として鍵付きの購読
  `Engine::subscribe_keyed`
- **再帰**: 階層の配下 `under` / 上 `above` (#307 / #308)、 辺の table をたどる `reachable` (#309)
- **window**: `lag` / `lag_all` (#313、 `LEAD` は組を裏返す)
- **購読の束** `db.live_group()`: 束に入れた購読の差分だけをまとめて受け取る (同じ DB を使う
  他の部品の購読の差分は横取りしない)
- 状態はメモリ上だけ (reopen で購読し直し)、 通知は poll 型

### Added — 64 bit 列 (#296 / #297)

- engine `ValueType::Number64` (cell 8 B、 既存の列は u32 のまま)、 schema `BigInt` (i64、
  `v ^ 2^63` で順序を保つ)、 SQL `BIGINT`。 主キー (sync の束ねも) / group / 合計 (i128) /
  上位 k 件 / live の全機能が乗る。 `sum64` / `min64` / `max64`、 `sum_i128` / `min_i64` / `max_i64`
- 大きな値 (≥ 2^20) の索引を値の順の run の組 (`SparseRuns`) に: 1.7e9 台の値 100 万件で索引の
  RSS 145 → 34 MB、 書き換え 368-386 → 242-251 ns (u32 の列にも効く)
- 範囲検索を索引の範囲で引く (値を 1 つずつ引くループを撤去)
- packed 1 ファイル / relay の `GET /bootstrap` / wasm の `from_bytes` が 64 bit 列を運べる

### Added — enchudb-connect / enchudb-kafka (#291)

外から流れてくる行の変更を取り込み (`Ingest`、 `JsonRows` / `Debezium`)、 live 購読の差分を外へ
流す (`LiveExport`)。 Kafka (Redpanda 等の互換含む) はそのアダプタ (`KafkaSource` / `KafkaSink`)。
読んだ位置は DB の table に置くので再開できる。 64 bit 列への対応はまだ。

### Fixed

- **HLC の採番が並行時に同じ HLC を払い出していた** (#293 / #294)。 同期経路と async 経路が
  別の lock で wall と logical を別々の atomic に書いていた。 relay の `(peer, hlc)` 重複除去で
  record が落ちる / cursor で読み飛ばす / LWW の勝者が peer ごとに割れる可能性があった。
  `(wall, logical)` を 1 つの Mutex に
- **SQL: 列に入らない値の等値検索がエラーだった** (#298 / #299)。 `WHERE n = 4294967295` は
  0 件を返す (書き込みは今どおり弾く)。 64 bit 列の `i64::MAX` も同じ扱い
- **`join_ref` の購読が右の row の作り直し (eid の使い回し) を届けなかった** (#310 / #311)

### 性能

- batch で書いてから poll した時の印の整列を基数 sort に (#301): 所在地の書き換え 1000 人 ×
  batch 100 で 2.33 → 3.72 万 ops/s
- 再帰 / 到達 / 範囲 / LAG が自前の表を持たず、 鍵付きの購読の渡し済みの鍵から引く (#314)。
  到達 1 件ずつ 6.4 → 36.5 万 ops/s、 上向きの一本道 DEPTH 10 万 504 → 113 万 ops/s
  (p99 19 ms → 1.7 µs)、 深さ 10 万で最初の poll が返らなかったのを 0.8〜1.0 秒に

### 検証

- 各機能で 「poll の積分 == `find()` / 手でたどった結果」 の oracle test (各 800〜2000 step、
  途中で購読を張り替える)、 fix / 各機構を外して落ちる変異
- loom: `RUSTFLAGS="--cfg loom" cargo test -p enchudb-engine --test loom_live_subscribe --release`
  (登録と並行する書き込みの barrier) / `--test loom_live_dirty` (印の shard の順序)
- 実 consumer: SNS 型の負荷 harness (docs だけ読んだ naive consumer、 peer 分散 SNS) の 5 peer chaos で、 sync で
  届いた書き込みに対するフィード / いいね数 / 集計が `find()` と一致 (seed 8 通り)
- `cargo test --workspace --release`: 1263 passed / 0 failed (merge 後の master)

### 既知の残り

- 形の違う枝の OR での集計・上位 k 件は `Err`、 MIN / MAX の native 購読は無い (group ごとの
  `limit(1)` で代用)、 ROW_NUMBER / RANK は無い (上位 k 件で)
- `join_range` の `subscribe_counts` / `then_*` は未対応 (`BadValue`)
- enchudb-connect の BigInt / Number64 対応
- 下流 (live query の消費側アプリ / SNS 型の負荷 harness / 消費側の CLI) は API の型の変更への追従が要る

## 0.26.14 — 2026-09-18

**sync 配布の恒久停止 (brick) を根治した patch** (#268)。 on-disk format は**不変**、
migration 不要、 公開 API の削除・改名なし。 **sync tables を使う consumer は上げること** —
0.26.13 以前は Commit marker の append が 1 度失敗するだけで、 **配布が再起動まで
永久に止まる** 経路が残っている (実機で 26.4 時間の無音停止が発現)。

### Fixed — Commit を打てなかったのに checkpoint を進めていた (#268)

実機 (ファイル同期の消費側アプリ、 mac、 単一 writer) で bridge が 26.4 時間 0 を返し続け、 lsn が 859793 で
凍結した。 #269 で入れた検出器が捉えた形は `cursor=32 (ring 先頭) / head=256` で、 254 件の
警告すべてで cursor が 1 byte も動いていない。 その 224 byte は **Commit で閉じられていない
group** だった。

Commit の append は engine 内の 5 箇所すべてが `let _ = wal.append(Op::Commit)` で、
**失敗しても直後の `advance_checkpoint(head)` を無条件に実行**していた。 1 回でも失敗すると:

- group は閉じられないので **bridge は永久に 0** (`out` に載るのは Commit で閉じた record だけ)
- checkpoint がその group を越えるので **recovery からも見えない**
- `head == checkpoint` になり、 周期 fsync の `head > checkpoint` が false =
  **Commit を打ち直すこともしない**

三つ目が効いて **自力では二度と抜けられない**。 5 箇所を `append_commit_marker()` に一本化し、
戻り値で checkpoint 前進を決めるようにした。 据え置けば `head > checkpoint` が残るので次の
tick が Commit を打ち直す = 一過性の要因なら **再起動せず自力で復帰する**。 例外は死区間
(`append_dead` = Commit 1 個も入らない) で、 こちらは二度と閉じられないので従来どおり進めて
fold に任せる。

### Fixed — WAL 満杯時に writer thread が `yield_now` で spin し続けていた (#268)

WAL append が失敗したとき内部の `wal_append_count` を進め忘れていたため、 満杯の WAL では
`flush_writes()` の barrier (`wal_appended >= wal_pushed`) が永久に成立しなかった。
**sleep も mutex 待ちも panic も無いので thread dump には 「待っている」 とすら映らない** —
報告にあった 「30 本のスレッドの中に publish ループが居ない / 1 秒 sleep がどこにも無い /
panic 0 件 / mutex 待ち 0 件」 はこの形。 barrier の意味は 「queue に残っていない」 であって
失敗 record の再送ではないので、 失敗時も進めるのが正しい。

### Fixed — `append_dead()` / `free_bytes()` が handle ごとに違う答えを返していた (#268)

採番は `max(on-disk head, in-memory head)` なのに、 判定は in-memory head だけを見ていた。
別 fd が WAL を埋めた後の handle では **「append は必ず失敗するのに `append_dead()` は false」**
になり、 consumer の tripwire も **fold の死区間例外 (= 満杯 brick の唯一の出口)** も揃って
黙る。 採番と同じ基準に揃えた。

### Changed — `oplog_sync()` が Commit 失敗時に `Err` を返す

**挙動変更**。 これまでは Commit marker を打てなくても `Ok(())` を返しており、 それが
「`oplog_sync()` は成功したのに配布されない」 の正体だった。 打てなかった場合は直前に push
された record が commit されないまま = `_sync_ops` にも recovery にも出ないので、 `Err` を返す。

**例外: WAL 満杯 (`append_dead`) は従来どおり `Ok`。** Commit は payload 0 =
`REC_HEADER_SIZE` ちょうどなので 「容量起因の Commit 失敗」 と `append_dead()` は同値であり、
そこで `Err` を返すと **満杯という設計上の自己回復経路 (checkpoint 前進 → fold) に居るだけの
呼び出し側が Err を受ける**ことになる。 満杯を踏むだけで `oplog_sync()` が失敗する、
とはならない。

### Added — 停止の 「形」 を O(1) で切り分ける観測点 (#268、 #269 の続き)

| API | 何が分かるか |
|---|---|
| `bridge_last_scan_stop()` | 直近 scan がなぜ止まったか (`reached-head` / `bad-magic` / `bad-version` / `out-of-bounds` / `bad-crc` / `undecodable-op`) |
| `bridge_pending_records()` | 読めたが **Commit で閉じられていない** record 数 |
| `wal_commit_failures()` | Commit marker の append が失敗した回数 |
| `wal_dropped_records()` | append 失敗で sync 経路から落ちた record の **累計** |

前 2 つで空 scan の原因が 2 分される — `(pending = 0, bad-magic 等)` = **cursor 位置の record が
読めない** / `(pending > 0, reached-head)` = **record は在るが Commit が付いていない**。
停止警告もその形を名指しし、 `checkpoint` と未 commit 件数を本文に含めるようにした。 record
drop はこれまで warn-once の 1 行だけ (26 時間の停止でもログに 1 行) で、 報告者が grep で
見つけられなかったので累計を数える。

`OpLog::fail_next_commits(n)` (`#[doc(hidden)]`) も追加。 Commit だけを落とす test 用 fault
injection で、 通常 record の append には分岐も atomic load も増えない。

**検証**: 新規 5 本 + workspace 全体 1156 passed / 0 failed / 35 ignored
(181 テストバイナリ、 `--test-threads=1`)。 CI は test (stable) / miri / loom / clippy /
windows cross すべて green。

## 0.26.13 — 2026-09-15

**テストのみの patch** (#282)。 product code の変更は無く、 **consumer が上げる理由は無い**
(0.26.12 と生成物は同一)。 CI を赤くしていた flaky test を直しただけ。

### Fixed — bridge_counters の head 観測が consumer の fold と競争して割れていた (#282)

`engine::tests::bridge_counters_separate_a_quiet_bridge_from_a_stalled_one` の

```rust
assert!(eng.oplog_head() > enchudb_oplog::oplog::HEADER_SIZE as u64, "head が観測できない");
```

は **bridge が終わるまでの間しか成り立たない観測値**を一発で読んでいた。
`open_concurrent_with_oplog` の consumer thread が record を bridge すると
`OpLog::try_reset_if` が発火して head = checkpoint = HEADER_SIZE に畳むため、 consumer が
先に回ったマシンでは割れる (#281 の CI で実際に発生、 同一 SHA の rerun では緑 = flaky)。
append 自体は成功しており **product の failure ではない**。

同テストの他の assert と同じ **収束**形 (「head が進んでいる」 か 「畳まれた
(= bridge 済み = lsn が動いた)」 のどちらかに落ち着くまで待つ) にした。 どちらの終状態でも
「host から WAL の位置が読める」 という #268 の意図は満たす。 `checkpoint > 0` は fold されても
HEADER_SIZE に戻るだけで 0 にはならない (= fold と競争しない) ので一発読みのまま残した。

**検証**: 修正前に 100% 落ちた条件 (assert 直前に `sleep(300ms)` を入れて consumer に fold の
機会を与える) で通る。 単体 20 回連続で fail 0、 lib 全体 287 passed / 0 failed。

## 0.26.12 — 2026-09-15

**Android (bionic) で DB を一切開けなかったのを直した patch** (#280、 消費側アプリからの報告)。
on-disk format は**不変**、 migration 不要、 breaking なし、 公開 API の変更なし。
**Android 向けに配る consumer は上げること** (0.26.0〜0.26.11 は Android で使えない)。
他 platform (iOS / macOS / Linux / Windows) は影響なし。

### Fixed — Android で writer lock が取れず `Engine::open*` が全滅していた (#280)

`std::fs::File::lock` (Rust 1.89 安定化) は対応 target を **列挙**で持っており、
`target_os = "android"` はそこに無いため **`ErrorKind::Unsupported`** を返す
("lock() not supported")。 0.26.0 (v10) で writer lock が **writer open の必須経路**に
なったので、 Android では新規作成も既存 open も等しく失敗していた = 0.26.0 の regression。

```
uniffi.<app>_ffi.<App>Exception$Open: msg=open db: Io("lock() not supported")
```

bionic に flock(2) が無いわけではない (NDK の `sys/file.h` が API level の制約無しに
宣言している)。 std の列挙漏れなので、 `Unsupported` のときだけ libc の flock を直接
呼ぶ `filelock` (`enchudb-oplog`) を足し、 **open file description 単位 / blocking /
close で解放** という意味論を他 platform と揃えたまま塞いだ。

- **fcntl の record lock (`F_SETLKW`) は採らなかった**: 同じ file の別 fd を close した
  だけでそのプロセスの lock が全部消え、 同一プロセス内では常に成功する (= 排他に
  ならない)。 32bit target では `flock64` 構造体も要る。 呼び出し側 (engine の writer
  lock / WAL の append guard) は flock の意味論を前提に書かれている
- **WAL の append 経路も同じ穴だった**: `OpLog::flock_exclusive` は engine の writer lock
  とは別の call site で、 engine 側だけ直しても **Android は open は通って最初の書き込みで
  失敗する**。 unlock も同じ target で `Unsupported` を返すため、 放置すると一度取った
  lock が永久に解放されず別プロセスの append が無限に待つ。 両方 `filelock` 経由に統一した
- advisory lock を持たない file system (一部の FUSE / ネットワーク FS) では
  `LockOutcome::Unsupported` を返し、 **警告 1 回で排他なしに続行**する。 ここで失敗させると
  platform / FS ごと使えなくなるため。 同一プロセスの二重 open は従来どおり
  `WRITER_LOCK_REGISTRY` が止めるので、 1 app = 1 process の構成は安全側に倒れる

**検証**: 消費側アプリの Android 実機 (SM-F966Z / arm64-v8a) でストア作成 → ペアリング → sync
まで通過 (Mac 42 件 ↔ 端末 42 件で収束、 blob 転送も完了)。 回帰テスト
`fallback_lock_excludes_other_fd_and_releases` は **別 fd から取れないこと** と
**close / unlock で解放されること** の両方を固定しており、 no-op 実装にも fcntl 版にも
差し替えると落ちる。 `cargo check` は aarch64-linux-android / armv7-linux-androideabi /
x86_64-pc-windows-msvc で通過。

## 0.26.11 — 2026-09-14

**page size が違う機械の間で DB が可搬でなかったのを直した patch** (#276、 法令検索の消費側アプリからの報告)。
on-disk format は**不変**、 migration 不要、 breaking なし、 公開 API の変更なし。
**別 page size の機械へ DB を配る運用をするなら上げること** (Mac で焼いて Linux で配信する等)。
既存 DB はそのまま開ける。

### Fixed — 16 KiB page 機で焼いた DB が 4 KiB page 機で一切開けなかった (#276)

`SegmentMap` の `create` / `open` が **runtime の page size** で mmap の reservation を
切り上げていた。 page size は host ごとに違う (Apple Silicon 16 KiB / 大半の Linux 4 KiB /
一部 arm64 Linux 64 KiB)、 かつ `create` は `initial.max(ps)` で切り上げるので、
**16 KiB 機が作った segment は宣言 size が小さくてもファイルが 16 KiB** になる。 それを
4 KiB 機で開くと reservation が 4 KiB に丸まり、 「file の方が大きい」 と誤判定して
open が `InvalidData` で失敗していた。

```
segment /data/hourei.enchu/header.seg is 16384 bytes, larger than reservation 4096
```

`probe` は Ready を返す (形式は正常) ので、 権限 / ロックを疑う方向に誤誘導する
エラーだった。 実 DB (同じ消費側の統一ストア・55 segment) では宣言 size が 16 KiB 未満の
**7 本**が該当していた。

- reservation を runtime page ではなく host 非依存の定数 `RESERVE_ALIGN` (64 KiB) で
  切り上げるようにした。 reservation は address space の予約でしかないので多めに取る費用は無い
- `committed` の計算は runtime page のまま (実際の mmap / msync 単位なので正しい)
- 守りたい不変条件は **「mmap 予約が file を覆う」** であって 「file が宣言 size 以下」 では
  ない (後者は cap を伸ばした segment でも成り立たない)。 壊れた file を弾く検査は
  64 KiB の余裕を挟んだまま残る
- Windows 実装は元から allocation granularity (64 KiB) で切り上げており影響なし。
  結果として **unix と Windows の基準が同じ値に揃った**

**検証**: 実機 2 台で両方向を確認 — macOS arm64 (page 16384) で `create_full` した DB を
Linux arm64 (page 4096) へ rsync して `open_readonly` が成功、 修正を巻き戻すと上記の
エラーで失敗する。 逆方向 (Linux で作成 → macOS で open) も成功する (`committed` は常に
EOF を含む page までなので、 mmap が EOF を越えた page を含むことはない)。
回帰テスト `open_accepts_segment_created_by_larger_page_host` は修正を戻すと落ちる。

その消費側の 「Mac で焼いたストアを VPS (Linux) へ rsync して配信する」 運用は、 この bug の
ために成立していなかった。 iOS は Apple Silicon と同じ 16 KiB page なので offline pack は
偶然無事だったが、 64 KiB page の arm64 Linux が相手なら同じ形で壊れる。

## 0.26.10 — 2026-09-14

**bulk load が誰も引かない逆索引を育てるのをやめた perf patch** (#270、 法令検索の消費側アプリからの報告)。
on-disk format は**不変**、 migration 不要、 breaking なし、 公開 API の signature 変更なし。
**大量に tie を書く consumer は上げること** — 特に 「書くだけで `pull` しない」 フルリビルド系。
0.26.5 (#255) が **rw open** の eager build を畳んだのに対し、 これは **書き込み**に残っていた
分を畳む。

`himos_with_cylinder_built()` の値が変わるので、 これを見ている consumer は
「Changed」 節を読むこと。

### Performance — bulk load が誰も引かない cylinder を育てていた (#270)

`HimoStore` の値→eid 逆索引 (`LockFreeCylinder`) を **書き込みのたびに維持**していた。
bulk load は `pull` を一度も引かないので、 育てた index は**誰にも使われないまま drop で
捨てられる**。

根因は新規 himo の `cyl_built: AtomicBool::new(true)`。 「新規 column は空なので rebuild
不要」 という判断自体は正しいが、 このフラグが **「組み済みか」と「以後この索引を維持するか」
の二役**を兼ねているため、 空ストアへの bulk load が最初から維持モードに入っていた。
`false` で始めれば writer は cylinder を触らず、 読み手が最初に `pull` した時点で
`ensure_cylinder_built` が Column から組む — **結果は同じ**、 むしろ stale ゼロで組み上がる。

| 法令検索の消費側アプリのフルリビルド (9,549 法令 / 辺 1,496 万 / 版 53,668 / tie 約 7,200 万) | 0.26.9 | 0.26.10 |
|---|---:|---:|
| **peak memory footprint** | 2.489 GB | **1.264 GB** (−49%) |
| 峰の生存 heap | 2,073 MB | **598 MB** |
| 峰の生存ブロック | 33,192,239 | **4,629,909** (−2,856 万) |
| peak RSS | 6.56 GB | 5.80 GB |
| real | 404.9 s | **385.5 s** (−19 s) |

成果物は完全一致 (laws=9549 / nodes=988992 / 辺=14957318 / 判例=13949 / 版=53668、 etxt も
grams=227726 / postings=69274511 / docs=494496)。 consumer 側の整合性検査 (本文復元 /
施行日 / 版レール) も全数 0 件。 計測は macOS の peak memory footprint (anonymous+dirty)、
A/B は背中合わせで両 run とも Docker Desktop 停止 (同一バイナリでも 8GB VM の有無で 0.43 GB
振れるため)。

### Changed — 書き込みは cylinder を組まなくなった (観測可能)

読み取り結果は変わらない (組む前に書いた値も遅延構築が Column から拾う) が、 **index が
組まれるタイミングが「最初の write」から「最初の `pull`」に動く**。

- `Engine::himos_with_cylinder_built()` は **書き込みでは増えない**。 最初に引かれた列だけ
  1 本ずつ増える (0.26.5 では `tie` した時点で 1 になっていた)
- `Engine::himo_cyl_backing_bytes()` は未 build なら **組まずに 0** を返す
  (観測 API が観測対象を確保しないため)
- `Engine::compact_himo()` は未 build なら **組まずに返る**。 遅延構築は定義上 stale-free
  なので掃除する物が無い (従来は index を丸ごと確保してから 「stale ゼロ」 を確認していた)
- 初回 `pull` は Column 全走査を 1 回払う。 readonly open は #255 以来ずっとこの形なので、
  rw がそれに揃った

### Fixed — `restore` だけ gate が漏れていた

`HimoStore::restore` (oplog rollback 用) が `ensure_cylinder_built` を呼び続けていたため、
**rollback 1 回で index が組まれ、 以後の bulk load 全体が維持モードに戻る**穴があった。
`set` / `remove` / `restore` の 3 経路を `cyl_live()` 1 本に集約して塞いだ。

### 検証

肝は 「フラグ判定は `write_lock` を取った**後**」 という順序契約。 破ると
**silent lost row** になる (writer が false を読む → reader が write 前の Column を scan して
flag を立てる → writer は index に入れない → その eid が `pull` から永久に消える)。

- **型で強制**: `cyl_live` は guard を引数に取り、 返り値の lifetime を guard に縛る。
  lock の前に呼ぶと `E0716`、 guard を先に drop すると `E0505` で **compile error**
- **loom model** (`tests/loom_lazy_cylinder_build.rs`、 CI に step 追加): 全 interleaving を
  探索。 判定を lock の前に hoist すると 2 本とも落ちる (single = index `[]` に対し期待
  `[(0, 7)]`、 two = `[(0, 7)]` に対し期待 `[(0, 7), (1, 7)]` の非対称な取りこぼし)
- **既存の統合テストはこの窓を踏めない**ことを確認済み。 実コードに同じ hoist を入れても
  `issue95_lockfree_read` (5 run) / `issue95_stress` / `engine_model_proptest` /
  `issue119_retie_order_all_paths` / `issue255_rw_open_lazy_cylinder` が全 pass した
  = loom model が唯一の gate
- `restore` は workspace 内に caller が無い pub API なので unit test
  (`writers_never_build_the_cylinder`) で固定
- 生成コード比較 (`d50518f` → `8942408`): `remove` は命令数 298 で完全同一、 `set` は
  395 → 355 (−40) で acquire 側の同期命令は 1 個も増えていない

workspace (oplog / engine / schema / sql / sync) **736 tests green**、 loom 4 green。

## 0.26.9 — 2026-09-08

**build phase の tie に `*_by_id` を足し、 `himo_id` の doc の嘘を直した patch** (#264 / #265、
どちらも法令検索の消費側アプリからの報告)。 on-disk format は**不変**、 breaking なし、 公開 API は
**追加のみ**。 既存 consumer は上げなくても壊れない — build phase (`&mut self`) で tie する
consumer が API の対称性を必要とする場合だけ。

### Added — build phase (`&mut self`) の tie に `*_by_id` (#264)

`*_by_id` は `&self` 系 (`tie_to_by_id` / `tie_text_to_by_id` / `tie_ref_to_by_id`) にしか
生えておらず、 build phase の consumer は毎 tie `ensure_himo(name)` → `himo_id` の線形走査を
踏むしかなかった。 `&self` 系への移行は代替にならない — release で validate が消え
(`&self` の by_id 系は `debug_assert` のみ)、 `himo_is_in_engine_internal_table` を毎 tie
払うので節約分を払い直す。

- `Engine::tie_by_id` / `Engine::tie_text_by_id` / `Engine::tie_ref_by_id` を追加
- 既存の `tie` / `tie_text` / `tie_ref` はこれに委譲 (振る舞いは不変)

**性能理由では入れていない。** 報告者の実測 (himo 40 本 / 72M tie の 422 s フルリビルド) で
名前 lookup は合計 486 ms = **0.115 %**、 全 tie が末尾 himo と仮定した上界でも 0.41 %。
`position` は先頭一致で返るので、 **hot な himo を先に `define_himo` するだけでほぼ消える**。
入れた理由は API の対称性だけで、 doc にもそう書いた (性能目的と誤解されると、 `&self` 系へ
移行するのと同じ間違いを誘発するため)。

実装で 1 箇所だけ注意が要った: sentinel (`u32::MAX`) の拒否は **`ensure_himo` より前**で
なければならない。 素直に 「名前解決 → 委譲」 にすると、 **拒否された write で himo が
生えてしまう** (元の `tie` / `tie_ref` は sentinel check が `ensure_himo` の前にあった)。
名前版 / id 版で同じ判定を使うため `reject_sentinel` に共通化した。

### Docs — `himo_id` を HashMap lookup と書いていた (#265)

`tie_text_to_by_id` / `tie_async_by_id` の doc が 「per-call の HashMap lookup を避ける」 と
書いていたが、 実体は `himo_names.iter().position(..)` の線形走査。 **コスト見積りを誤らせる**
(線形なら定義順で変わる、 HashMap なら変わらない) ので `tie_to_by_id` の文言に揃えた。
併せて `himo_id` 本体の doc に帰結 (「コストは himo の定義順に依存する / 頻度の高い himo を
先に define すれば縮む / それでも足りなければ `*_by_id`」) を明記。

**検証**: `issue264_tie_by_id` 4 本 — 名前版との等価性 (Number / Tag / Leaf / Ref + re-tie の
旧 offset free 経路)、 sentinel 拒否の等価性と 「拒否で himo が生えない」 (fault の二重計上 /
欠落も見る)、 release でも効く `validate_ref_tie` / `validate_eid_for_himo`。 sentinel 判定を
`ensure_himo` の後ろに移すと狙った 1 本だけが落ちる。 workspace 全体 1144 tests green。

## 0.26.8 — 2026-09-07

**書き込みゼロの rw session が払っていた drop の定数コストを畳んだ perf patch** (#261、
コード索引の CLI からの報告)。 on-disk format は**不変**、 breaking なし、 公開 API は追加のみ
(`db_files::write_atomic_if_changed`)。 **1 コマンド 1 process で `Database` / `Engine` を
rw open する consumer は上げること** (コード索引の CLI の増分 update、 別の消費側 CLI の書き込み系)。
0.26.7 の 「残る定数」 として挙げていたものがこれ。

### Performance — 無変更でも Drop が sidecar を fsync 付きで書き直していた (#261)

schema 層の `Database` (rw) を **1 byte も書かずに drop** しても 15〜21 ms 払っていた
(engine 5〜10 / readonly 0.2)。 `impl Drop for Database` が無条件に `persist_schema()`
→ `.schema` fsync + `Engine::flush()` を呼び、 さらに `Engine::drop` が
`try_persist_tables` + `sync_and_mark_clean` を**もう一度**やる。 schema にも engine にも
「open 以降に何か変えたか」 の情報が無く、 読んで閉じただけの session が sidecar の
fsync (APFS ~6〜8 ms) を毎回払っていた。 #259 (0.26.7) で rw open が 0.8 ms になった後は、
これが残る最大の定数だった。

各層に dirty flag を足す代わりに、 **書く直前に現行 file と読み比べて同一なら skip** する
(`db_files::write_atomic_if_changed`)。 flag より安全側:

- 立て忘れによる silent な永続化漏れが原理的に起きない (#117 の失敗モード)
- 別 process が sidecar を書き換えていた場合も検出できる
- 「変えて戻した」 も正しく skip になる
- 比較の read は page cache 上で、 fsync より 3 桁安い

同時に、 tmp → fsync → rename の同じ手順を engine (`atomic_write_sidecar`) と schema
(`persist_schema_to_sidecar`) の 2 crate に書いていたのを 1 本に寄せた。 副次的に `.schema`
も mode 継承が効くようになる。 `finish_*` 経由 (ManuallyDrop) は別経路なので影響なし。

| drop (実 DB の隔離コピー、 release、 median) | 0.26.7 | 0.26.8 |
|---|---:|---:|
| コード索引の CLI (136 entity / 96 himo / 16 table): `Database::open` (rw、 書き込みなし) | 18.2 ms | **1.1 ms** |
| 同: `Engine::open_standalone` | 11.2 ms | **0.5 ms** |
| 別の消費側 CLI (9282 entity / 117 himo / 19 table): `Database::open` (rw、 書き込みなし) | 20.7 ms | **1.6 ms** |
| 同: `Engine::open_standalone` | 7.0 ms | **1.1 ms** |
| 参考: `Database::open_readonly` (両者) | 0.3 ms | 0.2 ms |

書き込みゼロの rw open → drop で `schema` / `tables` の mtime が動かなくなった (= 書き直して
いない)。 目標だった 「readonly 並み (~1 ms)」 を満たす。

**検証**: gate 2 系統 — `db_files` の単体 (不在 / 同一 / 同長異内容 / 異長 / mode 継承) と
schema 層の統合 3 本 (書き込みゼロ session は sidecar 不変 / schema 変更は `schema` を書く /
行追加は `tables` を書く)。 最後の 1 本は、 next_local が進むのに skip すると #117 と同じ
silent 破壊になるため。 gate を無効化すると狙った 2 本だけが落ちる。 workspace 全体
1140 tests green。 `examples/schema_drop_bench.rs` を追加 (#255 の `rw_open_bench` と同格、
引数に DB path を渡せば既存 DB でも測れる)。

**残る定数 (別 issue 候補)**: rw drop の 1.1〜1.6 ms は `sync_and_mark_clean` (msync ×2 +
segment ごとの stat) が `Engine::flush()` と `Engine::drop` で 2 回走る分。 fsync が無いので
桁が違う。 潰すには engine 側に 「open 以降に書いたか」 の追跡が要り、 それは write path
全部に hook を刺す話 (= 刺し忘れが silent な永続化漏れ) なので、 別テーマとして分ける。

## 0.26.7 — 2026-09-04

**schema 層の rw open の定数コストを畳んだ perf patch** (#259、 コード索引の CLI からの報告)。 on-disk
format は**不変**、 breaking なし、 公開 API の変更なし。 **schema 層 (`enchudb-schema`) の
`Database::open` (rw) を 1 コマンド 1 process で使う consumer は上げること** (コード索引の CLI の
増分 update 経路 / 別の消費側 CLI の書き込みコマンド)。 #255 (0.26.5) で engine 側の writer open は
片付いていたが、 schema 層に relation 数に比例する定数が残っていた。

### Performance — `define_ref_in` が idempotent な再登録でも `tables` sidecar を fsync していた (#259)

`Database::open` → `load_schema` は sidecar から復元した各 relation を `define_ref_in` で
engine に再登録する。 fk entry が既に登録済みでも末尾で無条件に `try_persist_tables()`
(tmp → `sync_all` → rename) を呼んでいたため、 **relation 1 本につき fsync 1 回 (APFS ~6 ms)
が rw open の定数コスト**になっていた。 書き込みゼロでも open 中に `tables` の mtime が動く
ことで裏取り。 `define_table` / `define_himo_in` は既存なら persist 前に return するので、
open 中に fsync を起こしていたのはここだけ。

- persist を **entry を新規に push した時だけ**に (3 行)。 新規 himo なら (hid, target) は
  `fk_refs` に無いので必ず push → persist される。 既存 entry は disk と一致済み
- `defer_tables_persist` を open 経路で立てる案は、 open 後の user の `define_*` の即時
  persist という既存の振る舞いを変えるので採らなかった

| コード索引の CLI の DB (3952 entity / 48 himo / relation 8 本) | 0.26.6 | 0.26.7 |
|---|---:|---:|
| `Database::open` (rw) | 42〜44 ms | **0.7〜1.0 ms** |
| `Engine::open_standalone` (参考) | 0.7〜2 ms | 同 |
| 同 CLI、 tokio corpus: `update` (無変更) | 91 ms | **53 ms** |
| 同 CLI、 tokio corpus: 編集直後の query (rw open + 増分) | 123 ms | **80 ms** |

**検証**: gate 3 本 — engine 層 (再登録で `tables` の mtime 不変 / 新規 relation は persist され
reopen 後も残る) と schema 層 (relation 8 本の DB を rw open しても open 時点で `tables` 不変)。
fix を外すと狙った 2 本だけが落ちる。

**残る定数 (別 issue 候補)**: Drop 側の `persist_schema` が無変更でも `.schema` + `tables` +
`eidmap` + `vocabmap` を fsync 付きで書き直していて ~15〜20 ms。 dirty tracking で消せる見込み。

## 0.26.6 — 2026-09-04

**0.26.4 の #246 ガードが消費側 CLI の v8 DB を全件誤拒否していた regression の patch** (#257)。
on-disk format は**不変**、 breaking なし、 公開 API の変更なし。 **0.26.4 / 0.26.5 で
v8 / v9 → v10 の migrate を行う consumer は上げること** (この CLI の DB は `max_himos 4096` なので
全件この形)。 移行済みの DB には影響しない。

### Fixed — `migrate_v9_to_v10` が max_himos 4096 の v8 DB (himo 117 / max_values 全 0) を「壊れている」と誤判定する (#257)

0.26.4 は 「legacy header の himo 表の使用域が固定 4096 を越えていれば entities region を
壊している」 と決め打ちして拒否した。 しかし同 CLI の実 file (max_entities 524288 / max_himos
4096 / himo 117) では、 越えた max_values 表 (packed 4352..4820) は **bitset の eid 1920〜5663
の live bit に 0 を書いただけ**で、 そこに live entity が無ければ実害が無い。 同じ file を
0.26.3 で migrate した結果は健全 (同 CLI: 移行後 3 日の実運用、 CLI の fsck で 0 bad / 0 mismatch /
0 dangling、 本番 hub も 7 scope 移行して無事故) だった。 gate の fixture も max_himos 2048
(マルチユーザーのサーバ構成の shape) だけで、 CLI の 4096 を検体に含めていなかった (#252 と同じ教訓)。

判定を **「越えた範囲の実バイトが何を壊したか」** に作り直した (`check_legacy_himo_table_overlap`、
`migrate_v9_to_v10` / `unpack_to_dir` / `from_bytes` の legacy 経路で共通):

- 越えた範囲を entities region の layout (`[ENT1 header 16 B][bitset][free stack]`) で分類
- ENT1 header (next_eid / live_count) に掛かる → 拒否 (旧 engine でも開けない形)
- 越えた範囲に非 0 byte がある (= max_values や型を宣言していた) → bit / entry が信用できない
  ので拒否
- bitset に掛かる (全 0) → その eid 範囲で **bit=0 なのに非 0 の cell が残っている himo** が
  あれば live bit を消された entity がいる → 拒否。 無ければ通す (delete は全 cell を消して
  から eid を free するので、 正しく死んだ entity の cell は 0)
- free stack に掛かる (全 0) → `count` 未満の entry を潰していれば free 済み eid が失われ
  id 0 が再払い出しされる → 拒否。 count 以降 (未使用) なら通す
- 通した file の結果は 0.26.3 と同一 (判定は読むだけで、 展開は触っていない)
- 拒否 message の案内を 「旧 binary で export」 (v10 を書けないので行き先が無い) から
  「source data から新 binary で作り直す / 数字を添えて issue」 に

**検証**:
- max_himos 4096 の実 file 2 本 (2 つの repo の v8 backup の clonefile 隔離コピー) の migrate が
  通り、 entity 数が ENT1 header の live_count と一致 (118 / 9239)
- gate 5 本: max_himos 4096 の shape (bitset に 0、 entity 無し) が通る / 同 shape で潰された bit の範囲に live
  entity がいた file は拒否 / free stack に掛かる shape (max_entities 1024) の通過と拒否 /
  max_values を宣言していた file は拒否。 既存の 449 本 test は 「ENT1 header に掛かる」 として
  拒否のまま。 cell 検査と free stack 検査を外すと拒否 test が落ちることを確認
- `from_bytes` の legacy 経路で、 header 外に出た max_values entry を index out of range で
  panic していたのも 0 として読むように

**既知の残ギャップ**: 潰された bit の範囲に 「値を 1 つも持たない live entity」 がいた場合は
検出できない (cell が全 0 なので死んだ entity と区別が付かない)。 その entity は移行後に
死んだ扱いになる (旧 engine でも flush のたびに同じことが起きていた)。

## 0.26.5 — 2026-09-04

**writer open の定数コストを畳んだ perf patch** (#255)。 on-disk format は**不変**、 migration
不要、 breaking なし。 公開 API は観測用の `Engine::himos_with_cylinder_built()` が増えるだけ。
**rw open する consumer は上げること** — 特に 1 コマンド 1 process の CLI (書き込み系
コマンド) は毎回払っていた。 readonly 側は 0.26.1 で片付いており、 これが writer open に残って
いた最後の定数。

### Performance — writer open が全 leaf himo の cylinder を eager build していた (#255)

`Engine::open` (rw) は load 末尾で LeafStore の free-list を再構成する (free-list は非永続、
#88)。 その live offset を `HimoStore::unique_values()` で集めていたため、 **leaf を持つ全 himo
の in-memory index (cylinder) を open で組み、 drop でそれを free していた**。 0.26.1
(request23 D2) で lazy にした HimoStore の効果が、 writer open ではこの 1 箇所で全部無効化
されていた。 readonly open は同ブロックを通らないので速く、 `ENCHU_OPEN_PROFILE` も
`HimoStore::load` の Δt しか出さないので計測の外だった。 消費側の CLI の 「1 行書くだけで
~350 ms、 うち ~250 ms が open + drop」 という stack sample 付きの報告で発覚。

- `HimoStore::for_each_set_value` (raw cell の走査。 `ensure_cylinder_built` と同じ走査を
  cylinder insert 抜きで行うので集合は同一) に替えた。 index は最初に触る列だけ組む
- drop 側は build していない cylinder は free する物が無いので自然に縮む
- 観測用 `Engine::himos_with_cylinder_built()` (open 直後は 0、 書いた列だけ増える。 `get` の
  点読みは column 直読みなので組まない) と `HimoStore::cylinder_built()` を追加

| `examples/rw_open_bench.rs` (release、 median) | 0.26.4 | 0.26.5 |
|---|---:|---:|
| 消費側 CLI の実 DB clone (9250 entity / 117 himo、 leaf 13 本) rw open | 158.7 ms | **4.1 ms** |
| 同 rw drop | 92.7 ms | **11.4 ms** |
| 同 open 直後に built な cylinder | 13 本 | **0 本** |
| 合成 DB (leaf 59 本、 全 9211 entity に値) rw open | 2058 ms | **32 ms** |
| 同 rw drop | 1609 ms | **11.8 ms** |
| 参考: `open_readonly` (両 DB) | 0.5〜0.7 ms | 同 |

**残差**: rw open 3〜4 ms = leaf 列の segment open + raw 走査 + free-list の walk、 drop ~10 ms =
commit / persist / manifest (報告の内訳どおり)。 合成 DB の 32 ms は 59 列 × 9211 cell の走査と
17 MB の leaf 領域 walk で、 free-list を lazy 化 (最初の leaf 確保時に再構成) すればさらに
削れるが、 実 DB shape では効かないので今回は入れていない。

**検証**: gate `tests/issue255_rw_open_lazy_cylinder.rs` 2 本 — rw open 直後に built な himo が
0 本 (書いた列だけ 1 本ずつ増える) / reopen 後の free-list が同値 (live slot を配り直さず、
空いた slot は再利用され footprint が伸びない)。 走査の `-1` を落とした版では後者が落ちる
ことを確認。 engine 全 test 481 本 / sync 85 本 green。

## 0.26.4 — 2026-09-04

**consumer が次の普通の操作で踏む地雷 3 件をまとめた patch** (#245 / #246 / #242)。 on-disk
format は**不変**、 migration 不要、 breaking なし。 公開 API は `Transport` に provided method
が 1 つ増えるだけ (既存 impl は無改修で動く)。

### Fixed — Windows build が 0.23.0〜0.25.1 で壊れていた (#245)

#167 (0.23.0) が growable backing に足した 3 メソッドが非 unix stub に無く、 `--target
x86_64-pc-windows-msvc` の `cargo check` が 5 版連続で落ちていた。 CI が unix のみで検出できず。
**code 自体は 0.26.0 (v10 segment 化) で stub ごと置き換わって直っている** — 0.26.x を
Windows で build する consumer (ファイル同期の消費側アプリの Win 機) は 0.23.0 から上げれば通る。

- 再発防止: CI に `check (windows cross)` job を追加。 ubuntu runner 上の cross `cargo check`
  (link しないので target の std だけで通る) で core 5 crate (oplog / engine / schema / sql /
  sync) を毎 push gate する

### Fixed — 旧 1 ファイル layout で himo 表が entities region に食い込む DB を migrate が黙って通していた (#246)

v8 / v9 の header は 4096 固定で entities region が 4096 から始まるのに、 himo 表 (型 1 B ×
max_himos の後ろに max_values 4 B × max_himos) は **max_himos > 約 960 で 4096 を越える**。 旧
engine は define / flush のたびに**定義済み hid まで**を書いていたので、 表の使用域が 4096 を
越えた時点 (max_himos 2048 なら **449 本目の himo から**) で entities bitset / free list が himo
メタデータで上書きされる = 存在しない entity が live に見える / free stack 破壊で既存 eid の
再払い出し (data loss)。

- v10 (0.26.0〜) の header は可変長 (`header_size_for`) なので **新規 DB では起きない**。
  `max_himos > u16::MAX` の sanity check も 0.26.0 で入っている
- 本 patch: **legacy (v8 / v9) の packed file を読む経路** (`migrate_v9_to_v10` /
  `unpack_to_dir` / `from_bytes`) で、 himo 表の使用域 (`himo_maxv_base(max_himos) +
  himo_count × 4`) が 4096 を越えていれば `InvalidData` で拒否する。 message は `#246` と
  「entity 情報は既に壊れている、 旧 binary で export すること」 を明記。 **黙って壊れた v10 を
  作らない**ための止血で、 復旧はしない (bitset の元の値は失われている)
- 使用域が収まる DB (マルチユーザーのサーバ構成の shape = max_himos 2048 / himo 117 本) は今まで通り通る。
  gate は 448 本 (ちょうど 4096) が通り 449 本が拒否される境界 test

**既知の残ギャップ**: 越境済み DB の救済手段は enchudb には無い。 himo_count が境界を越えて
いても、 上書きされた bit が偶然 0 のままなら実害は無かった可能性があるが、 判定できないので
一律拒否している。

### Fixed — `Transport::pull_as_multi` の default 実装が cursor を運ばず、 直 pull 構成で `_sync_ops` の reclaim が止まる (#242)

`Syncer::pull_once` は 0.23.1 (#216) から**常に** `pull_as_multi` を呼ぶが、 その default 実装は
`pull_as(to, from, Hlc::ZERO)` = **cursor を transport に渡さない**。 request の cursor を到達証明
として ack に写す transport (ファイル同期の消費側アプリの HTTP gateway) では ack が前進せず、 `sync_watermark()`
が 0 のまま `_sync_ops` が reclaim されない → #149 (0.22.0) が潰した backpressure が再発する。
0.23.1 の release note は #216 を relay 構成の話として書いており、 直 pull 構成の transport
実装者が「override しないと運用が壊れる」と読み取れなかった。

- **`Transport::pull_as_multi_link_author(to, from, since)` を追加** (provided method)。 `since` の
  vector を link author (`from`) の entry 1 本に畳んで scalar `pull_as` に渡す。 relay / gossip を
  使わない直 pull 構成 (各 peer の `_sync_ops` に自分が author した record しか無い =
  `gossip_remote_apply()` が false、 既定) では、 `pull_as_multi` の override をこの 1 行にする
  だけで cursor が届く。 relay 混在 stream では他 author の cursor を捨てるので使わないこと
  (per-author filter を実装する)
- default 実装は据え置き (正しさ優先の全量 fetch) だが、 **初回に stderr へ 1 回だけ警告**する
  (`[enchudb] warning: Transport::pull_as_multi is not overridden — …`)。 rustdoc も 「override
  すれば効率が上がる」 から 「override しないと ack が前進しない」 に書き換えた
- gate: helper が link author の cursor を `pull_as` に渡すこと / entry が無ければ ZERO /
  default 実装が ZERO を渡すこと (症状の固定) の 3 本

**既知の残ギャップ**: default 実装が cursor を落とす構造そのものは変えていない (scalar
`pull_as` には cursor を 1 本しか渡せず、 relay 混在 stream で link author の cursor を渡すと
他 author の record を落とす)。 直 pull 構成の transport は helper を、 relay 構成は
per-author filter を、 それぞれ明示的に選ぶ必要がある。

## 0.26.3 — 2026-09-03

**v9 → v10 migrate が「作ってから一度も開いていない DB」を拒否していた bug の patch** (#252)。
on-disk format は**不変**、 migration 不要、 breaking なし、 公開 API の変更なし。 **これから
v10 移行を行う consumer (消費側 CLI の `migrate --v10` 等) は上げること**。 既に全 DB を v10 へ移行済みの
consumer には影響しない (`unpack_to_dir` / `migrate_v9_to_v10` 以外は 0.26.2 と同一)。

### Fixed — `migrate_v9_to_v10` が `layout.total_size` より短い v8 / v9 file を `packed file truncated` で拒否する (#252)

v8 / v9 の engine は open 時に file を `layout.total_size` まで zero 拡張する。 そのため
**作ってから一度も開いていない DB** は尾部 region (v8 なら layout 末尾の `leaf.data` 512 MiB)
が未確保のまま = 旧 binary では正常に開けるのに、 0.26.0〜0.26.2 の `unpack_to_dir` は
`total < layout.total_size` を即 Err にしていたので v10 へ移行できなかった。 消費側 CLI の手元
12 project 中 5 件がこれで停止 (mtime が per-project 化の瞬間のまま、 それ以降一度も open
されていない DB だけ)。 「`status` は migrate しろと言い、 `migrate` は truncated で止まる」
往復になるので、 consumer 側からは抜けられない。

- legacy (v8 / v9) の packed file は **EOF 以降を穴 (全 0) として扱う** = 旧 engine の open と
  同じ見え方。 必須は Header / Entities (必ず中身を読む region) が EOF 内にあることだけ。
  各 region の読み取りは file 長で clamp し、 不足分は `set_len` の zero 拡張に任せる
- v10 packed (`pack_dir` 産、 常に `total_size` 長) は**今まで通り** `total < total_size` を Err
  (relay bootstrap の転送途中の切り詰め検出はそのまま)
- error message は `packed file truncated: N bytes (required M, layout.total_size = T)` に
  (`required` = Entities 末尾)

**検証**:
- gate 3 本 (engine lib): 短い v8 fixture の migrate がフルサイズと意味的同一 (共通 prefix
  一致 + 長い方の尾部は全 0) で、 open 後の内容も一致 / Entities を跨ぐ本物の truncation は
  Err のまま、 dst dir も残さない / v10 packed の短縮は Err のまま。 修正を外すと消費側 CLI と
  同じ error で落ちることを確認
- 実 DB: 同 CLI が踏んだ project の v8 backup (10,446,254,152 bytes) を隔離コピーし、 片方を
  失敗時と同じ 9,910,435,840 bytes に切り詰めて両方 migrate → **132 file 全て byte 一致**
  (entities 278 / himos 117 / tables 19)
- engine crate 全 test (464 本) green

**既知の残ギャップ**:
- 「短い file」 と 「本物の truncation」 は Entities より後ろでは区別できない (旧 engine も
  区別していない)。 himo column の途中で切れた file は、 旧 engine と同じくその先を 0 として
  読む
- 回避策 (`os.truncate(path, layout.total_size)` で sparse に伸ばしてから migrate、 または
  旧 binary で 1 回 open してから migrate) で移行済みの DB は本 fix と同じ結果になるので、
  やり直し不要

## 0.26.2 — 2026-09-01

**docs only**。 コードの振る舞いは 0.26.1 から**一切変わっていない** (変更は CHANGELOG /
rustdoc / bench example のみ)。 **既に 0.26.1 を使っている consumer が急いで上げる理由は無い** —
次に版を動かすときで足りる。 この tag を切るのは、 **これから v10 を採用する consumer が pin
した版の doc を読んで事故らないようにする**ため。

0.26.0 / 0.26.1 を実際に採用した consumer (コード索引の CLI / 別の消費側 CLI) から上がった落とし穴を、
移行注意と rustdoc に反映した。 **どれも 1119 本 green のこちら側からは出せず、 消費側の
指摘か、 その検証から出ている。**

### Docs — `is_dir()` で db を取り違える (0.26.0 の移行注意に追記)

v9 まで db は 1 ファイルだったので `Path::is_dir()` で 「directory = db ではない」 と振り分け
られた。 **v10 の db は directory** なので db 自身がそちら側に落ちる。 実例: コード索引の CLI の
`update [repo] [db]` がこれを踏み、 **指定した db は更新されないまま、 db directory を索引した
別 index が `~/.cache` に生えた** (build は通り exit 0、 stderr も無音)。 判別には
[`Engine::probe`] を使うこと。 正しい式と、 `probe(p) != DbState::Missing` が**全 directory を
db 判定にしてしまう**理由も併記した。

### Docs — `DbState::Incomplete` の rustdoc がデータ損失を誘導していた

`Incomplete` の doc は 「create が途中で落ちた」 だけを説明し 「**commit されたデータは無いので
作り直してよい**」 と書いていた。 しかし `header.seg` を持たない directory は**すべて**
`Incomplete` に来るので、 **db と無関係な普通の directory** (ユーザーの source repo など) も
同じ variant になる。 素直に読んだ consumer が `remove_db()` を呼ぶと**実 directory を消しうる**。

- 「作り直してよい」 → 「**db として作成してよい。 既存 directory を消してよいという意味では
  ない**」 に修正
- 判別の定石 `matches!(probe(p), Ready | Damaged(_) | SingleFileLegacy)` を `probe` の doc に明記
- **振る舞いは変えていない。** 消費側が `probe(repo_root) == Incomplete` を前提にテストを固定
  しており、 `DbState` は `#[non_exhaustive]` ではないので variant 追加は breaking。 型で分ける
  なら 0.27

### Docs — 0.26.1 の遅延 open が実際に何を変えたか (コスト model / fd)

0.26.1 の節に追記:

- **~20 µs/himo、 触った時に払う。** D2 は file 数ぶんのコストを消したのではなく 「全 himo ぶんを
  open で」 から 「触った himo ぶんを初回タッチで」 に移した。 **行数には比例しない**
  (`col()` は `OnceLock`)。 **全列を触ると eager より数 % 悪い**
- **fd も触った本数ぶん保持する** (v9 は 0 本)。 **`open_readonly` でも保持する** — engine は
  readonly でも segment を RW map で開くため。 上限は process 全体で `min(soft/2, 8192)`、
  **超えても `EMFILE` にはならない** (劣化するのは書き込み側)
- **移行直後の初回コマンドは page-in を払う** (実測 57 ms、 2 発目以降 5〜6 ms)

### Added — `examples/open_split_bench.rs`

`open_cost_bench` は 「開く → 小さな query 1 本 → 閉じる」 を 1 つの数字で出すので、 上記の
コスト移動が見えなかった。 触る himo 数と行数の 2 軸で振る bench を足した。 **列名はループ外で
事前生成する** — 中で `format!` すると String 割り当てが読みの数字に乗り、 1 列あたり十数 ns の
計測が 3 倍に化ける (実際に一度誤った数字を consumer に渡した)。

### 検証

- workspace green、 CI 4 job (test stable / miri / loom / clippy) 全 pass
- engine の変更は **doc comment のみ**。 `cargo clippy -p enchudb-engine --lib --tests` で
  変更行域を指す警告ゼロ、 doc lint ゼロ

### 既知の残ギャップ

- **fd 保持を `readonly` から切り離せていない。** `SegmentMap` の `readonly` は
  **prot (`PROT_READ`) / 伸長 API / fd 保持**の 3 つを兼務していて、 engine は
  `SegmentSet::open(.., false)` をハードコードしている (readonly engine も RW map で開き、
  「書かない」 は engine 側の契約)。 `readonly` を通すと mapping が `PROT_READ` になり、
  seqlock の gen 等で SIGSEGV する。 直すなら `retain_fd` を別引数に切り出す必要があり、
  **振る舞いの変更**なので docs-only の本 release には入れていない
- **1 process で多数の DB を開く形 (hub) の RSS/open が未測定。** 遅延 himo で下がっている
  見込みだが未確認

## 0.26.1 — 2026-09-01

**v10 の open 代 (file 数に比例する定数) を畳んだ patch** (`[[request23]]`)。 on-disk format は
**不変**、 migration 不要、 breaking なし、 公開 API の変更なし。 **0.26.0 を採用した
consumer は上げること** — 特に **1 コマンド 1 process** の CLI と
**1 process で複数 DB を開く**経路 (コード索引の CLI の `across`、 hub の scope 群) に効く。

v10 は 1 region = 1 file なので、 DB を開くコストが **file 数に比例する定数** (~25 µs/file) に
なった。 中身とは無関係で空の DB でも同じだけ払う。 request21 の設計時に既知としていた
コストだが、 **償却先の無い consumer がそれを毎回・db 数だけ払う**という効き方を
過小評価していた (コード索引の CLI の実測で open が v9 比 8.7x)。

| entity 200 / max_values 1000 (macOS M2 Max) | 0.26.0 | 0.26.1 |
|---|---:|---:|
| open 1 db (himo 16 / 30 file) | 0.975 ms | **0.517 ms** |
| open 1 db (himo 48 / 62 file) | 2.124 ms | **0.873 ms** |
| open 1 db (himo 200 / 214 file) | 7.556 ms | **1.436 ms** |
| open 1 db (himo 96 / 110 file = 消費側 CLI の形) | 3.434 ms | **0.916 ms** |
| 20 db を 1 process で逐次 open (himo 200) | 207.2 ms | **28.6 ms** |

**消費側 (コード索引の CLI、 250 rust file を index した実 DB、 48 himo) の実測**:

| | v9 (0.25.1) | 0.26.0 | 0.26.1 |
|---|---:|---:|---:|
| `open_readonly` (median of 21) | 218 µs | 1853 µs | **567 µs** |
| `across` 20 db 逐次 | 66.5 ms | 115.0 ms | **88.6 ms** |
| `across` 20 db 並列 | 21.8 ms | 41.7 ms | **27.9 ms** |
| `index` (35/48 himo に書く) | 426 ms | 434 ms | **426 ms** |
| query 6 種 | — | +1.5〜1.8 ms | **+0.4〜0.9 ms** (`text` / `edges` は v9 同等) |

v9 との残差 **~349 µs は現行 format の下限** — manifest 検証の stat (155 µs) と固定 segment
14 本の open。 segment open の内訳は **`open(2)` が 77% / fstat 2% / anon mmap 9% /
file mmap 12%** なので、 mmap を 1 回に畳んでも上限 9%、 `openat` 化は -6.5% しかない
(どちらも計測して不採用)。 **「開かずに済ませる」 以外に手が無い**というのが D2 を
採った理由で、 ここから先は file 数そのものを減らす format 変更 (0.27 の設計判断)。

### Performance — 触らない himo の segment は open しない (request23 D2)

コード索引の CLI の実測では **1 コマンドが触る himo は 48 本中 2〜13 本** (全走査するコマンドはゼロ)。
それでも 0.26.0 は open 時に全 himo の column を組んでいた。 **column を最初に触ったときに
組み立てる**ようにして、 触らない himo は `open(2)` すら払わないようにした。

- `SegmentSet` の himo / ver を遅延 slot に。 open は **mmap せず存在確認だけ**
- `HimoStore.col` を `OnceLock` + 遅延 source に (`Backing::Segments` は `Arc<SegmentSet>` へ)
- **安全性は 0.26.0 と同じ**: 欠けた segment / 前回 flush より短い segment は今までどおり
  **open で落ちる**。 manifest は触らなかった himo も載せ続けるので、 次回 open の検証材料も
  失わない。 gate は `tests/v10_lazy_himo_open.rs`
- **効かない条件が 2 つある**: `.crc` を焼いた DB (`seal_integrity`) は open 時に全 region を
  照合するので全部開く (封緘の契約どおり)。 sync 有効 DB の `ver` 列は
  `cell_versions_are_empty` が全列を読むので eager のまま

### Performance — cylinder の事前確保を 64 bucket で打ち切る

`define_himo` の `max_values` は 「初期 bucket サイズのヒント」 だが、 `LockFreeCylinder::new`
が **その数だけ bucket を事前確保**していたので、 open が `max_values` に比例していた。
64 で打ち切る (超えた分は従来どおり insert 時に倍化) ようにした。

| himo 117 の DB を open | 0.26.0 | 0.26.1 |
|---|---:|---:|
| `max_values` 20,000 で宣言 | 103.7 ms | **5.9 ms** |

**ただしこの数字はベンチ側で `max_values` を大きく設定して作ったもので、 現行 consumer
(コード索引の CLI / 別の消費側 CLI / SNS 型の負荷 harness) は全員 `max_values = 0` なので体感は変わらない。**
「cardinality を宣言する利用者が出た時の保険」 として入れている。 成長経路自体は
`lockfree_cylinder::tests::dense_grows_while_readers_read` で gate (CI の miri 対象)。

### ⚠️ `[patch]` は version が変わると黙って無視される

`[patch.crates-io]` / path override で enchudb を差し替えている構成は、 **enchudb 側の
version が 0.26.0 → 0.26.1 に動いた時点で patch が効かなくなる** (cargo は
「patch の version が要求と合わない」 と判断して黙って元の依存に戻す)。 build は通り、
テストも通り、 **古い enchudb のまま動く**ので気づけない。 version を上げた側で必ず:

```
cargo update -p enchudb        # または Cargo.lock を消して解決し直す
```

`Cargo.toml` の `enchudb = { path = "..." }` (patch ではなく直接 path) を使っている構成
(SNS 型の負荷 harness など) は影響を受けない。

### コスト model — 「触った himo の本数 × ~20 µs」

**D2 は file 数ぶんのコストを消したのではなく、 「全 himo ぶんを open で」 から 「触った himo
ぶんを初回タッチで」 に移した。** open だけを見ると劇的に見えるが、 consumer が実際に払う額は
**触る列の本数**で決まる。 3 段を分離した実測 (himo 117 / entity 9211 / min of 35、 µs):

| 触る himo (1 行) | open | 最初の読み | drop | 計 |
|---:|---:|---:|---:|---:|
| 1 | 451.3 | 18.7 | 50.5 | **520.5** |
| 12 (消費側 CLI の形) | 447.6 | 225.4 | 108.2 | 781.2 |
| 30 | 447.6 | 566.9 | 182.2 | 1196.8 |
| 117 (全部) | 459.4 | 2266.7 | 673.9 | **3400.0** |
| 参考: 0.26.0 (eager、 1 行) | 2655.4 | 0.0 | 584.4 | **3239.8** |

- **~20 µs/himo** で、 これは file 1 本の open 定数そのもの。 drop も開いた本数に比例する
- **行数には比例しない。** `col()` は `OnceLock` なので **Engine 1 つにつき himo 1 本 1 回**。
  12 列で行を 1 → 1000 に振っても読みは 225 → 500 µs 程度 (= 固定ぶん + 行あたり 0.2 µs 前後)。
  **一覧系ほど 1 行あたりに薄まる**
- **全列を触ると eager より数 % 悪い** (117 本全部で 3400 µs vs eager 3240 µs)。 D2 は無条件の
  改善ではなく 「**一部しか触らない形**」 への最適化。 コード索引の CLI は 48 中 2〜13 本、 別の消費側 CLI は
  117 中 12 本
- 行あたり 0.2 µs 前後 (12 列) = **1 列 十数 ns** は `get(eid, "名前")` の**文字列解決込み**。
  hot loop なら `himo_id(name)` で 1 回引いて **`get_by_id(eid, hid)`** を回すと落ちる

**同じ理由で fd も触った本数ぶん保持する** (v9 は mmap 後に close していたので 0 本)。 実測で
**固定 11 本 + 触った himo 1 本につき 1 本** — 12 列を触る形なら 1 DB あたり 23 本。 **1 process で
多数の DB を開いたままにする consumer (hub の scope pool 等) は積む**ので:

- ⚠️ **`open_readonly` でも保持する。** engine は readonly でも segment を **RW map** で開く
  (「書かない」 は engine 側の契約) ので、 `SegmentMap` の reader 用 fd-close path は engine の
  open からは通らない。 **readonly の DB を pool に貯める consumer も予算を消費する**
- 保持数は **process 全体で `min(soft limit / 2, 8192)` が上限** (`raise_fd_limit()` で soft を
  hard まで上げた後の値)。 **上限に達しても `EMFILE` にはならない** — 予算を使い切った後の
  segment は fd を持たずに動く (mapping は fd 無しで有効なので**読みは無影響**、 grow だけ
  都度 open のぶん遅くなる)。 実測: 予算 512 で 60 DB を開いても retained は 512 で頭打ち、
  read は正常
  - したがって **多数の DB を開き続ける consumer で劣化として出るのは書き込み側**。 docker 既定
    (soft 1024 → 予算 512) なら 23 fd/db で **~22 DB 分**が予算内。 それ以上開くなら
    `LimitNOFILE` を上げる (予算は 8192 で頭打ち)
- 現在の保持数は `enchudb_engine::segment_map::retained_fds()` で見られる。 予算を明示したい
  なら `set_fd_budget(n)`
- gate は `tests/v10_fd_budget.rs` (子 process の `RLIMIT_NOFILE` を絞って himo 200 本を通す)

消費側の実例: CLI の `read_project()` は 12 列を触る → 予測 0.24 ms に対し実測 0.279 ms。
計測は `examples/open_split_bench.rs` (open / 読み / drop を分離)。

### 検証

- workspace **173 suite / 1119 passed / 0 failed** (macOS M2 Max、 逐次単独実行)
- gate は `tests/v10_lazy_himo_open.rs` の 3 本。 **反証済み** — 遅延を戻す / 存在確認を
  外す / manifest を `all()` 由来に戻す、 のそれぞれで落ちることを確認している
- 消費側 2 つで実測: **コード索引の CLI** (実 DB) は open 1853 → 567 µs で **query に退化なし**、
  **別の消費側 CLI** は 「効かない条件」 2 つ (`.crc` / sync tables) のどちらにも該当せず全効果が出る側

## 0.26.0 — 2026-08-30

**on-disk format v10: DB は 1 ファイルから directory + region ごとの segment file 群に
(breaking、 request21 / #173 の根治)。** 単一 file の固定 layout では 「見かけ 26 GB / sync で
95 GB」 「entity cap も table の枠も create 時に固定」 が構造的に消せなかった。 v10 は region
ごとに独立して伸びる file にし、 触った page だけ commit する。 実測 (macOS / APFS):

| | 0.25 (1 ファイル) | 0.26 (directory) |
|---|---|---|
| 空 DB (既定 capacity) apparent | 26,482 MB | **6.3 MB** |
| 同 `enable_sync_tables` 後 | 95,469 MB | **6.6 MB** |
| 実 DB (消費側のサーバ、 v8、 654 entity / 117 himo) physical | 130 MB (apparent 10 GB) | **4.8 MB** (migrate 5 秒) |
| `create_growable` 100K ent 直後 (#172) | 1,229 MB | 数 MB |

### Breaking

- **`Engine::create* / open*` の path は directory になる。** 中身は `header.seg` /
  `entities.seg` / `himo/NNNN.seg` / `ver/NNNN.seg` … (`README` の File layout)。 既存 API の
  signature は不変、 path の意味だけ変わる
- **v8 / v9 の 1 ファイル DB は開けない** (`InvalidData`: "is a single-file (v9 or older)
  EnchuDB database … migrate it first")。 **移行は片道ではない**: open は writer lock を取る
  前に弾くので **src file を 1 byte も触らず**、 隣に sidecar も lock も作らない。
  `migrate_v9_to_v10` も src を読むだけで別 path に作る (= 失敗したらやり直せる、 旧 binary で
  そのまま開き直せる)。 v8 → v9 のような 「writer open で in-place に stamp」 は **無い**。
  `tests/v10_legacy_open_is_read_only.rs` で hash / len / mtime / 隣接 file を gate。
  - ⚠️ **逆向き (v9 以前の binary で v10 の DB を開く) は生の OS エラーになる**:
    `Is a directory (os error 21)`。 版の不一致だと分からないので、 **binary の更新を DB の
    移行より先に**行うこと。 特に 「PATH 上の旧 binary を subprocess で呼ぶ」 構成 (消費側のサーバが
    CLI を呼ぶ形) は、 移行済みの DB に旧 binary が当たって止まる。 offline で 1 回:
  ```rust
  enchudb::Engine::migrate_v9_to_v10("old.db", "new.db")?;  // new.db は directory、 old.db は不変
  ```
  data の載っている範囲だけ写す (sparse を保つ)。 旧 sidecar (`old.db.tables` / `.oplog` /
  `.eidmap` / `.vocabmap` / `.schema` / `.crc`) は directory の中へ。 v7 以前は非対応
  - ⚠️ **移行直後の初回コマンドは page-in を払う。** segment が page cache に無いので、
    実測で **1 発目だけ 57 ms** (2 発目以降は 5〜6 ms) というケースが出ている。 cold の
    1 サンプルを掴むと 10x の regression に見えるので、 移行後の計測は 2 発目以降で取ること
  - 移行の前後で **`seal_integrity()` を通しておくことを勧める** (`.crc` を焼く)。 v10 は
    「まだ書いていない segment」 も 0 byte なので、 **既定の open は segment の切り詰めを
    検出できない**が、 封緘した DB は 0 byte / 部分 truncate / bit 反転を open 時の
    `region CRC mismatch` で全部弾く (`tests/v10_segment_damage_matrix.rs`)。 退避する旧 DB と
    移行先の両方を封緘しておけば、 「ロールバック用に残した DB が実は壊れていた」 を後から
    検出できる。 全 region 走査なので秒オーダー、 常時オンにはしない前提の opt-in
- **sidecar は directory の中** (`{db}/tables` / `oplog` / `eidmap` / `vocabmap` / `crc` /
  `lock` / `schema` / `segments`)。 `{db}.tables` のような隣置きは無い。 path 生成は
  `enchudb_engine::db_files` に集約 (schema / transport もこれを使う)
  - ⚠️ **呼び出し側が DB root 直下に独自の file を置いていないか確認すること。** 上の 7 つと
    名前が当たると壊れる (`lock` / `segments` は特に踏みやすい)。 実例: ある消費側は CLI 直列化用の
    flock を `<db_dir>/lock` に置いており、
    engine root を `<db_dir>` に素直化すると enchudb の `lock` と同じ file を掴んで即死する
    (`<db_dir>/enchu.db` のような入れ子を維持していれば衝突しない)
  - ⚠️ **逆向きも踏む: 「directory なら db ではない」 と判別している呼び出し側が壊れる。**
    v9 まで db は 1 ファイルだったので `Path::is_dir()` で 「directory = 別のもの」 と振り分け
    られたが、 **v10 の db は directory** なので db 自身がそちら側に落ちる。 実例: コード索引の CLI の
    `update [repo] [db]` は位置引数を `is_dir()` で repo / db に振り分けており、 **指定した db が
    更新されないまま、 db directory を索引した別 index が `~/.cache` に生えた** (build は通り
    exit 0、 stderr も無音。 統合テストだけが捕まえ、 誤った index が 12 本溜まっていた)。
    判別には **`Engine::probe()` を使うこと** — mmap も lock も取らず stat だけで
    `Missing` / `Ready` / `Incomplete` / `Damaged` / `SingleFileLegacy` を返す:
  ```rust
  // 「この path は enchudb の db か」。 Incomplete を含めてはいけない (下記)
  matches!(Engine::probe(p), DbState::Ready | DbState::Damaged(_) | DbState::SingleFileLegacy)
  ```
    **`Incomplete` は 「db でない普通の directory」 も返す** (`header.seg` が無い directory は
    すべてここに来る) ので、 `probe(p) != DbState::Missing` と書くと **今度は全 directory が
    db 判定になる**。 `Missing` は 「path が存在しない」 だけの意味
- `Engine::table_eid_range(name)` は **hull** (先頭 lo 〜 最後の hi) を返す。 auto-grow した
  table (下記) は間に他 table の eid を挟むので、 **scan は `table_eid_extents(name)`** で
- **`define_table(name, size_hint)` の `size_hint` は硬い上限ではなくなった。** table が先頭
  range を使い切ると空き eid 空間から extent を自動で足す (下記)。 「N 件で `entity_in` が
  Err になる」 前提の test / 運用 (例: 消費側 CLI の `huge_scale_lifts_module_cap`、 enchudb 自身の
  `entity_in_returns_err_when_table_eid_range_exhausted`) は entity cap ごと尽きる shape に直す
  - ⚠️ **`size_hint` を上限として読んでいる箇所が壊れる。** 実測された壊れ方: 監視ゲージの
    分母に table の cap を使っていると、 **分子が分母を超えて 100% に張り付き、 まだ余裕が
    あるのにゲージが意味を失う** (消費側サーバの `/admin/capacity` は `shard_cap("versions")` を
    分母にしていて、 5,000 件が cap 2,000 の table に入った)。 上限として使えるのは
    `reserve_entities()` (= 予約の天井) だけで、 それ以外は consumer 側で論理上限を別に持つこと
- `Engine::migrate_file_v5_to_v6` / `_with_leaf` を撤去 (出力が 1 ファイルで v10 では開けない)。
  `migrate_bytes_v5_to_v6` と `MigrationStats` は残置
- Windows: segment は sparse file を reservation 長で作る (`FSCTL_SET_SPARSE`)。 apparent は
  reservation 分出る (physical は触った分)。 runtime 検証は未 (compile check のみ)

### Added — 壊れた DB を黙って開かない (request22)

- **`segments` sidecar (segment manifest)**: 「前回 flush 時点で各 segment が何 byte だったか」 を
  記録し、 **open のたびに stat だけで検証**する。 v10 は 「まだ書いていない segment」 も 0 byte
  なので、 これが無いと **切り詰められた segment と未使用の segment を区別できない** (`himo/0000.seg`
  を 0 byte にしても open が通り、 その himo が静かに空になっていた)。 segment file は伸びるだけ
  (`set_len` は grow と page 揃えにしか使わない) なので、 記録は下限として常に有効
  - 検出の costs は stat 十数回。 `.crc` (`seal_integrity`) の全域走査とは別物で **常時オン**。
    中身の書き換え (bit 反転) は依然 `.crc` の担当
  - 書くのは flush の締めだけ、 かつ **長さが前回と変わっていなければ書かない** (sync 経路は
    `body_msync` を毎回通る。 open 時に読んだ内容をキャッシュに載せるので、 何も書かずに
    閉じた session は manifest を書き直さない)。 migrate / unpack は書いた実長から作り、
    `snapshot_export` は複製元の manifest を写す
  - **fsync しない**。 durability の記録ではなく 「前回 flush 時点の長さ」 のヒントで、
    失われても検証を飛ばすだけ (segment は伸びるだけなので、 古い manifest も下限として有効)。
    末尾に `end <行数>` を置き、 **書きかけ / 壊れた manifest は 「無い」 扱い**にする
    (健全な DB を `Damaged` と誤判定する方が害が大きい)。 fsync していた初版は APFS の
    fsync 1 回 ~8 ms が open / drop / snapshot の全部に乗って **open 2 倍・snapshot 8 倍**だった
  - コスト (lifecycle bench、 A/B): 空 DB の open + drop **7.3〜8.1 → 7.7〜9.2 ms**、
    `snapshot_export` **1.6〜2.7 → 2.5〜3.0 ms**、 順次 write は変化なし (31〜33 M tie/s)
  - manifest が無い DB (手で組んだもの等) は検証を飛ばす
- **`Engine::probe(path) -> DbState`** と **`Engine::exists(path) -> bool`**: open せずに path の
  素性を言う。 `Missing` / `Ready` / `Incomplete` (create が途中で落ちた directory) /
  `Damaged(理由)` / `SingleFileLegacy` (v8・v9 の 1 ファイル)。 v10 は DB が directory なので
  consumer の `if path.exists() { open } else { create }` が半端な directory を既存 DB と誤認する
  — その入口を sidecar 名に結合させずに塞ぐ (消費側からの要望)
  - 見るのは 3 段: header が読めるか → **header が指す segment が全部あるか** (mmap しない) →
    manifest との長さ照合。 `create` は最後に manifest を書くので 「manifest が無い =
    create が完了していない」 と言い切れ、 **segment 欠損が `Damaged` (後から消された) か
    `Incomplete` (create 途中) か**を区別できる
  - **`Ready` は 「開いてよい」 であって 「健全性が保証された」 ではない。** 見るのは header・
    segment の実在・manifest との長さ照合だけで、 **中身は読まない**。 bit 反転 / 部分上書きの
    検出は `seal_integrity()` で焼く `.crc` の役目 (層が違う)
  - **`Incomplete` と `Damaged` は運用上の意味が違う**: 前者は 「まだ DB になっていない」
    (commit されたデータは無い → 作り直してよい)、 後者は 「**あったデータが欠けている**」
    (→ **消さない**。 backup からの復旧に回す)。 混同すると 「壊れた DB を作りかけと誤認して
    消す」 が起きるので型で分けてある。 その方針上、 **segment は揃っていて manifest だけ
    無い DB は `Ready`** (開けるし中身もある。 切り詰めの検出だけが効かない)
  - **lock を取らず file も作らない** (stat と header の read だけ)。 writer が lock を握った
    ままでも probe できる (readonly reader と同じ扱い) — `tests/v10_probe_db_state.rs` で gate

### Added — 小物

- `enchudb::db_files::remove_db(path)` / `disk_usage(path) -> DiskUsage { apparent, physical }`:
  DB が directory になったので、 「前回の残骸を消す」 「サイズを測る」 を 1 行で。 legacy
  (単一 file + `{path}.oplog` 等) も同じ関数で扱える。 examples / bin (30 本) は全部これに置換
- `enchudb::segment_map::grow_stats() -> (回数, ns)`: segment commit 伸長の診断用 counter
- `examples/v10_lifecycle_bench.rs` (上記「性能」参照)

### Added — entity cap と table の枠が伸びる (request20 案 B)

- **`Engine::grow_entity_cap(&self, new_cap) -> io::Result<u32>`**: entity の上限を
  `reserve_entities()` まで伸ばす。 header を書いて flush するので reopen 後も残る。 縮めない
- reservation は create 時に決まる: unix は `max(max_entities, 2^28)` (仮想空間だけ)、 Windows は
  `max_entities` (= 伸ばせない。 `GrowableOptions::reserve_entities` で明示)。 migrate した DB は
  既定の reservation を得る
  - `max_entities()` は **table の auto-grow では動かない** (pool 内の空き eid から extent を
    取るだけ)。 動くのは `grow_entity_cap` を明示的に呼んだ時だけ。 呼ぶ設計にするなら、
    `cap → capacity profile` の逆写像で profile を復元している処理は誤判定しうる
- **table は `entity_in` の枯渇時に空き eid 空間から extent を自動で切り足す。** 従来の
  `exhausted` は cap まで尽きたときだけ (message に `grow_entity_cap` を添える)。
  `Engine::grow_table(name, extra)` で明示も可。 sidecar `tables` に `EXT1` block が増える
  (末尾 optional、 `PKS1` と同方式)
- `Engine::table_eid_extents(name)`、 `Engine::reserve_entities()`
- `Engine::pack_dir(dir, file)` / `Engine::unpack_to_dir(file, dir)`: directory ⇄ packed 1 ファイル
  (= 旧 v9 の 1 ファイル layout と byte 互換、 bootstrap 配布 / 転送 / `from_bytes` 用)
- `enchudb_engine::copy_db_dir` (開ける複製: segment + sidecar、 lock と `*.tmp` 除く) /
  `copy_db_segments` (本体のみ)。 `snapshot_export` の target も directory
- `enchudb_engine::db_files` (sidecar 名と path helper)

### Fixed

- **sidecar の mode が書き換えのたびに umask へ戻っていた。** `tables` / `eidmap` / `vocabmap` は
  tmp write → rename で置き換わるので、 呼び出し側が `chmod 600` していても **rename で新しい
  inode (0644) に化けていた**。 置き換え前の mode を tmp に写してから rename するようにした
  (v9 以前からの挙動。 消費側が「開くたびに 0600 を掛け直しているのに、 最後に書かれた sidecar
  だけ 0644」という形で実測して判明。 新規作成時は従来どおり umask 依存)
- **壊れた entity 領域で panic していた** (`bad entity set magic`)。 `EntitySet::load` が
  `io::Result` を返すようになり、 `InvalidData` の Err になる (`corrupt_header_open` と同じ方針)。
  v10 は `entities.seg` だけが欠ける / 短い状態が外から作れる (部分 copy、 rsync 中断)
- **#243**: `enable_sync_tables()` は版数列 (`ver/*.seg`) と tombstone 列 (`tomb.seg`) を
  **その場で** 作る (独立 file なので mmap を張り替えずに足せる)。 「column は次の open から」
  の窓が消えた。 `Syncer::new` の hydrate 条件は crash 回収 / packed backing 用に残置
- **#246**: header は `max_himos` に応じた可変長 (`header_size_for`)。 `max_himos > 960` で
  himo 表が 4096 byte を溢れて panic していた。 v8 / v9 の固定 4096 header は parse 側で切替
- **#172**: growable の lazy commit が region 単位になり、 末尾 region に触っても手前が実体化しない
- **#245**: Windows build (0.23.0 から壊れていた growable stub) を修正
- APFS は write のたびに 16 MB 未満の gap を実体化する。 `pack_dir` / `unpack_to_dir` /
  migrate は全 write 後に `F_PUNCHHOLE` で穴を戻す (無いと実 DB の migrate が 344 MB になった)
- HTTP bootstrap: server は directory を `pack_dir` して配り、 client は `unpack_to_dir` で展開、
  sidecar (`eidmap` / `tables` / `vocabmap`) は directory の中へ。 EnchuDB image でない file を運ぶ
  用途は従来どおり (sidecar を取りに行かない)

### 検証

> **取得時点に注意。** 下の消費側の数字 (消費側 CLI / ファイル同期の消費側アプリ / コード索引の CLI / 実 data の CLI 出力照合)
> と Linux 全走は、 **segment manifest と `Engine::probe` を入れる前**の branch HEAD で取った
> ものです。 その後 open / create / flush / `snapshot_export` / migrate に手が入っているので、
> **release tag `v0.26.0` そのものを消費側で確かめたのは workspace 全走と SNS 型の負荷 harness だけ**です。
> pin を動かす前に、 各 consumer で tag に対して回し直すこと。

- workspace 全走: Phase 2 時点 166 suites / 1097 passed / 0 failed、 性能修正 (fd 保持 /
  grow 方針 / dir clone) 後 **166 suites / 1105 passed / 0 failed** (examples 30 本の build 込み)
- 新規 test: `v10_dir_tests` (sidecar 配置 / copy / snapshot / migrate v8・v9・v7 拒否 /
  grow_entity_cap / free stack / table auto-grow / EXT1 永続 / 実 DB fixture)、
  `v10_cross_process_readonly` (別 process が readonly open、 後から足した himo も見える)、
  `segment_map` (予約 / commit / refresh / ENOSPC)、
  `v10_segment_damage_matrix` (全 segment × 削除 / 0 byte / half truncate × seal 有無 = 60 ケースを
  子 process で開く。 **どのケースも 「黙って壊れる」 が無いこと** — 欠損 / 切り詰めは manifest が、
  中身の書き換えは `.crc` が弾く)、 `v10_probe_db_state` (`probe` の 5 状態)、
  `v10_crash_consistency` (書き込み中の SIGKILL × 6 round で、 再 open と flush 済みデータの残存)、
  `v10_legacy_open_is_read_only` (v9 DB を open しても hash / mtime / 隣接 file が不変)、
  `v10_fd_budget` (`RLIMIT_NOFILE` を 64 / 128 / 512 に絞った子 process で himo 200 本の DB を
  作り、 全値を読み直す)、 `sidecar_mode_preserved`
- 実 DB: 消費側サーバの v8 `enchu.db` (clonefile した隔離 copy) を migrate → `open_readonly` で
  654 entity / 117 himo / 19 table を確認
- **消費側 (tag 固定 v0.25.1 の app を `--config patch` で branch に差し替え、 repo の隔離 copy で)**:
  消費側 CLI (schema 層経由の create / open / insert / query、 5 crate) **617 passed / 1 failed** —
  失敗は上記 `size_hint` 前提の 1 件のみ。 ファイル同期の消費側アプリ (sync / relay / bootstrap 経路、 44 test file) **184 passed / 0 failed**
- コード索引の CLI (v0.25.1 pin): 素の状態で 30 passed / 4 failed。 落ちた 4 本は全部 CLI 側の
  1 ファイル前提 (`remove_file` で作り直し / dir の実消費 / cache prune / `is_dir` で dir と db を
  振り分け) で、 5 箇所直すと **34 / 34**。 patch は enchudb の `notes/requests/` 配下
- **実 data の end-to-end**: 消費側 CLI の DB (v8、 25,061 entity / 258 himo / 40 table。 2026-08-08 に
  per-project 化する前の旧 shared DB) と
  消費側サーバの project store (654 entity) を clonefile で隔離 → `enchu --migrate-v10` (13 秒 / 6 秒、
  10 GB apparent → 82 MB / 4.8 MB) → **v10 で build した CLI** の project / fsck / module list /
  tree / snap list / structure log / target list が、 **同 CLI の release 版 (0.28.0) × 元の v8 copy と
  出力が byte 一致** (fsck の dangling snap pin ×10 も元から)
- **SNS 型の負荷 harness** (peer 分散 SNS 兼 sync 破壊試験機、 `../enchudb` path 依存): **22 passed / 0 failed**
  (Phase 0〜3、 24-peer Zipf chaos 42 s、 real wire、 findings、 workload)。 harness 側は
  source 変更なしで compile も通る。 **release tag `v0.26.0` に対して再走して同じ 22/0**
  (= segment manifest / `probe` を入れた後の状態で通っている唯一の消費側検証)
- **Linux (OrbStack、 Ubuntu 26.04 arm64、 root=btrfs / /tmp=tmpfs)**: workspace 全走
  **1104 passed / 0 failed** (macOS と同数)。 実 DB fixture の migrate は tmpfs 4.4 MB / btrfs
  4.8 MB (seek で飛ばした範囲がそのまま穴、 `punch_holes` は no-op)、 別 process readonly test も pass
- Windows は `--target x86_64-pc-windows-msvc` の compile check のみ

### 性能 — 0.25.1 との before / after (macOS 15 / Apple M2 Max / APFS、 `--release`)

v10 で **最初に測った時点 (`b6d1c74`) は新しい page を踏む write が -25%** だった。 criterion
(`benches/core`) の tie は同一 cell 連打なので拾えず、 `examples/v10_lifecycle_bench.rs`
(create → define_himo ×200 → 順次 200k 行 × 3 tie → reopen → snapshot) でだけ出た。

原因は `SegmentMap::grow_to` が commit を伸ばすたびに segment file を open / close していたこと。
**macOS は dirty な mmap page を持つ file を write fd で close するとその場で書き戻す** (python
実測: open だけ 0.6 µs、 ftruncate + mmap + 1 page write 後の close 49 µs、 engine では ~100 µs)。
順次 write 中に同じ page を何度もディスクへ書き直していた (grow 41 回で 5.5 ms → fd 保持で 0.5 ms)。

直したもの (全部 `segment_map`):

- **writer は segment の fd を持ち続ける** (reader は従来どおり都度 open、 fd を増やさない)。
  保持は予算制: 初回に soft `RLIMIT_NOFILE` を hard (unlimited なら 10240) まで上げ、 その
  **半分**まで保持、 超えた segment は都度 open (遅いが動く)。 `ulimit -Hn 64` でも himo 200 本の
  DB を作れることを確認 (予算無しの初版は `define_himo` が EMFILE で panic した)。 それでも
  EMFILE なら `raise_fd_limit` して 1 回 retry。 `segment_map::retained_fds()` で保持数を見られる
- `mark_dirty` は page 単位に丸めて持つ (順次 write で cell ごとに `fetch_max` を踏まない)
- commit の伸長は幾何級数 (×2、 最低 +64 KB、 1 回 16 MB まで)。 旧 「1 MB 超は +1 MB 線形」 は
  64 MB column で 60 回 grow していた。 伸びるのは apparent だけ
- `remap_to` は伸びた分 [cur, end) だけ貼る (全域を貼り直すと触った page が再 fault)
- `snapshot_export` / `copy_db_dir` は APFS の `clonefile(2)` で **directory ごと 1 syscall** で
  clone してから不要 entry (lock / sidecar) を消す。 file 単位 clone は 1 本 ~100 µs で、
  himo 200 本の DB が 23 ms かかっていた (他 OS / 非 APFS / 別 volume は従来の file 単位)

| lifecycle (1M cap、 himo 200、 200k 行 × 3 tie) | 0.25.1 | v10 `b6d1c74` | v10 修正後 |
|---|---:|---:|---:|
| `create_growable` 既定 capacity | 0.4 ms / **apparent 24,743 MB** / physical 0.1 MB | 1.1 ms / 0.2 MB / 0.1 MB | 1.1 ms / **0.2 MB** / 0.1 MB |
| 空 DB の open | 8.1 ms | 7.5 ms | 6.4〜7.7 ms |
| `define_himo` ×200 | 1.9 ms | 12.5 ms | 12.3 ms (segment file 作成 ~60 µs/本) |
| 順次 write 200k × 3 tie | 16.9 ms (**35.5 M tie/s**) | 22.5 ms (26.0 M) | 18.8 ms (**32.0 M**) |
| flush | 15〜18 ms | 12〜19 ms | 12.5〜13 ms |
| 書いた後の apparent / physical | 2,969 MB / 5.6 MB | 7.1 MB / 7.0 MB | **7.1 MB / 7.0 MB** |
| reopen (clean) | 1.0 ms | 6.2 ms | 5.7 ms (file 200 本の open + mmap、 ~30 µs/本) |
| query (28,571 hits) | 1.7 ms | 1.65 ms | 1.7 ms |
| `snapshot_export` | 1.2〜3.3 ms | 23〜33 ms | **1.6〜1.9 ms** |

| `bench_compare` (1M entity、 3 回) | 0.25.1 | v10 `b6d1c74` | v10 修正後 |
|---|---:|---:|---:|
| bulk 1M 行 (4 tie/行、 tie_text 込み) | 150〜155 ms | 184〜187 ms | 173〜179 ms |
| 1 条件 / 2 条件 / 4 条件 query | 5.3〜5.9 / 51〜52 / 52〜58 µs | 5.6〜5.8 / 50〜52 / 52〜55 µs | 5.6〜5.8 / 52〜55 / 56〜59 µs |

criterion `benches/core` (`--baseline v0251`、 0.25.1 の tree を scratch に置いて `CRITERION_HOME` を共有):

| group | 0.25.1 | v10 修正後 | Δ |
|---|---:|---:|---:|
| tie/plain_value (同一 cell) | 37.7 ns | 38.0 ns | 0% |
| pull_raw/single_value | 88.2 ns | 89.7 ns | -3% (改善) |
| audit/all_1k_records | 16.6 ns | 15.9 ns | -2% |
| snapshot_export/small_db | 0.25 ms | 1.09 ms (修正前 2.4 ms) | +310% — file 数に比例、 backup 経路 |
| scale_open / scale_tables_open (himo 50 の open + query) | 6.6 ms | 8.0〜8.3 ms | +24% — file 数に比例 |
| churn_read/pull_untouched_value | 41.6 ns | 43.5 ns | +5% |
| tie_async/wal_signed_off | 86 ns | 100 ns | +14〜21% (CI 83〜105 ns、 noisy) |
| query/two_cond_and, scale*/query_within_table | 458 / 541 ns | 491 / 600 ns | +7〜9% — **binary layout 感度** (下記) |

query の +7% は **コード変更ではなく binary layout**: engine の全 source を `b6d1c74` に戻すと
+0.3%、 そこへ **未使用の helper (`db_files::remove_db` / `disk_usage`) を足すだけで +3.3%**、
更に本 fix (query 経路に触れない) を重ねると +7%。 0.25.1 自身を保存 baseline と比べる対照は
+0.4% で安定。 ±10% の「退行」 flag はこの bench では layout で出るので、 判断は
`bench_compare` (query 系は 3 世代とも同じ) と lifecycle で行う。

`examples/` のベンチ 15 本も 0.25.1 と v10 で同日に走らせた (表は `benches/README.md`):

- **同等 (±5%)**: `vs_db` (vs SQLite / DuckDB / LMDB、 1M)、 `multi_cond_scaling`、 `rag_compare`、
  `par_scan` の sum / count / group / histogram、 `workload_rss_*` の RSS (74 / 259 / 207 MB)、
  `reopen_eager_rebuild` の create+populate (v10 の方が 10〜20% 速い)
- **apparent size**: `workload_rss_1m` 2,457 MB → **27 MB**、 `workload_sparse_rss` 8,796 MB →
  **134 MB**、 `workload_segmented_rss` 10,017 MB → **378 MB**
- **file 数比例**: reopen 100 himo 0.46 → 2.6 ms、 200 himo 0.96 → 5.5 ms
- **write 残り**: `workload_segmented_rss` の 23M tie insert 1.34〜1.42 s → 1.50〜1.52 s (+8〜12%)。
  page fault 数は同じ (156 vs 163) なので lazy commit の per-op 判定 (`is_committed` /
  `mark_dirty`、 ~2 ns/op) が正体。 eager DB には無かったコスト
- **async 経路** (`write_ceiling` / `lockfree_engine_bench` = tie_async → oplog → consumer):
  writer 1 本だけ drain -10〜25% (base 自体が run 間 ±10%)、 **writer 2 本以上は同等**。
  oplog crate と `tie_async` は無変更で、 consumer 側の write が上記 -10% を引きずっている。
  lockfree の readers=4 は 6.2〜6.3 → 5.0〜5.3 M/s (-17%)
- **layout 感度の再現**: `par_scan_bench` の min_range / max_range (seq) が 7.4 → 11.4 ms (+55%)
  に見えたが、 同じ処理を probe で切り出す / bench に 1 block 足して build し直すと 7.3 ms で
  一致。 元 binary は再走しても 11.1 ms。 branchy な scan loop の配置依存
- 走らなくなっていた example を直した: `open_profile` (同 process で `mem::forget` した writer
  が registry に残り WouldBlock、 0.25.1 でも落ちる) は子 process で crash を模擬、
  `schema_overhead_bench` は 0.25.1 では `size_hint` 枯渇で panic していたのが v10 の auto-grow で
  通る、 DB を drop より先に消して warning を出す 5 本は drop を先に

残っている v10 の固有コスト (どれも file 数 = himo 数に比例する 1 回きりの経路):
`define_himo` ~60 µs/本、 open ~30 µs/本、 snapshot ~1 ms + α。 順次 write の残り -10% は
grow 自体 (fstat / ftruncate / mmap ≈ 15 µs × 十数回) と page fault で、 1M 行規模では 3〜4 ms。

### 既知の残り

- wasm `from_bytes` 経路は未確認 (packed 形式は v9 互換のまま)
- 別 process の readonly reader は `grow_entity_cap` を次の open で見る
- Windows の placeholder API (base 不動の予約) は未着手、 sparse whole-map で代用

## 0.25.1 — 2026-08-28

**sync ring から record が「黙って消える」経路を 2 件塞いだ patch。** 片方 (#235) は
**0.23.1 で入れた regression** で、 **破損を一切注入していない健全な系**で起きる。
0.23.1 / 0.24.0 / 0.25.0 が影響を受けるので、 **relay / sync を使っている構成は上げること**。

on-disk format は不変、 migration 不要、 breaking なし。 公開 API は観測用の **追加 3 本**のみ
(既存コードは無改修)。

| 実地で起きうる壊れ方 | 直したもの |
|---|---|
| bridge と ack が並走しているだけで、 **書き込み途中の row が「壊れている」と誤判定されて消える** (oplog cursor は越えているので二度と bridge されない) | `lsn` を row の commit marker に (#235) |
| decode 不能 row を消しても history floor が上がらず、 その帯を必要とする puller が **truncation 通知を受け取れないまま差分 pull を続ける** | purge した dead row も floor に反映 (#218) |

### Fixed — dead-row purge が書き込み途中の bridge row を食べる (#235 / PR #237)

実測 (6 秒走らせただけ): lsn 発行 **51,960** に対し `_sync_ops` は **51,956** 行、
`sync_dead_rows_purged` = 4。 破損は一切注入していない。 再現条件は
「bridge と ack が並走している」 だけ = 通常運転そのもの。

root cause は bridge (`transfer_oplog_to_sync_ops`) が `lsn` を**先に**、 `payload` を最後に
tie していたこと。 `_sync_ops` の走査は全部 `entities_with_himo(lsn_hid)` 経由
(`reclaim_sync_ops` / `ack_sync_prefix` / `pending_sync_ops`) なので、 **lsn を tie した瞬間に
row が索引へ載る** — payload はまだ無い。 そこへ 0.23.1 (#217) の dead-row purge が当たると、
`consumed` 述語を通らないまま 「壊れている」 と判定して消す。

#217 は 「payload が構造的に壊れた row」 を想定していたが、 **「まだ書けていない row」 と
「壊れた row」 が観測上区別できない**ことを見落としていた。

- **bridge は `lsn` を最後に書く** (本命)。 lsn を commit marker にすると 「索引に載っている
  row は必ず完成している」 が成立する。 engine 内の `set_cell` (値 → HLC の順) と同じ規則
- `ack_sync_prefix` の dead-row 分岐: `lsn >= current_sync_lsn()` なら purge せず break
  (backstop)。 未完成 row は常に高々 1 つ、 かつ必ず最新 lsn
- `reclaim_sync_ops` も同じ扉を持っていた — `ack_sync` は生の lsn を受ける public API なので、
  実在より先を ack されると watermark が未完成 row を跨ぐ。 **decode 不能かつ最新 lsn** の row
  だけ避ける (「最新 lsn」 だけを条件にすると完成済み row まで永久に残り reclaim の意味論が
  変わる — `destructive_0_7_0::ack_with_future_lsn_does_not_corrupt_reclaim` が検出した)

**正しさの根拠は書き込み順の不変式**であって並行 test の緑ではない。 検出力は実測で
「fix を両方外すと 3 回中 2 回落ちる」 (100% ではないので test の doc に明記)。

### Fixed — decode 不能 row の purge が history floor を上げない (#218 / PR #238)

purge した record は ring から永久に消えるのに、 floor (= 「差分 pull で配れない履歴の上限」)
は **decode できた row からしか**作っていなかった。 floor の過少申告 = その HLC 帯を必要と
していた puller が 「cursor >= floor だから差分で追える」 と誤判定する = **#140 で塞いだ
silent partial の復活**。

穴は **2 箇所**。 `reclaim_sync_ops` (decode できた row でしか `reclaimed_max` を更新しない) と、
0.23.1 が足した `ack_sync_prefix` の dead-row 分岐 (floor に一切触らない)。

**帰属は取れる** — bridge は payload とは別の Column に author を書いている
(`_sync_ops.peer_id`)。 無帰属 baseline (`u32::MAX`、 puller が全 author に畳み込む) に倒すと
全 follower が bootstrap するのに対し、 帰属できればその author の follower だけで済む。

- 裏取りは **ring 内で payload が decode できた row が名乗る author** + 自分 + 既存 floor entry。
  `eid_translator` 由来の `replicated_authors()` は使えない — **#209 の verbatim relay は eid を
  翻訳しない**ので、 中継しているだけの author は一度も translator に載らない
- `reclaim_sync_ops` では**帰属の確定を走査後**に回した。 decodable な row も消すので、
  dead row を見た時点では 「同じ author の裏を取れる row」 が既に消えていることがある
- HLC 上界は `mint_local_hlc()`。 engine は適用した remote record で必ず clock を merge する
  (`observe_remote_hlc` → `OpLog::observe_hlc`、 `append_relayed` も内部で呼ぶ) ので、
  ring に載り得た HLC 全部の上界になる
- 判定の失敗形は 「厳しすぎる → 余計な bootstrap」 と 「緩すぎる → silent gap」 で非対称なので、
  迷ったら保守側 (baseline) に倒す (#191 と同じ原則)

より tight な上界は却下した: `_sync_ops.hlc_wall_lo` は wall の下位 32bit しか無く上位を近傍
row から借りると clock skew で外れる (下振れすると silent gap そのもの)。 「同 author の次の
row の HLC」 は一番 tight だが、 正しさが 「relay が複数 upstream から同一 author を引いても
ring 内で HLC 順が崩れない」 に依存し、 purge 地点で検証できない。 `Hlc::MAX` は floor が
単調 max なので 1 件の破損で恒久的に全 peer truncation になる。

### Added — 観測 API 3 本 (追加のみ、 既存コードは無改修)

- `Engine::state_records_dropped()` (#236) — `state_records_for` が **配れないと判断して
  落とした cell** の累計。 平常時 0
- `Syncer::suppressed_since(target)` / `Syncer::suppressed_records()` (#219) —
  `SubscriptionFilter` が target 別に落とした record の author 別最大 HLC と累計。
  default の `AllRecords` を使っている限り常に 0

### Documented — replica 発 state batch は cell 単位でも欠けうる (#236 / PR #240)

`state_records_for` は 4 条件で cell を配らない (版数が `Hlc::ZERO` / Tag の vid を author の
空間へ逆引きできない / Ref の target を `reverse` できない / Ref の値が translated local でない)。
**どれも個別には正しい判断なので挙動は変えていない。** 問題は落とした事実がどこにも残らない
ことで、 `complete: false` は row 単位の話としか読まれず、 **欠けた cell は batch に現れない
だけなので受信側からは原理的に見えない**。

counter に加えて、 `Syncer` の state provider が **落ちた batch を配る時に once-warn** する
(配る側でしか観測できないので、 声を上げるのもそこ)。 到達経路は版数 ZERO の cell
(pre-v9 DB / #160) と、 relay 自身が translated local へ write-back した Tag cell (#76 / #178)。
欠けた分の回復手段は author 直 bootstrap。

### Documented — publisher 側 filter は pull cursor を scope 依存にする (#219 / PR #239)

puller の cursor は 「受け取った record の author 別 max HLC」 で前進するので、
`SubscriptionFilter` が同一 author の record を間引くと **cursor は落とされた分を飛び越える**。
cursor は author 粒度であって scope 粒度ではないので、 0.23.1 の per-author 化でも閉じない。

> **subscription scope を広げた puller は、 広げた分について差分 pull の完全性を仮定しては
> ならない。** 過去分の回収は bootstrap (#140、 `Syncer::bootstrap_pull_via`) で行う。

`SubscriptionFilter` の trait doc と、 `pull_once` の cursor 前進地点 (「受け取った = 消化した」
を仮定している唯一の点) の両方に明記した。 **scope 変更を自動で `history_truncated` 扱いに
する機構はまだ無い** — truncation 判定は puller 側で floor は source peer 単位 (target 別では
ない) なので、 target 別の伝達経路を `Transport` に足す必要がある。 実 app の follow 変更
フローを見てから形を決める (#219 は open のまま)。

### Documented — README の stale な制限を除去

「foreign entity の replica を指す Ref は peer に伝播しない (wire の u32 に世界番号を
載せる余地が無い)」 は **0.22.0 の #183 (TieRef op が peer prefix 込み eid を同乗) で
解消済み**なのに README に残っていた。 併せて上記 2 つの契約 (filter の scope 依存 /
replica batch の cell 単位の欠け) を sync 節に追記。

### 呼び出し側にとって何が変わるか

- **relay / sync を使っているなら上げること。** #235 は破損の注入なしで踏む
- **破損した row を実際に持っている DB では、 その author の follower が一度 bootstrap する**
  (#218)。 これは意図した挙動で、 silent gap より余分な bootstrap を選んでいる。 平常時
  (`sync_dead_rows_purged() == 0`) は何も変わらない
- API は追加のみ。 `SubscriptionFilter` を自前実装している構成は、 上の契約を読むこと
  (挙動は変わらないが、 差分 pull の完全性を仮定していたなら前提が誤っている)

### 検証

- `cargo test --workspace` (**root crate 込み** — CI は `oplog/engine/schema/sql/sync` の
  5 crate のみで、 #98 の穴): **167 suites / 1,096 passed / 0 failed**
- 実 consumer (SNS 型の負荷 harness) `cargo test --workspace`: 11 suites / 0 failed
- clippy: 追加分に指摘 0
- **falsify 済み**: #235 は fix を両方外すと 3 回中 2 回 `dead == 0` が破れる。 #218 は
  新規 6 本のうち **5 本が落ちる** (残る 1 本 `healthy_reclaim_does_not_raise_baseline` は
  回帰の再現ではなく 「保守側に倒す fix が行き過ぎていないこと」 の歯止めなので前後とも緑)

### 既知の残り

- **#219 の 2 段目** (scope 変更 → 自動 truncation) は `Transport` trait の変更が要るので
  別 release
- `state_records_for` の 4 条件は**観測できるようにしただけ**で、 落とすこと自体は変えていない
  (#236 は close 済み。 落ちる条件を減らすなら #160 / #178 側)

## 0.25.0 — 2026-08-28

> **⚠️ relay / sync 用途では 0.25.1 へ (#235)** — この版は bridge が `_sync_ops` の `lsn` を
> **payload より先に** tie するため、 走査 (`entities_with_himo(lsn_hid)`) に payload の無い row が
> 載る。 そこへ #217 の dead-row purge が当たると 「壊れている」 と誤判定して消し、 oplog cursor は
> 既に越えているので **二度と bridge されない**。 破損の注入は不要で、 **bridge と ack が並走して
> いるだけ**で踏む (実測: lsn 発行 51,960 に対し `_sync_ops` は 51,956 行)。 詳細は 0.25.1 の
> #235 節。 **sync / relay を使わない DB は影響なし。**


**v9 領域 (per-cell version column + tombstone column) を sync に参加する DB だけが持つ
ようにした (request18 / #173 / PR #233)。** 0.19.0 / 0.20.0 は無条件に確保していたため、
sync しない DB が **apparent ×3.6** (既定 capacity で 26.5 GB → 95.5 GB) を払っていた。
版数・tombstone は remote record の LWW 判定にしか使わず、 それは `Syncer` 経由でしか起きない
(`Syncer::new` が `sync_tables_enabled()` を必須チェック) ので、 存在条件をそこに寄せた。
0.20.0 の 「⚠️ apparent size が ~3.6 倍になる」 はこの release で **sync しない DB については解消**。

**on-disk format は不変** (v9 の region layout も header flag も同じ)。 変わるのは 「いつ v9
領域を生やすか」 の既定だけ。 `create_with_capacity` の既定が v9 無しになるのと新 API 2 本で
minor bump。 **既存 DB の migration は不要** (下記)。

### Changed — v9 領域の存在条件 (request18 / #173)

| | 0.20.0 〜 0.24.0 | 0.25.0 |
|---|---|---|
| `create*` の既定 | v9 領域を確保 | **確保しない** (eager / growable 両方)。 明示は `create_with_cell_version` / `create_growable_with_cell_version` |
| `enable_sync_tables()` | table を足すだけ | **file を伸ばして header flag を立てる** (B-lite)。 mmap は張り替えないので version column が生えるのは **次の open から** |
| writer open の auto-migration | 無条件 | **`.tables` sidecar に sync tables がある DB だけ**。 `enable_sync_tables()` を取りこぼした DB (crash / 旧 binary で enable) の回収路 |
| 版数の記帳 | 常に | `sync_tables_on()` (AtomicBool cache) で gate。 **sync しない DB は揮発 `HlcStore` にも書かない** (上限の無い HashMap で 1M cell ≈ 40 MB 漏れていた) |
| `accepts_write` | 常に判定 | sync tables も v9 領域も無い DB は即 true (判定だけで 2.4x、 end-to-end は WAL append に埋もれる)。 **v9 領域を持つ非 sync DB (0.19〜0.24 で作った DB) は載っている版数を従来どおり尊重する** |

`enable_sync_tables()` の**窓** (= 領域は生えたが column は次の open から、 という 1 セッション)
で書かれた版数は揮発 `HlcStore` にしか無い。 次の open で column が生えると `version_of` は
column しか見なくなるので、 何もしないと陳腐 record が再 apply される (#154 の再来)。 塞ぎ方:

1. `Syncer::hydrate_hlc_store` の復元先を `Engine::remember_version` に一本化 (v9 なら
   column、 pre-v9 なら `HlcStore`。 直接 `HlcStore` へ書くと読まれない)
2. hydrate 条件を `!has_cell_version() || cell_versions_are_empty()` に。 **版数が 1 つも
   載っていない v9 DB** = 窓を経て初めて開いた DB だけが対象で、 一度でも載れば二度と走らない

foreign entity の tombstone は `.eidmap` sidecar 経由で open が `set_tombstone_local` を通す
ので、 追加対応なしで生えたての column に載る。

### Fixed — growable backing の lazy commit が v9 で無効化されていた

growable の commit は単調 high-water なので、 variable cluster 末尾の v9 region の header を
読むだけで手前の vocab_data / content_data / leaf_data が丸ごと commit されていた
(100K entity の growable DB で create 直後 1.7 GB)。 `Column::init_lazy` + `Region::is_committed`
で、 commit が届いていない region は **触らずに空 column として組み立てる** (header は最初の
実書き込み直前に `Column::ensure_header` が書く)。 sync DB にも効く独立の修正。

### 実測 (macOS / APFS)

| ケース | plain create | `enable_sync_tables` 後 |
|---|---|---|
| 既定 capacity (16.7M ent) | **26,482 MB** | 95,469 MB |
| 1M ent | **3,112 MB** | 7,224 MB |

- apparent は FS を問わず (sparse file の見かけサイズ)。 Linux でも `--sparse` 無しの `cp` /
  `rsync` / `tar` や apparent で数える quota に効く
- 1M ent では APFS が 16 MB 以下の穴を extent 合体で埋めるため、 書いたのは各 column 先頭
  12 バイトだけなのに version column が丸ごと実体化していた (physical 64 MB)。 これも非 sync
  DB からは消えた (ext4 / xfs では元々起きない)
- **書き込み速度は v9 / pre-v9 で有意差なし** (同条件 3 回で両者とも 0.63–1.31 M tie/s)。
  request17 の 「-35%」 は版数機構そのものを入れる前との比較

### 既存 DB への影響 — migration 不要、 demote は自動でやらない

- **0.19〜0.24 で作った / 開いた非 sync DB** は v9 領域を持ったまま。 実害は apparent のみで、
  載っている版数も従来どおり尊重される。 戻したい場合は `snapshot_export` → 新規 create
- **自動 demote (v9 → v8) はしない。** 消費側アプリが Leaf を別 process から readonly
  mmap で直読みしており、 writer の `.db.lock` flock は readonly open を排他しない。 ファイルを
  縮めた瞬間に reader が SIGBUS する。 伸ばすのは安全、 縮めるのは危険
- **sync DB** は `enable_sync_tables()` 済み = sidecar に sync tables があるので、 次の writer
  open で従来どおり v9 化される (0.20.0 と同じ経路、 gate が付いただけ)
- 0.25.0 で作った非 sync DB を **0.24.0 以前の binary で開くと writer open で v9 化される**
  (旧 binary は無条件 migration のまま)。 壊れはしないが apparent が戻る

### 呼び出し側にとって何が変わるか

- 何もしなければ: `create*` した DB が `ls -l` で 26 GB に見える (0.24.0 までは 95 GB)
- sync する DB: `enable_sync_tables()` を呼ぶ既存コードのまま。 version column が生えるのは
  次の open からだが、 そのセッションの版数は従来 (0.18 以前) と同じく in-memory で判定される
- test / tool で v9 layout が最初から要る場合: `create_with_cell_version` /
  `create_growable_with_cell_version` (`#[doc(hidden)]`)
- `create_without_cell_version` は `create_with_capacity` と同じ layout を作る後方互換の別名に

### 検証

- workspace 全体 (0.24.0 上、 `--no-fail-fast --test-threads=1`): 163 suites / 1082 passed /
  0 failed (v9 無関係の timing flake 1 本を除く、 下記)
- 新規 test: 非 sync DB は open しても v9 化されない (`plain_db_is_not_migrated_on_open`) /
  `enable_sync_tables` が次の open 用に領域を生やす / 非 sync DB は `HlcStore` にも記帳しない /
  v9 領域を持つ非 sync DB は版数を尊重する / 窓のセッションで受けた削除が reopen 後も効く
  (`tombstone_written_in_the_enable_sync_window_survives_reopen`)
- **falsify 済み**: hydrate 条件から `cell_versions_are_empty()` を外すと
  `issue154_hydrate_after_fold` が、 open の sidecar gate を外すと
  `plain_db_is_not_migrated_on_open` が落ちる
- 0.21 以降に足された `interrupted_delete.rs` (7 本) は 「`create_with_capacity` = v9」 前提
  だったので sync DB 前提に揃えた (test の前提変更のみ、 対象の挙動は不変)

### 既知の残り

- `sync_ops_freelist_reopen::full_ring_backpressures_instead_of_dropping` が全走の負荷下で
  1 回落ちた。 `sleep(400/600ms)` で背景 consumer を待つ作りの timing flake で、 単独 13/13
  pass、 `_sync_ops` ring の話で本 release の変更には触れない。 sleep を barrier に置き換える
  のは別途
- #206 (行の書き込み境界) は **v9 に乗せない** (純ローカル並行問題なので、 sync 参加 DB 限定に
  した v9 に相乗りさせると 「必要な DB にだけ機構が無い」 逆立ちになる)。 entity 1 個の
  世代番号 (`LeafStore` slot gen の seqlock を entity scope へ) で別途
- growable の残り 1,229 MB (100K ent) は `ContentStore::init` / `LeafStore::init` が同じ形を
  踏んでいるため。 v9 とは独立 (#172)

## 0.24.0 — 2026-08-28

> **⚠️ relay / sync 用途では 0.25.1 へ (#235)** — この版は bridge が `_sync_ops` の `lsn` を
> **payload より先に** tie するため、 走査 (`entities_with_himo(lsn_hid)`) に payload の無い row が
> 載る。 そこへ #217 の dead-row purge が当たると 「壊れている」 と誤判定して消し、 oplog cursor は
> 既に越えているので **二度と bridge されない**。 破損の注入は不要で、 **bridge と ack が並走して
> いるだけ**で踏む (実測: lsn 発行 51,960 に対し `_sync_ops` は 51,956 行)。 詳細は 0.25.1 の
> #235 節。 **sync / relay を使わない DB は影響なし。**


**`.etxt` の segment merge (#188) と、 relay topology に残っていた scalar 前提 3 箇所の
除去 (#226 / #227 / #228)。** 前者は索引の作り直しを「全再索引」から「segment を足して
時々統合」に変え、 **build のピークをコーパス量から独立させる**。 後者は 0.23.1 が
relay の受け取り側 (cursor / ack / floor) を author 別に直した続きで、 **配布側・ack 側・
push 側**を揃える。

**on-disk format は不変** (`.etxt` / engine の v9 とも、 migration 不要)。 公開 API は
追加のみだが、 `enchudb-ngram` の再エクスポートと `Transport` trait の新メソッド
(いずれも既存コードは無改修) で公開面が広がるため minor bump。

### Added — `.etxt` の segment merge (#188 / PR #194)

`storage::merge_files(inputs, out) -> MergeStats` と、 `NgramIndex::merge_files` /
`TextSearch::merge_files` の委譲。 Gram Index (key 昇順) / Doc Index (eid 昇順) /
posting run (compact 済み = eid 昇順) が全部整列済みなので、 素直な k-way merge で書ける。

- 一度に触るのは **1 gram ぶんの posting run** だけ。 メモリに残すのは Gram Index 相当
  (distinct gram × 16B) と Doc Index 相当 (doc × 14B) で、 **本文量に比例しない**
- **後の input が勝つ** (LSM の上書き)。 上書きされた doc の**旧 posting も落とす**ので、
  統合結果は 「新本文で最初から索引した場合」 と一致する。 これが無いと畳んだ後も旧本文の
  語で候補に出る
- 上書きが 1 件も無い場合 (segment が doc を分割している通常ケース) は所有権判定を丸ごと
  飛ばす — hot path に binary search を持ち込まないため
- `n` 不一致 / 原文保持・postings-only の混在は明示エラー (flag を勝手に継承しない)
- **segment を作る専用 API は無い**。 `index()` → `save()` で焼いた普通の `.etxt` が
  そのまま segment になる

実測 (法令検索の消費側アプリの索引・494,133 doc / 1,007,416,823 B の `.etxt`):

| | ピークメモリ |
|---|---|
| 一気に索引 (従来) | 索引投入 +1.8GB / `save()` +0.9GB = **~2.7GB** |
| 25,000 doc × 20 segment に刻んで焼く | **146MB** |
| 20 segment を統合 | **27MB** |

統合結果は一気に索引したものと **byte 単位で同一** (1,007,416,823 B / sha256 `ebb172cd…`)。
`grams=227,268 / postings=69,238,492 / docs=494,133 / text=442,875,511B`。

統合の所要時間は **1.2〜5.8 秒** (page cache 次第。 segment が温かい直後が 1.2s、
cold read で 5.8s)。 ピークメモリは 2 回とも 27〜28MB で安定。 従来側の時間は
`save()` フェーズ単体しか測れておらず索引投入ぶんを含まないため、 比較対象として
載せない。

**公開 API**: `enchudb_ngram::{MappedIndex, MergeStats}` を再エクスポート
(`storage` モジュール自体は `pub(crate)` のまま — `save` / `write_to` 系の生の入口は
`NgramIndex` の wrapper と二重に露出させない)。

### 呼び出し側にとって何が変わるか

索引の作り直しが segment 単位になるので、 build ピークがコーパス量から独立する。
同じ消費側は日次差分のために **本体 `.etxt` + `delta.etxt` の 2 層引き** (delta 在籍 doc は
本体ヒットを tombstone 抑制) を既に実装していて、 これは segment 数 2 に固定した segment
検索そのもの。 delta を本体へ畳む作業がこの merge に置き換わる。

### relay topology の補完 — replica 配布 / transitive watermark / push cursor (#226 / #227 / #228)

0.23.1 が relay の **受け取り側** (cursor / ack / floor) を author 別に直したのに続いて、
こちらは relay topology で**まだ scalar のままだった 3 箇所**を塞ぐ。 根は 0.23.1 と同じ
一つで、 **複数 author が merge された stream に scalar な値を当てている**こと。

| 実地で起きうる壊れ方 | 直したもの |
|---|---|
| relay 経由でしか author に届かない follower が `history_truncated` から**回復できない** (relay の state batch が常に空、 `bootstrap_pull` が None) | replica を state 配布元にする (#226) |
| relay が「配った」だけの履歴を author が「消化された」と信じて reclaim し、 relay の恒久消失で下流が**永久欠落** | ack を下流の消化で丸める (#227) |
| relay に張った WS subscriber が、 **中継された古い HLC の record を永久に落とす** (#216 の push 版) | push の subscriber filter を author 別に (#228) |

#### #226 — relay/replica が author の live state を配れるように

`Engine::state_records()` は live cell の走査で translated local を全 skip していた。
relay は author の行を**まさに translated local として**保持しているので、 replica の
state batch は**常に空**だった (実測: note 3 件を relay 済みの peer で
`state_records()` = 0 records、 `translated_locals_of(author)` = 3)。 加えて
`serve_state` は self_peer の 1 key でしか provider を登録せず、 `fetch_state(author)` が
relay に当たらなかった。 結果 #140 の bootstrap は **author 直結でしか効かなかった**。

- `Engine::state_records_for(author)` — replica 版の state 合成。 **原 eid** /
  **原 author** / **原 HLC** に戻す (remote apply は `set_cell(.., hlc)` 経由で author の
  HLC を版数に書いているので、 relayed cell の版数 = 原 HLC)。 `as_of` は emit した
  record の max HLC — 自分の clock で author の HLC 空間を進めると、 author 別 cursor
  (#216) が author の後続 record を飛び越す
- **Tag は author の vid 空間に戻す** (`peer_vocab_map` の逆引き)。 relay の local vid を
  `(author, vid)` として配ると、 author 直 pull で来る同じ key の別テキストと衝突して
  vocab 写像が壊れる (#209 と同種)。 逆引きできない vid は配らない
- `Transport::register_state_provider_for(author, by, provider)` (**default 実装つき**、
  既存 transport は無改修)。 `InMemoryTransport` は **author 本人発を優先**、 次に
  replica 発 — 本人発だけが `complete: true` (= ghost sweep を許せる)。 本人の engine が
  drop 済みなら自動で replica にフェイルオーバする
- `Syncer::serve_state()` は opt-in を記憶し、 pull で新しい author を取り込むたびに
  provider を自動追加する (app 側に儀式を増やさない)
- `Syncer::bootstrap_pull_via(link, author)` — **cursor は link の下に住む**。 link と
  author を同一視したままだと、 誰も pull しない link の下に cursor を書いてしまい
  前進が効かない。 `bootstrap_pull(p)` = `bootstrap_pull_via(p, p)` で後方互換
- `SyncOutcome::truncated_authors` — relay link には複数 author の stream が乗るので、
  bool だけでは bootstrap 対象が決まらない。 空 = author を特定できない広域 truncation

**v1 の限界**: replica 発の batch は `complete: false`。 relay が author の live state を
全部持っている保証が無い (途中から relay を始めた場合) ので、 受信側の ghost sweep は
走らせない。 **亡霊掃除は author 直 bootstrap の特権**として残る。 HTTP/WS transport は
state provider を実装していないので、 #140 と同じく `fetch_state` = None のまま。

#### #227 — relay の ack を下流の消化で丸める (transitive watermark)

pull-as-ack (#149) は「自分が apply した位置」を author に返す。 1-hop ならそれが消化
証明そのものだが、 **relay では「配った」でしかない**。 reclaim の安全条件は
「全 follower が **apply し切った**」なので、 relay が配った直後に恒久消失すると author は
履歴を捨て、 下流は永久欠落する (#191 の裏返しで 1 段深い)。 実測: 5 note (= 10 row) を
author し relay だけが pull した時点で、 下流が 1 件も消化していないのに author の
watermark = 10。

- `Engine::sync_delivered_cursors()` — 「下流全員が消化し切った位置」を author 別 HLC で
  返す。 **新しい永続 state は増やさない**: `lsn <= sync_watermark()` の `_sync_ops` row の
  author 別 max HLC + `sync_reclaimed_floors()` (#216) の author 別 entry から導出する。
  無帰属 baseline (`u32::MAX`) は author に帰属させられないので使わない (保守側)。
  `None` = 下流ゼロ
- ack 送出直前に `ack[a] = min(自分の cursor[a], delivered[a])` へ丸める。 tree のどの
  深さでも規則は同じ (「直接の下流の min」) なので、 hop を跨いで transitive に成立する
- 丸めるのは **relay (gossip) の時だけ** — 非 relay は他 author の row を転送しないし、
  下流ゼロの葉ノードで丸めると author の reclaim を永久に止める

**既知の縮退** (どれも「欠落」ではなく「reclaim 遅延」側): SubscriptionFilter で一部
author しか見ない下流がいると prefix walk が止まる (根は #219) / 下流の恒久消失で ack が
固定される (author 側の dead follower と同じ性質) / **「pull はしたが 1 件も消化して
いない下流」は `_sync_peers` に行を作らない**ので下流ゼロと区別できず丸めが効かない
(塞ぐには pull で行を materialize する必要があるが、 それは relay に限らず全 author の
reclaim 挙動を変える = 一度 pull して消えた peer が watermark を 0 に固定する #149 の
失敗形。 受け皿は #140 / #226 の bootstrap)。

#### #228 — WS push の subscriber filter を author 別 cursor に

`WsPushHub` の broadcast filter が `r.hlc > sub.since` の scalar 比較だった。 pull path は
#216 で author 別に直したが、 **push path は scalar のままだった**ので、 relay に張った
subscriber は中継された古い HLC の record を永久に落とす。

- `Subscriber` が author 別 cursor を持つ。 **entry の無い author は `Hlc::ZERO` 起点** —
  「既知 author の max」への短絡は同じ穴を一段下で再現する
- subscribe query に `since_by=<author>:<wall>.<logical>.<peer>[,...]`。 **1 entry でも
  壊れていたら丸ごと捨てる** (半端に読むと「消化済み」を偽る floor になる。 空なら全部
  ZERO 起点で送り直されるだけ)
- legacy の scalar `since` は **無帰属 baseline** として全 author に効かせる
  (「単一 author の stream に張っている」という宣言なので契約を変えない)
- `WsPushClient::connect_and_run_multi(url, from, &[(author, hlc)], cb)` を追加

doc で 2 点を明示: **push は pull を置き換えない** (delivery ≠ apply — WS の送信完了は
相手が apply したことを何も保証しない。 cursor 前進と pull-as-ack は `pull_once` の
仕事で、 push は pull の頻度を下げるもの) / relay が使う時の `peer_id` は **link 名**
(changefeed には原 author の record が流れるが、 subscriber は pull と同じく link に張る)。

### Known limitation — この release で増えたテストの多くは CI で走らない (#98)

CI の `test` job が回すのは core 5 crate (`oplog` / `engine` / `schema` / `sql` / `sync`)
だけで、 **`ngram` / `textsearch` / `transport` / `ffi` / `cli` / `rag` / root は全部対象外**。
`clippy` job も `continue-on-error: true` で non-blocking。 この release で増えたテストのうち

- `enchudb-ngram` 9 本 (#194)
- `enchudb-textsearch` 9 本 (#194)
- `enchudb-transport` 2 本 (#228)

は **CI では 1 本も実行されない**。 PR の緑チェックはこれらの crate について何も保証しない
(緑なのは「無関係な 5 crate が緑」という意味)。 拡張は #98。

実際にこの穴を踏んでいる: PR #194 の初版は `merge_files` を `save_postings_only` の
doc comment と `#[cfg(not(target_arch = "wasm32"))]` の**間**に挿入していて、 cfg gate が
新関数側に移り **`enchudb-ngram` の wasm32 build が壊れていた** (`E0425` / `E0433`)。
native では 66 pass で素通りするので、 native だけ回している限り永久に見えない。
**`cargo check --target wasm32-unknown-unknown` を 1 回走らせるだけで捕まる**種類の欠陥
だったが、 CI に wasm job が無いためどこにも信号が出なかった (merge 前に修正済み。
並べ替えのみ・意味の変更なし、 `wasm32-unknown-unknown` / `wasm32-wasip1` ともに
green を確認)。 wasm の対象範囲を定義して CI で守る件は #230。

## 0.23.1 — 2026-08-28

> **⚠️ `Transport` を自前実装している直 pull 構成は #242 (0.26.4) を読むこと** — この版から
> `Syncer::pull_once` は常に `pull_as_multi` を呼ぶが、 その default 実装は **cursor を transport に
> 渡さない** (`pull_as(…, Hlc::ZERO)`)。 request の cursor を ack に写す gateway では
> `_sync_ops` の reclaim が止まる。 0.26.4 の `pull_as_multi_link_author` で 1 行 override できる。

> **⚠️ relay / sync 用途では 0.25.1 へ (#235)** — この版は bridge が `_sync_ops` の `lsn` を
> **payload より先に** tie するため、 走査 (`entities_with_himo(lsn_hid)`) に payload の無い row が
> 載る。 そこへ #217 の dead-row purge が当たると 「壊れている」 と誤判定して消し、 oplog cursor は
> 既に越えているので **二度と bridge されない**。 破損の注入は不要で、 **bridge と ack が並走して
> いるだけ**で踏む (実測: lsn 発行 51,960 に対し `_sync_ops` は 51,956 行)。 詳細は 0.25.1 の
> #235 節。 **sync / relay を使わない DB は影響なし。**


**relay 経路の correctness patch。** 0.23.0 が relay の**配布**を byte 単位の素通しに直した
(#209) のに対し、 こちらはその帰結を**受け取る側**が引き継げていなかった 3 箇所を塞ぐ。
症状はどれも「黙って消える」で、 relay を使っていれば定常運転で踏む。 非 breaking。

根っこは 1 つ: **relay の stream は複数 author の merge で HLC が単調でない** (自分の row は
自 clock、 中継 row は原 author の HLC 素通し)。 なのに cursor / ack / floor が scalar HLC の
まま = 「単調な単一 stream」 を前提にしていた。

| 実地で起きうる壊れ方 | 直したもの |
|---|---|
| 下流の cursor が relay 自身の新しい row で進んだ後、 **中継された古い HLC の record が永久に届かない** (`received: 0`、 truncation 通知も無し) | pull cursor を link × author の vector に (#216) |
| relay 混在 ring で ack が**未消化 record を watermark の下に巻き込み**、 reclaim が消す | ack walk を longest-consumed-prefix + per-author 述語に (#217) |
| relay の定常運転で `min(cursor) < floor` が恒常成立し、 **既追従の follower が bootstrap ループに入る** | history floor も author 別に (#216) |
| 並行 reclaim が free list に slot を二重 push し、 **同じ eid が二度払い出されて bridge row が上書き消失** | purge の delete + push を同一 lock 区間に (#221) |

### #216 — cursor / ack / floor を author 別に

author ごとの substream は relay を何 hop 挟んでも HLC 単調 (relay は pull 順 = author の
HLC 順に append する)。 この不変式が唯一の健全な粒度を決めるので、 3 つとも author 別にした。

- `Transport::pull_as_multi` / `record_pull_ack_multi` / `take_pull_acks_multi` /
  `set_history_floor_multi` / `history_floor_multi` を追加 (**すべて default 実装つき**、
  既存 transport は無改修で動く)
- **未知 author は `Hlc::ZERO` 起点** — 「既知 author の min」への短絡は同じ穴を一段下で
  再現する (新しく relay され始めた author の古い record が落ちる)
- cursor sidecar は v2 (`link author wall logical peer` の 5 field)。 **legacy 4 field 行は
  author=link として読む**ので、 他 author は ZERO 起点で再配送される = **旧実装が silent
  drop した record を upgrade が自己修復する**
- floor は author 別 max を記録する v2 encoding。 legacy の scalar floor は
  **無帰属 baseline (`u32::MAX` entry)** として温存し、 受信側が `max(entry[a], baseline)` で
  全 author に畳み込む。 baseline を越えた author から順に per-author 精度が戻るので、
  legacy floor を持つ既存 DB でも patch が効く (sentinel は自然 retire する)
- **`u32::MAX` は peer id として予約**になった (baseline sentinel と衝突するため)

### #217 — ack は「消化済みの最長 prefix」

旧実装は生存 row を lsn **降順**に走査して最初の `hlc <= cursor` で ack していた。 relay 混在
ring は lsn 順で HLC 非単調なので、 高 lsn に乗った古い HLC の中継 row に即 match し、
**その下の未消化 row を watermark の下に巻き込む**。 doc の「降順打ち切りは安全側に落ちる」
という記述は逆だった。

- lsn **昇順**に走り、 消化の証明が続く間だけ前進、 証明の無い row で停止する
- `Engine::ack_sync_up_to_cursors(peer, &[(author, hlc)])` を追加 (完全形)。 既存の
  `ack_sync_up_to_hlc` は `[(self, cursor)]` の退化形として同じ walk を通る — scalar は
  author を判別できないので **self-author 行の証明としてのみ**解釈する (`author == 0` =
  peer identity 設定前の local 著作も self 扱い。 除外すると単独運用 → sync 参加の path で
  永久 blocker になる)
- **dead row (payload 欠落 / decode 不能) は削除して越える** (`sync_dead_rows_purged()` で
  観測)。 配送不能な row を prefix blocker にすると全 peer の ack がそこで止まり ring が
  満杯になる (#149 で潰した backpressure の復活)
- 走査は前回 walk の到達点から再開する。 ただし**再開点は in-memory** — 永続の
  `consumed_lsn` には旧実装が over-ack した値が残りうるので、 session 最初の walk は
  それを信用せず全 ring を検証し、 小さければ**下方修正する** (移行 heal)

### #221 — purge の delete と free list push を atomic に

`Engine::delete` は冪等で「実際に消したか」を返さないため、 並行 reclaim
(`absorb_pull_acks` は複数 peer からの並行 pull で並行実行される) が同じ slot を free list に
二重 push していた。 実測で **138 write に対し 4 row の silent 消失**、 purge 数の二重計上も
確認。

- purge 専用 lock の下で **`expected_lsn` 一致**を再検証してから消す。 生存判定だけでは
  ABA を踏む (T1 が purge → slot が bridge に再利用されて同一 eid に新 row → T2 が stale
  snapshot で「生存」と判定して**その新 row を消す**)。 `lsn` は単調増加なので row の
  同一性判別子として機能する
- **`free_locals` は `delete` の前に取り push まで保持**する。 free list の producer は purge
  だけではなく、 枯渇 slow path の `rebuild_free_locals` が非 live local を穴として push する
  ため、 「delete 済み・push 前」の中間状態を観測されると両者から独立に入る

### observability

- `Syncer::truncated_pulls()` — `history_truncated` を返した累計。 単調増加しているのに
  bootstrap 成功が無いなら回復経路が塞がっている
- `bootstrap_pull` が state provider 不在で失敗したときの once-warn。 その構成では
  truncation が**回復経路の無い行き止まり**になるため。 **relay / reclaim が回る topology では
  `serve_state` は実質必須**
- `Engine::sync_dead_rows_purged()` — #217 の dead row purge 累計 (平常時 0)

### 既知の残り

- **#218** — decode 不能 row を purge しても history floor が上がらない。 この 1 種類だけは
  floor に現れないので、 over-ack が起きても truncation 通知に乗らず silent partial になる
- **#219** — publisher 側 `SubscriptionFilter` は pull cursor を scope 依存にする。 filter で
  落とした record は publisher の reclaim 後 bootstrap でしか戻らない (契約の明文化が必要)
- #221 の窓を**決定論的に踏む test は作れなかった** (発火に「free list が空 + 枯渇 +
  delete と push の間」の同時成立が要る)。 test 2 本は回帰検知として置いてあるが、
  正しさの根拠は lock 順序であってその緑ではない、と doc に明記した

検証: workspace 1058 passed / 0 failed (root crate 込み)、 参照 app (SNS 型の負荷 harness) 21/21。

## 0.23.0 — 2026-08-28

**「黙って消えない」 を 3 層で塞いだ release。** 0.21.0 / 0.22.0 が sync の壊れ方を潰したのに
対し、 こちらは **engine が host に対して起こす事故** (panic での即死、 mmap 越しの SIGBUS)
と、 **`Ok(())` を返しながら op を捨てる 2 つの経路** を止めている。 relay/replica の
「中継 ≠ 作者交代」 も実装で固定した。

| 実地で起きうる壊れ方 | 直したもの |
|---|---|
| `oplog_sync()` が `Ok(())` を返したのに op が peer に永久に届かない | bridge cursor の lost update (#196) |
| entity 枠 / vocab / content が満杯になった瞬間、 **組み込み先の process ごと死ぬ** | capacity 到達を 「拒否 + 計数 + warn」 に (#59) |
| vocab index が満杯になると 100% CPU で無限ループ | 線形 probe の bounded 化 (#59 の副産物) |
| ディスクが満杯になると **`SIGBUS` で即死** (errno を返す syscall が無い) | `grow` 前の空き確認 → `ErrorKind::StorageFull` (#167) |
| **ディスク満杯で受け取れなかった record が二度と再配送されない** | 容量拒否を `SkippedOlder` に潰さない (#210) |
| relay 経由の配布が翻訳後の宛名を author 名義で撒き、 direct 経路と混ざると行が重複する | relay を byte 単位で素通しに (#209) |

### ⚠️ breaking: `Engine::entity()` が `Result` を返す

```rust
// 0.22.0 まで
let e = eng.entity();
// 0.23.0 から
let e = eng.entity()?;          // or .unwrap()
```

table 版の `Engine::entity_in()` は元から `Result` だった。 同じ 「entity を作る」 操作が
**片方は `Err`、 片方は process 即死** という非対称を消すための変更 (#59 の締め)。
`Err` になる条件は 2 つだけで、 どちらも 0.22.0 までは panic だった:

- **entity 枠が満杯** — 「DB が一杯」 は実行時の状態であって使い方の誤りではない。
  空き枠は `remaining_eid_space()` で事前に見られる
- **anonymous table が closed** (= `define_table` 済み) — `entity_in("<table>")` を使うこと

移行は呼び出し側に `?` か `.unwrap()` を足すだけで、 意味は変わらない。

### ⚠️ breaking: `remote_*_apply` の `relayed` 引数を撤去

`remote_tieleaf_apply` / `remote_tie_apply` / `remote_untie_apply` /
`remote_delete_apply` / `remote_content_apply` / `remote_vocab_apply` の末尾引数
(`Option<RelayedHeader>`) を削除した。

#209 で relay の実行が Syncer 経由の `Engine::relay_record` (原 `WireRecord` を持つ場所) に移った時点で
engine 側では **使われなくなっていた**引数。 breaking を 1 つの release にまとめるため
ここで撤去する。 移行は呼び出し側の末尾 `None` / `Some(relayed_header(rec))` を消すだけ。

### 検証状況 (先に読むこと)

- **#196 の fix は決定論的 regression test 2 本で固定**してある (fix 無しで必ず落ちる)。
  一方 **300 回の stress A/B は 「flake が消えた」 証明にはなっていない** — baseline 側が
  再現しない round があった (0/8)。 残りの切り分けは **#208** で追う
- **#167 / #210 は ディスクを埋めずに決定論的に再現**した (`set_space_margin` で必要空き量を
  水増しする knob)。 #167 は guard を外すと SIGBUS が戻ることも、 #210 は mapping を旧挙動に
  戻すと `skipped: 1 / min_rejected_hlc: None` になることも確認済み
- **#196 は 0.22.0 で踏みやすくなっていた**: #149 pull-as-ack が reclaim で ring を回す
  ようになったぶん `head == checkpoint` が成立しやすく、 fold の発火頻度が上がっていた
- **workspace 全体 (root crate 込み)**: release 対象の tree (`c473895`) で
  **1042 passed / 0 failed**。 2 台のセッションが独立に実測しており、 うち片方は
  CI 対象外の root crate (263 passed) と clippy パリティも併せて確認している
- **実 consumer での確認**: SNS 型の負荷 harness が **20/20 green** (relay fanout の収束 + relay 死亡 →
  bootstrap 復旧を含む)。 `entity()` の breaking は schema 層を経由しているため無風だった
- **CI の範囲に穴があった** (#213): `test` job は core 5 crate しか回さず、 root crate は
  重量 dev-dep のため除外されている (#98)。 #59 で panic を撤去したのに
  `#[should_panic]` の test が取り残されていたのを、 root crate 全体を回して発見・修正した
  (影響はその 1 件のみ)。 以降は手元 gate に root crate を含めている

### #196 — `Ok(())` を返しながら op を捨てる経路

`_sync_ops` は oplog の commit 済み record を peer 配布用に写す bridge で、
`sync_ops_offset` がその cursor。 ring を畳む (`try_reset`) ときは cursor も
`HEADER_SIZE` に巻き戻す必要がある。 ここに lost update があった:

1. consumer が fold して cursor を `HEADER_SIZE` に巻き戻す
2. **その直後**、 走っていた transfer が完了して **古い cursor 値を `store` で上書き** する
3. cursor が **未 bridge 領域を飛び越えた** 状態になり、 その区間の op は
   `_sync_ops` に永久に現れない = peer に届かない。 `oplog_sync()` は `Ok(())` を返す

3 層で塞いだ:

- cursor 前進を **CAS 化** — 期待値と違えば stale store として弾き、
  `sync_ops_cursor_repairs` に計上
- fold を **`transfer_lock` 保持下で再評価** — `try_reset_if(|| wal_fold_safe_locked())` に
  述語として渡し、 lock 外の判定と fold の間に transfer が挟まる窓を閉じる
- **tripwire**: `offset > head` (= cursor が head を追い越した) を検知したら cursor を
  巻き戻して計数 + warn。 既に壊れている DB も self-heal する

### #59 — capacity 到達で host を殺さない

embedded DB は他人の process に埋め込まれる。 「枠が満杯」 は想定内の実行時状態であって
使い方の誤りではないので、 panic で host を殺してはいけない。

- `FaultKind` (`EntitySpace` / `ContentSpace` / `VocabSpace` / `ValueOutOfRange` /
  `DiskSpace`) 単位で計数 + 1 秒に 1 回の rate-limited warn。 `fault_count(kind)` /
  `fault_total()` で観測できる
- `EntitySet::allocate` が `Option`、 `Vocabulary::insert` が sentinel、
  `ContentStore::set` が `bool` を返すようになった (旧: `assert!` / `panic!`)
- `value >= u32::MAX` の 7 箇所の `assert!` を 「拒否 + 計数」 に。 `u32::MAX` は sentinel 予約
- `Syncer::try_new` を追加 (`new` は従来どおり panic)
- FFI の cell accessor が row/col の範囲前提を外した

**副産物の hang 修正**: vocab index が 100% 埋まった状態で `lookup` / `index_insert` の
線形 probe が終了条件を持たず、 **10 分間 100% CPU で回り続ける** のを実測した。
両方 `index_cap` で bounded 化。

### #167 — ディスク満杯を SIGBUS ではなく Result にする

全 mmap なので書き込みは write syscall を通らない。 **errno を返す経路が無いため、
ディスクが満杯だと SIGBUS になる**。 `ftruncate` も ENOSPC を報告しない (sparse なので
予約しない)。

`grow_to` の前に `fstatvfs` で空きを見て、 `必要 delta + margin` に足りなければ
`io::ErrorKind::StorageFull` を返すようにした。 margin 既定 32 MB、
`set_space_margin()` で調整、 `space_denials()` / `disk_free_bytes()` で観測。

併せて、 **捨てられていた `ensure_committed` の error を 12 箇所 threading** した
(`LeafStore::insert` / `Vocabulary::insert` が sentinel、 `HimoStore::set` が `bool` 化、
cell version / tombstone の read は `Hlc::ZERO`)。 ここを捨てていると、
空き確認を通した後で伸ばせなかった場合に同じ SIGBUS に戻る。

### #210 — 「今は置けない」 を 「再配送不要」 に潰さない

#167 の容量拒否は engine 側の戻り値が `bool` だったため、 sync 受信側が
`ApplyResult::SkippedOlder` (doc に 「再配送は不要」) として計上していた。 `SkippedOlder` は
`min_rejected_hlc` を立てないので **pull cursor がその record を越え、 空きが出ても二度と
再配送されない**。 #167 は破損を防いだ代わりに、 それを静かな喪失に置き換えていた。

`remote_*_apply` の戻り値を **`RemoteApply::{Applied, Stale, RejectedCapacity}`** の 3 状態に
した (容量拒否の経路を持つ `remote_tieleaf_apply` / `remote_content_apply` の 2 関数のみ)。
sync 側は `RejectedCapacity` で `note_reject` を呼び、 cursor を止めて再配送させる
(`SyncOutcome::rejected_capacity` で観測)。

Content 経路は `store.try_set` が engine 呼び出しの **前** にあり、 1 byte も書けなかった
record の HLC だけが残って再配送も弾かれる状態だったので、 **apply 成功後に記録** する形に
変えた。

### #209 — relay/replica の正しさ: 中継 ≠ 作者交代

gossip relay が **翻訳後の eid / value** (relay-local slot / vid / translated ref) を
author 名義で再配布していた。 relay 経由のみなら 「一貫して間違った namespace」 で辻褄が
合うが、 direct 経路と混在 (bootstrap 復旧 / relay 死亡 fallback) すると **行が重複し、
vocab 写像が汚染される**。 署名も eid / value を書き換えた時点で不一致になるため、
`require_signature` 環境では relay がそもそも成立しない。

- engine 側 6 箇所の gossip 分岐を撤去し、 relay の判断を `Syncer` に移した
  (**`ApplyResult::Applied` の枝限定** + Commit / 自 author 除外)。 これは
  「LWW gate だけが cyclic topology の echo を止めている」 ため — 無条件に relay すると
  閉路 1 本で無限反響する
- **署名素通しは byte 単位でしか成立しない**: 署名は LSN 込みの固定 header に掛かるので
  op を再 encode すると必ず壊れる → `OpLog::append_relayed_verbatim` が `signed_bytes` を
  そのまま格納し、 LSN も author のまま置く (`next_lsn` を消費しない)
- verbatim 化で **原 eid が WAL に載る** ため、 WAL recovery に翻訳経路
  (`replay_relayed_op`) を追加

`remote_*_apply` の `_relayed` 引数は互換のため残置してあり、 `entity()` の breaking と
同じ release で撤去する。

storage format 変更なし (v9 のまま)。

## 0.22.0 — 2026-08-27

**author の生涯 op 数上限 (≒ ring 容量) を撤廃した release。** peer SNS 試験機を
24-peer Zipf chaos / celebrity fanout / ring 溢れで回して踏んだ 7 件を、
1 つずつ根まで追って潰している。全て sync 経路の正しさ・容量の話で、 **storage
format 変更なし** (file format v9 のまま、 旧 DB はそのまま開ける)。

| 実地で見えた症状 | 直したもの |
|---|---|
| relay/pull-only 構成で author が数千 op 書くと、 以後の変更が一切配布されない | #149 pull-as-ack (PR #202) |
| 一部 follower だけ永久に 0 配布になる (eager reclaim の床上げ) | reclaim の圧力 50% gate (PR #202) |
| reclaim 1 回で消化済み follower まで全員 bootstrap 送り | #191 floor = reclaim 済み最大 HLC (PR #193) |
| 大 burst (数万 tie) で書き込みが永久停止する livelock | #195 consumer の自 queue push 撤廃 (PR #198) |
| `.tables` sidecar が並行 persist で消える / 壊れる (ENOENT / torn install) | #190 persist の per-engine 直列化 (PR #192) |
| peer 1 個開くだけで write queue が 1M slot を eager 確保 | #116 scaled default + capacity knob (PR #189) |
| foreign entity への Ref が sync で壊れる / read で peer prefix が落ちる | #183 TieRef wire (PR #187) + #184/#185 Ref read・facade (PR #186) |

### #149 pull-as-ack — 生涯 op 数上限の撤廃 (PR #202)

relay/gateway (pull-only) 経路には明示 ack が無く、 誰も `ack_sync` を呼ばない →
`sync_watermark()` = 0 固定 → `_sync_ops` ring が reclaim されず満杯 → bridge が
backpressure で stall。 **author の生涯 op 数 ≒ ring 容量** (65k-entity 構成で
実測 971 post で stall) だった。 CHANGELOG 0.18.2 の self-ack 回避策は現行では
二重に死んでいる (v9 で `stats().max_hlc` = None / `sync_watermark` の self 除外)
ので、 利用側での回避も不可能だった。

fix: pull cursor は durable barrier 通過後にしか前進しない = そのまま消化の
到達証明なので、 これを transport 経由で author に還流する。

- `Transport` trait に `record_pull_ack` / `take_pull_acks` を追加 (**default
  no-op で後方互換**。 運べない transport は従来挙動)。 `InMemoryTransport` 対応済み
- `Syncer::pull_once` が確定 cursor を自動記録、 `Syncer::publish_since` 冒頭の
  `absorb_pull_acks` が `ack_sync_up_to_hlc` で consumed_lsn に写す。
  **app は publish/pull を回すだけ、 新 API 呼び出し不要**
- E2E: ring 850 row に対し 6000 op を publish/pull loop で全配布
  (旧挙動は **846/6000 で silent stall**)

**reclaim は ring 使用率 50% 超の時だけ** (ここが要)。 「ack が来たら即 reclaim」
は 24-peer chaos が即死パターンを検出した: floor が即上昇し、 その author を
**まだ一度も pull していない follower** (round 1 個ズレの参加 / 一時 offline) が
cursor < floor で永久 truncation になる。 履歴は容量が許す限り保持して差分
追いつきを最大化し、 reclaim は容量管理に徹する。 semantics の明示:

- watermark は「一度でも pull して ack が届いた peer」の min。 pull したことの
  ない peer は待たない (open topology では存在を知りようがない)
- 一度 pull して消えた laggard は watermark を pin する (追い出し policy は未実装)
- ack は「実在確認済み生存 row の lsn」までしか進まない = 未 pull record の
  過剰 reclaim なし

### その他の fix

- **#191 (PR #193)**: history floor が「生存 record の最小 HLC (空なら Hlc::MAX)」
  だったため、 reclaim 1 回で**全履歴消化済みの follower まで** truncation 判定に
  なっていた。 floor = 「reclaim で消えた record の最大 HLC」 に変更し、
  `_sync_peers` の sentinel row に永続 (reopen 後も正しく広告)。
- **#195 (PR #198)**: consumer thread の bridge が `entity_in("_sync_ops")` 経由で
  **自分しか drain しない write queue に blocking push** し、 満杯時に livelock。
  drain handler が no-op の `EntityCreated` を counter 対称 bump に置換。
  #116 の小 queue default で顕在化していた。
- **#190 (PR #192)**: `.tables` sidecar の atomic write が同一 tmp 名を共有し、
  consumer の定期 persist × pull 側 persist の並行で ENOENT / torn install /
  順序逆転。 per-engine lock で serialize → write → fsync → rename を直列化。
- **#116 (PR #189)**: write queue が容量 1M slot を eager 確保していた。 default を
  max_entities 連動に scale + `with_queue_capacity` knob。 queue 4096 でも
  write/read 速度は不変 (drain 分布重複を実測)。
- **#183/#184/#185 (PR #186/#187)**: foreign entity への `tie_ref` が wire で
  local 部しか運ばず壊れていたのを世界番号 (peer prefix 込み eid) 同乗で発送
  (TieRef op)。 `Value::Ref` read の peer prefix 落ちと facade の eid ヘルパー
  re-export も修正。

### 既知の制限 (= 0.23 の scope)

- **HTTP transport (enchu-transport) は ack / floor をまだ運ばない** — trait
  default により旧挙動のまま動く (壊れないが ring 回転の恩恵なし)。 endpoint
  追加は enchu-transport 側の follow-up
- truncation された遅参 peer の復旧経路 (#140 bootstrap-first flow) は未実装 —
  圧力 gate で発生自体は稀だが、 起きたら手動 bootstrap
- laggard (一度 pull して消えた peer) の追い出し policy なし — watermark が
  pin されたままだと ring は再び埋まりうる (その場合も #152 backpressure で
  欠番は出ない)

### 検証状況

- workspace 1045 tests green (新規 guard: #149 ×4 / #190 / #191 ×2 / #195)
- 実 consumer gate: SNS 型の負荷 harness 全 18 tests green — 24-peer Zipf chaos (churn /
  offline 窓 / restart ×2) 収束 + truncation ゼロ、 ring 容量超 1500 post flood
  全配布、 cold backlog 1200 post の ring 回転 drain
- fanout 実測 (M4 Max): follower catch-up 26k posts/s/core、 25 並列 62.6k
  deliveries/s/host

## 0.21.0 — 2026-08-26

**sync 経路で 「消えた / 復活した / 二重になった」 が起きる道を塞いだ release。** 2 台の
daemon に SIGKILL を混ぜた soak と実機で出ていた壊れ方を、 1 つずつ根まで追って潰している。

| 実地で見えた症状 | 直したもの |
|---|---|
| 相手が削除した行がこちらで生き残る / text cell に無関係な文字列が入る | pull cursor の順序違反 + `.vocabmap` (写像の永続先) |
| WAL に届いた write が body 未適用のまま checkpoint に埋められて消える | `recover_with_tail` |
| 翻訳できない remote vocab id を cell に書く | `dropped_vocab` として落とす |
| 消したはずのファイルが復活する | delete の冪等化 + open の sweep。 **移行してきた行も** |
| 観測記録だけ消えて、 その path の削除が永久に見送られる | local-only table (request19) |
| eid 枠が詰まって回復不能になりうる | 残量 API + 「満杯でも delete は通る」 の固定 |

### 検証状況 (先に読むこと)

**この rev そのものでは chaos soak を回していない。** 直前の rev (`7977053` = pull cursor /
`recover_with_tail` / delete の冪等化 / local-only table まで) では **8 seed × 30 分 ×
SIGKILL を 3 回連続で全 green**、 実機でも 218,971 records を捌いて dropped 0。

その green な rev からの差分は 2 つだけで、 どちらも独立に確認してある:

- **`bind_over_local_writes` counter** — 数えるだけで挙動を変えない (#178 の検知)
- **sweep の版数不明 cell の扱い** — 実機 store の複製で before / after を実測
  (8,490 行 → 0、 枠の使用率 97% → 46%)

---

**pull cursor が、 それが消費した state より先に durable になる順序違反を直した。** 併せて
sync の写像 (`(author_peer, remote_vid) → local_vid`) に永続先を作り、 `SyncOutcome` の
counter を「正常系の LWW skip」と「二度と来ない形で捨てた分」に分けた。

### 何が壊れていたか

受信 op を適用すると、 cell (mmap) のほかに 3 つの派生 state が動く:

| state | 置き場 | 消えたら |
|---|---|---|
| `next_local` (翻訳先 slot の払い出し位置) | `.tables` | #117 が live bitmap から自己修復 |
| `(author_peer, foreign_local) → local` の entity 写像 | `.eidmap` | **復元手段が無い** |
| `(author_peer, remote_vid) → local_vid` の text 写像 | **どこにも無かった** | **復元手段が無い** |

「復元手段が無い」のは、 **受信 op が自分の WAL に残らない**から (gossip_remote_apply が
off なら `append_relayed` も走らない)。 一方 `Syncer` の pull cursor は disk に永続する。

`pull_once` は `apply_records` → `save_cursors()` の順で、 写像の永続は caller 任せだった。
つまり **cursor だけが先に durable になる**。 ここで落ちると 「cursor は消費済みと言うが
写像は無い」 が確定し、 差分 pull では**二度と埋まらない** (cursor が越えているので当該
record は再配送されない)。

**caller 側では直せない** — `pull_once` が return した時点で cursor は既に落ちているため。

実地の発現 (ファイル同期の消費側アプリ、 SIGKILL を混ぜた 2 台の soak、 6 万操作):

- **相手が削除した行がこちらで生き残る** (194 件)。 写像を失うと後続の `Delete` が
  `resolve_remote_eid_existing` で外れ、 `skipped` に紛れて cursor が越える
- text cell に**受信側の無関係な文字列**が入る。 `Vocab` を消費した後に写像を失うと、
  後続 `Tie` の生 vid が別の文字列を指す

### 変更

- **`.vocabmap` sidecar を追加**。 `.eidmap` と同格の永続先。 magic `EVCM` / v1、
  atomic write + fsync、 不在なら空で続行 (additive、 後方互換)。 dirty のときだけ書く。
  1 entry 12 byte、 `(peer, remote_vid)` ごとに 1 つ (= memory 上の写像と同じ増え方。
  永続化で増加特性は変わらない)。 `snapshot_export` と HTTP bootstrap
  (`GET /bootstrap/vocabmap`) も運ぶ — ここが抜けると restore 後に同じ穴が再発する
- **`Engine::persist_sync_state()`**: sync 由来 state の durability barrier。
  `body_msync()` (cell 本体) + `persist_tables()` (`.tables` / `.eidmap` / `.vocabmap`)。
  local write 経路が既に守っていた順序 (`oplog_sync`: WAL fsync → body msync →
  checkpoint 前進) の**受信側 counterpart**で、 pull cursor が受信側の checkpoint に当たる。
  `persist_tables()` 自体の意味は変えていない (sidecar のみ、 `.vocabmap` が 1 つ増えただけ)
- **`Syncer::pull_once` が barrier を内側で守る**。 適用があったら永続してから cursor を
  進め、 **永続に失敗したら cursor を進めない** (次の pull で同じ record を再適用 —
  apply は冪等)
- **`SyncOutcome::dropped_unresolved`** を追加。 `skipped` は 「LWW で古いと判定した」
  だけを数える。 合算されていると、 無視して良い LWW noise に本物の欠落が紛れる。
  内訳は entity 写像が引けない / himo を定義できない / ref の target を解決できない。
  一度も sync していない entity 宛の `Delete` のように**正常系でも 0 にならない**が、
  予期しない増加は配送欠落の兆候
- `apply_one` の戻りを `bool` から型 (`ApplyResult`) に変更 (internal)

### 残っている穴 (この変更では塞いでいない)

`dropped_unresolved` に数えられる中で、 **「今は無理だが後なら適用できる」**ケースは
cursor を止めていない (= 従来どおり捨てて前進する):

- **table 容量の枯渇** — `resolve_remote_eid` の slot 払い出しが失敗すると、 受信行が
  黙って落ちる。 本来は backpressure として cursor を止めるべきだが、 `resolve_remote_eid`
  は `Option` で理由を返さないため区別できない
- **himo 予算の枯渇 (#118)** — こちらは枠が解放されないので、 止めると永久に進まない。
  捨てて数えるのが正しい

前者は理由を返す形に変えれば止められる。 「止めると永久に進まない」 ものと混ざっているので、
一律に止めるのは危険。

### 移行

`.vocabmap` は無ければ空で始まり、 次に `Vocab` を受信した時点から積み上がる。 既存 DB に
手当ては不要。 **ただし 「すでに消えている写像」 は戻らない** — 過去に取りこぼした cell は
再 author / bootstrap で埋め直すこと。

自前で cursor を持つ caller (WS push で `apply_records` を直接叩く等) は、 cursor を永続
する前に `Engine::persist_sync_state()` を呼ぶこと。

---

**recovery が、 body に適用していない record を checkpoint に埋めて恒久消失させていた
のを直した。**

concurrent write path は queue を 2 本持つ。 producer は op を `write_queue` へ、 record を
`oplog_record_queue` へ push し、 consumer thread が 1 tick の中で WAL append → body 適用 →
fsync/msync/checkpoint 前進 の順に流す。 つまり **WAL は body より先に書かれる**。

その間で殺されると 「WAL には在るが body には無い record」 が末尾に残る。 これ自体は crash
として正常で、 次の open の recovery が replay して埋めるのが筋。 ところが旧実装は
`recover()` が捨てた未 commit tail まで `advance_checkpoint(head)` で越えていた。 越えられた
record は以後どの scan からも見えず、 **body に反映されないまま恒久的に失われる**。

`advance_checkpoint` を committed_end に留めるだけでは直らない。 走行中の engine は誰もその
record を body に適用しないので、 次の周期 fsync が Commit を打って checkpoint を再び越える。
しかも Commit が付いた時点で `_sync_ops` へ bridge されるので、 **body に無いものを相手に
配る**状態が確定する。

実地 (SIGKILL 混じりの 2 台 soak): 9 cell を 1 行として書く insert が 「著者側の body には
2 cell、 相手には 3 cell」 で固まり、 以後の scan でも埋まらない行として残った。 PK cell が
欠けた行は PK 引きに掛からないので、 次の scan が同じ行をもう一度 insert し、 同一 PK の
entity が 2 つになる。

### 変更

- `OpLog::recover_with_tail()` を追加。 commit 済み group に加えて末尾の未 commit batch も
  返す。 `recover()` は既存の意味のまま (呼び出し元が他に 7 箇所あるため)
- `scan_from_offset` が未 commit batch を戻り値に含める (今までは捨てていた)
- `Engine` の recovery 2 経路を `recover_with_tail()` に

再適用は冪等 — cell 版数 (v9) / LWW が同じ HLC を弾く。 CRC 破損 record は
`scan_from_offset` が元から打ち切るので、 書きかけの tail は混ざらない。

### 移行

手当て不要。 **ただし既に失われた cell は戻らない** — checkpoint が越えた record は物理的に
残っていても scan 対象外なので、 再 author で埋め直すこと。

### 移行してきた行の delete が open の sweep で埋まらない (#176 の続き)

**#177 の sweep が、 実運用で最も修復が要る母集団だけ素通りしていた。**

実地 (ファイル同期の消費側アプリの実機 store、 作り直す前のコピー / live 15,953 / 枠 16,384) を
**#177 入りのバイナリで複数回 writer open した上で** 8,490 行が残っていた。 内訳:

| | |
|---|---|
| tombstone 付きで生きている行 | 8,490 |
| うち 「削除より後に書かれた cell」 を含む (= 作り直し。 直す対象ではない) | **0** |
| うち live cell が全部 **版数不明 (ZERO)** | **8,490** (100%) |
| live cell の内訳 | zero 67,919 / stale 0 / newer 0 |

= **全行が全列そろって生きたまま、 削除が 1 cell も進んでいない**。 sweep が走った上で
残っているので、 版数不明 cell を素通りしていたことの裏付けになる。

修正版 (df90377) を同じ store に当てた結果:

|  | 修復前 | 修復後 |
|---|---|---|
| `interrupted_delete_count()` | 8,490 | **0** |
| `files` の live | 15,953 | 7,463 |
| `files` の free | 431 | 8,921 |
| 枠の使用率 | 97% | 46% |

open 時に `warning: finished 8490 interrupted delete(s) at open` が 1 行。 **枠が 8,490 戻る**
ので、 この形の store は作り直さずに済む。

v8 以前から上げてきた DB は、 移行時に既存 cell の版数が **不明 (`ZERO`)** になる。 sweep は
版数不明の cell を 「削除との前後が判らない」 として保守的に残していたため、 そういう行は
tombstone が durable でも本体が残り続けた — 再配送が来ない (record が ring から落ちた後)
場合、 **二度と直らない**。

durable な tombstone は v9 領域が生えた後にしか書けない (pre-v9 の tombstone は揮発
`HlcStore`、 `.eidmap` から復元される foreign 分も復元先は移行後の tombstone column) ので、

> durable な tombstone が在る ⇒ その版数不明 cell は削除より前に書かれた

が言える。 本体除去 (`remove_entity_body`) は元からこの判断で版数不明 cell を消していたので、
**sweep だけが食い違っていた**形。

- sweep の判定を本体除去と同一にした (残すのは **tombstone より真に新しい cell** だけ)
- `Engine::interrupted_delete_count()` — 修復せずに数えるだけ (readonly 可)。
  アプリ側が 「tombstone が在る && 行が生きている」 で数えると **削除の後に作り直された行**
  まで拾い、 修復しても数字が減らない (実地の監査が 8,490 行を残骸と報告したのがこの形)。
  判定を sweep と共有することで 「直したのに直っていない」 を無くす
- `Engine::repair_interrupted_deletes()` — 再起動せずにその場で埋める入口
  (通常は writer open のたびに自動で走る)

### eid 枠の残量を問い合わせられるようにした

**枠は create 時に固定で、 満杯にすると回復不能になりうる。** `entity_in` が `Err` を返した
ところでアプリが掃引を止めると、 **削除も流れなくなる** — 削除は枠を空ける唯一の手段なので、
一度この形に入ると自力では戻れない。 手前で気付く手段が公式に無く、 既知の table 名の
range から手で引き算するしかなかった。

- `Engine::remaining_eid_capacity()` / `Database::remaining_eid_capacity()` —
  まだどの table にも割り当てていない eid 空間 (= これから `with_capacity` で切り出せる上限)
- `Engine::table_eid_usage(name)` / `Database::table_eid_usage(name)` →
  `TableEidUsage { capacity, allocated, live, free }`。 `free` は削除で戻る
  (`allocated` は払出の最大なので減らない)
- `define_table` の枠超過 error に残量を載せた。 **黙って縮めない** — 頼んだ枠と違う
  table ができる方が事故になる

満杯でも `delete` は通り、 枠は即座に戻る (test で固定)。 枠そのものを後から伸ばす件は
`notes/requests/request20.md`。
### 書き戻しの宛名が付け替わらなかった時に、 それを数える (#178 の検知)

**静かに壊れる経路を、 まず観測できるようにした。** 直しそのものは #178 で継続。

翻訳した行 (= 相手が author の entity) への書き戻しは、 bridge 時に
`eid_translator.reverse()` を引いて元 entity の世界番号へ付け替えてから発送する。
つまり **束ねられる前に書いた分は自分の eid のまま出て行く**。 受け側はそれを既存行に
結び付ける手段が無いので (`bind_by_primary_key` は PK Tie が同 batch に居る時だけ効く)、
**PK を持たない重複行**を払い出す。 その行は代表 column (= PK) を持たないため
`Table::all()` の母集団にも入らず、 **アプリの監査からも見えない**。

実地 (実機の sync 構成の chaos soak) では 8 seed 中 1 seed で両側に 1 件ずつ出た。

- `Engine::bind_over_local_writes()` / `EngineStats::bind_over_local_writes` を追加。
  **「自分が書いた行が、 後から foreign identity に束ねられた」 回数**を数える
  (= その行の write は既に自分の eid で出ており、 相手に重複行が生えている可能性がある)。
  判定材料は cell の版数 (`Hlc::peer`) だけで、 追加の state は持たない
- 一度だけ warning を出す。 `0` が常態

### local-only table — WAL の耐久性は使うが peer には配らない table (request19)

**「この端末で観測した事実」 を、 本体の行と同じ WAL / commit に載せられるようにした。**

アプリが 「この path を、 まさに disk と突き合わせた」 のような**端末ローカルな観測**を
持つとき、 それを別ファイル (JSON 等) に置くと **「本体の行は WAL 経由で復元されるのに、
観測記録だけ消える」** が起きる。 実地 (実機の sync 構成の chaos soak) では、 削除の証拠を失った
path の削除が永久に見送られ、 apply が書き戻して**削除したファイルが復活**した
(8 seed 中 4 seed)。

一方この記録は **peer に配ってはいけない** — 端末ごとに違う事実なので、 配ると相手の
判断を壊す。 つまり 「**WAL には載せたいが `_sync_ops` には流したくない**」 table が要る。
`_sync_ops` / `_sync_peers` が既にその性質を持っていたので、 一般化して外に出した。

#### 変更

- `TableBuilder::local_only()` (schema 層) — `_` 始まりの table を local-only として作る。
  engine 層では従来どおり `Engine::define_reserved_table()`
- bridge の除外判定を **`_sync_ops` / `_sync_peers` 決め打ちから 「reserved table (= `_`
  始まり) 全部」 へ**一般化。 判定は名前だけなので sidecar の format 変更は無く、
  reopen を跨いでそのまま効く
- **local-only table への write を WAL に載せるようにした**。 従来は reserved table への
  write を丸ごと WAL から外していたが、 それでは耐久性が本体の行と揃わない。 外すのは
  **engine 自身の内部 table (`_sync_ops` / `_sync_peers`) だけ** — あちらの行は WAL record
  から作られるので、 積むと WAL が自分自身を食う
- local-only table の `Leaf` 列も通常 table と同じ LeafStore 経路に載るようにした
  (内部 table の vocab 据え置きは `_sync_ops.payload` 等だけの都合)
- `Engine::clear_local_only_tables()` を追加。 **snapshot / bootstrap の受け側**で呼ぶ —
  body を丸ごと写す以上 snapshot には local-only の中身も乗るが、 受け取った側にとって
  それは 「自分が観測していない事実」 なので空にしてから使う。 engine 内部 table は対象外
  (未配送 backlog と peer watermark は引き継ぐのが正しい)

#### 使い方

```rust
db.table("_local_seen").local_only()
  .tag("path").tag("hash").number("size").number("mtime")
  .with_capacity(200_000)
  .build()?;
```

- **eid 空間を `with_capacity` 分予約する** (`max_entities` と同じ性質)。 溢れると
  `entity_in` が `Err("table '...' eid range exhausted")` を返す (黙って落ちはしない)
- 「本体の行と同じ commit」 の意味は **WAL の同一 commit group に入る**まで。 group 途中で
  crash した場合は 「途中まで適用された状態」 で復元される (`recover_with_tail`)

### crash が途中で切った delete を、 再配送と open の両方で埋める (#176)

**削除は 「tombstone は在るが行は生きている」 で固まってはいけない。**

delete の 3 経路 (`Engine::delete` / `remote_delete_apply` / WAL replay) はいずれも
**(1) tombstone 版数を書く → (2) 全 himo の cell を落とす → (3) live 登録を外す** の順で
流す。 SIGKILL が (1) と (2) の間、 あるいは (2) のループ途中で落ちると (1) だけが残る。

query 経路 (`entities_with_himo` / `Table::all()`) は tombstone を見ないので、 この行は
**アプリからは生きて見える** — 実地では 「消したファイルが復活する」 形になる。 しかも
3 経路とも 「本体除去は `set_tombstone_local` が `true` を返したときだけ」 と書かれていて、
LWW は同値 HLC を弾くので **同じ Delete が再配送 / replay されても本体除去に到達しない**。
判定と適用が bool 1 本に潰れていたのが根で、 **一度この形になると二度と直らなかった**。

実地 (実機の sync 構成の chaos soak / SIGKILL 混じり) では保全した peer store **3 本すべてに
1 件ずつ**在った。 生き残った cell が毎回 himo 宣言順ループの**接尾辞**になっており、
中断点がループ内であることが確認できている:

| 生き残った cell | 形 |
|---|---|
| 9 cell 全部 | PK も生きているのでアプリから見える行 = 亡霊ファイル |
| `size` / `mode` / `mtime` / `symlink_target` | 識別子が落ちた残骸。 `Table::all()` の母集団に入らないので監査からも見えず、 `entities.free` も走らないので slot を占有し続ける |

#### 変更

- `Engine::apply_delete_local()` を追加し、 delete 3 経路をここへ寄せた。 **判定 (LWW) と
  適用 (本体除去) を分ける** — 拒否するのは受信 HLC が既存 tombstone より**真に古い**ときだけで、
  それ以外 (新しい / 同値) は本体除去を必ず実行する = **冪等**。 再配送と WAL replay が
  修復経路になる
- `Engine::finish_interrupted_deletes()` を追加し、 **writer open のたびに** 「tombstone より
  古い cell が生きている entity」 を掃除する。 record が ring から落ちた後は再配送が来ないので、
  既に壊れた DB を直す道がこれしか無い。 直した件数は warning として stderr に出す
- 本体除去は **削除より真に新しい cell を残す** ようになった (削除後に作り直された行を、
  同じ Delete の再配送で巻き添えにしないため)。 版数不明 (`ZERO`) の cell は従来どおり消す —
  pre-v9 / oplog 無効の standalone write は版数を持たないので、 残すと delete が効かなくなる
- WAL replay の Delete 経路が `free_leaf_cell` を呼んでいなかった (Leaf payload の leak) のも
  同時に直った

順序 (tombstone 先行) は**変えていない**。 先に本体を消すと 「tombstone 無しで cell が半端」 な
窓ができ、 そこへ届いた古い tie が復活させうる。 crash 窓に残る形は冪等化と open sweep の
両方で埋まる。

#### 移行

手当て不要。 **既に壊れている DB は writer open で自動的に直る** (v9 の DB のみ — pre-v9 は
tombstone 版数が揮発なので対象外)。 実地で壊れていた store 3 本で、 open 時に 1 件ずつ
掃除されることを確認済み。

### 翻訳できない remote vocab id を cell に書かない

**翻訳できない remote の vocab id を cell に書かないようにした。** text (Tag/Leaf) の値は
`(author_peer, remote_vid) → local_vid` の写像を通してしか意味を持たないのに、 apply 経路
(`Syncer::apply_one` の `Tie` / `TieNamed`) は写像が無いとき **生値をそのまま書いていた**。

vid は author ローカルな番号なので、 生値は受信側の**無関係な文字列**を指す。 実地
(ファイル同期の消費側アプリ / mac ↔ Windows) では files table 15962 行のうち 12 行がこの経路で壊れた:

| 壊れた列 | 入っていた値 |
|---|---|
| `path` | 別の行の PK (`"{module_id} {path}"`) |
| `path` | mtime の 13 桁 epoch ms |
| `size` | mtime の 13 桁 epoch ms |
| `key` (PK) | blob の sha256 hex |
| `module_id` | 空文字 |

アプリ側はこれを信じて `outputs/win/ab7e38fa2b56d1f72ebb09f3623a91e7 myapp/<app>/…` という
化けた名前のディレクトリを disk に作っていた。

写像は受信済み `Vocab` op から組み立てる。 上の `.vocabmap` で再起動を跨いで残るようになったが、
`_sync_ops` ring の巻き込みで `Vocab` op 自体を取り逃した場合は依然として欠けうる。 `history_floor` を広告しない
transport では `history_truncated` も立たないので、 欠落は黙って通る。

#### 変更

- `Syncer::apply_one`: `Tie` / `TieNamed` の値翻訳を `try_translate_remote_vid` に変更。
  **未翻訳なら op を適用しない**。
- `SyncOutcome::dropped_vocab`: そうして捨てた op 数 (`ApplyResult::DroppedVocab`)。 `> 0` なら
  当該 cell は**古いまま** (壊れてはいない)。 caller は再 author / bootstrap で埋め直す。
  `dropped_unresolved` と**分けてある** — あちらは未知の foreign entity 宛 `Delete` などで
  正常系でも 0 にならない背景値を持つのに対し、 こちらは**定常 0 であるべき**値なので、
  合算すると警報の閾値が引けなくなる。

黙って壊すより、 書かずに数える方を選んだ。 PK bind 経路 (#141) は 0.17.0 で既に厳密版に
移していたので、 残っていた最後の生値 fallback がこれ。

### 0.19.0 / 0.20.0 の封印 (sync 用途)

**sync に参加する DB では 0.19.0 / 0.20.0 を使わないこと。** 0.21.0 (本 release) へ上げる。

理由は上の 2 つの欠陥そのものではなく、 **露出の仕方**にある。 上の 2 つは 0.19.0 より前から
在る (vocab 写像の永続先はどの版にも無く、 `advance_checkpoint(w.head())` は crate 分割期の
`538b943` / `3b3f38a` から在る)。 だが **v9 (per-cell version) を既定にした `b28446d` = 0.19.0
以降**、 crash 後の壊れ方が 「PK cell だけ落ちた行が残る」 形を取るようになり、 これは

- PK 引きに掛からない → アプリが同じ行をもう一度 insert → **同一 PK の entity が 2 つ**
- `Table::all()` は代表 column (= PK) を tie した entity しか列挙しないので、 **監査からも見えない**

という、 再 author では戻らない壊れ方になる。 実地の chaos soak (2 台 daemon / SIGKILL 混じり /
1800s / 4 seed) では v0.20.0 で PK 欠落行 3 件・PK 重複 2 seed、 本 release で 0 件・0 seed。

0.20.0 は加えて **v8 の既存 DB を writer open で自動的に v9 へ引き上げる** (`d8b287f`) ので、
対象が広い。 0.19.0 は新規作成分だけが v9 になる。

**0.18.3 以前が安全という意味ではない。** 同じ soak で 0.18.3 も 4 seed とも収束せず
(亡霊 57 / 内容不一致 24)、 PK 重複という次元で出なかっただけ。 sync を使うなら 0.21.0 へ。

tag は消していない (既存の pin / lock を壊さないため)。 0.19.0 / 0.20.0 の節にも同じ注意を
書いてある。


## 0.20.0 — 2026-08-21

> **⚠️ sync 用途では封印 (0.21.0 で修正)** — この版は v9 (per-cell version) が既定なので、
> crash 後に 「PK cell だけ落ちた行」 が残り、 同一 PK の entity が 2 つになる経路が露出する。
> 詳細と実測は 0.21.0 の 「0.19.0 / 0.20.0 の封印」 節。 sync に参加する DB は 0.21.0 へ。

**v8 以前の DB を writer open したときに、 自動で v9 領域を生やすようにした。** 手動作業は
不要。 0.19.0 で 「migration 不要」 としていた方針を **明示的に翻す**変更で、 既存 DB の
on-disk 状態が変わるため minor bump。

### なぜ方針を変えたか

0.19.0 の 「migration 不要」 は 「古い DB もそのまま動く」 という意味では正しかった。 だが版数
(= その cell がいつ書かれたか) を持たない DB は:

- LWW の判定材料が無いので **#154 / #160 の巻き戻りを抱えたまま**
- **anti-entropy (Phase 2) が効かない** — digest に載せる HLC が無い

つまり 「新機能の恩恵を受けられない DB が永久に残る」 構図だった。 DB としてデータを持って
いけないのは筋が悪いので、 自動移行に切り替えた。

### なぜ自動でよいか — 移行がほぼタダだから

request17 step 1 で **v9 領域を variable cluster の末尾に置き、 手前の region を 1 byte も
動かさない**設計にしてあった。 `cell_version` の真偽で変わるのは末尾に付く領域だけなので、
移行は:

1. ファイルを新しい `total_size` まで `ftruncate` で伸ばす
2. `H_CELL_VERSION = 1` を書いて header CRC を貼り直す

**データの移動が一切無い。** 100 GB の DB でもミリ秒。 version column の header 初期化すら
不要 (`ver_column_from_region` が lazy に `Column::init` する)。 #123 の vocab index migration
(`VIX2` 検出 → in-place、 「手動作業は不要」) と同じ方針。

### ⚠️ 移行しただけでは過去の巻き戻りは直らない

移行直後は **全 cell の版数が ZERO (= 版数不明)**。 A-1 の定義どおり 「不明 = 現状維持 =
何でも受け入れる」 なので、 各 cell が一度書かれて初めて版数が入り、 そこから守られる。

**移行は 「修正を有効化する」 ものであって 「過去に遡って直す」 ものではない。**
誤読されると危ないので test で明示的に固定してある
(`migration_alone_does_not_retroactively_protect_existing_cells`)。

**例外は削除の記録**: `.eidmap` sidecar が foreign entity の tombstone HLC を既に永続化して
おり、 その読み込みが `set_tombstone_local` を通るので、 生えたばかりの tombstone column に
自動で載る。 版数と違って移行前の情報が残っている唯一の軸なので、 ここだけは移行直後から
効く。

### ⚠️ apparent size が ~3.6 倍になる

開いた瞬間にファイルが伸びる (既定 capacity で 24 GB → 85 GB 相当)。 **物理消費は変わらない**
(sparse) が:

- `ls -l` の数字は跳ねる
- apparent で数えるバックアップツール (`--sparse` 無しの `rsync` / Time Machine) には効く
- **#167 (ディスク満杯 = SIGBUS) と組み合わさると危険**。 伸ばせなかった場合は warn を出して
  v8 のまま開くが、 **伸ばせた後に書き込みで埋まると SIGBUS**

0.19.0 の README に書いた 「空きは apparent size ぶんを見込むこと」 がそのまま効く。
DB を copy する必要がある場合は `enchudb_engine::copy_sparse` を使うこと。

### 実装ノート

- **mmap を張る前**に実行する (ファイルを伸ばすので、 先に map すると古いサイズで固定される)
- **先にファイルを伸ばしてから flag を立てる**。 逆順だと 「flag だけ立って領域が無い」 DB が
  crash で残り、 次の open が file 末尾の外を触る。 伸ばすだけなら中断しても 「末尾に穴が
  増えた v8 DB」 にしかならず無害
- **readonly open は移行しない** (共有 mmap を書かない契約)。 readonly consumer から見える
  DB は writer が一度開くまで v8 のまま
- header CRC / field sanity が通らない DB は移行せず素通しする (ここで新しい失敗モードを
  作らない)。 移行自体が失敗しても warn を出して v8 のまま開く

### Changed

- `pre_v9_db_opens_and_behaves_as_before` → `pre_v9_db_opens_and_migrates_without_touching_the_data`
  に書き直し。 A-1 は **cell の粒度では維持**されている (移行しても既存 cell の版数は ZERO の
  ままで古い record を弾かない)。 変わったのは 「領域を生やすかどうか」 だけ

### 検証

回帰テスト 7 本。 falsify 2 通り:

| 無効化したもの | 結果 |
|---|---|
| migration 呼び | 3 本 FAILED |
| ファイルを伸ばす処理 (= flag だけ立てる) | 4 本 FAILED — **open 自体が失敗** (= 順序の担保が効いている) |

5 crate 全 green (exit 0 / 85 binary)、 clippy 新規指摘なし、 Windows target の cfg エラーなし。

## 0.19.0 — 2026-08-17

> **⚠️ sync 用途では封印 (0.21.0 で修正)** — この版は v9 (per-cell version) が既定なので、
> crash 後に 「PK cell だけ落ちた行」 が残り、 同一 PK の entity が 2 つになる経路が露出する。
> 詳細と実測は 0.21.0 の 「0.19.0 / 0.20.0 の封印」 節。 sync に参加する DB は 0.21.0 へ。

**LWW の真実を、 配送バッファ依存の揮発 HashMap から storage へ移した (request17 Phase 1)。**
削除や上書きの版数が per-cell の column として本体に載るようになり、 reopen しても
配送履歴が reclaim されても失われない。 判定は `set_cell` 1 本に集約したので、 呼び忘れで
黙って壊れる構造も無くなった。 **on-disk format は v8 → v9**、 migration 不要だが
**version stamp は一方通行** (下記)。

### ⚠️ Migration — 先に読むこと

**v8 以前の DB を 0.19.0 の writer で open すると、 version stamp が 9 に上がり、
0.18.x 以前の binary では開けなくなる。** layout そのものは 1 byte も変わらない
(v9 領域は header flag で gate されている) ので migration 作業は不要だが、 **戻れない**。

- **consumer を全部 rebuild してから本番 DB に触ること** (CLI / サーバ / 別 process の readonly reader /
  負荷 harness のすべて)。 readonly consumer も含む
- 試すときは本番 DB を直接開かず、 `Engine::snapshot_export` か
  `enchudb_engine::copy_sparse` で隔離コピーを取ってから
- 既存の v8 DB は **v9 領域を持たない**ままなので、 per-cell 版数の恩恵は
  作り直すまで得られない (A-1: 「版数不明 = 現状維持」)。 壊れはしない

`.eidmap` sidecar も v2 → v3。 reader は v1 / v2 / v3 すべて読める。

### Added

- **per-cell version column + tombstone column (file format v9)** — 各 cell の HLC を
  生 16B で eid 空間の column に持つ。 variable cluster の末尾に置いたので v8 以前の
  領域は 1 byte も動かない
- `Engine::set_cell` / `clear_cell` / `set_tombstone` / `cell_hlc` / `tombstone_hlc` /
  `has_cell_version` — 値と版数を不可分に書く API
- `OpLog::append_with_hlc` / `mint_hlc` / `append_at_hlc` / `append_many_with_hlcs` /
  `observe_hlc` — HLC の採番責務を呼び出し側に開いた
- **`enchudb_engine::copy_sparse`** — 穴を維持したままファイルを copy する
  (`SEEK_DATA` / `SEEK_HOLE`)。 バックアップを自前で取る場合はこれを使う

### Fixed — ローカル write が LWW に参加しない (#154 / #160)

版数を記録するのが受信経路だけだったので、 ローカルで書いた値には版数が付かず、
古い remote record に負けて巻き戻ることがあった。 ローカル write (同期 / async /
WAL replay) も版数を書くようにし、 判定を engine の `set_cell` 内側 1 本に集約した。
再現テスト `local_write_lww_gap.rs` は `#[ignore]` を外して green。

**この修正は v9 を有効化する前から効く** — 版数の置き場を v9 column と pre-v9 の揮発
`HlcStore` に振り分ける形にしたので、 既存 DB でもローカル write の穴は閉じる。

### Fixed — tombstone が reopen + reclaim で消える (#140 の一部)

削除の版数が揮発 `HlcStore` にしか無く、 その再構築が配送バッファの walk に依存して
いた。 「再起動」 + 「配送バッファが reclaim 済み」 が揃うと tombstone が消え、 古い Tie の
再配送で削除済み entity が復活していた。 v9 で tombstone を column に永続化。

**#140 の本体 (cursor 喪失 / 履歴 reclaim 後に差分で追いつけない) は未解決**で、
anti-entropy (Phase 2) 待ち。 今回閉じたのは 「tombstone が消える」 側だけ。

### Fixed — 再利用 slot が前の住人の状態を引き継ぐ (#166)

版数 / tombstone / 翻訳写像はすべて **local slot** で index されるのに、 slot は削除後に
free list へ戻って別の entity に払い出される。 3 つとも引き継がれていた。

- **版数 / tombstone** — 払い出し口 2 つ (`entity_in` の再利用枝 / `EntitySet` の free
  stack) で落とす。 v9 の column と pre-v9 の `HlcStore` の両方
- **翻訳写像 (#166)** — `EidTranslator::remove_local` を追加。 これが無いと **削除済み
  foreign entity 宛の record が、 slot を引き継いだ無関係な entity に書き込まれる**
  (silent な cross-entity 破壊)。 master から続いていた穴で、 request17 とは独立
- 写像を消すだけだと 「破壊」 が 「削除済み entity の復活」 に化けるので、 削除版数を
  `(peer, foreign_local) -> Hlc` へ退避し、 同じ identity に新しい slot を払い出すときに
  書き戻す。 **tombstone を slot の寿命から切り離した** (`.eidmap` v3)

`EidTranslator::get_or_insert_with` が写像の write lock を保持したまま alloc を呼ぶ
設計だったので、 上記の経路で self-deadlock する。 直列化を専用 lock に移した。

### Fixed — Linux で snapshot が apparent size 全量を物理化する

`std::fs::copy` は macOS では穴を維持する (clonefile) が、 **Linux では 0 で埋めて実際に
書き出す**。 公開 API の `Engine::snapshot_export` がこれを使っていたため、 既定 capacity の
DB の snapshot が Linux で **24 GB の実書き込み**になっていた (実測: 8 GB の穴だけファイルで
macOS 0.0003 秒 / 0 MB に対し Linux 8.09 秒 / 8192 MB)。

`copy_sparse` に差し替え。 CI (ubuntu) が `No space left on device` で runner ごと落ちて
いたのも同じ原因だった (`/tmp` ピーク 20 GB 使い切り → **110 MB**)。

### Changed — 性能

`examples/write_ceiling_bench` (1M ties、 drain M/s):

| writers | 0.18.3 | 0.19.0 |
|---|---|---|
| 1 | 7.8 | **5.1** |
| 2 | 4.3 | 5.5 |
| 4 | 3.2 | **5.0** |
| 8 | 2.5 | **4.3** |

増減はすべて HLC 採番の直列化 lock に由来する。 producer を直列化した副作用で
ArrayQueue の CAS 競合が減り multi-writer が伸びる一方、 **単一 writer は −35%**。
採番順の保証 (= transport が HLC 順に並べ替えるため、 崩すと依存 record が受信側で
逆転する) を取って lock を残している。 取り戻す案は Phase 2/3 で再検討。

### Changed — 容量

既定 create (max_entities 16M / max_himos 256) の **apparent** size が 23.8 GB → 85.1 GB。
sparse なので **物理消費は不変** (数百 KB) だが、 apparent で数えるツールには効く。
気になる用途は `create_growable_*` か、 小さい `max_entities` を使うこと。

### Known limitation — ディスク満杯が SIGBUS になる (#167)

書き込みは `mmap` 経由なので、 穴に block を割り当てられない (`ENOSPC`) 時に errno を
返す先が無く **SIGBUS でプロセスごと落ちる**。 `Result` で受けられない。 `create` は
`set_len` するだけなので作成時点では必ず成功し、 落ちるのは後で書いた時。

**空きは apparent size ぶんを見込むこと。** 「`df` に空きがある」 は安全を意味しない。
0.19.0 では README と `enchudb-engine` の module doc に注意書きを入れただけで、
signal をエラーに変える対応は未着手。

### 積み残し (Phase 2 / 3)

- **#140 の本体** — cursor 喪失 / 履歴 reclaim 後の追いつけなさは anti-entropy 待ち
- 検知系 (`history_floor` / `sync_history_reclaimed` / `SyncOutcome::history_truncated`)
  の撤去
- `mmap_ahead_of_wal_silent_sync_loss` / `replica_syncs_from_origin_via_syncer` は
  `#[ignore]` のまま

## 0.18.3 — 2026-08-14

**0.18.2 の Known limitation (#149) の根治と、 それに伴って露出した sync 事故 2 件の修正。**
ack を呼ぶ主体がいない relay / gateway 経路でも reclaim が回るようになり、 WAL 満杯で
自己修復不能になる経路と、 reopen で LWW 記憶が消えて行が巻き戻る経路を塞いだ。
on-disk format は v8 のまま不変、 公開 API は追加のみ、 migration 不要。

### Fixed — ack が来ない経路で watermark が 0 固定になり ring が永久に空かない (#149)

0.18.2 の Known limitation (「ack が一切来ない構成では WAL が畳まれず full に至る」) の根治。

- `Engine::ack_sync_up_to_hlc` (新規 public): pull cursor (HLC) を consumed_lsn に写す。
  pull 済み = 到達証明なので、 ack エンドポイントを持たない relay / gateway 経路でも
  reclaim が回る
- `sync_watermark` から**自分自身の peer row を除外**。 自 peer の古い ack 残骸が
  watermark を固定し、 reclaim が一度も回らない状態を作っていた
- ack するのは**実在を確認した生存 row の lsn** であって bridge 先端
  (`current_sync_lsn`) ではない。 先端まで ack すると、 生存 row の snapshot を取った
  後に bridge が append した record — cursor より新しい = **まだ pull されていない
  record** — まで「消化済み」と記録され、 `reclaim_sync_ops` が peer に届く前に
  回収してしまう (失うと再著者でしか復旧しない)。 成立条件は「相手が追いついている
  状態で ack した最中に append が入る」 = 追いついた直後に burst が始まる瞬間

実測: 過去の誤 ack 残骸 (consumed_lsn=25099) で固定されていた store で 24,575 行を解放、
バックログ 2.4 万 record の bridge と blob 転送が再開。

**検証**: `crates/enchudb-engine/tests/ack_by_hlc.rs` に回帰 2 本 (写像の境界 = 中間 /
先端 / 証明なし、 および並行 bridge 下で未 pull record を ack しないこと)。 後者は engine の
consumer が 1ms 周期 + 実測数十 ms 遅れでまとめて流すため素の並行 write では窓を踏めず、
生存 row 5000 (snapshot 走査を ms オーダーにする) + `transfer_oplog_to_sync_ops` の直接
駆動で窓に当てている。 先端 ack に戻すと `acked=5004` (cursor より新しい record を ack)
で FAIL することを確認済み。

### Fixed — WAL 満杯で commit group の tail が孤児化し自己修復不能になる

commit group の途中で WAL が「Commit 1 個すら append できない」満杯に達すると、 閉じの
Commit が書けず tail が永久に未 commit のまま残る。 `committed_end < head` が固定されて
`wal_fold_safe` が恒久 false になり、 fold 不能 → 以後の append 全滅 (consumer が無音 drop)
→ 新規変更が sync から永久欠落 → reopen のたび旧 backlog だけを全量再 bridge、 という
自己修復不能の brick になっていた (実運用で発現: ring 満杯の backpressure 中に大量登録
burst が WAL を埋め切った)。

- `OpLog::append_dead()` (最小 record も入らない満杯か) / `free_bytes()` (新規 public)
- `wal_fold_safe` に「append_dead かつ committed 読み残しなし」の例外を追加。 その tail は
  今後 commit され得ず recovery からも sync からも不可視なので畳んでよい。 余裕のある
  書きかけ group の保護 (畳まない) は従来どおり
- consumer の WAL append 失敗を warn-once で可視化 (無音 drop が今回の障害を数時間
  観測不能にした) + 失敗 batch を append 数に計上しない

**検証**: `crates/enchudb-engine/tests/wal_full_fold.rs` に回帰 3 本。 fold 例外を外すと
恒久ブロックの assert で FAIL することを確認済み。

### Fixed — hydrate が WAL fold 済み record を見ず reopen で LWW 記憶が消える (#154)

`HlcStore` (LWW の記憶) は in-memory で、 `Syncer::new` の `hydrate_hlc_store` は engine WAL
しか歩かない。 #150 の fold ゲート以降「bridge 済み record を WAL から fold する」のは正当な
挙動になったが、 fold された record の HLC が reopen 後の hydrate で復元されない。 その状態で
cursor を持たない caller が `Hlc::ZERO` から pull すると、 相手 ring の陳腐 record が「未知」と
判定されて再 apply され、 **ローカルのより新しい行が古い値へ巻き戻る** (tombstone の記憶も
消えるので削除済み entity の復活もあり得る)。 実機発現。

- `hydrate_hlc_store` が WAL に加えて `_sync_ops` (bridge 先、 永続) も歩く。 fold で WAL から
  消えた record の HLC はそこに残っている
- eid は必ず `resolve_remote_eid_existing` を通す。 `_sync_ops` の record は逆写像で元 owner の
  世界番号に宛名が書き戻されている (request10 / #76) ため、 生の eid を key にすると apply 側
  (= local eid で lookup) と一致せず、 hydrate したのに LWW が効かない silent な取りこぼしになる
- 2 source を merge するので `force_set` → `try_set` (monotonic max) に変更

**検証**: `crates/enchudb-sync/tests/issue154_hydrate_after_fold.rs` に回帰 1 本。
`_sync_ops` 走査を外した場合と eid 翻訳を外した場合の**両方で FAIL する**ことを確認済み。

**既知の残ギャップ**: `_sync_ops` の row は ack 後に reclaim されるため、 reclaim 済み record の
HLC は依然どこにも残らない。 完全な健全性には `HlcStore` 自体の永続化 (hlc_store.rs doc の
"Phase D") が要る。 本 release は #154 の主経路 (fold 済み record) を塞ぐところまで。

なお `ack_sync_up_to_hlc` の HLC → lsn 変換は、 **`_sync_ops` 内で lsn と HLC が単調**
(自 WAL の bridge 順) であることを前提にしている。 gossip の relayed append で foreign HLC が
混ざる構成では降順走査が早期に打ち切られ、 安全側 (小さめ) の lsn に落ちる — 過剰 reclaim は
しない。

### Docs

- README を日本語から英語へ全面書き換え (内容・構成は据え置き、 訳のみ)

## 0.18.2 — 2026-08-11

**reopen した store で oplog→sync bridge が恒久停止する事故の修正 (#150)。** relay 型経路
(ack 無し) で `_sync_ops` ring を一周以上使った store を**再起動**すると、 以後の全変更が
sync から無言で欠落していた。 on-disk format は v8 のまま不変、 公開 API は追加のみ、
migration 不要。

### Fixed — reclaim 済み slot が reopen で失われ bridge が全停止する (#150)

**症状**: ring を使い切った store をプロセス再起動すると、 以後のローカル変更が一切
配布されない。 `publish` は毎周回「配った」と報告し続けるため、 外からは正常に見える。

**原因** (独立した 3 欠陥の合成):

1. `free_locals` (reclaim で空けた slot の reservoir) が in-memory のみで reopen で消える。
   `next_local` は sidecar で永続化されて range 端に居るため、 reopen 後の
   `entity_in("_sync_ops")` は**穴だらけなのに恒久 Err** になる
2. `transfer_oplog_to_sync_ops` が満杯時に cursor を `committed_end` へ進めて record を
   破棄していたため、 1 の状態では**全 batch が毎回丸ごと破棄**される
3. 0.18.1 で WAL fold のゲートが「sync は `_sync_ops` 経由で ring を直接読まない」という
   誤った前提で撤去されていた。 bridge (`transfer_oplog_to_sync_ops`) 自体が ring の
   reader なので、 fold が未 bridge 領域ごと畳んで record の現物を消していた

**修正**:

- `entity_in`: 枯渇時に EntitySet の liveness から `free_locals` を一度再構築する self-heal。
  既に毒された store も次の書き込みで自動修復される
- `transfer_oplog_to_sync_ops`: 満杯時は cursor を**進めず** retry (backpressure)。
  rate-limited warn で可視化
- `Engine::wal_fold_safe()` (新規 public): bridge 未読領域が残る間は `try_reset` しない

**検証**: `crates/enchudb-engine/tests/sync_ops_freelist_reopen.rs` に回帰 2 本。 いずれも
修正を無効化すると FAIL することを確認済み (self-heal 無効化で `lsn 637 → 637` 凍結、
backpressure 無効化で「ring を空けても待機 record が bridge されない」)。

### Fixed — 満杯 backpressure が backlog > ring 容量で進行不能になる (#152)

上記の backpressure を「cursor を一切進めない retry」で実装すると、 未転送 backlog が
`_sync_ops` の ring 容量を超えたときに**永久に前進しない**。 毎周回「先頭 K 件を挿入 →
K+1 件目で満杯 → cursor 据置」を繰り返すだけで、 K+1 件目に到達しない。 `next_sync_lsn` は
挿入のたびに増えるので外形上は「毎周 K 件配っている」= 正常に見えるのが厄介。
実測 (ring 508 / backlog 1281) で 12 周回しても末尾 marker は一度も bridge されなかった。

**修正**: 処理し切った record の**終端 offset まで cursor を進める** (partial advance)。
各 record はちょうど 1 回だけ挿入され、 重複も損失も進行不能も無い。 ring が空けば必ず
続きから再開する。

- `OpLog::iter_committed_from_with_offsets` (新規 public): `(Record, その record の終端
  offset)` の組を返す。 group の途中を指す offset から再開しても取りこぼさない
  (`out` に入る record は必ず Commit で閉じられた group の一員なので、 再 scan は残りを
  読んでからその Commit に到達して flush する)
- `transfer_oplog_to_sync_ops`: 挿入した record も skip した record も「処理し切った」
  として cursor を進める。 満杯で打ち切ったときはそこまでを store
- 併せて `count` の off-by-one を修正 (挿入できなかった record を転送数に数えていた)

**検証**: `crates/enchudb-engine/tests/sync_ops_backlog_drain.rs` に回帰 1 本
(backlog ~1280 > ring ~508 で末尾 marker が届くこと)。 partial advance を無効化すると
FAIL することを確認済み。

### Known limitation — ack が一切来ない構成では WAL が畳まれず full に至る (#149)

> **→ 0.18.3 で解消済み** (`Engine::ack_sync_up_to_hlc` により pull cursor を到達証明として
> reclaim が回る)。 以下は 0.18.2 時点の状況。

backpressure の必然として、 **ack を呼ぶ主体がいない構成** (HttpRelay / gateway 越しの
publish / pull のみ) では ring が永久に空かないため bridge が止まり続ける。 その間は
`wal_fold_safe()` が false のままなので WAL も畳まれず、 容量到達で `append` が drop
され始める (rate-limited warn あり、 ローカル store は無傷だが oplog record は消えるため
その変更は恒久的に同期不能)。

実測: ack 無しで書き続けると `wal_fold_safe=false` のまま `WAL full — append dropped`。
一方 **ack が回っていれば `wal_fold_safe=true` を保ち WAL は正常に畳まれる** (20 周回
確認済み) ので、 通常運用に影響は無い。

根治は #149 の「pull 経路を ack として扱う口」。 それまでは publish 成功後に自分の
peer_id で self-ack する回避策 (#149 に記載) を併用すること。

## 0.18.1 — 2026-08-10

**0.17.0 で入った PK bind のリグレッション修正 (#147)。 0.17.0 / 0.18.0 を使っている構成は
即座に上げること** — 別のキー同士が誤って束ねられ、 **既存 row のキーが上書きされて消える**。
engine の on-disk format は v8 のまま不変、 公開 API は追加のみ、 migration 不要。

### Fixed — PK bind が未翻訳の生 vid で lookup して無関係な row へ誤 bind する (#147)

0.17.0 で入れた PK bind pass (#141) のリグレッション。

**症状**: 実機 2 台 (fresh store 同士) で、 片側が新規 row を作ると相手に届かず、 代わりに
**無関係な既存 row が消えて scan が復活させる**「1 written, 1 removed」の恒久チャーン
ループになる。

**原因**: bind pass の lookup が `translate_remote_vid` を使っていたが、 この関数は mapping
未登録時に **author ローカルな生 vid をそのまま返す** fallback を持つ。 新規文字列の
`Vocab` record は同 batch 内でまだ適用されていないため mapping が無く、 生 vid のまま
`query_by_id` していた。 vid は peer ローカルの連番なので、 **fresh store 同士は intern 順が
対称でほぼ必ず数値衝突する** — 発症は事実上必然だった (「flake っぽい」に見えていたのは
vid 割当タイミング依存のため)。

**修正**:

- `Engine::try_translate_remote_vid` (Option 版、 fallback で生値を返さない) と
  `Engine::vocab_id_bytes` を追加
- bind pass は未翻訳なら **同 batch 内の `Vocab` record の bytes → local vocab 照合** に
  切り替える。 bytes ごと未知なら **bind しない** — その PK 文字列を持つ既存 row は
  存在し得ないので、 通常の払い出しが正しい

#141 の本来の収束 (同一キーの独立作成が 1 row になる) は保たれている。

### 検証 (0.18.1)

- `cargo test --workspace --no-fail-fast` (macOS) — **902 passed / 0 failed / 32 ignored**
- CI (ubuntu) — clippy / miri / loom / test すべて success
- **反証済み**: 修正を 0.17.0 相当に戻すと新規回帰テスト
  `different_pk_with_colliding_vid_numbers_stay_separate` が
  「A 自身のキーが 0 row に潰れる」で確実に落ちる
- 下流のファイル同期アプリのフルスイート **86 / 0**。 0.17.0 で 46 秒 timeout していた
  `symmetric_sync` が 3 連続 9 秒で安定 pass

### 影響範囲

- **0.17.0 / 0.18.0 のみ**。 PK bind pass は 0.17.0 で導入したので、 0.16.1 以前は
  この誤 bind 自体が起きない
- PK を宣言した table を p2p sync している構成が対象

## 0.18.0 — 2026-08-10

**reclaim で落ちた履歴を黙って部分適用しなくなった (#140 Phase 1)。** engine の on-disk
format は v8 のまま不変、 MSRV も 1.89 据え置き、 migration 不要。 ただし
**`SyncOutcome` に public field 追加** と **`pull_once` の挙動変更**を含むため minor。

**この release だけでは HTTP 経路には効かない。** 下記「残り」を参照。

### Fixed — 差分で追いつけない peer に部分履歴を配っていた (#140 Phase 1)

`_sync_ops` は ring buffer で、 `lsn < sync_watermark()` (= **登録済み**全 peer が
consume した境界) の row は reclaim される。 未登録の新規 peer や長期オフラインの peer は
watermark を押さえないので、 **自分が必要とする履歴が先に落ちる**。 それでも pull は成功
扱いで返っていたため、 peer は不完全な store を持ったまま同期済みだと信じていた。

実測 (`tests/issue140_history_truncation.rs`):

```
A の live state = 1 row
B の pull 結果  = SyncOutcome { received: 1, applied: 0, skipped: 1, ... }
B の最終状態    = 0 row  → エラーも警告も無く「同期成功」
```

**修正**: 配れる履歴の下限を publisher が広告し、 puller は cursor がそれより古ければ
**records を一切適用せず** truncation を通知する。 部分履歴を黙って適用するのをやめ、
Kafka の `OffsetOutOfRange` と同じ「差分では追いつけないので bootstrap し直せ」を明示する
形にした。

| 層 | 変更 |
|---|---|
| engine | `sync_history_reclaimed()` / `min_sync_ops_lsn()` を追加 |
| transport | `set_history_floor` / `history_floor` を trait に追加 (default は no-op / None) |
| sync | `publish_since` が floor を広告、 `pull_once` が `SyncOutcome::history_truncated` を返す |

判定は **`_sync_ops` の内容から導出**できるので新規の永続化は不要。 lsn は 1 始まりなので
「生存 row の最小 lsn > 1」 または 「row 空 + publish 実績あり」 で reclaim 済みと判定できる。
`next_sync_lsn` は open 時に `_sync_ops` / `_sync_peers.consumed_lsn` から rehydrate される
ため、 reopen をまたいでも成立する。

#### #140 本文の経路記述を実測で訂正

再現を作る過程で、 issue 本文の記述が実測と食い違うことが分かった (issue にもコメント済み):

- 本文は「16MiB の oplog リング一周で tombstone が脱落」だが、 consumer thread は
  `try_reset()` の **前に** `transfer_oplog_to_sync_ops()` を流し切るので、 oplog の
  巻き戻しでは失われない。 実際の retention 境界は **`_sync_ops` の reclaim**
- reclaim は `lsn` 昇順 (= 古い順) に落とすので、 素の「作成 → 削除 → reclaim」では
  **作成 record が先に落ちる**。 本文の「作成 record はあるが削除 record が無い」並びには
  素の手順ではならない。 あの並びは #141 のチャーンループ (同一 PK の重複を作り続ける) が
  生成源だった可能性が高く、 0.17.0 の #141 修正で主要な生成源は塞がっている

### Breaking

- `SyncOutcome` に public field `history_truncated: bool` を追加。 `#[non_exhaustive]` では
  ないので **struct literal で構築しているコードは影響を受ける** (`..Default::default()` を
  使っていれば無影響)
- `pull_once` は truncation を検知したとき **records を適用せずに返る**。 従来は部分履歴を
  そのまま適用していた
- `Transport` trait の追加メソッドは default 実装付きなので、 **既存の実装者は無改修**

### Known limitation — 残り (bootstrap-first の Phase 2/3)

1. **HTTP transport への floor 伝搬が未実装**。 `Transport` trait の default が `None` を
   返すため、 **HTTP 経路では検知が働かない**。 下流の消費側アプリに効かせるにはこれが要る
2. `GET /bootstrap` を初回 full-sync の正規経路に昇格させる Syncer フロー
3. 同アプリ側のペアリング経路改修 (`/bootstrap` を未使用、 cursor 0 pull のみ)

### 検証 (0.18.0)

- `cargo test --workspace --no-fail-fast` (macOS) — **901 passed / 0 failed / 32 ignored**
- CI (ubuntu) — clippy / miri / loom / test すべて success
- **反証済み**: `history_floor` の参照を無効化すると新規テストが確実に落ちる。 また
  「この筋書きでは truncation が必ず通知される」ことも明示的に assert している
  (最初に書いた亡霊化テストが vacuous pass だったため)

## 0.17.0 — 2026-08-10

**cross-author sync のデータ破損修正 (#141)。 PK を宣言した table を p2p sync している
構成は上げること。** engine の on-disk format は v8 のまま不変、 MSRV も 1.89 据え置き、
既存の公開 API に変更なし (追加のみ)。 `.tables` sidecar は後方・前方互換のまま拡張した
ので migration 不要 — 依存を更新するだけで上がれる。

public API の追加と sidecar の拡張を含むため、 方針どおり patch ではなく minor。

### Fixed — 同一 PK の entity が cross-author apply で二重払い出しされる (#141)

2 台が**同じ自然キーの row を独立に作って**から相互 sync すると、 同一 PK の entity が
author ごとに二重化していた。 実測 (下流のファイル同期アプリ) では 1 table 内 2,358 entity 中
**788 個が同一キー文字列の重複**。 二次被害が本体で、 2 つの entity が同じ外部状態を
取り合う**恒久チャーンループ** → 数時間で DB 1.7 GB / oplog リング一周 → #140 の
tombstone 消失 (削除済み entity の亡霊復活) まで連鎖していた。

原因は `Syncer::apply_one` → `Engine::resolve_remote_eid` が `(author, remote_eid)` 写像
だけで解決し、 初見の remote_eid には `alloc_translated_local` で**無条件に新規 eid を
払い出す**こと。 適用先 table に同じ PK の既存 row が居ても束ねない。

根っこは **engine が PK を知らなかった**こと。 PK は schema 層
(`TableBuilder::primary_key`) の概念で、 `enchudb-sync` と `enchudb-schema` は兄弟 crate
なので apply 側から見えない。

**修正**: PK を engine へ降ろし、 apply 前に PK で既存 entity へ束ねる。

| 層 | 変更 |
|---|---|
| engine | `TableDef.pk_himo` + `set_table_pk` / `table_pk_himo` / `is_pk_himo` / `bind_remote_eid` を追加 |
| schema | `TableBuilder::build()` が `primary_key()` 指定時に PK himo を engine へ降ろす |
| sync | `apply_records` 冒頭に **PK bind pass** — batch 内の PK himo Tie を先に走査し、 その PK 値を既に持つ local entity が居れば写像をそこへ固定 |

以降 `resolve_remote_eid` は払い出さずその entity を返すので、 LWW が himo 単位で通常
どおり効いて 1 row に収束する。

**`.tables` sidecar は version 1 のまま**。 PK は全 table を書き切った後ろの optional
trailer (`PKS1` block) として永続化する。 table のデコードは `table_count` 回で終わって
残りを読まないので、 **0.17.0 以前のバイナリはこの block を無視して従来どおり開ける**
(PK が落ちて PK-aware apply が効かなくなるだけ)。 version を 2 に上げると旧バイナリが
`unsupported version` で開けなくなり、 同じ DB を旧 enchudb で開く別プロセスを巻き込む
ため採らなかった。 PK を持たない DB では出力が 1 byte も変わらない。

#### Known limitation — 本 release だけでは直りきらない

- bind できるのは **PK Tie が同じ batch に含まれる場合のみ**。 1 row の insert は
  1 commit = 同 batch なので実運用の主経路は塞がるが、 PK Tie と非 PK Tie が別 batch に
  分かれ非 PK 側が先に届くと束ね損なう
- **既に二重化した store の修復パスは未実装**。 上げても既存の重複は解消しないので、
  修復ツールか apply 時の遅延統合が別途要る (#141 に残作業として記載)

### Fixed — feature gate で 3 ヶ月死んでいた integration test 20 file を復活 (#138)

`tests/` 29 file 中 **20 file** が存在しない feature (`v27` / `v32` / `v33`) の
`#![cfg(...)]` で丸ごと無効化されており、 2026-05-12 の `1f37678`「v## feature flag を
全廃」以降**コンパイルすらされていなかった** (src/ の 223 cfg site は inline 化されたが
`tests/` が対象外だった)。 #138 は 1 file の話として起票されていたが実スコープは 20 file。

**workspace: 729 passed → 900 passed / 0 failed / 32 ignored。**

とくに **HTTP transport の E2E 4 本が実際に走るようになった** — 0.16.1 で直した #137
(relay の途中切断) が長期間見つからなかった一因。

復活の過程で、 sync 系テストの前提が 3 つ変わっていたことが判明した (いずれも
0.8.0〜β-light の意図的な仕様変更):

- **named table 必須** — `enable_sync_tables()` が `define_table` を呼ぶため anonymous
  table が閉じ `entity()` が panic。 さらに anonymous のままだと受信 op の foreign eid を
  確保する先が無く apply が丸ごと skip される (#9)
- **cross-peer read は翻訳経由** (#9) — 送信側 eid のままでは読めない
- **`_sync_ops` への転送** (0.8.0) — background 転送待ちだと `publish_since` が空振りする

現行仕様と食い違っていた 3 test は、 assert を黙って緩めず機構を doc comment に書いて
`#[ignore]` で可視化した (replica mode と #9 翻訳の非互換 / oplog ring は session を
またぐ audit log ではない件)。

### Fixed — テストの timing 依存を除去

`issue9_foreign_eid_collision` が `_sync_ops` への非同期 bridge を 300 ms の sleep で
待っており、 復活した 168 test で並列実行の負荷が上がった結果 `publish_since` が 0 件に
なって落ちるようになった。 sleep 4 箇所を決定的な `transfer_oplog_to_sync_ops()` に
置換。 同種の sleep 依存は他 file にも残っている (別途対応)。

### 検証 (0.17.0)

- `cargo test --workspace --no-fail-fast` (macOS) — **900 passed / 0 failed / 32 ignored**
  (0.16.1 の 729 + 復活 168 + #141 新規 3)
- CI (ubuntu) — clippy / miri / loom / test すべて success
- #141 の修正は **反証済み**: PK bind pass を無効化すると最小再現が確実に 2 row で落ちる

## 0.16.1 — 2026-08-09

**HTTP relay 経由の sync が数 MB 規模で無音のまま失敗する問題の修正 (#137)。**
`enchudb-transport` の `HttpRelay` を使う構成 (特に macOS / Windows) は上げること。
engine の on-disk format は不変 (v8 のまま)、公開 API 変更なし、MSRV も 1.89 のまま、
migration 不要 — 依存を更新するだけで上がれる。

### Fixed — HTTP relay の大きな応答が途中切断される (#137)

`HttpRelay` の応答が socket 送信バッファ (loopback で数百 KB) を超えると、
**Content-Length より短い body のまま接続が閉じる**。読み手が遅いほど確実に起きる。

下流のファイル同期アプリ (Mac ↔ Windows folder sync) では、片端の WAL が 4.7 MB に育った時点で
相手の「cursor 0 からの初回フル pull」が**ほぼ毎回** (実測 10 回中 8 回) 途中切断され、
pull クライアントが失敗を空 batch に落とすため **cursor が永遠に 0 のまま 1 件も同期
しない**という形で発現した。エラーログも出ないので無音の停止に見える。

原因は `start_inner` が accept 検出のため listener を `set_nonblocking(true)` にして
いること。**BSD/macOS と Windows では accept した接続 socket がこのフラグを継承する**
(Linux は継承しない)。そのまま `write_all` すると送信バッファが埋まった時点で
`WouldBlock` がエラー扱いになり、`?` でハンドラが即死して接続が閉じる。

**修正**: `handle_connection` 冒頭で `stream.set_nonblocking(false)` に戻す。read 側の
ハング防止は既存の `set_read_timeout` (10s) / `set_write_timeout` (30s) がそのまま担う。
`ws.rs` は accept 後に同じ対処を済ませており、**`http.rs` だけ取り残されていた**。

**影響範囲**: `HttpRelay` を使う全バージョン。Linux では accept が O_NONBLOCK を継承
しないため発生しない (裏を返すと、この回帰テストは Linux では fix を戻しても通る)。

回帰テストは `crates/enchudb-transport/tests/relay_large_response.rs` — 8 MB の record を
relay に積み、「request 送信後 500 ms 読まない遅い読み手」で `/pull` を受けて、body の
実長 == Content-Length を assert する。修正を戻すと確実に落ちる (切断時 327 KB / 8.4 MB)。

### Known limitation — CI がこの回帰を守れていない

`.github/workflows/ci.yml` の test job は `enchudb-oplog` / `-engine` / `-schema` /
`-sql` / `-sync` の 5 crate しか回しておらず、**`enchudb-transport` は CI 対象外**。
加えて runner が `ubuntu-latest` 単独のため、対象に加えても本件は Linux では再現せず
ガードにならない。CI の crate 追加と macOS runner の追加は別途対応する。

同様に、`tests/` 直下の **11 ファイルが存在しない feature `v32` の gate で丸ごと無効化
されている** (`v32_http_transport.rs` / `crdt_and_chaos.rs` / `change_listener.rs` /
`shard_routing.rs` ほか)。HTTP transport の E2E が一度も走っていないことが、本件が
生き延びた一因。蘇生は Syncer の現行 API との乖離が大きく、別途対応とした。

### 検証 (0.16.1)

- `cargo test --workspace --no-fail-fast` (macOS) — **729 passed / 0 failed / 27 ignored**
  (0.16.0 の 728 + 新規回帰テスト 1、回帰なし)
- CI (ubuntu) — clippy / miri / loom / test すべて success
- 新テストを単体で 4 連続実行して flake なし

## 0.16.0 — 2026-08-07

**Windows でビルドできるようになった (#133)。** engine の on-disk format は不変
(v8 のまま)、既存の公開 API に変更なし、migration 不要。**MSRV が 1.89 に上がる**ため
minor bump とした。

### Added — Windows ビルド対応 (#133)

unix 依存だった 4 箇所を解消し、`aarch64-pc-windows-gnullvm` で workspace 全体が
ビルドできるようになった (下流のファイル同期アプリの Windows 対応の前提)。

| 箇所 | 対応 |
|---|---|
| `growable_map.rs` | `#[cfg(unix)]` 化。非 unix は構築不能な stub |
| `engine.rs` / `oplog.rs` の `libc::flock` × 2 | `std::fs::File::lock` に置換 (依存追加なし) |
| `keys.rs` の `mode(0o600)` | `#[cfg(unix)]` 分岐 |
| `enchudb-oplog` の `libc` | unix 限定の依存に移動 |

- **lock の挙動は不変**。`libc::flock(LOCK_EX)` → `File::lock()`、`LOCK_UN` →
  `unlock()` で、どちらもブロッキング排他。`File::lock` は unix では内部で `flock` を
  使うので `.db.lock` による writer 排他の意味論はそのまま。
- **growable backing は unix 限定になった**。「予約 (`PROT_NONE`) → `MAP_FIXED` で
  貼り直す」手が Windows の `MapViewOfFileEx` では使えないため。ただし growable が
  要るのは create 時だけで (`Engine::open` は growable で作った DB でも常に素の
  `MmapMut` で開き直す)、非 unix では eager create で代替できる。非 unix で
  `create_growable*` を呼ぶと `io::ErrorKind::Unsupported` を返す (コンパイルは通るので
  **実行時**に出る点に注意)。
- `enchudb-schema` に eager 版 `Database::create_with_capacity` を追加。

**MSRV**: `File::lock` の安定化に合わせて **1.89**。各 manifest に `rust-version` を
明記した。`enchudb-ngram` / `enchudb-textsearch` は `File::lock` を使わず edition 2021 の
ままなので、意図的に据え置いている (この 2 crate 単体はより古い toolchain でも使える)。

### Known limitation — NTFS では create が実領域を確保する

Windows の NTFS は既定で sparse file を作らないため、`set_len(total_size)` が
**見かけサイズぶんの実領域を消費する**。`FSCTL_SET_SPARSE` の対応は未実施。

注意すべきは **`max_entities` を下げてもほとんど縮まない**こと — 支配的なのは
entity 比例部分ではなく vocab / content / leaf の**固定既定サイズ**である
(macOS で apparent size を実測):

| 構成 | apparent |
|---|---|
| `create_with_capacity(1_000_000)` | 2968.7 MB |
| `create_with_capacity(100_000)` | 1684.5 MB |
| `create_with_capacity(10_000)` | 1551.6 MB |
| `create_compact()` | 589.3 MB |

固定 region まで絞れば下がる (`Engine::create_full`):

| 構成 | apparent |
|---|---|
| `max_entities=100k` / vocab 4 MB / himos 256 / content 4 MB | 668.5 MB |
| `max_entities=10k` / vocab 1 MB / himos 64 / content 1 MB | 522.2 MB |

→ Windows で作るときは `create_with_capacity` ではなく **`create_full` で固定 region も
絞る**のが当面の指針。それでも 522 MB が下限なので、実用上は sparse 対応が本命。

### 検証 (0.16.0)

- `cargo test --workspace --no-fail-fast` (macOS) — **728 passed / 0 failed / 27 ignored**
  (0.15.4 と同数、回帰なし)
- `cargo check --workspace --target aarch64-pc-windows-gnullvm` — **error 0**
  (0.15.4 では `std::os::fd` / `libc::flock` / `mode()` / `as_raw_fd` で 10 errors)
- Windows 11 ARM64 実機 (Parallels, build 22621) で DB 作成 → scan → apply → daemon 起動
  → mDNS 広告まで通過 (PR #133 の報告)
- Windows 上での `cargo test` 実行は未検証

## 0.15.4 — 2026-08-07

**silent data corruption の修正を含む。 routed Leaf を read-while-write する構成は
上げること。** engine の on-disk format は不変 (v8 のまま)、 公開 API 変更なし、
migration 不要 — 依存を更新するだけで上がれる。

### Fixed — free した Leaf slot が corrupt payload を返す (#132)

高 churn かつ read/write 並行下で、`get_content_owned` / `get_content` /
`get_text_owned` / `get_text` が稀に **payload を 4 byte (1 word) 手前からスライスした
blob** を返していた。長さは正しいまま先頭 4 byte に gen カウンタが混入し、末尾 4 byte が
欠落する。長さ prefix 付き codec なら decode 失敗で弾けるが、**固定長 codec では silent に
誤値を掴む**。

実測 (大 payload × 高 churn の消費側での torture test): owned ~1/25 万 read、借用 ~1/10 万 read。
`get_*_owned` への移行 (#119 Step 0) で頻度は下がるが根治しない。

原因は `LeafStore::free()` が hole header を **`HAS_GEN` を落とした素の `slot_size`** で
書き、かつ **先頭 4 byte しか上書きしない**こと。gen slot の `len` (+4) と `gen` (+8) が
生き残るため、その offset を掴んだ reader は `try_read` の **legacy 8 byte header 分岐**に
落ち、残った旧 `len` を信じて payload を +12 ではなく **+8 から** copy していた。
bounds check `len > slot_size - 8` は旧 `len` ≤ 旧 `slot_size` − 12 なので必ず通過し、
`ss1 == ss0` も成立するため何にも引っかからず `Ok` で返る。

gen seqlock は **gen 分岐に入って初めて効く**ので、分岐判定自体が誤る本件は seqlock の
外側。`text_owned_by_id` の外側 verify も offset だけを比べる **ABA 比較**で、best-fit
allocator + 同サイズ re-tie の churn では free した slot が即再利用されて column が
`raw → 別 → raw` と戻るためすり抜ける。借用版はこの verify すら無く、実測の約 2.5 倍差と
整合する。

**修正**: hole header を「**gen が odd の 12 byte slot**」として書く。`try_read` の gen
分岐が既に持つ「`g0` が odd なら `Retry`」にそのまま乗るので **reader 側の判定は一行も
増えていない**。`HAS_GEN` が立つので `slot_size_bytes_at` の `!HAS_GEN` マスクが効き
`rebuild_free_list` の walk も無傷。旧 binary も odd gen の扱いを持っているため
**format 互換で、version bump は不要**。

- `free()`: 冒頭で freed offset の gen を odd に publish。coalesce で merged header が
  前方へ移っても、末尾で high_water が後退して header を書かない経路でも弾かれる
- `alloc_locked()`: split remainder も同じ header で書く。印を書けない余りを作らないよう
  split 閾値を 8 byte → 12 byte に引き上げ。walk の assert が使う下限は 8 byte のまま
  (上げると payload 長 0 の legacy slot を持つ v6/v7 DB が開けなくなる)
- `flush_run()`: open ごとに全 hole の先頭が塗り直されるので、**旧 binary が書いた既存 DB
  の hole も初回 open で self-heal** する
- legacy 8 byte slot 由来の 12 byte 未満 hole だけは gen を置けないが、payload 開始位置が
  reader の legacy 分岐と一致する (+8) ため誤読は起きない

**影響範囲**: 0.14.0 (#106 で gen slot 導入) 〜 0.15.3。writer が quiesce している構成
(readonly open、バッチ後の読み出し) では `free` が走らないので発生しない。

回帰テストは **並行不要の決定的テスト 4 本** (churn に依存しないので flaky にならない):
freed slot / coalesce で header が前方へ移った場合 / split remainder が旧 gen slot の
先頭から始まる場合 / free 後の再利用が正しく読めること。fix を無効化すると前 3 本が
落ちることを確認済み。

### Removed

- repo 内の旧 LP (`lp/index.html`、2026-05-13 が最終更新、どこからも未参照) を削除。

### 検証 (0.15.4)

`cargo test --workspace --no-fail-fast` — **728 passed / 0 failed / 27 ignored**
(0.15.3 時点 724、差分は #132 の回帰テスト 4 本)。

## 0.15.3 — 2026-08-06

**ライブラリコードの変更なし** (engine on-disk format v8 不変、 公開 API 不変)。
packaging / CI のみの chore release。 依存を更新するだけで上がれる。

### Fixed — workspace が repo 外の sibling repo に path 依存していた (#124)

clean checkout (CI / コンテナ / 外部 contributor / crates.io 公開) では
**manifest 読み込み段階で** workspace 全体が解決できず、 `cargo test --workspace` が
`failed to read /<sibling>/crates/<sibling>/Cargo.toml` で落ちていた。 ローカルの
`~/myapp` レイアウトでしか workspace build が通らない状態。

```
error: failed to load manifest for workspace member `/repo/.`
Caused by: failed to load manifest for dependency `enchudb-transport`
Caused by: failed to load manifest for dependency `<sibling>`
```

その依存 (自作 GPU GUI framework) を使っていたのは
`enchudb-transport/examples/dist_dashboard.rs` の 1 本だけ — origin + replica × 3 を
1 プロセスに同居させて 4 分割ビューで可視化する分散デモ (1030 行、 実質休眠)。
**example ごと削除**した。 `[dev-dependencies]` に置くだけでは直らない (path 解決は
dev-dep でも manifest 段階で走る) こと、 repo 外の font asset を
`include_bytes!("../../../../<sibling>/assets/...")` で直参照していて feature gate では
path が残ること、 の 2 点から「隠す」ではなく「出す」を選んだ。 デモを残すなら依存の
向きが自然な GUI framework 側 repo へ引っ越すのが筋 (git 履歴からはいつでも復元できる)。

- root `Cargo.toml` にも同じ dev-deps 3 行があったが、 root には使用箇所が無く
  **dead だった** (「bench 専用」 の注記に反して) ので併せて撤去。
- **CI の回避ハックを撤去**: 全 4 job (test / miri / loom / clippy) が
  `find . -name Cargo.toml -exec sed -i '/<sibling>/d' {} +` で manifest を書き換えてから
  検証していた。 CI が素の repo をそのまま検証するようになった。

検証は clean 環境 (sibling に GUI framework の repo が無い隔離 dir へ repo を複製) で
`cargo metadata` / `cargo check -p enchudb-transport --all-targets` の通過を確認し、
**同環境で依存行を 1 行戻すと manifest 解決が失敗する**ことまで実演している。
`cargo test --workspace --no-fail-fast` は 724 passed / 0 failed / 27 ignored で
0.15.2 と同数 (regression なし)。

## 0.15.2 — 2026-08-01

bug fix のみ。 **engine の on-disk format は不変** (v8 のまま)、 公開 API の追加・
変更なし。 migration 不要。

### Fixed — `where_in` (Predicate::In) が単独使用で常に空を返す

`Table::where_in(col, values)` を他の述語なしで単独で使うと、 対象 row が存在しても
常に 0 件になっていた。 `Query::find` が IN を「候補集合への post-filter (retain)」
としてしか扱っておらず、 IN が唯一の述語のとき base candidates が `query_by_id(&[])`
= 空集合になり、 空集合を retain して常に空だった。 eq_conds が空で IN があるときは
`pull_in_by_id` を候補の seed にするよう修正。

併せて `pull_in_by_idx` の `e as EntityId` (= #32 と同型の **peer prefix 抜け**) を
`make_eid(peer, e)` に修正 — `where_eq(x).where_in(y)` の組合せが peer_id ≠ 0 の
DB で空になる潜在バグも同時に消えている。

- 発見: SNS 型の負荷試験の home-timeline (fan-out-on-read) を `posts.where_in(author, followees)`
  で引いたら全 user で空。 followee ごとに `where_ref` を N 回呼ぶ回避策 (クエリ N 倍)
  から `where_in` 一括に戻せる。
- regression test: `crates/enchudb-schema/tests/issue12_where_in_standalone.rs` (3) —
  単独 IN / eq × IN intersect / `where_ref` との eid 一致。

### Fixed — readonly open の dirty index shadow が index_cap 比例の anon RSS を占有 (#127)

dirty (clean_flag ≠ 1) / legacy (VIX2) DB の readonly open は index を heap の shadow へ
rebuild するが (#77-H1)、 旧形式は index layout の byte 複製
(`vec![0u8; index_cap × 13B]`)。 確保は calloc (仮想) でも、 **#123 で hash slot が
一様分散になったため rebuild が shadow の全ページに live slot を書いて全ページを
物理化**し、 readonly open 1 回ごとに index_cap 比例の anon RSS が Engine 寿命の間
残っていた。 1 GB VPS で同一 DB を複数 layer が readonly open する構成 (全文検索の消費側アプリ) の
boot +~300 MB / storm OOM の有力因。

shadow を `(fxhash(value), vid)` sorted の **count 比例 compact 形式**に変更:

| readonly open (max_entities=1M 実測) | 0.15.1 | 0.15.2 |
|---|---|---|
| clean | +0.05 MB | +0.05 MB (不変) |
| dirty, vocab_max_entries=4M | **+52.05 MB/open** | +0.06 MB |
| dirty, 既定式 (16M entries) | **+208.05 MB/open** | +0.06 MB |

- lookup は hash の binary search + 同 hash 区間の値比較。 「先着 vid が勝つ」 dup
  解決は旧 probe と同一。
- 計測 harness: `cargo run --release -p enchudb-engine --example issue127_open_heap`
- regression test: `tests/issue127_readonly_shadow_compact.rs` — counting allocator で
  dirty readonly open の heap 増分 < 4 MB を固定 (旧実装は 54.58 MB で fail)。
- #127 の実環境確認 (1 GB cgroup での anon 比較) は 0.15.2 適用後に要実測 —
  serving DB が dirty かは `vocab_index_rebuilt_on_load()` で判定できる。

### Fixed — Leaf read retry が並列 contention 下で silent None (#128)

`get_text_owned` / `get_content_owned` の retry は一律 256 回で give-up して None を
返していたが、 単一 cell を止めどなく re-tie する writer と CPU contention が重なると
writer loop と位相が噛み合ったまま (resonance) 256 連敗し、 **値が存在するのに
silent None** を返すことがあった (issue119 torture test の並列実行で実測 10/30 run fail)。

「進捗の無い連敗」 だけを数える方式に変更:

- column offset か slot stamp (gen/ss、 内部 `LeafStore::slot_stamp` 新設) が動いて
  いる間は writer 前進中 = 値は存在するので諦めない (seqlock reader と同じ契約)
- 同じ (raw, stamp) のまま 256 連敗 (crash 残骸の odd gen / 恒久 stale / 破損) の
  ときだけ None — escape は維持し hang しない (odd gen を汚す unit test で固定)
- yield だけでは位相が崩れないことがあるので µs sleep の階段 backoff (≤ 100 µs) を追加

issue119 binary 並列実行 30 回: **10 fail → 0 fail**。

### Tests

- issue7 (seal_integrity 後の himo append で `.crc` 追従漏れ) の reproducer を assert
  付きに強化して `#[ignore]` 撤去 — fix 自体は v29 で入っていたが test が置き去り
  だった。 stale `.crc` の unlink / reopen 成功 / 再 seal での regenerate を固定。

### 検証 (0.15.2)

- `cargo test --workspace --no-fail-fast` — **724 passed / 0 failed / 27 ignored**
  (0.15.1 時点 718)。 issue119 系 flaky の根治込み (上記 30 run 検証)。
- 各 fix とも「fix を無効化すると該当 test が fail する」 falsify を実施済み
  (where_in: 2 test fail / #127: 54.58 MB 確保で fail / #128: 10/30 run fail)。

## 0.15.1 — 2026-07-31

`enchudb-ngram` / `enchudb-textsearch` のみの変更。 **engine の on-disk format は不変**
(v8 のまま)。 既定設定 (`n = 2`) での `.etxt` 出力は #121 以前と**バイト等価**なので、
既存の索引・既存の生成パイプライン・外部 reader は一切影響を受けない。

### Added — n-gram の n を可変化 (#121)

`enchudb-ngram` は n = 2 固定で、 型・key encoding・file format・API 名まで bigram が
焼き込まれていた。 **最適な n はスクリプトとコーパスに依存する**ので、 これは「trigram の
方が良い」という話ではなく「n を選べないこと自体が gap」という話。

```rust
let mut idx = NgramIndex::with_n(3)?;   // 2..=4、 既定は 2
idx.save("corpus.etxt")?;

let idx = NgramIndex::open("corpus.etxt")?;
assert_eq!(idx.n(), 3);                 // caller は n を覚えなくていい
assert_eq!(idx.min_query_len(), 3);     // index で絞れないクエリ長を事前に判定できる
```

n は `.etxt` header に焼かれ `open` で戻るので、 **build と query で n がズレる事故が
構造的に起きない**。 `TextSearch` 側の挙動 (どの長さから `.contains()` 検証が要るか) も
index の n に自動追従する。

- key は `n` 文字を 16bit ずつ詰めた **exact な u64** (hash ではない)。 `n ≤ 4` なら
  衝突ゼロで、 「n 文字ちょうどのクエリは候補がそのまま正確一致 = 検証不要」という
  `textsearch` の最適化が n によらず成立する。 hash 案だと `keys_are_exact()` gate の
  入れ忘れが n ≥ 3 で silent な誤ヒットになる — その地雷ごと消えている。
- file format v3 (Gram Index の entry 12 B → 16 B) を追加。 **v2 は読み書きとも従来どおり**
  で、 v3 が出るのは `with_n(3)` / `with_n(4)` を明示したときだけ。 n = 2 の key は u64 でも
  上位 32 bit が 0 なので、 v2 はゼロ拡張するだけで読め昇順ソート順も保たれる。
- `NgramIndex::gram_count()` / `TextSearch::gram_count()` を追加 (旧名 `bigram_count` も残置)。
- `enchudb_ngram::gram` module (`extract_keys` / `pack` / `key_to_string` / `validate_n`) を公開。
  `bigram` module は n = 2 の薄い互換 wrapper として残置。

### Added — `TextSearch::try_search` — 「答えられない」を明示エラーにする (#121 (c))

postings-only な `.etxt` (#84) は原文を持たないので、 **クエリ長 < n** (全走査する原文が
無い) と **クエリ長 > n** (偽陽性を落とす照合ができない) では答えを出せない。 従来の
`search()` はどちらも**黙って空を返して**いて、 「該当なし」と区別できなかった。

`try_search()` はこれを `ErrorKind::Unsupported` で返す。 `search()` は互換のため
`Vec` を返し続ける (`try_search().unwrap_or_default()`)。 クエリ長 == n だけは検証が
不要なので postings-only でも `Ok`。

### 実測 — n をどう選ぶか (#121 受け入れ条件)

同梱の `cargo run --release -p enchudb-ngram --example ngram_n_bench -- <label>=<corpus>` で、
同一コーパスに対する n = 2/3/4 の index サイズ / 候補数 / 偽陽性率 / レイテンシを出せる。
クエリはコーパス自身から抜いた実在部分文字列 200 件 × 長さ別、 正解は総当たり `.contains()`。

**ASCII (この repo の `.rs` から ASCII 行のみ、 33,021 doc / 1.27 M 文字)** — n を上げると効く:

| クエリ長 | n=2 候補/件 | n=2 FP率 | n=2 search | n=3 FP率 | n=3 search | n=4 FP率 | n=4 search |
|---|---|---|---|---|---|---|---|
| 4 | 376.0 | 18.1% | 66.2 µs | 1.35% | 25.1 µs | 0.00% | 21.6 µs |
| 6 | 193.8 | 14.9% | 64.4 µs | 1.29% | 22.6 µs | 0.05% | 17.3 µs |
| 10 | 75.9 | 8.2% | 67.1 µs | 0.95% | 22.9 µs | 0.25% | 15.0 µs |

合成 ASCII (単語リストから生成、 20,000 doc / 3.68 M 文字) はもっと極端で、 10 文字クエリの
偽陽性率が **99.43% → 35.86% (n=3) → 8.68% (n=4)**、 search が **431.9 → 46.1 → 8.9 µs (48x)**。

**日本語 (この repo の `CHANGELOG.md` + `notes/` + `docs/`、 6,664 doc / 38 万文字)** —
n を上げると **2 文字クエリが死ぬ**:

| クエリ長 | n=2 | n=3 | n=4 |
|---|---|---|---|
| 2 (最頻) | **27.4 µs** | 421.8 µs (scan) | 425.5 µs (scan) |
| 3 | 21.3 µs | 9.2 µs | 451.9 µs (scan) |
| 6 | 9.7 µs | 3.0 µs | 2.2 µs |

CJK は bigram で既に偽陽性率が 18〜33% と低く、 n=3 の改善幅 (数 µs) より **`国民` `接地` の
ような 2 文字クエリが O(N) 全走査に落ちる 15 倍の劣化**が支配する。 判例 67k 件 / 3.3 GB
(#84) でこれをやると致命的。

**index サイズ**は issue の見積り (+4%) より大きい: ASCII で 8.5 → 9.1 MiB (n=3、 +7%) /
9.6 MiB (n=4)、 日本語で 2.7 → 3.5 MiB (+30%) / 4.3 MiB (+59%)。 key 幅 (12 B → 16 B) の
寄与はほぼ無く、 効いているのは **posting エントリ数**: n が小さいほど 1 doc 内で同じ gram が
繰り返され dedup で消えるため、 n を上げると posting が増える。 それでも n=3 の ASCII は
+7% で 3 倍速いので、 サイズは判断材料にならない。

→ **既定を変える理由は無い** (CJK が主戦場)。 ASCII/英語コーパスを持つ consumer が
`with_n(3)` を明示的に選ぶ、 という形が正しい。 (d) の script-adaptive n
(CJK run は n=2 / latin run は n=3 を 1 index 内で切り替え) は数字が出ているので
wontfix にはしない — 別 issue。

### 検証 (0.15.1)

- `cargo test --workspace` — **718 passed / 0 failed / 28 ignored** (0.15.0 時点 679)
- `tests/issue121_variable_n.rs` (9) — n=3/4 の file / bytes round-trip、 `open_mut` の
  rebuild が n を引き継ぐこと、 n ≥ 3 の key が hash に潰れず衝突ゼロであること
  (先頭 2 文字が同じ trigram 400 種が全て別 posting になる)、 範囲外 n の拒否
- **旧 v2 の後方互換は「crate の writer を使わない手組みバイト列」に対して固定**
  (`build_legacy_v2_bytes`)。 key の計算も `(c1 << 16) | c2` を直書きして
  `to_key` に依存しない = writer と reader が同時に壊れても気づける。 併せて
  `NgramIndex::new()` の出力がこの手組みバイト列と**完全一致**することも assert している
- `crates/enchudb-textsearch/tests/issue121_query_len_policy.rs` (9) — クエリ長 × 原文有無の
  4 象限、 `search` と `try_search` の一致、 n 文字ちょうどの結果が総当たり `.contains()` の
  正解と一致すること
- `cargo clippy --all-targets` 警告 0

### 非対応のまま残したもの (#121)

- n ≥ 5 (16 bit × 5 = 80 bit で u64 に収まらない = exact key を諦めることになる)
- (d) script-adaptive n — 上記のとおり別 issue
- 1..n の短い gram を別 posting 空間に併載して短クエリを救う案 (index 肥大とのトレードオフ)

## 0.15.0 — 2026-07-31

**on-disk format v8** (index の slot 関数変更に伴う version bump)。 公開 API 追加 1 件 +
enchudb-rag の signature 変更 1 件。 いずれも法令検索の消費側アプリの実ワークロードから出た 3 件。

### Fixed — vocab index の slot が hash 下位ビットで clustering する (#123)

索引の slot を `h & mask` = hash の**下位**ビットで選んでいた。 一方 `fxhash` は乗算で
終わる (`(h.rotate_left(5) ^ word).wrapping_mul(SEED)`) ため、 **積の下位 k bit は両
オペランドの下位 k bit だけで決まり**、 上位側の entropy が下位に届かない。 結果、 構造の
似たキーが同じ slot に集まって linear probing のクラスタが伸びていた。 実例 (日本法令
コーパスの実キー): `第10条` は UTF-8 で 8 byte = 1 word ちょうどなので `h = word * SEED`
そのものになり、 `第10条`〜`第13条` の**下位 32 bit が完全一致**する。

- `Vocabulary::home_slot()` で **上位ビット**を採る。 slot に格納する hash は従来どおり
  完全な 64 bit なので、 **格納形式は不変** (変わるのは probe 開始位置だけ)。
- index magic `VIX2` → `VIX3`。 VIX2 を検出したら **clean_flag が立っていても作り直す**
  (旧 slot 関数の index を新 slot 関数で引くと全 miss する)。
- `migrate_legacy_index()` が旧 probe で**旧 slot を tombstone 経由で正確に消してから**
  rebuild する。 消さずに再挿入すると no-clear rebuild (#92) の上に二重に載り、 占有率が
  最大 2 倍になってクラスタ改善が相殺される。 index 全域の zero-fill は sparse ページを
  全物理化する (#92 の回帰) ので採らない — clear / insert とも O(count)。

### Added — `GrowableOptions::vocab_max_entries` (#122)

`vocab_max_entries` が `max_entities × 16` (上限 256 M) から導出されていたが、 **vocab に
入る値の種類数は entity 数と相関しない**。 辺が entity の大半を占めるグラフ形で索引が実需の
1,000 倍以上確保される。 実測 (日本法令コーパス: 9,518 法令 / node 788,464 / 辺 20,691,521):

| | 従来 | 実需 |
|---|---|---|
| max_entities | 44,126,694 (辺が 94%) | — |
| vocab_max_entries | 256,000,000 (上限に張り付き) | 104,971 (実ユニーク Tag 値) |
| vocab_index_cap | 268,435,456 slot × 13 B = 3.49 GB | 13.6 MB 相当 |
| on-disk / maxrss | 1,260 MB / 1,252 MB | — |

充填率 **0.04%**。 `GrowableOptions { vocab_max_entries: Some(n), .. }` で consumer が実測値を
渡せるようにした (#118 と同じ opt-in 方式)。 `None` は従来式のままなので**既存 consumer の
挙動は不変**。 header 焼き込みなので既存 DB は rebuild が必要 (`max_himos` と同じ性質)。

### Fixed — Leaf re-tie の順序を全経路で `insert → publish → free` に統一 (#119)

旧 slot を **free してから** insert / publish する経路が残っていた。 同サイズの re-tie では
best-fit が「たった今 free した hole」を必ず再利用するため、 旧 offset を掴んでいる並行
reader が再利用済み slot を読む。 独立レビューで sync / async の 2 経路が漏れているのが
判明した (直接経路のみ修正した状態でリリースしかけていた)。 実測:

| 経路 | 修正前 | 修正後 |
|---|---|---|
| `tie_bytes_to_by_id` (直接 / `Engine::content` 等) | silent None 8,132 / 60,463 reads | 0 |
| `remote_tieleaf_apply` (sync = replica / gossip 受信) | silent None 59,444 / 6.6 M reads | 0 |
| `apply_op::Tie` (async = `create_concurrent*` + `tie_*_async`) | **捏造 bytes 370,471** + None 20,390 / 8.4 M reads | 0 |

async 経路の「捏造 bytes」は payload に free-list の hole header (`[36,0,0,0]` 等) が
混ざった値で、 legacy slot 経路では seqlock でも検出できない = **静かに間違った値が読める**。

あわせて `get_text_owned` の retry を時間方向に散らした (spin → yield の backoff、 上限
64 → 256)。 単一 cell を止めどなく re-tie する writer と競ると retry を間を置かずに使い切り、
「値が無い」と区別できない None を返していた (3〜9 件 / 33 万 read → 0)。

### Fixed — schema / SQL / RAG / ravn の text 読みが並行 write 中に壊れる (#119 Step 0)

上位 4 層がいずれも engine の**借用返し** `get_text` / `get_content` を呼び、 受け取った
借用を即コピーしていた。 借用版は #106 の slot gen seqlock verify を通らないため、 writer が
Leaf を re-tie している間に torn bytes を掴む。 実害は silent `None` (「値が無い」と「壊れて
読めなかった」が区別できない) だけでなく、 **host process を殺す panic** まで含む —
`LeafStore::get` が torn slot header の len で slice 範囲を作り OOB する (#59 の系統、
falsify で実演)。

- 内部呼び出しを `get_text_owned` (verify + retry 付き) へ移行。 元々コピーしていたので
  **コピー回数は不変**、 増えるのは verify の再読のみ。
- `Engine::get_content_owned` を追加 (`get_text_owned` の content 版)。

#### 検証

| 項目 | 結果 |
|---|---|
| macOS workspace (逐次) | 679 passed / 0 failed |
| Linux (OrbStack `rust:latest`、 engine/schema/sql/rag/oplog) | 519 passed / 0 failed |
| **実 v7 DB** (0.14.4 実バイナリが生成、 FILE_VERSION 7 / index magic VIX2) | readonly open は v7・VIX2 のまま 200/200、 writer open で v8・VIX3 へ移行し 200/200、 再 open も 200/200 |
| **本物の 2 プロセス** (子 writer が Leaf churn、 親が `open_readonly` を反復) | 258,869 writes と並行で lookup mismatch 0 |
| re-tie 順序 (直接 / sync / async の 3 経路) | silent None・捏造 bytes とも 0 |

falsify (修正を無効化して落ちることの実演) は #120 の align8 検証、 #123 の VIX2 migration、
#119 Step 0 の借用版差し戻し、 crash 中断 tombstone の回収、 の 4 件で実施。

`cargo test --workspace` は `enchudb-transport` が repo 外の sibling repo (GUI framework) に path 依存する
ため clean 環境では manifest 解決に失敗する (0.15.0 とは独立の既知問題、 別途 issue 化予定)。
Linux 検証は該当 crate を除いた 5 crate 指定で実行した。

#### Migration

- **既存 DB はそのまま開ける**。 vocab index は derived data なので、 v7 DB を writer で
  open した時点で自動的に作り直される (`VIX2` 検出 → in-place migrate)。 手動作業は不要。
- **mixed-version 運用は非サポート**。 0.15 が書いた DB は header v8 になり、 **0.14 以前の
  binary は `unsupported EnchuDB file version 8` で open を拒否する**。 これは意図的な設計で、
  0.14 は index magic を検証しないため、 新 slot 関数で書かれた clean index を旧 slot 関数で
  読んで **silent に lookup miss** するのを防ぐ。 同じ DB を複数バージョンで開く運用がある
  場合は、 全 consumer を 0.15 へ揃えてから移行すること。
  - v7 → v8 の書き換えは **writer open 時のみ**。 `open_readonly` は共有 mmap を書かない
    ので header は据え置き (= readonly consumer だけ先に 0.15 化しても v7 のまま保てる)。
- **breaking (enchudb-rag)**: `RagStore::text` が `Option<&str>` → `Option<String>`。 借用を
  外に出さないための変更。 呼び元は `.as_deref()` で従来の比較がそのまま書ける。
- `GrowableOptions` への field 追加は `..Default::default()` 利用側は無変更。
- `vocab_max_entries` に 2^31 超を渡すと create が Err になる (`next_power_of_two` が u32 を
  溢れ、 release build では index_cap 0 が header に焼かれて open 不能な DB ができるため。
  #120 と同型を新 knob で再発させない)。 天井 hit の panic message も knob 名と
  「header 焼き込みなので既存 DB は再作成が必要」を含む actionable な形にした。
- `Engine::get_content_owned` は新経路の cell が設定されている場合、 retry 枯渇でも
  **legacy content region に fallback しない** (0.9.0 以降凍結しているアーカイブの古い値が
  蘇るため)。 fallback は「新経路に cell が無い」ときだけ。

## 0.14.5 — 2026-07-30

silent データ全損の防止 1 件。 on-disk format / 公開 API / 既定 layout は不変。

### Fixed — align8 が u32 上限を跨ぐ create が「二度と開けない DB」を作る (#120)

`create_growable_with_leaf(path, ents, Some(u32::MAX as usize), ..)` が **create もビルドも
成功する**のに、 できたストアを open すると
`vocab_data_size 4294967296 exceeds format limit 4294967295 (u32 data_end) — corrupt header`
で恒久的に開けなかった。 法令検索の消費側アプリの配信ストア準備で、 **7 分のフルビルドが「完走ログを
出した後に全損」**する形で実踏 (v0.14.4)。

原因は検証の当て先。 create 側は **整列前** の要求値 (`u32::MAX` = 4 GiB−1) を検証して
通すが、 layout は `align8(n) = (n + 7) & !7` で **4 GiB ちょうど (2^32)** に切り上げた値を
header に焼く。 open 側は header の値を u32 data_end 制約で検証するため、 create と open で
判定が食い違っていた。

- `Layout::try_from_params` で可変 region 3 本 (vocab / himoreg / content data) を
  **align8 後**の値で検証。 create / open が同じ関数を通るので判定が原理的に一致する。
- `Layout::compute` / `compute_with_caps` を `Result` 化し、 create 経路は
  `io::ErrorKind::InvalidInput` で伝播 (旧 `from_params` の `expect` panic を廃止) —
  **1 byte も書く前に Err で落ちる**。 どちらも private 関数なので公開 API は不変。
- 上限ちょうど (8-aligned = `u32::MAX & !7`) は従来どおり create でき、 open も通る
  (検証を厳しくしすぎて正常な最大値を弾いていないことを test で固定)。

#### Migration

- 不要。 既存の正常な DB / 公開 API / format はいずれも不変。
- **既に生成してしまった壊れた DB は開けないため作り直しが必要** (該当条件は
  `vocab_data_size > u32::MAX - 7` を渡した create のみ)。 0.14.5 では同じ引数が
  create 時点で Err になる。

## 0.14.4 — 2026-07-26

公開 API 追加 1 件 (additive・後方互換)。 on-disk format / 既定 layout は不変。

### Added — `GrowableOptions` で growable の全 layout knob を露出 (#118)

`Database` の growable create API が `max_entities` / `vocab_data_size` / `leaf_data_size`
しか露出せず、 **`max_himos`（DB 全体の himo = table × column 通し上限、 default 256）** /
`content_data_size` / `cyl_max_values` を設定する術が無かった。 himo は DB 全体で通し採番
されるため、 router+scope を 1 DB に同居させる消費側が 40 table / 列合計 255 まで育った
ところで新列追加が `too many himos (max 256)` で失敗し、 **無関係な全 table の open を
巻き添えで殺していた**。 (queue_cap #116 に続く「schema が engine knob を出し損ねる」系の 2 件目。)

- 追加: `GrowableOptions { max_entities, max_himos, vocab_data_size, content_data_size,
  cyl_max_values, leaf_data_size, leaf_scale }` + `Default` (engine / schema で re-export)。
  `Engine::create_growable_opts(path, opts)` / `Database::create_growable_with(path, opts)`。
  気にする knob だけ `..Default::default()` で上書きでき、 **将来 knob を足しても variant が
  増殖しない** (従来は `create_growable_with_capacity` / `_with_options` / `_with_leaf` と
  部分被覆 variant が増える一方 + 組合せ不可だった)。
- `too many himos` エラーを actionable 化 (「GrowableOptions で引き上げよ、 既存 DB は rebuild」)。

**default は 256 据え置き (raise しない)**: himo 領域 = `max_himos × Column::region_size(
max_entities)` = **max_entities 比例の per-himo 列領域を max_himos 倍する**構造。 16M entity DB で
256→4096 にすると himo 領域が ~16GB→~256GB の apparent (Linux は sparse だが macOS/APFS は phys
inflate) に膨れるため、 全 DB の default 引き上げは不可。 → 必要な consumer が
`GrowableOptions { max_himos, .. }` で自 DB の apparent 増を承知の上で opt-in する設計 (#116 と同原則)。

#### Migration

- **既存 DB は max_himos が header 焼き込み**のため、 上げるには `create_growable_with` で
  新規作成 + rebuild が必要 (既存 DB を開くだけでは 256 のまま)。
- 旧 `create_growable*` は全て残置 (後方互換)。 新 knob が要らなければ変更不要。

## 0.14.3 — 2026-07-24

data corruption 1 件。 公開 API / on-disk format は不変 (patch)。

### Fixed — schema `Database` + raw `define_table` の DB が reopen で silent にデータ破壊 (#117)

`enchudb::schema::Database` を経由しつつ raw `engine_mut().define_table()` /
`define_himo_in()` で table を定義し、 `finish_*` を呼ばず `flush()` + drop する DB
(消費側アプリの wiki route / cord junction 等) で `.tables` sidecar が永続されず、 reopen 時に
2 つの顔で壊れていた:

1. **table 定義消失** → range 再導出で既存 entity が範囲外に孤立し tie が panic
   (`tie eid N not in himo's table ... eid_range`)。
2. **`next_local` 巻き戻り** → `entity_in` が生きた eid を再払出し、 既存 entity を無警告で
   上書き破壊 (元 node と archive が同一 eid に合体する frankenstein entity)。 (2) が致命的。

root cause は `Database::wrap_new` の `defer_tables_persist=true` を、 builder の `self.tables`
に載らない raw-define table に対して Drop guard が「空 Database」と誤認し persist を skip して
いたこと。 #47 (builder 経路の同種 reissue) が別経路から再噴出した形。

- **[本修正] open 時に live bitmap から `next_local` を自己修復** (`reconcile_next_local_from_bitmap`)。
  body に msync 永続された live bitset を ground truth に、 各 table 範囲の「max live local + 1」まで
  `next_local` を前進させる。 persist 頻度非依存の self-healing で、 alloc 後 persist 前の
  **crash window の eid 再払出も塞ぐ**。 経路非依存。
- **[補助] Drop guard を engine 実態で判定**: `self.tables` ではなく `eng.list_user_tables()`
  非空で persist を判定し、 raw-define DB の sidecar 永続漏れを解消。 user table が実在する DB は
  region commit 済なので、 旧 skip が避けていた「空 growable の msync SIGBUS」経路には入らない。
- 検証: repro 2 face (table 消失 / eid 再払出) を `issue117_raw_define_reopen` で test 化 (master
  fail → 修正 pass)。 falsify matrix で両 fix が load-bearing を実証 (Drop guard 無効化 = crash
  window 相当で face2 が本修正のみで生存)。 workspace 641 test green、 open bench 有意差なし。
- **format 変更なし** (on-disk layout 不変。 既存 healthy DB は `next_local` 据え置きで挙動不変)。

#### Migration

- **≤0.14.2 で raw-define パターンを使っていた DB (消費側アプリの一部)**: 0.14.3 で open 時に `next_local` が
  自己修復されるため **今後の eid 再払出は止まる**。 ただし **既に上書き破壊された entity は復元
  されない** — 破壊が疑われる DB は snapshot / rebuild で作り直すこと。
- schema builder (`db.table().build()`) + `finish_*` のみを使う consumer は影響なし、
  upgrade で挙動不変。

## 0.14.2 — 2026-07-20

soundness 2 件。 いずれも公開 API / on-disk format は不変 (patch)。

### Fixed — `Region::slice_mut(&self)` を撤廃、 sound な write API に置換 (#83 option 2)

0.14.1 (#83) は clippy gate を `#[allow(clippy::mut_from_ref)]` で green にしただけの
band-aid だった。 本 release で soundness の本筋を完遂: `&self` から `&mut [u8]` を返す
`Region::slice_mut` (safe code から aliasing UB を作れる) を **完全撤廃**し、 `&mut [u8]` を
一切実体化しない write API へ 26 call site を移行した。

- 追加 API: `write_at` (raw ptr memcpy) / `fill_at` (memset) / `as_atomic_u8` (slot flag) /
  `as_mut_slice(&mut self)` (排他借用版、 open 時 rebuild 専用)。 いずれも `&self` からの
  long-lived な mutable alias を作らない。
- `column` / `cylinder` / `entity_set` / `content_store` / `leaf_store` / `vocabulary` の
  slice_mut を全廃。 vocabulary `rebuild_index` は `&mut self` + 分割借用に。
- `cargo clippy --workspace --all-targets` = 0 error (理由付き `#[allow]` も不要に)。
- engine.rs `Backing::slice_mut_shared` / `header_mut` の同種置換は別 follow-up。

### Fixed — #106 seqlock の残存 torn read を根絶 (#113): payload を relaxed-atomic 化

#106 (0.14.0) の gen seqlock 後も、 `issue106_leaf_torn_read` は aarch64 で **~1e-8/read**
の torn read が残っていた (reader/writer が payload を **plain memcpy** 同士で読み書き =
形式上 data race UB、 weak-memory で稀に seqlock を突破)。 seqlock が触る全 field
(`slot_size` / `len` / `payload` / free-slot header) を **relaxed-atomic** 化して data race を
除去した。 fence / gen の Release/Acquire は #106 のままなので順序契約は不変
(Boehm の fence 版 seqlock が relaxed-atomic data で成立)。

- Region に `write_atomic` / `read_atomic` (4B aligned bulk は `AtomicU32`、 端数 `AtomicU8`)。
- 検証: master ~50% run fail → 本 fix **12/12 PASS / CORRUPT 0**。 reader だけ plain へ戻すと
  CORRUPT 再発 (1/6) で load-bearing を falsify 実証。 `issue106_leaf_torn_read` が信頼できる
  regression guard に昇格。 slot layout は不変 = **format 変更なし**。

## 0.14.1 — 2026-07-19

### Added — schema `Database::create_growable_with_leaf` (#109)

schema `Database` に Leaf データ領域サイズを指定する
`create_growable_with_leaf(path, max_entities, leaf_data_size)` を追加。 vocab 版
`create_growable_with_options` に対する Leaf 版で、 大量 Leaf text (chunk 本文 /
tool 出力 / 長文備考) を持つアプリが default 512 MiB を溢れる場合に使う。
`Engine::create_growable_with_leaf` を wrap (`LeafScale::Gb16` = `leaf_data_size` は
16 GiB まで指定可)。 round-trip + reopen 永続 + cap 超過 reject の test 付き。

### Fixed — clippy gate を green に戻す (#83)

CI の `cargo clippy --all-targets` が deny lint で全滅し、 workspace の clippy gate が
赤いままだった問題を解消。 `query_lang::apply_stages` の `while` を `if` に
(許可 stage 列は先頭で分岐確定 = 構造上 1 周のみ = `never_loop`、 挙動不変)、
`Region::slice_mut` / vocabulary test helper の `mut_from_ref` を理由明記で局所
`#[allow]`。 soundness の本筋 (`&mut [u8]` 返し廃止 = `write_at`/`ptr` 置換) は #83 に
P2 として残す。 `cargo clippy --workspace --all-targets` = 0 error。

## 0.14.0 — 2026-07-18

### Fixed — `LeafStore` の read-while-write torn read を根絶 (#106): slot gen seqlock

`Leaf` himo を writer 稼働中に別 thread / 別プロセス (`open_readonly` の mmap reader)
が読むと、 torn read で **silent data corruption** か **OOB panic** が起きていた
(0.12.0〜0.13.2 全滅、 実測 violation 率 ~0.07%)。 `LeafStore` が #95 (lock-free read) /
#99 (bucket-local verify) のどちらの保護にも入っていなかったのが穴。 slot ごとの
**世代カウンタ + seqlock** で in-process / cross-process とも torn を根絶した。

- **slot header 8B→12B (gen 付き)**: 新規 slot は `[slot_size|HAS_GEN][len][gen]` の 12B
  header。 `slot_size` の bit0 を gen フラグに使う (4-align で本来 0)。 write は
  gen odd→payload→even (Release)、 read は gen Acquire で g0→copy→再読 g1 一致を確認。
  gen は store-wide 単調カウンタ由来 (offset 再利用のたび必ず変わる)。
- **read API `Engine::get_text_owned(eid, himo) -> Option<Vec<u8>>` を追加**: 並行 read
  する consumer 用の安全版。 gen seqlock + column offset 再読 + bounds clamp で torn/
  stale/OOB を封じ、 所有 `Vec` を返すので live mmap `&[u8]` の aliasing UB も無い。
  **借用を返す従来の `get_text` は single-thread / quiesce 前提** (writer 稼働中の Leaf を
  並行 read する経路は `get_text_owned` へ移行すること — 特に `open_readonly` の
  cross-process reader)。
- **format 変更 (LEF1→LEF2)**: 既存 v6/v7 DB は **read 互換** (旧 8B slot はそのまま読め、
  新規 insert のみ 12B gen slot、 **データ移行不要**)。 ただし新 DB / gen slot を書いた DB は
  magic が `LEF2` になり、 **旧 engine (≤0.13.2) は open を clean refuse** する
  (forward-incompatible)。 → minor bump。
- **leaf footprint**: gen 4B/slot 分わずかに増える (小値 slot が多いほど相対的に効く)。
- 検証: in-process 66M reads / cross-process (`open_readonly`) 27M reads とも violation 0
  (決定的、 falsify 済み)。 `tests/issue106_leaf_torn_read.rs` /
  `tests/issue106_leaf_cross_process.rs`。

## 0.13.2 — 2026-07-17

### Changed — bucket ローカルメタデータ: verify 局所化 + 正確な統計 + incremental compaction (#99)

`AppendBucket` に live counter と removed flag を持たせ、書き込み側が既に読んでいる
旧値でメンテするようにした。#95 の「churn した himo は read が全 bucket で
verify + sort + dedup を払い続ける」「unique_count / total / slice_len が stale 込み
over-count」という 2 つの構造的コストが解消され、#99 (compaction) の実体が入った。

- **verify の bucket 局所化**: churn していない bucket の read は verify-free fast path の
  まま (旧実装は himo 全体 flag `any_removed` が 1 回の値更新で恒久 ON)。判定は
  slice → flag → backing ptr 再検証の 3 段プロトコル (`read_snapshot_verify`) で、
  並行 churn 中の fast path が重複 eid を返さないことを stress テストで保証。
  churn 後の無傷 value の pull: 520ns → 57ns (-91%)。
- **統計の live 基準化**: `unique_count` / `total` / `slice_len` が「Column が現在
  指している数」を返すように (over-count 解消)。**query planner の wrong-result 修正
  を含む**: 全滅 (all-stale) bucket の raw len が entity 数を超えると 2 条件 query の
  always-true skip が誤発火し、実際には誰も match しない条件で誤ヒットしていた
  (regression テスト付き)。insert hot path の atomic RMW 数は従来と同一
  (total_live は total − stale_total の導出、per-insert 加算なし)。
- **incremental compaction (#99)**: 書き込み時に stale 率 50% && len ≥ 64 の bucket
  だけを Column 基準で組み直して epoch swap (readers 非停止)。churn した value の
  pull: 36.8µs → 1.48µs (25x)。200 eid × 400 往復 churn の backing が 512KB 単調増加
  → <32KB 有界。明示 API **`Engine::compact_himo(himo: &str) -> bool`** 追加
  (readonly / replica open では他の write 系 API と同様 panic)。
- **挙動注記 (非 breaking)**: churn 済み himo の `pull` の返却順が変わり得る。
  旧実装は churn があると常に sort 済みを返したが、新実装は無傷 / compaction 済み
  bucket で raw append 順を返す (verify 経路のみ sort+dedup)。順序が必要な場合は
  呼び出し側で sort すること (`pull_sorted` / 自前 sort — 同梱 crate は全て順序非依存
  を確認済み)。
- AppendBucket の「len 単調非減少」契約は撤回 (compaction で縮む)。

## 0.13.1 — 2026-07-15

### Fixed — graceful close で clean flag を永続化 (#101): 毎 open の vocab/himo index rebuild を解消

clean flag（index↔data 整合性マーク）を書く経路が `flush()`（`&mut`、実質 `seal_integrity`
専用）にしか無く、通常の close は dirty のまま終了 → **writer open 毎に vocab/himo_reg の
`rebuild_index` が O(count) で走っていた**（CLI のような 1 コマンド 1 open の使い方で全コマンドに
乗る固定税。readonly open も shadow index を毎回 heap rebuild）。vocab は回収なし単調増加なので
税は unbounded に育つ（20万 entry で実測 +20ms/コマンド）。

- **`Engine::flush_clean(&self)`** 追加: 滞留 write を全 apply → 全 region msync →
  vocab/himo_reg の clean マーク → 再 msync。プロセス生存中の checkpoint 用（消費側の
  `sync()` 等から呼べる `&self` 版）。readonly open では no-op。
- **`Engine::Drop` で best-effort clean-flush**: graceful close だけで次 open が rebuild を
  skip できる。panic unwinding 中 / consumer 死亡時 / readonly は書かない（= dirty のまま
  → 次 open の rebuild が正しい recovery）。
- 観測 API: `vocab_index_rebuilt_on_load()`（open で rebuild が走ったか）/
  `vocab_index_is_clean()`（disk 上の clean flag）。
- writer open が open 直後に flag を 0 へ戻す #56 の write-crash 保護は不変。
  semantics は「graceful exit → clean → 次 open skip / crash → dirty → rebuild」。
- regression test: `issue101_clean_reopen`（graceful close で skip・crash 相当 copy で
  rebuild・readonly 非破壊。Drop hook を無効化すると落ちることを確認済み）。

## 0.13.0 — 2026-07-14

### Changed — Cylinder read を lock-free 化（#95、RwLock 撤去）

`HimoStore` の `RwLock<BucketCylinder>` は read が write と per-himo で相互排他になり、
長い read（巨大 bucket の clone）が write を stall させ、read↔write が取り合っていた
（「開いたまま read しつつ write する」アプリで問題）。CLAUDE.md が謳う
「ロックフリー並行 read / ダブルバッファ + AtomicBool swap」は**実装されておらず**
（履歴上 double-buffer は一度も存在せず）、実物は `std::sync::RwLock` だった。

これを **append-only + epoch（crossbeam-epoch）** の `LockFreeCylinder` に置換:

- **read は完全 lock-free**（writer を一切待たない、epoch pin）。value→eid の各 bucket は
  append-only（publish 範囲は不変、contiguous `&[u32]` を維持 → query 無改造）。
- dense（value < 1M）は `Atomic<Vec<Arc<AppendBucket>>>` を epoch-swap で on-demand 成長、
  sparse（value ≥ 1M、稀）は `Mutex`。realloc の旧 backing は epoch で全 reader 通過後に解放。
- **write は per-himo writer lock で直列**（append O(1) amortized、メモリ ~1 倍）。writer の
  呼び出し元は consumer 1 本ではない — **同期 tie（`tie_to_by_id` 系）/ schema
  `RowBuilder::commit` は任意の user thread が呼ぶ**（master では RwLock write が直列化）。
  初版はここを見落として無 lock にしており、多 thread schema commit（SNS 型負荷試験の matrix bench）で
  epoch defer_destroy の double free → malloc abort していた。writer lock で master と同じ
  write 直列度に復元（reader は lock を一切取らないまま = 本 fix の目的は維持）。
  lock は `parking_lot::Mutex`（critical section ~100ns に対し std::sync::Mutex は競合で即
  カーネル休眠 = psynch 待ちが支配項になり schema write が ~40% 落ちた。adaptive spin で回復）。
  insert の epoch pin も 3 回 → 1 回に集約（`push_in`、pin を insert 全体で共有）。

  SNS 型負荷試験の matrix（100k posts / 4 thread、warm、同一機）で master 同等を確認:

  | 構成 | master | 本 branch |
  |---|---|---|
  | raw tie_async / oplog off | 8〜15M ties/s | 8〜26M ties/s（同等） |
  | raw tie_async / oplog on | 5.0M | 5.1M |
  | schema commit / oplog off | 5.6〜8.0M | 5.6〜7.6M |
  | schema commit / oplog on | 0.4M | 0.4M |
- 削除/更新は Cylinder を触らず（append-only）、read 側が **Column verify で stale を
  filter**（conditional: append-only himo は verify を skip = fast path）。churn 由来の
  dup は read で dedup。compaction は後付け最適化（未実装、#99 で追跡）。
- `rebuild()` は no-op 化（互換で残置）。Cylinder は open 後 lazy build + live 維持。

**互換性**: 公開 API・on-disk format・wire 不変。`unique_count` / `total` は churn した
himo で over-count になる（append 数ベース、compaction #99 まで）。append-only では従来通り正確。
読みは live semantics（snapshot なし）— read-while-write の held snapshot は #100 へ切り出し。

**観測 API 追加**: `Engine::himo_cylinder_backing_bytes(himo)` — Cylinder が確保する eid
backing の総 bytes（メモリ会計・double-buffer 検知）。

**検証**:
- **unit**: `append_bucket` / `lockfree_cylinder` の並行 test（1 writer + N reader、破損なし）、
  `no_double_buffer_backing_bound`（backing < 2× = double-buffer していない厳密証明、実測 1.28×）。
- **統合**: `issue95_lockfree_read`（並行 pull・値更新 stale の verify filter・**同期 tie
  ×4 thread の並行 write** = write_lock regression test、修正を外すと crash することを確認済み）。
- **loom model check** (`tests/loom_append_publish.rs`、`#![cfg(loom)]`): AppendBucket の
  publish protocol（writer が slot 書込→`len.store(Release)`、reader が `len.load(Acquire)`→
  prefix 読み）を de-epoch した model で全 interleaving を model check。**範囲は単一 backing の
  publish handshake のみ**（grow/swap + epoch 解放は loom 非対応につき対象外、そちらは Miri +
  `grow_under_read` stress で補完）。1 writer + 1/2 reader で torn read / data race ゼロ。
  `Release`→`Relaxed` に落とすと loom が torn read を検出して落ちることを確認済み
  （再現手順は test 冒頭コメント）。手書き model なので `append_bucket.rs` の ordering 変更時は
  model の同期が必要（相互参照コメントあり）。
  実行: `RUSTFLAGS="--cfg loom" cargo test --test loom_append_publish --release`。
- **model-based property test** (`tests/engine_model_proptest.rs`): tie/tie_text/untie/delete/
  reopen のランダム op 列（proptest、200 case × ≤40 op）を参照 oracle（`BTreeMap`）と毎 op 後に
  厳密照合。**Number と Tag himo を跨いで**（Number は Column 直値、Tag は Vocabulary intern
  した vid で read path が違う）、`pull_raw` / `get` / `get_text` / 2-cond `query` を網羅。
  値更新→削除→再 tie→reopen の組み合わせで stale/dedup/verify/rebuild を自動生成 + shrink。
  engine crate に proptest dev-dep を追加。
- **破壊テスト** (`tests/issue95_stress.rs`): `churn_storm_exact`（20k×40 round の値更新で
  bucket を stale だらけにし、並行 read の構造 invariant を保ちつつ quiesce 後の pull が
  live 集合と厳密一致）、`crash_recovery_compacts`（churn→drop→reopen で Cylinder が column
  から rebuild され stale が消える）、`grow_under_read`（dense 配列 realloc 多発 × 旧配列を
  掴む reader で epoch 解放が安全）。
- **fault-injection** (`tests/oplog_recovery_fault.rs`): ① file 縮小 truncate（7 点）— WAL は
  固定容量 pre-allocate なので capacity guard の **clean Err が仕様**（crash しないことを検証）。
  ② tail zero 化（5 点、file size 不変 = torn write の現実的模擬）/ ③ byte-flip（8 offset）—
  graceful かつ Ok なら pull が**書いた集合と完全一致**（body msync 済み = 開けた以上 1 件も
  欠けない）、**最低 1 case は Ok**（全 case Err の vacuous pass を弾く guard。この guard 導入で
  旧 truncate テストが実は全 Err の空振り passだったことを検出し、② を追加した）。
  body sync 前 crash（未 checkpoint tail の replay）は subprocess crash harness が要るので
  #98 ④ の範囲。
- **Miri UB 検証**: `append_bucket` 全 test + `lockfree_cylinder` の dense 系 test を Miri
  **Tree Borrows** で回し UB なしを確認（unsafe 表面 = `from_raw_parts` over `UnsafeCell`、
  epoch `defer_destroy` はこの範囲で全て踏む。sparse path は `Mutex` + `HashMap` で unsafe なし）。
  crossbeam-epoch 0.9 は Stacked Borrows 非互換（内部 intrusive list、既知）なので TB +
  `-Zmiri-ignore-leaks` で回す（epoch 遅延解放の exit 時 garbage を除外）。concurrent/大量 test は
  `cfg!(miri)` で縮小。
- **bench** (`examples/lockfree_engine_bench.rs`、実 Engine 経路): A. 巨大 bucket を 4 reader が
  clone し続けても drain は同オーダー（write は long read に stall しない、減少分は CPU 帯域
  contention であって lock 待ちではない）。B. writer が同 bucket を叩き続けても pull_raw の
  p50/p99 latency が idle と同オーダー（read は write に stall しない）。C. cylinder backing
  1.28×（メモリ ~1x、double-buffer なし）。
- engine lib 200 + 統合/破壊 5 + schema/sql/sync 全 green。prototype 実測（`examples/lockfree_bucket_probe`）で
  write starvation 214ms → 解消、verify tax 0.85〜4.5 ns/elem（`examples/verify_tax_probe`）。

## 0.12.2 — 2026-07-11

### Fixed — dirty open が vocab index 予約全域を物理コミットする問題 (#92 / #56 ③)

crash 相当の落ち方 (flush せず drop / `process::exit` = `clean_flag=0`) をした DB を
write open するたび、 `Vocabulary::rebuild_index_into` が **index 予約全域
(`index_cap`×13B) を zero-fill** してから live entry を再挿入していた。 index region は
fixed cluster で mmap 済みだが **sparse** (物理ブロック未確保) なので、 この全域
書き込みが sparse ページを 1 枚残らず物理化 → **live vocab 数と無関係に `index_cap`
比例の物理コミット**が起きていた (#56 で ①② は fix 済だが ③「rebuild は used slot
だけ touch する」提案が未実装のまま残存)。 `create_growable_with_capacity` は
`vocab_max_entries = cap×16` なので大 pool ほど深刻 (cap=1M で dirty reopen 一発
+~200MB、 cap=16M で ~3.5GB)。 消費側 CLI の「空 DB でも起動が pool 比例で重い」
の主因。

- **全域 zero-fill を廃止**し、 既存 on-disk index の上へ live entry (id 0..count) を
  **再挿入するだけ** に (used-slot only touch)。 append-only vocab の count が単調な
  ことを利用:
  - 通常の落ち方では on-disk index は data と consistent → 全 entry が dup 一致で
    **書き込みゼロ** (触るのは live slot が載る数ページのみ)。
  - torn write で index が count より遅れ (slot 欠落) → 空 slot へ再挿入して self-heal。
  - torn write で index が count より先行 (`vid >= count` の「未来」slot 残存) →
    live entry ではないので `slot_hash` 一致でも `get(vid)` を呼ばず読み飛ばす guard を
    `rebuild` / `lookup` / `index_insert` に一貫追加 (OOB と誤 dedup を防ぐ)。 通常運用の
    committed slot は必ず `vid < count` なので **hot path は無影響** (guard は crash
    復旧後のみ発火)。
- **readonly open の RAM 肥大も同時に解消**: dirty DB の readonly open は heap の
  shadow index に rebuild するが、 同じ zero-fill が shadow (calloc で sparse) の全
  ページを touch し `index_cap` 比例の RSS を食っていた。 zero-fill 撤廃で O(count) に。

**互換性**: on-disk format 不変 (v7 のまま)、 wire 不変、 API 不変。 純粋な内部 open
経路の fix。 既に旧挙動で膨らんだ DB の**コミット済み物理を回収**する shrink 経路は
別スコープ (本 fix は今後の bloat を防ぐ)。

**効果 (`issue92_dirty_footprint` bench, live vocab 5 件)**:

| cap | index region | dirty reopen 増分 (before → after) |
|----:|----:|---|
| 256K | ~54MB | +18,112 KB → **+0 KB** |
| 1M | ~218MB | +204,720 KB → **+0 KB** |
| 4M | ~832MB | +843,680 KB → **+0 KB** |

**検証**: `issue92_dirty_index_full_commit` (別プロセス `process::exit` で dirty 化 →
reopen 増分 < 4MB、 fix を戻すと fail する regression guard)、 `vocabulary` unit 3
(consistent 再挿入 / torn-behind self-heal / torn-ahead の OOB 回避)、 全 workspace
test green。

## 0.12.1 — 2026-07-11

### Changed — `LeafStore` の cell offset を word 単位化 + region cap を選択式に (#90)

`LeafStore` (#88 / 0.12.0) の cell 参照・`high_water`・free-list が **生 byte offset
の u32** だったため leaf region が ~4.29GB でハードキャップだった。 slot は
`2^off_shift` aligned で確保されるので **offset の下位 bit は常に 0** = **word offset
(`byte >> off_shift`)** で持てば、 列幅も indirection も増やさず cap を拡げられる。

- cell handle / `high_water` / free-list を **word 単位** に (slot header の
  `slot_size` / `len` は byte のまま)。 region cap = `u32::MAX << off_shift`:

  | scale (`LeafScale`) | off_shift / align | cap |
  |---------------------|-------------------|-----|
  | `Gb16` (default)    | 2 / 4B            | ~16GB |
  | `Gb32`              | 3 / 8B            | ~32GB |
  | `Gb64`              | 4 / 16B           | ~64GB |

- **選択式**: `create_full_with_leaf_scale` / `create_growable_with_leaf` で
  `LeafScale` を指定 (default `Gb16`)。 大きい scale ほど slot alignment (padding)
  が粗くなるので、 小さい payload は `Gb16`、 wiki 型 workload の大 payload × 巨大
  working set は `Gb32`/`Gb64`。 予約 `leaf_data_size` は選んだ scale の cap 以下を検証。
- `off_shift` は leaf region header に self-describing に記録。
- `leaf_footprint()` / `MigrationStats.leaf_footprint` を **`u64` (byte)** に
  (16GB 超を表せるよう u32 から拡張 — 呼び出し側の型注釈のみ影響)。

**互換性 (patch に収まる理由)**: on-disk format は v6 → v7 に上がるが、

- **既存 v6 DB は無改変で動く**: v7 engine は v6 region を header の `off_shift == 0`
  (= byte offset) として **read-through** で開く (migration 不要、 4GB cap のまま)。
- **wire / sync は完全に不変**: offset は各 node ローカルの storage 詳細で wire に
  乗らない (`TieLeaf` は生 bytes を運ぶ)。 → **peer 同時アップグレード不要**、
  v6/v7 node 混在でも収束する。
- 既存の create API・tie/read 挙動・reclaim は不変 (additive)。
- **唯一の非互換**: v7 で作った DB は **0.12.0 engine では開けない** (word offset を
  byte と誤読するため version gate で reject)。 = 新規 DB は 0.12.1 以降が必要。
  既存 DB を 4GB 超に伸ばしたい場合は v7 で作り直す (v5→v6 migration の出力は
  従来通り byte-offset の v6)。

**検証**: `leaf_store` unit 10 (word encoding / cap 16-64GB / 5GB sparse で 4GB 超
offset の往復 / shift 2·4 の churn reclaim / v6 byte 互換)、 `issue90_leaf_scale` 3
(scale reopen 永続 / reclaim / cap 超過 reject)、 全 workspace test green。

## 0.12.0 — 2026-07-11

### Changed — `Leaf` を vocab から剥がし reclaim 対応 store に載せる (#88): high-churn Leaf の単一 DB 無限運用

`content()` → `Leaf` 統合 (0.9.0 #81) 以降、 高 churn な `Leaf` 値 (wiki 型 workload の
毎 event content 等) が **共有辞書 vocab に単調 append され、 delete しても回収
されない** 問題 (#88)。 `Leaf` は先が無い終端ノード = 単一所有・dedup 不要なのに、
append-only-never-reclaim の vocab に入るから貯まる。 対策は「vocab に reclaim を
後付け」ではなく **`Leaf` を vocab から出し、 単一所有・reclaim 対応の専用 store に
載せる** こと。

- **`LeafStore`**: 単一所有・dedup 無し・reclaim 対応の可変長 value store。
  free-list (offset→size の BTreeMap) + 隣接空き coalesce + 末尾空きは high_water
  を retract。 live は動かさない (compaction 非搭載 = footprint 有界化には不要)。
  free-list は非永続 = open 時に live cell から再構成。
- **routing**: `Leaf` の tie / read (`get_text` / `get_content` / `get_entity`) /
  delete / untie / sync が `LeafStore` を経由。 **`Tag` は従来通り vocab** (dedup
  される共有辞書性が活きる)。 reserved-table 内の `Leaf` (`_sync_ops.payload` 等)
  も vocab 据え置き。
- **wire**: `Op::TieLeaf{eid, himo_name, himo_kind, bytes}` を新設し、 旧 `Leaf`
  sync (`Op::Vocab{vid}` + `Op::Tie`/`TieNamed`) を置換。 受信側の
  `(author,vid)→local_vid` remap が消える。
- **create tunable**: `Engine::create_full_with_leaf(.., leaf_data_size)` で
  leaf region 予約サイズを指定可 (`Some(0)` = leaf region 無し = v5 相当)。

**footprint bench** (rolling retention, 20000 rounds / window 200 / content 1KB):

| rounds | before (`Leaf`→vocab, 回収なし) | after (`LeafStore`, reclaim) |
|-------:|-------------------------------:|-----------------------------:|
|   4000 |  3.91 MiB | 0.20 MiB |
|  20000 | 19.53 MiB | 0.20 MiB |

before は round に線形増加 (retention delete でも vocab は戻らない)、 after は
live 集合 ~200×1KB で **平坦・有界** (20000 rounds で 99x)。 = 単一 DB の無限運用が
可能に。 perf: query / scan / `Number` get は不変、 text read (`Tag`/`Leaf`) のみ
routing 分岐で ~+1 ns/attr。

**format v5 → v6 / wire は breaking**: v6 は末尾に leaf region を持ち、 `Leaf` sync
は `TieLeaf` に変わる。 **全 peer 同時アップグレード必須** (0.11 peer とは Leaf 経路が
非互換)。 v5 DB は open 自体は可能だが leaf region が無いため **`Leaf` reclaim は
効かない** (= 下記 migration が必要)。

#### Migration ガイド (v5 → v6)

既存 v5 DB を移送して `Leaf` reclaim を有効化する:

```rust
// src は不変、 dst に新 v6 DB を書く (default leaf region size)。
Engine::migrate_file_v5_to_v6("old.ecdb", "new.ecdb")?;
// leaf region size を指定する版 / bytes 版もあり:
Engine::migrate_file_v5_to_v6_with_leaf(src, dst, leaf_data_size)?;
let (v6_bytes, stats) = Engine::migrate_bytes_v5_to_v6(src_bytes, leaf_data_size, &[])?;
```

- 末尾に leaf region を新設し、 各 `Leaf` himo の live cell (旧 vocab vid) を辿って
  vocab bytes を `LeafStore` へ移し、 cell を leaf offset に書換える。 vocab / entity
  / himo / content は byte 単位で引き継ぐ (in-place file 手術ではなく copy + tail
  追加)。
- `.tables` sidecar はコピーし、 **reserved-table の `Leaf` は移送しない**
  (reopen で `.tables` 復元 → vocab 経路に戻るため)。
- **旧 `.oplog` は引き継がない** (dst の stale `.oplog` は削除)。 v5 の `Leaf` tie op
  は旧 wire 形で移送後の cell と不整合になり replay が巻き戻すため、 dst は fresh
  oplog で開く (= main file の現在状態を checkpoint とみなす)。
- **既知 trade-off**: 移送した旧 `Leaf` bytes は vocab に orphan として残る
  (`stats.vocab_orphan_bytes_left`)。 vocab 自体の compaction は本 migration の
  対象外 = 目的は「以後の `Leaf` 書込みを reclaim 対象にし、 成長を止める」こと。
  既に満杯の DB は「dead vocab (一度きりの sunk) + reclaim される `LeafStore`」に
  なり成長は止まる。 dead vocab の回収が要るなら別途 vocab-compact。

**検証**: `LeafStore` churn の footprint 有界性 (free 無効化で growth 再現の
falsify 付き)、 `issue54` の orphan test 更新 (`Leaf` は vocab を汚さない)、
`issue88_migration` 4 test (移送 read 整合 / reclaim 稼働 falsify / already_v6
no-op / file 非破壊)、 sync の `TieLeaf` 収束、 全 workspace test green。

## 0.11.1 — 2026-07-06

### Added — postings-only な `.etxt` build + 生候補 API (#84 の第一歩): 索引が本文を二重化しない

全文検索の `.etxt` (ETXT) が原文を自前保持していた分を、 DB 本体の本文 (0.9.0
#81 の `_c_` Leaf 値) と二重化しない経路を追加。 driving consumer (判例の全文検索)
では incremental index ではなく **この冗長性解消**が #84 の実要件だった。

- `TextSearch::save_postings_only` / `write_to_postings_only` (下層 `NgramIndex` /
  `storage` にも): Doc Index / Text Data を省いた原文非保持 index を書き出す。
  substring 検証は caller が DB 本体の原文で行う前提
- `TextSearch::candidates` (生 bigram 候補、 `.contains()` 検証なし) を公開 —
  postings-only index で偽陽性除去を caller 側に委ねる入口
- `has_text()` を `MappedIndex` / `NgramIndex` / `TextSearch` に追加
- postings-only index を `open_mut` / `from_bytes_mut` で in-memory rebuild
  しようとすると `Unsupported` で弾く (原文が無い = index からは再構築不可、
  source から作り直す方針)

**format 互換**: ETXT header の `reserved[0]` に `FLAG_TEXT_OMITTED` を立てるだけで
**version bump なし**。 原文保持の書き出しはバイト等価、 旧 reader も postings-only
file を `doc_count=0` として無害に読める (非 breaking = patch)。 consumer 側
(判例の全文検索の build / search handler) の差し替えは別途。

## 0.11.0 — 2026-07-06

### Added — 逆写像 (request10 / #76 根治): write-back 正式サポート、 multi-writer p2p 完成

どの peer もどの entity に書けるようになり、 衝突はカード (himo) 単位の HLC LWW
が裁く。 0.9.0 #76 の single-writer guard (= translated foreign entity への
write は local-only) を根治で撤去。

- `EidTranslator` に逆写像 (translated local → 元 entity の世界番号) を追加。
  `.eidmap` sidecar から両方向を復元 (**sidecar format 不変**)
- 翻訳キーを record の書き手から **eid の産みの親 (`eid_peer`)** に統一 —
  `Engine::resolve_remote_eid` / `resolve_remote_eid_existing` から author 引数を
  撤去 (= engine public API breaking)
- oplog → `_sync_ops` bridge が replica への self-authored write を **元 entity の
  世界番号に宛名を書き戻して再署名・発送** (`oplog::resign_with_eid` 新設。
  lsn / HLC / author は維持 = LWW identity 不変)
- **残る制約**: Ref 値が translated local を指す write は発送されず local-only +
  一度だけ warn (wire の u32 value に世界番号 u64 が入らない、 wire 拡張の
  follow-up)。 0.10.x まではこの経路が silent に断片化していたので封鎖でもある
- **全 peer 同時アップグレード必須**: wire format は不変だが意味論が変わる
  (0.10 peer は書き手キーで翻訳するため、 非 author write を受けると断片化する)
- 検証: 3 peer 収束 / reopen 永続 / LWW 双方向 round-trip / ref guard の 4 test
  (`writeback_reverse_eidmap.rs`) + falsify 実演 (逆写像を無効化すると収束系
  3 test が「元 entity に着弾しない」で正しく落ちる)

## 0.10.0 — 2026-07-06

命名の一括整理 release。 breaking rename 2 本 (`TenantView → Scope` /
`HimoType → ValueType`) を同梱。 **file format / wire format は完全不変 —
データ migration・peer 同時アップグレードとも不要**、 ソースコードの機械的
置換のみで移行できる。

note: 0.9.0 の migration ガイドで 「0.10 予定」 と言及していた逆写像実装
([[request9]]) は本 release には**入っていない** — 0.11 以降にスライド
(replica write-back の local-only 制約は 0.9.0 記載のまま)。

### Changed — `HimoType` → `ValueType` rename

engine の `HimoType` は 「himo の型」 に見えて実は 「value (= カード裏面) の
格納方式」 を選ぶ enum だった (名前と実態の乖離、 glossary §12.10)。 全 crate で
rename、 **variant (`Number` / `Tag` / `Leaf` / `Ref`) は不変**。

| 旧 | 新 |
|---|---|
| `HimoType` | `ValueType` |
| `Engine::himo_type(himo)` | `Engine::value_type(himo)` |
| `Engine::himo_type_at(idx)` | `Engine::value_type_at(idx)` |

schema 層の `ColumnType` は名前・variant とも不変 (column は schema 層の
正規語彙のため)。

### Changed — `TenantView` → `Scope` rename (#24)

`enchudb-schema` の tenant view API を rename。 **schema crate の public API
breaking (= minor bump 必須)、 file format / wire format / engine API は完全
不変 — データ migration は不要**で、 下記のソースコード置換のみ。

「Tenant」 という use-case 名が 「engine 内に tenant 概念がある」 という誤読を
実際に引き起こしたため (#24 起票の経緯)、 機構そのものの名前に変更: 実体は
**table 名前空間の prefix レンズ**であり、 multi-tenant はそのユースケースの
1 つにすぎない。 旧 `as_view` の 「view」 も SQL VIEW (仮想 row 集合) と紛らわしい
ため同時に廃止 (「view」 という語は将来の仮想 row 集合系機能のために温存)。

#### Migration ガイド

機械的置換で完了する (挙動変更なし):

| 旧 | 新 |
|---|---|
| `TenantView<'a>` | `Scope<'a>` |
| `TenantViewMut<'a>` | `ScopeMut<'a>` |
| `db.tenant(name)` | `db.scope(name)` |
| `db.tenant_mut(name)` | `db.scope_mut(name)` |
| `db.as_view()` | `db.as_scope()` |
| `db.as_view_mut()` | `db.as_scope_mut()` |

`Scope::prefix()` / `get_table` / `list_tables` の意味論・prefix 規約
(`{name}.`)・overhead は不変。 example は `tenant_view_demo` → `scope_demo` に
rename。

## 0.9.0 — 2026-07-03

content store を Leaf himo に統合する構造改定 (#81) + 2026-07-03 全体監査
(31 findings、 GitHub #74-#79) の一括修正。 **wire format 変更 (`Op::TieNamed`
追加) と挙動変更 (create/INSERT のエラー化) を含むため minor**。 DB file format
は不変 — 既存 DB はそのまま開ける (migration 手順は下記)。

### Migration ガイド

- **全 peer 同時アップグレード必須**: sync wire に `TieNamed` (tag 6) が増えた。
  0.8 peer は未知 op として skip するため、 混在運用すると content 系 op が
  サイレントに落ちる。 wire version 混在は非サポート (運用判断 2026-07-03)。
- **既存 DB file はそのまま開ける**: 旧 content region は読み取り専用アーカイブ
  として凍結され、 `get_content` は新経路 (`_c_{key}` himo) → 旧 region の順で
  read-through する。 データ書き換え・再構築は不要。 新規書き込みは全て Leaf 側に
  入る (旧 region が育つことはもう無い)。
- **エラーハンドリングの追加が要る箇所**:
  - `Engine::create*` は既存 path に対して `io::ErrorKind::AlreadyExists` で
    失敗する (今までは既存 DB を**サイレントに clobber** していた)。 「あれば
    開く、 なければ作る」は open → 失敗時 create に書き換えること。
  - SQL の plain `INSERT` は重複 PK で `DuplicatePk` エラーを返す (今までは
    重複行がそのまま入った)。 upsert 意図なら従来通り `INSERT OR REPLACE`。
- **`_c_` prefix の列名は予約**: schema 層の列名 validation が `_c_` 始まりを
  reject する (content 互換 himo の名前空間)。
- **レプリカへの write-back は local-only (#76)**: 翻訳済み foreign entity への
  非 author peer の書き込みは、 その peer のローカルでは効くが **sync には
  流れない** (silent 発散を guard で停止 + 初回 warn)。 双方向編集が要る場合は
  0.10 予定の逆写像実装 ([[request9]]) を待つこと。
- **制約 (known limitation)**: concurrent DB への Ref 列追加は不可 (`add_column`
  が Unsupported を返す)。 `add_column` の再実行は名前一致のみで冪等判定し、
  型違いは検出しない。

### Changed — content store → Leaf 統合 (#81, #79 の根治)

- **`content()` / `content_async` / `get_content` は互換 API として維持**しつつ、
  実体を「`_c_{key}` Leaf himo の lazy 定義 + tie」に変更。 consumer 16 repo は
  再コンパイルのみで移行 (key が静的リテラルのみである事は横断調査で確認済み)。
- 専用 content store 構造 (mod-16 key hash index) を書き込み経路から撤去。
  監査で content 系に集中していた 7 findings — key hash 衝突・8B index torn
  read (#79)、 hash15 tombstone sentinel 衝突、 Content reorder buffer 非永続 +
  eviction ロスト (#78)、 sync `content()` の WAL 漏れ、 delete 時の content
  残留 — は**構造ごと消滅**。
- WAL/wire の `Op::Content` は emit 廃止 (decode は残置 = 旧 oplog は読める)。
  代わりに `Op::TieNamed` (op_type 7 / wire tag 6) を追加: himo full name +
  kind + vid を運ぶ self-describing tie で、 peer 間で himo_id 空間が揃わない
  動的定義 himo を同期できる。 受信側は `ensure_himo_named` で lazy 定義。
- sync の Content reorder buffer (0.8.19) を撤去 — TieNamed は自力で entity
  写像を作れるため退避が不要になった。
- 内部: himo registry を `AppendVec` (固定 capacity・lock-free read) 化し、
  `&self` で himo を動的定義できるようにした (`ensure_himo_dynamic`)。

### Fixed — 監査 findings (#74-#79)

- **#74 (critical)**: `GrowableMap::grow_to` の並行呼び出しで ftruncate が
  file を**縮小**しえた (mmap 済み領域が SIGBUS / silent data loss)。 grow を
  Mutex 化し、 fstat で現サイズ未満への ftruncate を禁止。
- **#75 (critical)**: oplog の同一プロセス並行 append が flock (open file
  description 単位 = プロセス内は素通し) で直列化されず、 offset 衝突で record
  を相互破壊しえた。 プロセス内 `append_lock` Mutex を flock の前段に追加。
- **#77 (durability/並行性)**: `open_readonly` が index rebuild で mmap に
  書いていたのを真の非破壊に (shadow index へ rebuild)。 recovery は body
  msync 完了後にのみ checkpoint を前進。 checkpoint head は Commit append 前に
  snapshot、 cursor は committed 終端まで。 `next_sync_lsn` を open 時に
  rehydrate。 EntitySet bitmap を AtomicU8 化 (free の二重投入防止)。 consumer
  thread panic を poisoned 状態として伝搬 (無限 spin 廃止)。 vocab 4 GiB 超の
  create を reject。 flush 後最初の write で clean flag を確実に落とす。
- **#78 (sync)**: 署名/ACL reject された record を pull cursor が飛び越えて
  永久 gap になる問題 — cursor を `min_rejected_hlc` で clamp し次回再検証。
  HTTP bootstrap に `.eidmap` / `.tables` sidecar を同梱 (`GET
  /bootstrap/{eidmap,tables}`、 旧 server は 404 → fallback)。 Delete 適用
  条件の doc を実装に合わせ訂正。
- **#76 (sync)**: レプリカ側で翻訳済み entity に書いた op が author peer の
  op として bridge され silent 発散する経路を guard (local-only 化 +
  warn-once)。 逆写像による本対応は 0.10 候補。
- **#79 / #59 (API 契約・破損耐性)**: create 系の clobber (上記 migration 参照)。
  oplog open 時の header 検証 + truncate された末尾の安全 recover。 未知
  op_type の警告を rate-limit。 engine header の sanity check (CRC=0 経路の
  bounds)。 ngram `MappedIndex` の全 bounds 検証 (panic → `io::Error`)。 blob
  put の fsync + 既存 blob の内容検証。 query_lang `~ <eid>` の存在チェック。
- **#73 (schema)**: 既存 table への列追加 — `add_column` API と、 既存 table を
  含む superset での `define_table` 再宣言が末尾列を自動 migration する経路を
  追加。 名前衝突で型が異なる再宣言は `SchemaConflict` で loud に失敗。
  concurrent (oplog) DB でも列追加可 (Ref 列を除く、 上記制約参照)。
- **`oplog_sync` の同期契約 2 件** (0.9.0 release 検証中に sync テストの稀な
  取りこぼしとして発見・根治):
  - `flush_writes` が op queue の apply しか待たず、 WAL record queue (op 先行・
    record 後追い #77-H4) に record が残ったまま返る窓があった。 直後の
    `oplog_sync` が record の入っていない WAL に Commit + fsync + checkpoint し、
    「fsync 済みのはずの write」が crash で消える / sync 転送から 1 tick 消える。
    WAL record queue にも push/append counter 対を追加し両 barrier を待つ。
  - `oplog_sync` (caller thread) は checkpoint を進めるが `_sync_ops` への
    transfer をしないため、 consumer tick の ring reset (head == checkpoint で
    発火) が bridge 未了の committed record を wipe しえた — その record は
    **sync から永久に消える**。 `oplog_sync` 内と consumer の `try_reset` 直前の
    両方で transfer を走らせ、 「bridge が追いつくまで ring を畳まない」を
    構造的に保証。 回帰テスト:
    `oplog_sync_bridges_all_records_pushed_before_it`。
- SQL: `OFFSET` を実装。 `DISTINCT` / `GROUP BY` / `HAVING` は silent に
  無視せず `Unsupported` を明示 return。
- RAG: reopen 時に BM25 index を再構築 (今までは空のまま検索 0 件)。
- ACL: 未配線なのに permission 制御があるかのように読めた docs を実挙動
  (in-memory・非永続・未 enforce) に訂正。 実装は需要が出たら別 request。

## 0.8.21 — 2026-07-03

同一プロセス writer 二重 open の無期限 flock ハングを fast-fail に変える bugfix (#80)。
file format / wire format 不変。 挙動変更は「ハングしていたケースがエラーを返す」のみで、
正常動作していたコードには影響しないため **patch** として release。

### Fixed

- **同一プロセスで writer を二重 open すると flock(LOCK_EX) で無期限ブロックする**
  ([#80](https://github.com/Mutafika/enchudb/issues/80)): flock は open file
  description 単位のロックのため、 同一プロセスからの 2 回目の writer open は
  block 検知できず、 fast-fail もタイムアウトも無い診断不能なハングになっていた。
  プロセス内 registry (canonicalize した lock path の set) を flock の前段に追加し、
  重複 open は `ErrorKind::WouldBlock` +
  `"... is already open for writing in this process"` で**即エラー**を返す。
  - **別プロセス** writer との排他は従来通り blocking flock (sqlite 互換、 不変)。
  - readonly open は writer lock を取らないので従来通り併存可。
  - migration: 同一プロセス二重 open の旧挙動は実質デッドロックなので、 依存して
    いた正常コードは無いはず。 pool / cache 層で並行 cold-open が起き得る consumer
    は `WouldBlock` を catch して既存ハンドルの reuse (single-flight) に繋ぐこと。
  - 「既存の共有ハンドルを返す」 (プロセス内 open-file レジストリの完全形) は
    第 2 段として別途検討。

## 0.8.20 — 2026-06-26

`enchudb-text` を `enchudb-ngram`(primitive) + `enchudb-textsearch`(policy) に分離する
refactor (#69/#70)。 crate 名は変わるが file format / magic `ETXT` は不変で既存 `.etxt` は
そのまま読めるため、 データ互換は保たれる **patch** として release。 downstream は dep
差し替え + 型名リネームのみ。

### Changed

- **`enchudb-text` を `enchudb-ngram`(primitive) に改名し、テキスト検索を
  `enchudb-textsearch`(policy) に分離**
  ([#69](https://github.com/Mutafika/enchudb/issues/69)): `enchudb-text` は実体が
  bigram 部分一致エンジンだが名前が「検索」という正体を隠していた。法令グラフの消費側アプリの機械検索で
  断片 `出力` が `入出力` の部分文字列として無関係条文を引き込むノイズ調査から、用途が
  逆である事が判明（**人間の対話検索 = 部分一致が正解** `接地`→`接地極` ／ **機械 =
  フレーズ完全一致が欲しい**）。これは bug でなく substring の正しい挙動なので、関心を
  分離した:
  - `enchudb-ngram` = index プリミティブ。bigram 抽出 / posting / intersect →
    **候補 doc id**（`NgramIndex::candidates` / `scan`）。検索意味論は持たない。
  - `enchudb-textsearch` = ポリシー。候補 + `.contains()` 検証 → 正確な部分一致
    （`TextSearch::search`）。クレート名は「`text` が検索を隠す」不満を直す意図で
    `textsearch`（= search over text）。機械向けフレーズ完全一致は入力フレーズを 1 単位で
    渡せば同じ path で扱える（issue option (a)、専用 `enchudb-phrase` は未実装）。
  - file format / magic `ETXT` は不変。既存 `.etxt` はそのまま読める。
  - 旧 `TextEngine` は `TextSearch` にほぼ同型で移行（dep 差し替え + 型名リネーム）。
    downstream（法令グラフ / 法令検索 / ほか消費側アプリ）は別 repo で dep 差し替えが要る。

## 0.8.19 — 2026-06-23

cross-peer eid 翻訳 (#9)。 foreign eid のサイレント上書きを直す bugfix。 public API +
`.eidmap` sidecar を足すが file format / wire format は不変、 既存 DB は再 build のみで
上がれる (sidecar 不在 = 空 translator = 旧挙動)。 完全 backward-compatible・migration
不要のため **patch** として release。

### Fixed

- **cross-peer sync で foreign eid がサイレント上書きを起こす**
  ([#9](https://github.com/Mutafika/enchudb/issues/9)):
  EntityId は peer ごとの空間だが、 `Syncer::apply_one` が受信 record の eid を
  翻訳せず raw で apply していた。 foreign eid の local 部が受信側の既存 entity の
  local slot と衝突すると、 その entity をサイレントに上書きしてデータを失っていた
  (LWW の `HlcStore` も foreign eid を local として keying していた)。 engine に
  `EidTranslator` (`(author_peer, foreign_local) → local_eid` 写像) を内蔵し、 apply
  時に 4 op (Tie/Untie/Delete/Content) 全てを翻訳。 初見の foreign entity には himo の
  table 内に fresh な local eid を払い出す (= local entity と同じ allocator、 衝突しない)。
- **cross-peer ref が壊れる** (#9): Ref himo の value 自体が foreign target eid なので、
  同じ translator で ref の target table 空間に翻訳。 forward ref も target entity 自身の
  Tie と同じ local に収束する。

### Added

- `Engine::resolve_remote_eid` / `resolve_remote_eid_existing` / `himo_is_ref` /
  `resolve_remote_ref_value` / `eid_translator` — sync 層が apply 時に foreign eid を
  翻訳するための primitive。
- `.eidmap` sidecar — 翻訳写像を `.tables` と同じ trigger で atomic 永続化。 reopen /
  `snapshot_export` で復元され、 再 sync で重複 entity を払い出さない。

### Hardened (post-merge review pass)

- **破損 sidecar で open 時 OOM abort を防ぐ**: `.eidmap` / `.tables` の deserialize が
  header の `count` を信用して `Vec::with_capacity(count)` していた。 torn / 破損で巨大な
  count を引くと数 GB の確保要求で process が abort しえた。 `count` を残りバッファ長で
  cap し、 `.eidmap` は上限超過を破損とみなして空 translator に fallback。
  回帰テスト: `huge_count_eidmap_sidecar_does_not_oom`。
- **`snapshot_export` の sidecar 整合性**: body msync 後に古い on-disk `.tables` /
  `.eidmap` をコピーしていたため、 直近 consumer tick (≤100ms) 以降に翻訳された entity が
  snapshot の `.eidmap` に載らず、 restore 後の再 sync で重複 entity を払い出しえた。 copy
  前に現 in-memory 状態を再 persist して body と sidecar を整合させる。
- **`peer_id == 0` で sync する foot-gun を検知**: 未設定 (= 0) の node 同士が sync すると
  author 0 == self 0 が identity 翻訳に落ち #9 の衝突が再発する。 `apply_records` が
  self_peer == 0 で foreign record を apply する時に一度だけ警告する。 own-op replay は
  author == self が正しく identity なので翻訳 semantics は変えず、 設定漏れだけ surface する。
- **Content-before-Tie の配送順序ロスを解消**: entity の Tie より先に Content が別 pull で
  届くと、 確保先写像が無く skip → cursor 前進で永久ロストしていた。 未着 entity 宛の
  Content を `(author_peer, foreign_local)` 別の pending buffer へ退避し、 対応する Tie /
  Untie が写像を作った直後に drain して apply する。 Content は key 単位 LWW で他 op と
  独立なので遅延適用しても可換。 buffer は `MAX_PENDING_OPS` で bound。 回帰テスト:
  `content_before_tie_is_buffered_then_applied`。
- **foreign Delete tombstone を `.eidmap` v2 で永続化 (削除済み entity の復活を防止)**:
  `HlcStore` は永続化されず gossip-off では foreign op が local oplog に載らないので、
  reopen 後に foreign tombstone が消え、 削除済み entity が stale Tie で復活しえた。 `.eidmap`
  を v2 に拡張し各写像 entry に foreign Delete の HLC を載せて persist、 reopen 時 (peer_id は
  header から復元済み) に HlcStore tombstone を seed する。 v1 ファイルは tombstone 無しとして
  読める (後方互換)。 回帰テスト: `foreign_delete_tombstone_survives_reopen`。

### Notes / 残る制約

- 翻訳写像は **peer-local**。 oplog / sync wire には載らない (各 peer が独立に翻訳)。
- **`set_peer_id` を sync 前に必ず呼ぶこと**: multi-peer では各 node に非 0 の peer_id を
  設定する (未設定だと上記 foot-gun ガードが warn する)。
- **foreign LWW watermark の永続化は tombstone のみ**: 削除の復活 (resurrection) は v2 で
  塞いだが、 非 tombstone の per-himo watermark は依然 reopen 時に local oplog からのみ
  再構築する。 full re-pull は HLC 順序非依存で収束するので通常は問題ないが、 stale な
  非削除 Tie が partial に再配送されると一時的に古い値が載りうる (= 次の新しい op で
  上書きされる、 削除復活より軽微)。 完全な watermark 永続化は follow-up。
- **配送順序の残り**: Content は buffer したが、 **Tie より先に届いた Delete** (新しい
  Delete が entity の Tie より先に来るケース) は依然 skip する (Delete を buffer すると
  tombstone-slot LWW と順序干渉するため意図的に保留)。 一度も Tie されない content-only
  entity 宛の Content は cap まで buffer に残る。 汎用的な retry は follow-up。 なお Untie は
  確保 (`resolve_remote_eid`) 経由で slot を anchor し untie HLC を記録するので、 out-of-order
  な古い Tie は LWW で正しく弾かれる (skip ではない)。
- **cross-peer ref は phantom target を作る**: ref value は wire に target の local 部しか
  載らない (peer bits drop)。 ref が **author 以外の peer** の entity を指す場合、 翻訳は
  `(author_peer, local)` で誤った peer に解決し target table に phantom entity を払い出す。
  本物の target が後で sync されても別 slot に落ちて収束しない。 現状 **同一 peer 内 ref のみ**
  正しく sync される。 wire に ref target peer を載せる format 拡張は follow-up。
- `.eidmap` / `.tables` に per-file CRC は無い。 破損 / torn (bogus huge count 含む) は parse
  失敗 → 空 fallback + 再 sync で復旧 (open は abort しない)。 CRC 付与は将来候補。
- `gossip_remote_apply` が ON の場合の relayed append は現状 local_eid で append する。
  gossip 転送の厳密な正しさには元の foreign eid で append すべきで、 別 commit で body-eid /
  relay-eid を分離予定。 default は off。

## 0.8.18 — 2026-06-22

robustness fix 4 件。 **file format / wire format / public API いずれも不変**、
0.8.17 から再 build のみで上がれる patch release。

### Fixed

- **oplog ring buffer が production で reclaim されず 16MB で全 append が drop**
  ([#63](https://github.com/Mutafika/enchudb/issues/63) /
  [#64](https://github.com/Mutafika/enchudb/pull/64)):
  `try_reset` が `auto_reset` フラグで gate されていたが、 `set_auto_reset(true)`
  は test でしか呼ばれず production では常に no-op。 ring が一度も reset されず
  `head` が 16MB (= 既定 oplog capacity) に達した時点で以降の append が全て
  `WAL full` で drop され、 long-running writer の変更が静かに失われていた。
  gate を撤去し、 `head == checkpoint && pending == 0` の領域を無条件 reclaim。
  consumer tick / graceful drain の両経路で発火。
- **ring reset 後に書いた record が sync から無言で欠落** (#64 の回帰):
  `try_reset` が head/checkpoint だけ巻き戻して bridge cursor (`sync_ops_offset`)
  を放置するため、 reset 後の append が `_sync_ops` へ転送されず `publish_since`
  が取りこぼしていた。 `Engine::reset_sync_ops_offset()` を追加し try_reset 成功時に
  cursor も巻き戻す。 回帰テスト `records_after_ring_reset_are_still_synced` を追加。
- **readonly open が DB を dirty 化する** ([#56](https://github.com/Mutafika/enchudb/issues/56)):
  `open_readonly` でも共通 open path が無条件で clean flag を 0 に倒し msync して
  いたため、 read-only のはずの open が file を物理的に書き換え、 次回 open で
  full index rebuild を誘発して DB を太らせていた (wiki.ecdb: live ~70KB に対し
  physical 155MB)。 readonly では clean flag を一切触らない真の非破壊 open に。
  (② Drop で flush せず / ③ dirty rebuild の予約全域 zero-fill は別途。)
- **schema upsert の PK 一意性が並行で破れて重複行ができる**
  ([#60](https://github.com/Mutafika/enchudb/issues/60)):
  並行 mode で 2 thread が同一 PK を upsert すると、 両方が lookup→allocate で
  別 eid を払い出す TOCTOU で重複行ができていた。 `TableInner` の per-table
  `upsert_lock` で lookup→allocate→PK tie を直列化 (別 table は並行のまま)。
  16 thread が同一 PK を同時 upsert → 1 行になる回帰テストを追加。
  (SQL 層は独立した別 table 実装のため対象外。)

### Notes

- [#36](https://github.com/Mutafika/enchudb/issues/36) (`schema_meta_entity`
  panic) は 0.8.7 で既に撤去済みだったため、 再現シナリオを test で確認した上で
  close。 コード変更なし。

## 0.8.17 — 2026-06-10

全コード監査 (issue #57–#61) で洗い出した **設計判断不要・後方互換** な堅牢性
fix を 1 本にまとめた safe cluster。 file format / wire format 完全不変、
**0.8.16 から再 build のみで上がれる**。 header CRC 拡張 (#58①) / PK 一意性の
所有 (#60) / capacity panic の Result 化 (#59 の API 破壊部分) は format or API
変更を伴うため本 release から除外、 別途。

### Fixed

- **oplog append 失敗が silent な op 欠落になる** ([#57](https://github.com/Mutafika/enchudb/issues/57)):
  engine の tie/untie/delete 経路は `let _ = wal.append(..)` で失敗を握り潰す。
  oplog 容量到達時 (`OutOfMemory`) に **mmap body は更新されるが op が stream に
  載らない** ため、 `publish_since` で tail する peer が変更を恒久的に取りこぼす。
  完全な伝播 / 修復経路は別 issue だが、 まず**検知可能**にするため
  `OpLog::wal_full_err()` の単一地点で **1 秒 1 行** rate-limit の warning を
  emit (0.8.15 の persist warning と同温度)。 silent loss を止める。
- **`OpLog` の `pending_writes` が panic で leak** ([#58](https://github.com/Mutafika/enchudb/issues/58) ②):
  `fetch_add` → `append_inner` → `fetch_sub` 直列のため `append_inner` panic で
  counter が +1 のまま残り、 `try_reset` (`pending_writes == 0` 条件) が永久に
  発火しなくなる。 RAII ガード (`pending_guard`) で panic 経路でも均衡させ、
  `append` / `append_many` / `append_relayed` の 3 経路に適用。
- **schema sidecar の serialize がエスケープなし** ([#61](https://github.com/Mutafika/enchudb/issues/61)):
  `.schema` の format は table/column 名を `|` `;` `:` 改行・ relation `->` で
  連結するため、 名前にこれらが入ると round-trip で schema 破損。
  `TableBuilder::build()` で table 名 + 全 column 名を `validate_schema_name` で
  検証し、 予約文字を含む名前を `BadValue` で弾いて silent corruption を止める。
- **FFI が `catch_unwind` ゼロで panic が UB に化ける** ([#59](https://github.com/Mutafika/enchudb/issues/59) の安全部分):
  engine 層の panic (capacity / 破損 file / edge 値) が `extern "C"` 境界を
  unwind して越えると未定義動作。 engine に触れる 6 関数 (`open` / `create` /
  `close` / `exec` / `query` / `result_free`) を `catch_unwind` でくるみ、
  panic を error code に潰す。 result accessor 8 関数は bounds-check 済みの
  materialized data を読むだけで panic しないため guard 不要。

### Tests

各 fix の **新挙動**に対する回帰テストを追加 (= 既存テストの「壊れてない」ではなく
「fix が効いてる」を固定):

- #61 — `issue61_name_validation` 5 件 (予約文字を弾く / 正常名は通る)。
- #57 — `append_returns_err_when_full_not_panic`: 極小 capacity で満杯にして
  `append` が panic せず `OutOfMemory` の `Err` を返すことを固定。
- #58② — `pending_writes_balanced_on_append_panic`: `#[cfg(test)]` の fault
  injection で `append_inner` を deterministic に panic させ、 RAII ガードにより
  `pending_writes` が leak しない (counter が 0 に戻る) ことを検証。 旧来の
  `fetch_add → inner → fetch_sub` 直列ならこのテストは fail する。
- #59 — `guard_i32_converts_panic_to_error_without_aborting` /
  `guard_i32_passes_through_normal_return`: FFI guard が closure の panic を
  `ENCHUDB_ERROR` に潰し process を abort させない / 正常時は素通しすることを固定。

### 除外 (別 issue / 設計判断あり)

- #58① record header の CRC 拡張 — 既存 `.oplog` の CRC 再計算が必要で
  on-disk 互換に影響。 `REC_VERSION` gate 込みで別途。
- #60 PK 一意性の所有層決定 (SQL 素 INSERT 無検査 + schema upsert TOCTOU) —
  engine が atomic upsert primitive を持つか「保証しない」と明文化するかの判断。
- #59 capacity panic (`entity_set` / `content_store` / `vocabulary`) の Result 化 —
  public write API の signature 破壊を伴う。

## 0.8.16 — 2026-06-09

`HimoType::Leaf` の re-tie / remove で発生する vocab orphan (= 死蔵 vid) を
**読み取り専用**で実測する `Engine::vocab_orphan_stats()` API + CLI `.orphans`
を追加。 issue [#54](https://github.com/Mutafika/enchudb/issues/54) の scope に
合わせ **検出のみ**、 reclaim / compact は将来 release。 file format / wire
format 完全不変、 **0.8.15 から再 build のみで上がれる**。

### Added

- `enchudb_engine::VocabOrphanStats` struct (`vocab_total` / `live_vids` /
  `orphan_vids` / `live_bytes` / `orphan_bytes` + `dead_ratio()` helper)。
- `Engine::vocab_orphan_stats()` — Tag / Leaf 全 himo の `unique_values()` を
  union して live vid 集合を作り、 `(0..vocab.count())` との差を orphan として
  返す。 vocab / himo は一切変更しない pure read-only。 計算量は
  `O(vocab_total + Σ unique_values.len())`。
- CLI `.orphans` — REPL の dot command として上記 stats を表示。

### 背景

`vocab.insert` (= Leaf 用の dedup なし append) は re-tie / remove で旧 vid を
回収しないため、 long-lived な curated store (= 元ソースから rebuild しない
タイプ、 例: 消費側アプリの memory / room store) で vocab data が単調増加。 同アプリの
`wiki.ecdb` は live 45 entity に対し物理 155 MB (~3.4 MB/entity) と観測され
ており、 大半が orphan と推定 (= この API で初めて実測可能に)。

### scope 外 (follow-up)

- vocab `compact()` API: live vid だけ残して data / offsets / lookup index を
  詰め直す reclaim 経路。 oplog watermark との grace (= 未消化 WAL が旧 vid を
  replay に要する間は free 不可) が前提。 別 issue で扱う。
- 大規模 DB 向けの BitVec / streaming 化: 現実装は `Vec<bool>` で
  `vocab.count()` bit 確保するため、 vocab 1B vid で 1 GB RAM。 巨大 DB は
  別 issue で対応。

## 0.8.15 — 2026-06-04

ENOSPC 起因の warning スパムと sidecar 破損時の DB 読取不能 (issue
[#52](https://github.com/Mutafika/enchudb/issues/52)) を fail-readable / self-heal
で根治。 file format / wire format 完全不変、 **0.8.14 から再 build のみで
上がれる**。

### Fixed

- **persist warning の rate-limit** (= ターミナル不能化): `try_persist_tables`
  の失敗時 `eprintln` を **1 秒 1 行**に rate-limit (`Engine.last_persist_warn_ms:
  AtomicU64` + CAS 前進)。 disk full 等で consumer thread が毎 batch 失敗 →
  ターミナルに warning が秒間数百件流れる現象を抑止。 メッセージ末尾に
  ` (rate-limited to 1/s)` を付与して抑止中であることを明示。
- **sidecar 破損で全 DB 読取不能** (= 致命的 fail-closed):
  - `.tables` (engine sidecar) parse 失敗を `InvalidData` で識別、
    `.tables.corrupt-<unix_ts>` に rename して退避 → anonymous fallback で
    engine open を続行 (`crates/enchudb-engine/src/engine.rs`)。
  - `.schema` (schema sidecar) も同様に parse 失敗を catch、
    `.schema.corrupt-<unix_ts>` に rename → 下流の legacy blob / engine
    synthesize fallback に流す (`crates/enchudb-schema/src/lib.rs`)。
  - これまで `.schema` 破損は `Database::open` 全体を fail させていたため、
    CLI / アプリ等の consumer が **disk full からの recovery 後も DB を
    全く開けなくなる** 状態に陥っていた。 今回 fail-readable 化で engine の
    `list_user_tables` から table 定義を再 synthesize できるようになり、
    破損 sidecar を「警告 + 退避ファイル」 として処理して継続。
- **`.tables.tmp` / `.schema.tmp` self-heal**: open 時に残骸 tmp file を明示削除。
  既存 persist 経路は `truncate(true)` で上書きするため通常は不要だが、 disk
  full → recovery 後の確実な clean state を保証する safety net。

### 影響範囲

すべての user が恩恵。 特に:
- 高頻度 write workload (= 消費側アプリ / CLI / 時系列解析の消費側アプリ等 ingest 系) が
  ENOSPC を踏んでも terminal を失わない。
- disk full → recovery で `.schema` 破損が起きた DB を、 再 deploy なしで
  そのまま再 open 可能 (= synthesize で table 復元)。

### 残課題 (将来 release)

- mmap body (`.ecdb`) は default 16M entities で予約サイズ ~25 GiB (sparse)。
  ENOSPC で touched page が全 reserve に行き渡って疎→密に化けるため、
  default を小さく (= `create` の最小値を採用) するか lazy growth に
  変更する検討は別 issue 推奨。
- WAL append が ENOSPC で partial write を残す可能性 → atomic-rename と同等の
  fsync-before-checkpoint pattern は維持されているが、 head pointer の rollback は
  入っていない。 mid-record corruption は WAL recover (`OpLog::recover`) が
  最後の commit までで truncate するので read path には影響しない。

## 0.8.14 — 2026-06-03

`TableBuilder::cardinality(n)` を追加。 schema 列に distinct 値数の hint を渡せる
ようになり、 **その列を group key にした集計 (`group_sum` / `group_min` /
`group_max` / `histogram`) が dense + 並列 fast path に乗る** ([#46])。

これまで `Database::build()` は全列を `define_himo(.., 0)` で定義していたため、
engine の `group_dense_cap` が常に `None` を返し、 table 層の group 集計が HashMap
fallback + 並列無効に固定されていた (= 1M 行の全件 GROUP BY で ~5.2ms)。
`.cardinality(20)` で hint を渡すと dense `acc[g] += v` path に乗り、 同 workload で
**~443µs (seq dense) / ~152µs (par dense)** に短縮、 in-process DuckDB
(~580µs–1.6ms) を上回る。 `examples/vs_db.rs` の 4-way bench (enchudb / sqlite /
duckdb / lmdb) で GROUP BY を含む全 10 項目を enchudb が制覇。

cap=0 (= hint 未指定) の挙動は不変で **後方互換 100%、 既存コードは影響なし**。
reopen でも `max_values` は engine metadata に persist + restore されるため、 build
時に `.cardinality()` を渡せば hint は保持される。

file format / wire format 完全不変、 **0.8.13 から再 build のみで上がれる**。

### Added

- `enchudb_schema::TableBuilder::cardinality(n)` — 直前に宣言した列の cardinality
  hint。 `BucketCylinder` の size hint になり、 `n ≤ 65536` のとき group dense path
  を有効化する。
- `examples/vs_db.rs` に LMDB (heed, in-process mmap KV) を追加して 4-way 化
  (enchudb / sqlite / duckdb / lmdb)。
- `examples/group_sum_cap_probe.rs` — cap 有無での `group_sum` 速度差の probe。

### 既知の制約

- dense path は `n ≤ 65536` (= `cyl_max_values`) の low-cardinality group key 限定。
  高 cardinality group key では HashMap path のまま ([#46] で議論)。
- `Table::add_column` / reopen 経路は依然 cap=0 で define するが、 build 時に
  `.cardinality()` を渡せば reopen は engine 側 persist で hint を保持する。

[#46]: https://github.com/Mutafika/enchudb/issues/46

## 0.8.13 — 2026-06-03

`TableBuilder::build()` を reopen 時 idempotent に。 issue
[#50](https://github.com/Mutafika/enchudb/issues/50) で消費側のサーバが踏んだ
crash-loop bug を根治。 file format / wire format 完全不変、 **0.8.12 から再
build のみで上がれる**。

### Fixed

- **`TableBuilder::build()` が "already exists" を recoverable に扱わない** (=
  migration crash): `load_schema` (`crates/enchudb-schema/src/lib.rs:622-630`)
  は `define_table` の `"already exists"` を recoverable として handle してたが、
  public `TableBuilder::build()` 経路は同じ error を bail させていた非対称。
  multi-tenant shared-pool で deploy 越しに engine sidecar (`.tables`) が
  table 定義を蓄積していく場合、 schema blob (`.schema`) と divergence した
  状態で `db.table("foo").build()` が
  `define_table(foo) failed: table 'foo' already exists` で fail して
  server crash-loop に陥っていた (消費側サーバの production で観測)。
  既に `v0.8.2-flush-patch` branch に `5ebc5b6` として fix 済だったが master
  に merge 漏れ。 今回 cherry-pick で master に取り込み。
- regression test を `crates/enchudb-schema/tests/issue50_build_idempotent.rs`
  に追加 (= 修正前 fail 確認済み、 修正後 pass)。

### 影響範囲

`Database::open` (or `open_with_oplog`) 直後に `db.table(...).build()` を呼ぶ
migration / re-declare pattern を使う user のみ。 single-shot `Database::create`
+ declare + finalize の通常 flow は影響なし。

## 0.8.12 — 2026-06-03

**CRITICAL data-loss fix**。 sync 経路で foreign peer から届く Tie / Content op を
apply する際、 `next_local` を前進させていなかったため、 後続の `entity_in` が
既に live な local id を再払出 → user の新規 save が既存 entity を上書きする
silent data loss。 issue [#47](https://github.com/Mutafika/enchudb/issues/47) で
消費側アプリが踏んだ症状。 0.8.5 以降の全 sync user に影響、 0.8.12 へ即時更新を推奨。

file format / wire format 完全不変、 **0.8.11 から再 build のみで上がれる**。

### Fixed

- **`remote_tie_apply` / `remote_content_apply` が `next_local` を進めない** (=
  data loss): WAL recover 経路 (`apply_oplog_op`) は 0.8.1 で
  `advance_table_next_local_for` を呼ぶよう修正済みだが、 sync 経路
  (`remote_*_apply`) には同 fix が入っておらず非対称だった。 結果として、
  Mac↔Android 等の peer sync で foreign eid が `entities.ensure_live(local)`
  された後も `table.next_local` が古いまま据置 → 次の `entity_in` が
  `fetch_add(1)` で live local を払出し、 schema 層の `tie_value` で既存 entity
  に被せ書きしてしまう。 両 `remote_*_apply` に
  `Self::advance_table_next_local_for(&self.tables, local)` を 1 行追加して根治。
  regression test を `crates/enchudb-engine/tests/issue47_remote_tie_next_local.rs`
  に追加 (= 修正前 `new_locals=[20, 21, 22]` collide with `foreign_locals=[20, 21]`
  で fail、 修正後 fresh local を返して pass)。

### 影響範囲

sync mode (`open_with_oplog` + `enable_sync`) で、 自 peer が複数の foreign peer
から記録を受信している環境のみ。 単一 peer / 非 sync 利用は無影響。 production
で消費側アプリ (Mac-Android 2 peer) が「Share Intent で URL 追加するたびに 1 件
silent loss」 として観測した重大 bug。

## 0.8.11 — 2026-05-31

`transfer_oplog_to_sync_ops` の **lock 不在** と **自己再帰 sync 循環** の
2 件の sync bug を fix。 stress_10k_cycle test の flaky 化 (= 0.8.0 以降ずっと
潜在化) を根治。 production sync running で `_sync_peers` / `_sync_ops` 自身の
write が peer に飛ばないよう正しく除外される。 file format / wire format
完全不変、 **0.8.10 から再 build のみで上がれる**。

### Fixed

- **`transfer_oplog_to_sync_ops` の race condition** (= 重複転送): 0.8.0 で
  `concurrentize_with_oplog` の background consumer thread が自動 transfer を
  呼ぶようになったが、 手動呼び出しと並列実行すると `from = sync_ops_offset.load`
  → records pull → row insert → `offset.store` の 4 step が race し、 同じ
  records が複数回 row insert される (= reclaim 後の残骸として残る) bug。
  `Engine` に `transfer_lock: Arc<Mutex<()>>` を追加し、 transfer 全期間を排他化。
  lock 競合は per-fsync 頻度 (= 100ms 周期) で hot path 影響なし。

- **自己再帰 sync 循環** (= `_sync_peers` / `_sync_ops` 自身の write が queue に
  入る): `ack_sync` の watermark update が `_sync_peers` table への row write、
  および `transfer_oplog_to_sync_ops` 自体が `_sync_ops` table への row write
  を生み、 これらが WAL に積まれて次の自動 transfer で `_sync_ops` queue に
  入る循環構造だった。 結果として:
  - `_sync_peers` 残骸が peer に sync record として配信される (= local-only
    state なのに transmit、 設計上意味なし)
  - `_sync_ops` 自身が無限ループ的に self-transfer される可能性
  - reclaim 後の残骸蓄積 (= stress_10k_cycle の `final_pending` が ~2500 に
    膨れる根本原因)

  fix: transfer 内の records loop で `_sync_ops` / `_sync_peers` の eid_range に
  入る `Tie` / `Untie` / `Delete` / `Content` op を skip。 `Commit` (= barrier)
  と `Vocab` (= global sync 必須) はそのまま通す。

### Tests

- `crates/enchudb-engine/tests/destructive_0_7_0.rs` の `stress_10k_cycle`:
  手動 transfer の `transferred >= 10_000` assert を `pending_sync_ops().len()`
  ベースに書き換え (= 0.8.0+ semantics で 手動 transfer の return value は race
  で 0 になりうるため)。 10/10 連続実行で安定 pass。

### 互換性

- **file format / wire format 完全不変**
- **0.8.10 から再 build のみで上がれる**
- 既存の `transfer_oplog_to_sync_ops` 公開 API は不変、 内部実装のみ変更
- ack の `_sync_peers` write は変わらず local 永続化される (= 復旧用)、
  ただ peer に sync record として配信されない (= 正しい挙動)

### sync 経路への影響 (= positive)

- production sync running で peer 間 traffic から無駄な `_sync_peers` /
  `_sync_ops` records が消える (= sync queue の純度向上)
- reclaim path の残骸蓄積が解消、 long-running sync で 安定的に sync queue
  size が抑えられる


## 0.8.10 — 2026-05-31

#43 対応。 **Schema `Query` の終端に集計 chain API を追加**。 `where_*` で絞った
sub-set に対する scalar 集計 (`min` / `max` / `sum` / `count_col`) と GROUP BY
集計 (`group_sum` / `group_min` / `group_max`) と `histogram` が、 schema 層の
fluent chain として完結できるようになった。 これまで sub-set 集計をしたいアプリは
engine 直叩き (= cylinder + `pull_himo_stored_many_into` + 手書き loop) に堕ちて
いたが、 schema が責務として持つ layout / 並列化を吸収できる。 file format / wire
format 完全不変、 **0.8.9 から再 build のみで上がれる**。

### Added (Engine、 9 API)

既存 eids 版 (`sum` / `count` / `min` / `max` / `group_*`) は seq のみだったので、
0.8.10 で並列版を追加 + histogram_eids 系を新規追加:

- `Engine::sum_eids_par(himo, eids) -> u64`
- `Engine::count_eids_par(himo, eids) -> u32`
- `Engine::min_eids_par(himo, eids) -> Option<u32>`
- `Engine::max_eids_par(himo, eids) -> Option<u32>`
- `Engine::group_sum_eids_par(group, sum, eids) -> Vec<(u32, u64)>`
- `Engine::group_min_eids_par(group, val, eids) -> Vec<(u32, u32)>`
- `Engine::group_max_eids_par(group, val, eids) -> Vec<(u32, u32)>`
- `Engine::histogram_eids(himo, eids, vmin, vmax, n_buckets) -> Vec<u32>` (seq)
- `Engine::histogram_eids_par(himo, eids, vmin, vmax, n_buckets) -> Vec<u32>`

### Added (Schema `Query` 終端、 8 API)

`where_*` chain の終端として:

- `Query::count_col(col) -> Result<u32>` — sub-set 内で col が tie された数
- `Query::sum(col) -> Result<u64>`
- `Query::min(col) -> Result<Option<u32>>`
- `Query::max(col) -> Result<Option<u32>>`
- `Query::group_sum(group, sum) -> Result<Vec<(u32, u64)>>`
- `Query::group_min(group, val) -> Result<Vec<(u32, u32)>>`
- `Query::group_max(group, val) -> Result<Vec<(u32, u32)>>`
- `Query::histogram(col, vmin, vmax, n_buckets) -> Result<Vec<u32>>`

使用例 (= 時系列解析の消費側アプリの dominance 集計の書き換え想定):

```rust
// 0.8.9 までは engine 直叩きが必要だった (= schema 層を素通り)
// 0.8.10:
tel.where_eq("session", sess).min("speed")?
tel.where_eq("session", sess).group_min("driver", "speed")?
tel.where_eq("session", sess).histogram("speed", 0, 360, 30)?
tel.where_range("speed", 100, 300).group_max("lap_no", "elapsed_ms")?
```

### 実装方針

- 並列化は `eids.par_chunks(16k)` で chunk 並列、 stored_slice 直 view を
  indirect access (= `col[eid_local(e)]`) で scatter read
- `_range_par` (= sequential SIMD) と違い cache-unfriendly な scatter access に
  なるが、 thread 並列度で稼ぐ
- 閾値 `PAR_RANGE_THRESHOLD = 64_000` 未満では seq fallback (= API 透明)
- Schema `Query` 終端は `find()` で eids を取得 → engine `_eids_par` に bind の
  薄い wrapper、 col 名は `{table}.{col}` の himo 名に解決

### Tests

- `crates/enchudb-engine/tests/eids_par_aggregations.rs` (7 件): par == seq、
  連続 eid 集合では `_range_par` と一致、 飛び飛び (= 不連続) 動作、
  histogram edge case、 閾値以下で seq fallback。
- `crates/enchudb-schema/tests/query_aggregations.rs` (6 件): scalar /
  GROUP BY / histogram の各終端、 空 sub-set、 unknown col の Err、
  `where_range` との組み合わせ。

### 互換性

- **file format / wire format 完全不変**
- **0.8.9 から再 build のみで上がれる**
- 既存 `Query::find` / `find_one` / `count` / `limit` は変更なし
- 既存 eids 版 `Engine::sum/min/max/group_*` は引き続き seq 版として使える

### Reference

- [#43] design: enchudb-schema の Query 層に集計 chain API を追加


## 0.8.9 — 2026-05-31

#39 対応。 bulk column scan の **rayon 並列化** 系 API を `_par` suffix で追加。
12M row scan で `min_range` / `max_range` が **9-15x** 高速化、 `histogram_range`
が **6.2x**、 reduce 系 (`sum` / `count`) が 2x。 callsite が並列で OK と分かって
る場面 (= 大規模 read-only scan、 時系列解析 / 4.5M 行規模の消費側の analytical hot path)
向け。 file format / wire format 完全不変、 **0.8.8 から再 build のみで上がれる**。

### Added (Engine、 9 API)

- `Engine::sum_range_par(himo, lo, hi) -> u64`
- `Engine::count_range_par(himo, lo, hi) -> u32`
- `Engine::min_range_par(himo, lo, hi) -> Option<u32>`
- `Engine::max_range_par(himo, lo, hi) -> Option<u32>`
- `Engine::group_sum_range_par(group, sum, lo, hi) -> Vec<(u32, u64)>`
- `Engine::group_min_range_par(group, val, lo, hi) -> Vec<(u32, u32)>`
- `Engine::group_max_range_par(group, val, lo, hi) -> Vec<(u32, u32)>`
- `Engine::range_scan_par(himo, lo, hi) -> Vec<EntityId>`
- `Engine::histogram_range_par(himo, lo, hi, vmin, vmax, n_buckets) -> Vec<u32>`

### 実装方針

- 閾値 `PAR_RANGE_THRESHOLD = 64_000` 要素未満では **seq fallback** (= 既存
  `_range` API を呼ぶ)。 thread spawn overhead が利益を上回らないため、 callsite
  は規模を意識せず `_par` を呼んで良い (= API として透明)。
- chunk 粒度は `16_384` 要素 (= 64KB、 L2 cache friendly)。 `par_chunks` または
  `chunk index` の `par_iter` 経由で並列。
- HimoStore は内部に `RwLock<BucketCylinder>` を持つが、 `stored_slice` は
  immutable な mmap view (= read 中 lock 不要) なので thread-safe。
- group 系の sparse path (= HashMap merge コストが重い) は seq fallback。
  dense path のみ並列化 (= thread-local `Vec<u64>` で scatter add → reduce で
  要素ごと加算)。

### 実測 (12M row、 M2 Max、 12 hardware thread)

| query | seq | par | speedup |
|---|---|---|---|
| `sum_range` | 1.3 ms | 0.7 ms | 1.96x |
| `count_range` | 1.2 ms | 0.7 ms | 1.68x |
| `min_range` | 16.6 ms | 1.8 ms | **9.33x** |
| `max_range` | 8.5 ms | 0.6 ms | **14.79x** |
| `group_sum_range` (8 group) | 193.8 ms | 184.9 ms | 1.05x |
| `group_min_range` (8 group) | 198.7 ms | 188.3 ms | 1.06x |
| `group_max_range` (8 group) | 162.1 ms | 157.4 ms | 1.03x |
| `range_scan` (hit ~10%) | 9.3 ms | 4.9 ms | 1.90x |
| `histogram_range` (10 bucket) | 38.6 ms | 6.3 ms | **6.17x** |

`group_*` 系は cap = 8 で per-chunk acc 構築 + reduce merge の orchestration cost
が支配的、 並列メリットが小さい (regress していないので OK 扱い)。 `min`/`max`
は branch ありで NEON auto-vec が効かないため seq が遅く、 並列化で局所 reduce
ができて大爆速。 `sum`/`count` は 12M row を 1ms で完走するほど NEON が効いて
おり、 並列化の orchestration が 50% 食う。

### Tests

- `crates/enchudb-engine/tests/range_par.rs` (8 件): par 結果が seq と一致、
  閾値以下で seq fallback、 空範囲 / 大規模での動作確認。

### bench

- `examples/par_scan_bench.rs`: 12M row で 9 query の seq / par 比較を一発実行。
  `cargo run --release --example par_scan_bench` で再現可能。

### 期待 impact (= 時系列解析 / 野球データの消費側)

- 時系列解析の dominance 集計: lap 別 column scan の min/max 系が dominant cost
  だったので、 9-15x の improvement で全体 1.95s → 数百 ms 級になる見込み。
- 野球データの消費側の球種別 max velo / 投手別 min ERA: 同様に大幅改善。

### Reference

- [#39] perf: bulk column scan の rayon 並列化


## 0.8.8 — 2026-05-31

#38 対応。 0.8.6 の `sum_range` / `group_sum_range` pattern を **min / max /
group_min / group_max / histogram** に拡張。 時系列解析 / 野球データの消費側で callsite
に散在していた手書き min/max loop を engine primitive に集約できる。 file
format / wire format 完全不変、 **0.8.7 から再 build のみで上がれる**。

### Added

- `Engine::min_range(himo, lo, hi) -> Option<u32>` — `[lo, hi)` eid 範囲の
  column 直 scan で最小値を求める。 全 missing なら None。 stored 形式の
  `0 = missing` を skip する以外は branchless tight loop。
- `Engine::max_range(himo, lo, hi) -> Option<u32>` — 同様に最大値。
- `Engine::group_min_range(group, val, lo, hi) -> Vec<(u32, u32)>` — 2 column
  lockstep scan で group 別 min。 `group_sum_range` と同じ dense / sparse
  切替 (= `group_dense_cap` 経由)。 dense path では `mins_stored[g] != u32::MAX`
  を「データ有り」判定に使い、 seen tracking を省略。
- `Engine::group_max_range(group, val, lo, hi) -> Vec<(u32, u32)>` — 同様に max。
  dense path は `maxs_stored[g] != 0` を判定に使用。
- `Engine::histogram_range(himo, lo, hi, vmin, vmax, n_buckets) -> Vec<u32>` —
  値域 `[vmin, vmax]` を `n_buckets` 等分した頻度ヒストグラム。 範囲外の値は
  drop (clip ではない)、 戻り値長は常に `n_buckets`。 `n_buckets == 0` /
  `vmin > vmax` のときは空 Vec。
- Schema `Table` API:
  - `Table::min(col) -> Option<u32>`
  - `Table::max(col) -> Option<u32>`
  - `Table::group_min(group, val) -> Vec<(u32, u32)>`
  - `Table::group_max(group, val) -> Vec<(u32, u32)>`
  - `Table::histogram(col, vmin, vmax, n_buckets) -> Vec<u32>`

  いずれも `sum` / `group_sum` と同じく、 `table_eid_range` を auto-bind して
  engine の `_range` primitive を呼ぶだけの薄い wrapper。

### Tests

- `crates/enchudb-engine/tests/range_min_max_histogram.rs` (8 test): 基本動作、
  値 0 を含むケース、 dense path、 部分範囲、 histogram edge case
  (`n_buckets == 0` / `vmin > vmax` / 値域外 drop / `vmin == vmax`)、
  eids 版 `min` / `max` との整合性。
- `crates/enchudb-schema/tests/aggregations_min_max_histogram.rs` (5 test):
  Table API wrapper の基本動作、 空 table、 group_min / group_max、 histogram
  基本、 histogram edge case、 sum / count_col との整合性。

### Performance impact

- 時系列解析の dominance 集計 (lap 別 segment min / corner max): callsite の per-lap
  手書き loop が 1 関数呼び出しに圧縮可能。 30〜50% の追加短縮見込み (= [#38])。
- 野球データの消費側 (球種別 max velo / 投手別 min ERA 等): 同様に手書き loop 撲滅。
- 詳細 bench は次 patch で計測予定。

### Reference

- [#38] feat: group_min / group_max / histogram の column scan primitive 追加


## 0.8.7 — 2026-05-30

schema 永続化を **`.schema` sidecar に移行**、 0.6.x 以来の `schema_meta_entity`
(= anonymous entity に blob を載せる方式) を撤去。 4.5M 行規模などの engine 直構築
DB を `Database::open` した時の panic を根治。 file format / wire format 完全
不変、 **0.8.6 から再 build のみで上がれる**。

### Fixed

- **engine 直構築 DB を `Database::open` で開くと panic** (= 4.5M 行の消費側の
  pitch DB で表面化): 旧実装は `__enchu_schema_meta__` marker himo の存在を
  前提に `ensure_schema_entity` で `eng.entity()` (= anonymous) を呼んでいたが、
  `define_table` 後 anonymous は close されており panic していた。
  `.schema` sidecar に永続化方式を切替えることで marker 依存を撤廃、
  engine 直 DB でも `.tables` + himo_types から fallback 復元できる
- **schema 永続化が anonymous entity 経由だった構造問題**: 0.7.0 で table API
  が engine 層に降り `.tables` sidecar 化された時点で本来撤去すべき残骸 (=
  issue note "schema_meta_entity は 0.7.0 の名残") を解消

### Added

- **`.schema` sidecar** (= `{db_path}.schema`): schema 情報を tmp file → fsync →
  rename で atomic write、 `Database::create` / `finish_*` / Drop で書き出し、
  `Database::open` で読み込み。 PK / column type / relations を完全に持つ
- **`Engine::db_path() -> &str`**: schema crate が sidecar path を組み立てる用
- **`Engine::himo_count() / himo_name_at(idx) / himo_type_at(idx)`**: engine 直
  DB からの schema synthesize fallback で iterate するための accessor
- **`Engine::fk_refs_for_table_named(name)`**: relation 復元用 accessor

### Changed (= 旧 API 全部内部撤去、 公開 API 不変)

- `Database` struct から `marker_himo_id` / `schema_meta_entity` field 削除
- `SCHEMA_META_HIMO` / `SCHEMA_BLOB_HIMO` / `SCHEMA_MARKER` 定数を `LEGACY_*`
  にリネーム (= 0.8.6 以前で書かれた DB 読み込み path 専用)
- `ensure_schema_entity` 削除 (= panic source 撤去)
- `Database::create*` / `open*` / `wrap_concurrent` の `define_himo(SCHEMA_META_HIMO, ...)`
  撤去
- `TableBuilder::build` の eager `ensure_schema_entity()` 呼出撤去

### Migration (= 自動)

| 経路 | 動作 |
|---|---|
| 0.8.7 で新規作成 | `.schema` sidecar に保存 |
| 0.8.6 以前で作成 → 0.8.7 で open | legacy blob 読み込み → 次 persist で `.schema` sidecar に migrate |
| engine 直構築 → 0.8.7 で open | engine `.tables` + himo_types から fallback 復元 (= **PK は不明扱い**、 schema rebuild で upsert 可) |

### Unchanged

- file format / wire format / `WireRecord` encode / HLC / signature 完全不変
- 0.8.6 で追加された Table::sum / group_sum / count_col API 不変
- sidecar fsync coalesce (= 0.8.2) の挙動も不変

### test

- workspace 全体: **439 passed / 0 failed / 26 ignored** (= 0.8.6 比 +2)
- 新規 `engine_built_db_open.rs` 2 件: engine 直 DB の Database::open / 新規 DB
  の `.schema` sidecar 書き出し検証

### 0.8.6 consumer 向け migration

なし。 `cargo build` で 0.8.7 binary。 既存 DB は自動 migrate (= legacy blob
読み込み → `.schema` sidecar 書き出し)。 engine 直で構築した DB は
fallback 復元で開けるようになる。

## 0.8.6 — 2026-05-30

table-scoped 集計の primitive と schema API を整備、 vs DuckDB bench を
3-way で実測。 「DuckDB に負ける」 と言われていた **範囲 BETWEEN / SUM** を
enchudb 上回りに反転、 GROUP BY だけ scatter write の NEON 制約で
DuckDB に届かず (= 別 algorithmic work)。 **file format / wire format 完全
不変、 0.8.5 から再 build で上がれる**。

### Added — Engine 層 (primitive)

- **`Engine::sum_range(himo, lo, hi) -> u64`**: `[lo, hi)` eid 範囲の
  column 直 scan で sum。 stored_slice (= mmap u32 view、 zero-alloc) を
  branchless tight loop で reduce、 LLVM が NEON 4-wide SIMD に
  auto-vectorize。 1M rows / M2 Max で ~100µs
- **`Engine::group_sum_range(group_himo, sum_himo, lo, hi)`**: 同 range で
  GROUP BY + SUM。 dense cap 経路は acc[g] += v の scatter accumulate
  (= NEON native scatter なし、 algorithmic 制約あり)
- **`Engine::count_range(himo, lo, hi) -> u32`**: stored != 0 を branchless
  cast で popcount
- **`Engine::range_scan(himo, lo, hi) -> Vec<EntityId>`**: column 直線 scan
  で範囲 filter (= BucketCylinder reverse union を避ける fast path)。 hit 率
  高い range query で 18x 高速化
- **`Engine::table_eid_range(name) -> Option<(u32, u32)>`**: table 名で
  eid range を引く schema 連携用

### Added — Schema 層 (= README 推奨 user-facing API)

- **`Table::sum(col) -> u64`**: 当該 table の column 合計。 内部で
  `engine.sum_range(table_himo, eid_range_lo, eid_range_hi)` に bind
- **`Table::group_sum(group, sum) -> Vec<(u32, u64)>`**: 同じく
  group_sum_range に bind
- **`Table::count_col(col) -> u32`**: count_range に bind

→ user code は 1 行: `orders.sum("amount")` / `employees.group_sum("dept", "salary")`

### Added — 基盤 primitive

- **`Column::values_u32() -> &[u32]`**: packed mmap → u32 slice view (= zero
  copy、 pointer cast)
- **`HimoStore::stored_slice() -> &[u32]`**: stored 形式 (0 = missing) のまま
  callsite に露出。 SIMD 集計の入口

### Bench (= 真の vs DuckDB)

- `examples/vs_sqlite.rs` を `examples/vs_db.rs` に rename + DuckDB
  in-process (= duckdb crate bundled feature) を追加。 旧 stale な
  `crates/enchudb-engine/examples/battle_vs_duckdb.rs` (= CLI subprocess、
  公正でない) は削除
- 9 query を schema 層 API 経由で 3-way 比較 (= enchudb / sqlite / duckdb)
- **8/9 で enchudb 勝利** (= filter / lookup / 範囲 / SUM / COUNT / MIN/MAX)、
  GROUP BY のみ DuckDB が 8x ↑ (= scatter write 制約、 別 work)

### Measurements (M2 Max / 1M rows / same thermal state)

| query           | 0.8.5     | 0.8.6     | duckdb     | 変化         |
|-----------------|----------:|----------:|-----------:|--------------|
| 範囲 BETWEEN    |  14.62ms  |  897µs    |   7.96ms   | **18x ↑** (DuckDB を 8.9x 上回り) |
| SUM (table)     |  ~1.65ms  |   99µs    |   508µs    | **30x ↑** (DuckDB を 5x 上回り) |
| GROUP BY        |  9.70ms   |  12.24ms  |   1.47ms   | ~noise (DuckDB 未達) |

### Unchanged

- file format / wire format / 公開 API (= 既存 sum / group_sum / where_range
  は不変、 新 API は追加)
- 0.8.5 で追加された sync vocab dedupe / query_by_id peer prefix 不変

### 0.8.5 consumer 向け migration

なし。 `cargo build` で 0.8.6 binary。 消費側アプリ / CLI / 時系列解析 / 野球データ
等の consumer も再 build のみで上がれる。 集計が遅かった code は
`Table::sum` / `Table::group_sum` に書き換えで 10-100x 改善見込み。

## 0.8.5 — 2026-05-30

sync 経路の 2 件の bug fix patch release。 消費側アプリ (dogfood) の Mac ↔ Android
mesh sync で表面化した amplification loop と、 schema 層の `where_eq().find_one()`
が壊れた eid を返してた cast bug を fix。 file format / wire format / 公開 API
変更なし、 **0.8.4 から再 build のみで上がれる**。

### Fixed

- **#30 `apply_one::DecodedOp::Vocab` の HLC dedupe 欠落** (= 消費側アプリの dogfood で
  amplification loop): 旧 behavior では同じ vocab record の再受信を毎回
  `applied++` 扱いし、 `gossip_remote_apply` ON 構成で WAL 再追記 → 再 publish
  → 再受信 の cycle に見える状態だった。 受信前に `Engine::has_remote_vocab`
  で `(author_peer, vid, bytes)` 一致を check、 既登録なら `skipped++` に振り分け
- **#32 `Engine::query_by_id` の peer prefix 落ち** (= schema 層 `where_eq` 系の
  PK lookup が壊れた eid 返却): 旧 behavior は `query_resolved -> Vec<u32>` を
  `as EntityId` (= u32→u64 widen) で変換、 高 32bit (= peer_id) が 0 のままで
  `engine.get(eid, ...)` 等が dangling になる。 `entities_with_himo` と同じ
  `make_eid(self.peer_id(), e)` で peer prefix を付与

### Added

- **`Engine::has_remote_vocab(author_peer, remote_vid, bytes) -> bool`** public
  API: 受信 vocab record の dedupe 判定用 (= sync crate が呼ぶ)。 `(author_peer,
  remote_vid)` が `peer_vocab_map` に登録済みかつ map 先 local_vid の bytes が
  受信 bytes と一致するなら true

### test

- workspace 全体: **437 passed / 0 failed / 26 ignored** (= 0.8.4 比 +4)
- `enchudb-engine/tests/query_by_id_peer_prefix.rs` 2 件 (= #32 検証)
- `enchudb-sync/tests/vocab_dedupe.rs` 2 件 (= #30 検証)

### Unchanged

- file format / wire format / `WireRecord` encode 形式 不変
- 0.8.4 で追加された `create_growable_with_options` / 同一 himo bulk column
  scan API は無触
- HLC / signature / pubkey_fp layout 不変

### 0.8.4 consumer 向け migration

なし。 `cargo build` で 0.8.5 binary になる。 消費側アプリ / CLI / 時系列解析 /
野球データ等の consumer は再 build のみで上がれる。 `gossip_remote_apply(true)`
構成は 0.8.5 以降で amplification loop 解消。

## 0.8.4 — 2026-05-25

`Database` / `Engine` から `vocab_data_size` を明示できる
`create_growable_with_options` を公開。`Leaf` 列の値も `vocab.insert`
経由で vocab data に積まれる仕様のため、大規模 text を持つアプリ
(議事録 / 論文 / 全文 archive 系) で `create_growable*` 系の default
512 MiB cap に当たって `vocabulary.rs:175` で panic していたが、
明示指定で回避可能になった。新規 method の追加のみで既存 API には
触らない (後方互換 100%、再 build のみで上がれる)。

### Added

- `Engine::create_growable_with_options(path, max_entities, vocab_data_size)`
- `Database::create_growable_with_options(path, max_entities, vocab_data_size)`

議事録 archive の消費側アプリ・世田谷区議会議事録 (4,844 会議 / 554,092 発言 /
466,383 theme、本文 vocab ~531 MB) で検証。`vocab_data_size = 2 GiB`
で全量 import 2.4 秒 (230K rows/sec) 完走、search レスポンス 0.8 秒。
closes #26

## 0.8.3 — 2026-05-25

`wasm32-unknown-unknown` build が 0.8.2 で壊れていた問題を 1 行修正。 native
build / 公開 API / file format / wire format は完全不変、 wasm consumer
(法令検索の消費側アプリの web 版等) は再 build のみで上がれる。

### Fixed

- **wasm32 build E0560**: `Engine::load_from_backing` 内の `_writer_lock: None`
  初期化に `#[cfg(not(target_arch = "wasm32"))]` が漏れていた。 field 定義
  (`engine.rs:923`) は wasm32 で除外されているが、 `load_from_backing`
  (`engine.rs:1699`) の初期化は無条件で field 代入していたため、 wasm32 target
  では `struct \`Engine\` has no field named \`_writer_lock\`` で fail
  (issue #22)。 closes #22

## 0.8.2 — 2026-05-23

`Database::create → build×N → finish_with_oplog` の cold-open perf を
N table 数 linear から定数時間に圧縮。 消費側サーバの multi-tenant
scope DB cold-open がボトルネックで、 60 user 同時 push の bench で 5+ 秒
latency 出てた issue #19 を fix。 file format / wire format / 公開 API
変更なし、 0.8.1 から **再 build のみで上がれる**。

### Fixed

- **`Database::create → build×N` の N×fsync 問題**: `TableBuilder::build()` の
  末尾で呼んでた `persist_schema()` (= `eng.flush()` = body msync ≒ 47ms on
  APFS) が N 回走ってた。 build 中の schema blob は誰も読まない (= `load_schema()`
  は open path でのみ) ので中間 persist は無駄。 `finish_with_oplog` /
  `finish_concurrent` / Drop の 1 箇所に coalesce
- **`define_table` / `define_himo_in` の per-call sidecar fsync**: engine 側
  `try_persist_tables()` が毎回 `f.sync_all()` を呼んでた (= 各 ~5ms × 105 call
  for N=15 × 7 col = ~600ms)。 build phase 中は `defer_tables_persist` flag で
  skip、 finish 時に 1 度 explicit に persist

### Added

- **`Engine::set_defer_tables_persist(&self, bool)` API**: build phase の
  sidecar fsync を抑止する toggle。 schema crate が `wrap_new` で立てて、
  `finish_*` / Drop で解除して explicit fsync を 1 度走らせる。 Engine 直利用
  (= schema 層なし) で叩く必要は無い、 default は false (= 既存 behavior 維持)
- 回帰防止 test `cold_open_coalesce.rs` 3 件: declare phase が 200ms 以下、
  finish 経由で schema が disk に persist、 Drop safety net が機能

### perf 確認 (M2 Max / APFS, declare phase / N=15 table × 7 col)

| | 0.8.1 | 0.8.2 | 改善 |
|---|---:|---:|---|
| declare phase | 663.9 ms | 1.1 ms | **600x** |
| per-table | 44.3 ms | 0.07 ms | 600x |
| finish | 13.6 ms | 37.6 ms | -2.8x (= 1 回に集約された fsync 分) |
| **total cold-open** | **677 ms** | **39 ms** | **17x** |

issue #19 の予測値 (~720ms → ~70ms, 10x) を更に上回る改善。 消費側サーバの 60 user
同時 push bench は scope DB cold-open がボトルネックだったので、 これで unblock。

### Unchanged

- file format / wire format / 公開 API 完全不変、 0.7.x / 0.8.x DB は全て open 可
- `add_column` (= alter path) は引き続き per-call で persist_schema (post-build
  なので fsync 1 回が正しい挙動)
- HLC / signature / pubkey_fp layout 不変

### 0.8.1 consumer 向け migration

なし。 `cargo build` で 0.8.2 binary になる。 消費側 CLI / アプリ等の schema 経由
consumer も再 build のみ。

## 0.8.1 — 2026-05-22

short-lived CLI consumer 連携で表面化した recover 不完全の patch release。 消費側
の CLI (= open → 1 write → drop) で entity 状態 (`next_local` + `entities`
live bitmap) が次 open に持ち越せず eid 衝突が出ていた。 file format / wire
format / API 変更なし、 **0.8.0 から再 build のみで上がれる**。

### Fixed

- **`apply_oplog_op` の recover 不完全**: Tie / Content op で `entities.ensure_live`
  + table `next_local` の max 推進が呼ばれていなかった (= 0.8.0 以前から続く
  defect)。 crash recovery (= consumer shutdown 前に kill された場合) で oplog
  replay は走るが、 entity 状態が body の himo data と整合せず、 次 `entity_in`
  が重複 eid を払い出す問題を fix
- **graceful shutdown で tables sidecar 未 persist**: 0.8.0 consumer thread の
  shutdown path は `body_msync` のみで `tables` sidecar (= `next_local` の永続化先)
  を更新していなかった。 short-lived CLI で flush(&mut) を呼ばずに drop すると
  次 open で `next_local=0` のまま戻り、 既存 eid と衝突する root cause。 shutdown
  + 周期 fsync (= 100ms) の両方で `try_persist_tables()` を呼ぶように変更

### Added

- **`Engine::persist_tables(&self) -> io::Result<()>`** public API: `Arc<Engine>`
  (= concurrent mode) でも tables sidecar を強制 persist できる。 既存 `flush(&mut)`
  が取れない context (= embed consumer で long-lived process が任意
  tick で固めたい場合) 用、 wasm / memory-only では Ok(()) no-op
- **`apply_oplog_op` 内で `advance_table_next_local_for`**: recover 中に与えられた
  global eid を含む table の `next_local` を `(eid - lo) + 1` まで前進させる
  private helper、 上記 fix の実装本体

### Unchanged

- file format / wire format / 公開 API 完全不変、 0.7.0 ↔ 0.8.1 wire 互換は
  0.8.0 と同条件 (= 非互換)
- 0.7.x consumer 経路 (`pending_sync_ops` etc) は前 release 通り
- HLC / signature / pubkey_fp layout 不変

### 0.8.0 consumer 向け migration

なし。 `cargo build` で 0.8.1 binary になる。 消費側 CLI / アプリ等の schema 経由
consumer も再 build のみ。

## 0.8.0 — 2026-05-22

sync 並走の解消 — oplog publish path 撤去 + `_sync_ops` 一本化 + ring buffer
化。 0.7.0 で並走可能化した `_sync_ops` reserved table を sync 配信の primary
source にし、 oplog は local crash recovery 専用に役割を絞る。 0.7.0 で「移行
猶予期」 として残してた並走モードを 0.8.0 で完全解消。 計画書: `notes/requests/request8.md`。

### Breaking

- **sync wire format 変更**: `_sync_ops.payload` の wire layout を
  `signature(64) + pubkey_fp(8) + signed_bytes(rest)` の concat 形式に拡張
  (= 0.7.0 では signed_bytes のみだったが、 sync 経路で署名検証できなかった
  defect を fix)。 **0.7.x peer との sync 互換は失う**
- **file format 互換**: 維持 (= 既存 v6/v7 DB はそのまま open 可能)、 ただし
  0.7.x で書いた `_sync_ops` row は 0.8.0 で peer publish 時に rejected (=
  signature 抜きで verify 不可)。 既存 row は手動 reclaim or DB 作り直しで対処

### Added

- **`Engine::transfer_oplog_to_sync_ops` の自動化**: consumer thread が fsync
  interval (= 100ms) 経過時 + shutdown 時に `sync_tables_enabled()` なら自動で
  bridge を発火。 user は手動呼び出し不要、 0.7.0 互換のため API は idempotent
  に残る
- **`TableDef.free_locals`**: reclaim で解放された local id の reservoir。
  `entity_in(table)` は free list 優先で payout (= ring buffer 化)、 `_sync_ops`
  の長期運用で eid 飽和を防ぐ
- **`enchudb_oplog::decode_sync_ops_payload(bytes)`**: `_sync_ops.payload` の
  concat 形式を `Record` に復元する公開関数。 sync crate の publish path で使う
- **`enchudb_oplog::SIGNED_PAYLOAD_HEADER_SIZE` / `SYNC_OPS_PAYLOAD_PREFIX`**:
  wire layout の sized const、 transport / sync 層が固定 offset で parse する用

### Changed

- **`Syncer::publish_since` / `publish_since_for_peer` の内部実装**: `_sync_ops`
  経由 (= `pending_sync_ops` + `decode_sync_ops_payload`) に切替。 公開 API は
  不変、 既存 consumer は再 build で済む。 `sync_tables_enabled()` 未呼出の DB
  では legacy oplog iter 経路に自動 fallback (= 0.7.x DB 互換)
- **`reclaim_sync_ops` が free list に push**: 解放 row の local id を `_sync_ops`
  table の `free_locals` に積む (= 次回 `entity_in("_sync_ops")` で再利用)
- **`Syncer.published_lsn: AtomicU32`** field 追加: 将来 (= 0.9.0) で
  watermark-driven reclaim を Syncer 経由で駆動する準備

### Unchanged

- `WireRecord` encode 形式 (= peer 間 transport の wire schema) 不変
- HLC / EntityId / PeerId / ed25519 signature / pubkey_fp layout 不変
- crash recovery semantic (= oplog commit marker + recover replay) 不変
- file magic `ECDB` / version 5 / 全 region layout 不変
- schema crate 公開 API (`Database::table().build()` 等) 完全不変

### 0.7.x consumer 向け migration

[`docs/migration-0.7.0-to-0.8.0.md`](docs/migration-0.7.0-to-0.8.0.md) (=
local 専用) に詳細あり、 要約:

- **schema 経由 consumer** (消費側アプリ / CLI 等):
  再 build で済む、 公開 API 完全不変。 `Database::enable_sync()` 呼んでいた
  consumer は自動 transfer 化により `transfer_oplog_to_sync_ops()` の手動
  呼び出しが不要に (= 残しても idempotent で no-op)
- **`enchudb-sync` 直接 consumer**: `Syncer::publish_since` の戻り値は同じ、
  ただし source が `_sync_ops` 経由に。 sync_tables_enabled な engine では
  watermark + reclaim が効くので長期運用で `.oplog` の線形成長が止まる
- **peer 同士**: 0.7.x ↔ 0.8.0 sync は wire 互換切れ、 同時に upgrade すること

## 0.7.0 — 2026-05-22

mini-RDB semantics の **actually 確立** ([issue #11](https://github.com/Mutafika/enchudb/issues/11) +
[issue #15](https://github.com/Mutafika/enchudb/issues/15))、 加えて `enchudb-schema`
に **deployment topology を隠す view layer** ([issue #12](https://github.com/Mutafika/enchudb/issues/12))
を導入。 0.5.0 で engine に追加した table API を `enchudb-schema` crate / consumer 層が
**1 度も使ってなかった** (= 死荷物)、 同時に `enchudb-oplog` が 「local 耐久 log」
と 「sync 配信 stream」 を兼任していた構造問題を一括解消。 計画書: `notes/requests/request7.md`。

### Breaking

- **schema crate の hot path が engine table API 経由に**: 新規 `Database::table().build()`
  は `define_table` + `define_himo_in` + `define_ref_in` を engine に発火、
  `RowBuilder::commit` は `entity_in(table_name)` で eid_range 内払出。 既存 v5/v6 DB
  は透過 open + lazy migrate (= 過去 anonymous entity は eid 不変で読める、 新規 row は
  table 内 eid_range から払出)
- **`TableDef.next_local` が `AtomicU32` 化、 `Engine::entity_in` が `&self` 化**:
  schema crate / Arc<Engine> 経由の concurrent mode から row insert で CAS-safe 払出
- **`define_table("_*")` を reject**: `_` 始まり名前は reserved namespace、 user 経路は
  `String` Err を返す
- **既存 `Engine::list_tables()` は reserved table も含む**: user code は 0.7.0 から
  `list_user_tables()` を使うべき (= reserved を除外)
- **semver**: 0.6.0 → 0.7.0

### Added

- **`TenantView` / `TenantViewMut`** ([issue #12](https://github.com/Mutafika/enchudb/issues/12)、 PR #13) — `enchudb-schema` に「物理 layout を隠す view layer」 を追加。 `Database::tenant(name)` / `tenant_mut(name)` で tenant scope view、 `as_view()` / `as_view_mut()` で root view を取り出す。 内部で table 名に `{name}.` prefix を自動付与する薄い wrapper、 storage layout は変えない。
  - 不変式: `tenant("alice")` から取った view を pattern A (centralized container) でも pattern B (per-user DB ファイル) でも同じ closure で操作できる。 deployment topology を app に隠す。
  - 既存 API は完全不変、 追加のみ。
  - overhead: `tenant().get_table()` ≈ 50 ns/op (format! 1 回)、 `as_view().get_table()` ≈ 18 ns/op、 raw 7 ns baseline。 schema-layer `get_table` は hot path じゃない (起動時 1 回引いて handle 保持) ので実用上 0 影響。
  - example: `crates/enchudb-schema/examples/tenant_view_demo.rs`
  - test: `crates/enchudb-schema/tests/tenant_view.rs` (6 件、 invariant / isolation / round-trip / multi-tenant scenario / interleaved build-read / root view)
- **`TableBuilder::with_capacity(n)`**: 1 table に大量 row (= 1M+) を入れる workload で
  eid 空間を明示確保。 省略時の default は `remaining / 4` で 4 table 分残す妥協値
  (= multi-table workload 向け)。 1M entity を 1 table に入れる bench 系で
  `entity_in() failed: eid range exhausted` を防ぐため必須
- **`_sync_ops` / `_sync_peers` reserved table** ([issue #11](https://github.com/Mutafika/enchudb/issues/11)):
  - `Engine::enable_sync_tables()` / `Database::enable_sync()`: opt-in で sync 経路の
    reserved table を auto-define (= sync 不要な単独 DB は eid 空間も浪費しない)
  - `Engine::transfer_oplog_to_sync_ops()`: oplog の commit 済み record を `_sync_ops`
    table へ転送 (consumer thread から定期実行する想定)
  - `Engine::ack_sync(peer, lsn)`: peer の watermark を `_sync_peers` に upsert
  - `Engine::sync_watermark()`: 全 peer min(consumed_lsn) (= reclaim 安全点)
  - `Engine::reclaim_sync_ops()`: `lsn < watermark` の row を lazy purge
    (0.7.0 では entity delete のみ、 eid 空間は再利用せず — 0.8.0 で ring buffer 化検討)
  - `Engine::pending_sync_ops(since_lsn)`: peer publish 用、 (since, current] の payload bytes
  - `Engine::current_sync_lsn()`: snapshot 取得時の 「ここまで配信済み」 マーカー
  - `Syncer::mark_initial_sync_complete(peer, lsn)`: snapshot 後の watermark 初期化
- **engine table API 拡張**:
  - `define_reserved_table(name, size_hint)`: `_` 始まり強制の internal table API
  - `list_user_tables()`: anonymous + reserved を除外する user 向け列挙
  - `has_reserved_table(name)`: 状態判定
  - `vocab_intern_text(text)`: entity 経路を一切触らずに vocab inject (= schema crate
    の `intern_table_name` で dummy entity → delete の roundtrip を排除)
  - `remaining_eid_space()` / `max_entities()`: schema crate が `define_table` size_hint
    を auto-clamp する用
  - `is_readonly()`: panic せず bool で返す getter
  - `tie_bytes_to_by_id(eid, himo_id, &[u8])`: Leaf himo に任意 binary を tie
    (= UTF-8 制約のない wire bytes 用、 `_sync_ops.payload` で使用)
- **`snapshot_export` が `.tables` sidecar も含める**: receiver で table 構造 +
  reserved table を復元可能
- **3 deployment pattern reference example** ([issue #11](https://github.com/Mutafika/enchudb/issues/11)):
  `examples/sync_centralized.rs` (中央集権) / `sync_per_user.rs` (per-user DB) /
  `sync_local_first.rs` (privacy-first + blob offload)

### Changed

- **0.5.0 / 0.6.0 CHANGELOG 文言の訂正**: 「mini-RDB semantics の確立」 →
  「engine 基盤の確立」 (= consumer 層への配線は 0.7.0 で完成、 という事実を反映)
- **`tie_to_by_id` / `tie_text_to_by_id` / `tie_bytes_to_by_id` の reserved table skip**:
  `_*` table への write は oplog 再 append を skip (= `_sync_ops` への内部 mirror が
  oplog → `_sync_ops` → oplog の無限ループにならない設計)
- **`enable_sync_tables` の reserved table サイズを auto-clamp**: `remaining_eid_space`
  ベース、 tiny preset でも overflow しない

### Migration

[`docs/migration-0.6.0-to-0.7.0.md`](docs/migration-0.6.0-to-0.7.0.md) に既存 v6 DB の
透過 open / consumer code への影響 / sync 経路の opt-in 化手順あり。

API 不変 (= schema crate 公開 API は 0.6.0 から変わらない) なので、 schema crate
経由の consumer (消費側アプリ / CLI / サーバ等) は
**再 build で済む**。 sync 経路を活用する consumer は `Database::enable_sync()` を
build phase で呼ぶ opt-in 切替で `_sync_ops` table 機構の恩恵を受けられる。

### Unchanged

- wire record format (v2 layout) 不変
- file magic `EWAL` 不変 (= 0.6.0 と binary-compat)
- HLC / EntityId / PeerId / keys / 署名 layout 不変
- sync 経路 (publish_since / pull_since) の wire protocol 不変 (oplog 経路で並走)

## 0.6.0 — 2026-05-20

`enchudb-wal` crate を `enchudb-oplog` にリネーム ([issue #8](https://github.com/Mutafika/enchudb/issues/8))。
実態が write-ahead log ではなく oplog (MongoDB oplog と同パターン: mmap が primary state、
oplog は peer sync 配信 + audit + crash recovery 用の append-only op stream) なので、
命名と実装の乖離を解消。 wire format / record encoding / file magic は不変、
file 拡張子と API 名のみ変更。

### Breaking

- **crate rename**: `enchudb-wal` → `enchudb-oplog` (`Cargo.toml` の dep 名 + import 全置換)
- **API rename** (主要):
  - `Wal` → `OpLog`、 `WalOp` → `Op`、 `WalRecord` → `OwnedOp`、 `RecoveredRecord` → `Record`
  - `wal_sync()` → `oplog_sync()`、 `wal_commit()` → `oplog_commit()`、 `wal()` → `oplog()`、 `wal_arc()` → `oplog_arc()`
  - `create_concurrent_with_wal*` / `open_concurrent_with_wal*` / `concurrentize_with_wal` → `*_with_oplog*`
  - schema 層 `Database::open_with_wal` / `finish_with_wal` → `open_with_oplog` / `finish_with_oplog`
  - 公開フィールド `Stats { wal_head, wal_checkpoint, ... }` → `oplog_head, oplog_checkpoint, ...`
  - 詳細マッピングは [`docs/migration-wal-to-oplog.md`](docs/migration-wal-to-oplog.md)
- **file 拡張子**: `{db_path}.wal` → `{db_path}.oplog`、 fallback open なし (clean break)
  - 既存 `.wal` ファイルが居る場合は手動 rename (`mv x.wal x.oplog`) で OK、 中身 binary は不変
- **semver**: 0.5.0 → 0.6.0

### Unchanged

- wire record format (v2 layout) 不変
- file magic `EWAL` (歴史的経緯で binary-compat、 0.5.0 で書いた `.wal` を `.oplog` に rename すればそのまま読める)
- HLC / EntityId / PeerId / keys / 署名 layout 不変
- sync 経路 / publish_since / pull_since 等の wire protocol 不変

### Migration

[`docs/migration-wal-to-oplog.md`](docs/migration-wal-to-oplog.md) に consumer crate
向けの完全 import 置換 sed + ファイル拡張子 rename 手順あり。 enchudb meta crate の
re-export (`enchudb::{EntityId, Hlc, PeerId}` / `enchudb::keys::*`) は path 不変なので、
これらだけ使う consumer は import 修正不要。

## 0.5.0 — 2026-05-20

β-light: engine 自身が **table 概念** を持つ。 旧 flat な eid 空間 + himo 群の上に、
名前付き table の `eid_range`、 table-namespaced himo、 FK validation を engine 直下に降ろした。
mini-RDB semantics の **engine 基盤**。 consumer layer (`enchudb-schema` / SQL / FFI /
RAG) への配線は 0.7.0 で完成 ([request7](https://github.com/Mutafika/enchudb/issues/15))。

### Breaking

- **file format v4 → v5**: header の version 値が 5 に上がる。
  - v4 DB は **透過 open** (= 旧 DB は何もせずそのまま使える、 anonymous-only として扱う)。
  - 0.5.0 で作った v5 DB を 0.4.x で open はできない (= `unsupported file version` で reject)。
  - ダウングレードしたい場合は `snapshot_export` → 0.4.x で recreate の手動 flow。
- **`entity()` が `define_table` 呼出後に panic**: anonymous table を 1 度 close した DB
  では、 旧 API `entity()` は使えなくなる (= 新 API `entity_in(table)` に統一が必要)。
  define_table を呼ばないコードは引き続き旧 API で動く。

### Added

- **engine が table を認知** (新 API):
  - `define_table(name, size_hint)`: named table を作る (`size_hint` 個分の eid range を予約、 0 で 1M default)。
  - `entity_in(table)`: 指定 table の eid_range 内に entity を allocate。
  - `define_himo_in(table, himo, ht, mv)`: table-namespaced himo (`"users.age"` のような `{table}.{himo}` 命名)。
  - `define_ref_in(table, himo, target_table)`: `HimoType::Ref` の FK 宣言、 tie 時に target eid が target_table 内かを engine が validate。
  - `list_tables()`: 全 table メタデータ列挙 (`Vec<(TableId, name, lo, hi)>`)。
- tables 定義の永続化: 新 sidecar file `{path}.tables` に binary encode (table 数 × ~64 byte)。
  - sidecar 不在 = anonymous-only (v4 DB 互換動作)。
- `EntitySet::allocate_at(eid)`: 任意位置 mark + CAS-safe next_eid 進行。 table-aware allocation の bottom-half。
- bench `scale_tables` group を core suite に追加 (= 10 table × 5 himo × 10k entity scale を `bench_scale` (anonymous flat) と A/B 比較する用)。

### Internal

- `TableDef { name, himo_ids, eid_range_lo/hi, fk_refs, next_local }`: 1 table 分のメタ。
- `Engine.tables: Vec<TableDef>` + `himo_to_table: Vec<TableId>`: index 0 が anonymous (open-ended)、 1+ が named table。 anonymous は `define_table` 初回呼出で `eid_range_hi = cur_next_eid` で close される。
- tie hot path に `validate_eid_for_himo` + `validate_ref_tie` を `#[inline(always)]` で追加。 table 数 ≤ 1 (= anonymous only) 時は 1 atomic load の fast path で抜ける。

### 性能影響

bench (criterion、 baseline = 0.4.x = master `51ee42e`):

| bench | 0.4.x | 0.5.0 | Δ |
|---|---|---|---|
| `tie/plain_value` | 18.6 ns | 18.6 ns | ±0% |
| `tie_async/wal_signed_off` | 52.6 ns | 46.4 ns | -12% |
| `pull_raw/single_value` | 82.5 ns | 82.7 ns | +0.2% |
| `query/two_cond_and` | 429.9 ns | 433 ns | +0.7% |
| `scale_*` 群 | baseline | ±2% 内 | -- |

hot path に新規分岐を入れない設計のため regression は noise floor 内。

### Migration: 0.4.x → 0.5.0

#### パターン A: そのまま動かす (推奨、 既存コード)

旧 API は anonymous table へ自動 dispatch される。 何も書き換えなくて OK、 v4 DB はそのまま open できる。

```rust
let mut eng = Engine::create_standalone("db")?;
eng.define_himo("age", HimoType::Number, 100);
let e = eng.entity();
eng.tie(e, "age", 30);
```

#### パターン B: table-aware に書き換え

```rust
// 旧 flat
eng.define_himo("user_age", HimoType::Number, 100);
let alice = eng.entity();
eng.tie(alice, "user_age", 30);

// 新 table-aware
eng.define_table("users", 100_000)?;
eng.define_himo_in("users", "age", HimoType::Number, 100)?;
let alice = eng.entity_in("users")?;
eng.tie(alice, "users.age", 30);
```

#### パターン C: FK 付き

```rust
eng.define_table("users", 10_000)?;
eng.define_table("posts", 100_000)?;
eng.define_himo_in("users", "name", HimoType::Tag, 1000)?;
eng.define_ref_in("posts", "author", "users")?;  // FK 宣言

let alice = eng.entity_in("users")?;
let post = eng.entity_in("posts")?;
eng.tie(post, "posts.author", alice as u32);  // alice が users 範囲外なら engine が panic
```

#### file 互換性まとめ

- v4 DB を 0.5.0 で open: **可** (透過 migrate、 anonymous-only として扱う)
- v5 DB を 0.4.x で open: **不可** (`unsupported file version`)
- WAL record format は不変 → 0.4.x peer と sync 可
- `EntityId = (peer:32, local:32)` bit layout 不変

#### sync 互換性

`Engine::audit` / `Wal` 経路は 0.4.x と完全互換。 dual-engine 運用 (= 0.4.x ↔ 0.5.0 peer 間 sync) は WAL format 不変なので可。 ただし 0.4.x 受信側は table 概念を持たないので、 0.5.0 peer が `entity_in("users")` で作った eid (= eid_range 内の値) を anonymous な eid として扱う (= flat な eid 空間としては整合)。

### Future work (0.6.0 候補、 branch `feat-engine-heavy` で実験中)

- **column file table 別分離** (`{path}.t.{name}.col`): drop_table O(unlink) 化
- **positions の mmap-back** (`{path}.positions`): 100M scale で RSS 削減見込み
- **EntityId bit layout 変更** (`peer:24, table_id:16, table_local:24`): sync 経路まで table 認知
- 全 3 phase 完走済み (branch f5d9be7) だが hot path に regression あり (tie +34%、 query +12%、 scale_tables_open +224%)、 master merge 未決。 詳細は [notes/requests/request6.md](notes/requests/request6.md)。

## 0.4.0 — 2026-05-18

### Breaking

- **file format v3 → v4 hard break**: `UndoLog` 撤去に伴い undo region を layout から削除。
  旧 v3 DB を open すると `unsupported EnchuDB file version 3 (expected 4)` で弾かれる。
  pre-1.0 / pre-public release window で許容、 自動 migration は未提供
  (旧 DB は recreate して `snapshot_export` 経由で持ち越し)。
- **standalone mode の crash semantics 変化**: 旧コードは flush 済み未 `commit()`
  の書き込みを open 時に undo replay で巻き戻していた。 v4 では undo log
  自体が無いので **standalone (WAL 無効) では crash 時に途中状態が残る**。
  巻き戻しが必要な caller は `Engine::create_concurrent_with_wal` 経由で WAL
  有効化を推奨 (Commit marker 未到達なら open 時の WAL recover で drop される)。
- **`Engine::rollback()` を削除**: workspace 内に caller ゼロ (engine 内テスト
  3 件 + `enchudb-rag` の pass-through wrapper 1 個のみ) のため breakage 実害なし。
  `enchudb-rag::RagStore::rollback` も同時撤去。
- **API 削除**: `create_full_with_cyl_undo` / `create_concurrent_with_wal_undo_cap`。
  `create_concurrent_with_wal_queue_cap` は `undo_max_entries` 引数を落とした形で残る。
- header offset `72..76` (旧 `H_UNDO_MAX_ENTRIES`) は予約済み (zero 保持) — 後続
  フィールドを追加するなら 80.. を使うこと。

### Removed

- `crates/enchudb-engine/src/undo.rs` を完全削除 (175 行)。
- 旧 test (`rollback_reverts` / `rollback_insert` / `crash_recovery_rollback` /
  `prefix_sum_rollback` / `tests/undo_overflow.rs`) を削除。 削除対象の保証は
  もう存在しない (WAL Commit marker による drop で代替)。

### Perf

- **`BucketCylinder::positions` に `eid_offset` を導入** (`cylinder_v27.rs`):
  - 旧: `positions: Vec<(u32, u32)>` を eid で直 index → 「最初に tie される eid が
    N」 の himo は 0..N の prefix が空気で確保される (= モデル違反)
  - 新: `positions[i]` が eid `(i + eid_offset)` を表す。 各 himo が自分の
    tied range だけ確保
  - bench (6 table × 23 himos × 6M entities, table-segmented insert):
    ```
    before: 861 MB RSS
    after : 336 MB RSS   (−61%)
    ```
  - 副次: undo region 削除と合わせて `snapshot_export` が 270 µs → 151 µs (−44%)

### Fixed

- **issue #1: `UndoLog::record` の backpressure spin が standalone mode で
  permanent hang する**。 consumer thread を持たない構成では `force_commit`
  signal を立てても誰も commit しないので無限 yield に入る。 undo log 自体を
  削除することで根本解消。 issue #1 の再現ケース (10M entity insert × 7 ties)
  が **72+ 分 hang → 2.13 秒で完走**。

### Internal

- `Op::EntityCreated` は v4 以降 no-op、 但し `flush_writes` の barrier counter
  (`push_count` / `apply_count`) と整合を取るために queue を通す経路は残す
  (issue5 対応の延長)。
- `examples/workload_rss_1m.rs` / `workload_segmented_rss.rs` / `workload_sparse_rss.rs`
  を追加 (RSS 計測 / モデル検証 repro)。
- regression test `tests/eid_offset_descending.rs` 追加 — 100k entity を eid
  降順 tie してもO(N²) realloc に落ちず query 結果が正しいことを確認。

## 0.3.0 — 2026-05-17

### Breaking

- **schema layer: row 識別 marker convention を完全廃止**。 「table = 紐の束
  declaration」 という enchudb 本来の世界観に揃え、 row への明示的 table 名
  marker tie / query 毎の marker cond を削除。 column 名は元から
  `{table}.{col}` で内部 prefix されてて他 table と衝突しないので、 marker は
  本質的に不要だった。
  - 公開 API `Database::marker_himo_id() -> u16` を削除
  - 公開 API `Table::table_vid() -> u32` を削除
  - 内部 const `TABLE_MARKER_HIMO` → `SCHEMA_META_HIMO` rename (schema blob
    persistence 専用、 row には触れない)
  - `RowBuilder::commit()` での marker tie 削除
  - `Query::find()` の eq_conds に marker push する経路削除
  - `Query::all()` (eq_conds 空ケース) は PK or first col の
    `entities_with_himo` で代用
  - storage 互換性: 既存 DB の `__enchu_table` himo は無視されるだけで害なし
    (= read 経路は marker を参照しない)。 新規 DB ではそもそも作られない

### Added

- **engine: `get_by_id(eid, hid)` / `entities_with_himo(hid)`** を新規 export
  (`enchudb-engine/src/engine.rs`)。 schema layer の bindings 経路 (= 起動時に
  himo_id を pre-resolve した hot path) で名前 lookup を完全に skip 可能
- **engine: `entities_with_himo`** は「ある himo に値が tie された全 entity」
  を column 走査 (`himo_store::entities_with_value`) で O(next_eid) で列挙。
  schema の `Query::all()` 経由で使う
- **examples 2 個追加**:
  - `enchudb-engine/examples/local_ns_bench.rs` — single get / 結果サイズ別
    query / list UI (1000 行 × 5 attr) を計測。 ns 級性能を可視化
  - `enchudb-engine/examples/battle_vs_duckdb.rs` — 1M rows / 5 query
    (point lookup / filter list / filter SUM / full SUM / GROUP BY SUM) で
    enchudb vs DuckDB vs sqlite3 を CLI 直接呼びで benchmark
  - `enchudb-schema/examples/schema_overhead_bench.rs` — 4 経路 (raw name /
    raw id / schema DSL / schema bindings) で schema layer が zero-cost か
    実測

### Perf

- **`group_*` aggregation を dense Vec / HashMap 化** (`engine.rs:2330+`):
  - 従来: `Vec<(u32, T)>::find` 線形探索 (100 group × 1M eid = 100M 比較)
  - 修正後: himo の `max_values` を見て dense path (Vec 直接 index, cap ≤ 64K) /
    sparse path (HashMap) で切替え。 dense 時は per-eid 2 命令
  - `group_sum / group_count / group_min / group_max / group_avg` 全部対象
  - bench (1M rows / 100 dept で GROUP BY SUM):
    ```
    before: 58.35 ms
    after :  2.38 ms   (24×)
    ```
  - これにより DuckDB (2.05 ms) と互角ラインまで詰まる
- **engine query_column_filter で全件相当 cond を always-true として skip**
  (`engine.rs:3033+`):
  - slice_lens を pre-compute して per-eid 呼ばないように外出し
  - `slice_lens[i] >= total` (= cond の slice が全 entity 数以上) なら
    必ず true なので filter から除外。 marker 廃止後の意味薄まったが
    汎用 cardinality 最適化として残す
- **schema layer の filter query が raw と完全同等** (zero-cost) に:
  ```
  bench (1M rows / 100 dept、 dept_id=42 で 10K filter):
                            before    after
    raw(id 経路)             4.7 μs    4.55 μs   (= 同等)
    schema (DSL)           46.3 μs    4.68 μs   (10×)
    schema (id 経路)        46.0 μs    4.61 μs   (10×)
  ```

### Benchmarks (1M rows / Apple Silicon, 全文 battle_vs_duckdb.rs より)

| Query | enchudb | DuckDB | sqlite3 | enchudb 倍率 (vs sqlite) |
|---|---|---|---|---|
| Q1 point lookup | 8.6 ns | 212 μs | 13.3 μs | **1547×** |
| Q2 filter list 10K | 3.7 μs | 5.1 ms | 15.6 ms | **4217×** |
| Q3 filter SUM | 18.1 μs | 2.6 ms | 14.7 ms | **810×** |
| Q4 full SUM 1M | 1.46 ms | 0.82 ms | 64.6 ms | **44×** |
| Q5 GROUP BY SUM | 2.38 ms | 2.05 ms | 1591 ms | **668×** |

→ **sqlite3 互換目標 (= compatibility ではなく性能上のリプレース) として全勝、
44× 〜 4200×**。 DuckDB は OLAP 専 (full-scan SIMD) のみ Q4/Q5 で僅差勝ち。

### Tests

- `bindings_extract_table_vid_and_himo_id` を `bindings_extract_himo_id_and_engine_direct_write`
  に rename + marker 抜きに書換え。 「column 名 → himo_id」 だけで engine 直叩き
  write/read が schema find に揃うことを検証
- 既存 schema layer test 15 個 全 pass、 marker 削除による regression なし

### Docs

- `enchudb-schema/README.md` を marker 廃止後の世界観に全面更新。 bindings
  例から marker / table_vid を除去、 「table = 紐の束 declaration、 row 識別
  marker は存在しない」 を冒頭に明記

## 0.2.8 — 2026-05-16

### Added

- **request4: `SubscriptionFilter` trait と per-peer publish** — partial sync
  (SNS の followee 限定配信等) を `Syncer` の hook として policy 化。 既存
  caller は API 不変、 default `AllRecords` で旧 broadcast 挙動を維持
  - `enchudb-sync/src/subscription.rs` 新規:
    - `pub trait SubscriptionFilter { fn should_send(&self, target_peer, record) -> bool }`
    - `pub struct AllRecords` (default impl)
  - `Syncer::set_subscription_filter(Arc<dyn SubscriptionFilter>)`
  - `Syncer::publish_since_for_peer(target, since)` — single-target publish
  - `Syncer::publish_since(since)` を `known_peers().for_each(publish_since_for_peer)`
    で per-peer 経路にラップ。 known_peers が空なら旧 broadcast 経路 (= backward
    compatible)
- **`Transport` trait に 3 method 追加** (`enchudb-engine/src/transport.rs`):
  - `publish_to(from, to, records)` — single-target、 default は broadcast
    フォールバック
  - `pull_as(to, from, since)` — to peer 視点で broadcast + targeted log を merge、
    default は broadcast pull フォールバック
  - `known_peers() -> Vec<PeerId>` — default 空
- **`InMemoryTransport`** で 3 method を実装、 `targeted: HashMap<(from, to),
  Vec<WireRecord>>` で per-target log を保持

### Tests

- `subscription.rs` の 2 test (AllRecords 全送り、 author 別 drop filter)
- `sync.rs` の 3 test (default filter backward compat、 自前 filter で peer 別
  partition、 `publish_since_for_peer` 単独呼び)

### Migration

- 既存 caller (消費側 CLI / アプリ / SNS 型負荷試験の broadcast 経路) は
  **API 完全不変**。 何もしなくても旧挙動で動く
- SNS partial sync を作りたい caller (SNS 型負荷試験の次の段階) は:
  ```rust
  struct SnsFilter { /* peer 別 follow set 等 */ }
  impl SubscriptionFilter for SnsFilter {
      fn should_send(&self, target: PeerId, rec: &WireRecord) -> bool { /* ... */ }
  }
  syncer.set_subscription_filter(Arc::new(SnsFilter::new(...)));
  ```
- 自前 `Transport` 実装を持ってる caller は `publish_to` / `pull_as` /
  `known_peers` の default impl で旧挙動を維持。 partial sync を機能させたい
  なら override (HTTP/WS push 系で必要)

## 0.2.7 — 2026-05-16

### Fixed

- **issue6: 0.2.6 の dirty range tracking が writer hot path で cache line
  contention → 18-34% スループット退化** — 0.2.6 で導入した `mark_dirty` を
  writer thread の `EntitySet::allocate` / `set_bit` / `free` からも呼んで
  いたため、 256 writer + 1 consumer が共有 atomic (`dirty_lo` / `dirty_hi`)
  の cache line を激しく bouncing
  - `GrowableMap::mark_dirty` を CAS loop から `fetch_min` / `fetch_max` 1 命令
    + fast-path skip (両 atomic が既に範囲をカバーしてれば atomic op を完全 skip) に変更
  - `EntitySet` writer paths から `mark_dirty` 撤廃 (`allocate` / `set_bit` /
    `free` / `allocate_from_free_stack`)
  - 代わりに `Engine::body_msync` で `entity_set` region を **無条件 msync**
    (small fixed region なので cheap)。 `GrowableMap::flush_aligned` を
    hardware page 境界に揃える helper として追加
  - `Vocabulary::insert` の `mark_dirty` は残置 (数値書き込み hot path には
    出ない、 text-based caller のみ)
  - `dirty_lo` / `dirty_hi` は consumer thread (apply_op 経由の `Column::set` /
    `UndoLog::record_unchecked` / `ContentStore::set`) のみが書くので
    single-thread atomic で contention が消える

## 0.2.6 — 2026-05-16

### Performance

- **request3: `body_msync` を dirty range 限定化** — 旧実装は consumer thread の
  `body_msync` が `flush(0, committed)` で committed 全体を msync。 sustained
  workload で committed が伸びるたびに線形に遅くなる症状 (消費側サーバの 10K user
  ×100KB load test で body_msync **6 ms → 3.6 s** に増大、 fsync_interval=100 ms
  が実質機能せず producer 全体が consumer に律速)
  - `GrowableMap` に `dirty_lo` / `dirty_hi` の atomic ペアを追加。 hot write path
    が `Region::mark_dirty(off, len)` で union、 consumer は `flush_dirty` で
    swap+reset して [lo, hi) だけ msync
  - 計装した write 経路: `Column::set` / `Column::clear` / `UndoLog::record_unchecked` /
    `UndoLog::commit` / `EntitySet::{allocate, set_bit, free, allocate_from_free_stack}` /
    `Vocabulary::insert` (+ index_insert) / `ContentStore::set` / `ContentStore::remove`
  - sustained throughput は dirty 化 rate の関数になり、 committed 全体の大きさには
    依存しなくなる (= 100K user スケールでも 1000 push/sec 維持を期待)

### Fixed

- **Apple Silicon (16 KB hardware page) での msync EINVAL** — 旧 `PAGE_SIZE=4096`
  compile-time const で 4 KB-aligned 境界に揃えていたが、 macOS arm64 の hardware
  page size は **16 KB** なので msync が EINVAL を返していた (request3 実装中に踏んだ)。
  `sysconf(_SC_PAGESIZE)` で起動時に取って cache する `runtime_page_size()` を導入

### Tests

- `tests/dirty_range_msync.rs::body_msync_handles_dirty_range_correctly` —
  writes + body_msync 交互 5 batch + 連続 (idempotent) 呼びで pass
- `tests/dirty_range_msync.rs::wal_sync_with_dirty_range` — wal_sync 経由でも
  dirty range path が正しく動く

## 0.2.5 — 2026-05-16

### Fixed

- **issue5: `flush_writes()` が live query barrier として機能していなかった** —
  0.2.3 (issue3) で `entity()` から `Op::EntityCreated` を WriteQueue に逃がした
  際、 push_count の counter 連動を入れ忘れていた。 apply_count は EntityCreated
  でも +1 されるので、 `applied >= pushed` が Ties 未 apply の段階で成立 →
  早期 return → flush_writes 直後の live query が 5-12% の write を見落とす
  bug (SNS 型負荷試験の Docker scenario 01 medium/large で panic していた症状)
  - `entity()` で `Op::EntityCreated` を push した直後に
    `push_count.fetch_add(1, Ordering::Release)` を呼ぶように修正
  - durability は **影響なし** (WAL は正しく書かれていたので drop+reopen で正しい
    count が出ていた)。 影響は live read のラグだけ

### Tests

- `tests/flush_writes_barrier.rs::flush_writes_waits_for_all_ties_including_entity_created_path` —
  queue_cap=1024 (極小、 backpressure 強制) で 4 writer × 5K iter (= 20K entity +
  40K ties) を流して、 `flush_writes()` 後の `query_by_id` が **20K entity 全部
  返す** 事を検証

## 0.2.4 — 2026-05-16

### Fixed

- **issue4: sustained async writer で queue が unbounded で OOM** — option 1
  (bounded queue + producer block) で対応。 旧 unbounded `SegQueue` では
  writer >> consumer rate になると queue 内 record が線形成長 → RSS 線形成長
  → OOM kill (SNS 型負荷試験の Docker scenario 03 で 14s / 8M posts / 3.38 GB → 4 GB 突破)
  - `WriteQueue` を `crossbeam_queue::ArrayQueue` に変更、 push 満杯時は
    `std::thread::yield_now` ループで consumer の drain を待つ (自然な
    backpressure)
  - `wal_record_queue` も `ArrayQueue` 化、 helper `push_wal_record_blocking`
    を経由
  - **新 API**: `Engine::create_concurrent_with_wal_queue_cap(path, wal_cap,
    undo_cap, queue_cap)`。 default は 1 M ops (= 旧挙動に近い緩い setting)

### Added

- `WriteQueue::with_capacity(cap)` / `WriteQueue::capacity()` 公開
- 定数 `write_queue::DEFAULT_WRITE_QUEUE_CAP = 1_048_576`

### Tests

- `tests/queue_backpressure.rs::small_queue_cap_does_not_hang` — queue_cap=64
  (極小) で 8 writer × 200 ops が hang せず完走する事を確認

### Consumer migration notes

- 既存 caller (`create_concurrent_with_wal` 等) は API 不変、 内部だけ
  bounded queue 化。 default 1 M cap が旧 unbounded 挙動の近似なので、 100K
  ops/sec 級の writer なら latency 体感不変
- writer rate が consumer 上限を恒常的に超える app (sustained SNS post 等) は
  **producer 側で push が block する** ようになるので、 throughput が
  consumer 上限に張り付く (= SNS 型負荷試験等で実測 ~500K posts/sec)
- RSS を更に絞りたいなら `create_concurrent_with_wal_queue_cap(.., queue_cap=10_000)`
  等で明示

## 0.2.3 — 2026-05-16

### Fixed

- **issue3: sustained 並列 sync writer で undo region (16 M) overflow → panic** —
  3 段階で対応。 消費側サーバの 100K user load test / SNS 型負荷試験の scenario 03 が
  完走できる
  - **Phase 1**: `Engine::entity()` の `undo.record` を consumer thread に逃がす。
    新規 `Op::EntityCreated { local }` を WriteQueue に push、 consumer thread の
    `apply_op` が `undo.record_unchecked` で serial に記録 (writer thread を
    速い側に保つ)
  - **Phase 2**: `UndoLog::record` に backpressure。 count が `max_entries` の
    90% 超で writer thread が `force_commit` AtomicBool を立てて `yield_now`
    ループ、 consumer は loop 先頭でこの signal を check し fsync_interval を
    待たず即時 fsync→commit。 consumer 自身は `record_unchecked` 経由なので
    self-deadlock しない
  - **Phase 3 (new API)**: `Engine::create_concurrent_with_wal_undo_cap(path,
    wal_capacity, undo_max_entries)` 追加。 default 16 M で足りない sustained
    workload は 64 M / 128 M 等に上げられる (1 entry = 10 B、 64 M で 640 MB)
- **entity-only ops で undo が clear されない bug** — 多 `entity()` 経路では
  `wal.head` が動かないので、 consumer の fsync 節が `wal.head() > checkpoint`
  だけ見ていた旧 path だと undo.commit が永久に走らず over_threshold が解除
  されなかった。 `pending_count > 0` なら `body_msync + undo.commit` で undo を
  clear する path を追加
- **`tie_to_by_id` の debug_assert を緩和** — Tag/Leaf 型 (vocab_id を value と
  して持つ) の himo を hot path で直接張る用途を許可。 schema 層の marker tie
  を起動時 pre-resolve した `table_vid` で書ける (= request2.md の README 例が
  debug build で panic していたのを解消)

### Tests

- `tests/undo_overflow.rs`:
  - `entity_undo_offloaded_no_overflow` — 4 writer × 2K entity + 2 ties で
    undo cap 4096 (= default の 1/4096) に絞っても panic しない
  - `sync_writer_backpressure_no_overflow` — 16 writer × 1K `tie_text_to` で
    backpressure path を 4+ 回踏ませても panic しない

## 0.2.2 — 2026-05-15

### Performance

- **`Engine::open` が 1219 ms → 6 ms (200× 速い)** — `Vocabulary` データ領域 header
  に「clean shutdown 後の index は無事」 マーク (= clean flag) を追加。 前回の
  graceful close 後に再 open する時、 これまで毎回走っていた 3.49 GB の index
  zero-clear + rebuild を skip するようにした。 crash 後 open は従来通り rebuild
  (= 安全性は不変)
  - default max_entities (16M) で `vocabulary.rs:97-98` の `for b in &mut xm[..] { *b = 0 }`
    が memory bandwidth で律速されて 500-700 ms 消費していたのが原因
  - cap65k 等の小容量でも 75 ms → 1 ms に縮む
- **`define_himo` 直後の heap RSS が 25 GB → 5 MB (5000× 縮)** — `BucketCylinder::positions`
  の eager allocation (`vec![..; max_entities]` = 16M × 8 byte = 128 MB / himo)
  を lazy 化 (`Vec::new()` start、 `ensure_positions` で on-demand 伸長)。 同時に
  v33 以降 dead weight になっていた `PairTable` (= `ensure_himo` で card_a × card_b
  cells を pre-allocate していた、 ~4.6 GB / 200 himos) を全削除
  - 消費側 CLI (26 tables / ~156 himos) の OOM kill が解消
  - on-disk layout / API は不変、 consumer 側は `cargo update` だけで効果あり
- **WAL append を consumer thread で batch 化** — 従来 record 1 件ごとに `flock` を
  取って `head` を進めていたのを、 consumer thread が複数 record をまとめて 1 度の
  flock + head 更新で flush するように変更。 raw `tie_async` 経路で per-record flock
  コストが消えて **`tie_async_by_id` 1.42 M op/sec を実測** (WAL on)
- **`tie_*_by_id` / `untie_*_by_id` の 8 関数追加 (request.md)** — 高頻度 writer が
  起動時に解決済みの `himo_id: u16` を持ち回ることで、 per-call の `HashMap<String, u16>`
  lookup を完全に skip。 既存の string 版 8 関数 (`tie_async` 等) は内部で
  `himo_id(name)` を 1 度だけ resolve → `_by_id` 版に委譲する thin wrapper に書き換え
  (API は壊れない)。 同様に `query_by_id(&[(u16, u32)])` も使える

### Added

- **`Engine::open_readonly(path)` + `Database::open_readonly(path)`** — writer lock を
  取らない read 専用 open。 別 process が writer として開いていても並行 open 可、
  reader 同士も無制限。 write API を呼ぶと panic
  - 用途: GUI の表示専用 process、 監視ツール、 backup-reader
- **writer 排他 lock** — `create_*` / `open_standalone` / `open_concurrent_with_wal`
  が `.db.lock` sidecar に `flock(LOCK_EX)` を engine 寿命中保持。 2 つ目の
  writer process は block する (sqlite WAL モード相当の挙動)
- **`Database::create_growable_with_capacity(path, max_entities)`** — default 16M
  (= layout 25 GB、 apparent file 24 GB) を絞れる。 消費側の中規模 app で
  65K 程度に指定すると layout 1.3 GB / apparent 765 MB に縮む
- **WAL `append_inner` に `flock` 排他** — 同 .wal を別 process が直接開いて append
  する場合の data race を防ぐ defense-in-depth
- **schema 層に bindings 取り出し API (request2.md)**:
  - `Table::himo_id(col: &str) -> Option<u16>` — build 時に解決済みの himo_id
  - `Table::table_vid() -> u32` — `__enchu_table` marker に張る vocab_id
  - `Database::marker_himo_id() -> u16` — schema 全体の table marker himo_id
  - これで app は schema layer の private const (`__enchu_table` 等) に触らずに
    bindings struct を組める。 起動時に 1 度抽出 → runtime は engine 直叩き
- **dev tools (examples)**:
  - `growable_rss_repro` — mode 別 (default/cap1M/cap65k/tiny) で VSZ delta /
    drop 時間を計測
  - `open_profile` — `ENCHU_OPEN_PROFILE=1` で各 load step の Δreclaim / Δt を
    eprintln (clean / dirty 両 path)

### Tests

- `engine::readonly_does_not_block_other_opens` — writer + 3 reader 並行
- `engine::readonly_write_panics` — readonly で write API 呼ぶと panic
- `engine::writer_blocks_concurrent_writer` — 2 writer 同時起動で 2nd が block
  (200 ms timeout 後 1st drop で unblock)
- `schema::open_readonly_coexists_with_writer` — schema 層から writer + 3 reader 共存
- `schema::create_growable_with_capacity_apparent_size_scales_down` — cap=65K で
  apparent file が default の 10× 以上縮む事を検証
- `wal::multi_process_append_no_offset_collision` — 同 .wal を 2 Wal instance で
  交互 append しても record 破壊なし

### Internal

- `Backing::flush_range(offset, len)` 追加 — page-aligned で targeted msync。
  clean flag のような小領域 (16 byte) を 25 GB 全体 msync せずに 4 KB だけに絞る
  用途
- `Vocabulary::mark_index_clean(bool)` 公開 method — Engine が flush / open
  境界で flag を書き換える
- `Engine` に `is_readonly: AtomicBool` 追加。 既存 `is_replica` パターンと並列。
  `check_writable` で両方チェック

### Internal docs / files

- `docs/concurrency.md` — writer / reader / multi-process モデルを 1 枚で
- README に **「並行アクセス」 章** 追加 + concurrency.md への link
- `tests/wal_mmap_race.rs` — WAL-vs-mmap race の deterministic 再現テスト
  (`#[ignore]`、 fix 未着手の known issue として固定)

### Positioning / docs

- **schema 層を declarator + bindings 専門に位置付け直した** — README / schema crate
  README を rewrite。 高頻度 writer / reader (SNS 型の負荷試験、 消費側 CLI の concurrent
  job 等) は **「起動時に schema declare → bindings 抽出 → runtime は engine 直叩き」**
  が公式推奨。 schema 層の `insert().commit()` / `where_eq().find()` は declarative
  convenience として残るが、 hot path で経由する想定ではない
- runtime hot path 推奨形:
  ```rust
  // 起動時 1 回
  let users = db.get_table("users").unwrap();
  let marker_hid = db.marker_himo_id();
  let table_vid  = users.table_vid();
  let name_hid   = users.himo_id("name").unwrap();

  // runtime: bindings + engine 直叩き
  let eng = db.arc_engine();
  let e = eng.entity();
  eng.tie_to_by_id(e, marker_hid, table_vid);
  eng.tie_text_to_by_id(e, name_hid, "Alice");
  ```

### Consumer migration notes

- **schema commit 経路を使ってる app は何もしなくていい** (内部で `_by_id` 経路に
  切り替え済み、 API 不変)
- **hot path で perf を出したい app** は次に bindings 抽出 + engine 直叩きに移行:
  - SNS 型負荷試験の concurrent_posts: 113k posts/sec → ~1.4 M posts/sec (estimate ~12×)
  - 消費側 CLI の SNS 系 writer 全般
- 消費側 CLI が持っている `fs2::FileExt::lock_exclusive` (acquire_db_lock)
  は本 release の enchudb 内蔵 lock と二重になる。 動作は壊れないが、 redundant
  なので消費側で別途 cleanup PR を出す予定
- 同じ DB を読む消費側アプリは `Database::open` を `Database::open_readonly` に切り替えれば、
  CLI 起動中でも block されない (= 既存 race を完全解消)

## 0.2.1 — 2026-05-13

### Internal

- example: dump CLI 追加 (DB 中身を markdown / json で stdout dump)
- transport: relay log で (peer, hlc) dedupe (gossip 増殖防止)
- sync + engine: gossip 整合性修正 (delete 復活防止 + identity 保持)
- wal: append_relayed + RelayedHeader 追加 (gossip 用)
