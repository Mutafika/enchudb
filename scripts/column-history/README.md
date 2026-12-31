# 列の履歴 (system-versioned の列) — 形・決めたこと・測りの script

`Engine::declare_history` / schema の `.history(col)` の作りの要点と、 測り・変異の回し方。 使い方は README の
「Column history」、 API は rustdoc (`enchudb_engine::history`、 `Engine::declare_history`、 schema の `Table::for_system_time_*`)。

## 形

- 置き場は `{db}/hist/` に列ごと: header (`NNNN.seg`)、 変更の entry の区間 (`NNNN.KKKKKK.sec`、 区間 = entry 2^20 件 = 64 MB)、
  行ごとの最新 (`NNNN.head.seg` + 書き出しごとの差分の log `NNNN.hlog`)、 値 → 行の並び (`NNNN.byval`)、 古い区間を捨てた時の
  土台 (`NNNN.base`)
- entry は 64 B (先頭 8 B = flags << 56 | 回の数 (56 bit、 最後に書く)、 eid、 同じ行の 1 つ前、 もっと前への飛び糸 (skew binary、 Myers 1983)、 時刻、 値)。 page を
  またがない。 flags を最後に書く
- 時刻は WAL の record の HLC を詰めた数 (wall ms << 20 | logical)。 WAL の無い書き込みは engine の時計 (壁時計の ms と列の
  時計 + 1 の大きい方)。 時刻の分からない engine の中の道 (開く時の突き合わせなど) は 「遅くとも」 の印 (`OBSERVED`) を付け、
  読みは `uncertain` を立てる
- 書き手は entry を糸なしで足すだけ。 裏の係と読み手が位置の順に繋ぐ (同じ行の鎖・行ごとの最新・見た値の並び)
- 値の書き直し (同じ値) は変更でないので足さない (回の数 = 変更の回数)
- 確定の線 (`history_clock` / schema の `history_now_ms`): この時刻以下の時点の答えは後から変わらない (書きかけを数えて、 0 に
  戻った時の時計)
- 古い履歴を捨てる (`delete_history_before`): 頭から、 entry の時刻が全部 min(t, 確定の線) 以下の区間を捨てる。 捨てる区間の中の
  行ごとの最新を土台に置き (一時の名前 → fsync → 付け替え = 確定)、 区間の file を消す。 書き手は止めない

## 決めたこと

- sync する DB (ホストも、 `enable_sync_tables` を宣言より先に): 履歴は書き手の HLC の順の書き込みの集まり。 順は (時刻, 書き手の
  peer)、 LWW で負けた書き込みも入れる。 削除優先は cell の決まりで、 履歴は削除の HLC で線を引く (削除より前の書き込みは削除の後に
  届いても消えた行の鎖に入れ、 削除より後の書き込みは入れない。 場所を使い回した後は `hist/gone.log` で消えた行を引く。 2 人以上が別々に消した行は `hist/dels.log` の一番古い削除で線を引く)。 値の変わらない書き込みも版に入る (間に後から届く書き込み
  があると変更になる)。 確定の線は全 peer が受け取り済みの線 (ホストの忘れてよい線) で、 線以下の時刻の書き込みは確定した区間を
  変えない (勝てば線の直後に 「遅くとも」、 負ければ入れない)。 古い履歴を捨てる求めはホストで置いて client に配り、 各 peer は
  min(求め, 線) まで捨てる。 取り直しを受けたら始まりを `as_of` へ。 宣言は peer ごと (揃えない)、 新しく加わった peer に昔の履歴は
  配らない。 名前で束ねた行は、 畳む時に消える側の鎖の entry を残る側の鎖へ 1 件ずつ差し込み (確定の線以下も)、 時点によらず 1 行
  として答える。 改名の分け (束ねた行を 2 つに戻す) の値の付け替えは 「遅くとも」 のまま
- 残す長さは DB が持たない。 DB は 「t より古い履歴を区間ごと捨てる」 だけ、 いつ・どれだけはアプリ
- 版に 「誰が」 は持たせない (アプリの列に履歴を付ければ足りる)
- 鎖・行ごとの最新・値の並びは 「ここまで作った」 印つきで file に置き、 開く時 / 落ちた後は印より後だけを足す
- 値の並びの log (`NNNN.byval`) は 件 … 印 件 … 印 の書き足し。 閉じた log は **同じ位置の印が 2 つ** 続いて終わる (#1132)。 2 つ目
  (閉じの印) は、 その前の全部の fsync が返った後にだけ足し、 それ自身は fsync しない。 開く時の確かめは最後から 2 つ目の印から後だけ
  なので、 閉じた log は並びの中身を読まずに開く。 足すのは閉じる時と、 閉じの印の無い log (落ちた後・0.43.0 以前) を書き手が開いた時
  (確かめて、 fsync してから: 前の書き手が fsync の前に落ちた log は、 今読めた中身が disk に届いているとは限らない)。 書き出しごとには
  足さない (件が増え、 開く時に拾う頭が増える)。 書き直した log は付け替えの前に全体を fsync するので始めから 2 つ
- 書き手 8 本の上乗せ (entry の場所を取る `len` の fetch_add の取り合い) は線にしない (既知の値段)。 直すなら WAL に積む所で
  場所を決める形 (WAL は 1 列 = #506 の決定)
- 断る: Leaf の列、 語を回収する DB の Tag の列、 packed / memory の DB、 replica、 wasm。 readonly の process は、 書き手が
  きれいに閉じていない間は履歴の読みが `Unavailable`
- 宣言のある DB は format v16 (旧 binary は書き込みを履歴に足さず、 `tables` の宣言を落としうるので開かせない)。 上げる前の version
  を header の 108 に控え、 宣言を全部外したら戻す。 宣言の無い DB は 1 byte も変わらない。 sync する DB の宣言は v17 (0.40.0 は
  sync する DB の宣言を持ち越すだけで、 開いている間の書き込みを履歴に足さないので開かせない)

## 電源断

1. 開く時: 行ごとの最新を土台 + 差分の log で最後の印まで戻す (差分の糸の指す entry が在って繋いであるかを確かめ、 届いていな
   ければ前の印)。 印より後の entry だけを繋ぐ (時刻の戻る entry のある行は鎖ごと繋ぎ直す)。 戻せなければ全部を繋ぎ直す
2. WAL の再生: 書き手の道のとおり足す。 cell が LWW で弾いた record も履歴には足す (書き込みは在った)
3. 再生の後: 行ごとに cell と履歴の最新を突き合わせ、 違えば cell の値を 「遅くとも」 で足す (entry は外さない)

## 数 (x86 VM 4 vCPU、 行 100 万、 書き手 1 本。 手元の機械の数は PR / CHANGELOG)

| | |
|---|---|
| 宣言した列の書き換えの上乗せ (宣言の無い同じ形の列との差) | 見る前 62〜78 ns、 値を見た後 71〜92 ns (64 B の entry で測り直し) |
| disk | 変更 1 回 64 B、 行ごとの最新 48 B / 行 |
| 時点 t の 1 行 | 1 行約 10 回の変更で 0.38〜0.39 µs、 書き換えの多い行 0.46〜0.53 µs (たどる entry の数 × random な読み 1 回) |
| 時点 t の等値 (値 1000 種、 約 1000 行) | 8〜25 µs。 値 10 種 (約 10 万行) は 1.5〜3 ms |
| きれいに閉じた後に開く (過去の値を引いていない) | 1000 万 entry で 4〜14 ms |
| 同、 過去の値を引いて閉じた後 (変更 140 万回 = entry 240 万件、 `open.sh`、 2 回目以降の中央値) | 値 0 / 10 / 100 / 1000 個 (並び 0 / 0.9 / 8.8 / 88 MB) で 3.3〜4.3 / 4.3〜4.7 / 3.9〜4.4 / 4.0〜4.8 ms。 0.43.0 は 4.6〜4.9 / 5.6〜6.2 / 17 / 116〜128 ms (#1132) |
| 落ちた後に開く | 印の後 0 件で 0.5〜0.9 s (cell との突き合わせ: 行の数に比例) |
| 古い履歴の半分を捨てる | 1 s 弱、 書くのは土台 (32 B / 行) だけ、 書き手は止まらない |

## script

- `bench.sh [runs]`: 宣言の無い DB の書き込み・読み・円柱・開くを前の版 (既定 v0.38.2 の worktree、 無ければ作る) と交互に、
  宣言した列の数を 3 回。 `ALIGN=1` で関数の置き場所を揃えた組み
- `local.sh`: 手元の機械で 1 回 (書き手 1 本 → 書き手 8 本 → bench.sh)。 出力は `local-<日時>/` (push しない)
- `open.sh [runs]`: 開く時間・開く時の fsync の回数・値の並びの log から読む byte 数を、 引いた過去の値の数 (0〜1000) ・宣言した列の数・
  小さい書き出しの回数を変えて前の版 (既定 v0.43.0) と比べる (#1132)。 `ROWS=` `REWRITES=` `SMALL=` で大きさを変える
- `mutations-open.json`: 閉じの印と開く時の確かめの変異。 `python3 scripts/mutate.py scripts/column-history/mutations-open.json
  --timeout 150 -- cargo test --release -q -p enchudb-engine --features crashsim --lib --test column_history -- deck opening a_failed
  torn power_loss_images`
- `mutations.json`: 変異の並び。 `python3 scripts/mutate.py scripts/column-history/mutations.json -- scripts/column-history/run_mut.sh`
  (`run_mut.sh` = history.rs の単体試験・engine の結合試験 (電源断の模擬つき)・schema の時点の読み)
  (87 件で約 3.5 時間 (x86 VM)。 長いので並びを分けて回してよい)
