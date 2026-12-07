# #1076 案 A: 組んでいない列は組まずになめて答える — 作業の覚え

branch `perf/1076-cold-scan` (origin/master v0.38.0 = 496301cf から)。 PR の前にこの中身を PR の本文へ移して、 この file は消す。

## 作ったもの

- `HimoStore` (crates/enchudb-engine/src/himo_store.rs)
  - 組んでいない紐の等値の読み (`pull` / `pull_into` / `pull_slot_into` / `slice_len`) は、 円柱を組まずに列をなめて答える。
    組まない間は門 (`write_gate`) も閉じない = 書き手を止めない。 cell は `stored_sync` と同じく atomic に (Acquire) 読む
    (`Column::cells_atomic_u32/u64` → `Region::atomic_u32_slice/u64_slice`。 `Column::get` の `&[u8]` ではない)
  - 組む決まり (スキーレンタル): 紐ごとになめた cell の数 (`scanned`) を足し、 次のなめで 「列の長さ × `COLD_SCAN_BUILD_RATIO`」
    を越える時に組む (組んだ後は円柱)。 定数は `#[doc(hidden)] pub const` (試験が読む)。 調整の数は公開 API に出していない
  - Ref の紐 (`pull_slot_into`) のなめは、 場所 (`(cell−1) & mask`) が合う entity を拾って、 円柱の道と同じ verify (世代の照らし・
    並べ替え・重複の除き) に通す。 `ref_bits()` の CAS (鍵の決め方) はなめる前に今まで通り決まる
  - 試験・計測の口 `#[doc(hidden)] HimoStore::build_index_now` / `Engine::build_indexes_now(Option<&str>)` / `Engine::cylinder_built(&str)`
- AND (`Engine::query_column_filter`): 条件に組んだ紐が無ければ、 全条件の列を 1 回のなめで同時に見る (`scan_and_cold`、 各紐の
  `scanned` にその長さを足す)。 組んだ紐があれば、 組んだ紐の中で最小の `slice_len` を軸にし、 残りは `value_eq`。 組んでいない紐は
  軸にしない (数えるとなめる)。 HashMap は使っていない
- 範囲・`unique_*`・`walk_values`・`total`・`count_range` は今まで通り組む
- live query の購読 (`warm_ref`) は購読の前に組む口で組む (購読は長く読む)

## 決めたこと (理由)

- **`COLD_SCAN_BUILD_RATIO = 12`**: この VM で測った 組む ÷ 1 回なめる は Number ≈19、 Tag ≈40、 Ref ≈54 (70k〜10M 行)。
  最悪 (k = 定数+1 回目で組む) の手間は 「最初から組む」 の 1 + 定数/比。 はじめ 16 にして測ると 1M 行の Number の k=32 で 1.95×
  (2× の目標の際)。 他の機械 (なめが遅い / 組むのが速い) の余裕に 12 にした (理論 1.63×、 測って 1.34× まで)。 1 回で捨てる
  process の得は定数によらない
- **なめの答えの並びは場所 (slot) の昇順**: 組み立てたばかりの円柱の `pull` と同じ並び (v15 の世代のある eid は 世代<<S | 場所 なので、
  eid の数の昇順ではない。 試験は場所の順を見る)。 組んだ後に書かれた行は円柱では bucket の後ろに付く (master も同じ) ので、
  書き手のいる process では 「なめている間は場所の昇順、 組んだ後は 組んだ時の昇順 + 後から書いた分」。 並びは今も約束ではない
  (下の 「pull の並びに頼る呼び手」)
- **生きている印 / 世代**: なめは列 (真) を読む。 削除は cell を落とすので死んだ行は値を持たない。 eid への写し (世代) は
  `eids_of_slots_in` (なめも円柱も同じ道)。 Ref の場所の鍵は上の verify で世代を照らす
- **master の計測は別の target dir で組む**: 2 つの worktree が 1 つの CARGO_TARGET_DIR を使うと、 cargo は workspace の member
  の成果物に置き場所によらない hash を付けるので互いの lib を上書きし、 mtime で 「新しい」 と見て相手の source の lib を使う
  (はじめ master の bench が branch の lib で組まれていた)。 `run.sh` は master を `MASTER_TARGET_DIR` (既定 /home/user/target-master)
  で組む。 依頼の 「CARGO_TARGET_DIR は 1 つ」 から外れるのはこの計測の master 側だけ (1.2 GB)
- **CLAUDE.md**: repo では `.gitignore` (`/CLAUDE.md`) で、 clone に無い。 直す文言 (「Cylinder は open 後に最初に引いた時に組む」) の
  置き換え案: 「Cylinder (値 → eid の索引) は、 同じ紐の等値の読みが列を `COLD_SCAN_BUILD_RATIO` 回分なめた後に組む。 それまでの
  等値の読みは列をなめて答え、 書き手を止めない。 範囲・unique・walk_values・total・count_range は最初に引いた時に組む」。
  repo の中の同じ説明 (himo_store.rs の `cyl_built` の doc、 loom_lazy_cylinder_build.rs の頭) は直した
- 「最初の読みが組む」 を前提にしていた試験は組む口で組ませた (lib の ~23 本、 engine.rs の Holder/Stopper、 ref_cylinder_dense_base、
  issue255、 issue394 の test と example、 present_count、 schema の issue358 / issue704 / issue899)。 `loom_lazy_cylinder_build` は model (実コードを呼ばない) なので変えていない

## 数字 (x86 VM 4 vCPU、 master = 496301cf / branch、 交互に 5 回、 回ごとの中央値の中央値)

`scripts/cold-scan/run.sh` で同じ bench (`cold_scan_bench.rs`) を両方で組む。 表 t: tag (Tag 1000 語) / r (Ref → u 5000 行) /
n (Number 100 種) / id (一意)。 page cache は温まった状態 (開き直した process の 「索引の冷たさ」 を測る)。

### 開いたばかりの読み手の最初の 1 問 (`open_readonly` → 1 問)

| 行数 | 問い | master | branch | branch/master |
|---|---|---|---|---|
| 70k | pull_raw Tag | 1.59 ms | 48.6 µs | 0.03 |
| 70k | pull_raw Ref | 2.06 ms | 45.3 µs | 0.02 |
| 70k | pull_raw Number | 1.22 ms | 60.6 µs | 0.05 |
| 70k | count (slice_len) Tag / Ref / Number | 1.67 / 1.92 / 1.21 ms | 40.2 / 41.8 / 41.3 µs | 0.02〜0.03 |
| 70k | AND tag & n | 2.64 ms | 178 µs | 0.07 |
| 1M | pull_raw Tag / Ref / Number | 22.97 / 24.38 / 18.36 ms | 511 / 527 / 704 µs | 0.02〜0.04 |
| 1M | count Tag / Ref / Number | 22.72 / 24.26 / 18.06 ms | 447 / 425 / 423 µs | 0.02 |
| 1M | AND tag & n | 47.84 ms | 2.16 ms | 0.05 |
| 10M | pull_raw Tag / Ref / Number | 283.7 / 343.9 / 199.7 ms | 7.65 / 5.55 / 7.77 ms | 0.02〜0.04 |
| 10M | count Tag / Ref / Number | 277.7 / 338.1 / 203.3 ms | 5.46 / 4.63 / 5.13 ms | 0.01〜0.03 |
| 10M | AND tag & n | 505.2 ms | 22.38 ms | 0.04 |

目標 (70k の最初の等値の 1 問が master の 1/5 以下) は Tag / Ref / Number とも 1/20 以下。

同じ process の 2 問目は master が組んだ円柱 (0.3〜70 µs)、 branch はまだなめる (70k 27〜39 µs、 1M 0.37〜0.55 ms、 10M 4.2〜7.0 ms)。

### 長く生きる process: 同じ列を k 回引いた合計 ÷ master (開いてから)

| 行数 | 列 | k=1 | 2 | 4 | 8 | 16 | 32 | 64 |
|---|---|---|---|---|---|---|---|---|
| 70k | Tag | 0.03 | 0.05 | 0.09 | 0.17 | 1.16 | 1.12 | 1.15 |
| 70k | Ref | 0.02 | 0.03 | 0.07 | 0.13 | 1.11 | 1.13 | 1.08 |
| 70k | Number | 0.05 | 0.08 | 0.15 | 0.28 | 1.25 | 1.29 | 1.20 |
| 1M | Tag | 0.02 | 0.04 | 0.06 | 0.14 | 0.92 | 1.11 | 1.16 |
| 1M | Ref | 0.04 | 0.04 | 0.07 | 0.20 | 1.11 | 1.11 | 1.15 |
| 1M | Number | 0.05 | 0.07 | 0.13 | 0.26 | 1.34 | 1.31 | 1.28 |
| 10M | Tag | 0.03 | 0.06 | 0.08 | 0.12 | 1.17 | 1.19 | 1.22 |
| 10M | Ref | 0.03 | 0.04 | 0.06 | 0.09 | 1.12 | 1.20 | 1.12 |
| 10M | Number | 0.05 | 0.08 | 0.13 | 0.22 | 1.18 | 1.30 | 1.17 |

どの k でも 2× 以内 (最大 1.34×)。 定数 16 の時は最大 1.95× (1M Number k=32、 上の 「決めたこと」)。

組んだ紐の `pull_raw` 1 件 (一意の列): master 70.2〜82.1 ns / branch 66.7〜71.5 ns (変わらない)。

### 書き手がいる時の最初の読み (`Engine::open`、 書き手が t.n に tie_to し続ける中で t.n を 1 回 pull_raw)

書き手の tie と tie の間の最大 (読みの間に終わった tie)。 5 回の中央値 / 最大。 「読みの外」 は同じ run の読みの外の最大 (地の揺れ)。

| 行数 | 書き手 | master: 読み / 止まった間 (中央値 / 最大) | branch: 読み / 止まった間 (中央値 / 最大) | 読みの外の最大 (master / branch) |
|---|---|---|---|---|
| 70k | 1 | 1.44 ms / 1.46 ms / 7.98 ms | 409 µs / 39 µs / 502 µs | 2.76 / 2.07 ms |
| 70k | 2 | 1.50 ms / 1.58 ms / 6.86 ms | 228 µs / 31 µs / 90 µs | 5.17 / 3.15 ms |
| 1M | 1 | 43.95 ms / 43.97 ms / 45.42 ms | 3.99 ms / 70 µs / 399 µs | 2.97 / 2.37 ms |
| 1M | 2 | 30.41 ms / 30.53 ms / 60.91 ms | 2.31 ms / 101 µs / 469 µs | 2.91 / 2.71 ms |
| 10M | 1 | 262.2 ms / 261.6 ms / 346.2 ms | 25.78 ms / 245 µs / 526 µs | 3.15 / 2.70 ms |
| 10M | 2 | 241.4 ms / 241.3 ms / 296.0 ms | 19.63 ms / 136 µs / 1.46 ms | 3.78 / 1.61 ms |

master は組む間 (門を閉じる) 書き手が読みの長さだけ止まる。 branch の止まった間は読みの外の揺れより小さい (書き手を止めていない)。

### 書き手の値段 (`tie_to` 1 本、 1M 行、 5 回の中央値)

| | master | branch |
|---|---|---|
| 組んでいない列 | 775 ns | 726 ns |
| 組んだ列 | 829 ns | 809 ns |

変わらない (揺れの中)。

## pull の並びに頼る呼び手 (非 test の呼び手を調べた)

並びは約束ではない (master でも組んだ後の書き込みは bucket の後ろに付く)。 branch で変わるのは 「書き手のいる process で、 組む前に
書いた行の並び」 (master: 最初の読みで組んだ時の昇順 + 後から書いた分 / branch: 組むまでは場所の昇順)。 読み手だけの process
(開いて読む) は master と同じ場所の昇順。

- ユーザに見える
  - SQL `exec_select` (enchudb-sql/src/lib.rs:579〜616): `ORDER BY` 無しの行の並びと `LIMIT` / `OFFSET` の頁。 `ORDER BY` ありでも
    同じ値の行の間の並び (stable sort)
  - schema `Query::find()` (順序指定なし、 `Seed::Eq`、 enchudb-schema/src/lib.rs:5924 / 6680): 並びと `.limit(n)` の切り方、
    重複する `where_eq` の `find_one()` (6599)
  - query_lang の `Entities` / `distinct` (query_lang.rs:191 / 222 / 296、 CLI REPL) と Ravn の select / follow / bfs (ravn.rs)
  - shard `ShardQuery::pull_raw` / `pull_column` (enchudb-sync/src/shard.rs:144 / 171)
- 内部 (同じ主キーの生きている行が 2 つある時だけ、 どれを 「最初」 と取るか): schema の upsert の的 (lib.rs:2307) と
  `relookup_named_row` (2402)、 SQL `find_by_pk` (sql lib.rs:791)、 connect `lookup` (connect lib.rs:267)、 sync の主キーの結び
  (sync.rs:2108)、 `fold_rows_with_same_pk` / `fold_rows_named_while_held` (engine.rs:26925 / 26793)、 `ack_sync` /
  `sync_consumed_lsn_of` の `_sync_peers` (engine.rs:20480 / 20870)
- 自分で並べ直す / 順によらない: `pull_in_by_idx`、 rag `pull_sorted`、 live の walk / climb / members、 schema の join と `order_by`、
  `cursor_get` / `cursor_set` (min)、 集計 (fold / sum / group)、 `slice_len` の呼び手全部

## 正しさの試験

- `crates/enchudb-engine/tests/cold_scan_1076.rs` (6 本)
  - なめの答え・組んだ円柱の答え・素朴な model が集合で合う: 乱数の書き込み / untie / delete / 書き直し / 場所の使い回し (v15)、
    flush、 `open_readonly` と開き直した `open_standalone`。 列は Number / Number64 / BigInt / Tag / Ref (世代なし / あり)。
    `pull_raw` / `count_value_by_id` / `query_by_id64` (2・3 条件) / `pull_in`。 なめの答えは場所の昇順も見る
  - 決まり: 定数回までは組まず、 定数+1 回目で組む。 引いていない紐は組まない。 pull と count が同じ数に足す。 1 回で捨てる読み手は組まない
  - AND は全条件を 1 回でなめる (各紐の数が k 回分)。 組んだ紐があれば組んでいない紐は軸にしない
  - 書き手 2 本と並んだなめ: 答えは書く前か後の値。 書き手の止まった間を出す
  - AND / pull / count の条件に列に書けない値 (`u64::MAX`) があれば何も当たらない (値の無い行に当たらない)
- lib: `ref_slot_keys_keep_generations_apart` に組んでいない store の `pull` / `pull_into` / `slice_len` / `pull_slot_into` (below 0..4)
  を model と照らす段。 `cold_scan_reads_beside_a_writer` (Miri の段、 上)

## 変異試験 (`scripts/mutate.py`、 cold_scan_1076 + lib の ref_slot_keys / cold_ / builds_after、 debug、 1 run の上限 34 秒)

19 本中 16 本を検出、 3 本が生き残った。 そのうち 1 本は試験の穴で、 試験を足して検出するようにした (下)。

| 変異 | 結果 |
|---|---|
| pull_slot_into のなめで世代の照らしを飛ばす (verify=false) | killed |
| pull_slot_into のなめで世代の bit を落とさずに比べる | killed |
| pull_slot_into のなめで未設定 cell (0) も値と見る | 生存: 同値 (未設定の cell は `u64::MAX & mask` = 最後の場所にしか当たらず、 その後の verify (行の cell の照らし) が落とす) |
| 等値のなめで stored 形式 (+1) にしない | killed |
| 8 B の列を下 32 bit で比べる (Number64 / BigInt) | killed |
| slice_len のなめで数え違える (8 B の 0 も数える) | killed |
| 4 B の列で溢れた値を切り詰めて比べる | killed |
| 組む数の定数を 0 (1 回目で組む) | killed |
| 組む数の定数を 64 | 生存: 試験は定数を読んで回数を決めるので、 定数の値そのものは試験の外 (値は計測で決める。 上の 「長く生きる process」 の表が見張り) |
| 組む数の境目を 1 つずらす (<= → <) | killed (時間切れ: 書き手と並ぶ試験の assert が落ちて書き手が止まらなかった。 落ちたら書き手を止める形に直した) |
| なめた数を足さない (いつまでも組まない) | killed |
| fused scan で 3 つ目以降の条件を見ない | killed |
| fused scan で 1 つ目の条件を見ない | killed |
| fused scan でなめた数を各紐に足さない | killed |
| fused scan で溢れた値 (`u64::MAX`) を折り返す (stored 0 = 値の無い行に当たる) | 生存 → `cold_and_with_an_unwritable_value_matches_nothing` を足して killed |
| AND で組んだ紐があっても fused scan する | killed |
| AND の軸に組んでいない紐も使う | killed |
| AND で全件の条件を飛ばす判定を組んでいない紐にも | killed |
| pull で組んであっても列をなめる | killed |

Miri: `himo_store::tests::cold_scan_reads_beside_a_writer` (4 B / 8 B の列、 門を通る書き手と並ぶなめ) を CI の Miri の段 (rest) に
足した。 手元の nightly の Miri で通る。 対照としてなめの読みを非 atomic (`ptr::read`) にすると、 Miri が data race を検出した。

## 止まった所 / 残り

- `issue833_arc_unwrap::using_an_unwrapped_engine_panics_in_debug` が時々落ちる (子が SIGSEGV)。 master でも子を直に回すと 90 回中 4 回
  SIGSEGV (branch 90 回中 1 回)。 #833 の根の直し (裏の thread が engine の住所によらない形) がまだ無いための窓で、 この変更によらない。
  cargo test から回した回数では master 0/20・branch 4/20 だったが、 子を直に回した数では差が無い

## 最後の通し (cargo clean -p enchudb-engine の後、 --no-fail-fast)

- engine lib: 800 passed / 20 ignored
- engine の test file 14 本 (cold_scan_1076 / ref_cylinder_dense_base / issue255 / issue394 / present_count / issue833 / order_index /
  order_persist / req12_bucket_local_meta / loom_lazy_cylinder_build / issue95_lockfree_read / issue95_stress / engine_model_proptest /
  issue119_retie_order_all_paths): 全部 ok
- schema lib: ok。 schema の test file 76 本: 3 本が 「最初の読みが組む」 前提で落ちた (issue358 のヒープの計測、 issue704 の
  「索引の先頭が eid の最小でない」 形、 issue899 の 「世代の前に組んだ Ref の紐は値を鍵にする」 前提) → 組む口で組ませて ok
- enchudb-sql: ok
- clippy (`-p enchudb-engine --lib --tests`): 変えた行に新しい警告なし

注: 主キーのある表の insert は重複の確かめで主キーの列を等値で引く。 組んでいない間はそこもなめるので、 大きな表への最初の
insert から 12 回分ほどは列をなめ、 その後組む (高々 2 倍の決まりの中。 1 行ずつ増える表では 20 数行で組む)。
