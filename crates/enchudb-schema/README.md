# enchudb-schema

EnchuDB の **declarator + bindings** 層。 「table = 紐の束 declaration」 を `build()` すると、 col 名 → himo_id が pre-resolve され、 schema は DB ファイル内に永続化される。 column 名は `{table}.{col}` で内部 prefix されるので、 table 間の column 名衝突は自然に分離される。 row 識別用の marker convention は **存在しない** — 「table の row」 = 「その table が declare した column を 1 つ以上 tie してる entity」、 それだけ。

runtime hot path (高頻度 writer / reader) は schema 層を経由せず、 **build 時に取り出した bindings (`himo_id` u16) を engine 直叩き** (`tie_*_by_id` / `query_by_id`) する設計。 schema の `commit` / `find` は declarative DSL で convenience 用途 (REPL / 低頻度 / 試作)。

SQL crate (`enchudb-sql`) はこの schema 層の上に乗る parser。

## なにこれ

- `Database::table(...).column(...).primary_key(...).build()` で **紐の束** を宣言
- `build()` 時に col 名 → himo_id を pre-resolve (内部 himo 名は `{table}.{col}` で衝突回避)
- bindings 取り出し: `Table::himo_id(col)` のみ。 row 識別 marker は存在しない
- convenience API: fluent な insert / where / find / entity().set() / delete (declarative、 低頻度向け)
- relation (Ref 型 col) を `ref_to(col, "to_table")` で declare → 逆引き O(1)
- schema は DB ファイル内に永続化 (reopen で自動復元、 himo_id も再 resolve)
- `Drop` で自動 flush — 手動 flush 不要

## 役割分担

```
[起動時]    schema       declarator + 永続化 + bindings 抽出
            ↓
[runtime]   engine        bindings + tie_*_by_id / query_by_id 直叩き
```

| Layer | crate | 用途 |
|---|---|---|
| SQL parser | `enchudb-sql` | SQLite 互換、 初心者 / migration 向け |
| schema (declarator) | `enchudb-schema` | DDL 宣言、 schema 永続化、 declarative CRUD (低頻度) |
| **engine (runtime)** | **`enchudb-engine`** | **hot path、 ns 級 lookup、 `_by_id` API** |

「全 himo は何かの table に所属する」 という app modeling は **100% のケース** で正しい (作者の手元の消費側アプリすべて) ので、 declarator + bindings として schema 層を持つ価値はある。 ただし runtime path で経由する必要はない (perf を犠牲にするだけ)。

## 起動時: schema で declare + 永続化

```rust
use enchudb_schema::Database;

let mut db = Database::create("/tmp/app.db")?;

// schema declare — build() 時に col 名 → himo_id を pre-resolve
let _ = db.table("users")
    .number("id")
    .tag("name")
    .number("age")
    .tag("city")
    .primary_key("id")
    .build()?;
```

## runtime hot path: bindings + engine 直叩き (推奨)

行数 KO/sec 級の writer / reader は **bindings を起動時に取り出して engine 直叩き**。 string lookup / dispatch ゼロ、 raw async 上限近くまで出る。

```rust
let users = db.get_table("users").unwrap();
// bindings 抽出 (起動時 1 回): column 名 → himo_id だけで足りる
let name_hid   = users.himo_id("name").unwrap();
let age_hid    = users.himo_id("age").unwrap();
let city_hid   = users.himo_id("city").unwrap();
drop(users);

// runtime: bindings + engine 直叩き
let eng = db.arc_engine();
let e = eng.entity_in("users").unwrap();   // table を定義した DB では entity() は使えない
eng.tie_text_to_by_id(e, name_hid, "Alice");
eng.tie_to_by_id(e, age_hid, 30);
eng.tie_text_to_by_id(e, city_hid, "Tokyo");

// query も engine 直叩き — table を絞る marker cond は存在しない
// (column 名 prefix で他 table と分離されてるので、 該当 himo を持つ entity = この table の row)
let tokyo_30 = eng.query_by_id(&[
    (age_hid, 30),
    (city_hid, eng.vocab_id("Tokyo").unwrap()),
]);
```

## convenience API: declarative CRUD (低頻度 / REPL / 試作)

書き味重視。 内部で _by_id 経路に切替えてあるので極端に遅くはないが、 hot path で経由する想定ではない。

```rust
let users = db.get_table("users").unwrap();

let alice = users.insert()
    .set("id", 1i64)
    .set("name", "Alice")
    .set("age", 30i64)
    .set("city", "Tokyo")
    .commit()?;

let young  = users.where_eq("age", 30i64).find()?;
let multi  = users.where_eq("age", 30i64).where_eq("city", "Tokyo").find()?;
let count  = users.where_eq("city", "Tokyo").count()?;
let one    = users.where_eq("id", 1i64).find_one()?;

let prime  = users.where_range("age", 25, 35).find()?;
let adults = users.all().where_ge("age", 18i64).find()?;   // where_gt / ge / lt / le は Query 側 (all() から)
let latest = users.recent(80);                               // 新しい順 (insert の逆順) に最大 80 件

let age = users.entity(alice).get("age");
users.entity(alice).set("age", 31i64).commit()?;
users.entity(alice).update()
    .set("city", "Osaka")
    .set("age", 32i64)
    .commit()?;
users.entity(alice).delete()?;
```

`recent(n)` は table の末尾から逆にたどって `n` 件そろった所で止まるので、 table の大きさによらない
(直近 80 件が 5 万行でも 100 万行でも 0.5〜0.6 µs、 `examples/recent_bench.rs`。 `all().find()` や `order_by_desc(..).limit(n)` は全 row を集める)。 順序は
eid を払い出した順の逆 — table の枠を使い切った後に削除済みの eid が使い直された時と、 sync で届いた row
(届いた順) は書き込みの順とずれる。 時刻で並べたいなら時刻の列で `order_by_desc(col).limit(n)`。

## 条件付き更新と書き込みの失敗

同じ DB の writer 内で、列の現在値を確かめてから書き換えるには `commit_if_eq` を使う。
たとえば `owner` に最初は `"ready"`、取得時に実行ごとに異なる ID を置く。

```rust
let run_id: &str = "run-123";
let claimed = jobs.entity(id).set("owner", run_id).commit_if_eq("owner", "ready")?;
if claimed {
    // この実行だけが処理する。解放時にも同じ実行か確かめる。
    let released = jobs.entity(id).set("owner", "ready").commit_if_eq("owner", run_id)?;
}
```

比較と書き込みは同じ行の lock の下で行う。値が未設定か異なれば `Ok(false)`、成功は `Ok(true)`。
未知の列、期待値の型違い、削除済みの行、書き込み失敗は `Err`。別の peer も独立に書けるので、
端末間の排他には使えない。実行途中で落ちたときの再開や外部処理の重複排除は呼び手が行う。

既存行への `update` と `upsert` は最初の列を書く前に、列名・型・値域、列と文字列の格納領域、
WAL の 1 件あたりの上限を確認する。未知の列より前に指定した列も、エラー時には元の値を保つ。
主キーを複数回指定すると、最後の指定だけを使う。準備時に辞書に追加した語が残ることはある。
Leaf の列の履歴の本文は、全部の列の確認が済んでから `hist/` に置く。置いた後の I/O エラーで `commit` が失敗すると、
どの版からも指されない本文のファイルが残りうる（版の一覧には出ない。その列の履歴を外すと消える）。
書き込み開始後の I/O エラーや電源断では一部の列だけが残りうる。実行権のように分割できない値は 1 列にまとめる。

## relation (cross-table ref)

```rust
let mut db = Database::create("/tmp/x.db")?;

// referenced 側 table を先に build
db.table("companies").number("id").tag("name").primary_key("id").build()?;

db.table("users")
    .number("id")
    .tag("name")
    .ref_to("company", "companies")   // users.company : Ref → companies.eid
    .primary_key("id")
    .build()?;

// 使い方 — build() が返す Table は db を借りたままなので、 table を全部 build してから get_table で取る
let companies = db.get_table("companies").unwrap();
let users = db.get_table("users").unwrap();
let ant = companies.insert().set("id", 1i64).set("name", "Anthropic").commit()?;

users.insert().set("id", 1i64).set("name", "Alice")
    .set("company", enchudb_schema::Value::Ref(ant))
    .commit()?;

// ref で逆引き
let staff = users.where_ref("company", ant).find()?;
```

## upsert (`INSERT OR REPLACE` 相当)

```rust
let kv = db.table("kv").tag("key").number("ts").primary_key("key").build()?;

// PK 一致 row があれば update、 無ければ insert
kv.upsert().set("key", "k1").set("ts", 100i64).commit()?;
kv.upsert().set("key", "k1").set("ts", 200i64).commit()?;  // 既存 row を update

let rows = kv.where_eq("key", "k1").find()?;
assert_eq!(rows.len(), 1);
```

## live query (結果の購読)

`find()` を呼び直して差分を自分で取る代わりに、 query を 1 回購読して **差分** を poll する。

```rust
let tokyo = users.where_eq("city", "Tokyo").subscribe()?;   // LiveQuery

let first = tokyo.poll();   // 登録時点で当てはまる全 row が added
users.insert().set("id", 9i64).set("city", "Tokyo").commit()?;
let d = tokyo.poll();       // d.added == [新しい row]、 d.removed == []
tokyo.count();              // 今の件数 (find()?.len() と同じ)
tokyo.contains(row);        // 今の結果に入っているか
tokyo.members();            // 今の結果全体
```

- 結果集合は空から始まり、 `poll()` の差分を **removed → added の順** に積めば、 常にその時点の
  `find()` と同じ集合になる。 poll の間に打ち消し合った変化 (入って出た row) は出ない
- local の書き込み (同期 / 非同期)、 sync で他 peer から届いた row、 削除のどの経路でも届く
- 追うのは **row の出入り**だけ。 結果に入ったままの row の中身の変化 (条件に無い列の更新など)
  は届かないので、 中身は poll 後に読む
- 同じ eid が `removed` と `added` の両方に出たら 「出て、 別物として入り直した」 (削除 slot の
  再利用など)。 キャッシュしているなら読み直す
- 条件は `find()` と同じ (`where_eq` / `where_ref` / `where_in` / `where_range` / `where_gt` 系、
  `all()`)。 まだ誰も書いていない文字列への `where_eq` も、 後から書かれた時点で一致する
- `find()` なら黙って 0 件になる条件 (未知の列 / 型の合わない値の `where_eq`) と `limit` は
  `BadValue` を返す
- `poll()` / `members()` が返す eid は `find()` と同じ形 (peer prefix 付き)
- 購読はメモリ上にだけある。 reopen 後は購読し直し、 その初回 `poll()` は今の結果全体を
  added で返す。 added を 「前回以降の新着」 として扱うなら、 処理済みの記録は app 側で永続化する
- 条件の列が書かれた時点で row は結果に入るので、 他 thread の insert (列を 1 本ずつ書く) や
  sync の pull の **途中で** poll すると、 残りの列がまだ書かれていない row が added に出うる。
  書き込み呼び出し (`commit()` / `pull_once()`) が返った後の poll なら row は揃っている
- `LiveDelta::is_empty()` で空判定、 `LiveQuery::is_dirty()` で 「poll すれば何か出るか」 を
  lock 1 回で見られる
- 返り値を drop すると購読解除。 `Database` を借用しないので struct に持てる、 別 thread から
  poll してよい
- 購読 0 本なら書き込みコストは従来と同じ (atomic load 1 回)。 購読は **条件の列が書かれた row
  だけ** を書き込み thread で評価し直す (実測で購読中の列への write 1 回あたり +25ns 程度)

engine 直叩きは `Engine::subscribe(Vec<LivePred>)`。 仕組みと正しさの根拠は
`enchudb_engine::live` の module doc。

## Scope — table 名前空間の prefix レンズ (旧 TenantView)

`Database::scope(name)` で取り出す **table 名前空間のレンズ**。 内部で table 名に `{name}.` prefix を被せるだけで、 storage layout は変えない。 deployment が centralized (1 DB に複数 tenant) か distributed (per-user DB ファイル) かに関係なく **同じ app code が動く** ようにする抽象。 multi-tenant はこの機構のユースケースの 1 つ (rename 経緯は [issue #24](https://github.com/Mutafika/enchudb/issues/24))。

```rust
use enchudb_schema::Database;

// Pattern A: 1 container DB に複数 tenant
let mut container = Database::create("/srv/all.db")?;
container.scope_mut("alice").table("users")
    .number("id").tag("name").primary_key("id").build()?;
container.scope_mut("bob").table("users")
    .number("id").tag("name").primary_key("id").build()?;

// Pattern B: tenant ごとに別 DB ファイル
let mut alice_db = Database::create("/edge/alice.db")?;
alice_db.as_scope_mut().table("users")
    .number("id").tag("name").primary_key("id").build()?;

// この時点から app code は同じ — pattern A でも B でも:
fn count_users(scope: &enchudb_schema::Scope<'_>) -> usize {
    scope.get_table("users").unwrap().all().count().unwrap()
}
count_users(&container.scope("alice"));   // → alice の users
count_users(&alice_db.as_scope());        // → alice の users (per-user DB)
```

### semantics

| Method | self | 用途 |
|---|---|---|
| `scope(name)` | `&self` | 名前付き scope の read レンズ (pattern A 用) |
| `scope_mut(name)` | `&mut self` | 名前付き scope の build レンズ (table 定義時に prefix 自動付与) |
| `as_scope()` | `&self` | 絞りなしレンズ (pattern B 用、 prefix なし、 全 table 可視) |
| `as_scope_mut()` | `&mut self` | 絞りなし build レンズ |

- `Scope::list_tables()` は scope 内の table のみ返す、 prefix は剥がして short name で返す (= scope の中では `users`、 raw 名 `alice.users` は不可視)
- `Scope::get_table("users")` は `alice.users` に解決される
- 絞りなし (`as_scope`) では prefix 無しの table をそのまま見る

### isolation

`scope("alice").list_tables()` は `bob.*` を見せない、 `get_table("users")` も alice scope のもののみ。 cross-tenant read は raw Database (= `as_scope()`) 経由でのみ可能。

### overhead

- `scope().get_table()` = ~50 ns/op (`format!` で prefix 連結が 1 回)
- `as_scope().get_table()` = ~18 ns/op (`to_string` のみ)
- raw `db.get_table("alice.users")` = ~7 ns/op (baseline)

schema layer の `get_table` は **hot path じゃない** (起動時に 1 回引いて handle 保持) ので実用上問題なし。 runtime hot path は \`Table::himo_id\` で u16 を抜いてから engine 直叩きに降りる、 Scope は通らない。

詳細 example: \`crates/enchudb-schema/examples/scope_demo.rs\`、 設計動機: [issue #12](https://github.com/Mutafika/enchudb/issues/12)。

## 永続化 + reopen

```rust
{
    let mut db = Database::create("/tmp/app.db")?;
    let users = db.table("users").number("id").tag("name").primary_key("id").build()?;
    users.insert().set("id", 1i64).set("name", "Alice").commit()?;
}
// 1 行も schema declare せず reopen
{
    let db = Database::open("/tmp/app.db")?;
    assert_eq!(db.list_tables().len(), 1);

    let users = db.get_table("users").unwrap();
    let alice = users.where_eq("name", "Alice").find_one()?.unwrap();
    // table の col → himo_id mapping も復元済み
}
```

schema は engine の content blob に serialize して保存。 178 列の prisma schema レベルでも 512 MB 上限内に収まる。

## concurrent / oplog モード

`Database` は内部で `Arc<Engine>` を持ち、 2 phase で運用する:

| phase | 状態 | 何ができる |
|---|---|---|
| build | Arc count = 1、 consumer thread なし | `db.table(...).build()` で schema 拡張、 `db.engine_mut()` で `&mut Engine` 取得可 |
| concurrent | `Arc<Database>` 経由で共有可能、 WAL 付きなら書き出し係 (consumer thread) 起動 | 全 write は呼んだ thread が oplog に append (有効時) して本体に当てる、 background fsync、 `&Database` のみで操作 |

```rust
use std::sync::Arc;
use enchudb_schema::Database;

// 1. build phase で schema declare
let mut db = Database::create_growable_tiny("/tmp/store.db")?;
db.table("notes").number("id").leaf("body").primary_key("id").build()?;
db.table("kv").tag("key").number("ts").primary_key("key").build()?;

// 2. concurrent + oplog モードに遷移、 `Arc<Database>` を取得
let db: Arc<Database> = db.finish_with_oplog(256 * 1024 * 1024)?;

// 3. 各 thread / sub-store で clone 共有、 全部 `&Database` 経由
let db_clone = db.clone();
std::thread::spawn(move || {
    let kv = db_clone.get_table("kv").unwrap();
    kv.insert().set("key", "alpha").set("ts", 1000i64).commit().unwrap();
});

// 4. 同期書き出しが必要なら oplog_sync
db.engine().oplog_sync()?;
```

| API | 戻り値 | 用途 |
|---|---|---|
| `Database::create*(path)` | `Database` | build phase 開始 (single-thread) |
| `Database::open(path)` | `Database` | reopen、 standalone (consumer なし) |
| `db.finish_with_oplog(cap)` | `Arc<Database>` | build phase → concurrent + oplog |
| `db.finish_concurrent()` | `Arc<Database>` | build phase → concurrent (oplog なし) |
| `Database::open_with_oplog(path, cap)` | `Arc<Database>` | reopen を直接 concurrent + oplog、 schema は自動復元 |

`finish_*` は `self` を consume するので呼んだ後の元 `db` は無効。 失敗条件は Arc 共有後の呼び出し (build phase で既に `Arc::new(db)` した後など)。

### multi-store パターン

```rust
// 1 個の Database を 18 個の sub-store で Arc 共有
let db = Database::create("/var/myapp/store.db")?;
// ... build phase で 70+ himo を含む全 table を declare ...
let db = db.finish_with_oplog(256 * 1024 * 1024)?;

// 各 sub-store に Arc<Database> を clone して渡す
let store1 = SubStore::new(db.clone());
let store2 = SubStore::new(db.clone());
// ...
```

crash 時は次回 `open_with_oplog` で oplog から recover、 commit 済み write は durable。

## column 型

| builder | `ColumnType` | 値 |
|---|---|---|
| `.number(col)` | `Number` | 整数、 `0..u32::MAX` |
| `.bigint(col)` | `BigInt` | 整数、 `BIGINT_MIN..=BIGINT_MAX` (負の数 / ms・µs の時刻 / 64 bit の ID) |
| `.tag(col)` | `Tag` | 文字列、 同じ値を共有する (Vocabulary で dedupe)。 city / 状態など |
| `.leaf(col)` | `Leaf` | 文字列、 row ごとに固有 (dedupe しない)。 本文 / メモなど |
| `.ref_to(col, table)` | `Ref` | 別 table の row (`Value::Ref(eid)`) |

`Value::from(...)` で各種 Rust 値から自動変換 (`i64` / `i32` / `u32` / `&str` / `String`)。 `Ref` だけは `Value::Ref(eid)` で明示。

## 何が pre-resolve されるのか

| 項目 | 解決タイミング |
|---|---|
| col 名 → himo_id (u16) | `build()` で 1 回、 以降 cache hit (内部 himo 名は `{table}.{col}`) |
| himo の type 検証 | `build()` (型不一致は build 時 error) |
| relation 先 table の存在 | `build()` |

これにより、 query 時の string lookup は **完全に skip**。 engine 側で `query_by_id(&[(u16, u32)])` を直で呼ぶ。 table を絞る marker cond は不要 (column 名 prefix で他 table と分離済み)。

## 速度

- dispatch (名前解決込み) — 50〜100 ns 削減 (string scan を skip)
- 1 query の latency は engine と同じ (memcpy 律速)、 schema 化で結果返却が速くなるわけではない
- 売りは **「全 app コードで raw engine よりも遅くならない、 必ず同等以上」**

## meta crate での opt-in

`enchudb-schema` は meta crate (`enchudb`) の **always-on 依存**。 feature 不要:

```toml
enchudb = { path = ".." }
```

```rust
// 主要 API は enchudb::schema:: にも生えてる
use enchudb::schema::{Database, ColumnType};
```

## SQL crate との関係

- `enchudb-sql::Database::execute("SELECT ...")` も schema layer の上に乗る (将来統合)
- 現状は SQL crate が自分で TableDef を持ってるが、 dep だけ張ってあるので逐次 schema crate へ委譲する移行 path がある
- アプリは SQL を使わず schema crate 直で書いた方が高速 (parse 不要、 静的型保証)

## 制約 + 未対応

- 集計は `Query` の `count` / `sum` / `min` / `max` / `group_sum` / `group_min` / `group_max` (BigInt の列は
  `sum_i128` / `min_i64` / `max_i64`)。 購読なら `subscribe_counts` / `subscribe_sums`
- JOIN は `join_ref` / `join_eq` (組を返す、 購読も可) か、 relation + `where_ref` の組合せ
- 1 table の col 上限 = engine の `max_himos` (default 256)
- ALTER TABLE 相当はなし (schema は append-only、 column 削除は untie で代用)
- `Null` 値の tie は不可 (untie で代用、 unset = engine.get が None)

## 条件付き更新と実行 ID

`entity(eid).set("owner", run_id).commit_if_eq("owner", "idle")?` は行をロックして値を比較し、一致した場合だけ更新する。戻り値は成功が `true`、不一致が `false`。書き込みの失敗はエラーになる。完了処理でも実行 ID の一致を条件にすると、古い実行が新しい所有者の状態を上書きするのを防げる。比較の保証は同じ DB の書き手の中で有効。切断した別の同期先から同時に実行権を取ることは防げない。

## 複数の行や表を一度に確定する

Unix のローカルファイルシステムで、低頻度の一括更新には `TransactionalDatabase` を使える。例えば、ジョブの所有者と実行記録を一緒に確定する。

```rust
use enchudb_schema::{SchemaError, TransactionalDatabase};

fn claim(store: &TransactionalDatabase, job: &str, run: &str) -> Result<bool, SchemaError> {
    store.transaction(|db| {
        let jobs = db.get_table("jobs").ok_or_else(|| SchemaError::UnknownTable("jobs".into()))?;
        let runs = db.get_table("runs").ok_or_else(|| SchemaError::UnknownTable("runs".into()))?;
        let Some(eid) = jobs.where_eq("id", job).find_one()? else { return Ok(false) };
        if !jobs.entity(eid).set("owner", run).commit_if_eq("owner", "idle")? {
            return Ok(false);
        }
        runs.insert().set("id", run).set("job", job).commit()?;
        Ok(true)
    })
}
```

- 初回は `TransactionalDatabase::create(path, max_entities)` で新しい専用ディレクトリを作り、`transaction` の中で表を宣言する。上の例では両表の `id` を主キーにする。次回からは `TransactionalDatabase::open(path)` を使う。既存の通常 DB は変換しない。
- 全プロセスがこの API を使い、読み取りは `store.read(|db| ...)` にまとめる。同じストアへの呼び出しは入れ子にしない。書き手は排他ロックを取り、読み手は共有ロックを取る。ロックを持つ間に外部コマンドを実行しない。
- 書き手は前の世代を複製して処理し、成功時にデータとディレクトリを同期してから `CURRENT` を原子的に置き換える。エラーを `?` で返した場合や確定前に終了した場合、読み手は前の世代を使う。`Ok(false)` を含め、`Ok` なら確定する。切り替え後のディレクトリ同期が失敗したら確定結果は不明なので、再試行前に実行 ID を引き直す。
- 世代は最大2つ。作業用のコピーや中断した世代は次の書き込みで再利用する。APFS ではクローンを試み、他の環境では DB 全体の複製コストを見込む。ファイルロック、同一ディレクトリ内の原子的な rename、ファイルとディレクトリの永続化が必要。中の DB を直接開いたり、同期や別の書き手を有効にしたりしない。
- この確定単位は専用ストア内に限られる。通常の `Database` の WAL や、別端末への配信や、外部プロセスの起動は従来どおり個別に扱う。外部処理の再実行は実行 ID で判別する。

## 結果に残った行の変更を受け取る

```rust
let mut live = tasks.where_eq("status", "ready").subscribe_columns(&["title", "memo"])?;
let initial = live.poll();  // 初回の added は全件
let delta = live.poll();    // added / removed / changed
for (eid, names) in delta.changed {
    println!("{eid} {names:?}");
}
```

指定列は同じ表の列。前回から結果に残っている各行について、`get_many` で取得した値を比較し、変わった列名だけを返す。費用は該当行の指定列全体の大きさに比例する。次の poll までに元の値に戻った変更は出ない。行ごとに読むので、複数行を同一時点で見た結果は保証しない。購読はメモリ上にあり、再起動後は初回の全件を取り直す。

## 更新の直後を控えて読み直す

ローカルの表で、複数列の状態を同じ時点で記録する。対象の列には先に
`.history("qty").history("price").history("active")` を宣言しておく。変更列を毎回申告する必要はない。

```rust
let a = items.history_point(&["qty", "price", "active"])?;
items.entity(id).set("qty", 0).commit()?;
let b = items.history_point(&["qty", "price", "active"])?;
let before = items.at_history_point(&a);
let values = before.get_many(id, &["qty", "price"])?;
let active = before.count_eq("active", 1)?;
let ids = before.where_eq("active", 1)?;
```

- `history_now_ms` は最後まで確定したミリ秒を返す。直前の更新は次のミリ秒に入ることがある。
  控えはミリ秒の途中でも書き終えた変更を含む。
- 並行して書いている時は全列の位置を確認する。確認できなければ
  `TemporalError::Point(HistoryPointError::Busy)` が返るので再試行できる。
  複数の書き込みの途中も控えられる。数量と単価を必ず同時に切り替えたい場合は、アプリ側で更新と記録の順を決める。
- 1 件は `a.to_bytes()` と `HistoryPoint::from_bytes(&bytes)`、同じ列の連続した控えは
  `HistoryPoint::encode_series(&[a, b])` と `HistoryPoint::decode_series(&bytes)` で保存・復元する。
  連続した控えは列ごとの位置と時刻の差分を記録する。変化がない列と、前回と同じだけ進んだ列が
  3 つ以上並んだ部分は、最大 6 つを 2 バイトにまとめる。節約できるのは控えを保存する容量。
  DB の書き出しが成功してから控えを外に出す。WAL ありなら `db.engine().oplog_sync()?`、なしなら
  `db.engine().flush_clean()?` を使う。
- 控えは値も行番号も持たない。元の DB と列の宣言を残す。同じ主キーで作り直した行の番号は変わるので、
  当時の行番号を控えるか、履歴のある列の `where_eq` で引く。古い区間を捨てて控えの時刻が範囲を外れると
  `BeforeHistoryStart` になる。控えていない列や宣言し直した列は `Mismatch` になる。
- 作成は同期を使わない書き手に限る。正常に閉じた後は読み取り専用でも使える。DB を複製した後に
  両方で書き進めると、控えだけではどちらの DB か判別できない。

[在庫の例](examples/history_point.rs) は 7 回の棚卸しをまとめて保存し、DB を開き直して当時の金額を集計する。

## 遅れて届いた変更と当時の値

同期で確定済みの時刻より古い変更を受け取り、現在値に反映した場合、その変更は確定した線の直後に置く。
直前の区間の値は端末ごとに異なることがある。`table.for_system_time_as_of(ms).get_with_status(eid, "qty")?`
の `uncertain` が真なら、次の変更は実際にはその時点までに起きていたかもしれない。
`value` が `None` でもこの印を確認できる。版の一覧では、その次の版の `RowVersion::uncertain` に対応する。

`get` や `get_many` は値だけを返す。`where_eq` と `count_eq` は保存された履歴を使い、時刻の不確かさを返さない。
同期の進み具合は別に `history_now_ms` で確認する。確定していても `uncertain` が立つことがある。

## Leaf の履歴

`.leaf("memo").history("memo")` を宣言すると、`for_system_time_as_of(ms).get(eid, "memo")`、同じ時点の `where_eq`、`for_system_time_all().versions(eid, "memo")` で過去の本文を読める。同じ列の同じ本文は共有する。異なる本文ごとに `hist/` 配下にファイルを追加して同期するため、頻繁に変わる大きな本文は容量と書き込み時間を事前に測ること。`delete_history_before` は版の検索範囲を狭める。本文ファイルは `drop_history` でその列の履歴を外すまで残る。

Leaf の履歴を宣言した DB は形式 v18 になり、0.41.3 以前の書き手は開けない。同期を使う場合は先に同期を有効にし、旧版の書き手を切り替えた後に履歴を宣言する。通常の Leaf は従来どおり使える。
