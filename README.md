# EnchuDB

**Embedded graph engine with multi-condition AND in nanoseconds.**

An embedded database built around a *himo* (紐, "cord")-based cylinder engine. A directory of mmap-backed segment files (one per himo), and a LockFreeCylinder (value → eid buckets) makes the **lookup decision ns-scale** with lock-free concurrent reads. Returning results is memcpy-bound and proportional to result size (µs scale — the physical floor).

On top of it you can stack **schema / SQL / FFI / full-text search / RAG / P2P sync / transport**, all in one workspace.

## Why

- **Faster lookups than SQLite**: LockFreeCylinder resolves value → eid in ns, and multi-condition AND is just a bucket intersection.
- **Relations, unlike Rocks / LMDB**: himo + cylinder let you traverse between entities (ref columns + reverse bucket lookup).
- **Append-only oplog + HLC**: P2P sync (`enchudb-sync`) is built in, including partial sync (`SubscriptionFilter`).
- **Small memory footprint**: a single mmap file that leans on the OS page cache.

## Workspace

| Crate | Role | Opt-in from the meta crate |
|---|---|---|
| [`enchudb-oplog`](./crates/enchudb-oplog) | oplog wire primitives (Hlc / PeerId / EntityId + record). Shared primitive for engine / sync / transport | always |
| [`enchudb-engine`](./crates/enchudb-engine) | Core storage engine. Column + LockFreeCylinder + oplog | always |
| [`enchudb-schema`](./crates/enchudb-schema) | **Native API.** Virtual 2D tables + himo_id pre-resolution + persisted schema | always |
| [`enchudb-sync`](./crates/enchudb-sync) | HLC-LWW Syncer, ShardRouter, SubscriptionFilter | always |
| [`enchudb-transport`](./crates/enchudb-transport) | HTTP host (the DB peer every client syncs through) / HTTP relay / WebSocket push hub | direct dep |
| [`enchudb-textsearch`](./crates/enchudb-textsearch) | Text-search policy on top of ngram. Candidate doc ids + `.contains()` verification for exact substring matching | direct dep |
| [`enchudb-ngram`](./crates/enchudb-ngram) | bigram inverted-index primitive (posting → intersect → candidate doc ids), mmap-persisted | direct dep |
| [`enchudb-rag`](./crates/enchudb-rag) | RAG store. Metadata filter first + brute-force cosine, no ANN | direct dep |
| [`enchudb-sql`](./crates/enchudb-sql) | SQLite-superset SQL frontend (CRUD + ORDER BY / LIMIT / ranges / IS NULL / INSERT OR REPLACE), **persisted schema** | `features = ["sql"]` |
| [`enchudb-ffi`](./crates/enchudb-ffi) | SQLite-style C ABI (12 functions), `cdylib + staticlib`; the base for calling from Python / Node / Swift | `features = ["ffi"]` |
| [`enchudb-cli`](./crates/enchudb-cli) | The `enchu` REPL. Drives the engine directly via `query_lang` syntax + dot commands (does **not** go through SQL) | `cargo install --path crates/enchudb-cli` |

Each sub-crate has its own `README.md` with details. Node.js bindings live in a separate repo, [`mutafika/enchu-extend`](https://github.com/mutafika/enchu-extend).

## Quick start

The recommended entry point is the **schema layer**. Declare virtual 2D tables and do CRUD; the schema is persisted inside the DB file, so no CREATE is needed on reopen.

```rust
use enchudb::schema::Database;

let mut db = Database::create("/tmp/app.db")?;

let users = db.table("users")
    .number("id")
    .tag("name")
    .number("age")
    .primary_key("id")
    .build()?;

let alice = users.insert()
    .set("id", 1i64).set("name", "Alice").set("age", 30i64)
    .commit()?;

let hits = users.where_eq("age", 30i64)
    .where_eq("name", "Alice")
    .find()?;

let latest = users.recent(80);   // newest first (reverse insert order), independent of table size
```

`build()` pre-resolves col → himo_id, so the hot-path string lookup disappears internally. "Drop to the engine for performance" is normally unnecessary (the schema layer has been zero-cost since v0.3.0).

For low-cardinality columns that you group / filter on (`dept` / `status` / categories), pass a hint of the distinct-value count via `.cardinality(n)`. Aggregations that use that column as the group key (`group_sum` / `group_min` / `group_max` / `histogram`) then take a dense, parallel fast path (without the hint they fall back to a HashMap, [#46](https://github.com/Mutafika/enchudb/issues/46)). It is a hint, not a cap — you can still tie values beyond it.

```rust
db.table("events")
    .number("id")
    .number("kind").cardinality(16)   // low-cardinality column you group / filter on
    .number("ts")
    .primary_key("id")
    .build()?;
```

reopen:

```rust
let db = Database::open("/tmp/app.db")?;
let users = db.get_table("users").unwrap();   // no CREATE needed, schema already restored
```

Apps that store lots of large text (`Leaf` himos — article bodies, tool output, long notes) and would overflow the default 512 MiB leaf region can size it explicitly with `Database::create_growable_with_leaf(path, max_entities, leaf_data_size)` ([#109](https://github.com/Mutafika/enchudb/issues/109)).

See [`crates/enchudb-schema/README.md`](./crates/enchudb-schema/README.md) for the full API.

### Live queries (subscribe to a result set)

Instead of re-running `find()` to see what changed, subscribe to the query once and poll the **difference**:

```rust
let tokyo = users.where_eq("city", "Tokyo").subscribe()?;

let first = tokyo.poll();          // everything that matches right now, as `added`
users.insert().set("id", 9i64).set("city", "Tokyo").commit()?;
let d = tokyo.poll();              // d.added == [the new row], d.removed == []
tokyo.count();                     // current size, same as find()?.len()
```

- The result set starts empty. Applying each `poll()` (first `removed`, then `added`) keeps you equal to what `find()` would return at that moment. Changes that cancel out between two polls (a row entering and leaving) are not reported.
- Every write path is covered: local writes (sync and async), rows that arrive from other peers through sync, and deletes.
- It tracks **which rows are in the result**, not their contents. A row that stays in the result while an unrelated column changes is not reported, so read the contents after polling.
- The conditions are the same as `find()`: `where_eq` / `where_ref` / `where_in` / `where_range` / `where_gt`-family, or `all()`. `where_eq` on a string that nobody has written yet starts matching once someone does.
- `poll()` returns entity ids in the same form as `find()` (with the peer prefix).
- A subscription lives in memory only. After a reopen you subscribe again, and the first `poll()` returns the whole current result as `added`. If you treat `added` as "new since last time", keep your own persisted record of what you already processed.
- A row can show up in `added` before the rest of its columns are written, if you poll while another thread is inserting it (an insert writes its columns one by one) or while a sync pull is still applying it. Once the write call has returned (`commit()`, `pull_once()`), a poll sees the complete row.
- Drop the returned `LiveQuery` to unsubscribe. It does not borrow the `Database`, so you can keep it in a struct and poll it from another thread.
- With no subscriptions, a write costs the same as before (one atomic load). A subscription only re-checks the rows whose condition columns were written. The re-check is done in the writer thread, so a subscription on a hot column adds roughly 25 ns to each write of that column.

The engine-level API is `Engine::subscribe(Vec<LivePred>)`.

### Declared answers (named subscriptions that survive a reopen)

A subscription lives in memory. If the app always wants the same answer ("adults", "orders per city", "top 10 by score"), declare it once under a name. The shape is stored in the DB (`{db}/tables`), and every later open re-registers the subscription before the oplog is replayed, so the app only asks for it by name:

```rust
// first run: declare (returns a subscription you can use right away)
let adults = users.all().where_gt("age", 30i64).answer("adults")?;
let per_city = users.all().answer_counts("per_city", "company.city")?;
let spent = orders.where_eq("status", "paid").answer_sums("spent", "customer.region", "amount")?;
let top = users.all().order_by_desc("score").limit(10).answer("top")?;

// every later run: take it by name
let db = Database::open("/tmp/app.db")?;
let adults = db.answer("adults").and_then(Answer::into_query).unwrap();
let first = adults.poll();      // the whole current result as `added`, then only differences
db.answers();                   // ["adults", "per_city", "spent", "top"]
db.drop_answer("spent");        // forget it (the declaration is removed from the DB too)
```

- The first `poll()` after an open builds the answer (it reads the table, like a fresh `subscribe()` would); the open itself does not get slower, declared or not.
- The handle points at a subscription the engine owns: dropping your handle does not unsubscribe, and taking the same name twice gives two handles on one poll state (a difference is delivered to one of them).
- Declaring the same name with the same shape again does nothing; a different shape replaces it.
- An older binary that does not know the declarations opens the DB normally (it just does not register them, and if it rewrites the table definitions they are gone).

### Positions: process a result incrementally and resume after a restart

`poll()` hands you the difference since the previous `poll()`, so if the app crashes between a poll and finishing its own work, that difference is gone. `poll_since(version)` makes the position explicit: every difference a subscription hands out gets a version number, and asking for "everything since version v" composes the differences since then (a row that entered and left in between is not reported; a row that left and re-entered is in both lists). Declared answers record from the moment they are declared (or re-registered at open); a plain `subscribe()` starts recording at its first `poll_since` / `snapshot`.

Where to keep the version: in the DB, next to the rows the app writes, so the position cannot run ahead of the work. `prepare_cursors()` (build phase) adds a local-only table `_cursors`; `cursor_set` / `cursor_get` store a named position (`kind` = what it belongs to, `pos`, an optional HLC as a hint). The table goes through the oplog like any other write but is never sent to peers.

```rust
let mut db = Database::create("/tmp/app.db")?;
db.prepare_cursors()?;                      // once, in the build phase
let users = db.table("users").number("id").number("age").primary_key("id").build()?;
let adults = users.all().where_gt("age", 30i64).answer("adults")?;

// each run: continue from the stored position, or start over when it is no longer available
let adults = db.answer("adults").and_then(Answer::into_query).unwrap();
let (delta, version) = match db.cursor_get("adults") {
    Some(c) => match adults.poll_since(c.pos) {
        Ok(x) => x,
        Err(Truncated { from: _ }) => {       // older than this open, or dropped from the record
            let (all, version) = adults.snapshot();
            (LiveDelta { added: all, removed: vec![] }, version)
        }
    },
    None => { let (all, version) = adults.snapshot(); (LiveDelta { added: all, removed: vec![] }, version) }
};
process(&delta);                              // write your own rows first ...
db.cursor_set("adults", Cursor { kind: CURSOR_ANSWER, pos: version, hlc: None })?;   // ... then the position
```

- `poll_since` returns `Err(Truncated { from })` when the record cannot produce the difference: the version is from before this open (versions never repeat across opens, so a stored one is always refused after a restart), it was dropped from the record (16 MiB per subscription by default, `Engine::set_answer_log_limit`), or it is ahead of the current version. `from` is the oldest version that still works. `snapshot()` returns the whole current result with its version, and `poll_since` continues from there.
- Differences handed out by `poll()` or a `LiveGroup` are recorded too, so `poll_since(v)` is the same whichever way the app consumed them.
- `LiveCounts::poll_since` / `snapshot` do the same for aggregates (the groups that moved, with their current count and sum).
- The oplog keeps writes in order: after a crash the replayed DB never has the position without the rows written before it. The other way round (rows without the position) can happen and means "process that batch again".
- The same table holds changefeed positions: `Cursor { kind: CURSOR_CHANGEFEED, pos }` where `pos` is the next number to receive (`first + records.len()` from the last `on_changes_at`), passed to `add_change_listener_from` after a restart. Writes to local-only tables (`_cursors` included) are not handed to change listeners, so storing the position inside `on_changes_at` does not feed itself back into the stream.

### Repeated searches inside one group

`where_eq("author", 7).where_range("score", 10, 20)` has to look at every row of author 7 and drop the ones outside the range. When the same author keeps being read like that, the engine orders that author's rows by `score` in memory, and later searches read only the matching rows. There is nothing to declare: which groups are ordered, and by which column, follows from how many rows the searches looked at in vain.

- It applies to `find` / `count` with one equality (`where_eq` / `where_ref`) plus a range or another equality on a different column of the same table. `order_by(..).limit(k)`, dotted paths (`company.city`) and subscriptions are not covered yet.
- It is a cache. Nothing is stored in the DB, results are the same rows as without it, and a group that stops being read is dropped. Without `order_by` the order of the result was never defined, and it can change once a group has been ordered.
- It uses at most 64 MiB. `db.engine().set_auto_index_limit(bytes)` changes the limit (`0` turns it off), and `db.engine().auto_index_stats()` reports what is held now.
- A DB opened read-only next to a live writer does not use it.

### Conditional writes and local transactions

Use `EntityUpdate::commit_if_eq` to claim a row under the writer's row lock. Use `Query::subscribe_columns` to compare selected values on rows that stay in a query result. On Unix, `TransactionalDatabase` can commit a batch across rows and tables in a separate local store. It stages a database copy and atomically replaces the generation marker. See the [schema examples and limits](./crates/enchudb-schema/README.md#条件付き更新と実行-id).

### Column history (system-versioned columns)

Choose the columns to keep with `.history(col)`. You can read one row, list or count the rows that had a value, or list the versions of a row. For a known UNIX epoch millisecond, use `for_system_time_as_of(ms)`. To include a just-completed write on a local database, capture a history point.

```rust
use enchudb::schema::{Database, HistoryPoint, Value};

let mut db = Database::create("/tmp/app.db")?;
db.table("ticket").number("id").tag("status").number("prio").primary_key("id")
    .history("id").history("status").build()?;
let t = db.get_table("ticket").unwrap();
let a = t.insert().set("id", 1).set("status", "open").set("prio", 3).commit()?;
let before = t.history_point(&["id", "status"])?;
t.entity(a).set("status", "closed").commit()?;

let at = t.at_history_point(&before);
assert_eq!(at.get(a, "status")?, Some(Value::Text("open".into())));
assert_eq!(at.where_eq("status", "open")?, vec![a]);
assert_eq!(at.count_eq("status", "open")?, 1);

db.engine().flush_clean()?; // use oplog_sync() with a WAL
let bytes = before.to_bytes();
let saved = HistoryPoint::from_bytes(&bytes)?;
assert_eq!(t.at_history_point(&saved).get(a, "id")?, Some(Value::Number(1)));
```

A point records the positions of the selected histories at one instant. You can request one during concurrent writes. Retry `TemporalError::Point(HistoryPointError::Busy)` if the positions could not be confirmed together. A point can fall between updates to different cells, including updates made by one call. It provides no transaction boundary.

- Capture on the local writer with peer sync disabled. After a clean close, a read-only process can use the saved points. Retain the DB, the original history declarations and the row IDs, or find past IDs with `where_eq`. A point neither copies values nor prevents trimming. Independently modified copies of the same database can share declaration IDs.
- Before exporting a point, persist the database and check the result. For a sequence of points over the same columns, use `HistoryPoint::encode_series(&points)` and `HistoryPoint::decode_series(&bytes)`. The checksum detects accidental damage. Only load points you trust.
- If the disk is full, a write can change the current value while its version does not fit in the history. The DB remembers this per column, across restarts. The next `history_point` that selects such a column first records the current values of the affected rows as changes that happened "no later than now", without stopping writers. If they still do not fit, it returns `HistoryPointError::Unavailable`: free some space and call it again. Opening the DB with a writer does the same, so no reopen is needed. A DB with peer sync takes no points, so there only the next open with a writer makes this correction. Received changes that leave the current value alone (a write that lost to a newer one, a write to a deleted row from before the delete, a second delete of the same row) cannot be corrected that way. While such a change does not fit in the history, the DB refuses it (`SyncOutcome::rejected_capacity`), the position in that author's records does not move past it, and a pull after some space is freed takes it. Two rows found to have the same primary key are likewise folded only once the versions of the folded row fit. Refused writes in other columns or tables do not affect a point. Reads at a time inside the gap still answer without the missing versions, and nothing marks those answers. Versions that 0.43.0 or older failed to record (0.43.1 or older in a DB with peer sync, 0.43.3 or older for received changes that left the current value alone) are not known to be missing.
- [The inventory example](crates/enchudb-schema/examples/history_point.rs) recalculates seven totals after reopening, including deletion and reuse of a product code. Run `cargo run --locked -p enchudb-schema --example history_point`.
- For a version list use `t.for_system_time_all().versions(a, "status")?`. Use `t.for_system_time_between(from_ms, to_ms)` for an inclusive time range.
- History starts when the column is declared (rows that already have a value start from it); asking for an earlier time is `TemporalError::BeforeHistoryStart`. A WAL is not needed: writes without one are timed by the engine clock.
- Versions are per column (SQL:2011 versions whole rows; a row's version at time t is its columns' versions at t). A version carries no "who"; keep a `changed_by` column with history if you need one.
- How long history is kept is the app's decision: the DB only drops history older than a time when asked (`delete_history_before`, whole sections of about a million changes at a time, so slightly older versions can remain; `history_starts_at` tells where history now starts). Writers are not stopped while it runs.
- `history_now_ms(col)` reports the last fully settled millisecond. A just-completed write can be more recent. In a local writer the call advances the clocks to the start of the next millisecond. To include a particular version in a time-based query, check that the settled time has reached that version's `sys_start_ms`. With sync enabled the received line also limits the settled time.
- A late change can be recorded just after the settled time. Peers can then disagree about the preceding interval even when it has settled. Use `t.for_system_time_as_of(ms).get_with_status(eid, "status")?` to read both `value` and `uncertain`. If the flag is set, the next change may already have happened by the time you asked about, even if the value is `None`. Ordinary reads, lists and counts return the recorded answers without this flag.
- Cost for non-Leaf columns (single writer, x86 VM, 1 M rows): a change to a declared column costs about 80–110 ns more than to an undeclared one (about 700–770 more instructions, background linking included), 64 bytes on disk per change and 48 bytes per row for the latest change of each row; reading one row at a past time takes about 0.4 µs with about ten changes per row (more changes per row is slower); the rows that had a value at a time take about 25–35 µs per thousand rows, after a first read of that value that builds an index (about 80 ms for 1 M rows). DBs without a declaration cost about the same as before (0–4% more instructions per write).
- Leaf history stores one immutable file per distinct payload per column. New payloads require durable writes. Trimming versions keeps the payload files until the column history is dropped.
- Leaf payload files are checked when they are read: if a past text is missing or its contents changed (an incomplete backup, disk damage), `get`, `versions` and `where_eq` / `count_eq` return an error whenever the answer depends on that text, and other reads answer as usual. Missing files are looked for once per open, so a file removed while the DB is open may go unnoticed by `where_eq` until the next open. The check finds damage, not deliberate edits. Writing the same text again stores it again.
- Enable peer sync before declaring history. History is unavailable for Tag columns with vocabulary reclamation, packed or in-memory databases, replicas and wasm. A process that opens the DB readonly while the writer did not close cleanly gets an error from the history reads (the current values read as usual); a readonly process next to a live writer reads history consistently.
- A declaration that cannot be used when the DB is opened (its files are missing or damaged, e.g. a backup without `hist/`, or the column no longer allows history) is kept: history reads of that column return an error and `drop_history` removes it (declare again to start a new history). Opening for writing is refused only when the files exist but cannot be opened (file descriptor limit, memory, disk errors); fix the cause and open again.
- A DB without a WAL that declared history does not mark itself clean on `flush` / `flush_clean`, only when the engine is dropped: a process that ends after `flush_clean` without dropping the engine pays a check of every row of the declared columns on the next open.
- History uses format v16, or v17 with peer sync. Declaring Leaf history upgrades the database to v18, which 0.41.3 and older cannot open. Dropping the last Leaf history while other columns keep theirs puts it back to v16 / v17, and dropping every declaration (`Engine::drop_history`) and closing puts the DB back to its previous format (if the format could not be written back at that moment, the next writer open of this version does it).

#### Upgrading a database with synchronized history to 0.43

Keep a backup of the entire closed database, including `hist/` and the WAL. Upgrade the writers together. Open with a 0.43 writer before starting read-only processes. The first open inspects retained entries and can rebuild both history indexes to put delayed changes back into the order applied to the cell. Allow time and room for that rebuild. After an interruption, use a 0.43 writer to resume.

The format versions and WAL wire records are unchanged. The last tick of each millisecond now retains the full logical order for synchronized writes. Earlier writers could lose that order. If two retained changes of the same row and column share that tick and the original order is unknown, the affected column reports unavailable history and rejects trimming. Current values remain accessible. Check the open warnings and keep the original files for recovery. Previously discarded changes cannot be recovered from a point. Avoid switching back to an older binary on an upgraded database. For rollback restore the pre-upgrade backup.

### Engine layer (for graph ops / custom dispatch)

```rust
use enchudb::{Engine, ValueType};

let db = Engine::create_standalone("/tmp/my.db")?;
db.define_himo("age", ValueType::Number, 100);

let alice = db.entity().unwrap();
db.tie(alice, "age", 30);
db.tie_text(alice, "city", "Tokyo");

db.rebuild();
let result = db.query(&[("age", 30)]);
```

### SQL frontend (`features = ["sql"]`)

```rust
use enchudb_sql::{Database, Output};

let mut db = Database::create_growable_tiny("/tmp/notif.db")?;

db.execute("CREATE TABLE notif (key TEXT PRIMARY KEY, dismissed_at INTEGER)")?;
db.execute("INSERT OR REPLACE INTO notif VALUES ('uuid-abc', 1715174400)")?;

if let Output::Rows { rows, columns } = db.execute("
    SELECT key, dismissed_at FROM notif
    WHERE dismissed_at > 1715000000 AND dismissed_at IS NOT NULL
    ORDER BY dismissed_at DESC
    LIMIT 10
")? {
    // rows[i][j] = Value::Integer | Text | Null
}
drop(db);

let mut db = Database::open("/tmp/notif.db")?;
assert_eq!(db.list_tables().len(), 1);    // schema already restored
```

Non-SQL consumers can read the schema via `Database::list_tables()`.

### C ABI (`features = ["ffi"]`)

```bash
cargo build --release -p enchudb-ffi
# → target/release/libenchudb_ffi.{dylib,so,a}
```

```c
#include "enchudb.h"
enchudb_db* db;
enchudb_open("/tmp/x.db", &db);
enchudb_exec(db, "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)");

enchudb_result* r;
enchudb_query(db, "SELECT * FROM t", &r);
for (size_t i = 0; i < enchudb_result_rows(r); i++) {
    int64_t id = enchudb_result_int(r, i, 0);
    const char* name = enchudb_result_text(r, i, 1);
}
enchudb_result_free(r);
enchudb_close(db);
```

Header: `crates/enchudb-ffi/include/enchudb.h`; demo: `crates/enchudb-ffi/examples/demo.c`.

### CLI (`enchu`)

A `sqlite3`-style REPL that drives the engine directly. It speaks `query_lang` syntax (`age:30 city:"Tokyo" | group dept | sum salary`) and dot commands (`.himos` / `.entity <eid>` / `.dump` …). It does **not** go through SQL.

```bash
cargo install --locked --path crates/enchudb-cli
enchu --version                             # check the writer before opening a DB

enchu --create --tiny /tmp/state.db          # new DB (1024-row preset)
enchu /tmp/state.db                          # enter the REPL
enchu /tmp/state.db -e 'age:30 | count'      # one-shot
enchu --readonly /tmp/state.db               # read-only open
```

A REPL session:

```
enchu> .define name tag
defined name (tag, max_values=0)
enchu> .define age num
defined age (num, max_values=0)
enchu> + name:"alice" age:30
+0
enchu> + name:"bob" age:25
+1
enchu> age:30
0
enchu> age:30 | count
1
enchu> .entity 0
eid=0
  name: "alice"
  age: 30
enchu> .quit
```

create presets: `--default` / `--compact` / `--growable` (default) / `--tiny`.

### Durability (oplog)

```rust
let db = Engine::create_concurrent_with_oplog("/tmp/my.db", 256 * 1024 * 1024)?;

let e = db.entity().unwrap();
db.tie_async(e, "age", 30);
db.oplog_sync()?;     // fsync + msync
// or oplog_commit() for a background fsync (Async mode)
```

A returned write is in the mapped file, so it survives a killed process. It survives power loss
once it has been flushed: by the background flush (every 100 ms) or by `oplog_sync()`.

The oplog file is split into two halves that are used in turn (oplog file format 4, since 0.37). Writers append to one
half; when it is full they move to the other one, and the background thread flushes the full half and empties it while
the writers keep going. A writer waits only when both halves are full, that is when flushing cannot keep up. Before 0.37
the oplog was one ring, and to make room the background thread paused every append while it flushed the whole DB
(#388: 170–190 ms per pause on a disk whose msync takes 5 ms). One record must fit in one half (half of the capacity
passed to `finish_with_oplog` / `open_concurrent_with_oplog`); a larger record is refused (`FaultKind::WalSpace`). An
oplog smaller than 32 KiB keeps the single ring and pauses as before. `Engine::wal_switches()` counts the moves between
halves and `Engine::wal_room_folds()` the times a waiting writer was given room. A DB that syncs to peers cannot empty a
half until its records have been handed on. If that is stuck, writes still land in the DB, but their records drop out of
the stream (`wal_dropped_records` / `wal_commit_failures`), and peers catch up by bootstrap.

Change listeners (`add_change_listener`) do not hold the oplog. Records they have not received
yet move to an in-memory backlog when a half is emptied; past its cap (64 MiB,
`set_change_backlog_limit`) the listeners are detached and told so (`on_detached`). Dropping the
engine waits until the listeners have taken what is left, but not for a listener that has stopped
returning: after 5 seconds without a return it closes anyway, and the rest is handed over when that
listener comes back (#636). A listener that panics inside its callback is detached alone and told so
(`on_detached`); the other listeners keep receiving, that batch included (#718). To keep the stream across restarts, call `enable_change_log(cap)` once: records then go to
`changefeed.seg` with numbers that never repeat. `on_changes_at(first, records)` tells a
listener those numbers. Store the next number with your own commit, and after a restart call
`add_change_listener_from(listener, next)` to continue where you stopped. If the log has
already dropped that number, the call returns `Truncated { from }`; re-read the current state
instead. Size the log above what you write between two write-outs (the 100 ms tick, or your own
`oplog_sync()` calls): records are copied into the log one write-out at a time and listeners read
after the copy, so a single write-out larger than the log detaches even a listener that had caught
up (#716). One write to a number column takes about 210 bytes in the log (about 5000 per MiB); see
`enable_change_log` for a sizing table. Writes to local-only tables (names starting with `_`, `define_reserved_table`, such as
`_cursors`) are not handed to listeners, just as they are not sent to peers, so a listener can store
its position in one of them without receiving its own writes back.

Emptying a half leaves its previous records in the file until they are overwritten. Every record therefore carries the
lap it was written in (an 8-byte mark after the payload, since oplog file format 3), and recovery stops at the first
record whose lap is not the current lap of its half. Without it, a power loss right after a half was emptied could present
the old records as the continuation of the new ones when the OS had written the header page before the data pages (#608).
Laps keep increasing across both halves, so recovery replays the older half first. A format-3 oplog (0.36) is read as a
single ring and becomes format 4 the first time it is emptied. A format-4 oplog cannot be opened by 0.36 and earlier (a
format-3 one by 0.35 and earlier); to go back, close the DB cleanly and delete `{db}/oplog` (after a clean close
everything in it is already applied).

### RAG (`enchudb-rag`)

```rust
use enchudb_rag::{RagStore, Chunk, Meta, Query, Filter};

let mut store = RagStore::builder()
    .path("./rag")
    .dim(384)
    .meta_value("tenant", 100)
    .meta_symbol("lang")
    .build()?;

let hits = store.search(
    Query::new(&query_vec)
        .filter(Filter::symbol("lang", "en").and(Filter::value("tenant", 3)))
        .top_k(10)
)?;
```

Sub-ms RAG at personal scale (~1M chunks) by filtering on metadata first. For measured numbers see [`crates/enchudb-rag/examples/`](./crates/enchudb-rag/examples).

## Benchmarks

Reproduction commands, measured numbers, and hardware are collected in [`benches/README.md`](./benches/README.md). We keep inflated numbers out of the README — anyone curious can run them and verify.

```bash
cargo bench --bench core
cargo run --release --example vs_db
```

## Architecture

- **himo**: an attribute attached to an entity — the unit of indexing, named by any UTF-8 string.
- **Column**: the source of truth, mmap-persisted, `Column[himo][eid] = value`.
- **LockFreeCylinder**: per-value eid buckets, value → bucket in O(1), append-only + epoch for lock-free concurrent reads; a cylinder slice + a Column filter gives multi-condition AND.
- **oplog** (`enchudb-oplog`): crash consistency, background fsync, ring-buffer reuse.
- **Virtual 2D table layer** (`enchudb-schema`): bundles N himos under one table name, pre-resolves col → himo_id, and persists the schema inside the DB file. The SQL frontend and FFI sit on top of this.

Mental model: the whole engine is one big tangle of vines — the vines are himo, and an entity is the body hidden where vines cross. A single himo's contents form a 2D table (value × eid buckets).

Each sub-crate has its own `README.md` with details, and `docs/` holds architecture / concurrency / migration notes. For a quick term lookup, see [`docs/glossary.md`](docs/glossary.md) (a per-layer index plus disambiguation of easily-confused homonyms).

## File layout

Since 0.26.0 (format v10) **a database is a directory**: one file per region, so each
region grows independently and only what you write is materialised. Everything that
belongs to the DB lives inside it — `mv`, `rm -r` and `cp -r` move the whole thing.

```
{path}/                     the database (FILE_VERSION 10–16)
  header.seg                header: capacities, himo table, flags
  entities.seg              live bitmap + free stack
  vocab.{data,offsets,index}.seg
  himoreg.{data,offsets,index}.seg
  content.{index,data}.seg
  leaf.data.seg             LeafStore (variable-length text)
  himo/NNNN.seg             one Column per himo (id = NNNN, never reused)
  ver/NNNN.seg              per-cell HLC version column (syncing DBs only)
  tomb.seg                  tombstone column (syncing DBs only)
  sync.payload.seg          `_sync_ops` payload ring (syncing DBs only, since 0.31.0)
  hist/                     column history (declared columns only): per column NNNN.seg (header),
                            NNNN.KKKKKK.sec (changes, 64 B each, in sections), NNNN.head.seg /
                            NNNN.hlog (latest change per row), NNNN.byval (value → rows index),
                            NNNN.base (values kept when older sections were deleted)
  oplog                     WAL (when enabled)
  tables                    table definitions (+ PK / extent blocks)
  eidmap, vocabmap          foreign-eid / vocab translation (only when syncing)
  eidmap.log                eidmap changes since its last rewrite, appended (folded into
                            eidmap on a clean close; relay bootstrap serves them folded)
  pktombs                   deleted primary keys, appended (syncing DBs that deleted a PK row)
  crc                       region CRC (only when seal_integrity is used)
  schema                    enchudb-schema's table schema
  lock                      writer exclusion (flock on writer open, released on close)
<blob_root>/                BlobStore (separate directory, content-addressed)
```

Every segment file is mapped on top of a large private reservation, so its base
pointer never moves while it grows: a segment starts at one page and its commit grows
geometrically as you write (only the *apparent* size grows; blocks are allocated for the
pages you touch). The per-cell version regions are created by `enable_sync_tables()`
**immediately** (they are separate files, so nothing has to be remapped) and a DB that
never syncs simply does not have them.

**Column files keep their cells 17 MiB away from their header** (format v13, since 0.30.0,
[#400](https://github.com/Mutafika/enchudb/issues/400)). A column is indexed by the
DB-wide entity id, so the column of a table created after a large one has a long run of
zeros between its 16-byte header and its first row. APFS turns any hole shorter than about
16 MiB next to a write into real blocks, so on macOS each such column used to cost up to
~16 MB of zeros on disk (eids up to ~4 M). Separating the cells from the header leaves that
hole alone; it costs 17 MiB of virtual reservation per column and nothing on disk. New DBs
use this layout on macOS / Linux / Android (`GrowableOptions::column_pad` overrides it; iOS
and Windows keep the old layout by default because their reservations are sized to the
capacity). Existing DBs keep working as they are; move them with
`Engine::migrate_column_pad(path)` (offline, in place, resumable). A v13 DB is not opened
by 0.29 or older; `pack_dir` still writes the old (v12) packed layout.

**Sync payloads live in their own ring** (format v14, since 0.31.0,
[#410](https://github.com/Mutafika/enchudb/issues/410)). The records the oplog→sync bridge
keeps for peers used to be stored in the vocabulary, which never reclaims bytes, so a busy
syncing DB grew its vocabulary by every record ever bridged until Tag writes failed. They
now go to `sync.payload.seg`, a FIFO byte ring sized from the `_sync_ops` capacity (16 MiB
to 1 GiB) whose space is reused as acked rows are reclaimed; when it is full the bridge
waits, as it does when `_sync_ops` itself is full. A syncing DB becomes v14 the first time
it bridges with 0.31, after which 0.30 or older refuses to open it (an older binary would
see the rows as broken and purge undelivered records). Non-syncing DBs and the wire format
are unchanged.

**File descriptors.** A writer keeps one fd open per segment file (≈ number of himos + 10)
for the lifetime of the handle — reopening on every growth step made macOS write the
dirty pages back on each `close`, which cost 25% of sequential write throughput. Readers
(`open_readonly`) keep no fds. Retained fds are budgeted: on first use enchudb raises the
soft `RLIMIT_NOFILE` to the hard limit (launchd gives GUI apps 256) and keeps at most
half of it; segments beyond the budget fall back to open-per-growth, so a hard limit of
64 still works, just slower. `db_files::remove_db` / `disk_usage` are the helpers for
deleting and measuring a DB.

**Single-file databases (v8 / v9, up to 0.25.x) are not opened by this build.** Convert
them once, offline, with

```rust
enchudb::Engine::migrate_v9_to_v10("old.db", "new.db")?;   // new.db is a directory
```

which copies only the data extents (a 10 GB-apparent v8 store becomes a few MB on
disk) and moves the old `old.db.tables` / `.oplog` / `.schema` sidecars inside. The
packed single-file layout is still produced by `Engine::pack_dir` for transfer /
bootstrap and read back by `unpack_to_dir` / `from_bytes`.

## Disk space

Segment files are committed lazily: a fresh default-capacity store is ~6 MB in
`du -sh` (it was 26 GB *apparent* as a single file up to 0.25, 95 GB with sync), and
both apparent and physical size grow with what you actually write. On Windows the
segments are sparse files sized to their reservation, so `dir` still shows the reserved
size there. Three consequences remain worth knowing.

**1. A full disk is refused, not crashed — but only on a best-effort basis.** Writes go
through `mmap`, so when the kernel cannot allocate a block for a hole it raises
**SIGBUS** rather than returning `ENOSPC`: there is no write syscall for the errno to
come back from. Two mitigations are in place
([#167](https://github.com/Mutafika/enchudb/issues/167)):

- **The grow path checks free space first.** `ftruncate` never reports `ENOSPC` (it just
  extends sparsely), so before extending, the engine calls `statvfs` and requires
  *(bytes to commit + a 32 MB margin)* to be available. If they are not, it returns
  `io::ErrorKind::StorageFull` as a normal `Result`.
- **That result is no longer discarded.** When the commit cannot be extended, the write
  is **refused** rather than performed against an uncommitted page — counted as
  `FaultKind::DiskSpace` and reported through a rate-limited warning.

```rust
eng.disk_free_bytes();  // Option<u64> — growable backings only; watch this
eng.space_denials();    // grow refusals; non-zero means writes are being dropped
eng.fault_count(enchudb::FaultKind::DiskSpace);
```

This is deliberately best-effort: a write into a hole **inside an already-committed
range** does not pass through the check (the margin exists to absorb exactly that).
Reserving the whole file with `fallocate` would close the gap but defeats the sparse
design, so it is not done. `create` still succeeds regardless of free space (it only
does `set_len`), so the failure surfaces later, at write time. **Provision for the
apparent size, not the current physical usage** — "`df` says there is room" is not a
safety property here.

**2. Copying the DB.** Use `enchudb_engine::copy_db_dir` (a clone that opens: segments
plus sidecars, minus the lock) or `Engine::snapshot_export` (a consistent copy). Both
walk `SEEK_DATA` / `SEEK_HOLE` per file and copy only data. Note that **APFS fills any
hole smaller than 16 MB on write**, so `pack_dir` / `unpack_to_dir` punch the zero
ranges back out with `F_PUNCHHOLE` after writing; Linux keeps seek-created holes as is.

**3. External backup tools have the same problem.** `rsync` without `--sparse`, naive
`cp`, and apparent-size-based tools (Time Machine) will expand the file. Prefer
`snapshot_export`, or pass the sparse-aware flags. If the reserved size is a problem
(Windows), create with a smaller `max_entities` — since 0.26.0 the entity cap can be
raised later with `grow_entity_cap`, up to the reservation chosen at create time.

Note that `snapshot_export` does **not** fsync: the copy lands in the page cache, so a
power loss right after can lose it. That is deliberate (it keeps snapshots fast by not
re-persisting the source); fsync it yourself if the snapshot is a backup you rely on.

## Capacity limits

enchudb is embedded — it runs inside someone else's process — so "the DB is full" and
"that value does not fit" must not take the host down with them. Since 0.21.0+ these
never panic ([#59](https://github.com/Mutafika/enchudb/issues/59)): the write is
**refused**, counted per kind, and reported through a rate-limited warning. APIs that
can carry an error return one.

```rust
use enchudb::FaultKind;

eng.entity();                                 // Result — Err when the eid space is
                                              // exhausted, or when the anonymous table
                                              // is closed (entity_in is the one to use
                                              // then). Same shape as entity_in().
eng.fault_count(FaultKind::EntitySpace);      // refused: no eid slots left
                                              // (grow_entity_cap raises the cap; tables
                                              // auto-grow into free eid space first)
eng.fault_count(FaultKind::VocabSpace);       // refused: vocab_max_entries or
                                              // vocab_data_size reached (grow_vocab
                                              // raises both while open)
eng.fault_count(FaultKind::ContentSpace);     // refused: content region full
eng.fault_count(FaultKind::ValueOutOfRange);  // refused: value == u32::MAX (sentinel)
eng.fault_count(FaultKind::DiskSpace);        // refused: cannot grow the file
eng.fault_total();
```

The Tag dictionary (`vocab`) is shared by every table and **never gives values back**:
a value stays in it after the last row using it is deleted. A table that puts unique
values (IDs) in a Tag column therefore consumes the budget at the rate it creates rows,
not at the rate it keeps them. `Engine::vocab_usage()` returns the entry / byte counts and
limits in O(1), so you can watch the headroom; `Engine::grow_vocab(max_entries, data_size)`
raises the limits on a live DB, up to 4x the limits it was opened with (reopen to go
further). The reservation is address space only — RAM and disk grow with what is written.
On Windows the reservation is not widened (segment files are sized to their reservation
there, and a wider one would stop older binaries from opening the DB), so `grow_vocab`
only has the 64 KiB rounding slack to work with.

To have the dictionary give values back, enable reclaiming: `GrowableOptions { vocab_reclaim:
true, .. }` at create, or `Engine::enable_vocab_reclaim()` on an existing DB (takes effect on
the next open; the file version becomes 12, which older binaries refuse). A value whose last
referencing cell is gone frees its slot, and slots are reused oldest-freed-first — but only
after the write that freed the slot has been written out (the periodic write-out, `flush` or
`oplog_sync`), so that a power loss never leaves a cell on disk pointing at a reused slot. The
dictionary therefore holds the live values plus whatever was freed since the last write-out; a
writer that frees slots faster than the write-out runs writes the body out itself once the
waiting slots reach half of the remaining headroom (or 65,536). Value ids
carry a 2-bit generation, so an id kept from before the reuse (an app-cached `vocab_id`, say)
resolves to nothing instead of to the new value — **an id is only valid while its value is
alive**. Reference counts live in `vocab.refs.seg` inside the DB directory and are reused as-is
after a clean close, so opening costs nothing extra. After a crash (or when the file is missing,
or an older 0.29.0 binary wrote to the DB) they are recounted at open from the live rows, in time
proportional to rows × dictionary columns (empty eid slots are skipped 64 at a time). Subscriptions hold
the ids of the texts they match, so reuse never redirects them. The value bytes themselves are
not reclaimed yet — the data area still grows with every value inserted, so watch
`vocab_usage().data_bytes` and use `grow_vocab` there.

A non-zero count means writes were dropped on purpose. Watch it the way you would watch
a queue depth: the DB stays readable and usable, but it is telling you it could not
accept everything.

## Concurrency

A SQLite-WAL-style model: **one writer process + unlimited readers**.

| Goal | API | lock | concurrent processes |
|---|---|---|---|
| Write + read | `Engine::open_concurrent_with_oplog` / `Engine::open_standalone` | exclusive | 1 |
| Read only | `Engine::open_readonly` / `Database::open_readonly` | none | unlimited |
| Read only, no writer ever | `Engine::open_immutable` / `Database::open_immutable` | none | unlimited |

The writer holds `flock(LOCK_EX)` on `{path}/lock` for the engine's lifetime. A second writer blocks until the first is dropped (same as sqlite's default). Readonly opens take no lock, so they coexist with the writer; calling a write API on one panics so you notice immediately.

Inside the writer process, several threads can write at once. Without an oplog, writes to different rows run in parallel: on the machine we measured (M4 Max), 8 threads together wrote about 3–4× as fast as one. With an oplog, every write appends a record to one ordered log. When the log is busy, a thread leaves its record in a slot of its own and the thread holding the log appends every waiting record in one go, so the log changes hands once per batch instead of once per record ([#506](https://github.com/Mutafika/enchudb/issues/506)). On the same machine, 8 threads with an oplog together wrote 4.9 M writes/s, about 0.7–0.9× as fast as one thread (5.7–6.9 M/s); earlier versions, which handed the log over for every record, reached only 0.2–0.4×. The log is still one ordered stream, so extra threads do not add write throughput: if it matters most and the DB has an oplog, a single writing thread is still the fastest.

Reading variable-length text (`Leaf` / text himos) while a writer is live should go through `Engine::get_text_owned`, which returns an owned `Vec<u8>` via a per-slot gen-seqlock (the borrowing `get_text` is for single-threaded / quiesced access). This is what makes cross-process readonly reads of live text torn-read-safe ([#106](https://github.com/Mutafika/enchudb/issues/106) / [#113](https://github.com/Mutafika/enchudb/issues/113)).

The same applies to the other two borrowing reads: use `get_content_owned` instead of `get_content`, and `get_entity_owned` instead of `get_entity`. Debug builds enforce this ([#107](https://github.com/Mutafika/enchudb/issues/107)): a borrowed read of a `Leaf` value panics on an `open_readonly` engine, and on any engine where another thread has written `Leaf` values since borrowed reads began (a concurrent writer, the consumer applying `tie_text_async`, a sync apply). Writing and reading from one thread, reading from many threads after writes have finished, and `Tag` columns are not affected. Release builds do nothing.

For a DB that no process will ever write again (built elsewhere, then published by swapping the directory in), open it with `open_immutable` ([#395](https://github.com/Mutafika/enchudb/issues/395)). Like `open_readonly` it takes no lock, so any number of readers open it at once and a writer is never kept waiting, but borrowed `Leaf` reads are allowed. Opening fails with `WouldBlock` if a writer has the DB open. In debug builds every borrowed `Leaf` read checks that no writer has the DB open at that moment, and panics if one does.

For a GUI app + CLI sharing one DB, the recommended pattern is **the GUI opens `open_readonly` and the CLI opens as a writer subprocess**. See [`docs/concurrency.md`](./docs/concurrency.md).

### Writes between peers (sync)

Since 0.11, EnchuDB is **multi-writer**: any peer can write to any entity, and conflicts are resolved per card (himo) by HLC LWW (concurrent writes are settled by time). Convergence is **logical** (exchanging ops converges the contents) rather than physical replication. Refs that point at a replica of a foreign entity propagate too — the `TieRef` op carries the world id (peer-prefixed eid) since 0.22.0. Up to 0.10.x it was per-entity single-writer (only the author could write).

Tables with a primary key treat rows with the same key as one row: a row another peer created with the same key is bound to the local one (#141).

- **Delete wins.** Writes addressed to a deleted row are dropped, even when they are newer than the delete (a peer that edits the row without having seen the delete loses the edit). Rows other peers created with the same key before the delete are the same row and go with it, including rows that arrive after the delete (#513, #577; the deleted keys are kept in `pktombs`). A row added with the same key after the delete is a new row and lives.
- **Renames keep the row.** Writing a new key is a rename: the old key still names the same row, so a row another peer created with the old key without knowing about the rename joins it. Whether it joins is decided by time, like deletes: a row created with the old key before the rename joins the renamed row, one created after the rename is a new row (#569, #617).
- **Two own rows renamed into one key fold.** When another peer's rename gives two rows this peer created the same key, they are folded into one row like any two rows with the same key. An eid of the folded row that the app still holds keeps working: reads and writes through it reach the kept row, and so do records other peers address to it. The folded row's slot is never reused (#612).

#### Sync through a host

The default setup is a **host**: a peer with its own DB that every client publishes to and pulls from. The host applies each client's records to its DB and relays them in its own `_sync_ops`, so the host's DB is where every record lives (it survives a restart). Peers can still pull from each other directly (`HttpRelay`, `InMemoryTransport`, WebSocket).

```rust
use enchudb_transport::host::{HttpHost, HttpHostTransport};

// the host (a sync DB with a non-zero peer id)
let host = HttpHost::start("0.0.0.0:8080", host_engine, Some("host.cursors".into()))?;

// a client
let t = Arc::new(HttpHostTransport::connect("http://host:8080".into(), engine.peer_id())?);
let s = Syncer::new(engine.clone(), t.clone())
    .with_cursor_path("client.cursors".into()); // how far this client has received; without it every restart starts over
s.serve_state(); // lets the host ask for this client's state when it is missing some of its records
s.publish_since(Hlc::ZERO);
let out = s.pull_once(t.host_id());
if out.history_truncated {
    for a in out.truncated_authors {
        s.bootstrap_pull_via(t.host_id(), a); // the host serves the author's state
    }
}
```

- **The host relays every record it takes, not only the ones that won on it** (#698). Clients only hear from the host, so a record that lost last-write-wins on the host still goes out: a losing key write is the only record that says "this row id is the row with this key", and a client that never saw it could not attach later writes, deletes or renames addressed to that row id to its own row. Each client resolves last-write-wins itself, as it would pulling from the author directly. Records the host refused (ACL, signature, out of space) are not relayed; they are redelivered.
- The host acknowledges what it applied, so each client's `_sync_ops` is reclaimed as soon as the host has its records (a client that stays away does not hold the others back). A client's pull acknowledges the host's stream, so the host's `_sync_ops` is reclaimed too.
- A client whose cursor is below the host's reclaimed floor is told so (`history_truncated`) and catches up from the host's state.
- **Give the client a cursor file** (`Syncer::with_cursor_path`). The cursor is what tells the host how far this client has received. A client without one starts every restart as a first-time client: once the host has reclaimed anything, its first pull applies nothing and returns `history_truncated`, and it receives nothing until the app runs `bootstrap_pull_via` for the listed authors.
- The state the host serves for an author carries, as its cursor, how far the host has received **that author's own records** — not the newest version in the author's rows, which can be another client's clock when someone else edited them (#710). Records the author publishes later still reach a client that caught up from the state.
- **Deleted-row bookkeeping is forgotten once everyone is past it.** Each client tells the host how far it has published its own writes and how far it has received the host's stream. The host hands out the line every active client has passed, and the host and the clients drop the deleted keys (`pktombs`) and the deletes of rows they no longer map that are older than it. A host started without a `cursor_path` hands out no line (after a restart it would not know whom to wait for), so nothing is forgotten under it.
- **A client that has never published holds the line.** Until it publishes once (an empty publish counts: `Syncer::publish_since` tells the host how far it has published even when it has nothing to send), the host does not move the line, because the client may still hold offline writes older than it. A client that only pulls and never publishes keeps the line where it is.
- **A client that stays away for 30 days** (`HttpHost::set_silence_limit`) stops counting, both for the line and for the host's `_sync_ops` reclaim. The 30 days are counted in time the host was running: while the host is down (or its wall clock jumps) no client grows more silent, so a host that comes back after a long stop does not turn its clients away (#713). When it comes back it can still pull, but the host refuses every record it publishes from then on and `HttpHostTransport::rebase_required()` turns true: rebuild the local DB from the host under a new peer id, then redo those writes (the old DB still holds rows deleted while it was away, so even a new write could bring one back). `rebase_required()` also turns true on the first pull after coming back, so a client that only reads learns that its DB no longer matches the host (#712). A client syncing for the first time is never refused: its offline writes are taken even when they are older than the line.
- Old clients (`HttpTransport`, `/publish` and `/pull`) can talk to a host; their acks don't reach it, so their part of the host's `_sync_ops` is not reclaimed, and while one is active the line does not move.
- Not yet: the host reads its whole `_sync_ops` for every pull.

`HttpRelay` is the earlier board: it keeps records in memory per publisher and does not carry acks, floors or state, so over it no `_sync_ops` is ever reclaimed and a truncated client is never told.

#### What a differential pull does *not* promise

A puller's cursor advances to the **max HLC it received, per author**. Two things follow, and both are contracts rather than bugs:

- **A publisher-side `SubscriptionFilter` makes the cursor scope-dependent.** Records the filter drops are skipped by the cursor, so widening a subscription later does **not** bring the past back through a differential pull — and no truncation is signalled either. Recover the widened range with `Syncer::bootstrap_pull_via`. `Syncer::suppressed_since(target)` shows what a publisher declined to send, per author; `suppressed_records()` is the running total (always 0 with the default `AllRecords`).
- **A state batch served by a *replica* can be incomplete at cell granularity**, not just row granularity — a relay cannot always map a cell back into the author's namespace. A text (Tag) cell another peer wrote into the author's row is served as that peer's record (same row id, that peer's dictionary ids), so a batch for one author can carry records whose `author_peer` is someone else (#711); a cell no peer's namespace can carry is left out. `Engine::state_records_dropped()` counts the cells it declined to serve (0 on the ordinary relay path), and the replica warns once when it serves such a batch.

Neither is silent any more, but neither is fixed by retrying: both recover through a direct bootstrap from the author (behind a host there is no such path — a cell left out of the host's state stays missing until it is written again).

## Testing

```bash
# unit + integration (~400 tests, ~1 min)
cargo test --workspace

# heavy scaling / stress tests (run manually)
cargo test --workspace -- --ignored

# bench
cargo bench --bench core
```

## Project status

Still 0.x. Not at SemVer 1.0 yet; breaking changes to the API / on-disk format are possible. Use in production at your own risk.

## License

Licensed under the [Functional Source License, Version 1.1, Apache 2.0 Future License](LICENSE.md) (FSL-1.1-Apache-2.0).

In short:

- You may **use, modify, and redistribute** EnchuDB for any purpose **other than offering it as a competing product or service**.
- **Each released version converts to Apache 2.0 two years after that version's release.** The project as a whole stays under FSL while continuously updated; only the specific past releases roll into Apache 2.0.

See [`LICENSE.md`](LICENSE.md) for the full text, and <https://fsl.software/> for background on the FSL.

### Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you shall be licensed under FSL-1.1-Apache-2.0 as above, without any additional terms or conditions.
