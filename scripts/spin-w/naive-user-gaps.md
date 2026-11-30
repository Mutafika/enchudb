# Row-level history: documentation gaps (first-time user)

Written while building `history_audit.rs` and `history_aggregate.rs` from the user
documentation only: the root `README.md`, `docs/architecture.md`, `docs/glossary.md`,
the rustdoc of `enchudb-schema` (`cargo doc -p enchudb-schema --no-deps`) and the `///`
comments in `crates/enchudb-engine/src/engine_history.rs`. Function bodies, tests,
existing examples, `scripts/spin-w/` and git history were not used. Where a doc was
silent, the answer came from a compiler error or a trial run (including a throwaway
probe crate outside the repo, for the WAL and reopen cases).

1. **Finding the feature at all.**
   Needed: where row-level history is documented.
   Looked: `README.md`, `docs/architecture.md`, `docs/glossary.md`.
   Problem: none of them mentions history, `for_system_time_*`, `TemporalError` or
   `RowVersion`. The README sends readers to `crates/enchudb-schema/README.md` for "the full
   API", but the feature is only in rustdoc. No `CLAUDE.md` exists either, although one was
   expected.
   Resolved: rustdoc (`TableBuilder::history`, `Table::for_system_time_*`, `AsOf`,
   `SystemTime`, `RowVersion`, `TemporalError`).
   Fix: add a "Row history (prototype)" section to the README with a 10-line example.

2. **Language and internal jargon.**
   Needed: to read the API docs.
   Looked: rustdoc and `docs/`.
   Problem: the README is in English, but `docs/*.md` and all of the history rustdoc are in
   Japanese. They also use internal terms such as 「スピン 案 W の試作」, 「地平」 (horizon),
   「確定の線」 and 「案 E の係」 without defining them.
   Resolved: careful reading. 「地平」 turned out to mean the start of the history.
   Fix: provide English rustdoc for the public history API, drop the project codenames, and
   say "history start (horizon)".

3. **`TableBuilder::history` points to the wrong read API.**
   Needed: how to read the history from the schema layer.
   Looked: `TableBuilder::history` doc.
   Problem: it says 「読みは engine の value_at / history / pull_at」, which are engine
   methods that take packed HLC times. It does not mention `Table::for_system_time_as_of`
   and the other schema readers.
   Resolved: found `for_system_time_*` by browsing the `Table` page.
   Fix: "Read with `Table::for_system_time_as_of` / `_between` / `_from_to` / `_all`."

4. **How to open the DB, and whether a WAL is needed.**
   Needed: does history require `finish_with_oplog` / `open_with_oplog`?
   Looked: `TableBuilder::history` doc, `Engine::declare_history` doc, README.
   Problem: there is no direct statement. The `TableBuilder::history` doc only implies it, in
   the sentence that says writes without a WAL are stamped with "the engine clock".
   `declare_history` says that times are the WAL record's HLC, so it was unclear whether the
   two modes give comparable times.
   Resolved: trial runs. Plain `Database::create` with no WAL works, and
   `finish_with_oplog` followed by `open_with_oplog` also gives epoch-ms times. History
   survives the reopen.
   Fix: "Works with or without a WAL; times are Unix-epoch ms in both; history persists
   across reopen."

5. **Time unit and clock.**
   Needed: what number to pass as `ms`.
   Looked: `for_system_time_as_of` 「壁時計の ms」, `RowVersion.sys_start_ms`.
   Problem: the docs do not say "since the Unix epoch". The engine docs talk about
   `history::pack`ed HLC values, so it was unclear whether the schema API takes raw ms or
   packed values.
   Resolved: trial run. The values match `std::time::SystemTime::now()` in epoch ms.
   Fix: "`ms` = milliseconds since the Unix epoch (same as `SystemTime::now()`)".

6. **Getting "now" in the same clock.**
   Needed: a timestamp `t` to ask about later, and "now" for comparison.
   Looked: `Table` and `Database` rustdoc.
   Problem: the schema layer has no "now" or "history clock" accessor. The engine has
   `history_clock` and says the engine clock is max(wall ms, column clock + 1), so stamps can
   run ahead of the wall clock.
   Resolved: used `SystemTime::now()` and accepted the small risk.
   Fix: add `Table::history_now(col)`, or state that `SystemTime::now()` is the clock to use.

7. **Name clash: `enchudb_schema::SystemTime` and `std::time::SystemTime`.**
   Needed: `SystemTime::now()`.
   Problem: with `use enchudb_schema::*; use std::time::*;` the compiler reports
   `ambiguous_glob_imports` and `no function named now for enchudb_schema::SystemTime`.
   Nothing in the docs warns about this.
   Resolved: compiler error. Fixed by importing explicitly or writing
   `std::time::SystemTime`.
   Fix: rename the period type (for example `SystemTimePeriod`), or add a note in its doc.

8. **"AS OF ms includes changes inside that ms" bites when you take `t` and then write.**
   Needed: the state just before a change.
   Looked: `for_system_time_as_of` (「その ms の中の変更を含む」).
   Problem: the rule itself is documented, but the consequence is not. Taking `now_ms()` and
   writing straight away puts the write in the same ms, so AS OF `t` already shows the new
   value. A related consequence: two changes in the same ms produce a zero-length version
   `[t, t)`. I saw a `done` version followed by a `deleted` version in the same ms.
   Resolved: trial run. Sleep 1–2 ms after taking `t`.
   Fix: add "a write in the same ms as `t` is visible at `t`; versions may be zero-length".

9. **"Who changed it" is promised but not available.**
   Needed: the author of each version.
   Looked: `SystemTime::versions` (「誰がいつ何に変えたか」 は版の並び), `RowVersion`, the
   glossary's `audit()`.
   Problem: `RowVersion` has only value, times and flags. It has no author, peer, session,
   HLC or LSN that could be joined with `audit()`. The doc sentence claims "who" anyway.
   Resolved: impossible. The audit example says so in a comment and suggests a
   `changed_by` column with `.history()`, written in the same commit.
   Fix: remove "誰が" from the doc, or add an author/HLC field to `RowVersion`.

10. **Deleted rows and mapping a past answer back to the primary key.**
    Needed: the order id of each row returned by `AsOf::where_eq`, including deleted rows.
    Looked: `AsOf::get` (deleted rows readable by their old eid), `RowVersion.deleted`.
    Problem: `where_eq` returns `EntityId`s. For a deleted row, `table.entity(eid).get("id")`
    returns `None` (trial run), and `AsOf::get(eid, "id")` fails with `NoHistory` unless the
    primary-key column also has `.history()`. Neither fact is documented.
    Resolved: declared `.history("id")` as well.
    Fix: "To identify rows in past answers, also declare `.history()` on the key column."

11. **`EntityId` is not reachable from `enchudb_schema`.**
    Needed: to name the type returned by `insert().commit()` and `where_eq`.
    Looked: crate index and `all.html`.
    Problem: the signatures say `EntityId`, but it is neither re-exported nor linked in
    `--no-deps` docs. Its crate (`enchudb_oplog`) is only named in the engine source.
    Resolved: let type inference handle it.
    Fix: `pub use enchudb_oplog::EntityId;` in enchudb-schema.

12. **What `Value` comes back.**
    Needed: how to print values from `get` / `versions`.
    Looked: `enum Value` (Null / Number(i64) / Text(String) / Ref).
    Problem: the variants are undocumented and there is no `Display`. It is unclear when
    `Some(Value::Null)` appears as opposed to `None`.
    Resolved: trial run. Tag columns gave `Text`, number columns gave `Number`, and a deleted
    or removed value gave `None`. `Null` never appeared.
    Fix: document which column type maps to which variant, and when `Null` occurs.

13. **`from_horizon` / `uncertain`.**
    Needed: whether the audit output should show them.
    Looked: `RowVersion` field docs.
    Problem: both are defined abstractly ("the real change was earlier"). The docs do not say
    which user actions produce them: declaring history on a column that already has data,
    trimming, or recovery after a crash. Both were always `false` in my runs.
    Resolved: printed them as flags and did not trigger them.
    Fix: give one sentence per flag on when it occurs and how to present it, for example
    "valid since at least X".

14. **Where the history starts.**
    Needed: what happens if I ask before the history existed.
    Looked: `TemporalError::BeforeHorizon`, `Table::history_starts_at`.
    Problem: the docs are reasonable, but they do not say that the start is the moment of
    declaration (`build()`), not the first write. They also do not say that rows written
    before the declaration get their value at the declaration time.
    Resolved: trial run. `history_starts_at` was about 11 ms before my `t` (the `build()`
    time), and `as_of(start - 1)` and `as_of(0)` both returned `BeforeHorizon`.
    Fix: "History starts when `.history()` is first built; earlier times are
    `BeforeHorizon`."

15. **The error for a column without history depends on whether the column exists.**
    Needed: to demonstrate `NoHistory`.
    Problem: an unknown column gives `TemporalError::Schema(UnknownColumn)`, while an existing
    column without `.history()` gives `NoHistory`. This is not stated.
    Resolved: trial run.
    Fix: list both cases in the `TemporalError` doc.

16. **Retention: `keep_history` and `trim_history`.**
    Needed: how to keep the history bounded.
    Looked: `Table::keep_history`, `Database::trim_history`.
    Problem: `trim_history` only trims columns that are about 1/4 over their limit, so a
    first call returns `[]`, and there is no "trim now" in the schema layer. It is also not
    said that `Table` (from `db.table(..).build()`, which takes `&mut db`) must be dropped
    before `db.trim_history()` can be called. I worked that out from the signatures.
    Resolved: dropped the table first. `trim_history` returned `[]`, as expected.
    Fix: show a full retention example, including when trimming actually happens.

17. **Restrictions are described inconsistently.**
    Needed: which columns can have history.
    Looked: `TableBuilder::history` ("not Leaf, not sync DBs") and `Engine::declare_history`.
    Problem: the engine doc also refuses Tag columns of a vocab-reclaim DB, reserved tables,
    and packed or readonly DBs. The schema doc omits these and does not say where a refusal
    surfaces (`build()` error?).
    Resolved: not hit (no reclaim DB). Plain Tag and Number columns worked.
    Fix: copy the full refusal list into `TableBuilder::history` and name the error returned.

18. **Stale and broken links in `docs/architecture.md`.**
    Needed: how to create, open and remove a DB, to clean up the temp dir.
    Looked: `docs/architecture.md` §4 and the README "File layout" section.
    Problem: architecture.md says "1 file = 1 DB" with `{path}.oplog` sidecars, but the
    README says that since 0.26 a DB is a directory. architecture.md also links to
    `docs/concurrency.md`, `docs/migration-*.md` and `docs/proposals/`, which do not exist.
    Resolved: followed the README. `Database::create(dir)` and `remove_dir_all(dir)` at the
    end.
    Fix: update architecture.md §4 to the directory layout and remove the dead links.
