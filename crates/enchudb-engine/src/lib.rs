//! EnchuDB — 紐ベース円柱エンジン。単一ファイル。
//!
//! ```
//! let path = format!("/tmp/enchudb-doc-{}.db", std::process::id());
//! let _ = enchudb_engine::db_files::remove_db(&path);
//! let mut db = enchudb_engine::Engine::create_standalone(&path).unwrap();
//! db.define_himo("age", enchudb_engine::ValueType::Number, 100);
//! let e = db.entity().unwrap();
//! db.tie(e, "age", 30);
//! db.tie_text(e, "city", "東京");
//! db.rebuild();
//! let result = db.pull_raw("age", 30); // O(1)
//! assert_eq!(result, vec![0]);
//! # let _ = enchudb_engine::db_files::remove_db(&path);
//! ```
//!
//! # ディスク容量について (#167)
//!
//! 本体 DB は **sparse ファイル**。 apparent size は create 時に
//! `max_entities` x `max_himos` から決まる固定値で (既定 capacity で ~95 GB)、
//! 実際に消費するのは書いた分だけ (数百 KB)。 `df` は動かない。 これは設計どおり
//! だが、 3 つ注意が要る。
//!
//! **1. ディスクが埋まるとエラーではなく SIGBUS でプロセスごと落ちる。** 書き込みは
//! `mmap` 経由なので、 穴に block を割り当てられない (`ENOSPC`) 時に errno を返す先が
//! 無く signal になる。 `Result` で受けられないし、 通常のコードでは捕まえられない。
//! `create` は `set_len` するだけなので **作成時点では必ず成功し**、 落ちるのは後で
//! 書いた時。 **空きは apparent size ぶんを見込むこと** — 「`df` に空きがある」 は
//! 安全を意味しない。
//!
//! **2. DB を copy すると穴が実体化しうる。** `std::fs::copy` は macOS では穴を維持
//! する (APFS clonefile) が、 **Linux では 0 で埋めて書き出す**。 [`copy_sparse`] は
//! `SEEK_DATA` / `SEEK_HOLE` でデータ範囲だけを写すので、 こちらを使うこと
//! (`Engine::snapshot_export` は既に使っている)。
//!
//! **3. 外部のバックアップツールも同じ罠を踏む。** `--sparse` 無しの `rsync`、 素の
//! `cp`、 apparent size で数えるツール (Time Machine) はファイルを膨らませる。
//! apparent size 自体が問題になる用途では、 `max_entities` を小さくするか
//! `create_growable_*` を使う。

pub(crate) mod append_vec;
pub(crate) mod paged;
pub(crate) mod append_bucket;
pub(crate) mod lockfree_cylinder;
pub(crate) mod order_index;
#[doc(hidden)]
pub mod deck_spin;
/// dense 配列を伸ばした回数 (診断用、 request23)。 `segment_map::grow_stats` と同じ位置づけ。
pub use lockfree_cylinder::dense_grow_count;
pub(crate) mod region;
// request21 (v10): 1 ファイル 1 予約の segment mmap。 unix は zero page 予約 + MAP_FIXED
// commit、 Windows は sparse file の全域 map (placeholder API 版は後続)。 旧 growable_map
// (1 ファイル固定 layout の commit 高水位、 unix 限定) はこれに置き換わって撤去。
#[cfg(all(not(target_arch = "wasm32"), unix))]
pub mod segment_map;
#[cfg(all(not(target_arch = "wasm32"), windows))]
#[path = "segment_map_windows.rs"]
pub mod segment_map;
#[cfg(not(target_arch = "wasm32"))]
pub mod segments;
#[cfg(not(target_arch = "wasm32"))]
pub mod sync_payload_ring;
pub mod change_log;
pub mod db_files;
pub mod column;
pub mod vocabulary;
pub mod leaf_store;
pub mod entity_set;
pub mod cylinder;
pub mod himo_store;
pub mod sparse_runs;
pub mod content_store;
pub mod engine;
pub mod query_lang;
pub mod ravn;
pub mod cas;
// `wal::*` / `keys::*` / Hlc / PeerId / EntityId / make_eid 等は
// `enchudb-wal` crate に分離済。 後方互換 re-export は提供しない。
// 移行ガイド: docs/migration-wal-crate.md
pub mod hlc_store;
pub mod eid_translator;
// #560: `.eidmap` の追記 (`eidmap.log`)。
pub(crate) mod eidmap_log;
/// #731: eid の local = 世代 | 場所。
pub(crate) mod generation;
/// 場所を使い回した時の前の住人の記録 (`prev.seg`)。
pub(crate) mod prev_slots;
// #513: 消した主キーの記録 (主キーが同じなら同じ行)。
pub(crate) mod pk_former;
pub(crate) mod pk_tombs;
pub mod transport;
// `sync::Syncer` は `enchudb-sync` crate に分離済。
// engine は single-peer でも動くので sync を直接持たない。
pub mod changefeed;
// live query (クエリ購読): 条件に当てはまる entity 集合の差分を購読する。
pub mod live;
// 列の履歴: 宣言した列の書き込みを identity ごとに持つ履歴 (segment を足すので packed / wasm は持たない)
pub mod history;
// 行の書き込み境界 (#206) と同じ cell への並行書き込みの直列化 (#135)。
pub mod row_lock;
// #419: 中身を指す cell の書き込みと本体の書き出しの順序 (中身を指す列の msync の間だけ書き手を待たせる)。
pub(crate) mod publish_gate;
// #978: 削除が落とした cell の書き出しと tombstone (tomb.seg) の順序 (列の msync の間だけ削除を待たせる)。
pub(crate) mod delete_gate;
// 円柱を組んでいない紐の書き手は紐の write_lock を取らずに門を通る (組む側・barrier は門を閉じて中の書き手を待つ)。
pub(crate) mod write_gate;
// 円柱を組んだ紐の書き手は紐の write_lock を取らずに値ごとの鍵で書く (違う値の書き手どうしは並ばない)。
pub(crate) mod value_locks;
// WAL 付きの engine の裏の thread (書き出し係) を寝かせて起こす係 (#391)。
pub(crate) mod consumer_waker;
#[cfg(test)]
mod tests_issue131;
// crate の中の test の確保を数える (#1080)。 数えるのは数え始めた thread だけ
#[cfg(test)]
pub(crate) mod test_alloc;

/// 試験の DB の path (`/tmp/{stem}_{pid}_{連番}_{時刻}.db`)。 並べて回した別の process の試験と取り合わない (#906)。
/// 呼んだ thread (= 試験 1 本) が終わる時に消す。 名前が run ごとに変わるので、 試験の中で消さない helper
/// (`query_lang` / `ravn` の setup など) の分が run のたびに積もらないように。 試験の中で消してもよい (2 度消すだけ)。
#[cfg(test)]
pub(crate) fn test_db_path(stem: &str) -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = format!("/tmp/{stem}_{}_{seq}_{nanos}.db", std::process::id());
    TEST_DB_PATHS.with(|p| p.0.borrow_mut().push(path.clone()));
    path
}

/// [`test_db_path`] が渡した path。 thread の終わりに消す (試験の engine は試験の関数が返る時に落ちている)。
#[cfg(test)]
struct TestDbPaths(std::cell::RefCell<Vec<String>>);

#[cfg(test)]
impl Drop for TestDbPaths {
    fn drop(&mut self) {
        for p in self.0.get_mut().drain(..) {
            let _ = std::fs::remove_dir_all(&p);
            let _ = std::fs::remove_file(&p);
        }
    }
}

#[cfg(test)]
thread_local! {
    static TEST_DB_PATHS: TestDbPaths = const { TestDbPaths(std::cell::RefCell::new(Vec::new())) };
}
// Transport implementations moved to `enchu-transport` crate.
pub mod acl;
pub mod integrity;
pub mod blob_store;
pub mod sparse_copy;

pub use engine::{DbState, Engine, EntityValue, EntityValueOwned, SnapshotFiles, AuditFilter, MigrationStats, LeafScale, GrowableOptions, FaultKind, PkValue, RemoteApply, TieRejected, VocabUsage, Cursor, CURSOR_ANSWER, CURSOR_CHANGEFEED, CURSORS_TABLE, DEFAULT_ANSWER_LOG_LIMIT};
pub use live::{Agg, AnswerHandle, AnswerSpec, GroupedLiveQuery, KeyedDelta, LiveCounts, LiveGroup, LiveDelta, LiveKeyed, LivePred, LiveQuery, TouchedDelta, TouchedLiveQuery, MAX_BRANCHES, MAX_KEYS};
pub use sparse_copy::copy_sparse;
/// 番号で受け直す流れ (changefeed の記録・宣言された答え) の 「その位置はもう無い」。
pub use change_log::Truncated;
pub use deck_spin::AutoIndexStats;
#[cfg(not(target_arch = "wasm32"))]
pub use engine::copy_db_dir;
pub use engine::{EngineStats, Invariants};
pub use himo_store::{CellValue, ValueType};
pub use cas::{CASStore, BlockHash};
pub use ravn::{Ravn, RavnResult};

