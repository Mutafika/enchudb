//! EnchuDB 仮想 2D テーブル層 — **native API**。
//!
//! SQL ではなく、 schema を declare すると himo_id が pre-resolve されて
//! query / insert は名前 lookup なしで engine に直 dispatch される。 SQL 層
//! (`enchudb-sql`) はこの上に薄く乗る parser。
//!
//! ## 使い方
//!
//! ```rust,no_run
//! use enchudb_schema::{Database, ColumnType};
//!
//! let mut db = Database::create("/tmp/app.db")?;
//!
//! let users = db.table("users")
//!     .number("id")
//!     .tag("name")
//!     .number("age")
//!     .tag("city")
//!     .primary_key("id")
//!     .build()?;
//!
//! // insert (row-shaped、 内部では N 本の tie)
//! let alice = users.insert()
//!     .set("id", 1)
//!     .set("name", "Alice")
//!     .set("age", 30)
//!     .set("city", "Tokyo")
//!     .commit()?;
//!
//! // query — col → himo_id は build 時に解決済み
//! let young = users.where_eq("age", 30).find()?;
//! let multi = users.where_eq("age", 30).where_eq("city", "Tokyo").find()?;
//!
//! // get / update / delete
//! let age = users.entity(alice).get("age");
//! users.entity(alice).set("age", 31).commit()?;
//! users.entity(alice).delete()?;
//! # Ok::<(), enchudb_schema::SchemaError>(())
//! ```
//!
//! ## relation (cross-table ref)
//!
//! ```rust,no_run
//! # use enchudb_schema::{Database, ColumnType};
//! # let mut db = Database::create("/tmp/x.db")?;
//! // 先に referenced 側 table を build
//! db.table("companies").number("id").tag("name").primary_key("id").build()?;
//!
//! let users = db.table("users")
//!     .number("id")
//!     .tag("name")
//!     .ref_to("company", "companies")  // users.company : Ref → companies.eid
//!     .primary_key("id")
//!     .build()?;
//! # Ok::<(), enchudb_schema::SchemaError>(())
//! ```
//!
//! ## 永続化
//!
//! schema は DB ファイル内の content blob として serialize される。 `Database::open`
//! 時に自動で復元、 himo_id も再 resolve される。 `Drop` で flush が呼ばれるので
//! 手動 flush は不要 (明示的に呼びたい場合は `db.engine_mut().flush()`)。

mod column_subscription;
pub use column_subscription::{ColumnDelta, ColumnSubscription};
#[cfg(unix)]
mod transaction;
#[cfg(unix)]
pub use transaction::TransactionalDatabase;

use enchudb_engine::{AnswerHandle, AnswerSpec, Engine, ValueType};
/// #118: growable layout の全 knob を露出する options 型を re-export
/// (`enchudb_schema::GrowableOptions` / `LeafScale` で使えるように)。
pub use enchudb_engine::engine::TableEidUsage;
pub use enchudb_engine::{GrowableOptions, LeafScale};
pub use enchudb_engine::LiveDelta;
pub use enchudb_engine::TouchedDelta;
/// 差分の位置: 名前付きの位置 ([`Database::cursor_get`] / [`Database::cursor_set`]) と、 組めない位置の印
/// ([`LiveQuery::poll_since`])。
pub use enchudb_engine::{Cursor, Truncated, CURSOR_ANSWER, CURSOR_CHANGEFEED};
pub use enchudb_oplog::EntityId;
use std::sync::Arc;

// 0.8.7: schema sidecar 拡張子。 `{db_path}.schema` で永続化。
// 0.6.x までの schema_meta_entity (= anonymous entity に blob を載せる方式) は
// `define_table` 後に anonymous が close されると panic する vestigial path
// だったため撤去、 `.schema` sidecar に置き換えた (issue note: schema_meta_entity
// は 0.7.0 の名残、 削除すべき)。 旧 DB 互換のため legacy blob 読み込み path も
// 残してあり、 初回 open で `.schema` sidecar に migrate されて以降は新 path のみ。
// legacy (= 0.6.x の blob entity) 互換読み込み path 用、 新規書き出しでは使わない。
const LEGACY_SCHEMA_META_HIMO: &str = "__enchu_schema_meta__";
const LEGACY_SCHEMA_MARKER: &str = "__enchu_schema_v1__";
const LEGACY_SCHEMA_BLOB_HIMO: &str = "__enchu_schema_blob";

/// 列の型。
///
/// - `Number` — inline 数値 (ValueType::Number)。 0 以上 `u32::MAX` 未満
/// - `BigInt` — 64 bit 整数 (ValueType::Number64)。 負の数、 ms / µs の時刻、 64 bit の ID。 値域は
///   [`BIGINT_MIN`]`..=`[`BIGINT_MAX`] (`i64::MAX` だけは空の印と重なるので使えない)。 engine には大小の順を
///   保つ符号化 (`v ^ 2^63`) の u64 で置くので、 範囲・並び・上位 k 件がそのまま効く
/// - `Tag` — 共有タグ、vocab 経由 (ValueType::Tag)。enum / カテゴリ / 名前など引かれる値向き
/// - `Leaf` — 終端タグ、FreeStore 経由 (ValueType::Leaf)。備考 / 本文など引かれない自由記述向き
/// - `Ref` — 他テーブル entity への参照 (ValueType::Ref)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Number,
    Tag,
    Leaf,
    Ref,
    BigInt,
}

/// `ColumnType::BigInt` の最小値。
pub const BIGINT_MIN: i64 = i64::MIN;
/// `ColumnType::BigInt` の最大値 (`i64::MAX` は符号化すると engine の空の印 `u64::MAX` になる)。
pub const BIGINT_MAX: i64 = i64::MAX - 1;

/// BigInt の値 → engine の u64 (大小の順を保つ: 符号 bit を反転)。 値域外 (`i64::MAX`) は None。
fn big_raw(v: i64) -> Option<u64> {
    (v <= BIGINT_MAX).then_some((v as u64) ^ (1 << 63))
}

/// BigInt の値の engine 上の値 (`Engine::query_by_id64` などで索引を直接引く時用)。 値域外 (`i64::MAX`) は None。
pub fn bigint_raw(v: i64) -> Option<u64> {
    big_raw(v)
}

/// engine の u64 → BigInt の値。
fn big_val(raw: u64) -> i64 {
    (raw ^ (1 << 63)) as i64
}

/// 範囲の条件の値 (整数だけ)。
fn num(v: Value) -> Option<i64> {
    match v {
        Value::Number(n) => Some(n),
        _ => None,
    }
}

/// 列 `cd` への等値の値 → engine の値。 列の値域に入らない / 型が合わなければ None (Tag は vocab を引く
/// 呼び側で)。
fn eq_raw(eng: &Engine, cd: &ColumnInner, v: &Value) -> Option<u64> {
    match (cd.ty, v) {
        (ColumnType::Number, Value::Number(n)) if *n >= 0 && (*n as u64) < u32::MAX as u64 => Some(*n as u64),
        (ColumnType::BigInt, Value::Number(n)) => big_raw(*n),
        (ColumnType::Ref, Value::Ref(eid)) => Some(eng.ref_value(*eid)),
        _ => None,
    }
}

/// `where_in` / `where_not_in` の値 (u32) → engine の値 (昇順・重複なし)。
fn in_raw(cd: &ColumnInner, values: &[u32]) -> Vec<u64> {
    let mut raw: Vec<u64> = values
        .iter()
        .map(|&v| if cd.ty == ColumnType::BigInt { big_raw(v as i64).expect("u32 は値域内") } else { v as u64 })
        .collect();
    raw.sort_unstable();
    raw.dedup();
    raw
}

impl ColumnType {
    fn value_type(self) -> ValueType {
        match self {
            ColumnType::Number => ValueType::Number,
            ColumnType::BigInt => ValueType::Number64,
            ColumnType::Tag => ValueType::Tag,
            ColumnType::Leaf => ValueType::Leaf,
            ColumnType::Ref => ValueType::Ref,
        }
    }
    fn tag(self) -> &'static str {
        // 永続化 tag — 既存 DB 互換のため Number="I", Tag="T", Ref="R" は据え置き。
        // 新規 Leaf="L"。
        match self {
            ColumnType::Number => "I",
            ColumnType::Tag => "T",
            ColumnType::Leaf => "L",
            ColumnType::Ref => "R",
            ColumnType::BigInt => "B",
        }
    }
    fn from_tag(s: &str) -> Option<Self> {
        match s {
            "I" => Some(ColumnType::Number),
            "T" => Some(ColumnType::Tag),
            "L" => Some(ColumnType::Leaf),
            "R" => Some(ColumnType::Ref),
            "B" => Some(ColumnType::BigInt),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Number(i64),
    Text(String),
    Ref(EntityId),
}

impl From<i64> for Value { fn from(v: i64) -> Self { Value::Number(v) } }
impl From<i32> for Value { fn from(v: i32) -> Self { Value::Number(v as i64) } }
impl From<u32> for Value { fn from(v: u32) -> Self { Value::Number(v as i64) } }
impl From<&str> for Value { fn from(v: &str) -> Self { Value::Text(v.to_string()) } }
impl From<String> for Value { fn from(v: String) -> Self { Value::Text(v) } }
impl From<&String> for Value { fn from(v: &String) -> Self { Value::Text(v.clone()) } }

#[derive(Debug)]
pub enum SchemaError {
    Io(String),
    UnknownColumn(String),
    UnknownTable(String),
    TypeMismatch(String),
    BadValue(String),
    DuplicatePk,
    Parse(String),
    /// 0.9.0 (#73): 既存 table への再宣言が on-disk schema と矛盾する
    /// (on-disk 列の欠落 / 型不一致 / 並べ替え / PK 不一致)。 silent に進めると
    /// data loss になるため loud に落とす。
    SchemaConflict(String),
    /// 内部不整合 (himo_id 解決失敗など、 通常起こらない)
    Internal(String),
    /// engine が列の書き込みを拒否した (ディスクの空き不足 / 辞書が一杯 / 時計が戻った、 #316)。
    /// 拒否した列から後ろは書かれていない
    WriteRejected(enchudb_engine::TieRejected),
}

impl std::fmt::Display for SchemaError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            SchemaError::Io(s) => write!(f, "io: {s}"),
            SchemaError::UnknownColumn(s) => write!(f, "unknown column: {s}"),
            SchemaError::UnknownTable(s) => write!(f, "unknown table: {s}"),
            SchemaError::TypeMismatch(s) => write!(f, "type mismatch: {s}"),
            SchemaError::BadValue(s) => write!(f, "bad value: {s}"),
            SchemaError::DuplicatePk => write!(f, "duplicate primary key"),
            SchemaError::Parse(s) => write!(f, "parse: {s}"),
            SchemaError::SchemaConflict(s) => write!(f, "schema conflict: {s}"),
            SchemaError::Internal(s) => write!(f, "internal: {s}"),
            SchemaError::WriteRejected(r) => write!(f, "write rejected: {r}"),
        }
    }
}

impl std::error::Error for SchemaError {}

impl From<enchudb_engine::TieRejected> for SchemaError {
    fn from(r: enchudb_engine::TieRejected) -> Self {
        SchemaError::WriteRejected(r)
    }
}

#[derive(Debug, Clone)]
struct ColumnInner {
    name: String,
    ty: ColumnType,
    himo_name: String,
    himo_id: u16,
}

#[derive(Debug, Clone)]
struct RelationInner {
    from_col: String,
    to_table: String,
}

#[derive(Debug)]
struct TableInner {
    name: String,
    /// `__enchu_table` の Symbol vocab に登録した table 名の vocab_id。
    /// テーブル所属判定の超高速 path。
    table_vid: u32,
    cols: Vec<ColumnInner>,
    /// pk の `cols` index。 PK 未指定なら None。
    pk: Option<usize>,
    relations: Vec<RelationInner>,
    /// #60 / #601: 名前 (主キー) の確かめと書き込みを並べる lock。 並行 mode で 2 thread が同じ名前を書いた時、 両方が
    /// 「その名前の行は無い」 を見て両方とも新しい行を作る TOCTOU を防ぐ (upsert も insert も名前の書き換えも)。 名前の値で
    /// 選ぶ (同じ名前は同じ lock、 違う名前の書き込みはほとんど並行のまま)。 前は表ごとに 1 本で upsert だけが取った。
    name_locks: NameLocks,
}

/// #601: 名前の値ごとの lock の数。
const NAME_LOCKS: usize = 64;

/// #601: 名前の値で選ぶ lock の並び。 値は辞書の番号でなく値そのもの (文字なら bytes) で選ぶ: 新しい文字は書く途中で番号が
/// 付くので、 番号で選ぶと同じ名前の 2 本が別の lock を取りうる。
#[derive(Debug)]
struct NameLocks {
    locks: Box<[std::sync::Mutex<()>]>,
    /// #701: upsert が名前で引いた行を握ってみたら、 消えていた / 別の名前になっていた回数 (引き直した回数)。 試験が
    /// 「窓を踏んだ」 ことを見るための数で、 引き直す時にだけ足す (当たった行にそのまま書く道・新しい行の道は触らない)
    relookups: std::sync::atomic::AtomicU64,
}

impl NameLocks {
    fn new() -> Self {
        NameLocks {
            locks: (0..NAME_LOCKS).map(|_| std::sync::Mutex::new(())).collect(),
            relookups: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn lock(&self, v: &Value) -> std::sync::MutexGuard<'_, ()> {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        let mut eat = |bytes: &[u8]| {
            for &b in bytes {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
        };
        match v {
            Value::Text(s) => eat(s.as_bytes()),
            Value::Number(n) => eat(&n.to_le_bytes()),
            Value::Ref(e) => eat(&e.to_le_bytes()),
            _ => {}
        }
        self.locks[(h % NAME_LOCKS as u64) as usize].lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl TableInner {
    fn col(&self, name: &str) -> Option<&ColumnInner> {
        self.cols.iter().find(|c| c.name.eq_ignore_ascii_case(name))
    }
    /// 書き込みの builder の列: 引けた列か、 知らない列の名前 (エラーは commit で返す)。
    fn col_ref(&self, name: &str) -> ColRef<'_> {
        match self.col(name) {
            Some(c) => ColRef::Known(c),
            None => ColRef::Unknown(name.to_string()),
        }
    }
}

/// 書き込みの builder ([`RowBuilder`] / [`EntityUpdate`]) が `set` で控える列。 `set` の時に列を引いて控える (前は列の名前を
/// `String` にして控え、 commit で引き直していた: 1 行 5 列の insert で確保と解放が 9 回ずつ、 1 行 308 ns のうち約 2/3)。
/// 名前の写しを作るのは知らない列の時だけ (エラーの文に使う)。
enum ColRef<'a> {
    Known(&'a ColumnInner),
    Unknown(String),
}

impl<'a> ColRef<'a> {
    fn get(&self) -> Result<&'a ColumnInner, SchemaError> {
        match self {
            ColRef::Known(c) => Ok(c),
            ColRef::Unknown(name) => Err(SchemaError::UnknownColumn(name.clone())),
        }
    }
}

/// #73: `TableInner` は `Arc` 共有の immutable snapshot なので、 schema 変更
/// (column 追加 / PK 補完) は copy-on-write で新 Arc に差し替える。 name /
/// table_vid は `src` から引き継ぎ、 name_locks は新規 (= lock 状態は引き継が
/// ない、 migration は書き込み静止時に行う前提)。
fn rebuild_table_inner(
    src: &TableInner,
    cols: Vec<ColumnInner>,
    pk: Option<usize>,
    relations: Vec<RelationInner>,
) -> Arc<TableInner> {
    Arc::new(TableInner {
        name: src.name.clone(),
        table_vid: src.table_vid,
        cols,
        pk,
        relations,
        name_locks: NameLocks::new(),
    })
}

/// EnchuDB 上の virtual-table database。 schema 定義 + 永続化を担う。
///
/// 内部表現は `Arc<Engine>`。 build phase (Arc 共有前) は `Arc::get_mut` 経由で
/// `&mut Engine` を取り、 `define_himo` 等の schema 拡張ができる。 `finish_with_oplog`
/// 等で consumer thread を spawn して runtime phase に遷移すると、 以降は
/// `&Engine` 経由の API (tie_to / tie_text_to / query / oplog_sync) のみ。
pub struct Database {
    eng: Arc<Engine>,
    tables: Vec<Arc<TableInner>>,
    /// true なら consumer thread が走ってる (concurrent モード、 &mut 不可)。
    is_concurrent: bool,
    /// #1024: concurrent の時に `&mut Engine` を取った回数 (`load_schema` が、 engine の知らない表 / relation を足す時だけ取る)。
    /// 試験が 「普通の開き方では取らない」 ことを見る ([`Database::exclusive_engine_takes_while_concurrent`])。
    exclusive_while_concurrent: u32,
}

impl Drop for Database {
    fn drop(&mut self) {
        // single-thread モード (Arc 単一所有 + consumer なし) のみ自前で flush。
        // concurrent モードは consumer thread の shutdown sync に委ねる。
        //
        // 0.8.2: schema sidecar の persist は build phase で coalesce してるので、
        // finish_* を呼ばずに drop された path でも schema が disk に残るよう、
        // ここで persist_schema を呼ぶ。 finish_* 経由は ManuallyDrop で Drop が
        // 走らないので二重 persist にはならない。
        // open_readonly Database は engine が read-only なので persist 不要 / 不可。
        // 0.8.7: tables 0 (= 空 Database が即 drop) の場合は sidecar 書き出しは
        // skip (= 不必要な I/O を回避、 引いては growable backing で msync が
        // SIGBUS する可能性も避ける)。
        // #117: builder の `self.tables` ではなく engine 実態の user table 有無で
        // 判定する。 raw `engine_mut().define_table()` で作った table は builder の
        // `self.tables` に載らないため、 旧条件だと「空 Database」と誤認して sidecar
        // 未永続 → reopen で table 消失 / next_local 巻き戻り → 生きた eid 再払出
        // (silent 破壊) を招いていた。 user table が実在する DB は region commit 済
        // なので、 skip が避けていた「空 growable の msync SIGBUS」経路には入らない。
        let has_user_tables =
            !self.tables.is_empty() || !self.eng.list_user_tables().is_empty();
        if !self.is_concurrent && !self.eng.is_readonly() && has_user_tables {
            self.eng.set_defer_tables_persist(false);
            let _ = self.persist_schema();
        }
    }
}

impl Database {
    pub fn create(path: &str) -> Result<Self, SchemaError> {
        let eng = Engine::create_standalone(path).map_err(|e| SchemaError::Io(e.to_string()))?;
        Self::wrap_new(eng)
    }
    pub fn create_compact(path: &str) -> Result<Self, SchemaError> {
        let eng = Engine::create_compact(path).map_err(|e| SchemaError::Io(e.to_string()))?;
        Self::wrap_new(eng)
    }
    /// eager (非 growable) backing の capacity 指定版。 `create_growable_with_capacity`
    /// と同じ layout を **最初に全部確保**して開く。 growable が使えない platform
    /// (非 unix) 向け。 sparse を自動でやらない FS (NTFS 既定) では見かけサイズが
    /// そのまま実消費になる点に注意。
    pub fn create_with_capacity(path: &str, max_entities: u32) -> Result<Self, SchemaError> {
        let eng = Engine::create_with_capacity(path, max_entities)
            .map_err(|e| SchemaError::Io(e.to_string()))?;
        Self::wrap_new(eng)
    }
    pub fn create_growable(path: &str) -> Result<Self, SchemaError> {
        let eng = Engine::create_growable(path).map_err(|e| SchemaError::Io(e.to_string()))?;
        Self::wrap_new(eng)
    }
    /// `create_growable` の max_entities を絞る版。 default の 16 M は
    /// layout.total_size ~25 GB の PROT_NONE 予約を発生させ、 process exit 時の
    /// munmap teardown を重くする (issue2)。 想定 row 数が判ってる app は
    /// ここで絞ると VSZ も apparent file size も大幅に縮む。
    ///
    /// 目安: max_entities=65_536 で layout ~1.3 GB、 max_entities=1_048_576 で
    /// layout ~2.6 GB。 default は 16_777_216 = 25 GB。
    pub fn create_growable_with_capacity(path: &str, max_entities: u32) -> Result<Self, SchemaError> {
        let eng = Engine::create_growable_with_capacity(path, max_entities)
            .map_err(|e| SchemaError::Io(e.to_string()))?;
        Self::wrap_new(eng)
    }
    pub fn create_growable_tiny(path: &str) -> Result<Self, SchemaError> {
        let eng = Engine::create_growable_tiny(path).map_err(|e| SchemaError::Io(e.to_string()))?;
        Self::wrap_new(eng)
    }

    /// growable backing で開く。`max_entities` と `vocab_data_size` を明示。
    ///
    /// 大規模 Leaf text を持つアプリで `create_growable*` 系の default 512 MiB
    /// vocab cap に当たる場合に使う。目安: 1 KB / row × 1 M rows ≒ 1 GiB
    /// (Leaf 列の値も vocab に積まれるため本文総量で見積もる)。
    pub fn create_growable_with_options(
        path: &str,
        max_entities: u32,
        vocab_data_size: usize,
    ) -> Result<Self, SchemaError> {
        let eng = Engine::create_growable_with_options(path, max_entities, vocab_data_size)
            .map_err(|e| SchemaError::Io(e.to_string()))?;
        Self::wrap_new(eng)
    }

    /// growable backing + **Leaf データ領域サイズ**を明示。 大量の Leaf text
    /// (chunk 本文 / tool 出力 / 長文備考など) を持つアプリで default 512 MiB の
    /// leaf 領域 cap に当たる場合に使う。 leaf 領域は create 時に固定確保 (auto-grow
    /// しない) なので、 本文総量から余裕を持って見積もる。 `leaf_scale` は既定
    /// `Gb16` (= leaf_data_size は 16 GiB まで指定可)。
    pub fn create_growable_with_leaf(
        path: &str,
        max_entities: u32,
        leaf_data_size: usize,
    ) -> Result<Self, SchemaError> {
        let eng = Engine::create_growable_with_leaf(
            path,
            max_entities,
            None,
            Some(leaf_data_size),
            enchudb_engine::LeafScale::Gb16,
        )
        .map_err(|e| SchemaError::Io(e.to_string()))?;
        Self::wrap_new(eng)
    }

    /// #118: 全 layout knob を `GrowableOptions` で指定して growable DB を作る一本化 API。
    /// `create_growable_with_capacity` / `_with_options` / `_with_leaf` が出し損ねていた
    /// `max_himos` / `content_data_size` / `cyl_max_values` もここから設定でき、 knob の
    /// 組合せも自由。 気にする knob だけ struct-update で:
    ///
    /// ```ignore
    /// let db = Database::create_growable_with(
    ///     path,
    ///     GrowableOptions { max_entities: 4_000_000, max_himos: 8192, ..Default::default() },
    /// )?;
    /// ```
    pub fn create_growable_with(path: &str, opts: GrowableOptions) -> Result<Self, SchemaError> {
        let eng = Engine::create_growable_opts(path, opts)
            .map_err(|e| SchemaError::Io(e.to_string()))?;
        Self::wrap_new(eng)
    }

    fn wrap_new(eng: Engine) -> Result<Self, SchemaError> {
        // 0.8.2: build phase の sidecar fsync を coalesce (= define_table /
        // define_himo_in が毎回呼ぶ try_persist_tables を no-op 化)。
        // finish_* / Drop で false に戻して 1 回 explicit fsync。
        eng.set_defer_tables_persist(true);
        Ok(Self {
            eng: Arc::new(eng),
            tables: Vec::new(),
            is_concurrent: false,
            exclusive_while_concurrent: 0,
        })
    }

    /// 読み取り専用で開く。 writer lock を取らないので、 別 process が
    /// writer として開いていても並行 open 可能。 書き込み API は panic する。
    /// GUI の表示専用 process、 監視ツール等の用途。
    ///
    /// 0.8.7: schema sidecar (`{path}.schema`) があれば PK / column type 含む
    /// 完全な schema を復元。 sidecar が無い engine 直 DB (= 4.5M 行の消費側のような
    /// `Engine::define_table` 構築) でも、 engine の `.tables` sidecar + value_types
    /// から fallback 復元 (= PK は不明扱い、 column type は value_type から推定)。
    pub fn open_readonly(path: &str) -> Result<Self, SchemaError> {
        let eng = Engine::open_readonly(path).map_err(|e| SchemaError::Io(e.to_string()))?;
        let mut db = Self {
            eng: Arc::new(eng),
            tables: Vec::new(),
            is_concurrent: false,
            exclusive_while_concurrent: 0,
        };
        db.load_schema()?;
        Ok(db)
    }

    /// 書き手の居ない DB を読むだけで開く (#395、 [`Engine::open_immutable`])。 `open_readonly` と同じく lock を
    /// 取らず何 process でも同時に開けるが、 Leaf の借用の読みを debug build で止めない。 作り終えて公開した DB
    /// (次の版は別の directory に作って差し替える) 用。 開く時に書き手が居れば error。
    pub fn open_immutable(path: &str) -> Result<Self, SchemaError> {
        let eng = Engine::open_immutable(path).map_err(|e| SchemaError::Io(e.to_string()))?;
        let mut db = Self {
            eng: Arc::new(eng),
            tables: Vec::new(),
            is_concurrent: false,
            exclusive_while_concurrent: 0,
        };
        db.load_schema()?;
        Ok(db)
    }

    pub fn open(path: &str) -> Result<Self, SchemaError> {
        let eng = Engine::open_standalone(path).map_err(|e| SchemaError::Io(e.to_string()))?;
        let mut db = Self {
            eng: Arc::new(eng),
            tables: Vec::new(),
            is_concurrent: false,
            exclusive_while_concurrent: 0,
        };
        db.load_schema()?;
        Ok(db)
    }

    /// 既存 DB を WAL 有効な concurrent モードで開く。 WAL があれば自動 recover。
    /// schema は blob から復元 + himo は engine 自体に保存済みなので追加 define 不要。
    /// 返り値は `Arc<Database>` — 全 thread / sub-store で clone 共有する用。
    #[cfg(not(target_arch = "wasm32"))]
    pub fn open_with_oplog(path: &str, oplog_capacity: usize) -> Result<Arc<Self>, SchemaError> {
        let arc_eng = Engine::open_concurrent_with_oplog(path, oplog_capacity)
            .map_err(|e| SchemaError::Io(e.to_string()))?;
        Self::wrap_concurrent(arc_eng)
    }

    /// #116: `open_with_oplog` と同じ (互換のために残す)。 `queue_capacity` は 0.33 までの engine の write queue の cap で、
    /// 0.34 で queue を外したので使わない。
    pub fn open_with_oplog_with_queue(
        path: &str,
        oplog_capacity: usize,
        _queue_capacity: usize,
    ) -> Result<Arc<Self>, SchemaError> {
        Self::open_with_oplog(path, oplog_capacity)
    }

    fn wrap_concurrent(arc_eng: Arc<Engine>) -> Result<Arc<Self>, SchemaError> {
        // 0.8.7: schema sidecar / engine `.tables` から復元 (= marker himo は不要)。
        // 4.5M 行規模の engine 直構築 DB でも fallback 復元できる。
        let mut db = Self {
            eng: arc_eng,
            tables: Vec::new(),
            is_concurrent: true,
            exclusive_while_concurrent: 0,
        };
        db.load_schema()?;
        Ok(Arc::new(db))
    }

    /// build phase 終了 + concurrent + WAL モードに遷移。 WAL の書き出し係 (裏の thread) を起こし、
    /// `Arc<Database>` を返す。 消費側の CLI のように複数の sub-store で `Arc<Database>` を
    /// clone 共有する用途向け。
    ///
    /// 失敗条件: `self` が既に `Arc<Database>` 経由で共有されている (= Arc count > 1)、
    /// もしくは WAL ファイル作成 / consumer 起動が失敗。
    #[cfg(not(target_arch = "wasm32"))]
    pub fn finish_with_oplog(mut self, oplog_capacity: usize) -> Result<Arc<Self>, SchemaError> {
        // 0.8.2: schema sidecar を build phase で coalesce してるので、 ここで
        // 1 度だけ persist する (= N table 分の fsync を 1 回に圧縮)。
        // engine 側の sidecar fsync 抑止も解除して persist_schema -> eng.flush
        // 経由で try_persist_tables が走るようにする。
        self.eng.set_defer_tables_persist(false);
        self.persist_schema()?;
        let (eng, tables) = self.into_parts()?;
        let arc_eng = Engine::concurrentize_with_oplog(eng, oplog_capacity)
            .map_err(|e| SchemaError::Io(e.to_string()))?;
        Ok(Arc::new(Self {
            eng: arc_eng,
            tables,
            is_concurrent: true,
            exclusive_while_concurrent: 0,
        }))
    }

    /// #116: `finish_with_oplog` と同じ (互換のために残す)。 `queue_capacity` は 0.33 までの engine の write queue の cap
    /// (engine ごとに 2 本 eager に確保していた) で、 0.34 で queue を外したので使わない。
    #[cfg(not(target_arch = "wasm32"))]
    pub fn finish_with_oplog_with_queue(
        self,
        oplog_capacity: usize,
        _queue_capacity: usize,
    ) -> Result<Arc<Self>, SchemaError> {
        self.finish_with_oplog(oplog_capacity)
    }

    /// build phase 終了 + concurrent、 WAL なし (裏の thread は持たない)。
    /// crash consistency 不要 (cache / 揮発 store) なケース向け。
    #[cfg(not(target_arch = "wasm32"))]
    pub fn finish_concurrent(mut self) -> Result<Arc<Self>, SchemaError> {
        // 0.8.2: build phase で coalesce した schema sidecar を 1 度 persist。
        self.eng.set_defer_tables_persist(false);
        self.persist_schema()?;
        let (eng, tables) = self.into_parts()?;
        let arc_eng = Engine::concurrentize(eng);
        Ok(Arc::new(Self {
            eng: arc_eng,
            tables,
            is_concurrent: true,
            exclusive_while_concurrent: 0,
        }))
    }

    /// #116: `finish_concurrent` と同じ (互換のために残す)。 `queue_capacity` は 0.33 までの engine の write queue の cap で、
    /// 0.34 で queue を外したので使わない。
    #[cfg(not(target_arch = "wasm32"))]
    pub fn finish_concurrent_with_queue(self, _queue_capacity: usize) -> Result<Arc<Self>, SchemaError> {
        self.finish_concurrent()
    }

    /// `self.eng` から `Engine` を取り出す helper (Arc count = 1 が前提)。
    /// `ManuallyDrop` 経由でフィールドを steal、 Database の Drop は走らない。
    fn into_parts(self) -> Result<(Engine, Vec<Arc<TableInner>>), SchemaError> {
        use std::mem::ManuallyDrop;
        // #833: 裏の thread (consumer) を持つ engine は `Arc` から取り出せない (thread は `Arc` の中の住所を指している)。
        // `Arc::try_unwrap(Arc<Database>)` で戻した concurrent の `Database` に `finish_*` を呼ぶとここに来る
        if self.eng.has_background_threads() {
            return Err(SchemaError::Internal(
                "Database already runs with an oplog (finish_with_oplog / open_with_oplog) — finish_* is for the build phase".into()
            ));
        }
        let mut me = ManuallyDrop::new(self);
        // 1 度 flush して mmap を sync (concurrent 化前の最終状態を確定)
        if let Some(eng_mut) = Arc::get_mut(&mut me.eng) {
            eng_mut.flush().map_err(|e| SchemaError::Io(e.to_string()))?;
        } else {
            return Err(SchemaError::Internal(
                "Database already shared via Arc — call finish_* before Arc-clone".into()
            ));
        }
        // SAFETY: ManuallyDrop 化したので元のフィールドは drop されない。
        // 各フィールドは ptr::read で moveout、 me 自体は ManuallyDrop なので
        // 後で drop されず leak しない (フィールドは個別に管理)。
        let eng_arc = unsafe { std::ptr::read(&me.eng) };
        let tables = unsafe { std::ptr::read(&me.tables) };
        let eng = Arc::try_unwrap(eng_arc).map_err(|_| {
            SchemaError::Internal("unexpected Arc strong_count > 1 after get_mut succeeded".into())
        })?;
        Ok((eng, tables))
    }

    pub fn engine(&self) -> &Engine { &self.eng }

    /// まだどの table にも割り当てていない eid 空間。 追加の table を
    /// `with_capacity` で切り出す前にここを見る。
    ///
    /// `max_entities` は create 時に header へ焼かれるので、 超える `with_capacity`
    /// は `build()` が `Err` になる (黙って縮めない — 頼んだ枠と違う table が
    /// できる方が事故になる)。
    pub fn remaining_eid_capacity(&self) -> u32 { self.eng.remaining_eid_capacity() }

    /// table の eid 枠の使用状況 (未定義 table は `None`)。 数えるのは今ある枠だけで、 使い切ると
    /// 空き eid 空間 ([`Database::remaining_eid_capacity`]) から枠が足される。 満杯 (insert が失敗する) は
    /// `remaining_eid_capacity() == 0` かつ `free == 0`。 **満杯にする前に気付く**のがアプリ側の防御になる。
    pub fn table_eid_usage(&self, name: &str) -> Option<TableEidUsage> {
        self.eng.table_eid_usage(name)
    }

    /// `Arc<Engine>` を clone して返す。 engine 直接アクセス / 他 component との共有用。
    pub fn arc_engine(&self) -> Arc<Engine> { self.eng.clone() }

    /// 購読の束を作る。 束に [`LiveGroup::add`] した購読のうち、 前回から出入りのあったものの差分だけを
    /// [`LiveGroup::poll`] でまとめて受け取る (コストは購読の数でなく出入りの数に比例、 購読が数千本
    /// ある時向け)。 束に入れていない購読 (同じ `Database` を使う他の部品が持つもの) の差分は取り出さない。
    pub fn live_group(&self) -> LiveGroup {
        LiveGroup { inner: self.eng.live_group(), eng: self.eng.clone() }
    }

    /// 宣言された答え ([`Query::answer`] / [`Query::answer_counts`] / [`Query::answer_sums`]) を名前で取る (無ければ None)。
    /// 開き直した後も取れる (宣言は `{db}/tables` に保存され、 engine が開く時に購読を張り直す = アプリは条件を書き直さない)。
    /// 返すのは engine が持つ購読を指す handle で、 poll の状態は 1 つ (同じ名前で 2 回取って両方 poll すると、 差分は
    /// どちらか一方にだけ届く)。 最初の poll が種を作る (登録時点の全件 / 全 group が added)。
    pub fn answer(&self, name: &str) -> Option<Answer> {
        let handle = self.eng.answer(name)?;
        let spec = self.eng.answer_spec(name)?;
        Some(self.wrap_answer(handle, &spec))
    }

    /// 宣言された答えの名前 (宣言した順)。
    pub fn answers(&self) -> Vec<String> {
        self.eng.answer_declarations().into_iter().map(|(n, _)| n).collect()
    }

    /// 宣言された答えを外す (宣言は保存からも消える)。 外したら true、 無ければ false。 購読そのものは、 それを持つ handle が
    /// 全部落ちた時に外れる。
    pub fn drop_answer(&self, name: &str) -> bool {
        self.eng.drop_answer(name)
    }

    /// engine の handle を schema の購読に (group / 合計の列の型は table の定義から、 無ければ engine の紐の型から)。
    fn wrap_answer(&self, handle: AnswerHandle, spec: &AnswerSpec) -> Answer {
        let eng = self.eng.clone();
        match handle {
            AnswerHandle::Query(inner) => Answer::Query(LiveQuery { inner, eng }),
            AnswerHandle::Counts(inner) => {
                let (group, sum) = match spec {
                    AnswerSpec::Counts { group_himo, sum_himo, .. } => (*group_himo, *sum_himo),
                    _ => (0, None),
                };
                let ty = self.column_type_of(group).unwrap_or(ColumnType::Number);
                let sum_big = sum.and_then(|h| self.column_type_of(h)) == Some(ColumnType::BigInt);
                Answer::Counts(LiveCounts { inner, eng, ty, sum_big })
            }
        }
    }

    /// 紐の番号から列の型 (table の定義を先に、 無ければ engine の紐の型から)。
    fn column_type_of(&self, himo: u16) -> Option<ColumnType> {
        if let Some(c) = self.tables.iter().flat_map(|t| t.cols.iter()).find(|c| c.himo_id == himo) {
            return Some(c.ty);
        }
        Some(match self.eng.value_type_at(himo as usize)? {
            ValueType::Number => ColumnType::Number,
            ValueType::Number64 => ColumnType::BigInt,
            ValueType::Tag => ColumnType::Tag,
            ValueType::Leaf => ColumnType::Leaf,
            ValueType::Ref => ColumnType::Ref,
        })
    }

    /// build phase 用、 `Arc<Engine>` が他に共有されていない (count = 1) 時のみ
    /// `&mut Engine` を返す。 concurrent モード遷移後は常に None。
    pub fn engine_mut(&mut self) -> Option<&mut Engine> {
        if self.is_concurrent { return None; }
        Arc::get_mut(&mut self.eng)
    }

    /// 現在 concurrent モードか (consumer thread が走ってるか)。
    pub fn is_concurrent(&self) -> bool { self.is_concurrent }

    /// #1024 (試験用): concurrent の時に `&mut Engine` を取った回数。 普通の `open_with_oplog` (engine が表・紐・relation を全部
    /// 知っている) では 0。 足すのは、 `.schema` が engine の `tables` より先にある珍しい形の `load_schema` だけ。
    #[doc(hidden)]
    pub fn exclusive_engine_takes_while_concurrent(&self) -> u32 {
        self.exclusive_while_concurrent
    }

    /// 0.7.0 (Phase 3): sync 用 reserved table (`_sync_ops` / `_sync_peers`) を
    /// engine に追加する。 build phase で呼ぶこと (= Arc 単一所有のうち)、
    /// `finish_*` / `open_with_oplog` の後は呼べない (= `SchemaError::Internal`)。
    ///
    /// #1024: concurrent の DB は、 `Arc<Database>` を 1 つだけ持っていても断る ([`engine_mut`](Self::engine_mut) と同じ)。 背景の
    /// thread (consumer) は engine を生のポインタで指すので `Arc` の数に入らず、 前は `Arc::get_mut` が通って、 走っている consumer の
    /// 横で `&mut Engine` を取った (表の並びへの push などが consumer の読みと data race)。
    ///
    /// idempotent: 既に有効化済みなら何もしない。 sync が要らない単独 DB は
    /// 呼ばなくて OK (= reserved table が物理的に存在しない、 eid 空間も浪費しない)。
    /// 一度有効化すると無効化は不可。
    pub fn enable_sync(&mut self) -> Result<(), SchemaError> {
        let eng_mut = self.engine_mut().ok_or_else(|| {
            SchemaError::Internal(
                "Database is concurrent (finish_* / open_with_oplog) or shared via Arc — call enable_sync before finish_*".into()
            )
        })?;
        eng_mut.enable_sync_tables()
            .map_err(|e| SchemaError::Internal(format!("enable_sync_tables: {e}")))
    }

    /// 0.7.0: sync table が有効化済みか (`enable_sync` 後 / open 時に既存)。
    pub fn sync_enabled(&self) -> bool {
        self.eng.sync_tables_enabled()
    }

    /// 名前付きの位置を置く表 `_cursors` を作る ([`Engine::prepare_cursors`]、 build phase で 1 回。 何度呼んでもよい)。
    /// 「ここまで処理した」 位置 (changefeed の番号 / 宣言された答えの版) を、 処理の書き込みと同じ DB に置く
    /// ([`cursor_set`](Self::cursor_set))。 `finish_*` / `open_with_oplog` の後は呼べない (`SchemaError::Internal`。 #1024: `Arc<Database>`
    /// を 1 つだけ持っていても、 concurrent の DB は断る。 [`enable_sync`](Self::enable_sync) の doc)。
    pub fn prepare_cursors(&mut self) -> Result<(), SchemaError> {
        let eng_mut = self.engine_mut().ok_or_else(|| {
            SchemaError::Internal(
                "Database is concurrent (finish_* / open_with_oplog) or shared via Arc — call prepare_cursors before finish_*".into()
            )
        })?;
        eng_mut.prepare_cursors().map_err(|e| SchemaError::Internal(format!("prepare_cursors: {e}")))
    }

    /// `_cursors` が在るか ([`prepare_cursors`](Self::prepare_cursors) 済み / 開いた DB に在る)。
    pub fn cursors_ready(&self) -> bool {
        self.eng.cursors_ready()
    }

    /// 名前 `name` の位置 ([`Engine::cursor_get`]。 無ければ None)。
    pub fn cursor_get(&self, name: &str) -> Option<Cursor> {
        self.eng.cursor_get(name)
    }

    /// 名前 `name` の位置を置く ([`Engine::cursor_set`]: 無ければ行を作り、 在れば書き換える。 普通の書き込みと同じく WAL に載り、
    /// 落ちた後は再生され、 peer には配らない)。 **処理の書き込みの後に置く**こと (WAL は書いた順 = 再生された DB に位置だけが
    /// 在って処理の書き込みが無いことは無い。 逆は在りうる = もう一度処理する)。 `_cursors` が無い / 名前や値が不正なら
    /// `BadValue`、 列の書き込みの拒否 (空き不足など) は `Io`。
    pub fn cursor_set(&self, name: &str, cursor: Cursor) -> Result<(), SchemaError> {
        self.eng.cursor_set(name, cursor).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidInput => SchemaError::BadValue(e.to_string()),
            _ => SchemaError::Io(e.to_string()),
        })
    }

    /// 新規 table 定義 builder。
    pub fn table<'a>(&'a mut self, name: &str) -> TableBuilder<'a> {
        TableBuilder {
            db: self,
            name: name.to_string(),
            cols: Vec::new(),
            pk: None,
            relations: Vec::new(),
            capacity: None,
            local_only: false,
            orders: Vec::new(),
            marks: Vec::new(),
            history: Vec::new(),
        }
    }

    /// 既存 table の handle を取得。 未定義なら None。
    pub fn get_table<'a>(&'a self, name: &str) -> Option<Table<'a>> {
        self.tables.iter()
            .find(|t| t.name.eq_ignore_ascii_case(name))
            .map(|t| Table { db: self, inner: t })
    }

    /// 既存 table に column を追加。 同名 column が既にあれば idempotent に成功で
    /// 返る。 himo を新規 define して schema sidecar を書き戻すので、 以降の再 open
    /// で復元される。
    ///
    /// 0.9.0 (#73): himo 定義を `Engine::ensure_himo_dynamic_in` (`&self`,
    /// idempotent) に置き換えたので、 standalone (`Database::open`) だけでなく
    /// concurrent (`open_with_oplog` / `finish_*` 後) の Database でも呼べる。
    /// concurrent 側は `Arc<Database>` の単一所有時に `Arc::get_mut` 経由で
    /// `&mut Database` を取って呼ぶ (= open 直後の migration window)。 #1024: この時 engine は
    /// `&self` でしか触らない (`&mut Engine` を取らない、 `flush` もしない。 書き出しは consumer)。
    /// 新しい表 (`db.table(..).build()`) と Ref 列の追加は concurrent では断る (build phase で)。
    pub fn add_column(
        &mut self,
        table_name: &str,
        col_name: &str,
        ty: ColumnType,
    ) -> Result<(), SchemaError> {
        self.add_column_to_table(table_name, col_name, ty, 0, None)?;
        self.persist_schema()?;
        Ok(())
    }

    /// #73: 既存 table への trailing column 追加の共通本体。 `add_column` と
    /// `TableBuilder::build` の auto-migrate の両方から呼ぶ。
    ///
    /// himo 定義は `Engine::ensure_himo_dynamic_in` (`&self`, `himo_def_lock` で
    /// 直列化 + idempotent) 経由なので standalone / concurrent 両モードで動く。
    /// Ref column (relation 付き) だけは `define_ref_in` が `&mut Engine` を
    /// 要求するため build phase (Arc 単一所有) 限定。 #1024: concurrent の DB は
    /// `Arc<Database>` を 1 つだけ持っていても断る (`engine_mut` と同じ)。
    ///
    /// schema sidecar の persist は **しない** — caller が末尾で 1 回
    /// `persist_schema` を呼ぶこと (N 列追加 = 1 fsync に coalesce)。
    fn add_column_to_table(
        &mut self,
        table_name: &str,
        col_name: &str,
        ty: ColumnType,
        cardinality: u32,
        ref_to: Option<&str>,
    ) -> Result<(), SchemaError> {
        if self.eng.is_readonly() {
            return Err(SchemaError::Internal(
                "cannot add column on read-only Database (open_readonly)".into()
            ));
        }
        let table_inner = self.find_table_inner(table_name)
            .ok_or_else(|| SchemaError::UnknownTable(table_name.to_string()))?;
        if table_inner.col(col_name).is_some() {
            return Ok(()); // idempotent: 同名 column 既存
        }
        validate_column_name(col_name)?;

        let hid: u16 = match ref_to {
            Some(to_table) => {
                // relation 先 table の存在チェック (self-ref は to_table == 自分で許可)
                if to_table != table_inner.name && self.find_table_inner(to_table).is_none() {
                    return Err(SchemaError::UnknownTable(to_table.to_string()));
                }
                let to_table = to_table.to_string();
                let table_name_owned = table_inner.name.clone();
                // #1024: concurrent の DB は断る (`fk_refs` への push と `tables` の書き出しが、 走っている consumer のなめと重なる)
                let eng_mut = self.engine_mut().ok_or_else(ref_column_needs_exclusive_engine)?;
                let hid = eng_mut.define_ref_in(&table_name_owned, col_name, &to_table)
                    .map_err(|e| SchemaError::Internal(format!(
                        "define_ref_in({table_name_owned}.{col_name} -> {to_table}) failed: {e}"
                    )))?;
                hid as u16
            }
            None => self.eng
                .ensure_himo_dynamic_in(&table_inner.name, col_name, ty.value_type(), cardinality)
                .map_err(|e| SchemaError::Internal(format!(
                    "ensure_himo_dynamic_in({}.{col_name}) failed: {e}", table_inner.name
                )))?,
        };

        let mut new_cols = table_inner.cols.clone();
        new_cols.push(ColumnInner {
            name: col_name.to_string(),
            ty,
            himo_name: format!("{}.{}", table_inner.name, col_name),
            himo_id: hid,
        });
        let mut new_relations = table_inner.relations.clone();
        if let Some(to_table) = ref_to {
            new_relations.push(RelationInner {
                from_col: col_name.to_string(),
                to_table: to_table.to_string(),
            });
        }
        let new_inner = rebuild_table_inner(&table_inner, new_cols, table_inner.pk, new_relations);
        let pos = self.tables.iter().position(|t| t.name.eq_ignore_ascii_case(table_name))
            .expect("table_inner found above");
        self.tables[pos] = new_inner;
        Ok(())
    }

    /// #73 (G1): 既存 table への再宣言の diff 検査 + trailing auto-migrate。
    ///
    /// - on-disk cols が declared の **prefix** (名前 + 型が順序込み一致) なら、
    ///   残りの trailing 新列を `add_column` 機構で自動追加する
    /// - 完全一致 (trailing なし) なら何もせず既存 handle を返す (従来の idempotent)
    /// - それ以外 (on-disk 列の欠落 / 型不一致 / 並べ替え / PK・relation 不一致)
    ///   は `SchemaError::SchemaConflict` で loud に落とす — 従来はここで宣言を
    ///   黙って捨てていて、 後続の `set("newcol", ...)` が UnknownColumn になるか
    ///   error swallow で silent data loss になっていた
    fn migrate_existing_table(
        &mut self,
        existing: Arc<TableInner>,
        col_specs: &[(String, ColumnType, u32)],
        pk: Option<&str>,
        relations: &[(String, String)],
    ) -> Result<Arc<TableInner>, SchemaError> {
        let tname = existing.name.clone();

        // 1. on-disk cols は declared の prefix でなければならない
        if col_specs.len() < existing.cols.len() {
            let declared: Vec<&str> = col_specs.iter().map(|(n, _, _)| n.as_str()).collect();
            let missing: Vec<&str> = existing.cols.iter()
                .filter(|ec| !declared.iter().any(|d| d.eq_ignore_ascii_case(&ec.name)))
                .map(|ec| ec.name.as_str())
                .collect();
            return Err(SchemaError::SchemaConflict(format!(
                "table {tname}: declaration is missing on-disk column(s) {missing:?} \
                 (declared: {declared:?}) — re-declare all existing columns in order, \
                 new columns must be trailing"
            )));
        }
        for (i, ec) in existing.cols.iter().enumerate() {
            let (dn, dt, _) = &col_specs[i];
            if !dn.eq_ignore_ascii_case(&ec.name) {
                let reordered = col_specs.iter().any(|(n, _, _)| n.eq_ignore_ascii_case(&ec.name));
                return Err(SchemaError::SchemaConflict(if reordered {
                    format!(
                        "table {tname}: declared columns are reordered — on-disk column #{i} \
                         is {:?} but declaration has {dn:?} there (existing columns must keep \
                         their on-disk order, new columns must be trailing)",
                        ec.name
                    )
                } else {
                    format!(
                        "table {tname}: declaration is missing on-disk column {:?} \
                         (declaration has {dn:?} at position {i}) — re-declare all existing \
                         columns in order",
                        ec.name
                    )
                }));
            }
            if *dt != ec.ty {
                return Err(SchemaError::SchemaConflict(format!(
                    "table {tname} column {dn:?}: declared as {dt:?} but on-disk type is {:?}",
                    ec.ty
                )));
            }
        }

        // 2. PK: 双方 Some で不一致は conflict。 declared None は既存維持。
        //    既存 None + declared Some は採用 (= synthesize 復元 DB の PK 補完)。
        let existing_pk = existing.pk.map(|i| existing.cols[i].name.clone());
        if let (Some(p), Some(ep)) = (pk, existing_pk.as_deref()) {
            if !p.eq_ignore_ascii_case(ep) {
                return Err(SchemaError::SchemaConflict(format!(
                    "table {tname}: declared primary key {p:?} but on-disk primary key is {ep:?}"
                )));
            }
        }

        // 3. 既存 (prefix) 列に対する relation 宣言は on-disk relation と一致必須
        for (from, to) in relations {
            if existing.col(from).is_none() { continue; } // trailing 新列は後段で追加
            match existing.relations.iter().find(|r| r.from_col.eq_ignore_ascii_case(from)) {
                Some(r) if r.to_table.eq_ignore_ascii_case(to) => {}
                Some(r) => return Err(SchemaError::SchemaConflict(format!(
                    "table {tname}: column {from:?} declared as ref to {to:?} but on-disk \
                     ref targets {:?}", r.to_table
                ))),
                None => return Err(SchemaError::SchemaConflict(format!(
                    "table {tname}: column {from:?} declared as ref to {to:?} but on-disk \
                     column has no relation"
                ))),
            }
        }

        // 4. trailing 新列を auto-migrate (#73 の本命)。 himo は
        //    ensure_himo_dynamic_in (&self) 経由なので concurrent でも通る。
        //    #1044: 1 列も足す前に、 断る列が無いか全部確かめる (`add_column_to_table` が断る形: 列の名前の形・Ref 列の先の表が無い・
        //    `&mut Engine` を取れない DB (concurrent / 共有) で Ref 列を足す)。 前は 1 列ずつ足して途中の列で断ったので、 前の列だけが
        //    紐と memory の表にできて `.schema` には書かれず (書くのは全部通った時、 concurrent の DB は Drop でも書かない)、 開き直すと
        //    その列が表に無かった。 read-only の DB は最初の列で断る (何も足さない) ので確かめない
        let new_cols = &col_specs[existing.cols.len()..];
        let ref_target_of = |cn: &str| relations.iter()
            .find(|(c, _)| c.eq_ignore_ascii_case(cn))
            .map(|(_, t)| t.as_str());
        if !self.eng.is_readonly() {
            for (cn, _, _) in new_cols {
                validate_column_name(cn)?;
                if let Some(to) = ref_target_of(cn)
                    && to != tname
                    && self.find_table_inner(to).is_none()
                {
                    return Err(SchemaError::UnknownTable(to.to_string()));
                }
            }
            if new_cols.iter().any(|(cn, _, _)| ref_target_of(cn).is_some()) && self.engine_mut().is_none() {
                return Err(ref_column_needs_exclusive_engine());
            }
            // 紐の上限 (engine の `define_himo_slot_locked` の 「too many himos」) も数えられるので先に見る。 先に確かめられない断り
            // (紐名の辞書を伸ばせない・segment を作れない I/O・`define_ref_in` の Err・並んで紐を足す別の書き手) は残る
            let fresh = new_cols
                .iter()
                .filter(|(cn, _, _)| self.eng.himo_id(&format!("{tname}.{cn}")).is_none())
                .count();
            let room = self.eng.himo_room();
            if fresh > room {
                return Err(SchemaError::Internal(format!(
                    "table {tname}: the redeclaration adds {fresh} columns but only {room} more himos fit \
                     (max_himos) — nothing was added. create the DB with a larger GrowableOptions {{ max_himos, .. }}"
                )));
            }
        }
        let mut changed = false;
        for (cn, ct, card) in new_cols {
            self.add_column_to_table(&tname, cn, *ct, *card, ref_target_of(cn))?;
            changed = true;
        }

        // 5. PK 補完 (既存 None → declared Some)。 trailing 新列を PK にも出来る。
        if existing_pk.is_none() {
            if let Some(p) = pk {
                let cur = self.find_table_inner(&tname).expect("table present");
                let idx = cur.cols.iter().position(|c| c.name.eq_ignore_ascii_case(p))
                    .ok_or_else(|| SchemaError::UnknownColumn(p.to_string()))?;
                if cur.pk != Some(idx) {
                    let updated = rebuild_table_inner(
                        &cur, cur.cols.clone(), Some(idx), cur.relations.clone(),
                    );
                    let pos = self.tables.iter()
                        .position(|t| t.name.eq_ignore_ascii_case(&tname))
                        .expect("table present");
                    self.tables[pos] = updated;
                    changed = true;
                }
            }
        }

        if changed {
            self.persist_schema()?;
        }
        Ok(self.find_table_inner(&tname).expect("table present after migration"))
    }

    /// 全 table を列挙。
    pub fn list_tables(&self) -> Vec<TableInfo> {
        self.tables.iter().map(|t| TableInfo {
            name: t.name.clone(),
            columns: t.cols.iter().map(|c| ColumnInfo {
                name: c.name.clone(),
                ty: c.ty,
                is_pk: t.pk.map(|i| t.cols[i].name == c.name).unwrap_or(false),
                ref_to: t.relations.iter().find(|r| r.from_col == c.name).map(|r| r.to_table.clone()),
            }).collect(),
        }).collect()
    }

    // ───── Scope ─────
    //
    // table 名前空間の prefix レンズ。 physical layout (table cluster vs DB ファイル)
    // を隠して、 deployment が centralized (pattern A) でも distributed
    // (pattern B / C) でも同一 app code で書けるようにする抽象。 multi-tenant は
    // この機構のユースケースの 1 つ (詳細は issue #12、 rename 経緯は issue #24)。

    /// 名前付き scope の read レンズを取り出す。 prefix は `{name}.` (例: `alice`)。
    /// scope 内で `get_table("users")` は実 table `alice.users` に解決される。
    pub fn scope<'a>(&'a self, name: &str) -> Scope<'a> {
        Scope { db: self, prefix: Some(name.to_string()) }
    }

    /// 名前付き scope の build レンズを取り出す。 `table(...)` で建てる table は
    /// 自動で `{name}.` prefix が付与される。
    pub fn scope_mut<'a>(&'a mut self, name: &str) -> ScopeMut<'a> {
        ScopeMut { db: self, prefix: Some(name.to_string()) }
    }

    /// 絞りなしで全体を同じレンズ型に (= prefix 無し)。 pattern B の
    /// `Database::open` 直後に scope 型で扱いたい時に使う、 全 table が見える。
    pub fn as_scope<'a>(&'a self) -> Scope<'a> {
        Scope { db: self, prefix: None }
    }

    /// 絞りなしの build レンズ。 prefix 無しで table を建てる、 pattern B の builder。
    pub fn as_scope_mut<'a>(&'a mut self) -> ScopeMut<'a> {
        ScopeMut { db: self, prefix: None }
    }

    fn find_table_inner(&self, name: &str) -> Option<Arc<TableInner>> {
        self.tables.iter()
            .find(|t| t.name.eq_ignore_ascii_case(name))
            .cloned()
    }

    // ────── schema 永続化 (0.8.7: `.schema` sidecar file) ──────

    /// schema 情報 (= table 名 + column 型 + PK + relations) を `{path}.schema`
    /// sidecar に atomic write。 旧 blob entity 経路は撤去済 (= anonymous closed
    /// panic 問題の根治、 issue note "schema_meta_entity は 0.7.0 の名残")。
    fn persist_schema(&mut self) -> Result<(), SchemaError> {
        let path = self.eng.db_path().to_string();
        if !path.is_empty() {
            persist_schema_to_sidecar(&path, &self.tables)
                .map_err(|e| SchemaError::Io(e.to_string()))?;
        }
        // engine 本体 (= body + `.tables` sidecar) も flush。
        // flush は build phase (Arc 単一所有) でのみ可能。 concurrent 後は
        // consumer thread が背景 fsync するので skip。
        // #1024: concurrent は `Arc<Database>` を 1 つだけ持っていても skip する (前は `Arc::get_mut` が通り、 `add_column` のたびに
        // 走っている consumer の横で `Engine::flush(&mut)` を呼んだ)。 足した紐の定義は `ensure_himo_dynamic_in` が置いてあり、
        // 書き出しは consumer の周期 (100 ms) と閉じる時が済ませる
        if let Some(eng_mut) = self.engine_mut() {
            eng_mut.flush().map_err(|e| SchemaError::Io(e.to_string()))?;
        }
        Ok(())
    }

    fn load_schema(&mut self) -> Result<(), SchemaError> {
        let path = self.eng.db_path().to_string();
        // 0.8.15 (issue #52): open 前に `.schema.tmp` 残骸を掃除 (= self-heal)。
        if !path.is_empty() {
            cleanup_schema_tmp(&path);
        }
        // 1. `.schema` sidecar (= 0.8.7 以降の正規 path) を試す
        // 0.8.15 (issue #52): parse 失敗は **fail-readable** で扱う。 InvalidData
        // (= UTF-8 / format 破損) は warn + `.schema.corrupt-<ts>` rename で退避し、
        // 下流の legacy blob / engine からの synthesize fallback に流す。 disk full
        // → recovery 後に store 全体が unreadable になる失敗モードを避ける。
        let mut parsed_opt: Option<Vec<RawTableDef>> = if !path.is_empty() {
            match load_schema_from_sidecar(&path) {
                Ok(opt) => opt,
                Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                    rename_corrupt_schema_sidecar(&path, &e);
                    None
                }
                Err(e) => return Err(SchemaError::Io(e.to_string())),
            }
        } else {
            None
        };
        // 2. fallback: 旧 blob entity (= 0.6.x ~ 0.8.6 で書かれた DB)
        if parsed_opt.is_none() {
            parsed_opt = self.load_schema_from_legacy_blob()?;
        }
        // 3. fallback: engine `.tables` + value_types (= engine 直で構築した大きな DB 等)
        if parsed_opt.is_none() {
            parsed_opt = self.synthesize_schema_from_engine()?;
        }
        let parsed = parsed_opt.unwrap_or_default();

        // 0.7.0: 各 table を engine table API で再 define。 既存 `.tables` sidecar
        // に存在すれば idempotent (= define_table が "already exists" を返す)、
        // legacy DB (0.5.0/0.6.0 で書いたやつ、 sidecar 空 / anonymous-only) では
        // 新規 define されて anonymous が close される。 既存 anonymous 配下の
        // legacy row は eid 不変で読める。
        // 0.7.0: readonly mode では engine 側の write API は panic するので、
        // load_schema は himo_id resolve だけして table register は skip。
        let is_readonly = self.eng.is_readonly();
        // #1024: concurrent の DB (`open_with_oplog`、 consumer は engine を起こした時から走っている) は、 engine の知らない表 /
        // relation を足す時だけ `&mut Engine` を取る。 普通の開き方 (engine が全部知っている) では取らない。 前は表と relation ごとに
        // `Arc::get_mut` を通し、 書く物が無くても consumer の生のポインタと `&mut Engine` が重なった (形式上の UB)。 紐は `&self` の
        // `ensure_himo_dynamic_in` で足りる (`define_himo_in` はそれに渡すだけ)。 足す物がある形 (`.schema` が engine の `tables` より
        // 先にある: `persist_schema` の途中で落ちた / 旧 DB) は今も `&mut` を取り、 consumer の周期と重なりうる (PR #1027 の残り)
        let concurrent = self.is_concurrent;

        for raw in parsed {
            // table 自体を engine に再 register (idempotent、 readonly は skip)
            let known_table = concurrent && self.eng.list_tables().iter().any(|(_, n, _, _)| *n == raw.name);
            if !is_readonly && !known_table && let Some(eng_mut) = Arc::get_mut(&mut self.eng) {
                if concurrent {
                    self.exclusive_while_concurrent += 1;
                }
                let remaining = eng_mut.remaining_eid_space();
                let size_hint = (remaining / 4).clamp(16, 1_000_000);
                // request19: `_` 始まり (= local-only / reserved) は
                // `define_reserved_table` へ振る。 `define_table` は reserved
                // namespace を弾くので、 ここを分けないと reopen 時に
                // schema blob の再 register で失敗する。
                let redefine = if enchudb_engine::engine::is_reserved_table_name(&raw.name) {
                    eng_mut.define_reserved_table(&raw.name, size_hint)
                } else {
                    eng_mut.define_table(&raw.name, size_hint)
                };
                match redefine {
                    Ok(_) => {} // 新規 register (legacy DB か新規 DB の初回 load)
                    Err(e) if e.contains("already exists") => {} // 既に sidecar から復元済み
                    Err(e) => {
                        return Err(SchemaError::Internal(format!(
                            "define_table({}) failed during load_schema: {}", raw.name, e
                        )));
                    }
                }
            }

            let mut cols = Vec::with_capacity(raw.cols.len());
            for (col_name, ty) in &raw.cols {
                let himo_name = format!("{}.{}", raw.name, col_name);
                // himo を table-attached で再 define (idempotent、 readonly は skip)。
                // relation あり col は後段で fk_refs を再 register。
                // #1024: `&self` 版で足りる (`define_himo_in` はこれに渡すだけ)。 concurrent の DB でも `&mut` を取らない
                if !is_readonly {
                    let _ = self.eng.ensure_himo_dynamic_in(&raw.name, col_name, ty.value_type(), 0);
                }
                let hid = self.eng.himo_id(&himo_name)
                    .ok_or_else(|| SchemaError::Internal(format!("himo {himo_name} after define / open")))?;
                cols.push(ColumnInner {
                    name: col_name.clone(),
                    ty: *ty,
                    himo_name,
                    himo_id: hid as u16,
                });
            }

            // ref relation を engine 側に再 register (readonly は skip)
            if !is_readonly {
                // #1024: concurrent の DB は、 engine が既に持つ relation には `&mut` を取らない
                let known_refs = if concurrent { self.eng.fk_refs_for_table_named(&raw.name) } else { Vec::new() };
                for (from_col, to_table) in &raw.relations {
                    if known_refs.iter().any(|(c, t)| c == from_col && t == to_table) {
                        continue;
                    }
                    if let Some(eng_mut) = Arc::get_mut(&mut self.eng) {
                        if concurrent {
                            self.exclusive_while_concurrent += 1;
                        }
                        // define_ref_in は idempotent
                        let _ = eng_mut.define_ref_in(&raw.name, from_col, to_table);
                    }
                }
            }

            let pk = raw.pk.and_then(|n| cols.iter().position(|c| c.name == n));
            let table_vid = self.intern_table_name(&raw.name);
            let relations = raw.relations.into_iter().map(|(from_col, to_table)| {
                RelationInner { from_col, to_table }
            }).collect();
            self.tables.push(Arc::new(TableInner {
                name: raw.name,
                table_vid,
                cols,
                pk,
                relations,
                name_locks: NameLocks::new(),
            }));
        }
        Ok(())
    }

    /// 0.7.0: 旧実装は dummy entity 作成 → tie_text → delete の roundtrip で
    /// vocab に inject していたが、 `define_table` 後は anonymous closed で
    /// `entity()` が panic するので使えない。 engine の直接 vocab API に置換。
    fn intern_table_name(&self, name: &str) -> u32 {
        self.eng.vocab_intern_text(name)
    }

    /// 0.8.7: legacy blob entity 経路 (= 0.6.x ~ 0.8.6 で書かれた DB の互換読み)。
    /// 旧 marker himo (`__enchu_schema_meta__` / `__enchu_schema_v1__`) を engine から
    /// 探して blob を読む。 見つかれば parsed schema を返す、 marker / blob いずれか
    /// 欠落していれば None。 新規 DB の初回 open は marker himo 自体が無いので即 None。
    /// 0.8.7 以降の DB は `.schema` sidecar に移行済なので本 path は使わない。
    fn load_schema_from_legacy_blob(&self) -> Result<Option<Vec<RawTableDef>>, SchemaError> {
        // 旧 marker himo は engine の himo register に居ないと vocab_id も解決できない。
        if self.eng.himo_id(LEGACY_SCHEMA_META_HIMO).is_none() {
            return Ok(None);
        }
        let Some(vid) = self.eng.vocab_id(LEGACY_SCHEMA_MARKER) else { return Ok(None); };
        self.eng.rebuild();
        let eids = self.eng.pull_raw(LEGACY_SCHEMA_META_HIMO, vid);
        let Some(&eid) = eids.first() else { return Ok(None); };
        // #119: blob 読みも owned + verify 版へ (cross-process writer と併走する open がある)。
        let Some(blob) = self.eng.get_content_owned(eid, LEGACY_SCHEMA_BLOB_HIMO) else { return Ok(None); };
        let s = std::str::from_utf8(&blob)
            .map_err(|_| SchemaError::Parse("legacy schema blob not utf8".into()))?;
        let parsed = deserialize_schema(s)?;
        Ok(Some(parsed))
    }

    /// 0.8.7: engine `.tables` sidecar + value_types から synthetic な RawTableDef を
    /// 組み立てる fallback。 schema sidecar も legacy blob も無い engine 直構築 DB
    /// (= 4.5M 行の消費側の pitch DB 等) を query 可能にするための path。
    ///
    /// 復元できる情報: table 名、 column 名 (= himo full name の `.` 後)、 column type
    /// (= engine の value_type)、 relations (= engine の fk_refs)。
    /// 復元できない: PK (= sidecar に持たないので None 扱い)。 upsert したい場合は
    /// 0.9 で sidecar 拡張 or schema rebuild が要る。
    fn synthesize_schema_from_engine(&self) -> Result<Option<Vec<RawTableDef>>, SchemaError> {
        let tables_info = self.eng.list_user_tables();
        if tables_info.is_empty() {
            return Ok(None);
        }
        let himo_count = self.eng.himo_count();
        let mut out: Vec<RawTableDef> = Vec::with_capacity(tables_info.len());
        for (_tid, name, _lo, _hi) in tables_info {
            let prefix = format!("{}.", name);
            // engine 側の全 himo を walk して、 prefix が一致するものを column として拾う
            let mut cols: Vec<(String, ColumnType)> = Vec::new();
            for hid_idx in 0..himo_count {
                let Some(himo_name) = self.eng.himo_name_at(hid_idx) else { continue; };
                let Some(col_name) = himo_name.strip_prefix(&prefix) else { continue; };
                let Some(htype) = self.eng.value_type_at(hid_idx) else { continue; };
                let ty = match htype {
                    ValueType::Number => ColumnType::Number,
                    ValueType::Tag => ColumnType::Tag,
                    ValueType::Leaf => ColumnType::Leaf,
                    ValueType::Ref => ColumnType::Ref,
                    ValueType::Number64 => ColumnType::BigInt,
                };
                cols.push((col_name.to_string(), ty));
            }
            // relations は engine の fk_refs (= (child_himo_id, parent_table_id)) から復元
            let relations = self.eng.fk_refs_for_table_named(&name);
            out.push(RawTableDef {
                name,
                cols,
                pk: None,
                relations,
            });
        }
        Ok(Some(out))
    }
}

/// 0.8.7: schema sidecar の path を返す (v10: `{db}/schema`)。
#[cfg(not(target_arch = "wasm32"))]
fn schema_sidecar_path_for(db_path: &str) -> std::path::PathBuf {
    enchudb_engine::db_files::path_for(db_path, enchudb_engine::db_files::SCHEMA)
}

/// 既にある表に Ref 列を足すのに `&mut Engine` が要る時の断り (#1024: concurrent / 共有の DB)。
fn ref_column_needs_exclusive_engine() -> SchemaError {
    SchemaError::Internal(
        "Ref column addition requires exclusive Engine access — \
         add ref columns on a standalone Database (build phase), \
         not on a shared / concurrent one".into()
    )
}

/// 0.8.7: tables の serialize_schema 出力を `.schema` sidecar に atomic write。
/// tmp file → fsync → rename で crash-safe。
///
/// #261: 実体は engine 側の [`enchudb_engine::db_files::write_atomic_if_changed`] に
/// 寄せた (同じ手順を 2 crate で書いていたのを 1 本に)。 内容が現行 `.schema` と同じ
/// なら書かないので、 schema をいじらずに開いて閉じただけの rw session は fsync を
/// 払わない。 戻り値は 「実際に書いたか」。
#[cfg(not(target_arch = "wasm32"))]
fn persist_schema_to_sidecar(
    db_path: &str,
    tables: &[Arc<TableInner>],
) -> std::io::Result<bool> {
    let sidecar = schema_sidecar_path_for(db_path);
    let bytes = serialize_schema(tables);
    enchudb_engine::db_files::write_atomic_if_changed(&sidecar, bytes.as_bytes())
}

/// 0.8.7: `.schema` sidecar を読む。 不在は Ok(None)、 parse 失敗は Err。
#[cfg(not(target_arch = "wasm32"))]
fn load_schema_from_sidecar(db_path: &str) -> std::io::Result<Option<Vec<RawTableDef>>> {
    let sidecar = schema_sidecar_path_for(db_path);
    match std::fs::read(&sidecar) {
        Ok(bytes) => {
            let s = std::str::from_utf8(&bytes)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            let parsed = deserialize_schema(s).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("schema sidecar parse: {:?}", e),
                )
            })?;
            Ok(Some(parsed))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// 0.8.15 (issue #52): persist 失敗で残った `.schema.tmp` を open 時に明示削除。
#[cfg(not(target_arch = "wasm32"))]
fn cleanup_schema_tmp(db_path: &str) {
    let sidecar = schema_sidecar_path_for(db_path);
    // persist_schema_to_sidecar が使う tmp 名と合わせる (= `schema.tmp`)。
    let tmp = enchudb_engine::db_files::tmp_path_for(&sidecar);
    if tmp.exists() {
        if let Err(e) = std::fs::remove_file(&tmp) {
            eprintln!(
                "warning: failed to remove stale schema tmp {}: {}",
                tmp.display(),
                e
            );
        }
    }
}

/// 0.8.15 (issue #52): 破損した `.schema` sidecar を `.schema.corrupt-<unix_ts>` に
/// rename して退避し、 下流の synthesize fallback に流す。
#[cfg(not(target_arch = "wasm32"))]
fn rename_corrupt_schema_sidecar(db_path: &str, err: &std::io::Error) {
    use std::time::{SystemTime, UNIX_EPOCH};
    let sidecar = schema_sidecar_path_for(db_path);
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let backup = enchudb_engine::db_files::corrupt_backup_path_for(&sidecar, ts);
    eprintln!(
        "warning: schema sidecar parse failed ({}): renaming to {} and falling back to engine synthesize",
        err,
        backup.display()
    );
    if let Err(e) = std::fs::rename(&sidecar, &backup) {
        eprintln!(
            "warning: failed to rename corrupt schema sidecar {} -> {}: {}",
            sidecar.display(),
            backup.display(),
            e
        );
    }
}

// ─────────────────────────── Scope / ScopeMut ───────────────────────────

/// 読み取り専用の scope (= table 名前空間の prefix レンズ)。
/// `Database::scope(name)` で取り出す、 あるいは pattern B (per-DB-file) 用に
/// `Database::as_scope()` で絞りなしのレンズを取り出す。 内部表現は薄い
/// ref + prefix のみ、 storage layout は変えない。 multi-tenant はこの機構の
/// ユースケースの 1 つ (詳細は issue #12、 rename 経緯は issue #24)。
pub struct Scope<'a> {
    db: &'a Database,
    prefix: Option<String>,
}

/// build phase 用 scope。 `table(...)` で建てる table 名に prefix が
/// 自動付与される。 絞りなしの build レンズは `Database::as_scope_mut()` から。
pub struct ScopeMut<'a> {
    db: &'a mut Database,
    prefix: Option<String>,
}

fn resolve_prefixed(prefix: Option<&str>, name: &str) -> String {
    match prefix {
        Some(p) => format!("{}.{}", p, name),
        None => name.to_string(),
    }
}

fn filter_tables_by_prefix(all: Vec<TableInfo>, prefix: Option<&str>) -> Vec<TableInfo> {
    match prefix {
        None => all,
        Some(p) => {
            let needle = format!("{}.", p);
            all.into_iter()
                .filter_map(|mut t| {
                    let new_name = t.name.strip_prefix(&needle).map(|s| s.to_string())?;
                    t.name = new_name;
                    Some(t)
                })
                .collect()
        }
    }
}

impl<'a> Scope<'a> {
    /// この scope の prefix。 絞りなし (`as_scope`) なら None。
    pub fn prefix(&self) -> Option<&str> {
        self.prefix.as_deref()
    }

    /// 既存 table を引く。 prefix 自動付与。
    pub fn get_table(&self, name: &str) -> Option<Table<'a>> {
        self.db.get_table(&resolve_prefixed(self.prefix.as_deref(), name))
    }

    /// この scope から見える table の一覧。 名前付き scope なら `{prefix}.` で
    /// 始まる table のみ、 prefix は剥がして「scope 内の short name」 で返す。
    /// 絞りなし scope は全 table をそのまま返す。
    pub fn list_tables(&self) -> Vec<TableInfo> {
        filter_tables_by_prefix(self.db.list_tables(), self.prefix.as_deref())
    }
}

impl<'a> ScopeMut<'a> {
    /// この scope の prefix。
    pub fn prefix(&self) -> Option<&str> {
        self.prefix.as_deref()
    }

    /// 新規 table を定義。 prefix が自動付与される (絞りなし scope なら付与なし)。
    pub fn table<'b>(&'b mut self, name: &str) -> TableBuilder<'b> {
        let full = resolve_prefixed(self.prefix.as_deref(), name);
        self.db.table(&full)
    }

    /// 既存 table を引く (read 系)。 prefix 自動付与。
    pub fn get_table<'b>(&'b self, name: &str) -> Option<Table<'b>> {
        self.db.get_table(&resolve_prefixed(self.prefix.as_deref(), name))
    }

    /// この scope の table 一覧。
    pub fn list_tables(&self) -> Vec<TableInfo> {
        filter_tables_by_prefix(self.db.list_tables(), self.prefix.as_deref())
    }
}

#[derive(Debug, Clone)]
pub struct TableInfo {
    pub name: String,
    pub columns: Vec<ColumnInfo>,
}

#[derive(Debug, Clone)]
pub struct ColumnInfo {
    pub name: String,
    pub ty: ColumnType,
    pub is_pk: bool,
    /// `ColumnType::Ref` で `ref_to(col, table)` で declare された場合のみ Some。
    pub ref_to: Option<String>,
}

// ─────────────────────────── TableBuilder ───────────────────────────

pub struct TableBuilder<'a> {
    db: &'a mut Database,
    name: String,
    cols: Vec<(String, ColumnType, u32)>, // (name, type, cardinality hint; 0 = none)
    pk: Option<String>,
    relations: Vec<(String, String)>, // (from_col, to_table)
    capacity: Option<u32>,
    local_only: bool,
    /// 並びの索引の宣言 (via 列, key 列, 目盛り)。 build でまとめて検査する。
    orders: Vec<(String, String, Vec<i64>)>,
    /// 位置の印の宣言 (列)。 build でまとめて検査する。
    marks: Vec<String>,
    /// 履歴の宣言 (列)。 build でまとめて検査する。
    history: Vec<String>,
}

impl<'a> TableBuilder<'a> {
    pub fn column(mut self, name: impl Into<String>, ty: ColumnType) -> Self {
        self.cols.push((name.into(), ty, 0));
        self
    }
    /// inline 数値列 (ValueType::Number)。
    pub fn number(self, name: &str) -> Self { self.column(name, ColumnType::Number) }
    /// 共有タグ列 (ValueType::Tag、vocab 経由 / dedupe あり)。
    /// enum / カテゴリ / 名前など、引かれる値に向く。
    pub fn tag(self, name: &str) -> Self { self.column(name, ColumnType::Tag) }
    /// 終端タグ列 (ValueType::Leaf、FreeStore 経由 / dedupe なし)。
    /// 備考・メモ・本文など、引かれない自由記述に向く。
    pub fn leaf(self, name: &str) -> Self { self.column(name, ColumnType::Leaf) }
    /// 64 bit 整数列 ([`ColumnType::BigInt`])。 負の数、 ms / µs の時刻、 64 bit の ID 向き。
    pub fn bigint(self, name: &str) -> Self { self.column(name, ColumnType::BigInt) }

    /// 直前に宣言した列の cardinality hint (= distinct 値数の目安) を設定する。
    /// `BucketCylinder` の初期 size hint になると同時に、 **この列を group key に
    /// した集計 (`group_sum` / `group_min` / `group_max` / `histogram`) の
    /// dense + 並列 fast path を有効化**する (hint が `1..=65536` のとき)。
    ///
    /// 未指定 (= 0) だと engine の `group_dense_cap` が `None` を返し、 HashMap
    /// fallback + 並列無効に落ちる ([#46])。 `dept` / `status` / `category` など、
    /// group / filter される low-cardinality 列に付けると効く。 値の上限ではなく
    /// hint なので、 超過しても tie は可能 (`BucketCylinder` が動的拡張する)。
    /// hint 以上の値の group も集計に入る (dense の配列の外の分は HashMap で集計する、 [#474])。
    ///
    /// 列宣言メソッド (`number` / `tag` / `leaf` / `column` / `ref_to`) の直後に
    /// chain する。 列が一つも宣言されていなければ no-op。
    ///
    /// [#46]: https://github.com/Mutafika/enchudb/issues/46
    /// [#474]: https://github.com/Mutafika/enchudb/issues/474
    pub fn cardinality(mut self, n: u32) -> Self {
        if let Some(last) = self.cols.last_mut() {
            last.2 = n;
        }
        self
    }

    /// Ref 型カラムを宣言。 値は他テーブルの EntityId を保持する。
    /// `Table::where_ref` で逆引きできる。 `to_table` 名は build 時に存在チェック。
    pub fn ref_to(mut self, col: &str, to_table: &str) -> Self {
        self.cols.push((col.to_string(), ColumnType::Ref, 0));
        self.relations.push((col.to_string(), to_table.to_string()));
        self
    }

    pub fn primary_key(mut self, col: &str) -> Self {
        self.pk = Some(col.to_string());
        self
    }

    /// 0.7.0: table の eid 空間を明示確保。 1 table に大量 (= 1M+) row を入れる
    /// workload で `entity_in() failed: eid range exhausted` を防ぐ用。
    /// 省略時は engine の remaining 空間を 4 等分した default (= 4 table 分の余地)。
    pub fn with_capacity(mut self, capacity: u32) -> Self {
        self.capacity = Some(capacity);
        self
    }

    /// request19: **local-only table** として作る — WAL / commit の耐久性は使うが、
    /// **peer には配らない**。
    ///
    /// 「この端末で観測した事実」 (例: 「この path を、 まさに disk と突き合わせた」)
    /// のように、 **他の端末に配ると嘘になる** state の置き場。 通常の table と同じく
    /// WAL に載り、 同じ commit group で durable になり、 crash 後は replay される。
    /// ただし `_sync_ops` へ bridge されないので peer には流れない。
    ///
    /// - **名前は `_` で始めること** (reserved namespace)。 そうでなければ build が失敗する
    /// - snapshot / bootstrap は body を丸ごと写すので**中身も乗る**。 受け取った側は
    ///   `Engine::clear_local_only_tables()` で空にしてから使うこと
    /// - `list_user_tables` などの user 向け列挙からは外れる (reserved 扱い)
    pub fn local_only(mut self) -> Self {
        self.local_only = true;
        self
    }

    /// 並びの索引を宣言する ([`Engine::declare_order`])。 ref 列 `via` の逆引き (「会社 c の社員」) を、 同じ表の数の列
    /// `key` の値の帯 (目盛り `ticks` の間) ごとに分けて持つ。 `where_ref(via, c)` に `key` の範囲を足した検索と購読が、
    /// 会社の全員をなめずに範囲に当たる帯だけを読む。 範囲の両端が目盛りとちょうど合えば (目盛り `[30, 65]` に
    /// `where_range("age", 30, 64)` など)、 範囲の条件を行ごとに確かめず、 件数は帯の件数の和で数える。
    ///
    /// ```ignore
    /// db.table("users").ref_to("company", "companies").number("age").order("company", "age", &[30, 65]).build()?;
    /// ```
    ///
    /// - `via` は `ref_to` の列、 `key` は `number` / `bigint` の列 (どちらもこの表の列)。 `ticks` は空でない狭義の昇順で、
    ///   key の列に入る値 (number は 0 以上)。 帯は 「値が無い」 / 一番下から t1 の手前 / t1 から t2 の手前 / … / t_last から上
    /// - ref 列 1 本に 1 つ。 列の宣言との順はどちらが先でもよい (build でまとめて検査する)
    /// - build のたびに、 書いた並びがこの表の並びの全部になる: 目盛りを変えれば作り直し、 書かなければ外れる。
    ///   列も並びも書かない `build()` (handle を取るだけ) は何も変えない
    /// - 宣言は engine の `{db}/tables` に保存され、 開き直すと engine が自分で戻す (中身は最初に読む時に作る)
    /// - 費用: 作った後は via / key の列の書き込みのたびに置き直す (書き手 1 本で 1 回 +34〜116 ns、 100 万人での実測)。
    ///   購読を張るとその時に作るので、 **範囲の条件で絞って引く ref にだけ宣言する**。 索引を読むのは範囲の条件の付いた
    ///   読みだけで、 それ以外 (`where_ref(via, c)` だけの検索、 根への条件の無い `members` など) は宣言が無い時と同じく
    ///   普通の逆引き (円柱) から読む (答えも並びも宣言が無い時と同じ。 書く時に 2 つの並びを同時に保つ)
    pub fn order(mut self, via: &str, key: &str, ticks: &[i64]) -> Self {
        self.orders.push((via.to_string(), key.to_string(), ticks.to_vec()));
        self
    }

    /// 列に位置の印を持たせる ([`Engine::declare_marks`])。 書き手が置いた位置を行ごとに覚え、 書き換え・消しの時に古い entry へ
    /// bit を立てる。 書き換えの後の範囲・等値 + 範囲の読みが 0.3〜0.6 倍 (100 万行、 10% を書き換えた後)。 値段は書き換え 1 列
    /// +40 ns ほど (update +5〜15%、 外す +13〜34%、 書き手 4 本の実測) と、 書き換えのある行 1 つにつき 4 B。 **書き換えが多くて
    /// 範囲で読む列にだけ付ける**。 宣言の無い列は宣言が無い時のまま (書きも読みも)。
    ///
    /// ```ignore
    /// db.table("t").number("id").number("score").primary_key("id").marks("score").build()?;
    /// ```
    ///
    /// - Leaf の列には付けられない。 build のたびに、 書いた印がこの表の印の全部になる (書かなければ外れる。 列も印も書かない
    ///   `build()` は何も変えない)。 宣言は engine の `{db}/tables` に保存され、 開き直すと戻る
    /// - 開いてから最初に読む前 (= 起動時の `build()`) に宣言すること。 読んだ後の宣言は開き直してから効く
    pub fn marks(mut self, col: &str) -> Self {
        self.marks.push(col.to_string());
        self
    }

    /// 列に履歴を持たせる (SQL:2011 の system-versioned の列): 書き込み・外す・行の削除を、 行ごとに (時刻, 値) で残す。 読みは
    /// [`Table::for_system_time_as_of`] / [`Table::for_system_time_between`] / [`Table::for_system_time_from_to`] /
    /// [`Table::for_system_time_all`] (SQL:2011 の `FOR SYSTEM_TIME`)。 時刻は UNIX epoch からの ms。
    ///
    /// ```ignore
    /// db.table("t").number("id").number("score").primary_key("id").history("id").history("score").build()?;
    /// ```
    ///
    /// - 履歴の始まりは `build()` で宣言した時。 その時に値のある行は、 その時の値から残る。 それより前の時点を問うと
    ///   [`TemporalError::BeforeHistoryStart`]
    /// - WAL は要らない (WAL 付き / 無しどちらでも時刻は壁時計の ms、 開き直しても残る)。 WAL の無い書き込みの時刻は 壁時計の ms と
    ///   列の時計 + 1 の大きい方 (同じ ms に 2 回書くと、 時計が壁時計より少し先に出る)
    /// - 消した行を過去の答え (`where_eq`) から主キーで引き直すなら、 主キーの列にも `.history()` を付ける (消した行の今の値は無い)
    /// - 足すだけ (書かない build は宣言を外さない。 外すのは engine の `drop_history` = 履歴を捨てる)
    /// - 付けられない列 (`build()` が `SchemaError::BadValue` を返す): 語を回収する DB の
    ///   Tag の列、 packed / memory の DB、 readonly で開いた DB、 wasm
    /// - Leaf は本文を列ごとに別保存する (format v18)。通常の履歴は format v16、同期時は v17 になり、 0.38 以前の binary は開かない (書き込みを履歴に足さないため)。 宣言を全部外して
    ///   (engine の `drop_history`) 閉じると元の format に戻る
    pub fn history(mut self, col: &str) -> Self {
        self.history.push(col.to_string());
        self
    }

    pub fn build(self) -> Result<Table<'a>, SchemaError> {
        let TableBuilder { db, name, cols: col_specs, pk, relations, capacity: capacity_hint, local_only, orders, marks, history } = self;
        let declared: Vec<(String, ColumnType)> = col_specs.iter().map(|(n, t, _)| (n.clone(), *t)).collect();

        // 既存 table と同名の場合 (#73 G1):
        // - cols 未宣言 (= handle 取得 idiom) は従来通り existing を返す
        // - cols 宣言ありは on-disk schema との diff 検査へ。 prefix 一致 +
        //   trailing 新列なら auto-migrate、 矛盾は SchemaConflict で loud に落とす。
        //   従来はここで宣言を無条件に捨てていて、 新列への `set` が
        //   UnknownColumn になるか silent data loss になっていた。
        // 並びの索引は、 列か並びを宣言したら宣言どおりに合わせる (`order` の doc)。
        if let Some(existing) = db.find_table_inner(&name) {
            if col_specs.is_empty() {
                if !orders.is_empty() {
                    let cols: Vec<(String, ColumnType)> = existing.cols.iter().map(|c| (c.name.clone(), c.ty)).collect();
                    let orders = check_orders(&cols, &orders)?;
                    sync_orders(&db.eng, &existing, &orders)?;
                }
                if !marks.is_empty() {
                    let cols: Vec<(String, ColumnType)> = existing.cols.iter().map(|c| (c.name.clone(), c.ty)).collect();
                    let marks = check_marks(&cols, &marks)?;
                    sync_marks(&db.eng, &existing, &marks)?;
                }
                if !history.is_empty() {
                    let cols: Vec<(String, ColumnType)> = existing.cols.iter().map(|c| (c.name.clone(), c.ty)).collect();
                    let history = check_history(&cols, &history)?;
                    add_history(&db.eng, &existing, &history)?;
                }
                drop(existing);
                return built_handle(db, &name);
            }
            let orders = check_orders(&declared, &orders)?;
            let marks = check_marks(&declared, &marks)?;
            let history = check_history(&declared, &history)?;
            let inner = db.migrate_existing_table(
                existing, &col_specs, pk.as_deref(), &relations,
            )?;
            sync_orders(&db.eng, &inner, &orders)?;
            sync_marks(&db.eng, &inner, &marks)?;
            add_history(&db.eng, &inner, &history)?;
            drop(inner);
            return built_handle(db, &name);
        }

        // issue #61: 名前に sidecar 区切り文字が入ると round-trip で schema が壊れる。
        // 新規 table 定義の時点で table 名 + 全 column 名を弾く。
        // (column は #73 で `_c_` 予約 prefix 検証も追加)
        validate_schema_name("table", &name)?;
        for (col_name, _, _) in &col_specs {
            validate_column_name(col_name)?;
        }

        // PK 検証
        if let Some(pk_name) = &pk {
            match col_specs.iter().find(|(n, _, _)| n == pk_name) {
                None => return Err(SchemaError::UnknownColumn(pk_name.clone())),
                // #551: 名前 (主キー) は辞書の語 (Tag) か数。 Leaf は語を束ねない (値で引けない) ので名前にならない (upsert が
                // 毎回新しい行を作り、 sync で束ねず、 消した名前も覚えない)。 新しく作る表だけ断る (既にある表は開ける)
                Some((_, ColumnType::Leaf, _)) => {
                    return Err(SchemaError::BadValue(format!(
                        "table '{name}': the name column '{pk_name}' is a leaf column (use tag / number / bigint)"
                    )));
                }
                Some(_) => {}
            }
        }

        // relation 先 table の存在チェック (self-ref は to_table == name で許可)
        for (_, to_table) in &relations {
            if to_table != &name && db.find_table_inner(to_table).is_none() {
                return Err(SchemaError::UnknownTable(to_table.clone()));
            }
        }

        // 並びの索引の検査 (engine に何か作る前に)
        let orders = check_orders(&declared, &orders)?;
        let marks = check_marks(&declared, &marks)?;
        let history = check_history(&declared, &history)?;

        // 0.8.7: schema_meta_entity の eager 予約は撤去 (= `.schema` sidecar に
        // 移行したので anonymous entity を確保する必要が無くなった)。
        // table_vid (= 名前を vocab に inject) は define_table 前に。 これは
        // entity 経路を一切触らないので順序自由だが、 ここで一括済ませる。
        let table_vid = db.intern_table_name(&name);

        // engine table を define + columns を define_himo_in (+ ref は define_ref_in) 経由
        // で attach。 build phase = Arc 単一所有の前提。
        // #1024: concurrent の DB は `Arc<Database>` を 1 つだけ持っていても断る (`engine_mut` と同じ)。 前は `Arc::get_mut` が通り、
        // `Engine::tables` の `Vec` への push (再確保しうる) などが、 走っている consumer の `tables` のなめと重なった。 既にある表の
        // 再宣言 (superset の migrate) はここより前に返るので、 concurrent の DB でも今まで通り
        let eng_mut = db.engine_mut().ok_or_else(|| {
            SchemaError::Internal(
                "Database is concurrent (finish_* / open_with_oplog) or shared via Arc — declare new tables in the build phase \
                 (Database::create / Database::open, then finish_*)".into()
            )
        })?;
        // 0.7.0: TableBuilder::with_capacity が呼ばれていれば explicit な size_hint
        // を使う。 そうでなければ remaining 空間を 4 等分した default (= 4 table 分残す
        // 妥協)、 最低 16、 最大 1M に clamp。 大量 row を入れる use case (= 1 table に
        // 1M+) は明示的に `.with_capacity(n)` を呼ぶ。
        let size_hint = if let Some(cap) = capacity_hint {
            cap
        } else {
            let remaining = eng_mut.remaining_eid_space();
            (remaining / 4).max(16).min(1_000_000)
        };
        // 0.8.2-flush-patch: migration path (= 既存 DB に新 table を後付け) では
        // 前回 run の engine sidecar が table を持ってるが、 schema blob は未更新
        // (Drop が concurrent skip 仕様)。 ここで "already exists" は recoverable
        // として扱い、 db.tables だけ追加して engine 状態を流用する。
        // request19: local-only は engine の reserved table として作る (= bridge 除外)。
        let define = |eng_mut: &mut Engine, name: &str, size_hint: u32| {
            if local_only {
                eng_mut.define_reserved_table(name, size_hint)
            } else {
                eng_mut.define_table(name, size_hint)
            }
        };
        let already_in_engine = match define(eng_mut, &name, size_hint) {
            Ok(_) => false,
            Err(e) if e.contains("already exists") => true,
            Err(e) => return Err(SchemaError::Internal(format!("define_table({name}) failed: {e}"))),
        };

        let mut cols = Vec::with_capacity(col_specs.len());
        for (col_name, ty, card) in &col_specs {
            // ref column は define_ref_in、 それ以外は define_himo_in。
            let ref_target = relations.iter().find(|(c, _)| c == col_name).map(|(_, t)| t.clone());
            match ref_target {
                Some(to_table) => {
                    let r = eng_mut.define_ref_in(&name, col_name, &to_table);
                    match r {
                        Ok(_) => {}
                        Err(e) if already_in_engine && e.contains("already") => {}
                        Err(e) => return Err(SchemaError::Internal(format!(
                            "define_ref_in({name}.{col_name} -> {to_table}) failed: {e}"
                        ))),
                    }
                }
                None => {
                    let r = eng_mut.define_himo_in(&name, col_name, ty.value_type(), *card);
                    match r {
                        Ok(_) => {}
                        Err(e) if already_in_engine && e.contains("already") => {}
                        Err(e) => return Err(SchemaError::Internal(format!(
                            "define_himo_in({name}.{col_name}) failed: {e}"
                        ))),
                    }
                }
            }
            let himo_name = format!("{}.{}", name, col_name);
            let hid = eng_mut.himo_id(&himo_name)
                .ok_or_else(|| SchemaError::Internal(format!("himo {himo_name} after define_himo_in")))?;
            cols.push(ColumnInner {
                name: col_name.clone(),
                ty: *ty,
                himo_name,
                himo_id: hid as u16,
            });
        }
        let pk_idx = pk.as_ref().and_then(|n| cols.iter().position(|c| &c.name == n));

        // #141: PK himo を engine へ降ろす。 sync の apply 経路は schema 層を見られない
        // ので、 「同じ PK の既存 row に束ねる」判断を engine 側の情報だけでできるように
        // しておく必要がある。 これを怠ると cross-author apply が同一 PK の entity を
        // 二重に払い出す。
        if let Some(i) = pk_idx {
            let pk_hid = cols[i].himo_id;
            eng_mut
                .set_table_pk(&name, pk_hid)
                .map_err(SchemaError::Internal)?;
        }

        let inner = Arc::new(TableInner {
            name: name.clone(),
            table_vid,
            cols,
            pk: pk_idx,
            relations: relations.into_iter().map(|(from_col, to_table)| RelationInner { from_col, to_table }).collect(),
            name_locks: NameLocks::new(),
        });
        // engine に table が残っていた (schema の blob だけ古い) 時は、 engine が戻した並びもここで宣言に合わせる
        sync_orders(&db.eng, &inner, &orders)?;
        sync_marks(&db.eng, &inner, &marks)?;
        add_history(&db.eng, &inner, &history)?;
        db.tables.push(inner.clone());
        // 0.8.2: build phase 中の persist_schema は finish_* に coalesce
        // (= 1 build = 1 fsync ≒ 47ms の linear scaling を解消、 issue #19)。
        // build 中の schema blob は誰も読まないので中間 persist は無駄。
        // finish_with_oplog / finish_concurrent の冒頭で 1 度 persist する、
        // finish 経由しない drop path は Drop impl が safety net で persist。

        drop(inner);
        built_handle(db, &name)
    }
}

/// 作った (または合わせた) 表の handle。 `db.tables` に置いた表を借りる (handle ごとに `Arc` を数えない: 書き手や読み手を並べた時に
/// 参照数の cache line を取り合わないため)。
fn built_handle<'a>(db: &'a Database, name: &str) -> Result<Table<'a>, SchemaError> {
    db.get_table(name).ok_or_else(|| SchemaError::Internal(format!("table {name} is missing right after it was built")))
}

/// `.order(...)` の宣言を検査して engine の値にする: (via 列, key 列, 目盛り (engine の値))。 列は `cols` (名前, 型)
/// から引き、 列の名前は `cols` の綴りにそろえる。
fn check_orders(
    cols: &[(String, ColumnType)],
    orders: &[(String, String, Vec<i64>)],
) -> Result<Vec<(String, String, Vec<u64>)>, SchemaError> {
    let find = |n: &str| {
        cols.iter().find(|(c, _)| c.eq_ignore_ascii_case(n)).ok_or_else(|| SchemaError::UnknownColumn(n.to_string()))
    };
    let mut out: Vec<(String, String, Vec<u64>)> = Vec::with_capacity(orders.len());
    for (via, key, ticks) in orders {
        let (via_col, via_ty) = find(via)?;
        if *via_ty != ColumnType::Ref {
            return Err(SchemaError::TypeMismatch(format!("order: via column {via:?} must be a ref column ({via_ty:?})")));
        }
        let (key_col, key_ty) = find(key)?;
        let raw = match key_ty {
            ColumnType::Number => |t: i64| (0..u32::MAX as i64).contains(&t).then_some(t as u64),
            ColumnType::BigInt => big_raw,
            t => {
                return Err(SchemaError::TypeMismatch(format!(
                    "order: key column {key:?} must be a number / bigint column ({t:?})"
                )));
            }
        };
        if ticks.is_empty() || ticks.windows(2).any(|w| w[0] >= w[1]) {
            return Err(SchemaError::BadValue(format!(
                "order on {via:?}: ticks must be non-empty and strictly increasing ({ticks:?})"
            )));
        }
        let ticks = ticks
            .iter()
            .map(|&t| raw(t).ok_or_else(|| SchemaError::BadValue(format!("order on {via:?}: tick {t} does not fit in column {key:?}"))))
            .collect::<Result<Vec<u64>, _>>()?;
        if out.iter().any(|o| o.0 == *via_col) {
            return Err(SchemaError::BadValue(format!("order: two orders on the via column {via:?}")));
        }
        out.push((via_col.clone(), key_col.clone(), ticks));
    }
    Ok(out)
}

/// 表 `t` の並びの索引を、 検査済みの宣言 `orders` (via 列, key 列, engine の目盛り) にちょうど合わせる: 足す / key や
/// 目盛りを変える (engine が置き換えて作り直す) / 宣言に無い ref 列の並びを外す。 同じ宣言なら何もしない (保存も
/// 書き直さない)。
fn sync_orders(eng: &Engine, t: &TableInner, orders: &[(String, String, Vec<u64>)]) -> Result<(), SchemaError> {
    let have = eng.order_declarations();
    for c in t.cols.iter().filter(|c| c.ty == ColumnType::Ref) {
        let wanted = orders.iter().any(|o| o.0.eq_ignore_ascii_case(&c.name));
        if !wanted && have.iter().any(|h| h.0 == c.himo_name) {
            eng.drop_order(&c.himo_name).map_err(SchemaError::Internal)?;
        }
    }
    for (via, key, ticks) in orders {
        let himo = |n: &str| {
            t.col(n)
                .map(|c| c.himo_name.as_str())
                .ok_or_else(|| SchemaError::Internal(format!("order: column {n:?} missing after build")))
        };
        let (via, key) = (himo(via)?, himo(key)?);
        if !have.iter().any(|h| h.0 == via && h.1 == key && h.2 == *ticks) {
            eng.declare_order(via, key, ticks).map_err(SchemaError::BadValue)?;
        }
    }
    Ok(())
}

/// `marks` (列の名前) を検査して列の名前 (宣言どおりの大文字小文字) にする: 列があること、 Leaf でないこと、 同じ列を 2 度
/// 書かないこと。
fn check_marks(cols: &[(String, ColumnType)], marks: &[String]) -> Result<Vec<String>, SchemaError> {
    let mut out: Vec<String> = Vec::with_capacity(marks.len());
    for m in marks {
        let Some((name, ty)) = cols.iter().find(|(n, _)| n.eq_ignore_ascii_case(m)) else {
            return Err(SchemaError::BadValue(format!("marks on {m:?}: no such column")));
        };
        if *ty == ColumnType::Leaf {
            return Err(SchemaError::BadValue(format!("marks on {m:?}: a Leaf column does not take marks")));
        }
        if out.iter().any(|o| o == name) {
            return Err(SchemaError::BadValue(format!("marks: column {m:?} written twice")));
        }
        out.push(name.clone());
    }
    Ok(out)
}

/// 表 `t` の位置の印を、 検査済みの宣言 `marks` (列の名前) にちょうど合わせる: 足す / 宣言に無い列の印を外す。 同じなら
/// 何もしない (保存も書き直さない)。
fn sync_marks(eng: &Engine, t: &TableInner, marks: &[String]) -> Result<(), SchemaError> {
    let have = eng.marks_declarations();
    for c in &t.cols {
        let wanted = marks.iter().any(|m| m.eq_ignore_ascii_case(&c.name));
        let has = have.contains(&c.himo_name);
        if wanted && !has {
            eng.declare_marks(&c.himo_name).map_err(SchemaError::BadValue)?;
        } else if !wanted && has {
            eng.drop_marks(&c.himo_name).map_err(SchemaError::Internal)?;
        }
    }
    Ok(())
}

/// `history` (列の名前) を検査する: 列があること、 同じ列を 2 度書かないこと。
fn check_history(cols: &[(String, ColumnType)], history: &[String]) -> Result<Vec<String>, SchemaError> {
    let mut out: Vec<String> = Vec::with_capacity(history.len());
    for m in history {
        let Some((name, _)) = cols.iter().find(|(n, _)| n.eq_ignore_ascii_case(m)) else {
            return Err(SchemaError::BadValue(format!("history on {m:?}: no such column")));
        };
        if out.iter().any(|o| o == name) {
            return Err(SchemaError::BadValue(format!("history: column {m:?} written twice")));
        }
        out.push(name.clone());
    }
    Ok(out)
}

/// 表 `t` の、 検査済みの宣言 `history` の列に履歴を足す (足すだけ。 外すのは engine の `drop_history`)。 途中の列で断られたら、
/// この呼び出しで足した宣言を外してから Err (前は前の列の宣言が残った: レビュー B12)。
fn add_history(eng: &Engine, t: &TableInner, history: &[String]) -> Result<(), SchemaError> {
    let mut added: Vec<&str> = Vec::new();
    for c in &t.cols {
        if history.iter().any(|m| m.eq_ignore_ascii_case(&c.name)) {
            match eng.declare_history(&c.himo_name) {
                Ok(true) => added.push(&c.himo_name),
                Ok(false) => {}
                Err(e) => {
                    for h in added {
                        if let Err(d) = eng.drop_history(h) {
                            eprintln!("warning: history on {h:?}: could not undo the declaration after a refused one: {d}");
                        }
                    }
                    return Err(SchemaError::BadValue(e));
                }
            }
        }
    }
    Ok(())
}

// ─────────────────────────── Table ───────────────────────────

/// Table への handle。 db を借りるので寿命は db に紐づく。
#[derive(Clone)]
pub struct Table<'a> {
    db: &'a Database,
    inner: &'a TableInner,
}

impl<'a> Table<'a> {
    pub fn name(&self) -> &str { &self.inner.name }

    /// #701 の試験用: upsert が名前で引いた行を握ってみたら消えていた / 別の名前になっていて、 引き直した回数。
    #[doc(hidden)]
    pub fn upsert_relookups(&self) -> u64 {
        self.inner.name_locks.relookups.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn columns(&self) -> Vec<ColumnInfo> {
        self.inner.cols.iter().map(|c| ColumnInfo {
            name: c.name.clone(),
            ty: c.ty,
            is_pk: self.inner.pk.map(|i| self.inner.cols[i].name == c.name).unwrap_or(false),
            ref_to: self.inner.relations.iter().find(|r| r.from_col == c.name).map(|r| r.to_table.clone()),
        }).collect()
    }

    /// 新規 row insert builder。
    pub fn insert(&self) -> RowBuilder<'a> {
        RowBuilder {
            db: self.db,
            table: self.inner,
            values: Vec::with_capacity(self.inner.cols.len()),
            replace_on_pk: false,
        }
    }

    /// `INSERT OR REPLACE` 相当: PK 一致 row があれば update、 無ければ insert。
    pub fn upsert(&self) -> RowBuilder<'a> {
        let mut rb = self.insert();
        rb.replace_on_pk = true;
        rb
    }

    /// `WHERE col = val` 単一条件 query 開始。
    pub fn where_eq<V: Into<Value>>(&self, col: &str, val: V) -> Query<'a> {
        Query::new(self.db, self.inner).where_eq(col, val)
    }

    /// `WHERE col >= lo AND col <= hi` 範囲 query 開始 (inclusive)。 `lo` / `hi` は整数 (u32 / i32 / i64)。
    pub fn where_range<V: Into<Value>>(&self, col: &str, lo: V, hi: V) -> Query<'a> {
        Query::new(self.db, self.inner).where_range(col, lo, hi)
    }

    /// `WHERE col = target_eid` ref-typed カラム経由の逆引き。
    pub fn where_ref(&self, col: &str, target: EntityId) -> Query<'a> {
        Query::new(self.db, self.inner).where_ref(col, target)
    }

    /// `WHERE col IN (v1, v2, ...)` set-membership。
    /// Integer / Ref 列向け。 Text 列は別途 helper が必要 (vocab_id 解決のため)。
    pub fn where_in(&self, col: &str, values: &[u32]) -> Query<'a> {
        Query::new(self.db, self.inner).where_in(col, values)
    }

    /// 全 row (WHERE 無し相当)。
    pub fn all(&self) -> Query<'a> {
        Query::new(self.db, self.inner)
    }

    /// この table の row を **新しい順** (insert した逆順) に最大 `n` 件 (#21)。
    ///
    /// 「直近 N 件」 用。 table の末尾から逆にたどって `n` 件そろった所で止まるので、 table の大きさによらない
    /// (`all().find()` は全 row を集める)。 `all()` と同じく、 代表列 (主キー、 無ければ最初の列) に値のある row が対象。
    ///
    /// 順序は eid を払い出した順の逆。 table の枠を使い切った後に削除済みの eid が使い直された時と、 sync で
    /// 届いた row (届いた順) は、 書き込みの順とずれる (`Engine::recent_by_id` の doc)。 時刻で並べるなら
    /// 時刻の列で `all().order_by_desc(col).limit(n)`。
    pub fn recent(&self, n: usize) -> Vec<EntityId> {
        let representative = self.inner.pk
            .or(if self.inner.cols.is_empty() { None } else { Some(0) })
            .map(|i| self.inner.cols[i].himo_id);
        match representative {
            Some(hid) => self.db.engine().recent_by_id(hid, n),
            None => Vec::new(),
        }
    }

    /// 既存 entity への accessor。 存在チェックはしない、 get で None が返れば未 tie。
    pub fn entity(&self, eid: EntityId) -> EntityRef<'a> {
        EntityRef { db: self.db, table: self.inner, eid }
    }

    // ──── bindings: 列名 / table 識別子から build 時 pre-resolve 済みの ID を引く ────
    //
    // hot path (高頻度 writer / reader) では、 起動時にここで u16 / u32 を抜き取って
    // 自前の struct に詰め、 runtime は `engine.tie_*_by_id` / `query_by_id` で直叩き
    // する。 schema layer の `commit` / `find` は declarative DSL であって、 per-row
    // で経由するのは想定外。 詳細は README "schema 層の位置付け" 節を参照。

    /// 列名から build 時に pre-resolve 済みの himo_id を取り出す。 大文字小文字無視。
    /// 未定義列は None。
    pub fn himo_id(&self, col: &str) -> Option<u16> {
        self.inner.col(col).map(|c| c.himo_id)
    }

    // ──── 集計 (= table-scoped、 column 直 scan で auto-vectorize) ────
    //
    // 0.8.6: schema 層の典型 use case (= テーブルが出てきて、 そこにある金額
    // みたいなのを sum) の 1 行 API。 内部で table の `[eid_range_lo, hi)` を
    // engine の `sum_range` / `count_range` / `group_sum_range` に bind。
    // eids 配列を経由しない、 stored_slice を sequential に舐めるだけの
    // branchless tight loop が LLVM で NEON SIMD reduce に auto-vectorize する。

    /// v10 Phase 3 (request20 案 B): table の eid extent。 auto-grow した table は複数本で、
    /// 間に他 table の eid が挟まるので集計は extent ごとに回して束ねる (1 本なら従来どおり)。
    fn eid_extents(&self) -> Vec<(u32, u32)> {
        self.db.eng.table_eid_extents(&self.inner.name).unwrap_or_default()
    }

    /// group 集計を extent 横断で束ねる。 1 本ならそのまま (順序も engine のまま)。
    fn merge_grouped<V: Copy>(
        &self,
        mut per_extent: impl FnMut(u32, u32) -> Vec<(u32, V)>,
        combine: impl Fn(V, V) -> V,
    ) -> Vec<(u32, V)> {
        let ext = self.eid_extents();
        if ext.len() <= 1 {
            return ext.first().map(|&(lo, hi)| per_extent(lo, hi)).unwrap_or_default();
        }
        let mut acc: std::collections::BTreeMap<u32, V> = std::collections::BTreeMap::new();
        for (lo, hi) in ext {
            for (g, v) in per_extent(lo, hi) {
                acc.entry(g).and_modify(|cur| *cur = combine(*cur, v)).or_insert(v);
            }
        }
        acc.into_iter().collect()
    }

    /// table 内の `col` の合計 (= SUM(col))。 1M rows / M2 Max で ~100µs
    /// (= DuckDB の `SELECT SUM(col) FROM table` の 5-6x 速い)。
    pub fn sum(&self, col: &str) -> u64 {
        let himo = format!("{}.{}", self.inner.name, col);
        self.eid_extents().into_iter().map(|(lo, hi)| self.db.eng.sum_range(&himo, lo, hi)).sum()
    }

    /// table 内の `col` に値が tie された row 数 (= COUNT(col))。
    pub fn count_col(&self, col: &str) -> u32 {
        let himo = format!("{}.{}", self.inner.name, col);
        self.eid_extents().into_iter().map(|(lo, hi)| self.db.eng.count_range(&himo, lo, hi)).sum()
    }

    /// `group` でグループ化した上での `sum` 合計 (= SUM(sum) GROUP BY group)。
    /// 戻り値: `Vec<(group_value, sum_total)>`、 順序は group_value 昇順 (dense cap 経路) or
    /// 任意 (HashMap 経路)。 `sum` の値のある row が 1 つでもある group は、 和が 0 でも返す。
    pub fn group_sum(&self, group: &str, sum: &str) -> Vec<(u32, u64)> {
        let group_himo = format!("{}.{}", self.inner.name, group);
        let sum_himo = format!("{}.{}", self.inner.name, sum);
        self.merge_grouped(|lo, hi| self.db.eng.group_sum_range(&group_himo, &sum_himo, lo, hi), |a, b| a + b)
    }

    // ──── 0.8.8 (#38): min / max / group_min / group_max / histogram ────
    //
    // `sum` と同じ pattern (= table の eid_range を auto-bind して engine の
    // `_range` primitive を呼ぶ)。 stored_slice 直 scan で auto-vectorize する。

    /// table 内の `col` の最小値 (= MIN(col))。 全 missing なら None。 Number の列は、 列の索引を値の順にたどって
    /// 最初の row の値 (列をなめない。 値ごとの bucket がそのまま値の順)。
    pub fn min(&self, col: &str) -> Option<u32> {
        if let Some(v) = self.first_value(col, false) {
            return v;
        }
        let himo = format!("{}.{}", self.inner.name, col);
        self.eid_extents().into_iter().filter_map(|(lo, hi)| self.db.eng.min_range(&himo, lo, hi)).min()
    }

    /// table 内の `col` の最大値 (= MAX(col))。 全 missing なら None。 たどり方は [`min`](Self::min) と同じ。
    pub fn max(&self, col: &str) -> Option<u32> {
        if let Some(v) = self.first_value(col, true) {
            return v;
        }
        let himo = format!("{}.{}", self.inner.name, col);
        self.eid_extents().into_iter().filter_map(|(lo, hi)| self.db.eng.max_range(&himo, lo, hi)).max()
    }

    /// Number の列 `col` の、 table の eid の枠の中の row の最小 (`desc` なら最大) の値。 Number の列でなければ None
    /// (呼び手が列をなめる)。 `Some(None)` = 値のある row が無い。
    fn first_value(&self, col: &str, desc: bool) -> Option<Option<u32>> {
        let cd = self.inner.col(col).filter(|c| c.ty == ColumnType::Number)?;
        let ext = self.eid_extents();
        let inside = |e: EntityId| {
            let l = self.db.eng.eid_slot(e); // #731: 枠と比べるのは場所
            ext.iter().any(|&(lo, hi)| lo <= l && l < hi)
        };
        Some(self.db.eng.first_by_id(cd.himo_id, 0, u64::MAX, desc, inside).map(|(v, _)| v as u32))
    }

    /// `group` でグループ化した上での `val` 最小値 (= MIN(val) GROUP BY group)。
    pub fn group_min(&self, group: &str, val: &str) -> Vec<(u32, u32)> {
        let group_himo = format!("{}.{}", self.inner.name, group);
        let val_himo = format!("{}.{}", self.inner.name, val);
        self.merge_grouped(|lo, hi| self.db.eng.group_min_range(&group_himo, &val_himo, lo, hi), |a, b| a.min(b))
    }

    /// `group` でグループ化した上での `val` 最大値 (= MAX(val) GROUP BY group)。
    pub fn group_max(&self, group: &str, val: &str) -> Vec<(u32, u32)> {
        let group_himo = format!("{}.{}", self.inner.name, group);
        let val_himo = format!("{}.{}", self.inner.name, val);
        self.merge_grouped(|lo, hi| self.db.eng.group_max_range(&group_himo, &val_himo, lo, hi), |a, b| a.max(b))
    }

    /// table 内の `col` の値域 `[vmin, vmax]` を `n_buckets` 等分した頻度
    /// ヒストグラム。 値域外の row はカウント外、 戻り値長は常に `n_buckets`。
    /// `n_buckets == 0` または `vmin > vmax` のときは空 Vec。
    pub fn histogram(&self, col: &str, vmin: u32, vmax: u32, n_buckets: u32) -> Vec<u32> {
        let himo = format!("{}.{}", self.inner.name, col);
        let ext = self.eid_extents();
        if ext.is_empty() {
            return if n_buckets == 0 || vmin > vmax { vec![] } else { vec![0; n_buckets as usize] };
        }
        let mut acc: Vec<u32> = Vec::new();
        for (lo, hi) in ext {
            let h = self.db.eng.histogram_range(&himo, lo, hi, vmin, vmax, n_buckets);
            if acc.is_empty() {
                acc = h;
            } else {
                for (a, b) in acc.iter_mut().zip(h) {
                    *a += b;
                }
            }
        }
        acc
    }
}

// ─────────────────────────── RowBuilder ───────────────────────────

pub struct RowBuilder<'a> {
    db: &'a Database,
    table: &'a TableInner,
    values: Vec<(ColRef<'a>, Value)>,
    replace_on_pk: bool,
}

impl<'a> RowBuilder<'a> {
    pub fn set<V: Into<Value>>(mut self, col: &str, val: V) -> Self {
        self.values.push((self.table.col_ref(col), val.into()));
        self
    }

    pub fn commit(self) -> Result<EntityId, SchemaError> {
        let eng = self.db.engine();

        // 1. 未知 col は書く前にエラー (列は set の時に引いてある)
        for (c, _) in &self.values {
            c.get()?;
        }
        let resolved = self.values.iter().filter_map(|(c, v)| c.get().ok().map(|c| (c, v)));

        // 2. その名前の行を探す。 upsert なら当たった行に書き、 insert なら断る (#601: 名前が同じなら同じデッキ。 前の insert は
        //    同じ名前の 2 つ目の行を作った)
        //
        // #60 / #601: 確かめと書き込みを名前ごとの lock で並べて TOCTOU を防ぐ。 guard は commit の末尾まで持つ = 名前のカードが
        // 次の書き手から見えてから離す。 名前の無い表 / 名前を書かない行は lock 不要で並行のまま。
        //
        // #715: 名前の列を 2 回以上 set した時は、 最後の値がこの行の名前 (`EntityUpdate::commit` と同じ)。 確かめ・lock・書き込みの
        // 全部を最後の値でする。 前は確かめと lock が最初の値、 書くのは全部 (最後が残る) で、 既にある名前の 2 つ目の行ができた
        let pk_col = self.table.pk.map(|i| &self.table.cols[i]);
        let name_set = pk_col.and_then(|pc| resolved.clone().rfind(|(c, _)| c.himo_id == pc.himo_id));
        let pk_value = name_set.map(|(_, v)| v).filter(|v| !matches!(v, Value::Null));
        let _name_guard = pk_value.map(|v| self.table.name_locks.lock(v));
        // #1113: 名前を確かめる前に読む (受信は名前の lock を取らない。 書いた後に `fold_after_local_name` で比べる)
        let received = eng.received_names();
        // #701: 当たった行は、 行の lock を握ってから 「まだ生きていて、 まだその名前か」 を確かめ直す。 delete は名前の lock を
        // 取らない (行の lock だけ) ので、 名前で引いてから行を握るまでの間に行が消えうる。 確かめずに書くと、 当たった行には名前の
        // カードを書かない (#581) ので、 消えた行に名前以外の列だけが乗って名前の無い行が残った。 消えた eid が別の insert に
        // 使い回されていても、 その行の名前は違う (この名前は自分が lock している) ので同じ確かめで外れる。 外れたら行を放して
        // 引き直す (名前の lock は握ったまま = 引き直しの間にこの名前の行を作る書き手は居ない)。 握った行の lock はそのまま
        // 書き込みに使う。 当たらない道 (insert / 新しい行の upsert) は今まで通り
        let mut target: Option<(EntityId, enchudb_engine::row_lock::RowWrite<'_>)> = None;
        if let (Some(pk_col), Some(pk_v)) = (pk_col, pk_value) {
            let pk_raw = value_to_raw_for_query(eng, pk_col, pk_v)?;
            if pk_raw != u64::MAX {
                eng.rebuild();
                // pk_col.himo_id は table 名 prefix 済み (`emp.pk_col`) なので
                // 他テーブルと衝突しない → marker cond は不要。
                let named = [(pk_col.himo_id, pk_raw)];
                if self.replace_on_pk {
                    // 当たる道 (既にある行への upsert、 #792): 最初に引いた行を握って確かめるだけ。 外れた時の引き直しは
                    // 別の関数 (`relookup_named_row`) に出してある
                    if let Some(found) = eng.query_by_id64(&named).into_iter().next() {
                        let row = eng.write_row(found);
                        if eng.is_live(found) && eng.get_by_id(found, pk_col.himo_id) == Some(pk_raw) {
                            target = Some((found, row));
                        } else {
                            drop(row);
                            target = relookup_named_row(eng, &named, found, &self.table.name_locks.relookups);
                        }
                    }
                } else if eng.query_by_id64(&named).into_iter().any(|e| eng.is_live(e)) {
                    // insert は、 その名前の生きた行がある時だけ断る (消えた行に残った名前の cell は 「無い」)
                    return Err(SchemaError::DuplicatePk);
                }
            }
        }
        let target_eid = target.as_ref().map(|(e, _)| *e);

        // #548: 名前 (表で名前と決めた列) の無い行は作らない。 デッキは名前でしかできないので、 名前の無いカードの塊は表の
        // どこにも現れてはいけない (前は作れてしまい、 表の全部を引く時は出ず、 他の列で引く・数える時は出た)。 upsert で
        // 当たった既にある行は名前を持っている
        if target_eid.is_none()
            && let Some(nc) = pk_col
            && pk_value.is_none()
        {
            return Err(SchemaError::BadValue(format!(
                "table '{}': a new row needs a value for its name column '{}' (rows without it are not rows)",
                self.table.name, nc.name
            )));
        }
        // #548: 名前のカードを最初に書く。 sync で書き込みが分かれて届いても、 受け手は名前より先に他のカードを受けない。 名前の
        // 列 → 残りの列の順に 2 回なめる (並べ直す Vec を insert のたびに作らない)。
        // #581: upsert が名前で当たった行には名前のカードを書き直さない (引いた値と同じ。 書き直すと名前の版数が上がり、 その
        // 名前になった時刻 = 行の作成が分からなくなる。 sync は束ねた行の切り離しを作成の時刻で決める)
        let name_hid = pk_col.map(|nc| nc.himo_id);
        let is_name = move |c: &&ColumnInner| Some(c.himo_id) == name_hid;
        // #715: 名前のカードは最後に set した値の 1 枚だけ書く (前の値を先に書くと、 lock していない名前が束の間この行に付く)
        let names = name_set.into_iter().filter(|_| target_eid.is_none());
        let resolved = names.chain(resolved.filter(move |(c, _)| !is_name(c)));

        let (eid, held) = match target_eid {
            Some(e) => (e, None),
            None => {
                // 0.7.0: 各 table 内の eid_range から払出。 entity_in は &self で
                // 動く (next_local は AtomicU32、 CAS で並行 safe)。
                // #970 (PR #977 の読み直し 4 の [9]): 場所の世代を書く gen.seg を伸ばせない (ディスクの空き) 断りは、 列を伸ばせない
                // 時と同じ `WriteRejected(Fault(DiskSpace))`
                // review038 の A1 (#1037): 払い出しは新しい行の lock を握って返す (握り直さずにその下で列を書く)
                eng.try_entity_in_row(&self.table.name).map_err(|(fault, e)| match fault {
                    Some(k) => SchemaError::WriteRejected(enchudb_engine::TieRejected::Fault(k)),
                    None => SchemaError::Internal(format!("entity_in({}) failed: {e}", self.table.name)),
                })?
            }
        };
        // table 識別は column 名 prefix (`emp.foo` himo) で行うので、
        // 個別 row への marker tie は不要。 query 側も marker cond なしで
        // 当該 table の column を持つ entity のみ取れる。

        // #206: 行の列を 1 回の書き込みとして書く (read_consistent に途中の組を見せない)。 当たった行は上で握った lock のまま、 新しい行は
        // 払い出しが握った lock のまま (予約の表の行は握って返らないので握る)
        let _row = match (target, held) {
            (Some((_, row)), _) => row,
            (None, Some(row)) => row,
            (None, None) => eng.write_row(eid),
        };
        if target_eid.is_some() {
            write_existing(eng, eid, resolved)?;
        } else {
            for (cd, v) in resolved {
                if let Err(e) = tie_value(eng, eid, cd, v) {
                    // #316: 新しい row を書きかけで残さない
                    eng.delete(eid);
                    return Err(e);
                }
            }
            drop(_row);
            if let Some(hid) = name_hid {
                eng.fold_after_local_name(eid, hid, received);
            }
        }
        Ok(eid)
    }
}

/// #701 / #797: upsert が名前で引いた行 `first` を握ってみたら、 消えていた / 別の名前になっていた。 引き直して、 生きていて
/// その名前の行を握って返す (無ければ None = 呼び手が新しい行を足す)。 呼び手は名前の lock を握っている。
///
/// 引き直しには出口がある: 確かめで外れた行は覚えて、 次に引いた時は飛ばす。 消えた行に名前の cell が残っている DB (0.37.4
/// 以前は消えた行への update が通って cell が残った) では、 名前で引く読みが生存を見ずにその行を返し続ける。 前は同じ行を握っては
/// 外れるのを、 名前の lock を握ったまま回り続けた (#797)。 外れた行がもう一度この名前の行になるには、 この名前の lock
/// (呼び手が握っている) が要る = 覚えた行を飛ばしてよい。 消えた行は 「無い」: 生きた行が他に無ければ None。
#[cold]
#[inline(never)]
fn relookup_named_row<'e>(
    eng: &'e Engine,
    named: &[(u16, u64); 1],
    first: EntityId,
    relookups: &std::sync::atomic::AtomicU64,
) -> Option<(EntityId, enchudb_engine::row_lock::RowWrite<'e>)> {
    relookups.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut rejected = vec![first];
    'lookup: loop {
        for found in eng.query_by_id64(named) {
            if rejected.contains(&found) {
                continue;
            }
            let row = eng.write_row(found);
            if eng.is_live(found) && eng.get_by_id(found, named[0].0) == Some(named[0].1) {
                return Some((found, row));
            }
            drop(row);
            relookups.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            rejected.push(found);
            continue 'lookup;
        }
        return None;
    }
}

// ─────────────────────────── LiveQuery ───────────────────────────

/// [`Query::subscribe`] の戻り値。 drop で購読解除。
///
/// engine を `Arc` で抱えているので `Database` を借用しない — struct に入れて持ち回れ、
/// 別 thread から poll してよい。
pub struct LiveQuery {
    /// engine の購読。 宣言された答え ([`Database::answer`]) は engine が持つ購読を指す (clone)。
    inner: Arc<enchudb_engine::LiveQuery>,
    eng: Arc<Engine>,
}

impl LiveQuery {
    /// 前回 poll からの差分。 初回は登録時点の全件が `added`。 removed → added の順に積めば
    /// 常にその時点の `find()` と一致する。 eid は `find()` と同じ形 (peer prefix 付き)。
    pub fn poll(&self) -> LiveDelta {
        self.inner.poll(&self.eng)
    }

    /// `pos` (前に受け取った版) から今までの差分と今の版 ([`enchudb_engine::LiveQuery::poll_since`])。 `pos` が今の版なら空。
    /// `Err(Truncated { from })` = `pos` から先を組めない (記録が始まる前の版 — 開き直した後に前の process の版を渡した時も、
    /// 記録の上限 (`Engine::set_answer_log_limit`) を越えて捨てた、 今の版より先): [`snapshot`](Self::snapshot) で今の全体と版を
    /// 取り直す。
    ///
    /// - 宣言された答え ([`Database::answer`]) は登録時 (開く時) から記録し、 `subscribe` の購読は最初の `poll_since` / `snapshot` から
    /// - 版は差分を記録するたびに +1、 開き直すと前より大きい始まりから (前の process の版は必ず `Truncated`)
    /// - `poll` / 束の poll で渡した差分も記録に残る (どの道で受けても `pos` からの差分は同じ)
    /// - 差分は row ごとに最初と最後の出入りで決める: 入って出た row は出ない、 出て入り直した row は removed と added の両方。
    ///   removed → added の順に積めば `pos` の時点の集合から今の集合になる
    /// - 版を [`Database::cursor_set`] で処理の書き込みの後に置けば、 開き直して続きから (`Truncated` なら全体から) 処理できる
    pub fn poll_since(&self, pos: u64) -> Result<(LiveDelta, u64), Truncated> {
        self.inner.poll_since(&self.eng, pos)
    }

    /// 今の結果全体 (eid 昇順) と今の版。 ここから [`poll_since`](Self::poll_since) を続けられる (この時点までの差分は渡した扱い =
    /// 次の `poll` も空から)。
    pub fn snapshot(&self) -> (Vec<EntityId>, u64) {
        self.inner.snapshot(&self.eng)
    }

    /// 今の件数 (`find()?.len()` と同じ)。
    pub fn count(&self) -> usize {
        self.inner.count(&self.eng)
    }

    /// `eid` が今の結果に含まれるか。
    pub fn contains(&self, eid: EntityId) -> bool {
        self.inner.contains(&self.eng, eid)
    }

    /// 今の結果全体 (eid 昇順)。 poll の状態は変えない。
    pub fn members(&self) -> Vec<EntityId> {
        self.inner.members(&self.eng)
    }

    /// `deck` (例: `table.where_eq("addr", "Tokyo").find()` で引いた束) のうち、 今の結果に入るもの (`deck` の順のまま)。
    /// カードごとに購読の記録を引くだけで、 条件の列は読まない (「addr = Tokyo かつ この購読」 を、 束 × 購読で答える)。
    /// poll の状態は変えない。
    pub fn members_in(&self, deck: &[EntityId]) -> Vec<EntityId> {
        self.inner.members_in(&self.eng, deck)
    }

    /// `order_by(..).limit(k)` の購読: 今の先頭 k 件を並びの順に (先頭が 1 位)。 他は `members` と同じ。
    pub fn ranked(&self) -> Vec<EntityId> {
        self.inner.ranked(&self.eng)
    }

    /// 未 poll の変化がありうるか (false なら `poll` は空)。 評価しないので軽い。
    pub fn is_dirty(&self) -> bool {
        self.inner.is_dirty()
    }

    /// engine 内で一意な購読 id ([`LiveGroup::poll`] の差分の宛先)。
    pub fn id(&self) -> u64 {
        self.inner.id()
    }

    /// engine 層の購読 (ablation 用の hidden API などに降りる時)。
    pub fn engine_query(&self) -> &enchudb_engine::LiveQuery {
        &self.inner
    }
}

impl std::fmt::Debug for LiveQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

/// group 1 つの (値, 件数, 合計) ([`LiveCounts::poll_since`] / [`LiveCounts::snapshot`]、 合計しない購読では合計は 0)。
pub type GroupSums = (Value, u64, i128);

/// [`Query::subscribe_counts`] の戻り値。 group の値ごとの件数を購読する。 drop で購読解除、
/// `Database` を借用しない。
pub struct LiveCounts {
    /// engine の購読。 宣言された答え ([`Database::answer`]) は engine が持つ購読を指す (clone)。
    inner: Arc<enchudb_engine::LiveCounts>,
    eng: Arc<Engine>,
    ty: ColumnType,
    /// 合計の列が BigInt (engine の合計を元の値に戻す)。
    sum_big: bool,
}

impl LiveCounts {
    // engine の group の値は u64。 schema の列 (Number / Ref / Tag / Leaf) の値は u32 に収まる
    fn value(&self, v: u64) -> Value {
        match self.ty {
            ColumnType::Number => Value::Number(v as i64),
            ColumnType::BigInt => Value::Number(big_val(v)),
            ColumnType::Ref => Value::Ref(self.eng.ref_eid(v)),
            ColumnType::Tag | ColumnType::Leaf => Value::Text(String::from_utf8_lossy(self.eng.vocab_text(v as u32)).into_owned()),
        }
    }

    fn raw(&self, v: &Value) -> Option<u64> {
        match (self.ty, v) {
            (ColumnType::Number, Value::Number(n)) => u32::try_from(*n).ok().map(u64::from),
            (ColumnType::BigInt, Value::Number(n)) => big_raw(*n),
            (ColumnType::Ref, Value::Ref(e)) => Some(self.eng.ref_value(*e)),
            (ColumnType::Tag, Value::Text(t)) => self.eng.vocab_id(t).map(u64::from),
            _ => None,
        }
    }

    /// engine の合計を元の値の合計に。 BigInt は 1 件ごとに `v + 2^63` で載っているので、 値を足した件数
    /// (`summed`) × 2^63 を引く。
    fn sum_of(&self, a: enchudb_engine::Agg) -> i128 {
        if self.sum_big {
            a.sum as i128 - ((a.summed as i128) << 63)
        } else {
            a.sum as i128
        }
    }

    /// 前回 poll から件数が変わった group と今の件数 (0 = その group の row が居なくなった)。
    /// 値で上書きして積めば常に今の件数。 初回は登録時点の全 group。 並びは値の内部表現の順。
    pub fn poll(&self) -> Vec<(Value, u64)> {
        self.poll_raw().into_iter().map(|(v, n, _)| (v, n)).collect()
    }

    /// engine の報告のうち、 (件数, 合計) が最後に渡したものと違う group だけ (件数 0 = 消えた)。 engine は 「合計に足した件数」
    /// (`Agg::summed`) が動いただけの group も報告する (値 0 ↔ 値なし) が、 ここから見える (件数, 合計) が同じなら渡さない。
    ///
    /// #703: 最後に渡した値は engine の購読に置く (`enchudb_engine::LiveCounts::handed`、 購読ごとに 1 つ)。 前はこの wrapper
    /// ごとに持ち、 [`Database::answer`] で取り直した wrapper は空から始まったので、 group が消えた報告 (件数 0) を 「渡して
    /// いない group」 として捨て、 別の wrapper が渡した後で元の値に戻った報告も 「変わっていない」 として捨てた (engine の
    /// 購読は渡した扱い = どの handle にも二度と来ない)。 表の lock は poll の間握る = 並んだ handle の poll は 1 本ずつ
    fn poll_raw(&self) -> Vec<(Value, u64, i128)> {
        let mut last = self.inner.handed();
        let mut out = Vec::new();
        for (v, a) in self.inner.poll_sums(&self.eng) {
            let now = (a.count, self.sum_of(a));
            let changed = if a.count == 0 { last.remove(&v).is_some() } else { last.insert(v, now) != Some(now) };
            if changed {
                out.push((self.value(v), now.0, now.1));
            }
        }
        out
    }

    /// `poll` の、 件数と合計の両方を返す版 ([`Query::subscribe_sums`] の購読。 件数か合計が動いた
    /// group、 件数 0 = group が消えた)。 `poll` と報告状態を共有する。 合計しない購読では合計は 0。
    pub fn poll_sums(&self) -> Vec<(Value, u64, i128)> {
        self.poll_raw()
    }

    /// `pos` (前に受け取った版) から今までに件数か合計が動いた group と今の (件数, 合計)、 今の版 (件数 0 = group が消えた、
    /// 合計しない購読では合計は 0)。 値で上書きすれば `pos` の時点の表から今の表になる (動いて戻った group も届く)。
    /// `Truncated` と記録の決まりは [`LiveQuery::poll_since`] と同じ ([`snapshot`](Self::snapshot) で取り直す)。
    pub fn poll_since(&self, pos: u64) -> Result<(Vec<GroupSums>, u64), Truncated> {
        let (gs, version) = self.inner.poll_since(&self.eng, pos)?;
        let mut last = self.inner.handed();
        let out = gs
            .into_iter()
            .map(|(v, a)| {
                let now = (a.count, self.sum_of(a));
                if a.count == 0 {
                    last.remove(&v);
                } else {
                    last.insert(v, now);
                }
                (self.value(v), now.0, now.1)
            })
            .collect();
        Ok((out, version))
    }

    /// 今の全 group と (件数, 合計) と今の版。 ここから [`poll_since`](Self::poll_since) を続けられる (この時点までの差分は
    /// 渡した扱い = 次の `poll` も空から)。
    pub fn snapshot(&self) -> (Vec<GroupSums>, u64) {
        let (gs, version) = self.inner.snapshot(&self.eng);
        let mut last = self.inner.handed();
        last.clear();
        let out = gs
            .into_iter()
            .map(|(v, a)| {
                let now = (a.count, self.sum_of(a));
                if a.count != 0 {
                    last.insert(v, now);
                }
                (self.value(v), now.0, now.1)
            })
            .collect();
        (out, version)
    }

    /// group `value` の今の合計 ([`Query::subscribe_sums`] の購読)。
    pub fn get_sum(&self, value: &Value) -> i128 {
        self.raw(value).map_or(0, |v| self.sum_of(self.inner.get_agg(&self.eng, v)))
    }

    /// 今の全 group と件数・合計。
    pub fn all_sums(&self) -> Vec<(Value, u64, i128)> {
        self.inner.all_sums(&self.eng).into_iter().map(|(v, a)| (self.value(v), a.count, self.sum_of(a))).collect()
    }

    /// group `value` の今の件数。
    pub fn get(&self, value: &Value) -> u64 {
        self.raw(value).map_or(0, |v| self.inner.get(&self.eng, v))
    }

    /// 今の全 group と件数。
    pub fn all(&self) -> Vec<(Value, u64)> {
        self.inner.all(&self.eng).into_iter().map(|(v, n)| (self.value(v), n)).collect()
    }

    /// 全 group の件数の和 (= 条件に当てはまり、 group の列に値のある row の数)。
    pub fn total(&self) -> usize {
        self.inner.total(&self.eng)
    }

    /// engine 内で一意な購読 id。
    pub fn id(&self) -> u64 {
        self.inner.id()
    }
}

impl std::fmt::Debug for LiveCounts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

/// [`LiveHaving::poll`] の戻り値。 件数が閾値をまたいだ group の値。
#[derive(Debug, Clone, PartialEq, Default)]
pub struct HavingDelta {
    /// 件数が閾値以上になった group。
    pub added: Vec<Value>,
    /// 件数が閾値未満になった group (0 件になったものも)。 適用順は removed → added。
    pub removed: Vec<Value>,
}

/// [`Query::subscribe_having`] の戻り値。 件数が閾値以上の group の集合を購読する (live の `GROUP BY col
/// HAVING COUNT(*) >= n`)。 drop で購読解除、 `Database` を借用しない。
pub struct LiveHaving {
    counts: LiveCounts,
    th: HavingTh,
    /// 閾値以上として報告済みの group (engine の値)。
    have: std::sync::Mutex<std::collections::BTreeSet<u64>>,
}

/// [`LiveHaving`] の閾値。
#[derive(Clone, Copy, Debug)]
enum HavingTh {
    Count(u64),
    /// 件数が 1 以上で和が閾値以上。
    Sum(i128),
}

impl LiveHaving {
    fn holds(&self, a: enchudb_engine::Agg) -> bool {
        match self.th {
            HavingTh::Count(min) => a.count >= min,
            HavingTh::Sum(min) => a.count > 0 && self.counts.sum_of(a) >= min,
        }
    }

    /// 前回 poll から件数が閾値をまたいだ group。 初回は登録時点で閾値以上の全 group が `added`。
    /// 積分した集合 = 今閾値以上の group。 書き込み 1 回あたりのコストは group の数によらない。
    pub fn poll(&self) -> HavingDelta {
        let mut have = self.have.lock().unwrap_or_else(|p| p.into_inner());
        let mut d = HavingDelta::default();
        for (g, a) in self.counts.inner.poll_sums(&self.counts.eng) {
            let now = self.holds(a);
            if now && have.insert(g) {
                d.added.push(self.counts.value(g));
            } else if !now && have.remove(&g) {
                d.removed.push(self.counts.value(g));
            }
        }
        d
    }

    /// 今件数が閾値以上の group。
    pub fn groups(&self) -> Vec<Value> {
        self.counts.inner.all_sums(&self.counts.eng).into_iter().filter(|&(_, a)| self.holds(a)).map(|(g, _)| self.counts.value(g)).collect()
    }

    /// group `value` の今の件数 (閾値未満でも)。
    pub fn count(&self, value: &Value) -> u64 {
        self.counts.get(value)
    }

    /// engine 内で一意な購読 id。
    pub fn id(&self) -> u64 {
        self.counts.id()
    }
}

impl std::fmt::Debug for LiveHaving {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveHaving").field("th", &self.th).field("counts", &self.counts).finish()
    }
}

/// 購読の束 ([`Database::live_group`])。 束を drop しても購読はそのまま (差分は各購読の `poll` で受け取れ、
/// 他の束に入れ直してもよい)。
/// [`Database::answer`] の戻り値: 宣言された答えの購読 (形は宣言した時のもの)。
pub enum Answer {
    /// 集合 / 上位 k 件 ([`Query::answer`])。
    Query(LiveQuery),
    /// group ごとの件数 / 合計 ([`Query::answer_counts`] / [`Query::answer_sums`])。
    Counts(LiveCounts),
}

impl Answer {
    /// 集合 / 上位 k 件の購読なら取り出す。
    pub fn into_query(self) -> Option<LiveQuery> {
        match self {
            Answer::Query(q) => Some(q),
            Answer::Counts(_) => None,
        }
    }

    /// 件数 / 合計の購読なら取り出す。
    pub fn into_counts(self) -> Option<LiveCounts> {
        match self {
            Answer::Counts(c) => Some(c),
            Answer::Query(_) => None,
        }
    }
}

pub struct LiveGroup {
    inner: enchudb_engine::LiveGroup,
    eng: Arc<Engine>,
}

impl LiveGroup {
    /// 購読をこの束に入れる (購読は 1 つの束にしか入らない、 後から入れた束に移る)。
    pub fn add(&self, q: &LiveQuery) {
        self.inner.add(&q.inner);
    }

    /// 会社単位の購読を入れる (差分は group の eid)。
    pub fn add_grouped(&self, q: &GroupedLiveQuery) {
        self.inner.add_grouped(&q.inner);
    }

    /// 束の購読のうち、 前回から出入りのあったものの差分 (`(LiveQuery::id, 差分)`、 id 昇順)。 各購読の
    /// `poll` と報告状態を共有するので、 同じ差分はどちらか一方にだけ届く。
    pub fn poll(&self) -> Vec<(u64, LiveDelta)> {
        self.inner.poll(&self.eng)
    }
}

impl std::fmt::Debug for LiveGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

/// [`Query::subscribe_grouped`] の戻り値。 結果を ref の先の row (group) 単位で持つ購読。
/// drop で購読解除、 `Database` を借用しない。
pub struct GroupedLiveQuery {
    inner: enchudb_engine::GroupedLiveQuery,
    eng: Arc<Engine>,
}

impl GroupedLiveQuery {
    /// 前回 poll からの group (ref の先の row) の差分。 初回は登録時点の全 group が `added`。
    pub fn poll(&self) -> LiveDelta {
        self.inner.poll(&self.eng)
    }

    /// 今条件を満たす group (eid 昇順)。
    pub fn groups(&self) -> Vec<EntityId> {
        self.inner.groups(&self.eng)
    }

    /// `group` を指していて、 根の table への条件も満たす row (eid 昇順)。 いつ引いても今の中身。
    pub fn members(&self, group: EntityId) -> Vec<EntityId> {
        self.inner.members(&self.eng, group)
    }

    /// 複数の group の [`members`](Self::members) をまとめて引く (返り値は `groups` と同じ並び)。 group が
    /// 多い時 (poll の `added` をまとめて引く時など) は 1 つずつ引くより速い。
    pub fn members_many(&self, groups: &[EntityId]) -> Vec<Vec<EntityId>> {
        self.inner.members_many(&self.eng, groups)
    }

    /// `group` の [`members`](Self::members) の数 (列は作らない)。 今条件を満たさない group は 0。
    pub fn count_in(&self, group: EntityId) -> usize {
        self.inner.count_in(&self.eng, group)
    }

    /// 平らにした結果の件数 (= 同じ条件の `find()?.len()`)。
    pub fn count(&self) -> usize {
        self.inner.count(&self.eng)
    }

    /// 平らにした結果全体 (= 同じ条件の `find()`)。
    pub fn flatten(&self) -> Vec<EntityId> {
        self.inner.flatten(&self.eng)
    }

    /// 未 poll の group の変化がありうるか。
    pub fn is_dirty(&self) -> bool {
        self.inner.is_dirty()
    }

    /// engine 内で一意な購読 id ([`LiveGroup::poll`] の差分の宛先。 差分は group の eid)。
    pub fn id(&self) -> u64 {
        self.inner.id()
    }
}

impl std::fmt::Debug for GroupedLiveQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

/// [`Query::subscribe_touched`] の戻り値。 group (ref の先の row) の出入りに加えて、 根の列が書かれた row (見直す場所) を
/// 返す購読。 drop で購読解除、 `Database` を借用しない。
pub struct TouchedLiveQuery {
    inner: enchudb_engine::TouchedLiveQuery,
    eng: Arc<Engine>,
}

impl TouchedLiveQuery {
    /// 前回 poll からの group の出入りと、 根の列 (ref の列と、 dotted でない条件の列) が書かれた row。 初回は登録時点の
    /// 全 group が `added`。 `touched` の row は [`group_of`](Self::group_of) で引き直す (答えに入ったかどうかは判定していない)。
    pub fn poll(&self) -> TouchedDelta {
        self.inner.poll(&self.eng)
    }

    /// row が今答えに居るなら、 その group。 居なければ None (消された row も None)。
    pub fn group_of(&self, row: EntityId) -> Option<EntityId> {
        self.inner.group_of(&self.eng, row)
    }

    /// row が今答えに居るか。
    pub fn contains(&self, row: EntityId) -> bool {
        self.inner.contains(&self.eng, row)
    }

    /// 今条件を満たす group (eid 昇順)。
    pub fn groups(&self) -> Vec<EntityId> {
        self.inner.groups(&self.eng)
    }

    /// [`GroupedLiveQuery::members`] と同じ。
    pub fn members(&self, group: EntityId) -> Vec<EntityId> {
        self.inner.members(&self.eng, group)
    }

    /// [`GroupedLiveQuery::members_many`] と同じ。
    pub fn members_many(&self, groups: &[EntityId]) -> Vec<Vec<EntityId>> {
        self.inner.members_many(&self.eng, groups)
    }

    /// [`GroupedLiveQuery::count_in`] と同じ。
    pub fn count_in(&self, group: EntityId) -> usize {
        self.inner.count_in(&self.eng, group)
    }

    /// 平らにした結果の件数 (= 同じ条件の `find()?.len()`)。
    pub fn count(&self) -> usize {
        self.inner.count(&self.eng)
    }

    /// 平らにした結果全体 (= 同じ条件の `find()`)。
    pub fn flatten(&self) -> Vec<EntityId> {
        self.inner.flatten(&self.eng)
    }

    /// 未 poll の group の出入りか見直しがありうるか。
    pub fn is_dirty(&self) -> bool {
        self.inner.is_dirty()
    }

    /// engine 内で一意な購読 id。
    pub fn id(&self) -> u64 {
        self.inner.id()
    }
}

impl std::fmt::Debug for TouchedLiveQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

// ─────────────────────────── JOIN (組) ───────────────────────────

enum JoinOn {
    /// 左の ref 列が右の row を指す。
    Ref(String),
    /// 左の列 (ref の先でもよい) と右の列の値が等しい。
    Eq(String, String),
    /// 左の列 (ref の先でもよい) の値が右の 2 つの列の値の間 (両端を含む)。
    Range(String, String, String),
}

/// [`Query::join_ref`] / [`Query::join_eq`] の戻り値。 2 つの table の row の組を引く / 購読する。
pub struct JoinQuery<'a> {
    left: Query<'a>,
    right: Query<'a>,
    on: JoinOn,
}

/// [`LiveJoin::poll`] の戻り値。 前回 poll からの組の差分 (**順不同**、 同じ組は各リストに高々 1 回)。 適用順は
/// removed → added。 同じ組が両方に居たら 「消えて、 別物として入り直した」 (削除された row の eid が使い回された)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PairDelta {
    pub added: Vec<(EntityId, EntityId)>,
    pub removed: Vec<(EntityId, EntityId)>,
}

/// 組の計画: 左右の engine の条件と鍵。
enum JoinPlan {
    /// ref で結ぶ: 左の条件 + 右の条件を ref の先に置いたもの、 鍵 = ref 列。 `right` = 右の table の全 row (row の作り直しを
    /// 見るだけ。 右の条件で購読すると右の列の書き換えのたびに評価が走る)。
    Ref { preds: Vec<enchudb_engine::LivePred>, via: u16, right: Vec<enchudb_engine::LivePred> },
    /// 値で結ぶ: 左の条件と鍵 (ref の道 + 列)、 右の条件と鍵の列。
    Eq { left: Vec<enchudb_engine::LivePred>, path: Vec<u16>, left_key: u16, right: Vec<enchudb_engine::LivePred>, right_key: u16 },
    /// 範囲で結ぶ: 左の条件と値 (ref の道 + 列)、 右の条件と始点 / 終点の列。
    Range { left: Vec<enchudb_engine::LivePred>, path: Vec<u16>, left_key: u16, right: Vec<enchudb_engine::LivePred>, lo: u16, hi: u16 },
}

impl<'a> JoinQuery<'a> {
    /// 左右の条件を engine の条件に写す。 `None` = 常に 0 組 (未知の値の where_eq など)。
    fn plan(self) -> Result<Option<JoinPlan>, SchemaError> {
        let bad = |m: String| Err(SchemaError::BadValue(m));
        if self.left.limit.is_some() || self.right.limit.is_some() || self.left.order.is_some() || self.right.order.is_some() {
            return bad("join: limit / order_by are not supported".into());
        }
        match &self.on {
            JoinOn::Ref(col) => {
                let cd = self.left.table.col(col).cloned();
                let points = cd.as_ref().is_some_and(|c| c.ty == ColumnType::Ref)
                    && self.left.table.relations.iter().any(|r| {
                        r.from_col.eq_ignore_ascii_case(col) && r.to_table.eq_ignore_ascii_case(&self.right.table.name)
                    });
                let Some(cd) = cd.filter(|_| points) else {
                    return bad(format!("join_ref: {col} is not a ref column of {} pointing to {}", self.left.table.name, self.right.table.name));
                };
                let all = Query::new(self.right.db, self.right.table);
                let (Some(mut l), Some(r), Some(rows)) = (self.left.live_preds()?, self.right.live_preds()?, all.live_preds()?) else { return Ok(None) };
                l.extend(r.into_iter().map(|p| enchudb_engine::LivePred::Via { path: vec![cd.himo_id], pred: Box::new(p) }));
                Ok(Some(JoinPlan::Ref { preds: l, via: cd.himo_id, right: rows }))
            }
            JoinOn::Eq(my, their) => {
                let Some((path, mine)) = self.left.resolve_col(my) else { return bad(format!("join_eq: unknown column {my}")) };
                let Some(theirs) = self.right.table.col(their).cloned() else { return bad(format!("join_eq: unknown column {their}")) };
                if mine.ty != theirs.ty || matches!(mine.ty, ColumnType::Leaf | ColumnType::Ref) {
                    return bad(format!("join_eq: {my} ({:?}) and {their} ({:?}) must have the same Tag / Number / BigInt type", mine.ty, theirs.ty));
                }
                let (Some(l), Some(r)) = (self.left.live_preds()?, self.right.live_preds()?) else { return Ok(None) };
                Ok(Some(JoinPlan::Eq { left: l, path, left_key: mine.himo_id, right: r, right_key: theirs.himo_id }))
            }
            JoinOn::Range(my, lo, hi) => {
                let Some((path, mine)) = self.left.resolve_col(my) else { return bad(format!("join_range: unknown column {my}")) };
                let (Some(lo), Some(hi)) = (self.right.table.col(lo).cloned(), self.right.table.col(hi).cloned()) else {
                    return bad(format!("join_range: unknown column {lo} / {hi} of {}", self.right.table.name));
                };
                if !matches!(mine.ty, ColumnType::Number | ColumnType::BigInt) || lo.ty != mine.ty || hi.ty != mine.ty {
                    return bad(format!("join_range: {my} and the range columns must all be Number or all be BigInt"));
                }
                let (Some(l), Some(r)) = (self.left.live_preds()?, self.right.live_preds()?) else { return Ok(None) };
                Ok(Some(JoinPlan::Range { left: l, path, left_key: mine.himo_id, right: r, lo: lo.himo_id, hi: hi.himo_id }))
            }
        }
    }

    /// この組の table `from` の row と、 その ref 列 `ref_col` が指す `other` の row をさらにつなぐ (3 つ以上の table の
    /// 組、 [`MultiJoin`])。 `from` は組に居る table の名前。
    ///
    /// ```ignore
    /// // (投稿, 作者, 作者の会社, 会社の街の開いた店)
    /// let q = posts.all()
    ///     .join_ref("author", users.all())
    ///     .then_ref("users", "company", companies.all())
    ///     .then_eq("companies", "city", shops.where_eq("open", 1i64), "city");
    /// ```
    pub fn then_ref(self, from: &str, ref_col: &str, other: Query<'a>) -> MultiJoin<'a> {
        MultiJoin::from_pair(self).then_ref(from, ref_col, other)
    }

    /// この組の table `from` の row の列 `my_col` (ref の先でもよい) と、 `other` の列 `their_col` の値が等しい row を
    /// さらにつなぐ ([`MultiJoin`])。
    pub fn then_eq(self, from: &str, my_col: &str, other: Query<'a>, their_col: &str) -> MultiJoin<'a> {
        MultiJoin::from_pair(self).then_eq(from, my_col, other, their_col)
    }

    /// 組を列 `col` の値ごとに数えた件数を購読する (live の `SELECT col, COUNT(*) FROM a JOIN b .. GROUP BY col`)。
    /// 戻り値の API は [`LiveCounts`] と同じ (`poll` / `get` / `all` …)。
    ///
    /// ```ignore
    /// // 公開済みの投稿の数を作者の街ごとに (ref の組は左の列で、 右の列も ref をたどって書ける)
    /// let by_city = posts.where_eq("published", 1i64).join_ref("author", users.all()).subscribe_counts("author.city")?;
    /// // 住人 × 開いた店の組の数を街ごとに (値の組は結ぶ列でだけ group にできる)
    /// let per_city = users.all().join_eq("city", shops.where_eq("open", 1i64), "city").subscribe_counts("city")?;
    /// ```
    ///
    /// - `join_ref` の組: `col` は左の table の列 (`"author.city"` のように ref をたどってもよい)。 組は左の row と
    ///   1 対 1 なので、 左の row を数える集計の購読と同じコスト
    /// - `join_eq` の組: `col` は結ぶ左の列 (`my_col`) だけ。 件数は鍵ごとの 「左の数 × 右の数」
    pub fn subscribe_counts(self, col: &str) -> Result<LiveJoinCounts, SchemaError> {
        self.subscribe_agg(col, None)
    }

    /// [`subscribe_counts`](Self::subscribe_counts) に加えて組ごとの列 `sum_col` の値の和も持つ (`SUM(sum_col)`)。
    ///
    /// - `join_ref`: `sum_col` は左の table の Number / BigInt 列
    /// - `join_eq`: `sum_col` は左の table の列、 右の列は `"{右の table}.{列}"` (`"shops.rev"`)。 和は鍵ごとに
    ///   「左の和 × 右の数」 / 「左の数 × 右の和」
    pub fn subscribe_sums(self, col: &str, sum_col: &str) -> Result<LiveJoinCounts, SchemaError> {
        self.subscribe_agg(col, Some(sum_col))
    }

    fn subscribe_agg(self, col: &str, sum_col: Option<&str>) -> Result<LiveJoinCounts, SchemaError> {
        let bad = |m: String| SchemaError::BadValue(m);
        let io = |e: std::io::Error| SchemaError::BadValue(e.to_string());
        let eng = self.left.db.arc_engine();
        let num = |t: &TableInner, c: &str| t.col(c).filter(|c| matches!(c.ty, ColumnType::Number | ColumnType::BigInt)).cloned();
        match &self.on {
            JoinOn::Ref(_) => {
                let (path, cd) = self.left.resolve_col(col).ok_or_else(|| bad(format!("join subscribe_counts: unknown column {col}")))?;
                if cd.ty == ColumnType::Leaf {
                    return Err(bad("join subscribe_counts: cannot group by a Leaf column".into()));
                }
                let sum = match sum_col {
                    Some(sc) => Some(num(self.left.table, sc).ok_or_else(|| {
                        bad(format!("join subscribe_sums: {sc} is not a Number / BigInt column of {}", self.left.table.name))
                    })?),
                    None => None,
                };
                let Some(JoinPlan::Ref { preds, .. }) = self.plan()? else {
                    return Err(bad("join subscribe_counts: the join never matches (unknown value)".into()));
                };
                let inner = match &sum {
                    Some(s) => eng.subscribe_sums(preds, path, cd.himo_id, s.himo_id),
                    None => eng.subscribe_counts(preds, path, cd.himo_id),
                }
                .map_err(io)?;
                let sum_big = sum.is_some_and(|s| s.ty == ColumnType::BigInt);
                Ok(LiveJoinCounts(JoinCounts::Rows(LiveCounts { inner: Arc::new(inner), eng, ty: cd.ty, sum_big })))
            }
            JoinOn::Range(..) => Err(bad("join subscribe_counts: not supported for join_range yet".into())),
            JoinOn::Eq(my, _) => {
                if !col.eq_ignore_ascii_case(my) {
                    return Err(bad(format!("join subscribe_counts: a join_eq groups only by its join column {my}")));
                }
                let right_name = self.right.table.name.clone();
                // 和の列: "{右の table}.{列}" は右、 他は左
                let side = match sum_col {
                    None => None,
                    Some(sc) => match sc.split_once('.').filter(|(t, _)| t.eq_ignore_ascii_case(&right_name)) {
                        Some((_, c)) => Some((true, num(self.right.table, c).ok_or_else(|| bad(format!("join subscribe_sums: {sc} is not a Number / BigInt column")))?)),
                        None => Some((false, num(self.left.table, sc).ok_or_else(|| bad(format!("join subscribe_sums: {sc} is not a Number / BigInt column")))?)),
                    },
                };
                let ty = self.left.resolve_col(my).map(|(_, c)| c.ty).ok_or_else(|| bad(format!("join_eq: unknown column {my}")))?;
                let Some(JoinPlan::Eq { left, path, left_key, right, right_key }) = self.plan()? else {
                    return Err(bad("join subscribe_counts: the join never matches (unknown value)".into()));
                };
                let counts = |preds, path, key, sum: Option<&ColumnInner>| -> Result<LiveCounts, SchemaError> {
                    let inner = match sum {
                        Some(s) => eng.subscribe_sums(preds, path, key, s.himo_id),
                        None => eng.subscribe_counts(preds, path, key),
                    }
                    .map_err(io)?;
                    let sum_big = sum.is_some_and(|s| s.ty == ColumnType::BigInt);
                    Ok(LiveCounts { inner: Arc::new(inner), eng: eng.clone(), ty, sum_big })
                };
                let lsum = side.as_ref().filter(|s| !s.0).map(|s| &s.1);
                let rsum = side.as_ref().filter(|s| s.0).map(|s| &s.1);
                Ok(LiveJoinCounts(JoinCounts::Product {
                    left: counts(left, path, left_key, lsum)?,
                    right: counts(right, Vec::new(), right_key, rsum)?,
                    sum_right: side.as_ref().map(|s| s.0),
                    last: Default::default(),
                }))
            }
        }
    }

    /// 今の組 (昇順)。
    pub fn find(self) -> Result<Vec<(EntityId, EntityId)>, SchemaError> {
        let eng = self.left.db.arc_engine();
        let Some(plan) = self.plan()? else { return Ok(Vec::new()) };
        let io = |e: std::io::Error| SchemaError::BadValue(e.to_string());
        // entity の鍵 (ref の道をたどった先の列の値)
        let key = |e: EntityId, path: &[u16], h: u16| -> Option<u64> {
            let mut cur = e;
            for &p in path {
                cur = eng.ref_eid(eng.get_by_id(cur, p)?);
            }
            eng.get_by_id(cur, h)
        };
        let mut out = Vec::new();
        match plan {
            JoinPlan::Ref { preds, via, .. } => {
                for a in eng.find_by(preds).map_err(io)? {
                    if let Some(k) = key(a, &[], via) {
                        out.push((a, eng.ref_eid(k)));
                    }
                }
            }
            JoinPlan::Eq { left, path, left_key, right, right_key } => {
                let mut by_key: std::collections::BTreeMap<u64, Vec<EntityId>> = std::collections::BTreeMap::new();
                for b in eng.find_by(right).map_err(io)? {
                    if let Some(k) = key(b, &[], right_key) {
                        by_key.entry(k).or_default().push(b);
                    }
                }
                for a in eng.find_by(left).map_err(io)? {
                    if let Some(bs) = key(a, &path, left_key).and_then(|k| by_key.get(&k)) {
                        out.extend(bs.iter().map(|&b| (a, b)));
                    }
                }
            }
            JoinPlan::Range { left, path, left_key, right, lo, hi } => {
                let mut points: Vec<(u64, EntityId)> =
                    eng.find_by(left).map_err(io)?.into_iter().filter_map(|a| key(a, &path, left_key).map(|v| (v, a))).collect();
                points.sort_unstable();
                for b in eng.find_by(right).map_err(io)? {
                    if let (Some(l), Some(h)) = (key(b, &[], lo), key(b, &[], hi)) {
                        let from = points.partition_point(|p| p.0 < l);
                        out.extend(points[from..].iter().take_while(|p| p.0 <= h).map(|p| (p.1, b)));
                    }
                }
            }
        }
        out.sort_unstable();
        Ok(out)
    }

    /// 今の組の数。
    pub fn count(self) -> Result<usize, SchemaError> {
        Ok(self.find()?.len())
    }

    /// 組を購読する。 初回 poll は登録時点の全部の組が `added`。 どちらの table の row の出入り・結ぶ列の
    /// 書き換え (ref の付け替え、 ref の先の値の変化も) でも届く。 drop で購読解除、 `Database` を借用しない。
    pub fn subscribe(self) -> Result<LiveJoin, SchemaError> {
        let eng = self.left.db.arc_engine();
        let io = |e: std::io::Error| SchemaError::BadValue(e.to_string());
        let inner = match self.plan()? {
            None => JoinLive::Empty,
            Some(JoinPlan::Ref { preds, via, right }) => {
                JoinLive::Ref { left: eng.subscribe_keyed(preds, Vec::new(), via).map_err(io)?, right: eng.subscribe(right).map_err(io)?, via }
            }
            Some(JoinPlan::Eq { left, path, left_key, right, right_key }) => JoinLive::Eq {
                left: eng.subscribe_keyed(left, path, left_key).map_err(io)?,
                right: eng.subscribe_keyed(right, Vec::new(), right_key).map_err(io)?,
                state: Default::default(),
            },
            Some(JoinPlan::Range { left, path, left_key, right, lo, hi }) => JoinLive::Range {
                left: eng.subscribe_keyed(left, path, left_key).map_err(io)?,
                lo: eng.subscribe_keyed(right.clone(), Vec::new(), lo).map_err(io)?,
                hi: eng.subscribe_keyed(right, Vec::new(), hi).map_err(io)?,
                state: Default::default(),
            },
        };
        Ok(LiveJoin { inner, eng })
    }
}

/// 値で結ぶ組の、 鍵ごとの左右の row (最後に渡した組の元)。
#[derive(Default)]
struct Buckets {
    left: std::collections::BTreeMap<u64, std::collections::BTreeSet<EntityId>>,
    right: std::collections::BTreeMap<u64, std::collections::BTreeSet<EntityId>>,
}

enum JoinLive {
    Empty,
    /// 左の鍵付きの購読 (鍵 = ref 列)、 右の table の全 row の購読 (作り直しを見るだけ)、 ref 列。
    Ref { left: enchudb_engine::LiveKeyed, right: enchudb_engine::LiveQuery, via: u16 },
    Eq { left: enchudb_engine::LiveKeyed, right: enchudb_engine::LiveKeyed, state: std::sync::Mutex<Buckets> },
    /// LAG: group の鍵付きの購読 (None = group なし)、 並びの鍵付きの購読。
    Lag { part: Option<enchudb_engine::LiveKeyed>, order: enchudb_engine::LiveKeyed, state: std::sync::Mutex<LagState> },
    /// 左の値の鍵付きの購読、 右の始点 / 終点の鍵付きの購読。
    Range { left: enchudb_engine::LiveKeyed, lo: enchudb_engine::LiveKeyed, hi: enchudb_engine::LiveKeyed, state: std::sync::Mutex<RangeState> },
}

/// 範囲で結ぶ組の区間の索引。 区間 `[lo, hi]` を長さの桁 (`hi - lo` の 2 進の桁数) ごとに、 始点の順に持つ。 値 v を
/// 含む区間は、 桁 c の区間なら始点が `[v - (2^c - 1), v]` に居るので、 桁ごとに 1 回の範囲引きで見つかる
/// (範囲に居て v に届かない区間は、 その桁の中で始点が v の手前 2^(c-1) 以内の短いものだけ)。
#[derive(Default)]
struct Intervals {
    /// 桁ごとの (始点, row, 終点)
    by_len: Vec<std::collections::BTreeSet<(u64, EntityId, u64)>>,
}

impl Intervals {
    fn class(lo: u64, hi: u64) -> usize {
        (u64::BITS - (hi - lo).leading_zeros()) as usize
    }

    fn insert(&mut self, r: EntityId, lo: u64, hi: u64) {
        let c = Self::class(lo, hi);
        if self.by_len.len() <= c {
            self.by_len.resize_with(c + 1, Default::default);
        }
        self.by_len[c].insert((lo, r, hi));
    }

    fn remove(&mut self, r: EntityId, lo: u64, hi: u64) {
        if let Some(s) = self.by_len.get_mut(Self::class(lo, hi)) {
            s.remove(&(lo, r, hi));
        }
    }

    /// v を含む区間 (row, 始点, 終点)。
    fn stab(&self, v: u64, mut f: impl FnMut(EntityId, u64, u64)) {
        for (c, s) in self.by_len.iter().enumerate() {
            if s.is_empty() {
                continue;
            }
            let span = if c == 0 { 0 } else { (1u64 << (c - 1).min(63)).saturating_mul(2) - 1 };
            for &(lo, r, hi) in s.range((v.saturating_sub(span), 0, 0)..=(v, EntityId::MAX, u64::MAX)) {
                if hi >= v {
                    f(r, lo, hi);
                }
            }
        }
    }
}

/// 右の row の区間の変化: (旧区間, 新区間, 作り直したか)。 区間は (始点, 終点)、 None = 組にならない。
type IvChange = (Option<(u64, u64)>, Option<(u64, u64)>, bool);

/// 範囲で結ぶ組の状態 (最後に渡した組の元)。
#[derive(Default)]
struct RangeState {
    /// 左の (値, row)
    points: std::collections::BTreeSet<(u64, EntityId)>,
    ivs: Intervals,
}

/// 始点 / 終点から区間 (始点 > 終点 / 値の無い row は None)。
fn interval(lo: Option<u64>, hi: Option<u64>) -> Option<(u64, u64)> {
    match (lo, hi) {
        (Some(lo), Some(hi)) if lo <= hi => Some((lo, hi)),
        _ => None,
    }
}

impl RangeState {

    /// 差分を当てて組の差分を返す。 抜く側は抜く前の相手と、 足す側は足した後の相手と組む (同じ組を 2 度数えない):
    /// 左の removed × 旧区間 → 旧区間 × (左 − 左の removed) → 左の added × (区間 − 旧区間) → 新区間 × 新しい左。
    /// 居続ける組 (どちらの row も作り直していなくて、 動く前も後も組になる) は、 それぞれの段で出さない
    /// (出してから打ち消すと、 まとめた poll で抜く組を全部集合に入れることになる)。
    ///
    /// 右の row の区間の前後は、 始点 / 終点の鍵付きの購読の差分と渡し済みの鍵 (`now` = 差分に出た row ごとの (始点, 終点)) から。
    fn apply(
        &mut self,
        dl: &enchudb_engine::KeyedDelta,
        dlo: &enchudb_engine::KeyedDelta,
        dhi: &enchudb_engine::KeyedDelta,
        now: &[(EntityId, Option<u64>, Option<u64>)],
    ) -> PairDelta {
        use std::collections::{BTreeMap, BTreeSet};
        let within = |iv: Option<(u64, u64)>, v: u64| iv.is_some_and(|(lo, hi)| lo <= v && v <= hi);
        let mut d = PairDelta::default();
        // 左: 動く前 / 後の値 (作り直した row は別物 = 居続けない)。 鍵付きの購読の差分は eid の昇順なので二分探索で引く
        // (まとめた poll では点ごとに引くので、 木より速い)
        debug_assert!(dl.removed.is_sorted_by_key(|x| x.0) && dl.added.is_sorted_by_key(|x| x.0) && dl.reentered.is_sorted());
        let find = |xs: &[(EntityId, u64)], a: EntityId| xs.binary_search_by_key(&a, |x| x.0).ok().map(|i| xs[i].1);
        let reborn = |a: EntityId| dl.reentered.binary_search(&a).is_ok();
        let old_v = |a: EntityId| find(&dl.removed, a).filter(|_| !reborn(a));
        let new_v = |a: EntityId| find(&dl.added, a).filter(|_| !reborn(a));
        // 右: 区間の変わった (か作り直した) row の (旧区間, 新区間, 作り直したか)
        let reborn_r: BTreeSet<EntityId> = dlo.reentered.iter().chain(dhi.reentered.iter()).copied().collect();
        let changed: BTreeMap<EntityId, IvChange> = now
            .iter()
            .map(|&(r, lo, hi)| (r, (interval(key_before(dlo, r, lo), key_before(dhi, r, hi)), interval(lo, hi), reborn_r.contains(&r))))
            .filter(|(_, (old, new, re))| old != new || *re)
            .collect();
        // 1. 左の removed × 旧区間 (居続ける: 左が動いた先も、 右の今の区間に入る)
        for &(a, v) in &dl.removed {
            let nv = new_v(a);
            self.ivs.stab(v, |r, lo, hi| {
                let stays = nv.is_some_and(|nv| match changed.get(&r) {
                    None => lo <= nv && nv <= hi,
                    Some(&(_, new, re)) => !re && within(new, nv),
                });
                if !stays {
                    d.removed.push((a, r));
                }
            });
            self.points.remove(&(v, a));
        }
        // 2. 旧区間 × 残った左 (居続ける: 新区間にも入る)
        for (&r, &(old, new, re)) in &changed {
            if let Some((lo, hi)) = old {
                d.removed.extend(self.points.range((lo, 0)..=(hi, EntityId::MAX)).filter(|&&(v, _)| re || !within(new, v)).map(|&(_, a)| (a, r)));
                self.ivs.remove(r, lo, hi);
            }
        }
        // 3. 左の added × 変わらない区間 (居続ける: 左が動く前の値も入る)
        for &(a, v) in &dl.added {
            self.points.insert((v, a));
            let ov = old_v(a);
            self.ivs.stab(v, |r, lo, hi| {
                if !ov.is_some_and(|ov| lo <= ov && ov <= hi) {
                    d.added.push((a, r));
                }
            });
        }
        // 4. 新区間 × 新しい左 (居続ける: 動かなかった左は旧区間にも入る、 動いた左は動く前の値が旧区間に入る)
        for (&r, &(old, new, re)) in &changed {
            if let Some((lo, hi)) = new {
                d.added.extend(
                    self.points
                        .range((lo, 0)..=(hi, EntityId::MAX))
                        .filter(|&&(v, a)| {
                            re || match find(&dl.added, a) {
                                // 動かなかった左
                                None => !within(old, v),
                                // 作り直した左 / 入ってきた左 (動く前の値なし) / 動いた左
                                Some(_) => old_v(a).is_none_or(|ov| !within(old, ov)),
                            }
                        })
                        .map(|&(_, a)| (a, r)),
                );
                self.ivs.insert(r, lo, hi);
            }
        }
        d
    }
}

/// [`JoinQuery::subscribe`] の戻り値。 組の出入りを購読する。
///
/// - ref で結ぶ組は左の row 1 つにつき高々 1 つ: 書き込み 1 回のコストは普通の購読と同じ
/// - 値で結ぶ組は、 片側の row 1 つの出入り / 鍵の変化で、 同じ鍵のもう片側の row の数だけ組が動く。 左右の
///   row を鍵ごとに持つ (メモリは両側の結果の大きさに比例)
pub struct LiveJoin {
    inner: JoinLive,
    eng: Arc<Engine>,
}

impl LiveJoin {
    /// 前回 poll からの組の差分。
    pub fn poll(&self) -> PairDelta {
        let mut d = PairDelta::default();
        match &self.inner {
            JoinLive::Empty => {}
            JoinLive::Ref { left, right, via } => {
                let (kd, dr) = (left.poll(&self.eng), right.poll(&self.eng));
                // 作り直した右の row (消した row の eid が別の row になった): 左の row は同じ鍵で集合に居続けるので
                // 鍵付きの購読の差分に出ないが、 組の右は別物 → 居続けた組も出て入り直す
                let rs: std::collections::BTreeSet<EntityId> = dr.removed.iter().copied().collect();
                let reborn: Vec<EntityId> = dr.added.iter().copied().filter(|b| rs.contains(b)).collect();
                if !reborn.is_empty() {
                    let moved: std::collections::BTreeSet<EntityId> = kd.removed.iter().chain(kd.added.iter()).map(|x| x.0).collect();
                    for b in reborn {
                        // #731: b を指す Ref の値 (世代 | 場所)
                        let k = self.eng.ref_value(b) as u32;
                        for a in self.eng.query_by_id(&[(*via, k)]) {
                            if !moved.contains(&a) && left.reported_key(a) == Some(k as u64) {
                                d.removed.push((a, b));
                                d.added.push((a, b));
                            }
                        }
                    }
                }
                let pair = |(a, k): (EntityId, u64)| (a, self.eng.ref_eid(k));
                d.removed.extend(kd.removed.into_iter().map(pair));
                d.added.extend(kd.added.into_iter().map(pair));
            }
            JoinLive::Eq { left, right, state } => {
                let (dl, dr) = (left.poll(&self.eng), right.poll(&self.eng));
                let mut st = state.lock().unwrap_or_else(|p| p.into_inner());
                let Buckets { left: lb, right: rb } = &mut *st;
                // 左右が同じ鍵から同じ鍵へ一緒に移った組 (居続けている = 出さない)
                let kept = kept_pairs(&dl, &dr);
                let keep = |a: EntityId, b: EntityId| !kept.is_empty() && kept.contains(&(a, b));
                // 抜く側は抜く前の相手と、 足す側は足した後の相手と組む (同じ組を 2 度数えない):
                // 左の removed × 旧右 → 右の removed × (左 − 左の removed) → 左の added × (右 − 右の removed) →
                // 右の added × 新左
                for &(a, k) in &dl.removed {
                    if let Some(bs) = rb.get(&k) {
                        d.removed.extend(bs.iter().filter(|&&b| !keep(a, b)).map(|&b| (a, b)));
                    }
                    take(lb, k, a);
                }
                for &(b, k) in &dr.removed {
                    if let Some(as_) = lb.get(&k) {
                        d.removed.extend(as_.iter().filter(|&&a| !keep(a, b)).map(|&a| (a, b)));
                    }
                    take(rb, k, b);
                }
                for &(a, k) in &dl.added {
                    lb.entry(k).or_default().insert(a);
                    if let Some(bs) = rb.get(&k) {
                        d.added.extend(bs.iter().filter(|&&b| !keep(a, b)).map(|&b| (a, b)));
                    }
                }
                for &(b, k) in &dr.added {
                    rb.entry(k).or_default().insert(b);
                    if let Some(as_) = lb.get(&k) {
                        d.added.extend(as_.iter().filter(|&&a| !keep(a, b)).map(|&a| (a, b)));
                    }
                }
            }
            JoinLive::Lag { part, order, state } => {
                let dp = part.as_ref().map(|q| q.poll(&self.eng));
                let dord = order.poll(&self.eng);
                let mut rows: Vec<EntityId> =
                    dp.iter().chain(std::iter::once(&dord)).flat_map(|k| k.removed.iter().chain(k.added.iter()).map(|x| x.0)).collect();
                rows.sort_unstable();
                rows.dedup();
                let ps = match part {
                    Some(q) => q.reported_keys(&rows),
                    None => vec![Some(0); rows.len()],
                };
                let os = order.reported_keys(&rows);
                let now: Vec<(EntityId, Option<u64>, Option<u64>)> = rows.iter().enumerate().map(|(i, &r)| (r, ps[i], os[i])).collect();
                d = state.lock().unwrap_or_else(|p| p.into_inner()).apply(dp.as_ref(), &dord, &now);
            }
            JoinLive::Range { left, lo, hi, state } => {
                let (dl, dlo, dhi) = (left.poll(&self.eng), lo.poll(&self.eng), hi.poll(&self.eng));
                let mut rows: Vec<EntityId> = [&dlo, &dhi].iter().flat_map(|k| k.removed.iter().chain(k.added.iter()).map(|x| x.0)).collect();
                rows.sort_unstable();
                rows.dedup();
                let (los, his) = (lo.reported_keys(&rows), hi.reported_keys(&rows));
                let now: Vec<(EntityId, Option<u64>, Option<u64>)> = rows.iter().enumerate().map(|(i, &r)| (r, los[i], his[i])).collect();
                d = state.lock().unwrap_or_else(|p| p.into_inner()).apply(&dl, &dlo, &dhi, &now);
            }
        }
        // 並べない (順不同): batch で書いてから poll すると組は右の row ごとの run が入り組み、 並べるだけで
        // poll の半分を使う。 積むのに順は要らない
        d
    }
}

/// 左右の row が同じ poll の中で同じ鍵から同じ鍵へ一緒に移った組 (旧鍵の組を抜いて新鍵の組を足す形になるが、
/// 組は居続けている)。 移った row = `removed` と `added` の両方に居て入り直していない row。 入り直した row
/// (eid の使い回し) の組は別物なので含めない。
fn kept_pairs(dl: &enchudb_engine::KeyedDelta, dr: &enchudb_engine::KeyedDelta) -> std::collections::BTreeSet<(EntityId, EntityId)> {
    use std::collections::{BTreeMap, BTreeSet};
    let mut out = BTreeSet::new();
    // row → (旧鍵, 新鍵)
    let moves = |k: &enchudb_engine::KeyedDelta| -> BTreeMap<EntityId, (u64, u64)> {
        if k.removed.is_empty() || k.added.is_empty() {
            return BTreeMap::new();
        }
        let re: BTreeSet<EntityId> = k.reentered.iter().copied().collect();
        let old: BTreeMap<EntityId, u64> = k.removed.iter().copied().collect();
        k.added.iter().filter(|(e, _)| !re.contains(e)).filter_map(|&(e, n)| old.get(&e).map(|&o| (e, (o, n)))).collect()
    };
    let ml = moves(dl);
    if ml.is_empty() {
        return out;
    }
    let mut by_move: BTreeMap<(u64, u64), Vec<EntityId>> = BTreeMap::new();
    for (b, m) in moves(dr) {
        by_move.entry(m).or_default().push(b);
    }
    for (a, m) in ml {
        if let Some(bs) = by_move.get(&m) {
            out.extend(bs.iter().map(|&b| (a, b)));
        }
    }
    out
}

/// 鍵 `k` の組から `e` を抜く (空になった鍵は消す)。
fn take(m: &mut std::collections::BTreeMap<u64, std::collections::BTreeSet<EntityId>>, k: u64, e: EntityId) {
    if let Some(s) = m.get_mut(&k) {
        s.remove(&e);
        if s.is_empty() {
            m.remove(&k);
        }
    }
}

/// [`JoinQuery::subscribe_counts`] / [`JoinQuery::subscribe_sums`] の戻り値。 組を group ごとに数えた件数 (と和)
/// を購読する。 API は [`LiveCounts`] と同じ。
pub struct LiveJoinCounts(JoinCounts);

enum JoinCounts {
    /// ref の組 = 左の row の集計。
    Rows(LiveCounts),
    /// 値の組 = 鍵ごとの左右の集計の積。
    Product {
        left: LiveCounts,
        right: LiveCounts,
        /// 和の列が右 (true) / 左 (false) / 和なし (None)。
        sum_right: Option<bool>,
        /// 鍵ごとに最後に渡した (件数, 和)。
        last: std::sync::Mutex<std::collections::BTreeMap<u64, (u64, i128)>>,
    },
}

impl LiveJoinCounts {
    /// 鍵 `k` の今の組の (件数, 和)。
    fn product(left: &LiveCounts, right: &LiveCounts, sum_right: Option<bool>, k: u64) -> (u64, i128) {
        let (l, r) = (left.inner.get_agg(&left.eng, k), right.inner.get_agg(&right.eng, k));
        let n = l.count * r.count;
        let sum = match sum_right {
            None => 0,
            Some(false) => left.sum_of(l) * r.count as i128,
            Some(true) => l.count as i128 * right.sum_of(r),
        };
        (n, sum)
    }

    /// 前回 poll から件数か和が変わった group と今の (件数, 和) (件数 0 = group が消えた)。 積分 = 値で上書き。
    pub fn poll_sums(&self) -> Vec<(Value, u64, i128)> {
        match &self.0 {
            JoinCounts::Rows(c) => c.poll_sums(),
            JoinCounts::Product { left, right, sum_right, last } => {
                let mut last = last.lock().unwrap_or_else(|p| p.into_inner());
                let mut keys: Vec<u64> = left.inner.poll_sums(&left.eng).into_iter().map(|x| x.0).collect();
                keys.extend(right.inner.poll_sums(&right.eng).into_iter().map(|x| x.0));
                keys.sort_unstable();
                keys.dedup();
                let mut out = Vec::new();
                for k in keys {
                    let now = Self::product(left, right, *sum_right, k);
                    let changed = if now.0 == 0 { last.remove(&k).is_some() } else { last.insert(k, now) != Some(now) };
                    if changed {
                        out.push((left.value(k), now.0, now.1));
                    }
                }
                out
            }
        }
    }

    /// `poll_sums` の件数だけの版 (報告状態を共有する)。
    pub fn poll(&self) -> Vec<(Value, u64)> {
        self.poll_sums().into_iter().map(|(v, n, _)| (v, n)).collect()
    }

    /// 今の全 group と (件数, 和)。
    pub fn all_sums(&self) -> Vec<(Value, u64, i128)> {
        match &self.0 {
            JoinCounts::Rows(c) => c.all_sums(),
            JoinCounts::Product { left, right, sum_right, .. } => left
                .inner
                .all_sums(&left.eng)
                .into_iter()
                .filter_map(|(k, _)| {
                    let (n, sum) = Self::product(left, right, *sum_right, k);
                    (n > 0).then(|| (left.value(k), n, sum))
                })
                .collect(),
        }
    }

    /// 今の全 group と件数。
    pub fn all(&self) -> Vec<(Value, u64)> {
        self.all_sums().into_iter().map(|(v, n, _)| (v, n)).collect()
    }

    /// group `value` の今の件数。
    pub fn get(&self, value: &Value) -> u64 {
        match &self.0 {
            JoinCounts::Rows(c) => c.get(value),
            JoinCounts::Product { left, right, sum_right, .. } => {
                left.raw(value).map_or(0, |k| Self::product(left, right, *sum_right, k).0)
            }
        }
    }

    /// group `value` の今の和。
    pub fn get_sum(&self, value: &Value) -> i128 {
        match &self.0 {
            JoinCounts::Rows(c) => c.get_sum(value),
            JoinCounts::Product { left, right, sum_right, .. } => {
                left.raw(value).map_or(0, |k| Self::product(left, right, *sum_right, k).1)
            }
        }
    }
}

impl std::fmt::Debug for LiveJoinCounts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveJoinCounts").finish_non_exhaustive()
    }
}

// ─────────────────────────── 3 つ以上の table の組 ───────────────────────────

/// 組の 1 つの段: 組に居る table (`parent` 番目) の row に、 新しい table の row をつなぐ。
struct Edge {
    /// つなぐ先の組の位置 (None = `from` の table が組に居ない)。
    parent: Option<usize>,
    on: JoinOn,
}

/// [`JoinQuery::then_ref`] / [`JoinQuery::then_eq`] の戻り値。 3 つ以上の table の row の組 (tuple) を引く / 購読する。
/// 組の並びは table をつないだ順 (最初の 2 つ、 then_* で足した順)。
pub struct MultiJoin<'a> {
    comps: Vec<Query<'a>>,
    edges: Vec<Edge>,
}

/// [`LiveMultiJoin::poll`] の戻り値。 前回 poll からの組の差分 (**順不同**)。 適用順は removed → added。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TupleDelta {
    pub added: Vec<Vec<EntityId>>,
    pub removed: Vec<Vec<EntityId>>,
}

/// 段の計画: 親の row の鍵 (ref の道, 列) と、 子の鍵 (None = 子の eid そのもの = ref で指される、 Some = 子の列)。
struct StepPlan {
    parent: usize,
    key_path: Vec<u16>,
    key_himo: u16,
    child_key: Option<u16>,
}

/// (各 table の条件, 段の計画)。
type MultiPlan = (Vec<Vec<enchudb_engine::LivePred>>, Vec<StepPlan>);

impl<'a> MultiJoin<'a> {
    fn from_pair(j: JoinQuery<'a>) -> Self {
        MultiJoin { comps: vec![j.left, j.right], edges: vec![Edge { parent: Some(0), on: j.on }] }
    }

    fn comp(&self, table: &str) -> Option<usize> {
        let mut hits = self.comps.iter().enumerate().filter(|(_, q)| q.table.name.eq_ignore_ascii_case(table)).map(|(i, _)| i);
        let first = hits.next();
        // 同じ table が 2 度居たら どちらか決められない
        if hits.next().is_some() { None } else { first }
    }

    /// 組の table `from` の row の ref 列 `ref_col` が指す `other` の row をつなぐ。
    pub fn then_ref(mut self, from: &str, ref_col: &str, other: Query<'a>) -> Self {
        let parent = self.comp(from);
        self.comps.push(other);
        self.edges.push(Edge { parent, on: JoinOn::Ref(ref_col.to_string()) });
        self
    }

    /// 組の table `from` の row の列 `my_col` と `other` の列 `their_col` の値が等しい row をつなぐ。
    pub fn then_eq(mut self, from: &str, my_col: &str, other: Query<'a>, their_col: &str) -> Self {
        let parent = self.comp(from);
        self.comps.push(other);
        self.edges.push(Edge { parent, on: JoinOn::Eq(my_col.to_string(), their_col.to_string()) });
        self
    }

    /// 各 table の条件と段の計画。 `None` = 常に 0 組。
    fn plan(self) -> Result<Option<MultiPlan>, SchemaError> {
        let bad = |m: String| Err(SchemaError::BadValue(m));
        if self.comps.iter().any(|q| q.limit.is_some() || q.order.is_some()) {
            return bad("join: limit / order_by are not supported".into());
        }
        let mut steps = Vec::new();
        for (k, e) in self.edges.iter().enumerate() {
            let child = &self.comps[k + 1];
            let Some(p) = e.parent.filter(|&p| p <= k) else {
                return bad(format!("join: the table to join from is not (uniquely) in the tuple (step {})", k + 1));
            };
            let parent = &self.comps[p];
            match &e.on {
                JoinOn::Ref(col) => {
                    let cd = parent.table.col(col).cloned();
                    let points = cd.as_ref().is_some_and(|c| c.ty == ColumnType::Ref)
                        && parent.table.relations.iter().any(|r| {
                            r.from_col.eq_ignore_ascii_case(col) && r.to_table.eq_ignore_ascii_case(&child.table.name)
                        });
                    let Some(cd) = cd.filter(|_| points) else {
                        return bad(format!("join: {col} is not a ref column of {} pointing to {}", parent.table.name, child.table.name));
                    };
                    steps.push(StepPlan { parent: p, key_path: Vec::new(), key_himo: cd.himo_id, child_key: None });
                }
                JoinOn::Range(..) => return bad("join: join_range is not supported in joins of 3 or more tables yet".into()),
                JoinOn::Eq(my, their) => {
                    let Some((path, mine)) = parent.resolve_col(my) else { return bad(format!("join: unknown column {my}")) };
                    let Some(theirs) = child.table.col(their).cloned() else { return bad(format!("join: unknown column {their}")) };
                    if mine.ty != theirs.ty || matches!(mine.ty, ColumnType::Leaf | ColumnType::Ref) {
                        return bad(format!("join: {my} ({:?}) and {their} ({:?}) must have the same Tag / Number / BigInt type", mine.ty, theirs.ty));
                    }
                    steps.push(StepPlan { parent: p, key_path: path, key_himo: mine.himo_id, child_key: Some(theirs.himo_id) });
                }
            }
        }
        let mut preds = Vec::with_capacity(self.comps.len());
        for q in self.comps {
            match q.live_preds()? {
                Some(p) => preds.push(p),
                None => return Ok(None),
            }
        }
        Ok(Some((preds, steps)))
    }

    /// 今の組 (昇順)。
    pub fn find(self) -> Result<Vec<Vec<EntityId>>, SchemaError> {
        let eng = self.comps[0].db.arc_engine();
        let Some((preds, steps)) = self.plan()? else { return Ok(Vec::new()) };
        let io = |e: std::io::Error| SchemaError::BadValue(e.to_string());
        let key = |e: EntityId, path: &[u16], h: u16| -> Option<u64> {
            let mut cur = e;
            for &p in path {
                cur = eng.ref_eid(eng.get_by_id(cur, p)?);
            }
            eng.get_by_id(cur, h)
        };
        let mut rows = Vec::with_capacity(preds.len());
        for p in preds {
            rows.push(eng.find_by(p).map_err(io)?);
        }
        let mut tuples: Vec<Vec<EntityId>> = rows[0].iter().map(|&e| vec![e]).collect();
        for (k, st) in steps.iter().enumerate() {
            let mut by_key: std::collections::BTreeMap<u64, Vec<EntityId>> = std::collections::BTreeMap::new();
            for &c in &rows[k + 1] {
                let kk = match st.child_key {
                    None => Some(eng.ref_value(c)),
                    Some(h) => key(c, &[], h),
                };
                if let Some(kk) = kk {
                    by_key.entry(kk).or_default().push(c);
                }
            }
            let mut next = Vec::new();
            for t in tuples {
                if let Some(cs) = key(t[st.parent], &st.key_path, st.key_himo).and_then(|kk| by_key.get(&kk)) {
                    for &c in cs {
                        let mut u = t.clone();
                        u.push(c);
                        next.push(u);
                    }
                }
            }
            tuples = next;
        }
        tuples.sort_unstable();
        Ok(tuples)
    }

    /// 今の組の数。
    pub fn count(self) -> Result<usize, SchemaError> {
        Ok(self.find()?.len())
    }

    /// 組を購読する。 初回 poll は登録時点の全部の組が `added`。 どの table の row の出入り・つなぐ列の書き換え
    /// (ref の付け替え、 ref の先の値の変化も) でも届く。 drop で購読解除、 `Database` を借用しない。
    ///
    /// 段ごとに、 親の row の鍵を鍵付きの購読で、 子の row を購読で追い、 前の段の組を親の row の今の鍵で束ねて子と
    /// 組む (差分の JOIN: 抜く側は抜く前の相手と、 足す側は足した後の相手と)。 メモリは各段の組の数に比例。
    pub fn subscribe(self) -> Result<LiveMultiJoin, SchemaError> {
        let eng = self.comps[0].db.arc_engine();
        let io = |e: std::io::Error| SchemaError::BadValue(e.to_string());
        let Some((preds, steps)) = self.plan()? else {
            return Ok(LiveMultiJoin { eng, root: None, steps: Vec::new(), state: Default::default() });
        };
        let root = eng.subscribe(preds[0].clone()).map_err(io)?;
        let mut live = Vec::with_capacity(steps.len());
        for (k, st) in steps.into_iter().enumerate() {
            let parent_key = eng.subscribe_keyed(preds[st.parent].clone(), st.key_path, st.key_himo).map_err(io)?;
            let child = match st.child_key {
                None => ChildStream::Rows(eng.subscribe(preds[k + 1].clone()).map_err(io)?),
                Some(h) => ChildStream::Keyed(eng.subscribe_keyed(preds[k + 1].clone(), Vec::new(), h).map_err(io)?),
            };
            live.push(LiveStep { parent: st.parent, parent_key, child });
        }
        let n = live.len();
        let state = ((0..=n).map(|_| Arena::default()).collect(), (0..n).map(|_| StepState::default()).collect());
        Ok(LiveMultiJoin { eng, root: Some(root), steps: live, state: std::sync::Mutex::new(state) })
    }
}

/// 段の子の row の流れ。
enum ChildStream {
    /// ref で指される子: 出入りだけ (鍵 = 子の local eid)。
    Rows(enchudb_engine::LiveQuery),
    /// 値でつなぐ子: 鍵付き。
    Keyed(enchudb_engine::LiveKeyed),
}

struct LiveStep {
    parent: usize,
    parent_key: enchudb_engine::LiveKeyed,
    child: ChildStream,
}

/// 組の段ごとの置き場。 段 k の組 = (段 k-1 の組の番号, 足した row) を 1 回だけ持ち、 番号で指す (組を複製しない)。
/// 消えた組の番号は poll が終わってから空ける (同じ poll の後の段がまだ組の中身を読む)。
///
/// 組は 2 本の鎖 (前後の番号) につなぐ: 同じ前の段の組を持つ組 (兄弟) と、 同じ row を持つ組。 組が消えるのは、
/// 前の段の組が鍵から抜けた時 (その組の子が全部消える) か、 子の row が鍵から抜けた時 (その row の組が全部消える) なので、
/// 鎖をたどってまとめて消す。 旧: (前の段の組, row) → 番号の 1 本の木を組ごとに引いていた (3 table の組の 1 万件まとめで
/// poll の 4 割強が木の挿入と削除)。
#[derive(Default)]
struct Arena {
    prev: Vec<u32>,
    row: Vec<EntityId>,
    /// 組の row の鎖 (`heads` の添字)。
    chain: Vec<u32>,
    /// 兄弟の鎖の (前, 次)。 端は NIL。
    sib: Vec<[u32; 2]>,
    /// row の鎖の (前, 次)。
    cousin: Vec<[u32; 2]>,
    /// 前の段の組の番号 → 最初の子 (段 0 は使わない)。 番号を使い回す前に子は全部消えている。
    first_kid: Vec<u32>,
    /// row → row の鎖 (組の無い row は持たない)。
    chain_of: std::collections::BTreeMap<EntityId, u32>,
    /// row の鎖の最初の組。
    heads: Vec<u32>,
    free_chains: Vec<u32>,
    free: Vec<u32>,
    /// この poll で消えた番号 (poll の終わりに `free` へ)。
    dead: Vec<u32>,
}

/// 段 0 の組の 「前の段の組」 の番号。
const ROOT: u32 = u32::MAX;
/// 鎖の端。
const NIL: u32 = u32::MAX;

impl Arena {
    /// row の鎖 (無ければ作る)。
    fn chain_for(&mut self, row: EntityId) -> u32 {
        let (heads, free) = (&mut self.heads, &mut self.free_chains);
        *self.chain_of.entry(row).or_insert_with(|| match free.pop() {
            Some(c) => c,
            None => {
                heads.push(NIL);
                (heads.len() - 1) as u32
            }
        })
    }

    fn alloc(&mut self, prev: u32, row: EntityId) -> u32 {
        let ch = self.chain_for(row);
        self.alloc_in(prev, row, ch)
    }

    /// 組 (prev, row) を足す (`ch` = row の鎖)。
    fn alloc_in(&mut self, prev: u32, row: EntityId, ch: u32) -> u32 {
        let next_cousin = self.heads[ch as usize];
        let next_sib = if prev == ROOT {
            NIL
        } else {
            if self.first_kid.len() <= prev as usize {
                self.first_kid.resize(prev as usize + 1, NIL);
            }
            self.first_kid[prev as usize]
        };
        let id = match self.free.pop() {
            Some(i) => {
                let u = i as usize;
                self.prev[u] = prev;
                self.row[u] = row;
                self.chain[u] = ch;
                self.sib[u] = [NIL, next_sib];
                self.cousin[u] = [NIL, next_cousin];
                i
            }
            None => {
                self.prev.push(prev);
                self.row.push(row);
                self.chain.push(ch);
                self.sib.push([NIL, next_sib]);
                self.cousin.push([NIL, next_cousin]);
                (self.prev.len() - 1) as u32
            }
        };
        self.heads[ch as usize] = id;
        if next_cousin != NIL {
            self.cousin[next_cousin as usize][0] = id;
        }
        if prev != ROOT {
            self.first_kid[prev as usize] = id;
            if next_sib != NIL {
                self.sib[next_sib as usize][0] = id;
            }
        }
        id
    }

    /// 組 `id` を 2 本の鎖から外す (番号と中身は poll の終わりまで読める)。
    fn unlink(&mut self, id: u32) {
        let u = id as usize;
        let [p, n] = self.cousin[u];
        if n != NIL {
            self.cousin[n as usize][0] = p;
        }
        if p != NIL {
            self.cousin[p as usize][1] = n;
        } else {
            let ch = self.chain[u];
            self.heads[ch as usize] = n;
            if n == NIL {
                self.chain_of.remove(&self.row[u]);
                self.free_chains.push(ch);
            }
        }
        let parent = self.prev[u];
        if parent != ROOT {
            let [p, n] = self.sib[u];
            if n != NIL {
                self.sib[n as usize][0] = p;
            }
            if p != NIL {
                self.sib[p as usize][1] = n;
            } else {
                self.first_kid[parent as usize] = n;
            }
        }
        self.dead.push(id);
    }

    /// 前の段の組 `t` の子のうち、 `keep(子の row)` でないものを消して `out` に積む。
    fn kill_kids(&mut self, t: u32, keep: impl Fn(EntityId) -> bool, out: &mut Vec<u32>) {
        let mut cur = self.first_kid.get(t as usize).copied().unwrap_or(NIL);
        while cur != NIL {
            let next = self.sib[cur as usize][1];
            if !keep(self.row[cur as usize]) {
                self.unlink(cur);
                out.push(cur);
            }
            cur = next;
        }
    }

    /// row `row` の組のうち、 `keep(前の段の組の番号)` でないものを消して `out` に積む。
    fn kill_row(&mut self, row: EntityId, keep: impl Fn(u32) -> bool, out: &mut Vec<u32>) {
        let Some(&ch) = self.chain_of.get(&row) else { return };
        let mut cur = self.heads[ch as usize];
        while cur != NIL {
            let next = self.cousin[cur as usize][1];
            if !keep(self.prev[cur as usize]) {
                self.unlink(cur);
                out.push(cur);
            }
            cur = next;
        }
    }
}

/// 段 `level` の組 `id` の位置 `pos` の row。
fn row_at(arenas: &[Arena], mut level: usize, mut id: u32, pos: usize) -> EntityId {
    while level > pos {
        id = arenas[level].prev[id as usize];
        level -= 1;
    }
    arenas[level].row[id as usize]
}

/// 段 `level` の組 `id` の中身。
fn tuple_at(arenas: &[Arena], level: usize, mut id: u32) -> Vec<EntityId> {
    let mut t = vec![0; level + 1];
    for l in (0..=level).rev() {
        let a = &arenas[l];
        t[l] = a.row[id as usize];
        id = a.prev[id as usize];
    }
    t
}

/// 段 `lv` の今の組のうち、 位置 `pos` の row が `row` のものを `out` に積む (段 `pos` の row の鎖から、 子の鎖を
/// 段 `lv` まで下りる)。
fn tuples_with(arenas: &[Arena], lv: usize, pos: usize, row: EntityId, out: &mut Vec<u32>) {
    fn down(arenas: &[Arena], level: usize, id: u32, lv: usize, out: &mut Vec<u32>) {
        if level == lv {
            out.push(id);
            return;
        }
        let a = &arenas[level + 1];
        let mut cur = a.first_kid.get(id as usize).copied().unwrap_or(NIL);
        while cur != NIL {
            down(arenas, level + 1, cur, lv, out);
            cur = a.sib[cur as usize][1];
        }
    }
    let a = &arenas[pos];
    let Some(&ch) = a.chain_of.get(&row) else { return };
    let mut cur = a.heads[ch as usize];
    while cur != NIL {
        down(arenas, pos, cur, lv, out);
        cur = a.cousin[cur as usize][1];
    }
}

/// 段の状態 (最後に渡した組の元)。 集合は (鍵, 番号) の組を 1 本の木で持つ (鍵ごとの小さな木を作らない)。
#[derive(Default)]
struct StepState {
    /// 親の row の鍵。
    pkey: std::collections::BTreeMap<EntityId, u64>,
    /// (鍵, 前の段の組の番号) (親の row に鍵のある組)。
    kl: std::collections::BTreeSet<(u64, u32)>,
    /// (鍵, 子の row)。
    right: std::collections::BTreeSet<(u64, EntityId)>,
}

/// 組の番号の差分。
#[derive(Default)]
struct IdDelta {
    removed: Vec<u32>,
    added: Vec<u32>,
}

/// 鍵付きの差分 (組の番号 / row → 鍵) と、 入り直したもの。
struct Keyed<T> {
    removed: Vec<(T, u64)>,
    added: Vec<(T, u64)>,
    reentered: std::collections::BTreeSet<T>,
}

/// [`MultiJoin::subscribe`] の戻り値。 3 つ以上の table の組の出入りを購読する。
pub struct LiveMultiJoin {
    eng: Arc<Engine>,
    root: Option<enchudb_engine::LiveQuery>,
    steps: Vec<LiveStep>,
    state: std::sync::Mutex<(Vec<Arena>, Vec<StepState>)>,
}

impl LiveMultiJoin {
    /// 前回 poll からの組の差分。
    pub fn poll(&self) -> TupleDelta {
        let Some(root) = &self.root else { return TupleDelta::default() };
        let mut guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let (arenas, states) = &mut *guard;
        let d0 = root.poll(&self.eng);
        let mut d = IdDelta::default();
        // 段 0: row そのもの (消えて入り直した row は別の番号になる)
        for e in d0.removed {
            arenas[0].kill_row(e, |_| false, &mut d.removed);
        }
        for e in d0.added {
            d.added.push(arenas[0].alloc(ROOT, e));
        }
        for (k, (step, st)) in self.steps.iter().zip(states.iter_mut()).enumerate() {
            let (done, rest) = arenas.split_at_mut(k + 1);
            d = step.step(&self.eng, st, done, &mut rest[0], d);
        }
        let last = arenas.len() - 1;
        let out = TupleDelta {
            removed: d.removed.iter().map(|&id| tuple_at(arenas, last, id)).collect(),
            added: d.added.iter().map(|&id| tuple_at(arenas, last, id)).collect(),
        };
        for k in 0..arenas.len() {
            // 消えた組の子は同じ poll で全部消えている (番号を使い回しても前の子の鎖が残らない)
            debug_assert!(arenas.get(k + 1).is_none_or(|n| arenas[k].dead.iter().all(|&t| n.first_kid.get(t as usize).is_none_or(|&c| c == NIL))));
            let dead = std::mem::take(&mut arenas[k].dead);
            arenas[k].free.extend(dead);
        }
        out
    }
}

impl LiveStep {
    /// 段 k (前の段 = `prev[k]`、 新しい段 = `next`) の差分。
    fn step(&self, eng: &Engine, st: &mut StepState, prev: &[Arena], next: &mut Arena, dleft: IdDelta) -> IdDelta {
        use std::collections::BTreeSet;
        let (p, lv) = (self.parent, prev.len() - 1);
        let row = |t: u32| row_at(prev, lv, t, p);
        let dp = self.parent_key.poll(eng);
        let dc: Keyed<EntityId> = match &self.child {
            ChildStream::Rows(q) => {
                let d = q.poll(eng);
                let key = |e: EntityId| eng.ref_value(e);
                let rs: BTreeSet<EntityId> = d.removed.iter().copied().collect();
                Keyed {
                    reentered: d.added.iter().copied().filter(|e| rs.contains(e)).collect(),
                    removed: d.removed.into_iter().map(|e| (e, key(e))).collect(),
                    added: d.added.into_iter().map(|e| (e, key(e))).collect(),
                }
            }
            ChildStream::Keyed(q) => {
                let d = q.poll(eng);
                Keyed { reentered: d.reentered.into_iter().collect(), removed: d.removed, added: d.added }
            }
        };
        // ── 前の段の組の鍵付きの差分 (組の出入り + 親の row の鍵の変化)。 番号は出入りのたびに新しいので、 同じ番号が
        // removed と added の両方に来ることは無い (入り直した組は別の番号)
        let (mut gone, mut born) = (dleft.removed, dleft.added);
        gone.sort_unstable();
        born.sort_unstable();
        let mut affected: Vec<u32> = [gone.as_slice(), born.as_slice()].concat();
        // 鍵の変わった親の row を持つ組: 今の組を row の鎖から引く (この poll で消えた組は gone に、 足した組は born に居る)
        for r in dp.removed.iter().chain(dp.added.iter()).map(|x| x.0) {
            tuples_with(prev, lv, p, r, &mut affected);
        }
        affected.sort_unstable();
        affected.dedup();
        // 親の row が入り直した (eid の使い回し) なら、 その row を含む組は別物
        let re_rows: BTreeSet<EntityId> = dp.reentered.iter().copied().collect();
        let old: Vec<(u32, EntityId, Option<u64>)> = affected
            .iter()
            .map(|&t| {
                let r = row(t);
                (t, r, if born.binary_search(&t).is_ok() { None } else { st.pkey.get(&r).copied() })
            })
            .collect();
        for (r, _) in &dp.removed {
            st.pkey.remove(r);
        }
        for &(r, k) in &dp.added {
            st.pkey.insert(r, k);
        }
        let mut dl: Keyed<u32> = Keyed { removed: Vec::new(), added: Vec::new(), reentered: BTreeSet::new() };
        for (t, r, was) in old {
            let now = if gone.binary_search(&t).is_ok() { None } else { st.pkey.get(&r).copied() };
            let re = re_rows.contains(&r);
            if was == now && !re {
                continue;
            }
            if let Some(w) = was {
                dl.removed.push((t, w));
            }
            if let Some(n) = now {
                dl.added.push((t, n));
            }
            if re && was.is_some() && now.is_some() {
                dl.reentered.insert(t);
            }
        }
        // ── 前の段の組 × 子の row (値で結ぶ 2 つの table の組と同じ手順): 抜く側は抜く前の相手と、 足す側は足した後の相手と。
        // 抜く前の相手 = 今ある組なので、 抜く側は鎖でまとめて消す (前の段の組が抜ける = その子全部、 子の row が抜ける =
        // その row の組全部。 前の段の組が先に抜けた組はもう居ない)
        let kept = kept_ids(&dl, &dc);
        let keep = |t: u32, c: EntityId| !kept.is_empty() && kept.contains(&(t, c));
        let mut out = IdDelta::default();
        for &(t, k) in &dl.removed {
            next.kill_kids(t, |c| keep(t, c), &mut out.removed);
            st.kl.remove(&(k, t));
        }
        for &(c, k) in &dc.removed {
            next.kill_row(c, |t| keep(t, c), &mut out.removed);
            st.right.remove(&(k, c));
        }
        for &(t, k) in &dl.added {
            st.kl.insert((k, t));
            for &(_, c) in st.right.range((k, 0)..=(k, u64::MAX)) {
                if !keep(t, c) {
                    out.added.push(next.alloc(t, c));
                }
            }
        }
        for &(c, k) in &dc.added {
            st.right.insert((k, c));
            // row の鎖は最初の組を足す時に引く (組の無い row の鎖は作らない)
            let mut ch = NIL;
            for &(_, t) in st.kl.range((k, 0)..=(k, u32::MAX)) {
                if !keep(t, c) {
                    if ch == NIL {
                        ch = next.chain_for(c);
                    }
                    out.added.push(next.alloc_in(t, c, ch));
                }
            }
        }
        out
    }
}

/// 前の段の組と子の row が同じ poll の中で同じ鍵から同じ鍵へ一緒に移った組 (居続けている = 出さない)。
fn kept_ids(dl: &Keyed<u32>, dc: &Keyed<EntityId>) -> std::collections::BTreeSet<(u32, EntityId)> {
    use std::collections::{BTreeMap, BTreeSet};
    fn moves<T: Ord + Copy>(k: &Keyed<T>) -> BTreeMap<T, (u64, u64)> {
        if k.removed.is_empty() || k.added.is_empty() {
            return BTreeMap::new();
        }
        let old: BTreeMap<T, u64> = k.removed.iter().copied().collect();
        k.added.iter().filter(|(e, _)| !k.reentered.contains(e)).filter_map(|&(e, n)| old.get(&e).map(|&o| (e, (o, n)))).collect()
    }
    let mut out = BTreeSet::new();
    let ml = moves(dl);
    if ml.is_empty() {
        return out;
    }
    let mut by_move: BTreeMap<(u64, u64), Vec<EntityId>> = BTreeMap::new();
    for (c, m) in moves(dc) {
        by_move.entry(m).or_default().push(c);
    }
    for (t, m) in ml {
        if let Some(cs) = by_move.get(&m) {
            out.extend(cs.iter().map(|&c| (t, c)));
        }
    }
    out
}

// ─────────────────────────── window: 1 つ前の row (LAG) ───────────────────────────

/// [`Query::lag`] / [`Query::lag_all`] の戻り値。 同じ group の中で並びが 1 つ前の row との組を引く / 購読する。
pub struct LagQuery<'a> {
    rows: Query<'a>,
    /// group の列 (None = 結果全体で 1 つの group)
    part: Option<String>,
    order: String,
}

/// LAG の計画: 条件、 group の鍵 (ref の道 + 列)、 並びの鍵 (ref の道 + 列)。
type LagPlan = (Vec<enchudb_engine::LivePred>, Option<(Vec<u16>, u16)>, (Vec<u16>, u16));

impl<'a> LagQuery<'a> {
    fn plan(self) -> Result<Option<LagPlan>, SchemaError> {
        let bad = |m: String| Err(SchemaError::BadValue(m));
        if self.rows.limit.is_some() || self.rows.order.is_some() {
            return bad("lag: limit / order_by are not supported (the order is the lag's own)".into());
        }
        let part = match &self.part {
            None => None,
            Some(p) => match self.rows.resolve_col(p) {
                Some((path, c)) if c.ty != ColumnType::Leaf => Some((path, c.himo_id)),
                _ => return bad(format!("lag: {p} is not a column to group by (unknown or Leaf)")),
            },
        };
        let order = match self.rows.resolve_col(&self.order) {
            Some((path, c)) if matches!(c.ty, ColumnType::Number | ColumnType::BigInt) => (path, c.himo_id),
            _ => return bad(format!("lag: {} is not a Number / BigInt column to order by", self.order)),
        };
        let Some(preds) = self.rows.live_preds()? else { return Ok(None) };
        Ok(Some((preds, part, order)))
    }

    /// 今の組 `(row, 1 つ前の row)` (row の昇順)。 group の先頭の row は組にならない。
    pub fn find(self) -> Result<Vec<(EntityId, EntityId)>, SchemaError> {
        let eng = self.rows.db.arc_engine();
        let io = |e: std::io::Error| SchemaError::BadValue(e.to_string());
        let Some((preds, part, (opath, oh))) = self.plan()? else { return Ok(Vec::new()) };
        let key = |e: EntityId, path: &[u16], h: u16| -> Option<u64> {
            let mut cur = e;
            for &p in path {
                cur = eng.ref_eid(eng.get_by_id(cur, p)?);
            }
            eng.get_by_id(cur, h)
        };
        let mut rows: Vec<(u64, u64, EntityId)> = Vec::new();
        for e in eng.find_by(preds).map_err(io)? {
            let p = match &part {
                None => Some(0),
                Some((path, h)) => key(e, path, *h),
            };
            if let (Some(p), Some(o)) = (p, key(e, &opath, oh)) {
                rows.push((p, o, e));
            }
        }
        rows.sort_unstable();
        let mut out: Vec<(EntityId, EntityId)> = rows.windows(2).filter(|w| w[0].0 == w[1].0).map(|w| (w[1].2, w[0].2)).collect();
        out.sort_unstable();
        Ok(out)
    }

    /// 今の組の数。
    pub fn count(self) -> Result<usize, SchemaError> {
        Ok(self.find()?.len())
    }

    /// 組 `(row, 1 つ前の row)` を購読する (`LiveJoin`、 poll は `PairDelta`)。 初回 poll は登録時点の全部の組が `added`。
    /// row の出入り・group / 並びの列の書き換え (ref の先の値も) で届く。 書き込み 1 回で動く組は高々 3 つずつ
    /// (抜けた所の前後がつながり、 入った所の前後が切れる)。
    pub fn subscribe(self) -> Result<LiveJoin, SchemaError> {
        let eng = self.rows.db.arc_engine();
        let io = |e: std::io::Error| SchemaError::BadValue(e.to_string());
        let inner = match self.plan()? {
            None => JoinLive::Empty,
            Some((preds, part, (opath, oh))) => JoinLive::Lag {
                part: match part {
                    Some((path, h)) => Some(eng.subscribe_keyed(preds.clone(), path, h).map_err(io)?),
                    None => None,
                },
                order: eng.subscribe_keyed(preds, opath, oh).map_err(io)?,
                state: Default::default(),
            },
        };
        Ok(LiveJoin { inner, eng })
    }
}

/// LAG の購読の状態。
#[derive(Default)]
struct LagState {
    /// (group, 並びの値, row)
    seq: std::collections::BTreeSet<(u64, u64, EntityId)>,
    /// 最後に渡した 1 つ前の row
    prev_of: std::collections::BTreeMap<EntityId, EntityId>,
}

/// 並びの中の位置 (group, 並びの値, row)。
type LagPos = (u64, u64, EntityId);

impl LagState {
    fn next(&self, at: LagPos) -> Option<LagPos> {
        use std::ops::Bound::{Excluded, Unbounded};
        self.seq.range((Excluded(at), Unbounded)).next().filter(|n| n.0 == at.0).copied()
    }

    fn prev(&self, at: LagPos) -> Option<EntityId> {
        self.seq.range(..at).next_back().filter(|n| n.0 == at.0).map(|n| n.2)
    }

    /// 差分を当てて組の差分を返す。 1 つ前が変わりうる row = 動いた row と、 動く前 / 後の位置の直後の row。
    /// それぞれの今の 1 つ前を渡し済みのものと比べる (作り直した row が組のどちらかに居れば、 同じでも出て入り直す)。
    /// 動いた row の値の後 = 鍵付きの購読が渡し済みの鍵 (`now` = 動いた row ごとの (group, 並び)、 row の昇順、 group の無い
    /// LAG は group 0)、 前 = 差分の removed か、 動いていなければ後と同じ。
    fn apply(
        &mut self,
        dp: Option<&enchudb_engine::KeyedDelta>,
        dord: &enchudb_engine::KeyedDelta,
        now: &[(EntityId, Option<u64>, Option<u64>)],
    ) -> PairDelta {
        use std::collections::btree_map::Entry;
        let deltas: Vec<&enchudb_engine::KeyedDelta> = dp.into_iter().chain(std::iter::once(dord)).collect();
        let moved: Vec<EntityId> = now.iter().map(|x| x.0).collect();
        let mut reborn: Vec<EntityId> = deltas.iter().flat_map(|k| k.reentered.iter().copied()).collect();
        reborn.sort_unstable();
        let is_reborn = |e: EntityId| reborn.binary_search(&e).is_ok();
        let pos = |e: EntityId, p: Option<u64>, o: Option<u64>| Some((p?, o?, e));
        // (row, 動く前の位置, 動いた後の位置)
        let ups: Vec<(EntityId, Option<LagPos>, Option<LagPos>)> = now
            .iter()
            .map(|&(e, p, o)| {
                let p0 = match dp {
                    Some(k) => key_before(k, e, p),
                    None => p,
                };
                (e, pos(e, p0, key_before(dord, e, o)), pos(e, p, o))
            })
            .collect();
        // 1 つ前が変わりうる row と、 その今の位置 (動いた row は動いた後の位置で上書きする)
        let mut touched: Vec<(EntityId, Option<LagPos>)> = Vec::new();
        for &(_, old, _) in &ups {
            if let Some(n) = old.and_then(|at| self.next(at)) {
                touched.push((n.2, Some(n)));
            }
        }
        for &(_, old, _) in &ups {
            if let Some(at) = old {
                self.seq.remove(&at);
            }
        }
        for &(_, _, new) in &ups {
            if let Some(at) = new {
                self.seq.insert(at);
            }
        }
        for &(_, _, new) in &ups {
            if let Some(n) = new.and_then(|at| self.next(at)) {
                touched.push((n.2, Some(n)));
            }
        }
        touched.retain(|t| moved.binary_search(&t.0).is_err());
        touched.extend(ups.iter().map(|&(e, _, new)| (e, new)));
        touched.sort_unstable_by_key(|t| t.0);
        touched.dedup_by_key(|t| t.0);
        let mut d = PairDelta::default();
        for (x, at) in touched {
            let now = at.and_then(|at| self.prev(at));
            let again = is_reborn(x) || now.is_some_and(is_reborn);
            match (self.prev_of.entry(x), now) {
                (Entry::Occupied(o), _) if Some(*o.get()) == now && !again => {}
                (Entry::Vacant(_), None) => {}
                (Entry::Occupied(mut o), Some(n)) => {
                    d.removed.push((x, *o.get()));
                    d.added.push((x, n));
                    o.insert(n);
                }
                (Entry::Occupied(o), None) => {
                    d.removed.push((x, *o.get()));
                    o.remove();
                }
                (Entry::Vacant(v), Some(n)) => {
                    d.added.push((x, n));
                    v.insert(n);
                }
            }
        }
        d
    }
}

// ─────────────────────────── 再帰 (階層の配下 / 上) ───────────────────────────

/// [`Query::under`] / [`Query::above`] の戻り値。 階層の配下 (または上) の row を引く / 購読する。
pub struct UnderQuery<'a> {
    rows: Query<'a>,
    seeds: Query<'a>,
    ref_col: String,
    /// 上向き (seed の上司をたどる、 [`Query::above`])
    up: bool,
}

/// 配下の計画: (結果を絞る条件, seed の条件, table の全 row の条件, ref 列)。
type UnderPlan = (Vec<enchudb_engine::LivePred>, Vec<enchudb_engine::LivePred>, Vec<enchudb_engine::LivePred>, u16);

impl<'a> UnderQuery<'a> {
    fn plan(self) -> Result<Option<UnderPlan>, SchemaError> {
        let bad = |m: String| Err(SchemaError::BadValue(m));
        let (rows, seeds) = (self.rows, self.seeds);
        let what = if self.up { "above" } else { "under" };
        if rows.limit.is_some() || rows.order.is_some() || seeds.limit.is_some() || seeds.order.is_some() {
            return bad(format!("{what}: limit / order_by are not supported"));
        }
        if !std::ptr::eq(rows.table, seeds.table) {
            return bad(format!("{what}: seeds must be a query on {}", rows.table.name));
        }
        let t = rows.table;
        let cd = t.col(&self.ref_col).cloned();
        let points = cd.as_ref().is_some_and(|c| c.ty == ColumnType::Ref)
            && t.relations.iter().any(|r| r.from_col.eq_ignore_ascii_case(&self.ref_col) && r.to_table.eq_ignore_ascii_case(&t.name));
        let Some(cd) = cd.filter(|_| points) else {
            return bad(format!("{what}: {} is not a ref column of {} pointing to itself", self.ref_col, t.name));
        };
        let all = Query::new(rows.db, t);
        let (Some(f), Some(sd), Some(a)) = (rows.live_preds()?, seeds.live_preds()?, all.live_preds()?) else { return Ok(None) };
        Ok(Some((f, sd, a, cd.himo_id)))
    }

    /// 今の配下 (または上) の row (昇順)。
    pub fn find(self) -> Result<Vec<EntityId>, SchemaError> {
        let eng = self.rows.db.arc_engine();
        let io = |e: std::io::Error| SchemaError::BadValue(e.to_string());
        let up = self.up;
        let Some((f, sd, a, via)) = self.plan()? else { return Ok(Vec::new()) };
        // #731: row は local (世代 | 場所)。 場所を使い回した行と消えた前の行は別の row (消えた行を指す ref の親は、 消えた行 =
        // seed でも配下でもなく親も無い。 前の master の 「消えた行を指す ref」 と同じ)
        let peer = eng.peer_id();
        let local = |e: EntityId| enchudb_oplog::eid_local(e);
        let col_parent = |x: u32| eng.get_by_id(enchudb_oplog::make_eid(peer, x), via).map(|p| p as u32);
        let refs = HierRef { parent: &col_parent };
        let mut memo = Some(std::collections::BTreeMap::new());
        let mut h = Hier::new(up, eng.dense_local_limit());
        if let Hier::Up(ab) = &mut h {
            // 上向きは子から数を積むので、 親の表を組み立てる (下向きは親を engine から読む)
            for e in eng.find_by(a).map_err(io)? {
                if let Some(p) = eng.get_by_id(e, via) {
                    ab.parent.insert(local(e), p as u32);
                }
            }
            ab.seed.extend(eng.find_by(sd).map_err(io)?.into_iter().map(local));
            ab.rebuild();
        } else {
            let mut touched = Vec::new();
            for e in eng.find_by(sd).map_err(io)? {
                h.set_seed(local(e), true, &mut touched);
            }
        }
        let mut out: Vec<EntityId> = eng
            .find_by(f)
            .map_err(io)?
            .into_iter()
            .filter(|&e| h.find_answer(local(e), &refs, &mut memo))
            .map(|e| enchudb_oplog::make_eid(peer, local(e)))
            .collect();
        out.sort_unstable();
        Ok(out)
    }

    /// 今の配下 (または上) の row の数。
    pub fn count(self) -> Result<usize, SchemaError> {
        Ok(self.find()?.len())
    }

    /// 配下 (または上) の row の出入りを購読する。 初回 poll は登録時点の全部が `added`。 親の付け替え (異動・部署の移動)、
    /// seed の出入り、 この query の条件の変化で届く。 下向きは、 付け替えで配下の答えが変わらない row の下は見に行かない。
    /// 上向きは、 seed の出入り・葉の付け替えが答えの変わる row の数に比例 (深さによらない)、 子の居る row の付け替えは深さに比例。
    pub fn subscribe(self) -> Result<LiveUnder, SchemaError> {
        let eng = self.rows.db.arc_engine();
        let io = |e: std::io::Error| SchemaError::BadValue(e.to_string());
        let up = self.up;
        let dense = eng.dense_local_limit();
        let state = std::sync::Mutex::new(UnderState { hier: Hier::new(up, dense), filt: RowSet::new(dense), reported: RowSet::new(dense) });
        let Some((f, sd, a, via)) = self.plan()? else {
            return Ok(LiveUnder { eng, live: None, state });
        };
        let parents = eng.subscribe_keyed(a, Vec::new(), via).map_err(io)?;
        let seeds = eng.subscribe(sd).map_err(io)?;
        let filter = eng.subscribe(f).map_err(io)?;
        Ok(LiveUnder { eng, live: Some((parents, seeds, filter)), state })
    }
}

/// 階層の親を引く。 購読では、 親の ref の鍵付きの購読が渡し済みの鍵 (= 当てた差分の状態) から引く。 engine の列を
/// 直読みすると poll より後の書き込みが見え、 書いて戻した (x → y → x) row は差分が出ないので、 途中の y を通って決めた
/// 答えが直らない (並行テストで 20 回に 3 回、 書き終わった後も結果に余分な row が残った)。 find は列を直読みする。
///
/// 子は引かない: ref 列の値で引くと、 その列の Cylinder が無ければ全 row で組まれ (#270 の lazy build)、 以後その列の
/// 書き込みごとに維持される (試した版: 社員 100 万で RSS +45 MB、 1 万件まとめ -4%)。 子は当てた差分から持つ。
struct HierRef<'e> {
    parent: &'e dyn Fn(u32) -> Option<u32>,
}

impl HierRef<'_> {
    fn parent(&self, x: u32) -> Option<u32> {
        (self.parent)(x)
    }
}

/// 下向きの seed と配下の答え。 row は local eid。 親は持たず鍵付きの購読から引く ([`HierRef`])、 子は当てた差分から持つ。
struct Tree {
    /// (親, 子)
    children: Adj<u32>,
    seed: RowSet,
    /// 配下である row (答えが真)。
    under: RowSet,
}

impl Tree {
    fn new(dense: u32) -> Self {
        Tree { children: Adj::new(dense), seed: RowSet::new(dense), under: RowSet::new(dense) }
    }

    /// r の答え (親をたどって seed に着くか) を、 この poll で既に決めた答え (`memo`) を使って決める。 たどった道の row の
    /// 答えも `memo` に残す — 根が多い poll (最初の poll は全 row が根) でも、 どの row も 1 回しかたどらない (row ごとに
    /// 上までたどると row 数 × 深さ: 深さ 10 万の一本道で最初の poll が返らなかった)。 輪 (seed を含まない) の row は偽。
    fn resolve(&self, r: u32, h: &HierRef, memo: &mut Option<std::collections::BTreeMap<u32, bool>>) -> bool {
        if let Some(&a) = memo.as_ref().and_then(|m| m.get(&r)) {
            return a;
        }
        let mut path = vec![r];
        // 輪の検出: 浅いうちは道を線形に見る、 深くなったら集合に
        let mut on_path: Option<std::collections::BTreeSet<u32>> = None;
        let mut cur = r;
        // 道の一番上 (cur) の答え
        let top = loop {
            match h.parent(cur) {
                None => break false,
                Some(p) if self.seed.contains(p) => break true,
                Some(p) => {
                    if let Some(&a) = memo.as_ref().and_then(|m| m.get(&p)) {
                        break a;
                    }
                    let again = match on_path.as_mut() {
                        Some(set) => !set.insert(p),
                        None if path.len() < 32 => path.contains(&p),
                        None => {
                            let mut set: std::collections::BTreeSet<u32> = path.iter().copied().collect();
                            let again = !set.insert(p);
                            on_path = Some(set);
                            again
                        }
                    };
                    if again {
                        // 輪 (道の上に seed が無い): 輪の row も、 輪に入る道の row も偽
                        break false;
                    }
                    path.push(p);
                    cur = p;
                }
            }
        };
        // 道の row の親は seed でない (seed に着いたら止まる) ので、 道の row は全部 top と同じ答え
        if let Some(m) = memo.as_mut() {
            for x in path {
                m.insert(x, top);
            }
        }
        top
    }

    /// `roots` の答えを親をたどって決め直し、 答えが変わった row の子へ下向きに伝える (子の答え = 親が seed か配下か)。
    /// 答えが変わった row を返す。
    fn settle(&mut self, roots: impl IntoIterator<Item = u32>, h: &HierRef) -> Vec<u32> {
        let mut changed = Vec::new();
        let mut queue = std::collections::VecDeque::new();
        // 葉 (子の無い row) の根は輪に入れない (自分の下に何も無い) ので、 答え = 親が seed か配下か を 1 回見るだけ。
        // 親の答えは、 葉でない根を決め直して下へ伝えた後なら最新 (親の上の変化は全部葉でない根か seed の出入りの子)
        let (leaves, inner): (Vec<u32>, Vec<u32>) = roots.into_iter().partition(|&r| self.children.get(r).is_empty());
        // 道の途中の row の答えは、 その上の根を決め直して下へ伝えれば揃うので、 比べるのは根だけ。 覚えるのは根が 2 つ以上の時だけ
        let mut memo = (inner.len() > 1).then(std::collections::BTreeMap::new);
        for r in inner {
            let now = self.resolve(r, h, &mut memo);
            if now != self.under.contains(r) {
                if now { self.under.insert(r) } else { self.under.remove(r) };
                changed.push(r);
                queue.push_back(r);
            }
        }
        while let Some(x) = queue.pop_front() {
            let v = self.seed.contains(x) || self.under.contains(x);
            let kids: Vec<u32> = self.children.get(x).to_vec();
            for c in kids {
                if v != self.under.contains(c) {
                    if v { self.under.insert(c) } else { self.under.remove(c) };
                    changed.push(c);
                    queue.push_back(c);
                }
            }
        }
        for r in leaves {
            let now = h.parent(r).is_some_and(|p| self.seed.contains(p) || self.under.contains(p));
            if now != self.under.contains(r) {
                if now { self.under.insert(r) } else { self.under.remove(r) };
                changed.push(r);
            }
        }
        changed
    }
}

/// 上向き (seed の上司全員) の状態。 x の答え = x の下 (何段下でも) に seed が居る。 row ごとに 「子のうち、 seed か答えが
/// 真の子の数」 (`cnt`) を持ち、 答え = `cnt` が 1 以上。 子の真偽が変わったら親の `cnt` を動かし、 親の答えが変わった時
/// だけ更に上へ伝える (伝わるのは答えが変わる row の数だけ、 深さによらない)。
///
/// 数で持つと輪が自分を支える (輪の row どうしが数え合って、 seed が居なくなっても真のまま)。 真の row の居る輪は覚えておき、
/// 輪の row の `cnt` には輪の外の子だけを数え、 輪ごとに 「輪の row の `cnt` と輪の上の seed の和」 (`cyc_sum`) を持つ。 輪の
/// row は輪につながる全員の上なので、 答え = `cyc_sum` が自分の seed を除いて 1 以上。 輪の row の親は輪の row なので、 輪から
/// 上へは伝わらない。 seed につながらない輪は覚えなくてよい (全員 0 で、 数え合う数が無い)。
///
/// 輪が真になるのは (1) 伝える途中で、 この回に真にした row (か伝え始めた row) に戻った時、 (2) 下に seed の居る row を
/// 自分の下へ付け替えた時 (新しい親の側は既に真なので、 伝えるのが途中で止まる)。 (1) は伝える道で見つかり、 (2) だけ新しい
/// 親から上へたどる (深さに比例)。 下に seed の居ない row の付け替え (ほとんど) は親の表を 1 回書くだけ。
struct Above {
    parent: RowMap,
    seed: std::collections::BTreeSet<u32>,
    /// 子 (輪の row は輪の外の子) のうち seed か答えが真の数 (0 は持たない)。
    cnt: RowMap,
    /// 覚えている輪の row → 輪の番号。
    cyc_of: std::collections::BTreeMap<u32, u32>,
    /// 輪の番号 → 輪の row の `cnt` と輪の上の seed の和。
    cyc_sum: std::collections::BTreeMap<u32, u64>,
    next_cyc: u32,
}

/// たどった row の列と、 それに居るかの判定 (浅いうちは列を線形に見る、 長くなったら集合に)。
struct Trail {
    rows: Vec<u32>,
    set: Option<std::collections::BTreeSet<u32>>,
}

impl Trail {
    fn new(x: u32) -> Trail {
        Trail { rows: vec![x], set: None }
    }

    fn contains(&self, x: u32) -> bool {
        match &self.set {
            Some(s) => s.contains(&x),
            None => self.rows.contains(&x),
        }
    }

    fn push(&mut self, x: u32) {
        self.rows.push(x);
        match self.set.as_mut() {
            Some(s) => {
                s.insert(x);
            }
            None if self.rows.len() > 32 => self.set = Some(self.rows.iter().copied().collect()),
            None => {}
        }
    }
}

impl Above {
    fn new(dense: u32) -> Self {
        Above {
            parent: RowMap::new(dense),
            seed: Default::default(),
            cnt: RowMap::new(dense),
            cyc_of: Default::default(),
            cyc_sum: Default::default(),
            next_cyc: 0,
        }
    }

    fn cnt(&self, x: u32) -> u64 {
        self.cnt.get(x).map_or(0, u64::from)
    }

    fn answer(&self, x: u32) -> bool {
        match self.cyc_of.get(&x) {
            Some(id) => self.cyc_sum[id] > u64::from(self.seed.contains(&x)),
            None => self.cnt(x) > 0,
        }
    }

    /// 親へ見せる真偽 (輪の外の row だけ)。
    fn hot(&self, x: u32) -> bool {
        self.seed.contains(&x) || self.cnt(x) > 0
    }

    fn add_cnt(&mut self, x: u32, add: bool) -> (u64, u64) {
        let old = self.cnt(x);
        let new = if add { old + 1 } else { old - 1 };
        if new == 0 { self.cnt.remove(x) } else { self.cnt.insert(x, u32::try_from(new).expect("子の数")) };
        (old, new)
    }

    /// 輪の row (x から親をたどって x に戻るまで)。
    fn cycle(&self, x: u32) -> Vec<u32> {
        let mut out = vec![x];
        let mut cur = self.parent.get(x).expect("輪の row の親");
        while cur != x {
            out.push(cur);
            cur = self.parent.get(cur).expect("輪の row の親");
        }
        out
    }

    /// 輪の和を ±1。 和が 0 / 1 をまたぐと輪の row の答えが変わりうる (1 は、 seed がその row 自身だけの時)。
    fn add_cyc(&mut self, x: u32, id: u32, add: bool, touched: &mut Vec<u32>) {
        let s = self.cyc_sum.get_mut(&id).expect("輪の和");
        let old = *s;
        *s = if add { old + 1 } else { old - 1 };
        if old.min(*s) <= 1 {
            touched.extend(self.cycle(x));
        }
    }

    /// 輪 (`rows` の順に、 各 row の親が次の row、 最後の row の親が最初の row) を覚える。 各 row の `cnt` は輪の上の子
    /// (1 つ前の row) の分を含まないこと。
    fn remember(&mut self, rows: &[u32], touched: &mut Vec<u32>) {
        let id = self.next_cyc;
        self.next_cyc += 1;
        let mut sum = 0;
        for &y in rows {
            sum += self.cnt(y) + u64::from(self.seed.contains(&y));
            self.cyc_of.insert(y, id);
        }
        self.cyc_sum.insert(id, sum);
        touched.extend_from_slice(rows);
    }

    /// x0 の親へ見せる真偽が変わった: 親の `cnt` を ±1 して、 答えが変わったら上へ伝える。 足す時、 この回に真にした row
    /// (か x0) に戻ったら輪: 戻った所から先の row が輪で、 輪の上の子の分を引いて覚える。 引く時は輪に入らない (真の row の
    /// 居る輪は覚えてある)。
    fn bump(&mut self, x0: u32, add: bool, touched: &mut Vec<u32>) {
        let Some(p) = self.parent.get(x0) else { return };
        let mut trail = Trail::new(x0);
        let mut x = p;
        loop {
            if let Some(&id) = self.cyc_of.get(&x) {
                self.add_cnt(x, add);
                self.add_cyc(x, id, add, touched);
                return;
            }
            if add && trail.contains(x) {
                let at = trail.rows.iter().position(|&y| y == x).expect("たどった row");
                let rows = trail.rows.split_off(at);
                for &y in &rows[1..] {
                    self.add_cnt(y, false);
                }
                self.remember(&rows, touched);
                return;
            }
            let (old, new) = self.add_cnt(x, add);
            if (old > 0) == (new > 0) {
                return;
            }
            touched.push(x);
            if self.seed.contains(&x) {
                return;
            }
            trail.push(x);
            match self.parent.get(x) {
                Some(p) => x = p,
                None => return,
            }
        }
    }

    fn set_seed(&mut self, s: u32, on: bool, touched: &mut Vec<u32>) {
        if self.seed.contains(&s) == on {
            return;
        }
        if on { self.seed.insert(s) } else { self.seed.remove(&s) };
        touched.push(s);
        if let Some(&id) = self.cyc_of.get(&s) {
            self.add_cyc(s, id, on, touched);
        } else if self.cnt(s) == 0 {
            self.bump(s, on, touched);
        }
    }

    /// c を親から外す。 c が覚えた輪の上なら、 輪が c を根とする鎖にほどける。
    fn cut(&mut self, c: u32, touched: &mut Vec<u32>) {
        let Some(id) = self.cyc_of.remove(&c) else {
            if self.hot(c) {
                self.bump(c, false, touched);
            }
            self.parent.remove(c);
            return;
        };
        let p = self.parent.remove(c).expect("輪の row の親");
        self.cyc_sum.remove(&id);
        // 鎖は p (一番下) から c まで。 下から数え直す
        let mut chain = vec![p];
        let mut cur = p;
        while cur != c {
            cur = self.parent.get(cur).expect("輪の row の親");
            chain.push(cur);
        }
        let mut below = false;
        for y in chain {
            self.cyc_of.remove(&y);
            if below {
                self.add_cnt(y, true);
            }
            below = self.hot(y);
            touched.push(y);
        }
    }

    /// 根 c を q の子にする。
    fn link(&mut self, c: u32, q: u32, touched: &mut Vec<u32>) {
        self.parent.insert(c, q);
        if !self.hot(c) {
            // 輪ができても seed につながらない (c の木に seed が居ない)
            return;
        }
        if self.cnt(c) > 0 {
            // c の下に seed が居る: q が c の下なら、 q の側は既に真で伝えるのが c まで届かないので、 たどって確かめる。
            // 道の途中で (覚えていない、 seed につながらない) 輪に入ったら c には着かない
            let mut trail = Trail::new(q);
            let mut cur = q;
            while cur != c && !self.cyc_of.contains_key(&cur) {
                match self.parent.get(cur) {
                    Some(p) if !trail.contains(p) => {
                        trail.push(p);
                        cur = p;
                    }
                    _ => break,
                }
            }
            if cur == c {
                // 輪 (q → … → c → q): 輪の row の cnt から輪の上の子 (道の 1 つ下) の分を引く
                let rows = trail.rows;
                let hots: Vec<bool> = rows.iter().map(|&y| self.hot(y)).collect();
                for i in 1..rows.len() {
                    if hots[i - 1] {
                        self.add_cnt(rows[i], false);
                    }
                }
                self.remember(&rows, touched);
                return;
            }
        }
        self.bump(c, true, touched);
    }

    /// c の親を `to` にする。 下に seed の居ない輪の外の row (ほとんど) は親の表を 1 回書くだけ。
    fn reparent(&mut self, c: u32, to: Option<u32>, touched: &mut Vec<u32>) {
        if !self.hot(c) && !self.cyc_of.contains_key(&c) {
            match to {
                Some(q) => self.parent.insert(c, q),
                None => self.parent.remove(c),
            };
            return;
        }
        if self.parent.get(c) == to {
            return;
        }
        self.cut(c, touched);
        if let Some(q) = to {
            self.link(c, q, touched);
        }
    }

    /// 親の表と seed から全部組み直す (最初の poll / find / 大きい batch)。 seed を 1 つずつ足す (どの row も 0 → 1 は 1 回
    /// なので全体で row の数に比例)。 答えが真だった row と真になった row を返す。
    fn rebuild(&mut self) -> Vec<u32> {
        let mut touched: Vec<u32> = self.cnt.keys().chain(self.cyc_of.keys().copied()).filter(|&x| self.answer(x)).collect();
        let seeds = std::mem::take(&mut self.seed);
        self.cnt.clear();
        self.cyc_of.clear();
        self.cyc_sum.clear();
        let mut scratch = Vec::new();
        for s in seeds {
            self.set_seed(s, true, &mut scratch);
        }
        touched.extend(self.cnt.keys().chain(self.cyc_of.keys().copied()).filter(|&x| self.answer(x)));
        touched
    }
}

/// 階層の向きごとの状態。
enum Hier {
    Down(Tree),
    Up(Above),
}

impl Hier {
    /// `dense` = ページに置く local の上限 ([`Engine::dense_local_limit`])。
    fn new(up: bool, dense: u32) -> Hier {
        if up { Hier::Up(Above::new(dense)) } else { Hier::Down(Tree::new(dense)) }
    }

    fn set_seed(&mut self, s: u32, on: bool, touched: &mut Vec<u32>) {
        match self {
            Hier::Down(t) => {
                if on { t.seed.insert(s) } else { t.seed.remove(s) };
            }
            Hier::Up(a) => a.set_seed(s, on, touched),
        }
    }

    /// find 用の答え (下向きは親をたどる、 `memo` = たどって決めた答え)。
    fn find_answer(&self, x: u32, h: &HierRef, memo: &mut Option<std::collections::BTreeMap<u32, bool>>) -> bool {
        match self {
            Hier::Down(t) => t.resolve(x, h, memo),
            Hier::Up(a) => a.answer(x),
        }
    }

    /// 購読で持っている答え。
    fn answer(&self, x: u32) -> bool {
        match self {
            Hier::Down(t) => t.under.contains(x),
            Hier::Up(a) => a.answer(x),
        }
    }

    /// 親の付け替えと seed の出入りを当てて、 答えが変わりうる row を返す。
    fn apply(&mut self, dp: &enchudb_engine::KeyedDelta, ds: &LiveDelta, h: &HierRef) -> Vec<u32> {
        use std::collections::BTreeSet;
        let local = |e: EntityId| enchudb_oplog::eid_local(e);
        // 外れた ref (付け替えは added で上書き)
        let mut readded: Vec<EntityId> = dp.added.iter().map(|x| x.0).collect();
        readded.sort_unstable();
        let cut: Vec<u32> = dp.removed.iter().filter(|(e, _)| readded.binary_search(e).is_err()).map(|(e, _)| local(*e)).collect();
        match self {
            Hier::Down(tree) => {
                // 答えを決め直す row: 親が変わった row と、 seed の出入りした row の子
                let mut roots: BTreeSet<u32> = dp.removed.iter().chain(dp.added.iter()).map(|(e, _)| local(*e)).collect();
                for &(e, p) in &dp.removed {
                    tree.children.remove(p as u32, local(e));
                }
                for &(e, p) in &dp.added {
                    tree.children.insert(p as u32, local(e));
                }
                for &e in &ds.removed {
                    tree.seed.remove(local(e));
                }
                for &e in &ds.added {
                    tree.seed.insert(local(e));
                }
                for &e in ds.removed.iter().chain(ds.added.iter()) {
                    let x = local(e);
                    roots.extend(tree.children.get(x).iter().copied());
                }
                tree.settle(roots, h)
            }
            Hier::Up(a) => {
                let mut touched = Vec::new();
                // 付け替えが多い (最初の poll は全 row) 時は組み直す: 子の居る row の付け替えは 1 回ずつだと深さに比例
                if (cut.len() + dp.added.len()) * 8 > a.parent.len() {
                    for &c in &cut {
                        a.parent.remove(c);
                    }
                    for &(e, p) in &dp.added {
                        a.parent.insert(local(e), p as u32);
                    }
                    for &e in &ds.removed {
                        a.seed.remove(&local(e));
                        touched.push(local(e));
                    }
                    for &e in &ds.added {
                        a.seed.insert(local(e));
                        touched.push(local(e));
                    }
                    touched.extend(a.rebuild());
                    return touched;
                }
                for &c in &cut {
                    a.reparent(c, None, &mut touched);
                }
                for &(e, p) in &dp.added {
                    a.reparent(local(e), Some(p as u32), &mut touched);
                }
                for &e in &ds.removed {
                    a.set_seed(local(e), false, &mut touched);
                }
                for &e in &ds.added {
                    a.set_seed(local(e), true, &mut touched);
                }
                touched
            }
        }
    }
}

/// 配下の購読の状態。
struct UnderState {
    hier: Hier,
    /// この query の条件を満たす row。
    filt: RowSet,
    /// 最後に渡した row。
    reported: RowSet,
}

/// [`UnderQuery::subscribe`] の戻り値。 階層の配下 (または上) の row の出入りを購読する。
pub struct LiveUnder {
    eng: Arc<Engine>,
    /// (親の ref の鍵付きの購読, seed, 結果を絞る条件)
    live: Option<(enchudb_engine::LiveKeyed, enchudb_engine::LiveQuery, enchudb_engine::LiveQuery)>,
    state: std::sync::Mutex<UnderState>,
}

impl LiveUnder {
    /// 前回 poll からの差分 (昇順)。 同じ row が両方に居たら 「消えて、 別物として入り直した」。
    pub fn poll(&self) -> LiveDelta {
        use std::collections::BTreeSet;
        let Some((parents, seeds, filter)) = &self.live else { return LiveDelta::default() };
        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let UnderState { hier, filt, reported } = &mut *st;
        let peer = self.eng.peer_id();
        let local = |e: EntityId| enchudb_oplog::eid_local(e);
        let (dp, ds, df) = (parents.poll(&self.eng), seeds.poll(&self.eng), filter.poll(&self.eng));
        // 入り直した row (eid の使い回し) は別物: 答えが同じでも出て入り直す
        let mut reborn: BTreeSet<u32> = dp.reentered.iter().map(|&e| local(e)).collect();
        let rs: BTreeSet<EntityId> = df.removed.iter().copied().collect();
        reborn.extend(df.added.iter().filter(|e| rs.contains(e)).map(|&e| local(e)));
        let mut touched = parents.with_reported(|get| {
            let parent = |x: u32| get(enchudb_oplog::make_eid(peer, x)).map(|p| p as u32);
            hier.apply(&dp, &ds, &HierRef { parent: &parent })
        });
        for &e in &df.removed {
            filt.remove(local(e));
            touched.push(local(e));
        }
        for &e in &df.added {
            filt.insert(local(e));
            touched.push(local(e));
        }
        touched.extend(reborn.iter().copied());
        touched.sort_unstable();
        touched.dedup();
        let mut d = LiveDelta::default();
        for x in touched {
            let now = hier.answer(x) && filt.contains(x);
            let was = reported.contains(x);
            let e = enchudb_oplog::make_eid(peer, x);
            match (was, now) {
                (false, true) => {
                    reported.insert(x);
                    d.added.push(e);
                }
                (true, false) => {
                    reported.remove(x);
                    d.removed.push(e);
                }
                (true, true) if reborn.contains(&x) => {
                    d.removed.push(e);
                    d.added.push(e);
                }
                _ => {}
            }
        }
        d
    }
}

// ─────────────────────────── 到達 (辺の table をたどる再帰) ───────────────────────────

/// [`Query::reachable`] の戻り値。 辺の table をたどって届く row を引く / 購読する。
pub struct ReachQuery<'a> {
    rows: Query<'a>,
    edges: Query<'a>,
    src_col: String,
    dst_col: String,
    seeds: Query<'a>,
}

/// 到達の計画。
struct ReachPlan {
    /// 結果を絞る条件
    filter: Vec<enchudb_engine::LivePred>,
    /// seed の条件
    seeds: Vec<enchudb_engine::LivePred>,
    /// 辺の row の条件
    edges: Vec<enchudb_engine::LivePred>,
    /// 辺の (始点, 終点) の ref 列
    src: u16,
    dst: u16,
}

impl<'a> ReachQuery<'a> {
    fn plan(self) -> Result<Option<ReachPlan>, SchemaError> {
        let bad = |m: String| Err(SchemaError::BadValue(m));
        let (rows, edges, seeds) = (self.rows, self.edges, self.seeds);
        for q in [&rows, &edges, &seeds] {
            if q.limit.is_some() || q.order.is_some() {
                return bad("reachable: limit / order_by are not supported".into());
            }
        }
        let t = rows.table;
        if !std::ptr::eq(t, seeds.table) {
            return bad(format!("reachable: seeds must be a query on {}", t.name));
        }
        let e = &edges.table;
        let col = |name: &str| -> Result<u16, SchemaError> {
            let cd = e.col(name).cloned();
            let points = cd.as_ref().is_some_and(|c| c.ty == ColumnType::Ref)
                && e.relations.iter().any(|r| r.from_col.eq_ignore_ascii_case(name) && r.to_table.eq_ignore_ascii_case(&t.name));
            match cd.filter(|_| points) {
                Some(c) => Ok(c.himo_id),
                None => Err(SchemaError::BadValue(format!("reachable: {name} is not a ref column of {} pointing to {}", e.name, t.name))),
            }
        };
        let (src, dst) = (col(&self.src_col)?, col(&self.dst_col)?);
        let (Some(filter), Some(sd), Some(ed)) = (rows.live_preds()?, seeds.live_preds()?, edges.live_preds()?) else { return Ok(None) };
        Ok(Some(ReachPlan { filter, seeds: sd, edges: ed, src, dst }))
    }

    /// 今届く row (昇順)。
    pub fn find(self) -> Result<Vec<EntityId>, SchemaError> {
        let eng = self.rows.db.arc_engine();
        let io = |e: std::io::Error| SchemaError::BadValue(e.to_string());
        let Some(p) = self.plan()? else { return Ok(Vec::new()) };
        // #731: row は local (世代 | 場所)。 消えた行と、 その場所を使い回した行は別の row (辺は消えた行を指したまま)
        let peer = eng.peer_id();
        let local = |e: EntityId| enchudb_oplog::eid_local(e);
        let mut add = Vec::new();
        for e in eng.find_by(p.edges).map_err(io)? {
            if let (Some(s), Some(d)) = (eng.get_by_id(e, p.src), eng.get_by_id(e, p.dst)) {
                add.push((s as u32, d as u32, local(e)));
            }
        }
        let seeds: Vec<u32> = eng.find_by(p.seeds).map_err(io)?.into_iter().map(local).collect();
        let mut g = Graph::new(eng.dense_local_limit());
        g.update(&[], &add, &[], &seeds);
        let mut out: Vec<EntityId> =
            eng.find_by(p.filter).map_err(io)?.into_iter().filter(|&e| g.reached(local(e))).map(|e| enchudb_oplog::make_eid(peer, local(e))).collect();
        out.sort_unstable();
        Ok(out)
    }

    /// 今届く row の数。
    pub fn count(self) -> Result<usize, SchemaError> {
        Ok(self.find()?.len())
    }

    /// 届く row の出入りを購読する。 初回 poll は登録時点の全部が `added`。 辺の row の出入り・付け替え、 seed の出入り、
    /// この query の条件の変化で届く。
    pub fn subscribe(self) -> Result<LiveReach, SchemaError> {
        let eng = self.rows.db.arc_engine();
        let io = |e: std::io::Error| SchemaError::BadValue(e.to_string());
        let state = std::sync::Mutex::new(ReachState::new(eng.dense_local_limit()));
        let Some(p) = self.plan()? else { return Ok(LiveReach { eng, live: None, state }) };
        let src = eng.subscribe_keyed(p.edges.clone(), Vec::new(), p.src).map_err(io)?;
        let dst = eng.subscribe_keyed(p.edges, Vec::new(), p.dst).map_err(io)?;
        let seeds = eng.subscribe(p.seeds).map_err(io)?;
        let filter = eng.subscribe(p.filter).map_err(io)?;
        Ok(LiveReach { eng, live: Some(ReachLive { src, dst, seeds, filter }), state })
    }
}

/// 辺 (始点, 終点, 辺の row) と seed、 届く row と、 その row を届かせている辺の始点 (支え)。 row は local eid。
///
/// 支えは seed か届く row で、 支えをたどると必ず seed に着く (支えの森、 輪にならない)。 seed 自身も、 辺をたどって
/// 戻ってくれば届く。 支えを付け替える時は、 新しい支えから支えをたどって、 自分を通らずに seed に着くことを確かめる
/// (たどる長さは支えの森の深さ、 探している row は支えを外してあるので、 自分を通る鎖は seed に着かない)。 辺を足しても、 既に届く row の支えは変えない。
///
/// 1 回の poll で、 辺と seed を消して足し (置くだけ)、 支えの辺が消えた row と外れた seed が支えていた row の支えを
/// 外して探し直す: 元の支え → 入ってくる辺の始点の順に、 seed に着く支えを探す (付け替えた辺の新しい始点も候補、
/// 見つかればその先は見ない)。 見つからない row は外し、 その row が支えていた row も探し直す。 最後に、 外した
/// row のうち届く支えを持つもの・足した辺の先・入った seed の先から幅優先に広げる。
///
/// 支えられている row の一覧は持たない: 支えは辺の始点なので、 x が支える row = x から出る辺の先で支えが x のもの。
struct Graph {
    /// 始点 → (終点, 辺の row)
    out: Adj,
    /// 終点 → (始点, 辺の row)
    inn: Adj,
    seed: std::collections::BTreeSet<u32>,
    /// 届く row → 支え
    sup: RowMap,
}

/// local eid → u32 の表。 4096 row ずつのページで、 触ったページだけ持つ。 到達の支えは 1 回の poll で 10 万 row 規模を
/// 書き換え、 BTreeMap の出し入れがプロファイルの上位だった (row は table の範囲の local eid なので、 ページは詰まる)。
///
/// #731: 場所を使い回した行の local (世代 | 場所、 `dense` 以上) はページでなく木 (`over`) に置く。 世代の付いた local は世代ごとに
/// 別のページに散る (同じ場所のページの行が世代の数のページに分かれる) ので、 ページに置くと使い回しの多い表でページが行の数の
/// 何十倍にもなる。 [`RowSet`] / [`Adj`] も同じ。
struct RowMap {
    pages: Vec<Option<Box<[u32]>>>,
    over: std::collections::BTreeMap<u32, u32>,
    dense: u32,
    len: usize,
}

impl RowMap {
    /// 値の無い印。
    const NONE: u32 = u32::MAX;
    const BITS: u32 = 12;

    /// `dense` = ページに置く local の上限 ([`Engine::dense_local_limit`])。
    fn new(dense: u32) -> Self {
        RowMap { pages: Vec::new(), over: std::collections::BTreeMap::new(), dense, len: 0 }
    }

    fn slot(x: u32) -> (usize, usize) {
        ((x >> Self::BITS) as usize, (x & ((1 << Self::BITS) - 1)) as usize)
    }

    fn get(&self, x: u32) -> Option<u32> {
        if x >= self.dense {
            return self.over.get(&x).copied();
        }
        let (p, i) = Self::slot(x);
        let v = self.pages.get(p)?.as_ref()?[i];
        (v != Self::NONE).then_some(v)
    }

    fn contains(&self, x: u32) -> bool {
        self.get(x).is_some()
    }

    fn insert(&mut self, x: u32, v: u32) -> Option<u32> {
        debug_assert!(v != Self::NONE);
        if x >= self.dense {
            let old = self.over.insert(x, v);
            if old.is_none() {
                self.len += 1;
            }
            return old;
        }
        let (p, i) = Self::slot(x);
        if self.pages.len() <= p {
            self.pages.resize_with(p + 1, || None);
        }
        let page = self.pages[p].get_or_insert_with(|| vec![Self::NONE; 1 << Self::BITS].into_boxed_slice());
        let old = std::mem::replace(&mut page[i], v);
        if old == Self::NONE {
            self.len += 1;
            None
        } else {
            Some(old)
        }
    }

    fn remove(&mut self, x: u32) -> Option<u32> {
        if x >= self.dense {
            let old = self.over.remove(&x)?;
            self.len -= 1;
            return Some(old);
        }
        let (p, i) = Self::slot(x);
        let page = self.pages.get_mut(p)?.as_mut()?;
        let old = std::mem::replace(&mut page[i], Self::NONE);
        (old != Self::NONE).then(|| {
            self.len -= 1;
            old
        })
    }

    fn len(&self) -> usize {
        self.len
    }

    /// 値の在る row (昇順)。 ページを全部なめる (組み直し用)。 木の row (`dense` 以上) はページの row より後。
    fn keys(&self) -> impl Iterator<Item = u32> + '_ {
        self.pages
            .iter()
            .enumerate()
            .filter_map(|(p, q)| q.as_ref().map(|q| (p, q)))
            .flat_map(|(p, q)| {
                q.iter().enumerate().filter(|&(_, &v)| v != Self::NONE).map(move |(i, _)| ((p as u32) << Self::BITS) | i as u32)
            })
            .chain(self.over.keys().copied())
    }

    fn clear(&mut self) {
        self.pages.clear();
        self.over.clear();
        self.len = 0;
    }
}

/// local eid → (相手, 辺の row) の昇順の並び (4096 row ずつのページ)。 到達の辺の索引: 届く row を広げるたびに出る辺を
/// 引くので、 BTreeSet の (始点, 終点, 辺) の範囲引きより、 row の並びを 1 回引く方が速い。 `dense` 以上の local は木
/// ([`RowMap`] の #731)。
struct Adj<T = (u32, u32)> {
    pages: Vec<Option<Box<[Vec<T>]>>>,
    over: std::collections::BTreeMap<u32, Vec<T>>,
    dense: u32,
}

impl Adj<(u32, u32)> {
    /// x から o への辺が在るか。
    fn has(&self, x: u32, o: u32) -> bool {
        let v = self.get(x);
        let i = v.partition_point(|&(a, _)| a < o);
        v.get(i).is_some_and(|&(a, _)| a == o)
    }
}

impl<T: Ord + Copy> Adj<T> {
    const BITS: u32 = 12;

    fn new(dense: u32) -> Self {
        Adj { pages: Vec::new(), over: std::collections::BTreeMap::new(), dense }
    }

    fn slot(x: u32) -> (usize, usize) {
        ((x >> Self::BITS) as usize, (x & ((1 << Self::BITS) - 1)) as usize)
    }

    fn get(&self, x: u32) -> &[T] {
        if x >= self.dense {
            return self.over.get(&x).map_or(&[], |v| v.as_slice());
        }
        let (p, i) = Self::slot(x);
        match self.pages.get(p).and_then(|q| q.as_ref()) {
            Some(q) => &q[i],
            None => &[],
        }
    }

    fn insert(&mut self, x: u32, e: T) -> bool {
        let v = if x >= self.dense {
            self.over.entry(x).or_default()
        } else {
            let (p, i) = Self::slot(x);
            if self.pages.len() <= p {
                self.pages.resize_with(p + 1, || None);
            }
            &mut self.pages[p].get_or_insert_with(|| (0..1 << Self::BITS).map(|_| Vec::new()).collect())[i]
        };
        match v.binary_search(&e) {
            Ok(_) => false,
            Err(j) => {
                if v.len() < 4 {
                    // 辺の少ない row (ほとんど) は詰めて持つ
                    v.reserve_exact(1);
                }
                v.insert(j, e);
                true
            }
        }
    }

    fn remove(&mut self, x: u32, e: T) -> bool {
        if x >= self.dense {
            let Some(v) = self.over.get_mut(&x) else { return false };
            let Ok(j) = v.binary_search(&e) else { return false };
            v.remove(j);
            if v.is_empty() {
                self.over.remove(&x);
            }
            return true;
        }
        let (p, i) = Self::slot(x);
        let Some(v) = self.pages.get_mut(p).and_then(|q| q.as_mut()).map(|q| &mut q[i]) else { return false };
        match v.binary_search(&e) {
            Ok(j) => {
                v.remove(j);
                if v.is_empty() {
                    *v = Vec::new();
                }
                true
            }
            Err(_) => false,
        }
    }
}

/// local eid の集合 (4096 row ずつのビットのページ、 触ったページだけ持つ)。 購読の 「条件を満たす row」 は table の
/// 全 row になりうる (100 万 row で BTreeSet は数十 MB、 ビットなら 128 KB) し、 poll ごとに出入りした row の数だけ引く。
/// `dense` 以上の local は木 ([`RowMap`] の #731)。
struct RowSet {
    pages: Vec<Option<Box<[u64]>>>,
    over: std::collections::BTreeSet<u32>,
    dense: u32,
}

impl RowSet {
    const BITS: u32 = 12;

    fn new(dense: u32) -> Self {
        RowSet { pages: Vec::new(), over: std::collections::BTreeSet::new(), dense }
    }

    fn slot(x: u32) -> (usize, usize, u64) {
        ((x >> Self::BITS) as usize, ((x >> 6) & ((1 << (Self::BITS - 6)) - 1)) as usize, 1 << (x & 63))
    }

    fn contains(&self, x: u32) -> bool {
        if x >= self.dense {
            return self.over.contains(&x);
        }
        let (p, w, b) = Self::slot(x);
        self.pages.get(p).and_then(|q| q.as_ref()).is_some_and(|q| q[w] & b != 0)
    }

    /// 無かったら true。
    fn insert(&mut self, x: u32) -> bool {
        if x >= self.dense {
            return self.over.insert(x);
        }
        let (p, w, b) = Self::slot(x);
        if self.pages.len() <= p {
            self.pages.resize_with(p + 1, || None);
        }
        let q = self.pages[p].get_or_insert_with(|| vec![0; 1 << (Self::BITS - 6)].into_boxed_slice());
        let new = q[w] & b == 0;
        q[w] |= b;
        new
    }

    /// 在ったら true。
    fn remove(&mut self, x: u32) -> bool {
        if x >= self.dense {
            return self.over.remove(&x);
        }
        let (p, w, b) = Self::slot(x);
        match self.pages.get_mut(p).and_then(|q| q.as_mut()) {
            Some(q) => {
                let had = q[w] & b != 0;
                q[w] &= !b;
                had
            }
            None => false,
        }
    }
}

impl Graph {
    fn new(dense: u32) -> Self {
        Graph { out: Adj::new(dense), inn: Adj::new(dense), seed: Default::default(), sup: RowMap::new(dense) }
    }

    fn outs(&self, x: u32) -> impl Iterator<Item = u32> + '_ {
        self.out.get(x).iter().map(|t| t.0)
    }

    fn ins(&self, x: u32) -> impl Iterator<Item = u32> + '_ {
        self.inn.get(x).iter().map(|t| t.0)
    }

    fn reached(&self, x: u32) -> bool {
        self.sup.contains(x)
    }

    /// x が支えている row。
    fn kids(&self, x: u32) -> Vec<u32> {
        let mut v: Vec<u32> = self.outs(x).filter(|&y| self.sup.get(y) == Some(x)).collect();
        v.dedup();
        v
    }

    /// w から辺を出して届かせられるか (seed か、 届く row)。
    fn source(&self, w: u32) -> bool {
        self.seed.contains(&w) || self.sup.contains(w)
    }

    /// w が支えになれるか: w から支えをたどって seed に着く。 支えを探している row (支えを外してある) を通る鎖は着かない
    /// ので、 探している row 自身を通る鎖 (輪) も着かない。 鎖は輪にならないので、 届く row の数より長くはならない —
    /// 超えたら支えの森が壊れている: debug では panic (止まらずに気づく)、 release では着かない側 (外して広げ直す) に倒す。
    fn chain_ok(&self, mut w: u32) -> bool {
        for _ in 0..=self.sup.len() {
            if self.seed.contains(&w) {
                return true;
            }
            match self.sup.get(w) {
                Some(p) => w = p,
                None => return false,
            }
        }
        debug_assert!(false, "到達: 支えの鎖が輪になっている (row {w})");
        false
    }

    fn set_sup(&mut self, x: u32, w: u32) {
        self.sup.insert(x, w);
    }

    /// x の支えを外して `pending` に積む (支えていなければ何もしない)。
    fn unhook(&mut self, x: u32, pending: &mut Vec<(u32, u32)>) {
        if let Some(old) = self.sup.remove(x) {
            pending.push((x, old));
        }
    }

    /// 辺を `del` だけ消して `add` だけ足し、 seed を `unseed` だけ外して `seed` だけ入れる。 届くかが変わりうる row を返す。
    fn update(&mut self, del: &[(u32, u32, u32)], add: &[(u32, u32, u32)], unseed: &[u32], seed: &[u32]) -> Vec<u32> {
        // 1. 辺と seed を消して足す (置くだけ)。 支えの辺が消えた row と、 外れた seed が支えていた row を覚える
        let mut roots: Vec<u32> = Vec::new();
        for &(s, d, r) in del {
            if self.out.remove(s, (d, r)) {
                self.inn.remove(d, (s, r));
                if self.sup.get(d) == Some(s) && !self.out.has(s, d) {
                    roots.push(d);
                }
            }
        }
        for &s in unseed {
            if self.seed.remove(&s) {
                roots.extend(self.kids(s));
            }
        }
        for &(s, d, r) in add {
            if self.out.insert(s, (d, r)) {
                self.inn.insert(d, (s, r));
            }
        }
        let fresh: Vec<u32> = seed.iter().copied().filter(|&s| self.seed.insert(s)).collect();
        // 2. 支えを探し直す (探している間は、 その row を通る鎖は seed に着かない)
        let mut pending: Vec<(u32, u32)> = Vec::new();
        for x in roots {
            self.unhook(x, &mut pending);
        }
        let mut gone: Vec<u32> = Vec::new();
        while let Some((x, old)) = pending.pop() {
            let has_old = self.out.has(old, x);
            let alt = if has_old && self.chain_ok(old) { Some(old) } else { self.ins(x).find(|&w| w != old && self.chain_ok(w)) };
            match alt {
                Some(w) => self.set_sup(x, w),
                None => {
                    gone.push(x);
                    for y in self.kids(x) {
                        self.unhook(y, &mut pending);
                    }
                }
            }
        }
        // 3. 広げる: 外した row のうち届く支えを持つもの、 足した辺の先、 入った seed の先から (幅優先)
        let mut queue: std::collections::VecDeque<(u32, u32)> = std::collections::VecDeque::new();
        for &x in &gone {
            if let Some(w) = self.ins(x).find(|&w| self.source(w)) {
                queue.push_back((w, x));
            }
        }
        for &(s, d, _) in add {
            queue.push_back((s, d));
        }
        for &s in &fresh {
            queue.extend(self.outs(s).map(|y| (s, y)));
        }
        let mut touched = gone;
        while let Some((w, x)) = queue.pop_front() {
            if self.reached(x) || !self.source(w) {
                continue;
            }
            self.set_sup(x, w);
            touched.push(x);
            let next: Vec<u32> = self.outs(x).filter(|&y| !self.reached(y)).collect();
            queue.extend(next.into_iter().map(|y| (x, y)));
        }
        touched
    }
}

/// 鍵付きの購読の差分 `k` を当てる前の、 row `e` の鍵。 `now` = 当てた後 (渡し済みの鍵)。 差分は eid の昇順。
fn key_before(k: &enchudb_engine::KeyedDelta, e: EntityId, now: Option<u64>) -> Option<u64> {
    match k.removed.binary_search_by_key(&e, |x| x.0) {
        Ok(i) => Some(k.removed[i].1),
        Err(_) if k.added.binary_search_by_key(&e, |x| x.0).is_ok() => None,
        Err(_) => now,
    }
}

/// 到達の購読の元。
struct ReachLive {
    /// 辺の row の始点 / 終点の鍵付きの購読
    src: enchudb_engine::LiveKeyed,
    dst: enchudb_engine::LiveKeyed,
    seeds: enchudb_engine::LiveQuery,
    filter: enchudb_engine::LiveQuery,
}

/// 到達の購読の状態。
struct ReachState {
    graph: Graph,
    /// この query の条件を満たす row。
    filt: RowSet,
    /// 最後に渡した row。
    reported: RowSet,
}

impl ReachState {
    fn new(dense: u32) -> Self {
        ReachState { graph: Graph::new(dense), filt: RowSet::new(dense), reported: RowSet::new(dense) }
    }
}

/// [`ReachQuery::subscribe`] の戻り値。 辺の table をたどって届く row の出入りを購読する。
pub struct LiveReach {
    eng: Arc<Engine>,
    live: Option<ReachLive>,
    state: std::sync::Mutex<ReachState>,
}

impl LiveReach {
    /// 前回 poll からの差分 (昇順)。 同じ row が両方に居たら 「消えて、 別物として入り直した」。
    pub fn poll(&self) -> LiveDelta {
        use std::collections::BTreeSet;
        let Some(lv) = &self.live else { return LiveDelta::default() };
        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let ReachState { graph, filt, reported } = &mut *st;
        let peer = self.eng.peer_id();
        let local = |e: EntityId| enchudb_oplog::eid_local(e);
        let (dsrc, ddst, ds, df) = (lv.src.poll(&self.eng), lv.dst.poll(&self.eng), lv.seeds.poll(&self.eng), lv.filter.poll(&self.eng));
        // 辺の row の (始点, 終点) の前後。 後 = 鍵付きの購読が渡し済みの鍵、 前 = 差分の removed か、 動いていなければ後と同じ
        let mut rows: Vec<EntityId> = [&dsrc, &ddst].iter().flat_map(|k| k.removed.iter().chain(k.added.iter()).map(|x| x.0)).collect();
        rows.sort_unstable();
        rows.dedup();
        let (s_now, d_now) = (lv.src.reported_keys(&rows), lv.dst.reported_keys(&rows));
        let (mut del, mut add) = (Vec::new(), Vec::new());
        for (i, &e) in rows.iter().enumerate() {
            let (s1, d1) = (s_now[i], d_now[i]);
            let (s0, d0) = (key_before(&dsrc, e, s1), key_before(&ddst, e, d1));
            if (s0, d0) == (s1, d1) {
                continue;
            }
            let r = local(e);
            if let (Some(s), Some(d)) = (s0, d0) {
                del.push((s as u32, d as u32, r));
            }
            if let (Some(s), Some(d)) = (s1, d1) {
                add.push((s as u32, d as u32, r));
            }
        }
        let unseed: Vec<u32> = ds.removed.iter().map(|&e| local(e)).collect();
        let seed: Vec<u32> = ds.added.iter().map(|&e| local(e)).collect();
        let mut touched = graph.update(&del, &add, &unseed, &seed);
        // 入り直した row (eid の使い回し) は別物: 答えが同じでも出て入り直す
        let rs: BTreeSet<EntityId> = df.removed.iter().copied().collect();
        let reborn: BTreeSet<u32> = df.added.iter().filter(|e| rs.contains(e)).map(|&e| local(e)).collect();
        for &e in &df.removed {
            filt.remove(local(e));
            touched.push(local(e));
        }
        for &e in &df.added {
            filt.insert(local(e));
            touched.push(local(e));
        }
        touched.sort_unstable();
        touched.dedup();
        let mut d = LiveDelta::default();
        for x in touched {
            let now = graph.reached(x) && filt.contains(x);
            let was = reported.contains(x);
            let e = enchudb_oplog::make_eid(peer, x);
            match (was, now) {
                (false, true) => {
                    reported.insert(x);
                    d.added.push(e);
                }
                (true, false) => {
                    reported.remove(x);
                    d.removed.push(e);
                }
                (true, true) if reborn.contains(&x) => {
                    d.removed.push(e);
                    d.added.push(e);
                }
                _ => {}
            }
        }
        d
    }
}

impl std::fmt::Debug for LiveReach {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveReach").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for LiveUnder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveUnder").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for LiveMultiJoin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveMultiJoin").field("steps", &self.steps.len()).finish_non_exhaustive()
    }
}

impl std::fmt::Debug for LiveJoin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveJoin").finish_non_exhaustive()
    }
}

// ─────────────────────────── Query ───────────────────────────

/// 条件。 値は engine の u64 (Number は値、 BigInt は符号化した値、 Ref は local eid、 Tag は vocab id)。
enum Predicate {
    /// himo_id == u16::MAX は「未知 col / 型不一致 → 結果 0 件」 sentinel。
    Eq(u16, u64),
    EqText(u16, String),
    Range { himo_name: String, lo: u64, hi: u64 },
    In(u16, Vec<u64>),
    /// ref 列を順にたどった先の table の列への条件 (`where_eq("company.city", ..)`)。
    Via(Vec<u16>, Box<Predicate>),
    /// 枝 (条件の AND) のどれか (`Query::or`)。
    Or(Vec<Vec<Predicate>>),
    /// 列に値がある。
    Present(u16),
    /// 単一列の条件 (Eq / EqText / In / Present) が偽 (値の無い row も真)。
    Not(Box<Predicate>),
    /// 別の table の row がこの row を ref 列 (himo `via`) で指していて、 条件 (engine の条件に写し済み、
    /// None = 常に 0 件) を満たすものが `min` 個以上ある (`where_exists` は 1)。
    Exists { via: u16, th: Th, preds: Option<Vec<enchudb_engine::LivePred>> },
    /// 別の table の row のうち、 列 (himo `theirs`) の値がこの row の列 (himo `mine`) の値と等しく、 条件を
    /// 満たすものが `min` 個以上ある (値で結ぶ準結合)。
    ExistsEq { mine: u16, theirs: u16, th: Th, preds: Option<Vec<enchudb_engine::LivePred>> },
}

/// 存在の条件の閾値 (engine の `CountAtLeast` / `SumAtLeast`)。
#[derive(Clone, Copy, Debug)]
enum Th {
    Count(u64),
    /// 和の列 (himo)、 閾値、 BigInt (値を 2^63 ずらして載せる列) か。
    Sum(u16, i128, bool),
}

/// `where_*` の閾値の指定 (和の列はまだ名前)。
enum ThSpec<'s> {
    Count(u64),
    Sum(&'s str, i128),
}

/// 閾値の指定を解決する。 和の列が `table` の Number / BigInt 列でなければ None。
fn th_of(table: &TableInner, spec: ThSpec) -> Option<Th> {
    match spec {
        ThSpec::Count(n) => Some(Th::Count(n)),
        ThSpec::Sum(col, n) => {
            let cd = table.col(col).filter(|c| matches!(c.ty, ColumnType::Number | ColumnType::BigInt))?;
            Some(Th::Sum(cd.himo_id, n, cd.ty == ColumnType::BigInt))
        }
    }
}

/// 条件を索引の道に向けて解いたもの ([`Plan::of`])。
enum Plan {
    /// ref をたどる / OR / NOT / 存在 などを含む (engine の `find_by` に任せる)
    Complex,
    /// 常に 0 件 (未知の列・型の合わない値・空の範囲・まだ誰も書いていない語・空の IN)
    Empty,
    Simple(Simple),
}

/// ref をたどらない 等値 / IN / 範囲 の AND を、 engine の値に解いたもの。 索引の数 (値ごとの bucket の live の数) で
/// 候補の種を選ぶ・件数を索引だけで出す・並びの列をたどる、 に使う。
#[derive(Clone)]
struct Simple {
    /// 等値 (himo, 値)
    eq: Vec<(u16, u64)>,
    /// IN (himo, 値の昇順・重複なし)。 1 つまで
    in_: Option<(u16, Vec<u64>)>,
    /// 範囲 (himo, lo, hi)。 同じ列の範囲は重ねて 1 つに (`where_ge` + `where_lt` など)
    ranges: Vec<(u16, u64, u64)>,
}

/// 並びの列をたどる計画 (`Query::walk_plan`)。
enum Walk {
    /// 常に 0 件
    Empty,
    /// 条件 `s` (並びの列の範囲は外してある) を列で確かめながら、 並びの列の `lo..=hi` を値の順にたどる。 `rep` = 確かめる
    /// 代表列 (条件の無い `.all()` の時だけ)
    Run { s: Simple, lo: u64, hi: u64, rep: Option<u16> },
    /// たどらない: 条件 (解いたまま、 並びの列の範囲も入れて) で候補を引いて並べる
    Sort(Simple),
}

/// 自動の並びの組: 等値 `eq` 番 (`deck` 行) の中を、 列 `key` (条件に合うのは表全体で `matching` 行) の順に並べる。
#[derive(Clone, Copy)]
struct OrderHint {
    eq: usize,
    deck: usize,
    key: u16,
    matching: usize,
}

/// 候補の種にした条件 (列で確かめなくてよいもの)。
#[derive(Clone, Copy, PartialEq)]
enum Seed {
    None,
    Eq,
    In,
    Range(usize),
}

impl Plan {
    fn of(eng: &Engine, preds: &[Predicate]) -> Result<Plan, SchemaError> {
        if preds.iter().any(|p| {
            matches!(p, Predicate::Via(..) | Predicate::Or(_) | Predicate::Not(_) | Predicate::Present(_) | Predicate::Exists { .. } | Predicate::ExistsEq { .. })
        }) {
            return Ok(Plan::Complex);
        }
        let mut s = Simple { eq: Vec::new(), in_: None, ranges: Vec::new() };
        let mut empty = false;
        for p in preds {
            match p {
                Predicate::Eq(h, _) if *h == u16::MAX => empty = true,
                Predicate::Eq(h, v) => s.eq.push((*h, *v)),
                Predicate::EqText(h, t) => match eng.vocab_id(t) {
                    Some(vid) => s.eq.push((*h, vid as u64)),
                    None => empty = true,
                },
                Predicate::In(h, vs) => {
                    if s.in_.is_some() {
                        return Err(SchemaError::BadValue("multiple where_in not supported yet".into()));
                    }
                    s.in_ = Some((*h, vs.clone()));
                }
                Predicate::Range { himo_name, lo, hi } => match eng.himo_id(himo_name).and_then(|h| u16::try_from(h).ok()) {
                    None => empty = true,
                    Some(h) => match s.ranges.iter_mut().find(|r| r.0 == h) {
                        Some(r) => {
                            r.1 = r.1.max(*lo);
                            r.2 = r.2.min(*hi);
                        }
                        None => s.ranges.push((h, *lo, *hi)),
                    },
                },
                Predicate::Via(..) | Predicate::Or(_) | Predicate::Not(_) | Predicate::Present(_) | Predicate::Exists { .. } | Predicate::ExistsEq { .. } => {
                    unreachable!("先頭で Complex にしている")
                }
            }
        }
        if empty || s.ranges.iter().any(|r| r.1 > r.2) || s.in_.as_ref().is_some_and(|(_, vs)| vs.is_empty()) {
            return Ok(Plan::Empty);
        }
        Ok(Plan::Simple(s))
    }
}

impl Simple {
    fn is_empty(&self) -> bool {
        self.eq.is_empty() && self.in_.is_none() && self.ranges.is_empty()
    }

    /// 列 `himo` の範囲を外して返す (無ければ全部 = `0..=u64::MAX`)。 並びの列の範囲は、 たどる区間にする。
    fn take_range(&mut self, himo: u16) -> (u64, u64) {
        match self.ranges.iter().position(|r| r.0 == himo) {
            Some(i) => {
                let (_, lo, hi) = self.ranges.remove(i);
                (lo, hi)
            }
            None => (0, u64::MAX),
        }
    }

    /// 条件が 1 つの列だけなら、 索引の数だけで出す件数 (等値は O(1)、 IN は値の数、 範囲は範囲の中の値の数に比例)。
    fn count_only(&self, eng: &Engine) -> Option<usize> {
        match (self.eq.as_slice(), &self.in_, self.ranges.as_slice()) {
            ([(h, v)], None, []) => Some(eng.count_value_by_id(*h, *v)),
            ([], Some((h, vs)), []) => Some(vs.iter().map(|&v| eng.count_value_by_id(*h, v)).sum()),
            ([], None, [(h, lo, hi)]) => Some(eng.count_range_by_id(*h, *lo, *hi)),
            // 自動の並び: 等値 1 つの中を範囲の列の順に並べた木
            ([eq], None, [r]) => eng.spin_best(&[*eq], &[*r]).map(|b| b.n),
            _ => None,
        }
    }

    /// 候補の種: 索引の数が一番少ない条件と、 その数 (条件が無ければ None)。 等値どうしの AND は engine の
    /// `query_by_id64` が一番小さい bucket を軸にするので、 等値は 1 つの種として数える (数は等値の中の最小)。
    fn seed(&self, eng: &Engine) -> Option<(usize, Seed)> {
        self.seed_and_order(eng).0
    }

    /// [`seed`](Self::seed) と、 その時に数えた件数から決まる自動の並びの組 (範囲の件数は安くないので、 数え直さない)。
    fn seed_and_order(&self, eng: &Engine) -> (Option<(usize, Seed)>, Option<OrderHint>) {
        let mut best: Option<(usize, Seed)> = None;
        let mut offer = |n: usize, s: Seed| {
            if best.is_none_or(|b| n < b.0) {
                best = Some((n, s));
            }
        };
        // デッキ = 件数の一番少ない等値、 並びの列 = 残りの等値と範囲のうち件数の一番少ない物
        let (mut deck, mut key) = (None::<(usize, usize)>, None::<(u16, usize)>);
        let fewer = |key: &mut Option<(u16, usize)>, h: u16, n: usize| {
            if key.is_none_or(|k| n < k.1) {
                *key = Some((h, n));
            }
        };
        for (i, &(h, v)) in self.eq.iter().enumerate() {
            let n = eng.count_value_by_id(h, v);
            match deck {
                Some((_, m)) if n >= m => fewer(&mut key, h, n),
                old => {
                    if let Some((o, m)) = old {
                        fewer(&mut key, self.eq[o].0, m);
                    }
                    deck = Some((i, n));
                }
            }
        }
        if let Some((_, n)) = deck {
            offer(n, Seed::Eq);
        }
        if let Some((h, vs)) = &self.in_ {
            offer(vs.iter().map(|&v| eng.count_value_by_id(*h, v)).sum(), Seed::In);
        }
        for (i, &(h, lo, hi)) in self.ranges.iter().enumerate() {
            let n = eng.count_range_by_id(h, lo, hi);
            offer(n, Seed::Range(i));
            fewer(&mut key, h, n);
        }
        let hint = deck.zip(key).map(|((eq, deck), (key, matching))| OrderHint { eq, deck, key, matching });
        (best, hint)
    }

    /// 条件に合う entity。 条件の種類が 1 つだけならその索引を引き、 2 つ以上なら索引の数が一番少ない条件を種にして、
    /// 残りの条件を列で確かめる (範囲は範囲の索引を引く — 前は範囲を全部の row の後ろで確かめていた)。
    ///
    /// 種が範囲で、 当たりが範囲の列の長さの半分を超える時は、 範囲の列を eid の順になめて確かめる。 範囲の索引から引くと、
    /// 値ごとの bucket を全部写して並べ直すので、 表のほぼ全部を返す範囲では列を 1 回なめるより遅い (100 万行の全部を覆う範囲で
    /// 1.8〜2.3 倍、 当たり 10% では索引が 6.6 倍速い。 分かれ目は測った線でおよそ半分)。 列の長さ (なめる数) は O(1) で読める
    /// (表の row を数えると、 表の eid の枠の bitset を数えるので 100 万行で 5〜20 µs かかった)。
    fn find(&self, eng: &Engine) -> Vec<EntityId> {
        let kinds = usize::from(!self.eq.is_empty()) + usize::from(self.in_.is_some()) + self.ranges.len();
        // 自動の並び: 等値の 1 つの中を、 範囲 (か他の等値) の列の順に並べた木。 その件数は両方の条件を満たす数なので、 どちらの索引から引くより少ない
        if kinds > 1
            && !self.eq.is_empty()
            && let Some(b) = eng.spin_best(&self.eq, &self.ranges)
            && let Some(mut c) = eng.spin_rows(b, &self.eq, &self.ranges)
        {
            if self.in_.is_some() {
                c.retain(|&e| self.holds(eng, e, Seed::None));
            }
            return c;
        }
        let mut hint = None;
        let (seed, m) = if kinds <= 1 {
            if !self.eq.is_empty() {
                (Seed::Eq, None)
            } else if self.in_.is_some() {
                (Seed::In, None)
            } else {
                let (h, lo, hi) = self.ranges[0];
                (Seed::Range(0), Some(eng.count_range_by_id(h, lo, hi)))
            }
        } else {
            let (seed, h) = self.seed_and_order(eng);
            hint = h;
            match seed {
                Some((n, s)) => (s, Some(n)),
                None => return Vec::new(),
            }
        };
        if m == Some(0) {
            return Vec::new();
        }
        if let (Seed::Range(i), Some(m)) = (seed, m)
            && 2 * m as u64 > u64::from(eng.column_len_by_id(self.ranges[i].0))
        {
            let mut c = eng.entities_with_himo(self.ranges[i].0);
            c.retain(|&e| self.holds(eng, e, Seed::None));
            return c;
        }
        let mut c = match seed {
            Seed::Eq => eng.query_by_id64(&self.eq),
            Seed::In => {
                let (h, vs) = self.in_.as_ref().expect("種にした IN");
                eng.pull_in_by_id64(*h, vs)
            }
            Seed::Range(i) => {
                let (h, lo, hi) = self.ranges[i];
                eng.pull_range_by_id(h, lo, hi)
            }
            Seed::None => unreachable!("条件が 1 つ以上ある"),
        };
        if kinds > 1 {
            let n = c.len();
            c.retain(|&e| self.holds(eng, e, seed));
            if let Some(h) = hint {
                self.pay(eng, h, n, c.len());
            }
        }
        c
    }

    /// 自動の並び: `seen` 行を見て `hits` 行が答えだった、 と払う。 デッキは種がどの条件だったかによらない (木があれば見る行は、 デッキと
    /// 並びの列の両方の条件を満たす行だけになる)。
    fn pay(&self, eng: &Engine, h: OrderHint, seen: usize, hits: usize) {
        if seen - hits >= enchudb_engine::deck_spin::MIN_ROWS {
            let (conds, (via, v)) = (self.eq.len() + self.ranges.len() + usize::from(self.in_.is_some()), self.eq[h.eq]);
            eng.spin_charge(via, v, h.key, h.deck, eng.spin_waste(seen, hits, h.key, Some(h.matching), conds));
        }
    }

    /// `e` が条件を満たすか (列を読む)。 種にした条件 `skip` は見ない。
    fn holds(&self, eng: &Engine, e: EntityId, skip: Seed) -> bool {
        (skip == Seed::Eq || self.eq.iter().all(|&(h, v)| eng.get_by_id(e, h) == Some(v)))
            && (skip == Seed::In
                || self.in_.as_ref().is_none_or(|(h, vs)| eng.get_by_id(e, *h).is_some_and(|x| vs.binary_search(&x).is_ok())))
            && self
                .ranges
                .iter()
                .enumerate()
                .all(|(i, &(h, lo, hi))| skip == Seed::Range(i) || eng.get_by_id(e, h).is_some_and(|x| lo <= x && x <= hi))
    }
}

pub struct Query<'a> {
    db: &'a Database,
    table: &'a TableInner,
    preds: Vec<Predicate>,
    limit: Option<usize>,
    /// 並びの列と降順か (`order_by` / `order_by_desc`)。
    order: Option<(String, bool)>,
}

impl<'a> Query<'a> {
    fn new(db: &'a Database, table: &'a TableInner) -> Self {
        Self { db, table, preds: Vec::new(), limit: None, order: None }
    }

    /// 結果を列 `col` の値の昇順に並べる。 同じ値の中の順は決めない (`limit` で切る時も、 同じ値の中ならどの row を選んでも
    /// 正しい答え)。 実際に道で違う (#559): 値の順にたどる道は索引に置いた順 (書き換えた row は値の中の後ろ。 開き直して索引を
    /// 組み直すと eid の順に戻る)、 引いて並べる道は eid の昇順、 購読 (`subscribe` / `ranked`) は eid の昇順。 どちらの道かは条件と
    /// 件数で決まる (条件を 1 つ足すだけで変わる)。 `limit` で page を切ると、 境目の値の row は page ごとに入れ替わりうる
    /// (`where_gt(前の page の最後の値)` で辿ると境目の値の row を飛ばす)。 決まった順が要る時は、 値が row ごとに違う列 (時刻と
    /// 連番を 1 つにした数など) で並べる (並びの列は 1 つ)。 `col` は ref 列をたどってもよい (たどった先の列で並べる)。 並べられるのは値に順のある列 (Number /
    /// BigInt) だけ: Tag の列 (値は辞書の番号 = 辞書に初めて入った順)・Ref の列 (値は entity の番号 = 辞書の鍵)・Leaf の列は
    /// 順が無いので、 `find` / `count` / `subscribe` が `BadValue` を返す。 並べたい時は、 順番を表す Number の列を結んでその列で
    /// 並べる。
    /// **`col` に値の無い row は結果から外れる** (SQL の NULLS FIRST / LAST ではない)。
    /// `limit` と組むと `subscribe` が先頭 k 件の購読 (live の `ORDER BY .. LIMIT`) になる。
    pub fn order_by(mut self, col: &str) -> Self {
        self.order = Some((col.to_string(), false));
        self
    }

    /// `order_by` の降順。
    pub fn order_by_desc(mut self, col: &str) -> Self {
        self.order = Some((col.to_string(), true));
        self
    }

    /// 並びの列を (ref の道, himo_id) に。
    fn order_col(&self) -> Result<Option<(Vec<u16>, u16, bool)>, SchemaError> {
        let Some((col, desc)) = &self.order else { return Ok(None) };
        let (path, cd) = self
            .resolve_col(col)
            .ok_or_else(|| SchemaError::BadValue(format!("order_by: unknown column {col}")))?;
        // 並べられるのは値に順のある列 (数) だけ。 Tag (辞書の番号で持つ文字)・Ref (entity の番号 = 辞書の鍵) の値は番号の順に意味が
        // 無く、 Leaf (1 entity の文字) も順を持たない
        let why = match cd.ty {
            ColumnType::Number | ColumnType::BigInt => None,
            ColumnType::Tag => Some("its values are dictionary ids"),
            ColumnType::Ref => Some("its values are entity ids, which are dictionary keys"),
            ColumnType::Leaf => Some("it is a Leaf column"),
        };
        if let Some(why) = why {
            return Err(SchemaError::BadValue(format!(
                "order_by: cannot order by {col}: {why}, which have no meaningful order; \
                 to order rows by it, tie a Number column holding the order you want and order by that"
            )));
        }
        Ok(Some((path, cd.himo_id, *desc)))
    }

    /// 列名を解決する。 `"a.b.c"` は ref 列 `a`、 `b` を順にたどった先の table の列 `c`
    /// (`ref_to` で宣言した関係)。 返り値は (たどる ref 列の himo_id 列, 対象の列)。
    fn resolve_col(&self, col: &str) -> Option<(Vec<u16>, ColumnInner)> {
        let mut table: &TableInner = self.table;
        let mut path = Vec::new();
        let mut segs = col.split('.').peekable();
        while let Some(seg) = segs.next() {
            let cd = table.col(seg)?.clone();
            if segs.peek().is_none() {
                return Some((path, cd));
            }
            if cd.ty != ColumnType::Ref {
                return None;
            }
            let to = &table.relations.iter().find(|r| r.from_col.eq_ignore_ascii_case(seg))?.to_table;
            let next: &TableInner = self.db.tables.iter().find(|t| t.name.eq_ignore_ascii_case(to))?;
            path.push(cd.himo_id);
            table = next;
        }
        None
    }

    /// ref の道が空でなければ `Via` で包んで積む。
    fn push_at(&mut self, path: Vec<u16>, p: Predicate) {
        if path.is_empty() {
            self.preds.push(p);
        } else {
            self.preds.push(Predicate::Via(path, Box::new(p)));
        }
    }

    /// `col` の値が `val`。 `col` は `"company.city"` のように ref 列をたどってもよい
    /// (`ref_to` で宣言した関係。 ref の先の table の列への条件になる)。
    pub fn where_eq<V: Into<Value>>(mut self, col: &str, val: V) -> Self {
        let v = val.into();
        match self.resolve_col(col) {
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)), // unknown col → empty
            Some((path, cd)) => {
                let p = match (cd.ty, v) {
                    (ColumnType::Tag, Value::Text(s)) => Some(Predicate::EqText(cd.himo_id, s)),
                    (_, v) => eq_raw(&self.db.eng, &cd, &v).map(|raw| Predicate::Eq(cd.himo_id, raw)),
                };
                match p {
                    Some(p) => self.push_at(path, p),
                    None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)), // 値域外 / 型不一致 → empty
                }
            }
        }
        self
    }

    /// `col` の値が `lo..=hi` (両端を含む、 i64)。 列の値域で切る (Number は 0 以上 `u32::MAX` 未満、 BigInt は
    /// [`BIGINT_MIN`]`..=`[`BIGINT_MAX`])。 空の区間は常に偽の範囲 (購読でも書き間違い扱いにしない)。 未知の列は
    /// `unknown_empty` なら常に 0 件、 でなければ条件を足さない (`where_gt` 系の従来の挙動)。
    fn push_range(&mut self, col: &str, lo: Option<i64>, hi: Option<i64>, unknown_empty: bool) {
        let Some((path, cd)) = self.resolve_col(col) else {
            if unknown_empty {
                self.preds.push(Predicate::Eq(u16::MAX, u64::MAX));
            }
            return;
        };
        let (lo, hi) = match cd.ty {
            ColumnType::BigInt => {
                let (l, h) = (lo.unwrap_or(BIGINT_MIN), hi.unwrap_or(BIGINT_MAX).min(BIGINT_MAX));
                if l > h { (1, 0) } else { (big_raw(l).expect("値域内"), big_raw(h).expect("値域内")) }
            }
            _ => {
                let top = u32::MAX as i64 - 1;
                let (l, h) = (lo.unwrap_or(0).max(0), hi.unwrap_or(top).min(top));
                if l > h { (1, 0) } else { (l as u64, h as u64) }
            }
        };
        self.push_at(path, Predicate::Range { himo_name: cd.himo_name, lo, hi });
    }

    /// `col` の値が `lo` 以上 `hi` 以下。 `lo` / `hi` は整数 (u32 / i32 / i64)。
    pub fn where_range<V: Into<Value>>(mut self, col: &str, lo: V, hi: V) -> Self {
        match (num(lo.into()), num(hi.into())) {
            (Some(lo), Some(hi)) => self.push_range(col, Some(lo), Some(hi), true),
            _ => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    fn push_cmp(mut self, col: &str, against: Value, f: impl FnOnce(i64) -> (Option<i64>, Option<i64>)) -> Self {
        match num(against) {
            Some(a) => {
                let (lo, hi) = f(a);
                self.push_range(col, lo, hi, false);
            }
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// `col` の値が `against` より大きい。 `against` は整数 (u32 / i32 / i64、 BigInt 列なら i64 の値域)。
    pub fn where_gt<V: Into<Value>>(self, col: &str, against: V) -> Self {
        self.push_cmp(col, against.into(), |a| match a.checked_add(1) {
            Some(lo) => (Some(lo), None),
            None => (Some(1), Some(0)),
        })
    }
    pub fn where_ge<V: Into<Value>>(self, col: &str, against: V) -> Self {
        self.push_cmp(col, against.into(), |a| (Some(a), None))
    }
    pub fn where_lt<V: Into<Value>>(self, col: &str, against: V) -> Self {
        self.push_cmp(col, against.into(), |a| match a.checked_sub(1) {
            Some(hi) => (None, Some(hi)),
            None => (Some(1), Some(0)),
        })
    }
    pub fn where_le<V: Into<Value>>(self, col: &str, against: V) -> Self {
        self.push_cmp(col, against.into(), |a| (None, Some(a)))
    }

    pub fn where_ref(mut self, col: &str, target: EntityId) -> Self {
        if let Some((path, cd)) = self.resolve_col(col) {
            self.push_at(path, Predicate::Eq(cd.himo_id, self.db.eng.ref_value(target)));
        }
        self
    }

    /// `col` の値が `values` のどれか (Number / BigInt / Ref の列、 値は u32)。
    pub fn where_in(mut self, col: &str, values: &[u32]) -> Self {
        if let Some((path, cd)) = self.resolve_col(col) {
            let raw = in_raw(&cd, values);
            self.push_at(path, Predicate::In(cd.himo_id, raw));
        }
        self
    }

    /// `col` に値があり、 `val` と違う (SQL の `col <> val` — 値の無い row は入らない、 入れたい時は
    /// `.or(t.where_null(col))`)。 `col` は ref 列をたどってもよい (`"company.city"` = 会社があり、 その
    /// city に値があって `val` でない)。 型の合わない値は 「値があれば真」。
    pub fn where_ne<V: Into<Value>>(mut self, col: &str, val: V) -> Self {
        let v = val.into();
        let Some((path, cd)) = self.resolve_col(col) else {
            self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)); // unknown col → empty
            return self;
        };
        let inner = match (cd.ty, v) {
            (ColumnType::Tag, Value::Text(s)) => Some(Predicate::EqText(cd.himo_id, s)),
            (_, v) => eq_raw(&self.db.eng, &cd, &v).map(|raw| Predicate::Eq(cd.himo_id, raw)),
        };
        self.push_at(path.clone(), Predicate::Present(cd.himo_id));
        if let Some(p) = inner {
            self.push_at(path, Predicate::Not(Box::new(p)));
        }
        self
    }

    /// `col` に値があり、 `values` のどれでもない (SQL の `col NOT IN (..)`、 値の無い row は入らない)。
    pub fn where_not_in(mut self, col: &str, values: &[u32]) -> Self {
        let Some((path, cd)) = self.resolve_col(col) else {
            self.preds.push(Predicate::Eq(u16::MAX, u64::MAX));
            return self;
        };
        self.push_at(path.clone(), Predicate::Present(cd.himo_id));
        let raw = in_raw(&cd, values);
        self.push_at(path, Predicate::Not(Box::new(Predicate::In(cd.himo_id, raw))));
        self
    }

    /// `col` に値が無い (SQL の `col IS NULL`)。 ref をたどる列 (`"company.city"`) は 「会社はあって、
    /// その city に値が無い」 (会社の無い row は入らない)。 否定だけでは候補を引けないので、 他に条件が
    /// 無ければ table の代表列を持つ全 row から絞る。
    pub fn where_null(mut self, col: &str) -> Self {
        let Some((path, cd)) = self.resolve_col(col) else {
            self.preds.push(Predicate::Eq(u16::MAX, u64::MAX));
            return self;
        };
        if !path.is_empty() {
            // 会社があること (1 段目の ref に値がある) を AND
            self.preds.push(Predicate::Present(path[0]));
        }
        self.push_at(path, Predicate::Not(Box::new(Predicate::Present(cd.himo_id))));
        self
    }

    /// `sub` (別の table への query) の row のうち、 ref 列 `via_col` でこの row を指しているものが 1 つ以上
    /// ある (SQL の `EXISTS (SELECT .. FROM sub WHERE sub.via_col = this.id AND ..)`)。
    ///
    /// ```ignore
    /// // 30 歳より上の社員が居る会社
    /// let q = companies.all().where_exists(users.all().where_gt("age", 30), "company");
    /// // いいねが 1 つも無い投稿
    /// let q = posts.all().where_not_exists(likes.all(), "target");
    /// ```
    ///
    /// `via_col` は `sub` の table の ref 列で、 この table を指すこと (違えば常に 0 件)。 find / count /
    /// subscribe のどれでも使える。 購読では、 指している row の出入り・中身の変化も届く。
    pub fn where_exists(mut self, sub: Query<'a>, via_col: &str) -> Self {
        let p = self.exists_pred(sub, via_col, ThSpec::Count(1));
        match p {
            Some(p) => self.preds.push(p),
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// [`where_exists`](Self::where_exists) の否定: 指している row が 1 つも無い (SQL の `NOT EXISTS`)。
    pub fn where_not_exists(mut self, sub: Query<'a>, via_col: &str) -> Self {
        let p = self.exists_pred(sub, via_col, ThSpec::Count(1));
        match p {
            Some(p) => self.preds.push(Predicate::Not(Box::new(p))),
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// `sub` (別の table への query) の row のうち、 列 `their_col` の値がこの row の列 `my_col` の値と等しい
    /// ものが 1 つ以上ある (値で結ぶ準結合、 SQL の `EXISTS (SELECT .. FROM sub WHERE sub.their_col =
    /// this.my_col AND ..)`)。
    ///
    /// ```ignore
    /// // 営業中の店がある街に住む user
    /// let q = users.all().where_exists_eq("city", shops.where_eq("open", 1i64), "city");
    /// // 会社の所在地に店が 1 軒も無い社員 (自分の列は ref の先でもよい)
    /// let q = users.all().where_not_exists_eq("company.city", shops.all(), "city");
    /// ```
    ///
    /// 2 つの列は同じ型 (Tag / Number / BigInt どうし) であること (違えば常に 0 件)。 ref でつなぐ時は
    /// [`where_exists`](Self::where_exists)。 find / count / subscribe のどれでも使える。 購読では、 この row の
    /// 列の書き換えも、 `sub` の row の出入り・中身の変化も届く (値の row が 0 件 ↔ 1 件以上をまたぐと、 その値を
    /// 持つ row がまとめて出入りする)。
    ///
    /// 1 つの値を持つ row が多い (1 街に 1 万人) なら、 row 単位の購読は値 1 つの出入りで 1 万件の差分になる。
    /// 値 (街) 単位の差分でよければ、 `sub` 側を値ごとに数える購読で足りる (書き込み 1 回 O(1)、 row は引く時に):
    ///
    /// ```ignore
    /// let open = shops.where_eq("open", 1i64).subscribe_counts("city")?;
    /// for (city, n) in open.poll() {
    ///     // n == 0: その街から開いた店が消えた。 前回まで 0 だった街の n >= 1: 開いた店ができた
    ///     let people = users.where_eq("city", city).find()?;   // 住人は引いた時点の中身
    /// }
    /// ```
    pub fn where_exists_eq(mut self, my_col: &str, sub: Query<'a>, their_col: &str) -> Self {
        match self.exists_eq_pred(my_col, sub, their_col, ThSpec::Count(1)) {
            Some((path, p)) => self.push_at(path, p),
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// [`where_exists_eq`](Self::where_exists_eq) の否定: 値の等しい row が 1 つも無い (SQL の `NOT EXISTS`)。
    /// この row の列に値が無ければ真 (SQL と同じ)。
    pub fn where_not_exists_eq(mut self, my_col: &str, sub: Query<'a>, their_col: &str) -> Self {
        match self.exists_eq_pred(my_col, sub, their_col, ThSpec::Count(1)) {
            Some((path, p)) => {
                if !path.is_empty() {
                    // 1 段目の ref に値がある (where_ne と同じ)
                    self.preds.push(Predicate::Present(path[0]));
                }
                self.push_at(path, Predicate::Not(Box::new(p)))
            }
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// この query の row と、 ref 列 `ref_col` で指している `other` (別の table への query) の row の **組** (JOIN)。
    /// 結果は `(この row, 指している row)`、 この row 1 つにつき組は高々 1 つ。
    ///
    /// ```ignore
    /// // 公開済みの投稿と、 その作者 (日本の user) の組
    /// let q = posts.where_eq("published", 1i64).join_ref("author", users.where_eq("country", "JP"));
    /// q.find()?;                     // Vec<(post, user)>
    /// let live = q.subscribe()?;     // 組の出入り (投稿の作者の付け替えも、 作者の条件の変化も届く)
    /// ```
    ///
    /// `ref_col` はこの table の ref 列で、 `other` の table を指すこと (違えば `find` / `subscribe` が `BadValue`)。
    pub fn join_ref(self, ref_col: &str, other: Query<'a>) -> JoinQuery<'a> {
        JoinQuery { left: self, right: other, on: JoinOn::Ref(ref_col.to_string()) }
    }

    /// 階層 (この table が自分を指す ref 列 `ref_col`、 上司 / 親部署 / 親カテゴリ …) で、 `seeds` (同じ table への
    /// query) の row の **配下** (何段下でも、 seed 自身は含まない) の row のうち、 この query の条件を満たすもの
    /// (SQL の再帰 CTE `WITH RECURSIVE`)。
    ///
    /// ```ignore
    /// // Alice の配下全員 (何段下でも)
    /// let q = employees.all().under("manager", employees.where_eq("name", "Alice"));
    /// q.find()?;
    /// let live = q.subscribe()?;   // 付け替え (異動・部署の移動) で配下が丸ごと出入りする
    /// ```
    ///
    /// - たどる階層は table の全 row (この query の条件は結果を絞るだけ)。 ref が輪になっていても、 seed に着かなければ配下でない
    /// - `ref_col` はこの table を指す ref 列、 `seeds` は同じ table への query (違えば `find` / `subscribe` が `BadValue`)
    pub fn under(self, ref_col: &str, seeds: Query<'a>) -> UnderQuery<'a> {
        UnderQuery { rows: self, seeds, ref_col: ref_col.to_string(), up: false }
    }

    /// [`Query::under`] の上向き: `seeds` の row の **上** (上司の上司 … 何段上でも、 seed 自身は含まない) の row のうち、
    /// この query の条件を満たすもの (SQL の再帰 CTE で祖先をたどる形)。
    ///
    /// ```ignore
    /// // Alice の上司全員 (何段上でも)
    /// employees.all().above("manager", employees.where_eq("name", "Alice")).subscribe()?;
    /// ```
    ///
    /// - ref が輪になっている時、 輪の row は 「輪とそこにぶら下がる row の seed (自分を除く)」 の上。 輪は 1 周で止まる
    /// - seed の出入り・葉 (部下の居ない row) の付け替えのコストは答えが変わる row の数に比例 (深さ・配下の数によらない)。
    ///   部下の居る row の付け替えは、 輪ができるかを見るので深さに比例
    pub fn above(self, ref_col: &str, seeds: Query<'a>) -> UnderQuery<'a> {
        UnderQuery { rows: self, seeds, ref_col: ref_col.to_string(), up: true }
    }

    /// 辺の table (`edges`、 始点 `src_col` と終点 `dst_col` がどちらもこの table を指す ref 列) を何本たどっても `seeds` の row から
    /// 届く row のうち、 この query の条件を満たすもの (SQL の再帰 CTE でグラフをたどる形、 親が複数あってよい)。
    ///
    /// ```ignore
    /// // Alice から follow を何段たどっても届く人
    /// let q = users.all().reachable(follows.all(), "from", "to", users.where_eq("name", "Alice"));
    /// let live = q.subscribe()?;   // follow の増減・付け替えで届く人が出入りする
    /// ```
    ///
    /// - 辺は 1 本以上たどる (seed 自身は、 辺をたどって戻ってこなければ入らない)。 輪があってよい
    /// - 辺の query の条件 (`follows.where_eq("kind", "friend")` など) を満たす辺だけをたどる。 たどる途中の row は
    ///   この query の条件を問わない (条件は結果を絞るだけ)
    /// - 辺が消えた時は支えを失った row の段だけを決め直す。 橋になっていた辺を消すと、 その先の全部を決め直す
    pub fn reachable(self, edges: Query<'a>, src_col: &str, dst_col: &str, seeds: Query<'a>) -> ReachQuery<'a> {
        ReachQuery { rows: self, edges, src_col: src_col.to_string(), dst_col: dst_col.to_string(), seeds }
    }

    /// この query の row と `other` (別の table への query) の row のうち、 この row の列 `my_col` の値と `other` の
    /// 列 `their_col` の値が等しいものの **組** (値で結ぶ JOIN、 SQL の `JOIN .. ON a.my_col = b.their_col`)。
    ///
    /// ```ignore
    /// // 住人と、 住む街の開いた店の組
    /// let q = users.all().join_eq("city", shops.where_eq("open", 1i64), "city");
    /// ```
    ///
    /// `my_col` は ref の先でもよい (`"company.city"`)。 2 つの列は同じ型 (Tag / Number / BigInt、 違えば `BadValue`)。
    /// 1 つの値に両側が大勢いると組は掛け算で増える (街に住人 1 万 × 店 10 = 組 10 万、 店 1 軒の出入りで組 1 万)。
    pub fn join_eq(self, my_col: &str, other: Query<'a>, their_col: &str) -> JoinQuery<'a> {
        JoinQuery { left: self, right: other, on: JoinOn::Eq(my_col.to_string(), their_col.to_string()) }
    }

    /// この query の row と `other` (別の table への query) の row のうち、 この row の列 `my_col` の値が `other` の
    /// 列 `lo_col` と `hi_col` の値の間 (両端を含む) にあるものの **組** (範囲で結ぶ JOIN、 SQL の
    /// `JOIN .. ON a.my_col BETWEEN b.lo_col AND b.hi_col`)。
    ///
    /// ```ignore
    /// // イベントと、 その時刻を含むセッションの組
    /// let q = events.all().join_range("at", sessions.all(), "start", "end");
    /// q.find()?;                 // Vec<(イベント, セッション)>
    /// let live = q.subscribe()?; // イベントの時刻・セッションの始点 / 終点の書き換えで組が出入りする
    /// ```
    ///
    /// - 3 つの列は全部 Number か全部 BigInt (違えば `BadValue`)。 `my_col` は ref の先でもよい (`"company.founded"`)
    /// - 始点 > 終点の row・値の無い row は組にならない
    /// - 組の購読は左の値と右の区間を持つ (メモリは両側の結果に比例)。 区間の書き換え 1 回で、 旧区間と新区間に居る
    ///   左の row の数だけ組が動く (両方に居る row の組は居続ける)
    /// - `subscribe_counts` / 3 つ以上の table の組 (`then_*`) はまだ (`BadValue`)
    pub fn join_range(self, my_col: &str, other: Query<'a>, lo_col: &str, hi_col: &str) -> JoinQuery<'a> {
        JoinQuery { left: self, right: other, on: JoinOn::Range(my_col.to_string(), lo_col.to_string(), hi_col.to_string()) }
    }

    /// この query の row を列 `part_col` の値で group に分け、 group の中で列 `order_col` の順に並べた時の、 各 row と
    /// **1 つ前の row** の組 (window 関数 `LAG(..) OVER (PARTITION BY part_col ORDER BY order_col)`)。 同じ値は eid の昇順。
    ///
    /// ```ignore
    /// // user ごとに、 各イベントと 1 つ前のイベント (間隔・変化を見る)
    /// let live = events.all().lag("user", "at").subscribe()?;   // PairDelta: (イベント, 1 つ前のイベント)
    /// ```
    ///
    /// - group の先頭の row は組にならない。 1 つ後 (`LEAD`) は組を裏返す
    /// - `part_col` は Tag / Number / BigInt / Ref (ref の先でもよい)、 `order_col` は Number / BigInt (ref の先でもよい)。
    ///   値の無い row は並ばない
    /// - 書き込み 1 回で動く組は高々 3 つずつ (抜けた所の前後がつながり、 入った所の前後が切れる)
    pub fn lag(self, part_col: &str, order_col: &str) -> LagQuery<'a> {
        LagQuery { rows: self, part: Some(part_col.to_string()), order: order_col.to_string() }
    }

    /// [`Query::lag`] の group なし版 (結果全体を `order_col` の順に並べる)。
    pub fn lag_all(self, order_col: &str) -> LagQuery<'a> {
        LagQuery { rows: self, part: None, order: order_col.to_string() }
    }

    /// `sub` (別の table への query) の row のうち、 ref 列 `via_col` でこの row を指しているものが **`n` 個以上**
    /// ある (SQL の `HAVING COUNT(*) >= n`、 [`where_exists`](Self::where_exists) の件数版)。
    ///
    /// ```ignore
    /// // 30 歳より上の社員が 50 人以上いる会社
    /// let q = companies.all().where_count_ge(users.all().where_gt("age", 30i64), "company", 50);
    /// ```
    ///
    /// find / count / subscribe のどれでも使える。 購読では、 数えている row の出入り・中身の変化で件数が
    /// `n` をまたいだ row が出入りする (書き込み 1 回あたり、 またいだ group の数に比例)。 `n == 0` は常に真
    /// (条件を足さない)。 `via_col` の条件は [`where_exists`](Self::where_exists) と同じ。
    pub fn where_count_ge(mut self, sub: Query<'a>, via_col: &str, n: u64) -> Self {
        if n == 0 {
            return self;
        }
        match self.exists_pred(sub, via_col, ThSpec::Count(n)) {
            Some(p) => self.preds.push(p),
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// [`where_count_ge`](Self::where_count_ge) の否定: 指している row が `n` 個未満 (0 個も含む、 SQL の
    /// `HAVING COUNT(*) < n` に 0 件の row を足したもの)。 `n == 0` は常に偽。
    pub fn where_count_lt(mut self, sub: Query<'a>, via_col: &str, n: u64) -> Self {
        match self.exists_pred(sub, via_col, ThSpec::Count(n)).filter(|_| n > 0) {
            Some(p) => self.preds.push(Predicate::Not(Box::new(p))),
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// `sub` の row のうち、 列 `their_col` の値がこの row の列 `my_col` の値と等しいものが **`n` 個以上** ある
    /// ([`where_exists_eq`](Self::where_exists_eq) の件数版)。
    ///
    /// ```ignore
    /// // 開いた店が 3 軒以上ある街に住む user
    /// let q = users.all().where_value_count_ge("city", shops.where_eq("open", 1i64), "city", 3);
    /// ```
    ///
    /// 列の条件は [`where_exists_eq`](Self::where_exists_eq) と同じ。 `n == 0` は常に真 (条件を足さない)。
    pub fn where_value_count_ge(mut self, my_col: &str, sub: Query<'a>, their_col: &str, n: u64) -> Self {
        if n == 0 {
            return self;
        }
        match self.exists_eq_pred(my_col, sub, their_col, ThSpec::Count(n)) {
            Some((path, p)) => self.push_at(path, p),
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// [`where_value_count_ge`](Self::where_value_count_ge) の否定: 値の等しい row が `n` 個未満 (0 個も含む)。
    /// この row の列に値が無ければ真 ([`where_not_exists_eq`](Self::where_not_exists_eq) と同じ)。 `n == 0` は常に偽。
    pub fn where_value_count_lt(mut self, my_col: &str, sub: Query<'a>, their_col: &str, n: u64) -> Self {
        match self.exists_eq_pred(my_col, sub, their_col, ThSpec::Count(n)).filter(|_| n > 0) {
            Some((path, p)) => {
                if !path.is_empty() {
                    self.preds.push(Predicate::Present(path[0]));
                }
                self.push_at(path, Predicate::Not(Box::new(p)))
            }
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// `sub` (別の table への query) の row のうち、 ref 列 `via_col` でこの row を指しているものが 1 つ以上あり、
    /// その列 `sum_col` の値の和が **`n` 以上** (SQL の `HAVING SUM(sum_col) >= n`)。
    ///
    /// ```ignore
    /// // 注文の合計金額が 100 万以上の顧客
    /// let q = customers.all().where_sum_ge(orders.where_eq("status", "paid"), "customer", "amount", 1_000_000);
    /// ```
    ///
    /// - `sum_col` は `sub` の table の Number / BigInt 列 (違えば常に 0 件)。 値の無い row は 0 として足す
    /// - 指している row が 1 つも無い row は入らない (SQL と同じく、 行の無い group の和は NULL)
    /// - find / count / subscribe のどれでも。 購読では、 数えている row の出入り・和の列の書き換えで和が `n` を
    ///   またいだ row が出入りする
    pub fn where_sum_ge(mut self, sub: Query<'a>, via_col: &str, sum_col: &str, n: i64) -> Self {
        match self.exists_pred(sub, via_col, ThSpec::Sum(sum_col, n as i128)) {
            Some(p) => self.preds.push(p),
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// [`where_sum_ge`](Self::where_sum_ge) の否定: 指している row が無いか、 和が `n` 未満。
    pub fn where_sum_lt(mut self, sub: Query<'a>, via_col: &str, sum_col: &str, n: i64) -> Self {
        match self.exists_pred(sub, via_col, ThSpec::Sum(sum_col, n as i128)) {
            Some(p) => self.preds.push(Predicate::Not(Box::new(p))),
            // 列が不正は常に 0 件 (他の where_* と同じ)
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// `sub` の row のうち、 列 `their_col` の値がこの row の列 `my_col` の値と等しいものが 1 つ以上あり、 その列
    /// `sum_col` の和が **`n` 以上** ([`where_value_count_ge`](Self::where_value_count_ge) の和の版)。
    pub fn where_value_sum_ge(mut self, my_col: &str, sub: Query<'a>, their_col: &str, sum_col: &str, n: i64) -> Self {
        match self.exists_eq_pred(my_col, sub, their_col, ThSpec::Sum(sum_col, n as i128)) {
            Some((path, p)) => self.push_at(path, p),
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// [`where_value_sum_ge`](Self::where_value_sum_ge) の否定: 値の等しい row が無いか、 和が `n` 未満。 この row の
    /// 列に値が無ければ真。
    pub fn where_value_sum_lt(mut self, my_col: &str, sub: Query<'a>, their_col: &str, sum_col: &str, n: i64) -> Self {
        match self.exists_eq_pred(my_col, sub, their_col, ThSpec::Sum(sum_col, n as i128)) {
            Some((path, p)) => {
                if !path.is_empty() {
                    self.preds.push(Predicate::Present(path[0]));
                }
                self.push_at(path, Predicate::Not(Box::new(p)))
            }
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// `where_exists_eq` の条件と、 自分の列までの ref の道。 列が無い / 型が違う / Leaf / Ref なら None。
    fn exists_eq_pred(&self, my_col: &str, sub: Query<'a>, their_col: &str, th: ThSpec) -> Option<(Vec<u16>, Predicate)> {
        let (path, mine) = self.resolve_col(my_col)?;
        let (theirs_ty, theirs) = sub.table.col(their_col).map(|c| (c.ty, c.himo_id))?;
        if mine.ty != theirs_ty || matches!(mine.ty, ColumnType::Leaf | ColumnType::Ref) {
            return None;
        }
        let th = th_of(sub.table, th)?;
        let preds = sub.live_preds().ok()?;
        Some((path, Predicate::ExistsEq { mine: mine.himo_id, theirs, th, preds }))
    }

    /// `where_exists` の条件。 `via_col` がこの table を指す ref 列でなければ None。
    fn exists_pred(&self, sub: Query<'a>, via_col: &str, th: ThSpec) -> Option<Predicate> {
        let cd = sub.table.col(via_col)?;
        let points_here = cd.ty == ColumnType::Ref
            && sub.table.relations.iter().any(|r| {
                r.from_col.eq_ignore_ascii_case(via_col) && r.to_table.eq_ignore_ascii_case(&self.table.name)
            });
        if !points_here {
            return None;
        }
        let via = cd.himo_id;
        let th = th_of(sub.table, th)?;
        let preds = sub.live_preds().ok()?;
        Some(Predicate::Exists { via, th, preds })
    }

    /// `col` に値がある (SQL の `col IS NOT NULL`)。
    pub fn where_not_null(mut self, col: &str) -> Self {
        match self.resolve_col(col) {
            Some((path, cd)) => self.push_at(path, Predicate::Present(cd.himo_id)),
            None => self.preds.push(Predicate::Eq(u16::MAX, u64::MAX)),
        }
        self
    }

    /// この条件 **または** `other` の条件 (同じ table への query)。 `a.or(b).where_eq(..)` は
    /// `(a OR b) AND ..`。 find / count / subscribe のどれでも使える。 `limit` は `self` のものを使う。
    ///
    /// ```ignore
    /// let q = users.where_eq("city", "Tokyo").or(users.where_gt("age", 60));
    /// let live = q.subscribe()?;   // 東京在住 または 61 歳以上
    /// ```
    ///
    /// 別の table の query を渡すと `find` / `subscribe` が `BadValue`。
    pub fn or(mut self, other: Query<'a>) -> Self {
        if !std::ptr::eq(self.table, other.table) {
            self.preds = vec![Predicate::Or(Vec::new())];
            return self;
        }
        let mine = std::mem::take(&mut self.preds);
        self.preds.push(Predicate::Or(vec![mine, other.preds]));
        self
    }

    pub fn limit(mut self, n: usize) -> Self {
        self.limit = Some(n);
        self
    }

    /// 件数 (`find()?.len()` と同じ)。 条件が 1 つの列の等値 / IN / 範囲だけなら、 索引の数 (値ごとの bucket の live の数) を
    /// 足すだけで entity を読まない (等値は O(1)、 範囲は範囲の中の値の数に比例)。 条件の無い `.all()` は、 代表列に値のある
    /// row の数 (書く時に足し引きした数、 O(1))。 並び (`order_by`) のある時は、 並びの列に値の無い row を外す
    /// (`order_by` の doc) ので `find().len()`。等値だけの AND は条件に合う数を直接数える。`limit` があれば超えない。
    pub fn count(self) -> Result<usize, SchemaError> {
        // 並びの列に値の無い row は find が外すので、 索引の数では数えない (未知の列は find と同じく誤り)
        if self.order_col()?.is_some() {
            return Ok(self.find()?.len());
        }
        let eng = self.db.engine();
        match Plan::of(eng, &self.preds)? {
            Plan::Empty => return Ok(0),
            Plan::Simple(s) => {
                // 条件なし = `.all()`: 代表列に値のある row (`find_set` と同じ集合)
                let n = if s.is_empty() { Some(self.rep_himo().map_or(0, |h| eng.count_present_by_id(h))) } else { s.count_only(eng) };
                if let Some(n) = n {
                    return Ok(self.limit.map_or(n, |l| n.min(l)));
                }
                // limit(0) も索引を育てる現行の順序を保つ。0 の時は従来の find に戻す。
                if self.limit != Some(0) && s.eq.len() > 1 && s.in_.is_none() && s.ranges.is_empty() {
                    eng.rebuild();
                    return Ok(eng.query_count_by_id64(&s.eq, self.limit.unwrap_or(usize::MAX)));
                }
            }
            Plan::Complex => {}
        }
        Ok(self.find()?.len())
    }

    pub fn find_one(mut self) -> Result<Option<EntityId>, SchemaError> {
        self.limit = Some(1);
        Ok(self.find()?.into_iter().next())
    }

    pub fn find(mut self) -> Result<Vec<EntityId>, SchemaError> {
        let Some((path, himo, desc)) = self.order_col()? else { return self.find_set() };
        let limit = self.limit.take();
        self.order = None;
        let eng = self.db.engine();
        // この table の列で並べる時は、 列を値の順にたどって limit 件で止めるか、 解いた条件で候補を引いて並べるか
        // (`walk_plan`)。 ref をたどった先の列で並べる時と、 条件が単純でない時は、 候補を引いて並べる
        let plan = if path.is_empty() { self.walk_plan(himo, limit.unwrap_or(usize::MAX))? } else { None };
        let set = match plan {
            Some(Walk::Empty) => return Ok(Vec::new()),
            Some(Walk::Run { s, lo, hi, rep }) => {
                let keep = |e: EntityId| s.holds(eng, e, Seed::None) && rep.is_none_or(|r| eng.get_by_id(e, r).is_some());
                return Ok(eng.ordered_by_id(himo, lo, hi, desc, limit.unwrap_or(usize::MAX), keep));
            }
            Some(Walk::Sort(s)) => s.find(eng),
            None => self.find_set()?,
        };
        // 並べてから切る: 集合は limit 無しで取り、 並びの値 (ref の道をたどった先) で並べる
        // 並びは engine の値 (BigInt の符号化は大小の順を保つ)
        let mut keyed: Vec<((u64, u32), EntityId)> = set
            .into_iter()
            .filter_map(|e| {
                let mut cur = e;
                for &h in &path {
                    cur = eng.get_by_id(cur, h)? as EntityId;
                }
                let v = eng.get_by_id(cur, himo)?;
                let v = if desc { u64::MAX - v } else { v };
                Some(((v, eng.eid_slot(e)), e)) // #731: 同じ値は場所の順 (engine の並びと同じ)
            })
            .collect();
        keyed.sort_unstable_by_key(|x| x.0);
        let mut out: Vec<EntityId> = keyed.into_iter().map(|x| x.1).collect();
        if let Some(n) = limit {
            out.truncate(n);
        }
        Ok(out)
    }

    fn find_set(self) -> Result<Vec<EntityId>, SchemaError> {
        let eng = self.db.engine();
        eng.rebuild();

        // ref をたどる条件 (`"company.city"`) を含むなら engine の live 条件評価に任せる
        // (候補を索引で引いて ref の逆引きで遡り、 全条件で評価)
        if self.preds.iter().any(|p| {
            matches!(p, Predicate::Via(..) | Predicate::Or(_) | Predicate::Not(_) | Predicate::Present(_) | Predicate::Exists { .. } | Predicate::ExistsEq { .. })
        }) {
            let limit = self.limit;
            let Some(preds) = self.live_preds()? else { return Ok(Vec::new()) };
            let mut out = eng.find_by(preds).map_err(|e| SchemaError::Io(e.to_string()))?;
            if let Some(n) = limit {
                out.truncate(n);
            }
            return Ok(out);
        }

        // Eq / EqText / In / Range を engine の値に解決し、 索引の数で一番少ない条件を種にして、 残りは列で確かめる。
        // column 名は `{table}.{col}` で prefix されてて他テーブルと共有しない設計
        // (case 1: column 名空間分離)。 marker cond は不要。
        let s = match Plan::of(eng, &self.preds)? {
            Plan::Empty => return Ok(Vec::new()),
            Plan::Simple(s) => s,
            Plan::Complex => unreachable!("Via / Or / Not / Present / Exists は find の先頭で find_by に回している"),
        };
        // 上限 0 の呼び出しの後に更新すると、索引をいつ組んだかで返る先頭が変わり得る。
        if let Some(n) = self.limit && n != 0 && !s.eq.is_empty() && s.in_.is_none() && s.ranges.is_empty() {
            return Ok(eng.query_limit_by_id64(&s.eq, n));
        }
        let mut candidates = if s.is_empty() {
            // 条件なし = `.all()` 系 → table 所属を表す代表 column (PK or first col) で 「値が tie された全 entity」 を取る。
            // case 1 設計では「table の row」 = 「table の column を 1 つ以上 tie してる entity」、
            // 厳密には全 column union だが、 代表 column slice で実用上十分。
            match self.rep_himo() {
                Some(hid) => eng.entities_with_himo(hid),
                None => Vec::new(),
            }
        } else {
            s.find(eng)
        };
        if let Some(n) = self.limit { candidates.truncate(n); }
        Ok(candidates)
    }

    /// table 所属を表す代表 column (PK、 無ければ先頭の列) の himo。
    fn rep_himo(&self) -> Option<u16> {
        self.table.pk
            .or(if self.table.cols.is_empty() { None } else { Some(0) })
            .map(|i| self.table.cols[i].himo_id)
    }

    /// 条件が単純な時の 最小 / 最大 (`desc`) を、 列 `himo` を値の順にたどって最初に条件に合った row の値で出す。 たどる道を
    /// 使わない時 ([`walk_plan`](Self::walk_plan) の判断) は None (呼び手が候補を引いて読む)。 `Some(None)` = 値のある row が
    /// 無い。
    fn first_value(&self, himo: u16, desc: bool) -> Result<Option<Option<u64>>, SchemaError> {
        match self.walk_plan(himo, 1)? {
            Some(Walk::Empty) => Ok(Some(None)),
            Some(Walk::Run { s, lo, hi, rep }) => {
                let eng = self.db.engine();
                let keep = |e: EntityId| s.holds(eng, e, Seed::None) && rep.is_none_or(|r| eng.get_by_id(e, r).is_some());
                Ok(Some(eng.first_by_id(himo, lo, hi, desc, keep).map(|(v, _)| v)))
            }
            Some(Walk::Sort(_)) | None => Ok(None),
        }
    }

    /// `order_by` の列 `himo` (この table の列) を値の順にたどって、 条件に合う row を `limit` 件まで読むか (全部を引いて
    /// 並べない)、 候補を引いて並べるかを決める。 None = 条件が単純でない (呼び手が `find_set` で引いて並べる)。
    ///
    /// - 条件が無い (`.all()`) 時は、 find と同じく代表列のある row だけ (たどる時に代表列を確かめる。 並びの列が代表列
    ///   なら要らない)。 条件がある時は、 等値と同じく条件に合う entity
    /// - 並びの列の範囲は、 たどる区間にする (列で確かめない)。 条件が無い (か並びの列の範囲だけ) なら、 limit が無くても
    ///   たどる (値ごとの bucket がそのまま値の順なので並べ直さない)
    /// - ほかの条件がある時は、 候補 m 件を引いて並べる手間 (m 件ぶん) と、 たどって limit 件に当たるまで読む手間 (条件に
    ///   当たる割合が m / N なら約 limit · N / m 件) を比べ、 m² > 2 · limit · N の時だけたどる。 N は table の eid の枠の
    ///   大きさ (row の数の上限) なので、 迷う時は並べる道に倒れる。 limit が無い時はたどらない。 並べる道には解いた条件を
    ///   そのまま渡す (`Walk::Sort`、 条件を解き直さない)
    fn walk_plan(&self, himo: u16, limit: usize) -> Result<Option<Walk>, SchemaError> {
        let eng = self.db.engine();
        let mut s = match Plan::of(eng, &self.preds)? {
            Plan::Complex => return Ok(None),
            Plan::Empty => return Ok(Some(Walk::Empty)),
            Plan::Simple(s) => s,
        };
        eng.rebuild();
        let rep = if s.is_empty() { self.rep_himo().filter(|&r| r != himo) } else { None };
        let full = s.clone();
        let (lo, hi) = s.take_range(himo);
        if !s.is_empty() {
            let m = s.seed(eng).map_or(0, |(n, _)| n);
            if m == 0 {
                return Ok(Some(Walk::Empty));
            }
            let rows: u64 = eng
                .table_eid_extents(&self.table.name)
                .map_or(u64::MAX, |x| x.iter().map(|&(a, b)| u64::from(b.saturating_sub(a))).sum());
            if limit == usize::MAX || (m as u128) * (m as u128) <= 2 * (limit as u128) * u128::from(rows) {
                return Ok(Some(Walk::Sort(full)));
            }
        }
        Ok(Some(Walk::Run { s, lo, hi, rep }))
    }

    /// この条件の **結果集合を購読する** (live query)。 以降の書き込みで結果が変わった分
    /// だけを [`LiveQuery::poll`] が返す。 `find()` を毎回呼び直す代わりに使う。
    ///
    /// ```ignore
    /// let tokyo = users.where_eq("city", "Tokyo").subscribe()?;
    /// let first = tokyo.poll();   // 登録時点の全件が added
    /// users.insert().set("id", 9i64).set("city", "Tokyo").commit()?;
    /// let d = tokyo.poll();       // d.added == [新しい row]
    /// tokyo.count();              // 今の件数 (find().len() と同じ)
    /// ```
    ///
    /// - 結果集合は空から始まり、 `poll()` の差分 (removed → added の順) を積めば常に
    ///   その時点の `find()` と同じ集合になる。 初回 `poll()` は登録時点の全件を返す
    /// - local の書き込みも sync で届いた他 peer の書き込みも同じように届く
    /// - 追うのは **row の出入り**だけ。 結果に入ったままの row の中身の変化 (条件に無い
    ///   列の更新など) は届かないので、 中身は poll 後に読む
    /// - 返り値を drop すると購読解除。 `Database` を借用しないので struct に持てる
    /// - 条件は `find()` と同じ (`where_eq` / `where_ref` / `where_in` / `where_range` /
    ///   `where_gt` 系、 条件なし = table の全 row)。 まだ誰も書いていない文字列への
    ///   `where_eq` も、 後から書かれた時点で一致する
    ///
    /// `order_by` + `limit` は先頭 k 件の購読 (差分は先頭 k 件への出入り、 並びは `ranked`)。
    /// `where_in` / 枝が同じ形の `or` も使える (形の違う枝の `or` は `BadValue`)。
    ///
    /// `order_by` 無しの `limit`、 または未知の列 / 型の合わない値の `where_eq` は `BadValue`
    /// (`find()` なら常に 0 件になる条件 — 購読では書き間違いとして返す)。
    pub fn subscribe(self) -> Result<LiveQuery, SchemaError> {
        let order = self.order_col()?;
        let limit = self.limit;
        if limit.is_some() && order.is_none() {
            return Err(SchemaError::BadValue("subscribe: limit needs order_by".into()));
        }
        let eng = self.db.arc_engine();
        let preds = self.live_preds()?.ok_or_else(|| {
            SchemaError::BadValue(
                "subscribe: where_eq on an unknown column or with a mismatched value type".into(),
            )
        })?;
        let inner = match (order, limit) {
            (Some((path, himo, desc)), Some(k)) => {
                eng.subscribe_top(preds, path, himo, desc, k).map_err(|e| SchemaError::BadValue(e.to_string()))?
            }
            _ => eng.subscribe(preds).map_err(|e| SchemaError::Io(e.to_string()))?,
        };
        Ok(LiveQuery { inner: Arc::new(inner), eng })
    }

    /// ref をたどる条件 (`where_eq("company.city", "Tokyo")`) を **ref の先の row (group) 単位**
    /// で購読する。 差分は 「条件を満たすようになった / 外れた会社」、 社員は
    /// [`GroupedLiveQuery::members`] で会社から逆引きする。 会社の所在地を 1 個書き換えた時の
    /// 差分は会社 1 件で、 配下の社員が何人でも O(1)。
    ///
    /// - dotted な条件は全部同じ ref 列から始まること (`company.city` と `company.region.name` は可、
    ///   `company.city` と `dept.name` は不可)。 dotted な条件が 1 本以上要る
    /// - dotted でない条件 (`where_gt("age", 30)` など) は `members` / `count` で絞る
    /// - 社員の異動や社員側の条件の変化は差分に出ない — `members` / `count` を引いた時点の中身が返る
    pub fn subscribe_grouped(self) -> Result<GroupedLiveQuery, SchemaError> {
        if self.limit.is_some() {
            return Err(SchemaError::BadValue("subscribe: limit is not supported".into()));
        }
        let eng = self.db.arc_engine();
        let preds = self.live_preds()?.ok_or_else(|| {
            SchemaError::BadValue(
                "subscribe: where_eq on an unknown column or with a mismatched value type".into(),
            )
        })?;
        let inner = eng.subscribe_grouped(preds).map_err(|e| SchemaError::BadValue(e.to_string()))?;
        Ok(GroupedLiveQuery { inner, eng })
    }

    /// 見直す場所だけを返す購読。 分け方は [`subscribe_grouped`](Self::subscribe_grouped) と同じ (差分は group = ref の先の
    /// row の出入り)。 加えて poll の `touched` に、 **前回 poll 以降に ref の列や dotted でない条件の列が書かれた row** が出る。
    /// row ごとの答えは持たず計算もしない: アプリは `touched` の row を [`TouchedLiveQuery::group_of`] で引き直す
    /// (異動・年齢の変化・削除・作り直しも、 引き直すだけで今の状態になる)。 書き込み 1 回のコストは印 1 つ。
    ///
    /// ```ignore
    /// let w = users.where_eq("company.city", "Tokyo").where_ge("age", 30).subscribe_touched()?;
    /// let d = w.poll();
    /// for (g, staff) in d.added.iter().zip(w.members_many(&d.added)) { /* 入った会社の社員 */ }
    /// for u in d.touched { match w.group_of(u) { Some(g) => { /* 居る (会社 g) */ } None => { /* 居ない */ } } }
    /// ```
    ///
    /// - dotted でない条件は列 1 つで決まるもの (`where_eq` / `where_in` / `where_range` / `where_gt` 系 / `where_ne` /
    ///   `where_null` など) だけ。 `where_exists` 系は `BadValue`
    /// - `limit` は `BadValue`
    pub fn subscribe_touched(self) -> Result<TouchedLiveQuery, SchemaError> {
        if self.limit.is_some() {
            return Err(SchemaError::BadValue("subscribe: limit is not supported".into()));
        }
        let eng = self.db.arc_engine();
        let preds = self.live_preds()?.ok_or_else(|| {
            SchemaError::BadValue(
                "subscribe: where_eq on an unknown column or with a mismatched value type".into(),
            )
        })?;
        let inner = eng.subscribe_touched(preds).map_err(|e| SchemaError::BadValue(e.to_string()))?;
        Ok(TouchedLiveQuery { inner, eng })
    }

    /// この条件の結果を **列 `col` の値ごとに数えた件数** を購読する (live の `GROUP BY col` +
    /// `COUNT(*)`)。 `col` は `"company.city"` のように ref 列をたどってもよい。
    ///
    /// ```ignore
    /// let by_city = users.where_eq("status", "active").subscribe_counts("company.city")?;
    /// for (city, n) in by_city.poll() { /* 件数が変わった city と今の件数 (0 = 居なくなった) */ }
    /// by_city.get(&Value::Text("Tokyo".into()));
    /// ```
    ///
    /// - `col` に値の無い row は数えない (NULL の group は無い)
    /// - `col` が Leaf 列 (row ごとに固有の文字列)、 `limit` 付き、 形の違う枝の `or` は `BadValue`
    ///   (`where_in` や同じ形の `or` (`city = A OR city = B`) は可)
    pub fn subscribe_counts(self, col: &str) -> Result<LiveCounts, SchemaError> {
        self.subscribe_agg(col, None)
    }

    /// この条件の結果を列 `col` の値で group 分けし、 **件数が `n` 以上の group** を購読する (live の
    /// `GROUP BY col HAVING COUNT(*) >= n`)。 差分は閾値をまたいだ group の値。
    ///
    /// ```ignore
    /// // 開いた店が 3 軒以上ある街
    /// let busy = shops.where_eq("open", 1i64).subscribe_having("city", 3)?;
    /// for city in busy.poll().added { /* 3 軒以上になった街 */ }
    /// ```
    ///
    /// - group の row を引きたい時は [`where_count_ge`](Self::where_count_ge) (ref で指されている row) /
    ///   [`where_value_count_ge`](Self::where_value_count_ge) (値の等しい row) で条件にする
    /// - `col` の条件は [`subscribe_counts`](Self::subscribe_counts) と同じ。 `n == 0` は `BadValue`
    pub fn subscribe_having(self, col: &str, n: u64) -> Result<LiveHaving, SchemaError> {
        if n == 0 {
            return Err(SchemaError::BadValue("subscribe_having: n must be at least 1".into()));
        }
        let counts = self.subscribe_agg(col, None)?;
        Ok(LiveHaving { counts, th: HavingTh::Count(n), have: Default::default() })
    }

    /// この条件の結果を列 `col` の値で group 分けし、 **列 `sum_col` の和が `n` 以上の group** を購読する (live の
    /// `GROUP BY col HAVING SUM(sum_col) >= n`、 行の無い group は入らない)。 差分は閾値をまたいだ group の値。
    /// `sum_col` の条件は [`subscribe_sums`](Self::subscribe_sums) と同じ。
    ///
    /// ```ignore
    /// // 支払い済みの注文の合計が 100 万以上の地域
    /// let big = orders.where_eq("status", "paid").subscribe_having_sum("region", "amount", 1_000_000)?;
    /// ```
    pub fn subscribe_having_sum(self, col: &str, sum_col: &str, n: i64) -> Result<LiveHaving, SchemaError> {
        let counts = self.subscribe_sums(col, sum_col)?;
        Ok(LiveHaving { counts, th: HavingTh::Sum(n as i128), have: Default::default() })
    }

    /// [`subscribe_counts`](Self::subscribe_counts) に加えて、 group ごとに列 `sum_col` の値の和も持つ
    /// (live の `GROUP BY col` + `COUNT(*)` + `SUM(sum_col)`)。 平均は合計 / 件数。
    ///
    /// ```ignore
    /// let pay = users.where_eq("status", "active").subscribe_sums("company.city", "salary")?;
    /// for (city, n, total) in pay.poll_sums() { /* 件数か合計が変わった city */ }
    /// ```
    ///
    /// - `sum_col` はこの table の Number 列 (ref をたどる列は不可)。 値の無い row は件数に入り、
    ///   合計には 0 として足す (SQL の `SUM` と同じく NULL を無視)
    /// - 合計の列の書き換えも届く (row の出入りが無くても)
    pub fn subscribe_sums(self, col: &str, sum_col: &str) -> Result<LiveCounts, SchemaError> {
        let cd = self
            .table
            .col(sum_col)
            .filter(|c| matches!(c.ty, ColumnType::Number | ColumnType::BigInt))
            .ok_or_else(|| SchemaError::BadValue(format!("subscribe_sums: {sum_col} is not a Number / BigInt column of this table")))?;
        let big = cd.ty == ColumnType::BigInt;
        let h = cd.himo_id;
        self.subscribe_agg(col, Some((h, big)))
    }

    fn subscribe_agg(self, col: &str, sum: Option<(u16, bool)>) -> Result<LiveCounts, SchemaError> {
        if self.limit.is_some() {
            return Err(SchemaError::BadValue("subscribe_counts: limit is not supported".into()));
        }
        let (path, cd) = self
            .resolve_col(col)
            .ok_or_else(|| SchemaError::BadValue(format!("subscribe_counts: unknown column {col}")))?;
        if cd.ty == ColumnType::Leaf {
            return Err(SchemaError::BadValue("subscribe_counts: cannot group by a Leaf column".into()));
        }
        let eng = self.db.arc_engine();
        let preds = self.live_preds()?.ok_or_else(|| {
            SchemaError::BadValue(
                "subscribe: where_eq on an unknown column or with a mismatched value type".into(),
            )
        })?;
        let inner = match sum {
            Some((h, _)) => eng.subscribe_sums(preds, path, cd.himo_id, h),
            None => eng.subscribe_counts(preds, path, cd.himo_id),
        }
        .map_err(|e| SchemaError::BadValue(e.to_string()))?;
        Ok(LiveCounts { inner: Arc::new(inner), eng, ty: cd.ty, sum_big: sum.is_some_and(|s| s.1) })
    }

    /// この query の答えに名前を付けて **宣言する**: 集合 (`order_by(..).limit(k)` なら先頭 k 件) の購読を engine が持ち、 形は
    /// DB (`{db}/tables`) に保存されて、 開き直すと engine が開く時に (WAL の再生の前に) 購読を張り直す。 以後は
    /// [`Database::answer`] で名前から取るだけ (条件を書き直さない)。
    ///
    /// ```ignore
    /// let adults = users.where_gt("age", 30i64).answer("adults")?;   // 宣言 + 今すぐ使える購読
    /// // 開き直した後
    /// let adults = db.answer("adults").and_then(Answer::into_query).unwrap();
    /// adults.poll();   // 最初の poll が種を作る (全件 added)、 以後は差分
    /// ```
    ///
    /// - 返す購読は [`subscribe`](Self::subscribe) と同じ API。 engine が持つ購読を指すので、 落としても購読は残る
    ///   (poll の状態は 1 つ)。 種 (表の走査) は最初の poll が作る (開くのは遅くならない)
    /// - 同じ名前に同じ形をもう一度宣言するのは何もしない (同じ購読)。 違う形なら置き換える。 外すのは
    ///   [`Database::drop_answer`]
    /// - 形の決まり (`limit` には `order_by` が要る、 など) は `subscribe` と同じ。 readonly で開いた DB の宣言は保存しない
    pub fn answer(self, name: &str) -> Result<LiveQuery, SchemaError> {
        let order = self.order_col()?;
        let limit = self.limit;
        if limit.is_some() && order.is_none() {
            return Err(SchemaError::BadValue("answer: limit needs order_by".into()));
        }
        let eng = self.db.arc_engine();
        let preds = self.live_preds()?.ok_or_else(|| {
            SchemaError::BadValue("answer: where_eq on an unknown column or with a mismatched value type".into())
        })?;
        let spec = match (order, limit) {
            (Some((order_path, order_himo, desc)), Some(k)) => AnswerSpec::Top {
                preds,
                order_path,
                order_himo,
                desc,
                limit: u32::try_from(k).map_err(|_| SchemaError::BadValue("answer: limit is too large".into()))?,
            },
            _ => AnswerSpec::Set { preds },
        };
        match eng.declare_answer(name, spec).map_err(|e| SchemaError::BadValue(e.to_string()))? {
            AnswerHandle::Query(inner) => Ok(LiveQuery { inner, eng }),
            AnswerHandle::Counts(_) => Err(SchemaError::Internal("answer: engine returned a counts subscription".into())),
        }
    }

    /// [`subscribe_counts`](Self::subscribe_counts) の宣言版 (決まりは [`answer`](Self::answer) と同じ)。
    pub fn answer_counts(self, name: &str, col: &str) -> Result<LiveCounts, SchemaError> {
        self.answer_agg(name, col, None)
    }

    /// [`subscribe_sums`](Self::subscribe_sums) の宣言版 (決まりは [`answer`](Self::answer) と同じ)。
    pub fn answer_sums(self, name: &str, col: &str, sum_col: &str) -> Result<LiveCounts, SchemaError> {
        let cd = self
            .table
            .col(sum_col)
            .filter(|c| matches!(c.ty, ColumnType::Number | ColumnType::BigInt))
            .ok_or_else(|| SchemaError::BadValue(format!("answer_sums: {sum_col} is not a Number / BigInt column of this table")))?;
        let big = cd.ty == ColumnType::BigInt;
        let h = cd.himo_id;
        self.answer_agg(name, col, Some((h, big)))
    }

    fn answer_agg(self, name: &str, col: &str, sum: Option<(u16, bool)>) -> Result<LiveCounts, SchemaError> {
        if self.limit.is_some() {
            return Err(SchemaError::BadValue("answer_counts: limit is not supported".into()));
        }
        let (group_path, cd) = self
            .resolve_col(col)
            .ok_or_else(|| SchemaError::BadValue(format!("answer_counts: unknown column {col}")))?;
        if cd.ty == ColumnType::Leaf {
            return Err(SchemaError::BadValue("answer_counts: cannot group by a Leaf column".into()));
        }
        let eng = self.db.arc_engine();
        let preds = self.live_preds()?.ok_or_else(|| {
            SchemaError::BadValue("answer: where_eq on an unknown column or with a mismatched value type".into())
        })?;
        let spec = AnswerSpec::Counts { preds, group_path, group_himo: cd.himo_id, sum_himo: sum.map(|s| s.0) };
        match eng.declare_answer(name, spec).map_err(|e| SchemaError::BadValue(e.to_string()))? {
            AnswerHandle::Counts(inner) => {
                Ok(LiveCounts { inner, eng, ty: cd.ty, sum_big: sum.is_some_and(|s| s.1) })
            }
            AnswerHandle::Query(_) => Err(SchemaError::Internal("answer_counts: engine returned a set subscription".into())),
        }
    }

    /// ablation / 計測用: engine の `subscribe_expand_always` で購読する (結果は `subscribe`
    /// と同じ、 poll のコストだけが変わる)。
    #[doc(hidden)]
    pub fn subscribe_expand_always(self) -> Result<LiveQuery, SchemaError> {
        if self.limit.is_some() {
            return Err(SchemaError::BadValue("subscribe: limit is not supported".into()));
        }
        let eng = self.db.arc_engine();
        let preds = self.live_preds()?.ok_or_else(|| {
            SchemaError::BadValue(
                "subscribe: where_eq on an unknown column or with a mismatched value type".into(),
            )
        })?;
        let inner = eng.subscribe_expand_always(preds).map_err(|e| SchemaError::Io(e.to_string()))?;
        Ok(LiveQuery { inner: Arc::new(inner), eng })
    }

    /// 条件を engine の `LivePred` に写す。 `None` = 常に 0 件になる条件 (未知の列 / 型不一致の
    /// `where_eq`)。 条件なし = table の全 row (`find()` と同じ代表列)。
    fn live_preds(self) -> Result<Option<Vec<enchudb_engine::LivePred>>, SchemaError> {
        use enchudb_engine::LivePred;
        /// 閾値を engine の条件に (件数 1 は `Exists` / `ExistsEq`)。
        fn th_pred(via: u16, mine: Option<u16>, th: Th, preds: Vec<LivePred>) -> LivePred {
            match (th, mine) {
                (Th::Count(1), None) => LivePred::Exists { via, preds },
                (Th::Count(1), Some(mine)) => LivePred::ExistsEq { mine, theirs: via, preds },
                (Th::Count(min), _) => LivePred::CountAtLeast { via, mine, min, preds },
                (Th::Sum(sum_himo, min, signed), _) => LivePred::SumAtLeast { via, mine, sum_himo, min, signed, preds },
            }
        }
        let eng = self.db.engine();
        fn conv(eng: &Engine, p: Predicate, rep: Option<u16>) -> Result<Option<LivePred>, SchemaError> {
            let hid_of = |name: &str| -> Result<u16, SchemaError> {
                eng.himo_id(name)
                    .map(|h| h as u16)
                    .ok_or_else(|| SchemaError::Internal(format!("himo not found: {name}")))
            };
            Ok(Some(match p {
                Predicate::Eq(h, _) if h == u16::MAX => return Ok(None),
                Predicate::Eq(h, v) => LivePred::Eq { himo_id: h, value: v },
                Predicate::EqText(h, text) => LivePred::EqText { himo_id: h, text },
                Predicate::In(h, values) => LivePred::In { himo_id: h, values },
                Predicate::Range { himo_name, lo, hi } => LivePred::Range { himo_id: hid_of(&himo_name)?, lo, hi },
                Predicate::Via(path, inner) => match conv(eng, *inner, rep)? {
                    Some(pred) => LivePred::Via { path, pred: Box::new(pred) },
                    None => return Ok(None),
                },
                Predicate::Present(h) => LivePred::Present { himo_id: h },
                Predicate::Exists { via, th, preds } => match preds {
                    Some(preds) => th_pred(via, None, th, preds),
                    None => return Ok(None),
                },
                Predicate::ExistsEq { mine, theirs, th, preds } => match preds {
                    Some(preds) => th_pred(theirs, Some(mine), th, preds),
                    None => return Ok(None),
                },
                Predicate::Not(inner) => match conv(eng, *inner, rep)? {
                    Some(pred) => LivePred::Not(Box::new(pred)),
                    // 中身が常に偽 (未知の値など) = 否定は常に真: 条件を足さない (代表列を持つ row)
                    None => {
                        let rep = rep.ok_or_else(|| SchemaError::BadValue("subscribe: table has no columns".into()))?;
                        LivePred::Present { himo_id: rep }
                    }
                },
                Predicate::Or(branches) => {
                    if branches.is_empty() {
                        return Err(SchemaError::BadValue("or: queries on different tables".into()));
                    }
                    // 常に 0 件になる枝 (未知の列など) は落とす。 全部落ちたら全体が 0 件
                    let mut out = Vec::new();
                    for b in branches {
                        if let Some(conj) = conv_all(eng, b, rep)? {
                            out.push(conj);
                        }
                    }
                    if out.is_empty() {
                        return Ok(None);
                    }
                    LivePred::Or(out)
                }
            }))
        }
        /// AND 1 つ分。 `None` = 常に 0 件。 条件なし (`.all()`) は table の全 row = 代表列を持つ row。
        fn conv_all(eng: &Engine, preds: Vec<Predicate>, rep: Option<u16>) -> Result<Option<Vec<LivePred>>, SchemaError> {
            let mut out = Vec::with_capacity(preds.len().max(1));
            for p in preds {
                match conv(eng, p, rep)? {
                    Some(lp) => out.push(lp),
                    None => return Ok(None),
                }
            }
            // この table の row であることを保証する条件 (自分の列に値がある / 自分の ref 列をたどる) が無ければ
            // (`.all()` / 否定だけ / `where_exists` だけ)、 代表列を持つ row = table の全 row から絞る。
            // `Exists` は 「指されている entity」 なので table の row とは限らない (削除済みの row を指したままの
            // ref もある)
            fn own(p: &LivePred) -> bool {
                match p {
                    LivePred::Not(_)
                    | LivePred::Exists { .. }
                    | LivePred::CountAtLeast { mine: None, .. }
                    | LivePred::SumAtLeast { mine: None, .. } => false,
                    // 自分の ref 列に値がある (中身が否定でも)
                    LivePred::Via { .. } => true,
                    LivePred::Or(bs) => bs.iter().all(|b| b.iter().any(own)),
                    _ => true,
                }
            }
            if !out.iter().any(own) {
                let rep = rep.ok_or_else(|| SchemaError::BadValue("subscribe: table has no columns".into()))?;
                out.push(LivePred::Present { himo_id: rep });
            }
            Ok(Some(out))
        }
        // `.all()` 系 — find() と同じ代表 column (PK or 先頭列) を持つ全 row
        let rep = self.table.pk
            .or(if self.table.cols.is_empty() { None } else { Some(0) })
            .map(|i| self.table.cols[i].himo_id);
        conv_all(eng, self.preds, rep)
    }

    // ──── 0.8.10 (#43): Query 終端の集計 chain API ────
    //
    // 既存 `find()` / `count()` の終端に加えて、 sub-set (= where_*) への
    // scalar / GROUP BY 集計を直接吐く method を追加。 callsite が engine
    // 直叩き (= cylinder + 手書き loop) に堕ちずに schema chain で完結できる。
    //
    // 実装は全て `self.find()` で eid 集合を取り、 engine の `_eids_par`
    // (= 64k 閾値で seq fallback) を呼ぶだけの薄い wrapper。 col 名は
    // `{table}.{col}` で prefix された himo 名に解決。

    /// u32 の集計 (`sum` / `min` / `max` / `group_*` / `histogram`) の列。 BigInt は `BadValue` — 64 bit の値は
    /// [`sum_i128`](Self::sum_i128) / [`min_i64`](Self::min_i64) / [`max_i64`](Self::max_i64) で。
    fn resolve_himo(&self, col: &str) -> Result<String, SchemaError> {
        let cd = self.table.col(col).ok_or_else(|| SchemaError::BadValue(format!("unknown col: {}", col)))?;
        if cd.ty == ColumnType::BigInt {
            return Err(SchemaError::BadValue(format!("{col} is a BigInt column (use sum_i128 / min_i64 / max_i64)")));
        }
        Ok(cd.himo_name.clone())
    }

    /// 64 bit の集計の列: (紐名, BigInt か)。 Number / BigInt の列だけ。
    fn resolve_num(&self, col: &str) -> Result<(String, bool), SchemaError> {
        match self.table.col(col) {
            Some(cd) if matches!(cd.ty, ColumnType::Number | ColumnType::BigInt) => {
                Ok((cd.himo_name.clone(), cd.ty == ColumnType::BigInt))
            }
            Some(_) => Err(SchemaError::BadValue(format!("{col} is not a Number / BigInt column"))),
            None => Err(SchemaError::BadValue(format!("unknown col: {}", col))),
        }
    }

    /// sub-set 内の `col` の合計 (Number / BigInt、 負の数も)。 値の無い row は足さない。
    pub fn sum_i128(self, col: &str) -> Result<i128, SchemaError> {
        let (himo, big) = self.resolve_num(col)?;
        let db = self.db;
        let eids = self.find()?;
        let raw = db.eng.sum64(&himo, &eids) as i128;
        if !big {
            return Ok(raw);
        }
        // BigInt は 1 件ごとに v + 2^63 で載っている
        let n = db.eng.count(&himo, &eids) as i128;
        Ok(raw - (n << 63))
    }

    /// sub-set 内の `col` の最小値 (Number / BigInt)。 条件が単純なら列を値の順にたどる (全部の row を読まない)。
    pub fn min_i64(self, col: &str) -> Result<Option<i64>, SchemaError> {
        self.extreme_i64(col, false)
    }

    /// sub-set 内の `col` の最大値 (Number / BigInt)。 条件が単純なら列を値の順にたどる (全部の row を読まない)。
    pub fn max_i64(self, col: &str) -> Result<Option<i64>, SchemaError> {
        self.extreme_i64(col, true)
    }

    fn extreme_i64(self, col: &str, desc: bool) -> Result<Option<i64>, SchemaError> {
        let (himo, big) = self.resolve_num(col)?;
        let conv = |v: u64| if big { big_val(v) } else { v as i64 };
        if let Some(hid) = self.table.col(col).map(|c| c.himo_id)
            && let Some(v) = self.first_value(hid, desc)?
        {
            return Ok(v.map(conv));
        }
        let db = self.db;
        let eids = self.find()?;
        let v = if desc { db.eng.max64(&himo, &eids) } else { db.eng.min64(&himo, &eids) };
        Ok(v.map(conv))
    }

    /// sub-set 内で `col` が tie された entity 数 (= `SELECT COUNT(col) WHERE ...`)。
    /// 既存 `count()` は entity 数、 こちらは特定 column の non-missing 数。 どの型の列でも。
    pub fn count_col(self, col: &str) -> Result<u32, SchemaError> {
        let himo = self
            .table
            .col(col)
            .map(|cd| cd.himo_name.clone())
            .ok_or_else(|| SchemaError::BadValue(format!("unknown col: {}", col)))?;
        let db = self.db;
        let eids = self.find()?;
        Ok(db.eng.count_eids_par(&himo, &eids))
    }

    /// sub-set 内の `col` の合計 (= `SELECT SUM(col) WHERE ...`)。
    pub fn sum(self, col: &str) -> Result<u64, SchemaError> {
        let himo = self.resolve_himo(col)?;
        let db = self.db;
        let eids = self.find()?;
        Ok(db.eng.sum_eids_par(&himo, &eids))
    }

    /// sub-set 内の `col` の最小値 (= `SELECT MIN(col) WHERE ...`)。 Number の列で条件が単純なら、 列を値の順に
    /// たどって最初に条件に合った row の値 (全部の row を読まない)。
    pub fn min(self, col: &str) -> Result<Option<u32>, SchemaError> {
        self.extreme_u32(col, false)
    }

    /// sub-set 内の `col` の最大値 (= `SELECT MAX(col) WHERE ...`)。 たどり方は [`min`](Self::min) と同じ。
    pub fn max(self, col: &str) -> Result<Option<u32>, SchemaError> {
        self.extreme_u32(col, true)
    }

    fn extreme_u32(self, col: &str, desc: bool) -> Result<Option<u32>, SchemaError> {
        let himo = self.resolve_himo(col)?;
        if let Some(cd) = self.table.col(col).filter(|c| c.ty == ColumnType::Number)
            && let Some(v) = self.first_value(cd.himo_id, desc)?
        {
            return Ok(v.map(|v| v as u32));
        }
        let db = self.db;
        let eids = self.find()?;
        Ok(if desc { db.eng.max_eids_par(&himo, &eids) } else { db.eng.min_eids_par(&himo, &eids) })
    }

    /// sub-set 内で `group` × `sum` の GROUP BY 集計 (= `SUM(sum) GROUP BY group WHERE ...`)。
    /// `sum` の値のある row が 1 つでもある group は、 和が 0 でも返す (件数や hint によらない)。
    pub fn group_sum(self, group: &str, sum: &str) -> Result<Vec<(u32, u64)>, SchemaError> {
        let group_himo = self.resolve_himo(group)?;
        let sum_himo = self.resolve_himo(sum)?;
        let db = self.db;
        let eids = self.find()?;
        Ok(db.eng.group_sum_eids_par(&group_himo, &sum_himo, &eids))
    }

    /// sub-set 内で `group` × `val` の MIN 集計 (= `MIN(val) GROUP BY group WHERE ...`)。
    pub fn group_min(self, group: &str, val: &str) -> Result<Vec<(u32, u32)>, SchemaError> {
        let group_himo = self.resolve_himo(group)?;
        let val_himo = self.resolve_himo(val)?;
        let db = self.db;
        let eids = self.find()?;
        Ok(db.eng.group_min_eids_par(&group_himo, &val_himo, &eids))
    }

    /// sub-set 内で `group` × `val` の MAX 集計 (= `MAX(val) GROUP BY group WHERE ...`)。
    pub fn group_max(self, group: &str, val: &str) -> Result<Vec<(u32, u32)>, SchemaError> {
        let group_himo = self.resolve_himo(group)?;
        let val_himo = self.resolve_himo(val)?;
        let db = self.db;
        let eids = self.find()?;
        Ok(db.eng.group_max_eids_par(&group_himo, &val_himo, &eids))
    }

    /// sub-set 内の `col` 値域 `[vmin, vmax]` を `n_buckets` 等分した頻度
    /// ヒストグラム。 値域外 drop、 戻り値長は常に `n_buckets`。
    pub fn histogram(self, col: &str, vmin: u32, vmax: u32, n_buckets: u32)
        -> Result<Vec<u32>, SchemaError>
    {
        let himo = self.resolve_himo(col)?;
        let db = self.db;
        let eids = self.find()?;
        Ok(db.eng.histogram_eids_par(&himo, &eids, vmin, vmax, n_buckets))
    }
}

// ─────────────────────────── 時点の読み (SQL:2011 の FOR SYSTEM_TIME) ───────────────────────────
//
// 列の履歴: `.history(col)` を宣言した列の、 過去の時点の値と変更の一覧。 時刻はアプリの壁時計の ms (UNIX epoch)。
// 名前は SQL:2011 の system-versioned table の問い (`FOR SYSTEM_TIME AS OF` / `BETWEEN … AND …` / `FROM … TO …` / `ALL`) に揃える。

pub use enchudb_engine::history::{HistoryPoint, HistoryPointError};

/// 時点の読みが答えられない理由。
#[derive(Debug)]
pub enum TemporalError {
    /// 列はあるが履歴が無い (`.history(col)` を宣言していない)。 列そのものが無ければ `Schema(SchemaError::UnknownColumn)`
    NoHistory(String),
    /// 時点が残した履歴の始まり (宣言の時刻 / `delete_history_before` で捨てた所) より前。 `starts_at_ms` 以後なら答えられる
    BeforeHistoryStart { starts_at_ms: u64 },
    /// 履歴の位置を控えられない、または控えと列が合わない。
    Point(HistoryPointError),
    Schema(SchemaError),
}

impl std::fmt::Display for TemporalError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            TemporalError::NoHistory(c) => write!(f, "column {c:?} keeps no history (declare it with .history({c:?}))"),
            TemporalError::Point(e) => write!(f, "{e}"),
            TemporalError::BeforeHistoryStart { starts_at_ms } => {
                write!(f, "the time is before the kept history (history starts at {starts_at_ms} ms)")
            }
            TemporalError::Schema(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for TemporalError {}

impl From<SchemaError> for TemporalError {
    fn from(e: SchemaError) -> Self {
        TemporalError::Schema(e)
    }
}

/// 1 行 1 列の 1 版 (SQL:2011 の履歴の行: 値と、 その値だった期間 [`sys_start_ms`, `sys_end_ms`))。
#[derive(Debug, Clone, PartialEq)]
pub struct RowVersion {
    /// 値 (`None` = 値が無い: 外した / 行を消した)
    pub value: Option<Value>,
    /// この値になった時刻 (ms)
    pub sys_start_ms: u64,
    /// 次の版の時刻 (ms)。 今の版は `None`
    pub sys_end_ms: Option<u64>,
    /// 行を消した版
    pub deleted: bool,
    /// この版より前の版は無い / 捨てた: 宣言した時に既に値のあった行の最初の版 (`sys_start_ms` は宣言の時: 本当にこの値になったのは
    /// それより前、 表示は 「X 以前から」)、 または [`Table::delete_history_before`] で古い版を捨てた後の最初の版 (`sys_start_ms` は
    /// この値になった本当の時刻)
    pub from_history_start: bool,
    /// この版の開始時刻は「遅くとも」。確定した時刻より古い変更を同期で受け取った時や、
    /// 開き直して現在値に揃えた時など。本当の変更はそれより前だったかもしれない。
    pub uncertain: bool,
}

/// 履歴の時刻が表せる ms の上限 (時刻は wall << 20 | logical)。
const HIST_MS_MAX: u64 = (1 << 44) - 1;

/// ms → 履歴の時刻 (その ms の終わり: その ms の中の変更を全部含む)。 表せない先の ms は時刻の最大 (今の値) に飽和させる (前は
/// wall << 20 があふれて小さい時刻になった: レビュー B11)。
fn hist_time_of_ms(ms: u64) -> u64 {
    if ms >= HIST_MS_MAX {
        return u64::MAX;
    }
    enchudb_engine::history::pack(enchudb_oplog::Hlc { wall: ms + 1, logical: 0, peer: 0 }).saturating_sub(1)
}

fn ms_of_hist_time(t: u64) -> u64 {
    enchudb_engine::history::unpack(t).wall
}

impl<'a> Table<'a> {
    /// SQL:2011 `FOR SYSTEM_TIME AS OF ms`: 時点 `ms` (UNIX epoch からの ms = `std::time::SystemTime::now()` と同じ時計) の値を読む。
    ///
    /// - その ms の中の変更を含む: 時刻を取ってすぐ書くと、 書き込みは同じ ms に入って `as_of(その ms)` に見える。 「この書き込みの前」
    ///   を残すなら、 時刻を取った後に次の ms まで待つか、 `ms - 1` を問う
    /// - 今 (確定の線) より先を問うと今の値。 書いている途中の書き込みは、 [`Table::history_now_ms`] 以下の時点なら後から変わらない
    ///
    /// ```ignore
    /// let then = t.for_system_time_as_of(ms);
    /// let score = then.get(eid, "score")?;            // 1 行の値
    /// let rows = then.where_eq("status", "open")?;    // その時に open だった行
    /// ```
    pub fn for_system_time_as_of(&self, ms: u64) -> AsOf<'a> {
        AsOf { db: self.db, table: self.inner, at: ReadTime::Time(hist_time_of_ms(ms)) }
    }

    /// ローカルの表で、選んだ列の履歴を一度に控える。ミリ秒の途中でも直前に書き終えた値まで入る。
    /// どの列にも `.history()` が必要。書き込みと重なり全列の位置を確かめられなければ
    /// `TemporalError::Point(HistoryPointError::Busy)` を返すので再試行できる。
    ///
    /// 空き不足などで、値は変わったのに履歴に入らなかった変更が選んだ列にあれば、先にその行を今の値に
    /// 揃えてから控える。まだ揃えられなければ `HistoryPointError::Unavailable` で、空きが戻った後に
    /// 呼び直せばよい (開き直しは要らない)。選んでいない列や別の表の失敗では断らない。
    ///
    /// 複数の書き込みを一括で確定する機能はない。DB を書き出してから控えを保存し、
    /// 同じ DB で同じ宣言と履歴を残して使う。同期する DB では使えない。
    pub fn history_point(&self, columns: &[&str]) -> Result<HistoryPoint, TemporalError> {
        let mut names = Vec::with_capacity(columns.len());
        for &name in columns {
            names.push(hist_col(self.inner, name)?.himo_name.as_str());
        }
        let eng = self.db.engine();
        eng.history_point(&names).map_err(|e| {
            // 成功時は宣言を二度引かない。失敗した列が分かる時だけ他の時点の読みと同じエラーにする。
            if let HistoryPointError::History(cause) = e {
                for (&column, name) in columns.iter().zip(&names) {
                    if eng.history_starts_at(name) == Err(cause) {
                        return hist_err(column, cause);
                    }
                }
            }
            TemporalError::Point(e)
        })
    }

    /// [`Self::history_point`] の時点を読む。控えに無い列や、宣言し直した列の読みはエラー。
    pub fn at_history_point<'p>(&'p self, point: &'p HistoryPoint) -> AsOf<'p> {
        AsOf { db: self.db, table: self.inner, at: ReadTime::Point(point) }
    }

    /// SQL:2011 `FOR SYSTEM_TIME BETWEEN from_ms AND to_ms`: 期間が [from_ms, to_ms] (両端を含む) に重なる版。
    pub fn for_system_time_between(&self, from_ms: u64, to_ms: u64) -> SystemTimeRange<'a> {
        SystemTimeRange { db: self.db, table: self.inner, from_ms, to_ms: Some(to_ms), to_inclusive: true }
    }

    /// SQL:2011 `FOR SYSTEM_TIME FROM from_ms TO to_ms`: 期間が [from_ms, to_ms) (終わりを含まない) に重なる版。
    pub fn for_system_time_from_to(&self, from_ms: u64, to_ms: u64) -> SystemTimeRange<'a> {
        SystemTimeRange { db: self.db, table: self.inner, from_ms, to_ms: Some(to_ms), to_inclusive: false }
    }

    /// SQL:2011 `FOR SYSTEM_TIME ALL`: 残した版を全部。
    pub fn for_system_time_all(&self) -> SystemTimeRange<'a> {
        SystemTimeRange { db: self.db, table: self.inner, from_ms: 0, to_ms: None, to_inclusive: true }
    }

    /// SQL (MariaDB) の `DELETE HISTORY FROM t BEFORE SYSTEM_TIME ms`: 表の履歴を持つ列の、 時点 `ms` より古い版を捨てる。 いつ・どれだけ
    /// 捨てるか (何日分を残すか) はアプリが決めて定期に呼ぶ。 履歴は区間 (既定 entry 100 万件ほど) ごとに捨てるので、 `ms` より少し古い
    /// 版は残りうる: 捨てた後の履歴の始まりは [`Table::history_starts_at`]。 捨てた後も、 始まり以後の時点の答えは変わらない (始まりの
    /// 時点の値は残す: 各行の最初の版は `from_history_start`)。 書き込みは止めない。 捨てた列の数。
    pub fn delete_history_before(&self, ms: u64) -> Result<usize, TemporalError> {
        let mut n = 0;
        for c in &self.inner.cols {
            if !self.db.eng.history_declarations().contains(&c.himo_name) {
                continue;
            }
            match self.db.eng.delete_history_before(&c.himo_name, hist_time_of_ms(ms)) {
                Ok(Some(_)) => n += 1,
                Ok(None) => {}
                Err(e) => return Err(TemporalError::Schema(SchemaError::Io(e))),
            }
        }
        Ok(n)
    }

    /// 列 `col` の履歴の今 (ms): この時点以下の `as_of` の答えは後から変わらない (書いている途中の書き込みは入らない)。 アプリが
    /// ミリ秒単位で確定した時点を控える時に使う。直前の書き込みがこの時点に含まれないこともある。
    ///
    /// 書き手の process では、 時計 (宣言した列の時計と WAL の時計) を次の ms の始まりへ進める: その後に同じ ms に書いた変更は
    /// 次の ms 以後に刻まれる。同じ ms 内で呼び直しても、その変更が入るとは限らない。
    /// 同期のない単独の書き手で特定の版を含めるには、その版の `sys_start_ms` に達したかを確認する。
    pub fn history_now_ms(&self, col: &str) -> Result<u64, TemporalError> {
        let cd = hist_col(self.inner, col)?;
        let t = self.db.eng.history_settle_now(&cd.himo_name).map_err(|e| hist_err(col, e))?;
        // 確定の線 t までに終わった最後の ms (`as_of(ms)` は ms の終わりまでを含む: t が ms の途中なら、 その ms の t より後の書き込みが
        // 後から入る。 レビュー B2)
        Ok(ms_of_hist_time(t.saturating_add(1)).saturating_sub(1))
    }

    /// 列 `col` の履歴の始まり (ms): これより前の時点は [`TemporalError::BeforeHistoryStart`]。
    pub fn history_starts_at(&self, col: &str) -> Result<u64, TemporalError> {
        let cd = hist_col(self.inner, col)?;
        let h = self.db.eng.history_starts_at(&cd.himo_name).map_err(|e| hist_err(col, e))?;
        Ok(ms_of_hist_time(h))
    }
}

fn hist_col<'t>(t: &'t TableInner, col: &str) -> Result<&'t ColumnInner, TemporalError> {
    t.col(col).ok_or_else(|| TemporalError::Schema(SchemaError::UnknownColumn(col.to_string())))
}

fn hist_err(col: &str, e: enchudb_engine::history::HistError) -> TemporalError {
    use enchudb_engine::history::HistError;
    match e {
        HistError::NotDeclared => TemporalError::NoHistory(col.to_string()),
        HistError::TooOld { starts_at } => TemporalError::BeforeHistoryStart { starts_at_ms: ms_of_hist_time(starts_at) },
        HistError::Unavailable => TemporalError::Schema(SchemaError::Io(
            "history is unavailable for this column. Check the open warnings for incomplete indexes, ambiguous legacy clocks, \
             missing files or a column that no longer supports history"
                .into(),
        )),
    }
}

/// 履歴の値 (列の型の生の数) → `Value`。
fn hist_value(eng: &Engine, cd: &ColumnInner, raw: u64) -> Result<Value, SchemaError> {
    Ok(match cd.ty {
        ColumnType::Number => Value::Number(raw as i64),
        ColumnType::BigInt => Value::Number(big_val(raw)),
        ColumnType::Ref => Value::Ref(eng.ref_eid(raw)),
        ColumnType::Tag => Value::Text(String::from_utf8_lossy(eng.vocab_text(raw as u32)).into_owned()),
        ColumnType::Leaf => Value::Text(String::from_utf8(eng.history_leaf_bytes(cd.himo_id, raw)
            .map_err(|e| SchemaError::Io(e.to_string()))?).map_err(|e| SchemaError::Parse(e.to_string()))?),
    })
}

enum ReadTime<'a> {
    Time(u64),
    Point(&'a HistoryPoint),
}

fn point_error(col: &str, error: HistoryPointError) -> TemporalError {
    match error {
        HistoryPointError::History(e) => hist_err(col, e),
        e => TemporalError::Point(e),
    }
}

/// [`AsOf::get_with_status`] が読んだ 1 行 1 列。値が無い場合にも時刻の不確かさを返す。
#[derive(Debug, Clone, PartialEq)]
pub struct HistoricalValue {
    /// [`AsOf::get`] と同じ値。
    pub value: Option<Value>,
    /// 次の版の始まりが「遅くとも」で、実際の変更は問うた時点より前だったかもしれない。
    /// この印は同期の完了を示すものではない。確定した時刻までの読みでも立ちうる。
    pub uncertain: bool,
}

/// [`Table::for_system_time_as_of`] または [`Table::at_history_point`] の時点。
pub struct AsOf<'a> {
    db: &'a Database,
    table: &'a TableInner,
    at: ReadTime<'a>,
}

impl<'a> AsOf<'a> {
    /// 行 `eid` の列 `col` のその時点の値 (`None` = 値が無い / まだ居ない / 消えていた)。 消えた行も、 前に得た eid で読める。
    /// 遅れて届いた変更などで当時の値が不確かな場合を区別するには [`Self::get_with_status`] を使う。
    pub fn get(&self, eid: EntityId, col: &str) -> Result<Option<Value>, TemporalError> {
        Ok(self.get_with_status(eid, col)?.value)
    }

    /// 値と [`HistoricalValue::uncertain`] を一度に読む。同期で遅れて届いた変更は、確定済みの
    /// 履歴を変えずにその直後に置くため、直前の区間の値は端末によって違いうる。
    pub fn get_with_status(&self, eid: EntityId, col: &str) -> Result<HistoricalValue, TemporalError> {
        let cd = hist_col(self.table, col)?;
        let eng = self.db.engine();
        let at = match self.at {
            ReadTime::Time(t) => eng.value_at(eid, &cd.himo_name, t).map_err(|e| hist_err(col, e))?,
            ReadTime::Point(p) => eng.value_at_point(eid, &cd.himo_name, p).map_err(|e| point_error(col, e))?,
        };
        Ok(HistoricalValue {
            value: at.value.map(|v| hist_value(eng, cd, v)).transpose()?,
            uncertain: at.uncertain,
        })
    }

    /// いくつもの列 (どれも履歴を宣言した列)。
    pub fn get_many(&self, eid: EntityId, cols: &[&str]) -> Result<Vec<Option<Value>>, TemporalError> {
        cols.iter().map(|c| self.get(eid, c)).collect()
    }

    /// その時点に列 `col` が `val` だった行 (順不同)。 消した行も入る: 主キーで引き直すなら主キーの列にも `.history()` を付けて
    /// `get(eid, "id")` で読む。
    pub fn where_eq<V: Into<Value>>(&self, col: &str, val: V) -> Result<Vec<EntityId>, TemporalError> {
        let Some((name, raw)) = self.resolve_eq(col, val)? else { return Ok(Vec::new()) };
        let eng = self.db.engine();
        match self.at {
            ReadTime::Time(t) => eng.pull_at(name, raw, t).map_err(|e| hist_err(col, e)),
            ReadTime::Point(p) => eng.pull_at_point(name, raw, p).map_err(|e| point_error(col, e)),
        }
    }

    fn count_raw(&self, col: &str, name: &str, raw: u64) -> Result<usize, TemporalError> {
        let eng = self.db.engine();
        match self.at {
            ReadTime::Time(t) => eng.count_at(name, raw, t).map_err(|e| hist_err(col, e)),
            ReadTime::Point(p) => eng.count_at_point(name, raw, p).map_err(|e| point_error(col, e)),
        }
    }

    /// 時点・列・型・本文の検査は一覧と件数で共通。
    fn resolve_eq<V: Into<Value>>(&self, col: &str, val: V) -> Result<Option<(&'a str, u64)>, TemporalError> {
        let cd = hist_col(self.table, col)?;
        let eng = self.db.engine();
        let val = val.into();
        let raw = match (cd.ty, &val) {
            (ColumnType::Leaf, Value::Text(s)) => {
                let found = eng.history_leaf_lookup(cd.himo_id, s.as_bytes()).map_err(|e| SchemaError::Io(e.to_string()))?;
                // 読めない本文の行がその時点に居れば、 引いた本文だったかもしれない: 0 件と答えない (#1124)
                for &k in &found.damaged {
                    if self.count_raw(col, &cd.himo_name, k)? != 0 {
                        return Err(SchemaError::Io(format!(
                            "history of {col:?}: a past text that may be the one asked for is missing or damaged (hist/{:04}.leaf/{k:016x})",
                            cd.himo_id
                        )).into());
                    }
                }
                found.key.unwrap_or(u64::MAX)
            }
            _ => value_to_raw_for_query(eng, cd, &val)?,
        };
        if raw == u64::MAX && let ReadTime::Time(t) = self.at {
            // 辞書に無い語でも時点を確かめる。控えは engine 側で列と照合する。
            let h = eng.history_starts_at(&cd.himo_name).map_err(|e| hist_err(col, e))?;
            if t < h {
                return Err(TemporalError::BeforeHistoryStart { starts_at_ms: ms_of_hist_time(h) });
            }
            return Ok(None);
        }
        Ok(Some((&cd.himo_name, raw)))
    }

    /// その時点に列 `col` が `val` だった行の数。
    pub fn count_eq<V: Into<Value>>(&self, col: &str, val: V) -> Result<usize, TemporalError> {
        let Some((name, raw)) = self.resolve_eq(col, val)? else { return Ok(0) };
        self.count_raw(col, name, raw)
    }
}

/// [`Table::for_system_time_between`] / `from_to` / `all` の期間。
pub struct SystemTimeRange<'a> {
    db: &'a Database,
    table: &'a TableInner,
    from_ms: u64,
    to_ms: Option<u64>,
    to_inclusive: bool,
}

impl<'a> SystemTimeRange<'a> {
    /// 行 `eid` の列 `col` の版のうち、 期間に重なる物 (古い順): 「いつ何に変わったか」。 **誰が** 変えたかは残さない (変えた人を
    /// 残すなら、 `changed_by` のような列を作って `.history()` を付け、 同じ commit で書く)。 同じ ms に 2 回変わると、 前の版は長さ 0
    /// (`sys_start_ms == sys_end_ms`) になる。
    pub fn versions(&self, eid: EntityId, col: &str) -> Result<Vec<RowVersion>, TemporalError> {
        let cd = hist_col(self.table, col)?;
        let eng = self.db.engine();
        let h = eng.history(eid, &cd.himo_name).map_err(|e| hist_err(col, e))?;
        // 端が逆 (BETWEEN は to < from、 FROM-TO は to <= from) の期間は空 (SQL:2011 の ASYMMETRIC。 レビュー B10)
        if self.to_ms.is_some_and(|to| if self.to_inclusive { to < self.from_ms } else { to <= self.from_ms }) {
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(h.len());
        for (i, c) in h.iter().enumerate() {
            let start = ms_of_hist_time(c.time);
            let end = h.get(i + 1).map(|n| ms_of_hist_time(n.time));
            // 期間 [start, end) が [from, to] / [from, to) に重なる
            let after_from = end.is_none_or(|e| e > self.from_ms);
            let before_to = match self.to_ms {
                None => true,
                Some(to) if self.to_inclusive => start <= to,
                Some(to) => start < to,
            };
            if after_from && before_to {
                out.push(RowVersion {
                    value: c.value.map(|v| hist_value(eng, cd, v)).transpose()?,
                    sys_start_ms: start,
                    sys_end_ms: end,
                    deleted: c.deleted,
                    from_history_start: c.base,
                    uncertain: c.observed,
                });
            }
        }
        Ok(out)
    }
}

// ─────────────────────────── EntityRef ───────────────────────────

pub struct EntityRef<'a> {
    db: &'a Database,
    table: &'a TableInner,
    eid: EntityId,
}

impl<'a> EntityRef<'a> {
    pub fn eid(&self) -> EntityId { self.eid }

    pub fn get(&self, col: &str) -> Option<Value> {
        let cd = self.table.col(col)?;
        let eng = self.db.engine();
        match cd.ty {
            ColumnType::Number => eng.get(self.eid, &cd.himo_name).map(|v| Value::Number(v as i64)),
            ColumnType::BigInt => eng.get_by_id(self.eid, cd.himo_id).map(|v| Value::Number(big_val(v))),
            // #184: storage の Ref 値は u32 (local 部) なので、素 cast すると find() /
            // commit() が返す full eid (peer prefix 付き) と食い違う。Ref は必ず自 DB 内
            // entity (翻訳済み foreign 含む = 自 prefix) を指すので自 peer_id で復元する。
            ColumnType::Ref => eng
                .get(self.eid, &cd.himo_name)
                .map(|v| Value::Ref(eng.ref_eid(v))),
            // #119: 借用返しの `get_text` は writer 稼働中に seqlock verify を通らず torn
            // bytes を掴む (= from_utf8 が失敗して silent に None を返す)。 元々即コピーして
            // いるので、 verify 付きの owned 版に寄せてもコピー回数は変わらない。
            ColumnType::Tag | ColumnType::Leaf => eng.get_text_owned(self.eid, &cd.himo_name)
                .and_then(|b| String::from_utf8(b).ok().map(Value::Text)),
        }
    }

    /// 複数の列を、 同時に在った組として読む (#206)。 `get` を列ごとに呼ぶと、 間に入った `commit()` で
    /// 同時には無かった組 (新しい hash と古い mtime など) を掴みうる。 これは `commit()` 1 回の途中を見ない
    /// (見たら読み直す)。 未知の列は `None`。
    pub fn get_many(&self, cols: &[&str]) -> Vec<Option<Value>> {
        self.db.engine().read_row(self.eid, || cols.iter().map(|c| self.get(c)).collect())
    }

    /// 単発 set (1 column)。 chain したい場合は `update()` builder を使う。
    pub fn set<V: Into<Value>>(self, col: &str, val: V) -> EntityUpdate<'a> {
        EntityUpdate {
            db: self.db,
            table: self.table,
            eid: self.eid,
            values: vec![(self.table.col_ref(col), val.into())],
        }
    }

    pub fn update(self) -> EntityUpdate<'a> {
        EntityUpdate {
            db: self.db,
            table: self.table,
            eid: self.eid,
            values: Vec::with_capacity(self.table.cols.len()),
        }
    }

    /// 行を消す。 消せなかった時は `WriteRejected` (engine の [`enchudb_engine::Engine::try_delete`] の理由): #1066 の sync する DB を
    /// WAL なしで開いた (`Database::open` / build phase) 時は `Fault(NoWal)` (WAL 付きで開き直す: `open_with_oplog` /
    /// `finish_with_oplog` の後)、 WAL に載らない時は `Fault(WalSpace)` など。 もう消えた行は今まで通り `Ok` (何もしない)。
    pub fn delete(self) -> Result<(), SchemaError> {
        match self.db.engine().try_delete(self.eid) {
            Ok(()) | Err(enchudb_engine::TieRejected::DeadRow) => Ok(()),
            Err(r) => Err(SchemaError::WriteRejected(r)),
        }
    }
}

pub struct EntityUpdate<'a> {
    db: &'a Database,
    table: &'a TableInner,
    eid: EntityId,
    values: Vec<(ColRef<'a>, Value)>,
}

impl<'a> EntityUpdate<'a> {
    pub fn set<V: Into<Value>>(mut self, col: &str, val: V) -> Self {
        self.values.push((self.table.col_ref(col), val.into()));
        self
    }
    pub fn commit(self) -> Result<(), SchemaError> {
        self.commit_checked(None).map(|_| ())
    }

    /// 同じ writer 内で、行を握ったまま期待値と比較して更新する。値がない・違う時は
    /// Ok(false)、更新できたら Ok(true)。未知の列、型違い、削除済みの行、書き込みの失敗は Err。
    /// 期待値に Null は使えない。別の peer との排他や複数列のクラッシュ時の原子性は保証しない。
    pub fn commit_if_eq(self, col: &str, expected: impl Into<Value>) -> Result<bool, SchemaError> {
        let cd = self.table.col_ref(col).get()?;
        let expected = expected.into();
        self.commit_checked(Some((cd, expected)))
    }

    fn commit_checked(self, condition: Option<(&ColumnInner, Value)>) -> Result<bool, SchemaError> {
        let eng = self.db.engine();
        for (col, _) in &self.values {
            col.get()?;
        }
        // #601: 名前を書き換えるなら、 別の生きた行が既にその名前なら断る (名前が同じなら同じデッキ)。 確かめと書き込みは名前の
        // lock で並べる (insert / upsert と同じ lock)
        let pk = self.table.pk.map(|i| &self.table.cols[i]).and_then(|pc| {
            self.values.iter().enumerate().rev().find_map(|(i, (c, v))| {
                matches!(c, ColRef::Known(k) if k.himo_id == pc.himo_id).then_some((i, pc, v))
            })
        });
        let _name_guard = pk.map(|(_, _, v)| self.table.name_locks.lock(v));
        // #1113: 名前を確かめる前に読む (insert と同じ)
        let received = eng.received_names();
        let mut new_name = None;
        if let Some((i, pc, v)) = pk {
            let raw = value_to_raw_for_query(eng, pc, v)?;
            if raw != u64::MAX {
                eng.rebuild();
                let me = eng.eid_slot(self.eid);
                // 消えた行に残った名前の cell は名前を持っている内に入れない (upsert / insert と同じ)
                if eng.query_by_id64(&[(pc.himo_id, raw)]).into_iter().any(|e| eng.eid_slot(e) != me && eng.is_live(e)) {
                    return Err(SchemaError::DuplicatePk);
                }
            }
            new_name = Some((i, pc.himo_id, raw));
        }
        // #206: 行の列を 1 回の書き込みとして書く (read_consistent に途中の組を見せない)
        let _row = eng.write_row(self.eid);
        // #701: 消えた行には書かない。 engine の自分の書き込みは消えた eid にも cell を置けるので、 書くと名前の無い行 (表の全部を
        // 引く時は出ず、 他の列で引く・数える時は出る) が残り、 開き直しても残った。 delete は行の lock の下で行を死なせるので、
        // 行を握ってから見れば、 並んだ delete の前か後かのどちらかに決まる
        if !eng.is_live(self.eid) {
            return Err(SchemaError::BadValue(format!(
                "table '{}': row {:#x} is deleted (an update does not bring a row back)",
                self.table.name, self.eid
            )));
        }
        if let Some((cd, expected)) = condition {
            // Tag の辞書番号と Ref の行き先も、行を握ってから解決する。Leaf は値の bytes で比べる。
            let raw = value_to_raw_for_query(eng, cd, &expected)?;
            let matches = match (cd.ty, &expected) {
                (ColumnType::Leaf, Value::Text(s)) => eng.get_text_owned(self.eid, &cd.himo_name).as_deref() == Some(s.as_bytes()),
                _ => raw != u64::MAX && eng.get_by_id(self.eid, cd.himo_id) == Some(raw),
            };
            if !matches {
                return Ok(false);
            }
        }
        // #715: 検査し、lock した最後の名前だけを書く。途中の名前は WAL にも載せない。
        // #581: 名前が同じなら、名前になった時刻を保つ。
        let write_name = new_name.and_then(|(i, hid, raw)| {
            (raw == u64::MAX || eng.get_by_id(self.eid, hid) != Some(raw)).then_some(i)
        });
        let resolved = self.values.iter().enumerate().filter_map(|(i, (col, v))| {
            let cd = col.get().ok()?;
            if new_name.is_some_and(|(_, hid, _)| cd.himo_id == hid) && Some(i) != write_name {
                return None;
            }
            Some((cd, v))
        });
        write_existing(eng, self.eid, resolved)?;
        drop(_row);
        if let (Some(_), Some((_, hid, _))) = (write_name, new_name) {
            eng.fold_after_local_name(self.eid, hid, received);
        }
        Ok(true)
    }
}

/// 呼び手は行の lock を保持する。列の準備が全部通るまで cell・WAL・購読を変えない。
/// WAL の書き出し自体が途中で失敗した場合は、既に書いた列を巻き戻せない。
fn write_existing<'a>(
    eng: &Engine, eid: EntityId, values: impl Iterator<Item = (&'a ColumnInner, &'a Value)> + Clone,
) -> Result<(), SchemaError> {
    let mut probe = values.clone();
    let Some((first, value)) = probe.next() else { return Ok(()) };
    if probe.next().is_none() {
        return tie_value(eng, eid, first, value);
    }

    // 不正な値なら辞書にも文字列を足さない。
    for (cd, v) in values.clone() {
        if !matches!((cd.ty, v), (ColumnType::Tag | ColumnType::Leaf, Value::Text(_))) {
            let raw = value_to_raw_for_query(eng, cd, v)?;
            eng.prepare_update_cell(eid, cd.himo_id, raw)?;
        }
    }
    let mut text = Vec::new();
    for (cd, v) in values.clone() {
        if let Value::Text(s) = v {
            text.push(eng.prepare_update_text(eid, cd.himo_id, s)?);
        }
    }
    // Leaf の履歴の本文は file に残るので、 全部の列が通ってから置く (#1123)
    for t in &mut text {
        t.archive()?;
    }
    let mut text = text.into_iter();
    for (cd, v) in values {
        if matches!(v, Value::Text(_)) {
            text.next().expect("one reservation per text column").publish()?;
        } else {
            tie_value(eng, eid, cd, v)?;
        }
    }
    Ok(())
}

// ─────────────────────────── helpers ───────────────────────────

/// query 等値判定用の raw u32 化。 Text 列は vocab を引き、 未登録なら
/// `u32::MAX` を返す (caller 側で「結果 0 件」 として扱う前提)。
/// `u64::MAX` = 一致する row は無い (まだ vocab に無い文字列 / Leaf)。
fn value_to_raw_for_query(eng: &Engine, cd: &ColumnInner, v: &Value) -> Result<u64, SchemaError> {
    match (cd.ty, v) {
        (_, Value::Null) => Err(SchemaError::BadValue("Null is not a queryable value".into())),
        (ColumnType::Number, Value::Number(n)) => {
            if *n < 0 || (*n as u64) >= u32::MAX as u64 {
                return Err(SchemaError::BadValue(format!("integer out of u32 range: {n}")));
            }
            Ok(*n as u64)
        }
        (ColumnType::BigInt, Value::Number(n)) => {
            big_raw(*n).ok_or_else(|| SchemaError::BadValue(format!("integer out of BigInt range: {n}")))
        }
        (ColumnType::Tag, Value::Text(s)) => Ok(eng.vocab_id(s).map_or(u64::MAX, u64::from)),
        // Leaf は dedupe しないので等値クエリは原理的に成立しない (毎回別 vid)。
        // 念のため `u64::MAX` を返してクエリ結果 0 件にする。
        (ColumnType::Leaf, Value::Text(_)) => Ok(u64::MAX),
        (ColumnType::Ref, Value::Ref(eid)) => Ok(eng.ref_value(*eid)),
        (t, v) => Err(SchemaError::TypeMismatch(format!("{t:?} vs {v:?}"))),
    }
}

/// 書き込み (tie) 用の型 dispatch。 Text は str をそのまま vocab に流す。
///
/// `cd.himo_id` は build 時に pre-resolve 済みなので、 hot path で `_by_id` 経路を
/// 使って string lookup を避ける。
fn tie_value(eng: &Engine, eid: EntityId, cd: &ColumnInner, v: &Value) -> Result<(), SchemaError> {
    match (cd.ty, v) {
        (_, Value::Null) => Err(SchemaError::BadValue("Null tie not supported (use entity.delete or untie)".into())),
        (ColumnType::Number, Value::Number(n)) => {
            if *n < 0 || (*n as u64) >= u32::MAX as u64 {
                return Err(SchemaError::BadValue(format!("integer out of u32 range: {n}")));
            }
            Ok(eng.try_tie_to_by_id(eid, cd.himo_id, *n as u32)?)
        }
        (ColumnType::BigInt, Value::Number(n)) => {
            let raw = big_raw(*n).ok_or_else(|| SchemaError::BadValue(format!("integer out of BigInt range: {n}")))?;
            Ok(eng.try_tie_to_by_id(eid, cd.himo_id, raw)?)
        }
        (ColumnType::Tag, Value::Text(s)) | (ColumnType::Leaf, Value::Text(s)) => {
            // engine の tie_text_to_by_id は himo の ValueType (Tag / Leaf) を見て
            // vocab.get_or_insert (dedupe) vs vocab.insert (新規 id) を dispatch する。
            Ok(eng.try_tie_text_to_by_id(eid, cd.himo_id, s)?)
        }
        (ColumnType::Ref, Value::Ref(t)) => Ok(eng.try_tie_ref_to_by_id(eid, cd.himo_id, *t)?),
        (t, v) => Err(SchemaError::TypeMismatch(format!("{t:?} vs {v:?}"))),
    }
}

// ─────────────────────────── schema (de)serialize ───────────────────────────

struct RawTableDef {
    name: String,
    cols: Vec<(String, ColumnType)>,
    pk: Option<String>,
    relations: Vec<(String, String)>,
}

/// `.schema` sidecar の serialize 形式は table / column / relation 名を
/// 区切り文字 `|` `;` `:` 改行、 relation は `->` で連結する (下記 `serialize_schema`
/// 参照)。 これらを名前に含むと round-trip で schema が壊れる (issue #61) ため、
/// table / column を define する build 時点で弾いて silent corruption を止める。
fn validate_schema_name(kind: &str, name: &str) -> Result<(), SchemaError> {
    const FORBIDDEN: &[char] = &['|', ';', ':', '\n', '\r'];
    if name.is_empty() {
        return Err(SchemaError::BadValue(format!("{kind} name must not be empty")));
    }
    if let Some(c) = name.chars().find(|c| FORBIDDEN.contains(c)) {
        return Err(SchemaError::BadValue(format!(
            "{kind} name {name:?} contains reserved character {c:?} \
             (| ; : newline and \"->\" are .schema sidecar delimiters)"
        )));
    }
    if name.contains("->") {
        return Err(SchemaError::BadValue(format!(
            "{kind} name {name:?} contains reserved sequence \"->\" \
             (.schema sidecar relation delimiter)"
        )));
    }
    Ok(())
}

/// column 名の追加検証。 `validate_schema_name` (sidecar 区切り文字) に加えて、
/// 0.9.0 で engine の content 互換 layer が `_c_{key}` himo 名を予約したため
/// (`Engine::content` 参照)、 `_c_` prefix の user column を schema 層で弾く。
fn validate_column_name(name: &str) -> Result<(), SchemaError> {
    validate_schema_name("column", name)?;
    if name.starts_with("_c_") {
        return Err(SchemaError::BadValue(format!(
            "column name {name:?} uses reserved prefix \"_c_\" \
             (engine content compat layer himo namespace, 0.9.0)"
        )));
    }
    Ok(())
}

fn serialize_schema(tables: &[Arc<TableInner>]) -> String {
    // format: "v1\n" + per-line "<table>|<col>:TAG[:pk];...|REL:<from>->\<to>;..."
    let mut s = String::from("v1\n");
    for t in tables {
        s.push_str(&t.name);
        s.push('|');
        for (i, c) in t.cols.iter().enumerate() {
            if i > 0 { s.push(';'); }
            s.push_str(&c.name);
            s.push(':');
            s.push_str(c.ty.tag());
            if Some(c.name.as_str()) == t.pk.map(|i| t.cols[i].name.as_str()) {
                s.push_str(":pk");
            }
        }
        if !t.relations.is_empty() {
            s.push('|');
            for (i, r) in t.relations.iter().enumerate() {
                if i > 0 { s.push(';'); }
                s.push_str(&r.from_col);
                s.push_str("->");
                s.push_str(&r.to_table);
            }
        }
        s.push('\n');
    }
    s
}

fn deserialize_schema(s: &str) -> Result<Vec<RawTableDef>, SchemaError> {
    let mut lines = s.lines();
    let header = lines.next().ok_or_else(|| SchemaError::Parse("empty schema".into()))?;
    if header != "v1" { return Err(SchemaError::Parse(format!("unknown schema version: {header}"))); }

    let mut out = Vec::new();
    for line in lines {
        if line.is_empty() { continue; }
        let mut parts = line.split('|');
        let name = parts.next().ok_or_else(|| SchemaError::Parse("missing table name".into()))?.to_string();
        let cols_part = parts.next().ok_or_else(|| SchemaError::Parse("missing cols".into()))?;
        let rel_part = parts.next();

        let mut cols = Vec::new();
        let mut pk = None;
        for spec in cols_part.split(';') {
            if spec.is_empty() { continue; }
            let mut sub = spec.split(':');
            let cname = sub.next().ok_or_else(|| SchemaError::Parse("col name".into()))?.to_string();
            let tag = sub.next().ok_or_else(|| SchemaError::Parse("col tag".into()))?;
            let ty = ColumnType::from_tag(tag)
                .ok_or_else(|| SchemaError::Parse(format!("unknown col tag: {tag}")))?;
            let mut is_pk = false;
            for opt in sub { if opt == "pk" { is_pk = true; } }
            if is_pk { pk = Some(cname.clone()); }
            cols.push((cname, ty));
        }

        let mut relations = Vec::new();
        if let Some(rp) = rel_part {
            for spec in rp.split(';') {
                if spec.is_empty() { continue; }
                let mut sides = spec.split("->");
                let from = sides.next().ok_or_else(|| SchemaError::Parse("rel from".into()))?.to_string();
                let to = sides.next().ok_or_else(|| SchemaError::Parse("rel to".into()))?.to_string();
                relations.push((from, to));
            }
        }
        out.push(RawTableDef { name, cols, pk, relations });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 組の置き場の 2 本の鎖 (兄弟 / row) を、 乱数の操作列で素朴な模型 (番号 → 中身の表) と突き合わせる。 毎回、 鎖の
    /// 中身・前向きの番号・row の鎖を下りた組 (`tuples_with`)・組の中身 (`tuple_at`) と、 組の無い row の鎖が残って
    /// いないこと (置き場の大きさが組の数に比例) を確かめる。 番号は poll の終わりに使い回す。
    #[test]
    fn arena_chains_match_a_model() {
        use std::collections::{BTreeMap, BTreeSet};
        struct Rng(u64);
        impl Rng {
            fn below(&mut self, n: u64) -> u64 {
                self.0 ^= self.0 >> 12;
                self.0 ^= self.0 << 25;
                self.0 ^= self.0 >> 27;
                self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
            }
        }
        // 鎖を前からたどる (前向きの番号も確かめる)
        fn walk(first: u32, links: &[[u32; 2]]) -> BTreeSet<u32> {
            let (mut out, mut back, mut cur) = (BTreeSet::new(), NIL, first);
            while cur != NIL {
                assert_eq!(links[cur as usize][0], back, "前向きの番号が違う ({cur})");
                assert!(out.insert(cur), "鎖が輪になった");
                back = cur;
                cur = links[cur as usize][1];
            }
            out
        }
        let mut rng = Rng(0x5eed_a7e4_0000_0001);
        let mut arenas: Vec<Arena> = vec![Arena::default(), Arena::default()];
        // 模型: 段 0 の番号 → row、 段 1 の番号 → (段 0 の番号, row)
        let (mut m0, mut m1): (BTreeMap<u32, EntityId>, BTreeMap<u32, (u32, EntityId)>) = (BTreeMap::new(), BTreeMap::new());
        for step in 0..20_000 {
            match rng.below(12) {
                0..=2 => {
                    let r = 1 + rng.below(12);
                    if !m0.values().any(|&x| x == r) {
                        m0.insert(arenas[0].alloc(ROOT, r), r);
                    }
                }
                3..=6 => {
                    let Some(&t) = m0.keys().nth(rng.below(m0.len().max(1) as u64) as usize) else { continue };
                    let c = 100 + rng.below(5);
                    if !m1.values().any(|&v| v == (t, c)) {
                        let id = if rng.below(2) == 0 {
                            arenas[1].alloc(t, c)
                        } else {
                            let ch = arenas[1].chain_for(c);
                            arenas[1].alloc_in(t, c, ch)
                        };
                        m1.insert(id, (t, c));
                    }
                }
                7 => {
                    let Some(&t) = m0.keys().nth(rng.below(m0.len().max(1) as u64) as usize) else { continue };
                    let mask = rng.below(32);
                    let keep = |c: EntityId| mask >> (c - 100) & 1 == 1;
                    let mut out = Vec::new();
                    arenas[1].kill_kids(t, keep, &mut out);
                    let want: BTreeSet<u32> = m1.iter().filter(|(_, (u, c))| *u == t && !keep(*c)).map(|(&i, _)| i).collect();
                    assert_eq!(out.iter().copied().collect::<BTreeSet<_>>(), want, "step {step}: kill_kids");
                    m1.retain(|i, _| !want.contains(i));
                }
                8 => {
                    let c = 100 + rng.below(5);
                    let mask = rng.below(1 << 12);
                    let keep = |t: u32| mask >> (t % 12) & 1 == 1;
                    let mut out = Vec::new();
                    arenas[1].kill_row(c, keep, &mut out);
                    let want: BTreeSet<u32> = m1.iter().filter(|(_, (u, x))| *x == c && !keep(*u)).map(|(&i, _)| i).collect();
                    assert_eq!(out.iter().copied().collect::<BTreeSet<_>>(), want, "step {step}: kill_row");
                    m1.retain(|i, _| !want.contains(i));
                }
                9 | 10 => {
                    // 段 0 の組を消す: 先に子を全部消す (poll と同じ約束)
                    let Some((&t, &r)) = m0.iter().nth(rng.below(m0.len().max(1) as u64) as usize) else { continue };
                    let mut out = Vec::new();
                    arenas[1].kill_kids(t, |_| false, &mut out);
                    m1.retain(|_, (u, _)| *u != t);
                    out.clear();
                    arenas[0].kill_row(r, |_| false, &mut out);
                    assert_eq!(out, vec![t], "step {step}: 段 0 の row の組");
                    m0.remove(&t);
                }
                _ => {
                    // poll の終わり: 消えた番号を空ける
                    for a in arenas.iter_mut() {
                        let dead = std::mem::take(&mut a.dead);
                        a.free.extend(dead);
                    }
                }
            }
            // 兄弟の鎖
            for &t in m0.keys() {
                let first = arenas[1].first_kid.get(t as usize).copied().unwrap_or(NIL);
                let want: BTreeSet<u32> = m1.iter().filter(|(_, (u, _))| *u == t).map(|(&i, _)| i).collect();
                assert_eq!(walk(first, &arenas[1].sib), want, "step {step}: {t} の子");
            }
            // row の鎖 (組の無い row は鎖を持たない)
            let rows1: BTreeSet<EntityId> = m1.values().map(|v| v.1).collect();
            assert_eq!(arenas[1].chain_of.keys().copied().collect::<BTreeSet<_>>(), rows1, "step {step}: 段 1 の row の鎖");
            assert_eq!(arenas[0].chain_of.keys().copied().collect::<BTreeSet<_>>(), m0.values().copied().collect(), "step {step}: 段 0");
            for (a, rows) in [(0usize, m0.values().copied().collect::<Vec<_>>()), (1, rows1.iter().copied().collect())] {
                for r in rows {
                    let got = walk(arenas[a].heads[arenas[a].chain_of[&r] as usize], &arenas[a].cousin);
                    let want: BTreeSet<u32> = if a == 0 {
                        m0.iter().filter(|(_, x)| **x == r).map(|(&i, _)| i).collect()
                    } else {
                        m1.iter().filter(|(_, v)| v.1 == r).map(|(&i, _)| i).collect()
                    };
                    assert_eq!(got, want, "step {step}: 段 {a} の row {r} の鎖");
                }
            }
            // row の鎖を下りた組・組の中身
            for (&t, &r) in &m0 {
                let mut got = Vec::new();
                tuples_with(&arenas, 1, 0, r, &mut got);
                let want: BTreeSet<u32> = m1.iter().filter(|(_, (u, _))| *u == t).map(|(&i, _)| i).collect();
                assert_eq!(got.iter().copied().collect::<BTreeSet<_>>(), want, "step {step}: 段 0 の row {r} を持つ組");
                assert_eq!(got.len(), want.len());
            }
            for (&i, &(t, c)) in &m1 {
                assert_eq!(tuple_at(&arenas, 1, i), vec![m0[&t], c], "step {step}: 組 {i} の中身");
            }
        }
    }

    fn tmp(name: &str) -> String {
        format!("/tmp/enchudb-schema-test-{}-{}.db", name, std::process::id())
    }

    #[test]
    fn create_table_and_insert() {
        let path = tmp("create_insert");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        {
            let mut db = Database::create(&path).unwrap();
            let users = db.table("users")
                .number("id")
                .tag("name")
                .number("age")
                .primary_key("id")
                .build()
                .unwrap();

            let alice = users.insert()
                .set("id", 1i64)
                .set("name", "Alice")
                .set("age", 30i64)
                .commit()
                .unwrap();

            assert_eq!(users.entity(alice).get("name"), Some(Value::Text("Alice".into())));
            assert_eq!(users.entity(alice).get("age"), Some(Value::Number(30)));
        }
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    /// 表の handle・問い・行の handle は表を借りるだけで、 `Arc<TableInner>` の参照数を動かさない (2026-10-16: 前は `entity()` /
    /// `insert()` / `where_*` のたびに clone し、 書き手を 8 本並べると参照数の cache line の取り合いで 1 本より遅くなった)。
    /// 対照: `Arc` を clone すれば数は動く (数え方が効いている)。
    #[test]
    fn handles_borrow_the_table_without_counting() {
        let path = tmp("borrow_table");
        let _ = std::fs::remove_dir_all(&path);
        let _ = std::fs::remove_file(&path);
        {
            let mut db = Database::create(&path).unwrap();
            db.table("t").number("id").number("age").primary_key("id").build().unwrap();
            let strong = |db: &Database| Arc::strong_count(db.tables.iter().find(|x| x.name == "t").unwrap());
            assert_eq!(strong(&db), 1);
            let t = db.get_table("t").unwrap();
            let mut eids = Vec::new();
            for i in 0..1000i64 {
                eids.push(t.insert().set("id", i).set("age", i % 50).commit().unwrap());
                let (q, e, b) = (t.where_eq("age", i % 50), t.entity(eids[i as usize]), t.insert());
                assert_eq!(strong(&db), 1, "handle を持っている間 (i = {i})");
                drop((q, e, b));
                t.entity(eids[i as usize]).update().set("age", (i + 1) % 50).commit().unwrap();
            }
            assert_eq!(t.all().count().unwrap(), 1000);
            assert_eq!(t.where_eq("age", 0i64).count().unwrap(), 20);
            let t2 = t.clone();
            assert_eq!(t2.all().count().unwrap(), 1000);
            assert_eq!(strong(&db), 1, "Table の clone も借りるだけ");
            let c = db.tables.iter().find(|x| x.name == "t").unwrap().clone();
            assert_eq!(strong(&db), 2, "対照: Arc を clone すれば数は動く");
            drop(c);
            assert_eq!(strong(&db), 1);
        }
        let _ = std::fs::remove_dir_all(&path);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn where_eq_and_chain() {
        let path = tmp("where_eq");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        {
            let mut db = Database::create(&path).unwrap();
            let users = db.table("users")
                .number("id")
                .tag("name")
                .number("age")
                .tag("city")
                .primary_key("id")
                .build()
                .unwrap();

            users.insert().set("id", 1i64).set("name", "Alice").set("age", 30i64).set("city", "Tokyo").commit().unwrap();
            users.insert().set("id", 2i64).set("name", "Bob").set("age", 30i64).set("city", "Osaka").commit().unwrap();
            users.insert().set("id", 3i64).set("name", "Carol").set("age", 25i64).set("city", "Tokyo").commit().unwrap();

            let age30 = users.where_eq("age", 30i64).find().unwrap();
            assert_eq!(age30.len(), 2);

            let tokyo30 = users.where_eq("age", 30i64).where_eq("city", "Tokyo").find().unwrap();
            assert_eq!(tokyo30.len(), 1);
        }
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn upsert_replaces_pk_row() {
        let path = tmp("upsert");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        {
            let mut db = Database::create(&path).unwrap();
            let t = db.table("kv")
                .tag("key")
                .number("ts")
                .primary_key("key")
                .build()
                .unwrap();
            let _ = t.upsert().set("key", "k1").set("ts", 100i64).commit().unwrap();
            let _ = t.upsert().set("key", "k1").set("ts", 200i64).commit().unwrap();
            let rows = t.where_eq("key", "k1").find().unwrap();
            assert_eq!(rows.len(), 1);
            let ts = t.entity(rows[0]).get("ts");
            assert_eq!(ts, Some(Value::Number(200)));
        }
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    /// #60: 並行 mode で同一 PK を複数 thread が同時 upsert しても重複行が
    /// できないこと。 fix (名前ごとの lock、 前は per-table upsert_lock) 無効化時は TOCTOU で複数行が
    /// できて fail する。
    #[test]
    fn concurrent_upsert_same_pk_does_not_duplicate() {
        let path = tmp("concurrent_upsert_pk");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        let db = {
            let mut db = Database::create(&path).unwrap();
            db.table("kv")
                .tag("key")
                .number("ts")
                .primary_key("key")
                .build()
                .unwrap();
            db.finish_concurrent().unwrap() // Arc<Database>
        };

        let n = 16usize;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(n));
        let mut handles = Vec::with_capacity(n);
        for i in 0..n {
            let db = db.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                // 全 thread を同時 release して contention を最大化
                barrier.wait();
                let t = db.get_table("kv").unwrap();
                t.upsert()
                    .set("key", "k1")
                    .set("ts", (i as i64) + 1)
                    .commit()
                    .unwrap();
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let t = db.get_table("kv").unwrap();
        let rows = t.where_eq("key", "k1").find().unwrap();
        assert_eq!(
            rows.len(),
            1,
            "concurrent upsert of same PK must produce exactly 1 row, got {}",
            rows.len()
        );
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn schema_persists_across_reopen() {
        let path = tmp("persist");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        {
            let mut db = Database::create(&path).unwrap();
            let users = db.table("users").number("id").tag("name").primary_key("id").build().unwrap();
            users.insert().set("id", 1i64).set("name", "Alice").commit().unwrap();
            users.insert().set("id", 2i64).set("name", "Bob").commit().unwrap();
        }
        // reopen — CREATE TABLE 再呼出なしで data 見える
        {
            let db = Database::open(&path).unwrap();
            let tables = db.list_tables();
            assert_eq!(tables.len(), 1);
            assert_eq!(tables[0].name, "users");
            assert_eq!(tables[0].columns.len(), 2);

            let users = db.get_table("users").unwrap();
            let alice = users.where_eq("name", "Alice").find_one().unwrap();
            assert!(alice.is_some());
            let name = users.entity(alice.unwrap()).get("name");
            assert_eq!(name, Some(Value::Text("Alice".into())));
        }
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn delete_and_update() {
        let path = tmp("del_upd");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        {
            let mut db = Database::create(&path).unwrap();
            let t = db.table("notes")
                .number("id")
                .tag("body")
                .number("ts")
                .primary_key("id")
                .build().unwrap();
            let n1 = t.insert().set("id", 1i64).set("body", "hi").set("ts", 100i64).commit().unwrap();
            let _n2 = t.insert().set("id", 2i64).set("body", "yo").set("ts", 200i64).commit().unwrap();

            t.entity(n1).set("ts", 150i64).commit().unwrap();
            assert_eq!(t.entity(n1).get("ts"), Some(Value::Number(150)));

            t.entity(n1).delete().unwrap();
            // entity 削除後は all() からも消える。
            // (実体的には marker himo の tie も消える)
            let remaining = t.all().find().unwrap();
            assert_eq!(remaining.len(), 1);
        }
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn relation_ref_query() {
        let path = tmp("relation");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        {
            let mut db = Database::create(&path).unwrap();

            // companies を build (TableBuilder は &mut db、 build 後 handle は &db 借用)。
            let (ant_id, goo_id) = {
                let companies = db.table("companies").number("id").tag("name").primary_key("id").build().unwrap();
                let a = companies.insert().set("id", 1i64).set("name", "Anthropic").commit().unwrap();
                let g = companies.insert().set("id", 2i64).set("name", "Google").commit().unwrap();
                (a, g)
            }; // companies の借用がここで終わる

            let users = db.table("users")
                .number("id")
                .tag("name")
                .ref_to("company", "companies")
                .primary_key("id")
                .build().unwrap();

            users.insert().set("id", 1i64).set("name", "Alice").set("company", Value::Ref(ant_id)).commit().unwrap();
            users.insert().set("id", 2i64).set("name", "Bob").set("company", Value::Ref(ant_id)).commit().unwrap();
            users.insert().set("id", 3i64).set("name", "Carol").set("company", Value::Ref(goo_id)).commit().unwrap();

            let staff = users.where_ref("company", ant_id).find().unwrap();
            assert_eq!(staff.len(), 2);
        }
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn bindings_extract_himo_id_and_engine_direct_write() {
        // build 時に column 名 → himo_id が pre-resolve されてる。
        // table = 紐の束 declaration なので、 row 識別 marker は存在せず、
        // 抽出した himo_id だけで engine 直叩き write/read が schema find に揃う。
        let path = tmp("bindings");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        let mut db = Database::create(&path).unwrap();
        let _ = db.table("posts")
            .tag("author")
            .number("year")
            .leaf("body")
            .primary_key("author")
            .build()
            .unwrap();

        // bindings 取り出し: column 名 → himo_id だけ
        let (author_hid, year_hid, body_hid) = {
            let posts = db.get_table("posts").unwrap();
            (
                posts.himo_id("author").expect("author hid"),
                posts.himo_id("year").expect("year hid"),
                posts.himo_id("body").expect("body hid"),
            )
        };
        assert_ne!(author_hid, year_hid);
        assert_ne!(author_hid, body_hid);
        // unknown col は None
        assert!(db.get_table("posts").unwrap().himo_id("nope").is_none());

        // engine 直叩き経路で 1 row 書く (marker tie は不要)。
        // 0.7.0: TableBuilder::build が define_table を呼ぶようになったので、
        // 既存 entity() ではなく entity_in("posts") で table 内 eid を払出。
        let e = {
            let eng = db.engine();
            let e = eng.entity_in("posts").expect("entity_in posts");
            eng.tie_text_to_by_id(e, author_hid, "alice");
            eng.tie_to_by_id(e, year_hid, 2026);
            eng.tie_text_to_by_id(e, body_hid, "hello");
            e
        };

        // schema find 経由で見える
        let posts = db.get_table("posts").unwrap();
        let rows = posts.where_eq("author", "alice").find().unwrap();
        assert_eq!(rows.len(), 1, "alice row should be visible via schema find");
        assert_eq!(rows[0], e);

        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn open_readonly_coexists_with_writer() {
        // writer (sf 風) と reader (Studio 風) が同 DB に並行 open できることを確認。
        // 既存 DB を 1 つ作って閉じ、 その後:
        //   - writer (open_with_oplog) で 1 つ open (writer lock 取る)
        //   - reader (open_readonly) を 3 つ並行 open (lock 取らない)
        // 全部 同じ schema が見えること。
        let path = tmp("readonly_coexist");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}.oplog", path));
        let _ = std::fs::remove_file(format!("{}.lock", path));

        // create + 1 row insert + close
        {
            let mut db = Database::create(&path).unwrap();
            db.table("kv").tag("k").number("v").primary_key("k").build().unwrap();
            let kv = db.get_table("kv").unwrap();
            kv.insert().set("k", "x").set("v", 42i64).commit().unwrap();
        }

        // writer + 3 reader 同時 open
        let writer = Database::open(&path).unwrap();
        let r1 = Database::open_readonly(&path).unwrap();
        let r2 = Database::open_readonly(&path).unwrap();
        let r3 = Database::open_readonly(&path).unwrap();

        for db in [&writer, &r1, &r2, &r3] {
            let kv = db.get_table("kv").unwrap();
            let rows = kv.where_eq("k", "x").find().unwrap();
            assert_eq!(rows.len(), 1);
        }

        drop((writer, r1, r2, r3));
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}.oplog", path));
        let _ = std::fs::remove_file(format!("{}.lock", path));
    }

    #[test]
    fn create_growable_with_capacity_apparent_size_scales_down() {
        // issue2: default の 16 M max_entities では layout total ~25 GB で、
        // 空 DB の apparent size も 24 GB の sparse file になる。 cap を絞れば
        // apparent も layout も比例して縮むことを確認する。
        let path_default = tmp("growable_cap_default");
        let path_capped = tmp("growable_cap_65k");
        let _ = std::fs::remove_dir_all(&path_default); // v10: DB は directory
        let _ = std::fs::remove_file(&path_default);
        let _ = std::fs::remove_dir_all(&path_capped); // v10: DB は directory
        let _ = std::fs::remove_file(&path_capped);

        {
            let _db = Database::create_growable(&path_default).unwrap();
        }
        {
            let _db = Database::create_growable_with_capacity(&path_capped, 65_536).unwrap();
        }

        // v10 (request21): 本体は directory + segment で、 見かけ = 書いた分。 旧 test は
        // 「default は 20 GB 以上に見える」 を固定していたが、 それ自体が消えた。 どちらも
        // 数 MB 以下で、 capacity は見かけに効かないことを固定する。
        fn dir_bytes(p: &str) -> u64 {
            fn walk(p: &std::path::Path, acc: &mut u64) {
                for e in std::fs::read_dir(p).unwrap().flatten() {
                    if e.file_type().unwrap().is_dir() { walk(&e.path(), acc); } else { *acc += e.metadata().unwrap().len(); }
                }
            }
            let mut acc = 0; walk(std::path::Path::new(p), &mut acc); acc
        }
        let size_default = dir_bytes(&path_default);
        let size_capped = dir_bytes(&path_capped);
        assert!(size_default < 64 * 1024 * 1024, "default apparent = {}", size_default);
        assert!(size_capped < 64 * 1024 * 1024, "capped apparent = {}", size_capped);

        let _ = std::fs::remove_dir_all(&path_default); // v10: DB は directory
        let _ = std::fs::remove_file(&path_default);
        let _ = std::fs::remove_dir_all(&path_capped); // v10: DB は directory
        let _ = std::fs::remove_file(&path_capped);
    }

    #[test]
    fn finish_with_wal_transitions_to_concurrent() {
        let path = tmp("finish_wal");
        let oplog_path = format!("{}.oplog", path);
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_dir_all(&oplog_path); // v10: DB は directory
        let _ = std::fs::remove_file(&oplog_path);

        let db_arc: Arc<Database> = {
            let mut db = Database::create_growable_tiny(&path).unwrap();
            db.table("kv").tag("key").number("ts").primary_key("key").build().unwrap();
            assert!(!db.is_concurrent());
            db.finish_with_oplog(64 * 1024).unwrap()
        };
        assert!(db_arc.is_concurrent());
        assert_eq!(db_arc.list_tables().len(), 1);

        // concurrent モード下で insert + 確認
        let kv = db_arc.get_table("kv").unwrap();
        kv.insert().set("key", "k1").set("ts", 100i64).commit().unwrap();
        kv.insert().set("key", "k2").set("ts", 200i64).commit().unwrap();
        let rows = kv.where_eq("key", "k1").find().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(kv.entity(rows[0]).get("ts"), Some(Value::Number(100)));

        // Arc clone して別 thread からも見えるか
        let db_clone = db_arc.clone();
        let h = std::thread::spawn(move || {
            let kv = db_clone.get_table("kv").unwrap();
            kv.where_eq("key", "k2").find().unwrap().len()
        });
        assert_eq!(h.join().unwrap(), 1);

        drop(db_arc);
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_dir_all(&oplog_path); // v10: DB は directory
        let _ = std::fs::remove_file(&oplog_path);
    }

    #[test]
    fn open_with_wal_recovers_writes() {
        let path = tmp("open_wal");
        let oplog_path = format!("{}.oplog", path);
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_dir_all(&oplog_path); // v10: DB は directory
        let _ = std::fs::remove_file(&oplog_path);

        // 1: build → finish_with_oplog → 書き込み → oplog_sync で durable
        {
            let mut db = Database::create_growable_tiny(&path).unwrap();
            db.table("kv").tag("key").number("ts").primary_key("key").build().unwrap();
            let arc = db.finish_with_oplog(64 * 1024).unwrap();
            let kv = arc.get_table("kv").unwrap();
            kv.insert().set("key", "alpha").set("ts", 1000i64).commit().unwrap();
            kv.insert().set("key", "beta").set("ts", 2000i64).commit().unwrap();
            arc.engine().oplog_sync().unwrap();
            // Drop は最後の Arc が落ちる時 → consumer thread shutdown で sync
        }

        // 2: open_with_oplog で recover、 schema + data 両方見える
        {
            let arc = Database::open_with_oplog(&path, 64 * 1024).unwrap();
            assert_eq!(arc.list_tables().len(), 1);
            let kv = arc.get_table("kv").unwrap();
            let alpha = kv.where_eq("key", "alpha").find_one().unwrap();
            assert!(alpha.is_some());
            assert_eq!(kv.entity(alpha.unwrap()).get("ts"), Some(Value::Number(1000)));
        }

        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_dir_all(&oplog_path); // v10: DB は directory
        let _ = std::fs::remove_file(&oplog_path);
    }

    #[test]
    fn leaf_column_basic_write_read() {
        let path = tmp("leaf_basic");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        {
            let mut db = Database::create(&path).unwrap();
            let posts = db.table("posts")
                .number("id")
                .tag("title")
                .leaf("body")
                .primary_key("id")
                .build()
                .unwrap();

            let e = posts.insert()
                .set("id", 1i64)
                .set("title", "hello")
                .set("body", "今日の天気は晴れ。良い一日だった。")
                .commit()
                .unwrap();

            // Leaf 列も get で読める (engine 内部では vocab 経由だが API は同じ)
            assert_eq!(
                posts.entity(e).get("body"),
                Some(Value::Text("今日の天気は晴れ。良い一日だった。".into()))
            );
        }
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn leaf_does_not_dedupe() {
        // 同じ文字列を複数 entity の Leaf 列に書いた時、vocab_id が別であることを確認。
        // Tag なら同じ vocab_id を共有するが、Leaf は dedupe しない。
        let path = tmp("leaf_no_dedupe");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        {
            let mut db = Database::create(&path).unwrap();
            let notes = db.table("notes")
                .number("id")
                .leaf("memo")
                .primary_key("id")
                .build()
                .unwrap();

            let e1 = notes.insert().set("id", 1i64).set("memo", "same").commit().unwrap();
            let e2 = notes.insert().set("id", 2i64).set("memo", "same").commit().unwrap();

            // 両方読めて値は同じ
            assert_eq!(notes.entity(e1).get("memo"), Some(Value::Text("same".into())));
            assert_eq!(notes.entity(e2).get("memo"), Some(Value::Text("same".into())));

            // engine 直叩きで vocab_id が違うことを確認 (himo 名は "notes.memo")
            let eng = db.engine();
            let v1 = eng.get(e1, "notes.memo").unwrap();
            let v2 = eng.get(e2, "notes.memo").unwrap();
            assert_ne!(v1, v2, "Leaf は同じ文字列でも別 vocab_id を発行するべき");
        }
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn tag_dedupes_but_leaf_does_not_in_same_db() {
        // 同じ DB で Tag と Leaf を比較。Tag は dedupe、Leaf は dedupe しない。
        let path = tmp("tag_vs_leaf");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        {
            let mut db = Database::create(&path).unwrap();
            let items = db.table("items")
                .number("id")
                .tag("category")
                .leaf("memo")
                .primary_key("id")
                .build()
                .unwrap();

            let e1 = items.insert().set("id", 1i64).set("category", "food").set("memo", "fresh").commit().unwrap();
            let e2 = items.insert().set("id", 2i64).set("category", "food").set("memo", "fresh").commit().unwrap();

            let eng = db.engine();
            // category (Tag) は dedupe → 同 vocab_id
            let cat1 = eng.get(e1, "items.category").unwrap();
            let cat2 = eng.get(e2, "items.category").unwrap();
            assert_eq!(cat1, cat2, "Tag は同じ文字列を dedupe するべき");

            // memo (Leaf) は dedupe しない → 別 vocab_id
            let m1 = eng.get(e1, "items.memo").unwrap();
            let m2 = eng.get(e2, "items.memo").unwrap();
            assert_ne!(m1, m2, "Leaf は dedupe しないべき");
        }
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn leaf_column_persists_across_reopen() {
        let path = tmp("leaf_persist");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        let e = {
            let mut db = Database::create(&path).unwrap();
            let notes = db.table("notes")
                .number("id")
                .leaf("body")
                .primary_key("id")
                .build()
                .unwrap();
            notes.insert()
                .set("id", 1i64)
                .set("body", "to be persisted")
                .commit()
                .unwrap()
        };
        // reopen
        {
            let db = Database::open(&path).unwrap();
            let notes = db.get_table("notes").unwrap();
            assert_eq!(
                notes.entity(e).get("body"),
                Some(Value::Text("to be persisted".into()))
            );
        }
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn enable_sync_creates_reserved_tables() {
        // 0.7.0 Phase 3: enable_sync で _sync_ops / _sync_peers が engine に
        // 登録されること、 user-facing list_tables からは見えないことを確認。
        let path = tmp("sync_enable");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}.tables", path));

        let mut db = Database::create(&path).unwrap();
        // build phase でいくつか user table を作る
        let _ = db.table("posts").number("id").tag("body").primary_key("id").build().unwrap();
        let _ = db.table("users").number("id").tag("name").primary_key("id").build().unwrap();

        // 有効化前は sync_enabled = false
        assert!(!db.sync_enabled());

        // sync を有効化
        db.enable_sync().unwrap();
        assert!(db.sync_enabled());

        // user-facing list_tables には _sync_ops / _sync_peers は出ない
        let info = db.list_tables();
        let user_tables: Vec<&str> = info.iter().map(|t| t.name.as_str()).collect();
        assert!(user_tables.contains(&"posts"));
        assert!(user_tables.contains(&"users"));
        assert!(!user_tables.iter().any(|n| n.starts_with('_')),
                "user list_tables should hide reserved tables, got: {user_tables:?}");

        // engine の list_user_tables (内部 raw) でも reserved は除外される
        let raw = db.engine().list_user_tables();
        assert!(!raw.iter().any(|(_, n, _, _)| n.starts_with('_')));

        // engine 内部 list_tables (= reserved 含む全件) には _sync_* が居る
        let raw_all = db.engine().list_tables();
        assert!(raw_all.iter().any(|(_, n, _, _)| n == "_sync_ops"));
        assert!(raw_all.iter().any(|(_, n, _, _)| n == "_sync_peers"));

        // 2 度目の enable_sync は idempotent
        db.enable_sync().unwrap();

        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn user_table_starting_with_underscore_rejected() {
        // 0.7.0 Phase 3: `_` 始まり名前は reserved 命名空間、 user 経路は弾く。
        let path = tmp("reserved_reject");
        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}.tables", path));

        let mut db = Database::create(&path).unwrap();
        let result = db.table("_my_table").number("id").build();
        let err = match result {
            Err(e) => format!("{:?}", e),
            Ok(_) => panic!("user table starting with '_' should be rejected"),
        };
        assert!(err.contains("reserved") || err.contains("_"),
                "error message should mention reserved namespace, got: {err}");

        let _ = std::fs::remove_dir_all(&path); // v10: DB は directory
        let _ = std::fs::remove_file(&path);
    }
}
