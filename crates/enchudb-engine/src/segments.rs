//! `SegmentSet` — v10 の DB 本体 = **directory + region ごとの segment file** ([[request21]])。
//!
//! ```text
//! foo.db/
//!   header.seg                 ← 今までの 4 KB header と byte 互換 (H_* offset そのまま)
//!   entities.seg
//!   vocab.data.seg  vocab.offsets.seg  vocab.index.seg
//!   himoreg.data.seg  himoreg.offsets.seg  himoreg.index.seg
//!   content.index.seg  content.data.seg
//!   leaf.data.seg              ← leaf_data_size > 0 のとき
//!   tomb.seg                   ← sync 参加 DB (cell_version) のとき
//!   himo/0000.seg ...          ← define_himo 時に作る (himo id で命名、 名前は使わない)
//!   ver/0000.seg ...           ← sync 参加 DB のとき、 himo と同じ id
//! ```
//!
//! 規則は **1 region = 1 segment**、 例外なし。 各 segment の byte 列は旧 1 ファイル layout の
//! region と同一 (Column / EntitySet / … の store format は不変) なので、 旧 v9 file は
//! region 境界で切り出すだけで v10 に移行できる (packed 形式 = 旧 layout、 Phase 2)。
//!
//! `.tables` / `.eidmap` / `.vocabmap` / `.oplog` / `.crc` / `.lock` の sidecar は
//! 今までどおり `{path}.xxx` (directory の隣) に置く (Phase 1 では位置を変えない)。
//!
//! # 何が要らなくなったか
//!
//! - `Layout` の offset 算術: 各 region が独立 file なので offset は常に 0。 `Layout` は
//!   **予約サイズ (= 旧 region size)** と、 packed 形式 (`from_bytes` / wasm) のための
//!   offset 表として残る
//! - 「後ろの region を触ると手前が commit される」 (#172): file 長が segment ごと
//! - 「後から生やせるのは末尾だけ」 (#243 の B-lite): 版数列は `ensure_ver` で
//!   いつでも作れる

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use crate::region::Region;
use crate::segment_map::SegmentMap;

/// segment の種類。 `Himo(hid)` / `Ver(hid)` は himo id で識別する (名前は使わない —
/// rename は辞書の書き換えだけで file に触らない)。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SegmentKind {
    Header,
    Entities,
    VocabData,
    VocabOffsets,
    VocabIndex,
    HimoregData,
    HimoregOffsets,
    HimoregIndex,
    ContentIndex,
    ContentData,
    LeafData,
    Tomb,
    /// #731: 場所ごとの世代 (1 B / 場所、 `crate::generation`)。 最初に場所を使い回した時に作る (file version 15)。
    Gen,
    /// 場所を使い回した時の前の住人の記録 (header + log 2 MiB + page の目次 + 使い回した場所の page、 `crate::prev_slots`)。 file version 15 の DB だけ、 `gen.seg` と一緒に作る
    /// (前の binary が作った v15 の DB は開く時に作る)。 packed には入れない
    Prev,
    Himo(u32),
    Ver(u32),
}

impl SegmentKind {
    /// 常に存在する固定 segment (header を除く)。 `LeafData` / `Tomb` は条件付き。
    pub const FIXED: [SegmentKind; 10] = [
        SegmentKind::Entities,
        SegmentKind::VocabData,
        SegmentKind::VocabOffsets,
        SegmentKind::VocabIndex,
        SegmentKind::HimoregData,
        SegmentKind::HimoregOffsets,
        SegmentKind::HimoregIndex,
        SegmentKind::ContentIndex,
        SegmentKind::ContentData,
        SegmentKind::LeafData,
    ];

    pub fn rel_path(self) -> PathBuf {
        match self {
            SegmentKind::Header => "header.seg".into(),
            SegmentKind::Entities => "entities.seg".into(),
            SegmentKind::VocabData => "vocab.data.seg".into(),
            SegmentKind::VocabOffsets => "vocab.offsets.seg".into(),
            SegmentKind::VocabIndex => "vocab.index.seg".into(),
            SegmentKind::HimoregData => "himoreg.data.seg".into(),
            SegmentKind::HimoregOffsets => "himoreg.offsets.seg".into(),
            SegmentKind::HimoregIndex => "himoreg.index.seg".into(),
            SegmentKind::ContentIndex => "content.index.seg".into(),
            SegmentKind::ContentData => "content.data.seg".into(),
            SegmentKind::LeafData => "leaf.data.seg".into(),
            SegmentKind::Tomb => "tomb.seg".into(),
            SegmentKind::Gen => "gen.seg".into(),
            SegmentKind::Prev => "prev.seg".into(),
            SegmentKind::Himo(h) => format!("himo/{h:04}.seg").into(),
            SegmentKind::Ver(h) => format!("ver/{h:04}.seg").into(),
        }
    }

    pub fn name(self) -> String {
        match self {
            SegmentKind::Himo(h) => format!("himo[{h}]"),
            SegmentKind::Ver(h) => format!("ver[{h}]"),
            other => format!("{other:?}").to_lowercase(),
        }
    }
}

/// kind → 予約サイズ (= 旧 layout の region size)。 engine の `Layout` が実装する。
pub trait SegmentSizes {
    fn segment_size(&self, kind: SegmentKind) -> usize;

    /// mmap の予約長。 既定は `segment_size` と同じ。 entity 比例の segment は cap を伸ばせる
    /// よう reservation 分 (v10 Phase 3、 `Layout::segment_reserve`) を返す。
    fn segment_reserve(&self, kind: SegmentKind) -> usize {
        self.segment_size(kind)
    }
}

/// create 時の初期 commit。 store の header (16〜64 B) が入れば足り、 あとは
/// `ensure_committed` が書きに応じて伸ばす。
const INITIAL_COMMIT: usize = 4096;

#[cfg(test)]
thread_local! {
    /// 試験用: この thread の次の [`SegmentSet::open_prev`] を失敗させる (review946d [N5])。
    pub(crate) static FAIL_NEXT_OPEN_PREV: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// [`SegmentSet::flush_all_spread`] が並べる thread の数 (呼んだ thread を含む)。
const FLUSH_ALL_WORKERS: usize = 8;

/// [`SegmentSet::flush_all_spread`] が thread を立てる数に数えない segment の大きさ (commit 済みがこれ以下。 16 KiB の page で
/// 2 枚)。 page の大きさを OS に聞かない定数にしてある (Windows の `segment_map` には `runtime_page_size` が無い)。
const FLUSH_ALL_SMALL: usize = 32 * 1024;

/// himo / ver segment の遅延 slot (request23 D2)。
///
/// `map: None` = まだ mmap していない。 存在と長さは `open` が stat で確かめ済みで、
/// mmap を後回しにしているだけ — 「欠けた DB を黙って開く」 ことにはならない。
/// 未 mmap の segment は誰も書けないので、 `len` (open 時の file 長) は manifest を
/// 書き直すときそのまま使える (stat し直す必要がない)。
struct Slot {
    map: Option<Arc<SegmentMap>>,
    reserve: usize,
    len: u64,
}

pub struct SegmentSet {
    dir: PathBuf,
    fixed: HashMap<SegmentKind, Arc<SegmentMap>>,
    himo: RwLock<Vec<Slot>>,
    ver: RwLock<Vec<Slot>>,
    /// 遅延 mmap 時に使う open mode。 `open(readonly=true)` で開いた set は
    /// あとから mmap する segment も readonly。
    readonly: bool,
    /// `set_space_margin` の現在値。 遅延 open した segment にも同じ余裕を効かせる。
    space_margin: AtomicU64,
    tomb: RwLock<Option<Arc<SegmentMap>>>,
    /// #731: 世代の segment (`gen.seg`、 file version 15 の DB だけ)。
    generation: RwLock<Option<Arc<SegmentMap>>>,
    /// 前の住人の記録の segment (`prev.seg`、 file version 15 の DB だけ)。
    prev: RwLock<Option<Arc<SegmentMap>>>,
    /// 直前に書いた manifest の中身。 segment 長は grow でしか動かないので、 同じなら
    /// 書き直さない (`body_msync` は sync 経路から毎回呼ばれる)。 Mutex は 「同時に
    /// 2 本が manifest を書く」 のを止める役も兼ねる。
    last_manifest: Mutex<Option<Vec<(String, u64)>>>,
    /// #847: 最後に manifest を書いた時刻 ([`Self::write_manifest_paced`] が間隔を見る)。
    manifest_written_at: Mutex<Option<std::time::Instant>>,
}

impl SegmentSet {
    fn path_of(dir: &Path, kind: SegmentKind) -> PathBuf {
        dir.join(kind.rel_path())
    }

    /// 新規 DB directory を作る。 `dir` は存在してはいけない (`AlreadyExists`)。
    /// himo / ver の segment はここでは作らない (`ensure_himo` / `ensure_ver`)。
    pub fn create(
        dir: &Path,
        sizes: &dyn SegmentSizes,
        with_leaf: bool,
        cell_version: bool,
    ) -> io::Result<Self> {
        // directory 自体は呼び出し側が作る (`Engine` は `mkdir` の atomic 性で同時 create を
        // 排他し、 その中に lock を置いてから来る)。 ここでは header.seg の有無で二重 create
        // を拒む。
        enchudb_oplog::io_point("segments.mkdir")?;
        std::fs::create_dir_all(dir)?;
        if Self::path_of(dir, SegmentKind::Header).exists() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "database already exists: \"{}\" — refusing to overwrite (created concurrently?)",
                    dir.display()
                ),
            ));
        }
        std::fs::create_dir_all(dir.join("himo"))?;
        std::fs::create_dir_all(dir.join("ver"))?;
        let mut fixed = HashMap::new();
        let mut kinds: Vec<SegmentKind> = vec![SegmentKind::Header];
        kinds.extend(SegmentKind::FIXED.iter().copied().filter(|k| with_leaf || *k != SegmentKind::LeafData));
        for kind in kinds {
            let size = sizes.segment_size(kind);
            if size == 0 {
                continue;
            }
            // header は表 (himo 型 / max_values) が全域に散るので最初から全 commit
            let initial = if kind == SegmentKind::Header { size } else { INITIAL_COMMIT.min(size) };
            let seg = SegmentMap::create(&Self::path_of(dir, kind), sizes.segment_reserve(kind), initial)?;
            fixed.insert(kind, Arc::new(seg));
        }
        let tomb = if cell_version {
            let size = sizes.segment_size(SegmentKind::Tomb);
            Some(Arc::new(SegmentMap::create(
                &Self::path_of(dir, SegmentKind::Tomb),
                sizes.segment_reserve(SegmentKind::Tomb),
                INITIAL_COMMIT.min(size),
            )?))
        } else {
            None
        };
        let set = Self {
            dir: dir.to_path_buf(),
            fixed,
            himo: RwLock::new(Vec::new()),
            ver: RwLock::new(Vec::new()),
            readonly: false,
            space_margin: AtomicU64::new(0),
            tomb: RwLock::new(tomb),
            generation: RwLock::new(None),
            prev: RwLock::new(None),
            last_manifest: Mutex::new(None),
            manifest_written_at: Mutex::new(None),
        };
        // create の最後に manifest を書く。 これで 「manifest が無い = create が完了して
        // いない」 と言い切れる (`Engine::probe` が Incomplete を返す根拠)。
        set.write_manifest()?;
        Ok(set)
    }

    /// 既存 DB directory を開く。 `himo_count` / `cell_version` / `with_leaf` は header
    /// から読んだ値 (`Engine::read_header`)。 header が指す segment が無ければ `InvalidData`。
    pub fn open(
        dir: &Path,
        sizes: &dyn SegmentSizes,
        himo_count: u32,
        with_leaf: bool,
        cell_version: bool,
        readonly: bool,
    ) -> io::Result<Self> {
        let known = verify_manifest(dir)?;
        let open_one = |kind: SegmentKind| -> io::Result<Arc<SegmentMap>> {
            let p = Self::path_of(dir, kind);
            SegmentMap::open(&p, sizes.segment_reserve(kind), readonly)
                .map(Arc::new)
                .map_err(|e| {
                    io::Error::new(
                        e.kind(),
                        format!("segment {} ({}): {}", kind.name(), p.display(), e),
                    )
                })
        };
        let mut fixed = HashMap::new();
        fixed.insert(SegmentKind::Header, open_one(SegmentKind::Header)?);
        for kind in SegmentKind::FIXED {
            if kind == SegmentKind::LeafData && !with_leaf {
                continue;
            }
            if sizes.segment_size(kind) == 0 {
                continue;
            }
            fixed.insert(kind, open_one(kind)?);
        }
        // request23 D2: himo / ver は **mmap せず stat だけ** して slot に積む。
        // 存在確認は open のまま (欠けていれば今までどおりここで落ちる) で、 実際に
        // 触る himo だけ `segment()` が mmap する。 48 himo の DB で open ~1.2ms 減。
        // manifest が既に stat 済みの segment は、 その長さをそのまま使う
        // (`verify_manifest` が 「無い」 「短い」 を弾いた後なので二度見る必要がない)。
        // manifest に載っていない segment だけここで stat する。
        let known_len: HashMap<&str, u64> = known
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .map(|(rel, len)| (rel.as_str(), *len))
            .collect();
        let stat_one = |kind: SegmentKind| -> io::Result<Slot> {
            let reserve = sizes.segment_reserve(kind);
            let rel = kind.rel_path();
            if let Some(len) = known_len.get(rel.to_string_lossy().as_ref()) {
                return Ok(Slot { map: None, reserve, len: *len });
            }
            let p = Self::path_of(dir, kind);
            let len = std::fs::metadata(&p).map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("segment {} ({}): {}", kind.name(), p.display(), e),
                )
            })?.len();
            Ok(Slot { map: None, reserve, len })
        };
        let mut himo = Vec::with_capacity(himo_count as usize);
        let mut ver = Vec::new();
        for hid in 0..himo_count {
            himo.push(stat_one(SegmentKind::Himo(hid))?);
            if cell_version {
                ver.push(stat_one(SegmentKind::Ver(hid))?);
            }
        }
        let tomb = if cell_version { Some(open_one(SegmentKind::Tomb)?) } else { None };
        Ok(Self {
            dir: dir.to_path_buf(),
            fixed,
            himo: RwLock::new(himo),
            ver: RwLock::new(ver),
            readonly,
            space_margin: AtomicU64::new(0),
            tomb: RwLock::new(tomb),
            generation: RwLock::new(None),
            prev: RwLock::new(None),
            last_manifest: Mutex::new(known),
            manifest_written_at: Mutex::new(None),
        })
    }

    /// directory の header.seg を先頭 `len` byte 読む (open 前の検証用、 mmap しない)。
    pub fn read_header(dir: &Path, len: usize) -> io::Result<Vec<u8>> {
        use std::io::Read;
        let p = Self::path_of(dir, SegmentKind::Header);
        enchudb_oplog::io_point("segments.read_header")?;
        let mut f = std::fs::File::open(&p)?;
        let mut buf = vec![0u8; len];
        let actual = f.metadata().map(|m| m.len()).unwrap_or(0);
        f.read_exact(&mut buf).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("header segment {} too small: {} bytes (truncated? need {})", p.display(), actual, len),
            )
        })?;
        Ok(buf)
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn segment(&self, kind: SegmentKind) -> Option<Arc<SegmentMap>> {
        match kind {
            SegmentKind::Himo(h) => self.lazy_slot(&self.himo, kind, h),
            SegmentKind::Ver(h) => self.lazy_slot(&self.ver, kind, h),
            SegmentKind::Tomb => self.tomb.read().unwrap().clone(),
            SegmentKind::Gen => self.generation.read().unwrap().clone(),
            SegmentKind::Prev => self.prev.read().unwrap().clone(),
            other => self.fixed.get(&other).cloned(),
        }
    }

    /// [`segment`](Self::segment) の、 slot を初めて開く I/O のエラーを返す版 (#534)。 `Ok(None)` = その slot が無い。
    /// 書き込みの道はこれで開いてみて、 開けなければ書き込みを断る (panic しない)。
    pub fn try_segment(&self, kind: SegmentKind) -> io::Result<Option<Arc<SegmentMap>>> {
        match kind {
            SegmentKind::Himo(h) => self.try_lazy_slot(&self.himo, kind, h),
            SegmentKind::Ver(h) => self.try_lazy_slot(&self.ver, kind, h),
            other => Ok(self.segment(other)),
        }
    }

    /// slot がまだ mmap されていなければここで開く (初回だけ)。
    ///
    /// **開けなかったら panic する。** `region()` が infallible なので (column を触る
    /// 149 箇所が `Result` を持たない)、 ここで握ると 「0 が返る壊れた DB」 になる。
    /// open 時に存在と長さは確かめているので、 ここに来るのは 「その後に消された」 か
    /// fd 枯渇 (= `SegmentMap::open` の retry でも足りない) のどちらか。
    fn lazy_slot(&self, lock: &RwLock<Vec<Slot>>, kind: SegmentKind, h: u32) -> Option<Arc<SegmentMap>> {
        // 開けない時は slot の lock を離してから panic する (#534: 持ったまま panic すると lock が毒され、 同じ表を読む
        // 別の thread (consumer の書き出し) も panic した)
        self.try_lazy_slot(lock, kind, h).unwrap_or_else(|e| {
            let p = Self::path_of(&self.dir, kind);
            panic!("segment {} ({}) could not be opened on first use: {e}", kind.name(), p.display())
        })
    }

    /// [`lazy_slot`](Self::lazy_slot) の、 開けない時に `Err` を返す版。 失敗した時は slot を空のまま残す (次にまた開いてみる)。
    fn try_lazy_slot(&self, lock: &RwLock<Vec<Slot>>, kind: SegmentKind, h: u32) -> io::Result<Option<Arc<SegmentMap>>> {
        let i = h as usize;
        {
            let v = lock.read().unwrap();
            let Some(slot) = v.get(i) else { return Ok(None) };
            if let Some(m) = &slot.map {
                return Ok(Some(m.clone()));
            }
        }
        let mut v = lock.write().unwrap();
        let Some(slot) = v.get_mut(i) else { return Ok(None) };
        // double-check (read lock を落とした隙に別 thread が開いた可能性)
        if let Some(m) = &slot.map {
            return Ok(Some(m.clone()));
        }
        let p = Self::path_of(&self.dir, kind);
        let m = Arc::new(SegmentMap::open(&p, slot.reserve, self.readonly)?);
        let margin = self.space_margin.load(Ordering::Relaxed);
        if margin > 0 {
            m.set_space_margin(margin);
        }
        slot.map = Some(m.clone());
        Ok(Some(m))
    }

    pub fn has(&self, kind: SegmentKind) -> bool {
        self.segment(kind).is_some()
    }

    /// segment 全体の `Region` (offset 0、 長さ = 予約 = 旧 region size)。
    /// 存在しない segment は呼び側の契約違反 (header と directory の不整合は open が弾く)。
    pub fn region(&self, kind: SegmentKind) -> Region {
        let seg = self
            .segment(kind)
            .unwrap_or_else(|| panic!("segment {} is not open in {}", kind.name(), self.dir.display()));
        let len = seg.reserved();
        unsafe { Region::from_segment(seg, len) }
    }

    /// [`region`](Self::region) の、 slot を初めて開く I/O のエラーを返す版 (#534)。
    pub fn try_region(&self, kind: SegmentKind) -> io::Result<Region> {
        let seg = self
            .try_segment(kind)?
            .ok_or_else(|| io::Error::other(format!("segment {} is not open in {}", kind.name(), self.dir.display())))?;
        let len = seg.reserved();
        Ok(unsafe { Region::from_segment(seg, len) })
    }

    fn create_or_open(&self, kind: SegmentKind, size: usize) -> io::Result<Arc<SegmentMap>> {
        let p = Self::path_of(&self.dir, kind);
        let seg = if p.exists() {
            // crash で file だけ残った (header の count 更新前) 場合の回収
            SegmentMap::open(&p, size, false)?
        } else {
            SegmentMap::create(&p, size, INITIAL_COMMIT.min(size))?
        };
        // 開いた後に作る segment (列・gen.seg など) にも `set_space_margin` の余裕を効かせる (遅延 open の slot と同じ)
        let margin = self.space_margin.load(Ordering::Relaxed);
        if margin > 0 {
            seg.set_space_margin(margin);
        }
        Ok(Arc::new(seg))
    }

    /// `himo/{hid}.seg` を用意する。 hid は連番で来る前提 (= `himos.len()`)。
    pub fn ensure_himo(&self, hid: u32, size: usize) -> io::Result<()> {
        let mut v = self.himo.write().unwrap();
        if (hid as usize) < v.len() {
            return Ok(());
        }
        if hid as usize != v.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("himo segment {hid} requested but only {} exist (ids must be sequential)", v.len()),
            ));
        }
        v.push(Slot { map: Some(self.create_or_open(SegmentKind::Himo(hid), size)?), reserve: size, len: 0 });
        Ok(())
    }

    pub fn ensure_ver(&self, hid: u32, size: usize) -> io::Result<()> {
        let mut v = self.ver.write().unwrap();
        if (hid as usize) < v.len() {
            return Ok(());
        }
        if hid as usize != v.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("ver segment {hid} requested but only {} exist (ids must be sequential)", v.len()),
            ));
        }
        v.push(Slot { map: Some(self.create_or_open(SegmentKind::Ver(hid), size)?), reserve: size, len: 0 });
        Ok(())
    }

    /// #731: `gen.seg` を作る (無ければ) / 開く。 前の残り (v15 に移る途中で落ちた像) があれば開くだけで、 中身を 0 に戻すのは
    /// 呼び手 (`Engine` の v15 に移る手順)。 消して作り直さない (manifest が前の長さを覚えていると、 落ちた後に開けない)。
    pub fn ensure_gen(&self, size: usize) -> io::Result<()> {
        let mut g = self.generation.write().unwrap();
        if g.is_none() {
            *g = Some(self.create_or_open(SegmentKind::Gen, size)?);
        }
        Ok(())
    }

    /// #731: 開いた DB の `gen.seg` を開く (header が世代を持つと言う DB だけ)。
    pub fn open_gen(&self, size: usize) -> io::Result<()> {
        let p = Self::path_of(&self.dir, SegmentKind::Gen);
        let seg = SegmentMap::open(&p, size, self.readonly).map_err(|e| {
            io::Error::new(e.kind(), format!("segment {} ({}): {}", SegmentKind::Gen.name(), p.display(), e))
        })?;
        *self.generation.write().unwrap() = Some(Arc::new(seg));
        Ok(())
    }

    /// `prev.seg` を作る (無ければ) / 開く (v15 に移る時)。 前の残りがあれば開くだけで、 中身を 0 に戻すのは呼び手
    /// (`crate::prev_slots::PrevSlots::prepare`)。
    pub fn ensure_prev(&self, size: usize) -> io::Result<()> {
        let mut g = self.prev.write().unwrap();
        if g.is_none() {
            *g = Some(self.create_or_open(SegmentKind::Prev, size)?);
        }
        Ok(())
    }

    /// `prev.seg` を作る (file が無い時だけ、 作ったら Ok(true))。 有る file は開かずに Ok(false): review946d [N5] 開く時に開けなかった
    /// `prev.seg` (一時的な失敗) を後で作る道 (`Engine::ensure_prev_seg`) が開いて 0 に戻すと、 書き出していない記録を黙って捨てた。
    pub fn create_prev(&self, size: usize) -> io::Result<bool> {
        let p = Self::path_of(&self.dir, SegmentKind::Prev);
        let mut g = self.prev.write().unwrap();
        if g.is_some() || p.exists() {
            return Ok(false);
        }
        *g = Some(Arc::new(SegmentMap::create(&p, size, INITIAL_COMMIT.min(size))?));
        Ok(true)
    }

    /// 開いた v15 の DB の `prev.seg` を開く。 無ければ、 `create` (書ける open) なら作る (前の binary が作った v15 の DB = 記録なし)、
    /// でなければ開かない (Ok(false))。 開けた / 作れたら Ok(true)。
    pub fn open_prev(&self, size: usize, create: bool) -> io::Result<bool> {
        #[cfg(test)]
        if FAIL_NEXT_OPEN_PREV.with(|f| f.replace(false)) {
            return Err(io::Error::other("test: open_prev fails once"));
        }
        let p = Self::path_of(&self.dir, SegmentKind::Prev);
        let seg = if p.exists() {
            SegmentMap::open(&p, size, self.readonly)
        } else if !create || self.readonly {
            return Ok(false);
        } else {
            SegmentMap::create(&p, size, INITIAL_COMMIT.min(size))
        }
        .map_err(|e| io::Error::new(e.kind(), format!("segment {} ({}): {}", SegmentKind::Prev.name(), p.display(), e)))?;
        *self.prev.write().unwrap() = Some(Arc::new(seg));
        Ok(true)
    }

    pub fn ensure_tomb(&self, size: usize) -> io::Result<()> {
        let mut t = self.tomb.write().unwrap();
        if t.is_some() {
            return Ok(());
        }
        *t = Some(self.create_or_open(SegmentKind::Tomb, size)?);
        Ok(())
    }

    /// header segment の先頭 `len` byte を `&mut [u8]` で。 旧 `Backing::header_mut` と
    /// 同じ前提 (書くのは himo_def_lock 下 / open 時のみ)。
    #[allow(clippy::mut_from_ref)]
    pub fn header_slice_mut(&self, len: usize) -> &mut [u8] {
        let seg = &self.fixed[&SegmentKind::Header];
        unsafe { std::slice::from_raw_parts_mut(seg.base(), len.min(seg.committed())) }
    }

    /// **今 mmap されている** 全 segment を (kind, map) で列挙する。 flush / refresh /
    /// stats 用。 未 mmap の himo / ver は誰も書いていないので、 flush 対象でも
    /// refresh 対象でもない (manifest だけは全 slot を見る → `write_manifest`)。
    pub fn all(&self) -> Vec<(SegmentKind, Arc<SegmentMap>)> {
        let mut out: Vec<(SegmentKind, Arc<SegmentMap>)> =
            self.fixed.iter().map(|(k, s)| (*k, s.clone())).collect();
        for (i, s) in self.himo.read().unwrap().iter().enumerate() {
            if let Some(m) = &s.map {
                out.push((SegmentKind::Himo(i as u32), m.clone()));
            }
        }
        for (i, s) in self.ver.read().unwrap().iter().enumerate() {
            if let Some(m) = &s.map {
                out.push((SegmentKind::Ver(i as u32), m.clone()));
            }
        }
        if let Some(t) = self.tomb.read().unwrap().as_ref() {
            out.push((SegmentKind::Tomb, t.clone()));
        }
        if let Some(g) = self.generation.read().unwrap().as_ref() {
            out.push((SegmentKind::Gen, g.clone()));
        }
        if let Some(p) = self.prev.read().unwrap().as_ref() {
            out.push((SegmentKind::Prev, p.clone()));
        }
        out
    }

    /// commit 済み全域を msync (旧 `Backing::flush_to_disk`)。
    pub fn flush_all(&self) -> io::Result<()> {
        for (_, s) in self.all() {
            s.flush_all()?;
        }
        Ok(())
    }

    /// dirty range だけ msync (旧 growable の `body_msync`)。 `mark_dirty` を通さない
    /// store (EntitySet / header) は全域。
    pub fn flush_dirty_all(&self) -> io::Result<()> {
        for (k, s) in self.all() {
            match k {
                SegmentKind::Header | SegmentKind::Entities => s.flush_all()?,
                _ => s.flush_dirty()?,
            }
        }
        Ok(())
    }

    /// `pick` が選んだ segment だけを msync する (`all` = commit 済み全域、 でなければ書いた範囲だけ)。 書き出しの順を
    /// 段に分ける時に使う (#419: 中身 → 中身を指す列)。 `mark_dirty` を通さない store (EntitySet / header) は常に全域。
    pub fn flush_where(&self, all: bool, pick: impl Fn(SegmentKind) -> bool) -> io::Result<()> {
        for (k, s) in self.all() {
            if pick(k) {
                Self::flush_segment(k, &s, all)?;
            }
        }
        Ok(())
    }

    /// `pick` が選んだ segment の commit 済み全域を msync する。 [`Self::flush_where`] の `all` = true と同じ物を書き出すが、
    /// [`FLUSH_ALL_WORKERS`] 本までの thread に分ける (#841)。
    ///
    /// 全域の msync は、 汚れた page が無くても segment 1 つごとに時間がかかる (Mac の実測: 20 万行の列 / 版数の列 1 本
    /// 70〜180 µs、 1 page の segment は 1〜2 µs)。 きれいに閉じなかった後の最初の書き出し (#813) は全部の segment を全域で
    /// 書き出すので、 列の数だけこれが並ぶ。 file ごとの msync は互いに待たないので、 thread が 1 つずつ取って書く。 thread の
    /// 数は [`FLUSH_ALL_SMALL`] より大きい segment の数まで (小さい segment しか無ければ、 呼んだ thread だけで書く)。 どれかが失敗したら
    /// Err (残りの書き出しも試みる。 呼び手は 「書き出せなかった」 として扱う)。
    pub fn flush_all_spread(&self, pick: impl Fn(SegmentKind) -> bool) -> io::Result<()> {
        let segs: Vec<(SegmentKind, Arc<SegmentMap>)> = self.all().into_iter().filter(|(k, _)| pick(*k)).collect();
        let workers = segs.iter().filter(|(_, s)| s.committed() > FLUSH_ALL_SMALL).count().clamp(1, FLUSH_ALL_WORKERS);
        Self::flush_by_workers(&segs, true, workers)
    }

    /// `pick` が選んだ segment のうち書くもののある物 (`all` = 全部) を、 [`FLUSH_ALL_WORKERS`] 本までの thread に分けて msync する
    /// (#978: 削除の門を閉じている間の、 中身を指さない列の書き出し。 閉じている間を列 1 本ずつの msync の和でなく、 長い物に寄せる。
    /// [`Self::flush_parallel`] は segment ごとに thread を立てるので、 列の多い表では書き出しのたびに列の数だけ立てる)。 書くものの
    /// 有無は [`Self::flush_parallel`] と同じ (`SegmentMap::flush_pending`)。 印を通さない store (header / entity) は選ばないこと。
    ///
    /// thread を立てるのは、 大きい segment (書く範囲、 `all` なら commit 済みが [`FLUSH_ALL_SMALL`] を越える、 または別の flush が
    /// 書き出している最中 = その msync を待つ) が 2 つ以上ある時だけ、 その数まで (読み直し [5]: 前は書き出しのたびに、 1 page の
    /// msync でも書くもののある segment の数だけ立てた)。
    pub fn flush_spread(&self, all: bool, pick: impl Fn(SegmentKind) -> bool) -> io::Result<()> {
        let segs: Vec<(SegmentKind, Arc<SegmentMap>)> =
            self.all().into_iter().filter(|(k, s)| pick(*k) && (all || s.flush_pending())).collect();
        let big = |s: &SegmentMap| {
            if all {
                s.committed() > FLUSH_ALL_SMALL
            } else {
                s.dirty_bytes() > FLUSH_ALL_SMALL || !s.has_dirty()
            }
        };
        let workers = segs.iter().filter(|(_, s)| big(s)).count().clamp(1, FLUSH_ALL_WORKERS);
        Self::flush_by_workers(&segs, all, workers)
    }

    /// `segs` を `workers` 本の thread (呼んだ thread を含む) が 1 つずつ取って msync する。 どれかが失敗したら Err (残りも試みる)。
    /// thread を立てられなければ、 立てられた分と呼んだ thread で書く (読み直し [5]: `Scope::spawn` は立てられないと panic する)。
    fn flush_by_workers(segs: &[(SegmentKind, Arc<SegmentMap>)], all: bool, workers: usize) -> io::Result<()> {
        let next = std::sync::atomic::AtomicUsize::new(0);
        let work = || -> io::Result<()> {
            let mut res = Ok(());
            while let Some((k, s)) = segs.get(next.fetch_add(1, Ordering::Relaxed)) {
                res = res.and(Self::flush_segment(*k, s, all));
            }
            res
        };
        if workers == 1 {
            return work();
        }
        std::thread::scope(|scope| {
            let others: Vec<_> =
                (1..workers).filter_map(|_| std::thread::Builder::new().spawn_scoped(scope, work).ok()).collect();
            let mut res = work();
            for h in others {
                let r = h.join().unwrap_or_else(|_| Err(io::Error::other("segment の書き出しの thread が panic した")));
                res = res.and(r);
            }
            res
        })
    }

    /// `pick` が選んだ segment を並べて msync する (#656: 書き出しの門を閉じている間を短くする。 遅いディスクでは msync 1 回の
    /// 待ちが ms 単位で、 1 本ずつ書くと閉じている間が segment の数だけ伸びる)。 書くものの無い segment は飛ばし、 2 つ
    /// 以上の時だけ thread を立てる。 別の書き出しが msync している最中の segment は飛ばさない (`SegmentMap::flush_pending`:
    /// 印は無いが、 その msync が終わるまで 「書き出した」 と言えない。 `flush_dirty` が終わるのを待つ)。 印を通さない store (header / entity) は選ばないこと (印が無いので飛ばす)。
    pub fn flush_parallel(&self, all: bool, pick: impl Fn(SegmentKind) -> bool) -> io::Result<()> {
        let busy: Vec<(SegmentKind, Arc<SegmentMap>)> =
            self.all().into_iter().filter(|(k, s)| pick(*k) && (all || s.flush_pending())).collect();
        Self::flush_segments(&busy, all)
    }

    /// `segs` を並べて msync する (`flush_parallel` の本体)。 1 つなら呼んだ thread で書く。 thread を立てられなかった segment は呼んだ
    /// thread で書く (#978 の読み直し 2 [H]: `Scope::spawn` は立てられないと panic し、 書き出しを呼んだ thread (consumer / `oplog_sync` の
    /// 呼び手) を落とす。 前からあった形で、 書き出しの門 / 削除の門を閉じている間の段 2 と中身の書き直しが通る)。
    pub fn flush_segments(segs: &[(SegmentKind, Arc<SegmentMap>)], all: bool) -> io::Result<()> {
        match segs {
            [] => Ok(()),
            [(k, s)] => Self::flush_segment(*k, s, all),
            [(k, s), rest @ ..] => std::thread::scope(|scope| {
                let mut res = Ok(());
                let mut others = Vec::with_capacity(rest.len());
                for (k, s) in rest {
                    match std::thread::Builder::new().spawn_scoped(scope, move || Self::flush_segment(*k, s, all)) {
                        Ok(h) => others.push(h),
                        Err(_) => res = res.and(Self::flush_segment(*k, s, all)),
                    }
                }
                res = res.and(Self::flush_segment(*k, s, all));
                for h in others {
                    let r = h.join().unwrap_or_else(|_| Err(io::Error::other("segment の書き出しの thread が panic した")));
                    res = res.and(r);
                }
                res
            }),
        }
    }

    /// segment を 1 つ msync する (`flush_where` の 1 つ分。 #656: 中身を指す列を 1 本ずつ書き出す)。
    pub fn flush_segment(kind: SegmentKind, s: &SegmentMap, all: bool) -> io::Result<()> {
        match kind {
            SegmentKind::Header | SegmentKind::Entities => s.flush_all(),
            _ if all => s.flush_all(),
            _ => s.flush_dirty(),
        }
    }

    pub fn flush_kind(&self, kind: SegmentKind, off: usize, len: usize) -> io::Result<()> {
        match self.segment(kind) {
            Some(s) => s.flush_aligned(off, len),
            None => Ok(()),
        }
    }

    /// 別 process の writer が伸ばした分を全 segment で追従する (readonly reader 用)。
    pub fn refresh_all(&self) -> io::Result<()> {
        for (_, s) in self.all() {
            s.refresh()?;
        }
        Ok(())
    }

    // ── #167 観測 ──

    pub fn disk_free_bytes(&self) -> Option<u64> {
        self.fixed.get(&SegmentKind::Header).and_then(|s| s.free_bytes().ok())
    }

    pub fn space_denials(&self) -> u64 {
        self.all().iter().map(|(_, s)| s.space_denials()).sum()
    }

    pub fn set_space_margin(&self, bytes: u64) {
        self.space_margin.store(bytes, Ordering::Relaxed);
        for (_, s) in self.all() {
            s.set_space_margin(bytes);
        }
    }

    /// 各 segment の (kind, file 長, 予約) — apparent / 物理の観測用。
    pub fn stats(&self) -> Vec<(SegmentKind, u64, usize)> {
        self.all()
            .into_iter()
            .map(|(k, s)| (k, s.file_len().unwrap_or(0), s.reserved()))
            .collect()
    }

    /// #1075: manifest から `kind` の長さを外して書き、 directory を fsync する (その segment を短い file に置き換える前: manifest は
    /// 長さの下限なので、 置き換えた後に前の長さが残っていると 「途中で切れた写し」 と見て DB を開かない)。 manifest を読めて
    /// いない (無い / 壊れている = 開く時に確かめない) か、 `kind` が載っていなければ何もしない。
    #[cfg(not(target_arch = "wasm32"))]
    pub fn forget_manifest_len(&self, kind: SegmentKind) -> io::Result<()> {
        let mut last = self.last_manifest.lock().unwrap_or_else(|p| p.into_inner());
        let Some(entries) = last.as_mut() else { return Ok(()) };
        let rel = kind.rel_path().to_string_lossy().into_owned();
        if !entries.iter().any(|(r, _)| *r == rel) {
            return Ok(());
        }
        let kept: Vec<(String, u64)> = entries.iter().filter(|(r, _)| *r != rel).cloned().collect();
        write_manifest_entries(&self.dir, &kept)?;
        *entries = kept;
        crate::db_files::sync_dir_plain(&self.dir, "segments.manifest_dir_sync")
    }

    /// `prev.seg` の path。
    pub fn prev_path(&self) -> PathBuf {
        Self::path_of(&self.dir, SegmentKind::Prev)
    }

    /// 現在の segment 長を manifest sidecar (`segments`) に焼く。
    ///
    /// flush の最後に呼ぶ。 「この時点で各 segment はこの長さだった」 という記録で、
    /// 次の open が **短くなっていないか** を stat だけで確かめられる。 segment file は
    /// 伸びるだけ (`set_len` は grow と page 揃えにしか使わない) なので、 記録は下限として
    /// 常に有効。
    pub fn write_manifest(&self) -> io::Result<()> {
        let mut lens: Vec<(String, u64)> = Vec::new();
        let mut push = |k: SegmentKind, sgm: Option<&Arc<SegmentMap>>, known: u64| -> io::Result<()> {
            let rel = k.rel_path().to_string_lossy().to_string();
            // 未 mmap の segment は誰も書けない = open 時の長さのまま (syscall 不要)
            let len = match sgm {
                Some(s) => s.file_len().map_err(|e| {
                    io::Error::new(e.kind(), format!("segments manifest: stat {rel}: {e}"))
                })?,
                None => known,
            };
            lens.push((rel, len));
            Ok(())
        };
        for (k, s) in self.fixed.iter() {
            push(*k, Some(s), 0)?;
        }
        for (i, s) in self.himo.read().unwrap().iter().enumerate() {
            push(SegmentKind::Himo(i as u32), s.map.as_ref(), s.len)?;
        }
        for (i, s) in self.ver.read().unwrap().iter().enumerate() {
            push(SegmentKind::Ver(i as u32), s.map.as_ref(), s.len)?;
        }
        if let Some(t) = self.tomb.read().unwrap().as_ref() {
            push(SegmentKind::Tomb, Some(t), 0)?;
        }
        if let Some(g) = self.generation.read().unwrap().as_ref() {
            push(SegmentKind::Gen, Some(g), 0)?;
        }
        if let Some(p) = self.prev.read().unwrap().as_ref() {
            push(SegmentKind::Prev, Some(p), 0)?;
        }
        lens.sort();
        // 書く必要があるか (= 前回から伸びたか) を lock 内で判定する。 sync 経路は
        // `body_msync` を毎回通るが、 segment が伸びるのは稀。
        let mut last = self.last_manifest.lock().unwrap();
        if last.as_deref() == Some(lens.as_slice()) {
            return Ok(());
        }
        write_manifest_entries(&self.dir, &lens).map_err(|e| {
            io::Error::new(e.kind(), format!("segments manifest: {}: {e}", self.dir.display()))
        })?;
        *last = Some(lens);
        *self.manifest_written_at.lock().unwrap_or_else(|p| p.into_inner()) = Some(std::time::Instant::now());
        Ok(())
    }

    /// #847: [`Self::write_manifest`] の、 続けて書く時に間隔 ([`MANIFEST_PACE`]) を空ける版。 開いたままの DB の書き出し
    /// (consumer の周期 / `oplog_sync` / WAL の空け作り) が呼ぶ。
    ///
    /// manifest は segment の長さの下限 (segment は伸びるだけ) で、 fsync もしない手がかりなので、 少し古くてよい。 伸びている
    /// 最中の DB (作ったばかり / 行を足し続けている) は書き出しのたびにどれかの segment が伸びていて、 そのたびに作り直して
    /// いた (segment ごとの stat + tmp + rename。 file system が混むと 1 回で秒単位に止まり、 WAL の空きを待つ書き手が待ちの
    /// 上限に当たった)。 間隔の中の伸びは次に書く時にまとめて入る。 きれいに閉じる時・`flush` は `write_manifest` で必ず書く。
    pub fn write_manifest_paced(&self) -> io::Result<()> {
        if self.manifest_written_at.lock().unwrap_or_else(|p| p.into_inner()).is_some_and(|t| t.elapsed() < MANIFEST_PACE) {
            return Ok(());
        }
        self.write_manifest()
    }
}

/// header が指す segment file が全部あるか (mmap せずに存在だけ確認する)。
///
/// 「create が途中で落ちた directory」 と 「segment を消された DB」 を open 前に見分けるため。
/// [`SegmentSet::open`] と同じ集合を、 同じ引数から数える。
pub fn missing_segments(
    dir: &Path,
    sizes: &dyn SegmentSizes,
    himo_count: u32,
    with_leaf: bool,
    cell_version: bool,
) -> Vec<String> {
    let mut want = vec![SegmentKind::Header];
    for kind in SegmentKind::FIXED {
        if kind == SegmentKind::LeafData && !with_leaf {
            continue;
        }
        if sizes.segment_size(kind) == 0 {
            continue;
        }
        want.push(kind);
    }
    for hid in 0..himo_count {
        want.push(SegmentKind::Himo(hid));
        if cell_version {
            want.push(SegmentKind::Ver(hid));
        }
    }
    if cell_version {
        want.push(SegmentKind::Tomb);
    }
    want
        .into_iter()
        .filter(|k| !dir.join(k.rel_path()).is_file())
        .map(|k| k.rel_path().to_string_lossy().to_string())
        .collect()
}

static VERIFY_COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static VERIFY_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

struct VerifyTimer(std::time::Instant);
impl Drop for VerifyTimer {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering;
        VERIFY_COUNT.fetch_add(1, Ordering::Relaxed);
        VERIFY_NANOS.fetch_add(self.0.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
}

/// これまでの `verify_manifest` (全 segment の stat) の (回数, 合計 ns)。 診断用。
pub fn verify_stats() -> (u64, u64) {
    use std::sync::atomic::Ordering;
    (VERIFY_COUNT.load(Ordering::Relaxed), VERIFY_NANOS.load(Ordering::Relaxed))
}

/// 診断 counter を 0 に戻す。
#[doc(hidden)]
pub fn reset_verify_stats() {
    use std::sync::atomic::Ordering;
    VERIFY_COUNT.store(0, Ordering::Relaxed);
    VERIFY_NANOS.store(0, Ordering::Relaxed);
}

/// manifest の 1 行目。 将来 format を変えたら上げる。
const MANIFEST_V1: &str = "enchudb-segments v1";
/// 末尾標識 (`end <行数>`)。 途中で切れた manifest を 「無い」 扱いにするため。
const MANIFEST_END: &str = "end";

fn manifest_path(dir: &Path) -> PathBuf {
    dir.join(crate::db_files::SEGMENTS)
}

/// #847: 開いたままの DB の書き出しが manifest を作り直す間隔 ([`SegmentSet::write_manifest_paced`])。
const MANIFEST_PACE: std::time::Duration = std::time::Duration::from_secs(1);

/// test 用: manifest を `lens` で書く (前の binary が書いた manifest の像を作る)。
#[cfg(test)]
pub(crate) fn write_manifest_entries_for_test(dir: &Path, lens: &[(String, u64)]) -> io::Result<()> {
    write_manifest_entries(dir, lens)
}

fn write_manifest_entries(dir: &Path, lens: &[(String, u64)]) -> io::Result<()> {
    let mut out = String::from(MANIFEST_V1);
    out.push('\n');
    let mut sorted: Vec<&(String, u64)> = lens.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    for (rel, len) in &sorted {
        out.push_str(rel);
        out.push(' ');
        out.push_str(&len.to_string());
        out.push('\n');
    }
    // 末尾標識。 これが無い manifest は 「書きかけ」 とみなして検証を飛ばす
    // (fsync しないので、 crash で中途半端な内容が残る可能性がある)。
    out.push_str(&format!("{MANIFEST_END} {}\n", sorted.len()));
    // tmp は書き手ごとに固有名 (別 process の writer が同じ dir を触っても奪い合わない)。
    let path = manifest_path(dir);
    let tmp = dir.join(format!(
        "{}.{}.{:?}.tmp",
        crate::db_files::SEGMENTS,
        std::process::id(),
        std::thread::current().id()
    ));
    let r = (|| -> io::Result<()> {
        use std::io::Write;
        {
            enchudb_oplog::io_point("segments.manifest_write")?;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(out.as_bytes())?;
            // **fsync しない**。 manifest は durability の記録ではなく 「前回 flush 時点の
            // 長さ」 のヒントで、 失われても検証を飛ばすだけ (segment は伸びるだけなので、
            // 古い manifest も下限として有効)。 APFS の fsync は 1 回 ~8 ms あり、 flush /
            // drop / snapshot の全部に乗ると 2 倍以上遅くなる。 journaling FS では
            // rename が durable なら先行する ftruncate も durable なので、 順序も保たれる。
        }
        if let Ok(md) = std::fs::metadata(&path) {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(
                    &tmp,
                    std::fs::Permissions::from_mode(md.permissions().mode() & 0o777),
                );
            }
            #[cfg(not(unix))]
            let _ = md;
        }
        enchudb_oplog::io_point("segments.manifest_rename")?;
        std::fs::rename(&tmp, &path)
    })();
    if r.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    r
}

/// directory を歩いて manifest を作り直す (migrate / unpack のように SegmentSet を
/// 経由せずに segment を書いた後で使う)。
pub fn write_manifest_from_dir(dir: &Path) -> io::Result<()> {
    let mut lens = Vec::new();
    collect_segments(dir, "", &mut lens)?;
    write_manifest_entries(dir, &lens)
}

fn collect_segments(dir: &Path, prefix: &str, out: &mut Vec<(String, u64)>) -> io::Result<()> {
    for e in std::fs::read_dir(dir)? {
        let e = e?;
        let name = e.file_name().to_string_lossy().to_string();
        let rel = if prefix.is_empty() { name.clone() } else { format!("{prefix}/{name}") };
        let md = e.metadata()?;
        if md.is_dir() {
            collect_segments(&e.path(), &rel, out)?;
        } else if name.ends_with(".seg") {
            out.push((rel, md.len()));
        }
    }
    Ok(())
}

/// manifest があれば、 記録より短い / 消えた segment が無いか確かめる。
///
/// v10 は 「まだ書いていない segment」 も 0 byte なので、 **file 長だけでは切り詰めと
/// 区別が付かない**。 manifest はその区別を付けるためだけにある (`stat` を十数回するだけで、
/// `.crc` (`seal_integrity`) のような全域走査は要らない)。 manifest が無い DB
/// (v10 以前に作られたもの / 手で組んだもの) は検証を飛ばす。
fn parse_manifest(text: &str) -> Option<Vec<(String, u64)>> {
    let mut lines = text.lines();
    if lines.next() != Some(MANIFEST_V1) {
        return None;
    }
    let mut out = Vec::new();
    for line in lines {
        if let Some(rest) = line.strip_prefix(MANIFEST_END) {
            // `end <行数>` が一致して初めて完全な manifest とみなす。
            return match rest.trim().parse::<usize>() {
                Ok(n) if n == out.len() => Some(out),
                _ => None,
            };
        }
        let (rel, len) = line.rsplit_once(' ')?;
        out.push((rel.to_string(), len.parse().ok()?));
    }
    None // end 行が無い = 書きかけ
}

/// manifest があれば、 記録より短い / 消えた segment が無いか確かめる (記録の意味は [`parse_manifest`] の doc)。 manifest が無い /
/// 壊れている時は Ok(None)。
///
/// review [7] (#1075): 書き手が `prev.seg` を上げる途中 (manifest から `prev.seg` の長さを外して書き出し → 短い写しを rename で
/// 置き換える) に別の process の open がこれを読むと、 外す前の manifest と置き換えた後の file を見て 「切れた」 と読み、 開けない。
/// 書き手は manifest を置き換えより先に書き出す (rename で入れ替える) ので、 置き換えた file が見えた時には外した manifest も
/// 見える。 切れた / 無いと読んだ時は manifest を 1 度だけ読み直して確かめ直す (本当に切れた segment は読み直しても同じ)。
pub fn verify_manifest(dir: &Path) -> io::Result<Option<Vec<(String, u64)>>> {
    let _t = VerifyTimer(std::time::Instant::now());
    match verify_manifest_once(dir, true) {
        Err(e) if e.kind() == io::ErrorKind::InvalidData => verify_manifest_once(dir, false),
        r => r,
    }
}

#[cfg(test)]
thread_local! {
    /// 試験用: この thread の次の [`verify_manifest`] が manifest を読んだ直後 (segment の長さを見る前) に呼ぶ (review [7])。
    pub(crate) static AFTER_MANIFEST_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

fn verify_manifest_once(dir: &Path, first: bool) -> io::Result<Option<Vec<(String, u64)>>> {
    enchudb_oplog::io_point("segments.manifest_read")?;
    let bytes = match std::fs::read(manifest_path(dir)) {
        Ok(t) => t,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    // fsync しない file: 電源断の後は中身が前の block の残りでありうる。 UTF-8 でない manifest も壊れた manifest と同じ (無い扱い)。
    // 前は `read_to_string` の Err をそのまま返し、 DB を開けなかった
    let Ok(text) = String::from_utf8(bytes) else { return Ok(None) };
    #[cfg(test)]
    if first && let Some(f) = AFTER_MANIFEST_READ.with(|h| h.borrow_mut().take()) {
        f();
    }
    let _ = first;
    // 壊れている / 途中で切れているなら 「無い」 と同じ扱い (検証を飛ばす)。 誤検知で
    // 健全な DB を開けなくする方が害が大きい。
    let Some(entries) = parse_manifest(&text) else { return Ok(None) };
    for (rel, want) in &entries {
        let want = *want;
        let path = dir.join(rel);
        match std::fs::metadata(&path) {
            Ok(md) if md.len() >= want => {}
            Ok(md) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "segment {rel} is truncated: {} bytes, was {want} at last flush \
                         (partial copy or interrupted transfer?)",
                        md.len()
                    ),
                ));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("segment {rel} is missing (was {want} bytes at last flush)"),
                ));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(Some(entries))
}

#[cfg(test)]
mod manifest_tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("enchu_segments_{}_{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// review [7]: 別の process の書き手が `prev.seg` を上げる (manifest から長さを外して書き出し → 短い写しに置き換え) 間に読むと、
    /// 外す前の manifest と置き換えた後の file を見る。 読み直して開ける。 本当に切れた segment は読み直しても切れたと言う。
    #[test]
    fn a_manifest_read_racing_a_prev_seg_upgrade_is_read_again() {
        let dir = scratch("upgrade_race");
        let entries = vec![("entities.seg".to_string(), 8192u64), ("prev.seg".to_string(), 1 << 20)];
        std::fs::write(dir.join("entities.seg"), vec![0u8; 8192]).unwrap();
        std::fs::write(dir.join("prev.seg"), vec![0u8; 1 << 20]).unwrap();
        write_manifest_entries(&dir, &entries).unwrap();
        assert!(verify_manifest(&dir).unwrap().is_some());
        // 読んだ直後に書き手が上げる: manifest から外して書き出し、 短い写しに置き換える
        let d = dir.clone();
        AFTER_MANIFEST_READ.with(|h| {
            *h.borrow_mut() = Some(Box::new(move || {
                write_manifest_entries(&d, &[("entities.seg".to_string(), 8192)]).unwrap();
                std::fs::write(d.join("prev.seg.up"), vec![0u8; 4096]).unwrap();
                std::fs::rename(d.join("prev.seg.up"), d.join("prev.seg")).unwrap();
            }))
        });
        let got = verify_manifest(&dir);
        assert!(got.is_ok(), "上げる途中の manifest と file を見て開けない: {got:?}");
        assert_eq!(got.unwrap().unwrap(), vec![("entities.seg".to_string(), 8192)]);
        // 本当に切れた segment (manifest は変わらない) は読み直しても切れたと言う
        std::fs::write(dir.join("entities.seg"), vec![0u8; 4096]).unwrap();
        let err = verify_manifest(&dir).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("truncated"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// fsync しない manifest が電源断で前の block の残り (UTF-8 でない byte) になった像: 壊れた manifest と同じく検証を飛ばして開く
    /// (前は `read_to_string` の Err を返して開けなかった)。
    #[test]
    fn a_manifest_that_is_not_utf8_is_skipped() {
        let dir = scratch("not_utf8");
        std::fs::write(manifest_path(&dir), [0xFFu8, 0xFE, 0x00, 0x80, 0x41]).unwrap();
        assert_eq!(verify_manifest(&dir).unwrap(), None);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
