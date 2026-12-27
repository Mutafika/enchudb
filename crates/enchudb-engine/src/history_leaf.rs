//! 列の履歴の Leaf の本文: `hist/NNNN.leaf/{鍵 (16 進 16 桁)}` に、 違う本文 1 つにつき 1 file。 Leaf の列の cell は使い回す場所を
//! 指すので履歴に置けず、 履歴の entry はこの鍵を持つ。 file は entry より先に disk に届き、 列の履歴を外すまで消さない。
//!
//! 鍵は本文の 64 bit の FNV-1a。 同じ鍵に別の本文が居れば 1 つずつ後ろへずらす ([`MAX_PROBES`] まで)。 よって 「鍵 − 本文の hash」 は
//! 小さい数で、 そうでない file は中身が壊れている (#1124: 前は読んだ bytes をそのまま返した)。
use super::{Engine, FaultKind, RemoteApply, ValueType};
use crate::change_log::fnv1a64;
use std::{io, path::PathBuf};

/// 鍵をずらす上限 (同じ hash の違う本文の数)。
const MAX_PROBES: u64 = 1 << 16;

fn first_key(bytes: &[u8]) -> u64 {
    skip_absent(fnv1a64(bytes))
}

fn next_key(key: u64) -> u64 {
    skip_absent(key + 1)
}

/// `u64::MAX` は 「値なし」 の印なので鍵にしない。
fn skip_absent(key: u64) -> u64 {
    if key == u64::MAX { 0 } else { key }
}

/// 鍵 `key` の file の中身が `bytes` でありうるか (壊れていないか)。
fn belongs(key: u64, bytes: &[u8]) -> bool {
    key.wrapping_sub(fnv1a64(bytes)) <= MAX_PROBES
}

fn too_many_probes() -> io::Error {
    io::Error::other("Leaf history: too many different payloads share one hash")
}

/// 本文を履歴から引いた結果 ([`Engine::history_leaf_lookup`])。
#[derive(Debug, Default, PartialEq, Eq)]
pub struct LeafLookup {
    /// 本文の鍵 (`None` = この本文の file は無い)
    pub key: Option<u64>,
    /// 引く途中で当たった、 履歴が指しているのに本文の file が無い / 壊れた鍵。 引いた本文はこのどれかだったかもしれない
    pub damaged: Vec<u64>,
}

impl Engine {
    fn archived_leaf_dir(&self, hid: u16) -> PathBuf {
        PathBuf::from(self.db_path())
            .join("hist")
            .join(format!("{hid:04}.leaf"))
    }

    fn archived_leaf_path(&self, hid: u16, key: u64) -> PathBuf {
        self.archived_leaf_dir(hid).join(format!("{key:016x}"))
    }

    /// Leaf の列の履歴の値 (鍵) を本文に戻す。 file が無ければ `NotFound`、 中身が鍵と合わなければ `InvalidData`。
    pub fn history_leaf_bytes(&self, hid: u16, key: u64) -> io::Result<Vec<u8>> {
        let path = self.archived_leaf_path(hid, key);
        let bytes = std::fs::read(&path)
            .map_err(|e| io::Error::new(e.kind(), format!("Leaf history payload {}: {e}", path.display())))?;
        if !belongs(key, &bytes) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Leaf history payload {} is damaged (its contents do not match its name)", path.display()),
            ));
        }
        Ok(bytes)
    }

    /// 本文 `bytes` の鍵を引く (`pull_at` に渡す。 鍵は足さない)。 履歴が指しているのに読めない本文に当たれば `damaged` に並べる
    /// (#1124: 前は file が無いのを 「この本文はどの時点にも無い」 と答えた)。 file の欠けは、 開いてから最初に居ない本文を引いた時に
    /// 1 回だけ調べる (履歴の entry を 1 回なめて `hist/NNNN.leaf/` の一覧と比べる)。
    pub fn history_leaf_lookup(&self, hid: u16, bytes: &[u8]) -> io::Result<LeafLookup> {
        let mut found = LeafLookup::default();
        let mut key = first_key(bytes);
        for _ in 0..=MAX_PROBES {
            match std::fs::read(self.archived_leaf_path(hid, key)) {
                Ok(b) if b == bytes => {
                    found.key = Some(key);
                    return Ok(found);
                }
                Ok(b) if belongs(key, &b) => {}
                Ok(_) => found.damaged.push(key),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    if !self.leaf_payload_lost(hid, key)? {
                        return Ok(found);
                    }
                    found.damaged.push(key);
                }
                Err(e) => return Err(e),
            }
            key = next_key(key);
        }
        Err(too_many_probes())
    }

    /// 履歴が鍵 `key` を指しているのに、 本文の file が無いか。
    fn leaf_payload_lost(&self, hid: u16, key: u64) -> io::Result<bool> {
        let Some(h) = self.hist.pin(hid as usize) else { return Ok(false) };
        let lost = h.lost_payloads(|| {
            let mut have = Vec::new();
            match std::fs::read_dir(self.archived_leaf_dir(hid)) {
                Ok(entries) => {
                    for e in entries {
                        if let Some(k) = e?.file_name().to_str().filter(|n| n.len() == 16).and_then(|n| u64::from_str_radix(n, 16).ok()) {
                            have.push(k);
                        }
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            Ok(have)
        })?;
        Ok(lost.binary_search(&key).is_ok())
    }

    /// 本文を disk に置いて鍵を返す (同じ本文は 1 つ)。 返った時、 file もその名前も disk に届いている。
    #[cfg(target_arch = "wasm32")]
    pub(super) fn archive_leaf(&self, _hid: u16, _bytes: &[u8]) -> io::Result<u64> {
        Err(io::Error::other("Leaf history requires disk storage"))
    }

    /// 本文を disk に置いて鍵を返す (同じ本文は 1 つ)。 返った時、 file もその名前も disk に届いている。
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) fn archive_leaf(&self, hid: u16, bytes: &[u8]) -> io::Result<u64> {
        use crate::db_files::{sync_dir, write_atomic_if_changed};
        // DB の書き手は 1 process。 同じ鍵を取り合う足しと一時の file を 1 つずつにする (読み手は書き終えた file しか見ない)
        let mut synced = self.hist.leaf_dirs_synced.lock().unwrap_or_else(|p| p.into_inner());
        let dir = self.archived_leaf_dir(hid);
        if !dir.exists() {
            std::fs::create_dir(&dir)?;
            synced.remove(&hid);
        }
        let mut key = first_key(bytes);
        let mut there = false;
        let mut probes = 0;
        loop {
            match std::fs::read(self.archived_leaf_path(hid, key)) {
                Ok(b) if b == bytes => {
                    there = true;
                    break;
                }
                // 別の本文 / 壊れた file (上書きせずに残す: 指している版は読めないまま、 新しい版は読める)
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => break,
                Err(e) => return Err(e),
            }
            probes += 1;
            if probes > MAX_PROBES {
                return Err(too_many_probes());
            }
            key = next_key(key);
        }
        // 在る file でも、 名前が disk に届いたと分かるまでは使わない: 前の回が rename の後の directory の書き出しで失敗した /
        // 前の process がその間に落ちた (#1121: 送り直された本文が 「もう在る」 と読まれ、 電源断で名前だけを失う)
        let known = synced.contains(&hid);
        if there && known {
            return Ok(key);
        }
        synced.remove(&hid);
        if !there {
            write_atomic_if_changed(&dir.join(format!("{key:016x}")), bytes)?;
        }
        if !known {
            sync_dir(dir.parent().expect("hist/ holds the payload directories"))?;
        }
        sync_dir(&dir)?;
        synced.insert(hid);
        Ok(key)
    }

    pub(super) fn prepare_leaf_history(&self, hid: u16, bytes: &[u8]) -> bool {
        if self.hist.get(hid as usize).is_some() && self.archive_leaf(hid, bytes).is_err() {
            self.record_fault(FaultKind::DiskSpace, "cannot persist Leaf history payload");
            return false;
        }
        true
    }

    pub(super) fn history_cell(&self, hid: u16, raw: u64) -> io::Result<u64> {
        let id = hid as usize;
        if self.value_types[id] != ValueType::Leaf {
            return Ok(raw);
        }
        match self.leaf_for(id) {
            Some(store) => match store.try_read(raw as u32) {
                crate::leaf_store::LeafRead::Ok(bytes) => self.archive_leaf(hid, &bytes),
                _ => Err(io::Error::other("unreadable Leaf history payload")),
            },
            None => self.archive_leaf(hid, self.vocab_text(raw as u32)),
        }
    }

    /// [`Self::hist_note_unapplied`] の Leaf 版 (消えた行宛ての、 削除より前かもしれない書き込み)。 履歴に要る本文を置けなければ
    /// `RejectedCapacity` (#1121: 呼び手は当てたことにせず、 再配送させる)。 足した / 履歴に要らないなら `Stale`。
    #[doc(hidden)]
    #[must_use = "a payload that could not be stored must be delivered again"]
    pub fn hist_note_unapplied_leaf(
        &self,
        world: enchudb_oplog::EntityId,
        hid: u16,
        bytes: &[u8],
        hlc: enchudb_oplog::Hlc,
    ) -> RemoteApply {
        if !self.hist_wants(hid)
            || self.leaf_for(hid as usize).is_none()
            || self.hist_note_unapplied_with(world, hid, hlc, || self.archive_leaf(hid, bytes).map(Some))
        {
            RemoteApply::Stale
        } else {
            RemoteApply::RejectedCapacity
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 鍵は本文の hash から少しだけ後ろ。 それ以外の中身は壊れている。
    #[test]
    fn a_key_accepts_its_payload_and_nothing_else() {
        let body = b"original";
        let key = first_key(body);
        assert_eq!(key, fnv1a64(body));
        assert!(belongs(key, body));
        assert!(belongs(key + MAX_PROBES, body), "ずらした鍵の本文まで壊れたと読んだ");
        assert!(!belongs(key + MAX_PROBES + 1, body));
        assert!(!belongs(key - 1, body));
        assert!(!belongs(key, b"replaced"));
        // 1 byte の違いと切り詰めは、 どこでも見つかる
        for i in 0..body.len() {
            for bit in 0..8 {
                let mut b = body.to_vec();
                b[i] ^= 1 << bit;
                assert!(!belongs(key, &b), "{i} byte 目の bit {bit} の違いを見落とした");
            }
            assert!(!belongs(key, &body[..i]), "{i} byte に切り詰めた本文を見落とした");
        }
        assert_eq!(skip_absent(u64::MAX), 0);
        assert_eq!(next_key(u64::MAX - 1), 0);
    }

    struct Db(PathBuf);

    impl Drop for Db {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    impl Db {
        fn new(tag: &str) -> (Db, Engine, u16) {
            let p = std::env::temp_dir().join(format!("enchu_history_leaf_{}_{tag}", std::process::id()));
            let _ = std::fs::remove_dir_all(&p);
            let mut eng = Engine::create_with_capacity(p.to_str().unwrap(), 4096).unwrap();
            eng.define_table("t", 64).unwrap();
            let hid = eng.define_himo_in("t", "body", ValueType::Leaf, 0).unwrap() as u16;
            eng.declare_history("t.body").unwrap();
            (Db(p), eng, hid)
        }

        fn reopen(&self) -> Engine {
            Engine::open_standalone(self.0.to_str().unwrap()).unwrap()
        }
    }

    fn hit(key: u64) -> LeafLookup {
        LeafLookup { key: Some(key), damaged: Vec::new() }
    }

    /// 本文の file が無い / 壊れた時: 読みは Err、 引きは 「読めない本文に当たった」 と言う (無いとは答えない)。 同じ本文をもう一度書けば、
    /// 無くなった file は戻り、 壊れた file は残したまま次の鍵に置く。
    #[test]
    fn a_lost_or_damaged_payload_is_reported_and_can_be_written_again() {
        let (db, mut eng, hid) = Db::new("damage");
        let e = eng.entity_in("t").unwrap();
        for body in ["original", "lost", "current"] {
            eng.tie_text(e, "t.body", body);
        }
        let (k, gone) = (first_key(b"original"), first_key(b"lost"));
        assert_eq!(eng.history_leaf_lookup(hid, b"original").unwrap(), hit(k));
        assert_eq!(eng.history_leaf_lookup(hid, b"never").unwrap(), LeafLookup::default());
        drop(eng);
        let file = |k: u64| db.0.join("hist").join(format!("{hid:04}.leaf")).join(format!("{k:016x}"));
        std::fs::write(file(k), b"replaced").unwrap();
        std::fs::remove_file(file(gone)).unwrap();

        let eng = db.reopen();
        assert_eq!(eng.history_leaf_bytes(hid, k).unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert_eq!(eng.history_leaf_bytes(hid, gone).unwrap_err().kind(), io::ErrorKind::NotFound);
        let unreadable = |k: u64| LeafLookup { key: None, damaged: vec![k] };
        assert_eq!(eng.history_leaf_lookup(hid, b"original").unwrap(), unreadable(k));
        assert_eq!(eng.history_leaf_lookup(hid, b"lost").unwrap(), unreadable(gone));
        assert_eq!(eng.history_leaf_lookup(hid, b"never").unwrap(), LeafLookup::default());
        assert_eq!(eng.history_leaf_lookup(hid, b"replaced").unwrap(), LeafLookup::default());

        assert_eq!(eng.archive_leaf(hid, b"lost").unwrap(), gone);
        assert_eq!(eng.history_leaf_lookup(hid, b"lost").unwrap(), hit(gone));
        assert_eq!(eng.archive_leaf(hid, b"original").unwrap(), k + 1);
        assert_eq!(std::fs::read(file(k)).unwrap(), b"replaced", "壊れた file を上書きした");
        assert_eq!(eng.history_leaf_bytes(hid, k + 1).unwrap(), b"original");
        assert_eq!(eng.history_leaf_lookup(hid, b"original").unwrap(), LeafLookup { key: Some(k + 1), damaged: vec![k] });
        // 置いた後は同じ鍵を使い回す
        assert_eq!(eng.archive_leaf(hid, b"original").unwrap(), k + 1);
    }

    /// 前の process が rename の後・名前を disk に届ける前に落ちた像 (file は見える): 開いた後の最初の使い回しは directory を書き出す。
    #[cfg(unix)]
    #[test]
    fn a_payload_left_by_a_crash_is_synced_before_use() {
        use crate::db_files::sync_counts::{Issued, take};
        let (db, eng, hid) = Db::new("dirsync");
        eng.archive_leaf(hid, b"kept").unwrap();
        drop(eng);
        let eng = db.reopen();
        let dirs = || take().into_iter().filter(|i| matches!(i, Issued::DirSync("sidecar.dir_sync"))).count();
        take();
        eng.archive_leaf(hid, b"kept").unwrap();
        assert_eq!(dirs(), 2, "在る本文を、 名前が disk に届いたと確かめずに使った");
        eng.archive_leaf(hid, b"kept").unwrap();
        assert_eq!(dirs(), 0, "届いたと分かった後も書き出した");
        eng.archive_leaf(hid, b"new").unwrap();
        assert_eq!(dirs(), 1);
    }
}
