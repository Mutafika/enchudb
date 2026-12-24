//! Never persist a recycled Leaf offset. Store immutable payloads before
//! publishing history entries. The hash selects a candidate; compare bytes
//! and probe on collisions. Keys last until history is dropped.
use super::{Engine, FaultKind, ValueType};
use std::{io, path::PathBuf};

impl Engine {
    fn archived_leaf_dir(&self, hid: u16) -> PathBuf {
        PathBuf::from(self.db_path())
            .join("hist")
            .join(format!("{hid:04}.leaf"))
    }

    /// Decode an opaque value from the history of a Leaf column.
    pub fn history_leaf_bytes(&self, hid: u16, key: u64) -> io::Result<Vec<u8>> {
        std::fs::read(self.archived_leaf_dir(hid).join(format!("{key:016x}")))
    }

    /// Find a historical value for pull_at, without allocating a new key.
    pub fn history_leaf_key(&self, hid: u16, bytes: &[u8]) -> io::Result<Option<u64>> {
        self.leaf_key(hid, bytes, false)
    }

    fn leaf_key(&self, hid: u16, bytes: &[u8], insert: bool) -> io::Result<Option<u64>> {
        #[cfg(target_arch = "wasm32")]
        if insert {
            return Err(io::Error::other("Leaf history requires disk storage"));
        }
        // Single writer process per DB. Serialize colliding insertions and
        // publication of their tmp files. Readers see only complete payloads.
        static PUBLISH: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = insert.then(|| PUBLISH.lock().unwrap_or_else(|p| p.into_inner()));
        let mut key = bytes.iter().fold(0xcbf29ce484222325u64, |h, b| {
            (h ^ u64::from(*b)).wrapping_mul(0x100000001b3)
        });
        loop {
            if key == u64::MAX {
                key = 0;
            }
            match self.history_leaf_bytes(hid, key) {
                Ok(old) if old == bytes => return Ok(Some(key)),
                Ok(_) => key += 1,
                Err(e) if e.kind() == io::ErrorKind::NotFound => break,
                Err(e) => return Err(e),
            }
        }
        if !insert {
            return Ok(None);
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            use crate::db_files::{sync_dir, write_atomic_if_changed};
            let dir = self.archived_leaf_dir(hid);
            if !dir.exists() {
                std::fs::create_dir(&dir)?;
                sync_dir(dir.parent().unwrap())?;
            }
            write_atomic_if_changed(&dir.join(format!("{key:016x}")), bytes)?;
            sync_dir(&dir)?;
        }
        Ok(Some(key))
    }

    pub(super) fn archive_leaf(&self, hid: u16, bytes: &[u8]) -> io::Result<u64> {
        self.leaf_key(hid, bytes, true)?
            .ok_or_else(|| io::Error::other("missing Leaf history key"))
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

    /// An out-of-order write to a deleted row may precede the deletion.
    #[doc(hidden)]
    pub fn hist_note_unapplied_leaf(
        &self,
        world: enchudb_oplog::EntityId,
        hid: u16,
        bytes: &[u8],
        hlc: enchudb_oplog::Hlc,
    ) {
        if self.hist_wants(hid)
            && self.leaf_for(hid as usize).is_some()
            && self
                .hist_dead_row_of(world)
                .is_some_and(|(_, tomb)| hlc < tomb)
        {
            match self.archive_leaf(hid, bytes) {
                Ok(key) => self.hist_note_unapplied(world, hid, Some(key), hlc),
                Err(_) => {
                    self.record_fault(FaultKind::DiskSpace, "cannot save delayed Leaf history")
                }
            }
        }
    }
}
