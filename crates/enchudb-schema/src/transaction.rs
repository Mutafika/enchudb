//! Two generations under a dedicated directory. Only CURRENT selects a committed database.
//! The lock is on a permanent file, never on the inode replaced by rename.
use super::{Database, SchemaError};
use enchudb_engine::{
    db_files::{sync_dir, write_atomic_if_changed},
    engine::copy_db_dir,
};
use enchudb_oplog::filelock::LockFile;
use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
};

/// A local store for infrequent atomic batches spanning any number of rows and tables.
/// Every writer works on a private copy. Readers and writers must all use this API.
/// Requires local filesystem locks, atomic rename and durable file and directory sync.
/// Don't nest calls on the same store or enable replication inside a transaction.
#[derive(Clone, Debug)]
pub struct TransactionalDatabase {
    root: PathBuf,
}

fn io_error(e: io::Error) -> SchemaError {
    SchemaError::Io(e.to_string())
}

fn db_name(path: &Path) -> Result<&str, SchemaError> {
    path.to_str()
        .ok_or_else(|| SchemaError::BadValue("database path must be UTF-8".into()))
}

// Include sidecars and nested history files. Persist children before the directory
// entries that make them reachable. No outstanding writers at this point.
fn sync_tree(path: &Path) -> io::Result<()> {
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            sync_tree(&entry.path())?;
        } else if kind.is_file() {
            let file = File::options().read(true).write(true).open(entry.path())?;
            file.sync_all()?;
            #[cfg(feature = "crashsim")]
            enchudb_oplog::crashsim::sealed_file_synced(&file)?;
        } else {
            return Err(io::Error::other("unexpected transaction directory entry"));
        }
    }
    sync_dir(path)
}

impl TransactionalDatabase {
    /// Create a new store. The parent must exist and the store path must be absent.
    pub fn create(root: impl AsRef<Path>, max_entities: u32) -> Result<Self, SchemaError> {
        fs::create_dir(root.as_ref()).map_err(io_error)?;
        let root = fs::canonicalize(root).map_err(io_error)?;
        let lock = File::create_new(root.join("LOCK"))
            .map(LockFile::new)
            .map_err(io_error)?;
        lock.lock().map_err(io_error)?;
        let store = Self { root };
        let db =
            Database::create_growable_with_capacity(db_name(&store.root.join("a"))?, max_entities)?;
        store.publish(db, "a")?;
        sync_dir(store.root.parent().unwrap()).map_err(io_error)?;
        Ok(store)
    }

    /// Open an existing store. Never promote a leftover staging copy on recovery.
    pub fn open(root: impl AsRef<Path>) -> Result<Self, SchemaError> {
        let store = Self {
            root: fs::canonicalize(root).map_err(io_error)?,
        };
        store.read(|_| Ok(()))?;
        Ok(store)
    }

    fn lock(&self, write: bool) -> Result<LockFile, SchemaError> {
        let f = File::options()
            .read(true)
            .write(write)
            .open(self.root.join("LOCK"))
            .map(LockFile::new)
            .map_err(io_error)?;
        if write {
            f.lock()
        } else {
            File::lock_shared(&f)
        }
        .map_err(io_error)?;
        Ok(f)
    }

    fn slots(&self) -> Result<(&'static str, &'static str), SchemaError> {
        match fs::read(self.root.join("CURRENT"))
            .map_err(io_error)?
            .as_slice()
        {
            b"EnchuDB transaction 1 a" => Ok(("a", "b")),
            b"EnchuDB transaction 1 b" => Ok(("b", "a")),
            _ => Err(SchemaError::Io("invalid transaction CURRENT".into())),
        }
    }

    /// Read one committed generation under a shared lock.
    pub fn read<T>(
        &self,
        f: impl FnOnce(&Database) -> Result<T, SchemaError>,
    ) -> Result<T, SchemaError> {
        let _lock = self.lock(false)?;
        let path = self.root.join(self.slots()?.0);
        f(&Database::open_immutable(db_name(&path)?)?)
    }

    /// Return Ok to publish the entire batch, Err to discard it. Propagate every
    /// write error with `?`. A sync failure after rename has an uncertain outcome.
    /// Re-read the transaction's application ID before retrying in that case.
    pub fn transaction<T>(
        &self,
        f: impl FnOnce(&mut Database) -> Result<T, SchemaError>,
    ) -> Result<T, SchemaError> {
        let _lock = self.lock(true)?;
        let (active, next) = self.slots()?;
        // A previous process could have died just after renaming CURRENT. Make
        // its choice durable before recycling the previous generation.
        sync_dir(&self.root).map_err(io_error)?;
        let path = self.root.join(next);
        match fs::remove_dir_all(&path) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(io_error(e)),
            _ => {}
        }
        copy_db_dir(&self.root.join(active), &path).map_err(io_error)?;
        let mut db = Database::open(db_name(&path)?)?;
        let result = f(&mut db)?;
        self.publish(db, next)?;
        Ok(result)
    }

    fn publish(&self, mut db: Database, slot: &str) -> Result<(), SchemaError> {
        let path = self.root.join(slot);
        if db.engine().db_path() != db_name(&path)?
            || db.sync_enabled()
            || db.engine_mut().is_none()
        {
            return Err(SchemaError::BadValue(
                "transaction requires exclusive ownership of its local database".into(),
            ));
        }
        db.engine().set_defer_tables_persist(false);
        db.persist_schema()?;
        if db.engine().fault_total() != 0 {
            return Err(SchemaError::Io("engine fault during transaction".into()));
        }
        drop(db);
        sync_tree(&path).map_err(io_error)?;
        sync_dir(&self.root).map_err(io_error)?;
        let marker = format!("EnchuDB transaction 1 {slot}");
        write_atomic_if_changed(&self.root.join("CURRENT"), marker.as_bytes()).map_err(io_error)?;
        sync_dir(&self.root).map_err(|e| {
            SchemaError::Io(format!("transaction outcome uncertain after rename: {e}"))
        })
    }
}
