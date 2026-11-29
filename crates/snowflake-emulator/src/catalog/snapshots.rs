//! The newest Delta snapshot of each table directory, shared by every provider
//! that reads that directory.
//!
//! Loading a Delta table replays its transaction log, and the log is what a table
//! accumulates with every commit it has ever taken. A statement that reloaded the
//! table for its own writes therefore cost more as the history grew, whatever the
//! table's size: a one-row table whose log held 800 commits cost every statement a
//! replay of all 800. The emulator is the only writer of a storage root, so the
//! process already knows the newest version of every table it wrote, and the handle
//! can be kept instead of re-read.
//!
//! Two rules keep that honest:
//!
//! * Every write records the snapshot it committed, from whichever module runs it
//!   — the row path, `TRUNCATE`, a `CREATE TABLE … AS SELECT`. A write that does
//!   not is invisible to the next read.
//! * A directory replaced wholesale — a transaction publish, `RENAME`, `SWAP`,
//!   `CLONE`, `CREATE OR REPLACE` — is a different inode, so the recorded entry no
//!   longer describes it and the next load goes to disk.
//!
//! A *second process* writing the same storage root is not covered: an entry is
//! only revalidated when the directory is replaced, so this assumes one process per
//! root (see `CatalogStore::open`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, RwLock};

use deltalake::{DeltaTable, DeltaTableBuilder};
use url::Url;

use crate::error::EmulatorError;

struct Entry {
    table: Arc<DeltaTable>,
    /// `(device, inode)` of the directory when the entry was recorded.
    identity: Option<(u64, u64)>,
}

static SNAPSHOTS: LazyLock<RwLock<HashMap<PathBuf, Entry>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Identity of a table directory, which a rename or a re-creation replaces.
fn identity(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;

    let metadata = std::fs::metadata(path).ok()?;
    Some((metadata.dev(), metadata.ino()))
}

/// The newest snapshot of the table at `path`.
pub async fn current(path: &Path) -> Result<Arc<DeltaTable>, EmulatorError> {
    let wanted = identity(path);
    if let Some(entry) = SNAPSHOTS
        .read()
        .expect("snapshot map lock is not poisoned")
        .get(path)
        && entry.identity == wanted
    {
        return Ok(Arc::clone(&entry.table));
    }
    let url = Url::from_file_path(path)
        .map_err(|_| EmulatorError::Sql(format!("cannot convert {path:?} to a file URL")))?;
    let table = Arc::new(
        DeltaTableBuilder::from_url(url)
            .map_err(EmulatorError::from)?
            .load()
            .await?,
    );
    SNAPSHOTS
        .write()
        .expect("snapshot map lock is not poisoned")
        .insert(
            path.to_path_buf(),
            Entry {
                table: Arc::clone(&table),
                identity: wanted,
            },
        );
    Ok(table)
}

/// Record the snapshot a write just committed.
pub fn remember(path: &Path, table: DeltaTable) {
    SNAPSHOTS
        .write()
        .expect("snapshot map lock is not poisoned")
        .insert(
            path.to_path_buf(),
            Entry {
                table: Arc::new(table),
                identity: identity(path),
            },
        );
}

/// Forget a directory that is gone, so its entry does not outlive it.
pub fn forget(path: &Path) {
    SNAPSHOTS
        .write()
        .expect("snapshot map lock is not poisoned")
        .remove(path);
}
