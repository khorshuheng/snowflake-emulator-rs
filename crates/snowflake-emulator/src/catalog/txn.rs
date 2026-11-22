//! Session-scoped staging for an open transaction.
//!
//! A transaction's writes must not be visible to another session and must be
//! undoable, so they cannot go to the table other sessions read. The first write
//! to a table inside a transaction therefore copies that table's Delta directory
//! — hardlinking the immutable data files — into a directory only the owning
//! session resolves to, and every later read and write of that table in that
//! session goes through the copy.
//!
//! * `COMMIT` publishes each copy by swapping it with the table's directory.
//! * `ROLLBACK` (and the end of the session) deletes the copies.
//!
//! The copy carries the table's whole history, `.sf_history` and statistics
//! sidecar, so nothing is recomputed and Time Travel inside the transaction sees
//! the versions before it as well as its own. The swap keeps the history: the
//! committed directory's log is the old log followed by the transaction's new
//! versions.
//!
//! Known limits, all deliberate for this phase (see `docs/transactions.md`):
//!
//! * A commit touching several tables publishes them one at a time. Each
//!   publish is undone if a later one fails, but a crash between two of them is
//!   not recovered here.
//! * A table another session wrote while the transaction held its copy cannot be
//!   published without losing that write, so the commit fails instead of
//!   overwriting it. Snowflake would have blocked the second writer at the
//!   statement instead; that lock is a later phase.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use datafusion::datasource::TableProvider;

use crate::catalog::{SnowflakeTable, latest_log_version, normalize};
use crate::error::EmulatorError;

/// Root directory (relative to the storage path) holding staged tables.
pub const TXN_ROOT: &str = ".sfemu_txn";

/// One staged table: the session-private copy plus what it was copied from.
#[derive(Debug, Clone)]
struct StagedTable {
    provider: Arc<SnowflakeTable>,
    /// Directory of the table all other sessions read.
    base_path: PathBuf,
    /// Directory of this session's copy; published into `base_path` on commit.
    shadow_path: PathBuf,
    /// Delta version the copy was taken at. A commit whose base is no longer at
    /// this version would drop another writer's commit, so it fails instead.
    base_version: u64,
}

/// The staged tables of one session.
///
/// Always present on a session and empty when no transaction is open, so the
/// catalog overlay can ask it about every lookup without a flag of its own.
#[derive(Debug)]
pub struct TxnStore {
    /// `<storage>/.sfemu_txn/<session identity>`; removed on rollback.
    root: PathBuf,
    staged: RwLock<HashMap<(String, String, String), StagedTable>>,
}

impl TxnStore {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            staged: RwLock::new(HashMap::new()),
        }
    }

    /// The session's view of a table, when the transaction has staged it.
    pub fn provider(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Option<Arc<dyn TableProvider>> {
        let key = key(database, schema, table);
        self.staged
            .read()
            .expect("transaction map is not poisoned")
            .get(&key)
            .map(|staged| staged.provider.clone() as Arc<dyn TableProvider>)
    }

    /// Whether the transaction has staged anything in this database.
    ///
    /// The catalog overlay is only built when a session has temporary tables;
    /// this lets it also be built for a session that has staged tables and no
    /// temporary ones, which is the common case.
    pub fn covers_database(&self, database: &str) -> bool {
        let database = normalize(database);
        self.staged
            .read()
            .expect("transaction map is not poisoned")
            .keys()
            .any(|(staged_database, _, _)| *staged_database == database)
    }

    /// The tables staged for a schema, for the catalog overlay's name list.
    pub fn table_names(&self, database: &str, schema: &str) -> Vec<String> {
        let database = normalize(database);
        let schema = normalize(schema);
        self.staged
            .read()
            .expect("transaction map is not poisoned")
            .keys()
            .filter(|(staged_database, staged_schema, _)| {
                *staged_database == database && *staged_schema == schema
            })
            .map(|(_, _, table)| table.clone())
            .collect()
    }

    pub fn is_empty(&self) -> bool {
        self.staged
            .read()
            .expect("transaction map is not poisoned")
            .is_empty()
    }

    /// Stage `table` for this transaction unless it is already staged.
    ///
    /// The copy is taken once per table per transaction, before the statement
    /// that writes it runs, so the statement plans against the copy.
    pub async fn stage(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        source: &SnowflakeTable,
    ) -> Result<(), EmulatorError> {
        let key = key(database, schema, table);
        if self
            .staged
            .read()
            .expect("transaction map is not poisoned")
            .contains_key(&key)
        {
            return Ok(());
        }
        let shadow = self.root.join(&key.0).join(&key.1).join(&key.2);
        // A directory left behind by an earlier transaction of this session must
        // not be merged into this one.
        if shadow.exists() {
            std::fs::remove_dir_all(&shadow)?;
        }
        copy_dir_linked(source.path(), &shadow)?;
        let provider = match SnowflakeTable::new(
            shadow.clone(),
            source.columns().to_vec(),
            source.properties().clone(),
        )
        .await
        {
            Ok(provider) => provider,
            Err(error) => {
                let _ = std::fs::remove_dir_all(&shadow);
                return Err(error);
            }
        };
        let base_version = provider.current_version().await?;
        self.staged
            .write()
            .expect("transaction map is not poisoned")
            .insert(
                key,
                StagedTable {
                    provider: Arc::new(provider),
                    base_path: source.path().to_path_buf(),
                    shadow_path: shadow,
                    base_version,
                },
            );
        Ok(())
    }

    /// Publish every staged table.
    ///
    /// Tables are published in name order so two runs behave the same. A table
    /// whose directory moved since the copy was taken cannot be published
    /// without dropping that write, so the commit fails; tables already
    /// published by this call are put back first, and the transaction stays open.
    pub async fn commit(&self) -> Result<(), EmulatorError> {
        let mut staged: Vec<((String, String, String), StagedTable)> = {
            let guard = self.staged.read().expect("transaction map is not poisoned");
            guard
                .iter()
                .map(|(key, table)| (key.clone(), table.clone()))
                .collect()
        };
        if staged.is_empty() {
            return Ok(());
        }
        staged.sort_by(|left, right| left.0.cmp(&right.0));

        let mut published: Vec<(PathBuf, PathBuf, PathBuf)> = Vec::new();
        for ((database, schema, table), staged) in &staged {
            let current = match latest_log_version(&staged.base_path) {
                Some(version) => version,
                // The table directory is gone (dropped by another session); the
                // copy is the only remaining state, and publishing it would
                // resurrect a dropped table.
                None => {
                    restore_published(published);
                    return Err(EmulatorError::Sql(format!(
                        "Transaction cannot be committed: table {database}.{schema}.{table} no \
                         longer exists"
                    )));
                }
            };
            if current != staged.base_version {
                restore_published(published);
                return Err(EmulatorError::Sql(format!(
                    "Transaction cannot be committed: table {database}.{schema}.{table} was \
                     written by another session (version {current}, staged from {})",
                    staged.base_version
                )));
            }
            let old = match publish(&staged.base_path, &staged.shadow_path) {
                Ok(old) => old,
                Err(error) => {
                    restore_published(published);
                    return Err(error);
                }
            };
            published.push((staged.base_path.clone(), staged.shadow_path.clone(), old));
        }
        // Every table is published, so the kept copies of the replaced
        // directories can go.
        for (_, _, old) in published {
            let _ = std::fs::remove_dir_all(old);
        }
        self.staged
            .write()
            .expect("transaction map is not poisoned")
            .clear();
        Ok(())
    }

    /// Discard every staged table.
    pub fn rollback(&self) {
        self.staged
            .write()
            .expect("transaction map is not poisoned")
            .clear();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

impl Drop for TxnStore {
    /// A session that ends without a COMMIT leaves no staged copies behind.
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// Remove staged tables left by a previous run.
pub fn purge(root: &Path) {
    let staged = root.join(TXN_ROOT);
    if staged.exists() {
        let _ = std::fs::remove_dir_all(staged);
    }
}

fn key(database: &str, schema: &str, table: &str) -> (String, String, String) {
    (normalize(database), normalize(schema), normalize(table))
}

/// Where a published table's replaced directory is parked.
fn old_directory(base: &Path) -> PathBuf {
    let name = base
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "table".to_string());
    base.with_file_name(format!(
        "{name}.sfemu-old-{}",
        uuid::Uuid::new_v4().simple()
    ))
}

/// Move the staged directory into place, returning where the replaced directory
/// was parked so it can be put back or removed.
fn publish(base: &Path, shadow: &Path) -> Result<PathBuf, EmulatorError> {
    let old = old_directory(base);
    std::fs::rename(base, &old)?;
    match std::fs::rename(shadow, base) {
        Ok(()) => Ok(old),
        Err(error) => {
            // Put the original back so a failed publish leaves the table as it
            // was rather than missing.
            let _ = std::fs::rename(&old, base);
            Err(EmulatorError::Io(error))
        }
    }
}

/// Undo the publishes of a commit that is being abandoned, newest first.
fn restore_published(published: Vec<(PathBuf, PathBuf, PathBuf)>) {
    for (base, shadow, old) in published.into_iter().rev() {
        // The published copy goes back to where a retry would expect it, and the
        // replaced directory goes back to being the table.
        if std::fs::rename(&base, &shadow).is_ok() {
            let _ = std::fs::rename(&old, &base);
        } else {
            tracing::warn!(
                "could not undo a partial transaction commit on {}",
                base.display()
            );
        }
    }
}

/// Copy a table directory, hardlinking the files that are immutable once
/// written.
///
/// A Delta data file and a log entry for a given version are never modified, so
/// a hardlink is indistinguishable from a copy and costs one inode instead of one
/// file. Hardlinking the log entries is not an optimisation here but a
/// requirement: delta-rs resolves `AT(TIMESTAMP => …)` through the *modification
/// time* of each `_delta_log/NNN.json`, so a copy — which stamps the destination
/// with the copy time — would make every version of the history look like it was
/// committed when the transaction started.
///
/// Everything else is copied: the `.sfemu_*` sidecars and `_last_checkpoint` are
/// rewritten in place, and a shared inode would let one table's update leak into
/// the other.
fn copy_dir_linked(source: &Path, target: &Path) -> Result<(), EmulatorError> {
    copy_tree(source, target, false)
}

fn copy_tree(source: &Path, target: &Path, in_log: bool) -> Result<(), EmulatorError> {
    std::fs::create_dir_all(target)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let destination = target.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_tree(&entry.path(), &destination, in_log || name == "_delta_log")?;
            continue;
        }
        let immutable = if in_log {
            name.ends_with(".json") || name.ends_with(".parquet")
        } else {
            name.ends_with(".parquet")
        };
        let linked = immutable.then(|| std::fs::hard_link(entry.path(), &destination));
        match linked {
            Some(Ok(())) => {}
            // Not every filesystem allows a link (or the file may be on another
            // device); a copy is always correct.
            Some(Err(_)) | None => {
                std::fs::copy(entry.path(), &destination)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copy_links_data_files_and_copies_the_log() {
        let source = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        let log = source.path().join("_delta_log");
        std::fs::create_dir_all(&log).unwrap();
        std::fs::write(log.join("00000000000000000000.json"), b"{}").unwrap();
        std::fs::write(source.path().join("part-0.parquet"), b"data").unwrap();

        let destination = target.path().join("copy");
        copy_dir_linked(source.path(), &destination).unwrap();

        let copied = destination.join("_delta_log/00000000000000000000.json");
        assert!(copied.exists(), "the log comes along");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let original = std::fs::metadata(source.path().join("part-0.parquet")).unwrap();
            let linked = std::fs::metadata(destination.join("part-0.parquet")).unwrap();
            assert_eq!(original.ino(), linked.ino(), "data files are hardlinked");
            assert_eq!(
                std::fs::metadata(&copied).unwrap().ino(),
                std::fs::metadata(log.join("00000000000000000000.json"))
                    .unwrap()
                    .ino(),
                "log entries are hardlinked: Time Travel reads their mtime"
            );
            // A sidecar is rewritten in place, so it must not be shared.
            std::fs::write(source.path().join(".sfemu_stats.json"), b"{}").unwrap();
            let sidecar = target.path().join("copy/.sfemu_stats.json");
            if sidecar.exists() {
                assert_ne!(
                    std::fs::metadata(&sidecar).unwrap().ino(),
                    std::fs::metadata(source.path().join(".sfemu_stats.json"))
                        .unwrap()
                        .ino()
                );
            }
        }
    }
}
