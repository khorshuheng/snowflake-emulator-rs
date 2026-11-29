//! Session-scoped staging for an open transaction.
//!
//! A transaction's writes must not be visible to another session and must be
//! undoable, so they cannot go to the table other sessions read. The first write
//! to a table inside a transaction therefore copies that table's Delta directory
//! — hardlinking the immutable data files — into a directory only the owning
//! session resolves to, and every later read and write of that table in that
//! session goes through the copy.
//!
//! * `COMMIT` publishes each copy: by swapping it with the table's directory, or,
//!   for a table the transaction only appended rows to, by adding those rows as
//!   one version after the table's current one.
//! * `ROLLBACK` (and the end of the session) deletes the copies.
//!
//! The copy carries the table's whole history and its statistics sidecar, so
//! nothing is recomputed and Time Travel inside the transaction sees the versions
//! before it as well as its own. The swap keeps the history: the committed
//! directory's log is the old log followed by the transaction's new versions.
//!
//! A table the transaction only appended rows to is the exception: an `INSERT`
//! cannot conflict with another session's writes, so it claims nothing and its
//! commit does not need the table to still be at the staged version. Its data
//! files are moved into the table directory and their `add` actions become one
//! new version on top of whatever the table has reached; the claim that makes a
//! second writer wait is taken only by a statement that rewrites rows.
//!
//! Known limits, all deliberate for this phase (see `docs/transactions.md`):
//!
//! * A commit touching several tables publishes them one at a time. Each
//!   publish is undone if a later one fails, but a crash between two of them is
//!   not recovered here.
//! * A table the transaction *rewrote* rows in, and that another session wrote
//!   since the copy was taken, cannot be published without losing that write, so
//!   the commit fails instead of overwriting it. The claim makes the second
//!   writer wait for the transaction, so this needs the other session to commit
//!   before the claim is taken.
//! * The claim is also what makes a schema rewrite wait, so with an append-only
//!   transaction holding nothing, a `DROP`/`CREATE OR REPLACE` can run under it.
//!   The commit then refuses rather than publishing into a table it did not
//!   stage.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use datafusion::datasource::TableProvider;
use serde_json::Value;

use crate::catalog::{SnowflakeTable, latest_log_version, normalize};
use crate::error::EmulatorError;

/// Root directory (relative to the storage path) holding staged tables.
pub const TXN_ROOT: &str = ".sfemu_txn";

/// One staged table: the session-private copy plus what it was copied from.
#[derive(Debug)]
struct StagedTable {
    provider: Arc<SnowflakeTable>,
    /// Directory of the table all other sessions read.
    base_path: PathBuf,
    /// Directory of this session's copy; published into `base_path` on commit.
    shadow_path: PathBuf,
    /// The key the table is claimed under. A temporary table's claim is keyed by
    /// the session's temporary namespace, so this is the key the staging session
    /// computed rather than one derived from the name again.
    claim_key: TableKey,
    /// Delta version the copy was taken at.
    base_version: u64,
    /// The transaction's claim on the table, when it has one: every write that
    /// rewrites rows claims it, an append-only one does not. It is held here —
    /// and so released by `commit`/`rollback` dropping this entry — so another
    /// transaction waits from this transaction's first rewriting statement until
    /// it ends, instead of both staging from the same version and one losing its
    /// commit.
    hold: Option<TxnHold>,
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
        let key = table_key(database, schema, table);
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
    /// that writes it runs, so the statement plans against the copy. `hold` is
    /// the claim the statement took, if any: a statement that only appends rows
    /// takes none, and its commit merges instead of replacing the directory.
    pub async fn stage(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        source: &SnowflakeTable,
        claim_key: TableKey,
        hold: Option<TxnHold>,
    ) -> Result<(), EmulatorError> {
        let key = table_key(database, schema, table);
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
                    claim_key,
                    base_version,
                    hold,
                },
            );
        Ok(())
    }

    /// Claim `table` for the rest of the transaction, replacing any claim the
    /// staged entry already had.
    ///
    /// A table the transaction only appended to is staged without a claim. The
    /// first statement that rewrites rows in it needs one: from that statement on
    /// the copy cannot be merged into a newer version, so a writer must wait
    /// rather than advance the table under it.
    pub fn claim(&self, database: &str, schema: &str, table: &str, hold: TxnHold) {
        if let Some(staged) = self
            .staged
            .write()
            .expect("transaction map is not poisoned")
            .get_mut(&table_key(database, schema, table))
        {
            staged.hold = Some(hold);
        }
    }

    /// The claim key of every staged table, in name order.
    ///
    /// A commit takes the claim on each of them before it publishes, so this is
    /// where a table the transaction only appended to first meets another
    /// writer.
    pub fn staged_claims(&self) -> Vec<TableKey> {
        let mut keys = self
            .staged
            .read()
            .expect("transaction map is not poisoned")
            .values()
            .map(|staged| staged.claim_key.clone())
            .collect::<Vec<_>>();
        keys.sort();
        keys
    }

    /// The tables this transaction has staged, in name order.
    ///
    /// A commit replaces each table's directory with the staged copy, so the
    /// snapshot a registered provider remembers for that table no longer
    /// describes what is on disk; the caller drops it by name once the commit is
    /// done.
    pub fn staged_keys(&self) -> Vec<(String, String, String)> {
        let mut keys = self
            .staged
            .read()
            .expect("transaction map is not poisoned")
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        keys.sort();
        keys
    }

    /// Publish every staged table.
    ///
    /// Tables are published in name order so two runs behave the same. A table
    /// the transaction only appended rows to is merged into whatever version it
    /// has reached; a table it rewrote rows in must still be at the staged
    /// version, or the publish would drop another session's write and the commit
    /// fails. Tables already published by this call are put back first, and the
    /// transaction stays open.
    pub async fn commit(&self) -> Result<(), EmulatorError> {
        // Only the paths are copied out: the claims stay in the map and are
        // released once every table is published.
        let mut staged: Vec<(TableKey, PathBuf, PathBuf, u64)> = {
            let guard = self.staged.read().expect("transaction map is not poisoned");
            guard
                .iter()
                .map(|(key, table)| {
                    (
                        key.clone(),
                        table.base_path.clone(),
                        table.shadow_path.clone(),
                        table.base_version,
                    )
                })
                .collect()
        };
        if staged.is_empty() {
            return Ok(());
        }
        staged.sort_by(|left, right| left.0.cmp(&right.0));

        let mut published: Vec<Published> = Vec::new();
        for ((database, schema, table), base_path, shadow_path, base_version) in &staged {
            let current = match latest_log_version(base_path) {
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
            // A `CREATE OR REPLACE` starts a new table directory, so the version
            // numbers alone do not say whether this is the same table.
            if !staged_entry_is_intact(base_path, shadow_path, *base_version) {
                restore_published(published);
                return Err(EmulatorError::Sql(format!(
                    "Transaction cannot be committed: table {database}.{schema}.{table} is not \
                     the table this transaction staged (it was dropped, replaced or rebuilt)"
                )));
            }
            if current == *base_version {
                match publish(base_path, shadow_path) {
                    Ok(old) => published.push(Published::Swapped {
                        base: base_path.clone(),
                        shadow: shadow_path.clone(),
                        old,
                    }),
                    Err(error) => {
                        restore_published(published);
                        return Err(error);
                    }
                }
                continue;
            }
            // The table moved on. Its newer versions can take this transaction's
            // rows on top, as long as the transaction only added rows: anything
            // that removed or rewrote a file would have to replace the version it
            // was staged from, and the write it replaces would be lost.
            let appended = match appended_rows(shadow_path, *base_version) {
                Ok(Some(appended)) => appended,
                Ok(None) => {
                    restore_published(published);
                    return Err(EmulatorError::Sql(format!(
                        "Transaction cannot be committed: table {database}.{schema}.{table} was \
                         written by another session (version {current}, staged from {base_version})"
                    )));
                }
                Err(error) => {
                    restore_published(published);
                    return Err(error);
                }
            };
            if appended.is_empty() {
                // Nothing was committed to this copy (the statement that staged
                // it matched no rows, or failed), and the table itself has moved
                // on: there is nothing to publish.
                let _ = std::fs::remove_dir_all(shadow_path);
                continue;
            }
            match append_rows(base_path, shadow_path, &appended, current) {
                Ok(table) => published.push(table),
                Err(error) => {
                    restore_published(published);
                    return Err(error);
                }
            }
        }
        // Every table is published, so the kept copies of the replaced
        // directories and the copies whose rows were moved out can go.
        for table in published {
            match table {
                Published::Swapped { old, .. } => {
                    let _ = std::fs::remove_dir_all(old);
                }
                Published::Appended { shadow, .. } => {
                    let _ = std::fs::remove_dir_all(shadow);
                }
            }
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

/// Put back the table directories a commit parked, or remove the stale copies.
///
/// `publish` renames `<table>` to `<table>.sfemu-old-<uuid>` and then moves the
/// staged copy into place. A crash between the two leaves the table missing with
/// its data in the parked directory; this restores it. A parked directory whose
/// table is present is a copy left by an interrupted removal and goes away.
pub(crate) fn recover_interrupted_swaps(root: &Path) {
    const MARKER: &str = ".sfemu-old-";
    let Ok(databases) = std::fs::read_dir(root) else {
        return;
    };
    for database in databases.flatten() {
        let name = database.file_name().to_string_lossy().into_owned();
        // `.sf_temp`, `.sfemu_txn` and friends are not table namespaces.
        if name.starts_with('.') || !database.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let Ok(schemas) = std::fs::read_dir(database.path()) else {
            continue;
        };
        for schema in schemas.flatten() {
            if !schema.file_type().is_ok_and(|kind| kind.is_dir()) {
                continue;
            }
            let Ok(tables) = std::fs::read_dir(schema.path()) else {
                continue;
            };
            for table in tables.flatten() {
                let name = table.file_name().to_string_lossy().into_owned();
                let Some(index) = name.rfind(MARKER) else {
                    continue;
                };
                let base = schema.path().join(&name[..index]);
                if base.exists() {
                    // The swap finished and the removal was interrupted.
                    let _ = std::fs::remove_dir_all(table.path());
                } else {
                    tracing::warn!(
                        "restoring {} from a transaction commit that was interrupted",
                        base.display()
                    );
                    let _ = std::fs::rename(table.path(), &base);
                }
            }
        }
    }
}

/// Remove staged tables left by a previous run.
pub fn purge(root: &Path) {
    let staged = root.join(TXN_ROOT);
    if staged.exists() {
        let _ = std::fs::remove_dir_all(staged);
    }
}

/// One row of `SHOW LOCKS`.
pub struct LockRow {
    pub resource: String,
    pub transaction: i64,
    pub started_on: chrono::DateTime<chrono::Utc>,
    /// `HOLDING` or `WAITING`.
    pub status: &'static str,
    /// `NULL` for a waiter.
    pub acquired_on: Option<chrono::DateTime<chrono::Utc>>,
}

/// How a claimed table is named in `SHOW LOCKS`: a live account reports the
/// qualified name in capitals, e.g. `DB.SCHEMA.TABLE`.
fn lock_resource(key: &TableKey) -> String {
    format!("{}.{}.{}", key.0, key.1, key.2).to_uppercase()
}

/// The key a table is staged and claimed under.
///
/// Both the staging map and the per-table claims use it, so a claim taken for
/// staging is the claim a statement lock asks for.
pub fn table_key(database: &str, schema: &str, table: &str) -> TableKey {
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

/// What a commit did to one staged table, so it can be undone or cleaned up.
enum Published {
    /// The staged copy replaced the table directory; `old` holds what was there.
    Swapped {
        base: PathBuf,
        shadow: PathBuf,
        old: PathBuf,
    },
    /// The transaction's rows were moved into the table directory as one new
    /// version after `version`; `files` are the ones that moved.
    Appended {
        base: PathBuf,
        shadow: PathBuf,
        version: u64,
        files: Vec<PathBuf>,
    },
}

/// Undo the publishes of a commit that is being abandoned, newest first.
fn restore_published(published: Vec<Published>) {
    for table in published.into_iter().rev() {
        match table {
            // The published copy goes back to where a retry would expect it, and
            // the replaced directory goes back to being the table.
            Published::Swapped { base, shadow, old } => {
                if std::fs::rename(&base, &shadow).is_ok() {
                    let _ = std::fs::rename(&old, &base);
                } else {
                    tracing::warn!(
                        "could not undo a partial transaction commit on {}",
                        base.display()
                    );
                }
            }
            // Taking the version back out leaves the table where it was; the
            // data files go back to the copy a retry would publish.
            Published::Appended {
                base,
                shadow,
                version,
                files,
            } => {
                let entry = base.join("_delta_log").join(log_entry_name(version));
                if std::fs::remove_file(&entry).is_ok() {
                    unpublish_files(&base, &shadow, &files);
                } else {
                    tracing::warn!(
                        "could not undo a partial transaction commit on {}",
                        base.display()
                    );
                }
            }
        }
    }
}

/// The file name of a Delta transaction-log entry.
fn log_entry_name(version: u64) -> String {
    format!("{version:020}.json")
}

/// Whether `base` is still the table the copy was taken from.
///
/// The copy carries the log entry it was staged from — hardlinked where the
/// filesystem allows it, copied otherwise — and no later commit rewrites that
/// entry: another session's publish moves its own staged copy over the directory
/// and keeps the entry. A `DROP`/`CREATE OR REPLACE` starts a new directory whose
/// log is not this table's log any more, so comparing that one entry's contents
/// tells the two apart. A table whose log was retired past the staged version
/// reads as replaced too, which is the safe answer.
fn staged_entry_is_intact(base: &Path, shadow: &Path, staged_version: u64) -> bool {
    let entry = log_entry_name(staged_version);
    match (
        std::fs::read(base.join("_delta_log").join(&entry)),
        std::fs::read(shadow.join("_delta_log").join(&entry)),
    ) {
        (Ok(base_entry), Ok(staged_entry)) => base_entry == staged_entry,
        _ => false,
    }
}

/// The `add` actions the transaction appended after `staged_version`, in order.
///
/// `Ok(None)` when a commit in that range is not a pure append — it removes or
/// rewrites files, or changes the table's metadata — because such a copy can only
/// be published over the version it was taken from.
fn appended_rows(shadow: &Path, staged_version: u64) -> Result<Option<Vec<Value>>, EmulatorError> {
    let Some(latest) = latest_log_version(shadow) else {
        return Ok(None);
    };
    let mut adds = Vec::new();
    for version in staged_version + 1..=latest {
        let entry = shadow.join("_delta_log").join(log_entry_name(version));
        let text = std::fs::read_to_string(&entry)?;
        for line in text.lines().map(str::trim).filter(|line| !line.is_empty()) {
            let action: Value = serde_json::from_str(line).map_err(|error| {
                EmulatorError::Sql(format!(
                    "cannot read the staged log entry {}: {error}",
                    entry.display()
                ))
            })?;
            let Some(object) = action.as_object() else {
                return Ok(None);
            };
            if let Some(add) = object.get("add") {
                adds.push(add.clone());
            } else if !object.keys().all(|key| key == "commitInfo") {
                return Ok(None);
            }
        }
    }
    Ok(Some(adds))
}

/// Publish a transaction's rows on top of a table another session advanced.
///
/// The data files move into the table directory and their `add` actions become
/// one new version after the table's current one. One log entry is what makes an
/// interrupted publish leave unreferenced data files rather than a log with a
/// hole in it: the files are only reachable once the entry names them.
fn append_rows(
    base: &Path,
    shadow: &Path,
    adds: &[Value],
    current: u64,
) -> Result<Published, EmulatorError> {
    let mut files: Vec<PathBuf> = Vec::with_capacity(adds.len());
    for add in adds {
        match move_row_file(base, shadow, add) {
            Ok(file) => files.push(file),
            Err(error) => {
                unpublish_files(base, shadow, &files);
                return Err(error);
            }
        }
    }
    let mut manifest = String::new();
    for add in adds {
        manifest.push_str("{\"add\":");
        manifest.push_str(&serde_json::to_string(add)?);
        manifest.push_str("}\n");
    }
    let temporary = base.join(format!(
        ".sfemu-append-{}.tmp",
        uuid::Uuid::new_v4().simple()
    ));
    if let Err(error) = std::fs::write(&temporary, manifest.as_bytes()) {
        unpublish_files(base, shadow, &files);
        return Err(EmulatorError::Io(error));
    }
    let mut version = current + 1;
    for _ in 0..VERSION_ATTEMPTS {
        let entry = base.join("_delta_log").join(log_entry_name(version));
        match link_into_place(&temporary, &entry) {
            Ok(()) => {
                let _ = std::fs::remove_file(&temporary);
                return Ok(Published::Appended {
                    base: base.to_path_buf(),
                    shadow: shadow.to_path_buf(),
                    version,
                    files,
                });
            }
            // A commit this transaction never saw took the version — a
            // compaction from the maintenance pass, or another session's
            // publish. The rows go after it instead of over it.
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                match latest_log_version(base) {
                    Some(latest) if latest + 1 > version => version = latest + 1,
                    _ => break,
                }
            }
            Err(error) => {
                let _ = std::fs::remove_file(&temporary);
                unpublish_files(base, shadow, &files);
                return Err(EmulatorError::Io(error));
            }
        }
    }
    let _ = std::fs::remove_file(&temporary);
    unpublish_files(base, shadow, &files);
    Err(EmulatorError::Sql(format!(
        "Transaction cannot be committed: the log of {} is still being written",
        base.display()
    )))
}

/// How many versions a publish may step over before it gives up.
///
/// Each attempt means another writer took the version in the instant between
/// reading the table's version and claiming the next one; a run of them is a
/// table being written continuously, which no number of retries wins.
const VERSION_ATTEMPTS: usize = 5;

/// Link the written entry into the log, failing when its name is taken.
///
/// A link cannot overwrite, which is what this needs: a `rename` here would
/// silently replace a version another writer had just committed. A filesystem
/// without hardlinks falls back to a checked rename — the check is not atomic,
/// but a filesystem that cannot link its log entries already copies them.
fn link_into_place(written: &Path, entry: &Path) -> std::io::Result<()> {
    match std::fs::hard_link(written, entry) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() != std::io::ErrorKind::AlreadyExists => {
            if entry.exists() {
                return Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists));
            }
            std::fs::rename(written, entry)
        }
        Err(error) => Err(error),
    }
}

/// Move one appended data file from the copy into the table directory.
fn move_row_file(base: &Path, shadow: &Path, add: &Value) -> Result<PathBuf, EmulatorError> {
    let Some(logged) = add.get("path").and_then(Value::as_str) else {
        return Err(EmulatorError::Sql(
            "cannot read a staged table's log: an `add` action names no path".to_string(),
        ));
    };
    // Delta writes the path URL-encoded, and relative to the table directory.
    let Some(file) = relative_log_path(logged) else {
        return Err(EmulatorError::Sql(format!(
            "cannot read a staged table's log: `{logged}` is not a path inside the table"
        )));
    };
    let destination = base.join(&file);
    if destination.exists() {
        return Err(EmulatorError::Sql(format!(
            "Transaction cannot be committed: {} already exists in the table",
            file.display()
        )));
    }
    if let Some(parent) = destination.parent()
        && let Err(error) = std::fs::create_dir_all(parent)
    {
        return Err(EmulatorError::Io(error));
    }
    std::fs::rename(shadow.join(&file), &destination)?;
    Ok(file)
}

/// Put the data files of an abandoned append back into the staged copy.
fn unpublish_files(base: &Path, shadow: &Path, files: &[PathBuf]) {
    for file in files.iter().rev() {
        let _ = std::fs::rename(base.join(file), shadow.join(file));
    }
}

/// A Delta `add.path` as a path under the table directory.
///
/// The path is URL-encoded, so a partition value holding a space or an `=`
/// arrives escaped. `None` for anything that is not a plain relative path: a
/// file outside the table is not one a commit may move.
fn relative_log_path(logged: &str) -> Option<PathBuf> {
    let mut file = PathBuf::new();
    for segment in logged.split('/') {
        let bytes = segment.as_bytes();
        let mut decoded = Vec::with_capacity(bytes.len());
        let mut index = 0;
        while index < bytes.len() {
            if bytes[index] == b'%' {
                let hex = std::str::from_utf8(bytes.get(index + 1..index + 3)?).ok()?;
                decoded.push(u8::from_str_radix(hex, 16).ok()?);
                index += 3;
            } else {
                decoded.push(bytes[index]);
                index += 1;
            }
        }
        let segment = String::from_utf8(decoded).ok()?;
        if segment.is_empty() || segment == "." || segment == ".." {
            return None;
        }
        file.push(segment);
    }
    Some(file)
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

    /// A running transaction nobody has ended, registered like `BEGIN` does.
    fn register_open(registry: &Arc<TxnRegistry>, id: i64) -> Arc<TransactionRecord> {
        let record = Arc::new(TransactionRecord::new(
            id,
            "user",
            1,
            format!("txn-{id}"),
            chrono::Utc::now(),
        ));
        registry.register(Arc::clone(&record));
        record
    }

    /// Registering past the retention window makes `evict_ended` take the
    /// writable side of `records`, and a snapshot still sees every open
    /// transaction and stops seeing an ended one.
    #[test]
    fn open_reports_transactions_past_the_retention_window() {
        let registry = Arc::new(TxnRegistry::new());
        let records = (0..RETENTION as i64 + 8)
            .map(|id| register_open(&registry, id))
            .collect::<Vec<_>>();

        let open = registry.open();
        assert_eq!(
            open.len(),
            records.len(),
            "every transaction is still running"
        );
        assert!(
            open.iter()
                .all(|record| record.state() == TransactionState::Running)
        );

        records[3].end(TransactionState::Committed);
        let open = registry.open();
        assert_eq!(open.len(), records.len() - 1);
        assert!(open.iter().all(|record| record.id != 3));
    }
}

// ---------------------------------------------------------------------------
// The shared transaction registry
// ---------------------------------------------------------------------------

/// How a transaction is reported by `SHOW`/`DESCRIBE TRANSACTION`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionState {
    Running,
    Committed,
    RolledBack,
    Aborted,
}

impl TransactionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Committed => "committed",
            Self::RolledBack => "rolled back",
            Self::Aborted => "aborted",
        }
    }
}

/// What an abort or an end did to a record.
#[derive(Debug)]
struct RecordState {
    /// Set by `COMMIT`/`ROLLBACK`; an aborted transaction that the owning
    /// session has not closed yet is still open.
    closed: bool,
    /// How it was closed (`Committed` or `RolledBack`).
    outcome: TransactionState,
    /// When an abort was recorded. A live account reports this as `ended_on`
    /// even though the transaction is only closed by the `ROLLBACK` after it.
    aborted_on: Option<chrono::DateTime<chrono::Utc>>,
    ended_on: Option<chrono::DateTime<chrono::Utc>>,
}

/// One transaction, shared by the owning session and the registry.
///
/// The owning session reads `aborted()` before every statement — an abort can
/// come from another session's `SYSTEM$ABORT_TRANSACTION` — so the state lives
/// behind a lock rather than on the session alone.
#[derive(Debug)]
pub struct TransactionRecord {
    pub id: i64,
    pub user: String,
    pub session: u64,
    pub name: String,
    pub started_on: chrono::DateTime<chrono::Utc>,
    state: std::sync::Mutex<RecordState>,
}

impl TransactionRecord {
    pub fn new(
        id: i64,
        user: &str,
        session: u64,
        name: String,
        started_on: chrono::DateTime<chrono::Utc>,
    ) -> Self {
        Self {
            id,
            user: user.to_string(),
            session,
            name,
            started_on,
            state: std::sync::Mutex::new(RecordState {
                closed: false,
                outcome: TransactionState::Running,
                aborted_on: None,
                ended_on: None,
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RecordState> {
        self.state
            .lock()
            .expect("transaction state is not poisoned")
    }

    /// The state to report: `aborted` as soon as an abort is recorded, because a
    /// live account reports that before the transaction is closed.
    pub fn state(&self) -> TransactionState {
        let state = self.lock();
        if state.closed {
            return state.outcome;
        }
        if state.aborted_on.is_some() {
            TransactionState::Aborted
        } else {
            TransactionState::Running
        }
    }

    pub fn aborted(&self) -> bool {
        self.lock().aborted_on.is_some()
    }

    pub fn ended(&self) -> bool {
        self.lock().closed
    }

    /// When the transaction ended — or, for an aborted one the owning session has
    /// not closed yet, when it aborted. A live account reports that time as
    /// `ended_on` straight away.
    pub fn ended_on(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        let state = self.lock();
        state.ended_on.or(state.aborted_on)
    }

    /// Record an abort. Returns `false` when there was nothing to abort — the
    /// transaction had ended, or was aborted already — which is what
    /// `SYSTEM$ABORT_TRANSACTION` reports as `Could not abort txn`.
    pub fn abort(&self) -> bool {
        let mut state = self.lock();
        if state.closed || state.aborted_on.is_some() {
            return false;
        }
        state.aborted_on = Some(chrono::Utc::now());
        true
    }

    /// Close the transaction. `outcome` is what the session decided it was:
    /// `Committed`, `RolledBack`, or `Aborted` for a rollback of an aborted
    /// transaction.
    pub fn end(&self, outcome: TransactionState) {
        let mut state = self.lock();
        state.closed = true;
        state.outcome = outcome;
        state.ended_on = Some(state.aborted_on.unwrap_or_else(chrono::Utc::now));
    }
}

/// An owner's entry in the wait-for graph, removed when it is dropped.
///
/// The entry is written before the wait and cleared by the next loop iteration,
/// so the only case the drop handles is an abandoned wait: a cancelled statement,
/// a disconnected client. Without it the stale edge would make a later,
/// unrelated request look like a deadlock.
struct WaitingEdge<'a> {
    registry: &'a TxnRegistry,
    owner: i64,
}

impl Drop for WaitingEdge<'_> {
    fn drop(&mut self) {
        self.registry
            .held
            .lock()
            .expect("table holds are not poisoned")
            .waiting
            .remove(&self.owner);
    }
}

/// A claim on one table, released when it is dropped.
///
/// A reentrant claim (`owned: false`) is a borrow of the owner's existing claim
/// and releases nothing.
#[derive(Debug)]
pub struct TxnHold {
    registry: Arc<TxnRegistry>,
    key: TableKey,
    owned: bool,
}

impl Drop for TxnHold {
    fn drop(&mut self) {
        if self.owned {
            self.registry.release(&self.key);
        }
    }
}

/// Does claiming `key`, held by `holder`, close a cycle in the wait-for graph?
///
/// Follow the holders: the requester is already recorded as waiting for `key`,
/// so the claim deadlocks when the chain of "owner is waiting for a table held by
/// …" comes back to the requester.
fn closes_cycle(held: &HeldTables, requester: i64, holder: i64) -> bool {
    let mut current = Some(holder);
    let mut steps = 0;
    while let Some(owner) = current {
        if owner == requester {
            return true;
        }
        let Some(next) = held.waiting.get(&owner) else {
            return false;
        };
        current = held.holds.get(next).map(|held| held.owner);
        steps += 1;
        if steps > held.holds.len() + held.waiting.len() {
            return false;
        }
    }
    false
}

/// How many ended transactions are kept for `DESCRIBE TRANSACTION`.
///
/// A live account keeps them for hours; the emulator keeps a fixed window so a
/// long-running process cannot grow without bound.
const RETENTION: usize = 256;

/// A table claimed exclusively by a transaction, or by a statement outside one.
pub type TableKey = (String, String, String);

/// The tables that are held, and what is waiting for what.
#[derive(Debug, Default)]
struct HeldTables {
    /// Table → who holds it and since when. An owner is a transaction id, or a
    /// negative id belonging to one autocommit statement.
    holds: HashMap<TableKey, Held>,
    /// Owner → the table it is waiting for. The wait-for graph; a cycle in it is
    /// a deadlock.
    waiting: HashMap<i64, TableKey>,
}

#[derive(Debug, Clone, Copy)]
struct Held {
    owner: i64,
    acquired_on: chrono::DateTime<chrono::Utc>,
}

/// Every transaction of this emulator, for `SHOW`/`DESCRIBE TRANSACTION`,
/// `SYSTEM$ABORT_TRANSACTION`, and the per-table holds.
///
/// Lock order: `order` and `held` both come before `records`, never after it and
/// never with each other, so `records` is the innermost of the three maps.
/// `open` reads `order` and then `records`, `evict_ended` writes both in the same
/// order, and `locks` holds `held` across `records` reads. `records` first is the
/// order that deadlocks the pair: a reader waiting for `order` against
/// `evict_ended` waiting for `records` writable is a cycle neither lock breaks
/// out of — they are `std` locks, so no `LOCK_TIMEOUT` and no wait-for graph
/// covers them, and both threads block for the life of the process.
#[derive(Debug)]
pub struct TxnRegistry {
    records: std::sync::RwLock<HashMap<i64, Arc<TransactionRecord>>>,
    /// Registration order, oldest first, so an ended record can be evicted.
    order: std::sync::Mutex<std::collections::VecDeque<i64>>,
    held: std::sync::Mutex<HeldTables>,
    /// Bumped whenever a hold is released, to wake the waiters.
    released: tokio::sync::watch::Sender<u64>,
    /// Ids for statements outside a transaction. They are negative so they can
    /// never collide with a transaction id.
    statement_owners: std::sync::atomic::AtomicI64,
}

impl Default for TxnRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl TxnRegistry {
    pub fn new() -> Self {
        Self {
            records: std::sync::RwLock::new(HashMap::new()),
            order: std::sync::Mutex::new(std::collections::VecDeque::new()),
            held: std::sync::Mutex::new(HeldTables::default()),
            released: tokio::sync::watch::channel(0).0,
            statement_owners: std::sync::atomic::AtomicI64::new(-1),
        }
    }

    /// An owner id for a statement that is not inside a transaction.
    pub fn next_statement_owner(&self) -> i64 {
        self.statement_owners
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// Claim a table until the returned guard is dropped.
    ///
    /// A transaction claims a table when it stages it and keeps the claim until
    /// it commits or rolls back; a statement outside a transaction claims it for
    /// the statement. The claim is reentrant for its owner, so the statement
    /// locks of a transaction that already owns the table change nothing.
    ///
    /// Waiters are woken when a claim is released, and a request that would
    /// close a cycle in the wait-for graph fails instead of waiting: two
    /// transactions claiming the same tables in opposite orders would otherwise
    /// wait for each other for ever.
    pub async fn hold(
        self: &Arc<Self>,
        owner: i64,
        key: TableKey,
        timeout: std::time::Duration,
    ) -> Result<TxnHold, EmulatorError> {
        // `LOCK_TIMEOUT` is documented as "0 to any integer (no limit)", so a
        // deadline that cannot be represented means "no deadline" rather than a
        // panic in the instant arithmetic.
        let deadline = tokio::time::Instant::now().checked_add(timeout);
        loop {
            let seen = *self.released.borrow();
            {
                let mut held = self.held.lock().expect("table holds are not poisoned");
                match held.holds.get(&key).map(|held| held.owner) {
                    None => {
                        held.holds.insert(
                            key.clone(),
                            Held {
                                owner,
                                acquired_on: chrono::Utc::now(),
                            },
                        );
                        held.waiting.remove(&owner);
                        return Ok(TxnHold {
                            registry: Arc::clone(self),
                            key,
                            owned: true,
                        });
                    }
                    Some(holder) if holder == owner => {
                        return Ok(TxnHold {
                            registry: Arc::clone(self),
                            key,
                            owned: false,
                        });
                    }
                    Some(holder) => {
                        held.waiting.insert(owner, key.clone());
                        if closes_cycle(&held, owner, holder) {
                            held.waiting.remove(&owner);
                            return Err(EmulatorError::Sql(format!(
                                "Deadlock detected on table {}.{}.{}: the statement was rolled \
                                 back and the transaction is still active",
                                key.0, key.1, key.2
                            )));
                        }
                    }
                }
            }
            // The waiting edge is a guard, so a statement abandoned while it
            // waits (a client that disconnects) takes its edge out of the graph
            // instead of leaving behind a cycle for the next request to trip on.
            let edge = WaitingEdge {
                registry: self,
                owner,
            };
            // A release between the check and here has already moved the
            // generation, so the wait below returns at once instead of sleeping
            // through a wakeup it missed.
            let mut released = self.released.subscribe();
            let moved = async { released.wait_for(|value| *value != seen).await.is_ok() };
            let woke = match deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, moved)
                    .await
                    .unwrap_or(false),
                None => moved.await,
            };
            drop(edge);
            if !woke {
                return Err(EmulatorError::Sql(format!(
                    "Lock timeout on table {}.{}.{} after {} seconds",
                    key.0,
                    key.1,
                    key.2,
                    timeout.as_secs()
                )));
            }
        }
    }

    /// Whether a transaction or a statement currently holds `table`.
    ///
    /// The maintenance pass asks this before it rewrites a table. It takes no
    /// claim of its own — only the statement-scoped lock, which is free between
    /// the statements of an open transaction — so a table that transaction has
    /// staged looks idle to it. Compacting one would commit a version under the
    /// staged copy, and the transaction's commit would then find the table moved
    /// on and fail.
    pub fn is_held(&self, key: &TableKey) -> bool {
        self.held
            .lock()
            .expect("table holds are not poisoned")
            .holds
            .contains_key(key)
    }

    fn release(&self, key: &TableKey) {
        self.held
            .lock()
            .expect("table holds are not poisoned")
            .holds
            .remove(key);
        self.released.send_modify(|value| *value += 1);
    }

    /// The table locks of this emulator, for `SHOW LOCKS`.
    ///
    /// Only claims and waits of a *transaction* are reported: a statement
    /// outside one owns its claim under an id that is not a transaction, and a
    /// live account lists blocking pairs of transactions. The columns and their
    /// values are a live account's, except `query_id`, which this emulator does
    /// not track per claim.
    pub fn locks(&self) -> Vec<LockRow> {
        let held = self.held.lock().expect("table holds are not poisoned");
        let mut rows = Vec::new();
        for (key, hold) in &held.holds {
            let Some(record) = self.by_id(hold.owner) else {
                continue;
            };
            rows.push(LockRow {
                resource: lock_resource(key),
                transaction: record.id,
                started_on: record.started_on,
                status: "HOLDING",
                acquired_on: Some(hold.acquired_on),
            });
        }
        for (owner, key) in &held.waiting {
            let Some(record) = self.by_id(*owner) else {
                continue;
            };
            rows.push(LockRow {
                resource: lock_resource(key),
                transaction: record.id,
                started_on: record.started_on,
                status: "WAITING",
                acquired_on: None,
            });
        }
        rows.sort_by(|left, right| {
            left.resource
                .cmp(&right.resource)
                .then_with(|| left.status.cmp(right.status))
                .then_with(|| left.transaction.cmp(&right.transaction))
        });
        rows
    }

    pub fn register(&self, record: Arc<TransactionRecord>) {
        let id = record.id;
        self.records
            .write()
            .expect("transaction registry is not poisoned")
            .insert(id, record);
        self.order
            .lock()
            .expect("transaction registry is not poisoned")
            .push_back(id);
        self.evict_ended();
    }

    pub fn by_id(&self, id: i64) -> Option<Arc<TransactionRecord>> {
        self.records
            .read()
            .expect("transaction registry is not poisoned")
            .get(&id)
            .cloned()
    }

    /// The transactions that have not ended, oldest first.
    ///
    /// `order` is taken before `records`, which is the order `evict_ended`
    /// writes them in; see the type's lock order.
    pub fn open(&self) -> Vec<Arc<TransactionRecord>> {
        let order = self
            .order
            .lock()
            .expect("transaction registry is not poisoned");
        let records = self
            .records
            .read()
            .expect("transaction registry is not poisoned");
        order
            .iter()
            .filter_map(|id| records.get(id))
            .filter(|record| !record.ended())
            .cloned()
            .collect()
    }

    /// Drop the oldest ended records once the window is full.
    fn evict_ended(&self) {
        let mut order = self
            .order
            .lock()
            .expect("transaction registry is not poisoned");
        if order.len() <= RETENTION {
            return;
        }
        let mut records = self
            .records
            .write()
            .expect("transaction registry is not poisoned");
        let excess = order.len() - RETENTION;
        let mut evicted = 0;
        let mut kept = std::collections::VecDeque::with_capacity(order.len());
        for id in order.drain(..) {
            let ended = records
                .get(&id)
                .map(|record| record.ended())
                .unwrap_or(true);
            if evicted < excess && ended {
                records.remove(&id);
                evicted += 1;
            } else {
                kept.push_back(id);
            }
        }
        *order = kept;
    }
}

/// The next transaction id.
///
/// Snowflake ids are `epoch_millis * 1_000_000` with the low digits carrying a
/// counter, so two transactions that start in the same millisecond still differ;
/// without the counter two sessions could register the same id and `DESCRIBE`/
/// `SYSTEM$ABORT_TRANSACTION` would pick one of them at random.
pub fn next_transaction_id() -> i64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let millis = chrono::Utc::now().timestamp_millis();
    let tick = COUNTER.fetch_add(1, Ordering::Relaxed) % 1_000_000;
    millis.saturating_mul(1_000_000).saturating_add(tick as i64)
}
