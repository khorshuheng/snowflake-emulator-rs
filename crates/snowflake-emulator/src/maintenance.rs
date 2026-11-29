//! Background maintenance of the tables on disk.
//!
//! A statement is one Delta commit, so a table written a row at a time ends up with
//! one parquet file per statement: the scan opens all of them, and the per-statement
//! cost of a table tracks how many statements it has taken rather than how much data
//! it holds. This pass bin-packs those files back towards the target size, which is
//! what keeps that cost proportional to the table's size.
//!
//! It runs on a timer rather than on the write path: a write that has to compact
//! before it returns makes the statement that crossed the threshold pay for the
//! whole table, and the emulator's write path is already the slowest thing it does.
//!
//! What a pass may touch is bounded in three ways, so a tick cannot stall the
//! server: a table a statement or an open transaction holds is skipped rather
//! than waited for, a table with fewer files than it takes to be worth rewriting
//! is left alone, and a tick examines at most `tables_per_tick` tables.
//!
//! Deleting the files compaction replaced is *not* possible for a week: Delta
//! refuses a retention shorter than `168` hours (the Time Travel history may still
//! reference them), so `vacuum` here is a no-op for a young table and the disk
//! reclaims itself once the retired files age out. That is the same window Snowflake
//! gives Time Travel, and Time Travel itself refuses a version older than the table's
//! own retention before it ever reads a file.

use std::num::NonZeroU64;
use std::path::Path;
use std::sync::Arc;

use deltalake::DeltaTable;
use deltalake::kernel::transaction::CommitProperties;

use crate::catalog::{
    CatalogStore, commit_properties, snapshots, stats_from_table, table_key, write_stats,
};
use crate::config::MaintenanceConfig;
use crate::error::EmulatorError;

/// Delta's floor for a vacuum retention, in hours.
const VACUUM_RETENTION_HOURS: i64 = 168;

/// What one pass did, for the caller that wants to report it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SweepReport {
    /// Tables the pass looked at.
    pub examined: usize,
    /// Tables it compacted.
    pub compacted: usize,
    /// Tables it skipped because a statement or a transaction held them.
    pub busy: usize,
    /// Tables whose maintenance failed (a commit conflict, a broken directory).
    pub failed: usize,
}

/// Start the maintenance pass on a timer, once per `interval`.
pub fn spawn(catalog: Arc<CatalogStore>, config: MaintenanceConfig) {
    let Some(interval) = config.interval() else {
        return;
    };
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // The first tick fires immediately; let the server answer a request first.
        tick.tick().await;
        loop {
            tick.tick().await;
            let report = sweep(&catalog, &config).await;
            if report.compacted > 0 || report.failed > 0 {
                tracing::debug!(
                    examined = report.examined,
                    compacted = report.compacted,
                    busy = report.busy,
                    failed = report.failed,
                    "maintenance pass"
                );
            }
        }
    });
}

/// Run one pass over the catalog's tables.
pub async fn sweep(catalog: &CatalogStore, config: &MaintenanceConfig) -> SweepReport {
    let mut report = SweepReport::default();
    'databases: for database in catalog.database_names().await {
        if database == "information_schema" {
            continue;
        }
        for schema in catalog.schema_names(&database).await {
            if schema == "information_schema" {
                continue;
            }
            for table in catalog.table_names(&database, &schema).await {
                if report.examined >= config.tables_per_tick.max(1) {
                    break 'databases;
                }
                report.examined += 1;
                // A table a statement is using is left for the next pass. Waiting
                // here would put maintenance in front of a statement, and the point
                // of a timer is to stay out of the way.
                let lock = catalog.named_lock(format!("t:{database}.{schema}.{table}"));
                let Ok(_guard) = lock.try_write_owned() else {
                    report.busy += 1;
                    continue;
                };
                // The statement lock alone does not answer whether the table is in
                // use: it is free between the statements of an open transaction,
                // whose staged copy a compaction would commit under, and whose
                // commit would then fail on finding the table moved on. The claim
                // is the transaction's for its whole life, so ask it too. Doing so
                // after the lock keeps the answer settled for this pass: a claim
                // taken from here on belongs to a statement now waiting for the
                // lock, and it stages from the version this pass commits.
                if catalog
                    .txn_registry()
                    .is_held(&table_key(&database, &schema, &table))
                {
                    report.busy += 1;
                    continue;
                }
                let path = catalog.table_path(&database, &schema, &table);
                match maintain(&path, config).await {
                    Ok(true) => report.compacted += 1,
                    Ok(false) => {}
                    Err(error) => {
                        report.failed += 1;
                        tracing::debug!(
                            table = %format!("{database}.{schema}.{table}"),
                            "maintenance skipped: {error}"
                        );
                    }
                }
            }
        }
    }
    report
}

/// Compact and vacuum one table. `Ok(true)` when it was compacted.
async fn maintain(path: &Path, config: &MaintenanceConfig) -> Result<bool, EmulatorError> {
    let table = snapshots::current(path).await?;
    let Some(files) = live_files(&table) else {
        return Ok(false);
    };
    let bytes = stats_from_table(&table)
        .and_then(|stats| stats.bytes)
        .unwrap_or(0);
    let target = config.target_file_size();
    // Rewriting is worth it only when the files are both many and small: `bytes`
    // alone would compact a table of a few large files, and a file count alone
    // would rewrite a table that is already at its target size.
    let wanted = (bytes.max(0) as u64 / target).max(config.min_files.max(1)) as usize;
    if files <= wanted {
        return Ok(false);
    }
    let (compacted, metrics) = (*table)
        .clone()
        .optimize()
        .with_target_size(NonZeroU64::new(target).expect("a target size is at least 1 byte"))
        .with_commit_properties(commit_properties())
        .await
        .map_err(|error| EmulatorError::Sql(format!("compaction failed: {error}")))?;
    tracing::debug!(
        path = %path.display(),
        files_before = files,
        files_after = live_files(&compacted).unwrap_or(0),
        rows = metrics.num_files_added,
        "compacted"
    );
    snapshots::remember(path, compacted.clone());
    if let Some(stats) = stats_from_table(&compacted)
        && let Some(version) = compacted.version()
    {
        write_stats(path, version, &stats);
    }
    // Vacuum with the files this pass retired in mind. Delta refuses anything
    // shorter than a week, so this deletes the files whose history has aged out of
    // Time Travel and nothing that a snapshot can still read.
    let _ = compacted
        .vacuum()
        .with_retention_period(
            chrono::TimeDelta::try_hours(VACUUM_RETENTION_HOURS).unwrap_or_default(),
        )
        // Log retirement belongs here rather than on every commit: it lists the
        // log directory, and a commit is the hot path.
        .with_commit_properties(CommitProperties::default().with_cleanup_expired_logs(Some(true)))
        .await;
    Ok(true)
}

/// How many data files the table's current version references.
fn live_files(table: &DeltaTable) -> Option<usize> {
    let state = table.snapshot().ok()?;
    let files = state.add_actions_table(false).ok()?;
    Some(files.num_rows())
}
