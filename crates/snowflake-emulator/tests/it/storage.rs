//! What the storage layer costs, and what it must not lose.
//!
//! The behaviour under test is a property of the files on disk rather than of a
//! statement's answer: a table's transaction log is the part that grows with every
//! commit, and a statement that had to re-read it got slower with the table's
//! history instead of its size.

use std::time::Instant;

use snowflake_emulator::config::MaintenanceConfig;
use snowflake_emulator::maintenance;

use crate::common::{Harness, exec_on, rows};

/// Run one statement and return its rows.
async fn exec(harness: &mut Harness, sql: &str) -> Vec<Vec<String>> {
    let result = harness.try_exec(sql).await.unwrap_or_else(|error| {
        panic!("statement failed: {sql}\n  {error}");
    });
    rows(&result)
}

async fn select_all(harness: &mut Harness, table: &str) -> Vec<Vec<String>> {
    exec(harness, &format!("SELECT * FROM {table} ORDER BY ALL")).await
}

/// One parquet checkpoint beside the log, plus the `_last_checkpoint` hint.
fn checkpoints(harness: &Harness, table: &str) -> Vec<String> {
    let path = harness.catalog().table_path("emulator_db", "public", table);
    let mut names = std::fs::read_dir(path.join("_delta_log"))
        .expect("the transaction log directory")
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().to_string())
        .filter(|name| name.contains("checkpoint"))
        .collect::<Vec<_>>();
    names.sort();
    names
}

fn parquet_files(harness: &Harness, table: &str) -> Vec<String> {
    let path = harness.catalog().table_path("emulator_db", "public", table);
    let mut names = std::fs::read_dir(path)
        .expect("the table directory")
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().to_string())
        .filter(|name| name.ends_with(".parquet"))
        .collect::<Vec<_>>();
    names.sort();
    names
}

/// A row insert commits through the table's commit properties, which is what makes
/// Delta write a checkpoint. Without one, every later statement replays the log
/// from its first version — the cost that grew with the commit count rather than
/// with the table.
#[tokio::test]
async fn a_row_insert_checkpoints_the_log() {
    let mut harness = Harness::new().await;
    exec(&mut harness, "CREATE TABLE cp (id INT)").await;
    for id in 0..10 {
        exec(&mut harness, &format!("INSERT INTO cp VALUES ({id})")).await;
    }
    let found = checkpoints(&harness, "cp");
    assert!(
        found.iter().any(|name| name.ends_with(".parquet")),
        "no checkpoint after ten commits: {found:?}"
    );
    assert!(
        found.iter().any(|name| name == "_last_checkpoint"),
        "no checkpoint hint after ten commits: {found:?}"
    );
    // The checkpoint is a shortcut, not a replacement: the rows are still there.
    assert_eq!(select_all(&mut harness, "cp").await.len(), 10);
}

/// The statement path reads the snapshot this process last wrote instead of
/// re-reading the log, so a table written through a statement that bypasses the
/// provider must still be seen: a `TRUNCATE` commits through the catalog, and the
/// next `INSERT` builds on it.
#[tokio::test]
async fn a_truncate_is_visible_to_the_next_statement() {
    let mut harness = Harness::new().await;
    exec(&mut harness, "CREATE TABLE tr (id INT)").await;
    exec(&mut harness, "INSERT INTO tr VALUES (1), (2), (3)").await;
    exec(&mut harness, "TRUNCATE TABLE tr").await;
    exec(&mut harness, "INSERT INTO tr VALUES (4)").await;
    assert_eq!(select_all(&mut harness, "tr").await, [["4"]]);
}

/// A transaction publishes by replacing the table's directory, which the next
/// statement must notice: it is a different directory, not a later version of the
/// one the provider was reading.
#[tokio::test]
async fn a_published_transaction_replaces_the_snapshot() {
    let mut harness = Harness::new().await;
    exec(&mut harness, "CREATE TABLE pub (id INT)").await;
    let engine = harness.engine();
    let mut other = harness.second_session();
    exec_on(&engine, &mut other, "BEGIN").await;
    exec_on(&engine, &mut other, "INSERT INTO pub VALUES (1)").await;
    exec_on(&engine, &mut other, "COMMIT").await;
    assert_eq!(select_all(&mut harness, "pub").await, [["1"]]);
    exec(&mut harness, "INSERT INTO pub VALUES (2)").await;
    assert_eq!(
        select_all(&mut harness, "pub").await,
        [["1"], ["2"]],
        "a statement written after the commit must not lose the published row"
    );
}

/// Not a gate: prints how statement and scan latency move with the commit count, so
/// a change to the storage layer can be compared against the numbers before it.
///
/// Run with `cargo nextest run --test it --run-ignored all -E 'test(commit_growth)'`
/// and read the output with `--no-capture`.
#[tokio::test]
#[ignore = "measurement, not a gate: prints the commit-growth curve"]
#[expect(
    clippy::print_stdout,
    reason = "the measurement is its output: a curve to compare against"
)]
async fn commit_growth_curve() {
    let mut harness = Harness::new().await;
    exec(&mut harness, "CREATE TABLE growth (id INT, v VARCHAR)").await;
    for target in [50, 100, 200] {
        let start = Instant::now();
        for id in 0..target {
            exec(
                &mut harness,
                &format!("INSERT INTO growth VALUES ({id}, 'payload-{id}')"),
            )
            .await;
        }
        let insert = start.elapsed().as_secs_f64() * 1000.0 / target as f64;
        let start = Instant::now();
        let count = select_all(&mut harness, "growth").await.len();
        let scan = start.elapsed().as_secs_f64() * 1000.0;
        let checkpoints = checkpoints(&harness, "growth").len();
        let files = parquet_files(&harness, "growth").len();
        println!(
            "commits={target:4} rows={count:4} files={files:4} \
             checkpoint_objects={checkpoints:2} insert={insert:7.2}ms scan={scan:7.2}ms"
        );
    }
    let report = maintenance::sweep(&harness.catalog(), &MaintenanceConfig::default()).await;
    let start = Instant::now();
    let count = select_all(&mut harness, "growth").await.len();
    let scan = start.elapsed().as_secs_f64() * 1000.0;
    println!(
        "after compaction: rows={count:4} live_files={:4} scanned_in={scan:7.2}ms {report:?}",
        live_files(&harness, "growth").await
    );
}

/// Live data files of a table, as its current snapshot sees them (files a
/// compaction retired stay on disk until they age out of Time Travel).
async fn live_files(harness: &Harness, table: &str) -> usize {
    let path = harness.catalog().table_path("emulator_db", "public", table);
    let url = url::Url::from_file_path(&path).expect("a file URL");
    let delta = deltalake::DeltaTable::try_from_url(url)
        .await
        .expect("the table");
    delta
        .snapshot()
        .expect("a snapshot")
        .add_actions_table(false)
        .expect("the file list")
        .num_rows()
}

/// One statement is one commit, so a table written a row at a time holds one file
/// per row; the maintenance pass is what puts the files back at the target size.
#[tokio::test]
async fn a_maintenance_pass_compacts_small_files() {
    let mut harness = Harness::new().await;
    exec(&mut harness, "CREATE TABLE mc (id INT)").await;
    for id in 0..20 {
        exec(&mut harness, &format!("INSERT INTO mc VALUES ({id})")).await;
    }
    assert_eq!(live_files(&harness, "mc").await, 20);

    let config = MaintenanceConfig {
        min_files: 4,
        ..MaintenanceConfig::default()
    };
    let report = maintenance::sweep(&harness.catalog(), &config).await;
    assert_eq!(
        report.compacted, 1,
        "the pass should have compacted the table: {report:?}"
    );
    assert_eq!(
        live_files(&harness, "mc").await,
        1,
        "the compacted table should be one file"
    );
    // Compaction rewrites the files; the rows are the same rows.
    assert_eq!(select_all(&mut harness, "mc").await.len(), 20);
    // And the table still answers through the statement path, which now has to read
    // the snapshot the compaction committed rather than the one it had cached.
    exec(&mut harness, "INSERT INTO mc VALUES (100)").await;
    assert_eq!(select_all(&mut harness, "mc").await.len(), 21);
}

/// A table a statement holds is skipped, not waited for: the pass exists to stay out
/// of the way of statements.
#[tokio::test]
async fn a_maintenance_pass_skips_a_table_in_use() {
    use std::sync::Arc;

    let mut harness = Harness::new().await;
    exec(&mut harness, "CREATE TABLE busy (id INT)").await;
    let catalog = harness.catalog();
    let lock = catalog.named_lock("t:emulator_db.public.busy".to_string());
    let _held = Arc::clone(&lock).write_owned().await;
    let config = MaintenanceConfig::default();
    let report = maintenance::sweep(&catalog, &config).await;
    assert_eq!(report.busy, 1);
    assert_eq!(report.compacted, 0);
}

/// A transaction's claim is what keeps the pass off its table between its
/// statements: the statement lock is free there, so a pass that asked only the
/// lock would compact the table, and the transaction's `COMMIT` would then fail
/// because its staged copy was no longer the table it took.
#[tokio::test]
async fn a_maintenance_pass_leaves_an_open_transactions_table_alone() {
    let mut harness = Harness::new().await;
    exec(&mut harness, "CREATE TABLE held (id INT)").await;
    for id in 0..20 {
        exec(&mut harness, &format!("INSERT INTO held VALUES ({id})")).await;
    }
    let engine = harness.engine();
    let mut other = harness.second_session();
    exec_on(&engine, &mut other, "BEGIN").await;
    exec_on(&engine, &mut other, "DELETE FROM held WHERE id = 0").await;

    let config = MaintenanceConfig {
        min_files: 4,
        ..MaintenanceConfig::default()
    };
    // The transaction has finished its statement, so nothing holds the
    // statement lock; only the claim it took when it staged the table remains.
    let report = maintenance::sweep(&harness.catalog(), &config).await;

    // The commit is the assertion that matters: a pass that compacted the table
    // leaves the staged copy behind the table's new version, and this answers
    // "was written by another session".
    exec_on(&engine, &mut other, "COMMIT").await;
    assert_eq!(
        select_all(&mut harness, "held").await.len(),
        19,
        "the transaction's delete must survive a maintenance pass"
    );
    assert_eq!(
        report.busy, 1,
        "the transaction's claim should have kept the pass off the table: {report:?}"
    );
    assert_eq!(
        report.compacted, 0,
        "the pass must not commit a version under a staged copy: {report:?}"
    );
}
