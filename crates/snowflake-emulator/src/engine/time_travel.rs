//! Time Travel: resolving `AT` / `BEFORE` to a Delta version.
//!
//! Snowflake keeps a table's history for `DATA_RETENTION_TIME_IN_DAYS` and lets a
//! query read it with
//! `AT(TIMESTAMP => …)`, `AT(OFFSET => …)`, `AT(STATEMENT => …)`, or the matching
//! `BEFORE(...)` forms (<https://docs.snowflake.com/en/sql-reference/constructs/at-before>).
//!
//! The storage engine is already Delta Lake, whose transaction log keeps every
//! version with its commit timestamp, so the emulator only has to map the clause
//! onto a version number and open that version. Nothing about the on-disk format
//! changes.

use std::sync::Arc;

use chrono::{DateTime, TimeZone, Utc};
use chrono_tz::Tz;
use datafusion::sql::sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Query, SetExpr, Statement, TableFactor,
    TableVersion, Value,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;
use deltalake::DeltaTableBuilder;
use url::Url;

use crate::catalog::SnowflakeTable;
use crate::engine::session::Session;
use crate::error::EmulatorError;

/// Which keyword introduced the clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    At,
    Before,
}

/// What the clause selects the point in time by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Anchor {
    /// `TIMESTAMP => <expr>`
    Timestamp(Expr),
    /// `OFFSET => <seconds expr>`
    Offset(Expr),
    /// `STATEMENT => '<statement id>'`
    Statement(String),
}

/// A parsed `AT(...)` / `BEFORE(...)` clause.
#[derive(Debug, Clone)]
pub struct Clause {
    pub mode: Mode,
    pub anchor: Anchor,
}

/// Parse `AT(TIMESTAMP => …)` / `BEFORE(STATEMENT => …)` and friends.
pub fn parse_clause(expr: &Expr) -> Result<Clause, EmulatorError> {
    let Expr::Function(function) = expr else {
        return Err(unsupported_clause());
    };
    let name = function
        .name
        .0
        .iter()
        .filter_map(|part| part.as_ident())
        .next_back()
        .map(|ident| ident.value.to_uppercase())
        .unwrap_or_default();
    let mode = match name.as_str() {
        // `END(...)` only appears in a `CHANGES` interval and reads like `AT`.
        "AT" | "END" => Mode::At,
        "BEFORE" => Mode::Before,
        _ => return Err(unsupported_clause()),
    };
    let FunctionArguments::List(list) = &function.args else {
        return Err(unsupported_clause());
    };
    // One anchor per clause: `AT(TIMESTAMP => x)`.
    for argument in &list.args {
        let FunctionArg::Named { name, arg, .. } = argument else {
            continue;
        };
        let FunctionArgExpr::Expr(value) = arg else {
            continue;
        };
        let anchor = match name.value.to_uppercase().as_str() {
            "TIMESTAMP" => Anchor::Timestamp(value.clone()),
            "OFFSET" => Anchor::Offset(value.clone()),
            "STATEMENT" => match string_literal(value) {
                Some(id) => Anchor::Statement(id),
                None => {
                    return Err(EmulatorError::Sql(
                        "AT/BEFORE(STATEMENT => …) requires a statement id string".to_string(),
                    ));
                }
            },
            other => {
                return Err(EmulatorError::Unsupported(format!(
                    "AT/BEFORE does not support the {other} selector"
                )));
            }
        };
        return Ok(Clause { mode, anchor });
    }
    Err(unsupported_clause())
}

fn unsupported_clause() -> EmulatorError {
    EmulatorError::Unsupported("AT/BEFORE expects TIMESTAMP, OFFSET or STATEMENT".to_string())
}

/// Parse the `AT | BEFORE (...)` text recovered from a `CREATE ... CLONE`
/// statement.
///
/// The clause is read back through the same grammar as a Time Travel `FROM`
/// clause, so both spellings share one parser.
pub fn parse_clone_clause(text: &str) -> Result<Clause, EmulatorError> {
    let sql = format!("SELECT * FROM __sf_clone_source {text}");
    let statements = Parser::parse_sql(&SnowflakeDialect {}, &sql)
        .map_err(|error| EmulatorError::Unsupported(format!("invalid CLONE clause: {error}")))?;
    let Some(Statement::Query(query)) = statements.first() else {
        return Err(unsupported_clause());
    };
    let expression = clone_version_expression(query).ok_or_else(unsupported_clause)?;
    parse_clause(&expression)
}

fn clone_version_expression(query: &Query) -> Option<Expr> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    match &select.from.first()?.relation {
        TableFactor::Table {
            version: Some(TableVersion::Function(expression)),
            ..
        } => Some(expression.clone()),
        _ => None,
    }
}

/// A string literal, however it was wrapped (`'…'`, `'…'::TIMESTAMP_NTZ`, or a
/// single-argument constructor such as `TO_TIMESTAMP_NTZ('…')`).
pub fn string_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => Some(text.clone()),
            _ => None,
        },
        Expr::TypedString(typed) => string_literal(&Expr::Value(typed.value.clone())),
        Expr::Cast { expr, .. } | Expr::Nested(expr) => string_literal(expr),
        Expr::Function(function) => {
            let FunctionArguments::List(list) = &function.args else {
                return None;
            };
            let first = list.args.first()?;
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) = first else {
                return None;
            };
            string_literal(value)
        }
        _ => None,
    }
}

fn integer_literal(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(text, _) => text.parse().ok(),
            _ => None,
        },
        Expr::UnaryOp { op, expr } => {
            let value = integer_literal(expr)?;
            match op {
                datafusion::sql::sqlparser::ast::UnaryOperator::Minus => Some(-value),
                datafusion::sql::sqlparser::ast::UnaryOperator::Plus => Some(value),
                _ => None,
            }
        }
        Expr::Nested(expr) | Expr::Cast { expr, .. } => integer_literal(expr),
        _ => None,
    }
}

/// Timestamp (milliseconds since the epoch) the clause points at.
pub fn anchor_timestamp(session: &Session, anchor: &Anchor) -> Result<i64, EmulatorError> {
    match anchor {
        Anchor::Timestamp(expr) => {
            let text = string_literal(expr).ok_or_else(|| {
                EmulatorError::Unsupported(
                    "AT/BEFORE(TIMESTAMP => …) needs a literal timestamp in this emulator"
                        .to_string(),
                )
            })?;
            parse_timestamp(session, &text)
        }
        Anchor::Offset(expr) => {
            let offset = integer_literal(expr).ok_or_else(|| {
                EmulatorError::Sql(
                    "AT/BEFORE(OFFSET => …) requires an integer number of seconds".to_string(),
                )
            })?;
            // Snowflake's OFFSET is a number of seconds relative to now.
            Ok(Utc::now().timestamp_millis() + offset.saturating_mul(1000))
        }
        Anchor::Statement(id) => {
            let created = session
                .recent_result(id)
                .map(|result| result.created_on)
                .ok_or_else(|| {
                    EmulatorError::Sql(format!(
                        "Statement {id} not found, or it did not run in this session"
                    ))
                })?;
            Ok(created)
        }
    }
}

/// Parse a Snowflake timestamp literal into milliseconds since the epoch.
///
/// Session timezone only matters for zone-less literals; Snowflake treats those
/// as the session timezone, which is what `session.timezone` holds.
fn parse_timestamp(session: &Session, text: &str) -> Result<i64, EmulatorError> {
    let text = text.trim();
    if let Ok(parsed) = DateTime::parse_from_rfc3339(text) {
        return Ok(parsed.timestamp_millis());
    }
    for format in [
        "%Y-%m-%d %H:%M:%S%.f %z",
        "%Y-%m-%dT%H:%M:%S%.f%z",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d",
    ] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(text, format) {
            let zone: Tz = session.timezone.parse().map_err(|_| {
                EmulatorError::Sql(format!("unknown timezone {}", session.timezone))
            })?;
            return zone
                .from_local_datetime(&naive)
                .single()
                .map(|datetime| datetime.timestamp_millis())
                .ok_or_else(|| {
                    EmulatorError::Sql(format!(
                        "timestamp '{text}' is not valid in timezone {}",
                        session.timezone
                    ))
                });
        }
        if let Ok(date) = chrono::NaiveDate::parse_from_str(text, format) {
            let zone: Tz = session.timezone.parse().map_err(|_| {
                EmulatorError::Sql(format!("unknown timezone {}", session.timezone))
            })?;
            let naive = date
                .and_hms_opt(0, 0, 0)
                .ok_or_else(|| EmulatorError::Sql("invalid date".to_string()))?;
            return Ok(zone
                .from_local_datetime(&naive)
                .single()
                .map(|datetime| datetime.timestamp_millis())
                .unwrap_or(0));
        }
    }
    Err(EmulatorError::Sql(format!(
        "cannot interpret '{text}' as a timestamp for Time Travel"
    )))
}

/// The latest Delta version committed at or before `timestamp`.
pub async fn version_at(table: &SnowflakeTable, timestamp: i64) -> Result<u64, EmulatorError> {
    let url = Url::from_file_path(table.path())
        .map_err(|_| EmulatorError::Sql("table path is not a file URL".to_string()))?;
    let datetime = Utc
        .timestamp_millis_opt(timestamp)
        .single()
        .ok_or_else(|| EmulatorError::Sql("invalid timestamp".to_string()))?;
    let delta = DeltaTableBuilder::from_url(url)
        .map_err(|error| EmulatorError::Sql(error.to_string()))?
        .with_timestamp(datetime)
        .load()
        .await
        .map_err(|error| {
            EmulatorError::Sql(format!(
                "Time Travel data is not available for this table: {error}"
            ))
        })?;
    let version = delta.version().ok_or_else(|| {
        EmulatorError::Sql("Time Travel data is not available for this table".to_string())
    })?;
    // Delta resolves a timestamp older than the first commit to the first
    // version; Snowflake fails the statement instead.
    if let Some(first) = table.first_version_timestamp().await?
        && timestamp < first
    {
        return Err(EmulatorError::Sql(
            "Time Travel data is not available for this table: the requested timestamp is older \
             than the table's first version"
                .to_string(),
        ));
    }
    Ok(version)
}

/// Refuse a version that has aged out of the table's retention window, matching
/// `at-before.md` ("If requested data is beyond the Time Travel retention
/// period, the statement fails").
pub async fn check_retention(table: &SnowflakeTable, version: u64) -> Result<(), EmulatorError> {
    let retention = table.retention();
    let Some(committed) = table.version_timestamp(version).await? else {
        return Ok(());
    };
    let age = Utc::now().timestamp_millis() - committed;
    if retention.num_seconds() == 0 {
        return Err(EmulatorError::Sql(
            "Time Travel is not supported for this table: its retention period is 0 seconds \
             (temporary and transient tables have no Time Travel history)"
                .to_string(),
        ));
    }
    if age > retention.num_milliseconds() {
        return Err(EmulatorError::Sql(format!(
            "Time Travel data for table has expired: version {version} was committed {} seconds \
             ago, the retention period is {} seconds",
            age / 1000,
            retention.num_seconds()
        )));
    }
    Ok(())
}

/// `CHANGES(...) AT(...) [END(...)]` as a view of the row-level changes between
/// two versions (<https://docs.snowflake.com/en/sql-reference/constructs/changes>).
///
/// The emulator has no primary keys (constraints are metadata only), so — as
/// Snowflake documents for a table without one — an update is reported as a
/// `DELETE` plus an `INSERT` with `_METADATA$ISUPDATE = FALSE`.
pub async fn changes_view(
    session: &Session,
    table: &SnowflakeTable,
    at: &Expr,
    end: Option<&Expr>,
) -> Result<Arc<dyn datafusion::datasource::TableProvider>, EmulatorError> {
    use datafusion::datasource::MemTable;

    let start_clause = parse_clause(at)?;
    let start_version = resolve_version(session, table, &start_clause).await?;
    let end_version = match end {
        Some(expression) => {
            let clause = parse_clause(expression)?;
            resolve_version(session, table, &clause).await?
        }
        None => table.current_version().await?,
    };
    if end_version < start_version {
        return Err(EmulatorError::Sql(format!(
            "CHANGES: END version {end_version} is older than AT version {start_version}"
        )));
    }
    let before = table.at_version(Some(start_version)).await?;
    let after = table.at_version(Some(end_version)).await?;
    // Columns as of the newer version; the diff is per row over all of them.
    let columns = after
        .columns()
        .iter()
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    if columns.is_empty() {
        return Err(EmulatorError::Sql(
            "CHANGES: table has no columns".to_string(),
        ));
    }
    let before_name = format!(
        "__sf_hidden_changes_before_{}",
        uuid::Uuid::new_v4().simple()
    );
    let after_name = format!(
        "__sf_hidden_changes_after_{}",
        uuid::Uuid::new_v4().simple()
    );
    let before_provider: Arc<dyn datafusion::datasource::TableProvider> = Arc::new(before);
    let after_provider: Arc<dyn datafusion::datasource::TableProvider> = Arc::new(after);
    session
        .context
        .register_table(before_name.as_str(), before_provider)?;
    session
        .context
        .register_table(after_name.as_str(), after_provider)?;
    let outcome = run_changes(session, &before_name, &after_name, &columns).await;
    let _ = session.context.deregister_table(before_name.as_str());
    let _ = session.context.deregister_table(after_name.as_str());
    let batches = outcome?;
    let schema = batches
        .first()
        .map(|batch| batch.schema())
        .ok_or_else(|| EmulatorError::Sql("CHANGES: no result schema".to_string()))?;
    let table = MemTable::try_new(schema, vec![batches])
        .map_err(|error| EmulatorError::Sql(error.to_string()))?;
    Ok(Arc::new(table))
}

async fn run_changes(
    session: &Session,
    before: &str,
    after: &str,
    columns: &[String],
) -> Result<Vec<datafusion::arrow::array::RecordBatch>, EmulatorError> {
    let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
    let row_id = format!(
        "md5(concat_ws('|', {}))",
        columns
            .iter()
            .map(|column| format!("coalesce(cast({} as varchar), '<null>')", quoted(column)))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let sql = format!(
        "SELECT *, 'INSERT' AS \"_METADATA$ACTION\", FALSE AS \"_METADATA$ISUPDATE\", \
         {row_id} AS \"_METADATA$ROW_ID\" \
         FROM (SELECT * FROM {after} EXCEPT ALL SELECT * FROM {before}) \
         UNION ALL \
         SELECT *, 'DELETE' AS \"_METADATA$ACTION\", FALSE AS \"_METADATA$ISUPDATE\", \
         {row_id} AS \"_METADATA$ROW_ID\" \
         FROM (SELECT * FROM {before} EXCEPT ALL SELECT * FROM {after})"
    );
    Ok(session.context.sql(&sql).await?.collect().await?)
}

/// The version a clause resolves to, including `BEFORE` stepping one back.
pub async fn resolve_version(
    session: &Session,
    table: &SnowflakeTable,
    clause: &Clause,
) -> Result<u64, EmulatorError> {
    let timestamp = anchor_timestamp(session, &clause.anchor)?;
    resolve_at(table, timestamp, clause.mode).await
}

/// Resolve an `AT`/`BEFORE` clause to the table (or pre-rebuild snapshot) and
/// version that held the data at that time.
///
/// A schema-changing `ALTER TABLE` archives the old table under the schema's
/// `.sf_history` directory; a point before the current table's first commit is
/// served from the newest snapshot that had started by then, with the schema
/// that snapshot carried.
pub async fn resolve_table(
    session: &Session,
    table: &SnowflakeTable,
    clause: &Clause,
) -> Result<(SnowflakeTable, u64), EmulatorError> {
    let timestamp = anchor_timestamp(session, &clause.anchor)?;
    let snapshots = crate::catalog::history_snapshots(table.path());
    let active_first = table.first_version_timestamp().await?;

    // Pick the segment (an archived snapshot, or the active table) that held
    // the data at the requested time.
    let (segment, index) = if active_first.is_some_and(|first| timestamp >= first) {
        (table.clone(), snapshots.len())
    } else {
        let mut found = None;
        for (index, (path, meta)) in snapshots.iter().enumerate().rev() {
            if !meta.first_millis.is_some_and(|first| first <= timestamp) {
                continue;
            }
            found = Some((load_history_snapshot(path).await?, index));
            break;
        }
        match found {
            Some(found) => found,
            None => {
                return Err(EmulatorError::Sql(
                    "Time Travel data is not available for this table: the requested timestamp is older than the table's first version"
                        .to_string(),
                ));
            }
        }
    };

    let version = version_at(&segment, timestamp).await?;
    // A rebuild's first two versions are its internal staging create (0) and the
    // copy (1); the user-visible state before them is the previous snapshot.
    // `Before` at those versions, and `At` inside the staging window, must cross
    // the rebuild boundary instead of exposing the staging table.
    let rebuilt = index > 0;
    let cross_boundary =
        rebuilt && version <= 1 && (matches!(clause.mode, Mode::Before) || version == 0);
    if cross_boundary
        && let Some((path, _)) = snapshots.get(index.saturating_sub(1))
        && index > 0
    {
        let previous = load_history_snapshot(path).await?;
        let last = previous.current_version().await?;
        check_retention(&previous, last).await?;
        return Ok((previous, last));
    }

    let version = match clause.mode {
        Mode::At => version,
        Mode::Before => version.checked_sub(1).ok_or_else(|| {
            EmulatorError::Sql(
                "BEFORE(...) points before the first version of this table".to_string(),
            )
        })?,
    };
    check_retention(&segment, version).await?;
    Ok((segment, version))
}

async fn load_history_snapshot(path: &std::path::Path) -> Result<SnowflakeTable, EmulatorError> {
    let Some((columns, properties)) = crate::catalog::read_table_sidecar(path) else {
        return Err(EmulatorError::Sql(
            "a Time Travel snapshot is missing its schema".to_string(),
        ));
    };
    SnowflakeTable::new(path.to_path_buf(), columns, properties).await
}

async fn resolve_at(
    table: &SnowflakeTable,
    timestamp: i64,
    mode: Mode,
) -> Result<u64, EmulatorError> {
    let version = version_at(table, timestamp).await?;
    let version = match mode {
        Mode::At => version,
        Mode::Before => version.checked_sub(1).ok_or_else(|| {
            EmulatorError::Sql(
                "BEFORE(...) points before the first version of this table".to_string(),
            )
        })?,
    };
    check_retention(table, version).await?;
    Ok(version)
}
