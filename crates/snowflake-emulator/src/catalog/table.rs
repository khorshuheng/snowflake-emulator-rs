use std::collections::HashSet;
use std::fmt;
use std::num::NonZeroU64;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result as DfResult, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
    BinaryExpr, Cast, Expr, LogicalPlan, LogicalPlanBuilder, Operator, TableProviderFilterPushDown,
    TableType,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column as PhysicalColumn};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion::prelude::SessionContext;
use deltalake::protocol::SaveMode;
use deltalake::{DeltaTable, DeltaTableBuilder};
use futures::StreamExt;
use futures::future::BoxFuture;
use url::Url;

use crate::catalog::{ConstraintKind, TableProperties};
use crate::error::EmulatorError;
use crate::model::types::{DeclaredColumn, SnowflakeType};

/// Target size of one data file, for a write large enough to be split.
///
/// Compaction aims the same number, so a table settles at `bytes / this` files
/// rather than at one file per commit.
const TARGET_FILE_SIZE: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MappingKind {
    Plain,
    Time,
    TimestampTz { offset_index: usize },
}

#[derive(Debug, Clone)]
struct ColumnMapping {
    storage_index: usize,
    user_name: String,
    storage_name: String,
    user_type: DataType,
    storage_type: DataType,
    kind: MappingKind,
}

#[derive(Debug, Clone)]
struct HiddenField {
    name: String,
    storage_name: String,
    storage_index: usize,
}

#[derive(Debug, Clone)]
pub struct SnowflakeTable {
    path: PathBuf,
    columns: Vec<DeclaredColumn>,
    properties: TableProperties,
    planner_schema: SchemaRef,
    mappings: Vec<ColumnMapping>,
    hidden_fields: Vec<HiddenField>,
    visible_count: usize,
    /// Delta version this provider reads, or the newest one.
    version: Option<u64>,
    /// `CHECK` constraints that have to hold on every written row.
    checks: Vec<DeclaredCheck>,
}

/// A `CHECK` constraint kept as SQL text so the write path can plan it in a
/// session that has the emulator's functions registered.
#[derive(Debug, Clone)]
struct DeclaredCheck {
    name: String,
    sql: String,
    /// Columns the expression names, so an UPDATE only has to re-check the
    /// constraints whose inputs it actually changes.
    columns: Vec<String>,
}

impl SnowflakeTable {
    pub async fn new(
        path: PathBuf,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
    ) -> Result<Self, EmulatorError> {
        let storage_schema = match load_delta_schema(&path).await {
            Some(schema) => schema,
            None => Self::storage_schema_from_columns(&columns),
        };
        Self::build(path, columns, properties, storage_schema)
    }

    /// Build from a storage schema the caller already loaded, so table
    /// discovery does not open the same Delta table twice.
    pub fn with_storage_schema(
        path: PathBuf,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        storage_schema: SchemaRef,
    ) -> Result<Self, EmulatorError> {
        Self::build(path, columns, properties, storage_schema)
    }

    pub fn storage_schema_from_columns(columns: &[DeclaredColumn]) -> SchemaRef {
        Arc::new(Schema::new(
            columns
                .iter()
                .flat_map(DeclaredColumn::storage_fields)
                .collect::<Vec<_>>(),
        ))
    }

    /// Planner schema for a table that has not been created yet, so `CHECK`
    /// expressions can be validated before an `OR REPLACE` removes the old
    /// table.
    pub fn planner_schema_for_columns(
        columns: &[DeclaredColumn],
    ) -> Result<SchemaRef, EmulatorError> {
        let storage_schema = Self::storage_schema_from_columns(columns);
        compute_mappings(columns, &storage_schema).map(|(_, _, schema)| schema)
    }

    fn build(
        path: PathBuf,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        storage_schema: SchemaRef,
    ) -> Result<Self, EmulatorError> {
        let (mappings, hidden_fields, planner_schema) =
            compute_mappings(&columns, &storage_schema)?;
        let visible_count = mappings.len();
        let checks = declared_checks(&columns, &properties, &path);
        Ok(Self {
            path,
            columns,
            properties,
            planner_schema,
            mappings,
            hidden_fields,
            visible_count,
            checks,
            version: None,
        })
    }

    pub fn columns(&self) -> &[DeclaredColumn] {
        &self.columns
    }

    pub fn properties(&self) -> &TableProperties {
        &self.properties
    }

    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// Compile the declared `CHECK` constraints against the planner schema.
    async fn compiled_checks(
        &self,
        state: &dyn Session,
        only_columns: Option<&std::collections::HashSet<String>>,
    ) -> DfResult<Vec<(String, Arc<dyn PhysicalExpr>)>> {
        let selected = self
            .checks
            .iter()
            .filter(|check| match only_columns {
                Some(columns) => {
                    check.columns.is_empty()
                        || check.columns.iter().any(|column| columns.contains(column))
                }
                None => true,
            })
            .collect::<Vec<_>>();
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        let schema = DFSchema::try_from(Arc::clone(&self.planner_schema))?;
        // A throwaway context turns each expression back into a logical `Expr`;
        // the write session then compiles it, so no sqlparser-to-logical
        // translation has to be duplicated here.
        let context = check_context(state, &self.planner_schema)?;
        let mut compiled = Vec::with_capacity(selected.len());
        for check in selected {
            let dataframe = context
                .sql(&format!(
                    "SELECT ({}) AS ok FROM __sf_check_source",
                    check.sql
                ))
                .await?;
            let LogicalPlan::Projection(projection) = dataframe.logical_plan() else {
                return Err(DataFusionError::Internal(format!(
                    "CHECK constraint '{}' did not plan to a projection",
                    check.name
                )));
            };
            let expression = unqualify_columns(projection.expr[0].clone())?;
            compiled.push((
                check.name.clone(),
                state.create_physical_expr(expression, &schema)?,
            ));
        }
        Ok(compiled)
    }

    /// Compile one `CHECK` expression against this table's schema.
    ///
    /// Used by DDL so a non-boolean expression, an unknown column, or a function
    /// the engine cannot plan fails at creation instead of on every write.
    pub async fn validate_check_sql(
        &self,
        state: &dyn Session,
        name: &str,
        sql: &str,
    ) -> Result<(), EmulatorError> {
        Self::validate_check_sql_on_schema(state, &self.planner_schema, name, sql).await
    }

    /// Compile a `CHECK` against a planner schema (used before a table exists).
    pub async fn validate_check_sql_on_schema(
        state: &dyn Session,
        schema: &SchemaRef,
        name: &str,
        sql: &str,
    ) -> Result<(), EmulatorError> {
        let context = check_context(state, schema).map_err(EmulatorError::from)?;
        let dataframe = context
            .sql(&format!("SELECT ({sql}) AS ok FROM __sf_check_source"))
            .await
            .map_err(|error| {
                EmulatorError::Sql(format!("CHECK constraint '{name}' is invalid: {error}"))
            })?;
        let LogicalPlan::Projection(projection) = dataframe.logical_plan() else {
            return Err(EmulatorError::Sql(format!(
                "CHECK constraint '{name}' is invalid: the expression did not plan to a projection"
            )));
        };
        // A literal NULL is a boolean expression in Snowflake: the row passes.
        if !matches!(
            projection.schema.field(0).data_type(),
            DataType::Boolean | DataType::Null
        ) {
            return Err(EmulatorError::Sql(format!(
                "CHECK constraint '{name}' must be a boolean expression"
            )));
        }
        Ok(())
    }

    /// Compile the declared `CHECK` constraints and append a validation node to
    /// the write plan.
    async fn check_constraints(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let compiled = self.compiled_checks(state, None).await?;
        if compiled.is_empty() {
            return Ok(input);
        }
        Ok(Arc::new(CheckConstraintExec::new(input, compiled)))
    }

    /// Validate the rows an `UPDATE` is about to write.
    ///
    /// The changed rows are planned from the pre-update scan, with the
    /// assignments applied, and the same constraint nodes as `INSERT` run over
    /// the result.
    async fn validate_update(
        &self,
        state: &dyn Session,
        filters: &[Expr],
        assignments: &[(String, Expr)],
    ) -> DfResult<()> {
        // Only the columns this UPDATE writes can become NULL or violate a
        // CHECK; validating the rest is pure extra I/O on the hot path.
        let assigned = assignments
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<std::collections::HashSet<_>>();
        let required = self
            .columns
            .iter()
            .filter(|column| !column.nullable && assigned.contains(&column.name))
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        let checks = self.compiled_checks(state, Some(&assigned)).await?;
        if checks.is_empty() && required.is_empty() {
            return Ok(());
        }
        let provider: Arc<dyn TableProvider> = Arc::new(self.clone());
        let source = Arc::new(datafusion::datasource::DefaultTableSource::new(provider));
        let mut builder = LogicalPlanBuilder::scan("__sf_update_scan", source, None)?;
        for filter in filters {
            builder = builder.filter(filter.clone())?;
        }
        let mut projection = Vec::new();
        for column in &self.columns {
            let expression = assignments
                .iter()
                .find(|(name, _)| name == &column.name)
                .map(|(_, expression)| expression.clone())
                .unwrap_or_else(|| {
                    Expr::Column(datafusion::common::Column::from_name(&column.name))
                });
            projection.push(expression.alias(&column.name));
        }
        let plan = builder.project(projection)?.build()?;
        let mut physical = state.create_physical_plan(&plan).await?;
        if !checks.is_empty() {
            physical = Arc::new(CheckConstraintExec::new(physical, checks));
        }
        if !required.is_empty() {
            physical = Arc::new(NotNullCheckExec::new(physical, required));
        }
        let context = Arc::new(TaskContext::default());
        use futures::StreamExt;
        for partition in 0..physical.properties().partitioning.partition_count() {
            let mut stream = physical.execute(partition, Arc::clone(&context))?;
            while let Some(batch) = stream.next().await {
                let _ = batch?;
            }
        }
        Ok(())
    }

    pub fn visible_count(&self) -> usize {
        self.visible_count
    }

    pub fn hidden_field_names(&self) -> Vec<String> {
        self.hidden_fields
            .iter()
            .map(|hidden| hidden.name.clone())
            .collect()
    }

    pub async fn load_delta_table(&self) -> Result<DeltaTable, EmulatorError> {
        Ok((*self.load_delta().await?).clone())
    }

    /// Undo every commit after `version` by restoring that version.
    ///
    /// The restore is itself a commit, so the history keeps both the writes and
    /// their reversal. Restoring the version the table already has is a no-op.
    pub async fn restore_to(&self, version: u64) -> Result<(), EmulatorError> {
        let table = self.load_delta().await?;
        if table.version().unwrap_or(0) <= version {
            return Ok(());
        }
        let (restored, _metrics) = (*table)
            .clone()
            .restore()
            .with_version_to_restore(version)
            .await?;
        self.remember_after_write(restored);
        Ok(())
    }

    /// The Delta table this provider reads, newest snapshot first.
    ///
    /// The handle is shared through [`crate::catalog::snapshots`] rather than
    /// re-read, so the cost of a statement does not grow with the number of commits
    /// the table has taken.
    ///
    /// A historical version is never shared — the provider that reads one is built
    /// per Time Travel statement and its version never moves.
    async fn load_delta(&self) -> DfResult<Arc<DeltaTable>> {
        match self.version {
            None => crate::catalog::snapshots::current(&self.path)
                .await
                .map_err(DataFusionError::from),
            Some(version) => {
                let url = Url::from_file_path(&self.path).map_err(|_| {
                    DataFusionError::Plan(format!("cannot convert {:?} to a file URL", self.path))
                })?;
                let builder = DeltaTableBuilder::from_url(url).map_err(DataFusionError::from)?;
                let table = builder
                    .with_version(version)
                    .load()
                    .await
                    .map_err(DataFusionError::from)?;
                Ok(Arc::new(table))
            }
        }
    }

    /// Adopt the snapshot a write through this provider just produced.
    pub fn remember_after_write(&self, table: DeltaTable) {
        crate::catalog::snapshots::remember(&self.path, table);
    }

    /// Forget the snapshot for this table's directory, so the next statement
    /// reloads it.
    ///
    /// For a directory that changed under a provider that is still registered: a
    /// transaction commit publishes the staged copy over the table the provider
    /// was reading.
    pub fn forget_snapshot(&self) {
        crate::catalog::snapshots::forget(&self.path);
    }

    /// The Delta version this provider reads (`None` = the newest one).
    pub fn version(&self) -> Option<u64> {
        self.version
    }

    /// Same table, read at a historical version.
    ///
    /// The column mapping is rebuilt from that version's storage schema, so a
    /// column added later is absent from the result — the schema Snowflake
    /// returns for `AT`/`BEFORE` is the schema the table had then.
    pub async fn at_version(&self, version: Option<u64>) -> Result<Self, EmulatorError> {
        let mut probe = self.clone();
        probe.version = version;
        let delta = probe.load_delta().await?;
        let provider = delta.table_provider().build().await.map_err(|error| {
            EmulatorError::Sql(format!(
                "cannot read version {} of table: {error}",
                version.unwrap_or(0)
            ))
        })?;
        let storage_schema = provider.schema();
        let columns = self
            .columns
            .iter()
            .filter(|column| storage_schema.field_with_name(&column.name).is_ok())
            .cloned()
            .collect::<Vec<_>>();
        let mut table = SnowflakeTable::build(
            self.path.clone(),
            columns,
            self.properties.clone(),
            storage_schema,
        )?;
        table.version = version;
        Ok(table)
    }

    /// Version currently visible, which statement history records.
    pub async fn current_version(&self) -> Result<u64, EmulatorError> {
        Ok(self.load_delta().await?.version().unwrap_or(0))
    }

    /// Commit timestamp of a version, in milliseconds since the epoch.
    ///
    /// Delta streams commit history newest-first from the loaded version, so the
    /// entry for `version` is the one whose version number matches.
    pub async fn version_timestamp(&self, version: u64) -> Result<Option<i64>, EmulatorError> {
        let delta = self.load_delta().await?;
        let latest = delta.version().unwrap_or(0);
        if version > latest {
            return Ok(None);
        }
        let commits = commit_timestamps(&delta).await?;
        Ok(commits.get((latest - version) as usize).copied().flatten())
    }

    /// Commit timestamp of the table's first version.
    pub async fn first_version_timestamp(&self) -> Result<Option<i64>, EmulatorError> {
        let delta = self.load_delta().await?;
        let commits = commit_timestamps(&delta).await?;
        Ok(commits.last().copied().flatten())
    }

    /// Time travel retention window: the table's `DATA_RETENTION_TIME_IN_DAYS`,
    /// 0 for temporary/transient tables, otherwise Snowflake's one-day default.
    pub fn retention(&self) -> chrono::TimeDelta {
        let days =
            self.properties
                .data_retention_time_in_days
                .unwrap_or(match self.properties.kind {
                    crate::catalog::TableKind::Permanent => 1,
                    _ => 0,
                });
        chrono::TimeDelta::try_seconds((days.saturating_mul(24 * 60 * 60)) as i64)
            .unwrap_or_else(|| chrono::TimeDelta::try_seconds(0).expect("zero duration"))
    }

    /// Delete data files no longer referenced by a version inside the retention
    /// window, the way Snowflake expires Time Travel history.
    pub async fn vacuum(&self) -> Result<(), EmulatorError> {
        let delta = (*self.load_delta().await?).clone();
        self.vacuum_table(delta).await
    }

    /// Vacuum using a handle the caller already loaded.
    async fn vacuum_table(&self, delta: DeltaTable) -> Result<(), EmulatorError> {
        let retention = self.retention();
        let (table, _metrics) = delta
            .vacuum()
            .with_retention_period(retention)
            .await
            .map_err(|error| EmulatorError::Sql(format!("vacuum failed for table: {error}")))?;
        self.remember_after_write(table);
        Ok(())
    }

    /// Refresh the statistics sidecar after a write.
    ///
    /// `SHOW TABLES` and `INFORMATION_SCHEMA` read these, and deriving them on
    /// demand meant parsing a transaction log per table per query. Vacuuming is
    /// *not* done here: it lists the whole table directory, and paying that on
    /// every write is worse than paying it when Time Travel is actually used
    /// (`time_travel::check_retention`).
    pub async fn refresh_stats(&self) -> Result<(), EmulatorError> {
        let delta = self.load_delta().await?;
        self.refresh_stats_of(&delta);
        Ok(())
    }

    /// Refresh the statistics sidecar from a snapshot the caller already holds.
    fn refresh_stats_of(&self, delta: &DeltaTable) {
        if let Some(version) = delta.version()
            && let Some(stats) = crate::catalog::stats_from_table(delta)
        {
            crate::catalog::write_stats(self.path(), version, &stats);
        }
    }

    fn time_columns(&self) -> HashSet<String> {
        self.mappings
            .iter()
            .filter(|mapping| mapping.kind == MappingKind::Time)
            .map(|mapping| mapping.user_name.clone())
            .collect()
    }

    fn to_storage_expr(&self, expr: Expr, time_columns: &HashSet<String>) -> DfResult<Expr> {
        let transformed = expr.transform(|expr| match expr {
            Expr::Column(column) if time_columns.contains(&column.name) => Ok(Transformed::yes(
                Expr::Cast(Cast::new(Box::new(Expr::Column(column)), DataType::Int64)),
            )),
            Expr::Literal(value, metadata) => {
                if let Some(nanos) = time_literal_to_nanos(&value) {
                    Ok(Transformed::yes(Expr::Literal(
                        ScalarValue::Int64(Some(nanos)),
                        metadata,
                    )))
                } else {
                    Ok(Transformed::no(Expr::Literal(value, metadata)))
                }
            }
            other => Ok(Transformed::no(other)),
        })?;
        Ok(transformed.data)
    }

    /// Predicates the storage layer can prune with, in storage terms.
    ///
    /// A predicate made of columns, literals and comparisons is handed down: the
    /// Delta scan turns it into a statistics filter, so files and row groups that
    /// cannot match are never read. Anything else is dropped — the emulator
    /// rewrites SQL functions to its own UDFs (`sf_str_…`, `sf_dt_…`), which the
    /// storage layer cannot plan, and a predicate that fails to plan there would
    /// fail the statement that merely filtered on it.
    fn storage_filters(&self, filters: &[Expr]) -> Vec<Expr> {
        let time_columns = self.time_columns();
        filters
            .iter()
            .filter(|filter| is_storage_predicate(filter))
            .filter_map(|filter| {
                let expr = self.to_storage_names(filter.clone())?;
                self.to_storage_expr(expr, &time_columns).ok()
            })
            .collect()
    }

    /// Rename the planner's columns to the names the storage holds them under.
    fn to_storage_names(&self, expr: Expr) -> Option<Expr> {
        let transformed = expr
            .transform(|expr| {
                Ok(match expr {
                    Expr::Column(column) => {
                        let storage_name = self
                            .mappings
                            .iter()
                            .find(|mapping| mapping.user_name == column.name)
                            .map_or(column.name.clone(), |mapping| mapping.storage_name.clone());
                        Transformed::yes(Expr::Column(datafusion::common::Column::from_name(
                            storage_name,
                        )))
                    }
                    other => Transformed::no(other),
                })
            })
            .ok()?;
        Some(transformed.data)
    }

    fn planner_projection(&self, projection: Option<&Vec<usize>>) -> Vec<usize> {
        projection
            .cloned()
            .unwrap_or_else(|| (0..self.planner_schema.fields().len()).collect())
    }
}

fn time_literal_to_nanos(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::Time64Nanosecond(Some(value)) => Some(*value),
        ScalarValue::Time64Microsecond(Some(value)) => Some(value.saturating_mul(1_000)),
        ScalarValue::Time32Second(Some(value)) => {
            Some((*value as i64).saturating_mul(1_000_000_000))
        }
        ScalarValue::Time32Millisecond(Some(value)) => {
            Some((*value as i64).saturating_mul(1_000_000))
        }
        _ => None,
    }
}

fn time_assignment_expr(expr: Expr) -> DfResult<Expr> {
    if let Expr::Literal(ScalarValue::Utf8(Some(text)), metadata) = &expr
        && let Some(nanos) = parse_time_nanos(text)
    {
        return Ok(Expr::Literal(
            ScalarValue::Int64(Some(nanos)),
            metadata.clone(),
        ));
    }
    if let Expr::Literal(ScalarValue::Utf8(Some(_)), _) = &expr {
        return Ok(Expr::Cast(Cast::new(
            Box::new(expr),
            DataType::Time64(TimeUnit::Nanosecond),
        )));
    }
    // Literal Time64 values are converted to their Int64 nanosecond storage
    // representation by `to_storage_expr`; other expressions pass through
    // unchanged.
    Ok(expr)
}

/// The nanoseconds of a `TIME` text value: `HH:MM:SS` plus up to nine fraction
/// digits.
///
/// `value` is arbitrary text - a statement literal, a bind value, a `COPY INTO`
/// field - so the fraction is read as nine **characters**, never as nine bytes.
/// Slicing the string at byte 9 panicked the request whenever a multibyte
/// character straddled that offset (`'12:00:00.ééééé'`); fewer than nine
/// fraction characters are right-padded with zeroes, more are truncated. The
/// padded text is then parsed as an integer, so a non-digit fraction is still
/// "not a time" rather than an error.
/// The nanoseconds of a `TIME` text value: `HH:MM:SS` plus up to nine fraction
/// digits.
///
/// `value` is arbitrary text - a statement literal, a bind value, a `COPY INTO`
/// field - so the fraction is read as nine **characters**, never as nine bytes.
/// Slicing the string at byte 9 panicked the request whenever a multibyte
/// character straddled that offset (`'12:00:00.ééééé'`); fewer than nine
/// fraction characters are right-padded with zeroes, more are truncated. The
/// padded text is then parsed as an integer, so a non-digit fraction is still
/// "not a time" rather than an error.
///
/// A component outside the documented range (`00:00:00`..`23:59:59.999999999`)
/// is not a time either. Rejecting it here is also what keeps the arithmetic
/// below inside `i64`: with the components parsed as `i64` instead, a literal
/// such as `9223372036854775807:00:00` overflowed the multiply and panicked the
/// request.
pub(crate) fn parse_time_nanos(value: &str) -> Option<i64> {
    let (time, fraction) = value.split_once('.').unwrap_or((value, ""));
    let parts = time.split(':').collect::<Vec<_>>();
    if parts.len() != 3 {
        return None;
    }
    let hours = parts[0].parse::<u32>().ok()?;
    let minutes = parts[1].parse::<u32>().ok()?;
    let seconds = parts[2].parse::<u32>().ok()?;
    if hours > 23 || minutes > 59 || seconds > 59 {
        return None;
    }
    let nanos = fraction
        .chars()
        .chain(std::iter::repeat('0'))
        .take(9)
        .collect::<String>()
        .parse::<i64>()
        .ok()?;
    Some(
        (i64::from(hours) * 3600 + i64::from(minutes) * 60 + i64::from(seconds)) * 1_000_000_000
            + nanos,
    )
}

/// Commit timestamps, newest version first.
async fn commit_timestamps(delta: &DeltaTable) -> Result<Vec<Option<i64>>, EmulatorError> {
    let mut history = delta.history(None);
    let mut timestamps = Vec::new();
    while let Some(info) = futures::StreamExt::next(&mut history).await {
        timestamps.push(info?.timestamp);
    }
    Ok(timestamps)
}

async fn load_delta_schema(path: &std::path::Path) -> Option<SchemaRef> {
    let url = Url::from_file_path(path).ok()?;
    let table = DeltaTable::try_from_url(url).await.ok()?;
    let provider = table.table_provider().build().await.ok()?;
    Some(provider.schema())
}

/// Storage/planner mapping shared by `build` and the pre-creation `CHECK`
/// validation path.
fn compute_mappings(
    columns: &[DeclaredColumn],
    storage_schema: &SchemaRef,
) -> Result<(Vec<ColumnMapping>, Vec<HiddenField>, SchemaRef), EmulatorError> {
    let mut mappings = Vec::with_capacity(columns.len());
    let mut hidden_fields = Vec::new();
    for column in columns.iter() {
        let storage_index = storage_schema
            .fields()
            .iter()
            .position(|field| field.name() == &column.name)
            .ok_or_else(|| {
                EmulatorError::Sql(format!(
                    "column '{}' is missing from the Delta storage schema",
                    column.name
                ))
            })?;
        let storage_field = storage_schema.field(storage_index);
        let storage_type = storage_field.data_type().clone();
        let declared_type = column.snowflake_type.arrow_type();
        let (user_type, kind) = match &column.snowflake_type {
            SnowflakeType::Time { .. } => {
                if storage_type == DataType::Int64 {
                    (DataType::Time64(TimeUnit::Nanosecond), MappingKind::Time)
                } else {
                    (storage_type.clone(), MappingKind::Plain)
                }
            }
            SnowflakeType::TimestampTz { .. } => {
                let offset_name = column.hidden_offset_name();
                if let Some(offset_index) = storage_schema
                    .fields()
                    .iter()
                    .position(|field| field.name() == &offset_name)
                {
                    let offset_field = storage_schema.field(offset_index);
                    hidden_fields.push(HiddenField {
                        name: offset_name,
                        storage_name: offset_field.name().clone(),
                        storage_index: offset_index,
                    });
                    (declared_type, MappingKind::TimestampTz { offset_index })
                } else {
                    (declared_type, MappingKind::Plain)
                }
            }
            _ => (declared_type, MappingKind::Plain),
        };
        mappings.push(ColumnMapping {
            storage_index,
            user_name: column.name.clone(),
            storage_name: storage_field.name().clone(),
            user_type,
            storage_type,
            kind,
        });
    }
    let mut planner_fields = mappings
        .iter()
        .map(|mapping| Field::new(&mapping.user_name, mapping.user_type.clone(), true))
        .collect::<Vec<_>>();
    planner_fields.extend(
        hidden_fields
            .iter()
            .map(|hidden| Field::new(&hidden.name, DataType::Int32, true)),
    );
    Ok((
        mappings,
        hidden_fields,
        Arc::new(Schema::new(planner_fields)),
    ))
}

/// A throwaway planning context for `CHECK` expressions.
///
/// The write session's scalar functions are registered so expressions rewritten
/// to the engine's UDFs (`sf_str_left`, `sf_str_substr`, …) resolve; without
/// that a valid Snowflake check would fail in a fresh context.
fn check_context(state: &dyn Session, schema: &SchemaRef) -> DfResult<SessionContext> {
    let context = SessionContext::new();
    for udf in state.scalar_functions().values() {
        context.register_udf((**udf).clone());
    }
    context.register_batch(
        "__sf_check_source",
        RecordBatch::new_empty(Arc::clone(schema)),
    )?;
    Ok(context)
}

/// The `CHECK` constraints a table enforces, in declaration order.
///
/// Tables written before constraints were recorded keep them in the per-column
/// flags only, so those are used as a fallback.
fn declared_checks(
    columns: &[DeclaredColumn],
    properties: &TableProperties,
    path: &std::path::Path,
) -> Vec<DeclaredCheck> {
    let table = properties
        .display_name
        .clone()
        .or_else(|| {
            path.file_name()
                .map(|name| name.to_string_lossy().to_string())
        })
        .unwrap_or_default();
    let mut raw = Vec::new();
    for (index, constraint) in properties.constraints.iter().enumerate() {
        if constraint.kind != ConstraintKind::Check {
            continue;
        }
        let sql = constraint
            .enforced_sql
            .as_ref()
            .or(constraint.expression.as_ref());
        if let Some(sql) = sql {
            raw.push((
                constraint.resolved_name(&table, index),
                sql.clone(),
                constraint.columns.clone(),
            ));
        }
    }
    if raw.is_empty() {
        for column in columns {
            if let Some(expression) = &column.check_sql {
                raw.push((
                    format!(
                        "SYS_CONSTRAINT_{}_CHECK_{}",
                        table.to_uppercase(),
                        column.display_name()
                    ),
                    expression.clone(),
                    vec![column.name.clone()],
                ));
            }
        }
    }
    raw.into_iter()
        .map(|(name, sql, columns)| DeclaredCheck { name, sql, columns })
        .collect()
}

/// Drop table qualifiers from a planned expression so it binds against the
/// table's own planner schema.
fn unqualify_columns(expr: Expr) -> DfResult<Expr> {
    expr.transform_up(|expr| match expr {
        Expr::Column(mut column) => {
            column.relation = None;
            Ok(Transformed::yes(Expr::Column(column)))
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|transformed| transformed.data)
}

#[async_trait]
impl TableProvider for SnowflakeTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.planner_schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let table = self.load_delta().await?;
        table.update_datafusion_session(state)?;
        let provider = table.table_provider().build().await?;
        let planner_indices = self.planner_projection(projection);
        let mut storage_projection = Vec::with_capacity(planner_indices.len());
        for index in &planner_indices {
            if *index < self.visible_count {
                storage_projection.push(self.mappings[*index].storage_index);
            } else {
                let hidden = &self.hidden_fields[*index - self.visible_count];
                storage_projection.push(hidden.storage_index);
            }
        }
        // Predicates the storage layer can prune with are handed down; the rest
        // stay with DataFusion (it re-applies every one of them, because
        // `supports_filters_pushdown` reports them as inexact).
        let filters = self.storage_filters(filters);
        let scan = provider
            .scan(state, Some(&storage_projection), &filters, limit)
            .await?;
        let expressions = planner_indices
            .iter()
            .enumerate()
            .map(|(scan_index, planner_index)| {
                if *planner_index < self.visible_count {
                    let mapping = &self.mappings[*planner_index];
                    let column: Arc<dyn PhysicalExpr> =
                        Arc::new(PhysicalColumn::new(&mapping.storage_name, scan_index));
                    let expression: Arc<dyn PhysicalExpr> = match mapping.kind {
                        MappingKind::Time => Arc::new(CastExpr::new(
                            Arc::clone(&column),
                            mapping.user_type.clone(),
                            None,
                        )),
                        MappingKind::Plain => {
                            // The parquet reader can hand back a different
                            // physical string type (e.g. `Utf8View`) than the
                            // planner schema declares, which breaks comparisons.
                            let physical = scan.schema().field(scan_index).data_type().clone();
                            if physical == mapping.user_type {
                                column
                            } else {
                                Arc::new(CastExpr::new(column, mapping.user_type.clone(), None))
                            }
                        }
                        MappingKind::TimestampTz { .. } => column,
                    };
                    (expression, mapping.user_name.clone())
                } else {
                    let hidden = &self.hidden_fields[*planner_index - self.visible_count];
                    let column: Arc<dyn PhysicalExpr> =
                        Arc::new(PhysicalColumn::new(&hidden.storage_name, scan_index));
                    (column, hidden.name.clone())
                }
            })
            .collect::<Vec<_>>();
        Ok(Arc::new(ProjectionExec::try_new(expressions, scan)?))
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        // `CHECK` expressions are written against the planner's columns, so they
        // are compiled and evaluated before the storage projection.
        let input = self.check_constraints(state, input).await?;
        let expressions = self
            .mappings
            .iter()
            .enumerate()
            .map(|(index, mapping)| {
                let column: Arc<dyn PhysicalExpr> =
                    Arc::new(PhysicalColumn::new(&mapping.user_name, index));
                let expression: Arc<dyn PhysicalExpr> = if mapping.user_type != mapping.storage_type
                {
                    let user_cast: Arc<dyn PhysicalExpr> =
                        Arc::new(CastExpr::new(column, mapping.user_type.clone(), None));
                    Arc::new(CastExpr::new(user_cast, mapping.storage_type.clone(), None))
                } else {
                    column
                };
                (expression, mapping.storage_name.clone())
            })
            .chain(
                self.hidden_fields
                    .iter()
                    .enumerate()
                    .map(|(index, hidden)| {
                        let input_index = self.visible_count + index;
                        let column: Arc<dyn PhysicalExpr> =
                            Arc::new(PhysicalColumn::new(&hidden.name, input_index));
                        (column, hidden.storage_name.clone())
                    }),
            )
            .collect::<Vec<_>>();
        let projected = Arc::new(ProjectionExec::try_new(expressions, input)?);
        let required = self
            .columns
            .iter()
            .filter(|column| !column.nullable)
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        let projected: Arc<dyn ExecutionPlan> = if required.is_empty() {
            projected
        } else {
            Arc::new(NotNullCheckExec::new(projected, required))
        };
        // The value rewrites guard a `VARCHAR(n)` column on the expression they
        // can see; a wildcard source (`INSERT … SELECT *`) leaves the columns to
        // the planner, so the limit is also enforced on the write itself.
        let limits = self
            .mappings
            .iter()
            .zip(self.columns.iter())
            .filter_map(|(mapping, column)| match column.snowflake_type {
                crate::model::types::SnowflakeType::Text {
                    length: Some(length),
                } if length < crate::model::types::DEFAULT_VARCHAR_LENGTH => {
                    Some((mapping.storage_name.clone(), length))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        let projected: Arc<dyn ExecutionPlan> = if limits.is_empty() {
            projected
        } else {
            Arc::new(TextLengthCheckExec::new(projected, limits))
        };
        let save_mode = match insert_op {
            InsertOp::Append => SaveMode::Append,
            InsertOp::Overwrite => SaveMode::Overwrite,
            InsertOp::Replace => {
                return Err(DataFusionError::Plan(
                    "Replace operation is not supported for an emulator table".to_string(),
                ));
            }
        };
        // The rows are committed here instead of through the Delta data source's
        // sink, for two reasons that both show up as a per-statement cost that grew
        // with the table's commit count: the sink commits with
        // `CommitBuilder::default()`, which passes no commit properties, so the
        // post-commit hook that writes a checkpoint never runs; and it does not hand
        // back the new snapshot, so the provider had to reload the whole transaction
        // log to answer the next statement.
        //
        // The plan stays a *child* of the write node. Holding it inside a future
        // instead would hide it from DataFusion's distribution pass, and the input of
        // a write has to be coalesced: a `UNION DISTINCT` plans to a hash-partitioned
        // final aggregate whose partitions each hold their own groups, so reading it
        // partition by partition and concatenating writes one row per partition.
        Ok(Arc::new(DeltaWriteExec::new(
            projected,
            self.clone(),
            save_mode,
        )))
    }

    async fn delete_from(
        &self,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let table = (*self.load_delta().await?).clone();
        table.update_datafusion_session(state)?;
        let time_columns = self.time_columns();
        let filters = filters
            .into_iter()
            .map(|expr| self.to_storage_expr(expr, &time_columns))
            .collect::<DfResult<Vec<_>>>()?;
        let predicate = combine_filters(filters);
        let session = delta_session();
        let table_provider = self.clone();
        let future: BoxFuture<'static, DfResult<u64>> = Box::pin(async move {
            let mut builder = table.delete().with_session_state(session);
            if let Some(predicate) = predicate {
                builder = builder.with_predicate(predicate);
            }
            let (committed, metrics) = builder.await.map_err(DataFusionError::from)?;
            table_provider.remember_after_write(committed);
            Ok(metrics.num_deleted_rows.unwrap_or(0) as u64)
        });
        Ok(Arc::new(DeltaMutationExec::new(future)))
    }

    async fn update(
        &self,
        state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        // Validate the new row values before the Delta commit, so a constraint
        // violation leaves the table untouched.
        self.validate_update(state, &filters, &assignments).await?;
        let table = (*self.load_delta().await?).clone();
        table.update_datafusion_session(state)?;
        let time_columns = self.time_columns();
        let filters = filters
            .into_iter()
            .map(|expr| self.to_storage_expr(expr, &time_columns))
            .collect::<DfResult<Vec<_>>>()?;
        let predicate = combine_filters(filters);
        let assignments = assignments
            .into_iter()
            .map(|(name, expr)| {
                let expr = if time_columns.contains(&name) {
                    let expr = time_assignment_expr(expr)?;
                    Expr::Cast(Cast::new(Box::new(expr), DataType::Int64))
                } else {
                    self.to_storage_expr(expr, &time_columns)?
                };
                Ok((name, expr))
            })
            .collect::<DfResult<Vec<_>>>()?;
        let session = delta_session();
        let table_provider = self.clone();
        let future: BoxFuture<'static, DfResult<u64>> = Box::pin(async move {
            let mut builder = table.update().with_session_state(session);
            if let Some(predicate) = predicate {
                builder = builder.with_predicate(predicate);
            }
            for (column, expression) in assignments {
                // Delta parses a string key as a possibly-qualified name, which
                // splits a quoted column key containing a dot; pass the
                // unqualified `Column` directly.
                builder = builder.with_update(
                    datafusion::common::Column::new_unqualified(column),
                    expression,
                );
            }
            let (committed, metrics) = builder.await.map_err(DataFusionError::from)?;
            table_provider.remember_after_write(committed);
            Ok(metrics.num_updated_rows as u64)
        });
        Ok(Arc::new(DeltaMutationExec::new(future)))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        // The Delta scan prunes files and row groups from the statistics it keeps,
        // so a predicate made of columns, literals and comparisons is offered to
        // it. It is reported as inexact because DataFusion applies it as well — a
        // predicate the storage layer cannot use therefore costs nothing and is
        // never the only thing standing between a row and the result.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
}

/// Commit `batches` as new data files and adopt the snapshot it produced.
///
/// Committing here rather than through the Delta data source's sink is what makes
/// the commit properties apply: they are what makes the post-commit hook write a
/// checkpoint, and the checkpoint is what keeps a statement from replaying the
/// transaction log from its first version.
impl SnowflakeTable {
    async fn commit_batches(&self, batches: Vec<RecordBatch>, mode: SaveMode) -> DfResult<u64> {
        if batches.is_empty() {
            // A statement that wrote no rows commits nothing: an empty append would
            // move the table's version for a statement that changed nothing.
            // `INSERT OVERWRITE` is rewritten to `TRUNCATE` + `INSERT` before it
            // reaches the planner, so the only overwrite that can arrive empty still
            // has to remove what it replaced.
            if mode == SaveMode::Append {
                return Ok(0);
            }
            let table = (*self.load_delta().await?).clone();
            let (committed, _metrics) = table.delete().await?;
            self.refresh_stats_of(&committed);
            self.remember_after_write(committed);
            return Ok(0);
        }
        let written = batches
            .iter()
            .map(|batch| batch.num_rows() as u64)
            .sum::<u64>();
        let table = (*self.load_delta().await?).clone();
        let committed = table
            .write(batches)
            .with_save_mode(mode)
            .with_commit_properties(crate::catalog::commit_properties())
            .with_target_file_size(NonZeroU64::new(TARGET_FILE_SIZE))
            .await?;
        // The statistics sidecar describes the snapshot this write produced, so it
        // is refreshed from the handle rather than by loading the table again.
        self.refresh_stats_of(&committed);
        self.remember_after_write(committed);
        Ok(written)
    }
}

fn combine_filters(filters: Vec<Expr>) -> Option<Expr> {
    filters.into_iter().reduce(|left, right| {
        Expr::BinaryExpr(BinaryExpr {
            left: Box::new(left),
            op: Operator::And,
            right: Box::new(right),
        })
    })
}

/// Whether every node of `expr` is something the Delta scan can prune with.
///
/// A function call is not: the emulator rewrites Snowflake functions to its own
/// UDFs (`sf_str_…`, `sf_dt_…`, …), and handing one of those to the storage layer
/// would turn a filter it merely does not optimise into a statement that fails to
/// plan.
fn is_storage_predicate(expr: &Expr) -> bool {
    use datafusion::common::tree_node::TreeNodeRecursion;

    let mut plain = true;
    let _ = expr.apply(|node| {
        plain &= matches!(
            node,
            Expr::Column(_)
                | Expr::Literal(..)
                | Expr::BinaryExpr(_)
                | Expr::Not(_)
                | Expr::IsNull(_)
                | Expr::IsNotNull(_)
                | Expr::IsTrue(_)
                | Expr::IsFalse(_)
                | Expr::IsUnknown(_)
                | Expr::IsNotTrue(_)
                | Expr::IsNotFalse(_)
                | Expr::IsNotUnknown(_)
                | Expr::InList(_)
                | Expr::Between(_)
                | Expr::Cast(_)
                | Expr::TryCast(_)
                | Expr::Like(_)
                | Expr::SimilarTo(_)
        );
        Ok(TreeNodeRecursion::Continue)
    });
    plain
}

fn delta_session() -> Arc<dyn Session> {
    Arc::new(deltalake::delta_datafusion::create_session_state_with_spill_config(None, None))
}

/// Rejects a batch that carries a value longer than its declared `VARCHAR(n)`.
///
/// A wildcard source reaches the provider without any per-value expression to
/// guard, so the limit has to be checked here as well; the error is the same
/// `100078` the expression guard raises.
struct TextLengthCheckExec {
    input: Arc<dyn ExecutionPlan>,
    /// `(column, declared length)` pairs.
    limits: Vec<(String, u64)>,
    properties: Arc<PlanProperties>,
}

impl TextLengthCheckExec {
    fn new(input: Arc<dyn ExecutionPlan>, limits: Vec<(String, u64)>) -> Self {
        let schema = input.schema();
        let properties = PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(Arc::clone(&schema)),
            input.properties().partitioning.clone(),
            EmissionType::Incremental,
            input.properties().boundedness,
        );
        Self {
            input,
            limits,
            properties: Arc::new(properties),
        }
    }
}

impl ExecutionPlan for TextLengthCheckExec {
    fn name(&self) -> &str {
        "TextLengthCheckExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> DfResult<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> DfResult<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let input = children.pop().ok_or_else(|| {
            DataFusionError::Internal("TextLengthCheckExec needs one child".into())
        })?;
        Ok(Arc::new(TextLengthCheckExec::new(
            input,
            self.limits.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let limits = self.limits.clone();
        let stream = self.input.execute(partition, context)?;
        let schema = stream.schema();
        use futures::StreamExt;
        let checked = stream.map(move |batch| {
            let batch = batch?;
            for (name, limit) in &limits {
                let Some(column) = batch.column_by_name(name) else {
                    continue;
                };
                for text in text_values(column) {
                    if text.chars().count() as u64 > *limit {
                        let shown = text.chars().take(32).collect::<String>();
                        return Err(crate::error::EmulatorError::too_long_datafusion(&shown));
                    }
                }
            }
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, checked)))
    }
}

/// A string column's values, ignoring NULLs. A non-string column yields nothing.
fn text_values(column: &ArrayRef) -> Vec<String> {
    use datafusion::arrow::array::{LargeStringArray, StringArray, StringViewArray};
    let any = column.as_any();
    if let Some(values) = any.downcast_ref::<StringArray>() {
        return values.iter().flatten().map(str::to_string).collect();
    }
    if let Some(values) = any.downcast_ref::<StringViewArray>() {
        return values.iter().flatten().map(str::to_string).collect();
    }
    if let Some(values) = any.downcast_ref::<LargeStringArray>() {
        return values.iter().flatten().map(str::to_string).collect();
    }
    Vec::new()
}

/// Rejects batches that carry `NULL` in a `NOT NULL` column.
///
/// DataFusion and the Delta writer both accept `NULL`s for Arrow fields that are
/// marked non-nullable, so the check has to happen on the write path.
struct NotNullCheckExec {
    input: Arc<dyn ExecutionPlan>,
    required: Vec<String>,
    properties: Arc<PlanProperties>,
}

impl NotNullCheckExec {
    fn new(input: Arc<dyn ExecutionPlan>, required: Vec<String>) -> Self {
        let schema = input.schema();
        let properties = PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(Arc::clone(&schema)),
            input.properties().partitioning.clone(),
            EmissionType::Incremental,
            input.properties().boundedness,
        );
        Self {
            input,
            required,
            properties: Arc::new(properties),
        }
    }
}

impl fmt::Debug for TextLengthCheckExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("TextLengthCheckExec")
    }
}

impl DisplayAs for TextLengthCheckExec {
    fn fmt_as(&self, _type: DisplayFormatType, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "TextLengthCheckExec: {:?}", self.limits)
    }
}

impl fmt::Debug for NotNullCheckExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("NotNullCheckExec")
    }
}

impl DisplayAs for NotNullCheckExec {
    fn fmt_as(&self, _type: DisplayFormatType, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "NotNullCheckExec: {:?}", self.required)
    }
}

impl ExecutionPlan for NotNullCheckExec {
    fn name(&self) -> &str {
        "NotNullCheckExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> DfResult<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> DfResult<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let input = children
            .pop()
            .ok_or_else(|| DataFusionError::Internal("NotNullCheckExec needs one child".into()))?;
        Ok(Arc::new(NotNullCheckExec::new(
            input,
            self.required.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let required = self.required.clone();
        let stream = self.input.execute(partition, context)?;
        let schema = stream.schema();
        use futures::StreamExt;
        let checked = stream.map(move |batch| {
            let batch = batch?;
            for name in &required {
                let Some(column) = batch.column_by_name(name) else {
                    continue;
                };
                if column.null_count() > 0 {
                    return Err(DataFusionError::External(Box::new(
                        EmulatorError::NullInNonNullableColumn,
                    )));
                }
            }
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, checked)))
    }
}

/// Rejects batches where a `CHECK` constraint evaluates to `FALSE`.
///
/// A `NULL` result passes, as it does in Snowflake.
struct CheckConstraintExec {
    input: Arc<dyn ExecutionPlan>,
    checks: Vec<(String, Arc<dyn PhysicalExpr>)>,
    properties: Arc<PlanProperties>,
}

impl CheckConstraintExec {
    fn new(input: Arc<dyn ExecutionPlan>, checks: Vec<(String, Arc<dyn PhysicalExpr>)>) -> Self {
        let schema = input.schema();
        let properties = PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(Arc::clone(&schema)),
            input.properties().partitioning.clone(),
            EmissionType::Incremental,
            input.properties().boundedness,
        );
        Self {
            input,
            checks,
            properties: Arc::new(properties),
        }
    }
}

impl fmt::Debug for CheckConstraintExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CheckConstraintExec")
    }
}

impl DisplayAs for CheckConstraintExec {
    fn fmt_as(&self, _type: DisplayFormatType, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names = self
            .checks
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>();
        write!(formatter, "CheckConstraintExec: {names:?}")
    }
}

impl ExecutionPlan for CheckConstraintExec {
    fn name(&self) -> &str {
        "CheckConstraintExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> DfResult<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> DfResult<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let input = children.pop().ok_or_else(|| {
            DataFusionError::Internal("CheckConstraintExec needs one child".into())
        })?;
        Ok(Arc::new(CheckConstraintExec::new(
            input,
            self.checks.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let checks = self.checks.clone();
        let stream = self.input.execute(partition, context)?;
        let schema = stream.schema();
        use futures::StreamExt;
        let checked = stream.map(move |batch| {
            let batch = batch?;
            for (name, expression) in &checks {
                let value = expression.evaluate(&batch)?;
                let array = value.into_array(batch.num_rows())?;
                let Some(values) = array.as_any().downcast_ref::<BooleanArray>() else {
                    // A NULL-only expression (`CHECK (NULL)`) is a null boolean:
                    // every row passes.
                    if array.data_type() == &DataType::Null {
                        continue;
                    }
                    return Err(DataFusionError::Execution(format!(
                        "CHECK constraint '{name}' is not a boolean expression"
                    )));
                };
                if (0..values.len()).any(|row| values.is_valid(row) && !values.value(row)) {
                    return Err(DataFusionError::External(Box::new(
                        EmulatorError::CheckViolation(name.clone()),
                    )));
                }
            }
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, checked)))
    }
}

/// Commits the rows of its child plan, in one stream, as new data files.
///
/// The child stays a child so DataFusion enforces the distribution a write needs:
/// a single partition. Its partitions are not interchangeable — a `UNION DISTINCT`
/// plans to a hash-partitioned final aggregate whose partitions each hold their own
/// groups — so consuming them independently would commit one row per partition.
struct DeltaWriteExec {
    input: Arc<dyn ExecutionPlan>,
    table: SnowflakeTable,
    mode: SaveMode,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl DeltaWriteExec {
    fn new(input: Arc<dyn ExecutionPlan>, table: SnowflakeTable, mode: SaveMode) -> Self {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::UInt64,
            false,
        )]));
        let properties = PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Self {
            input,
            table,
            mode,
            schema,
            properties: Arc::new(properties),
        }
    }
}

impl fmt::Debug for DeltaWriteExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DeltaWriteExec")
    }
}

impl DisplayAs for DeltaWriteExec {
    fn fmt_as(&self, _type: DisplayFormatType, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DeltaWriteExec")
    }
}

impl ExecutionPlan for DeltaWriteExec {
    fn name(&self) -> &str {
        "DeltaWriteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn required_input_distribution(&self) -> Vec<datafusion::physical_plan::Distribution> {
        vec![datafusion::physical_plan::Distribution::SinglePartition]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> DfResult<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> DfResult<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let input = children.pop().ok_or_else(|| {
            DataFusionError::Internal("DeltaWriteExec needs one child".to_string())
        })?;
        Ok(Arc::new(DeltaWriteExec::new(
            input,
            self.table.clone(),
            self.mode,
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "DeltaWriteExec has one partition, asked for {partition}"
            )));
        }
        let mut stream = self.input.execute(0, context)?;
        let table = self.table.clone();
        let mode = self.mode;
        let schema = Arc::clone(&self.schema);
        let counted = async move {
            let mut batches = Vec::new();
            while let Some(batch) = stream.next().await {
                batches.push(batch?);
            }
            let written = table.commit_batches(batches, mode).await?;
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(UInt64Array::from(vec![written]))],
            )
            .map_err(DataFusionError::from)?;
            Ok::<RecordBatch, DataFusionError>(batch)
        };
        let batches = futures::stream::once(counted);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        )))
    }
}

struct DeltaMutationExec {
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    future: Mutex<Option<BoxFuture<'static, DfResult<u64>>>>,
}

impl DeltaMutationExec {
    fn new(future: BoxFuture<'static, DfResult<u64>>) -> Self {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::UInt64,
            false,
        )]));
        let properties = PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Self {
            schema,
            properties: Arc::new(properties),
            future: Mutex::new(Some(future)),
        }
    }
}

impl fmt::Debug for DeltaMutationExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DeltaMutationExec")
    }
}

impl DisplayAs for DeltaMutationExec {
    fn fmt_as(&self, _type: DisplayFormatType, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DeltaMutationExec")
    }
}

impl ExecutionPlan for DeltaMutationExec {
    fn name(&self) -> &str {
        "DeltaMutationExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> DfResult<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> DfResult<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let future = self
            .future
            .lock()
            .expect("mutation future lock is not poisoned")
            .take()
            .ok_or_else(|| {
                DataFusionError::Internal("DeltaMutationExec has already been executed".to_string())
            })?;
        let schema = Arc::clone(&self.schema);
        let output_schema = Arc::clone(&self.schema);
        let stream = futures::stream::once(async move {
            let count = future.await?;
            let batch = RecordBatch::try_new(
                output_schema,
                vec![Arc::new(UInt64Array::from(vec![count]))],
            )?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

#[cfg(test)]
mod tests {
    use super::parse_time_nanos;

    /// A TIME value reaches this parser as arbitrary text (a literal, a bind
    /// value, a `COPY INTO` field), so the fraction is sliced on char boundaries:
    /// a fixed byte index lands inside a multibyte character and ends the request.
    #[test]
    fn a_multibyte_fraction_is_not_a_time_instead_of_a_panic() {
        for not_a_time in [
            "12:00:00.ééééé",
            "12:00:00.é",
            "12:00:00.5é",
            "é:00:00",
            "12:00:'é':00",
        ] {
            assert_eq!(parse_time_nanos(not_a_time), None, "{not_a_time}");
        }
    }

    /// Snowflake documents that all TIME values lie in
    /// `00:00:00`..`23:59:59.999999999`. A component outside it is an error, not a
    /// value to renormalize (`99:99:99` would otherwise answer `04:40:39`, `12:00:-1`
    /// answered `11:59:59`), and a component that parses as `i64` but overflows
    /// the multiply panicked the request instead of answering "not a time".
    #[test]
    fn an_out_of_range_component_is_not_a_time_instead_of_a_panic() {
        for not_a_time in [
            "24:00:00",
            "00:60:00",
            "00:00:60",
            "99:99:99",
            "-1:00:00",
            "12:-1:00",
            "12:00:-1",
            "-9223372036854775808:00:00",
            "9223372036854775807:00:00",
            "4503599627370496:00:00",
            "12:9223372036854775807:00",
            "12:00:9223372036854775807",
        ] {
            assert_eq!(parse_time_nanos(not_a_time), None, "{not_a_time}");
        }
        // The documented edges are values, not errors.
        assert_eq!(
            parse_time_nanos("23:59:59.999999999"),
            Some(86_399 * 1_000_000_000 + 999_999_999)
        );
        assert_eq!(parse_time_nanos("00:00:00"), Some(0));
    }

    #[test]
    fn a_fraction_is_taken_by_character() {
        assert_eq!(
            parse_time_nanos("12:00:00.5"),
            Some(12 * 3600 * 1_000_000_000 + 500_000_000)
        );
        assert_eq!(
            parse_time_nanos("01:02:03.123456789987"),
            Some((3600 + 2 * 60 + 3) * 1_000_000_000 + 123_456_789),
            "only the first nine digits are nanoseconds"
        );
        assert_eq!(
            parse_time_nanos("00:00:00.000000000000001"),
            Some(0),
            "a fraction below a nanosecond is zero, not an error"
        );
        // Whole seconds keep working, with and without a trailing fraction.
        assert_eq!(parse_time_nanos("23:59:59"), Some(86_399 * 1_000_000_000));
    }
}
