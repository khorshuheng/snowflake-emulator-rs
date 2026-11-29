use std::collections::HashSet;
use std::fmt;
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
    BinaryExpr, Cast, Expr, LogicalPlan, LogicalPlanBuilder, Operator, TableType,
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
use deltalake::{DeltaTable, DeltaTableBuilder};
use futures::future::BoxFuture;
use url::Url;

use crate::catalog::{ConstraintKind, TableProperties};
use crate::error::EmulatorError;
use crate::model::types::{DeclaredColumn, SnowflakeType};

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
        // The stored expression names columns the way they are stored, so it is
        // planned against a folded copy of the planner schema and its references
        // are then renamed to the planner's spelling.
        let folded = fold_schema_names(&self.planner_schema);
        let context = check_context(state, &folded)?;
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
            let expression = rename_columns_to_planner(expression, &self.mappings)?;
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
        // The expression names columns as they are stored, while the schema handed
        // in carries the planner spelling; this only has to plan and be boolean, so
        // it is planned against a folded copy.
        let folded = fold_schema_names(schema);
        let context = check_context(state, &folded).map_err(EmulatorError::from)?;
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
        Ok(self.load_delta().await?)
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
        let (_table, _metrics) = table.restore().with_version_to_restore(version).await?;
        Ok(())
    }

    async fn load_delta(&self) -> DfResult<DeltaTable> {
        let url = Url::from_file_path(&self.path).map_err(|_| {
            DataFusionError::Plan(format!("cannot convert {:?} to a file URL", self.path))
        })?;
        let builder = DeltaTableBuilder::from_url(url).map_err(DataFusionError::from)?;
        let builder = match self.version {
            Some(version) => builder.with_version(version),
            None => builder,
        };
        builder.load().await.map_err(DataFusionError::from)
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
        let delta = self.load_delta().await?;
        self.vacuum_table(delta).await
    }

    /// Vacuum using a handle the caller already loaded.
    async fn vacuum_table(&self, delta: DeltaTable) -> Result<(), EmulatorError> {
        let retention = self.retention();
        delta
            .vacuum()
            .with_retention_period(retention)
            .await
            .map_err(|error| EmulatorError::Sql(format!("vacuum failed for table: {error}")))?;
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
        if let Some(stats) = crate::catalog::stats_from_table(&delta) {
            crate::catalog::write_stats(self.path(), &stats);
        }
        Ok(())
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
            // The name the planner sees and a reference must match: the spelling
            // the column was created under. The storage key stays `column.name`
            // (`storage_name` below), so a quoted `"MiXeD"` and an unquoted
            // `MIXED` are two columns rather than one.
            user_name: column.display_name(),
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

/// A copy of `schema` with every field name folded to the stored spelling.
///
/// A stored `CHECK` expression names its columns the way they are stored; the
/// planner schema carries the spelling each column was created under, so the two
/// have to be reconciled before the expression can be planned.
fn fold_schema_names(schema: &SchemaRef) -> SchemaRef {
    Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|field| {
                Field::new(
                    field.name().to_lowercase(),
                    field.data_type().clone(),
                    field.is_nullable(),
                )
            })
            .collect::<Vec<_>>(),
    ))
}

/// Rename a planned expression's columns from the stored spelling to the
/// planner's.
///
/// `CHECK` text names its columns the way they are stored; the planner schema
/// carries the spelling the column was created under.
fn rename_columns_to_planner(expr: Expr, mappings: &[ColumnMapping]) -> DfResult<Expr> {
    let renamed = expr.transform_up(|expr| match expr {
        Expr::Column(column) if column.relation.is_none() => {
            match mappings
                .iter()
                .find(|mapping| mapping.storage_name.to_lowercase() == column.name)
            {
                Some(mapping) => Ok(Transformed::yes(Expr::Column(
                    datafusion::common::Column::new_unqualified(&mapping.user_name),
                ))),
                None => Ok(Transformed::no(Expr::Column(column))),
            }
        }
        other => Ok(Transformed::no(other)),
    })?;
    Ok(renamed.data)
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
        _filters: &[Expr],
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
        let scan = provider
            .scan(state, Some(&storage_projection), &[], limit)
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
        let table = self.load_delta().await?;
        table.update_datafusion_session(state)?;
        let provider = table.table_provider().build().await?;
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
        provider.insert_into(state, projected, insert_op).await
    }

    async fn delete_from(
        &self,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let table = self.load_delta().await?;
        table.update_datafusion_session(state)?;
        let time_columns = self.time_columns();
        let filters = filters
            .into_iter()
            .map(|expr| self.to_storage_expr(expr, &time_columns))
            .collect::<DfResult<Vec<_>>>()?;
        let predicate = combine_filters(filters);
        let session = delta_session();
        let future: BoxFuture<'static, DfResult<u64>> = Box::pin(async move {
            let mut builder = table.delete().with_session_state(session);
            if let Some(predicate) = predicate {
                builder = builder.with_predicate(predicate);
            }
            let (_, metrics) = builder.await.map_err(DataFusionError::from)?;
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
        let table = self.load_delta().await?;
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
        let future: BoxFuture<'static, DfResult<u64>> = Box::pin(async move {
            let mut builder = table.update().with_session_state(session);
            if let Some(predicate) = predicate {
                builder = builder.with_predicate(predicate);
            }
            for (column, expression) in assignments {
                builder = builder.with_update(column, expression);
            }
            let (_, metrics) = builder.await.map_err(DataFusionError::from)?;
            Ok(metrics.num_updated_rows as u64)
        });
        Ok(Arc::new(DeltaMutationExec::new(future)))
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
