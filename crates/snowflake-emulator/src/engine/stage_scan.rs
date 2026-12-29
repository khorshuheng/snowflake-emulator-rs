//! Stage relations: `SELECT ... FROM @stage`, `COPY INTO ... FROM (SELECT ...)`.
//!
//! A stage reference is not a table DataFusion knows about, so every statement is
//! pre-processed before it is planned: each `@stage[/path]` in a `FROM` clause is
//! resolved, its files are loaded, and the reference is replaced by a temporary
//! in-memory table (`__sfemu_stage_N`). `$1`-style column references and
//! `METADATA$*` pseudo columns are rewritten to point at that table.

use super::ast_helpers::object_name_text;
use std::any::Any;
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session as DataFusionSession;
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::Expr as DfExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::sql::sqlparser::ast::{
    Expr, Ident, ObjectName, Statement, TableFactor, Value, VisitMut, VisitorMut,
};

use crate::catalog::{CatalogStore, ResolvedStage, StageFileFormat, StageFileType};
use crate::engine::session::Session;
use crate::engine::stage::{selected_files, stage_files};
use crate::engine::stage_file_format;
use crate::engine::stage_reader;
use crate::error::EmulatorError;

/// Pseudo column holding `METADATA$FILENAME`.
pub(crate) const METADATA_FILENAME: &str = "__sfemu_metadata_filename";
/// Pseudo column holding `METADATA$FILE_ROW_NUMBER`.
pub(crate) const METADATA_ROW_NUMBER: &str = "__sfemu_metadata_file_row_number";

/// Stage files loaded into memory, ready to be registered.
pub(crate) struct LoadedStage {
    pub columns: Vec<String>,
    pub variant_columns: Vec<String>,
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

impl std::fmt::Debug for LoadedStage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LoadedStage")
            .field("columns", &self.columns)
            .field(
                "rows",
                &self
                    .batches
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum::<usize>(),
            )
            .finish()
    }
}

/// A stage table registered in the session context.
///
/// Wrapping `MemTable` keeps the semi-structured column list available so that
/// `v:field` access on `$1` can be rewritten (DataFusion has no VARIANT type).
pub(crate) struct StageTableProvider {
    inner: MemTable,
    variant_columns: Vec<String>,
    /// The batches the inner table was built from, kept so a single row can be
    /// registered for a row-wise retry.
    batches: Vec<RecordBatch>,
}

impl std::fmt::Debug for StageTableProvider {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StageTableProvider")
            .field("variant_columns", &self.variant_columns)
            .finish()
    }
}

impl StageTableProvider {
    fn from_batches(
        schema: SchemaRef,
        variant_columns: Vec<String>,
        batches: Vec<RecordBatch>,
    ) -> Result<Self, DataFusionError> {
        let inner = MemTable::try_new(Arc::clone(&schema), vec![batches.clone()])?;
        Ok(Self {
            inner,
            variant_columns,
            batches,
        })
    }

    pub(crate) fn variant_columns(&self) -> &[String] {
        &self.variant_columns
    }

    pub(crate) fn row_count(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    /// A provider carrying only `row`, for retrying a query one source row at a
    /// time when `ON_ERROR` rejects a row instead of the statement.
    pub(crate) fn single_row(&self, row: usize) -> Option<StageTableProvider> {
        let mut offset = row;
        for batch in &self.batches {
            let rows = batch.num_rows();
            if offset < rows {
                return Self::from_batches(
                    self.inner.schema(),
                    self.variant_columns.clone(),
                    vec![batch.slice(offset, 1)],
                )
                .ok();
            }
            offset -= rows;
        }
        None
    }
}

#[async_trait]
impl TableProvider for StageTableProvider {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        state: &dyn DataFusionSession,
        projection: Option<&Vec<usize>>,
        filters: &[DfExpr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        self.inner.scan(state, projection, filters, limit).await
    }
}

/// Stage tables registered for one statement, removed after it finishes.
#[derive(Debug, Default)]
pub(crate) struct StageTables {
    names: Vec<String>,
}

impl StageTables {
    pub(crate) fn cleanup(self, session: &Session) {
        for name in self.names {
            let _ = session.context.deregister_table(name.as_str());
        }
    }

    pub(crate) fn names(&self) -> &[String] {
        &self.names
    }
}

/// Which `METADATA$*` columns the statement asks for.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct MetadataRequest {
    filename: bool,
    row_number: bool,
}

/// Resolve, load, and register every stage referenced by `statement`, then
/// rewrite the references to the registered table names.
///
/// `format_override` carries the `FILE_FORMAT` clause of an enclosing `COPY
/// INTO ... FROM (SELECT ...)`. A stage reference with its own `(FILE_FORMAT
/// => ...)` clause keeps it; one without falls back to the override before the
/// stage's stored default, matching Snowflake's resolution order.
pub(crate) async fn attach(
    catalog: &Arc<CatalogStore>,
    session: &Session,
    statement: &mut Statement,
    format_override: Option<&[stage_file_format::OptionPair]>,
) -> Result<StageTables, EmulatorError> {
    if !statement.to_string().contains('@') {
        return Ok(StageTables::default());
    }
    let references = collect_references(statement);
    if references.is_empty() {
        return Ok(StageTables::default());
    }
    let lowered = statement.to_string().to_ascii_lowercase();
    let metadata = MetadataRequest {
        filename: lowered.contains("metadata$filename"),
        row_number: lowered.contains("metadata$file_row_number"),
    };

    let mut tables = StageTables::default();
    let mut registered: HashMap<String, (String, Vec<String>)> = HashMap::new();
    // Statement order matters: `$n` refers to the first stage named.
    let mut order = Vec::with_capacity(references.len());
    for (index, (reference, options)) in references.into_iter().enumerate() {
        let outcome = match options {
            Ok(options) => {
                register_reference(
                    catalog,
                    session,
                    &reference,
                    &options,
                    format_override,
                    metadata,
                    index,
                    &mut tables,
                )
                .await
            }
            Err(error) => Err(error),
        };
        match outcome {
            Ok((name, columns)) => {
                order.push(reference.clone());
                registered.insert(reference, (name, columns));
            }
            Err(error) => {
                tables.cleanup(session);
                return Err(error);
            }
        }
    }

    rewrite_statement(statement, &registered, &order, metadata)?;
    Ok(tables)
}

async fn register_reference(
    catalog: &Arc<CatalogStore>,
    session: &Session,
    reference: &str,
    options: &[stage_file_format::OptionPair],
    format_override: Option<&[stage_file_format::OptionPair]>,
    metadata: MetadataRequest,
    index: usize,
    tables: &mut StageTables,
) -> Result<(String, Vec<String>), EmulatorError> {
    let stage = catalog
        .resolve_stage(&session.database, &session.schema, &session.user, reference)
        .await?;
    // `(FILE_FORMAT => 'name')` and `(FORMAT_NAME => 'name')` name a stored
    // format; `(FILE_FORMAT => (TYPE=CSV …))` is a group of inline options. Both
    // spellings reach the same resolution the `COPY INTO` clause uses.
    // A reference with no format clause of its own falls back to the enclosing
    // COPY INTO's FILE_FORMAT before the stage's stored default.
    let effective_options: &[stage_file_format::OptionPair] = if options.is_empty() {
        format_override.unwrap_or(options)
    } else {
        options
    };
    let (named, inline) = stage_file_format::take_named_format(effective_options.to_vec())?;
    let read = stage_file_format::read_format(
        catalog,
        session,
        &stage.file_format,
        stage.file_type_stated,
        named.as_deref(),
        &inline,
    )
    .await?;
    let mut format = read.format.clone();
    // A stage reference has no `FILES` list: the location, plus `PATTERN` when the
    // statement gave one, is what the extension is inferred from.
    let candidates = selected_files(&stage, None)?;
    if !read.type_stated
        && let Some(file_type) = stage_file_format::infer_file_type(&stage, &candidates)?
    {
        format.file_type = file_type;
    }
    let files = stage_files(&stage, &format)?;
    stage_file_format::check_named_format_files(&stage, &read, &candidates, &files)?;
    if files.is_empty() {
        // A stage path that does not exist at all is an error; an existing
        // stage without matching files reads as an empty relation, like
        // Snowflake.
        if !stage.directory.exists() {
            return Err(EmulatorError::Sql(format!(
                "No files found matching the stage path '{reference}'"
            )));
        }
        let name = format!("__sfemu_stage_{}", uuid::Uuid::new_v4().simple());
        let loaded = empty_stage(format.file_type, metadata);
        let provider = Arc::new(StageTableProvider::from_batches(
            Arc::clone(&loaded.schema),
            loaded.variant_columns.clone(),
            Vec::new(),
        )?);
        session.context.register_table(name.as_str(), provider)?;
        tables.names.push(name.clone());
        return Ok((name, loaded.columns));
    }
    let loaded = load_stage(session, &format, &files, metadata, &stage).await?;
    // A unique name cannot collide with a user table, which would otherwise
    // disable stage queries for the rest of the session.
    let _ = index;
    let name = format!("__sfemu_stage_{}", uuid::Uuid::new_v4().simple());
    let provider = Arc::new(StageTableProvider::from_batches(
        Arc::clone(&loaded.schema),
        loaded.variant_columns.clone(),
        loaded.batches.clone(),
    )?);
    session.context.register_table(name.as_str(), provider)?;
    tables.names.push(name.clone());
    Ok((name, loaded.columns))
}

/// Every stage reference in a statement with its option pairs, and the first
/// argument this module could not read.
///
/// *Every* argument is collected: reading only the first silently dropped a second
/// one (`(FILE_FORMAT => (TYPE=CSV), FIELD_DELIMITER => '|')` kept the type and
/// ignored the delimiter), which is a wrong answer rather than an error.
type ReferenceOptions = Result<Vec<stage_file_format::OptionPair>, EmulatorError>;

fn collect_references(statement: &Statement) -> Vec<(String, ReferenceOptions)> {
    struct Collector {
        found: Vec<(String, ReferenceOptions)>,
        error: Option<String>,
    }

    impl Collector {
        fn options(
            &mut self,
            args: &datafusion::sql::sqlparser::ast::TableFunctionArgs,
        ) -> ReferenceOptions {
            let mut pairs = Vec::new();
            for argument in &args.args {
                let datafusion::sql::sqlparser::ast::FunctionArg::Named {
                    name,
                    arg: datafusion::sql::sqlparser::ast::FunctionArgExpr::Expr(expression),
                    ..
                } = argument
                else {
                    return Err(EmulatorError::Unsupported(format!(
                        "stage argument {argument} is not implemented"
                    )));
                };
                if let Expr::Value(value) = expression {
                    // `(FORMAT_NAME => 'name')`, `(FIELD_DELIMITER => '|')`: a
                    // scalar argument is one option, whatever it is called.
                    pairs.push((
                        name.value.to_uppercase(),
                        crate::engine::sql_value_string(&value.value),
                    ));
                    continue;
                }
                pairs.extend(stage_file_format::option_pairs_from_expression(expression)?);
            }
            Ok(pairs)
        }
    }

    impl VisitorMut for Collector {
        type Break = ();

        fn post_visit_table_factor(
            &mut self,
            table_factor: &mut TableFactor,
        ) -> ControlFlow<Self::Break> {
            if let TableFactor::Table { name, args, .. } = table_factor {
                let text = object_name_text(name);
                if text.starts_with('@') && !self.found.iter().any(|(seen, _)| *seen == text) {
                    let options = match args.as_ref() {
                        Some(args) => self.options(args),
                        None => Ok(Vec::new()),
                    };
                    if let Err(error) = &options
                        && self.error.is_none()
                    {
                        self.error = Some(error.to_string());
                    }
                    self.found.push((text, options));
                }
            }
            ControlFlow::Continue(())
        }
    }

    let mut collector = Collector {
        found: Vec::new(),
        error: None,
    };
    let mut statement = statement.clone();
    let _ = statement.visit(&mut collector);
    collector.found
}

/// Replace stage references, `$n` column references, and metal data columns.
fn rewrite_statement(
    statement: &mut Statement,
    registered: &HashMap<String, (String, Vec<String>)>,
    order: &[String],
    metadata: MetadataRequest,
) -> Result<(), EmulatorError> {
    struct Rewriter<'a> {
        registered: &'a HashMap<String, (String, Vec<String>)>,
        metadata: MetadataRequest,
        /// Columns of the first stage, used for `$n` references.
        columns: Option<Vec<String>>,
        error: Option<EmulatorError>,
    }

    impl Rewriter<'_> {
        fn column_ident(&mut self, position: usize) -> Option<Ident> {
            let columns = self.columns.as_ref()?;
            match columns.get(position.saturating_sub(1)) {
                Some(name) => Some(Ident::with_quote('"', name.clone())),
                None => {
                    self.error = Some(EmulatorError::Sql(format!(
                        "column ${position} does not exist in the stage"
                    )));
                    None
                }
            }
        }
    }

    impl VisitorMut for Rewriter<'_> {
        type Break = ();

        fn post_visit_table_factor(
            &mut self,
            table_factor: &mut TableFactor,
        ) -> ControlFlow<Self::Break> {
            if let TableFactor::Table { name, args, .. } = table_factor {
                let text = object_name_text(name);
                if let Some((table, _)) = self.registered.get(&text) {
                    *name = ObjectName(vec![
                        datafusion::sql::sqlparser::ast::ObjectNamePart::Identifier(Ident::new(
                            table.clone(),
                        )),
                    ]);
                    *args = None;
                }
            }
            ControlFlow::Continue(())
        }

        fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
            match expression {
                Expr::Value(value) => {
                    if let Value::Placeholder(name) = &value.value
                        && let Some(position) = placeholder_position(name)
                        && let Some(ident) = self.column_ident(position)
                    {
                        *expression = Expr::Identifier(ident);
                    }
                }
                Expr::CompoundIdentifier(parts) => {
                    if let Some(last) = parts.last_mut()
                        && let Some(position) = placeholder_position(&last.value)
                    {
                        let replacement = self.column_ident(position);
                        if let Some(ident) = replacement {
                            *last = ident;
                        }
                    }
                }
                Expr::Identifier(ident) => {
                    if is_metadata_column(&ident.value, "metadata$filename")
                        && self.metadata.filename
                    {
                        *ident = Ident::with_quote('"', METADATA_FILENAME);
                    } else if is_metadata_column(&ident.value, "metadata$file_row_number")
                        && self.metadata.row_number
                    {
                        *ident = Ident::with_quote('"', METADATA_ROW_NUMBER);
                    }
                }
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }

    let columns = order
        .first()
        .and_then(|reference| registered.get(reference))
        .map(|(_, columns)| columns.clone());
    let mut rewriter = Rewriter {
        registered,
        metadata,
        columns,
        error: None,
    };
    let _ = statement.visit(&mut rewriter);
    match rewriter.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn placeholder_position(name: &str) -> Option<usize> {
    let rest = name.strip_prefix('$')?;
    if rest.is_empty() || !rest.chars().all(|character| character.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok().filter(|position| *position > 0)
}

fn is_metadata_column(name: &str, expected: &str) -> bool {
    name.eq_ignore_ascii_case(expected)
}

/// An empty stage reads as a relation with no rows: `$1` is the only column we
/// can name without files, which keeps `SELECT COUNT(*)` and `SELECT *` working.
fn empty_stage(file_type: StageFileType, metadata: MetadataRequest) -> LoadedStage {
    let mut fields = vec![Field::new("$1", DataType::Utf8, true)];
    let mut variant_columns = Vec::new();
    if file_type == StageFileType::Json {
        variant_columns.push("$1".to_string());
    }
    if metadata.filename {
        fields.push(Field::new(METADATA_FILENAME, DataType::Utf8, false));
    }
    if metadata.row_number {
        fields.push(Field::new(METADATA_ROW_NUMBER, DataType::Int64, false));
    }
    LoadedStage {
        columns: vec!["$1".to_string()],
        variant_columns,
        schema: Arc::new(Schema::new(fields)),
        batches: Vec::new(),
    }
}

/// Load every file of a stage into batches.
pub(crate) async fn load_stage(
    session: &Session,
    format: &StageFileFormat,
    files: &[(String, PathBuf)],
    metadata: MetadataRequest,
    stage: &ResolvedStage,
) -> Result<LoadedStage, EmulatorError> {
    let mut columns: Option<Vec<String>> = None;
    let mut variant_columns: Vec<String> = Vec::new();
    let mut batches: Vec<RecordBatch> = Vec::new();
    let mut parquet_schema: Option<(String, SchemaRef)> = None;
    for (relative, path) in files {
        // Every file is projected onto the first file's column names, so a
        // stage whose files have different CSV headers still has one schema.
        let names = columns.clone();
        let file_batches = match format.file_type {
            StageFileType::Parquet => {
                let (file_batches, file_schema) =
                    load_parquet_file(session, path, relative, metadata).await?;
                match &parquet_schema {
                    None => parquet_schema = Some((relative.clone(), file_schema)),
                    Some((first, expected)) if !same_fields(expected, &file_schema) => {
                        return Err(EmulatorError::Sql(format!(
                            "stage file '{relative}' has a different schema than '{first}': \
                             [{}] vs [{}]",
                            field_summary(&file_schema),
                            field_summary(expected)
                        )));
                    }
                    Some(_) => {}
                }
                file_batches
            }
            StageFileType::Csv | StageFileType::Json => {
                // Reading and parsing a staged file is synchronous work; keep it
                // off the runtime's worker threads.
                let path = path.clone();
                let format = format.clone();
                let relative = relative.clone();
                let names = names.clone();
                tokio::task::spawn_blocking(move || {
                    load_text_file(&path, &format, &relative, metadata, names.as_deref())
                })
                .await
                .map_err(|error| {
                    EmulatorError::Sql(format!("staged file read failed: {error}"))
                })??
            }
        };
        if file_batches.batches.is_empty() {
            continue;
        }
        match &columns {
            None => {
                columns = Some(file_batches.columns.clone());
                variant_columns = file_batches.variant_columns.clone();
            }
            Some(existing) => {
                if existing.len() != file_batches.columns.len() {
                    return Err(EmulatorError::Sql(format!(
                        "stage file '{}' has {} column(s) but '{}' has {}",
                        relative,
                        file_batches.columns.len(),
                        stage.reference.display_name(),
                        existing.len()
                    )));
                }
            }
        }
        batches.extend(file_batches.batches);
    }
    let Some(columns) = columns else {
        return Err(EmulatorError::Sql(format!(
            "No rows found in stage '{}'",
            stage.reference.display_name()
        )));
    };
    let Some(batch) = batches.first() else {
        return Err(EmulatorError::Sql(format!(
            "No rows found in stage '{}'",
            stage.reference.display_name()
        )));
    };
    Ok(LoadedStage {
        columns,
        variant_columns,
        schema: batch.schema(),
        batches,
    })
}

struct FileBatches {
    columns: Vec<String>,
    variant_columns: Vec<String>,
    batches: Vec<RecordBatch>,
}

fn load_text_file(
    path: &std::path::Path,
    format: &StageFileFormat,
    relative: &str,
    metadata: MetadataRequest,
    names: Option<&[String]>,
) -> Result<FileBatches, EmulatorError> {
    let file = stage_reader::load_file(path, format)?;
    let columns = match names {
        Some(names) => names.to_vec(),
        None => match &file.header {
            Some(header) if !header.is_empty() => header.clone(),
            _ => {
                let width = file.rows.first().map(Vec::len).unwrap_or(0);
                if width == 0 {
                    return Ok(FileBatches {
                        columns: Vec::new(),
                        variant_columns: Vec::new(),
                        batches: Vec::new(),
                    });
                }
                (1..=width).map(|index| format!("${index}")).collect()
            }
        },
    };
    let mut batch = stage_reader::text_batch(&columns, &file.rows)?;
    batch = append_metadata(&batch, relative, 0, metadata)?;
    let variant_columns = match format.file_type {
        StageFileType::Json => vec!["$1".to_string()],
        _ => Vec::new(),
    };
    Ok(FileBatches {
        columns,
        variant_columns,
        batches: vec![batch],
    })
}

async fn load_parquet_file(
    session: &Session,
    path: &std::path::Path,
    relative: &str,
    metadata: MetadataRequest,
) -> Result<(FileBatches, SchemaRef), EmulatorError> {
    let batches = stage_reader::parquet_batches(&session.context, path).await?;
    let columns = batches
        .first()
        .map(|batch| {
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let schema = batches
        .first()
        .map(RecordBatch::schema)
        .ok_or_else(|| EmulatorError::Sql(format!("staged file '{relative}' has no rows")))?;
    let mut output = Vec::with_capacity(batches.len());
    let mut row_offset = 0i64;
    for batch in &batches {
        output.push(append_metadata(batch, relative, row_offset, metadata)?);
        row_offset += batch.num_rows() as i64;
    }
    Ok((
        FileBatches {
            columns,
            variant_columns: Vec::new(),
            batches: output,
        },
        schema,
    ))
}

fn same_fields(left: &SchemaRef, right: &SchemaRef) -> bool {
    left.fields().len() == right.fields().len()
        && left
            .fields()
            .iter()
            .zip(right.fields())
            .all(|(left, right)| {
                left.name() == right.name() && left.data_type() == right.data_type()
            })
}

fn field_summary(schema: &SchemaRef) -> String {
    schema
        .fields()
        .iter()
        .map(|field| format!("{} {}", field.name(), field.data_type()))
        .collect::<Vec<_>>()
        .join(", ")
}

fn append_metadata(
    batch: &RecordBatch,
    file: &str,
    row_offset: i64,
    metadata: MetadataRequest,
) -> Result<RecordBatch, EmulatorError> {
    if !metadata.filename && !metadata.row_number {
        return Ok(batch.clone());
    }
    let mut fields = batch.schema().fields().to_vec();
    let mut arrays: Vec<ArrayRef> = batch.columns().to_vec();
    if metadata.filename {
        let names = vec![Some(file.to_string()); batch.num_rows()];
        let name = std::sync::Arc::new(StringArray::from(names));
        fields.push(Arc::new(Field::new(
            METADATA_FILENAME,
            DataType::Utf8,
            false,
        )));
        arrays.push(name as ArrayRef);
    }
    if metadata.row_number {
        let numbers = (1..=batch.num_rows() as i64)
            .map(|row| row + row_offset)
            .collect::<Vec<i64>>();
        let numbers = Arc::new(Int64Array::from(numbers));
        fields.push(Arc::new(Field::new(
            METADATA_ROW_NUMBER,
            DataType::Int64,
            false,
        )));
        arrays.push(numbers as ArrayRef);
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

/// Number of rows a registered stage table carries, when it is a stage table.
pub(crate) fn stage_row_count(provider: &Arc<dyn TableProvider>) -> Option<usize> {
    let provider = provider.as_ref() as &dyn Any;
    provider
        .downcast_ref::<StageTableProvider>()
        .map(StageTableProvider::row_count)
}

/// A one-row replacement for a registered stage table, for a row-wise retry.
pub(crate) fn stage_single_row(
    provider: &Arc<dyn TableProvider>,
    row: usize,
) -> Option<Arc<dyn TableProvider>> {
    let provider = provider.as_ref() as &dyn Any;
    let stage = provider.downcast_ref::<StageTableProvider>()?;
    Some(Arc::new(stage.single_row(row)?) as Arc<dyn TableProvider>)
}

/// Columns of a registered stage table that hold semi-structured values.
pub(crate) fn variant_columns(provider: &dyn TableProvider) -> Option<Vec<String>> {
    let provider = provider as &dyn Any;
    provider
        .downcast_ref::<StageTableProvider>()
        .map(|provider| provider.variant_columns().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn parse(sql: &str) -> Statement {
        Parser::parse_sql(&SnowflakeDialect {}, sql)
            .unwrap()
            .remove(0)
    }

    #[test]
    fn collects_stage_references_with_options() {
        let statement = parse("SELECT $1 FROM @s/or/2024 (FILE_FORMAT => (TYPE=JSON)) AS t");
        let references = collect_references(&statement);
        assert_eq!(references.len(), 1);
        assert_eq!(references[0].0, "@s/or/2024");
        let pairs = references[0].1.as_ref().expect("the options parse");
        assert_eq!(pairs, &vec![("TYPE".to_string(), "JSON".to_string())]);
    }

    /// Every argument is read, not only the first: a dropped second one is a
    /// wrong answer instead of an error.
    #[test]
    fn collects_every_option_argument_and_names_a_named_format() {
        let statement =
            parse("SELECT $1 FROM @s (FILE_FORMAT => (TYPE=CSV), FIELD_DELIMITER => '|') AS t");
        let references = collect_references(&statement);
        let pairs = references[0].1.as_ref().expect("the options parse");
        assert_eq!(
            pairs,
            &vec![
                ("TYPE".to_string(), "CSV".to_string()),
                ("FIELD_DELIMITER".to_string(), "|".to_string()),
            ]
        );

        let statement = parse("SELECT $1 FROM @s (FORMAT_NAME => 'stored_fmt') AS t");
        let references = collect_references(&statement);
        let pairs = references[0].1.as_ref().expect("the name parses");
        assert_eq!(
            pairs,
            &vec![("FORMAT_NAME".to_string(), "stored_fmt".to_string())]
        );

        // An argument that is not a file format option is rejected by the one
        // option table, by name, rather than dropped.
        let statement = parse("SELECT $1 FROM @s (PATTERN => 'x') AS t");
        let references = collect_references(&statement);
        let pairs = references[0].1.as_ref().expect("the argument is collected");
        let error = stage_file_format::take_named_format(pairs.clone())
            .and_then(|(_, inline)| {
                stage_file_format::apply_option_pairs(&StageFileFormat::default(), &inline)
            })
            .expect_err("PATTERN is not a file format option");
        assert!(error.to_string().contains("PATTERN"), "{error}");
    }

    #[test]
    fn ignores_non_stage_relations() {
        let statement = parse("SELECT 1 FROM t1 JOIN t2 ON t1.a = t2.a");
        assert!(collect_references(&statement).is_empty());
    }

    #[test]
    fn rewrites_dollar_columns_and_metadata() {
        let mut statement = parse("SELECT t.$1, metadata$filename FROM @s AS t WHERE $2 > 1");
        let mut registered = HashMap::new();
        registered.insert(
            "@s".to_string(),
            (
                "__sfemu_stage_0".to_string(),
                vec!["col_a".to_string(), "col_b".to_string()],
            ),
        );
        rewrite_statement(
            &mut statement,
            &registered,
            &["@s".to_string()],
            MetadataRequest {
                filename: true,
                row_number: false,
            },
        )
        .unwrap();
        let text = statement.to_string();
        assert!(text.contains("__sfemu_stage_0"), "{text}");
        assert!(text.contains("\"col_a\""), "{text}");
        assert!(text.contains("\"col_b\""), "{text}");
        assert!(text.contains(METADATA_FILENAME), "{text}");
        assert!(!text.contains("$1"), "{text}");
    }

    #[test]
    fn keeps_placeholders_without_a_stage() {
        let mut statement = parse("SELECT * FROM t WHERE a = $1");
        rewrite_statement(
            &mut statement,
            &HashMap::new(),
            &[],
            MetadataRequest::default(),
        )
        .unwrap();
        assert!(statement.to_string().contains("$1"));
    }
}
