//! `COPY INTO`: loading staged files into a table, loading from a query, and
//! unloading to a stage location.
//!
//! Staged values are converted strictly: a value that does not fit the target
//! column fails the row (or the file, depending on `ON_ERROR`) instead of
//! silently becoming `NULL`.

use super::ast_helpers::{last_ident_key, object_name_text};
use super::select_rewrite::is_aggregate_name;
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::text_scan::matching_paren;
use chrono::{
    Datelike as _, NaiveDate, NaiveDateTime, NaiveTime, TimeZone as _, Timelike as _, Utc,
};
use chrono_tz::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, Date32Array, Int32Array, RecordBatch, StringArray, Time64NanosecondArray,
    TimestampMicrosecondArray,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options, concat_batches};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::error::DataFusionError;
use datafusion::sql::sqlparser::ast::helpers::key_value_options::{
    KeyValueOptionKind, KeyValueOptions,
};
use datafusion::sql::sqlparser::ast::{
    CopyIntoSnowflakeKind, Expr, GroupByExpr, Ident, ObjectName, Query, SetExpr, Statement,
    TableFactor, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;

use crate::catalog::{ResolvedStage, SnowflakeTable, StageFileFormat, StageFileType};
use crate::engine::session::Session;
use crate::engine::stage_file_format;
use crate::engine::stage_reader::{self, Compression};
use crate::engine::stage_scan;
use crate::engine::{Engine, ExecuteRequest, resolve_table_name, sql_value_string, string_result};
use crate::error::EmulatorError;
use crate::model::result::{QueryResult, StatementKind};
use crate::model::types::ResultColumn;
use crate::model::types::{DeclaredColumn, HIDDEN_OFFSET_PREFIX, SnowflakeType};

/// `COPY INTO ... FROM (SELECT ...)`, extracted from the statement text because
/// sqlparser only understands the simple `FROM @stage` form.
#[derive(Debug, Clone)]
pub(crate) struct CopyFromQuery {
    /// `COPY INTO <target> ...` with a placeholder source, so that the target,
    /// file format, and copy options come from the real parser.
    pub statement: Statement,
    /// The `(SELECT ...)` source.
    pub query: Statement,
}

/// Recognise `COPY INTO <target> FROM (SELECT ...) ...`.
///
/// Returns `None` for every other statement, including `COPY INTO t FROM @stage`
/// which sqlparser handles itself.
pub(crate) fn parse_copy_from_query(sql: &str) -> Result<Option<CopyFromQuery>, EmulatorError> {
    let stripped = crate::engine::stage::strip_leading_comments(sql).trim();
    let stripped = stripped.trim_end_matches(';').trim();
    let characters: Vec<char> = stripped.chars().collect();
    let head = characters.iter().take(9).collect::<String>().to_uppercase();
    if head != "COPY INTO" {
        return Ok(None);
    }
    let Some((from_start, from_end)) = find_top_level_word(&characters, "FROM") else {
        return Ok(None);
    };
    let before = characters[..from_start].iter().collect::<String>();
    let after = characters[from_end..].iter().collect::<String>();
    let after = after.trim_start();
    if !after.starts_with('(') {
        return Ok(None);
    }
    let inner_characters: Vec<char> = after.chars().collect();
    let Some(close) = matching_paren(&inner_characters, 0) else {
        return Ok(None);
    };
    let query_text: String = inner_characters[1..close].iter().collect();
    let tail: String = inner_characters[close + 1..].iter().collect();
    let query_head = query_text.trim_start().chars().take(6).collect::<String>();
    let query_head = query_head.to_uppercase();
    if !query_head.starts_with("SELECT") && !query_head.starts_with("WITH") {
        // A parenthesised column list or anything else: leave it to sqlparser.
        return Ok(None);
    }
    let wrapped = format!("{} FROM __sfemu_copy_src {}", before.trim(), tail.trim());
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, &wrapped)?;
    let Some(statement) = statements.pop() else {
        return Ok(None);
    };
    if !matches!(statement, Statement::CopyIntoSnowflake { .. }) {
        return Ok(None);
    }
    let mut query_statements = Parser::parse_sql(&SnowflakeDialect {}, &query_text)?;
    let Some(query) = query_statements.pop() else {
        return Err(EmulatorError::Sql(
            "COPY INTO source query is empty".to_string(),
        ));
    };
    if !matches!(query, Statement::Query(_)) {
        return Err(EmulatorError::Sql(
            "COPY INTO source must be a SELECT".to_string(),
        ));
    }
    Ok(Some(CopyFromQuery { statement, query }))
}

fn find_top_level_word(characters: &[char], word: &str) -> Option<(usize, usize)> {
    let target: Vec<char> = word.chars().collect();
    let mut index = 0;
    let mut depth = 0usize;
    let mut single = false;
    let mut double = false;
    while index < characters.len() {
        let character = characters[index];
        if single {
            if character == '\'' {
                if characters.get(index + 1) == Some(&'\'') {
                    index += 2;
                    continue;
                }
                single = false;
            }
            index += 1;
            continue;
        }
        if double {
            if character == '"' {
                double = false;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' => single = true,
            '"' => double = true,
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ => {}
        }
        if depth == 0
            && index + target.len() <= characters.len()
            && characters[index..index + target.len()]
                .iter()
                .collect::<String>()
                .eq_ignore_ascii_case(word)
            && (index == 0 || !is_word_character(characters[index - 1]))
            && characters
                .get(index + target.len())
                .is_none_or(|next| !is_word_character(*next))
        {
            return Some((index, index + target.len()));
        }
        index += 1;
    }
    None
}

fn is_word_character(character: char) -> bool {
    character.is_alphanumeric() || character == '_' || character == '$'
}

/// `ON_ERROR` policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnError {
    AbortStatement,
    Continue,
    SkipFile,
    SkipFileAfter { count: usize, percent: bool },
}

impl OnError {
    /// Snowflake defaults to `CONTINUE` for `COPY INTO <table>`.
    fn parse(options: &KeyValueOptions) -> Result<Self, EmulatorError> {
        let Some(value) = option_value(options, "ON_ERROR") else {
            return Ok(Self::Continue);
        };
        let upper = value.trim().to_uppercase();
        let upper = upper.trim_matches('\'');
        match upper {
            "ABORT_STATEMENT" => Ok(Self::AbortStatement),
            "CONTINUE" => Ok(Self::Continue),
            "SKIP_FILE" => Ok(Self::SkipFile),
            other => {
                let Some(rest) = other.strip_prefix("SKIP_FILE_") else {
                    return Err(EmulatorError::Sql(format!(
                        "invalid ON_ERROR value '{value}'"
                    )));
                };
                let (digits, percent) = match rest.strip_suffix('%') {
                    Some(digits) => (digits, true),
                    None => (rest, false),
                };
                let count = digits
                    .parse::<usize>()
                    .map_err(|_| EmulatorError::Sql(format!("invalid ON_ERROR value '{value}'")))?;
                Ok(Self::SkipFileAfter { count, percent })
            }
        }
    }

    fn error_limit(self) -> String {
        match self {
            Self::Continue => "-1".to_string(),
            Self::AbortStatement | Self::SkipFile => "0".to_string(),
            Self::SkipFileAfter { count, .. } => count.to_string(),
        }
    }

    /// Whether a file with `errors` rejected rows out of `parsed` must be
    /// dropped instead of partially loaded.
    fn skips_file(self, errors: usize, parsed: usize) -> bool {
        match self {
            Self::AbortStatement | Self::Continue => false,
            Self::SkipFile => errors > 0,
            Self::SkipFileAfter { count, percent } => {
                if errors == 0 {
                    return false;
                }
                if percent {
                    errors * 100 >= count * parsed.max(1)
                } else {
                    errors >= count
                }
            }
        }
    }
}

impl Engine {
    /// `COPY INTO <table> FROM @stage[/path]` and `COPY INTO <location>`.
    pub(crate) async fn copy_into(
        &self,
        session: &mut Session,
        statement: &Statement,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let Statement::CopyIntoSnowflake {
            kind,
            into,
            into_columns,
            from_obj,
            from_query,
            from_transformations,
            files,
            pattern,
            file_format,
            copy_options,
            partition,
            validation_mode,
            ..
        } = statement
        else {
            return Err(EmulatorError::Unsupported("expected COPY INTO".to_string()));
        };
        if partition.is_some() {
            return Err(EmulatorError::Unsupported(
                "COPY INTO ... PARTITION_BY is not implemented".to_string(),
            ));
        }
        if validation_mode.is_some() {
            return Err(EmulatorError::Unsupported(
                "COPY INTO ... VALIDATION_MODE is not implemented; no rows were loaded".to_string(),
            ));
        }
        match kind {
            CopyIntoSnowflakeKind::Table => {
                check_copy_options(
                    copy_options,
                    &[
                        "ON_ERROR",
                        "FILES",
                        "PATTERN",
                        "SIZE_LIMIT",
                        // Parsed into dedicated fields, accepted for tolerance.
                        "VALIDATION_MODE",
                    ],
                )?;
                if from_query.is_some() || from_transformations.is_some() {
                    return Err(EmulatorError::Unsupported(
                        "COPY INTO ... FROM (SELECT ...) is handled before parsing".to_string(),
                    ));
                }
                let from = from_obj.as_ref().ok_or_else(|| {
                    EmulatorError::Sql("COPY INTO requires a stage source".to_string())
                })?;
                self.copy_from_stage(
                    session,
                    into,
                    into_columns.as_deref(),
                    &object_name_text(from),
                    files,
                    pattern.as_ref(),
                    file_format,
                    copy_options,
                    request,
                )
                .await
            }
            CopyIntoSnowflakeKind::Location => {
                check_copy_options(
                    copy_options,
                    &["SINGLE", "OVERWRITE", "HEADER", "MAX_FILE_SIZE"],
                )?;
                let (names, rows) = match (from_query, from_obj) {
                    (Some(query), _) => {
                        self.unload_source_query(session, &Statement::Query(query.clone()))
                            .await?
                    }
                    (None, Some(source)) if object_name_text(source).starts_with('@') => {
                        return Err(EmulatorError::Unsupported(
                            "COPY INTO <location> requires a table or a query as its source"
                                .to_string(),
                        ));
                    }
                    (None, Some(source)) => {
                        let sql = format!("SELECT * FROM {}", object_name_text(source));
                        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, &sql)?;
                        let statement = statements.pop().ok_or_else(|| {
                            EmulatorError::Sql("COPY INTO source is empty".to_string())
                        })?;
                        self.unload_source_query(session, &statement).await?
                    }
                    (None, None) => {
                        return Err(EmulatorError::Sql(
                            "COPY INTO <location> requires a source".to_string(),
                        ));
                    }
                };
                self.unload(
                    session,
                    &object_name_text(into),
                    &names,
                    rows,
                    file_format,
                    copy_options,
                )
                .await
            }
        }
    }

    /// `COPY INTO <target> FROM (SELECT ...)`; the caller has already registered
    /// the stage tables the query reads.
    pub(crate) async fn copy_into_from_query(
        &self,
        session: &mut Session,
        copy: CopyFromQuery,
        stage_tables: &[String],
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let CopyFromQuery { statement, query } = copy;
        let Statement::CopyIntoSnowflake {
            kind,
            into,
            into_columns,
            file_format,
            copy_options,
            partition,
            ..
        } = &statement
        else {
            return Err(EmulatorError::Unsupported("expected COPY INTO".to_string()));
        };
        if partition.is_some() {
            return Err(EmulatorError::Unsupported(
                "COPY INTO ... PARTITION_BY is not implemented".to_string(),
            ));
        }
        let kind = *kind;
        match kind {
            CopyIntoSnowflakeKind::Table => {
                self.load_from_query(
                    session,
                    into,
                    into_columns.as_deref(),
                    file_format,
                    copy_options,
                    &query,
                    stage_tables,
                    request,
                )
                .await
            }
            CopyIntoSnowflakeKind::Location => {
                let (names, rows) = self.unload_source_query(session, &query).await?;
                self.unload(
                    session,
                    &object_name_text(into),
                    &names,
                    rows,
                    file_format,
                    copy_options,
                )
                .await
            }
        }
    }

    async fn copy_from_stage(
        &self,
        session: &mut Session,
        into: &ObjectName,
        into_columns: Option<&[Ident]>,
        stage_reference: &str,
        files: &Option<Vec<String>>,
        pattern: Option<&String>,
        file_format: &KeyValueOptions,
        copy_options: &KeyValueOptions,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let stage = self.resolve_stage(session, stage_reference).await?;
        let (named, inline) =
            stage_file_format::take_named_format(stage_file_format::option_pairs(file_format)?)?;
        let read = stage_file_format::read_format(
            &self.catalog,
            session,
            &stage.file_format,
            stage.file_type_stated,
            named.as_deref(),
            &inline,
        )
        .await?;
        let mut format = read.format.clone();
        // The resolution order's last step: with nothing stating a `TYPE`, the
        // files' extensions decide which reader loads them.
        let candidates = crate::engine::stage::stage_candidates(&stage, files.as_deref(), pattern)?;
        if !read.type_stated
            && let Some(file_type) = stage_file_format::infer_file_type(&stage, &candidates)?
        {
            format.file_type = file_type;
        }
        let (database, schema, table) = resolve_table_name(into, session)?;
        let provider = self
            .catalog
            .table_provider(&database, &schema, &table)
            .await?;
        let Some(snowflake_table) =
            (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
        else {
            return Err(EmulatorError::Unsupported(
                "COPY INTO a non-Delta table".to_string(),
            ));
        };
        let declared = snowflake_table.columns().to_vec();
        let planner_schema = provider.schema();
        let excluded = copy_excluded_columns(&declared, into_columns)?;
        let default_columns = default_columns_of(&excluded);
        let targets = copy_source_files(&stage, &format, files, pattern)?;
        stage_file_format::check_named_format_files(&stage, &read, &candidates, &targets)?;
        if targets.is_empty() {
            // An existing stage with no matching files loads nothing, as in
            // Snowflake; a path that does not exist is an error.
            if !stage.directory.exists() {
                return Err(EmulatorError::Sql(format!(
                    "No files found matching the stage location '{}'",
                    stage.reference.display_name()
                )));
            }
            return Ok(copy_report(Vec::new()));
        }
        let on_error = OnError::parse(copy_options)?;
        let size_limit = option_value(copy_options, "SIZE_LIMIT")
            .map(|value| {
                value
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| EmulatorError::Sql(format!("invalid SIZE_LIMIT value '{value}'")))
            })
            .transpose()?;
        let timezone = session.timezone.parse::<Tz>().unwrap_or(chrono_tz::UTC);

        let mut accepted: Vec<RecordBatch> = Vec::new();
        let mut report = Vec::new();
        let mut bytes_read = 0u64;
        for (relative, path) in &targets {
            // Snowflake stops loading once `SIZE_LIMIT` bytes were read.
            if size_limit.is_some_and(|limit| bytes_read >= limit) {
                break;
            }
            let display = crate::engine::stage::staged_display_name(&stage, relative);
            let batches = self.staged_batches(session, path, &format).await;
            let batches = match batches {
                Ok(batches) => batches,
                Err(error) => match on_error {
                    OnError::AbortStatement => return Err(error),
                    _ => {
                        report.push(FileReport::failed(display, error.to_string(), on_error));
                        continue;
                    }
                },
            };
            // A file whose shape does not fit is a file-level failure, not one
            // rejected row per line: Snowflake reports LOAD_FAILED and keeps
            // going under CONTINUE/SKIP_FILE.
            let expected_width = into_columns.map_or(declared.len(), <[Ident]>::len);
            if format.file_type != StageFileType::Parquet
                && format.error_on_column_count_mismatch
                && let Some(first) = batches.first()
                && first.num_columns() != expected_width
            {
                let error = EmulatorError::Sql(format!(
                    "Number of columns in file ({}) does not match the target ({expected_width})",
                    first.num_columns()
                ));
                if on_error == OnError::AbortStatement {
                    return Err(error);
                }
                report.push(FileReport::failed(display, error.to_string(), on_error));
                continue;
            }
            let mut outcome = FileOutcome::default();
            let mut file_batches: Vec<RecordBatch> = Vec::new();
            let mut needs_concat = false;
            for batch in &batches {
                match project_to_target(
                    batch,
                    &planner_schema,
                    &declared,
                    into_columns,
                    format.file_type,
                    &format,
                    timezone,
                ) {
                    Ok(projected) => {
                        outcome.parsed += batch.num_rows();
                        file_batches.push(projected);
                    }
                    Err(error) if on_error == OnError::AbortStatement => return Err(error),
                    Err(_) => {
                        // Retry row by row so the good rows still load.
                        needs_concat = true;
                        for row in 0..batch.num_rows() {
                            let single = batch.slice(row, 1);
                            match project_to_target(
                                &single,
                                &planner_schema,
                                &declared,
                                into_columns,
                                format.file_type,
                                &format,
                                timezone,
                            ) {
                                Ok(projected) => {
                                    outcome.parsed += 1;
                                    file_batches.push(projected);
                                }
                                Err(error) => {
                                    outcome.parsed += 1;
                                    outcome.errors.push(error.to_string());
                                }
                            }
                        }
                    }
                }
            }
            if needs_concat && !file_batches.is_empty() {
                let concatenated = concat_batches(&planner_schema, &file_batches)?;
                file_batches = vec![concatenated];
            }
            if outcome.first_error().is_some()
                && on_error.skips_file(outcome.errors.len(), outcome.parsed)
            {
                report.push(FileReport {
                    file: display,
                    status: "LOAD_FAILED".to_string(),
                    rows_parsed: outcome.parsed,
                    rows_loaded: 0,
                    errors_seen: outcome.errors.len(),
                    first_error: outcome.first_error().unwrap_or_default(),
                    error_limit: on_error.error_limit(),
                });
                continue;
            }
            let loaded = file_batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>();
            bytes_read += std::fs::metadata(path)
                .map(|metadata| metadata.len())
                .unwrap_or(0);
            accepted.extend(file_batches);
            report.push(FileReport {
                file: display,
                status: if outcome.errors.is_empty() {
                    "LOADED".to_string()
                } else {
                    "PARTIALLY_LOADED".to_string()
                },
                rows_parsed: outcome.parsed,
                rows_loaded: loaded,
                errors_seen: outcome.errors.len(),
                first_error: outcome.first_error().unwrap_or_default(),
                error_limit: on_error.error_limit(),
            });
        }

        if !accepted.is_empty() {
            self.insert_staged_batches(
                session,
                &database,
                &schema,
                &table,
                &planner_schema,
                &declared,
                &default_columns,
                accepted,
                request,
            )
            .await?;
        }
        Ok(copy_report(report))
    }

    async fn load_from_query(
        &self,
        session: &mut Session,
        into: &ObjectName,
        into_columns: Option<&[Ident]>,
        file_format: &KeyValueOptions,
        copy_options: &KeyValueOptions,
        query: &Statement,
        stage_tables: &[String],
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        // `file_format` is consumed by `stage_scan::attach` before this point: it
        // overrides the stage default when a stage reference in the query has no
        // format clause of its own. By the time the query runs, the staged files
        // are already parsed into batches, so there is nothing left to apply it to.
        let _ = file_format;
        let (database, schema, table) = resolve_table_name(into, session)?;
        let provider = self
            .catalog
            .table_provider(&database, &schema, &table)
            .await?;
        let Some(snowflake_table) =
            (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
        else {
            return Err(EmulatorError::Unsupported(
                "COPY INTO a non-Delta table".to_string(),
            ));
        };
        let declared = snowflake_table.columns().to_vec();
        let planner_schema = provider.schema();
        let timezone = session.timezone.parse::<Tz>().unwrap_or(chrono_tz::UTC);
        let excluded = copy_excluded_columns(&declared, into_columns)?;
        // A variant projection is canonical JSON text at this point, so the
        // per-column conversion below cannot tell a JSON null from the word
        // `null`. Convert the query's projection to the target types first.
        let targets: Vec<(usize, DeclaredColumn)> = match into_columns {
            Some(columns) => columns
                .iter()
                .enumerate()
                .filter_map(|(position, column)| {
                    declared
                        .iter()
                        .find(|declared| declared.name.eq_ignore_ascii_case(&column.value))
                        .map(|declared| (position, declared.clone()))
                })
                .collect(),
            None => declared
                .iter()
                .enumerate()
                .map(|(position, declared)| (position, declared.clone()))
                .collect(),
        };
        let mut query = query.clone();
        super::insert_rewrite::coerce_query_projection(self, session, &mut query, &targets).await?;
        let on_error = OnError::parse(copy_options)?;
        let default_columns = default_columns_of(&excluded);
        let mut parsed = 0usize;
        let mut batches = Vec::new();
        let mut errors = Vec::new();
        match self
            .execute_query(session, &query, StatementKind::Select, request)
            .await
        {
            Ok(result) => project_query_batches(
                &result.batches,
                &planner_schema,
                &declared,
                into_columns,
                timezone,
                on_error,
                &mut parsed,
                &mut batches,
                &mut errors,
            )?,
            Err(error) if on_error == OnError::AbortStatement => return Err(error),
            Err(error)
                if !row_level_query_error(&error)
                    || !row_local_stage_transform(&query, stage_tables) =>
            {
                return Err(error);
            }
            Err(error) => {
                // A row-level expression (a cast in the transform, a target
                // conversion pushed into the projection) fails the whole batch
                // in DataFusion. Retry one simple single-stage row at a time so
                // the good rows still load without changing query semantics.
                let stage_name = &stage_tables[0];
                let provider = session.context.table_provider(stage_name.as_str()).await?;
                let Some(rows) = stage_scan::stage_row_count(&provider) else {
                    return Err(error);
                };
                if rows == 0 {
                    return Err(error);
                }
                for row in 0..rows {
                    let Some(single) = stage_scan::stage_single_row(&provider, row) else {
                        return Err(error);
                    };
                    let _ = session.context.deregister_table(stage_name.as_str());
                    session
                        .context
                        .register_table(stage_name.as_str(), single)?;
                    match self
                        .execute_query(session, &query, StatementKind::Select, request)
                        .await
                    {
                        Ok(result) => project_query_batches(
                            &result.batches,
                            &planner_schema,
                            &declared,
                            into_columns,
                            timezone,
                            on_error,
                            &mut parsed,
                            &mut batches,
                            &mut errors,
                        )?,
                        Err(row_error) if on_error == OnError::AbortStatement => {
                            return Err(row_error);
                        }
                        Err(row_error) => {
                            parsed += 1;
                            errors.push(row_error.to_string());
                        }
                    }
                }
                let _ = session.context.deregister_table(stage_name.as_str());
                session
                    .context
                    .register_table(stage_name.as_str(), provider)?;
            }
        }
        let loaded = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let errors_seen = errors.len();
        let skipped = errors_seen > 0 && on_error.skips_file(errors_seen, parsed);
        if !skipped && !batches.is_empty() {
            self.insert_staged_batches(
                session,
                &database,
                &schema,
                &table,
                &planner_schema,
                &declared,
                &default_columns,
                batches,
                request,
            )
            .await?;
        }
        Ok(copy_report(vec![FileReport {
            file: String::new(),
            status: if skipped {
                "LOAD_FAILED".to_string()
            } else if errors_seen == 0 {
                "LOADED".to_string()
            } else {
                "PARTIALLY_LOADED".to_string()
            },
            rows_parsed: parsed,
            rows_loaded: if skipped { 0 } else { loaded },
            errors_seen,
            first_error: errors.first().cloned().unwrap_or_default(),
            error_limit: on_error.error_limit(),
        }]))
    }

    /// Rows to unload, already collected.
    async fn unload_source_query(
        &self,
        session: &mut Session,
        statement: &Statement,
    ) -> Result<(Vec<String>, Vec<RecordBatch>), EmulatorError> {
        let request = ExecuteRequest {
            sql: "",
            bindings: None,
            describe_only: false,
            multi_statement_count: None,
            timezone: None,
        };
        let result = self
            .execute_query(session, statement, StatementKind::Select, &request)
            .await?;
        let names = result
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect();
        let batches = result
            .batches
            .iter()
            .map(|batch| crate::service::encoding::decode_variant_batch(batch, &result.columns))
            .collect::<Result<Vec<_>, _>>()?;
        Ok((names, batches))
    }

    async fn unload(
        &self,
        session: &Session,
        target: &str,
        names: &[String],
        batches: Vec<RecordBatch>,
        file_format: &KeyValueOptions,
        copy_options: &KeyValueOptions,
    ) -> Result<QueryResult, EmulatorError> {
        let stage = self.resolve_stage(session, target).await?;
        let (named, inline) =
            stage_file_format::take_named_format(stage_file_format::option_pairs(file_format)?)?;
        let read = stage_file_format::read_format(
            &self.catalog,
            session,
            &stage.file_format,
            stage.file_type_stated,
            named.as_deref(),
            &inline,
        )
        .await?;
        let mut format = read.format;
        let single = option_bool(copy_options, "SINGLE")?.unwrap_or(false);
        let overwrite = option_bool(copy_options, "OVERWRITE")?.unwrap_or(false);
        let header = option_bool(copy_options, "HEADER")?.unwrap_or(true);
        let max_file_size = option_value(copy_options, "MAX_FILE_SIZE")
            .map(|value| value.trim().parse::<usize>())
            .transpose()
            .map_err(|_| EmulatorError::Sql("invalid MAX_FILE_SIZE value".to_string()))?;
        if copy_options
            .options
            .iter()
            .any(|option| option.option_name.eq_ignore_ascii_case("PARTITION_BY"))
        {
            return Err(EmulatorError::Unsupported(
                "COPY INTO ... PARTITION_BY is not implemented".to_string(),
            ));
        }
        if format.compression.is_none() && format.file_type != StageFileType::Parquet {
            // Snowflake gzips unloaded CSV and JSON by default.
            format.compression = Some("GZIP".to_string());
        }
        let columns = batches
            .first()
            .map(|batch| batch.schema())
            .ok_or_else(|| EmulatorError::Sql("COPY INTO unloaded no rows".to_string()))?;
        std::fs::create_dir_all(&stage.directory)?;

        let compression = if format.file_type == StageFileType::Parquet {
            Compression::None
        } else {
            Compression::declared(&format)?
        };
        // Parquet is written with one Arrow writer per file, so all batches go
        // into a single file instead of being concatenated as byte blobs.
        if format.file_type == StageFileType::Parquet {
            let name = "data_0_0_0.parquet".to_string();
            let path = stage.directory.join(&name);
            if path.exists() && !overwrite {
                return Err(EmulatorError::Sql(format!(
                    "File already exists: {name}; set OVERWRITE=TRUE to replace it"
                )));
            }
            let rows_written = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
            let path_inner = path.clone();
            let columns_inner = Arc::clone(&columns);
            let batches_inner = batches.clone();
            let size = tokio::task::spawn_blocking(move || -> Result<u64, EmulatorError> {
                let file = std::fs::File::create(&path_inner)?;
                let mut writer =
                    datafusion::parquet::arrow::ArrowWriter::try_new(file, columns_inner, None)
                        .map_err(parquet_error)?;
                for batch in &batches_inner {
                    writer.write(batch).map_err(parquet_error)?;
                }
                writer.close().map_err(parquet_error)?;
                Ok(std::fs::metadata(&path_inner)
                    .map(|metadata| metadata.len())
                    .unwrap_or(0))
            })
            .await
            .map_err(|error| EmulatorError::Sql(format!("unload failed: {error}")))??;
            let rows = vec![vec![
                format!("{}/{}", stage.reference.display_name(), name),
                size.to_string(),
                rows_written.to_string(),
                rows_written.to_string(),
            ]];
            return Ok(string_result(
                StatementKind::CopyInto,
                &["file", "size", "row_count", "row_parsed"],
                rows,
            ));
        }
        let plan = UnloadPlan {
            format: &format,
            header,
            names,
        };
        // CSV and JSON files are buffered so `MAX_FILE_SIZE` can split them; the
        // split happens on batch boundaries, so a file may exceed the limit by
        // one batch.
        let mut buffers: Vec<(Vec<u8>, usize)> = Vec::new();
        let mut buffer: Vec<u8> = Vec::new();
        let mut rows_in_file = 0usize;
        for batch in &batches {
            let mut encoded = plan.encode(batch, buffer.is_empty())?;
            if !single
                && max_file_size
                    .is_some_and(|limit| !buffer.is_empty() && buffer.len() + encoded.len() > limit)
            {
                buffers.push((std::mem::take(&mut buffer), rows_in_file));
                rows_in_file = 0;
                encoded = plan.encode(batch, true)?;
            }
            buffer.append(&mut encoded);
            rows_in_file += batch.num_rows();
        }
        if !buffer.is_empty() || buffers.is_empty() {
            buffers.push((buffer, rows_in_file));
        }
        let mut files = Vec::with_capacity(buffers.len());
        for (index, (contents, rows)) in buffers.into_iter().enumerate() {
            let (name, size) =
                write_unload_file(&stage, index, contents, compression, &format, overwrite).await?;
            files.push((
                format!("{}/{}", stage.reference.display_name(), name),
                size,
                rows,
            ));
        }
        Ok(unload_report(files))
    }

    /// Read one staged file into batches, honouring its format.
    async fn staged_batches(
        &self,
        session: &Session,
        path: &Path,
        format: &StageFileFormat,
    ) -> Result<Vec<RecordBatch>, EmulatorError> {
        if !path.is_file() {
            return Err(EmulatorError::Sql(format!(
                "Staged file '{path:?}' does not exist"
            )));
        }
        match format.file_type {
            StageFileType::Parquet => stage_reader::parquet_batches(&session.context, path).await,
            StageFileType::Csv | StageFileType::Json => {
                // Reading and parsing is blocking work; keep it off the runtime.
                let read_path = path.to_path_buf();
                let read_format = format.clone();
                let file = tokio::task::spawn_blocking(move || {
                    stage_reader::load_file(&read_path, &read_format)
                })
                .await
                .map_err(|error| {
                    EmulatorError::Sql(format!("staged file read failed: {error}"))
                })??;
                let names = match &file.header {
                    Some(header)
                        if format.file_type == StageFileType::Csv && !header.is_empty() =>
                    {
                        header.clone()
                    }
                    _ => {
                        let width = file.rows.first().map(Vec::len).unwrap_or(0);
                        if width == 0 {
                            return Ok(Vec::new());
                        }
                        (1..=width).map(|index| format!("${index}")).collect()
                    }
                };
                let batch = stage_reader::text_batch(&names, &file.rows)?;
                Ok(vec![batch])
            }
        }
    }

    async fn insert_staged_batches(
        &self,
        session: &mut Session,
        database: &str,
        schema: &str,
        table: &str,
        planner_schema: &SchemaRef,
        declared: &[DeclaredColumn],
        default_columns: &[DeclaredColumn],
        batches: Vec<RecordBatch>,
        request: &ExecuteRequest<'_>,
    ) -> Result<usize, EmulatorError> {
        let row_count = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let mut identity_starts = std::collections::HashMap::new();
        if row_count > 0 {
            for column in default_columns {
                if let Some(identity) = &column.identity {
                    let first = self
                        .reserve_identity_block(
                            session,
                            request,
                            database,
                            schema,
                            table,
                            column,
                            identity,
                            row_count as i64,
                        )
                        .await?;
                    identity_starts.insert(column.name.clone(), first);
                }
            }
        }
        let tmp = format!("__sfemu_copy_{}", uuid::Uuid::new_v4().simple());
        let memory =
            datafusion::datasource::MemTable::try_new(Arc::clone(planner_schema), vec![batches])?;
        session
            .context
            .register_table(tmp.as_str(), Arc::new(memory))?;
        if !default_columns.is_empty() {
            let filled = self
                .fill_copy_defaults(
                    session,
                    request,
                    &tmp,
                    planner_schema,
                    declared,
                    default_columns,
                    &identity_starts,
                )
                .await;
            let _ = session.context.deregister_table(tmp.as_str());
            let memory = datafusion::datasource::MemTable::try_new(
                Arc::clone(planner_schema),
                vec![filled?],
            )?;
            session
                .context
                .register_table(tmp.as_str(), Arc::new(memory))?;
        }
        let sql = format!(
            "INSERT INTO {} SELECT * FROM {}",
            // The parts are storage keys, so they are folded before they are
            // quoted: a quoted upper-cased key would name a different object.
            crate::model::ident::qualified_sql(&[
                &crate::catalog::normalize(database),
                &crate::catalog::normalize(schema),
                &crate::catalog::normalize(table),
            ]),
            tmp
        );
        let result = match session.context.sql(&sql).await {
            Ok(frame) => frame.collect().await,
            Err(error) => Err(error),
        };
        let _ = session.context.deregister_table(tmp.as_str());
        let batches = result?;
        Ok(batches
            .iter()
            .filter_map(|batch| batch.column_by_name("count"))
            .filter_map(|column| {
                column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            })
            .filter_map(|values| values.iter().flatten().next())
            .map(|count| count as usize)
            .sum())
    }

    /// Fill the declared `DEFAULT` of every column the COPY INTO column list
    /// left out.
    ///
    /// The projected batches already carry a typed `NULL` for those columns, so
    /// the defaults are evaluated by a query over the temporary copy of them:
    /// the query gives every default the same Snowflake rewrites, casts, and
    /// `TIMESTAMP_TZ` offset handling a plain `INSERT` gets.
    async fn fill_copy_defaults(
        &self,
        session: &mut Session,
        request: &ExecuteRequest<'_>,
        tmp: &str,
        planner_schema: &SchemaRef,
        declared: &[DeclaredColumn],
        default_columns: &[DeclaredColumn],
        identity_starts: &std::collections::HashMap<String, i64>,
    ) -> Result<Vec<RecordBatch>, EmulatorError> {
        let mut projections = Vec::with_capacity(declared.len() * 2);
        for column in declared {
            let is_omitted = default_columns
                .iter()
                .any(|default| default.name == column.name);
            let name = crate::model::ident::quoted_sql(&column.name);
            if is_omitted {
                let expression = match (&column.identity, identity_starts.get(&column.name)) {
                    (Some(identity), Some(first)) => {
                        format!("{first} + {} * (ROW_NUMBER() OVER () - 1)", identity.step)
                    }
                    (Some(_), None) => "NULL".to_string(),
                    (None, _) => column.default_sql.as_deref().unwrap_or("NULL").to_string(),
                };
                projections.push(format!(
                    "CAST(({expression}) AS {}) AS {name}",
                    column.snowflake_type.sql_type()
                ));
            } else {
                projections.push(format!("{name} AS {name}"));
            }
        }
        // The existing hidden offsets follow the visible columns: the date/time
        // rewrite appends its own `__sf_offset_#<position>` after these, and that
        // position counts the visible projection.
        for column in declared {
            if default_columns
                .iter()
                .any(|default| default.name == column.name)
            {
                continue;
            }
            if matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }) {
                let hidden = crate::model::ident::quoted_sql(&column.hidden_offset_name());
                projections.push(format!("{hidden} AS {hidden}"));
            }
        }
        let sql = format!("SELECT {} FROM {tmp}", projections.join(", "));
        let query_request = ExecuteRequest {
            sql: "",
            bindings: None,
            describe_only: false,
            multi_statement_count: None,
            timezone: request.timezone.clone(),
        };
        let statements = Parser::parse_sql(&SnowflakeDialect {}, &sql)?;
        let statement = statements.first().ok_or_else(|| {
            EmulatorError::Sql("COPY INTO default fill produced no statement".to_string())
        })?;
        let result = self
            .execute_query(session, statement, StatementKind::Select, &query_request)
            .await?;
        let result_batches = result.batches;
        let tz_offsets = result.tz_offsets;
        let rows = result_batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>();
        if rows == 0 {
            return Ok(vec![RecordBatch::new_empty(Arc::clone(planner_schema))]);
        }
        let combined = if result_batches.len() == 1 {
            result_batches[0].clone()
        } else {
            concat_batches(&result_batches[0].schema(), &result_batches)?
        };
        if combined.num_columns() != declared.len() {
            return Err(EmulatorError::Unsupported(format!(
                "COPY INTO default fill produced {} column(s) for {} target column(s)",
                combined.num_columns(),
                declared.len()
            )));
        }
        let mut arrays = Vec::with_capacity(planner_schema.fields().len());
        for field in planner_schema.fields() {
            if let Some(column_name) = field.name().strip_prefix(HIDDEN_OFFSET_PREFIX) {
                let index = declared
                    .iter()
                    .position(|column| column.name == column_name)
                    .ok_or_else(|| {
                        EmulatorError::Unsupported(format!(
                            "offset column '{column_name}' has no declared target"
                        ))
                    })?;
                let array = tz_offsets.get(&index).cloned().unwrap_or_else(|| {
                    datafusion::arrow::array::new_null_array(field.data_type(), rows)
                });
                let array = cast_or_error(&array, field.data_type(), field.name())?;
                arrays.push(array);
                continue;
            }
            let index = declared
                .iter()
                .position(|column| column.name == *field.name())
                .ok_or_else(|| {
                    EmulatorError::Unsupported(format!(
                        "target column '{}' is missing from the default fill",
                        field.name()
                    ))
                })?;
            let array = combined.column(index).clone();
            let array = cast_or_error(&array, field.data_type(), field.name())?;
            arrays.push(array);
        }
        Ok(vec![RecordBatch::try_new(
            Arc::clone(planner_schema),
            arrays,
        )?])
    }
}

/// Columns an explicit COPY INTO column list leaves out.
///
/// `sql-reference/sql/copy-into-table` says excluded columns take their default
/// value; live also evaluates an identity or `<sequence>.NEXTVAL` default per
/// loaded row.
fn copy_excluded_columns(
    declared: &[DeclaredColumn],
    into_columns: Option<&[Ident]>,
) -> Result<Vec<DeclaredColumn>, EmulatorError> {
    let Some(columns) = into_columns else {
        return Ok(Vec::new());
    };
    Ok(declared
        .iter()
        .filter(|column| {
            !columns
                .iter()
                .any(|listed| listed.value.eq_ignore_ascii_case(&column.name))
        })
        .cloned()
        .collect())
}

fn default_columns_of(excluded: &[DeclaredColumn]) -> Vec<DeclaredColumn> {
    excluded
        .iter()
        .filter(|column| column.default_sql.is_some() || column.identity.is_some())
        .cloned()
        .collect()
}

#[derive(Default)]
struct FileOutcome {
    parsed: usize,
    errors: Vec<String>,
}

impl FileOutcome {
    fn first_error(&self) -> Option<String> {
        self.errors.first().cloned()
    }
}

struct FileReport {
    file: String,
    status: String,
    rows_parsed: usize,
    rows_loaded: usize,
    errors_seen: usize,
    first_error: String,
    error_limit: String,
}

impl FileReport {
    fn failed(file: String, error: String, on_error: OnError) -> Self {
        Self {
            file,
            status: "LOAD_FAILED".to_string(),
            rows_parsed: 0,
            rows_loaded: 0,
            errors_seen: 1,
            first_error: error,
            error_limit: on_error.error_limit(),
        }
    }
}

fn copy_report(reports: Vec<FileReport>) -> QueryResult {
    let mut files = Vec::with_capacity(reports.len());
    let mut statuses = Vec::with_capacity(reports.len());
    let mut parsed = Vec::with_capacity(reports.len());
    let mut loaded = Vec::with_capacity(reports.len());
    let mut limits = Vec::with_capacity(reports.len());
    let mut errors_seen = Vec::with_capacity(reports.len());
    let mut first_errors = Vec::with_capacity(reports.len());
    for report in reports {
        files.push(Some(report.file));
        statuses.push(Some(report.status));
        parsed.push(Some(report.rows_parsed as i64));
        loaded.push(Some(report.rows_loaded as i64));
        limits.push(report.error_limit.parse::<i64>().ok());
        errors_seen.push(Some(report.errors_seen as i64));
        first_errors.push(Some(report.first_error));
    }
    let rows = files.len();
    typed_result(
        StatementKind::CopyInto,
        vec![
            (
                "file",
                DataType::Utf8,
                Arc::new(StringArray::from(files)) as ArrayRef,
            ),
            (
                "status",
                DataType::Utf8,
                Arc::new(StringArray::from(statuses)) as ArrayRef,
            ),
            (
                "rows_parsed",
                DataType::Int64,
                Arc::new(datafusion::arrow::array::Int64Array::from(parsed)) as ArrayRef,
            ),
            (
                "rows_loaded",
                DataType::Int64,
                Arc::new(datafusion::arrow::array::Int64Array::from(loaded)) as ArrayRef,
            ),
            (
                "error_limit",
                DataType::Int64,
                Arc::new(datafusion::arrow::array::Int64Array::from(limits)) as ArrayRef,
            ),
            (
                "errors_seen",
                DataType::Int64,
                Arc::new(datafusion::arrow::array::Int64Array::from(errors_seen)) as ArrayRef,
            ),
            (
                "first_error",
                DataType::Utf8,
                Arc::new(StringArray::from(first_errors)) as ArrayRef,
            ),
            (
                "first_error_line",
                DataType::Int64,
                datafusion::arrow::array::new_null_array(&DataType::Int64, rows),
            ),
            (
                "first_error_column_name",
                DataType::Utf8,
                datafusion::arrow::array::new_null_array(&DataType::Utf8, rows),
            ),
        ],
    )
}

/// Build a result batch with the wire types Snowflake reports.
fn typed_result(kind: StatementKind, columns: Vec<(&str, DataType, ArrayRef)>) -> QueryResult {
    let fields = columns
        .iter()
        .map(|(name, data_type, _)| Field::new(*name, data_type.clone(), true))
        .collect::<Vec<_>>();
    let arrays = columns
        .iter()
        .map(|(_, _, array)| Arc::clone(array))
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).expect("report batch is valid");
    let columns = columns
        .iter()
        // Snowflake's `COPY INTO` report uses lower-case column names, like
        // the `SHOW` family; a query result would upper-case them.
        .map(|(name, data_type, _)| ResultColumn::from_arrow_verbatim(name, data_type, true))
        .collect();
    QueryResult::new(uuid::Uuid::new_v4().to_string(), kind, columns, vec![batch])
}

fn option_value(options: &KeyValueOptions, name: &str) -> Option<String> {
    options
        .options
        .iter()
        .find(|option| option.option_name.eq_ignore_ascii_case(name))
        .and_then(|option| match &option.option_value {
            KeyValueOptionKind::Single(value) => Some(sql_value_string(&value.value)),
            KeyValueOptionKind::Multi(values) => {
                values.first().map(|value| sql_value_string(&value.value))
            }
            _ => None,
        })
}

fn option_bool(options: &KeyValueOptions, name: &str) -> Result<Option<bool>, EmulatorError> {
    let Some(value) = option_value(options, name) else {
        return Ok(None);
    };
    match value.trim().trim_matches('\'').to_uppercase().as_str() {
        "TRUE" | "T" | "1" | "YES" => Ok(Some(true)),
        "FALSE" | "F" | "0" | "NO" => Ok(Some(false)),
        other => Err(EmulatorError::Sql(format!(
            "invalid {name} value '{other}'"
        ))),
    }
}

/// Reject copy options the emulator would otherwise accept and ignore.
fn check_copy_options(options: &KeyValueOptions, allowed: &[&str]) -> Result<(), EmulatorError> {
    for option in &options.options {
        let name = option.option_name.to_uppercase();
        if !allowed.iter().any(|allowed| *allowed == name) {
            return Err(EmulatorError::Unsupported(format!(
                "COPY INTO option {name}"
            )));
        }
    }
    Ok(())
}

/// Staged files matched by `COPY INTO`: `FILES = (...)`, `PATTERN`, or the
/// whole stage.
fn copy_source_files(
    stage: &ResolvedStage,
    format: &StageFileFormat,
    files: &Option<Vec<String>>,
    pattern: Option<&String>,
) -> Result<Vec<(String, PathBuf)>, EmulatorError> {
    if let Some(names) = files {
        let mut files = Vec::with_capacity(names.len());
        for name in names {
            let relative = name.trim_matches('\'').trim_start_matches('/');
            let path = stage.directory.join(relative);
            if !path.is_file() {
                return Err(EmulatorError::Sql(format!(
                    "Staged file '{relative}' does not exist in stage '{}'",
                    stage.reference.display_name()
                )));
            }
            files.push((relative.to_string(), path));
        }
        return Ok(files);
    }
    if pattern.is_some() {
        let entries = crate::engine::stage::selected_files(stage, pattern.map(String::as_str))?;
        return Ok(entries
            .into_iter()
            .filter(|(name, _)| format.file_type.matches_file(name))
            .collect());
    }
    crate::engine::stage::stage_files(stage, format)
}

struct UnloadPlan<'a> {
    format: &'a StageFileFormat,
    header: bool,
    /// Snowflake-visible column names, used for CSV headers and JSON keys.
    names: &'a [String],
}

impl UnloadPlan<'_> {
    fn encode(&self, batch: &RecordBatch, with_header: bool) -> Result<Vec<u8>, EmulatorError> {
        match self.format.file_type {
            StageFileType::Csv => self.encode_csv(batch, with_header),
            StageFileType::Json => self.encode_json(batch),
            StageFileType::Parquet => Err(EmulatorError::Unsupported(
                "Parquet unload is written directly".to_string(),
            )),
        }
    }

    fn encode_csv(&self, batch: &RecordBatch, with_header: bool) -> Result<Vec<u8>, EmulatorError> {
        let mut output: Vec<u8> = Vec::new();
        {
            let mut builder = csv::WriterBuilder::new();
            builder
                .delimiter(self.format.delimiter() as u8)
                .quote_style(if self.format.enclosure().is_some() {
                    csv::QuoteStyle::Necessary
                } else {
                    csv::QuoteStyle::Never
                })
                .quote(self.format.enclosure().unwrap_or('"') as u8)
                .terminator(csv::Terminator::CRLF);
            let mut writer = builder.from_writer(&mut output);
            if self.header && with_header {
                writer
                    .write_record(self.names.iter().map(String::as_str))
                    .map_err(|error| EmulatorError::Sql(error.to_string()))?;
            }
            let null_value = self.format.null_if.first().cloned().unwrap_or_default();
            for row in 0..batch.num_rows() {
                let mut record = Vec::with_capacity(batch.num_columns());
                for column in 0..batch.num_columns() {
                    let is_null = batch.column(column).is_null(row);
                    if is_null {
                        record.push(null_value.clone());
                        continue;
                    }
                    let value = datafusion::arrow::util::display::array_value_to_string(
                        batch.column(column),
                        row,
                    )
                    .map_err(|error| EmulatorError::Sql(error.to_string()))?;
                    record.push(value);
                }
                writer
                    .write_record(&record)
                    .map_err(|error| EmulatorError::Sql(error.to_string()))?;
            }
            writer
                .flush()
                .map_err(|error| EmulatorError::Sql(error.to_string()))?;
        }
        Ok(output)
    }

    fn encode_json(&self, batch: &RecordBatch) -> Result<Vec<u8>, EmulatorError> {
        use std::io::Write as _;

        let mut output = Vec::new();
        for row in 0..batch.num_rows() {
            if batch.num_columns() == 1 {
                let value =
                    datafusion::arrow::util::display::array_value_to_string(batch.column(0), row)
                        .map_err(|error| EmulatorError::Sql(error.to_string()))?;
                writeln!(output, "{value}")?;
                continue;
            }
            let mut object = serde_json::Map::new();
            for column in 0..batch.num_columns() {
                let value = datafusion::arrow::util::display::array_value_to_string(
                    batch.column(column),
                    row,
                )
                .map_err(|error| EmulatorError::Sql(error.to_string()))?;
                let name = self
                    .names
                    .get(column)
                    .cloned()
                    .unwrap_or_else(|| batch.schema().field(column).name().clone());
                if batch.column(column).is_null(row) {
                    object.insert(name, serde_json::Value::Null);
                } else {
                    object.insert(name, serde_json::Value::String(value));
                }
            }
            writeln!(output, "{}", serde_json::Value::Object(object))?;
        }
        Ok(output)
    }
}

async fn write_unload_file(
    stage: &ResolvedStage,
    index: usize,
    contents: Vec<u8>,
    compression: Compression,
    format: &StageFileFormat,
    overwrite: bool,
) -> Result<(String, u64), EmulatorError> {
    let extension = match format.file_type {
        StageFileType::Parquet => "parquet".to_string(),
        StageFileType::Json => "json".to_string(),
        StageFileType::Csv => format
            .file_extension
            .clone()
            .unwrap_or_else(|| "csv".to_string()),
    };
    let name = format!("data_0_0_{index}.{extension}{}", compression.extension());
    let path = stage.directory.join(&name);
    if path.exists() && !overwrite {
        return Err(EmulatorError::Sql(format!(
            "File already exists: {name}; set OVERWRITE=TRUE to replace it"
        )));
    }
    // Compression and the write are blocking; keep them off the runtime.
    let size = tokio::task::spawn_blocking(move || -> Result<u64, EmulatorError> {
        let bytes = compress(&contents, compression)?;
        std::fs::write(&path, &bytes)?;
        Ok(bytes.len() as u64)
    })
    .await
    .map_err(|error| EmulatorError::Sql(format!("unload failed: {error}")))??;
    Ok((name, size))
}

fn compress(contents: &[u8], compression: Compression) -> Result<Vec<u8>, EmulatorError> {
    use std::io::Write as _;

    match compression {
        Compression::None => Ok(contents.to_vec()),
        Compression::Gzip => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(contents)?;
            Ok(encoder.finish()?)
        }
        Compression::Bzip2 => {
            let mut encoder =
                bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::default());
            encoder.write_all(contents)?;
            Ok(encoder.finish()?)
        }
        Compression::Zstd => Ok(zstd::stream::encode_all(contents, 0)?),
        Compression::Brotli => {
            let mut output = Vec::new();
            let mut encoder = brotli::CompressorWriter::new(&mut output, 8192, 5, 22);
            encoder.write_all(contents)?;
            drop(encoder);
            Ok(output)
        }
        Compression::Deflate => {
            let mut encoder =
                flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(contents)?;
            Ok(encoder.finish()?)
        }
        Compression::RawDeflate => {
            let mut encoder =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(contents)?;
            Ok(encoder.finish()?)
        }
    }
}

/// Build a batch matching the target table's planner schema.
fn project_to_target(
    batch: &RecordBatch,
    planner_schema: &SchemaRef,
    declared: &[DeclaredColumn],
    into_columns: Option<&[Ident]>,
    file_type: StageFileType,
    format: &StageFileFormat,
    timezone: Tz,
) -> Result<RecordBatch, EmulatorError> {
    let schema = batch.schema();
    let source_fields = schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<Field>>();
    let sources = column_sources(
        declared,
        into_columns,
        &source_fields,
        file_type,
        format.error_on_column_count_mismatch,
    )?;
    project_with_sources(batch, planner_schema, declared, &sources, format, timezone)
}

/// Whether a query execution error can be a single rejected row rather than a
/// statement-level planning or schema error.
fn row_level_query_error(error: &EmulatorError) -> bool {
    fn datafusion(error: &DataFusionError) -> bool {
        match error {
            DataFusionError::ArrowError(_, _) | DataFusionError::Execution(_) => true,
            DataFusionError::Context(_, inner) => datafusion(inner),
            DataFusionError::External(inner) => inner
                .downcast_ref::<EmulatorError>()
                .is_some_and(row_level_query_error),
            _ => false,
        }
    }
    match error {
        EmulatorError::DataFusion(inner) => datafusion(inner),
        EmulatorError::InvalidNumber(_)
        | EmulatorError::InvalidBoolean(_)
        | EmulatorError::VariantCast { .. }
        | EmulatorError::TemporalNotRecognized { .. }
        | EmulatorError::TemporalFormatParse { .. }
        | EmulatorError::NumberOutOfRange(_)
        | EmulatorError::NumericValueOutOfRange(_)
        | EmulatorError::NumericArgumentOutOfRange(_)
        | EmulatorError::DivisionByZero => true,
        _ => false,
    }
}

struct RowLocalCheck {
    bad: bool,
}

impl VisitorMut for RowLocalCheck {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.bad = true;
        ControlFlow::Break(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
                self.bad = true;
                ControlFlow::Break(())
            }
            Expr::Function(function)
                if function.over.is_some()
                    || is_aggregate_name(&last_ident_key(&function.name)) =>
            {
                self.bad = true;
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        }
    }
}

/// Whether re-executing the query one stage row at a time preserves its
/// meaning: one stage relation, row-local projection/predicate, and no
/// row-combining clauses (`ORDER BY`, `LIMIT`, grouping, set operations).
fn row_local_stage_transform(query: &Statement, stage_tables: &[String]) -> bool {
    if stage_tables.len() != 1 {
        return false;
    }
    let Statement::Query(query) = query else {
        return false;
    };
    if query.with.is_some()
        || query.order_by.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
    {
        return false;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    if select.distinct.is_some()
        || select.top.is_some()
        || select.having.is_some()
        || select.qualify.is_some()
        || select.into.is_some()
        || !select.connect_by.is_empty()
        || !select.named_window.is_empty()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || select.from.len() != 1
        || !select.from[0].joins.is_empty()
    {
        return false;
    }
    if !matches!(&select.group_by, GroupByExpr::Expressions(expressions, _) if expressions.is_empty())
    {
        return false;
    }
    if !matches!(&select.from[0].relation, TableFactor::Table { .. }) {
        return false;
    }
    let mut check = RowLocalCheck { bad: false };
    let mut probe = select.as_ref().clone();
    let _ = probe.visit(&mut check);
    !check.bad
}

/// A query whose width disagrees with the target or column list is a
/// statement-level error, not a rejected row.
fn check_query_width(
    batch: &RecordBatch,
    declared: &[DeclaredColumn],
    into_columns: Option<&[Ident]>,
) -> Result<(), EmulatorError> {
    match into_columns {
        Some(columns) => {
            if columns.len() != batch.num_columns() {
                return Err(EmulatorError::Sql(format!(
                    "COPY INTO lists {} column(s) but the query produced {}",
                    columns.len(),
                    batch.num_columns()
                )));
            }
            for column in columns {
                if !declared
                    .iter()
                    .any(|declared| declared.name.eq_ignore_ascii_case(&column.value))
                {
                    return Err(EmulatorError::ObjectNotFound(format!(
                        "column '{}'",
                        column.value
                    )));
                }
            }
        }
        None => {
            if batch.num_columns() != declared.len() {
                return Err(EmulatorError::Sql(format!(
                    "the query produced {} column(s) but the table has {}",
                    batch.num_columns(),
                    declared.len()
                )));
            }
        }
    }
    Ok(())
}

/// Convert query result batches to the target table, retrying a rejected batch
/// row by row so `ON_ERROR` can keep the good rows.
#[allow(clippy::too_many_arguments)]
fn project_query_batches(
    source: &[RecordBatch],
    planner_schema: &SchemaRef,
    declared: &[DeclaredColumn],
    into_columns: Option<&[Ident]>,
    timezone: Tz,
    on_error: OnError,
    parsed: &mut usize,
    accepted: &mut Vec<RecordBatch>,
    errors: &mut Vec<String>,
) -> Result<(), EmulatorError> {
    for batch in source {
        check_query_width(batch, declared, into_columns)?;
        match project_query_to_target(batch, planner_schema, declared, into_columns, timezone) {
            Ok(projected) => {
                *parsed += batch.num_rows();
                accepted.push(projected);
            }
            Err(error) if on_error == OnError::AbortStatement => return Err(error),
            Err(_) => {
                for row in 0..batch.num_rows() {
                    let single = batch.slice(row, 1);
                    match project_query_to_target(
                        &single,
                        planner_schema,
                        declared,
                        into_columns,
                        timezone,
                    ) {
                        Ok(projected) => {
                            *parsed += 1;
                            accepted.push(projected);
                        }
                        Err(error) => {
                            *parsed += 1;
                            errors.push(error.to_string());
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Build a batch for a query source: values are already typed, so only the
/// target column list and casting apply.
fn project_query_to_target(
    batch: &RecordBatch,
    planner_schema: &SchemaRef,
    declared: &[DeclaredColumn],
    into_columns: Option<&[Ident]>,
    timezone: Tz,
) -> Result<RecordBatch, EmulatorError> {
    let sources = match into_columns {
        Some(columns) => {
            if columns.len() != batch.num_columns() {
                return Err(EmulatorError::Sql(format!(
                    "COPY INTO lists {} column(s) but the query produced {}",
                    columns.len(),
                    batch.num_columns()
                )));
            }
            let mut sources = vec![None; declared.len()];
            for (position, column) in columns.iter().enumerate() {
                let index = declared
                    .iter()
                    .position(|declared| declared.name.eq_ignore_ascii_case(&column.value))
                    .ok_or_else(|| {
                        EmulatorError::ObjectNotFound(format!("column '{}'", column.value))
                    })?;
                sources[index] = Some(position);
            }
            sources
        }
        None => {
            if batch.num_columns() != declared.len() {
                return Err(EmulatorError::Sql(format!(
                    "the query produced {} column(s) but the table has {}",
                    batch.num_columns(),
                    declared.len()
                )));
            }
            (0..declared.len()).map(Some).collect()
        }
    };
    let format = StageFileFormat::default();
    project_with_sources(batch, planner_schema, declared, &sources, &format, timezone)
}

fn project_with_sources(
    batch: &RecordBatch,
    planner_schema: &SchemaRef,
    declared: &[DeclaredColumn],
    sources: &[Option<usize>],
    format: &StageFileFormat,
    timezone: Tz,
) -> Result<RecordBatch, EmulatorError> {
    let mut arrays = Vec::with_capacity(planner_schema.fields().len());
    let mut fields = Vec::with_capacity(planner_schema.fields().len());
    let mut offsets: HashMap<String, ArrayRef> = HashMap::new();
    for field in planner_schema.fields() {
        if let Some(column) = field.name().strip_prefix(HIDDEN_OFFSET_PREFIX) {
            let values = offsets.get(column).cloned().unwrap_or_else(|| {
                Arc::new(Int32Array::from(vec![None::<i32>; batch.num_rows()])) as ArrayRef
            });
            arrays.push(values);
            fields.push(field.as_ref().clone());
            continue;
        }
        let index = declared
            .iter()
            .position(|declared| declared.name == *field.name())
            .ok_or_else(|| {
                EmulatorError::Sql(format!("unknown target column '{}'", field.name()))
            })?;
        let Some(source) = sources[index] else {
            arrays.push(empty_array(field.data_type(), batch.num_rows())?);
            fields.push(field.as_ref().clone());
            continue;
        };
        let array = batch.column(source).clone();
        let (array, offset) = convert_column(&array, &declared[index], timezone, format)?;
        if let Some(offset) = offset {
            offsets.insert(declared[index].name.clone(), offset);
        }
        arrays.push(array);
        fields.push(field.as_ref().clone());
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

fn empty_array(data_type: &DataType, rows: usize) -> Result<ArrayRef, EmulatorError> {
    Ok(datafusion::arrow::array::new_null_array(data_type, rows))
}

/// Map each declared column to a column index in the staged file.
fn column_sources(
    declared: &[DeclaredColumn],
    into_columns: Option<&[Ident]>,
    source_fields: &[Field],
    file_type: StageFileType,
    format_errors_on_column_count: bool,
) -> Result<Vec<Option<usize>>, EmulatorError> {
    let targets: Vec<&DeclaredColumn> = match into_columns {
        Some(columns) => {
            let mut selected = Vec::with_capacity(columns.len());
            for column in columns {
                let found = declared
                    .iter()
                    .find(|declared| declared.name.eq_ignore_ascii_case(&column.value))
                    .ok_or_else(|| {
                        EmulatorError::ObjectNotFound(format!("column '{}'", column.value))
                    })?;
                selected.push(found);
            }
            selected
        }
        None => declared.iter().collect(),
    };
    let by_name = file_type == StageFileType::Parquet;
    if by_name {
        let mut sources = vec![None; declared.len()];
        for (target_index, target) in targets.iter().enumerate() {
            let position = source_fields
                .iter()
                .position(|field| field.name().eq_ignore_ascii_case(&target.name));
            if let Some(position) = position {
                let declared_index = declared
                    .iter()
                    .position(|declared| declared.name == target.name)
                    .unwrap_or(target_index);
                sources[declared_index] = Some(position);
            }
        }
        Ok(sources)
    } else {
        if source_fields.len() != targets.len() && format_errors_on_column_count {
            return Err(EmulatorError::Sql(format!(
                "Number of columns in file ({}) does not match the target ({})",
                source_fields.len(),
                targets.len()
            )));
        }
        if source_fields.len() < targets.len() {
            return Err(EmulatorError::Sql(format!(
                "staged file has {} column(s) but the target needs {}",
                source_fields.len(),
                targets.len()
            )));
        }
        let mut sources = vec![None; declared.len()];
        for (position, target) in targets.iter().enumerate() {
            let declared_index = declared
                .iter()
                .position(|declared| declared.name == target.name)
                .unwrap_or(position);
            sources[declared_index] = Some(position);
        }
        Ok(sources)
    }
}

/// Cast one staged column to its target Arrow type, producing the hidden
/// `TIMESTAMP_TZ` offset column as a side effect.
fn convert_column(
    array: &ArrayRef,
    column: &DeclaredColumn,
    timezone: Tz,
    format: &StageFileFormat,
) -> Result<(ArrayRef, Option<ArrayRef>), EmulatorError> {
    let target = column.snowflake_type.arrow_type();
    match &column.snowflake_type {
        SnowflakeType::TimestampTz { .. } => {
            let (instant, offset) =
                timestamp_with_offset(array, timezone, format.timestamp_format.as_deref())?;
            Ok((
                cast_or_error(&instant, &target, &column.name)?,
                Some(offset),
            ))
        }
        SnowflakeType::TimestampLtz { .. } => {
            let (instant, _) =
                timestamp_with_offset(array, timezone, format.timestamp_format.as_deref())?;
            Ok((cast_or_error(&instant, &target, &column.name)?, None))
        }
        SnowflakeType::TimestampNtz { .. } => {
            let naive = match format.timestamp_format.as_deref() {
                // The wall clock as written, even when the value carries an
                // offset: NTZ has no zone to apply it to.
                Some(picture) => parse_timestamp_text(array, picture, &column.name)?.wall,
                None => array.clone(),
            };
            Ok((cast_or_error(&naive, &target, &column.name)?, None))
        }
        SnowflakeType::Date => {
            let values = match format.date_format.as_deref() {
                Some(picture) => parse_date_text(array, picture, &column.name)?,
                None => array.clone(),
            };
            Ok((cast_or_error(&values, &target, &column.name)?, None))
        }
        SnowflakeType::Time { .. } => {
            let values = match format.time_format.as_deref() {
                Some(picture) => parse_time_text(array, picture, &column.name)?,
                None => array.clone(),
            };
            Ok((cast_or_error(&values, &target, &column.name)?, None))
        }
        SnowflakeType::Binary { .. } => {
            let values = match format.binary_format().to_uppercase().as_str() {
                "HEX" => hex_array(array, &column.name)?,
                "BASE64" => base64_array(array, &column.name)?,
                "UTF8" | "UTF-8" => array.clone(),
                other => {
                    return Err(EmulatorError::Unsupported(format!(
                        "BINARY_FORMAT={other} for column '{}'",
                        column.name
                    )));
                }
            };
            Ok((cast_or_error(&values, &target, &column.name)?, None))
        }
        _ => Ok((cast_or_error(array, &target, &column.name)?, None)),
    }
}

fn string_values(array: &ArrayRef, column: &str) -> Result<Vec<Option<String>>, EmulatorError> {
    let cast = strict_cast(array, &DataType::Utf8)?;
    let values = cast
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| EmulatorError::Sql(format!("expected text values in column '{column}'")))?;
    Ok((0..values.len())
        .map(|index| {
            if values.is_null(index) {
                None
            } else {
                Some(values.value(index).to_string())
            }
        })
        .collect())
}

fn parse_date_text(
    array: &ArrayRef,
    picture: &str,
    column: &str,
) -> Result<ArrayRef, EmulatorError> {
    let chrono_picture = stage_file_format::snowflake_picture_to_chrono(picture)?;
    let values = string_values(array, column)?;
    let mut dates = Vec::with_capacity(values.len());
    for value in values {
        let Some(value) = value else {
            dates.push(None);
            continue;
        };
        let parsed = NaiveDate::parse_from_str(&value, &chrono_picture).map_err(|error| {
            EmulatorError::Sql(format!(
                "cannot parse '{value}' in column '{column}' with DATE_FORMAT '{picture}': {error}"
            ))
        })?;
        dates.push(Some(parsed.num_days_from_ce() - 719_163));
    }
    Ok(Arc::new(Date32Array::from(dates)))
}

fn parse_time_text(
    array: &ArrayRef,
    picture: &str,
    column: &str,
) -> Result<ArrayRef, EmulatorError> {
    let chrono_picture = stage_file_format::snowflake_picture_to_chrono(picture)?;
    let values = string_values(array, column)?;
    let mut times = Vec::with_capacity(values.len());
    for value in values {
        let Some(value) = value else {
            times.push(None);
            continue;
        };
        let parsed = NaiveTime::parse_from_str(&value, &chrono_picture).map_err(|error| {
            EmulatorError::Sql(format!(
                "cannot parse '{value}' in column '{column}' with TIME_FORMAT '{picture}': {error}"
            ))
        })?;
        times.push(Some(
            parsed.num_seconds_from_midnight() as i64 * 1_000_000_000
                + i64::from(parsed.nanosecond()),
        ));
    }
    Ok(Arc::new(Time64NanosecondArray::from(times)))
}

/// Timestamps parsed with an explicit picture: the wall-clock value, plus the
/// UTC offset when the picture describes one.
struct ParsedTimestamps {
    wall: ArrayRef,
    zoned: Option<(ArrayRef, ArrayRef)>,
}

fn parse_timestamp_text(
    array: &ArrayRef,
    picture: &str,
    column: &str,
) -> Result<ParsedTimestamps, EmulatorError> {
    let chrono_picture = stage_file_format::snowflake_picture_to_chrono(picture)?;
    let has_offset = stage_file_format::snowflake_picture_has_offset(picture);
    let values = string_values(array, column)?;
    let mut wall = Vec::with_capacity(values.len());
    let mut instants = Vec::with_capacity(values.len());
    let mut offsets = Vec::with_capacity(values.len());
    for value in values {
        let Some(value) = value else {
            wall.push(None);
            instants.push(None);
            offsets.push(None);
            continue;
        };
        if has_offset {
            let parsed = chrono::DateTime::parse_from_str(&value, &chrono_picture)
                .map_err(|error| {
                    EmulatorError::Sql(format!(
                        "cannot parse '{value}' in column '{column}' with TIMESTAMP_FORMAT '{picture}': {error}"
                    ))
                })?;
            wall.push(Some(parsed.naive_local().and_utc().timestamp_micros()));
            instants.push(Some(parsed.timestamp_micros()));
            offsets.push(Some(parsed.offset().local_minus_utc() / 60));
            continue;
        }
        let parsed = NaiveDateTime::parse_from_str(&value, &chrono_picture)
            .or_else(|_| {
                NaiveDate::parse_from_str(&value, &chrono_picture)
                    .map(|date| date.and_time(NaiveTime::MIN))
            })
            .map_err(|error| {
                EmulatorError::Sql(format!(
                    "cannot parse '{value}' in column '{column}' with TIMESTAMP_FORMAT '{picture}': {error}"
                ))
            })?;
        wall.push(Some(parsed.and_utc().timestamp_micros()));
        instants.push(None);
        offsets.push(None);
    }
    let wall = Arc::new(TimestampMicrosecondArray::from(wall)) as ArrayRef;
    let zoned = has_offset.then(|| {
        (
            Arc::new(TimestampMicrosecondArray::from(instants).with_timezone("UTC")) as ArrayRef,
            Arc::new(Int32Array::from(offsets)) as ArrayRef,
        )
    });
    Ok(ParsedTimestamps { wall, zoned })
}

fn hex_array(array: &ArrayRef, column: &str) -> Result<ArrayRef, EmulatorError> {
    use datafusion::arrow::array::BinaryArray;

    let values = string_values(array, column)?;
    let mut bytes = Vec::with_capacity(values.len());
    for value in values {
        let Some(value) = value else {
            bytes.push(None);
            continue;
        };
        let decoded = hex::decode(value.trim()).map_err(|error| {
            EmulatorError::Sql(format!(
                "cannot decode HEX value '{value}' in column '{column}': {error}"
            ))
        })?;
        bytes.push(Some(decoded));
    }
    Ok(Arc::new(BinaryArray::from_iter(
        bytes.iter().map(|value| value.as_deref()),
    )))
}

fn base64_array(array: &ArrayRef, column: &str) -> Result<ArrayRef, EmulatorError> {
    use base64::Engine as _;
    use datafusion::arrow::array::BinaryArray;

    let values = string_values(array, column)?;
    let mut bytes = Vec::with_capacity(values.len());
    for value in values {
        let Some(value) = value else {
            bytes.push(None);
            continue;
        };
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(value.trim())
            .map_err(|error| {
                EmulatorError::Sql(format!(
                    "cannot decode BASE64 value '{value}' in column '{column}': {error}"
                ))
            })?;
        bytes.push(Some(decoded));
    }
    Ok(Arc::new(BinaryArray::from_iter(
        bytes.iter().map(|value| value.as_deref()),
    )))
}

fn unload_report(files: Vec<(String, u64, usize)>) -> QueryResult {
    let mut names = Vec::with_capacity(files.len());
    let mut sizes = Vec::with_capacity(files.len());
    let mut counts = Vec::with_capacity(files.len());
    for (name, size, rows) in files {
        names.push(Some(name));
        sizes.push(size as i64);
        counts.push(rows as i64);
    }
    typed_result(
        StatementKind::CopyInto,
        vec![
            (
                "file",
                DataType::Utf8,
                Arc::new(StringArray::from(names)) as ArrayRef,
            ),
            (
                "size",
                DataType::Int64,
                Arc::new(datafusion::arrow::array::Int64Array::from(sizes)) as ArrayRef,
            ),
            (
                "row_count",
                DataType::Int64,
                Arc::new(datafusion::arrow::array::Int64Array::from(counts.clone())) as ArrayRef,
            ),
            (
                "row_parsed",
                DataType::Int64,
                Arc::new(datafusion::arrow::array::Int64Array::from(counts)) as ArrayRef,
            ),
        ],
    )
}

fn parquet_error(error: datafusion::parquet::errors::ParquetError) -> EmulatorError {
    EmulatorError::Sql(format!("cannot write unloaded data: {error}"))
}

fn strict_cast(
    array: &ArrayRef,
    target: &DataType,
) -> Result<ArrayRef, datafusion::arrow::error::ArrowError> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(array, target, &options)
}

fn cast_or_error(
    array: &ArrayRef,
    target: &DataType,
    column: &str,
) -> Result<ArrayRef, EmulatorError> {
    if array.data_type() == target {
        return Ok(array.clone());
    }
    strict_cast(array, target).map_err(|error| {
        EmulatorError::Sql(format!(
            "cannot convert staged value in column '{column}' to {}: {error}",
            target
        ))
    })
}

/// Interpret a staged timestamp in the session time zone and return the UTC
/// instant plus the offset minutes to store in the hidden column.
fn timestamp_with_offset(
    array: &ArrayRef,
    timezone: Tz,
    picture: Option<&str>,
) -> Result<(ArrayRef, ArrayRef), EmulatorError> {
    let parsed = match picture {
        Some(picture) => Some(parse_timestamp_text(array, picture, "timestamp")?),
        None => None,
    };
    if let Some((instant, offset)) = parsed.as_ref().and_then(|parsed| parsed.zoned.clone()) {
        // The value carried its own UTC offset: store that instant and offset
        // instead of interpreting it in the session time zone.
        return Ok((instant, offset));
    }
    let naive = match parsed {
        Some(parsed) => parsed.wall,
        None => strict_cast(array, &DataType::Timestamp(TimeUnit::Microsecond, None))?,
    };
    let has_zone = matches!(array.data_type(), DataType::Timestamp(_, Some(_)));
    let values = naive
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| {
            EmulatorError::Sql(format!(
                "expected a timestamp value, found {}",
                array.data_type()
            ))
        })?;
    let mut instants = Vec::with_capacity(values.len());
    let mut offsets = Vec::with_capacity(values.len());
    for index in 0..values.len() {
        if values.is_null(index) {
            instants.push(None);
            offsets.push(None);
            continue;
        }
        let value = values.value(index);
        if has_zone {
            let offset = offset_at_instant(value, timezone);
            instants.push(Some(value));
            offsets.push(Some(offset));
        } else {
            let offset = offset_for_local(value, timezone);
            instants.push(Some(value - i64::from(offset) * 60_000_000));
            offsets.push(Some(offset));
        }
    }
    let instants = TimestampMicrosecondArray::from(instants).with_timezone("UTC");
    Ok((
        Arc::new(instants) as ArrayRef,
        Arc::new(Int32Array::from(offsets)) as ArrayRef,
    ))
}

fn offset_at_instant(micros: i64, timezone: Tz) -> i32 {
    use chrono::Offset as _;

    let Some(instant) = Utc.timestamp_micros(micros).earliest() else {
        return 0;
    };
    instant
        .with_timezone(&timezone)
        .offset()
        .fix()
        .local_minus_utc()
        / 60
}

fn offset_for_local(micros: i64, timezone: Tz) -> i32 {
    use chrono::Offset as _;

    let Some(instant) = Utc.timestamp_micros(micros).earliest() else {
        return 0;
    };
    let naive = instant.naive_utc();
    timezone
        .from_local_datetime(&naive)
        .earliest()
        .or_else(|| timezone.from_local_datetime(&naive).latest())
        .map(|local| local.offset().fix().local_minus_utc() / 60)
        .unwrap_or_else(|| offset_at_instant(micros, timezone))
}
