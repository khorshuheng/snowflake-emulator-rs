//! Stage commands: `CREATE/DROP/SHOW/DESCRIBE STAGE`, `PUT`, `GET`, `LIST`,
//! `REMOVE` and `COPY INTO <table> FROM @stage`.
//!
//! Files are transferred by `snowflake-connector-python` itself: `PUT`/`GET`
//! answer with `stageInfo.locationType = "LOCAL_FS"` and a directory under the
//! emulator's storage root, which the driver reads and writes directly. The
//! server side therefore only has to resolve names, expand globs, and load
//! staged files back for `COPY INTO`.

use std::any::Any;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::{DateTime, Offset as _, TimeZone as _, Utc};
use chrono_tz::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, Int32Array, RecordBatch, TimestampMicrosecondArray, UInt64Array,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::datasource::MemTable;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::file_compression_type::FileCompressionType;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::sql::sqlparser::ast::helpers::key_value_options::{
    KeyValueOptionKind, KeyValueOptions,
};
use datafusion::sql::sqlparser::ast::{CopyIntoSnowflakeKind, ObjectName, Statement};
use uuid::Uuid;

use crate::catalog::{
    ResolvedStage, SnowflakeTable, StageDefinition, StageFileFormat, StageFileType,
};
use crate::error::EmulatorError;
use crate::model::result::{QueryResult, StatementKind};
use crate::model::types::{HIDDEN_OFFSET_PREFIX, SnowflakeType};

use super::session::Session;
use super::{Engine, resolve_table_name, sql_value_string, string_result};

/// `PUT`/`GET`/`DESCRIBE STAGE` are not part of the bundled sqlparser grammar,
/// so they are recognised from the statement text before parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TextStageCommand {
    Put(FileTransferText),
    Get(FileTransferText),
    DescribeStage { target: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileTransferText {
    pub source: String,
    pub target: String,
    pub options: HashMap<String, String>,
}

impl FileTransferText {
    fn option(&self, name: &str) -> Option<&str> {
        self.options
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    fn bool_option(&self, name: &str) -> Option<bool> {
        self.option(name).map(|value| {
            matches!(
                value.to_uppercase().as_str(),
                "TRUE" | "T" | "YES" | "Y" | "1"
            )
        })
    }
}

pub(crate) fn parse_text_command(sql: &str) -> Result<Option<TextStageCommand>, EmulatorError> {
    let stripped = strip_leading_comments(sql).trim();
    if stripped.is_empty() {
        return Ok(None);
    }
    let tokens = tokenize(stripped)?;
    let Some(head) = tokens.first() else {
        return Ok(None);
    };
    let head = head.to_uppercase();
    match head.as_str() {
        "PUT" | "GET" => {
            if tokens.iter().skip(1).any(|token| token == ";") {
                return Err(EmulatorError::Unsupported(format!(
                    "{head} must be the only statement in a request"
                )));
            }
            if tokens.len() < 3 {
                return Err(EmulatorError::Sql(format!(
                    "{head} requires a source and a destination"
                )));
            }
            let source = tokens[1].clone();
            let target = tokens[2].clone();
            let mut options = HashMap::new();
            for token in &tokens[3..] {
                if let Some((key, value)) = token.split_once('=') {
                    options.insert(key.trim().to_uppercase(), value.trim().to_string());
                }
            }
            let command = FileTransferText {
                source,
                target,
                options,
            };
            Ok(Some(if head == "PUT" {
                TextStageCommand::Put(command)
            } else {
                TextStageCommand::Get(command)
            }))
        }
        "DESC" | "DESCRIBE" => {
            let Some(second) = tokens.get(1) else {
                return Ok(None);
            };
            if !second.eq_ignore_ascii_case("STAGE") {
                return Ok(None);
            }
            let Some(target) = tokens.get(2) else {
                return Err(EmulatorError::Sql(
                    "DESC STAGE requires a stage name".to_string(),
                ));
            };
            Ok(Some(TextStageCommand::DescribeStage {
                target: target.clone(),
            }))
        }
        _ => Ok(None),
    }
}

fn strip_leading_comments(sql: &str) -> &str {
    let mut rest = sql.trim_start();
    loop {
        if let Some(after) = rest.strip_prefix("--") {
            match after.find('\n') {
                Some(index) => rest = after[index + 1..].trim_start(),
                None => return "",
            }
            continue;
        }
        if let Some(after) = rest.strip_prefix("/*") {
            match after.find("*/") {
                Some(index) => rest = after[index + 2..].trim_start(),
                None => return "",
            }
            continue;
        }
        return rest;
    }
}

fn tokenize(sql: &str) -> Result<Vec<String>, EmulatorError> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    for character in sql.chars() {
        match quote {
            Some(active) => {
                if character == active {
                    quote = None;
                } else if character == ';' && active == '\0' {
                    tokens.push(current.clone());
                } else {
                    current.push(character);
                }
            }
            None => match character {
                '\'' | '"' => quote = Some(character),
                ';' => {
                    if !current.is_empty() {
                        tokens.push(std::mem::take(&mut current));
                    }
                    tokens.push(";".to_string());
                }
                c if c.is_whitespace() => {
                    if !current.is_empty() {
                        tokens.push(std::mem::take(&mut current));
                    }
                }
                c => current.push(c),
            },
        }
    }
    if quote.is_some() {
        return Err(EmulatorError::Sql(
            "unterminated quoted string in stage command".to_string(),
        ));
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    Ok(tokens)
}

impl Engine {
    pub(crate) async fn execute_text_stage_command(
        &self,
        session: &mut Session,
        command: TextStageCommand,
    ) -> Result<QueryResult, EmulatorError> {
        match command {
            TextStageCommand::Put(command) => self.put_files(session, command).await,
            TextStageCommand::Get(command) => self.get_files(session, command).await,
            TextStageCommand::DescribeStage { target } => {
                self.describe_stage(session, &target).await
            }
        }
    }

    pub(crate) async fn create_stage(
        &self,
        session: &Session,
        statement: &Statement,
    ) -> Result<QueryResult, EmulatorError> {
        let Statement::CreateStage {
            or_replace,
            temporary,
            if_not_exists,
            name,
            stage_params,
            file_format,
            comment,
            ..
        } = statement
        else {
            return Err(EmulatorError::Unsupported(
                "expected CREATE STAGE".to_string(),
            ));
        };
        if *temporary {
            return Err(EmulatorError::Unsupported(
                "temporary stages are not implemented".to_string(),
            ));
        }
        let parts = object_name_text(name);
        let (database, schema, stage_name) = split_stage_object_name(&parts, session)?;
        if *if_not_exists
            && self
                .catalog
                .stage_definition(&database, &schema, &stage_name)
                .await
                .is_some()
        {
            return Ok(status_result(
                StatementKind::CreateStage,
                &format!("Stage area {stage_name} already exists."),
            ));
        }
        let file_format = stage_file_format(file_format)?;
        let definition = StageDefinition {
            name: stage_name.clone(),
            url: stage_params.url.clone(),
            file_format,
            comment: comment.clone(),
            created_on: Some(Utc::now().timestamp_millis()),
        };
        self.catalog
            .create_stage(&database, &schema, definition, *or_replace)
            .await?;
        Ok(status_result(
            StatementKind::CreateStage,
            &format!("Stage area {stage_name} successfully created."),
        ))
    }

    pub(crate) async fn drop_stage(
        &self,
        session: &Session,
        names: &[ObjectName],
        if_exists: bool,
    ) -> Result<QueryResult, EmulatorError> {
        let mut dropped = 0usize;
        for name in names {
            let parts = object_name_text(name);
            let (database, schema, stage_name) = split_stage_object_name(&parts, session)?;
            let removed = self
                .catalog
                .drop_stage(&database, &schema, &stage_name)
                .await?;
            if removed {
                dropped += 1;
            } else if !if_exists {
                return Err(EmulatorError::ObjectNotFound(format!(
                    "{database}.{schema}.{stage_name}"
                )));
            }
        }
        let message = if dropped == 0 {
            "Statement executed successfully.".to_string()
        } else {
            "Stage area successfully dropped.".to_string()
        };
        Ok(status_result(StatementKind::DropStage, &message))
    }

    pub(crate) async fn show_stages(
        &self,
        session: &Session,
    ) -> Result<QueryResult, EmulatorError> {
        let names = self
            .catalog
            .stage_names(&session.database, &session.schema)
            .await;
        let mut rows = Vec::with_capacity(names.len());
        for name in names {
            let Some(definition) = self
                .catalog
                .stage_definition(&session.database, &session.schema, &name)
                .await
            else {
                continue;
            };
            rows.push(vec![
                format_created_on(definition.created_on),
                name.clone(),
                session.database.clone(),
                session.schema.clone(),
                definition.url.clone().unwrap_or_default(),
                "Internal Named".to_string(),
                "EMULATOR_USER".to_string(),
                definition.comment.clone().unwrap_or_default(),
                "IN".to_string(),
                String::new(),
                "AES".to_string(),
                String::new(),
                String::new(),
            ]);
        }
        Ok(string_result(
            StatementKind::Show,
            &[
                "created_on",
                "name",
                "database_name",
                "schema_name",
                "url",
                "type",
                "owner",
                "comment",
                "direction",
                "credentials",
                "encryption",
                "region",
                "storage_integration",
            ],
            rows,
        ))
    }

    pub(crate) async fn describe_stage(
        &self,
        session: &Session,
        target: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let target = target.trim();
        let target = if target.starts_with('@') {
            target.to_string()
        } else {
            format!("@{target}")
        };
        let reference =
            crate::catalog::parse_stage_reference(&target, &session.database, &session.schema)?;
        let (file_format, url) = if reference.is_user() || reference.is_table() {
            (StageFileFormat::default(), String::new())
        } else {
            let definition = self
                .catalog
                .stage_definition(&reference.database, &reference.schema, &reference.name)
                .await
                .ok_or_else(|| {
                    EmulatorError::ObjectNotFound(format!(
                        "{}.{}.{}",
                        reference.database, reference.schema, reference.name
                    ))
                })?;
            (definition.file_format, definition.url.unwrap_or_default())
        };
        let mut rows = vec![
            vec![
                "STAGE_FILE_FORMAT".to_string(),
                "TYPE".to_string(),
                "String".to_string(),
                file_format.file_type.as_str().to_string(),
                "CSV".to_string(),
            ],
            vec![
                "STAGE_FILE_FORMAT".to_string(),
                "SKIP_HEADER".to_string(),
                "Integer".to_string(),
                file_format.skip_header.to_string(),
                "0".to_string(),
            ],
        ];
        if let Some(delimiter) = &file_format.field_delimiter {
            rows.push(vec![
                "STAGE_FILE_FORMAT".to_string(),
                "FIELD_DELIMITER".to_string(),
                "String".to_string(),
                delimiter.clone(),
                String::new(),
            ]);
        }
        if let Some(compression) = &file_format.compression {
            rows.push(vec![
                "STAGE_FILE_FORMAT".to_string(),
                "COMPRESSION".to_string(),
                "String".to_string(),
                compression.clone(),
                "AUTO".to_string(),
            ]);
        }
        rows.push(vec![
            "STAGE_LOCATION".to_string(),
            "URL".to_string(),
            "String".to_string(),
            url,
            String::new(),
        ]);
        rows.push(vec![
            "STAGE".to_string(),
            "NAME".to_string(),
            "String".to_string(),
            reference.display_name(),
            String::new(),
        ]);
        Ok(string_result(
            StatementKind::Describe,
            &[
                "parent_property",
                "property",
                "property_type",
                "property_value",
                "property_default",
            ],
            rows,
        ))
    }

    /// `PUT <files> @stage[/path]`
    async fn put_files(
        &self,
        session: &mut Session,
        command: FileTransferText,
    ) -> Result<QueryResult, EmulatorError> {
        let stage = self.resolve_stage(session, &command.target).await?;
        let local_sources = expand_local_files(&command.source)?;
        std::fs::create_dir_all(&stage.directory)?;
        let auto_compress = command.bool_option("AUTO_COMPRESS").unwrap_or(true);
        let overwrite = command.bool_option("OVERWRITE").unwrap_or(false);
        let parallel = command
            .option("PARALLEL")
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or(4);
        let sources = local_sources
            .iter()
            .map(|path| path.to_string_lossy().to_string())
            .collect::<Vec<_>>();
        let payload = serde_json::json!({
            "command": "UPLOAD",
            "src_locations": sources,
            "stageInfo": {
                "locationType": "LOCAL_FS",
                "location": stage.directory.to_string_lossy(),
                "creds": {},
            },
            "autoCompress": auto_compress,
            "sourceCompression": "AUTO_DETECT",
            "overwrite": overwrite,
            "parallel": parallel,
        });
        Ok(
            QueryResult::empty(Uuid::new_v4().to_string(), StatementKind::PutStage)
                .with_extra(payload),
        )
    }

    /// `GET @stage[/path] <local directory>`
    async fn get_files(
        &self,
        session: &mut Session,
        command: FileTransferText,
    ) -> Result<QueryResult, EmulatorError> {
        let stage = self.resolve_stage(session, &command.source).await?;
        let target = command.target.trim();
        let local_dir = crate::catalog::file_url_path(target).ok_or_else(|| {
            EmulatorError::Unsupported(format!(
                "GET destination '{target}' must be a local file:// path"
            ))
        })?;
        std::fs::create_dir_all(&local_dir)?;
        // `snowflake-connector-python` joins `stageInfo.location` with each of
        // these names, so they are relative to the stage directory.
        let sources = staged_file_names(&stage.directory, None)?
            .into_iter()
            .map(|(relative, _)| relative)
            .collect::<Vec<_>>();
        if sources.is_empty() {
            return Err(EmulatorError::Sql(format!(
                "No files found for stage path '{}'",
                command.source
            )));
        }
        let payload = serde_json::json!({
            "command": "DOWNLOAD",
            "src_locations": sources,
            "localLocation": local_dir.to_string_lossy(),
            "stageInfo": {
                "locationType": "LOCAL_FS",
                "location": stage.directory.to_string_lossy(),
                "creds": {},
            },
        });
        Ok(
            QueryResult::empty(Uuid::new_v4().to_string(), StatementKind::GetStage)
                .with_extra(payload),
        )
    }

    pub(crate) async fn list_stage(
        &self,
        session: &mut Session,
        stage: &ObjectName,
        pattern: Option<&String>,
    ) -> Result<QueryResult, EmulatorError> {
        let target = object_name_text(stage);
        let resolved = self.resolve_stage(session, &target).await?;
        let entries = staged_file_names(&resolved.directory, pattern.map(String::as_str))?;
        let mut rows = Vec::with_capacity(entries.len());
        for (relative, path) in entries {
            let (size, modified) = file_metadata(&path);
            rows.push(vec![
                format!("{}/{}", resolved.reference.display_name(), relative),
                size.to_string(),
                String::new(),
                modified,
            ]);
        }
        Ok(string_result(
            StatementKind::ListStage,
            &["name", "size", "md5", "last_modified"],
            rows,
        ))
    }

    pub(crate) async fn remove_stage_files(
        &self,
        session: &mut Session,
        stage: &ObjectName,
        pattern: Option<&String>,
    ) -> Result<QueryResult, EmulatorError> {
        let target = object_name_text(stage);
        let resolved = self.resolve_stage(session, &target).await?;
        let entries = staged_file_names(&resolved.directory, pattern.map(String::as_str))?;
        let mut rows = Vec::with_capacity(entries.len());
        for (relative, path) in entries {
            let (size, modified) = file_metadata(&path);
            std::fs::remove_file(&path)?;
            rows.push(vec![
                format!("{}/{}", resolved.reference.display_name(), relative),
                size.to_string(),
                String::new(),
                modified,
                "removed".to_string(),
            ]);
        }
        Ok(string_result(
            StatementKind::RemoveStage,
            &["name", "size", "md5", "last_modified", "result"],
            rows,
        ))
    }

    /// `COPY INTO <table> FROM @stage[/path]`
    pub(crate) async fn copy_into(
        &self,
        session: &mut Session,
        statement: &Statement,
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
            ..
        } = statement
        else {
            return Err(EmulatorError::Unsupported("expected COPY INTO".to_string()));
        };
        if !matches!(kind, CopyIntoSnowflakeKind::Table) {
            return Err(EmulatorError::Unsupported(
                "COPY INTO <location> (unload) is not implemented".to_string(),
            ));
        }
        if from_query.is_some() {
            return Err(EmulatorError::Unsupported(
                "COPY INTO ... FROM (SELECT ...) is not implemented".to_string(),
            ));
        }
        if from_transformations.is_some() {
            return Err(EmulatorError::Unsupported(
                "COPY INTO ... FROM (SELECT $1, ...) transformations are not implemented"
                    .to_string(),
            ));
        }
        let from = from_obj
            .as_ref()
            .ok_or_else(|| EmulatorError::Sql("COPY INTO requires a stage source".to_string()))?;
        let stage_text = object_name_text(from);
        let stage = self
            .catalog
            .resolve_stage(
                &session.database,
                &session.schema,
                &session.user,
                &stage_text,
            )
            .await?;
        let format = copy_file_format(&stage.file_format, file_format)?;
        if format.file_type == StageFileType::Json {
            return Err(EmulatorError::Unsupported(
                "COPY INTO from JSON stages is not implemented".to_string(),
            ));
        }
        let (database, schema, table) = resolve_table_name(into, session)?;
        let provider = self
            .catalog
            .table_provider(&database, &schema, &table)
            .await?;
        let files = copy_source_files(&stage, &format, files, pattern.as_ref())?;
        if files.is_empty() {
            return Err(EmulatorError::Sql(format!(
                "No files found matching the stage location '{}'",
                stage.reference.display_name()
            )));
        }
        let Some(snowflake_table) =
            (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Err(EmulatorError::Unsupported(
                "COPY INTO a non-Delta table".to_string(),
            ));
        };
        let declared = snowflake_table.columns().to_vec();
        let planner_schema = provider.schema();
        let on_error = copy_on_error(copy_options)?;
        let timezone = session.timezone.parse::<Tz>().unwrap_or(chrono_tz::UTC);

        let mut loaded = Vec::new();
        let mut failed = Vec::new();
        let mut target_batches = Vec::new();
        for (relative, path) in &files {
            let outcome = self
                .staged_batches(session, path, &format)
                .await
                .and_then(|batches| {
                    let mut projected = Vec::with_capacity(batches.len());
                    for batch in &batches {
                        projected.push(project_to_target(
                            batch,
                            &planner_schema,
                            &declared,
                            into_columns.as_deref(),
                            format.file_type,
                            timezone,
                        )?);
                    }
                    Ok(projected)
                });
            match outcome {
                Ok(batches) => {
                    let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                    target_batches.extend(batches);
                    loaded.push((
                        format!("{}/{}", stage.reference.display_name(), relative),
                        rows,
                    ));
                }
                Err(error) if on_error.skips_files() => {
                    failed.push((
                        format!("{}/{}", stage.reference.display_name(), relative),
                        error.to_string(),
                    ));
                }
                Err(error) => return Err(error),
            }
        }

        if !target_batches.is_empty() {
            self.insert_staged_batches(
                session,
                &database,
                &schema,
                &table,
                &planner_schema,
                target_batches,
            )
            .await?;
        }

        let mut rows = Vec::with_capacity(loaded.len() + failed.len());
        for (file, rows_parsed) in &loaded {
            rows.push(vec![
                file.clone(),
                "LOADED".to_string(),
                rows_parsed.to_string(),
                rows_parsed.to_string(),
                "-1".to_string(),
                "0".to_string(),
                String::new(),
                String::new(),
                String::new(),
            ]);
        }
        for (file, error) in &failed {
            rows.push(vec![
                file.clone(),
                "LOAD_FAILED".to_string(),
                "0".to_string(),
                "0".to_string(),
                "-1".to_string(),
                "1".to_string(),
                error.clone(),
                String::new(),
                String::new(),
            ]);
        }
        Ok(string_result(
            StatementKind::CopyInto,
            &[
                "file",
                "status",
                "rows_parsed",
                "rows_loaded",
                "error_limit",
                "errors_seen",
                "first_error",
                "first_error_line",
                "first_error_column_name",
            ],
            rows,
        ))
    }

    async fn insert_staged_batches(
        &self,
        session: &mut Session,
        database: &str,
        schema: &str,
        table: &str,
        planner_schema: &SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Result<usize, EmulatorError> {
        let tmp = format!("__sfemu_copy_{}", Uuid::new_v4().simple());
        let memory = MemTable::try_new(Arc::clone(planner_schema), vec![batches])?;
        session
            .context
            .register_table(tmp.as_str(), Arc::new(memory))?;
        let sql = format!(
            "INSERT INTO {}.{}.{} SELECT * FROM {}",
            crate::catalog::normalize(database),
            crate::catalog::normalize(schema),
            crate::catalog::normalize(table),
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
            .filter_map(|column| column.as_any().downcast_ref::<UInt64Array>())
            .filter_map(|values| values.iter().flatten().next())
            .map(|count| count as usize)
            .sum())
    }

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
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().to_lowercase())
            .unwrap_or_default();
        let extension = if name.ends_with(".csv.gz") {
            "csv.gz"
        } else if name.ends_with(".csv.zst") {
            "csv.zst"
        } else if name.ends_with(".csv.bz2") {
            "csv.bz2"
        } else if name.ends_with(".csv.br") {
            "csv.br"
        } else if name.ends_with(".json.gz") {
            "json.gz"
        } else {
            name.rsplit('.').next().unwrap_or("csv")
        };
        let listing_options = match format.file_type {
            StageFileType::Parquet => ListingOptions::new(Arc::new(ParquetFormat::default()))
                .with_file_extension(extension),
            StageFileType::Csv => {
                if format.skip_header > 1 {
                    return Err(EmulatorError::Unsupported(
                        "COPY INTO with SKIP_HEADER greater than 1 is not implemented".to_string(),
                    ));
                }
                let mut csv = CsvFormat::default()
                    .with_has_header(format.has_header())
                    .with_delimiter(format.delimiter());
                if extension.ends_with(".gz") {
                    csv = csv.with_file_compression_type(FileCompressionType::GZIP);
                } else if extension.ends_with(".zst") {
                    csv = csv.with_file_compression_type(FileCompressionType::ZSTD);
                } else if extension.ends_with(".bz2") {
                    csv = csv.with_file_compression_type(FileCompressionType::BZIP2);
                }
                ListingOptions::new(Arc::new(csv)).with_file_extension(extension)
            }
            StageFileType::Json => {
                return Err(EmulatorError::Unsupported(
                    "COPY INTO from JSON stages is not implemented".to_string(),
                ));
            }
        };
        let url = ListingTableUrl::parse(path.to_string_lossy().as_ref())?;
        let state = session.context.state();
        let config = ListingTableConfig::new(url)
            .with_listing_options(listing_options)
            .infer_schema(&state)
            .await?;
        let table = ListingTable::try_new(config)?;
        let frame = session.context.read_table(Arc::new(table))?;
        Ok(frame.collect().await?)
    }

    async fn resolve_stage(
        &self,
        session: &Session,
        target: &str,
    ) -> Result<ResolvedStage, EmulatorError> {
        self.catalog
            .resolve_stage(&session.database, &session.schema, &session.user, target)
            .await
    }
}

fn status_result(kind: StatementKind, message: &str) -> QueryResult {
    QueryResult::status(Uuid::new_v4().to_string(), kind, message)
}

fn object_name_text(name: &ObjectName) -> String {
    name.0
        .iter()
        .filter_map(|part| part.as_ident().map(|identifier| identifier.value.clone()))
        .collect::<Vec<_>>()
        .join(".")
}

fn split_stage_object_name(
    text: &str,
    session: &Session,
) -> Result<(String, String, String), EmulatorError> {
    let parts = text
        .split('.')
        .map(|part| part.trim().trim_matches('"').to_string())
        .collect::<Vec<_>>();
    match parts.as_slice() {
        [name] => Ok((
            session.database.clone(),
            session.schema.clone(),
            name.to_uppercase(),
        )),
        [schema, name] => Ok((
            session.database.clone(),
            schema.to_uppercase(),
            name.to_uppercase(),
        )),
        [database, schema, name] => Ok((
            database.to_uppercase(),
            schema.to_uppercase(),
            name.to_uppercase(),
        )),
        _ => Err(EmulatorError::InvalidIdentifier(text.to_string())),
    }
}

fn stage_file_format(options: &KeyValueOptions) -> Result<StageFileFormat, EmulatorError> {
    let mut format = StageFileFormat::default();
    format.file_type = option_value(options, "TYPE")
        .map(|value| {
            StageFileType::parse(&value).ok_or_else(|| {
                EmulatorError::Unsupported(format!("stage file format TYPE={value}"))
            })
        })
        .transpose()?
        .unwrap_or(StageFileType::Csv);
    if let Some(value) = option_value(options, "SKIP_HEADER") {
        format.skip_header = value
            .parse()
            .map_err(|_| EmulatorError::Sql(format!("invalid SKIP_HEADER value '{value}'")))?;
    }
    format.field_delimiter = option_value(options, "FIELD_DELIMITER");
    format.compression = option_value(options, "COMPRESSION");
    Ok(format)
}

fn copy_file_format(
    stage_format: &StageFileFormat,
    options: &KeyValueOptions,
) -> Result<StageFileFormat, EmulatorError> {
    if options.options.is_empty() {
        return Ok(stage_format.clone());
    }
    let mut format = stage_format.clone();
    if let Some(value) = option_value(options, "TYPE") {
        format.file_type = StageFileType::parse(&value)
            .ok_or_else(|| EmulatorError::Unsupported(format!("stage file format TYPE={value}")))?;
    }
    if let Some(value) = option_value(options, "SKIP_HEADER") {
        format.skip_header = value
            .parse()
            .map_err(|_| EmulatorError::Sql(format!("invalid SKIP_HEADER value '{value}'")))?;
    }
    if let Some(value) = option_value(options, "FIELD_DELIMITER") {
        format.field_delimiter = Some(value);
    }
    if let Some(value) = option_value(options, "COMPRESSION") {
        format.compression = Some(value);
    }
    Ok(format)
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnError {
    AbortStatement,
    SkipFile,
    SkipFileWithCount,
}

impl OnError {
    /// `CONTINUE` and the percentage `SKIP_FILE_*` variants both keep the
    /// statement alive; the emulator skips whole files rather than counting
    /// rejected rows.
    fn skips_files(self) -> bool {
        !matches!(self, Self::AbortStatement)
    }
}

fn copy_on_error(options: &KeyValueOptions) -> Result<OnError, EmulatorError> {
    let Some(value) = option_value(options, "ON_ERROR") else {
        return Ok(OnError::AbortStatement);
    };
    match value.to_uppercase().as_str() {
        "ABORT_STATEMENT" => Ok(OnError::AbortStatement),
        "CONTINUE" | "SKIP_FILE" => Ok(OnError::SkipFile),
        "SKIP_FILE_10%" | "SKIP_FILE_10" => Ok(OnError::SkipFileWithCount),
        other => Err(EmulatorError::Unsupported(format!("ON_ERROR={other}"))),
    }
}

/// Expand `file://` globs the way `PUT` expects: absolute paths, sorted.
fn expand_local_files(source: &str) -> Result<Vec<PathBuf>, EmulatorError> {
    let pattern = crate::catalog::file_url_path(source).ok_or_else(|| {
        EmulatorError::Unsupported(format!(
            "PUT source '{source}' must be a local file:// path"
        ))
    })?;
    let pattern = pattern.to_string_lossy().to_string();
    let options = glob::MatchOptions {
        case_sensitive: true,
        require_literal_separator: false,
        require_literal_leading_dot: false,
    };
    let mut files = Vec::new();
    let entries = glob::glob_with(&pattern, options).map_err(|error| {
        EmulatorError::Sql(format!("invalid PUT source pattern '{source}': {error}"))
    })?;
    for entry in entries {
        let path = entry.map_err(|error| {
            EmulatorError::Sql(format!("cannot expand PUT source '{source}': {error}"))
        })?;
        if path.is_file() {
            files.push(path);
        }
    }
    files.sort();
    if files.is_empty() {
        return Err(EmulatorError::Sql(format!("File doesn't exist: {pattern}")));
    }
    Ok(files)
}

/// Files under a stage directory, relative to it, sorted by name.
fn staged_file_names(
    directory: &Path,
    pattern: Option<&str>,
) -> Result<Vec<(String, PathBuf)>, EmulatorError> {
    if !directory.is_dir() {
        return Ok(Vec::new());
    }
    if directory.is_file() {
        return Ok(vec![(
            directory
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_default(),
            directory.to_path_buf(),
        )]);
    }
    let matcher = pattern
        .map(|pattern| {
            regex::Regex::new(pattern).map_err(|error| {
                EmulatorError::Sql(format!("invalid PATTERN '{pattern}': {error}"))
            })
        })
        .transpose()?;
    let mut entries = Vec::new();
    collect_stage_files(directory, directory, matcher.as_ref(), &mut entries)?;
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(entries)
}

fn collect_stage_files(
    root: &Path,
    directory: &Path,
    matcher: Option<&regex::Regex>,
    entries: &mut Vec<(String, PathBuf)>,
) -> Result<(), EmulatorError> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            collect_stage_files(root, &path, matcher, entries)?;
            continue;
        }
        let relative = path.strip_prefix(root).unwrap_or(&path);
        if relative
            .components()
            .any(|component| component.as_os_str().to_string_lossy().starts_with('.'))
        {
            // Catalog sidecars (`*.sfemu_*.json`) are not stage files.
            continue;
        }
        let name = relative.to_string_lossy().replace('\\', "/");
        if matcher.is_some_and(|matcher| !matcher.is_match(&name)) {
            continue;
        }
        entries.push((name, path));
    }
    Ok(())
}

fn file_metadata(path: &Path) -> (u64, String) {
    let metadata = std::fs::metadata(path).ok();
    let size = metadata
        .as_ref()
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    let modified = metadata
        .and_then(|metadata| metadata.modified().ok())
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs() as i64)
        .map(|seconds| {
            DateTime::from_timestamp(seconds, 0)
                .map(|instant| instant.format("%Y-%m-%d %H:%M:%S").to_string())
                .unwrap_or_default()
        })
        .unwrap_or_default();
    (size, modified)
}

fn format_created_on(created_on: Option<i64>) -> String {
    let Some(millis) = created_on else {
        return String::new();
    };
    DateTime::from_timestamp_millis(millis)
        .map(|instant| instant.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
        .unwrap_or_default()
}

/// Staged files matched by `COPY INTO`: `FILES = (...)` or the directory.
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
    let entries = staged_file_names(&stage.directory, pattern.map(String::as_str))?;
    Ok(entries
        .into_iter()
        .filter(|(name, _)| format.file_type.matches_file(name))
        .collect())
}

/// `SELECT ... FROM @stage` parses as a table named `@stage`, which DataFusion
/// cannot resolve; report it as an explicit gap instead.
pub(crate) fn query_reads_stage(statement: &Statement) -> Option<String> {
    let Statement::Query(query) = statement else {
        return None;
    };
    let datafusion::sql::sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    for table in &select.from {
        if let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } = &table.relation {
            let text = object_name_text(name);
            if text.starts_with('@') {
                return Some(text);
            }
        }
    }
    None
}

/// Build a batch matching the target table's planner schema.
fn project_to_target(
    batch: &RecordBatch,
    planner_schema: &SchemaRef,
    declared: &[crate::model::types::DeclaredColumn],
    into_columns: Option<&[datafusion::sql::sqlparser::ast::Ident]>,
    file_type: StageFileType,
    timezone: Tz,
) -> Result<RecordBatch, EmulatorError> {
    let schema = batch.schema();
    let source_fields = schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<Field>>();
    let sources = column_sources(declared, into_columns, &source_fields, file_type)?;
    let mut arrays = Vec::with_capacity(planner_schema.fields().len());
    let mut fields = Vec::with_capacity(planner_schema.fields().len());
    let mut offsets: HashMap<String, ArrayRef> = HashMap::new();
    for field in planner_schema.fields() {
        if let Some(column) = field.name().strip_prefix(HIDDEN_OFFSET_PREFIX) {
            let values = offsets.get(column).cloned().ok_or_else(|| {
                EmulatorError::Sql(format!(
                    "cannot derive the time zone offset for column '{column}'"
                ))
            })?;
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
        let source = sources[index].ok_or_else(|| {
            EmulatorError::Sql(format!(
                "column '{}' is missing from the staged file",
                field.name()
            ))
        })?;
        let array = batch.column(source).clone();
        let (array, offset) = convert_column(&array, &declared[index], timezone)?;
        if let Some(offset) = offset {
            offsets.insert(declared[index].name.clone(), offset);
        }
        arrays.push(array);
        fields.push(field.as_ref().clone());
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

/// Map each declared column to a column index in the staged file.
fn column_sources(
    declared: &[crate::model::types::DeclaredColumn],
    into_columns: Option<&[datafusion::sql::sqlparser::ast::Ident]>,
    source_fields: &[Field],
    file_type: StageFileType,
) -> Result<Vec<Option<usize>>, EmulatorError> {
    let targets: Vec<&crate::model::types::DeclaredColumn> = match into_columns {
        Some(columns) => {
            let mut selected = Vec::with_capacity(columns.len());
            for column in columns {
                let name = column.value.to_lowercase();
                let found = declared
                    .iter()
                    .find(|declared| declared.name == name)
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
    column: &crate::model::types::DeclaredColumn,
    timezone: Tz,
) -> Result<(ArrayRef, Option<ArrayRef>), EmulatorError> {
    let target = column.snowflake_type.arrow_type();
    match &column.snowflake_type {
        SnowflakeType::TimestampTz { .. } => {
            let (instant, offset) = timestamp_with_offset(array, timezone)?;
            Ok((
                cast_or_error(&instant, &target, &column.name)?,
                Some(offset),
            ))
        }
        SnowflakeType::TimestampLtz { .. } => {
            let (instant, _) = timestamp_with_offset(array, timezone)?;
            Ok((cast_or_error(&instant, &target, &column.name)?, None))
        }
        _ => Ok((cast_or_error(array, &target, &column.name)?, None)),
    }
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
) -> Result<(ArrayRef, ArrayRef), EmulatorError> {
    let has_zone = matches!(array.data_type(), DataType::Timestamp(_, Some(_)));
    let naive = strict_cast(array, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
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

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::StringArray;

    use super::*;

    #[test]
    fn parses_put_and_get_text() {
        let put = parse_text_command("PUT file:///tmp/*.csv @stage/sub AUTO_COMPRESS=FALSE")
            .unwrap()
            .unwrap();
        match put {
            TextStageCommand::Put(command) => {
                assert_eq!(command.source, "file:///tmp/*.csv");
                assert_eq!(command.target, "@stage/sub");
                assert_eq!(command.bool_option("AUTO_COMPRESS"), Some(false));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let get = parse_text_command("/* c */ get @stage/sub file:///tmp/out")
            .unwrap()
            .unwrap();
        assert!(matches!(get, TextStageCommand::Get(_)));

        let describe = parse_text_command("DESC STAGE my_stage").unwrap().unwrap();
        assert!(matches!(describe, TextStageCommand::DescribeStage { .. }));

        assert!(parse_text_command("SELECT 1").unwrap().is_none());
        assert!(
            parse_text_command("PUT file:///tmp/a.csv @s; SELECT 1")
                .unwrap_err()
                .to_string()
                .contains("only statement")
        );
    }

    #[test]
    fn tokenizes_quoted_arguments() {
        let tokens = tokenize("PUT file:///tmp/a b.csv @s PATTERN='a b'").unwrap();
        assert_eq!(
            tokens,
            vec![
                "PUT".to_string(),
                "file:///tmp/a".to_string(),
                "b.csv".to_string(),
                "@s".to_string(),
                "PATTERN=a b".to_string(),
            ]
        );
    }

    #[test]
    fn maps_csv_columns_by_position() {
        let declared = vec![
            crate::model::types::DeclaredColumn {
                name: "a".to_string(),
                snowflake_type: SnowflakeType::Integer,
                ..Default::default()
            },
            crate::model::types::DeclaredColumn {
                name: "b".to_string(),
                snowflake_type: SnowflakeType::Text { length: None },
                ..Default::default()
            },
        ];
        let fields = vec![
            Field::new("column_1", DataType::Utf8, true),
            Field::new("column_2", DataType::Utf8, true),
        ];
        let mapping = column_sources(&declared, None, &fields, StageFileType::Csv).unwrap();
        assert_eq!(mapping, vec![Some(0), Some(1)]);
    }

    #[test]
    fn converts_strings_to_target_types() {
        let array: ArrayRef = Arc::new(StringArray::from(vec![Some("42"), None]));
        let column = crate::model::types::DeclaredColumn {
            name: "a".to_string(),
            snowflake_type: SnowflakeType::Integer,
            ..Default::default()
        };
        let (converted, _) = convert_column(&array, &column, chrono_tz::UTC).unwrap();
        assert_eq!(converted.data_type(), &DataType::Decimal128(38, 0));
    }

    #[test]
    fn naive_timestamps_use_the_session_offset() {
        let array: ArrayRef = Arc::new(StringArray::from(vec!["2024-01-01 10:00:00"]));
        let column = crate::model::types::DeclaredColumn {
            name: "ts".to_string(),
            snowflake_type: SnowflakeType::TimestampTz { precision: 6 },
            ..Default::default()
        };
        let timezone = "America/Los_Angeles".parse::<Tz>().unwrap();
        let (instant, offset) = convert_column(&array, &column, timezone).unwrap();
        let offset = offset.unwrap();
        let offsets = offset.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(offsets.value(0), -480);
        let instants =
            strict_cast(&instant, &DataType::Timestamp(TimeUnit::Microsecond, None)).unwrap();
        let instants = instants
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        // 10:00 America/Los_Angeles (UTC-8) is 18:00 UTC.
        assert_eq!(instants.value(0), 1_704_132_000_000_000);
    }
}
