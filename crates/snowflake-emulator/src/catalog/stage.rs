//! Stage objects (`CREATE STAGE`, `@name`, `@~`, `@%table`).
//!
//! Stage files live on the local filesystem so that `snowflake-connector-python`
//! can transfer them directly: `PUT`/`GET` advertise `locationType: "LOCAL_FS"`
//! and the driver copies bytes itself. The catalog only has to record where a
//! stage points and remember its file format across restarts.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::EmulatorError;

use super::{CatalogStore, normalize, validate_path_identifier};

/// Sidecar marking a directory as the home of a named stage.
pub const STAGE_SIDECAR: &str = ".sfemu_stage.json";
/// Storage-root directory holding `@~` user stages.
pub const USER_STAGE_ROOT: &str = "__sfemu_users__";
/// Directory inside a table's Delta directory holding `@%table` files.
pub const TABLE_STAGE_DIR: &str = "__stage__";

/// Directory holding the schema's named stages, one subdirectory per stage.
///
/// A stage's name is its own namespace in Snowflake: `CREATE TABLE t` and
/// `CREATE STAGE t` both succeed and the stage is read as `@t`, the table's
/// stage as `@%t`. The dot prefix is what keeps a stage directory from meeting a
/// table's: identifiers that start with `.` are rejected by
/// [`crate::catalog::validate_path_identifier`], so no user object can claim it.
pub const STAGES_DIR: &str = ".sfemu_stages";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "UPPERCASE")]
pub enum StageFileType {
    #[default]
    Csv,
    Json,
    Parquet,
}

impl StageFileType {
    /// The types the emulator reads, in the order a location's extension is
    /// matched against them.
    pub const ALL: [Self; 3] = [Self::Csv, Self::Json, Self::Parquet];

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().trim_matches('\'').to_uppercase().as_str() {
            "CSV" | "TSV" => Some(Self::Csv),
            "JSON" => Some(Self::Json),
            "PARQUET" => Some(Self::Parquet),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Csv => "CSV",
            Self::Json => "JSON",
            Self::Parquet => "PARQUET",
        }
    }

    pub fn extensions(self) -> &'static [&'static str] {
        match self {
            // Compressed flavours are recognised by their full suffix.
            Self::Csv => &["csv", "csv.gz", "csv.zst", "csv.bz2", "csv.br"],
            Self::Json => &["json", "json.gz"],
            Self::Parquet => &["parquet"],
        }
    }

    /// Whether a file name looks like this format. The suffix must be preceded
    /// by a dot: `mycsv` is not a CSV file, and loading a stray backup would
    /// insert garbage rows.
    pub fn matches_file(self, name: &str) -> bool {
        let lower = name.to_lowercase();
        self.extensions()
            .iter()
            .any(|extension| lower.ends_with(&format!(".{extension}")))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageFileFormat {
    pub file_type: StageFileType,
    #[serde(default)]
    pub skip_header: u64,
    #[serde(default)]
    pub field_delimiter: Option<String>,
    #[serde(default)]
    pub compression: Option<String>,
    #[serde(default)]
    pub record_delimiter: Option<String>,
    #[serde(default)]
    pub field_optionally_enclosed_by: Option<String>,
    #[serde(default)]
    pub escape: Option<String>,
    #[serde(default)]
    pub escape_unenclosed_field: Option<String>,
    #[serde(default)]
    pub null_if: Vec<String>,
    #[serde(default)]
    pub trim_space: bool,
    #[serde(default = "default_true")]
    pub empty_field_as_null: bool,
    #[serde(default)]
    pub skip_blank_lines: bool,
    #[serde(default = "default_true")]
    pub error_on_column_count_mismatch: bool,
    #[serde(default)]
    pub binary_format: Option<String>,
    #[serde(default)]
    pub date_format: Option<String>,
    #[serde(default)]
    pub time_format: Option<String>,
    #[serde(default)]
    pub timestamp_format: Option<String>,
    #[serde(default)]
    pub encoding: Option<String>,
    #[serde(default)]
    pub file_extension: Option<String>,
    #[serde(default)]
    pub multi_line: bool,
    #[serde(default)]
    pub strip_outer_array: bool,
    #[serde(default)]
    pub strip_null_values: bool,
    #[serde(default)]
    pub replace_invalid_characters: bool,
    #[serde(default = "default_true")]
    pub validate_utf8: bool,
}

fn default_true() -> bool {
    true
}

impl Default for StageFileFormat {
    fn default() -> Self {
        Self {
            file_type: StageFileType::Csv,
            skip_header: 0,
            field_delimiter: None,
            compression: None,
            record_delimiter: None,
            field_optionally_enclosed_by: None,
            escape: None,
            escape_unenclosed_field: None,
            null_if: Vec::new(),
            trim_space: false,
            empty_field_as_null: true,
            skip_blank_lines: false,
            error_on_column_count_mismatch: true,
            binary_format: None,
            date_format: None,
            time_format: None,
            timestamp_format: None,
            encoding: None,
            file_extension: None,
            multi_line: false,
            strip_outer_array: false,
            strip_null_values: false,
            replace_invalid_characters: false,
            validate_utf8: true,
        }
    }
}

impl StageFileFormat {
    pub fn has_header(&self) -> bool {
        self.skip_header >= 1
    }

    pub fn delimiter(&self) -> char {
        self.field_delimiter
            .as_deref()
            .filter(|value| !is_none_option(value))
            .and_then(|value| value.chars().next())
            .unwrap_or(',')
    }

    /// Default `\n`; `CRLF`, single characters, and multi-character sequences
    /// are supported.
    pub fn record_delimiter(&self) -> String {
        self.record_delimiter
            .clone()
            .filter(|value| !is_none_option(value))
            .unwrap_or_else(|| "\n".to_string())
    }

    /// `FIELD_OPTIONALLY_ENCLOSED_BY`; `NONE` disables quoting entirely.
    pub fn enclosure(&self) -> Option<char> {
        match self.field_optionally_enclosed_by.as_deref() {
            None => Some('"'),
            Some(value) if is_none_option(value) => None,
            Some(value) => value.chars().next(),
        }
    }

    /// `ESCAPE`; when unset, enclosed quotes are escaped by doubling them.
    pub fn escape(&self) -> Option<char> {
        match self.escape.as_deref() {
            None => None,
            Some(value) if is_none_option(value) => None,
            Some(value) => value.chars().next(),
        }
    }

    pub fn escape_unenclosed(&self) -> Option<char> {
        match self.escape_unenclosed_field.as_deref() {
            None => Some('\\'),
            Some(value) if is_none_option(value) => None,
            Some(value) => value.chars().next(),
        }
    }

    /// Strings that represent `NULL`; defaults to Snowflake's `\N`.
    pub fn null_sequences(&self) -> Vec<String> {
        if self.null_if.is_empty() {
            vec!["\\N".to_string()]
        } else {
            self.null_if.clone()
        }
    }

    pub fn binary_format(&self) -> &str {
        self.binary_format.as_deref().unwrap_or("HEX")
    }
}

fn is_none_option(value: &str) -> bool {
    value.trim().eq_ignore_ascii_case("none")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageDefinition {
    pub name: String,
    /// The spelling the stage was created with.
    ///
    /// The name above is the upper-cased form of that spelling, which cannot say
    /// whether `CREATE STAGE "StgMixed"` or `CREATE STAGE stgmixed` created it:
    /// `SHOW STAGES` and the duplicate-object message report the stored spelling
    /// (`sql-reference/sql/create-stage`). A sidecar without the field reads as
    /// `None`, and the key is then the spelling a live account reports for a name
    /// created unquoted.
    #[serde(default)]
    pub display: Option<String>,
    /// `URL = 'file:///...'` for a stage whose data lives outside the catalog.
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub file_format: StageFileFormat,
    /// `true` when `CREATE STAGE` stated `TYPE` (or `FORMAT_TYPE`) explicitly.
    ///
    /// [`StageFileFormat`] materializes every default, so the struct alone cannot
    /// tell `CREATE STAGE s` (nothing stated: a read infers the file type from the
    /// staged files' extensions) from `CREATE STAGE s FILE_FORMAT = (TYPE = CSV)`
    /// (the stage pins CSV). A sidecar without the field reads as `false`, which is
    /// the documented Snowflake behaviour for a stage that was
    /// created without a `TYPE`.
    #[serde(default)]
    pub file_type_stated: bool,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub created_on: Option<i64>,
}

impl StageDefinition {
    /// The name to report for the stage: the created spelling, or the key.
    pub fn display_name(&self) -> String {
        self.display.clone().unwrap_or_else(|| self.name.clone())
    }

    pub fn read(path: &Path) -> Option<Self> {
        let contents = std::fs::read_to_string(path.join(STAGE_SIDECAR)).ok()?;
        serde_json::from_str(&contents).ok()
    }

    pub fn write(&self, path: &Path) -> Result<(), EmulatorError> {
        std::fs::create_dir_all(path)?;
        std::fs::write(path.join(STAGE_SIDECAR), serde_json::to_vec_pretty(self)?)?;
        Ok(())
    }

    /// Directory holding the stage's files: the catalog directory, or the
    /// `file://` target when `URL` was given.
    pub fn data_dir(&self, catalog_dir: &Path) -> PathBuf {
        match self.url.as_deref() {
            Some(url) => file_url_path(url).unwrap_or_else(|| catalog_dir.to_path_buf()),
            None => catalog_dir.to_path_buf(),
        }
    }
}

pub fn file_url_path(url: &str) -> Option<PathBuf> {
    let trimmed = url.trim().trim_matches('\'');
    let path = trimmed.strip_prefix("file://").unwrap_or(trimmed);
    if !path.starts_with('/') {
        return None;
    }
    Some(PathBuf::from(percent_decode(path)))
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let Ok(byte) = u8::from_str_radix(&value[index + 1..index + 3], 16)
        {
            output.push(byte);
            index += 3;
            continue;
        }
        output.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&output).to_string()
}

/// A parsed `@stage[/path]` reference, resolved against a session namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageReference {
    pub database: String,
    pub schema: String,
    /// `~` for the user stage, `%TABLE` for a table stage, otherwise the name.
    pub name: String,
    /// Sub-path inside the stage, without leading or trailing separators.
    pub path: String,
    /// Reference text as written, minus the leading `@`.
    pub text: String,
}

impl StageReference {
    pub fn is_user(&self) -> bool {
        self.name == "~"
    }

    pub fn is_table(&self) -> bool {
        self.name.starts_with('%')
    }

    pub fn table_name(&self) -> &str {
        self.name.trim_start_matches('%')
    }

    /// `<name>/<path>` form used by `LIST` and `COPY INTO` output.
    pub fn display_name(&self) -> String {
        if self.path.is_empty() {
            self.name.clone()
        } else {
            format!("{}/{}", self.name, self.path)
        }
    }

    pub fn sub_path(&self) -> PathBuf {
        let mut path = PathBuf::new();
        for segment in self.path.split('/').filter(|segment| !segment.is_empty()) {
            path.push(normalize_segment(segment));
        }
        path
    }
}

fn normalize_segment(segment: &str) -> String {
    let unquoted = segment.trim().trim_matches('"').trim_matches('\'');
    unquoted.to_string()
}

/// Parse `@name`, `@db.schema.name`, `@~`, `@%table` plus an optional path.
pub fn parse_stage_reference(
    raw: &str,
    database: &str,
    schema: &str,
) -> Result<StageReference, EmulatorError> {
    let trimmed = raw.trim();
    let Some(rest) = trimmed.strip_prefix('@') else {
        return Err(EmulatorError::Sql(format!(
            "'{raw}' is not a stage reference; it must start with '@'"
        )));
    };
    if rest.is_empty() {
        return Err(EmulatorError::Sql("empty stage reference".to_string()));
    }

    let (head, path) = split_head_and_path(rest);
    let path = validate_sub_path(path)?;

    if head == "~" {
        return Ok(StageReference {
            database: database.to_uppercase(),
            schema: schema.to_uppercase(),
            name: "~".to_string(),
            path,
            text: rest.to_string(),
        });
    }

    if let Some(table) = head.strip_prefix('%') {
        if table.is_empty() {
            return Err(EmulatorError::Sql(
                "table stage reference is missing a table name".to_string(),
            ));
        }
        let parts = table.split('.').map(str::to_string).collect::<Vec<_>>();
        let (table_database, table_schema, table_name) = match parts.as_slice() {
            [name] => (database.to_uppercase(), schema.to_uppercase(), name.clone()),
            [schema_name, name] => (
                database.to_uppercase(),
                schema_name.to_uppercase(),
                name.clone(),
            ),
            [database_name, schema_name, name] => (
                database_name.to_uppercase(),
                schema_name.to_uppercase(),
                name.clone(),
            ),
            _ => {
                return Err(EmulatorError::Sql(format!(
                    "invalid table stage reference '@{rest}'"
                )));
            }
        };
        return Ok(StageReference {
            database: table_database,
            schema: table_schema,
            name: format!("%{}", table_name.to_uppercase()),
            path,
            text: rest.to_string(),
        });
    }

    let parts = head.split('.').map(str::to_string).collect::<Vec<_>>();
    let (stage_database, stage_schema, stage_name) = match parts.as_slice() {
        [name] => (database.to_uppercase(), schema.to_uppercase(), name.clone()),
        [schema_name, name] => (
            database.to_uppercase(),
            schema_name.to_uppercase(),
            name.clone(),
        ),
        [database_name, schema_name, name] => (
            database_name.to_uppercase(),
            schema_name.to_uppercase(),
            name.clone(),
        ),
        _ => {
            return Err(EmulatorError::Sql(format!(
                "invalid stage reference '@{rest}'"
            )));
        }
    };
    if stage_name.is_empty() {
        return Err(EmulatorError::Sql(format!(
            "invalid stage reference '@{rest}'"
        )));
    }
    Ok(StageReference {
        database: stage_database,
        schema: stage_schema,
        name: stage_name.to_uppercase(),
        path,
        text: rest.to_string(),
    })
}

fn split_head_and_path(rest: &str) -> (&str, &str) {
    match rest.split_once('/') {
        Some((head, path)) => (head, path),
        None => (rest, ""),
    }
}

fn validate_sub_path(path: &str) -> Result<String, EmulatorError> {
    let mut segments = Vec::new();
    for segment in path.split('/') {
        if segment.is_empty() || segment == "." {
            continue;
        }
        if segment == ".." {
            return Err(EmulatorError::Sql(
                "stage paths may not contain '..'".to_string(),
            ));
        }
        segments.push(segment.to_string());
    }
    Ok(segments.join("/"))
}

/// Resolved on-disk location plus the format to load it with.
#[derive(Debug, Clone)]
pub struct ResolvedStage {
    pub reference: StageReference,
    /// The stage's own directory, without the reference's path. A `GET` reports
    /// this as the transfer location and names files relative to it, because the
    /// client joins the two and creates the location as a directory when it
    /// cannot see one.
    pub root: PathBuf,
    /// `root` with the reference's path appended: what a read of
    /// `@stage/path` lists.
    pub directory: PathBuf,
    pub file_format: StageFileFormat,
    /// Whether the stage itself pinned a `TYPE`; when it did not, a read infers
    /// the type from the staged files' extensions (see `engine/stage_file_format`).
    pub file_type_stated: bool,
}

impl CatalogStore {
    pub(super) fn stage_storage(
        &self,
    ) -> &std::sync::Arc<tokio::sync::RwLock<HashMap<String, HashMap<String, StageDefinition>>>>
    {
        &self.stages
    }

    pub async fn stage_definition(
        &self,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Option<StageDefinition> {
        self.stage_storage()
            .read()
            .await
            .get(&stage_key(database, schema))
            .and_then(|stages| stages.get(&normalize(name)))
            .cloned()
    }

    pub async fn stage_names(&self, database: &str, schema: &str) -> Vec<String> {
        let mut names: Vec<String> = self
            .stage_storage()
            .read()
            .await
            .get(&stage_key(database, schema))
            .map(|stages| stages.values().map(|stage| stage.name.clone()).collect())
            .unwrap_or_default();
        names.sort();
        names
    }

    pub fn stage_dir(&self, database: &str, schema: &str, name: &str) -> PathBuf {
        self.schema_path(database, schema)
            .join(STAGES_DIR)
            .join(normalize(name))
    }

    pub fn user_stage_dir(&self, user: &str) -> PathBuf {
        self.root().join(USER_STAGE_ROOT).join(normalize(user))
    }

    pub fn table_stage_dir(&self, database: &str, schema: &str, table: &str) -> PathBuf {
        self.table_path(database, schema, table)
            .join(TABLE_STAGE_DIR)
    }

    pub async fn create_stage(
        &self,
        database: &str,
        schema: &str,
        definition: StageDefinition,
        or_replace: bool,
    ) -> Result<StageDefinition, EmulatorError> {
        validate_path_identifier("stage", &definition.name)?;
        if normalize(schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        self.ensure_schema(database, schema).await?;
        let key = normalize(&definition.name);
        let catalog_dir = self.stage_dir(database, schema, &definition.name);
        {
            let mut stages = self.stage_storage().write().await;
            let entry = stages.entry(stage_key(database, schema)).or_default();
            if entry.contains_key(&key) && !or_replace {
                // The stored spelling, which the engine also reports with the
                // qualification the statement wrote.
                return Err(EmulatorError::ObjectExists(definition.display_name()));
            }
            entry.insert(key.clone(), definition.clone());
        }
        std::fs::create_dir_all(&catalog_dir)?;
        definition.write(&catalog_dir)?;
        let data_dir = definition.data_dir(&catalog_dir);
        std::fs::create_dir_all(&data_dir)?;
        Ok(definition)
    }

    pub async fn drop_stage(
        &self,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Result<bool, EmulatorError> {
        validate_path_identifier("database", database)?;
        validate_path_identifier("schema", schema)?;
        validate_path_identifier("stage", name)?;
        if normalize(schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        let catalog_dir = self.stage_dir(database, schema, name);
        let removed_definition = {
            let mut stages = self.stage_storage().write().await;
            stages
                .get_mut(&stage_key(database, schema))
                .and_then(|entry| entry.remove(&normalize(name)))
        };
        if catalog_dir.exists() {
            let data_dir = removed_definition
                .as_ref()
                .map(|definition| definition.data_dir(&catalog_dir));
            // Only delete the data directory when it belongs to the catalog;
            // `URL = 'file://...'` stages point at files we do not own.
            if data_dir.as_deref().is_none_or(|dir| dir == catalog_dir) {
                std::fs::remove_dir_all(&catalog_dir)?;
            } else {
                remove_dir_if_empty(&catalog_dir);
            }
        }
        // The schema's stage directory goes once the last stage has, so a schema
        // that drops all its stages looks like one that never had any.
        if let Some(parent) = catalog_dir.parent() {
            remove_dir_if_empty(parent);
        }
        Ok(removed_definition.is_some())
    }

    /// Resolve `@stage[/path]` to its directory and file format.
    pub async fn resolve_stage(
        &self,
        database: &str,
        schema: &str,
        user: &str,
        reference: &str,
    ) -> Result<ResolvedStage, EmulatorError> {
        let reference = parse_stage_reference(reference, database, schema)?;
        validate_path_identifier("database", &reference.database)?;
        validate_path_identifier("schema", &reference.schema)?;
        if reference.is_user() {
            validate_path_identifier("user", user)?;
        } else if reference.is_table() {
            validate_path_identifier("table", reference.table_name())?;
        } else {
            validate_path_identifier("stage", &reference.name)?;
        }
        let (directory, file_format, file_type_stated) = if reference.is_user() {
            (self.user_stage_dir(user), StageFileFormat::default(), false)
        } else if reference.is_table() {
            // The table's own storage key: two tables whose names differ only by
            // case have separate staging areas, and the reference is text the
            // planner never sees.
            let table = self.resolve_storage_key(
                &reference.database,
                &reference.schema,
                reference.table_name(),
            );
            self.lookup_table_provider(&reference.database, &reference.schema, &table)
                .await
                .ok_or_else(|| {
                    EmulatorError::ObjectNotFound(format!(
                        "{}.{}.{}",
                        reference.database, reference.schema, table
                    ))
                })?;
            (
                self.table_stage_dir(&reference.database, &reference.schema, &table),
                StageFileFormat::default(),
                false,
            )
        } else {
            let definition = self
                .stage_definition(&reference.database, &reference.schema, &reference.name)
                .await
                .ok_or_else(|| {
                    EmulatorError::ObjectNotFound(format!(
                        "{}.{}.{}",
                        reference.database, reference.schema, reference.name
                    ))
                })?;
            let catalog_dir =
                self.stage_dir(&reference.database, &reference.schema, &definition.name);
            let directory = definition.data_dir(&catalog_dir);
            (
                directory,
                definition.file_format.clone(),
                definition.file_type_stated,
            )
        };
        let root = directory;
        // `Path::join("")` appends a separator, and a stage without a path must
        // report the root it already is: both payloads to a client name the same
        // directory.
        let sub_path = reference.sub_path();
        let directory = if sub_path.as_os_str().is_empty() {
            root.clone()
        } else {
            root.join(sub_path)
        };
        Ok(ResolvedStage {
            reference,
            root,
            directory,
            file_format,
            file_type_stated,
        })
    }

    pub(super) async fn load_stages(&self) -> Result<(), EmulatorError> {
        let root = self.root().to_path_buf();
        if !root.is_dir() {
            return Ok(());
        }
        for database_entry in std::fs::read_dir(&root)? {
            let database_entry = database_entry?;
            if !database_entry.file_type()?.is_dir() {
                continue;
            }
            let database = database_entry.file_name().to_string_lossy().to_string();
            if database == USER_STAGE_ROOT
                || database == "information_schema"
                || database.starts_with('.')
            {
                continue;
            }
            for schema_entry in std::fs::read_dir(database_entry.path())? {
                let schema_entry = schema_entry?;
                if !schema_entry.file_type()?.is_dir() {
                    continue;
                }
                let schema = schema_entry.file_name().to_string_lossy().to_string();
                if schema == "information_schema" || schema.starts_with('.') {
                    continue;
                }
                let stages_dir = schema_entry.path().join(STAGES_DIR);
                move_legacy_stage_dirs(&schema_entry.path(), &stages_dir)?;
                if !stages_dir.is_dir() {
                    continue;
                }
                for stage_entry in std::fs::read_dir(&stages_dir)? {
                    let stage_entry = stage_entry?;
                    if !stage_entry.file_type()?.is_dir() {
                        continue;
                    }
                    let Some(definition) = StageDefinition::read(&stage_entry.path()) else {
                        continue;
                    };
                    let _ = self.ensure_database(&database).await?;
                    let _ = self.ensure_schema(&database, &schema).await?;
                    self.stage_storage()
                        .write()
                        .await
                        .entry(stage_key(&database, &schema))
                        .or_default()
                        .insert(normalize(&definition.name), definition);
                }
            }
        }
        Ok(())
    }

    pub(super) async fn forget_schema_stages(&self, database: &str, schema: &str) {
        self.stage_storage()
            .write()
            .await
            .remove(&stage_key(database, schema));
    }

    pub(super) async fn forget_database_stages(&self, database: &str) {
        let prefix = format!("{}.", normalize(database));
        self.stage_storage()
            .write()
            .await
            .retain(|key, _| !key.starts_with(&prefix));
    }
}

fn stage_key(database: &str, schema: &str) -> String {
    format!("{}.{}", normalize(database), normalize(schema))
}

/// Move a stage directory at `<schema>/<name>` into `<schema>/.sfemu_stages/`.
///
/// A directory in the schema's own tree that carries the stage sidecar holds a
/// stage's files and nothing else — a stage and a table may share a name, but not
/// a directory — so moving it whole keeps the stage's files with its definition.
fn move_legacy_stage_dirs(schema_dir: &Path, stages_dir: &Path) -> Result<(), EmulatorError> {
    for entry in std::fs::read_dir(schema_dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let legacy = entry.path();
        if !legacy.join(STAGE_SIDECAR).is_file() {
            continue;
        }
        let target = stages_dir.join(entry.file_name());
        if target.exists() {
            tracing::warn!(
                "{} and {} both hold a stage definition; reading the first",
                legacy.display(),
                target.display()
            );
            continue;
        }
        std::fs::create_dir_all(stages_dir)?;
        std::fs::rename(&legacy, &target)?;
    }
    Ok(())
}

fn remove_dir_if_empty(path: &Path) {
    let empty = std::fs::read_dir(path)
        .map(|mut entries| entries.next().is_none())
        .unwrap_or(false);
    if empty {
        let _ = std::fs::remove_dir(path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_named_user_and_table_stages() {
        let named = parse_stage_reference("@my_stage/sub/dir", "db", "public").unwrap();
        assert_eq!(named.name, "MY_STAGE");
        assert_eq!(named.path, "sub/dir");
        assert_eq!(named.database, "DB");
        assert_eq!(named.schema, "PUBLIC");

        let qualified = parse_stage_reference("@other.s2", "db", "public").unwrap();
        assert_eq!(qualified.schema, "OTHER");
        assert_eq!(qualified.name, "S2");

        let full = parse_stage_reference("@a.b.c", "db", "public").unwrap();
        assert_eq!(full.database, "A");
        assert_eq!(full.schema, "B");
        assert_eq!(full.name, "C");

        let user = parse_stage_reference("@~/exports", "db", "public").unwrap();
        assert!(user.is_user());
        assert_eq!(user.path, "exports");

        let table = parse_stage_reference("@%t1/raw", "db", "public").unwrap();
        assert!(table.is_table());
        assert_eq!(table.table_name(), "T1");
        assert_eq!(table.path, "raw");
    }

    #[test]
    fn rejects_parent_traversal_and_missing_at() {
        assert!(parse_stage_reference("@s/../etc", "db", "public").is_err());
        assert!(parse_stage_reference("s1", "db", "public").is_err());
        assert!(parse_stage_reference("@", "db", "public").is_err());
    }

    #[test]
    fn parses_file_urls() {
        assert_eq!(
            file_url_path("file:///tmp/stage"),
            Some(PathBuf::from("/tmp/stage"))
        );
        assert_eq!(
            file_url_path("file:///tmp/a%20b"),
            Some(PathBuf::from("/tmp/a b"))
        );
        assert_eq!(file_url_path("s3://bucket/path"), None);
    }
}
