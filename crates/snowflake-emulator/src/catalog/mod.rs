use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock as StdRwLock, Weak};

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::memory::{
    MemoryCatalogProvider, MemoryCatalogProviderList, MemorySchemaProvider,
};
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider};
use datafusion::datasource::TableProvider;
use deltalake::DeltaTable;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use url::Url;

use crate::error::EmulatorError;
use crate::model::types::{ColumnIdentity, DeclaredColumn, SnowflakeType};

mod file_format;
mod function;
mod information_schema;
mod procedure;
mod semantic_view;
mod sequence;
pub mod snapshots;
mod stage;
mod table;
mod temp;
mod txn;
mod view;

pub use file_format::{FILE_FORMAT_DIR, FILE_FORMAT_SIDECAR, FileFormatDefinition};
pub use function::{
    FUNCTION_DIR, FUNCTION_SIDECAR, FunctionArgument, FunctionColumn, FunctionDefinition,
    FunctionReturn, parse_type_text_public, parsed_signature_key, signature_key,
};
pub use information_schema::{InfoSchemaView, InformationSchemaTable};
pub use procedure::{
    PROCEDURE_DIR, PROCEDURE_SIDECAR, ProcedureArgument, ProcedureArgumentMode,
    ProcedureDefinition, parsed_signature_key as parsed_procedure_signature_key,
};
pub use semantic_view::{
    LogicalTable, NamedDefinition, Relationship, SEMANTIC_VIEW_SIDECAR, SemanticViewDefinition,
};
pub(crate) use sequence::SequenceCache;
use sequence::reserve_cache_values;
pub use sequence::{SEQUENCE_DIR, SEQUENCE_SIDECAR, SequenceDefinition};
pub use stage::{
    ResolvedStage, StageDefinition, StageFileFormat, StageFileType, StageReference,
    TABLE_STAGE_DIR, USER_STAGE_ROOT, file_url_path, parse_stage_reference,
};
pub use table::SnowflakeTable;
// One parser for the `TIME`/`Time64` text form, shared with the wire encoder so
// the two layers cannot disagree about it.
pub(crate) use table::parse_time_nanos;
pub use temp::{SessionCatalogList, TEMP_ROOT, TempStore};
pub use txn::{
    LockRow, TXN_ROOT, TableKey, TransactionRecord, TransactionState, TxnHold, TxnRegistry,
    TxnStore, next_transaction_id, table_key,
};
pub use view::{VIEW_SIDECAR, ViewDefinition};

#[derive(Debug, Clone)]
pub struct DeltaStats {
    pub row_count: Option<i64>,
    pub bytes: Option<i64>,
    pub created_micros: Option<i64>,
    pub last_altered_micros: Option<i64>,
}

/// Statistics as stored next to a table (`.sfemu_stats.json`).
const STATS_SIDECAR: &str = ".sfemu_stats.json";

/// Last values handed out to a table's `AUTOINCREMENT`/`IDENTITY` columns,
/// keyed by the column's storage key, stored next to the table.
const IDENTITY_SIDECAR: &str = ".sfemu_identities.json";

/// How many commits may sit after the last checkpoint.
const CHECKPOINT_INTERVAL_PROPERTY: &str = "delta.checkpointInterval";
const CHECKPOINT_INTERVAL: u64 = 10;

/// Properties of a commit the emulator makes itself.
///
/// The post-commit hook is what writes a checkpoint, and a log without one is
/// replayed in full by every statement. Expired-log cleanup is switched off: it
/// lists the log directory on every commit, which is a per-statement cost that grows
/// with the commit count, and nothing it could delete is older than Delta's default
/// retention anyway. The maintenance pass owns log retirement.
pub(crate) fn commit_properties() -> deltalake::kernel::transaction::CommitProperties {
    deltalake::kernel::transaction::CommitProperties::default()
        .with_create_checkpoint(true)
        .with_cleanup_expired_logs(Some(false))
}

/// Identity of a statistics file (mtime in nanoseconds, length) and the numbers
/// read from it.
type CachedStats = ((u128, u64), DeltaStats);

/// Write a table's statistics sidecar (shared with `SnowflakeTable`).
///
/// The version is passed in rather than read back from the log: every caller
/// already has the handle it computed the statistics from, and a directory scan per
/// written statement is the kind of cost that grows with a table's commit count.
pub(crate) fn write_stats(path: &Path, version: u64, stats: &DeltaStats) {
    StatsSidecar::of(stats, version).write(path).ok();
}

/// Highest `NNNNN.json` commit in the transaction log; a directory scan, which
/// decides whether a statistics sidecar is current.
pub(crate) fn latest_log_version(path: &Path) -> Option<u64> {
    let mut latest = None;
    for entry in std::fs::read_dir(path.join("_delta_log")).ok()? {
        let name = entry.ok()?.file_name();
        let name = name.to_string_lossy();
        if let Some(stem) = name.strip_suffix(".json")
            && let Ok(version) = stem.parse::<u64>()
        {
            latest = Some(latest.map_or(version, |current: u64| current.max(version)));
        }
    }
    latest
}

/// Identity of a table's statistics file: last write time and length.
fn sidecar_identity(path: &Path) -> Option<(u128, u64)> {
    let metadata = std::fs::metadata(path.join(STATS_SIDECAR)).ok()?;
    let modified = metadata.modified().ok()?;
    let nanos = modified
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_nanos();
    Some((nanos, metadata.len()))
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct StatsSidecar {
    /// Transaction-log version these numbers describe, so a sidecar written by an
    /// older build (or one a write failed to refresh) is detected and recomputed
    /// instead of being served stale.
    version: u64,
    row_count: Option<i64>,
    bytes: Option<i64>,
    created_micros: Option<i64>,
    last_altered_micros: Option<i64>,
}

impl StatsSidecar {
    fn read(path: &Path) -> Option<Self> {
        let contents = std::fs::read_to_string(path.join(STATS_SIDECAR)).ok()?;
        serde_json::from_str(&contents).ok()
    }

    fn write(&self, path: &Path) -> std::io::Result<()> {
        std::fs::write(path.join(STATS_SIDECAR), serde_json::to_vec_pretty(self)?)
    }
}

impl StatsSidecar {
    fn of(stats: &DeltaStats, version: u64) -> Self {
        Self {
            version,
            row_count: stats.row_count,
            bytes: stats.bytes,
            created_micros: stats.created_micros,
            last_altered_micros: stats.last_altered_micros,
        }
    }
}

impl From<StatsSidecar> for DeltaStats {
    fn from(sidecar: StatsSidecar) -> Self {
        Self {
            row_count: sidecar.row_count,
            bytes: sidecar.bytes,
            created_micros: sidecar.created_micros,
            last_altered_micros: sidecar.last_altered_micros,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CatalogSnapshot {
    pub databases: Vec<DatabaseSnapshot>,
}

#[derive(Debug, Clone)]
pub struct DatabaseSnapshot {
    pub name: String,
    /// The name the database was created under: upper-cased for an unquoted
    /// identifier, as written for a quoted one.
    pub display: String,
    /// `CREATE TRANSIENT DATABASE`, recorded by a marker file.
    pub is_transient: bool,
    /// Epoch millis of the `CREATE DATABASE`, when [`CREATED_MARKER`] records it.
    pub created_millis: Option<i64>,
    pub schemas: Vec<SchemaSnapshot>,
}

#[derive(Debug, Clone)]
pub struct SchemaSnapshot {
    pub name: String,
    /// The name the schema was created under, like [`DatabaseSnapshot::display`].
    pub display: String,
    /// `CREATE TRANSIENT SCHEMA`, recorded by a marker file.
    pub is_transient: bool,
    /// Epoch millis of the `CREATE SCHEMA`, when [`CREATED_MARKER`] records it.
    pub created_millis: Option<i64>,
    pub tables: Vec<TableSnapshot>,
    pub views: Vec<ViewDefinition>,
}

/// Marker written inside a database or schema directory to record that it was
/// created with `CREATE TRANSIENT {DATABASE,SCHEMA}`.
const TRANSIENT_MARKER: &str = ".sfemu_transient";

/// Sidecar inside a database or schema directory holding the name the namespace
/// was created under.
///
/// The directory name is the folded key, which cannot say whether
/// `CREATE SCHEMA "MixedSchema"` or `CREATE SCHEMA mixedSchema` created it; the
/// stored spelling is what `SHOW SCHEMAS` and `INFORMATION_SCHEMA` report.
const NAME_MARKER: &str = ".sfemu_name";

/// Marker inside a database or schema directory holding the epoch millis at
/// which the namespace was created, in the same spirit as [`NAME_MARKER`]:
/// `SHOW DATABASES`, `SHOW SCHEMAS`, `INFORMATION_SCHEMA.DATABASES` and
/// `INFORMATION_SCHEMA.SCHEMATA` report it, and a directory created before this
/// marker existed carries none, so its `created_on` is NULL rather than the time
/// it was first opened.
const CREATED_MARKER: &str = ".sfemu_created";

#[derive(Debug, Clone)]
pub struct TableSnapshot {
    pub name: String,
    pub columns: Vec<DeclaredColumn>,
    pub path: PathBuf,
    pub properties: TableProperties,
}

impl From<&DeclaredColumn> for SidecarColumn {
    fn from(column: &DeclaredColumn) -> Self {
        Self {
            name: column.name.clone(),
            sql_type: column.snowflake_type.sql_type(),
            display: column.display.clone(),
            nullable: column.nullable,
            default_sql: column.default_sql.clone(),
            default_locked: column.default_locked,
            identity: column.identity.as_ref().map(|identity| SidecarIdentity {
                start: identity.start,
                step: identity.step,
                order: identity.order,
            }),
            comment: column.comment.clone(),
            collation: column.collation.clone(),
            primary_key: column.primary_key,
            unique: column.unique,
            check_sql: column.check_sql.clone(),
            references: column.references.clone(),
            inferred_type: column.inferred_type,
        }
    }
}

impl SidecarColumn {
    fn into_declared(self) -> Option<DeclaredColumn> {
        Some(DeclaredColumn {
            snowflake_type: parse_sql_type(&self.sql_type)?,
            name: self.name,
            display: self.display,
            nullable: self.nullable,
            default_sql: self.default_sql,
            default_locked: self.default_locked,
            identity: self.identity.map(|identity| ColumnIdentity {
                start: identity.start,
                step: identity.step,
                order: identity.order,
            }),
            comment: self.comment,
            collation: self.collation,
            primary_key: self.primary_key,
            unique: self.unique,
            check_sql: self.check_sql,
            references: self.references,
            inferred_type: self.inferred_type,
            computed_text_length: false,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SchemaSidecar {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    properties: Option<TableProperties>,
    columns: Vec<SidecarColumn>,
}

/// Delta table property holding the declared Snowflake column types. This is
/// the authoritative schema record: without it a semi-structured column would
/// come back as `VARCHAR` because the Arrow storage type is `Utf8`.
pub const COLUMN_TYPES_PROPERTY: &str = "sfemu.column_types";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SidecarColumn {
    name: String,
    #[serde(rename = "type")]
    sql_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    display: Option<String>,
    #[serde(default = "default_true")]
    nullable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    default_sql: Option<String>,
    #[serde(default)]
    default_locked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    identity: Option<SidecarIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    comment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    collation: Option<String>,
    #[serde(default)]
    primary_key: bool,
    #[serde(default)]
    unique: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    check_sql: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    references: Option<String>,
    #[serde(default)]
    inferred_type: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SidecarIdentity {
    start: i64,
    step: i64,
    order: bool,
}

fn default_true() -> bool {
    true
}

/// Physical table kind, mirroring the Snowflake `kind` column of `SHOW TABLES`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableKind {
    #[default]
    Permanent,
    Transient,
    Temporary,
}

impl TableKind {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Permanent => "TABLE",
            Self::Transient => "TRANSIENT",
            Self::Temporary => "TEMPORARY",
        }
    }

    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Transient)
    }

    pub fn is_temporary(&self) -> bool {
        matches!(self, Self::Temporary)
    }

    /// Value reported by `INFORMATION_SCHEMA.TABLES.table_type`.
    pub fn table_type(&self) -> &'static str {
        match self {
            Self::Temporary => "TEMPORARY TABLE",
            _ => "BASE TABLE",
        }
    }

    /// Value reported by `INFORMATION_SCHEMA.TABLES.is_transient`.
    pub fn is_transient_flag(&self) -> &'static str {
        if self.is_transient() { "YES" } else { "NO" }
    }

    /// Value reported by `INFORMATION_SCHEMA.TABLES.is_temporary`.
    pub fn is_temporary_flag(&self) -> &'static str {
        if self.is_temporary() { "YES" } else { "NO" }
    }
}

/// Kind of a constraint recorded on a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConstraintKind {
    PrimaryKey,
    Unique,
    ForeignKey,
    Check,
}

impl ConstraintKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::PrimaryKey => "PRIMARY KEY",
            Self::Unique => "UNIQUE",
            Self::ForeignKey => "FOREIGN KEY",
            Self::Check => "CHECK",
        }
    }
}

/// One constraint as declared on a table.
///
/// Column flags on [`DeclaredColumn`] stay the source of truth for `DESCRIBE`
/// and nullability; this record keeps the constraint's identity (its name), its
/// column list, and — for `CHECK` — the expression that has to hold on writes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConstraintDefinition {
    /// Snowflake display name; `None` means Snowflake generated one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub kind: ConstraintKind,
    /// Storage keys of the constrained columns, in declaration order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    /// `CHECK` expression, rendered as SQL exactly as the user wrote it (used
    /// by `DESCRIBE`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expression: Option<String>,
    /// The same `CHECK` expression after the engine's function/identifier
    /// rewrites, used on the write path. `None` for constraints recorded before
    /// this field existed (the expression is then used as-is).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enforced_sql: Option<String>,
    /// `FOREIGN KEY` target, rendered as `TABLE(COL, ...)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<String>,
    /// `FOREIGN KEY ... ON UPDATE <rule>`; `None` is the documented default,
    /// `NO ACTION`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_rule: Option<String>,
    /// `FOREIGN KEY ... ON DELETE <rule>`; `None` is the documented default,
    /// `NO ACTION`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_rule: Option<String>,
    /// `FOREIGN KEY ... MATCH <kind>`; `None` is the documented default, `FULL`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_option: Option<String>,
    /// `RELY` property; metadata only, as on standard tables.
    #[serde(default)]
    pub rely: bool,
}

impl ConstraintDefinition {
    pub fn check(name: Option<String>, expression: String, columns: Vec<String>) -> Self {
        Self {
            name,
            kind: ConstraintKind::Check,
            columns,
            expression: Some(expression),
            enforced_sql: None,
            references: None,
            update_rule: None,
            delete_rule: None,
            match_option: None,
            rely: false,
        }
    }

    /// The parsed `FOREIGN KEY` target, or `None` for a constraint that is not
    /// a foreign key (or whose stored target predates this parser).
    ///
    /// The rendered [`Self::references`] text is the only stored form, so every
    /// surface that needs the referenced parts parses it here.
    pub fn foreign_key_reference(&self) -> Option<ForeignKeyReference> {
        if self.kind != ConstraintKind::ForeignKey {
            return None;
        }
        parse_foreign_key_reference(self.references.as_deref()?)
    }

    /// Name used in messages and by `DROP`/`RENAME CONSTRAINT` when the
    /// declaration did not name the constraint.
    pub fn resolved_name(&self, table: &str, index: usize) -> String {
        match &self.name {
            Some(name) => name.clone(),
            None => format!(
                "SYS_CONSTRAINT_{}_{}_{}",
                table.to_uppercase(),
                self.kind.label().replace(' ', "_"),
                index + 1
            ),
        }
    }
}

/// A parsed `FOREIGN KEY` target: the referenced table name parts and columns,
/// each carrying the quote style it was written with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeyReference {
    pub table: Vec<datafusion::sql::sqlparser::ast::Ident>,
    pub columns: Vec<datafusion::sql::sqlparser::ast::Ident>,
}

impl ForeignKeyReference {
    /// Storage keys (lower-cased) of the referenced table name parts.
    pub fn table_keys(&self) -> Vec<String> {
        self.table
            .iter()
            .map(|ident| ident.value.to_lowercase())
            .collect()
    }

    /// Snowflake-visible spellings of the referenced table name parts.
    pub fn table_display(&self) -> Vec<String> {
        self.table
            .iter()
            .map(crate::model::ident::display_ident)
            .collect()
    }

    /// Storage keys (lower-cased) of the referenced column names.
    pub fn column_keys(&self) -> Vec<String> {
        self.columns
            .iter()
            .map(|ident| ident.value.to_lowercase())
            .collect()
    }
}

/// Parse the stored [`ConstraintDefinition::references`] text by handing it to
/// the same parser that read the DDL: a synthetic foreign key clause keeps
/// quoting and qualified names exactly as the statement wrote them.
fn parse_foreign_key_reference(references: &str) -> Option<ForeignKeyReference> {
    use datafusion::sql::sqlparser::ast::{Statement, TableConstraint};
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    let sql = format!("CREATE TABLE sfemu_ref (a INT, FOREIGN KEY (a) REFERENCES {references})");
    let statements = Parser::parse_sql(&SnowflakeDialect {}, &sql).ok()?;
    let Some(Statement::CreateTable(create)) = statements.into_iter().next() else {
        return None;
    };
    create.constraints.into_iter().find_map(|constraint| {
        let TableConstraint::ForeignKey(foreign) = constraint else {
            return None;
        };
        Some(ForeignKeyReference {
            table: crate::model::ident::idents(&foreign.foreign_table)
                .into_iter()
                .cloned()
                .collect(),
            columns: foreign.referred_columns,
        })
    })
}

/// The Snowflake-visible name of a column storage key.
pub fn column_display_name(columns: &[DeclaredColumn], key: &str) -> String {
    columns
        .iter()
        .find(|column| column.name == key)
        .map(|column| column.display_name())
        .unwrap_or_else(|| crate::model::types::snowflake_name(key))
}

/// Table-level DDL metadata that Snowflake surfaces through `SHOW TABLES`,
/// `DESCRIBE TABLE`, and `INFORMATION_SCHEMA`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TableProperties {
    /// Snowflake display name (quoted identifiers keep their case).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default)]
    pub kind: TableKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cluster_by: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_retention_time_in_days: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_data_extension_time_in_days: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_tracking: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_ddl_collation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_schema_evolution: Option<bool>,
    /// Declared constraints, including `CHECK` expressions enforced on writes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub constraints: Vec<ConstraintDefinition>,
}

impl TableProperties {
    pub fn display(&self, name: &str) -> String {
        match &self.display_name {
            Some(display) => display.clone(),
            // A name created without a recorded display is reported upper-cased;
            // a collision key is reported without its digest, which no statement
            // wrote, so no surface ever shows it.
            None => crate::model::types::snowflake_name(strip_collision_suffix(name)),
        }
    }

    pub fn label(&self) -> &'static str {
        self.kind.label()
    }

    /// Constraints derived from the per-column flags, for tables written before
    /// constraint definitions were recorded (and for `LIKE`/`CLONE` copies of
    /// them).
    pub fn derived_constraints(columns: &[DeclaredColumn]) -> Vec<ConstraintDefinition> {
        let mut constraints = Vec::new();
        let primary_key: Vec<String> = columns
            .iter()
            .filter(|column| column.primary_key)
            .map(|column| column.name.clone())
            .collect();
        if !primary_key.is_empty() {
            constraints.push(ConstraintDefinition {
                name: None,
                kind: ConstraintKind::PrimaryKey,
                columns: primary_key,
                expression: None,
                enforced_sql: None,
                references: None,
                update_rule: None,
                delete_rule: None,
                match_option: None,
                rely: false,
            });
        }
        for column in columns {
            if column.unique {
                constraints.push(ConstraintDefinition {
                    name: None,
                    kind: ConstraintKind::Unique,
                    columns: vec![column.name.clone()],
                    expression: None,
                    enforced_sql: None,
                    references: None,
                    update_rule: None,
                    delete_rule: None,
                    match_option: None,
                    rely: false,
                });
            }
            if let Some(references) = &column.references {
                constraints.push(ConstraintDefinition {
                    name: None,
                    kind: ConstraintKind::ForeignKey,
                    columns: vec![column.name.clone()],
                    expression: None,
                    enforced_sql: None,
                    references: Some(references.clone()),
                    update_rule: None,
                    delete_rule: None,
                    match_option: None,
                    rely: false,
                });
            }
            if let Some(expression) = &column.check_sql {
                constraints.push(ConstraintDefinition::check(
                    None,
                    expression.clone(),
                    vec![column.name.clone()],
                ));
            }
        }
        constraints
    }

    /// The constraints that describe the table: the recorded definitions, or
    /// the per-column flags for a sidecar written before definitions existed.
    pub fn effective_constraints<'a>(
        &'a self,
        columns: &'a [DeclaredColumn],
    ) -> std::borrow::Cow<'a, [ConstraintDefinition]> {
        if self.constraints.is_empty() {
            std::borrow::Cow::Owned(Self::derived_constraints(columns))
        } else {
            std::borrow::Cow::Borrowed(self.constraints.as_slice())
        }
    }

    /// The `CHECK` constraints that have to hold on every written row.
    pub fn checks(&self) -> impl Iterator<Item = &ConstraintDefinition> {
        self.constraints
            .iter()
            .filter(|constraint| constraint.kind == ConstraintKind::Check)
    }

    /// Effective Time Travel retention in whole days (Permanent defaults to 1,
    /// transient/temporary to 0), matching [`SnowflakeTable::retention`].
    pub fn retention_days(&self) -> u64 {
        self.data_retention_time_in_days.unwrap_or(match self.kind {
            TableKind::Permanent => 1,
            _ => 0,
        })
    }

    /// Clustering key rendered the way Snowflake shows it in `SHOW TABLES`.
    pub fn cluster_by_display(&self) -> String {
        if self.cluster_by.is_empty() {
            return String::new();
        }
        format!("LINEAR({})", self.cluster_by.join(", "))
    }
}

#[derive(Clone)]
pub struct CatalogStore {
    root: Arc<PathBuf>,
    catalogs: Arc<dyn CatalogProviderList>,
    databases: Arc<RwLock<HashMap<String, Arc<MemoryCatalogProvider>>>>,
    /// `"<db>.<schema>"` -> normalized stage name -> definition.
    stages: Arc<RwLock<HashMap<String, HashMap<String, StageDefinition>>>>,
    /// `"<db>.<schema>"` -> normalized file format name -> definition.
    file_formats: Arc<RwLock<HashMap<String, HashMap<String, FileFormatDefinition>>>>,
    /// `"<db>.<schema>"` -> normalized sequence name -> definition.
    object_sequences: Arc<Mutex<HashMap<String, HashMap<String, SequenceDefinition>>>>,
    self_ref: OnceLock<Weak<CatalogStore>>,
    /// Sequence state per `AUTOINCREMENT`/`IDENTITY` column, keyed by
    /// [`sequence_key`]. Shared by every session so concurrent inserts cannot
    /// generate the same value twice; each table also persists its columns in
    /// [`IDENTITY_SIDECAR`] so a restart continues the sequence.
    sequences: Arc<Mutex<HashMap<String, IdentitySequenceState>>>,
    /// `"<db>.<schema>"` -> normalized view name -> definition.
    views: Arc<RwLock<HashMap<String, HashMap<String, ViewDefinition>>>>,
    /// `"<db>.<schema>"` -> name and argument types -> definition. A function is
    /// identified by its signature, so the inner key is not the name alone.
    functions: Arc<RwLock<HashMap<String, HashMap<String, FunctionDefinition>>>>,
    /// Stored procedures, keyed the same way as functions.
    procedures: Arc<RwLock<HashMap<String, HashMap<String, ProcedureDefinition>>>>,
    /// Fast path over the statistics sidecars, keyed by the file each entry was
    /// read from. Never used as an invalidation signal.
    stats_cache: Arc<RwLock<HashMap<PathBuf, CachedStats>>>,
    /// `"<db>.<schema>"` -> normalized semantic view name -> definition.
    semantic_views: Arc<RwLock<HashMap<String, HashMap<String, SemanticViewDefinition>>>>,
    /// Databases and schemas created with `TRANSIENT`, mirrored in
    /// [`TRANSIENT_MARKER`] files so the flag survives a restart.
    transient_databases: Arc<RwLock<HashSet<String>>>,
    transient_schemas: Arc<RwLock<HashSet<(String, String)>>>,
    /// `CREATE DATABASE` stored name, keyed by the folded database key.
    database_names: Arc<RwLock<HashMap<String, String>>>,
    /// `CREATE SCHEMA` stored name, keyed by `(folded database, folded schema)`.
    schema_names: Arc<RwLock<HashMap<(String, String), String>>>,
    /// Schema creation time in epoch millis, keyed like [`Self::schema_names`].
    schema_created: Arc<RwLock<HashMap<(String, String), i64>>>,
    /// Database creation time in epoch millis, keyed like
    /// [`Self::database_names`].
    database_created: Arc<RwLock<HashMap<String, i64>>>,
    /// Weak handles to every live session's temporary namespace. They are used
    /// to cascade `DROP DATABASE`/`DROP SCHEMA` across sessions.
    temp_stores: Arc<StdRwLock<Vec<Weak<TempStore>>>>,
    /// Per-table async locks: DML takes a read lock, a schema rewrite takes a
    /// write lock, so a rebuild cannot discard a concurrent write.
    table_locks: Arc<StdRwLock<HashMap<String, Weak<tokio::sync::RwLock<()>>>>>,
    /// Every transaction of this emulator, for `SHOW`/`DESCRIBE TRANSACTION` and
    /// `SYSTEM$ABORT_TRANSACTION`. It is shared through the catalog because that
    /// is what every session and the engine already hold.
    txn_registry: Arc<TxnRegistry>,
}

impl CatalogStore {
    pub async fn open(root: PathBuf) -> Result<Self, EmulatorError> {
        std::fs::create_dir_all(&root)?;
        temp::purge(&root);
        // Staged tables belong to a session that no longer exists after a
        // restart; a directory left behind is never picked up again.
        txn::purge(&root);
        // A commit interrupted between its two renames left the table parked.
        txn::recover_interrupted_swaps(&root);
        let catalogs = Arc::new(MemoryCatalogProviderList::new());
        let store = Self {
            root: Arc::new(root),
            catalogs,
            databases: Arc::new(RwLock::new(HashMap::new())),
            stages: Arc::new(RwLock::new(HashMap::new())),
            file_formats: Arc::new(RwLock::new(HashMap::new())),
            object_sequences: Arc::new(Mutex::new(HashMap::new())),
            self_ref: OnceLock::new(),
            sequences: Arc::new(Mutex::new(HashMap::new())),
            views: Arc::new(RwLock::new(HashMap::new())),
            functions: Arc::new(RwLock::new(HashMap::new())),
            procedures: Arc::new(RwLock::new(HashMap::new())),
            stats_cache: Arc::new(RwLock::new(HashMap::new())),
            semantic_views: Arc::new(RwLock::new(HashMap::new())),
            transient_databases: Arc::new(RwLock::new(HashSet::new())),
            transient_schemas: Arc::new(RwLock::new(HashSet::new())),
            database_names: Arc::new(RwLock::new(HashMap::new())),
            schema_names: Arc::new(RwLock::new(HashMap::new())),
            schema_created: Arc::new(RwLock::new(HashMap::new())),
            database_created: Arc::new(RwLock::new(HashMap::new())),
            temp_stores: Arc::new(StdRwLock::new(Vec::new())),
            table_locks: Arc::new(StdRwLock::new(HashMap::new())),
            txn_registry: Arc::new(TxnRegistry::default()),
        };
        store.load_existing().await?;
        store.load_stages().await?;
        store.load_file_formats().await?;
        store.load_sequences().await?;
        store.load_views().await?;
        store.load_functions().await?;
        store.load_procedures().await?;
        store.load_semantic_views().await?;
        Ok(store)
    }

    /// The sequence map, recovered from a poisoned lock.
    ///
    /// A panic cannot leave the map half-updated — every accessor holds the
    /// guard for a single `get`/`insert` — so poisoning only records that some
    /// unrelated caller panicked. Recovering keeps `AUTOINCREMENT` values
    /// advancing; the alternative is to hand every column a value derived from
    /// nothing, which re-issues `START` to every table in the process.
    fn sequences(&self) -> std::sync::MutexGuard<'_, HashMap<String, IdentitySequenceState>> {
        self.sequences
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Track a session's temporary namespace so namespace drops can reach it.
    pub fn register_temp_store(&self, store: &Arc<TempStore>) {
        if let Ok(mut stores) = self.temp_stores.write() {
            stores.retain(|weak| weak.strong_count() > 0);
            stores.push(Arc::downgrade(store));
        }
    }

    fn live_temp_stores(&self) -> Vec<Arc<TempStore>> {
        self.temp_stores
            .read()
            .map(|stores| stores.iter().filter_map(Weak::upgrade).collect())
            .unwrap_or_default()
    }

    /// Drop the temporary tables of every live session in a database.
    fn drop_temp_database(&self, database: &str) {
        for store in self.live_temp_stores() {
            if store.is_active() {
                // The owning session has a statement in flight; deleting its
                // files now would race the scan. It is cleaned up when the
                // session ends.
                continue;
            }
            let _ = store.drop_database(database);
        }
    }

    /// Drop the temporary tables of every live session in a schema.
    fn drop_temp_schema(&self, database: &str, schema: &str) {
        for store in self.live_temp_stores() {
            if store.is_active() {
                // See `drop_temp_database`.
                continue;
            }
            let _ = store.drop_schema(database, schema);
        }
    }

    /// The async lock guarding one table's data.
    ///
    /// DML takes the read side for the duration of its statement; a statement
    /// that rewrites the table's storage (`ALTER TABLE`, `CREATE OR ALTER`, a
    /// replacing create, truncate, drop, rename or swap) takes the write side.
    /// Entries are weak, so a lock is dropped once no statement holds or waits
    /// for it.
    pub fn table_lock(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Arc<tokio::sync::RwLock<()>> {
        self.named_lock(format!(
            "t:{}.{}.{}",
            normalize(database),
            normalize(schema),
            normalize(table)
        ))
    }

    /// A lock for an arbitrary lock key (`t:` table, `s:` schema, `d:` database).
    pub fn named_lock(&self, key: String) -> Arc<tokio::sync::RwLock<()>> {
        let mut locks = self
            .table_locks
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(lock) = locks.get(&key).and_then(Weak::upgrade) {
            return lock;
        }
        // Drop dead entries occasionally so the map stays bounded.
        if locks.len() > 64 {
            locks.retain(|_, weak| weak.strong_count() > 0);
        }
        let lock = Arc::new(tokio::sync::RwLock::new(()));
        locks.insert(key, Arc::downgrade(&lock));
        lock
    }

    /// Reserve `count` values of a column's sequence and return the first one.
    ///
    /// `start` is the clause's `START`; the first reservation starts there,
    /// regardless of values the column already holds. An `ORDER` sequence
    /// advances contiguously; a `NOORDER` sequence hands out `100`-value cache
    /// blocks through three rotating slots, so its values can interleave and
    /// skip a partially used block the way a live account's caches do. The state
    /// is shared by every session and mirrored in the table's
    /// [`IDENTITY_SIDECAR`], so concurrent inserts draw distinct values and a
    /// restart continues the sequence.
    ///
    /// `None` means the block would leave the 64-bit range, which
    /// `querying-sequences` defines as an error ("an error results and the query
    /// fails"). The whole block has to be representable, not just its first value:
    /// the callers expand `first … first + step*(count-1)` per row with unchecked
    /// arithmetic, so a block crossing the end would panic in debug and wrap to a
    /// duplicate in release. A single value at the boundary is still handed out —
    /// only the value after it is unrepresentable, so the next call reports the
    /// exhaustion.
    pub fn reserve_sequence(
        &self,
        key: &str,
        table_dir: &Path,
        column: &str,
        start: i64,
        step: i64,
        ordered: bool,
        count: i64,
    ) -> Result<Option<i64>, EmulatorError> {
        let mut sequences = self.sequences();
        let mut sidecar = read_identity_sidecar(table_dir);
        let mut state = match sequences.get(key) {
            Some(state) => state.clone(),
            None => match sidecar.get(column) {
                Some(StoredIdentity::State(state)) => state.clone(),
                Some(StoredIdentity::Last(last)) => IdentitySequenceState {
                    next_value: last.checked_add(step),
                    cache: SequenceCache::default(),
                },
                None => IdentitySequenceState {
                    next_value: Some(start),
                    cache: SequenceCache::default(),
                },
            },
        };
        let count = count.max(1) as usize;
        let Some(values) = reserve_cache_values(
            &mut state.next_value,
            step,
            ordered,
            &mut state.cache,
            None,
            count,
        ) else {
            return Ok(None);
        };
        let first = values.first().copied();
        sidecar.insert(column.to_string(), StoredIdentity::State(state.clone()));
        write_identity_sidecar(table_dir, &sidecar)?;
        sequences.insert(key.to_string(), state);
        Ok(first)
    }

    /// Forget the in-memory sequences of a table that was dropped, replaced,
    /// renamed or swapped. The sidecar lives in the table directory, so moving
    /// the directory carries the state and the next reservation reloads it.
    pub fn clear_sequences(&self, database: &str, schema: &str, table: &str) {
        let prefix = format!(
            "{}.{}.{}.",
            normalize(database),
            normalize(schema),
            normalize(table)
        );
        if let Ok(mut sequences) = self.sequences.lock() {
            sequences.retain(|key, _| !key.starts_with(&prefix));
        }
    }

    fn view_key(database: &str, schema: &str) -> String {
        format!("{}.{}", normalize(database), normalize(schema))
    }

    /// Directory holding a view's sidecar file.
    pub fn view_dir(&self, database: &str, schema: &str, name: &str) -> PathBuf {
        self.table_path(database, schema, name)
    }

    /// Store (or replace) a view definition.
    pub async fn define_view(
        &self,
        database: &str,
        schema: &str,
        definition: ViewDefinition,
    ) -> Result<(), EmulatorError> {
        // A folded key holds one object, so a view whose name folds onto a table's
        // — or another spelling of the same name — is stored under its own key.
        let key = self.allocate_storage_key(database, schema, &definition.name, &definition.name);
        definition.write(&self.view_dir(database, schema, &key))?;
        self.views
            .write()
            .await
            .entry(Self::view_key(database, schema))
            .or_default()
            .insert(key, definition);
        Ok(())
    }

    /// A view definition, if the schema holds one with this name.
    pub async fn view_definition(
        &self,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Option<ViewDefinition> {
        self.views
            .read()
            .await
            .get(&Self::view_key(database, schema))
            .and_then(|views| views.get(&normalize(name)))
            .cloned()
    }

    /// Every view of a schema, ordered by name.
    pub async fn view_definitions(&self, database: &str, schema: &str) -> Vec<ViewDefinition> {
        let mut views = self
            .views
            .read()
            .await
            .get(&Self::view_key(database, schema))
            .map(|views| views.values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        views.sort_by(|left, right| left.name.cmp(&right.name));
        views
    }

    /// Remove a view. `true` when it existed.
    pub async fn drop_view(&self, database: &str, schema: &str, name: &str) -> bool {
        let removed = self
            .views
            .write()
            .await
            .entry(Self::view_key(database, schema))
            .or_default()
            .remove(&normalize(name))
            .is_some();
        if removed {
            let _ = std::fs::remove_dir_all(self.view_dir(database, schema, name));
        }
        removed
    }

    /// Store (or replace) a semantic view definition.
    pub async fn define_semantic_view(
        &self,
        database: &str,
        schema: &str,
        definition: SemanticViewDefinition,
    ) -> Result<(), EmulatorError> {
        definition.write(&self.view_dir(database, schema, &definition.name))?;
        self.semantic_views
            .write()
            .await
            .entry(Self::view_key(database, schema))
            .or_default()
            .insert(normalize(&definition.name), definition);
        Ok(())
    }

    pub async fn semantic_view_definition(
        &self,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Option<SemanticViewDefinition> {
        self.semantic_views
            .read()
            .await
            .get(&Self::view_key(database, schema))
            .and_then(|views| views.get(&normalize(name)))
            .cloned()
    }

    pub async fn drop_semantic_view(&self, database: &str, schema: &str, name: &str) -> bool {
        let removed = self
            .semantic_views
            .write()
            .await
            .entry(Self::view_key(database, schema))
            .or_default()
            .remove(&normalize(name))
            .is_some();
        if removed {
            let _ = std::fs::remove_dir_all(self.view_dir(database, schema, name));
        }
        removed
    }

    /// Directory holding a function's sidecar file.
    pub fn function_dir(&self, database: &str, schema: &str, name: &str) -> PathBuf {
        self.root()
            .join(normalize(database))
            .join(normalize(schema))
            .join(FUNCTION_DIR)
            .join(normalize(name))
    }

    /// Lock key for the sidecar of one function name.
    ///
    /// The file holds every overload of that name, so its read-modify-write has
    /// to be serialized across sessions — two concurrent creates of different
    /// signatures would otherwise each write a list missing the other.
    fn function_lock_key(database: &str, schema: &str, name: &str) -> String {
        format!(
            "f:{}.{}.{}",
            normalize(database),
            normalize(schema),
            normalize(name)
        )
    }

    /// Store one overload of a function, or report that the signature exists.
    ///
    /// `replace = false` is a real "create if absent": the existence check and
    /// the write both happen under the per-name lock, so two sessions cannot
    /// both see an absent signature.
    pub async fn define_function(
        &self,
        database: &str,
        schema: &str,
        definition: FunctionDefinition,
        replace: bool,
    ) -> Result<bool, EmulatorError> {
        let signature = definition.signature_key();
        let lock = self.named_lock(Self::function_lock_key(database, schema, &definition.name));
        let _guard = lock.write().await;
        let mut overloads = self
            .function_overloads(database, schema, &definition.name)
            .await;
        if !replace
            && overloads
                .iter()
                .any(|existing| existing.signature_key() == signature)
        {
            return Ok(false);
        }
        overloads.retain(|existing| existing.signature_key() != signature);
        overloads.push(definition.clone());
        FunctionDefinition::write_all(
            &self.function_dir(database, schema, &definition.name),
            &overloads,
        )?;
        self.functions
            .write()
            .await
            .entry(Self::view_key(database, schema))
            .or_default()
            .insert(signature, definition);
        Ok(true)
    }

    /// A function by name and argument types (`f(number(38,0))`).
    pub async fn function_definition(
        &self,
        database: &str,
        schema: &str,
        signature: &str,
    ) -> Option<FunctionDefinition> {
        self.functions
            .read()
            .await
            .get(&Self::view_key(database, schema))
            .and_then(|functions| functions.get(signature))
            .cloned()
    }

    /// Every overload of one name, ordered by signature.
    pub async fn function_overloads(
        &self,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Vec<FunctionDefinition> {
        let mut overloads = self
            .functions
            .read()
            .await
            .get(&Self::view_key(database, schema))
            .map(|functions| {
                functions
                    .values()
                    .filter(|definition| definition.name.eq_ignore_ascii_case(name))
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        overloads.sort_by_key(FunctionDefinition::call_signature);
        overloads
    }

    /// Every function of a schema, ordered by signature.
    pub async fn function_definitions(
        &self,
        database: &str,
        schema: &str,
    ) -> Vec<FunctionDefinition> {
        let mut definitions = self
            .functions
            .read()
            .await
            .get(&Self::view_key(database, schema))
            .map(|functions| functions.values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        definitions.sort_by_key(FunctionDefinition::call_signature);
        definitions
    }

    /// Apply `change` to one overload, rewriting its sidecar. `false` when the
    /// signature does not exist.
    pub async fn update_function(
        &self,
        database: &str,
        schema: &str,
        name: &str,
        signature: &str,
        change: impl FnOnce(&mut FunctionDefinition),
    ) -> Result<bool, EmulatorError> {
        let lock = self.named_lock(Self::function_lock_key(database, schema, name));
        let _guard = lock.write().await;
        let mut overloads = self.function_overloads(database, schema, name).await;
        let Some(definition) = overloads
            .iter_mut()
            .find(|definition| definition.signature_key() == signature)
        else {
            return Ok(false);
        };
        change(definition);
        definition.touch();
        let updated = definition.clone();
        // A write failure is an error, not "the function does not exist".
        FunctionDefinition::write_all(
            &self.function_dir(database, schema, &updated.name),
            &overloads,
        )?;
        self.functions
            .write()
            .await
            .entry(Self::view_key(database, schema))
            .or_default()
            .insert(signature.to_string(), updated);
        Ok(true)
    }

    /// Move one overload to a new name. The signature stays the same, so the
    /// sidecar moves between the two name directories.
    pub async fn rename_function(
        &self,
        database: &str,
        schema: &str,
        name: &str,
        signature: &str,
        new_name: &str,
    ) -> Result<bool, EmulatorError> {
        // Both names are read and rewritten, so both are locked — in a stable
        // order, so two renames cannot deadlock each other.
        let source_key = Self::function_lock_key(database, schema, name);
        let destination_key = Self::function_lock_key(database, schema, new_name);
        let (first, second) = if source_key <= destination_key {
            (source_key, destination_key)
        } else {
            (destination_key, source_key)
        };
        let first_lock = self.named_lock(first);
        let _first_guard = first_lock.write().await;
        let second_lock = self.named_lock(second);
        let _second_guard = second_lock.write().await;
        let mut overloads = self.function_overloads(database, schema, name).await;
        let Some(position) = overloads
            .iter()
            .position(|definition| definition.signature_key() == signature)
        else {
            return Ok(false);
        };
        let mut moved = overloads.remove(position);
        moved.name = new_name.to_string();
        let destination_signature = moved.signature_key();
        let mut destination = self.function_overloads(database, schema, new_name).await;
        if destination
            .iter()
            .any(|existing| existing.signature_key() == destination_signature)
        {
            return Err(EmulatorError::ObjectExists(new_name.to_string()));
        }
        destination.push(moved.clone());
        moved.touch();
        // The destination is written first: a failure there leaves the source
        // intact, which is the state a retry can work from.
        FunctionDefinition::write_all(
            &self.function_dir(database, schema, new_name),
            &destination,
        )?;
        FunctionDefinition::write_all(&self.function_dir(database, schema, name), &overloads)?;
        let mut all = self.functions.write().await;
        let schema_functions = all.entry(Self::view_key(database, schema)).or_default();
        schema_functions.remove(signature);
        schema_functions.insert(destination_signature, moved);
        Ok(true)
    }

    /// Remove one overload. `true` when it existed.
    pub async fn drop_function(
        &self,
        database: &str,
        schema: &str,
        name: &str,
        signature: &str,
    ) -> bool {
        let lock = self.named_lock(Self::function_lock_key(database, schema, name));
        let _guard = lock.write().await;
        let (definition, remaining) = {
            let mut all = self.functions.write().await;
            let Some(functions) = all.get_mut(&Self::view_key(database, schema)) else {
                return false;
            };
            let Some(definition) = functions.remove(signature) else {
                return false;
            };
            let remaining = functions
                .values()
                .filter(|other| other.name.eq_ignore_ascii_case(&definition.name))
                .cloned()
                .collect::<Vec<_>>();
            (definition, remaining)
        };
        let directory = self.function_dir(database, schema, &definition.name);
        if remaining.is_empty() {
            let _ = std::fs::remove_dir_all(&directory);
        } else {
            let _ = FunctionDefinition::write_all(&directory, &remaining);
        }
        true
    }

    /// Forget the view, semantic-view and function state of a schema.
    ///
    /// `DROP SCHEMA` already forgets the schema's stages; these maps are catalog
    /// state of the same kind. Left behind, a dropped function still answered
    /// `SHOW`/`DESCRIBE` from memory, and the next `CREATE FUNCTION` of that name
    /// wrote it back to disk from the stale entry.
    async fn forget_schema_objects(&self, database: &str, schema: &str) {
        let key = Self::view_key(database, schema);
        self.views.write().await.remove(&key);
        self.semantic_views.write().await.remove(&key);
        self.functions.write().await.remove(&key);
        self.procedures.write().await.remove(&key);
        self.forget_schema_file_formats(database, schema).await;
        self.forget_schema_sequences(database, schema);
    }

    async fn forget_database_objects(&self, database: &str) {
        let prefix = format!("{}.", normalize(database));
        self.views
            .write()
            .await
            .retain(|key, _| !key.starts_with(&prefix));
        self.semantic_views
            .write()
            .await
            .retain(|key, _| !key.starts_with(&prefix));
        self.functions
            .write()
            .await
            .retain(|key, _| !key.starts_with(&prefix));
        self.procedures
            .write()
            .await
            .retain(|key, _| !key.starts_with(&prefix));
        self.forget_database_file_formats(database).await;
        self.forget_database_sequences(database);
    }

    /// Directory holding a procedure's sidecar file.
    pub fn procedure_dir(&self, database: &str, schema: &str, name: &str) -> PathBuf {
        self.root()
            .join(normalize(database))
            .join(normalize(schema))
            .join(PROCEDURE_DIR)
            .join(normalize(name))
    }

    fn procedure_lock_key(database: &str, schema: &str, name: &str) -> String {
        format!(
            "p:{}.{}.{}",
            normalize(database),
            normalize(schema),
            normalize(name)
        )
    }

    /// Store one overload of a procedure. Returns whether it was newly created.
    pub async fn define_procedure(
        &self,
        database: &str,
        schema: &str,
        definition: ProcedureDefinition,
        replace: bool,
    ) -> Result<bool, EmulatorError> {
        let signature = definition.signature_key();
        let lock = self.named_lock(Self::procedure_lock_key(database, schema, &definition.name));
        let _guard = lock.write().await;
        let mut overloads = self
            .procedure_overloads(database, schema, &definition.name)
            .await;
        if !replace
            && overloads
                .iter()
                .any(|existing| existing.signature_key() == signature)
        {
            return Ok(false);
        }
        overloads.retain(|existing| existing.signature_key() != signature);
        overloads.push(definition.clone());
        ProcedureDefinition::write_all(
            &self.procedure_dir(database, schema, &definition.name),
            &overloads,
        )?;
        self.procedures
            .write()
            .await
            .entry(Self::view_key(database, schema))
            .or_default()
            .insert(signature, definition);
        Ok(true)
    }

    pub async fn procedure_definition(
        &self,
        database: &str,
        schema: &str,
        signature: &str,
    ) -> Option<ProcedureDefinition> {
        self.procedures
            .read()
            .await
            .get(&Self::view_key(database, schema))
            .and_then(|procedures| procedures.get(signature))
            .cloned()
    }

    pub async fn procedure_overloads(
        &self,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Vec<ProcedureDefinition> {
        let mut overloads = self
            .procedures
            .read()
            .await
            .get(&Self::view_key(database, schema))
            .map(|procedures| {
                procedures
                    .values()
                    .filter(|definition| definition.name.eq_ignore_ascii_case(name))
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        overloads.sort_by_key(ProcedureDefinition::call_signature);
        overloads
    }

    pub async fn procedure_definitions(
        &self,
        database: &str,
        schema: &str,
    ) -> Vec<ProcedureDefinition> {
        let mut definitions = self
            .procedures
            .read()
            .await
            .get(&Self::view_key(database, schema))
            .map(|procedures| procedures.values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        definitions.sort_by_key(ProcedureDefinition::call_signature);
        definitions
    }

    pub async fn update_procedure(
        &self,
        database: &str,
        schema: &str,
        name: &str,
        signature: &str,
        change: impl FnOnce(&mut ProcedureDefinition),
    ) -> Result<bool, EmulatorError> {
        let lock = self.named_lock(Self::procedure_lock_key(database, schema, name));
        let _guard = lock.write().await;
        let mut overloads = self.procedure_overloads(database, schema, name).await;
        let Some(definition) = overloads
            .iter_mut()
            .find(|definition| definition.signature_key() == signature)
        else {
            return Ok(false);
        };
        change(definition);
        definition.touch();
        let updated = definition.clone();
        ProcedureDefinition::write_all(
            &self.procedure_dir(database, schema, &updated.name),
            &overloads,
        )?;
        self.procedures
            .write()
            .await
            .entry(Self::view_key(database, schema))
            .or_default()
            .insert(signature.to_string(), updated);
        Ok(true)
    }

    pub async fn rename_procedure(
        &self,
        database: &str,
        schema: &str,
        name: &str,
        signature: &str,
        new_name: &str,
    ) -> Result<bool, EmulatorError> {
        let source_key = Self::procedure_lock_key(database, schema, name);
        let destination_key = Self::procedure_lock_key(database, schema, new_name);
        let (first, second) = if source_key <= destination_key {
            (source_key, destination_key)
        } else {
            (destination_key, source_key)
        };
        let first_lock = self.named_lock(first);
        let second_lock = self.named_lock(second);
        let _first_guard = first_lock.write().await;
        let _second_guard = second_lock.write().await;
        let mut overloads = self.procedure_overloads(database, schema, name).await;
        let Some(position) = overloads
            .iter()
            .position(|definition| definition.signature_key() == signature)
        else {
            return Ok(false);
        };
        let mut moved = overloads.remove(position);
        moved.name = new_name.to_string();
        moved.touch();
        let destination_signature = moved.signature_key();
        let mut destination = self
            .procedure_overloads(database, schema, new_name)
            .await;
        if destination
            .iter()
            .any(|existing| existing.signature_key() == destination_signature)
        {
            return Err(EmulatorError::ObjectExists(new_name.to_string()));
        }
        destination.push(moved.clone());
        ProcedureDefinition::write_all(
            &self.procedure_dir(database, schema, new_name),
            &destination,
        )?;
        ProcedureDefinition::write_all(
            &self.procedure_dir(database, schema, name),
            &overloads,
        )?;
        if overloads.is_empty() {
            let _ = std::fs::remove_dir_all(self.procedure_dir(database, schema, name));
        }
        let mut all = self.procedures.write().await;
        let schema_procedures = all.entry(Self::view_key(database, schema)).or_default();
        schema_procedures.remove(signature);
        schema_procedures.insert(destination_signature, moved);
        Ok(true)
    }

    pub async fn drop_procedure(
        &self,
        database: &str,
        schema: &str,
        name: &str,
        signature: &str,
    ) -> bool {
        let lock = self.named_lock(Self::procedure_lock_key(database, schema, name));
        let _guard = lock.write().await;
        let (definition, remaining) = {
            let mut all = self.procedures.write().await;
            let Some(procedures) = all.get_mut(&Self::view_key(database, schema)) else {
                return false;
            };
            let Some(definition) = procedures.remove(signature) else {
                return false;
            };
            let remaining = procedures
                .values()
                .filter(|other| other.name.eq_ignore_ascii_case(&definition.name))
                .cloned()
                .collect::<Vec<_>>();
            (definition, remaining)
        };
        let directory = self.procedure_dir(database, schema, &definition.name);
        if remaining.is_empty() {
            let _ = std::fs::remove_dir_all(&directory);
        } else {
            let _ = ProcedureDefinition::write_all(&directory, &remaining);
        }
        true
    }

    async fn load_procedures(&self) -> Result<(), EmulatorError> {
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
            if database.starts_with('.') {
                continue;
            }
            for schema_entry in std::fs::read_dir(database_entry.path())? {
                let schema_entry = schema_entry?;
                if !schema_entry.file_type()?.is_dir() {
                    continue;
                }
                let schema = schema_entry.file_name().to_string_lossy().to_string();
                if schema.starts_with('.') || schema == normalize("information_schema") {
                    continue;
                }
                let directory = schema_entry.path().join(PROCEDURE_DIR);
                if !directory.is_dir() {
                    continue;
                }
                for procedure_entry in std::fs::read_dir(&directory)? {
                    let procedure_entry = procedure_entry?;
                    if !procedure_entry.file_type()?.is_dir() {
                        continue;
                    }
                    for definition in ProcedureDefinition::read_all(&procedure_entry.path()) {
                        self.ensure_database(&database).await?;
                        self.ensure_schema(&database, &schema).await?;
                        self.procedures
                            .write()
                            .await
                            .entry(Self::view_key(&database, &schema))
                            .or_default()
                            .insert(definition.signature_key(), definition);
                    }
                }
            }
        }
        Ok(())
    }

    async fn load_functions(&self) -> Result<(), EmulatorError> {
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
            if database.starts_with('.') {
                continue;
            }
            for schema_entry in std::fs::read_dir(database_entry.path())? {
                let schema_entry = schema_entry?;
                if !schema_entry.file_type()?.is_dir() {
                    continue;
                }
                let schema = schema_entry.file_name().to_string_lossy().to_string();
                if schema.starts_with('.') || schema == normalize("information_schema") {
                    continue;
                }
                let directory = schema_entry.path().join(FUNCTION_DIR);
                if !directory.is_dir() {
                    continue;
                }
                for function_entry in std::fs::read_dir(&directory)? {
                    let function_entry = function_entry?;
                    if !function_entry.file_type()?.is_dir() {
                        continue;
                    }
                    for definition in FunctionDefinition::read_all(&function_entry.path()) {
                        self.ensure_database(&database).await?;
                        self.ensure_schema(&database, &schema).await?;
                        self.functions
                            .write()
                            .await
                            .entry(Self::view_key(&database, &schema))
                            .or_default()
                            .insert(definition.signature_key(), definition);
                    }
                }
            }
        }
        Ok(())
    }

    async fn load_semantic_views(&self) -> Result<(), EmulatorError> {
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
            if database.starts_with('.') {
                continue;
            }
            for schema_entry in std::fs::read_dir(database_entry.path())? {
                let schema_entry = schema_entry?;
                if !schema_entry.file_type()?.is_dir() {
                    continue;
                }
                let schema = schema_entry.file_name().to_string_lossy().to_string();
                if schema.starts_with('.') || schema == normalize("information_schema") {
                    continue;
                }
                for entry in std::fs::read_dir(schema_entry.path())? {
                    let entry = entry?;
                    if !entry.file_type()?.is_dir() {
                        continue;
                    }
                    let Some(definition) = SemanticViewDefinition::read(&entry.path()) else {
                        continue;
                    };
                    self.semantic_views
                        .write()
                        .await
                        .entry(Self::view_key(&database, &schema))
                        .or_default()
                        .insert(normalize(&definition.name), definition);
                }
            }
        }
        Ok(())
    }

    pub(super) async fn load_views(&self) -> Result<(), EmulatorError> {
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
            if database.starts_with('.') {
                continue;
            }
            for schema_entry in std::fs::read_dir(database_entry.path())? {
                let schema_entry = schema_entry?;
                if !schema_entry.file_type()?.is_dir() {
                    continue;
                }
                let schema = schema_entry.file_name().to_string_lossy().to_string();
                if schema.starts_with('.') || schema == normalize("information_schema") {
                    continue;
                }
                for view_entry in std::fs::read_dir(schema_entry.path())? {
                    let view_entry = view_entry?;
                    if !view_entry.file_type()?.is_dir() {
                        continue;
                    }
                    let Some(definition) = ViewDefinition::read(&view_entry.path()) else {
                        continue;
                    };
                    self.ensure_database(&database).await?;
                    self.ensure_schema(&database, &schema).await?;
                    self.views
                        .write()
                        .await
                        .entry(Self::view_key(&database, &schema))
                        .or_default()
                        .insert(normalize(&definition.name), definition);
                }
            }
        }
        Ok(())
    }

    pub fn catalog_list(&self) -> Arc<dyn CatalogProviderList> {
        Arc::clone(&self.catalogs)
    }

    /// The transaction registry shared by every session of this emulator.
    pub fn txn_registry(&self) -> &Arc<TxnRegistry> {
        &self.txn_registry
    }

    pub fn root(&self) -> &Path {
        self.root.as_path()
    }

    async fn load_existing(&self) -> Result<(), EmulatorError> {
        let root = Arc::clone(&self.root);
        let mut pending = Vec::new();
        if root.is_dir() {
            for database_entry in std::fs::read_dir(root.as_path())? {
                let database_entry = database_entry?;
                if !database_entry.file_type()?.is_dir() {
                    continue;
                }
                let database = database_entry.file_name().to_string_lossy().to_string();
                if database.starts_with('.') {
                    // Bookkeeping directories such as the session temp root.
                    continue;
                }
                // Namespaces are restored even when they hold no tables, so an
                // empty `CREATE SCHEMA` survives a restart along with its
                // transient marker.
                self.ensure_database(&database).await?;
                if let Ok(stored) = std::fs::read_to_string(database_entry.path().join(NAME_MARKER))
                    && !stored.is_empty()
                {
                    self.database_names
                        .write()
                        .await
                        .insert(database.clone(), stored);
                }
                if database_entry.path().join(TRANSIENT_MARKER).exists() {
                    self.transient_databases
                        .write()
                        .await
                        .insert(database.clone());
                }
                if let Ok(stored) =
                    std::fs::read_to_string(database_entry.path().join(CREATED_MARKER))
                    && let Ok(millis) = stored.trim().parse::<i64>()
                {
                    self.database_created
                        .write()
                        .await
                        .insert(database.clone(), millis);
                }
                for schema_entry in std::fs::read_dir(database_entry.path())? {
                    let schema_entry = schema_entry?;
                    if !schema_entry.file_type()?.is_dir() {
                        continue;
                    }
                    let schema = schema_entry.file_name().to_string_lossy().to_string();
                    if schema.starts_with('.') || schema == normalize("information_schema") {
                        continue;
                    }
                    self.ensure_schema(&database, &schema).await?;
                    if let Ok(stored) =
                        std::fs::read_to_string(schema_entry.path().join(NAME_MARKER))
                        && !stored.is_empty()
                    {
                        self.schema_names
                            .write()
                            .await
                            .insert((database.clone(), schema.clone()), stored);
                    }
                    if schema_entry.path().join(TRANSIENT_MARKER).exists() {
                        self.transient_schemas
                            .write()
                            .await
                            .insert((database.clone(), schema.clone()));
                    }
                    if let Ok(stored) =
                        std::fs::read_to_string(schema_entry.path().join(CREATED_MARKER))
                        && let Ok(millis) = stored.trim().parse::<i64>()
                    {
                        self.schema_created
                            .write()
                            .await
                            .insert((database.clone(), schema.clone()), millis);
                    }
                    for table_entry in std::fs::read_dir(schema_entry.path())? {
                        let table_entry = table_entry?;
                        if !table_entry.file_type()?.is_dir() {
                            continue;
                        }
                        let table = table_entry.file_name().to_string_lossy().to_string();
                        if table.starts_with('.') {
                            // A clone staging directory left behind by a crash.
                            continue;
                        }
                        if table_entry.path().join("_delta_log").is_dir() {
                            pending.push((
                                database.clone(),
                                schema.clone(),
                                table,
                                table_entry.path(),
                            ));
                        }
                    }
                }
            }
        }

        for (database, schema, table_name, path) in pending {
            // Open the table once: the declared types live in its metadata and
            // the storage schema comes from the same handle.
            let delta = load_table(&path).await.ok();
            // Statistics are wanted by `SHOW TABLES` and `INFORMATION_SCHEMA`, and
            // the handle is already open here, so record them now: the read path
            // then never has to parse a log.
            if let Some(table) = &delta
                && let Some(version) = table.version()
                && let Some(stats) = stats_from_table(table)
            {
                write_stats(&path, version, &stats);
            }
            let storage_schema = match &delta {
                Some(table) => table
                    .table_provider()
                    .build()
                    .await
                    .ok()
                    .map(|provider| provider.schema()),
                None => None,
            };
            // The sidecar carries the declared types plus the table properties;
            // tables written before it existed keep their types in the Delta
            // configuration, and the Arrow schema is the last resort.
            let (columns, properties) = match self.read_sidecar(&path) {
                Some(sidecar) => sidecar,
                None => {
                    let columns = delta
                        .as_ref()
                        .and_then(column_types_from_table)
                        .or_else(|| {
                            let arrow_schema = storage_schema.as_ref()?;
                            arrow_schema
                                .fields()
                                .iter()
                                .map(|field| {
                                    Some(DeclaredColumn::new(
                                        field.name().clone(),
                                        crate::model::types::snowflake_type_for_arrow(
                                            field.data_type(),
                                        )?,
                                    ))
                                })
                                .collect::<Option<Vec<_>>>()
                        });
                    let Some(columns) = columns else {
                        continue;
                    };
                    (columns, TableProperties::default())
                }
            };
            let retention = properties.retention_days();
            let history_path = path.clone();
            self.ensure_database(&database).await?;
            self.ensure_schema(&database, &schema).await?;
            let provider = match storage_schema {
                Some(storage_schema) => {
                    SnowflakeTable::with_storage_schema(path, columns, properties, storage_schema)?
                }
                None => SnowflakeTable::new(path, columns, properties).await?,
            };
            self.register_table_provider(&database, &schema, &table_name, Arc::new(provider))
                .await?;
            purge_history_path(&history_path, retention);
        }
        Ok(())
    }

    fn read_sidecar(&self, path: &Path) -> Option<(Vec<DeclaredColumn>, TableProperties)> {
        read_table_sidecar(path)
    }

    /// Rewrite the stored Snowflake column types, used after `ALTER TABLE`.
    ///
    /// The sidecar is authoritative, so it is rewritten with the new columns and
    /// the properties it already holds. The Delta table configuration is updated
    /// as well, which keeps tables discoverable through it.
    pub async fn persist_column_types(&self, path: &Path, columns: &[DeclaredColumn]) {
        let properties = self
            .read_sidecar(path)
            .map(|(_, properties)| properties)
            .unwrap_or_default();
        if let Err(error) = write_schema_sidecar(path, columns, &properties) {
            tracing::warn!("failed to persist column types at {path:?}: {error}");
        }
        let Ok(table) = load_table(path).await else {
            return;
        };
        let properties = HashMap::from([(
            COLUMN_TYPES_PROPERTY.to_string(),
            encode_column_types(columns),
        )]);
        match table
            .set_tbl_properties()
            .with_properties(properties)
            .with_raise_if_not_exists(false)
            .await
        {
            // The update is a metadata commit, and a writer that kept the snapshot
            // from before it fails with `MetadataChanged`.
            Ok(committed) => snapshots::remember(path, committed),
            Err(error) => tracing::warn!("failed to persist column types at {path:?}: {error}"),
        }
    }
}

/// Read a table's declared columns and properties from its sidecar.
///
/// Also used for the archived pre-rebuild snapshots, whose directory has the
/// same layout.
/// A storage key without the collision suffix, for a name that has to be reported
/// and carries no recorded spelling.
pub fn strip_collision_suffix(key: &str) -> &str {
    match key.rsplit_once('~') {
        Some((folded, digest))
            if digest.len() == 16
                && digest
                    .chars()
                    .all(|character| character.is_ascii_hexdigit()) =>
        {
            folded
        }
        _ => key,
    }
}

/// The key a second object is stored under when its name folds onto a key another
/// spelling already holds.
///
/// The suffix is a digest of the spelling, not a counter, so the key is the same
/// after a restart and two spellings never share one. FNV-1a: short, stable, and
/// this is a name, not a security boundary.
pub fn collision_key(folded: &str, display: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in display.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{folded}~{hash:016x}")
}

/// The key a column is stored under.
///
/// A column's key is the lower-cased spelling, which is what the planner folds a
/// reference to. Two columns of one table may carry spellings that fold onto the
/// same key — `CREATE TABLE t (a INT, "a" INT)` is two columns, `A` and `a` — so
/// the second of them keeps its own spelling's digest instead
/// ([`collision_key`]), exactly as a second object whose name folds onto a taken
/// key does.
///
/// `taken` holds the keys already assigned in this table and `spellings` every
/// column's visible spelling, so a digest that happens to equal another column's
/// name is skipped as well.
pub fn column_key(
    display: &str,
    taken: &std::collections::HashSet<String>,
    spellings: &std::collections::HashSet<String>,
) -> String {
    let folded = display.to_lowercase();
    if !taken.contains(&folded) {
        return folded;
    }
    let mut key = collision_key(&folded, display);
    let mut attempt = 1;
    while taken.contains(&key) || spellings.contains(&key) {
        key = format!("{}-{attempt}", collision_key(&folded, display));
        attempt += 1;
    }
    key
}

/// Give a table's columns the keys their spellings resolve to.
///
/// Called wherever a column list is built from declarations, so the keys the
/// planner sees and the resolver looks a spelling up in agree.
pub fn assign_column_keys(columns: &mut [DeclaredColumn]) {
    let spellings = columns
        .iter()
        .map(DeclaredColumn::display_name)
        .collect::<std::collections::HashSet<_>>();
    let mut taken = std::collections::HashSet::new();
    for column in columns.iter_mut() {
        let key = column_key(&column.display_name(), &taken, &spellings);
        taken.insert(key.clone());
        column.name = key;
    }
}

pub fn read_table_sidecar(path: &Path) -> Option<(Vec<DeclaredColumn>, TableProperties)> {
    let contents = std::fs::read_to_string(path.join(".sfemu_schema.json")).ok()?;
    let sidecar: SchemaSidecar = serde_json::from_str(&contents).ok()?;
    let columns = sidecar
        .columns
        .into_iter()
        .map(SidecarColumn::into_declared)
        .collect::<Option<Vec<_>>>()?;
    let mut properties = sidecar.properties.unwrap_or_default();
    // Tables written before constraints were recorded keep them only in the
    // per-column flags; derive the list so `ALTER` and enforcement see them.
    if properties.constraints.is_empty() {
        properties.constraints = TableProperties::derived_constraints(&columns);
    }
    Some((columns, properties))
}

/// Metadata stored beside an archived pre-rebuild table.
const HISTORY_META: &str = ".sfemu_history.json";

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct HistoryMeta {
    /// First Delta commit of the snapshot (milliseconds since the epoch).
    pub first_millis: Option<i64>,
    /// Last Delta commit of the snapshot.
    pub last_millis: Option<i64>,
}

fn read_history_meta(path: &Path) -> Option<HistoryMeta> {
    let contents = std::fs::read_to_string(path.join(HISTORY_META)).ok()?;
    serde_json::from_str(&contents).ok()
}

/// Archived pre-rebuild snapshots of a table, oldest first.
/// Delete archived snapshots of the table at `table_path` that have aged out
/// of `retention_days` (0 removes all).
pub fn purge_history_path(table_path: &Path, retention_days: u64) {
    let Some(schema_dir) = table_path.parent() else {
        return;
    };
    let Some(name) = table_path.file_name() else {
        return;
    };
    let root = schema_dir.join(HISTORY_ROOT).join(name);
    let Ok(entries) = std::fs::read_dir(&root) else {
        return;
    };
    let cutoff = now_millis() - (retention_days as i64).saturating_mul(86_400_000);
    for entry in entries.filter_map(|entry| entry.ok()) {
        let path = entry.path();
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let last = read_history_meta(&path)
            .and_then(|meta| meta.last_millis)
            .unwrap_or(0);
        // Keep a one-hour margin so a concurrent Time Travel reader cannot have
        // its just-selected snapshot deleted at the retention boundary.
        if retention_days == 0 || last < cutoff - 3_600_000 {
            let _ = std::fs::remove_dir_all(path);
        }
    }
}

pub fn history_snapshots(table_path: &Path) -> Vec<(PathBuf, HistoryMeta)> {
    let Some(schema_dir) = table_path.parent() else {
        return Vec::new();
    };
    let Some(name) = table_path.file_name() else {
        return Vec::new();
    };
    let root = schema_dir.join(HISTORY_ROOT).join(name);
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    let mut snapshots = entries
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .filter_map(|entry| {
            let path = entry.path();
            read_history_meta(&path).map(|meta| (path, meta))
        })
        .collect::<Vec<_>>();
    snapshots.sort_by_key(|(_, meta)| meta.first_millis.unwrap_or(i64::MIN));
    snapshots
}

/// Directory (inside a schema) holding archived table snapshots.
const HISTORY_ROOT: &str = ".sf_history";

pub(crate) fn write_schema_sidecar(
    path: &Path,
    columns: &[DeclaredColumn],
    properties: &TableProperties,
) -> Result<(), EmulatorError> {
    let sidecar = SchemaSidecar {
        properties: Some(properties.clone()),
        columns: columns.iter().map(SidecarColumn::from).collect(),
    };
    std::fs::create_dir_all(path)?;
    std::fs::write(
        path.join(".sfemu_schema.json"),
        serde_json::to_vec_pretty(&sidecar)?,
    )?;
    Ok(())
}

impl CatalogStore {
    pub async fn ensure_database(
        &self,
        database: &str,
    ) -> Result<Arc<MemoryCatalogProvider>, EmulatorError> {
        validate_path_identifier("database", database)?;
        let key = normalize(database);
        if let Some(existing) = self.databases.read().await.get(&key) {
            return Ok(Arc::clone(existing));
        }
        let mut databases = self.databases.write().await;
        if let Some(existing) = databases.get(&key) {
            return Ok(Arc::clone(existing));
        }
        let catalog = Arc::new(MemoryCatalogProvider::new());
        let _ = self.catalogs.register_catalog(key.clone(), catalog.clone());
        // Same rule as [`Self::ensure_schema`]: only a directory this call creates
        // is stamped, so a database opened from older storage reports a NULL
        // `created_on` instead of the time it was first opened.
        let path = self.root.join(&key);
        let is_new = !path.is_dir();
        std::fs::create_dir_all(&path)?;
        if is_new {
            self.record_database_created(&key, now_millis()).await?;
        }
        databases.insert(key.clone(), Arc::clone(&catalog));
        drop(databases);
        let _ = self.register_information_schema(&key).await;
        Ok(catalog)
    }

    pub async fn install_information_schema(self: &Arc<Self>) -> Result<(), EmulatorError> {
        let _ = self.self_ref.set(Arc::downgrade(self));
        for database in self.database_names().await {
            self.register_information_schema(&database).await?;
        }
        Ok(())
    }

    async fn register_information_schema(&self, database: &str) -> Result<(), EmulatorError> {
        let Some(store) = self.self_ref.get().and_then(Weak::upgrade) else {
            return Ok(());
        };
        let key = normalize(database);
        let Some(catalog) = self.databases.read().await.get(&key).cloned() else {
            return Ok(());
        };
        if catalog.schema("information_schema").is_some() {
            return Ok(());
        }
        let schema_provider = information_schema_provider(database, &store, None)?;
        let _ = catalog.register_schema("information_schema", schema_provider)?;
        Ok(())
    }

    pub async fn metadata_snapshot(&self) -> CatalogSnapshot {
        let catalogs = self
            .databases
            .read()
            .await
            .iter()
            .map(|(name, catalog)| (name.clone(), Arc::clone(catalog)))
            .collect::<Vec<_>>();
        let mut databases = Vec::with_capacity(catalogs.len());
        for (database_name, catalog) in catalogs {
            let is_transient = self
                .transient_databases
                .read()
                .await
                .contains(&database_name);
            let mut schema_names = catalog.schema_names();
            schema_names.sort();
            let mut schemas = Vec::with_capacity(schema_names.len());
            for schema_name in schema_names {
                let mut tables = Vec::new();
                if schema_name != "information_schema"
                    && let Some(provider) = catalog.schema(&schema_name)
                {
                    let mut table_names = provider.table_names();
                    table_names.sort();
                    for table_name in table_names {
                        if let Ok(Some(table_provider)) = provider.table(&table_name).await
                            && let Some(table) = (table_provider.as_ref() as &dyn Any)
                                .downcast_ref::<SnowflakeTable>()
                        {
                            tables.push(TableSnapshot {
                                name: table_name,
                                columns: table.columns().to_vec(),
                                path: table.path().to_path_buf(),
                                properties: table.properties().clone(),
                            });
                        }
                    }
                }
                // Views of the schema, for `INFORMATION_SCHEMA.VIEWS`.
                let mut views = self
                    .views
                    .read()
                    .await
                    .get(&Self::view_key(&database_name, &schema_name))
                    .map(|views| views.values().cloned().collect::<Vec<_>>())
                    .unwrap_or_default();
                views.sort_by(|left, right| left.name.cmp(&right.name));
                let is_transient = self
                    .transient_schemas
                    .read()
                    .await
                    .contains(&(database_name.clone(), schema_name.clone()));
                let schema_display = {
                    let names = self.schema_names.read().await;
                    names
                        .get(&(database_name.clone(), schema_name.clone()))
                        .cloned()
                        .unwrap_or_else(|| crate::model::types::snowflake_name(&schema_name))
                };
                let created_millis = self
                    .schema_created
                    .read()
                    .await
                    .get(&(database_name.clone(), schema_name.clone()))
                    .copied();
                schemas.push(SchemaSnapshot {
                    display: schema_display,
                    name: schema_name,
                    is_transient,
                    created_millis,
                    tables,
                    views,
                });
            }
            let database_display = {
                let names = self.database_names.read().await;
                names
                    .get(&database_name)
                    .cloned()
                    .unwrap_or_else(|| crate::model::types::snowflake_name(&database_name))
            };
            let created_millis = self
                .database_created
                .read()
                .await
                .get(&database_name)
                .copied();
            databases.push(DatabaseSnapshot {
                display: database_display,
                name: database_name,
                is_transient,
                created_millis,
                schemas,
            });
        }
        CatalogSnapshot { databases }
    }

    /// Record the name a database was created under.
    ///
    /// The directory is the folded key, so the stored spelling lives in a sidecar
    /// beside it: `CREATE DATABASE "MixedDb"` and `CREATE DATABASE mixeddb` are the
    /// same key but report different names.
    pub async fn record_database_name(
        &self,
        database: &str,
        display: &str,
    ) -> Result<(), EmulatorError> {
        let key = normalize(database);
        let path = self.root.join(&key);
        std::fs::create_dir_all(&path)?;
        std::fs::write(path.join(NAME_MARKER), display.as_bytes())?;
        self.database_names
            .write()
            .await
            .insert(key, display.to_string());
        Ok(())
    }

    /// Record the name a schema was created under, beside its directory.
    pub async fn record_schema_name(
        &self,
        database: &str,
        schema: &str,
        display: &str,
    ) -> Result<(), EmulatorError> {
        let database_key = normalize(database);
        let schema_key = normalize(schema);
        let path = self.database_path(database).join(&schema_key);
        std::fs::create_dir_all(&path)?;
        std::fs::write(path.join(NAME_MARKER), display.as_bytes())?;
        self.schema_names
            .write()
            .await
            .insert((database_key, schema_key), display.to_string());
        Ok(())
    }

    /// The name a database was created under.
    pub async fn database_display(&self, database: &str) -> String {
        let key = normalize(database);
        let names = self.database_names.read().await;
        names
            .get(&key)
            .cloned()
            .unwrap_or_else(|| crate::model::types::snowflake_name(&key))
    }

    /// Record the epoch millis a database was created at, beside its directory.
    async fn record_database_created(
        &self,
        database: &str,
        millis: i64,
    ) -> Result<(), EmulatorError> {
        let key = normalize(database);
        let path = self.root.join(&key);
        std::fs::create_dir_all(&path)?;
        std::fs::write(path.join(CREATED_MARKER), millis.to_string().as_bytes())?;
        self.database_created.write().await.insert(key, millis);
        Ok(())
    }

    /// The epoch millis a database was created at, when one was recorded.
    ///
    /// `None` for a database directory that predates [`CREATED_MARKER`]: the
    /// `created_on` of `SHOW DATABASES` and `INFORMATION_SCHEMA.DATABASES` is
    /// then NULL, which is what those surfaces report for a value they do not
    /// have.
    pub async fn database_created_millis(&self, database: &str) -> Option<i64> {
        self.database_created
            .read()
            .await
            .get(&normalize(database))
            .copied()
    }

    /// Record the epoch millis a schema was created at, beside its directory.
    async fn record_schema_created(
        &self,
        database: &str,
        schema: &str,
        millis: i64,
    ) -> Result<(), EmulatorError> {
        let keys = (normalize(database), normalize(schema));
        let path = self.database_path(&keys.0).join(&keys.1);
        std::fs::create_dir_all(&path)?;
        std::fs::write(path.join(CREATED_MARKER), millis.to_string().as_bytes())?;
        self.schema_created.write().await.insert(keys, millis);
        Ok(())
    }

    /// The epoch millis a schema was created at, when one was recorded.
    ///
    /// `None` for a schema directory that predates [`CREATED_MARKER`]: the
    /// `created_on` of `SHOW SCHEMAS` and `INFORMATION_SCHEMA.SCHEMATA` is then
    /// NULL, which is what those surfaces report for a value they do not have.
    pub async fn schema_created_millis(&self, database: &str, schema: &str) -> Option<i64> {
        self.schema_created
            .read()
            .await
            .get(&(normalize(database), normalize(schema)))
            .copied()
    }

    /// The name a schema was created under.
    pub async fn schema_display(&self, database: &str, schema: &str) -> String {
        let keys = (normalize(database), normalize(schema));
        let names = self.schema_names.read().await;
        names
            .get(&keys)
            .cloned()
            .unwrap_or_else(|| crate::model::types::snowflake_name(&keys.1))
    }

    /// Record (or clear) that a database was created with `TRANSIENT`.
    pub async fn set_database_transient(
        &self,
        database: &str,
        transient: bool,
    ) -> Result<(), EmulatorError> {
        let key = normalize(database);
        let path = self.root.join(&key);
        let marker = path.join(TRANSIENT_MARKER);
        if transient {
            self.transient_databases.write().await.insert(key);
            std::fs::create_dir_all(&path)?;
            std::fs::write(marker, b"")?;
        } else {
            self.transient_databases.write().await.remove(&key);
            if marker.exists() {
                std::fs::remove_file(marker)?;
            }
        }
        Ok(())
    }

    /// Record (or clear) that a schema was created with `TRANSIENT`.
    pub async fn set_schema_transient(
        &self,
        database: &str,
        schema: &str,
        transient: bool,
    ) -> Result<(), EmulatorError> {
        let database_key = normalize(database);
        let schema_key = normalize(schema);
        let path = self.database_path(database).join(&schema_key);
        let marker = path.join(TRANSIENT_MARKER);
        if transient {
            self.transient_schemas
                .write()
                .await
                .insert((database_key, schema_key));
            std::fs::create_dir_all(&path)?;
            std::fs::write(marker, b"")?;
        } else {
            self.transient_schemas
                .write()
                .await
                .remove(&(database_key, schema_key));
            if marker.exists() {
                std::fs::remove_file(marker)?;
            }
        }
        Ok(())
    }

    pub async fn ensure_schema(
        &self,
        database: &str,
        schema: &str,
    ) -> Result<Arc<dyn SchemaProvider>, EmulatorError> {
        validate_path_identifier("database", database)?;
        validate_path_identifier("schema", schema)?;
        let catalog = self.ensure_database(database).await?;
        let schema_key = normalize(schema);
        if let Some(existing) = catalog.schema(&schema_key) {
            return Ok(existing);
        }
        let provider: Arc<dyn SchemaProvider> = Arc::new(MemorySchemaProvider::new());
        let _ = catalog.register_schema(&schema_key, Arc::clone(&provider))?;
        let path = self.database_path(database).join(&schema_key);
        // A directory that already exists holds a schema created before the
        // creation-time marker, so stamping it here would report a made-up
        // `created_on` for it. Only a directory this call creates is recorded.
        let is_new = !path.is_dir();
        std::fs::create_dir_all(&path)?;
        if is_new {
            self.record_schema_created(database, &schema_key, now_millis())
                .await?;
        }
        Ok(provider)
    }

    pub async fn schema_provider(
        &self,
        database: &str,
        schema: &str,
    ) -> Result<Arc<dyn SchemaProvider>, EmulatorError> {
        self.ensure_schema(database, schema).await
    }

    pub async fn database_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.databases.read().await.keys().cloned().collect();
        names.sort();
        names
    }

    pub async fn schema_names(&self, database: &str) -> Vec<String> {
        let key = normalize(database);
        let databases = self.databases.read().await;
        if let Some(catalog) = databases.get(&key) {
            let mut names = catalog.schema_names();
            names.sort();
            names
        } else {
            Vec::new()
        }
    }

    pub async fn table_names(&self, database: &str, schema: &str) -> Vec<String> {
        let Ok(provider) = self.schema_provider(database, schema).await else {
            return Vec::new();
        };
        let mut names = provider.table_names();
        names.sort();
        names
    }

    pub async fn table_provider(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<Arc<dyn TableProvider>, EmulatorError> {
        let schema_provider = self.schema_provider(database, schema).await?;
        schema_provider
            .table(&normalize(table))
            .await?
            .ok_or_else(|| EmulatorError::ObjectNotFound(format!("{database}.{schema}.{table}")))
    }

    /// Drop a registered table's remembered Delta snapshot, so the next statement
    /// reloads it from disk.
    ///
    /// For a directory that changed under a provider that is still registered: a
    /// transaction commit publishes its staged copy over the table other sessions
    /// read, and the provider they resolve keeps the snapshot it read before.
    pub async fn forget_snapshot(&self, database: &str, schema: &str, table: &str) {
        let Ok(provider) = self.table_provider(database, schema, table).await else {
            return;
        };
        if let Some(table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>() {
            table.forget_snapshot();
        }
    }

    /// The name a table or view was created under, if the schema holds one.
    ///
    /// A reference has to match this exactly (`sql-reference/identifiers-syntax`),
    /// and the storage key cannot answer it: the key is lower-cased, so it cannot
    /// say whether `"MixedCase"` or `mixedcase` created the object.
    pub async fn relation_display(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Option<String> {
        if let Some(properties) = self.table_properties(database, schema, table).await {
            return Some(
                properties
                    .display_name
                    .unwrap_or_else(|| crate::model::types::snowflake_name(table)),
            );
        }
        self.view_definition(database, schema, table)
            .await
            .map(|definition| definition.name)
    }

    /// Table-level DDL metadata for an existing table.
    pub async fn table_properties(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Option<TableProperties> {
        let provider = self.lookup_table_provider(database, schema, table).await?;
        (provider.as_ref() as &dyn Any)
            .downcast_ref::<SnowflakeTable>()
            .map(|table| table.properties().clone())
    }

    /// Delta statistics for an existing table.
    pub async fn table_stats(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Option<DeltaStats> {
        self.stats_by_path(&self.table_path(database, schema, table))
            .await
    }

    /// Row count and size of a table.
    ///
    /// Reading these by parsing the Delta transaction log for every table made
    /// `SHOW TABLES` cost 100 ms with a few dozen tables and scale with the number
    /// of commits per table. The counts are therefore kept in a sidecar next to
    /// the table (`.sfemu_stats.json`) and refreshed whenever the table is
    /// written or opened; the log is read only for a table that has no sidecar
    /// yet, and the result is written back.
    pub async fn stats_by_path(&self, path: &Path) -> Option<DeltaStats> {
        // The sidecar is the source of truth; this map only avoids re-reading the
        // file, and is keyed on the file it read (mtime + length), so a rewritten
        // sidecar or a different process wins. It carries no invalidation rule of
        // its own.
        let identity = sidecar_identity(path);
        if let Some(identity) = identity
            && let Some((cached, stats)) = self.stats_cache.read().await.get(path)
            && *cached == identity
        {
            return Some(stats.clone());
        }
        let latest = latest_log_version(path);
        if let Some(sidecar) = StatsSidecar::read(path)
            && Some(sidecar.version) == latest
        {
            let stats: DeltaStats = sidecar.into();
            if let Some(identity) = identity {
                self.stats_cache
                    .write()
                    .await
                    .insert(path.to_path_buf(), (identity, stats.clone()));
            }
            return Some(stats);
        }
        let stats = delta_stats(path).await?;
        if let Some(version) = latest {
            write_stats(path, version, &stats);
        }
        Some(stats)
    }

    /// Recompute a table's statistics from its transaction log and store them.
    ///
    /// Called after a statement wrote to the table, so the next metadata query
    /// reads the sidecar instead of parsing a log. The read path also verifies the
    /// sidecar's version, so a missed refresh costs correctness nothing.
    pub async fn refresh_stats(&self, path: &Path) {
        if let Some(table) = load_table(path).await.ok()
            && let Some(version) = table.version()
            && let Some(stats) = stats_from_table(&table)
        {
            write_stats(path, version, &stats);
        }
    }

    /// Forget a table's cached statistics (after it is dropped).
    pub async fn forget_stats(&self, path: &Path) {
        self.stats_cache.write().await.remove(path);
        let _ = std::fs::remove_file(path.join(STATS_SIDECAR));
    }

    /// Declared columns of an existing table, used by `CREATE TABLE ... LIKE`
    /// and `CREATE TABLE ... CLONE`.
    pub fn columns_of(
        &self,
        provider: &Arc<dyn TableProvider>,
        table: &str,
    ) -> Result<Vec<DeclaredColumn>, EmulatorError> {
        (provider.as_ref() as &dyn Any)
            .downcast_ref::<SnowflakeTable>()
            .map(|table| table.columns().to_vec())
            .ok_or_else(|| {
                EmulatorError::Unsupported(format!(
                    "'{table}' is not a table created by this emulator"
                ))
            })
    }

    /// Copy an existing Delta table directory into a new catalog entry.
    ///
    /// `CREATE TABLE ... CLONE` copies the column definitions and every row, so
    /// copying the Delta directory keeps the data, the transaction log, and the
    /// hidden `TIMESTAMP_TZ` offset columns intact. When `version` is given the
    /// copy is restored to that Delta version, which is how
    /// `CLONE ... AT|BEFORE (...)` reads Time Travel history.
    ///
    /// The copy is staged next to the target and swapped in only after it opens
    /// successfully, so `OR REPLACE` never destroys the existing table (or the
    /// source, when it is the same object) before the replacement exists.
    pub async fn clone_table(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        source: &Path,
        version: Option<u64>,
        mut columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        or_replace: bool,
    ) -> Result<String, EmulatorError> {
        if normalize(schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        let schema_provider = self.ensure_schema(database, schema).await?;
        let key = self.allocate_storage_key(database, schema, table, &properties.display(table));
        let path = self.table_path(database, schema, &key);
        let existing = schema_provider.table(&key).await?;
        if let Some(existing) = &existing {
            if !is_emulator_table(existing) {
                return Err(EmulatorError::ObjectExistsAs {
                    name: properties.display(table),
                    kind: "VIEW",
                });
            }
            if !or_replace {
                return Err(EmulatorError::ObjectExists(properties.display(table)));
            }
        }
        let staging =
            path.with_file_name(format!(".sfemu_clone_{}", uuid::Uuid::new_v4().simple()));
        if staging.exists() {
            std::fs::remove_dir_all(&staging)?;
        }
        if let Err(error) = self
            .prepare_clone(source, &staging, version, &mut columns, &properties)
            .await
        {
            let _ = std::fs::remove_dir_all(&staging);
            return Err(error);
        }
        if existing.is_some() {
            schema_provider.deregister_table(&key)?;
            self.remove_history(database, schema, table);
        }
        if path.exists() {
            std::fs::remove_dir_all(&path)?;
        }
        if let Err(error) = std::fs::rename(&staging, &path) {
            let _ = std::fs::remove_dir_all(&staging);
            return Err(error.into());
        }
        let provider = SnowflakeTable::new(path, columns, properties).await?;
        schema_provider
            .register_table(key.clone(), Arc::new(provider) as Arc<dyn TableProvider>)?;
        Ok(key)
    }

    async fn prepare_clone(
        &self,
        source: &Path,
        staging: &Path,
        version: Option<u64>,
        columns: &mut Vec<DeclaredColumn>,
        properties: &TableProperties,
    ) -> Result<(), EmulatorError> {
        copy_dir(source, staging)?;
        if let Some(version) = version {
            let staged = load_table_for_alter(staging).await?;
            let latest = staged.version().unwrap_or(0);
            if version < latest {
                staged.restore().with_version_to_restore(version).await?;
            } else if version > latest {
                return Err(EmulatorError::Sql(format!(
                    "cannot read version {version} of the cloned table: the log has {latest} versions"
                )));
            }
            // A column added after the requested version does not exist in the
            // restored table; drop it from the clone's declaration.
            let restored = load_table(staging).await?;
            let restored_schema = restored
                .table_provider()
                .build()
                .await
                .map_err(|error| EmulatorError::Sql(error.to_string()))?
                .schema();
            columns.retain(|column| {
                column
                    .storage_fields()
                    .iter()
                    .all(|field| restored_schema.field_with_name(field.name()).is_ok())
            });
        }
        write_schema_sidecar(staging, columns, properties)?;
        // Open the staged copy so a broken restore fails before the target is
        // touched.
        SnowflakeTable::new(staging.to_path_buf(), columns.clone(), properties.clone()).await?;
        Ok(())
    }

    /// Clone every table, view, and stage of a schema into a new schema.
    ///
    /// Used by `CREATE SCHEMA ... CLONE` (which a database clone reuses). The
    /// new schema must not exist unless `or_replace` is set.
    pub async fn clone_schema(
        &self,
        source_database: &str,
        source_schema: &str,
        target_database: &str,
        target_schema: &str,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        if normalize(target_schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        if normalize(source_database) == normalize(target_database)
            && normalize(source_schema) == normalize(target_schema)
        {
            return Err(EmulatorError::Sql(format!(
                "Cannot clone schema '{source_database}.{source_schema}' onto itself."
            )));
        }
        if !self
            .schema_names(source_database)
            .await
            .iter()
            .any(|candidate| candidate == &normalize(source_schema))
        {
            return Err(EmulatorError::ObjectNotFound(format!(
                "{source_database}.{source_schema}"
            )));
        }
        let exists = self
            .schema_names(target_database)
            .await
            .iter()
            .any(|candidate| candidate == &normalize(target_schema));
        if exists {
            if !or_replace {
                return Err(EmulatorError::Sql(format!(
                    "Schema '{target_database}.{target_schema}' already exists."
                )));
            }
            self.drop_schema(target_database, target_schema).await?;
        }
        self.ensure_schema(target_database, target_schema).await?;
        if self
            .transient_schemas
            .read()
            .await
            .contains(&(normalize(source_database), normalize(source_schema)))
        {
            self.set_schema_transient(target_database, target_schema, true)
                .await?;
        }
        for name in self.table_names(source_database, source_schema).await {
            let provider = self
                .table_provider(source_database, source_schema, &name)
                .await?;
            let Some(table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            let columns = table.columns().to_vec();
            // The source display name (including a quoted spelling) is copied
            // with the definition.
            let properties = table.properties().clone();
            let source_path = self.table_path(source_database, source_schema, &name);
            self.clone_table(
                target_database,
                target_schema,
                &name,
                &source_path,
                None,
                columns,
                properties,
                false,
            )
            .await?;
        }
        for view in self.view_definitions(source_database, source_schema).await {
            self.define_view(target_database, target_schema, view)
                .await?;
        }
        for name in self.stage_names(source_database, source_schema).await {
            let Some(definition) = self
                .stage_definition(source_database, source_schema, &name)
                .await
            else {
                continue;
            };
            let external = definition.url.is_some();
            self.create_stage(target_database, target_schema, definition, false)
                .await?;
            if !external {
                let source_dir = self.stage_dir(source_database, source_schema, &name);
                let target_dir = self.stage_dir(target_database, target_schema, &name);
                copy_dir(&source_dir, &target_dir)?;
            }
        }
        Ok(())
    }

    /// Clone every schema of a database into a new database.
    pub async fn clone_database(
        &self,
        source: &str,
        target: &str,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        validate_path_identifier("database", target)?;
        if normalize(source) == normalize(target) {
            return Err(EmulatorError::Sql(format!(
                "Cannot clone database '{source}' onto itself."
            )));
        }
        if !self
            .database_names()
            .await
            .iter()
            .any(|candidate| candidate == &normalize(source))
        {
            return Err(EmulatorError::ObjectNotFound(source.to_string()));
        }
        let exists = self
            .database_names()
            .await
            .iter()
            .any(|candidate| candidate == &normalize(target));
        if exists {
            if !or_replace {
                return Err(EmulatorError::Sql(format!(
                    "Database '{target}' already exists."
                )));
            }
            self.drop_database(target).await?;
        }
        self.ensure_database(target).await?;
        if self
            .transient_databases
            .read()
            .await
            .contains(&normalize(source))
        {
            self.set_database_transient(target, true).await?;
        }
        for schema in self.schema_names(source).await {
            if schema == normalize("information_schema") {
                continue;
            }
            self.clone_schema(source, &schema, target, &schema, false)
                .await?;
        }
        Ok(())
    }

    /// Directory holding a table's pre-rebuild snapshots.
    fn history_root(&self, database: &str, schema: &str, table: &str) -> PathBuf {
        self.database_path(database)
            .join(normalize(schema))
            .join(HISTORY_ROOT)
            .join(normalize(table))
    }

    fn remove_history(&self, database: &str, schema: &str, table: &str) {
        let root = self.history_root(database, schema, table);
        if root.exists() {
            let _ = std::fs::remove_dir_all(root);
        }
    }

    /// Move the active table directory aside as a pre-rebuild snapshot.
    ///
    /// The snapshot keeps its own `_delta_log`, data files, and schema sidecar,
    /// so Time Travel queries before the rebuild can open it with the schema it
    /// had then.
    pub async fn archive_table(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<Option<PathBuf>, EmulatorError> {
        if normalize(schema) == "information_schema" {
            return Ok(None);
        }
        let path = self.table_path(database, schema, table);
        if !path.exists() {
            return Ok(None);
        }
        let timestamps = delta_commit_timestamps(&path).await;
        let first_millis = timestamps.iter().flatten().min().copied();
        let last_millis = timestamps.iter().flatten().max().copied();
        let schema_provider = self.schema_provider(database, schema).await?;
        let key = normalize(table);
        let root = self.history_root(database, schema, table);
        std::fs::create_dir_all(&root)?;
        let id = format!(
            "{:020}_{}",
            last_millis.unwrap_or_else(now_millis),
            &uuid::Uuid::new_v4().simple().to_string()[..8]
        );
        let snapshot = root.join(id);
        let meta = HistoryMeta {
            first_millis,
            last_millis,
        };
        // Write the metadata next to the sidecar before the move, so a failure
        // leaves the active table untouched.
        std::fs::write(path.join(HISTORY_META), serde_json::to_vec_pretty(&meta)?)?;
        let _ = schema_provider.deregister_table(&key);
        self.clear_sequences(database, schema, table);
        if let Err(error) = std::fs::rename(&path, &snapshot) {
            // Put the registration back; the directory never moved.
            if let Some((columns, properties)) = read_table_sidecar(&path) {
                let provider = SnowflakeTable::new(path, columns, properties).await?;
                self.register_table_provider(database, schema, table, Arc::new(provider))
                    .await?;
            }
            return Err(error.into());
        }
        Ok(Some(snapshot))
    }

    /// Put an archived snapshot back after a failed replacement.
    pub async fn restore_archived(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        snapshot: &Path,
    ) -> Result<(), EmulatorError> {
        let path = self.table_path(database, schema, table);
        if path.exists() {
            std::fs::remove_dir_all(&path)?;
        }
        std::fs::rename(snapshot, &path)?;
        // The archive marker belongs to the snapshot, not the restored table.
        let _ = std::fs::remove_file(path.join(HISTORY_META));
        if let Some((columns, properties)) = read_table_sidecar(&path) {
            let provider = SnowflakeTable::new(path, columns, properties).await?;
            self.register_table_provider(database, schema, table, Arc::new(provider))
                .await?;
        }
        Ok(())
    }

    /// Delete snapshots that have aged out of the table's retention window.
    pub fn purge_history(&self, database: &str, schema: &str, table: &str, retention_days: u64) {
        let path = self.table_path(database, schema, table);
        purge_history_path(&path, retention_days);
    }

    pub async fn lookup_table_provider(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Option<Arc<dyn TableProvider>> {
        let key = normalize(database);
        let catalog = self.databases.read().await.get(&key).cloned()?;
        let schema_provider = catalog.schema(&normalize(schema))?;
        schema_provider
            .table(&normalize(table))
            .await
            .ok()
            .flatten()
    }

    pub async fn register_table_provider(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        provider: Arc<dyn TableProvider>,
    ) -> Result<(), EmulatorError> {
        let schema_provider = self.ensure_schema(database, schema).await?;
        let key = normalize(table);
        if schema_provider.table_exist(&key) {
            schema_provider.deregister_table(&key)?;
        }
        schema_provider.register_table(key, provider)?;
        Ok(())
    }

    /// Rebuild a table's registration (and sidecar) after a metadata-only
    /// `ALTER TABLE`, leaving its data files untouched.
    pub async fn update_table_metadata(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
    ) -> Result<(), EmulatorError> {
        let path = self.table_path(database, schema, table);
        write_schema_sidecar(&path, &columns, &properties)?;
        let provider = SnowflakeTable::new(path, columns, properties).await?;
        self.register_table_provider(database, schema, table, Arc::new(provider))
            .await
    }

    /// Move a table's directory and registration to a new name, database, or
    /// schema. `properties` carries the new display name.
    pub async fn move_table(
        &self,
        from_database: &str,
        from_schema: &str,
        from_table: &str,
        to_database: &str,
        to_schema: &str,
        to_table: &str,
        properties: TableProperties,
    ) -> Result<(), EmulatorError> {
        if normalize(from_schema) == "information_schema"
            || normalize(to_schema) == "information_schema"
        {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        let source_schema = self.schema_provider(from_database, from_schema).await?;
        let source = source_schema
            .table(&normalize(from_table))
            .await?
            .ok_or_else(|| {
                EmulatorError::ObjectNotFound(format!("{from_database}.{from_schema}.{from_table}"))
            })?;
        let columns = (source.as_ref() as &dyn Any)
            .downcast_ref::<SnowflakeTable>()
            .map(|table| table.columns().to_vec())
            .ok_or_else(|| {
                EmulatorError::Unsupported("only Delta-backed tables can be renamed".to_string())
            })?;
        if self
            .view_definition(to_database, to_schema, to_table)
            .await
            .is_some()
        {
            // A live account answers this with the same `Object 'R5' already
            // exists.` it gives for a table, not with `as VIEW`.
            return Err(EmulatorError::ObjectExists(properties.display(to_table)));
        }
        let target_schema = self.schema_provider(to_database, to_schema).await?;
        if target_schema.table(&normalize(to_table)).await?.is_some() {
            return Err(EmulatorError::ObjectExists(properties.display(to_table)));
        }
        let from_path = self.table_path(from_database, from_schema, from_table);
        let to_path = self.table_path(to_database, to_schema, to_table);
        // Keep the original metadata so a failed move can put the source back
        // exactly as it was (the caller's properties carry the new name).
        let original_metadata = read_table_sidecar(&from_path);
        let from_history = self.history_root(from_database, from_schema, from_table);
        let to_history = self.history_root(to_database, to_schema, to_table);
        // Move the history first: if it fails, the table is still intact and
        // registered under its old name.
        let history_moved = if from_history.exists() {
            if let Some(parent) = to_history.parent() {
                std::fs::create_dir_all(parent)?;
            }
            self.remove_history(to_database, to_schema, to_table);
            std::fs::rename(&from_history, &to_history)?;
            true
        } else {
            false
        };
        let rollback = |restore_table: bool| {
            if restore_table {
                let _ = std::fs::rename(&to_path, &from_path);
                if let Some((columns, properties)) = &original_metadata {
                    let _ = write_schema_sidecar(&from_path, columns, properties);
                }
            }
            if history_moved {
                let _ = std::fs::rename(&to_history, &from_history);
            }
        };
        source_schema.deregister_table(&normalize(from_table))?;
        self.clear_sequences(from_database, from_schema, from_table);
        if let Some(parent) = to_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if let Err(error) = std::fs::rename(&from_path, &to_path) {
            rollback(false);
            self.restore_table_registration(from_database, from_schema, from_table, &from_path)
                .await;
            return Err(error.into());
        }
        if let Err(error) = write_schema_sidecar(&to_path, &columns, &properties) {
            rollback(true);
            self.restore_table_registration(from_database, from_schema, from_table, &from_path)
                .await;
            return Err(error);
        }
        let provider = match SnowflakeTable::new(to_path.clone(), columns, properties).await {
            Ok(provider) => provider,
            Err(error) => {
                rollback(true);
                self.restore_table_registration(from_database, from_schema, from_table, &from_path)
                    .await;
                return Err(error);
            }
        };
        if let Err(error) = self
            .register_table_provider(to_database, to_schema, to_table, Arc::new(provider))
            .await
        {
            rollback(true);
            self.restore_table_registration(from_database, from_schema, from_table, &from_path)
                .await;
            return Err(error);
        }
        Ok(())
    }

    async fn restore_table_registration(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        path: &Path,
    ) {
        let Some((columns, properties)) = read_table_sidecar(path) else {
            return;
        };
        if let Ok(provider) = SnowflakeTable::new(path.to_path_buf(), columns, properties).await {
            let _ = self
                .register_table_provider(database, schema, table, Arc::new(provider))
                .await;
        }
    }

    /// `ALTER TABLE a SWAP WITH b`: exchange the two tables' data and
    /// definitions, leaving both names in place.
    pub async fn swap_tables(
        &self,
        database: &str,
        schema: &str,
        first: &str,
        second: &str,
    ) -> Result<(), EmulatorError> {
        if normalize(schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        let schema_provider = self.schema_provider(database, schema).await?;
        let first_provider = schema_provider
            .table(&normalize(first))
            .await?
            .ok_or_else(|| EmulatorError::ObjectNotFound(format!("{database}.{schema}.{first}")))?;
        let second_provider = schema_provider
            .table(&normalize(second))
            .await?
            .ok_or_else(|| {
                EmulatorError::ObjectNotFound(format!("{database}.{schema}.{second}"))
            })?;
        let (first_columns, second_columns, first_properties, second_properties) = match (
            (first_provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>(),
            (second_provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>(),
        ) {
            (Some(first), Some(second)) => (
                first.columns().to_vec(),
                second.columns().to_vec(),
                first.properties().clone(),
                second.properties().clone(),
            ),
            _ => {
                return Err(EmulatorError::Unsupported(
                    "SWAP WITH is only supported for Delta-backed tables".to_string(),
                ));
            }
        };
        let first_display = first_properties.display_name.clone();
        let second_display = second_properties.display_name.clone();
        let first_path = self.table_path(database, schema, first);
        let second_path = self.table_path(database, schema, second);
        let first_original = read_table_sidecar(&first_path);
        let second_original = read_table_sidecar(&second_path);
        let spare = self.table_path(
            database,
            schema,
            &format!("__sfemu_swap_{}", uuid::Uuid::new_v4().simple()),
        );
        let first_history = self.history_root(database, schema, first);
        let second_history = self.history_root(database, schema, second);
        let spare_history = self.history_root(
            database,
            schema,
            &format!("__sfemu_swap_{}", uuid::Uuid::new_v4().simple()),
        );
        let first_history_exists = first_history.exists();
        let second_history_exists = second_history.exists();
        let mut done: Vec<(PathBuf, PathBuf)> = Vec::new();
        let move_one = |from: &Path, to: &Path, done: &mut Vec<(PathBuf, PathBuf)>| {
            if let Some(parent) = to.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::rename(from, to)?;
            done.push((from.to_path_buf(), to.to_path_buf()));
            Ok::<(), std::io::Error>(())
        };
        let moved = (|| -> std::io::Result<()> {
            move_one(&first_path, &spare, &mut done)?;
            move_one(&second_path, &first_path, &mut done)?;
            move_one(&spare, &second_path, &mut done)?;
            if first_history_exists {
                move_one(&first_history, &spare_history, &mut done)?;
            }
            if second_history_exists {
                move_one(&second_history, &first_history, &mut done)?;
            }
            if first_history_exists {
                move_one(&spare_history, &second_history, &mut done)?;
            }
            Ok(())
        })();
        if let Err(error) = moved {
            // Undo the completed renames in reverse order so both tables (and
            // their histories) end up where they started.
            for (from, to) in done.iter().rev() {
                let _ = std::fs::rename(to, from);
            }
            return Err(error.into());
        }
        // The table now called `first` holds the second table's data, so its
        // properties are the second table's; only the display name follows the
        // object name. (The display spelling of a quoted name is preserved.)
        let mut first_name_properties = second_properties;
        first_name_properties.display_name =
            first_display.or_else(|| Some(crate::model::types::snowflake_name(first)));
        let mut second_name_properties = first_properties;
        second_name_properties.display_name =
            second_display.or_else(|| Some(crate::model::types::snowflake_name(second)));

        let rollback = |done: &[(PathBuf, PathBuf)]| {
            for (from, to) in done.iter().rev() {
                let _ = std::fs::rename(to, from);
            }
            if let Some((columns, properties)) = &first_original {
                let _ = write_schema_sidecar(&first_path, columns, properties);
            }
            if let Some((columns, properties)) = &second_original {
                let _ = write_schema_sidecar(&second_path, columns, properties);
            }
        };
        if let Err(error) =
            write_schema_sidecar(&first_path, &second_columns, &first_name_properties)
        {
            rollback(&done);
            self.restore_swap_registrations(
                &schema_provider,
                database,
                schema,
                first,
                second,
                &first_path,
                &second_path,
            )
            .await;
            return Err(error);
        }
        if let Err(error) =
            write_schema_sidecar(&second_path, &first_columns, &second_name_properties)
        {
            rollback(&done);
            self.restore_swap_registrations(
                &schema_provider,
                database,
                schema,
                first,
                second,
                &first_path,
                &second_path,
            )
            .await;
            return Err(error);
        }
        let first_table =
            match SnowflakeTable::new(first_path.clone(), second_columns, first_name_properties)
                .await
            {
                Ok(table) => table,
                Err(error) => {
                    rollback(&done);
                    self.restore_swap_registrations(
                        &schema_provider,
                        database,
                        schema,
                        first,
                        second,
                        &first_path,
                        &second_path,
                    )
                    .await;
                    return Err(error);
                }
            };
        let second_table =
            match SnowflakeTable::new(second_path.clone(), first_columns, second_name_properties)
                .await
            {
                Ok(table) => table,
                Err(error) => {
                    rollback(&done);
                    self.restore_swap_registrations(
                        &schema_provider,
                        database,
                        schema,
                        first,
                        second,
                        &first_path,
                        &second_path,
                    )
                    .await;
                    return Err(error);
                }
            };
        if let Err(error) = schema_provider.deregister_table(&normalize(first)) {
            rollback(&done);
            self.restore_swap_registrations(
                &schema_provider,
                database,
                schema,
                first,
                second,
                &first_path,
                &second_path,
            )
            .await;
            return Err(error.into());
        }
        if let Err(error) = schema_provider.deregister_table(&normalize(second)) {
            rollback(&done);
            self.restore_swap_registrations(
                &schema_provider,
                database,
                schema,
                first,
                second,
                &first_path,
                &second_path,
            )
            .await;
            return Err(error.into());
        }
        if let Err(error) = schema_provider.register_table(normalize(first), Arc::new(first_table))
        {
            rollback(&done);
            self.restore_swap_registrations(
                &schema_provider,
                database,
                schema,
                first,
                second,
                &first_path,
                &second_path,
            )
            .await;
            return Err(error.into());
        }
        if let Err(error) =
            schema_provider.register_table(normalize(second), Arc::new(second_table))
        {
            let _ = schema_provider.deregister_table(&normalize(first));
            rollback(&done);
            self.restore_swap_registrations(
                &schema_provider,
                database,
                schema,
                first,
                second,
                &first_path,
                &second_path,
            )
            .await;
            return Err(error.into());
        }
        self.clear_sequences(database, schema, first);
        self.clear_sequences(database, schema, second);
        Ok(())
    }

    /// Re-register both tables after a failed swap (their directories and
    /// sidecars have been restored by the caller).
    async fn restore_swap_registrations(
        &self,
        schema_provider: &Arc<dyn datafusion::catalog::SchemaProvider>,
        database: &str,
        schema: &str,
        first: &str,
        second: &str,
        first_path: &Path,
        second_path: &Path,
    ) {
        let _ = schema_provider.deregister_table(&normalize(first));
        let _ = schema_provider.deregister_table(&normalize(second));
        self.restore_table_registration(database, schema, first, first_path)
            .await;
        self.restore_table_registration(database, schema, second, second_path)
            .await;
    }

    pub async fn create_table(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        or_replace: bool,
    ) -> Result<String, EmulatorError> {
        if normalize(schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        if columns.is_empty() {
            return Err(EmulatorError::Unsupported(format!(
                "no columns were defined for table {database}.{schema}.{table}"
            )));
        }
        let schema_provider = self.ensure_schema(database, schema).await?;
        // A folded key holds one object: a second spelling of the same name gets
        // its own key instead of colliding with the first.
        let key = self.allocate_storage_key(database, schema, table, &properties.display(table));
        if let Some(existing) = schema_provider.table(&key).await? {
            if !is_emulator_table(&existing) {
                // Snowflake keeps tables and views in one namespace and refuses to
                // replace a view with a table, even with OR REPLACE.
                return Err(EmulatorError::ObjectExistsAs {
                    name: properties.display(table),
                    kind: "VIEW",
                });
            }
            if !or_replace {
                return Err(EmulatorError::ObjectExists(properties.display(table)));
            }
            schema_provider.deregister_table(&key)?;
            self.clear_sequences(database, schema, &key);
            self.remove_history(database, schema, &key);
        }
        // The allocated key names the directory as well as the registry entry, so
        // the two objects whose names fold together keep separate files.
        let path = self.table_path(database, schema, &key);
        if path.exists() {
            snapshots::forget(&path);
            std::fs::remove_dir_all(&path)?;
        }
        create_delta_table(&path, &columns, &key).await?;
        write_schema_sidecar(&path, &columns, &properties)?;
        let provider = SnowflakeTable::new(path, columns, properties).await?;
        schema_provider
            .register_table(key.clone(), Arc::new(provider) as Arc<dyn TableProvider>)?;
        // The key the object was created under: a caller that writes into the
        // table afterwards must use it, because it is not always the folded name.
        Ok(key)
    }

    pub async fn create_table_from_batches(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        batches: Vec<datafusion::arrow::array::RecordBatch>,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        // The table is registered first and populated afterwards so that a write
        // failure can be rolled back instead of leaving a half-built table behind.
        // `create_table` decides the storage key, so the write and the rollback use
        // the key it returns: a name whose folded key another spelling holds is
        // created at its own key, and writing to the folded one would land in the
        // other object's directory.
        let key = self
            .create_table(
                database,
                schema,
                table,
                columns.clone(),
                properties.clone(),
                or_replace,
            )
            .await?;
        let path = self.table_path(database, schema, &key);
        if let Err(error) = write_batches(&path, &columns, &batches).await {
            let _ = self.drop_table(database, schema, &key).await;
            return Err(error);
        }
        Ok(())
    }

    pub async fn drop_table(
        &self,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<bool, EmulatorError> {
        self.forget_stats(&self.table_path(database, schema, table))
            .await;
        if normalize(schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        let schema_provider = self.schema_provider(database, schema).await?;
        let key = normalize(table);
        let removed = schema_provider.deregister_table(&key)?.is_some();
        self.clear_sequences(database, schema, table);
        let path = self.table_path(database, schema, table);
        if path.exists() {
            snapshots::forget(&path);
            std::fs::remove_dir_all(path)?;
        }
        self.remove_history(database, schema, table);
        Ok(removed)
    }

    pub async fn drop_schema(&self, database: &str, schema: &str) -> Result<bool, EmulatorError> {
        validate_path_identifier("database", database)?;
        validate_path_identifier("schema", schema)?;
        if normalize(schema) == "information_schema" {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        // Temporary tables live outside the permanent tree but belong to the
        // namespace, so drop them for every session, not just the caller.
        self.drop_temp_schema(database, schema);
        let key = normalize(database);
        let databases = self.databases.read().await;
        let Some(catalog) = databases.get(&key) else {
            return Ok(false);
        };
        let removed = catalog
            .deregister_schema(&normalize(schema), true)?
            .is_some();
        if removed {
            self.transient_schemas
                .write()
                .await
                .remove(&(key.clone(), normalize(schema)));
            self.schema_created
                .write()
                .await
                .remove(&(key, normalize(schema)));
            self.forget_schema_stages(database, schema).await;
            self.forget_schema_objects(database, schema).await;
            let path = self.database_path(database).join(normalize(schema));
            if path.exists() {
                std::fs::remove_dir_all(path)?;
            }
        }
        Ok(removed)
    }

    pub async fn drop_database(&self, database: &str) -> Result<bool, EmulatorError> {
        validate_path_identifier("database", database)?;
        self.drop_temp_database(database);
        let key = normalize(database);
        let removed = self.databases.write().await.remove(&key).is_some();
        if removed {
            self.transient_databases.write().await.remove(&key);
            self.database_created.write().await.remove(&key);
            self.transient_schemas
                .write()
                .await
                .retain(|(database, _)| database != &key);
            self.forget_database_stages(database).await;
            self.forget_database_objects(database).await;
            let path = self.root.join(&key);
            if path.exists() {
                std::fs::remove_dir_all(path)?;
            }
            let empty = Arc::new(MemoryCatalogProvider::new());
            let _ = self.catalogs.register_catalog(key, empty);
        }
        Ok(removed)
    }

    pub fn schema_path(&self, database: &str, schema: &str) -> PathBuf {
        self.database_path(database).join(normalize(schema))
    }

    pub fn table_path(&self, database: &str, schema: &str, table: &str) -> PathBuf {
        self.schema_path(database, schema).join(normalize(table))
    }

    /// The name a table or view in this schema was created under, if anything is
    /// stored at `key`.
    ///
    /// Read from the sidecar beside the storage directory, which is where the
    /// created spelling lives: the directory name is the folded key and cannot say
    /// whether `"MiXeD"` or `mixed` produced it. A table with no recorded display
    /// name is reported under the upper-cased key, which is the spelling an
    /// unquoted `CREATE` gives it.
    pub fn stored_display(&self, database: &str, schema: &str, key: &str) -> Option<String> {
        let path = self.table_path(database, schema, key);
        if let Some((_, properties)) = read_table_sidecar(&path) {
            return Some(match properties.display_name {
                Some(display) => display,
                // An unquoted `CREATE` records no display; the upper-cased key is
                // what a live account reports for it. A *collision* key must not be
                // reported that way — it carries a digest no statement wrote — so
                // it is left unknown, and the caller keeps its own spelling.
                None if key.contains('~') => return None,
                None => crate::model::types::snowflake_name(key),
            });
        }
        ViewDefinition::read(&path).map(|definition| definition.name)
    }

    /// The storage key an object created under `display` lives at, given the
    /// folded form of that name.
    ///
    /// A folded key holds one object, so a second object whose name folds to the
    /// same key lives at [`collision_key`] instead — the key is a function of the
    /// *spelling*, which is what keeps this resolvable without an index and after
    /// a restart. Nothing stored under either key means the object does not exist,
    /// and the folded key is returned so the ordinary not-found path reports it.
    pub fn resolve_storage_key(&self, database: &str, schema: &str, display: &str) -> String {
        let folded = normalize(display);
        if self.stored_display(database, schema, &folded).as_deref() == Some(display) {
            return folded;
        }
        let collision = collision_key(&folded, display);
        if self.stored_display(database, schema, &collision).as_deref() == Some(display) {
            return collision;
        }
        folded
    }

    /// The name the object this spelling reaches was created under, with its key.
    ///
    /// `None` when nothing is stored under the folded key or its collision slot,
    /// which is the ordinary not-found case rather than a wrong spelling.
    pub fn stored_display_for(
        &self,
        database: &str,
        schema: &str,
        display: &str,
    ) -> Option<(String, String)> {
        let key = self.resolve_storage_key(database, schema, display);
        self.stored_display(database, schema, &key)
            .map(|stored| (key, stored))
    }

    /// The key an object this spelling names would be created under.
    ///
    /// A `CREATE` uses this so that a name whose folded key another spelling holds
    /// is created at its own key rather than refused, and [`Self::allocate_storage_key`]
    /// agrees with it when the write happens.
    pub fn creation_key(&self, database: &str, schema: &str, display: &str) -> String {
        self.allocate_storage_key(database, schema, &normalize(display), display)
    }

    /// The key a new object is created under: the requested one, unless another
    /// spelling already holds it.
    ///
    /// `key` is the folded name for an ordinary `CREATE` — but not always: the
    /// table an `ALTER TABLE` rebuild copies into has a generated key and borrows
    /// the source's display name, and it must keep its generated key.
    fn allocate_storage_key(
        &self,
        database: &str,
        schema: &str,
        key: &str,
        display: &str,
    ) -> String {
        let key = normalize(key);
        match self.stored_display(database, schema, &key) {
            None => key,
            Some(existing) if existing == display => key,
            Some(_) => collision_key(&key, display),
        }
    }

    /// Validate a table identifier triple before building a path from it.
    pub fn validate_table_path(
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<(), EmulatorError> {
        validate_table_identifier(database, schema, table)
    }

    fn database_path(&self, database: &str) -> PathBuf {
        self.root.join(normalize(database))
    }
}

/// Key of an `AUTOINCREMENT`/`IDENTITY` sequence.
pub fn sequence_key(database: &str, schema: &str, table: &str, column: &str) -> String {
    format!(
        "{}.{}.{}.{}",
        normalize(database),
        normalize(schema),
        normalize(table),
        normalize(column)
    )
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct IdentitySequenceState {
    next_value: Option<i64>,
    #[serde(default)]
    cache: SequenceCache,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum StoredIdentity {
    State(IdentitySequenceState),
    Last(i64),
}

fn read_identity_sidecar(table_dir: &Path) -> HashMap<String, StoredIdentity> {
    std::fs::read_to_string(table_dir.join(IDENTITY_SIDECAR))
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default()
}

fn write_identity_sidecar(
    table_dir: &Path,
    values: &HashMap<String, StoredIdentity>,
) -> Result<(), EmulatorError> {
    std::fs::create_dir_all(table_dir)?;
    let temporary = table_dir.join(format!("{IDENTITY_SIDECAR}.tmp"));
    std::fs::write(&temporary, serde_json::to_vec_pretty(values)?)?;
    std::fs::rename(&temporary, table_dir.join(IDENTITY_SIDECAR))?;
    Ok(())
}

/// Carry a table's identity counters into a rebuilt copy of the same table.
pub(crate) fn copy_identity_sidecar(from: &Path, to: &Path) -> Result<(), EmulatorError> {
    let source = from.join(IDENTITY_SIDECAR);
    if source.exists() {
        std::fs::create_dir_all(to)?;
        std::fs::copy(source, to.join(IDENTITY_SIDECAR))?;
    }
    Ok(())
}

/// Build the `INFORMATION_SCHEMA` schema of `database`.
///
/// `temp` is the querying session's temporary namespace. Passing it makes the
/// views include that session's temporary tables and nobody else's, which is
/// how Snowflake scopes them.
pub fn information_schema_provider(
    database: &str,
    store: &Arc<CatalogStore>,
    temp: Option<Arc<TempStore>>,
) -> Result<Arc<dyn SchemaProvider>, EmulatorError> {
    let schema_provider: Arc<dyn SchemaProvider> = Arc::new(MemorySchemaProvider::new());
    for view in InfoSchemaView::ALL {
        let provider = InformationSchemaTable::new(
            view,
            database.to_uppercase(),
            Arc::downgrade(store),
            temp.clone(),
        );
        schema_provider.register_table(
            view.name().to_lowercase(),
            Arc::new(provider) as Arc<dyn TableProvider>,
        )?;
    }
    Ok(schema_provider)
}

pub fn normalize(identifier: &str) -> String {
    identifier.trim().to_lowercase()
}

/// Identifiers become filesystem path components (`<database>/<schema>/<table>`,
/// stage directories, user stage roots). Reject anything that could escape its
/// component instead of letting `Path::join` interpret it.
///
/// A leading `.` is rejected as well: the emulator keeps its own state in
/// dot-named entries inside those directories (`.sfemu_stats.json`,
/// `.sfemu_view.json`, `.sfemu_functions/`, the transient markers), and a table
/// or schema named `.sfemu_functions` would share the directory with the
/// function store — `DROP TABLE` would then delete every function definition in
/// the schema.
pub fn validate_path_identifier(kind: &str, identifier: &str) -> Result<(), EmulatorError> {
    let invalid = identifier.is_empty()
        || identifier.starts_with('.')
        || identifier.contains('/')
        || identifier.contains('\\')
        || identifier.contains('\0');
    if invalid {
        return Err(EmulatorError::InvalidIdentifier(format!(
            "{kind} '{identifier}' cannot be used as a path component"
        )));
    }
    Ok(())
}

fn validate_table_identifier(
    database: &str,
    schema: &str,
    table: &str,
) -> Result<(), EmulatorError> {
    validate_path_identifier("database", database)?;
    validate_path_identifier("schema", schema)?;
    validate_path_identifier("table", table)
}

fn file_url(path: &Path) -> Result<Url, EmulatorError> {
    Url::from_file_path(path)
        .map_err(|_| EmulatorError::Sql(format!("cannot convert {path:?} to a file URL")))
}

async fn load_table(path: &Path) -> Result<DeltaTable, EmulatorError> {
    let url = file_url(path)?;
    let table = DeltaTable::try_from_url(url).await?;
    Ok(table)
}

pub async fn load_table_for_alter(path: &Path) -> Result<DeltaTable, EmulatorError> {
    load_table(path).await
}

pub async fn delta_stats(path: &Path) -> Option<DeltaStats> {
    let table = load_table(path).await.ok()?;
    stats_from_table(&table)
}

/// Statistics from an already-open handle, so callers that hold one do not pay
/// for a second transaction-log parse.
pub fn stats_from_table(table: &DeltaTable) -> Option<DeltaStats> {
    let state = table.snapshot().ok()?;
    let last_altered_micros = state
        .version_timestamp(state.version())
        .map(|value| value * 1_000);
    let created_micros = state.version_timestamp(0).map(|value| value * 1_000);
    let batch = state.add_actions_table(false).ok();
    let (row_count, bytes) = match batch {
        Some(batch) => {
            let bytes = batch
                .column_by_name("size_bytes")
                .and_then(|column| {
                    column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                })
                .map(|values| values.values().iter().sum::<i64>());
            let row_count = batch
                .schema()
                .fields()
                .iter()
                .find(|field| {
                    field.name() == "num_records" || field.name().starts_with("num_records.")
                })
                .and_then(|field| batch.column_by_name(field.name()))
                .and_then(|column| {
                    column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                })
                .map(|values| values.values().iter().sum::<i64>());
            (row_count, bytes)
        }
        None if state.version() == 0 => (Some(0), Some(0)),
        None => (None, None),
    };
    Some(DeltaStats {
        row_count,
        bytes,
        created_micros,
        last_altered_micros,
    })
}

pub fn delta_data_type(data_type: &DataType) -> Result<deltalake::kernel::DataType, EmulatorError> {
    use deltalake::kernel::DataType as DeltaDataType;
    match data_type {
        DataType::Int8 => Ok(DeltaDataType::BYTE),
        DataType::Int16 => Ok(DeltaDataType::SHORT),
        DataType::Int32 => Ok(DeltaDataType::INTEGER),
        DataType::Int64 => Ok(DeltaDataType::LONG),
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => Ok(DeltaDataType::LONG),
        DataType::UInt64 => {
            DeltaDataType::decimal(20, 0).map_err(|error| EmulatorError::Sql(error.to_string()))
        }
        DataType::Float32 | DataType::Float64 => Ok(DeltaDataType::DOUBLE),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(DeltaDataType::STRING),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            Ok(DeltaDataType::BINARY)
        }
        DataType::Boolean => Ok(DeltaDataType::BOOLEAN),
        DataType::Date32 | DataType::Date64 => Ok(DeltaDataType::DATE),
        DataType::Decimal128(precision, scale) => {
            DeltaDataType::decimal(*precision, (*scale).max(0) as u8)
                .map_err(|error| EmulatorError::Sql(error.to_string()))
        }
        DataType::Timestamp(unit, timezone) => {
            use datafusion::arrow::datatypes::TimeUnit;
            match (unit, timezone.is_some()) {
                (TimeUnit::Nanosecond, true) => Ok(DeltaDataType::TIMESTAMP_NANOS),
                (TimeUnit::Nanosecond, false) => Ok(DeltaDataType::TIMESTAMP_NANOS_NTZ),
                (_, true) => Ok(DeltaDataType::TIMESTAMP),
                (_, false) => Ok(DeltaDataType::TIMESTAMP_NTZ),
            }
        }
        other => Err(EmulatorError::Unsupported(format!(
            "Arrow type {other} cannot be stored in Delta Lake"
        ))),
    }
}

fn cast_batches_to_schema(
    batches: &[datafusion::arrow::array::RecordBatch],
    schema: &Schema,
) -> Result<Vec<datafusion::arrow::array::RecordBatch>, EmulatorError> {
    let mut output = Vec::with_capacity(batches.len());
    for batch in batches {
        if batch.num_columns() != schema.fields().len() {
            return Err(EmulatorError::Sql(format!(
                "the query returns {} columns but {} columns were declared",
                batch.num_columns(),
                schema.fields().len()
            )));
        }
        let mut arrays = Vec::with_capacity(schema.fields().len());
        // Positional mapping: a CTAS column takes the name of the projected
        // expression, which is not always a resolvable name (`SELECT 1` yields
        // `Int64(1)`, a `TIMESTAMP_TZ` projection carries a hidden offset column).
        for (index, field) in schema.fields().iter().enumerate() {
            let column = batch.column(index);
            arrays.push(if column.data_type() == field.data_type() {
                Arc::clone(column)
            } else {
                datafusion::arrow::compute::cast(column, field.data_type())?
            });
        }
        output.push(datafusion::arrow::array::RecordBatch::try_new(
            Arc::new(schema.clone()),
            arrays,
        )?);
    }
    Ok(output)
}

/// `true` when the registered provider is an emulator table (as opposed to a
/// DataFusion view, which shares the namespace).
pub fn is_emulator_table(provider: &Arc<dyn TableProvider>) -> bool {
    (provider.as_ref() as &dyn Any)
        .downcast_ref::<SnowflakeTable>()
        .is_some()
}

/// Create an empty Delta table for `columns` at `path`.
pub(crate) async fn create_delta_table(
    path: &Path,
    columns: &[DeclaredColumn],
    table: &str,
) -> Result<(), EmulatorError> {
    std::fs::create_dir_all(path)?;
    let arrow_schema = Arc::new(Schema::new(
        columns
            .iter()
            .flat_map(DeclaredColumn::storage_fields)
            .collect::<Vec<Field>>(),
    ));
    let table_uri = file_url(path)?;
    let delta = DeltaTable::try_from_url(table_uri).await?;
    let mut builder = delta
        .create()
        .with_table_name(table.to_lowercase())
        .with_raise_if_key_not_exists(false)
        .with_configuration([
            (COLUMN_TYPES_PROPERTY, Some(encode_column_types(columns))),
            // One commit per statement means the log grows by a file per statement,
            // and a load replays every commit after the last checkpoint. Delta's
            // default interval is 100, which is a lot of log to replay for a table a
            // connector wrote a hundred rows into; ten keeps that bounded and costs
            // one checkpoint per ten commits.
            (
                CHECKPOINT_INTERVAL_PROPERTY,
                Some(CHECKPOINT_INTERVAL.to_string()),
            ),
        ]);
    for field in arrow_schema.fields() {
        builder = builder.with_column(
            field.name().clone(),
            delta_data_type(field.data_type())?,
            field.is_nullable(),
            None,
        );
    }
    let _ = builder.await?;
    Ok(())
}

/// Write `batches` into an existing Delta table directory.
pub(crate) async fn write_batches(
    path: &Path,
    columns: &[DeclaredColumn],
    batches: &[datafusion::arrow::array::RecordBatch],
) -> Result<(), EmulatorError> {
    let storage_schema = Arc::new(Schema::new(
        columns
            .iter()
            .flat_map(DeclaredColumn::storage_fields)
            .collect::<Vec<Field>>(),
    ));
    let batches = cast_batches_to_schema(batches, &storage_schema)?;
    enforce_text_lengths(columns, &batches)?;
    if batches.is_empty() {
        // A `CREATE TABLE ... AS SELECT` that returns no rows still creates an
        // empty table, and an empty Delta commit is not needed for that.
        return Ok(());
    }
    let delta = load_table(path).await?;
    let committed = delta
        .write(batches)
        .with_save_mode(deltalake::protocol::SaveMode::Overwrite)
        // The same commit properties the row path uses: they are what makes the
        // post-commit hook write a checkpoint, without which every later statement
        // replays the transaction log from its first version.
        .with_commit_properties(commit_properties())
        .await?;
    snapshots::remember(path, committed);
    Ok(())
}

/// Reject a value longer than its declared `VARCHAR(n)`.
///
/// Snowflake raises error 100078 ("String '…' is too long and would be
/// truncated") rather than truncating, and it does so on write — so this runs on
/// the single funnel every insert and `CREATE TABLE … AS SELECT` passes through,
/// not in the encoders where the row has already been stored.
fn enforce_text_lengths(
    columns: &[DeclaredColumn],
    batches: &[datafusion::arrow::array::RecordBatch],
) -> Result<(), EmulatorError> {
    use datafusion::arrow::array::Array;

    for (index, column) in columns.iter().enumerate() {
        let SnowflakeType::Text {
            length: Some(length),
        } = column.snowflake_type
        else {
            continue;
        };
        // `VARCHAR` without an explicit length carries the 16 MB default and is
        // not worth scanning on every write.
        if length >= crate::model::types::DEFAULT_VARCHAR_LENGTH {
            continue;
        }
        for batch in batches {
            let Some(array) = batch
                .column(index)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
            else {
                continue;
            };
            for row in 0..array.len() {
                if array.is_null(row) {
                    continue;
                }
                let value = array.value(row);
                if value.chars().count() as u64 > length {
                    return Err(EmulatorError::TextTooLong {
                        value: truncate_for_message(value),
                    });
                }
            }
        }
    }
    Ok(())
}

/// Snowflake quotes the offending value; keep the message bounded.
fn truncate_for_message(value: &str) -> String {
    const LIMIT: usize = 64;
    if value.chars().count() <= LIMIT {
        return value.to_string();
    }
    let prefix: String = value.chars().take(LIMIT).collect();
    format!("{prefix}…")
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

async fn delta_commit_timestamps(path: &Path) -> Vec<Option<i64>> {
    let Ok(table) = load_table(path).await else {
        return Vec::new();
    };
    let mut history = table.history(None);
    let mut timestamps = Vec::new();
    while let Some(info) = futures::StreamExt::next(&mut history).await {
        if let Ok(info) = info {
            timestamps.push(info.timestamp);
        }
    }
    timestamps
}

pub(crate) fn copy_dir(source: &Path, target: &Path) -> Result<(), EmulatorError> {
    std::fs::create_dir_all(target)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let destination = target.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &destination)?;
        } else {
            std::fs::copy(entry.path(), destination)?;
        }
    }
    Ok(())
}

pub fn delta_struct_field(field: &Field) -> Result<deltalake::kernel::StructField, EmulatorError> {
    Ok(deltalake::kernel::StructField::new(
        field.name().clone(),
        delta_data_type(field.data_type())?,
        field.is_nullable(),
    ))
}

fn encode_column_types(columns: &[DeclaredColumn]) -> String {
    let sidecar = SchemaSidecar {
        properties: None,
        columns: columns.iter().map(SidecarColumn::from).collect(),
    };
    serde_json::to_string(&sidecar).unwrap_or_else(|_| "{\"columns\":[]}".to_string())
}

fn decode_column_types(text: &str) -> Option<Vec<DeclaredColumn>> {
    let sidecar: SchemaSidecar = serde_json::from_str(text).ok()?;
    sidecar
        .columns
        .into_iter()
        .map(SidecarColumn::into_declared)
        .collect()
}

/// Read the declared Snowflake types from an already-loaded table's Delta
/// properties.
///
/// The kernel keeps `Metadata::configuration` private, but the metadata action
/// is `Serialize`d as camelCase JSON, so a round-trip exposes it.
fn column_types_from_table(table: &DeltaTable) -> Option<Vec<DeclaredColumn>> {
    let snapshot = table.snapshot().ok()?;
    let value = serde_json::to_value(snapshot.metadata()).ok()?;
    let encoded = value
        .get("configuration")?
        .get(COLUMN_TYPES_PROPERTY)?
        .as_str()?;
    decode_column_types(encoded)
}

/// Recover a declared type from the text the sidecar stores.
///
/// The type grammar is parsed on its own, not through a wrapping
/// `CREATE TABLE t (c <type>)` statement: the statement grammar pulls in
/// `parse_create_table`, whose debug-build frames are ~230 KB on their own, and
/// this runs once per column every time a sidecar is read.
fn parse_sql_type(sql_type: &str) -> Option<SnowflakeType> {
    let dialect = datafusion::sql::sqlparser::dialect::SnowflakeDialect {};
    let mut parser = datafusion::sql::sqlparser::parser::Parser::new(&dialect)
        .try_with_sql(sql_type)
        .ok()?;
    let data_type = parser.parse_data_type().ok()?;
    SnowflakeType::from_sql(&data_type).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A write guard excludes readers and readers share the lock; the registry
    /// hands out the same lock for the same table key.
    #[tokio::test]
    async fn table_locks_are_shared_and_exclusive() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = CatalogStore::open(dir.path().to_path_buf()).await.unwrap();
        let first = catalog.table_lock("db", "schema", "table");
        let second = catalog.table_lock("DB", "SCHEMA", "TABLE");
        assert!(Arc::ptr_eq(&first, &second), "same key shares one lock");

        let write = first.clone().write_owned().await;
        assert!(
            second.clone().try_read().is_err(),
            "write excludes a reader"
        );
        drop(write);
        let read = second.try_read().unwrap();
        assert!(first.try_read().is_ok(), "readers share the lock");
        drop(read);
        assert!(first.try_write().is_ok());
    }
}
