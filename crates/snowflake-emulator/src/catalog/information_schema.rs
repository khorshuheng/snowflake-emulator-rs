use std::any::Any;
use std::fmt;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Result as DfResult;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::ExecutionPlan;
use serde_json::{Value, json};

use crate::catalog::{
    CatalogSnapshot, CatalogStore, DatabaseSnapshot, DeltaStats, SchemaSnapshot, SnowflakeTable,
    TableKind, TempStore, delta_stats,
};
use crate::error::EmulatorError;
use crate::model::types::{DeclaredColumn, SnowflakeType, snowflake_type_for_arrow};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InfoSchemaView {
    Tables,
    Columns,
    Schemata,
    Views,
    Databases,
    Functions,
    Procedures,
    Stages,
    FileFormats,
    Sequences,
    TableConstraints,
    KeyColumnUsage,
    ConstraintColumnUsage,
    ReferentialConstraints,
    CheckConstraints,
}

impl InfoSchemaView {
    pub const ALL: [Self; 15] = [
        Self::Tables,
        Self::Columns,
        Self::Schemata,
        Self::Views,
        Self::Databases,
        Self::Functions,
        Self::Procedures,
        Self::Stages,
        Self::FileFormats,
        Self::Sequences,
        Self::TableConstraints,
        Self::KeyColumnUsage,
        Self::ConstraintColumnUsage,
        Self::ReferentialConstraints,
        Self::CheckConstraints,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Tables => "TABLES",
            Self::Columns => "COLUMNS",
            Self::Schemata => "SCHEMATA",
            Self::Views => "VIEWS",
            Self::Databases => "DATABASES",
            Self::Functions => "FUNCTIONS",
            Self::Procedures => "PROCEDURES",
            Self::Stages => "STAGES",
            Self::FileFormats => "FILE_FORMATS",
            Self::Sequences => "SEQUENCES",
            Self::TableConstraints => "TABLE_CONSTRAINTS",
            Self::KeyColumnUsage => "KEY_COLUMN_USAGE",
            Self::ConstraintColumnUsage => "CONSTRAINT_COLUMN_USAGE",
            Self::ReferentialConstraints => "REFERENTIAL_CONSTRAINTS",
            Self::CheckConstraints => "CHECK_CONSTRAINTS",
        }
    }

    pub fn schema(self) -> SchemaRef {
        let fields = match self {
            Self::Tables => vec![
                text("TABLE_CATALOG"),
                text("TABLE_SCHEMA"),
                text("TABLE_NAME"),
                text("TABLE_OWNER"),
                text("TABLE_TYPE"),
                text("IS_TRANSIENT"),
                text("CLUSTERING_KEY"),
                number("ROW_COUNT"),
                number("BYTES"),
                number("RETENTION_TIME"),
                text("SELF_REFERENCING_COLUMN_NAME"),
                text("REFERENCE_GENERATION"),
                text("USER_DEFINED_TYPE_CATALOG"),
                text("USER_DEFINED_TYPE_SCHEMA"),
                text("USER_DEFINED_TYPE_NAME"),
                text("IS_INSERTABLE_INTO"),
                text("IS_TYPED"),
                text("COMMIT_ACTION"),
                timestamp("CREATED"),
                timestamp("LAST_ALTERED"),
                timestamp("LAST_DDL"),
                text("LAST_DDL_BY"),
                boolean("AUTO_CLUSTERING_ON"),
                text("COMMENT"),
                text("IS_TEMPORARY"),
                text("IS_ICEBERG"),
                text("IS_DYNAMIC"),
                text("IS_IMMUTABLE"),
                text("IS_HYBRID"),
            ],
            Self::Columns => {
                let mut fields = vec![
                    text("TABLE_CATALOG"),
                    text("TABLE_SCHEMA"),
                    text("TABLE_NAME"),
                    text("COLUMN_NAME"),
                    number("ORDINAL_POSITION"),
                    text("COLUMN_DEFAULT"),
                    text("IS_NULLABLE"),
                    text("DATA_TYPE"),
                    number("CHARACTER_MAXIMUM_LENGTH"),
                    number("CHARACTER_OCTET_LENGTH"),
                    number("NUMERIC_PRECISION"),
                    number("NUMERIC_PRECISION_RADIX"),
                    number("NUMERIC_SCALE"),
                    number("DATETIME_PRECISION"),
                    text("INTERVAL_TYPE"),
                    number("INTERVAL_PRECISION"),
                    text("CHARACTER_SET_CATALOG"),
                    text("CHARACTER_SET_SCHEMA"),
                    text("CHARACTER_SET_NAME"),
                    text("COLLATION_CATALOG"),
                    text("COLLATION_SCHEMA"),
                    text("COLLATION_NAME"),
                    text("DOMAIN_CATALOG"),
                    text("DOMAIN_SCHEMA"),
                    text("DOMAIN_NAME"),
                    text("UDT_CATALOG"),
                    text("UDT_SCHEMA"),
                    text("UDT_NAME"),
                    text("SCOPE_CATALOG"),
                    text("SCOPE_SCHEMA"),
                    text("SCOPE_NAME"),
                    number("MAXIMUM_CARDINALITY"),
                    text("DTD_IDENTIFIER"),
                    text("IS_SELF_REFERENCING"),
                    text("IS_IDENTITY"),
                    text("IDENTITY_GENERATION"),
                    text("IDENTITY_START"),
                    text("IDENTITY_INCREMENT"),
                    text("IDENTITY_MAXIMUM"),
                    text("IDENTITY_MINIMUM"),
                    text("IDENTITY_CYCLE"),
                    text("IDENTITY_ORDERED"),
                    text("SCHEMA_EVOLUTION_RECORD"),
                    text("COMMENT"),
                    text("DATA_TYPE_ALIAS"),
                    text("EXPRESSION"),
                    text("KIND"),
                ];
                fields.shrink_to_fit();
                fields
            }
            Self::Schemata => vec![
                text("CATALOG_NAME"),
                text("SCHEMA_NAME"),
                text("SCHEMA_OWNER"),
                text("IS_TRANSIENT"),
                text("IS_MANAGED_ACCESS"),
                number("RETENTION_TIME"),
                text("DEFAULT_CHARACTER_SET_CATALOG"),
                text("DEFAULT_CHARACTER_SET_SCHEMA"),
                text("DEFAULT_CHARACTER_SET_NAME"),
                text("SQL_PATH"),
                timestamp("CREATED"),
                timestamp("LAST_ALTERED"),
                text("COMMENT"),
            ],
            Self::Views => vec![
                text("TABLE_CATALOG"),
                text("TABLE_SCHEMA"),
                text("TABLE_NAME"),
                text("TABLE_OWNER"),
                text("VIEW_DEFINITION"),
                text("CHECK_OPTION"),
                text("IS_UPDATABLE"),
                text("INSERTABLE_INTO"),
                text("IS_SECURE"),
                timestamp("CREATED"),
                timestamp("LAST_ALTERED"),
                timestamp("LAST_DDL"),
                text("LAST_DDL_BY"),
                text("COMMENT"),
            ],
            // The live `INFORMATION_SCHEMA.FUNCTIONS` column list; the columns
            // that only describe Java/Python handlers are null here.
            Self::Functions => vec![
                text("FUNCTION_CATALOG"),
                text("FUNCTION_SCHEMA"),
                text("FUNCTION_NAME"),
                text("FUNCTION_OWNER"),
                text("ARGUMENT_SIGNATURE"),
                text("DATA_TYPE"),
                number("CHARACTER_MAXIMUM_LENGTH"),
                number("CHARACTER_OCTET_LENGTH"),
                number("NUMERIC_PRECISION"),
                number("NUMERIC_PRECISION_RADIX"),
                number("NUMERIC_SCALE"),
                text("FUNCTION_LANGUAGE"),
                text("FUNCTION_DEFINITION"),
                text("VOLATILITY"),
                text("IS_NULL_CALL"),
                text("IS_SECURE"),
                timestamp("CREATED"),
                timestamp("LAST_ALTERED"),
                text("COMMENT"),
                text("IS_EXTERNAL"),
                text("API_INTEGRATION"),
                text("CONTEXT_HEADERS"),
                number("MAX_BATCH_ROWS"),
                text("REQUEST_TRANSLATOR"),
                text("RESPONSE_TRANSLATOR"),
                text("COMPRESSION"),
                text("IMPORTS"),
                text("HANDLER"),
                text("TARGET_PATH"),
                text("RUNTIME_VERSION"),
                text("PACKAGES"),
                text("INSTALLED_PACKAGES"),
                text("IS_MEMOIZABLE"),
                text("EXTERNAL_ACCESS_INTEGRATIONS"),
                text("SECRETS"),
                text("IS_DATA_METRIC"),
                text("IS_AGGREGATE"),
                text("ARTIFACT_REPOSITORY"),
            ],
            // The live `INFORMATION_SCHEMA.PROCEDURES` column list.
            Self::Procedures => vec![
                text("PROCEDURE_CATALOG"),
                text("PROCEDURE_SCHEMA"),
                text("PROCEDURE_NAME"),
                text("PROCEDURE_OWNER"),
                text("OWNER_ROLE_TYPE"),
                text("ARGUMENT_SIGNATURE"),
                text("DATA_TYPE"),
                number("CHARACTER_MAXIMUM_LENGTH"),
                number("CHARACTER_OCTET_LENGTH"),
                number("NUMERIC_PRECISION"),
                number("NUMERIC_PRECISION_RADIX"),
                number("NUMERIC_SCALE"),
                text("PROCEDURE_LANGUAGE"),
                text("PROCEDURE_DEFINITION"),
                timestamp("CREATED"),
                timestamp("LAST_ALTERED"),
                text("COMMENT"),
                text("EXTERNAL_ACCESS_INTEGRATIONS"),
                text("SECRETS"),
                text("RUNTIME_VERSION"),
                text("PACKAGES"),
                text("INSTALLED_PACKAGES"),
                text("ARTIFACT_REPOSITORY"),
            ],
            Self::Stages => vec![
                text("STAGE_CATALOG"),
                text("STAGE_SCHEMA"),
                text("STAGE_NAME"),
                text("STAGE_URL"),
                text("STAGE_REGION"),
                text("STAGE_TYPE"),
                text("STAGE_OWNER"),
                text("COMMENT"),
                timestamp("CREATED"),
                timestamp("LAST_ALTERED"),
            ],
            // The documented column list of `INFORMATION_SCHEMA.FILE_FORMATS`; the
            // option columns report the value the format is read with, defaults
            // included, so a row describes the load rather than the clause.
            Self::FileFormats => vec![
                text("FILE_FORMAT_CATALOG"),
                text("FILE_FORMAT_SCHEMA"),
                text("FILE_FORMAT_NAME"),
                text("FILE_FORMAT_OWNER"),
                text("FILE_FORMAT_TYPE"),
                text("RECORD_DELIMITER"),
                text("FIELD_DELIMITER"),
                number("SKIP_HEADER"),
                text("DATE_FORMAT"),
                text("TIME_FORMAT"),
                text("TIMESTAMP_FORMAT"),
                text("BINARY_FORMAT"),
                text("ESCAPE"),
                text("ESCAPE_UNENCLOSED_FIELD"),
                text("TRIM_SPACE"),
                text("FIELD_OPTIONALLY_ENCLOSED_BY"),
                text("NULL_IF"),
                text("COMPRESSION"),
                text("ERROR_ON_COLUMN_COUNT_MISMATCH"),
                timestamp("CREATED"),
                timestamp("LAST_ALTERED"),
                text("COMMENT"),
            ],
            // `sql-reference/info-schema/sequences`: 18 columns. START/NEXT/
            // INCREMENT are VARCHAR in the view, while the precision fields are
            // NUMBER.
            Self::Sequences => vec![
                text("SEQUENCE_CATALOG"),
                text("SEQUENCE_SCHEMA"),
                text("SEQUENCE_NAME"),
                text("SEQUENCE_OWNER"),
                text("DATA_TYPE"),
                number("NUMERIC_PRECISION"),
                number("NUMERIC_PRECISION_RADIX"),
                number("NUMERIC_SCALE"),
                text("START_VALUE"),
                text("MINIMUM_VALUE"),
                text("MAXIMUM_VALUE"),
                text("NEXT_VALUE"),
                text("INCREMENT"),
                text("CYCLE_OPTION"),
                timestamp("CREATED"),
                timestamp("LAST_ALTERED"),
                text("ORDERED"),
                text("COMMENT"),
            ],
            Self::Databases => vec![
                text("DATABASE_NAME"),
                text("DATABASE_OWNER"),
                text("IS_TRANSIENT"),
                text("COMMENT"),
                timestamp("CREATED"),
                timestamp("LAST_ALTERED"),
                text("TYPE"),
                text("IS_DEFAULT"),
                text("BUDGET"),
            ],
            // `sql-reference/info-schema/table_constraints`: 14 columns.
            Self::TableConstraints => vec![
                text("CONSTRAINT_CATALOG"),
                text("CONSTRAINT_SCHEMA"),
                text("CONSTRAINT_NAME"),
                text("TABLE_CATALOG"),
                text("TABLE_SCHEMA"),
                text("TABLE_NAME"),
                text("CONSTRAINT_TYPE"),
                text("IS_DEFERRABLE"),
                text("INITIALLY_DEFERRED"),
                text("ENFORCED"),
                text("COMMENT"),
                timestamp("CREATED"),
                timestamp("LAST_ALTERED"),
                text("RELY"),
            ],
            // The SQL-standard key column usage shape clients read for
            // constraints: one row per key column, ordered by key sequence.
            Self::KeyColumnUsage => vec![
                text("CONSTRAINT_CATALOG"),
                text("CONSTRAINT_SCHEMA"),
                text("CONSTRAINT_NAME"),
                text("TABLE_CATALOG"),
                text("TABLE_SCHEMA"),
                text("TABLE_NAME"),
                text("COLUMN_NAME"),
                number("ORDINAL_POSITION"),
                number("POSITION_IN_UNIQUE_CONSTRAINT"),
            ],
            Self::ConstraintColumnUsage => vec![
                text("CONSTRAINT_CATALOG"),
                text("CONSTRAINT_SCHEMA"),
                text("CONSTRAINT_NAME"),
                text("TABLE_CATALOG"),
                text("TABLE_SCHEMA"),
                text("TABLE_NAME"),
                text("COLUMN_NAME"),
            ],
            // `sql-reference/info-schema/referential_constraints`: 12 columns.
            Self::ReferentialConstraints => vec![
                text("CONSTRAINT_CATALOG"),
                text("CONSTRAINT_SCHEMA"),
                text("CONSTRAINT_NAME"),
                text("UNIQUE_CONSTRAINT_CATALOG"),
                text("UNIQUE_CONSTRAINT_SCHEMA"),
                text("UNIQUE_CONSTRAINT_NAME"),
                text("MATCH_OPTION"),
                text("UPDATE_RULE"),
                text("DELETE_RULE"),
                text("COMMENT"),
                timestamp("CREATED"),
                timestamp("LAST_ALTERED"),
            ],
            // `sql-reference/info-schema/check_constraints`: 5 columns.
            Self::CheckConstraints => vec![
                text("CONSTRAINT_CATALOG"),
                text("CONSTRAINT_SCHEMA"),
                text("CONSTRAINT_TABLE"),
                text("CONSTRAINT_NAME"),
                text("CHECK_CLAUSE"),
            ],
        };
        Arc::new(Schema::new(fields))
    }
}

#[derive(Debug)]
pub struct InformationSchemaTable {
    view: InfoSchemaView,
    database: String,
    catalog: Weak<CatalogStore>,
    /// Present when the view is served through a session context, in which case
    /// the rows of that session's temporary tables are merged in.
    temp: Option<Arc<TempStore>>,
}

/// A temporary table of the querying session, as seen by the metadata views.
struct TempTableEntry {
    name: String,
    columns: Vec<DeclaredColumn>,
    path: std::path::PathBuf,
    properties: crate::catalog::TableProperties,
}

impl InformationSchemaTable {
    pub fn new(
        view: InfoSchemaView,
        database: String,
        catalog: Weak<CatalogStore>,
        temp: Option<Arc<TempStore>>,
    ) -> Self {
        Self {
            view,
            database,
            catalog,
            temp,
        }
    }

    /// Temporary tables of the querying session in one schema, sorted by name.
    async fn session_temp_tables(&self, database: &str, schema: &str) -> Vec<TempTableEntry> {
        let Some(temp) = &self.temp else {
            return Vec::new();
        };
        let mut entries = Vec::new();
        for name in temp.table_names(database, schema) {
            let Some(provider) = temp.table_provider(database, schema, &name).await else {
                continue;
            };
            let Some(table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            entries.push(TempTableEntry {
                name,
                columns: table.columns().to_vec(),
                path: table.path().to_path_buf(),
                properties: table.properties().clone(),
            });
        }
        entries
    }

    async fn rows(&self, snapshot: &CatalogSnapshot) -> Result<Vec<Vec<Value>>, EmulatorError> {
        match self.view {
            InfoSchemaView::Tables => self.table_rows(snapshot).await,
            InfoSchemaView::Columns => self.column_rows(snapshot).await,
            InfoSchemaView::Schemata => Ok(self.schemata_rows(snapshot)),
            InfoSchemaView::Views => Ok(self.view_rows(snapshot)),
            InfoSchemaView::Databases => Ok(self.database_rows(snapshot)),
            InfoSchemaView::Functions => self.function_rows(snapshot).await,
            InfoSchemaView::Procedures => self.procedure_rows(snapshot).await,
            InfoSchemaView::Stages => self.stage_rows(snapshot).await,
            InfoSchemaView::FileFormats => self.file_format_rows(snapshot).await,
            InfoSchemaView::Sequences => Ok(self.sequence_rows(snapshot)),
            InfoSchemaView::TableConstraints
            | InfoSchemaView::KeyColumnUsage
            | InfoSchemaView::ConstraintColumnUsage
            | InfoSchemaView::ReferentialConstraints
            | InfoSchemaView::CheckConstraints => self.constraint_rows(snapshot).await,
        }
    }

    /// One row set for the five constraint views, all rendered from the same
    /// `TableProperties::effective_constraints` the `SHOW … KEYS` family reads.
    async fn constraint_rows(
        &self,
        snapshot: &CatalogSnapshot,
    ) -> Result<Vec<Vec<Value>>, EmulatorError> {
        let tables = self.constraint_tables(snapshot).await;
        let mut rows = Vec::new();
        for table in &tables {
            let constraints = table.properties.effective_constraints(&table.columns);
            for (index, constraint) in constraints.iter().enumerate() {
                let name = constraint.resolved_name(&table.table_key, index);
                match self.view {
                    InfoSchemaView::TableConstraints => {
                        // `table_constraints` documents PRIMARY KEY, FOREIGN KEY
                        // and UNIQUE; CHECK has its own view.
                        if constraint.kind == crate::catalog::ConstraintKind::Check {
                            continue;
                        }
                        rows.push(vec![
                            Value::from(table.database_display.clone()),
                            Value::from(table.schema_display.clone()),
                            Value::from(name),
                            Value::from(table.database_display.clone()),
                            Value::from(table.schema_display.clone()),
                            Value::from(table.table_display.clone()),
                            Value::from(constraint.kind.label()),
                            Value::from("NO"),
                            // Live 10.44 reports INITIALLY_DEFERRED YES even
                            // when IS_DEFERRABLE is NO; the emulator mirrors
                            // the observed value rather than the documented one.
                            Value::from("YES"),
                            Value::from("NO"),
                            Value::Null,
                            table.created_micros.map_or(Value::Null, Value::from),
                            table.last_altered_micros.map_or(Value::Null, Value::from),
                            Value::from(if constraint.rely { "YES" } else { "NO" }),
                        ]);
                    }
                    InfoSchemaView::KeyColumnUsage => {
                        if constraint.kind == crate::catalog::ConstraintKind::Check {
                            continue;
                        }
                        // `POSITION_IN_UNIQUE_CONSTRAINT` is the referenced
                        // column's position in the key the reference matched,
                        // so a foreign key resolves its target once per
                        // constraint rather than per column.
                        let target =
                            if constraint.kind == crate::catalog::ConstraintKind::ForeignKey {
                                resolve_foreign_key_target(
                                    self,
                                    snapshot,
                                    &table.database_key,
                                    &table.schema_key,
                                    constraint,
                                )
                                .await
                            } else {
                                None
                            };
                        for (position, key) in constraint.columns.iter().enumerate() {
                            let in_unique = target
                                .as_ref()
                                .and_then(|target| target.position_in_unique_constraint(position));
                            rows.push(vec![
                                Value::from(table.database_display.clone()),
                                Value::from(table.schema_display.clone()),
                                Value::from(name.clone()),
                                Value::from(table.database_display.clone()),
                                Value::from(table.schema_display.clone()),
                                Value::from(table.table_display.clone()),
                                Value::from(crate::catalog::column_display_name(
                                    &table.columns,
                                    key,
                                )),
                                Value::from((position + 1) as i64),
                                in_unique.map_or(Value::Null, Value::from),
                            ]);
                        }
                    }
                    InfoSchemaView::ConstraintColumnUsage => {
                        for key in &constraint.columns {
                            rows.push(vec![
                                Value::from(table.database_display.clone()),
                                Value::from(table.schema_display.clone()),
                                Value::from(name.clone()),
                                Value::from(table.database_display.clone()),
                                Value::from(table.schema_display.clone()),
                                Value::from(table.table_display.clone()),
                                Value::from(crate::catalog::column_display_name(
                                    &table.columns,
                                    key,
                                )),
                            ]);
                        }
                    }
                    InfoSchemaView::ReferentialConstraints => {
                        if constraint.kind != crate::catalog::ConstraintKind::ForeignKey {
                            continue;
                        }
                        let target = resolve_foreign_key_target(
                            self,
                            snapshot,
                            &table.database_key,
                            &table.schema_key,
                            constraint,
                        )
                        .await;
                        rows.push(vec![
                            Value::from(table.database_display.clone()),
                            Value::from(table.schema_display.clone()),
                            Value::from(name),
                            target
                                .as_ref()
                                .map_or(Value::Null, |t| Value::from(t.database_name.clone())),
                            target
                                .as_ref()
                                .map_or(Value::Null, |t| Value::from(t.schema_name.clone())),
                            target
                                .as_ref()
                                .and_then(|t| t.constraint_name.clone())
                                .map_or(Value::Null, Value::from),
                            Value::from(
                                constraint
                                    .match_option
                                    .clone()
                                    .unwrap_or_else(|| "FULL".to_string()),
                            ),
                            Value::from(
                                constraint
                                    .update_rule
                                    .clone()
                                    .unwrap_or_else(|| "NO ACTION".to_string()),
                            ),
                            Value::from(
                                constraint
                                    .delete_rule
                                    .clone()
                                    .unwrap_or_else(|| "NO ACTION".to_string()),
                            ),
                            Value::Null,
                            table.created_micros.map_or(Value::Null, Value::from),
                            table.last_altered_micros.map_or(Value::Null, Value::from),
                        ]);
                    }
                    InfoSchemaView::CheckConstraints => {
                        if constraint.kind != crate::catalog::ConstraintKind::Check {
                            continue;
                        }
                        rows.push(vec![
                            Value::from(table.database_display.clone()),
                            Value::from(table.schema_display.clone()),
                            Value::from(table.table_display.clone()),
                            Value::from(name),
                            constraint
                                .expression
                                .clone()
                                .map_or(Value::Null, Value::from),
                        ]);
                    }
                    _ => {}
                }
            }
        }
        Ok(rows)
    }

    /// Every table of this database with the metadata the constraint views
    /// project, the session's temporary tables shadowing a permanent name.
    async fn constraint_tables(&self, snapshot: &CatalogSnapshot) -> Vec<ConstraintTableEntry> {
        let mut entries = Vec::new();
        for database in &snapshot.databases {
            if !self.database_matches(&database.name) {
                continue;
            }
            for schema in &database.schemas {
                if schema.name == "information_schema" {
                    continue;
                }
                let temp_tables = self.session_temp_tables(&database.name, &schema.name).await;
                for table in &temp_tables {
                    let stats = self.stats(&table.path).await;
                    entries.push(ConstraintTableEntry {
                        database_key: database.name.clone(),
                        schema_key: schema.name.clone(),
                        database_display: database.display.clone(),
                        schema_display: schema.display.clone(),
                        table_key: table.name.clone(),
                        table_display: table.properties.display(&table.name),
                        columns: table.columns.clone(),
                        properties: table.properties.clone(),
                        created_micros: stats.as_ref().and_then(|s| s.created_micros),
                        last_altered_micros: stats.as_ref().and_then(|s| s.last_altered_micros),
                    });
                }
                for table in &schema.tables {
                    if temp_tables.iter().any(|temp| temp.name == table.name) {
                        continue;
                    }
                    let stats = self.stats(&table.path).await;
                    entries.push(ConstraintTableEntry {
                        database_key: database.name.clone(),
                        schema_key: schema.name.clone(),
                        database_display: database.display.clone(),
                        schema_display: schema.display.clone(),
                        table_key: table.name.clone(),
                        table_display: table.properties.display(&table.name),
                        columns: table.columns.clone(),
                        properties: table.properties.clone(),
                        created_micros: stats.as_ref().and_then(|s| s.created_micros),
                        last_altered_micros: stats.as_ref().and_then(|s| s.last_altered_micros),
                    });
                }
            }
        }
        entries
    }

    /// `INFORMATION_SCHEMA.SEQUENCES`: the named sequence sidecars, one row
    /// per sequence of every schema in this database.
    fn sequence_rows(&self, snapshot: &CatalogSnapshot) -> Vec<Vec<Value>> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Vec::new();
        };
        let mut rows = Vec::new();
        for database in &snapshot.databases {
            if !self.database_matches(&database.name) {
                continue;
            }
            for schema in &database.schemas {
                if schema.name == "information_schema" {
                    continue;
                }
                for definition in catalog.sequence_definitions(&database.name, &schema.name) {
                    let created = definition
                        .created_on
                        .map(|millis| Value::from(millis.saturating_mul(1000)));
                    rows.push(
                        json!([
                            database.display.clone(),
                            schema.display.clone(),
                            definition.name.clone(),
                            definition
                                .owner
                                .clone()
                                .unwrap_or_else(|| "EMULATOR_USER".to_string()),
                            "NUMBER",
                            38,
                            10,
                            0,
                            definition.start.to_string(),
                            i64::MIN.to_string(),
                            i64::MAX.to_string(),
                            definition
                                .next_value
                                .map(|value| Value::from(value.to_string()))
                                .unwrap_or(Value::Null),
                            definition.increment.to_string(),
                            "NO",
                            created.clone().unwrap_or(Value::Null),
                            definition
                                .last_altered
                                .or(definition.created_on)
                                .map(|millis| Value::from(millis.saturating_mul(1000)))
                                .unwrap_or(Value::Null),
                            if definition.ordered { "YES" } else { "NO" },
                            definition.comment.clone().map_or(Value::Null, Value::from),
                        ])
                        .as_array()
                        .cloned()
                        .unwrap_or_default(),
                    );
                }
            }
        }
        rows
    }

    /// `INFORMATION_SCHEMA.STAGES`: the stage sidecars, one row per stage.
    ///
    /// The stage list is the same source `SHOW STAGES` reads, so the two surfaces
    /// cannot disagree. `STAGE_REGION` is NULL and `STAGE_TYPE` is
    /// `Internal Named` because the emulator only models internal named stages;
    /// `LAST_ALTERED` reports the creation time until `ALTER STAGE` records one
    /// (T8).
    async fn stage_rows(
        &self,
        snapshot: &CatalogSnapshot,
    ) -> Result<Vec<Vec<Value>>, EmulatorError> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Ok(Vec::new());
        };
        let mut rows = Vec::new();
        for database in &snapshot.databases {
            if !self.database_matches(&database.name) {
                continue;
            }
            for schema in &database.schemas {
                if schema.name == "information_schema" {
                    continue;
                }
                for name in catalog.stage_names(&database.name, &schema.name).await {
                    let Some(definition) = catalog
                        .stage_definition(&database.name, &schema.name, &name)
                        .await
                    else {
                        continue;
                    };
                    let created = definition
                        .created_on
                        .map(|millis| Value::from(millis.saturating_mul(1000)));
                    rows.push(
                        json!([
                            database.display.clone(),
                            schema.display.clone(),
                            definition.display_name(),
                            definition.url.clone().unwrap_or_default(),
                            Value::Null,
                            "Internal Named",
                            "EMULATOR_USER",
                            definition.comment.clone().unwrap_or_default(),
                            created.clone().unwrap_or(Value::Null),
                            // `CREATE OR REPLACE` replaces the object, and no
                            // `ALTER FILE FORMAT` exists yet, so the two stamps
                            // are the creation time.
                            created.unwrap_or(Value::Null),
                        ])
                        .as_array()
                        .cloned()
                        .unwrap_or_default(),
                    );
                }
            }
        }
        Ok(rows)
    }

    /// `INFORMATION_SCHEMA.FILE_FORMATS`: the named file formats of every schema in
    /// the database, read from the same sidecars `SHOW FILE FORMATS` lists.
    async fn file_format_rows(
        &self,
        snapshot: &CatalogSnapshot,
    ) -> Result<Vec<Vec<Value>>, EmulatorError> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Ok(Vec::new());
        };
        let mut rows = Vec::new();
        for database in &snapshot.databases {
            if !self.database_matches(&database.name) {
                continue;
            }
            for schema in &database.schemas {
                if schema.name == "information_schema" {
                    continue;
                }
                for definition in catalog
                    .file_format_definitions(&database.name, &schema.name)
                    .await
                {
                    let format = &definition.format;
                    let created = definition
                        .created_on
                        .map(|millis| Value::from(millis.saturating_mul(1000)));
                    rows.push(
                        json!([
                            database.display.clone(),
                            schema.display.clone(),
                            definition.name.to_uppercase(),
                            "EMULATOR_USER",
                            format.file_type.as_str(),
                            format.record_delimiter(),
                            format.delimiter().to_string(),
                            format.skip_header,
                            format
                                .date_format
                                .clone()
                                .unwrap_or_else(|| "AUTO".to_string()),
                            format
                                .time_format
                                .clone()
                                .unwrap_or_else(|| "AUTO".to_string()),
                            format
                                .timestamp_format
                                .clone()
                                .unwrap_or_else(|| "AUTO".to_string()),
                            format.binary_format().to_string(),
                            format.escape.clone().unwrap_or_default(),
                            format
                                .escape_unenclosed_field
                                .clone()
                                .unwrap_or_else(|| "\\".to_string()),
                            option_bool(format.trim_space),
                            format
                                .field_optionally_enclosed_by
                                .clone()
                                .unwrap_or_else(|| "\"".to_string()),
                            format.null_sequences().join(","),
                            format
                                .compression
                                .clone()
                                .unwrap_or_else(|| "AUTO".to_string()),
                            option_bool(format.error_on_column_count_mismatch),
                            created.clone().unwrap_or(Value::Null),
                            created.unwrap_or(Value::Null),
                            definition.comment.clone().unwrap_or_default(),
                        ])
                        .as_array()
                        .cloned()
                        .unwrap_or_default(),
                    );
                }
            }
        }
        Ok(rows)
    }

    /// Delta statistics, through the catalog's cache when it is available.
    async fn stats(&self, path: &std::path::Path) -> Option<DeltaStats> {
        match self.catalog.upgrade() {
            Some(catalog) => catalog.stats_by_path(path).await,
            None => delta_stats(path).await,
        }
    }

    fn database_matches(&self, name: &str) -> bool {
        name.eq_ignore_ascii_case(&self.database)
    }

    /// One row per table *and view*, from the tables, the session's temporary
    /// tables and the schema's views.
    ///
    /// `info-schema/tables` is "a row for each table and view in the specified (or
    /// current) database", and `TABLE_TYPE` is one of `BASE TABLE`,
    /// `TEMPORARY TABLE`, `EXTERNAL TABLE`, `EVENT TABLE`, `VIEW` or
    /// `MATERIALIZED VIEW`. A client that enumerates `TABLES` expects both kinds,
    /// so a view is a row here as well as in `VIEWS`.
    async fn table_rows(
        &self,
        snapshot: &CatalogSnapshot,
    ) -> Result<Vec<Vec<Value>>, EmulatorError> {
        let mut rows = Vec::new();
        for database in &snapshot.databases {
            if !self.database_matches(&database.name) {
                continue;
            }
            for schema in &database.schemas {
                if schema.name == "information_schema" {
                    continue;
                }
                // A temporary table shadows a permanent one of the same name for
                // the session that owns it, so the shadowed row is not repeated.
                let temp_tables = self.session_temp_tables(&database.name, &schema.name).await;
                for table in &temp_tables {
                    let stats = self.stats(&table.path).await;
                    // The row keeps the spelling and properties the table was
                    // created with — `table_row` reports the recorded display
                    // name — and only the kind is forced to temporary.
                    let properties = crate::catalog::TableProperties {
                        kind: TableKind::Temporary,
                        ..table.properties.clone()
                    };
                    rows.push(table_row(database, schema, &table.name, &properties, stats));
                }
                for view in &schema.views {
                    rows.push(view_row(database, schema, view));
                }
                for table in &schema.tables {
                    if temp_tables.iter().any(|temp| temp.name == table.name) {
                        continue;
                    }
                    let stats = self.stats(&table.path).await;
                    rows.push(table_row(
                        database,
                        schema,
                        &table.name,
                        &table.properties,
                        stats,
                    ));
                }
            }
            for view in InfoSchemaView::ALL {
                rows.push(information_schema_table_row(database, view));
            }
        }
        Ok(rows)
    }

    /// One row per function of every schema in the database, with the session's
    /// temporary functions merged in (they shadow a permanent signature).
    async fn function_rows(
        &self,
        snapshot: &CatalogSnapshot,
    ) -> Result<Vec<Vec<Value>>, EmulatorError> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Ok(Vec::new());
        };
        let mut rows = Vec::new();
        for database in &snapshot.databases {
            if !self.database_matches(&database.name) {
                continue;
            }
            for schema in &database.schemas {
                if schema.name == "information_schema" {
                    continue;
                }
                let mut definitions = self
                    .temp
                    .as_ref()
                    .map(|temp| temp.function_definitions(&database.name, &schema.name))
                    .unwrap_or_default();
                for permanent in catalog
                    .function_definitions(&database.name, &schema.name)
                    .await
                {
                    if !definitions
                        .iter()
                        .any(|temporary| temporary.signature_key() == permanent.signature_key())
                    {
                        definitions.push(permanent);
                    }
                }
                for definition in definitions {
                    rows.push(function_row(&database.name, &schema.name, &definition));
                }
            }
        }
        Ok(rows)
    }

    /// One row per stored procedure of every schema in the database, with the
    /// session's temporary procedures merged in (they shadow a permanent
    /// signature).
    async fn procedure_rows(
        &self,
        snapshot: &CatalogSnapshot,
    ) -> Result<Vec<Vec<Value>>, EmulatorError> {
        let Some(catalog) = self.catalog.upgrade() else {
            return Ok(Vec::new());
        };
        let mut rows = Vec::new();
        for database in &snapshot.databases {
            if !self.database_matches(&database.name) {
                continue;
            }
            for schema in &database.schemas {
                if schema.name == "information_schema" {
                    continue;
                }
                // A live account does not list session-scoped temporary
                // procedures in `INFORMATION_SCHEMA.PROCEDURES` (unlike
                // temporary functions); only the catalog's procedures appear.
                for definition in catalog
                    .procedure_definitions(&database.name, &schema.name)
                    .await
                {
                    rows.push(procedure_row(&database.name, &schema.name, &definition));
                }
            }
        }
        Ok(rows)
    }

    async fn column_rows(
        &self,
        snapshot: &CatalogSnapshot,
    ) -> Result<Vec<Vec<Value>>, EmulatorError> {
        let mut rows = Vec::new();
        for database in &snapshot.databases {
            if !self.database_matches(&database.name) {
                continue;
            }
            for schema in &database.schemas {
                if schema.name == "information_schema" {
                    continue;
                }
                let temp_tables = self.session_temp_tables(&database.name, &schema.name).await;
                for table in &temp_tables {
                    // A temporary table carries no properties sidecar here, so its
                    // reported name is the unquoted-identifier fold.
                    let reported = crate::model::types::snowflake_name(&table.name);
                    for (index, column) in table.columns.iter().enumerate() {
                        rows.push(column_row(database, schema, &reported, column, index + 1));
                    }
                }
                for table in &schema.tables {
                    if temp_tables.iter().any(|temp| temp.name == table.name) {
                        continue;
                    }
                    let reported = table.properties.display(&table.name);
                    for (index, column) in table.columns.iter().enumerate() {
                        rows.push(column_row(database, schema, &reported, column, index + 1));
                    }
                }
                // `info-schema/columns` covers "columns in tables and views". A
                // view's columns cannot be recomputed here (this side has no
                // planner), so they come from the types recorded at creation; a
                // sidecar written before that field existed contributes nothing
                // rather than a row with a guessed type.
                for view in &schema.views {
                    if view.column_types.len() != view.columns.len() {
                        continue;
                    }
                    for (index, storage) in view.columns.iter().enumerate() {
                        let Some(snowflake_type) =
                            crate::catalog::parse_type_text_public(&view.column_types[index])
                        else {
                            continue;
                        };
                        let display = view
                            .column_display
                            .get(index)
                            .filter(|display| !display.is_empty())
                            .cloned()
                            .unwrap_or_else(|| storage.clone());
                        let column = DeclaredColumn {
                            display: Some(display),
                            nullable: true,
                            ..DeclaredColumn::new(storage.clone(), snowflake_type)
                        };
                        rows.push(column_row(database, schema, &view.name, &column, index + 1));
                    }
                }
            }
            for view in InfoSchemaView::ALL {
                for (index, field) in view.schema().fields().iter().enumerate() {
                    rows.push(information_schema_column_row(
                        database,
                        view,
                        field,
                        index + 1,
                    )?);
                }
            }
        }
        Ok(rows)
    }

    fn schemata_rows(&self, snapshot: &CatalogSnapshot) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for database in &snapshot.databases {
            if !self.database_matches(&database.name) {
                continue;
            }
            for schema in &database.schemas {
                rows.push(
                    json!([
                        database.display.clone(),
                        schema.display.clone(),
                        Value::Null,
                        yes_no(schema.is_transient),
                        "N",
                        1,
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        schema
                            .created_millis
                            .map(|millis| Value::from(millis.saturating_mul(1000)))
                            .unwrap_or(Value::Null),
                        Value::Null,
                        Value::Null,
                    ])
                    .as_array()
                    .cloned()
                    .unwrap_or_default(),
                );
            }
        }
        rows
    }

    fn view_rows(&self, snapshot: &CatalogSnapshot) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for database in &snapshot.databases {
            if !self.database_matches(&database.name) {
                continue;
            }
            for schema in &database.schemas {
                if schema.name == "information_schema" {
                    continue;
                }
                for view in &schema.views {
                    rows.push(
                        json!([
                            database.display.clone(),
                            schema.display.clone(),
                            view.name.clone(),
                            Value::Null,
                            view.definition_text(),
                            Value::Null,
                            "NO",
                            "NO",
                            if view.secure { "YES" } else { "NO" },
                            view.created_on,
                            view.created_on,
                            view.created_on,
                            Value::Null,
                            view.comment,
                        ])
                        .as_array()
                        .cloned()
                        .unwrap_or_default(),
                    );
                }
            }
            for view in InfoSchemaView::ALL {
                rows.push(
                    json!([
                        database.display.clone(),
                        "INFORMATION_SCHEMA",
                        view.name(),
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        "NO",
                        "NO",
                        "NO",
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        Value::Null,
                    ])
                    .as_array()
                    .cloned()
                    .unwrap_or_default(),
                );
            }
        }
        rows
    }

    fn database_rows(&self, snapshot: &CatalogSnapshot) -> Vec<Vec<Value>> {
        snapshot
            .databases
            .iter()
            .map(|database| {
                json!([
                    database.display.clone(),
                    Value::Null,
                    yes_no(database.is_transient),
                    Value::Null,
                    database
                        .created_millis
                        .map(|millis| Value::from(millis.saturating_mul(1000)))
                        .unwrap_or(Value::Null),
                    Value::Null,
                    "STANDARD",
                    "N",
                    Value::Null,
                ])
                .as_array()
                .cloned()
                .unwrap_or_default()
            })
            .collect()
    }
}

#[async_trait]
impl TableProvider for InformationSchemaTable {
    fn schema(&self) -> SchemaRef {
        self.view.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let Some(catalog) = self.catalog.upgrade() else {
            let mem = MemTable::try_new(self.view.schema(), vec![vec![]])?;
            return mem.scan(state, projection, filters, limit).await;
        };
        let snapshot = catalog.metadata_snapshot().await;
        let rows = self
            .rows(&snapshot)
            .await
            .map_err(|error| datafusion::error::DataFusionError::Execution(error.to_string()))?;
        let batch = build_batch(&self.view.schema(), rows)?;
        let mem = MemTable::try_new(self.view.schema(), vec![vec![batch]])?;
        mem.scan(state, projection, filters, limit).await
    }
}

fn text(name: &str) -> Field {
    Field::new(name.to_lowercase(), DataType::Utf8, true)
}

fn number(name: &str) -> Field {
    Field::new(name.to_lowercase(), DataType::Int64, true)
}

fn boolean(name: &str) -> Field {
    Field::new(name.to_lowercase(), DataType::Boolean, true)
}

fn yes_no(value: bool) -> Value {
    Value::from(if value { "YES" } else { "NO" })
}

/// How a file-format option reports its boolean: the option is declared `VARCHAR`
/// and echoes the value it is read with (`true`/`false`), not the `YES`/`NO` of the
/// object views.
fn option_bool(value: bool) -> Value {
    Value::from(if value { "true" } else { "false" })
}

fn timestamp(name: &str) -> Field {
    Field::new(
        name.to_lowercase(),
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        true,
    )
}

fn build_batch(schema: &SchemaRef, rows: Vec<Vec<Value>>) -> DfResult<RecordBatch> {
    // Every row builder in this file emits one value per field of `schema`, in
    // order. A short row would be padded with NULLs and a long one truncated, so
    // a builder that misses a field is reported here instead of surfacing as a
    // column that is quietly always empty.
    if let Some(width) = rows
        .iter()
        .map(Vec::len)
        .find(|width| *width != schema.fields().len())
    {
        return Err(datafusion::error::DataFusionError::Internal(format!(
            "information-schema row has {width} values for {} fields",
            schema.fields().len()
        )));
    }
    let mut arrays = Vec::with_capacity(schema.fields().len());
    for (index, field) in schema.fields().iter().enumerate() {
        let values = rows
            .iter()
            .map(|row| row.get(index).cloned().unwrap_or(Value::Null))
            .collect::<Vec<_>>();
        let array: ArrayRef = match field.data_type() {
            DataType::Utf8 => Arc::new(StringArray::from(
                values
                    .iter()
                    .map(|value| value.as_str().map(str::to_string))
                    .collect::<Vec<Option<String>>>(),
            )),
            DataType::Int64 => Arc::new(Int64Array::from(
                values
                    .iter()
                    .map(Value::as_i64)
                    .collect::<Vec<Option<i64>>>(),
            )),
            DataType::Boolean => Arc::new(BooleanArray::from(
                values
                    .iter()
                    .map(Value::as_bool)
                    .collect::<Vec<Option<bool>>>(),
            )),
            DataType::Timestamp(TimeUnit::Microsecond, timezone) => {
                let array = TimestampMicrosecondArray::from(
                    values
                        .iter()
                        .map(Value::as_i64)
                        .collect::<Vec<Option<i64>>>(),
                );
                let array = match timezone {
                    Some(timezone) => array.with_timezone(timezone.clone()),
                    None => array,
                };
                Arc::new(array)
            }
            other => {
                return Err(datafusion::error::DataFusionError::Internal(format!(
                    "unsupported information schema type {other}"
                )));
            }
        };
        arrays.push(array);
    }
    RecordBatch::try_new(Arc::clone(schema), arrays)
        .map_err(datafusion::error::DataFusionError::from)
}

/// One `INFORMATION_SCHEMA.TABLES` row for a view.
///
/// Built from the table row so the two cannot drift in column order, then the
/// cells that differ are replaced: the type, and the creation time. The reported
/// name is the stored one, which is why it is passed as the properties' display
/// name rather than left to the unquoted-identifier fold.
fn view_row(
    database: &DatabaseSnapshot,
    schema: &SchemaSnapshot,
    view: &crate::catalog::ViewDefinition,
) -> Vec<Value> {
    let properties = crate::catalog::TableProperties {
        display_name: Some(view.name.clone()),
        ..Default::default()
    };
    let mut row = table_row(database, schema, &view.name, &properties, None);
    // The column order is `InfoSchemaView::Tables`' own; `TABLE_TYPE` is the
    // fifth, `CREATED` and `LAST_ALTERED` follow the retention column.
    if let Some(cell) = row.get_mut(4) {
        *cell = Value::String("VIEW".to_string());
    }
    if let Some(millis) = view.created_on {
        let micros = Value::from(millis.saturating_mul(1000));
        for index in [17usize, 18] {
            if let Some(cell) = row.get_mut(index) {
                *cell = micros.clone();
            }
        }
    }
    row
}

fn table_row(
    database: &DatabaseSnapshot,
    schema: &SchemaSnapshot,
    table: &str,
    properties: &crate::catalog::TableProperties,
    stats: Option<DeltaStats>,
) -> Vec<Value> {
    let kind = properties.kind;
    let (row_count, bytes, created, last_altered) = match stats {
        Some(stats) => (
            stats.row_count.map_or(Value::Null, Value::from),
            stats.bytes.map_or(Value::Null, Value::from),
            stats.created_micros.map_or(Value::Null, Value::from),
            stats.last_altered_micros.map_or(Value::Null, Value::from),
        ),
        None => (Value::Null, Value::Null, Value::Null, Value::Null),
    };
    json!([
        database.display.clone(),
        schema.display.clone(),
        // The spelling the object records, which is what `SHOW TABLES` reports:
        // re-uppercasing the folded storage key would report `MIXEDCASE` for a
        // table created as `"MixedCase"` and disagree with `SHOW`.
        properties.display(table),
        Value::Null,
        kind.table_type(),
        kind.is_transient_flag(),
        properties.cluster_by_display(),
        row_count,
        bytes,
        properties.data_retention_time_in_days.unwrap_or(1),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        "YES",
        "NO",
        created,
        last_altered,
        Value::Null,
        Value::Null,
        Value::Null,
        false,
        properties.comment.clone().map_or(Value::Null, Value::from),
        kind.is_temporary_flag(),
        "N",
        "N",
        "N",
        "N",
    ])
    .as_array()
    .cloned()
    .unwrap_or_default()
}

/// One `INFORMATION_SCHEMA.FUNCTIONS` row, in the view's column order.
fn function_row(
    database: &str,
    schema: &str,
    definition: &crate::catalog::FunctionDefinition,
) -> Vec<Value> {
    let (length, precision, scale) = return_type_details(definition);
    let yes_no = |value: bool| Value::String(if value { "YES" } else { "NO" }.to_string());
    vec![
        Value::String(database.to_uppercase()),
        Value::String(schema.to_uppercase()),
        Value::String(definition.name.clone()),
        Value::String("EMULATOR_USER".to_string()),
        Value::String(definition.signature_display()),
        Value::String(definition.returns.display()),
        length
            .map(|value| Value::Number(value.into()))
            .unwrap_or(Value::Null),
        length
            .map(|value| Value::Number(value.into()))
            .unwrap_or(Value::Null),
        precision
            .map(|value| Value::Number(value.into()))
            .unwrap_or(Value::Null),
        precision
            .map(|_| Value::Number(10.into()))
            .unwrap_or(Value::Null),
        scale
            .map(|value| Value::Number(value.into()))
            .unwrap_or(Value::Null),
        Value::String("SQL".to_string()),
        Value::String(definition.body.clone()),
        Value::String("VOLATILE".to_string()),
        // `STRICT` is accepted and ignored, and the live view reports that as
        // IS_NULL_CALL = NO; the default is CALLED ON NULL INPUT = YES.
        yes_no(!definition.strict),
        yes_no(definition.secure),
        definition
            .created_on
            .map(|value| Value::Number(value.into()))
            .unwrap_or(Value::Null),
        // Snowflake bumps LAST_ALTERED on `ALTER FUNCTION`/`COMMENT ON`; an
        // untouched definition reports its creation time.
        definition
            .last_altered
            .or(definition.created_on)
            .map(|value| Value::Number(value.into()))
            .unwrap_or(Value::Null),
        definition
            .comment
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
        yes_no(false),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        yes_no(definition.memoizable),
        Value::Null,
        Value::Null,
        yes_no(false),
        yes_no(false),
        Value::Null,
    ]
}

/// One `INFORMATION_SCHEMA.PROCEDURES` row, in the view's column order.
fn procedure_row(
    database: &str,
    schema: &str,
    definition: &crate::catalog::ProcedureDefinition,
) -> Vec<Value> {
    let (length, precision, scale) = procedure_return_type_details(definition);
    vec![
        Value::String(database.to_uppercase()),
        Value::String(schema.to_uppercase()),
        Value::String(definition.name.clone()),
        Value::String("EMULATOR_USER".to_string()),
        Value::String("ROLE".to_string()),
        Value::String(definition.signature_display()),
        Value::String(definition.info_data_type()),
        length.map(|value| Value::Number(value.into())).unwrap_or(Value::Null),
        length.map(|value| Value::Number(value.into())).unwrap_or(Value::Null),
        precision
            .map(|value| Value::Number(value.into()))
            .unwrap_or(Value::Null),
        precision
            .map(|_| Value::Number(10.into()))
            .unwrap_or(Value::Null),
        scale.map(|value| Value::Number(value.into())).unwrap_or(Value::Null),
        Value::String("SQL".to_string()),
        Value::String(definition.body.clone()),
        definition
            .created_on
            .map(|value| Value::Number(value.into()))
            .unwrap_or(Value::Null),
        definition
            .last_altered
            .or(definition.created_on)
            .map(|value| Value::Number(value.into()))
            .unwrap_or(Value::Null),
        definition
            .comment
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
    ]
}

fn procedure_return_type_details(
    definition: &crate::catalog::ProcedureDefinition,
) -> (Option<i64>, Option<i64>, Option<i64>) {
    use crate::catalog::FunctionReturn;
    let FunctionReturn::Scalar { data_type } = &definition.returns else {
        return (None, None, None);
    };
    let expanded = if data_type == "VARCHAR(16777216)" {
        "VARCHAR(134217728)".to_string()
    } else {
        data_type.clone()
    };
    let Some(parsed) = crate::catalog::parse_type_text_public(&expanded) else {
        return (None, None, None);
    };
    match parsed {
        SnowflakeType::Text { length } => (
            length
                .map(|value| value as i64)
                .or(Some(crate::model::types::MAX_VARCHAR_LENGTH as i64)),
            None,
            None,
        ),
        SnowflakeType::Binary { length } => (
            length
                .map(|value| value as i64)
                .or(Some(crate::model::types::DEFAULT_BINARY_LENGTH as i64)),
            None,
            None,
        ),
        SnowflakeType::Number { precision, scale } => {
            (None, Some(precision as i64), Some(scale as i64))
        }
        SnowflakeType::Integer => (None, Some(38), Some(0)),
        _ => (None, None, None),
    }
}

/// `CHARACTER_MAXIMUM_LENGTH` / `NUMERIC_*` of a scalar return type.
fn return_type_details(
    definition: &crate::catalog::FunctionDefinition,
) -> (Option<i64>, Option<i64>, Option<i64>) {
    use crate::catalog::FunctionReturn;
    let FunctionReturn::Scalar { data_type } = &definition.returns else {
        return (None, None, None);
    };
    let Some(parsed) = crate::catalog::parse_type_text_public(data_type) else {
        return (None, None, None);
    };
    match parsed {
        SnowflakeType::Text { length } => (
            length
                .map(|value| value as i64)
                .or(Some(crate::model::types::DEFAULT_VARCHAR_LENGTH as i64)),
            None,
            None,
        ),
        SnowflakeType::Binary { length } => (
            length
                .map(|value| value as i64)
                .or(Some(crate::model::types::DEFAULT_BINARY_LENGTH as i64)),
            None,
            None,
        ),
        SnowflakeType::Number { precision, scale } => {
            (None, Some(precision as i64), Some(scale as i64))
        }
        SnowflakeType::Integer => (None, Some(38), Some(0)),
        _ => (None, None, None),
    }
}

/// One table's metadata for the constraint views.
struct ConstraintTableEntry {
    database_key: String,
    schema_key: String,
    database_display: String,
    schema_display: String,
    table_key: String,
    table_display: String,
    columns: Vec<DeclaredColumn>,
    properties: crate::catalog::TableProperties,
    created_micros: Option<i64>,
    last_altered_micros: Option<i64>,
}

/// The referenced side of a foreign key, resolved against the catalog
/// snapshot and the querying session's temporary tables.
struct SnapshotForeignKeyTarget {
    database_name: String,
    schema_name: String,
    constraint_name: Option<String>,
    /// The referenced columns (storage keys) after the primary-key fallback,
    /// paired positionally with the foreign key's own columns.
    referred_columns: Vec<String>,
    /// The columns of the primary or unique key the reference matched, when
    /// it matched one exactly and in declaration order; empty when it matched
    /// none.
    key_columns: Vec<String>,
}

impl SnapshotForeignKeyTarget {
    /// The 1-based position of the column the foreign key's `position`-th
    /// column references within the matched key — the SQL-standard
    /// `POSITION_IN_UNIQUE_CONSTRAINT` — or `None` when the reference matched
    /// no key.
    fn position_in_unique_constraint(&self, position: usize) -> Option<i64> {
        let referred = self.referred_columns.get(position)?;
        self.key_columns
            .iter()
            .position(|key| key == referred)
            .map(|index| index as i64 + 1)
    }
}

/// Resolve the table and key a foreign key references using the snapshot the
/// information-schema scan already holds and the session's temporary tables.
/// The rules mirror the `SHOW … KEYS` resolution: an unqualified name is in
/// the referencing table's schema, a temporary table shadows a permanent one
/// of the same name, and a missing target keeps its written name with no
/// constraint name. A key is named only when the reference covers the foreign
/// key's columns one for one and matches a primary or unique key exactly and
/// in declaration order.
async fn resolve_foreign_key_target(
    info: &InformationSchemaTable,
    snapshot: &CatalogSnapshot,
    referencing_database: &str,
    referencing_schema: &str,
    constraint: &crate::catalog::ConstraintDefinition,
) -> Option<SnapshotForeignKeyTarget> {
    let reference = constraint.foreign_key_reference()?;
    let keys = reference.table_keys();
    let display = reference.table_display();
    let (database_key, schema_key, written_table_display) = match keys.as_slice() {
        [table] => (
            referencing_database.to_string(),
            referencing_schema.to_string(),
            display
                .last()
                .cloned()
                .unwrap_or_else(|| crate::model::types::snowflake_name(table)),
        ),
        [schema, table] => (
            referencing_database.to_string(),
            schema.clone(),
            display
                .last()
                .cloned()
                .unwrap_or_else(|| crate::model::types::snowflake_name(table)),
        ),
        [database, schema, table] => (
            database.clone(),
            schema.clone(),
            display
                .last()
                .cloned()
                .unwrap_or_else(|| crate::model::types::snowflake_name(table)),
        ),
        _ => return None,
    };
    let database = snapshot
        .databases
        .iter()
        .find(|database| database.name.eq_ignore_ascii_case(&database_key));
    let schema = database.and_then(|database| {
        database
            .schemas
            .iter()
            .find(|schema| schema.name.eq_ignore_ascii_case(&schema_key))
    });
    let database_name = database
        .map(|database| database.display.clone())
        .unwrap_or_else(|| crate::model::types::snowflake_name(&database_key));
    let schema_name = schema
        .map(|schema| schema.display.clone())
        .unwrap_or_else(|| crate::model::types::snowflake_name(&schema_key));
    // A temporary table of the querying session shadows a permanent one of
    // the same name, as it does on the referencing side and in `SHOW … KEYS`.
    let temp_tables = info.session_temp_tables(&database_key, &schema_key).await;
    let temp = temp_tables
        .iter()
        .find(|table| table.properties.display(&table.name) == written_table_display)
        .or_else(|| {
            temp_tables.iter().find(|table| {
                table
                    .properties
                    .display(&table.name)
                    .eq_ignore_ascii_case(&written_table_display)
            })
        });
    let (columns, properties, table_key) = match temp {
        Some(table) => (
            table.columns.clone(),
            table.properties.clone(),
            table.name.clone(),
        ),
        None => {
            let Some(table) = schema.and_then(|schema| {
                schema
                    .tables
                    .iter()
                    .find(|table| table.properties.display(&table.name) == written_table_display)
                    .or_else(|| {
                        schema.tables.iter().find(|table| {
                            table
                                .properties
                                .display(&table.name)
                                .eq_ignore_ascii_case(&written_table_display)
                        })
                    })
            }) else {
                return Some(SnapshotForeignKeyTarget {
                    database_name,
                    schema_name,
                    constraint_name: None,
                    referred_columns: Vec::new(),
                    key_columns: Vec::new(),
                });
            };
            (
                table.columns.clone(),
                table.properties.clone(),
                table.name.clone(),
            )
        }
    };
    let constraints = properties.effective_constraints(&columns);
    let mut referred_keys = reference.column_keys();
    if referred_keys.is_empty()
        && let Some(primary) = constraints
            .iter()
            .find(|constraint| constraint.kind == crate::catalog::ConstraintKind::PrimaryKey)
    {
        referred_keys = primary.columns.clone();
    }
    let mut constraint_name = None;
    let mut key_columns = Vec::new();
    if !referred_keys.is_empty() && referred_keys.len() == constraint.columns.len() {
        for (index, candidate) in constraints.iter().enumerate() {
            if matches!(
                candidate.kind,
                crate::catalog::ConstraintKind::PrimaryKey | crate::catalog::ConstraintKind::Unique
            ) && candidate.columns == referred_keys
            {
                constraint_name = Some(candidate.resolved_name(&table_key, index));
                key_columns = candidate.columns.clone();
                break;
            }
        }
    }
    Some(SnapshotForeignKeyTarget {
        database_name,
        schema_name,
        constraint_name,
        referred_columns: referred_keys,
        key_columns,
    })
}

fn information_schema_table_row(database: &DatabaseSnapshot, view: InfoSchemaView) -> Vec<Value> {
    json!([
        database.display.clone(),
        "INFORMATION_SCHEMA",
        view.name(),
        Value::Null,
        "VIEW",
        "N",
        Value::Null,
        Value::Null,
        Value::Null,
        1,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        "NO",
        "NO",
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        false,
        Value::Null,
        "N",
        "N",
        "N",
        "N",
        "N",
    ])
    .as_array()
    .cloned()
    .unwrap_or_default()
}

fn column_row(
    database: &DatabaseSnapshot,
    schema: &SchemaSnapshot,
    table: &str,
    column: &DeclaredColumn,
    ordinal: usize,
) -> Vec<Value> {
    let (precision, scale) = column.snowflake_type.precision_scale();
    let length = match &column.snowflake_type {
        crate::model::types::SnowflakeType::Text { length } => {
            Some(length.unwrap_or(crate::model::types::DEFAULT_VARCHAR_LENGTH))
        }
        crate::model::types::SnowflakeType::Binary { length } => {
            Some(length.unwrap_or(crate::model::types::DEFAULT_BINARY_LENGTH))
        }
        _ => None,
    };
    let datetime_precision = column.snowflake_type.fractional_precision();
    // `info-schema/columns`: the `IDENTITY_*` fields describe an
    // `AUTOINCREMENT`/`IDENTITY` column and are NULL otherwise.
    // `IDENTITY_GENERATION` only ever holds `BY DEFAULT` ("Snowflake only supports
    // BY DEFAULT"), `IDENTITY_CYCLE` only `NO` ("only supports NO CYCLE"), and
    // `IDENTITY_MAXIMUM`/`IDENTITY_MINIMUM` are "Not applicable for Snowflake",
    // which is why the two fields between them stay NULL.
    let identity = column.identity.as_ref();
    // An `IDENTITY_*` field is NULL for a column without the clause: a constant
    // field and one the clause supplies are the two shapes it takes.
    let identity_const = |text: &str| {
        if identity.is_some() {
            Value::from(text)
        } else {
            Value::Null
        }
    };
    let identity_value = |value: Option<String>| value.map_or(Value::Null, Value::from);
    json!([
        database.display.clone(), // 1 TABLE_CATALOG
        schema.display.clone(),   // 2 TABLE_SCHEMA
        table.to_string(),        // 3 TABLE_NAME
        column.display_name(),    // 4 COLUMN_NAME
        ordinal as i64,           // 5 ORDINAL_POSITION
        // 6 COLUMN_DEFAULT: the declared `DEFAULT` expression. An auto-incremented
        // column is not defaulted, so its clause appears only in `IDENTITY_*`.
        column.default_sql.clone().map_or(Value::Null, Value::from),
        if column.nullable { "YES" } else { "NO" }, // 7 IS_NULLABLE
        column.snowflake_type.sql_type(),           // 8 DATA_TYPE
        length.map_or(Value::Null, Value::from),    // 9 CHARACTER_MAXIMUM_LENGTH
        length.map_or(Value::Null, Value::from),    // 10 CHARACTER_OCTET_LENGTH
        precision.map_or(Value::Null, Value::from), // 11 NUMERIC_PRECISION
        10,                                         // 12 NUMERIC_PRECISION_RADIX
        scale,                                      // 13 NUMERIC_SCALE
        datetime_precision.map_or(Value::Null, Value::from), // 14 DATETIME_PRECISION
        Value::Null,                                // 15 INTERVAL_TYPE
        Value::Null,                                // 16 INTERVAL_PRECISION
        Value::Null,                                // 17 CHARACTER_SET_CATALOG
        Value::Null,                                // 18 CHARACTER_SET_SCHEMA
        Value::Null,                                // 19 CHARACTER_SET_NAME
        Value::Null,                                // 20 COLLATION_CATALOG
        Value::Null,                                // 21 COLLATION_SCHEMA
        Value::Null,                                // 22 COLLATION_NAME
        Value::Null,                                // 23 DOMAIN_CATALOG
        Value::Null,                                // 24 DOMAIN_SCHEMA
        Value::Null,                                // 25 DOMAIN_NAME
        Value::Null,                                // 26 UDT_CATALOG
        Value::Null,                                // 27 UDT_SCHEMA
        Value::Null,                                // 28 UDT_NAME
        Value::Null,                                // 29 SCOPE_CATALOG
        Value::Null,                                // 30 SCOPE_SCHEMA
        Value::Null,                                // 31 SCOPE_NAME
        Value::Null,                                // 32 MAXIMUM_CARDINALITY
        Value::Null,                                // 33 DTD_IDENTIFIER
        "NO",                                       // 34 IS_SELF_REFERENCING
        if identity.is_some() { "YES" } else { "NO" }, // 35 IS_IDENTITY
        identity_const("BY DEFAULT"),               // 36 IDENTITY_GENERATION
        identity_value(identity.map(|i| i.start.to_string())), // 37 IDENTITY_START
        identity_value(identity.map(|i| i.step.to_string())), // 38 IDENTITY_INCREMENT
        Value::Null,                                // 39 IDENTITY_MAXIMUM
        Value::Null,                                // 40 IDENTITY_MINIMUM
        identity_const("NO"),                       // 41 IDENTITY_CYCLE
        // 42 IDENTITY_ORDERED: `YES` for `ORDER`, `NO` for `NOORDER`.
        identity_value(
            identity.map(|identity| { if identity.order { "YES" } else { "NO" }.to_string() })
        ),
        Value::Null, // 43 SCHEMA_EVOLUTION_RECORD
        column.comment.clone().map_or(Value::Null, Value::from), // 44 COMMENT
        Value::Null, // 45 DATA_TYPE_ALIAS
        Value::Null, // 46 EXPRESSION
        "COLUMN",    // 47 KIND
    ])
    .as_array()
    .cloned()
    .unwrap_or_default()
}

fn information_schema_column_row(
    database: &DatabaseSnapshot,
    view: InfoSchemaView,
    field: &Field,
    ordinal: usize,
) -> Result<Vec<Value>, EmulatorError> {
    let snowflake_type = snowflake_type_for_arrow(field.data_type())
        .ok_or_else(|| crate::model::types::unsupported_arrow_type(field.data_type()))?;
    let (precision, scale) = snowflake_type.precision_scale();
    let datetime_precision = snowflake_type.fractional_precision();
    // Same 47-field shape as [`column_row`], for the columns of
    // `INFORMATION_SCHEMA`'s own views: ordinary view columns (no default, no
    // identity), so the `IDENTITY_*` fields stay NULL.
    Ok(json!([
        database.display.clone(),                            // 1 TABLE_CATALOG
        "INFORMATION_SCHEMA",                                // 2 TABLE_SCHEMA
        view.name(),                                         // 3 TABLE_NAME
        field.name().to_uppercase(),                         // 4 COLUMN_NAME
        ordinal as i64,                                      // 5 ORDINAL_POSITION
        Value::Null,                                         // 6 COLUMN_DEFAULT
        "YES",                                               // 7 IS_NULLABLE
        snowflake_type.sql_type(),                           // 8 DATA_TYPE
        Value::Null,                                         // 9 CHARACTER_MAXIMUM_LENGTH
        Value::Null,                                         // 10 CHARACTER_OCTET_LENGTH
        precision.map_or(Value::Null, Value::from),          // 11 NUMERIC_PRECISION
        10,                                                  // 12 NUMERIC_PRECISION_RADIX
        scale,                                               // 13 NUMERIC_SCALE
        datetime_precision.map_or(Value::Null, Value::from), // 14 DATETIME_PRECISION
        Value::Null,                                         // 15 INTERVAL_TYPE
        Value::Null,                                         // 16 INTERVAL_PRECISION
        Value::Null,                                         // 17 CHARACTER_SET_CATALOG
        Value::Null,                                         // 18 CHARACTER_SET_SCHEMA
        Value::Null,                                         // 19 CHARACTER_SET_NAME
        Value::Null,                                         // 20 COLLATION_CATALOG
        Value::Null,                                         // 21 COLLATION_SCHEMA
        Value::Null,                                         // 22 COLLATION_NAME
        Value::Null,                                         // 23 DOMAIN_CATALOG
        Value::Null,                                         // 24 DOMAIN_SCHEMA
        Value::Null,                                         // 25 DOMAIN_NAME
        Value::Null,                                         // 26 UDT_CATALOG
        Value::Null,                                         // 27 UDT_SCHEMA
        Value::Null,                                         // 28 UDT_NAME
        Value::Null,                                         // 29 SCOPE_CATALOG
        Value::Null,                                         // 30 SCOPE_SCHEMA
        Value::Null,                                         // 31 SCOPE_NAME
        Value::Null,                                         // 32 MAXIMUM_CARDINALITY
        Value::Null,                                         // 33 DTD_IDENTIFIER
        "NO",                                                // 34 IS_SELF_REFERENCING
        "NO",                                                // 35 IS_IDENTITY
        Value::Null,                                         // 36 IDENTITY_GENERATION
        Value::Null,                                         // 37 IDENTITY_START
        Value::Null,                                         // 38 IDENTITY_INCREMENT
        Value::Null,                                         // 39 IDENTITY_MAXIMUM
        Value::Null,                                         // 40 IDENTITY_MINIMUM
        Value::Null,                                         // 41 IDENTITY_CYCLE
        Value::Null,                                         // 42 IDENTITY_ORDERED
        Value::Null,                                         // 43 SCHEMA_EVOLUTION_RECORD
        Value::Null,                                         // 44 COMMENT
        Value::Null,                                         // 45 DATA_TYPE_ALIAS
        Value::Null,                                         // 46 EXPRESSION
        "COLUMN",                                            // 47 KIND
    ])
    .as_array()
    .cloned()
    .unwrap_or_default())
}

impl fmt::Display for InfoSchemaView {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.name())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A row builder that emits the wrong number of values must fail the scan.
    /// Padding a short row with NULLs or dropping the tail of a long one hides a
    /// 48-value `COLUMNS` row from the test that should catch it.
    #[test]
    fn a_row_of_the_wrong_width_is_refused() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let error = build_batch(
            &schema,
            vec![vec![
                Value::from("a"),
                Value::from("b"),
                Value::from("extra"),
            ]],
        )
        .expect_err("a three-value row for two fields must be refused");
        assert!(
            error.to_string().contains("3 values for 2 fields"),
            "{error}"
        );
    }
}
