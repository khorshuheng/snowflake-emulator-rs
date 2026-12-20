//! `SHOW PRIMARY|UNIQUE|IMPORTED KEYS` (live 10.44 answers these; the published
//! `sql-reference/sql/show-primary-keys` page shows an older eight-column shape
//! without `rely`, which live does not match).
//!
//! `sqlparser` has no AST node for the statement, so the clause is read from
//! the statement text: the `IN` scope carries a table name, which a
//! `ShowVariable` placeholder cannot represent.
//!
//! Every surface reads the constraints from the one schema sidecar
//! (`TableProperties::constraints` / `DerivedConstraints`):
//! `SHOW PRIMARY KEYS` and `SHOW UNIQUE KEYS` emit one row per key column in
//! live's nine-column shape; `SHOW IMPORTED KEYS` emits the seventeen-column
//! reference shape, with the referenced key's name resolved from the referenced
//! table's own sidecar. `SHOW FOREIGN KEYS` and `SHOW EXPORTED KEYS` are not
//! answered: live rejects the former as a syntax error.

use std::any::Any;

use datafusion::sql::sqlparser::ast::ObjectName;

use crate::catalog::{
    ConstraintDefinition, ConstraintKind, SnowflakeTable, TableProperties, column_display_name,
};
use crate::engine::ast_helpers;
use crate::engine::function_parse::Scanner;
use crate::engine::show_scope::{self, Scope};
use crate::engine::variables::strip_comments;
use crate::error::EmulatorError;
use crate::model::result::{QueryResult, StatementKind};
use crate::model::types::snowflake_name;

use super::session::Session;
use super::{Engine, nullable_string_result, show_timestamp};

/// The output columns of `SHOW PRIMARY KEYS` and `SHOW UNIQUE KEYS` as live
/// 10.44 answers them, in order. The published `show-primary-keys` page lists
/// eight columns without `rely` and with `comment` before `constraint_name`;
/// live puts `constraint_name` first and adds `rely`.
const SHOW_KEY_COLUMNS: [&str; 9] = [
    "created_on",
    "database_name",
    "schema_name",
    "table_name",
    "column_name",
    "key_sequence",
    "constraint_name",
    "rely",
    "comment",
];

/// The output columns of `SHOW IMPORTED KEYS` as live answers them.
const SHOW_FOREIGN_KEY_COLUMNS: [&str; 17] = [
    "created_on",
    "pk_database_name",
    "pk_schema_name",
    "pk_table_name",
    "pk_column_name",
    "fk_database_name",
    "fk_schema_name",
    "fk_table_name",
    "fk_column_name",
    "key_sequence",
    "update_rule",
    "delete_rule",
    "fk_name",
    "pk_name",
    "deferrability",
    "rely",
    "comment",
];

/// Which `SHOW … KEYS` statement this is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShowKeysKind {
    Primary,
    Unique,
    Imported,
}

impl ShowKeysKind {
    fn label(self) -> &'static str {
        match self {
            Self::Primary => "PRIMARY KEYS",
            Self::Unique => "UNIQUE KEYS",
            Self::Imported => "IMPORTED KEYS",
        }
    }

    fn is_foreign(self) -> bool {
        matches!(self, Self::Imported)
    }
}

/// The `IN` scope of a `SHOW … KEYS` statement.
#[derive(Debug, Clone)]
pub(crate) enum ShowKeysScope {
    /// No `IN`: the current database when there is one, else the account.
    Default,
    Account,
    /// `IN DATABASE [<database>]`.
    Database(Option<ObjectName>),
    /// `IN SCHEMA [<schema>]`, or `IN TABLE` with no table name.
    Schema(Option<ObjectName>),
    /// `IN [TABLE] <table>`; a bare `IN <name>` also names a table here.
    Table(ObjectName),
}

/// `SHOW [TERSE] <kind> [ IN … ]` as parsed from the statement text.
#[derive(Debug, Clone)]
pub(crate) struct ParsedShowKeys {
    pub(crate) kind: ShowKeysKind,
    pub(crate) scope: ShowKeysScope,
}

/// Parse one of the three `SHOW … KEYS` forms live answers.
///
/// `None` means the text is not one of them, so the ordinary parser handles
/// it — `SHOW FOREIGN KEYS` falls through here and fails as a syntax error,
/// the way live answers it. Once a key head matched, an undocumented clause
/// is an error rather than a silent fallback to the full scope.
pub(crate) fn parse_show_keys(sql: &str) -> Result<Option<ParsedShowKeys>, EmulatorError> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    if !scanner.take_keyword("SHOW") {
        return Ok(None);
    }
    let _ = scanner.take_keyword("TERSE");
    let mut flag = None;
    for name in ["EXTENDED", "FULL", "EXTERNAL"] {
        if scanner.take_keyword(name) {
            // Only the first flag is read, so the refusal names the flag as
            // written rather than a later one.
            flag = Some(name);
            break;
        }
    }
    let kind = [
        (ShowKeysKind::Primary, ["PRIMARY", "KEYS"]),
        (ShowKeysKind::Unique, ["UNIQUE", "KEYS"]),
        (ShowKeysKind::Imported, ["IMPORTED", "KEYS"]),
    ]
    .into_iter()
    .find(|(_, words)| scanner.at_keywords(words))
    .map(|(kind, _)| kind);
    let Some(kind) = kind else {
        return Ok(None);
    };
    if let Some(flag) = flag {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW {flag} {} is not supported",
            kind.label()
        )));
    }
    let words = match kind {
        ShowKeysKind::Primary => ["PRIMARY", "KEYS"],
        ShowKeysKind::Unique => ["UNIQUE", "KEYS"],
        ShowKeysKind::Imported => ["IMPORTED", "KEYS"],
    };
    scanner.expect_keywords(&words)?;
    let mut scope = ShowKeysScope::Default;
    if scanner.take_keyword("IN") {
        scope = parse_scope(&mut scanner, kind)?;
    }
    let trailing = scanner
        .rest()
        .trim()
        .trim_end_matches(';')
        .trim()
        .to_string();
    if !trailing.is_empty() {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW {} clause '{trailing}' is not documented",
            kind.label()
        )));
    }
    Ok(Some(ParsedShowKeys { kind, scope }))
}

fn parse_scope(
    scanner: &mut Scanner<'_>,
    kind: ShowKeysKind,
) -> Result<ShowKeysScope, EmulatorError> {
    if scanner.take_keyword("ACCOUNT") {
        return Ok(ShowKeysScope::Account);
    }
    if scanner.take_keyword("DATABASE") {
        return Ok(ShowKeysScope::Database(take_optional_object_name(scanner)?));
    }
    if scanner.take_keyword("SCHEMA") {
        return Ok(ShowKeysScope::Schema(take_optional_object_name(scanner)?));
    }
    if scanner.take_keyword("APPLICATION") {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW {} IN APPLICATION is not documented",
            kind.label()
        )));
    }
    if scanner.take_keyword("VIEW") {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW {} IN VIEW is not documented",
            kind.label()
        )));
    }
    if scanner.take_keyword("TABLE") {
        return match take_optional_object_name(scanner)? {
            Some(name) => Ok(ShowKeysScope::Table(name)),
            None => Ok(ShowKeysScope::Schema(None)),
        };
    }
    // A bare name after `IN` is a table name, as the page's examples show.
    Ok(ShowKeysScope::Table(scanner.take_object_name()?))
}

/// The optional object name after `DATABASE`/`SCHEMA`/`TABLE`, preserving
/// quote style so a quoted spelling reaches [`super::resolve_table_name`].
fn take_optional_object_name(
    scanner: &mut Scanner<'_>,
) -> Result<Option<ObjectName>, EmulatorError> {
    let rest = scanner.rest().trim_start();
    if rest.is_empty() || rest.starts_with(';') {
        return Ok(None);
    }
    Ok(Some(scanner.take_object_name()?))
}

/// One table in scope, with its resolved provider.
struct ScopedKeyTable {
    database: String,
    schema: String,
    table_key: String,
    provider: std::sync::Arc<dyn datafusion::datasource::TableProvider>,
}

/// One row of `SHOW PRIMARY KEYS` / `SHOW UNIQUE KEYS`, kept structured until
/// the ordering is decided.
struct ShowKeyColumnRow {
    created_on: Option<String>,
    database_name: String,
    schema_name: String,
    table_name: String,
    column_name: String,
    key_sequence: usize,
    constraint_name: String,
    rely: String,
}

/// The resolved referenced side of a foreign key.
struct ForeignKeyTargetInfo {
    database_name: Option<String>,
    schema_name: Option<String>,
    table_name: Option<String>,
    column_names: Vec<Option<String>>,
    constraint_name: Option<String>,
}

/// One row of `SHOW IMPORTED KEYS`.
struct ShowForeignKeyRow {
    created_on: Option<String>,
    pk_database_name: Option<String>,
    pk_schema_name: Option<String>,
    pk_table_name: Option<String>,
    pk_column_name: Option<String>,
    fk_database_name: String,
    fk_schema_name: String,
    fk_table_name: String,
    fk_column_name: String,
    key_sequence: usize,
    update_rule: String,
    delete_rule: String,
    fk_name: String,
    pk_name: Option<String>,
    deferrability: String,
    rely: String,
}

impl Engine {
    /// `SHOW [TERSE] PRIMARY|UNIQUE|IMPORTED KEYS [ IN … ]`.
    pub(crate) async fn show_keys(
        &self,
        session: &Session,
        parsed: &ParsedShowKeys,
    ) -> Result<QueryResult, EmulatorError> {
        let tables = self.scoped_key_tables(session, &parsed.scope).await?;
        if parsed.kind.is_foreign() {
            self.show_foreign_keys(session, &tables).await
        } else {
            let kind = match parsed.kind {
                ShowKeysKind::Primary => ConstraintKind::PrimaryKey,
                ShowKeysKind::Unique => ConstraintKind::Unique,
                _ => unreachable!("foreign kinds are dispatched above"),
            };
            self.show_key_columns(session, &tables, kind).await
        }
    }

    /// The tables a `SHOW … KEYS` scope covers. A table scope must resolve to a
    /// table (not a view); a namespace scope silently skips views, as an
    /// unqualified listing has no key rows for them.
    async fn scoped_key_tables(
        &self,
        session: &Session,
        scope: &ShowKeysScope,
    ) -> Result<Vec<ScopedKeyTable>, EmulatorError> {
        if let ShowKeysScope::Table(name) = scope {
            let (database, schema, table) = super::resolve_table_name(name, session)?;
            let provider = session.table_provider(&database, &schema, &table).await?;
            if (provider.as_ref() as &dyn Any)
                .downcast_ref::<SnowflakeTable>()
                .is_none()
            {
                return Err(EmulatorError::ObjectNotFound(format!(
                    "{database}.{schema}.{table}"
                )));
            }
            return Ok(vec![ScopedKeyTable {
                database,
                schema,
                table_key: table,
                provider,
            }]);
        }
        let scope = match scope {
            ShowKeysScope::Default => Some(Scope {
                databases: Some(vec![session.database.clone()]),
                schema: None,
            }),
            ShowKeysScope::Account => Some(Scope {
                databases: None,
                schema: None,
            }),
            ShowKeysScope::Database(name) => {
                let database = match name {
                    Some(name) => single_part(name)?,
                    None => session.database.clone(),
                };
                self.require_show_database(&database).await?;
                Some(Scope {
                    databases: Some(vec![database]),
                    schema: None,
                })
            }
            ShowKeysScope::Schema(name) => {
                let (database, schema) = match name {
                    Some(name) => super::resolve_schema_name(name, session)?,
                    None => (session.database.clone(), session.schema.clone()),
                };
                self.require_show_database(&database).await?;
                self.require_show_schema(&database, &schema).await?;
                Some(Scope {
                    databases: Some(vec![database]),
                    schema: Some(schema),
                })
            }
            ShowKeysScope::Table(_) => unreachable!("table scopes return above"),
        };
        let Some(scope) = scope else {
            return Ok(Vec::new());
        };
        let mut entries = Vec::new();
        for database in self.scoped_databases(&scope).await {
            for schema in self.scoped_schemas(&scope, &database).await {
                let mut names = self.catalog.table_names(&database, &schema).await;
                // A temporary table belongs to its session's namespace and
                // shadows a permanent one of the same key.
                let in_session = database.eq_ignore_ascii_case(&session.database)
                    && schema.eq_ignore_ascii_case(&session.schema);
                if in_session {
                    for name in session.temp().table_names(&database, &schema) {
                        if !names
                            .iter()
                            .any(|existing| existing.eq_ignore_ascii_case(&name))
                        {
                            names.push(name);
                        }
                    }
                }
                names.sort();
                for table_key in names {
                    let Ok(provider) = session.table_provider(&database, &schema, &table_key).await
                    else {
                        continue;
                    };
                    if (provider.as_ref() as &dyn Any)
                        .downcast_ref::<SnowflakeTable>()
                        .is_none()
                    {
                        continue;
                    }
                    entries.push(ScopedKeyTable {
                        database: database.clone(),
                        schema: schema.clone(),
                        table_key,
                        provider,
                    });
                }
            }
        }
        Ok(entries)
    }

    async fn show_key_columns(
        &self,
        session: &Session,
        tables: &[ScopedKeyTable],
        kind: ConstraintKind,
    ) -> Result<QueryResult, EmulatorError> {
        let mut rows: Vec<ShowKeyColumnRow> = Vec::new();
        for entry in tables {
            let Some(table) =
                (entry.provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            let properties = table.properties();
            let columns = table.columns();
            let constraints = properties.effective_constraints(columns);
            let database_name = self.catalog.database_display(&entry.database).await;
            let schema_name = self
                .catalog
                .schema_display(&entry.database, &entry.schema)
                .await;
            let table_name = properties.display(&entry.table_key);
            let created_on = self
                .catalog
                .stats_by_path(table.path())
                .await
                .and_then(|stats| stats.created_micros)
                .and_then(chrono::DateTime::from_timestamp_micros)
                .map(|time| show_timestamp(time, &session.timezone));
            for (index, constraint) in constraints.iter().enumerate() {
                if constraint.kind != kind {
                    continue;
                }
                let constraint_name = constraint.resolved_name(&entry.table_key, index);
                for (position, key) in constraint.columns.iter().enumerate() {
                    rows.push(ShowKeyColumnRow {
                        created_on: created_on.clone(),
                        database_name: database_name.clone(),
                        schema_name: schema_name.clone(),
                        table_name: table_name.clone(),
                        column_name: column_display_name(columns, key),
                        key_sequence: position + 1,
                        constraint_name: constraint_name.clone(),
                        // Live reports rely as the strings 'false'/'true' and
                        // the comment as NULL; the emulator records no
                        // constraint comments.
                        rely: if constraint.rely { "true" } else { "false" }.to_string(),
                    });
                }
            }
        }
        rows.sort_by(|left, right| {
            (
                &left.database_name,
                &left.schema_name,
                &left.table_name,
                &left.constraint_name,
                left.key_sequence,
            )
                .cmp(&(
                    &right.database_name,
                    &right.schema_name,
                    &right.table_name,
                    &right.constraint_name,
                    right.key_sequence,
                ))
        });
        rows.truncate(show_scope::ROW_LIMIT);

        let rows: Vec<Vec<Option<String>>> = rows
            .into_iter()
            .map(|row| {
                vec![
                    row.created_on,
                    Some(row.database_name),
                    Some(row.schema_name),
                    Some(row.table_name),
                    Some(row.column_name),
                    Some(row.key_sequence.to_string()),
                    Some(row.constraint_name),
                    Some(row.rely),
                    None,
                ]
            })
            .collect();
        Ok(nullable_string_result(
            StatementKind::Show,
            &SHOW_KEY_COLUMNS,
            rows,
        ))
    }

    async fn show_foreign_keys(
        &self,
        session: &Session,
        tables: &[ScopedKeyTable],
    ) -> Result<QueryResult, EmulatorError> {
        let mut rows: Vec<ShowForeignKeyRow> = Vec::new();
        for entry in tables {
            let Some(table) =
                (entry.provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            let properties = table.properties();
            let columns = table.columns();
            let constraints = properties.effective_constraints(columns);
            let fk_database_name = self.catalog.database_display(&entry.database).await;
            let fk_schema_name = self
                .catalog
                .schema_display(&entry.database, &entry.schema)
                .await;
            let fk_table_name = properties.display(&entry.table_key);
            let created_on = self
                .catalog
                .stats_by_path(table.path())
                .await
                .and_then(|stats| stats.created_micros)
                .and_then(chrono::DateTime::from_timestamp_micros)
                .map(|time| show_timestamp(time, &session.timezone));
            for (index, constraint) in constraints.iter().enumerate() {
                if constraint.kind != ConstraintKind::ForeignKey {
                    continue;
                }
                let fk_name = constraint.resolved_name(&entry.table_key, index);
                let target = self
                    .foreign_key_target_info(session, &entry.database, &entry.schema, constraint)
                    .await;
                for (position, key) in constraint.columns.iter().enumerate() {
                    rows.push(ShowForeignKeyRow {
                        created_on: created_on.clone(),
                        pk_database_name: target.as_ref().and_then(|t| t.database_name.clone()),
                        pk_schema_name: target.as_ref().and_then(|t| t.schema_name.clone()),
                        pk_table_name: target.as_ref().and_then(|t| t.table_name.clone()),
                        pk_column_name: target
                            .as_ref()
                            .and_then(|t| t.column_names.get(position).cloned().flatten()),
                        fk_database_name: fk_database_name.clone(),
                        fk_schema_name: fk_schema_name.clone(),
                        fk_table_name: fk_table_name.clone(),
                        fk_column_name: column_display_name(columns, key),
                        key_sequence: position + 1,
                        update_rule: constraint
                            .update_rule
                            .clone()
                            .unwrap_or_else(|| "NO ACTION".to_string()),
                        delete_rule: constraint
                            .delete_rule
                            .clone()
                            .unwrap_or_else(|| "NO ACTION".to_string()),
                        fk_name: fk_name.clone(),
                        pk_name: target.as_ref().and_then(|t| t.constraint_name.clone()),
                        deferrability: "NOT DEFERRABLE".to_string(),
                        rely: if constraint.rely { "true" } else { "false" }.to_string(),
                    });
                }
            }
        }
        rows.sort_by(|left, right| {
            (
                &left.fk_database_name,
                &left.fk_schema_name,
                &left.fk_table_name,
                &left.fk_name,
                left.key_sequence,
            )
                .cmp(&(
                    &right.fk_database_name,
                    &right.fk_schema_name,
                    &right.fk_table_name,
                    &right.fk_name,
                    right.key_sequence,
                ))
        });
        rows.truncate(show_scope::ROW_LIMIT);

        let rows: Vec<Vec<Option<String>>> = rows
            .into_iter()
            .map(|row| {
                vec![
                    row.created_on,
                    row.pk_database_name,
                    row.pk_schema_name,
                    row.pk_table_name,
                    row.pk_column_name,
                    Some(row.fk_database_name),
                    Some(row.fk_schema_name),
                    Some(row.fk_table_name),
                    Some(row.fk_column_name),
                    Some(row.key_sequence.to_string()),
                    Some(row.update_rule),
                    Some(row.delete_rule),
                    Some(row.fk_name),
                    row.pk_name,
                    Some(row.deferrability),
                    Some(row.rely),
                    None,
                ]
            })
            .collect();
        Ok(nullable_string_result(
            StatementKind::Show,
            &SHOW_FOREIGN_KEY_COLUMNS,
            rows,
        ))
    }

    /// Resolve the referenced table and key of one foreign key, for the
    /// `SHOW IMPORTED/FOREIGN KEYS` projection.
    ///
    /// An unqualified reference is resolved against the referencing table's own
    /// database and schema — the sidecar records the table's namespace, not the
    /// session that issued the `CREATE`, so this is the one context a reader
    /// can reconstruct. A target that no longer exists keeps the written names
    /// and reports no constraint name rather than failing the listing.
    async fn foreign_key_target_info(
        &self,
        session: &Session,
        referencing_database: &str,
        referencing_schema: &str,
        constraint: &ConstraintDefinition,
    ) -> Option<ForeignKeyTargetInfo> {
        let reference = constraint.foreign_key_reference()?;
        let keys = reference.table_keys();
        let display = reference.table_display();
        let (database, schema, table_key) = match keys.as_slice() {
            [table] => (
                referencing_database.to_string(),
                referencing_schema.to_string(),
                table.clone(),
            ),
            [schema, table] => (
                referencing_database.to_string(),
                schema.clone(),
                table.clone(),
            ),
            [database, schema, table] => (database.clone(), schema.clone(), table.clone()),
            _ => return None,
        };
        let written_table_display = display
            .last()
            .cloned()
            .unwrap_or_else(|| snowflake_name(&table_key));
        let database_name = self.catalog.database_display(&database).await;
        let schema_name = self.catalog.schema_display(&database, &schema).await;
        let resolved_key =
            self.catalog
                .resolve_storage_key(&database, &schema, &written_table_display);
        let provider = session
            .table_provider(&database, &schema, &resolved_key)
            .await
            .ok();
        let Some(table) = provider
            .as_ref()
            .and_then(|provider| (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>())
        else {
            let columns = reference
                .columns
                .iter()
                .map(|ident| Some(crate::model::ident::display_ident(ident)))
                .collect();
            return Some(ForeignKeyTargetInfo {
                database_name: Some(database_name),
                schema_name: Some(schema_name),
                table_name: Some(written_table_display),
                column_names: columns,
                constraint_name: None,
            });
        };
        let columns = table.columns();
        let properties: &TableProperties = table.properties();
        let constraints = properties.effective_constraints(columns);
        let mut referred_keys = reference.column_keys();
        if referred_keys.is_empty()
            && let Some(primary) = constraints
                .iter()
                .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
        {
            referred_keys = primary.columns.clone();
        }
        let mut constraint_name = None;
        // A key is named only when the reference covers the foreign key's
        // columns one for one; a mismatched count leaves the reference
        // unnamed rather than half-resolved.
        if !referred_keys.is_empty() && referred_keys.len() == constraint.columns.len() {
            for (index, candidate) in constraints.iter().enumerate() {
                if matches!(
                    candidate.kind,
                    ConstraintKind::PrimaryKey | ConstraintKind::Unique
                ) && candidate.columns == referred_keys
                {
                    constraint_name = Some(candidate.resolved_name(&resolved_key, index));
                    break;
                }
            }
        }
        let column_names = referred_keys
            .iter()
            .map(|key| Some(column_display_name(columns, key)))
            .collect();
        Some(ForeignKeyTargetInfo {
            database_name: Some(database_name),
            schema_name: Some(schema_name),
            table_name: Some(properties.display(&resolved_key)),
            column_names,
            constraint_name,
        })
    }
}

/// One-part name lookup, folding to the storage key as other `SHOW` scopes do.
fn single_part(name: &ObjectName) -> Result<String, EmulatorError> {
    let parts = ast_helpers::object_name_parts(name);
    match parts.as_slice() {
        [only] => Ok(only.clone()),
        _ => Err(EmulatorError::InvalidIdentifier(name.to_string())),
    }
}
