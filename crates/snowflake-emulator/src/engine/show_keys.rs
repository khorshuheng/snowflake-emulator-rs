//! `SHOW PRIMARY KEYS` (`sql-reference/sql/show-primary-keys`).
//!
//! `sqlparser` has no AST node for the statement, so the clause is read from
//! the statement text: the `IN` scope carries a table name, which a
//! `ShowVariable` placeholder cannot represent.
//!
//! The output is one row per key column in the documented eight-column shape.
//! A primary key is metadata on a table, as on standard Snowflake tables;
//! `key_sequence` is the column's one-based position in the key's declaration
//! order and `constraint_name` is the declared name, or the generated
//! `SYS_CONSTRAINT_…` name used by `ALTER TABLE … DROP CONSTRAINT`.

use datafusion::sql::sqlparser::ast::ObjectName;

use crate::catalog::{ConstraintKind, SnowflakeTable, TableProperties};
use crate::engine::ast_helpers;
use crate::engine::function_parse::Scanner;
use crate::engine::show_scope::{self, Scope};
use crate::engine::variables::strip_comments;
use crate::error::EmulatorError;
use crate::model::result::{QueryResult, StatementKind};
use crate::model::types::snowflake_name;

use super::session::Session;
use super::{Engine, nullable_string_result, show_timestamp};

/// The documented output columns, in Snowflake's order.
const SHOW_PRIMARY_KEYS_COLUMNS: [&str; 8] = [
    "created_on",
    "database_name",
    "schema_name",
    "table_name",
    "column_name",
    "key_sequence",
    "comment",
    "constraint_name",
];

/// The `IN` scope of `SHOW PRIMARY KEYS`.
#[derive(Debug, Clone)]
pub(crate) enum ShowPrimaryKeyScope {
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

/// `SHOW [TERSE] PRIMARY KEYS [ IN … ]` as parsed from the statement text.
#[derive(Debug, Clone)]
pub(crate) struct ParsedShowPrimaryKeys {
    pub(crate) scope: ShowPrimaryKeyScope,
}

/// Parse `SHOW [TERSE] PRIMARY KEYS [ IN … ]`.
///
/// `None` means the text is not this statement, so the ordinary parser handles
/// it. Once the `PRIMARY KEYS` head matched, an undocumented clause is an error
/// rather than a silent fallback to the full scope.
pub(crate) fn parse_show_primary_keys(
    sql: &str,
) -> Result<Option<ParsedShowPrimaryKeys>, EmulatorError> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    if !scanner.take_keyword("SHOW") {
        return Ok(None);
    }
    let _ = scanner.take_keyword("TERSE");
    for flag in ["EXTENDED", "FULL", "EXTERNAL"] {
        if scanner.take_keyword(flag) {
            if scanner.take_keywords(&["PRIMARY", "KEYS"]) {
                return Err(EmulatorError::Unsupported(format!(
                    "SHOW {flag} PRIMARY KEYS is not supported"
                )));
            }
            return Ok(None);
        }
    }
    if !scanner.at_keywords(&["PRIMARY", "KEYS"]) {
        return Ok(None);
    }
    scanner.expect_keywords(&["PRIMARY", "KEYS"])?;
    let mut scope = ShowPrimaryKeyScope::Default;
    if scanner.take_keyword("IN") {
        scope = parse_scope(&mut scanner)?;
    }
    let trailing = scanner
        .rest()
        .trim()
        .trim_end_matches(';')
        .trim()
        .to_string();
    if !trailing.is_empty() {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW PRIMARY KEYS clause '{trailing}' is not documented"
        )));
    }
    Ok(Some(ParsedShowPrimaryKeys { scope }))
}

fn parse_scope(scanner: &mut Scanner<'_>) -> Result<ShowPrimaryKeyScope, EmulatorError> {
    if scanner.take_keyword("ACCOUNT") {
        return Ok(ShowPrimaryKeyScope::Account);
    }
    if scanner.take_keyword("DATABASE") {
        return Ok(ShowPrimaryKeyScope::Database(take_optional_object_name(
            scanner,
        )?));
    }
    if scanner.take_keyword("SCHEMA") {
        return Ok(ShowPrimaryKeyScope::Schema(take_optional_object_name(
            scanner,
        )?));
    }
    if scanner.take_keyword("APPLICATION") {
        return Err(EmulatorError::Unsupported(
            "SHOW PRIMARY KEYS IN APPLICATION is not documented".to_string(),
        ));
    }
    if scanner.take_keyword("VIEW") {
        return Err(EmulatorError::Unsupported(
            "SHOW PRIMARY KEYS IN VIEW is not documented".to_string(),
        ));
    }
    if scanner.take_keyword("TABLE") {
        return match take_optional_object_name(scanner)? {
            Some(name) => Ok(ShowPrimaryKeyScope::Table(name)),
            None => Ok(ShowPrimaryKeyScope::Schema(None)),
        };
    }
    // A bare name after `IN` is a table name, as the page's examples show.
    Ok(ShowPrimaryKeyScope::Table(scanner.take_object_name()?))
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

/// One row of the result, kept structured until the ordering is decided.
struct ShowPrimaryKeyRow {
    created_on: Option<String>,
    database_name: String,
    schema_name: String,
    table_name: String,
    column_name: String,
    key_sequence: usize,
    comment: String,
    constraint_name: String,
}

impl Engine {
    /// `SHOW [TERSE] PRIMARY KEYS [ IN … ]`
    /// (`sql-reference/sql/show-primary-keys`).
    ///
    /// `TERSE` is accepted with no effect, as the page documents. The output
    /// has one row per key column; a table with no primary key contributes no
    /// rows, and a key's `comment` is empty because the emulator records no
    /// constraint comments.
    pub(crate) async fn show_primary_keys(
        &self,
        session: &Session,
        parsed: &ParsedShowPrimaryKeys,
    ) -> Result<QueryResult, EmulatorError> {
        let mut rows: Vec<ShowPrimaryKeyRow> = Vec::new();
        let scope = match &parsed.scope {
            ShowPrimaryKeyScope::Default => Some(Scope {
                databases: Some(vec![session.database.clone()]),
                schema: None,
            }),
            ShowPrimaryKeyScope::Account => Some(Scope {
                databases: None,
                schema: None,
            }),
            ShowPrimaryKeyScope::Database(name) => {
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
            ShowPrimaryKeyScope::Schema(name) => {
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
            ShowPrimaryKeyScope::Table(name) => {
                let (database, schema, table) = super::resolve_table_name(name, session)?;
                let provider = session.table_provider(&database, &schema, &table).await?;
                let Some(snowflake_table) =
                    (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
                else {
                    return Err(EmulatorError::ObjectNotFound(format!(
                        "{database}.{schema}.{table}"
                    )));
                };
                self.collect_primary_key_rows(
                    session,
                    &database,
                    &schema,
                    &table,
                    snowflake_table,
                    &mut rows,
                )
                .await;
                None
            }
        };
        if let Some(scope) = scope {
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
                    for table in names {
                        let Ok(provider) = session.table_provider(&database, &schema, &table).await
                        else {
                            continue;
                        };
                        let Some(snowflake_table) = (provider.as_ref() as &dyn std::any::Any)
                            .downcast_ref::<SnowflakeTable>()
                        else {
                            continue;
                        };
                        self.collect_primary_key_rows(
                            session,
                            &database,
                            &schema,
                            &table,
                            snowflake_table,
                            &mut rows,
                        )
                        .await;
                    }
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
                    Some(row.comment),
                    Some(row.constraint_name),
                ]
            })
            .collect();
        Ok(nullable_string_result(
            StatementKind::Show,
            &SHOW_PRIMARY_KEYS_COLUMNS,
            rows,
        ))
    }

    async fn collect_primary_key_rows(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        table_key: &str,
        table: &SnowflakeTable,
        rows: &mut Vec<ShowPrimaryKeyRow>,
    ) {
        let properties = table.properties();
        let columns = table.columns();
        let derived;
        let constraints = if properties.constraints.is_empty() {
            derived = TableProperties::derived_constraints(columns);
            derived.as_slice()
        } else {
            properties.constraints.as_slice()
        };
        let database_name = self.catalog.database_display(database).await;
        let schema_name = self.catalog.schema_display(database, schema).await;
        let table_name = properties.display(table_key);
        let created_on = self
            .catalog
            .stats_by_path(table.path())
            .await
            .and_then(|stats| stats.created_micros)
            .and_then(chrono::DateTime::from_timestamp_micros)
            .map(|time| show_timestamp(time, &session.timezone));
        for (index, constraint) in constraints.iter().enumerate() {
            if constraint.kind != ConstraintKind::PrimaryKey {
                continue;
            }
            let constraint_name = constraint.resolved_name(table_key, index);
            for (position, key) in constraint.columns.iter().enumerate() {
                let column_name = columns
                    .iter()
                    .find(|column| &column.name == key)
                    .map(|column| column.display_name())
                    .unwrap_or_else(|| snowflake_name(key));
                rows.push(ShowPrimaryKeyRow {
                    created_on: created_on.clone(),
                    database_name: database_name.clone(),
                    schema_name: schema_name.clone(),
                    table_name: table_name.clone(),
                    column_name,
                    key_sequence: position + 1,
                    comment: String::new(),
                    constraint_name: constraint_name.clone(),
                });
            }
        }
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
