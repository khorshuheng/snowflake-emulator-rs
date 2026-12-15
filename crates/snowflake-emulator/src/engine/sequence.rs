//! Sequence objects: `CREATE`/`DROP`/`SHOW SEQUENCES`, `<seq>.NEXTVAL`, and the
//! session rewrite that gives `NEXTVAL` its per-row value.
//!
//! `sqlparser` has a partial `CREATE SEQUENCE` grammar, but it lacks Snowflake's
//! `OR REPLACE`, `ORDER`/`NOORDER` and `COMMENT = …` clauses and does not model
//! `SHOW SEQUENCES` at all, so the statements are read from text the way
//! `CREATE FILE FORMAT` is (`sql-reference/sql/create-sequence`,
//! `sql-reference/sql/show-sequences`).
//!
//! `seq.NEXTVAL` is not a column and has no DataFusion plan of its own. A
//! statement's expressions are rewritten before planning: every `<seq>.NEXTVAL`
//! whose qualifier names a catalog sequence becomes a call to the volatile
//! `__sfemu_nextval(db, schema, name)` UDF. The UDF reserves one value per row of
//! the batch it is evaluated against and persists the next value, so two
//! sessions share one counter and a restart continues from where the last
//! statement stopped (`user-guide/querying-sequences`).

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{ArrayRef, Decimal128Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::sql::sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName, Query, Select,
    SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement, TableFactor, TableWithJoins,
    VisitMut, VisitorMut, WildcardAdditionalOptions,
};

use crate::catalog::{CatalogStore, SequenceDefinition, validate_path_identifier};
use crate::engine::function_parse::Scanner;
use crate::engine::show_scope::{self, Scope};
use crate::engine::variables::strip_comments;
use crate::error::EmulatorError;
use crate::model::ident;
use crate::model::result::{QueryResult, StatementKind};

use super::ast_helpers::function_expr;
use super::session::Session;
use super::{Engine, nullable_string_result};

/// The columns `SHOW SEQUENCES` answers with, in Snowflake's order. The page
/// documents the statement's syntax but prints no column table; these are the
/// columns a live account reports.
const SHOW_SEQUENCES_COLUMNS: [&str; 10] = [
    "name",
    "database_name",
    "schema_name",
    "next_value",
    "interval",
    "created_on",
    "owner",
    "comment",
    "owner_role_type",
    "ordered",
];

/// The UDF name the AST rewrite installs.
const NEXTVAL_UDF: &str = "__sfemu_nextval";

/// Distinguishes one rewritten statement from the next, so every `NEXTVAL`
/// call in one statement shares a cache slot.
static STATEMENT_TOKEN: AtomicU64 = AtomicU64::new(1);

/// Which sequence statement a request text is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SequenceCommand {
    Create,
    Drop,
    Show,
    /// Recognised so the request answers a named error instead of a parser
    /// message.
    Describe,
    Alter,
}

/// A sequence statement carried through the per-piece execution loop.
#[derive(Debug, Clone)]
pub(crate) struct SequencePiece {
    pub(crate) command: SequenceCommand,
    pub(crate) sql: String,
}

/// The `StatementKind` a sequence command reports on the wire.
pub(crate) fn statement_kind(command: SequenceCommand) -> StatementKind {
    match command {
        SequenceCommand::Create => StatementKind::CreateSequence,
        SequenceCommand::Drop => StatementKind::DropSequence,
        SequenceCommand::Show => StatementKind::Show,
        SequenceCommand::Describe => StatementKind::Describe,
        SequenceCommand::Alter => StatementKind::Unknown,
    }
}

/// Recognise the sequence statement family from the statement text.
///
/// `sqlparser` parses a plain `CREATE SEQUENCE` into `Statement::CreateSequence`
/// and has no `SHOW SEQUENCES` node, so the whole family is handled before
/// parsing. A statement whose head is not one of these words returns `None`.
pub(crate) fn classify(sql: &str) -> Option<SequenceCommand> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    if scanner.take_keyword("CREATE") {
        let _ = scanner.take_keywords(&["OR", "REPLACE"]);
        let _ = scanner.take_keywords(&["OR", "ALTER"]);
        let _ = scanner.take_keyword("TEMP");
        let _ = scanner.take_keyword("TEMPORARY");
        return scanner
            .at_keywords(&["SEQUENCE"])
            .then_some(SequenceCommand::Create);
    }
    if scanner.take_keyword("DROP") {
        return scanner
            .at_keywords(&["SEQUENCE"])
            .then_some(SequenceCommand::Drop);
    }
    if scanner.take_keyword("ALTER") {
        return scanner
            .at_keywords(&["SEQUENCE"])
            .then_some(SequenceCommand::Alter);
    }
    if scanner.take_keyword("DESCRIBE") || scanner.take_keyword("DESC") {
        return scanner
            .at_keywords(&["SEQUENCE"])
            .then_some(SequenceCommand::Describe);
    }
    if scanner.take_keyword("SHOW") {
        while ["TERSE", "EXTENDED", "FULL", "EXTERNAL", "SESSION", "GLOBAL"]
            .iter()
            .any(|keyword| scanner.take_keyword(keyword))
        {}
        return scanner
            .at_keywords(&["SEQUENCES"])
            .then_some(SequenceCommand::Show);
    }
    None
}

#[derive(Debug, Clone)]
struct ParsedCreateSequence {
    or_replace: bool,
    if_not_exists: bool,
    name: ObjectName,
    start: i64,
    increment: i64,
    ordered: bool,
    comment: Option<String>,
}

#[derive(Debug, Clone)]
struct ParsedDropSequence {
    if_exists: bool,
    names: Vec<ObjectName>,
}

#[derive(Debug, Clone)]
struct ParsedAlterSequence {
    if_exists: bool,
    name: ObjectName,
    increment: Option<i64>,
    ordered: Option<bool>,
    /// `None` leaves the comment alone, `Some(None)` unsets it, `Some(Some(c))`
    /// sets it.
    comment: Option<Option<String>>,
}

#[derive(Debug, Clone)]
enum ShowSequenceScope {
    /// No `IN`: the session schema, as `SHOW STAGES` and the Python sibling do.
    Default,
    Account,
    Database(Option<String>),
    /// The parts as written: one is a schema of the session database, two are
    /// `database.schema`.
    Schema(Vec<String>),
}

#[derive(Debug, Clone)]
struct ParsedShowSequences {
    like: Option<String>,
    starts_with: Option<String>,
    limit: Option<usize>,
    from: Option<String>,
    scope: ShowSequenceScope,
}

impl Engine {
    pub(crate) async fn execute_sequence_command(
        &self,
        session: &mut Session,
        command: SequenceCommand,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        match command {
            SequenceCommand::Create => self.create_sequence(session, sql).await,
            SequenceCommand::Drop => self.drop_sequence(session, sql).await,
            SequenceCommand::Show => self.show_sequences(session, sql).await,
            SequenceCommand::Describe => self.describe_sequence(session, sql).await,
            SequenceCommand::Alter => self.alter_sequence(session, sql).await,
        }
    }

    async fn create_sequence(
        &self,
        session: &mut Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = parse_create_sequence(sql)?;
        let (database, schema, name) = split_sequence_name(&parsed.name, session)?;
        self.require_namespace(&database, &schema).await?;
        let existing = self.catalog.sequence_definition(&database, &schema, &name);
        let no_op = parsed.if_not_exists && existing.is_some();
        // DDL commits an open transaction, except a `CREATE … IF NOT EXISTS`
        // that found the object already present.
        if !no_op && session.in_transaction() {
            session.commit_transaction().await?;
        }
        if !parsed.or_replace
            && let Some(existing) = existing
        {
            if parsed.if_not_exists {
                return Ok(status_result(
                    StatementKind::CreateSequence,
                    &format!("{} already exists, statement succeeded.", existing.name),
                ));
            }
            return Err(EmulatorError::ObjectExists(ident::resolved_object_name(
                &parsed.name,
            )));
        }
        let now = chrono::Utc::now().timestamp_millis();
        let definition = SequenceDefinition {
            name: name.clone(),
            start: parsed.start,
            increment: parsed.increment,
            ordered: parsed.ordered,
            comment: parsed.comment,
            owner: Some(session.role.clone()),
            created_on: Some(now),
            last_altered: Some(now),
            next_value: Some(parsed.start),
            cache: crate::catalog::SequenceCache::default(),
        };
        let stored = self
            .catalog
            .define_sequence(
                &database,
                &schema,
                definition,
                parsed.or_replace,
                parsed.if_not_exists,
            )
            .await
            .map_err(|error| match error {
                EmulatorError::ObjectExists(_) => {
                    EmulatorError::ObjectExists(ident::resolved_object_name(&parsed.name))
                }
                other => other,
            })?;
        Ok(status_result(
            StatementKind::CreateSequence,
            &format!("Sequence {} successfully created.", stored.name),
        ))
    }

    async fn drop_sequence(
        &self,
        session: &mut Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = parse_drop_sequence(sql)?;
        let mut targets = Vec::new();
        for name in &parsed.names {
            let (database, schema, sequence_name) = split_sequence_name(name, session)?;
            self.require_namespace(&database, &schema).await?;
            let display = self
                .catalog
                .sequence_definition(&database, &schema, &sequence_name)
                .map(|definition| definition.name)
                .unwrap_or_else(|| ident::display_object_last(name));
            targets.push((
                database,
                schema,
                sequence_name,
                display,
                ident::resolved_object_name(name),
            ));
        }
        // Drop is DDL and commits an open transaction, including a no-op
        // `DROP … IF EXISTS` that finds nothing.
        if session.in_transaction() {
            session.commit_transaction().await?;
        }
        let mut dropped = Vec::new();
        for (database, schema, sequence_name, display, resolved) in targets {
            let removed = self
                .catalog
                .drop_sequence(&database, &schema, &sequence_name);
            if removed {
                dropped.push(display);
            } else if !parsed.if_exists {
                return Err(EmulatorError::ObjectNotFound(resolved));
            }
        }
        let message = match dropped.as_slice() {
            [] => "Statement executed successfully.".to_string(),
            [only] => format!("{only} successfully dropped."),
            _ => "Sequence successfully dropped.".to_string(),
        };
        Ok(status_result(StatementKind::DropSequence, &message))
    }

    async fn show_sequences(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = parse_show_sequences(sql)?;
        let scope = self.sequence_scope(session, parsed.scope).await?;
        let like = parsed.like.as_deref();
        let starts_with = parsed.starts_with.as_deref();
        let mut rows: Vec<Vec<Option<String>>> = Vec::new();
        for database in self.scoped_databases(&scope).await {
            for schema in self.scoped_schemas(&scope, &database).await {
                if schema.eq_ignore_ascii_case("information_schema") {
                    continue;
                }
                for definition in self.catalog.sequence_definitions(&database, &schema) {
                    if !like.is_none_or(|pattern| {
                        crate::engine::str_semantics::like_match(
                            &definition.name,
                            pattern,
                            None,
                            true,
                        )
                    }) || !show_scope::keeps_prefix(starts_with, &definition.name)
                    {
                        continue;
                    }
                    rows.push(sequence_row(session, &database, &schema, &definition));
                }
            }
        }
        // Lexicographic by (database, schema, name), which is what LIMIT … FROM
        // paginates over.
        rows.sort_by(|left, right| {
            (&left[1], &left[2], &left[0]).cmp(&(&right[1], &right[2], &right[0]))
        });
        show_scope::apply_limit(&mut rows, 1, parsed.from.as_deref(), parsed.limit);
        Ok(nullable_string_result(
            StatementKind::Show,
            &SHOW_SEQUENCES_COLUMNS,
            rows,
        ))
    }

    async fn describe_sequence(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let name = parse_describe_sequence(sql)?;
        let (database, schema, sequence_name) = split_sequence_name(&name, session)?;
        self.require_namespace(&database, &schema).await?;
        let Some(definition) = self
            .catalog
            .sequence_definition(&database, &schema, &sequence_name)
        else {
            return Err(EmulatorError::SequenceNotFound(
                ident::resolved_object_name(&name),
            ));
        };
        Ok(nullable_string_result(
            StatementKind::Describe,
            &SHOW_SEQUENCES_COLUMNS,
            vec![sequence_row(session, &database, &schema, &definition)],
        ))
    }

    async fn alter_sequence(
        &self,
        session: &mut Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = parse_alter_sequence(sql)?;
        let (database, schema, sequence_name) = split_sequence_name(&parsed.name, session)?;
        self.require_namespace(&database, &schema).await?;
        let existing = self
            .catalog
            .sequence_definition(&database, &schema, &sequence_name);
        let Some(existing) = existing else {
            if parsed.if_exists {
                return Ok(status_result(
                    StatementKind::Unknown,
                    "Statement executed successfully.",
                ));
            }
            return Err(EmulatorError::SequenceNotFound(
                ident::resolved_object_name(&parsed.name),
            ));
        };
        if session.in_transaction() {
            session.commit_transaction().await?;
        }
        self.catalog
            .update_sequence(&database, &schema, &existing.name, |definition| {
                if let Some(increment) = parsed.increment {
                    definition.increment = increment;
                }
                if let Some(ordered) = parsed.ordered {
                    definition.ordered = ordered;
                }
                if let Some(comment) = parsed.comment {
                    definition.comment = comment;
                }
            })?;
        Ok(status_result(
            StatementKind::Unknown,
            "Statement executed successfully.",
        ))
    }

    async fn sequence_scope(
        &self,
        session: &Session,
        requested: ShowSequenceScope,
    ) -> Result<Scope, EmulatorError> {
        match requested {
            ShowSequenceScope::Default => Ok(Scope {
                databases: Some(vec![session.database.clone()]),
                schema: Some(session.schema.clone()),
            }),
            ShowSequenceScope::Account => Ok(Scope {
                databases: None,
                schema: None,
            }),
            ShowSequenceScope::Database(database) => {
                let database = database.unwrap_or_else(|| session.database.clone());
                self.require_show_database(&database).await?;
                Ok(Scope {
                    databases: Some(vec![database]),
                    schema: None,
                })
            }
            ShowSequenceScope::Schema(parts) => {
                let (database, schema) = match parts.as_slice() {
                    [] => (session.database.clone(), session.schema.clone()),
                    [schema] => (session.database.clone(), schema.clone()),
                    [database, schema] => (database.clone(), schema.clone()),
                    more => {
                        return Err(EmulatorError::Sql(format!(
                            "SHOW SEQUENCES IN SCHEMA expects a schema name, not '{}'",
                            more.join(".")
                        )));
                    }
                };
                self.require_show_database(&database).await?;
                self.require_show_schema(&database, &schema).await?;
                Ok(Scope {
                    databases: Some(vec![database]),
                    schema: Some(schema),
                })
            }
        }
    }
}

fn status_result(kind: StatementKind, message: &str) -> QueryResult {
    QueryResult::status(uuid::Uuid::new_v4().to_string(), kind, message)
}

fn sequence_row(
    session: &Session,
    database: &str,
    schema: &str,
    definition: &SequenceDefinition,
) -> Vec<Option<String>> {
    let created_on = definition
        .created_on
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|time| super::show_timestamp(time, &session.timezone));
    vec![
        Some(definition.name.clone()),
        Some(database.to_uppercase()),
        Some(schema.to_uppercase()),
        definition.next_value.map(|value| value.to_string()),
        Some(definition.increment.to_string()),
        created_on,
        Some(
            definition
                .owner
                .clone()
                .unwrap_or_else(|| "EMULATOR_USER".to_string()),
        ),
        Some(definition.comment.clone().unwrap_or_default()),
        Some("ROLE".to_string()),
        Some(if definition.ordered { "Y" } else { "N" }.to_string()),
    ]
}

/// Split `db.schema.name`, `schema.name` or `name` into the parts catalog methods
/// take, preserving a quoted identifier's spelling.
fn split_sequence_name(
    name: &ObjectName,
    session: &Session,
) -> Result<(String, String, String), EmulatorError> {
    let idents = ident::idents(name);
    let (database, schema, sequence) = match idents.as_slice() {
        [sequence] => (
            session.database.clone(),
            session.schema.clone(),
            ident::display_ident(sequence),
        ),
        [schema, sequence] => (
            session.database.clone(),
            ident::display_ident(schema),
            ident::display_ident(sequence),
        ),
        [database, schema, sequence] => (
            ident::display_ident(database),
            ident::display_ident(schema),
            ident::display_ident(sequence),
        ),
        _ => return Err(EmulatorError::InvalidIdentifier(name.to_string())),
    };
    validate_path_identifier("database", &database)?;
    validate_path_identifier("schema", &schema)?;
    validate_path_identifier("sequence", &sequence)?;
    Ok((database, schema, sequence))
}

fn parse_create_sequence(sql: &str) -> Result<ParsedCreateSequence, EmulatorError> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    scanner.expect_keyword("CREATE")?;
    if scanner.at_keywords(&["OR", "ALTER"]) {
        return Err(EmulatorError::Unsupported(
            "CREATE OR ALTER SEQUENCE is not implemented".to_string(),
        ));
    }
    let or_replace = scanner.take_keywords(&["OR", "REPLACE"]);
    if ["TEMP", "TEMPORARY", "VOLATILE"]
        .iter()
        .any(|keyword| scanner.take_keyword(keyword))
    {
        return Err(EmulatorError::Unsupported(
            "temporary sequences are not implemented".to_string(),
        ));
    }
    scanner.expect_keyword("SEQUENCE")?;
    let if_not_exists = scanner.take_keywords(&["IF", "NOT", "EXISTS"]);
    if or_replace && if_not_exists {
        return Err(EmulatorError::Compile {
            code: "001003",
            sql_state: "42000",
            message: "syntax error: unexpected 'NOT'".to_string(),
        });
    }
    let name = scanner.take_object_name()?;
    let _ = scanner.take_keyword("WITH");
    let mut start: Option<i64> = None;
    let mut increment: Option<i64> = None;
    let mut ordered: Option<bool> = None;
    let mut comment = None;
    loop {
        while scanner.take_char(',') {}
        let rest = scanner.rest().trim();
        if rest.is_empty() || rest.starts_with(';') {
            break;
        }
        if scanner.take_keyword("START") {
            if start.is_some() {
                return Err(EmulatorError::Compile {
                    code: "001424",
                    sql_state: "22023",
                    message: "duplicate property 'SEQUENCE_START';".to_string(),
                });
            }
            let _ = scanner.take_keyword("WITH");
            let _ = scanner.take_char('=');
            let value = scanner.take_property_value()?;
            start = Some(parse_sequence_number(&value, "START")?);
            continue;
        }
        if scanner.take_keyword("INCREMENT") {
            if increment.is_some() {
                return Err(EmulatorError::Compile {
                    code: "001424",
                    sql_state: "22023",
                    message: "duplicate property 'SEQUENCE_INCREMENT';".to_string(),
                });
            }
            let _ = scanner.take_keyword("BY");
            let _ = scanner.take_char('=');
            let value = scanner.take_property_value()?;
            increment = Some(parse_sequence_number(&value, "INCREMENT")?);
            continue;
        }
        if scanner.take_keyword("ORDER") {
            if ordered.is_some() {
                return Err(EmulatorError::Compile {
                    code: "001424",
                    sql_state: "22023",
                    message: "duplicate property 'SEQUENCE_ORDER';".to_string(),
                });
            }
            ordered = Some(true);
            continue;
        }
        if scanner.take_keyword("NOORDER") {
            if ordered.is_some() {
                return Err(EmulatorError::Compile {
                    code: "001424",
                    sql_state: "22023",
                    message: "duplicate property 'SEQUENCE_ORDER';".to_string(),
                });
            }
            ordered = Some(false);
            continue;
        }
        if scanner.take_keyword("COMMENT") {
            scanner.expect_char('=')?;
            if !scanner.rest().trim_start().starts_with('\'') {
                return Err(EmulatorError::Sql(
                    "COMMENT expects a string literal in single quotes".to_string(),
                ));
            }
            comment = Some(scanner.take_property_value()?);
            continue;
        }
        break;
    }
    scanner.expect_end("CREATE SEQUENCE")?;
    let increment = increment.unwrap_or(1);
    if increment == 0 {
        return Err(EmulatorError::Compile {
            code: "001422",
            sql_state: "22023",
            message: "invalid value '0' for property 'SEQUENCE_INCREMENT'".to_string(),
        });
    }
    Ok(ParsedCreateSequence {
        or_replace,
        if_not_exists,
        name,
        start: start.unwrap_or(1),
        increment,
        ordered: ordered.unwrap_or(false),
        comment,
    })
}

fn parse_sequence_number(value: &str, clause: &str) -> Result<i64, EmulatorError> {
    let trimmed = value.trim();
    let parsed = trimmed
        .parse::<i128>()
        .map_err(|_| EmulatorError::Compile {
            code: "001003",
            sql_state: "42000",
            message: format!("syntax error: unexpected '{trimmed}'"),
        })?;
    i64::try_from(parsed).map_err(|_| EmulatorError::Compile {
        code: "001008",
        sql_state: "22023",
        message: format!("invalid value [{trimmed}] for parameter 'SEQUENCE_{clause}'"),
    })
}

fn parse_drop_sequence(sql: &str) -> Result<ParsedDropSequence, EmulatorError> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    scanner.expect_keyword("DROP")?;
    scanner.expect_keyword("SEQUENCE")?;
    let if_exists = scanner.take_keywords(&["IF", "EXISTS"]);
    let name = scanner.take_object_name()?;
    let _ = scanner.take_keyword("CASCADE") || scanner.take_keyword("RESTRICT");
    scanner.expect_end("DROP SEQUENCE")?;
    Ok(ParsedDropSequence {
        if_exists,
        names: vec![name],
    })
}

fn parse_describe_sequence(sql: &str) -> Result<ObjectName, EmulatorError> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    if !scanner.take_keyword("DESCRIBE") && !scanner.take_keyword("DESC") {
        return Err(scanner.unexpected("expected DESCRIBE"));
    }
    scanner.expect_keyword("SEQUENCE")?;
    let name = scanner.take_object_name()?;
    scanner.expect_end("DESCRIBE SEQUENCE")?;
    Ok(name)
}

fn parse_alter_sequence(sql: &str) -> Result<ParsedAlterSequence, EmulatorError> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    scanner.expect_keyword("ALTER")?;
    scanner.expect_keyword("SEQUENCE")?;
    let if_exists = scanner.take_keywords(&["IF", "EXISTS"]);
    let name = scanner.take_object_name()?;
    let mut increment = None;
    let mut ordered = None;
    let mut comment = None;
    loop {
        while scanner.take_char(',') {}
        let rest = scanner.rest().trim();
        if rest.is_empty() || rest.starts_with(';') {
            break;
        }
        if scanner.take_keyword("SET") {
            continue;
        }
        if scanner.take_keyword("UNSET") {
            scanner.expect_keyword("COMMENT")?;
            comment = Some(None);
            continue;
        }
        if scanner.take_keyword("INCREMENT") {
            if increment.is_some() {
                return Err(EmulatorError::Compile {
                    code: "001424",
                    sql_state: "22023",
                    message: "duplicate property 'SEQUENCE_INCREMENT';".to_string(),
                });
            }
            let _ = scanner.take_keyword("BY");
            let _ = scanner.take_char('=');
            let value = scanner.take_property_value()?;
            let parsed = parse_sequence_number(&value, "INCREMENT")?;
            if parsed == 0 {
                return Err(EmulatorError::Compile {
                    code: "001422",
                    sql_state: "22023",
                    message: "invalid value '0' for property 'SEQUENCE_INCREMENT'".to_string(),
                });
            }
            increment = Some(parsed);
            continue;
        }
        if scanner.take_keyword("ORDER") {
            if ordered.is_some() {
                return Err(EmulatorError::Compile {
                    code: "001424",
                    sql_state: "22023",
                    message: "duplicate property 'SEQUENCE_ORDER';".to_string(),
                });
            }
            ordered = Some(true);
            continue;
        }
        if scanner.take_keyword("NOORDER") {
            if ordered.is_some() {
                return Err(EmulatorError::Compile {
                    code: "001424",
                    sql_state: "22023",
                    message: "duplicate property 'SEQUENCE_ORDER';".to_string(),
                });
            }
            ordered = Some(false);
            continue;
        }
        if scanner.take_keyword("COMMENT") {
            scanner.expect_char('=')?;
            if !scanner.rest().trim_start().starts_with('\'') {
                return Err(EmulatorError::Sql(
                    "COMMENT expects a string literal in single quotes".to_string(),
                ));
            }
            comment = Some(Some(scanner.take_property_value()?));
            continue;
        }
        if scanner.at_keywords(&["RENAME", "TO"]) {
            return Err(EmulatorError::Unsupported(
                "ALTER SEQUENCE RENAME TO is not implemented".to_string(),
            ));
        }
        break;
    }
    scanner.expect_end("ALTER SEQUENCE")?;
    if increment.is_none() && ordered.is_none() && comment.is_none() {
        return Err(EmulatorError::Sql(
            "ALTER SEQUENCE requires a property to change".to_string(),
        ));
    }
    Ok(ParsedAlterSequence {
        if_exists,
        name,
        increment,
        ordered,
        comment,
    })
}

fn parse_show_sequences(sql: &str) -> Result<ParsedShowSequences, EmulatorError> {
    let text = strip_comments(sql);
    let mut scanner = Scanner::new(text.trim());
    scanner.expect_keyword("SHOW")?;
    scanner.expect_keywords(&["SEQUENCES"])?;
    let mut like = None;
    let mut starts_with = None;
    let mut limit = None;
    let mut from = None;
    let mut scope = ShowSequenceScope::Default;
    let mut saw_in = false;
    loop {
        if scanner.take_keyword("LIKE") {
            if like.is_some() {
                return Err(EmulatorError::Sql(
                    "SHOW SEQUENCES takes one LIKE pattern".to_string(),
                ));
            }
            like = Some(take_show_string(&mut scanner, "LIKE")?);
            continue;
        }
        if scanner.take_keywords(&["STARTS", "WITH"]) {
            if starts_with.is_some() {
                return Err(EmulatorError::Sql(
                    "SHOW SEQUENCES takes one STARTS WITH prefix".to_string(),
                ));
            }
            starts_with = Some(take_show_string(&mut scanner, "STARTS WITH")?);
            continue;
        }
        if scanner.take_keyword("LIMIT") {
            if limit.is_some() {
                return Err(EmulatorError::Sql(
                    "SHOW SEQUENCES takes one LIMIT".to_string(),
                ));
            }
            let value = scanner.take_property_value()?;
            limit = Some(value.trim().parse::<usize>().map_err(|_| {
                EmulatorError::Sql(
                    "SHOW SEQUENCES LIMIT expects a non-negative integer".to_string(),
                )
            })?);
            if scanner.take_keyword("FROM") {
                from = Some(take_show_string(&mut scanner, "LIMIT … FROM")?);
            }
            continue;
        }
        if scanner.take_keyword("IN") {
            if saw_in {
                return Err(EmulatorError::Sql(
                    "SHOW SEQUENCES takes one IN clause".to_string(),
                ));
            }
            saw_in = true;
            scope = parse_show_sequence_scope(&mut scanner)?;
            continue;
        }
        break;
    }
    let trailing = scanner
        .rest()
        .trim()
        .trim_end_matches(';')
        .trim()
        .to_string();
    if !trailing.is_empty() {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW SEQUENCES clause '{trailing}' is not documented"
        )));
    }
    Ok(ParsedShowSequences {
        like,
        starts_with,
        limit,
        from,
        scope,
    })
}

fn take_show_string(scanner: &mut Scanner<'_>, clause: &str) -> Result<String, EmulatorError> {
    if !scanner.rest().trim_start().starts_with('\'') {
        return Err(EmulatorError::Sql(format!(
            "SHOW SEQUENCES {clause} expects a string in single quotes"
        )));
    }
    scanner.take_property_value()
}

fn parse_show_sequence_scope(
    scanner: &mut Scanner<'_>,
) -> Result<ShowSequenceScope, EmulatorError> {
    if scanner.take_keyword("ACCOUNT") {
        return Ok(ShowSequenceScope::Account);
    }
    if scanner.take_keyword("DATABASE") {
        return Ok(ShowSequenceScope::Database(
            scanner.take_optional_object_name()?.last().cloned(),
        ));
    }
    if scanner.take_keyword("APPLICATION") {
        return Err(EmulatorError::Unsupported(
            "SHOW SEQUENCES IN APPLICATION is not implemented".to_string(),
        ));
    }
    let schema_keyword = scanner.take_keyword("SCHEMA");
    let name = scanner.take_optional_object_name()?;
    match (schema_keyword, name.is_empty()) {
        (false, true) => {
            Err(scanner.unexpected("where ACCOUNT, DATABASE or a schema name is required"))
        }
        (_, true) => Ok(ShowSequenceScope::Schema(Vec::new())),
        (_, false) => Ok(ShowSequenceScope::Schema(name)),
    }
}

/// Rewrite every `<sequence>.NEXTVAL` reference in `statement` into a call to
/// [`NEXTVAL_UDF`], validating the sequence names against the catalog first.
///
/// Relation aliases are tracked per query scope: an inner subquery's alias
/// shadows a sequence only inside that subquery, not in the outer query.
pub(crate) fn rewrite_statement(
    session: &Session,
    statement: &mut Statement,
) -> Result<(), EmulatorError> {
    let mut rewrite = Rewrite {
        session,
        database: session.database.clone(),
        schema: session.schema.clone(),
        scopes: Vec::new(),
        getnextval_scopes: Vec::new(),
        getnextval_counter: 0,
        statement: STATEMENT_TOKEN.fetch_add(1, Ordering::Relaxed),
        resolved: HashMap::new(),
        error: None,
    };
    let _ = statement.visit(&mut rewrite);
    if let Some(error) = rewrite.error {
        return Err(error);
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct ResolvedSequence {
    database: String,
    schema: String,
    name: String,
}

fn candidate_key(idents: &[Ident]) -> String {
    idents
        .iter()
        .map(|ident| ident.value.to_lowercase())
        .collect::<Vec<_>>()
        .join(".")
}

pub(crate) fn is_nextval_candidate(idents: &[Ident]) -> bool {
    (2..=4).contains(&idents.len())
        && idents.last().is_some_and(|last| {
            last.quote_style.is_none() && last.value.eq_ignore_ascii_case("NEXTVAL")
        })
}

fn is_currval_candidate(idents: &[Ident]) -> bool {
    (2..=4).contains(&idents.len())
        && idents.last().is_some_and(|last| {
            last.quote_style.is_none() && last.value.eq_ignore_ascii_case("CURRVAL")
        })
}

fn resolve_sequence_parts(
    parts: &[Ident],
    base_database: &str,
    base_schema: &str,
) -> Result<(String, String, String), EmulatorError> {
    let (database, schema, name) = match parts {
        [sequence] => (
            base_database.to_string(),
            base_schema.to_string(),
            ident::display_ident(sequence),
        ),
        [schema, sequence] => (
            base_database.to_string(),
            ident::display_ident(schema),
            ident::display_ident(sequence),
        ),
        [database, schema, sequence] => (
            ident::display_ident(database),
            ident::display_ident(schema),
            ident::display_ident(sequence),
        ),
        _ => {
            return Err(EmulatorError::InvalidIdentifier(
                parts
                    .iter()
                    .map(ident::display_ident)
                    .collect::<Vec<_>>()
                    .join("."),
            ));
        }
    };
    Ok((database, schema, name))
}

/// Collect the relation names and aliases declared by one query level, without
/// descending into subqueries (which have scopes of their own).
fn collect_query_relations(query: &Query, names: &mut HashSet<String>) {
    collect_set_expr_relations(&query.body, names);
}

fn collect_set_expr_relations(body: &SetExpr, names: &mut HashSet<String>) {
    match body {
        SetExpr::Select(select) => {
            for table in &select.from {
                collect_table_with_joins(table, names);
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr_relations(left, names);
            collect_set_expr_relations(right, names);
        }
        SetExpr::Query(query) => collect_query_relations(query, names),
        _ => {}
    }
}

fn collect_table_with_joins(table: &TableWithJoins, names: &mut HashSet<String>) {
    collect_table_factor(&table.relation, names);
    for join in &table.joins {
        collect_table_factor(&join.relation, names);
    }
}

fn collect_table_factor(factor: &TableFactor, names: &mut HashSet<String>) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            names.insert(crate::engine::ast_helpers::last_ident_key(name));
            if let Some(alias) = alias {
                names.insert(alias.name.value.to_lowercase());
            }
        }
        TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            collect_table_with_joins(table_with_joins, names);
            if let Some(alias) = alias {
                names.insert(alias.name.value.to_lowercase());
            }
        }
        TableFactor::Derived { alias, .. }
        | TableFactor::TableFunction { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::UNNEST { alias, .. }
        | TableFactor::JsonTable { alias, .. }
        | TableFactor::OpenJsonTable { alias, .. }
        | TableFactor::Pivot { alias, .. }
        | TableFactor::Unpivot { alias, .. }
        | TableFactor::MatchRecognize { alias, .. } => {
            if let Some(alias) = alias {
                names.insert(alias.name.value.to_lowercase());
            }
        }
        _ => {}
    }
}

struct Rewrite<'a> {
    session: &'a Session,
    database: String,
    schema: String,
    scopes: Vec<HashSet<String>>,
    getnextval_scopes: Vec<HashMap<String, ResolvedSequence>>,
    getnextval_counter: u64,
    statement: u64,
    resolved: HashMap<String, ResolvedSequence>,
    error: Option<EmulatorError>,
}

impl Rewrite<'_> {
    fn call(sequence: &ResolvedSequence, statement: u64) -> Expr {
        function_expr(
            NEXTVAL_UDF,
            vec![
                string_literal(&sequence.database),
                string_literal(&sequence.schema),
                string_literal(&sequence.name),
                string_literal(&statement.to_string()),
            ],
        )
    }

    fn qualifier_is_relation(&self, qualifier: &Ident) -> bool {
        let key = qualifier.value.to_lowercase();
        self.scopes.iter().any(|scope| scope.contains(&key))
    }

    fn getnextval_sequence(&self, qualifier: &Ident) -> Option<&ResolvedSequence> {
        let key = qualifier.value.to_lowercase();
        self.getnextval_scopes
            .iter()
            .rev()
            .find_map(|scope| scope.get(&key))
    }

    fn resolve_sequence_idents(&mut self, parts: &[Ident]) -> Option<ResolvedSequence> {
        let (database, schema, name) =
            match resolve_sequence_parts(parts, &self.database, &self.schema) {
                Ok(parts) => parts,
                Err(error) => {
                    self.error = Some(error);
                    return None;
                }
            };
        let Some(definition) = self
            .session
            .catalog()
            .sequence_definition(&database, &schema, &name)
        else {
            let display = parts
                .iter()
                .map(ident::display_ident)
                .collect::<Vec<_>>()
                .join(".");
            self.error = Some(EmulatorError::Compile {
                code: "000904",
                sql_state: "42000",
                message: format!("invalid identifier '{display}'"),
            });
            return None;
        };
        Some(ResolvedSequence {
            database,
            schema,
            name: definition.name,
        })
    }

    /// The call for a compound identifier, `None` when it is a relation column
    /// or not a sequence reference; sets `error` when a sequence reference names
    /// no existing sequence.
    fn rewrite_call(&mut self, idents: &[Ident]) -> Option<Expr> {
        if idents.len() == 2
            && let Some(sequence) = self.getnextval_sequence(&idents[0]).cloned()
        {
            if idents[1].quote_style.is_none() && idents[1].value.eq_ignore_ascii_case("NEXTVAL") {
                return Some(Rewrite::call(&sequence, self.statement));
            }
            if idents[1].quote_style.is_none() && idents[1].value.eq_ignore_ascii_case("COLUMN1") {
                return Some(null_literal());
            }
        }
        if is_currval_candidate(idents) {
            let qualifier = &idents[idents.len() - 2];
            if self.qualifier_is_relation(qualifier) {
                return None;
            }
            let display = idents
                .iter()
                .map(ident::display_ident)
                .collect::<Vec<_>>()
                .join(".");
            self.error = Some(EmulatorError::Compile {
                code: "000904",
                sql_state: "42000",
                message: format!("invalid identifier '{display}'"),
            });
            return None;
        }
        if !is_nextval_candidate(idents) {
            return None;
        }
        let qualifier = &idents[idents.len() - 2];
        if self.qualifier_is_relation(qualifier) {
            return None;
        }
        let key = candidate_key(idents);
        if let Some(sequence) = self.resolved.get(&key) {
            return Some(Rewrite::call(sequence, self.statement));
        }
        let sequence_parts = &idents[..idents.len() - 1];
        let (database, schema, name) =
            match resolve_sequence_parts(sequence_parts, &self.database, &self.schema) {
                Ok(parts) => parts,
                Err(error) => {
                    self.error = Some(error);
                    return None;
                }
            };
        let Some(definition) = self
            .session
            .catalog()
            .sequence_definition(&database, &schema, &name)
        else {
            let display = idents
                .iter()
                .map(ident::display_ident)
                .collect::<Vec<_>>()
                .join(".");
            self.error = Some(EmulatorError::Compile {
                code: "000904",
                sql_state: "42000",
                message: format!("invalid identifier '{display}'"),
            });
            return None;
        };
        let sequence = ResolvedSequence {
            database,
            schema,
            name: definition.name,
        };
        let call = Rewrite::call(&sequence, self.statement);
        self.resolved.insert(key, sequence);
        Some(call)
    }
}

fn string_literal(value: &str) -> Expr {
    Expr::Value(
        datafusion::sql::sqlparser::ast::Value::SingleQuotedString(value.to_string()).into(),
    )
}

fn null_literal() -> Expr {
    Expr::Value(datafusion::sql::sqlparser::ast::Value::Null.into())
}

fn getnextval_arguments(
    function: &datafusion::sql::sqlparser::ast::Function,
) -> Option<Vec<Ident>> {
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    if list.args.len() != 1 {
        return None;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = &list.args[0] else {
        return None;
    };
    match expr {
        Expr::Identifier(ident) => Some(vec![ident.clone()]),
        Expr::CompoundIdentifier(idents) => Some(idents.clone()),
        _ => None,
    }
}

fn is_plain_wildcard(options: &WildcardAdditionalOptions) -> bool {
    options.opt_ilike.is_none()
        && options.opt_exclude.is_none()
        && options.opt_except.is_none()
        && options.opt_replace.is_none()
        && options.opt_rename.is_none()
        && options.opt_alias.is_none()
}

fn push_getnextval_columns(
    projection: &mut Vec<SelectItem>,
    sequence: &ResolvedSequence,
    statement: u64,
) {
    projection.push(SelectItem::ExprWithAlias {
        expr: null_literal(),
        alias: Ident::new("COLUMN1"),
    });
    projection.push(SelectItem::ExprWithAlias {
        expr: Rewrite::call(sequence, statement),
        alias: Ident::new("NEXTVAL"),
    });
}

impl VisitorMut for Rewrite<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let mut names = HashSet::new();
        collect_query_relations(query, &mut names);
        self.scopes.push(names);
        self.getnextval_scopes.push(HashMap::new());
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.scopes.pop();
        self.getnextval_scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        let mut found = Vec::new();
        let mut index = 0;
        while index < select.from.len() {
            let factor = &select.from[index];
            let parts = match &factor.relation {
                TableFactor::TableFunction {
                    expr: Expr::Function(function),
                    alias,
                } if factor.joins.is_empty()
                    && function
                        .name
                        .0
                        .last()
                        .and_then(|part| part.as_ident())
                        .is_some_and(|ident| ident.value.eq_ignore_ascii_case("GETNEXTVAL")) =>
                {
                    getnextval_arguments(function).map(|parts| (parts, alias.clone()))
                }
                _ => None,
            };
            let Some((parts, alias)) = parts else {
                index += 1;
                continue;
            };
            let Some(sequence) = self.resolve_sequence_idents(&parts) else {
                return ControlFlow::Break(());
            };
            let alias_name = alias
                .as_ref()
                .map(|alias| alias.name.value.clone())
                .unwrap_or_else(|| {
                    self.getnextval_counter += 1;
                    format!("__sf_getnextval_{}", self.getnextval_counter)
                });
            found.push((alias_name, sequence));
            select.from.remove(index);
        }
        if !found.is_empty() {
            if let Some(scope) = self.getnextval_scopes.last_mut() {
                for (alias, sequence) in &found {
                    scope.insert(alias.to_lowercase(), sequence.clone());
                }
            }
            let mut projection = Vec::with_capacity(select.projection.len() + found.len() * 2);
            for item in std::mem::take(&mut select.projection) {
                match item {
                    SelectItem::Wildcard(options) if is_plain_wildcard(&options) => {
                        if !select.from.is_empty() {
                            projection.push(SelectItem::Wildcard(options));
                        }
                        for (_, sequence) in &found {
                            push_getnextval_columns(&mut projection, sequence, self.statement);
                        }
                    }
                    SelectItem::QualifiedWildcard(kind, options) => {
                        let qualifier = match &kind {
                            SelectItemQualifiedWildcardKind::ObjectName(name) => name
                                .0
                                .last()
                                .and_then(|part| part.as_ident())
                                .map(|ident| ident.value.to_lowercase()),
                            _ => None,
                        };
                        let matched = qualifier.as_ref().and_then(|qualifier| {
                            found
                                .iter()
                                .find(|(alias, _)| alias.eq_ignore_ascii_case(qualifier))
                        });
                        if let Some((_, sequence)) = matched {
                            push_getnextval_columns(&mut projection, sequence, self.statement);
                        } else {
                            projection.push(SelectItem::QualifiedWildcard(kind, options));
                        }
                    }
                    other => projection.push(other),
                }
            }
            select.projection = projection;
        }
        for index in 0..select.projection.len() {
            let idents = match &select.projection[index] {
                SelectItem::UnnamedExpr(Expr::CompoundIdentifier(idents)) => idents.clone(),
                _ => continue,
            };
            let column1 = idents.len() == 2
                && idents[1].quote_style.is_none()
                && idents[1].value.eq_ignore_ascii_case("COLUMN1");
            let call = self.rewrite_call(&idents);
            if self.error.is_some() {
                return ControlFlow::Break(());
            }
            if let Some(call) = call {
                select.projection[index] = SelectItem::ExprWithAlias {
                    expr: call,
                    alias: Ident::new(if column1 { "COLUMN1" } else { "NEXTVAL" }),
                };
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::CompoundIdentifier(idents) = expr {
            let idents = idents.clone();
            if let Some(call) = self.rewrite_call(&idents) {
                *expr = call;
            }
            if self.error.is_some() {
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }
}

/// The `NEXTVAL` UDF: reserve one value per row of the batch, advance the shared
/// catalog counter and persist the next value before answering.
pub(crate) fn nextval_udf(catalog: Arc<CatalogStore>) -> ScalarUDF {
    ScalarUDF::new_from_impl(NextValUdf { catalog })
}

struct NextValUdf {
    catalog: Arc<CatalogStore>,
}

impl std::fmt::Debug for NextValUdf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NextValUdf").finish_non_exhaustive()
    }
}

impl PartialEq for NextValUdf {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for NextValUdf {}

impl std::hash::Hash for NextValUdf {
    fn hash<H: std::hash::Hasher>(&self, _state: &mut H) {}
}

impl ScalarUDFImpl for NextValUdf {
    fn name(&self) -> &str {
        NEXTVAL_UDF
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: LazyLock<Signature> =
            LazyLock::new(|| Signature::any(4, Volatility::Volatile));
        &SIGNATURE
    }

    fn return_type(&self, _argument_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Decimal128(38, 0))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if args.args.len() != 4 {
            return Err(DataFusionError::Plan(format!(
                "{NEXTVAL_UDF} expects (database, schema, name, statement)"
            )));
        }
        let database = scalar_text(&args.args[0])?;
        let schema = scalar_text(&args.args[1])?;
        let name = scalar_text(&args.args[2])?;
        let statement = scalar_text(&args.args[3])?.parse::<u64>().map_err(|_| {
            DataFusionError::Plan(format!("{NEXTVAL_UDF} has an invalid statement token"))
        })?;
        let values = self
            .catalog
            .reserve_sequence_values(&database, &schema, &name, Some(statement), args.number_rows)
            .map_err(DataFusionError::from)?;
        let output: Vec<Option<i128>> = values.into_iter().map(|v| Some(i128::from(v))).collect();
        let array = Decimal128Array::from(output)
            .with_precision_and_scale(38, 0)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        Ok(ColumnarValue::Array(Arc::new(array) as ArrayRef))
    }
}

fn scalar_text(argument: &ColumnarValue) -> DfResult<String> {
    let scalar = match argument {
        ColumnarValue::Scalar(scalar) => scalar,
        ColumnarValue::Array(_) => {
            return Err(DataFusionError::Plan(format!(
                "{NEXTVAL_UDF} expects constant sequence arguments"
            )));
        }
    };
    match scalar {
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => Ok(value.clone()),
        _ => Err(DataFusionError::Plan(format!(
            "{NEXTVAL_UDF} expects text sequence arguments"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create(sql: &str) -> ParsedCreateSequence {
        parse_create_sequence(sql).expect("the statement parses")
    }

    #[test]
    fn classifies_the_sequence_statements() {
        assert_eq!(
            classify("CREATE SEQUENCE s1"),
            Some(SequenceCommand::Create)
        );
        assert_eq!(
            classify("create or replace sequence s1 START = 2"),
            Some(SequenceCommand::Create)
        );
        assert_eq!(
            classify("DROP SEQUENCE IF EXISTS s1"),
            Some(SequenceCommand::Drop)
        );
        assert_eq!(
            classify("SHOW SEQUENCES LIKE 'A%'"),
            Some(SequenceCommand::Show)
        );
        assert_eq!(
            classify("ALTER SEQUENCE s1 SET INCREMENT = 2"),
            Some(SequenceCommand::Alter)
        );
        assert_eq!(
            classify("DESC SEQUENCE s1"),
            Some(SequenceCommand::Describe)
        );
        assert_eq!(classify("SELECT * FROM sequences"), None);
        assert_eq!(classify("CREATE TABLE sequence (a INT)"), None);
    }

    #[test]
    fn parses_create_options() {
        let parsed = create(
            "CREATE OR REPLACE SEQUENCE db.s.\"Ünï\" WITH START WITH = -3 \
             INCREMENT BY = -2 ORDER COMMENT = 'it''s'",
        );
        assert!(parsed.or_replace);
        assert!(!parsed.if_not_exists);
        assert_eq!(parsed.start, -3);
        assert_eq!(parsed.increment, -2);
        assert!(parsed.ordered);
        assert_eq!(parsed.comment.as_deref(), Some("it's"));
    }

    #[test]
    fn rejects_zero_increment_and_non_integers() {
        assert!(parse_create_sequence("CREATE SEQUENCE s INCREMENT = 0").is_err());
        assert!(parse_create_sequence("CREATE SEQUENCE s START = abc").is_err());
        assert!(parse_create_sequence("CREATE SEQUENCE s START = 1.5").is_err());
        assert!(parse_create_sequence("CREATE SEQUENCE s START = 9223372036854775808").is_err());
        assert_eq!(
            create("CREATE SEQUENCE s START = -9223372036854775808").start,
            i64::MIN
        );
    }

    #[test]
    fn parses_show_clauses() {
        let parsed = parse_show_sequences(
            "SHOW SEQUENCES LIKE 'A%' IN SCHEMA db.s STARTS WITH 'A' LIMIT 5 FROM 'B'",
        )
        .unwrap();
        assert_eq!(parsed.like.as_deref(), Some("A%"));
        assert_eq!(parsed.starts_with.as_deref(), Some("A"));
        assert_eq!(parsed.limit, Some(5));
        assert_eq!(parsed.from.as_deref(), Some("B"));
        assert!(matches!(parsed.scope, ShowSequenceScope::Schema(_)));
    }
}
