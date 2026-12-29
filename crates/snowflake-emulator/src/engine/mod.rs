//! The engine: SQL text in, a `QueryResult` out.
//!
//! This file is the front door and the spine, not the body. It declares the
//! modules, defines `Engine` and `ExecuteRequest`, runs the per-statement
//! pipeline (`execute` → `execute_inner` → `execute_statement`), and holds the
//! handful of helpers more than one module needs. A statement handler belongs
//! next to its family:
//!
//! | family | module |
//! |---|---|
//! | `CREATE`/`DROP`/`ALTER`/`SHOW`/`DESCRIBE FUNCTION` | [`stmt_function`] |
//! | `ALTER SESSION`, `SET`, `UNSET`, `SHOW VARIABLES` | [`stmt_variable`] |
//! | `CREATE`/`DROP VIEW` | [`stmt_view`] |
//! | `USE`, `CREATE DATABASE`/`SCHEMA` | [`stmt_namespace`] |
//! | `SHOW …`, `DESCRIBE TABLE`/`VIEW` | [`stmt_show`] |
//! | `CREATE TABLE` (plain, CTAS, LIKE, CLONE), `DROP` | [`stmt_table`] |
//! | `ALTER TABLE` | [`stmt_alter_table`] |
//! | `INSERT` | [`stmt_insert`] |
//! | `UPDATE`, `DELETE` | [`stmt_update`] |
//! | query planning and the DataFusion dispatch | [`stmt_query`] |
//! | result-column metadata (`cursor.description`) | [`stmt_columns`] |
//! | the relations a query reads, and their rewrites | [`row_source`] |
//! | transaction bookkeeping, commit, rollback, version capture | [`txn`] |
//! | table/namespace lock acquisition | [`lock`] |
//! | pre-parse scanners that work on statement *text* | [`sql_text`] |
//!
//! Everything else is a layer the handlers call: `select_rewrite`,
//! `dml_rewrite`, `str_*`, `num_*`, `dt_*`, `context_rewrite`, `json_*`, `tz_*`,
//! `agg_*`, `stage*`, `function_parse`, `bindings`, `session`, `variables`.
//!
//! One rule keeps the split honest: a helper with a single caller lives in that
//! caller's module. A helper moves here when a second module needs it, and then
//! it is `pub(crate)` -- not `pub`, so nothing leaves the crate.

mod agg_rewrite;
mod agg_sketch;
mod agg_udf;
mod agg_wildcard;
mod array_udf;
mod ast_helpers;
pub mod bindings;
mod bitmap;
pub(crate) mod bool_rewrite;
mod bool_semantics;
mod bool_udf;
mod case_types;
mod casing;
mod cast_rewrite;
mod common_types;
mod conditional_rewrite;
mod conditional_udf;
mod context_rewrite;
mod copy_into;
mod correlated_rewrite;
mod ddl_rewrite;
mod dml_rewrite;
pub mod dt_format;
mod dt_operands;
mod dt_rewrite;
mod dt_semantics;
mod dt_udf;
mod file_format;
mod flatten_rewrite;
mod function_parse;
mod get_ddl;
mod insert_rewrite;
mod json_rewrite;
mod json_udf;
mod lambda;
mod lock;
mod procedure_parse;
mod row_source;
mod sql_text;
mod stmt_alter_table;
mod stmt_columns;
mod stmt_function;
mod stmt_insert;
mod stmt_namespace;
mod stmt_procedure;
mod stmt_query;
mod stmt_show;
mod stmt_table;
mod stmt_update;
mod stmt_variable;
mod stmt_view;
mod txn;

use lock::TableLocks;
mod match_recognize;
mod merge;
mod num_format;
mod num_rewrite;
mod num_semantics;
mod num_udf;
mod plan_names;
mod query_names;
mod query_types;
mod recursive_typing;
mod resample;
mod sample_udf;
mod scalars;
mod select_rewrite;
mod semantic_view;
mod sequence;
pub mod session;
mod set_operations;
mod show_keys;
mod show_parameters;
mod show_scope;
mod source_text;
mod stage;
mod stage_file_format;
mod stage_reader;
mod stage_scan;
mod str_codec;
mod str_convert;
mod str_lex;
mod str_misc;
mod str_regexp;
mod str_rewrite;
mod str_semantics;
mod str_split;
mod str_udf;
mod text_scan;
mod time_travel;
mod transient_rewrite;
mod try_cast_rules;
mod txn_rewrite;
mod txn_udf;
pub(crate) mod type_rewrite;
mod tz_rewrite;
mod tz_udf;
mod udf_rewrite;
mod update_from;
mod variables;
mod window_rewrite;

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{DFSchema, ParamValues, TableReference};
use datafusion::dataframe::DataFrame;
use datafusion::logical_expr::{Expr as LogicalExpr, ExprSchemable, LogicalPlan};
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast::{
    AlterTableOperation, ColumnDef, ColumnOption, CommentDef, CopyIntoSnowflakeKind,
    CreateTableLikeKind, CreateTableOptions, Expr as SqlExpr, Ident, IdentityPropertyFormatKind,
    IdentityPropertyKind, IdentityPropertyOrder, ObjectName, ObjectNamePart, ObjectType,
    SchemaName, SelectItem, Set, SetExpr, SqlOption, Statement, TableConstraint, TableFactor, Use,
    Value as SqlValue, VisitMut, VisitorMut,
    helpers::key_value_options::{KeyValueOption, KeyValueOptionKind, KeyValueOptions},
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;
use serde_json::Value;
use uuid::Uuid;

use crate::catalog::{
    CatalogStore, ConstraintDefinition, ConstraintKind, FunctionArgument, FunctionColumn,
    FunctionDefinition, FunctionReturn, SnowflakeTable, TableKind, TableProperties,
};
use crate::error::EmulatorError;
use crate::model::result::{QueryResult, StatementKind};
use crate::model::types::{
    ColumnIdentity, DeclaredColumn, HIDDEN_OFFSET_PREFIX, MAX_PRECISION, ResultColumn,
    SnowflakeType, TimestampTypeMapping, is_hidden_column, snowflake_name,
};

use self::bindings::{
    DecodedBindings, array_bind_unsupported_error, count_placeholders, decode_bindings,
    inline_typed_placeholders, named_params_with_positions, normalize_placeholders,
    positional_params, rewrite_parameters,
};
use self::session::Session;
use self::txn::{opens_transaction, with_undo_failure};

// Re-exported for callers outside `engine` (`handler/`, `service/`), which reach
// this by path rather than through a statement handler.
pub(crate) use self::session::date_time_format_parameter;
use self::sql_text::normalize_statement_sql;
use self::sql_text::rewrite_session_functions;
use self::stage::format_created_on;
use self::stmt_alter_table::apply_column_option;
use self::stmt_alter_table::check_default_and_identity;
use self::stmt_alter_table::table_comment;
use self::stmt_columns::{reject_duplicate_names, require_named_output};
use self::stmt_function::function_kind;
use self::stmt_insert::signed_integer_literal;
use self::stmt_show::SHOW_LIKE_MARKER;
use self::stmt_show::keeps_name;
use self::stmt_show::parse_show_stages;
use self::stmt_show::parse_show_warehouses;
use self::stmt_show::show_stages_pattern;
use self::stmt_show::show_stages_statement;
use self::stmt_table::is_inferred_type;
use crate::catalog::TransactionRecord;

/// Name of the file-transfer statement (`PUT`/`GET`) in `sql`, if any.
///
/// The SQL API does not implement file transfer, so the REST handlers use this
/// to reject those statements before execution.
pub fn file_transfer_statement(sql: &str) -> Result<Option<&'static str>, EmulatorError> {
    Ok(
        match stage::parse_text_command(sql)?.map(|parsed| parsed.command) {
            Some(stage::TextStageCommand::Put(_)) => Some("PUT"),
            Some(stage::TextStageCommand::Get(_)) => Some("GET"),
            _ => None,
        },
    )
}

thread_local! {
    /// Set while the engine executes a statement it generated itself (the copy
    /// an ALTER rebuild performs). Such a statement already runs under the
    /// outer statement's table lock, so re-locking would deadlock.
    static INTERNAL_EXECUTION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

struct InternalExecutionGuard;

impl InternalExecutionGuard {
    fn enter() -> Self {
        INTERNAL_EXECUTION.with(|flag| flag.set(true));
        Self
    }
}

impl Drop for InternalExecutionGuard {
    fn drop(&mut self) {
        INTERNAL_EXECUTION.with(|flag| flag.set(false));
    }
}

fn internal_execution() -> bool {
    INTERNAL_EXECUTION.with(|flag| flag.get())
}

#[derive(Clone)]
pub struct Engine {
    catalog: Arc<CatalogStore>,
}

/// What a statement's text says that `sqlparser` cannot represent.
///
/// The parser drops `OR ALTER`, has no grammar for `CREATE RECURSIVE VIEW` and
/// keeps none of `CLONE … AT|BEFORE`, `ADD COLUMN IF NOT EXISTS` or `BEGIN … NAME`
/// in the AST, so each is recovered from the raw statement text and carried here.
#[derive(Debug, Clone, Default)]
pub(crate) struct StatementText {
    /// `CREATE OR ALTER TABLE`.
    or_alter: bool,
    /// `CREATE RECURSIVE VIEW`.
    recursive_view: bool,
    /// The `AT | BEFORE (…)` clause of a `CREATE … CLONE`.
    clone_clause: Option<String>,
    /// The column names of an `ADD COLUMN IF NOT EXISTS`.
    add_column_if_not_exists: Vec<String>,
    /// The `NAME` of a `BEGIN`.
    transaction_name: Option<String>,
    /// The statement's own text as the client sent it, when its piece held this
    /// one statement.
    ///
    /// A view's definition is reported the way it was issued — its spacing, its
    /// identifier case, its comments, and only the qualification the user wrote —
    /// and no AST rendering, and no text pass, reproduces that. Taken from the
    /// request rather than from the rewritten text, so `CREATE RECURSIVE VIEW`
    /// keeps its keyword and a decoded literal keeps its own spelling.
    issued: Option<String>,
    /// Whether the outermost query projected an unaliased expression, which
    /// `source_text` has since named: `CREATE TABLE … AS` and `CREATE VIEW` need
    /// the names and demand them.
    source_named: bool,
    /// A sequence statement read from the text instead of parsed into an AST.
    /// The placeholder statement in the parallel `statements` slot is skipped by
    /// the statement pipeline; `run_piece` executes this piece directly.
    sequence: Option<sequence::SequencePiece>,
    /// `SHOW … KEYS` parsed from the text, with the placeholder
    /// statement handled the same way as [`Self::sequence`].
    show_keys: Option<show_keys::ParsedShowKeys>,
}

impl StatementText {
    /// Whether this slot is executed from its carried state rather than its
    /// placeholder statement.
    fn is_text_command(&self) -> bool {
        self.sequence.is_some() || self.show_keys.is_some()
    }
}

pub struct ExecuteRequest<'a> {
    pub sql: &'a str,
    pub bindings: Option<&'a Value>,
    pub describe_only: bool,
    pub multi_statement_count: Option<usize>,
    pub timezone: Option<String>,
}

impl Engine {
    pub fn new(catalog: Arc<CatalogStore>) -> Self {
        Self { catalog }
    }

    pub fn catalog(&self) -> &Arc<CatalogStore> {
        &self.catalog
    }

    /// Run one statement.
    ///
    /// The future is boxed at this boundary rather than left for the caller: in
    /// a debug build this chain's state machine is ~200 KB and every caller that
    /// awaited it inline (the HTTP handler, the test harness) reserved a slot per
    /// call site on its own frame. A box makes a call site cost a pointer.
    pub fn execute<'a>(
        &'a self,
        session: &'a mut Session,
        request: ExecuteRequest<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<QueryResult, EmulatorError>> + Send + 'a>> {
        Box::pin(self.execute_inner(session, request))
    }

    async fn execute_inner(
        &self,
        session: &mut Session,
        request: ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        // An aborted transaction ignores every statement but the two that end it.
        // The check is on the first word because the statement may be one of the
        // text-level commands below, which never reach the parser.
        if session.aborted_transaction().is_some() && !txn_rewrite::ends_transaction(request.sql) {
            session.discard_aborted_transaction();
            return Err(EmulatorError::TransactionAborted);
        }
        if let Some(parsed) = stage::parse_text_command(request.sql)? {
            if request.describe_only {
                return Ok(QueryResult::empty(
                    Uuid::new_v4().to_string(),
                    StatementKind::Unknown,
                ));
            }
            // The client's own count comes first: a request holding two statements
            // while one was declared is the mismatch Snowflake reports
            // (`000008`). A file transfer is never part of a multi-statement
            // request, so an undeclared count — or `0`, the client's "any" — is one.
            let declared = match request.multi_statement_count {
                Some(count) if count > 1 => count,
                _ => 1,
            };
            check_multi_statement_count(parsed.statements, Some(declared))?;
            if parsed.statements > 1 {
                return Err(EmulatorError::Unsupported(
                    "a file transfer cannot share a request with another statement".to_string(),
                ));
            }
            return self
                .execute_text_stage_command(session, parsed.command)
                .await;
        }
        // `SHOW PARAMETERS` keeps its `LIKE` filter only in the text; a batch
        // cannot be answered correctly, so the filter's presence is checked here.
        if let Some(pattern) = show_parameters::pattern(request.sql) {
            if request.describe_only {
                return Ok(QueryResult::empty(
                    Uuid::new_v4().to_string(),
                    StatementKind::Show,
                ));
            }
            check_multi_statement_count(1, request.multi_statement_count)?;
            let result = show_parameters::result(session, pattern.as_deref());
            session.remember(&result);
            return Ok(result);
        }
        // `DESCRIBE TRANSACTION <id>` has no `sqlparser` shape. It is answered
        // from the session's own transactions; an id this session never used is
        // the error a live account gives for an id it does not know.
        if let Some(id) = txn_rewrite::describe_transaction(request.sql) {
            if request.describe_only {
                return Ok(QueryResult::empty(
                    Uuid::new_v4().to_string(),
                    StatementKind::Describe,
                ));
            }
            check_multi_statement_count(1, request.multi_statement_count)?;
            let result = self.describe_transaction(session, id)?;
            session.remember(&result);
            return Ok(result);
        }
        if select_rewrite::select_into_variable(request.sql) {
            return Err(EmulatorError::Unsupported(
                "SELECT ... INTO is only valid inside Snowflake Scripting, which this emulator \
                 does not implement"
                    .to_string(),
            ));
        }
        // `COPY INTO ... FROM (SELECT ...)` cannot go through sqlparser: the
        // parenthesised source is only understood as a stage column list, so the
        // subquery is extracted from the statement text first.
        if let Some(copy) = copy_into::parse_copy_from_query(request.sql)? {
            if request.describe_only {
                return Ok(QueryResult::empty(
                    Uuid::new_v4().to_string(),
                    StatementKind::CopyInto,
                ));
            }
            check_multi_statement_count(1, request.multi_statement_count)?;
            // This form bypasses the statement loop, so the two things the loop
            // does for a DML statement have to happen here: with AUTOCOMMIT off
            // the copy opens a transaction, and its target is staged for it.
            if !session.autocommit && !session.in_transaction() {
                session.begin_transaction(None);
            }
            self.stage_statement_targets(session, std::slice::from_ref(&copy.statement))
                .await?;
            // This path does not go through `lock_statement`, so the claim on the
            // target is taken here: with a transaction open the staging above
            // already made it (and this is reentrant), and outside one it keeps
            // another transaction from publishing under the copy. A copy only
            // appends rows, so a transaction that stages it holds nothing and the
            // commit merges — but the copy still publishes into the table, so a
            // statement outside a transaction keeps the claim for its own
            // duration.
            let registry = self.catalog.txn_registry();
            let owner = session
                .transaction()
                .map(|transaction| transaction.id)
                .unwrap_or_else(|| registry.next_statement_owner());
            let mut copy_holds = Vec::new();
            for (database, schema, table, appends) in self
                .write_targets(session, std::slice::from_ref(&copy.statement))
                .await
            {
                if appends && session.in_transaction() {
                    continue;
                }
                copy_holds.push(
                    registry
                        .hold(
                            owner,
                            session.claim_key(&database, &schema, &table).await,
                            std::time::Duration::from_secs(session.lock_timeout),
                        )
                        .await?,
                );
            }
            if let Some(timezone) = &request.timezone {
                let escaped = timezone.replace('\'', "''");
                let _ = session
                    .context
                    .sql(&format!("SET datafusion.execution.time_zone = '{escaped}'"))
                    .await;
            }
            let mut query = copy.query.clone();
            // The `(SELECT …)` source never reaches the statement loop below, so
            // its `$<name>` references are substituted here. Without this a
            // variable in the transform subquery failed as an unbound placeholder.
            variables::rewrite_statement(&mut query, &session.variables)?;
            // The COPY INTO's own FILE_FORMAT clause overrides the stage default
            // when a stage reference in the query has no format clause of its own.
            // This applies only to loads (INTO <table>): for unloads (INTO
            // <location>) FILE_FORMAT controls the output files, not how any
            // staged input is parsed.
            let format_override = match &copy.statement {
                Statement::CopyIntoSnowflake {
                    kind: CopyIntoSnowflakeKind::Table,
                    file_format,
                    ..
                } => {
                    let pairs = stage_file_format::option_pairs(file_format)?;
                    if pairs.is_empty() { None } else { Some(pairs) }
                }
                _ => None,
            };
            let stage_tables = stage_scan::attach(
                &self.catalog,
                session,
                &mut query,
                format_override.as_deref(),
            )
            .await?;
            let outcome = self
                .copy_into_from_query(
                    session,
                    copy_into::CopyFromQuery {
                        statement: copy.statement,
                        query,
                    },
                    stage_tables.names(),
                    &request,
                )
                .await;
            stage_tables.cleanup(session);
            drop(copy_holds);
            if request.timezone.is_some() {
                let escaped = session.timezone.replace('\'', "''");
                let _ = session
                    .context
                    .sql(&format!("SET datafusion.execution.time_zone = '{escaped}'"))
                    .await;
            }
            let mut result = outcome?;
            result.timezone = Some(session.timezone.clone());
            return Ok(result);
        }
        let dialect = SnowflakeDialect {};
        // `CREATE`/`DROP SEMANTIC VIEW` have no `sqlparser` grammar and are
        // handled from the statement text.
        // `CREATE`/`DROP`/`SHOW`/`DESCRIBE FUNCTION` have no `sqlparser` grammar
        // for the Snowflake dialect, so they are handled from the statement text.
        if let Some(command) = function_parse::classify(request.sql) {
            if request.describe_only {
                return Ok(QueryResult::empty(
                    Uuid::new_v4().to_string(),
                    function_kind(command),
                ));
            }
            return self
                .execute_function_command(session, command, request.sql)
                .await;
        }
        // `CREATE`/`DROP`/`SHOW`/`DESCRIBE PROCEDURE` have no `sqlparser`
        // grammar for the Snowflake dialect either.
        if let Some(command) = procedure_parse::classify(request.sql) {
            if request.describe_only {
                return Ok(QueryResult::empty(
                    Uuid::new_v4().to_string(),
                    stmt_procedure::procedure_kind(command),
                ));
            }
            return self
                .execute_procedure_command(session, command, request.sql)
                .await;
        }
        // `CREATE`/`DROP`/`SHOW FILE FORMATS` have no `sqlparser` grammar either.
        if let Some(command) = file_format::classify(request.sql) {
            if request.describe_only {
                return Ok(QueryResult::empty(
                    Uuid::new_v4().to_string(),
                    match command {
                        file_format::FileFormatCommand::Create => StatementKind::CreateFileFormat,
                        file_format::FileFormatCommand::Drop => StatementKind::DropFileFormat,
                        file_format::FileFormatCommand::Show => StatementKind::Show,
                        file_format::FileFormatCommand::Describe => StatementKind::Describe,
                        file_format::FileFormatCommand::Alter => StatementKind::Unknown,
                    },
                ));
            }
            return self
                .execute_file_format_command(session, command, request.sql)
                .await;
        }
        if !request.describe_only && semantic_view::is_create(request.sql) {
            semantic_view::create(&self.catalog, session, request.sql).await?;
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateView,
                "Semantic view successfully created.",
            ));
        }
        if !request.describe_only && semantic_view::is_drop(request.sql) {
            semantic_view::drop_view(&self.catalog, session, request.sql).await?;
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::DropView,
                "Statement executed successfully.",
            ));
        }
        // `RESAMPLE(...)` is a FROM clause sqlparser cannot parse, so it is
        // rewritten into equivalent SQL before parsing.
        let (resampled, resample_tables) = resample::rewrite(session, request.sql).await?;
        let _resample_tables =
            select_rewrite::TempTables::new(session.context.clone(), resample_tables);
        // Escape decoding comes first: the later passes match SQL text, and a
        // literal's contents must not look like syntax to them. Inline stage
        // options are comma-filled before parsing, and `sqlparser` has no
        // `CREATE TRANSIENT SCHEMA`, so the keyword is blanked out and the
        // intent is handed to the engine. The date/time normalisations
        // (`DATE_PART(part FROM …)`, timezone literals) and the quoting of a
        // name that is also a syntax word (`identifier`, `trim`, `top`,
        // `interval`) run last and are text-preserving.
        let decoded = str_lex::decode_literals(&resampled);
        // `FILTER`/`TRANSFORM`/`REDUCE` become calls to a registered lambda function:
        // the planner cannot evaluate a body whose variable is an array element.
        let decoded = lambda::rewrite_sql(session, &decoded).await?;
        // `MERGE … THEN UPDATE ALL BY NAME` has no `sqlparser` grammar; the
        // marker it becomes is expanded once the merge's relations are known.
        let decoded = merge::rewrite_all_by_name(&decoded).unwrap_or(decoded);
        let normalized_sql =
            normalize_statement_sql(&stage_file_format::normalize_file_format_arrow(
                &stage_file_format::normalize_inline_options(
                    &select_rewrite::strip_limit_from_clause(&decoded),
                ),
            ));
        let (normalized, transient_schemas) =
            transient_rewrite::strip_transient_schema(&normalized_sql);
        // `ALTER TABLE … ADD COLUMN IF NOT EXISTS` and Snowflake's `SET`/`UNSET`
        // property clauses are not in `sqlparser`'s grammar, so the exact
        // spellings are rewritten per statement. Two statements have no shape in
        // `sqlparser` at all — conditional overwrite (`INSERT OVERWRITE …
        // DELETING WHERE`) and the multi-table insert — so the request is taken
        // one statement at a time: each piece is either expanded by
        // `dml_rewrite` into the statements that have the documented semantics, or
        // parsed normally. Parsing the whole text at once and rewriting only its
        // first statement would drop the rest.
        let pieces = dml_rewrite::statement_texts(&normalized);
        // The same split of the text as the client sent it, for the statements
        // that have to report their own text (a view's definition). The text
        // passes above rewrite a statement in place, so the two lists line up
        // statement for statement; a count that disagrees means a pass added or
        // merged a statement, and then no statement is given its own text.
        let sent = dml_rewrite::statement_texts(request.sql);
        let sent = (sent.len() == pieces.len()).then_some(sent);
        let mut statements: Vec<Statement> = Vec::new();
        // Per statement, aligned with `statements`: what the statement text says
        // and the AST does not (see [`StatementText`]).
        let mut texts: Vec<StatementText> = Vec::new();
        // One entry per request statement: the range of generated statements and
        // whether they came from a multi-table insert.
        let mut piece_ranges: Vec<(usize, usize, Option<dml_rewrite::SplitKind>)> = Vec::new();
        for (piece_index, piece) in pieces.iter().enumerate() {
            let start = statements.len();
            // The text as written, before the parse fixes below: `CREATE RECURSIVE
            // VIEW` loses its keyword there, and the flag has to be recovered.
            let written = piece.clone();
            // `CREATE`/`DROP`/`SHOW`/`ALTER`/`DESCRIBE SEQUENCE` are read from the
            // statement text: the grammar lacks Snowflake's clauses and
            // `sqlparser` has no `SHOW SEQUENCES` node. This runs per piece, so a
            // sequence statement also works mid-request and in a transaction.
            if let Some(command) = sequence::classify(piece) {
                let sql = sent
                    .as_ref()
                    .and_then(|sent| sent.get(piece_index))
                    .cloned()
                    .unwrap_or_else(|| piece.clone());
                statements.push(Statement::ShowVariable {
                    variable: vec![Ident::new("SEQUENCE")],
                });
                texts.push(StatementText {
                    sequence: Some(sequence::SequencePiece { command, sql }),
                    ..Default::default()
                });
                piece_ranges.push((start, statements.len(), None));
                continue;
            }
            // `UNSET <variable>` has no `sqlparser` grammar (Snowflake's `UNSET`
            // drops a session variable, Postgres' resets a parameter), so it is
            // recognised from the statement text and becomes the engine-internal
            // "`SET` without a value" form.
            if let Some(names) = variables::parse_unset(piece)? {
                for name in names {
                    statements.push(variables::unset_statement(&name));
                    texts.push(StatementText::default());
                }
                piece_ranges.push((start, statements.len(), None));
                continue;
            }
            // `SHOW … KEYS` has no AST node and its `IN` scope names a table or
            // namespace, which a `ShowVariable` placeholder cannot carry, so the
            // whole clause is read from the text.
            if let Some(parsed) = show_keys::parse_show_keys(piece)? {
                statements.push(Statement::ShowVariable {
                    variable: vec![Ident::new("KEYS")],
                });
                texts.push(StatementText {
                    show_keys: Some(parsed),
                    ..Default::default()
                });
                piece_ranges.push((start, statements.len(), None));
                continue;
            }
            // `SHOW STAGES … LIKE` has no AST node: the dialect parses it as
            // `SHOW VARIABLE STAGES` and drops the pattern, so it is read from the
            // text too.
            if let Some(pattern) = parse_show_warehouses(piece)? {
                let mut variable = vec![Ident::new("WAREHOUSES")];
                if let Some(pattern) = pattern {
                    variable.push(Ident::new(format!("{SHOW_LIKE_MARKER}{pattern}")));
                }
                statements.push(Statement::ShowVariable { variable });
                texts.push(StatementText::default());
                piece_ranges.push((start, statements.len(), None));
                continue;
            }
            if let Some(pattern) = parse_show_stages(piece)? {
                statements.push(show_stages_statement(pattern));
                texts.push(StatementText::default());
                piece_ranges.push((start, statements.len(), None));
                continue;
            }
            // `SHOW VARIABLES LIKE '<pattern>'` is only in `sqlparser` for MySQL,
            // so the filter is read from the text and the statement is built.
            if let Some(pattern) = variables::parse_show_variables(piece)? {
                statements.push(variables::show_variables_statement(pattern));
                texts.push(StatementText::default());
                piece_ranges.push((start, statements.len(), None));
                continue;
            }
            // `SHOW DATABASES … WITH PRIVILEGES <p>` has no `sqlparser` grammar:
            // the clause is trailing, and it filters rows by grants the emulator
            // does not model, so it is cut from the text and the rest parses as
            // the statement it is.
            let piece = match stmt_show::strip_show_with_privileges(piece)? {
                Some(stripped) => stripped,
                None => piece.clone(),
            };
            let (piece, names) = match ddl_rewrite::rewrite_alter_add_column_if_not_exists(&piece) {
                Some((rewritten, names)) => (rewritten, names),
                None => (piece.clone(), Vec::new()),
            };
            let piece = ddl_rewrite::rewrite_alter_set(&piece).unwrap_or(piece);
            // `BEGIN … NAME <name>`: the clause is not part of the statement that
            // runs, and a name Snowflake would reject is rejected here. A named
            // `BEGIN` is never split, so the name belongs to the piece.
            let (piece, transaction_name) = match txn_rewrite::strip_transaction_name(&piece)? {
                Some(named) => (named.sql, Some(named.name)),
                None => (piece, None),
            };
            if let Some(split) = dml_rewrite::split(&piece)? {
                let kind = Some(split.kind);
                statements.extend(split.statements);
                texts.resize(statements.len(), StatementText::default());
                piece_ranges.push((start, statements.len(), kind));
                continue;
            }
            // `DESCRIBE VIEW <name>` has no `sqlparser` grammar; it describes the
            // same object `DESCRIBE TABLE` does.
            let piece = ddl_rewrite::rewrite_describe_view(&piece).unwrap_or(piece);
            // `CREATE RECURSIVE VIEW` has no `sqlparser` grammar either; it is
            // rewritten into the self-referencing CTE it stands for.
            let piece = ddl_rewrite::rewrite_create_recursive_view(&piece).unwrap_or(piece);
            // The text each statement was parsed from: its spans point into it, so
            // it is also what a projection's own text is read back from.
            let mut source = std::borrow::Cow::Borrowed(piece.as_str());
            let parsed = match Parser::parse_sql(&dialect, &piece) {
                Ok(parsed) => parsed,
                Err(original) => {
                    if let Some(rewritten) = sql_text::rewrite_qualified_hash_wildcards(&piece) {
                        let mut parsed = Parser::parse_sql(&dialect, &rewritten.sql)
                            .map_err(|_| EmulatorError::Parser(original))?;
                        sql_text::attach_qualified_hash_wildcards(
                            &mut parsed,
                            &rewritten.qualifiers,
                        );
                        parsed
                    } else {
                        match ddl_rewrite::rewrite_names_only_ctas(&piece) {
                            // `CREATE TABLE t (a, b) AS SELECT ...` has no column types; the
                            // rewrite adds a placeholder type so the statement can be parsed.
                            Some(rewritten) => {
                                let parsed = Parser::parse_sql(&dialect, &rewritten)
                                    .map_err(|_| EmulatorError::Parser(original))?;
                                source = std::borrow::Cow::Owned(rewritten);
                                parsed
                            }
                            None => return Err(EmulatorError::Parser(original)),
                        }
                    }
                }
            };
            // `sqlparser` drops `OR ALTER` and the optional `AT|BEFORE (...)` of
            // `CLONE`, so both are recovered from the statement text.
            let count = parsed.len();
            let flags = ddl_rewrite::create_or_alter_flags(&piece, count).unwrap_or_default();
            // `sqlparser` has no grammar for `CREATE RECURSIVE VIEW`, so the
            // keyword is dropped before parsing and recovered here from the text.
            let recursive =
                ddl_rewrite::create_recursive_view_flags(&written, count).unwrap_or_default();
            let clones = ddl_rewrite::clone_time_travel_clauses(&piece, count).unwrap_or_default();
            for (index, mut statement) in parsed.into_iter().enumerate() {
                // The column name Snowflake reports for an unaliased expression is
                // its source text, which only the token stream still has.
                let source_named = source_text::name_from_source(&source, &mut statement);
                texts.push(StatementText {
                    source_named,
                    issued: if count == 1 {
                        sent.as_ref()
                            .and_then(|sent| sent.get(piece_index).cloned())
                    } else {
                        None
                    },
                    or_alter: flags.get(index).copied().unwrap_or(false),
                    recursive_view: recursive.get(index).copied().unwrap_or(false),
                    clone_clause: clones.get(index).cloned().flatten(),
                    add_column_if_not_exists: names.get(index).cloned().unwrap_or_default(),
                    transaction_name: if index == 0 {
                        transaction_name.clone()
                    } else {
                        None
                    },
                    sequence: None,
                    show_keys: None,
                });
                statements.push(statement);
            }
            piece_ranges.push((start, statements.len(), None));
        }
        // The per-statement rewrites (session variables, then the numeric syntax
        // DataFusion cannot plan) run in `run_piece`, one statement at a time: a
        // variable can be defined by an earlier statement of the same request
        // (`SET a = 1; SELECT $a`), so both passes have to happen just before the
        // statement runs and not once for the whole request.
        if statements.is_empty() {
            return Ok(QueryResult::empty(
                Uuid::new_v4().to_string(),
                StatementKind::Unknown,
            ));
        }
        // The count the client sets refers to the statements it sent, not to the
        // ones a rewrite produced.
        check_multi_statement_count(pieces.len(), request.multi_statement_count)?;

        if let Some(timezone) = &request.timezone {
            let escaped = timezone.replace('\'', "''");
            let _ = session
                .context
                .sql(&format!("SET datafusion.execution.time_zone = '{escaped}'"))
                .await;
        }

        let mut results: Vec<QueryResult> = Vec::with_capacity(statements.len());
        for (start, end, kind) in piece_ranges.iter().copied() {
            let piece = &statements[start..end];
            let ends_transaction = piece.iter().all(|statement| {
                matches!(
                    statement,
                    Statement::Commit { .. } | Statement::Rollback { .. }
                )
            });
            if !request.describe_only {
                // Only the statements that end it are allowed while aborted; the
                // request's first statement was checked before parsing, this
                // covers the rest of a batch.
                if session.aborted_transaction().is_some() && !ends_transaction {
                    session.discard_aborted_transaction();
                    return Err(EmulatorError::TransactionAborted);
                }
                // With AUTOCOMMIT off, the first DML statement opens a
                // transaction even if the statement then fails, and it stays open
                // until a COMMIT/ROLLBACK, the end of the session, or a DDL
                // statement commits it.
                if !session.autocommit && !session.in_transaction() && opens_transaction(piece) {
                    session.begin_transaction(None);
                }
            }
            if !request.describe_only && session.in_transaction() {
                // A DDL statement commits the open transaction before it runs.
                // The set of statements that do this is measured, not guessed:
                // see `commits_transaction`.
                if self
                    .commits_transaction(session, &statements[start..end])
                    .await?
                {
                    session.commit_transaction().await?;
                }
                // A DML statement writes to a copy of every table it targets, so
                // the copy has to exist before the statement is planned.
                self.stage_statement_targets(session, &statements[start..end])
                    .await?;
            }
            // A rewritten statement can touch several tables or commit more than
            // once, so the versions of its targets are captured first: a failure
            // that cannot be avoided (a writer error between two commits) is
            // undone by restoring them.
            let rewritten = matches!(
                kind,
                Some(
                    dml_rewrite::SplitKind::ConditionalOverwrite
                        | dml_rewrite::SplitKind::MultiTableInsert
                )
            );
            let captured = if rewritten && !request.describe_only {
                self.capture_versions(session, &statements[start..end])
                    .await
            } else {
                Vec::new()
            };
            // Boxed: the per-statement future is large in debug builds, and this
            // chain already holds the parsed statement set.
            let outcome = Box::pin(self.run_piece(
                session,
                &mut statements[start..end],
                &texts[start..end],
                &request,
                &transient_schemas,
                kind,
            ))
            .await;
            match outcome {
                Ok(piece_results) => results.extend(piece_results),
                Err(error) => {
                    let undo = self.restore_versions(session, &captured).await;
                    // `TRANSACTION_ABORT_ON_ERROR`: the whole transaction goes,
                    // not just the statement. A `COMMIT`/`ROLLBACK` that failed
                    // is not what the parameter is about.
                    if session.transaction_abort_on_error
                        && session.in_transaction()
                        && !ends_transaction
                    {
                        session.abort_transaction();
                    }
                    return Err(with_undo_failure(error, undo));
                }
            }
        }
        if request.timezone.is_some() {
            let escaped = session.timezone.replace('\'', "''");
            let _ = session
                .context
                .sql(&format!("SET datafusion.execution.time_zone = '{escaped}'"))
                .await;
        }
        // A multi-table insert reports one total, because the number of columns
        // Snowflake returns for it is not documented. Only the inserted rows
        // count: the `TRUNCATE`s of `OVERWRITE` are their own statements and
        // would each contribute a row.
        let multi_total = piece_ranges
            .last()
            .copied()
            .filter(|(_, _, kind)| *kind == Some(dml_rewrite::SplitKind::MultiTableInsert))
            .map(|(start, end, _)| {
                statements[start..end]
                    .iter()
                    .zip(results[start..end].iter())
                    .filter(|(statement, _)| matches!(statement, Statement::Insert(_)))
                    .map(|(_, result)| result.dml_first_count())
                    .sum::<u64>()
            });
        let mut last = results.pop().expect("at least one statement was parsed");
        if let Some(total) = multi_total {
            last = QueryResult::dml(
                Uuid::new_v4().to_string(),
                StatementKind::Insert,
                vec![total],
            );
        }
        last.timezone = Some(session.timezone.clone());
        if !request.describe_only {
            session.remember(&last);
        }
        if !request.describe_only {
            self.after_write(session, &statements).await;
        }
        last.date_time = Some(session.date_time.clone());
        Ok(last)
    }

    async fn run_statement(
        &self,
        session: &mut Session,
        statement: &mut Statement,
        request: &ExecuteRequest<'_>,
        transient_schemas: &std::collections::HashSet<String>,
        text: &StatementText,
    ) -> Result<QueryResult, EmulatorError> {
        if text.or_alter
            && !request.describe_only
            && let Statement::CreateTable(create) = statement
        {
            return self.create_or_alter_table(session, create, request).await;
        }
        // `@stage` references become temporary tables that must disappear again
        // once the statement is done.
        let stage_tables = stage_scan::attach(&self.catalog, session, statement, None).await?;
        // Boxed: the statement planner's future is large in debug builds and the
        // chain already holds the parsed statement set.
        let outcome =
            Box::pin(self.execute_statement(session, statement, request, transient_schemas, text))
                .await;
        stage_tables.cleanup(session);
        outcome
    }

    /// Run the statements of one request statement, including the ordering and
    /// validation a rewrite needs.
    async fn run_piece(
        &self,
        session: &mut Session,
        statements: &mut [Statement],
        texts: &[StatementText],
        request: &ExecuteRequest<'_>,
        transient_schemas: &std::collections::HashSet<String>,
        kind: Option<dml_rewrite::SplitKind>,
    ) -> Result<Vec<QueryResult>, EmulatorError> {
        let mut results = Vec::with_capacity(statements.len());
        // A reference has to carry the stored spelling of the object it names:
        // an unquoted identifier is upper-cased and a quoted one is exact, so a
        // statement that spells an existing object another way is refused rather
        // than silently resolved (`casing::validate`). It runs here, on the
        // statement as written, because the rewrites below quote and rename what
        // the user wrote — and it is skipped for a statement the engine generated
        // itself, which quotes storage keys on purpose (`ALTER TABLE`'s rebuild
        // copies into `"db"."schema"."key"`).
        if !internal_execution() {
            for (index, statement) in statements.iter().enumerate() {
                if texts.get(index).is_some_and(StatementText::is_text_command) {
                    continue;
                }
                casing::validate(session, statement).await?;
            }
            // Two objects whose names fold onto one key are told apart by the
            // spelling, which the planner cannot see: a relation whose spelling
            // reaches a collision key is pointed at that key here, before any
            // rewrite mints SQL from it.
            for (index, statement) in statements.iter_mut().enumerate() {
                if texts.get(index).is_some_and(StatementText::is_text_command) {
                    continue;
                }
                casing::rewrite_colliding_relations(session, statement);
            }
            // A column reference carries the spelling its column was created
            // under, and the plan names the column by its key: the resolver
            // points a reference at that key and refuses a spelling that reaches
            // none (`casing::resolve_column_spellings`).
            for (index, statement) in statements.iter_mut().enumerate() {
                if texts.get(index).is_some_and(StatementText::is_text_command) {
                    continue;
                }
                casing::resolve_column_spellings(session, statement).await?;
            }
        }
        // Every column name a plan reads is its lower-cased key. `DELETE`'s
        // predicate, `MERGE`'s clauses and an `UPDATE … FROM` source are planned
        // before `execute_query` applies the same fold, and each names a column
        // the way the table stores it (`sql-reference/identifiers-syntax`), so a
        // quoted spelling the text pass produced never reaches them. DDL is left
        // alone: a quoted object name is reported as written.
        for (index, statement) in statements.iter_mut().enumerate() {
            if texts.get(index).is_some_and(StatementText::is_text_command) {
                continue;
            }
            if matches!(
                statement,
                Statement::Insert(_)
                    | Statement::Update(_)
                    | Statement::Delete(_)
                    | Statement::Merge { .. }
            ) {
                crate::model::ident::lowercase_quoted_identifiers(statement);
            }
        }
        if kind == Some(dml_rewrite::SplitKind::ConditionalOverwrite)
            && !request.describe_only
            && let Some((delete, insert)) = self
                .run_conditional_overwrite(session, statements, request, transient_schemas)
                .await?
        {
            results.push(delete);
            results.push(insert);
            return Ok(results);
        }
        // A multi-table insert commits one target at a time, so every clause's
        // values are evaluated before the first one writes: a value a rule
        // rejects then leaves every target untouched. The shared source is
        // evaluated once per clause for this.
        if kind == Some(dml_rewrite::SplitKind::MultiTableInsert) && !request.describe_only {
            for statement in statements.iter() {
                if let Statement::Insert(insert) = statement {
                    Box::pin(self.validate_insert(session, insert, request)).await?;
                }
            }
        }
        for (offset, statement) in statements.iter_mut().enumerate() {
            let default_text = StatementText::default();
            let text = texts.get(offset).unwrap_or(&default_text);
            if let Some(piece) = &text.sequence {
                let result = if request.describe_only {
                    QueryResult::empty(
                        Uuid::new_v4().to_string(),
                        sequence::statement_kind(piece.command),
                    )
                } else {
                    self.execute_sequence_command(session, piece.command, &piece.sql)
                        .await?
                };
                results.push(result);
                continue;
            }
            if let Some(parsed) = &text.show_keys {
                let result = if request.describe_only {
                    QueryResult::empty(Uuid::new_v4().to_string(), StatementKind::Show)
                } else {
                    self.show_keys(session, parsed).await?
                };
                results.push(result);
                continue;
            }
            // `$<name>` becomes its value here, not once for the whole request: a
            // `SET` earlier in the same request has to be visible to the
            // statements that follow it, exactly as it would be in two requests.
            variables::rewrite_statement(statement, &session.variables)?;
            // Context-free numeric syntax DataFusion cannot plan: `NUMBER(p,s)`
            // cast targets, exponent literals, temporal cast targets, the numeric
            // operators and the functions the planner has no signature for. Runs
            // after the substitution, so a value the substitution inserts (a
            // `TIMESTAMP_NTZ` cast, for example) is normalised like a written one.
            num_rewrite::rewrite_statement(statement)?;
            // Cast-target parameter bounds are compile errors even for an
            // untyped NULL, before `tz_rewrite`/`dt_rewrite` turn the cast into
            // a function call.
            cast_rewrite::validate_statement(statement)?;
            let _locks = if request.describe_only {
                TableLocks::None
            } else {
                self.lock_statement(session, statement, text.or_alter)
                    .await?
            };
            let result =
                Box::pin(self.run_statement(session, statement, request, transient_schemas, text))
                    .await?;
            results.push(result);
        }
        Ok(results)
    }

    async fn require_database(&self, database: &str) -> Result<(), EmulatorError> {
        let exists = self
            .catalog
            .database_names()
            .await
            .iter()
            .any(|name| name.eq_ignore_ascii_case(database));
        if exists {
            return Ok(());
        }
        Err(EmulatorError::ObjectNotFound(database.to_uppercase()))
    }

    async fn require_schema(&self, database: &str, schema: &str) -> Result<(), EmulatorError> {
        let exists = self
            .catalog
            .schema_names(database)
            .await
            .iter()
            .any(|name| name.eq_ignore_ascii_case(schema));
        if exists {
            return Ok(());
        }
        Err(EmulatorError::ObjectNotFound(format!(
            "{}.{}",
            database.to_uppercase(),
            schema.to_uppercase()
        )))
    }
}

/// Session state the date/time rewriter needs: the zone for `TIMESTAMP_LTZ`
/// wallclocks, the `TIMESTAMP` mapping, and the two week parameters.
fn dt_context(session: &Session) -> dt_rewrite::DtContext {
    dt_rewrite::DtContext {
        date_time: session.date_time.clone(),
        session_timezone: session
            .timezone
            .parse::<chrono_tz::Tz>()
            .unwrap_or(chrono_tz::UTC),
        timestamp_type_mapping: session.timestamp_type_mapping,
        week_start: session.week_start,
        week_of_year_policy: session.week_of_year_policy,
    }
}

fn tz_context(session: &Session) -> tz_rewrite::TzContext {
    let timezone = session
        .timezone
        .parse::<chrono_tz::Tz>()
        .unwrap_or(chrono_tz::UTC);
    let mut context = tz_rewrite::TzContext::empty(timezone);
    context.dt = dt_context(session);
    context
}

fn declared_column(
    column: &ColumnDef,
    timestamp_mapping: TimestampTypeMapping,
) -> Result<DeclaredColumn, EmulatorError> {
    let inferred = is_inferred_type(&column.data_type);
    let snowflake_type = if inferred {
        // Placeholder from a `CREATE TABLE t (a, b) AS SELECT ...` column list;
        // the real type comes from the query.
        SnowflakeType::Integer
    } else {
        SnowflakeType::from_sql_with_mapping(&column.data_type, timestamp_mapping)?
    };
    let mut declared = DeclaredColumn::new(column.name.value.to_lowercase(), snowflake_type);
    declared.inferred_type = inferred;
    declared.display = Some(crate::model::ident::display_ident(&column.name));
    for option in &column.options {
        apply_column_option(&mut declared, &option.option)?;
    }
    check_default_and_identity(&declared)?;
    if declared.identity.is_some()
        && !matches!(
            declared.snowflake_type,
            // `create-table`: "can be used only for columns with numeric data
            // types, such as NUMBER, INT, FLOAT".
            SnowflakeType::Integer | SnowflakeType::Number { .. } | SnowflakeType::Float
        )
    {
        return Err(EmulatorError::Compile {
            code: "002261",
            sql_state: "0A000",
            message: format!(
                "Autoincrement/Identity is not supported on non-numeric column '{} {}'.",
                declared.display_name(),
                declared.snowflake_type.sql_type()
            ),
        });
    }
    Ok(declared)
}

/// Tables a statement writes to, as the transaction staging needs them.
///
/// `statement_targets` covers what a rewrite can commit more than once; a
/// transaction has to stage the target of every DML statement, including the
/// single-commit ones.
fn statement_write_targets(statement: &Statement) -> Vec<ObjectName> {
    match statement {
        Statement::Update(update) => match &update.table.relation {
            TableFactor::Table { name, .. } => vec![name.clone()],
            _ => Vec::new(),
        },
        Statement::Merge(merge) => match &merge.table {
            TableFactor::Table { name, .. } => vec![name.clone()],
            _ => Vec::new(),
        },
        Statement::CopyIntoSnowflake { kind, into, .. } => match kind {
            CopyIntoSnowflakeKind::Table => vec![into.clone()],
            _ => Vec::new(),
        },
        other => statement_targets(other),
    }
}

fn statement_targets(statement: &Statement) -> Vec<ObjectName> {
    use datafusion::sql::sqlparser::ast::{FromTable, TableFactor, TableObject};
    match statement {
        Statement::Insert(insert) => match &insert.table {
            TableObject::TableName(name) => vec![name.clone()],
            _ => Vec::new(),
        },
        Statement::Truncate(truncate) => truncate
            .table_names
            .iter()
            .map(|table| table.name.clone())
            .collect(),
        Statement::Delete(delete) => {
            let tables = match &delete.from {
                FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
            };
            tables
                .iter()
                .filter_map(|table| match &table.relation {
                    TableFactor::Table { name, .. } => Some(name.clone()),
                    _ => None,
                })
                .collect()
        }
        _ => Vec::new(),
    }
}

/// Table-level DDL metadata, including the clauses the emulator cannot honour.
fn table_properties(
    create: &datafusion::sql::sqlparser::ast::CreateTable,
) -> Result<TableProperties, EmulatorError> {
    if create.external || create.snapshot || create.dynamic {
        return Err(EmulatorError::Unsupported(format!(
            "CREATE {}TABLE is not implemented",
            if create.external { "EXTERNAL " } else { "" }
        )));
    }
    if create.iceberg
        || create.external_volume.is_some()
        || create.base_location.is_some()
        || create.catalog.is_some()
        || create.storage_serialization_policy.is_some()
    {
        return Err(EmulatorError::Unsupported(
            "Iceberg tables are not implemented".to_string(),
        ));
    }
    if create.with_row_access_policy.is_some() {
        return Err(EmulatorError::Unsupported(
            "ROW ACCESS POLICY is not implemented".to_string(),
        ));
    }
    if create.with_tags.is_some() {
        return Err(EmulatorError::Unsupported(
            "object tags are not implemented".to_string(),
        ));
    }
    if create.with_aggregation_policy.is_some() || create.with_storage_lifecycle_policy.is_some() {
        return Err(EmulatorError::Unsupported(
            "table policies (aggregation/storage lifecycle) are not implemented".to_string(),
        ));
    }
    if create.copy_grants {
        return Err(EmulatorError::Unsupported(
            "COPY GRANTS is not implemented: the emulator has no privilege model".to_string(),
        ));
    }

    let cluster_by = create
        .cluster_by
        .as_ref()
        .map(|cluster| match cluster {
            datafusion::sql::sqlparser::ast::WrappedCollection::NoWrapping(items)
            | datafusion::sql::sqlparser::ast::WrappedCollection::Parentheses(items) => items
                .iter()
                .map(|expr| expr.to_string())
                .collect::<Vec<_>>(),
        })
        .unwrap_or_default();
    let properties = TableProperties {
        display_name: Some(crate::model::ident::display_object_last(&create.name)),
        kind: if create.temporary || create.volatile || create.global.is_some() {
            TableKind::Temporary
        } else if create.transient {
            TableKind::Transient
        } else {
            TableKind::Permanent
        },
        comment: table_comment(create),
        cluster_by,
        data_retention_time_in_days: create.data_retention_time_in_days,
        max_data_extension_time_in_days: create.max_data_extension_time_in_days,
        change_tracking: create.change_tracking,
        default_ddl_collation: create.default_ddl_collation.clone(),
        enable_schema_evolution: create.enable_schema_evolution,
        constraints: Vec::new(),
    };
    Ok(properties)
}

fn sql_value_string(value: &SqlValue) -> String {
    match value {
        SqlValue::SingleQuotedString(value)
        | SqlValue::DoubleQuotedString(value)
        | SqlValue::Placeholder(value) => value.clone(),
        other => other.to_string(),
    }
}

fn string_result(kind: StatementKind, names: &[&str], rows: Vec<Vec<String>>) -> QueryResult {
    nullable_string_result(
        kind,
        names,
        rows.into_iter()
            .map(|row| row.into_iter().map(Some).collect())
            .collect(),
    )
}

/// A metadata result whose cells can be SQL NULL.
///
/// `DESCRIBE TABLE` prints `NULL` for a field a column does not have —
/// `default`, `check`, `expression`, `comment`, `policy name`, `privacy domain`,
/// `schema evolution record` (`sql-reference/sql/desc-table`, example output) —
/// while the other metadata results print blank cells for the same idea (a
/// `DESC STAGE` `property_default`, for one). A driver distinguishes `None` from
/// `""`, so the two are not interchangeable.
fn nullable_string_result(
    kind: StatementKind,
    names: &[&str],
    rows: Vec<Vec<Option<String>>>,
) -> QueryResult {
    let fields = names
        .iter()
        .map(|name| Field::new(*name, DataType::Utf8, true))
        .collect::<Vec<_>>();
    let arrays = names
        .iter()
        .enumerate()
        .map(|(index, _)| {
            let values = rows
                .iter()
                .map(|row| row.get(index).cloned().flatten())
                .collect::<Vec<Option<String>>>();
            Arc::new(StringArray::from(values)) as ArrayRef
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).expect("string result batch is valid");
    let columns = names
        .iter()
        .map(|name| ResultColumn::from_arrow_verbatim(name, &DataType::Utf8, true))
        .collect();
    QueryResult::new(Uuid::new_v4().to_string(), kind, columns, vec![batch])
}

/// The one-row `status` result every TCL statement answers with.
fn tcl_result(kind: StatementKind) -> QueryResult {
    QueryResult::status(
        Uuid::new_v4().to_string(),
        kind,
        "Statement executed successfully.",
    )
}

/// One row of `SHOW TRANSACTIONS` / `DESCRIBE TRANSACTION`.
struct TransactionReport {
    id: i64,
    user: String,
    session: i64,
    name: String,
    started_on: chrono::DateTime<chrono::Utc>,
    state: &'static str,
    /// `DESCRIBE TRANSACTION` only: `SHOW TRANSACTIONS` does not report it.
    ended_on: Option<chrono::DateTime<chrono::Utc>>,
}

impl TransactionReport {
    fn of(record: &TransactionRecord) -> Self {
        Self {
            id: record.id,
            user: record.user.clone(),
            session: record.session as i64,
            name: record.name.clone(),
            started_on: record.started_on,
            state: record.state().as_str(),
            ended_on: record.ended_on(),
        }
    }
}

/// `SHOW TRANSACTIONS` (`sql-reference/sql/show-transactions`).
///
/// A live account lists every session of the calling user, not just the one the
/// statement runs in, so this reads the shared registry. The columns are the live
/// column set, sent even with no rows: a client reads `cursor.description` before
/// it fetches, and an empty `SHOW` with no columns breaks it.
/// A clause the statement does not document, named as the user wrote it.
fn undocumented_show_clause(what: &str, variable: &[Ident]) -> EmulatorError {
    let clause = variable
        .iter()
        .skip(1)
        .map(|ident| ident.value.clone())
        .collect::<Vec<_>>()
        .join(" ");
    EmulatorError::Unsupported(format!("SHOW {what} {clause} is not documented"))
}

/// `SHOW WAREHOUSES`: the emulator's one configured warehouse.
///
/// There is no warehouse model (no sizing, no lifecycle, no query accounting), so
/// the row reports the session's warehouse in the documented 34 columns with the
/// values a freshly created X-SMALL single-cluster warehouse has, and leaves the
/// lifecycle timestamps empty rather than inventing them.
fn show_warehouses(session: &Session, pattern: Option<&str>) -> QueryResult {
    let mut rows = Vec::new();
    if keeps_name(pattern, &session.warehouse) {
        rows.push(vec![
            session.warehouse.clone(), // name
            "STARTED".to_string(),     // state
            "STANDARD".to_string(),    // type
            "X-SMALL".to_string(),     // size
            "1".to_string(),           // min_cluster_count
            "1".to_string(),           // max_cluster_count
            "1".to_string(),           // started_clusters
            "0".to_string(),           // running
            "0".to_string(),           // queued
            "Y".to_string(),           // is_default
            "Y".to_string(),           // is_current
            "600".to_string(),         // auto_suspend
            "true".to_string(),        // auto_resume
            "Y".to_string(),           // available
            "N".to_string(),           // provisioning
            "N".to_string(),           // quiescing
            "0".to_string(),           // other
            String::new(),             // created_on (no lifecycle is modelled)
            String::new(),             // resumed_on
            String::new(),             // updated_on
            "EMULATOR_USER".to_string(),
            String::new(),          // comment
            "N".to_string(),        // enable_query_acceleration
            "8".to_string(),        // query_acceleration_max_scale_factor
            String::new(),          // resource_monitor
            "0".to_string(),        // actives
            "0".to_string(),        // pendings
            "0".to_string(),        // failed
            "0".to_string(),        // suspended
            String::new(),          // uuid
            "STANDARD".to_string(), // scaling_policy
            "ROLE".to_string(),     // owner_role_type
            String::new(),          // resource_constraint
            String::new(),          // generation
        ]);
    }
    string_result(
        StatementKind::Show,
        &[
            "name",
            "state",
            "type",
            "size",
            "min_cluster_count",
            "max_cluster_count",
            "started_clusters",
            "running",
            "queued",
            "is_default",
            "is_current",
            "auto_suspend",
            "auto_resume",
            "available",
            "provisioning",
            "quiescing",
            "other",
            "created_on",
            "resumed_on",
            "updated_on",
            "owner",
            "comment",
            "enable_query_acceleration",
            "query_acceleration_max_scale_factor",
            "resource_monitor",
            "actives",
            "pendings",
            "failed",
            "suspended",
            "uuid",
            "scaling_policy",
            "owner_role_type",
            "resource_constraint",
            "generation",
        ],
        rows,
    )
}

fn show_transactions(session: &Session) -> QueryResult {
    let reports: Vec<TransactionReport> = session
        .catalog_store()
        .txn_registry()
        .open()
        .iter()
        .filter(|record| record.user == session.user)
        .map(|record| TransactionReport::of(record))
        .collect();
    transaction_report(StatementKind::Show, &reports, false)
}

/// One `SHOW TRANSACTIONS`/`DESCRIBE TRANSACTION` result.
///
/// The two statements share every column but the last: `SHOW` reports the
/// transaction's `scope`, `DESCRIBE` reports when it ended. Both shapes are a
/// live account's.
fn transaction_report(
    kind: StatementKind,
    reports: &[TransactionReport],
    with_ended_on: bool,
) -> QueryResult {
    use datafusion::arrow::array::Int64Array;

    let mut columns = vec![
        ResultColumn::from_arrow_verbatim("id", &DataType::Int64, true),
        ResultColumn::from_arrow_verbatim("user", &DataType::Utf8, true),
        ResultColumn::from_arrow_verbatim("session", &DataType::Int64, true),
        ResultColumn::from_arrow_verbatim("name", &DataType::Utf8, true),
        transaction_timestamp_column("started_on"),
        ResultColumn::from_arrow_verbatim("state", &DataType::Utf8, true),
    ];
    let mut arrays: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(
            reports.iter().map(|report| report.id),
        )),
        Arc::new(StringArray::from_iter_values(
            reports.iter().map(|report| report.user.as_str()),
        )),
        Arc::new(Int64Array::from_iter_values(
            reports.iter().map(|report| report.session),
        )),
        Arc::new(StringArray::from_iter_values(
            reports.iter().map(|report| report.name.as_str()),
        )),
        Arc::new(transaction_timestamp_array(
            reports.iter().map(|report| Some(report.started_on)),
        )),
        Arc::new(StringArray::from_iter_values(
            reports.iter().map(|report| report.state),
        )),
    ];
    if with_ended_on {
        columns.push(transaction_timestamp_column("ended_on"));
        arrays.push(Arc::new(transaction_timestamp_array(
            reports.iter().map(|report| report.ended_on),
        )));
    } else {
        columns.push(ResultColumn::from_arrow_verbatim(
            "scope",
            &DataType::Int64,
            true,
        ));
        // `scope` is 0 for an ordinary transaction on a live account.
        arrays.push(Arc::new(Int64Array::from_iter_values(
            reports.iter().map(|_| 0i64),
        )));
    }
    let fields = columns
        .iter()
        .zip(arrays.iter())
        .map(|(column, array)| Field::new(&column.name, array.data_type().clone(), true))
        .collect::<Vec<_>>();
    let batches = if reports.is_empty() {
        // An empty report keeps its columns and sends no batch, the way an
        // empty `SHOW TABLES` does.
        Vec::new()
    } else {
        vec![
            RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
                .expect("transaction report batch is valid"),
        ]
    };
    QueryResult::new(Uuid::new_v4().to_string(), kind, columns, batches)
}

/// `SHOW LOCKS` (`sql-reference/sql/show-locks`).
///
/// The columns, the resource spelling and the `HOLDING`/`WAITING` pair are a live
/// account's. Only transactions appear: a statement outside one claims a table
/// under an id that is not a transaction, and it is reported from the waiting
/// transaction's side.
fn show_locks(session: &Session) -> QueryResult {
    use datafusion::arrow::array::Int64Array;

    let rows = session.catalog_store().txn_registry().locks();
    let columns = vec![
        ResultColumn::from_arrow_verbatim("resource", &DataType::Utf8, true),
        ResultColumn::from_arrow_verbatim("type", &DataType::Utf8, true),
        ResultColumn::from_arrow_verbatim("transaction", &DataType::Int64, true),
        transaction_timestamp_column("transaction_started_on"),
        ResultColumn::from_arrow_verbatim("status", &DataType::Utf8, true),
        transaction_timestamp_column("acquired_on"),
        ResultColumn::from_arrow_verbatim("query_id", &DataType::Utf8, true),
    ];
    let batches = if rows.is_empty() {
        Vec::new()
    } else {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.resource.as_str()),
            )),
            // Standard tables take a partition-range lock on a live account.
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|_| "PARTITIONS"),
            )),
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|row| row.transaction),
            )),
            Arc::new(transaction_timestamp_array(
                rows.iter().map(|row| Some(row.started_on)),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.status),
            )),
            Arc::new(transaction_timestamp_array(
                rows.iter().map(|row| row.acquired_on),
            )),
            // This emulator does not track the statement that took a claim.
            Arc::new(StringArray::from_iter_values(rows.iter().map(|_| ""))),
        ];
        let fields = columns
            .iter()
            .zip(arrays.iter())
            .map(|(column, array)| Field::new(&column.name, array.data_type().clone(), true))
            .collect::<Vec<_>>();
        vec![
            RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
                .expect("show locks batch is valid"),
        ]
    };
    QueryResult::new(
        Uuid::new_v4().to_string(),
        StatementKind::Show,
        columns,
        batches,
    )
}

/// A `TIMESTAMP_LTZ` column.
///
/// An LTZ and a TZ column share one arrow shape, so the wire type is named
/// rather than derived from the type.
fn transaction_timestamp_column(name: &str) -> ResultColumn {
    use datafusion::arrow::datatypes::TimeUnit;

    let arrow = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    let mut column = ResultColumn::from_arrow_verbatim(name, &arrow, true);
    column.wire_type = "timestamp_ltz".to_string();
    column
}

fn transaction_timestamp_array(
    values: impl Iterator<Item = Option<chrono::DateTime<chrono::Utc>>>,
) -> datafusion::arrow::array::TimestampNanosecondArray {
    let values = values.map(|value| value.map(|value| value.timestamp_nanos_opt().unwrap_or(0)));
    datafusion::arrow::array::TimestampNanosecondArray::from_iter(values).with_timezone("UTC")
}

fn apply_params(
    frame: DataFrame,
    _statement: &Statement,
    bindings: Option<&Value>,
    named_positions: &std::collections::HashMap<String, usize>,
) -> Result<DataFrame, EmulatorError> {
    match decode_bindings(bindings)? {
        DecodedBindings::None => Ok(frame),
        DecodedBindings::Positional(entries) => {
            Ok(frame.with_param_values(positional_params(&entries)?)?)
        }
        DecodedBindings::Named(entries) => {
            Ok(frame.with_param_values(named_params_with_positions(&entries, named_positions)?)?)
        }
        DecodedBindings::Batch(_) => Err(array_bind_unsupported_error()),
    }
}

fn check_multi_statement_count(
    actual: usize,
    requested: Option<usize>,
) -> Result<(), EmulatorError> {
    let Some(requested) = requested else {
        return Ok(());
    };
    if requested == 0 || requested == actual {
        return Ok(());
    }
    Err(EmulatorError::StatementCount {
        actual,
        desired: requested,
    })
}

fn resolve_table_name(
    name: &ObjectName,
    session: &Session,
) -> Result<(String, String, String), EmulatorError> {
    let parts = ast_helpers::object_name_parts(name);
    let (database, schema, _folded) = match parts.as_slice() {
        [table] => (
            session.database.clone(),
            session.schema.clone(),
            table.clone(),
        ),
        [schema, table] => (session.database.clone(), schema.clone(), table.clone()),
        [database, schema, table] => (database.clone(), schema.clone(), table.clone()),
        _ => return Err(EmulatorError::InvalidIdentifier(name.to_string())),
    };
    // The key the spelling in the statement reaches. Two objects whose names fold
    // to one key both exist, so the folded name is only the first candidate
    // (`CatalogStore::resolve_storage_key`); a name nothing is stored under keeps
    // the folded key so the ordinary not-found path reports it.
    let table = session.catalog().resolve_storage_key(
        &database,
        &schema,
        &crate::model::ident::display_object_last(name),
    );
    crate::catalog::CatalogStore::validate_table_path(&database, &schema, &table)?;
    Ok((database, schema, table))
}

fn resolve_schema_name(
    name: &ObjectName,
    session: &Session,
) -> Result<(String, String), EmulatorError> {
    let parts = ast_helpers::object_name_parts(name);
    let resolved = match parts.as_slice() {
        [schema] => (session.database.clone(), schema.clone()),
        [database, schema] => (database.clone(), schema.clone()),
        _ => return Err(EmulatorError::InvalidIdentifier(name.to_string())),
    };
    crate::catalog::validate_path_identifier("database", &resolved.0)?;
    crate::catalog::validate_path_identifier("schema", &resolved.1)?;
    Ok(resolved)
}

/// The `created_on`/`updated_on` rendering `SHOW` output uses: a
/// `TIMESTAMP_LTZ` wallclock in the session timezone, e.g.
/// `2024-06-28 10:09:57.990 -0700` (`sql-reference/session-variables`).
fn show_timestamp(time: chrono::DateTime<chrono::Utc>, timezone: &str) -> String {
    let timezone = timezone.parse::<chrono_tz::Tz>().unwrap_or(chrono_tz::UTC);
    time.with_timezone(&timezone)
        .format("%Y-%m-%d %H:%M:%S%.3f %z")
        .to_string()
}

/// `sf_str_check_length(value, limit)`: passes the value through, or raises
/// Snowflake's "String … is too long" error (100078).
fn length_guard(value: SqlExpr, limit: i64) -> SqlExpr {
    ast_helpers::function_expr(
        "sf_str_check_length",
        vec![
            value,
            SqlExpr::Value(SqlValue::Number(limit.to_string(), false).into()),
        ],
    )
}
