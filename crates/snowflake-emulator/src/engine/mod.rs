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
mod cast_rewrite;
mod copy_into;
mod ddl_rewrite;
mod dml_rewrite;
pub mod dt_format;
mod dt_rewrite;
mod dt_semantics;
mod dt_udf;
mod file_format;
mod flatten_rewrite;
mod function_parse;
mod insert_rewrite;
mod json_rewrite;
mod json_udf;
mod lambda;
mod match_recognize;
mod merge;
mod num_format;
mod num_rewrite;
mod num_semantics;
mod num_udf;
mod query_names;
mod resample;
mod sample_udf;
mod scalars;
mod select_rewrite;
mod semantic_view;
pub mod session;
mod set_operations;
mod show_parameters;
mod show_scope;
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
    AlterTableOperation, ColumnDef, ColumnOption, CommentDef, CreateTableLikeKind,
    CreateTableOptions, Expr as SqlExpr, Ident, IdentityPropertyFormatKind, IdentityPropertyKind,
    IdentityPropertyOrder, ObjectName, ObjectNamePart, ObjectType, SchemaName, SelectItem, Set,
    SetExpr, SqlOption, Statement, TableConstraint, TableFactor, Use, Value as SqlValue, VisitMut,
    VisitorMut,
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
    DecodedBindings, decode_bindings, named_params, positional_params, rewrite_parameters,
};
use self::session::Session;
use self::stage::format_created_on;
use crate::catalog::TransactionRecord;

/// Name of the file-transfer statement (`PUT`/`GET`) in `sql`, if any.
///
/// The SQL API does not implement file transfer, so the REST handlers use this
/// to reject those statements before execution.
pub fn file_transfer_statement(sql: &str) -> Result<Option<&'static str>, EmulatorError> {
    Ok(match stage::parse_text_command(sql)? {
        Some(stage::TextStageCommand::Put(_)) => Some("PUT"),
        Some(stage::TextStageCommand::Get(_)) => Some("GET"),
        _ => None,
    })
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

/// Read/write guards held for one statement. Dropping the value releases them.
#[allow(
    dead_code,
    reason = "the guards exist for their Drop impl; neither variant nor field is ever read"
)]
enum TableLocks {
    None,
    Held {
        read: Vec<tokio::sync::OwnedRwLockReadGuard<()>>,
        write: Vec<tokio::sync::OwnedRwLockWriteGuard<()>>,
        /// Claims on the tables this statement writes. A transaction already
        /// holds them for its whole life; a statement outside one holds them
        /// until it finishes. Kept only so they are released on drop.
        _holds: Vec<crate::catalog::TxnHold>,
    },
}

/// Lock keys a statement needs: table keys plus the schema/database scope keys
/// that keep a namespace drop from racing the statement.
#[derive(Default)]
struct LockPlan {
    keys: std::collections::BTreeSet<String>,
    write: std::collections::HashSet<String>,
    /// Tables the statement writes, which need the exclusive claim as well as
    /// the statement-scoped write lock.
    holds: Vec<crate::catalog::TableKey>,
}

impl LockPlan {
    fn read(&mut self, key: String) {
        self.keys.insert(key);
    }

    fn write(&mut self, key: String) {
        self.keys.insert(key.clone());
        self.write.insert(key);
    }

    fn hold(&mut self, key: crate::catalog::TableKey) {
        self.holds.push(key);
    }
}

/// Resolved relations of a statement and the table keys that need the write
/// side; everything else is a read lock.
struct StatementTables {
    tables: Vec<(String, String, String)>,
    write: std::collections::HashSet<String>,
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
struct StatementText {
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

    /// Take the table/namespace locks one statement needs.
    ///
    /// A schema rewrite (`ALTER TABLE`, `CREATE OR ALTER`, a replacing create,
    /// truncate, drop, rename or swap) takes the write side; ordinary DML and
    /// reads take the read side. Every table statement also takes a read lock
    /// on its schema and database, so `DROP SCHEMA`/`DROP DATABASE` (write
    /// locks) cannot remove the tables under it. Keys are acquired in sorted
    /// order, so two statements cannot deadlock.
    async fn lock_statement(
        &self,
        session: &Session,
        statement: &Statement,
        force_write: bool,
    ) -> Result<TableLocks, EmulatorError> {
        if internal_execution() {
            return Ok(TableLocks::None);
        }
        let mut plan = self.lock_plan(session, statement, force_write).await;
        // A statement that writes rows claims each target table for itself, on
        // top of the statement-scoped locks the plan above lists: those are about
        // schema rewrites, while a row write must also wait for another
        // transaction's claim.
        for (database, schema, table) in self
            .write_targets(session, std::slice::from_ref(statement))
            .await
        {
            plan.hold(session.claim_key(&database, &schema, &table).await);
        }
        if plan.keys.is_empty() && plan.holds.is_empty() {
            return Ok(TableLocks::None);
        }
        // The claims come first. A statement blocks on another transaction's
        // claim before it takes any statement-scoped lock, so a wait never spans
        // both classes and the wait-for graph behind the claims sees every one.
        plan.holds.sort();
        plan.holds.dedup();
        let registry = self.catalog.txn_registry();
        let owner = session
            .transaction()
            .map(|transaction| transaction.id)
            .unwrap_or_else(|| registry.next_statement_owner());
        let mut holds = Vec::with_capacity(plan.holds.len());
        for key in plan.holds {
            holds.push(
                registry
                    .hold(
                        owner,
                        key,
                        std::time::Duration::from_secs(session.lock_timeout),
                    )
                    .await?,
            );
        }
        let mut read = Vec::new();
        let mut write = Vec::new();
        // `LOCK_TIMEOUT` applies "separately to each lock attempt"
        // (`sql-reference/parameters#LOCK_TIMEOUT`), so every acquisition gets its
        // own deadline rather than sharing the claims' budget.
        let attempt = std::time::Duration::from_secs(session.lock_timeout);
        for key in plan.keys {
            let lock = self.catalog.named_lock(key.clone());
            if plan.write.contains(&key) {
                write.push(bounded_lock(attempt, &key, lock.write_owned()).await?);
            } else {
                read.push(bounded_lock(attempt, &key, lock.read_owned()).await?);
            }
        }
        Ok(TableLocks::Held {
            read,
            write,
            _holds: holds,
        })
    }

    async fn lock_plan(
        &self,
        session: &Session,
        statement: &Statement,
        force_write: bool,
    ) -> LockPlan {
        let mut plan = LockPlan::default();
        let StatementTables { tables, write } =
            self.statement_tables(session, statement, force_write).await;
        for (database, schema, table) in tables {
            plan.read(format!("d:{database}"));
            plan.read(format!("s:{database}.{schema}"));
            let key = format!("t:{database}.{schema}.{table}");
            if write.contains(&key) {
                plan.write(key);
                // A schema rewrite waits for a transaction's claim like any other
                // writer, instead of letting the transaction's commit fail later.
                plan.hold(crate::catalog::table_key(&database, &schema, &table));
            } else {
                plan.read(key);
            }
        }
        match statement {
            Statement::Drop {
                object_type: ObjectType::Schema,
                names,
                ..
            } => {
                for name in names {
                    if let Ok((database, schema)) = resolve_schema_name(name, session) {
                        let database = database.to_lowercase();
                        let schema = schema.to_lowercase();
                        plan.read(format!("d:{database}"));
                        plan.write(format!("s:{database}.{schema}"));
                    }
                }
            }
            Statement::Drop {
                object_type: ObjectType::Database,
                names,
                ..
            } => {
                for name in names {
                    plan.write(format!(
                        "d:{}",
                        ast_helpers::last_ident_key(name).to_lowercase()
                    ));
                }
            }
            Statement::CreateSchema { schema_name, .. } => {
                let name = match schema_name {
                    SchemaName::Simple(name) | SchemaName::NamedAuthorization(name, _) => {
                        Some(name)
                    }
                    SchemaName::UnnamedAuthorization(_) => None,
                };
                if let Some(name) = name
                    && let Ok((database, schema)) = resolve_schema_name(name, session)
                {
                    let database = database.to_lowercase();
                    let schema = schema.to_lowercase();
                    plan.read(format!("d:{database}"));
                    plan.read(format!("s:{database}.{schema}"));
                }
            }
            Statement::CreateDatabase { db_name, .. } => {
                plan.read(format!(
                    "d:{}",
                    ast_helpers::last_ident_key(db_name).to_lowercase()
                ));
            }
            _ => {}
        }
        plan
    }

    /// Tables a statement touches, split into write targets and read sources,
    /// with views expanded to their base tables so a read through a view is
    /// locked against a base-table rebuild.
    async fn statement_tables(
        &self,
        session: &Session,
        statement: &Statement,
        force_write: bool,
    ) -> StatementTables {
        use datafusion::sql::sqlparser::ast::{
            CopyIntoSnowflakeKind, RenameTableNameKind, TableObject,
        };

        let mut targets = Vec::new();
        let mut sources = Vec::new();
        let mut write_targets = force_write;
        let visit = |sources: &mut Vec<ObjectName>| {
            let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
                sources.push(name.clone());
                std::ops::ControlFlow::<()>::Continue(())
            });
        };
        match statement {
            Statement::AlterTable(alter) => {
                targets.push(alter.name.clone());
                for operation in &alter.operations {
                    match operation {
                        AlterTableOperation::SwapWith { table_name } => {
                            targets.push(table_name.clone());
                        }
                        AlterTableOperation::RenameTable { table_name } => match table_name {
                            RenameTableNameKind::To(name) | RenameTableNameKind::As(name) => {
                                targets.push(name.clone());
                            }
                        },
                        _ => {}
                    }
                }
                write_targets = true;
            }
            Statement::Drop {
                names: dropped,
                object_type: ObjectType::Table | ObjectType::View,
                ..
            } => {
                targets.extend(dropped.iter().cloned());
                write_targets = true;
            }
            Statement::Truncate(truncate) => {
                targets.extend(
                    truncate
                        .table_names
                        .iter()
                        .map(|target| target.name.clone()),
                );
                write_targets = true;
            }
            Statement::CreateTable(create) => {
                targets.push(create.name.clone());
                write_targets = force_write || create.or_replace;
                if let Some(clone) = &create.clone {
                    sources.push(clone.clone());
                }
                if let Some(like) = &create.like {
                    let like = match like {
                        CreateTableLikeKind::Plain(like)
                        | CreateTableLikeKind::Parenthesized(like) => like,
                    };
                    sources.push(like.name.clone());
                }
                visit(&mut sources);
            }
            Statement::CreateView(create) => {
                targets.push(create.name.clone());
                write_targets = force_write || create.or_replace;
                visit(&mut sources);
            }
            Statement::CopyIntoSnowflake {
                kind,
                into,
                from_obj,
                ..
            } => {
                if matches!(kind, CopyIntoSnowflakeKind::Table) {
                    targets.push(into.clone());
                }
                if let Some(from) = from_obj {
                    sources.push(from.clone());
                }
                visit(&mut sources);
            }
            Statement::Insert(insert) => {
                if let TableObject::TableName(name) = &insert.table {
                    targets.push(name.clone());
                }
                visit(&mut sources);
            }
            Statement::Merge(merge) => {
                if let TableFactor::Table { name, .. } = &merge.table {
                    targets.push(name.clone());
                }
                write_targets = true;
                visit(&mut sources);
            }
            _ => visit(&mut sources),
        }
        let resolve = |names: Vec<ObjectName>| {
            names
                .into_iter()
                .filter_map(|name| resolve_table_name(&name, session).ok())
                .map(|(database, schema, table)| {
                    (
                        database.to_lowercase(),
                        schema.to_lowercase(),
                        table.to_lowercase(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let targets = resolve(targets);
        let mut sources = resolve(sources);
        self.expand_views(&mut sources).await;
        let write = if write_targets {
            targets
                .iter()
                .map(|(database, schema, table)| format!("t:{database}.{schema}.{table}"))
                .collect::<std::collections::HashSet<_>>()
        } else {
            std::collections::HashSet::new()
        };
        let mut tables = targets;
        tables.append(&mut sources);
        tables.sort();
        tables.dedup();
        StatementTables { tables, write }
    }

    /// Add the base tables of every view in `tables` (recursively).
    async fn expand_views(&self, tables: &mut Vec<(String, String, String)>) {
        use datafusion::sql::sqlparser::ast::ObjectNamePart;

        let mut visited = std::collections::HashSet::new();
        let mut index = 0;
        while index < tables.len() && tables.len() < 64 {
            let (database, schema, table) = tables[index].clone();
            index += 1;
            let key = format!("{database}.{schema}.{table}");
            if !visited.insert(key) {
                continue;
            }
            let Some(view) = self
                .catalog
                .view_definition(&database, &schema, &table)
                .await
            else {
                continue;
            };
            let Ok(statements) = Parser::parse_sql(&SnowflakeDialect {}, &view.sql) else {
                continue;
            };
            for statement in &statements {
                let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
                    let parts = name
                        .0
                        .iter()
                        .filter_map(ObjectNamePart::as_ident)
                        .collect::<Vec<_>>();
                    let resolved = match parts.as_slice() {
                        [table] => {
                            Some((database.clone(), schema.clone(), table.value.to_lowercase()))
                        }
                        [schema, table] => Some((
                            database.clone(),
                            schema.value.to_lowercase(),
                            table.value.to_lowercase(),
                        )),
                        [database, schema, table] => Some((
                            database.value.to_lowercase(),
                            schema.value.to_lowercase(),
                            table.value.to_lowercase(),
                        )),
                        _ => None,
                    };
                    if let Some(resolved) = resolved
                        && tables.len() < 64
                        && !tables.contains(&resolved)
                    {
                        tables.push(resolved);
                    }
                    std::ops::ControlFlow::<()>::Continue(())
                });
            }
        }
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
        if let Some(command) = stage::parse_text_command(request.sql)? {
            if request.describe_only {
                return Ok(QueryResult::empty(
                    Uuid::new_v4().to_string(),
                    StatementKind::Unknown,
                ));
            }
            return self.execute_text_stage_command(session, command).await;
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
            // another transaction from publishing under the copy.
            let registry = self.catalog.txn_registry();
            let owner = session
                .transaction()
                .map(|transaction| transaction.id)
                .unwrap_or_else(|| registry.next_statement_owner());
            let mut copy_holds = Vec::new();
            for (database, schema, table) in self
                .write_targets(session, std::slice::from_ref(&copy.statement))
                .await
            {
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
            let stage_tables = stage_scan::attach(&self.catalog, session, &mut query).await?;
            let outcome = self
                .copy_into_from_query(
                    session,
                    copy_into::CopyFromQuery {
                        statement: copy.statement,
                        query,
                    },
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
        // (`DATE_PART(part FROM …)`, timezone literals) run last and are
        // text-preserving.
        let decoded = str_lex::decode_literals(&resampled);
        // `FILTER`/`TRANSFORM`/`REDUCE` become calls to a registered lambda function:
        // the planner cannot evaluate a body whose variable is an array element.
        let decoded = lambda::rewrite_sql(session, &decoded).await?;
        // `MERGE … THEN UPDATE ALL BY NAME` has no `sqlparser` grammar; the
        // marker it becomes is expanded once the merge's relations are known.
        let decoded = merge::rewrite_all_by_name(&decoded).unwrap_or(decoded);
        let normalized_sql =
            normalize_date_time_sql(&stage_file_format::normalize_file_format_arrow(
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
        let mut statements: Vec<Statement> = Vec::new();
        // Per statement, aligned with `statements`: what the statement text says
        // and the AST does not (see [`StatementText`]).
        let mut texts: Vec<StatementText> = Vec::new();
        // One entry per request statement: the range of generated statements and
        // whether they came from a multi-table insert.
        let mut piece_ranges: Vec<(usize, usize, Option<dml_rewrite::SplitKind>)> = Vec::new();
        for piece in &pieces {
            let start = statements.len();
            // The text as written, before the parse fixes below: `CREATE RECURSIVE
            // VIEW` loses its keyword there, and the flag has to be recovered.
            let written = piece.clone();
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
            let (piece, names) = match ddl_rewrite::rewrite_alter_add_column_if_not_exists(piece) {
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
            let parsed = match Parser::parse_sql(&dialect, &piece) {
                Ok(parsed) => parsed,
                Err(original) => match ddl_rewrite::rewrite_names_only_ctas(&piece) {
                    // `CREATE TABLE t (a, b) AS SELECT ...` has no column types; the
                    // rewrite adds a placeholder type so the statement can be parsed.
                    Some(rewritten) => Parser::parse_sql(&dialect, &rewritten)
                        .map_err(|_| EmulatorError::Parser(original))?,
                    None => return Err(EmulatorError::Parser(original)),
                },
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
            for (index, statement) in parsed.into_iter().enumerate() {
                texts.push(StatementText {
                    or_alter: flags.get(index).copied().unwrap_or(false),
                    recursive_view: recursive.get(index).copied().unwrap_or(false),
                    clone_clause: clones.get(index).cloned().flatten(),
                    add_column_if_not_exists: names.get(index).cloned().unwrap_or_default(),
                    transaction_name: if index == 0 {
                        transaction_name.clone()
                    } else {
                        None
                    },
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

    /// Refresh the bookkeeping of the tables a statement wrote to: their
    /// statistics sidecar, and their Time Travel history.
    ///
    /// Snowflake purges data older than `DATA_RETENTION_TIME_IN_DAYS` in the
    /// background; the emulator does it after a write so the retention window is
    /// observable. Failures are logged rather than turned into statement errors:
    /// the write itself already committed.
    async fn after_write(&self, session: &Session, statements: &[Statement]) {
        let mut relations = Vec::new();
        for statement in statements {
            let writes = match statement {
                Statement::Insert(_)
                | Statement::Update(_)
                | Statement::Delete(_)
                | Statement::Truncate(_)
                | Statement::Merge { .. }
                | Statement::AlterTable(_) => true,
                Statement::CopyIntoSnowflake { .. } => true,
                Statement::CreateTable(create) => create.query.is_some(),
                _ => false,
            };
            if !writes {
                continue;
            }
            let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
                relations.push(name.clone());
                std::ops::ControlFlow::<()>::Continue(())
            });
        }
        for name in relations {
            let parts = name
                .0
                .iter()
                .filter_map(|part| part.as_ident())
                .map(|ident| ident.value.to_lowercase())
                .collect::<Vec<_>>();
            let (database, schema, table) = match parts.as_slice() {
                [table] => (
                    session.database.clone(),
                    session.schema.clone(),
                    table.clone(),
                ),
                [schema, table] => (session.database.clone(), schema.clone(), table.clone()),
                [database, schema, table] => (database.clone(), schema.clone(), table.clone()),
                _ => continue,
            };
            let Ok(provider) = session.table_provider(&database, &schema, &table).await else {
                continue;
            };
            let Some(snowflake) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            // Keep the statistics sidecar current so `SHOW TABLES` and
            // `INFORMATION_SCHEMA` never have to parse this table's log.
            if let Err(error) = snowflake.refresh_stats().await {
                tracing::debug!("statistics refresh of {table} skipped: {error}");
            }
            // Serialize the purge with Time Travel readers: a reader holds the
            // table's read lock, so an expired snapshot cannot disappear under it.
            // An internal statement (the copy inside a rebuild) already runs
            // under the outer statement's write lock; taking it again would
            // deadlock.
            if internal_execution() {
                crate::catalog::purge_history_path(
                    snowflake.path(),
                    snowflake.properties().retention_days(),
                );
            } else {
                let lock = self.catalog.table_lock(&database, &schema, &table);
                let _guard = lock.write_owned().await;
                crate::catalog::purge_history_path(
                    snowflake.path(),
                    snowflake.properties().retention_days(),
                );
            }
        }
    }

    /// Execute one statement of a request: the `OR ALTER` recovery, `@stage`
    /// tables, and the statement itself.
    // The DDL side of a statement (the `OR ALTER` and `CLONE` recoveries, and the
    // `ADD COLUMN IF NOT EXISTS` names) arrives as separate slices the caller
    // already has; bundling them would only move the unpacking elsewhere.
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
        let stage_tables = stage_scan::attach(&self.catalog, session, statement).await?;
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
            let default_text = StatementText::default();
            let text = texts.get(offset).unwrap_or(&default_text);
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

    /// The current Delta version of every table a statement writes to.
    /// `DESCRIBE TRANSACTION <id>` (`sql-reference/sql/desc-transaction`).
    ///
    /// Answers for any transaction this emulator still remembers — running,
    /// committed, rolled back, or aborted, and whichever session started it. An
    /// id it does not know is the error a live account gives.
    fn describe_transaction(
        &self,
        session: &Session,
        id: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed: i64 = id
            .parse()
            .map_err(|_| txn_rewrite::invalid_transaction(id))?;
        let Some(record) = session.catalog_store().txn_registry().by_id(parsed) else {
            return Err(txn_rewrite::invalid_transaction(id));
        };
        Ok(transaction_report(
            StatementKind::Describe,
            &[TransactionReport::of(&record)],
            true,
        ))
    }

    /// Whether one of these statements commits the open transaction.
    ///
    /// Snowflake documents "most DDL" (`sql-reference/transactions`); the set here
    /// is what a live account does, recorded in `docs/transactions.md`. Creating a
    /// namespace or a stage does not commit, and a `CREATE … IF NOT EXISTS` that
    /// finds the object already present is a no-op that does not commit either.
    async fn commits_transaction(
        &self,
        session: &Session,
        statements: &[Statement],
    ) -> Result<bool, EmulatorError> {
        for statement in statements {
            let commits = match statement {
                Statement::AlterTable(_) => true,
                Statement::Drop { object_type, .. } => matches!(
                    object_type,
                    ObjectType::Table
                        | ObjectType::View
                        | ObjectType::Stage
                        | ObjectType::Schema
                        | ObjectType::Database
                ),
                Statement::CreateTable(create) => {
                    !create.if_not_exists || !self.create_table_is_noop(session, create).await
                }
                Statement::CreateView(create) => {
                    !create.if_not_exists || !self.view_exists(session, &create.name).await
                }
                _ => false,
            };
            if commits {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// A `CREATE TABLE … IF NOT EXISTS` whose table is already there does
    /// nothing, so it does not commit an open transaction.
    async fn create_table_is_noop(
        &self,
        session: &Session,
        create: &datafusion::sql::sqlparser::ast::CreateTable,
    ) -> bool {
        if create.or_replace {
            return false;
        }
        let Ok((database, schema, table)) = resolve_table_name(&create.name, session) else {
            return false;
        };
        self.table_exists(session, &database, &schema, &table).await
    }

    async fn view_exists(&self, session: &Session, name: &ObjectName) -> bool {
        let Ok((database, schema, view)) = resolve_table_name(name, session) else {
            return false;
        };
        self.catalog
            .view_definitions(&database, &schema)
            .await
            .iter()
            .any(|definition| definition.name.eq_ignore_ascii_case(&view))
    }

    /// The tables these statements write rows into, in name order.
    ///
    /// Resolving is shared by staging and by the table claims, so the copy a
    /// transaction stages and the claim it holds are the same table. The order
    /// is fixed so a transaction that writes several tables cannot claim them in
    /// an order another transaction claims in reverse.
    fn write_targets(
        &self,
        session: &Session,
        statements: &[Statement],
    ) -> impl std::future::Future<Output = Vec<(String, String, String)>> {
        let mut targets: Vec<(String, String, String)> = Vec::new();
        for statement in statements {
            for name in statement_write_targets(statement) {
                let Ok(target) = resolve_table_name(&name, session) else {
                    continue;
                };
                if !targets.contains(&target) {
                    targets.push(target);
                }
            }
        }
        targets.sort();
        std::future::ready(targets)
    }

    /// Copy every table these statements write to, before they run.
    ///
    /// A statement inside a transaction must resolve its target to this
    /// session's staged copy, and that has to be true before the statement is
    /// planned, not when the write executes.
    async fn stage_statement_targets(
        &self,
        session: &Session,
        statements: &[Statement],
    ) -> Result<(), EmulatorError> {
        for (database, schema, table) in self.write_targets(session, statements).await {
            match session.stage_table(&database, &schema, &table).await {
                Ok(()) => {}
                // A target that does not exist is the statement's error to
                // report, not the staging's.
                Err(EmulatorError::ObjectNotFound(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    async fn capture_versions(
        &self,
        session: &Session,
        statements: &[Statement],
    ) -> Vec<(String, String, String, u64)> {
        let mut captured: Vec<(String, String, String, u64)> = Vec::new();
        for statement in statements {
            for name in statement_targets(statement) {
                let Ok((database, schema, table)) = resolve_table_name(&name, session) else {
                    continue;
                };
                if captured.iter().any(|(d, s, t, _)| {
                    d.eq_ignore_ascii_case(&database)
                        && s.eq_ignore_ascii_case(&schema)
                        && t.eq_ignore_ascii_case(&table)
                }) {
                    continue;
                }
                let Some(provider) = self
                    .lookup_table_provider(session, &database, &schema, &table)
                    .await
                else {
                    continue;
                };
                let Some(provider_table) =
                    (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
                else {
                    continue;
                };
                if let Ok(version) = provider_table.current_version().await {
                    captured.push((database, schema, table, version));
                }
            }
        }
        captured
    }

    /// Undo the commits a failed statement made, newest table first.
    /// Returns the tables the undo could not restore: the caller appends them
    /// to the statement's error, so a partly-undone failure is not mistaken for
    /// a clean one.
    async fn restore_versions(
        &self,
        session: &Session,
        captured: &[(String, String, String, u64)],
    ) -> Vec<String> {
        let mut failures = Vec::new();
        for (database, schema, table, version) in captured.iter().rev() {
            let Some(provider) = self
                .lookup_table_provider(session, database, schema, table)
                .await
            else {
                continue;
            };
            let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            match provider_table.restore_to(*version).await {
                // The statistics sidecar described the writes that were just
                // undone, and `after_write` does not run for a failed statement.
                Ok(()) => {
                    if let Err(error) = provider_table.refresh_stats().await {
                        tracing::debug!("statistics refresh after undo skipped: {error}");
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        "could not undo a failed statement on {database}.{schema}.{table}: {error}"
                    );
                    failures.push(format!("{database}.{schema}.{table}: {error}"));
                }
            }
        }
        failures
    }

    /// Run the `DELETE`/`INSERT` pair of a conditional overwrite.
    ///
    /// The insertion goes first when the rows to delete can be pinned by value:
    /// a rejected insertion (the common failure — a value rule, a cast, an
    /// unknown column) then changes nothing, instead of leaving the deletion
    /// committed. When the matched set is too large to pin, the pair runs in
    /// Snowflake's written order and the deletion cannot be taken back.
    ///
    /// Returns `None` when the statements are not the pair this handles.
    async fn run_conditional_overwrite(
        &self,
        session: &mut Session,
        statements: &mut [Statement],
        request: &ExecuteRequest<'_>,
        transient_schemas: &std::collections::HashSet<String>,
    ) -> Result<Option<(QueryResult, QueryResult)>, EmulatorError> {
        let [delete_statement, insert_statement] = statements else {
            return Ok(None);
        };
        let Statement::Delete(delete) = &*delete_statement else {
            return Ok(None);
        };
        let snapshot = dml_rewrite::plan_snapshot_delete(self, session, request, delete).await?;
        // The insert runs before the delete for the pinned case, and the delete
        // first otherwise; only one of them borrows the session at a time.
        match snapshot {
            dml_rewrite::DeletePlan::Nothing => {
                let inserted = Box::pin(self.run_statement(
                    session,
                    insert_statement,
                    request,
                    transient_schemas,
                    &StatementText::default(),
                ))
                .await?;
                let deleted =
                    QueryResult::dml(Uuid::new_v4().to_string(), StatementKind::Delete, vec![0]);
                Ok(Some((deleted, inserted)))
            }
            dml_rewrite::DeletePlan::ByIdentity(mut identity) => {
                let inserted = Box::pin(self.run_statement(
                    session,
                    insert_statement,
                    request,
                    transient_schemas,
                    &StatementText::default(),
                ))
                .await?;
                let deleted = self
                    .delete_by_identity(session, delete, &mut identity, request)
                    .await?;
                let deleted = QueryResult::dml(
                    Uuid::new_v4().to_string(),
                    StatementKind::Delete,
                    vec![deleted],
                );
                Ok(Some((deleted, inserted)))
            }
            _ => {
                let deleted = Box::pin(self.run_statement(
                    session,
                    delete_statement,
                    request,
                    transient_schemas,
                    &StatementText::default(),
                ))
                .await?;
                let inserted = Box::pin(self.run_statement(
                    session,
                    insert_statement,
                    request,
                    transient_schemas,
                    &StatementText::default(),
                ))
                .await?;
                Ok(Some((deleted, inserted)))
            }
        }
    }

    /// Delete the rows selected by an identity predicate, returning how many.
    ///
    /// The rows are read one chunk at a time and the chunk is removed before the
    /// next one is read, so the matched set is never held in memory.
    async fn delete_by_identity(
        &self,
        session: &mut Session,
        delete: &datafusion::sql::sqlparser::ast::Delete,
        plan: &mut dml_rewrite::IdentityDelete,
        request: &ExecuteRequest<'_>,
    ) -> Result<u64, EmulatorError> {
        // `plan_delete` only takes this path for a single plain-table target.
        let tables = match &delete.from {
            datafusion::sql::sqlparser::ast::FromTable::WithFromKeyword(tables)
            | datafusion::sql::sqlparser::ast::FromTable::WithoutKeyword(tables) => tables,
        };
        let Some(datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. }) =
            tables.first().map(|table| &table.relation)
        else {
            return Err(EmulatorError::Unsupported(
                "DELETE requires a plain target table".to_string(),
            ));
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await
        else {
            return Err(EmulatorError::ObjectNotFound(format!(
                "{database}.{schema}.{table}"
            )));
        };
        let mut deleted = 0u64;
        loop {
            let chunk = plan.next_chunk(self, session, request).await?;
            if chunk.is_empty() {
                break;
            }
            // The session state is taken per chunk: reading the next chunk runs
            // a query, which may register tables in it.
            let state = session.context.state();
            let mut chunk_deleted = 0u64;
            for filter in &chunk {
                let plan = provider.delete_from(&state, vec![filter.clone()]).await?;
                let batches = datafusion::physical_plan::collect(plan, state.task_ctx()).await?;
                chunk_deleted += batches
                    .first()
                    .and_then(|batch| batch.column_by_name("count"))
                    .and_then(|column| {
                        column
                            .as_any()
                            .downcast_ref::<datafusion::arrow::array::UInt64Array>()
                    })
                    .and_then(|values| values.iter().flatten().next())
                    .unwrap_or(0);
            }
            if chunk_deleted == 0 {
                // The rows the identity selected are still there; continuing
                // would read the same chunk forever.
                return Err(EmulatorError::Unsupported(
                    "DELETE matched rows that its storage could not remove; the statement was \
                     stopped to avoid deleting the same rows again"
                        .to_string(),
                ));
            }
            deleted += chunk_deleted;
        }
        Ok(deleted)
    }

    async fn execute_statement(
        &self,
        session: &mut Session,
        statement: &Statement,
        request: &ExecuteRequest<'_>,
        transient_schemas: &std::collections::HashSet<String>,
        text: &StatementText,
    ) -> Result<QueryResult, EmulatorError> {
        let StatementText {
            recursive_view,
            clone_clause,
            add_column_if_not_exists,
            transaction_name,
            ..
        } = text;
        let clone_clause = clone_clause.as_deref();
        let transaction_name = transaction_name.as_deref();
        // `INTERSECT` and `MINUS`/`EXCEPT` take no `ALL` or `BY NAME` in
        // Snowflake's grammar (`sql-reference/operators-query`); DataFusion
        // would happily run them.
        set_operations::reject_unsupported_quantifiers(statement)?;
        let kind = StatementKind::from_statement(statement);
        if request.describe_only {
            return self
                .describe_statement(session, statement, kind, request)
                .await;
        }

        match statement {
            Statement::Use(use_statement) => self.execute_use(session, use_statement).await,
            Statement::CreateDatabase {
                db_name,
                if_not_exists,
                or_replace,
                transient,
                clone,
                ..
            } => {
                self.create_database(
                    session,
                    db_name,
                    *if_not_exists,
                    *or_replace,
                    *transient,
                    clone.as_ref(),
                    clone_clause,
                )
                .await
            }
            Statement::CreateSchema {
                schema_name,
                if_not_exists,
                clone,
                ..
            } => {
                self.create_schema(
                    session,
                    schema_name,
                    *if_not_exists,
                    transient_schemas,
                    clone.as_ref(),
                    clone_clause,
                )
                .await
            }
            Statement::CreateTable(create) => {
                self.create_table(session, create, request, clone_clause)
                    .await
            }
            Statement::CreateStage { .. } => self.create_stage(session, statement).await,
            Statement::CreateView(create) => {
                self.create_view(session, create, request, *recursive_view)
                    .await
            }
            Statement::List(staging) => {
                self.list_stage(session, &staging.stage, staging.pattern.as_ref())
                    .await
            }
            Statement::Remove(staging) => {
                self.remove_stage_files(session, &staging.stage, staging.pattern.as_ref())
                    .await
            }
            Statement::CopyIntoSnowflake { .. } => self.copy_into(session, statement).await,
            Statement::Drop {
                object_type,
                if_exists,
                names,
                ..
            } => {
                if matches!(
                    object_type,
                    datafusion::sql::sqlparser::ast::ObjectType::View
                ) {
                    self.drop_view(session, names, *if_exists).await
                } else if matches!(
                    object_type,
                    datafusion::sql::sqlparser::ast::ObjectType::Stage
                ) {
                    self.drop_stage(session, names, *if_exists).await
                } else {
                    self.drop_objects(session, object_type, *if_exists, names)
                        .await
                }
            }
            Statement::AlterTable(alter) => {
                self.alter_table(
                    session,
                    &alter.name,
                    &alter.operations,
                    alter.if_exists,
                    add_column_if_not_exists,
                )
                .await
            }
            Statement::Truncate(truncate) => {
                let mut deleted = 0u64;
                for target in &truncate.table_names {
                    let (database, schema, table) = resolve_table_name(&target.name, session)?;
                    let provider = session.table_provider(&database, &schema, &table).await?;
                    let table_provider =
                        (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>();
                    let Some(table_provider) = table_provider else {
                        return Err(EmulatorError::Unsupported(
                            "TRUNCATE on a non-Delta table".to_string(),
                        ));
                    };
                    let delta = table_provider.load_delta_table().await?;
                    let (_, metrics) = delta.delete().await?;
                    deleted += metrics.num_deleted_rows.unwrap_or(0) as u64;
                }
                Ok(QueryResult::dml(
                    Uuid::new_v4().to_string(),
                    StatementKind::Delete,
                    vec![deleted],
                ))
            }
            Statement::ShowTables {
                terse,
                history,
                extended,
                full,
                external,
                show_options,
            } => {
                show_scope::reject_output_flags(
                    &show_scope::TABLES,
                    *terse,
                    *extended,
                    *full,
                    *external,
                )?;
                show_scope::reject_history(*history)?;
                // Boxed: the resolved scope and the per-table metadata give this
                // branch a large future, and a debug build overflows the test
                // thread's 2 MiB stack when it is inlined here.
                Box::pin(self.show_tables(session, show_options)).await
            }
            Statement::ShowVariable { variable }
                if variable
                    .first()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case("STAGES")) =>
            {
                let pattern = show_stages_pattern(variable);
                self.show_stages(session, pattern.as_deref()).await
            }
            // `SHOW TRANSACTIONS` has no AST node either: it parses as
            // `SHOW VARIABLE TRANSACTIONS`.
            Statement::ShowVariable { variable }
                if variable
                    .first()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case("TRANSACTIONS")) =>
            {
                Ok(show_transactions(session))
            }
            Statement::ShowVariable { variable }
                if variable
                    .first()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case("LOCKS")) =>
            {
                Ok(show_locks(session))
            }
            Statement::ShowVariable { variable }
                if variable
                    .first()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case("WAREHOUSES")) =>
            {
                // `SHOW WAREHOUSES` documents `LIKE '<pattern>'` only. The text
                // scanner answers that form; anything else reaches this arm as
                // trailing idents (`WITH PRIVILEGES MONITOR`, `IN ACCOUNT`), and a
                // clause the statement does not document is rejected by name - not
                // answered with the clause silently dropped.
                let pattern = match variable.as_slice() {
                    [_] => None,
                    [_, marker] => match marker.value.strip_prefix(SHOW_LIKE_MARKER) {
                        Some(pattern) => Some(pattern.to_string()),
                        None => return Err(undocumented_show_clause("WAREHOUSES", variable)),
                    },
                    _ => return Err(undocumented_show_clause("WAREHOUSES", variable)),
                };
                Ok(show_warehouses(session, pattern.as_deref()))
            }
            Statement::ShowVariable { variable }
                if variable
                    .first()
                    .is_some_and(|name| name.value.eq_ignore_ascii_case("PARAMETERS")) =>
            {
                // A `LIKE` filter inside a batch loses its pattern in the parse,
                // so answering it with every parameter would be a wrong answer.
                if variable.len() > 1 {
                    return Err(EmulatorError::Unsupported(
                        "SHOW PARAMETERS LIKE is only supported as a statement of its own"
                            .to_string(),
                    ));
                }
                Ok(show_parameters::result(session, None))
            }
            Statement::ShowDatabases {
                terse,
                history,
                show_options,
            } => {
                show_scope::reject_output_flags(
                    &show_scope::DATABASES,
                    *terse,
                    false,
                    false,
                    false,
                )?;
                show_scope::reject_history(*history)?;
                // Boxed: the resolved scope and the per-table metadata give this
                // branch a large future, and a debug build overflows the test
                // thread's 2 MiB stack when it is inlined here.
                Box::pin(self.show_databases(show_options)).await
            }
            Statement::ShowSchemas {
                terse,
                history,
                show_options,
            } => {
                show_scope::reject_output_flags(&show_scope::SCHEMAS, *terse, false, false, false)?;
                show_scope::reject_history(*history)?;
                // Boxed: the resolved scope and the per-table metadata give this
                // branch a large future, and a debug build overflows the test
                // thread's 2 MiB stack when it is inlined here.
                Box::pin(self.show_schemas(session, show_options)).await
            }
            // Boxed, like `run_piece`: this match already holds the largest
            // future in the engine, and the session-variable arms push a debug
            // build past the test thread's stack.
            Statement::ShowVariables { filter, .. } => {
                Box::pin(self.show_variables(session, filter.as_ref())).await
            }
            Statement::ShowObjects(show_objects) => {
                show_scope::reject_output_flags(
                    &show_scope::OBJECTS,
                    show_objects.terse,
                    false,
                    false,
                    false,
                )?;
                Box::pin(self.show_objects(session, &show_objects.show_options)).await
            }
            Statement::ShowViews {
                terse,
                materialized,
                show_options,
            } => {
                show_scope::reject_output_flags(&show_scope::VIEWS, *terse, false, false, false)?;
                if *materialized {
                    return Err(EmulatorError::Unsupported(
                        "SHOW MATERIALIZED VIEWS is not supported: materialized views are not modelled"
                            .to_string(),
                    ));
                }
                self.show_views(session, show_options).await
            }
            Statement::ShowColumns {
                extended,
                full,
                show_options,
            } => {
                show_scope::reject_output_flags(
                    &show_scope::COLUMNS,
                    false,
                    *extended,
                    *full,
                    false,
                )?;
                self.show_columns(session, show_options).await
            }
            Statement::ExplainTable { table_name, .. } => {
                self.describe_table(session, table_name).await
            }
            // A `BEGIN` while a transaction is open is ignored (the open one
            // continues, id and name unchanged); `COMMIT`/`ROLLBACK` with none
            // open are no-ops. All three answer with the same `status` row.
            Statement::StartTransaction { .. } => {
                session.begin_transaction(transaction_name.map(str::to_string));
                Ok(tcl_result(kind))
            }
            Statement::Commit { .. } => {
                // `commit_transaction` refuses and closes an aborted transaction
                // with `000670`, whatever state the statement started in.
                session.commit_transaction().await?;
                Ok(tcl_result(kind))
            }
            Statement::Rollback { .. } => {
                session.rollback_transaction();
                Ok(tcl_result(kind))
            }
            Statement::AlterSession {
                set,
                session_params,
            } => {
                self.execute_alter_session(session, *set, session_params)
                    .await
            }
            Statement::Set(set) => Box::pin(self.execute_set(session, set, request)).await,
            Statement::Insert(insert) => self.execute_insert(session, insert, request).await,
            Statement::Update(update) => self.execute_update(session, update, request).await,
            Statement::Delete(delete) => {
                // A user-defined call in the predicate has to be inlined before
                // the delete is planned: the plan runs the predicate to choose
                // its shape (nothing, everything, filtered, by identity).
                let mut expanded = Statement::Delete(delete.clone());
                Box::pin(udf_rewrite::expand(session, &mut expanded)).await?;
                let Statement::Delete(delete) = &expanded else {
                    return Err(EmulatorError::Sql(
                        "the DELETE rewrite changed the statement".to_string(),
                    ));
                };
                // DataFusion hands the table provider only the filters it could
                // push into the scan; a subquery predicate or a predicate it
                // folds to a constant leaves *no* filter, which deletes every
                // row. The statement is therefore reduced to a shape that cannot
                // be misread before anything is written.
                let delete = dml_rewrite::normalize_target_alias(delete);
                match dml_rewrite::plan_delete(self, session, request, &delete).await? {
                    dml_rewrite::DeletePlan::Nothing => Ok(QueryResult::dml(
                        Uuid::new_v4().to_string(),
                        StatementKind::Delete,
                        vec![0],
                    )),
                    dml_rewrite::DeletePlan::Everything => {
                        // The predicate is true for every row, so the delete does
                        // not need one, nor the joins that found it.
                        let mut delete = dml_rewrite::delete_target_only(&delete);
                        delete.selection = None;
                        Box::pin(self.execute_query(
                            session,
                            &Statement::Delete(delete),
                            kind,
                            request,
                        ))
                        .await
                    }
                    dml_rewrite::DeletePlan::Filtered => {
                        Box::pin(self.execute_query(
                            session,
                            &Statement::Delete(delete),
                            kind,
                            request,
                        ))
                        .await
                    }
                    dml_rewrite::DeletePlan::ByIdentity(mut identity) => {
                        let deleted = self
                            .delete_by_identity(session, &delete, &mut identity, request)
                            .await?;
                        Ok(QueryResult::dml(
                            Uuid::new_v4().to_string(),
                            StatementKind::Delete,
                            vec![deleted],
                        ))
                    }
                }
            }
            Statement::Query(_) => {
                Box::pin(self.execute_query(session, statement, kind, request)).await
            }
            Statement::Merge(merge) => {
                // A user-defined call in the source or the clauses is inlined
                // before MERGE builds its plan, the same way the query path does.
                let mut expanded = Statement::Merge(merge.clone());
                Box::pin(udf_rewrite::expand(session, &mut expanded)).await?;
                let Statement::Merge(merge) = &expanded else {
                    return Err(EmulatorError::Sql(
                        "the MERGE rewrite changed the statement".to_string(),
                    ));
                };

                Box::pin(merge::execute(self, session, merge, request)).await
            }
            _ => {
                if kind == StatementKind::Unknown {
                    self.execute_query(session, statement, kind, request).await
                } else {
                    Err(EmulatorError::Unsupported(format!(
                        "statement is not implemented: {statement}"
                    )))
                }
            }
        }
    }

    /// `CREATE [OR REPLACE] [SECURE] VIEW <name> [(<columns>)] AS <query>`
    /// (<https://docs.snowflake.com/en/sql-reference/sql/create-view>).
    ///
    /// The view's SQL is stored as text and expanded when it is referenced, so a
    /// view sees its base tables as they are at query time. The body is planned
    /// once here to reject a view that cannot be resolved, as Snowflake does.
    async fn create_view(
        &self,
        session: &mut Session,
        create: &datafusion::sql::sqlparser::ast::CreateView,
        request: &ExecuteRequest<'_>,
        recursive_view: bool,
    ) -> Result<QueryResult, EmulatorError> {
        let _ = request;
        if create.materialized {
            return Err(EmulatorError::Unsupported(
                "materialized views are not implemented".to_string(),
            ));
        }
        let (database, schema, name) = resolve_table_name(&create.name, session)?;
        self.require_namespace(&database, &schema).await?;
        let existing_view = self
            .catalog
            .view_definition(&database, &schema, &name)
            .await
            .is_some();
        if existing_view && !(create.or_replace || create.or_alter) && !create.if_not_exists {
            return Err(EmulatorError::Sql(format!(
                "Object '{name}' already exists as a VIEW"
            )));
        }
        if self
            .catalog
            .lookup_table_provider(&database, &schema, &name)
            .await
            .is_some()
        {
            return Err(EmulatorError::Sql(format!(
                "Object '{name}' already exists as a TABLE"
            )));
        }
        if create.if_not_exists && existing_view {
            return Ok(QueryResult::empty(
                Uuid::new_v4().to_string(),
                StatementKind::CreateView,
            ));
        }
        // Validate the body and learn its column names without running it: the
        // rewrite resolves every row source of the view, so an unknown table or
        // column is reported here, and the view stays late-bound.
        //
        let mut query = (*create.query).clone();
        // A recursive view is stored as the recursive CTE it stands for, so the
        // rest of creation (column derivation, qualification, validation) sees an
        // ordinary body that reads a CTE.
        if recursive_view {
            // The CTE maps its columns by position, and the rest of the engine
            // addresses a quoted name by its lower-case storage form, so the
            // wrapper is built from that form rather than the spelling.
            let columns = create
                .columns
                .iter()
                .map(|column| column.name.value.to_lowercase())
                .collect::<Vec<_>>();
            query = select_rewrite::recursive_view_body(&name, &columns, query)?;
        }
        // The body is qualified to the view's own schema, as Snowflake resolves a
        // view's unqualified references against the schema that holds the view
        // rather than the caller's.
        select_rewrite::qualify_view_tables(&mut query, &database, &schema);
        // The user's own aliases, before any rewrite invents one.
        let alias_display = crate::model::ident::alias_display_in_query(&query);
        let sql = query.to_string();
        // Validate the body through the same rewrite chain a top-level `SELECT`
        // runs (predicates, casts, the function families), so a definition
        // Snowflake would reject at creation fails here too. The stored text is
        // the one captured above, so the view stays exactly as written.
        self.rewrite_statement_sql(session, &sql).await?;
        // Kept for the type pass below, which records the same body's types.
        let validated_query = query.clone();
        let mut statement = Statement::Query(Box::new(query));
        let registered =
            Box::pin(select_rewrite::rewrite_statement(session, &mut statement)).await?;
        let _temporary = select_rewrite::TempTables::new(session.context.clone(), registered);
        let planned_columns = match &statement {
            Statement::Query(query) => {
                match select_rewrite::query_output_columns(session, query, &Default::default())
                    .await
                {
                    Some(columns) => columns,
                    None => return Err(unresolved_view_query(&sql)),
                }
            }
            _ => Vec::new(),
        };
        // `CREATE VIEW v (a, b) AS …`: the listed names *are* the view's columns,
        // so they carry both the storage form and the spelling Snowflake reports.
        let listed = create
            .columns
            .iter()
            .map(|column| {
                (
                    column.name.value.to_lowercase(),
                    crate::model::ident::display_ident(&column.name),
                )
            })
            .collect::<Vec<_>>();
        let mut columns = listed
            .iter()
            .map(|(storage, _)| storage.clone())
            .collect::<Vec<_>>();
        if columns.is_empty() {
            columns = planned_columns;
        } else if columns.len() != planned_columns.len() {
            return Err(EmulatorError::Sql(format!(
                "CREATE VIEW lists {} columns but the query returns {}",
                columns.len(),
                planned_columns.len()
            )));
        }
        // Snowflake reports a quoted alias as written, so the visible spelling is
        // captured here (the alias map is from the query *before* the rewrites,
        // i.e. what the user wrote) and stored beside the storage names.
        // A listed column keeps its own spelling; otherwise the body's alias, if
        // any (empty means the column keeps whatever its source reports).
        let column_display = if listed.is_empty() {
            columns
                .iter()
                .map(|column| {
                    alias_display
                        .get(&column.to_lowercase())
                        .cloned()
                        .unwrap_or_default()
                })
                .collect()
        } else {
            listed.iter().map(|(_, display)| display.clone()).collect()
        };
        // The column types are recorded because `INFORMATION_SCHEMA.COLUMNS`
        // (a catalog-side view) has no planner to derive them from the body.
        // `columns` is already computed, so this only needs the types.
        // The same body, so a recursive view's types come from its wrapper.
        let mut type_query = validated_query;
        select_rewrite::qualify_view_tables(&mut type_query, &database, &schema);
        let mut type_statement = Statement::Query(Box::new(type_query));
        let (typed, _) = Box::pin(self.planned_columns(session, &mut type_statement, None)).await?;
        let column_types = typed
            .iter()
            .map(|column| crate::model::types::SnowflakeType::from_result_column(column).sql_type())
            .collect::<Vec<_>>();
        let definition = crate::catalog::ViewDefinition {
            name: snowflake_name(&name),
            sql,
            columns_declared: !create.columns.is_empty(),
            columns,
            column_display,
            comment: create.comment.clone(),
            secure: create.secure,
            created_on: Some(chrono::Utc::now().timestamp_millis()),
            column_types,
        };
        self.catalog
            .define_view(&database, &schema, definition)
            .await?;
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateView,
            "View successfully created.",
        ))
    }

    async fn drop_view(
        &self,
        session: &Session,
        names: &[ObjectName],
        if_exists: bool,
    ) -> Result<QueryResult, EmulatorError> {
        for name in names {
            let (database, schema, view) = resolve_table_name(name, session)?;
            if !self.catalog.drop_view(&database, &schema, &view).await && !if_exists {
                return Err(EmulatorError::ObjectNotFound(format!(
                    "{database}.{schema}.{view}"
                )));
            }
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::DropView,
            "Statement executed successfully.",
        ))
    }

    async fn execute_function_command(
        &self,
        session: &Session,
        command: function_parse::FunctionCommand,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        match command {
            function_parse::FunctionCommand::Create => self.create_function(session, sql).await,
            function_parse::FunctionCommand::Drop => self.drop_function(session, sql).await,
            function_parse::FunctionCommand::Alter => self.alter_function(session, sql).await,
            function_parse::FunctionCommand::CommentOn => self.alter_function(session, sql).await,
            function_parse::FunctionCommand::Show | function_parse::FunctionCommand::ShowUser => {
                self.show_functions(session, sql).await
            }
            function_parse::FunctionCommand::Describe => self.describe_function(session, sql).await,
        }
    }

    async fn create_function(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = function_parse::parse_create(sql)?;
        let (database, schema, _) = resolve_table_name(&parsed.name, session)?;
        self.require_namespace(&database, &schema).await?;
        let returns = match parsed.returns {
            function_parse::ParsedReturn::Scalar(data_type) => FunctionReturn::Scalar {
                data_type: data_type.sql_type(),
            },
            function_parse::ParsedReturn::Table(columns) => FunctionReturn::Table {
                columns: columns
                    .iter()
                    .map(|column| FunctionColumn {
                        name: column.name.clone(),
                        data_type: column.data_type.sql_type(),
                    })
                    .collect(),
            },
        };
        let definition = FunctionDefinition {
            // The storage key is lower-cased; the display name follows the
            // identifier rules, so `"MixedCase"` stays mixed case while an
            // unquoted `addone` folds to `ADDONE`.
            name: crate::model::ident::display_object_last(&parsed.name),
            arguments: parsed
                .arguments
                .iter()
                .map(|argument| FunctionArgument {
                    name: argument.name.clone(),
                    data_type: argument.data_type.sql_type(),
                    default: argument.default.clone(),
                })
                .collect(),
            returns,
            body: parsed.body,
            secure: parsed.secure,
            memoizable: parsed.memoizable,
            strict: parsed.strict,
            comment: parsed.comment,
            created_on: Some(chrono::Utc::now().timestamp_millis()),
            last_altered: Some(chrono::Utc::now().timestamp_millis()),
        };
        // A live account refuses a body whose type family does not match the
        // declaration (`090207`), and does it at CREATE.
        udf_rewrite::validate_return_type(session, &definition, &database, &schema).await?;
        let replaced = parsed.or_replace || parsed.or_alter;
        let created = if parsed.temporary {
            // `TEMP FUNCTION` is session-scoped: it lives in the session's
            // namespace beside the temporary tables, so it shadows a permanent
            // function of the same signature and disappears with the session.
            session
                .temp()
                .define_function(&database, &schema, definition.clone(), replaced)?
        } else {
            self.catalog
                .define_function(&database, &schema, definition.clone(), replaced)
                .await?
        };
        if !created {
            if parsed.if_not_exists {
                return Ok(QueryResult::status(
                    Uuid::new_v4().to_string(),
                    StatementKind::CreateFunction,
                    &format!(
                        "Function {} already exists, statement succeeded.",
                        definition.qualified_signature()
                    ),
                ));
            }
            // A live account: `Object 'SIG_NUM3' already exists.` with code
            // 002002 — the name, not the signature, and the object-exists code.
            return Err(EmulatorError::ObjectExists(definition.name.clone()));
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateFunction,
            &format!("Function {} successfully created.", definition.name),
        ))
    }

    async fn drop_function(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = function_parse::parse_drop(sql)?;
        let (database, schema, name) = resolve_table_name(&parsed.name, session)?;
        let signature = crate::catalog::parsed_signature_key(&name, &parsed.arguments);
        // The session's namespace shadows the catalog, so it is dropped first.
        let removed = session.temp().drop_function(&database, &schema, &signature)
            || self
                .catalog
                .drop_function(&database, &schema, &name, &signature)
                .await;
        if !removed && !parsed.if_exists {
            let arguments = parsed
                .arguments
                .iter()
                .map(SnowflakeType::sql_type)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(EmulatorError::ObjectNotFound(format!(
                "{}({arguments})",
                crate::model::ident::display_object_last(&parsed.name)
            )));
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::DropFunction,
            "Statement executed successfully.",
        ))
    }

    /// `ALTER FUNCTION …` and `COMMENT ON FUNCTION … IS '…'`.
    async fn alter_function(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = match function_parse::classify(sql) {
            Some(function_parse::FunctionCommand::CommentOn) => {
                function_parse::parse_comment_on(sql)?
            }
            _ => function_parse::parse_alter(sql)?,
        };
        let (database, schema, name) = resolve_table_name(&parsed.target.name, session)?;
        let signature = crate::catalog::parsed_signature_key(&name, &parsed.target.arguments);
        let outcome = match &parsed.alteration {
            function_parse::FunctionAlteration::Comment(comment) => {
                let comment = comment.clone();
                let change = |definition: &mut FunctionDefinition| {
                    definition.comment = Some(comment.clone());
                };
                if session
                    .temp()
                    .update_function(&database, &schema, &signature, change)
                {
                    true
                } else {
                    self.catalog
                        .update_function(&database, &schema, &name, &signature, change)
                        .await?
                }
            }
            function_parse::FunctionAlteration::Secure => {
                let change = |definition: &mut FunctionDefinition| {
                    definition.secure = true;
                };
                if session
                    .temp()
                    .update_function(&database, &schema, &signature, change)
                {
                    true
                } else {
                    self.catalog
                        .update_function(&database, &schema, &name, &signature, change)
                        .await?
                }
            }
            // `LOG_LEVEL`/`TRACE_LEVEL`/`MAX_BATCH_ROWS` steer the service's own
            // logging and batching; the emulator records nothing, but the
            // statement still has to name an existing overload.
            function_parse::FunctionAlteration::Ignored => {
                session
                    .temp()
                    .function_definition(&database, &schema, &signature)
                    .is_some()
                    || self
                        .catalog
                        .function_definition(&database, &schema, &signature)
                        .await
                        .is_some()
            }
            function_parse::FunctionAlteration::Rename(target) => {
                // The storage key is lower-cased; the display name follows the
                // identifier rules, so `RENAME TO g` shows as `G`.
                let _ = resolve_table_name(target, session)?;
                let new_name = crate::model::ident::display_object_last(target);
                let temporary = session
                    .temp()
                    .rename_function(&database, &schema, &signature, &new_name)?;
                if temporary {
                    true
                } else {
                    self.catalog
                        .rename_function(&database, &schema, &name, &signature, &new_name)
                        .await?
                }
            }
        };
        if !outcome {
            let arguments = parsed
                .target
                .arguments
                .iter()
                .map(SnowflakeType::sql_type)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(EmulatorError::ObjectNotFound(format!(
                "{}({arguments})",
                crate::model::ident::display_object_last(&parsed.target.name)
            )));
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::AlterFunction,
            "Statement executed successfully.",
        ))
    }

    /// `SHOW [USER] FUNCTIONS`: the user functions of the scope's schemas.
    ///
    /// `SHOW FUNCTIONS` lists the system functions too in Snowflake. The
    /// emulator has no authoritative list of the built-ins it answers, so both
    /// forms return the user functions with `is_builtin = 'N'`; the deviation is
    /// recorded in `docs/user-defined-functions.md`.
    async fn show_functions(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = function_parse::parse_show(sql)?;
        let scope = match &parsed.scope {
            function_parse::FunctionScope::Schema { database, schema } => {
                let database = database.clone().unwrap_or_else(|| session.database.clone());
                let schema = schema.clone().unwrap_or_else(|| session.schema.clone());
                // A namespace the statement named but that does not exist is an
                // error in Snowflake, not an empty listing.
                if parsed.names_database() {
                    self.require_database(&database).await?;
                }
                if parsed.names_schema() {
                    self.require_schema(&database, &schema).await?;
                }
                vec![(database, schema)]
            }
            function_parse::FunctionScope::Database { database } => {
                let database = database.clone().unwrap_or_else(|| session.database.clone());
                if parsed.names_database() {
                    self.require_database(&database).await?;
                }
                self.catalog
                    .schema_names(&database)
                    .await
                    .into_iter()
                    .map(|schema| (database.clone(), schema))
                    .collect()
            }
            function_parse::FunctionScope::Account => {
                let mut scopes = Vec::new();
                for database in self.catalog.database_names().await {
                    for schema in self.catalog.schema_names(&database).await {
                        scopes.push((database.clone(), schema));
                    }
                }
                scopes
            }
        };
        let mut rows = Vec::new();
        for (database, schema) in scope {
            // A temporary function shadows a permanent one with the same
            // signature in this session, as a temporary table does.
            let mut definitions = session.temp().function_definitions(&database, &schema);
            for permanent in self.catalog.function_definitions(&database, &schema).await {
                if !definitions
                    .iter()
                    .any(|temporary| temporary.signature_key() == permanent.signature_key())
                {
                    definitions.push(permanent);
                }
            }
            definitions.sort_by_key(FunctionDefinition::call_signature);
            for definition in definitions {
                if let Some(pattern) = &parsed.like
                    && !select_rewrite::like_matches(
                        &pattern.to_uppercase(),
                        &definition.name.to_uppercase(),
                    )
                {
                    continue;
                }
                // `min_num_arguments`/`max_num_arguments` are both the declared
                // argument count on a live account, even when an argument has a
                // DEFAULT (`WITH_DEFAULT(NUMBER, DEFAULT NUMBER)` reports 2, 2).
                let arguments = definition.arguments.len().to_string();
                rows.push(vec![
                    format_created_on(definition.created_on),
                    definition.name.clone(),
                    schema.to_uppercase(),
                    "N".to_string(),
                    "N".to_string(),
                    "N".to_string(),
                    arguments.clone(),
                    arguments,
                    definition.show_arguments(),
                    definition
                        .comment
                        .clone()
                        .unwrap_or_else(|| "user-defined function".to_string()),
                    database.to_uppercase(),
                    if definition.returns.is_table() {
                        "Y".to_string()
                    } else {
                        "N".to_string()
                    },
                    "N".to_string(),
                    if definition.secure {
                        "Y".to_string()
                    } else {
                        "N".to_string()
                    },
                    String::new(),
                    String::new(),
                    "N".to_string(),
                    "SQL".to_string(),
                    if definition.memoizable {
                        "Y".to_string()
                    } else {
                        "N".to_string()
                    },
                    "N".to_string(),
                    "N".to_string(),
                ]);
            }
        }
        Ok(string_result(
            StatementKind::ShowFunctions,
            &[
                "created_on",
                "name",
                "schema_name",
                "is_builtin",
                "is_aggregate",
                "is_ansi",
                "min_num_arguments",
                "max_num_arguments",
                "arguments",
                "description",
                "catalog_name",
                "is_table_function",
                "valid_for_clustering",
                "is_secure",
                "secrets",
                "external_access_integrations",
                "is_external_function",
                "language",
                "is_memoizable",
                "is_data_metric",
                // Live `SHOW USER FUNCTIONS` has a 21st column.
                "is_ai_function",
            ],
            rows,
        ))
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

    async fn describe_function(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<QueryResult, EmulatorError> {
        let parsed = function_parse::parse_describe(sql)?;
        let (database, schema, name) = resolve_table_name(&parsed.name, session)?;
        let signature = crate::catalog::parsed_signature_key(&name, &parsed.arguments);
        let definition = match session
            .temp()
            .function_definition(&database, &schema, &signature)
        {
            Some(temporary) => Some(temporary),
            None => {
                self.catalog
                    .function_definition(&database, &schema, &signature)
                    .await
            }
        };
        let Some(definition) = definition else {
            let arguments = parsed
                .arguments
                .iter()
                .map(SnowflakeType::sql_type)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(EmulatorError::ObjectNotFound(format!(
                "{}({arguments})",
                crate::model::ident::display_object_last(&parsed.name)
            )));
        };
        let rows = vec![
            vec!["signature".to_string(), definition.signature_display()],
            vec!["returns".to_string(), definition.returns.display()],
            vec!["language".to_string(), "SQL".to_string()],
            vec!["body".to_string(), definition.body.clone()],
        ];
        Ok(string_result(
            StatementKind::DescribeFunction,
            &["property", "value"],
            rows,
        ))
    }

    async fn execute_alter_session(
        &self,
        session: &mut Session,
        set: bool,
        options: &KeyValueOptions,
    ) -> Result<QueryResult, EmulatorError> {
        // Setting `AUTOCOMMIT` commits an open transaction first, whatever the
        // new value is and even when it is the value already in effect
        // (`sql-reference/transactions`). `UNSET` changes the value too, so it is
        // treated the same way; only `SET` is documented.
        if options
            .options
            .iter()
            .any(|option| option.option_name.eq_ignore_ascii_case("AUTOCOMMIT"))
        {
            session.commit_transaction().await?;
        }
        // Validate the whole list first, then apply it: `ALTER SESSION SET
        // TIMEZONE = 'UTC', AUTOCOMMIT = FALSE` must not change the timezone and
        // then fail. A parameter this emulator does not implement is an error
        // rather than a silent no-op — Snowflake rejects a name that is not a
        // parameter, and accepting `AUTOCOMMIT = FALSE` while doing nothing is
        // worse than saying so.
        let mut to_apply: Vec<(String, String)> = Vec::with_capacity(options.options.len());
        for option in &options.options {
            let name = option.option_name.to_uppercase();
            let known = if set {
                let value = session_option_value(option).ok_or_else(|| {
                    EmulatorError::Sql(format!(
                        "ALTER SESSION SET {} requires a value",
                        option.option_name
                    ))
                })?;
                session.validate_parameter(&name, &value)?
            } else {
                Session::knows_parameter(&name)
            };
            if !known {
                return Err(EmulatorError::Unsupported(format!(
                    "the session parameter {name} is not implemented"
                )));
            }
            if set {
                // `validate_parameter` only accepted a name that has a value.
                if let Some(value) = session_option_value(option) {
                    to_apply.push((name, value));
                }
            }
        }
        for (name, value) in &to_apply {
            if !session.apply_parameter(name, value)? {
                return Err(EmulatorError::Unsupported(format!(
                    "the session parameter {name} is not implemented"
                )));
            }
        }
        if !set {
            for option in &options.options {
                let name = option.option_name.to_uppercase();
                session.reset_parameter(&name)?;
            }
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::Unknown,
            "Statement executed successfully.",
        ))
    }

    async fn execute_set(
        &self,
        session: &mut Session,
        set: &Set,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let status = || {
            QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::Unknown,
                "Statement executed successfully.",
            )
        };
        match set {
            Set::SingleAssignment {
                scope,
                hivevar,
                variable,
                values,
            } => {
                if scope.is_some() || *hivevar {
                    return Err(EmulatorError::Unsupported(format!(
                        "SET statement is not supported: {set}"
                    )));
                }
                // `SET <name>` with no value is the engine-internal form of
                // `UNSET <name>` — see [`variables::unset_statement`].
                if values.is_empty() {
                    self.unset_variables(session, std::slice::from_ref(variable))
                        .await?;
                    return Ok(status());
                }
                let [value] = values.as_slice() else {
                    // `SET a = 1, b = 2` parses as one assignment with two values.
                    // Snowflake documents only the parenthesised multi-assignment,
                    // so point at it rather than reporting a value-count rule.
                    return Err(EmulatorError::Sql(
                        "SET assigns one value per variable; use SET (a, b) = (1, 2) to assign several at once"
                            .to_string(),
                    ));
                };
                self.assign_variables(
                    session,
                    request,
                    std::slice::from_ref(variable),
                    std::slice::from_ref(value),
                )
                .await?;
                Ok(status())
            }
            // `SET (min, max) = (40, 70)`
            // (<https://docs.snowflake.com/en/sql-reference/sql/set>).
            Set::ParenthesizedAssignments { variables, values } => {
                if variables.len() != values.len() {
                    return Err(EmulatorError::Sql(format!(
                        "SET defines {} variable(s) but {} value(s) were given",
                        variables.len(),
                        values.len()
                    )));
                }
                self.assign_variables(session, request, variables, values)
                    .await?;
                Ok(status())
            }
            // MySQL's comma-separated form; Snowflake documents the
            // parenthesised one, and both assign the same way.
            Set::MultipleAssignments { assignments } => {
                let mut variables = Vec::with_capacity(assignments.len());
                let mut values = Vec::with_capacity(assignments.len());
                for assignment in assignments {
                    if assignment.scope.is_some() {
                        return Err(EmulatorError::Unsupported(format!(
                            "SET statement is not supported: {set}"
                        )));
                    }
                    variables.push(assignment.name.clone());
                    values.push(assignment.value.clone());
                }
                self.assign_variables(session, request, &variables, &values)
                    .await?;
                Ok(status())
            }
            Set::SetTimeZone { value, .. } => {
                let value = session_value_from_expr(value).ok_or_else(|| {
                    EmulatorError::Sql("SET TIME ZONE expects a value".to_string())
                })?;
                session.set_timezone(&value)?;
                Ok(status())
            }
            _ => Err(EmulatorError::Unsupported(format!(
                "SET statement is not supported: {set}"
            ))),
        }
    }

    /// Drop the variables `UNSET <name> [, …]` names.
    ///
    /// `UNSET AUTOCOMMIT` changes the value too, so it commits an open
    /// transaction first, exactly as `SET AUTOCOMMIT` does.
    async fn unset_variables(
        &self,
        session: &mut Session,
        variables: &[ObjectName],
    ) -> Result<(), EmulatorError> {
        let mut names = Vec::with_capacity(variables.len());
        for variable in variables {
            names.push(session_variable_name(variable)?);
        }
        if names
            .iter()
            .any(|name| name.eq_ignore_ascii_case("AUTOCOMMIT"))
        {
            session.commit_transaction().await?;
        }
        for variable in variables {
            let name = session_variable_name(variable)?;
            // `UNSET` of a name that was never set is a no-op, like `DROP … IF
            // EXISTS`: the docs only say the variable is dropped.
            session.variables.remove(&name);
        }
        Ok(())
    }

    /// `SET <name> = <expr>` (single, parenthesised, or comma-separated).
    ///
    /// A single assignment whose name is a session parameter keeps the parameter
    /// meaning — `SET TIMEZONE = 'UTC'` is how Snowflake's own examples spell
    /// `ALTER SESSION SET TIMEZONE`, and the two share one implementation here.
    /// Every other name defines a SQL variable.
    async fn assign_variables(
        &self,
        session: &mut Session,
        request: &ExecuteRequest<'_>,
        variables: &[ObjectName],
        values: &[SqlExpr],
    ) -> Result<(), EmulatorError> {
        let mut names = Vec::with_capacity(variables.len());
        for variable in variables {
            names.push(session_variable_name(variable)?);
        }
        if let ([name], [value]) = (names.as_slice(), values)
            && let Some(raw) = session_value_from_expr(value)
        {
            // `sql-reference/transactions`: setting `AUTOCOMMIT` commits an open
            // transaction first, whatever the new value is.
            if name.eq_ignore_ascii_case("AUTOCOMMIT") {
                session.commit_transaction().await?;
            }
            if session.apply_parameter(name, &raw)? {
                return Ok(());
            }
        }
        // "The value of the variable named max is set based on the old value of
        // min": every right-hand side is evaluated before the first assignment.
        let evaluated = self.evaluate_variables(session, request, values).await?;
        let now = chrono::Utc::now().timestamp_millis();
        for (name, (literal, text, type_name)) in names.into_iter().zip(evaluated) {
            match session.variables.get_mut(&name) {
                Some(existing) => existing.set_value(literal, text, type_name, now),
                None => {
                    session.variables.insert(
                        name,
                        variables::Variable::new(literal, text, type_name, now),
                    );
                }
            }
        }
        Ok(())
    }

    /// Evaluate `SET` right-hand sides with one `SELECT`, so a variable takes
    /// the type its expression produces (docs, `sql-reference/sql/set`).
    async fn evaluate_variables(
        &self,
        session: &mut Session,
        request: &ExecuteRequest<'_>,
        values: &[SqlExpr],
    ) -> Result<Vec<(SqlExpr, String, String)>, EmulatorError> {
        let projection = values
            .iter()
            .cloned()
            .map(SelectItem::UnnamedExpr)
            .collect::<Vec<_>>();
        let query = variables::select_statement(projection);
        let result = self
            .execute_query(session, &query, StatementKind::Select, request)
            .await?;
        let batch = result
            .batches
            .first()
            .ok_or_else(|| EmulatorError::Sql("SET did not produce a value".to_string()))?;
        if batch.num_rows() != 1 {
            return Err(EmulatorError::Sql(format!(
                "SET expects a single value, got {} rows",
                batch.num_rows()
            )));
        }
        let mut evaluated = Vec::with_capacity(values.len());
        for (index, column) in result.columns.iter().enumerate() {
            let array = batch.column(index);
            // `SELECT NULL` plans to a `Null` column. Arrow's `is_null` reports
            // false for a `NullArray`, so the column type is what decides here.
            let null = matches!(array.data_type(), DataType::Null) || array.is_null(0);
            let (kind, text) = if null {
                (variables::LiteralKind::Null, String::new())
            } else {
                let kind = variables::literal_kind(&column.wire_type)?;
                let text = variables::value_text(array.as_ref(), 0, &kind)?;
                (kind, text)
            };
            variables::check_value_size(&kind, &text)?;
            let (literal, type_name) = variables::literal_for(&kind, &text)?;
            evaluated.push((literal, text, type_name));
        }
        Ok(evaluated)
    }

    /// `SHOW VARIABLES [ LIKE '<pattern>' ]` — the variables of this session,
    /// by name (<https://docs.snowflake.com/en/sql-reference/sql/show-variables>).
    async fn show_variables(
        &self,
        session: &Session,
        filter: Option<&datafusion::sql::sqlparser::ast::ShowStatementFilter>,
    ) -> Result<QueryResult, EmulatorError> {
        let pattern = match filter {
            None => None,
            Some(datafusion::sql::sqlparser::ast::ShowStatementFilter::Like(pattern)) => {
                Some(pattern.clone())
            }
            Some(other) => {
                return Err(EmulatorError::Unsupported(format!(
                    "SHOW VARIABLES {other} is not supported"
                )));
            }
        };
        let utc = chrono::DateTime::from_timestamp_millis;
        let mut rows = Vec::with_capacity(session.variables.len());
        for (name, variable) in &session.variables {
            // "The filter uses case-insensitive pattern matching" (docs).
            if let Some(pattern) = &pattern
                && !str_semantics::like_match(name, pattern, None, true)
            {
                continue;
            }
            let created = utc(variable.created_on)
                .map(|time| show_timestamp(time, &session.timezone))
                .unwrap_or_default();
            let updated = utc(variable.updated_on)
                .map(|time| show_timestamp(time, &session.timezone))
                .unwrap_or_default();
            rows.push(vec![
                session.session_id.to_string(),
                created,
                updated,
                name.clone(),
                variable.text().to_string(),
                variable.type_name().to_string(),
                String::new(),
            ]);
            // `SHOW` returns "a maximum of ten thousand records"
            // (`sql-reference/sql/show-variables`, usage notes).
            if rows.len() == SHOW_ROW_LIMIT {
                break;
            }
        }
        Ok(string_result(
            StatementKind::Show,
            &[
                "session_id",
                "created_on",
                "updated_on",
                "name",
                "value",
                "type",
                "comment",
            ],
            rows,
        ))
    }

    async fn execute_use(
        &self,
        session: &mut Session,
        use_statement: &Use,
    ) -> Result<QueryResult, EmulatorError> {
        match use_statement {
            Use::Database(name) => {
                let database = ast_helpers::last_ident_key(name);
                crate::catalog::validate_path_identifier("database", &database)?;
                // Snowflake refuses to switch to a database that does not exist.
                self.require_namespace_database(&database).await?;
                session.use_database(&database)?;
            }
            Use::Schema(name) => {
                let parts = ast_helpers::object_name_parts(name);
                match parts.as_slice() {
                    [schema] => {
                        crate::catalog::validate_path_identifier("schema", schema)?;
                        self.require_namespace(&session.database, schema).await?;
                        session.use_schema(schema)?;
                    }
                    [database, schema] => {
                        crate::catalog::validate_path_identifier("database", database)?;
                        crate::catalog::validate_path_identifier("schema", schema)?;
                        self.require_namespace(database, schema).await?;
                        session.use_database(database)?;
                        session.use_schema(schema)?;
                    }
                    _ => {
                        return Err(EmulatorError::InvalidIdentifier(format!(
                            "USE SCHEMA {name}"
                        )));
                    }
                }
            }
            Use::Warehouse(name) => {
                session.warehouse = ast_helpers::last_ident_key(name).to_uppercase();
                session.rebuild_context()?;
            }
            Use::Role(name) => {
                session.role = ast_helpers::last_ident_key(name).to_uppercase();
                session.rebuild_context()?;
            }
            _ => {}
        }
        // Snowflake reports "Statement executed successfully." rather than an
        // empty result, and a result set with neither columns nor rows cannot be
        // decoded by the driver's arrow reader.
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::Use,
            "Statement executed successfully.",
        ))
    }

    async fn create_database(
        &self,
        session: &Session,
        name: &ObjectName,
        if_not_exists: bool,
        or_replace: bool,
        transient: bool,
        clone: Option<&ObjectName>,
        clone_clause: Option<&str>,
    ) -> Result<QueryResult, EmulatorError> {
        let database = ast_helpers::last_ident_key(name);
        crate::catalog::validate_path_identifier("database", &database)?;
        if let Some(clone) = clone {
            if clone_clause.is_some() {
                return Err(EmulatorError::Unsupported(
                    "CREATE DATABASE ... CLONE with AT|BEFORE is not implemented".to_string(),
                ));
            }
            let source = ast_helpers::last_ident_key(clone);
            if if_not_exists
                && self
                    .catalog
                    .database_names()
                    .await
                    .iter()
                    .any(|candidate| candidate == &crate::catalog::normalize(&database))
            {
                return Ok(QueryResult::status(
                    Uuid::new_v4().to_string(),
                    StatementKind::CreateDatabase,
                    "Statement executed successfully.",
                ));
            }
            self.catalog
                .clone_database(&source, &database, or_replace)
                .await?;
            let _ = session;
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateDatabase,
                "Statement executed successfully.",
            ));
        }
        let exists = self
            .catalog
            .database_names()
            .await
            .iter()
            .any(|candidate| candidate == &crate::catalog::normalize(&database));
        if exists {
            if !if_not_exists && !or_replace {
                return Err(EmulatorError::Sql(format!(
                    "Database '{database}' already exists."
                )));
            }
            if or_replace {
                let _ = self.catalog.drop_database(&database).await?;
            }
        }
        let _ = self.catalog.ensure_database(&database).await?;
        if transient {
            self.catalog.set_database_transient(&database, true).await?;
        }
        // Snowflake creates a PUBLIC schema in every new database.
        let _ = self.catalog.ensure_schema(&database, "PUBLIC").await?;
        let _ = session;
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateDatabase,
            "Statement executed successfully.",
        ))
    }

    async fn create_schema(
        &self,
        session: &Session,
        name: &SchemaName,
        if_not_exists: bool,
        transient_schemas: &std::collections::HashSet<String>,
        clone: Option<&ObjectName>,
        clone_clause: Option<&str>,
    ) -> Result<QueryResult, EmulatorError> {
        let object_name = match name {
            SchemaName::Simple(name) => name,
            SchemaName::NamedAuthorization(name, _) => name,
            SchemaName::UnnamedAuthorization(_) => {
                return Err(EmulatorError::Unsupported(
                    "CREATE SCHEMA AUTHORIZATION is not supported".to_string(),
                ));
            }
        };
        let (database, schema) = resolve_schema_name(object_name, session)?;
        if schema.eq_ignore_ascii_case("information_schema") {
            return Err(EmulatorError::Unsupported(
                "INFORMATION_SCHEMA is read-only".to_string(),
            ));
        }
        if let Some(clone) = clone {
            if clone_clause.is_some() {
                return Err(EmulatorError::Unsupported(
                    "CREATE SCHEMA ... CLONE with AT|BEFORE is not implemented".to_string(),
                ));
            }
            let (source_database, source_schema) = resolve_schema_name(clone, session)?;
            let existing = self
                .catalog
                .schema_names(&database)
                .await
                .iter()
                .any(|candidate| candidate == &crate::catalog::normalize(&schema));
            if existing && if_not_exists {
                return Ok(QueryResult::status(
                    Uuid::new_v4().to_string(),
                    StatementKind::CreateSchema,
                    "Statement executed successfully.",
                ));
            }
            self.catalog
                .clone_schema(&source_database, &source_schema, &database, &schema, false)
                .await?;
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateSchema,
                "Statement executed successfully.",
            ));
        }
        let existing = self
            .catalog
            .schema_names(&database)
            .await
            .iter()
            .any(|candidate| candidate == &crate::catalog::normalize(&schema));
        if existing && !if_not_exists {
            return Err(EmulatorError::Sql(format!(
                "Schema '{database}.{schema}' already exists."
            )));
        }
        let _ = self.catalog.ensure_schema(&database, &schema).await?;
        // The `TRANSIENT` keyword is recovered from the pre-parse rewrite.
        let transient = transient_schemas.contains(&schema.to_lowercase())
            || transient_schemas.contains(&format!(
                "{}.{}",
                database.to_lowercase(),
                schema.to_lowercase()
            ));
        if transient {
            self.catalog
                .set_schema_transient(&database, &schema, true)
                .await?;
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateSchema,
            "Statement executed successfully.",
        ))
    }

    async fn create_table(
        &self,
        session: &mut Session,
        create: &datafusion::sql::sqlparser::ast::CreateTable,
        request: &ExecuteRequest<'_>,
        clone_clause: Option<&str>,
    ) -> Result<QueryResult, EmulatorError> {
        let (database, schema, table) = resolve_table_name(&create.name, session)?;
        if create.or_replace && create.if_not_exists {
            return Err(EmulatorError::Sql(
                "The OR REPLACE and IF NOT EXISTS clauses are mutually exclusive.".to_string(),
            ));
        }
        let properties = table_properties(create)?;
        let temporary = properties.kind == TableKind::Temporary;
        if !temporary {
            self.require_namespace(&database, &schema).await?;
            // A table and a view cannot share a name in Snowflake.
            if self
                .catalog
                .view_definition(&database, &schema, &table)
                .await
                .is_some()
            {
                return Err(EmulatorError::Sql(format!(
                    "Object '{}' already exists as VIEW{}",
                    table,
                    if create.or_replace {
                        "; drop the view first"
                    } else {
                        ""
                    }
                )));
            }
        }
        // `IF NOT EXISTS` for a temporary table only looks at the temporary
        // namespace: a permanent table of the same name is shadowed, not
        // replaced, and Snowflake still creates the temporary one.
        let exists = if temporary {
            session
                .temp()
                .table_provider(&database, &schema, &table)
                .await
                .is_some()
        } else {
            self.table_exists(session, &database, &schema, &table).await
        };
        if create.if_not_exists && exists {
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateTable,
                format!(
                    "Table {} already exists, statement succeeded.",
                    properties.display(&table)
                )
                .as_str(),
            ));
        }

        if let Some(like) = create_like(create)? {
            let (source_database, source_schema, source_table) =
                resolve_table_name(&like, session)?;
            let source = self
                .table_provider(session, &source_database, &source_schema, &source_table)
                .await?;
            let mut columns = self.catalog.columns_of(&source, &source_table)?;
            let mut properties = properties.clone();
            // `LIKE` copies the column definitions, their constraints, and the
            // source table's clustering key (create-table.md, "Usage notes").
            if let Some(source) = (source.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>() {
                properties.constraints = source.properties().constraints.clone();
                properties.cluster_by = source.properties().cluster_by.clone();
            }
            if properties.constraints.is_empty() {
                properties.constraints = TableProperties::derived_constraints(&columns);
            }
            normalize_check_constraints(session, &mut properties.constraints)?;
            if like_excludes_defaults(create) {
                for column in &mut columns {
                    column.default_sql = None;
                    column.identity = None;
                }
            }
            self.validate_check_definitions_for_columns(
                session,
                &table,
                &columns,
                &properties.constraints,
            )
            .await?;
            self.create_table_target(
                session,
                temporary,
                &database,
                &schema,
                &table,
                columns,
                properties.clone(),
                create.or_replace,
            )
            .await?;
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateTable,
                format!("Table {} successfully created.", properties.display(&table)).as_str(),
            ));
        }

        if let Some(clone) = &create.clone {
            let (source_database, source_schema, source_table) =
                resolve_table_name(clone, session)?;
            let source = self
                .table_provider(session, &source_database, &source_schema, &source_table)
                .await?;
            let Some(source_provider) =
                (source.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                return Err(EmulatorError::Unsupported(
                    "only Delta-backed tables can be cloned".to_string(),
                ));
            };
            let mut source_path = if session
                .temp()
                .table_provider(&source_database, &source_schema, &source_table)
                .await
                .is_some()
            {
                session
                    .temp()
                    .path(&source_database, &source_schema, &source_table)
            } else {
                self.catalog
                    .table_path(&source_database, &source_schema, &source_table)
            };
            let mut columns = self.catalog.columns_of(&source, &source_table)?;
            // A clone keeps the source table's definition (clustering key,
            // comment, retention, constraints); only the name and the table kind
            // come from this statement.
            let mut clone_properties = source_provider.properties().clone();
            // `CLONE ... AT|BEFORE` uses the same history-aware resolution as a
            // query, including pre-rebuild snapshots.
            let version = match clone_clause {
                Some(clause_text) => {
                    let clause = time_travel::parse_clone_clause(clause_text)?;
                    let (chosen, resolved) =
                        time_travel::resolve_table(session, source_provider, &clause).await?;
                    source_path = chosen.path().to_path_buf();
                    columns = chosen.columns().to_vec();
                    clone_properties = chosen.properties().clone();
                    Some(resolved)
                }
                None => None,
            };
            clone_properties.display_name = properties.display_name.clone();
            clone_properties.kind = properties.kind;
            if clone_properties.constraints.is_empty() {
                clone_properties.constraints = TableProperties::derived_constraints(&columns);
            }
            normalize_check_constraints(session, &mut clone_properties.constraints)?;
            if temporary {
                if version.is_some() {
                    return Err(EmulatorError::Unsupported(
                        "Time Travel is not available for temporary tables".to_string(),
                    ));
                }
                session
                    .temp()
                    .clone_table(
                        &database,
                        &schema,
                        &table,
                        &source_path,
                        columns,
                        clone_properties,
                        create.or_replace,
                    )
                    .await?;
            } else {
                self.catalog
                    .clone_table(
                        &database,
                        &schema,
                        &table,
                        &source_path,
                        version,
                        columns,
                        clone_properties,
                        create.or_replace,
                    )
                    .await?;
            }
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateTable,
                format!("Table {} successfully created.", properties.display(&table)).as_str(),
            ));
        }

        if let Some(query) = &create.query {
            // The same query normalisation `execute_query` applies, and for a
            // reason: the wildcard expansion and the derived/CTE/view output
            // names it settles have to agree with what the planner will call
            // those fields. Without this pass `SELECT * FROM (SELECT UPPER(g)
            // FROM t) q` expanded to `"upper"` while the plan named the field
            // `upper(t.g)`, so the statement failed with "No field named upper".
            let mut statement = Statement::Query(query.clone());
            let alias_display = crate::model::ident::alias_display(&statement);
            let registered =
                Box::pin(select_rewrite::rewrite_statement(session, &mut statement)).await?;
            let _temporary = select_rewrite::TempTables::new(session.context.clone(), registered);
            let Statement::Query(mut query) = statement else {
                unreachable!("a CREATE TABLE AS query rewrites to a query")
            };
            let scope = select_rewrite::scope_for_query(session, &query).await;
            self.rewrite_set_expr(session, &mut query.body, &scope)
                .await?;
            crate::model::ident::lowercase_quoted_identifiers_in_query(&mut query);
            let (columns, batches, tz_offsets) = self
                .execute_query_data(
                    session,
                    &str_lex::escape_literals(&query.to_string()),
                    request,
                    &alias_display,
                )
                .await?;
            let declared = ctas_columns(create, &columns, session.timestamp_type_mapping)?;
            let batches = attach_tz_offsets(batches, &columns, &tz_offsets)?;
            self.create_table_from_batches_target(
                session,
                temporary,
                &database,
                &schema,
                &table,
                declared,
                properties.clone(),
                batches,
                create.or_replace,
            )
            .await?;
            return Ok(QueryResult::status(
                Uuid::new_v4().to_string(),
                StatementKind::CreateTableAs,
                format!("Table {} successfully created.", properties.display(&table)).as_str(),
            ));
        }

        let columns = create
            .columns
            .iter()
            .map(|column| declared_column(column, session.timestamp_type_mapping))
            .collect::<Result<Vec<_>, _>>()?;
        let columns = apply_table_constraints(columns, &create.constraints)?;
        let mut constraints = collect_constraints(create, &columns)?;
        normalize_check_constraints(session, &mut constraints)?;
        self.validate_check_definitions_for_columns(session, &table, &columns, &constraints)
            .await?;
        let mut properties = properties.clone();
        properties.constraints = constraints;
        self.create_table_target(
            session,
            temporary,
            &database,
            &schema,
            &table,
            columns,
            properties.clone(),
            create.or_replace,
        )
        .await?;
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::CreateTable,
            format!("Table {} successfully created.", properties.display(&table)).as_str(),
        ))
    }

    /// Snowflake requires the database and schema to exist before a table can be
    /// created inside them; the emulator used to create them on demand.
    async fn require_namespace(&self, database: &str, schema: &str) -> Result<(), EmulatorError> {
        self.require_namespace_database(database).await?;
        let schema_key = crate::catalog::normalize(schema);
        if !self
            .catalog
            .schema_names(database)
            .await
            .iter()
            .any(|candidate| candidate == &schema_key)
        {
            return Err(EmulatorError::ObjectNotFound(format!(
                "{database}.{schema}"
            )));
        }
        Ok(())
    }

    async fn require_namespace_database(&self, database: &str) -> Result<(), EmulatorError> {
        let database_key = crate::catalog::normalize(database);
        if !self
            .catalog
            .database_names()
            .await
            .iter()
            .any(|candidate| candidate == &database_key)
        {
            return Err(EmulatorError::ObjectNotFound(database.to_string()));
        }
        Ok(())
    }

    /// `CREATE OR ALTER TABLE`: create the table, or add the columns it declares.
    async fn create_or_alter_table(
        &self,
        session: &mut Session,
        create: &datafusion::sql::sqlparser::ast::CreateTable,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let (database, schema, table) = resolve_table_name(&create.name, session)?;
        if !self.table_exists(session, &database, &schema, &table).await {
            let mut create = create.clone();
            create.or_replace = false;
            create.if_not_exists = false;
            return self.create_table(session, &create, request, None).await;
        }
        let provider = self
            .table_provider(session, &database, &schema, &table)
            .await?;
        let Some(table_provider) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Err(EmulatorError::Unsupported(
                "CREATE OR ALTER TABLE on a view is not supported".to_string(),
            ));
        };
        let existing = table_provider.columns().to_vec();
        let temporary = session
            .temp()
            .table_provider(&database, &schema, &table)
            .await
            .is_some();
        let declared = create
            .columns
            .iter()
            .map(|column| declared_column(column, session.timestamp_type_mapping))
            .collect::<Result<Vec<_>, _>>()?;
        // The statement is the table's target state: columns keep their
        // position, declared ones are updated, undeclared ones are dropped, and
        // new ones are appended.
        let mut columns = Vec::new();
        let mut projection = Vec::new();
        let mut rewrite = false;
        for old in &existing {
            let Some(declared) = declared.iter().find(|column| column.name == old.name) else {
                rewrite = true;
                continue;
            };
            let type_changed = old.snowflake_type != declared.snowflake_type;
            if type_changed {
                rewrite = true;
                projection.push(format!(
                    "CAST({} AS {})",
                    sql_quoted(&old.name),
                    declared.snowflake_type.sql_type()
                ));
            } else {
                projection.push(sql_quoted(&old.name));
            }
            if old.nullable != declared.nullable {
                rewrite = true;
            }
            let mut kept = declared.clone();
            kept.default_locked = old.default_locked || declared.default_locked;
            columns.push(kept);
        }
        for declared in &declared {
            if existing.iter().any(|old| old.name == declared.name) {
                continue;
            }
            let mut added = declared.clone();
            if added.default_sql.is_some() {
                added.default_locked = true;
            }
            if added_column_needs_rewrite(&added) {
                rewrite = true;
            }
            projection.push(added_column_projection(&added)?);
            columns.push(added);
        }
        let mut properties = table_provider.properties().clone();
        properties.constraints = collect_constraints(create, &columns)?;
        normalize_check_constraints(session, &mut properties.constraints)?;
        let declared_properties = table_properties(create)?;
        if declared_properties.comment.is_some() {
            properties.comment = declared_properties.comment;
        }
        if declared_properties.data_retention_time_in_days.is_some() {
            properties.data_retention_time_in_days =
                declared_properties.data_retention_time_in_days;
        }
        if declared_properties
            .max_data_extension_time_in_days
            .is_some()
        {
            properties.max_data_extension_time_in_days =
                declared_properties.max_data_extension_time_in_days;
        }
        if declared_properties.change_tracking.is_some() {
            properties.change_tracking = declared_properties.change_tracking;
        }
        if declared_properties.default_ddl_collation.is_some() {
            properties.default_ddl_collation = declared_properties.default_ddl_collation;
        }
        if declared_properties.enable_schema_evolution.is_some() {
            properties.enable_schema_evolution = declared_properties.enable_schema_evolution;
        }
        if create.cluster_by.is_some() {
            properties.cluster_by = declared_properties.cluster_by;
        }
        apply_constraint_flags(&mut columns, &properties.constraints);
        properties.cluster_by.retain(|expr| {
            expression_columns(expr)
                .iter()
                .all(|name| columns.iter().any(|column| &column.name == name))
        });
        // A check that names a new column cannot be validated against the old
        // table; forcing the rebuild lets the copy validate it atomically.
        let existing_names = existing
            .iter()
            .map(|column| column.name.clone())
            .collect::<std::collections::HashSet<_>>();
        let check_only_existing = |constraint: &ConstraintDefinition| {
            constraint.kind == ConstraintKind::Check
                && constraint
                    .columns
                    .iter()
                    .all(|column| existing_names.contains(column))
        };
        if properties.constraints.iter().any(|constraint| {
            constraint.kind == ConstraintKind::Check && !check_only_existing(constraint)
        }) {
            rewrite = true;
        }
        let old_checks = properties
            .constraints
            .iter()
            .filter(|constraint| check_only_existing(constraint))
            .cloned()
            .collect::<Vec<_>>();
        self.validate_check_definitions(session, table_provider, &table, &old_checks)
            .await?;
        for (index, constraint) in properties.constraints.iter().enumerate() {
            if !check_only_existing(constraint) {
                continue;
            }
            let expression = constraint
                .enforced_sql
                .as_ref()
                .or(constraint.expression.as_ref());
            if let Some(expression) = expression {
                let name = constraint.resolved_name(&table, index);
                self.validate_check_expression(
                    session, &database, &schema, &table, expression, &name,
                )
                .await?;
            }
        }
        if rewrite {
            self.rebuild_table(
                session, &database, &schema, &table, temporary, columns, properties, projection,
            )
            .await?;
        } else {
            if columns.len() > existing.len() {
                self.add_columns(
                    session,
                    &database,
                    &schema,
                    &table,
                    table_provider,
                    columns[existing.len()..].to_vec(),
                )
                .await?;
            }
            self.update_table_metadata(
                session,
                temporary,
                &database,
                &schema,
                &table,
                &columns,
                &properties,
            )
            .await?;
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::AlterTable,
            format!(
                "Table {} successfully altered.",
                crate::model::ident::display_object_last(&create.name)
            )
            .as_str(),
        ))
    }

    async fn table_exists(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        table: &str,
    ) -> bool {
        if session
            .table_provider(database, schema, table)
            .await
            .is_ok()
        {
            return true;
        }
        self.catalog
            .table_names(database, schema)
            .await
            .iter()
            .any(|candidate| candidate == &crate::catalog::normalize(table))
    }

    /// Look up a table in the session's temporary tables first, then the shared
    /// catalog.
    /// Look a table up the way the session sees it, temporary tables first.
    ///
    /// The metadata rewrites (JSON, FLATTEN, timezone offsets, INSERT defaults)
    /// have to resolve the same object DataFusion will plan, otherwise a
    /// temporary table that shadows a permanent one is described by the
    /// permanent table's columns.
    pub(crate) async fn lookup_table_provider(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Option<Arc<dyn datafusion::datasource::TableProvider>> {
        session.table_provider(database, schema, table).await.ok()
    }

    async fn table_provider(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        table: &str,
    ) -> Result<Arc<dyn datafusion::datasource::TableProvider>, EmulatorError> {
        session.table_provider(database, schema, table).await
    }

    async fn create_table_target(
        &self,
        session: &Session,
        temporary: bool,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        if temporary {
            return session
                .temp()
                .create_table(database, schema, table, columns, properties, or_replace)
                .await;
        }
        self.catalog
            .create_table(database, schema, table, columns, properties, or_replace)
            .await
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the arguments are the statement context the caller already holds; bundling them would only move the unpacking"
    )]
    async fn create_table_from_batches_target(
        &self,
        session: &Session,
        temporary: bool,
        database: &str,
        schema: &str,
        table: &str,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        batches: Vec<RecordBatch>,
        or_replace: bool,
    ) -> Result<(), EmulatorError> {
        if temporary {
            return session
                .temp()
                .create_table_from_batches(
                    database, schema, table, columns, properties, batches, or_replace,
                )
                .await;
        }
        self.catalog
            .create_table_from_batches(
                database, schema, table, columns, properties, batches, or_replace,
            )
            .await
    }

    async fn drop_objects(
        &self,
        session: &Session,
        object_type: &ObjectType,
        if_exists: bool,
        names: &[ObjectName],
    ) -> Result<QueryResult, EmulatorError> {
        for name in names {
            match object_type {
                ObjectType::Table | ObjectType::View => {
                    let (database, schema, table) = resolve_table_name(name, session)?;
                    let removed = session
                        .temp()
                        .drop_table(&database, &schema, &table)
                        .await?
                        || self.catalog.drop_table(&database, &schema, &table).await?;
                    if !removed && !if_exists {
                        return Err(EmulatorError::ObjectNotFound(format!(
                            "{database}.{schema}.{table}"
                        )));
                    }
                }
                ObjectType::Schema => {
                    let (database, schema) = resolve_schema_name(name, session)?;
                    session.temp().drop_schema(&database, &schema)?;
                    let removed = self.catalog.drop_schema(&database, &schema).await?;
                    if !removed && !if_exists {
                        return Err(EmulatorError::ObjectNotFound(format!(
                            "{database}.{schema}"
                        )));
                    }
                }
                ObjectType::Database => {
                    let database = ast_helpers::last_ident_key(name);
                    crate::catalog::validate_path_identifier("database", &database)?;
                    session.temp().drop_database(&database)?;
                    let removed = self.catalog.drop_database(&database).await?;
                    if !removed && !if_exists {
                        return Err(EmulatorError::ObjectNotFound(database));
                    }
                }
                other => {
                    return Err(EmulatorError::Unsupported(format!(
                        "DROP {other} is not supported"
                    )));
                }
            }
        }
        Ok(QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::DropTable,
            "Statement executed successfully.",
        ))
    }

    async fn alter_table(
        &self,
        session: &mut Session,
        name: &ObjectName,
        operations: &[AlterTableOperation],
        if_exists: bool,
        add_column_if_not_exists: &[String],
    ) -> Result<QueryResult, EmulatorError> {
        let (database, schema, table) = resolve_table_name(name, session)?;
        let temporary = session
            .temp()
            .table_provider(&database, &schema, &table)
            .await
            .is_some();
        let provider = match self
            .table_provider(session, &database, &schema, &table)
            .await
        {
            Ok(provider) => provider,
            Err(_) if if_exists => return Ok(Self::alter_status()),
            Err(error) => return Err(error),
        };
        let Some(table_provider) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Err(EmulatorError::Unsupported(
                "ALTER TABLE on a non-Delta table".to_string(),
            ));
        };
        let original = table_provider.columns().to_vec();
        let mut columns = original.clone();
        let mut properties = table_provider.properties().clone();
        // Source expression for each target column, in declared order. Populated
        // lazily so a metadata-only ALTER never builds a projection.
        let mut projection: Vec<String> = original
            .iter()
            .map(|column| sql_quoted(&column.name))
            .collect();
        let mut rewrite = false;

        for operation in operations {
            match operation {
                AlterTableOperation::AddColumn {
                    column_def,
                    if_not_exists,
                    ..
                } => {
                    let mut column = declared_column(column_def, session.timestamp_type_mapping)?;
                    let absent = !columns.iter().any(|existing| existing.name == column.name);
                    if !absent {
                        let tolerated = *if_not_exists
                            || add_column_if_not_exists
                                .iter()
                                .any(|name| name == &column.name);
                        if tolerated {
                            continue;
                        }
                        return Err(EmulatorError::Sql(format!(
                            "Column '{}' already exists in table '{}'.",
                            column.display_name(),
                            table
                        )));
                    }
                    column.name = column.name.to_lowercase();
                    let needs_rewrite = added_column_needs_rewrite(&column);
                    let projection_sql = added_column_projection(&column)?;
                    if column.default_sql.is_some() {
                        // `alter-table-column` forbids dropping this default later.
                        column.default_locked = true;
                    }
                    columns.push(column);
                    projection.push(projection_sql);
                    if needs_rewrite {
                        // The existing rows have to receive the default/identity
                        // value (or a NOT NULL column makes the rebuild fail
                        // cleanly instead of leaving an unreadable table).
                        rewrite = true;
                    }
                    let mut definitions = column_constraint_definitions(column_def, &columns)?;
                    if definitions
                        .iter()
                        .any(|constraint| constraint.kind == ConstraintKind::Check)
                    {
                        // The new column only exists on the target, so let the
                        // rebuild validate the check atomically.
                        rewrite = true;
                    }
                    normalize_check_constraints(session, &mut definitions)?;
                    properties.constraints.extend(definitions);
                }
                AlterTableOperation::RenameColumn {
                    old_column_name,
                    new_column_name,
                } => {
                    let old_key = old_column_name.value.to_lowercase();
                    let new_key = new_column_name.value.to_lowercase();
                    let Some(index) = columns.iter().position(|column| column.name == old_key)
                    else {
                        return Err(EmulatorError::Sql(format!(
                            "Column '{}' does not exist in table '{}'.",
                            old_column_name.value, table
                        )));
                    };
                    if columns
                        .iter()
                        .any(|column| column.name == new_key && column.name != old_key)
                    {
                        return Err(EmulatorError::Sql(format!(
                            "Column '{}' already exists in table '{}'.",
                            new_column_name.value, table
                        )));
                    }
                    if properties
                        .cluster_by
                        .iter()
                        .any(|expr| expression_references_column(expr, &old_key))
                    {
                        return Err(EmulatorError::Sql(format!(
                            "Cannot rename column '{}' because it is part of a clustering key.",
                            old_column_name.value
                        )));
                    }
                    rename_identifier_in_metadata(
                        &mut columns,
                        &mut properties,
                        &old_key,
                        &new_key,
                    );
                    columns[index].name = new_key;
                    columns[index].display =
                        Some(crate::model::ident::display_ident(new_column_name));
                    rewrite = true;
                }
                AlterTableOperation::DropColumn {
                    column_names,
                    if_exists,
                    ..
                } => {
                    for column_name in column_names {
                        let key = column_name.value.to_lowercase();
                        let Some(index) = columns.iter().position(|column| column.name == key)
                        else {
                            if *if_exists {
                                continue;
                            }
                            return Err(EmulatorError::Sql(format!(
                                "Column '{}' does not exist in table '{}'.",
                                column_name.value, table
                            )));
                        };
                        columns.remove(index);
                        projection.remove(index);
                        properties
                            .constraints
                            .retain(|constraint| !constraint.columns.contains(&key));
                        properties
                            .cluster_by
                            .retain(|expr| !expression_references_column(expr, &key));
                        rewrite = true;
                    }
                    if columns.is_empty() {
                        return Err(EmulatorError::Unsupported(
                            "a table must keep at least one column".to_string(),
                        ));
                    }
                }
                AlterTableOperation::AlterColumn { column_name, op } => {
                    let key = column_name.value.to_lowercase();
                    let Some(index) = columns.iter().position(|column| column.name == key) else {
                        return Err(EmulatorError::Sql(format!(
                            "Column '{}' does not exist in table '{}'.",
                            column_name.value, table
                        )));
                    };
                    match op {
                        datafusion::sql::sqlparser::ast::AlterColumnOperation::SetNotNull => {
                            columns[index].nullable = false;
                            rewrite = true;
                        }
                        datafusion::sql::sqlparser::ast::AlterColumnOperation::DropNotNull => {
                            columns[index].nullable = true;
                            rewrite = true;
                        }
                        datafusion::sql::sqlparser::ast::AlterColumnOperation::SetDefault {
                            value,
                        } => {
                            // `create-table`: "DEFAULT and AUTOINCREMENT are mutually
                            // exclusive", whether the default is declared with the
                            // column or attached to it later.
                            let mut candidate = columns[index].clone();
                            candidate.default_sql = Some(value.to_string());
                            check_default_and_identity(&candidate)?;
                            columns[index] = candidate;
                        }
                        datafusion::sql::sqlparser::ast::AlterColumnOperation::DropDefault => {
                            if columns[index].default_locked {
                                return Err(EmulatorError::Sql(format!(
                                    "Cannot drop the default value of column '{}' because it was added to an existing table with a default",
                                    columns[index].display_name()
                                )));
                            }
                            columns[index].default_sql = None;
                        }
                        datafusion::sql::sqlparser::ast::AlterColumnOperation::SetDataType {
                            data_type,
                            ..
                        } => {
                            let new_type = SnowflakeType::from_sql_with_mapping(
                                data_type,
                                session.timestamp_type_mapping,
                            )?;
                            // `alter-table-column`: the target type must be NUMBER
                            // or a text type, and a text column can only widen.
                            let allowed = matches!(
                                new_type,
                                SnowflakeType::Number { .. } | SnowflakeType::Text { .. }
                            );
                            if !allowed {
                                return Err(EmulatorError::Unsupported(format!(
                                    "ALTER COLUMN ... SET DATA TYPE {} is not supported: only NUMBER and text types can be changed",
                                    new_type.sql_type()
                                )));
                            }
                            if let (
                                SnowflakeType::Text { length: old_length },
                                SnowflakeType::Text { length: new_length },
                            ) = (&columns[index].snowflake_type, &new_type)
                            {
                                let old_length = old_length
                                    .unwrap_or(crate::model::types::DEFAULT_VARCHAR_LENGTH);
                                let new_length = new_length
                                    .unwrap_or(crate::model::types::DEFAULT_VARCHAR_LENGTH);
                                if new_length < old_length {
                                    return Err(EmulatorError::Sql(format!(
                                        "Cannot reduce the length of column '{}' from {} to {}",
                                        columns[index].display_name(),
                                        old_length,
                                        new_length
                                    )));
                                }
                            }
                            if new_type != columns[index].snowflake_type {
                                let cast = format!(
                                    "CAST({} AS {})",
                                    projection[index],
                                    new_type.sql_type()
                                );
                                columns[index].snowflake_type = new_type;
                                projection[index] = cast;
                                rewrite = true;
                            }
                        }
                        other => {
                            return Err(EmulatorError::Unsupported(format!(
                                "ALTER TABLE ... ALTER COLUMN {other:?} is not supported"
                            )));
                        }
                    }
                }
                AlterTableOperation::AddConstraint { constraint, .. } => {
                    let Some(mut definition) = constraint_definition(constraint, &columns)? else {
                        return Err(EmulatorError::Unsupported(
                            "constraint type is not implemented".to_string(),
                        ));
                    };
                    normalize_check_constraints(session, std::slice::from_mut(&mut definition))?;
                    if let Some(name) = &definition.name
                        && constraint_index(&properties.constraints, &table, name).is_some()
                    {
                        return Err(EmulatorError::Sql(format!(
                            "Constraint '{name}' already exists."
                        )));
                    }
                    if definition.kind == ConstraintKind::Check {
                        // `ALTER TABLE ... ADD CONSTRAINT ... CHECK` validates the
                        // rows already in the table (ENABLE VALIDATE is the
                        // default for CHECK constraints).
                        let index = properties.constraints.len();
                        let name = definition.resolved_name(&table, index);
                        self.validate_check_definitions(
                            session,
                            table_provider,
                            &table,
                            std::slice::from_ref(&definition),
                        )
                        .await?;
                        let expression = definition
                            .enforced_sql
                            .as_ref()
                            .or(definition.expression.as_ref());
                        if let Some(expression) = expression {
                            self.validate_check_expression(
                                session, &database, &schema, &table, expression, &name,
                            )
                            .await?;
                        }
                    }
                    properties.constraints.push(definition);
                }
                AlterTableOperation::DropConstraint {
                    name, if_exists, ..
                } => {
                    let Some(index) =
                        constraint_index(&properties.constraints, &table, &name.value)
                    else {
                        if *if_exists {
                            continue;
                        }
                        return Err(EmulatorError::Sql(format!(
                            "Constraint '{}' does not exist.",
                            name.value
                        )));
                    };
                    properties.constraints.remove(index);
                }
                AlterTableOperation::RenameConstraint { old_name, new_name } => {
                    let Some(index) =
                        constraint_index(&properties.constraints, &table, &old_name.value)
                    else {
                        return Err(EmulatorError::Sql(format!(
                            "Constraint '{}' does not exist.",
                            old_name.value
                        )));
                    };
                    properties.constraints[index].name =
                        Some(crate::model::ident::display_ident(new_name));
                }
                AlterTableOperation::RenameTable { table_name } => {
                    let target = match table_name {
                        datafusion::sql::sqlparser::ast::RenameTableNameKind::To(name)
                        | datafusion::sql::sqlparser::ast::RenameTableNameKind::As(name) => name,
                    };
                    let (to_database, to_schema, to_table) = resolve_table_name(target, session)?;
                    properties.display_name =
                        Some(crate::model::ident::display_object_last(target));
                    if temporary {
                        session
                            .temp()
                            .move_table(
                                &database,
                                &schema,
                                &table,
                                &to_database,
                                &to_schema,
                                &to_table,
                                properties,
                            )
                            .await?;
                    } else {
                        self.catalog
                            .move_table(
                                &database,
                                &schema,
                                &table,
                                &to_database,
                                &to_schema,
                                &to_table,
                                properties,
                            )
                            .await?;
                    }
                    return Ok(Self::alter_status());
                }
                AlterTableOperation::SwapWith { table_name } => {
                    let (other_database, other_schema, other_table) =
                        resolve_table_name(table_name, session)?;
                    if temporary || other_database != database || other_schema != schema {
                        return Err(EmulatorError::Unsupported(
                            "SWAP WITH requires two permanent tables in the same schema"
                                .to_string(),
                        ));
                    }
                    self.catalog
                        .swap_tables(&database, &schema, &table, &other_table)
                        .await?;
                    return Ok(Self::alter_status());
                }
                AlterTableOperation::ClusterBy { exprs } => {
                    properties.cluster_by = exprs.iter().map(|expr| expr.to_string()).collect();
                }
                AlterTableOperation::DropClusteringKey => {
                    properties.cluster_by.clear();
                }
                AlterTableOperation::SuspendRecluster | AlterTableOperation::ResumeRecluster => {}
                AlterTableOperation::SetTblProperties { table_properties } => {
                    apply_alter_markers(&mut columns, &mut properties, table_properties)?;
                }
                other => {
                    return Err(EmulatorError::Unsupported(format!(
                        "ALTER TABLE {other} is not supported"
                    )));
                }
            }
        }

        apply_constraint_flags(&mut columns, &properties.constraints);
        // A column removed by another action cannot stay in the clustering key.
        properties.cluster_by.retain(|expr| {
            expression_columns(expr)
                .iter()
                .all(|name| columns.iter().any(|column| &column.name == name))
        });
        if rewrite {
            debug_assert_eq!(columns.len(), projection.len());
            self.rebuild_table(
                session, &database, &schema, &table, temporary, columns, properties, projection,
            )
            .await?;
            return Ok(Self::alter_status());
        }
        if columns.len() > original.len() {
            self.add_columns(
                session,
                &database,
                &schema,
                &table,
                table_provider,
                columns[original.len()..].to_vec(),
            )
            .await?;
        }
        self.update_table_metadata(
            session,
            temporary,
            &database,
            &schema,
            &table,
            &columns,
            &properties,
        )
        .await?;
        Ok(Self::alter_status())
    }

    fn alter_status() -> QueryResult {
        QueryResult::status(
            Uuid::new_v4().to_string(),
            StatementKind::AlterTable,
            "Statement executed successfully.",
        )
    }

    async fn update_table_metadata(
        &self,
        session: &Session,
        temporary: bool,
        database: &str,
        schema: &str,
        table: &str,
        columns: &[DeclaredColumn],
        properties: &TableProperties,
    ) -> Result<(), EmulatorError> {
        if temporary {
            session
                .temp()
                .update_table_metadata(
                    database,
                    schema,
                    table,
                    columns.to_vec(),
                    properties.clone(),
                )
                .await
        } else {
            self.catalog
                .update_table_metadata(
                    database,
                    schema,
                    table,
                    columns.to_vec(),
                    properties.clone(),
                )
                .await
        }
    }

    /// Compile `CHECK` expressions against a set of column definitions before
    /// the table exists, so a failed validation cannot replace an existing
    /// table (the `OR REPLACE` case).
    async fn validate_check_definitions_for_columns(
        &self,
        session: &Session,
        table: &str,
        columns: &[DeclaredColumn],
        constraints: &[ConstraintDefinition],
    ) -> Result<(), EmulatorError> {
        let checks = constraints
            .iter()
            .enumerate()
            .filter(|(_, constraint)| constraint.kind == ConstraintKind::Check)
            .filter_map(|(index, constraint)| {
                let sql = constraint
                    .enforced_sql
                    .as_ref()
                    .or(constraint.expression.as_ref())?;
                Some((constraint.resolved_name(table, index), sql.clone()))
            })
            .collect::<Vec<_>>();
        if checks.is_empty() {
            return Ok(());
        }
        let schema = SnowflakeTable::planner_schema_for_columns(columns)?;
        let state = session.context.state();
        for (name, sql) in checks {
            SnowflakeTable::validate_check_sql_on_schema(&state, &schema, &name, &sql).await?;
        }
        Ok(())
    }

    /// Compile every `CHECK` against the table's schema, so an invalid
    /// expression fails the DDL instead of every later write.
    async fn validate_check_definitions(
        &self,
        session: &Session,
        table_provider: &SnowflakeTable,
        table: &str,
        constraints: &[ConstraintDefinition],
    ) -> Result<(), EmulatorError> {
        let checks = constraints
            .iter()
            .enumerate()
            .filter(|(_, constraint)| constraint.kind == ConstraintKind::Check)
            .filter_map(|(index, constraint)| {
                let sql = constraint
                    .enforced_sql
                    .as_ref()
                    .or(constraint.expression.as_ref())?;
                Some((constraint.resolved_name(table, index), sql.clone()))
            })
            .collect::<Vec<_>>();
        if checks.is_empty() {
            return Ok(());
        }
        let state = session.context.state();
        for (name, sql) in checks {
            table_provider
                .validate_check_sql(&state, &name, &sql)
                .await?;
        }
        Ok(())
    }

    /// Evaluate a `CHECK` expression over the rows already in a table.
    async fn validate_check_expression(
        &self,
        session: &mut Session,
        database: &str,
        schema: &str,
        table: &str,
        expression: &str,
        name: &str,
    ) -> Result<(), EmulatorError> {
        let reference = format!(
            "{}.{}.{}",
            sql_quoted(&database.to_lowercase()),
            sql_quoted(&schema.to_lowercase()),
            sql_quoted(&table.to_lowercase())
        );
        let sql =
            format!("SELECT COUNT(*) AS violations FROM {reference} WHERE ({expression}) IS FALSE");
        // The expression is already normalised (engine UDF names, lower-case
        // identifiers), so it can be planned directly instead of re-entering
        // the full engine inside an ALTER's own call chain.
        let frame = session
            .context
            .sql(&sql)
            .await
            .map_err(EmulatorError::from)?;
        let batches = frame.collect().await.map_err(EmulatorError::from)?;
        let violations = batches
            .first()
            .and_then(|batch| {
                let column = batch.column(0);
                if let Some(values) = column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                {
                    return Some(values.value(0));
                }
                column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::UInt64Array>()
                    .map(|values| values.value(0) as i64)
            })
            .unwrap_or(0);
        if violations > 0 {
            return Err(EmulatorError::CheckViolation(name.to_string()));
        }
        Ok(())
    }

    /// Rebuild a table's storage for a schema change Delta cannot express as
    /// metadata (rename, drop, type or nullability change).
    ///
    /// The new definition is created under a temporary name, the rows are copied
    /// with the projection, and the old table is replaced only after the copy
    /// succeeds.
    async fn rebuild_table(
        &self,
        session: &mut Session,
        database: &str,
        schema: &str,
        table: &str,
        temporary: bool,
        columns: Vec<DeclaredColumn>,
        properties: TableProperties,
        projection: Vec<String>,
    ) -> Result<(), EmulatorError> {
        let target = format!("__sfemu_alter_{}", Uuid::new_v4().simple());
        if temporary {
            session
                .temp()
                .create_table(
                    database,
                    schema,
                    &target,
                    columns.clone(),
                    properties.clone(),
                    false,
                )
                .await?;
        } else {
            self.catalog
                .create_table(
                    database,
                    schema,
                    &target,
                    columns.clone(),
                    properties.clone(),
                    false,
                )
                .await?;
        }
        // Storage keys are lower case; quoting them verbatim keeps a mixed-case
        // session name from missing the registered table.
        let target_reference = format!(
            "{}.{}.{}",
            sql_quoted(&database.to_lowercase()),
            sql_quoted(&schema.to_lowercase()),
            sql_quoted(&target.to_lowercase())
        );
        let source_reference = format!(
            "{}.{}.{}",
            sql_quoted(&database.to_lowercase()),
            sql_quoted(&schema.to_lowercase()),
            sql_quoted(&table.to_lowercase())
        );
        let column_list = columns
            .iter()
            .map(|column| sql_quoted(&column.name))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "INSERT INTO {target_reference} ({column_list}) SELECT {} FROM {source_reference}",
            projection.join(", ")
        );
        let outcome = self.execute_rebuild_copy(
            session,
            ExecuteRequest {
                sql: &sql,
                bindings: None,
                describe_only: false,
                multi_statement_count: None,
                timezone: None,
            },
        );
        if let Err(error) = outcome {
            self.drop_alter_target(session, temporary, database, schema, &target)
                .await;
            return Err(error);
        }
        if temporary {
            session.temp().drop_table(database, schema, table).await?;
            if let Err(error) = session
                .temp()
                .move_table(
                    database, schema, &target, database, schema, table, properties,
                )
                .await
            {
                self.drop_alter_target(session, temporary, database, schema, &target)
                    .await;
                return Err(error);
            }
        } else {
            let archived = match self.catalog.archive_table(database, schema, table).await {
                Ok(archived) => archived,
                Err(error) => {
                    self.drop_alter_target(session, temporary, database, schema, &target)
                        .await;
                    return Err(error);
                }
            };
            let retention = properties.retention_days();
            if let Err(error) = self
                .catalog
                .move_table(
                    database, schema, &target, database, schema, table, properties,
                )
                .await
            {
                if let Some(snapshot) = &archived {
                    let _ = self
                        .catalog
                        .restore_archived(database, schema, table, snapshot)
                        .await;
                }
                self.drop_alter_target(session, temporary, database, schema, &target)
                    .await;
                return Err(error);
            }
            self.catalog
                .purge_history(database, schema, table, retention);
        }
        Ok(())
    }

    /// Run the copy an `ALTER TABLE` rebuild performs.
    ///
    /// The copy is an ordinary `INSERT ... SELECT` re-entering the engine, and
    /// the nested planning needs more stack than a 2 MB test/worker thread has.
    /// Running it on a dedicated thread with a roomier stack keeps a schema
    /// change from aborting the process (or the test suite) with a stack
    /// overflow.
    fn execute_rebuild_copy(
        &self,
        session: &mut Session,
        request: ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let run = || {
            std::thread::scope(|scope| {
                let handle = std::thread::Builder::new()
                    .stack_size(16 * 1024 * 1024)
                    .name("sfemu-alter-rebuild".to_string())
                    .spawn_scoped(scope, || {
                        let _internal = InternalExecutionGuard::enter();
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .map_err(|error| EmulatorError::Sql(error.to_string()))?;
                        runtime.block_on(self.execute(session, request))
                    })
                    .map_err(|error| EmulatorError::Sql(error.to_string()))?;
                handle.join().unwrap_or_else(|_| {
                    Err(EmulatorError::Sql(
                        "the table rewrite terminated unexpectedly".to_string(),
                    ))
                })
            })
        };
        // The copy blocks this thread. On a multi-thread runtime tell tokio to
        // move other tasks to a spare worker; a current-thread runtime (tests)
        // has no spare worker and would panic on `block_in_place`.
        let multi_thread = tokio::runtime::Handle::try_current()
            .map(|handle| {
                matches!(
                    handle.runtime_flavor(),
                    tokio::runtime::RuntimeFlavor::MultiThread
                )
            })
            .unwrap_or(false);
        if multi_thread {
            tokio::task::block_in_place(run)
        } else {
            run()
        }
    }

    async fn drop_alter_target(
        &self,
        session: &Session,
        temporary: bool,
        database: &str,
        schema: &str,
        target: &str,
    ) {
        if temporary {
            let _ = session.temp().drop_table(database, schema, target).await;
        } else {
            let _ = self.catalog.drop_table(database, schema, target).await;
        }
    }

    /// Add columns to an existing table, widening the Delta schema.
    async fn add_columns(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        table: &str,
        table_provider: &SnowflakeTable,
        added: Vec<DeclaredColumn>,
    ) -> Result<(), EmulatorError> {
        let mut columns = table_provider.columns().to_vec();
        for column in added {
            if columns.iter().any(|existing| existing.name == column.name) {
                continue;
            }
            columns.push(column);
        }
        if columns.len() == table_provider.columns().len() {
            return Ok(());
        }
        let temporary = session
            .temp()
            .table_provider(database, schema, table)
            .await
            .is_some();
        let path = if temporary {
            session.temp().path(database, schema, table)
        } else {
            self.catalog.table_path(database, schema, table)
        };
        let delta = crate::catalog::load_table_for_alter(&path).await?;
        let fields = columns
            .iter()
            .skip(table_provider.columns().len())
            .flat_map(DeclaredColumn::storage_fields)
            .map(|field| crate::catalog::delta_struct_field(&field))
            .collect::<Result<Vec<_>, _>>()?;
        if !fields.is_empty() {
            let _ = delta.add_columns().with_fields(fields).await?;
        }
        self.catalog.persist_column_types(&path, &columns).await;
        let replacement =
            SnowflakeTable::new(path, columns, table_provider.properties().clone()).await?;
        if temporary {
            session.temp().register_table(
                database,
                schema,
                table,
                Arc::new(replacement) as Arc<dyn datafusion::datasource::TableProvider>,
            )?;
        } else {
            self.catalog
                .register_table_provider(database, schema, table, Arc::new(replacement))
                .await?;
        }
        Ok(())
    }

    /// The wire columns of a planned query.
    ///
    /// `alias_display` restores the Snowflake-visible spelling of an aliased
    /// output: the plan carries the storage (lower-cased) name, while a quoted
    /// alias is reported as written and an unquoted one folded to upper case.
    async fn result_columns(
        &self,
        session: &Session,
        frame: &DataFrame,
        alias_display: &std::collections::HashMap<String, String>,
    ) -> Vec<ResultColumn> {
        let plan = frame.logical_plan();
        let schema = plan.schema();
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (index, (qualifier, field)) in schema.iter().enumerate() {
            if is_hidden_column(field.name()) {
                continue;
            }
            let mut declared = self
                .declared_column(session, qualifier.cloned(), field.name())
                .await;
            if declared.is_none() {
                // Aliases, casts, set operations and semi-structured function
                // calls lose the column qualifier, so recover the declared type
                // from the plan instead of falling back to Arrow.
                declared = self.declared_from_plan(session, plan, index).await;
            }
            let mut column = match declared {
                Some(column) => ResultColumn::from_declared_named(&column, field.name()),
                None => {
                    ResultColumn::from_arrow(field.name(), field.data_type(), field.is_nullable())
                }
            };
            if let Some(display) = alias_display.get(field.name()) {
                column.name = display.clone();
            } else if let Some(display) = self
                .view_output_display(session, qualifier, field.name())
                .await
                && !display.is_empty()
            {
                // The expanded view carries the storage spelling; the view's own
                // record has the one Snowflake reports. Empty means "no alias in
                // the view", so the column's own spelling stands.
                column.name = display;
            }
            columns.push(column);
        }
        columns
    }

    /// Recover the declared type of an output field that lost its qualifier by
    /// walking down through projections and set operations.
    async fn declared_from_plan(
        &self,
        session: &Session,
        plan: &LogicalPlan,
        index: usize,
    ) -> Option<DeclaredColumn> {
        match plan {
            LogicalPlan::Projection(projection) => {
                let expression = projection.expr.get(index)?;
                if let Some(declared) =
                    Box::pin(self.declared_expression(session, expression)).await
                {
                    return Some(declared);
                }
                // A projection over an aggregate refers to the aggregate's
                // output column by name; resolve it and look one level down.
                let mut expression = expression;
                while let LogicalExpr::Alias(alias) = expression {
                    expression = &alias.expr;
                }
                if let LogicalExpr::Column(column) = expression {
                    let position = projection
                        .input
                        .schema()
                        .fields()
                        .iter()
                        .position(|field| field.name() == &column.name)?;
                    return Box::pin(self.declared_from_plan(session, &projection.input, position))
                        .await;
                }
                None
            }
            LogicalPlan::Aggregate(aggregate) => {
                // `SUM(NUMBER)` is `NUMBER(38, s)` in Snowflake (the docs'
                // example prints `SUM(DECIMAL(10,5))` with five decimals);
                // DataFusion widens the precision instead. `AVG` needs the
                // value itself recast to `s + 6`, so it is not declared here.
                let position = index.checked_sub(aggregate.group_expr.len())?;
                let LogicalExpr::AggregateFunction(function) = aggregate.aggr_expr.get(position)?
                else {
                    return None;
                };
                let snowflake_type = aggregate_function_type(function, aggregate.input.schema())?;
                Some(DeclaredColumn::new(function.func.name(), snowflake_type))
            }
            LogicalPlan::Union(union) => {
                // A numeric column takes the common type the set operation
                // resolved, which `set_operations::coerce` has already written
                // into the union's schema (`SELECT 1 UNION ALL SELECT 10` is
                // the widest branch, not the first one). Non-numeric columns
                // still need the branch's *declared* type: VARIANT is stored as
                // text, so the Arrow type alone would report TEXT.
                if let Some(field) = union.schema.fields().get(index)
                    && matches!(
                        field.data_type(),
                        DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Decimal128(_, _)
                            | DataType::Float32
                            | DataType::Float64
                    )
                {
                    return Some(DeclaredColumn::new(
                        field.name(),
                        crate::model::types::snowflake_type_for_arrow(field.data_type()),
                    ));
                }
                for input in &union.inputs {
                    if let Some(declared) =
                        Box::pin(self.declared_from_plan(session, input, index)).await
                    {
                        return Some(declared);
                    }
                }
                None
            }
            // `ARRAY_UNIQUE_AGG(x) OVER (...)` returns ARRAY; the projection
            // over it only carries a column name, so the window node has to be
            // asked about the expression at this position.
            LogicalPlan::Window(window) => {
                // The window node's schema is the input columns followed by one
                // column per window expression.
                let position = index.checked_sub(window.input.schema().fields().len())?;
                let expression = window.window_expr.get(position)?;
                if let LogicalExpr::WindowFunction(function) = expression
                    && let datafusion::logical_expr::WindowFunctionDefinition::AggregateUDF(udaf) =
                        &function.fun
                {
                    if let Some(snowflake_type) = array_udf::aggregate_type(udaf.name())
                        .or_else(|| json_udf::function_type(udaf.name()))
                        .or_else(|| {
                            agg_udf::aggregate_type(udaf.name(), function.params.args.len())
                        })
                        .or_else(|| agg_sketch::aggregate_type(udaf.name()))
                    {
                        return Some(DeclaredColumn::new(udaf.name(), snowflake_type));
                    }
                    // The window form of `SUM`/`AVG`/`MEDIAN`/`PERCENTILE_CONT`
                    // reports what the aggregate form does.
                    if let Some(argument) = function.params.args.first()
                        && let Some(snowflake_type) =
                            numeric_aggregate_type(udaf.name(), argument, window.input.schema())
                    {
                        return Some(DeclaredColumn::new(udaf.name(), snowflake_type));
                    }
                }
                Box::pin(self.declared_from_plan(session, &window.input, index)).await
            }
            LogicalPlan::SubqueryAlias(alias) => {
                Box::pin(self.declared_from_plan(session, &alias.input, index)).await
            }
            LogicalPlan::Filter(filter) => {
                Box::pin(self.declared_from_plan(session, &filter.input, index)).await
            }
            LogicalPlan::Sort(sort) => {
                Box::pin(self.declared_from_plan(session, &sort.input, index)).await
            }
            LogicalPlan::Limit(limit) => {
                Box::pin(self.declared_from_plan(session, &limit.input, index)).await
            }
            LogicalPlan::Distinct(distinct) => {
                Box::pin(self.declared_from_plan(session, distinct.input().as_ref(), index)).await
            }
            LogicalPlan::Repartition(repartition) => {
                Box::pin(self.declared_from_plan(session, &repartition.input, index)).await
            }
            _ => None,
        }
    }

    /// Recover the declared Snowflake type of a projection expression whose
    /// output field no longer carries a table qualifier.
    async fn declared_expression(
        &self,
        session: &Session,
        expression: &LogicalExpr,
    ) -> Option<DeclaredColumn> {
        match expression {
            LogicalExpr::Alias(alias) => {
                Box::pin(self.declared_expression(session, &alias.expr)).await
            }
            LogicalExpr::Column(column) => {
                self.declared_column(session, column.relation.clone(), &column.name)
                    .await
            }
            // Snowflake types a literal by the literal itself: `1` is
            // `NUMBER(1,0)`, `0.0000000000001` is `NUMBER(14,13)` (the leading
            // zero counts), `'ab'` is `VARCHAR(2)` and `''` is `VARCHAR(1)`.
            // The planner's Arrow type agrees except for integers and for a
            // decimal whose precision equals its scale.
            LogicalExpr::Literal(value, _) => literal_value_type(value)
                .map(|snowflake_type| DeclaredColumn::new("literal", snowflake_type)),
            LogicalExpr::Cast(cast) if is_text_arrow_type(cast.field.data_type()) => {
                Box::pin(self.declared_expression(session, &cast.expr)).await
            }
            LogicalExpr::ScalarFunction(function) => {
                let name = function.func.name();
                // The `VARCHAR(n)` guard keeps the declared length: it is the
                // last expression that knows the limit, so a CTAS or a
                // projection reports `VARCHAR(n)` rather than the default size.
                if name == "sf_str_check_length"
                    && let Some(LogicalExpr::Literal(ScalarValue::Int64(Some(limit)), _)) =
                        function.args.get(1)
                {
                    return Some(DeclaredColumn::new(
                        name,
                        SnowflakeType::Text {
                            length: Some(u64::try_from(*limit).unwrap_or_default().max(1)),
                        },
                    ));
                }
                // Date/time functions that return their input type take it from
                // the value argument, not from arrow (which cannot tell LTZ from
                // TZ).
                if let Some(index) = dt_udf::inherited_argument(name)
                    && let Some(argument) = function.args.get(index)
                    && let Some(inherited) =
                        Box::pin(self.declared_expression(session, argument)).await
                {
                    // A sub-day DATEADD on a DATE returns TIMESTAMP_NTZ, so the
                    // inherited DATE must be promoted rather than reused.
                    if dt_udf::promotes_date_to_timestamp(name)
                        && matches!(inherited.snowflake_type, SnowflakeType::Date)
                    {
                        return Some(DeclaredColumn::new(
                            name.to_string(),
                            SnowflakeType::TimestampNtz { precision: 9 },
                        ));
                    }
                    return Some(inherited);
                }
                // Text functions keep or derive their declared length from the
                // arguments, which only the resolved types can tell (live:
                // `SUBSTR` of a `VARCHAR(10)` is `VARCHAR(10)`, `UPPER` is
                // `VARCHAR(30)`, `||` is the sum).
                if let Some(rule) = text_length_rule(name)
                    && let Some(snowflake_type) =
                        Box::pin(self.argument_text_length(session, rule, &function.args)).await
                {
                    return Some(DeclaredColumn::new(name.to_string(), snowflake_type));
                }
                agg_sketch::aggregate_type(name)
                    .or_else(|| json_udf::function_type(name))
                    .or_else(|| array_udf::function_type(name))
                    .or_else(|| str_udf::function_type(name))
                    .or_else(|| dt_udf::function_type(name))
                    .or_else(|| str_codec::function_type(name))
                    .or_else(|| str_misc::function_type(name))
                    .or_else(|| str_convert::function_type(name))
                    .map(|snowflake_type| DeclaredColumn::new(name.to_string(), snowflake_type))
            }
            // `ARRAY_UNIQUE_AGG(x) OVER (...)` keeps returning ARRAY.
            LogicalExpr::WindowFunction(window) => {
                let datafusion::logical_expr::WindowFunctionDefinition::AggregateUDF(function) =
                    &window.fun
                else {
                    return None;
                };
                array_udf::aggregate_type(function.name())
                    .or_else(|| agg_sketch::aggregate_type(function.name()))
                    .map(|snowflake_type| DeclaredColumn::new(function.name(), snowflake_type))
            }
            _ => None,
        }
    }

    /// Replace `sf_system_typeof(<expr>)` with the string literal Snowflake's
    /// `SYSTEM$TYPEOF` would return, now that the plan can be typed.
    ///
    /// The AST pass can only rename the call; the *type* is a plan property, and
    /// only the engine's own declared-type resolution knows a column is
    /// `VARCHAR(5)` rather than the default length. When neither resolution
    /// succeeds the call is left in place, and the registered UDF answers from
    /// the runtime Arrow type instead of failing the query.
    async fn resolve_system_typeof(
        &self,
        session: &Session,
        plan: LogicalPlan,
    ) -> Result<LogicalPlan, EmulatorError> {
        let (plan, _) = Box::pin(self.resolve_system_typeof_node(session, plan)).await?;
        Ok(plan)
    }

    /// [`Self::resolve_system_typeof`], reporting whether the subtree changed.
    async fn resolve_system_typeof_node(
        &self,
        session: &Session,
        plan: LogicalPlan,
    ) -> Result<(LogicalPlan, bool), EmulatorError> {
        let children = plan
            .inputs()
            .iter()
            .map(|input| (**input).clone())
            .collect::<Vec<_>>();
        let mut inputs = Vec::with_capacity(children.len());
        let mut changed = false;
        for child in children {
            let (resolved, child_changed) =
                Box::pin(self.resolve_system_typeof_node(session, child)).await?;
            changed |= child_changed;
            inputs.push(resolved);
        }
        let expressions = plan.expressions();
        let typed_by = inputs
            .first()
            .map(|input| Arc::clone(input.schema()))
            .or_else(|| Some(Arc::clone(plan.schema())));
        let derived_from = inputs.first();
        let mut rewritten = Vec::with_capacity(expressions.len());
        for expression in expressions {
            let (expression, expression_changed) = self
                .resolve_typeof_expression(session, expression, typed_by.as_deref(), derived_from)
                .await?;
            changed |= expression_changed;
            rewritten.push(expression);
        }
        if !changed {
            return Ok((plan, false));
        }
        let plan = plan
            .with_new_exprs(rewritten, inputs)
            .map_err(EmulatorError::from)?;
        Ok((plan, true))
    }

    /// The declared `VARCHAR(n)` a text function passes through or derives, or
    /// `None` when the length is not knowable from the argument types.
    async fn argument_text_length(
        &self,
        session: &Session,
        rule: TextLengthRule,
        arguments: &[LogicalExpr],
    ) -> Option<SnowflakeType> {
        match rule {
            TextLengthRule::Same(index) => {
                let length = self
                    .argument_declared_length(session, arguments, index)
                    .await?;
                Some(SnowflakeType::Text {
                    length: Some(length),
                })
            }
            TextLengthRule::Triple(index) => {
                let length = self
                    .argument_declared_length(session, arguments, index)
                    .await?;
                Some(SnowflakeType::Text {
                    length: Some(length.saturating_mul(3)),
                })
            }
            TextLengthRule::Sum => {
                let mut total = 0u64;
                for index in 0..arguments.len() {
                    let length = self
                        .argument_declared_length(session, arguments, index)
                        .await?;
                    total = total.saturating_add(length);
                }
                Some(SnowflakeType::Text {
                    length: Some(total),
                })
            }
        }
    }

    /// The declared `VARCHAR` length of one argument, resolving through the
    /// engine's own type rules so a nested call keeps its length.
    async fn argument_declared_length(
        &self,
        session: &Session,
        arguments: &[LogicalExpr],
        index: usize,
    ) -> Option<u64> {
        let argument = arguments.get(index)?.clone();
        let declared = Box::pin(self.declared_expression(session, &argument)).await?;
        match declared.snowflake_type {
            SnowflakeType::Text { length } => length,
            _ => None,
        }
    }

    /// Rewrite every `sf_system_typeof` call inside one expression, reporting
    /// whether anything changed.
    ///
    /// The arguments are resolved first (the resolution is async, the tree walk
    /// is not) and keyed by their rendered text: the same argument expression
    /// has the same type everywhere in a plan.
    async fn resolve_typeof_expression(
        &self,
        session: &Session,
        expression: LogicalExpr,
        schema: Option<&DFSchema>,
        // The node's input, used to type a column reference that names a derived
        // column (an aggregate's output, say).
        derived_from: Option<&LogicalPlan>,
    ) -> Result<(LogicalExpr, bool), EmulatorError> {
        use datafusion::common::tree_node::{Transformed, TreeNode};

        let mut arguments: Vec<LogicalExpr> = Vec::new();
        expression
            .clone()
            .transform_up(|expr| {
                if let LogicalExpr::ScalarFunction(function) = &expr
                    && function.func.name() == type_rewrite::FUNCTION
                    && function.args.len() == 1
                {
                    arguments.push(function.args[0].clone());
                }
                Ok(Transformed::no(expr))
            })
            .map_err(EmulatorError::from)?;
        if arguments.is_empty() {
            return Ok((expression, false));
        }

        let mut resolved: HashMap<String, String> = HashMap::new();
        for argument in arguments {
            let key = argument.to_string();
            if resolved.contains_key(&key) {
                continue;
            }
            let bare = strip_aliases(&argument);
            let declared = Box::pin(self.declared_expression(session, &argument)).await;
            let declared = match declared {
                Some(declared) => Some(declared.snowflake_type),
                // `SYSTEM$TYPEOF(SUM(x))` reaches here as a reference to the
                // aggregate's output column, which no table owns; the input's own
                // declared type answers it.
                None => match (bare, derived_from) {
                    (LogicalExpr::Column(column), Some(input)) => {
                        match input
                            .schema()
                            .fields()
                            .iter()
                            .position(|field| field.name() == &column.name)
                        {
                            Some(position) => {
                                Box::pin(self.declared_from_plan(session, input, position))
                                    .await
                                    .map(|declared| declared.snowflake_type)
                            }
                            None => None,
                        }
                    }
                    _ => None,
                },
            };
            let declared = match declared {
                Some(declared) => Some(declared),
                None => match bare {
                    // An aggregate's type comes from its own family, and its
                    // arguments are typed against the aggregate's *input*, not
                    // against the projection's schema (which holds the
                    // aggregate's output column, not the source columns).
                    LogicalExpr::AggregateFunction(function) => {
                        let aggregate_schema = derived_from.map(|input| match input {
                            LogicalPlan::Aggregate(aggregate) => aggregate.input.schema(),
                            other => other.schema(),
                        });
                        aggregate_schema
                            .and_then(|schema| aggregate_function_type(function, schema))
                    }
                    _ => None,
                },
            };
            // A literal's storage class follows the literal's own magnitude
            // (live: `SYSTEM$TYPEOF(10000)` is `NUMBER(5,0)[SB2]`); a column
            // read has no value here and reports the narrowest class.
            let scaled = constant_scaled_value(&argument).map(|(value, _)| value);
            let text = match declared {
                Some(snowflake_type) => snowflake_type.system_typeof_at(scaled),
                None => match schema.map(|schema| argument.get_type(schema)) {
                    Some(Ok(data_type)) => type_rewrite::typeof_arrow_type_at(&data_type, scaled),
                    Some(Err(error)) => {
                        // Answering from a guess would be worse than leaving the
                        // runtime fallback; log and keep the call.
                        tracing::debug!("SYSTEM$TYPEOF({key}) left unresolved: {error}");
                        continue;
                    }
                    None => continue,
                },
            };
            resolved.insert(key, text);
        }
        if resolved.is_empty() {
            return Ok((expression, false));
        }

        let transformed = expression
            .transform_up(|expr| {
                let LogicalExpr::ScalarFunction(function) = &expr else {
                    return Ok(Transformed::no(expr));
                };
                if function.func.name() != type_rewrite::FUNCTION || function.args.len() != 1 {
                    return Ok(Transformed::no(expr));
                }
                let argument = function.args[0].to_string();
                let Some(text) = resolved.get(&argument) else {
                    return Ok(Transformed::no(expr));
                };
                // Keep the call's own text as the output name, like Snowflake
                // (it also keeps two casts of different arguments from
                // colliding as duplicate column names).
                Ok(Transformed::yes(
                    LogicalExpr::Literal(ScalarValue::Utf8(Some(text.clone())), None)
                        .alias(format!("SYSTEM$TYPEOF({argument})")),
                ))
            })
            .map_err(EmulatorError::from)?;
        Ok((transformed.data, transformed.transformed))
    }

    /// Collect the declared type of every column the statement mentions.
    ///
    /// Two rewrites need it and they read it from one catalog pass: the
    /// semi-structured rewriter recognises bare VARIANT columns, and the
    /// boolean rewriter has to know which names are already BOOLEAN.
    async fn column_context(
        &self,
        session: &Session,
        statement: &Statement,
    ) -> (json_rewrite::JsonContext, bool_rewrite::BoolContext) {
        let mut relations = Vec::new();
        let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
            relations.push(name.clone());
            std::ops::ControlFlow::<()>::Continue(())
        });
        let mut columns = Vec::new();
        let mut typed = Vec::new();
        for name in relations {
            // Stage tables are registered in the session context rather than the
            // catalog, and their `$1` column is semi-structured for JSON files.
            let relation = ast_helpers::object_name_parts(&name).join(".");
            if let Ok(provider) = session.context.table_provider(relation).await
                && let Some(variant) = stage_scan::variant_columns(provider.as_ref())
            {
                columns.extend(variant);
                continue;
            }
            let Ok((database, schema, table)) = resolve_table_name(&name, session) else {
                continue;
            };
            let Some(provider) = self
                .lookup_table_provider(session, &database, &schema, &table)
                .await
            else {
                continue;
            };
            let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            columns.extend(
                provider_table
                    .columns()
                    .iter()
                    .filter(|column| {
                        crate::model::types::is_semi_structured(&column.snowflake_type)
                    })
                    .map(|column| column.name.clone()),
            );
            typed.extend(
                provider_table
                    .columns()
                    .iter()
                    .map(|column| (column.name.clone(), column.snowflake_type.clone())),
            );
        }
        (
            json_rewrite::JsonContext::with_columns(columns),
            bool_rewrite::BoolContext::new(typed),
        )
    }

    /// Rewrite row-generating table functions (`FLATTEN`, `SPLIT_TO_TABLE`,
    /// `STRTOK_SPLIT_TO_TABLE`) into nested `UNNEST` derived tables.
    ///
    /// This covers every statement kind, including `INSERT ... SELECT` sources
    /// and nested subqueries. Statements that mention none of those functions
    /// skip the catalog lookups entirely.
    async fn rewrite_row_sources(&self, session: &Session, statement: &mut Statement) {
        if !flatten_rewrite::mentions_row_source(&statement.to_string()) {
            return;
        }
        let mut tables = flatten_rewrite::TableColumns::default();
        let mut relations = Vec::new();
        let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
            relations.push(name.clone());
            std::ops::ControlFlow::<()>::Continue(())
        });
        for name in relations {
            let Ok((database, schema, table)) = resolve_table_name(&name, session) else {
                continue;
            };
            let Some(provider) = self
                .lookup_table_provider(session, &database, &schema, &table)
                .await
            else {
                continue;
            };
            let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            tables.insert(
                &table,
                provider_table
                    .columns()
                    .iter()
                    .map(|column| column.name.clone())
                    .collect(),
            );
        }
        flatten_rewrite::rewrite_statement(statement, &tables);
    }

    /// The rewrites that need the statement's column types: semi-structured
    /// values first (so a `VARIANT` path becomes a call the boolean layer sees
    /// as opaque), then the boolean conversions.
    async fn apply_column_rewrites(
        &self,
        session: &Session,
        statement: &mut Statement,
    ) -> Result<(), EmulatorError> {
        let (json, boolean) = self.column_context(session, statement).await;
        json_rewrite::rewrite_statement(statement, &json)?;
        bool_rewrite::rewrite_statement(statement, &boolean)
    }

    /// Snowflake-visible spelling of a view's output column.
    ///
    /// A view is expanded into a derived table, whose planned field carries the
    /// *storage* spelling; the view's own record holds the one Snowflake reports
    /// (`CREATE VIEW v AS SELECT 1 AS "out col"` → `out col`). Returns `None` when
    /// the qualifier is not a view, or the view's sidecar predates the field.
    async fn view_output_display(
        &self,
        session: &Session,
        qualifier: Option<&TableReference>,
        name: &str,
    ) -> Option<String> {
        let (database, schema, view) = match qualifier? {
            TableReference::Bare { table } => (
                session.database.clone(),
                session.schema.clone(),
                table.to_string(),
            ),
            TableReference::Partial { schema, table } => (
                session.database.clone(),
                schema.to_string(),
                table.to_string(),
            ),
            TableReference::Full {
                catalog,
                schema,
                table,
            } => (catalog.to_string(), schema.to_string(), table.to_string()),
        };
        let definition = self
            .catalog
            .view_definition(&database, &schema, &view)
            .await?;
        let index = definition
            .columns
            .iter()
            .position(|column| column.eq_ignore_ascii_case(name))?;
        definition.column_display.get(index).cloned()
    }

    async fn declared_column(
        &self,
        session: &Session,
        qualifier: Option<TableReference>,
        name: &str,
    ) -> Option<DeclaredColumn> {
        let qualifier = qualifier?;
        let (database, schema, table) = match qualifier {
            TableReference::Bare { table } => (
                session.database.clone(),
                session.schema.clone(),
                table.to_string(),
            ),
            TableReference::Partial { schema, table } => (
                session.database.clone(),
                schema.to_string(),
                table.to_string(),
            ),
            TableReference::Full {
                catalog,
                schema,
                table,
            } => (catalog.to_string(), schema.to_string(), table.to_string()),
        };
        let provider = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await?;
        let table = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()?;
        table
            .columns()
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(name))
            .cloned()
    }

    async fn describe_statement(
        &self,
        session: &mut Session,
        statement: &Statement,
        kind: StatementKind,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        if let Some(columns) = kind.dml_columns() {
            let described = columns
                .iter()
                .map(|name| ResultColumn::dml_column(name))
                .collect();
            let mut result =
                QueryResult::new(Uuid::new_v4().to_string(), kind, described, Vec::new());
            let (_, bind_count) = rewrite_parameters(&statement.to_string());
            result.number_of_binds = bind_count;
            return Ok(result);
        }
        if !matches!(
            kind,
            StatementKind::Select | StatementKind::Unknown | StatementKind::Merge
        ) {
            return Ok(QueryResult::empty(Uuid::new_v4().to_string(), kind));
        }
        let mut statement = statement.clone();
        let (columns, bind_count) =
            Box::pin(self.planned_columns(session, &mut statement, request.bindings)).await?;
        let mut result = QueryResult::new(Uuid::new_v4().to_string(), kind, columns, Vec::new());
        result.number_of_binds = bind_count;
        Ok(result)
    }

    /// The wire columns of a statement, planned without executing it.
    ///
    /// The same normalisation as a real execution, so the caller sees views,
    /// user-defined functions, Time Travel and the other query rewrites. Boxed:
    /// the rewrite future is large and this runs inside the engine's own chain.
    async fn planned_columns(
        &self,
        session: &Session,
        statement: &mut Statement,
        bindings: Option<&Value>,
    ) -> Result<(Vec<ResultColumn>, usize), EmulatorError> {
        let alias_display = crate::model::ident::alias_display(statement);
        Box::pin(udf_rewrite::expand(session, statement)).await?;
        let registered = Box::pin(select_rewrite::rewrite_statement(session, statement)).await?;
        let _temporary = select_rewrite::TempTables::new(session.context.clone(), registered);
        crate::model::ident::lowercase_quoted_identifiers(statement);
        self.rewrite_row_sources(session, statement).await;
        Box::pin(udf_rewrite::expand(session, statement)).await?;
        self.apply_column_rewrites(session, statement).await?;
        str_rewrite::rewrite_statement(statement);
        agg_rewrite::rewrite_statement(statement)?;
        window_rewrite::rewrite_statement(statement)?;
        dt_rewrite::rewrite_statement(statement, &dt_context(session))?;
        cast_rewrite::rewrite_statement(statement);
        type_rewrite::rewrite_statement(statement);
        let (sql, bind_count) =
            rewrite_parameters(&str_lex::escape_literals(&statement.to_string()));
        let sql = rewrite_session_functions(&sql, session);
        let frame = session.context.sql(&sql).await?;
        let frame = apply_params(frame, statement, bindings)?;
        // main resolves `SYSTEM$TYPEOF` before the columns are named; the alias
        // spelling is restored on top of that plan.
        let plan = self
            .resolve_system_typeof(session, frame.logical_plan().clone())
            .await?;
        let frame = DataFrame::new(session.context.state(), plan);
        let columns = self.result_columns(session, &frame, &alias_display).await;
        Ok((columns, bind_count))
    }

    async fn rewrite_tz_projection(
        &self,
        session: &Session,
        statement: &mut Statement,
    ) -> Result<(), EmulatorError> {
        let Statement::Query(query) = statement else {
            return Ok(());
        };
        let scope = select_rewrite::scope_for_query(session, query).await;
        self.rewrite_set_expr(session, &mut query.body, &scope)
            .await
    }

    async fn rewrite_set_expr(
        &self,
        session: &Session,
        body: &mut SetExpr,
        scope: &select_rewrite::Scope,
    ) -> Result<(), EmulatorError> {
        if let SetExpr::SetOperation { left, right, .. } = body {
            Box::pin(self.rewrite_set_expr(session, left, scope)).await?;
            Box::pin(self.rewrite_set_expr(session, right, scope)).await?;
            tz_rewrite::normalize_set_operation(body);
            return Ok(());
        }
        match body {
            SetExpr::Select(select) => {
                let context = self.tz_context_for_select(session, select, scope).await;
                tz_rewrite::rewrite_select(select, &context);
                Ok(())
            }
            SetExpr::Query(query) => {
                // A nested query brings its own `WITH` bindings, so a name bound
                // there is not read as the catalog table of the same name.
                let mut inner = scope.clone();
                Box::pin(select_rewrite::register_query_ctes(
                    session, query, &mut inner,
                ))
                .await;
                Box::pin(self.rewrite_set_expr(session, &mut query.body, &inner)).await
            }
            _ => Ok(()),
        }
    }

    /// Build the row-source context for a `SELECT`, including the user-visible
    /// column list used to expand wildcards before hidden offsets are added.
    pub(crate) async fn tz_context_for_select(
        &self,
        session: &Session,
        select: &datafusion::sql::sqlparser::ast::Select,
        scope: &select_rewrite::Scope,
    ) -> tz_rewrite::TzContext {
        let context = tz_context(session);
        if select.from.len() != 1 || !select.from[0].joins.is_empty() {
            return context;
        }
        // A `FLATTEN` rewrites the row source into a derived table; look through
        // those levels so offset handling still sees the base table.
        let Some((table_key, name)) = row_source_identity(&select.from[0].relation) else {
            return context;
        };
        // A row source bound by `WITH` is not the catalog table of the same name:
        // its offsets would have to come from the CTE's own body, which this pass
        // does not visit, so it is left alone rather than expanded from the table.
        // Only an unqualified name can be a binding, so `db.sch.t` is the table
        // whatever `t` names in the enclosing `WITH`.
        if name.0.len() == 1
            && scope
                .cte_columns(&ast_helpers::last_ident_key(&name))
                .is_some()
        {
            return context;
        }
        let Ok((database, schema, table)) = resolve_table_name(&name, session) else {
            return context;
        };
        let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await
        else {
            return context;
        };
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return context;
        };
        let columns = provider_table.columns();
        // The wildcard expander must see the columns the row source *produces*.
        // For an aliased derived table that is the subquery's own projection, not
        // the base table's catalog columns.
        let visible_columns =
            select_rewrite::visible_relation_columns(session, &select.from[0].relation, scope)
                .await
                .unwrap_or_default();
        tz_rewrite::TzContext {
            table_key,
            table_name: table,
            tz_columns: columns
                .iter()
                .filter(|column| matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }))
                .map(|column| column.name.clone())
                .collect(),
            visible_columns,
            ..context
        }
    }

    async fn execute_insert(
        &self,
        session: &mut Session,
        insert: &datafusion::sql::sqlparser::ast::Insert,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let mut insert = insert.clone();
        let prepared = self
            .prepare_insert(session, &mut insert, request, true)
            .await?;
        let rewritten = prepared.rewritten;
        let bindings_inlined = prepared.bindings_inlined;
        let statement = Statement::Insert(insert);
        tracing::debug!("rewritten insert: {statement}");
        if rewritten {
            let request = ExecuteRequest {
                sql: "",
                bindings: if bindings_inlined {
                    None
                } else {
                    request.bindings
                },
                describe_only: request.describe_only,
                multi_statement_count: request.multi_statement_count,
                timezone: request.timezone.clone(),
            };
            self.execute_query(session, &statement, StatementKind::Insert, &request)
                .await
        } else {
            self.execute_query(session, &statement, StatementKind::Insert, request)
                .await
        }
    }

    /// Apply the value rewrites an `INSERT` needs before it is planned.
    ///
    /// `reserve` controls whether an `AUTOINCREMENT`/`IDENTITY` column takes
    /// sequence values: a validation pass must not consume them.
    async fn prepare_insert(
        &self,
        session: &mut Session,
        insert: &mut datafusion::sql::sqlparser::ast::Insert,
        request: &ExecuteRequest<'_>,
        reserve: bool,
    ) -> Result<PreparedInsert, EmulatorError> {
        self.check_multi_insert_tz(session, insert).await?;
        let defaults_applied = self
            .apply_insert_defaults(session, insert, request, reserve)
            .await?;
        let source_is_values = matches!(
            insert.source.as_ref().map(|source| source.body.as_ref()),
            Some(SetExpr::Values(_))
        );
        // Before the insert rewrites, which wrap values in internal
        // `sf_json_*` calls of their own.
        self.reject_values_semi_structured(session, insert).await?;
        let tz_rewritten =
            insert_rewrite::rewrite_insert_tz(self, session, insert, request.bindings).await?;
        let binary_rewritten =
            insert_rewrite::rewrite_insert_binary(self, session, insert, request.bindings).await?;
        let variant_rewritten =
            insert_rewrite::rewrite_insert_variant(self, session, insert, request.bindings).await?;
        let length_guarded = self.guard_insert_text_lengths(session, insert).await?;
        Ok(PreparedInsert {
            rewritten: defaults_applied
                || tz_rewritten
                || binary_rewritten
                || variant_rewritten
                || length_guarded,
            bindings_inlined: tz_rewritten && source_is_values,
        })
    }

    /// Refuse a multi-table clause that cannot expose a `TIMESTAMP_TZ` offset.
    ///
    /// The rewrite reads a tz column's hidden offset from the relation it sees;
    /// the multi-table clause reads a derived table built from the user's source
    /// projection, so only a wildcard source carries the offset through.
    async fn check_multi_insert_tz(
        &self,
        session: &Session,
        insert: &datafusion::sql::sqlparser::ast::Insert,
    ) -> Result<(), EmulatorError> {
        use datafusion::sql::sqlparser::ast::{SetExpr, TableFactor, TableObject};

        let Some(source) = insert.source.as_deref() else {
            return Ok(());
        };
        let SetExpr::Select(select) = &*source.body else {
            return Ok(());
        };
        let Some(datafusion::sql::sqlparser::ast::TableWithJoins {
            relation: TableFactor::Derived {
                alias: Some(alias), ..
            },
            ..
        }) = select.from.first()
        else {
            return Ok(());
        };
        if !alias.name.value.eq_ignore_ascii_case("__sf_multi_insert") {
            return Ok(());
        }
        // A wildcard spreads the hidden offset columns; a named list does not.
        if select.projection.len() == 1
            && matches!(
                select.projection[0],
                datafusion::sql::sqlparser::ast::SelectItem::Wildcard(_)
            )
        {
            return Ok(());
        }
        let TableObject::TableName(name) = &insert.table else {
            return Ok(());
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await
        else {
            return Ok(());
        };
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(());
        };
        if provider_table
            .columns()
            .iter()
            .any(|column| matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }))
        {
            return Err(EmulatorError::Unsupported(
                "a multi-table insert into a TIMESTAMP_TZ column needs the source's offsets: \
                 select the source columns with `*` instead of an explicit list"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Evaluate an `INSERT`'s source without writing, so a value a rule rejects
    /// fails before any target table is touched.
    ///
    /// Used by the multi-table insert, whose clauses commit one target at a time:
    /// validating them all first is the closest the emulator gets to the atomic
    /// statement Snowflake runs. It costs one extra evaluation of the shared
    /// source per clause.
    async fn validate_insert(
        &self,
        session: &mut Session,
        insert: &datafusion::sql::sqlparser::ast::Insert,
        request: &ExecuteRequest<'_>,
    ) -> Result<(), EmulatorError> {
        let mut prepared = insert.clone();
        self.prepare_insert(session, &mut prepared, request, false)
            .await?;
        let Some(source) = prepared.source.as_deref() else {
            return Ok(());
        };
        let sql = format!("SELECT * FROM ({source}) AS __sf_validate");
        let (_, _, _) = self
            .execute_query_data(session, &sql, request, &Default::default())
            .await?;
        Ok(())
    }

    /// Fill columns omitted by `INSERT` with their declared `DEFAULT`.
    ///
    /// Snowflake applies a column default when the column is missing from the
    /// insert column list; DataFusion would insert `NULL` instead.
    async fn apply_insert_defaults(
        &self,
        session: &mut Session,
        insert: &mut datafusion::sql::sqlparser::ast::Insert,
        request: &ExecuteRequest<'_>,
        reserve: bool,
    ) -> Result<bool, EmulatorError> {
        use datafusion::sql::sqlparser::ast::{ObjectNamePart, TableObject};

        /// How a column is filled for every inserted row.
        enum Fill {
            /// The same expression for every row.
            Constant(Box<SqlExpr>),
            /// `AUTOINCREMENT`/`IDENTITY`: one value per row from `first`.
            Sequence { first: i64, step: i64 },
        }

        let TableObject::TableName(name) = &insert.table else {
            return Ok(false);
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Ok(provider) = self
            .table_provider(session, &database, &schema, &table)
            .await
        else {
            return Ok(false);
        };
        let Some(table_provider) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(false);
        };
        let declared = table_provider.columns().to_vec();
        // Target columns: the explicit list, or every declared column in order.
        let explicit = insert
            .columns
            .iter()
            .map(ast_helpers::last_ident_key)
            .collect::<Vec<_>>();
        let has_column_list = !insert.columns.is_empty();
        let target_names = if has_column_list {
            explicit.clone()
        } else {
            declared
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
        };
        // `DEFAULT` may also stand in for a value inside a `VALUES` row
        // (INSERT page: "`DEFAULT`: Inserts the default value for the corresponding
        // column"). `sqlparser` has no DEFAULT expression, so it arrives as a
        // plain identifier; remember which positions need filling.
        let markers = match insert.source.as_deref().map(|source| &*source.body) {
            Some(SetExpr::Values(values)) => values
                .rows
                .iter()
                .map(|row| {
                    row.content
                        .iter()
                        .map(is_default_marker)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        };
        // A `DEFAULT` marker can also sit in an `INSERT … SELECT` projection: the
        // documented multi-table form `INTO t (a, b) VALUES (x, DEFAULT)` becomes
        // one after the multi-table rewrite.
        let select_markers = match insert.source.as_deref().map(|source| &*source.body) {
            Some(SetExpr::Select(select)) => select
                .projection
                .iter()
                .map(|item| match item {
                    datafusion::sql::sqlparser::ast::SelectItem::UnnamedExpr(expr)
                    | datafusion::sql::sqlparser::ast::SelectItem::ExprWithAlias { expr, .. } => {
                        is_default_marker(expr)
                    }
                    _ => false,
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        };
        let marker_columns = declared
            .iter()
            .filter(|column| {
                markers.iter().any(|row| {
                    row.iter().enumerate().any(|(index, marker)| {
                        *marker
                            && target_names
                                .get(index)
                                .is_some_and(|name| name.eq_ignore_ascii_case(&column.name))
                    })
                }) || select_markers.iter().enumerate().any(|(index, marker)| {
                    *marker
                        && target_names
                            .get(index)
                            .is_some_and(|name| name.eq_ignore_ascii_case(&column.name))
                })
            })
            .cloned()
            .collect::<Vec<_>>();
        // Replace the markers of a query source before anything counts its rows:
        // `SELECT …, DEFAULT` is not valid SQL, so the source has to be repaired
        // first. A sequence value cannot be spelled as a projection position, so
        // that case is refused instead of guessed.
        if select_markers.iter().any(|marker| *marker) {
            let Some(source) = insert.source.as_mut() else {
                return Ok(false);
            };
            let SetExpr::Select(select) = source.body.as_mut() else {
                return Ok(false);
            };
            for (index, item) in select.projection.iter_mut().enumerate() {
                if !select_markers.get(index).copied().unwrap_or(false) {
                    continue;
                }
                let column = target_names.get(index).and_then(|name| {
                    declared
                        .iter()
                        .find(|column| column.name.eq_ignore_ascii_case(name))
                });
                let Some(column) = column else {
                    return Err(EmulatorError::Sql(format!(
                        "Insert value list does not match column list expecting {} but got {}",
                        target_names.len(),
                        select.projection.len()
                    )));
                };
                if column.default_sql.is_none() && column.identity.is_some() {
                    return Err(EmulatorError::Unsupported(format!(
                        "DEFAULT for IDENTITY column '{}' in an INSERT … SELECT is not supported",
                        column.display_name()
                    )));
                }
                let value = if column.default_sql.is_some() {
                    parse_column_default(column)?
                } else {
                    SqlExpr::Value(SqlValue::Null.into())
                };
                match item {
                    datafusion::sql::sqlparser::ast::SelectItem::UnnamedExpr(expr) => {
                        *expr = value;
                    }
                    datafusion::sql::sqlparser::ast::SelectItem::ExprWithAlias { expr, .. } => {
                        *expr = value;
                    }
                    _ => {}
                }
            }
        }
        // Only an explicit target list can leave a column out; a `DEFAULT`
        // marker works either way.
        let omitted = if has_column_list {
            declared
                .iter()
                .filter(|column| !explicit.iter().any(|name| name == &column.name))
                .cloned()
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let has_marker = markers.iter().any(|row| row.iter().any(|marker| *marker))
            || select_markers.iter().any(|marker| *marker);
        if omitted.is_empty() && marker_columns.is_empty() && !has_marker {
            return Ok(false);
        }

        // A sequence has to know how many values this statement consumes before
        // it can reserve them: one per row for an omitted column, and one per
        // `DEFAULT` marker for a column that keeps its place in the list.
        let values_rows = match insert.source.as_deref().map(|source| &*source.body) {
            Some(SetExpr::Values(values)) => Some(values.rows.len() as i64),
            _ => None,
        };
        let fill_count = if omitted
            .iter()
            .any(|column| column.default_sql.is_none() && column.identity.is_some())
        {
            match values_rows {
                Some(count) => count,
                None => match insert.source.as_deref() {
                    Some(source) => {
                        self.count_query_rows(session, request, &source.to_string())
                            .await?
                    }
                    None => return Ok(false),
                },
            }
        } else {
            0
        };

        let mut fills: Vec<(String, Fill)> = Vec::new();
        // Sequence state for a column that keeps its place in the target list
        // because some (or all) rows spell `DEFAULT`.
        let mut marker_sequences: Vec<(String, i64, i64)> = Vec::new();
        for column in &declared {
            let omitted_here = omitted
                .iter()
                .any(|candidate| candidate.name == column.name);
            let marked_here = marker_columns
                .iter()
                .any(|candidate| candidate.name == column.name);
            if !omitted_here && !marked_here {
                continue;
            }
            if column.default_sql.is_some() {
                if omitted_here {
                    fills.push((
                        column.name.clone(),
                        Fill::Constant(Box::new(parse_column_default(column)?)),
                    ));
                }
                continue;
            }
            let Some(identity) = &column.identity else {
                continue;
            };
            // A validation pass starts at the declared origin instead of
            // consuming sequence values it will never insert.
            if omitted_here {
                let first = if reserve {
                    self.reserve_identity_block(
                        session, request, &database, &schema, &table, column, identity, fill_count,
                    )
                    .await?
                } else {
                    identity.start
                };
                fills.push((
                    column.name.clone(),
                    Fill::Sequence {
                        first,
                        step: identity.step,
                    },
                ));
            }
            if marked_here {
                let markers = marker_occurrences(&markers, &target_names, &column.name);
                let first = if reserve {
                    self.reserve_identity_block(
                        session, request, &database, &schema, &table, column, identity, markers,
                    )
                    .await?
                } else {
                    identity.start
                };
                marker_sequences.push((column.name.clone(), first, identity.step));
            }
        }
        if fills.is_empty() && marker_sequences.is_empty() && !has_marker {
            return Ok(false);
        }

        for (name, _) in &fills {
            insert
                .columns
                .push(ObjectName(vec![ObjectNamePart::Identifier(Ident::new(
                    name,
                ))]));
        }
        let Some(source) = insert.source.as_mut() else {
            return Ok(false);
        };
        if let SetExpr::Values(values) = source.body.as_mut() {
            // One cursor per sequenced column: only the rows that spell `DEFAULT`
            // consume a value, so an explicit value does not leave a gap.
            let mut cursors = marker_sequences.clone();
            for (row_index, row) in values.rows.iter_mut().enumerate() {
                for (index, value) in row.content.iter_mut().enumerate() {
                    if !is_default_marker(value) {
                        continue;
                    }
                    let column = target_names.get(index).and_then(|name| {
                        declared
                            .iter()
                            .find(|column| column.name.eq_ignore_ascii_case(name))
                    });
                    let Some(column) = column else {
                        return Err(EmulatorError::Sql(format!(
                            "Insert value list does not match column list expecting {} but got {}",
                            target_names.len(),
                            row.content.len()
                        )));
                    };
                    *value = if column.default_sql.is_some() {
                        parse_column_default(column)?
                    } else if let Some(cursor) =
                        cursors.iter_mut().find(|(name, _, _)| name == &column.name)
                    {
                        let value = cursor.1;
                        cursor.1 += cursor.2;
                        sequence_literal(value)
                    } else {
                        SqlExpr::Value(SqlValue::Null.into())
                    };
                }
                for (_, fill) in &fills {
                    row.push(match fill {
                        Fill::Constant(expr) => expr.as_ref().clone(),
                        Fill::Sequence { first, step } => {
                            sequence_literal(*first + *step * row_index as i64)
                        }
                    });
                }
            }
            return Ok(true);
        }
        let projection = fills
            .iter()
            .map(|(_, fill)| match fill {
                Fill::Constant(expr) => expr.to_string(),
                // One value per row for set-based inserts.
                Fill::Sequence { first, step } => {
                    format!("{first} + {step} * (ROW_NUMBER() OVER () - 1)")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let wrapped = format!("SELECT *, {projection} FROM ({source}) AS __sf_defaults");
        let statements = Parser::parse_sql(&SnowflakeDialect {}, &wrapped)?;
        if let Some(Statement::Query(query)) = statements.first() {
            **source = query.as_ref().clone();
            return Ok(true);
        }
        Ok(false)
    }

    async fn count_query_rows(
        &self,
        session: &mut Session,
        request: &ExecuteRequest<'_>,
        source: &str,
    ) -> Result<i64, EmulatorError> {
        let sql = format!("SELECT COUNT(*) FROM ({source}) AS __sf_count");
        let (_, batches, _) = self
            .execute_query_data(session, &sql, request, &Default::default())
            .await?;
        let count = batches
            .first()
            .filter(|batch| batch.num_columns() > 0 && batch.num_rows() > 0)
            .and_then(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .map(|values| values.value(0))
            })
            .unwrap_or(0);
        Ok(count)
    }

    /// Reserve `count` values of an `AUTOINCREMENT`/`IDENTITY` column and return
    /// the first one.
    ///
    /// The sequence is seeded from the column's own extreme — its maximum for a
    /// positive step, its minimum for a negative one — the first time it is used,
    /// then advanced in memory, so two sessions inserting at the same time cannot
    /// draw the same value and a column that already holds explicit values keeps
    /// producing distinct ones. A range with no value left is an error, not a
    /// wrapped or repeated one (`querying-sequences`).
    async fn reserve_identity_block(
        &self,
        session: &mut Session,
        request: &ExecuteRequest<'_>,
        database: &str,
        schema: &str,
        table: &str,
        column: &DeclaredColumn,
        identity: &ColumnIdentity,
        count: i64,
    ) -> Result<i64, EmulatorError> {
        let key = crate::catalog::sequence_key(database, schema, table, &column.name);
        let mut observed = None;
        if !self.catalog.has_sequence(&key) {
            // Internal lookups address storage keys (always lower case) and skip
            // the quoted-identifier lowering pass, so quote the key.
            let qualified = format!(
                "{}.{}.{}",
                crate::model::ident::quote(&crate::catalog::normalize(database)),
                crate::model::ident::quote(&crate::catalog::normalize(schema)),
                crate::model::ident::quote(&crate::catalog::normalize(table))
            );
            observed = self
                .identity_bound(session, request, &qualified, column, identity.step)
                .await?;
        }
        self.catalog
            .reserve_sequence(&key, identity.start, observed, identity.step, count.max(1))
            .ok_or_else(|| {
                EmulatorError::NumberOutOfRange(format!(
                    "the AUTOINCREMENT/IDENTITY sequence of column '{}' in {}.{} has no \
                     values left in the 64-bit range",
                    column.display_name(),
                    schema,
                    table
                ))
            })
    }

    /// The stored value an `AUTOINCREMENT`/`IDENTITY` column continues from,
    /// truncated to whole numbers: the highest one for a positive `step`, the
    /// lowest for a negative one.
    ///
    /// The value is read in the column's own storage type, so a `NUMBER`/`INT`
    /// column seeds exactly (a `DOUBLE` round trip loses the low bits above 2^53
    /// and could re-issue an existing key), while a `FLOAT` column — which cannot
    /// hold every integer past 2^53 anyway — truncates. A value past the 64-bit
    /// range clamps to the boundary, so the reservation reports the exhausted
    /// range instead of restarting from `START`.
    async fn identity_bound(
        &self,
        session: &mut Session,
        request: &ExecuteRequest<'_>,
        qualified_table: &str,
        column: &DeclaredColumn,
        step: i64,
    ) -> Result<Option<i64>, EmulatorError> {
        // A negative step runs downward, so the column's *minimum* is the value it
        // continues from; seeding from the maximum would re-issue the value just
        // below it.
        let aggregate = if step < 0 { "MIN" } else { "MAX" };
        let sql = format!(
            "SELECT {aggregate}({column}) FROM {qualified_table}",
            column = crate::model::ident::quote(&column.name),
        );
        let (_, batches, _) = self
            .execute_query_data(session, &sql, request, &Default::default())
            .await?;
        let Some(values) = batches
            .first()
            .filter(|batch| batch.num_columns() > 0 && batch.num_rows() > 0)
            .map(|batch| batch.column(0))
        else {
            return Ok(None);
        };
        use datafusion::arrow::array::Array;
        use datafusion::arrow::datatypes::DataType;
        // An aggregate over an empty table is one NULL row, so every branch skips
        // NULLs: reading the slot directly would turn "no rows yet" into `0` and
        // seed the sequence from zero instead of `START`.
        let bound = match values.data_type() {
            // `INT`/`NUMBER` are `Decimal128`; an `Int64` column is storage written
            // before the numeric types were widened.
            DataType::Int64 => values
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .map(|values| values.iter().flatten().next()),
            DataType::Decimal128(_, scale) => values
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Decimal128Array>()
                .map(|values| {
                    let divisor = 10_i128.checked_pow(*scale as u32).unwrap_or(i128::MAX);
                    values.iter().flatten().next().map(|value| {
                        (value / divisor).clamp(i64::MIN as i128, i64::MAX as i128) as i64
                    })
                }),
            // A `FLOAT` cannot hold every integer past 2^53 anyway, so truncating is
            // the closest it can get to the stored maximum.
            DataType::Float64 => values
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Float64Array>()
                .map(|values| {
                    values
                        .iter()
                        .flatten()
                        .next()
                        .map(|value| value.trunc() as i64)
                }),
            other => {
                return Err(EmulatorError::Unsupported(format!(
                    "AUTOINCREMENT/IDENTITY cannot read the stored bound of a '{other}' column"
                )));
            }
        };
        Ok(bound.flatten())
    }

    /// Wrap insert values that target a `VARCHAR(n)` column in a length guard.
    ///
    /// `INSERT` is planned by DataFusion through the Delta provider's
    /// `insert_into`, which never sees `catalog::write_batches`, so the declared
    /// length limit has to be enforced on the value expression. Snowflake raises
    /// error 100078 instead of truncating.
    /// Refuse a semi-structured constructor in an `INSERT … VALUES` clause.
    ///
    /// Snowflake allows these in the *source* of an `INSERT … SELECT` but not as
    /// a VALUES expression: `INSERT INTO t VALUES (PARSE_JSON('1'))` is
    /// `002014 (22000) Invalid expression [PARSE_JSON('1')] in VALUES clause`.
    /// `PARSE_JSON`/`TO_VARIANT` are rejected wherever they appear; the other
    /// constructors (`OBJECT_CONSTRUCT`, `ARRAY_CONSTRUCT`, …) only when the
    /// target column is semi-structured, because into a `VARCHAR` Snowflake
    /// reports its type mismatch instead.
    async fn reject_values_semi_structured(
        &self,
        session: &Session,
        insert: &datafusion::sql::sqlparser::ast::Insert,
    ) -> Result<(), EmulatorError> {
        use datafusion::sql::sqlparser::ast::TableObject;

        let Some(source) = &insert.source else {
            return Ok(());
        };
        let SetExpr::Values(values) = source.body.as_ref() else {
            return Ok(());
        };
        if values.rows.is_empty() {
            return Ok(());
        }

        // Which target columns are semi-structured, in VALUES order.
        let mut semi_structured: Vec<bool> = Vec::new();
        if let TableObject::TableName(name) = &insert.table
            && let Ok((database, schema, table)) = resolve_table_name(name, session)
            && let Some(provider) = self
                .catalog
                .lookup_table_provider(&database, &schema, &table)
                .await
            && let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        {
            let declared = provider_table.columns();
            let order: Vec<usize> = if insert.columns.is_empty() {
                (0..declared.len()).collect()
            } else {
                insert
                    .columns
                    .iter()
                    .filter_map(|name| {
                        let column = ast_helpers::last_ident_key(name);
                        declared
                            .iter()
                            .position(|declared| declared.name.eq_ignore_ascii_case(&column))
                    })
                    .collect()
            };
            semi_structured = order
                .iter()
                .map(|index| {
                    matches!(
                        declared[*index].snowflake_type,
                        SnowflakeType::Variant | SnowflakeType::Object | SnowflakeType::Array
                    )
                })
                .collect();
        }

        for row in &values.rows {
            for (position, value) in row.iter().enumerate() {
                let target_is_semi_structured =
                    semi_structured.get(position).copied().unwrap_or(false);
                if has_values_forbidden_call(value, target_is_semi_structured) {
                    return Err(EmulatorError::InvalidValueExpression(value.to_string()));
                }
            }
        }
        Ok(())
    }

    async fn guard_insert_text_lengths(
        &self,
        session: &Session,
        insert: &mut datafusion::sql::sqlparser::ast::Insert,
    ) -> Result<bool, EmulatorError> {
        use datafusion::sql::sqlparser::ast::SelectItem;

        // `insert.table` is a `TableObject`; only a plain table reference has a
        // resolvable name.
        let name = match &insert.table {
            datafusion::sql::sqlparser::ast::TableObject::TableName(name) => name,
            _ => return Ok(false),
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Some(provider) = self
            .catalog
            .lookup_table_provider(&database, &schema, &table)
            .await
        else {
            return Ok(false);
        };
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(false);
        };
        let declared = provider_table.columns();
        let limits: Vec<Option<u64>> = declared
            .iter()
            .map(|column| match column.snowflake_type {
                SnowflakeType::Text {
                    length: Some(length),
                } if length < crate::model::types::DEFAULT_VARCHAR_LENGTH => Some(length),
                _ => None,
            })
            .collect();
        if limits.iter().all(Option::is_none) {
            return Ok(false);
        }
        // An explicit column list reorders the target columns.
        let order: Vec<usize> = if insert.columns.is_empty() {
            (0..limits.len()).collect()
        } else {
            insert
                .columns
                .iter()
                .filter_map(|name| {
                    let column = ast_helpers::last_ident_key(name);
                    declared
                        .iter()
                        .position(|declared| declared.name.eq_ignore_ascii_case(&column))
                })
                .collect()
        };
        let limit_for = |index: usize| -> Option<i64> {
            order
                .get(index)
                .and_then(|target| limits.get(*target).copied().flatten())
                .map(|length| length as i64)
        };
        if (0..order.len()).all(|index| limit_for(index).is_none()) {
            return Ok(false);
        }

        let mut guarded = false;
        let Some(source) = insert.source.as_deref_mut() else {
            return Ok(false);
        };
        match source.body.as_mut() {
            SetExpr::Values(values) => {
                for row in &mut values.rows {
                    for (index, value) in row.iter_mut().enumerate() {
                        if let Some(limit) = limit_for(index) {
                            *value = length_guard(value.clone(), limit);
                            guarded = true;
                        }
                    }
                }
            }
            SetExpr::Select(select) => {
                for (index, item) in select.projection.iter_mut().enumerate() {
                    let Some(limit) = limit_for(index) else {
                        continue;
                    };
                    match item {
                        SelectItem::UnnamedExpr(expr) => {
                            *expr = length_guard(expr.clone(), limit);
                            guarded = true;
                        }
                        SelectItem::ExprWithAlias { expr, .. } => {
                            *expr = length_guard(expr.clone(), limit);
                            guarded = true;
                        }
                        // A wildcard or qualified wildcard spreads an unknown
                        // number of columns; leave it to the planner.
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        Ok(guarded)
    }

    async fn execute_update(
        &self,
        session: &mut Session,
        update: &datafusion::sql::sqlparser::ast::Update,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let mut update = update.clone();
        // The value rules of the column (hex text, JSON canonicalisation, the
        // declared length, the hidden `TIMESTAMP_TZ` offset) are rewrite passes
        // over the assignments, so they have to run for `UPDATE … FROM` too:
        // that path writes through the Delta provider as well.
        let tz_rewritten =
            insert_rewrite::rewrite_update_tz(self, session, &mut update, request.bindings).await?;
        let binary_rewritten =
            insert_rewrite::rewrite_update_binary(self, session, &mut update, request.bindings)
                .await?;
        let variant_rewritten =
            insert_rewrite::rewrite_update_variant(self, session, &mut update).await?;
        let length_guarded = self.guard_update_text_lengths(session, &mut update).await?;
        // DataFusion has no `UPDATE … FROM`; the rows are computed and applied
        // one at a time, which is the only write path that can join.
        if update.from.is_some() {
            return Box::pin(self.execute_update_from(session, &update, request)).await;
        }
        self.rewrite_update_functions(session, &mut update).await?;
        let statement = Statement::Update(update);
        if tz_rewritten {
            let request = ExecuteRequest {
                sql: "",
                bindings: None,
                describe_only: request.describe_only,
                multi_statement_count: request.multi_statement_count,
                timezone: request.timezone.clone(),
            };
            self.execute_query(session, &statement, StatementKind::Update, &request)
                .await
        } else {
            let _ = (binary_rewritten, variant_rewritten, length_guarded);
            self.execute_query(session, &statement, StatementKind::Update, request)
                .await
        }
    }

    /// Execute the documented `UPDATE … FROM` form one matched row at a time.
    async fn execute_update_from(
        &self,
        session: &mut Session,
        update: &datafusion::sql::sqlparser::ast::Update,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let (targets, rows, multi_joined) =
            update_from::rows_to_update(self, session, request, update).await?;
        if session.error_on_nondeterministic_update && multi_joined > 0 {
            let offending = rows
                .iter()
                .find(|row| row.matches > 1)
                .map(|row| row.values_text.as_slice())
                .unwrap_or_default();
            return Err(update_from::duplicate_row_error(offending));
        }
        let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } =
            &update.table.relation
        else {
            return Err(EmulatorError::Unsupported(
                "UPDATE … FROM requires a plain target table".to_string(),
            ));
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await
        else {
            return Err(EmulatorError::ObjectNotFound(format!(
                "{database}.{schema}.{table}"
            )));
        };
        if rows.is_empty() {
            return Ok(QueryResult::dml(
                Uuid::new_v4().to_string(),
                StatementKind::Update,
                vec![0, multi_joined],
            ));
        }
        // One update for the whole statement: the filter selects every matched
        // row and each assignment is a `CASE` that picks that row's value. A
        // single Delta commit keeps the statement atomic, and the row-by-row
        // alternative would commit once per row.
        let filter = dml_rewrite::or_all(rows.iter().map(|row| row.filter.clone()).collect());
        let assignments = targets
            .iter()
            .enumerate()
            .map(|(index, target)| {
                let branches = rows
                    .iter()
                    .filter_map(|row| {
                        row.values.get(index).cloned().map(|value| {
                            (
                                Box::new(row.filter.clone()),
                                Box::new(datafusion::logical_expr::Expr::Literal(value, None)),
                            )
                        })
                    })
                    .collect::<Vec<_>>();
                let expression =
                    datafusion::logical_expr::Expr::Case(datafusion::logical_expr::expr::Case {
                        expr: None,
                        when_then_expr: branches,
                        // The filter already restricts the update to the matched
                        // rows, so the fallback is never used.
                        else_expr: Some(Box::new(datafusion::logical_expr::col(
                            target.name.as_str(),
                        ))),
                    });
                (target.name.clone(), expression)
            })
            .collect::<Vec<_>>();
        let state = session.context.state();
        let plan = provider.update(&state, assignments, vec![filter]).await?;
        let batches = datafusion::physical_plan::collect(plan, state.task_ctx()).await?;
        let updated = batches
            .first()
            .and_then(|batch| batch.column_by_name("count"))
            .and_then(|column| {
                column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            })
            .and_then(|values| values.iter().flatten().next())
            .unwrap_or(0);
        Ok(QueryResult::dml(
            Uuid::new_v4().to_string(),
            StatementKind::Update,
            vec![updated, multi_joined],
        ))
    }

    /// Wrap `UPDATE ... SET` values that target a `VARCHAR(n)` column in a length
    /// guard.
    ///
    /// `UPDATE` is planned through the Delta provider's `update`, which never
    /// sees `catalog::write_batches`, so the declared length limit has to be
    /// enforced on the assigned value. Snowflake raises error 100078 instead of
    /// truncating, exactly as the `INSERT` guard does.
    async fn guard_update_text_lengths(
        &self,
        session: &Session,
        update: &mut datafusion::sql::sqlparser::ast::Update,
    ) -> Result<bool, EmulatorError> {
        use datafusion::sql::sqlparser::ast::AssignmentTarget;

        let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } =
            &update.table.relation
        else {
            return Ok(false);
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await
        else {
            return Ok(false);
        };
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(false);
        };
        let limits = provider_table
            .columns()
            .iter()
            .filter_map(|column| match column.snowflake_type {
                SnowflakeType::Text {
                    length: Some(length),
                } if length < crate::model::types::DEFAULT_VARCHAR_LENGTH => {
                    Some((column.name.clone(), length as i64))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if limits.is_empty() {
            return Ok(false);
        }
        let mut guarded = false;
        for assignment in &mut update.assignments {
            let AssignmentTarget::ColumnName(target) = &assignment.target else {
                continue;
            };
            let target = ast_helpers::last_ident_key(target);
            let Some((_, limit)) = limits
                .iter()
                .find(|(column, _)| column.eq_ignore_ascii_case(&target))
            else {
                continue;
            };
            assignment.value = length_guard(assignment.value.clone(), *limit);
            guarded = true;
        }
        Ok(guarded)
    }

    async fn rewrite_update_functions(
        &self,
        session: &Session,
        update: &mut datafusion::sql::sqlparser::ast::Update,
    ) -> Result<(), EmulatorError> {
        let datafusion::sql::sqlparser::ast::TableFactor::Table { name, alias, .. } =
            &update.table.relation
        else {
            return Ok(());
        };
        let (database, schema, table) = resolve_table_name(name, session)?;
        let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await
        else {
            return Ok(());
        };
        let Some(provider_table) = (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
        else {
            return Ok(());
        };
        let tz_columns = provider_table
            .columns()
            .iter()
            .filter(|column| matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }))
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        if tz_columns.is_empty() {
            return Ok(());
        }
        let table_key = alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| table.clone());
        tz_rewrite::rewrite_update(
            update,
            &tz_rewrite::TzContext {
                table_key,
                table_name: table,
                tz_columns,
                visible_columns: provider_table
                    .columns()
                    .iter()
                    .map(|column| column.name.clone())
                    .collect(),
                ..tz_context(session)
            },
        );
        Ok(())
    }

    async fn execute_query(
        &self,
        session: &mut Session,
        statement: &Statement,
        kind: StatementKind,
        request: &ExecuteRequest<'_>,
    ) -> Result<QueryResult, EmulatorError> {
        let mut statement = statement.clone();
        // Before the rewrites: the wildcard expansion invents quoted aliases for
        // the expanded columns, and those must not be mistaken for the user's own
        // (`SELECT *` has to keep the table's display names).
        let alias_display = crate::model::ident::alias_display(&statement);
        // User-defined calls are expanded twice around the view pass: once
        // before, so a body that reads a view is expanded by it, and once after,
        // so a call written inside a view is expanded too (§5.7).
        Box::pin(udf_rewrite::expand(session, &mut statement)).await?;
        let registered = select_rewrite::rewrite_statement(session, &mut statement).await?;
        // Time Travel and RESULT_SCAN reads register temporary tables; they live
        // exactly as long as this statement.
        let _temporary = select_rewrite::TempTables::new(session.context.clone(), registered);
        self.rewrite_row_sources(session, &mut statement).await;
        Box::pin(udf_rewrite::expand(session, &mut statement)).await?;
        self.rewrite_tz_projection(session, &mut statement).await?;
        crate::model::ident::lowercase_quoted_identifiers(&mut statement);
        self.apply_column_rewrites(session, &mut statement).await?;
        str_rewrite::rewrite_statement(&mut statement);
        agg_rewrite::rewrite_statement(&mut statement)?;
        window_rewrite::rewrite_statement(&mut statement)?;
        dt_rewrite::rewrite_statement(&mut statement, &dt_context(session))?;
        cast_rewrite::rewrite_statement(&mut statement);
        type_rewrite::rewrite_statement(&mut statement);
        tracing::debug!("rewritten query: {statement}");
        let (sql, bind_count) =
            rewrite_parameters(&str_lex::escape_literals(&statement.to_string()));
        let sql = rewrite_session_functions(&sql, session);
        let decoded = decode_bindings(request.bindings)?;
        let handle = Uuid::new_v4().to_string();

        match decoded {
            DecodedBindings::None => {
                let output = self
                    .run_sql(
                        session,
                        &sql,
                        None,
                        kind,
                        bind_count,
                        handle,
                        &alias_display,
                    )
                    .await?;
                Ok(with_sql_output(
                    QueryResult::new(
                        Uuid::new_v4().to_string(),
                        kind,
                        output.columns,
                        output.batches,
                    ),
                    output.tz_offsets,
                    bind_count,
                ))
            }
            DecodedBindings::Positional(entries) => {
                let params = positional_params(&entries)?;
                let output = self
                    .run_sql(
                        session,
                        &sql,
                        Some(params),
                        kind,
                        bind_count,
                        handle,
                        &alias_display,
                    )
                    .await?;
                Ok(with_sql_output(
                    QueryResult::new(
                        Uuid::new_v4().to_string(),
                        kind,
                        output.columns,
                        output.batches,
                    ),
                    output.tz_offsets,
                    bind_count,
                ))
            }
            DecodedBindings::Named(entries) => {
                let params = named_params(&entries)?;
                let output = self
                    .run_sql(
                        session,
                        &sql,
                        Some(params),
                        kind,
                        bind_count,
                        handle,
                        &alias_display,
                    )
                    .await?;
                Ok(with_sql_output(
                    QueryResult::new(
                        Uuid::new_v4().to_string(),
                        kind,
                        output.columns,
                        output.batches,
                    ),
                    output.tz_offsets,
                    bind_count,
                ))
            }
            DecodedBindings::Batch(rows) => {
                let mut all_batches = Vec::new();
                let mut columns = Vec::new();
                let mut counts = Vec::new();
                for row in rows {
                    let params = positional_params(&row)?;
                    let output = self
                        .run_sql(
                            session,
                            &sql,
                            Some(params),
                            kind,
                            bind_count,
                            Uuid::new_v4().to_string(),
                            &alias_display,
                        )
                        .await?;
                    if columns.is_empty() {
                        columns = output.columns;
                    }
                    if kind.is_dml() {
                        let count = output
                            .batches
                            .first()
                            .and_then(|batch| batch.columns().first())
                            .and_then(|column| {
                                column
                                    .as_any()
                                    .downcast_ref::<datafusion::arrow::array::UInt64Array>()
                            })
                            .and_then(|values| values.iter().flatten().next())
                            .unwrap_or(0);
                        counts.push(count);
                    } else {
                        all_batches.extend(output.batches);
                    }
                }
                if kind.is_dml() {
                    let total: u64 = counts.iter().sum();
                    let counts = match kind {
                        StatementKind::Update => vec![total, 0],
                        _ => vec![total],
                    };
                    Ok(with_binds(
                        QueryResult::dml(Uuid::new_v4().to_string(), kind, counts),
                        bind_count,
                    ))
                } else {
                    Ok(with_binds(
                        QueryResult::new(Uuid::new_v4().to_string(), kind, columns, all_batches),
                        bind_count,
                    ))
                }
            }
        }
    }

    async fn execute_query_data(
        &self,
        session: &mut Session,
        sql: &str,
        request: &ExecuteRequest<'_>,
        alias_display: &std::collections::HashMap<String, String>,
    ) -> Result<
        (
            Vec<ResultColumn>,
            Vec<RecordBatch>,
            HashMap<usize, ArrayRef>,
        ),
        EmulatorError,
    > {
        let sql = self.rewrite_statement_sql(session, sql).await?;
        let (sql, bind_count) = rewrite_parameters(&sql);
        let sql = rewrite_session_functions(&sql, session);
        let decoded = decode_bindings(request.bindings)?;
        let params = match decoded {
            DecodedBindings::Positional(entries) => Some(positional_params(&entries)?),
            DecodedBindings::Named(entries) => Some(named_params(&entries)?),
            _ => None,
        };
        let handle = Uuid::new_v4().to_string();
        let output = self
            .run_sql(
                session,
                &sql,
                params,
                StatementKind::Select,
                bind_count,
                handle,
                alias_display,
            )
            .await?;
        Ok((output.columns, output.batches, output.tz_offsets))
    }

    /// Re-apply every statement rewrite to raw SQL text.
    ///
    /// [`execute_query_data`] is handed text by the CTAS path (and by the row
    /// count helper) rather than an AST, so the rewrites that every other path
    /// applies to the statement have to be applied here too; without them the
    /// same expression would behave differently inside a `CREATE TABLE AS
    /// SELECT`. The chain is the same one `execute_query` runs: row sources
    /// (FLATTEN / SPLIT_TO_TABLE), the semi-structured rewrite, then the string,
    /// aggregate, window, date/time and cast rewrites. An unparseable statement is
    /// passed through unchanged so the normal error path still reports the parse
    /// error with better context.
    async fn rewrite_statement_sql(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<String, EmulatorError> {
        let dialect = SnowflakeDialect {};
        let normalized = normalize_date_time_sql(&str_lex::decode_literals(sql));
        let Ok(mut statements) = Parser::parse_sql(&dialect, &normalized) else {
            tracing::debug!("statement rewrite skipped; SQL does not parse: {sql}");
            return Ok(sql.to_string());
        };
        for statement in &mut statements {
            // The JSON context reads the catalog, so it is built after the row
            // sources have been rewritten and before the JSON pass runs.
            self.rewrite_row_sources(session, statement).await;
            self.apply_column_rewrites(session, statement).await?;
            str_rewrite::rewrite_statement(statement);
            agg_rewrite::rewrite_statement(statement)?;
            window_rewrite::rewrite_statement(statement)?;
            dt_rewrite::rewrite_statement(statement, &dt_context(session))?;
            cast_rewrite::rewrite_statement(statement);
            type_rewrite::rewrite_statement(statement);
        }
        Ok(str_lex::escape_literals(
            &statements
                .iter()
                .map(|statement| statement.to_string())
                .collect::<Vec<_>>()
                .join("; "),
        ))
    }

    async fn run_sql(
        &self,
        session: &mut Session,
        sql: &str,
        params: Option<ParamValues>,
        kind: StatementKind,
        bind_count: usize,
        handle: String,
        alias_display: &std::collections::HashMap<String, String>,
    ) -> Result<SqlOutput, EmulatorError> {
        let frame = session.context.sql(sql).await?;
        // A set operation whose branches disagree on a column type is converted
        // rather than rejected: Snowflake resolves a common type per column
        // (`sql-reference/operators-query`). DataFusion keeps the first branch's
        // schema instead, so the plan has to be rewritten before it runs.
        let frame = match set_operations::coerce(frame.logical_plan().clone())? {
            Some(plan) => DataFrame::new(session.context.state(), plan),
            None => frame,
        };
        // `SYSTEM$TYPEOF` needs the plan's declared types, not the values.
        let plan = self
            .resolve_system_typeof(session, frame.logical_plan().clone())
            .await?;
        let frame = DataFrame::new(session.context.state(), plan);
        let frame = match params {
            Some(params) => frame.with_param_values(params)?,
            None => frame,
        };
        let columns = if kind.is_dml() {
            Vec::new()
        } else {
            self.result_columns(session, &frame, alias_display).await
        };
        let plan_schema = frame.logical_plan().schema().clone();
        let batches = frame.collect().await?;
        if !kind.is_dml() {
            validate_batch_schemas(&batches, &plan_schema)?;
        }
        if kind.is_dml() {
            let count = batches
                .first()
                .and_then(|batch| batch.column_by_name("count"))
                .and_then(|column| {
                    column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::UInt64Array>()
                })
                .and_then(|values| values.iter().flatten().next())
                .unwrap_or_else(|| batches.iter().map(RecordBatch::num_rows).sum::<usize>() as u64);
            let counts = match kind {
                StatementKind::Update => vec![count, 0],
                _ => vec![count],
            };
            let names = kind.dml_columns().unwrap_or_default();
            let columns = names
                .iter()
                .map(|name| ResultColumn::dml_column(name))
                .collect();
            Ok(SqlOutput {
                columns,
                batches: vec![dml_count_batch(counts, kind)],
                tz_offsets: HashMap::new(),
            })
        } else {
            let _ = bind_count;
            let _ = handle;
            let (mut batches, tz_offsets) = strip_hidden_columns(batches)?;
            align_declared_numerics(&columns, &mut batches)?;
            Ok(SqlOutput {
                columns,
                batches,
                tz_offsets,
            })
        }
    }

    /// `SHOW TABLES [ LIKE ] [ IN … ] [ STARTS WITH ] [ LIMIT n [ FROM ] ]`.
    ///
    /// Rows are ordered lexicographically by database, schema and name: the
    /// documented order, and what makes `LIMIT … FROM '<cursor>'` a stable page,
    /// since the cursor compares against the object name.
    async fn show_tables(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::TABLES;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;

        let databases = self.scoped_databases(&scope).await;
        let mut objects: Vec<ShowObjectRow> = Vec::new();
        for database in databases {
            let schemas = self.scoped_schemas(&scope, &database).await;
            for schema in schemas {
                objects.extend(
                    Box::pin(self.show_objects_in_namespace(session, &database, &schema, &filters))
                        .await?,
                );
            }
        }
        let mut rows: Vec<Vec<String>> = objects
            .into_iter()
            .map(|object| {
                vec![
                    object.name,
                    object.database,
                    object.schema,
                    object.kind,
                    object.comment,
                    object.cluster_by,
                    object
                        .row_count
                        .map(|count| count.to_string())
                        .unwrap_or_default(),
                    object
                        .bytes
                        .map(|bytes| bytes.to_string())
                        .unwrap_or_default(),
                    object
                        .retention
                        .map(|days| days.to_string())
                        .unwrap_or_default(),
                ]
            })
            .collect();
        rows.sort_by(|a, b| (&a[1], &a[2], &a[0]).cmp(&(&b[1], &b[2], &b[0])));
        show_scope::apply_limit(&mut rows, 0, filters.from.as_deref(), filters.limit);
        Ok(string_result(
            StatementKind::Show,
            &[
                "name",
                "database_name",
                "schema_name",
                "kind",
                "comment",
                "cluster_by",
                "rows",
                "bytes",
                "retention_time",
            ],
            rows,
        ))
    }

    /// The objects of one (database, schema): tables, views, and the session's
    /// temporary tables.
    ///
    /// `SHOW TABLES` and `SHOW OBJECTS` list the same objects and differ only in
    /// the columns they project, so the walk and the metadata reads happen once.
    async fn show_objects_in_namespace(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        filters: &show_scope::Filters,
    ) -> Result<Vec<ShowObjectRow>, EmulatorError> {
        // A view's sidecar carries its creation time and comment; a table's comes
        // from the stats sidecar, so the two are collected separately.
        let views: std::collections::HashMap<String, crate::catalog::ViewDefinition> = self
            .catalog
            .view_definitions(database, schema)
            .await
            .into_iter()
            .map(|view| {
                (
                    crate::model::types::snowflake_name(&view.name).to_lowercase(),
                    view,
                )
            })
            .collect();
        // A temporary table belongs to its session's namespace alone, so it is
        // merged into that namespace's listing and no other.
        let in_session = database.eq_ignore_ascii_case(&session.database)
            && schema.eq_ignore_ascii_case(&session.schema);
        let mut tables = Vec::new();
        if in_session {
            tables.extend(session.temp().table_names(database, schema));
        }
        for name in self.catalog.table_names(database, schema).await {
            if !tables.contains(&name) {
                tables.push(name);
            }
        }
        for name in views.keys() {
            if !tables.contains(name) {
                tables.push(name.clone());
            }
        }
        let mut rows = Vec::new();
        for name in tables {
            let view = views.get(&name);
            // A temporary table shadows a permanent one of the same name.
            let temporary = if in_session && view.is_none() {
                session
                    .temp()
                    .table_provider(database, schema, &name)
                    .await
                    .and_then(|provider| {
                        (provider.as_ref() as &dyn Any)
                            .downcast_ref::<SnowflakeTable>()
                            .map(|table| (table.properties().clone(), table.path().to_path_buf()))
                    })
            } else {
                None
            };
            let (properties, stats) = match temporary {
                Some((properties, path)) => {
                    (Some(properties), self.catalog.stats_by_path(&path).await)
                }
                None if view.is_none() => (
                    self.catalog.table_properties(database, schema, &name).await,
                    self.catalog.table_stats(database, schema, &name).await,
                ),
                None => (None, None),
            };
            let kind = match view {
                Some(_) => "VIEW",
                None if properties.is_some() => properties
                    .as_ref()
                    .map(|properties| properties.label())
                    .unwrap_or("VIEW"),
                None => "VIEW",
            };
            let properties = properties.unwrap_or_default();
            let display = properties.display(&name);
            if !keeps_name(filters.like.as_deref(), &display) {
                continue;
            }
            if !show_scope::keeps_prefix(filters.starts_with.as_deref(), &display) {
                continue;
            }
            rows.push(ShowObjectRow {
                name: display,
                database: database.to_uppercase(),
                schema: schema.to_uppercase(),
                kind: kind.to_string(),
                comment: view
                    .and_then(|view| view.comment.clone())
                    .or(properties.comment.clone())
                    .unwrap_or_default(),
                cluster_by: properties.cluster_by_display(),
                row_count: stats.as_ref().and_then(|stats| stats.row_count),
                bytes: stats.as_ref().and_then(|stats| stats.bytes),
                retention: properties
                    .data_retention_time_in_days
                    .map(|days| days as i64),
                created_micros: stats
                    .as_ref()
                    .and_then(|stats| stats.created_micros)
                    .or_else(|| view.and_then(|view| view.created_on.map(|millis| millis * 1000))),
            });
        }
        Ok(rows)
    }

    /// `SHOW OBJECTS [ LIKE ] [ IN … ] [ STARTS WITH ] [ LIMIT n [ FROM ] ]`
    /// (`sql-reference/sql/show-objects`).
    ///
    /// The same objects `SHOW TABLES` lists, in the documented sixteen columns.
    /// Objects with the same name appear once when no `IN` clause is given
    /// (documented in the page's usage notes).
    async fn show_objects(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::OBJECTS;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;
        let mut objects: Vec<ShowObjectRow> = Vec::new();
        for database in self.scoped_databases(&scope).await {
            for schema in self.scoped_schemas(&scope, &database).await {
                objects.extend(
                    Box::pin(self.show_objects_in_namespace(session, &database, &schema, &filters))
                        .await?,
                );
            }
        }
        if options.show_in.is_none() {
            // "Objects with the same name are only displayed once if no IN clause
            // is used." The survivor is the first in (database, schema, name)
            // order, so the kept row is deterministic.
            objects.sort_by(|a, b| {
                (&a.database, &a.schema, &a.name).cmp(&(&b.database, &b.schema, &b.name))
            });
            let mut seen = std::collections::HashSet::new();
            objects.retain(|object| seen.insert(object.name.clone()));
        }
        let mut rows: Vec<Vec<String>> = objects
            .into_iter()
            .map(|object| {
                let created_on = object
                    .created_micros
                    .and_then(chrono::DateTime::from_timestamp_micros)
                    .map(|time| show_timestamp(time, &session.timezone))
                    .unwrap_or_default();
                vec![
                    created_on,
                    object.name,
                    object.database,
                    object.schema,
                    object.kind,
                    object.comment,
                    object.cluster_by,
                    object
                        .row_count
                        .map(|count| count.to_string())
                        .unwrap_or_default(),
                    object
                        .bytes
                        .map(|bytes| bytes.to_string())
                        .unwrap_or_default(),
                    "EMULATOR_USER".to_string(),
                    object
                        .retention
                        .map(|days| days.to_string())
                        .unwrap_or_default(),
                    "ROLE".to_string(),
                    "N".to_string(), // is_hybrid
                    "N".to_string(), // is_dynamic
                    "N".to_string(), // is_iceberg
                    "N".to_string(), // is_interactive
                ]
            })
            .collect();
        rows.sort_by(|a, b| (&a[2], &a[3], &a[1]).cmp(&(&b[2], &b[3], &b[1])));
        show_scope::apply_limit(&mut rows, 1, filters.from.as_deref(), filters.limit);
        Ok(string_result(
            StatementKind::Show,
            &[
                "created_on",
                "name",
                "database_name",
                "schema_name",
                "kind",
                "comment",
                "cluster_by",
                "rows",
                "bytes",
                "owner",
                "retention_time",
                "owner_role_type",
                "is_hybrid",
                "is_dynamic",
                "is_iceberg",
                "is_interactive",
            ],
            rows,
        ))
    }

    /// `SHOW VIEWS [ LIKE ] [ IN … ] [ STARTS WITH ] [ LIMIT n [ FROM ] ]`
    /// (`sql-reference/sql/show-views`).
    ///
    /// A view has no Delta table, so its metadata comes from the sidecar; the
    /// `text` column is the stored `SELECT`, which is what a live account reports
    /// for a secure or non-secure view alike.
    async fn show_views(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::VIEWS;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;
        let mut rows: Vec<Vec<String>> = Vec::new();
        for database in self.scoped_databases(&scope).await {
            for schema in self.scoped_schemas(&scope, &database).await {
                for view in self.catalog.view_definitions(&database, &schema).await {
                    // `created_on` is a TIMESTAMP_LTZ like every other SHOW
                    // timestamp: rendered in the session timezone with its offset.
                    let created_on = view
                        .created_on
                        .and_then(chrono::DateTime::from_timestamp_millis)
                        .map(|time| show_timestamp(time, &session.timezone))
                        .unwrap_or_default();
                    let name = view.name.clone();
                    if !keeps_name(filters.like.as_deref(), &name) {
                        continue;
                    }
                    if !show_scope::keeps_prefix(filters.starts_with.as_deref(), &name) {
                        continue;
                    }
                    rows.push(vec![
                        created_on,
                        name,
                        String::new(), // reserved
                        "VIEW".to_string(),
                        database.to_uppercase(),
                        schema.to_uppercase(),
                        "EMULATOR_USER".to_string(),
                        view.comment.clone().unwrap_or_default(),
                        view.sql.clone(),
                        if view.secure { "Y" } else { "N" }.to_string(),
                        "N".to_string(),    // is_materialized
                        "ROLE".to_string(), // owner_role_type
                        "OFF".to_string(),  // change_tracking
                    ]);
                }
            }
        }
        rows.sort_by(|a, b| (&a[4], &a[5], &a[1]).cmp(&(&b[4], &b[5], &b[1])));
        show_scope::apply_limit(&mut rows, 1, filters.from.as_deref(), filters.limit);
        Ok(string_result(
            StatementKind::Show,
            &[
                "created_on",
                "name",
                "reserved",
                "kind",
                "database_name",
                "schema_name",
                "owner",
                "comment",
                "text",
                "is_secure",
                "is_materialized",
                "owner_role_type",
                "change_tracking",
            ],
            rows,
        ))
    }

    async fn show_databases(
        &self,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::DATABASES;
        let filters = show_scope::filters(policy, options)?;
        if options.show_in.is_some() {
            return Err(EmulatorError::Unsupported(
                "SHOW DATABASES IN is not documented".to_string(),
            ));
        }
        let mut rows = self
            .catalog
            .database_names()
            .await
            .into_iter()
            .map(|name| name.to_uppercase())
            .filter(|name| keeps_name(filters.like.as_deref(), name))
            .filter(|name| show_scope::keeps_prefix(filters.starts_with.as_deref(), name))
            .map(|name| vec![name])
            .collect::<Vec<_>>();
        rows.sort_by(|a, b| a[0].cmp(&b[0]));
        show_scope::apply_limit(&mut rows, 0, filters.from.as_deref(), filters.limit);
        Ok(string_result(StatementKind::Show, &["name"], rows))
    }

    async fn show_schemas(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        let policy = &show_scope::SCHEMAS;
        let filters = show_scope::filters(policy, options)?;
        let scope = show_scope::resolve(self, session, options, policy).await?;
        let mut rows: Vec<Vec<String>> = Vec::new();
        for database in self.scoped_databases(&scope).await {
            for schema in self.scoped_schemas(&scope, &database).await {
                let name = schema.to_uppercase();
                if !keeps_name(filters.like.as_deref(), &name) {
                    continue;
                }
                if !show_scope::keeps_prefix(filters.starts_with.as_deref(), &name) {
                    continue;
                }
                rows.push(vec![name, database.to_uppercase()]);
            }
        }
        rows.sort_by(|a, b| (&a[1], &a[0]).cmp(&(&b[1], &b[0])));
        show_scope::apply_limit(&mut rows, 0, filters.from.as_deref(), filters.limit);
        Ok(string_result(
            StatementKind::Show,
            &["name", "database_name"],
            rows,
        ))
    }

    async fn show_columns(
        &self,
        session: &Session,
        options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    ) -> Result<QueryResult, EmulatorError> {
        use datafusion::sql::sqlparser::ast::ShowStatementInParentType;

        // A single named table or view is fully specified, and live ignores
        // `STARTS WITH`/`LIMIT` there (they filter object names).
        let named_table = matches!(
            options.show_in.as_ref().map(|show_in| &show_in.parent_type),
            Some(
                Some(ShowStatementInParentType::Table)
                    | Some(ShowStatementInParentType::View)
                    | None
            )
        ) && options
            .show_in
            .as_ref()
            .is_some_and(|show_in| show_in.parent_name.is_some());
        let pattern = show_like_filter_impl(options, "COLUMNS", named_table)?;

        // A named view is an object with columns too, but it has no Delta table to
        // read them from: plan it, as DESCRIBE does, instead of answering "does
        // not exist" for an object `SHOW TABLES` lists.
        if let Some(show_in) = &options.show_in
            && matches!(
                show_in.parent_type,
                Some(ShowStatementInParentType::Table)
                    | Some(ShowStatementInParentType::View)
                    | None
            )
            && let Some(name) = &show_in.parent_name
        {
            let (database, schema, table) = resolve_table_name(name, session)?;
            // A table and a view cannot share a name, so the sidecar decides
            // before the table path is tried: `session.table_provider` answers
            // "does not exist" for a view.
            if let Some(definition) = self
                .catalog
                .view_definition(&database, &schema, &table)
                .await
            {
                return Box::pin(self.show_view_columns(
                    session,
                    &database,
                    &schema,
                    &definition,
                    pattern.as_deref(),
                ))
                .await;
            }
        }
        let (databases, schema_filter, table_filter) = match &options.show_in {
            Some(show_in) => match show_in.parent_type {
                Some(ShowStatementInParentType::Table)
                | Some(ShowStatementInParentType::View)
                | None => {
                    let Some(name) = &show_in.parent_name else {
                        return Err(EmulatorError::InvalidIdentifier(
                            "SHOW COLUMNS IN TABLE".to_string(),
                        ));
                    };
                    let (database, schema, table) = resolve_table_name(name, session)?;
                    // An explicitly named table must exist, like DESCRIBE TABLE.
                    let provider = session.table_provider(&database, &schema, &table).await?;
                    if (provider.as_ref() as &dyn Any)
                        .downcast_ref::<SnowflakeTable>()
                        .is_none()
                    {
                        return Err(EmulatorError::ObjectNotFound(format!(
                            "{database}.{schema}.{table}"
                        )));
                    }
                    (vec![database], Some(schema), Some(table))
                }
                Some(ShowStatementInParentType::Schema) => {
                    let (database, schema) = match &show_in.parent_name {
                        Some(name) => resolve_schema_name(name, session)?,
                        None => (session.database.clone(), session.schema.clone()),
                    };
                    // A schema that does not exist is an error, like the named
                    // table above: zero rows would read as "no columns here".
                    self.require_database(&database).await?;
                    self.require_schema(&database, &schema).await?;
                    (vec![database], Some(schema), None)
                }
                Some(ShowStatementInParentType::Database) => {
                    let database = show_in
                        .parent_name
                        .as_ref()
                        .map(ast_helpers::last_ident_key)
                        .unwrap_or_else(|| session.database.clone());
                    self.require_database(&database).await?;
                    (vec![database], None, None)
                }
                Some(ShowStatementInParentType::Account) => {
                    (self.catalog.database_names().await, None, None)
                }
            },
            None => (
                vec![session.database.clone()],
                Some(session.schema.clone()),
                None,
            ),
        };

        // `SHOW COLUMNS` documents only `LIKE` and `IN`
        // (`sql-reference/sql/show-columns`), and `LIKE` filters the **column**
        // name — the table comes from `IN TABLE <name>`.
        //
        // Resolve the visible tables first so the output is deterministic.
        let mut targets: Vec<(String, String, String)> = Vec::new();
        for database in databases {
            let schemas = match &schema_filter {
                Some(schema) => vec![schema.clone()],
                None => self.catalog.schema_names(&database).await,
            };
            for schema in schemas {
                for table in self.catalog.table_names(&database, &schema).await {
                    if let Some(filter) = &table_filter
                        && !table.eq_ignore_ascii_case(filter)
                    {
                        continue;
                    }
                    targets.push((database.clone(), schema.clone(), table));
                }
            }
        }
        targets.sort();

        let mut rows: Vec<ShowColumnRow> = Vec::new();
        for (database, schema, table) in targets {
            let provider = self
                .catalog
                .table_provider(&database, &schema, &table)
                .await?;
            let Some(provider_table) =
                (provider.as_ref() as &dyn Any).downcast_ref::<SnowflakeTable>()
            else {
                continue;
            };
            for column in provider_table.columns() {
                let column_name = snowflake_name(&column.name);
                if !keeps_name(pattern.as_deref(), &column_name) {
                    continue;
                }
                rows.push(ShowColumnRow {
                    table_name: table.to_uppercase(),
                    schema_name: schema.to_uppercase(),
                    column_name: column_name.clone(),
                    data_type: column.snowflake_type.show_data_type(column.nullable),
                    // Snowflake puts `NOT_NULL` (the constraint) or `true` here,
                    // as text, rather than a boolean.
                    nullable: if column.nullable { "true" } else { "NOT_NULL" }.to_string(),
                    default: column.default_sql.clone().unwrap_or_default(),
                    kind: "COLUMN".to_string(),
                    expression: String::new(),
                    comment: column.comment.clone().unwrap_or_default(),
                    database_name: database.to_uppercase(),
                    autoincrement: column.identity_display().unwrap_or_default(),
                    schema_evolution_record: None,
                    write_default: None,
                });
            }
        }

        Ok(show_columns_result(rows))
    }

    /// A view's output columns: `(display name, Snowflake type)`, derived from
    /// its **stored body** and renamed by a declared column list.
    ///
    /// One helper for `SHOW COLUMNS IN VIEW`, `DESCRIBE TABLE <view>` and (through
    /// the sidecar's recorded types) `INFORMATION_SCHEMA.COLUMNS`: the body is
    /// planned, never the view's name, because a view name can need quoting and
    /// the expansion path does not re-quote it.
    async fn view_output_columns(
        &self,
        session: &Session,
        view: &crate::catalog::ViewDefinition,
    ) -> Result<Vec<(String, crate::model::types::SnowflakeType)>, EmulatorError> {
        use datafusion::sql::sqlparser::{dialect::SnowflakeDialect, parser::Parser};

        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, &view.sql)?;
        let mut statement = statements
            .pop()
            .ok_or_else(|| EmulatorError::Sql("the view definition did not parse".to_string()))?;
        let columns = match Box::pin(self.planned_columns(session, &mut statement, None)).await {
            Ok((columns, _)) => columns,
            // A view whose body no longer resolves is *invalid*, and Snowflake
            // says so: the planner's own message names our internals.
            Err(_) => {
                return Err(EmulatorError::Sql(format!(
                    "View '{}' is invalid.",
                    view.name.to_uppercase()
                )));
            }
        };
        Ok(columns
            .into_iter()
            .enumerate()
            .map(|(index, column)| {
                let name = if view.columns_declared {
                    view.column_display
                        .get(index)
                        .filter(|display| !display.is_empty())
                        .cloned()
                        .unwrap_or_else(|| column.name.clone())
                } else {
                    column.name.clone()
                };
                let snowflake_type =
                    crate::model::types::SnowflakeType::from_result_column(&column);
                (name, snowflake_type)
            })
            .collect())
    }

    /// `SHOW COLUMNS IN VIEW <v>`: the view's own output columns.
    ///
    /// The columns are planned from the view's **stored body**, never from a
    /// `SELECT * FROM <name>` the emulator builds: a view name can need quoting
    /// (`"v w"`, a dot, a reserved word), and resolving it through statement text
    /// loses that - the expansion path does not re-quote it either.
    async fn show_view_columns(
        &self,
        session: &Session,
        database: &str,
        schema: &str,
        view: &crate::catalog::ViewDefinition,
        pattern: Option<&str>,
    ) -> Result<QueryResult, EmulatorError> {
        let mut rows = Vec::new();
        for (column_name, snowflake_type) in self.view_output_columns(session, view).await? {
            if !keeps_name(pattern, &column_name) {
                continue;
            }
            rows.push(ShowColumnRow {
                table_name: view.name.to_uppercase(),
                schema_name: schema.to_uppercase(),
                column_name,
                data_type: snowflake_type.sql_type(),
                // A view's output is nullable unless the body says otherwise, and
                // the emulator keeps no per-view nullability.
                nullable: "true".to_string(),
                default: String::new(),
                kind: "COLUMN".to_string(),
                expression: String::new(),
                comment: String::new(),
                database_name: database.to_uppercase(),
                autoincrement: String::new(),
                schema_evolution_record: None,
                write_default: None,
            });
        }
        Ok(show_columns_result(rows))
    }

    /// `DESCRIBE TABLE <view>`: the view's output columns in the DESCRIBE shape.
    ///
    /// `kind` is `COLUMN` and every column is nullable, which is what the
    /// emulator can say about a planned view body.
    async fn describe_view(
        &self,
        session: &Session,
        view: &crate::catalog::ViewDefinition,
    ) -> Result<QueryResult, EmulatorError> {
        let rows = self
            .view_output_columns(session, view)
            .await?
            .into_iter()
            .map(|(name, snowflake_type)| DescribeColumnRow {
                name,
                sql_type: snowflake_type.sql_type(),
                kind: "COLUMN".to_string(),
                nullable: "Y".to_string(),
                default: None,
                primary_key: "N".to_string(),
                unique: "N".to_string(),
                check: None,
                expression: None,
                comment: None,
                policy_name: None,
                privacy_domain: None,
                write_default: None,
            })
            .collect::<Vec<_>>();
        Ok(describe_result(rows))
    }

    async fn describe_table(
        &self,
        session: &Session,
        table_name: &ObjectName,
    ) -> Result<QueryResult, EmulatorError> {
        let (database, schema, table) = resolve_table_name(table_name, session)?;
        // A view has no declared columns: its shape is what its body produces, so
        // it is planned the way `SHOW COLUMNS IN VIEW` plans it. The sidecar is
        // checked first because the table lookup answers "does not exist" for a
        // view, and a table and a view cannot share a name.
        if let Some(definition) = self
            .catalog
            .view_definition(&database, &schema, &table)
            .await
        {
            return Box::pin(self.describe_view(session, &definition)).await;
        }
        let provider = self
            .table_provider(session, &database, &schema, &table)
            .await?;
        let declared = (provider.as_ref() as &dyn Any)
            .downcast_ref::<SnowflakeTable>()
            .map(|table| table.columns())
            .ok_or_else(|| {
                EmulatorError::Unsupported("DESCRIBE on a non-Delta table".to_string())
            })?;
        let rows = declared
            .iter()
            .map(|column| DescribeColumnRow {
                name: column.display_name(),
                sql_type: column.snowflake_type.sql_type(),
                kind: "COLUMN".to_string(),
                nullable: if column.nullable { "Y" } else { "N" }.to_string(),
                default: column.default_display(),
                primary_key: if column.primary_key { "Y" } else { "N" }.to_string(),
                unique: if column.unique { "Y" } else { "N" }.to_string(),
                check: column.check_sql.clone(),
                expression: None,
                comment: column.comment.clone(),
                policy_name: None,
                privacy_domain: None,
                write_default: None,
            })
            .collect::<Vec<_>>();
        Ok(describe_result(rows))
    }
}

/// One row of `DESCRIBE TABLE`, in Snowflake's 13-column shape.
struct DescribeColumnRow {
    name: String,
    sql_type: String,
    kind: String,
    nullable: String,
    default: Option<String>,
    primary_key: String,
    unique: String,
    check: Option<String>,
    expression: Option<String>,
    comment: Option<String>,
    policy_name: Option<String>,
    privacy_domain: Option<String>,
    write_default: Option<String>,
}

fn describe_result(rows: Vec<DescribeColumnRow>) -> QueryResult {
    let required = |values: Vec<String>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    let optional =
        |values: Vec<Option<String>>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    let arrays: Vec<ArrayRef> = vec![
        required(rows.iter().map(|row| row.name.clone()).collect()),
        required(rows.iter().map(|row| row.sql_type.clone()).collect()),
        required(rows.iter().map(|row| row.kind.clone()).collect()),
        required(rows.iter().map(|row| row.nullable.clone()).collect()),
        optional(rows.iter().map(|row| row.default.clone()).collect()),
        required(rows.iter().map(|row| row.primary_key.clone()).collect()),
        required(rows.iter().map(|row| row.unique.clone()).collect()),
        optional(rows.iter().map(|row| row.check.clone()).collect()),
        optional(rows.iter().map(|row| row.expression.clone()).collect()),
        optional(rows.iter().map(|row| row.comment.clone()).collect()),
        optional(rows.iter().map(|row| row.policy_name.clone()).collect()),
        optional(rows.iter().map(|row| row.privacy_domain.clone()).collect()),
        optional(rows.iter().map(|row| row.write_default.clone()).collect()),
    ];
    let names = [
        "name",
        "type",
        "kind",
        "null?",
        "default",
        "primary key",
        "unique key",
        "check",
        "expression",
        "comment",
        "policy name",
        "privacy domain",
        "write default",
    ];
    let fields = names
        .iter()
        .zip(arrays.iter())
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect::<Vec<_>>();
    let columns = names
        .iter()
        .zip(arrays.iter())
        .map(|(name, array)| ResultColumn::from_arrow_verbatim(name, array.data_type(), true))
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .expect("describe batch is valid");
    QueryResult::new(
        Uuid::new_v4().to_string(),
        StatementKind::Describe,
        columns,
        vec![batch],
    )
}

struct SqlOutput {
    columns: Vec<ResultColumn>,
    batches: Vec<RecordBatch>,
    tz_offsets: HashMap<usize, ArrayRef>,
}

/// Name the object a `CREATE VIEW` body could not resolve, so the error matches
/// Snowflake's "object does not exist or not authorized".
fn unresolved_view_query(sql: &str) -> EmulatorError {
    let mut names = Vec::new();
    if let Ok(statements) = Parser::parse_sql(&SnowflakeDialect {}, sql)
        && let Some(statement) = statements.first()
    {
        let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
            names.push(name.to_string());
            std::ops::ControlFlow::<()>::Continue(())
        });
    }
    match names.last() {
        Some(name) => EmulatorError::ObjectNotFound(name.clone()),
        None => EmulatorError::Sql(
            "the view's query cannot be resolved: it references an unknown object".to_string(),
        ),
    }
}

/// Reject a result whose data does not match the plan's schema.
///
/// A set operation with incompatible column types plans against the first
/// branch's schema, but can still yield Arrow arrays of the other branch's type.
/// Encoding those values would put text into a numeric column, so the mismatch is
/// reported instead (Snowflake rejects the statement at compile time).
fn validate_batch_schemas(
    batches: &[RecordBatch],
    schema: &datafusion::common::DFSchema,
) -> Result<(), EmulatorError> {
    let fields = schema.fields();
    for batch in batches {
        for (index, field) in batch.schema().fields().iter().enumerate() {
            let Some(expected) = fields.get(index) else {
                return Err(EmulatorError::Sql(format!(
                    "Result column {} is not part of the query's schema",
                    index + 1
                )));
            };
            if field.data_type() != expected.data_type() {
                return Err(EmulatorError::Sql(format!(
                    "Result column '{}' has incompatible types {} and {}; set operation branches \
                     must select compatible types",
                    expected.name(),
                    expected.data_type(),
                    field.data_type()
                )));
            }
        }
        if batch.num_columns() != fields.len() {
            return Err(EmulatorError::Sql(format!(
                "Result row has {} columns but the query declares {}",
                batch.num_columns(),
                fields.len()
            )));
        }
    }
    Ok(())
}

/// Make numeric batch columns match the declared `NUMBER(p, s)`.
///
/// `cursor.description` reports the declared type while the driver parses the
/// value string against that scale, so the two must agree. `AVG` is the case
/// that needs the widening: Snowflake declares `NUMBER(38, s + 6)` but
/// DataFusion returns scale `s + 4`, and widening is exact (padding zeros).
/// `PERCENTILE_CONT` and `MEDIAN` need the other direction: Snowflake declares a
/// fixed-point type where DataFusion returns a double (or the narrower input
/// scale), and the docs' own examples print the extra decimals.
fn align_declared_numerics(
    columns: &[ResultColumn],
    batches: &mut [RecordBatch],
) -> Result<(), EmulatorError> {
    for (index, column) in columns.iter().enumerate() {
        let target = &column.arrow_type;
        if !matches!(target, DataType::Decimal128(..)) {
            continue;
        }
        for batch in batches.iter_mut() {
            if index >= batch.num_columns() {
                break;
            }
            let array = batch.column(index);
            if array.data_type() == target
                || !matches!(
                    array.data_type(),
                    DataType::Decimal128(..) | DataType::Float32 | DataType::Float64
                )
            {
                continue;
            }
            let casted = datafusion::arrow::compute::cast(array, target)?;
            let mut arrays = batch.columns().to_vec();
            arrays[index] = casted;
            let fields = batch
                .schema()
                .fields()
                .iter()
                .enumerate()
                .map(|(position, field)| {
                    if position == index {
                        Arc::new(Field::new(
                            field.name(),
                            target.clone(),
                            field.is_nullable(),
                        ))
                    } else {
                        Arc::clone(field)
                    }
                })
                .collect::<Vec<_>>();
            let schema = Arc::new(Schema::new_with_metadata(
                fields,
                batch.schema().metadata().clone(),
            ));
            *batch = RecordBatch::try_new(schema, arrays)?;
        }
    }
    Ok(())
}

fn strip_hidden_columns(
    batches: Vec<RecordBatch>,
) -> Result<(Vec<RecordBatch>, HashMap<usize, ArrayRef>), EmulatorError> {
    if batches.is_empty() {
        return Ok((batches, HashMap::new()));
    }
    let schema = batches[0].schema();
    let hidden_indices = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| is_hidden_column(field.name()))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    if hidden_indices.is_empty() {
        return Ok((batches, HashMap::new()));
    }
    let combined = if batches.len() == 1 {
        batches[0].clone()
    } else {
        concat_batches(&schema, &batches)?
    };
    let visible_indices = (0..schema.fields().len())
        .filter(|index| !hidden_indices.contains(index))
        .collect::<Vec<_>>();
    let visible_schema = Arc::new(Schema::new(
        visible_indices
            .iter()
            .map(|index| schema.field(*index).clone())
            .collect::<Vec<_>>(),
    ));
    let visible_arrays = visible_indices
        .iter()
        .map(|index| combined.column(*index).clone())
        .collect::<Vec<_>>();
    let visible_batch = RecordBatch::try_new(visible_schema, visible_arrays)?;
    let mut offsets = HashMap::new();
    for hidden_index in hidden_indices {
        let name = schema.field(hidden_index).name();
        let Some(suffix) = name.strip_prefix(HIDDEN_OFFSET_PREFIX) else {
            // Other hidden columns (for example the `TOP ... WITH TIES` ranking
            // keys) are dropped without further interpretation.
            continue;
        };
        if let Some(position) = suffix
            .strip_prefix('#')
            .and_then(|position| position.parse::<usize>().ok())
        {
            if position < visible_indices.len() {
                offsets.insert(position, combined.column(hidden_index).clone());
            }
            continue;
        }
        if let Some(visible_index) = visible_indices
            .iter()
            .position(|index| schema.field(*index).name().eq_ignore_ascii_case(suffix))
        {
            offsets.insert(visible_index, combined.column(hidden_index).clone());
        }
    }
    Ok((vec![visible_batch], offsets))
}

/// Re-attach the hidden `TIMESTAMP_TZ` offset columns that
/// [`strip_hidden_columns`] removed, in *storage* order.
///
/// Each offset goes directly after the column it belongs to, because
/// [`DeclaredColumn::storage_fields`] lays a table out that way and
/// [`cast_batches_to_schema`] maps the batch onto that schema **positionally**.
/// Appending the offsets at the end instead put the offset of the first
/// `TIMESTAMP_TZ` column into the next column's slot, so
/// `CREATE TABLE g AS SELECT ts, v FROM src` stored the offset minutes as `v`.
fn attach_tz_offsets(
    batches: Vec<RecordBatch>,
    columns: &[ResultColumn],
    offsets: &HashMap<usize, ArrayRef>,
) -> Result<Vec<RecordBatch>, EmulatorError> {
    if offsets.is_empty() {
        return Ok(batches);
    }
    let mut output = Vec::with_capacity(batches.len());
    for batch in batches {
        // `batch` is the visible projection, positionally matching `columns`.
        // Anything else (a batch that still carries hidden columns) keeps the
        // old append-at-the-end behaviour rather than being silently reordered.
        let positional = batch.num_columns() == columns.len();
        let mut fields = batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        let mut arrays = batch.columns().to_vec();
        let mut ordered = offsets.iter().collect::<Vec<_>>();
        ordered.sort_by_key(|(index, _)| **index);
        let mut shift = 0usize;
        for (index, offset) in ordered {
            let Some(column) = columns.get(*index) else {
                continue;
            };
            let name = format!("{HIDDEN_OFFSET_PREFIX}{}", column.name.to_lowercase());
            if batch.column_by_name(&name).is_some() {
                continue;
            }
            let field = Field::new(name, offset.data_type().clone(), true);
            if positional {
                // Directly after its column; `shift` accounts for the offsets
                // already inserted to the left.
                let at = index + 1 + shift;
                fields.insert(at, field);
                arrays.insert(at, offset.clone());
                shift += 1;
            } else {
                fields.push(field);
                arrays.push(offset.clone());
            }
        }
        output.push(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?);
    }
    Ok(output)
}

/// Which kind of date/time format parameter a name is, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DateTimeFormatKind {
    Input,
    Output,
}

pub(crate) fn date_time_format_parameter(name: &str) -> Option<DateTimeFormatKind> {
    Some(match name {
        "DATE_OUTPUT_FORMAT"
        | "TIME_OUTPUT_FORMAT"
        | "TIMESTAMP_OUTPUT_FORMAT"
        | "TIMESTAMP_LTZ_OUTPUT_FORMAT"
        | "TIMESTAMP_NTZ_OUTPUT_FORMAT"
        | "TIMESTAMP_TZ_OUTPUT_FORMAT" => DateTimeFormatKind::Output,
        "DATE_INPUT_FORMAT" | "TIME_INPUT_FORMAT" | "TIMESTAMP_INPUT_FORMAT" => {
            DateTimeFormatKind::Input
        }
        _ => return None,
    })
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
    tz_rewrite::TzContext::empty(timezone)
}

/// Alias and base table behind a row source, looking through the derived tables
/// that `FLATTEN` rewriting introduces.
fn row_source_identity(relation: &TableFactor) -> Option<(String, ObjectName)> {
    match relation {
        TableFactor::Table { name, alias, .. } => Some((
            alias
                .as_ref()
                .map(|alias| alias.name.value.clone())
                .unwrap_or_else(|| ast_helpers::last_ident_key(name)),
            name.clone(),
        )),
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            let alias = alias.as_ref()?.name.value.clone();
            let SetExpr::Select(select) = subquery.body.as_ref() else {
                return None;
            };
            for element in &select.from {
                if flatten_rewrite::is_row_source_factor(&element.relation) {
                    continue;
                }
                return Some((alias, row_source_identity(&element.relation)?.1));
            }
            None
        }
        _ => None,
    }
}

/// Does this VALUES expression call a function that yields a semi-structured
/// value?
///
/// `unsupported_anywhere` is set for the functions live rejects even into a
/// `VARCHAR` (`PARSE_JSON`, `TO_VARIANT`); the other constructors are rejected
/// only by a semi-structured target column.
fn has_values_forbidden_call(expr: &SqlExpr, unsupported_anywhere: bool) -> bool {
    use datafusion::sql::sqlparser::ast::visit_expressions;
    let mut found = false;
    let _ = visit_expressions(expr, |expr| {
        let SqlExpr::Function(function) = expr else {
            return std::ops::ControlFlow::Continue(());
        };
        let Some(name) = function
            .name
            .0
            .last()
            .and_then(|part| part.as_ident())
            .map(|ident| ident.value.to_ascii_lowercase())
        else {
            return std::ops::ControlFlow::Continue(());
        };
        // The insert rewrites add their own `sf_json_*` calls; only the user's
        // spelling is checked.
        if name.starts_with("sf_") {
            return std::ops::ControlFlow::Continue(());
        }
        if matches!(
            name.as_str(),
            "parse_json" | "try_parse_json" | "to_variant" | "as_variant"
        ) || (unsupported_anywhere
            && json_udf::function_type(&name)
                .or_else(|| array_udf::function_type(&name))
                .is_some_and(|snowflake_type| {
                    matches!(
                        snowflake_type,
                        SnowflakeType::Variant | SnowflakeType::Object | SnowflakeType::Array
                    )
                }))
        {
            found = true;
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(())
    });
    found
}

/// The stored integer form of a constant expression and its scale, which is what
/// `SYSTEM$TYPEOF`'s `SB` class follows: `10000` is `(10000, 0)`, `1.25` at
/// scale 2 is `(125, 2)`, and `1.35::NUMBER(13,12)` is `(1350000000000, 12)`.
///
/// A `CAST` of a literal is folded by the planner but is still a `Cast` node
/// here, so the rescale is applied explicitly.
/// Strip the aliases around an expression, which a rewritten aggregate carries
/// (`COUNT(*)` arrives as `Alias(count(Int64(1)), "COUNT(*)")`).
fn strip_aliases(expr: &LogicalExpr) -> &LogicalExpr {
    let mut current = expr;
    while let LogicalExpr::Alias(alias) = current {
        current = &alias.expr;
    }
    current
}

fn constant_scaled_value(expr: &LogicalExpr) -> Option<(i128, i32)> {
    match expr {
        LogicalExpr::Literal(value, _) => match value {
            ScalarValue::Decimal128(Some(scaled), _, scale) => Some((*scaled, i32::from(*scale))),
            other => literal_scaled_value(other).map(|scaled| (scaled, 0)),
        },
        LogicalExpr::Cast(cast) => {
            let (scaled, scale) = constant_scaled_value(&cast.expr)?;
            let DataType::Decimal128(_, target) = cast.field.data_type() else {
                return None;
            };
            rescale_decimal(scaled, scale, i32::from(*target))
                .map(|scaled| (scaled, i32::from(*target)))
        }
        _ => None,
    }
}

/// Move a scaled integer from one scale to another, rounding half away from zero
/// when the scale shrinks (Snowflake's decimal rounding).
fn rescale_decimal(scaled: i128, from: i32, to: i32) -> Option<i128> {
    if to >= from {
        let factor = 10i128.checked_pow(u32::try_from(to - from).ok()?)?;
        return scaled.checked_mul(factor);
    }
    let divisor = 10i128.checked_pow(u32::try_from(from - to).ok()?)?;
    let half = divisor / 2;
    let rounded = if scaled >= 0 {
        scaled.checked_add(half)?
    } else {
        scaled.checked_sub(half)?
    };
    Some(rounded / divisor)
}

/// The literal's stored integer form, which is what `SYSTEM$TYPEOF`'s `SB`
/// class follows: `10000` is 10000 and `1.25` at scale 2 is 125.
fn literal_scaled_value(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Int8(Some(item)) => Some(i128::from(*item)),
        ScalarValue::Int16(Some(item)) => Some(i128::from(*item)),
        ScalarValue::Int32(Some(item)) => Some(i128::from(*item)),
        ScalarValue::Int64(Some(item)) => Some(i128::from(*item)),
        ScalarValue::UInt8(Some(item)) => Some(i128::from(*item)),
        ScalarValue::UInt16(Some(item)) => Some(i128::from(*item)),
        ScalarValue::UInt32(Some(item)) => Some(i128::from(*item)),
        ScalarValue::UInt64(Some(item)) => Some(i128::from(*item)),
        ScalarValue::Decimal128(Some(item), _, _) => Some(*item),
        _ => None,
    }
}

/// The Snowflake type of a literal, which is the literal's own shape rather than
/// the planner's default.
fn literal_value_type(value: &ScalarValue) -> Option<SnowflakeType> {
    let digits = |value: i128| -> u8 {
        value
            .unsigned_abs()
            .checked_ilog10()
            .map_or(1, |exponent| {
                u8::try_from(exponent + 1).unwrap_or(MAX_PRECISION)
            })
            .min(MAX_PRECISION)
    };
    let number = |precision: u8, scale: u8| SnowflakeType::Number { precision, scale };
    match value {
        ScalarValue::Int8(_)
        | ScalarValue::Int16(_)
        | ScalarValue::Int32(_)
        | ScalarValue::Int64(_)
        | ScalarValue::UInt8(_)
        | ScalarValue::UInt16(_)
        | ScalarValue::UInt32(_)
        | ScalarValue::UInt64(_) => {
            let value = match value {
                ScalarValue::Int8(Some(item)) => Some(i128::from(*item)),
                ScalarValue::Int16(Some(item)) => Some(i128::from(*item)),
                ScalarValue::Int32(Some(item)) => Some(i128::from(*item)),
                ScalarValue::Int64(Some(item)) => Some(i128::from(*item)),
                ScalarValue::UInt8(Some(item)) => Some(i128::from(*item)),
                ScalarValue::UInt16(Some(item)) => Some(i128::from(*item)),
                ScalarValue::UInt32(Some(item)) => Some(i128::from(*item)),
                ScalarValue::UInt64(Some(item)) => Some(i128::from(*item)),
                _ => None,
            };
            Some(match value {
                Some(value) => number(digits(value), 0),
                None => number(MAX_PRECISION, 0),
            })
        }
        ScalarValue::Decimal128(_, precision, scale) => {
            let precision = (*precision).max(1);
            let scale = u8::try_from((*scale).max(0)).unwrap_or(0);
            // A value below one keeps a leading zero digit (`0.5` is
            // `NUMBER(2,1)`), which Arrow does not count when the value has no
            // integer digit left over.
            if precision == scale {
                Some(number(
                    precision.saturating_add(1).min(MAX_PRECISION),
                    scale,
                ))
            } else {
                Some(number(precision, scale))
            }
        }
        ScalarValue::Float32(_) | ScalarValue::Float64(_) => Some(SnowflakeType::Float),
        ScalarValue::Utf8(Some(text))
        | ScalarValue::LargeUtf8(Some(text))
        | ScalarValue::Utf8View(Some(text)) => Some(SnowflakeType::Text {
            length: Some(
                u64::try_from(text.chars().count().max(1)).unwrap_or(MAX_PRECISION.into()),
            ),
        }),
        ScalarValue::Utf8(None) | ScalarValue::LargeUtf8(None) | ScalarValue::Utf8View(None) => {
            Some(SnowflakeType::Text { length: Some(1) })
        }
        ScalarValue::Boolean(_) => Some(SnowflakeType::Boolean),
        ScalarValue::Date32(_) | ScalarValue::Date64(_) => Some(SnowflakeType::Date),
        _ => None,
    }
}

/// How a text function's declared `VARCHAR(n)` relates to its arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextLengthRule {
    /// The argument at this index, unchanged.
    Same(usize),
    /// Three times the argument at this index, Snowflake's headroom for a
    /// character that expands to several bytes.
    Triple(usize),
    /// The sum of every argument's length (`||`, `CONCAT`).
    Sum,
}

fn text_length_rule(name: &str) -> Option<TextLengthRule> {
    Some(match name {
        "sf_str_substr" | "sf_str_left" | "sf_str_right" | "sf_str_split_part" | "trim"
        | "ltrim" | "rtrim" | "btrim" | "lower" | "substr" | "substring" => TextLengthRule::Same(0),
        "upper" | "sf_str_initcap" | "initcap" => TextLengthRule::Triple(0),
        "sf_str_concat" | "concat" => TextLengthRule::Sum,
        _ => return None,
    })
}

/// The declared type of one aggregate call, which every aggregate family owns
/// for itself and which the numeric ones derive from the argument.
fn aggregate_function_type(
    function: &datafusion::logical_expr::expr::AggregateFunction,
    schema: &DFSchema,
) -> Option<SnowflakeType> {
    let name = function.func.name();
    // The array aggregates return ARRAY whatever their argument is.
    if let Some(snowflake_type) = array_udf::aggregate_type(name) {
        return Some(snowflake_type);
    }
    if let Some(snowflake_type) = agg_udf::aggregate_type(name, function.params.args.len()) {
        return Some(snowflake_type);
    }
    if let Some(snowflake_type) = agg_sketch::aggregate_type(name) {
        return Some(snowflake_type);
    }
    // `OBJECT_AGG` is the semi-structured aggregate.
    if let Some(snowflake_type) = json_udf::function_type(name) {
        return Some(snowflake_type);
    }
    // The aggregates whose declared type is fixed or derived from the *argument
    // type* rather than from a family rule above.
    if let Some(argument_type) = function
        .params
        .args
        .first()
        .and_then(|argument| argument.get_type(schema).ok())
    {
        match name.to_ascii_lowercase().as_str() {
            "sf_agg_bit_and" | "sf_agg_bit_or" | "sf_agg_bit_xor" => {
                return Some(SnowflakeType::Number {
                    precision: agg_udf::integer_digits(&argument_type),
                    scale: 0,
                });
            }
            "sf_agg_skew" => return Some(SnowflakeType::Float),
            "sf_agg_kurtosis" => {
                return Some(
                    if matches!(argument_type, DataType::Float32 | DataType::Float64) {
                        SnowflakeType::Float
                    } else {
                        SnowflakeType::Number {
                            precision: crate::model::types::MAX_PRECISION,
                            scale: 12,
                        }
                    },
                );
            }
            "sf_codec_hash_agg" => {
                return Some(SnowflakeType::Number {
                    precision: 19,
                    scale: 0,
                });
            }
            _ => {}
        }
    }
    // `COUNT` and `COUNT_IF` are counters, not derived from their argument
    // (live: `COUNT(*)` and `COUNT(x)` are `NUMBER(18,0)`, `COUNT_IF` is
    // `NUMBER(13,0)`).
    if name.eq_ignore_ascii_case("count") {
        return Some(SnowflakeType::Number {
            precision: 18,
            scale: 0,
        });
    }
    if name.eq_ignore_ascii_case("sf_agg_count_if") {
        return Some(SnowflakeType::Number {
            precision: 13,
            scale: 0,
        });
    }
    numeric_aggregate_type(name, function.params.args.first()?, schema)
}

fn is_text_arrow_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// The declared Snowflake type of `SUM`/`AVG`/`MEDIAN`/`PERCENTILE_CONT`, which
/// the argument decides.
///
/// `SUM` keeps the argument's scale where DataFusion widens the precision and
/// `AVG` adds six digits (docs example tables: `AVG(INT)` prints six decimals,
/// `AVG(DECIMAL(10,5))` prints eleven). `MEDIAN` and `PERCENTILE_CONT` declare
/// `s + 3` for a fixed-point argument (`functions/median` prints `20.00000` for
/// `DECIMAL(10,2)`); DataFusion keeps the input scale for the median and returns
/// a double for the percentile. Both the aggregate and the window form of these
/// functions report this type, so the two call sites share the rule.
fn numeric_aggregate_type(
    name: &str,
    argument: &LogicalExpr,
    schema: &DFSchema,
) -> Option<SnowflakeType> {
    let is_sum = name.eq_ignore_ascii_case("sum");
    let is_avg = name.eq_ignore_ascii_case("avg");
    let is_statistic =
        name.eq_ignore_ascii_case("median") || name.eq_ignore_ascii_case("percentile_cont");
    if !is_sum && !is_avg && !is_statistic {
        return None;
    }
    let data_type = match argument {
        LogicalExpr::Column(column) => schema
            .qualified_field_from_column(column)
            .ok()?
            .1
            .data_type()
            .clone(),
        // `AVG(a + b)` and friends: ask the planner for the argument's type
        // instead of giving up.
        other => other.get_type(schema).ok()?,
    };
    if matches!(data_type, DataType::Float32 | DataType::Float64) {
        return Some(SnowflakeType::Float);
    }
    // Live Snowflake derives all three from the argument's own precision and
    // scale (measured with `SYSTEM$TYPEOF`): `NUMBER(10,2)` gives `SUM` →
    // `NUMBER(22,2)`, `AVG` → `NUMBER(28,8)`, `MEDIAN`/`PERCENTILE_CONT` →
    // `NUMBER(13,5)` — that is `p + 12`, `p + 18` and `p + 3`, with the scale
    // `s`, `s + 6` and `s + 3`, all capped at 38.
    let (precision, scale) = match data_type {
        DataType::Decimal128(precision, scale) => {
            (precision, u8::try_from(scale.max(0)).unwrap_or(0))
        }
        _ => (crate::model::types::MAX_PRECISION, 0),
    };
    let (precision, scale) = if is_avg {
        (precision.saturating_add(18), scale.saturating_add(6))
    } else if is_statistic {
        (
            precision.saturating_add(3),
            agg_udf::statistics_scale(i8::try_from(scale).unwrap_or(i8::MAX)),
        )
    } else {
        (precision.saturating_add(12), scale)
    };
    Some(SnowflakeType::Number {
        precision: precision.min(crate::model::types::MAX_PRECISION),
        scale: scale
            .min(crate::model::types::MAX_SCALE)
            .min(precision.min(crate::model::types::MAX_PRECISION)),
    })
}

/// Snowflake allows a single-quoted variant key directly after `:`
/// (`v:'a'`), but the bundled sqlparser build only accepts an identifier or a
/// double-quoted key there. Normalize the form to `v:['a']` before parsing.
/// The SQL-text normalisations the date/time layer needs before parsing.
///
/// `sqlparser` has no `DATE_PART(<part> FROM <expr>)` form (only `EXTRACT`),
/// although Snowflake documents both, so that call is rewritten into the
/// parenthesised shape here.
fn normalize_date_time_sql(sql: &str) -> String {
    let normalized = normalize_timestamp_tz_literals(sql);
    let normalized = normalize_json_path_quotes(&normalized);
    normalize_date_part_from(&normalized)
}

/// `DATE_PART(<part> FROM <expr>)` → `DATE_PART(<part>, <expr>)`.
///
/// The scan understands the lexical contexts a `FROM` can hide in — line and
/// block comments, single-quoted strings, double-quoted identifiers, and dollar
/// quoting (`$$…$$`, `$tag$…$tag$`) — so it neither rewrites text inside a
/// literal nor loses the rewrite after a comment that contains an apostrophe.
fn normalize_date_part_from(sql: &str) -> String {
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        // Comments and quoted runs are copied verbatim.
        if character == '-' && characters.get(index + 1) == Some(&'-') {
            while index < characters.len() && characters[index] != '\n' {
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        if character == '/' && characters.get(index + 1) == Some(&'*') {
            output.push_str("/*");
            index += 2;
            while index < characters.len() {
                if characters[index] == '*' && characters.get(index + 1) == Some(&'/') {
                    output.push_str("*/");
                    index += 2;
                    break;
                }
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        if character == '\'' || character == '"' {
            index = copy_quoted(&characters, index, character, &mut output);
            continue;
        }
        if character == '$'
            && let Some(tag_length) = dollar_tag_length(&characters, index)
        {
            index = copy_dollar_quoted(&characters, index, tag_length, &mut output);
            continue;
        }
        if matches_word(&characters, index, "DATE_PART")
            && !is_word_char(characters.get(index.wrapping_sub(1)))
        {
            output.extend(characters[index..index + 9].iter());
            index += 9;
            index = rewrite_part_from(&characters, index, &mut output);
            continue;
        }
        output.push(character);
        index += 1;
    }
    output
}

fn is_word_char(character: Option<&char>) -> bool {
    character.is_some_and(|character| character.is_alphanumeric() || *character == '_')
}

/// Case-insensitive word match at `index` without allocating.
fn matches_word(characters: &[char], index: usize, word: &str) -> bool {
    let mut expected = word.chars();
    let mut position = index;
    loop {
        match expected.next() {
            Some(character) => match characters.get(position) {
                Some(actual) if actual.eq_ignore_ascii_case(&character) => position += 1,
                _ => return false,
            },
            None => return true,
        }
    }
}

/// Copy a `'…'` string or `"…"` identifier, doubled quotes included.
fn copy_quoted(characters: &[char], start: usize, quote: char, output: &mut String) -> usize {
    let mut index = start;
    output.push(quote);
    index += 1;
    while index < characters.len() {
        output.push(characters[index]);
        if characters[index] == quote {
            if characters.get(index + 1) == Some(&quote) {
                output.push(quote);
                index += 2;
                continue;
            }
            index += 1;
            break;
        }
        index += 1;
    }
    index
}

/// Length of a dollar-quote tag starting at `start` (`$$`, `$tag$`), if any.
fn dollar_tag_length(characters: &[char], start: usize) -> Option<usize> {
    let mut position = start + 1;
    while let Some(character) = characters.get(position) {
        if *character == '$' {
            return Some(position + 1 - start);
        }
        if !character.is_alphanumeric() && *character != '_' {
            return None;
        }
        position += 1;
    }
    None
}

fn copy_dollar_quoted(
    characters: &[char],
    start: usize,
    tag_length: usize,
    output: &mut String,
) -> usize {
    let tag: Vec<char> = characters[start..start + tag_length].to_vec();
    output.extend(tag.iter());
    let mut index = start + tag_length;
    while index < characters.len() {
        if characters[index..].starts_with(&tag) {
            output.extend(tag.iter());
            return index + tag_length;
        }
        output.push(characters[index]);
        index += 1;
    }
    index
}

/// Rewrite the first top-level `FROM` inside a `DATE_PART(…)` argument list.
fn rewrite_part_from(characters: &[char], mut index: usize, output: &mut String) -> usize {
    let mut depth = 0usize;
    while index < characters.len() {
        let current = characters[index];
        if current == '(' {
            depth += 1;
        } else if current == ')' {
            if depth == 0 {
                return index;
            }
            depth -= 1;
        } else if depth == 1
            && matches_word(characters, index, "FROM")
            && !is_word_char(characters.get(index.wrapping_sub(1)))
            && !is_word_char(characters.get(index + 4))
        {
            output.push(',');
            return index + 4;
        }
        output.push(current);
        index += 1;
    }
    index
}

fn normalize_json_path_quotes(sql: &str) -> String {
    let characters = sql.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(sql.len() + 8);
    let mut index = 0;
    let mut single_quote = false;
    let mut double_quote = false;
    let mut line_comment = false;
    let mut block_comment = false;
    while index < characters.len() {
        let character = characters[index];
        let next = characters.get(index + 1).copied();
        if line_comment {
            output.push(character);
            if character == '\n' {
                line_comment = false;
            }
            index += 1;
            continue;
        }
        if block_comment {
            output.push(character);
            if character == '*' && next == Some('/') {
                output.push('/');
                index += 2;
                block_comment = false;
            } else {
                index += 1;
            }
            continue;
        }
        if single_quote {
            output.push(character);
            if character == '\'' {
                if next == Some('\'') {
                    output.push('\'');
                    index += 2;
                    continue;
                }
                single_quote = false;
            }
            index += 1;
            continue;
        }
        if double_quote {
            output.push(character);
            if character == '"' {
                if next == Some('"') {
                    output.push('"');
                    index += 2;
                    continue;
                }
                double_quote = false;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' => {
                single_quote = true;
                output.push(character);
                index += 1;
            }
            '"' => {
                double_quote = true;
                output.push(character);
                index += 1;
            }
            '-' if next == Some('-') => {
                line_comment = true;
                output.push(character);
                output.push('-');
                index += 2;
            }
            '/' if next == Some('*') => {
                block_comment = true;
                output.push(character);
                output.push('*');
                index += 2;
            }
            ':' if next != Some(':') => {
                let mut cursor = index + 1;
                while characters
                    .get(cursor)
                    .map(|character| character.is_whitespace())
                    .unwrap_or(false)
                {
                    cursor += 1;
                }
                if characters.get(cursor) == Some(&'\'') {
                    output.push(':');
                    output.push('[');
                    output.push('\'');
                    cursor += 1;
                    while cursor < characters.len() {
                        let character = characters[cursor];
                        output.push(character);
                        if character == '\'' {
                            if characters.get(cursor + 1) == Some(&'\'') {
                                output.push('\'');
                                cursor += 2;
                                continue;
                            }
                            cursor += 1;
                            break;
                        }
                        cursor += 1;
                    }
                    output.push(']');
                    index = cursor;
                    continue;
                }
                output.push(character);
                index += 1;
            }
            _ => {
                output.push(character);
                index += 1;
            }
        }
    }
    output
}

/// Snowflake accepts `TIMESTAMP_TZ '...'` typed literals, but the bundled
/// sqlparser build only recognizes built-in typed literals. Normalize the form
/// to a cast before parsing.
fn normalize_timestamp_tz_literals(sql: &str) -> String {
    let characters = sql.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
    let mut single_quote = false;
    let mut double_quote = false;
    let mut line_comment = false;
    let mut block_comment = false;
    while index < characters.len() {
        let character = characters[index];
        let next = characters.get(index + 1).copied();
        if line_comment {
            output.push(character);
            if character == '\n' {
                line_comment = false;
            }
            index += 1;
            continue;
        }
        if block_comment {
            output.push(character);
            if character == '*' && next == Some('/') {
                output.push('/');
                index += 2;
                block_comment = false;
            } else {
                index += 1;
            }
            continue;
        }
        if single_quote {
            output.push(character);
            if character == '\'' {
                if next == Some('\'') {
                    output.push('\'');
                    index += 2;
                    continue;
                }
                single_quote = false;
            }
            index += 1;
            continue;
        }
        if double_quote {
            output.push(character);
            if character == '"' {
                if next == Some('"') {
                    output.push('"');
                    index += 2;
                    continue;
                }
                double_quote = false;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' => {
                single_quote = true;
                output.push(character);
                index += 1;
            }
            '"' => {
                double_quote = true;
                output.push(character);
                index += 1;
            }
            '-' if next == Some('-') => {
                line_comment = true;
                output.push(character);
                output.push('-');
                index += 2;
            }
            '/' if next == Some('*') => {
                block_comment = true;
                output.push(character);
                output.push('*');
                index += 2;
            }
            _ => {
                let identifier = "TIMESTAMP_TZ";
                if matches_word_at(&characters, index, identifier)
                    && (index == 0 || !is_identifier_part(characters[index - 1]))
                {
                    let mut cursor = index + identifier.len();
                    if characters.get(cursor) == Some(&'(') {
                        while cursor < characters.len() && characters[cursor] != ')' {
                            cursor += 1;
                        }
                        if cursor < characters.len() {
                            cursor += 1;
                        }
                    }
                    let mut literal_start = cursor;
                    while characters
                        .get(literal_start)
                        .map(|character| character.is_whitespace())
                        .unwrap_or(false)
                    {
                        literal_start += 1;
                    }
                    if characters.get(literal_start) == Some(&'\'') {
                        let mut end = literal_start + 1;
                        while end < characters.len() {
                            if characters[end] == '\'' {
                                if characters.get(end + 1) == Some(&'\'') {
                                    end += 2;
                                    continue;
                                }
                                break;
                            }
                            end += 1;
                        }
                        if end < characters.len() {
                            let literal = characters[literal_start + 1..end]
                                .iter()
                                .collect::<String>();
                            output.push_str("CAST('");
                            output.push_str(&literal);
                            output.push_str("' AS TIMESTAMP_TZ)");
                            index = end + 1;
                            continue;
                        }
                    }
                }
                output.push(character);
                index += 1;
            }
        }
    }
    output
}

fn matches_word_at(characters: &[char], index: usize, word: &str) -> bool {
    let word = word.chars().collect::<Vec<_>>();
    if index + word.len() > characters.len() {
        return false;
    }
    characters[index..index + word.len()]
        .iter()
        .zip(word.iter())
        .all(|(left, right)| left.eq_ignore_ascii_case(right))
}

fn is_identifier_part(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

fn with_sql_output(
    mut result: QueryResult,
    tz_offsets: HashMap<usize, ArrayRef>,
    bind_count: usize,
) -> QueryResult {
    result.tz_offsets = tz_offsets;
    result.number_of_binds = bind_count;
    result
}

fn with_binds(mut result: QueryResult, bind_count: usize) -> QueryResult {
    result.number_of_binds = bind_count;
    result
}

/// `create-table`: "DEFAULT and AUTOINCREMENT are mutually exclusive; only one
/// can be specified for a column".
///
/// The rule has to hold after every statement that can set either property, so
/// the check is shared by the column definition (`CREATE TABLE`, `CREATE OR ALTER
/// TABLE`, `ADD COLUMN`) and `ALTER TABLE … ALTER COLUMN … SET DEFAULT`; without
/// it an identity column silently stops generating values.
fn check_default_and_identity(column: &DeclaredColumn) -> Result<(), EmulatorError> {
    if column.identity.is_some() && column.default_sql.is_some() {
        return Err(EmulatorError::Sql(format!(
            "DEFAULT and AUTOINCREMENT are mutually exclusive for column '{}'",
            column.display_name()
        )));
    }
    Ok(())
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
        return Err(EmulatorError::Unsupported(format!(
            "AUTOINCREMENT/IDENTITY requires a NUMBER column, '{}' is {}",
            declared.display_name(),
            declared.snowflake_type.sql_type()
        )));
    }
    Ok(declared)
}

fn is_inferred_type(data_type: &datafusion::sql::sqlparser::ast::DataType) -> bool {
    use datafusion::sql::sqlparser::ast::DataType;
    matches!(
        data_type,
        DataType::Custom(name, modifiers)
            if modifiers.is_empty()
                && name.to_string().eq_ignore_ascii_case(ddl_rewrite::INFERRED_TYPE)
    )
}

fn apply_column_option(
    column: &mut DeclaredColumn,
    option: &ColumnOption,
) -> Result<(), EmulatorError> {
    match option {
        ColumnOption::Null => column.nullable = true,
        ColumnOption::NotNull => column.nullable = false,
        ColumnOption::Default(expr) => column.default_sql = Some(expr.to_string()),
        ColumnOption::Comment(comment) => column.comment = Some(comment.clone()),
        ColumnOption::Collation(name) => column.collation = Some(name.to_string()),
        ColumnOption::PrimaryKey(_) => {
            column.primary_key = true;
            column.nullable = false;
        }
        ColumnOption::Unique(_) => column.unique = true,
        ColumnOption::Check(constraint) => column.check_sql = Some(constraint.expr.to_string()),
        ColumnOption::ForeignKey(constraint) => {
            let mut references = constraint.foreign_table.to_string();
            if !constraint.referred_columns.is_empty() {
                references.push('(');
                references.push_str(
                    &constraint
                        .referred_columns
                        .iter()
                        .map(|column| column.to_string())
                        .collect::<Vec<_>>()
                        .join(", "),
                );
                references.push(')');
            }
            column.references = Some(references);
        }
        ColumnOption::Identity(kind) => {
            // An identity column is not implicitly `NOT NULL`: `show-columns`’
            // documented output shows `N3_BIGINT BIGINT AUTOINCREMENT` with
            // `null?` `true` and `"nullable":true`, and `create-table` never
            // says otherwise. `NOT NULL` has to be spelled out.
            column.identity = Some(identity_from_kind(kind)?);
        }
        ColumnOption::DialectSpecific(tokens) => {
            // Snowflake parses `COLLATE '<spec>'` into dialect-specific tokens.
            let text = tokens
                .iter()
                .map(|token| token.to_string())
                .collect::<Vec<_>>()
                .join(" ");
            if text.to_uppercase().starts_with("COLLATE") {
                let value = text
                    .split_whitespace()
                    .skip(1)
                    .collect::<Vec<_>>()
                    .join(" ");
                column.collation = Some(value.trim_matches('\'').to_string());
            }
        }
        ColumnOption::Policy(policy) => {
            return Err(EmulatorError::Unsupported(format!(
                "column policies (masking/projection) are not implemented: {policy}"
            )));
        }
        ColumnOption::Tags(tags) => {
            return Err(EmulatorError::Unsupported(format!(
                "column tags are not implemented: {tags}"
            )));
        }
        ColumnOption::Generated { .. } | ColumnOption::Materialized(_) | ColumnOption::Alias(_) => {
            return Err(EmulatorError::Unsupported(
                "generated/virtual columns are not implemented".to_string(),
            ));
        }
        ColumnOption::Invisible
        | ColumnOption::Ephemeral(_)
        | ColumnOption::OnUpdate(_)
        | ColumnOption::CharacterSet(_)
        | ColumnOption::Options(_)
        | ColumnOption::OnConflict(_)
        | ColumnOption::Srid(_) => {}
    }
    Ok(())
}

fn identity_from_kind(kind: &IdentityPropertyKind) -> Result<ColumnIdentity, EmulatorError> {
    let property = match kind {
        IdentityPropertyKind::Autoincrement(property)
        | IdentityPropertyKind::Identity(property) => property,
    };
    let mut identity = ColumnIdentity::default();
    if let Some(parameters) = &property.parameters {
        let parameters = match parameters {
            IdentityPropertyFormatKind::FunctionCall(parameters)
            | IdentityPropertyFormatKind::StartAndIncrement(parameters) => parameters,
        };
        // `create-sequence` defines both values as "any value that can be
        // represented by a 64-bit two's complement integer", so anything else is
        // refused rather than silently replaced by the default.
        identity.start = integer_literal(&parameters.seed).ok_or_else(|| {
            EmulatorError::Sql(format!(
                "AUTOINCREMENT/IDENTITY START must be a 64-bit integer, got '{}'",
                parameters.seed
            ))
        })?;
        identity.step = integer_literal(&parameters.increment).ok_or_else(|| {
            EmulatorError::Sql(format!(
                "AUTOINCREMENT/IDENTITY INCREMENT must be a 64-bit integer, got '{}'",
                parameters.increment
            ))
        })?;
        // `create-sequence`: "any **non-zero** value"; a zero step would hand the
        // same value to every row.
        if identity.step == 0 {
            return Err(EmulatorError::Sql(
                "AUTOINCREMENT/IDENTITY INCREMENT must be non-zero".to_string(),
            ));
        }
    }
    // Snowflake's default is NOORDER; only an explicit `ORDER` turns it on.
    identity.order = matches!(property.order, Some(IdentityPropertyOrder::Order));
    Ok(identity)
}

/// What [`Engine::prepare_insert`] changed, so the caller knows whether the
/// rewritten statement has to replace the original and whether the bindings were
/// inlined into it.
struct PreparedInsert {
    rewritten: bool,
    bindings_inlined: bool,
}

/// Attach the tables an undo could not restore to a statement's error.
fn with_undo_failure(error: EmulatorError, failures: Vec<String>) -> EmulatorError {
    if failures.is_empty() {
        return error;
    }
    EmulatorError::Sql(format!(
        "{error} (the statement could not be fully undone: {})",
        failures.join("; ")
    ))
}

/// The tables a statement writes to.
/// Await one statement-scoped lock, bounded by `LOCK_TIMEOUT`.
///
/// A timeout the clock cannot represent means no deadline rather than a panic in
/// the instant arithmetic (the parameter is documented as "0 to any integer, no
/// limit").
async fn bounded_lock<Guard>(
    timeout: std::time::Duration,
    key: &str,
    attempt: impl std::future::Future<Output = Guard>,
) -> Result<Guard, EmulatorError> {
    match tokio::time::Instant::now().checked_add(timeout) {
        Some(deadline) => tokio::time::timeout_at(deadline, attempt)
            .await
            .map_err(|_| {
                EmulatorError::Sql(format!(
                    "Lock timeout on {key} after {} seconds",
                    timeout.as_secs()
                ))
            }),
        None => Ok(attempt.await),
    }
}

/// Whether a statement is DML, and therefore opens a transaction when
/// `AUTOCOMMIT` is off.
///
/// The documented DML list is `INSERT`, `UPDATE`, `DELETE`, `MERGE`, and
/// `TRUNCATE`; `COPY INTO` writes rows the same way and a live account opens a
/// transaction for it too (measured).
fn opens_transaction(statements: &[Statement]) -> bool {
    statements.iter().any(|statement| {
        matches!(
            statement,
            Statement::Insert(_)
                | Statement::Update(_)
                | Statement::Delete(_)
                | Statement::Merge { .. }
                | Statement::Truncate(_)
                | Statement::CopyIntoSnowflake {
                    kind: datafusion::sql::sqlparser::ast::CopyIntoSnowflakeKind::Table,
                    ..
                }
        )
    })
}

/// Tables a statement writes to, as the transaction staging needs them.
///
/// `statement_targets` covers what a rewrite can commit more than once; a
/// transaction has to stage the target of every DML statement, including the
/// single-commit ones.
fn statement_write_targets(statement: &Statement) -> Vec<ObjectName> {
    use datafusion::sql::sqlparser::ast::CopyIntoSnowflakeKind;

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

fn sequence_literal(value: i64) -> SqlExpr {
    SqlExpr::Value(datafusion::sql::sqlparser::ast::ValueWithSpan::from(
        SqlValue::Number(value.to_string(), false),
    ))
}

/// Is this expression the `DEFAULT` keyword of a `VALUES` row?
///
/// `sqlparser` has no DEFAULT expression, so the keyword arrives as an unquoted
/// identifier; a column named `default` has to be quoted, so this cannot shadow
/// a real column reference.
fn is_default_marker(expr: &SqlExpr) -> bool {
    matches!(expr, SqlExpr::Identifier(ident)
        if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("default"))
}

/// How many `VALUES` rows spell `DEFAULT` for `column`.
fn marker_occurrences(markers: &[Vec<bool>], target_names: &[String], column: &str) -> i64 {
    markers
        .iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .filter(|(index, marker)| {
                    **marker
                        && target_names
                            .get(*index)
                            .is_some_and(|name| name.eq_ignore_ascii_case(column))
                })
                .count() as i64
        })
        .sum()
}

/// Parse a column's declared `DEFAULT` so it can be inlined into an `INSERT`.
fn parse_column_default(column: &DeclaredColumn) -> Result<SqlExpr, EmulatorError> {
    let Some(default) = &column.default_sql else {
        return Ok(SqlExpr::Value(SqlValue::Null.into()));
    };
    Parser::new(&SnowflakeDialect {})
        .try_with_sql(default)
        .and_then(|mut parser| parser.parse_expr())
        .map_err(|error| {
            EmulatorError::Unsupported(format!(
                "column '{}' has a DEFAULT that the emulator cannot evaluate: {error}",
                column.display_name()
            ))
        })
}

/// The value of an integer literal, if `expr` is one.
///
/// A negation is parsed as a sign applied to a positive magnitude, so the
/// documented lower bound arrives as `-(9223372036854775808)`; the intermediate
/// is read as `i128` so `START -9223372036854775808` is a valid 64-bit value
/// rather than an out-of-range magnitude.
fn integer_literal(expr: &SqlExpr) -> Option<i64> {
    i64::try_from(signed_integer_literal(expr)?).ok()
}

fn signed_integer_literal(expr: &SqlExpr) -> Option<i128> {
    match expr {
        SqlExpr::Value(value) => match &value.value {
            SqlValue::Number(number, _) => number.parse().ok(),
            _ => None,
        },
        SqlExpr::UnaryOp { op, expr } => {
            let value = signed_integer_literal(expr)?;
            match op {
                datafusion::sql::sqlparser::ast::UnaryOperator::Minus => value.checked_neg(),
                _ => Some(value),
            }
        }
        _ => None,
    }
}

/// Resolve the identifier of a table-level constraint column reference.
fn column_expr_ident(
    column: &datafusion::sql::sqlparser::ast::IndexColumn,
) -> Result<Ident, EmulatorError> {
    match &column.column.expr {
        SqlExpr::Identifier(ident) => Ok(ident.clone()),
        other => Err(EmulatorError::Unsupported(format!(
            "constraint expressions are not implemented: {other}"
        ))),
    }
}

/// Mark columns covered by out-of-line constraints (table-level `PRIMARY KEY`,
/// `UNIQUE`, `CHECK`, `FOREIGN KEY`).
fn apply_table_constraints(
    mut columns: Vec<DeclaredColumn>,
    constraints: &[TableConstraint],
) -> Result<Vec<DeclaredColumn>, EmulatorError> {
    fn position(columns: &[DeclaredColumn], name: &str) -> Option<usize> {
        columns.iter().position(|column| column.name == name)
    }
    for constraint in constraints {
        match constraint {
            TableConstraint::PrimaryKey(primary) => {
                for column in &primary.columns {
                    let key = column_expr_ident(column)?.value.to_lowercase();
                    if let Some(index) = position(&columns, &key) {
                        columns[index].primary_key = true;
                        columns[index].nullable = false;
                    }
                }
            }
            TableConstraint::Unique(unique) => {
                for column in &unique.columns {
                    let key = column_expr_ident(column)?.value.to_lowercase();
                    if let Some(index) = position(&columns, &key) {
                        columns[index].unique = true;
                    }
                }
            }
            TableConstraint::Check(check) => {
                // A table-level CHECK can cover several columns; report it on
                // each column the expression names, not on the first one.
                let expression = check.expr.to_string();
                for key in expr_column_keys(&check.expr) {
                    if let Some(index) = position(&columns, &key)
                        && columns[index].check_sql.is_none()
                    {
                        columns[index].check_sql = Some(expression.clone());
                    }
                }
            }
            TableConstraint::ForeignKey(foreign) => {
                let references = foreign_key_target(foreign);
                for column in &foreign.columns {
                    let key = column.value.to_lowercase();
                    if let Some(index) = position(&columns, &key) {
                        columns[index].references = Some(references.clone());
                    }
                }
            }
            _ => {}
        }
    }
    Ok(columns)
}

/// Column keys an expression refers to, lowercased and de-duplicated.
fn expr_column_keys(expr: &SqlExpr) -> Vec<String> {
    let mut keys = Vec::new();
    let _ = datafusion::sql::sqlparser::ast::visit_expressions(expr, |expr| {
        if let SqlExpr::Identifier(ident) = expr {
            let key = ident.value.to_lowercase();
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    keys
}

/// `FOREIGN KEY` target rendered the way `DESCRIBE` and `SHOW IMPORTED KEYS`
/// show it: `TABLE(COL, ...)`.
fn foreign_key_target(foreign: &datafusion::sql::sqlparser::ast::ForeignKeyConstraint) -> String {
    let mut target = foreign.foreign_table.to_string();
    if !foreign.referred_columns.is_empty() {
        target.push('(');
        target.push_str(
            &foreign
                .referred_columns
                .iter()
                .map(|column| column.value.clone())
                .collect::<Vec<_>>()
                .join(", "),
        );
        target.push(')');
    }
    target
}

/// The inline constraints declared on one column definition.
fn column_constraint_definitions(
    column: &ColumnDef,
    columns: &[DeclaredColumn],
) -> Result<Vec<ConstraintDefinition>, EmulatorError> {
    let key = column.name.value.to_lowercase();
    let name = |ident: &Option<Ident>| ident.as_ref().map(crate::model::ident::display_ident);
    let mut constraints = Vec::new();
    for option in &column.options {
        match &option.option {
            ColumnOption::PrimaryKey(primary) => constraints.push(ConstraintDefinition {
                name: name(&primary.name),
                kind: ConstraintKind::PrimaryKey,
                columns: vec![key.clone()],
                expression: None,
                enforced_sql: None,
                references: None,
                rely: false,
            }),
            ColumnOption::Unique(unique) => constraints.push(ConstraintDefinition {
                name: name(&unique.name),
                kind: ConstraintKind::Unique,
                columns: vec![key.clone()],
                expression: None,
                enforced_sql: None,
                references: None,
                rely: false,
            }),
            ColumnOption::Check(check) => {
                let mut covered = expr_column_keys(&check.expr);
                covered.retain(|key| columns.iter().any(|column| &column.name == key));
                if covered.is_empty() {
                    covered.push(key.clone());
                }
                constraints.push(ConstraintDefinition::check(
                    name(&check.name),
                    check.expr.to_string(),
                    covered,
                ));
            }
            ColumnOption::ForeignKey(foreign) => constraints.push(ConstraintDefinition {
                name: name(&foreign.name),
                kind: ConstraintKind::ForeignKey,
                columns: vec![key.clone()],
                expression: None,
                enforced_sql: None,
                references: Some(foreign_key_target(foreign)),
                rely: false,
            }),
            _ => {}
        }
    }
    Ok(constraints)
}

/// Snowflake only accepts a literal default when a column is *added* to an
/// existing table (`alter-table`, ADD COLUMN).
fn ensure_added_column_default(default: &str) -> Result<(), EmulatorError> {
    let expression = Parser::new(&SnowflakeDialect {})
        .try_with_sql(default)
        .and_then(|mut parser| parser.parse_expr());
    let literal = match expression {
        Ok(SqlExpr::Value(_)) => true,
        Ok(SqlExpr::UnaryOp { expr, .. }) => matches!(expr.as_ref(), SqlExpr::Value(_)),
        _ => false,
    };
    if literal {
        Ok(())
    } else {
        Err(EmulatorError::Sql(format!(
            "Invalid column default expression [{default}]"
        )))
    }
}

/// Source expression that fills an added column for the rows already present
/// (Snowflake populates them with the default; an identity column gets values).
fn added_column_projection(column: &DeclaredColumn) -> Result<String, EmulatorError> {
    if let Some(identity) = &column.identity {
        return Ok(format!(
            "CAST({} + {} * (ROW_NUMBER() OVER () - 1) AS {})",
            identity.start,
            identity.step,
            column.snowflake_type.sql_type()
        ));
    }
    if let Some(default) = &column.default_sql {
        ensure_added_column_default(default)?;
        return Ok(default.clone());
    }
    Ok(format!(
        "CAST(NULL AS {})",
        column.snowflake_type.sql_type()
    ))
}

/// `true` when adding the column cannot be metadata-only: the existing rows
/// need the default/identity value, or a NOT NULL column has to be refused.
fn added_column_needs_rewrite(column: &DeclaredColumn) -> bool {
    column.identity.is_some() || column.default_sql.is_some() || !column.nullable
}

/// Every constraint a `CREATE TABLE` declares, inline and out-of-line.
///
/// The per-column flags remain what `DESCRIBE` and the NOT NULL path read; this
/// list keeps the constraint identity that `ALTER TABLE ... CONSTRAINT` and
/// `CHECK` enforcement need.
fn collect_constraints(
    create: &datafusion::sql::sqlparser::ast::CreateTable,
    columns: &[DeclaredColumn],
) -> Result<Vec<ConstraintDefinition>, EmulatorError> {
    let mut constraints = Vec::new();
    let name = |ident: &Option<Ident>| ident.as_ref().map(crate::model::ident::display_ident);
    for column in &create.columns {
        constraints.extend(column_constraint_definitions(column, columns)?);
    }
    for constraint in &create.constraints {
        match constraint {
            TableConstraint::PrimaryKey(primary) => constraints.push(ConstraintDefinition {
                name: name(&primary.name),
                kind: ConstraintKind::PrimaryKey,
                columns: primary
                    .columns
                    .iter()
                    .map(|column| column_expr_ident(column).map(|ident| ident.value.to_lowercase()))
                    .collect::<Result<Vec<_>, _>>()?,
                expression: None,
                enforced_sql: None,
                references: None,
                rely: false,
            }),
            TableConstraint::Unique(unique) => constraints.push(ConstraintDefinition {
                name: name(&unique.name),
                kind: ConstraintKind::Unique,
                columns: unique
                    .columns
                    .iter()
                    .map(|column| column_expr_ident(column).map(|ident| ident.value.to_lowercase()))
                    .collect::<Result<Vec<_>, _>>()?,
                expression: None,
                enforced_sql: None,
                references: None,
                rely: false,
            }),
            TableConstraint::Check(check) => {
                let mut covered = expr_column_keys(&check.expr);
                covered.retain(|key| columns.iter().any(|column| &column.name == key));
                constraints.push(ConstraintDefinition::check(
                    name(&check.name),
                    check.expr.to_string(),
                    covered,
                ));
            }
            TableConstraint::ForeignKey(foreign) => constraints.push(ConstraintDefinition {
                name: name(&foreign.name),
                kind: ConstraintKind::ForeignKey,
                columns: foreign
                    .columns
                    .iter()
                    .map(|column| column.value.to_lowercase())
                    .collect(),
                expression: None,
                enforced_sql: None,
                references: Some(foreign_key_target(foreign)),
                rely: false,
            }),
            _ => {}
        }
    }
    Ok(constraints)
}

/// Quote a storage key for use in generated SQL.
fn sql_quoted(name: &str) -> String {
    crate::model::ident::quote(name).to_string()
}

/// Position of a constraint by its Snowflake name (explicit or generated).
fn constraint_index(
    constraints: &[ConstraintDefinition],
    table: &str,
    name: &str,
) -> Option<usize> {
    constraints
        .iter()
        .enumerate()
        .position(|(index, constraint)| {
            constraint
                .resolved_name(table, index)
                .eq_ignore_ascii_case(name)
        })
}

/// One out-of-line constraint from `ALTER TABLE ... ADD CONSTRAINT`.
fn constraint_definition(
    constraint: &TableConstraint,
    columns: &[DeclaredColumn],
) -> Result<Option<ConstraintDefinition>, EmulatorError> {
    let name = |ident: &Option<Ident>| ident.as_ref().map(crate::model::ident::display_ident);
    let definition = match constraint {
        TableConstraint::PrimaryKey(primary) => ConstraintDefinition {
            name: name(&primary.name),
            kind: ConstraintKind::PrimaryKey,
            columns: primary
                .columns
                .iter()
                .map(|column| column_expr_ident(column).map(|ident| ident.value.to_lowercase()))
                .collect::<Result<Vec<_>, _>>()?,
            expression: None,
            enforced_sql: None,
            references: None,
            rely: false,
        },
        TableConstraint::Unique(unique) => ConstraintDefinition {
            name: name(&unique.name),
            kind: ConstraintKind::Unique,
            columns: unique
                .columns
                .iter()
                .map(|column| column_expr_ident(column).map(|ident| ident.value.to_lowercase()))
                .collect::<Result<Vec<_>, _>>()?,
            expression: None,
            enforced_sql: None,
            references: None,
            rely: false,
        },
        TableConstraint::Check(check) => {
            let mut covered = expr_column_keys(&check.expr);
            covered.retain(|key| columns.iter().any(|column| &column.name == key));
            ConstraintDefinition::check(name(&check.name), check.expr.to_string(), covered)
        }
        TableConstraint::ForeignKey(foreign) => ConstraintDefinition {
            name: name(&foreign.name),
            kind: ConstraintKind::ForeignKey,
            columns: foreign
                .columns
                .iter()
                .map(|column| column.value.to_lowercase())
                .collect(),
            expression: None,
            enforced_sql: None,
            references: Some(foreign_key_target(foreign)),
            rely: false,
        },
        _ => return Ok(None),
    };
    Ok(Some(definition))
}

/// Fill in the write-path form of every `CHECK` expression.
///
/// The user's text is kept for `DESCRIBE`; the engine's string/number/date
/// rewrites (`LEFT` -> `sf_str_left`, `SUBSTR` shapes, numeric casts) and the
/// identifier normalisation are what the write path evaluates, so a `CHECK`
/// behaves like the same expression in a `SELECT`.
fn normalize_check_constraints(
    session: &Session,
    constraints: &mut [ConstraintDefinition],
) -> Result<(), EmulatorError> {
    for constraint in constraints.iter_mut() {
        if constraint.kind != ConstraintKind::Check || constraint.enforced_sql.is_some() {
            continue;
        }
        let Some(expression) = constraint.expression.clone() else {
            continue;
        };
        constraint.enforced_sql = Some(normalize_check_sql(session, &expression)?);
    }
    Ok(())
}

fn normalize_check_sql(session: &Session, expression: &str) -> Result<String, EmulatorError> {
    let sql = format!("SELECT ({expression})");
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, &sql)
        .map_err(|error| EmulatorError::Sql(format!("invalid CHECK expression: {error}")))?;
    let Some(statement) = statements.first_mut() else {
        return Ok(expression.to_string());
    };
    num_rewrite::rewrite_statement(statement)?;
    crate::model::ident::lowercase_quoted_identifiers(statement);
    str_rewrite::rewrite_statement(statement);
    dt_rewrite::rewrite_statement(statement, &dt_context(session))?;
    cast_rewrite::rewrite_statement(statement);
    let Statement::Query(query) = &*statement else {
        return Ok(expression.to_string());
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Ok(expression.to_string());
    };
    let Some(item) = select.projection.first() else {
        return Ok(expression.to_string());
    };
    let mut expression = match item {
        SelectItem::UnnamedExpr(expression) => expression.clone(),
        SelectItem::ExprWithAlias { expr, .. } => expr.clone(),
        _ => return Ok(expression.to_string()),
    };
    let _ = expression.visit(&mut CheckIdentifierNormalizer);
    Ok(expression.to_string())
}

/// Lower-case every identifier and drop a table qualifier, because the check
/// is evaluated against a one-row-source alias, not the table itself.
struct CheckIdentifierNormalizer;

impl VisitorMut for CheckIdentifierNormalizer {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> std::ops::ControlFlow<()> {
        match expr {
            SqlExpr::Identifier(ident) => ident.value = ident.value.to_lowercase(),
            SqlExpr::CompoundIdentifier(idents) => {
                if let Some(last) = idents.last() {
                    *expr = SqlExpr::Identifier(Ident::new(last.value.to_lowercase()));
                }
            }
            _ => {}
        }
        std::ops::ControlFlow::Continue(())
    }
}

/// Recompute the per-column constraint flags from the recorded constraints.
fn apply_constraint_flags(columns: &mut [DeclaredColumn], constraints: &[ConstraintDefinition]) {
    for column in columns.iter_mut() {
        column.primary_key = false;
        column.unique = false;
        column.check_sql = None;
        column.references = None;
    }
    for constraint in constraints {
        match constraint.kind {
            ConstraintKind::PrimaryKey => {
                for key in &constraint.columns {
                    if let Some(column) = columns.iter_mut().find(|column| &column.name == key) {
                        column.primary_key = true;
                        column.nullable = false;
                    }
                }
            }
            ConstraintKind::Unique => {
                for key in &constraint.columns {
                    if let Some(column) = columns.iter_mut().find(|column| &column.name == key) {
                        column.unique = true;
                    }
                }
            }
            ConstraintKind::ForeignKey => {
                for key in &constraint.columns {
                    if let Some(column) = columns.iter_mut().find(|column| &column.name == key) {
                        column.references = constraint.references.clone();
                    }
                }
            }
            ConstraintKind::Check => {
                for key in &constraint.columns {
                    if let Some(column) = columns.iter_mut().find(|column| &column.name == key) {
                        column.check_sql = constraint.expression.clone();
                    }
                }
            }
        }
    }
}

/// Rewrite every stored expression that names a renamed column.
fn rename_identifier_in_metadata(
    columns: &mut [DeclaredColumn],
    properties: &mut TableProperties,
    old: &str,
    new: &str,
) {
    for column in columns.iter_mut() {
        column.default_sql = column
            .default_sql
            .as_ref()
            .map(|sql| rename_identifier(sql, old, new));
        column.check_sql = column
            .check_sql
            .as_ref()
            .map(|sql| rename_identifier(sql, old, new));
    }
    for constraint in &mut properties.constraints {
        constraint.expression = constraint
            .expression
            .as_ref()
            .map(|sql| rename_identifier(sql, old, new));
        constraint.enforced_sql = constraint
            .enforced_sql
            .as_ref()
            .map(|sql| rename_identifier(sql, old, new));
        for column in &mut constraint.columns {
            if column == old {
                *column = new.to_string();
            }
        }
    }
}

struct RenameIdentifier {
    old: String,
    new: Ident,
}

impl VisitorMut for RenameIdentifier {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> std::ops::ControlFlow<()> {
        if let SqlExpr::Identifier(ident) = expr
            && ident.value.eq_ignore_ascii_case(&self.old)
        {
            *expr = SqlExpr::Identifier(self.new.clone());
        }
        std::ops::ControlFlow::Continue(())
    }
}

/// Column keys an expression names.
fn expression_columns(sql: &str) -> Vec<String> {
    let Ok(expression) = Parser::new(&SnowflakeDialect {})
        .try_with_sql(sql)
        .and_then(|mut parser| parser.parse_expr())
    else {
        return Vec::new();
    };
    let mut keys = Vec::new();
    let _ = datafusion::sql::sqlparser::ast::visit_expressions(&expression, |expr| {
        if let SqlExpr::Identifier(ident) = expr {
            keys.push(ident.value.to_lowercase());
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    keys
}

fn expression_references_column(sql: &str, key: &str) -> bool {
    expression_columns(sql).iter().any(|column| column == key)
}

fn rename_identifier(sql: &str, old: &str, new: &str) -> String {
    let Ok(mut expr) = Parser::new(&SnowflakeDialect {})
        .try_with_sql(sql)
        .and_then(|mut parser| parser.parse_expr())
    else {
        return sql.to_string();
    };
    let mut renamer = RenameIdentifier {
        old: old.to_string(),
        new: crate::model::ident::quote(new),
    };
    let _ = expr.visit(&mut renamer);
    expr.to_string()
}

/// Interpret the `SET TBLPROPERTIES` markers produced by
/// [`ddl_rewrite::rewrite_alter_set`].
fn apply_alter_markers(
    columns: &mut [DeclaredColumn],
    properties: &mut TableProperties,
    options: &[SqlOption],
) -> Result<(), EmulatorError> {
    for option in options {
        let SqlOption::KeyValue { key, value } = option else {
            return Err(EmulatorError::Unsupported(format!(
                "ALTER TABLE ... SET {option} is not implemented"
            )));
        };
        let key_text = key.value.to_lowercase();
        let value_text = match value {
            SqlExpr::Value(value) => sql_value_string(&value.value),
            other => other.to_string(),
        };
        if let Some(property) = key_text.strip_prefix("__sf_set_") {
            set_table_property(properties, property, &value_text)?;
        } else if let Some(property) = key_text.strip_prefix("__sf_unset_") {
            unset_table_property(properties, property)?;
        } else if let Some(old_name) = key_text.strip_prefix("__sf_rename_constraint_") {
            let Some(index) = constraint_index(properties.constraints.as_slice(), "", old_name)
                .or_else(|| {
                    properties.constraints.iter().position(|constraint| {
                        constraint
                            .name
                            .as_deref()
                            .is_some_and(|name| name.eq_ignore_ascii_case(old_name))
                    })
                })
            else {
                return Err(EmulatorError::Sql(format!(
                    "Constraint '{old_name}' does not exist."
                )));
            };
            properties.constraints[index].name = Some(value_text);
        } else if let Some(column) = key_text.strip_prefix("__sf_col_comment_unset_") {
            let Some(column) = columns.iter_mut().find(|entry| entry.name == column) else {
                return Err(EmulatorError::Sql(format!(
                    "Column '{column}' does not exist."
                )));
            };
            column.comment = None;
        } else if let Some(column) = key_text.strip_prefix("__sf_col_comment_") {
            let Some(column) = columns.iter_mut().find(|entry| entry.name == column) else {
                return Err(EmulatorError::Sql(format!(
                    "Column '{column}' does not exist."
                )));
            };
            column.comment = Some(value_text);
        } else {
            return Err(EmulatorError::Unsupported(format!(
                "ALTER TABLE ... SET {} is not implemented",
                key.value
            )));
        }
    }
    Ok(())
}

fn set_table_property(
    properties: &mut TableProperties,
    property: &str,
    value: &str,
) -> Result<(), EmulatorError> {
    match property {
        "comment" => properties.comment = Some(value.to_string()),
        "data_retention_time_in_days" => {
            properties.data_retention_time_in_days = Some(property_u64(property, value)?);
        }
        "max_data_extension_time_in_days" => {
            properties.max_data_extension_time_in_days = Some(property_u64(property, value)?);
        }
        "change_tracking" => properties.change_tracking = Some(property_bool(property, value)?),
        "default_ddl_collation" => properties.default_ddl_collation = Some(value.to_string()),
        "enable_schema_evolution" => {
            properties.enable_schema_evolution = Some(property_bool(property, value)?)
        }
        other => {
            return Err(EmulatorError::Unsupported(format!(
                "ALTER TABLE ... SET {} is not implemented",
                other.to_uppercase()
            )));
        }
    }
    Ok(())
}

fn unset_table_property(
    properties: &mut TableProperties,
    property: &str,
) -> Result<(), EmulatorError> {
    match property {
        "comment" => properties.comment = None,
        "data_retention_time_in_days" => properties.data_retention_time_in_days = None,
        "max_data_extension_time_in_days" => properties.max_data_extension_time_in_days = None,
        "change_tracking" => properties.change_tracking = None,
        "default_ddl_collation" => properties.default_ddl_collation = None,
        "enable_schema_evolution" => properties.enable_schema_evolution = None,
        other => {
            return Err(EmulatorError::Unsupported(format!(
                "ALTER TABLE ... UNSET {} is not implemented",
                other.to_uppercase()
            )));
        }
    }
    Ok(())
}

fn property_u64(property: &str, value: &str) -> Result<u64, EmulatorError> {
    value.parse().map_err(|_| {
        EmulatorError::Sql(format!(
            "invalid value '{value}' for {}",
            property.to_uppercase()
        ))
    })
}

fn property_bool(property: &str, value: &str) -> Result<bool, EmulatorError> {
    match value.to_ascii_uppercase().as_str() {
        "TRUE" => Ok(true),
        "FALSE" => Ok(false),
        _ => Err(EmulatorError::Sql(format!(
            "invalid value '{value}' for {}",
            property.to_uppercase()
        ))),
    }
}

/// Column definitions for `CREATE TABLE ... AS SELECT`.
///
/// Types come from the query unless the statement declares them explicitly.
fn ctas_columns(
    create: &datafusion::sql::sqlparser::ast::CreateTable,
    result: &[ResultColumn],
    timestamp_mapping: TimestampTypeMapping,
) -> Result<Vec<DeclaredColumn>, EmulatorError> {
    let declared = create
        .columns
        .iter()
        .map(|column| declared_column(column, timestamp_mapping))
        .collect::<Result<Vec<_>, _>>()?;
    if !declared.is_empty() && declared.len() != result.len() {
        return Err(EmulatorError::Sql(format!(
            "CREATE TABLE AS SELECT declares {} columns but the query returns {}",
            declared.len(),
            result.len()
        )));
    }
    Ok(result
        .iter()
        .enumerate()
        .map(|(index, column_result)| {
            let display = column_result.name.clone();
            let key = display.to_lowercase();
            match declared.get(index) {
                // A declared column list wins over the query's own column names
                // and types: `CREATE TABLE t (p, q) AS SELECT 1, 'a'` creates
                // columns P and Q.
                Some(explicit) => {
                    let mut column = explicit.clone();
                    column.nullable = true;
                    if column.inferred_type {
                        column.snowflake_type = SnowflakeType::from_result_column(column_result);
                        column.inferred_type = false;
                    }
                    column
                }
                None => {
                    let mut column =
                        DeclaredColumn::new(key, SnowflakeType::from_result_column(column_result));
                    column.display = Some(display);
                    column
                }
            }
        })
        .collect())
}

fn create_like(
    create: &datafusion::sql::sqlparser::ast::CreateTable,
) -> Result<Option<ObjectName>, EmulatorError> {
    let Some(like) = &create.like else {
        return Ok(None);
    };
    let like = match like {
        CreateTableLikeKind::Plain(like) | CreateTableLikeKind::Parenthesized(like) => like,
    };
    Ok(Some(like.name.clone()))
}

/// `CREATE TABLE ... LIKE src EXCLUDING DEFAULTS` drops the copied defaults.
fn like_excludes_defaults(create: &datafusion::sql::sqlparser::ast::CreateTable) -> bool {
    let Some(like) = &create.like else {
        return false;
    };
    let like = match like {
        CreateTableLikeKind::Plain(like) | CreateTableLikeKind::Parenthesized(like) => like,
    };
    matches!(
        like.defaults,
        Some(datafusion::sql::sqlparser::ast::CreateTableLikeDefaults::Excluding)
    )
}

/// Snowflake accepts `COMMENT = '<text>'`, which sqlparser collects into the
/// table options rather than into `CreateTable::comment`.
fn table_comment(create: &datafusion::sql::sqlparser::ast::CreateTable) -> Option<String> {
    if let Some(comment) = &create.comment {
        return Some(match comment {
            CommentDef::WithEq(comment) | CommentDef::WithoutEq(comment) => comment.clone(),
        });
    }
    let options = match &create.table_options {
        CreateTableOptions::With(options)
        | CreateTableOptions::Options(options)
        | CreateTableOptions::Plain(options)
        | CreateTableOptions::TableProperties(options) => options,
        CreateTableOptions::None => return None,
    };
    for option in options {
        match option {
            SqlOption::Comment(comment) => {
                return Some(match comment {
                    CommentDef::WithEq(comment) | CommentDef::WithoutEq(comment) => comment.clone(),
                });
            }
            SqlOption::KeyValue { key, value } if key.value.eq_ignore_ascii_case("COMMENT") => {
                let text = match value {
                    SqlExpr::Value(value) => sql_value_string(value),
                    other => other.to_string(),
                };
                return Some(text.trim_matches('\'').to_string());
            }
            _ => {}
        }
    }
    None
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

fn session_option_value(option: &KeyValueOption) -> Option<String> {
    match &option.option_value {
        KeyValueOptionKind::Single(value) => Some(sql_value_string(&value.value)),
        _ => None,
    }
}

fn session_value_from_expr(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Value(value) => Some(sql_value_string(&value.value)),
        SqlExpr::Identifier(identifier) => Some(identifier.value.clone()),
        _ => None,
    }
}

fn sql_value_string(value: &SqlValue) -> String {
    match value {
        SqlValue::SingleQuotedString(value)
        | SqlValue::DoubleQuotedString(value)
        | SqlValue::Placeholder(value) => value.clone(),
        other => other.to_string(),
    }
}

fn dml_count_batch(counts: Vec<u64>, kind: StatementKind) -> RecordBatch {
    let names = kind.dml_columns().unwrap_or_default();
    let fields = names
        .iter()
        .map(|name| Field::new(*name, DataType::UInt64, false))
        .collect::<Vec<_>>();
    let arrays = counts
        .into_iter()
        .map(|count| Arc::new(datafusion::arrow::array::UInt64Array::from(vec![count])) as ArrayRef)
        .collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("DML count batch is valid")
}

struct ShowColumnRow {
    table_name: String,
    schema_name: String,
    column_name: String,
    data_type: String,
    /// `NOT_NULL` for a `NOT NULL` column, `true` otherwise — as text.
    nullable: String,
    default: String,
    kind: String,
    expression: String,
    comment: String,
    database_name: String,
    autoincrement: String,
    schema_evolution_record: Option<String>,
    write_default: Option<String>,
}

fn show_columns_result(rows: Vec<ShowColumnRow>) -> QueryResult {
    let text = |values: Vec<String>| -> ArrayRef { Arc::new(StringArray::from(values)) };
    let arrays: Vec<ArrayRef> = vec![
        text(rows.iter().map(|row| row.table_name.clone()).collect()),
        text(rows.iter().map(|row| row.schema_name.clone()).collect()),
        text(rows.iter().map(|row| row.column_name.clone()).collect()),
        text(rows.iter().map(|row| row.data_type.clone()).collect()),
        text(rows.iter().map(|row| row.nullable.clone()).collect()),
        text(rows.iter().map(|row| row.default.clone()).collect()),
        text(rows.iter().map(|row| row.kind.clone()).collect()),
        text(rows.iter().map(|row| row.expression.clone()).collect()),
        text(rows.iter().map(|row| row.comment.clone()).collect()),
        text(rows.iter().map(|row| row.database_name.clone()).collect()),
        text(rows.iter().map(|row| row.autoincrement.clone()).collect()),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|row| row.schema_evolution_record.clone())
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|row| row.write_default.clone())
                .collect::<Vec<_>>(),
        )),
    ];
    let names = [
        "table_name",
        "schema_name",
        "column_name",
        "data_type",
        "null?",
        "default",
        "kind",
        "expression",
        "comment",
        "database_name",
        "autoincrement",
        "schema_evolution_record",
        "write_default",
    ];
    let fields = names
        .iter()
        .zip(arrays.iter())
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect::<Vec<_>>();
    let columns = names
        .iter()
        .zip(arrays.iter())
        .map(|(name, array)| ResultColumn::from_arrow_verbatim(name, array.data_type(), true))
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .expect("show columns batch is valid");
    QueryResult::new(
        Uuid::new_v4().to_string(),
        StatementKind::Show,
        columns,
        vec![batch],
    )
}

/// The `LIKE` pattern of `SHOW COLUMNS`, tolerating the clauses live Snowflake
/// ignores there.
///
/// A filter that is silently dropped returns *everything*, which is the one
/// outcome a pattern must never produce, so an unsupported spelling (`WHERE`, a
/// suffix-position filter this dialect parses) is an error rather than a no-op.
/// The scope and pagination clauses of the other `SHOW` statements live in
/// [`show_scope`].
///
/// `SHOW COLUMNS IN TABLE <t> STARTS WITH 'x'` and `… LIMIT n` return every
/// column of the named table on a live account — the clauses filter *object*
/// names, and the object is already named exactly. Accepting them can therefore
/// only produce the right rows, which is why this is a tolerance rather than a
/// silent drop: with a named table there is no wider set to fall back to.
fn show_like_filter_impl(
    options: &datafusion::sql::sqlparser::ast::ShowStatementOptions,
    what: &str,
    ignore_unimplemented: bool,
) -> Result<Option<String>, EmulatorError> {
    use datafusion::sql::sqlparser::ast::{ShowStatementFilter, ShowStatementFilterPosition};
    if (options.starts_with.is_some() || options.limit.is_some()) && !ignore_unimplemented {
        return Err(EmulatorError::Unsupported(format!(
            "SHOW {what} STARTS WITH/LIMIT is not implemented"
        )));
    }
    match &options.filter_position {
        None => Ok(None),
        Some(
            ShowStatementFilterPosition::Infix(filter)
            | ShowStatementFilterPosition::Suffix(filter),
        ) => match filter {
            ShowStatementFilter::Like(pattern) => Ok(Some(pattern.clone())),
            other => Err(EmulatorError::Unsupported(format!(
                "SHOW {what} {other} is not implemented"
            ))),
        },
    }
}

/// Whether a `SHOW … LIKE '<pattern>'` filter keeps a name.
///
/// "The filter uses case-insensitive pattern matching, with support for SQL
/// wildcard characters (`%` and `_`)" (`sql-reference/sql/show-tables`).
fn keeps_name(pattern: Option<&str>, name: &str) -> bool {
    pattern.is_none_or(|pattern| str_semantics::like_match(name, pattern, None, true))
}

/// "The command returns a maximum of ten thousand records" — the limit every
/// `SHOW` shares (`sql-reference/sql/show-variables`, usage notes).
const SHOW_ROW_LIMIT: usize = 10_000;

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
) -> Result<DataFrame, EmulatorError> {
    match decode_bindings(bindings)? {
        DecodedBindings::None => Ok(frame),
        DecodedBindings::Positional(entries) => {
            Ok(frame.with_param_values(positional_params(&entries)?)?)
        }
        DecodedBindings::Named(entries) => Ok(frame.with_param_values(named_params(&entries)?)?),
        DecodedBindings::Batch(rows) => {
            let Some(row) = rows.first() else {
                return Ok(frame);
            };
            Ok(frame.with_param_values(positional_params(row)?)?)
        }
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
    Err(EmulatorError::Sql(format!(
        "MULTI_STATEMENT_COUNT is {requested}, but the request contains {actual} statements."
    )))
}

fn resolve_table_name(
    name: &ObjectName,
    session: &Session,
) -> Result<(String, String, String), EmulatorError> {
    let parts = ast_helpers::object_name_parts(name);
    let resolved = match parts.as_slice() {
        [table] => (
            session.database.clone(),
            session.schema.clone(),
            table.clone(),
        ),
        [schema, table] => (session.database.clone(), schema.clone(), table.clone()),
        [database, schema, table] => (database.clone(), schema.clone(), table.clone()),
        _ => return Err(EmulatorError::InvalidIdentifier(name.to_string())),
    };
    crate::catalog::CatalogStore::validate_table_path(&resolved.0, &resolved.1, &resolved.2)?;
    Ok(resolved)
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

/// The upper-cased name a `SET`/`UNSET` assignment targets.
///
/// An unqualified name is a session variable; a qualified one is a schema
/// variable, which this emulator does not have
/// (<https://docs.snowflake.com/en/sql-reference/session-variables>).
fn session_variable_name(variable: &ObjectName) -> Result<String, EmulatorError> {
    let parts = ast_helpers::object_name_parts(variable);
    if parts.len() != 1 {
        return Err(EmulatorError::Unsupported(format!(
            "schema variables (`{variable}`) are not implemented"
        )));
    }
    // `$<name>` cannot carry a quoted name (`$"Mixed Case"` is not a placeholder),
    // so accepting `SET "Mixed Case" = 1` would define a variable nothing can
    // read. Reject it instead of storing an unreachable one.
    if variable.0.iter().any(
        |part| matches!(part, ObjectNamePart::Identifier(ident) if ident.quote_style.is_some()),
    ) {
        return Err(EmulatorError::Unsupported(format!(
            "quoted session variable names are not implemented: `{variable}` could not be referenced"
        )));
    }
    let name = parts[0].to_uppercase();
    variables::check_variable_name(&name)?;
    Ok(name)
}

/// Marker ident that carries a `SHOW STAGES … LIKE` pattern.
///
/// `<https://docs.snowflake.com/en/sql-reference/sql/show-stages>` documents
/// `LIKE`, but this dialect has no `SHOW STAGES` node — it parses as
/// `SHOW VARIABLE STAGES`, and `parse_identifiers` keeps only the word `STAGES`
/// (the pattern is dropped), so the statement is read from the text and the
/// pattern travels in an internal ident. That is the same convention
/// `ddl_rewrite` uses for `OR ALTER` and the `SET`/`UNSET` property clauses.
const SHOW_LIKE_MARKER: &str = "__sf_show_like__";

/// `SHOW [TERSE] STAGES [ LIKE '<pattern>' ]` → the pattern, or `None` when the
/// text is not a `SHOW STAGES`.
fn parse_show_stages(sql: &str) -> Result<Option<Option<String>>, EmulatorError> {
    let text = variables::strip_comments(sql);
    let text = text.trim().trim_end_matches(';').trim();
    let Some(rest) = variables::strip_keyword(text, "SHOW") else {
        return Ok(None);
    };
    let rest = variables::strip_keyword(rest, "TERSE").unwrap_or(rest);
    let Some(rest) = variables::strip_keyword(rest, "STAGES") else {
        return Ok(None);
    };
    if rest.is_empty() {
        return Ok(Some(None));
    }
    let Some(pattern) = variables::strip_keyword(rest, "LIKE") else {
        // `SHOW STAGES IN SCHEMA …` and friends keep their documented behaviour
        // (the session schema's stages); only `LIKE` is handled here.
        return Ok(None);
    };
    let pattern = pattern.trim();
    let inner = pattern
        .strip_prefix('\'')
        .and_then(|pattern| pattern.strip_suffix('\''))
        .ok_or_else(|| {
            EmulatorError::Sql("SHOW STAGES LIKE expects a pattern in single quotes".to_string())
        })?;
    Ok(Some(Some(inner.replace("''", "'"))))
}

/// `SHOW WAREHOUSES [ LIKE '<pattern>' ]` -> the `LIKE` pattern.
///
/// `sqlparser` has no `SHOW WAREHOUSES` node (the statement would reach DataFusion
/// as an unsupported `SHOW VARIABLE`), so it is recognised from the text and
/// answered from the emulator's static warehouse model, like `SHOW STAGES`.
fn parse_show_warehouses(sql: &str) -> Result<Option<Option<String>>, EmulatorError> {
    let text = variables::strip_comments(sql);
    let text = text.trim().trim_end_matches(';').trim();
    let Some(rest) = variables::strip_keyword(text, "SHOW") else {
        return Ok(None);
    };
    let Some(rest) = variables::strip_keyword(rest, "WAREHOUSES") else {
        return Ok(None);
    };
    if rest.is_empty() {
        return Ok(Some(None));
    }
    let Some(pattern) = variables::strip_keyword(rest, "LIKE") else {
        return Ok(None);
    };
    let pattern = pattern.trim();
    let inner = pattern
        .strip_prefix('\'')
        .and_then(|pattern| pattern.strip_suffix('\''))
        .ok_or_else(|| {
            EmulatorError::Sql(
                "SHOW WAREHOUSES LIKE expects a pattern in single quotes".to_string(),
            )
        })?;
    Ok(Some(Some(inner.replace("''", "'"))))
}

/// The statement [`parse_show_stages`] produces.
fn show_stages_statement(pattern: Option<String>) -> Statement {
    let mut variable = vec![Ident::new("STAGES")];
    if let Some(pattern) = pattern {
        let marker = format!("{SHOW_LIKE_MARKER}{pattern}");
        variable.push(Ident::new(marker));
    }
    Statement::ShowVariable { variable }
}

/// The pattern [`show_stages_statement`] carried, if any.
fn show_stages_pattern(variable: &[Ident]) -> Option<String> {
    variable
        .get(1)
        .and_then(|ident| ident.value.strip_prefix(SHOW_LIKE_MARKER))
        .map(str::to_string)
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

/// One object as `SHOW TABLES` and `SHOW OBJECTS` describe it.
struct ShowObjectRow {
    name: String,
    database: String,
    schema: String,
    kind: String,
    comment: String,
    cluster_by: String,
    row_count: Option<i64>,
    bytes: Option<i64>,
    /// `DATA_RETENTION_TIME_IN_DAYS`, in days.
    retention: Option<i64>,
    created_micros: Option<i64>,
}

/// The statement kind of a function command, for a describe-only request.
fn function_kind(command: function_parse::FunctionCommand) -> StatementKind {
    match command {
        function_parse::FunctionCommand::Create => StatementKind::CreateFunction,
        function_parse::FunctionCommand::Drop => StatementKind::DropFunction,
        function_parse::FunctionCommand::Show | function_parse::FunctionCommand::ShowUser => {
            StatementKind::ShowFunctions
        }
        function_parse::FunctionCommand::Describe => StatementKind::DescribeFunction,
        function_parse::FunctionCommand::Alter | function_parse::FunctionCommand::CommentOn => {
            StatementKind::AlterFunction
        }
    }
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

fn rewrite_session_functions(sql: &str, session: &Session) -> String {
    let replacements = [
        ("CURRENT_DATABASE()", quote_literal(&session.database)),
        ("CURRENT_SCHEMA()", quote_literal(&session.schema)),
        ("CURRENT_USER()", quote_literal(&session.user)),
        ("CURRENT_ROLE()", quote_literal(&session.role)),
        ("CURRENT_WAREHOUSE()", quote_literal(&session.warehouse)),
    ];
    let mut output = sql.to_string();
    for (needle, replacement) in replacements {
        output = replace_case_insensitive(&output, needle, &replacement);
    }
    replace_case_insensitive(&output, "NVL(", "COALESCE(")
}

fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn replace_case_insensitive(haystack: &str, needle: &str, replacement: &str) -> String {
    let upper_haystack = haystack.to_ascii_uppercase();
    let upper_needle = needle.to_ascii_uppercase();
    let mut output = String::with_capacity(haystack.len());
    let mut cursor = 0;
    while let Some(relative) = upper_haystack[cursor..].find(&upper_needle) {
        let start = cursor + relative;
        output.push_str(&haystack[cursor..start]);
        output.push_str(replacement);
        cursor = start + needle.len();
    }
    output.push_str(&haystack[cursor..]);
    output
}
