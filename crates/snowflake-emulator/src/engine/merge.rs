//! `MERGE INTO` (<https://docs.snowflake.com/en/sql-reference/sql/merge>).
//!
//! The statement is not handed to DataFusion's `MERGE` planner, which plans a
//! `DmlStatement` with `WriteOp::MergeInto` and asks the table provider to carry
//! it out. Delta's provider has no `merge_into`, and Snowflake's clause semantics
//! — clause order, `WHEN … AND`, `ALL BY NAME`, per-row `INSERT` values, and the
//! target being read once *before* anything is written — are easier to state as
//! a query than to push through a row-level writer.
//!
//! So a merge is evaluated as one `SELECT` and written back as one table
//! overwrite:
//!
//! 1. the target relation is numbered, and the source relation is marked, so a
//!    join row can be told apart from a target row with no match;
//! 2. a `UNION ALL` computes, for every joined row, which ordered `WHEN` clause
//!    wins, whether the merge is nondeterministic for that row, and what the
//!    row's new values are; one row per target row survives;
//! 3. the `WHEN NOT MATCHED … THEN INSERT` rows are appended;
//! 4. the assembled rows replace the table's contents in a single Delta commit
//!    through the same `INSERT` path every other write uses, so declared types,
//!    `NOT NULL`, `CHECK`, and the hidden `TIMESTAMP_TZ` offset columns behave
//!    exactly as they do for `INSERT`.
//!
//! Every expression the user wrote (`ON`, clause predicates, `SET` values,
//! `VALUES` values, defaults) stays in the AST and is spliced into the generated
//! query, so it passes through exactly the same number/JSON/string/date-time
//! rewrites as it would inside a plain `SELECT`.
//!
//! Two documented behaviours are reproduced explicitly:
//!
//! * an unconditional clause must be the last of its kind — otherwise it is
//!   unreachable, which Snowflake reports as an error
//!   (<https://docs.snowflake.com/en/sql-reference/sql/merge#usage-notes>);
//! * a target row that more than one source row wants to update or delete is
//!   nondeterministic, which Snowflake reports as an error while
//!   `ERROR_ON_NONDETERMINISTIC_MERGE` is on (its default). With the parameter
//!   set to `FALSE` the merge succeeds with one of the duplicates, which is what
//!   the page says ("one row from among the duplicates is selected … the row
//!   selected is not defined"); the emulator picks by row order.
//!
//! # Gaps
//!
//! * Rejected rather than mishandled: `WHEN MATCHED BY TARGET`/`BY SOURCE`,
//!   `INSERT ROW`, the Oracle `UPDATE … WHERE` and `DELETE WHERE` subclauses, a
//!   merge into a view, and `executemany`-style (batch) bind parameters.
//! * The `MERGE` output is a full table overwrite: one Delta commit, but every
//!   row is rewritten, and Time Travel history grows by a whole table version.
//!   A row-level writer would be cheaper once the table is large.
//! * Each value is cast to its column's declared type — which is what Snowflake
//!   does on assignment, and keeps the generated `UNION ALL` branches and `CASE`
//!   arms at one type — except for `TIMESTAMP_TZ` (whose hidden offset is
//!   written alongside it) and `BINARY`/`GEOGRAPHY`/`GEOMETRY`, whose casts the
//!   planner cannot express.
//! * A parametrised value is inlined into the generated query, in the order the
//!   statement writes its placeholders, so positional and named binds both work;
//!   a batch (`executemany`) is rejected, as listed above.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanArray, Int64Array, RecordBatch};
use datafusion::arrow::compute::{concat_batches, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::datasource::MemTable;
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, Expr, Merge, MergeAction, MergeClauseKind, MergeInsertKind, ObjectName,
    Statement, TableFactor,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;
use uuid::Uuid;

use crate::catalog::SnowflakeTable;
use crate::error::EmulatorError;
use crate::model::ident::{quote, quoted_sql};
use crate::model::result::{QueryResult, StatementKind};
use crate::model::types::{DeclaredColumn, SnowflakeType};

use super::str_lex;

use super::ast_helpers::last_ident_key;
use super::bindings::{DecodedBindings, decode_bindings};
use super::session::Session;
use super::tz_rewrite::TzContext;
use super::{Engine, ExecuteRequest, dt_context, resolve_table_name, tz_context};

/// Placeholder `rewrite_all_by_name` installs in place of `ALL BY NAME`.
///
/// `sqlparser` has no grammar for the subclause, but the column list it stands
/// for is only known once the target and source relations are resolved, so the
/// text is parsed with a marker and expanded afterwards.
const ALL_BY_NAME: &str = "__sf_merge_all_by_name";

/// Replace `UPDATE ALL BY NAME` / `INSERT ALL BY NAME` with a marker the parser
/// accepts, so the statement can be parsed at all.
///
/// The scan is quote- and comment-aware, and only rewrites an `ALL BY NAME` run
/// whose preceding keyword is `UPDATE` or `INSERT`, so `SELECT … UNION ALL BY
/// NAME …` (which is ordinary query syntax) is left alone.
pub fn rewrite_all_by_name(sql: &str) -> Option<String> {
    let words = keyword_tokens(sql);
    let mut replacements = Vec::new();
    for window in words.windows(4) {
        let [
            (_, _, previous),
            (all_start, _, all),
            (_, _, by),
            (_, name_end, name),
        ] = window
        else {
            continue;
        };
        if all != "ALL" || by != "BY" || name != "NAME" {
            continue;
        }
        let replacement = match previous.as_str() {
            "UPDATE" => format!("SET \"{ALL_BY_NAME}\" = TRUE"),
            "INSERT" => format!("(\"{ALL_BY_NAME}\") VALUES (TRUE)"),
            _ => continue,
        };
        replacements.push((*all_start, *name_end, replacement));
    }
    if replacements.is_empty() {
        return None;
    }
    let mut output = String::with_capacity(sql.len() + 32);
    let mut cursor = 0;
    for (start, end, replacement) in replacements {
        output.push_str(&sql[cursor..start]);
        output.push_str(&replacement);
        cursor = end;
    }
    output.push_str(&sql[cursor..]);
    Some(output)
}

/// Word tokens of `sql` with their byte ranges, skipping strings, quoted
/// identifiers and comments.
fn keyword_tokens(sql: &str) -> Vec<(usize, usize, String)> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'\'' | b'"' => {
                let quote = bytes[index];
                index += 1;
                while index < bytes.len() {
                    if bytes[index] == b'\\' {
                        index += 2;
                        continue;
                    }
                    if bytes[index] == quote {
                        if bytes.get(index + 1) == Some(&quote) {
                            index += 2;
                            continue;
                        }
                        index += 1;
                        break;
                    }
                    index += 1;
                }
            }
            b'-' if bytes.get(index + 1) == Some(&b'-') => {
                while index < bytes.len() && bytes[index] != b'\n' {
                    index += 1;
                }
            }
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                index += 2;
                while index + 1 < bytes.len() && !(bytes[index] == b'*' && bytes[index + 1] == b'/')
                {
                    index += 1;
                }
                index = (index + 2).min(bytes.len());
            }
            b'$' if bytes.get(index + 1) == Some(&b'$') => {
                index += 2;
                while index + 1 < bytes.len() && !(bytes[index] == b'$' && bytes[index + 1] == b'$')
                {
                    index += 1;
                }
                index = (index + 2).min(bytes.len());
            }
            byte if byte.is_ascii_alphabetic() || byte == b'_' => {
                let start = index;
                while index < bytes.len()
                    && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
                {
                    index += 1;
                }
                tokens.push((start, index, sql[start..index].to_ascii_uppercase()));
            }
            _ => index += 1,
        }
    }
    tokens
}

struct Target {
    name: ObjectName,
    reference: String,
    columns: Vec<DeclaredColumn>,
    /// Planner-visible column names (storage keys), in declared order.
    visible: Vec<String>,
    /// `(hidden offset name, TIMESTAMP_TZ column)` in planner order.
    hidden: Vec<(String, String)>,
    schema: SchemaRef,
    database: String,
    schema_name: String,
    table: String,
}

impl Target {
    async fn resolve(
        engine: &Engine,
        session: &Session,
        factor: &TableFactor,
    ) -> Result<Self, EmulatorError> {
        let TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_hints,
        } = factor
        else {
            return Err(unsupported("MERGE INTO requires a target table"));
        };
        if args.is_some()
            || !with_hints.is_empty()
            || version.is_some()
            || *with_ordinality
            || !partitions.is_empty()
            || json_path.is_some()
            || sample.is_some()
            || !index_hints.is_empty()
        {
            return Err(unsupported("target table modifiers are not supported"));
        }
        if alias
            .as_ref()
            .is_some_and(|alias| !alias.columns.is_empty())
        {
            return Err(unsupported("a target alias cannot rename its columns"));
        }
        let (database, schema_name, table) = resolve_table_name(name, session)?;
        let Some(provider) = engine
            .lookup_table_provider(session, &database, &schema_name, &table)
            .await
        else {
            // A view is not a `TableProvider` here, so say so instead of the
            // generic "object does not exist".
            if engine
                .catalog()
                .view_definition(&database, &schema_name, &table)
                .await
                .is_some()
            {
                return Err(unsupported("MERGE INTO cannot target a view"));
            }
            return Err(EmulatorError::Sql(format!("Object does not exist: {name}")));
        };
        let Some(table_provider) = downcast_table(&provider) else {
            return Err(unsupported("the target must be a table"));
        };
        let columns = table_provider.columns().to_vec();
        let visible = columns
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        let hidden = columns
            .iter()
            .filter(|column| matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }))
            .map(|column| (column.hidden_offset_name(), column.name.clone()))
            .collect::<Vec<_>>();
        let reference = alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| last_ident_key(name));
        Ok(Self {
            name: name.clone(),
            reference,
            columns,
            visible,
            hidden,
            schema: datafusion::datasource::TableProvider::schema(table_provider),
            database,
            schema_name,
            table,
        })
    }

    /// Every column the planner sees, in the order the table provider's schema
    /// hands them to `INSERT`: the visible ones, then the hidden offsets.
    fn planner(&self) -> Vec<String> {
        let mut names = self.visible.clone();
        names.extend(self.hidden.iter().map(|(hidden, _)| hidden.clone()));
        names
    }

    fn column(&self, name: &str) -> Option<&DeclaredColumn> {
        self.columns.iter().find(|column| column.name == name)
    }

    /// `CAST(value AS <declared type>)`, plus the length check a `VARCHAR(n)`
    /// assignment needs.
    ///
    /// Snowflake raises error 100078 instead of truncating when an assigned
    /// string does not fit; the insert path's length guard only runs for `INSERT`
    /// statements, and a merge writes through `INSERT OVERWRITE`, so the guard is
    /// applied to the value here.
    fn typed(&self, index: usize, value: &str) -> String {
        let column = &self.columns[index];
        let sql_type = column.snowflake_type.sql_type();
        match &column.snowflake_type {
            SnowflakeType::TimestampTz { .. }
            | SnowflakeType::Binary { .. }
            | SnowflakeType::Geography
            | SnowflakeType::Geometry => value.to_string(),
            SnowflakeType::Text {
                length: Some(length),
            } if *length < crate::model::types::DEFAULT_VARCHAR_LENGTH => {
                format!("sf_str_check_length(CAST({value} AS {sql_type}), {length})")
            }
            _ => format!("CAST({value} AS {sql_type})"),
        }
    }

    /// One `CASE` arm's value for `index`.
    ///
    /// The arms are combined into a `CASE` whose other side is the target column
    /// itself, and the planner coerces a text arm to the column's type before the
    /// statement's own cast sees it — which for `TIMESTAMP_NTZ` applies the
    /// written offset instead of dropping it. Casting the arm here keeps the
    /// conversion `rewrite_insert_ntz` gives the `INSERT`/`UPDATE` paths.
    fn arm_value(&self, index: usize, value: &str) -> String {
        match &self.columns[index].snowflake_type {
            SnowflakeType::TimestampNtz { .. } => self.typed(index, value),
            _ => value.to_string(),
        }
    }

    fn tz_column_for(&self, hidden: &str) -> Option<&str> {
        self.hidden
            .iter()
            .find(|(name, _)| name == hidden)
            .map(|(_, column)| column.as_str())
    }
}

fn downcast_table(
    provider: &Arc<dyn datafusion::datasource::TableProvider>,
) -> Option<&SnowflakeTable> {
    (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
}

struct Source {
    reference: String,
    columns: Vec<String>,
    tz: TzContext,
}

pub async fn execute(
    engine: &Engine,
    session: &mut Session,
    merge: &Merge,
    request: &ExecuteRequest<'_>,
) -> Result<QueryResult, EmulatorError> {
    if merge.output.is_some() {
        return Err(unsupported("an OUTPUT clause is not supported"));
    }
    if !merge.optimizer_hints.is_empty() {
        return Err(unsupported("optimizer hints are not supported"));
    }

    // A merge is evaluated as a query that repeats some written expressions, so
    // parametrised values are inlined before anything is generated; see
    // `insert_rewrite::inline_merge_bindings`.
    let decoded = decode_bindings(request.bindings)?;
    let mut merge = merge.clone();
    let number_of_binds = match &decoded {
        DecodedBindings::Batch(_) => {
            return Err(unsupported(
                "executemany-style (`Batch`) bind parameters are not supported",
            ));
        }
        _ => super::insert_rewrite::inline_merge_bindings(&mut merge, &decoded)?,
    };
    let unbind = ExecuteRequest {
        sql: "",
        bindings: None,
        describe_only: request.describe_only,
        multi_statement_count: request.multi_statement_count,
        timezone: request.timezone.clone(),
    };
    let request = &unbind;
    let merge = &merge;

    let target = Box::pin(Target::resolve(engine, session, &merge.table)).await?;
    let source = Box::pin(resolve_source(engine, session, &merge.source)).await?;
    // Written values obey the same coercion an `INSERT`/`UPDATE` does, so a JSON
    // path read assigned to a typed column is converted before the assembly query
    // wraps it in the target type's cast.
    let statement = Statement::Merge(merge.clone());
    let (mut json, _) = engine.column_context(session, &statement).await;
    engine
        .resolve_statement_relations(session, &statement, &mut json)
        .await;
    let date_time = super::dt_rewrite::DtContext::from_session(session);
    let (matched, inserted) = normalize(merge, &target, &source, &json, &date_time)?;

    let suffix = Uuid::new_v4().simple().to_string();
    let tag = &suffix[..8];
    let rid = format!("__merge_{tag}_rid");
    let action = format!("__merge_{tag}_action");
    let order = format!("__merge_{tag}_order");
    let conflict_column = format!("__merge_{tag}_conflict");
    let present = format!("__merge_{tag}_present");
    let rank = format!("__merge_{tag}_rank");
    let conflict = format!("__merge_{tag}_conflict_inner");
    let pick = crate::model::ident::quoted_sql(&format!("__merge_{tag}_pick"));
    let joined = crate::model::ident::quoted_sql(&format!("__merge_{tag}_joined"));
    let union = crate::model::ident::quoted_sql(&format!("__merge_{tag}_union"));

    let planner = target.planner();
    let target_name = target.name.to_string();
    let target_key = crate::model::ident::quoted_sql(&target.reference);
    let source_key = crate::model::ident::quoted_sql(&source.reference);

    // The `TIMESTAMP_TZ` session offset stands in for a value whose own offset
    // cannot be read from the SQL, which is what `INSERT … VALUES` does.
    let dt = dt_context(session);
    let fallback_offset = session_offset(session);

    // ---- target snapshot ---------------------------------------------------
    //
    // Read once, in planner column order, with a synthetic row identity so a
    // row matched by several source rows can be told apart.
    let snapshot_columns = planner
        .iter()
        .map(|column| crate::model::ident::quoted_sql(column))
        .collect::<Vec<_>>()
        .join(", ");
    let target_snapshot = format!(
        "(SELECT CAST(ROW_NUMBER() OVER () AS BIGINT) - 1 AS {}, {snapshot_columns} \
         FROM {target_name}) AS {target_key}",
        quoted_sql(&rid)
    );

    // ---- source snapshot ---------------------------------------------------
    //
    // Read once as well. The marker column makes "this join row has a source
    // row" decidable even when the source row is all NULLs, which the
    // null-extended `ON` predicate alone cannot tell.
    let source_snapshot = format!(
        "(SELECT *, TRUE AS {} FROM {}) AS {source_key}",
        quoted_sql(&present),
        str_lex::render(&merge.source.clone())
    );

    let on = str_lex::render(&merge.on.clone());

    // ---- which clause wins -------------------------------------------------
    //
    // A join row with no source row is never "matched"; otherwise the first
    // clause whose predicate is true decides.
    let mut action_arms = String::new();
    for clause in &matched {
        let predicate = predicate(clause.predicate.as_ref());
        let code = match clause.action {
            MatchedAction::Update(_) => 1,
            MatchedAction::Delete => 2,
        };
        action_arms.push_str(&format!(" WHEN {predicate} THEN {code}"));
    }
    let action_expr = format!(
        "CASE WHEN {source_key}.{} IS NULL THEN 0{action_arms} ELSE 0 END",
        quoted_sql(&present)
    );

    // ---- the new value of every target column ------------------------------
    //
    // Only `UPDATE` clauses contribute; a clause that does not set a column
    // leaves the target's value in place, and so does a join row that matches no
    // clause at all. A hidden offset follows the `TIMESTAMP_TZ` column it
    // belongs to and is recomputed only when that column is assigned.
    let updates = matched
        .iter()
        .filter_map(|clause| match &clause.action {
            MatchedAction::Update(assignments) => Some((clause.predicate.as_ref(), assignments)),
            MatchedAction::Delete => None,
        })
        .collect::<Vec<_>>();
    let mut value_items = Vec::with_capacity(planner.len());
    for (index, column) in planner.iter().enumerate() {
        let current = format!("{target_key}.{}", quote(column));
        // A target row with no source row is never rewritten, even when a
        // clause would apply to the null-extended row.
        let mut arms = format!(
            " WHEN {source_key}.{} IS NULL THEN ({current})",
            quoted_sql(&present)
        );
        for (clause_predicate, assignments) in &updates {
            let value = if index < target.visible.len() {
                // An arm that assigns nothing keeps the column as it is, which
                // needs no conversion.
                let assigned = assignments
                    .iter()
                    .find(|(assigned, _)| assigned == column)
                    .map(|(_, value)| target.arm_value(index, &str_lex::render(&(*value).clone())));
                assigned.unwrap_or_else(|| current.clone())
            } else {
                let owner = target
                    .tz_column_for(column)
                    .expect("a hidden column belongs to a TIMESTAMP_TZ column");
                match assignments
                    .iter()
                    .find(|(assigned, _)| assigned == owner)
                    .map(|(_, value)| value)
                {
                    Some(value) => offset_expression(value, &source, &target, &dt, fallback_offset),
                    None => current.clone(),
                }
            };
            arms.push_str(&format!(
                " WHEN {} THEN ({value})",
                predicate(*clause_predicate)
            ));
        }
        let value = format!("CASE{arms} ELSE ({current}) END");
        let value = if index < target.visible.len() {
            target.typed(index, &value)
        } else {
            value
        };
        value_items.push(format!("{value} AS {}", quoted_sql(&format!("v{index}"))));
    }

    let joined_sql = format!(
        "SELECT {target_key}.{} AS {}, {action_expr} AS {}, {} \
         FROM {target_snapshot} LEFT JOIN {source_snapshot} ON {on}",
        quoted_sql(&rid),
        quoted_sql(&rid),
        quoted_sql(&action),
        value_items.join(", "),
    );

    // One row per target row: keep the join row that triggers an action (the
    // highest code), and remember whether several source rows wanted to change
    // this target row.
    let picked_values = planner
        .iter()
        .enumerate()
        .map(|(index, _)| {
            format!(
                "{} AS {}",
                quoted_sql(&format!("v{index}")),
                quoted_sql(&format!("c{index}"))
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let matched_branch = format!(
        "SELECT {action_key} AS {action_key}, {rid_key} AS {order_key}, \
                {conflict_key} AS {conflict_out}, {picked_values} \
         FROM (SELECT *, \
                      ROW_NUMBER() OVER (PARTITION BY {rid_key} ORDER BY {action_key} DESC) \
                          AS {rank}, \
                      CASE WHEN SUM(CASE WHEN {action_key} = 1 THEN 1 ELSE 0 END) \
                                    OVER (PARTITION BY {rid_key}) >= 1 \
                            AND SUM(CASE WHEN {action_key} > 0 THEN 1 ELSE 0 END) \
                                    OVER (PARTITION BY {rid_key}) > 1 \
                           THEN TRUE ELSE FALSE END AS {conflict} \
               FROM ({joined_sql}) AS {joined}) AS {pick} \
         WHERE {rank} = 1",
        action_key = quoted_sql(&action),
        rid_key = quoted_sql(&rid),
        order_key = quoted_sql(&order),
        conflict_key = quoted_sql(&conflict),
        conflict_out = quoted_sql(&conflict_column),
    );

    let mut branches = vec![matched_branch];
    for (index, clause) in inserted.iter().enumerate() {
        branches.push(
            Box::pin(insert_branch(
                engine,
                session,
                request,
                &target,
                &source,
                clause,
                &inserted[..index],
                &planner,
                &action,
                &order,
                &conflict_column,
                &on,
                &source_snapshot,
                &fallback_offset,
                &dt,
                tag,
                index,
            ))
            .await?,
        );
    }

    // Target rows keep their original order; inserted rows follow them.
    let union_sql = format!(
        "SELECT * FROM ({}) AS {union} ORDER BY {}",
        branches.join(" UNION ALL "),
        quoted_sql(&order)
    );
    tracing::debug!("MERGE assembly query: {union_sql}");
    let mut statement = parse_statement(&union_sql)?;
    // The statement was built after the outer parse, so the context-free numeric
    // rewrites have not run on it yet.
    super::num_rewrite::rewrite_statement(&mut statement)?;
    let result =
        Box::pin(engine.execute_query(session, &statement, StatementKind::Select, request)).await?;

    if has_conflict(&result, &conflict_column) && session.error_on_nondeterministic_merge {
        return Err(EmulatorError::Sql(
            "MERGE is nondeterministic: a target row is matched by more than one \
             source row that would update or delete it. ERROR_ON_NONDETERMINISTIC_MERGE \
             is on by default; group the source so each target row matches at most one row"
                .to_string(),
        ));
    }
    let (inserted_rows, updated_rows, deleted_rows) = counts(&result, &action)?;

    Box::pin(write_back(
        engine,
        session,
        &target,
        &planner,
        &action,
        &result.batches,
        request,
    ))
    .await?;

    let mut result = QueryResult::dml(
        Uuid::new_v4().to_string(),
        StatementKind::Merge,
        vec![inserted_rows, updated_rows, deleted_rows],
    );
    result.number_of_binds = number_of_binds;
    Ok(result)
}

fn predicate(predicate: Option<&Expr>) -> String {
    predicate
        .map(|predicate| format!("({})", str_lex::render(&predicate.clone())))
        .unwrap_or_else(|| "TRUE".to_string())
}

/// Whether the plan flagged a nondeterministic merge.
fn has_conflict(result: &QueryResult, column: &str) -> bool {
    for batch in &result.batches {
        let Some(values) = batch
            .column_by_name(column)
            .and_then(|column| column.as_any().downcast_ref::<BooleanArray>())
        else {
            continue;
        };
        if values.iter().any(|value| value == Some(true)) {
            return true;
        }
    }
    false
}

/// The action code column, as `Int64`.
///
/// The code is an internal marker, but it travels through the user-visible SQL
/// layer, where a literal projection is typed as Snowflake's `NUMBER(p,0)` (a
/// decimal). Reading it through a cast keeps the marker readable however the
/// plan represents it.
fn action_codes(batch: &RecordBatch, action: &str) -> Option<Int64Array> {
    let column = batch.column_by_name(action)?;
    if matches!(column.data_type(), DataType::Int64) {
        return column.as_any().downcast_ref::<Int64Array>().cloned();
    }
    let casted = datafusion::arrow::compute::cast(column, &DataType::Int64).ok()?;
    casted.as_any().downcast_ref::<Int64Array>().cloned()
}

fn counts(result: &QueryResult, action: &str) -> Result<(u64, u64, u64), EmulatorError> {
    let mut inserted = 0u64;
    let mut updated = 0u64;
    let mut deleted = 0u64;
    for batch in &result.batches {
        let Some(values) = action_codes(batch, action) else {
            return Err(unsupported("the action column is missing from the plan"));
        };
        for value in values.iter().flatten() {
            match value {
                1 => updated += 1,
                2 => deleted += 1,
                3 => inserted += 1,
                _ => {}
            }
        }
    }
    Ok((inserted, updated, deleted))
}

/// Replace the table's contents with the merge result.
///
/// The rows are handed to `INSERT OVERWRITE` through an in-memory table so the
/// existing insert path does the writing: it maps the planner columns onto the
/// storage schema (including the hidden offsets), enforces `NOT NULL` and
/// `CHECK`, and commits one Delta version.
async fn write_back(
    engine: &Engine,
    session: &mut Session,
    target: &Target,
    planner: &[String],
    action: &str,
    batches: &[RecordBatch],
    request: &ExecuteRequest<'_>,
) -> Result<(), EmulatorError> {
    let mut written = Vec::new();
    for batch in batches {
        let Some(values) = action_codes(batch, action) else {
            return Err(unsupported("the action column is missing from the plan"));
        };
        // `WHEN MATCHED … THEN DELETE` rows are dropped here; everything else is
        // the table's new contents.
        let keep = BooleanArray::from(
            values
                .iter()
                .map(|value| Some(value.unwrap_or(0) != 2))
                .collect::<Vec<_>>(),
        );
        let kept = filter_record_batch(batch, &keep)?;
        // Layout: action, order, conflict, then one column per planner column.
        if kept.num_columns() < 3 + planner.len() {
            return Err(unsupported(
                "the merge result does not line up with the table",
            ));
        }
        // The batches are rebuilt on the table's own planner schema so the
        // `INSERT` below maps them without any further coercion (and so `CHECK`
        // expressions see the column names they expect).
        let mut arrays = Vec::with_capacity(planner.len());
        for (index, field) in target.schema.fields().iter().enumerate() {
            let array = kept.column(3 + index);
            arrays.push(if array.data_type() == field.data_type() {
                Arc::clone(array)
            } else {
                datafusion::arrow::compute::cast(array, field.data_type())?
            });
        }
        written.push(RecordBatch::try_new(Arc::clone(&target.schema), arrays)?);
    }
    let written = if written.is_empty() {
        Vec::new()
    } else {
        vec![concat_batches(
            &target.schema,
            written.iter().collect::<Vec<_>>(),
        )?]
    };
    let table = MemTable::try_new(Arc::clone(&target.schema), vec![written])
        .map_err(|error| EmulatorError::Sql(error.to_string()))?;
    let temporary = format!("__sf_merge_tmp_{}", Uuid::new_v4().simple());
    session
        .context
        .register_table(temporary.as_str(), Arc::new(table))
        .map_err(|error| EmulatorError::Sql(error.to_string()))?;
    let statement = parse_statement(&format!(
        "INSERT OVERWRITE INTO {} SELECT * FROM {}",
        target.name,
        quoted_sql(&temporary)
    ));
    let outcome = match statement {
        Ok(statement) => {
            Box::pin(engine.execute_query(session, &statement, StatementKind::Insert, request))
                .await
        }
        Err(error) => Err(error),
    };
    let _ = session.context.deregister_table(temporary.as_str());
    outcome.map(|_| ())
}

/// One `WHEN NOT MATCHED … THEN INSERT` clause: the source rows with no match,
/// carrying the clause's values and, for the columns it omits, their defaults.
#[allow(
    clippy::too_many_arguments,
    reason = "the arguments are the statement context the caller already holds; bundling them would only move the unpacking"
)]
async fn insert_branch(
    engine: &Engine,
    session: &mut Session,
    request: &ExecuteRequest<'_>,
    target: &Target,
    source: &Source,
    clause: &InsertClause,
    earlier: &[InsertClause],
    planner: &[String],
    action: &str,
    order: &str,
    conflict: &str,
    on: &str,
    source_snapshot: &str,
    fallback_offset: &i32,
    dt: &super::dt_rewrite::DtContext,
    tag: &str,
    index: usize,
) -> Result<String, EmulatorError> {
    let mut conditions = String::new();
    for clause in earlier {
        conditions.push_str(&format!(
            "\n      AND NOT (COALESCE({}, FALSE))",
            predicate(clause.predicate.as_ref())
        ));
    }
    let target_key = crate::model::ident::quoted_sql(&target.reference);
    let target_name = target.name.to_string();
    let mut values = Vec::with_capacity(planner.len());
    for (position, column) in planner.iter().enumerate() {
        let value = if position < target.visible.len() {
            let value = match clause
                .values
                .iter()
                .find(|(assigned, _)| assigned == column)
                .map(|(_, value)| value)
            {
                Some(value) => str_lex::render(&(*value).clone()),
                None => {
                    omitted_value(
                        engine,
                        session,
                        request,
                        target,
                        column,
                        &conditions,
                        on,
                        source_snapshot,
                    )
                    .await?
                }
            };
            target.typed(position, &value)
        } else {
            let owner = target
                .tz_column_for(column)
                .expect("a hidden column belongs to a TIMESTAMP_TZ column");
            match clause
                .values
                .iter()
                .find(|(assigned, _)| assigned == owner)
                .map(|(_, value)| value)
            {
                Some(value) => offset_expression(value, source, target, dt, *fallback_offset),
                None => fallback_offset.to_string(),
            }
        };
        values.push(format!(
            "{value} AS {}",
            quoted_sql(&format!("v{position}"))
        ));
    }
    let body = format!(
        "SELECT {} FROM {source_snapshot} WHERE NOT EXISTS \
         (SELECT 1 FROM {target_name} AS {target_key} WHERE {on})\n{}",
        values.join(", "),
        conditions_for_clause(clause, &conditions)
    );
    let alias = crate::model::ident::quoted_sql(&format!("__merge_{tag}_body_{index}"));
    Ok(format!(
        "SELECT 3 AS {action_key}, CAST(ROW_NUMBER() OVER () AS BIGINT) + 1000000000 AS \
         {order_key}, FALSE AS {conflict_key}, {selected} FROM ({body}) AS {alias}",
        action_key = quoted_sql(action),
        order_key = quoted_sql(order),
        conflict_key = quoted_sql(conflict),
        selected = (0..planner.len())
            .map(|position| format!(
                "{} AS {}",
                quoted_sql(&format!("v{position}")),
                quoted_sql(&format!("c{position}"))
            ))
            .collect::<Vec<_>>()
            .join(", "),
    ))
}

fn conditions_for_clause(clause: &InsertClause, earlier: &str) -> String {
    format!(
        "  AND COALESCE({}, FALSE){earlier}",
        predicate(clause.predicate.as_ref())
    )
}

/// The value of a column the `INSERT` clause does not list: its declared
/// default, the next `AUTOINCREMENT` value, or `NULL`.
async fn omitted_value(
    engine: &Engine,
    session: &mut Session,
    request: &ExecuteRequest<'_>,
    target: &Target,
    column: &str,
    conditions: &str,
    on: &str,
    source_snapshot: &str,
) -> Result<String, EmulatorError> {
    let Some(declared) = target.column(column) else {
        return Ok("NULL".to_string());
    };
    if let Some(default) = &declared.default_sql {
        let expression = Parser::new(&SnowflakeDialect {})
            .try_with_sql(default)
            .and_then(|mut parser| parser.parse_expr())
            .map_err(|error| {
                EmulatorError::Unsupported(format!(
                    "column '{}' has a DEFAULT that the emulator cannot evaluate: {error}",
                    declared.name
                ))
            })?;
        return Ok(expression.to_string());
    }
    let Some(identity) = &declared.identity else {
        return Ok("NULL".to_string());
    };
    let target_key = crate::model::ident::quoted_sql(&target.reference);
    let count_sql = format!(
        "SELECT 1 FROM {source_snapshot} WHERE NOT EXISTS \
         (SELECT 1 FROM {} AS {target_key} WHERE {on})\n{conditions}",
        target.name
    );
    let rows = engine
        .count_query_rows(session, request, &count_sql)
        .await?;
    let first = engine
        .reserve_identity_block(
            session,
            request,
            &target.database,
            &target.schema_name,
            &target.table,
            declared,
            identity,
            rows.max(1),
        )
        .await?;
    Ok(format!(
        "{first} + {} * (CAST(ROW_NUMBER() OVER () AS BIGINT) - 1)",
        identity.step
    ))
}

#[derive(Clone)]
enum MatchedAction {
    Update(Vec<(String, Expr)>),
    Delete,
}

#[derive(Clone)]
struct MatchedClause {
    predicate: Option<Expr>,
    action: MatchedAction,
}

#[derive(Clone)]
struct InsertClause {
    predicate: Option<Expr>,
    /// `(target visible column, value expression)` pairs, in the order the
    /// clause lists them.
    values: Vec<(String, Expr)>,
}

fn parse_statement(sql: &str) -> Result<Statement, EmulatorError> {
    let mut statements =
        Parser::parse_sql(&SnowflakeDialect {}, &super::str_lex::escape_quoted(sql)).map_err(
            |error| {
                EmulatorError::Sql(format!(
                    "MERGE could not be planned: generated SQL did not parse: {error}\nSQL: {sql}"
                ))
            },
        )?;
    if statements.len() != 1 {
        return Err(unsupported("generated SQL was not a single statement"));
    }
    Ok(statements.remove(0))
}

fn unsupported(message: impl Into<String>) -> EmulatorError {
    EmulatorError::Unsupported(format!("MERGE: {}", message.into()))
}

fn session_offset(session: &Session) -> i32 {
    use chrono::Offset;
    let zone = session
        .timezone
        .parse::<chrono_tz::Tz>()
        .unwrap_or(chrono_tz::UTC);
    chrono::Utc::now()
        .with_timezone(&zone)
        .offset()
        .fix()
        .local_minus_utc()
        / 60
}

/// The hidden offset that belongs with a `TIMESTAMP_TZ` value.
///
/// A value that carries its own offset (a `TIMESTAMP_TZ` column, an
/// offset-bearing literal, a conversion to `TIMESTAMP_TZ`) provides it; anything
/// else falls back to the session's current offset, the way `INSERT … VALUES`
/// does for a value it cannot read an offset from.
fn offset_expression(
    value: &Expr,
    source: &Source,
    target: &Target,
    dt: &super::dt_rewrite::DtContext,
    fallback: i32,
) -> String {
    let target_context = target_context(source, target);
    for context in [&source.tz, &target_context] {
        if let Some(offset) = super::tz_rewrite::value_offset(context, value, dt) {
            return offset.to_string();
        }
    }
    fallback.to_string()
}

fn target_context(source: &Source, target: &Target) -> TzContext {
    let mut context = source.tz.clone();
    context.table_key = target.reference.clone();
    context.table_name = target.table.clone();
    context.tz_columns = target
        .hidden
        .iter()
        .map(|(_, column)| column.clone())
        .collect();
    context.visible_columns = Vec::new();
    context
}

async fn resolve_source(
    engine: &Engine,
    session: &Session,
    factor: &TableFactor,
) -> Result<Source, EmulatorError> {
    let reference = source_reference(factor)?;
    let columns = Box::pin(relation_columns(engine, session, factor)).await?;
    let mut context = tz_context(session);
    context.table_key = reference.clone();
    if let TableFactor::Table { name, .. } = factor
        && let Ok((database, schema, table)) = resolve_table_name(name, session)
    {
        context.table_name = table.clone();
        if let Some(provider) = engine
            .lookup_table_provider(session, &database, &schema, &table)
            .await
            && let Some(provider) = downcast_table(&provider)
        {
            context.tz_columns = provider
                .columns()
                .iter()
                .filter(|column| matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }))
                .map(|column| column.name.clone())
                .collect();
        }
    }
    Ok(Source {
        reference,
        columns,
        tz: context,
    })
}

fn source_reference(factor: &TableFactor) -> Result<String, EmulatorError> {
    match factor {
        TableFactor::Table { name, alias, .. } => Ok(alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| last_ident_key(name))),
        TableFactor::Derived { alias, .. } | TableFactor::TableFunction { alias, .. } => alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .ok_or_else(|| unsupported("the USING source needs an alias")),
        _ => Err(unsupported(
            "the USING source must be a table, a subquery or a table function",
        )),
    }
}

/// Column names the source relation produces.
async fn relation_columns(
    engine: &Engine,
    session: &Session,
    factor: &TableFactor,
) -> Result<Vec<String>, EmulatorError> {
    if let TableFactor::Table { name, .. } = factor
        && let Ok((database, schema, table)) = resolve_table_name(name, session)
        && let Some(provider) = engine
            .lookup_table_provider(session, &database, &schema, &table)
            .await
    {
        if let Some(provider) = downcast_table(&provider) {
            return Ok(provider
                .columns()
                .iter()
                .map(|column| column.name.clone())
                .collect());
        }
        return Ok(provider
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect());
    }
    // A derived source: plan it (without running it) so its columns come from
    // the subquery's own projection.
    let sql = format!("SELECT * FROM {factor}");
    let (sql, _, _) = engine.rewrite_statement_sql(session, &sql, None).await?;
    let frame = session
        .context
        .sql(&sql)
        .await
        .map_err(|error| EmulatorError::Sql(error.to_string()))?;
    Ok(frame
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect())
}

/// Turn the statement's clauses into the ordered lists the generated query
/// iterates, expanding `ALL BY NAME` and rejecting what Snowflake rejects.
fn normalize(
    merge: &Merge,
    target: &Target,
    source: &Source,
    json: &super::json_rewrite::JsonContext,
    date_time: &super::dt_rewrite::DtContext,
) -> Result<(Vec<MatchedClause>, Vec<InsertClause>), EmulatorError> {
    let mut matched = Vec::new();
    let mut inserted = Vec::new();
    let mut matched_unconditional = false;
    let mut not_matched_unconditional = false;
    for clause in &merge.clauses {
        match clause.clause_kind {
            MergeClauseKind::Matched => {
                if matched_unconditional {
                    return Err(EmulatorError::Sql(
                        "MERGE has an unreachable WHEN MATCHED clause: a clause without \
                         AND must be the last one of its type"
                            .to_string(),
                    ));
                }
                matched_unconditional = clause.predicate.is_none();
                let action = match &clause.action {
                    MergeAction::Update(update) => {
                        if update.update_predicate.is_some() || update.delete_predicate.is_some() {
                            return Err(unsupported(
                                "UPDATE … WHERE and DELETE WHERE are not supported in a merge \
                                 clause",
                            ));
                        }
                        MatchedAction::Update(convert_values(
                            assignments(
                                &update.assignments,
                                target,
                                &source.columns,
                                &source.reference,
                            )?,
                            target,
                            json,
                            date_time,
                        )?)
                    }
                    MergeAction::Delete { .. } => MatchedAction::Delete,
                    MergeAction::Insert(_) => {
                        return Err(unsupported(
                            "INSERT is not allowed in a WHEN MATCHED clause",
                        ));
                    }
                };
                matched.push(MatchedClause {
                    predicate: clause.predicate.clone(),
                    action,
                });
            }
            MergeClauseKind::NotMatched => {
                if not_matched_unconditional {
                    return Err(EmulatorError::Sql(
                        "MERGE has an unreachable WHEN NOT MATCHED clause: a clause without \
                         AND must be the last one of its type"
                            .to_string(),
                    ));
                }
                not_matched_unconditional = clause.predicate.is_none();
                let MergeAction::Insert(insert) = &clause.action else {
                    return Err(unsupported(
                        "only INSERT is allowed in a WHEN NOT MATCHED clause",
                    ));
                };
                if insert.insert_predicate.is_some() {
                    return Err(unsupported(
                        "a WHERE clause on a merge INSERT is not supported",
                    ));
                }
                let MergeInsertKind::Values(values) = &insert.kind else {
                    return Err(unsupported("INSERT ROW is not supported"));
                };
                if values.rows.len() != 1 {
                    return Err(unsupported(
                        "a merge INSERT takes one VALUES row per source row",
                    ));
                }
                let row = &values.rows[0].content;
                let values = convert_values(
                    insert_values(
                        insert.columns.as_slice(),
                        row,
                        target,
                        &source.columns,
                        &source.reference,
                    )?,
                    target,
                    json,
                    date_time,
                )?;
                inserted.push(InsertClause {
                    predicate: clause.predicate.clone(),
                    values,
                });
            }
            MergeClauseKind::NotMatchedByTarget | MergeClauseKind::NotMatchedBySource => {
                return Err(unsupported(
                    "MATCHED BY TARGET / MATCHED BY SOURCE clauses are not Snowflake syntax",
                ));
            }
        }
    }
    if matched.is_empty() && inserted.is_empty() {
        return Err(EmulatorError::Sql(
            "MERGE INTO requires at least one WHEN clause".to_string(),
        ));
    }
    Ok((matched, inserted))
}

fn assignment_target_last(target: &AssignmentTarget) -> String {
    match target {
        AssignmentTarget::ColumnName(name) => last_ident_key(name).to_lowercase(),
        AssignmentTarget::Tuple(names) => names
            .iter()
            .map(last_ident_key)
            .collect::<Vec<_>>()
            .join(","),
    }
}

/// `rewrite_all_by_name` installs the marker as `SET "<marker>" = TRUE`, so the
/// value of the generated assignment is the boolean literal.
fn is_all_by_name_value(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Value(value)
            if matches!(value.value, datafusion::sql::sqlparser::ast::Value::Boolean(true))
    )
}

fn assignments(
    assignments: &[datafusion::sql::sqlparser::ast::Assignment],
    target: &Target,
    source_columns: &[String],
    source_reference: &str,
) -> Result<Vec<(String, Expr)>, EmulatorError> {
    if assignments.len() == 1
        && assignment_target_last(&assignments[0].target) == ALL_BY_NAME
        && is_all_by_name_value(&assignments[0].value)
    {
        check_all_by_name(target, source_columns)?;
        return Ok(target
            .visible
            .iter()
            .map(|column| {
                (
                    column.clone(),
                    Expr::CompoundIdentifier(vec![quote(source_reference), quote(column)]),
                )
            })
            .collect());
    }
    let mut pairs = Vec::with_capacity(assignments.len());
    for assignment in assignments {
        let name = assignment_target_last(&assignment.target).to_lowercase();
        if target.column(&name).is_none() {
            return Err(EmulatorError::Sql(format!(
                "MERGE target has no column named '{}'",
                assignment_target_last(&assignment.target)
            )));
        }
        if pairs.iter().any(|(existing, _)| *existing == name) {
            return Err(EmulatorError::Sql(format!(
                "MERGE sets column '{}' more than once",
                assignment_target_last(&assignment.target)
            )));
        }
        pairs.push((name, assignment.value.clone()));
    }
    Ok(pairs)
}

fn insert_values(
    columns: &[ObjectName],
    row: &[Expr],
    target: &Target,
    source_columns: &[String],
    source_reference: &str,
) -> Result<Vec<(String, Expr)>, EmulatorError> {
    if columns.len() == 1
        && last_ident_key(&columns[0]) == ALL_BY_NAME
        && row.len() == 1
        && is_all_by_name_value(&row[0])
    {
        check_all_by_name(target, source_columns)?;
        return Ok(target
            .visible
            .iter()
            .map(|column| {
                (
                    column.clone(),
                    Expr::CompoundIdentifier(vec![quote(source_reference), quote(column)]),
                )
            })
            .collect());
    }
    let names = if columns.is_empty() {
        target.visible.clone()
    } else {
        columns
            .iter()
            .map(|name| last_ident_key(name).to_lowercase())
            .collect::<Vec<_>>()
    };
    if names.len() != row.len() {
        return Err(EmulatorError::Sql(format!(
            "MERGE INSERT lists {} columns but provides {} values",
            names.len(),
            row.len()
        )));
    }
    let mut values = Vec::with_capacity(names.len());
    for (name, value) in names.into_iter().zip(row.iter()) {
        if !target.visible.contains(&name) {
            return Err(EmulatorError::Sql(format!(
                "MERGE target has no column named '{name}'"
            )));
        }
        if values.iter().any(|(existing, _)| *existing == name) {
            return Err(EmulatorError::Sql(format!(
                "MERGE inserts column '{name}' more than once"
            )));
        }
        values.push((name, value.clone()));
    }
    Ok(values)
}

/// Convert a semi-structured value to the type of the column it is written to.
///
/// The generated query wraps every assigned value in `CAST(… AS <declared
/// type>)`, which converts a JSON document only when the cast sees it as one;
/// a value that arrives through a `CASE` arm is opaque by then. Converting in
/// the clause instead keeps the rule the same for both merge arms and for the
/// `INSERT`/`UPDATE` paths, and raises the same `002023` for an `OBJECT` written
/// to a `VARCHAR` column.
fn convert_values(
    values: Vec<(String, Expr)>,
    target: &Target,
    json: &super::json_rewrite::JsonContext,
    date_time: &super::dt_rewrite::DtContext,
) -> Result<Vec<(String, Expr)>, EmulatorError> {
    let mut converted = Vec::with_capacity(values.len());
    for (name, value) in values {
        let column = target.column(&name);
        let value = match column {
            // A `TIMESTAMP_TZ` source keeps the wallclock of its own offset, which
            // is the half of a `TIMESTAMP_NTZ` write the clause has to apply
            // before the assembly query's cast sees only an instant.
            Some(column) if matches!(column.snowflake_type, SnowflakeType::TimestampNtz { .. }) => {
                super::insert_rewrite::ntz_write_value(&value, date_time).unwrap_or(value)
            }
            Some(column) if !crate::model::types::is_semi_structured(&column.snowflake_type) => {
                super::json_rewrite::coerce_write_value_now(
                    &value,
                    &column.snowflake_type,
                    &column.name,
                    json,
                )?
                .unwrap_or(value)
            }
            _ => value,
        };
        converted.push((name, value));
    }
    Ok(converted)
}

fn check_all_by_name(target: &Target, source_columns: &[String]) -> Result<(), EmulatorError> {
    let target_names = target
        .visible
        .iter()
        .map(|name| name.to_lowercase())
        .collect::<HashSet<_>>();
    let source_names = source_columns
        .iter()
        .map(|name| name.to_lowercase())
        .collect::<HashSet<_>>();
    if target_names != source_names {
        return Err(EmulatorError::Sql(format!(
            "ALL BY NAME requires the target and the source to have the same columns; \
             the target has [{}], the source has [{}]",
            target.visible.join(", "),
            source_columns.join(", ")
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::rewrite_all_by_name;

    #[test]
    fn all_by_name_is_marked_before_parsing() {
        let sql = "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE ALL BY NAME \
                   WHEN NOT MATCHED THEN INSERT ALL BY NAME";
        let rewritten = rewrite_all_by_name(sql).expect("the subclause is recognised");
        assert!(
            rewritten.contains("SET \"__sf_merge_all_by_name\" = TRUE"),
            "{rewritten}"
        );
        assert!(
            rewritten.contains("(\"__sf_merge_all_by_name\") VALUES (TRUE)"),
            "{rewritten}"
        );
        // The whole subclause is replaced, not just its first word.
        assert!(!rewritten.contains("BY NAME"), "{rewritten}");
        assert!(!rewritten.contains(" ALL BY "), "{rewritten}");
    }

    #[test]
    fn union_all_by_name_is_untouched() {
        let sql = "SELECT * FROM a UNION ALL BY NAME SELECT * FROM b";
        assert!(rewrite_all_by_name(sql).is_none());
    }

    #[test]
    fn strings_and_comments_are_skipped() {
        let sql = "SELECT 'UPDATE ALL BY NAME', 1 -- INSERT ALL BY NAME\n";
        assert!(rewrite_all_by_name(sql).is_none(), "{sql}");
    }
}
