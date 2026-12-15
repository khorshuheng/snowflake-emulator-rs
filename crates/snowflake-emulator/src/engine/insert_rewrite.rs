use std::ops::ControlFlow;

use super::ast_helpers::last_ident_key;
use crate::model::types::is_semi_structured;
use chrono::{DateTime, NaiveDateTime, Offset, TimeZone, Utc};
use chrono_tz::Tz;
use datafusion::sql::sqlparser::ast::{
    Assignment, AssignmentTarget, CastKind, DataType as SqlDataType, Expr, Ident, Insert, Merge,
    ObjectName, Parens, Query, Select, SelectItem, SetExpr, SetOperator, SetQuantifier, Statement,
    TableObject, Update, Value, Values, VisitMut, VisitorMut,
};
use serde_json::Value as JsonValue;

use crate::catalog::SnowflakeTable;
use crate::engine::bindings::{
    BindEntry, DecodedBindings, bind_value_error, decode_bindings, validate_bind_entry,
};
use crate::engine::session::Session;
use crate::engine::{Engine, resolve_table_name};
use crate::error::EmulatorError;
use crate::model::types::{DeclaredColumn, HIDDEN_OFFSET_PREFIX, SnowflakeType};

/// What the `TIMESTAMP_TZ` insert rewrite changed, and the bindings still
/// needed after the placeholders it inlined.
#[derive(Debug, Clone)]
pub struct TzRewrite {
    pub rewritten: bool,
    pub remaining_bindings: Option<JsonValue>,
}

pub async fn rewrite_insert_tz(
    engine: &Engine,
    session: &Session,
    insert: &mut Insert,
    bindings: Option<&JsonValue>,
) -> Result<TzRewrite, EmulatorError> {
    let TableObject::TableName(table_name) = &insert.table else {
        return Ok(TzRewrite {
            rewritten: false,
            remaining_bindings: bindings.cloned(),
        });
    };
    let (database, schema, table) = resolve_table_name(table_name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &table)
        .await
    else {
        return Ok(TzRewrite {
            rewritten: false,
            remaining_bindings: bindings.cloned(),
        });
    };
    let Some(provider_table) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Ok(TzRewrite {
            rewritten: false,
            remaining_bindings: bindings.cloned(),
        });
    };
    let declared = provider_table.columns();
    let had_columns = !insert.columns.is_empty();
    let target_names = if insert.columns.is_empty() {
        declared
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>()
    } else {
        insert
            .columns
            .iter()
            .map(last_ident_key)
            .collect::<Vec<_>>()
    };
    let targets = target_names
        .iter()
        .map(|name| {
            declared
                .iter()
                .find(|column| column.name.eq_ignore_ascii_case(name))
                .cloned()
                .ok_or_else(|| {
                    EmulatorError::ObjectNotFound(format!("column '{name}' does not exist"))
                })
        })
        .collect::<Result<Vec<DeclaredColumn>, EmulatorError>>()?;
    let tz_targets = targets
        .iter()
        .filter(|column| matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }))
        .collect::<Vec<_>>();
    if tz_targets.is_empty() {
        return Ok(TzRewrite {
            rewritten: false,
            remaining_bindings: bindings.cloned(),
        });
    }
    crate::engine::bindings::name_bind_placeholders(insert);
    let Some(source) = insert.source.as_mut() else {
        return Ok(TzRewrite {
            rewritten: false,
            remaining_bindings: bindings.cloned(),
        });
    };
    // The source's own `WITH` bindings decide whether a row source is a CTE or
    // the catalog table of the same name, which is what the wildcard expansion
    // below resolves against.
    let scope = super::select_rewrite::scope_for_query(session, source).await;
    match source.body.as_mut() {
        SetExpr::Values(values) => {
            let decoded = decode_bindings(bindings)?;
            let mut cursor = BindCursor::new(decoded);
            let mut new_rows = Vec::with_capacity(values.rows.len());
            for row in &values.rows {
                if row.content.len() != targets.len() {
                    return Err(EmulatorError::Sql(format!(
                        "INSERT has {} values but {} target columns",
                        row.content.len(),
                        targets.len()
                    )));
                }
                let mut new_values = Vec::with_capacity(targets.len() + tz_targets.len());
                let mut offsets = Vec::with_capacity(tz_targets.len());
                for (value, target) in row.content.iter().zip(targets.iter()) {
                    if matches!(target.snowflake_type, SnowflakeType::TimestampTz { .. }) {
                        let (instant, offset) = tz_parts(value, &mut cursor, session)?;
                        new_values.push(instant);
                        offsets.push(offset);
                    } else {
                        new_values.push(inline_value(value, &mut cursor)?);
                    }
                }
                new_values.extend(offsets);
                new_rows.push(Parens {
                    opening_token: row.opening_token.clone(),
                    content: new_values,
                    closing_token: row.closing_token.clone(),
                });
            }
            if had_columns {
                insert.columns = target_names
                    .iter()
                    .map(|name| ObjectName::from(vec![crate::model::ident::quote(name)]))
                    .chain(tz_targets.iter().map(|column| {
                        ObjectName::from(vec![crate::model::ident::quote(&format!(
                            "{HIDDEN_OFFSET_PREFIX}{}",
                            column.name
                        ))])
                    }))
                    .collect();
            }
            values.rows = new_rows;
            let remaining_bindings = cursor.remaining_bindings(bindings);
            Ok(TzRewrite {
                rewritten: true,
                remaining_bindings,
            })
        }
        body => {
            let positions = targets
                .iter()
                .enumerate()
                .filter(|(_, column)| {
                    matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. })
                })
                .map(|(index, column)| (index, format!("{HIDDEN_OFFSET_PREFIX}{}", column.name)))
                .collect::<Vec<_>>();
            rewrite_insert_source(engine, session, body, &positions, &scope).await?;
            insert.columns =
                target_names
                    .iter()
                    .map(|name| ObjectName::from(vec![crate::model::ident::quote(name)]))
                    .chain(positions.iter().map(|(_, hidden)| {
                        ObjectName::from(vec![crate::model::ident::quote(hidden)])
                    }))
                    .collect();
            Ok(TzRewrite {
                rewritten: true,
                remaining_bindings: bindings.cloned(),
            })
        }
    }
}

async fn rewrite_insert_source(
    engine: &Engine,
    session: &Session,
    body: &mut SetExpr,
    positions: &[(usize, String)],
    scope: &super::select_rewrite::Scope,
) -> Result<(), EmulatorError> {
    if let SetExpr::SetOperation { left, right, .. } = body {
        Box::pin(rewrite_insert_source(
            engine, session, left, positions, scope,
        ))
        .await?;
        Box::pin(rewrite_insert_source(
            engine, session, right, positions, scope,
        ))
        .await?;
        crate::engine::tz_rewrite::normalize_union_distinct(body);
        return Ok(());
    }
    match body {
        SetExpr::Select(select) => {
            let context = engine.tz_context_for_select(session, select, scope).await;
            crate::engine::tz_rewrite::rewrite_select_for_insert(
                select,
                &context,
                positions,
                Some(&crate::engine::dt_rewrite::DtContext::from_session(session)),
            )
        }
        SetExpr::Query(query) => {
            let mut inner = scope.clone();
            Box::pin(super::select_rewrite::register_query_ctes(
                session, query, &mut inner,
            ))
            .await;
            Box::pin(rewrite_insert_source(
                engine,
                session,
                &mut query.body,
                positions,
                &inner,
            ))
            .await
        }
        _ => Err(EmulatorError::Unsupported(
            "INSERT ... SELECT source is not supported for TIMESTAMP_TZ targets".to_string(),
        )),
    }
}

/// Wrap each value written to a `TIMESTAMP_NTZ` column in the conversion a
/// `CAST(… AS TIMESTAMP_NTZ)` performs.
///
/// The planner inserts its own `CAST(<text> AS TIMESTAMP)` wherever a write's
/// value type differs from the column's, and DataFusion's string-to-timestamp
/// cast *applies* a written offset. Snowflake drops it: NTZ has no zone for the
/// offset to move the value into, so the wallclock as written is what is stored
/// (`functions/to_timestamp`, "the time zone information is lost"), which is also
/// how `sql-reference/data-type-conversion` describes the implicit VARCHAR →
/// TIMESTAMP conversion. A cast in the statement is reached by the date/time
/// rewrite, so the write converts through the same code a query does.
///
/// A `TIMESTAMP_TZ` value is the one source the cast alone gets wrong: it is an
/// instant, so converting it as a wallclock would move it into the session zone.
/// `sf_tz_to_ntz` reads the wallclock of the offset the value was written with
/// instead, which is what `TO_TIMESTAMP_NTZ`/`CAST` return for the same value in
/// a query (§8.3).
pub async fn rewrite_insert_ntz(
    engine: &Engine,
    session: &Session,
    insert: &mut Insert,
) -> Result<bool, EmulatorError> {
    let TableObject::TableName(table_name) = &insert.table else {
        return Ok(false);
    };
    let (database, schema, table) = resolve_table_name(table_name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &table)
        .await
    else {
        return Ok(false);
    };
    let Some(provider_table) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Ok(false);
    };
    // By position, including a `None` for a column this statement does not
    // resolve (a hidden `TIMESTAMP_TZ` offset an earlier rewrite appended).
    let precisions = insert_target_columns(insert, provider_table.columns())
        .iter()
        .map(|column| column.as_ref().and_then(ntz_precision))
        .collect::<Vec<_>>();
    if precisions.iter().all(Option::is_none) {
        return Ok(false);
    }
    let Some(source) = insert.source.as_mut() else {
        return Ok(false);
    };
    let date_time = crate::engine::dt_rewrite::DtContext::from_session(session);
    // Resolved before the body is borrowed: a row source is read here, and the
    // projection is written below.
    let scope = match source.body.as_ref() {
        SetExpr::Values(_) => None,
        _ => Some(super::select_rewrite::scope_for_query(session, source).await),
    };
    let mut rewritten = false;
    match source.body.as_mut() {
        SetExpr::Values(values) => {
            for row in &mut values.rows {
                for (index, value) in row.iter_mut().enumerate() {
                    let Some(Some(precision)) = precisions.get(index).copied() else {
                        continue;
                    };
                    *value = ntz_value(value, precision, &date_time);
                    rewritten = true;
                }
            }
        }
        body => {
            wrap_ntz_projection(body, &precisions, &date_time, &mut rewritten);
            if let Some(scope) = scope {
                // A `TIMESTAMP_TZ` *column* is an instant plus a hidden offset
                // column, which only the timezone pass reads apart; it runs for a
                // plain `SELECT` and for a `TIMESTAMP_TZ` target, and this is the
                // pass that gives a `TIMESTAMP_NTZ` target the same view of the
                // source. No hidden output column is added — the wallclock is
                // computed from the pair the expression already names.
                rewrite_insert_source(engine, session, body, &[], &scope).await?;
            }
        }
    }
    Ok(rewritten)
}

/// [`rewrite_insert_ntz`] over a `SELECT` source, position by position.
fn wrap_ntz_projection(
    body: &mut SetExpr,
    precisions: &[Option<u8>],
    date_time: &crate::engine::dt_rewrite::DtContext,
    rewritten: &mut bool,
) {
    match body {
        SetExpr::SetOperation { left, right, .. } => {
            wrap_ntz_projection(left, precisions, date_time, rewritten);
            wrap_ntz_projection(right, precisions, date_time, rewritten);
        }
        SetExpr::Select(select) => {
            for (index, item) in select.projection.iter_mut().enumerate() {
                let Some(Some(precision)) = precisions.get(index).copied() else {
                    continue;
                };
                let expr = match item {
                    SelectItem::UnnamedExpr(expr) => expr,
                    SelectItem::ExprWithAlias { expr, .. } => expr,
                    // One expression filling several columns, or a wildcard this
                    // statement's width is unknown past: the position no longer
                    // names the column it is written to.
                    SelectItem::Wildcard(_)
                    | SelectItem::QualifiedWildcard(..)
                    | SelectItem::ExprWithAliases { .. } => continue,
                };
                *expr = ntz_value(expr, precision, date_time);
                *rewritten = true;
            }
        }
        SetExpr::Query(query) => {
            wrap_ntz_projection(&mut query.body, precisions, date_time, rewritten)
        }
        _ => {}
    }
}

/// The wallclock of a `TIMESTAMP_TZ`-producing expression, or `None` when the
/// expression carries no offset information.
///
/// This is the `TIMESTAMP_TZ` half of a `TIMESTAMP_NTZ` write, shared with the
/// `MERGE` clause conversion: a written value keeps the wallclock of the offset
/// it was written with, which the instant alone cannot say.
pub(crate) fn ntz_write_value(
    expr: &Expr,
    date_time: &crate::engine::dt_rewrite::DtContext,
) -> Option<Expr> {
    let (instant, offset) = super::dt_rewrite::tz_parts_from_snowflake(expr, date_time)?;
    Some(crate::engine::ast_helpers::function_expr(
        "sf_tz_to_ntz",
        vec![instant, offset],
    ))
}

/// The value a `TIMESTAMP_NTZ` column stores for `expr`.
fn ntz_value(expr: &Expr, precision: u8, date_time: &crate::engine::dt_rewrite::DtContext) -> Expr {
    ntz_write_value(expr, date_time).unwrap_or_else(|| ntz_cast(expr.clone(), precision))
}

/// The declared precision of a `TIMESTAMP_NTZ` column, or `None` for any other
/// type.
fn ntz_precision(column: &DeclaredColumn) -> Option<u8> {
    match column.snowflake_type {
        SnowflakeType::TimestampNtz { precision } => Some(precision),
        _ => None,
    }
}

/// `CAST(value AS TIMESTAMP_NTZ[(p)])`, the spelling the date/time rewrite turns
/// into the conversion; the precision narrows the value, as the column does.
fn ntz_cast(value: Expr, precision: u8) -> Expr {
    Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(value),
        data_type: SqlDataType::TimestampNtz(Some(u64::from(precision))),
        format: None,
        array: false,
    }
}

/// Convert text values inserted into BINARY columns from Snowflake's default
/// `BINARY_INPUT_FORMAT = HEX` representation to bytes. Binary binds already
/// carry decoded bytes and are left untouched.
pub async fn rewrite_insert_binary(
    engine: &Engine,
    session: &Session,
    insert: &mut Insert,
    bindings: Option<&JsonValue>,
) -> Result<bool, EmulatorError> {
    let TableObject::TableName(table_name) = &insert.table else {
        return Ok(false);
    };
    let (database, schema, table) = resolve_table_name(table_name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &table)
        .await
    else {
        return Ok(false);
    };
    let Some(provider_table) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Ok(false);
    };
    let declared = provider_table.columns();
    let target_names = if insert.columns.is_empty() {
        declared
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>()
    } else {
        insert
            .columns
            .iter()
            .map(last_ident_key)
            .collect::<Vec<_>>()
    };
    let targets = target_names
        .iter()
        .map(|name| {
            declared
                .iter()
                .find(|column| column.name.eq_ignore_ascii_case(name))
                .cloned()
        })
        .collect::<Vec<_>>();
    let binary_positions = targets
        .iter()
        .enumerate()
        .filter(|(_, target)| {
            target
                .as_ref()
                .is_some_and(|target| matches!(target.snowflake_type, SnowflakeType::Binary { .. }))
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    if binary_positions.is_empty() {
        return Ok(false);
    }
    let Some(source) = insert.source.as_mut() else {
        return Ok(false);
    };
    let _ = bindings;
    if let SetExpr::Values(values) = source.body.as_mut() {
        let mut rewritten = false;
        for row in &mut values.rows {
            for (index, value) in row.content.iter_mut().enumerate() {
                if !binary_positions.contains(&index) {
                    continue;
                }
                // The cast decodes text and passes binary through, so every
                // value written to the column goes through it — including a
                // `VARCHAR` column, which an `INSERT … SELECT` copies.
                *value = binary_hex_expr(value.clone());
                rewritten = true;
            }
        }
        return Ok(rewritten);
    }
    let mut rewritten = false;
    rewrite_binary_source(&mut source.body, &binary_positions, &mut rewritten).await?;
    Ok(rewritten)
}

async fn rewrite_binary_source(
    body: &mut SetExpr,
    positions: &[usize],
    rewritten: &mut bool,
) -> Result<(), EmulatorError> {
    if let SetExpr::SetOperation { left, right, .. } = body {
        Box::pin(rewrite_binary_source(left, positions, rewritten)).await?;
        Box::pin(rewrite_binary_source(right, positions, rewritten)).await?;
        return Ok(());
    }
    match body {
        SetExpr::Select(select) => {
            rewrite_binary_projection(select, positions, rewritten);
            Ok(())
        }
        SetExpr::Query(query) => {
            Box::pin(rewrite_binary_source(&mut query.body, positions, rewritten)).await
        }
        _ => Ok(()),
    }
}

fn rewrite_binary_projection(select: &mut Select, positions: &[usize], rewritten: &mut bool) {
    for position in positions {
        let Some(item) = select.projection.get_mut(*position) else {
            continue;
        };
        let expr = match item {
            SelectItem::UnnamedExpr(expr) => expr,
            SelectItem::ExprWithAlias { expr, .. } => expr,
            // A wildcard spreads an unknown number of columns.
            _ => continue,
        };
        *expr = binary_hex_expr(expr.clone());
        *rewritten = true;
    }
}

fn binary_hex_expr(expr: Expr) -> Expr {
    super::ast_helpers::function_expr("sf_binary_from_hex", vec![expr])
}

/// Canonicalise values written into semi-structured columns.
///
/// Storage holds compact canonical JSON text, so every inserted value is routed
/// through a JSON function: `VARIANT` accepts any document, `OBJECT` and
/// `ARRAY` additionally enforce the container shape. Invalid JSON raises an
/// error instead of being stored verbatim.
pub async fn rewrite_insert_variant(
    engine: &Engine,
    session: &Session,
    insert: &mut Insert,
    _bindings: Option<&JsonValue>,
) -> Result<bool, EmulatorError> {
    let TableObject::TableName(table_name) = &insert.table else {
        return Ok(false);
    };
    let (database, schema, table) = resolve_table_name(table_name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &table)
        .await
    else {
        return Ok(false);
    };
    let Some(provider_table) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Ok(false);
    };
    let declared = provider_table.columns();
    let target_names = if insert.columns.is_empty() {
        declared
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>()
    } else {
        insert
            .columns
            .iter()
            .map(last_ident_key)
            .collect::<Vec<_>>()
    };
    let shapes = target_names
        .iter()
        .map(|name| {
            declared
                .iter()
                .find(|column| column.name.eq_ignore_ascii_case(name))
                .map(|column| column.snowflake_type.clone())
        })
        .collect::<Vec<_>>();
    if !shapes
        .iter()
        .any(|shape| shape.as_ref().is_some_and(is_semi_structured))
    {
        return Ok(false);
    }
    // Type the source alone: the target column of the same name must not make a
    // text source look like an already-typed VARIANT value.
    let context_statement = match insert.source.as_ref() {
        Some(source) => Statement::Query(source.clone()),
        None => Statement::Insert(insert.clone()),
    };
    let (mut json, _) = engine.column_context(session, &context_statement).await;
    engine
        .resolve_statement_relations(session, &context_statement, &mut json)
        .await;
    let Some(source) = insert.source.as_mut() else {
        return Ok(false);
    };
    match source.body.as_mut() {
        SetExpr::Values(values) => {
            for row in &mut values.rows {
                for (value, shape) in row.content.iter_mut().zip(shapes.iter()) {
                    if let Some(shape) = shape
                        && is_semi_structured(shape)
                    {
                        let escape_user =
                            super::json_rewrite::semi_structured_type(value, &json).is_none();
                        *value = variant_shape_expr(value.clone(), shape, escape_user);
                    }
                }
            }
            Ok(true)
        }
        body => {
            rewrite_variant_source(body, &shapes, &json);
            Ok(true)
        }
    }
}

/// Widen the source's `SELECT *` before the value rewrites read the projection
/// by position.
///
/// `apply_insert_defaults` states an omitted column's fill as
/// `SELECT *, <fills> FROM (…) AS __sf_defaults(<source columns>)`, and a user's
/// own `SELECT *` source is a wildcard too. Either way the projection has fewer
/// items than the insert has target columns, while the value rewrites that run
/// after this pass address `projection[target_position]` — without the expansion
/// they wrap the wildcard and then a fill instead, so a `VARIANT` target sends the
/// fill's default through `sf_json_canon`.
pub async fn expand_insert_source_wildcards(
    session: &Session,
    insert: &mut Insert,
) -> Result<bool, EmulatorError> {
    let Some(source) = insert.source.as_mut() else {
        return Ok(false);
    };
    let mut scope = super::select_rewrite::scope_for_query(session, source).await;
    expand_source_wildcards(session, &mut source.body, &mut scope).await
}

async fn expand_source_wildcards(
    session: &Session,
    body: &mut SetExpr,
    scope: &mut super::select_rewrite::Scope,
) -> Result<bool, EmulatorError> {
    match body {
        // Each arm is a projection of its own, and a wildcard widens the same way
        // in either one: the arms' own widths have to agree for the set operation
        // to plan at all, so widening cannot introduce a mismatch.
        SetExpr::SetOperation { left, right, .. } => {
            let left = Box::pin(expand_source_wildcards(session, left, scope)).await?;
            let right = Box::pin(expand_source_wildcards(session, right, scope)).await?;
            Ok(left || right)
        }
        SetExpr::Select(select) => {
            Ok(super::select_rewrite::expand_plain_wildcards(session, select, scope).await)
        }
        SetExpr::Query(query) => {
            // A wildcard over a CTE resolves to the binding's columns, which is
            // the list the binding shadows a table of the same name with.
            Box::pin(super::select_rewrite::register_query_ctes(
                session, query, scope,
            ))
            .await;
            Box::pin(expand_source_wildcards(session, &mut query.body, scope)).await
        }
        _ => Ok(false),
    }
}

/// `002020 (21S01)`: the INSERT's value list and its column list disagree.
///
/// `sql-reference/sql/insert` states the rule as the number of values matching the
/// number of target columns; a live account words the failure this way for the
/// statement's own list, a `SELECT` source and a `DEFAULT` in a value position
/// alike. The planner's own message for the same defect names the row index of a
/// `VALUES` list ("Inconsistent data length across values list") or only says the
/// column count does not match.
pub(crate) fn value_list_width(expected: usize, got: usize) -> EmulatorError {
    EmulatorError::Compile {
        code: "002020",
        sql_state: "21S01",
        message: format!(
            "Insert value list does not match column list expecting {expected} but got {got}"
        ),
    }
}

/// `002012 (22000)`: the rows of one `VALUES` list disagree on their width.
///
/// A live account answers this instead of [`value_list_width`] whenever the rows
/// themselves are inconsistent — including a nested `VALUES` used as a row source —
/// and it takes precedence: `VALUES (1), (2, 3)` against a two-column target is
/// `002012` expecting 1, not `002020` expecting 2.
pub(crate) fn values_row_width(expected: usize, got: usize) -> EmulatorError {
    EmulatorError::Compile {
        code: "002012",
        sql_state: "22000",
        message: format!(
            "Inconsistent number of values in the VALUES clause expecting {expected} but got {got}"
        ),
    }
}

/// Lower a `VALUES` row source whose width differs from the target column list
/// to the `UNION ALL` of its rows.
///
/// The planner types a `VALUES` with the schema its context carries, and the
/// INSERT planner puts the statement's target columns there. That is what the
/// statement's own value list needs; a `VALUES` in `FROM` is a relation whose
/// width and column types come from its own rows (`sql-reference/constructs/values`).
/// Left as a `VALUES`, one that is narrower than the target column list —
/// `INSERT INTO t (a) SELECT $1 FROM (VALUES (1, 2))` — fails as "Inconsistent
/// data length across values list" before the source is ever read.
///
/// The arms carry `COLUMN1`…`COLUMNn`, the names the `VALUES` node gives its
/// columns, so a wildcard, `$n` and the plan's own field names see the same
/// columns. A row whose width disagrees with the first one is refused here with
/// the message an INSERT value list uses: the planner's `UNION` error would not
/// say which row was wrong.
///
/// Only a `VALUES` whose first row is *another* width is lowered. One that
/// already matches the target plans as it stands, and a `VALUES` node is a
/// single partition: lowering it would put its rows on one partition each, and
/// the write's coalesce does not preserve their order.
pub fn lower_nested_values(
    insert: &mut Insert,
    target_width: usize,
) -> Result<bool, EmulatorError> {
    let Some(source) = insert.source.as_mut() else {
        return Ok(false);
    };
    // The statement's own value list is target-typed on purpose: it *is* the
    // INSERT's row list, and the value rewrites have already made it span the
    // target columns. The INSERT page excludes a subquery from a value, so no
    // nested `VALUES` hides in one.
    if matches!(*source.body, SetExpr::Values(_)) {
        return Ok(false);
    }
    let mut lower = LowerValues {
        target_width,
        changed: false,
        error: None,
    };
    let ControlFlow::Continue(()) = source.visit(&mut lower) else {
        return Err(lower
            .error
            .expect("a break from the visitor carries the error"));
    };
    Ok(lower.changed)
}

struct LowerValues {
    target_width: usize,
    changed: bool,
    error: Option<EmulatorError>,
}

impl VisitorMut for LowerValues {
    type Break = ();

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        let SetExpr::Values(values) = query.body.as_ref() else {
            return ControlFlow::Continue(());
        };
        match values_to_union(values, self.target_width) {
            Ok(Some(body)) => {
                *query.body = body;
                self.changed = true;
                ControlFlow::Continue(())
            }
            Ok(None) => ControlFlow::Continue(()),
            Err(error) => {
                self.error = Some(error);
                ControlFlow::Break(())
            }
        }
    }
}

/// One `SELECT` per `VALUES` row, joined with `UNION ALL`.
///
/// `Ok(None)` means the node is left alone: its rows are consistent and its
/// width already matches the target, so it plans as written.
fn values_to_union(values: &Values, target_width: usize) -> Result<Option<SetExpr>, EmulatorError> {
    let Some(first) = values.rows.first() else {
        return Ok(None);
    };
    let width = first.content.len();
    for row in values.rows.iter().skip(1) {
        if row.content.len() != width {
            return Err(values_row_width(width, row.content.len()));
        }
    }
    if width == target_width {
        return Ok(None);
    }
    let mut body = SetExpr::Select(Box::new(values_row_select(&first.content)));
    for row in values.rows.iter().skip(1) {
        body = SetExpr::SetOperation {
            op: SetOperator::Union,
            set_quantifier: SetQuantifier::All,
            left: Box::new(body),
            right: Box::new(SetExpr::Select(Box::new(values_row_select(&row.content)))),
        };
    }
    Ok(Some(body))
}

fn values_row_select(row: &[Expr]) -> Select {
    let mut select = super::select_rewrite::plain_select();
    select.projection = row
        .iter()
        .enumerate()
        .map(|(index, expr)| SelectItem::ExprWithAlias {
            expr: expr.clone(),
            alias: Ident::new(format!("column{}", index + 1)),
        })
        .collect();
    select
}

/// Convert text values assigned by `UPDATE` into BINARY columns from Snowflake's
/// default `BINARY_INPUT_FORMAT = HEX` representation to bytes, so an update
/// stores the same bytes an equivalent `INSERT` would.
pub async fn rewrite_update_binary(
    engine: &Engine,
    session: &Session,
    update: &mut Update,
    bindings: Option<&JsonValue>,
) -> Result<bool, EmulatorError> {
    let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } = &update.table.relation
    else {
        return Ok(false);
    };
    let (database, schema, table) = resolve_table_name(name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &table)
        .await
    else {
        return Ok(false);
    };
    let Some(provider_table) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Ok(false);
    };
    let binary_columns = provider_table
        .columns()
        .iter()
        .filter(|column| matches!(column.snowflake_type, SnowflakeType::Binary { .. }))
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    if binary_columns.is_empty() {
        return Ok(false);
    }
    let _ = bindings;
    let mut rewritten = false;
    for assignment in &mut update.assignments {
        let AssignmentTarget::ColumnName(target) = &assignment.target else {
            continue;
        };
        let target = last_ident_key(target);
        let binary = binary_columns
            .iter()
            .any(|column| column.eq_ignore_ascii_case(&target));
        if !binary {
            continue;
        }
        // The cast decodes text and passes binary through, so every assigned
        // value goes through it, including a text column.
        assignment.value = binary_hex_expr(assignment.value.clone());
        rewritten = true;
    }
    Ok(rewritten)
}

/// Canonicalise `UPDATE` assignments that target semi-structured columns.
pub async fn rewrite_update_variant(
    engine: &Engine,
    session: &Session,
    update: &mut Update,
) -> Result<bool, EmulatorError> {
    let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } = &update.table.relation
    else {
        return Ok(false);
    };
    let (database, schema, table) = resolve_table_name(name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &table)
        .await
    else {
        return Ok(false);
    };
    let Some(provider_table) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Ok(false);
    };
    let columns = provider_table.columns().to_vec();
    let statement = Statement::Update(update.clone());
    let (mut json, _) = engine.column_context(session, &statement).await;
    engine
        .resolve_statement_relations(session, &statement, &mut json)
        .await;
    let mut rewritten = false;
    for assignment in &mut update.assignments {
        let AssignmentTarget::ColumnName(target) = &assignment.target else {
            continue;
        };
        let target = last_ident_key(target);
        let Some(column) = columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(&target))
        else {
            continue;
        };
        if is_semi_structured(&column.snowflake_type) {
            let escape_user =
                super::json_rewrite::semi_structured_type(&assignment.value, &json).is_none();
            assignment.value = variant_shape_expr(
                assignment.value.clone(),
                &column.snowflake_type,
                escape_user,
            );
            rewritten = true;
        }
    }
    Ok(rewritten)
}

fn rewrite_variant_source(
    body: &mut SetExpr,
    shapes: &[Option<SnowflakeType>],
    json: &super::json_rewrite::JsonContext,
) {
    match body {
        SetExpr::SetOperation { left, right, .. } => {
            rewrite_variant_source(left, shapes, json);
            rewrite_variant_source(right, shapes, json);
        }
        SetExpr::Select(select) => {
            for (index, shape) in shapes.iter().enumerate() {
                let Some(shape) = shape else { continue };
                if !is_semi_structured(shape) {
                    continue;
                }
                let Some(item) = select.projection.get_mut(index) else {
                    continue;
                };
                let expr = match item {
                    SelectItem::UnnamedExpr(expr) => expr,
                    SelectItem::ExprWithAlias { expr, .. } => expr,
                    _ => continue,
                };
                let escape_user = super::json_rewrite::semi_structured_type(expr, json).is_none();
                *expr = variant_shape_expr(expr.clone(), shape, escape_user);
            }
        }
        SetExpr::Query(query) => rewrite_variant_source(&mut query.body, shapes, json),
        _ => {}
    }
}

fn variant_shape_expr(expr: Expr, snowflake_type: &SnowflakeType, escape_user: bool) -> Expr {
    let name = match snowflake_type {
        SnowflakeType::Object => "sf_json_object",
        SnowflakeType::Array => "sf_json_array",
        _ => "sf_json_canon",
    };
    super::ast_helpers::function_expr(
        name,
        vec![expr, Expr::Value(Value::Boolean(escape_user).into())],
    )
}

/// Convert a written value to the type of the column it is written to.
///
/// A write stores the *converted* value, not the document text: inserting
/// `PARSE_JSON('{"a":"Bob"}'):a` into a `VARCHAR` column stores `Bob`, and the
/// same expression into a `DATE` column stores the date. `sql-reference/sql/insert`
/// states that an inserted value is coerced to the column's type, and
/// `sql-reference/data-type-conversion` makes `VARIANT` coercible to every SQL
/// type through the `TO_*` function `json_rewrite::coerce_write_value` builds.
///
/// The same call converts text written to a fixed-point column, because Arrow's
/// string-to-decimal cast is not Snowflake's grammar (`'0e-10'` is zero to
/// Snowflake and unreadable to Arrow).
///
/// A `VALUES` row cannot read a column, so only a literal there has a type this
/// pass can see, and it is converted without resolving any source.
pub async fn coerce_insert_values(
    engine: &Engine,
    session: &Session,
    insert: &mut Insert,
) -> Result<bool, EmulatorError> {
    let TableObject::TableName(table_name) = &insert.table else {
        return Ok(false);
    };
    let (database, schema, table) = resolve_table_name(table_name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &table)
        .await
    else {
        return Ok(false);
    };
    let Some(provider_table) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Ok(false);
    };
    let targets = insert_target_columns(insert, provider_table.columns());
    // A semi-structured target has its own rule (`rewrite_insert_variant`), and a
    // column this statement does not resolve is left to the planner.
    let typed = targets
        .iter()
        .enumerate()
        .filter_map(|(position, column)| {
            let column = column.as_ref()?;
            (!is_semi_structured(&column.snowflake_type)).then_some((position, column.clone()))
        })
        .collect::<Vec<_>>();
    if typed.is_empty() {
        return Ok(false);
    }
    if let Some(source) = insert.source.as_mut()
        && let SetExpr::Values(values) = source.body.as_mut()
    {
        let mut rewritten = false;
        for row in &mut values.rows {
            for (position, column) in &typed {
                let Some(expr) = row.get_mut(*position) else {
                    continue;
                };
                if let Some(converted) =
                    super::json_rewrite::fixed_point_text_write(expr, &column.snowflake_type)
                        .or_else(|| {
                            super::json_rewrite::date_text_write(expr, &column.snowflake_type)
                        })
                {
                    *expr = converted;
                    rewritten = true;
                }
            }
        }
        return Ok(rewritten);
    }
    let statement = Statement::Insert(insert.clone());
    let (mut json, _) = engine.column_context(session, &statement).await;
    engine
        .resolve_statement_relations(session, &statement, &mut json)
        .await;
    let Some(source) = insert.source.as_mut() else {
        return Ok(false);
    };
    let mut rewritten = false;
    rewrite_semi_projection(&mut source.body, &typed, &json, &mut rewritten)?;
    Ok(rewritten)
}

/// The declared column each source position is written to, by position.
fn insert_target_columns(
    insert: &Insert,
    declared: &[DeclaredColumn],
) -> Vec<Option<DeclaredColumn>> {
    if insert.columns.is_empty() {
        return declared.iter().cloned().map(Some).collect();
    }
    insert
        .columns
        .iter()
        .map(|name| {
            let name = last_ident_key(name);
            declared
                .iter()
                .find(|column| column.name.eq_ignore_ascii_case(&name))
                .cloned()
        })
        .collect()
}

fn rewrite_semi_projection(
    body: &mut SetExpr,
    targets: &[(usize, DeclaredColumn)],
    json: &super::json_rewrite::JsonContext,
    rewritten: &mut bool,
) -> Result<(), EmulatorError> {
    match body {
        SetExpr::SetOperation { left, right, .. } => {
            rewrite_semi_projection(left, targets, json, rewritten)?;
            rewrite_semi_projection(right, targets, json, rewritten)
        }
        SetExpr::Select(select) => {
            for (position, column) in targets {
                let Some(item) = select.projection.get_mut(*position) else {
                    continue;
                };
                let expr = match item {
                    SelectItem::UnnamedExpr(expr) => expr,
                    SelectItem::ExprWithAlias { expr, .. } => expr,
                    // A wildcard spreads an unknown number of columns.
                    _ => continue,
                };
                if let Some(converted) = super::json_rewrite::coerce_write_value(
                    expr,
                    &column.snowflake_type,
                    &column.name,
                    json,
                )? {
                    *expr = converted;
                    *rewritten = true;
                }
            }
            Ok(())
        }
        SetExpr::Query(query) => rewrite_semi_projection(&mut query.body, targets, json, rewritten),
        _ => Ok(()),
    }
}

/// Convert a query's output columns to the declared types of the table they
/// are loaded into.
///
/// `COPY INTO t FROM (SELECT ...)` evaluates its source query and converts each
/// result batch separately, where only Arrow's cast rules are left: a VARIANT
/// column is canonical JSON text, so a JSON `null` looked like the string
/// `null` and a JSON string kept its quotes. Rewriting the projection through
/// [`json_rewrite::coerce_write_value`] first gives it the same Snowflake
/// conversion an `INSERT ... SELECT` uses.
pub(crate) async fn coerce_query_projection(
    engine: &Engine,
    session: &Session,
    statement: &mut Statement,
    targets: &[(usize, DeclaredColumn)],
) -> Result<(), EmulatorError> {
    if targets.is_empty() || !matches!(statement, Statement::Query(_)) {
        return Ok(());
    }
    let source = statement.clone();
    let (mut json, _) = engine.column_context(session, &source).await;
    engine
        .resolve_statement_relations(session, &source, &mut json)
        .await;
    let Statement::Query(query) = statement else {
        return Ok(());
    };
    let mut rewritten = false;
    rewrite_semi_projection(&mut query.body, targets, &json, &mut rewritten)
}

/// The `UPDATE` counterpart of [`coerce_insert_values`].
///
/// `UPDATE … FROM` reads the assignments back out of a generated `SELECT`, so the
/// conversion is applied to the assignments themselves and both forms see it.
pub async fn coerce_update_values(
    engine: &Engine,
    session: &Session,
    update: &mut Update,
) -> Result<bool, EmulatorError> {
    let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } = &update.table.relation
    else {
        return Ok(false);
    };
    let (database, schema, table) = resolve_table_name(name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &table)
        .await
    else {
        return Ok(false);
    };
    let Some(provider_table) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Ok(false);
    };
    let columns = provider_table.columns().to_vec();
    let statement = Statement::Update(update.clone());
    let (mut json, _) = engine.column_context(session, &statement).await;
    engine
        .resolve_statement_relations(session, &statement, &mut json)
        .await;
    let mut rewritten = false;
    for assignment in &mut update.assignments {
        let AssignmentTarget::ColumnName(target) = &assignment.target else {
            continue;
        };
        let target = last_ident_key(target);
        let Some(column) = columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(&target))
        else {
            continue;
        };
        if is_semi_structured(&column.snowflake_type) {
            continue;
        }
        if let Some(converted) = super::json_rewrite::coerce_write_value(
            &assignment.value,
            &column.snowflake_type,
            &column.name,
            &json,
        )? {
            assignment.value = converted;
            rewritten = true;
        }
    }
    Ok(rewritten)
}

pub async fn rewrite_update_tz(
    engine: &Engine,
    session: &Session,
    update: &mut Update,
    bindings: Option<&JsonValue>,
) -> Result<TzRewrite, EmulatorError> {
    let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } = &update.table.relation
    else {
        return Ok(TzRewrite {
            rewritten: false,
            remaining_bindings: bindings.cloned(),
        });
    };
    let (database, schema, table) = resolve_table_name(name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &table)
        .await
    else {
        return Ok(TzRewrite {
            rewritten: false,
            remaining_bindings: bindings.cloned(),
        });
    };
    let Some(provider_table) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Ok(TzRewrite {
            rewritten: false,
            remaining_bindings: bindings.cloned(),
        });
    };
    let tz_columns = provider_table
        .columns()
        .iter()
        .filter(|column| matches!(column.snowflake_type, SnowflakeType::TimestampTz { .. }))
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    if tz_columns.is_empty() {
        return Ok(TzRewrite {
            rewritten: false,
            remaining_bindings: bindings.cloned(),
        });
    }
    crate::engine::bindings::name_bind_placeholders(update);
    let decoded = decode_bindings(bindings)?;
    let mut cursor = BindCursor::new(decoded);
    let mut additions = Vec::new();
    for assignment in &mut update.assignments {
        let AssignmentTarget::ColumnName(target) = &assignment.target else {
            continue;
        };
        let target = last_ident_key(target);
        if tz_columns
            .iter()
            .any(|column| column.eq_ignore_ascii_case(&target))
        {
            let hidden = format!("{HIDDEN_OFFSET_PREFIX}{}", target.to_lowercase());
            let converted = crate::engine::dt_rewrite::tz_parts_from_snowflake(
                &assignment.value,
                &crate::engine::dt_rewrite::DtContext::from_session(session),
            );
            let (instant, offset) = if let Some((instant, offset)) = converted {
                (
                    inline_value(&instant, &mut cursor)?,
                    inline_value(&offset, &mut cursor)?,
                )
            } else if is_offset_bearing(&assignment.value) {
                tz_parts(&assignment.value, &mut cursor, session)?
            } else {
                let instant = inline_value(&assignment.value, &mut cursor)?;
                (
                    instant,
                    Expr::Identifier(crate::model::ident::quote(&hidden)),
                )
            };
            assignment.value = instant;
            additions.push(Assignment {
                target: AssignmentTarget::ColumnName(ObjectName::from(vec![
                    crate::model::ident::quote(&hidden),
                ])),
                value: offset,
            });
        } else {
            assignment.value = inline_value(&assignment.value, &mut cursor)?;
        }
    }
    update.assignments.extend(additions);
    let remaining_bindings = cursor.remaining_bindings(bindings);
    Ok(TzRewrite {
        rewritten: true,
        remaining_bindings,
    })
}

/// [`rewrite_insert_ntz`] over an `UPDATE`'s assignments.
///
/// `UPDATE … FROM` writes through the same assignments, so both forms see the
/// conversion.
pub async fn rewrite_update_ntz(
    engine: &Engine,
    session: &Session,
    update: &mut Update,
) -> Result<bool, EmulatorError> {
    let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } = &update.table.relation
    else {
        return Ok(false);
    };
    let (database, schema, table) = resolve_table_name(name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &table)
        .await
    else {
        return Ok(false);
    };
    let Some(provider_table) =
        (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>()
    else {
        return Ok(false);
    };
    let columns = provider_table.columns().to_vec();
    let date_time = crate::engine::dt_rewrite::DtContext::from_session(session);
    let mut rewritten = false;
    for assignment in &mut update.assignments {
        let AssignmentTarget::ColumnName(target) = &assignment.target else {
            continue;
        };
        let target = last_ident_key(target);
        let Some(column) = columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(&target))
        else {
            continue;
        };
        let Some(precision) = ntz_precision(column) else {
            continue;
        };
        assignment.value = ntz_value(&assignment.value, precision, &date_time);
        rewritten = true;
    }
    Ok(rewritten)
}

fn is_offset_bearing(expr: &Expr) -> bool {
    match expr {
        Expr::Value(value) => matches!(
            value.value,
            Value::Placeholder(_) | Value::SingleQuotedString(_)
        ),
        Expr::TypedString(_) => true,
        Expr::Cast { data_type, .. } => matches!(
            data_type,
            datafusion::sql::sqlparser::ast::DataType::Custom(name, _)
                if name.to_string().eq_ignore_ascii_case("TIMESTAMP_TZ")
        ),
        _ => false,
    }
}

struct BindCursor {
    bindings: DecodedBindings,
    index: usize,
    consumed: Vec<bool>,
}

impl BindCursor {
    fn new(bindings: DecodedBindings) -> Self {
        let consumed = match &bindings {
            DecodedBindings::Positional(entries) => vec![false; entries.len()],
            DecodedBindings::None | DecodedBindings::Named(_) | DecodedBindings::Batch(_) => {
                Vec::new()
            }
        };
        Self {
            bindings,
            index: 0,
            consumed,
        }
    }

    fn next(&mut self, name: Option<&str>) -> Option<&BindEntry> {
        match &self.bindings {
            DecodedBindings::None | DecodedBindings::Batch(_) => None,
            DecodedBindings::Positional(entries) => {
                if let Some(position) = name
                    .and_then(|name| name.strip_prefix('$'))
                    .and_then(|name| {
                        name.strip_prefix(crate::engine::bindings::POSITIONAL_PLACEHOLDER_PREFIX)
                    })
                    .and_then(|position| position.parse::<usize>().ok())
                {
                    let index = position.checked_sub(1)?;
                    let entry = entries.get(index)?;
                    if let Some(consumed) = self.consumed.get_mut(index) {
                        *consumed = true;
                    }
                    return Some(entry);
                }
                let entry = entries.get(self.index);
                if entry.is_some() {
                    if let Some(consumed) = self.consumed.get_mut(self.index) {
                        *consumed = true;
                    }
                    self.index += 1;
                }
                entry
            }
            DecodedBindings::Named(entries) => {
                let name = name.map(|name| {
                    name.strip_prefix(':')
                        .or_else(|| name.strip_prefix('$'))
                        .unwrap_or(name)
                });
                if let Some(name) = name
                    && !name.is_empty()
                    && !name.chars().all(|character| character.is_ascii_digit())
                {
                    return entries
                        .iter()
                        .find(|(candidate, _)| candidate == name)
                        .map(|(_, entry)| entry);
                }
                let entry = entries.get(self.index).map(|(_, entry)| entry);
                if entry.is_some() {
                    self.index += 1;
                }
                entry
            }
        }
    }

    /// What is left for the query planner after the placeholders this cursor
    /// consumed. Positional indices are renumbered from 1 so the remaining
    /// placeholders line up with them; a named bind keeps its name and is
    /// harmless if its expression was already inlined.
    fn remaining_bindings(&self, original: Option<&JsonValue>) -> Option<JsonValue> {
        match &self.bindings {
            DecodedBindings::Positional(entries) => {
                crate::engine::bindings::encode_remaining_positional_bindings(
                    entries,
                    &self.consumed,
                )
            }
            DecodedBindings::None | DecodedBindings::Named(_) | DecodedBindings::Batch(_) => {
                original.cloned()
            }
        }
    }
}

fn inline_value(expr: &Expr, cursor: &mut BindCursor) -> Result<Expr, EmulatorError> {
    if let Expr::Value(value) = expr
        && let Value::Placeholder(name) = &value.value
    {
        let entry = cursor.next(Some(name)).ok_or_else(|| {
            EmulatorError::Sql(format!("missing binding for placeholder '{name}'"))
        })?;
        return bind_entry_expr(entry);
    }
    Ok(expr.clone())
}

fn bind_entry_expr(entry: &BindEntry) -> Result<Expr, EmulatorError> {
    if entry.value.is_null() {
        return Ok(Expr::Value(Value::Null.into()));
    }
    validate_bind_entry(entry)?;
    let text = entry
        .value
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| entry.value.to_string());
    Ok(match entry.type_name.as_str() {
        "FIXED" | "NUMBER" | "DECIMAL" => Expr::Value(Value::Number(text, false).into()),
        "REAL" | "FLOAT" | "DOUBLE" => float_bind_expr(&text),
        "DECFLOAT" => {
            return Err(EmulatorError::Unsupported(
                crate::model::types::DECFLOAT_UNSUPPORTED.to_string(),
            ));
        }
        "BOOLEAN" => Expr::Value(
            Value::Boolean(
                entry
                    .value
                    .as_bool()
                    .unwrap_or_else(|| text.eq_ignore_ascii_case("true") || text == "1"),
            )
            .into(),
        ),
        "DATE" => Expr::Value(Value::SingleQuotedString(date_bind_text(&text)).into()),
        "TIME" => Expr::Value(Value::SingleQuotedString(time_bind_text(&text)).into()),
        "TIMESTAMP_NTZ" | "TIMESTAMP_LTZ" => Expr::Value(
            Value::SingleQuotedString(timestamp_bind_text(&text).unwrap_or(text)).into(),
        ),
        "TIMESTAMP_TZ" => Expr::Value(
            Value::SingleQuotedString(timestamp_tz_bind_text(&text).unwrap_or(text)).into(),
        ),
        _ => Expr::Value(Value::SingleQuotedString(text).into()),
    })
}

fn float_bind_expr(text: &str) -> Expr {
    let number = text.parse::<f64>();
    if let Ok(value) = number
        && !value.is_finite()
    {
        let canonical = if value.is_nan() {
            "NaN"
        } else if value.is_sign_negative() {
            "-Infinity"
        } else {
            "Infinity"
        };
        return Expr::Cast {
            kind: CastKind::Cast,
            expr: Box::new(Expr::Value(
                Value::SingleQuotedString(canonical.to_string()).into(),
            )),
            data_type: SqlDataType::Custom(ObjectName::from(vec![Ident::new("FLOAT")]), Vec::new()),
            format: None,
            array: false,
        };
    }
    Expr::Value(Value::Number(text.to_string(), false).into())
}

fn date_bind_text(text: &str) -> String {
    text.parse::<i64>()
        .ok()
        .and_then(|milliseconds| {
            let days = milliseconds.div_euclid(86_400_000);
            DateTime::from_timestamp(days * 86_400, 0)
                .map(|date| date.format("%Y-%m-%d").to_string())
        })
        .unwrap_or_else(|| text.to_string())
}

fn time_bind_text(text: &str) -> String {
    let Some(nanos) = text.parse::<i64>().ok() else {
        return text.to_string();
    };
    let seconds = nanos.div_euclid(1_000_000_000);
    let fraction = nanos.rem_euclid(1_000_000_000);
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    let seconds = seconds % 60;
    if fraction == 0 {
        format!("{hours:02}:{minutes:02}:{seconds:02}")
    } else {
        format!("{hours:02}:{minutes:02}:{seconds:02}.{fraction:09}")
    }
}

fn timestamp_bind_text(text: &str) -> Option<String> {
    let nanos = text.parse::<i64>().ok()?;
    let micros = nanos.div_euclid(1_000);
    DateTime::from_timestamp_micros(micros)
        .map(|value| value.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
}

fn timestamp_tz_bind_text(text: &str) -> Option<String> {
    let (nanos, offset_minutes) = crate::engine::bindings::timestamp_tz_parts(text)?;
    let micros = nanos.div_euclid(1_000);
    let instant = DateTime::from_timestamp_micros(micros)?;
    let local = instant + chrono::Duration::minutes(i64::from(offset_minutes));
    let sign = if offset_minutes < 0 { '-' } else { '+' };
    let absolute = offset_minutes.unsigned_abs();
    Some(format!(
        "{} {}{:02}:{:02}",
        local.format("%Y-%m-%d %H:%M:%S%.6f"),
        sign,
        absolute / 60,
        absolute % 60
    ))
}

fn tz_parts(
    expr: &Expr,
    cursor: &mut BindCursor,
    session: &Session,
) -> Result<(Expr, Expr), EmulatorError> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::Placeholder(name) => {
                let entry = cursor.next(Some(name)).ok_or_else(|| {
                    EmulatorError::Sql(format!("missing binding for placeholder '{name}'"))
                })?;
                tz_parts_from_bind(entry, session)
            }
            Value::SingleQuotedString(text) => tz_parts_from_string(text, session),
            _ => Ok((
                expr.clone(),
                offset_literal(current_session_offset(session)),
            )),
        },
        Expr::TypedString(typed) => match &typed.value.value {
            Value::SingleQuotedString(value) => tz_parts_from_string(value, session),
            other => tz_parts_from_string(&other.to_string(), session),
        },
        Expr::Cast { expr, .. } => tz_parts(expr, cursor, session),
        _ => Ok((
            expr.clone(),
            offset_literal(current_session_offset(session)),
        )),
    }
}

fn tz_parts_from_bind(entry: &BindEntry, session: &Session) -> Result<(Expr, Expr), EmulatorError> {
    if entry.value.is_null() {
        return Ok((
            Expr::Value(Value::Null.into()),
            offset_literal(current_session_offset(session)),
        ));
    }
    let text = entry
        .value
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| entry.value.to_string());
    match entry.type_name.as_str() {
        "TIMESTAMP_TZ" => {
            let (nanos, offset) = crate::engine::bindings::timestamp_tz_parts(&text)
                .ok_or_else(|| bind_value_error("TIMESTAMP_TZ", &entry.value))?;
            Ok((
                instant_literal(nanos.div_euclid(1_000)),
                offset_literal(offset),
            ))
        }
        "TIMESTAMP_NTZ" | "TIMESTAMP_LTZ" => {
            // The wire sends nanoseconds since the epoch; the literal is built in
            // microseconds, which is what the value is stored as.
            let nanos = text
                .parse::<i64>()
                .map_err(|_| bind_value_error(&entry.type_name, &entry.value))?;
            let micros = nanos.div_euclid(1_000);
            Ok((
                instant_literal(micros),
                offset_literal(offset_at_instant(micros, session)),
            ))
        }
        "TEXT" => tz_parts_from_string(&text, session),
        _ => tz_parts_from_string(&text, session),
    }
}

fn tz_parts_from_string(value: &str, session: &Session) -> Result<(Expr, Expr), EmulatorError> {
    for format in [
        "%Y-%m-%d %H:%M:%S%.f %z",
        "%Y-%m-%dT%H:%M:%S%.f%z",
        "%Y-%m-%d %H:%M:%S %z",
    ] {
        if let Ok(datetime) = DateTime::parse_from_str(value, format) {
            let offset = datetime.offset().local_minus_utc() / 60;
            return Ok((
                instant_literal(datetime.timestamp_micros()),
                offset_literal(offset),
            ));
        }
    }
    for format in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(value, format) {
            let zone = session_timezone(session);
            let local = zone.from_local_datetime(&naive).single().ok_or_else(|| {
                EmulatorError::Sql(format!("timestamp '{value}' is ambiguous in {zone}"))
            })?;
            let offset = local.offset().fix().local_minus_utc() / 60;
            return Ok((
                instant_literal(local.timestamp_micros()),
                offset_literal(offset),
            ));
        }
    }
    Err(EmulatorError::Sql(format!(
        "cannot parse TIMESTAMP_TZ value '{value}'"
    )))
}

fn session_timezone(session: &Session) -> Tz {
    session.timezone.parse::<Tz>().unwrap_or(chrono_tz::UTC)
}

fn current_session_offset(session: &Session) -> i32 {
    let zone = session_timezone(session);
    Utc::now()
        .with_timezone(&zone)
        .offset()
        .fix()
        .local_minus_utc()
        / 60
}

fn offset_at_instant(micros: i64, session: &Session) -> i32 {
    let zone = session_timezone(session);
    DateTime::from_timestamp_micros(micros)
        .unwrap_or_default()
        .with_timezone(&zone)
        .offset()
        .fix()
        .local_minus_utc()
        / 60
}

fn instant_literal(micros: i64) -> Expr {
    let value = DateTime::from_timestamp_micros(micros)
        .unwrap_or_default()
        .format("%Y-%m-%d %H:%M:%S%.6f")
        .to_string();
    Expr::Value(Value::SingleQuotedString(value).into())
}

fn offset_literal(minutes: i32) -> Expr {
    Expr::Value(Value::Number(minutes.to_string(), false).into())
}

/// Inline every bind value into a `MERGE` statement's expressions.
///
/// A merge is evaluated as a generated query in which the same written
/// expression can appear in more than one place (a clause predicate decides both
/// the action and the value, and the `ON` condition is repeated per
/// `WHEN NOT MATCHED` branch), so a positional `?` placeholder would be
/// renumbered once per occurrence and no longer line up with the parameters the
/// client sent. Inlining the values first — in the order the statement writes
/// them, which is the order their placeholders were sent in — keeps that
/// correspondence.
///
/// Returns how many bind values were consumed.
pub(super) fn inline_merge_bindings(
    merge: &mut Merge,
    bindings: &DecodedBindings,
) -> Result<usize, EmulatorError> {
    struct Inliner {
        cursor: BindCursor,
        error: Option<EmulatorError>,
        count: usize,
    }

    impl VisitorMut for Inliner {
        type Break = ();

        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
            if self.error.is_some() {
                return ControlFlow::Break(());
            }
            let Expr::Value(value) = expr else {
                return ControlFlow::Continue(());
            };
            let Value::Placeholder(name) = &value.value else {
                return ControlFlow::Continue(());
            };
            let Some(entry) = self.cursor.next(Some(name)) else {
                self.error = Some(EmulatorError::Sql(format!(
                    "missing binding for placeholder '{name}'"
                )));
                return ControlFlow::Break(());
            };
            let replacement = match bind_entry_expr(entry) {
                Ok(replacement) => replacement,
                Err(error) => {
                    self.error = Some(error);
                    return ControlFlow::Break(());
                }
            };
            self.count += 1;
            *expr = replacement;
            ControlFlow::Continue(())
        }
    }

    let mut inliner = Inliner {
        cursor: BindCursor::new(bindings.clone()),
        error: None,
        count: 0,
    };
    // `Merge`'s own visitor order is `table`, `source`, `on`, `clauses`, which
    // is the order the statement writes them in.
    let _ = merge.visit(&mut inliner);
    if let Some(error) = inliner.error {
        return Err(error);
    }
    Ok(inliner.count)
}
