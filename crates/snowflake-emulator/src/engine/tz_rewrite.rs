use std::ops::ControlFlow;

use chrono::{DateTime, NaiveDateTime, Offset, TimeZone};
use chrono_tz::Tz;
use datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, CaseWhen, CastKind, DataType as SqlDataType, Distinct, Expr, Function,
    FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, GroupByExpr, Ident,
    Interval, ObjectName, Query, Select, SelectFlavor, SelectItem, SelectItemQualifiedWildcardKind,
    SetExpr, SetOperator, SetQuantifier, TableAlias, TableAliasColumnDef, TableFactor,
    TableWithJoins, TimezoneInfo, Update, Value, Values, VisitMut, VisitorMut,
    WildcardAdditionalOptions,
};

use super::ast_helpers::function_expr;
use crate::engine::tz_udf;
use crate::error::EmulatorError;
use crate::model::types::HIDDEN_OFFSET_PREFIX;

/// Row source information used while rewriting offset-sensitive SQL.
#[derive(Debug, Clone)]
pub struct TzContext {
    pub table_key: String,
    pub table_name: String,
    pub tz_columns: Vec<String>,
    pub visible_columns: Vec<String>,
    pub session_timezone: Tz,
}

impl TzContext {
    pub fn empty(session_timezone: Tz) -> Self {
        Self {
            table_key: String::new(),
            table_name: String::new(),
            tz_columns: Vec::new(),
            visible_columns: Vec::new(),
            session_timezone,
        }
    }
}

struct TzParts {
    instant: Expr,
    offset: Expr,
    aggregated: bool,
}

pub fn rewrite_update(update: &mut Update, context: &TzContext) {
    let mut visitor = TzVisitor { context };
    let _ = update.visit(&mut visitor);
}

pub fn rewrite_select(select: &mut Select, context: &TzContext) {
    expand_wildcards(select, context);
    let mut visitor = TzVisitor { context };
    let _ = select.visit(&mut visitor);

    let offsets = collect_output_offsets(select, context);
    let distinct = matches!(
        select.distinct,
        Some(Distinct::Distinct) | Some(Distinct::On(_))
    );
    let grouped = distinct || !group_by_is_empty(&select.group_by);
    let wildcard_remains = select.projection.iter().any(is_wildcard);
    if distinct && !offsets.is_empty() && !wildcard_remains {
        let _ = convert_distinct_to_group_by(select);
    }

    let mut additions = Vec::with_capacity(offsets.len());
    for (index, expr, offset) in offsets {
        let offset = if grouped && !expr.aggregated {
            aggregate_expr("MIN", offset)
        } else {
            offset
        };
        let alias = if wildcard_remains {
            format!("{HIDDEN_OFFSET_PREFIX}{}", offset_alias(select, index))
        } else {
            format!("{HIDDEN_OFFSET_PREFIX}#{index}")
        };
        additions.push(SelectItem::ExprWithAlias {
            expr: offset,
            alias: Ident::with_quote('"', alias),
        });
    }
    select.projection.extend(additions);
}

/// Rewrite the source projection of an `INSERT ... SELECT` so that every
/// `TIMESTAMP_TZ` target receives a hidden offset column.
pub fn rewrite_select_for_insert(
    select: &mut Select,
    context: &TzContext,
    targets: &[(usize, String)],
    date_time: Option<&super::dt_rewrite::DtContext>,
) -> Result<(), EmulatorError> {
    expand_wildcards(select, context);
    let mut visitor = TzVisitor { context };
    let _ = select.visit(&mut visitor);

    let distinct = matches!(
        select.distinct,
        Some(Distinct::Distinct) | Some(Distinct::On(_))
    );
    let grouped = distinct || !group_by_is_empty(&select.group_by);
    let mut offsets = Vec::with_capacity(targets.len());
    for (index, target_hidden) in targets {
        let Some(item) = select.projection.get(*index) else {
            return Err(EmulatorError::Sql(format!(
                "INSERT ... SELECT provides {} values but {} are required",
                select.projection.len(),
                index + 1
            )));
        };
        let Some(expr) = projection_expr(item) else {
            return Err(EmulatorError::Unsupported(
                "INSERT ... SELECT with a wildcard source cannot provide hidden TIMESTAMP_TZ \
                 offsets; list the source columns explicitly"
                    .to_string(),
            ));
        };
        // A `TIMESTAMP_TZ`-producing date/time conversion (still written as
        // Snowflake SQL at this point) provides its own instant and offset.
        let converted = date_time
            .and_then(|date_time| super::dt_rewrite::tz_parts_from_snowflake(expr, date_time));
        if let Some((instant, offset)) = converted {
            offsets.push((
                TzParts {
                    instant,
                    offset,
                    aggregated: false,
                },
                target_hidden.clone(),
            ));
            continue;
        }
        // A bare offset-bearing literal is converted to the target's
        // TIMESTAMP_TZ type, so it provides its own offset just like an explicit
        // `'…'::TIMESTAMP_TZ` does. This is specific to an insert target: in a
        // projection a string literal is still just a string.
        if let Some(parts) = literal_tz_parts(expr, context) {
            offsets.push((parts, target_hidden.clone()));
            continue;
        }
        let Some(parts) = tz_parts(context, expr) else {
            let target = target_hidden
                .strip_prefix(HIDDEN_OFFSET_PREFIX)
                .unwrap_or(target_hidden);
            return Err(EmulatorError::Unsupported(format!(
                "INSERT ... SELECT source for TIMESTAMP_TZ target '{target}' does not \
                 provide an offset; use a TIMESTAMP_TZ column or an offset-bearing literal"
            )));
        };
        offsets.push((parts, target_hidden.clone()));
    }
    if distinct && !offsets.is_empty() {
        let _ = convert_distinct_to_group_by(select);
    }
    let mut additions = Vec::with_capacity(offsets.len());
    for (parts, target_hidden) in offsets {
        let offset = if grouped && !parts.aggregated {
            aggregate_expr("MIN", parts.offset)
        } else {
            parts.offset
        };
        additions.push(SelectItem::ExprWithAlias {
            expr: offset,
            alias: crate::model::ident::quote(&target_hidden),
        });
    }
    select.projection.extend(additions);
    Ok(())
}

/// Instant plus offset of a bare offset-bearing string literal, for an insert
/// target that converts the literal to `TIMESTAMP_TZ`.
fn literal_tz_parts(expr: &Expr, context: &TzContext) -> Option<TzParts> {
    let Expr::Value(value) = expr else {
        return None;
    };
    let Value::SingleQuotedString(text) = &value.value else {
        return None;
    };
    let (instant, offset) = parse_literal(text, context)?;
    Some(TzParts {
        instant: tz_from_parts(instant, offset.clone()),
        offset,
        aggregated: false,
    })
}

fn collect_output_offsets(select: &Select, context: &TzContext) -> Vec<(usize, TzParts, Expr)> {
    let mut offsets = Vec::new();
    for (index, item) in select.projection.iter().enumerate() {
        let Some(expr) = projection_expr(item) else {
            continue;
        };
        let Some(parts) = tz_parts(context, expr) else {
            continue;
        };
        let offset = parts.offset.clone();
        offsets.push((index, parts, offset));
    }
    offsets
}

fn projection_expr(item: &SelectItem) -> Option<&Expr> {
    match item {
        SelectItem::UnnamedExpr(expr) => Some(expr),
        SelectItem::ExprWithAlias { expr, .. } => Some(expr),
        SelectItem::ExprWithAliases { expr, .. } => Some(expr),
        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => None,
    }
}

fn offset_alias(select: &Select, index: usize) -> String {
    match select.projection.get(index) {
        Some(SelectItem::ExprWithAlias { alias, .. }) => alias.value.clone(),
        Some(item) => {
            if let Some(expr) = projection_expr(item)
                && let Some((_, column)) = direct_column_parts(expr)
            {
                return column;
            }
            format!("column_{index}")
        }
        None => format!("column_{index}"),
    }
}

fn group_by_is_empty(group_by: &GroupByExpr) -> bool {
    match group_by {
        GroupByExpr::Expressions(expressions, _) => expressions.is_empty(),
        GroupByExpr::All(_) => false,
    }
}

fn convert_distinct_to_group_by(select: &mut Select) -> bool {
    let Some(expressions) = select
        .projection
        .iter()
        .map(|item| projection_expr(item).cloned())
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    select.group_by = GroupByExpr::Expressions(expressions, Vec::new());
    select.distinct = None;
    true
}

fn is_wildcard(item: &SelectItem) -> bool {
    matches!(
        item,
        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
    )
}

fn expand_wildcards(select: &mut Select, context: &TzContext) {
    if context.visible_columns.is_empty() {
        return;
    }
    let mut expanded = Vec::new();
    for item in select.projection.drain(..) {
        match item {
            SelectItem::Wildcard(options) if !wildcard_has_options(&options) => {
                for column in &context.visible_columns {
                    expanded.push(SelectItem::ExprWithAlias {
                        expr: Expr::Identifier(crate::model::ident::quote(column)),
                        alias: crate::model::ident::quote(column),
                    });
                }
            }
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                options,
            ) if !wildcard_has_options(&options) => {
                let qualifier = name
                    .0
                    .iter()
                    .filter_map(|part| part.as_ident().map(|ident| ident.value.clone()))
                    .next_back();
                for column in &context.visible_columns {
                    let expr = match &qualifier {
                        Some(qualifier) => Expr::CompoundIdentifier(vec![
                            crate::model::ident::quote(qualifier),
                            crate::model::ident::quote(column),
                        ]),
                        None => Expr::Identifier(crate::model::ident::quote(column)),
                    };
                    expanded.push(SelectItem::ExprWithAlias {
                        expr,
                        alias: crate::model::ident::quote(column),
                    });
                }
            }
            other => expanded.push(other),
        }
    }
    select.projection = expanded;
}

fn wildcard_has_options(options: &WildcardAdditionalOptions) -> bool {
    options.opt_ilike.is_some()
        || options.opt_exclude.is_some()
        || options.opt_except.is_some()
        || options.opt_replace.is_some()
        || options.opt_rename.is_some()
        || options.opt_alias.is_some()
}

struct TzVisitor<'a> {
    context: &'a TzContext,
}

impl VisitorMut for TzVisitor<'_> {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Some(rewritten) = rewrite_expr(expr, self.context) {
            *expr = rewritten;
        }
        ControlFlow::Continue(())
    }
}

fn rewrite_expr(expr: &Expr, context: &TzContext) -> Option<Expr> {
    match expr {
        Expr::Extract {
            field, expr: inner, ..
        } => {
            let parts = tz_parts(context, inner)?;
            Some(tz_udf::tz_extract_expr(
                parts.instant,
                parts.offset,
                &field.to_string(),
            ))
        }
        Expr::Cast {
            kind,
            expr: inner,
            data_type,
            ..
        } => {
            // A tolerant `TRY_CAST(... AS TIMESTAMP_TZ)` needs the offset-aware
            // instant/offset pair produced by the date/time layer (which has the
            // tolerant twin), so leave it for that pass rather than turning it
            // into a strict cast_to_ntz here.
            if is_tz(data_type) && matches!(kind, CastKind::TryCast | CastKind::SafeCast) {
                return None;
            }
            if is_tz(data_type) {
                if let Some(parts) = tz_parts(context, inner) {
                    return Some(parts.instant);
                }
                if let Some((instant, offset)) = literal_parts(inner, context) {
                    return Some(tz_from_parts(instant, offset));
                }
                let value = cast_to_ntz((**inner).clone());
                let offset = ntz_offset(value.clone(), context);
                return Some(tz_from_parts(value, offset));
            }
            if is_ntz(data_type) {
                let parts = tz_parts(context, inner)?;
                return Some(function_expr(
                    "sf_tz_to_ntz",
                    vec![parts.instant, parts.offset],
                ));
            }
            if is_date(data_type) {
                let parts = tz_parts(context, inner)?;
                return Some(function_expr(
                    "sf_tz_to_date",
                    vec![parts.instant, parts.offset],
                ));
            }
            if is_varchar(data_type) {
                let parts = tz_parts(context, inner)?;
                return Some(function_expr(
                    "sf_tz_to_char",
                    vec![parts.instant, parts.offset, Expr::Value(Value::Null.into())],
                ));
            }
            None
        }
        Expr::TypedString(typed) if is_tz(&typed.data_type) => {
            let value = match &typed.value.value {
                Value::SingleQuotedString(value) => value.clone(),
                other => other.to_string(),
            };
            let (instant, offset) = parse_literal(&value, context)?;
            Some(tz_from_parts(instant, offset))
        }
        Expr::Function(function) => rewrite_function(function, context),
        Expr::BinaryOp { left, op, right } => rewrite_interval(left, op, right, context),
        _ => None,
    }
}

fn rewrite_interval(
    left: &Expr,
    op: &BinaryOperator,
    right: &Expr,
    context: &TzContext,
) -> Option<Expr> {
    if !matches!(op, BinaryOperator::Plus | BinaryOperator::Minus) {
        return None;
    }
    let Expr::Interval(interval) = right else {
        return None;
    };
    let parts = tz_parts(context, left)?;
    let (part, mut amount) = interval_parts(interval)?;
    if matches!(op, BinaryOperator::Minus) {
        amount = negate_amount(amount);
    }
    Some(function_expr(
        "sf_tz_dateadd",
        vec![
            parts.instant,
            parts.offset,
            Expr::Value(Value::SingleQuotedString(part).into()),
            amount,
        ],
    ))
}

fn rewrite_function(function: &Function, context: &TzContext) -> Option<Expr> {
    let name = function.name.to_string().to_uppercase();
    match name.as_str() {
        "TIMEZONE_HOUR" | "TIMEZONE_MINUTE" => {
            let inner = function_args(function).into_iter().next()?;
            let parts = tz_parts(context, inner)?;
            let udf = if name == "TIMEZONE_HOUR" {
                "sf_tz_timezone_hour"
            } else {
                "sf_tz_timezone_minute"
            };
            Some(function_expr(udf, vec![parts.offset]))
        }
        "DATE_PART" => {
            let args = function_args(function);
            let part = string_literal(args.first()?)?;
            let inner = args.get(1)?;
            let parts = tz_parts(context, inner)?;
            Some(tz_udf::tz_extract_expr(parts.instant, parts.offset, &part))
        }
        "DATE_TRUNC" => {
            let args = function_args(function);
            let part = string_literal(args.first()?)?;
            let inner = args.get(1)?;
            let parts = tz_parts(context, inner)?;
            Some(function_expr(
                "sf_tz_date_trunc",
                vec![
                    parts.instant,
                    parts.offset,
                    Expr::Value(Value::SingleQuotedString(part).into()),
                ],
            ))
        }
        "DATEADD" | "TIMESTAMPADD" => {
            let args = function_args(function);
            let part = string_literal(args.first()?)?;
            let amount = args.get(1)?;
            let inner = args.get(2)?;
            let parts = tz_parts(context, inner)?;
            Some(function_expr(
                "sf_tz_dateadd",
                vec![
                    parts.instant,
                    parts.offset,
                    Expr::Value(Value::SingleQuotedString(part).into()),
                    (*amount).clone(),
                ],
            ))
        }
        "DATEDIFF" | "TIMESTAMPDIFF" => {
            let args = function_args(function);
            let part = string_literal(args.first()?)?;
            let left = args.get(1)?;
            let right = args.get(2)?;
            let left = tz_parts(context, left)?;
            let right = tz_parts(context, right)?;
            Some(function_expr(
                "sf_tz_datediff",
                vec![
                    Expr::Value(Value::SingleQuotedString(part).into()),
                    left.instant,
                    left.offset,
                    right.instant,
                    right.offset,
                ],
            ))
        }
        // The rest of the date/time family needs the *wallclock* of a
        // `TIMESTAMP_TZ` argument (the value's own offset), not its UTC instant.
        // Substituting `sf_tz_to_ntz(instant, offset)` gives the UDF that, and a
        // function that returns the same timestamp kind is wrapped back into
        // instant + offset so the projection keeps the hidden offset column.
        "ADD_MONTHS" => rewrite_wallclock_call(function, context, Wallclock::SameType),
        "LAST_DAY"
        | "NEXT_DAY"
        | "PREVIOUS_DAY"
        | "DAYNAME"
        | "MONTHNAME"
        | "MONTHS_BETWEEN"
        | "TO_DATE"
        | "DATE"
        | "TRY_TO_DATE"
        | "TO_TIME"
        | "TIME"
        | "TRY_TO_TIME"
        | "TO_TIMESTAMP_NTZ"
        | "TRY_TO_TIMESTAMP_NTZ" => rewrite_wallclock_call(function, context, Wallclock::Plain),
        "TO_TIMESTAMP_TZ" | "TRY_TO_TIMESTAMP_TZ" => {
            // TZ → TZ is the value itself; keep its instant and offset.
            let inner = function_args(function).into_iter().next()?;
            let parts = tz_parts(context, inner)?;
            Some(tz_from_parts(parts.instant, parts.offset))
        }
        "TO_TIMESTAMP_LTZ" | "TRY_TO_TIMESTAMP_LTZ" | "TO_TIMESTAMP" | "TRY_TO_TIMESTAMP" => {
            // LTZ keeps the UTC instant, and the bare `TO_TIMESTAMP` mapping is
            // resolved later by the date/time rewrite, which knows the session's
            // `TIMESTAMP_TYPE_MAPPING`.
            None
        }
        "TO_CHAR" | "TO_VARCHAR" => {
            let args = function_args(function);
            let inner = args.first()?;
            let parts = tz_parts(context, inner)?;
            let format = match args.get(1) {
                Some(expr) => (*expr).clone(),
                None => Expr::Value(Value::Null.into()),
            };
            Some(function_expr(
                "sf_tz_to_char",
                vec![parts.instant, parts.offset, format],
            ))
        }
        _ => None,
    }
}

/// The hidden offset that belongs with a `TIMESTAMP_TZ` value.
///
/// Recognises the same shapes as the `INSERT`/`UPDATE` plumbing: a
/// `TIMESTAMP_TZ`-producing date/time conversion, a `TIMESTAMP_TZ` column of
/// `context`'s table, or an offset-bearing literal. `None` means the value
/// carries no offset information, so the caller decides what to store.
pub fn value_offset(
    context: &TzContext,
    expr: &Expr,
    date_time: &super::dt_rewrite::DtContext,
) -> Option<Expr> {
    if let Some((_, offset)) = super::dt_rewrite::tz_parts_from_snowflake(expr, date_time) {
        return Some(offset);
    }
    if let Some(parts) = tz_parts(context, expr) {
        return Some(parts.offset);
    }
    // A bare string carries the offset it was written with when it has one.
    let mut inner = expr;
    while let Expr::Nested(nested) = inner {
        inner = nested;
    }
    let Expr::Value(value) = inner else {
        return None;
    };
    let text = match &value.value {
        Value::SingleQuotedString(text) => text,
        _ => return None,
    };
    parse_literal(text, context).map(|(_, offset)| offset)
}

/// Recognize expressions that produce a `TIMESTAMP_TZ` value and return the
/// instant plus the offset that should be displayed for it.
fn tz_parts(context: &TzContext, expr: &Expr) -> Option<TzParts> {
    // A date/time conversion that produces a `TIMESTAMP_TZ` already carries its
    // instant and offset as two expressions; recognising it here is what gives
    // `INSERT … SELECT` and `UPDATE` the hidden offset column for such a value.
    if let Some((instant, offset)) = super::dt_rewrite::tz_parts(expr) {
        return Some(TzParts {
            instant,
            offset,
            aggregated: false,
        });
    }
    match expr {
        Expr::Identifier(identifier) => direct_parts(context, None, &identifier.value),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            direct_parts(context, Some(&parts[0].value), &parts[1].value)
        }
        Expr::Nested(inner) => tz_parts(context, inner),
        Expr::Cast {
            kind,
            expr: inner,
            data_type,
            ..
        } if is_tz(data_type) && !matches!(kind, CastKind::TryCast | CastKind::SafeCast) => {
            if let Some(parts) = tz_parts(context, inner) {
                return Some(parts);
            }
            let (instant, offset) = literal_parts(inner, context)?;
            Some(TzParts {
                instant: tz_from_parts(instant, offset.clone()),
                offset,
                aggregated: false,
            })
        }
        Expr::TypedString(typed) if is_tz(&typed.data_type) => {
            let value = match &typed.value.value {
                Value::SingleQuotedString(value) => value.clone(),
                other => other.to_string(),
            };
            let (instant, offset) = parse_literal(&value, context)?;
            Some(TzParts {
                instant: tz_from_parts(instant, offset.clone()),
                offset,
                aggregated: false,
            })
        }
        Expr::Function(function) => tz_parts_function(context, function),
        Expr::Case {
            case_token,
            end_token,
            operand,
            conditions,
            else_result,
        } => tz_parts_case(
            context,
            case_token,
            end_token,
            operand.as_deref(),
            conditions,
            else_result.as_deref(),
        ),
        Expr::BinaryOp { left, op, right } => {
            if !matches!(op, BinaryOperator::Plus | BinaryOperator::Minus) {
                return None;
            }
            let Expr::Interval(interval) = &**right else {
                return None;
            };
            let parts = tz_parts(context, left)?;
            let (part, mut amount) = interval_parts(interval)?;
            if matches!(op, BinaryOperator::Minus) {
                amount = negate_amount(amount);
            }
            Some(TzParts {
                instant: function_expr(
                    "sf_tz_dateadd",
                    vec![
                        parts.instant,
                        parts.offset.clone(),
                        Expr::Value(Value::SingleQuotedString(part).into()),
                        amount,
                    ],
                ),
                offset: parts.offset,
                aggregated: false,
            })
        }
        _ => None,
    }
}

fn tz_parts_function(context: &TzContext, function: &Function) -> Option<TzParts> {
    let name = function.name.to_string().to_uppercase();
    let args = function_args(function);
    match name.as_str() {
        "MIN" | "MAX" => {
            let parts = tz_parts(context, args.first()?)?;
            Some(TzParts {
                instant: Expr::Function(function.clone()),
                offset: windowed_min_offset(function, parts.offset),
                aggregated: function.over.is_none(),
            })
        }
        "SF_TZ_DATEADD" | "SF_TZ_DATE_TRUNC" => {
            let offset = args.get(1)?;
            Some(TzParts {
                instant: Expr::Function(function.clone()),
                offset: (*offset).clone(),
                aggregated: false,
            })
        }
        "SF_TZ_FROM_PARTS" => {
            let offset = args.get(1)?;
            Some(TzParts {
                instant: Expr::Function(function.clone()),
                offset: (*offset).clone(),
                aggregated: false,
            })
        }
        "COALESCE" | "NVL" | "IFNULL" => tz_parts_coalesce(context, &args),
        _ => None,
    }
}

fn tz_parts_coalesce(context: &TzContext, args: &[&Expr]) -> Option<TzParts> {
    let parts = args
        .iter()
        .map(|arg| tz_parts(context, arg))
        .collect::<Option<Vec<_>>>()?;
    if parts.is_empty() {
        return None;
    }
    let instant = function_expr(
        "COALESCE",
        parts.iter().map(|part| part.instant.clone()).collect(),
    );
    let offset = coalesce_offset(&parts, 0);
    Some(TzParts {
        instant,
        offset,
        aggregated: false,
    })
}

fn coalesce_offset(parts: &[TzParts], index: usize) -> Expr {
    let part = &parts[index];
    if index + 1 == parts.len() {
        return part.offset.clone();
    }
    Expr::Case {
        case_token: AttachedToken::empty(),
        end_token: AttachedToken::empty(),
        operand: None,
        conditions: vec![CaseWhen {
            condition: Expr::IsNotNull(Box::new(part.instant.clone())),
            result: part.offset.clone(),
        }],
        else_result: Some(Box::new(coalesce_offset(parts, index + 1))),
    }
}

fn tz_parts_case(
    context: &TzContext,
    case_token: &AttachedToken,
    end_token: &AttachedToken,
    operand: Option<&Expr>,
    conditions: &[CaseWhen],
    else_result: Option<&Expr>,
) -> Option<TzParts> {
    let mut instant_conditions = Vec::with_capacity(conditions.len());
    let mut offset_conditions = Vec::with_capacity(conditions.len());
    let mut else_parts = None;
    for when in conditions {
        let parts = tz_parts(context, &when.result)?;
        instant_conditions.push(CaseWhen {
            condition: when.condition.clone(),
            result: parts.instant,
        });
        offset_conditions.push(CaseWhen {
            condition: when.condition.clone(),
            result: parts.offset,
        });
    }
    if let Some(else_result) = else_result {
        let parts = tz_parts(context, else_result)?;
        else_parts = Some(parts);
    }
    let instant = Expr::Case {
        case_token: case_token.clone(),
        end_token: end_token.clone(),
        operand: operand.cloned().map(Box::new),
        conditions: instant_conditions,
        else_result: else_parts
            .as_ref()
            .map(|parts| Box::new(parts.instant.clone())),
    };
    let offset = Expr::Case {
        case_token: case_token.clone(),
        end_token: end_token.clone(),
        operand: operand.cloned().map(Box::new),
        conditions: offset_conditions,
        else_result: else_parts.map(|parts| Box::new(parts.offset)),
    };
    Some(TzParts {
        instant,
        offset,
        aggregated: false,
    })
}

fn direct_parts(context: &TzContext, qualifier: Option<&str>, column: &str) -> Option<TzParts> {
    if !column_matches(context, qualifier, column) {
        return None;
    }
    let column = column.to_lowercase();
    let hidden = format!("{HIDDEN_OFFSET_PREFIX}{column}");
    Some(TzParts {
        instant: qualified_expr(qualifier, &column),
        offset: qualified_expr(qualifier, &hidden),
        aggregated: false,
    })
}

fn column_matches(context: &TzContext, qualifier: Option<&str>, column: &str) -> bool {
    if let Some(qualifier) = qualifier
        && !context.table_key.is_empty()
        && !qualifier.eq_ignore_ascii_case(&context.table_key)
        && !qualifier.eq_ignore_ascii_case(&context.table_name)
    {
        return false;
    }
    context
        .tz_columns
        .iter()
        .any(|candidate| candidate.eq_ignore_ascii_case(column))
}

fn direct_column_parts(expr: &Expr) -> Option<(Option<String>, String)> {
    match expr {
        Expr::Identifier(identifier) => Some((None, identifier.value.clone())),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            Some((Some(parts[0].value.clone()), parts[1].value.clone()))
        }
        _ => None,
    }
}

fn qualified_expr(qualifier: Option<&str>, column: &str) -> Expr {
    // A storage key can carry characters an unquoted identifier cannot
    // (`a~…` for a second spelling of one key, a dot or space from a quoted
    // column); quoting keeps the generated SQL parseable and matches the plan's
    // field name exactly. The lowercase pass after this rewrite folds any
    // quoted qualifier to the same storage form; the `UPDATE … FROM` path
    // builds SQL after that pass, so fold the qualifier here as well.
    let column = crate::model::ident::quote(column);
    match qualifier {
        Some(qualifier) => Expr::CompoundIdentifier(vec![
            crate::model::ident::quote(&qualifier.to_lowercase()),
            column,
        ]),
        None => Expr::Identifier(column),
    }
}

fn aggregate_expr(name: &str, argument: Expr) -> Expr {
    function_expr(name, vec![argument])
}

/// Build `MIN(<offset-expression>)`, preserving a window, filter, DISTINCT, or
/// WITHIN GROUP clause from the original aggregate.
fn windowed_min_offset(function: &Function, offset: Expr) -> Expr {
    let mut function = function.clone();
    function.name = ObjectName::from(vec![Ident::new("MIN")]);
    if let FunctionArguments::List(list) = &mut function.args
        && let Some(argument) = list
            .args
            .iter_mut()
            .find(|argument| matches!(argument, FunctionArg::Unnamed(_)))
    {
        *argument = FunctionArg::Unnamed(FunctionArgExpr::Expr(offset));
    }
    Expr::Function(function)
}

/// What a function does with the wallclock it is handed.
#[derive(Clone, Copy)]
enum Wallclock {
    /// Returns a timestamp of the same kind as its argument (`ADD_MONTHS`).
    SameType,
    /// Returns a date, a name, a number or a string.
    Plain,
}

/// Replace every `TIMESTAMP_TZ` argument with the wallclock in its own offset.
fn rewrite_wallclock_call(
    function: &Function,
    context: &TzContext,
    result: Wallclock,
) -> Option<Expr> {
    let args = function_args(function);
    let mut converted = Vec::with_capacity(args.len());
    let mut offset: Option<Expr> = None;
    let mut converted_any = false;
    for argument in &args {
        match tz_parts(context, argument) {
            Some(parts) => {
                converted_any = true;
                if offset.is_none() {
                    offset = Some(parts.offset.clone());
                }
                converted.push(function_expr(
                    "sf_tz_to_ntz",
                    vec![parts.instant, parts.offset],
                ));
            }
            None => converted.push((*argument).clone()),
        }
    }
    if !converted_any {
        return None;
    }
    let call = Expr::Function(Function {
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            clauses: Vec::new(),
            args: converted
                .into_iter()
                .map(|expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)))
                .collect(),
        }),
        ..function.clone()
    });
    match result {
        Wallclock::SameType => {
            // The function returned a wallclock; the TZ value needs the instant
            // back (`wallclock - offset`) plus the offset it came with.
            let offset = offset?;
            let instant = function_expr("sf_tz_to_instant", vec![call, offset.clone()]);
            Some(tz_from_parts(instant, offset))
        }
        Wallclock::Plain => Some(call),
    }
}

fn tz_from_parts(instant: Expr, offset: Expr) -> Expr {
    function_expr("sf_tz_from_parts", vec![instant, offset])
}

fn literal_parts(expr: &Expr, context: &TzContext) -> Option<(Expr, Expr)> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(value) => parse_literal(value, context),
            _ => None,
        },
        Expr::TypedString(typed) => match &typed.value.value {
            Value::SingleQuotedString(value) => parse_literal(value, context),
            other => parse_literal(&other.to_string(), context),
        },
        Expr::Nested(inner) => literal_parts(inner, context),
        _ => None,
    }
}

fn parse_literal(value: &str, context: &TzContext) -> Option<(Expr, Expr)> {
    for format in [
        "%Y-%m-%d %H:%M:%S%.f %z",
        "%Y-%m-%dT%H:%M:%S%.f%z",
        "%Y-%m-%d %H:%M:%S %z",
    ] {
        if let Ok(datetime) = DateTime::parse_from_str(value, format) {
            let offset = datetime.offset().local_minus_utc() / 60;
            return Some((
                cast_to_ntz(Expr::Value(
                    Value::SingleQuotedString(instant_string(datetime.timestamp_micros())).into(),
                )),
                offset_literal(offset),
            ));
        }
    }
    for format in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(value, format) {
            let local = context
                .session_timezone
                .from_local_datetime(&naive)
                .single()?;
            let offset = local.offset().fix().local_minus_utc() / 60;
            return Some((
                cast_to_ntz(Expr::Value(
                    Value::SingleQuotedString(instant_string(local.timestamp_micros())).into(),
                )),
                offset_literal(offset),
            ));
        }
    }
    None
}

fn instant_string(micros: i64) -> String {
    DateTime::from_timestamp_micros(micros)
        .unwrap_or_default()
        .format("%Y-%m-%d %H:%M:%S%.6f")
        .to_string()
}

fn offset_literal(minutes: i32) -> Expr {
    Expr::Value(Value::Number(minutes.to_string(), false).into())
}

fn cast_to_ntz(expr: Expr) -> Expr {
    Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(expr),
        data_type: SqlDataType::Timestamp(None, TimezoneInfo::None),
        array: false,
        format: None,
    }
}

fn ntz_offset(value: Expr, context: &TzContext) -> Expr {
    function_expr(
        "sf_tz_ntz_offset",
        vec![
            value,
            Expr::Value(Value::SingleQuotedString(context.session_timezone.to_string()).into()),
        ],
    )
}

fn function_args(function: &Function) -> Vec<&Expr> {
    match &function.args {
        FunctionArguments::List(list) => list
            .args
            .iter()
            .filter_map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn interval_parts(interval: &Interval) -> Option<(String, Expr)> {
    if let Some(field) = &interval.leading_field {
        return Some((field.to_string(), interval_amount(interval)?));
    }
    let Expr::Value(value) = interval.value.as_ref() else {
        return None;
    };
    let Value::SingleQuotedString(text) = &value.value else {
        return None;
    };
    let mut parts = text.split_whitespace();
    let amount = parts.next()?.parse::<i64>().ok()?;
    let part = parts.next()?.to_string();
    Some((
        part,
        Expr::Value(Value::Number(amount.to_string(), false).into()),
    ))
}

fn interval_amount(interval: &Interval) -> Option<Expr> {
    match interval.value.as_ref() {
        Expr::Value(value) => match &value.value {
            Value::Number(number, _) => {
                Some(Expr::Value(Value::Number(number.clone(), false).into()))
            }
            Value::SingleQuotedString(number) => {
                let number = number.parse::<i64>().ok()?;
                Some(Expr::Value(Value::Number(number.to_string(), false).into()))
            }
            _ => None,
        },
        Expr::UnaryOp {
            op: datafusion::sql::sqlparser::ast::UnaryOperator::Minus,
            expr,
        } => Some(negate_amount(interval_amount_value(expr)?)),
        _ => None,
    }
}

fn interval_amount_value(expr: &Expr) -> Option<Expr> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(number, _) => {
                Some(Expr::Value(Value::Number(number.clone(), false).into()))
            }
            Value::SingleQuotedString(number) => {
                let number = number.parse::<i64>().ok()?;
                Some(Expr::Value(Value::Number(number.to_string(), false).into()))
            }
            _ => None,
        },
        _ => None,
    }
}

fn negate_amount(amount: Expr) -> Expr {
    if let Expr::Value(value) = &amount
        && let Value::Number(number, _) = &value.value
        && let Ok(number) = number.parse::<i64>()
    {
        return Expr::Value(Value::Number((-number).to_string(), false).into());
    }
    Expr::UnaryOp {
        op: datafusion::sql::sqlparser::ast::UnaryOperator::Minus,
        expr: Box::new(amount),
    }
}

/// A date/time part argument: Snowflake accepts it quoted (`'day'`) or bare
/// (`day`), and a bare part parses into an identifier.
fn string_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(value) => Some(value.clone()),
            _ => None,
        },
        Expr::Identifier(identifier) => Some(identifier.value.clone()),
        Expr::CompoundIdentifier(parts) => parts.last().map(|ident| ident.value.clone()),
        _ => None,
    }
}

fn is_ntz(data_type: &SqlDataType) -> bool {
    match data_type {
        SqlDataType::TimestampNtz(_) => true,
        SqlDataType::Timestamp(_, timezone) => {
            matches!(timezone, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone)
        }
        SqlDataType::Custom(name, _) => name.to_string().eq_ignore_ascii_case("TIMESTAMP_NTZ"),
        _ => false,
    }
}

fn is_tz(data_type: &SqlDataType) -> bool {
    match data_type {
        SqlDataType::Timestamp(_, timezone) => {
            matches!(timezone, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz)
        }
        SqlDataType::Custom(name, _) => name.to_string().eq_ignore_ascii_case("TIMESTAMP_TZ"),
        _ => false,
    }
}

fn is_date(data_type: &SqlDataType) -> bool {
    matches!(data_type, SqlDataType::Date)
}

fn is_varchar(data_type: &SqlDataType) -> bool {
    matches!(
        data_type,
        SqlDataType::Varchar(_)
            | SqlDataType::Text
            | SqlDataType::String(_)
            | SqlDataType::Char(_)
            | SqlDataType::Character(_)
    )
}

/// Rewrite a set operation so the hidden `TIMESTAMP_TZ` offset columns do not
/// change its result.
///
/// The hidden columns let a projected `TIMESTAMP_TZ` keep the offset it was
/// stored with, but they must not take part in set semantics: Snowflake
/// compares `TIMESTAMP_TZ` values "based on their times in UTC"
/// (`sql-reference/data-types-datetime`), so two rows that differ only in their
/// offset are the same row for `UNION [DISTINCT]`, `INTERSECT` and `EXCEPT`.
///
/// Each rewrite keeps one row per distinct value and picks the deterministic
/// `MIN(offset)` for display, which is what `UNION DISTINCT` already did.
pub fn normalize_set_operation(body: &mut SetExpr) {
    let SetExpr::SetOperation {
        op, set_quantifier, ..
    } = body
    else {
        return;
    };
    match op {
        SetOperator::Union
            if matches!(
                set_quantifier,
                SetQuantifier::None
                    | SetQuantifier::Distinct
                    | SetQuantifier::ByName
                    | SetQuantifier::DistinctByName
            ) =>
        {
            normalize_union_distinct(body);
        }
        SetOperator::Intersect | SetOperator::Except => normalize_intersect_except(body),
        _ => {}
    }
}

/// `UNION [DISTINCT] [BY NAME]`: a `GROUP BY` over the visible columns with
/// `MIN(offset)` per group, so only the user-visible values form the dedupe key.
pub fn normalize_union_distinct(body: &mut SetExpr) {
    let SetExpr::SetOperation {
        left,
        right,
        op: SetOperator::Union,
        set_quantifier,
    } = body
    else {
        return;
    };
    let by_name = matches!(
        set_quantifier,
        SetQuantifier::ByName | SetQuantifier::DistinctByName
    );
    let naming = if by_name {
        BranchNaming::Name
    } else {
        BranchNaming::Position
    };
    let columns = {
        let Some(left_select) = branch_select(left) else {
            return;
        };
        let Some(left_branch) = inspect_branch(left_select) else {
            return;
        };
        let Some(right_select) = branch_select(right) else {
            return;
        };
        let Some(right_branch) = inspect_branch(right_select) else {
            return;
        };
        let Some(columns) = combined_columns(&left_branch, &right_branch, naming, by_name) else {
            return;
        };
        // Without hidden offsets there is nothing to keep out of the comparison.
        if columns.hidden.is_empty() {
            return;
        }
        apply_branch_aliases(left_select, &left_branch, naming);
        apply_branch_aliases(right_select, &right_branch, naming);
        columns
    };

    let mut projection = Vec::with_capacity(columns.visible.len() + columns.hidden.len());
    for (index, name) in columns.visible.iter().enumerate() {
        // A by-name union names its output after the columns themselves; a
        // positional one after `__sf_union_col_<index>`.
        let expr = if by_name {
            Expr::Identifier(Ident::with_quote('"', name.clone()))
        } else {
            Expr::Identifier(Ident::new(union_column(index)))
        };
        projection.push(SelectItem::ExprWithAlias {
            expr,
            alias: Ident::with_quote('"', name.clone()),
        });
    }
    for hidden_name in &columns.hidden {
        projection.push(SelectItem::ExprWithAlias {
            expr: aggregate_expr("MIN", Expr::Identifier(Ident::with_quote('"', hidden_name))),
            alias: Ident::with_quote('"', hidden_name),
        });
    }

    // `UNION BY NAME` derives its schema by walking the inputs' fields in order,
    // so the offsets can sit between two visible columns; name the derived
    // table's columns positionally to match.
    let aliases = columns.derived.as_ref().map(|order| {
        order
            .iter()
            .map(|name| TableAliasColumnDef {
                name: Ident::with_quote('"', name.clone()),
                data_type: None,
            })
            .collect::<Vec<_>>()
    });
    let group_by = GroupByExpr::Expressions(
        columns
            .visible
            .iter()
            .enumerate()
            .map(|(index, name)| {
                if by_name {
                    Expr::Identifier(Ident::with_quote('"', name.clone()))
                } else {
                    Expr::Identifier(Ident::new(union_column(index)))
                }
            })
            .collect(),
        Vec::new(),
    );

    // The grouping below does the deduplication, so the union inside the
    // derived table does not have to repeat it. `BY NAME` has to survive as
    // `ALL BY NAME`, otherwise the union would match columns by position.
    if let SetExpr::SetOperation { set_quantifier, .. } = body {
        *set_quantifier = if by_name {
            SetQuantifier::AllByName
        } else {
            SetQuantifier::All
        };
    }
    let original = take_set_operation(body);
    let derived = derived_table(original, "__sf_union", aliases);
    let select = simple_select(projection, vec![derived], None, group_by);
    *body = SetExpr::Select(Box::new(select));
}

/// `INTERSECT` / `EXCEPT` compare every projected column, including the hidden
/// offsets, so two rows for the same instant with a different offset never
/// match. Snowflake compares `TIMESTAMP_TZ` values "based on their times in UTC"
/// (`sql-reference/data-types-datetime`), so both branches' offsets are replaced
/// by a constant: the operator then compares the visible values only and its
/// existing duplicate elimination is right, because `INTERSECT` and `EXCEPT`
/// take no `ALL` in Snowflake's grammar.
///
/// Which offset a set operation reports for a value that occurs with several
/// offsets is not documented; the surviving rows are reported in UTC here, the
/// same choice `UNION DISTINCT` makes when it picks `MIN(offset)`.
fn normalize_intersect_except(body: &mut SetExpr) {
    let SetExpr::SetOperation {
        left, right, op, ..
    } = body
    else {
        return;
    };
    if !matches!(op, SetOperator::Intersect | SetOperator::Except) {
        return;
    }
    let Some(left_select) = branch_select(left) else {
        return;
    };
    let Some(left_branch) = inspect_branch(left_select) else {
        return;
    };
    let Some(right_select) = branch_select(right) else {
        return;
    };
    let Some(right_branch) = inspect_branch(right_select) else {
        return;
    };
    if left_branch.hidden.is_empty()
        || left_branch.names.len() != right_branch.names.len()
        || left_branch.hidden.len() != right_branch.hidden.len()
    {
        return;
    }
    zero_hidden_offsets(left_select, left_branch.names.len());
    zero_hidden_offsets(right_select, right_branch.names.len());
}

/// Replace a branch's hidden offset expressions with `0`, keeping the columns so
/// the operator still lines up positionally.
fn zero_hidden_offsets(select: &mut Select, visible_count: usize) {
    for item in select.projection.iter_mut().skip(visible_count) {
        if let SelectItem::ExprWithAlias { expr, .. } = item {
            *expr = Expr::Value(Value::Number("0".to_string(), false).into());
        }
    }
}

/// How a branch's projection is aliased before its union/intersection.
#[derive(Clone, Copy, PartialEq)]
enum BranchNaming {
    /// By position: `__sf_union_col_<index>`.
    Position,
    /// By name (`UNION BY NAME`): the column's own name, so the two branches line
    /// up by identifier instead of by position.
    Name,
}

struct SetBranch {
    names: Vec<String>,
    hidden: Vec<String>,
}

/// Read a branch's visible names and hidden offsets without changing it.
fn inspect_branch(select: &Select) -> Option<SetBranch> {
    let visible_count = select
        .projection
        .iter()
        .take_while(|item| !is_hidden_output(item))
        .count();
    if visible_count == 0 {
        return None;
    }
    let names = select
        .projection
        .iter()
        .take(visible_count)
        .enumerate()
        .map(|(index, item)| visible_output_name(item, index))
        .collect::<Option<Vec<_>>>()?;
    let hidden = select
        .projection
        .iter()
        .skip(visible_count)
        .map(|item| match item {
            SelectItem::ExprWithAlias { alias, .. }
                if alias.value.starts_with(HIDDEN_OFFSET_PREFIX) =>
            {
                Some(alias.value.clone())
            }
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    Some(SetBranch { names, hidden })
}

/// The hidden offset columns as they must be named for the two branches to line
/// up, or `None` when the branch cannot be rewritten.
fn hidden_names(branch: &SetBranch, naming: BranchNaming) -> Option<Vec<String>> {
    match naming {
        BranchNaming::Position => Some(branch.hidden.clone()),
        BranchNaming::Name => {
            if has_duplicate_names(&branch.names) {
                return None;
            }
            branch
                .hidden
                .iter()
                .map(|hidden| {
                    match hidden
                        .strip_prefix(HIDDEN_OFFSET_PREFIX)
                        .and_then(|rest| rest.strip_prefix('#'))
                    {
                        Some(position) => position
                            .parse::<usize>()
                            .ok()
                            .and_then(|position| branch.names.get(position))
                            .map(|name| format!("{HIDDEN_OFFSET_PREFIX}{name}")),
                        // A hidden offset already named after its column (the
                        // wildcard and `INSERT ... SELECT` paths) needs no rename.
                        None => Some(hidden.clone()),
                    }
                })
                .collect()
        }
    }
}

/// The columns the rewritten union produces.
struct UnionColumns {
    /// Visible names, in output order.
    visible: Vec<String>,
    /// Hidden offset names, in output order.
    hidden: Vec<String>,
    /// `UNION BY NAME` only: the order the derived table's columns appear in.
    /// The union derives its schema by walking each input's fields in order, so
    /// hidden offsets from the first branch precede columns only the second one
    /// has.
    derived: Option<Vec<String>>,
}

fn combined_columns(
    left: &SetBranch,
    right: &SetBranch,
    naming: BranchNaming,
    by_name: bool,
) -> Option<UnionColumns> {
    let left_hidden = hidden_names(left, naming)?;
    let right_hidden = hidden_names(right, naming)?;
    if !by_name {
        if left.names.len() != right.names.len() || left_hidden != right_hidden {
            return None;
        }
        return Some(UnionColumns {
            visible: left.names.clone(),
            hidden: left_hidden,
            derived: None,
        });
    }
    // `UNION BY NAME` takes the columns in the order they are first seen, and
    // each branch may be missing columns the other has.
    let mut order: Vec<String> = Vec::new();
    for name in left
        .names
        .iter()
        .chain(left_hidden.iter())
        .chain(right.names.iter())
        .chain(right_hidden.iter())
    {
        if !order.iter().any(|existing| same_identifier(existing, name)) {
            order.push(name.clone());
        }
    }
    let is_hidden = |name: &String| name.starts_with(HIDDEN_OFFSET_PREFIX);
    let visible = order
        .iter()
        .filter(|name| !is_hidden(name))
        .cloned()
        .collect();
    let hidden = order
        .iter()
        .filter(|name| is_hidden(name))
        .cloned()
        .collect();
    Some(UnionColumns {
        visible,
        hidden,
        derived: Some(order),
    })
}

/// Alias a branch's projection: visible columns to their match key, hidden
/// offsets to the name they must carry in the combined result.
fn apply_branch_aliases(select: &mut Select, branch: &SetBranch, naming: BranchNaming) {
    let visible_count = branch.names.len();
    for (index, item) in select.projection.iter_mut().take(visible_count).enumerate() {
        let expr = match item {
            SelectItem::UnnamedExpr(expr) => expr.clone(),
            SelectItem::ExprWithAlias { expr, .. } => expr.clone(),
            _ => continue,
        };
        let alias = match naming {
            BranchNaming::Position => Ident::new(union_column(index)),
            BranchNaming::Name => Ident::with_quote('"', branch.names[index].clone()),
        };
        *item = SelectItem::ExprWithAlias { expr, alias };
    }
    if naming == BranchNaming::Name
        && let Some(hidden) = hidden_names(branch, naming)
    {
        for (item, name) in select.projection.iter_mut().skip(visible_count).zip(hidden) {
            if let SelectItem::ExprWithAlias { alias, .. } = item {
                alias.value = name;
                alias.quote_style = Some('"');
            }
        }
    }
}

fn has_duplicate_names(names: &[String]) -> bool {
    names.iter().enumerate().any(|(index, name)| {
        names[..index]
            .iter()
            .any(|other| same_identifier(other, name))
    })
}

/// Identifiers that `UNION BY NAME` treats as the same column.
fn same_identifier(left: &str, right: &str) -> bool {
    left.eq_ignore_ascii_case(right)
}

fn take_set_operation(body: &mut SetExpr) -> SetExpr {
    std::mem::replace(
        body,
        SetExpr::Values(Values {
            explicit_row: false,
            value_keyword: false,
            rows: Vec::new(),
        }),
    )
}

fn empty_query(body: SetExpr) -> Query {
    Query {
        with: None,
        body: Box::new(body),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }
}

fn derived_table(
    body: SetExpr,
    alias: &str,
    columns: Option<Vec<TableAliasColumnDef>>,
) -> TableWithJoins {
    TableWithJoins {
        relation: TableFactor::Derived {
            lateral: false,
            subquery: Box::new(empty_query(body)),
            alias: Some(TableAlias {
                explicit: true,
                name: Ident::new(alias),
                columns: columns.unwrap_or_default(),
                at: None,
            }),
            sample: None,
        },
        joins: Vec::new(),
    }
}

fn simple_select(
    projection: Vec<SelectItem>,
    from: Vec<TableWithJoins>,
    selection: Option<Expr>,
    group_by: GroupByExpr,
) -> Select {
    Select {
        select_token: AttachedToken::empty(),
        optimizer_hints: Vec::new(),
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection,
        exclude: None,
        into: None,
        from,
        lateral_views: Vec::new(),
        prewhere: None,
        selection,
        connect_by: Vec::new(),
        group_by,
        cluster_by: Vec::new(),
        distribute_by: Vec::new(),
        sort_by: Vec::new(),
        having: None,
        named_window: Vec::new(),
        qualify: None,
        window_before_qualify: false,
        value_table_mode: None,
        flavor: SelectFlavor::Standard,
    }
}

fn is_hidden_output(item: &SelectItem) -> bool {
    match item {
        SelectItem::ExprWithAlias { alias, .. } => alias.value.starts_with(HIDDEN_OFFSET_PREFIX),
        _ => false,
    }
}

fn visible_output_name(item: &SelectItem, index: usize) -> Option<String> {
    match item {
        SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.clone()),
        SelectItem::UnnamedExpr(expr) => match direct_column_parts(expr) {
            Some((_, column)) => Some(column),
            None => Some(expr.to_string()),
        },
        _ => Some(union_column(index)),
    }
}

fn union_column(index: usize) -> String {
    format!("__sf_union_col_{index}")
}

/// A branch may be written as a parenthesized query; unwrap it when it carries
/// nothing the set operation would have to keep.
fn branch_select(body: &mut SetExpr) -> Option<&mut Select> {
    match body {
        SetExpr::Select(select) => Some(select),
        SetExpr::Query(query)
            if query.with.is_none()
                && query.order_by.is_none()
                && query.limit_clause.is_none()
                && query.fetch.is_none()
                && query.locks.is_empty()
                && query.for_clause.is_none()
                && query.settings.is_none()
                && query.format_clause.is_none()
                && query.pipe_operators.is_empty() =>
        {
            match query.body.as_mut() {
                SetExpr::Select(select) => Some(select),
                _ => None,
            }
        }
        _ => None,
    }
}
