use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, DataType as SqlDataType, Expr, Function, FunctionArg, FunctionArgExpr,
    FunctionArguments, Ident, Interval, Select, SelectItem, TimezoneInfo, Update, Value, VisitMut,
    VisitorMut,
};

use crate::engine::tz_udf;
use crate::model::types::HIDDEN_OFFSET_PREFIX;

#[derive(Debug, Clone)]
pub struct TzContext {
    pub table_key: String,
    pub table_name: String,
    pub tz_columns: Vec<String>,
}

pub fn rewrite_update(update: &mut Update, context: &TzContext) {
    let mut visitor = TzVisitor {
        context,
        needed: HashMap::new(),
    };
    let _ = update.visit(&mut visitor);
}

pub fn rewrite_select(select: &mut Select, context: &TzContext) {
    add_direct_projection_offsets(select, context);
    let mut visitor = TzVisitor {
        context,
        needed: HashMap::new(),
    };
    let _ = select.visit(&mut visitor);
    add_needed_offsets(select, &visitor.needed);
}

fn add_direct_projection_offsets(select: &mut Select, context: &TzContext) {
    let mut additions = Vec::new();
    for item in &select.projection {
        let (expr, output_name) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, direct_column_parts(expr)),
            SelectItem::ExprWithAlias { expr, alias } => (
                expr,
                direct_column_parts(expr).map(|(q, _)| (q, Some(alias.value.clone()))),
            ),
            _ => continue,
        };
        let Some((qualifier, output_name)) = output_name else {
            continue;
        };
        let Some(column) = column_name(expr) else {
            continue;
        };
        if !column_matches(context, qualifier.as_deref(), &column) {
            continue;
        }
        let hidden_name = format!("{HIDDEN_OFFSET_PREFIX}{}", column.to_lowercase());
        let hidden_expr = match qualifier {
            Some(qualifier) => {
                Expr::CompoundIdentifier(vec![Ident::new(qualifier), Ident::new(hidden_name)])
            }
            None => Expr::Identifier(Ident::new(hidden_name)),
        };
        let output = output_name.unwrap_or_else(|| column.to_lowercase());
        additions.push(SelectItem::ExprWithAlias {
            expr: hidden_expr,
            alias: Ident::new(format!("{HIDDEN_OFFSET_PREFIX}{output}")),
        });
    }
    select.projection.extend(additions);
}

fn add_needed_offsets(select: &mut Select, needed: &HashMap<String, (String, Option<String>)>) {
    if needed.is_empty() {
        return;
    }
    let has_wildcard = select.projection.iter().any(|item| {
        matches!(
            item,
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
        )
    });
    if has_wildcard {
        return;
    }
    let existing = select
        .projection
        .iter()
        .filter_map(|item| match item {
            SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.to_lowercase()),
            _ => None,
        })
        .collect::<HashSet<_>>();
    let mut additions = Vec::new();
    for (alias, (column, qualifier)) in needed {
        if existing.contains(alias) {
            continue;
        }
        let hidden_expr = hidden_expr(qualifier.as_deref(), column);
        additions.push(SelectItem::ExprWithAlias {
            expr: hidden_expr,
            alias: Ident::new(alias.clone()),
        });
    }
    if let Some((column, qualifier)) = needed.values().next() {
        for item in &select.projection {
            if let SelectItem::ExprWithAlias { alias, expr } = item
                && expr_mentions_tz_udf(expr)
            {
                let alias_name = format!("{HIDDEN_OFFSET_PREFIX}{}", alias.value.to_lowercase());
                if !existing.contains(&alias_name) {
                    additions.push(SelectItem::ExprWithAlias {
                        expr: hidden_expr(qualifier.as_deref(), column),
                        alias: Ident::new(alias_name),
                    });
                }
            }
        }
    }
    select.projection.extend(additions);
}

struct TzVisitor<'a> {
    context: &'a TzContext,
    needed: HashMap<String, (String, Option<String>)>,
}

impl VisitorMut for TzVisitor<'_> {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Some(rewritten) = self.rewrite(expr) {
            *expr = rewritten;
        }
        ControlFlow::Continue(())
    }
}

impl TzVisitor<'_> {
    fn rewrite(&mut self, expr: &Expr) -> Option<Expr> {
        match expr {
            Expr::Extract {
                field, expr: inner, ..
            } => {
                let (instant, offset) = self.tz_parts(inner)?;
                Some(tz_udf::tz_extract_expr(instant, offset, &field.to_string()))
            }
            Expr::Cast {
                expr: inner,
                data_type,
                ..
            } => {
                if is_ntz(data_type) {
                    let (instant, offset) = self.tz_parts(inner)?;
                    Some(tz_udf::function_expr("sf_tz_to_ntz", vec![instant, offset]))
                } else if is_date(data_type) {
                    let (instant, offset) = self.tz_parts(inner)?;
                    Some(tz_udf::function_expr(
                        "sf_tz_to_date",
                        vec![instant, offset],
                    ))
                } else if is_varchar(data_type) {
                    let (instant, offset) = self.tz_parts(inner)?;
                    Some(tz_udf::function_expr(
                        "sf_tz_to_char",
                        vec![instant, offset, Expr::Value(Value::Null.into())],
                    ))
                } else {
                    None
                }
            }
            Expr::Function(function) => self.rewrite_function(function),
            Expr::BinaryOp { left, op, right } => self.rewrite_interval(left, op, right),
            _ => None,
        }
    }

    fn rewrite_interval(&mut self, left: &Expr, op: &BinaryOperator, right: &Expr) -> Option<Expr> {
        if !matches!(op, BinaryOperator::Plus | BinaryOperator::Minus) {
            return None;
        }
        let Expr::Interval(interval) = right else {
            return None;
        };
        let (instant, offset) = self.tz_parts(left)?;
        let (part, mut amount) = interval_parts(interval)?;
        if matches!(op, BinaryOperator::Minus) {
            amount = negate_amount(amount);
        }
        Some(tz_udf::function_expr(
            "sf_tz_dateadd",
            vec![
                instant,
                offset,
                Expr::Value(Value::SingleQuotedString(part).into()),
                amount,
            ],
        ))
    }

    fn rewrite_function(&mut self, function: &Function) -> Option<Expr> {
        let name = function.name.to_string().to_uppercase();
        match name.as_str() {
            "TIMEZONE_HOUR" | "TIMEZONE_MINUTE" => {
                let inner = function_args(function).into_iter().next()?;
                let (_, offset) = self.tz_parts(inner)?;
                let udf = if name == "TIMEZONE_HOUR" {
                    "sf_tz_timezone_hour"
                } else {
                    "sf_tz_timezone_minute"
                };
                Some(tz_udf::function_expr(udf, vec![offset]))
            }
            "DATE_PART" => {
                let args = function_args(function);
                let part = string_literal(args.first()?)?;
                let inner = args.get(1)?;
                let (instant, offset) = self.tz_parts(inner)?;
                Some(tz_udf::tz_extract_expr(instant, offset, &part))
            }
            "DATE_TRUNC" => {
                let args = function_args(function);
                let part = string_literal(args.first()?)?;
                let inner = args.get(1)?;
                let (instant, offset) = self.tz_parts(inner)?;
                Some(tz_udf::function_expr(
                    "sf_tz_date_trunc",
                    vec![
                        instant,
                        offset,
                        Expr::Value(Value::SingleQuotedString(part).into()),
                    ],
                ))
            }
            "DATEADD" | "TIMESTAMPADD" => {
                let args = function_args(function);
                let part = string_literal(args.first()?)?;
                let amount = args.get(1)?;
                let inner = args.get(2)?;
                let (instant, offset) = self.tz_parts(inner)?;
                Some(tz_udf::function_expr(
                    "sf_tz_dateadd",
                    vec![
                        instant,
                        offset,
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
                let (instant1, offset1) = self.tz_parts(left)?;
                let (instant2, offset2) = self.tz_parts(right)?;
                Some(tz_udf::function_expr(
                    "sf_tz_datediff",
                    vec![
                        Expr::Value(Value::SingleQuotedString(part).into()),
                        instant1,
                        offset1,
                        instant2,
                        offset2,
                    ],
                ))
            }
            "TO_CHAR" | "TO_VARCHAR" => {
                let args = function_args(function);
                let inner = args.first()?;
                let (instant, offset) = self.tz_parts(inner)?;
                let format = match args.get(1) {
                    Some(expr) => (*expr).clone(),
                    None => Expr::Value(Value::Null.into()),
                };
                Some(tz_udf::function_expr(
                    "sf_tz_to_char",
                    vec![instant, offset, format],
                ))
            }
            _ => None,
        }
    }

    fn tz_parts(&mut self, expr: &Expr) -> Option<(Expr, Expr)> {
        match expr {
            Expr::Identifier(identifier) => self.tz_column(None, &identifier.value),
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                self.tz_column(Some(&parts[0].value), &parts[1].value)
            }
            Expr::Nested(inner) => self.tz_parts(inner),
            _ => None,
        }
    }

    fn tz_column(&mut self, qualifier: Option<&str>, column: &str) -> Option<(Expr, Expr)> {
        if !column_matches(self.context, qualifier, column) {
            return None;
        }
        let column = column.to_lowercase();
        let hidden = format!("{HIDDEN_OFFSET_PREFIX}{column}");
        self.needed.insert(
            hidden.clone(),
            (column.clone(), qualifier.map(str::to_string)),
        );
        let instant = match qualifier {
            Some(qualifier) => {
                Expr::CompoundIdentifier(vec![Ident::new(qualifier), Ident::new(column)])
            }
            None => Expr::Identifier(Ident::new(column)),
        };
        let offset = match qualifier {
            Some(qualifier) => {
                Expr::CompoundIdentifier(vec![Ident::new(qualifier), Ident::new(hidden)])
            }
            None => Expr::Identifier(Ident::new(hidden)),
        };
        Some((instant, offset))
    }
}

fn column_matches(context: &TzContext, qualifier: Option<&str>, column: &str) -> bool {
    if let Some(qualifier) = qualifier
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

fn direct_column_parts(expr: &Expr) -> Option<(Option<String>, Option<String>)> {
    match expr {
        Expr::Identifier(identifier) => Some((None, Some(identifier.value.clone()))),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            Some((Some(parts[0].value.clone()), Some(parts[1].value.clone())))
        }
        _ => None,
    }
}

fn column_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(identifier) => Some(identifier.value.clone()),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => Some(parts[1].value.clone()),
        _ => None,
    }
}

fn hidden_expr(qualifier: Option<&str>, column: &str) -> Expr {
    let hidden = format!("{HIDDEN_OFFSET_PREFIX}{}", column.to_lowercase());
    match qualifier {
        Some(qualifier) => {
            Expr::CompoundIdentifier(vec![Ident::new(qualifier), Ident::new(hidden)])
        }
        None => Expr::Identifier(Ident::new(hidden)),
    }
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

fn string_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(value) => Some(value.clone()),
            _ => None,
        },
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

fn is_date(data_type: &SqlDataType) -> bool {
    matches!(data_type, SqlDataType::Date)
}

fn expr_mentions_tz_udf(expr: &Expr) -> bool {
    expr.to_string().contains("sf_tz_")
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
