//! The BOOLEAN parts of a statement that need more than a function rename.
//!
//! Three rules live here, all from `sql-reference/data-types-logical` unless
//! noted otherwise:
//!
//! 1. **Missing functions.** `BOOLAND`, `BOOLOR`, `BOOLXOR` and `BOOLNOT` are
//!    renamed onto [`super::bool_udf`] so DataFusion's unrelated `bool_and`
//!    aggregate is never reached.
//! 2. **Implicit conversion into BOOLEAN.** Snowflake converts text (the
//!    `TO_BOOLEAN` accept list) and numbers (zero/non-zero) to BOOLEAN where an
//!    operand has to be a predicate: an operand of `AND`/`OR`/`NOT`, and the
//!    non-BOOLEAN side of a comparison whose other side is BOOLEAN. A `WHERE`
//!    predicate, a `CASE WHEN` condition and a function argument are **not**
//!    such a position — a live Snowflake probe rejects all three (see
//!    `docs/logical-types.md` §4), so they are rejected here too.
//!    `SELECT 2 AND 0.3`, `SELECT NOT -0.4` and `SELECT 0.4 OR 0.3` are the
//!    examples on `functions/booland`, `functions/boolnot` and
//!    `functions/boolor`, and they only make sense with this conversion.
//! 3. **Conversion out of BOOLEAN.** `CAST(x AS BOOLEAN)` becomes `TO_BOOLEAN`
//!    (the conversion page says a cast "calls the appropriate conversion
//!    function", and only `TO_BOOLEAN` knows the accept list and the `NaN`
//!    rule), a numeric cast of a BOOLEAN goes through `1`/`0`
//!    (`data-type-conversion`: BOOLEAN → NUMBER is castable), and a BOOLEAN in
//!    a `||` chain is converted to text only when it is a literal or a column:
//!
//!    > A computed BOOLEAN expression, such as a comparison like `(0 = 1)`,
//!    > isn't implicitly converted when you use it directly with the
//!    > concatenation operator (`||`), so the query returns an error.
//!    > — `data-types-logical`
//!
//! The rewrites need to know which expressions are already BOOLEAN, and the AST
//! does not carry types. [`BoolContext`] supplies the declared type of every
//! catalog column the statement mentions (one catalog read, shared with the
//! semi-structured rewrite) plus the type of projections this layer can infer
//! (a derived table's `SELECT 'false' AS x` is text, its CTE successor too);
//! everything else is decided syntactically. When a type is unknown the
//! expression is left alone, so the planner reports its own error instead of
//! this layer guessing.
//!
//! Not covered: `WHERE`/`HAVING`/`ON` conditions and `CASE WHEN` conditions.
//! DataFusion already coerces the `CASE` form, and the pages document the
//! conversion in operand position, not as a general "any predicate may be a
//! number". See `docs/logical-types.md`.

use std::collections::HashMap;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, DataType as SqlDataType, ExactNumberInfo, Expr, JoinConstraint, JoinOperator,
    ObjectName, Query, SelectItem, SetExpr, Statement, TableFactor, TableWithJoins, UnaryOperator,
    Value, Visit, VisitMut, Visitor, VisitorMut,
};

use super::ast_helpers::function_expr;
use super::bool_udf::BoolFunction;
use super::json_rewrite::JsonContext;
use super::query_names::ProjectionNamer;
use super::str_convert::ConvertFunction;
use crate::error::EmulatorError;
use crate::model::types::{MAX_VARCHAR_LENGTH, SnowflakeType, TimestampTypeMapping};

/// The declared type(s) of every column the statement mentions.
///
/// Different declarations of one name are kept as a set rather than dropped:
/// when every declaration is BOOLEAN or coercible to BOOLEAN (text, number), an
/// operand of that name is wrapped in the coercing call, which is the identity on
/// a BOOLEAN value and converts the others. That keeps a same-named catalog
/// column in an outer query from suppressing the coercion of a derived column,
/// and makes a qualified reference to either side work. Types that are not all
/// coercible stay unknown, so the planner names the error.
#[derive(Debug, Clone, Default)]
pub(crate) struct BoolContext {
    columns: HashMap<String, ColumnEntry>,
}

#[derive(Debug, Clone, Default)]
struct ColumnEntry {
    types: Vec<SnowflakeType>,
}

impl ColumnEntry {
    fn insert(&mut self, data_type: SnowflakeType) -> bool {
        if self.types.contains(&data_type) {
            return false;
        }
        self.types.push(data_type);
        true
    }

    fn unique(&self) -> Option<&SnowflakeType> {
        let [only] = self.types.as_slice() else {
            return None;
        };
        Some(only)
    }
}

impl BoolContext {
    pub(crate) fn new(columns: impl IntoIterator<Item = (String, SnowflakeType)>) -> Self {
        let mut declared: HashMap<String, ColumnEntry> = HashMap::new();
        for (name, data_type) in columns {
            declared
                .entry(name.to_lowercase())
                .or_default()
                .insert(data_type);
        }
        Self { columns: declared }
    }

    fn column_type(&self, name: &str) -> Option<&SnowflakeType> {
        self.columns.get(&name.to_lowercase())?.unique()
    }

    /// A name declared more than one way is safe to coerce when all of its
    /// declarations are BOOLEAN or convertible to it and at least one is not
    /// already BOOLEAN (`sf_bool_coerce` is the identity on a BOOLEAN value).
    fn is_coercible_conflict(&self, name: &str) -> bool {
        let Some(entry) = self.columns.get(&name.to_lowercase()) else {
            return false;
        };
        entry.types.len() > 1
            && entry.types.iter().any(|data_type| {
                !matches!(data_type, SnowflakeType::Boolean)
            })
            && entry.types.iter().all(|data_type| {
                matches!(data_type, SnowflakeType::Boolean | SnowflakeType::Text { .. })
                    || is_numeric_snowflake_type(data_type)
            })
    }

    /// Record a type inferred from a projection; returns whether it was new.
    fn insert_inferred(&mut self, name: &str, data_type: SnowflakeType) -> bool {
        self.columns
            .entry(name.to_lowercase())
            .or_default()
            .insert(data_type)
    }
}

pub(crate) fn rewrite_statement(
    statement: &mut Statement,
    context: &BoolContext,
    json: &JsonContext,
    timestamp_mapping: TimestampTypeMapping,
) -> Result<(), EmulatorError> {
    let expanded = with_projection_types(statement, context, json, timestamp_mapping);
    let mut visitor = BoolVisitor {
        context: &expanded,
        names: ProjectionNamer::default(),
        error: None,
    };
    let _ = statement.visit(&mut visitor);
    match visitor.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Extend the catalog's declared types with types inferred from every query's
/// projections, so a derived table or CTE column (`(SELECT 'false' AS x)`) is
/// typed like the catalog column the rewrite already knows. Derived and CTE
/// column alias lists and `VALUES` sources are mapped positionally.
///
/// Projections are recorded as each query finishes, so a query nested under a
/// later one is already in the context its parent reads. The walk repeats until
/// a pass adds no name, which covers a recursive CTE whose self-reference is
/// only typed after its own projection lands.
fn with_projection_types(
    statement: &Statement,
    context: &BoolContext,
    json: &JsonContext,
    timestamp_mapping: TimestampTypeMapping,
) -> BoolContext {
    let mut expanded = context.clone();
    loop {
        let mut collector = ProjectionCollector {
            working: expanded,
            changed: false,
            json,
            timestamp_mapping,
        };
        let _ = Visit::visit(statement, &mut collector);
        expanded = collector.working;
        if !collector.changed {
            return expanded;
        }
    }
}

struct ProjectionCollector<'a> {
    working: BoolContext,
    changed: bool,
    json: &'a JsonContext,
    timestamp_mapping: TimestampTypeMapping,
}

impl ProjectionCollector<'_> {
    fn record(&mut self, name: &str, data_type: SnowflakeType) {
        if self.working.insert_inferred(name, data_type) {
            self.changed = true;
        }
    }
}

impl Visitor for ProjectionCollector<'_> {
    type Break = ();

    /// Post-order: every nested query and CTE query has already been recorded
    /// into `working`, so a parent's projection can infer its source type.
    fn post_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        let mut found = Vec::new();
        collect_projection_types(
            &query.body,
            &self.working,
            self.json,
            self.timestamp_mapping,
            &mut found,
        );
        for (name, data_type) in found {
            self.record(&name, data_type);
        }
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                if cte.alias.columns.is_empty() {
                    continue;
                }
                let names: Vec<&str> = cte
                    .alias
                    .columns
                    .iter()
                    .map(|column| column.name.value.as_str())
                    .collect();
                let types = source_column_types(
                    &cte.query.body,
                    &self.working,
                    self.json,
                    self.timestamp_mapping,
                );
                let pairs: Vec<(String, SnowflakeType)> = names
                    .into_iter()
                    .zip(types)
                    .filter_map(|(name, data_type)| {
                        data_type.map(|data_type| (name.to_string(), data_type))
                    })
                    .collect();
                for (name, data_type) in pairs {
                    self.record(&name, data_type);
                }
            }
        }
        ControlFlow::Continue(())
    }
}

fn collect_projection_types(
    body: &SetExpr,
    context: &BoolContext,
    json: &JsonContext,
    timestamp_mapping: TimestampTypeMapping,
    found: &mut Vec<(String, SnowflakeType)>,
) {
    match body {
        SetExpr::Select(select) => {
            for item in &select.projection {
                let (expr, name) = match item {
                    SelectItem::UnnamedExpr(expr) => (expr, projection_name(expr)),
                    SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
                    _ => continue,
                };
                if let Some(name) = name
                    && let Some(data_type) =
                        infer_expression_type(expr, context, json, timestamp_mapping)
                {
                    found.push((name, data_type));
                }
            }
            for from in &select.from {
                collect_table_aliases(from, context, json, timestamp_mapping, found);
                for join in &from.joins {
                    collect_derived_aliases(&join.relation, context, json, timestamp_mapping, found);
                }
            }
        }
        SetExpr::Query(query) => {
            collect_projection_types(&query.body, context, json, timestamp_mapping, found)
        }
        SetExpr::SetOperation { left, right, .. } => {
            collect_projection_types(left, context, json, timestamp_mapping, found);
            collect_projection_types(right, context, json, timestamp_mapping, found);
        }
        SetExpr::Values(values) => {
            if let Some(first) = values.rows.first() {
                for (index, expr) in first.iter().enumerate() {
                    if let Some(data_type) =
                        infer_expression_type(expr, context, json, timestamp_mapping)
                    {
                        found.push((format!("COLUMN{}", index + 1), data_type));
                    }
                }
            }
        }
        _ => {}
    }
}

fn collect_table_aliases(
    table: &TableWithJoins,
    context: &BoolContext,
    json: &JsonContext,
    timestamp_mapping: TimestampTypeMapping,
    found: &mut Vec<(String, SnowflakeType)>,
) {
    collect_derived_aliases(&table.relation, context, json, timestamp_mapping, found);
}

fn collect_derived_aliases(
    factor: &TableFactor,
    context: &BoolContext,
    json: &JsonContext,
    timestamp_mapping: TimestampTypeMapping,
    found: &mut Vec<(String, SnowflakeType)>,
) {
    match factor {
        TableFactor::Derived {
            subquery,
            alias: Some(alias),
            ..
        } if !alias.columns.is_empty() => {
            let names: Vec<&str> = alias
                .columns
                .iter()
                .map(|column| column.name.value.as_str())
                .collect();
            let types = source_column_types(&subquery.body, context, json, timestamp_mapping);
            for (name, data_type) in names.into_iter().zip(types) {
                if let Some(data_type) = data_type {
                    found.push((name.to_string(), data_type));
                }
            }
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            collect_table_aliases(table_with_joins, context, json, timestamp_mapping, found);
            for join in &table_with_joins.joins {
                collect_derived_aliases(&join.relation, context, json, timestamp_mapping, found);
            }
        }
        _ => {}
    }
}

/// The type of each output column of a query body, by position. Empty when a
/// wildcard makes the positions unknown, so an alias list is never misapplied.
fn source_column_types(
    body: &SetExpr,
    context: &BoolContext,
    json: &JsonContext,
    timestamp_mapping: TimestampTypeMapping,
) -> Vec<Option<SnowflakeType>> {
    match body {
        SetExpr::Select(select) => {
            if select
                .projection
                .iter()
                .any(|item| !matches!(item, SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }))
            {
                return Vec::new();
            }
            select
                .projection
                .iter()
                .map(|item| match item {
                    SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                        infer_expression_type(expr, context, json, timestamp_mapping)
                    }
                    _ => None,
                })
                .collect()
        }
        SetExpr::Query(query) => source_column_types(&query.body, context, json, timestamp_mapping),
        SetExpr::SetOperation { left, right, .. } => {
            let left = source_column_types(left, context, json, timestamp_mapping);
            let right = source_column_types(right, context, json, timestamp_mapping);
            left.into_iter()
                .enumerate()
                .map(|(index, data_type)| {
                    data_type.or_else(|| right.get(index).cloned().flatten())
                })
                .collect()
        }
        SetExpr::Values(values) => values
            .rows
            .first()
            .map(|first| {
                first
                    .iter()
                    .map(|expr| infer_expression_type(expr, context, json, timestamp_mapping))
                    .collect()
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

fn projection_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => Some(ident.value.clone()),
        Expr::CompoundIdentifier(parts) => parts.last().map(|ident| ident.value.clone()),
        _ => None,
    }
}

/// The type of a projection expression, keeping a literal's precision/length or
/// a column's declared type where it is known; only a computed expression falls
/// back to the family's default.
fn infer_expression_type(
    expr: &Expr,
    context: &BoolContext,
    json: &JsonContext,
    timestamp_mapping: TimestampTypeMapping,
) -> Option<SnowflakeType> {
    match expr {
        Expr::Nested(inner) => {
            return infer_expression_type(inner, context, json, timestamp_mapping);
        }
        Expr::Identifier(ident) => return context.column_type(&ident.value).cloned(),
        Expr::CompoundIdentifier(parts) => {
            return parts
                .last()
                .and_then(|ident| context.column_type(&ident.value))
                .cloned();
        }
        Expr::Cast { data_type, .. } => {
            if let Ok(data_type) = SnowflakeType::from_sql(data_type) {
                // An unbounded cast string is `VARCHAR(134217728)` on live, not
                // the column default the catalog spells `Text { length: None }`.
                return Some(match data_type {
                    SnowflakeType::Text { length: None } => SnowflakeType::Text {
                        length: Some(MAX_VARCHAR_LENGTH),
                    },
                    other => other,
                });
            }
        }
        Expr::Value(value) => return literal_type(&value.value),
        Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => return infer_expression_type(expr, context, json, timestamp_mapping),
        _ => {}
    }
    let probe = BoolVisitor {
        context,
        names: ProjectionNamer::default(),
        error: None,
    };
    if probe.is_boolean(expr) {
        Some(SnowflakeType::Boolean)
    } else if probe.is_text(expr) {
        Some(SnowflakeType::Text { length: None })
    } else if probe.is_numeric(expr) {
        Some(SnowflakeType::Number {
            precision: 38,
            scale: 0,
        })
    } else {
        super::try_cast_rules::expression_type(expr, json, timestamp_mapping)
    }
}

fn literal_type(value: &Value) -> Option<SnowflakeType> {
    match value {
        Value::Null => None,
        Value::Boolean(_) => Some(SnowflakeType::Boolean),
        Value::Number(text, _) => Some(number_literal_type(text)),
        Value::SingleQuotedString(text)
        | Value::EscapedStringLiteral(text)
        | Value::NationalStringLiteral(text)
        | Value::HexStringLiteral(text)
        | Value::TripleSingleQuotedString(text)
        | Value::TripleDoubleQuotedString(text) => Some(SnowflakeType::Text {
            length: Some(text.chars().count() as u64),
        }),
        Value::DollarQuotedString(_) => Some(SnowflakeType::Text { length: None }),
        _ => None,
    }
}

fn number_literal_type(text: &str) -> SnowflakeType {
    use super::num_semantics::{PositionalNumber, literal_precision_scale, positional_number};
    let positional = match positional_number(text) {
        PositionalNumber::NotExponent => text.to_string(),
        PositionalNumber::Value(value) => value,
        PositionalNumber::Float => return SnowflakeType::Float,
    };
    match literal_precision_scale(&positional) {
        Some((precision, scale)) => SnowflakeType::Number { precision, scale },
        None => SnowflakeType::Number {
            precision: 38,
            scale: 0,
        },
    }
}

struct BoolVisitor<'a> {
    context: &'a BoolContext,
    /// Original text of each unnamed projection, per query level, so a renamed
    /// projection keeps the name Snowflake would have shown.
    names: ProjectionNamer,
    /// `VisitorMut` cannot carry a `Result`; the first error stops the rewrite.
    error: Option<EmulatorError>,
}

impl VisitorMut for BoolVisitor<'_> {
    type Break = ();

    /// `UPDATE`/`DELETE` carry their predicate outside any `Query`, so the
    /// `WHERE` rule in [`Self::check_predicates`] never sees it.
    fn post_visit_statement(&mut self, statement: &mut Statement) -> ControlFlow<Self::Break> {
        match statement {
            Statement::Update(update) => {
                if let Some(selection) = update.selection.as_ref() {
                    self.check_predicate(selection);
                }
            }
            Statement::Delete(delete) => {
                if let Some(selection) = delete.selection.as_ref() {
                    self.check_predicate(selection);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.enter(&query.body);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.leave(query.body.as_mut());
        self.check_predicates(query.body.as_mut());
        ControlFlow::Continue(())
    }

    /// Children are rewritten first, so a nested coercion is visible to the
    /// parent (`(TRUE = 1) AND x` sees a BOOLEAN comparison).
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.error.is_some() {
            return ControlFlow::Continue(());
        }
        if let Some(rewritten) = self.rewrite(expr) {
            *expr = rewritten;
        }
        ControlFlow::Continue(())
    }
}

impl BoolVisitor<'_> {
    fn rewrite(&mut self, expr: &Expr) -> Option<Expr> {
        match expr {
            Expr::Function(function) => self.function(function),
            Expr::BinaryOp { left, op, right } => match op {
                BinaryOperator::And | BinaryOperator::Or => Some(Expr::BinaryOp {
                    left: Box::new(self.coerce_operand(left)),
                    op: op.clone(),
                    right: Box::new(self.coerce_operand(right)),
                }),
                BinaryOperator::StringConcat => self.concat(left, right),
                op if is_comparison(op) => {
                    let (left, right) = self.coerce_comparison(left, right)?;
                    Some(Expr::BinaryOp {
                        left,
                        op: op.clone(),
                        right,
                    })
                }
                _ => None,
            },
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr: operand,
            } => Some(Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr: Box::new(self.coerce_operand(operand)),
            }),
            Expr::InList {
                expr: tested,
                list,
                negated,
            } => {
                // `IN` is "syntactically equivalent to (c1 = c2 OR c1 = c3 OR
                // …)" (`sql-reference/ternary-logic`), so each element is a
                // comparison and coerces like one: live Snowflake answers
                // `TRUE IN (TRUE, 1)` and `'true' IN (TRUE, FALSE)`.
                let mut changed = false;
                let mut current: Expr = (**tested).clone();
                let mut rewritten = Vec::with_capacity(list.len());
                for item in list {
                    match self.coerce_comparison(&current, item) {
                        Some((left, right)) => {
                            current = *left;
                            rewritten.push(*right);
                            changed = true;
                        }
                        None => rewritten.push(item.clone()),
                    }
                }
                changed.then(|| Expr::InList {
                    expr: Box::new(current),
                    list: rewritten,
                    negated: *negated,
                })
            }
            Expr::Between {
                expr: tested,
                negated,
                low,
                high,
            } => {
                // `expr BETWEEN low AND high` is `expr >= low AND expr <= high`:
                // two comparisons, each of which converts (live:
                // `TRUE BETWEEN FALSE AND 1` is TRUE).
                let mut changed = false;
                let mut current: Expr = (**tested).clone();
                let mut low: Expr = (**low).clone();
                let mut high: Expr = (**high).clone();
                if let Some((left, right)) = self.coerce_comparison(&current, &low) {
                    current = *left;
                    low = *right;
                    changed = true;
                }
                if let Some((left, right)) = self.coerce_comparison(&current, &high) {
                    current = *left;
                    high = *right;
                    changed = true;
                }
                changed.then(|| Expr::Between {
                    expr: Box::new(current),
                    negated: *negated,
                    low: Box::new(low),
                    high: Box::new(high),
                })
            }
            Expr::IsDistinctFrom(left, right) => {
                let (left, right) = self.coerce_comparison(left, right)?;
                Some(Expr::IsDistinctFrom(left, right))
            }
            Expr::IsNotDistinctFrom(left, right) => {
                let (left, right) = self.coerce_comparison(left, right)?;
                Some(Expr::IsNotDistinctFrom(left, right))
            }
            Expr::Cast {
                kind,
                expr: inner,
                data_type,
                ..
            } => self.cast(kind, inner, data_type),
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                // `CASE <operand> WHEN <value>` compares values; only a searched
                // `CASE WHEN <condition>` requires a predicate.
                if operand.is_none() {
                    self.check_when_conditions(conditions);
                }
                // A `CASE` Snowflake types BOOLEAN from a mixed branch list
                // (`COALESCE(1, FALSE)`) is not necessarily planned as boolean by
                // DataFusion, so give it the converting wrapper every other
                // boolean expression carries.
                let all_boolean = conditions
                    .iter()
                    .all(|branch| self.is_boolean(&branch.result))
                    && else_result
                        .as_ref()
                        .is_none_or(|result| self.is_boolean(result));
                (self.case_kind(conditions, else_result.as_deref()) == Some(BranchKind::Boolean)
                    && !all_boolean)
                    .then(|| self.coerce(expr))
            }
            _ => None,
        }
    }

    fn function(&mut self, function: &datafusion::sql::sqlparser::ast::Function) -> Option<Expr> {
        let name = last_name(&function.name)?;
        if let Some(target) = BoolFunction::from_sql_name(&name) {
            let args = plain_args(function)?;
            return Some(function_expr(target.name(), args));
        }
        // `TRY_TO_BOOLEAN(1)` is `001065`; handling the literal here keeps its
        // own precision in the message (`NUMBER(1,0)`, not the Arrow type).
        if name == "TRY_TO_BOOLEAN" {
            let args = super::ast_helpers::call_arguments(function)?;
            if let Some(label) = args.first().and_then(numeric_literal_label) {
                self.error = Some(EmulatorError::UnsupportedTryCast {
                    from: label,
                    to: "BOOLEAN".to_string(),
                });
            }
            return None;
        }
        // `TO_DOUBLE(TRUE)` is `001007`: BOOLEAN is not convertible to FLOAT,
        // and the message names the conversion that was attempted.
        if matches!(name.as_str(), "TO_DOUBLE" | "TO_FLOAT" | "TO_REAL") {
            let args = super::ast_helpers::call_arguments(function)?;
            if let Some(inner) = args.first()
                && self.is_boolean(inner)
            {
                self.error = Some(EmulatorError::InvalidTypeForParameter {
                    expression: format!("{name}({})", self.expr_text(inner)),
                    parameter: "TO_DOUBLE".to_string(),
                });
            }
            return None;
        }
        // A BOOLEAN argument to a numeric aggregate is an argument-type error
        // (`001044`), not DataFusion's planner dump. `COUNT`, `MIN`, `MAX` and
        // `ANY_VALUE` are absent on purpose: they accept BOOLEAN.
        if numeric_aggregate(&name) {
            // Lenient: `SUM(DISTINCT TRUE)` is still an argument-type error.
            let args = super::ast_helpers::call_arguments(function)?;
            if args.iter().any(|arg| self.is_boolean(arg)) {
                self.error = Some(EmulatorError::InvalidArgumentTypes {
                    function: name,
                    types: format!(
                        "({})",
                        args.iter()
                            .map(|arg| self.type_label(arg))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                });
            }
            return None;
        }
        // `IFF` is a function in Snowflake, so a non-BOOLEAN condition is an
        // argument-type error (`001044`) rather than `CASE`'s `001038`. The call
        // becomes a `CASE` later, in `str_rewrite`, which is why it is checked
        // here.
        if name == "IFF" {
            let args = super::ast_helpers::call_arguments(function)?;
            let condition = args.first()?;
            if !self.is_boolean(condition) && self.is_coercible(condition) {
                self.error = Some(EmulatorError::InvalidArgumentTypes {
                    function: "IFF".to_string(),
                    types: format!(
                        "({})",
                        args.iter()
                            .map(|arg| self.type_label(arg))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                });
            }
            return None;
        }
        // `TO_NUMBER(TRUE)` reaches the numeric-cast rule with its argument
        // still spelled as a function call, because `cast_rewrite` (which turns
        // these into casts) runs after this layer.
        if matches!(name.as_str(), "TO_NUMBER" | "TO_DECIMAL" | "TO_NUMERIC") {
            let args = plain_args(function)?;
            let inner = args.first()?;
            if !self.is_boolean(inner) {
                return None;
            }
            let target = to_number_target(&args);
            return Some(self.boolean_to_number(&target, inner));
        }
        None
    }

    fn cast(
        &mut self,
        kind: &datafusion::sql::sqlparser::ast::CastKind,
        inner: &Expr,
        data_type: &SqlDataType,
    ) -> Option<Expr> {
        use datafusion::sql::sqlparser::ast::CastKind;
        if is_boolean_type(data_type) {
            let target = match kind {
                CastKind::TryCast | CastKind::SafeCast => ConvertFunction::TryToBoolean,
                CastKind::Cast | CastKind::DoubleColon => ConvertFunction::ToBoolean,
            };
            // `TRY_CAST` rejects every numeric input (`001065`); doing it here
            // keeps the literal's own precision in the message instead of the
            // Arrow type the planner would have assigned.
            if matches!(kind, CastKind::TryCast | CastKind::SafeCast)
                && let Some(label) = numeric_literal_label(inner)
            {
                self.error = Some(EmulatorError::UnsupportedTryCast {
                    from: label,
                    to: "BOOLEAN".to_string(),
                });
                return None;
            }
            return Some(function_expr(target.name(), vec![inner.clone()]));
        }
        if !self.is_boolean(inner) {
            return None;
        }
        // `data-type-conversion` marks BOOLEAN → NUMBER castable, but a live
        // Snowflake probe rejects BOOLEAN → FLOAT/DOUBLE outright:
        // `invalid type [CAST(TRUE AS FLOAT)] for parameter 'TO_DOUBLE'`.
        if is_float_type(data_type) {
            self.error = Some(EmulatorError::InvalidTypeForParameter {
                expression: format!("CAST({} AS FLOAT)", self.expr_text(inner)),
                parameter: "TO_DOUBLE".to_string(),
            });
            return None;
        }
        let target = numeric_cast_data_type(data_type)?;
        Some(self.boolean_to_number(&target, inner))
    }

    /// `CAST(TRUE AS NUMBER(p, s))` — the BOOLEAN becomes `1`/`0` and the
    /// numeric cast runs as usual.
    fn boolean_to_number(&self, target: &SqlDataType, inner: &Expr) -> Expr {
        Expr::Cast {
            kind: datafusion::sql::sqlparser::ast::CastKind::Cast,
            expr: Box::new(function_expr(
                BoolFunction::ToInteger.name(),
                vec![inner.clone()],
            )),
            data_type: target.clone(),
            format: None,
            array: false,
        }
    }

    /// `x || y` where one side is a BOOLEAN.
    fn concat(&mut self, left: &Expr, right: &Expr) -> Option<Expr> {
        let left_boolean = self.is_boolean(left);
        let right_boolean = self.is_boolean(right);
        if !left_boolean && !right_boolean {
            return None;
        }
        // Snowflake's grammar has no `|| NOT …`: `NOT` cannot follow the
        // operator, so the statement is a syntax error rather than a boolean
        // problem. `'A' || (NOT TRUE)` is fine — the parentheses make it a value
        // expression — and a live probe confirms both.
        if is_bare_not(right) {
            self.error = Some(EmulatorError::Sql(
                "SQL compilation error: syntax error line 1 unexpected 'NOT'".to_string(),
            ));
            return None;
        }
        // A *predicate* cannot be converted implicitly; a boolean *value* can.
        if (left_boolean && self.is_predicate(left)) || (right_boolean && self.is_predicate(right))
        {
            self.error = Some(EmulatorError::InvalidArgumentTypes {
                function: "||".to_string(),
                types: format!("({}, {})", self.type_label(left), self.type_label(right)),
            });
            return None;
        }
        Some(Expr::BinaryOp {
            left: Box::new(self.as_text_if_boolean(left)),
            op: BinaryOperator::StringConcat,
            right: Box::new(self.as_text_if_boolean(right)),
        })
    }

    /// Convert the non-BOOLEAN side of a comparison when the other side is
    /// BOOLEAN (`TRUE = 1`).
    fn coerce_comparison(&self, left: &Expr, right: &Expr) -> Option<(Box<Expr>, Box<Expr>)> {
        match (self.is_boolean(left), self.is_boolean(right)) {
            (true, false) if self.is_coercible(right) => {
                Some((Box::new(left.clone()), Box::new(self.coerce(right))))
            }
            (false, true) if self.is_coercible(left) => {
                Some((Box::new(self.coerce(left)), Box::new(right.clone())))
            }
            _ => None,
        }
    }

    /// Convert an operand of `AND`/`OR`/`NOT` that is text or numeric.
    fn coerce_operand(&self, operand: &Expr) -> Expr {
        if self.is_boolean(operand) || !self.is_coercible(operand) {
            return operand.clone();
        }
        self.coerce(operand)
    }

    fn coerce(&self, operand: &Expr) -> Expr {
        function_expr(BoolFunction::Coerce.name(), vec![operand.clone()])
    }

    fn as_text_if_boolean(&self, operand: &Expr) -> Expr {
        if self.is_boolean(operand) {
            function_expr(BoolFunction::Text.name(), vec![operand.clone()])
        } else {
            operand.clone()
        }
    }

    /// Is this expression BOOLEAN by construction or by declaration?
    fn is_boolean(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Value(value) => matches!(value.value, Value::Boolean(_)),
            Expr::Nested(inner) => self.is_boolean(inner),
            Expr::Identifier(ident) => self.is_boolean_column(&ident.value),
            Expr::CompoundIdentifier(parts) => parts
                .last()
                .is_some_and(|ident| self.is_boolean_column(&ident.value)),
            Expr::BinaryOp { op, .. } => matches!(
                op,
                BinaryOperator::And
                    | BinaryOperator::Or
                    | BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
            ),
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                ..
            } => true,
            Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsNotTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotUnknown(_)
            | Expr::IsDistinctFrom(_, _)
            | Expr::IsNotDistinctFrom(_, _)
            | Expr::Between { .. }
            | Expr::InList { .. }
            | Expr::InSubquery { .. }
            | Expr::InUnnest { .. }
            | Expr::Exists { .. }
            | Expr::Like { .. }
            | Expr::ILike { .. }
            | Expr::RLike { .. }
            | Expr::SimilarTo { .. } => true,
            Expr::Case {
                conditions,
                else_result,
                ..
            } => {
                !conditions.is_empty()
                    && self.case_kind(conditions, else_result.as_deref())
                        == Some(BranchKind::Boolean)
            }
            Expr::Cast { data_type, .. } => is_boolean_type(data_type),
            Expr::Function(function) => {
                last_name(&function.name).is_some_and(|name| boolean_function(&name))
            }
            _ => false,
        }
    }

    fn is_boolean_column(&self, name: &str) -> bool {
        matches!(self.context.column_type(name), Some(SnowflakeType::Boolean))
    }

    /// Is this expression text or a number, i.e. convertible to BOOLEAN? A
    /// name whose declarations conflict only among coercible types is wrapped
    /// too, so the conversion reads whichever column the planner picked.
    fn is_coercible(&self, expr: &Expr) -> bool {
        self.is_text(expr) || self.is_numeric(expr) || self.is_conflicting_coercible(expr)
    }

    fn is_conflicting_coercible(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Nested(inner) => self.is_conflicting_coercible(inner),
            Expr::Identifier(ident) => self.context.is_coercible_conflict(&ident.value),
            Expr::CompoundIdentifier(parts) => parts
                .last()
                .is_some_and(|ident| self.context.is_coercible_conflict(&ident.value)),
            _ => false,
        }
    }

    fn is_text(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Value(value) => matches!(
                value.value,
                Value::SingleQuotedString(_)
                    | Value::EscapedStringLiteral(_)
                    | Value::NationalStringLiteral(_)
                    | Value::HexStringLiteral(_)
                    | Value::TripleSingleQuotedString(_)
                    | Value::TripleDoubleQuotedString(_)
                    | Value::DollarQuotedString(_)
            ),
            Expr::Nested(inner) => self.is_text(inner),
            Expr::Identifier(ident) => self.is_text_column(&ident.value),
            Expr::CompoundIdentifier(parts) => parts
                .last()
                .is_some_and(|ident| self.is_text_column(&ident.value)),
            Expr::Cast { data_type, .. } => is_text_type(data_type),
            // `a || b` always yields text, and `NOT` binds looser than `||`, so
            // `NOT a || b` is `NOT (a || b)`: the concat result is what gets
            // converted (`NOT TRUE || 'A'` is `100037 … 'trueA'`, live).
            Expr::BinaryOp {
                op: BinaryOperator::StringConcat,
                ..
            } => true,
            Expr::Case {
                conditions,
                else_result,
                ..
            } => {
                !conditions.is_empty()
                    && self.case_kind(conditions, else_result.as_deref())
                        == Some(BranchKind::Text)
            }
            _ => false,
        }
    }

    fn is_text_column(&self, name: &str) -> bool {
        matches!(
            self.context.column_type(name),
            Some(SnowflakeType::Text { .. })
        )
    }

    fn is_numeric(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Value(value) => matches!(value.value, Value::Number(_, _)),
            Expr::Nested(inner) => self.is_numeric(inner),
            Expr::Identifier(ident) => self.is_numeric_column(&ident.value),
            Expr::CompoundIdentifier(parts) => parts
                .last()
                .is_some_and(|ident| self.is_numeric_column(&ident.value)),
            Expr::Cast { data_type, .. } => is_numeric_type(data_type),
            Expr::BinaryOp { op, .. } => matches!(
                op,
                BinaryOperator::Plus
                    | BinaryOperator::Minus
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide
                    | BinaryOperator::Modulo
            ),
            Expr::UnaryOp {
                op: UnaryOperator::Plus | UnaryOperator::Minus,
                ..
            } => true,
            Expr::Case {
                conditions,
                else_result,
                ..
            } => {
                !conditions.is_empty()
                    && self.case_kind(conditions, else_result.as_deref())
                        == Some(BranchKind::Numeric)
            }
            _ => false,
        }
    }

    /// Snowflake's common type for a `CASE`'s result branches, folded from the
    /// rightmost branch leftwards like `conditional_rewrite::combine`. The pairs
    /// this layer cares about are text/number/boolean (the live-account table in
    /// `docs/semi-structured-types.md` §2): a number beside a boolean resolves to
    /// boolean, a number beside text to a number, and text beside a boolean
    /// keeps the earlier (left-hand) branch's kind.
    fn case_kind(
        &self,
        conditions: &[datafusion::sql::sqlparser::ast::CaseWhen],
        else_result: Option<&Expr>,
    ) -> Option<BranchKind> {
        let mut resolved = match else_result {
            Some(result) => self.branch_kind(result)?,
            None => BranchKind::Null,
        };
        for branch in conditions.iter().rev() {
            resolved = combine_branch_kind(self.branch_kind(&branch.result)?, resolved);
        }
        (resolved != BranchKind::Null).then_some(resolved)
    }

    fn branch_kind(&self, expr: &Expr) -> Option<BranchKind> {
        match expr {
            Expr::Nested(inner) => self.branch_kind(inner),
            _ if is_null_literal(expr) => Some(BranchKind::Null),
            _ if self.is_boolean(expr) => Some(BranchKind::Boolean),
            _ if self.is_text(expr) => Some(BranchKind::Text),
            _ if self.is_numeric(expr) => Some(BranchKind::Numeric),
            _ => None,
        }
    }

    fn is_numeric_column(&self, name: &str) -> bool {
        self.context
            .column_type(name)
            .is_some_and(is_numeric_snowflake_type)
    }

    /// The expression as the compile errors print it: Snowflake spells boolean
    /// literals in upper case.
    fn expr_text(&self, expr: &Expr) -> String {
        match expr {
            Expr::Value(value) => match value.value {
                Value::Boolean(true) => "TRUE".to_string(),
                Value::Boolean(false) => "FALSE".to_string(),
                _ => expr.to_string(),
            },
            Expr::Nested(inner) => format!("({})", self.expr_text(inner)),
            other => other.to_string(),
        }
    }

    /// The Snowflake type name of `expr`, as the compile errors print it
    /// (`NUMBER(1,0)`, `VARCHAR(4)`, `BOOLEAN`).
    fn type_label(&self, expr: &Expr) -> String {
        match expr {
            Expr::Nested(inner) => self.type_label(inner),
            Expr::Value(value) => match &value.value {
                Value::Boolean(_) => "BOOLEAN".to_string(),
                Value::Null => "NULL".to_string(),
                Value::Number(text, _) => number_label(text),
                Value::SingleQuotedString(text)
                | Value::EscapedStringLiteral(text)
                | Value::NationalStringLiteral(text)
                | Value::HexStringLiteral(text)
                | Value::TripleSingleQuotedString(text)
                | Value::TripleDoubleQuotedString(text) => {
                    format!("VARCHAR({})", text.chars().count())
                }
                _ => "VARCHAR".to_string(),
            },
            Expr::Identifier(ident) => self.column_label(&ident.value),
            Expr::CompoundIdentifier(parts) => parts.last().map_or_else(
                || "VARCHAR".to_string(),
                |ident| self.column_label(&ident.value),
            ),
            Expr::Cast { data_type, .. } => sql_type_label(data_type),
            // A call that produces a semi-structured value is typed by the
            // family that owns it, so `WHERE PARSE_JSON('true')` reports
            // `[VARIANT]` like a column would.
            Expr::Function(function) => function
                .name
                .0
                .last()
                .and_then(|part| part.as_ident())
                .and_then(|ident| {
                    super::json_udf::function_type(&ident.value)
                        .or_else(|| super::array_udf::function_type(&ident.value))
                        .or_else(|| super::conditional_udf::function_type(&ident.value))
                })
                .filter(|snowflake_type| {
                    matches!(
                        snowflake_type,
                        SnowflakeType::Variant | SnowflakeType::Object | SnowflakeType::Array
                    )
                })
                .map_or_else(
                    || "UNKNOWN".to_string(),
                    |snowflake_type| snowflake_type.sql_type(),
                ),
            Expr::UnaryOp {
                op: UnaryOperator::Plus | UnaryOperator::Minus,
                expr,
            } => self.type_label(expr),
            other if self.is_boolean(other) => "BOOLEAN".to_string(),
            other if self.is_text(other) => "VARCHAR".to_string(),
            other if self.is_numeric(other) => "NUMBER".to_string(),
            _ => "UNKNOWN".to_string(),
        }
    }

    fn column_label(&self, name: &str) -> String {
        match self.context.column_type(name) {
            Some(data_type) => data_type.sql_type(),
            None => "UNKNOWN".to_string(),
        }
    }

    /// A `CASE WHEN` condition must be BOOLEAN; Snowflake reports the value it
    /// could not convert (`001038`).
    fn check_when_conditions(&mut self, conditions: &[datafusion::sql::sqlparser::ast::CaseWhen]) {
        for branch in conditions {
            let condition = &branch.condition;
            if self.error.is_some() || self.is_boolean(condition) || !self.is_coercible(condition) {
                continue;
            }
            self.error = Some(EmulatorError::CannotConvertParameter {
                value: condition.to_string(),
                data_type: self.type_label(condition),
                expected: "BOOLEAN".to_string(),
            });
            return;
        }
    }

    /// `WHERE`, `HAVING`, `QUALIFY` and `JOIN … ON` need a real predicate; a
    /// number or a string is `Invalid data type […] for predicate […]`
    /// (`002034`), which a live Snowflake probe confirms for both.
    fn check_predicates(&mut self, body: &mut SetExpr) {
        match body {
            SetExpr::Select(select) => {
                for predicate in [
                    select.selection.as_mut(),
                    select.having.as_mut(),
                    select.qualify.as_mut(),
                ]
                .into_iter()
                .flatten()
                {
                    self.check_predicate(predicate);
                }
                for table in &mut select.from {
                    for join in &mut table.joins {
                        if let Some(predicate) = join_condition(&mut join.join_operator) {
                            self.check_predicate(predicate);
                        }
                    }
                }
            }
            SetExpr::SetOperation { left, right, .. } => {
                self.check_predicates(left);
                self.check_predicates(right);
            }
            SetExpr::Query(query) => self.check_predicates(query.body.as_mut()),
            _ => {}
        }
    }

    fn check_predicate(&mut self, predicate: &Expr) {
        if self.error.is_some() || self.is_boolean(predicate) {
            return;
        }
        // A bare `NULL` is a valid predicate (live: `WHERE NULL` returns no
        // rows, while `WHERE CAST(NULL AS VARIANT)` is a type error), so only a
        // *typed* non-boolean value is rejected.
        if is_null_literal(predicate) {
            return;
        }
        // Anything whose declared type is known is rejected — live reports
        // `Invalid data type [VARIANT] for predicate [V]` for a semi-structured
        // column, `[DATE]`, `[NUMBER(10,2)]`, … — while an expression this layer
        // cannot type is left for the planner to name.
        let data_type = self.type_label(predicate);
        if data_type == "UNKNOWN" {
            return;
        }
        self.error = Some(EmulatorError::InvalidPredicate {
            data_type,
            expression: predicate.to_string(),
        });
    }

    /// A predicate expression: the side of the boolean value/predicate split
    /// that `||` refuses to convert.
    fn is_predicate(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Nested(inner) => self.is_predicate(inner),
            Expr::BinaryOp { op, .. } => is_comparison(op),
            Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsNotTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotUnknown(_)
            | Expr::IsDistinctFrom(_, _)
            | Expr::IsNotDistinctFrom(_, _)
            | Expr::Between { .. }
            | Expr::InList { .. }
            | Expr::InSubquery { .. }
            | Expr::InUnnest { .. }
            | Expr::Exists { .. }
            | Expr::Like { .. }
            | Expr::ILike { .. }
            | Expr::RLike { .. }
            | Expr::SimilarTo { .. } => true,
            Expr::Function(function) => {
                last_name(&function.name).is_some_and(|name| predicate_function(&name))
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BranchKind {
    Null,
    Boolean,
    Text,
    Numeric,
}

fn combine_branch_kind(left: BranchKind, right: BranchKind) -> BranchKind {
    use BranchKind::{Boolean, Null, Numeric, Text};
    match (left, right) {
        (Null, other) => other,
        (other, Null) => other,
        (Text, Boolean) => Text,
        (Boolean, Text) => Boolean,
        (Boolean, Numeric) | (Numeric, Boolean) => Boolean,
        (Text, Numeric) | (Numeric, Text) => Numeric,
        (Text, Text) => Text,
        (Boolean, Boolean) => Boolean,
        (Numeric, Numeric) => Numeric,
    }
}

/// A `NOT` that is the direct operand of `||`, which Snowflake's grammar
/// rejects.
fn is_bare_not(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            ..
        }
    )
}

/// The `ON` predicate of a join, if it has one.
fn join_condition(operator: &mut JoinOperator) -> Option<&mut Expr> {
    let constraint = match operator {
        JoinOperator::Join(constraint)
        | JoinOperator::Inner(constraint)
        | JoinOperator::Left(constraint)
        | JoinOperator::LeftOuter(constraint)
        | JoinOperator::Right(constraint)
        | JoinOperator::RightOuter(constraint)
        | JoinOperator::FullOuter(constraint)
        | JoinOperator::CrossJoin(constraint)
        | JoinOperator::Semi(constraint)
        | JoinOperator::LeftSemi(constraint)
        | JoinOperator::RightSemi(constraint)
        | JoinOperator::Anti(constraint)
        | JoinOperator::LeftAnti(constraint)
        | JoinOperator::RightAnti(constraint) => constraint,
        _ => return None,
    };
    match constraint {
        JoinConstraint::On(predicate) => Some(predicate),
        _ => None,
    }
}

/// Aggregates whose page wants a numeric expression, so a BOOLEAN argument is
/// an argument-type error. `COUNT`, `MIN`, `MAX` and `ANY_VALUE` accept BOOLEAN
/// (a live probe) and `BOOL*_AGG` is the boolean family itself.
fn numeric_aggregate(name: &str) -> bool {
    matches!(
        name,
        "SUM"
            | "AVG"
            | "MEDIAN"
            | "STDDEV"
            | "STDDEV_POP"
            | "STDDEV_SAMP"
            | "VARIANCE"
            | "VAR_POP"
            | "VAR_SAMP"
            | "CORR"
            | "COVAR_POP"
            | "COVAR_SAMP"
            | "KURTOSIS"
            | "SKEW"
            | "REGR_SLOPE"
            | "REGR_INTERCEPT"
            | "REGR_COUNT"
            | "REGR_R2"
            | "REGR_AVGX"
            | "REGR_AVGY"
            | "REGR_SXX"
            | "REGR_SYY"
            | "REGR_SXY"
    )
}

/// `NUMBER(p,s)` for a numeric literal expression, if it is one.
fn numeric_literal_label(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(text, _) => Some(number_label(text)),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => match expr.as_ref() {
            Expr::Value(value) => match &value.value {
                Value::Number(text, _) => Some(number_label(text)),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

/// The functions whose result is a *predicate* rather than a value.
fn predicate_function(name: &str) -> bool {
    name.starts_with("IS_")
        || matches!(
            name,
            "EQUAL_NULL"
                | "REGEXP_LIKE"
                | "REGEXP"
                | "RLIKE"
                | "CONTAINS"
                | "STARTSWITH"
                | "STARTS_WITH"
                | "ENDSWITH"
                | "ENDS_WITH"
                | "ARRAY_CONTAINS"
                | "ARRAYS_OVERLAP"
                | "IS_ARRAY_CONTAINED_IN"
                | "IS_ROLE_IN_SESSION"
                | "IS_DATABASE_ROLE_IN_SESSION"
        )
}

/// `NUMBER(p,s)` for a numeric literal, or a bare `NUMBER` when the text is not
/// a plain positional number.
pub(crate) fn number_label(text: &str) -> String {
    use super::num_semantics::{PositionalNumber, literal_precision_scale, positional_number};
    let positional = match positional_number(text) {
        PositionalNumber::NotExponent => text.to_string(),
        PositionalNumber::Value(value) => value,
        // An exponent too large for a `NUMBER` is typed `FLOAT` by Snowflake.
        PositionalNumber::Float => return "FLOAT".to_string(),
    };
    match literal_precision_scale(&positional) {
        Some((precision, scale)) => format!("NUMBER({precision},{scale})"),
        None => "NUMBER".to_string(),
    }
}

/// The Snowflake type name for a cast target.
fn sql_type_label(data_type: &SqlDataType) -> String {
    if is_boolean_type(data_type) {
        return "BOOLEAN".to_string();
    }
    match data_type {
        SqlDataType::Decimal(info) | SqlDataType::Numeric(info) | SqlDataType::Dec(info) => {
            match info {
                ExactNumberInfo::None => "NUMBER".to_string(),
                ExactNumberInfo::Precision(precision) => format!("NUMBER({precision},0)"),
                ExactNumberInfo::PrecisionAndScale(precision, scale) => {
                    format!("NUMBER({precision},{scale})")
                }
            }
        }
        SqlDataType::TinyInt(_)
        | SqlDataType::SmallInt(_)
        | SqlDataType::Int(_)
        | SqlDataType::Integer(_)
        | SqlDataType::BigInt(_)
        | SqlDataType::MediumInt(_) => "NUMBER(38,0)".to_string(),
        SqlDataType::Float(_)
        | SqlDataType::Real
        | SqlDataType::Double(_)
        | SqlDataType::DoublePrecision
        | SqlDataType::Float4
        | SqlDataType::Float8 => "FLOAT".to_string(),
        SqlDataType::Varchar(_)
        | SqlDataType::Char(_)
        | SqlDataType::CharVarying(_)
        | SqlDataType::CharacterVarying(_)
        | SqlDataType::Character(_)
        | SqlDataType::Nvarchar(_)
        | SqlDataType::String(_)
        | SqlDataType::Text
        | SqlDataType::Clob(_) => "VARCHAR".to_string(),
        SqlDataType::Custom(name, _) => last_name(name).unwrap_or_else(|| "VARCHAR".to_string()),
        _ => "VARCHAR".to_string(),
    }
}

fn is_float_type(data_type: &SqlDataType) -> bool {
    match data_type {
        SqlDataType::Float(_)
        | SqlDataType::Real
        | SqlDataType::Double(_)
        | SqlDataType::DoublePrecision
        | SqlDataType::Float4
        | SqlDataType::Float8 => true,
        SqlDataType::Custom(name, _) => last_name(name).is_some_and(|name| {
            matches!(
                name.as_str(),
                "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "REAL"
            )
        }),
        _ => false,
    }
}

/// A bare `NULL`, possibly parenthesised.
fn is_null_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Value(value) => matches!(value.value, Value::Null),
        Expr::Nested(inner) => is_null_literal(inner),
        _ => false,
    }
}

fn is_comparison(op: &BinaryOperator) -> bool {
    matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
    )
}


fn is_numeric_snowflake_type(data_type: &SnowflakeType) -> bool {
    matches!(
        data_type,
        SnowflakeType::Integer | SnowflakeType::Number { .. } | SnowflakeType::Float
    )
}

fn last_name(name: &ObjectName) -> Option<String> {
    name.0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.to_ascii_uppercase())
}

/// Functions whose result is BOOLEAN.
///
/// The list is explicit rather than "anything that looks boolean": wrapping a
/// non-BOOLEAN argument in a boolean conversion changes the result, so a name
/// that is not listed here is treated as unknown and left to the planner.
fn boolean_function(name: &str) -> bool {
    matches!(
        name,
        "IS_BOOLEAN"
            | "IS_OBJECT"
            | "IS_ARRAY"
            | "IS_NULL_VALUE"
            | "IS_VARCHAR"
            | "IS_CHAR"
            | "IS_BINARY"
            | "IS_NUMBER"
            | "IS_INTEGER"
            | "IS_DECIMAL"
            | "IS_DOUBLE"
            | "IS_DATE"
            | "IS_DATE_VALUE"
            | "IS_TIME"
            | "IS_TIMESTAMP_LTZ"
            | "IS_TIMESTAMP_NTZ"
            | "IS_TIMESTAMP_TZ"
            | "IS_ROLE_IN_SESSION"
            | "IS_DATABASE_ROLE_IN_SESSION"
            | "EQUAL_NULL"
            | "CONTAINS"
            | "STARTSWITH"
            | "STARTS_WITH"
            | "ENDSWITH"
            | "ENDS_WITH"
            | "RLIKE"
            | "REGEXP_LIKE"
            | "REGEXP"
            | "ARRAY_CONTAINS"
            | "ARRAYS_OVERLAP"
            | "IS_ARRAY_CONTAINED_IN"
            // The VARIANT predicates and casts keep their plain names, and
            // `x::BOOLEAN` over a VARIANT becomes `sf_cast_boolean` before this
            // layer runs (see `json_rewrite`).
            | "AS_BOOLEAN"
            | "SF_CAST_BOOLEAN"
            | "SF_JSON_EQ"
            | "BOOLAND"
            | "BOOLOR"
            | "BOOLXOR"
            | "BOOLNOT"
            | "SF_BOOL_AND"
            | "SF_BOOL_OR"
            | "SF_BOOL_XOR"
            | "SF_BOOL_NOT"
            | "SF_BOOL_COERCE"
            | "SF_CONV_TO_BOOLEAN"
            | "SF_CONV_TRY_TO_BOOLEAN"
    )
}

fn is_boolean_type(data_type: &SqlDataType) -> bool {
    match data_type {
        SqlDataType::Boolean | SqlDataType::Bool => true,
        SqlDataType::Custom(name, _) => {
            last_name(name).is_some_and(|name| matches!(name.as_str(), "BOOLEAN" | "BOOL"))
        }
        _ => false,
    }
}

fn is_text_type(data_type: &SqlDataType) -> bool {
    if matches!(
        data_type,
        SqlDataType::Varchar(_)
            | SqlDataType::Char(_)
            | SqlDataType::CharVarying(_)
            | SqlDataType::CharacterVarying(_)
            | SqlDataType::Character(_)
            | SqlDataType::Nvarchar(_)
            | SqlDataType::String(_)
            | SqlDataType::Text
            | SqlDataType::Clob(_)
    ) {
        return true;
    }
    matches!(
        data_type,
        SqlDataType::Custom(name, _)
            if last_name(name).is_some_and(|name| matches!(
                name.as_str(),
                "STRING" | "TEXT" | "VARCHAR" | "VARCHAR2" | "CHAR" | "CHARACTER" | "NCHAR"
                    | "NVARCHAR" | "NVARCHAR2"
            ))
    )
}

fn is_numeric_type(data_type: &SqlDataType) -> bool {
    if matches!(
        data_type,
        SqlDataType::TinyInt(_)
            | SqlDataType::SmallInt(_)
            | SqlDataType::Int(_)
            | SqlDataType::Integer(_)
            | SqlDataType::BigInt(_)
            | SqlDataType::MediumInt(_)
            | SqlDataType::Decimal(_)
            | SqlDataType::Numeric(_)
            | SqlDataType::Dec(_)
            | SqlDataType::Float(_)
            | SqlDataType::Real
            | SqlDataType::Double(_)
            | SqlDataType::DoublePrecision
            | SqlDataType::Float4
            | SqlDataType::Float8
    ) {
        return true;
    }
    matches!(data_type, SqlDataType::Custom(name, _) if last_name(name).is_some_and(|name| matches!(name.as_str(), "NUMBER" | "NUMERIC" | "DECIMAL" | "DEC" | "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" | "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "REAL")))
}

/// The planable type for a numeric cast target, with Snowflake's `NUMBER`
/// defaults (bare `NUMBER` is `NUMBER(38, 0)`).
fn numeric_cast_data_type(data_type: &SqlDataType) -> Option<SqlDataType> {
    match data_type {
        // A bare `DECIMAL` is Snowflake's `NUMBER(38, 0)`, not the planner's
        // default scale.
        SqlDataType::Decimal(info) | SqlDataType::Numeric(info) | SqlDataType::Dec(info) => {
            Some(SqlDataType::Decimal(match info {
                ExactNumberInfo::None => ExactNumberInfo::PrecisionAndScale(38, 0),
                info => *info,
            }))
        }
        SqlDataType::TinyInt(_)
        | SqlDataType::SmallInt(_)
        | SqlDataType::Int(_)
        | SqlDataType::Integer(_)
        | SqlDataType::BigInt(_)
        | SqlDataType::MediumInt(_) => Some(SqlDataType::BigInt(None)),
        SqlDataType::Float(_)
        | SqlDataType::Real
        | SqlDataType::Double(_)
        | SqlDataType::DoublePrecision
        | SqlDataType::Float4
        | SqlDataType::Float8 => Some(SqlDataType::Double(ExactNumberInfo::None)),
        SqlDataType::Custom(name, arguments) => match last_name(name)?.as_str() {
            "NUMBER" | "NUMERIC" | "DECIMAL" | "DEC" => {
                Some(SqlDataType::Decimal(number_info(arguments)))
            }
            "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" | "BYTEINT" => {
                Some(SqlDataType::BigInt(None))
            }
            "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "REAL" => {
                Some(SqlDataType::Double(ExactNumberInfo::None))
            }
            _ => None,
        },
        _ => None,
    }
}

/// The target of `TO_NUMBER(x[, p[, s]])`.
fn to_number_target(args: &[Expr]) -> SqlDataType {
    let number = |expr: &Expr| match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(text, _) => text.parse::<u64>().ok(),
            _ => None,
        },
        _ => None,
    };
    let (precision, scale) = match args {
        [_, precision] => (number(precision), None),
        [_, precision, scale] => (number(precision), number(scale)),
        _ => (None, None),
    };
    SqlDataType::Decimal(number_info_from(precision, scale.map(|scale| scale as i64)))
}

/// `NUMBER` / `NUMBER(p)` / `NUMBER(p, s)` with Snowflake's defaults.
fn number_info(arguments: &[String]) -> ExactNumberInfo {
    let (precision, scale) = match arguments {
        [precision] => (precision.parse::<u64>().ok(), None),
        [precision, scale, ..] => (precision.parse::<u64>().ok(), scale.parse::<i64>().ok()),
        [] => (None, None),
    };
    number_info_from(precision, scale)
}

fn number_info_from(precision: Option<u64>, scale: Option<i64>) -> ExactNumberInfo {
    match (precision, scale) {
        (Some(precision), Some(scale)) => ExactNumberInfo::PrecisionAndScale(precision, scale),
        (Some(precision), None) => ExactNumberInfo::Precision(precision),
        _ => ExactNumberInfo::PrecisionAndScale(38, 0),
    }
}

fn plain_args(function: &datafusion::sql::sqlparser::ast::Function) -> Option<Vec<Expr>> {
    use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments};
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return None;
    }
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr.clone()),
            _ => None,
        })
        .collect()
}
