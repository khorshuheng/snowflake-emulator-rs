//! Numeric syntax the SQL planner cannot handle, fixed up in the AST.
//!
//! Two rewrites, both context-free so they can run once on the parsed statement
//! rather than at each execution entry point:
//!
//! * `::NUMBER(p,s)` / `CAST(x AS NUMBER(p,s))` — the Snowflake dialect yields
//!   `DataType::Custom("NUMBER", [p, s])`, which `datafusion-sql` refuses to
//!   plan ("Unsupported SQL type NUMBER(3, 2)"). Translate it to
//!   `DataType::Numeric`, the form DataFusion understands.
//! * exponent literals — `1e3` reaches the planner as a decimal with precision 1
//!   and scale −3, which is not representable and evaluates to the wrong value.
//!   Snowflake normalises the literal to positional `NUMBER`
//!   (`SYSTEM$TYPEOF(1e10)` is `NUMBER(11,0)`), so write it out positionally
//!   before planning.
//!
//! Anything else numeric (operator result types, `CEIL`/`FLOOR` scale, ROUND's
//! third argument) needs the catalog or reaches the function registry, so it
//! belongs to `num_udf`/`num_semantics` instead. See `docs/number-functions.md`.
//!
//! A string *literal* cast reaches [`rewrite_statement`]; a VARCHAR *column*'s
//! type is known only after planning, so [`rewrite_plan`] applies the same
//! string-to-`NUMBER` grammar behind a planned cast.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType as ArrowDataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{Expr as LogicalExpr, ExprSchemable, LogicalPlan};
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, CastKind, CeilFloorKind, DataType, ExactNumberInfo, Expr, Function,
    FunctionArg, FunctionArgExpr, FunctionArguments, Ident, Query, Select, SelectItem, Statement,
    UnaryOperator, Value, ValueWithSpan, VisitMut, VisitorMut, WindowSpec, WindowType,
};

use crate::engine::num_semantics::{self, PositionalNumber};
use crate::engine::num_udf::{self, NumFunction};
use crate::engine::plan_names::{Renamed, renamed_column, renamed_fields};
use crate::error::EmulatorError;

/// Apply every context-free numeric rewrite to `statement`.
///
/// Fails when a numeric literal cannot be represented as `NUMBER(38,37)`, which
/// is the one case Snowflake rejects with `100046 (22003)`.
pub(crate) fn rewrite_statement(statement: &mut Statement) -> Result<(), EmulatorError> {
    let mut visitor = NumVisitor::default();
    match statement.visit(&mut visitor) {
        ControlFlow::Continue(()) => {}
        ControlFlow::Break(error) => return Err(error),
    }
    // A seeded `RANDOM(seed)` needs a row position that survives the executor's
    // one-row batches (`TABLE(GENERATOR(...))` is a recursive CTE). Only the
    // SELECT list and ORDER BY may carry a window function, so those positions
    // get a hidden `ROW_NUMBER() OVER ()` argument; other clauses keep the UDF's
    // batch row index. `ROW_NUMBER()` over nothing is a constant 1 for a query
    // with no row source, which keeps `SELECT RANDOM(42)` one value.
    let _ = statement.visit(&mut RandomRowNumbers);
    Ok(())
}

struct RandomRowNumbers;

impl VisitorMut for RandomRowNumbers {
    type Break = ();

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        for item in &mut select.projection {
            match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                    inject_random_row_number(expr, true);
                }
                _ => {}
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        if let Some(order_by) = &mut query.order_by
            && let datafusion::sql::sqlparser::ast::OrderByKind::Expressions(expressions) =
                &mut order_by.kind
        {
            for expression in expressions {
                inject_random_row_number(&mut expression.expr, true);
            }
        }
        ControlFlow::Continue(())
    }
}

/// Visit one expression and add the hidden row-number argument to each seeded
/// `sf_num_random(seed)` outside an aggregate or window call. Nested queries are
/// skipped: the statement visitor reaches their own SELECT lists and ORDER BYs.
fn inject_random_row_number(expr: &mut Expr, allow_window: bool) {
    let mut visitor = InjectRandomRowNumbers {
        allow_window: vec![allow_window],
        query_depth: 0,
    };
    let _ = expr.visit(&mut visitor);
}

struct InjectRandomRowNumbers {
    allow_window: Vec<bool>,
    query_depth: usize,
}

impl VisitorMut for InjectRandomRowNumbers {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.query_depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        let current = *self.allow_window.last().unwrap_or(&false);
        let mut child = current;
        if self.query_depth == 0
            && let Expr::Function(function) = expr
        {
            let name = function.name.to_string().to_uppercase();
            let is_window = function.over.is_some();
            let is_aggregate = !is_window && super::select_rewrite::is_aggregate_name(&name);
            if name == "SF_NUM_RANDOM"
                && current
                && !is_window
                && !is_aggregate
                && has_one_argument(function)
                && let FunctionArguments::List(list) = &mut function.args
            {
                list.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(
                    row_number_over_nothing(),
                )));
            }
            if is_window || is_aggregate {
                child = false;
            }
        }
        self.allow_window.push(child);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _expr: &mut Expr) -> ControlFlow<Self::Break> {
        self.allow_window.pop();
        ControlFlow::Continue(())
    }
}

fn has_one_argument(function: &Function) -> bool {
    match &function.args {
        FunctionArguments::List(list) => list.args.len() == 1,
        _ => false,
    }
}

fn row_number_over_nothing() -> Expr {
    let mut function = match super::ast_helpers::function_expr("ROW_NUMBER", Vec::new()) {
        Expr::Function(function) => function,
        other => return other,
    };
    function.over = Some(WindowType::WindowSpec(WindowSpec {
        window_name: None,
        partition_by: Vec::new(),
        order_by: Vec::new(),
        window_frame: None,
    }));
    Expr::Function(function)
}

/// Route a planned `CAST(<text> AS <fixed-point>)` through `TO_NUMBER`.
///
/// A string *literal* is rewritten in the AST (`NumVisitor`), but a column's
/// type is known only after planning; without this pass it reaches Arrow's
/// string-to-decimal cast, which rejects exponent notation (`'1e3'`) and
/// truncates where Snowflake rounds. The UDF returns the cast's declared
/// `NUMBER(p, s)` type, and an integer target reads as Snowflake's
/// `NUMBER(38,0)` rather than the planner's narrower Arrow integer, so values
/// up to 38 digits convert the way a literal cast does. Rebuilding a node can
/// rename a derived field (a window's `ORDER BY` names the window column), so
/// column references in its ancestors follow the rename.
pub(crate) fn rewrite_plan(plan: LogicalPlan) -> Result<LogicalPlan, EmulatorError> {
    let rewritten = rewrite_plan_node(plan).map_err(EmulatorError::from)?;
    Ok(rewritten.data)
}

fn rewrite_plan_node(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>, DataFusionError> {
    // A cast can also sit inside an expression subquery, which is not one of
    // the plan's inputs.
    let mapped = plan.map_subqueries(rewrite_plan_node)?;
    let mut changed = mapped.transformed;
    let plan = mapped.data;
    let children = plan
        .inputs()
        .iter()
        .map(|input| (*input).clone())
        .collect::<Vec<_>>();
    let mut inputs = Vec::with_capacity(children.len());
    let mut renamed = Vec::new();
    for child in children {
        let before = child
            .schema()
            .iter()
            .map(|(qualifier, field)| (qualifier.cloned(), field.name().clone()))
            .collect::<Vec<_>>();
        let rewritten = rewrite_plan_node(child)?;
        changed |= rewritten.transformed;
        if rewritten.transformed {
            renamed.extend(renamed_fields(&before, rewritten.data.schema()));
        }
        inputs.push(rewritten.data);
    }
    // Expression columns come from the node's inputs; a join's predicate can
    // name a column on either side, so merge both schemas when they disjoint.
    let scope = expression_scope(&inputs, &plan);
    let mut expressions = Vec::new();
    for expression in plan.expressions() {
        let rewritten = rewrite_expression(expression, &scope, &renamed)?;
        changed |= rewritten.transformed;
        expressions.push(rewritten.data);
    }
    if !changed {
        return Ok(Transformed::new(plan, false, TreeNodeRecursion::Continue));
    }
    let plan = plan.with_new_exprs(expressions, inputs)?;
    Ok(Transformed::new(plan, true, TreeNodeRecursion::Continue))
}

fn expression_scope(inputs: &[LogicalPlan], plan: &LogicalPlan) -> Arc<DFSchema> {
    match inputs {
        [] => Arc::clone(plan.schema()),
        [input] => Arc::clone(input.schema()),
        _ => {
            let mut merged = inputs[0].schema().as_ref().clone();
            for input in &inputs[1..] {
                let Ok(joined) = merged.join(input.schema()) else {
                    return Arc::clone(plan.schema());
                };
                merged = joined;
            }
            Arc::new(merged)
        }
    }
}

fn rewrite_expression(
    expression: LogicalExpr,
    scope: &DFSchema,
    renamed: &[Renamed],
) -> Result<Transformed<LogicalExpr>, DataFusionError> {
    expression.transform_up(|expression| match expression {
        LogicalExpr::Column(mut column) => match renamed_column(&column, renamed) {
            Some(after) => {
                column.name = after;
                Ok(Transformed::yes(LogicalExpr::Column(column)))
            }
            None => Ok(Transformed::no(LogicalExpr::Column(column))),
        },
        other => Ok(rewrite_string_cast(other, scope)),
    })
}

fn rewrite_string_cast(expression: LogicalExpr, scope: &DFSchema) -> Transformed<LogicalExpr> {
    let (inner, target_type, fallible) = match &expression {
        LogicalExpr::Cast(cast) => (&cast.expr, cast.field.data_type(), false),
        LogicalExpr::TryCast(cast) => (&cast.expr, cast.field.data_type(), true),
        _ => return Transformed::no(expression),
    };
    let Some((precision, scale)) = arrow_string_cast_spec(target_type) else {
        return Transformed::no(expression);
    };
    let source_type = match inner.get_type(scope) {
        Ok(data_type) => data_type,
        Err(_) => return Transformed::no(expression),
    };
    if !crate::engine::scalars::is_text(&source_type) {
        return Transformed::no(expression);
    }
    let name = expression.schema_name().to_string();
    let call = LogicalExpr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
            num_udf::NumToNumberUdf { fallible },
        )),
        vec![
            (**inner).clone(),
            LogicalExpr::Literal(ScalarValue::Int64(Some(i64::from(precision))), None),
            LogicalExpr::Literal(ScalarValue::Int64(Some(scale)), None),
        ],
    ));
    Transformed::yes(call.alias(name))
}

/// The `(precision, scale)` an Arrow cast target reads as under Snowflake's
/// string-to-number grammar. Integer targets are `NUMBER(38, 0)`, matching
/// [`string_cast_spec`].
fn arrow_string_cast_spec(data_type: &ArrowDataType) -> Option<(u8, i64)> {
    if let ArrowDataType::Decimal128(precision, scale) = data_type
        && *scale >= 0
    {
        return Some((*precision, i64::from(*scale)));
    }
    if matches!(
        data_type,
        ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::UInt8
            | ArrowDataType::UInt16
            | ArrowDataType::UInt32
            | ArrowDataType::UInt64
    ) {
        return Some((crate::model::types::MAX_PRECISION, 0));
    }
    None
}

#[derive(Default)]
struct NumVisitor {
    /// Original projection text per `Select` nesting level. A rewritten unnamed
    /// projection is re-labelled with what the user wrote, so `cursor.description`
    /// reports `TO_NUMBER('1', '99.9')` rather than `sf_num_to_number(…)`.
    projections: Vec<Vec<Option<String>>>,
}

impl VisitorMut for NumVisitor {
    type Break = EmulatorError;

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        self.projections.push(
            select
                .projection
                .iter()
                .map(|item| match item {
                    SelectItem::UnnamedExpr(expr) => Some(expr.to_string()),
                    _ => None,
                })
                .collect(),
        );
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        let Some(originals) = self.projections.pop() else {
            return ControlFlow::Continue(());
        };
        for (item, original) in select.projection.iter_mut().zip(originals) {
            let Some(original) = original else {
                continue;
            };
            let SelectItem::UnnamedExpr(expression) = item else {
                continue;
            };
            // Only label expressions this pass actually rewrote.
            if expression.to_string() == original {
                continue;
            }
            let expression = std::mem::replace(expression, Expr::Value(Value::Null.into()));
            *item = SelectItem::ExprWithAlias {
                expr: expression,
                alias: Ident::with_quote('"', original),
            };
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Function(_) = expr {
            let replacement = match rewrite_function(expr) {
                Ok(replacement) => replacement,
                Err(error) => return ControlFlow::Break(error),
            };
            if let Some(replacement) = replacement {
                *expr = replacement;
            }
            return ControlFlow::Continue(());
        }
        match expr {
            Expr::Cast {
                kind,
                expr: inner,
                data_type,
                ..
            } => {
                if let Err(error) = normalize_numeric_type(data_type) {
                    return ControlFlow::Break(error);
                }
                // `'1e3'::NUMBER(10,2)`, `' 1e10 '::INT`: Snowflake reads a
                // string into a fixed-point number with its own grammar —
                // surrounding whitespace trimmed, an omitted mantissa or
                // exponent read as 0, half-away-from-zero rounding to the target
                // scale — and neither Arrow's decimal cast nor its integer cast
                // does. `TO_NUMBER` is that grammar (`parse_decimal_outcome`),
                // including the `100038`/`100039` split, so route the whole cast
                // through it. `TRY_CAST` keeps the same grammar but answers NULL
                // where the strict spelling raises, so it uses the fallible twin.
                let spec = match string_cast_spec(data_type) {
                    Ok(spec) => spec,
                    Err(error) => return ControlFlow::Break(error),
                };
                if let Expr::Value(value) = inner.as_ref()
                    && let Value::SingleQuotedString(text) = &value.value
                    && let Some((precision, scale)) = spec
                {
                    let fallible = matches!(kind, CastKind::TryCast | CastKind::SafeCast);
                    let text = Expr::Value(Value::SingleQuotedString(text.clone()).into());
                    *expr = num_udf::call_expr(
                        num_udf::NumToNumberUdf::udf_name(fallible),
                        vec![
                            text,
                            integer_literal(i64::try_from(precision).unwrap_or(38)),
                            integer_literal(scale),
                        ],
                    );
                }
            }
            Expr::Ceil { expr: inner, field } => {
                let Some(scale) = ceil_floor_scale(field) else {
                    return ControlFlow::Continue(());
                };
                let value = arithmetic_operand((**inner).clone());
                *expr = num_udf::call_expr(num_udf::NumRounding::Ceil.name(), vec![value, scale]);
            }
            Expr::Floor { expr: inner, field } => {
                let Some(scale) = ceil_floor_scale(field) else {
                    return ControlFlow::Continue(());
                };
                let value = arithmetic_operand((**inner).clone());
                *expr = num_udf::call_expr(num_udf::NumRounding::Floor.name(), vec![value, scale]);
            }
            Expr::BinaryOp { left, op, right } => {
                let function = match op {
                    BinaryOperator::Plus => NumFunction::Add,
                    BinaryOperator::Minus => NumFunction::Sub,
                    BinaryOperator::Multiply => NumFunction::Mul,
                    BinaryOperator::Divide => NumFunction::Div,
                    BinaryOperator::Modulo => NumFunction::Mod,
                    _ => return ControlFlow::Continue(()),
                };
                if !rewrite_operator(op, left, right) {
                    return ControlFlow::Continue(());
                }
                let left = arithmetic_operand((**left).clone());
                let right = arithmetic_operand((**right).clone());
                *expr = num_udf::binary_expr(function, left, right);
            }
            Expr::TypedString(typed) => {
                // `DECFLOAT '1e1000'`
                if let DataType::Custom(name, _) = &typed.data_type
                    && name.to_string().eq_ignore_ascii_case("DECFLOAT")
                {
                    return ControlFlow::Break(decfloat_unsupported());
                }
            }
            Expr::Value(value) => {
                let Value::Number(text, _) = &mut value.value else {
                    return ControlFlow::Continue(());
                };
                match num_semantics::positional_number(text) {
                    PositionalNumber::Value(positional) => *text = positional,
                    // A literal that no `NUMBER` can hold is a FLOAT in
                    // Snowflake (`1e308`, `1e40`, `1.2e-39`, and a decimal with
                    // more than 37 fractional digits). An *integer* literal
                    // beyond 38 digits is the one case that errors.
                    PositionalNumber::Float => {
                        *expr = double_literal(text);
                    }
                    PositionalNumber::NotExponent => {
                        if num_semantics::literal_precision_scale(text).is_none() {
                            if text.contains('.') {
                                *expr = double_literal(text);
                            } else {
                                return ControlFlow::Break(
                                    EmulatorError::IntegerLiteralOutOfRange(literal_excerpt(text)),
                                );
                            }
                        }
                    }
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// A bounded excerpt of a literal, for an error message that must not echo a
/// 200 KB number back to the client.
fn literal_excerpt(text: &str) -> String {
    const LIMIT: usize = 64;
    match text.char_indices().nth(LIMIT) {
        Some((index, _)) => format!("{}… ({} digits)", &text[..index], text.len()),
        None => text.to_string(),
    }
}

/// `CAST('<text>' AS DOUBLE)`: the text form, because the planner would re-read
/// an exponent literal beyond `NUMBER` range with the same rejection.
fn double_literal(text: &str) -> Expr {
    Expr::Cast {
        expr: Box::new(Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(text.to_string()),
            span: datafusion::sql::sqlparser::tokenizer::Span::empty(),
        })),
        data_type: DataType::Double(ExactNumberInfo::None),
        format: None,
        kind: CastKind::Cast,
        array: false,
    }
}

fn is_numeric_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Numeric(_) | DataType::Decimal(_) | DataType::Dec(_)
    )
}

/// Rewrite a numeric function call whose Snowflake behaviour the builtin
/// registry cannot provide: the missing names (`MOD`, `SIGN`, `SQUARE`,
/// `DIV0`, `DIV0NULL`, `WIDTH_BUCKET`, `FACTORIAL`), the `LOG`/`LN` domain
/// errors, and the `TRUNCATE` alias.
fn rewrite_function(function: &Expr) -> Result<Option<Expr>, EmulatorError> {
    let Expr::Function(function) = function else {
        return Ok(None);
    };
    let name = function.name.to_string().to_uppercase();
    // `TRUNCATE` and `TRUNC` are one function.
    let name = if name == "TRUNCATE" {
        "TRUNC".to_string()
    } else {
        name
    };
    if name == "ROUND" || name == "TRUNC" {
        return rewrite_rounding(function, &name);
    }
    if name == "TO_DECFLOAT" || name == "TRY_TO_DECFLOAT" || name == "DECFLOAT" {
        return Err(decfloat_unsupported());
    }
    if let Some(bit) = num_udf::NumBit::from_sql_name(&name) {
        let Some(args) = function_arguments(function) else {
            return Ok(None);
        };
        if args.len() != bit.arity() {
            return Ok(None);
        }
        let args = args.into_iter().map(arithmetic_operand).collect();
        return Ok(Some(num_udf::call_expr(bit.name(), args)));
    }
    if let Some(predicate) = num_udf::NumVariantType::from_sql_name(&name) {
        let Some(args) = function_arguments(function) else {
            return Ok(None);
        };
        if args.len() != 1 {
            return Ok(None);
        }
        return Ok(Some(num_udf::call_expr(predicate.name(), args)));
    }
    if let Some(generator) = num_udf::NumDataGen::from_sql_name(&name) {
        let Some(args) = function_arguments(function) else {
            return Ok(None);
        };
        let valid_arity = if matches!(generator, num_udf::NumDataGen::Random) {
            args.len() <= 1
        } else {
            (2..=3).contains(&args.len())
        };
        if !valid_arity {
            return Ok(None);
        }
        return Ok(Some(num_udf::call_expr(generator.name(), args)));
    }
    if matches!(
        name.as_str(),
        "TO_NUMBER"
            | "TO_DECIMAL"
            | "TO_NUMERIC"
            | "TRY_TO_NUMBER"
            | "TRY_TO_DECIMAL"
            | "TRY_TO_NUMERIC"
            | "AS_NUMBER"
    ) {
        return rewrite_to_number(function, &name);
    }
    if name == "TO_DOUBLE" || name == "TRY_TO_DOUBLE" {
        return rewrite_to_double(function, &name);
    }
    if name == "CEIL" || name == "FLOOR" {
        // The parser uses a dedicated `Expr::Ceil`/`Expr::Floor` node only for
        // simple forms; a general second argument arrives as a plain call.
        let Some(args) = function_arguments(function) else {
            return Ok(None);
        };
        if args.is_empty() || args.len() > 2 {
            return Ok(None);
        }
        let rounding = if name == "CEIL" {
            num_udf::NumRounding::Ceil
        } else {
            num_udf::NumRounding::Floor
        };
        let value = arithmetic_operand(args[0].clone());
        let scale = args
            .get(1)
            .cloned()
            .unwrap_or_else(|| Expr::Value(Value::Number("0".into(), false).into()));
        return Ok(Some(num_udf::call_expr(
            rounding.name(),
            vec![value, scale],
        )));
    }
    if name == "MOD" {
        let Some(args) = function_arguments(function) else {
            return Ok(None);
        };
        if args.len() != 2 {
            return Ok(None);
        }
        if args.iter().any(|arg| matches!(arg, Expr::Interval(_))) {
            return Ok(None);
        }
        let args = args.into_iter().map(arithmetic_operand).collect();
        return Ok(Some(num_udf::call_expr(NumFunction::Mod.name(), args)));
    }
    let Some(scalar) = num_udf::scalar_from_sql_name(&name) else {
        return Ok(None);
    };
    let Some(args) = function_arguments(function) else {
        return Ok(None);
    };
    if args.len() != scalar.arity() {
        if name == "LOG" {
            // Snowflake requires both arguments; DataFusion accepts one.
            return Err(EmulatorError::Sql(
                "Function 'LOG' requires 2 arguments".to_string(),
            ));
        }
        return Ok(None);
    }
    let args = args.into_iter().map(arithmetic_operand).collect();
    Ok(Some(num_udf::call_expr(scalar.udf_name(), args)))
}

/// `TO_NUMBER`/`TO_DECIMAL`/`TO_NUMERIC`, their `TRY_` forms and `AS_NUMBER`.
///
/// The signature is `TO_NUMBER(expr [, format] [, precision [, scale]])`. An
/// empty format is dropped; a non-empty format model is rejected explicitly
/// rather than ignored. Precision/scale must be constants, because they decide
/// the declared result type.
fn rewrite_to_number(
    function: &datafusion::sql::sqlparser::ast::Function,
    name: &str,
) -> Result<Option<Expr>, EmulatorError> {
    let Some(mut args) = function_arguments(function) else {
        return Ok(None);
    };
    let fallible = name.starts_with("TRY_");
    if name == "AS_NUMBER" {
        if args.len() != 1 {
            return Ok(None);
        }
        return Ok(Some(num_udf::call_expr(
            num_udf::NumToNumberUdf::udf_name(false),
            vec![args.remove(0), integer_literal(38), integer_literal(0)],
        )));
    }
    let mut mask = None;
    if let Some(Expr::Value(value)) = args.get(1)
        && let Value::SingleQuotedString(format) = &value.value
    {
        if !format.is_empty() {
            // Validate now so an unsupported element is an error at the call,
            // not a silently different number at execution.
            mask = Some(crate::engine::num_format::parse_mask(format)?.encode());
        }
        args.remove(1);
    }
    if args.is_empty() || args.len() > 3 {
        return Ok(None);
    }
    let precision = match args.get(1) {
        Some(expr) => constant_integer(expr)?,
        None => None,
    };
    let scale = match args.get(2) {
        Some(expr) => constant_integer(expr)?,
        None => None,
    };
    if (args.len() >= 2 && precision.is_none()) || (args.len() == 3 && scale.is_none()) {
        // A non-constant precision/scale cannot decide the declared type.
        return Ok(None);
    }
    let precision = precision
        .map(|value| u64::try_from(value).unwrap_or(0))
        .unwrap_or(u64::from(crate::model::types::MAX_PRECISION));
    let scale = scale.unwrap_or(0);
    // Validates the same ranges a NUMBER declaration does.
    crate::model::types::parse_number_type(precision, scale)?;
    let mut arguments = vec![
        args.remove(0),
        integer_literal(i64::try_from(precision).unwrap_or(38)),
        integer_literal(scale),
    ];
    if let Some(mask) = mask {
        arguments.push(Expr::Value(Value::SingleQuotedString(mask).into()));
    }
    Ok(Some(num_udf::call_expr(
        num_udf::NumToNumberUdf::udf_name(fallible),
        arguments,
    )))
}

/// `TO_DOUBLE(expr [, format])` and its `TRY_` form.
///
/// Snowflake reads the string with its own grammar — `'1e10'`, `'inf'`,
/// `' .5e1 '` all convert — so the cast is left to Arrow's `Float64` parser,
/// which accepts the same spellings and fails on the same ones (`'1e'`,
/// `'e5'`), and whose failure the error mapping turns into `100038 (22018)`.
/// `TRY_TO_DOUBLE` becomes a `TRY_CAST`, which answers NULL instead.
///
/// A format model is rejected rather than ignored: the documented `TO_DOUBLE`
/// accepts one, and silently reading the value as if it had none would be worse.
fn rewrite_to_double(
    function: &datafusion::sql::sqlparser::ast::Function,
    name: &str,
) -> Result<Option<Expr>, EmulatorError> {
    let Some(mut args) = function_arguments(function) else {
        return Ok(None);
    };
    if args.len() == 2
        && let Expr::Value(value) = &args[1]
        && let Value::SingleQuotedString(format) = &value.value
    {
        if !format.is_empty() {
            return Err(EmulatorError::Unsupported(format!(
                "TO_DOUBLE format models are not supported yet ('{format}')"
            )));
        }
        args.pop();
    }
    if args.len() != 1 {
        return Ok(None);
    }
    Ok(Some(Expr::Cast {
        kind: if name.starts_with("TRY_") {
            CastKind::TryCast
        } else {
            CastKind::Cast
        },
        expr: Box::new(args.remove(0)),
        data_type: DataType::Double(ExactNumberInfo::None),
        format: None,
        array: false,
    }))
}

fn constant_integer(expr: &Expr) -> Result<Option<i64>, EmulatorError> {
    let Expr::Value(value) = expr else {
        return Ok(None);
    };
    let Value::Number(text, _) = &value.value else {
        return Ok(None);
    };
    text.parse::<i64>()
        .map(Some)
        .map_err(|_| EmulatorError::Unsupported(format!("expected an integer, found {text}")))
}

fn integer_literal(value: i64) -> Expr {
    Expr::Value(Value::Number(value.to_string(), false).into())
}

// Temporal casts (`TIMESTAMP_NTZ`, `DATETIME`, `TIMESTAMP_LTZ`, `TIMESTAMP_TZ`,
// `TIME`) belong to the date/time layer: `dt_rewrite` turns them into its
// conversion UDFs, and `tz_rewrite` owns the offset column for `TIMESTAMP_TZ`.
// This module only normalises the numeric type spellings.

fn decfloat_unsupported() -> EmulatorError {
    EmulatorError::Unsupported(crate::model::types::DECFLOAT_UNSUPPORTED.to_string())
}

/// `CEIL`/`FLOOR` carry their scale argument in a dedicated AST node.
fn ceil_floor_scale(field: &CeilFloorKind) -> Option<Expr> {
    use datafusion::sql::sqlparser::ast::DateTimeField;
    match field {
        CeilFloorKind::Scale(value) => Some(Expr::Value(value.clone())),
        // `CEIL(x)` without a scale is `CEIL(x TO NoDateTime)` in the AST.
        CeilFloorKind::DateTimeField(DateTimeField::NoDateTime) => {
            Some(Expr::Value(Value::Number("0".into(), false).into()))
        }
        CeilFloorKind::DateTimeField(_) => None,
    }
}

/// `ROUND` / `TRUNC`, including ROUND's third argument and Snowflake's named
/// argument form (`ROUND(EXPR => …, SCALE => …, ROUNDING_MODE => …)`).
fn rewrite_rounding(
    function: &datafusion::sql::sqlparser::ast::Function,
    name: &str,
) -> Result<Option<Expr>, EmulatorError> {
    use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments};
    let rounding = if name == "ROUND" {
        num_udf::NumRounding::Round
    } else {
        num_udf::NumRounding::Trunc
    };
    let FunctionArguments::List(list) = &function.args else {
        return Ok(None);
    };
    let mut positional: Vec<Expr> = Vec::new();
    let mut named: Vec<(String, Expr)> = Vec::new();
    for arg in &list.args {
        match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => positional.push(expr.clone()),
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::Expr(expr),
                ..
            } => named.push((name.value.to_uppercase(), expr.clone())),
            FunctionArg::Named { .. } => return Ok(None),
            _ => return Ok(None),
        }
    }
    if !named.is_empty() {
        let lookup = |key: &str| {
            named
                .iter()
                .find(|(name, _)| name == key)
                .map(|(_, expr)| expr.clone())
        };
        let Some(value) = lookup("EXPR") else {
            return Ok(None);
        };
        positional = vec![
            value,
            lookup("SCALE").unwrap_or_else(|| Expr::Value(Value::Number("0".into(), false).into())),
        ];
        if let Some(mode) = lookup("ROUNDING_MODE") {
            positional.push(mode);
        }
    }
    if positional.is_empty() || positional.len() > 3 {
        return Ok(None);
    }
    // `TRUNC(date, 'MONTH')` is the temporal overload: it is `DATE_TRUNC`
    // under a different name, so hand it to the temporal path. A NULL part is
    // NULL for any value — live answers the NULL type for `TRUNC(123.456, NULL)`
    // and even `TRUNC('abc', NULL)` — and `DATE_TRUNC` with a NULL part answers
    // NULL whatever the value's type is, so it routes the same way.
    if name == "TRUNC"
        && let Some(Expr::Value(part)) = positional.get(1)
        && matches!(part.value, Value::SingleQuotedString(_) | Value::Null)
    {
        if positional.len() != 2 {
            return Ok(None);
        }
        return Ok(Some(num_udf::call_expr(
            "DATE_TRUNC",
            vec![positional[1].clone(), positional[0].clone()],
        )));
    }
    let mut args = Vec::with_capacity(3);
    args.push(arithmetic_operand(positional[0].clone()));
    args.push(
        positional
            .get(1)
            .cloned()
            .unwrap_or_else(|| Expr::Value(Value::Number("0".into(), false).into())),
    );
    if let Some(mode) = positional.get(2) {
        args.push(mode.clone());
    }
    Ok(Some(num_udf::call_expr(rounding.name(), args)))
}

/// Positional arguments of a plain call, or `None` for named/wildcard forms.
fn function_arguments(function: &datafusion::sql::sqlparser::ast::Function) -> Option<Vec<Expr>> {
    use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments};
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr.clone()),
            _ => None,
        })
        .collect()
}

/// Whether an operator may be replaced by its `sf_num_*` UDF.
///
/// `+`/`-` are also `DATE ± INTEGER` and `DATE ± INTERVAL` in this emulator, and
/// operand types are not available in a context-free rewrite, so those two are
/// only rewritten when both sides are *statically* numeric. `*`, `/` and `%` have
/// no temporal form; interval operands are still left alone.
fn rewrite_operator(op: &BinaryOperator, left: &Expr, right: &Expr) -> bool {
    match op {
        BinaryOperator::Plus | BinaryOperator::Minus => {
            is_statically_numeric(left) && is_statically_numeric(right)
        }
        _ => !matches!(left, Expr::Interval(_)) && !matches!(right, Expr::Interval(_)),
    }
}

/// A numeric literal, a numeric cast, a negation of one, or an expression this
/// rewriter already produced.
fn is_statically_numeric(expr: &Expr) -> bool {
    match expr {
        Expr::Value(value) => matches!(value.value, Value::Number(..)),
        Expr::Cast { data_type, .. } => is_numeric_type(data_type),
        Expr::Nested(inner) => is_statically_numeric(inner),
        Expr::UnaryOp { op, expr } => {
            matches!(op, UnaryOperator::Minus | UnaryOperator::Plus) && is_statically_numeric(expr)
        }
        Expr::Function(function) => NumFunction::from_name(&function.name.to_string()).is_some(),
        _ => false,
    }
}

/// Snowflake types an integer literal by its digit count (`1` is
/// `NUMBER(1,0)`), which is what feeds the operator's result type. Wrap it so
/// the UDF sees that precision instead of `Int64`'s 38.
pub(crate) fn arithmetic_operand(expr: Expr) -> Expr {
    match expr {
        Expr::UnaryOp { op, expr } if matches!(op, UnaryOperator::Minus | UnaryOperator::Plus) => {
            Expr::UnaryOp {
                op,
                expr: Box::new(arithmetic_operand(*expr)),
            }
        }
        other => wrap_integer_literal(other),
    }
}

fn wrap_integer_literal(expr: Expr) -> Expr {
    let Expr::Value(value) = &expr else {
        return expr;
    };
    let Value::Number(text, _) = &value.value else {
        return expr;
    };
    let Some((precision, scale)) = num_semantics::literal_precision_scale(text) else {
        return expr;
    };
    Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(expr),
        data_type: DataType::Numeric(ExactNumberInfo::PrecisionAndScale(
            u64::from(precision),
            i64::from(scale),
        )),
        format: None,
        array: false,
    }
}

/// `NUMBER` / `DECIMAL` / `NUMERIC` / `DEC` are parsed as custom types; the SQL
/// planner only maps `Decimal`/`Numeric`/`Dec`, so translate in place.
///
/// The result is a `DataType::Numeric`, which `json_rewrite` also understands
/// (`json_rewrite::numeric_type_parts`), so the two rewrites are order
/// independent.
///
/// Precision and scale are validated by the same rule the DDL path uses
/// (`model::types::parse_number_type`): `1 <= p <= 38`, `0 <= s <= 37`, `s <= p`.
/// Without that check DataFusion silently promotes `NUMBER(39..76, s)` to
/// `Decimal256`, which this emulator reports as a *text* column, and the scale
/// argument could wrap when converted.
fn normalize_numeric_type(data_type: &mut DataType) -> Result<(), EmulatorError> {
    if let DataType::Custom(name, _) = data_type
        && name.to_string().eq_ignore_ascii_case("DECFLOAT")
    {
        return Err(decfloat_unsupported());
    }
    let Some((precision, scale)) = numeric_cast_spec(data_type)? else {
        return Ok(());
    };
    let crate::model::types::SnowflakeType::Number { precision, scale } =
        crate::model::types::parse_number_type(precision, scale)?
    else {
        return Ok(());
    };
    *data_type = DataType::Numeric(ExactNumberInfo::PrecisionAndScale(
        u64::from(precision),
        i64::from(scale),
    ));
    Ok(())
}

/// `(precision, scale)` of a numeric cast target, applying Snowflake's defaults
/// (none means 38, scale defaults to 0). `None` means "not a numeric type", or a
/// spelling whose arguments cannot be read, which the planner reports itself.
fn numeric_cast_spec(data_type: &DataType) -> Result<Option<(u64, i64)>, EmulatorError> {
    match data_type {
        DataType::Custom(name, arguments) => {
            let canonical = name.to_string().to_uppercase();
            if !matches!(canonical.as_str(), "NUMBER" | "DECIMAL" | "NUMERIC" | "DEC") {
                return Ok(None);
            }
            if arguments.len() > 2 {
                return Ok(None);
            }
            let numbers = arguments
                .iter()
                .map(|argument| argument.parse::<i64>())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| {
                    EmulatorError::Unsupported(format!(
                        "{canonical} precision and scale must be integers"
                    ))
                })?;
            let spec = match numbers.as_slice() {
                [] => (u64::from(crate::model::types::MAX_PRECISION), 0),
                [precision] => (
                    u64::try_from(*precision).map_err(|_| invalid_argument())?,
                    0,
                ),
                [precision, scale] => (
                    u64::try_from(*precision).map_err(|_| invalid_argument())?,
                    *scale,
                ),
                _ => return Ok(None),
            };
            Ok(Some(spec))
        }
        // `DECIMAL`/`NUMERIC`/`DEC` already parse into these variants, so they
        // bypassed the `Custom` path above and kept DataFusion's default
        // `(38, 10)` for a bare `DECIMAL`. Snowflake treats all four spellings
        // as NUMBER, whose default scale is 0.
        DataType::Decimal(info) | DataType::Numeric(info) | DataType::Dec(info) => match info {
            ExactNumberInfo::None => Ok(Some((u64::from(crate::model::types::MAX_PRECISION), 0))),
            ExactNumberInfo::Precision(precision) => Ok(Some((*precision, 0))),
            ExactNumberInfo::PrecisionAndScale(precision, scale) => Ok(Some((*precision, *scale))),
        },
        _ => Ok(None),
    }
}

fn invalid_argument() -> EmulatorError {
    EmulatorError::Unsupported(
        "NUMBER precision and scale must be non-negative integers".to_string(),
    )
}

/// The `(precision, scale)` a *string* cast target reads as.
///
/// Snowflake's integer family is `NUMBER(38,0)`, and a string cast to `INT`
/// rounds and range-checks exactly like one (`'1.6'::INT` is 2, `'1e10'::INT`
/// overflows a `NUMBER(5,0)` the same way `::NUMBER` does). `numeric_cast_spec`
/// reports only the fixed-point spellings, because widening `INT` casts
/// everywhere would change the planner's Arrow type for a column cast too.
fn string_cast_spec(data_type: &DataType) -> Result<Option<(u64, i64)>, EmulatorError> {
    if is_integer_type(data_type) {
        return Ok(Some((u64::from(crate::model::types::MAX_PRECISION), 0)));
    }
    numeric_cast_spec(data_type)
}

fn is_integer_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::TinyInt(_)
            | DataType::SmallInt(_)
            | DataType::MediumInt(_)
            | DataType::Int(_)
            | DataType::Integer(_)
            | DataType::BigInt(_)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn try_rewrite(sql: &str) -> Result<String, EmulatorError> {
        let mut statement = Parser::parse_sql(&SnowflakeDialect {}, sql)
            .expect("parse")
            .remove(0);
        rewrite_statement(&mut statement)?;
        Ok(statement.to_string())
    }

    /// Rewrite and drop the projection labels this pass adds, so expression
    /// assertions stay about the expression. `try_rewrite` keeps them.
    fn rewrite(sql: &str) -> String {
        let mut statement = Parser::parse_sql(&SnowflakeDialect {}, sql)
            .expect("parse")
            .remove(0);
        rewrite_statement(&mut statement).expect("rewrite");
        strip_projection_labels(&mut statement);
        statement.to_string()
    }

    struct StripLabels;

    impl VisitorMut for StripLabels {
        type Break = ();

        fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
            for item in select.projection.iter_mut() {
                if let SelectItem::ExprWithAlias { expr, .. } = item {
                    *item = SelectItem::UnnamedExpr(expr.clone());
                }
            }
            ControlFlow::Continue(())
        }
    }

    fn strip_projection_labels(statement: &mut Statement) {
        let _ = statement.visit(&mut StripLabels);
    }

    fn projection_data_type(sql: &str) -> DataType {
        let mut statement = Parser::parse_sql(&SnowflakeDialect {}, sql)
            .expect("parse")
            .remove(0);
        rewrite_statement(&mut statement).expect("rewrite");
        let Statement::Query(query) = statement else {
            panic!("expected a query");
        };
        let datafusion::sql::sqlparser::ast::SetExpr::Select(select) = *query.body else {
            panic!("expected a select");
        };
        // The rewrite labels a rewritten projection with the SQL text it came
        // from; the label lives on the `SelectItem`, not on the expression.
        let expression = match select.projection.first().expect("projection") {
            SelectItem::UnnamedExpr(expr) => expr,
            SelectItem::ExprWithAlias { expr, .. } => expr,
            other => panic!("expected an expression projection, got {other:?}"),
        };
        let Expr::Cast { data_type, .. } = expression else {
            panic!("expected a cast, got {expression:?}");
        };
        data_type.clone()
    }

    #[test]
    fn number_cast_becomes_numeric() {
        assert_eq!(
            projection_data_type("SELECT 1::NUMBER(3,2)"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(3, 2))
        );
        assert_eq!(
            projection_data_type("SELECT CAST(1 AS NUMBER(3,2))"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(3, 2))
        );
    }

    #[test]
    fn bare_number_cast_becomes_numeric_without_arguments() {
        // Bare `NUMBER` is NUMBER(38,0); DataFusion's default would be (38,10).
        assert_eq!(
            projection_data_type("SELECT 1::NUMBER"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(38, 0))
        );
        // `DECIMAL` bypasses the `Custom` path but must still get Snowflake's
        // scale-0 default rather than DataFusion's `(38, 10)`.
        assert_eq!(
            projection_data_type("SELECT 1::DECIMAL"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(38, 0))
        );
        assert_eq!(
            projection_data_type("SELECT 1::DECIMAL(10)"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(10, 0))
        );
        assert_eq!(
            projection_data_type("SELECT 1::NUMERIC(5,2)"),
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(5, 2))
        );
    }

    #[test]
    fn non_numeric_custom_types_are_left_alone() {
        assert_eq!(rewrite("SELECT 1::GEOGRAPHY"), "SELECT 1::GEOGRAPHY");
    }

    #[test]
    fn exponent_literals_are_written_positionally() {
        assert_eq!(rewrite("SELECT 1e3"), "SELECT 1000");
        assert_eq!(rewrite("SELECT 1E2"), "SELECT 100");
        assert_eq!(rewrite("SELECT 1.5e3"), "SELECT 1500");
        assert_eq!(rewrite("SELECT 1.35e-10"), "SELECT 0.000000000135");
        assert_eq!(rewrite("SELECT -1.5e0"), "SELECT -1.5");
    }

    #[test]
    fn literals_beyond_number_38_become_floats_and_integers_are_rejected() {
        // An exponent value no NUMBER can hold is a FLOAT, as live Snowflake
        // reports for `1e40`, `1e308` and `1.2e-39`.
        for sql in ["SELECT 1e40", "SELECT 1e308", "SELECT 1e-39"] {
            assert!(
                rewrite(sql).contains("AS DOUBLE"),
                "{sql} should have become a FLOAT"
            );
        }
        // A *decimal* that no NUMBER can hold is a FLOAT too: live answers
        // `0.000…1` (38 fractional digits) with 1e-38 and a 41-digit decimal
        // with a FLOAT, not an error.
        for sql in [
            format!("SELECT 0.{}1", "0".repeat(37)),
            "SELECT 1234567890123456789012345678901234567890.5".to_string(),
        ] {
            assert!(
                rewrite(&sql).contains("AS DOUBLE"),
                "{sql} should have become a FLOAT"
            );
        }
        // A plain 39-digit *integer* literal is out of range (001067/42601).
        let error = try_rewrite("SELECT 1234567890123456789012345678901234567890")
            .expect_err("out of range");
        assert_eq!(error.code(), "001067");
        assert_eq!(error.sql_state(), "42601");
        // The message must not echo an arbitrarily long literal back.
        let huge = "1".repeat(50_000);
        let error = try_rewrite(&format!("SELECT {huge}")).expect_err("out of range");
        assert!(
            error.to_string().len() < 200,
            "error message is {} bytes",
            error.to_string().len()
        );
        assert!(error.to_string().contains('…'), "{}", error);
    }

    #[test]
    fn ordinary_literals_are_untouched() {
        assert_eq!(rewrite("SELECT 1, 1.5, 0.001"), "SELECT 1, 1.5, 0.001");
    }

    #[test]
    fn invalid_number_specs_are_rejected_like_ddl() {
        // Snowflake's NUMBER caps: 1 <= precision <= 38, 0 <= scale <= 37,
        // scale <= precision. The DDL path already enforces them; a cast must
        // too, because DataFusion silently promotes 39..76 to Decimal256, which
        // this emulator renders as a text column.
        for sql in [
            "SELECT 1::NUMBER(39,0)",
            "SELECT 1::NUMBER(0,0)",
            "SELECT 1::NUMBER(3,5)",
            "SELECT 1::NUMBER(10,38)",
            "SELECT 1::DECIMAL(39,0)",
        ] {
            let error = try_rewrite(sql).expect_err("invalid spec");
            assert_eq!(error.code(), "001001", "{sql}");
            assert!(error.to_string().contains("NUMBER"), "{sql} -> {error}");
        }
        // A scale argument that does not even fit `i64` is left to the planner,
        // which rejects the custom type instead of wrapping the value.
        assert!(try_rewrite("SELECT 1::NUMBER(10,18446744073709551615)").is_err());
    }

    #[test]
    fn string_literals_in_numeric_casts_become_to_number_calls() {
        // Arrow's string-to-decimal cast has neither Snowflake's grammar (a
        // trimmed, exponent-reading one) nor its rounding, so a string literal
        // cast to a fixed-point type goes through `TO_NUMBER`, whose UDF is that
        // grammar and the `100038`/`100039` split.
        assert_eq!(
            rewrite("SELECT '1e3'::NUMBER(10,2)"),
            "SELECT sf_num_to_number('1e3', 10, 2)"
        );
        assert_eq!(
            rewrite("SELECT '1.5e3'::DECIMAL(10,2)"),
            "SELECT sf_num_to_number('1.5e3', 10, 2)"
        );
        assert_eq!(
            rewrite("SELECT 'abc'::NUMBER(3,2)"),
            "SELECT sf_num_to_number('abc', 3, 2)"
        );
        // Snowflake's integer family is `NUMBER(38,0)`, so a string cast to INT
        // rounds and range-checks the same way (`'1.6'::INT` is 2).
        assert_eq!(
            rewrite("SELECT '1e10'::INT"),
            "SELECT sf_num_to_number('1e10', 38, 0)"
        );
        // A non-numeric cast target keeps its literal.
        assert_eq!(rewrite("SELECT '1e3'::VARCHAR"), "SELECT '1e3'::VARCHAR");
        // A column is not a literal: its text reaches Arrow's cast, which
        // reports the same code through the error mapping.
        assert_eq!(
            rewrite("SELECT c::NUMBER(10,2) FROM t"),
            "SELECT c::NUMERIC(10,2) FROM t"
        );
    }

    #[test]
    fn casts_inside_expressions_and_predicates_are_rewritten() {
        assert_eq!(
            rewrite("SELECT 1 + 2::NUMBER(5,2) FROM t WHERE t.a > 0::NUMBER(38,0)"),
            "SELECT sf_num_add(CAST(1 AS NUMERIC(1,0)), 2::NUMERIC(5,2)) FROM t WHERE t.a > 0::NUMERIC(38,0)"
        );
    }

    #[test]
    fn arithmetic_operators_become_numeric_udfs() {
        assert_eq!(
            rewrite("SELECT 1/2"),
            "SELECT sf_num_div(CAST(1 AS NUMERIC(1,0)), CAST(2 AS NUMERIC(1,0)))"
        );
        assert_eq!(
            rewrite("SELECT a * 2 FROM t"),
            "SELECT sf_num_mul(a, CAST(2 AS NUMERIC(1,0))) FROM t"
        );
        assert_eq!(
            rewrite("SELECT a % 2 FROM t"),
            "SELECT sf_num_mod(a, CAST(2 AS NUMERIC(1,0))) FROM t"
        );
        assert_eq!(
            rewrite("SELECT 1 + 2"),
            "SELECT sf_num_add(CAST(1 AS NUMERIC(1,0)), CAST(2 AS NUMERIC(1,0)))"
        );
        // A negation keeps its sign and still types the literal by its digits.
        assert_eq!(
            rewrite("SELECT -1 / 2"),
            "SELECT sf_num_div(-CAST(1 AS NUMERIC(1,0)), CAST(2 AS NUMERIC(1,0)))"
        );
        // Nested arithmetic: the inner call is numeric, so the outer one is too.
        assert_eq!(
            rewrite("SELECT 1 + 2 * 3"),
            "SELECT sf_num_add(CAST(1 AS NUMERIC(1,0)), sf_num_mul(CAST(2 AS NUMERIC(1,0)), CAST(3 AS NUMERIC(1,0))))"
        );
    }

    #[test]
    fn numeric_function_names_become_udfs() {
        assert_eq!(
            rewrite("SELECT MOD(3, 2)"),
            "SELECT sf_num_mod(CAST(3 AS NUMERIC(1,0)), CAST(2 AS NUMERIC(1,0)))"
        );
        assert_eq!(
            rewrite("SELECT SIGN(-2.5)"),
            "SELECT sf_num_sign(-CAST(2.5 AS NUMERIC(2,1)))"
        );
        assert_eq!(
            rewrite("SELECT SQUARE(3.15)"),
            "SELECT sf_num_square(CAST(3.15 AS NUMERIC(3,2)))"
        );
        assert_eq!(
            rewrite("SELECT FACTORIAL(5)"),
            "SELECT sf_num_factorial(CAST(5 AS NUMERIC(1,0)))"
        );
        assert_eq!(
            rewrite("SELECT DIV0(1, 0), DIV0NULL(1, NULL)"),
            "SELECT sf_num_div0(CAST(1 AS NUMERIC(1,0)), CAST(0 AS NUMERIC(1,0))), \
             sf_num_div0null(CAST(1 AS NUMERIC(1,0)), NULL)"
        );
        assert_eq!(
            rewrite("SELECT WIDTH_BUCKET(290000, 200000, 600000, 4)"),
            "SELECT sf_num_width_bucket(CAST(290000 AS NUMERIC(6,0)), \
             CAST(200000 AS NUMERIC(6,0)), CAST(600000 AS NUMERIC(6,0)), \
             CAST(4 AS NUMERIC(1,0)))"
        );
        assert_eq!(
            rewrite("SELECT LN(10)"),
            "SELECT sf_num_ln(CAST(10 AS NUMERIC(2,0)))"
        );
        assert_eq!(
            rewrite("SELECT LOG(2, 8)"),
            "SELECT sf_num_log(CAST(2 AS NUMERIC(1,0)), CAST(8 AS NUMERIC(1,0)))"
        );
        // `TRUNCATE` is a synonym for `TRUNC`, and both are scale-aware.
        assert_eq!(
            rewrite("SELECT TRUNCATE(3.14, 1)"),
            "SELECT sf_num_trunc(CAST(3.14 AS NUMERIC(3,2)), 1)"
        );
    }

    #[test]
    fn rounding_functions_are_rewritten() {
        assert_eq!(
            rewrite("SELECT CEIL(135.135, 1)"),
            "SELECT sf_num_ceil(CAST(135.135 AS NUMERIC(6,3)), 1)"
        );
        assert_eq!(
            rewrite("SELECT FLOOR(135.135, -2)"),
            "SELECT sf_num_floor(CAST(135.135 AS NUMERIC(6,3)), -2)"
        );
        // The one-argument forms are `CEIL(x TO NoDateTime)` in the AST.
        assert_eq!(
            rewrite("SELECT CEIL(-1.9)"),
            "SELECT sf_num_ceil(-CAST(1.9 AS NUMERIC(2,1)), 0)"
        );
        assert_eq!(
            rewrite("SELECT FLOOR(-1.1)"),
            "SELECT sf_num_floor(-CAST(1.1 AS NUMERIC(2,1)), 0)"
        );
        assert_eq!(
            rewrite("SELECT ROUND(135.135)"),
            "SELECT sf_num_round(CAST(135.135 AS NUMERIC(6,3)), 0)"
        );
        assert_eq!(
            rewrite("SELECT ROUND(2.5, 0, 'HALF_TO_EVEN')"),
            "SELECT sf_num_round(CAST(2.5 AS NUMERIC(2,1)), 0, 'HALF_TO_EVEN')"
        );
        assert_eq!(
            rewrite("SELECT ROUND(EXPR => -2.5, SCALE => 0)"),
            "SELECT sf_num_round(-CAST(2.5 AS NUMERIC(2,1)), 0)"
        );
        assert_eq!(
            rewrite("SELECT TRUNC(-9.6)"),
            "SELECT sf_num_trunc(-CAST(9.6 AS NUMERIC(2,1)), 0)"
        );
        // The temporal overload is `DATE_TRUNC`.
        assert_eq!(
            rewrite("SELECT TRUNC(CAST('2024-01-15' AS DATE), 'MONTH')"),
            "SELECT DATE_TRUNC('MONTH', CAST('2024-01-15' AS DATE))"
        );
    }

    #[test]
    fn log_requires_two_arguments() {
        let error = try_rewrite("SELECT LOG(10)").expect_err("arity");
        assert!(
            error.to_string().contains("requires 2 arguments"),
            "{error}"
        );
    }

    #[test]
    fn conversion_names_become_udfs() {
        assert_eq!(
            rewrite("SELECT TO_NUMBER('12.3456')"),
            "SELECT sf_num_to_number('12.3456', 38, 0)"
        );
        assert_eq!(
            rewrite("SELECT TO_NUMBER(expr, 10, 1) FROM t"),
            "SELECT sf_num_to_number(expr, 10, 1) FROM t"
        );
        assert_eq!(
            rewrite("SELECT TRY_TO_DECIMAL('x', 9, 5)"),
            "SELECT sf_num_try_to_number('x', 9, 5)"
        );
        assert_eq!(
            rewrite("SELECT TO_NUMERIC('1', '')"),
            "SELECT sf_num_to_number('1', 38, 0)"
        );
        assert_eq!(
            rewrite("SELECT AS_NUMBER(1.5)"),
            "SELECT sf_num_to_number(1.5, 38, 0)"
        );
        // A supported mask is encoded and passed through; an unsupported
        // element is still rejected at rewrite time.
        assert_eq!(
            rewrite("SELECT TO_NUMBER('1', '99.9')"),
            "SELECT sf_num_to_number('1', 38, 0, '|0|0|')"
        );
        assert!(try_rewrite("SELECT TO_NUMBER('1', '0X')").is_err());
        assert!(try_rewrite("SELECT TO_NUMBER('1', 'EEEE')").is_err());
        // Out-of-range precision is the same error as a NUMBER declaration.
        assert!(try_rewrite("SELECT TO_NUMBER('1', 39, 0)").is_err());
        // A non-constant precision cannot decide the result type.
        assert_eq!(
            rewrite("SELECT TO_NUMBER(s, p) FROM t"),
            "SELECT TO_NUMBER(s, p) FROM t"
        );
    }

    #[test]
    fn decfloat_is_rejected_everywhere_it_is_offered() {
        // The `DECFLOAT '1e1000'` literal form cannot be intercepted: sqlparser
        // does not know the type keyword and parses it as an identifier aliased
        // to the string, which then fails as an unknown column.
        for sql in [
            "SELECT 1::DECFLOAT",
            "SELECT CAST(1 AS DECFLOAT(38))",
            "SELECT TO_DECFLOAT('1')",
            "SELECT TRY_TO_DECFLOAT('1')",
        ] {
            // `CREATE TABLE t (x DECFLOAT)` is rejected later, by
            // `SnowflakeType::from_sql`, with the same message.
            let error = try_rewrite(sql).expect_err("decfloat");
            assert!(
                error.to_string().contains("DECFLOAT is not supported"),
                "{sql} -> {error}"
            );
        }
    }

    #[test]
    fn rewritten_projections_keep_the_sql_text_as_their_name() {
        // Snowflake names an unaliased column after the expression text; the
        // internal `sf_num_*` call must not show up in `cursor.description`.
        assert_eq!(
            try_rewrite("SELECT TO_NUMBER('1', '99.9')").expect("rewrite"),
            "SELECT sf_num_to_number('1', 38, 0, '|0|0|') AS \"TO_NUMBER('1', '99.9')\""
        );
        assert_eq!(
            try_rewrite("SELECT 1e3").expect("rewrite"),
            "SELECT 1000 AS \"1e3\""
        );
        // The label is the parser's rendering of the expression (operators get
        // spaces), which is the closest stable text available at rewrite time.
        assert_eq!(
            try_rewrite("SELECT 1/2").expect("rewrite"),
            "SELECT sf_num_div(CAST(1 AS NUMERIC(1,0)), CAST(2 AS NUMERIC(1,0))) AS \"1 / 2\""
        );
        // A user alias is preserved untouched.
        assert_eq!(
            try_rewrite("SELECT 1e3 AS x").expect("rewrite"),
            "SELECT 1000 AS x"
        );
        // Expressions this pass does not touch keep their name.
        assert_eq!(try_rewrite("SELECT 1").expect("rewrite"), "SELECT 1");
        // Nested selects are labelled as well.
        assert_eq!(
            try_rewrite("SELECT * FROM (SELECT 1/2) t").expect("rewrite"),
            "SELECT * FROM (SELECT sf_num_div(CAST(1 AS NUMERIC(1,0)), \
             CAST(2 AS NUMERIC(1,0))) AS \"1 / 2\") t"
        );
    }

    #[test]
    fn temporal_casts_are_left_to_the_date_time_layer() {
        // `dt_rewrite` owns temporal conversions (and the display semantics of a
        // `TIMESTAMP_LTZ` cast); this rewriter must not touch them.
        for sql in [
            "SELECT CAST('2024-01-15' AS TIMESTAMP_NTZ)",
            "SELECT CAST('2024-01-15' AS TIMESTAMP_NTZ(3))",
            "SELECT CAST('2024-01-15' AS TIMESTAMP_LTZ)",
            "SELECT CAST('2024-01-15' AS TIMESTAMP_TZ)",
        ] {
            assert_eq!(rewrite(sql), sql);
        }
        // Numeric casts keep being normalised here.
        assert_eq!(
            rewrite("SELECT CAST(c AS NUMBER(10,2)) FROM t"),
            "SELECT CAST(c AS NUMERIC(10,2)) FROM t"
        );
    }

    #[test]
    fn temporal_arithmetic_is_left_alone() {
        // `DATE + INTEGER` and `DATE - INTERVAL` work today; a context-free
        // rewrite cannot see the column types, so `+`/`-` are only rewritten
        // when both operands are statically numeric.
        for sql in [
            "SELECT CAST('2024-01-15' AS DATE) + 1",
            "SELECT d + 1 FROM t",
            "SELECT d - INTERVAL '1 day' FROM t",
            "SELECT INTERVAL '1 day' * 2",
            "SELECT 'a' + 'b'",
        ] {
            let rewritten = rewrite(sql);
            assert!(!rewritten.contains("sf_num_"), "{sql} -> {rewritten}");
        }
    }
}
