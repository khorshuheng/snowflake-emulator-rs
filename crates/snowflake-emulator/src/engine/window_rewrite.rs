//! Snowflake window-function normalisation.
//!
//! Two shapes DataFusion would otherwise plan differently from Snowflake:
//!
//! * **The default frame of the ranking functions.** When no frame is written,
//!   `FIRST_VALUE`, `LAST_VALUE` and `NTH_VALUE` default to *the entire window*
//!   — "the default is the entire window … note that this behavior does not
//!   comply with the ANSI standard"
//!   (<https://docs.snowflake.com/en/sql-reference/functions-window-syntax>).
//!   DataFusion applies the ANSI `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT
//!   ROW`, which silently turns `LAST_VALUE` into "the current row's value" and
//!   makes `NTH_VALUE` return NULL until the frame has grown to `n` rows. The
//!   frame is written out explicitly here.
//! * **`WITHIN GROUP (…) OVER (…)`.** `LISTAGG`, `PERCENTILE_CONT` and
//!   `PERCENTILE_DISC` all document an ordered-set *window* form whose ordering
//!   lives in `WITHIN GROUP` and whose `OVER` takes only `PARTITION BY`
//!   (`functions/listagg`, `functions/percentile_cont`,
//!   `functions/percentile_disc`). DataFusion rejects the combination outright
//!   ("OVER and WITHIN GROUP clause cannot be used together"), so the ordering
//!   is moved into the `OVER` clause and the frame is pinned to the whole
//!   partition, which is what the pages describe.
//!
//! This pass runs *after* [`super::agg_rewrite`], so it also sees the internal
//! spellings those passes install (`LISTAGG` becomes `sf_agg_listagg` in
//! [`super::str_rewrite`], `PERCENTILE_DISC` becomes `sf_agg_percentile_disc`),
//! and so the `OVER` clause it synthesises is not re-checked against the
//! user-facing frame rules in [`super::agg_rewrite`].
//!
//! The `WITHIN GROUP` ordering is copied into the window's `ORDER BY`, so the
//! rows reach the accumulator in Snowflake's order. That is what `LISTAGG` needs
//! (its accumulator appends in frame order) and it is harmless for the
//! percentiles, whose accumulators sort their own values.
//!
//! A projection that involves a window function — rewritten by this pass or left
//! alone by every pass — keeps the text the user wrote, so `cursor.description`
//! reports `PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY v) OVER (PARTITION BY g)`
//! and `MIN(v) OVER (PARTITION BY g)` rather than the plan expressions they
//! become. Only a projection with no window function in it is left to the earlier
//! passes (and to DataFusion's own naming when none of them touched it).
//!
//! Two `QUALIFY` points are settled here as well, because the clause is defined
//! as the window-function counterpart of `HAVING`
//! (<https://docs.snowflake.com/en/sql-reference/constructs/qualify>):
//!
//! * A window function in the **select list** is enough to make `QUALIFY` legal,
//!   even when the predicate does not repeat it. DataFusion states the same rule
//!   but checks it against the projection *after* the window expressions have
//!   been replaced by column references, so that case is rejected. A tautological
//!   window predicate is added to satisfy the check.
//!
//! The reserved-word half of `QUALIFY` lives in [`super::select_rewrite`]: it has
//! to run before `flatten_rewrite` consumes a row source's alias, which happens
//! between the two passes.

use super::ast_helpers::function_name_last;
use super::query_names::ProjectionNamer;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Query, Select,
    SelectItem, SetExpr, Statement, Value, VisitMut, VisitorMut, WindowFrame, WindowFrameBound,
    WindowFrameUnits, WindowSpec, WindowType, visit_expressions,
};

use crate::error::EmulatorError;

/// Window functions whose default frame is the entire window, not the ANSI
/// `UNBOUNDED PRECEDING … CURRENT ROW`
/// (<https://docs.snowflake.com/en/sql-reference/functions-window-syntax>).
const WHOLE_WINDOW_BY_DEFAULT: &[&str] = &["FIRST_VALUE", "LAST_VALUE", "NTH_VALUE"];

pub fn rewrite_statement(statement: &mut Statement) -> Result<(), EmulatorError> {
    let mut visitor = WindowVisitor::default();
    let _ = statement.visit(&mut visitor);
    match visitor.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[derive(Default)]
struct WindowVisitor {
    names: ProjectionNamer,
    error: Option<EmulatorError>,
}

impl VisitorMut for WindowVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        if self.error.is_some() {
            return ControlFlow::Break(());
        }
        self.names.enter(&query.body);
        if let Err(error) = rewrite_body(&mut query.body) {
            self.error = Some(error);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names
            .leave_with(query.body.as_mut(), |expr, original| {
                // A projection the pass left alone still needs the user's name when
                // it contains a window function: `MIN(v) OVER (…)` would otherwise be
                // reported as the plan renders it.
                expr.to_string() != *original || contains_window_function(expr)
            });
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.error.is_some() {
            return ControlFlow::Break(());
        }
        match rewrite_expr(expr) {
            Ok(Some(rewritten)) => *expr = rewritten,
            Ok(None) => {}
            Err(error) => {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }
}

/// The `QUALIFY` rules that apply to one `SELECT` body.
///
/// Set-operation arms are `SetExpr` nodes rather than `Query` nodes, so they are
/// walked here; a parenthesised arm is its own `Query` and is reached by the
/// visitor instead.
fn rewrite_body(body: &mut SetExpr) -> Result<(), EmulatorError> {
    match body {
        SetExpr::Select(select) => {
            qualify_needs_a_window(select);
            Ok(())
        }
        SetExpr::SetOperation { left, right, .. } => {
            rewrite_body(left)?;
            rewrite_body(right)
        }
        _ => Ok(()),
    }
}

/// `QUALIFY` requires a window function in the select list **or** in the
/// predicate (`constructs/qualify`).
///
/// DataFusion enforces the same rule, but against the projection it has already
/// stripped the window expressions out of, so a select-list-only window function
/// fails with "QUALIFY clause requires window functions in the SELECT list or
/// QUALIFY clause". `ROW_NUMBER() OVER () > 0` is always true and satisfies the
/// check without changing which rows qualify. A query with no window function at
/// all is left alone: Snowflake rejects it, and so does DataFusion.
fn qualify_needs_a_window(select: &mut Select) {
    let Some(qualify) = select.qualify.as_ref() else {
        return;
    };
    if contains_window_function(qualify) {
        return;
    }
    if !select
        .projection
        .iter()
        .any(projection_item_has_window_function)
    {
        return;
    }
    let always = Expr::BinaryOp {
        left: Box::new(row_number_over_nothing()),
        op: BinaryOperator::Gt,
        right: Box::new(Expr::Value(Value::Number("0".to_string(), false).into())),
    };
    let existing = select.qualify.take().expect("checked above");
    select.qualify = Some(Expr::BinaryOp {
        left: Box::new(Expr::Nested(Box::new(existing))),
        op: BinaryOperator::And,
        right: Box::new(Expr::Nested(Box::new(always))),
    });
}

/// Name each projection after the SQL the user wrote.
///
/// Two cases get an alias:
///
/// * the expression was changed by this pass — the shared behaviour of every
///   rewrite pass, whose walk this mirrors
///   (`super::str_rewrite::apply_projection_names`);
/// * the expression was left alone but *contains a window function*. No pass
///   touches `MIN(v) OVER (…)`, `ROW_NUMBER() OVER ()` or `LAG(v) OVER (…)`, so
///   without this the column is named after the plan expression —
///   `min(t.v) PARTITION BY [t.g] ROWS BETWEEN UNBOUNDED PRECEDING AND …` — which
///   is neither the text the user wrote nor anything Snowflake reports.
fn projection_item_has_window_function(item: &SelectItem) -> bool {
    match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
            contains_window_function(expr)
        }
        _ => false,
    }
}

fn contains_window_function(expr: &Expr) -> bool {
    let mut found = false;
    let _ = visit_expressions(expr, |expr| {
        if let Expr::Function(function) = expr
            && function.over.is_some()
        {
            found = true;
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    });
    found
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

fn rewrite_expr(expr: &Expr) -> Result<Option<Expr>, EmulatorError> {
    let Expr::Function(function) = expr else {
        return Ok(None);
    };
    let upper = function_name_last(function).to_ascii_uppercase();
    if WHOLE_WINDOW_BY_DEFAULT.contains(&upper.as_str()) {
        return Ok(whole_window_default(function));
    }
    if upper == "RATIO_TO_REPORT" {
        return ratio_to_report(function).map(Some);
    }
    let Some(name) = ordered_set_name(&upper) else {
        return Ok(None);
    };
    ordered_set_window(function, name)
}

/// `RATIO_TO_REPORT(x) OVER (...)` is the row's value over its partition's
/// sum ([docs: `functions/ratio_to_report`]).
///
/// The arithmetic is [`super::num_udf::RatioToReport`], a window UDF that sees
/// each row's argument once, so a volatile expression is not evaluated twice.
/// This pass owns the syntax: the page allows `ORDER BY` inside `OVER` only
/// "for syntactic consistency" and says it "does not affect the calculation",
/// so the ordering is dropped. Live keeps the whole-partition frame (and the
/// explicit `RANGE` form of that default frame) and refuses other frames after
/// this pass has already run; `agg_rewrite` answers them with `002303`.
fn ratio_to_report(function: &Function) -> Result<Expr, EmulatorError> {
    let Some(window) = function.over.as_ref() else {
        return Err(EmulatorError::Sql(
            "SQL compilation error: RATIO_TO_REPORT requires an OVER clause".to_string(),
        ));
    };
    let WindowType::WindowSpec(spec) = window else {
        return Err(EmulatorError::Sql(
            "SQL compilation error: RATIO_TO_REPORT requires a window specification".to_string(),
        ));
    };
    let acceptable_frame = spec.window_frame.as_ref().is_none_or(|frame| {
        is_whole_frame(frame)
            || (frame.units == WindowFrameUnits::Range
                && matches!(frame.start_bound, WindowFrameBound::Preceding(None))
                && matches!(
                    frame.end_bound.as_ref(),
                    None | Some(WindowFrameBound::CurrentRow)
                ))
    });
    if !acceptable_frame {
        return Err(EmulatorError::Sql(
            "SQL compilation error: RATIO_TO_REPORT does not support explicit window frames"
                .to_string(),
        ));
    }
    if !function.within_group.is_empty() {
        return Err(EmulatorError::Sql(
            "SQL compilation error: RATIO_TO_REPORT does not support WITHIN GROUP".to_string(),
        ));
    }
    let FunctionArguments::List(list) = &function.args else {
        return Err(ratio_argument_error());
    };
    if list.duplicate_treatment.is_some() {
        return Err(EmulatorError::Sql(
            "SQL compilation error: RATIO_TO_REPORT does not support DISTINCT".to_string(),
        ));
    }
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(value))] = list.args.as_slice() else {
        return Err(ratio_argument_error());
    };
    let value = super::num_rewrite::arithmetic_operand(value.clone());
    let mut window = spec.clone();
    window.order_by.clear();
    // The whole-partition frame and no frame are the same window for this
    // evaluator; dropping it keeps the default no-ORDER-BY frame.
    window.window_frame = None;
    let mut call = match super::ast_helpers::function_expr("sf_ratio_to_report", vec![value]) {
        Expr::Function(call) => call,
        other => return Ok(other),
    };
    call.over = Some(WindowType::WindowSpec(window));
    Ok(Expr::Function(call))
}

fn ratio_argument_error() -> EmulatorError {
    EmulatorError::Sql(
        "SQL compilation error: RATIO_TO_REPORT takes a single expression".to_string(),
    )
}

/// `FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE` with no explicit frame get the whole
/// window as their frame.
fn whole_window_default(function: &Function) -> Option<Expr> {
    let WindowType::WindowSpec(spec) = function.over.as_ref()? else {
        return None;
    };
    if spec.window_frame.is_some() {
        return None;
    }
    let mut rewritten = function.clone();
    rewritten.over = Some(WindowType::WindowSpec(WindowSpec {
        window_frame: Some(whole_window_frame()),
        ..spec.clone()
    }));
    Some(Expr::Function(rewritten))
}

/// The ordered-set aggregates with a documented window form, named the way
/// Snowflake spells them.
///
/// The internal names are the ones [`super::str_rewrite`] and
/// [`super::agg_rewrite`] install before this pass runs.
fn ordered_set_name(upper: &str) -> Option<&'static str> {
    Some(match upper {
        "ARRAY_AGG" => "ARRAY_AGG",
        "LISTAGG" | "SF_AGG_LISTAGG" => "LISTAGG",
        "PERCENTILE_CONT" => "PERCENTILE_CONT",
        "PERCENTILE_DISC" | "SF_AGG_PERCENTILE_DISC" => "PERCENTILE_DISC",
        _ => return None,
    })
}

/// Lower `WITHIN GROUP (ORDER BY …) OVER ( [PARTITION BY …] )` into the window
/// call DataFusion can plan.
fn ordered_set_window(
    function: &Function,
    name: &'static str,
) -> Result<Option<Expr>, EmulatorError> {
    let Some(window) = function.over.as_ref() else {
        // The plain aggregate form: DataFusion's own `WITHIN GROUP` handling
        // already covers it.
        return Ok(None);
    };
    if function.within_group.is_empty() {
        return Ok(None);
    }
    let WindowType::WindowSpec(spec) = window else {
        return Ok(None);
    };
    // `agg_rewrite` already rejected a cumulative or sliding frame with live's
    // `002303`; what reaches here is the whole-partition frame (with the
    // `ORDER BY` live requires for an explicit frame).
    let whole_frame = spec.window_frame.as_ref().is_some_and(is_whole_frame);
    if !spec.order_by.is_empty() && !whole_frame {
        return Err(EmulatorError::Sql(format!(
            "SQL compilation error: {name} does not support an ORDER BY clause within the OVER clause"
        )));
    }
    if spec
        .window_frame
        .as_ref()
        .is_some_and(|frame| !is_whole_frame(frame))
    {
        return Err(EmulatorError::Sql(format!(
            "SQL compilation error: {name} does not support explicit window frames"
        )));
    }
    let mut rewritten = function.clone();
    let mut spec = spec.clone();
    spec.window_frame = Some(whole_window_frame());
    if name == "LISTAGG" || name == "ARRAY_AGG" {
        // `LISTAGG` concatenates and `ARRAY_AGG` collects in the frame's order,
        // so the `WITHIN GROUP` ordering has to become the window's ordering.
        spec.order_by = function.within_group.clone();
    } else {
        // The percentiles read one ordering expression as their *value*
        // argument, which is exactly how DataFusion lowers the aggregate form.
        let ordering = match function.within_group.as_slice() {
            [ordering] => ordering,
            _ => {
                return Err(EmulatorError::Sql(format!(
                    "SQL compilation error: {name} takes a single ORDER BY expression"
                )));
            }
        };
        let percentile = percentile_argument(function)?;
        let percentile = if ordering.options.asc == Some(false) {
            // A descending `WITHIN GROUP` asks for the percentile counted from
            // the other end. Both accumulators express that as `1 - p` (the
            // aggregate form does the same), which keeps the two forms equal.
            reverse_percentile(&percentile)
        } else {
            percentile
        };
        let value = ordering.expr.clone();
        let FunctionArguments::List(mut args) = function.args.clone() else {
            return Ok(None);
        };
        args.args[0] = percentile;
        args.args
            .insert(0, FunctionArg::Unnamed(FunctionArgExpr::Expr(value)));
        rewritten.args = FunctionArguments::List(args);
    }
    rewritten.within_group = Vec::new();
    rewritten.over = Some(WindowType::WindowSpec(spec));
    Ok(Some(Expr::Function(rewritten)))
}

/// The percentile argument of a `PERCENTILE_*` call, validated against the
/// documented `[0, 1]` range.
///
/// Validating here rather than in the accumulator matters for a descending
/// `WITHIN GROUP`: the reversal below turns `1.5` into `-0.5`, and the
/// accumulator's message would then name a value the user never wrote.
fn percentile_argument(function: &Function) -> Result<FunctionArg, EmulatorError> {
    let FunctionArguments::List(list) = &function.args else {
        return Err(unsupported_percentile());
    };
    let [argument @ FunctionArg::Unnamed(FunctionArgExpr::Expr(_))] = list.args.as_slice() else {
        return Err(unsupported_percentile());
    };
    // A non-literal is left to the accumulator, whose message is about a
    // constant; a literal is checked here so the error names the written value.
    if let Some(percentile) = literal_percentile(argument)
        && !(0.0..=1.0).contains(&percentile)
    {
        return Err(EmulatorError::Sql(format!(
            "SQL compilation error: Invalid percentile value {percentile}: the percentile must be between 0.0 and 1.0"
        )));
    }
    Ok(argument.clone())
}

fn literal_percentile(argument: &FunctionArg) -> Option<f64> {
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) = argument else {
        return None;
    };
    let Value::Number(text, _) = &value.value else {
        return None;
    };
    text.parse().ok()
}

fn unsupported_percentile() -> EmulatorError {
    EmulatorError::Sql(
        "SQL compilation error: the percentile must be a numeric constant".to_string(),
    )
}

/// `1 - p` as a numeric literal, for a descending `WITHIN GROUP`.
fn reverse_percentile(argument: &FunctionArg) -> FunctionArg {
    let Some(percentile) = literal_percentile(argument) else {
        return argument.clone();
    };
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) = argument else {
        return argument.clone();
    };
    let mut reversed = value.clone();
    reversed.value = Value::Number((1.0 - percentile).to_string(), false);
    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(reversed)))
}

fn whole_window_frame() -> WindowFrame {
    WindowFrame {
        units: WindowFrameUnits::Rows,
        start_bound: WindowFrameBound::Preceding(None),
        end_bound: Some(WindowFrameBound::Following(None)),
    }
}

fn is_whole_frame(frame: &WindowFrame) -> bool {
    matches!(frame.start_bound, WindowFrameBound::Preceding(None))
        && matches!(frame.end_bound, Some(WindowFrameBound::Following(None)))
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    use super::*;

    fn rewrite(sql: &str) -> String {
        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql).expect("parses");
        for statement in &mut statements {
            rewrite_statement(statement).expect("rewrites");
        }
        statements
            .iter()
            .map(|statement| statement.to_string())
            .collect::<Vec<_>>()
            .join("; ")
    }

    fn error(sql: &str) -> String {
        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql).expect("parses");
        rewrite_statement(&mut statements[0])
            .expect_err("rejected")
            .to_string()
    }

    #[test]
    fn the_ranking_functions_get_the_whole_window_as_their_frame() {
        // `ROWS`, not `RANGE`: with peers in the ORDER BY key the two frames
        // differ, and this is the one the page calls out as non-ANSI. The alias
        // is how a project the rewrite changed keeps the text the user wrote, in
        // `cursor.description` as on the wire.
        assert_eq!(
            rewrite("SELECT LAST_VALUE(v) OVER (PARTITION BY g ORDER BY o) FROM t"),
            "SELECT LAST_VALUE(v) OVER (PARTITION BY g ORDER BY o ROWS BETWEEN \
             UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS \
             \"LAST_VALUE(v) OVER (PARTITION BY g ORDER BY o)\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT NTH_VALUE(v, 2) OVER () FROM t"),
            "SELECT NTH_VALUE(v, 2) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND \
             UNBOUNDED FOLLOWING) AS \"NTH_VALUE(v, 2) OVER ()\" FROM t"
        );
        assert_eq!(
            rewrite("SELECT FIRST_VALUE(v) OVER (ORDER BY o) FROM t"),
            "SELECT FIRST_VALUE(v) OVER (ORDER BY o ROWS BETWEEN UNBOUNDED \
             PRECEDING AND UNBOUNDED FOLLOWING) AS \"FIRST_VALUE(v) OVER (ORDER BY o)\" FROM t"
        );
    }

    #[test]
    fn an_explicit_frame_and_other_window_functions_are_left_alone() {
        // The frame is untouched; the projection still gets the user's text as
        // its name, as every window projection does.
        assert_eq!(
            rewrite(
                "SELECT LAST_VALUE(v) OVER (ORDER BY o ROWS BETWEEN UNBOUNDED \
                 PRECEDING AND CURRENT ROW) FROM t"
            ),
            "SELECT LAST_VALUE(v) OVER (ORDER BY o ROWS BETWEEN UNBOUNDED \
             PRECEDING AND CURRENT ROW) AS \"LAST_VALUE(v) OVER (ORDER BY o ROWS \
             BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)\" FROM t"
        );
        // `SUM` is named by the same rule even though `agg_rewrite` has already
        // aliased it by the time this pass runs in the engine.
        assert_eq!(
            rewrite("SELECT SUM(v) OVER (ORDER BY o) FROM t"),
            "SELECT SUM(v) OVER (ORDER BY o) AS \"SUM(v) OVER (ORDER BY o)\" FROM t"
        );
        // No OVER clause at all: nothing to add a frame to.
        let aggregate = "SELECT FIRST_VALUE(v) FROM t GROUP BY v";
        assert_eq!(rewrite(aggregate), aggregate);
    }

    #[test]
    fn listagg_moves_its_within_group_ordering_into_the_window() {
        assert_eq!(
            rewrite(
                "SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY o DESC) OVER (PARTITION BY g) FROM t"
            ),
            "SELECT LISTAGG(v, ',') OVER (PARTITION BY g ORDER BY o DESC ROWS \
             BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS \
             \"LISTAGG(v, ',') WITHIN GROUP (ORDER BY o DESC) OVER (PARTITION BY g)\" FROM t"
        );
        // Several ordering keys are allowed here, and only here: DataFusion's
        // aggregate form takes a single `WITHIN GROUP` expression.
        assert_eq!(
            rewrite("SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY g, o) OVER () FROM t"),
            "SELECT LISTAGG(v, ',') OVER (ORDER BY g, o ROWS BETWEEN UNBOUNDED \
             PRECEDING AND UNBOUNDED FOLLOWING) AS \
             \"LISTAGG(v, ',') WITHIN GROUP (ORDER BY g, o) OVER ()\" FROM t"
        );
        // The plain aggregate form is untouched.
        let aggregate = "SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY o) FROM t";
        assert_eq!(rewrite(aggregate), aggregate);
    }

    #[test]
    fn percentiles_take_their_ordering_expression_as_the_value_argument() {
        // DataFusion lowers the aggregate form to `PERCENTILE_CONT(value, p)`.
        assert_eq!(
            rewrite(
                "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY v) OVER (PARTITION BY g) FROM t"
            ),
            "SELECT PERCENTILE_CONT(v, 0.5) OVER (PARTITION BY g ROWS BETWEEN \
             UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS \
             \"PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY v) OVER (PARTITION BY g)\" FROM t"
        );
        // A descending ordering is the percentile counted from the other end,
        // which is how both accumulators implement it.
        assert_eq!(
            rewrite("SELECT PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY v DESC) OVER () FROM t"),
            "SELECT PERCENTILE_DISC(v, 0.75) OVER (ROWS BETWEEN UNBOUNDED \
             PRECEDING AND UNBOUNDED FOLLOWING) AS \
             \"PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY v DESC) OVER ()\" FROM t"
        );
    }

    #[test]
    fn a_select_list_window_function_makes_qualify_legal() {
        // The predicate has no window function of its own, so DataFusion's check
        // needs the tautology to see one; `ROW_NUMBER() OVER () > 0` never
        // filters a row out.
        assert_eq!(
            rewrite("SELECT i, ROW_NUMBER() OVER (PARTITION BY g) rn FROM t QUALIFY i > 1"),
            "SELECT i, ROW_NUMBER() OVER (PARTITION BY g) AS rn FROM t QUALIFY \
             (i > 1) AND (ROW_NUMBER() OVER () > 0)"
        );
    }

    #[test]
    fn qualify_is_left_alone_when_it_already_has_a_window_function() {
        for sql in [
            "SELECT i FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY g) = 1",
            // No window function anywhere: the documented requirement is
            // enforced, and the error comes from the planner.
            "SELECT i FROM t QUALIFY i > 1",
        ] {
            assert_eq!(rewrite(sql), sql);
        }
        // A window function in the predicate may sit in a subquery; that
        // subquery's own projection is named by the same rule, and no tautology
        // is added.
        assert_eq!(
            rewrite("SELECT i FROM t QUALIFY i IN (SELECT ROW_NUMBER() OVER (ORDER BY i) FROM u)"),
            "SELECT i FROM t QUALIFY i IN (SELECT ROW_NUMBER() OVER (ORDER BY i) AS \
             \"ROW_NUMBER() OVER (ORDER BY i)\" FROM u)"
        );
    }

    #[test]
    fn the_window_form_takes_partition_by_only() {
        assert_eq!(
            error(
                "SELECT LISTAGG(v) WITHIN GROUP (ORDER BY o) OVER (PARTITION BY g ORDER BY o) FROM t"
            ),
            "SQL compilation error: LISTAGG does not support an ORDER BY clause within the OVER clause"
        );
        assert_eq!(
            error(
                "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY v) OVER \
                 (PARTITION BY g ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t"
            ),
            "SQL compilation error: PERCENTILE_CONT does not support explicit window frames"
        );
    }
}
