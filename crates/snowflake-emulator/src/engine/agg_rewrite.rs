//! AST rewrite for the aggregate functions.
//!
//! Three jobs, all of them shape changes the planner cannot make on its own:
//!
//! - **Snowflake spelling → implementation.** `COUNT_IF`, `MODE`, `MAX_BY`, the
//!   boolean and bitwise aggregates and (in the later phases) the sketch
//!   families are registered under internal `sf_agg_*` names; the alias pages
//!   (`VARIANCE`, `VARIANCE_POP`, `VARIANCE_SAMP`, `GROUPING_ID`) map onto the
//!   function they alias.
//! - **The documented implicit cast.** `AVG`, `SUM`, `STDDEV`, `MEDIAN`, `CORR`,
//!   `COVAR_*` and the `REGR_*` family state that a VARCHAR expression "implicitly
//!   casts the input to floating point values"; DataFusion rejects text, so each
//!   argument is wrapped in `sf_agg_numeric`, which is a no-op for every other
//!   type.
//! - **Syntax the doc pages forbid.** `DISTINCT` on `MEDIAN`, `MODE`, `CORR`,
//!   `COVAR_*`, `PERCENTILE_*` and `REGR_*`; `OVER` itself on the aggregates
//!   whose pages document no window form; and the window-frame forms live
//!   rejects: a frame with no `ORDER BY` (`002305`), a `DISTINCT` aggregate
//!   window with an order or a non-whole `ROWS` frame (`002336`), and a
//!   cumulative or sliding frame over the whole-frame-only functions in
//!   [`WHOLE_FRAME_ONLY`] (`002303`). A whole-partition frame still reaches the
//!   planner and keeps DataFusion's single-pass accumulator.
//!
//! Like [`super::str_rewrite`], a projection this pass rewrites keeps the text the
//! user wrote, so `cursor.description` reports `COUNT_IF(X > 1)` rather than the
//! internal name.

use super::ast_helpers::function_name_last;
use super::query_names::ProjectionNamer;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName, Query,
    Select, Statement, VisitMut, VisitorMut, WindowFrame, WindowFrameBound, WindowFrameUnits,
    WindowType,
};

use crate::error::EmulatorError;

use super::ast_helpers::function_expr;

pub fn rewrite_statement(statement: &mut Statement) -> Result<(), EmulatorError> {
    let mut visitor = AggVisitor::default();
    let _ = statement.visit(&mut visitor);
    match visitor.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[derive(Default)]
struct AggVisitor {
    names: ProjectionNamer,
    error: Option<EmulatorError>,
}

impl VisitorMut for AggVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.enter(&query.body);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.leave(query.body.as_mut());
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        if self.error.is_none() && !select.named_window.is_empty() {
            self.error = Some(EmulatorError::Sql(
                "SQL compilation error:\nsyntax error unexpected 'WINDOW'.".to_string(),
            ));
            return ControlFlow::Break(());
        }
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

/// `DISTINCT` is documented as unsupported on these pages.
const DISTINCT_FORBIDDEN: &[&str] = &[
    "CORR",
    "COVAR_POP",
    "COVAR_SAMP",
    "MEDIAN",
    "MODE",
    "PERCENTILE_CONT",
    "PERCENTILE_DISC",
    "REGR_AVGX",
    "REGR_AVGY",
    "REGR_COUNT",
    "REGR_INTERCEPT",
    "REGR_R2",
    "REGR_SLOPE",
    "REGR_SXX",
    "REGR_SXY",
    "REGR_SYY",
];

/// Functions whose window form accepts only the whole-partition frame. Live
/// Snowflake answers a cumulative or sliding frame with
/// `002303 (0A000) Cumulative/Sliding window frame unsupported for function X`;
/// the whole-partition frame still works and keeps the single-pass accumulator.
const WHOLE_FRAME_ONLY: &[&str] = &[
    "ANY_VALUE",
    "APPROX_COUNT_DISTINCT",
    "APPROX_PERCENTILE",
    "APPROX_PERCENTILE_ACCUMULATE",
    "APPROX_PERCENTILE_COMBINE",
    "APPROX_PERCENTILE_ESTIMATE",
    "APPROX_TOP_K",
    "APPROX_TOP_K_ACCUMULATE",
    "APPROX_TOP_K_COMBINE",
    "APPROX_TOP_K_ESTIMATE",
    "APPROXIMATE_JACCARD_INDEX",
    "APPROXIMATE_SIMILARITY",
    "ARRAY_SUM",
    "ARRAY_UNION_AGG",
    "ARRAY_UNIQUE_AGG",
    "BITAND_AGG",
    "BITMAP_AND_AGG",
    "BITMAP_CONSTRUCT_AGG",
    "BITMAP_OR_AGG",
    "BITOR_AGG",
    "BITXOR_AGG",
    "BOOLAND_AGG",
    "BOOLOR_AGG",
    "BOOLXOR_AGG",
    "CORR",
    "COVAR_POP",
    "COVAR_SAMP",
    "DATASKETCHES_HLL",
    "DATASKETCHES_HLL_ACCUMULATE",
    "DATASKETCHES_HLL_COMBINE",
    "DATASKETCHES_HLL_ESTIMATE",
    "HASH_AGG",
    "HLL",
    "HLL_ACCUMULATE",
    "HLL_COMBINE",
    "HLL_ESTIMATE",
    "HLL_EXPORT",
    "HLL_IMPORT",
    "KURTOSIS",
    "LISTAGG",
    "MEDIAN",
    "MINHASH",
    "MINHASH_COMBINE",
    "MODE",
    "OBJECT_AGG",
    "PERCENTILE_CONT",
    "PERCENTILE_DISC",
    "REGR_AVGX",
    "REGR_AVGY",
    "REGR_COUNT",
    "REGR_INTERCEPT",
    "REGR_R2",
    "REGR_SLOPE",
    "REGR_SXX",
    "REGR_SXY",
    "REGR_SYY",
];

/// Aggregates whose pages document no window form at all.
const AGGREGATE_ONLY: &[&str] = &["MAX_BY", "MIN_BY", "SKEW"];

/// Alias pages with no implementation of their own.
fn alias_of(name: &str) -> Option<&'static str> {
    Some(match name {
        "VARIANCE" | "VARIANCE_SAMP" => "VAR_SAMP",
        "VARIANCE_POP" => "VAR_POP",
        "GROUPING_ID" => "GROUPING",
        _ => return None,
    })
}

/// Snowflake spelling → internal implementation.
fn internal_for(name: &str) -> Option<&'static str> {
    Some(match name {
        "COUNT_IF" => "sf_agg_count_if",
        "MODE" => "sf_agg_mode",
        "MAX_BY" => "sf_agg_max_by",
        "MIN_BY" => "sf_agg_min_by",
        "PERCENTILE_DISC" => "sf_agg_percentile_disc",
        "KURTOSIS" => "sf_agg_kurtosis",
        "SKEW" => "sf_agg_skew",
        "BOOLAND_AGG" => "sf_agg_bool_and",
        "BOOLOR_AGG" => "sf_agg_bool_or",
        "BOOLXOR_AGG" => "sf_agg_bool_xor",
        "BITAND_AGG" => "sf_agg_bit_and",
        "BITOR_AGG" => "sf_agg_bit_or",
        "BITXOR_AGG" => "sf_agg_bit_xor",
        // Cardinality estimation.
        "HLL" => "sf_agg_hll",
        "APPROX_COUNT_DISTINCT" => "sf_agg_hll",
        "HLL_ACCUMULATE" => "sf_agg_hll_accumulate",
        "HLL_COMBINE" => "sf_agg_hll_combine",
        "HLL_ESTIMATE" => "sf_agg_hll_estimate",
        "HLL_EXPORT" => "sf_agg_hll_export",
        "HLL_IMPORT" => "sf_agg_hll_import",
        "DATASKETCHES_HLL" => "sf_agg_dsk_hll",
        "DATASKETCHES_HLL_ACCUMULATE" => "sf_agg_dsk_hll_accumulate",
        "DATASKETCHES_HLL_COMBINE" => "sf_agg_dsk_hll_combine",
        "DATASKETCHES_HLL_ESTIMATE" => "sf_agg_dsk_hll_estimate",
        // Similarity estimation.
        "MINHASH" => "sf_agg_minhash",
        "MINHASH_COMBINE" => "sf_agg_minhash_combine",
        "APPROXIMATE_SIMILARITY" | "APPROXIMATE_JACCARD_INDEX" => "sf_agg_approximate_similarity",
        // Frequency and percentile estimation.
        "APPROX_TOP_K" => "sf_agg_approx_top_k",
        "APPROX_TOP_K_ACCUMULATE" => "sf_agg_approx_top_k_accumulate",
        "APPROX_TOP_K_COMBINE" => "sf_agg_approx_top_k_combine",
        "APPROX_TOP_K_ESTIMATE" => "sf_agg_approx_top_k_estimate",
        "APPROX_PERCENTILE" => "sf_agg_approx_percentile",
        "APPROX_PERCENTILE_ACCUMULATE" => "sf_agg_approx_percentile_accumulate",
        "APPROX_PERCENTILE_COMBINE" => "sf_agg_approx_percentile_combine",
        "APPROX_PERCENTILE_ESTIMATE" => "sf_agg_approx_percentile_estimate",
        _ => return None,
    })
}

/// State readers whose argument may itself be an aggregate: the pages nest them
/// (`HLL_ESTIMATE(HLL_IMPORT(HLL_EXPORT(HLL_ACCUMULATE(…))))` on
/// `functions/hll_export`), which the planner rejects for an aggregate, so the
/// nested form uses the scalar reader instead.
fn scalar_reader_for(name: &str) -> Option<&'static str> {
    Some(match name {
        "HLL_ESTIMATE" => "sf_hll_estimate",
        "HLL_EXPORT" => "sf_hll_export",
        "HLL_IMPORT" => "sf_hll_import",
        "DATASKETCHES_HLL_ESTIMATE" => "sf_dsk_hll_estimate",
        "APPROX_TOP_K_ESTIMATE" => "sf_approx_top_k_estimate",
        "APPROX_PERCENTILE_ESTIMATE" => "sf_approx_percentile_estimate",
        _ => return None,
    })
}

/// Does this expression contain an aggregate call? The aggregate spellings are
/// the internal `sf_agg_*` names (this pass rewrites children first) plus the
/// built-ins the pages name.
fn contains_aggregate(expr: &Expr) -> bool {
    use datafusion::sql::sqlparser::ast::visit_expressions;
    let mut found = false;
    let _ = visit_expressions(expr, |expr| {
        if let Expr::Function(function) = expr {
            let name = function_name_last(function).to_ascii_lowercase();
            if name.starts_with("sf_agg_")
                || matches!(
                    name.as_str(),
                    "count"
                        | "sum"
                        | "avg"
                        | "min"
                        | "max"
                        | "median"
                        | "stddev"
                        | "stddev_pop"
                        | "stddev_samp"
                        | "var_pop"
                        | "var_samp"
                        | "variance"
                        | "corr"
                        | "covar_pop"
                        | "covar_samp"
                        | "array_agg"
                        | "object_agg"
                        | "string_agg"
                        | "hash_agg"
                        | "bool_and"
                        | "bool_or"
                        | "bit_and"
                        | "bit_or"
                        | "bit_xor"
                        | "grouping"
                        | "approx_distinct"
                        | "approx_median"
                        | "approx_percentile_cont"
                        | "first_value"
                        | "last_value"
                )
            {
                found = true;
                std::ops::ControlFlow::Break(())
            } else {
                std::ops::ControlFlow::Continue(())
            }
        } else {
            std::ops::ControlFlow::Continue(())
        }
    });
    found
}

/// The arguments of the aggregates that "implicitly cast the input to floating
/// point values" when it is a VARCHAR (positional indexes).
fn numeric_arguments(name: &str) -> Option<&'static [usize]> {
    Some(match name {
        "SUM" | "AVG" | "STDDEV" | "STDDEV_POP" | "STDDEV_SAMP" | "VAR_POP" | "VAR_SAMP"
        | "VARIANCE" | "VARIANCE_POP" | "VARIANCE_SAMP" | "MEDIAN" => &[0],
        "CORR" | "COVAR_POP" | "COVAR_SAMP" | "REGR_AVGX" | "REGR_AVGY" | "REGR_COUNT"
        | "REGR_INTERCEPT" | "REGR_R2" | "REGR_SLOPE" | "REGR_SXX" | "REGR_SXY" | "REGR_SYY" => {
            &[0, 1]
        }
        _ => return None,
    })
}

/// The documented spelling of a function that an earlier rewrite has already
/// replaced with its internal name.
///
/// The frame rule is stated about the names the pages use, but
/// [`super::str_rewrite`] runs first and installs `sf_agg_listagg` for `LISTAGG`
/// and `sf_codec_hash_agg` for `HASH_AGG`. Without this mapping the rule would
/// neither fire nor name the documented function in live's `002303` error.
fn documented_name(upper: &str) -> Option<&'static str> {
    Some(match upper {
        "SF_AGG_LISTAGG" => "LISTAGG",
        "SF_CODEC_HASH_AGG" => "HASH_AGG",
        _ => return None,
    })
}

fn rewrite_expr(expr: &Expr) -> Result<Option<Expr>, EmulatorError> {
    let Expr::Function(function) = expr else {
        return Ok(None);
    };
    let name = function_name_last(function);
    let upper = name.to_ascii_uppercase();
    // `upper` is what the planner will resolve; `documented` is what the rules
    // and their messages talk about.
    let documented = documented_name(&upper).unwrap_or(upper.as_str());
    let distinct = matches!(
        &function.args,
        FunctionArguments::List(list) if list.duplicate_treatment.is_some()
    );
    if function.over.is_some() {
        check_window_frame(function, documented, distinct)?;
    }
    if !is_known(&upper) && documented == upper {
        return Ok(None);
    }
    if distinct && DISTINCT_FORBIDDEN.contains(&documented) {
        return Err(EmulatorError::Sql(format!(
            "SQL compilation error: {documented} does not support DISTINCT"
        )));
    }
    if function.over.is_some() && AGGREGATE_ONLY.contains(&documented) {
        return Err(EmulatorError::Sql(format!(
            "SQL compilation error: {documented} cannot be used as a window function"
        )));
    }
    let mut rewritten = function.clone();
    if let Some(reader) = scalar_reader_for(&upper)
        && first_argument_contains_aggregate(function)
    {
        rewritten.name = ObjectName::from(vec![Ident::new(reader)]);
        return Ok(Some(Expr::Function(rewritten)));
    }
    if let Some(internal) = internal_for(&upper) {
        rewritten.name = ObjectName::from(vec![Ident::new(internal)]);
        return Ok(Some(Expr::Function(rewritten)));
    }
    if let Some(alias) = alias_of(&upper) {
        rewritten.name = ObjectName::from(vec![Ident::new(alias)]);
        return Ok(Some(Expr::Function(rewritten)));
    }
    if let Some(positions) = numeric_arguments(documented)
        && wrap_numeric_arguments(&mut rewritten, positions)
    {
        return Ok(Some(Expr::Function(rewritten)));
    }
    Ok(None)
}

fn is_known(upper: &str) -> bool {
    internal_for(upper).is_some()
        || alias_of(upper).is_some()
        || numeric_arguments(upper).is_some()
        || DISTINCT_FORBIDDEN.contains(&upper)
        || AGGREGATE_ONLY.contains(&upper)
        || WHOLE_FRAME_ONLY.contains(&upper)
}

/// Wrap the listed arguments in `sf_agg_numeric`. Returns whether anything
/// changed.
fn wrap_numeric_arguments(function: &mut Function, positions: &[usize]) -> bool {
    let FunctionArguments::List(list) = &mut function.args else {
        return false;
    };
    let mut changed = false;
    for (index, argument) in list.args.iter_mut().enumerate() {
        if !positions.contains(&index) {
            continue;
        }
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = argument else {
            continue;
        };
        // Already wrapped (a re-rewrite), or not a value at all: leave it.
        if matches!(expr, Expr::Function(inner)
            if function_name_last(inner) == "sf_agg_numeric")
        {
            continue;
        }
        *argument = FunctionArg::Unnamed(FunctionArgExpr::Expr(function_expr(
            "sf_agg_numeric",
            vec![expr.clone()],
        )));
        changed = true;
    }
    changed
}

fn first_argument_contains_aggregate(function: &Function) -> bool {
    let FunctionArguments::List(list) = &function.args else {
        return false;
    };
    let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))) = list.args.first() else {
        return false;
    };
    contains_aggregate(expr)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FrameKind {
    Whole,
    Cumulative,
    Sliding,
}

/// How a window spec's frame behaves. Without an explicit frame the default is
/// the whole partition when there is no `ORDER BY`, and the cumulative
/// `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` otherwise.
fn window_frame_kind(frame: Option<&WindowFrame>, has_order_by: bool) -> FrameKind {
    let Some(frame) = frame else {
        return if has_order_by {
            FrameKind::Cumulative
        } else {
            FrameKind::Whole
        };
    };
    let start_unbounded = matches!(frame.start_bound, WindowFrameBound::Preceding(None));
    let end_unbounded = matches!(
        frame.end_bound.as_ref(),
        Some(WindowFrameBound::Following(None))
    );
    if start_unbounded && end_unbounded {
        FrameKind::Whole
    } else if start_unbounded || end_unbounded {
        FrameKind::Cumulative
    } else {
        FrameKind::Sliding
    }
}

/// Whether an offset bound is a valid frame offset. `ROWS` and `GROUPS` need a
/// non-negative integer literal; `RANGE` accepts numeric/interval expressions
/// that the planner casts to the ordering column's type.
fn offset_bound_is_valid(bound: &WindowFrameBound, units: WindowFrameUnits) -> bool {
    use WindowFrameBound::{CurrentRow, Following, Preceding};
    if units == WindowFrameUnits::Range {
        return true;
    }
    match bound {
        CurrentRow | Preceding(None) | Following(None) => true,
        Preceding(Some(expr)) | Following(Some(expr)) => {
            literal_offset(expr).is_some_and(|offset| offset >= 0)
        }
    }
}

/// Whether the planner will accept these frame bounds. An invalid frame keeps
/// its existing planning error (`Invalid window frame`) rather than a
/// frame-kind error: live reports `002309` before any function support check.
fn window_frame_is_valid(frame: &WindowFrame) -> bool {
    use WindowFrameBound::{CurrentRow, Following, Preceding};
    let end = match frame.end_bound.as_ref() {
        Some(bound) => bound,
        None => &CurrentRow,
    };
    if !offset_bound_is_valid(&frame.start_bound, frame.units)
        || !offset_bound_is_valid(end, frame.units)
    {
        return false;
    }
    match (&frame.start_bound, end) {
        (Following(None), _) => false,
        (_, Preceding(None)) => false,
        (Following(_), Preceding(_)) | (Following(_), CurrentRow) => false,
        (CurrentRow, Preceding(_)) => false,
        (Preceding(lhs), Preceding(rhs)) => match (
            lhs.as_deref().and_then(literal_offset),
            rhs.as_deref().and_then(literal_offset),
        ) {
            // `start` must not be closer to the current row than `end`.
            (Some(start), Some(end)) => start >= end,
            _ => true,
        },
        (Following(lhs), Following(rhs)) => match (
            lhs.as_deref().and_then(literal_offset),
            rhs.as_deref().and_then(literal_offset),
        ) {
            (Some(start), Some(end)) => start <= end,
            _ => true,
        },
        _ => true,
    }
}

fn literal_offset(expr: &Expr) -> Option<i128> {
    let Expr::Value(value) = expr else {
        return None;
    };
    match &value.value {
        datafusion::sql::sqlparser::ast::Value::Number(text, _) => text.parse().ok(),
        _ => None,
    }
}

fn window_frame_error(
    code: &'static str,
    sql_state: &'static str,
    message: String,
) -> EmulatorError {
    EmulatorError::Compile {
        code,
        sql_state,
        message,
    }
}

/// The window-frame rules live enforces before planning.
///
/// * An explicit frame needs an `ORDER BY` (`002305`).
/// * `DISTINCT` cannot be combined with an order or a frame except the
///   whole-partition `ROWS` frame (`002336`).
/// * Functions in [`WHOLE_FRAME_ONLY`] refuse cumulative/sliding frames
///   (`002303`); a whole-partition frame stays on the single-pass accumulator.
fn check_window_frame(
    function: &Function,
    documented: &str,
    distinct: bool,
) -> Result<(), EmulatorError> {
    let spec = match function.over.as_ref() {
        Some(WindowType::WindowSpec(spec)) => spec,
        Some(WindowType::NamedWindow(name)) => {
            return Err(EmulatorError::Sql(format!(
                "SQL compilation error:\nsyntax error unexpected '{}'.",
                name.value
            )));
        }
        None => return Ok(()),
    };
    if let Some(frame) = spec.window_frame.as_ref()
        && !window_frame_is_valid(frame)
    {
        return Err(window_frame_error(
            "002309",
            "42601",
            "Invalid window frame".to_string(),
        ));
    }
    let has_order_by = !spec.order_by.is_empty();
    if spec.window_frame.is_some() && !has_order_by {
        return Err(window_frame_error(
            "002305",
            "42601",
            "Window frame requires an ORDER BY clause.".to_string(),
        ));
    }
    if distinct {
        let whole_rows = spec.window_frame.as_ref().is_some_and(|frame| {
            frame.units == WindowFrameUnits::Rows
                && window_frame_kind(Some(frame), has_order_by) == FrameKind::Whole
        });
        if (has_order_by || spec.window_frame.is_some()) && !whole_rows {
            return Err(window_frame_error(
                "002336",
                "42601",
                "distinct cannot be used with a window frame or an order.".to_string(),
            ));
        }
    }
    if documented == "RATIO_TO_REPORT" {
        // `ORDER BY` alone is syntax-only for RATIO_TO_REPORT (window_rewrite
        // drops it), and live also accepts the explicit RANGE form of the
        // default frame; every other explicit frame is refused like the
        // whole-frame-only family.
        let Some(frame) = spec.window_frame.as_ref() else {
            return Ok(());
        };
        let default_range = frame.units == WindowFrameUnits::Range
            && matches!(&frame.start_bound, WindowFrameBound::Preceding(None))
            && matches!(
                frame.end_bound.as_ref(),
                None | Some(WindowFrameBound::CurrentRow)
            );
        if window_frame_kind(Some(frame), has_order_by) == FrameKind::Whole || default_range {
            return Ok(());
        }
    }
    if !WHOLE_FRAME_ONLY.contains(&documented) && documented != "RATIO_TO_REPORT" {
        let whole_rows = spec.window_frame.as_ref().is_some_and(|frame| {
            frame.units == WindowFrameUnits::Rows
                && window_frame_kind(Some(frame), has_order_by) == FrameKind::Whole
        });
        if !function.within_group.is_empty() && has_order_by && !whole_rows {
            return Err(window_frame_error(
                "010059",
                "0A000",
                "WITHIN GROUP clause is not supported when the OVER clause contains an ORDER BY clause."
                    .to_string(),
            ));
        }
        return Ok(());
    }
    let unsupported = match window_frame_kind(spec.window_frame.as_ref(), has_order_by) {
        FrameKind::Whole => return Ok(()),
        FrameKind::Cumulative => "Cumulative",
        FrameKind::Sliding => "Sliding",
    };
    Err(window_frame_error(
        "002303",
        "0A000",
        format!("{unsupported} window frame unsupported for function {documented}"),
    ))
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    use super::*;

    fn error(sql: &str) -> String {
        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql).expect("parses");
        rewrite_statement(&mut statements[0])
            .expect_err("rejected")
            .to_string()
    }

    #[test]
    fn the_rules_see_through_the_internal_names() {
        // `str_rewrite` runs first and installs these names, so the frame rule
        // has to recognise them and name the documented function in its error.
        assert_eq!(
            error("SELECT LISTAGG(v, ',') OVER (PARTITION BY g ORDER BY id) FROM t"),
            "SQL compilation error: Cumulative window frame unsupported for function LISTAGG"
        );
        assert_eq!(
            error("SELECT HASH_AGG(v) OVER (PARTITION BY g ORDER BY id) FROM t"),
            "SQL compilation error: Cumulative window frame unsupported for function HASH_AGG"
        );
    }
}
