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
//!   `COVAR_*`, `PERCENTILE_*` and `REGR_*`; an `ORDER BY` inside `OVER` for the
//!   list in [`OVER_ORDER_FORBIDDEN`]; and `OVER` itself on the aggregates whose
//!   pages document no window form.
//!
//! Like [`super::str_rewrite`], a projection this pass rewrites keeps the text the
//! user wrote, so `cursor.description` reports `COUNT_IF(X > 1)` rather than the
//! internal name.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName, Query,
    Statement, VisitMut, VisitorMut,
};

use crate::error::EmulatorError;

use super::str_rewrite::{apply_projection_names, projection_names};
use super::str_udf::function_expr;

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
    projections: Vec<Vec<Option<String>>>,
    error: Option<EmulatorError>,
}

impl VisitorMut for AggVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.projections.push(projection_names(&query.body));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let Some(originals) = self.projections.pop() else {
            return ControlFlow::Continue(());
        };
        let mut cursor = 0usize;
        apply_projection_names(query.body.as_mut(), &originals, &mut cursor);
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

/// "When this function is called as a window function, it does not support an
/// ORDER BY clause within the OVER clause." (one bullet on each of these pages)
const OVER_ORDER_FORBIDDEN: &[&str] = &[
    "ANY_VALUE",
    "BITAND_AGG",
    "BITOR_AGG",
    "BITXOR_AGG",
    "BOOLAND_AGG",
    "BOOLOR_AGG",
    "BOOLXOR_AGG",
    "CORR",
    "COVAR_POP",
    "COVAR_SAMP",
    "HASH_AGG",
    "KURTOSIS",
    "LISTAGG",
    "MEDIAN",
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
        _ => return None,
    })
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

fn rewrite_expr(expr: &Expr) -> Result<Option<Expr>, EmulatorError> {
    let Expr::Function(function) = expr else {
        return Ok(None);
    };
    let name = object_name_last(function);
    let upper = name.to_ascii_uppercase();
    if !is_known(&upper) {
        return Ok(None);
    }
    let distinct = matches!(
        &function.args,
        FunctionArguments::List(list) if list.duplicate_treatment.is_some()
    );
    if distinct && DISTINCT_FORBIDDEN.contains(&upper.as_str()) {
        return Err(EmulatorError::Sql(format!(
            "SQL compilation error: {upper} does not support DISTINCT"
        )));
    }
    if function.over.is_some() && AGGREGATE_ONLY.contains(&upper.as_str()) {
        return Err(EmulatorError::Sql(format!(
            "SQL compilation error: {upper} cannot be used as a window function"
        )));
    }
    if function.over.is_some()
        && OVER_ORDER_FORBIDDEN.contains(&upper.as_str())
        && over_has_order_by(function)
    {
        return Err(EmulatorError::Sql(format!(
            "SQL compilation error: {upper} does not support an ORDER BY clause within the OVER clause"
        )));
    }
    let mut rewritten = function.clone();
    if let Some(internal) = internal_for(&upper) {
        rewritten.name = ObjectName::from(vec![Ident::new(internal)]);
        return Ok(Some(Expr::Function(rewritten)));
    }
    if let Some(alias) = alias_of(&upper) {
        rewritten.name = ObjectName::from(vec![Ident::new(alias)]);
        return Ok(Some(Expr::Function(rewritten)));
    }
    if let Some(positions) = numeric_arguments(&upper)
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
        || OVER_ORDER_FORBIDDEN.contains(&upper)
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
            if object_name_last(inner) == "sf_agg_numeric")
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

fn over_has_order_by(function: &Function) -> bool {
    use datafusion::sql::sqlparser::ast::WindowType;
    let Some(window) = &function.over else {
        return false;
    };
    let WindowType::WindowSpec(spec) = window else {
        // `OVER window_name` is a named window; its ORDER BY is defined
        // elsewhere, which this pass does not follow.
        return false;
    };
    !spec.order_by.is_empty()
}

fn object_name_last(function: &Function) -> String {
    function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.clone())
        .unwrap_or_default()
}
