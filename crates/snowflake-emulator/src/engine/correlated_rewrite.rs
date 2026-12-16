//! Lift a correlated scalar subquery out of a clause DataFusion cannot decorrelate.
//!
//! DataFusion evaluates a correlated scalar subquery by rewriting it into a join,
//! and it can only do that where the expression sits in a projection item or a
//! filter. In an aggregate argument, a window-function argument, a `GROUP BY`
//! expression or a sort key the planner refuses it outright
//! ("Correlated scalar subquery can only be used in Projection, Filter,
//! Aggregate plan nodes"). Snowflake evaluates the subquery once per outer row
//! wherever it appears, so those shapes are ordinary queries
//! (<https://docs.snowflake.com/en/user-guide/querying-subqueries>: a correlated
//! scalar subquery is "called once for each row in the outer query").
//!
//! A subquery in one of those clauses is therefore *lifted*: the query's row
//! source becomes a derived table that carries the subquery's value as a hidden
//! column, and the clause reads that column instead:
//!
//! ```sql
//! SELECT c.id, SUM((SELECT MAX(o.amt) FROM ord o WHERE o.cid = c.id)) …
//! -- becomes
//! SELECT c.id, SUM(__sf_corr_0) …
//!   FROM (SELECT *, (SELECT MAX(o.amt) FROM ord o WHERE o.cid = c.id) AS __sf_corr_0
//!           FROM cust c) c
//! ```
//!
//! The derived table reuses the row source's own alias, so every qualified
//! reference in the query keeps resolving, and the hidden column never reaches
//! the client: [`crate::model::types::is_hidden_column`] strips it from the
//! result.
//!
//! A join is handled: the factor the correlation names is the one wrapped, so the
//! other relations keep their qualifiers — and a subquery in a join's `ON`
//! condition lifts into the factor that condition reads.
//!
//! A bare outer name (`thr`) is resolved against the enclosing query scopes and
//! qualified with the outer row source's alias before the lift, so a subquery
//! whose only outer reference is unqualified can be lifted too. A stateless
//! one-row scalar query is inlined into its enclosing expression, which moves a
//! correlation nested two levels down to the clause that already carries it.
//!
//! What it declines, so the statement keeps failing the way it did before: a
//! row source with no name to reuse as the derived table's alias.
//!
//! Lifting is only applied to a *correlated* subquery: an uncorrelated one is
//! evaluated once for the statement, and moving it into the row source would
//! evaluate it once per row, which is observable through `RANDOM()`.
//!
//! The same planner limit applies to a *set* subquery: DataFusion decorrelates
//! `EXISTS`/`IN` into a join, and only where the expression is a filter predicate.
//! In a projection item, a `GROUP BY` key or a sort key it refuses the expression
//! outright, so [`convert_set_subqueries`] rewrites `EXISTS` as
//! `(SELECT COUNT(*) > 0 …)` and `IN` as a `CASE` over counts first; the shape
//! then decorrelates the way a scalar subquery does, and a correlated one is
//! lifted by the pass below if its clause needs that.

use super::ast_helpers::factor_alias;
use super::json_rewrite::JsonContext;
use std::collections::HashSet;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, CaseWhen, CastKind, DataType, Expr, GroupByExpr, Ident, JoinConstraint,
    JoinOperator, OrderBy, OrderByKind, Query, Select, SelectItem, SetExpr, Statement, TableAlias,
    TableAliasColumnDef, TableFactor, TableWithJoins, UnaryOperator, Value, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;

use crate::error::EmulatorError;
use crate::model::types::is_hidden_column;

/// Prefix of a row-source column this pass adds. The result layer drops every
/// column whose name carries it, so the value never reaches the client.
const LIFT_PREFIX: &str = "__sf_corr_";

/// `002031 (42601)`: the shapes Snowflake refuses with
/// "Unsupported subquery type cannot be evaluated".
///
/// The page lists two rules: a correlated scalar subquery is supported "only if
/// it can be statically determined to return one row", and `LIMIT`/`FETCH` is
/// "allowed only in uncorrelated scalar subqueries"
/// (<https://docs.snowflake.com/en/user-guide/querying-subqueries>). Measured:
/// live accepts a `LIMIT` inside an *uncorrelated* `IN`/`EXISTS` subquery and
/// refuses the correlated one, so it is the correlation that decides.
fn unsupported_subquery() -> EmulatorError {
    EmulatorError::Compile {
        code: "002031",
        sql_state: "42601",
        message: "Unsupported subquery type cannot be evaluated".to_string(),
    }
}

/// `002024 (42601)`: `DISTINCT` and an aggregate both restrict `ORDER BY` to the
/// select list, and live names the offending expression rather than evaluating
/// it.
pub(crate) fn invalid_order_by(expr: &Expr) -> EmulatorError {
    invalid_order_by_text(expr.to_string())
}

/// [`invalid_order_by`] for a caller that already resolved the Snowflake spelling
/// of the offending reference (for example `[T.A]` rather than `[t.a]`).
pub(crate) fn invalid_order_by_text(display: String) -> EmulatorError {
    EmulatorError::Compile {
        code: "002024",
        sql_state: "42601",
        message: format!("[{display}] is not a valid order by expression"),
    }
}

/// Prefix of the derived table and column [`convert_set_subqueries`] adds. The
/// names never reach the client: they are scoped to the generated subquery.
const SET_TABLE: &str = "__sf_set";
const SET_COLUMN: &str = "__sf_in";

/// Rewrite a set subquery in a position the planner cannot execute it in.
///
/// DataFusion decorrelates `EXISTS`/`IN` into a join, and only does so where the
/// expression is a filter predicate. In a projection item, a `GROUP BY` key or a
/// sort key the physical planner refuses it ("Physical plan does not support
/// logical expression `Exists(…`"), which the error layer reports as `002031`.
/// Live evaluates all three positions, correlated or not — measured on
/// `10.42.104`, every one of
///
/// ```sql
/// SELECT e.id, EXISTS (SELECT 1 FROM emp m WHERE m.manager_id = e.id) FROM emp e
/// SELECT e.id, CASE WHEN EXISTS (SELECT 1 FROM emp m WHERE m.manager_id = e.id)
///                   THEN TRUE ELSE FALSE END AS has_previous FROM emp e
/// SELECT e.id, e.dept_id IN (SELECT m.dept_id FROM emp m WHERE m.manager_id = e.id) FROM emp e
/// SELECT EXISTS (SELECT 1 FROM emp m WHERE m.manager_id = e.id) AS hp, COUNT(*)
///   FROM emp e GROUP BY hp
/// ```
///
/// answers one value per row, so the position is not what live restricts: it
/// answers the set subquery wherever a value expression is allowed. `WHERE`,
/// `HAVING` and a join's `ON` are left alone — the planner already turns those
/// into a semi-join, which is the better plan.
fn convert_set_subqueries(statement: &mut Statement) {
    let _ = statement.visit(&mut Converter);
}

struct Converter;

impl VisitorMut for Converter {
    type Break = ();

    /// `ORDER BY` sits on the query rather than on the `SELECT`, so it is handled
    /// here; a `SELECT` hands over its projection and `GROUP BY`.
    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        if let Some(OrderBy {
            kind: OrderByKind::Expressions(sorts),
            ..
        }) = &mut query.order_by
        {
            for sort in sorts {
                convert_expression(&mut sort.expr);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        for item in &mut select.projection {
            if let Some(expr) = projection_expression(item) {
                convert_expression(expr);
            }
        }
        if let GroupByExpr::Expressions(expressions, _) = &mut select.group_by {
            for expr in expressions {
                convert_expression(expr);
            }
        }
        ControlFlow::Continue(())
    }
}

/// Rewrite the set subqueries in one clause expression.
///
/// A nested query is left to the statement-wide walk, which reaches its own
/// projection and `ORDER BY`; converting its `WHERE` here as well would replace a
/// semi-join the planner handles with a counted join it does not need.
fn convert_expression(expr: &mut Expr) {
    struct SetToScalar {
        /// Depth inside a query, whose clauses the statement-wide walk owns.
        skipping: usize,
    }

    impl VisitorMut for SetToScalar {
        type Break = ();

        fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.skipping += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.skipping -= 1;
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if self.skipping == 0
                && let Some(scalar) = scalar_form(expr)
            {
                *expr = scalar;
            }
            ControlFlow::Continue(())
        }
    }

    let mut converter = SetToScalar { skipping: 0 };
    let _ = expr.visit(&mut converter);
}

fn projection_expression(item: &mut SelectItem) -> Option<&mut Expr> {
    match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => Some(expr),
        _ => None,
    }
}

/// The scalar subquery that answers a set subquery, when one can be built.
fn scalar_form(expr: &Expr) -> Option<Expr> {
    match expr {
        Expr::Exists { subquery, negated } => {
            Some(with_negation(exists_scalar(subquery)?, *negated))
        }
        Expr::InSubquery {
            expr: value,
            subquery,
            negated,
        } => Some(with_negation(membership_scalar(value, subquery)?, *negated)),
        _ => None,
    }
}

/// `EXISTS (query)` as `(SELECT COUNT(*) > 0 FROM …)`.
fn exists_scalar(query: &Query) -> Option<Expr> {
    Some(compared(row_count(query, None)?, BinaryOperator::Gt))
}

/// `value IN (query)` as a `CASE` over row counts.
///
/// Live's answers, measured: an empty set is `FALSE` even when `value` is a column
/// that holds NULL, a NULL `value` in a non-empty set is NULL, and a set that holds
/// NULL and no match is NULL. A `NULL` *literal* on the left answers NULL whatever
/// the set holds, empty included — constant folding, which a count cannot express
/// and so is kept as a literal.
fn membership_scalar(value: &Expr, query: &Query) -> Option<Expr> {
    if matches!(value, Expr::Value(null) if matches!(null.value, Value::Null)) {
        return Some(null_boolean());
    }
    let empty = compared(row_count(query, None)?, BinaryOperator::Eq);
    let matched = compared(
        row_count(query, Some(Match::Equal(value)))?,
        BinaryOperator::Gt,
    );
    let nulls = compared(row_count(query, Some(Match::Null))?, BinaryOperator::Gt);
    Some(Expr::Case {
        case_token: AttachedToken::empty(),
        end_token: AttachedToken::empty(),
        operand: None,
        conditions: vec![
            CaseWhen {
                condition: empty,
                result: boolean(false),
            },
            CaseWhen {
                condition: Expr::IsNull(Box::new(value.clone())),
                result: null_boolean(),
            },
            CaseWhen {
                condition: matched,
                result: boolean(true),
            },
            CaseWhen {
                condition: nulls,
                result: null_boolean(),
            },
        ],
        else_result: Some(Box::new(boolean(false))),
    })
}

/// `(SELECT COUNT(*) FROM …)`, the row count of one reading of `query`.
///
/// The two readings are not interchangeable. [`in_place_count`] keeps the body's
/// own scope, so a name resolves where the user wrote it, and the planner
/// decorrelates it; [`derived_count`] carries the body whole but hides it behind a
/// derived table, which no correlation can read through.
fn row_count(query: &Query, matching: Option<Match<'_>>) -> Option<Expr> {
    let correlated = references_outside(query);
    if matching.is_none() {
        // `EXISTS` moves nothing into the body, so reading it in place is always
        // the form that resolves a bare name the way the statement reads.
        return in_place_count(query, None).or_else(|| {
            if correlated {
                None
            } else {
                derived_count(query, None)
            }
        });
    }
    // `IN` moves its operand into the body, where a bare name would be captured by
    // the subquery's own columns; a derived table keeps the operand outside and
    // the body — its grouping, limit and set modifiers included — whole. It cannot
    // carry a correlation, so a correlated body is read in place instead.
    if correlated {
        return in_place_count(query, matching);
    }
    derived_count(query, matching).or_else(|| in_place_count(query, matching))
}

/// Which rows of the subquery a count keeps.
#[derive(Clone, Copy)]
enum Match<'a> {
    /// The rows whose value equals this expression.
    Equal(&'a Expr),
    /// The rows whose value is NULL.
    Null,
}

/// `(SELECT COUNT(*) FROM <the subquery's own FROM and WHERE>)`.
///
/// Reading the body in place keeps a correlation in its `WHERE` where the
/// planner decorrelates it, which is why this is the form a correlated subquery
/// takes. A body whose own clauses decide how many rows it returns — `HAVING`,
/// `QUALIFY`, a row limit, `GROUP BY ALL`, an aggregate projection — is declined
/// instead, and so is a body with no `FROM`: the planner has no row to attach a
/// correlated count to.
fn in_place_count(query: &Query, matching: Option<Match<'_>>) -> Option<Expr> {
    let Query {
        body,
        limit_clause,
        fetch,
        with,
        ..
    } = query;
    if limit_clause.is_some() || fetch.is_some() {
        return None;
    }
    let SetExpr::Select(select) = body.as_ref() else {
        return None;
    };
    if select.from.is_empty()
        || select.top.is_some()
        || select.having.is_some()
        || select.qualify.is_some()
        || select.prewhere.is_some()
        || !select.connect_by.is_empty()
        || !select.lateral_views.is_empty()
        || !select.named_window.is_empty()
    {
        return None;
    }
    let grouped = match &select.group_by {
        GroupByExpr::Expressions(expressions, modifiers) if modifiers.is_empty() => {
            // `ROLLUP`/`CUBE`/`GROUPING SETS` can produce a row for input the plain
            // count sees as empty, so they decide the answer rather than just the
            // grouping. `GROUP BY ALL` is declined the same way.
            if expressions.iter().any(|expr| {
                matches!(
                    expr,
                    Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_)
                )
            }) {
                return None;
            }
            !expressions.is_empty()
        }
        _ => return None,
    };
    // A `GROUP BY` yields one row per group, so it does not change *whether* the
    // body has a row and the count can drop it (the generated query has no
    // `GROUP BY`). An aggregate with no `GROUP BY` is the opposite case: it returns
    // one row whatever the input holds, so `EXISTS (SELECT COUNT(*) …)` is TRUE for
    // an empty table while a count over the same `FROM` is 0.
    if !grouped
        && select
            .projection
            .iter()
            .any(super::select_rewrite::projection_has_aggregate)
    {
        return None;
    }
    let predicate = match matching {
        None => None,
        Some(rule) => {
            // The value the set is compared against moves into the subquery's own
            // scope, where a bare name would mean something else.
            if let Match::Equal(outer) = rule
                && !capture_free(outer)
            {
                return None;
            }
            let value = single_projection(query)?;
            // A window function cannot go into a `WHERE` either.
            if contains_window(value) {
                return None;
            }
            Some(matches(value, rule))
        }
    };
    let mut count = count_query()?;
    count.with = with.clone();
    let SetExpr::Select(inner) = count.body.as_mut() else {
        return None;
    };
    inner.from = select.from.clone();
    inner.selection = match (select.selection.clone(), predicate) {
        (Some(selection), Some(predicate)) => Some(and(selection, predicate)),
        (selection, predicate) => selection.or(predicate),
    };
    Some(Expr::Subquery(Box::new(count)))
}

/// `(SELECT COUNT(*) FROM (<query>) AS __sf_set …)`, for an uncorrelated body.
///
/// The derived table carries the body whole, so nothing it says about how many
/// rows it returns is lost, and the comparison against the value happens outside
/// it: the derived table exposes one column, so a bare name there cannot shadow
/// one from the enclosing query.
fn derived_count(query: &Query, matching: Option<Match<'_>>) -> Option<Expr> {
    let compares = matching.is_some();
    if compares && single_projection(query).is_none() {
        // `IN` needs the one value the set produces; a body with several columns
        // or a wildcard has no single value to compare.
        return None;
    }
    let mut count = count_query()?;
    let SetExpr::Select(inner) = count.body.as_mut() else {
        return None;
    };
    inner.from = vec![TableWithJoins {
        relation: TableFactor::Derived {
            lateral: false,
            subquery: Box::new(query.clone()),
            alias: Some(TableAlias {
                explicit: false,
                name: Ident::new(SET_TABLE),
                columns: if compares {
                    vec![TableAliasColumnDef::from_name(SET_COLUMN)]
                } else {
                    Vec::new()
                },
                at: None,
            }),
            sample: None,
        },
        joins: Vec::new(),
    }];
    inner.selection = matching.map(|rule| matches(&Expr::Identifier(Ident::new(SET_COLUMN)), rule));
    Some(Expr::Subquery(Box::new(count)))
}

/// A `SELECT COUNT(*)` shell for the caller to give a `FROM` and a filter.
///
/// Parsed rather than built field by field, the way the lift wrapper is: the
/// subquery itself is placed as an expression and never rendered back to text.
fn count_query() -> Option<Query> {
    let statements = Parser::parse_sql(&SnowflakeDialect {}, "SELECT COUNT(*)").ok()?;
    match statements.into_iter().next()? {
        Statement::Query(query) => Some(*query),
        _ => None,
    }
}

/// The one value a subquery's projection produces, when it is exactly one
/// expression.
fn single_projection(query: &Query) -> Option<&Expr> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let [item] = select.projection.as_slice() else {
        return None;
    };
    match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => Some(expr),
        _ => None,
    }
}

/// The predicate a [`Match`] adds to a count's `WHERE`.
fn matches(value: &Expr, rule: Match<'_>) -> Expr {
    match rule {
        Match::Equal(outer) => Expr::BinaryOp {
            left: Box::new(value.clone()),
            op: BinaryOperator::Eq,
            right: Box::new(outer.clone()),
        },
        Match::Null => Expr::IsNull(Box::new(value.clone())),
    }
}

/// `count <op> 0`: the comparison only decides emptiness, never the number.
fn compared(count: Expr, op: BinaryOperator) -> Expr {
    Expr::BinaryOp {
        left: Box::new(count),
        op,
        right: Box::new(Expr::Value(Value::Number("0".to_string(), false).into())),
    }
}

fn and(left: Expr, right: Expr) -> Expr {
    Expr::BinaryOp {
        left: Box::new(left),
        op: BinaryOperator::And,
        right: Box::new(right),
    }
}

fn with_negation(expr: Expr, negated: bool) -> Expr {
    if negated {
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr: Box::new(expr),
        }
    } else {
        expr
    }
}

fn boolean(value: bool) -> Expr {
    Expr::Value(Value::Boolean(value).into())
}

/// A NULL of the type a set subquery reports, so `cursor.description` still says
/// `BOOLEAN` where the answer is unknown.
fn null_boolean() -> Expr {
    Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(Expr::Value(Value::Null.into())),
        data_type: DataType::Boolean,
        array: false,
        format: None,
    }
}

/// Whether every name in an expression is qualified or absent, so that moving the
/// expression into a subquery's own scope cannot change what it refers to.
///
/// A bare column name resolves in the innermost scope that has one, so
/// `dept_id IN (SELECT dept_id FROM emp m WHERE …)` names the outer column only
/// while it stays outside the subquery. A qualified name cannot be captured — the
/// qualifier is not in the subquery's scope — and a literal names nothing. A
/// nested query brings its own scope and is declined rather than analysed.
fn capture_free(expr: &Expr) -> bool {
    struct CaptureFinder {
        captures: bool,
    }

    impl VisitorMut for CaptureFinder {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if matches!(
                expr,
                Expr::Identifier(_)
                    | Expr::Subquery(_)
                    | Expr::Exists { .. }
                    | Expr::InSubquery { .. }
            ) {
                self.captures = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }

    let mut expr = expr.clone();
    let mut finder = CaptureFinder { captures: false };
    let _ = expr.visit(&mut finder);
    !finder.captures
}

/// Whether an expression calls a window function.
fn contains_window(expr: &Expr) -> bool {
    struct WindowFinder {
        found: bool,
    }

    impl VisitorMut for WindowFinder {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Expr::Function(function) = expr
                && function.over.is_some()
            {
                self.found = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }

    let mut expr = expr.clone();
    let mut finder = WindowFinder { found: false };
    let _ = expr.visit(&mut finder);
    finder.found
}

/// Rewrite every correlated scalar subquery into the row source where the clause
/// needs that, and rewrite a set subquery the planner cannot execute where it
/// sits.
///
/// A statement it cannot rewrite is left as written: the planner then reports
/// the same error a user got before the pass existed, rather than a fabricated
/// one.
pub fn rewrite_statement(
    statement: &mut Statement,
    columns: &JsonContext,
) -> Result<(), EmulatorError> {
    // A scalar subquery whose body is a stateless one-row SELECT contributes
    // its projection expression directly; inlining it exposes any nested scalar
    // subquery to the lift instead of leaving an outer query that DataFusion
    // cannot decorrelate.
    inline_single_row_subqueries(statement);
    // Bare outer names are resolved against the scopes that enclose the
    // subquery and qualified with the outer row source's alias, so the lift and
    // DataFusion both see an explicit correlation.
    qualify_outer_references(statement, columns);
    // Then the set subqueries become scalar ones, so the lift below sees them.
    convert_set_subqueries(statement);
    // An expression on the inner side of a correlation equality is not a
    // predicate DataFusion's decorrelator recognises. Put it behind a hidden
    // column of the inner row source so the correlation is a bare column
    // equality, which live answers and the decorrelator can plan.
    expose_correlation_expression_keys(statement);
    validate_correlated_scalars(statement)?;
    let mut lifter = Lifter { error: None };
    let _ = statement.visit(&mut lifter);
    match lifter.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Inline a scalar subquery whose body is a stateless SELECT over zero or one
/// row and whose projection the enclosing scope can read.
///
/// `(SELECT (SELECT MAX(x.amt) FROM ord x WHERE x.cid = c.id)
///    FROM (SELECT 1 AS y) v)` has a correlation two levels down. Inlining the
/// outer body leaves the inner scalar subquery in the clause that already
/// carrers the correlation, where the lift can place it.
fn inline_single_row_subqueries(statement: &mut Statement) {
    for _ in 0..16 {
        let mut inliner = Inliner { changed: false };
        let _ = statement.visit(&mut inliner);
        if !inliner.changed {
            break;
        }
    }
}

struct Inliner {
    changed: bool,
}

impl VisitorMut for Inliner {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let Expr::Subquery(query) = expr else {
            return ControlFlow::Continue(());
        };
        let Some(inlined) = single_row_projection(query) else {
            return ControlFlow::Continue(());
        };
        *expr = inlined;
        self.changed = true;
        ControlFlow::Continue(())
    }
}

/// The projection of a stateless one-row query, when its FROM contributes no
/// columns to the projection.
fn single_row_projection(query: &Query) -> Option<Expr> {
    if query.with.is_some()
        || query.order_by.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
    {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if select.distinct.is_some()
        || select.top.is_some()
        || select.selection.is_some()
        || select.having.is_some()
        || select.qualify.is_some()
        || select.prewhere.is_some()
        || !select.connect_by.is_empty()
        || !select.lateral_views.is_empty()
        || !select.named_window.is_empty()
        || !matches!(&select.group_by, GroupByExpr::Expressions(expressions, _) if expressions.is_empty())
    {
        return None;
    }
    let [item] = select.projection.as_slice() else {
        return None;
    };
    let expr = match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
        _ => return None,
    };
    single_row_projection_expr(expr, select)
}

fn single_row_projection_expr(expr: &Expr, select: &Select) -> Option<Expr> {
    if select.projection.iter().any(|item| {
        let item = match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => return true,
        };
        contains_aggregate_or_window(item)
    }) {
        return None;
    }
    let binding = match select.from.as_slice() {
        [] => None,
        [single] if single.joins.is_empty() => match &single.relation {
            TableFactor::Derived {
                subquery,
                alias,
                sample: None,
                ..
            } => {
                single_row_projection(subquery)?;
                let alias_name = alias.as_ref().map(|alias| alias.name.value.clone());
                let names = derived_names(subquery, alias.as_ref())?;
                Some((alias_name, names))
            }
            _ => return None,
        },
        _ => return None,
    };
    if let Some((alias_name, names)) = binding
        && expr_mentions_binding(expr, alias_name.as_deref(), &names)
    {
        return None;
    }
    Some(expr.clone())
}

fn contains_aggregate_or_window(expr: &Expr) -> bool {
    let mut expr = expr.clone();
    let mut finder = AggregateOrWindowFinder {
        found: false,
        skipping: 0,
    };
    let _ = expr.visit(&mut finder);
    finder.found
}

struct AggregateOrWindowFinder {
    found: bool,
    skipping: usize,
}

impl VisitorMut for AggregateOrWindowFinder {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.skipping += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.skipping -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.skipping > 0 {
            return ControlFlow::Continue(());
        }
        if let Expr::Function(function) = expr
            && (function.over.is_some()
                || super::select_rewrite::is_aggregate_name(
                    &super::ast_helpers::function_name_last(function),
                ))
        {
            self.found = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

fn derived_names(query: &Query, alias: Option<&TableAlias>) -> Option<Vec<String>> {
    if let Some(alias) = alias
        && !alias.columns.is_empty()
    {
        return Some(
            alias
                .columns
                .iter()
                .map(|column| column.name.value.to_ascii_lowercase())
                .collect(),
        );
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let mut names = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(expr) => match expr {
                Expr::Identifier(ident) => names.push(ident.value.to_ascii_lowercase()),
                Expr::CompoundIdentifier(parts) => {
                    names.push(parts.last()?.value.to_ascii_lowercase());
                }
                _ => return None,
            },
            SelectItem::ExprWithAlias { alias, .. } => {
                names.push(alias.value.to_ascii_lowercase());
            }
            _ => return None,
        }
    }
    Some(names)
}

fn expr_mentions_binding(expr: &Expr, alias: Option<&str>, names: &[String]) -> bool {
    struct MentionFinder<'a> {
        alias: Option<&'a str>,
        names: &'a [String],
        found: bool,
    }
    impl VisitorMut for MentionFinder<'_> {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            match expr {
                Expr::Identifier(ident)
                    if self
                        .names
                        .iter()
                        .any(|name| name.eq_ignore_ascii_case(&ident.value)) =>
                {
                    self.found = true;
                    return ControlFlow::Break(());
                }
                Expr::CompoundIdentifier(parts)
                    if parts.len() >= 2
                        && self.alias.is_some_and(|alias| {
                            parts[parts.len() - 2].value.eq_ignore_ascii_case(alias)
                        }) =>
                {
                    self.found = true;
                    return ControlFlow::Break(());
                }
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let mut expr = expr.clone();
    let mut finder = MentionFinder {
        alias,
        names,
        found: false,
    };
    let _ = expr.visit(&mut finder);
    finder.found
}

/// Resolve a bare identifier against the enclosing query scopes and, when it
/// names a column of an outer row source, qualify it with that source's alias.
struct Scope {
    relations: Vec<ScopeRelation>,
    has_flat: bool,
    local_names: HashSet<String>,
}

struct ScopeRelation {
    qualifier: Ident,
    /// Names the columns lookup may be registered under: the reference's
    /// qualifier and, for a table factor, its own object name.
    lookups: Vec<String>,
}

fn qualify_outer_references(statement: &mut Statement, columns: &JsonContext) {
    struct Qualifier<'a> {
        columns: &'a JsonContext,
        scopes: Vec<Scope>,
    }
    impl VisitorMut for Qualifier<'_> {
        type Break = ();

        fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
            self.scopes.push(scope_for_query(query));
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.scopes.pop();
            ControlFlow::Continue(())
        }

        fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
            self.scopes.push(scope_for(select));
            ControlFlow::Continue(())
        }

        fn post_visit_select(&mut self, _select: &mut Select) -> ControlFlow<()> {
            self.scopes.pop();
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::Identifier(ident) = expr else {
                return ControlFlow::Continue(());
            };
            let name = ident.value.to_ascii_lowercase();
            let mut qualifying = None;
            for (index, scope) in self.scopes.iter().enumerate().rev() {
                if scope.local_names.contains(&name) {
                    break;
                }
                let mut matches = Vec::new();
                let mut unknown = false;
                let mut flat_match = false;
                for relation in &scope.relations {
                    let mut exposed = None;
                    for lookup in &relation.lookups {
                        if let Some(value) = self.columns.relation_exposes(lookup, &name) {
                            exposed = Some(exposed.unwrap_or(false) || value);
                        }
                    }
                    match exposed {
                        Some(true) => matches.push(relation.qualifier.clone()),
                        Some(false) => {}
                        None => unknown = true,
                    }
                }
                if scope.has_flat {
                    match self.columns.flat_exposes(&name) {
                        Some(true) => flat_match = true,
                        Some(false) => {}
                        None => unknown = true,
                    }
                }
                if flat_match {
                    break;
                }
                if !matches.is_empty() {
                    if matches.len() == 1 && index < self.scopes.len() - 1 {
                        qualifying = Some(matches[0].clone());
                    }
                    break;
                }
                if unknown {
                    break;
                }
            }
            if let Some(qualifier) = qualifying {
                let column = ident.clone();
                *expr = Expr::CompoundIdentifier(vec![qualifier, column]);
            }
            ControlFlow::Continue(())
        }
    }

    let mut qualifier = Qualifier {
        columns,
        scopes: Vec::new(),
    };
    let _ = statement.visit(&mut qualifier);
}

fn scope_for_query(query: &Query) -> Scope {
    match query.body.as_ref() {
        SetExpr::Select(select) => scope_for(select),
        _ => Scope {
            relations: Vec::new(),
            has_flat: false,
            local_names: HashSet::new(),
        },
    }
}

fn scope_for(select: &Select) -> Scope {
    let mut scope = Scope {
        relations: Vec::new(),
        has_flat: false,
        local_names: HashSet::new(),
    };
    for source in &select.from {
        collect_scope_factor(&source.relation, &mut scope);
        for join in &source.joins {
            collect_scope_factor(&join.relation, &mut scope);
        }
    }
    for item in &select.projection {
        match item {
            SelectItem::ExprWithAlias { alias, .. } => {
                scope.local_names.insert(alias.value.to_ascii_lowercase());
            }
            SelectItem::UnnamedExpr(Expr::Identifier(ident)) => {
                scope.local_names.insert(ident.value.to_ascii_lowercase());
            }
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                if let Some(ident) = parts.last() {
                    scope.local_names.insert(ident.value.to_ascii_lowercase());
                }
            }
            _ => {}
        }
    }
    scope
}

fn collect_scope_factor(factor: &TableFactor, scope: &mut Scope) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            let table_name = super::ast_helpers::last_ident_key(name);
            let ident = match alias {
                Some(alias) => alias.name.clone(),
                None => crate::model::ident::idents(name)
                    .last()
                    .map(|ident| (*ident).clone())
                    .unwrap_or_else(|| Ident::new("")),
            };
            if !ident.value.is_empty() {
                scope.relations.push(ScopeRelation {
                    lookups: vec![ident.value.to_ascii_lowercase(), table_name],
                    qualifier: ident,
                });
            }
        }
        TableFactor::Derived { alias, .. } | TableFactor::TableFunction { alias, .. } => {
            if let Some(alias) = alias {
                scope.relations.push(ScopeRelation {
                    lookups: vec![alias.name.value.to_ascii_lowercase()],
                    qualifier: alias.name.clone(),
                });
            } else {
                scope.has_flat = true;
            }
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            collect_scope_factor(&table_with_joins.relation, scope);
            for join in &table_with_joins.joins {
                collect_scope_factor(&join.relation, scope);
            }
        }
        _ => {}
    }
}

/// Rewrite an equality correlation whose inner side is an expression into a
/// bare-column equality against a hidden column of the inner row source.
///
/// DataFusion's scalar-subquery decorrelator recognises an inner column
/// compared with an outer expression (`o.tag = LOWER(c.tag)`), but not an
/// expression wrapping the inner column (`LOWER(o.tag) = LOWER(c.tag)`), and
/// live evaluates the latter. Wrapping the inner factor with the computed
/// expression keeps the predicate an ordinary correlated equality, so the
/// existing lift and the planner handle it uniformly.
fn expose_correlation_expression_keys(statement: &mut Statement) {
    struct Exposer {
        counter: usize,
    }
    impl VisitorMut for Exposer {
        type Break = ();
        fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
            expose_query_correlation_keys(query, &mut self.counter);
            ControlFlow::Continue(())
        }
    }
    let mut exposer = Exposer { counter: 0 };
    let _ = statement.visit(&mut exposer);
}

struct InnerKeyColumn {
    slot: Slot,
    key: String,
    name: String,
    expr: Expr,
}

struct InnerSource {
    slot: Slot,
    qualifier: String,
    alias: Ident,
    wrappable: bool,
}

fn inner_sources(select: &Select) -> Vec<InnerSource> {
    let mut sources = Vec::new();
    for (index, item) in select.from.iter().enumerate() {
        push_inner_source(Slot::From(index), &item.relation, &mut sources);
        for (join, entry) in item.joins.iter().enumerate() {
            push_inner_source(Slot::Join(index, join), &entry.relation, &mut sources);
        }
    }
    sources
}

fn push_inner_source(slot: Slot, factor: &TableFactor, sources: &mut Vec<InnerSource>) {
    let Some(alias) = wrapper_alias(factor) else {
        return;
    };
    sources.push(InnerSource {
        slot,
        qualifier: alias.name.value.to_ascii_lowercase(),
        wrappable: alias.columns.is_empty(),
        alias: alias.name,
    });
}

struct ExprRefs {
    compound: Vec<String>,
    bare: Vec<String>,
    has_subquery: bool,
}

fn expression_refs(expr: &Expr) -> ExprRefs {
    struct Refs {
        compound: Vec<String>,
        bare: Vec<String>,
        has_subquery: bool,
    }
    impl VisitorMut for Refs {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            match expr {
                Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
                    self.has_subquery = true;
                    return ControlFlow::Break(());
                }
                Expr::CompoundIdentifier(parts) => {
                    if let Some(qualifier) = parts
                        .len()
                        .checked_sub(2)
                        .and_then(|index| parts.get(index))
                    {
                        self.compound.push(qualifier.value.to_ascii_lowercase());
                    }
                }
                Expr::Identifier(ident) => self.bare.push(ident.value.to_ascii_lowercase()),
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let mut expr = expr.clone();
    let mut refs = Refs {
        compound: Vec::new(),
        bare: Vec::new(),
        has_subquery: false,
    };
    let _ = expr.visit(&mut refs);
    ExprRefs {
        compound: refs.compound,
        bare: refs.bare,
        has_subquery: refs.has_subquery,
    }
}

fn outer_only_expression(expr: &Expr, outer: &HashSet<String>) -> bool {
    let refs = expression_refs(expr);
    !refs.has_subquery
        && !refs.compound.is_empty()
        && refs.bare.is_empty()
        && refs
            .compound
            .iter()
            .all(|qualifier| outer.contains(qualifier))
}

fn inner_key_source(
    expr: &Expr,
    outer: &HashSet<String>,
    sources: &[InnerSource],
) -> Option<usize> {
    if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
        return None;
    }
    let refs = expression_refs(expr);
    if refs.has_subquery
        || refs
            .compound
            .iter()
            .any(|qualifier| outer.contains(qualifier))
        || (refs.compound.is_empty() && refs.bare.is_empty())
    {
        return None;
    }
    let index = if refs.compound.is_empty() {
        if sources.len() != 1 {
            return None;
        }
        0
    } else {
        let mut found = None;
        for qualifier in &refs.compound {
            let position = sources
                .iter()
                .position(|source| source.qualifier == *qualifier)?;
            match found {
                None => found = Some(position),
                Some(known) if known == position => {}
                Some(_) => return None,
            }
        }
        found?
    };
    sources[index].wrappable.then_some(index)
}

struct CorrelationKeyReplacer<'a> {
    outer: &'a HashSet<String>,
    sources: &'a [InnerSource],
    hidden: Vec<InnerKeyColumn>,
    counter: &'a mut usize,
}

impl VisitorMut for CorrelationKeyReplacer<'_> {
    type Break = ();
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let Expr::BinaryOp {
            left,
            right,
            op: BinaryOperator::Eq,
        } = expr
        else {
            return ControlFlow::Continue(());
        };
        let (source_index, replace_left) = if outer_only_expression(right, self.outer) {
            match inner_key_source(left, self.outer, self.sources) {
                Some(index) => (index, true),
                None => return ControlFlow::Continue(()),
            }
        } else if outer_only_expression(left, self.outer) {
            match inner_key_source(right, self.outer, self.sources) {
                Some(index) => (index, false),
                None => return ControlFlow::Continue(()),
            }
        } else {
            return ControlFlow::Continue(());
        };
        let inner = if replace_left {
            (**left).clone()
        } else {
            (**right).clone()
        };
        let key = inner.to_string();
        let slot = self.sources[source_index].slot;
        let alias = self.sources[source_index].alias.clone();
        let name = match self
            .hidden
            .iter()
            .find(|column| column.slot == slot && column.key == key)
        {
            Some(column) => column.name.clone(),
            None => {
                let name = loop {
                    let candidate = format!("{LIFT_PREFIX}key_{}", *self.counter);
                    *self.counter += 1;
                    if !self.hidden.iter().any(|column| column.name == candidate) {
                        break candidate;
                    }
                };
                self.hidden.push(InnerKeyColumn {
                    slot,
                    key,
                    name: name.clone(),
                    expr: inner,
                });
                name
            }
        };
        let replacement = Expr::CompoundIdentifier(vec![alias, Ident::new(&name)]);
        if replace_left {
            **left = replacement;
        } else {
            **right = replacement;
        }
        ControlFlow::Continue(())
    }
}

fn expose_query_correlation_keys(query: &mut Query, counter: &mut usize) {
    let outer = outer_qualifiers(query);
    if outer.is_empty() {
        return;
    }
    let SetExpr::Select(select) = query.body.as_mut() else {
        return;
    };
    let Some(selection) = select.selection.as_ref() else {
        return;
    };
    let sources = inner_sources(select);
    if sources.is_empty() {
        return;
    }
    let mut candidate = selection.clone();
    let mut replacer = CorrelationKeyReplacer {
        outer: &outer,
        sources: &sources,
        hidden: Vec::new(),
        counter,
    };
    let _ = candidate.visit(&mut replacer);
    let hidden = replacer.hidden;
    if hidden.is_empty() {
        return;
    }
    let mut wrapped = Vec::new();
    for slot in hidden.iter().map(|column| column.slot) {
        if wrapped
            .iter()
            .any(|(done, _): &(Slot, TableFactor)| *done == slot)
        {
            continue;
        }
        let columns = hidden
            .iter()
            .filter(|column| column.slot == slot)
            .map(|column| (column.expr.clone(), column.name.clone()))
            .collect::<Vec<_>>();
        let Some(factor) = factor_at(select, slot).cloned() else {
            return;
        };
        let Some(factor) = wrap_factor_expressions(factor, columns) else {
            return;
        };
        wrapped.push((slot, factor));
    }
    select.selection = Some(candidate);
    for (slot, factor) in wrapped {
        match slot {
            Slot::From(index) => select.from[index].relation = factor,
            Slot::Join(index, join) => select.from[index].joins[join].relation = factor,
        }
    }
}

/// A correlated scalar subquery must be statically shown to return at most one
/// row; live refuses the rest with `002031`. A grouped body can return one row
/// per group, so an explicit `GROUP BY` is refused even when the group key is
/// the correlated column.
fn validate_correlated_scalars(statement: &mut Statement) -> Result<(), EmulatorError> {
    struct Validator {
        invalid: bool,
    }
    impl VisitorMut for Validator {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Expr::Subquery(query) = expr
                && references_outside(query)
                && !correlated_scalar_is_single_row(query)
            {
                self.invalid = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let mut validator = Validator { invalid: false };
    let _ = statement.visit(&mut validator);
    if validator.invalid {
        Err(unsupported_subquery())
    } else {
        Ok(())
    }
}

fn correlated_scalar_is_single_row(query: &Query) -> bool {
    if query.limit_clause.is_some() || query.fetch.is_some() {
        return false;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    if select.from.is_empty() {
        return true;
    }
    if matches!(&select.group_by, GroupByExpr::Expressions(expressions, _) if !expressions.is_empty())
    {
        return false;
    }
    if select
        .projection
        .iter()
        .any(super::select_rewrite::projection_has_aggregate)
    {
        return true;
    }
    // HAVING without GROUP BY is a global aggregate only when it or the
    // projection aggregates; a bare HAVING predicate can still fail the
    // single-row check live applies.
    select.having.as_ref().is_some_and(expression_has_aggregate)
}

fn expression_has_aggregate(expr: &Expr) -> bool {
    struct Finder {
        found: bool,
        skipping: usize,
    }
    impl VisitorMut for Finder {
        type Break = ();
        fn pre_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.skipping += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
            self.skipping -= 1;
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if self.skipping > 0 {
                return ControlFlow::Continue(());
            }
            if let Expr::Function(function) = expr
                && function.over.is_none()
                && (!function.within_group.is_empty()
                    || super::select_rewrite::is_aggregate_name(
                        &super::ast_helpers::function_name_last(function),
                    ))
            {
                self.found = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let mut expr = expr.clone();
    let mut finder = Finder {
        found: false,
        skipping: 0,
    };
    let _ = expr.visit(&mut finder);
    finder.found
}

struct Lifter {
    error: Option<EmulatorError>,
}

impl VisitorMut for Lifter {
    type Break = ();

    /// `EXISTS` and `IN`/`ANY`/`ALL` read a row set, so their ordering is not
    /// observable and is dropped — that is what makes the shape plan, and live
    /// answers it. A `LIMIT` there *is* observable, and live refuses it on a
    /// correlated subquery (`002031`).
    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let query = match expr {
            Expr::Exists { subquery, .. } | Expr::InSubquery { subquery, .. } => subquery,
            Expr::AnyOp { right, .. } | Expr::AllOp { right, .. } => match right.as_mut() {
                Expr::Subquery(query) => query,
                _ => return ControlFlow::Continue(()),
            },
            _ => return ControlFlow::Continue(()),
        };
        if query.limit_clause.is_some() || query.fetch.is_some() {
            // A row limit makes the ordering observable, so it stays: live
            // answers `IN (SELECT … ORDER BY … LIMIT 2)` by that order. What it
            // refuses is the limit on a *correlated* subquery.
            if references_outside(query) {
                self.error = Some(unsupported_subquery());
                return ControlFlow::Break(());
            }
            return ControlFlow::Continue(());
        }
        query.order_by = None;
        ControlFlow::Continue(())
    }

    /// After the children, so a nested level is rewritten before the level that
    /// wraps its row source.
    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        if let Err(error) = lift(query) {
            self.error = Some(error);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

/// One subquery to move into the row source.
#[derive(Clone)]
struct Lift {
    /// The subquery's text, which is how the same expression is recognised in
    /// the clauses that have to be rewritten.
    text: String,
    /// The hidden column it becomes.
    column: String,
    /// The subquery itself.
    query: Box<Query>,
}

fn lift(query: &mut Query) -> Result<(), EmulatorError> {
    let Query { body, order_by, .. } = query;
    let SetExpr::Select(select) = body.as_mut() else {
        return Ok(());
    };
    if select.from.is_empty() {
        return Ok(());
    }
    // Declined below, so it is refused here: live names the expression instead of
    // evaluating it, and a correlated scalar is the shape that reaches this.
    if let Some(expr) = correlated_sort_key(select, order_by) {
        return Err(invalid_order_by(&expr));
    }
    let mut found = Vec::new();
    collect_projection_lifts(select, &mut found);
    collect_group_by_lifts(select, &mut found);
    // A sort key is lifted the same way, into the row source: `ORDER BY` reads a
    // column of its input, so the projection keeps the columns the client and any
    // consumer (`INSERT … SELECT`, CTAS) asked for.
    let sorts = sort_keys(order_by);
    if let Some(sorts) = &sorts {
        for sort in sorts.iter() {
            finder(false).collect(&sort.expr, &mut found);
        }
    }
    collect_join_lifts(select, &mut found);
    if found.is_empty() {
        return Ok(());
    }
    let mut lifts: Vec<(Slot, Lift)> = Vec::with_capacity(found.len());
    for subquery in found {
        let qualifiers = outer_qualifiers(&subquery);
        if qualifiers.is_empty() {
            continue;
        }
        // The value depends only on the one row source the subquery names, so
        // that factor is what carries it — a join condition or a projection over
        // a join is then read the same way as a single-table query.
        let Some(slot) = factor_slot(select, &qualifiers) else {
            return Ok(());
        };
        let text = Expr::Subquery(Box::new(subquery.clone())).to_string();
        if lifts.iter().any(|(_, lift)| lift.text == text) {
            continue;
        }
        let column = format!("{LIFT_PREFIX}{}", lifts.len());
        lifts.push((
            slot,
            Lift {
                text,
                column,
                query: Box::new(subquery),
            },
        ));
    }
    if lifts.is_empty() {
        return Ok(());
    }
    // The wrappers first: a factor one cannot carry (an unaliased derived table)
    // leaves the clauses alone, so the statement keeps failing the way it did
    // rather than referring to a column that was never added.
    let mut wrapped: Vec<(Slot, TableFactor)> = Vec::new();
    for slot in lifts.iter().map(|(slot, _)| *slot) {
        if wrapped.iter().any(|(done, _)| *done == slot) {
            continue;
        }
        let Some(factor) = factor_at(select, slot).cloned() else {
            return Ok(());
        };
        let columns = lifts
            .iter()
            .filter(|(lift_slot, _)| *lift_slot == slot)
            .map(|(_, lift)| lift.clone())
            .collect::<Vec<_>>();
        let Some(wrapper) = wrap_factor(factor, &columns) else {
            return Ok(());
        };
        wrapped.push((slot, wrapper));
    }
    let plain = lifts
        .into_iter()
        .map(|(_, lift)| lift)
        .collect::<Vec<Lift>>();
    substitute_in_projection(select, &plain);
    substitute_in_group_by(select, &plain);
    add_group_by_lifted_columns(select, &plain);
    substitute_in_joins(select, &plain);
    if let Some(sorts) = sorts {
        for sort in sorts {
            substitute(&mut sort.expr, &plain);
        }
    }
    for (slot, factor) in wrapped {
        match slot {
            Slot::From(index) => select.from[index].relation = factor,
            Slot::Join(index, join) => select.from[index].joins[join].relation = factor,
        }
    }
    Ok(())
}

/// Where a lifted value is computed: the one row source the subquery reads.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Slot {
    /// The `index`-th `FROM` item's own relation.
    From(usize),
    /// The `join`-th join of the `index`-th `FROM` item.
    Join(usize, usize),
}

/// The row source a slot names.
fn factor_at(select: &Select, slot: Slot) -> Option<&TableFactor> {
    match slot {
        Slot::From(index) => select.from.get(index).map(|item| &item.relation),
        Slot::Join(index, join) => select
            .from
            .get(index)
            .and_then(|item| item.joins.get(join))
            .map(|join| &join.relation),
    }
}

/// The slot whose factor an outer reference set names. Every name must belong to
/// the same factor: a subquery that reads two row sources has no single row to be
/// computed against.
fn factor_slot(select: &Select, qualifiers: &HashSet<String>) -> Option<Slot> {
    let mut slot = None;
    for qualifier in qualifiers {
        let found = slots(select).into_iter().find(|(_, factor)| {
            factor_alias(factor).is_some_and(|name| name.eq_ignore_ascii_case(qualifier))
        });
        let (candidate, _) = found?;
        match slot {
            None => slot = Some(candidate),
            Some(known) if known == candidate => {}
            Some(_) => return None,
        }
    }
    slot
}

/// Every factor of the query, with the slot that names it.
fn slots(select: &Select) -> Vec<(Slot, &TableFactor)> {
    let mut out = Vec::new();
    for (index, item) in select.from.iter().enumerate() {
        out.push((Slot::From(index), &item.relation));
        for (join, entry) in item.joins.iter().enumerate() {
            out.push((Slot::Join(index, join), &entry.relation));
        }
    }
    out
}

/// A correlated scalar subquery in a join's `ON` condition.
///
/// The condition is evaluated per pair, so the value has to come from the one
/// factor it reads; `LEFT JOIN ord o ON o.cid = c.id AND o.amt > (SELECT … c.id)`
/// answers once that factor carries it.
fn collect_join_lifts(select: &Select, found: &mut Vec<Query>) {
    for item in &select.from {
        for join in &item.joins {
            let constraint = match &join.join_operator {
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
                _ => continue,
            };
            if let JoinConstraint::On(expr) = constraint {
                finder(false).collect(expr, found);
            }
        }
    }
}

fn substitute_in_joins(select: &mut Select, lifts: &[Lift]) {
    for item in &mut select.from {
        for join in &mut item.joins {
            let constraint = match &mut join.join_operator {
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
                _ => continue,
            };
            if let JoinConstraint::On(expr) = constraint {
                substitute(expr, lifts);
            }
        }
    }
}

/// The first sort key holding a correlated scalar subquery, when live would
/// refuse the expression instead of evaluating it: a `DISTINCT` query and one
/// that aggregates both restrict `ORDER BY` to the select list.
fn correlated_sort_key(select: &Select, order_by: &Option<OrderBy>) -> Option<Expr> {
    if select.distinct.is_none() && !aggregates(select) {
        return None;
    }
    let Some(OrderBy {
        kind: OrderByKind::Expressions(sorts),
        ..
    }) = order_by
    else {
        return None;
    };
    for sort in sorts {
        let mut found = Vec::new();
        finder(false).collect(&sort.expr, &mut found);
        if found.iter().any(references_outside) {
            return Some(sort.expr.clone());
        }
    }
    None
}

/// The sort expressions a correlated scalar subquery may be lifted out of.
///
/// Declined for a `DISTINCT` query and for one that aggregates: live refuses both
/// outright ("… is not a valid order by expression", `002024`), so there is
/// nothing to compute there, and leaving them alone keeps the statement failing
/// instead of answering something live would not.
fn sort_keys(
    order_by: &mut Option<OrderBy>,
) -> Option<&mut Vec<datafusion::sql::sqlparser::ast::OrderByExpr>> {
    let Some(OrderBy {
        kind: OrderByKind::Expressions(sorts),
        ..
    }) = order_by
    else {
        return None;
    };
    Some(sorts)
}

/// Whether the select groups its rows.
fn aggregates(select: &Select) -> bool {
    if select.having.is_some() {
        return true;
    }
    if let GroupByExpr::Expressions(expressions, _) = &select.group_by
        && !expressions.is_empty()
    {
        return true;
    }
    select
        .projection
        .iter()
        .any(super::select_rewrite::projection_has_aggregate)
}

/// A subquery in a projection item.
///
/// An item that *is* the subquery is left alone unless it carries an alias:
/// DataFusion decorrelates that one already, and lifting it would replace the
/// name the client sees (the expression's own text) with the hidden column's. A
/// named item is lifted, because a `GROUP BY` on that name reads the projection
/// expression, and a correlated subquery cannot be a group key.
fn collect_projection_lifts(select: &Select, found: &mut Vec<Query>) {
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(expr) => finder(true).collect(expr, found),
            SelectItem::ExprWithAlias { expr, alias } => {
                // The wrapper's own projection: re-running the pass over a query it
                // already rewrote (`CREATE TABLE AS SELECT` is rewritten as an AST
                // and again as text) must not lift the same subquery a second time.
                if is_hidden_column(&alias.value) {
                    continue;
                }
                finder(false).collect(expr, found)
            }
            _ => {}
        }
    }
}

/// A subquery in a `GROUP BY` expression, including one that is the expression.
fn collect_group_by_lifts(select: &Select, found: &mut Vec<Query>) {
    let GroupByExpr::Expressions(expressions, _) = &select.group_by else {
        return;
    };
    for expr in expressions {
        finder(false).collect(expr, found);
    }
}

/// Find the scalar subqueries in one expression.
///
/// `skip_root` leaves a subquery that *is* the expression alone, which is the
/// projection rule for an item with no alias.
fn finder(skip_root: bool) -> Finder {
    Finder {
        skip_root,
        depth: 0,
        skipping: 0,
        found: Vec::new(),
    }
}

struct Finder {
    skip_root: bool,
    depth: usize,
    /// Depth inside a subquery already collected: a subquery of a subquery
    /// belongs to the inner query's own pass.
    skipping: usize,
    found: Vec<Query>,
}

impl Finder {
    fn collect(mut self, expr: &Expr, found: &mut Vec<Query>) {
        let mut expr = expr.clone();
        let _ = expr.visit(&mut self);
        found.extend(self.found);
    }
}

impl VisitorMut for Finder {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.skipping > 0 {
            self.skipping += 1;
            return ControlFlow::Continue(());
        }
        if let Expr::Subquery(query) = expr {
            if self.depth > 0 || !self.skip_root {
                self.found.push((**query).clone());
            }
            // A subquery's own `SELECT` is the inner level's business: its
            // subqueries are lifted (or not) when the visitor reaches that level,
            // and a value lifted here would have to resolve from this level anyway.
            self.skipping = 1;
            return ControlFlow::Continue(());
        }
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.skipping > 0 {
            self.skipping -= 1;
            return ControlFlow::Continue(());
        }
        if matches!(expr, Expr::Subquery(_)) {
            return ControlFlow::Continue(());
        }
        self.depth -= 1;
        ControlFlow::Continue(())
    }
}

fn substitute_in_projection(select: &mut Select, lifts: &[Lift]) {
    for item in &mut select.projection {
        let expr = match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => continue,
        };
        substitute(expr, lifts);
    }
}

fn substitute_in_group_by(select: &mut Select, lifts: &[Lift]) {
    let GroupByExpr::Expressions(expressions, _) = &mut select.group_by else {
        return;
    };
    for expr in expressions {
        substitute(expr, lifts);
    }
}

/// A lifted hidden column read outside an aggregate in the projection has to
/// be grouped when the query groups; it is functionally determined by the
/// outer columns the subquery reads, which the query already groups by.
fn add_group_by_lifted_columns(select: &mut Select, lifts: &[Lift]) {
    let GroupByExpr::Expressions(expressions, modifiers) = &mut select.group_by else {
        return;
    };
    if expressions.is_empty() || !modifiers.is_empty() {
        return;
    }
    let projection = select.projection.clone();
    for lift in lifts {
        let column = &lift.column;
        let used = projection.iter().any(|item| {
            let expr = match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
                _ => return false,
            };
            expr_uses_outside_aggregates(expr, column)
        });
        if !used {
            continue;
        }
        let covered = expressions
            .iter()
            .any(|expr| group_by_covers(expr, &projection, column));
        if !covered {
            expressions.push(Expr::Identifier(Ident::new(column)));
        }
    }
}

fn group_by_covers(expr: &Expr, projection: &[SelectItem], column: &str) -> bool {
    match expr {
        Expr::Identifier(ident) if ident.value.eq_ignore_ascii_case(column) => true,
        Expr::Identifier(ident) => projection.iter().any(|item| {
            let SelectItem::ExprWithAlias { expr, alias } = item else {
                return false;
            };
            alias.value.eq_ignore_ascii_case(&ident.value)
                && expr_uses_outside_aggregates(expr, column)
        }),
        Expr::Value(value) => {
            let Value::Number(text, _) = &value.value else {
                return false;
            };
            let Ok(position) = text.parse::<usize>() else {
                return false;
            };
            let Some(item) = position
                .checked_sub(1)
                .and_then(|index| projection.get(index))
            else {
                return false;
            };
            let expr = match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
                _ => return false,
            };
            expr_uses_outside_aggregates(expr, column)
        }
        _ => expr_contains_identifier(expr, column),
    }
}

fn expr_contains_identifier(expr: &Expr, column: &str) -> bool {
    struct Finder<'a> {
        column: &'a str,
        found: bool,
    }
    impl VisitorMut for Finder<'_> {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Expr::Identifier(ident) = expr
                && ident.value.eq_ignore_ascii_case(self.column)
            {
                self.found = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let mut expr = expr.clone();
    let mut finder = Finder {
        column,
        found: false,
    };
    let _ = expr.visit(&mut finder);
    finder.found
}

fn expr_uses_outside_aggregates(expr: &Expr, column: &str) -> bool {
    struct Finder<'a> {
        column: &'a str,
        skipping: usize,
        found: bool,
    }
    impl VisitorMut for Finder<'_> {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if self.skipping > 0 {
                self.skipping += 1;
                return ControlFlow::Continue(());
            }
            if let Expr::Function(function) = expr
                && function.over.is_none()
                && super::select_rewrite::is_aggregate_name(
                    &super::ast_helpers::function_name_last(function),
                )
            {
                self.skipping = 1;
                return ControlFlow::Continue(());
            }
            if let Expr::Identifier(ident) = expr
                && ident.value.eq_ignore_ascii_case(self.column)
            {
                self.found = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, _expr: &mut Expr) -> ControlFlow<()> {
            if self.skipping > 0 {
                self.skipping -= 1;
            }
            ControlFlow::Continue(())
        }
    }
    let mut expr = expr.clone();
    let mut finder = Finder {
        column,
        skipping: 0,
        found: false,
    };
    let _ = expr.visit(&mut finder);
    finder.found
}

/// Replace the lifted subqueries in an expression with their hidden column.
fn substitute(expr: &mut Expr, lifts: &[Lift]) {
    let mut visitor = Substituter { lifts, skipping: 0 };
    let _ = expr.visit(&mut visitor);
}

struct Substituter<'a> {
    lifts: &'a [Lift],
    /// Depth inside a subquery that is not one of the lifted ones; its own levels
    /// were rewritten when the visitor reached them.
    skipping: usize,
}

impl VisitorMut for Substituter<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.skipping > 0 {
            self.skipping += 1;
            return ControlFlow::Continue(());
        }
        let Expr::Subquery(query) = expr else {
            return ControlFlow::Continue(());
        };
        let text = Expr::Subquery(query.clone()).to_string();
        match self.lifts.iter().find(|lift| lift.text == text) {
            Some(lift) => *expr = Expr::Identifier(Ident::new(&lift.column)),
            None => self.skipping = 1,
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _expr: &mut Expr) -> ControlFlow<()> {
        if self.skipping > 0 {
            self.skipping -= 1;
        }
        ControlFlow::Continue(())
    }
}

/// `FROM <factor>` becomes `FROM (SELECT *, <subquery> AS <column> … FROM
/// <factor>) <alias>`, keeping the factor's own alias so the query's qualified
/// references still resolve.
///
/// The wrapper is built from a `SELECT *` skeleton and the subquery is placed as
/// an expression, never rendered back to text: a literal that survives one AST →
/// text → AST round trip is a rule this engine keeps in one place
/// ([`super::source_text`]), not something a rewrite should re-test.
fn wrap_factor(factor: TableFactor, lifts: &[Lift]) -> Option<TableFactor> {
    let columns = lifts
        .iter()
        .map(|lift| (Expr::Subquery(lift.query.clone()), lift.column.clone()))
        .collect();
    wrap_factor_expressions(factor, columns)
}

fn wrap_factor_expressions(
    factor: TableFactor,
    columns: Vec<(Expr, String)>,
) -> Option<TableFactor> {
    let alias = wrapper_alias(&factor)?;
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, "SELECT *").ok()?;
    let Some(Statement::Query(skeleton)) = statements.pop() else {
        return None;
    };
    let skeleton = *skeleton;
    let SetExpr::Select(inner) = *skeleton.body.clone() else {
        return None;
    };
    let mut inner = *inner;
    for (expr, name) in columns {
        inner.projection.push(SelectItem::ExprWithAlias {
            expr,
            alias: Ident::new(&name),
        });
    }
    inner.from = vec![TableWithJoins {
        relation: factor,
        joins: Vec::new(),
    }];
    Some(TableFactor::Derived {
        lateral: false,
        subquery: Box::new(Query {
            body: Box::new(SetExpr::Select(Box::new(inner))),
            ..skeleton
        }),
        alias: Some(alias),
        sample: None,
    })
}

/// The alias the wrapper takes: the factor's own, so a reference to `c.id` still
/// names the derived table. A table without an alias is named by its last
/// identifier part, which is how the query already refers to it.
fn wrapper_alias(factor: &TableFactor) -> Option<TableAlias> {
    let alias = match factor {
        TableFactor::Table { alias, .. }
        | TableFactor::Derived { alias, .. }
        | TableFactor::TableFunction { alias, .. } => alias.as_ref(),
        _ => return None,
    };
    if let Some(alias) = alias {
        return Some(TableAlias {
            explicit: alias.explicit,
            name: alias.name.clone(),
            columns: alias.columns.clone(),
            at: alias.at.clone(),
        });
    }
    let TableFactor::Table { name, .. } = factor else {
        return None;
    };
    let ident = crate::model::ident::idents(name).last().cloned()?;
    Some(TableAlias {
        explicit: false,
        name: ident.clone(),
        columns: Vec::new(),
        at: None,
    })
}

/// Whether an expression holds any subquery at all — a scalar one, `EXISTS` or
/// `IN (SELECT …)`.
///
/// A plain `UPDATE` hands its predicate to the Delta update builder, which drops
/// a predicate containing a subquery (the subquery becomes a join above the
/// provider, so the write sees no filter and updates every row). The caller uses
/// this to route such a statement to the row-at-a-time path instead.
pub(crate) fn contains_subquery(expr: &Expr) -> bool {
    struct Finder {
        found: bool,
    }
    impl VisitorMut for Finder {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if matches!(
                expr,
                Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. }
            ) {
                self.found = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let mut expr = expr.clone();
    let mut finder = Finder { found: false };
    let _ = expr.visit(&mut finder);
    finder.found
}

/// Whether an expression holds a scalar subquery that reads a name from outside
/// itself.
///
/// Used where an expression is evaluated over one row and a correlated subquery
/// cannot be: `UPDATE … SET c = (SELECT …)` reaches the Delta update builder,
/// which has the target row and nothing else.
pub(crate) fn contains_correlated_subquery(expr: &Expr) -> bool {
    struct Collector {
        queries: Vec<Query>,
        /// Depth inside a subquery already collected: its own subqueries belong
        /// to the inner level, and a reference one of them makes is not
        /// necessarily to the row being written.
        skipping: usize,
    }
    impl VisitorMut for Collector {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if self.skipping > 0 {
                self.skipping += 1;
                return ControlFlow::Continue(());
            }
            let query = match expr {
                Expr::Subquery(query)
                | Expr::Exists {
                    subquery: query, ..
                }
                | Expr::InSubquery {
                    subquery: query, ..
                } => query,
                _ => return ControlFlow::Continue(()),
            };
            self.queries.push((**query).clone());
            self.skipping = 1;
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, _expr: &mut Expr) -> ControlFlow<()> {
            if self.skipping > 0 {
                self.skipping -= 1;
            }
            ControlFlow::Continue(())
        }
    }
    let mut expr = expr.clone();
    let mut collector = Collector {
        queries: Vec::new(),
        skipping: 0,
    };
    let _ = expr.visit(&mut collector);
    collector.queries.iter().any(references_outside)
}

/// Whether the subquery names a relation it does not contain.
fn references_outside(query: &Query) -> bool {
    !outer_qualifiers(query).is_empty()
}

/// The relation names the subquery uses that it does not define itself: the
/// correlation. A bare column name is not reported — the pass lifts on a
/// *qualified* reference (`o.cid = c.id`), rather than guessing which side a bare
/// name belongs to.
fn outer_qualifiers(query: &Query) -> HashSet<String> {
    let mut query = query.clone();
    let mut visitor = OuterVisitor::default();
    let _ = query.visit(&mut visitor);
    visitor.outer
}

#[derive(Default)]
struct OuterVisitor {
    /// Aliases visible at each query level, innermost last.
    scopes: Vec<HashSet<String>>,
    outer: HashSet<String>,
}

impl VisitorMut for OuterVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        self.scopes.push(visible_names(query));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let Expr::CompoundIdentifier(parts) = expr else {
            return ControlFlow::Continue(());
        };
        if parts.len() < 2 {
            return ControlFlow::Continue(());
        }
        let qualifier = parts[parts.len() - 2].value.to_lowercase();
        if !self
            .scopes
            .iter()
            .any(|scope| scope.contains(qualifier.as_str()))
        {
            self.outer.insert(qualifier);
        }
        ControlFlow::Continue(())
    }
}

/// Every name a level defines: its `FROM` aliases, the table names it reads and
/// its CTE names.
fn visible_names(query: &Query) -> HashSet<String> {
    let mut names = HashSet::new();
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            names.insert(cte.alias.name.value.to_lowercase());
        }
    }
    collect_visible(&query.body, &mut names);
    names
}

fn collect_visible(body: &SetExpr, names: &mut HashSet<String>) {
    let SetExpr::Select(select) = body else {
        return;
    };
    for source in &select.from {
        collect_factor(&source.relation, names);
        for join in &source.joins {
            collect_factor(&join.relation, names);
        }
    }
}

fn collect_factor(factor: &TableFactor, names: &mut HashSet<String>) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            if let Some(alias) = alias {
                names.insert(alias.name.value.to_lowercase());
            }
            if let Some(part) = crate::model::ident::idents(name).last() {
                names.insert(part.value.to_lowercase());
            }
        }
        TableFactor::Derived { alias, .. } | TableFactor::TableFunction { alias, .. } => {
            if let Some(alias) = alias {
                names.insert(alias.name.value.to_lowercase());
            }
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            collect_factor(&table_with_joins.relation, names);
            for join in &table_with_joins.joins {
                collect_factor(&join.relation, names);
            }
        }
        _ => {}
    }
}
