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
//! What it declines, so the statement keeps failing the way it did before:
//!
//! * a row source that is not exactly one table factor (a join, a comma list),
//!   because the wrapper would lose the per-relation qualifiers;
//! * a row source with no name to reuse as the derived table's alias;
//! * a subquery whose only outer references are bare column names — the pass
//!   lifts on a *qualified* reference (`o.cid = c.id`), which is the shape the
//!   pages and every probe use, rather than guessing which side a bare name
//!   belongs to.
//!
//! Lifting is only applied to a *correlated* subquery: an uncorrelated one is
//! evaluated once for the statement, and moving it into the row source would
//! evaluate it once per row, which is observable through `RANDOM()`.

use std::collections::HashSet;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, Ident, OrderBy, OrderByKind, Query, Select, SelectItem, SetExpr, Statement,
    TableAlias, TableFactor, TableWithJoins, VisitMut, VisitorMut,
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
fn invalid_order_by(expr: &Expr) -> EmulatorError {
    EmulatorError::Compile {
        code: "002024",
        sql_state: "42601",
        message: format!("[{}] is not a valid order by expression", expr),
    }
}

/// Lift every correlated scalar subquery this pass can place in the row source,
/// and refuse the two set-subquery shapes live refuses by name.
///
/// A statement it cannot rewrite is left as written: the planner then reports
/// the same error a user got before the pass existed, rather than a fabricated
/// one.
pub fn rewrite_statement(statement: &mut Statement) -> Result<(), EmulatorError> {
    let mut lifter = Lifter { error: None };
    let _ = statement.visit(&mut lifter);
    match lifter.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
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
    let Some(factor) = single_factor(select).cloned() else {
        return Ok(());
    };
    let mut found = Vec::new();
    collect_projection_lifts(select, &mut found);
    collect_group_by_lifts(select, &mut found);
    // A sort key is lifted the same way, into the row source: `ORDER BY` reads a
    // column of its input, so the projection keeps the columns the client and any
    // consumer (`INSERT … SELECT`, CTAS) asked for.
    // Declined below, so it is refused here: live names the expression instead of
    // evaluating it, and a correlated scalar is the shape that reaches this.
    if let Some(expr) = correlated_sort_key(select, order_by) {
        return Err(invalid_order_by(&expr));
    }
    let sorts = sort_keys(order_by);
    if let Some(sorts) = &sorts {
        for sort in sorts.iter() {
            finder(false).collect(&sort.expr, &mut found);
        }
    }
    if found.is_empty() {
        return Ok(());
    }
    let mut lifts: Vec<Lift> = Vec::with_capacity(found.len());
    for subquery in found {
        if !references_outside(&subquery) {
            continue;
        }
        let text = Expr::Subquery(subquery.clone()).to_string();
        if lifts.iter().any(|lift| lift.text == text) {
            continue;
        }
        let column = format!("{LIFT_PREFIX}{}", lifts.len());
        lifts.push(Lift {
            text,
            column,
            query: subquery,
        });
    }
    if lifts.is_empty() {
        return Ok(());
    }
    // The wrapper first: a factor it cannot carry (a join, an unaliased derived
    // table) leaves the clauses alone, so the statement keeps failing the way it
    // did rather than referring to a column that was never added.
    let source = TableWithJoins {
        relation: factor,
        joins: Vec::new(),
    };
    let Some(wrapper) = wrap_row_source(source, &lifts) else {
        return Ok(());
    };
    substitute_in_projection(select, &lifts);
    substitute_in_group_by(select, &lifts);
    if let Some(sorts) = sorts {
        for sort in sorts {
            substitute(&mut sort.expr, &lifts);
        }
    }
    select.from = vec![wrapper];
    Ok(())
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
        if found.iter().any(|query| references_outside(query)) {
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
fn sort_keys<'a>(
    order_by: &'a mut Option<OrderBy>,
) -> Option<&'a mut Vec<datafusion::sql::sqlparser::ast::OrderByExpr>> {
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
    if let GroupByExpr::Expressions(expressions, _) = &select.group_by {
        if !expressions.is_empty() {
            return true;
        }
    }
    select
        .projection
        .iter()
        .any(super::select_rewrite::projection_has_aggregate)
}

/// The query's only row source, when it is a single table factor.
fn single_factor(select: &Select) -> Option<&TableFactor> {
    let [source] = select.from.as_slice() else {
        return None;
    };
    if !source.joins.is_empty() {
        return None;
    }
    Some(&source.relation)
}

/// A subquery in a projection item.
///
/// An item that *is* the subquery is left alone unless it carries an alias:
/// DataFusion decorrelates that one already, and lifting it would replace the
/// name the client sees (the expression's own text) with the hidden column's. A
/// named item is lifted, because a `GROUP BY` on that name reads the projection
/// expression, and a correlated subquery cannot be a group key.
fn collect_projection_lifts(select: &Select, found: &mut Vec<Box<Query>>) {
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
fn collect_group_by_lifts(select: &Select, found: &mut Vec<Box<Query>>) {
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
    found: Vec<Box<Query>>,
}

impl Finder {
    fn collect(mut self, expr: &Expr, found: &mut Vec<Box<Query>>) {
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
                self.found.push(query.clone());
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
fn wrap_row_source(factor: TableWithJoins, lifts: &[Lift]) -> Option<TableWithJoins> {
    let alias = wrapper_alias(&factor.relation)?;
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, "SELECT *").ok()?;
    let Some(Statement::Query(skeleton)) = statements.pop() else {
        return None;
    };
    let skeleton = *skeleton;
    let SetExpr::Select(inner) = *skeleton.body.clone() else {
        return None;
    };
    let mut inner = *inner;
    for lift in lifts {
        inner.projection.push(SelectItem::ExprWithAlias {
            expr: Expr::Subquery(lift.query.clone()),
            alias: Ident::new(&lift.column),
        });
    }
    inner.from = vec![factor];
    Some(TableWithJoins {
        relation: TableFactor::Derived {
            lateral: false,
            subquery: Box::new(Query {
                body: Box::new(SetExpr::Select(Box::new(inner))),
                ..skeleton
            }),
            alias: Some(alias),
            sample: None,
        },
        joins: Vec::new(),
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
        queries: Vec<Box<Query>>,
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
            self.queries.push(query.clone());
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
    collector
        .queries
        .iter()
        .any(|query| references_outside(query))
}

/// Whether the subquery names a relation it does not contain.
fn references_outside(query: &Query) -> bool {
    let mut query = query.clone();
    let mut visitor = OuterVisitor::default();
    let _ = query.visit(&mut visitor);
    visitor.found
}

#[derive(Default)]
struct OuterVisitor {
    /// Aliases visible at each query level, innermost last.
    scopes: Vec<HashSet<String>>,
    found: bool,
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
        let [qualifier, _column] = parts.as_slice() else {
            return ControlFlow::Continue(());
        };
        let qualifier = qualifier.value.to_lowercase();
        if !self
            .scopes
            .iter()
            .any(|scope| scope.contains(qualifier.as_str()))
        {
            self.found = true;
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
