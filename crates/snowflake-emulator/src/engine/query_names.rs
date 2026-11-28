//! Keep the SQL the user wrote as the output column name.
//!
//! A rewrite that turns `DATE_TRUNC('month', d)` into `sf_dt_date_trunc(…)`
//! would otherwise rename the column after the UDF. The string, aggregate,
//! window, JSON and date/time layers all need the same restore step, so it lives
//! here.
//!
//! # The plan's name and the client's name are separate
//!
//! A projection is named after the SQL when
//!
//! * it has an explicit alias — the alias is the name;
//! * a rewrite changed it: [`apply_projection_names_when`] restores the text it
//!   had before the rewrite (`COUNT_IF(V > 0)` rather than `sf_agg_count_if(…)`);
//! * it contains a window function ([`super::window_rewrite`]), or it sits in a
//!   view body, a CTE or a derived table
//!   (`super::select_rewrite::name_output_columns`). Those two cover every
//!   expression whose name an *outer* query has to know before planning.
//!
//! A top-level expression no rewrite touches is named by
//! [`unique_projection_aliases`], which runs last and gives it its own SQL text,
//! upper-cased, as the *client-visible* name: `SELECT v + 1` reports `V + 1` and
//! `SELECT 'hello world'` reports `'HELLO WORLD'`, which is what Snowflake
//! reports. A bare column reference keeps its column's name (`SELECT t.v`
//! reports `v`).
//!
//! # Why the plan cannot carry that name
//!
//! DataFusion refuses a projection whose expressions repeat a name
//! (`validate_unique_names`: "Projections require unique expression names"), and
//! the `DFSchema` behind the projection cannot even hold two unqualified fields
//! with the same name, so `SELECT 1, 1` never reached the wire. Snowflake accepts
//! it, as it accepts `SELECT 1 AS a, 2 AS a` and `SELECT a, a FROM t`, and
//! reports the same name as many times as it appears.
//!
//! So the plan carries an *internal* name that is unique by construction —
//! `__sfproj_<n>` for an unnamed projection, `a:1` for a repeated alias — and the
//! name the client sees is restored from the map [`unique_projection_aliases`]
//! returns, the same way [`super::stmt_columns`] restores a quoted alias. Nothing
//! compares expressions: aliasing makes each projection's `schema_name` its own
//! alias, so uniqueness no longer depends on how DataFusion renders anything.
//!
//! Two cases stay with the planner's own error, because a bare column keeps its
//! qualifier (which a view's column display and the declared-type lookup read):
//! `a` and `t.a` are two different texts that plan to one qualified name.

use std::collections::{HashMap, HashSet};

use datafusion::sql::sqlparser::ast::{Expr, Ident, Query, Select, SelectItem, SetExpr, Statement};

use crate::model::ident::quote;
use crate::model::types::snowflake_name;

/// Original text of every unnamed projection in `body`, in traversal order.
///
/// Set operations are walked (`SELECT … UNION SELECT …` puts each branch in its
/// own `Select`, and those branches never produce their own `Query` event), but
/// nested queries are not: the visitor emits a separate `pre_visit_query` frame
/// for those, and recursing here would consume their names twice.
pub fn projection_names(body: &SetExpr) -> Vec<Option<String>> {
    let mut names = Vec::new();
    collect_projection_names(body, &mut names);
    names
}

fn collect_projection_names(body: &SetExpr, names: &mut Vec<Option<String>>) {
    match body {
        SetExpr::Select(select) => names.extend(select.projection.iter().map(|item| match item {
            SelectItem::UnnamedExpr(expr) => Some(expr.to_string()),
            _ => None,
        })),
        SetExpr::SetOperation { left, right, .. } => {
            collect_projection_names(left, names);
            collect_projection_names(right, names);
        }
        _ => {}
    }
}

/// The `pre_visit_query` / `post_visit_query` half of a rewrite visitor.
///
/// Every rewrite visitor has to remember a query's original projection names on
/// the way in and re-alias the projections it changed on the way out, and nested
/// queries push their own frame. Five visitors each spelled that stack out by
/// hand; the ordering rule (push on entry, pop on exit, one frame per query) is
/// the part that must not diverge, so it lives here.
#[derive(Debug, Default)]
pub(crate) struct ProjectionNamer {
    stack: Vec<Vec<Option<String>>>,
}

impl ProjectionNamer {
    /// Remember the names of `body`'s projections before rewriting them.
    pub(crate) fn enter(&mut self, body: &SetExpr) {
        self.stack.push(projection_names(body));
    }

    /// Re-alias the projections `body` itself changed, using this query's frame.
    pub(crate) fn leave(&mut self, body: &mut SetExpr) {
        self.leave_with(body, |expr, original| expr.to_string() != *original);
    }

    /// [`ProjectionNamer::leave`] with the caller deciding which unchanged
    /// projections still need their name (see [`apply_projection_names_when`]).
    pub(crate) fn leave_with<F>(&mut self, body: &mut SetExpr, needs_alias: F)
    where
        F: Fn(&Expr, &String) -> bool + Copy,
    {
        let Some(originals) = self.stack.pop() else {
            return;
        };
        let mut cursor = 0usize;
        apply_projection_names_when(body, &originals, &mut cursor, needs_alias);
    }
}

/// Re-alias projections, with the caller deciding which unchanged
/// projections still need the name the user wrote.
///
/// The window rewrite is the reason this is a parameter: it aliases an
/// expression it left alone when that expression contains a window function, so
/// `MIN(V) OVER (…)` reports the text the user wrote instead of the plan's
/// rendering.
pub fn apply_projection_names_when<F>(
    body: &mut SetExpr,
    originals: &[Option<String>],
    cursor: &mut usize,
    needs_alias: F,
) where
    F: Fn(&Expr, &String) -> bool + Copy,
{
    match body {
        SetExpr::Select(select) => {
            for item in &mut select.projection {
                let Some(original) = originals.get(*cursor) else {
                    return;
                };
                *cursor += 1;
                let Some(original) = original else { continue };
                let SelectItem::UnnamedExpr(expr) = item else {
                    continue;
                };
                if needs_alias(expr, original) {
                    *item = SelectItem::ExprWithAlias {
                        expr: expr.clone(),
                        alias: Ident::with_quote('"', original.clone()),
                    };
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            apply_projection_names_when(left, originals, cursor, needs_alias);
            apply_projection_names_when(right, originals, cursor, needs_alias);
        }
        _ => {}
    }
}

/// The prefix of an internal projection name.
///
/// Deliberately *not* [`crate::model::types::HIDDEN_PREFIX`] (`__sf_`): a field
/// with that prefix is stripped from a result as a storage column.
const INTERNAL_PREFIX: &str = "__sfproj_";

/// Give every top-level projection a name that is unique in its select list.
///
/// `alias_display` is the map [`crate::model::ident::alias_display`] captured
/// before the rewrites; it supplies the spelling of a duplicated user alias. The
/// returned map is `internal name -> name the client sees`, to be merged into the
/// caller's `alias_display` before [`super::stmt_columns`] reads it.
///
/// Only a statement's *outermost* body is rewritten. A derived table, a CTE and a
/// view body are named by [`super::select_rewrite::name_output_columns`] because
/// an outer query resolves *those* names before the planner sees them.
pub fn unique_projection_aliases(
    statement: &mut Statement,
    alias_display: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut names = UniqueProjectionNames::default();
    match statement {
        Statement::Query(query) => names.body(&mut query.body, alias_display),
        Statement::Insert(insert) => {
            if let Some(source) = insert.source.as_mut() {
                names.body(&mut source.body, alias_display);
            }
        }
        _ => {}
    }
    names.display
}

/// [`unique_projection_aliases`] for a bare query, which is what `CREATE TABLE
/// … AS` carries.
pub fn unique_query_projection_aliases(
    query: &mut Query,
    alias_display: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut names = UniqueProjectionNames::default();
    names.body(&mut query.body, alias_display);
    names.display
}

#[derive(Debug, Default)]
struct UniqueProjectionNames {
    /// The name the client sees, keyed by the internal name the plan carries.
    display: HashMap<String, String>,
    /// Statement-wide, so a set operation's branches cannot reuse a name: the
    /// union's output fields *are* its first branch's names.
    counter: usize,
}

impl UniqueProjectionNames {
    fn body(&mut self, body: &mut SetExpr, alias_display: &HashMap<String, String>) {
        match body {
            SetExpr::Select(select) => self.select(select, alias_display),
            // A parenthesised branch keeps its own query clauses, so it is walked
            // for its body rather than planned: `(SELECT 1, 1 ORDER BY 1)`.
            SetExpr::Query(query) => self.body(&mut query.body, alias_display),
            SetExpr::SetOperation { left, right, .. } => {
                self.body(left, alias_display);
                self.body(right, alias_display);
            }
            _ => {}
        }
    }

    fn select(&mut self, select: &mut Select, alias_display: &HashMap<String, String>) {
        let mut taken: HashSet<String> = HashSet::new();
        // The rendered name of each bare column already seen. A bare column keeps
        // its qualifier, so only a repeated name is known to collide: `a` and
        // `t.a` render differently and are left to the planner.
        let mut columns: HashSet<String> = HashSet::new();
        for item in &mut select.projection {
            // A rewrite restored the expression text as this projection's alias;
            // Snowflake reports an expression-derived name upper-cased. A user's
            // own alias is in `alias_display` and keeps its spelling.
            if let SelectItem::ExprWithAlias { expr, alias } = item
                && !is_internal_name(&alias.value)
                && !matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
                && !alias_display.contains_key(&alias.value.to_lowercase())
            {
                alias.value = folded_name(&alias.value);
            }
            match item {
                SelectItem::ExprWithAlias { alias, .. } => {
                    let name = alias.value.clone();
                    if taken.insert(name.clone()) {
                        continue;
                    }
                    let unique = free_name(&mut taken, |suffix| format!("{name}:{suffix}"));
                    *alias = quote(&unique);
                    // The first copy's name is rendered by `ResultColumn::from_arrow`,
                    // so the repeated copies are spelled the same way.
                    let display = alias_display
                        .get(&name.to_lowercase())
                        .cloned()
                        .unwrap_or_else(|| snowflake_name(&name));
                    self.display.insert(unique, display);
                }
                SelectItem::UnnamedExpr(expr) => {
                    if let Some(text) = bare_column(expr)
                        && columns.insert(text.clone())
                    {
                        taken.insert(last_part(&text).to_lowercase());
                        continue;
                    }
                    let internal = loop {
                        let candidate = format!("{INTERNAL_PREFIX}{}", self.counter);
                        self.counter += 1;
                        if taken.insert(candidate.clone()) {
                            break candidate;
                        }
                    };
                    self.display.insert(internal.clone(), expression_text(expr));
                    *item = SelectItem::ExprWithAlias {
                        expr: expr.clone(),
                        alias: quote(&internal),
                    };
                }
                // `*` and `t.*` are expanded before this pass, and a wildcard's
                // columns carry their own qualifiers.
                _ => {}
            }
        }
    }
}

/// The first name `candidate` yields that is not in `taken`, inserted before
/// returning.
fn free_name(taken: &mut HashSet<String>, candidate: impl Fn(usize) -> String) -> String {
    let mut suffix = 1usize;
    loop {
        let name = candidate(suffix);
        if taken.insert(name.clone()) {
            return name;
        }
        suffix += 1;
    }
}

/// The text of a bare column reference, which is the one projection shape this
/// pass leaves alone.
fn bare_column(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => Some(expression_text(expr)),
        _ => None,
    }
}

/// The name a bare column reports, without its qualifier: `t.a` is `a`.
fn last_part(text: &str) -> String {
    text.rsplit('.').next().unwrap_or(text).to_string()
}

/// A name the engine invented for the plan rather than for the client: a hidden
/// storage column, or this pass's own unique alias. Folding one would hide it
/// from `is_hidden_column` (which matches `__sf_` case-sensitively) or lose its
/// display-map entry.
fn is_internal_name(name: &str) -> bool {
    name.starts_with(crate::model::types::HIDDEN_PREFIX) || name.starts_with(INTERNAL_PREFIX)
}

/// The expression as Snowflake reports it in a column name: the text, upper-cased
/// in full.
///
/// Live folds more than identifiers — `SELECT 'hello world'` reports
/// `'HELLO WORLD'`, `select upper('a')` reports `UPPER('A')` and a quoted
/// identifier is reported as `"WEIRD COL"` — so the whole rendering is folded,
/// not just its identifier parts. The whitespace is the parser's re-rendering
/// rather than the source's (`SELECT 1+1` reports `1 + 1`, live reports `1+1`),
/// because the statement the planner sees has been rewritten.
pub(crate) fn expression_text(expr: &Expr) -> String {
    expr.to_string().to_uppercase()
}

/// The same folding for a projection name a rewrite restored from the text the
/// user wrote.
pub(crate) fn folded_name(text: &str) -> String {
    text.to_uppercase()
}
