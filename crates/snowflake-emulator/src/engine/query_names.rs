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
//! folded, as the *client-visible* name: `SELECT v + 1` reports `V + 1` while
//! `SELECT 'hello world'` reports `'hello world'`, a literal keeping its spelling
//! as Snowflake reports it. A bare column reference keeps its column's name
//! (`SELECT t.v` reports `v`).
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
//! A repeated bare column is keyed by the column's own name rather than by its
//! text, so `a` and `t.a` are one projection name: live reports the pair as
//! `A`, `A`.
//!
//! A row source's repeated name is then addressable by nothing:
//! `super::select_rewrite` records the repeats per source and refuses a reference
//! to one (`SELECT q.x FROM (SELECT a AS x, g AS x FROM t) q` is `002028 (42601)
//! ambiguous column name 'X'`), while `*` and `q.*` still report both. Naming a
//! repeated *output* name in the same select list is refused here, in
//! [`ambiguous_reference`].

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, Ident, OrderByKind, Query, Select, SelectItem, SetExpr, Statement, Visit,
    visit_expressions,
};

use crate::error::EmulatorError;
use crate::model::ident::quote;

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

/// Prefix of a client name that belongs to a repeated *bare* column: the result
/// layer recovers the declared display spelling from the plan, which keeps a
/// quoted column's case (`"MiXeD"`, `"a"`), while a view's duplicate check still
/// sees the fallback spelling after the marker is stripped.
pub(crate) const COLUMN_DISPLAY_MARKER: char = '\u{1}';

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
) -> Result<HashMap<String, String>, EmulatorError> {
    let mut names = HashMap::new();
    let mut counter = 0usize;
    match statement {
        Statement::Query(query) => {
            query_body(
                query,
                alias_display,
                &mut names,
                &mut counter,
                Unnamed::Internal,
                true,
            )?;
        }
        Statement::Insert(insert) => {
            if let Some(source) = insert.source.as_mut() {
                query_body(
                    source,
                    alias_display,
                    &mut names,
                    &mut counter,
                    Unnamed::Internal,
                    true,
                )?;
            }
        }
        _ => {}
    }
    Ok(names)
}

/// [`unique_projection_aliases`] for a bare query, which is what `CREATE TABLE
/// … AS` carries.
pub fn unique_query_projection_aliases(
    query: &mut Query,
    alias_display: &HashMap<String, String>,
) -> Result<HashMap<String, String>, EmulatorError> {
    let mut names = HashMap::new();
    let mut counter = 0usize;
    query_body(
        query,
        alias_display,
        &mut names,
        &mut counter,
        Unnamed::Internal,
        true,
    )?;
    Ok(names)
}

/// Name the output columns of a body an outer query resolves before planning,
/// accumulated into a statement's shared `names`.
/// Returns the output names that repeat in the query's leftmost branch, keyed by
/// the spelling a reference would use, so a caller can refuse one.
pub(crate) fn unique_nested_query(
    query: &mut Query,
    aliases: &HashMap<String, String>,
    names: &mut HashMap<String, String>,
    counter: &mut usize,
) -> Result<HashMap<String, String>, EmulatorError> {
    query_body(query, aliases, names, counter, Unnamed::Text, false)
}

/// One query: its body's projection names, then the `ORDER BY` that refers to
/// them.
fn query_body(
    query: &mut Query,
    aliases: &HashMap<String, String>,
    names: &mut HashMap<String, String>,
    counter: &mut usize,
    unnamed: Unnamed,
    fold: bool,
) -> Result<HashMap<String, String>, EmulatorError> {
    let repeated = body(&mut query.body, aliases, names, counter, unnamed, fold)?;
    let order_by = query
        .order_by
        .as_ref()
        .and_then(|order_by| match &order_by.kind {
            OrderByKind::Expressions(expressions) => Some(expressions),
            OrderByKind::All(_) => None,
        });
    if let Some(expressions) = order_by
        && let Some(name) = ambiguous_reference(expressions, &repeated)
    {
        return Err(ambiguous(name));
    }
    Ok(repeated)
}

/// The statement-wide walk: one counter, so a set operation's branches cannot
/// reuse an internal name — the union's output fields *are* its first branch's.
///
/// Returns the output names that repeat in the leftmost branch, which is the one
/// a query-level `ORDER BY` refers to.
fn body(
    expr: &mut SetExpr,
    aliases: &HashMap<String, String>,
    names: &mut HashMap<String, String>,
    counter: &mut usize,
    unnamed: Unnamed,
    fold: bool,
) -> Result<HashMap<String, String>, EmulatorError> {
    match expr {
        SetExpr::Select(select) => {
            unique_projection(select, aliases, names, counter, unnamed, fold)
        }
        // A parenthesised branch keeps its own query clauses, so it is walked for
        // its body rather than planned: `(SELECT 1, 1 ORDER BY 1)`.
        SetExpr::Query(query) => query_body(query, aliases, names, counter, unnamed, fold),
        SetExpr::SetOperation { left, right, .. } => {
            let repeated = body(left, aliases, names, counter, unnamed, fold)?;
            body(right, aliases, names, counter, unnamed, fold)?;
            Ok(repeated)
        }
        _ => Ok(HashMap::new()),
    }
}

/// How an unnamed projection is named in the plan.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unnamed {
    /// `__sfproj_<n>`, with the SQL text as the name the client sees.
    Internal,
    /// The SQL text itself: a derived table, a CTE and a view body are named
    /// before planning because an outer query resolves those names.
    Text,
}

/// Give `select`'s output columns names that are unique within it, recording the
/// name the client should see for every copy that needed a suffix.
///
/// `fold` upper-cases an alias a rewrite restored from the expression text (see
/// [`folded_name`]); a nested body is left alone, because its aliases are
/// lower-cased by `lowercase_quoted_identifiers` and folded back up by
/// [`snowflake_name`] at the wire.
pub(crate) fn unique_projection(
    select: &mut Select,
    aliases: &HashMap<String, String>,
    names: &mut HashMap<String, String>,
    counter: &mut usize,
    unnamed: Unnamed,
    fold: bool,
) -> Result<HashMap<String, String>, EmulatorError> {
    let mut taken: HashSet<String> = HashSet::new();
    // The output names that occur more than once, by their case-folded spelling.
    // Only an alias or a bare column can be referred to by name, so only those
    // are collected.
    let mut seen_names: HashSet<String> = HashSet::new();
    let mut repeated: HashMap<String, String> = HashMap::new();
    // The rendered name of each bare column already seen. A bare column keeps its
    // qualifier, so only a repeated name is known to collide: `a` and `t.a`
    // render differently and are left to the planner.
    let mut columns: HashSet<String> = HashSet::new();
    for item in &mut select.projection {
        if fold
            && let SelectItem::ExprWithAlias { expr, alias } = item
            && !is_internal_name(&alias.value)
            && !matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
            && !aliases.contains_key(&alias.value.to_lowercase())
        {
            alias.value = folded_name(&alias.value);
        }
        match item {
            SelectItem::ExprWithAlias { alias, .. } => {
                let name = alias.value.clone();
                note_name(&name, aliases, &mut seen_names, &mut repeated);
                if taken.insert(name.clone()) {
                    continue;
                }
                let unique = free_name(&mut taken, |suffix| format!("{name}:{suffix}"));
                *alias = quote(&unique);
                names.insert(unique.to_lowercase(), display_of(&name, aliases));
            }
            SelectItem::UnnamedExpr(expr) => {
                if let Some(column) = bare_column(expr) {
                    note_name(&column, aliases, &mut seen_names, &mut repeated);
                    // Keyed by the column's own name: `a` and `t.a` are one column,
                    // and DataFusion names both of them `t.a`, so live reports the
                    // pair as `A`, `A` and so does this.
                    if columns.insert(column.to_lowercase()) {
                        taken.insert(column.to_lowercase());
                        continue;
                    }
                    // A repeated column keeps its qualifier nowhere, so it takes an
                    // internal name: an alias made of its own name would collide
                    // again once the storage spelling is lower-cased. The client
                    // name is not recorded here: the result layer recovers the
                    // declared column's display spelling through the plan, which
                    // keeps a quoted column's case (`"MiXeD"`, not `"MIXED"`).
                    let internal = next_internal(counter, &mut taken);
                    names.insert(
                        internal.to_lowercase(),
                        format!("{COLUMN_DISPLAY_MARKER}{}", display_of(&column, aliases)),
                    );
                    *item = SelectItem::ExprWithAlias {
                        expr: expr.clone(),
                        alias: quote(&internal),
                    };
                    continue;
                }
                let (unique, display) = match unnamed {
                    Unnamed::Internal => {
                        (next_internal(counter, &mut taken), expression_text(expr))
                    }
                    Unnamed::Text => {
                        let text = expression_text(expr);
                        let unique = if taken.insert(text.clone()) {
                            text.clone()
                        } else {
                            free_name(&mut taken, |suffix| format!("{text}:{suffix}"))
                        };
                        (unique, text)
                    }
                };
                names.insert(unique.to_lowercase(), display);
                *item = SelectItem::ExprWithAlias {
                    expr: expr.clone(),
                    alias: quote(&unique),
                };
            }
            // `*` and `t.*` are expanded before this pass, and a wildcard's
            // columns carry their own qualifiers.
            _ => {}
        }
    }
    // A repeated name is legal until something refers to it by name, which
    // Snowflake rejects: `SELECT 1 AS x, 2 AS x ORDER BY x` is `002028 (42601)
    // ambiguous column name 'X'`. `GROUP BY ALL` and `ORDER BY ALL` take
    // positions, so they never appear here as references.
    if !repeated.is_empty() {
        if let GroupByExpr::Expressions(expressions, _) = &select.group_by
            && let Some(name) = ambiguous_reference(expressions, &repeated)
        {
            return Err(ambiguous(name));
        }
        for clause in [select.having.as_ref(), select.qualify.as_ref()]
            .into_iter()
            .flatten()
        {
            if let Some(name) = ambiguous_reference(clause, &repeated) {
                return Err(ambiguous(name));
            }
        }
    }
    Ok(repeated)
}

/// The next `__sfproj_<n>` that `taken` does not already hold, inserted into it.
fn next_internal(counter: &mut usize, taken: &mut HashSet<String>) -> String {
    loop {
        let candidate = format!("{INTERNAL_PREFIX}{}", *counter);
        *counter += 1;
        if taken.insert(candidate.clone()) {
            return candidate;
        }
    }
}

/// Record one output name, keeping the spelling of the first repeat.
fn note_name(
    name: &str,
    aliases: &HashMap<String, String>,
    seen: &mut HashSet<String>,
    repeated: &mut HashMap<String, String>,
) {
    let key = name.to_lowercase();
    if seen.insert(key.clone()) {
        return;
    }
    repeated
        .entry(key)
        .or_insert_with(|| display_of(name, aliases));
}

/// The first bare identifier in `clause` that names a repeated output column.
///
/// A qualified reference (`t.a`) is a column, not an output name, so it is left
/// alone.
fn ambiguous_reference<V: Visit>(clause: &V, repeated: &HashMap<String, String>) -> Option<String> {
    visit_expressions(clause, |expr| match expr {
        Expr::Identifier(ident) => match repeated.get(&ident.value.to_lowercase()) {
            Some(display) => ControlFlow::Break(display.clone()),
            None => ControlFlow::Continue(()),
        },
        _ => ControlFlow::Continue(()),
    })
    .break_value()
}

pub(crate) fn ambiguous(name: String) -> EmulatorError {
    EmulatorError::Compile {
        code: "002028",
        sql_state: "42601",
        message: format!("ambiguous column name '{name}'"),
    }
}

/// The name the client sees for a copy of `name`: the user's own spelling when
/// they wrote one, otherwise the expression text upper-cased whole.
fn display_of(name: &str, aliases: &HashMap<String, String>) -> String {
    aliases
        .get(&name.to_lowercase())
        .cloned()
        .unwrap_or_else(|| folded_name(name))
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

/// The column key of a bare column reference, which is the one projection shape
/// this pass leaves alone. The rendered AST would carry quotes and upper-case
/// the spelling (`"A"` for `"a"`); the plan knows the declared display name.
fn bare_column(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => Some(ident.value.to_lowercase()),
        Expr::CompoundIdentifier(parts) => parts.last().map(|ident| ident.value.to_lowercase()),
        _ => None,
    }
}

/// A name the engine invented for the plan rather than for the client: a hidden
/// storage column, or this pass's own unique alias. Folding one would hide it
/// from `is_hidden_column` (which matches `__sf_` case-sensitively) or lose its
/// display-map entry.
fn is_internal_name(name: &str) -> bool {
    name.starts_with(crate::model::types::HIDDEN_PREFIX) || name.starts_with(INTERNAL_PREFIX)
}

/// The expression as Snowflake reports it in a column name: the whole rendering
/// upper-cased.
///
/// Live folds everything in it — `select upper('a')` reports `UPPER('A')`,
/// `IFF(1=1, 'a', 'b')` reports `IFF(1=1, 'A', 'B')` and `"MiXeD" + 1` reports
/// `"MIXED" + 1` — so literals and quoted identifiers are folded too. Only a
/// *bare* column keeps its own spelling (`SELECT "MiXeD"` reports `MiXeD`), and
/// that is the planner's name for it, not this function's.
///
/// This sees a projection the planner re-rendered; one that came straight from a
/// statement's text keeps the source's own spacing, because
/// [`super::source_text`] names it before any rewrite.
pub(crate) fn expression_text(expr: &Expr) -> String {
    expr.to_string().to_uppercase()
}

/// The same folding for a projection name a rewrite restored from the text the
/// user wrote.
pub(crate) fn folded_name(text: &str) -> String {
    text.to_uppercase()
}
