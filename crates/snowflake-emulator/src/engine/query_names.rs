//! Keep the SQL the user wrote as the output column name.
//!
//! A rewrite that turns `DATE_TRUNC('month', d)` into `sf_dt_date_trunc(…)`
//! would otherwise rename the column after the UDF. The string, aggregate,
//! window, JSON and date/time layers all need the same restore step, so it lives
//! here.
//!
//! # What carries the user's text, and what does not
//!
//! A projection is named after the SQL when
//!
//! * it has an explicit alias — the alias is the name;
//! * a rewrite changed it: [`apply_projection_names`] restores the text it had
//!   before the rewrite (`COUNT_IF(v > 0)` rather than `sf_agg_count_if(…)`);
//! * it contains a window function ([`super::window_rewrite`]), or it sits in a
//!   view body, a CTE or a derived table
//!   (`super::select_rewrite::name_output_columns`). Those two cover every
//!   expression whose name an *outer* query has to know before planning.
//!
//! What does not is a top-level expression no rewrite touches. It reaches the
//! planner without an alias, so DataFusion names the field after the planned
//! expression:
//!
//! | written | reported | Snowflake |
//! |---|---|---|
//! | `SELECT v + 1` | `t.v + Int64(1)` | `V + 1` |
//! | `SELECT CAST(v AS INTEGER)` | `T.V` | `CAST(V AS INTEGER)` — **named**
//!   (see [`name_cast_projections`]) |
//! | `SELECT UPPER(g)` | `UPPER(T.G)` | `UPPER(G)` |
//! | `SELECT PARSE_JSON('{}')` | `parse_json(Utf8("{}"))` | `PARSE_JSON('{}')` |
//!
//! Values and wire types are unaffected — only `cursor.description` and
//! `df.columns` see this — and an explicit alias pins the name. Closing the gap
//! means aliasing *every* unaliased expression rather than only the rewritten
//! ones, which renames every such column, so it is left as a deliberate change
//! rather than a side effect of a bug fix.
//!
//! The one exception is a projection that *is* a cast: two spellings of the same
//! cast plan to one expression name, and DataFusion refuses the projection list
//! ("Projections require unique expression names"). [`name_cast_projections`]
//! names those after their text, which is both the fix and Snowflake's own
//! rule.

use datafusion::sql::sqlparser::ast::{Expr, Ident, SelectItem, SetExpr};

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

/// Name a projection that *is* a cast after the SQL the user wrote.
///
/// DataFusion names an unaliased cast after the planned expression, and two
/// casts that differ only in spelling plan to the same name —
/// `SELECT CAST(TRUE AS VARCHAR), TRUE::VARCHAR` fails with "Projections require
/// unique expression names". Snowflake names each column after its own text, so
/// aliasing the cast is both the fix and the documented behavior.
///
/// Only a top-level cast is named; a cast inside a larger expression keeps
/// DataFusion's name (the rest of that gap is deliberate, see the module doc).
pub fn name_cast_projections(body: &mut SetExpr, originals: &[Option<String>], cursor: &mut usize) {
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
                if !is_top_level_cast(expr) {
                    continue;
                }
                *item = SelectItem::ExprWithAlias {
                    expr: expr.clone(),
                    alias: Ident::with_quote('"', original.clone()),
                };
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            name_cast_projections(left, originals, cursor);
            name_cast_projections(right, originals, cursor);
        }
        _ => {}
    }
}

/// A cast, possibly parenthesised.
fn is_top_level_cast(expr: &Expr) -> bool {
    match expr {
        Expr::Cast { .. } => true,
        Expr::Nested(inner) => is_top_level_cast(inner),
        _ => false,
    }
}

/// Name each rewritten projection after the SQL the user wrote.
///
/// Only an expression the rewrite actually changed gets an alias; untouched
/// projections keep DataFusion's own naming.
pub fn apply_projection_names(
    body: &mut SetExpr,
    originals: &[Option<String>],
    cursor: &mut usize,
) {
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
                if expr.to_string() != *original {
                    *item = SelectItem::ExprWithAlias {
                        expr: expr.clone(),
                        alias: Ident::with_quote('"', original.clone()),
                    };
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            apply_projection_names(left, originals, cursor);
            apply_projection_names(right, originals, cursor);
        }
        _ => {}
    }
}
