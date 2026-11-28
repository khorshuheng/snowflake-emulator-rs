//! Snowflake identifier naming.
//!
//! Snowflake folds unquoted identifiers to upper case and keeps quoted
//! identifiers exactly as written. The emulator stores tables and columns under
//! a lower-cased *key* (so `MixedCase`, `MIXEDCASE`, and `"MixedCase"` all reach
//! the same object) and keeps the Snowflake-visible *display* name alongside it.

use datafusion::sql::sqlparser::ast::{
    Expr, Ident, ObjectName, ObjectNamePart, Query, Select, SelectItem, Statement, Visit, VisitMut,
    Visitor, VisitorMut,
};
use std::collections::HashMap;
use std::ops::ControlFlow;

/// Snowflake-visible form of an identifier: quoted identifiers keep their case,
/// unquoted identifiers are upper-cased.
pub fn display_ident(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_uppercase(),
    }
}

/// Storage key for an identifier: always lower case.
pub fn key_ident(ident: &Ident) -> String {
    ident.value.to_lowercase()
}

pub fn idents(name: &ObjectName) -> Vec<&Ident> {
    name.0.iter().filter_map(ObjectNamePart::as_ident).collect()
}

/// Snowflake-visible form of a possibly qualified name.
pub fn display_object_name(name: &ObjectName) -> String {
    idents(name)
        .into_iter()
        .map(display_ident)
        .collect::<Vec<_>>()
        .join(".")
}

/// Snowflake-visible form of the last part of a qualified name.
pub fn display_object_last(name: &ObjectName) -> String {
    idents(name)
        .last()
        .map(|ident| display_ident(ident))
        .unwrap_or_default()
}

/// Snowflake-visible names of a query's quoted projection aliases, keyed by the
/// lower-cased alias the planned schema carries.
///
/// Snowflake reports a quoted identifier as written and folds an unquoted one to
/// upper case (`SELECT 1 AS "mixed"` → `mixed`, `SELECT 1 AS mixed` → `MIXED`).
/// The emulator keys everything by the lower-cased name and
/// [`lowercase_quoted_identifiers`] drops the quote marker, so the visible alias
/// is captured here — before that pass — and re-applied to the result column.
/// A `UNION`'s column names come from its first branch, so that is the one read.
pub fn alias_display(statement: &Statement) -> HashMap<String, String> {
    let mut collector = AliasDisplay::default();
    let _ = statement.visit(&mut collector);
    collector.0
}

/// [`alias_display`] for a bare query, which is what `CREATE TABLE … AS` carries.
pub fn alias_display_in_query(query: &Query) -> HashMap<String, String> {
    let mut collector = AliasDisplay::default();
    let _ = query.visit(&mut collector);
    collector.0
}

/// Snowflake-visible spelling of every projection alias in a statement.
///
/// Keyed by the *storage* spelling (lower-cased), because that is what the plan
/// and a view's column list carry. A quoted alias keeps its case
/// (`SELECT 1 AS "Mixed Case"` → `Mixed Case`) and an unquoted one is folded
/// (`SELECT 1 AS mixed` → `MIXED`) — [`display_ident`] is the rule. A projection
/// `engine::source_text` named after its own expression is an alias here too, and
/// its spelling is already the one Snowflake reports.
///
/// Every `SELECT` is walked, not just the top one: an alias inside a derived table
/// or a view body is still an output label, and both reach the wire through the
/// outer statement. The caller has to capture this *before* the rewrites, which
/// invent quoted aliases of their own for wildcards and `PIVOT`.
#[derive(Default)]
struct AliasDisplay(HashMap<String, String>);

impl Visitor for AliasDisplay {
    type Break = ();

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        for item in &select.projection {
            if let SelectItem::ExprWithAlias { alias, .. } = item {
                self.0
                    .insert(alias.value.to_lowercase(), display_ident(alias));
            }
        }
        ControlFlow::Continue(())
    }
}

/// Lower-cases quoted identifiers.
///
/// The emulator keys every object by its lower-cased name, while DataFusion only
/// folds *unquoted* identifiers. Without this pass a quoted reference such as
/// `"MixedCase"` would never match the table registered as `mixedcase`.
struct LowercaseQuotedIdentifiers;

fn lower(ident: &mut Ident) {
    if ident.quote_style.is_some() {
        ident.value = ident.value.to_lowercase();
    }
}

impl VisitorMut for LowercaseQuotedIdentifiers {
    type Break = ();

    fn pre_visit_relation(&mut self, relation: &mut ObjectName) -> ControlFlow<()> {
        for part in relation.0.iter_mut() {
            if let ObjectNamePart::Identifier(ident) = part {
                lower(ident);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Identifier(ident) => lower(ident),
            Expr::CompoundIdentifier(idents) => {
                for ident in idents.iter_mut() {
                    lower(ident);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        // The *storage* form of an output name is lower-cased like every other
        // quoted identifier: the plan, a view's column list and the residual
        // references the rewrites generate (`PIVOT` into `"JAN"`, a derived
        // table's `UPPER(g)`) all agree on that spelling. The Snowflake-visible
        // spelling is restored separately, from the alias the *user* wrote
        // (`alias_display`), because only that one is a user-facing label.
        for item in select.projection.iter_mut() {
            if let SelectItem::ExprWithAlias { alias, .. } = item {
                lower(alias);
            }
        }
        ControlFlow::Continue(())
    }
}

pub fn lowercase_quoted_identifiers(statement: &mut Statement) {
    let _ = statement.visit(&mut LowercaseQuotedIdentifiers);
}

pub fn lowercase_quoted_identifiers_in_query(query: &mut Query) {
    let _ = query.visit(&mut LowercaseQuotedIdentifiers);
}

/// Build an identifier that is always safe to render into SQL text.
///
/// Wildcard expansion and other rewrites copy stored column names back into the
/// statement, and stored names can contain characters a bare identifier cannot
/// carry (`Int64(1)`, `order id`).
pub fn quote(name: &str) -> Ident {
    Ident::with_quote('"', name.replace('"', "\"\""))
}
