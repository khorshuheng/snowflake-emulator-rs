//! Snowflake identifier naming.
//!
//! Snowflake folds an unquoted identifier to upper case and keeps a quoted one
//! exactly as written, and it *resolves* by those spellings: `MixedCase` names
//! `MIXEDCASE`, `"MixedCase"` names `MixedCase`, and the two are different
//! objects (`sql-reference/identifiers-syntax`). The emulator uses that same
//! spelling as the storage key, so resolution is an exact match and there is no
//! second "display" name to keep in step — [`resolved_ident`] is both.
//!
//! Everything the planner sees is pre-resolved: [`ResolveIdentifiers`] rewrites
//! every reference to the spelling it resolves under, and the DataFusion session
//! runs with `enable_ident_normalization` off so the planner does not fold it a
//! second time.

use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, Expr, Ident, ObjectName, ObjectNamePart, Query, Select, SelectItem,
    Statement, TableAlias, Visit, VisitMut, Visitor, VisitorMut,
};
use std::collections::HashMap;
use std::ops::ControlFlow;

/// The spelling an identifier is stored and resolved under: a quoted identifier
/// keeps its case, an unquoted one is upper-cased.
pub fn resolved_ident(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_uppercase(),
    }
}

/// The storage key for an identifier: the spelling it resolves under, so
/// `MixedCase` and `"MIXEDCASE"` both key as `MIXEDCASE` while `"MixedCase"` keys
/// as `MixedCase`.
pub fn key_ident(ident: &Ident) -> String {
    resolved_ident(ident)
}

pub fn idents(name: &ObjectName) -> Vec<&Ident> {
    name.0.iter().filter_map(ObjectNamePart::as_ident).collect()
}

/// Snowflake-visible form of a possibly qualified name.
pub fn display_object_name(name: &ObjectName) -> String {
    idents(name)
        .into_iter()
        .map(resolved_ident)
        .collect::<Vec<_>>()
        .join(".")
}

/// Snowflake-visible form of the last part of a qualified name.
pub fn display_object_last(name: &ObjectName) -> String {
    idents(name)
        .last()
        .map(|ident| resolved_ident(ident))
        .unwrap_or_default()
}

/// Snowflake-visible names of a query's quoted projection aliases, keyed by the
/// lower-cased alias the planned schema carries.
///
/// Snowflake reports a quoted identifier as written and folds an unquoted one to
/// upper case (`SELECT 1 AS "mixed"` → `mixed`, `SELECT 1 AS mixed` → `MIXED`).
/// The emulator keys everything by the lower-cased name and
/// [`resolve_identifiers`] drops the quote marker, so the visible alias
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
/// (`SELECT 1 AS mixed` → `MIXED`) — [`resolved_ident`] is the rule. A projection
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
                    .insert(alias.value.to_lowercase(), resolved_ident(alias));
            }
        }
        ControlFlow::Continue(())
    }
}

/// Rewrites every identifier to the spelling it is stored and resolved under:
/// an unquoted identifier is upper-cased, a quoted one is left as written.
///
/// The planner is handed names that are already resolved, and the DataFusion
/// session runs with `enable_ident_normalization` off, so nothing folds a name a
/// second time: `MixedCase` arrives as `MIXEDCASE` and `"MixedCase"` as
/// `MixedCase`, which are two different objects.
struct ResolveIdentifiers;

fn resolve(ident: &mut Ident) {
    if ident.quote_style.is_none() {
        ident.value = ident.value.to_uppercase();
    }
}

fn resolve_object_name(name: &mut ObjectName) {
    for part in name.0.iter_mut() {
        if let ObjectNamePart::Identifier(ident) = part {
            resolve(ident);
        }
    }
}

/// A table alias and the column names it renames: a name declared here and the
/// reference to it are folded together, or `SELECT "Q".i FROM t AS "Q"` would
/// look for a field the alias never declared under that spelling.
fn resolve_table_alias(alias: &mut TableAlias) {
    resolve(&mut alias.name);
    for column in &mut alias.columns {
        resolve(&mut column.name);
    }
}

fn resolve_optional_alias(alias: &mut Option<TableAlias>) {
    if let Some(alias) = alias {
        resolve_table_alias(alias);
    }
}

impl VisitorMut for ResolveIdentifiers {
    type Break = ();

    fn pre_visit_relation(&mut self, relation: &mut ObjectName) -> ControlFlow<()> {
        resolve_object_name(relation);
        ControlFlow::Continue(())
    }

    /// Every table-factor variant declares its alias the same way.
    fn pre_visit_table_factor(
        &mut self,
        factor: &mut datafusion::sql::sqlparser::ast::TableFactor,
    ) -> ControlFlow<()> {
        use datafusion::sql::sqlparser::ast::TableFactor;
        if let TableFactor::Table { alias, .. }
        | TableFactor::Derived { alias, .. }
        | TableFactor::TableFunction { alias, .. }
        | TableFactor::Function { alias, .. }
        | TableFactor::UNNEST { alias, .. }
        | TableFactor::JsonTable { alias, .. }
        | TableFactor::OpenJsonTable { alias, .. }
        | TableFactor::NestedJoin { alias, .. }
        | TableFactor::Pivot { alias, .. }
        | TableFactor::MatchRecognize { alias, .. }
        | TableFactor::Unpivot { alias, .. }
        | TableFactor::XmlTable { alias, .. } = factor
        {
            resolve_optional_alias(alias);
        }
        ControlFlow::Continue(())
    }

    /// A common table expression's name is declared here and referenced in a
    /// relation, which the hook above already folds.
    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        if let Some(with) = &mut query.with {
            for cte in &mut with.cte_tables {
                resolve_table_alias(&mut cte.alias);
            }
        }
        ControlFlow::Continue(())
    }

    /// The two write positions no hook above reaches: an `INSERT`'s column list
    /// is not a relation, and an assignment target is not an expression. They
    /// name columns like any other position does, and the planner matches them
    /// against the lower-cased field names, so `INSERT INTO t ("Trim")` has to
    /// arrive as `"trim"` for the column it names.
    fn pre_visit_statement(&mut self, statement: &mut Statement) -> ControlFlow<()> {
        match statement {
            Statement::Insert(insert) => {
                for name in &mut insert.columns {
                    resolve_object_name(name);
                }
            }
            Statement::Update(update) => {
                for assignment in &mut update.assignments {
                    match &mut assignment.target {
                        AssignmentTarget::ColumnName(name) => resolve_object_name(name),
                        AssignmentTarget::Tuple(names) => {
                            names.iter_mut().for_each(resolve_object_name);
                        }
                    }
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Identifier(ident) => resolve(ident),
            Expr::CompoundIdentifier(idents) => {
                for ident in idents.iter_mut() {
                    resolve(ident);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        // An output name takes the spelling it resolves under too, so the plan,
        // a view's column list and the residual references the rewrites generate
        // (`PIVOT` into `"JAN"`, a derived table's `UPPER(g)`) all agree on it.
        // A name that is not an identifier — one `engine::source_text` or a
        // rewrite made from expression text — keeps what it says.
        for item in select.projection.iter_mut() {
            if let SelectItem::ExprWithAlias { alias, .. } = item {
                resolve(alias);
            }
        }
        ControlFlow::Continue(())
    }
}

pub fn resolve_identifiers(statement: &mut Statement) {
    let _ = statement.visit(&mut ResolveIdentifiers);
}

pub fn resolve_identifiers_in_query(query: &mut Query) {
    let _ = query.visit(&mut ResolveIdentifiers);
}

/// Build an identifier that is always safe to render into SQL text.
///
/// Wildcard expansion and other rewrites copy stored column names back into the
/// statement, and stored names can contain characters a bare identifier cannot
/// carry (`Int64(1)`, `order id`).
///
/// The value is the name as it reads, not its escaped form: `Ident`'s `Display`
/// escapes the quote on the way out, and `quote_style`-carrying `Ident`s are
/// compared by `value` all the way to the client-visible name. Doubling here
/// would double twice — `SELECT "MiXeD" + 1` reported `"MIXED" + 1`, because the
/// escaped value `""MiXeD"" + 1` never matched the plan's `"mixed" + 1` key and
/// the name fell back to [crate::model::types::snowflake_name].
pub fn quote(name: &str) -> Ident {
    Ident::with_quote('"', name)
}
