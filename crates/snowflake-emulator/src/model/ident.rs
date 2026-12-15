//! Snowflake identifier naming.
//!
//! Snowflake folds unquoted identifiers to upper case and keeps quoted
//! identifiers exactly as written. The emulator stores tables and columns under
//! a lower-cased *key* (so `MixedCase`, `MIXEDCASE`, and `"MixedCase"` all reach
//! the same object) and keeps the Snowflake-visible *display* name alongside it.

use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, Expr, Ident, ObjectName, ObjectNamePart, Query, Select, SelectItem,
    Statement, TableAlias, Visit, VisitMut, Visitor, VisitorMut,
};
use datafusion::sql::sqlparser::tokenizer::Location;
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

/// A qualified name echoed the way Snowflake quotes it back in an error: every
/// part as the statement resolved it — an unquoted part folded to upper case, a
/// quoted one kept verbatim inside its quotes, with any internal quote doubled —
/// and only the parts the statement wrote, so an unqualified reference stays
/// unqualified.
///
/// Measured on a live account: `SELECT * FROM ….mixed` answers
/// `Object 'SNOWFLAKE_LEARNING_DB.SFEMU_CASE_PROBE.MIXED' does not exist or not
/// authorized.`, `…."plain_tbl"` answers `Object '….\"plain_tbl\"'`, and a
/// duplicate `CREATE STAGE …."StgMixed"` answers
/// `Object '….\"StgMixed\"' already exists.`.
pub fn resolved_object_name(name: &ObjectName) -> String {
    idents(name)
        .into_iter()
        .map(|ident| match ident.quote_style {
            Some(quote) => format!(
                "{quote}{}{quote}",
                ident.value.replace(quote, &format!("{quote}{quote}"))
            ),
            None => ident.value.to_uppercase(),
        })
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

fn lower_object_name(name: &mut ObjectName) {
    for part in name.0.iter_mut() {
        if let ObjectNamePart::Identifier(ident) = part {
            lower(ident);
        }
    }
}

/// A table alias and the column names it renames: a name declared here and the
/// reference to it are folded together, or `SELECT "Q".i FROM t AS "Q"` would
/// look for a field the alias never declared under that spelling.
fn lower_table_alias(alias: &mut TableAlias) {
    lower(&mut alias.name);
    for column in &mut alias.columns {
        lower(&mut column.name);
    }
}

fn lower_optional_alias(alias: &mut Option<TableAlias>) {
    if let Some(alias) = alias {
        lower_table_alias(alias);
    }
}

impl VisitorMut for LowercaseQuotedIdentifiers {
    type Break = ();

    fn pre_visit_relation(&mut self, relation: &mut ObjectName) -> ControlFlow<()> {
        lower_object_name(relation);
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
            lower_optional_alias(alias);
        }
        ControlFlow::Continue(())
    }

    /// A common table expression's name is declared here and referenced in a
    /// relation, which the hook above already folds.
    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        if let Some(with) = &mut query.with {
            for cte in &mut with.cte_tables {
                lower_table_alias(&mut cte.alias);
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
                    lower_object_name(name);
                }
            }
            Statement::Update(update) => {
                for assignment in &mut update.assignments {
                    match &mut assignment.target {
                        AssignmentTarget::ColumnName(name) => lower_object_name(name),
                        AssignmentTarget::Tuple(names) => {
                            names.iter_mut().for_each(lower_object_name);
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

/// The byte offset of each line's first character; line 1 is `line_starts[0]`.
pub(crate) fn line_starts(sql: &str) -> Vec<usize> {
    let mut starts = vec![0];
    starts.extend(sql.match_indices('\n').map(|(index, _)| index + 1));
    starts
}

/// A `Location` is a 1-based line and a **character** column (the tokenizer counts
/// `char`s, not bytes), so the offset is found by walking that line.
pub(crate) fn byte_offset(sql: &str, line_starts: &[usize], location: Location) -> Option<usize> {
    let line = usize::try_from(location.line).ok()?;
    if line == 0 {
        return None;
    }
    let line_start = *line_starts.get(line - 1)?;
    let column = usize::try_from(location.column).ok()?.checked_sub(1)?;
    let rest = sql.get(line_start..)?;
    let within = rest
        .char_indices()
        .nth(column)
        .map(|(index, _)| index)
        .unwrap_or(rest.len());
    Some(line_start + within)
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

/// Whether a name can be written as an unquoted identifier: a leading letter or
/// underscore, then letters, digits, `_` or `$` — the shape Snowflake accepts
/// without quotes (`sql-reference/identifiers-syntax`).
pub fn is_bare_identifier(name: &str) -> bool {
    let mut characters = name.chars();
    let Some(first) = characters.next() else {
        return false;
    };
    (first.is_alphabetic() || first == '_')
        && characters
            .all(|character| character.is_alphanumeric() || character == '_' || character == '$')
}

/// An identifier spelled the way a user writes it: bare when the name is one
/// ([`is_bare_identifier`]), quoted when it is not.
///
/// A name copied out of the catalog is quoted, because a stored name can carry
/// characters a bare identifier cannot (`Int64(1)`, `order id`); one the user
/// would write bare is left bare, so a reference the engine adds itself reads as
/// the user's own reference does — a repeated one keeps the column's own display
/// name rather than a quoted spelling of it.
pub fn bare(name: &str) -> Ident {
    if is_bare_identifier(name) {
        Ident::new(name)
    } else {
        quote(name)
    }
}

/// A name quoted as a double-quoted SQL identifier, every quote doubled.
///
/// `Ident`'s `Display` leaves one quote of an adjacent pair single
/// (`EscapeQuotedString` takes the pair for an escape that is already there), so
/// generated SQL names a column or object through this helper instead of
/// `quote(name).to_string()`. An identifier decodes no backslash escapes, so
/// doubling the quotes is the whole rule.
pub fn quoted_sql(name: &str) -> String {
    let mut sql = String::with_capacity(name.len() + 2);
    sql.push('"');
    for character in name.chars() {
        if character == '"' {
            sql.push('"');
        }
        sql.push(character);
    }
    sql.push('"');
    sql
}

/// An AST identifier rendered as SQL text.
///
/// A double-quoted identifier goes through [`quoted_sql`] so a name holding two
/// adjacent quotes keeps both; every other shape is the formatter's own text.
pub fn ident_sql(ident: &Ident) -> String {
    match ident.quote_style {
        Some('"') => quoted_sql(&ident.value),
        _ => ident.to_string(),
    }
}

/// A qualified object name rendered into generated SQL.
///
/// Every part is quoted, so a storage key — which can carry characters a bare
/// identifier cannot, `~` in a collision key for one — survives the round trip.
pub fn qualified_sql(parts: &[&str]) -> String {
    parts
        .iter()
        .map(|part| quoted_sql(part))
        .collect::<Vec<_>>()
        .join(".")
}
