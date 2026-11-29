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
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, Tokenizer};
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

/// Whether a token is something Snowflake reports exactly as written: a string
/// literal or a quoted identifier.
///
/// The dialect tokenizes a quoted identifier as a `Word` carrying the quote
/// style, not as a `DoubleQuotedString`.
pub fn keeps_its_case(token: &Token) -> bool {
    if let Token::Word(word) = token {
        return word.quote_style.is_some();
    }
    matches!(
        token,
        Token::SingleQuotedString(_)
            | Token::DoubleQuotedString(_)
            | Token::TripleSingleQuotedString(_)
            | Token::TripleDoubleQuotedString(_)
            | Token::DollarQuotedString(_)
            | Token::SingleQuotedByteStringLiteral(_)
            | Token::DoubleQuotedByteStringLiteral(_)
            | Token::TripleSingleQuotedByteStringLiteral(_)
            | Token::TripleDoubleQuotedByteStringLiteral(_)
            | Token::SingleQuotedRawStringLiteral(_)
            | Token::DoubleQuotedRawStringLiteral(_)
            | Token::TripleSingleQuotedRawStringLiteral(_)
            | Token::TripleDoubleQuotedRawStringLiteral(_)
            | Token::NationalStringLiteral(_)
            | Token::QuoteDelimitedStringLiteral(_)
            | Token::NationalQuoteDelimitedStringLiteral(_)
            | Token::EscapedStringLiteral(_)
            | Token::UnicodeStringLiteral(_)
            | Token::HexStringLiteral(_)
    )
}

/// `text` with every character outside a string literal or a quoted identifier
/// upper-cased.
///
/// This is how Snowflake folds a name it derives from SQL text: an unquoted word
/// goes up (`select upper( g )` reports `UPPER( G )`) while a literal and a
/// quoted identifier stay as written — `ARRAY_REPEAT('hello', 2)` reports its own
/// `'hello'` (`sql-reference/functions/array_repeat`) and `\"MiXeD\" + 1` its own
/// `\"MiXeD\"`. One implementation, because a caller that repeats the rule folds
/// a literal somewhere.
pub fn fold_outside_literals(text: &str) -> String {
    // Nothing to protect: no quote of any kind, so the plain fold is the rule.
    // This is the whole-expression fast path, and it keeps a tokenizer pass off
    // every unnamed projection.
    if !text.contains(['\'', '"', '$']) {
        return text.to_uppercase();
    }
    let Ok(tokens) = Tokenizer::new(&SnowflakeDialect {}, text).tokenize_with_location() else {
        // A tokenizer that fails cannot say where a literal starts, and folding
        // its contents is the defect this function exists to prevent. Return the
        // text as it stands: an unfolded name is a cosmetic difference, a folded
        // literal is a wrong one.
        return text.to_string();
    };
    let line_starts = line_starts(text);
    let mut protected = Vec::new();
    for token in &tokens {
        if keeps_its_case(&token.token)
            && let (Some(from), Some(to)) = (
                byte_offset(text, &line_starts, token.span.start),
                byte_offset(text, &line_starts, token.span.end),
            )
        {
            protected.push((from, to));
        }
    }
    fold_ranges(text, &protected, 0, text.len())
}

/// [`fold_outside_literals`] over one slice, with the protected byte ranges the
/// caller already has from its own token pass.
pub fn fold_ranges(text: &str, protected: &[(usize, usize)], from: usize, to: usize) -> String {
    let mut output = String::with_capacity(to - from);
    let mut cursor = from;
    for &(start, end) in protected {
        if end <= cursor || start >= to {
            continue;
        }
        let start = start.max(cursor);
        let end = end.min(to);
        output.push_str(&text[cursor..start].to_uppercase());
        output.push_str(&text[start..end]);
        cursor = end;
    }
    output.push_str(&text[cursor..to].to_uppercase());
    output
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
