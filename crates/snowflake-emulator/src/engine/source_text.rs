//! The text the user wrote, for the column names only the source carries.
//!
//! Snowflake names an unaliased projection after the source text of the
//! expression, folded: `SELECT 1+1` reports `1+1` (not `1 + 1`) and `SELECT a`,
//! a newline, `+ 1` reports `A`, newline, `  + 1` — but a string literal or a
//! quoted identifier keeps its case, so `ARRAY_REPEAT('hello', 2)` reports its
//! own `'hello'` and `"MiXeD" + 1` its own `"MiXeD"`. `sqlparser` cannot
//! reproduce that: printing an expression re-renders it, and its `Spanned` has
//! holes — `Expr::Nested(expr) => expr.span()` drops parentheses, and a function's
//! `arguments`/`over` are a documented `todo` in `ast/spans.rs` — so an AST node
//! cannot say where its own text starts or stops.
//!
//! The token stream can, because a token knows exactly where it sits. A `SELECT`'s
//! projection list starts after its modifiers and its items are separated by
//! top-level commas, so each item's text is the slice from its first token to the
//! last one before the item ends. [`name_from_source`] replaces such a projection
//! with an alias of that text, before any rewrite can re-render it; everything
//! downstream — the wildcard expansion, the rewrites' name restoration, the
//! client-visible name — then reads the alias, exactly as it already does for a
//! name the user wrote.

use std::collections::HashMap;

use datafusion::sql::sqlparser::ast::{Expr, Select, SelectItem, Statement, VisitMut, VisitorMut};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};

use crate::model::ident::quote;

/// Alias every unaliased expression projection in `statement` to the source text
/// the user wrote, so no rewrite re-renders it.
///
/// `sql` is the text the statement was parsed from: the spans point into it.
///
/// The text is folded the way Snowflake folds it: an unquoted word is upper-cased
/// (`UPPER( g )` reports `UPPER( G )`), while a string literal and a quoted
/// identifier are reported exactly as written — `ARRAY_REPEAT('hello', 2)` keeps
/// its `'hello'` and `"MiXeD" + 1` keeps its `"MiXeD"`, which is the spelling each
/// one is stored and resolved under.
///
/// Returns whether the *outermost* query had such a projection — the one thing a
/// `CREATE TABLE … AS`/`CREATE VIEW` needs and the AST no longer shows, because
/// it has just been given a name.
pub fn name_from_source(sql: &str, statement: &mut Statement) -> bool {
    let Ok(tokens) = Tokenizer::new(&SnowflakeDialect {}, sql).tokenize_with_location() else {
        // The statement parsed, so this cannot fail in practice; a statement that
        // cannot be tokenized keeps the planner's names rather than losing the
        // error the planner would report.
        return false;
    };
    let line_starts = line_starts(sql);
    // A token's start location is unique, and it is how an AST node — which keeps
    // only locations — is matched back to the token stream.
    let mut indices: HashMap<(u64, u64), usize> = HashMap::new();
    for (index, token) in tokens.iter().enumerate() {
        indices
            .entry((token.span.start.line, token.span.start.column))
            .or_insert(index);
    }
    // The byte ranges the case fold must not touch, in token order.
    let mut protected = Vec::new();
    for token in &tokens {
        if keeps_its_case(&token.token)
            && let (Some(from), Some(to)) = (
                byte_offset(sql, &line_starts, token.span.start),
                byte_offset(sql, &line_starts, token.span.end),
            )
        {
            protected.push((from, to));
        }
    }
    let mut namer = Namer {
        sql,
        tokens: &tokens,
        line_starts: &line_starts,
        protected: &protected,
        indices,
        outermost: outermost_query(statement).and_then(leftmost_select),
        named_outermost: false,
    };
    let _ = statement.visit(&mut namer);
    namer.named_outermost
}

/// The body of the statement's outermost query: the one a `CREATE … AS` stores.
fn outermost_query(statement: &Statement) -> Option<&datafusion::sql::sqlparser::ast::SetExpr> {
    let query = match statement {
        Statement::Query(query) => query.body.as_ref(),
        Statement::Insert(insert) => insert.source.as_ref()?.body.as_ref(),
        Statement::CreateTable(create) => create.query.as_ref()?.body.as_ref(),
        Statement::CreateView(create) => create.query.body.as_ref(),
        _ => return None,
    };
    Some(query)
}

/// The location of the leftmost `SELECT` of a body, which is the one a query-level
/// clause and a stored column list read.
fn leftmost_select(body: &datafusion::sql::sqlparser::ast::SetExpr) -> Option<Location> {
    use datafusion::sql::sqlparser::ast::SetExpr;
    match body {
        SetExpr::Select(select) => Some(select.select_token.0.span.start),
        SetExpr::Query(query) => leftmost_select(&query.body),
        SetExpr::SetOperation { left, .. } => leftmost_select(left),
        _ => None,
    }
}

struct Namer<'a> {
    sql: &'a str,
    tokens: &'a [TokenWithSpan],
    line_starts: &'a [usize],
    /// Byte ranges of the string literals and quoted identifiers, in token order.
    protected: &'a [(usize, usize)],
    indices: HashMap<(u64, u64), usize>,
    /// The `SELECT` token of the statement's outermost query, when it has one.
    outermost: Option<Location>,
    /// Whether that query's list held an unaliased expression.
    named_outermost: bool,
}

impl VisitorMut for Namer<'_> {
    type Break = ();

    fn pre_visit_select(&mut self, select: &mut Select) -> std::ops::ControlFlow<()> {
        let start = select.select_token.0.span.start;
        let Some(index) = self.indices.get(&(start.line, start.column)).copied() else {
            return std::ops::ControlFlow::Continue(());
        };
        let texts = self.segments(self.skip_modifiers(index + 1));
        // A list this cannot read (a shape the tokenizer splits differently) keeps
        // the planner's names rather than a wrong one.
        let Some(texts) = texts.filter(|texts| texts.len() == select.projection.len()) else {
            return std::ops::ControlFlow::Continue(());
        };
        for (item, (from, to)) in select.projection.iter_mut().zip(texts) {
            let SelectItem::UnnamedExpr(expr) = item else {
                continue;
            };
            // A bare column keeps its own name (and its qualifier, which the
            // declared-type lookup and a view's column spelling read).
            if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) || from == to {
                continue;
            }
            *item = SelectItem::ExprWithAlias {
                expr: expr.clone(),
                alias: quote(&self.fold(from, to)),
            };
            if self.outermost == Some(start) {
                self.named_outermost = true;
            }
        }
        std::ops::ControlFlow::Continue(())
    }
}

impl Namer<'_> {
    /// The token that starts the first projection item: whatever sits between
    /// `SELECT` and it — `DISTINCT [ON (…)]`, `ALL`, `TOP <n> [PERCENT] [WITH
    /// TIES]` — is a modifier, not an item.
    fn skip_modifiers(&self, index: usize) -> usize {
        let mut index = index;
        loop {
            let Some(current) = self.significant(index) else {
                return index;
            };
            let word = word_of(&self.tokens[current].token).map(str::to_uppercase);
            match word.as_deref() {
                Some("DISTINCT") => {
                    index = current + 1;
                    if let Some(on) = self.significant(index)
                        && word_is(&self.tokens[on].token, "ON")
                    {
                        index = self.after_group(on + 1);
                    }
                }
                Some("ALL") => index = current + 1,
                Some("TOP") => {
                    index = current + 1;
                    if let Some(quantity) = self.significant(index) {
                        index = if matches!(self.tokens[quantity].token, Token::LParen) {
                            self.after_group(quantity)
                        } else {
                            quantity + 1
                        };
                    }
                    if let Some(percent) = self.significant(index)
                        && word_is(&self.tokens[percent].token, "PERCENT")
                    {
                        index = percent + 1;
                    }
                    if let Some(with) = self.significant(index)
                        && word_is(&self.tokens[with].token, "WITH")
                    {
                        index = with + 1;
                        if let Some(ties) = self.significant(index)
                            && word_is(&self.tokens[ties].token, "TIES")
                        {
                            index = ties + 1;
                        }
                    }
                }
                _ => return index,
            }
        }
    }

    /// The text of each projection item from `index` (the first item's token) to
    /// the end of the list.
    /// Each projection item's byte range in `sql`, from `index` (the first item's
    /// token) to the end of the list.
    fn segments(&self, index: usize) -> Option<Vec<(usize, usize)>> {
        let mut texts = Vec::new();
        let mut index = index;
        loop {
            let current = self.significant(index)?;
            let token = &self.tokens[current];
            if ends_list(&token.token) {
                break;
            }
            let start = token.span.start;
            let (end, stop) = self.scan_item(current)?;
            let from = byte_offset(self.sql, self.line_starts, start)?;
            let to = byte_offset(self.sql, self.line_starts, end)?;
            self.sql.get(from..to)?;
            texts.push((from, to));
            if !self
                .tokens
                .get(stop)
                .is_some_and(|token| matches!(token.token, Token::Comma))
            {
                break;
            }
            index = stop + 1;
        }
        Some(texts)
    }

    /// Where one item ends, and the index of the token that ended it.
    fn scan_item(&self, mut index: usize) -> Option<(Location, usize)> {
        let mut depth = 0i32;
        let mut end: Option<Location> = None;
        let mut previous: Option<&Token> = None;
        while let Some(token) = self.tokens.get(index) {
            let after_period = matches!(previous, Some(Token::Period));
            let after_within = matches!(previous, Some(Token::Word(word))
                if word.value.eq_ignore_ascii_case("WITHIN"));
            match &token.token {
                Token::LParen | Token::LBracket => depth += 1,
                Token::RParen | Token::RBracket => {
                    // The `)` that closes the enclosing query is not this item's.
                    if depth == 0 {
                        break;
                    }
                    depth -= 1;
                }
                Token::Comma | Token::SemiColon if depth == 0 => break,
                // `t.order` is a column, not the `ORDER BY` clause, and the
                // `GROUP` of `WITHIN GROUP` is part of the call.
                Token::Word(word)
                    if depth == 0
                        && !after_period
                        && !after_within
                        && ends_projection(&word.value) =>
                {
                    break;
                }
                Token::Whitespace(_) => {
                    index += 1;
                    continue;
                }
                _ => {}
            }
            end = Some(token.span.end);
            previous = Some(&token.token);
            index += 1;
        }
        Some((end?, index))
    }

    /// `sql[from..to]` with every character outside a string literal or a quoted
    /// identifier upper-cased.
    fn fold(&self, from: usize, to: usize) -> String {
        let mut output = String::with_capacity(to - from);
        let mut cursor = from;
        for &(start, end) in self.protected {
            if end <= cursor || start >= to {
                continue;
            }
            let start = start.max(cursor);
            let end = end.min(to);
            output.push_str(&self.sql[cursor..start].to_uppercase());
            output.push_str(&self.sql[start..end]);
            cursor = end;
        }
        output.push_str(&self.sql[cursor..to].to_uppercase());
        output
    }

    /// The index of the first non-whitespace token at or after `index`.
    fn significant(&self, index: usize) -> Option<usize> {
        self.tokens
            .get(index..)?
            .iter()
            .position(|token| !matches!(token.token, Token::Whitespace(_)))
            .map(|offset| index + offset)
    }

    /// The index just after the balanced group that starts at `open`.
    fn after_group(&self, open: usize) -> usize {
        let mut depth = 0i32;
        let mut index = open;
        while let Some(token) = self.tokens.get(index) {
            match token.token {
                Token::LParen | Token::LBracket => depth += 1,
                Token::RParen | Token::RBracket => {
                    depth -= 1;
                    if depth <= 0 {
                        return index + 1;
                    }
                }
                _ => {}
            }
            index += 1;
        }
        index
    }
}

/// Whether a token is something Snowflake reports exactly as written: a string
/// literal or a quoted identifier.
///
/// The dialect tokenizes a quoted identifier as a `Word` carrying the quote
/// style, not as a `DoubleQuotedString`.
fn keeps_its_case(token: &Token) -> bool {
    // The dialect tokenizes a quoted identifier as a `Word` carrying the quote
    // style, not as a `DoubleQuotedString`.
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

/// The word a token spells, when it is one.
fn word_of(token: &Token) -> Option<&str> {
    match token {
        Token::Word(word) => Some(word.value.as_str()),
        _ => None,
    }
}

fn word_is(token: &Token, expected: &str) -> bool {
    word_of(token).is_some_and(|word| word.eq_ignore_ascii_case(expected))
}

/// Whether a token, at the position of a new projection item, ends the list.
fn ends_list(token: &Token) -> bool {
    match token {
        Token::Word(word) => ends_projection(&word.value),
        Token::RParen | Token::RBracket | Token::SemiColon => true,
        _ => false,
    }
}

/// Words that follow a select list. A qualified name (`t.order`) is excluded by
/// the caller, which knows the previous token.
fn ends_projection(word: &str) -> bool {
    matches!(
        word.to_uppercase().as_str(),
        "FROM"
            | "INTO"
            | "WHERE"
            | "GROUP"
            | "HAVING"
            | "QUALIFY"
            | "WINDOW"
            | "ORDER"
            | "LIMIT"
            | "FETCH"
            | "OFFSET"
            | "UNION"
            | "EXCEPT"
            | "INTERSECT"
            | "MINUS"
    )
}

/// The byte offset of each line's first character; line 1 is `line_starts[0]`.
fn line_starts(sql: &str) -> Vec<usize> {
    let mut starts = vec![0];
    starts.extend(sql.match_indices('\n').map(|(index, _)| index + 1));
    starts
}

/// A `Location` is a 1-based line and a **character** column (the tokenizer counts
/// `char`s, not bytes), so the offset is found by walking that line.
fn byte_offset(sql: &str, line_starts: &[usize], location: Location) -> Option<usize> {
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

#[cfg(test)]
mod tests {
    use super::name_from_source;
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    /// The statement `name_from_source` produced for `sql`.
    fn named(sql: &str) -> String {
        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql).expect("parses");
        let mut statement = statements.remove(0);
        name_from_source(sql, &mut statement);
        statement.to_string()
    }

    #[test]
    fn a_projection_keeps_the_source_spacing() {
        assert!(named("SELECT 1+1").ends_with("AS \"1+1\""));
        assert!(named("SELECT   1   +   1").ends_with("AS \"1   +   1\""));
        // Upper-cased, and the newline the source had is still there.
        assert!(named("SELECT a\n  + 1 FROM t").contains("AS \"A\n  + 1\""));
        // A literal is the user's to spell: Snowflake reports `UPPER('hello')`
        // with the `'hello'` as typed, not folded.
        assert!(named("SELECT 'mixed'").ends_with("AS \"'mixed'\""));
    }

    #[test]
    fn a_clause_keyword_ends_the_item() {
        assert!(named("SELECT UPPER(g) FROM t").ends_with("AS \"UPPER(G)\" FROM t"));
        assert!(named("SELECT COUNT(*) FROM t").ends_with("AS \"COUNT(*)\" FROM t"));
        // A keyword inside the expression belongs to it.
        let extract = named("SELECT EXTRACT(year FROM d) FROM t");
        assert!(extract.contains("AS \"EXTRACT(YEAR FROM D)\""), "{extract}");
    }

    #[test]
    fn a_qualified_keyword_is_a_column() {
        // `t.order` must not read as the `ORDER BY` clause.
        let named = named("SELECT t.order + 1 FROM t ORDERS");
        assert!(named.contains("AS \"T.ORDER + 1\""), "{named}");
    }

    #[test]
    fn a_leading_parenthesis_belongs_to_the_item() {
        assert!(named("SELECT (1+1)").ends_with("AS \"(1+1)\""));
        assert!(named("SELECT (1+1) + 2").ends_with("AS \"(1+1) + 2\""));
        assert!(named("SELECT ((a))").ends_with("AS \"((A))\""));
        let function = named("SELECT UPPER((g)) FROM t");
        assert!(function.contains("AS \"UPPER((G))\""), "{function}");
    }

    #[test]
    fn a_modifier_is_not_an_item() {
        assert!(named("SELECT DISTINCT 1+1").ends_with("AS \"1+1\""));
        assert!(named("SELECT ALL 1+1").ends_with("AS \"1+1\""));
        let top = named("SELECT TOP 5 1+1 FROM t");
        assert!(top.contains("AS \"1+1\""), "{top}");
        let percent = named("SELECT TOP 5 PERCENT 1+1 FROM t");
        assert!(percent.contains("AS \"1+1\""), "{percent}");
        // Two items after a modifier still line up.
        let two = named("SELECT DISTINCT 1+1, 2+2");
        assert!(
            two.contains("AS \"1+1\"") && two.contains("AS \"2+2\""),
            "{two}"
        );
    }

    #[test]
    fn an_alias_and_a_bare_column_are_left_alone() {
        let aliased = named("SELECT 1+1 AS x");
        assert!(aliased.contains("AS x"), "{aliased}");
        assert_eq!(aliased.matches(" AS ").count(), 1, "{aliased}");
        let column = named("SELECT t.a FROM t");
        assert!(!column.contains("AS \""), "{column}");
    }

    #[test]
    fn a_multibyte_prefix_keeps_the_slice_aligned() {
        assert!(named("SELECT 'é',  1+1").contains("AS \"1+1\""));
    }
}
