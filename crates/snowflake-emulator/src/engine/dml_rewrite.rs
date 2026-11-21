//! Rewrites for the DML statements `sqlparser` cannot express, plus the guard
//! that keeps a `DELETE` predicate from being dropped.
//!
//! Three Snowflake statements need this layer:
//!
//! * `INSERT OVERWRITE INTO t … DELETING WHERE (…) …` — the clause has no AST
//!   field, so the statement is split into the `DELETE` and `INSERT` that give
//!   the documented semantics.
//! * `INSERT [OVERWRITE] {ALL|FIRST} [WHEN … THEN] INTO …` — parsed with the
//!   `Parser` token API because the AST fields for it are never populated.
//! * `DELETE … WHERE <subquery>` — DataFusion plans the predicate as a join and
//!   then calls the table provider with *no* filters, which deletes every row.
//!
//! The conditional-overwrite statement is not transactional here: Snowflake
//! commits the deletion and the insertion together, while the emulator runs two
//! statements. See `docs/dml.md`.

use datafusion::sql::sqlparser::ast::{
    Delete, Expr, FromTable, Ident, ObjectName, Query, Select, SelectItem, SetExpr, Statement,
    TableAlias, TableFactor, Value,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::Token;

use crate::error::EmulatorError;

/// Which statement produced the rewritten list, so the caller knows how to fold
/// the individual results.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitKind {
    /// A `DELETE` followed by an `INSERT`; the `INSERT` count is the answer.
    ConditionalOverwrite,
    /// Several `INSERT`s; the counts are summed.
    MultiTableInsert,
}

#[derive(Debug)]
pub struct Split {
    pub kind: SplitKind,
    pub statements: Vec<Statement>,
}

/// Rewrite a statement text that `sqlparser` cannot parse on its own.
///
/// Returns `None` when the text is an ordinary statement, which the caller then
/// parses as usual.
pub fn split(sql: &str) -> Result<Option<Split>, EmulatorError> {
    match leading_keywords(sql, 1)?.first().map(String::as_str) {
        Some("INSERT") => {}
        _ => return Ok(None),
    }
    if is_multi_table_insert(sql)? {
        return split_multi_table_insert(sql);
    }
    split_conditional_overwrite(sql)
}

/// Split a request into its statements, keeping each statement's text.
///
/// The rewrites below parse with the token API, which stops at the end of the
/// statement it recognises; handing them a whole multi-statement request would
/// silently drop the statements after it. A `;` inside a literal, a quoted
/// identifier, a dollar-quoted string or a comment does not split.
pub fn statement_texts(sql: &str) -> Vec<String> {
    let characters = sql.chars().collect::<Vec<_>>();
    let mut pieces = Vec::new();
    let mut current = String::new();
    let mut index = 0;
    let mut quote: Option<char> = None;
    let mut dollar: Option<String> = None;
    let mut line_comment = false;
    let mut block_comment = false;
    let push = |current: &mut String, pieces: &mut Vec<String>| {
        let piece = current.trim();
        if !piece.is_empty() {
            pieces.push(piece.to_string());
        }
        current.clear();
    };
    while index < characters.len() {
        let character = characters[index];
        if line_comment {
            current.push(character);
            if character == '\n' {
                line_comment = false;
            }
            index += 1;
            continue;
        }
        if block_comment {
            current.push(character);
            if character == '*' && characters.get(index + 1) == Some(&'/') {
                current.push('/');
                index += 2;
                block_comment = false;
            } else {
                index += 1;
            }
            continue;
        }
        if let Some(open) = quote {
            current.push(character);
            if character == open {
                if characters.get(index + 1) == Some(&open) {
                    current.push(open);
                    index += 2;
                    continue;
                }
                quote = None;
            }
            index += 1;
            continue;
        }
        if let Some(tag) = &dollar {
            if character == '$' {
                let rest = characters[index..].iter().collect::<String>();
                if rest.starts_with(tag.as_str()) {
                    current.push_str(tag);
                    index += tag.chars().count();
                    dollar = None;
                    continue;
                }
            }
            current.push(character);
            index += 1;
            continue;
        }
        match character {
            '\'' | '"' => {
                quote = Some(character);
                current.push(character);
                index += 1;
            }
            '-' if characters.get(index + 1) == Some(&'-') => {
                line_comment = true;
                current.push(character);
                index += 1;
            }
            '/' if characters.get(index + 1) == Some(&'*') => {
                block_comment = true;
                current.push(character);
                index += 1;
            }
            '$' => match dollar_tag(&characters, index) {
                Some(tag) => {
                    current.push_str(&tag);
                    index += tag.chars().count();
                    dollar = Some(tag);
                }
                None => {
                    current.push(character);
                    index += 1;
                }
            },
            ';' => {
                push(&mut current, &mut pieces);
                index += 1;
            }
            _ => {
                current.push(character);
                index += 1;
            }
        }
    }
    push(&mut current, &mut pieces);
    pieces
}

/// The `$tag$` opener of a dollar-quoted string that starts at `start`.
fn dollar_tag(characters: &[char], start: usize) -> Option<String> {
    if characters.get(start) != Some(&'$') {
        return None;
    }
    let mut index = start + 1;
    while let Some(character) = characters.get(index) {
        if *character == '$' {
            return Some(characters[start..=index].iter().collect());
        }
        if !(character.is_ascii_alphanumeric() || *character == '_') {
            return None;
        }
        index += 1;
    }
    None
}

/// A rewrite has to consume the whole statement; anything left over means the
/// caller handed it a request it does not understand.
fn expect_end(parser: &Parser) -> Result<(), EmulatorError> {
    match &parser.peek_token_ref().token {
        Token::EOF | Token::Whitespace(_) => Ok(()),
        token => Err(EmulatorError::Sql(format!(
            "unexpected input after the statement: {token}"
        ))),
    }
}

/// `INSERT [OVERWRITE] {ALL|FIRST}` starts a multi-table insert.
fn is_multi_table_insert(sql: &str) -> Result<bool, EmulatorError> {
    let mut words = leading_keywords(sql, 3)?;
    if words.first().map(String::as_str) != Some("INSERT") {
        return Ok(false);
    }
    words.remove(0);
    if words.first().map(String::as_str) == Some("OVERWRITE") {
        words.remove(0);
    }
    Ok(matches!(
        words.first().map(String::as_str),
        Some("ALL") | Some("FIRST")
    ))
}

/// The first `count` keywords of a statement, upper-cased, skipping whitespace
/// and comments.
fn leading_keywords(sql: &str, count: usize) -> Result<Vec<String>, EmulatorError> {
    let mut parser = Parser::new(&SnowflakeDialect {})
        .try_with_sql(sql)
        .map_err(EmulatorError::Parser)?;
    let mut words = Vec::new();
    while words.len() < count {
        match &parser.peek_token_ref().token {
            Token::Word(word) => {
                words.push(word.value.to_uppercase());
                parser.next_token();
            }
            Token::Whitespace(_) => {
                parser.next_token();
            }
            Token::EOF => break,
            _ => {
                // `INSERT (…)` or a parenthesised source: not a keyword position.
                parser.next_token();
                break;
            }
        }
    }
    Ok(words)
}

/// Parse `INSERT OVERWRITE INTO t [AS a] [USING (q) AS d] DELETING WHERE (p)
/// [(cols)] <source>` into the `DELETE` + `INSERT` pair that has the documented
/// semantics.
///
/// `USING` is not a temporary table here: every reference to its alias is
/// replaced by the query itself as a derived table, so both statements see it
/// without touching the session.
fn split_conditional_overwrite(sql: &str) -> Result<Option<Split>, EmulatorError> {
    let dialect = SnowflakeDialect {};
    let mut parser = Parser::new(&dialect)
        .try_with_sql(sql)
        .map_err(EmulatorError::Parser)?;
    let _ = parser.parse_keyword(Keyword::INSERT);
    if !parser.parse_keyword(Keyword::OVERWRITE) {
        return Ok(None);
    }
    if !parser.parse_keyword(Keyword::INTO) {
        return Ok(None);
    }
    let target = parser
        .parse_object_name(true)
        .map_err(EmulatorError::Parser)?;
    let alias = if parser.parse_keyword(Keyword::AS) {
        Some(parser.parse_identifier().map_err(EmulatorError::Parser)?)
    } else {
        None
    };
    let using = if parser.parse_keyword(Keyword::USING) {
        parser
            .expect_token(&Token::LParen)
            .map_err(EmulatorError::Parser)?;
        let query = parser.parse_query().map_err(EmulatorError::Parser)?;
        parser
            .expect_token(&Token::RParen)
            .map_err(EmulatorError::Parser)?;
        let _ = parser.parse_keyword(Keyword::AS);
        let delta = parser.parse_identifier().map_err(EmulatorError::Parser)?;
        // The USING query may not reference its own alias: inlining it would
        // expand the query into itself. Snowflake refuses the same statement
        // ("The USING query can't reference the target alias").
        let mut relations = Vec::new();
        let _ = datafusion::sql::sqlparser::ast::visit_relations(&query, |name| {
            relations.push(last_ident(name));
            std::ops::ControlFlow::<()>::Continue(())
        });
        if relations
            .iter()
            .any(|relation| relation.eq_ignore_ascii_case(&delta.value))
        {
            return Err(EmulatorError::Unsupported(format!(
                "the USING query cannot reference its own alias '{}'",
                delta.value
            )));
        }
        Some((query, delta))
    } else {
        None
    };
    if !peek_word(&parser, "DELETING")? {
        // A plain `INSERT OVERWRITE`; the normal parser handles it.
        return Ok(None);
    }
    parser.next_token();
    parser
        .expect_keyword(Keyword::WHERE)
        .map_err(EmulatorError::Parser)?;
    parser
        .expect_token(&Token::LParen)
        .map_err(EmulatorError::Parser)?;
    let mut predicate = parser.parse_expr().map_err(EmulatorError::Parser)?;
    parser
        .expect_token(&Token::RParen)
        .map_err(EmulatorError::Parser)?;
    let columns = if matches!(parser.peek_token_ref().token, Token::LParen) {
        parser
            .parse_parenthesized_column_list(
                datafusion::sql::sqlparser::parser::IsOptional::Mandatory,
                false,
            )
            .map_err(EmulatorError::Parser)?
    } else {
        Vec::new()
    };
    let source = parser.parse_query().map_err(EmulatorError::Parser)?;
    expect_end(&parser)?;

    // The target alias is only a spelling in the predicate: DataFusion cannot
    // resolve a `DELETE` alias, so qualify with the table name instead.
    if let Some(alias) = &alias {
        replace_qualifier(&mut predicate, &alias.value, &last_ident(&target));
    }
    if let Some((query, delta)) = &using {
        inline_relation(&mut predicate, &delta.value, query)?;
    }

    let predicate_text = predicate.to_string();
    let delete = parse_one(&format!("DELETE FROM {} WHERE ({predicate_text})", target))?;
    let mut insert = parse_one(&format!(
        "INSERT INTO {}{} {}",
        target,
        column_list(&columns),
        source
    ))?;
    if let Some((query, delta)) = &using
        && let Statement::Insert(insert) = &mut insert
        && let Some(source) = insert.source.as_mut()
    {
        inline_relation_in_query(source, &delta.value, query)?;
    }
    Ok(Some(Split {
        kind: SplitKind::ConditionalOverwrite,
        statements: vec![delete, insert],
    }))
}

/// Parse `INSERT [OVERWRITE] {ALL|FIRST} <clauses> <subquery>` into one `INSERT`
/// per `INTO` clause.
fn split_multi_table_insert(sql: &str) -> Result<Option<Split>, EmulatorError> {
    let dialect = SnowflakeDialect {};
    let mut parser = Parser::new(&dialect)
        .try_with_sql(sql)
        .map_err(EmulatorError::Parser)?;
    let _ = parser.parse_keyword(Keyword::INSERT);
    let overwrite = parser.parse_keyword(Keyword::OVERWRITE);
    let first = if parser.parse_keyword(Keyword::FIRST) {
        true
    } else if parser.parse_keyword(Keyword::ALL) {
        false
    } else {
        return Ok(None);
    };

    #[derive(Debug)]
    enum Guard {
        Always,
        When(Box<Expr>),
        Else,
    }
    impl Guard {
        fn condition(&self) -> Option<&Expr> {
            match self {
                Guard::When(condition) => Some(condition),
                _ => None,
            }
        }
    }
    struct Branch {
        guard: Guard,
        into: Vec<IntoClause>,
    }
    struct IntoClause {
        target: ObjectName,
        columns: Vec<Ident>,
        values: Option<Vec<Expr>>,
    }

    let mut branches: Vec<Branch> = Vec::new();
    loop {
        if parser.parse_keyword(Keyword::WHEN) {
            let condition = parser.parse_expr().map_err(EmulatorError::Parser)?;
            parser
                .expect_keyword(Keyword::THEN)
                .map_err(EmulatorError::Parser)?;
            branches.push(Branch {
                guard: Guard::When(Box::new(condition)),
                into: Vec::new(),
            });
        } else if parser.parse_keyword(Keyword::ELSE) {
            branches.push(Branch {
                guard: Guard::Else,
                into: Vec::new(),
            });
        } else if parser.parse_keyword(Keyword::INTO) {
            let target = parser
                .parse_object_name(true)
                .map_err(EmulatorError::Parser)?;
            let columns = if matches!(parser.peek_token_ref().token, Token::LParen) {
                parser
                    .parse_parenthesized_column_list(
                        datafusion::sql::sqlparser::parser::IsOptional::Mandatory,
                        false,
                    )
                    .map_err(EmulatorError::Parser)?
            } else {
                Vec::new()
            };
            let values = if parser.parse_keyword(Keyword::VALUES) {
                parser
                    .expect_token(&Token::LParen)
                    .map_err(EmulatorError::Parser)?;
                let values = parser
                    .parse_comma_separated(|parser| parser.parse_expr())
                    .map_err(EmulatorError::Parser)?;
                parser
                    .expect_token(&Token::RParen)
                    .map_err(EmulatorError::Parser)?;
                Some(values)
            } else {
                None
            };
            if branches.is_empty() {
                branches.push(Branch {
                    guard: Guard::Always,
                    into: Vec::new(),
                });
            }
            branches
                .last_mut()
                .expect("a branch was just pushed")
                .into
                .push(IntoClause {
                    target,
                    columns,
                    values,
                });
        } else {
            break;
        }
    }
    let source = parser.parse_query().map_err(EmulatorError::Parser)?;
    expect_end(&parser)?;
    if branches.iter().all(|branch| branch.into.is_empty()) {
        return Err(EmulatorError::Sql(
            "multi-table INSERT has no INTO clause".to_string(),
        ));
    }

    // The insertion subquery has to name its projections: an `INTO` clause maps
    // source columns by name (`VALUES (n2, n1)`) and by position (`$1`), and
    // Snowflake's default alias for an expression is the expression text.
    let mut named_source = source.clone();
    alias_source_projections(&mut named_source);
    let source_sql = named_source.to_string();

    let mut statements = Vec::new();
    if overwrite {
        let mut truncated: Vec<String> = Vec::new();
        for branch in &branches {
            for into in &branch.into {
                let key = into.target.to_string().to_uppercase();
                if truncated.contains(&key) {
                    continue;
                }
                truncated.push(key);
                statements.push(parse_one(&format!("TRUNCATE TABLE {}", into.target))?);
            }
        }
    }
    let when_conditions = branches
        .iter()
        .filter_map(|branch| branch.guard.condition().cloned())
        .collect::<Vec<_>>();
    let mut preceding: Vec<Expr> = Vec::new();
    for branch in &branches {
        let filter = match &branch.guard {
            Guard::Always => None,
            Guard::When(condition) => {
                let mut parts = vec![(**condition).clone()];
                if first {
                    parts.extend(preceding.iter().cloned().map(negated));
                }
                Some(conjunction(parts))
            }
            Guard::Else => Some(conjunction(
                when_conditions.iter().cloned().map(negated).collect(),
            )),
        };
        for into in &branch.into {
            let projection = match &into.values {
                Some(values) => values
                    .iter()
                    .map(|value| positional_alias(value, &named_source))
                    .collect::<Vec<_>>()
                    .join(", "),
                None => "*".to_string(),
            };
            let where_clause = match &filter {
                Some(filter) => format!(" WHERE {filter}"),
                None => String::new(),
            };
            let sql = format!(
                "INSERT INTO {}{} SELECT {projection} FROM ({source_sql}) AS __sf_multi_insert{where_clause}",
                into.target,
                column_list(&into.columns),
            );
            statements.push(parse_one(&sql)?);
        }
        if let Some(condition) = branch.guard.condition() {
            preceding.push(condition.clone());
        }
    }
    Ok(Some(Split {
        kind: SplitKind::MultiTableInsert,
        statements,
    }))
}

fn negated(expr: Expr) -> Expr {
    Expr::UnaryOp {
        op: datafusion::sql::sqlparser::ast::UnaryOperator::Not,
        expr: Box::new(expr),
    }
}

fn conjunction(parts: Vec<Expr>) -> Expr {
    parts
        .into_iter()
        .reduce(|left, right| Expr::BinaryOp {
            left: Box::new(left),
            op: datafusion::sql::sqlparser::ast::BinaryOperator::And,
            right: Box::new(right),
        })
        .unwrap_or(Expr::Value(Value::Boolean(true).into()))
}

/// Give every unnamed projection in the source query its Snowflake default
/// alias so `INTO … VALUES (…)` can refer to it.
fn alias_source_projections(query: &mut Query) {
    let SetExpr::Select(select) = query.body.as_mut() else {
        return;
    };
    if select.projection.len() == 1 && matches!(select.projection[0], SelectItem::Wildcard(_)) {
        return;
    }
    for item in &mut select.projection {
        let SelectItem::UnnamedExpr(expr) = item else {
            continue;
        };
        let alias = Expr::to_string(expr);
        *item = SelectItem::ExprWithAlias {
            expr: expr.clone(),
            alias: Ident::with_quote('"', alias),
        };
    }
}

/// Resolve Snowflake's positional source alias, `$1` … `$n`.
fn positional_alias(expr: &Expr, source: &Query) -> String {
    let Expr::Value(value) = expr else {
        return expr.to_string();
    };
    let Value::Placeholder(name) = &value.value else {
        return expr.to_string();
    };
    let Some(position) = name.strip_prefix('$').and_then(|n| n.parse::<usize>().ok()) else {
        return expr.to_string();
    };
    let Some(Select { projection, .. }) = select_of(source) else {
        return expr.to_string();
    };
    let Some(SelectItem::ExprWithAlias { alias, .. }) = projection.get(position.wrapping_sub(1))
    else {
        return expr.to_string();
    };
    Ident::with_quote(alias.quote_style.unwrap_or('"'), &alias.value).to_string()
}

fn select_of(query: &Query) -> Option<&Select> {
    match &*query.body {
        SetExpr::Select(select) => Some(select),
        _ => None,
    }
}

fn peek_word(parser: &Parser, word: &str) -> Result<bool, EmulatorError> {
    Ok(matches!(
        &parser.peek_token_ref().token,
        Token::Word(token) if token.value.eq_ignore_ascii_case(word)
    ))
}

fn last_ident(name: &ObjectName) -> String {
    name.0
        .iter()
        .filter_map(|part| part.as_ident().map(|ident| ident.value.clone()))
        .next_back()
        .unwrap_or_default()
}

fn column_list(columns: &[Ident]) -> String {
    if columns.is_empty() {
        return String::new();
    }
    format!(
        " ({})",
        columns
            .iter()
            .map(|column| column.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    )
}

fn parse_one(sql: &str) -> Result<Statement, EmulatorError> {
    let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql)?;
    if statements.len() != 1 {
        return Err(EmulatorError::Sql(format!(
            "internal rewrite produced {sql}"
        )));
    }
    Ok(statements.remove(0))
}

/// Rewrite `alias.column` to `table.column` everywhere in an expression.
fn replace_qualifier(expr: &mut Expr, alias: &str, table: &str) {
    use datafusion::sql::sqlparser::ast::{VisitMut, VisitorMut};
    struct Rewriter<'a> {
        alias: &'a str,
        table: &'a str,
    }
    impl VisitorMut for Rewriter<'_> {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> std::ops::ControlFlow<()> {
            if let Expr::CompoundIdentifier(parts) = expr
                && parts.len() >= 2
                && parts[0].value.eq_ignore_ascii_case(self.alias)
            {
                parts[0] = Ident::new(self.table);
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    let mut visitor = Rewriter { alias, table };
    let _ = expr.visit(&mut visitor);
}

/// One replacement's worth of nesting. A self-referential `USING` query is
/// rejected before this runs, so the budget is a backstop: without it a query
/// that reaches itself through an alias chain would expand until memory runs out
/// (which terminated the process once).
const INLINE_BUDGET: usize = 64;

/// Replace every table reference to `alias` with `query` itself, keeping the
/// alias so qualified columns still resolve.
fn inline_relation(expr: &mut Expr, alias: &str, query: &Query) -> Result<(), EmulatorError> {
    use datafusion::sql::sqlparser::ast::{VisitMut, VisitorMut};
    struct Rewriter<'a> {
        alias: &'a str,
        query: &'a Query,
        budget: usize,
    }
    impl Rewriter<'_> {
        fn rewrite(&mut self, factor: &mut TableFactor) -> std::ops::ControlFlow<()> {
            if let TableFactor::Table { name, .. } = factor
                && name.0.len() == 1
                && name
                    .0
                    .first()
                    .and_then(|part| part.as_ident())
                    .is_some_and(|ident| ident.value.eq_ignore_ascii_case(self.alias))
            {
                if self.budget == 0 {
                    return std::ops::ControlFlow::Break(());
                }
                self.budget -= 1;
                *factor = TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(self.query.clone()),
                    alias: Some(TableAlias {
                        explicit: true,
                        name: Ident::new(self.alias),
                        columns: Vec::new(),
                        at: None,
                    }),
                    sample: None,
                };
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    impl VisitorMut for Rewriter<'_> {
        type Break = ();
        fn pre_visit_table_factor(
            &mut self,
            factor: &mut TableFactor,
        ) -> std::ops::ControlFlow<()> {
            self.rewrite(factor)
        }
    }
    let mut visitor = Rewriter {
        alias,
        query,
        budget: INLINE_BUDGET,
    };
    let _ = expr.visit(&mut visitor);
    if visitor.budget == 0 {
        return Err(EmulatorError::Unsupported(format!(
            "the USING relation '{alias}' expands more than {INLINE_BUDGET} times"
        )));
    }
    Ok(())
}

fn inline_relation_in_query(
    query: &mut Query,
    alias: &str,
    using: &Query,
) -> Result<(), EmulatorError> {
    use datafusion::sql::sqlparser::ast::{VisitMut, VisitorMut};
    struct Rewriter<'a> {
        alias: &'a str,
        query: &'a Query,
        budget: usize,
    }
    impl VisitorMut for Rewriter<'_> {
        type Break = ();
        fn pre_visit_table_factor(
            &mut self,
            factor: &mut TableFactor,
        ) -> std::ops::ControlFlow<()> {
            if let TableFactor::Table { name, .. } = factor
                && name.0.len() == 1
                && name
                    .0
                    .first()
                    .and_then(|part| part.as_ident())
                    .is_some_and(|ident| ident.value.eq_ignore_ascii_case(self.alias))
            {
                if self.budget == 0 {
                    return std::ops::ControlFlow::Break(());
                }
                self.budget -= 1;
                *factor = TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(self.query.clone()),
                    alias: Some(TableAlias {
                        explicit: true,
                        name: Ident::new(self.alias),
                        columns: Vec::new(),
                        at: None,
                    }),
                    sample: None,
                };
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    let mut visitor = Rewriter {
        alias,
        query: using,
        budget: INLINE_BUDGET,
    };
    let _ = query.visit(&mut visitor);
    if visitor.budget == 0 {
        return Err(EmulatorError::Unsupported(format!(
            "the USING relation '{alias}' expands more than {INLINE_BUDGET} times"
        )));
    }
    Ok(())
}

/// Reject a `DELETE` whose predicate would be turned into a join by DataFusion.
///
/// The table provider's `delete_from` only receives the filters DataFusion could
/// push down; a subquery predicate becomes a join above the scan, so the
/// provider is handed *no* filter and deletes every row. Folding an
/// `IN (SELECT …)` into a literal list keeps that predicate pushable; anything
/// else is refused rather than silently truncating the table.
pub async fn guard_delete_predicate(
    engine: &crate::engine::Engine,
    session: &mut crate::engine::session::Session,
    request: &crate::engine::ExecuteRequest<'_>,
    delete: &mut Delete,
) -> Result<(), EmulatorError> {
    let Some(selection) = delete.selection.as_mut() else {
        return Ok(());
    };
    fold_in_subqueries(engine, session, request, selection).await?;
    if contains_subquery(selection) {
        return Err(EmulatorError::Unsupported(
            "DELETE with a subquery in WHERE is not supported yet; the filter cannot be \
             pushed to the storage layer, so it would remove every row"
                .to_string(),
        ));
    }
    Ok(())
}

/// What a `DELETE` predicate amounts to.
///
/// DataFusion calls the table provider's `delete_from` with the filters it could
/// push into the scan. A predicate it can fold to a boolean constant leaves *no*
/// filter, and the provider then deletes every row — `DELETE … WHERE 1 = 0`
/// removed the whole table before this check existed. The match count is
/// therefore evaluated here, and the statement is reduced to one of three cases
/// the provider cannot get wrong.
pub enum DeleteKind {
    /// The predicate matches no row.
    Nothing,
    /// The predicate matches every row.
    Everything,
    /// A selective predicate that reaches the provider as a filter.
    Filtered,
}

/// Classify a `DELETE` by evaluating its predicate.
pub async fn classify_delete(
    engine: &crate::engine::Engine,
    session: &mut crate::engine::session::Session,
    request: &crate::engine::ExecuteRequest<'_>,
    delete: &Delete,
) -> Result<DeleteKind, EmulatorError> {
    let tables = match &delete.from {
        FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
    };
    let Some(table) = tables.first() else {
        return Ok(DeleteKind::Filtered);
    };
    let Some(selection) = &delete.selection else {
        return Ok(DeleteKind::Everything);
    };
    // A joined target cannot be counted through its own `FROM` clause; leave it
    // to the planner, which rejects the shape.
    if !table.joins.is_empty() || tables.len() != 1 {
        return Ok(DeleteKind::Filtered);
    }
    let table = table.relation.to_string();
    let total = count_rows(
        engine,
        session,
        request,
        &format!("SELECT COUNT(*) FROM {table}"),
    )
    .await?;
    if total == 0 {
        return Ok(DeleteKind::Nothing);
    }
    let matched = count_rows(
        engine,
        session,
        request,
        &format!("SELECT COUNT(*) FROM {table} WHERE ({selection})"),
    )
    .await?;
    Ok(if matched == 0 {
        DeleteKind::Nothing
    } else if matched >= total {
        DeleteKind::Everything
    } else {
        DeleteKind::Filtered
    })
}

async fn count_rows(
    engine: &crate::engine::Engine,
    session: &mut crate::engine::session::Session,
    request: &crate::engine::ExecuteRequest<'_>,
    sql: &str,
) -> Result<i64, EmulatorError> {
    let (_, batches, _) = engine.execute_query_data(session, sql, request).await?;
    Ok(batches
        .first()
        .filter(|batch| batch.num_columns() > 0 && batch.num_rows() > 0)
        .and_then(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .map(|values| values.value(0))
        })
        .unwrap_or(0))
}

/// Evaluate every `x IN (SELECT …)` and inline the values, so the predicate can
/// be pushed into the table provider.
async fn fold_in_subqueries(
    engine: &crate::engine::Engine,
    session: &mut crate::engine::session::Session,
    request: &crate::engine::ExecuteRequest<'_>,
    expr: &mut Expr,
) -> Result<(), EmulatorError> {
    use datafusion::sql::sqlparser::ast::{VisitMut, VisitorMut};
    /// Whole-condition placeholder, so an empty subquery can become `FALSE`
    /// rather than a comparison inside an empty list (which does not parse).
    struct Placeholder {
        marker: String,
        left: String,
        subquery: Query,
        negated: bool,
    }
    struct Collector {
        found: bool,
        placeholders: Vec<Placeholder>,
    }
    impl VisitorMut for Collector {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> std::ops::ControlFlow<()> {
            if let Expr::InSubquery {
                expr: left,
                subquery,
                negated,
            } = expr
            {
                self.found = true;
                let marker = format!("__sf_inline_{}", self.placeholders.len());
                self.placeholders.push(Placeholder {
                    marker: marker.clone(),
                    left: left.to_string(),
                    subquery: (**subquery).clone(),
                    negated: *negated,
                });
                *expr = Expr::Value(Value::Placeholder(marker).into());
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    let mut collector = Collector {
        found: false,
        placeholders: Vec::new(),
    };
    let _ = expr.visit(&mut collector);
    if !collector.found {
        return Ok(());
    }
    let mut text = expr.to_string();
    for placeholder in collector.placeholders {
        let sql = format!("SELECT * FROM ({}) AS __sf_inline", placeholder.subquery);
        let (columns, batches, _) = engine.execute_query_data(session, &sql, request).await?;
        if columns.len() != 1 {
            return Err(EmulatorError::Unsupported(
                "IN (SELECT …) with more than one column cannot be evaluated".to_string(),
            ));
        }
        let mut values = Vec::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                values.push(literal_of(batch.column(0), row));
            }
            if values.len() > MAX_FOLDED_VALUES {
                return Err(EmulatorError::Unsupported(format!(
                    "IN (SELECT …) returned more than {MAX_FOLDED_VALUES} rows, which cannot be                      folded into a pushable predicate"
                )));
            }
        }
        // `x IN (<empty>)` is false and `x NOT IN (<empty>)` is true; neither can
        // be spelled as an empty list, so the whole condition becomes a literal.
        let replacement = if values.is_empty() {
            if placeholder.negated {
                "(TRUE)".to_string()
            } else {
                "(FALSE)".to_string()
            }
        } else {
            format!(
                "({} {}IN ({}))",
                placeholder.left,
                if placeholder.negated { "NOT " } else { "" },
                values.join(", ")
            )
        };
        text = text.replace(&placeholder.marker, &replacement);
    }
    *expr = Parser::new(&SnowflakeDialect {})
        .try_with_sql(&text)
        .map_err(EmulatorError::Parser)?
        .parse_expr()
        .map_err(EmulatorError::Parser)?;
    Ok(())
}

/// How many values an `IN (SELECT …)` fold may produce. The folded list is a
/// SQL text that is re-parsed, so it cannot grow with the table.
const MAX_FOLDED_VALUES: usize = 10_000;

/// A SQL literal for one cell of a result set.
fn literal_of(array: &datafusion::arrow::array::ArrayRef, row: usize) -> String {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::datatypes::DataType;
    if array.is_null(row) {
        return "NULL".to_string();
    }
    let text =
        datafusion::arrow::util::display::array_value_to_string(array, row).unwrap_or_default();
    match array.data_type() {
        DataType::Boolean => text,
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => text,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            format!("TO_BINARY('{text}')")
        }
        _ => format!("'{}'", text.replace('\'', "''")),
    }
}

fn contains_subquery(expr: &Expr) -> bool {
    use datafusion::sql::sqlparser::ast::{Visit, Visitor};
    struct Finder {
        found: bool,
    }
    impl Visitor for Finder {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &Expr) -> std::ops::ControlFlow<()> {
            if matches!(
                expr,
                Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. }
            ) {
                self.found = true;
                return std::ops::ControlFlow::Break(());
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    let mut finder = Finder { found: false };
    let _ = expr.visit(&mut finder);
    finder.found
}
