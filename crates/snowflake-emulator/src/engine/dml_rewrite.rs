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

use super::ast_helpers::last_ident_value;
use datafusion::sql::sqlparser::ast::{
    Delete, Expr, FromTable, Ident, ObjectName, Query, Select, SelectItem, SetExpr, Statement,
    TableAlias, TableFactor, Value,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::Token;

use crate::catalog::SnowflakeTable;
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

    // The source is evaluated once per `INTO` clause, not once for the statement
    // the way Snowflake's snapshot works, so a source that reads a target would
    // see an earlier clause's rows — or, under `OVERWRITE`, the rows the
    // truncation already removed.
    let mut source_relations = Vec::new();
    let _ = datafusion::sql::sqlparser::ast::visit_relations(&source, |name| {
        source_relations.push(last_ident_value(name));
        std::ops::ControlFlow::<()>::Continue(())
    });
    let target_names = branches
        .iter()
        .flat_map(|branch| branch.into.iter())
        .map(|clause| last_ident_value(&clause.target))
        .collect::<Vec<_>>();
    if let Some(relation) = source_relations.iter().find(|relation| {
        target_names
            .iter()
            .any(|target| target.eq_ignore_ascii_case(relation))
    }) {
        return Err(EmulatorError::Unsupported(format!(
            "a multi-table insert cannot read its own target ('{relation}'): the source is \
             evaluated once per INTO clause, so the rows would differ from the statement's \
             snapshot"
        )));
    }

    // The insertion subquery has to name its projections: an `INTO` clause maps
    // source columns by name (`VALUES (n2, n1)`) and by position (`$1`), and
    // Snowflake's default alias for an expression is the expression text.
    let mut named_source = source.clone();
    alias_source_projections(&mut named_source);
    let source_sql = named_source.to_string();
    // An `INTO` clause that lists no values takes the source columns in order.
    // They are named explicitly rather than with `*`, because the value rules
    // that run later (the declared length, hex text, JSON canonicalisation) are
    // matched by projection position.
    let source_names = source_projection_names(&named_source);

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
                None => match &source_names {
                    Some(names) => names.join(", "),
                    None => "*".to_string(),
                },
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
        // A bare column is aliased to its own name, so the derived output keeps
        // the spelling the column was created under; anything else is aliased to
        // its text.
        let alias = match expr {
            Expr::Identifier(ident) => Ident::with_quote(ident.quote_style.unwrap_or('"'), &ident.value),
            Expr::CompoundIdentifier(idents) => idents
                .last()
                .map(|ident| Ident::with_quote(ident.quote_style.unwrap_or('"'), &ident.value))
                .unwrap_or_else(|| Ident::with_quote('"', Expr::to_string(expr))),
            _ => Ident::with_quote('"', Expr::to_string(expr)),
        };
        *item = SelectItem::ExprWithAlias {
            expr: expr.clone(),
            alias,
        };
    }
}

/// The derived table's column names, when every projection is named.
///
/// `None` for a wildcard, whose columns are only known to the planner.
fn source_projection_names(query: &Query) -> Option<Vec<String>> {
    let SetExpr::Select(select) = &*query.body else {
        return None;
    };
    select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::ExprWithAlias { alias, .. } => {
                Some(Ident::with_quote(alias.quote_style.unwrap_or('"'), &alias.value).to_string())
            }
            SelectItem::UnnamedExpr(Expr::Identifier(ident)) => Some(
                Ident::with_quote(ident.quote_style.unwrap_or('"'), &ident.value).to_string(),
            ),
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(idents)) => idents
                .last()
                .map(|ident| Ident::with_quote(ident.quote_style.unwrap_or('"'), &ident.value).to_string()),
            SelectItem::UnnamedExpr(expr) => {
                Some(Ident::with_quote('"', expr.to_string()).to_string())
            }
            _ => None,
        })
        .collect()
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

/// `OR` of many predicates, built as a balanced tree.
///
/// A left-deep chain of a few hundred row predicates overflows the stack while
/// the expression is cloned, planned and displayed, so the depth has to stay
/// logarithmic.
pub(crate) fn or_all(
    mut exprs: Vec<datafusion::logical_expr::Expr>,
) -> datafusion::logical_expr::Expr {
    if exprs.is_empty() {
        return datafusion::logical_expr::lit(false);
    }
    while exprs.len() > 1 {
        let mut next = Vec::with_capacity(exprs.len().div_ceil(2));
        let mut iter = exprs.into_iter();
        while let Some(left) = iter.next() {
            match iter.next() {
                Some(right) => next.push(datafusion::logical_expr::Expr::or(left, right)),
                None => next.push(left),
            }
        }
        exprs = next;
    }
    exprs.pop().expect("at least one expression")
}

/// What a `DELETE` predicate amounts to.
///
/// DataFusion calls the table provider's `delete_from` with the filters it could
/// push into the scan. A predicate it cannot push leaves the provider with *no*
/// filter, and the provider then deletes every row: a subquery predicate is
/// planned as a join, and a predicate the simplifier folds to a boolean becomes
/// no filter at all (`DELETE … WHERE 1 = 0` removed the whole table). The
/// predicate is therefore evaluated here first, and a subquery predicate is
/// reduced to the rows it matched rather than handed to the planner.
pub enum DeletePlan {
    /// The predicate matches no row.
    Nothing,
    /// The predicate matches every row.
    Everything,
    /// A selective predicate the planner keeps as a filter.
    Filtered,
    /// A selective subquery (or joined) predicate, reduced to identity
    /// predicates over the matched rows, one chunk at a time.
    ByIdentity(IdentityDelete),
}

/// How many rows one identity expression covers.
///
/// The rows are matched by value, and an expression over the whole set would be
/// both huge and deep, so the deletion is applied in chunks — each one is one
/// Delta commit.
const IDENTITY_CHUNK: usize = 5_000;

/// A `DELETE` reduced to row identities.
///
/// Either the rows were pinned before the statement wrote anything (a
/// conditional overwrite inserts first, so its deletion has to address the rows
/// that existed before), or they are read one chunk at a time from the current
/// state, so the matched set is never held in memory.
pub struct IdentityDelete {
    chunks: Vec<datafusion::logical_expr::Expr>,
    paged: Option<PagedIdentities>,
}

/// The query a paged identity delete reads its rows with.
struct PagedIdentities {
    /// The target (with its `USING`/join relations).
    from_sql: String,
    /// The name the target is qualified with.
    target_reference: String,
    /// `TRUE`, or the statement's predicate.
    predicate: String,
    /// Every identity column: the visible ones plus the hidden
    /// `TIMESTAMP_TZ` offsets.
    columns: Vec<String>,
}

impl IdentityDelete {
    fn pinned(chunks: Vec<datafusion::logical_expr::Expr>) -> Self {
        Self {
            chunks,
            paged: None,
        }
    }

    fn paged(paged: PagedIdentities) -> Self {
        Self {
            chunks: Vec::new(),
            paged: Some(paged),
        }
    }

    /// The identity predicates of the next chunk, or nothing when the rows are
    /// exhausted.
    pub async fn next_chunk(
        &mut self,
        engine: &crate::engine::Engine,
        session: &mut crate::engine::session::Session,
        request: &crate::engine::ExecuteRequest<'_>,
    ) -> Result<Vec<datafusion::logical_expr::Expr>, EmulatorError> {
        let Some(paged) = &self.paged else {
            // Pinned rows are already chunked; hand them over once.
            return Ok(std::mem::take(&mut self.chunks));
        };
        if paged.columns.is_empty() {
            // Without an identity every row would match `TRUE`; refuse rather
            // than delete the table.
            return Err(EmulatorError::Unsupported(
                "DELETE needs an identity for the rows it matched, and this target has no \
                 readable columns"
                    .to_string(),
            ));
        }
        let projection = paged
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                // Qualified, because a `USING` relation may share a column name.
                let qualified = format!(
                    "{}.{}",
                    crate::model::ident::quote(&paged.target_reference),
                    crate::model::ident::quote(column)
                );
                if crate::model::types::is_hidden_column(column) {
                    // The result layer strips a column whose name looks hidden.
                    format!(
                        "{qualified} AS {}",
                        crate::model::ident::quote(&format!("del_ident_{index}"))
                    )
                } else {
                    qualified
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT {projection} FROM {} WHERE {} LIMIT {IDENTITY_CHUNK}",
            paged.from_sql, paged.predicate
        );
        let (_, batches, _) = engine
            .execute_query_data(session, &sql, request, &Default::default())
            .await?;
        let predicates = identity_predicates(&batches, &paged.columns);
        Ok(match predicates.len() {
            0 => Vec::new(),
            1 => predicates,
            _ => vec![or_all(predicates)],
        })
    }
}

/// One `AND` of identity comparisons per row of `batches`.
fn identity_predicates(
    batches: &[datafusion::arrow::array::RecordBatch],
    columns: &[String],
) -> Vec<datafusion::logical_expr::Expr> {
    use datafusion::logical_expr::{Expr as Logical, col, lit};
    let mut predicates = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let mut matches = vec![lit(true)];
            for (index, column) in columns.iter().enumerate() {
                let value =
                    datafusion::common::ScalarValue::try_from_array(batch.column(index), row)
                        .unwrap_or(datafusion::common::ScalarValue::Null);
                matches.push(if value.is_null() {
                    col(column.as_str()).is_null()
                } else {
                    col(column.as_str()).eq(Logical::Literal(value, None))
                });
            }
            predicates.push(
                matches
                    .into_iter()
                    .reduce(Logical::and)
                    .expect("a base term"),
            );
        }
    }
    predicates
}

/// Decide how a `DELETE` reaches the storage layer.
pub async fn plan_delete(
    engine: &crate::engine::Engine,
    session: &mut crate::engine::session::Session,
    request: &crate::engine::ExecuteRequest<'_>,
    delete: &Delete,
) -> Result<DeletePlan, EmulatorError> {
    plan_delete_mode(engine, session, request, delete, false).await
}

/// Like [`plan_delete`], but pin the rows to delete *now*.
///
/// A conditional overwrite inserts before it deletes, so the deletion has to
/// address the rows that existed before the insertion.
pub async fn plan_snapshot_delete(
    engine: &crate::engine::Engine,
    session: &mut crate::engine::session::Session,
    request: &crate::engine::ExecuteRequest<'_>,
    delete: &Delete,
) -> Result<DeletePlan, EmulatorError> {
    plan_delete_mode(engine, session, request, delete, true).await
}

async fn plan_delete_mode(
    engine: &crate::engine::Engine,
    session: &mut crate::engine::session::Session,
    request: &crate::engine::ExecuteRequest<'_>,
    delete: &Delete,
    snapshot: bool,
) -> Result<DeletePlan, EmulatorError> {
    let tables = match &delete.from {
        FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
    };
    if tables.len() != 1 {
        return Err(EmulatorError::Unsupported(
            "DELETE with more than one target table is not supported".to_string(),
        ));
    }
    let target = &tables[0].relation;
    let target_reference = match target {
        TableFactor::Table { name, alias, .. } => alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .unwrap_or_else(|| last_ident_value(name)),
        TableFactor::Derived {
            alias: Some(alias), ..
        } => alias.name.value.clone(),
        _ => String::new(),
    };
    let mut from_sql = tables[0].to_string();
    // A joined target or a `USING` clause means the predicate may refer to
    // another relation, so the matched rows are found through that join.
    // Repeating the target's reference would make it ambiguous.
    let mut joined = !tables[0].joins.is_empty();
    let mut relations = Vec::new();
    collect_relations(&tables[0], &mut relations);
    if let Some(using) = delete.using.as_ref().filter(|using| !using.is_empty()) {
        joined = true;
        for relation in using {
            collect_relations(relation, &mut relations);
            from_sql.push_str(", ");
            from_sql.push_str(&relation.to_string());
        }
    }
    if relations
        .iter()
        .skip(1)
        .any(|relation| relation.eq_ignore_ascii_case(&target_reference))
    {
        return Err(EmulatorError::Unsupported(
            "DELETE from a joined or USING target that repeats the target's name needs an \
             alias"
                .to_string(),
        ));
    }
    let target_sql = target.to_string();
    let Some(selection) = &delete.selection else {
        // `DELETE … USING` without a `WHERE` removes every row of the target
        // (the page's default for `WHERE`). A joined target is an extension, so
        // its join condition decides which rows go.
        let snowflake_using = delete.using.as_ref().is_some_and(|using| !using.is_empty());
        if joined && !snowflake_using {
            return Ok(DeletePlan::ByIdentity(
                identity_delete(
                    engine,
                    session,
                    request,
                    delete,
                    &from_sql,
                    &target_reference,
                    true,
                    snapshot,
                )
                .await?,
            ));
        }
        return Ok(DeletePlan::Everything);
    };
    let total = count_rows(
        engine,
        session,
        request,
        &format!("SELECT COUNT(*) FROM {target_sql}"),
    )
    .await?;
    if total == 0 {
        return Ok(DeletePlan::Nothing);
    }
    if joined {
        // The join multiplies rows, so a count cannot say whether every target
        // row matched; the rows themselves decide.
        return Ok(DeletePlan::ByIdentity(
            identity_delete(
                engine,
                session,
                request,
                delete,
                &from_sql,
                &target_reference,
                false,
                snapshot,
            )
            .await?,
        ));
    }
    let matched = count_rows(
        engine,
        session,
        request,
        &format!("SELECT COUNT(*) FROM {target_sql} WHERE ({selection})"),
    )
    .await?;
    if matched == 0 {
        return Ok(DeletePlan::Nothing);
    }
    if matched >= total {
        if !snapshot {
            return Ok(DeletePlan::Everything);
        }
        // Every row goes, but the rows the caller is about to insert must
        // survive, so they are pinned by value.
        return Ok(DeletePlan::ByIdentity(
            identity_delete(
                engine,
                session,
                request,
                delete,
                &from_sql,
                &target_reference,
                true,
                true,
            )
            .await?,
        ));
    }
    if snapshot || contains_subquery(selection) {
        return Ok(DeletePlan::ByIdentity(
            identity_delete(
                engine,
                session,
                request,
                delete,
                &from_sql,
                &target_reference,
                false,
                snapshot,
            )
            .await?,
        ));
    }
    Ok(DeletePlan::Filtered)
}

/// Rewrite a target alias to the table's own name.
///
/// `DELETE FROM t AS x WHERE x.id = …` is what a user writes when the target has
/// an alias, but DataFusion resolves no alias in a delete predicate. The
/// qualifier is rewritten, so the statement (and the identity query) address the
/// table by name.
pub fn normalize_target_alias(delete: &Delete) -> Delete {
    let mut delete = delete.clone();
    let tables = match &mut delete.from {
        FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
    };
    let Some(table) = tables.first_mut() else {
        return delete;
    };
    let TableFactor::Table { name, alias, .. } = &mut table.relation else {
        return delete;
    };
    let Some(target_alias) = alias.take() else {
        return delete;
    };
    let name = last_ident_value(name);
    if let Some(selection) = delete.selection.as_mut() {
        replace_qualifier(selection, &target_alias.name.value, &name);
    }
    delete
}

/// The same `DELETE` with the target's joins and `USING` relations removed.
///
/// Used when the predicate matches every row: the deletion does not need another
/// relation, and the planner rejects a joined target.
pub fn delete_target_only(delete: &Delete) -> Delete {
    let mut delete = delete.clone();
    delete.using = None;
    let tables = match &mut delete.from {
        FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
    };
    if let Some(table) = tables.first_mut() {
        table.joins.clear();
    }
    delete
}

/// Relation references of a `FROM` entry, so a self-reference is detected.
fn collect_relations(
    from: &datafusion::sql::sqlparser::ast::TableWithJoins,
    out: &mut Vec<String>,
) {
    let mut factors = vec![&from.relation];
    factors.extend(from.joins.iter().map(|join| &join.relation));
    for factor in factors {
        match factor {
            TableFactor::Table { name, alias, .. } => out.push(
                alias
                    .as_ref()
                    .map(|alias| alias.name.value.clone())
                    .unwrap_or_else(|| last_ident_value(name)),
            ),
            TableFactor::Derived {
                alias: Some(alias), ..
            } => out.push(alias.name.value.clone()),
            _ => {}
        }
    }
}

/// The `OR` of the matched rows, each `AND` of its identity columns.
///
/// Every visible column takes part, plus the hidden `TIMESTAMP_TZ` offsets, so a
/// row is selected exactly rather than through a predicate the planner might
/// rewrite.
async fn identity_delete(
    engine: &crate::engine::Engine,
    session: &mut crate::engine::session::Session,
    request: &crate::engine::ExecuteRequest<'_>,
    delete: &Delete,
    from_sql: &str,
    target_reference: &str,
    everything: bool,
    pin: bool,
) -> Result<IdentityDelete, EmulatorError> {
    let declared = declared_columns(engine, session, delete).await?;
    let mut columns = declared
        .iter()
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    columns.extend(
        declared
            .iter()
            .filter(|column| {
                matches!(
                    column.snowflake_type,
                    crate::model::types::SnowflakeType::TimestampTz { .. }
                )
            })
            .map(|column| column.hidden_offset_name()),
    );
    if columns.is_empty() {
        return Err(EmulatorError::Unsupported(
            "DELETE needs an identity for the rows it matched, and this target has no readable \
             columns"
                .to_string(),
        ));
    }
    let predicate = if everything {
        "TRUE".to_string()
    } else {
        match &delete.selection {
            Some(selection) => format!("({selection})"),
            None => "TRUE".to_string(),
        }
    };
    if !pin {
        return Ok(IdentityDelete::paged(PagedIdentities {
            from_sql: from_sql.to_string(),
            target_reference: target_reference.to_string(),
            predicate,
            columns,
        }));
    }
    // Pinned: read the rows now, while the table still holds them. A conditional
    // overwrite inserts first, so a later read would see the new rows.
    let projection = columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let qualified = format!(
                "{}.{}",
                crate::model::ident::quote(target_reference),
                crate::model::ident::quote(column)
            );
            if crate::model::types::is_hidden_column(column) {
                format!(
                    "{qualified} AS {}",
                    crate::model::ident::quote(&format!("del_ident_{index}"))
                )
            } else {
                qualified
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {projection} FROM {from_sql} WHERE {predicate}");
    let (_, batches, _) = engine
        .execute_query_data(session, &sql, request, &Default::default())
        .await?;
    Ok(IdentityDelete::pinned(
        identity_predicates(&batches, &columns)
            .chunks(IDENTITY_CHUNK)
            .map(|chunk| match chunk.len() {
                1 => chunk[0].clone(),
                _ => or_all(chunk.to_vec()),
            })
            .collect(),
    ))
}

/// The declared columns of the `DELETE` target.
async fn declared_columns(
    engine: &crate::engine::Engine,
    session: &crate::engine::session::Session,
    delete: &Delete,
) -> Result<Vec<crate::model::types::DeclaredColumn>, EmulatorError> {
    let tables = match &delete.from {
        FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
    };
    let Some(table) = tables.first() else {
        return Ok(Vec::new());
    };
    let TableFactor::Table { name, .. } = &table.relation else {
        return Ok(Vec::new());
    };
    let (database, schema, name) = crate::engine::resolve_table_name(name, session)?;
    let Some(provider) = engine
        .lookup_table_provider(session, &database, &schema, &name)
        .await
    else {
        return Err(EmulatorError::ObjectNotFound(format!(
            "{database}.{schema}.{name}"
        )));
    };
    Ok(
        match (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>() {
            Some(table) => table.columns().to_vec(),
            None => Vec::new(),
        },
    )
}

async fn count_rows(
    engine: &crate::engine::Engine,
    session: &mut crate::engine::session::Session,
    request: &crate::engine::ExecuteRequest<'_>,
    sql: &str,
) -> Result<i64, EmulatorError> {
    let (_, batches, _) = engine
        .execute_query_data(session, sql, request, &Default::default())
        .await?;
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
