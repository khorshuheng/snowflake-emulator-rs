//! Semantic views: `CREATE SEMANTIC VIEW` and `FROM SEMANTIC_VIEW(...)`.
//!
//! A semantic view hides the join, aggregation and naming rules behind named
//! facts, dimensions and metrics
//! (<https://docs.snowflake.com/en/sql-reference/sql/create-semantic-view>). The
//! emulator stores the definition and, when the operator is queried, substitutes
//! the requested expressions into one `SELECT … GROUP BY` over the logical tables.
//!
//! Supported: `TABLES` (alias + `PRIMARY KEY`), `RELATIONSHIPS`,
//! `FACTS`/`DIMENSIONS`/`METRICS` with `alias.name AS <expr>`, `COMMENT`,
//! `OR REPLACE`, `IF NOT EXISTS`, and the query's `METRICS` / `FACTS` /
//! `DIMENSIONS` / `WHERE`. Ignored because they do not affect results: `LABELS`,
//! `WITH SYNONYMS`, `TAG`, and the AI/Cortex clauses. Not supported: window
//! function metrics, `NON ADDITIVE BY`, and `USING (relationship)`.

use datafusion::sql::sqlparser::ast::{Expr, SelectItem, TableFactor, TableWithJoins};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;

use crate::catalog::CatalogStore;
use crate::catalog::{LogicalTable, NamedDefinition, Relationship, SemanticViewDefinition};
use crate::engine::session::Session;
use crate::error::EmulatorError;
use crate::model::ident;

/// `true` when the statement creates a semantic view. `sqlparser` has no grammar
/// for it, so it is recognised from the text.
pub fn is_create(sql: &str) -> bool {
    let words = leading_words(sql, 3);
    matches!(words.as_slice(), [first, second, third]
        if first.eq_ignore_ascii_case("create")
            && second.eq_ignore_ascii_case("semantic")
            && third.eq_ignore_ascii_case("view"))
        || matches!(words.as_slice(), [first, second, third]
            if first.eq_ignore_ascii_case("create")
                && second.eq_ignore_ascii_case("or")
                && third.eq_ignore_ascii_case("replace"))
            && contains_words(sql, &["semantic", "view"])
}

/// `true` when the statement drops a semantic view.
pub fn is_drop(sql: &str) -> bool {
    let words = leading_words(sql, 3);
    matches!(words.as_slice(), [first, second, third]
        if first.eq_ignore_ascii_case("drop")
            && second.eq_ignore_ascii_case("semantic")
            && third.eq_ignore_ascii_case("view"))
}

fn leading_words(sql: &str, count: usize) -> Vec<String> {
    sql.split_whitespace()
        .take(count)
        .map(str::to_string)
        .collect()
}

fn contains_words(sql: &str, words: &[&str]) -> bool {
    let lower = sql.to_lowercase();
    words.iter().all(|word| lower.contains(word))
}

/// Parse and store a `CREATE SEMANTIC VIEW` statement.
pub async fn create(
    catalog: &CatalogStore,
    session: &Session,
    sql: &str,
) -> Result<(), EmulatorError> {
    let definition = parse_create(sql)?;
    let (database, schema, name) = resolve(&definition.name, session)?;
    let exists = catalog
        .semantic_view_definition(&database, &schema, &name)
        .await
        .is_some();
    if exists && !or_replace(sql) {
        return Err(EmulatorError::Sql(format!(
            "Object '{name}' already exists as a SEMANTIC VIEW"
        )));
    }
    let mut definition = definition;
    reject_semantic_references(session, &definition).await?;
    definition.name = name;
    definition.created_on = Some(chrono::Utc::now().timestamp_millis());
    catalog
        .define_semantic_view(&database, &schema, definition)
        .await
}

/// Drop a semantic view (`DROP SEMANTIC VIEW [IF EXISTS] <name>`).
pub async fn drop_view(
    catalog: &CatalogStore,
    session: &Session,
    sql: &str,
) -> Result<(), EmulatorError> {
    let mut rest = strip_keywords(sql, &["drop", "semantic", "view", "if", "exists"])
        .or_else(|| strip_keywords(sql, &["drop", "semantic", "view"]))
        .unwrap_or_default();
    rest = rest.trim().trim_end_matches(';').trim().to_string();
    if rest.is_empty() {
        return Err(EmulatorError::Sql(
            "DROP SEMANTIC VIEW requires a name".to_string(),
        ));
    }
    let (database, schema, name) = resolve(&rest, session)?;
    let removed = catalog.drop_semantic_view(&database, &schema, &name).await;
    if !removed && !sql.to_lowercase().contains("if exists") {
        return Err(EmulatorError::ObjectNotFound(format!(
            "{database}.{schema}.{name}"
        )));
    }
    Ok(())
}

fn or_replace(sql: &str) -> bool {
    sql.to_lowercase().contains("or replace")
}

fn strip_keywords(sql: &str, keywords: &[&str]) -> Option<String> {
    let mut rest = sql.trim();
    for keyword in keywords {
        let rest_lower = rest.to_lowercase();
        if !rest_lower.starts_with(keyword) {
            return None;
        }
        rest = rest[keyword.len()..].trim_start();
    }
    Some(rest.to_string())
}

// ---------------------------------------------------------------------------
// CREATE SEMANTIC VIEW parsing
// ---------------------------------------------------------------------------

/// Parse the statement into a definition (the name is resolved by the caller).
pub fn parse_create(sql: &str) -> Result<SemanticViewDefinition, EmulatorError> {
    let mut rest = strip_keywords(sql, &["create"]).ok_or_else(|| invalid(sql))?;
    if rest.to_lowercase().starts_with("or replace") {
        rest = rest["or replace".len()..].trim_start().to_string();
    }
    rest = strip_keywords(&rest, &["semantic", "view"]).ok_or_else(|| invalid(sql))?;
    if rest.to_lowercase().starts_with("if not exists") {
        rest = rest["if not exists".len()..].trim_start().to_string();
    }
    let (name, body) = take_identifier(&rest).ok_or_else(|| invalid(sql))?;

    let tables = find_block(body, "TABLES").ok_or_else(|| {
        EmulatorError::Sql("CREATE SEMANTIC VIEW requires TABLES (...)".to_string())
    })?;
    let mut definition = SemanticViewDefinition {
        name,
        ..Default::default()
    };
    for item in split_top_level(tables) {
        definition.tables.push(parse_table(item)?);
    }
    if definition.tables.is_empty() {
        return Err(EmulatorError::Sql(
            "CREATE SEMANTIC VIEW requires at least one table".to_string(),
        ));
    }
    for alias in definition.tables.iter().map(|table| &table.alias) {
        if !definition
            .tables
            .iter()
            .any(|table| table.alias.eq_ignore_ascii_case(alias))
        {
            return Err(EmulatorError::Sql(format!("unknown table alias '{alias}'")));
        }
    }

    if let Some(block) = find_block(body, "RELATIONSHIPS") {
        for item in split_top_level(block) {
            definition.relationships.push(parse_relationship(item)?);
        }
    }
    for (keyword, target) in [
        ("FACTS", Kind::Fact),
        ("DIMENSIONS", Kind::Dimension),
        ("METRICS", Kind::Metric),
    ] {
        if let Some(block) = find_block(body, keyword) {
            for item in split_top_level(block) {
                let definition_item = parse_definition(item)?;
                match target {
                    Kind::Fact => definition.facts.push(definition_item),
                    Kind::Dimension => definition.dimensions.push(definition_item),
                    Kind::Metric => definition.metrics.push(definition_item),
                }
            }
        }
    }
    definition.comment = find_keyword_value(body, "COMMENT");

    // Every expression must belong to a declared table alias.
    for item in definition
        .facts
        .iter()
        .chain(&definition.dimensions)
        .chain(&definition.metrics)
    {
        if !definition
            .tables
            .iter()
            .any(|table| table.alias.eq_ignore_ascii_case(&item.owner))
        {
            return Err(EmulatorError::Sql(format!(
                "semantic view expression '{}.{}' refers to the undeclared table '{}'",
                item.owner, item.name, item.owner
            )));
        }
    }
    for relationship in &definition.relationships {
        for alias in [&relationship.from_alias, &relationship.to_alias] {
            if !definition
                .tables
                .iter()
                .any(|table| table.alias.eq_ignore_ascii_case(alias))
            {
                return Err(EmulatorError::Sql(format!(
                    "relationship refers to the undeclared table '{alias}'"
                )));
            }
        }
    }
    Ok(definition)
}

enum Kind {
    Fact,
    Dimension,
    Metric,
}

fn invalid(sql: &str) -> EmulatorError {
    EmulatorError::Sql(format!(
        "cannot parse CREATE SEMANTIC VIEW: {}",
        sql.chars().take(120).collect::<String>()
    ))
}

/// `[alias AS] table [PRIMARY KEY (cols)] …`
fn parse_table(item: &str) -> Result<LogicalTable, EmulatorError> {
    let mut text = item.trim();
    let mut primary_key = Vec::new();
    if let Some(start) = find_word(text, "PRIMARY") {
        let after = &text[start..];
        if let Some(open) = after.find('(')
            && let Some(close) = matching_paren(after, open)
        {
            primary_key = after[open + 1..close]
                .split(',')
                .map(|column| column.trim().trim_matches('"').to_string())
                .filter(|column| !column.is_empty())
                .collect();
        }
        text = &text[..start];
    }
    // Cut any remaining constraint clauses.
    for keyword in ["UNIQUE", "CONSTRAINT", "WITH", "COMMENT", "TAG"] {
        if let Some(position) = find_word(text, keyword) {
            text = &text[..position];
        }
    }
    let text = text.trim();
    let (alias, table) = match find_word(text, "AS") {
        Some(position) => {
            let alias = text[..position].trim().trim_matches('"').to_string();
            (alias, text[position + 2..].trim().to_string())
        }
        None => {
            let table = text.to_string();
            let alias = table
                .rsplit('.')
                .next()
                .unwrap_or(&table)
                .trim_matches('"')
                .to_string();
            (alias, table)
        }
    };
    if alias.is_empty() || table.is_empty() {
        return Err(EmulatorError::Sql(format!(
            "cannot parse the semantic view table '{item}'"
        )));
    }
    Ok(LogicalTable {
        alias,
        table,
        primary_key,
    })
}

/// `[name AS] alias (cols) REFERENCES other [(cols)]`
fn parse_relationship(item: &str) -> Result<Relationship, EmulatorError> {
    let Some(references) = find_word(item, "REFERENCES") else {
        return Err(EmulatorError::Sql(format!(
            "relationship '{item}' has no REFERENCES clause"
        )));
    };
    let left = item[..references].trim();
    let right = item[references + "REFERENCES".len()..].trim();
    let (name, left) = match find_word(left, "AS") {
        Some(position) => (
            Some(left[..position].trim().trim_matches('"').to_string()),
            left[position + 2..].trim(),
        ),
        None => (None, left),
    };
    let (from_alias, from_columns) = split_alias_columns(left)?;
    let (to_alias, to_columns) = split_alias_columns(right)?;
    let to_columns = if to_columns.is_empty() {
        from_columns.clone()
    } else {
        to_columns
    };
    Ok(Relationship {
        name,
        from_alias,
        from_columns,
        to_alias,
        to_columns,
    })
}

fn split_alias_columns(text: &str) -> Result<(String, Vec<String>), EmulatorError> {
    let text = text.trim();
    match text.find('(') {
        Some(open) => {
            let close = matching_paren(text, open)
                .ok_or_else(|| EmulatorError::Sql(format!("unbalanced parentheses in '{text}'")))?;
            let alias = text[..open].trim().trim_matches('"').to_string();
            let columns = text[open + 1..close]
                .split(',')
                .map(|column| column.trim().trim_matches('"').to_string())
                .filter(|column| !column.is_empty())
                .collect();
            Ok((alias, columns))
        }
        None => Ok((
            text.split_whitespace()
                .next()
                .unwrap_or_default()
                .trim_matches('"')
                .to_string(),
            Vec::new(),
        )),
    }
}

/// Reject a definition that refers to another fact/dimension/metric instead of a
/// column: metric-on-metric is not implemented, and silently resolving it would
/// produce the wrong value.
async fn reject_semantic_references(
    session: &Session,
    definition: &SemanticViewDefinition,
) -> Result<(), EmulatorError> {
    let mut columns: std::collections::HashMap<String, Vec<String>> = Default::default();
    for table in &definition.tables {
        let Some((database, schema, name)) = resolve_object(&table.table, session) else {
            continue;
        };
        let Ok(provider) = session.table_provider(&database, &schema, &name).await else {
            continue;
        };
        columns.insert(
            table.alias.to_lowercase(),
            provider
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().to_lowercase())
                .collect(),
        );
    }
    for item in definition
        .facts
        .iter()
        .chain(&definition.dimensions)
        .chain(&definition.metrics)
    {
        let Some(expression) = parse_expression(&item.expr) else {
            continue;
        };
        let mut reference = None;
        let _ = datafusion::sql::sqlparser::ast::visit_expressions(&expression, |expression| {
            if let Expr::CompoundIdentifier(idents) = expression
                && idents.len() == 2
            {
                let owner = idents[0].value.to_lowercase();
                let name = idents[1].value.to_lowercase();
                let is_column = columns
                    .get(&owner)
                    .is_some_and(|columns| columns.iter().any(|column| column == &name));
                if !is_column && definition.definition(&name).is_some() {
                    reference = Some(idents[1].value.clone());
                }
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
        if let Some(reference) = reference {
            return Err(EmulatorError::Unsupported(format!(
                "semantic view expression '{}.{}' refers to the semantic name '{reference}'; \
                 definitions must be written against the logical tables",
                item.owner, item.name
            )));
        }
    }
    Ok(())
}

fn resolve_object(name: &str, session: &Session) -> Option<(String, String, String)> {
    let parts = name
        .split('.')
        .map(|part| part.trim().trim_matches('"').to_string())
        .collect::<Vec<_>>();
    Some(match parts.as_slice() {
        [name] => (
            session.database.clone(),
            session.schema.clone(),
            name.clone(),
        ),
        [schema, name] => (session.database.clone(), schema.clone(), name.clone()),
        [database, schema, name] => (database.clone(), schema.clone(), name.clone()),
        _ => return None,
    })
}

/// `[PUBLIC|PRIVATE] alias.name [LABELS = (FILTER)] AS <expr> [WITH …]`
fn parse_definition(item: &str) -> Result<NamedDefinition, EmulatorError> {
    // The visibility qualifier does not change the expression.
    let mut owned = item.trim().to_string();
    for prefix in ["public", "private"] {
        if owned.to_lowercase().starts_with(prefix) {
            owned = owned[prefix.len()..].trim_start().to_string();
        }
    }
    let text = owned.as_str();
    let Some(as_position) = find_word(text, "AS") else {
        return Err(EmulatorError::Sql(format!(
            "semantic view expression '{item}' has no AS clause"
        )));
    };
    let name = text[..as_position]
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .to_string();
    let (owner, bare) = match name.split_once('.') {
        Some((owner, bare)) => (
            owner.trim_matches('"').to_string(),
            bare.trim_matches('"').to_string(),
        ),
        None => {
            return Err(EmulatorError::Sql(format!(
                "semantic view expression '{name}' must be qualified with a table alias"
            )));
        }
    };
    let mut expr = text[as_position + 2..].trim();
    for keyword in ["WITH SYNONYMS", "WITH CORTEX", "COMMENT", "LABELS", "TAG"] {
        if let Some(position) = find_word_sequence(expr, keyword) {
            expr = expr[..position].trim();
        }
    }
    if expr.is_empty() {
        return Err(EmulatorError::Sql(format!(
            "semantic view expression '{name}' has an empty definition"
        )));
    }
    Ok(NamedDefinition {
        owner,
        name: bare,
        expr: expr.to_string(),
    })
}

// ---------------------------------------------------------------------------
// Text helpers
// ---------------------------------------------------------------------------

/// The parenthesised block that follows `keyword`, if present.
fn find_block<'a>(text: &'a str, keyword: &str) -> Option<&'a str> {
    let position = find_word(text, keyword)?;
    let after = &text[position + keyword.len()..];
    let open = after.find('(')?;
    let close = matching_paren(after, open)?;
    Some(&after[open + 1..close])
}

fn find_keyword_value(text: &str, keyword: &str) -> Option<String> {
    let position = find_word(text, keyword)?;
    let after = text[position + keyword.len()..].trim_start();
    let after = after.strip_prefix('=')?.trim_start();
    let quote = after.chars().next()?;
    if quote != '\'' && quote != '"' {
        return None;
    }
    let rest = &after[1..];
    let end = rest.find(quote)?;
    Some(rest[..end].to_string())
}

/// Position of `keyword` as a whole word outside quotes, at paren depth 0.
fn find_word(text: &str, keyword: &str) -> Option<usize> {
    find_word_sequence(text, keyword)
}

fn find_word_sequence(text: &str, keyword: &str) -> Option<usize> {
    let characters: Vec<char> = text.chars().collect();
    let target: Vec<char> = keyword.chars().collect();
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    let mut index = 0;
    while index + target.len() <= characters.len() {
        let character = characters[index];
        if let Some(inner) = quote {
            if character == inner {
                quote = None;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' | '"' => quote = Some(character),
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ => {}
        }
        if depth == 0
            && characters[index..index + target.len()]
                .iter()
                .collect::<String>()
                .eq_ignore_ascii_case(keyword)
        {
            let before = index
                .checked_sub(1)
                .and_then(|position| characters.get(position));
            let after = characters.get(index + target.len());
            let boundary = |character: Option<&char>| {
                character
                    .is_none_or(|character| !character.is_ascii_alphanumeric() && *character != '_')
            };
            if boundary(before) && boundary(after) {
                return Some(byte_offset(&characters, index));
            }
        }
        index += 1;
    }
    None
}

fn byte_offset(characters: &[char], index: usize) -> usize {
    characters[..index]
        .iter()
        .map(|character| character.len_utf8())
        .sum()
}

fn matching_paren(text: &str, open: usize) -> Option<usize> {
    let characters: Vec<char> = text.chars().collect();
    let open_index = text[..open].chars().count();
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    for index in open_index..characters.len() {
        let character = characters[index];
        if let Some(inner) = quote {
            if character == inner {
                quote = None;
            }
            continue;
        }
        match character {
            '\'' | '"' => quote = Some(character),
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(byte_offset(&characters, index));
                }
            }
            _ => {}
        }
    }
    None
}

fn split_top_level(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut items = Vec::new();
    let mut start = 0usize;
    for (index, byte) in bytes.iter().enumerate() {
        if let Some(inner) = quote {
            if *byte == inner {
                quote = None;
            }
            continue;
        }
        match byte {
            b'\'' | b'"' => quote = Some(*byte),
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                items.push(text[start..index].trim());
                start = index + 1;
            }
            _ => {}
        }
    }
    let tail = text[start..].trim();
    if !tail.is_empty() {
        items.push(tail);
    }
    items.into_iter().filter(|item| !item.is_empty()).collect()
}

fn take_identifier(text: &str) -> Option<(String, &str)> {
    let text = text.trim_start();
    if text.is_empty() {
        return None;
    }
    let mut end = 0;
    let characters: Vec<char> = text.chars().collect();
    let mut quote: Option<char> = None;
    for (index, character) in characters.iter().enumerate() {
        if let Some(inner) = quote {
            if *character == inner {
                quote = None;
            }
            end = index + 1;
            continue;
        }
        match character {
            '"' => quote = Some('"'),
            character
                if character.is_ascii_alphanumeric()
                    || *character == '_'
                    || *character == '.'
                    || *character == '$' =>
            {
                end = index + 1;
            }
            _ => break,
        }
    }
    if end == 0 {
        return None;
    }
    let identifier: String = characters[..end].iter().collect();
    let rest = &text[byte_offset(&characters, end)..];
    Some((identifier, rest))
}

/// `AGG(<metric>)` in a query over a semantic view (`functions/agg`): "Metric
/// that you want to return in a query of a semantic view. Returns the value of
/// the specified metric."
///
/// The view expansion already aggregates each requested metric, so the outer
/// reference is the metric's column; `AGG` only names it. Outside a semantic view
/// `AGG` has no meaning and stays unregistered, which reports it as an invalid
/// function.
pub fn rewrite_metric_aggregates(select: &mut datafusion::sql::sqlparser::ast::Select) {
    use datafusion::sql::sqlparser::ast::{
        Expr, FunctionArg, FunctionArgExpr, FunctionArguments, SelectItem, visit_expressions_mut,
    };

    if !select.from.iter().any(|element| {
        matches!(element.relation, TableFactor::SemanticView { .. })
            || element
                .joins
                .iter()
                .any(|join| matches!(join.relation, TableFactor::SemanticView { .. }))
    }) {
        return;
    }
    for item in select.projection.iter_mut() {
        let expression = match item {
            SelectItem::UnnamedExpr(expression) => expression,
            SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => continue,
        };
        let _ = visit_expressions_mut(expression, |expression| {
            let Expr::Function(function) = expression else {
                return std::ops::ControlFlow::<()>::Continue(());
            };
            let name = function
                .name
                .0
                .last()
                .and_then(|part| part.as_ident())
                .map(|ident| ident.value.to_ascii_uppercase())
                .unwrap_or_default();
            if name != "AGG" {
                return std::ops::ControlFlow::Continue(());
            }
            let FunctionArguments::List(list) = &function.args else {
                return std::ops::ControlFlow::Continue(());
            };
            // `AGG(<metric>)` takes exactly one argument.
            let [FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))] = list.args.as_slice()
            else {
                return std::ops::ControlFlow::Continue(());
            };
            *expression = argument.clone();
            std::ops::ControlFlow::Continue(())
        });
    }
}

// ---------------------------------------------------------------------------
// SEMANTIC_VIEW(...) expansion
// ---------------------------------------------------------------------------

/// Replace a `SEMANTIC_VIEW(...)` reference with the equivalent aggregation query.
pub async fn expand(session: &Session, factor: &mut TableFactor) -> Result<(), EmulatorError> {
    let TableFactor::SemanticView {
        name,
        dimensions,
        metrics,
        facts,
        where_clause,
        alias,
    } = factor
    else {
        return Ok(());
    };
    let view_name = name.to_string();
    let (database, schema, view) = resolve(&view_name, session)?;
    let definition = session
        .catalog()
        .semantic_view_definition(&database, &schema, &view)
        .await
        .ok_or_else(|| EmulatorError::ObjectNotFound(format!("{database}.{schema}.{view}")))?;

    let requested_metrics = requested(session, metrics, &definition.metrics, "METRICS")?;
    let requested_facts = requested(session, facts, &definition.facts, "FACTS")?;
    let requested_dimensions =
        requested(session, dimensions, &definition.dimensions, "DIMENSIONS")?;
    if requested_metrics.is_empty() && requested_facts.is_empty() && requested_dimensions.is_empty()
    {
        return Err(EmulatorError::Sql(
            "SEMANTIC_VIEW requires at least one metric, fact or dimension".to_string(),
        ));
    }

    let mut select = Vec::new();
    for selection in requested_metrics
        .iter()
        .chain(&requested_facts)
        .chain(&requested_dimensions)
    {
        select.push(format!(
            "({expr}) AS {alias}",
            expr = selection.expr,
            alias = ident::quote(&selection.output)
        ));
    }
    let from = join_clause(&definition)?;
    let mut conditions = Vec::new();
    if let Some(where_clause) = where_clause {
        // The predicate is written against the semantic names, so each
        // dimension/fact reference is replaced by its definition.
        let predicate = substitute_names(where_clause, &definition)?;
        conditions.push(format!("({predicate})"));
    }
    let mut sql = format!("SELECT {} FROM {}", select.join(", "), from);
    if !conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&conditions.join(" AND "));
    }
    if !requested_metrics.is_empty() {
        let grouping = requested_dimensions
            .iter()
            .chain(&requested_facts)
            .map(|selection| format!("({})", selection.expr))
            .collect::<Vec<_>>();
        if grouping.is_empty() {
            // Aggregating without dimensions yields a single row.
        } else {
            sql.push_str(" GROUP BY ");
            sql.push_str(&grouping.join(", "));
        }
    }

    let statements = Parser::parse_sql(&SnowflakeDialect {}, &format!("SELECT * FROM ({sql})"))
        .map_err(|error| {
            EmulatorError::Sql(format!(
                "semantic view '{view}' produced invalid SQL: {error}"
            ))
        })?;
    let datafusion::sql::sqlparser::ast::Statement::Query(query) =
        statements.into_iter().next().expect("one statement")
    else {
        return Err(EmulatorError::Sql(
            "semantic view expansion failed".to_string(),
        ));
    };
    let datafusion::sql::sqlparser::ast::SetExpr::Select(inner) = *query.body else {
        return Err(EmulatorError::Sql(
            "semantic view expansion failed".to_string(),
        ));
    };
    let TableFactor::Derived { subquery, .. } =
        inner.from.into_iter().next().expect("one table").relation
    else {
        return Err(EmulatorError::Sql(
            "semantic view expansion failed".to_string(),
        ));
    };
    *factor = TableFactor::Derived {
        lateral: false,
        subquery,
        alias: alias.clone().or_else(|| {
            Some(datafusion::sql::sqlparser::ast::TableAlias {
                explicit: false,
                name: datafusion::sql::sqlparser::ast::Ident::new(view),
                columns: Vec::new(),
                at: None,
            })
        }),
        sample: None,
    };
    Ok(())
}

/// Replace references to facts and dimensions in a predicate with their
/// expressions, which is how `WHERE` addresses a semantic view.
fn substitute_names(
    expression: &Expr,
    definition: &SemanticViewDefinition,
) -> Result<Expr, EmulatorError> {
    use datafusion::sql::sqlparser::ast::visit_expressions_mut;
    let mut expression = expression.clone();
    let _ = visit_expressions_mut(&mut expression, |expr| -> std::ops::ControlFlow<()> {
        let name = match expr {
            Expr::Identifier(ident) => Some(ident.value.clone()),
            Expr::CompoundIdentifier(idents) => idents.last().map(|ident| ident.value.clone()),
            _ => None,
        };
        let Some(name) = name else {
            return std::ops::ControlFlow::Continue(());
        };
        let Some(named) = definition.definition(&name) else {
            return std::ops::ControlFlow::Continue(());
        };
        if let Some(replacement) = parse_expression(&named.expr) {
            *expr = replacement;
        }
        std::ops::ControlFlow::Continue(())
    });
    Ok(expression)
}

fn parse_expression(sql: &str) -> Option<Expr> {
    let statements = Parser::parse_sql(&SnowflakeDialect {}, &format!("SELECT {sql}")).ok()?;
    let datafusion::sql::sqlparser::ast::Statement::Query(query) = statements.into_iter().next()?
    else {
        return None;
    };
    let datafusion::sql::sqlparser::ast::SetExpr::Select(select) = *query.body else {
        return None;
    };
    match select.projection.into_iter().next()? {
        datafusion::sql::sqlparser::ast::SelectItem::UnnamedExpr(expr) => Some(expr),
        datafusion::sql::sqlparser::ast::SelectItem::ExprWithAlias { expr, .. } => Some(expr),
        _ => None,
    }
}

struct Selection {
    expr: String,
    output: String,
}

fn requested(
    session: &Session,
    expressions: &[Expr],
    definitions: &[NamedDefinition],
    clause: &str,
) -> Result<Vec<Selection>, EmulatorError> {
    let _ = session;
    let mut selections = Vec::new();
    for expression in expressions {
        let (name, alias): (&Expr, Option<String>) = (expression, None);
        let name = expression_name(name)
            .ok_or_else(|| EmulatorError::Sql(format!("SEMANTIC_VIEW {clause} expects a name")))?;
        let definition = definitions
            .iter()
            .find(|definition| {
                definition.name.eq_ignore_ascii_case(&name)
                    || format!("{}.{}", definition.owner, definition.name)
                        .eq_ignore_ascii_case(&name)
            })
            .ok_or_else(|| {
                EmulatorError::InvalidIdentifier(format!(
                    "invalid identifier '{name}' in SEMANTIC_VIEW {clause}"
                ))
            })?;
        selections.push(Selection {
            expr: definition.expr.clone(),
            output: alias.unwrap_or_else(|| name.clone()),
        });
    }
    Ok(selections)
}

fn expression_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => Some(ident.value.clone()),
        Expr::CompoundIdentifier(idents) => {
            idents.last().map(|ident| ident.value.clone()).or_else(|| {
                Some(
                    idents
                        .iter()
                        .map(|i| i.value.clone())
                        .collect::<Vec<_>>()
                        .join("."),
                )
            })
        }
        Expr::Value(value) => Some(value.to_string().trim_matches('\'').to_string()),
        _ => None,
    }
}

/// `FROM table AS alias JOIN table AS alias ON …`, following the relationships.
fn join_clause(definition: &SemanticViewDefinition) -> Result<String, EmulatorError> {
    let mut sql = String::new();
    let quote = |name: &str| ident::quote(name).to_string();
    let mut joined: Vec<&LogicalTable> = vec![&definition.tables[0]];
    sql.push_str(&format!(
        "{} AS {}",
        definition.tables[0].table,
        quote(&definition.tables[0].alias)
    ));
    while joined.len() < definition.tables.len() {
        let next = definition
            .tables
            .iter()
            .find(|table| {
                !joined
                    .iter()
                    .any(|joined| joined.alias.eq_ignore_ascii_case(&table.alias))
                    && definition.relationships.iter().any(|relationship| {
                        (relationship.from_alias.eq_ignore_ascii_case(&table.alias)
                            && joined.iter().any(|joined| {
                                joined.alias.eq_ignore_ascii_case(&relationship.to_alias)
                            }))
                            || (relationship.to_alias.eq_ignore_ascii_case(&table.alias)
                                && joined.iter().any(|joined| {
                                    joined.alias.eq_ignore_ascii_case(&relationship.from_alias)
                                }))
                    })
            })
            .ok_or_else(|| {
                EmulatorError::Sql(
                    "semantic view: no RELATIONSHIPS connect all of its tables".to_string(),
                )
            })?;
        let conditions = definition
            .relationships
            .iter()
            .filter(|relationship| {
                (relationship.from_alias.eq_ignore_ascii_case(&next.alias)
                    && joined
                        .iter()
                        .any(|joined| joined.alias.eq_ignore_ascii_case(&relationship.to_alias)))
                    || (relationship.to_alias.eq_ignore_ascii_case(&next.alias)
                        && joined.iter().any(|joined| {
                            joined.alias.eq_ignore_ascii_case(&relationship.from_alias)
                        }))
            })
            .flat_map(|relationship| {
                relationship
                    .from_columns
                    .iter()
                    .zip(&relationship.to_columns)
                    .map(|(from, to)| {
                        format!(
                            "{}.{} = {}.{}",
                            quote(&relationship.from_alias),
                            quote(from),
                            quote(&relationship.to_alias),
                            quote(to)
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        if conditions.is_empty() {
            return Err(EmulatorError::Sql(format!(
                "semantic view: no relationship joins the table '{}'",
                next.alias
            )));
        }
        sql.push_str(&format!(
            " JOIN {} AS {} ON {}",
            next.table,
            quote(&next.alias),
            conditions.join(" AND ")
        ));
        joined.push(next);
    }
    Ok(sql)
}

fn resolve(name: &str, session: &Session) -> Result<(String, String, String), EmulatorError> {
    let parts = name
        .split('.')
        .map(|part| part.trim().trim_matches('"').to_string())
        .collect::<Vec<_>>();
    Ok(match parts.as_slice() {
        [name] => (
            session.database.clone(),
            session.schema.clone(),
            name.clone(),
        ),
        [schema, name] => (session.database.clone(), schema.clone(), name.clone()),
        [database, schema, name] => (database.clone(), schema.clone(), name.clone()),
        _ => {
            return Err(EmulatorError::InvalidIdentifier(name.to_string()));
        }
    })
}

/// `SELECT … FROM SEMANTIC_VIEW(…)` is planned as a table; the projection of the
/// expanded derived table is `SelectItem`s of the requested names.
#[allow(
    dead_code,
    reason = "the parameter types are what keeps `SelectItem` and `TableWithJoins` imported"
)]
fn unused(items: &[SelectItem], tables: &[TableWithJoins]) {
    let _ = (items, tables);
}
