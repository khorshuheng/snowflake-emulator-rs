//! Snowflake query-syntax normalisation.
//!
//! DataFusion plans a subset of Snowflake's `SELECT` surface, and `sqlparser`'s
//! Snowflake dialect parses rather more than DataFusion can plan. Statements are
//! therefore normalised here, *before* the other rewrites, so that the planner
//! only ever sees syntax it understands:
//!
//! * `SELECT * RENAME ...` — expanded from the resolved row source.
//! * `ORDER BY ALL` — expanded to the select list, as documented in
//!   <https://docs.snowflake.com/en/sql-reference/constructs/order-by>.
//! * `TOP <n> [PERCENT] [WITH TIES]` and `FETCH ... [PERCENT|WITH TIES]` —
//!   rewritten to `LIMIT` or to a row-number wrapper.
//! * `MINUS` — Snowflake documents it as a synonym of `EXCEPT`
//!   (<https://docs.snowflake.com/en/sql-reference/operators-query>).
//! * `$<col_position>` — resolved against the `FROM` columns.
//! * `COLLATE` — accepted and dropped: the emulator has no collation support,
//!   so ordering stays byte-wise (documented in the README).
//!
//! The module also owns the column resolution the other rewrites need:
//! [`relation_columns`] answers "what columns does this row source produce?",
//! which is what wildcard expansion has to use instead of the base table's
//! catalog columns.

use std::collections::HashMap;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, Fetch, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, GroupByExpr, Ident, LimitClause, NullTreatment, ObjectName, OrderBy,
    OrderByExpr, OrderByKind, Query, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr,
    SetOperator, Statement, TableAlias, TableFactor, TableWithJoins, Top, TopQuantity, Value,
    VisitMut, VisitorMut, WildcardAdditionalOptions, WindowSpec, WindowType,
    visit_expressions,
};
use datafusion::sql::sqlparser::ast::{
    ExcludeSelectItem, IlikeSelectItem, RenameSelectItem, ReplaceSelectElement,
};

use crate::catalog::SnowflakeTable;
use crate::engine::session::Session;
use crate::error::EmulatorError;
use crate::model::ident;
use crate::model::types::HIDDEN_PREFIX;

/// Columns of one row source, in the order `SELECT *` returns them.
#[derive(Debug, Clone, Default)]
pub struct Relation {
    /// Alias (or table name) used to qualify the columns, when there is one.
    pub qualifier: Option<String>,
    pub columns: Vec<String>,
}

/// `WITH` bindings visible to the query being rewritten.
#[derive(Debug, Clone, Default)]
pub struct Scope {
    ctes: HashMap<String, Vec<String>>,
}

impl Scope {
    fn cte(&self, name: &str) -> Option<&Vec<String>> {
        self.ctes.get(&name.to_lowercase())
    }
}

/// `SELECT ... INTO :var` cannot even be parsed (the `:` binding is Snowflake
/// Scripting syntax), so it is recognised from the statement text.
pub fn select_into_variable(sql: &str) -> bool {
    let characters: Vec<char> = sql.chars().collect();
    let mut index = 0;
    let mut quote: Option<char> = None;
    while index < characters.len() {
        let character = characters[index];
        if let Some(open) = quote {
            if character == open {
                quote = None;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' | '"' => {
                quote = Some(character);
                index += 1;
            }
            '-' if characters.get(index + 1) == Some(&'-') => {
                while index < characters.len() && characters[index] != '\n' {
                    index += 1;
                }
            }
            '/' if characters.get(index + 1) == Some(&'*') => {
                index += 2;
                while index + 1 < characters.len()
                    && !(characters[index] == '*' && characters[index + 1] == '/')
                {
                    index += 1;
                }
                index += 2;
            }
            _ if character.is_ascii_alphabetic() || character == '_' => {
                let start = index;
                while index < characters.len()
                    && (characters[index].is_ascii_alphanumeric() || characters[index] == '_')
                {
                    index += 1;
                }
                let word = characters[start..index].iter().collect::<String>();
                if word.eq_ignore_ascii_case("into") {
                    let mut lookahead = index;
                    while lookahead < characters.len() && characters[lookahead].is_whitespace() {
                        lookahead += 1;
                    }
                    if characters.get(lookahead) == Some(&':') {
                        return true;
                    }
                }
            }
            _ => index += 1,
        }
    }
    false
}

/// Rewrite every `SELECT` in a statement into planner-friendly syntax.
pub async fn rewrite_statement(
    session: &Session,
    statement: &mut Statement,
) -> Result<(), EmulatorError> {
    match statement {
        Statement::Query(query) => rewrite_query(session, query, &Scope::default()).await,
        _ => Ok(()),
    }
}

fn rewrite_query<'a>(
    session: &'a Session,
    query: &'a mut Query,
    outer_scope: &'a Scope,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EmulatorError>> + Send + 'a>>
{
    Box::pin(async move {
    let mut scope = outer_scope.clone();
    if let Some(with) = query.with.as_mut() {
        for cte in &mut with.cte_tables {
            rewrite_query(session, &mut cte.query, &scope).await?;
            let name = cte.alias.name.value.clone();
            let columns = if cte.alias.columns.is_empty() {
                query_output_columns(session, &cte.query, &scope)
                    .await
                    .unwrap_or_default()
            } else {
                cte.alias
                    .columns
                    .iter()
                    .map(|column| column.name.value.clone())
                    .collect()
            };
            scope.ctes.insert(name.to_lowercase(), columns);
        }
    }

    // The body is moved out so the query-level clauses (`ORDER BY`, `LIMIT`) can
    // be rewritten without aliasing the `SELECT` borrowed from it.
    let mut body = std::mem::replace(&mut *query.body, SetExpr::Select(Box::new(plain_select())));
    rewrite_set_expr(session, &mut body, &scope).await?;
    let mut consumed = false;
    if let SetExpr::Select(select) = &mut body {
        consumed = apply_top(session, query, select, &scope).await?;
        if !consumed {
            apply_fetch(session, query, select, &scope).await?;
            apply_order_by_all(select, query.order_by.as_mut())?;
        }
    }
    if !consumed {
        if let SetExpr::Select(select) = &body {
            rewrite_order_by_positions(session, select, query, &scope).await;
        }
        *query.body = body;
    }
    strip_collate_query(query);
    Ok(())
    })
}

async fn rewrite_set_expr(
    session: &Session,
    body: &mut SetExpr,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    match body {
        SetExpr::Select(select) => rewrite_select(session, select, scope).await,
        SetExpr::SetOperation {
            op, left, right, ..
        } => {
            if matches!(op, SetOperator::Minus) {
                *op = SetOperator::Except;
            }
            Box::pin(rewrite_set_expr(session, left, scope)).await?;
            Box::pin(rewrite_set_expr(session, right, scope)).await
        }
        SetExpr::Query(query) => Box::pin(rewrite_query(session, query, scope)).await,
        SetExpr::Values(values) => {
            strip_collate_values(&mut values.rows);
            Ok(())
        }
        _ => Ok(()),
    }
}

async fn rewrite_select(
    session: &Session,
    select: &mut Select,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    rewrite_from(session, &mut select.from, scope).await?;
    reject_select_into(select)?;
    expand_wildcards(session, select, scope).await?;
    rewrite_column_positions(session, select, scope).await;
    strip_collate_select(select);
    Ok(())
}

async fn rewrite_from(
    session: &Session,
    from: &mut [TableWithJoins],
    scope: &Scope,
) -> Result<(), EmulatorError> {
    for element in from.iter_mut() {
        rewrite_factor(session, &mut element.relation, scope).await?;
        for join in &mut element.joins {
            rewrite_factor(session, &mut join.relation, scope).await?;
        }
    }
    Ok(())
}

fn rewrite_factor<'a>(
    session: &'a Session,
    factor: &'a mut TableFactor,
    scope: &'a Scope,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EmulatorError>> + Send + 'a>>
{
    Box::pin(async move {
        match factor {
            TableFactor::Derived { subquery, .. } => rewrite_query(session, subquery, scope).await,
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                rewrite_factor(session, &mut table_with_joins.relation, scope).await?;
                for join in &mut table_with_joins.joins {
                    rewrite_factor(session, &mut join.relation, scope).await?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    })
}

/// `SELECT ... INTO :var` is Snowflake Scripting only
/// (<https://docs.snowflake.com/en/sql-reference/constructs/into>), and the
/// emulator has no scripting runtime.
fn reject_select_into(select: &mut Select) -> Result<(), EmulatorError> {
    if select.into.take().is_some() {
        return Err(EmulatorError::Unsupported(
            "SELECT ... INTO is only valid inside Snowflake Scripting, which this emulator does \
             not implement"
                .to_string(),
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Row-source columns
// ---------------------------------------------------------------------------

/// Columns produced by a row source, or `None` when they cannot be resolved
/// without planning (table functions other than `FLATTEN`, semantic views, …).
pub async fn relation_columns(
    session: &Session,
    factor: &TableFactor,
    scope: &Scope,
) -> Option<Relation> {
    match factor {
        TableFactor::Table {
            name, alias, args, ..
        } => {
            if args.is_some() {
                return None;
            }
            let columns = match scope.cte(&object_name_last(name)) {
                Some(columns) => columns.clone(),
                None => table_columns(session, name).await?,
            };
            Some(Relation {
                qualifier: Some(
                    alias
                        .as_ref()
                        .map(|alias| alias.name.value.clone())
                        .unwrap_or_else(|| object_name_last(name)),
                ),
                columns: apply_alias_columns(columns, alias.as_ref()),
            })
        }
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            // `FROM (VALUES ...) AS v(a, b)` is a derived table over a `VALUES`
            // body; its column names only exist in the alias.
            let columns = match query_output_columns(session, subquery, scope).await {
                Some(columns) => columns,
                None => alias
                    .as_ref()
                    .map(|alias| {
                        alias
                            .columns
                            .iter()
                            .map(|column| column.name.value.clone())
                            .collect()
                    })
                    .unwrap_or_default(),
            };
            Some(Relation {
                qualifier: alias.as_ref().map(|alias| alias.name.value.clone()),
                columns: apply_alias_columns(columns, alias.as_ref()),
            })
        }
        TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            let mut relation =
                Box::pin(relation_columns(session, &table_with_joins.relation, scope)).await?;
            for join in &table_with_joins.joins {
                let joined = Box::pin(relation_columns(session, &join.relation, scope)).await?;
                relation.columns.extend(joined.columns);
            }
            if let Some(alias) = alias {
                relation.qualifier = Some(alias.name.value.clone());
            }
            Some(relation)
        }
        TableFactor::Function { name, alias, .. } => {
            if !object_name_last(name).eq_ignore_ascii_case("flatten") {
                return None;
            }
            Some(Relation {
                qualifier: alias.as_ref().map(|alias| alias.name.value.clone()),
                columns: apply_alias_columns(flatten_columns(), alias.as_ref()),
            })
        }
        TableFactor::TableFunction { expr, alias } => {
            let Expr::Function(function) = expr else {
                return None;
            };
            if !object_name_last(&function.name).eq_ignore_ascii_case("flatten") {
                return None;
            }
            Some(Relation {
                qualifier: alias.as_ref().map(|alias| alias.name.value.clone()),
                columns: apply_alias_columns(flatten_columns(), alias.as_ref()),
            })
        }
        _ => None,
    }
}

/// The columns `FLATTEN` returns, in Snowflake's order.
fn flatten_columns() -> Vec<String> {
    ["seq", "key", "path", "index", "value", "this"]
        .iter()
        .map(|name| name.to_string())
        .collect()
}

fn apply_alias_columns(columns: Vec<String>, alias: Option<&TableAlias>) -> Vec<String> {
    match alias {
        Some(alias) if !alias.columns.is_empty() => alias
            .columns
            .iter()
            .map(|column| column.name.value.clone())
            .collect(),
        _ => columns,
    }
}

/// Every source of a `FROM` clause, in `SELECT *` order.
pub async fn from_columns(
    session: &Session,
    from: &[TableWithJoins],
    scope: &Scope,
) -> Option<Vec<Relation>> {
    let mut relations = Vec::new();
    for element in from {
        relations.push(Box::pin(relation_columns(session, &element.relation, scope)).await?);
        for join in &element.joins {
            relations.push(Box::pin(relation_columns(session, &join.relation, scope)).await?);
        }
    }
    Some(relations)
}

/// Visible column names of one row source: the base table's, or the derived
/// table's own projection when the source is a subquery.
pub async fn visible_relation_columns(
    session: &Session,
    factor: &TableFactor,
) -> Option<Vec<String>> {
    relation_columns(session, factor, &Scope::default())
        .await
        .map(|relation| relation.columns)
}

/// Resolve a table name against the session and return its visible columns.
async fn table_columns(session: &Session, name: &ObjectName) -> Option<Vec<String>> {
    let parts = object_name_parts(name);
    let (database, schema, table) = match parts.as_slice() {
        [table] => (
            session.database.clone(),
            session.schema.clone(),
            table.clone(),
        ),
        [schema, table] => (session.database.clone(), schema.clone(), table.clone()),
        [database, schema, table] => (database.clone(), schema.clone(), table.clone()),
        _ => return None,
    };
    let provider = session
        .table_provider(&database, &schema, &table)
        .await
        .ok()?;
    if let Some(snowflake) = (provider.as_ref() as &dyn std::any::Any).downcast_ref::<SnowflakeTable>() {
        return Some(
            snowflake
                .columns()
                .iter()
                .map(|column| column.name.clone())
                .collect(),
        );
    }
    Some(
        provider
            .schema()
            .fields()
            .iter()
            .filter(|field| !field.name().starts_with(HIDDEN_PREFIX))
            .map(|field| field.name().clone())
            .collect(),
    )
}

/// Output columns of a query, as a `SELECT *` over it would see them.
pub async fn query_output_columns(
    session: &Session,
    query: &Query,
    scope: &Scope,
) -> Option<Vec<String>> {
    match query.body.as_ref() {
        SetExpr::Select(select) => select_output_columns(session, select, scope).await,
        SetExpr::SetOperation { left, .. } => match left.as_ref() {
            SetExpr::Select(select) => select_output_columns(session, select, scope).await,
            SetExpr::Query(query) => Box::pin(query_output_columns(session, query, scope)).await,
            _ => None,
        },
        SetExpr::Query(query) => Box::pin(query_output_columns(session, query, scope)).await,
        _ => None,
    }
}

async fn select_output_columns(
    session: &Session,
    select: &Select,
    scope: &Scope,
) -> Option<Vec<String>> {
    let mut columns = Vec::new();
    for (index, item) in select.projection.iter().enumerate() {
        match item {
            SelectItem::Wildcard(options) if is_plain_wildcard(options) => {
                let relations = from_columns(session, &select.from, scope).await?;
                for relation in relations {
                    columns.extend(relation.columns);
                }
            }
            SelectItem::QualifiedWildcard(kind, options) if is_plain_wildcard(options) => {
                let qualifier = match kind {
                    SelectItemQualifiedWildcardKind::ObjectName(name) => object_name_last(name),
                    SelectItemQualifiedWildcardKind::Expr(_) => return None,
                };
                let relations = from_columns(session, &select.from, scope).await?;
                let relation = relations
                    .into_iter()
                    .find(|relation| relation.qualifier.as_deref() == Some(qualifier.as_str()))?;
                columns.extend(relation.columns);
            }
            SelectItem::UnnamedExpr(expr) => {
                columns.push(expr_output_name(expr).unwrap_or_else(|| format!("column_{index}")));
            }
            SelectItem::ExprWithAlias { alias, .. } => columns.push(alias.value.clone()),
            SelectItem::ExprWithAliases { aliases, .. } => {
                columns.extend(aliases.iter().map(|alias| alias.value.clone()));
            }
            _ => return None,
        }
    }
    Some(columns)
}

fn is_plain_wildcard(options: &WildcardAdditionalOptions) -> bool {
    options.opt_ilike.is_none()
        && options.opt_exclude.is_none()
        && options.opt_except.is_none()
        && options.opt_replace.is_none()
        && options.opt_rename.is_none()
        && options.opt_alias.is_none()
}

fn expr_output_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => Some(ident.value.clone()),
        Expr::CompoundIdentifier(idents) => idents.last().map(|ident| ident.value.clone()),
        Expr::Function(function) => Some(object_name_last(&function.name)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// SELECT * RENAME ...
// ---------------------------------------------------------------------------

async fn expand_wildcards(
    session: &Session,
    select: &mut Select,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    if !select.projection.iter().any(has_wildcard_options) {
        return Ok(());
    }
    let relations = from_columns(session, &select.from, scope)
        .await
        .ok_or_else(|| unresolvable_rename())?;
    if relations.iter().all(|relation| relation.columns.is_empty()) {
        return Err(unresolvable_rename());
    }
    let multiple = relations.len() > 1;
    let mut expanded = Vec::with_capacity(select.projection.len());
    for item in std::mem::take(&mut select.projection) {
        let (kind, options) = match item {
            SelectItem::Wildcard(options) => (None, options),
            SelectItem::QualifiedWildcard(kind, options) => (Some(kind), options),
            other => {
                expanded.push(other);
                continue;
            }
        };
        let selected: Vec<(Option<String>, String)> = match &kind {
            None => relations
                .iter()
                .flat_map(|relation| {
                    relation
                        .columns
                        .iter()
                        .map(|column| (relation.qualifier.clone(), column.clone()))
                })
                .collect(),
            Some(SelectItemQualifiedWildcardKind::ObjectName(name)) => {
                let qualifier = object_name_last(name);
                let relation = relations
                    .iter()
                    .find(|relation| relation.qualifier.as_deref() == Some(qualifier.as_str()))
                    .ok_or_else(|| {
                        EmulatorError::InvalidIdentifier(format!(
                            "invalid identifier '{qualifier}' in SELECT {qualifier}.*"
                        ))
                    })?;
                relation
                    .columns
                    .iter()
                    .map(|column| (relation.qualifier.clone(), column.clone()))
                    .collect()
            }
            Some(SelectItemQualifiedWildcardKind::Expr(_)) => {
                return Err(EmulatorError::Unsupported(
                    "SELECT <expr>.* RENAME is not supported".to_string(),
                ));
            }
        };
        expanded.extend(expand_wildcard_items(&selected, &options, multiple)?);
    }
    select.projection = expanded;
    Ok(())
}

fn unresolvable_rename() -> EmulatorError {
    EmulatorError::Unsupported(
        "SELECT * with ILIKE / EXCLUDE / REPLACE / RENAME needs the row source's column list, \
         which cannot be resolved for this FROM clause"
            .to_string(),
    )
}

fn has_wildcard_options(item: &SelectItem) -> bool {
    match item {
        SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) => {
            !is_plain_wildcard(options)
        }
        _ => false,
    }
}

/// Apply `ILIKE` / `EXCLUDE` / `REPLACE` / `RENAME` to one wildcard's columns,
/// in the order the documentation requires: `ILIKE`, `EXCLUDE`, `REPLACE`,
/// `RENAME` (<https://docs.snowflake.com/en/sql-reference/sql/select>).
fn expand_wildcard_items(
    columns: &[(Option<String>, String)],
    options: &WildcardAdditionalOptions,
    multiple_relations: bool,
) -> Result<Vec<SelectItem>, EmulatorError> {
    let mut columns: Vec<(Option<String>, String)> = columns.to_vec();

    if options.opt_exclude.is_some() && options.opt_ilike.is_some() {
        return Err(EmulatorError::Unsupported(
            "ILIKE and EXCLUDE cannot be combined in one SELECT *".to_string(),
        ));
    }
    if let Some(ilike) = options.opt_ilike.as_ref() {
        columns = apply_ilike(columns, ilike);
        if columns.is_empty() {
            return Err(EmulatorError::Sql(
                "001080 (42601): SELECT with no columns".to_string(),
            ));
        }
    }
    if let Some(exclude) = options.opt_exclude.as_ref() {
        columns = apply_exclude(columns, exclude)?;
    }
    let replacements: Vec<ReplaceSelectElement> = options
        .opt_replace
        .as_ref()
        .map(|replace| replace.items.iter().map(|item| (**item).clone()).collect())
        .unwrap_or_default();
    let renames = renames(options.opt_rename.as_ref());

    let mut items = Vec::with_capacity(columns.len());
    for (qualifier, column) in columns {
        // REPLACE substitutes the value; RENAME then renames the (possibly
        // replaced) output column. Both may apply to the same column.
        let replaced = replacements
            .iter()
            .find(|replacement| replacement.column_name.value.eq_ignore_ascii_case(&column))
            .map(|replacement| replacement.expr.clone());
        let renamed = renames
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(&column))
            .map(|(_, renamed)| renamed.clone());
        let expr = replaced.unwrap_or_else(|| {
            column_ident(qualifier.as_deref(), &column, multiple_relations)
        });
        match renamed {
            Some(renamed) => items.push(SelectItem::ExprWithAlias {
                expr,
                alias: ident::quote(&renamed),
            }),
            None if !matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) => {
                items.push(SelectItem::ExprWithAlias {
                    expr,
                    alias: ident::quote(&column),
                });
            }
            None => items.push(SelectItem::UnnamedExpr(expr)),
        }
    }
    Ok(items)
}

/// A column reference for an expanded wildcard. Qualified when the `FROM` has
/// more than one source, bare otherwise so the output keeps its plain name.
fn column_ident(qualifier: Option<&str>, column: &str, multiple_relations: bool) -> Expr {
    match qualifier {
        Some(qualifier) if multiple_relations => Expr::CompoundIdentifier(vec![
            ident::quote(qualifier),
            ident::quote(column),
        ]),
        _ => Expr::Identifier(ident::quote(column)),
    }
}

fn renames(rename: Option<&RenameSelectItem>) -> Vec<(String, String)> {
    match rename {
        None => Vec::new(),
        Some(RenameSelectItem::Single(rename)) => {
            vec![(rename.ident.value.clone(), rename.alias.value.clone())]
        }
        Some(RenameSelectItem::Multiple(renames)) => renames
            .iter()
            .map(|rename| (rename.ident.value.clone(), rename.alias.value.clone()))
            .collect(),
    }
}

fn apply_ilike(
    columns: Vec<(Option<String>, String)>,
    ilike: &IlikeSelectItem,
) -> Vec<(Option<String>, String)> {
    let pattern = ilike.pattern.to_lowercase();
    columns
        .into_iter()
        .filter(|(_, column)| like_matches(&pattern, &column.to_lowercase()))
        .collect()
}

/// Snowflake `ILIKE` wildcards: `_` matches one character, `%` any sequence.
fn like_matches(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    let mut states = vec![vec![false; text.len() + 1]; pattern.len() + 1];
    states[0][0] = true;
    for index in 1..=pattern.len() {
        if pattern[index - 1] == '%' {
            states[index][0] = states[index - 1][0];
        }
    }
    for index in 1..=pattern.len() {
        for position in 1..=text.len() {
            states[index][position] = match pattern[index - 1] {
                '%' => states[index - 1][position] || states[index][position - 1],
                '_' => states[index - 1][position - 1],
                character => states[index - 1][position - 1] && character == text[position - 1],
            };
        }
    }
    states[pattern.len()][text.len()]
}

fn apply_exclude(
    columns: Vec<(Option<String>, String)>,
    exclude: &ExcludeSelectItem,
) -> Result<Vec<(Option<String>, String)>, EmulatorError> {
    let excluded: Vec<String> = match exclude {
        ExcludeSelectItem::Single(name) => vec![object_name_last(name)],
        ExcludeSelectItem::Multiple(names) => {
            names.iter().map(object_name_last).collect()
        }
    };
    for name in &excluded {
        if !columns
            .iter()
            .any(|(_, column)| column.eq_ignore_ascii_case(name))
        {
            return Err(EmulatorError::InvalidIdentifier(format!(
                "invalid identifier '{name}' in SELECT * EXCLUDE"
            )));
        }
    }
    Ok(columns
        .into_iter()
        .filter(|(_, column)| !excluded.iter().any(|name| name.eq_ignore_ascii_case(column)))
        .collect())
}

// ---------------------------------------------------------------------------
// ORDER BY ALL
// ---------------------------------------------------------------------------

fn apply_order_by_all(
    select: &Select,
    order_by: Option<&mut OrderBy>,
) -> Result<(), EmulatorError> {
    let Some(order_by) = order_by else {
        return Ok(());
    };
    let options = match &order_by.kind {
        OrderByKind::All(options) => options.clone(),
        // `SnowflakeDialect` does not enable `supports_order_by_all`, so
        // `ORDER BY ALL` arrives as a bare `all` identifier.
        OrderByKind::Expressions(expressions)
            if expressions.len() == 1
                && expressions[0].with_fill.is_none()
                && is_all_identifier(&expressions[0].expr) =>
        {
            expressions[0].options.clone()
        }
        _ => return Ok(()),
    };
    if select
        .projection
        .iter()
        .any(|item| projection_has_aggregate(item))
    {
        // Snowflake: "You cannot specify ORDER BY ALL if a column in the SELECT
        // list uses an aggregate function."
        return Err(EmulatorError::Sql(
            "001020 (42601): ORDER BY ALL is not allowed with an aggregate function in the \
             SELECT list"
                .to_string(),
        ));
    }
    let mut expressions = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        let expr = match item {
            SelectItem::ExprWithAlias { alias, .. } => Expr::Identifier(alias.clone()),
            SelectItem::UnnamedExpr(expr) => expr.clone(),
            SelectItem::ExprWithAliases { aliases, .. } => match aliases.first() {
                Some(alias) => Expr::Identifier(alias.clone()),
                None => continue,
            },
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                return Err(EmulatorError::Unsupported(
                    "ORDER BY ALL with a wildcard projection is not supported".to_string(),
                ));
            }
        };
        expressions.push(OrderByExpr {
            expr,
            options: options.clone(),
            with_fill: None,
        });
    }
    order_by.kind = OrderByKind::Expressions(expressions);
    Ok(())
}

fn is_all_identifier(expr: &Expr) -> bool {
    matches!(expr, Expr::Identifier(ident)
        if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("all"))
}

fn projection_has_aggregate(item: &SelectItem) -> bool {
    let mut found = false;
    let _ = visit_expressions(item, |expr| {
        if let Expr::Function(function) = expr
            && function.over.is_none()
            && !function.within_group.is_empty()
        {
            found = true;
        }
        if let Expr::Function(function) = expr
            && function.over.is_none()
            && is_aggregate_name(&object_name_last(&function.name))
        {
            found = true;
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

fn is_aggregate_name(name: &str) -> bool {
    matches!(
        name.to_uppercase().as_str(),
        "COUNT"
            | "SUM"
            | "AVG"
            | "MIN"
            | "MAX"
            | "MEDIAN"
            | "STDDEV"
            | "STDDEV_POP"
            | "STDDEV_SAMP"
            | "VARIANCE"
            | "VAR_POP"
            | "VAR_SAMP"
            | "ARRAY_AGG"
            | "OBJECT_AGG"
            | "LISTAGG"
            | "ANY_VALUE"
            | "APPROX_COUNT_DISTINCT"
    )
}

// ---------------------------------------------------------------------------
// TOP / FETCH
// ---------------------------------------------------------------------------

const HIDDEN_TOP_ROW: &str = "__sf_hidden_top_row";
const HIDDEN_TOP_TIES: &str = "__sf_hidden_top_ties";
const HIDDEN_TOP_TOTAL: &str = "__sf_hidden_top_total";
const HIDDEN_TOP_KEY: &str = "__sf_hidden_top_key_";
const TOP_ALIAS: &str = "__sf_hidden_top";

/// Returns `true` when the query was replaced by a row-number wrapper, in which
/// case the caller must not write the old body back.
async fn apply_top(
    session: &Session,
    query: &mut Query,
    select: &mut Select,
    scope: &Scope,
) -> Result<bool, EmulatorError> {
    let Some(top) = select.top.take() else {
        return Ok(false);
    };
    let quantity = top_quantity(&top)?;
    let keys = order_by_keys(query.order_by.as_ref());
    apply_row_limit(
        session,
        query,
        select,
        scope,
        quantity,
        top.percent,
        top.with_ties,
        keys,
    )
    .await
}

async fn apply_fetch(
    session: &Session,
    query: &mut Query,
    select: &mut Select,
    scope: &Scope,
) -> Result<(), EmulatorError> {
    let Some(fetch) = query.fetch.take() else {
        return Ok(());
    };
    let Fetch {
        with_ties,
        percent,
        quantity,
    } = fetch;
    let count = match quantity.as_ref() {
        Some(expr) => integer_quantity(expr)?,
        None => Some(1),
    };
    if with_ties || percent {
        let keys = order_by_keys(query.order_by.as_ref());
        apply_row_limit(
            session,
            query,
            select,
            scope,
            count,
            percent,
            with_ties,
            keys,
        )
        .await?;
        return Ok(());
    }
    set_limit(query, count.map(|count| number(count.to_string())));
    Ok(())
}

fn order_by_keys(order_by: Option<&OrderBy>) -> Vec<OrderByExpr> {
    match order_by.map(|order_by| &order_by.kind) {
        Some(OrderByKind::Expressions(expressions)) => expressions.clone(),
        _ => Vec::new(),
    }
}

#[allow(clippy::too_many_arguments)]
async fn apply_row_limit(
    session: &Session,
    query: &mut Query,
    select: &mut Select,
    scope: &Scope,
    quantity: Option<u64>,
    percent: bool,
    with_ties: bool,
    keys: Vec<OrderByExpr>,
) -> Result<bool, EmulatorError> {
    let Some(quantity) = quantity else {
        return Ok(false);
    };
    if !percent && !with_ties {
        set_limit(query, Some(number(quantity.to_string())));
        return Ok(false);
    }
    let _ = (session, scope);
    wrap_with_row_number(query, select, quantity, percent, with_ties, keys)?;
    Ok(true)
}

/// Rewrite the enclosing query into
///
/// ```sql
/// SELECT * FROM (SELECT <projection>, <order keys>, <rank columns> FROM ...) t
///  WHERE <rank predicate> ORDER BY <keys>
/// ```
///
/// The rank and key columns are hidden (`__sf_hidden_*`) and stripped from the
/// result.
fn wrap_with_row_number(
    query: &mut Query,
    select: &Select,
    quantity: u64,
    percent: bool,
    with_ties: bool,
    keys: Vec<OrderByExpr>,
) -> Result<(), EmulatorError> {
    if select.distinct.is_some() {
        return Err(EmulatorError::Unsupported(
            "TOP ... PERCENT / WITH TIES combined with DISTINCT is not supported".to_string(),
        ));
    }
    let mut inner = select.clone();
    let mut inner_query = query.clone();
    inner_query.order_by = None;
    inner_query.limit_clause = None;
    inner_query.fetch = None;
    let mut outer_order = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let name = format!("{HIDDEN_TOP_KEY}{index}");
        inner.projection.push(SelectItem::ExprWithAlias {
            expr: key.expr.clone(),
            alias: Ident::new(&name),
        });
        outer_order.push(OrderByExpr {
            expr: Expr::Identifier(Ident::new(name)),
            options: key.options.clone(),
            with_fill: None,
        });
    }
    let window_order = keys;
    inner.projection.push(SelectItem::ExprWithAlias {
        expr: window_function("row_number", window_order.clone(), Vec::new()),
        alias: Ident::new(HIDDEN_TOP_ROW),
    });
    if with_ties {
        inner.projection.push(SelectItem::ExprWithAlias {
            expr: window_function("rank", window_order, Vec::new()),
            alias: Ident::new(HIDDEN_TOP_TIES),
        });
    }
    if percent {
        inner.projection.push(SelectItem::ExprWithAlias {
            expr: window_function("count", Vec::new(), Vec::new()),
            alias: Ident::new(HIDDEN_TOP_TOTAL),
        });
    }
    *inner_query.body = SetExpr::Select(Box::new(inner));
    let predicate = match (percent, with_ties) {
        (true, true) => ceiling_predicate(HIDDEN_TOP_TIES, quantity),
        (true, false) => ceiling_predicate(HIDDEN_TOP_ROW, quantity),
        (false, true) => comparison_predicate(HIDDEN_TOP_TIES, quantity),
        (false, false) => comparison_predicate(HIDDEN_TOP_ROW, quantity),
    };
    let mut select = plain_select();
    select.projection = vec![SelectItem::Wildcard(
        WildcardAdditionalOptions::default(),
    )];
    select.from = vec![TableWithJoins {
        relation: TableFactor::Derived {
            lateral: false,
            subquery: Box::new(inner_query),
            alias: Some(TableAlias {
                explicit: true,
                name: Ident::new(TOP_ALIAS),
                columns: Vec::new(),
                at: None,
            }),
            sample: None,
        },
        joins: Vec::new(),
    }];
    select.selection = Some(predicate);
    *query = Query {
        with: None,
        body: Box::new(SetExpr::Select(Box::new(select))),
        order_by: if outer_order.is_empty() {
            None
        } else {
            Some(OrderBy {
                kind: OrderByKind::Expressions(outer_order),
                interpolate: None,
            })
        },
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    };
    Ok(())
}

/// `rank <= n`
fn comparison_predicate(column: &str, quantity: u64) -> Expr {
    binary(
        Expr::Identifier(Ident::new(column)),
        BinaryOperator::LtEq,
        number(quantity.to_string()),
    )
}

/// `(rank - 1) * 100 < percent * total`, i.e. `rank <= ceil(percent/100 * total)`.
fn ceiling_predicate(column: &str, percent: u64) -> Expr {
    // Parenthesised so that rendering the statement and parsing it again (the
    // engine rewrites queries by string round-trip) keeps the intended tree.
    let rank = Expr::Nested(Box::new(binary(
        Expr::Nested(Box::new(binary(
            Expr::Identifier(Ident::new(column)),
            BinaryOperator::Minus,
            number("1"),
        ))),
        BinaryOperator::Multiply,
        number("100"),
    )));
    let threshold = Expr::Nested(Box::new(binary(
        number(percent.to_string()),
        BinaryOperator::Multiply,
        Expr::Identifier(Ident::new(HIDDEN_TOP_TOTAL)),
    )));
    binary(rank, BinaryOperator::Lt, threshold)
}

fn binary(left: Expr, op: BinaryOperator, right: Expr) -> Expr {
    Expr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }
}

fn number(text: impl Into<String>) -> Expr {
    Expr::Value(Value::Number(text.into(), false).into())
}

fn window_function(name: &str, order_by: Vec<OrderByExpr>, args: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: if args.is_empty() && name == "count" {
                vec![FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
            } else {
                args.into_iter()
                    .map(|expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)))
                    .collect()
            },
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None::<NullTreatment>,
        over: Some(WindowType::WindowSpec(WindowSpec {
            window_name: None,
            partition_by: Vec::new(),
            order_by,
            window_frame: None,
        })),
        within_group: Vec::new(),
    })
}

fn top_quantity(top: &Top) -> Result<Option<u64>, EmulatorError> {
    match &top.quantity {
        None => Ok(None),
        Some(TopQuantity::Constant(value)) => Ok(Some(*value)),
        Some(TopQuantity::Expr(expr)) => integer_quantity(expr),
    }
}

/// `NULL`, `''` and `$$$$` mean "no limit"
/// (<https://docs.snowflake.com/en/sql-reference/constructs/limit>).
fn integer_quantity(expr: &Expr) -> Result<Option<u64>, EmulatorError> {
    let Expr::Value(value) = expr else {
        return Err(EmulatorError::Sql(
            "invalid row count: expected a non-negative integer constant".to_string(),
        ));
    };
    match &value.value {
        Value::Number(text, _) => text.parse::<u64>().map(Some).map_err(|_| {
            EmulatorError::Sql(format!(
                "invalid row count '{text}': expected a non-negative integer"
            ))
        }),
        Value::Null => Ok(None),
        Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) if text.is_empty() => {
            Ok(None)
        }
        Value::DollarQuotedString(text) if text.value.is_empty() => Ok(None),
        other => Err(EmulatorError::Sql(format!(
            "invalid row count '{other}': expected a non-negative integer"
        ))),
    }
}

fn set_limit(query: &mut Query, limit: Option<Expr>) {
    let offset = match query.limit_clause.take() {
        Some(LimitClause::LimitOffset { offset, .. }) => offset,
        Some(other) => {
            query.limit_clause = Some(other);
            return;
        }
        None => None,
    };
    query.limit_clause = Some(LimitClause::LimitOffset {
        limit,
        offset,
        limit_by: Vec::new(),
    });
}

// ---------------------------------------------------------------------------
// $<col_position>
// ---------------------------------------------------------------------------

async fn rewrite_column_positions(session: &Session, select: &mut Select, scope: &Scope) {
    if !select.projection.iter().any(item_has_position) {
        return;
    }
    let Some(relations) = from_columns(session, &select.from, scope).await else {
        return;
    };
    let mut flat: Vec<(Option<String>, String)> = Vec::new();
    for relation in &relations {
        for column in &relation.columns {
            flat.push((relation.qualifier.clone(), column.clone()));
        }
    }
    if flat.is_empty() {
        return;
    }
    let multiple = relations.len() > 1;
    let mut visitor = ColumnPosition {
        columns: &flat,
        multiple,
    };
    for item in &mut select.projection {
        let _ = item.visit(&mut visitor);
    }
    if let Some(selection) = select.selection.as_mut() {
        let _ = selection.visit(&mut visitor);
    }
    if let Some(having) = select.having.as_mut() {
        let _ = having.visit(&mut visitor);
    }
    if let Some(qualify) = select.qualify.as_mut() {
        let _ = qualify.visit(&mut visitor);
    }
}

/// `$<n>` inside `ORDER BY` refers to the same `FROM` columns as the select
/// list, so it is resolved against them here.
async fn rewrite_order_by_positions(
    session: &Session,
    select: &Select,
    query: &mut Query,
    scope: &Scope,
) {
    let Some(order_by) = query.order_by.as_mut() else {
        return;
    };
    let OrderByKind::Expressions(expressions) = &mut order_by.kind else {
        return;
    };
    if !expressions
        .iter()
        .any(|expression| expression_has_position(&expression.expr))
    {
        return;
    }
    let Some(relations) = from_columns(session, &select.from, scope).await else {
        return;
    };
    let mut flat: Vec<(Option<String>, String)> = Vec::new();
    for relation in &relations {
        for column in &relation.columns {
            flat.push((relation.qualifier.clone(), column.clone()));
        }
    }
    if flat.is_empty() {
        return;
    }
    let multiple = relations.len() > 1;
    let mut visitor = ColumnPosition {
        columns: &flat,
        multiple,
    };
    for expression in expressions {
        let _ = expression.expr.visit(&mut visitor);
    }
}

fn expression_has_position(expr: &Expr) -> bool {
    let mut found = false;
    let _ = visit_expressions(expr, |expr| {
        if column_position(expr).is_some() {
            found = true;
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

fn item_has_position(item: &SelectItem) -> bool {
    let mut found = false;
    let _ = visit_expressions(item, |expr| {
        if column_position(expr).is_some() {
            found = true;
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

/// `$<n>` parses as a placeholder; Snowflake reads it as the n-th (1-based)
/// column of the `FROM` clause (<https://docs.snowflake.com/en/sql-reference/sql/select>).
fn column_position(expr: &Expr) -> Option<usize> {
    let Expr::Value(value) = expr else {
        return None;
    };
    let Value::Placeholder(text) = &value.value else {
        return None;
    };
    let digits = text.strip_prefix('$')?;
    if digits.is_empty() || !digits.chars().all(|character| character.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

struct ColumnPosition<'a> {
    columns: &'a [(Option<String>, String)],
    multiple: bool,
}

impl VisitorMut for ColumnPosition<'_> {
    type Break = ();
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let Some(position) = column_position(expr) else {
            return ControlFlow::Continue(());
        };
        let Some((qualifier, column)) = self.columns.get(position.wrapping_sub(1)) else {
            return ControlFlow::Continue(());
        };
        *expr = column_ident(qualifier.as_deref(), column, self.multiple);
        ControlFlow::Continue(())
    }
}

// ---------------------------------------------------------------------------
// COLLATE
// ---------------------------------------------------------------------------

/// The emulator has no collation support: `COLLATE` is accepted and the
/// expression is used as-is, so ordering stays byte-wise.
struct CollateStripper;

impl VisitorMut for CollateStripper {
    type Break = ();
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Collate { expr: inner, .. } = expr {
            let replacement = inner.as_ref().clone();
            *expr = replacement;
        }
        ControlFlow::Continue(())
    }
}

fn strip_collate_values(rows: &mut [datafusion::sql::sqlparser::ast::Parens<Vec<Expr>>]) {
    for row in rows {
        for expr in row.iter_mut() {
            let _ = expr.visit(&mut CollateStripper);
        }
    }
}

fn strip_collate_select(select: &mut Select) {
    if let Some(selection) = select.selection.as_mut() {
        let _ = selection.visit(&mut CollateStripper);
    }
    if let Some(having) = select.having.as_mut() {
        let _ = having.visit(&mut CollateStripper);
    }
    if let Some(qualify) = select.qualify.as_mut() {
        let _ = qualify.visit(&mut CollateStripper);
    }
    for item in &mut select.projection {
        let _ = item.visit(&mut CollateStripper);
    }
    if let GroupByExpr::Expressions(expressions, _) = &mut select.group_by {
        for expression in expressions {
            let _ = expression.visit(&mut CollateStripper);
        }
    }
}

fn strip_collate_query(query: &mut Query) {
    if let Some(order_by) = query.order_by.as_mut() {
        let _ = order_by.visit(&mut CollateStripper);
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

pub(crate) fn plain_select() -> Select {
    Select {
        select_token: AttachedToken::empty(),
        optimizer_hints: Vec::new(),
        distinct: None,
        select_modifiers: None,
        top: None,
        top_before_distinct: false,
        projection: Vec::new(),
        exclude: None,
        into: None,
        from: Vec::new(),
        lateral_views: Vec::new(),
        prewhere: None,
        selection: None,
        connect_by: Vec::new(),
        group_by: GroupByExpr::Expressions(Vec::new(), Vec::new()),
        cluster_by: Vec::new(),
        distribute_by: Vec::new(),
        sort_by: Vec::new(),
        having: None,
        named_window: Vec::new(),
        qualify: None,
        window_before_qualify: false,
        value_table_mode: None,
        flavor: datafusion::sql::sqlparser::ast::SelectFlavor::Standard,
    }
}

fn object_name_last(name: &ObjectName) -> String {
    ident::idents(name)
        .last()
        .map(|ident| ident.value.to_lowercase())
        .unwrap_or_default()
}

fn object_name_parts(name: &ObjectName) -> Vec<String> {
    ident::idents(name)
        .into_iter()
        .map(|identifier| identifier.value.to_lowercase())
        .collect()
}
