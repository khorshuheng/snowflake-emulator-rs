//! `FLATTEN` support.
//!
//! DataFusion cannot evaluate a correlated table function, and its SQL parser
//! does not accept `UNNEST(...)` in `FROM`. It *does* support `UNNEST` in a
//! projection, expanding one row per element while repeating the other columns.
//! `FLATTEN` is therefore rewritten into nested derived tables:
//!
//! ```sql
//! -- SELECT p.id, f.value FROM persons p, LATERAL FLATTEN(INPUT => p.c) f
//! SELECT p.id, sf_flat_value(__sf_flatten_1)
//!   FROM (SELECT p.*, UNNEST(sf_flatten_list(p.c, '', FALSE, FALSE, 'BOTH'))
//!                AS __sf_flatten_1
//!           FROM persons p) p
//! ```
//!
//! Each `FLATTEN` adds one nesting level, so chained flattens that reference the
//! previous level's `value` keep working. `f.value` / `f.key` / … become calls to
//! the matching `sf_flat_*` accessor, which keeps the row as a plain struct
//! column (no struct-field SQL syntax is required).

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::LazyLock;

use datafusion::sql::sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName, Query, Select,
    SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement, TableAlias, TableFactor,
    TableWithJoins, Value, VisitMut, VisitorMut, WildcardAdditionalOptions,
};
use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
use datafusion::sql::sqlparser::parser::Parser;

use crate::engine::tz_udf::function_expr;

const FLATTEN: &str = "flatten";
const BASE_FALLBACK_ALIAS: &str = "__sf_base";

/// Result of rewriting a `SELECT`.
#[derive(Debug, Clone, Default)]
pub struct FlattenContext {
    /// `true` when at least one `FLATTEN` was rewritten.
    pub rewritten: bool,
    /// Flatten alias (lowercase) → generated `UNNEST` column name.
    pub targets: HashMap<String, String>,
}

/// Column names per referenced relation, keyed by the lowercase table name.
#[derive(Debug, Clone, Default)]
pub struct TableColumns {
    columns: HashMap<String, Vec<String>>,
}

impl TableColumns {
    pub fn insert(&mut self, table: &str, columns: Vec<String>) {
        self.columns.insert(table.to_ascii_lowercase(), columns);
    }

    fn get(&self, table: &str) -> &[String] {
        self.columns
            .get(&table.to_ascii_lowercase())
            .map(Vec::as_slice)
            .unwrap_or_default()
    }
}

struct Templates {
    select: Select,
    query: Query,
    wildcard: WildcardAdditionalOptions,
}

static TEMPLATES: LazyLock<Templates> = LazyLock::new(|| {
    let statements = Parser::parse_sql(&SnowflakeDialect {}, "SELECT * FROM __sf_seed")
        .expect("static template parses");
    let Statement::Query(query) = statements.into_iter().next().expect("one statement") else {
        panic!("static template is a query");
    };
    let SetExpr::Select(select) = query.body.as_ref().clone() else {
        panic!("static template is a select");
    };
    let wildcard = match select.projection.first() {
        Some(SelectItem::Wildcard(options)) => options.clone(),
        _ => panic!("static template projects a wildcard"),
    };
    Templates {
        select: *select,
        query: *query,
        wildcard,
    }
});

#[derive(Debug, Clone)]
struct Spec {
    alias: Option<String>,
    input: Expr,
    path: Option<Expr>,
    outer: Option<Expr>,
    recursive: Option<Expr>,
    mode: Option<Expr>,
}

/// Rewrite every `FLATTEN` in a statement, including nested subqueries and the
/// `ORDER BY` of the level that contains it.
pub fn rewrite_statement(statement: &mut Statement, tables: &TableColumns) {
    let mut visitor = FlattenRewriter { tables };
    let _ = statement.visit(&mut visitor);
}

struct FlattenRewriter<'a> {
    tables: &'a TableColumns,
}

impl VisitorMut for FlattenRewriter<'_> {
    type Break = ();

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        // Nested queries were rewritten first (post-order), so a `SELECT` seen
        // here still has its own `FLATTEN` factors.
        let mut context = FlattenContext::default();
        match query.body.as_mut() {
            SetExpr::Select(select) => {
                let base_columns = base_table_name(select)
                    .map(|table| self.tables.get(&table).to_vec())
                    .unwrap_or_default();
                let rewritten = rewrite_select(select, &base_columns);
                context.rewritten = rewritten.rewritten;
                context.targets = rewritten.targets;
            }
            SetExpr::SetOperation { left, right, .. } => {
                rewrite_branch(left, self.tables, &mut context);
                rewrite_branch(right, self.tables, &mut context);
            }
            _ => {}
        }
        if context.rewritten
            && let Some(order_by) = query.order_by.as_mut()
        {
            rewrite_order_by(order_by, &context);
        }
        ControlFlow::Continue(())
    }
}

/// Set-operation branches are plain `SetExpr`s and have no `Query` node of their
/// own, so they are rewritten from the parent query.
fn rewrite_branch(body: &mut SetExpr, tables: &TableColumns, context: &mut FlattenContext) {
    match body {
        SetExpr::Select(select) => {
            let base_columns = base_table_name(select)
                .map(|table| tables.get(&table).to_vec())
                .unwrap_or_default();
            let rewritten = rewrite_select(select, &base_columns);
            context.rewritten |= rewritten.rewritten;
            context.targets.extend(rewritten.targets);
        }
        SetExpr::SetOperation { left, right, .. } => {
            rewrite_branch(left, tables, context);
            rewrite_branch(right, tables, context);
        }
        _ => {}
    }
}

fn rewrite_order_by(
    order_by: &mut datafusion::sql::sqlparser::ast::OrderBy,
    context: &FlattenContext,
) {
    let mut visitor = FlattenVisitor {
        targets: &context.targets,
    };
    let _ = order_by.visit(&mut visitor);
}

fn base_table_name(select: &Select) -> Option<String> {
    for element in &select.from {
        if is_flatten_factor(&element.relation) {
            continue;
        }
        if let TableFactor::Table { name, .. } = &element.relation {
            return Some(object_name_last(name));
        }
        return None;
    }
    None
}

/// Rewrite the `FLATTEN` table functions of one `SELECT`.
///
/// `base_columns` supplies the columns of the single base relation, used to
/// expand `*` without leaking the generated struct column.
pub fn rewrite_select(select: &mut Select, base_columns: &[String]) -> FlattenContext {
    let (specs, base) = match classify(&select.from) {
        Some(result) => result,
        None => return FlattenContext::default(),
    };
    if specs.is_empty() {
        return FlattenContext::default();
    }

    let base_alias = base
        .as_ref()
        .map(|factor| factor_alias(factor).unwrap_or_else(|| BASE_FALLBACK_ALIAS.to_string()));

    let mut current = base;
    let mut level_alias = base_alias.clone();
    let mut targets: HashMap<String, String> = HashMap::new();
    let mut flatten_aliases: Vec<String> = Vec::new();

    for (index, spec) in specs.iter().enumerate() {
        let column = format!("__sf_flatten_{}", index + 1);
        let mut inner = TEMPLATES.select.clone();
        inner.distinct = None;
        inner.projection = Vec::new();
        if current.is_some()
            && let Some(alias) = &level_alias
        {
            inner.projection.push(SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(ObjectName::from(vec![Ident::new(
                    alias,
                )])),
                TEMPLATES.wildcard.clone(),
            ));
        }
        inner.projection.push(SelectItem::ExprWithAlias {
            expr: function_expr("unnest", vec![flatten_call(spec)]),
            alias: Ident::new(&column),
        });
        inner.selection = None;
        inner.having = None;
        inner.qualify = None;
        inner.sort_by = Vec::new();
        inner.from = current
            .take()
            .map(|relation| TableWithJoins {
                relation,
                joins: Vec::new(),
            })
            .into_iter()
            .collect();

        let mut query = TEMPLATES.query.clone();
        query.with = None;
        query.order_by = None;
        query.limit_clause = None;
        query.fetch = None;
        query.locks = Vec::new();
        query.for_clause = None;
        query.settings = None;
        query.format_clause = None;
        query.pipe_operators = Vec::new();
        query.body = Box::new(SetExpr::Select(Box::new(inner)));

        let alias = level_alias
            .clone()
            .unwrap_or_else(|| BASE_FALLBACK_ALIAS.to_string());
        level_alias = Some(alias.clone());
        current = Some(TableFactor::Derived {
            lateral: false,
            subquery: Box::new(query),
            alias: Some(TableAlias {
                explicit: true,
                name: Ident::new(alias),
                columns: Vec::new(),
                at: None,
            }),
            sample: None,
        });

        let flatten_alias = spec
            .alias
            .clone()
            .unwrap_or_else(|| format!("flatten{index}"));
        flatten_aliases.push(flatten_alias.clone());
        targets.insert(flatten_alias.to_ascii_lowercase(), column);
    }

    if let Some(relation) = current {
        select.from = vec![TableWithJoins {
            relation,
            joins: Vec::new(),
        }];
    }

    let multi = flatten_aliases.len() > 1;
    select.projection = select
        .projection
        .iter()
        .flat_map(|item| {
            expand_projection(
                item,
                base_columns,
                &base_alias,
                &flatten_aliases,
                &targets,
                multi,
            )
        })
        .collect();

    let mut visitor = FlattenVisitor { targets: &targets };
    let _ = select.visit(&mut visitor);
    // A bare `f.value` projection should be named VALUE (Snowflake's column
    // name), not after the generated `UNNEST` column.
    select.projection = select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(expr) => match flat_output_field(expr) {
                Some(field) => SelectItem::ExprWithAlias {
                    expr: expr.clone(),
                    alias: Ident::new(field),
                },
                None => item.clone(),
            },
            other => other.clone(),
        })
        .collect();

    FlattenContext {
        rewritten: true,
        targets,
    }
}

fn classify(from: &[TableWithJoins]) -> Option<(Vec<Spec>, Option<TableFactor>)> {
    if from.is_empty() {
        return None;
    }
    let mut specs = Vec::new();
    let mut base = None;
    for element in from {
        if !element.joins.is_empty() {
            return None;
        }
        match flatten_spec(&element.relation) {
            Some(spec) => specs.push(spec),
            None => {
                if base.is_some() {
                    // Several base relations: not supported.
                    return None;
                }
                base = Some(element.relation.clone());
            }
        }
    }
    Some((specs, base))
}

/// `true` when the table factor is a `FLATTEN` table function.
pub fn is_flatten_factor(factor: &TableFactor) -> bool {
    flatten_spec(factor).is_some()
}

fn is_flatten(name: &ObjectName) -> bool {
    name.0
        .last()
        .and_then(|part| part.as_ident())
        .is_some_and(|ident| ident.value.eq_ignore_ascii_case(FLATTEN))
}

fn flatten_spec(factor: &TableFactor) -> Option<Spec> {
    match factor {
        TableFactor::Function {
            lateral: true,
            name,
            args,
            alias,
            ..
        } if is_flatten(name) => spec_from_positional(
            args.iter()
                .map(|arg| match arg {
                    FunctionArg::Named { name, arg, .. } => {
                        Some((Some(name.value.clone()), function_arg_expr(arg)?))
                    }
                    FunctionArg::Unnamed(arg) => Some((None, function_arg_expr(arg)?)),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?,
            alias,
        ),
        TableFactor::TableFunction {
            expr: Expr::Function(function),
            alias,
            ..
        } if is_flatten(&function.name) => {
            let FunctionArguments::List(list) = &function.args else {
                return None;
            };
            spec_from_positional(
                list.args
                    .iter()
                    .map(|arg| match arg {
                        FunctionArg::Named { name, arg, .. } => {
                            Some((Some(name.value.clone()), function_arg_expr(arg)?))
                        }
                        FunctionArg::Unnamed(arg) => Some((None, function_arg_expr(arg)?)),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?,
                alias,
            )
        }
        _ => None,
    }
}

fn function_arg_expr(arg: &FunctionArgExpr) -> Option<Expr> {
    match arg {
        FunctionArgExpr::Expr(expr) => Some(expr.clone()),
        _ => None,
    }
}

fn spec_from_positional(
    args: Vec<(Option<String>, Expr)>,
    alias: &Option<TableAlias>,
) -> Option<Spec> {
    let mut spec = Spec {
        alias: alias.as_ref().map(|alias| alias.name.value.clone()),
        input: Expr::Value(Value::Null.into()),
        path: None,
        outer: None,
        recursive: None,
        mode: None,
    };
    let mut positional = 0;
    let mut seen_input = false;
    for (name, expr) in args {
        let slot = match name {
            Some(name) => match name.to_ascii_uppercase().as_str() {
                "INPUT" => Some(0),
                "PATH" => Some(1),
                "OUTER" => Some(2),
                "RECURSIVE" => Some(3),
                "MODE" => Some(4),
                _ => None,
            },
            None => {
                positional += 1;
                Some(positional - 1)
            }
        };
        match slot {
            Some(0) => {
                spec.input = expr;
                seen_input = true;
            }
            Some(1) => spec.path = Some(expr),
            Some(2) => spec.outer = Some(expr),
            Some(3) => spec.recursive = Some(expr),
            Some(4) => spec.mode = Some(expr),
            _ => {}
        }
    }
    seen_input.then_some(spec)
}

fn flatten_call(spec: &Spec) -> Expr {
    function_expr(
        "sf_flatten_list",
        vec![
            spec.input.clone(),
            spec.path
                .clone()
                .unwrap_or_else(|| Expr::Value(Value::SingleQuotedString(String::new()).into())),
            spec.outer
                .clone()
                .unwrap_or_else(|| Expr::Value(Value::Boolean(false).into())),
            spec.recursive
                .clone()
                .unwrap_or_else(|| Expr::Value(Value::Boolean(false).into())),
            spec.mode.clone().unwrap_or_else(|| {
                Expr::Value(Value::SingleQuotedString("BOTH".to_string()).into())
            }),
        ],
    )
}

fn factor_alias(factor: &TableFactor) -> Option<String> {
    match factor {
        TableFactor::Table { name, alias, .. } => Some(
            alias
                .as_ref()
                .map(|alias| alias.name.value.clone())
                .unwrap_or_else(|| object_name_last(name)),
        ),
        TableFactor::Derived { alias, .. } | TableFactor::TableFunction { alias, .. } => {
            alias.as_ref().map(|alias| alias.name.value.clone())
        }
        _ => None,
    }
}

fn object_name_last(name: &ObjectName) -> String {
    name.0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.clone())
        .unwrap_or_default()
}

fn flat_accessor(field: &str) -> Option<&'static str> {
    Some(match field.to_ascii_lowercase().as_str() {
        "seq" => "sf_flat_seq",
        "key" => "sf_flat_key",
        "path" => "sf_flat_path",
        "index" => "sf_flat_index",
        "value" => "sf_flat_value",
        "this" => "sf_flat_this",
        _ => return None,
    })
}

const FLATTEN_OUTPUTS: [&str; 6] = ["seq", "key", "path", "index", "value", "this"];

fn expand_projection(
    item: &SelectItem,
    base_columns: &[String],
    base_alias: &Option<String>,
    flatten_aliases: &[String],
    targets: &HashMap<String, String>,
    multi: bool,
) -> Vec<SelectItem> {
    match item {
        SelectItem::Wildcard(_) => {
            let mut items = base_column_items(base_columns, base_alias.as_deref());
            for (index, alias) in flatten_aliases.iter().enumerate() {
                let Some(column) = targets.get(&alias.to_ascii_lowercase()) else {
                    continue;
                };
                items.extend(flatten_output_items(column, index, multi));
            }
            items
        }
        SelectItem::QualifiedWildcard(kind, _) => {
            let SelectItemQualifiedWildcardKind::ObjectName(name) = kind else {
                return vec![item.clone()];
            };
            let qualifier = object_name_last(name);
            let lower = qualifier.to_ascii_lowercase();
            if let Some(column) = targets.get(&lower) {
                let index = flatten_aliases
                    .iter()
                    .position(|alias| alias.eq_ignore_ascii_case(&qualifier))
                    .unwrap_or(0);
                return flatten_output_items(column, index, multi);
            }
            if base_alias
                .as_deref()
                .is_some_and(|alias| alias.eq_ignore_ascii_case(&qualifier))
            {
                return base_column_items(base_columns, Some(&qualifier));
            }
            vec![item.clone()]
        }
        other => vec![other.clone()],
    }
}

fn base_column_items(base_columns: &[String], alias: Option<&str>) -> Vec<SelectItem> {
    base_columns
        .iter()
        .filter(|column| !column.starts_with(crate::model::types::HIDDEN_OFFSET_PREFIX))
        .map(|column| match alias {
            Some(alias) => SelectItem::UnnamedExpr(Expr::CompoundIdentifier(vec![
                Ident::new(alias),
                Ident::new(column),
            ])),
            None => SelectItem::UnnamedExpr(Expr::Identifier(Ident::new(column))),
        })
        .collect()
}

fn flatten_output_items(column: &str, index: usize, multi: bool) -> Vec<SelectItem> {
    FLATTEN_OUTPUTS
        .iter()
        .map(|field| {
            let name = match flat_accessor(field) {
                Some(name) => name,
                None => return SelectItem::UnnamedExpr(Expr::Value(Value::Null.into())),
            };
            SelectItem::ExprWithAlias {
                expr: function_expr(name, vec![Expr::Identifier(Ident::new(column))]),
                alias: Ident::new(if multi {
                    format!("{field}_{}", index + 1)
                } else {
                    (*field).to_string()
                }),
            }
        })
        .collect()
}

fn flat_output_field(expr: &Expr) -> Option<&'static str> {
    let Expr::Function(function) = expr else {
        return None;
    };
    let name = function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())?
        .value
        .to_ascii_lowercase();
    FLATTEN_OUTPUTS
        .iter()
        .copied()
        .find(|field| flat_accessor(field) == Some(name.as_str()))
}

struct FlattenVisitor<'a> {
    targets: &'a HashMap<String, String>,
}

impl VisitorMut for FlattenVisitor<'_> {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::CompoundIdentifier(parts) = expr else {
            return ControlFlow::Continue(());
        };
        if parts.len() != 2 {
            return ControlFlow::Continue(());
        }
        let Some(column) = self.targets.get(&parts[0].value.to_ascii_lowercase()) else {
            return ControlFlow::Continue(());
        };
        let Some(accessor) = flat_accessor(&parts[1].value) else {
            return ControlFlow::Continue(());
        };
        *expr = function_expr(accessor, vec![Expr::Identifier(Ident::new(column))]);
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rewrite(sql: &str, base_columns: &[&str]) -> String {
        let mut statement = Parser::parse_sql(&SnowflakeDialect {}, sql)
            .expect("parse")
            .remove(0);
        let mut tables = TableColumns::default();
        tables.insert(
            "t",
            base_columns
                .iter()
                .map(|column| (*column).to_string())
                .collect(),
        );
        tables.insert(
            "persons",
            base_columns
                .iter()
                .map(|column| (*column).to_string())
                .collect(),
        );
        rewrite_statement(&mut statement, &tables);
        statement.to_string()
    }

    #[test]
    fn lateral_flatten_becomes_a_derived_unnest_level() {
        let sql = rewrite(
            "SELECT p.id, f.value FROM persons p, LATERAL FLATTEN(INPUT => p.c) f",
            &["id", "c"],
        );
        let lower = sql.to_ascii_lowercase();
        assert!(
            lower.contains("unnest(sf_flatten_list(p.c, '', false, false, 'both'))"),
            "{sql}"
        );
        assert!(lower.contains("sf_flat_value(__sf_flatten_1)"), "{sql}");
        assert!(lower.contains("as __sf_flatten_1"), "{sql}");
    }

    #[test]
    fn wildcard_expands_base_columns_and_flatten_outputs() {
        let sql = rewrite(
            "SELECT * FROM t, LATERAL FLATTEN(INPUT => t.v) f",
            &["id", "v"],
        );
        for column in [
            "t.id", "t.v", "seq", "key", "path", "index", "value", "this",
        ] {
            assert!(
                sql.to_ascii_lowercase()
                    .contains(&column.to_ascii_lowercase()),
                "missing {column} in {sql}"
            );
        }
        assert!(
            !sql.contains("__sf_flatten_1,"),
            "struct column leaked into {sql}"
        );
    }

    #[test]
    fn table_flatten_without_base_relation() {
        let sql = rewrite(
            "SELECT f.key FROM TABLE(FLATTEN(INPUT => PARSE_JSON('{\"a\":1}'))) f",
            &[],
        );
        let lower = sql.to_ascii_lowercase();
        assert!(lower.contains("unnest(sf_flatten_list(parse_json"), "{sql}");
        assert!(lower.contains("sf_flat_key(__sf_flatten_1)"), "{sql}");
    }

    #[test]
    fn chained_flattens_nest_levels() {
        let sql = rewrite(
            "SELECT f1.value:type FROM persons p, LATERAL FLATTEN(INPUT => p.c, PATH => 'contact') f, \
             LATERAL FLATTEN(INPUT => f.value:business) f1",
            &["id", "c"],
        );
        assert!(sql.contains("__sf_flatten_1"), "{sql}");
        assert!(sql.contains("__sf_flatten_2"), "{sql}");
        // The `:type` traversal is rewritten later, by the JSON rewriter.
        assert!(sql.contains("sf_flat_value(__sf_flatten_2):type"), "{sql}");
        assert!(
            sql.contains("sf_flat_value(__sf_flatten_1):business"),
            "{sql}"
        );
    }

    #[test]
    fn named_and_positional_arguments_are_both_accepted() {
        let sql = rewrite(
            "SELECT f.value FROM t, LATERAL FLATTEN(t.v, 'a', TRUE, TRUE, 'ARRAY') f",
            &["v"],
        );
        assert!(
            sql.to_ascii_lowercase()
                .contains("'a', true, true, 'array'"),
            "{sql}"
        );
    }
}
