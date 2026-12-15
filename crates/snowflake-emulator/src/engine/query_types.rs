//! The declared type of each column a relation exposes.
//!
//! The semi-structured rewriter recognises a path read and a constructor
//! structurally, but a *reference to a projection* — `x` from
//! `(SELECT v:a AS x)`, from a CTE, or a view's output column — carries no type
//! in the expression itself. Snowflake still knows it (a derived column keeps the
//! type of the expression that produced it), and the write-path coercion and the
//! cast rewrites need it: without it `INSERT INTO t (s) SELECT x FROM (SELECT
//! v:a AS x)` stores the JSON text and `x::VARCHAR` does not unquote.
//!
//! So the relations a statement reads are resolved once, before those rewrites:
//! every catalog table, stage, view, CTE and derived table contributes the
//! semi-structured columns it exposes, under the qualifier a reference to it
//! would use. A relation whose shape cannot be determined here (a table function,
//! a wildcard over one) contributes nothing, which leaves the expression as
//! opaque as it was before.

use std::collections::HashMap;

use datafusion::sql::sqlparser::ast::{
    Expr, FromTable, Query, Select, SelectItem, SetExpr, Statement, TableAlias, TableFactor,
    TableObject, TableWithJoins, UpdateTableFromKind,
};

use super::json_rewrite::{JsonContext, semi_structured_type};
use super::session::Session;
use super::{Engine, resolve_table_name};
use crate::model::types::SnowflakeType;

/// The columns one relation exposes, in projection order, keyed by the name a
/// reference spells (lower-cased, as identifiers are compared).
///
/// An entry can be untyped: a projection whose expression type this pass cannot
/// infer still occupies its position, so a declared alias column list renames
/// the right column and does not depend on hash iteration order.
#[derive(Debug, Clone, Default)]
pub(crate) struct ColumnTypes {
    entries: Vec<(String, Option<SnowflakeType>)>,
}

impl ColumnTypes {
    fn new() -> Self {
        Self::default()
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn push(&mut self, name: String, snowflake_type: Option<SnowflakeType>) {
        self.entries.push((name, snowflake_type));
    }

    /// Every column name the relation exposes, including untyped projections.
    fn names(&self) -> Vec<String> {
        self.entries.iter().map(|(name, _)| name.clone()).collect()
    }

    fn insert_if_absent(&mut self, name: String, snowflake_type: Option<SnowflakeType>) {
        if !self.entries.iter().any(|(existing, _)| existing == &name) {
            self.entries.push((name, snowflake_type));
        }
    }

    fn merge_missing_from(&mut self, right: ColumnTypes) {
        for (name, snowflake_type) in right.entries {
            if let Some((_, existing)) = self
                .entries
                .iter_mut()
                .find(|(existing, _)| existing == &name)
            {
                if existing.is_none() {
                    *existing = snowflake_type;
                }
            } else {
                self.entries.push((name, snowflake_type));
            }
        }
    }

    fn typed_map(&self) -> HashMap<String, SnowflakeType> {
        self.entries
            .iter()
            .filter_map(|(name, snowflake_type)| {
                snowflake_type
                    .clone()
                    .map(|snowflake_type| (name.clone(), snowflake_type))
            })
            .collect()
    }

    fn into_typed(self) -> HashMap<String, SnowflakeType> {
        self.entries
            .into_iter()
            .filter_map(|(name, snowflake_type)| {
                snowflake_type.map(|snowflake_type| (name, snowflake_type))
            })
            .collect()
    }
}

impl FromIterator<(String, SnowflakeType)> for ColumnTypes {
    fn from_iter<T: IntoIterator<Item = (String, SnowflakeType)>>(iter: T) -> Self {
        Self {
            entries: iter
                .into_iter()
                .map(|(name, snowflake_type)| (name, Some(snowflake_type)))
                .collect(),
        }
    }
}

impl Engine {
    /// Register every relation `statement` reads, and the columns each exposes.
    pub(crate) async fn resolve_statement_relations(
        &self,
        session: &Session,
        statement: &Statement,
        context: &mut JsonContext,
    ) {
        let ctes = HashMap::new();
        match statement {
            Statement::Query(query) => {
                Box::pin(self.resolve_query(session, query, context, &ctes)).await;
            }
            Statement::Insert(insert) => {
                if let Some(source) = insert.source.as_deref() {
                    Box::pin(self.resolve_query(session, source, context, &ctes)).await;
                }
                // The target is registered too: `INSERT INTO t … SELECT … FROM t`
                // reads the table it writes.
                if let TableObject::TableName(name) = &insert.table {
                    let columns = Box::pin(self.relation_columns(session, name, &ctes)).await;
                    let qualifier = super::ast_helpers::last_ident_key(name);
                    context.insert_relation_names(&qualifier, columns.names());
                    context.insert_relation(&qualifier, columns.into_typed());
                }
            }
            Statement::Update(update) => {
                let _ =
                    Box::pin(self.resolve_table_with_joins(session, &update.table, context, &ctes))
                        .await;
                if let Some(from) = &update.from {
                    let (UpdateTableFromKind::BeforeSet(tables)
                    | UpdateTableFromKind::AfterSet(tables)) = from;
                    for table in tables {
                        let _ =
                            Box::pin(self.resolve_table_with_joins(session, table, context, &ctes))
                                .await;
                    }
                }
            }
            Statement::Merge(merge) => {
                Box::pin(self.resolve_factor(session, &merge.table, context, &ctes)).await;
                Box::pin(self.resolve_factor(session, &merge.source, context, &ctes)).await;
            }
            Statement::Delete(delete) => {
                let tables = match &delete.from {
                    FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => {
                        tables
                    }
                };
                for table in tables {
                    Box::pin(self.resolve_table_with_joins(session, table, context, &ctes)).await;
                }
                if let Some(using) = &delete.using {
                    for table in using {
                        Box::pin(self.resolve_table_with_joins(session, table, context, &ctes))
                            .await;
                    }
                }
            }
            _ => {}
        }
    }

    /// The columns a query exposes, registering the relations it reads.
    async fn resolve_query(
        &self,
        session: &Session,
        query: &Query,
        context: &mut JsonContext,
        outer: &HashMap<String, ColumnTypes>,
    ) -> ColumnTypes {
        let mut ctes = outer.clone();
        let cte_tables = query
            .with
            .as_ref()
            .map(|with| with.cte_tables.as_slice())
            .unwrap_or_default();
        for cte in cte_tables {
            let columns = Box::pin(self.resolve_query(session, &cte.query, context, &ctes)).await;
            ctes.insert(
                cte.alias.name.value.to_ascii_lowercase(),
                rename(columns, &cte.alias),
            );
        }
        Box::pin(self.resolve_body(session, &query.body, context, &ctes)).await
    }

    /// The columns a query body exposes, registering the relations it reads.
    ///
    /// A set operation takes each branch's semi-structured columns: Snowflake
    /// unifies the branches' types, and a name is semi-structured when the first
    /// branch that carries it says so.
    async fn resolve_body(
        &self,
        session: &Session,
        body: &SetExpr,
        context: &mut JsonContext,
        ctes: &HashMap<String, ColumnTypes>,
    ) -> ColumnTypes {
        match body {
            SetExpr::Select(select) => {
                Box::pin(self.resolve_select(session, select, context, ctes)).await
            }
            SetExpr::Query(query) => {
                Box::pin(self.resolve_query(session, query, context, ctes)).await
            }
            SetExpr::SetOperation { left, right, .. } => {
                let mut columns = Box::pin(self.resolve_body(session, left, context, ctes)).await;
                let right = Box::pin(self.resolve_body(session, right, context, ctes)).await;
                columns.merge_missing_from(right);
                columns
            }
            SetExpr::Values(values) => resolve_values(session, values, context),
            _ => ColumnTypes::new(),
        }
    }

    async fn resolve_select(
        &self,
        session: &Session,
        select: &Select,
        context: &mut JsonContext,
        ctes: &HashMap<String, ColumnTypes>,
    ) -> ColumnTypes {
        let mut relations = Vec::new();
        for table in &select.from {
            relations.extend(
                Box::pin(self.resolve_table_with_joins(session, table, context, ctes)).await,
            );
        }
        let mut columns = ColumnTypes::new();
        for item in &select.projection {
            let (expr, name) = match item {
                SelectItem::UnnamedExpr(expr) => (expr, projection_name(expr)),
                SelectItem::ExprWithAlias { expr, alias } => {
                    (expr, alias.value.to_ascii_lowercase())
                }
                // `*` re-exposes every column of the relations below it, which is
                // the only transparent projection.
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                    for (_, exposed) in &relations {
                        for (name, snowflake_type) in &exposed.entries {
                            columns.insert_if_absent(name.clone(), snowflake_type.clone());
                        }
                    }
                    continue;
                }
                _ => continue,
            };
            // A projection of a column re-exposes its declared type, which the
            // date/time layer needs to recognise a timestamp operand; the JSON
            // layer filters this map when it records a relation, so a temporal
            // entry never reaches it. An expression whose type is unknown keeps
            // its position in the list.
            let snowflake_type = semi_structured_type(expr, context)
                .or_else(|| context.column_type(expr))
                .or_else(|| {
                    super::try_cast_rules::expression_type(
                        expr,
                        context,
                        session.timestamp_type_mapping,
                    )
                });
            columns.push(name, snowflake_type);
        }
        columns
    }

    async fn resolve_table_with_joins(
        &self,
        session: &Session,
        table: &TableWithJoins,
        context: &mut JsonContext,
        ctes: &HashMap<String, ColumnTypes>,
    ) -> Vec<(String, ColumnTypes)> {
        let mut relations = Vec::new();
        if let Some(relation) =
            Box::pin(self.resolve_factor(session, &table.relation, context, ctes)).await
        {
            relations.push(relation);
        }
        for join in &table.joins {
            if let Some(relation) =
                Box::pin(self.resolve_factor(session, &join.relation, context, ctes)).await
            {
                relations.push(relation);
            }
        }
        relations
    }

    /// Register one relation of a `FROM` clause under the qualifier a reference
    /// to it uses: its alias, or its own name.
    async fn resolve_factor(
        &self,
        session: &Session,
        factor: &TableFactor,
        context: &mut JsonContext,
        ctes: &HashMap<String, ColumnTypes>,
    ) -> Option<(String, ColumnTypes)> {
        match factor {
            TableFactor::Table {
                name, alias, args, ..
            } => {
                if args.is_some() {
                    // A table function's shape is its own: `FLATTEN` is the one
                    // that exposes semi-structured columns.
                    let columns = table_function_columns(name);
                    let qualifier = alias
                        .as_ref()
                        .map(|alias| alias.name.value.clone())
                        .unwrap_or_else(|| super::ast_helpers::last_ident_key(name));
                    if !columns.is_empty() {
                        context.insert_relation_names(&qualifier, columns.names());
                        context.insert_relation(&qualifier, columns.typed_map());
                    }
                    return Some((qualifier, columns));
                }
                let columns = Box::pin(self.relation_columns(session, name, ctes)).await;
                let qualifier = alias
                    .as_ref()
                    .map(|alias| alias.name.value.clone())
                    .unwrap_or_else(|| super::ast_helpers::last_ident_key(name));
                context.insert_relation_names(&qualifier, columns.names());
                context.insert_relation(&qualifier, columns.typed_map());
                Some((qualifier, columns))
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                let columns = Box::pin(self.resolve_query(session, subquery, context, ctes)).await;
                match alias {
                    Some(alias) => {
                        let columns = rename(columns, alias);
                        context.insert_relation_names(&alias.name.value, columns.names());
                        context.insert_relation(&alias.name.value, columns.typed_map());
                        Some((alias.name.value.clone(), columns))
                    }
                    // `FROM (SELECT …)`: the columns are reachable unqualified.
                    None => {
                        context.insert_flat_names(columns.names());
                        context.insert_flat_columns(columns.into_typed());
                        None
                    }
                }
            }
            // `LATERAL FLATTEN(…)`, the form sqlparser keeps as a function
            // factor.
            TableFactor::Function {
                name, alias, args, ..
            } => {
                if !super::ast_helpers::last_ident_key(name).eq_ignore_ascii_case("flatten") {
                    let _ = args;
                    return None;
                }
                let Some(alias) = alias else { return None };
                let columns = flatten_row_columns();
                context.insert_relation_names(&alias.name.value, columns.names());
                context.insert_relation(&alias.name.value, columns.typed_map());
                Some((alias.name.value.clone(), columns))
            }
            // `TABLE(FLATTEN(…))` before the row-source rewrite, and
            // `LATERAL FLATTEN(…)` after it: both spellings of the same function.
            TableFactor::TableFunction { expr, alias, .. } => {
                let Expr::Function(function) = expr else {
                    return None;
                };
                let name = function
                    .name
                    .0
                    .last()
                    .and_then(|part| part.as_ident())
                    .map(|ident| ident.value.clone())
                    .unwrap_or_default();
                if !name.eq_ignore_ascii_case("flatten") {
                    return None;
                }
                let Some(alias) = alias else { return None };
                let columns = flatten_row_columns();
                context.insert_relation_names(&alias.name.value, columns.names());
                context.insert_relation(&alias.name.value, columns.typed_map());
                Some((alias.name.value.clone(), columns))
            }
            // The rewrite of `TABLE(FLATTEN(…))` is an `UNNEST` of
            // `sf_flatten_list`, whose rows expose the same `VALUE`/`THIS`
            // columns; a split's `VALUE` is text and contributes nothing.
            TableFactor::UNNEST {
                array_exprs, alias, ..
            } => {
                let flatten = array_exprs.iter().any(|expr| {
                    matches!(
                        expr,
                        Expr::Function(function)
                            if function.name.0.last().and_then(|part| part.as_ident()).is_some_and(
                                |ident| ident.value.eq_ignore_ascii_case("sf_flatten_list")
                            )
                    )
                });
                if !flatten {
                    return None;
                }
                let Some(alias) = alias else { return None };
                let columns = flatten_row_columns();
                context.insert_relation_names(&alias.name.value, columns.names());
                context.insert_relation(&alias.name.value, columns.typed_map());
                Some((alias.name.value.clone(), columns))
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                Box::pin(self.resolve_table_with_joins(session, table_with_joins, context, ctes))
                    .await;
                None
            }
            _ => None,
        }
    }

    /// The semi-structured columns a named relation exposes.
    async fn relation_columns(
        &self,
        session: &Session,
        name: &datafusion::sql::sqlparser::ast::ObjectName,
        ctes: &HashMap<String, ColumnTypes>,
    ) -> ColumnTypes {
        let parts = super::ast_helpers::object_name_parts(name);
        if parts.len() == 1
            && let Some(columns) = ctes.get(&parts[0].to_ascii_lowercase())
        {
            return columns.clone();
        }
        let Ok((database, schema, table)) = resolve_table_name(name, session) else {
            return ColumnTypes::new();
        };
        if let Some(provider) = self
            .lookup_table_provider(session, &database, &schema, &table)
            .await
        {
            if let Some(provider_table) = (provider.as_ref() as &dyn std::any::Any)
                .downcast_ref::<crate::catalog::SnowflakeTable>()
            {
                return provider_table
                    .columns()
                    .iter()
                    .map(|column| {
                        (
                            column.name.to_ascii_lowercase(),
                            column.snowflake_type.clone(),
                        )
                    })
                    .collect();
            }
            // A stage's `$1` column is semi-structured for a JSON file format.
            if let Some(columns) = super::stage_scan::variant_columns(provider.as_ref()) {
                return columns
                    .into_iter()
                    .map(|name| (name.to_ascii_lowercase(), SnowflakeType::Variant))
                    .collect();
            }
            return ColumnTypes::new();
        }
        // A view's output types are recorded when it is created: its shape is its
        // body's, which cannot be recomputed from the sidecar.
        let Some(view) = self
            .catalog()
            .view_definition(&database, &schema, &table)
            .await
        else {
            return ColumnTypes::new();
        };
        ColumnTypes {
            entries: view
                .columns
                .iter()
                .zip(view.column_types.iter())
                .map(|(name, text)| {
                    (
                        name.to_ascii_lowercase(),
                        crate::catalog::parse_type_text_public(text),
                    )
                })
                .collect(),
        }
    }
}

/// The semi-structured columns a row-generating function exposes.
///
/// `FLATTEN` is the one that produces them: `VALUE` and `THIS` are `VARIANT`
/// [docs: `functions/flatten`], so a row's `f.value` keeps the type of the
/// element. `SPLIT_TO_TABLE`'s `VALUE` is `VARCHAR`, so it contributes nothing.
fn table_function_columns(name: &datafusion::sql::sqlparser::ast::ObjectName) -> ColumnTypes {
    if !super::ast_helpers::last_ident_key(name).eq_ignore_ascii_case("flatten") {
        return ColumnTypes::new();
    }
    flatten_row_columns()
}

/// `FLATTEN`'s semi-structured output columns.
fn flatten_row_columns() -> ColumnTypes {
    [
        ("value", SnowflakeType::Variant),
        ("this", SnowflakeType::Variant),
    ]
    .into_iter()
    .map(|(name, snowflake_type)| (name.to_string(), snowflake_type))
    .collect()
}

/// A CTE or derived table may rename its columns; a declared list wins over the
/// names the body produced.
fn rename(columns: ColumnTypes, alias: &TableAlias) -> ColumnTypes {
    if alias.columns.is_empty() {
        return columns;
    }
    let names = alias
        .columns
        .iter()
        .map(|column| column.name.value.to_ascii_lowercase());
    ColumnTypes {
        entries: names
            .zip(columns.entries)
            .map(|(name, (_, ty))| (name, ty))
            .collect(),
    }
}

/// The columns a `VALUES` body exposes: one per expression in the first row,
/// typed from the expressions (an unknown stays a positional placeholder).
fn resolve_values(
    session: &Session,
    values: &datafusion::sql::sqlparser::ast::Values,
    context: &JsonContext,
) -> ColumnTypes {
    let Some(first) = values.rows.first() else {
        return ColumnTypes::new();
    };
    let mut columns = ColumnTypes::new();
    for (index, expr) in first.iter().enumerate() {
        let name = format!("column{}", index + 1);
        let snowflake_type = semi_structured_type(expr, context)
            .or_else(|| context.column_type(expr))
            .or_else(|| {
                super::try_cast_rules::expression_type(
                    expr,
                    context,
                    session.timestamp_type_mapping,
                )
            });
        columns.push(name, snowflake_type);
    }
    columns
}

/// The name a projection item's column is referenced by: `SELECT q.v` and
/// `SELECT v` both answer `v`, anything else its own text.
fn projection_name(expr: &Expr) -> String {
    match expr {
        Expr::Identifier(ident) => ident.value.to_ascii_lowercase(),
        Expr::CompoundIdentifier(parts) => parts
            .last()
            .map(|ident| ident.value.to_ascii_lowercase())
            .unwrap_or_default(),
        other => other.to_string().to_ascii_lowercase(),
    }
}
