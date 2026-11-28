//! Type a recursive CTE's anchor branch from its recursive branch.
//!
//! Snowflake types a recursive CTE's column from *both* branches: a bare `NULL` in
//! the anchor takes the recursive branch's type. The planner types it from the
//! anchor alone — `LogicalPlanBuilder::to_recursive_query` coerces the recursive
//! term to the static term's schema — so an untyped anchor would answer NULL for
//! every row instead of failing.
//!
//! The anchor is therefore typed before the statement is planned. The recursive
//! branch's projection is planned once with the CTE bound to the anchor, which
//! gives the type each projection produces, and the anchor's `NULL` becomes
//! `CAST(NULL AS <that type>)`. A position whose type is still `NULL` after that
//! (the expression only re-emits the untyped column) cannot be inferred, and is
//! reported instead of answering wrongly.

use super::*;
use datafusion::arrow::datatypes::DataType as ArrowType;
use datafusion::sql::sqlparser::ast::{
    CastKind, DataType, Expr, Query, SelectItem, SetExpr, SetOperator, SetQuantifier, Statement,
    TableAlias, TableAliasColumnDef, TableFactor, TableWithJoins, TimezoneInfo, Value,
};

impl Engine {
    /// Type every recursive CTE in `statement` whose anchor leaves a column
    /// untyped. A statement with none is left untouched.
    pub(crate) async fn type_recursive_anchors(
        &self,
        session: &Session,
        statement: &mut Statement,
    ) -> Result<(), EmulatorError> {
        match statement {
            Statement::Query(query) => Box::pin(self.type_query_anchors(session, query)).await,
            Statement::Insert(insert) => match insert.source.as_mut() {
                Some(query) => Box::pin(self.type_query_anchors(session, query)).await,
                None => Ok(()),
            },
            Statement::CreateTable(create) => match create.query.as_mut() {
                Some(query) => Box::pin(self.type_query_anchors(session, query)).await,
                None => Ok(()),
            },
            _ => Ok(()),
        }
    }

    fn type_query_anchors<'a>(
        &'a self,
        session: &'a Session,
        query: &'a mut Query,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EmulatorError>> + Send + 'a>>
    {
        Box::pin(async move {
            if let Some(with) = query.with.as_mut() {
                for cte in &mut with.cte_tables {
                    // Most recursive CTEs type their own columns; only an anchor
                    // that leaves one NULL needs the extra plan.
                    let untyped = match union_all_branches(&cte.query) {
                        Some((anchor, _)) => !untyped_positions(anchor).is_empty(),
                        None => false,
                    };
                    if !untyped {
                        continue;
                    }
                    let probe = cte.query.clone();
                    let cte_name = cte.alias.name.value.clone();
                    let declared = cte
                        .alias
                        .columns
                        .iter()
                        .map(|column| column.name.value.clone())
                        .collect::<Vec<_>>();
                    let Some(inferred) =
                        Box::pin(self.infer_anchor_types(session, &probe, &cte_name, &declared))
                            .await?
                    else {
                        continue;
                    };
                    let Some(anchor) = anchor_branch_mut(&mut cte.query) else {
                        continue;
                    };
                    apply_types(&cte_name, anchor, &inferred)?;
                }
            }
            Box::pin(self.type_set_expr(session, query.body.as_mut())).await
        })
    }

    /// The type of each column the recursive branch of `query` produces, when the
    /// body is `<anchor> UNION ALL <recursive>` and the anchor leaves a column
    /// untyped. `None` when there is nothing to infer.
    async fn infer_anchor_types(
        &self,
        session: &Session,
        query: &Query,
        cte_name: &str,
        declared: &[String],
    ) -> Result<Option<Vec<DataType>>, EmulatorError> {
        let Some((anchor, recursive)) = union_all_branches(query) else {
            return Ok(None);
        };
        let untyped = untyped_positions(anchor);
        if untyped.is_empty() {
            return Ok(None);
        }
        let mut probe = match recursive.clone() {
            SetExpr::Select(select) => *select,
            _ => return Ok(None),
        };
        // The CTE the recursive branch reads becomes the anchor it starts from, so
        // the projection is planned without recursion.
        if !replace_relation(&mut probe.from, cte_name, anchor, declared) {
            // Not a self-referencing CTE: there is no recursion to type.
            return Ok(None);
        }
        let mut statement = Statement::Query(Box::new(Query {
            with: None,
            body: Box::new(SetExpr::Select(Box::new(probe))),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: Vec::new(),
            for_clause: None,
            settings: None,
            format_clause: None,
            pipe_operators: Vec::new(),
        }));
        let (columns, _) = Box::pin(self.planned_columns(session, &mut statement, None)).await?;
        let types = columns
            .iter()
            .map(|column| {
                if column.arrow_type == ArrowType::Null {
                    None
                } else {
                    cast_type(
                        &crate::model::types::SnowflakeType::from_result_column(column).sql_type(),
                    )
                }
            })
            .collect::<Vec<_>>();
        if types.iter().all(Option::is_none) {
            return Ok(None);
        }
        Ok(Some(
            types
                .into_iter()
                .map(|data_type| {
                    data_type.unwrap_or(DataType::Custom(
                        ObjectName::from(vec![Ident::new("NULL")]),
                        Vec::new(),
                    ))
                })
                .collect(),
        ))
    }
}

/// The two branches of a recursive CTE body, `<anchor> UNION ALL <recursive>`.
fn union_all_branches(query: &Query) -> Option<(&SetExpr, &SetExpr)> {
    match query.body.as_ref() {
        SetExpr::SetOperation {
            op: SetOperator::Union,
            set_quantifier: SetQuantifier::All,
            left,
            right,
        } => Some((left.as_ref(), right.as_ref())),
        SetExpr::Query(inner) => union_all_branches(inner),
        _ => None,
    }
}

/// The anchor branch of a recursive CTE body, for rewriting.
fn anchor_branch_mut(query: &mut Query) -> Option<&mut SetExpr> {
    match query.body.as_mut() {
        SetExpr::SetOperation {
            op: SetOperator::Union,
            set_quantifier: SetQuantifier::All,
            left,
            ..
        } => Some(left.as_mut()),
        SetExpr::Query(inner) => anchor_branch_mut(inner),
        _ => None,
    }
}

/// Positions whose anchor projection is a bare `NULL`.
fn untyped_positions(branch: &SetExpr) -> Vec<usize> {
    let select = match branch {
        SetExpr::Select(select) => select,
        SetExpr::Query(query) => return untyped_positions(&query.body),
        _ => return Vec::new(),
    };
    select
        .projection
        .iter()
        .enumerate()
        .filter(|(_, item)| match item {
            SelectItem::UnnamedExpr(expr) => is_null(expr),
            SelectItem::ExprWithAlias { expr, .. } => is_null(expr),
            _ => false,
        })
        .map(|(index, _)| index)
        .collect()
}

fn is_null(expr: &Expr) -> bool {
    matches!(expr, Expr::Value(value) if value.value == Value::Null)
}

/// Replace the `NULL`s at `positions` with a cast to the type the recursive
/// branch produces, keeping each column's alias.
fn apply_types(
    cte_name: &str,
    branch: &mut SetExpr,
    types: &[DataType],
) -> Result<(), EmulatorError> {
    let select = match branch {
        SetExpr::Select(select) => select,
        SetExpr::Query(query) => return apply_types(cte_name, &mut query.body, types),
        _ => return Ok(()),
    };
    for (index, item) in select.projection.iter_mut().enumerate() {
        let Some(data_type) = types.get(index) else {
            continue;
        };
        let expr = match item {
            SelectItem::UnnamedExpr(expr) => expr,
            SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => continue,
        };
        if !is_null(expr) {
            continue;
        }
        if is_uninferrable(data_type) {
            return Err(EmulatorError::Unsupported(format!(
                "cannot infer the type of column {index} of recursive CTE '{cte_name}': its anchor \
                 is NULL and the recursive branch only produces that column. Cast the anchor's \
                 NULL (CAST(NULL AS INTEGER)) or write an expression the type can come from"
            )));
        }
        *expr = Expr::Cast {
            kind: CastKind::Cast,
            expr: Box::new(expr.clone()),
            data_type: data_type.clone(),
            format: None,
            array: false,
        };
    }
    Ok(())
}

fn is_uninferrable(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Custom(name, _) if name.to_string() == "NULL")
}

/// The AST node for `CAST(NULL AS <sql_type>)`, normalised to the type the
/// planner accepts. `None` when the type has no planable spelling, so the column
/// is reported as uninferrable instead of producing a cast that cannot plan.
fn cast_type(sql_type: &str) -> Option<DataType> {
    let sql = format!("SELECT CAST(NULL AS {sql_type})");
    let statements = Parser::parse_sql(
        &datafusion::sql::sqlparser::dialect::SnowflakeDialect {},
        &sql,
    )
    .ok()?;
    let Some(Statement::Query(query)) = statements.into_iter().next() else {
        return None;
    };
    let SetExpr::Select(select) = *query.body else {
        return None;
    };
    let item = select.projection.first()?;
    let expr = match item {
        SelectItem::UnnamedExpr(expr) => expr,
        SelectItem::ExprWithAlias { expr, .. } => expr,
        _ => return None,
    };
    let Expr::Cast { data_type, .. } = expr else {
        return None;
    };
    // `NUMBER(38, 0)` and friends arrive as a `Custom` type; the cast rewrite
    // knows the planable form of each.
    if let Some(planable) = super::cast_rewrite::planable_type(data_type) {
        return Some(planable);
    }
    match data_type {
        // A Snowflake timestamp name has no planable type of its own: the
        // date/time rewrite turns such a cast into a function call, and this pass
        // runs after it, so the plain spelling is used here.
        DataType::TimestampNtz(precision) => {
            Some(DataType::Timestamp(*precision, TimezoneInfo::None))
        }
        // `TIMESTAMP_LTZ` and `TIMESTAMP_TZ` keep their offset beside the value,
        // which a CTE column has no place for: they are reported instead (their
        // `Custom` spelling, below).
        DataType::Custom(..) => None,
        other => Some(other.clone()),
    }
}

/// Rewrite every row source of `from` that names `relation` into the anchor it
/// starts from, keeping the row source's own alias: the branch's projection and
/// join predicates qualify their columns with it.
fn replace_relation(
    from: &mut [TableWithJoins],
    relation: &str,
    anchor: &SetExpr,
    declared: &[String],
) -> bool {
    let mut replaced = false;
    for table in from {
        replaced |= replace_factor(&mut table.relation, relation, anchor, declared);
        for join in &mut table.joins {
            replaced |= replace_factor(&mut join.relation, relation, anchor, declared);
        }
    }
    replaced
}

fn replace_factor(
    factor: &mut TableFactor,
    relation: &str,
    anchor: &SetExpr,
    declared: &[String],
) -> bool {
    let TableFactor::Table { name, alias, .. } = factor else {
        return false;
    };
    if name.0.len() != 1
        || !name.0[0]
            .as_ident()
            .is_some_and(|ident| ident.value.eq_ignore_ascii_case(relation))
    {
        return false;
    }
    let alias = alias.clone().unwrap_or(TableAlias {
        explicit: false,
        name: Ident::new(relation),
        columns: Vec::new(),
        at: None,
    });
    let columns = if alias.columns.is_empty() {
        declared
    } else {
        &[]
    };
    *factor = TableFactor::Derived {
        lateral: false,
        subquery: Box::new(Query {
            with: None,
            body: Box::new(anchor.clone()),
            order_by: None,
            limit_clause: None,
            fetch: None,
            locks: Vec::new(),
            for_clause: None,
            settings: None,
            format_clause: None,
            pipe_operators: Vec::new(),
        }),
        alias: Some(TableAlias {
            columns: columns
                .iter()
                .map(|column| TableAliasColumnDef {
                    // Quoted: the probe is serialised for the planner, and a name
                    // like `null` would not read back as one.
                    name: crate::model::ident::quote(column),
                    data_type: None,
                })
                .collect(),
            ..alias
        }),
        sample: None,
    };
    true
}

impl Engine {
    /// Walk the queries nested inside `body`: a `WITH` written in a derived table
    /// is typed too.
    fn type_set_expr<'a>(
        &'a self,
        session: &'a Session,
        body: &'a mut SetExpr,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EmulatorError>> + Send + 'a>>
    {
        Box::pin(async move {
            match body {
                SetExpr::Select(select) => {
                    for table in &mut select.from {
                        Box::pin(self.type_factor(session, &mut table.relation)).await?;
                        for join in &mut table.joins {
                            Box::pin(self.type_factor(session, &mut join.relation)).await?;
                        }
                    }
                    Ok(())
                }
                SetExpr::Query(query) => Box::pin(self.type_query_anchors(session, query)).await,
                SetExpr::SetOperation { left, right, .. } => {
                    Box::pin(self.type_set_expr(session, left)).await?;
                    Box::pin(self.type_set_expr(session, right)).await
                }
                _ => Ok(()),
            }
        })
    }

    fn type_factor<'a>(
        &'a self,
        session: &'a Session,
        factor: &'a mut TableFactor,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EmulatorError>> + Send + 'a>>
    {
        Box::pin(async move {
            match factor {
                TableFactor::Derived { subquery, .. } => {
                    Box::pin(self.type_query_anchors(session, subquery)).await
                }
                TableFactor::NestedJoin {
                    table_with_joins, ..
                } => {
                    Box::pin(self.type_factor(session, &mut table_with_joins.relation)).await?;
                    for join in &mut table_with_joins.joins {
                        Box::pin(self.type_factor(session, &mut join.relation)).await?;
                    }
                    Ok(())
                }
                _ => Ok(()),
            }
        })
    }
}
