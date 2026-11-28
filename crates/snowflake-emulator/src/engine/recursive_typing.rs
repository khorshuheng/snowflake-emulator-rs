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
//! `CAST(NULL AS <that type>)`. A position whose type cannot be spelled for the
//! planner (a binary column, an offset timestamp, a semi-structured value) is
//! reported instead, as is one whose type is still `NULL` (the recursive branch
//! only re-emits the untyped column): answering NULL would be worse than failing.
//!
//! A view is typed once, when it is created, and its stored definition keeps the
//! cast, so reading it plans the body once. Every other statement is typed before
//! it is planned: the CTE declarations of its queries and row sources, and every
//! query an expression holds (`UPDATE … SET c = (WITH RECURSIVE …) SELECT …`).

use std::collections::VecDeque;
use std::ops::ControlFlow;

use super::*;
use datafusion::arrow::datatypes::DataType as ArrowType;
use datafusion::sql::sqlparser::ast::{
    CastKind, CharacterLength, DataType, ExactNumberInfo, Expr, FromTable, Query, SelectItem,
    SetExpr, SetOperator, SetQuantifier, Statement, TableAlias, TableAliasColumnDef, TableFactor,
    TableWithJoins, TimezoneInfo, UpdateTableFromKind, Value, Values, VisitorMut,
};

impl Engine {
    /// Type every recursive CTE in `statement` whose anchor leaves a column
    /// untyped. A statement with none is left untouched.
    pub(crate) async fn type_recursive_anchors(
        &self,
        session: &Session,
        statement: &mut Statement,
    ) -> Result<(), EmulatorError> {
        // The declarations in the statement's own row sources first, then every
        // query an expression holds: a scalar subquery, an `IN (SELECT …)`, an
        // `EXISTS (…)`.
        match statement {
            Statement::Query(query) => Box::pin(self.type_query(session, query)).await?,
            Statement::Insert(insert) => {
                if let Some(source) = insert.source.as_mut() {
                    Box::pin(self.type_query(session, source)).await?;
                }
            }
            Statement::Update(update) => {
                if let Some(from) = update.from.as_mut() {
                    let tables = match from {
                        UpdateTableFromKind::BeforeSet(tables)
                        | UpdateTableFromKind::AfterSet(tables) => tables,
                    };
                    Box::pin(self.type_row_sources(session, tables)).await?;
                }
                Box::pin(self.type_factor(session, &mut update.table.relation)).await?;
            }
            Statement::Delete(delete) => {
                match &mut delete.from {
                    FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => {
                        Box::pin(self.type_row_sources(session, tables)).await?;
                    }
                }
                if let Some(using) = delete.using.as_mut() {
                    Box::pin(self.type_row_sources(session, using)).await?;
                }
            }
            Statement::Merge(merge) => {
                Box::pin(self.type_factor(session, &mut merge.source)).await?;
                Box::pin(self.type_factor(session, &mut merge.table)).await?;
            }
            _ => {}
        }
        Box::pin(self.type_statement_subqueries(session, statement)).await
    }

    fn type_query<'a>(
        &'a self,
        session: &'a Session,
        query: &'a mut Query,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EmulatorError>> + Send + 'a>>
    {
        Box::pin(async move {
            // A query an expression holds goes first: taking it out of the tree
            // means the walk below does not descend into it twice.
            Box::pin(self.type_expression_subqueries(session, query)).await?;
            if let Some(with) = query.with.as_mut() {
                for cte in &mut with.cte_tables {
                    Box::pin(self.type_cte(session, cte)).await?;
                }
            }
            Box::pin(self.type_set_expr(session, query.body.as_mut())).await
        })
    }

    /// Type one CTE's anchor, when its body is `<anchor> UNION ALL <recursive>`
    /// and the anchor leaves a column NULL.
    async fn type_cte(
        &self,
        session: &Session,
        cte: &mut datafusion::sql::sqlparser::ast::Cte,
    ) -> Result<(), EmulatorError> {
        let untyped = match union_all_branches(&cte.query) {
            Some((anchor, _)) => !untyped_positions(anchor).is_empty(),
            None => return Ok(()),
        };
        if !untyped {
            return Ok(());
        }
        let probe = cte.query.clone();
        let name = cte.alias.name.value.clone();
        let declared = cte
            .alias
            .columns
            .iter()
            .map(|column| column.name.value.clone())
            .collect::<Vec<_>>();
        let Some(inferred) =
            Box::pin(self.infer_anchor_types(session, &probe, &name, &declared)).await?
        else {
            return Ok(());
        };
        let Some(anchor) = anchor_branch_mut(&mut cte.query) else {
            return Ok(());
        };
        apply_types(&name, anchor, &inferred)
    }

    fn type_row_sources<'a>(
        &'a self,
        session: &'a Session,
        tables: &'a mut [TableWithJoins],
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EmulatorError>> + Send + 'a>>
    {
        Box::pin(async move {
            for table in tables {
                Box::pin(self.type_factor(session, &mut table.relation)).await?;
                for join in &mut table.joins {
                    Box::pin(self.type_factor(session, &mut join.relation)).await?;
                }
            }
            Ok(())
        })
    }

    fn type_set_expr<'a>(
        &'a self,
        session: &'a Session,
        body: &'a mut SetExpr,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), EmulatorError>> + Send + 'a>>
    {
        Box::pin(async move {
            match body {
                SetExpr::Select(select) => {
                    Box::pin(self.type_row_sources(session, &mut select.from)).await
                }
                SetExpr::Query(query) => Box::pin(self.type_query(session, query)).await,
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
                    Box::pin(self.type_query(session, subquery)).await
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

    /// Type every query a statement's expressions hold.
    async fn type_statement_subqueries(
        &self,
        session: &Session,
        statement: &mut Statement,
    ) -> Result<(), EmulatorError> {
        let mut taker = TakeSubqueries::default();
        let _ = statement.visit(&mut taker);
        let typed = Box::pin(self.type_taken(session, taker.taken)).await?;
        let mut restorer = RestoreSubqueries { typed };
        let _ = statement.visit(&mut restorer);
        Ok(())
    }

    /// Type every query one query's expressions hold.
    async fn type_expression_subqueries(
        &self,
        session: &Session,
        query: &mut Query,
    ) -> Result<(), EmulatorError> {
        let mut taker = TakeSubqueries::default();
        let _ = query.visit(&mut taker);
        let typed = Box::pin(self.type_taken(session, taker.taken)).await?;
        let mut restorer = RestoreSubqueries { typed };
        let _ = query.visit(&mut restorer);
        Ok(())
    }

    /// Type the queries taken out of the tree, in traversal order.
    async fn type_taken(
        &self,
        session: &Session,
        taken: Vec<Query>,
    ) -> Result<VecDeque<Query>, EmulatorError> {
        let mut typed = VecDeque::with_capacity(taken.len());
        for mut query in taken {
            Box::pin(self.type_query(session, &mut query)).await?;
            typed.push_back(query);
        }
        Ok(typed)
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
    ) -> Result<Option<Vec<Option<DataType>>>, EmulatorError> {
        let Some((anchor, recursive)) = union_all_branches(query) else {
            return Ok(None);
        };
        if untyped_positions(anchor).is_empty() {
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
        let statement = Query {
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
        };
        let mut statement = Statement::Query(Box::new(statement));
        let (columns, _) = Box::pin(self.planned_columns(session, &mut statement, None)).await?;
        Ok(Some(
            columns
                .iter()
                .map(|column| {
                    if column.arrow_type == ArrowType::Null {
                        None
                    } else {
                        cast_type(&crate::model::types::SnowflakeType::from_result_column(
                            column,
                        ))
                    }
                })
                .collect(),
        ))
    }
}

/// Take every query an expression holds out of the tree, so it can be typed with
/// an `await` and put back by [`RestoreSubqueries`] in the same order.
/// Take every query an expression holds out of the tree, so it can be typed with
/// an `await`; [`RestoreSubqueries`] puts the typed ones back in the same order.
#[derive(Default)]
struct TakeSubqueries {
    taken: Vec<Query>,
}

impl VisitorMut for TakeSubqueries {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Some(query) = expression_query(expr) {
            let taken = std::mem::replace(&mut **query, placeholder_query());
            self.taken.push(taken);
        }
        ControlFlow::Continue(())
    }
}

struct RestoreSubqueries {
    typed: VecDeque<Query>,
}

impl VisitorMut for RestoreSubqueries {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Some(query) = expression_query(expr)
            && let Some(typed) = self.typed.pop_front()
        {
            **query = typed;
        }
        ControlFlow::Continue(())
    }
}

/// The query an expression holds, when it holds one.
fn expression_query(expr: &mut Expr) -> Option<&mut Box<Query>> {
    match expr {
        Expr::Subquery(query) => Some(query),
        Expr::Exists { subquery, .. } => Some(subquery),
        Expr::InSubquery { subquery, .. } => Some(subquery),
        _ => None,
    }
}

/// A query that plans to nothing, in a slot [`RestoreSubqueries`] fills before the
/// statement is used again.
fn placeholder_query() -> Query {
    Query {
        with: None,
        body: Box::new(SetExpr::Values(Values {
            explicit_row: false,
            value_keyword: false,
            rows: Vec::new(),
        })),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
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

/// Positions whose anchor is a bare `NULL`: the projection of a `SELECT`, or a
/// column of a `VALUES` list that is NULL in every row.
fn untyped_positions(branch: &SetExpr) -> Vec<usize> {
    match branch {
        SetExpr::Select(select) => select
            .projection
            .iter()
            .enumerate()
            .filter(|(_, item)| match item {
                SelectItem::UnnamedExpr(expr) => is_null(expr),
                SelectItem::ExprWithAlias { expr, .. } => is_null(expr),
                _ => false,
            })
            .map(|(index, _)| index)
            .collect(),
        SetExpr::Values(values) => values_null_positions(values),
        SetExpr::Query(query) => untyped_positions(&query.body),
        _ => Vec::new(),
    }
}

/// Columns of a `VALUES` list that every row leaves NULL.
fn values_null_positions(values: &Values) -> Vec<usize> {
    let Some(width) = values.rows.iter().map(|row| row.content.len()).max() else {
        return Vec::new();
    };
    (0..width)
        .filter(|index| {
            values
                .rows
                .iter()
                .all(|row| row.content.get(*index).is_some_and(is_null))
        })
        .collect()
}

fn is_null(expr: &Expr) -> bool {
    matches!(expr, Expr::Value(value) if value.value == Value::Null)
}

/// Replace the anchor's `NULL`s with a cast to the type the recursive branch
/// produces, keeping each column's alias.
fn apply_types(
    cte_name: &str,
    branch: &mut SetExpr,
    types: &[Option<DataType>],
) -> Result<(), EmulatorError> {
    match branch {
        SetExpr::Select(select) => {
            for (index, item) in select.projection.iter_mut().enumerate() {
                let expr = match item {
                    SelectItem::UnnamedExpr(expr) => expr,
                    SelectItem::ExprWithAlias { expr, .. } => expr,
                    _ => continue,
                };
                if !is_null(expr) {
                    continue;
                }
                let Some(data_type) = types.get(index).and_then(Option::as_ref) else {
                    return Err(uninferrable(cte_name, index));
                };
                *expr = null_cast(expr, data_type);
            }
            Ok(())
        }
        SetExpr::Values(values) => {
            for index in values_null_positions(values) {
                let Some(data_type) = types.get(index).and_then(Option::as_ref) else {
                    return Err(uninferrable(cte_name, index));
                };
                for row in &mut values.rows {
                    if let Some(expr) = row.content.get_mut(index)
                        && is_null(expr)
                    {
                        *expr = null_cast(expr, data_type);
                    }
                }
            }
            Ok(())
        }
        SetExpr::Query(query) => apply_types(cte_name, &mut query.body, types),
        _ => Ok(()),
    }
}

fn uninferrable(cte_name: &str, index: usize) -> EmulatorError {
    EmulatorError::Unsupported(format!(
        "cannot infer the type of column {index} of recursive CTE '{cte_name}': its anchor is NULL \
         and no type can be read from the recursive branch. Cast the anchor's NULL \
         (CAST(NULL AS INTEGER))"
    ))
}

fn null_cast(expr: &Expr, data_type: &DataType) -> Expr {
    Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(expr.clone()),
        data_type: data_type.clone(),
        format: None,
        array: false,
    }
}

/// The cast target for a column type, or `None` when the planner has no spelling
/// for it: an offset timestamp keeps its offset beside the value, a binary or
/// semi-structured column has no cast target this engine plans.
fn cast_type(snowflake: &crate::model::types::SnowflakeType) -> Option<DataType> {
    use crate::model::types::SnowflakeType;
    Some(match snowflake {
        SnowflakeType::Integer => DataType::Decimal(ExactNumberInfo::PrecisionAndScale(38, 0)),
        SnowflakeType::Number { precision, scale } => DataType::Decimal(
            ExactNumberInfo::PrecisionAndScale(u64::from(*precision), i64::from(*scale)),
        ),
        SnowflakeType::Float => DataType::Double(ExactNumberInfo::None),
        SnowflakeType::Text { length } => match length {
            Some(length) => DataType::Varchar(Some(CharacterLength::IntegerLength {
                length: *length,
                unit: None,
            })),
            None => DataType::Text,
        },
        SnowflakeType::Boolean => DataType::Boolean,
        SnowflakeType::Date => DataType::Date,
        // Neither the planner nor the wire keeps a time or timestamp precision
        // here; the recursive term is coerced to this and carries the values.
        SnowflakeType::Time { .. } => DataType::Time(None, TimezoneInfo::None),
        SnowflakeType::TimestampNtz { precision } => {
            DataType::Timestamp(Some(u64::from(*precision)), TimezoneInfo::None)
        }
        SnowflakeType::Binary { .. }
        | SnowflakeType::TimestampLtz { .. }
        | SnowflakeType::TimestampTz { .. }
        | SnowflakeType::Variant
        | SnowflakeType::Object
        | SnowflakeType::Array
        | SnowflakeType::Geography
        | SnowflakeType::Geometry => return None,
    })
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
