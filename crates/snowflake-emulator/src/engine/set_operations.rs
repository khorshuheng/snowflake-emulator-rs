//! Snowflake's implicit type conversion across set-operation branches.
//!
//! A set operation requires the same number of columns on both sides, and the
//! docs' usage notes ask for a consistent data type per column
//! (`sql-reference/operators-query`). When the types differ, Snowflake resolves
//! a common type and converts the branches, which is why the docs' own example
//! (`VARCHAR` vs `INTEGER`) is accepted and only fails *while converting a
//! value*: `100038 (22018): Numeric value 'Smith, Jane' is not recognized`.
//!
//! DataFusion does the opposite: `UNION` keeps the first branch's schema and
//! concatenates the other branch's arrays unchanged, so a `DECIMAL(5,2)` branch
//! next to a `DECIMAL(10,2)` one produced batches whose types disagreed with the
//! plan. This module rewrites the plan before execution: every `UNION` input
//! gets a projection that casts each column to the resolved type, below the
//! `DISTINCT` that implements `UNION [DISTINCT]`, so duplicate elimination also
//! compares converted values.
//!
//! The resolution table itself is `common_types`, which `case_types` uses for
//! the result branches of `CASE`/`IFF`, so a set operation and a `CASE` cannot
//! resolve the same pair of types differently.
//!
//! `INTERSECT` and `EXCEPT` never reach this module as a set-operation node: the
//! planner has already turned them into a semi/anti join. Their key columns are
//! converted the same way, which matters because DataFusion's own join coercion
//! puts a text column and a numeric one on the *text* side: `SELECT '1'
//! INTERSECT SELECT 1` compared `'1'` with `'1'` by luck, and `SELECT '42'
//! EXCEPT SELECT 1` returned the text rather than the number.

use super::common_types::{common_type, is_numeric, literal_type};
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, NullEquality, TableReference};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    Cast, Distinct, Expr, Join, JoinType, LogicalPlan, LogicalPlanBuilder, Projection,
    SubqueryAlias, Union,
};
use datafusion::sql::sqlparser::ast::{
    Query, SetExpr, SetOperator, SetQuantifier, Statement, Visit, Visitor,
};

use crate::error::EmulatorError;

/// Rewrite every `UNION` so its branches share a column type.
///
/// Returns `None` when the plan already had matching types everywhere.
pub fn coerce(plan: LogicalPlan) -> Result<Option<LogicalPlan>, EmulatorError> {
    let coerced = coerce_node(plan)?;
    Ok(coerced.transformed.then_some(coerced.data))
}

/// Rewrite a plan node after its inputs, then refresh the schemas its ancestors
/// cached.
///
/// A rebuilt child does not update the parent: `LogicalPlan` nodes keep the
/// schema they were planned with, so a `Projection` over a widened union would
/// still report the old type. Every node above a rewrite is therefore rebuilt
/// with `with_new_exprs`, which recomputes it from the new inputs.
fn coerce_node(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>, DataFusionError> {
    // A union can also sit in an expression subquery — `(SELECT … UNION …)` or
    // `IN (SELECT … UNION …)` — which is not one of the plan's inputs.
    let mapped = plan.map_subqueries(coerce_node)?;
    let mut changed = mapped.transformed;
    let plan = mapped.data;
    let children = plan
        .inputs()
        .iter()
        .map(|input| (*input).clone())
        .collect::<Vec<_>>();
    let mut inputs = Vec::with_capacity(children.len());
    for child in children {
        let coerced = coerce_node(child)?;
        changed |= coerced.transformed;
        inputs.push(coerced.data);
    }
    let plan = match plan {
        LogicalPlan::Union(union) => {
            let (plan, union_changed) = coerce_union(union, inputs)?;
            changed |= union_changed;
            plan
        }
        LogicalPlan::Join(join) if is_set_operation_join(&join) => {
            let (plan, join_changed) = coerce_join(join, inputs)?;
            changed |= join_changed;
            plan
        }
        plan if changed => {
            let expressions = plan.expressions();
            plan.with_new_exprs(expressions, inputs)?
        }
        plan => plan,
    };
    Ok(Transformed::new(plan, changed, TreeNodeRecursion::Continue))
}

fn coerce_union(
    union: Union,
    inputs: Vec<LogicalPlan>,
) -> Result<(LogicalPlan, bool), DataFusionError> {
    // `UNION BY NAME` plans each input through a projection declared with the
    // union's column types, so a branch whose column really is `DECIMAL(10,2)`
    // still reports the first branch's `DECIMAL(5,2)`. Rebuilding those
    // projections from their own expressions recovers the branch's real type.
    let mut relaxed = false;
    let mut honest = Vec::with_capacity(inputs.len());
    for input in inputs {
        // A projection that cannot be rebuilt (duplicate output names, say)
        // keeps the schema it was planned with rather than failing the query.
        let rebuilt = match &input {
            LogicalPlan::Projection(projection) => {
                Projection::try_new(projection.expr.clone(), Arc::clone(&projection.input))
                    .ok()
                    .map(LogicalPlan::Projection)
            }
            _ => None,
        };
        match rebuilt {
            Some(rebuilt) if *rebuilt.schema() != *input.schema() => {
                relaxed = true;
                honest.push(rebuilt);
            }
            _ => honest.push(input),
        }
    }

    let width = union.schema.fields().len();
    if honest
        .iter()
        .any(|input| input.schema().fields().len() != width)
    {
        return Ok((LogicalPlan::Union(union), false));
    }
    let types = honest
        .iter()
        .map(|input| column_types(input, width))
        .collect::<Vec<_>>();
    let mut targets = Vec::with_capacity(width);
    for index in 0..width {
        let column = types
            .iter()
            .map(|branch| branch[index].clone())
            .collect::<Vec<_>>();
        targets.push(resolve(&column).ok_or_else(|| {
            let left = column[0].1.clone();
            let right = column
                .get(1)
                .map(|pair| pair.1.clone())
                .unwrap_or_else(|| left.clone());
            incompatible(index, &left, &right)
        })?);
    }

    let needs_cast = honest.iter().any(|input| {
        (0..width).any(|index| *input.schema().field(index).data_type() != targets[index])
    });
    if !needs_cast && !relaxed {
        return Ok((LogicalPlan::Union(union), false));
    }

    let mut coerced = Vec::with_capacity(honest.len());
    for input in &honest {
        let mut expressions = Vec::with_capacity(width);
        for (index, target) in targets.iter().enumerate() {
            let (qualifier, field) = input.schema().qualified_field(index);
            let column = Expr::Column(Column::new(qualifier.cloned(), field.name().clone()));
            let expression = if field.data_type() == target {
                column
            } else {
                Expr::Cast(Cast::new(Box::new(column), target.clone()))
            };
            expressions.push(expression.alias(union.schema.field(index).name().clone()));
        }
        let input = LogicalPlanBuilder::from(input.clone())
            .project(expressions)?
            .build()?;
        coerced.push(Arc::new(input));
    }

    // The union's own schema carries the resolved types. Set operations are
    // null-tolerant per branch, so a column is nullable if any branch's is.
    let fields = (0..width)
        .map(|index| {
            let field = union.schema.field(index);
            let nullable = honest
                .iter()
                .any(|input| input.schema().field(index).is_nullable());
            (
                Option::<TableReference>::None,
                Arc::new(Field::new(field.name(), targets[index].clone(), nullable)),
            )
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(DFSchema::new_with_metadata(
        fields,
        union.schema.metadata().clone(),
    )?);
    Ok((
        LogicalPlan::Union(Union {
            inputs: coerced,
            schema,
        }),
        true,
    ))
}

/// The type a join key's column has, read from the branch expression behind the
/// `Distinct`/`SubqueryAlias` wrappers when there is one.
///
/// The key itself is a column reference, so the schema alone would report
/// `VARCHAR` for `SELECT 1 INTERSECT SELECT '1'`; the branch's expression says the
/// constant is `NUMBER(1,0)`, which is what Snowflake compares and returns.
fn key_type(side: &LogicalPlan, column: &Column) -> Result<(DataType, DataType), DataFusionError> {
    let index = side.schema().index_of_column(column)?;
    let stored = side.schema().field(index).data_type().clone();
    match side_types(side).and_then(|types| types.get(index).cloned()) {
        Some(pair) => Ok(pair),
        None => Ok((stored.clone(), stored)),
    }
}

/// The type each column of one side of a set operation contributes, when the
/// side is a wrapped projection.
fn side_types(side: &LogicalPlan) -> Option<Vec<(DataType, DataType)>> {
    match side {
        LogicalPlan::Distinct(Distinct::All(inner)) => side_types(inner),
        LogicalPlan::SubqueryAlias(alias) => side_types(&alias.input),
        LogicalPlan::Projection(projection) => Some(column_types(side, projection.expr.len())),
        _ => None,
    }
}

/// One branch column's two types: what a numeric literal among the branches
/// spells, and what the plan really stores.
///
/// A projection's own expression decides the first — `SELECT '42'` contributes
/// `NUMBER(2,0)` because a numeric string *constant* is typed as the number it
/// spells (`common_types::literal_type`) — while the schema of the branch gives
/// the second. A branch that is a plain column read has both the same.
fn column_types(input: &LogicalPlan, width: usize) -> Vec<(DataType, DataType)> {
    let actual = |index: usize| input.schema().field(index).data_type().clone();
    match input {
        LogicalPlan::Projection(projection) if projection.expr.len() == width => (0..width)
            .map(|index| {
                let stored = actual(index);
                let literal =
                    literal_type(&projection.expr[index]).unwrap_or_else(|| stored.clone());
                (literal, stored)
            })
            .collect(),
        _ => (0..width)
            .map(|index| {
                let data_type = actual(index);
                (data_type.clone(), data_type)
            })
            .collect(),
    }
}

/// The type a `UNION` column takes from its branches.
///
/// The branches are merged as they are, and only a **numeric** result re-merges
/// them with each numeric literal typed by its digits: `SELECT 1 UNION ALL SELECT
/// 2.5` is `NUMBER(2,1)`, while a union of two numeric *strings* stays `VARCHAR`
/// (`'42'` and `'42.0'` are text, and Snowflake compares them as text there).
fn resolve(columns: &[(DataType, DataType)]) -> Option<DataType> {
    let mut merged: Option<DataType> = None;
    for (_, actual) in columns.iter().rev() {
        merged = Some(match merged {
            None => actual.clone(),
            Some(accumulated) => common_type(actual, &accumulated)?,
        });
    }
    let merged = merged?;
    if !is_numeric(&merged) {
        return Some(merged);
    }
    let mut precise: Option<DataType> = None;
    for (literal, actual) in columns.iter().rev() {
        let data_type = if is_numeric(literal) { literal } else { actual };
        precise = Some(match precise {
            None => data_type.clone(),
            Some(accumulated) => common_type(data_type, &accumulated)?,
        });
    }
    precise
}

/// Is this the semi/anti join `INTERSECT` / `EXCEPT` plans into?
///
/// The builder marks only those joins with `NullEquality::NullEqualsNull` (a
/// set operation treats NULL as a value) together with a semi/anti join type.
fn is_set_operation_join(join: &Join) -> bool {
    join.null_equality == NullEquality::NullEqualsNull
        && matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
}

/// Convert the key columns of an `INTERSECT` / `EXCEPT` join to a common type.
///
/// Both casts go below the wrappers the planner adds: below the `Distinct` that
/// implements the duplicate elimination, so rows that only become equal after
/// conversion are deduplicated once (`(SELECT '42' UNION ALL SELECT '42.0')
/// INTERSECT SELECT 42` is one row, not two), and below the `left`/`right`
/// `SubqueryAlias`, because the join keys are written against it.
fn coerce_join(
    join: Join,
    inputs: Vec<LogicalPlan>,
) -> Result<(LogicalPlan, bool), DataFusionError> {
    // `field_from_column` lives on `ExprSchema`, whose other methods would
    // shadow `DFSchema`'s inherent ones elsewhere in this module.
    let [left, right] = inputs.as_slice() else {
        return Ok((LogicalPlan::Join(join), false));
    };
    let mut left_targets = Vec::new();
    let mut right_targets = Vec::new();
    let mut left_keys = Vec::with_capacity(join.on.len());
    let mut right_keys = Vec::with_capacity(join.on.len());
    for (index, (left_key, right_key)) in join.on.iter().enumerate() {
        let (Expr::Column(left_column), Expr::Column(right_column)) = (left_key, right_key) else {
            return Ok((LogicalPlan::Join(join), false));
        };
        let left_types = key_type(left, left_column)?;
        let right_types = key_type(right, right_column)?;
        let target = resolve(&[left_types.clone(), right_types.clone()])
            .ok_or_else(|| incompatible(index, &left_types.1, &right_types.1))?;
        if left_types.1 != target {
            left_targets.push((left_column.name.clone(), target.clone()));
        }
        if right_types.1 != target {
            right_targets.push((right_column.name.clone(), target.clone()));
        }
        left_keys.push(left_column.clone());
        right_keys.push(right_column.clone());
    }
    if left_targets.is_empty() && right_targets.is_empty() {
        return Ok((LogicalPlan::Join(join), false));
    }

    let left = cast_below_wrappers(left.clone(), &left_targets)?;
    let right = cast_below_wrappers(right.clone(), &right_targets)?;
    let plan = LogicalPlanBuilder::from(left)
        .join_detailed(
            right,
            join.join_type,
            (left_keys, right_keys),
            join.filter.clone(),
            join.null_equality,
        )?
        .build()?;
    Ok((plan, true))
}

/// Insert the cast projection below the wrappers `INTERSECT`/`EXCEPT` come with:
/// the `Distinct` that removes duplicates (so it compares converted values) and
/// the `SubqueryAlias` that keeps the two sides' qualifiers apart (the join keys
/// are written against it, so casting outside it would lose `left.`/`right.`).
fn cast_below_wrappers(
    input: LogicalPlan,
    targets: &[(String, DataType)],
) -> Result<LogicalPlan, DataFusionError> {
    match input {
        LogicalPlan::Distinct(Distinct::All(inner)) => Ok(LogicalPlan::Distinct(Distinct::All(
            Arc::new(cast_below_wrappers((*inner).clone(), targets)?),
        ))),
        LogicalPlan::SubqueryAlias(alias) => {
            let plan = cast_below_wrappers((*alias.input).clone(), targets)?;
            Ok(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(plan),
                alias.alias.clone(),
            )?))
        }
        input => cast_columns(input, targets),
    }
}

/// Wrap `input` in a projection that casts the named columns to their target
/// type, keeping every other column and every name as it was.
fn cast_columns(
    input: LogicalPlan,
    targets: &[(String, DataType)],
) -> Result<LogicalPlan, DataFusionError> {
    let width = input.schema().fields().len();
    let mut expressions = Vec::with_capacity(width);
    for index in 0..width {
        let (qualifier, field) = input.schema().qualified_field(index);
        let column = Expr::Column(Column::new(qualifier.cloned(), field.name().clone()));
        let expression = match targets
            .iter()
            .find(|(name, _)| name == field.name())
            .map(|(_, target)| target)
        {
            Some(target) if field.data_type() != target => {
                Expr::Cast(Cast::new(Box::new(column), target.clone())).alias(field.name().clone())
            }
            _ => column,
        };
        expressions.push(expression);
    }
    LogicalPlanBuilder::from(input)
        .project(expressions)?
        .build()
}

fn incompatible(index: usize, left: &DataType, right: &DataType) -> DataFusionError {
    DataFusionError::External(Box::new(EmulatorError::Sql(format!(
        "Set operation column {} has incompatible types {} and {}",
        index + 1,
        left,
        right
    ))))
}

/// Reject the quantifiers Snowflake's grammar does not allow.
///
/// `sql-reference/operators-query` gives `UNION` an optional `{ DISTINCT | ALL }`
/// and `BY NAME`, but `INTERSECT` and `{ MINUS | EXCEPT }` take neither, so
/// `INTERSECT ALL` or `EXCEPT BY NAME` are syntax errors (Snowflake code 001003)
/// rather than set operations with a quantifier.
pub fn reject_unsupported_quantifiers(statement: &Statement) -> Result<(), EmulatorError> {
    struct Reject;
    impl Visitor for Reject {
        type Break = EmulatorError;

        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
            check_set_expr(&query.body)
        }
    }

    fn check_set_expr(body: &SetExpr) -> ControlFlow<EmulatorError> {
        let SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } = body
        else {
            return ControlFlow::Continue(());
        };
        if !matches!(op, SetOperator::Union) && !matches!(set_quantifier, SetQuantifier::None) {
            return ControlFlow::Break(EmulatorError::Sql(format!(
                "SQL compilation error: syntax error: unexpected '{set_quantifier}' after {op}"
            )));
        }
        check_set_expr(left)?;
        check_set_expr(right)
    }

    let mut reject = Reject;
    match statement.visit(&mut reject) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(error) => Err(error),
    }
}
