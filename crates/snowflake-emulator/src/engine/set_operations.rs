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
//! The resolution table is the one documented on
//! `sql-reference/data-type-conversion` (`%cm%` = coercible):
//!
//! | pair | result |
//! |---|---|
//! | `NULL` + any | the other type |
//! | fixed-point + fixed-point | `NUMBER(max integer digits + max scale)` |
//! | fixed-point + floating | `FLOAT` |
//! | `VARCHAR` + fixed-point | the fixed-point type |
//! | `VARCHAR` + floating | `FLOAT` |
//! | `DATE` + `TIMESTAMP` | the timestamp type |
//! | `TIMESTAMP_NTZ` + `TIMESTAMP_LTZ`/`_TZ` | the offset-bearing timestamp type |
//!
//! Pairs Snowflake does not coerce stay an error; the docs list e.g.
//! `BOOLEAN` → `NUMBER` as "explicit cast only".
//!
//! `INTERSECT` and `EXCEPT` never reach this module as a set-operation node: the
//! planner has already turned them into a semi/anti join. Their key columns are
//! converted the same way, which matters because DataFusion's own join coercion
//! puts a text column and a numeric one on the *text* side: `SELECT '1'
//! INTERSECT SELECT 1` compared `'1'` with `'1'` by luck, and `SELECT '42'
//! EXCEPT SELECT 1` returned the text rather than the number.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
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

/// Snowflake's maximum `NUMBER` precision.
const MAX_PRECISION: u8 = 38;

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
    let mut targets = Vec::with_capacity(width);
    for index in 0..width {
        let mut target = honest[0].schema().field(index).data_type().clone();
        for input in honest.iter().skip(1) {
            let other = input.schema().field(index).data_type();
            target =
                common_type(&target, other).ok_or_else(|| incompatible(index, &target, other))?;
        }
        targets.push(target);
    }

    let needs_cast = honest.iter().any(|input| {
        (0..width).any(|index| input.schema().field(index).data_type() != &targets[index])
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
    use datafusion::common::ExprSchema;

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
        let left_type = left
            .schema()
            .field_from_column(left_column)?
            .data_type()
            .clone();
        let right_type = right
            .schema()
            .field_from_column(right_column)?
            .data_type()
            .clone();
        let target = common_type(&left_type, &right_type)
            .ok_or_else(|| incompatible(index, &left_type, &right_type))?;
        if left_type != target {
            left_targets.push((left_column.name.clone(), target.clone()));
        }
        if right_type != target {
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

/// The type a set-operation column takes when its branches produce `left` and
/// `right`, or `None` when Snowflake refuses the combination.
fn common_type(left: &DataType, right: &DataType) -> Option<DataType> {
    use DataType::*;
    if left == right {
        return Some(left.clone());
    }
    match (left, right) {
        (Null, other) | (other, Null) => return Some(other.clone()),
        _ => {}
    }
    if is_fixed_point(left) && is_fixed_point(right) {
        return Some(merge_fixed_point(left, right));
    }
    if is_numeric(left) && is_numeric(right) {
        // `FLOAT` wins over any fixed-point type; two float widths pick the wide one.
        return Some(Float64);
    }
    // `VARCHAR → NUMBER[(p,s)]` and `VARCHAR → FLOAT` are both coercions in the
    // documented table, so text follows the numeric branch.
    if is_text(left) && is_fixed_point(right) {
        return Some(fixed_point(right));
    }
    if is_fixed_point(left) && is_text(right) {
        return Some(fixed_point(left));
    }
    if is_float(left) && is_text(right) {
        return Some(left.clone());
    }
    if is_text(left) && is_float(right) {
        return Some(right.clone());
    }
    match (left, right) {
        (Date32 | Date64, Timestamp(unit, tz)) | (Timestamp(unit, tz), Date32 | Date64) => {
            Some(Timestamp(*unit, tz.clone()))
        }
        (Timestamp(left_unit, left_tz), Timestamp(right_unit, right_tz)) => Some(Timestamp(
            finer_unit(*left_unit, *right_unit),
            left_tz.clone().or_else(|| right_tz.clone()),
        )),
        _ => None,
    }
}

fn is_numeric(data_type: &DataType) -> bool {
    is_fixed_point(data_type) || is_float(data_type)
}

fn is_fixed_point(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

fn is_float(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Float16 | DataType::Float32 | DataType::Float64
    )
}

fn is_text(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// `NUMBER` form of a fixed-point type. Integers are `NUMBER(38,0)`, which is
/// how the engine already declares an integer column.
fn fixed_point(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Decimal128(precision, scale) => DataType::Decimal128(*precision, *scale),
        DataType::Decimal256(precision, scale) => DataType::Decimal128(
            (*precision).min(MAX_PRECISION),
            (*scale).clamp(0, MAX_PRECISION as i8),
        ),
        _ => DataType::Decimal128(MAX_PRECISION, 0),
    }
}

/// `NUMBER(p, s)` for two fixed-point branches: the wider integer part and the
/// larger scale both have to survive, capped at Snowflake's 38 digits.
fn merge_fixed_point(left: &DataType, right: &DataType) -> DataType {
    let DataType::Decimal128(left_precision, left_scale) = fixed_point(left) else {
        unreachable!("fixed_point always yields DECIMAL128");
    };
    let DataType::Decimal128(right_precision, right_scale) = fixed_point(right) else {
        unreachable!("fixed_point always yields DECIMAL128");
    };
    let integer_digits = (i32::from(left_precision) - i32::from(left_scale))
        .max(i32::from(right_precision) - i32::from(right_scale));
    let scale = left_scale.max(right_scale);
    let precision = (integer_digits + i32::from(scale)).min(i32::from(MAX_PRECISION)) as u8;
    DataType::Decimal128(precision, scale)
}

fn finer_unit(left: TimeUnit, right: TimeUnit) -> TimeUnit {
    fn rank(unit: TimeUnit) -> u8 {
        match unit {
            TimeUnit::Second => 0,
            TimeUnit::Millisecond => 1,
            TimeUnit::Microsecond => 2,
            TimeUnit::Nanosecond => 3,
        }
    }
    if rank(right) > rank(left) {
        right
    } else {
        left
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn merged(left: DataType, right: DataType) -> DataType {
        common_type(&left, &right).expect("types merge")
    }

    #[test]
    fn fixed_point_keeps_scale_and_widens_precision() {
        assert_eq!(
            merged(DataType::Decimal128(5, 2), DataType::Decimal128(10, 2)),
            DataType::Decimal128(10, 2)
        );
        assert_eq!(
            merged(DataType::Decimal128(2, 1), DataType::Decimal128(3, 2)),
            DataType::Decimal128(3, 2)
        );
        assert_eq!(
            merged(DataType::Int64, DataType::Decimal128(2, 1)),
            DataType::Decimal128(MAX_PRECISION, 1)
        );
        // Precision is capped at 38; the integer part gives way before the scale.
        assert_eq!(
            merged(DataType::Decimal128(38, 0), DataType::Decimal128(2, 1)),
            DataType::Decimal128(MAX_PRECISION, 1)
        );
    }

    #[test]
    fn null_takes_the_other_branch_type() {
        assert_eq!(merged(DataType::Null, DataType::Int64), DataType::Int64);
        assert_eq!(merged(DataType::Utf8, DataType::Null), DataType::Utf8);
    }

    #[test]
    fn text_follows_the_numeric_branch() {
        assert_eq!(
            merged(DataType::Utf8, DataType::Decimal128(10, 2)),
            DataType::Decimal128(10, 2)
        );
        assert_eq!(
            merged(DataType::Int64, DataType::Utf8),
            DataType::Decimal128(MAX_PRECISION, 0)
        );
        assert_eq!(merged(DataType::Utf8, DataType::Float64), DataType::Float64);
    }

    #[test]
    fn date_and_timestamp_combine() {
        assert_eq!(
            merged(
                DataType::Date32,
                DataType::Timestamp(TimeUnit::Nanosecond, None)
            ),
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
        assert_eq!(
            merged(
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            ),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
        );
    }

    #[test]
    fn non_coercible_pairs_stay_errors() {
        // `BOOLEAN → NUMBER` is "explicit cast only" in the conversion table.
        assert!(common_type(&DataType::Boolean, &DataType::Int64).is_none());
        assert!(common_type(&DataType::Binary, &DataType::Int64).is_none());
        assert!(common_type(&DataType::Date32, &DataType::Int64).is_none());
    }
}
