//! Snowflake's common type for the result branches of `CASE` and `IFF`.
//!
//! `SELECT CASE WHEN b THEN 1 ELSE 2.5 END` is `NUMBER(2,1)` in Snowflake and
//! its `THEN 1` row prints `1.0`: the branches are resolved to one type and
//! every branch is converted to it. Neither `functions/case` nor
//! `functions/iff` states this — the `CASE` page has no returns section and the
//! `IFF` page only says "can return a value of any type" — so the rule is the
//! pair table on `sql-reference/data-type-conversion`, the same one
//! `set_operations` applies to a `UNION`'s columns. `IFF` needs no separate
//! treatment: `str_rewrite` turns `IFF(c, a, b)` into `CASE WHEN c THEN a ELSE b
//! END` before planning.
//!
//! DataFusion declares a `CASE` column as its *first* `THEN` branch's type while
//! its executor converts the branches, so a mixed `CASE` plans an `Int64` column
//! whose batches are `DECIMAL` arrays. The conversion is therefore written into
//! the plan: each branch is cast to the resolved type, which is what the
//! executor would do anyway and what the column is declared as. The single
//! owner of the resolution table is `common_types`.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, TableReference};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::expr::Case;
use datafusion::logical_expr::{Cast, Expr, ExprSchemable, LogicalPlan};

use super::common_types::{common_type, is_numeric};
use crate::error::EmulatorError;

/// Rewrite every `CASE` so its result branches share one type.
///
/// Returns `None` when no `CASE` needed a conversion.
pub fn coerce(plan: LogicalPlan) -> Result<Option<LogicalPlan>, EmulatorError> {
    let coerced = coerce_node(plan)?;
    Ok(coerced.transformed.then_some(coerced.data))
}

fn coerce_node(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>, DataFusionError> {
    // A `CASE` can also sit in an expression subquery — `(SELECT CASE …)` or
    // `IN (SELECT CASE …)` — which is not one of the plan's inputs.
    let mapped = plan.map_subqueries(coerce_node)?;
    let mut changed = mapped.transformed;
    let plan = mapped.data;
    let children = plan
        .inputs()
        .iter()
        .map(|input| (*input).clone())
        .collect::<Vec<_>>();
    let mut inputs = Vec::with_capacity(children.len());
    let mut renamed = Vec::new();
    for child in children {
        let before = child
            .schema()
            .iter()
            .map(|(qualifier, field)| (qualifier.cloned(), field.name().clone()))
            .collect::<Vec<_>>();
        let coerced = coerce_node(child)?;
        changed |= coerced.transformed;
        if coerced.transformed {
            renamed.extend(renamed_fields(&before, coerced.data.schema()));
        }
        inputs.push(coerced.data);
    }

    // An expression's columns come from below its node — a projection's own
    // schema holds the aliases it produces, not the columns its expression
    // reads. Only a node with several inputs (a join sees both sides) is
    // resolved against its own schema.
    let scope = match inputs.as_slice() {
        [input] => Arc::clone(input.schema()),
        _ => Arc::clone(plan.schema()),
    };
    let mut expressions = Vec::new();
    let mut rewritten = false;
    for expression in plan.expressions() {
        let coerced = coerce_expression(expression, &scope, &renamed)?;
        rewritten |= coerced.transformed;
        expressions.push(coerced.data);
    }

    if !rewritten && !changed {
        return Ok(Transformed::new(plan, false, TreeNodeRecursion::Continue));
    }
    // A rebuilt child does not update its parent: `LogicalPlan` nodes keep the
    // schema they were planned with, so every node above a rewrite is rebuilt
    // from its (possibly rewritten) expressions.
    let plan = plan.with_new_exprs(expressions, inputs)?;
    Ok(Transformed::new(plan, true, TreeNodeRecursion::Continue))
}

/// A child output whose name a rewrite changed: the qualifier and name it was
/// referenced by, and the name its field carries now.
struct Renamed {
    qualifier: Option<TableReference>,
    before: String,
    after: String,
}

/// Pair every field of a rewritten child with the name it had before.
fn renamed_fields(before: &[(Option<TableReference>, String)], after: &DFSchema) -> Vec<Renamed> {
    before
        .iter()
        .zip(after.iter())
        .filter_map(|((qualifier, name), (_, field))| {
            (name != field.name()).then(|| Renamed {
                qualifier: qualifier.clone(),
                before: name.clone(),
                after: field.name().clone(),
            })
        })
        .collect()
}

/// The name a column reference has to use now, if a rewritten child renamed it.
///
/// A node above a rewrite refers to its input's outputs by name, and a rebuilt
/// node recomputes those names from the expressions it now holds: `ORDER BY CASE
/// WHEN b THEN 1 ELSE 2.5 END` inside `ROW_NUMBER() OVER (…)` names the window
/// column after the `CASE`'s formatted text, which the added `CAST`s change. The
/// reference is matched positionally, so the rename follows the field and not
/// the name; two candidates that disagree leave the reference alone and the
/// plan reports its own unresolved column.
fn renamed_column(column: &Column, renamed: &[Renamed]) -> Option<String> {
    let mut candidates = renamed.iter().filter(|renamed| {
        renamed.before == column.name
            && match &column.relation {
                Some(relation) => renamed.qualifier.as_ref() == Some(relation),
                None => true,
            }
    });
    let first = candidates.next()?;
    if candidates.any(|other| other.after != first.after) {
        return None;
    }
    Some(first.after.clone())
}

/// Rewrite every `CASE` inside one expression, innermost first, following the
/// names a rewritten input moved.
fn coerce_expression(
    expression: Expr,
    scope: &Arc<DFSchema>,
    renamed: &[Renamed],
) -> Result<Transformed<Expr>, DataFusionError> {
    expression.transform_up(|expression| match expression {
        Expr::Column(mut column) => match renamed_column(&column, renamed) {
            Some(after) => {
                column.name = after;
                Ok(Transformed::yes(Expr::Column(column)))
            }
            None => Ok(Transformed::no(Expr::Column(column))),
        },
        Expr::Case(case) => Ok(coerce_case(case, scope)),
        other => Ok(Transformed::no(other)),
    })
}

/// Cast the result branches of one `CASE` to their common type.
///
/// The rewritten expression keeps the name the original had, as an `Alias`: a
/// column's name on the wire is its plan field's name, which a `CASE` otherwise
/// takes from the text it formats itself as (`CAST(… CASE …)`). A node that
/// names its own output after a *containing* expression — a window column is
/// named after the whole `ORDER BY CASE …` — still moves, which
/// `renamed_column` follows.
fn coerce_case(case: Case, scope: &Arc<DFSchema>) -> Transformed<Expr> {
    let mut branches = case
        .when_then_expr
        .iter()
        .map(|(_, then)| then.as_ref())
        .collect::<Vec<_>>();
    if let Some(else_expr) = case.else_expr.as_deref() {
        branches.push(else_expr);
    }
    // A branch whose type does not resolve here is left to the planner, so a
    // statement this rule cannot read plans exactly as it would without it.
    let mut types = Vec::with_capacity(branches.len());
    for branch in &branches {
        match branch.get_type(scope.as_ref()) {
            Ok(data_type) => types.push(data_type),
            Err(_) => return Transformed::no(Expr::Case(case)),
        }
    }
    // Numbers only. `BOOLEAN` has no common type with `NUMBER` in the
    // conversion table, and a text branch is resolved by the planner today, so
    // those pairs keep the answer they had (`docs/number-functions.md` lists
    // the ones still different from Snowflake).
    if !types
        .iter()
        .all(|data_type| is_numeric(data_type) || *data_type == DataType::Null)
    {
        return Transformed::no(Expr::Case(case));
    }
    let mut target = DataType::Null;
    for data_type in &types {
        match common_type(&target, data_type) {
            Some(merged) => target = merged,
            None => return Transformed::no(Expr::Case(case)),
        }
    }
    if target == DataType::Null {
        return Transformed::no(Expr::Case(case));
    }

    let mut changed = false;
    let mut when_then_expr = case.when_then_expr.clone();
    for (index, (_, then)) in when_then_expr.iter_mut().enumerate() {
        if types[index] != target {
            **then = Expr::Cast(Cast::new(then.clone(), target.clone()));
            changed = true;
        }
    }
    let else_expr = match &case.else_expr {
        Some(else_expr) if types[when_then_expr.len()] != target => {
            changed = true;
            Some(Box::new(Expr::Cast(Cast::new(
                else_expr.clone(),
                target.clone(),
            ))))
        }
        other => other.clone(),
    };
    if !changed {
        return Transformed::no(Expr::Case(case));
    }
    let name = Expr::Case(case.clone()).schema_name().to_string();
    let coerced = Case {
        expr: case.expr,
        when_then_expr,
        else_expr,
    };
    Transformed::yes(Expr::Case(coerced).alias(name))
}
