//! Snowflake's common type for the result branches of `CASE` and `IFF`.
//!
//! `SELECT CASE WHEN b THEN 1 ELSE 2.5 END` is `NUMBER(2,1)` in Snowflake and
//! its `THEN 1` row prints `1.0`: the branches are resolved to one type and
//! every branch is converted to it. Neither `functions/case` nor `functions/iff`
//! states the rule — the `CASE` page has no returns section and the `IFF` page
//! only says "can return a value of any type" — so the table below is read from
//! `sql-reference/data-type-conversion` (the same pair rules `set_operations`
//! applies to a `UNION`'s columns) plus a live account for the pairs that page
//! leaves to per-position behaviour. `IFF` needs no separate treatment:
//! `str_rewrite` turns `IFF(c, a, b)` into `CASE WHEN c THEN a ELSE b END` before
//! planning.
//!
//! | branches present | result | conversion |
//! |---|---|---|
//! | `NULL` with anything | the other type | — |
//! | fixed-point only | `NUMBER(max integer digits, max scale)` | exact |
//! | fixed-point + `FLOAT` | `FLOAT` | exact |
//! | `NUMBER` + `BOOLEAN` | `BOOLEAN` | zero → FALSE, else TRUE |
//! | `NUMBER` + `VARCHAR` | the number, the text read as `NUMBER(18,5)` | text → number, `100038` |
//! | `FLOAT` + `VARCHAR` | `FLOAT` | text → `FLOAT` |
//! | `BOOLEAN` + `VARCHAR` | whichever branch comes **first** | text → `BOOLEAN` on the accept list (`100037`), or `BOOLEAN` → `'true'`/`'false'` |
//! | `DATE`/`TIMESTAMP` + `VARCHAR` | the temporal type | text → date |
//!
//! The kinds decide, not a fold: numbers merge with either `BOOLEAN` or text and
//! never win, a `NULL` branch takes no part, and the one order-sensitive pair is
//! `BOOLEAN` with text — `CASE WHEN b THEN 'a' WHEN b THEN 1 ELSE TRUE END` is
//! `VARCHAR` where the same three types with the boolean first are `BOOLEAN`.
//!
//! DataFusion declares a `CASE` column as its *first* `THEN` branch's type while
//! its executor converts the branches, so a mixed `CASE` plans one type over
//! batches of another. The conversion is therefore written into the plan: each
//! branch is converted to the resolved type, which is what the executor would do
//! anyway and what the column is declared as. The resolution table itself is
//! `common_types`.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, ScalarValue, TableReference};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::expr::Case;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{Cast, Expr, ExprSchemable, LogicalPlan};

use super::bool_udf::{self, BoolFunction, is_boolean_type};
use super::common_types::{common_type, is_numeric, literal_type, string_literal};
use super::num_semantics::{self, PositionalNumber};
use super::scalars::is_text;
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
        .filter(|((_, name), (_, field))| name != field.name())
        .map(|((qualifier, name), (_, field))| Renamed {
            qualifier: qualifier.clone(),
            before: name.clone(),
            after: field.name().clone(),
        })
        .collect()
}

/// The name a column reference has to use now, if a rewritten child renamed it.
///
/// A node above a rewrite refers to its input's outputs by name, and a rebuilt
/// node recomputes those names from the expressions it now holds: `ORDER BY CASE
/// WHEN b THEN 1 ELSE 2.5 END` inside `ROW_NUMBER() OVER (…)` names the window
/// column after the `CASE`'s formatted text, which the added conversions change.
/// The reference is matched positionally, so the rename follows the field and
/// not the name; two candidates that disagree leave the reference alone and the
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

/// One result branch of a `CASE`: the expression, the type it contributes to the
/// resolution, the type its expression really has, and the text it spells when it
/// is a string constant that reads as a number.
///
/// The two types differ for a numeric string constant: `'1'` is a `VARCHAR`
/// expression that *contributes* `NUMBER(1,0)`, so it still needs the cast even
/// when the resolved type already matches what it contributes.
struct Branch {
    expression: Expr,
    actual: DataType,
    literal: Option<DataType>,
    number_text: Option<String>,
}

/// Convert the result branches of one `CASE` to a common type.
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
    let mut resolved = Vec::with_capacity(branches.len());
    for branch in &branches {
        let Ok(actual) = branch.get_type(scope.as_ref()) else {
            return Transformed::no(Expr::Case(case));
        };
        resolved.push(Branch {
            expression: (*branch).clone(),
            actual,
            literal: literal_type(branch),
            number_text: string_literal(branch).map(str::to_string),
        });
    }
    let Some(target) = resolve(&resolved) else {
        return Transformed::no(Expr::Case(case));
    };

    let mut changed = false;
    let mut when_then_expr = case.when_then_expr.clone();
    for (index, (_, then)) in when_then_expr.iter_mut().enumerate() {
        let branch = &resolved[index];
        if branch.actual != target {
            changed = true;
            **then = convert(branch, &target);
        }
    }
    let else_expr = match &case.else_expr {
        Some(_) => {
            let branch = &resolved[when_then_expr.len()];
            if branch.actual != target {
                changed = true;
                Some(Box::new(convert(branch, &target)))
            } else {
                case.else_expr.clone()
            }
        }
        None => None,
    };
    if !changed {
        return Transformed::no(Expr::Case(case));
    }
    // A column's name on the wire is its plan field's name, which a `CASE`
    // otherwise takes from the text it formats itself as. A node that names its
    // own output after a *containing* expression (a window column is named after
    // the whole `ORDER BY CASE …`) still moves, which `renamed_column` follows.
    let name = Expr::Case(case.clone()).schema_name().to_string();
    let coerced = Case {
        expr: case.expr,
        when_then_expr,
        else_expr,
    };
    Transformed::yes(Expr::Case(coerced).alias(name))
}

/// The type every branch converts to, or `None` when the branches have no rule
/// a live account confirmed.
///
/// The rule is over the *kinds* of branch present, not a fold: with `BOOLEAN` and
/// text both present the first branch decides between them (`THEN 'a' … ELSE
/// TRUE` is `VARCHAR`, `THEN 1 … ELSE 'a' … TRUE` is `BOOLEAN`), while numbers
/// merge with either kind and never win — `THEN 'a' … ELSE 1` is `NUMBER(18,5)`
/// and `THEN 1 … ELSE TRUE` is `BOOLEAN`. A `NULL` branch takes no part, which is
/// why `THEN NULL` never decides.
fn resolve(branches: &[Branch]) -> Option<DataType> {
    let present = branches
        .iter()
        .filter(|branch| !matches!(branch.actual, DataType::Null))
        .collect::<Vec<_>>();
    let first = present.first()?;
    let has_boolean = present.iter().any(|branch| is_boolean_type(&branch.actual));
    let has_text = present.iter().any(|branch| is_text(&branch.actual));
    if has_boolean && has_text {
        return Some(if is_text(&first.actual) {
            first.actual.clone()
        } else {
            DataType::Boolean
        });
    }
    if has_boolean {
        // A temporal branch has no rule against `BOOLEAN`; Snowflake rejects the
        // statement (`001038`) and the planner here reports its own error.
        return present
            .iter()
            .all(|branch| is_boolean_type(&branch.actual) || is_numeric(&branch.actual))
            .then_some(DataType::Boolean);
    }
    // Numbers and text, merged from the last branch backwards. A branch that is a
    // numeric literal or a numeric string constant merges as the number it
    // spells, so `THEN 1 … ELSE 2.5` is `NUMBER(2,1)` rather than `(38,1)`; when
    // the branches are text only, the merge stays text and no conversion happens.
    let mut merged: Option<DataType> = None;
    for branch in present.iter().rev() {
        let data_type = branch
            .literal
            .clone()
            .unwrap_or_else(|| branch.actual.clone());
        merged = Some(match merged {
            None => data_type,
            Some(accumulated) => common_type(&data_type, &accumulated)?,
        });
    }
    merged
}

/// Convert one branch to the resolved type.
///
/// `BOOLEAN` is the only target a plain cast cannot reach: `NUMBER` → `BOOLEAN`
/// is the zero test and `VARCHAR` → `BOOLEAN` is the accept list, both of which
/// [`super::bool_udf`] already owns (`sf_bool_coerce`). The other direction,
/// `BOOLEAN` → `VARCHAR`, is `sf_bool_text`, so `TRUE` becomes `'true'` and not
/// Arrow's `"TRUE"`.
fn convert(branch: &Branch, target: &DataType) -> Expr {
    if matches!(target, DataType::Boolean) && branch.actual != DataType::Null {
        return call(BoolFunction::Coerce, branch.expression.clone());
    }
    if matches!(branch.actual, DataType::Boolean) && is_text(target) {
        return call(BoolFunction::Text, branch.expression.clone());
    }
    // An exponent spelling such as `'1e3'` reaches a numeric type here, and the
    // cast of a text *expression* does not accept it, so the constant is written
    // positionally first — the same normalisation `num_rewrite` applies to
    // `'1e3'::NUMBER`.
    let expression = match &branch.number_text {
        Some(text) => match num_semantics::positional_number(text) {
            PositionalNumber::Value(positional) => {
                Expr::Literal(ScalarValue::Utf8(Some(positional)), None)
            }
            _ => branch.expression.clone(),
        },
        None => branch.expression.clone(),
    };
    Expr::Cast(Cast::new(Box::new(expression), target.clone()))
}

fn call(function: BoolFunction, argument: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(bool_udf::udf(function)),
        vec![argument],
    ))
}
