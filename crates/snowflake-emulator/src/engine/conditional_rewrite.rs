//! The conditional expressions whose result type Snowflake resolves and
//! DataFusion does not: `COALESCE`, `ZEROIFNULL`/`NULLIFZERO`, the
//! `GREATEST`/`LEAST` families, and a `CASE` over a semi-structured value.
//!
//! Two conversions, at two points of the pipeline, because each reads the
//! statement in a different form.
//!
//! **`COALESCE` as a `CASE` chain** ([`rewrite_statement`], before the JSON pass).
//! `functions/coalesce` says Snowflake converts the arguments to a common type
//! ("if one of the input expressions is a numeric type, the return type is also a
//! numeric type") and fails only when the conversion is impossible. DataFusion's
//! `coalesce` instead requires the arguments to *already* share a type, so
//! `COALESCE(text_col, TRUE)` is refused as `coalesce(Utf8, Boolean)` and
//! `COALESCE(int_col, FALSE)` as `coalesce(Int64, Boolean)`. A live account
//! answers the first as `VARCHAR` (`'text'`, `'true'`) and the second as
//! `BOOLEAN` — the same rule `case_types` already applies to a `CASE`'s result
//! branches, so the expression is written the way `functions/coalesce` defines
//! it: "returns the first non-NULL expression among its arguments".
//!
//! `ZEROIFNULL(x)` and `NULLIFZERO(x)` are the same shape with a fixed `0`: a
//! `CASE` answers them with the argument's own type, which is what
//! `functions/zeroifnull` and `functions/nullifzero` document ("The data type of
//! the return value is `NUMBER(p, s)` … depend[ing] upon the input expression").
//! Written as a `CASE` they also inherit the planner's refusal of a text or
//! boolean argument, where a UDF would have to re-derive the numeric type.
//!
//! **A `CASE` with a semi-structured branch** ([`rewrite_branches`], after the
//! JSON pass, so a path read is the `sf_json_get` call whose type the function
//! tables know). Snowflake types the result from the branches, and the pairs
//! involving `VARIANT`/`OBJECT`/`ARRAY` are measured:
//!
//! | branches | result | value of a structured branch |
//! |---|---|---|
//! | semi-structured + text | the text type | the JSON text of it |
//! | semi-structured + nothing else | the semi-structured type | its JSON text |
//! | semi-structured + `BOOLEAN`, boolean first | `BOOLEAN` | read as a boolean |
//!
//! A structured value is stored as its JSON text here, so the *arrow* type of a
//! `CASE` says `Utf8` whichever branch comes first: the branch that does not
//! belong to the result type is converted in the plan ([`to_variant`] wraps a SQL
//! value as its JSON counterpart, `sf_json_text` unwraps a JSON string), and
//! [`super::stmt_columns`] declares the result from the branches rather than the
//! arrow type.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken;
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, CaseWhen, DataType as SqlDataType, Expr, Function, FunctionArgumentList,
    FunctionArguments, Statement, UnaryOperator, Value, VisitMut, VisitorMut,
};

use super::array_udf;
use super::ast_helpers::{call_arguments, function_expr};
use super::conditional_udf::GreatestFunction;
use super::json_rewrite::{self, JsonContext};
use super::json_udf;
use super::str_udf;
use super::try_cast_rules;
use crate::model::types::{SnowflakeType, TimestampTypeMapping};

/// `COALESCE(a, b, …)` as the `CASE` chain it means, and the two `0` guards.
///
/// `NVL` is spelled `COALESCE` only after the rewrites, on the final text
/// (`sql_text`), and `IFNULL` is turned into a call by `str_rewrite` later, so
/// both names are handled here as well.
pub fn rewrite_statement(statement: &mut Statement) {
    let mut rewriter = Conditional;
    let _ = statement.visit(&mut rewriter);
}

struct Conditional;

impl VisitorMut for Conditional {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let Expr::Function(function) = expr else {
            return ControlFlow::Continue(());
        };
        let Some(name) = plain_call_name(function) else {
            return ControlFlow::Continue(());
        };
        let Some(arguments) = call_arguments(function) else {
            return ControlFlow::Continue(());
        };
        match name.as_str() {
            "coalesce" | "nvl" | "ifnull" => {
                // No argument is the planner's arity error; one argument is the
                // value itself.
                if let Some(replacement) = coalesce_case(arguments) {
                    *expr = replacement;
                }
            }
            // `ZEROIFNULL(x)` is `0` when the argument is NULL and the argument
            // itself otherwise, and `NULLIFZERO(x)` is the mirror of it.
            "zeroifnull" => {
                if let [value] = arguments.as_slice() {
                    *expr = case_expr(
                        Some(Expr::IsNull(Box::new(value.clone()))),
                        zero_literal(),
                        value.clone(),
                    );
                }
            }
            "nullifzero" => {
                if let [value] = arguments.as_slice() {
                    *expr = case_expr(
                        Some(Expr::BinaryOp {
                            left: Box::new(value.clone()),
                            op: BinaryOperator::Eq,
                            right: Box::new(zero_literal()),
                        }),
                        Expr::Value(Value::Null.into()),
                        value.clone(),
                    );
                }
            }
            // `GREATEST`/`LEAST` reach DataFusion's built-ins, whose NULL sorts
            // smallest instead of poisoning the result. Rename both plain and
            // `_IGNORE_NULLS` names onto the Snowflake UDFs; the JSON pass turns
            // a semi-structured call into the VARIANT form.
            "greatest" | "greatest_ignore_nulls" | "least" | "least_ignore_nulls" => {
                if let Some(function) = GreatestFunction::from_sql_name(&name) {
                    *expr = function_expr(function.name(), arguments);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// `CASE WHEN <condition> THEN <then> ELSE <otherwise> END`.
fn case_expr(condition: Option<Expr>, then_value: Expr, otherwise: Expr) -> Expr {
    Expr::Case {
        case_token: AttachedToken::empty(),
        end_token: AttachedToken::empty(),
        operand: None,
        conditions: condition
            .map(|condition| CaseWhen {
                condition,
                result: then_value,
            })
            .into_iter()
            .collect(),
        else_result: Some(Box::new(otherwise)),
    }
}

/// The `COALESCE` chain, or `None` for no argument (which stays a call, so the
/// planner reports its own arity error).
fn coalesce_case(arguments: Vec<Expr>) -> Option<Expr> {
    match arguments.len() {
        0 => None,
        1 => arguments.into_iter().next(),
        _ => {
            let (last, earlier) = arguments.split_last().expect("more than one argument");
            Some(Expr::Case {
                case_token: AttachedToken::empty(),
                end_token: AttachedToken::empty(),
                operand: None,
                conditions: earlier
                    .iter()
                    .map(|argument| CaseWhen {
                        condition: Expr::IsNotNull(Box::new(argument.clone())),
                        result: argument.clone(),
                    })
                    .collect(),
                else_result: Some(Box::new(last.clone())),
            })
        }
    }
}

fn zero_literal() -> Expr {
    Expr::Value(Value::Number("0".to_string(), false).into())
}

/// The lower-cased last part of a call's name, with plain positional arguments
/// and no window frame, `FILTER` or `WITHIN GROUP`.
fn plain_call_name(function: &Function) -> Option<String> {
    if function.over.is_some() || function.filter.is_some() || !function.within_group.is_empty() {
        return None;
    }
    if !matches!(
        &function.args,
        FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            clauses,
            ..
        }) if clauses.is_empty()
    ) {
        return None;
    }
    function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.to_ascii_lowercase())
}

/// Give every `CASE` with a semi-structured branch Snowflake's result type, and
/// convert the branches that do not belong to it.
pub fn rewrite_branches(statement: &mut Statement, context: &JsonContext) {
    let mut rewriter = Branches { context };
    let _ = statement.visit(&mut rewriter);
}

struct Branches<'a> {
    context: &'a JsonContext,
}

impl VisitorMut for Branches<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let Expr::Case {
            conditions,
            else_result,
            ..
        } = expr
        else {
            return ControlFlow::Continue(());
        };
        let Some(kinds) = case_kinds(conditions, else_result.as_deref(), self.context) else {
            return ControlFlow::Continue(());
        };
        let Some(result) = resolve(&kinds) else {
            return ControlFlow::Continue(());
        };
        let mut branches: Vec<&mut Expr> =
            conditions.iter_mut().map(|when| &mut when.result).collect();
        if let Some(else_result) = else_result.as_mut() {
            branches.push(else_result);
        }
        match result {
            // A JSON branch is already the value the column holds; a SQL branch is
            // wrapped so a string keeps its quotes and a boolean or a number is
            // rendered as its JSON counterpart.
            Kind::Structured(_) => {
                for branch in branches {
                    if matches!(branch_kind(branch, self.context), Some(Kind::Structured(_))) {
                        continue;
                    }
                    *branch = function_expr("to_variant", vec![branch.clone()]);
                }
            }
            // Text wins over a structured branch, and a JSON string becomes the
            // text it holds: `COALESCE(v:name, s)` answers `a`, not `"a"`.
            Kind::Text => {
                for branch in branches {
                    if matches!(branch_kind(branch, self.context), Some(Kind::Structured(_))) {
                        *branch = function_expr("sf_json_text", vec![branch.clone()]);
                    }
                }
            }
            // `BOOLEAN`, `NUMBER` and the rest keep the type `case_types` resolves
            // from the arrow types; a structured branch reaches it as the JSON text
            // the conversion reads.
            Kind::Boolean | Kind::Other | Kind::Null => {}
        }
        ControlFlow::Continue(())
    }
}

/// A `CASE` result branch's kind, as far as the result type is concerned.
#[derive(Clone, PartialEq)]
pub(crate) enum Kind {
    /// A `VARIANT`/`OBJECT`/`ARRAY` value, which this engine stores as JSON text.
    Structured(SnowflakeType),
    Text,
    Boolean,
    /// A number, a temporal — anything that neither wins over text nor over a
    /// structured branch.
    Other,
    /// A `NULL`, which takes the other side's kind.
    Null,
}

/// Snowflake's kind for one result branch (on the left) against the resolution of
/// the branches to its right — a live account's answers, folded from the right.
pub(crate) fn combine(left: Kind, right: Kind) -> Kind {
    match (left, right) {
        (Kind::Null, right) => right,
        (left, Kind::Null) => left,
        // `CASE WHEN … THEN v:name ELSE s END` and `COALESCE(v:name, s)` both
        // answer the text value, unquoted.
        (Kind::Structured(_), Kind::Text) | (Kind::Text, Kind::Structured(_)) => Kind::Text,
        // The one pair a structured branch loses to a boolean: when the boolean
        // comes first. `CASE WHEN … THEN FALSE ELSE v:flag END` is `BOOLEAN`,
        // while the variant first answers `VARIANT`.
        (Kind::Boolean, Kind::Structured(_)) => Kind::Boolean,
        (Kind::Text, Kind::Boolean) => Kind::Text,
        (Kind::Boolean, Kind::Text) => Kind::Boolean,
        (Kind::Text, Kind::Text) => Kind::Text,
        // Everything else yields to a structured branch: `COALESCE(v:num, 7)` is
        // `VARIANT`, and so is `COALESCE(v:flag, FALSE)`.
        (Kind::Structured(kind), _) => Kind::Structured(kind),
        (_, Kind::Structured(kind)) => Kind::Structured(kind),
        // A number or a temporal wins over text, which is the pair table
        // `common_types` states.
        _ => Kind::Other,
    }
}

/// The kind of a whole `CASE`, folded from its last branch to its first.
pub(crate) fn resolve(branches: &[Kind]) -> Option<Kind> {
    let (last, earlier) = branches.split_last()?;
    Some(
        earlier
            .iter()
            .rev()
            .fold(last.clone(), |right, left| combine(left.clone(), right)),
    )
}

/// Whether a `CASE` has a branch a semi-structured result could come from. Only
/// then is the branch resolution asked for a type Snowflake decides and the arrow
/// schema cannot.
pub(crate) fn has_structured(branches: &[Kind]) -> bool {
    branches
        .iter()
        .any(|branch| matches!(branch, Kind::Structured(_)))
}

fn case_kinds(
    conditions: &[CaseWhen],
    else_result: Option<&Expr>,
    context: &JsonContext,
) -> Option<Vec<Kind>> {
    let mut kinds = Vec::with_capacity(conditions.len() + 1);
    for when in conditions {
        kinds.push(branch_kind(&when.result, context)?);
    }
    // A `CASE` without `ELSE` answers NULL, which takes the other side's kind.
    kinds.push(match else_result {
        Some(else_result) => branch_kind(else_result, context)?,
        None => Kind::Null,
    });
    Some(kinds)
}

/// The kind of one result branch, or `None` when the expression's type cannot be
/// decided here — the branch is then left as written, and the planner reports
/// whatever it would have reported.
fn branch_kind(expr: &Expr, context: &JsonContext) -> Option<Kind> {
    branch_kind_direct(expr, context).or_else(|| {
        // The expression-type resolver already owns literals, arithmetic, a
        // scalar subquery and the calls the UDF layers declare. Ask it before
        // declining, so a branch the direct match does not name still gets its
        // `VARIANT` pair resolved instead of leaving the `CASE` as planned.
        try_cast_rules::expression_type(expr, context, TimestampTypeMapping::Ntz)
            .map(|snowflake_type| kind_of_type(&snowflake_type))
    })
}

fn branch_kind_direct(expr: &Expr, context: &JsonContext) -> Option<Kind> {
    if let Some(snowflake_type) = json_rewrite::semi_structured_type(expr, context) {
        return Some(Kind::Structured(snowflake_type));
    }
    match expr {
        Expr::Nested(inner) => branch_kind(inner, context),
        Expr::Value(value) => Some(match &value.value {
            Value::Null => Kind::Null,
            Value::Boolean(_) => Kind::Boolean,
            Value::SingleQuotedString(_)
            | Value::DoubleQuotedString(_)
            | Value::TripleSingleQuotedString(_)
            | Value::TripleDoubleQuotedString(_)
            | Value::EscapedStringLiteral(_) => Kind::Text,
            _ => Kind::Other,
        }),
        Expr::Cast { data_type, .. } => Some(kind_of_sql_type(data_type)),
        // A column keeps the type the catalog (or the enclosing body) declares.
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
            context.column_type(expr).map(|kind| kind_of_type(&kind))
        }
        Expr::Case {
            conditions,
            else_result,
            ..
        } => resolve(&case_kinds(conditions, else_result.as_deref(), context)?),
        Expr::Function(function) => function_kind(function),
        Expr::BinaryOp { op, .. } if is_boolean_operator(op) => Some(Kind::Boolean),
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            ..
        } => Some(Kind::Boolean),
        Expr::IsNull(_) | Expr::IsNotNull(_) | Expr::IsTrue(_) | Expr::IsFalse(_) => {
            Some(Kind::Boolean)
        }
        _ => None,
    }
}

fn is_boolean_operator(op: &BinaryOperator) -> bool {
    matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::And
            | BinaryOperator::Or
    )
}

fn kind_of_sql_type(data_type: &SqlDataType) -> Kind {
    match data_type {
        SqlDataType::Boolean | SqlDataType::Bool => Kind::Boolean,
        SqlDataType::Varchar(_)
        | SqlDataType::Char(_)
        | SqlDataType::CharVarying(_)
        | SqlDataType::CharacterVarying(_)
        | SqlDataType::Text
        | SqlDataType::String(_)
        | SqlDataType::Nvarchar(_)
        | SqlDataType::CharacterLargeObject(_)
        | SqlDataType::CharLargeObject(_) => Kind::Text,
        _ => Kind::Other,
    }
}

/// A declared `SnowflakeType` as a branch kind.
pub(crate) fn kind_of_type(snowflake_type: &SnowflakeType) -> Kind {
    match snowflake_type {
        SnowflakeType::Variant | SnowflakeType::Object | SnowflakeType::Array => {
            Kind::Structured(snowflake_type.clone())
        }
        SnowflakeType::Text { .. } => Kind::Text,
        SnowflakeType::Boolean => Kind::Boolean,
        _ => Kind::Other,
    }
}

/// The kind a call returns, from the function tables that already declare it.
fn function_kind(function: &Function) -> Option<Kind> {
    if function.over.is_some() {
        return None;
    }
    let name = function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.to_ascii_lowercase())?;
    let snowflake_type = json_udf::function_type(&name)
        .or_else(|| array_udf::function_type(&name))
        .or_else(|| super::conditional_udf::function_type(&name))
        .or_else(|| str_udf::function_type(&name))?;
    Some(kind_of_type(&snowflake_type))
}
