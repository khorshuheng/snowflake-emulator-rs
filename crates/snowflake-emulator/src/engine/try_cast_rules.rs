//! The source-type contract of `TRY_CAST`, and the plan-time check for types the
//! AST rewrite cannot see.
//!
//! `sql-reference/functions/try_cast` states the function "only works for string
//! expressions", and a live account enforces that as a compile error: a
//! cross-type non-string source is refused before execution with
//! `001065 Function TRY_CAST cannot be used with arguments of types …`, or with
//! `001007 invalid type […] for parameter 'TO_*'` when the target's conversion
//! function is the layer that refuses it. A handful of same-type casts are
//! accepted as identities (`BOOLEAN`, `DATE`, `VARIANT`, `ARRAY`, …), and
//! `ARRAY`/`OBJECT` widen to `VARIANT`; `TIME` and the `TIMESTAMP` family are not
//! identity casts. `NULL` is accepted for every target.
//!
//! Literals, typed strings, casts, columns and the common function families are
//! decided here. An expression whose type is still unknown is wrapped in
//! [`SOURCE_MARKER`]; [`validate_plan`] reads its planned Arrow type and applies
//! the same rule, then strips the marker. That keeps the rule complete for
//! aggregates, subqueries, `CASE` and user functions without making the AST pass
//! guess.

use std::ops::ControlFlow;
use std::sync::LazyLock;

use datafusion::arrow::datatypes::DataType as ArrowDataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result as DfResult, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, Expr as LogicalExpr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, CastKind, DataType as SqlDataType, Expr, Query, SelectItem, SetExpr, Statement,
    UnaryOperator, Value, VisitMut, VisitorMut,
};

use super::ast_helpers::function_expr;
use super::json_rewrite::JsonContext;
use super::query_names::ProjectionNamer;
use super::{
    array_udf, bool_udf, dt_udf, json_udf, num_udf, str_codec, str_convert, str_misc, str_rewrite,
    str_udf,
};
use crate::error::EmulatorError;
use crate::model::types::{
    DEFAULT_VARCHAR_LENGTH, MAX_BINARY_LENGTH, MAX_VARCHAR_LENGTH, SnowflakeType,
    TimestampTypeMapping,
};

const SOURCE_MARKER: &str = "sf_try_cast_source";

static MARKER_SIGNATURE: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Volatile));

/// Passes its first argument through unchanged; the extra arguments carry the
/// `TRY_CAST` source text and target metadata for [`validate_plan`].
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TryCastSourceUdf;

impl ScalarUDFImpl for TryCastSourceUdf {
    fn name(&self) -> &str {
        SOURCE_MARKER
    }

    fn signature(&self) -> &Signature {
        &MARKER_SIGNATURE
    }

    fn return_type(&self, arg_types: &[ArrowDataType]) -> DfResult<ArrowDataType> {
        Ok(arg_types.first().cloned().unwrap_or(ArrowDataType::Null))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Ok(args
            .args
            .into_iter()
            .next()
            .unwrap_or(ColumnarValue::Scalar(ScalarValue::Null)))
    }
}

pub(crate) fn udfs() -> Vec<ScalarUDF> {
    vec![ScalarUDF::new_from_impl(TryCastSourceUdf)]
}

#[derive(Debug, Clone)]
enum Source {
    /// An untyped NULL is accepted for every target.
    Null,
    Known(SnowflakeType),
    /// A type this pass cannot see; wrapped in the marker and checked on the plan.
    Unknown,
}

enum Decision {
    None,
    Error(EmulatorError),
    ReplaceExpr(Expr),
    WrapSource(Expr),
}

pub(crate) fn rewrite_statement(
    statement: &mut Statement,
    context: &JsonContext,
    mapping: TimestampTypeMapping,
) -> Result<(), EmulatorError> {
    let mut visitor = TryCastVisitor {
        context,
        mapping,
        names: ProjectionNamer::default(),
        error: None,
    };
    let _ = statement.visit(&mut visitor);
    match visitor.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

struct TryCastVisitor<'a> {
    context: &'a JsonContext,
    mapping: TimestampTypeMapping,
    names: ProjectionNamer,
    error: Option<EmulatorError>,
}

impl VisitorMut for TryCastVisitor<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.enter(&query.body);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.leave(query.body.as_mut());
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.error.is_some() {
            return ControlFlow::Break(());
        }
        let decision = match expr {
            Expr::Cast {
                kind: CastKind::TryCast | CastKind::SafeCast,
                expr: inner,
                data_type,
                ..
            } => self.decide(inner, data_type),
            _ => return ControlFlow::Continue(()),
        };
        match decision {
            Decision::None => {}
            Decision::Error(error) => {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
            Decision::ReplaceExpr(replacement) => *expr = replacement,
            Decision::WrapSource(marker) => {
                if let Expr::Cast { expr: inner, .. } = expr {
                    **inner = marker;
                }
            }
        }
        ControlFlow::Continue(())
    }
}

impl TryCastVisitor<'_> {
    fn decide(&self, inner: &Expr, data_type: &SqlDataType) -> Decision {
        let source = source_type(inner, self.context, self.mapping);
        if matches!(source, Source::Null) {
            if let Ok(target) = SnowflakeType::from_sql_with_mapping(data_type, self.mapping)
                && let Some(replacement) = null_replacement(inner, &target)
            {
                return Decision::ReplaceExpr(replacement);
            }
            return Decision::None;
        }
        let target = match SnowflakeType::from_sql_with_mapping(data_type, self.mapping) {
            Ok(target) => target,
            Err(_) => return Decision::None,
        };
        let source = match source {
            Source::Known(source) => source,
            Source::Null => return Decision::None,
            Source::Unknown => {
                if matches!(
                    target,
                    SnowflakeType::Variant
                        | SnowflakeType::Array
                        | SnowflakeType::Object
                        | SnowflakeType::Geography
                        | SnowflakeType::Geometry
                ) {
                    return Decision::Error(unknown_semistructured_refusal(
                        inner, &target, data_type,
                    ));
                }
                let label = target_label(data_type, &target, &SnowflakeType::Text { length: None });
                let marker = marker_expr(
                    inner.clone(),
                    expr_text(inner),
                    &target,
                    label,
                    has_temporal_precision(data_type),
                );
                return Decision::WrapSource(marker);
            }
        };
        let label = target_label(data_type, &target, &source);
        match check_source(&source, &target, label, &expr_text(inner), true, inner) {
            Some(error) => Decision::Error(error),
            None => Decision::None,
        }
    }
}

/// The replacement for `TRY_CAST(NULL AS <target>)` when the target's ordinary
/// cast path cannot plan an untyped NULL.
fn null_replacement(inner: &Expr, target: &SnowflakeType) -> Option<Expr> {
    match target {
        SnowflakeType::Array => Some(function_expr("sf_json_array", vec![inner.clone()])),
        SnowflakeType::Object => Some(function_expr("sf_json_object", vec![inner.clone()])),
        SnowflakeType::Binary { .. } => Some(function_expr("TRY_TO_BINARY", vec![inner.clone()])),
        SnowflakeType::Geography => Some(function_expr("sf_geography_null", vec![inner.clone()])),
        SnowflakeType::Geometry => Some(function_expr("sf_geometry_null", vec![inner.clone()])),
        _ => None,
    }
}

fn marker_expr(
    source: Expr,
    source_text: String,
    target: &SnowflakeType,
    target_label_base: String,
    has_precision: bool,
) -> Expr {
    function_expr(
        SOURCE_MARKER,
        vec![
            source,
            string_value(source_text),
            string_value(target_tag(target).to_string()),
            string_value(target_label_base),
            Expr::Value(Value::Boolean(has_precision).into()),
        ],
    )
}

fn string_value(value: String) -> Expr {
    Expr::Value(Value::SingleQuotedString(value).into())
}

fn target_tag(target: &SnowflakeType) -> &'static str {
    match target {
        SnowflakeType::Integer | SnowflakeType::Number { .. } => "NUMBER",
        SnowflakeType::Float => "FLOAT",
        SnowflakeType::Text { .. } => "VARCHAR",
        SnowflakeType::Binary { .. } => "BINARY",
        SnowflakeType::Boolean => "BOOLEAN",
        SnowflakeType::Date => "DATE",
        SnowflakeType::Time { .. } => "TIME",
        SnowflakeType::TimestampNtz { .. } => "TIMESTAMP_NTZ",
        SnowflakeType::TimestampLtz { .. } => "TIMESTAMP_LTZ",
        SnowflakeType::TimestampTz { .. } => "TIMESTAMP_TZ",
        SnowflakeType::Variant => "VARIANT",
        SnowflakeType::Object => "OBJECT",
        SnowflakeType::Array => "ARRAY",
        SnowflakeType::Geography => "GEOGRAPHY",
        SnowflakeType::Geometry => "GEOMETRY",
    }
}

fn target_from_tag(tag: &str) -> Option<SnowflakeType> {
    Some(match tag {
        "NUMBER" => SnowflakeType::Number {
            precision: 38,
            scale: 0,
        },
        "FLOAT" => SnowflakeType::Float,
        "VARCHAR" => SnowflakeType::Text { length: None },
        "BINARY" => SnowflakeType::Binary { length: None },
        "BOOLEAN" => SnowflakeType::Boolean,
        "DATE" => SnowflakeType::Date,
        "TIME" => SnowflakeType::Time { precision: 9 },
        "TIMESTAMP_NTZ" => SnowflakeType::TimestampNtz { precision: 9 },
        "TIMESTAMP_LTZ" => SnowflakeType::TimestampLtz { precision: 9 },
        "TIMESTAMP_TZ" => SnowflakeType::TimestampTz { precision: 9 },
        "VARIANT" => SnowflakeType::Variant,
        "OBJECT" => SnowflakeType::Object,
        "ARRAY" => SnowflakeType::Array,
        "GEOGRAPHY" => SnowflakeType::Geography,
        "GEOMETRY" => SnowflakeType::Geometry,
        _ => return None,
    })
}

fn check_source(
    source: &SnowflakeType,
    target: &SnowflakeType,
    target_label: String,
    source_text: &str,
    allow_identity: bool,
    inner: &Expr,
) -> Option<EmulatorError> {
    // Targets outside the documented subset: ARRAY/VARIANT/OBJECT and the
    // spatial types are only accepted as identities (or ARRAY/OBJECT ->
    // VARIANT); the live service refuses every other source.
    match target {
        SnowflakeType::Variant => {
            if matches!(
                source,
                SnowflakeType::Variant | SnowflakeType::Array | SnowflakeType::Object
            ) {
                return None;
            }
            return Some(unsupported_try_cast(source_label(source), target_label));
        }
        SnowflakeType::Array => {
            if source == &SnowflakeType::Array {
                return None;
            }
            return Some(unsupported_try_cast(source_label(source), target_label));
        }
        SnowflakeType::Object | SnowflakeType::Geography | SnowflakeType::Geometry => {
            if source == target {
                return None;
            }
            return Some(target_refusal(source, target, inner));
        }
        _ => {}
    }

    if matches!(source, SnowflakeType::Text { .. }) {
        return None;
    }

    // Same-type identities are accepted, except for TIME and TIMESTAMP_*.
    let same_label = source_label(source) == target_label;
    let temporal_identity = matches!(
        source,
        SnowflakeType::Time { .. }
            | SnowflakeType::TimestampNtz { .. }
            | SnowflakeType::TimestampLtz { .. }
            | SnowflakeType::TimestampTz { .. }
    );
    if allow_identity && same_label && !temporal_identity {
        return None;
    }

    Some(rejection_error(source, target, source_text, target_label))
}

fn target_refusal(source: &SnowflakeType, target: &SnowflakeType, inner: &Expr) -> EmulatorError {
    let parameter = match target {
        SnowflakeType::Object => "TO_OBJECT",
        SnowflakeType::Geography => "TO_GEOGRAPHY",
        SnowflakeType::Geometry => "TO_GEOMETRY",
        _ => "TO_VARIANT",
    };
    if matches!(source, SnowflakeType::Variant) {
        return unsupported_try_cast(source_label(source), target.sql_type());
    }
    EmulatorError::InvalidTypeForParameter {
        expression: format!("TRY_CAST({})", expr_text(inner)),
        parameter: parameter.to_string(),
    }
}

fn unknown_semistructured_refusal(
    inner: &Expr,
    target: &SnowflakeType,
    data_type: &SqlDataType,
) -> EmulatorError {
    match target {
        SnowflakeType::Object | SnowflakeType::Geography | SnowflakeType::Geometry => {
            let parameter = match target {
                SnowflakeType::Object => "TO_OBJECT",
                SnowflakeType::Geography => "TO_GEOGRAPHY",
                _ => "TO_GEOMETRY",
            };
            EmulatorError::InvalidTypeForParameter {
                expression: format!("TRY_CAST({})", expr_text(inner)),
                parameter: parameter.to_string(),
            }
        }
        _ => unsupported_try_cast(
            "VARCHAR".to_string(),
            target_label(data_type, target, &SnowflakeType::Text { length: None }),
        ),
    }
}

fn rejection_error(
    source: &SnowflakeType,
    target: &SnowflakeType,
    source_text: &str,
    target_label: String,
) -> EmulatorError {
    // The targets whose conversion function is the refusing layer answer
    // `001007`; the rest answer `001065` from TRY_CAST's own argument check.
    let parameter = match (target, source) {
        (SnowflakeType::Date, SnowflakeType::Number { .. } | SnowflakeType::Integer)
        | (SnowflakeType::Date, SnowflakeType::Boolean)
        | (SnowflakeType::Date, SnowflakeType::Time { .. }) => Some("TO_DATE"),
        (SnowflakeType::Time { .. }, SnowflakeType::Number { .. } | SnowflakeType::Integer)
        | (SnowflakeType::Time { .. }, SnowflakeType::Boolean)
        | (SnowflakeType::Time { .. }, SnowflakeType::Date) => Some("TO_TIME"),
        (SnowflakeType::Binary { .. }, SnowflakeType::Number { .. } | SnowflakeType::Integer)
        | (SnowflakeType::Binary { .. }, SnowflakeType::Boolean)
        | (SnowflakeType::Binary { .. }, SnowflakeType::Date | SnowflakeType::Time { .. })
        | (SnowflakeType::Binary { .. }, SnowflakeType::Array | SnowflakeType::Object) => {
            Some("TO_BINARY")
        }
        (SnowflakeType::Boolean, SnowflakeType::Date) => Some("TO_BOOLEAN"),
        (SnowflakeType::Number { .. }, SnowflakeType::Date)
        | (SnowflakeType::Integer, SnowflakeType::Date) => Some("TO_NUMBER"),
        (SnowflakeType::TimestampNtz { .. }, SnowflakeType::Boolean) => Some("TO_TIMESTAMP_NTZ"),
        (SnowflakeType::TimestampLtz { .. }, SnowflakeType::Boolean) => Some("TO_TIMESTAMP_LTZ"),
        (SnowflakeType::TimestampTz { .. }, SnowflakeType::Boolean) => Some("TO_TIMESTAMP_TZ"),
        _ => None,
    };
    if let Some(parameter) = parameter {
        return EmulatorError::InvalidTypeForParameter {
            expression: format!("TRY_CAST({source_text})"),
            parameter: parameter.to_string(),
        };
    }
    unsupported_try_cast(source_label(source), target_label)
}

pub(crate) fn expression_type(
    expr: &Expr,
    context: &JsonContext,
    mapping: TimestampTypeMapping,
) -> Option<SnowflakeType> {
    match source_type(expr, context, mapping) {
        Source::Known(data_type) => Some(data_type),
        Source::Null | Source::Unknown => None,
    }
}

fn source_type(expr: &Expr, context: &JsonContext, mapping: TimestampTypeMapping) -> Source {
    match expr {
        Expr::Nested(inner) => source_type(inner, context, mapping),
        Expr::Value(value) => match &value.value {
            Value::Null => Source::Null,
            Value::Boolean(_) => Source::Known(SnowflakeType::Boolean),
            Value::Number(text, _) => Source::Known(number_type(text)),
            Value::SingleQuotedString(text)
            | Value::EscapedStringLiteral(text)
            | Value::NationalStringLiteral(text)
            | Value::TripleSingleQuotedString(text)
            | Value::TripleDoubleQuotedString(text) => Source::Known(SnowflakeType::Text {
                length: Some(text.chars().count() as u64),
            }),
            Value::DollarQuotedString(value) => Source::Known(SnowflakeType::Text {
                length: Some(value.value.chars().count() as u64),
            }),
            _ => Source::Known(SnowflakeType::Text { length: None }),
        },
        Expr::TypedString(typed) => SnowflakeType::from_sql_with_mapping(&typed.data_type, mapping)
            .map(Source::Known)
            .unwrap_or(Source::Unknown),
        Expr::Cast { data_type, .. } => {
            if let Ok(data_type) = SnowflakeType::from_sql_with_mapping(data_type, mapping) {
                Source::Known(data_type)
            } else {
                Source::Unknown
            }
        }
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => context
            .column_type(expr)
            .map(Source::Known)
            .unwrap_or(Source::Unknown),
        Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => source_type(expr, context, mapping),
        Expr::UnaryOp { .. } => Source::Unknown,
        Expr::BinaryOp { left, op, right } => match op {
            BinaryOperator::StringConcat => Source::Known(SnowflakeType::Text { length: None }),
            BinaryOperator::Plus | BinaryOperator::Minus
                if matches!(right.as_ref(), Expr::Interval(_)) =>
            {
                match source_type(left, context, mapping) {
                    Source::Known(
                        data_type @ (SnowflakeType::Date
                        | SnowflakeType::Time { .. }
                        | SnowflakeType::TimestampNtz { .. }
                        | SnowflakeType::TimestampLtz { .. }
                        | SnowflakeType::TimestampTz { .. }),
                    ) => Source::Known(data_type),
                    Source::Known(other) => Source::Known(other),
                    Source::Null => Source::Null,
                    Source::Unknown => Source::Unknown,
                }
            }
            BinaryOperator::Plus
            | BinaryOperator::Minus
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
            | BinaryOperator::Modulo => {
                let left = source_type(left, context, mapping);
                let right = source_type(right, context, mapping);
                if matches!(left, Source::Known(SnowflakeType::Float))
                    || matches!(right, Source::Known(SnowflakeType::Float))
                {
                    Source::Known(SnowflakeType::Float)
                } else if matches!(left, Source::Unknown) || matches!(right, Source::Unknown) {
                    Source::Unknown
                } else if matches!(left, Source::Null) && matches!(right, Source::Null) {
                    Source::Null
                } else {
                    Source::Known(SnowflakeType::Number {
                        precision: 38,
                        scale: 0,
                    })
                }
            }
            BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
            | BinaryOperator::And
            | BinaryOperator::Or => Source::Known(SnowflakeType::Boolean),
            _ => Source::Unknown,
        },
        Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsNotTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsNotFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotUnknown(_)
        | Expr::IsDistinctFrom(_, _)
        | Expr::IsNotDistinctFrom(_, _)
        | Expr::Between { .. }
        | Expr::InList { .. }
        | Expr::InSubquery { .. }
        | Expr::InUnnest { .. }
        | Expr::Exists { .. }
        | Expr::Like { .. }
        | Expr::ILike { .. }
        | Expr::RLike { .. }
        | Expr::SimilarTo { .. } => Source::Known(SnowflakeType::Boolean),
        Expr::Case {
            conditions,
            else_result,
            ..
        } => {
            let mut chosen: Option<SnowflakeType> = None;
            let results = conditions
                .iter()
                .map(|branch| &branch.result)
                .chain(else_result.as_deref());
            for result in results {
                match source_type(result, context, mapping) {
                    Source::Null => {}
                    Source::Unknown => return Source::Unknown,
                    Source::Known(data_type) => match &chosen {
                        None => chosen = Some(data_type),
                        Some(existing) => match unify(existing, &data_type) {
                            Some(common) => chosen = Some(common),
                            None => return Source::Unknown,
                        },
                    },
                }
            }
            match chosen {
                Some(data_type) => Source::Known(data_type),
                None => Source::Unknown,
            }
        }
        Expr::Subquery(query) => first_projection_type(query, context, mapping),
        Expr::Function(function) => function_type(function, context, mapping),
        _ => Source::Unknown,
    }
}

fn unify(left: &SnowflakeType, right: &SnowflakeType) -> Option<SnowflakeType> {
    if left == right {
        return Some(left.clone());
    }
    match (left, right) {
        (SnowflakeType::Float, _) | (_, SnowflakeType::Float) => Some(SnowflakeType::Float),
        (
            SnowflakeType::Integer | SnowflakeType::Number { .. },
            SnowflakeType::Integer | SnowflakeType::Number { .. },
        ) => Some(SnowflakeType::Number {
            precision: 38,
            scale: 0,
        }),
        (SnowflakeType::Text { .. }, SnowflakeType::Text { .. }) => {
            Some(SnowflakeType::Text { length: None })
        }
        _ => None,
    }
}

fn first_projection_type(
    query: &Query,
    context: &JsonContext,
    mapping: TimestampTypeMapping,
) -> Source {
    match query.body.as_ref() {
        SetExpr::Select(select) => {
            let Some(item) = select.projection.first() else {
                return Source::Unknown;
            };
            let expr = match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
                _ => return Source::Unknown,
            };
            source_type(expr, context, mapping)
        }
        SetExpr::Query(query) => first_projection_type(query, context, mapping),
        SetExpr::SetOperation { left, .. } => match left.as_ref() {
            SetExpr::Select(select) => match select.projection.first() {
                Some(SelectItem::UnnamedExpr(expr))
                | Some(SelectItem::ExprWithAlias { expr, .. }) => {
                    source_type(expr, context, mapping)
                }
                _ => Source::Unknown,
            },
            _ => Source::Unknown,
        },
        SetExpr::Values(values) => {
            let Some(expr) = values.rows.first().and_then(|row| row.first()) else {
                return Source::Unknown;
            };
            source_type(expr, context, mapping)
        }
        _ => Source::Unknown,
    }
}

fn function_type(
    function: &datafusion::sql::sqlparser::ast::Function,
    context: &JsonContext,
    mapping: TimestampTypeMapping,
) -> Source {
    let name = function
        .name
        .0
        .last()
        .and_then(|part| part.as_ident())
        .map(|ident| ident.value.to_ascii_uppercase());
    let Some(name) = name else {
        return Source::Unknown;
    };
    if let Some(data_type) = json_udf::function_type(&name)
        .or_else(|| array_udf::function_type(&name))
        .or_else(|| dt_udf::function_type(&name))
        .or_else(|| str_udf::function_type(&name))
        .or_else(|| str_codec::function_type(&name))
        .or_else(|| str_misc::function_type(&name))
        .or_else(|| str_convert::function_type(&name))
    {
        return Source::Known(data_type);
    }
    let args = function_arguments(function);
    if let Some((rule, variant)) = super::conditional_udf::GreatestFunction::from_sql_name(&name)
        .map(|rule| (rule, false))
        .or_else(|| super::conditional_udf::GreatestFunction::from_any_udf_name(&name))
    {
        let declared: Option<Vec<_>> = args.as_ref().map(|args| {
            args.iter()
                .map(|argument| match source_type(argument, context, mapping) {
                    Source::Known(data_type) => {
                        super::conditional_udf::DeclaredArg::Known(data_type)
                    }
                    Source::Null => super::conditional_udf::DeclaredArg::Null,
                    Source::Unknown => super::conditional_udf::DeclaredArg::Unknown,
                })
                .collect()
        });
        let Some(declared) = declared else {
            return Source::Unknown;
        };
        if variant {
            return Source::Known(super::conditional_udf::variant_result_type(&declared));
        }
        if let Some(data_type) = super::conditional_udf::declared_type(rule, &declared) {
            return Source::Known(data_type);
        }
        return Source::Unknown;
    }
    let argument_type = |index: usize| -> Option<Source> {
        args.as_ref()?
            .get(index)
            .map(|expr| source_type(expr, context, mapping))
    };
    let known = match name.as_str() {
        "TO_BINARY" | "TRY_TO_BINARY" | "AS_BINARY" => Some(SnowflakeType::Binary { length: None }),
        "TO_NUMBER" | "TRY_TO_NUMBER" | "TO_DECIMAL" | "TRY_TO_DECIMAL" | "TO_NUMERIC"
        | "TRY_TO_NUMERIC" | "AS_NUMBER" => Some(SnowflakeType::Number {
            precision: 38,
            scale: 0,
        }),
        "TO_VARCHAR" | "TRY_TO_VARCHAR" | "TO_CHAR" | "AS_VARCHAR" | "AS_CHAR" | "TO_TEXT" => {
            Some(SnowflakeType::Text { length: None })
        }
        "TO_DATE" | "TRY_TO_DATE" | "DATE" | "AS_DATE" | "CURRENT_DATE" => {
            Some(SnowflakeType::Date)
        }
        "TO_TIME" | "TRY_TO_TIME" | "TIME" | "AS_TIME" | "CURRENT_TIME" | "LOCALTIME" => {
            Some(SnowflakeType::Time { precision: 9 })
        }
        "TO_TIMESTAMP_NTZ"
        | "TRY_TO_TIMESTAMP_NTZ"
        | "AS_TIMESTAMP_NTZ"
        | "TIMESTAMP_NTZ_FROM_PARTS" => Some(SnowflakeType::TimestampNtz { precision: 9 }),
        "TO_TIMESTAMP_LTZ"
        | "TRY_TO_TIMESTAMP_LTZ"
        | "AS_TIMESTAMP_LTZ"
        | "TIMESTAMP_LTZ_FROM_PARTS"
        | "CURRENT_TIMESTAMP"
        | "LOCALTIMESTAMP"
        | "GETDATE" => Some(SnowflakeType::TimestampLtz { precision: 9 }),
        "TO_TIMESTAMP_TZ"
        | "TRY_TO_TIMESTAMP_TZ"
        | "AS_TIMESTAMP_TZ"
        | "TIMESTAMP_TZ_FROM_PARTS" => Some(SnowflakeType::TimestampTz { precision: 9 }),
        "TO_TIMESTAMP" | "TRY_TO_TIMESTAMP" | "AS_TIMESTAMP" => Some(match mapping {
            TimestampTypeMapping::Ntz => SnowflakeType::TimestampNtz { precision: 9 },
            TimestampTypeMapping::Ltz => SnowflakeType::TimestampLtz { precision: 9 },
            TimestampTypeMapping::Tz => SnowflakeType::TimestampTz { precision: 9 },
        }),
        "SYSDATE" => Some(SnowflakeType::TimestampNtz { precision: 9 }),
        "TO_BOOLEAN" | "TRY_TO_BOOLEAN" | "AS_BOOLEAN" => Some(SnowflakeType::Boolean),
        "TO_GEOGRAPHY" | "TRY_TO_GEOGRAPHY" | "AS_GEOGRAPHY" => Some(SnowflakeType::Geography),
        "TO_GEOMETRY" | "TRY_TO_GEOMETRY" | "AS_GEOMETRY" => Some(SnowflakeType::Geometry),
        "COUNT" | "COUNT_IF" | "LENGTH" | "LEN" | "OCTET_LENGTH" | "POSITION" | "CHARINDEX"
        | "REGEXP_COUNT" | "REGEXP_INSTR" | "ASCII" | "UNICODE" => Some(SnowflakeType::Number {
            precision: 18,
            scale: 0,
        }),
        "ABS" => match argument_type(0) {
            Some(Source::Known(SnowflakeType::Number { precision, scale })) => {
                Some(SnowflakeType::Number {
                    precision: precision.saturating_add(1).min(38),
                    scale,
                })
            }
            Some(Source::Known(SnowflakeType::Integer)) => Some(SnowflakeType::Number {
                precision: 38,
                scale: 0,
            }),
            Some(Source::Known(data_type)) => Some(data_type),
            Some(Source::Null) => Some(SnowflakeType::Number {
                precision: 38,
                scale: 0,
            }),
            _ => None,
        },
        "CEIL" | "FLOOR" | "ROUND" | "TRUNC" | "TRUNCATE" | "SIGN" | "SQUARE" | "FACTORIAL"
        | "MOD" => match argument_type(0) {
            Some(Source::Known(data_type)) => Some(data_type),
            Some(Source::Null) => Some(SnowflakeType::Number {
                precision: 38,
                scale: 0,
            }),
            _ => None,
        },
        "DATEADD" | "TIMEADD" | "TIMESTAMPADD" => match argument_type(2) {
            Some(Source::Known(data_type)) => Some(data_type),
            _ => None,
        },
        "DATE_TRUNC" => match argument_type(1) {
            Some(Source::Known(data_type)) => Some(data_type),
            _ => None,
        },
        "ADD_MONTHS" | "LAST_DAY" => match argument_type(0) {
            Some(Source::Known(data_type)) => Some(data_type),
            _ => None,
        },
        "DATEDIFF" | "TIMEDIFF" | "TIMESTAMPDIFF" | "EXTRACT" | "DATE_PART" | "YEAR"
        | "YEAROFWEEK" | "YEAROFWEEKISO" | "MONTH" | "DAY" | "DAYOFMONTH" | "DAYOFWEEK"
        | "DAYOFWEEKISO" | "DAYOFYEAR" | "WEEK" | "WEEKOFYEAR" | "WEEKISO" | "QUARTER" | "HOUR"
        | "MINUTE" | "SECOND" => Some(SnowflakeType::Number {
            precision: 38,
            scale: 0,
        }),
        "DAYNAME" | "MONTHNAME" => Some(SnowflakeType::Text { length: None }),
        _ => None,
    };
    let known = known
        .or_else(|| str_rewrite::sql_function_type(&name))
        .or_else(|| num_udf::function_type(&name))
        .or_else(|| bool_udf::function_type(&name));
    known.map(Source::Known).unwrap_or(Source::Unknown)
}

fn function_arguments(function: &datafusion::sql::sqlparser::ast::Function) -> Option<Vec<&Expr>> {
    use datafusion::sql::sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments};
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
            _ => None,
        })
        .collect()
}

fn number_type(text: &str) -> SnowflakeType {
    let label = super::bool_rewrite::number_label(text);
    if label == "FLOAT" {
        return SnowflakeType::Float;
    }
    let Some(inner) = label
        .strip_prefix("NUMBER(")
        .and_then(|rest| rest.strip_suffix(')'))
    else {
        return SnowflakeType::Number {
            precision: 38,
            scale: 0,
        };
    };
    let (precision, scale) = inner.split_once(',').unwrap_or((inner, "0"));
    SnowflakeType::Number {
        precision: precision.parse().unwrap_or(38),
        scale: scale.parse().unwrap_or(0),
    }
}

fn source_label(data_type: &SnowflakeType) -> String {
    match data_type {
        SnowflakeType::Text {
            length: Some(length),
        } => format!("VARCHAR({length})"),
        SnowflakeType::Text { length: None } => format!("VARCHAR({DEFAULT_VARCHAR_LENGTH})"),
        SnowflakeType::Binary {
            length: Some(length),
        } => format!("BINARY({length})"),
        SnowflakeType::Binary { length: None } => format!("BINARY({MAX_BINARY_LENGTH})"),
        other => other.sql_type(),
    }
}

fn target_label(data_type: &SqlDataType, target: &SnowflakeType, source: &SnowflakeType) -> String {
    match target {
        // A cast target with no declared length is Snowflake's maximum, unlike
        // a declared column's 16 MiB default.
        SnowflakeType::Text { length: None } => format!("VARCHAR({MAX_VARCHAR_LENGTH})"),
        SnowflakeType::Binary { length: None } => format!("BINARY({MAX_BINARY_LENGTH})"),
        // Live prints `TIMESTAMP_*(0)` when a numeric source is cast to a
        // timestamp spelling that wrote no precision.
        SnowflakeType::TimestampNtz { .. }
        | SnowflakeType::TimestampLtz { .. }
        | SnowflakeType::TimestampTz { .. }
            if matches!(
                source,
                SnowflakeType::Number { .. } | SnowflakeType::Integer
            ) && !has_temporal_precision(data_type) =>
        {
            let name = match target {
                SnowflakeType::TimestampNtz { .. } => "TIMESTAMP_NTZ",
                SnowflakeType::TimestampLtz { .. } => "TIMESTAMP_LTZ",
                _ => "TIMESTAMP_TZ",
            };
            format!("{name}(0)")
        }
        other => other.sql_type(),
    }
}

fn has_temporal_precision(data_type: &SqlDataType) -> bool {
    match data_type {
        SqlDataType::Timestamp(precision, _) => precision.is_some(),
        SqlDataType::TimestampNtz(precision) => precision.is_some(),
        SqlDataType::Datetime(precision) => precision.is_some(),
        SqlDataType::Time(precision, _) => precision.is_some(),
        SqlDataType::Custom(_, arguments) => !arguments.is_empty(),
        _ => false,
    }
}

fn expr_text(expr: &Expr) -> String {
    match expr {
        Expr::Value(value) => match value.value {
            Value::Boolean(true) => "TRUE".to_string(),
            Value::Boolean(false) => "FALSE".to_string(),
            _ => expr.to_string(),
        },
        Expr::Nested(inner) => format!("({})", expr_text(inner)),
        Expr::TypedString(typed) => {
            let text = match &typed.value.value {
                Value::SingleQuotedString(value) => format!("'{value}'"),
                other => other.to_string(),
            };
            match typed.data_type {
                SqlDataType::Date => format!("TO_DATE({text})"),
                SqlDataType::Time(_, _) => format!("TO_TIME({text})"),
                _ => typed.to_string(),
            }
        }
        other => other.to_string(),
    }
}

fn unsupported_try_cast(from: String, to: String) -> EmulatorError {
    EmulatorError::UnsupportedTryCast { from, to }
}

// ---------------------------------------------------------------------------
// Plan-time validation and marker stripping
// ---------------------------------------------------------------------------

/// Validate every [`SOURCE_MARKER`] call against its planned Arrow source type,
/// then replace the marker with its source argument.
pub(crate) fn validate_plan(plan: LogicalPlan) -> Result<LogicalPlan, EmulatorError> {
    let transformed = validate_plan_node(plan).map_err(EmulatorError::from)?;
    Ok(transformed.data)
}

fn validate_plan_node(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>, DataFusionError> {
    let mapped = plan.map_subqueries(validate_plan_node)?;
    let mut changed = mapped.transformed;
    let plan = mapped.data;
    let children = plan
        .inputs()
        .iter()
        .map(|input| (*input).clone())
        .collect::<Vec<_>>();
    let mut inputs = Vec::with_capacity(children.len());
    for child in children {
        let rewritten = validate_plan_node(child)?;
        changed |= rewritten.transformed;
        inputs.push(rewritten.data);
    }
    let scope = expression_scope(&inputs, &plan);
    let mut expressions = Vec::new();
    for expression in plan.expressions() {
        let transformed = expression.transform_up(|expression| match expression {
            LogicalExpr::ScalarFunction(function) if function.func.name() == SOURCE_MARKER => {
                validate_marker(&function, &scope)
            }
            other => Ok(Transformed::no(other)),
        })?;
        changed |= transformed.transformed;
        expressions.push(transformed.data);
    }
    if !changed {
        return Ok(Transformed::new(plan, false, TreeNodeRecursion::Continue));
    }
    let plan = plan.with_new_exprs(expressions, inputs)?;
    Ok(Transformed::new(plan, true, TreeNodeRecursion::Continue))
}

fn expression_scope(inputs: &[LogicalPlan], plan: &LogicalPlan) -> std::sync::Arc<DFSchema> {
    match inputs {
        [] => std::sync::Arc::clone(plan.schema()),
        [input] => std::sync::Arc::clone(input.schema()),
        _ => {
            let mut merged = inputs[0].schema().as_ref().clone();
            for input in &inputs[1..] {
                let Ok(joined) = merged.join(input.schema()) else {
                    return std::sync::Arc::clone(plan.schema());
                };
                merged = joined;
            }
            std::sync::Arc::new(merged)
        }
    }
}

fn validate_marker(
    function: &datafusion::logical_expr::expr::ScalarFunction,
    scope: &DFSchema,
) -> Result<Transformed<LogicalExpr>, DataFusionError> {
    let Some(source_expr) = function.args.first().cloned() else {
        return Ok(Transformed::no(LogicalExpr::ScalarFunction(
            function.clone(),
        )));
    };
    let source_arrow = source_expr.get_type(scope)?;
    let source_text = literal_string(function.args.get(1)).unwrap_or_default();
    let tag = literal_string(function.args.get(2)).unwrap_or_default();
    let mut label = literal_string(function.args.get(3)).unwrap_or_default();
    let has_precision = matches!(
        function.args.get(4),
        Some(LogicalExpr::Literal(ScalarValue::Boolean(Some(true)), _))
    );
    if let Some(error) =
        validate_planned_source(&source_arrow, &source_text, &tag, &mut label, has_precision)
    {
        return Err(DataFusionError::from(error));
    }
    Ok(Transformed::yes(source_expr))
}

fn validate_planned_source(
    arrow: &ArrowDataType,
    source_text: &str,
    tag: &str,
    label: &mut String,
    has_precision: bool,
) -> Option<EmulatorError> {
    let (source, approximate_integer) = match arrow_source(arrow) {
        ArrowSource::Allowed => return None,
        ArrowSource::Known(source, approximate_integer) => (source, approximate_integer),
    };
    let target = target_from_tag(tag)?;
    if !has_precision
        && matches!(
            source,
            SnowflakeType::Number { .. } | SnowflakeType::Integer
        )
        && tag.starts_with("TIMESTAMP_")
        && let Some(open) = label.find('(')
    {
        *label = format!("{}(0)", &label[..open]);
    }
    // An integer Arrow type does not carry Snowflake's NUMBER precision, so it
    // cannot prove an identity cast; a decimal/bool/date Arrow type can.
    let allow_identity = !approximate_integer;
    check_planned_source(&source, &target, label.clone(), source_text, allow_identity)
}

fn check_planned_source(
    source: &SnowflakeType,
    target: &SnowflakeType,
    target_label: String,
    source_text: &str,
    allow_identity: bool,
) -> Option<EmulatorError> {
    // Plan-time sources have no AST expression, so `target_refusal` builds the
    // same 001007 message from the source text carried by the marker.
    match target {
        SnowflakeType::Variant => {
            if matches!(
                source,
                SnowflakeType::Variant | SnowflakeType::Array | SnowflakeType::Object
            ) {
                return None;
            }
            return Some(unsupported_try_cast(source_label(source), target_label));
        }
        SnowflakeType::Array => {
            if source == &SnowflakeType::Array {
                return None;
            }
            return Some(unsupported_try_cast(source_label(source), target_label));
        }
        SnowflakeType::Object | SnowflakeType::Geography | SnowflakeType::Geometry => {
            if source == target {
                return None;
            }
            let parameter = match target {
                SnowflakeType::Object => "TO_OBJECT",
                SnowflakeType::Geography => "TO_GEOGRAPHY",
                _ => "TO_GEOMETRY",
            };
            return Some(EmulatorError::InvalidTypeForParameter {
                expression: format!("TRY_CAST({source_text})"),
                parameter: parameter.to_string(),
            });
        }
        _ => {}
    }
    if matches!(source, SnowflakeType::Text { .. }) {
        return None;
    }
    let same_label = source_label(source) == target_label;
    let temporal_identity = matches!(
        source,
        SnowflakeType::Time { .. }
            | SnowflakeType::TimestampNtz { .. }
            | SnowflakeType::TimestampLtz { .. }
            | SnowflakeType::TimestampTz { .. }
    );
    if allow_identity && same_label && !temporal_identity {
        return None;
    }
    Some(rejection_error(source, target, source_text, target_label))
}

enum ArrowSource {
    Allowed,
    Known(SnowflakeType, bool),
}

fn arrow_source(arrow: &ArrowDataType) -> ArrowSource {
    match arrow {
        ArrowDataType::Null
        | ArrowDataType::Utf8
        | ArrowDataType::LargeUtf8
        | ArrowDataType::Utf8View => ArrowSource::Allowed,
        ArrowDataType::Boolean => ArrowSource::Known(SnowflakeType::Boolean, false),
        ArrowDataType::Int8
        | ArrowDataType::Int16
        | ArrowDataType::Int32
        | ArrowDataType::Int64
        | ArrowDataType::UInt8
        | ArrowDataType::UInt16
        | ArrowDataType::UInt32
        | ArrowDataType::UInt64 => ArrowSource::Known(
            SnowflakeType::Number {
                precision: 38,
                scale: 0,
            },
            true,
        ),
        ArrowDataType::Float16 | ArrowDataType::Float32 | ArrowDataType::Float64 => {
            ArrowSource::Known(SnowflakeType::Float, false)
        }
        ArrowDataType::Decimal128(precision, scale) if *scale >= 0 => ArrowSource::Known(
            SnowflakeType::Number {
                precision: (*precision).min(38),
                scale: (*scale).min(37) as u8,
            },
            false,
        ),
        ArrowDataType::Decimal256(_, scale) if *scale >= 0 => ArrowSource::Known(
            SnowflakeType::Number {
                precision: 38,
                scale: (*scale).min(37) as u8,
            },
            true,
        ),
        ArrowDataType::Date32 | ArrowDataType::Date64 => {
            ArrowSource::Known(SnowflakeType::Date, false)
        }
        ArrowDataType::Time32(_) | ArrowDataType::Time64(_) => {
            ArrowSource::Known(SnowflakeType::Time { precision: 9 }, false)
        }
        ArrowDataType::Timestamp(_, None) => {
            ArrowSource::Known(SnowflakeType::TimestampNtz { precision: 9 }, false)
        }
        ArrowDataType::Timestamp(_, Some(_)) => {
            ArrowSource::Known(SnowflakeType::TimestampLtz { precision: 9 }, false)
        }
        ArrowDataType::Binary | ArrowDataType::LargeBinary | ArrowDataType::FixedSizeBinary(_) => {
            ArrowSource::Known(SnowflakeType::Binary { length: None }, false)
        }
        _ => ArrowSource::Known(SnowflakeType::Variant, false),
    }
}

fn literal_string(expr: Option<&LogicalExpr>) -> Option<String> {
    match expr? {
        LogicalExpr::Literal(
            ScalarValue::Utf8(Some(text))
            | ScalarValue::LargeUtf8(Some(text))
            | ScalarValue::Utf8View(Some(text)),
            _,
        ) => Some(text.clone()),
        _ => None,
    }
}
