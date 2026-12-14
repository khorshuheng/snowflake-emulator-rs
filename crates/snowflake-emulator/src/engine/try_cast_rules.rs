//! The source-type contract of `TRY_CAST`.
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
//! The check runs on the AST before `json_rewrite` and `dt_rewrite`: those passes
//! would otherwise convert the variant or temporal sources the live service
//! refuses at compile time. Types are read from literals, typed strings, casts,
//! the `JsonContext` column map and the known function families; an expression
//! whose type is not known is left to the planner.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, CastKind, DataType as SqlDataType, Expr, Statement, UnaryOperator, Value,
    VisitMut, VisitorMut,
};

use super::json_rewrite::JsonContext;
use super::{array_udf, dt_udf, json_udf};
use crate::error::EmulatorError;
use crate::model::types::{
    DEFAULT_VARCHAR_LENGTH, MAX_BINARY_LENGTH, MAX_VARCHAR_LENGTH, SnowflakeType,
    TimestampTypeMapping,
};

#[derive(Debug, Clone)]
enum Source {
    /// An untyped NULL is accepted for every target.
    Null,
    Known(SnowflakeType),
    /// A type this pass cannot see; leave the cast to the layers that can.
    Unknown,
}

pub(crate) fn rewrite_statement(
    statement: &mut Statement,
    context: &JsonContext,
    mapping: TimestampTypeMapping,
) -> Result<(), EmulatorError> {
    let mut visitor = TryCastVisitor {
        context,
        mapping,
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
    error: Option<EmulatorError>,
}

impl VisitorMut for TryCastVisitor<'_> {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.error.is_some() {
            return ControlFlow::Break(());
        }
        if let Expr::Cast {
            kind: CastKind::TryCast | CastKind::SafeCast,
            expr: inner,
            data_type,
            ..
        } = expr
            && let Some(error) = self.check(inner, data_type)
        {
            self.error = Some(error);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

impl TryCastVisitor<'_> {
    fn check(&self, inner: &Expr, data_type: &SqlDataType) -> Option<EmulatorError> {
        let source = source_type(inner, self.context, self.mapping);
        if matches!(source, Source::Null) {
            return None;
        }
        let target = match SnowflakeType::from_sql_with_mapping(data_type, self.mapping) {
            Ok(target) => target,
            Err(_) => return None,
        };
        let source = match source {
            Source::Known(source) => source,
            Source::Null => return None,
            Source::Unknown => return None,
        };

        // Targets outside the documented subset: ARRAY/VARIANT/OBJECT and the
        // spatial types are only accepted as identities (or ARRAY/OBJECT ->
        // VARIANT); the live service refuses every other source.
        match &target {
            SnowflakeType::Variant => {
                if matches!(
                    source,
                    SnowflakeType::Variant | SnowflakeType::Array | SnowflakeType::Object
                ) {
                    return None;
                }
                return Some(unsupported_try_cast(
                    source_label(&source),
                    target_label(data_type, &target, &source),
                ));
            }
            SnowflakeType::Array => {
                if source == SnowflakeType::Array {
                    return None;
                }
                return Some(unsupported_try_cast(
                    source_label(&source),
                    target_label(data_type, &target, &source),
                ));
            }
            SnowflakeType::Object | SnowflakeType::Geography | SnowflakeType::Geometry => {
                if source == target {
                    return None;
                }
                return Some(self.target_refusal(inner, &source, &target));
            }
            _ => {}
        }

        if matches!(source, SnowflakeType::Text { .. }) {
            return None;
        }

        // Same-type identities are accepted, except for TIME and TIMESTAMP_*.
        let same_label = source_label(&source) == target_label(data_type, &target, &source);
        let temporal_identity = matches!(
            source,
            SnowflakeType::Time { .. }
                | SnowflakeType::TimestampNtz { .. }
                | SnowflakeType::TimestampLtz { .. }
                | SnowflakeType::TimestampTz { .. }
        );
        if same_label && !temporal_identity {
            return None;
        }

        Some(self.reject(inner, &source, &target, data_type))
    }

    fn reject(
        &self,
        inner: &Expr,
        source: &SnowflakeType,
        target: &SnowflakeType,
        data_type: &SqlDataType,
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
            (
                SnowflakeType::Binary { .. },
                SnowflakeType::Number { .. } | SnowflakeType::Integer,
            )
            | (SnowflakeType::Binary { .. }, SnowflakeType::Boolean)
            | (SnowflakeType::Binary { .. }, SnowflakeType::Date | SnowflakeType::Time { .. })
            | (SnowflakeType::Binary { .. }, SnowflakeType::Array | SnowflakeType::Object) => {
                Some("TO_BINARY")
            }
            (SnowflakeType::Boolean, SnowflakeType::Date) => Some("TO_BOOLEAN"),
            (SnowflakeType::Number { .. }, SnowflakeType::Date)
            | (SnowflakeType::Integer, SnowflakeType::Date) => Some("TO_NUMBER"),
            (SnowflakeType::TimestampNtz { .. }, SnowflakeType::Boolean) => {
                Some("TO_TIMESTAMP_NTZ")
            }
            (SnowflakeType::TimestampLtz { .. }, SnowflakeType::Boolean) => {
                Some("TO_TIMESTAMP_LTZ")
            }
            (SnowflakeType::TimestampTz { .. }, SnowflakeType::Boolean) => Some("TO_TIMESTAMP_TZ"),
            _ => None,
        };
        if let Some(parameter) = parameter {
            return EmulatorError::InvalidTypeForParameter {
                expression: format!("TRY_CAST({})", expr_text(inner)),
                parameter: parameter.to_string(),
            };
        }
        unsupported_try_cast(
            source_label(source),
            target_label(data_type, target, source),
        )
    }

    fn target_refusal(
        &self,
        inner: &Expr,
        source: &SnowflakeType,
        target: &SnowflakeType,
    ) -> EmulatorError {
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
        Expr::Function(function) => {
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
            {
                return Source::Known(data_type);
            }
            let known = match name.as_str() {
                "TO_BINARY" | "TRY_TO_BINARY" | "AS_BINARY" => {
                    Some(SnowflakeType::Binary { length: None })
                }
                "TO_NUMBER" | "TRY_TO_NUMBER" | "TO_DECIMAL" | "TRY_TO_DECIMAL" | "TO_NUMERIC"
                | "TRY_TO_NUMERIC" | "AS_NUMBER" => Some(SnowflakeType::Number {
                    precision: 38,
                    scale: 0,
                }),
                "TO_VARCHAR" | "TRY_TO_VARCHAR" | "TO_CHAR" | "AS_VARCHAR" | "AS_CHAR"
                | "TO_TEXT" => Some(SnowflakeType::Text { length: None }),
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
                "TO_GEOGRAPHY" | "TRY_TO_GEOGRAPHY" | "AS_GEOGRAPHY" => {
                    Some(SnowflakeType::Geography)
                }
                "TO_GEOMETRY" | "TRY_TO_GEOMETRY" | "AS_GEOMETRY" => Some(SnowflakeType::Geometry),
                _ => None,
            };
            known.map(Source::Known).unwrap_or(Source::Unknown)
        }
        _ => Source::Unknown,
    }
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
        other => other.to_string(),
    }
}

fn unsupported_try_cast(from: String, to: String) -> EmulatorError {
    EmulatorError::UnsupportedTryCast { from, to }
}
