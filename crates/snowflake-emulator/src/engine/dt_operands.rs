//! A text operand compared with a date or timestamp.
//!
//! DataFusion reads a string compared with a timestamp as
//! `Timestamp(Nanosecond)` — `string_temporal_coercion` in its type-coercion
//! rules hard-codes that unit — and a nanosecond `i64` cannot hold a year before
//! 1677 or after 2262. Live reads the text with the timestamp input format
//! instead, so `WHERE ts > '1500-01-01'` is a comparison, not a cast failure.
//!
//! The engine makes the conversion explicit: the text operand becomes
//! `CAST('1500-01-01' AS TIMESTAMP_NTZ(9))` in the same statement, which
//! [`super::dt_rewrite`] (running after this pass) already turns into its own
//! reader, and a `TIMESTAMP_TZ` target is what [`super::tz_rewrite`] expects.
//! Nothing else about the comparison changes.
//!
//! Only a *text literal* operand is converted, and only when the other side's
//! resolved column type says it is temporal. A text column compared with a
//! literal keeps DataFusion's own coercion, and so does a bare column name two
//! relations spell differently — [`JsonContext::column_type`] answers `None`
//! for that, which leaves the comparison alone.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, CastKind, Expr, Statement, Value, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::ast::{DataType as SqlDataType, TimezoneInfo};

use super::dt_udf;
use super::json_rewrite::JsonContext;
use crate::model::types::SnowflakeType;

/// Rewrite every comparison whose text operand the other side types as temporal.
pub(crate) fn rewrite_statement(statement: &mut Statement, context: &JsonContext) {
    let mut visitor = TemporalOperandVisitor { context };
    let _ = statement.visit(&mut visitor);
}

struct TemporalOperandVisitor<'a> {
    context: &'a JsonContext,
}

impl VisitorMut for TemporalOperandVisitor<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        match expression {
            Expr::BinaryOp { left, op, right } if is_comparison(op) => {
                if let Some(temporal) = self.temporal_type(left) {
                    cast_text_operand(right, &temporal);
                } else if let Some(temporal) = self.temporal_type(right) {
                    cast_text_operand(left, &temporal);
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                if let Some(temporal) = self.temporal_type(expr) {
                    cast_text_operand(low, &temporal);
                    cast_text_operand(high, &temporal);
                }
            }
            Expr::InList { expr, list, .. } => {
                if let Some(temporal) = self.temporal_type(expr) {
                    for item in list {
                        cast_text_operand(item, &temporal);
                    }
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

impl TemporalOperandVisitor<'_> {
    /// The date/timestamp type an operand carries, when it has one.
    fn temporal_type(&self, expression: &Expr) -> Option<SnowflakeType> {
        let declared = match expression {
            Expr::Nested(inner) => return self.temporal_type(inner),
            // `DATE '2024-01-01'` and `TIMESTAMP_NTZ '…'` are typed strings.
            Expr::TypedString(typed) => Some(snowflake_type_of(&typed.data_type)),
            Expr::Cast { data_type, .. } => Some(snowflake_type_of(data_type)),
            Expr::Function(function) => function
                .name
                .0
                .last()
                .and_then(|part| part.as_ident())
                .and_then(|name| dt_udf::function_type(&name.value)),
            other => self.context.column_type(other),
        }?;
        is_temporal(&declared).then_some(declared)
    }
}

fn is_comparison(operator: &BinaryOperator) -> bool {
    matches!(
        operator,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
    )
}

fn is_temporal(snowflake_type: &SnowflakeType) -> bool {
    matches!(
        snowflake_type,
        SnowflakeType::Date
            | SnowflakeType::Time { .. }
            | SnowflakeType::TimestampNtz { .. }
            | SnowflakeType::TimestampLtz { .. }
            | SnowflakeType::TimestampTz { .. }
    )
}

/// The Snowflake type a cast target or a typed string names.
fn snowflake_type_of(data_type: &SqlDataType) -> SnowflakeType {
    /// A cast's declared precision, defaulting to the documented nine digits.
    fn precision_of(precision: &Option<u64>) -> u8 {
        precision
            .and_then(|value| u8::try_from(value).ok())
            .unwrap_or(crate::model::types::DEFAULT_TEMPORAL_PRECISION)
    }
    match data_type {
        SqlDataType::Date => SnowflakeType::Date,
        SqlDataType::Time(precision, TimezoneInfo::None) => SnowflakeType::Time {
            precision: precision_of(precision),
        },
        SqlDataType::TimestampNtz(precision) => SnowflakeType::TimestampNtz {
            precision: precision_of(precision),
        },
        // `TIMESTAMP` and `DATETIME` are TIMESTAMP_NTZ (the session's
        // `TIMESTAMP_TYPE_MAPPING` is applied where the type is declared; for a
        // comparison the wallclock reading is the same either way).
        SqlDataType::Timestamp(precision, TimezoneInfo::None)
        | SqlDataType::Datetime(precision) => SnowflakeType::TimestampNtz {
            precision: precision_of(precision),
        },
        SqlDataType::Timestamp(precision, TimezoneInfo::Tz)
        | SqlDataType::Timestamp(precision, TimezoneInfo::WithTimeZone) => {
            SnowflakeType::TimestampTz {
                precision: precision_of(precision),
            }
        }
        SqlDataType::Custom(name, _) if name.to_string().eq_ignore_ascii_case("TIMESTAMP_LTZ") => {
            SnowflakeType::TimestampLtz {
                precision: crate::model::types::DEFAULT_TEMPORAL_PRECISION,
            }
        }
        SqlDataType::Custom(name, _) if name.to_string().eq_ignore_ascii_case("TIMESTAMP_TZ") => {
            SnowflakeType::TimestampTz {
                precision: crate::model::types::DEFAULT_TEMPORAL_PRECISION,
            }
        }
        other => SnowflakeType::from_sql(other).unwrap_or(SnowflakeType::Text { length: None }),
    }
}

/// Wrap a text literal in the cast that reads it as `temporal`.
fn cast_text_operand(operand: &mut Expr, temporal: &SnowflakeType) {
    let text = match operand {
        Expr::Nested(inner) => {
            cast_text_operand(inner, temporal);
            return;
        }
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) => text,
            _ => return,
        },
        _ => return,
    };
    // The cast needs no precision of its own: the comparison decides it, and
    // `dt_rewrite` reads a timestamp cast without one at the default nine digits.
    let data_type = match temporal {
        SnowflakeType::Date => SqlDataType::Date,
        SnowflakeType::Time { precision } => {
            SqlDataType::Time(Some(u64::from(*precision)), TimezoneInfo::None)
        }
        SnowflakeType::TimestampNtz { precision } => {
            SqlDataType::TimestampNtz(Some(u64::from(*precision)))
        }
        // `TIMESTAMP_LTZ` and `TIMESTAMP_TZ` are sqlparser custom types; it has
        // a variant for neither.
        SnowflakeType::TimestampLtz { .. } => SqlDataType::Custom(
            datafusion::sql::sqlparser::ast::ObjectName::from(vec![
                datafusion::sql::sqlparser::ast::Ident::new("TIMESTAMP_LTZ"),
            ]),
            vec![],
        ),
        SnowflakeType::TimestampTz { .. } => SqlDataType::Custom(
            datafusion::sql::sqlparser::ast::ObjectName::from(vec![
                datafusion::sql::sqlparser::ast::Ident::new("TIMESTAMP_TZ"),
            ]),
            vec![],
        ),
        _ => return,
    };
    let value = text.clone();
    *operand = Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(Expr::Value(Value::SingleQuotedString(value).into())),
        data_type,
        array: false,
        format: None,
    };
}
