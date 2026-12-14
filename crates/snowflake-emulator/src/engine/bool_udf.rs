//! The BOOLEAN functions that DataFusion does not already provide, plus the
//! conversions the rewrites need.
//!
//! | SQL | UDF | Rule |
//! |---|---|---|
//! | `BOOLAND` | `sf_bool_and` | `functions/booland` |
//! | `BOOLOR` | `sf_bool_or` | `functions/boolor` |
//! | `BOOLXOR` | `sf_bool_xor` | `functions/boolxor` |
//! | `BOOLNOT` | `sf_bool_not` | `functions/boolnot` |
//! | implicit coercion | `sf_bool_coerce` | `data-types-logical`, "Implicit conversion" |
//! | `TRUE \|\| 'x'` | `sf_bool_text` | `data-types-logical`, "Implicit conversion" from BOOLEAN |
//! | `CAST(TRUE AS NUMBER)` | `sf_bool_to_integer` | `sql-reference/data-type-conversion` |
//!
//! The scalar `BOOL*` functions take *numeric* expressions and round fractions
//! before the zero test, unlike the `AND`/`OR`/`NOT` operators — see
//! [`super::bool_semantics`] and `docs/logical-types.md`. Their NULL rules are
//! the three-valued ones printed on the pages, which is why they cannot be
//! spelled as a plain `&&`/`||` over booleans:
//!
//! ```text
//! BOOLAND(0, NULL)  = FALSE   -- a FALSE operand decides the result
//! BOOLAND(NULL, 3)  = NULL
//! BOOLOR(3, NULL)   = TRUE
//! BOOLOR(NULL, 0)   = NULL
//! BOOLXOR(any NULL) = NULL
//! ```

use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Int64Type};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use super::bool_semantics;
use super::str_udf::text_column;
use crate::error::EmulatorError;

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum BoolFunction {
    /// `BOOLAND(a, b)`
    And,
    /// `BOOLOR(a, b)`
    Or,
    /// `BOOLXOR(a, b)`
    Xor,
    /// `BOOLNOT(a)`
    Not,
    /// Implicit conversion of an `AND`/`OR`/`NOT` operand or of the
    /// non-BOOLEAN side of a comparison.
    Coerce,
    /// A BOOLEAN in a string context (`TRUE || 'x'`).
    Text,
    /// A BOOLEAN in a numeric cast (`TRUE::NUMBER`).
    ToInteger,
}

impl BoolFunction {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::And => "sf_bool_and",
            Self::Or => "sf_bool_or",
            Self::Xor => "sf_bool_xor",
            Self::Not => "sf_bool_not",
            Self::Coerce => "sf_bool_coerce",
            Self::Text => "sf_bool_text",
            Self::ToInteger => "sf_bool_to_integer",
        }
    }

    /// The Snowflake spelling, for messages a user reads.
    fn sql_name(self) -> &'static str {
        match self {
            Self::And => "BOOLAND",
            Self::Or => "BOOLOR",
            Self::Xor => "BOOLXOR",
            Self::Not => "BOOLNOT",
            Self::Coerce => "BOOLEAN",
            Self::Text => "BOOLEAN",
            Self::ToInteger => "BOOLEAN",
        }
    }

    /// The function the rewriter maps a SQL name to, or `None`.
    pub(crate) fn from_sql_name(name: &str) -> Option<Self> {
        Some(match name.to_ascii_uppercase().as_str() {
            "BOOLAND" => Self::And,
            "BOOLOR" => Self::Or,
            "BOOLXOR" => Self::Xor,
            "BOOLNOT" => Self::Not,
            _ => return None,
        })
    }

    fn arity(self) -> usize {
        match self {
            Self::And | Self::Or | Self::Xor => 2,
            Self::Not | Self::Coerce | Self::Text | Self::ToInteger => 1,
        }
    }

    /// How this conversion reads text.
    fn text_rule(self) -> TextRule {
        match self {
            Self::And | Self::Or | Self::Xor | Self::Not => TextRule::Number,
            _ => TextRule::BooleanList,
        }
    }

    /// Whether fractions are rounded before the zero test.
    fn numeric_rule(self) -> NumericRule {
        match self {
            Self::And | Self::Or | Self::Xor | Self::Not => NumericRule::Rounded,
            Self::Coerce => NumericRule::NonZero,
            // Unused for the boolean result types.
            Self::Text | Self::ToInteger => NumericRule::NonZero,
        }
    }
}

/// How a text argument is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TextRule {
    /// The accept list: `TO_BOOLEAN`, `CAST(x AS BOOLEAN)` and the implicit
    /// coercions the pages define.
    BooleanList,
    /// As a number first: the `BOOL*` functions take "a numeric expression", so
    /// `'yes'` is `100038` and `'0.3'` is a fraction that rounds to zero.
    Number,
}

/// How a fractional number becomes TRUE or FALSE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NumericRule {
    /// Any non-zero value is TRUE (operators, casts, implicit coercion).
    NonZero,
    /// Fractions round first, so `0.3` is FALSE (`BOOLAND` and friends).
    Rounded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct BoolUdf {
    pub function: BoolFunction,
}

impl ScalarUDFImpl for BoolUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if arg_types.len() != self.function.arity() {
            return Err(DataFusionError::Plan(format!(
                "{} expects {} argument(s), got {}",
                self.function.sql_name(),
                self.function.arity(),
                arg_types.len()
            )));
        }
        match self.function {
            // `functions/booland`: "A numeric expression." Booleans are accepted
            // as the obvious extension (`BOOLAND(TRUE, TRUE)`).
            BoolFunction::And | BoolFunction::Or | BoolFunction::Xor | BoolFunction::Not => {
                // `functions/booland`: "A numeric expression." Boolean operands
                // are rejected (probed: `BOOLAND(TRUE, TRUE)` is `001044`), and
                // text is accepted only because Snowflake reads it as a number.
                let mut types = Vec::with_capacity(arg_types.len());
                for data_type in arg_types {
                    if !is_numeric_type(data_type)
                        && !is_text_type(data_type)
                        && !matches!(data_type, DataType::Null)
                    {
                        return Err(EmulatorError::InvalidArgumentTypes {
                            function: self.function.sql_name().to_string(),
                            types: format!(
                                "({})",
                                arg_types
                                    .iter()
                                    .map(snowflake_label)
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            ),
                        }
                        .into());
                    }
                    types.push(snowflake_label(data_type));
                }
                let _ = types;
                Ok(DataType::Boolean)
            }
            BoolFunction::Coerce => {
                convertible(&arg_types[0])?;
                Ok(DataType::Boolean)
            }
            BoolFunction::Text => {
                if !is_boolean_type(&arg_types[0]) {
                    return Err(DataFusionError::Plan(format!(
                        "{} requires a BOOLEAN argument, found {}",
                        self.function.sql_name(),
                        arg_types[0]
                    )));
                }
                Ok(DataType::Utf8)
            }
            BoolFunction::ToInteger => {
                if !is_boolean_type(&arg_types[0]) {
                    return Err(DataFusionError::Plan(format!(
                        "{} requires a BOOLEAN argument, found {}",
                        self.function.sql_name(),
                        arg_types[0]
                    )));
                }
                Ok(DataType::Int64)
            }
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let length = args.number_rows;
        match self.function {
            BoolFunction::Text => {
                let values = boolean_values(&arrays[0])?;
                Ok(ColumnarValue::Array(Arc::new(
                    datafusion::arrow::array::StringArray::from(
                        values
                            .into_iter()
                            .map(|value| value.map(|truth| if truth { "true" } else { "false" }))
                            .collect::<Vec<_>>(),
                    ),
                )))
            }
            BoolFunction::ToInteger => {
                let values = boolean_values(&arrays[0])?;
                Ok(ColumnarValue::Array(Arc::new(Int64Array::from(
                    values
                        .into_iter()
                        .map(|value| value.map(i64::from))
                        .collect::<Vec<_>>(),
                ))))
            }
            BoolFunction::Coerce => {
                let values = truth_values(
                    &arrays[0],
                    self.function.text_rule(),
                    NumericRule::NonZero,
                    false,
                )?;
                Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(values))))
            }
            BoolFunction::And | BoolFunction::Or | BoolFunction::Xor | BoolFunction::Not => {
                let text = self.function.text_rule();
                let numeric = self.function.numeric_rule();
                let left = truth_values(&arrays[0], text, numeric, false)?;
                let right = arrays
                    .get(1)
                    .map(|array| truth_values(array, text, numeric, false))
                    .transpose()?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    let left = left[index];
                    let right = right.as_ref().and_then(|right| right[index]);
                    output.push(match self.function {
                        BoolFunction::Not => left.map(|left| !left),
                        BoolFunction::And => and(left, right),
                        BoolFunction::Or => or(left, right),
                        BoolFunction::Xor => xor(left, right),
                        _ => unreachable!("two-argument functions only"),
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(output))))
            }
        }
    }
}

/// `BOOLAND`'s truth table: a FALSE operand decides the result even when the
/// other side is NULL.
fn and(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

/// `BOOLOR`'s truth table: a TRUE operand decides the result even when the
/// other side is NULL.
fn or(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

/// `BOOLXOR`'s truth table: NULL when either side is NULL.
fn xor(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left != right),
        _ => None,
    }
}

/// One conversion as a UDF, for a plan-level rewrite that has to insert it.
pub(crate) fn udf(function: BoolFunction) -> ScalarUDF {
    ScalarUDF::new_from_impl(BoolUdf { function })
}

pub fn udfs() -> Vec<ScalarUDF> {
    [
        BoolFunction::And,
        BoolFunction::Or,
        BoolFunction::Xor,
        BoolFunction::Not,
        BoolFunction::Coerce,
        BoolFunction::Text,
        BoolFunction::ToInteger,
    ]
    .into_iter()
    .map(udf)
    .collect()
}

/// Convert every row of `array` to a boolean with the given rules.
///
/// Shared with `TO_BOOLEAN`/`TRY_TO_BOOLEAN` (`super::str_convert`) and the
/// `BOOL*_AGG` accumulators (`super::agg_udf`), so the accept list and the
/// numeric rules exist once.
pub(crate) fn truth_values(
    array: &ArrayRef,
    text: TextRule,
    numeric: NumericRule,
    tolerant: bool,
) -> Result<Vec<Option<bool>>> {
    let length = array.len();
    // `TRY_TO_BOOLEAN` (and `TRY_CAST`) turn a bad value into NULL for that row
    // only, which is why tolerating errors is a per-value decision here.
    let text_rule = |value: &str| -> Result<Option<bool>> {
        let parsed = match text {
            TextRule::BooleanList => bool_semantics::text(value),
            // A text argument to `BOOLAND` and friends is a number, so a value
            // that is not one is Snowflake's *numeric* error, not a boolean one.
            TextRule::Number => bool_semantics::number_text(value).map(|number| match numeric {
                NumericRule::NonZero => number != 0.0,
                NumericRule::Rounded => number.round() != 0.0,
            }),
        };
        match parsed {
            Some(truth) => Ok(Some(truth)),
            None if tolerant => Ok(None),
            None => {
                let error = match text {
                    TextRule::BooleanList => EmulatorError::InvalidBoolean(value.to_string()),
                    TextRule::Number => EmulatorError::InvalidNumber(value.to_string()),
                };
                Err(error.into())
            }
        }
    };
    let number_rule = |value: f64| -> Result<Option<bool>> {
        let parsed = match numeric {
            NumericRule::NonZero => bool_semantics::number(value),
            NumericRule::Rounded => bool_semantics::rounded_number(value),
        };
        match parsed {
            Ok(truth) => Ok(Some(truth)),
            Err(_) if tolerant => Ok(None),
            Err(error) => Err(error.into()),
        }
    };
    match array.data_type() {
        DataType::Null => Ok(vec![None; length]),
        DataType::Boolean => boolean_values(array),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let values = text_column(array)?;
            (0..length)
                .map(|row| match values.value(row) {
                    Some(value) => text_rule(value),
                    None => Ok(None),
                })
                .collect()
        }
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => {
            let values = cast(array, &DataType::Int64)?;
            let values = values.as_primitive::<Int64Type>();
            Ok((0..length)
                .map(|row| values.is_valid(row).then(|| values.value(row) != 0))
                .collect())
        }
        // `UInt64` does not fit `Int64`, so the zero test runs on the value.
        DataType::UInt64 => {
            let values = array.as_primitive::<datafusion::arrow::datatypes::UInt64Type>();
            Ok((0..length)
                .map(|row| values.is_valid(row).then(|| values.value(row) != 0))
                .collect())
        }
        DataType::Float32 | DataType::Float64 => {
            let values = cast(array, &DataType::Float64)?;
            let values = values.as_primitive::<datafusion::arrow::datatypes::Float64Type>();
            (0..length)
                .map(|row| {
                    if !values.is_valid(row) {
                        return Ok(None);
                    }
                    number_rule(values.value(row))
                })
                .collect()
        }
        DataType::Decimal128(_, scale) => {
            let values = array.as_primitive::<Decimal128Type>();
            Ok((0..length)
                .map(|row| {
                    values.is_valid(row).then(|| match numeric {
                        NumericRule::NonZero => values.value(row) != 0,
                        NumericRule::Rounded => {
                            bool_semantics::rounded_decimal(values.value(row), *scale)
                        }
                    })
                })
                .collect())
        }
        other => Err(DataFusionError::Plan(format!(
            "Cannot convert {other} to BOOLEAN"
        ))),
    }
}

/// The BOOLEAN values of an array, for the conversions that only ever see a
/// The Snowflake result type of a boolean function, for AST-level expression
/// typing. Both the SQL spelling and the internal `sf_bool_*` name are covered.
pub(crate) fn function_type(name: &str) -> Option<crate::model::types::SnowflakeType> {
    use crate::model::types::SnowflakeType;
    Some(match name.to_ascii_lowercase().as_str() {
        "sf_bool_and" | "sf_bool_or" | "sf_bool_xor" | "sf_bool_not" | "sf_bool_coerce"
        | "booland" | "boolor" | "boolxor" | "boolnot" => SnowflakeType::Boolean,
        "sf_bool_text" => SnowflakeType::Text { length: None },
        "sf_bool_to_integer" => SnowflakeType::Integer,
        _ => return None,
    })
}

/// BOOLEAN (`sf_bool_text`, `sf_bool_to_integer`).
fn boolean_values(array: &ArrayRef) -> Result<Vec<Option<bool>>> {
    if matches!(array.data_type(), DataType::Null) {
        return Ok(vec![None; array.len()]);
    }
    let values = array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| {
            DataFusionError::Plan(format!("expected BOOLEAN, found {}", array.data_type()))
        })?;
    Ok((0..values.len())
        .map(|row| values.is_valid(row).then(|| values.value(row)))
        .collect())
}

/// Reject a type a boolean conversion cannot read, at plan time.
///
/// `functions/to_boolean` takes a string or numeric expression, so anything else
/// is Snowflake's `invalid type […] for parameter 'TO_BOOLEAN'` (`001007`), not
/// a DataFusion planner message. The expression itself is not available at this
/// level, so the message names the type.
pub(crate) fn convertible(data_type: &DataType) -> Result<()> {
    if matches!(data_type, DataType::Null)
        || is_boolean_type(data_type)
        || is_numeric_type(data_type)
        || is_text_type(data_type)
    {
        return Ok(());
    }
    Err(EmulatorError::InvalidTypeForParameter {
        expression: snowflake_label(data_type),
        parameter: "TO_BOOLEAN".to_string(),
    }
    .into())
}

pub(crate) fn is_boolean_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Boolean)
}

/// A short Snowflake type name for messages (`NUMBER(38,0)`, `VARCHAR(4)`…).
///
/// Only the shapes a boolean conversion can meet need to be exact; everything
/// else is reported with its Arrow name so the message is at least
/// distinguishable.
pub(crate) fn snowflake_label(data_type: &DataType) -> String {
    match data_type {
        DataType::Null => "NULL".to_string(),
        DataType::Boolean => "BOOLEAN".to_string(),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => "NUMBER(38,0)".to_string(),
        DataType::Float32 | DataType::Float64 => "FLOAT".to_string(),
        DataType::Decimal128(precision, scale) => format!("NUMBER({precision},{scale})"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "VARCHAR".to_string(),
        DataType::Date32 | DataType::Date64 => "DATE".to_string(),
        DataType::Time32(_) | DataType::Time64(_) => "TIME".to_string(),
        DataType::Timestamp(_, Some(zone)) => match zone.as_ref() {
            "UTC" | "+00:00" => "TIMESTAMP_TZ".to_string(),
            _ => "TIMESTAMP_LTZ".to_string(),
        },
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".to_string(),
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            "BINARY".to_string()
        }
        DataType::Struct(_) => "OBJECT".to_string(),
        DataType::List(_) | DataType::LargeList(_) => "ARRAY".to_string(),
        other => other.to_string(),
    }
}

pub(crate) fn is_text_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

pub(crate) fn is_numeric_type(data_type: &DataType) -> bool {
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
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
    )
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Decimal128Array, Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::Field;
    use datafusion::logical_expr::ScalarFunctionArgs;

    use super::*;

    fn run(function: BoolFunction, args: Vec<Arc<dyn Array>>) -> Result<ColumnarValue> {
        let number_rows = args.first().map_or(1, |array| array.len());
        let arg_fields = args
            .iter()
            .map(|array| Arc::new(Field::new("arg", array.data_type().clone(), true)))
            .collect();
        BoolUdf { function }.invoke_with_args(ScalarFunctionArgs {
            number_rows,
            arg_fields,
            args: args.into_iter().map(ColumnarValue::Array).collect(),
            return_field: Arc::new(Field::new("out", DataType::Boolean, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        })
    }

    fn booleans(values: Vec<Option<bool>>) -> Arc<dyn Array> {
        Arc::new(BooleanArray::from(values))
    }

    fn ints(values: Vec<Option<i64>>) -> Arc<dyn Array> {
        Arc::new(Int64Array::from(values))
    }

    fn documents(out: &ColumnarValue) -> Vec<Option<bool>> {
        let ColumnarValue::Array(array) = out else {
            panic!("expected an array");
        };
        let values = array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("boolean");
        (0..values.len())
            .map(|row| values.is_valid(row).then(|| values.value(row)))
            .collect()
    }

    #[test]
    fn booland_matches_the_documented_truth_table() {
        let out = run(
            BoolFunction::And,
            vec![
                ints(vec![Some(1), Some(0), None, None, Some(0)]),
                ints(vec![Some(-2), Some(0), Some(0), Some(3), None]),
            ],
        )
        .unwrap();
        assert_eq!(
            documents(&out),
            vec![Some(true), Some(false), Some(false), None, Some(false)]
        );
    }

    #[test]
    fn boolor_matches_the_documented_truth_table() {
        let out = run(
            BoolFunction::Or,
            vec![
                ints(vec![Some(1), Some(0), Some(3), Some(0), None, None]),
                ints(vec![Some(2), Some(2), None, Some(0), Some(0), None]),
            ],
        )
        .unwrap();
        assert_eq!(
            documents(&out),
            vec![Some(true), Some(true), Some(true), Some(false), None, None]
        );
    }

    #[test]
    fn boolxor_is_null_when_either_side_is() {
        let out = run(
            BoolFunction::Xor,
            vec![
                ints(vec![Some(2), Some(1), Some(0), None, None]),
                ints(vec![Some(0), Some(-1), Some(0), Some(3), None]),
            ],
        )
        .unwrap();
        assert_eq!(
            documents(&out),
            vec![Some(true), Some(false), Some(false), None, None]
        );
    }

    #[test]
    fn the_functions_round_fractions() {
        let decimals = Arc::new(
            Decimal128Array::from(vec![Some(3i128), Some(5i128)])
                .with_precision_and_scale(2, 1)
                .unwrap(),
        ) as Arc<dyn Array>;
        let out = run(BoolFunction::Not, vec![decimals]).unwrap();
        // 0.3 rounds to 0, so NOT is TRUE; 0.5 rounds to 1, so it is FALSE.
        assert_eq!(documents(&out), vec![Some(true), Some(false)]);
    }

    #[test]
    fn boolean_arguments_are_rejected_by_the_numeric_functions() {
        // Probed against Snowflake: `BOOLAND(TRUE, TRUE)` is `001044`, while text
        // is accepted because it is read as a number.
        let error = BoolUdf {
            function: BoolFunction::And,
        }
        .return_type(&[DataType::Boolean, DataType::Boolean])
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("Invalid argument types for function 'BOOLAND': (BOOLEAN, BOOLEAN)"),
            "{error}"
        );
        assert!(
            BoolUdf {
                function: BoolFunction::And,
            }
            .return_type(&[DataType::Utf8, DataType::Int64])
            .is_ok()
        );
    }

    #[test]
    fn text_arguments_are_numbers_for_the_numeric_functions() {
        // `functions/booland` takes a numeric expression, so text is parsed as a
        // number: '1' is TRUE, '0.3' rounds to FALSE, 'yes' is `100038`.
        let out = run(
            BoolFunction::And,
            vec![
                Arc::new(StringArray::from(vec![Some("1"), Some("0.3")])) as Arc<dyn Array>,
                ints(vec![Some(1), Some(1)]),
            ],
        )
        .unwrap();
        assert_eq!(documents(&out), vec![Some(true), Some(false)]);

        let error = run(
            BoolFunction::And,
            vec![
                Arc::new(StringArray::from(vec![Some("yes")])) as Arc<dyn Array>,
                ints(vec![Some(1)]),
            ],
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("Numeric value 'yes' is not recognized"),
            "{error}"
        );
    }

    #[test]
    fn implicit_coercion_reads_the_whole_accept_list() {
        // Probed: `NOT 'yes'` and `TRUE AND 'yes'` convert, so the implicit
        // list is the same one `TO_BOOLEAN` reads.
        let out = run(
            BoolFunction::Coerce,
            vec![Arc::new(StringArray::from(vec![
                Some("true"),
                Some("FALSE"),
                Some("yes"),
                Some("on"),
                Some("1"),
            ])) as Arc<dyn Array>],
        )
        .unwrap();
        assert_eq!(
            documents(&out),
            vec![Some(true), Some(false), Some(true), Some(true), Some(true)]
        );

        let error = run(
            BoolFunction::Coerce,
            vec![Arc::new(StringArray::from(vec![Some("maybe")])) as Arc<dyn Array>],
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("Boolean value 'maybe' is not recognized"),
            "{error}"
        );
    }

    #[test]
    fn implicit_coercion_does_not_round() {
        // `SELECT 2 AND 0.3` is the documented workaround for the rounding in
        // BOOLAND, so the operator form must see 0.3 as TRUE.
        let out = run(
            BoolFunction::Coerce,
            vec![Arc::new(Float64Array::from(vec![Some(0.3), Some(-0.4)])) as Arc<dyn Array>],
        )
        .unwrap();
        assert_eq!(documents(&out), vec![Some(true), Some(true)]);
    }

    #[test]
    fn non_finite_floats_are_an_error() {
        let error = run(
            BoolFunction::Coerce,
            vec![Arc::new(Float64Array::from(vec![Some(f64::NAN)])) as Arc<dyn Array>],
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("is not recognized"), "{error}");
    }

    #[test]
    fn boolean_to_text_and_integer() {
        let out = run(
            BoolFunction::Text,
            vec![booleans(vec![Some(true), Some(false), None])],
        )
        .unwrap();
        let ColumnarValue::Array(array) = out else {
            panic!("expected an array");
        };
        let values = array.as_any().downcast_ref::<StringArray>().expect("text");
        assert_eq!(values.value(0), "true");
        assert_eq!(values.value(1), "false");
        assert!(values.is_null(2));

        let out = run(
            BoolFunction::ToInteger,
            vec![booleans(vec![Some(true), Some(false), None])],
        )
        .unwrap();
        let ColumnarValue::Array(array) = out else {
            panic!("expected an array");
        };
        let values = array
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("integer");
        assert_eq!(values.value(0), 1);
        assert_eq!(values.value(1), 0);
        assert!(values.is_null(2));
    }
}
