//! Conversion functions: the string ↔ boolean/date/time surface plus
//! `FORMAT_STRING_TEMPLATE`.
//!
//! These are the last of the researched "neighbouring" functions. They are kept
//! together because they all parse or render a value whose *text* form is the
//! contract, and because Snowflake's `TRY_` variants only differ by returning
//! NULL instead of raising.

use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::error::EmulatorError;
use crate::model::types::SnowflakeType;

use super::bool_udf::{self, NumericRule, TextRule};
use super::str_udf::{any_text_values, text_column};

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConvertFunction {
    ToBoolean,
    TryToBoolean,
    FormatTemplate,
}

impl ConvertFunction {
    pub fn name(self) -> &'static str {
        match self {
            Self::ToBoolean => "sf_conv_to_boolean",
            Self::TryToBoolean => "sf_conv_try_to_boolean",
            Self::FormatTemplate => "sf_conv_format_template",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "sf_conv_to_boolean" => Self::ToBoolean,
            "sf_conv_try_to_boolean" => Self::TryToBoolean,
            "sf_conv_format_template" => Self::FormatTemplate,
            _ => return None,
        })
    }

    fn arity(self) -> (usize, Option<usize>) {
        match self {
            Self::ToBoolean | Self::TryToBoolean => (1, Some(1)),
            // The template plus at least one value.
            Self::FormatTemplate => (1, None),
        }
    }

    fn tolerant(self) -> bool {
        matches!(self, Self::TryToBoolean)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConvertUdf {
    pub function: ConvertFunction,
}

impl ScalarUDFImpl for ConvertUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if matches!(
            self.function,
            ConvertFunction::ToBoolean | ConvertFunction::TryToBoolean
        ) && let Some(data_type) = arg_types.first()
        {
            bool_udf::convertible(data_type)?;
            // Probed against Snowflake: a FLOAT/DOUBLE is not convertible to
            // BOOLEAN at all (`001007`), and the `TRY_` form rejects every
            // numeric type (`001065`), even the ones `CAST` accepts.
            let label = bool_udf::snowflake_label(data_type);
            if self.function == ConvertFunction::TryToBoolean
                && bool_udf::is_numeric_type(data_type)
            {
                return Err(EmulatorError::UnsupportedTryCast {
                    from: label,
                    to: "BOOLEAN".to_string(),
                }
                .into());
            }
            if matches!(data_type, DataType::Float32 | DataType::Float64) {
                return Err(EmulatorError::InvalidTypeForParameter {
                    expression: format!("CAST({label} AS BOOLEAN)"),
                    parameter: "TO_BOOLEAN".to_string(),
                }
                .into());
            }
        }
        Ok(match self.function {
            ConvertFunction::ToBoolean | ConvertFunction::TryToBoolean => DataType::Boolean,
            ConvertFunction::FormatTemplate => DataType::Utf8,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (minimum, maximum) = self.function.arity();
        if args.args.len() < minimum || maximum.is_some_and(|maximum| args.args.len() > maximum) {
            return Err(DataFusionError::Execution(format!(
                "{} expects {} arguments, got {}",
                self.function.name(),
                match maximum {
                    Some(maximum) if maximum == minimum => format!("{minimum}"),
                    Some(maximum) => format!("{minimum} to {maximum}"),
                    None => format!("at least {minimum}"),
                },
                args.args.len()
            )));
        }
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let length = args.number_rows;
        match self.function {
            ConvertFunction::ToBoolean | ConvertFunction::TryToBoolean => {
                // `functions/to_boolean` takes a "string expression or numeric
                // expression"; a BOOLEAN passes through unchanged. The accept
                // list and the numeric rules live in `bool_semantics`, shared
                // with the `BOOL*` functions and the implicit coercions.
                let output = bool_udf::truth_values(
                    &arrays[0],
                    TextRule::BooleanList,
                    NumericRule::NonZero,
                    self.function.tolerant(),
                )?;
                Ok(ColumnarValue::Array(Arc::new(
                    datafusion::arrow::array::BooleanArray::from(output),
                )))
            }
            ConvertFunction::FormatTemplate => {
                let template = text_column(&arrays[0])?;
                // Values may be any scalar type; Snowflake formats each one.
                let mut values: Vec<Vec<Option<String>>> =
                    Vec::with_capacity(arrays.len().saturating_sub(1));
                for array in &arrays[1..] {
                    values.push(any_text_values(array)?);
                }
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let Some(template) = template.value(row) else {
                        output.push(None);
                        continue;
                    };
                    let mut arguments = Vec::with_capacity(values.len());
                    for column in &values {
                        arguments.push(
                            column
                                .get(row)
                                .and_then(|value| value.as_deref())
                                .unwrap_or(""),
                        );
                    }
                    output.push(Some(
                        format_template(template, &arguments)
                            .map_err(DataFusionError::Execution)?,
                    ));
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
        }
    }
}

/// `functions/to_boolean`: a fixed accept list, everything else is an error.
///
/// The list itself lives in `bool_semantics`, together with the numeric rules
/// that the array-shaped entry point applies; this wrapper is for the callers
/// that hold a single text value (`agg_udf`'s `BOOL*_AGG`).
pub(crate) fn parse_boolean(value: &str) -> Result<bool, String> {
    super::bool_semantics::text(value)
        .ok_or_else(|| EmulatorError::InvalidBoolean(value.to_string()).to_string())
}

/// Days since the epoch for a date literal, with an optional format model.
fn format_template(template: &str, values: &[&str]) -> Result<String, String> {
    let mut output = String::with_capacity(template.len());
    let mut next = 0usize;
    let mut used: Vec<usize> = Vec::new();
    let characters: Vec<char> = template.chars().collect();
    let mut index = 0;
    while index < characters.len() {
        match characters[index] {
            '{' if characters.get(index + 1) == Some(&'{') => {
                output.push('{');
                index += 2;
            }
            '}' if characters.get(index + 1) == Some(&'}') => {
                output.push('}');
                index += 2;
            }
            '{' => {
                let Some(end) = characters[index..].iter().position(|c| *c == '}') else {
                    return Err("unterminated placeholder in template".to_string());
                };
                let placeholder: String = characters[index + 1..index + end].iter().collect();
                if placeholder.contains(':') {
                    return Err(format!(
                        "format specification '{{{placeholder}}}' is not supported yet"
                    ));
                }
                let position = if placeholder.is_empty() {
                    let position = next;
                    next += 1;
                    position
                } else {
                    placeholder
                        .parse::<usize>()
                        .map_err(|_| format!("invalid placeholder '{{{placeholder}}}'"))?
                };
                let Some(value) = values.get(position) else {
                    return Err(format!(
                        "template references value {position} but only {} were given",
                        values.len()
                    ));
                };
                if !used.contains(&position) {
                    used.push(position);
                }
                output.push_str(value);
                index += end + 1;
            }
            '}' => return Err("unmatched '}' in template".to_string()),
            character => {
                output.push(character);
                index += 1;
            }
        }
    }
    // `functions/format_string_template`: a placeholder/value count mismatch is an
    // error; silently dropping the extras loses data.
    let referenced = used.iter().copied().max().map_or(0, |max| max + 1);
    let consumed = used.len().max(referenced);
    if consumed != values.len() {
        return Err(format!(
            "template has {consumed} placeholder(s) but {} value(s) were given",
            values.len()
        ));
    }
    Ok(output)
}

pub fn udfs() -> Vec<ScalarUDF> {
    [
        ConvertFunction::ToBoolean,
        ConvertFunction::TryToBoolean,
        ConvertFunction::FormatTemplate,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(ConvertUdf { function }))
    .collect()
}

pub fn function_type(name: &str) -> Option<SnowflakeType> {
    Some(match ConvertFunction::from_name(name)? {
        ConvertFunction::ToBoolean | ConvertFunction::TryToBoolean => SnowflakeType::Boolean,
        ConvertFunction::FormatTemplate => SnowflakeType::Text { length: None },
    })
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Array;
    use datafusion::arrow::datatypes::Field;
    use datafusion::logical_expr::ScalarFunctionArgs;

    use super::*;

    fn strings(values: Vec<Option<&str>>) -> Arc<dyn Array> {
        Arc::new(StringArray::from(values))
    }

    fn run(function: ConvertFunction, args: Vec<Arc<dyn Array>>) -> Result<ColumnarValue> {
        let number_rows = args.first().map_or(1, |array| array.len());
        let arg_fields = args
            .iter()
            .map(|array| Arc::new(Field::new("arg", array.data_type().clone(), true)))
            .collect();
        ConvertUdf { function }.invoke_with_args(ScalarFunctionArgs {
            number_rows,
            arg_fields,
            args: args.into_iter().map(ColumnarValue::Array).collect(),
            return_field: Arc::new(Field::new("out", DataType::Utf8, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        })
    }

    #[test]
    fn to_boolean_accepts_the_documented_lists() {
        let out = run(
            ConvertFunction::ToBoolean,
            vec![strings(vec![
                Some("true"),
                Some("T"),
                Some("YES"),
                Some("1"),
                Some("off"),
                Some("0"),
            ])],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &out else {
            panic!("expected an array")
        };
        let array = array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .expect("boolean");
        let values: Vec<bool> = (0..array.len()).map(|row| array.value(row)).collect();
        assert_eq!(values, vec![true, true, true, true, false, false]);
    }

    #[test]
    fn to_boolean_rejects_other_strings_and_try_returns_null() {
        assert!(
            run(
                ConvertFunction::ToBoolean,
                vec![strings(vec![Some("maybe")])],
            )
            .is_err()
        );
        let tolerated = run(
            ConvertFunction::TryToBoolean,
            vec![strings(vec![Some("maybe")])],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &tolerated else {
            panic!("expected an array")
        };
        assert_eq!(array.null_count(), 1);
    }

    #[test]
    fn format_template_substitutes_positionally() {
        let out = run(
            ConvertFunction::FormatTemplate,
            vec![
                strings(vec![Some("a={} b={}")]),
                strings(vec![Some("1")]),
                strings(vec![Some("2")]),
            ],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &out else {
            panic!("expected an array")
        };
        let array = array.as_any().downcast_ref::<StringArray>().expect("utf8");
        assert_eq!(array.value(0), "a=1 b=2");

        let indexed = run(
            ConvertFunction::FormatTemplate,
            vec![
                strings(vec![Some("{1}-{0}")]),
                strings(vec![Some("x")]),
                strings(vec![Some("y")]),
            ],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &indexed else {
            panic!("expected an array")
        };
        assert_eq!(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8")
                .value(0),
            "y-x"
        );
    }

    #[test]
    fn format_template_rejects_unsupported_specs_and_escapes_braces() {
        assert!(
            run(
                ConvertFunction::FormatTemplate,
                vec![strings(vec![Some("{:L}")]), strings(vec![Some("x")])],
            )
            .is_err()
        );
        let escaped = run(
            ConvertFunction::FormatTemplate,
            vec![strings(vec![Some("{{}}")])],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &escaped else {
            panic!("expected an array")
        };
        assert_eq!(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8")
                .value(0),
            "{}"
        );
    }

    #[test]
    fn template_placeholder_count_must_match_the_values() {
        // One placeholder, two values: the extra value is an error, not dropped.
        assert!(format_template("{}", &["a", "b"]).is_err());
        // Two placeholders, one value.
        assert!(format_template("{}{}", &["a"]).is_err());
        // Indexed placeholders may reuse nothing and must match exactly.
        assert_eq!(format_template("{1} {0}", &["a", "b"]).unwrap(), "b a");
        assert!(format_template("{0}", &["a", "b"]).is_err());
        // Escaped braces are not placeholders.
        assert_eq!(format_template("{{}}", &[]).unwrap(), "{}");
    }
}
