//! Conversion functions: the string ↔ boolean/date/time surface plus
//! `FORMAT_STRING_TEMPLATE`.
//!
//! These are the last of the researched "neighbouring" functions. They are kept
//! together because they all parse or render a value whose *text* form is the
//! contract, and because Snowflake's `TRY_` variants only differ by returning
//! NULL instead of raising.

use std::sync::{Arc, LazyLock};

use chrono::{NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use datafusion::arrow::array::{Date32Array, StringArray, Time64NanosecondArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::model::types::SnowflakeType;

use super::str_udf::{any_text_values, opt_text_column, optional_value, text_column};

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConvertFunction {
    ToBoolean,
    TryToBoolean,
    ToDate,
    TryToDate,
    ToTime,
    TryToTime,
    TryToTimestamp,
    FormatTemplate,
}

impl ConvertFunction {
    pub fn name(self) -> &'static str {
        match self {
            Self::ToBoolean => "sf_conv_to_boolean",
            Self::TryToBoolean => "sf_conv_try_to_boolean",
            Self::ToDate => "sf_conv_to_date",
            Self::TryToDate => "sf_conv_try_to_date",
            Self::ToTime => "sf_conv_to_time",
            Self::TryToTime => "sf_conv_try_to_time",
            Self::TryToTimestamp => "sf_conv_try_to_timestamp",
            Self::FormatTemplate => "sf_conv_format_template",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "sf_conv_to_boolean" => Self::ToBoolean,
            "sf_conv_try_to_boolean" => Self::TryToBoolean,
            "sf_conv_to_date" => Self::ToDate,
            "sf_conv_try_to_date" => Self::TryToDate,
            "sf_conv_to_time" => Self::ToTime,
            "sf_conv_try_to_time" => Self::TryToTime,
            "sf_conv_try_to_timestamp" => Self::TryToTimestamp,
            "sf_conv_format_template" => Self::FormatTemplate,
            _ => return None,
        })
    }

    fn arity(self) -> (usize, Option<usize>) {
        match self {
            Self::ToBoolean | Self::TryToBoolean => (1, Some(1)),
            Self::ToDate | Self::TryToDate | Self::ToTime | Self::TryToTime => (1, Some(2)),
            Self::TryToTimestamp => (1, Some(2)),
            // The template plus at least one value.
            Self::FormatTemplate => (1, None),
        }
    }

    fn tolerant(self) -> bool {
        matches!(
            self,
            Self::TryToBoolean | Self::TryToDate | Self::TryToTime | Self::TryToTimestamp
        )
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

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function {
            ConvertFunction::ToBoolean | ConvertFunction::TryToBoolean => DataType::Boolean,
            ConvertFunction::ToDate | ConvertFunction::TryToDate => DataType::Date32,
            ConvertFunction::ToTime | ConvertFunction::TryToTime => {
                DataType::Time64(TimeUnit::Nanosecond)
            }
            ConvertFunction::TryToTimestamp => DataType::Timestamp(TimeUnit::Nanosecond, None),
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
                let values = text_column(&arrays[0])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let Some(value) = values.value(row) else {
                        output.push(None);
                        continue;
                    };
                    match parse_boolean(value) {
                        Ok(truth) => output.push(Some(truth)),
                        Err(error) if self.function.tolerant() => {
                            let _ = error;
                            output.push(None);
                        }
                        Err(error) => return Err(DataFusionError::Execution(error)),
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(
                    datafusion::arrow::array::BooleanArray::from(output),
                )))
            }
            ConvertFunction::ToDate | ConvertFunction::TryToDate => {
                let values = text_column(&arrays[0])?;
                let formats = opt_text_column(arrays.as_slice(), 1)?;
                let mut output: Vec<Option<i32>> = Vec::with_capacity(length);
                for row in 0..length {
                    let format = optional_value(&formats, row).unwrap_or(None);
                    let Some(value) = values.value(row) else {
                        output.push(None);
                        continue;
                    };
                    match parse_date(value, format) {
                        Ok(days) => output.push(Some(days)),
                        Err(error) if self.function.tolerant() => {
                            let _ = error;
                            output.push(None);
                        }
                        Err(error) => return Err(DataFusionError::Execution(error)),
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(Date32Array::from(output))))
            }
            ConvertFunction::ToTime | ConvertFunction::TryToTime => {
                let values = text_column(&arrays[0])?;
                let formats = opt_text_column(arrays.as_slice(), 1)?;
                let mut output: Vec<Option<i64>> = Vec::with_capacity(length);
                for row in 0..length {
                    let format = optional_value(&formats, row).unwrap_or(None);
                    let Some(value) = values.value(row) else {
                        output.push(None);
                        continue;
                    };
                    match parse_time(value, format) {
                        Ok(nanos) => output.push(Some(nanos)),
                        Err(error) if self.function.tolerant() => {
                            let _ = error;
                            output.push(None);
                        }
                        Err(error) => return Err(DataFusionError::Execution(error)),
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(Time64NanosecondArray::from(
                    output,
                ))))
            }
            ConvertFunction::TryToTimestamp => {
                let values = text_column(&arrays[0])?;
                let formats = opt_text_column(arrays.as_slice(), 1)?;
                let mut output: Vec<Option<i64>> = Vec::with_capacity(length);
                for row in 0..length {
                    let format = optional_value(&formats, row).unwrap_or(None);
                    let Some(value) = values.value(row) else {
                        output.push(None);
                        continue;
                    };
                    output.push(parse_timestamp_nanos(value, format).ok());
                }
                Ok(ColumnarValue::Array(Arc::new(
                    datafusion::arrow::array::TimestampNanosecondArray::from(output),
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
fn parse_boolean(value: &str) -> Result<bool, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "t" | "yes" | "y" | "on" | "1" => Ok(true),
        "false" | "f" | "no" | "n" | "off" | "0" => Ok(false),
        other => {
            // Non-zero numerics are TRUE; NaN/INF are rejected like Snowflake.
            if let Ok(number) = other.parse::<f64>() {
                if !number.is_finite() {
                    return Err(format!("'{value}' cannot be converted to BOOLEAN"));
                }
                return Ok(number != 0.0);
            }
            Err(format!("'{value}' cannot be converted to BOOLEAN"))
        }
    }
}

/// Days since the epoch for a date literal, with an optional format model.
fn parse_date(value: &str, format: Option<&str>) -> Result<i32, String> {
    let value = value.trim();
    let date = match format {
        Some(format) if !format.is_empty() => {
            NaiveDate::parse_from_str(value, &chrono_format(format)?)
                .map_err(|error| format!("cannot parse '{value}' as a date: {error}"))?
        }
        _ => NaiveDate::parse_from_str(value, "%Y-%m-%d")
            .or_else(|_| {
                // A timestamp-shaped string keeps its date part.
                NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f")
                    .map(|stamp| stamp.date())
            })
            .or_else(|_| epoch_date(value))
            .map_err(|error| format!("cannot parse '{value}' as a date: {error}"))?,
    };
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch is a valid date");
    Ok((date - epoch).num_days() as i32)
}

/// `'15000000'`-style integers are interpreted by magnitude, like Snowflake.
fn epoch_date(value: &str) -> std::result::Result<NaiveDate, chrono::ParseError> {
    let Ok(raw) = value.parse::<i64>() else {
        return NaiveDate::parse_from_str(value, "%Y-%m-%d");
    };
    let seconds = match raw.abs() {
        magnitude if magnitude < 100_000_000_000 => raw,
        magnitude if magnitude < 100_000_000_000_000 => raw / 1_000,
        magnitude if magnitude < 100_000_000_000_000_000 => raw / 1_000_000,
        _ => raw / 1_000_000_000,
    };
    chrono::DateTime::from_timestamp(seconds, 0)
        .map(|stamp| stamp.date_naive())
        .ok_or_else(|| NaiveDate::parse_from_str(value, "%Y-%m-%d").unwrap_err())
}

/// Nanoseconds since midnight for a time literal.
fn parse_time(value: &str, format: Option<&str>) -> Result<i64, String> {
    let value = value.trim();
    let parsed = match format {
        Some(format) if !format.is_empty() => {
            NaiveTime::parse_from_str(value, &chrono_format(format)?)
        }
        _ => NaiveTime::parse_from_str(value, "%H:%M:%S%.f")
            .or_else(|_| NaiveTime::parse_from_str(value, "%H:%M")),
    };
    let time = parsed.map_err(|error| format!("cannot parse '{value}' as a time: {error}"))?;
    Ok(i64::from(time.num_seconds_from_midnight()) * 1_000_000_000 + i64::from(time.nanosecond()))
}

/// Nanoseconds since the epoch for a timestamp literal (interpreted as UTC).
fn parse_timestamp_nanos(value: &str, format: Option<&str>) -> Result<i64, String> {
    let value = value.trim();
    let parsed = match format {
        Some(format) if !format.is_empty() => {
            NaiveDateTime::parse_from_str(value, &chrono_format(format)?)
        }
        _ => NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f")
            .or_else(|_| NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f"))
            .or_else(|_| {
                NaiveDate::parse_from_str(value, "%Y-%m-%d")
                    .map(|date| date.and_hms_opt(0, 0, 0).expect("midnight is valid"))
            }),
    };
    let stamp =
        parsed.map_err(|error| format!("cannot parse '{value}' as a timestamp: {error}"))?;
    Ok(stamp.and_utc().timestamp_nanos_opt().unwrap_or_default())
}

/// Snowflake's format-model tokens translated to `chrono`'s.
///
/// Unrecognised *characters* are literals (Snowflake allows separators such as
/// `,` or `/`), but an unrecognised alphabetic run is rejected: silently treating
/// `QQQQ` as literal text would parse the wrong shape and report success.
fn chrono_format(format: &str) -> Result<String, String> {
    let characters: Vec<char> = format.chars().collect();
    let mut output = String::with_capacity(format.len());
    let mut index = 0;
    while index < characters.len() {
        // `.FFn`: chrono's `%.f` consumes the leading dot itself, so the literal
        // dot must not be emitted as well.
        if characters[index] == '.' {
            let rest: String = characters[index + 1..].iter().collect();
            let uppercase = rest.to_ascii_uppercase();
            if let Some(token) = ["FF9", "FF6", "FF3", "FF"]
                .into_iter()
                .find(|token| uppercase.starts_with(token))
            {
                output.push_str("%.f");
                index += 1 + token.len();
                continue;
            }
        }
        let rest: String = characters[index..].iter().collect();
        let uppercase = rest.to_ascii_uppercase();
        let matched = [
            ("YYYY", "%Y"),
            ("YY", "%y"),
            ("MONTH", "%B"),
            ("MON", "%b"),
            ("MM", "%m"),
            ("DD", "%d"),
            ("HH24", "%H"),
            ("HH12", "%I"),
            ("HH", "%I"),
            ("MI", "%M"),
            ("SS", "%S"),
            ("FF9", "%.f"),
            ("FF6", "%.f"),
            ("FF3", "%.f"),
            ("FF", "%.f"),
            ("AM", "%p"),
            ("PM", "%p"),
        ]
        .into_iter()
        .find(|(token, _)| uppercase.starts_with(token));
        if let Some((token, replacement)) = matched {
            output.push_str(replacement);
            index += token.len();
            continue;
        }
        let character = characters[index];
        if character.is_alphabetic() {
            // Collect the run so the error names the whole token.
            let run: String = characters[index..]
                .iter()
                .take_while(|character| character.is_alphabetic())
                .collect();
            return Err(format!("unsupported format element '{run}' in '{format}'"));
        }
        // Separators and punctuation are literals.
        if character == '%' {
            output.push_str("%%");
        } else {
            output.push(character);
        }
        index += 1;
    }
    Ok(output)
}

/// `FORMAT_STRING_TEMPLATE`: positional `{}` / `{0}` placeholders, `{{` and `}}`
/// as literal braces. Numeric format specifications are not supported yet and are
/// rejected rather than ignored (`functions/format_string_template`).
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
        ConvertFunction::ToDate,
        ConvertFunction::TryToDate,
        ConvertFunction::ToTime,
        ConvertFunction::TryToTime,
        ConvertFunction::TryToTimestamp,
        ConvertFunction::FormatTemplate,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(ConvertUdf { function }))
    .collect()
}

pub fn function_type(name: &str) -> Option<SnowflakeType> {
    Some(match ConvertFunction::from_name(name)? {
        ConvertFunction::ToBoolean | ConvertFunction::TryToBoolean => SnowflakeType::Boolean,
        ConvertFunction::ToDate | ConvertFunction::TryToDate => SnowflakeType::Date,
        ConvertFunction::ToTime | ConvertFunction::TryToTime => {
            SnowflakeType::Time { precision: 9 }
        }
        ConvertFunction::TryToTimestamp => SnowflakeType::TimestampNtz { precision: 9 },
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
    fn to_date_parses_with_and_without_a_format() {
        let plain = run(
            ConvertFunction::ToDate,
            vec![strings(vec![Some("2024-03-05")])],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &plain else {
            panic!("expected an array")
        };
        let array = array.as_any().downcast_ref::<Date32Array>().expect("date");
        // 2024-03-05 is 19787 days after the epoch.
        assert_eq!(array.value(0), 19787);

        let formatted = run(
            ConvertFunction::ToDate,
            vec![
                strings(vec![Some("05.03.2024")]),
                strings(vec![Some("DD.MM.YYYY")]),
            ],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &formatted else {
            panic!("expected an array")
        };
        let array = array.as_any().downcast_ref::<Date32Array>().expect("date");
        assert_eq!(array.value(0), 19787);

        // A timestamp string keeps its date part; an unsupported token errors.
        let stamp = run(
            ConvertFunction::ToDate,
            vec![strings(vec![Some("2024-03-05 10:11:12")])],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &stamp else {
            panic!("expected an array")
        };
        assert_eq!(
            array
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("date")
                .value(0),
            19787
        );
        assert!(
            run(
                ConvertFunction::ToDate,
                vec![strings(vec![Some("2024")]), strings(vec![Some("QQQQ")])],
            )
            .is_err()
        );
    }

    #[test]
    fn to_time_and_try_variants() {
        let out = run(
            ConvertFunction::ToTime,
            vec![strings(vec![Some("01:02:03")])],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &out else {
            panic!("expected an array")
        };
        let array = array
            .as_any()
            .downcast_ref::<Time64NanosecondArray>()
            .expect("time");
        assert_eq!(array.value(0), 3_723_000_000_000);
        assert!(run(ConvertFunction::ToTime, vec![strings(vec![Some("nope")])]).is_err());
        let tolerated = run(
            ConvertFunction::TryToTime,
            vec![strings(vec![Some("nope")])],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &tolerated else {
            panic!("expected an array")
        };
        assert_eq!(array.null_count(), 1);
    }

    #[test]
    fn try_to_timestamp_returns_null_on_failure() {
        let out = run(
            ConvertFunction::TryToTimestamp,
            vec![strings(vec![Some("2024-03-05 00:00:00"), Some("bad")])],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &out else {
            panic!("expected an array")
        };
        let array = array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::TimestampNanosecondArray>()
            .expect("timestamp");
        assert!(array.value(0) > 0);
        assert!(array.is_null(1));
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
    fn format_tokens_cover_literals_and_fractions() {
        // Separators are literals, not errors.
        assert_eq!(chrono_format("YYYY,MM,DD").unwrap(), "%Y,%m,%d");
        assert_eq!(chrono_format("YYYY/MM/DD").unwrap(), "%Y/%m/%d");
        // `HH` is HH12, and `.FF3` consumes its own dot.
        assert_eq!(chrono_format("HH:MI").unwrap(), "%I:%M");
        assert_eq!(chrono_format("SS.FF3").unwrap(), "%S%.f");
        // A letter run that is not a token is rejected by name.
        let error = chrono_format("QQQQ").unwrap_err();
        assert!(error.contains("QQQQ"), "{error}");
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

    #[test]
    fn a_fractional_format_parses() {
        let out = run(
            ConvertFunction::TryToTimestamp,
            vec![
                strings(vec![Some("2024-01-02 00:00:00.123")]),
                strings(vec![Some("YYYY-MM-DD HH24:MI:SS.FF3")]),
            ],
        )
        .unwrap();
        let ColumnarValue::Array(array) = &out else {
            panic!("expected an array")
        };
        let array = array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::TimestampNanosecondArray>()
            .expect("timestamp");
        assert_eq!(array.value(0) % 1_000_000_000, 123_000_000);
    }
}
