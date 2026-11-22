//! Snowflake string functions that are neither manipulation nor codecs:
//! similarity measures, phonetic encoding, the URL/IP parsers that return
//! `OBJECT` values, and `SYSTEM$TYPEOF`, whose single row-level output is the
//! type it observed at plan time.
//!
//! Object results are canonical JSON text, which is how this emulator stores
//! `OBJECT`/`VARIANT` everywhere (see `docs/semi-structured-types.md`), so
//! `PARSE_URL(...):host` and `TYPEOF` work without extra plumbing.

use std::net::IpAddr;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{Array, ArrayRef, Float64Array, Int64Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::model::types::SnowflakeType;

use super::str_udf::{opt_int_column, optional_value, text_column, text_output};

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MiscFunction {
    EditDistance,
    JaroWinkler,
    RtrimmedLength,
    Soundex,
    SoundexP123,
    ParseUrl,
    ParseIp,
    /// `SYSTEM$TYPEOF(expr)`: the declared type, spelled the way Snowflake's
    /// system function spells it (`sql-reference/functions/system_typeof`).
    SystemTypeOf,
}

impl MiscFunction {
    pub fn name(self) -> &'static str {
        match self {
            Self::EditDistance => "sf_misc_editdistance",
            Self::JaroWinkler => "sf_misc_jarowinkler",
            Self::RtrimmedLength => "sf_misc_rtrimmed_length",
            Self::Soundex => "sf_misc_soundex",
            Self::SoundexP123 => "sf_misc_soundex_p123",
            Self::ParseUrl => "sf_misc_parse_url",
            Self::ParseIp => "sf_misc_parse_ip",
            Self::SystemTypeOf => "sf_misc_system_typeof",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "sf_misc_editdistance" => Self::EditDistance,
            "sf_misc_jarowinkler" => Self::JaroWinkler,
            "sf_misc_rtrimmed_length" => Self::RtrimmedLength,
            "sf_misc_soundex" => Self::Soundex,
            "sf_misc_soundex_p123" => Self::SoundexP123,
            "sf_misc_parse_url" => Self::ParseUrl,
            "sf_misc_parse_ip" => Self::ParseIp,
            "sf_misc_system_typeof" => Self::SystemTypeOf,
            _ => return None,
        })
    }

    fn arity(self) -> (usize, Option<usize>) {
        match self {
            Self::EditDistance => (2, Some(3)),
            Self::JaroWinkler => (2, Some(2)),
            Self::RtrimmedLength | Self::Soundex | Self::SoundexP123 => (1, Some(1)),
            Self::ParseUrl => (1, Some(2)),
            Self::ParseIp => (1, Some(1)),
            Self::SystemTypeOf => (1, Some(1)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MiscUdf {
    pub function: MiscFunction,
}

impl ScalarUDFImpl for MiscUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function {
            MiscFunction::EditDistance | MiscFunction::RtrimmedLength => DataType::Int64,
            MiscFunction::JaroWinkler => DataType::Float64,
            _ => DataType::Utf8,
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
            MiscFunction::EditDistance => {
                let lefts = text_column(&arrays[0])?;
                let rights = text_column(&arrays[1])?;
                let limits = opt_int_column(&arrays, 2)?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let limit = optional_value(&limits, row).unwrap_or(None);
                    output.push(match (lefts.value(row), rights.value(row)) {
                        (Some(left), Some(right)) => {
                            // A negative maximum behaves as 0 (`functions/editdistance`).
                            Some(match limit {
                                Some(limit) => {
                                    let limit = limit.max(0) as usize;
                                    edit_distance(left, right, limit).min(limit) as i64
                                }
                                None => edit_distance(left, right, usize::MAX) as i64,
                            })
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(Int64Array::from(output))))
            }
            MiscFunction::JaroWinkler => {
                let lefts = text_column(&arrays[0])?;
                let rights = text_column(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(match (lefts.value(row), rights.value(row)) {
                        (Some(left), Some(right)) => Some(jaro_winkler(left, right) * 100.0),
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(Float64Array::from(output))))
            }
            MiscFunction::RtrimmedLength => {
                let values = text_column(&arrays[0])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(
                        values
                            .value(row)
                            .map(|value| retrimmed_length(value) as i64),
                    );
                }
                Ok(ColumnarValue::Array(Arc::new(Int64Array::from(output))))
            }
            MiscFunction::Soundex | MiscFunction::SoundexP123 => {
                let values = text_column(&arrays[0])?;
                let keep_second = self.function == MiscFunction::SoundexP123;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(values.value(row).map(|value| soundex(value, keep_second)));
                }
                text_output(output, &arrays[0])
            }
            MiscFunction::ParseUrl => {
                let values = text_column(&arrays[0])?;
                let permissive = opt_int_column(&arrays, 1)?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let _ = optional_value(&permissive, row);
                    output.push(match values.value(row) {
                        Some(value) => Some(parse_url(value).map_err(DataFusionError::Execution)?),
                        None => None,
                    });
                }
                text_output(output, &arrays[0])
            }
            MiscFunction::ParseIp => {
                let values = text_column(&arrays[0])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(match values.value(row) {
                        Some(value) => Some(parse_ip(value).map_err(DataFusionError::Execution)?),
                        None => None,
                    });
                }
                text_output(output, &arrays[0])
            }
            MiscFunction::SystemTypeOf => {
                // The answer is a property of the argument's *type*, so it is
                // the same for every row.
                let described = system_type_name(&arrays[0])?;
                text_output(vec![Some(described); length], &arrays[0])
            }
        }
    }
}

/// Snowflake's `SYSTEM$TYPEOF` spelling for a value of this type.
///
/// The bracketed suffix is Snowflake's internal storage class. The examples on
/// `functions/system_typeof` pin the cases this emulator can know from a type
/// and a value: `NULL[LOB]`, `BOOLEAN[SB1]`, `VARCHAR(9)[LOB]`, and
/// `NUMBER(1,0)[SB1]` / `NUMBER(5,0)[SB2]` / `NUMBER(11,0)[SB8]`. The `SB`
/// suffix of a `NUMBER` follows the digits its precision allows (≤3 → SB1,
/// ≤5 → SB2, ≤10 → SB4, else SB8), and a `VARCHAR` reports the longest value it
/// was given, which is what the page's single-literal examples show.
///
/// Types outside that set are reported as unsupported rather than given an
/// invented suffix; see `docs/logical-types.md`.
fn system_type_name(array: &ArrayRef) -> Result<String> {
    Ok(match array.data_type() {
        DataType::Null => "NULL[LOB]".to_string(),
        DataType::Boolean => "BOOLEAN[SB1]".to_string(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let values = text_column(array)?;
            let length = (0..array.len())
                .filter_map(|row| values.value(row))
                .map(|value| value.chars().count())
                .max()
                .unwrap_or(0);
            format!("VARCHAR({length})[LOB]")
        }
        DataType::Decimal128(precision, scale) => {
            format!(
                "NUMBER({precision},{scale})[{}]",
                number_storage(*precision)
            )
        }
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            "NUMBER(38,0)[SB8]".to_string()
        }
        DataType::Float32 | DataType::Float64 => "FLOAT[SB8]".to_string(),
        other => {
            return Err(crate::error::EmulatorError::Unsupported(format!(
                "SYSTEM$TYPEOF of {other}"
            ))
            .into());
        }
    })
}

/// The `SB` storage class a `NUMBER` of this precision is stored in.
///
/// Public so `str_rewrite` can spell a numeric *literal's* type at rewrite time,
/// where the precision is still visible.
pub(crate) fn number_storage(precision: u8) -> &'static str {
    match precision {
        0..=3 => "SB1",
        4..=5 => "SB2",
        6..=10 => "SB4",
        _ => "SB8",
    }
}

/// Levenshtein distance, giving up once `limit` is exceeded.
fn edit_distance(left: &str, right: &str, limit: usize) -> usize {
    let left: Vec<char> = left.chars().collect();
    let right: Vec<char> = right.chars().collect();
    if left.len().abs_diff(right.len()) > limit {
        return limit.saturating_add(1);
    }
    let mut previous: Vec<usize> = (0..=right.len()).collect();
    let mut current = vec![0usize; right.len() + 1];
    for (index, left_char) in left.iter().enumerate() {
        current[0] = index + 1;
        let mut row_minimum = current[0];
        for (offset, right_char) in right.iter().enumerate() {
            let substitution = previous[offset] + usize::from(left_char != right_char);
            let insertion = current[offset] + 1;
            let deletion = previous[offset + 1] + 1;
            current[offset + 1] = substitution.min(insertion).min(deletion);
            row_minimum = row_minimum.min(current[offset + 1]);
        }
        if row_minimum > limit {
            return limit.saturating_add(1);
        }
        std::mem::swap(&mut previous, &mut current);
    }
    previous[right.len()]
}

/// Jaro-Winkler similarity in `0.0..=1.0`.
fn jaro_winkler(left: &str, right: &str) -> f64 {
    let left: Vec<char> = left.chars().collect();
    let right: Vec<char> = right.chars().collect();
    if left.is_empty() && right.is_empty() {
        return 1.0;
    }
    if left.is_empty() || right.is_empty() {
        return 0.0;
    }
    let jaro = jaro(&left, &right);
    let prefix = left
        .iter()
        .zip(right.iter())
        .take(4)
        .take_while(|(a, b)| a == b)
        .count() as f64;
    jaro + prefix * 0.1 * (1.0 - jaro)
}

fn jaro(left: &[char], right: &[char]) -> f64 {
    let window = left.len().max(right.len()) / 2;
    let window = window.saturating_sub(1);
    let mut left_matched = vec![false; left.len()];
    let mut right_matched = vec![false; right.len()];
    let mut matches = 0usize;
    for (index, left_char) in left.iter().enumerate() {
        let start = index.saturating_sub(window);
        let end = (index + window + 1).min(right.len());
        for offset in start..end {
            if !right_matched[offset] && right[offset] == *left_char {
                left_matched[index] = true;
                right_matched[offset] = true;
                matches += 1;
                break;
            }
        }
    }
    if matches == 0 {
        return 0.0;
    }
    let left_order: Vec<char> = left
        .iter()
        .zip(left_matched.iter())
        .filter(|(_, matched)| **matched)
        .map(|(character, _)| *character)
        .collect();
    let right_order: Vec<char> = right
        .iter()
        .zip(right_matched.iter())
        .filter(|(_, matched)| **matched)
        .map(|(character, _)| *character)
        .collect();
    let transpositions = left_order
        .iter()
        .zip(right_order.iter())
        .filter(|(a, b)| a != b)
        .count() as f64
        / 2.0;
    let matches = matches as f64;
    (matches / left.len() as f64
        + matches / right.len() as f64
        + (matches - transpositions) / matches)
        / 3.0
}

/// ODBC `{fn LENGTH}`: characters remaining after trailing blanks are removed.
fn retrimmed_length(value: &str) -> usize {
    value.trim_end_matches(' ').chars().count()
}

/// Soundex: a letter followed by three digits (`functions/soundex`).
///
/// `keep_second` selects `SOUNDEX_P123`, which retains the code of the second
/// letter when it equals the first letter's code.
fn soundex(value: &str, keep_second: bool) -> String {
    let mut letters = value
        .chars()
        .filter(|character| character.is_alphabetic())
        .map(|character| character.to_ascii_uppercase());
    let Some(first) = letters.next() else {
        return String::new();
    };
    let mut output = String::with_capacity(4);
    output.push(first);
    let first_code = soundex_code(first);
    // `None` marks a vowel/absent code, which resets the previous code so
    // doubled codes separated by a vowel are both kept (e.g. Tymczak -> T522).
    let mut previous = first_code;
    let mut at_second_letter = true;
    for letter in letters {
        let code = soundex_code(letter);
        match code {
            None => previous = None,
            Some(code) => {
                // The standard rule drops a code that repeats the previous one,
                // which includes the very first repeat; SOUNDEX_P123 is the
                // variant that keeps that second letter's code.
                let keep_repeat = keep_second && at_second_letter && Some(code) == first_code;
                if Some(code) != previous || keep_repeat {
                    output.push(code);
                }
                previous = Some(code);
            }
        }
        at_second_letter = false;
        if output.len() == 4 {
            break;
        }
    }
    while output.len() < 4 {
        output.push('0');
    }
    output
}

fn soundex_code(character: char) -> Option<char> {
    Some(match character.to_ascii_uppercase() {
        'B' | 'F' | 'P' | 'V' => '1',
        'C' | 'G' | 'J' | 'K' | 'Q' | 'S' | 'X' | 'Z' => '2',
        'D' | 'T' => '3',
        'L' => '4',
        'M' | 'N' => '5',
        'R' => '6',
        _ => return None,
    })
}

/// `PARSE_URL`: a seven-key OBJECT (`functions/parse_url`).
fn parse_url(value: &str) -> Result<String, String> {
    let parsed = url::Url::parse(value).map_err(|error| format!("invalid URL: {error}"))?;
    let mut parameters = serde_json::Map::new();
    if let Some(query) = parsed.query() {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            parameters.insert(
                key.into_owned(),
                serde_json::Value::String(value.into_owned()),
            );
        }
    }
    let object = serde_json::json!({
        "fragment": parsed.fragment().unwrap_or(""),
        "host": parsed.host_str().unwrap_or(""),
        // Snowflake reports the port as text.
        "parameters": serde_json::Value::Object(parameters),
        "path": parsed.path(),
        "port": parsed.port().map(|port| port.to_string()).unwrap_or_default(),
        "query": parsed.query().unwrap_or(""),
        "scheme": parsed.scheme(),
    });
    Ok(crate::model::json::canonical(&object))
}

/// `PARSE_IP`: family/ip_type/host/ip_fields plus the version-specific fields
/// documented on `functions/parse_ip`. `ipv4_range_*` and the `hex_ipv6_range_*`
/// pair are only present for a CIDR input.
fn parse_ip(value: &str) -> Result<String, String> {
    let (address, prefix) = match value.split_once('/') {
        Some((address, prefix)) => {
            let prefix: u8 = prefix
                .parse()
                .map_err(|_| format!("'{prefix}' is not a subnet mask length"))?;
            (address, Some(prefix))
        }
        None => (value, None),
    };
    let parsed: IpAddr = address
        .parse()
        .map_err(|_| format!("'{address}' is not an IP address"))?;
    let family = if parsed.is_ipv4() { 4 } else { 6 };
    let maximum_prefix = if parsed.is_ipv4() { 32 } else { 128 };
    if prefix.is_some_and(|prefix| prefix > maximum_prefix) {
        return Err(format!("subnet mask is longer than {maximum_prefix} bits"));
    }
    let mut object = serde_json::Map::new();
    object.insert("family".to_string(), serde_json::json!(family));
    object.insert(
        "ip_type".to_string(),
        serde_json::Value::String(if prefix.is_some() { "cidr" } else { "inet" }.to_string()),
    );
    object.insert(
        "host".to_string(),
        serde_json::Value::String(address.to_string()),
    );
    let raw = match parsed {
        IpAddr::V4(v4) => u128::from(u32::from(v4)),
        IpAddr::V6(v6) => u128::from(v6),
    };
    let field_count = if family == 4 { 1 } else { 4 };
    let fields = (0..field_count)
        .map(|index| {
            let shift = 32 * (field_count - 1 - index);
            serde_json::json!(((raw >> shift) & 0xffff_ffff) as u32)
        })
        .collect::<Vec<_>>();
    object.insert("ip_fields".to_string(), serde_json::Value::Array(fields));
    if family == 4 {
        object.insert("ipv4".to_string(), serde_json::json!(raw as u32));
        if let Some(prefix) = prefix {
            let mask = if prefix == 0 {
                0
            } else {
                u32::MAX << (32 - prefix)
            };
            let start = (raw as u32) & mask;
            let end = start | !mask;
            object.insert("ipv4_range_start".to_string(), serde_json::json!(start));
            object.insert("ipv4_range_end".to_string(), serde_json::json!(end));
        }
    } else {
        object.insert(
            "hex_ipv6".to_string(),
            serde_json::Value::String(format!("{raw:032x}")),
        );
        if let Some(prefix) = prefix {
            let mask = if prefix == 0 {
                0
            } else {
                u128::MAX << (128 - prefix)
            };
            object.insert(
                "hex_ipv6_range_start".to_string(),
                serde_json::Value::String(format!("{:032x}", raw & mask)),
            );
            object.insert(
                "hex_ipv6_range_end".to_string(),
                serde_json::Value::String(format!("{:032x}", (raw & mask) | !mask)),
            );
        }
    }
    if let Some(prefix) = prefix {
        object.insert(
            "network_prefix_length".to_string(),
            serde_json::json!(prefix),
        );
    }
    Ok(crate::model::json::canonical(&serde_json::Value::Object(
        object,
    )))
}

pub fn udfs() -> Vec<ScalarUDF> {
    [
        MiscFunction::EditDistance,
        MiscFunction::JaroWinkler,
        MiscFunction::RtrimmedLength,
        MiscFunction::Soundex,
        MiscFunction::SoundexP123,
        MiscFunction::ParseUrl,
        MiscFunction::ParseIp,
        MiscFunction::SystemTypeOf,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(MiscUdf { function }))
    .collect()
}

pub fn function_type(name: &str) -> Option<SnowflakeType> {
    Some(match MiscFunction::from_name(name)? {
        MiscFunction::EditDistance | MiscFunction::RtrimmedLength => SnowflakeType::Integer,
        MiscFunction::JaroWinkler => SnowflakeType::Float,
        MiscFunction::ParseUrl | MiscFunction::ParseIp => SnowflakeType::Object,
        _ => SnowflakeType::Text { length: None },
    })
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Field;
    use datafusion::logical_expr::ScalarFunctionArgs;

    use super::*;
    use datafusion::arrow::array::{Array, StringArray};

    fn strings(values: Vec<Option<&str>>) -> Arc<dyn Array> {
        Arc::new(StringArray::from(values))
    }

    fn ints(values: Vec<Option<i64>>) -> Arc<dyn Array> {
        Arc::new(Int64Array::from(values))
    }

    fn run(function: MiscFunction, args: Vec<Arc<dyn Array>>) -> Result<ColumnarValue> {
        let number_rows = args.first().map_or(1, |array| array.len());
        let arg_fields = args
            .iter()
            .map(|array| Arc::new(Field::new("arg", array.data_type().clone(), true)))
            .collect();
        MiscUdf { function }.invoke_with_args(ScalarFunctionArgs {
            number_rows,
            arg_fields,
            args: args.into_iter().map(ColumnarValue::Array).collect(),
            return_field: Arc::new(Field::new("out", DataType::Utf8, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        })
    }

    fn text(value: &ColumnarValue) -> Vec<Option<String>> {
        let ColumnarValue::Array(array) = value else {
            panic!("expected an array");
        };
        let array = array
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("expected Utf8");
        (0..array.len())
            .map(|row| (!array.is_null(row)).then(|| array.value(row).to_string()))
            .collect()
    }

    fn numbers(value: &ColumnarValue) -> Vec<Option<i64>> {
        let ColumnarValue::Array(array) = value else {
            panic!("expected an array");
        };
        let array = array
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected Int64");
        (0..array.len())
            .map(|row| (!array.is_null(row)).then(|| array.value(row)))
            .collect()
    }

    fn floats(value: &ColumnarValue) -> Vec<Option<f64>> {
        let ColumnarValue::Array(array) = value else {
            panic!("expected an array");
        };
        let array = array
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("expected Float64");
        (0..array.len())
            .map(|row| (!array.is_null(row)).then(|| array.value(row)))
            .collect()
    }

    #[test]
    fn edit_distance_matches_the_classic_examples() {
        let out = run(
            MiscFunction::EditDistance,
            vec![
                strings(vec![Some("kitten"), Some("flaw"), Some("abc")]),
                strings(vec![Some("sitting"), Some("lawn"), Some("abc")]),
            ],
        )
        .unwrap();
        assert_eq!(numbers(&out), vec![Some(3), Some(2), Some(0)]);
    }

    #[test]
    fn edit_distance_max_distance_truncates_and_rejects_negatives() {
        let truncated = run(
            MiscFunction::EditDistance,
            vec![
                strings(vec![Some("kitten")]),
                strings(vec![Some("sitting")]),
                ints(vec![Some(2)]),
            ],
        )
        .unwrap();
        assert_eq!(numbers(&truncated), vec![Some(2)]);
        // A negative maximum behaves as zero.
        let negative = run(
            MiscFunction::EditDistance,
            vec![
                strings(vec![Some("kitten")]),
                strings(vec![Some("sitting")]),
                ints(vec![Some(-5)]),
            ],
        )
        .unwrap();
        assert_eq!(numbers(&negative), vec![Some(0)]);
    }

    #[test]
    fn edit_distance_counts_characters_not_bytes() {
        let out = run(
            MiscFunction::EditDistance,
            vec![strings(vec![Some("héllo")]), strings(vec![Some("hello")])],
        )
        .unwrap();
        assert_eq!(numbers(&out), vec![Some(1)]);
    }

    #[test]
    fn jaro_winkler_scores_zero_to_hundred() {
        let out = run(
            MiscFunction::JaroWinkler,
            vec![
                strings(vec![Some("martha"), Some("jellyfish"), Some("same")]),
                strings(vec![Some("marhta"), Some("smellyfish"), Some("same")]),
            ],
        )
        .unwrap();
        let scores = floats(&out);
        assert!((scores[0].unwrap() - 96.1).abs() < 0.2, "{scores:?}");
        assert!(
            scores[1].unwrap() > 85.0 && scores[1].unwrap() < 100.0,
            "{scores:?}"
        );
        assert_eq!(scores[2], Some(100.0));
        // Disjoint strings score 0.
        let disjoint = run(
            MiscFunction::JaroWinkler,
            vec![strings(vec![Some("abc")]), strings(vec![Some("xyz")])],
        )
        .unwrap();
        assert_eq!(floats(&disjoint), vec![Some(0.0)]);
    }

    #[test]
    fn retrimmed_length_ignores_trailing_blanks_only() {
        let out = run(
            MiscFunction::RtrimmedLength,
            vec![strings(vec![Some("abc   "), Some("  abc"), Some("   ")])],
        )
        .unwrap();
        assert_eq!(numbers(&out), vec![Some(3), Some(5), Some(0)]);
    }

    #[test]
    fn soundex_matches_the_reference_examples() {
        let out = run(
            MiscFunction::Soundex,
            vec![strings(vec![
                Some("Robert"),
                Some("Rupert"),
                Some("Tymczak"),
                Some("Pfister"),
                Some("Honeyman"),
                Some(""),
            ])],
        )
        .unwrap();
        assert_eq!(
            text(&out),
            vec![
                Some("R163".to_string()),
                Some("R163".to_string()),
                // A vowel resets the previous code, so both C and Z count.
                Some("T522".to_string()),
                Some("P236".to_string()),
                Some("H555".to_string()),
                Some(String::new()),
            ]
        );
    }

    #[test]
    fn soundex_p123_keeps_the_second_letter_code() {
        let out = run(
            MiscFunction::SoundexP123,
            vec![strings(vec![Some("Pfister"), Some("Tymczak")])],
        )
        .unwrap();
        assert_eq!(
            text(&out),
            vec![Some("P123".to_string()), Some("T522".to_string())]
        );
    }

    #[test]
    fn parse_url_returns_the_seven_documented_keys() {
        let out = run(
            MiscFunction::ParseUrl,
            vec![strings(vec![Some(
                "https://user@example.com:8080/a/b?x=1&y=2#frag",
            )])],
        )
        .unwrap();
        let value = text(&out)[0].clone().expect("object");
        let parsed: serde_json::Value = serde_json::from_str(&value).expect("json");
        assert_eq!(parsed["scheme"], "https");
        assert_eq!(parsed["host"], "example.com");
        assert_eq!(parsed["port"], "8080");
        assert_eq!(parsed["path"], "/a/b");
        assert_eq!(parsed["query"], "x=1&y=2");
        assert_eq!(parsed["fragment"], "frag");
        assert_eq!(parsed["parameters"]["x"], "1");
        assert_eq!(parsed["parameters"]["y"], "2");
        for key in [
            "fragment",
            "host",
            "parameters",
            "path",
            "port",
            "query",
            "scheme",
        ] {
            assert!(parsed.get(key).is_some(), "missing {key} in {value}");
        }
    }

    #[test]
    fn parse_ip_reports_family_and_fields() {
        let out = run(
            MiscFunction::ParseIp,
            vec![strings(vec![
                Some("192.168.1.1"),
                Some("10.0.0.0/8"),
                Some("2001:db8::1"),
            ])],
        )
        .unwrap();
        let values = text(&out);
        let v4: serde_json::Value = serde_json::from_str(&values[0].clone().unwrap()).unwrap();
        assert_eq!(v4["family"], 4);
        assert_eq!(v4["ip_type"], "inet");
        assert_eq!(v4["ipv4"], 3232235777u32);
        assert_eq!(v4["ip_fields"][0], 3232235777u32);
        let cidr: serde_json::Value = serde_json::from_str(&values[1].clone().unwrap()).unwrap();
        assert_eq!(cidr["ip_type"], "cidr");
        assert_eq!(cidr["network_prefix_length"], 8);
        assert_eq!(cidr["ipv4_range_start"], 167772160u32);
        assert_eq!(cidr["ipv4_range_end"], 184549375u32);
        let v6: serde_json::Value = serde_json::from_str(&values[2].clone().unwrap()).unwrap();
        assert_eq!(v6["family"], 6);
        assert_eq!(v6["hex_ipv6"], "20010db8000000000000000000000001");
        assert!(
            run(
                MiscFunction::ParseIp,
                vec![strings(vec![Some("not-an-ip")])],
            )
            .is_err()
        );
    }

    #[test]
    fn nulls_propagate() {
        for function in [
            MiscFunction::Soundex,
            MiscFunction::ParseUrl,
            MiscFunction::ParseIp,
        ] {
            let out = run(function, vec![strings(vec![None])]).unwrap();
            assert_eq!(text(&out), vec![None], "{function:?}");
        }
        for function in [MiscFunction::EditDistance, MiscFunction::JaroWinkler] {
            let out = run(function, vec![strings(vec![None]), strings(vec![None])]).unwrap();
            let ColumnarValue::Array(array) = &out else {
                panic!("expected an array");
            };
            assert_eq!(array.null_count(), 1, "{function:?}");
        }
    }
}
