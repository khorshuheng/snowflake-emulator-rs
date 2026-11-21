//! Snowflake string functions implemented as scalar UDFs.
//!
//! Every function here is registered under an `sf_str_*` name and reached through
//! [`super::str_rewrite`]; nothing shadows a DataFusion builtin. `docs/string-functions.md`
//! explains the split: functions whose *call shape and semantics* fit
//! `name(args…)` live here, while operators (`||`), reserved words (`INSERT`) and
//! arity/planner problems are rewritten in the AST layer.
//!
//! Rules live in [`super::str_semantics`], not here — a UDF that re-derives an
//! index is a bug even if its index is right today.

use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{Array, ArrayRef, Int64Array, StringArray, StringViewArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::model::types::SnowflakeType;

use super::str_semantics;

/// Snowflake's limit on a single VARCHAR value (16 MiB).
const MAX_TEXT_BYTES: u64 = 16 * 1024 * 1024;

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StrFunction {
    Substr,
    Left,
    Right,
    Insert,
    Initcap,
    Concat,
    Ascii,
    Unicode,
    Chr,
    Space,
}

impl StrFunction {
    pub fn name(self) -> &'static str {
        match self {
            Self::Substr => "sf_str_substr",
            Self::Left => "sf_str_left",
            Self::Right => "sf_str_right",
            Self::Insert => "sf_str_insert",
            Self::Initcap => "sf_str_initcap",
            Self::Concat => "sf_str_concat",
            Self::Ascii => "sf_str_ascii",
            Self::Unicode => "sf_str_unicode",
            Self::Chr => "sf_str_chr",
            Self::Space => "sf_str_space",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "sf_str_substr" => Self::Substr,
            "sf_str_left" => Self::Left,
            "sf_str_right" => Self::Right,
            "sf_str_insert" => Self::Insert,
            "sf_str_initcap" => Self::Initcap,
            "sf_str_concat" => Self::Concat,
            "sf_str_ascii" => Self::Ascii,
            "sf_str_unicode" => Self::Unicode,
            "sf_str_chr" => Self::Chr,
            "sf_str_space" => Self::Space,
            _ => return None,
        })
    }

    /// `(function, minimum arguments, maximum arguments)`.
    fn arity(self) -> (usize, Option<usize>) {
        match self {
            Self::Substr => (2, Some(3)),
            Self::Left | Self::Right => (2, Some(2)),
            Self::Insert => (4, Some(4)),
            Self::Initcap => (1, Some(2)),
            Self::Concat => (1, None),
            Self::Ascii | Self::Unicode | Self::Chr | Self::Space => (1, Some(1)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StrUdf {
    pub function: StrFunction,
}

impl ScalarUDFImpl for StrUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function {
            // SPACE returns blanks, not a number: it only *takes* an integer.
            StrFunction::Ascii | StrFunction::Unicode => DataType::Int64,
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
            StrFunction::Substr => {
                let values = text_column(&arrays[0])?;
                let starts = int_column(&arrays[1])?;
                let lengths = match arrays.get(2) {
                    Some(array) => Some(int_column(array)?),
                    None => None,
                };
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let Some(value) = values.value(row) else {
                        output.push(None);
                        continue;
                    };
                    let Some(start) = starts.value(row) else {
                        output.push(None);
                        continue;
                    };
                    let count = str_semantics::char_count(value);
                    let length = match &lengths {
                        Some(lengths) => match lengths.value(row) {
                            Some(length) => Some(length),
                            None => {
                                output.push(None);
                                continue;
                            }
                        },
                        None => None,
                    };
                    let (begin, end) = str_semantics::substr_range(start, length, count);
                    output.push(Some(
                        str_semantics::slice_chars(value, begin as i64, end as i64).to_string(),
                    ));
                }
                text_output(output, &arrays[0])
            }
            StrFunction::Left | StrFunction::Right => {
                let values = text_column(&arrays[0])?;
                let counts = int_column(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(match (values.value(row), counts.value(row)) {
                        (Some(value), Some(count)) => Some(
                            match self.function {
                                StrFunction::Left => str_semantics::left_chars(value, count),
                                _ => str_semantics::right_chars(value, count),
                            }
                            .to_string(),
                        ),
                        _ => None,
                    });
                }
                text_output(output, &arrays[0])
            }
            StrFunction::Insert => {
                let bases = text_column(&arrays[0])?;
                let positions = int_column(&arrays[1])?;
                let counts = int_column(&arrays[2])?;
                let inserts = text_column(&arrays[3])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(
                        match (
                            bases.value(row),
                            positions.value(row),
                            counts.value(row),
                            inserts.value(row),
                        ) {
                            (Some(base), Some(position), Some(count), Some(insert)) => Some(
                                str_semantics::insert_replace(base, position, count, insert)
                                    .map_err(DataFusionError::Execution)?,
                            ),
                            _ => None,
                        },
                    );
                }
                text_output(output, &arrays[0])
            }
            StrFunction::Initcap => {
                let values = text_column(&arrays[0])?;
                let delimiters = match arrays.get(1) {
                    Some(array) => Some(text_column(array)?),
                    None => None,
                };
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let delimiters = match &delimiters {
                        Some(column) => match column.value(row) {
                            Some(delimiters) => Some(delimiters),
                            None => {
                                output.push(None);
                                continue;
                            }
                        },
                        None => None,
                    };
                    output.push(values.value(row).map(|value| initcap(value, delimiters)));
                }
                text_output(output, &arrays[0])
            }
            StrFunction::Concat => {
                let columns = arrays.iter().map(text_column).collect::<Result<Vec<_>>>()?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    // Snowflake: if any argument is NULL, the result is NULL.
                    let mut parts = Vec::with_capacity(columns.len());
                    let mut null = false;
                    for column in &columns {
                        match column.value(row) {
                            Some(value) => parts.push(value),
                            None => {
                                null = true;
                                break;
                            }
                        }
                    }
                    output.push((!null).then(|| parts.concat()));
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
            StrFunction::Ascii | StrFunction::Unicode => {
                let values = text_column(&arrays[0])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    // Both functions return the code point of the first character
                    // and `0` for an empty string (`functions/ascii`,
                    // `functions/unicode`). The docs only state the ASCII result
                    // for ASCII input; see docs/string-functions.md §12.
                    output.push(
                        values
                            .value(row)
                            .map(|value| value.chars().next().map_or(0, |c| c as i64)),
                    );
                }
                Ok(ColumnarValue::Array(Arc::new(Int64Array::from(output))))
            }
            StrFunction::Chr => {
                let codes = int_column(&arrays[0])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(match codes.value(row) {
                        Some(code) => {
                            let scalar = u32::try_from(code).ok().and_then(char::from_u32);
                            match scalar {
                                Some(character) => Some(character.to_string()),
                                None => {
                                    return Err(DataFusionError::Execution(format!(
                                        "CHR argument {code} is not a valid Unicode code point"
                                    )));
                                }
                            }
                        }
                        None => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
            StrFunction::Space => {
                let counts = int_column(&arrays[0])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(match counts.value(row) {
                        Some(count) if count < 0 => {
                            return Err(DataFusionError::Execution(format!(
                                "SPACE argument {count} must not be negative"
                            )));
                        }
                        Some(count) => {
                            // Snowflake caps a VARCHAR value at 16 MiB; without
                            // a guard `SPACE(2000000000)` asks for 2 GB.
                            if count as u64 > MAX_TEXT_BYTES {
                                return Err(DataFusionError::Execution(format!(
                                    "SPACE result of {count} bytes exceeds the {MAX_TEXT_BYTES}-byte limit"
                                )));
                            }
                            Some(" ".repeat(count as usize))
                        }
                        None => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
        }
    }
}

/// Snowflake's default `INITCAP` separators, verbatim from `functions/initcap`:
/// whitespace plus this punctuation set. An explicit argument replaces the whole
/// set; an empty argument disables every delimiter, including whitespace.
const INITCAP_DELIMITERS: &str = "!?@\"^#$&~_,.:;+-*%/|\\[](){}<>";

fn initcap(value: &str, delimiters: Option<&str>) -> String {
    let is_delimiter = |character: char| match delimiters {
        Some(delimiters) => delimiters.contains(character),
        None => character.is_whitespace() || INITCAP_DELIMITERS.contains(character),
    };
    let mut output = String::with_capacity(value.len());
    let mut at_word_start = true;
    for character in value.chars() {
        if is_delimiter(character) {
            output.push(character);
            at_word_start = true;
            continue;
        }
        if at_word_start {
            output.extend(character.to_uppercase());
            at_word_start = false;
        } else {
            output.extend(character.to_lowercase());
        }
    }
    output
}

/// Per-row borrowed view over the logical string types.
///
/// Borrowing matters: a `SUBSTR` over a 1M-row column would otherwise copy every
/// value into a fresh `String` before slicing it.
enum TextColumn<'a> {
    Utf8(&'a StringArray),
    Large(&'a datafusion::arrow::array::LargeStringArray),
    View(&'a StringViewArray),
    Null,
}

impl TextColumn<'_> {
    fn value(&self, row: usize) -> Option<&str> {
        match self {
            Self::Utf8(array) => (!array.is_null(row)).then(|| array.value(row)),
            Self::Large(array) => (!array.is_null(row)).then(|| array.value(row)),
            Self::View(array) => (!array.is_null(row)).then(|| array.value(row)),
            Self::Null => None,
        }
    }
}

fn text_column(array: &ArrayRef) -> Result<TextColumn<'_>> {
    Ok(match array.data_type() {
        // A bare NULL literal is typed `Null`; every row is NULL, which is what
        // Snowflake does for any nullable argument.
        DataType::Null => TextColumn::Null,
        DataType::Utf8 => TextColumn::Utf8(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| type_error(array))?,
        ),
        DataType::LargeUtf8 => TextColumn::Large(
            array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::LargeStringArray>()
                .ok_or_else(|| type_error(array))?,
        ),
        DataType::Utf8View => TextColumn::View(
            array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| type_error(array))?,
        ),
        _ => return Err(type_error(array)),
    })
}

/// Keep the input string flavour (`Utf8`/`LargeUtf8`) so a projection does not
/// silently change wire types just because a string function touched it.
fn text_output(values: Vec<Option<String>>, source: &ArrayRef) -> Result<ColumnarValue> {
    if *source.data_type() == DataType::LargeUtf8 {
        let array: datafusion::arrow::array::LargeStringArray = values.into();
        return Ok(ColumnarValue::Array(Arc::new(array)));
    }
    Ok(ColumnarValue::Array(Arc::new(StringArray::from(values))))
}

/// Per-row integer view: integer types only, so `SUBSTR(s, 1.9)` is an error
/// rather than a silent truncation.
struct IntColumn {
    values: Vec<Option<i64>>,
}

impl IntColumn {
    fn value(&self, row: usize) -> Option<i64> {
        self.values.get(row).copied().flatten()
    }
}

fn int_column(array: &ArrayRef) -> Result<IntColumn> {
    macro_rules! collect {
        ($array_type:ty) => {{
            let array = array
                .as_any()
                .downcast_ref::<$array_type>()
                .ok_or_else(|| type_error(array))?;
            (0..array.len())
                .map(|row| (!array.is_null(row)).then(|| array.value(row) as i64))
                .collect()
        }};
    }
    let values = match array.data_type() {
        DataType::Null => vec![None; array.len()],
        DataType::Int64 => collect!(datafusion::arrow::array::Int64Array),
        DataType::Int32 => collect!(datafusion::arrow::array::Int32Array),
        DataType::Int16 => collect!(datafusion::arrow::array::Int16Array),
        DataType::Int8 => collect!(datafusion::arrow::array::Int8Array),
        DataType::UInt64 => {
            // A u64 above i64::MAX would wrap into a negative position and
            // silently produce a different slice, so reject it instead.
            let array = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::UInt64Array>()
                .ok_or_else(|| type_error(array))?;
            return (0..array.len())
                .map(|row| {
                    if array.is_null(row) {
                        Ok(None)
                    } else {
                        i64::try_from(array.value(row)).map(Some).map_err(|_| {
                            DataFusionError::Execution(format!(
                                "integer argument {} is out of range",
                                array.value(row)
                            ))
                        })
                    }
                })
                .collect::<Result<Vec<_>>>()
                .map(|values| IntColumn { values });
        }
        DataType::UInt32 => collect!(datafusion::arrow::array::UInt32Array),
        DataType::UInt16 => collect!(datafusion::arrow::array::UInt16Array),
        DataType::UInt8 => collect!(datafusion::arrow::array::UInt8Array),
        _ => return Err(type_error(array)),
    };
    Ok(IntColumn { values })
}

fn type_error(array: &ArrayRef) -> DataFusionError {
    DataFusionError::Execution(format!(
        "string function requires a VARCHAR or integer argument, got {}",
        array.data_type()
    ))
}

pub fn udfs() -> Vec<ScalarUDF> {
    [
        StrFunction::Substr,
        StrFunction::Left,
        StrFunction::Right,
        StrFunction::Insert,
        StrFunction::Initcap,
        StrFunction::Concat,
        StrFunction::Ascii,
        StrFunction::Unicode,
        StrFunction::Chr,
        StrFunction::Space,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(StrUdf { function }))
    .collect()
}

/// Snowflake type of a string function's result, used for result metadata
/// (`cursor.description` / `charLength`) instead of falling back to Arrow.
pub fn function_type(name: &str) -> Option<SnowflakeType> {
    match StrFunction::from_name(name)? {
        // Only the code-point functions return a number. SPACE takes a number
        // and returns blanks; declaring it FIXED while returning Utf8 makes the
        // wire metadata lie about the payload (see `service/encoding.rs`).
        StrFunction::Ascii | StrFunction::Unicode => Some(SnowflakeType::Integer),
        _ => Some(SnowflakeType::Text { length: None }),
    }
}

pub fn function_expr(
    name: &str,
    args: Vec<datafusion::sql::sqlparser::ast::Expr>,
) -> datafusion::sql::sqlparser::ast::Expr {
    use datafusion::sql::sqlparser::ast::{
        Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident,
        ObjectName,
    };
    datafusion::sql::sqlparser::ast::Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)))
                .collect(),
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::logical_expr::ScalarFunctionArgs;

    use super::*;

    fn strings(values: Vec<Option<&str>>) -> Arc<dyn Array> {
        Arc::new(StringArray::from(values))
    }

    fn ints(values: Vec<Option<i64>>) -> Arc<dyn Array> {
        Arc::new(Int64Array::from(values))
    }

    fn run(function: StrFunction, args: Vec<Arc<dyn Array>>) -> Result<ColumnarValue> {
        let number_rows = args.first().map_or(1, |array| array.len());
        let arg_fields = args
            .iter()
            .map(|array| Arc::new(Field::new("arg", array.data_type().clone(), true)))
            .collect();
        StrUdf { function }.invoke_with_args(ScalarFunctionArgs {
            number_rows,
            arg_fields,
            args: args.into_iter().map(ColumnarValue::Array).collect(),
            return_field: Arc::new(Field::new("out", DataType::Utf8, true)),
            config_options: Arc::new(datafusion::common::config::ConfigOptions::default()),
        })
    }

    fn text(value: ColumnarValue) -> Vec<Option<String>> {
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

    fn numbers(value: ColumnarValue) -> Vec<Option<i64>> {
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

    #[test]
    fn substr_uses_snowflake_indexing() {
        let out = run(
            StrFunction::Substr,
            vec![
                strings(vec![Some("abcdef")]),
                ints(vec![Some(-2)]),
                ints(vec![Some(3)]),
            ],
        )
        .unwrap();
        assert_eq!(text(out), vec![Some("ef".to_string())]);
    }

    #[test]
    fn substr_negative_length_is_empty() {
        let out = run(
            StrFunction::Substr,
            vec![
                strings(vec![Some("abcdef")]),
                ints(vec![Some(1)]),
                ints(vec![Some(-1)]),
            ],
        )
        .unwrap();
        assert_eq!(text(out), vec![Some(String::new())]);
    }

    #[test]
    fn substr_propagates_null_arguments() {
        let out = run(
            StrFunction::Substr,
            vec![
                strings(vec![Some("abcdef"), None]),
                ints(vec![Some(1), Some(1)]),
            ],
        )
        .unwrap();
        assert_eq!(text(out), vec![Some("abcdef".to_string()), None]);
    }

    #[test]
    fn left_and_right_reject_negative_lengths() {
        let left = run(
            StrFunction::Left,
            vec![strings(vec![Some("abcde")]), ints(vec![Some(-2)])],
        )
        .unwrap();
        assert_eq!(text(left), vec![Some(String::new())]);
        let right = run(
            StrFunction::Right,
            vec![strings(vec![Some("abcde")]), ints(vec![Some(-2)])],
        )
        .unwrap();
        assert_eq!(text(right), vec![Some(String::new())]);
    }

    #[test]
    fn concat_poisons_on_null_like_snowflake() {
        let out = run(
            StrFunction::Concat,
            vec![
                strings(vec![Some("a"), Some("a")]),
                strings(vec![None, Some("b")]),
                strings(vec![Some("c"), Some("c")]),
            ],
        )
        .unwrap();
        assert_eq!(
            text(out),
            vec![None, Some("abc".to_string())],
            "DataFusion's concat skips NULLs; Snowflake returns NULL"
        );
    }

    #[test]
    fn initcap_uses_snowflake_delimiters() {
        let out = run(
            StrFunction::Initcap,
            vec![strings(vec![
                Some("hello world"),
                Some("o'neil"),
                Some("a&b"),
                Some("a-b"),
                Some("hELLo  wORLD"),
            ])],
        )
        .unwrap();
        assert_eq!(
            text(out),
            vec![
                Some("Hello World".to_string()),
                // An apostrophe is not in Snowflake's separator set.
                Some("O'neil".to_string()),
                // '&' is, so it starts a new word.
                Some("A&B".to_string()),
                Some("A-B".to_string()),
                Some("Hello  World".to_string()),
            ]
        );
    }

    #[test]
    fn initcap_empty_delimiters_disable_word_breaks() {
        let out = run(
            StrFunction::Initcap,
            vec![strings(vec![Some("hello world")]), strings(vec![Some("")])],
        )
        .unwrap();
        assert_eq!(text(out), vec![Some("Hello world".to_string())]);
    }

    #[test]
    fn ascii_and_unicode_return_code_points() {
        let ascii = run(
            StrFunction::Ascii,
            vec![strings(vec![Some("A"), Some("é"), Some("")])],
        )
        .unwrap();
        assert_eq!(numbers(ascii), vec![Some(65), Some(233), Some(0)]);
        let unicode = run(
            StrFunction::Unicode,
            vec![strings(vec![Some("A"), Some("é"), Some("")])],
        )
        .unwrap();
        assert_eq!(numbers(unicode), vec![Some(65), Some(233), Some(0)]);
    }

    #[test]
    fn chr_round_trips_and_rejects_invalid_code_points() {
        let out = run(StrFunction::Chr, vec![ints(vec![Some(233)])]).unwrap();
        assert_eq!(text(out), vec![Some("é".to_string())]);
        assert!(run(StrFunction::Chr, vec![ints(vec![Some(-1)])]).is_err());
        assert!(run(StrFunction::Chr, vec![ints(vec![Some(0x110000)])]).is_err());
    }

    #[test]
    fn space_rejects_negative_counts() {
        let out = run(StrFunction::Space, vec![ints(vec![Some(3)])]).unwrap();
        assert_eq!(text(out), vec![Some("   ".to_string())]);
        assert!(run(StrFunction::Space, vec![ints(vec![Some(-1)])]).is_err());
    }

    #[test]
    fn insert_reports_out_of_range_positions() {
        let out = run(
            StrFunction::Insert,
            vec![
                strings(vec![Some("abcdef")]),
                ints(vec![Some(2)]),
                ints(vec![Some(3)]),
                strings(vec![Some("XY")]),
            ],
        )
        .unwrap();
        assert_eq!(text(out), vec![Some("aXYef".to_string())]);
        assert!(
            run(
                StrFunction::Insert,
                vec![
                    strings(vec![Some("abcdef")]),
                    ints(vec![Some(0)]),
                    ints(vec![Some(0)]),
                    strings(vec![Some("XY")]),
                ],
            )
            .is_err()
        );
    }

    #[test]
    fn arity_is_validated() {
        assert!(run(StrFunction::Left, vec![strings(vec![Some("a")])]).is_err());
        assert!(run(StrFunction::Concat, vec![]).is_err());
    }
}
