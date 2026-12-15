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

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float32Array, Float64Array, Int64Array,
    StringArray, StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::model::types::SnowflakeType;

use super::str_semantics;

/// Snowflake's limit on a single VARCHAR value (16 MiB).
pub(crate) const MAX_TEXT_BYTES: u64 = 16 * 1024 * 1024;

/// The argument values as arrays at the row count the caller asked for.
///
/// `ColumnarValue::values_to_arrays` takes its length from the *array*
/// arguments and answers a **one-element** array when every argument is a
/// scalar, while `ScalarFunctionArgs::number_rows` is the batch size. Every arm
/// below loops to `number_rows`, so a scalar argument in a batch of more than
/// one row read past the end of that array: `MERGE … WHEN MATCHED THEN UPDATE
/// SET s = 'literal'` length-guards the value with `sf_str_check_length`, and
/// matching two rows panicked inside Arrow's `StringArray::value` instead of
/// answering. A scalar argument means the same value on every row, which is what
/// materialising it at the row count says; a one-row batch is unchanged, and so
/// is the `Scalar` a caller gets back when every argument was a scalar.
pub(crate) fn argument_arrays(args: &ScalarFunctionArgs) -> Result<Vec<ArrayRef>> {
    let number_rows = args.number_rows;
    args.args
        .iter()
        .map(|argument| match argument {
            ColumnarValue::Scalar(value) => value.to_array_of_size(number_rows),
            ColumnarValue::Array(array) => Ok(Arc::clone(array)),
        })
        .collect()
}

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
    Position,
    Rlike,
    Like,
    ILike,
    RegexpCount,
    RegexpInstr,
    RegexpSubstr,
    RegexpSubstrAll,
    RegexpReplace,
    Split,
    SplitPart,
    Strtok,
    StrtokToArray,
    ArrayToString,
    /// Internal: validates a `VARCHAR(n)` write and passes the value through.
    CheckLength,
    /// Internal: the `TRY_CAST` spelling of [`StrFunction::CheckLength`], which
    /// answers NULL instead of raising when the value is too long.
    TryCheckLength,
    /// Internal: validates a `BINARY(n)` cast target and passes the value
    /// through, raising Snowflake's overlong-binary error.
    CheckBinaryLength,
    /// Internal: `CAST(x AS VARCHAR)`, which renders a FLOAT the way Snowflake
    /// prints doubles rather than the way Arrow does.
    CastText,
    ToChar,
    ToBinary,
    TryToBinary,
    /// Internal: raises for a collation specification this emulator cannot honour.
    CollateUnsupported,
    Repeat,
    /// Internal: coerces an integer-valued argument to the `Int64` that
    /// DataFusion's builtins expect.
    IntArg,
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
            Self::Position => "sf_str_position",
            Self::Rlike => "sf_str_rlike",
            Self::Like => "sf_str_like",
            Self::ILike => "sf_str_ilike",
            Self::RegexpCount => "sf_str_regexp_count",
            Self::RegexpInstr => "sf_str_regexp_instr",
            Self::RegexpSubstr => "sf_str_regexp_substr",
            Self::RegexpSubstrAll => "sf_str_regexp_substr_all",
            Self::RegexpReplace => "sf_str_regexp_replace",
            Self::Split => "sf_str_split",
            Self::SplitPart => "sf_str_split_part",
            Self::Strtok => "sf_str_strtok",
            Self::StrtokToArray => "sf_str_strtok_to_array",
            Self::ArrayToString => "sf_str_array_to_string",
            Self::CheckLength => "sf_str_check_length",
            Self::TryCheckLength => "sf_str_try_check_length",
            Self::CheckBinaryLength => "sf_str_check_binary_length",
            Self::CastText => "sf_str_cast_text",
            Self::ToChar => "sf_str_to_char",
            Self::ToBinary => "sf_str_to_binary",
            Self::TryToBinary => "sf_str_try_to_binary",
            Self::CollateUnsupported => "sf_str_collate_unsupported",
            Self::Repeat => "sf_str_repeat",
            Self::IntArg => "sf_str_int_arg",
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
            "sf_str_position" => Self::Position,
            "sf_str_rlike" => Self::Rlike,
            "sf_str_like" => Self::Like,
            "sf_str_ilike" => Self::ILike,
            "sf_str_regexp_count" => Self::RegexpCount,
            "sf_str_regexp_instr" => Self::RegexpInstr,
            "sf_str_regexp_substr" => Self::RegexpSubstr,
            "sf_str_regexp_substr_all" => Self::RegexpSubstrAll,
            "sf_str_regexp_replace" => Self::RegexpReplace,
            "sf_str_split" => Self::Split,
            "sf_str_split_part" => Self::SplitPart,
            "sf_str_strtok" => Self::Strtok,
            "sf_str_strtok_to_array" => Self::StrtokToArray,
            "sf_str_array_to_string" => Self::ArrayToString,
            "sf_str_check_length" => Self::CheckLength,
            "sf_str_try_check_length" => Self::TryCheckLength,
            "sf_str_check_binary_length" => Self::CheckBinaryLength,
            "sf_str_cast_text" => Self::CastText,
            "sf_str_to_char" => Self::ToChar,
            "sf_str_to_binary" => Self::ToBinary,
            "sf_str_try_to_binary" => Self::TryToBinary,
            "sf_str_collate_unsupported" => Self::CollateUnsupported,
            "sf_str_repeat" => Self::Repeat,
            "sf_str_int_arg" => Self::IntArg,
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
            Self::Position => (2, Some(3)),
            // subject, pattern[, parameters] / [, escape]
            Self::Rlike | Self::Like | Self::ILike => (2, Some(3)),
            // subject, pattern[, position[, parameters]]
            Self::RegexpCount => (2, Some(4)),
            // subject, pattern[, position[, occurrence[, option[, parameters[, group_num]]]]]
            Self::RegexpInstr => (2, Some(7)),
            // subject, pattern[, position[, occurrence[, parameters[, group_num]]]]
            Self::RegexpSubstr | Self::RegexpSubstrAll => (2, Some(6)),
            // subject, pattern[, replacement[, position[, occurrence[, parameters]]]]
            Self::RegexpReplace => (2, Some(6)),
            // string, separator
            Self::Split | Self::SplitPart => (2, Some(3)),
            // string[, delimiter[, partNumber]]
            Self::Strtok => (1, Some(3)),
            // string[, delimiter]
            Self::StrtokToArray => (1, Some(2)),
            // array, separator
            Self::ArrayToString => (2, Some(2)),
            // value, declared length
            Self::CheckLength | Self::TryCheckLength => (2, Some(2)),
            Self::CheckBinaryLength => (2, Some(2)),
            Self::CastText => (1, Some(1)),
            // value[, format]
            Self::ToChar => (1, Some(2)),
            // value[, format]
            Self::ToBinary => (1, Some(2)),
            Self::TryToBinary => (1, Some(2)),
            Self::CollateUnsupported => (2, Some(2)),
            Self::Repeat => (2, Some(2)),
            Self::IntArg => (1, Some(1)),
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
            StrFunction::Ascii | StrFunction::Unicode | StrFunction::Position => DataType::Int64,
            StrFunction::RegexpCount | StrFunction::RegexpInstr => DataType::Int64,
            StrFunction::IntArg => DataType::Int64,
            StrFunction::Rlike | StrFunction::Like | StrFunction::ILike => DataType::Boolean,
            // ARRAY is stored as canonical JSON text everywhere in this emulator.
            StrFunction::RegexpSubstrAll | StrFunction::Split | StrFunction::StrtokToArray => {
                DataType::Utf8
            }
            StrFunction::ToBinary | StrFunction::TryToBinary | StrFunction::CheckBinaryLength => {
                DataType::Binary
            }
            // `CAST(x AS VARCHAR)`: text for every input, but a FLOAT renders with
            // Snowflake's double format rather than Arrow's.
            StrFunction::CastText => DataType::Utf8,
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
        let arrays = argument_arrays(&args)?;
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
                            (Some(base), Some(position), Some(count), Some(insert)) => {
                                Some(str_semantics::insert_replace(base, position, count, insert))
                            }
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
                // `||` and CONCAT cast their arguments to text, so
                // `'DEPT-' || 1` is 'DEPT-1'. Only the text flavours are accepted
                // as-is; anything else (numbers, decimals, booleans, dates,
                // variants) is cast to its Snowflake text form.
                let casted = arrays
                    .iter()
                    .map(concat_text_argument)
                    .collect::<Result<Vec<_>>>()?;
                let columns = casted.iter().map(text_column).collect::<Result<Vec<_>>>()?;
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
                    // `ASCII` returns the first *byte*'s code (`ASCII('é')` is
                    // 195, the first byte of its UTF-8 encoding), `UNICODE` the
                    // first character's code point (233). Both are 0 for an
                    // empty string. Probed on a live account.
                    let ascii = self.function == StrFunction::Ascii;
                    output.push(values.value(row).map(|value| {
                        if ascii {
                            value.as_bytes().first().copied().map_or(0, i64::from)
                        } else {
                            value.chars().next().map_or(0, |c| c as i64)
                        }
                    }));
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
            StrFunction::Position => {
                let needles = text_column(&arrays[0])?;
                let haystacks = text_column(&arrays[1])?;
                let starts = opt_int_column(&arrays, 2)?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    // An omitted `start` is 1; a NULL one makes the row NULL.
                    let start = optional_value(&starts, row).unwrap_or(Some(1));
                    output.push(match (needles.value(row), haystacks.value(row), start) {
                        (Some(needle), Some(haystack), Some(start)) => Some(
                            str_semantics::position_of(haystack, needle, start)
                                .map_err(DataFusionError::Execution)?,
                        ),
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(Int64Array::from(output))))
            }
            StrFunction::Like | StrFunction::ILike => {
                let values = text_column(&arrays[0])?;
                let patterns = text_column(&arrays[1])?;
                let escapes = opt_text_column(&arrays, 2)?;
                let ignore_case = self.function == StrFunction::ILike;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let escape = match optional_value(&escapes, row) {
                        Some(None) => {
                            output.push(None);
                            continue;
                        }
                        Some(Some(escape)) => parse_escape(escape)?,
                        None => None,
                    };
                    output.push(match (values.value(row), patterns.value(row)) {
                        (Some(value), Some(pattern)) => Some(str_semantics::like_match(
                            value,
                            pattern,
                            escape,
                            ignore_case,
                        )),
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(output))))
            }
            StrFunction::Rlike => super::str_regexp::rlike(&arrays, length),
            StrFunction::RegexpCount => super::str_regexp::regexp_count(&arrays, length),
            StrFunction::RegexpInstr => super::str_regexp::regexp_instr(&arrays, length),
            StrFunction::RegexpSubstr | StrFunction::RegexpSubstrAll => {
                super::str_regexp::regexp_substr(
                    &arrays,
                    length,
                    self.function == StrFunction::RegexpSubstrAll,
                )
            }
            StrFunction::RegexpReplace => super::str_regexp::regexp_replace(&arrays, length),
            StrFunction::Split | StrFunction::StrtokToArray => super::str_split::split_tokens(
                &arrays,
                length,
                self.function == StrFunction::StrtokToArray,
            ),
            StrFunction::SplitPart => super::str_split::split_part(&arrays, length),
            StrFunction::Strtok => super::str_split::strtok(&arrays, length),
            StrFunction::ToChar => {
                // Dispatch on the runtime type: STRING/VARIANT pass through,
                // BOOLEAN renders true/false, numbers use the (documented
                // subset) format model, and date/time types share the TIMESTAMP
                // formatter with `SF_TZ_TO_CHAR`.
                let value = &arrays[0];
                let formats = opt_text_column(&arrays, 1)?;
                let mut output = Vec::with_capacity(length);
                match value.data_type() {
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                        let values = text_column(value)?;
                        for row in 0..length {
                            output.push(values.value(row).map(str::to_string));
                        }
                    }
                    DataType::Boolean => {
                        let values = value
                            .as_any()
                            .downcast_ref::<BooleanArray>()
                            .ok_or_else(|| type_error(value))?;
                        for row in 0..length {
                            output.push((!values.is_null(row)).then(|| {
                                if values.value(row) { "true" } else { "false" }.to_string()
                            }));
                        }
                    }
                    // Temporal values render through the date/time layer's
                    // format model: the argument is a Snowflake picture
                    // (`YYYY-MM-DD HH24:MI:SS.FF3`), not a chrono format string.
                    DataType::Date32 => {
                        let values = value
                            .as_any()
                            .downcast_ref::<datafusion::arrow::array::Date32Array>()
                            .ok_or_else(|| type_error(value))?;
                        for row in 0..length {
                            let format = optional_value(&formats, row).unwrap_or(None);
                            output.push(if values.is_null(row) {
                                None
                            } else {
                                let days = i64::from(values.value(row));
                                let date = chrono::DateTime::from_timestamp(days * 86_400, 0)
                                    .map(|instant| instant.date_naive())
                                    .unwrap_or_default();
                                Some(temporal_text(
                                    Some(date),
                                    None,
                                    None,
                                    format,
                                    super::dt_format::DATE_OUTPUT_FORMAT,
                                )?)
                            });
                        }
                    }
                    DataType::Time32(_) | DataType::Time64(_) => {
                        let nanos = time_nanos_column(value)?;
                        for (row, nanos) in nanos.iter().enumerate().take(length) {
                            let format = optional_value(&formats, row).unwrap_or(None);
                            output.push(match nanos {
                                None => None,
                                Some(nanos) => {
                                    let time =
                                        chrono::NaiveTime::from_num_seconds_from_midnight_opt(
                                            u32::try_from(nanos.div_euclid(1_000_000_000))
                                                .unwrap_or(0),
                                            u32::try_from(nanos.rem_euclid(1_000_000_000))
                                                .unwrap_or(0),
                                        )
                                        .unwrap_or_default();
                                    Some(temporal_text(
                                        None,
                                        Some(time),
                                        None,
                                        format,
                                        super::dt_format::TIME_OUTPUT_FORMAT,
                                    )?)
                                }
                            });
                        }
                    }
                    DataType::Timestamp(_, _) => {
                        let values = timestamp_micros_column(value)?;
                        for (row, micros) in values.iter().enumerate().take(length) {
                            let format = optional_value(&formats, row).unwrap_or(None);
                            output.push(match micros {
                                None => None,
                                Some(micros) => {
                                    let instant = chrono::DateTime::from_timestamp(
                                        micros.div_euclid(1_000_000),
                                        (micros.rem_euclid(1_000_000) * 1_000) as u32,
                                    )
                                    .unwrap_or_default();
                                    Some(temporal_text(
                                        Some(instant.date_naive()),
                                        Some(instant.time()),
                                        None,
                                        format,
                                        super::dt_format::TIMESTAMP_NTZ_OUTPUT_FORMAT,
                                    )?)
                                }
                            });
                        }
                    }
                    // `binary_expr`: the format names an encoding of the bytes,
                    // not a picture. `HEX` is the documented default, and it is
                    // the constant rather than the session's
                    // `BINARY_OUTPUT_FORMAT`, the same way the arms above use the
                    // documented date/time defaults.
                    DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                        let values = datafusion::arrow::compute::cast(value, &DataType::Binary)?;
                        let values = values
                            .as_any()
                            .downcast_ref::<datafusion::arrow::array::BinaryArray>()
                            .ok_or_else(|| type_error(value))?;
                        for row in 0..length {
                            if values.is_null(row) {
                                output.push(None);
                                continue;
                            }
                            let format = optional_value(&formats, row)
                                .unwrap_or(None)
                                .map(str::trim)
                                .filter(|format| !format.is_empty());
                            let encoding = match format {
                                Some(format) => {
                                    super::dt_format::BinaryOutput::parse_argument(format)
                                        .map_err(DataFusionError::Execution)?
                                }
                                None => super::dt_format::BinaryOutput::default(),
                            };
                            output.push(Some(encoding.encode(values.value(row))));
                        }
                    }
                    // Numbers render as their plain decimal text without a
                    // format, or through a numeric model: the text-minimal
                    // models (`TM`, `TM9`, `TME`) or the fixed-position picture
                    // parsed by `num_format::parse_output_mask`.
                    other if is_numeric(other) => {
                        let mut cached_mask: Option<(String, super::num_format::OutputMask)> = None;
                        if matches!(other, DataType::Float32 | DataType::Float64) {
                            for row in 0..length {
                                let format = optional_value(&formats, row).unwrap_or(None);
                                let Some(number) = double_value(value, row) else {
                                    output.push(None);
                                    continue;
                                };
                                let Some(format) = format.filter(|format| !format.is_empty())
                                else {
                                    output.push(Some(double_text(number)));
                                    continue;
                                };
                                if let Some(minimal) = super::num_format::TextMinimal::parse(format)
                                {
                                    output.push(Some(minimal.double(number)));
                                    continue;
                                }
                                if !cached_mask
                                    .as_ref()
                                    .is_some_and(|(cached, _)| cached == format)
                                {
                                    cached_mask = Some((
                                        format.to_string(),
                                        super::num_format::parse_output_mask(format)?,
                                    ));
                                }
                                let text = if matches!(other, DataType::Float32) {
                                    format!("{}", number as f32)
                                } else {
                                    format!("{number}")
                                };
                                let mask = &cached_mask.as_ref().expect("mask just cached").1;
                                output.push(Some(mask.render_text(&text)));
                            }
                        } else {
                            let values = numeric_text_column(value)?;
                            let decimal_scale = match other {
                                DataType::Decimal128(_, scale) => Some((*scale).max(0) as u32),
                                _ => None,
                            };
                            let decimals = decimal_scale
                                .and_then(|_| value.as_any().downcast_ref::<Decimal128Array>());
                            for row in 0..length {
                                let format = optional_value(&formats, row).unwrap_or(None);
                                let Some(text_value) =
                                    values.get(row).and_then(|value| value.as_deref())
                                else {
                                    output.push(None);
                                    continue;
                                };
                                let Some(format) = format.filter(|format| !format.is_empty())
                                else {
                                    output.push(Some(text_value.to_string()));
                                    continue;
                                };
                                if let Some(minimal) = super::num_format::TextMinimal::parse(format)
                                {
                                    output.push(match (decimals, decimal_scale) {
                                        (Some(decimals), Some(scale)) => (!decimals.is_null(row))
                                            .then(|| minimal.decimal(decimals.value(row), scale)),
                                        _ => double_value(value, row)
                                            .map(|number| minimal.double(number)),
                                    });
                                    continue;
                                }
                                if !cached_mask
                                    .as_ref()
                                    .is_some_and(|(cached, _)| cached == format)
                                {
                                    cached_mask = Some((
                                        format.to_string(),
                                        super::num_format::parse_output_mask(format)?,
                                    ));
                                }
                                let mask = &cached_mask.as_ref().expect("mask just cached").1;
                                output.push(Some(mask.render_text(text_value)));
                            }
                        }
                    }
                    other => {
                        return Err(DataFusionError::Execution(format!(
                            "TO_CHAR/TO_VARCHAR does not support {other} values yet"
                        )));
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
            StrFunction::ToBinary | StrFunction::TryToBinary => {
                // `CAST(b AS BINARY)` over an already-binary value is the
                // identity; the SQL type name itself has no Arrow planner
                // mapping, so it reaches this UDF through `cast_rewrite`.
                if matches!(
                    arrays[0].data_type(),
                    DataType::Binary | DataType::LargeBinary | DataType::BinaryView
                ) {
                    let values = datafusion::arrow::compute::cast(&arrays[0], &DataType::Binary)?;
                    return Ok(ColumnarValue::Array(values));
                }
                let values = text_column(&arrays[0])?;
                let formats = opt_text_column(&arrays, 1)?;
                let tolerated = self.function == StrFunction::TryToBinary;
                let mut output: Vec<Option<Vec<u8>>> = Vec::with_capacity(length);
                for row in 0..length {
                    let format = optional_value(&formats, row).unwrap_or(Some("HEX"));
                    let Some(value) = values.value(row) else {
                        output.push(None);
                        continue;
                    };
                    let Some(format) = format else {
                        output.push(None);
                        continue;
                    };
                    let decoded: std::result::Result<Vec<u8>, crate::error::EmulatorError> =
                        match format.to_ascii_uppercase().as_str() {
                            // `HEX` is Snowflake's default binary input format;
                            // whitespace is ignored and every decode failure
                            // reports Snowflake's illegal-hex message.
                            "HEX" => decode_hex(value),
                            "BASE64" => {
                                use base64::Engine as _;
                                let compact: String = value
                                    .chars()
                                    .filter(|character| !character.is_ascii_whitespace())
                                    .collect();
                                base64::engine::general_purpose::STANDARD
                                    .decode(compact.as_bytes())
                                    .map_err(|error| {
                                        crate::error::EmulatorError::Sql(format!(
                                            "invalid base64 input: {error}"
                                        ))
                                    })
                            }
                            "UTF-8" | "UTF8" => Ok(value.as_bytes().to_vec()),
                            other => Err(crate::error::EmulatorError::Sql(format!(
                                "'{other}' is not a supported binary format; expected HEX, BASE64 or UTF-8"
                            ))),
                        };
                    match decoded {
                        Ok(bytes) => output.push(Some(bytes)),
                        Err(error) if tolerated => {
                            let _ = error;
                            output.push(None);
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                let borrowed: Vec<Option<&[u8]>> =
                    output.iter().map(|value| value.as_deref()).collect();
                Ok(ColumnarValue::Array(Arc::new(
                    datafusion::arrow::array::BinaryArray::from(borrowed),
                )))
            }
            StrFunction::CastText => {
                let value = &arrays[0];
                match value.data_type() {
                    DataType::Float64 => {
                        let values = value
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .ok_or_else(|| type_error(value))?;
                        let output: Vec<Option<String>> = (0..length)
                            .map(|row| {
                                (!values.is_null(row)).then(|| double_text(values.value(row)))
                            })
                            .collect();
                        Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
                    }
                    DataType::Float32 => {
                        let values = value
                            .as_any()
                            .downcast_ref::<Float32Array>()
                            .ok_or_else(|| type_error(value))?;
                        let output: Vec<Option<String>> = (0..length)
                            .map(|row| {
                                (!values.is_null(row))
                                    .then(|| double_text(f64::from(values.value(row))))
                            })
                            .collect();
                        Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
                    }
                    // Everything else keeps Arrow's own cast, which is what the
                    // emulator answered before this function existed.
                    _ => Ok(ColumnarValue::Array(datafusion::arrow::compute::cast(
                        value,
                        &DataType::Utf8,
                    )?)),
                }
            }
            StrFunction::IntArg => {
                // `NUMBER(38,0)` reaches the planner as Decimal128(38,0);
                // DataFusion builtins such as LPAD/RPAD still require Int64.
                let converted = int64_argument(&arrays[0])?;
                Ok(ColumnarValue::Array(converted))
            }
            StrFunction::Repeat => {
                // DataFusion's `repeat` only guards `i32::MAX`; Snowflake caps a
                // VARCHAR at 16 MiB, so the limit is enforced before allocating.
                let values = text_column(&arrays[0])?;
                let counts = int_column(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let Some(value) = values.value(row) else {
                        output.push(None);
                        continue;
                    };
                    let Some(count) = counts.value(row) else {
                        output.push(None);
                        continue;
                    };
                    if count <= 0 {
                        output.push(Some(String::new()));
                        continue;
                    }
                    let bytes = value.len() as u64 * count as u64;
                    if bytes > MAX_TEXT_BYTES {
                        return Err(DataFusionError::Execution(format!(
                            "REPEAT result of {bytes} bytes exceeds the {MAX_TEXT_BYTES}-byte limit"
                        )));
                    }
                    output.push(Some(value.repeat(count as usize)));
                }
                text_output(output, &arrays[0])
            }
            StrFunction::CollateUnsupported => {
                // `COLLATE` is honoured for the binary/case-sensitive defaults;
                // anything else would change comparison results, so it fails
                // loudly instead of silently comparing byte-wise.
                let spec = text_column(&arrays[1])?;
                let spec = spec.value(0).unwrap_or("").to_string();
                Err(DataFusionError::Execution(format!(
                    "Collation specification '{spec}' is not supported by this emulator"
                )))
            }
            StrFunction::CheckLength | StrFunction::TryCheckLength => {
                // `INSERT` reaches the Delta provider without passing through
                // `catalog::write_batches`, so the declared `VARCHAR(n)` limit is
                // enforced here, on the value itself. The `TRY_CAST` guard keeps
                // the same length rule but answers NULL for the failing row.
                let values = text_column(&arrays[0])?;
                let limits = int_column(&arrays[1])?;
                let tolerant = self.function == StrFunction::TryCheckLength;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let Some(value) = values.value(row) else {
                        output.push(None);
                        continue;
                    };
                    if let Some(limit) = limits.value(row) {
                        let limit = limit.max(0) as usize;
                        if value.chars().count() > limit {
                            if tolerant {
                                output.push(None);
                                continue;
                            }
                            return Err(crate::error::EmulatorError::too_long_datafusion(
                                &truncate_for_message(value),
                            ));
                        }
                    }
                    output.push(Some(value.to_string()));
                }
                text_output(output, &arrays[0])
            }
            StrFunction::CheckBinaryLength => {
                let limits = int_column(&arrays[1])?;
                let cast = if matches!(arrays[0].data_type(), DataType::Null) {
                    None
                } else {
                    Some(datafusion::arrow::compute::cast(
                        &arrays[0],
                        &DataType::Binary,
                    )?)
                };
                let values = match &cast {
                    Some(values) => Some(
                        values
                            .as_any()
                            .downcast_ref::<datafusion::arrow::array::BinaryArray>()
                            .ok_or_else(|| type_error(&arrays[0]))?,
                    ),
                    None => None,
                };
                let mut output: Vec<Option<Vec<u8>>> = Vec::with_capacity(length);
                for row in 0..length {
                    let Some(bytes) =
                        values.and_then(|values| (!values.is_null(row)).then(|| values.value(row)))
                    else {
                        output.push(None);
                        continue;
                    };
                    if let Some(limit) = limits.value(row) {
                        let limit = limit.max(0) as usize;
                        if bytes.len() > limit {
                            return Err(
                                crate::error::EmulatorError::BinaryTooLong(limit as u64).into()
                            );
                        }
                    }
                    output.push(Some(bytes.to_vec()));
                }
                let borrowed: Vec<Option<&[u8]>> =
                    output.iter().map(|value| value.as_deref()).collect();
                Ok(ColumnarValue::Array(Arc::new(
                    datafusion::arrow::array::BinaryArray::from(borrowed),
                )))
            }
            StrFunction::ArrayToString => super::str_split::array_to_string(&arrays, length),
            StrFunction::Space => {
                let counts = int_column(&arrays[0])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(match counts.value(row) {
                        // A negative count is the empty string, not an error
                        // (live: `SPACE(-1)` is `''`).
                        Some(count) => {
                            let count = count.max(0);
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

/// Decode Snowflake's HEX format: whitespace between pairs is ignored and a
/// malformed/odd-length string is `100115`.
fn decode_hex(value: &str) -> std::result::Result<Vec<u8>, crate::error::EmulatorError> {
    let compact: String = value
        .chars()
        .filter(|character| !character.is_ascii_whitespace())
        .collect();
    hex::decode(compact)
        .map_err(|_| crate::error::EmulatorError::IllegalHexValue(value.to_string()))
}

/// Keep the offending value in the message bounded.
fn truncate_for_message(value: &str) -> String {
    const LIMIT: usize = 64;
    if value.chars().count() <= LIMIT {
        return value.to_string();
    }
    let prefix: String = value.chars().take(LIMIT).collect();
    format!("{prefix}…")
}

/// Canonical JSON text for an ARRAY value, which is how this emulator stores
/// `ARRAY` everywhere (see `docs/semi-structured-types.md`).
pub(crate) fn json_array(values: impl Iterator<Item = String>) -> Result<String> {
    let values = values
        .map(serde_json::Value::String)
        .collect::<Vec<serde_json::Value>>();
    let text = crate::model::json::canonical(&serde_json::Value::Array(values));
    if text.len() as u64 > MAX_TEXT_BYTES {
        return Err(DataFusionError::Execution(format!(
            "ARRAY result exceeds the {MAX_TEXT_BYTES}-byte limit"
        )));
    }
    Ok(text)
}

/// The `ESCAPE` character of a `LIKE`, which must be exactly one character.
fn parse_escape(text: &str) -> Result<Option<char>> {
    let mut characters = text.chars();
    match (characters.next(), characters.next()) {
        (None, _) => Ok(None),
        (Some(character), None) => Ok(Some(character)),
        _ => Err(DataFusionError::Execution(format!(
            "LIKE escape must be a single character, got '{text}'"
        ))),
    }
}

/// Per-row view of an optional argument column.
pub(crate) trait OptionalColumn {
    type Value;
    fn at(&self, row: usize) -> Option<Self::Value>;
}

impl OptionalColumn for IntColumn {
    type Value = i64;

    fn at(&self, row: usize) -> Option<i64> {
        self.value(row)
    }
}

impl<'a> OptionalColumn for TextColumn<'a> {
    type Value = &'a str;

    fn at(&self, row: usize) -> Option<&'a str> {
        self.value(row)
    }
}

/// `Some(value)` when the argument was supplied (value may be NULL), `None` when
/// the call omitted it.
pub(crate) fn optional_value<T: OptionalColumn>(
    column: &Option<T>,
    row: usize,
) -> Option<Option<T::Value>> {
    column.as_ref().map(|column| column.at(row))
}

pub(crate) fn opt_int_column(arrays: &[ArrayRef], index: usize) -> Result<Option<IntColumn>> {
    match arrays.get(index) {
        Some(array) => Ok(Some(int_column(array)?)),
        None => Ok(None),
    }
}

pub(crate) fn opt_text_column<'a>(
    arrays: &'a [ArrayRef],
    index: usize,
) -> Result<Option<TextColumn<'a>>> {
    match arrays.get(index) {
        Some(array) => Ok(Some(text_column(array)?)),
        None => Ok(None),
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

fn is_numeric(data_type: &DataType) -> bool {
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
            | DataType::Decimal256(_, _)
    )
}

/// Render any scalar as text: the form `FORMAT_STRING_TEMPLATE` and `TO_CHAR`
/// need, since Snowflake formats whatever type the argument has.
pub(crate) fn any_text_values(array: &ArrayRef) -> Result<Vec<Option<String>>> {
    match array.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let column = text_column(array)?;
            Ok((0..array.len())
                .map(|row| column.value(row).map(str::to_string))
                .collect())
        }
        DataType::Boolean => {
            let values = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| type_error(array))?;
            Ok((0..values.len())
                .map(|row| {
                    (!values.is_null(row))
                        .then(|| if values.value(row) { "true" } else { "false" }.to_string())
                })
                .collect())
        }
        other if is_numeric(other) => numeric_text_column(array),
        // Dates and times render in their ISO form, which is what Snowflake
        // shows for a value formatted by a template. `from_timestamp` takes
        // seconds, so a day count is multiplied by 86 400, not by nanoseconds.
        DataType::Date32 => {
            let values = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Date32Array>()
                .ok_or_else(|| type_error(array))?;
            (0..values.len())
                .map(|row| {
                    if values.is_null(row) {
                        return Ok(None);
                    }
                    let seconds = i64::from(values.value(row)) * 86_400;
                    let stamp = chrono::DateTime::from_timestamp(seconds, 0).ok_or_else(|| {
                        DataFusionError::Execution(format!("date {seconds}s is out of range"))
                    })?;
                    Ok(Some(stamp.format("%Y-%m-%d").to_string()))
                })
                .collect()
        }
        DataType::Time64(_) => {
            let values = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Time64NanosecondArray>()
                .ok_or_else(|| type_error(array))?;
            (0..values.len())
                .map(|row| {
                    if values.is_null(row) {
                        return Ok(None);
                    }
                    let nanos = values.value(row);
                    let stamp = chrono::DateTime::from_timestamp(
                        nanos.div_euclid(1_000_000_000),
                        nanos.rem_euclid(1_000_000_000) as u32,
                    )
                    .ok_or_else(|| {
                        DataFusionError::Execution(format!("time {nanos}ns is out of range"))
                    })?;
                    Ok(Some(stamp.format("%H:%M:%S%.f").to_string()))
                })
                .collect()
        }
        DataType::Timestamp(_, _) => {
            let values = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::TimestampNanosecondArray>()
                .ok_or_else(|| type_error(array))?;
            Ok((0..values.len())
                .map(|row| {
                    (!values.is_null(row)).then(|| {
                        chrono::DateTime::from_timestamp_nanos(values.value(row))
                            .format("%Y-%m-%d %H:%M:%S%.f")
                            .to_string()
                    })
                })
                .collect())
        }
        DataType::Null => Ok(vec![None; array.len()]),
        other => Err(type_error(array).context(format!("cannot render {other} as text"))),
    }
}

/// One row of a float array, as `f64`.
fn double_value(array: &ArrayRef, row: usize) -> Option<f64> {
    match array.data_type() {
        DataType::Float64 => {
            let values = array.as_any().downcast_ref::<Float64Array>()?;
            (!values.is_null(row)).then(|| values.value(row))
        }
        DataType::Float32 => {
            let values = array.as_any().downcast_ref::<Float32Array>()?;
            (!values.is_null(row)).then(|| f64::from(values.value(row)))
        }
        _ => None,
    }
}

/// Snowflake's `FLOAT` → `VARCHAR` rendering, measured against a live account.
///
/// It is not the shortest round-trip form and not `%.15g`: a value below 1 keeps
/// 10 significant digits (`0.1234567890123456` → `0.123456789`), a value at or
/// above 1 keeps at most 9 decimals *and* at most 15 significant digits
/// (`12345.678901234567` → `12345.678901235`, `1234567890123.4567` →
/// `1234567890123.46`), scientific notation starts at `1e15` and below `1e-4`
/// (`1e15` → `1e+15`, `1e-5` → `1e-05`, `1e-4` → `0.0001`), the exponent always
/// carries a sign and at least two digits, and subnormals keep 10 significant
/// digits (`5e-324` → `4.940656458e-324`) like any other value below 1.
///
/// `-0.0` renders as `-0`, and the special values use Snowflake's spellings
/// (`inf`, `-inf`, `NaN`).
pub(crate) fn double_text(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "inf" } else { "-inf" }.to_string();
    }
    if value == 0.0 {
        return if value.is_sign_negative() { "-0" } else { "0" }.to_string();
    }
    let negative = value < 0.0;
    let magnitude = value.abs();
    let exponent = magnitude.log10().floor() as i32;
    let digits = if magnitude < 1.0 { 10 } else { 15 };
    let text = if !(-4..15).contains(&exponent) {
        scientific_text(magnitude, digits)
    } else if magnitude < 1.0 {
        positional_text(magnitude, digits as i32 - 1 - exponent)
    } else {
        let decimals = (15 - (exponent + 1)).clamp(0, 9);
        positional_text(magnitude, decimals)
    };
    if negative { format!("-{text}") } else { text }
}

/// The value written positionally with `decimals` places, trailing zeros
/// dropped (Snowflake's text-minimal rendering).
fn positional_text(magnitude: f64, decimals: i32) -> String {
    let decimals = usize::try_from(decimals.max(0)).unwrap_or(0).min(400);
    let mut text = format!("{magnitude:.*}", decimals);
    if text.contains('.') {
        while text.ends_with('0') {
            text.pop();
        }
        if text.ends_with('.') {
            text.pop();
        }
    }
    text
}

/// `d.dddde±XX`, with `digits` significant digits and the exponent sign and
/// width Snowflake prints (`1e-05`, not `1e-5`; `1e+16`, not `1e16`).
fn scientific_text(magnitude: f64, digits: usize) -> String {
    let formatted = format!("{:.*e}", digits - 1, magnitude);
    let (mantissa, exponent) = formatted.split_once('e').unwrap_or((&formatted, "0"));
    let mut mantissa = mantissa.to_string();
    if mantissa.contains('.') {
        while mantissa.ends_with('0') {
            mantissa.pop();
        }
        if mantissa.ends_with('.') {
            mantissa.pop();
        }
    }
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let sign = if exponent < 0 { '-' } else { '+' };
    format!("{mantissa}e{sign}{:02}", exponent.abs())
}

/// Render numbers as text, preserving a decimal's scale.
fn numeric_text_column(array: &ArrayRef) -> Result<Vec<Option<String>>> {
    use datafusion::arrow::datatypes::{
        Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
        UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    };
    let render = |value: &dyn std::fmt::Display| value.to_string();
    let values: Vec<Option<String>> = match array.data_type() {
        DataType::Int8 => collect_numeric::<Int8Type>(array, |value| render(&value))?,
        DataType::Int16 => collect_numeric::<Int16Type>(array, |value| render(&value))?,
        DataType::Int32 => collect_numeric::<Int32Type>(array, |value| render(&value))?,
        DataType::Int64 => collect_numeric::<Int64Type>(array, |value| render(&value))?,
        DataType::UInt8 => collect_numeric::<UInt8Type>(array, |value| render(&value))?,
        DataType::UInt16 => collect_numeric::<UInt16Type>(array, |value| render(&value))?,
        DataType::UInt32 => collect_numeric::<UInt32Type>(array, |value| render(&value))?,
        DataType::UInt64 => collect_numeric::<UInt64Type>(array, |value| render(&value))?,
        DataType::Float32 => {
            collect_numeric::<Float32Type>(array, |value| double_text(f64::from(value)))?
        }
        DataType::Float64 => collect_numeric::<Float64Type>(array, double_text)?,
        DataType::Decimal128(_, scale) => {
            let scale = *scale as i32;
            collect_numeric::<Decimal128Type>(array, move |value| {
                format_decimal_i128(value, scale)
            })?
        }
        other => return Err(type_error(array).context(format!("numeric type {other}"))),
    };
    Ok(values)
}

/// Render every non-null value of a primitive numeric array.
fn collect_numeric<T>(
    array: &ArrayRef,
    render: impl Fn(T::Native) -> String,
) -> Result<Vec<Option<String>>>
where
    T: datafusion::arrow::array::ArrowPrimitiveType,
    T::Native: Copy,
    datafusion::arrow::array::PrimitiveArray<T>: Array,
{
    let values = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::PrimitiveArray<T>>()
        .ok_or_else(|| type_error(array))?;
    Ok((0..values.len())
        .map(|row| (!values.is_null(row)).then(|| render(values.value(row))))
        .collect())
}

/// `12345` with scale 2 renders as `123.45`.
fn format_decimal_i128(value: i128, scale: i32) -> String {
    if scale <= 0 {
        return value.to_string();
    }
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    let scale = scale as usize;
    let (whole, fraction) = if digits.len() > scale {
        digits.split_at(digits.len() - scale)
    } else {
        ("0", digits.as_str())
    };
    let padding = "0".repeat(scale.saturating_sub(fraction.len()));
    format!(
        "{}{}.{}{}",
        if negative { "-" } else { "" },
        whole,
        padding,
        fraction
    )
}

/// Per-row borrowed view over the logical string types.
///
/// Borrowing matters: a `SUBSTR` over a 1M-row column would otherwise copy every
/// value into a fresh `String` before slicing it.
pub(crate) enum TextColumn<'a> {
    Utf8(&'a StringArray),
    Large(&'a datafusion::arrow::array::LargeStringArray),
    View(&'a StringViewArray),
    Null,
}

impl<'a> TextColumn<'a> {
    pub(crate) fn value(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Utf8(array) => (!array.is_null(row)).then(|| array.value(row)),
            Self::Large(array) => (!array.is_null(row)).then(|| array.value(row)),
            Self::View(array) => (!array.is_null(row)).then(|| array.value(row)),
            Self::Null => None,
        }
    }
}

pub(crate) fn text_column(array: &ArrayRef) -> Result<TextColumn<'_>> {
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

/// One `CONCAT`/`||` argument as text: the text flavours are passed through, and
/// every other type is cast to its Snowflake text form.
fn concat_text_argument(array: &ArrayRef) -> Result<ArrayRef> {
    Ok(match array.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
            Arc::clone(array)
        }
        _ => datafusion::arrow::compute::cast(array, &DataType::Utf8)?,
    })
}

/// Keep the input string flavour (`Utf8`/`LargeUtf8`) so a projection does not
/// silently change wire types just because a string function touched it.
pub(crate) fn text_output(values: Vec<Option<String>>, source: &ArrayRef) -> Result<ColumnarValue> {
    if *source.data_type() == DataType::LargeUtf8 {
        let array: datafusion::arrow::array::LargeStringArray = values.into();
        return Ok(ColumnarValue::Array(Arc::new(array)));
    }
    Ok(ColumnarValue::Array(Arc::new(StringArray::from(values))))
}

/// Per-row integer view: integer types only, so `SUBSTR(s, 1.9)` is an error
/// rather than a silent truncation.
pub(crate) struct IntColumn {
    values: Vec<Option<i64>>,
}

impl IntColumn {
    pub(crate) fn value(&self, row: usize) -> Option<i64> {
        self.values.get(row).copied().flatten()
    }
}

/// Convert an integer-valued numeric argument to the `Int64` type DataFusion's
/// builtins expect. The decimal cast rounds half away from zero and checks the
/// 64-bit range through Arrow.
fn int64_argument(array: &ArrayRef) -> Result<ArrayRef> {
    if matches!(array.data_type(), DataType::Null) {
        return Ok(Arc::new(Int64Array::from(vec![None; array.len()])));
    }
    let decimal = datafusion::arrow::compute::cast(
        array,
        &DataType::Decimal128(crate::model::types::MAX_PRECISION, 0),
    )?;
    Ok(datafusion::arrow::compute::cast(
        &decimal,
        &DataType::Int64,
    )?)
}

pub(crate) fn int_column(array: &ArrayRef) -> Result<IntColumn> {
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
        // A decimal with no fractional part is a valid position, and Snowflake
        // accepts one (`SUBSTR(s, TO_NUMBER('2'))`). A fractional argument is
        // rejected rather than truncated.
        DataType::Decimal128(_, scale) => {
            let values = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Decimal128Array>()
                .ok_or_else(|| type_error(array))?;
            let scale = *scale;
            (0..values.len())
                .map(|row| {
                    if values.is_null(row) {
                        return Ok(None);
                    }
                    let raw = values.value(row);
                    if scale > 0 && raw % 10_i128.pow(scale as u32) != 0 {
                        return Err(DataFusionError::Execution(format!(
                            "position argument must be an integer, got {}.{:0width$}",
                            raw / 10_i128.pow(scale as u32),
                            (raw % 10_i128.pow(scale as u32)).abs(),
                            width = scale as usize
                        )));
                    }
                    let scaled = raw / 10_i128.pow(scale.max(0) as u32);
                    i64::try_from(scaled).map(Some).map_err(|_| {
                        DataFusionError::Execution("position argument is out of range".to_string())
                    })
                })
                .collect::<Result<Vec<_>>>()?
        }
        DataType::Float64 => {
            let values = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Float64Array>()
                .ok_or_else(|| type_error(array))?;
            (0..values.len())
                .map(|row| {
                    if values.is_null(row) {
                        return Ok(None);
                    }
                    let value = values.value(row);
                    if value.fract() != 0.0 || !value.is_finite() {
                        return Err(DataFusionError::Execution(format!(
                            "position argument must be an integer, got {value}"
                        )));
                    }
                    Ok(Some(value as i64))
                })
                .collect::<Result<Vec<_>>>()?
        }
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

pub(crate) fn type_error(array: &ArrayRef) -> DataFusionError {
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
        StrFunction::Position,
        StrFunction::Rlike,
        StrFunction::Like,
        StrFunction::ILike,
        StrFunction::RegexpCount,
        StrFunction::RegexpInstr,
        StrFunction::RegexpSubstr,
        StrFunction::RegexpSubstrAll,
        StrFunction::RegexpReplace,
        StrFunction::Split,
        StrFunction::SplitPart,
        StrFunction::Strtok,
        StrFunction::StrtokToArray,
        StrFunction::ArrayToString,
        StrFunction::CheckLength,
        StrFunction::TryCheckLength,
        StrFunction::CheckBinaryLength,
        StrFunction::CastText,
        StrFunction::ToChar,
        StrFunction::ToBinary,
        StrFunction::TryToBinary,
        StrFunction::CollateUnsupported,
        StrFunction::Repeat,
        StrFunction::IntArg,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(StrUdf { function }))
    .collect()
}

/// Render one temporal value with a Snowflake picture (or the default).
///
/// `datetime_value` is wallclock text; the offset tokens render empty because a
/// `TO_CHAR` on a non-TZ value has no offset to show.
fn temporal_text(
    date: Option<chrono::NaiveDate>,
    time: Option<chrono::NaiveTime>,
    offset_minutes: Option<i32>,
    format: Option<&str>,
    default: &str,
) -> Result<String> {
    let text = format.map(str::trim).filter(|text| !text.is_empty());
    let parsed = match text {
        Some(text) => super::dt_format::Format::parse(text).map_err(|error| {
            DataFusionError::Execution(format!("invalid format '{text}': {error}"))
        })?,
        None => super::dt_format::Format::parse(default)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?,
    };
    Ok(parsed.render(date, time, offset_minutes))
}

/// Time values as nanoseconds since midnight.
fn time_nanos_column(value: &ArrayRef) -> Result<Vec<Option<i64>>> {
    use datafusion::arrow::array::{
        Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    };
    let mut output = Vec::with_capacity(value.len());
    for row in 0..value.len() {
        if value.is_null(row) {
            output.push(None);
            continue;
        }
        let nanos = match value.data_type() {
            DataType::Time32(TimeUnit::Second) => value
                .as_any()
                .downcast_ref::<Time32SecondArray>()
                .map(|values| i64::from(values.value(row)) * 1_000_000_000),
            DataType::Time32(TimeUnit::Millisecond) => value
                .as_any()
                .downcast_ref::<Time32MillisecondArray>()
                .map(|values| i64::from(values.value(row)) * 1_000_000),
            DataType::Time64(TimeUnit::Microsecond) => value
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .map(|values| values.value(row) * 1_000),
            DataType::Time64(TimeUnit::Nanosecond) => value
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .map(|values| values.value(row)),
            _ => None,
        };
        output.push(nanos);
    }
    Ok(output)
}

/// Timestamp values as microseconds since the epoch.
fn timestamp_micros_column(value: &ArrayRef) -> Result<Vec<Option<i64>>> {
    use datafusion::arrow::array::{
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray,
    };
    let mut output = Vec::with_capacity(value.len());
    for row in 0..value.len() {
        if value.is_null(row) {
            output.push(None);
            continue;
        }
        let micros = match value.data_type() {
            DataType::Timestamp(TimeUnit::Second, _) => value
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .map(|values| values.value(row) * 1_000_000),
            DataType::Timestamp(TimeUnit::Millisecond, _) => value
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .map(|values| values.value(row) * 1_000),
            DataType::Timestamp(TimeUnit::Microsecond, _) => value
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .map(|values| values.value(row)),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => value
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .map(|values| values.value(row) / 1_000),
            _ => None,
        };
        output.push(micros);
    }
    Ok(output)
}

/// Snowflake type of a string function's result, used for result metadata
/// (`cursor.description` / `charLength`) instead of falling back to Arrow.
pub fn function_type(name: &str) -> Option<SnowflakeType> {
    match StrFunction::from_name(name)? {
        // Only the code-point functions return a number. SPACE takes a number
        // and returns blanks; declaring it FIXED while returning Utf8 makes the
        // wire metadata lie about the payload (see `service/encoding.rs`).
        StrFunction::Ascii
        | StrFunction::Unicode
        | StrFunction::Position
        | StrFunction::RegexpCount
        | StrFunction::RegexpInstr => Some(SnowflakeType::Integer),
        StrFunction::Rlike | StrFunction::Like | StrFunction::ILike => Some(SnowflakeType::Boolean),
        StrFunction::RegexpSubstrAll | StrFunction::Split | StrFunction::StrtokToArray => {
            Some(SnowflakeType::Array)
        }
        // `TO_BINARY`/`TRY_TO_BINARY` return an Arrow `Binary` array; declaring
        // them TEXT made the wire metadata lie twice over - a `binary` column was
        // reported as `text`, and the text branch of the rowset encoder then
        // rendered the array's `Debug` output (`BinaryArray[…]`) as the cell.
        StrFunction::ToBinary | StrFunction::TryToBinary | StrFunction::CheckBinaryLength => {
            Some(SnowflakeType::Binary { length: None })
        }
        _ => Some(SnowflakeType::Text { length: None }),
    }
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

    fn bytes(value: ColumnarValue) -> Vec<Option<String>> {
        let ColumnarValue::Array(array) = value else {
            panic!("expected an array");
        };
        let array = array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BinaryArray>()
            .expect("expected Binary");
        (0..array.len())
            .map(|row| {
                (!array.is_null(row)).then(|| String::from_utf8_lossy(array.value(row)).to_string())
            })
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
        // `ASCII` is the first *byte* (`é` is 0xC3 0xA9 in UTF-8); `UNICODE` is
        // the code point. Both probed on a live account.
        assert_eq!(numbers(ascii), vec![Some(65), Some(195), Some(0)]);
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
    fn space_clamps_negative_counts_to_empty() {
        let out = run(StrFunction::Space, vec![ints(vec![Some(3)])]).unwrap();
        assert_eq!(text(out), vec![Some("   ".to_string())]);
        // Live: `SPACE(-1)` is the empty string.
        let out = run(StrFunction::Space, vec![ints(vec![Some(-1)])]).unwrap();
        assert_eq!(text(out), vec![Some(String::new())]);
    }

    #[test]
    fn insert_clamps_out_of_range_positions() {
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
        // Position 0 prepends and deletes nothing (live: `INSERT('abcdef',0,0,'XY')`
        // is `XYabcdef`).
        let out = run(
            StrFunction::Insert,
            vec![
                strings(vec![Some("abcdef")]),
                ints(vec![Some(0)]),
                ints(vec![Some(0)]),
                strings(vec![Some("XY")]),
            ],
        )
        .unwrap();
        assert_eq!(text(out), vec![Some("XYabcdef".to_string())]);
    }

    #[test]
    fn arity_is_validated() {
        assert!(run(StrFunction::Left, vec![strings(vec![Some("a")])]).is_err());
        assert!(run(StrFunction::Concat, vec![]).is_err());
    }

    fn booleans(value: ColumnarValue) -> Vec<Option<bool>> {
        let ColumnarValue::Array(array) = value else {
            panic!("expected an array");
        };
        let array = array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("expected Boolean");
        (0..array.len())
            .map(|row| (!array.is_null(row)).then(|| array.value(row)))
            .collect()
    }

    fn strings_of(values: &[&str]) -> Arc<dyn Array> {
        Arc::new(StringArray::from(
            values.iter().map(|value| Some(*value)).collect::<Vec<_>>(),
        ))
    }

    fn optional_strings(values: Vec<Option<&str>>) -> Arc<dyn Array> {
        Arc::new(StringArray::from(values))
    }

    #[test]
    fn rlike_anchors_both_ends() {
        let out = run(
            StrFunction::Rlike,
            vec![
                strings_of(&["ABC", "xABCx", "abc"]),
                strings_of(&["ABC", "ABC", "ABC"]),
            ],
        )
        .unwrap();
        assert_eq!(booleans(out), vec![Some(true), Some(false), Some(false)]);
    }

    #[test]
    fn rlike_honours_the_parameters_argument() {
        let out = run(
            StrFunction::Rlike,
            vec![
                strings_of(&["abc"]),
                strings_of(&["ABC"]),
                optional_strings(vec![Some("i")]),
            ],
        )
        .unwrap();
        assert_eq!(booleans(out), vec![Some(true)]);
        // `g` is not a Snowflake parameter.
        assert!(
            run(
                StrFunction::Rlike,
                vec![
                    strings_of(&["abc"]),
                    strings_of(&["b"]),
                    optional_strings(vec![Some("g")])
                ],
            )
            .is_err()
        );
    }

    #[test]
    fn regexp_count_starts_at_position() {
        let out = run(
            StrFunction::RegexpCount,
            vec![
                strings_of(&["aXbXc", "aXbXc"]),
                strings_of(&["X", "X"]),
                ints(vec![Some(1), Some(2)]),
            ],
        )
        .unwrap();
        assert_eq!(numbers(out), vec![Some(2), Some(2)]);
    }

    #[test]
    fn regexp_instr_occurrence_and_option() {
        // occurrence selects the match, option 1 reports the offset after it.
        let out = run(
            StrFunction::RegexpInstr,
            vec![
                strings_of(&["aXbXc", "aXbXc", "aXbXc"]),
                strings_of(&["X", "X", "X"]),
                ints(vec![Some(1), Some(1), Some(1)]),
                ints(vec![Some(1), Some(2), Some(1)]),
                ints(vec![Some(0), Some(0), Some(1)]),
            ],
        )
        .unwrap();
        assert_eq!(numbers(out), vec![Some(2), Some(4), Some(3)]);
    }

    #[test]
    fn regexp_instr_returns_zero_when_nothing_matches() {
        let out = run(
            StrFunction::RegexpInstr,
            vec![strings_of(&["abc"]), strings_of(&["z"])],
        )
        .unwrap();
        assert_eq!(numbers(out), vec![Some(0)]);
    }

    #[test]
    fn regexp_substr_occurrence_and_group() {
        // Occurrence 2 without a `parameters` argument.
        let second = run(
            StrFunction::RegexpSubstr,
            vec![
                strings_of(&["a1b22c"]),
                strings_of(&["[0-9]+"]),
                ints(vec![Some(1)]),
                ints(vec![Some(2)]),
            ],
        )
        .unwrap();
        assert_eq!(text(second), vec![Some("22".to_string())]);

        // `e` with `group_num` extracts that group.
        let grouped = run(
            StrFunction::RegexpSubstr,
            vec![
                strings_of(&["abc"]),
                strings_of(&["(a)(b)"]),
                ints(vec![Some(1)]),
                ints(vec![Some(1)]),
                optional_strings(vec![Some("ce")]),
                ints(vec![Some(2)]),
            ],
        )
        .unwrap();
        assert_eq!(text(grouped), vec![Some("b".to_string())]);

        // `e` alone defaults to group 1; a NULL parameter list is NULL.
        let extracted = run(
            StrFunction::RegexpSubstr,
            vec![
                strings_of(&["abc", "abc"]),
                strings_of(&["(a)(b)", "(a)(b)"]),
                ints(vec![Some(1), Some(1)]),
                ints(vec![Some(1), Some(1)]),
                optional_strings(vec![Some("e"), None]),
            ],
        )
        .unwrap();
        assert_eq!(text(extracted), vec![Some("a".to_string()), None]);
    }

    #[test]
    fn regexp_substr_is_null_when_nothing_matches() {
        let out = run(
            StrFunction::RegexpSubstr,
            vec![strings_of(&["abc"]), strings_of(&["z"])],
        )
        .unwrap();
        assert_eq!(text(out), vec![None]);
    }

    #[test]
    fn regexp_substr_all_returns_a_json_array() {
        let out = run(
            StrFunction::RegexpSubstrAll,
            vec![strings_of(&["a1b22c"]), strings_of(&["[0-9]+"])],
        )
        .unwrap();
        assert_eq!(text(out), vec![Some("[\"1\",\"22\"]".to_string())]);
    }

    #[test]
    fn regexp_replace_defaults_to_every_occurrence() {
        let out = run(
            StrFunction::RegexpReplace,
            vec![
                strings_of(&["aaa", "aaa"]),
                strings_of(&["a", "a"]),
                strings_of(&["b", "b"]),
                ints(vec![Some(1), Some(1)]),
                // occurrence omitted (all) vs occurrence 2.
                ints(vec![None, Some(2)]),
            ],
        )
        .unwrap();
        assert_eq!(
            text(out),
            vec![Some("bbb".to_string()), Some("aba".to_string())]
        );
    }

    #[test]
    fn regexp_replace_expands_snowflake_back_references() {
        let out = run(
            StrFunction::RegexpReplace,
            vec![
                strings_of(&["abc"]),
                strings_of(&["(b)"]),
                strings_of(&["[\\1]"]),
            ],
        )
        .unwrap();
        assert_eq!(text(out), vec![Some("a[b]c".to_string())]);
    }

    #[test]
    fn like_uses_snowflake_escape_rules() {
        // No ESCAPE: a backslash is not special, `%` stays a wildcard.
        let plain = run(
            StrFunction::Like,
            vec![
                strings_of(&["a%c", "a\\%c"]),
                strings_of(&["a\\%c", "a\\%c"]),
            ],
        )
        .unwrap();
        assert_eq!(booleans(plain), vec![Some(false), Some(true)]);
        // With ESCAPE, `!%` is a literal percent.
        let escaped = run(
            StrFunction::Like,
            vec![
                strings_of(&["a%c", "abc"]),
                strings_of(&["a!%c", "a!%c"]),
                optional_strings(vec![Some("!"), Some("!")]),
            ],
        )
        .unwrap();
        assert_eq!(booleans(escaped), vec![Some(true), Some(false)]);
        // A NULL escape makes the row NULL.
        let null_escape = run(
            StrFunction::Like,
            vec![
                strings_of(&["abc"]),
                strings_of(&["a%"]),
                optional_strings(vec![None]),
            ],
        )
        .unwrap();
        assert_eq!(booleans(null_escape), vec![None]);
    }

    #[test]
    fn ilike_is_case_insensitive() {
        let out = run(
            StrFunction::ILike,
            vec![strings_of(&["ABC"]), strings_of(&["abc"])],
        )
        .unwrap();
        assert_eq!(booleans(out), vec![Some(true)]);
    }

    #[test]
    fn position_defaults_to_the_start_and_returns_zero() {
        // Without a `start` argument the search begins at 1.
        let absent = run(
            StrFunction::Position,
            vec![
                strings_of(&["b", "z", "", "é"]),
                strings_of(&["abc", "abc", "abc", "héllo"]),
            ],
        )
        .unwrap();
        assert_eq!(numbers(absent), vec![Some(2), Some(0), Some(1), Some(2)]);
        // A supplied `start` is honoured; past the end there is no match.
        let supplied = run(
            StrFunction::Position,
            vec![
                strings_of(&["b", "b"]),
                strings_of(&["abc", "abc"]),
                ints(vec![Some(3), Some(1)]),
            ],
        )
        .unwrap();
        assert_eq!(numbers(supplied), vec![Some(0), Some(2)]);
    }

    #[test]
    fn position_with_a_null_argument_is_null() {
        let out = run(
            StrFunction::Position,
            vec![strings_of(&["b"]), strings_of(&["abc"]), ints(vec![None])],
        )
        .unwrap();
        assert_eq!(numbers(out), vec![None]);
    }

    #[test]
    fn split_returns_a_json_array() {
        let out = run(
            StrFunction::Split,
            vec![
                strings_of(&["127.0.0.1", ",a,", "abc"]),
                strings_of(&[".", ",", ""]),
            ],
        )
        .unwrap();
        assert_eq!(
            text(out),
            vec![
                Some("[\"127\",\"0\",\"0\",\"1\"]".to_string()),
                Some("[\"\",\"a\",\"\"]".to_string()),
                Some("[\"abc\"]".to_string()),
            ]
        );
    }

    #[test]
    fn split_part_counts_from_either_end_and_is_empty_out_of_range() {
        let out = run(
            StrFunction::SplitPart,
            vec![
                strings_of(&["a,b,c", "a,b,c", "a,b,c", "a::b"]),
                strings_of(&[",", ",", ",", "::"]),
                ints(vec![Some(1), Some(-1), Some(9), Some(2)]),
            ],
        )
        .unwrap();
        assert_eq!(
            text(out),
            vec![
                Some("a".to_string()),
                Some("c".to_string()),
                Some(String::new()),
                Some("b".to_string()),
            ]
        );
    }

    #[test]
    fn strtok_takes_a_delimiter_set() {
        let out = run(
            StrFunction::Strtok,
            vec![
                strings_of(&["a@b.c", "a@b.c"]),
                strings_of(&["@.", "@."]),
                ints(vec![Some(1), Some(2)]),
            ],
        )
        .unwrap();
        assert_eq!(
            text(out),
            vec![Some("a".to_string()), Some("b".to_string())]
        );
        // Omitted `delimiter` and `partNumber` default to ' ' and 1.
        let defaults = run(StrFunction::Strtok, vec![strings_of(&["a b c"])]).unwrap();
        assert_eq!(text(defaults), vec![Some("a".to_string())]);
        // Out of range, negative, and NULL arguments are NULL.
        let nulls = run(
            StrFunction::Strtok,
            vec![
                strings_of(&["a b c", "a b c", "a b c"]),
                strings_of(&[" ", " ", " "]),
                ints(vec![Some(9), Some(-1), None]),
            ],
        )
        .unwrap();
        assert_eq!(text(nulls), vec![None, None, None]);
    }

    #[test]
    fn strtok_to_array_defaults_to_a_space() {
        let out = run(StrFunction::StrtokToArray, vec![strings_of(&["a b  c"])]).unwrap();
        assert_eq!(text(out), vec![Some("[\"a\",\"b\",\"c\"]".to_string())]);
    }

    #[test]
    fn array_to_string_renders_null_and_scalar_elements() {
        let out = run(
            StrFunction::ArrayToString,
            vec![
                strings_of(&["[\"a\",\"b\"]", "[1, true, \"Abc\", null]", "[]"]),
                strings_of(&["-", "|", ","]),
            ],
        )
        .unwrap();
        assert_eq!(
            text(out),
            vec![
                Some("a-b".to_string()),
                Some("1|true|Abc|".to_string()),
                Some(String::new()),
            ]
        );
    }

    #[test]
    fn split_functions_propagate_null() {
        let out = run(
            StrFunction::Split,
            vec![strings_of(&["abc"]), optional_strings(vec![None])],
        )
        .unwrap();
        assert_eq!(text(out), vec![None]);
        let out = run(
            StrFunction::ArrayToString,
            vec![optional_strings(vec![None]), strings_of(&[","])],
        )
        .unwrap();
        assert_eq!(text(out), vec![None]);
    }

    #[test]
    fn to_char_dispatches_on_type() {
        let booleans =
            Arc::new(BooleanArray::from(vec![Some(true), Some(false)])) as Arc<dyn Array>;
        let out = run(StrFunction::ToChar, vec![booleans]).unwrap();
        assert_eq!(
            text(out),
            vec![Some("true".to_string()), Some("false".to_string())]
        );
        let numbers = Arc::new(Int64Array::from(vec![Some(42), Some(-7)])) as Arc<dyn Array>;
        let out = run(StrFunction::ToChar, vec![numbers]).unwrap();
        assert_eq!(
            text(out),
            vec![Some("42".to_string()), Some("-7".to_string())]
        );
        // A VARCHAR passes through.
        let out = run(StrFunction::ToChar, vec![strings(vec![Some("as-is")])]).unwrap();
        assert_eq!(text(out), vec![Some("as-is".to_string())]);
        // A fixed-digit numeric model renders the picture.
        let out = run(
            StrFunction::ToChar,
            vec![
                Arc::new(Int64Array::from(vec![Some(42), Some(-7)])) as Arc<dyn Array>,
                strings(vec![Some("999"), Some("999")]),
            ],
        )
        .unwrap();
        assert_eq!(
            text(out),
            vec![Some("  42".to_string()), Some("  -7".to_string())]
        );
        // An unsupported element is rejected rather than ignored.
        assert!(
            run(
                StrFunction::ToChar,
                vec![
                    Arc::new(Int64Array::from(vec![Some(42)])) as Arc<dyn Array>,
                    strings(vec![Some("X")]),
                ],
            )
            .is_err()
        );
    }

    #[test]
    fn to_binary_decodes_each_format() {
        let hex_out = run(StrFunction::ToBinary, vec![strings(vec![Some("414243")])]).unwrap();
        assert_eq!(bytes(hex_out), vec![Some("ABC".to_string())]);
        let base64_out = run(
            StrFunction::ToBinary,
            vec![strings(vec![Some("QUJD")]), strings(vec![Some("BASE64")])],
        )
        .unwrap();
        assert_eq!(bytes(base64_out), vec![Some("ABC".to_string())]);
        let utf8_out = run(
            StrFunction::ToBinary,
            vec![strings(vec![Some("abc")]), strings(vec![Some("UTF-8")])],
        )
        .unwrap();
        assert_eq!(bytes(utf8_out), vec![Some("abc".to_string())]);
        // TRY_ returns NULL; the plain form raises.
        assert!(
            run(
                StrFunction::ToBinary,
                vec![strings(vec![Some("zz")]), strings(vec![Some("HEX")])],
            )
            .is_err()
        );
        let tolerated = run(
            StrFunction::TryToBinary,
            vec![strings(vec![Some("zz")]), strings(vec![Some("HEX")])],
        )
        .unwrap();
        assert_eq!(bytes(tolerated), vec![None]);
    }

    #[test]
    fn repeat_enforces_the_snowflake_size_cap() {
        let ok = run(
            StrFunction::Repeat,
            vec![
                strings(vec![Some("ab"), Some("x")]),
                ints(vec![Some(2), Some(0)]),
            ],
        )
        .unwrap();
        assert_eq!(
            text(ok),
            vec![Some("abab".to_string()), Some(String::new())]
        );
        // Negative counts repeat nothing.
        let negative = run(
            StrFunction::Repeat,
            vec![strings(vec![Some("ab")]), ints(vec![Some(-3)])],
        )
        .unwrap();
        assert_eq!(text(negative), vec![Some(String::new())]);
        // Over the 16 MiB VARCHAR limit the query fails before allocating.
        assert!(
            run(
                StrFunction::Repeat,
                vec![strings(vec![Some("x")]), ints(vec![Some(20_000_000)])],
            )
            .is_err()
        );
    }

    #[test]
    fn decimal_arguments_are_positions_when_they_are_whole() {
        // `TO_NUMBER('2')` is DECIMAL(38,0); `2.0` is a double.
        let decimal = Arc::new(
            datafusion::arrow::array::Decimal128Array::from(vec![Some(2_i128)])
                .with_precision_and_scale(38, 0)
                .expect("valid decimal"),
        ) as Arc<dyn Array>;
        let out = run(
            StrFunction::Left,
            vec![strings(vec![Some("abcdef")]), decimal],
        )
        .unwrap();
        assert_eq!(text(out), vec![Some("ab".to_string())]);

        let double = Arc::new(datafusion::arrow::array::Float64Array::from(vec![Some(
            2.0,
        )])) as Arc<dyn Array>;
        let out = run(
            StrFunction::Left,
            vec![strings(vec![Some("abcdef")]), double],
        )
        .unwrap();
        assert_eq!(text(out), vec![Some("ab".to_string())]);

        // A fractional position is rejected, not truncated.
        let fractional = Arc::new(
            datafusion::arrow::array::Decimal128Array::from(vec![Some(25_i128)])
                .with_precision_and_scale(38, 1)
                .expect("valid decimal"),
        ) as Arc<dyn Array>;
        assert!(
            run(
                StrFunction::Left,
                vec![strings(vec![Some("abcdef")]), fractional],
            )
            .is_err()
        );
    }

    #[test]
    fn check_length_passes_short_values_and_rejects_long_ones() {
        let ok = run(
            StrFunction::CheckLength,
            vec![
                strings(vec![Some("abc"), Some("héé")]),
                ints(vec![Some(3), Some(3)]),
            ],
        )
        .unwrap();
        assert_eq!(
            text(ok),
            vec![Some("abc".to_string()), Some("héé".to_string())]
        );
        // Character-counted, so 'héél' is four characters and overflows.
        let over = run(
            StrFunction::CheckLength,
            vec![strings(vec![Some("héél")]), ints(vec![Some(3)])],
        );
        assert!(over.is_err());
        // NULL passes through.
        let null = run(
            StrFunction::CheckLength,
            vec![strings(vec![None]), ints(vec![Some(3)])],
        )
        .unwrap();
        assert_eq!(text(null), vec![None]);
    }
}
