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

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, StringArray, StringViewArray,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::model::types::SnowflakeType;

use super::str_semantics;

/// Snowflake's limit on a single VARCHAR value (16 MiB).
pub(crate) const MAX_TEXT_BYTES: u64 = 16 * 1024 * 1024;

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
    ToChar,
    ToBinary,
    TryToBinary,
    /// Internal: raises for a collation specification this emulator cannot honour.
    CollateUnsupported,
    Repeat,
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
            Self::ToChar => "sf_str_to_char",
            Self::ToBinary => "sf_str_to_binary",
            Self::TryToBinary => "sf_str_try_to_binary",
            Self::CollateUnsupported => "sf_str_collate_unsupported",
            Self::Repeat => "sf_str_repeat",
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
            "sf_str_to_char" => Self::ToChar,
            "sf_str_to_binary" => Self::ToBinary,
            "sf_str_try_to_binary" => Self::TryToBinary,
            "sf_str_collate_unsupported" => Self::CollateUnsupported,
            "sf_str_repeat" => Self::Repeat,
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
            Self::CheckLength => (2, Some(2)),
            // value[, format]
            Self::ToChar => (1, Some(2)),
            // value[, format]
            Self::ToBinary => (1, Some(2)),
            Self::TryToBinary => (1, Some(2)),
            Self::CollateUnsupported => (2, Some(2)),
            Self::Repeat => (2, Some(2)),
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
            StrFunction::Rlike | StrFunction::Like | StrFunction::ILike => DataType::Boolean,
            // ARRAY is stored as canonical JSON text everywhere in this emulator.
            StrFunction::RegexpSubstrAll | StrFunction::Split | StrFunction::StrtokToArray => {
                DataType::Utf8
            }
            StrFunction::ToBinary | StrFunction::TryToBinary => DataType::Binary,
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
            StrFunction::Rlike => {
                let subjects = text_column(&arrays[0])?;
                let patterns = text_column(&arrays[1])?;
                let parameters = opt_text_column(&arrays, 2)?;
                let mut cache = RegexCache::default();
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let options = match regex_options(&parameters, row)? {
                        Some(options) => options,
                        None => {
                            output.push(None);
                            continue;
                        }
                    };
                    output.push(match (subjects.value(row), patterns.value(row)) {
                        (Some(subject), Some(pattern)) => {
                            // RLIKE/REGEXP_LIKE/REGEXP anchor both ends.
                            let pattern = str_semantics::anchor_pattern(pattern);
                            let regex = cache.get(&pattern, options)?;
                            Some(regex.is_match(subject))
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(output))))
            }
            StrFunction::RegexpCount => {
                let subjects = text_column(&arrays[0])?;
                let patterns = text_column(&arrays[1])?;
                let positions = opt_int_column(&arrays, 2)?;
                let parameters = opt_text_column(&arrays, 3)?;
                let mut cache = RegexCache::default();
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let options = match regex_options(&parameters, row)? {
                        Some(options) => options,
                        None => {
                            output.push(None);
                            continue;
                        }
                    };
                    output.push(match (subjects.value(row), patterns.value(row)) {
                        (Some(subject), Some(pattern)) => {
                            let regex = cache.get(pattern, options)?;
                            let position = optional_value(&positions, row)
                                .unwrap_or(Some(1))
                                .unwrap_or(1);
                            Some(count_matches(regex, subject, position))
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(Int64Array::from(output))))
            }
            StrFunction::RegexpInstr => {
                let subjects = text_column(&arrays[0])?;
                let patterns = text_column(&arrays[1])?;
                let positions = opt_int_column(&arrays, 2)?;
                let occurrences = opt_int_column(&arrays, 3)?;
                let options_arg = opt_int_column(&arrays, 4)?;
                let parameters = opt_text_column(&arrays, 5)?;
                let groups = opt_int_column(&arrays, 6)?;
                let mut cache = RegexCache::default();
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let flags = match regex_options(&parameters, row)? {
                        Some(flags) => flags,
                        None => {
                            output.push(None);
                            continue;
                        }
                    };
                    output.push(match (subjects.value(row), patterns.value(row)) {
                        (Some(subject), Some(pattern)) => {
                            let regex = cache.get(pattern, flags)?;
                            let position = optional_value(&positions, row)
                                .unwrap_or(Some(1))
                                .unwrap_or(1);
                            let occurrence = optional_value(&occurrences, row)
                                .unwrap_or(Some(1))
                                .unwrap_or(1);
                            let after = optional_value(&options_arg, row)
                                .unwrap_or(Some(0))
                                .unwrap_or(0)
                                == 1;
                            let group = optional_value(&groups, row).unwrap_or(None);
                            let span =
                                nth_match(regex, subject, position, occurrence, group, flags);
                            // Both options report a 1-based character offset:
                            // the first character of the match, or the first
                            // character after it (`functions/regexp_instr`).
                            Some(span.map_or(0, |(begin, end)| {
                                let byte = if after { end } else { begin };
                                str_semantics::byte_to_char(subject, byte) + 1
                            }))
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(Int64Array::from(output))))
            }
            StrFunction::RegexpSubstr | StrFunction::RegexpSubstrAll => {
                let subjects = text_column(&arrays[0])?;
                let patterns = text_column(&arrays[1])?;
                let positions = opt_int_column(&arrays, 2)?;
                let occurrences = opt_int_column(&arrays, 3)?;
                let parameters = opt_text_column(&arrays, 4)?;
                let groups = opt_int_column(&arrays, 5)?;
                let mut cache = RegexCache::default();
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let flags = match regex_options(&parameters, row)? {
                        Some(flags) => flags,
                        None => {
                            output.push(None);
                            continue;
                        }
                    };
                    output.push(match (subjects.value(row), patterns.value(row)) {
                        (Some(subject), Some(pattern)) => {
                            let regex = cache.get(pattern, flags)?;
                            let position = optional_value(&positions, row)
                                .unwrap_or(Some(1))
                                .unwrap_or(1);
                            let occurrence = optional_value(&occurrences, row)
                                .unwrap_or(Some(1))
                                .unwrap_or(1);
                            let group = optional_value(&groups, row).unwrap_or(None);
                            if self.function == StrFunction::RegexpSubstr {
                                nth_match(regex, subject, position, occurrence, group, flags)
                                    .map(|(begin, end)| subject[begin..end].to_string())
                            } else {
                                // SUBSTR_ALL returns every match from `occurrence`
                                // onward as an ARRAY (canonical JSON here).
                                let mut values = Vec::new();
                                let skip = (occurrence.max(1) - 1) as usize;
                                let mut seen = 0usize;
                                for_each_capture(regex, subject, position, |captures| {
                                    if seen < skip {
                                        seen += 1;
                                        return true;
                                    }
                                    if let Some((begin, end)) =
                                        extraction_span(captures, group, flags)
                                    {
                                        values.push(serde_json::Value::String(
                                            subject[begin..end].to_string(),
                                        ));
                                    }
                                    true
                                });
                                if values.len() > MAX_REGEXP_MATCHES {
                                    return Err(DataFusionError::Execution(format!(
                                        "REGEXP_SUBSTR_ALL produced more than {MAX_REGEXP_MATCHES} matches"
                                    )));
                                }
                                Some(crate::model::json::canonical(&serde_json::Value::Array(
                                    values,
                                )))
                            }
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
            StrFunction::RegexpReplace => {
                let subjects = text_column(&arrays[0])?;
                let patterns = text_column(&arrays[1])?;
                let replacements = opt_text_column(&arrays, 2)?;
                let positions = opt_int_column(&arrays, 3)?;
                let occurrences = opt_int_column(&arrays, 4)?;
                let parameters = opt_text_column(&arrays, 5)?;
                let mut cache = RegexCache::default();
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let flags = match regex_options(&parameters, row)? {
                        Some(flags) => flags,
                        None => {
                            output.push(None);
                            continue;
                        }
                    };
                    let replacement = optional_value(&replacements, row).unwrap_or(Some(""));
                    output.push(
                        match (subjects.value(row), patterns.value(row), replacement) {
                            (Some(subject), Some(pattern), Some(replacement)) => {
                                let regex = cache.get(pattern, flags)?;
                                let position = optional_value(&positions, row)
                                    .unwrap_or(Some(1))
                                    .unwrap_or(1);
                                // `occurrence` defaults to 0, which means *all*.
                                let occurrence = optional_value(&occurrences, row)
                                    .unwrap_or(Some(0))
                                    .unwrap_or(0);
                                Some(
                                    replace_matches(
                                        regex,
                                        subject,
                                        replacement,
                                        position,
                                        occurrence,
                                    )
                                    .map_err(DataFusionError::Execution)?,
                                )
                            }
                            _ => None,
                        },
                    );
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
            StrFunction::Split | StrFunction::StrtokToArray => {
                let values = text_column(&arrays[0])?;
                let delimiters = opt_text_column(&arrays, 1)?;
                let defaults = self.function == StrFunction::StrtokToArray;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let delimiter = match optional_value(&delimiters, row) {
                        Some(None) => {
                            output.push(None);
                            continue;
                        }
                        Some(Some(delimiter)) => delimiter.to_string(),
                        // Only STRTOK_TO_ARRAY has a default delimiter.
                        None if defaults => " ".to_string(),
                        // SPLIT requires its separator.
                        None => {
                            return Err(DataFusionError::Execution(
                                "SPLIT requires a separator argument".to_string(),
                            ));
                        }
                    };
                    let Some(value) = values.value(row) else {
                        output.push(None);
                        continue;
                    };
                    let parts = if self.function == StrFunction::Split {
                        str_semantics::split_all(value, &delimiter)
                    } else {
                        str_semantics::strtok_all(value, &delimiter)
                    };
                    output.push(Some(json_array(parts.into_iter().map(str::to_string))?));
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
            StrFunction::SplitPart => {
                let values = text_column(&arrays[0])?;
                let delimiters = text_column(&arrays[1])?;
                let parts = int_column(&arrays[2])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(
                        match (values.value(row), delimiters.value(row), parts.value(row)) {
                            (Some(value), Some(delimiter), Some(part)) => Some(
                                str_semantics::split_part_nth(value, delimiter, part)
                                    .unwrap_or("")
                                    .to_string(),
                            ),
                            _ => None,
                        },
                    );
                }
                text_output(output, &arrays[0])
            }
            StrFunction::Strtok => {
                let values = text_column(&arrays[0])?;
                let delimiters = opt_text_column(&arrays, 1)?;
                let parts = opt_int_column(&arrays, 2)?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let delimiter = match optional_value(&delimiters, row) {
                        Some(None) => {
                            output.push(None);
                            continue;
                        }
                        Some(Some(delimiter)) => delimiter.to_string(),
                        None => " ".to_string(),
                    };
                    let part = optional_value(&parts, row).unwrap_or(Some(1));
                    output.push(match (values.value(row), part) {
                        (Some(value), Some(part)) => {
                            str_semantics::strtok_nth(value, &delimiter, part).map(str::to_string)
                        }
                        _ => None,
                    });
                }
                text_output(output, &arrays[0])
            }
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
                                let nanos = days * 86_400_000_000_000;
                                Some(super::tz_udf::format_timestamp(
                                    nanos,
                                    0,
                                    Some(format.unwrap_or("%Y-%m-%d")),
                                ))
                            });
                        }
                    }
                    // Numbers render as their plain decimal text. Snowflake's
                    // numeric format models are a subsystem of their own; a
                    // format argument here is rejected rather than ignored.
                    other if is_numeric(other) => {
                        let values = numeric_text_column(value)?;
                        for row in 0..length {
                            let format = optional_value(&formats, row).unwrap_or(None);
                            let Some(text_value) =
                                values.get(row).and_then(|value| value.as_deref())
                            else {
                                output.push(None);
                                continue;
                            };
                            if let Some(format) = format
                                && !format.is_empty()
                            {
                                return Err(DataFusionError::Execution(format!(
                                    "numeric format model '{format}' is not supported by TO_CHAR yet"
                                )));
                            }
                            output.push(Some(text_value.to_string()));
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
                    let decoded = match format.to_ascii_uppercase().as_str() {
                        // `HEX` is Snowflake's default binary input format.
                        "HEX" => hex::decode(value)
                            .map_err(|error| format!("invalid hexadecimal input: {error}")),
                        "BASE64" => {
                            use base64::Engine as _;
                            base64::engine::general_purpose::STANDARD.decode(value.as_bytes())
                        }
                        .map_err(|error| format!("invalid base64 input: {error}")),
                        "UTF-8" | "UTF8" => Ok(value.as_bytes().to_vec()),
                        other => Err(format!(
                            "'{other}' is not a supported binary format; expected HEX, BASE64 or UTF-8"
                        )),
                    };
                    match decoded {
                        Ok(bytes) => output.push(Some(bytes)),
                        Err(error) if tolerated => {
                            let _ = error;
                            output.push(None);
                        }
                        Err(error) => return Err(DataFusionError::Execution(error)),
                    }
                }
                let borrowed: Vec<Option<&[u8]>> =
                    output.iter().map(|value| value.as_deref()).collect();
                Ok(ColumnarValue::Array(Arc::new(
                    datafusion::arrow::array::BinaryArray::from(borrowed),
                )))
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
            StrFunction::CheckLength => {
                // `INSERT` reaches the Delta provider without passing through
                // `catalog::write_batches`, so the declared `VARCHAR(n)` limit is
                // enforced here, on the value itself.
                let values = text_column(&arrays[0])?;
                let limits = int_column(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    let Some(value) = values.value(row) else {
                        output.push(None);
                        continue;
                    };
                    if let Some(limit) = limits.value(row) {
                        let limit = limit.max(0) as usize;
                        if value.chars().count() > limit {
                            return Err(crate::error::EmulatorError::too_long_datafusion(
                                &truncate_for_message(value),
                            ));
                        }
                    }
                    output.push(Some(value.to_string()));
                }
                text_output(output, &arrays[0])
            }
            StrFunction::ArrayToString => {
                let arrays_arg = text_column(&arrays[0])?;
                let separators = text_column(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(match (arrays_arg.value(row), separators.value(row)) {
                        (Some(array), Some(separator)) => Some(array_to_string(array, separator)?),
                        _ => None,
                    });
                }
                text_output(output, &arrays[1])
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

/// `ARRAY_TO_STRING`: `functions/array_to_string` — a NULL element becomes an
/// empty string, and non-string elements render as their JSON text.
fn array_to_string(array: &str, separator: &str) -> Result<String> {
    let value = crate::model::json::parse(array)
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    let serde_json::Value::Array(items) = value else {
        return Err(DataFusionError::Execution(format!(
            "ARRAY_TO_STRING expects an ARRAY, got {}",
            crate::model::json::type_name(&value)
        )));
    };
    let parts = items
        .iter()
        .map(|item| match item {
            serde_json::Value::Null => String::new(),
            serde_json::Value::String(text) => text.clone(),
            other => crate::model::json::canonical(other),
        })
        .collect::<Vec<_>>();
    Ok(parts.join(separator))
}

/// Cache of compiled patterns for one UDF invocation: a scan can evaluate the
/// same pattern on every row, and POSIX compilation is the expensive part.
#[derive(Default)]
struct RegexCache {
    cache: HashMap<(String, str_semantics::RegexOptions), regex::Regex>,
}

/// Bound on the number of matches `REGEXP_SUBSTR_ALL` will materialise.
const MAX_REGEXP_MATCHES: usize = 1_000_000;

/// A scan over a *pattern column* can present as many distinct patterns as
/// rows, so the cache is capped; hitting the cap drops it rather than growing.
const REGEX_CACHE_LIMIT: usize = 64;

impl RegexCache {
    fn get(
        &mut self,
        pattern: &str,
        options: str_semantics::RegexOptions,
    ) -> Result<&regex::Regex> {
        let key = (pattern.to_string(), options);
        if !self.cache.contains_key(&key) {
            if self.cache.len() >= REGEX_CACHE_LIMIT {
                self.cache.clear();
            }
            let compiled = str_semantics::compile_regex(pattern, options)
                .map_err(DataFusionError::Execution)?;
            self.cache.insert(key.clone(), compiled);
        }
        Ok(self.cache.get(&key).expect("just inserted"))
    }
}

/// `regex_parameters` for one row: `None` when the argument is NULL.
fn regex_options(
    parameters: &Option<TextColumn<'_>>,
    row: usize,
) -> Result<Option<str_semantics::RegexOptions>> {
    match optional_value(parameters, row) {
        Some(None) => Ok(None),
        Some(Some(text)) => str_semantics::parse_regex_parameters(text)
            .map(Some)
            .map_err(DataFusionError::Execution),
        None => Ok(Some(str_semantics::RegexOptions::default())),
    }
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

/// Walk every match of `regex` at or after 1-based `position`, calling `visit`
/// with each capture set. Returns `false` from `visit` to stop early.
///
/// Iterating instead of collecting matters: `REGEXP_COUNT('aaaa…', 'a')` over a
/// large subject would otherwise allocate one `Captures` per character.
fn for_each_capture<'t>(
    regex: &regex::Regex,
    subject: &'t str,
    position: i64,
    mut visit: impl FnMut(&regex::Captures<'t>) -> bool,
) {
    let Some(start) = str_semantics::char_to_byte(subject, position) else {
        return;
    };
    let mut at = start;
    while at <= subject.len() {
        let Some(captures) = regex.captures_at(subject, at) else {
            return;
        };
        let Some(whole) = captures.get(0) else {
            return;
        };
        // A zero-width match would loop forever; step one character.
        let next = if whole.end() == whole.start() {
            match subject[whole.end()..].chars().next() {
                Some(character) => whole.end() + character.len_utf8(),
                None => {
                    visit(&captures);
                    return;
                }
            }
        } else {
            whole.end()
        };
        if !visit(&captures) {
            return;
        }
        at = next;
    }
}

fn count_matches(regex: &regex::Regex, subject: &str, position: i64) -> i64 {
    let mut count = 0i64;
    for_each_capture(regex, subject, position, |_| {
        count += 1;
        true
    });
    count
}

/// Byte span of the part of a match the caller asked for: an explicit
/// `group_num`, else the first group when `e` is set, else the whole match.
///
/// `functions/regexp_substr`: "If `e` is specified but a `group_num` is not also
/// specified, then `group_num` defaults to 1. If there is no sub-expression in
/// the pattern, REGEXP_SUBSTR behaves as if `e` was not set."
fn extraction_span(
    captures: &regex::Captures<'_>,
    group: Option<i64>,
    options: str_semantics::RegexOptions,
) -> Option<(usize, usize)> {
    if let Some(group) = group.filter(|group| *group >= 1) {
        return captures
            .get(group as usize)
            .map(|matched| (matched.start(), matched.end()));
    }
    if options.extract
        && let Some(first) = captures.get(1)
    {
        return Some((first.start(), first.end()));
    }
    captures.get(0).map(|whole| (whole.start(), whole.end()))
}

/// Byte span of the `occurrence`-th match (1-based) at or after `position`.
fn nth_match(
    regex: &regex::Regex,
    subject: &str,
    position: i64,
    occurrence: i64,
    group: Option<i64>,
    options: str_semantics::RegexOptions,
) -> Option<(usize, usize)> {
    if occurrence < 1 {
        return None;
    }
    let wanted = (occurrence - 1) as usize;
    let mut span = None;
    let mut seen = 0usize;
    for_each_capture(regex, subject, position, |captures| {
        if seen == wanted {
            span = extraction_span(captures, group, options);
            return false;
        }
        seen += 1;
        true
    });
    span
}

/// Translate Snowflake replacement back-references (`\\1`, `\1`) into the
/// form the regex crate expands, and neutralise a literal `$`.
fn expand_replacement(replacement: &str) -> String {
    let characters: Vec<char> = replacement.chars().collect();
    let mut output = String::with_capacity(replacement.len());
    let mut index = 0;
    while index < characters.len() {
        match characters[index] {
            '$' => {
                output.push_str("$$");
                index += 1;
            }
            '\\' => match characters.get(index + 1) {
                Some(next) if next.is_ascii_digit() => {
                    output.push_str("${");
                    output.push(*next);
                    output.push('}');
                    index += 2;
                }
                Some(next) => {
                    // Includes `\\`: the escaped character stands alone.
                    output.push(*next);
                    index += 2;
                }
                None => {
                    index += 1;
                }
            },
            character => {
                output.push(character);
                index += 1;
            }
        }
    }
    output
}

/// `REGEXP_REPLACE`: `occurrence = 0` replaces every match (`functions/regexp_replace`),
/// any other value replaces exactly that occurrence, counting from `position`.
fn replace_matches(
    regex: &regex::Regex,
    subject: &str,
    replacement: &str,
    position: i64,
    occurrence: i64,
) -> Result<String, String> {
    let expanded = expand_replacement(replacement);
    let start = str_semantics::char_to_byte(subject, position).unwrap_or(subject.len());
    let mut output = String::with_capacity(subject.len() + replacement.len());
    output.push_str(&subject[..start]);
    let mut last = start;
    let mut index = 0i64;
    for_each_capture(regex, subject, position, |captures| {
        let Some(whole) = captures.get(0) else {
            return false;
        };
        let replace = occurrence == 0 || index + 1 == occurrence;
        if replace {
            output.push_str(&subject[last..whole.start()]);
            captures.expand(&expanded, &mut output);
            last = whole.end();
            if output.len() as u64 > MAX_TEXT_BYTES {
                return false;
            }
        }
        index += 1;
        // With a fixed occurrence, nothing after it can match.
        occurrence == 0 || index < occurrence
    });
    if output.len() as u64 > MAX_TEXT_BYTES {
        return Err(format!(
            "REGEXP_REPLACE result exceeds the {MAX_TEXT_BYTES}-byte limit"
        ));
    }
    output.push_str(&subject[last..]);
    Ok(output)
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
        DataType::Float32 => collect_numeric::<Float32Type>(array, |value| render(&value))?,
        DataType::Float64 => collect_numeric::<Float64Type>(array, |value| render(&value))?,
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
        StrFunction::ToChar,
        StrFunction::ToBinary,
        StrFunction::TryToBinary,
        StrFunction::CollateUnsupported,
        StrFunction::Repeat,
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
        StrFunction::Ascii
        | StrFunction::Unicode
        | StrFunction::Position
        | StrFunction::RegexpCount
        | StrFunction::RegexpInstr => Some(SnowflakeType::Integer),
        StrFunction::Rlike | StrFunction::Like | StrFunction::ILike => Some(SnowflakeType::Boolean),
        StrFunction::RegexpSubstrAll | StrFunction::Split | StrFunction::StrtokToArray => {
            Some(SnowflakeType::Array)
        }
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
        // A numeric format model is rejected rather than ignored.
        assert!(
            run(
                StrFunction::ToChar,
                vec![
                    Arc::new(Int64Array::from(vec![Some(42)])) as Arc<dyn Array>,
                    strings(vec![Some("999")]),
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
