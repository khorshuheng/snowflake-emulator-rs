//! Split and tokenise functions.
//!
//! `SPLIT` and `STRTOK` differ only in delimiter semantics (whole string versus
//! character set) and in whether empty tokens survive, so they share one module
//! and one dispatch predicate.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, StringArray};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::ColumnarValue;

use super::str_semantics;
use super::str_udf::{
    int_column, json_array, opt_int_column, opt_text_column, optional_value, text_column,
    text_output,
};

/// `ARRAY_TO_STRING`: `functions/array_to_string` — a NULL element becomes an
/// empty string, and non-string elements render as their JSON text.
pub(crate) fn array_to_string(arrays: &[ArrayRef], length: usize) -> Result<ColumnarValue> {
    let arrays_arg = text_column(&arrays[0])?;
    let separators = text_column(&arrays[1])?;
    let mut output = Vec::with_capacity(length);
    for row in 0..length {
        output.push(match (arrays_arg.value(row), separators.value(row)) {
            (Some(array), Some(separator)) => Some(array_to_string_value(array, separator)?),
            _ => None,
        });
    }
    text_output(output, &arrays[1])
}

/// `SPLIT` (`tokenize = false`) and `STRTOK_TO_ARRAY` (`tokenize = true`).
pub(crate) fn split_tokens(
    arrays: &[ArrayRef],
    length: usize,
    tokenize: bool,
) -> Result<ColumnarValue> {
    let values = text_column(&arrays[0])?;
    let delimiters = opt_text_column(arrays, 1)?;
    let defaults = tokenize;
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
        let parts = if !tokenize {
            str_semantics::split_all(value, &delimiter)
        } else {
            str_semantics::strtok_all(value, &delimiter)
        };
        output.push(Some(json_array(parts.into_iter().map(str::to_string))?));
    }
    Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
}

/// `SPLIT_PART`.
pub(crate) fn split_part(arrays: &[ArrayRef], length: usize) -> Result<ColumnarValue> {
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

/// `STRTOK`.
pub(crate) fn strtok(arrays: &[ArrayRef], length: usize) -> Result<ColumnarValue> {
    let values = text_column(&arrays[0])?;
    let delimiters = opt_text_column(arrays, 1)?;
    let parts = opt_int_column(arrays, 2)?;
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

/// Render one ARRAY value as text: a NULL element becomes an empty string, and
/// non-string elements render as their JSON text.
fn array_to_string_value(array: &str, separator: &str) -> Result<String> {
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
