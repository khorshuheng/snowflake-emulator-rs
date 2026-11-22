use datafusion::common::{ParamValues, ScalarValue};
use serde_json::Value;

use crate::error::EmulatorError;

const SEMI_STRUCTURED: [&str; 3] = ["VARIANT", "OBJECT", "ARRAY"];

#[derive(Debug, Clone)]
pub struct BindEntry {
    pub type_name: String,
    pub value: Value,
}

#[derive(Debug, Clone)]
pub enum DecodedBindings {
    None,
    Positional(Vec<BindEntry>),
    Named(Vec<(String, BindEntry)>),
    Batch(Vec<Vec<BindEntry>>),
}

pub fn decode_bindings(bindings: Option<&Value>) -> Result<DecodedBindings, EmulatorError> {
    let Some(Value::Object(bindings)) = bindings else {
        return Ok(DecodedBindings::None);
    };
    if bindings.is_empty() {
        return Ok(DecodedBindings::None);
    }

    let entries: Vec<(String, BindEntry)> = bindings
        .iter()
        .map(|(key, value)| {
            let entry = parse_entry(value);
            (key.clone(), entry)
        })
        .collect();

    let all_positional = entries.iter().all(|(key, _)| key.parse::<usize>().is_ok());
    if !all_positional {
        return Ok(DecodedBindings::Named(entries));
    }

    let mut ordered = entries;
    ordered.sort_by_key(|(key, _)| key.parse::<usize>().unwrap_or(0));

    let array_columns = ordered
        .iter()
        .map(|(_, entry)| is_array_column(entry))
        .collect::<Vec<_>>();
    if array_columns.iter().any(|value| *value) {
        if !array_columns.iter().all(|value| *value) {
            return Err(EmulatorError::Sql(
                "Array binding must provide a list value for every column".to_string(),
            ));
        }
        let columns: Vec<Vec<BindEntry>> = ordered
            .into_iter()
            .map(|(_, entry)| {
                let Value::Array(values) = entry.value else {
                    return Vec::new();
                };
                values
                    .into_iter()
                    .map(|value| BindEntry {
                        type_name: entry.type_name.clone(),
                        value,
                    })
                    .collect()
            })
            .collect();
        let row_count = columns.first().map(Vec::len).unwrap_or(0);
        if columns.iter().any(|column| column.len() != row_count) {
            return Err(EmulatorError::Sql(
                "Array binding columns have mismatched lengths".to_string(),
            ));
        }
        let mut batch = Vec::with_capacity(row_count);
        for row in 0..row_count {
            batch.push(
                columns
                    .iter()
                    .map(|column| column[row].clone())
                    .collect::<Vec<_>>(),
            );
        }
        return Ok(DecodedBindings::Batch(batch));
    }

    Ok(DecodedBindings::Positional(
        ordered.into_iter().map(|(_, entry)| entry).collect(),
    ))
}

fn parse_entry(value: &Value) -> BindEntry {
    let type_name = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("TEXT")
        .to_uppercase();
    let value = value.get("value").cloned().unwrap_or(Value::Null);
    BindEntry { type_name, value }
}

fn is_array_column(entry: &BindEntry) -> bool {
    matches!(entry.value, Value::Array(_)) && !SEMI_STRUCTURED.contains(&entry.type_name.as_str())
}

pub fn positional_params(entries: &[BindEntry]) -> Result<ParamValues, EmulatorError> {
    let values = entries
        .iter()
        .map(to_scalar)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ParamValues::from(values))
}

pub fn named_params(entries: &[(String, BindEntry)]) -> Result<ParamValues, EmulatorError> {
    let values = entries
        .iter()
        .map(|(name, entry)| Ok((name.clone(), to_scalar(entry)?)))
        .collect::<Result<Vec<_>, EmulatorError>>()?;
    Ok(ParamValues::from(values))
}

fn to_scalar(entry: &BindEntry) -> Result<ScalarValue, EmulatorError> {
    if entry.value.is_null() {
        return Ok(ScalarValue::Null);
    }
    match entry.type_name.as_str() {
        "FIXED" | "NUMBER" | "DECIMAL" => fixed_scalar(&entry.value),
        "REAL" | "FLOAT" | "DOUBLE" => real_scalar(&entry.value),
        "BOOLEAN" => Ok(ScalarValue::Boolean(Some(
            entry.value.as_bool().unwrap_or_else(|| {
                entry
                    .value
                    .as_str()
                    .map(|value| value.eq_ignore_ascii_case("true") || value == "1")
                    .unwrap_or(false)
            }),
        ))),
        "DATE" => date_scalar(&entry.value),
        "TIME" => time_scalar(&entry.value),
        "TIMESTAMP_NTZ" => timestamp_scalar(&entry.value, false),
        "TIMESTAMP_LTZ" | "TIMESTAMP_TZ" => timestamp_scalar(&entry.value, true),
        "BINARY" => binary_scalar(&entry.value),
        _ => Ok(ScalarValue::Utf8(Some(value_as_string(&entry.value)))),
    }
}

fn fixed_scalar(value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    if let Ok(number) = text.parse::<i64>() {
        return Ok(ScalarValue::Int64(Some(number)));
    }
    if let Ok(number) = text.parse::<i128>() {
        return Ok(ScalarValue::Decimal128(Some(number), 38, 0));
    }
    Ok(ScalarValue::Utf8(Some(text)))
}

fn real_scalar(value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    match text.parse::<f64>() {
        Ok(number) => Ok(ScalarValue::Float64(Some(number))),
        Err(_) => Ok(ScalarValue::Utf8(Some(text))),
    }
}

fn date_scalar(value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    if let Ok(milliseconds) = text.parse::<i64>() {
        let days = (milliseconds / 86_400_000) as i32;
        return Ok(ScalarValue::Date32(Some(days)));
    }
    if let Ok(days) = text.parse::<i32>() {
        return Ok(ScalarValue::Date32(Some(days)));
    }
    Ok(ScalarValue::Utf8(Some(text)))
}

fn time_scalar(value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    if let Ok(nanoseconds) = text.parse::<i64>() {
        return Ok(ScalarValue::Time64Nanosecond(Some(nanoseconds)));
    }
    if let Some(nanoseconds) = parse_time_text(&text) {
        return Ok(ScalarValue::Time64Nanosecond(Some(nanoseconds)));
    }
    Ok(ScalarValue::Utf8(Some(text)))
}

/// `text` is padded to nine bytes below, so take nine **characters** there: a
/// bind value is arbitrary text, and slicing a multibyte fraction at byte 9
/// panicked.
fn parse_time_text(value: &str) -> Option<i64> {
    let (time, fraction) = value.split_once('.').unwrap_or((value, ""));
    let parts = time.split(':').collect::<Vec<_>>();
    if parts.len() != 3 {
        return None;
    }
    let hours = parts[0].parse::<i64>().ok()?;
    let minutes = parts[1].parse::<i64>().ok()?;
    let seconds = parts[2].parse::<i64>().ok()?;
    let mut text = fraction.to_string();
    while text.len() < 9 {
        text.push('0');
    }
    let nanos = text.chars().take(9).collect::<String>().parse::<i64>().ok()?;
    Some(((hours * 3600 + minutes * 60 + seconds) * 1_000_000_000) + nanos)
}

fn timestamp_scalar(value: &Value, with_timezone: bool) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    if let Ok(nanoseconds) = text.parse::<i64>() {
        let micros = nanoseconds / 1_000;
        let timezone = if with_timezone {
            Some("UTC".into())
        } else {
            None
        };
        return Ok(ScalarValue::TimestampMicrosecond(Some(micros), timezone));
    }
    if let Some((nanoseconds, _)) = text.split_once(' ')
        && let Ok(nanoseconds) = nanoseconds.parse::<i64>()
    {
        let timezone = if with_timezone {
            Some("UTC".into())
        } else {
            None
        };
        return Ok(ScalarValue::TimestampMicrosecond(
            Some(nanoseconds / 1_000),
            timezone,
        ));
    }
    Ok(ScalarValue::Utf8(Some(text)))
}

fn binary_scalar(value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    match hex::decode(&text) {
        Ok(bytes) => Ok(ScalarValue::Binary(Some(bytes))),
        Err(_) => Ok(ScalarValue::Utf8(Some(text))),
    }
}

fn value_as_string(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

pub fn rewrite_parameters(sql: &str) -> (String, usize) {
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len() + 16);
    let mut index = 0;
    let mut position = 0;
    let mut count = 0;
    let mut single_quote = false;
    let mut double_quote = false;
    let mut line_comment = false;
    let mut block_comment = false;

    while index < characters.len() {
        let character = characters[index];
        let next = characters.get(index + 1).copied();

        if line_comment {
            output.push(character);
            if character == '\n' {
                line_comment = false;
            }
            index += 1;
            continue;
        }
        if block_comment {
            output.push(character);
            if character == '*' && next == Some('/') {
                output.push('/');
                index += 2;
                block_comment = false;
            } else {
                index += 1;
            }
            continue;
        }
        if single_quote {
            output.push(character);
            if character == '\'' {
                if next == Some('\'') {
                    output.push('\'');
                    index += 2;
                    continue;
                }
                single_quote = false;
            }
            index += 1;
            continue;
        }
        if double_quote {
            output.push(character);
            if character == '"' {
                if next == Some('"') {
                    output.push('"');
                    index += 2;
                    continue;
                }
                double_quote = false;
            }
            index += 1;
            continue;
        }

        match character {
            '\'' => {
                single_quote = true;
                output.push(character);
                index += 1;
            }
            '"' => {
                double_quote = true;
                output.push(character);
                index += 1;
            }
            '-' if next == Some('-') => {
                line_comment = true;
                output.push(character);
                output.push('-');
                index += 2;
            }
            '/' if next == Some('*') => {
                block_comment = true;
                output.push(character);
                output.push('*');
                index += 2;
            }
            '?' => {
                count += 1;
                position += 1;
                output.push('$');
                output.push_str(&position.to_string());
                index += 1;
            }
            ':' if next == Some(':') => {
                output.push(':');
                output.push(':');
                index += 2;
            }
            ':' if next.map(is_identifier_start).unwrap_or(false)
                && !is_variant_path(&characters, index) =>
            {
                count += 1;
                let mut end = index + 1;
                while end < characters.len() && is_identifier_part(characters[end]) {
                    end += 1;
                }
                let name: String = characters[index + 1..end].iter().collect();
                output.push('$');
                output.push_str(&name);
                index = end;
            }
            '$' if next.map(is_identifier_start).unwrap_or(false) => {
                count += 1;
                let mut end = index + 1;
                while end < characters.len() && is_identifier_part(characters[end]) {
                    end += 1;
                }
                output.push('$');
                output.push_str(&characters[index + 1..end].iter().collect::<String>());
                index = end;
            }
            _ => {
                output.push(character);
                index += 1;
            }
        }
    }

    (output, count)
}

/// `v:a` is semi-structured traversal, not a named bind: the colon directly
/// follows a value expression (an identifier, a closing bracket/paren, or a
/// quoted identifier).
fn is_variant_path(characters: &[char], index: usize) -> bool {
    index > 0 && {
        let previous = characters[index - 1];
        is_identifier_part(previous) || matches!(previous, ')' | ']' | '"' | '\'')
    }
}

fn is_identifier_start(character: char) -> bool {
    character.is_ascii_alphabetic() || character == '_'
}

fn is_identifier_part(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

#[cfg(test)]
mod tests {
    use super::parse_time_text;

    #[test]
    fn a_time_text_fraction_is_taken_by_character() {
        assert_eq!(parse_time_text("12:00:00.5"), Some(12 * 3600 * 1_000_000_000 + 500_000_000));
        assert_eq!(
            parse_time_text("00:00:01.123456789123"),
            Some(1_000_000_000 + 123_456_789),
            "only the first nine digits are nanoseconds"
        );
        // A bind value is arbitrary text: a multibyte fraction used to panic on
        // the byte slice at index 9, and must answer "not a time" instead.
        assert_eq!(parse_time_text("12:00:00.ééééé"), None);
        assert_eq!(parse_time_text("12:00:00.é"), None);
        assert_eq!(parse_time_text("é:00:00"), None);
    }
}
