use std::ops::ControlFlow;

use chrono::{DateTime, Duration};
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::sql::sqlparser::ast::{
    CastKind, DataType as SqlDataType, Expr, Ident, ObjectName, SetExpr, Statement,
    Value as SqlValue, VisitMut, VisitorMut,
};
use serde_json::Value;

/// Prefix used for the internal placeholder names a positional bind is given.
///
/// The AST-level rewriter gives every client placeholder a stable identity
/// before query rewrites can duplicate an expression. Positional placeholders
/// cannot use `$1`, `$2`, ... because Snowflake also reads `$1` as a column
/// position (stage columns and `VALUES` columns); a named internal placeholder
/// keeps the two apart while the query is rewritten.
pub const POSITIONAL_PLACEHOLDER_PREFIX: &str = "__sfemu_bind_";

fn positional_placeholder_name(position: usize) -> String {
    format!("{POSITIONAL_PLACEHOLDER_PREFIX}{position}")
}

/// Rewrite client placeholders in a parsed statement to the stable form the
/// planner executes.
///
/// `?` (and `?N`) become internal named placeholders numbered in statement
/// order; `:1` becomes the internal placeholder for binding 1; `:name` becomes
/// the named placeholder `$name`. Existing `$<n>` column positions and session
/// `$<name>` references are left alone. Running this before the query rewrites
/// means a rewrite that duplicates an expression duplicates the same placeholder
/// identity, so one client binding still supplies every copy.
pub fn normalize_placeholders(statement: &mut Statement) {
    struct Normalizer<'a> {
        next_positional: &'a mut usize,
        numeric: bool,
    }

    impl VisitorMut for Normalizer<'_> {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::Value(value) = expr else {
                return ControlFlow::Continue(());
            };
            let SqlValue::Placeholder(placeholder) = &mut value.value else {
                return ControlFlow::Continue(());
            };
            normalize_placeholder(placeholder, self.next_positional, self.numeric);
            ControlFlow::Continue(())
        }
    }

    fn normalize_placeholder(placeholder: &mut String, next: &mut usize, numeric: bool) {
        let Some(rest) = placeholder.strip_prefix('?') else {
            if let Some(rest) = placeholder.strip_prefix(':') {
                if !rest.is_empty() && rest.chars().all(|character| character.is_ascii_digit()) {
                    match rest.parse::<usize>() {
                        Ok(0) => *placeholder = "$0".to_string(),
                        Ok(position) if numeric => *placeholder = format!("${position}"),
                        Ok(position) => {
                            *placeholder = format!("${}", positional_placeholder_name(position));
                        }
                        Err(_) => *placeholder = format!("${rest}"),
                    }
                } else {
                    *placeholder = format!("${rest}");
                }
            }
            return;
        };
        if rest.is_empty() {
            *next += 1;
            *placeholder = if numeric {
                format!("${next}")
            } else {
                format!("${}", positional_placeholder_name(*next))
            };
        } else if rest.chars().all(|character| character.is_ascii_digit()) {
            match rest.parse::<usize>() {
                Ok(0) => *placeholder = "$0".to_string(),
                Ok(position) if numeric => *placeholder = format!("${position}"),
                Ok(position) => {
                    *placeholder = format!("${}", positional_placeholder_name(position));
                }
                Err(_) => *placeholder = format!("$?{rest}"),
            }
        }
    }

    // DataFusion reads a placeholder inside INSERT ... VALUES as a positional
    // `$N` during insert type inference, including one inside a rewrite wrapper
    // such as the BINARY decoder, so that shape keeps numeric names. Every other
    // statement uses the internal named placeholder so it cannot collide with a
    // Snowflake `$N` column position.
    let numeric = matches!(
        statement,
        Statement::Insert(insert)
            if insert
                .source
                .as_deref()
                .is_some_and(|source| matches!(source.body.as_ref(), SetExpr::Values(_)))
    );
    let mut next = 0;
    let mut normalizer = Normalizer {
        next_positional: &mut next,
        numeric,
    };
    let _ = statement.visit(&mut normalizer);
}

/// Replace a typed `TIMESTAMP_TZ` bind with the cast expression the planner
/// already understands, preserving both the instant and the encoded offset.
///
/// An Arrow timestamp scalar carries only an instant and a zone name, while a
/// Snowflake `TIMESTAMP_TZ` value carries a fixed minute offset per value. The
/// engine's timestamp-with-zone rewrites already carry that offset when they see
/// a `CAST('... +hh:mm' AS TIMESTAMP_TZ)` expression, so a typed bind is inlined
/// as that expression instead of being handed to DataFusion as a UTC scalar.
pub fn inline_typed_placeholders<T: VisitMut>(
    node: &mut T,
    bindings: Option<&Value>,
) -> Result<(), EmulatorError> {
    let decoded = decode_bindings(bindings)?;
    let (positional, named) = match &decoded {
        DecodedBindings::Positional(entries) => (Some(entries.as_slice()), None),
        DecodedBindings::Named(entries) => (None, Some(entries.as_slice())),
        DecodedBindings::None | DecodedBindings::Batch(_) => (None, None),
    };
    if positional.is_none() && named.is_none() {
        return Ok(());
    }

    struct Inliner<'a> {
        positional: Option<&'a [BindEntry]>,
        named: Option<&'a [(String, BindEntry)]>,
        error: Option<EmulatorError>,
    }

    impl VisitorMut for Inliner<'_> {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::Value(value) = expr else {
                return ControlFlow::Continue(());
            };
            let SqlValue::Placeholder(placeholder) = &value.value else {
                return ControlFlow::Continue(());
            };
            let Some(rest) = placeholder.strip_prefix('$') else {
                return ControlFlow::Continue(());
            };
            let entry = if let Some(position) = rest
                .strip_prefix(POSITIONAL_PLACEHOLDER_PREFIX)
                .and_then(|position| position.parse::<usize>().ok())
            {
                self.positional
                    .and_then(|entries| entries.get(position.wrapping_sub(1)))
            } else {
                self.named.and_then(|entries| {
                    entries
                        .iter()
                        .find(|(name, _)| name == rest)
                        .map(|(_, entry)| entry)
                })
            };
            let Some(entry) = entry else {
                return ControlFlow::Continue(());
            };
            match timestamp_tz_expression(entry) {
                Ok(Some(replacement)) => *expr = replacement,
                Ok(None) => {}
                Err(error) => {
                    self.error = Some(error);
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        }
    }

    let mut inliner = Inliner {
        positional,
        named,
        error: None,
    };
    let _ = node.visit(&mut inliner);
    match inliner.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn timestamp_tz_expression(entry: &BindEntry) -> Result<Option<Expr>, EmulatorError> {
    if entry.type_name != "TIMESTAMP_TZ" {
        return Ok(None);
    }
    let data_type = SqlDataType::Custom(
        ObjectName::from(vec![Ident::new("TIMESTAMP_TZ")]),
        Vec::new(),
    );
    if entry.value.is_null() {
        return Ok(Some(Expr::Cast {
            kind: CastKind::Cast,
            expr: Box::new(Expr::Value(SqlValue::Null.into())),
            data_type,
            format: None,
            array: false,
        }));
    }
    let text = value_as_string(&entry.value);
    let (nanos, encoded) = text
        .split_once(' ')
        .ok_or_else(|| EmulatorError::Sql(format!("invalid TIMESTAMP_TZ binding '{text}'")))?;
    let nanos = nanos
        .parse::<i64>()
        .map_err(|_| EmulatorError::Sql(format!("invalid TIMESTAMP_TZ binding '{text}'")))?;
    let encoded = encoded
        .parse::<i64>()
        .map_err(|_| EmulatorError::Sql(format!("invalid TIMESTAMP_TZ binding '{text}'")))?;
    let micros = nanos.div_euclid(1_000);
    let offset_minutes = encoded
        .checked_sub(1440)
        .and_then(|offset| i32::try_from(offset).ok())
        .ok_or_else(|| EmulatorError::Sql(format!("invalid TIMESTAMP_TZ binding '{text}'")))?;
    let instant = DateTime::from_timestamp_micros(micros).unwrap_or_default();
    let local = instant + Duration::minutes(i64::from(offset_minutes));
    let sign = if offset_minutes < 0 { '-' } else { '+' };
    let absolute = offset_minutes.unsigned_abs();
    let rendered = format!(
        "{} {}{:02}:{:02}",
        local.format("%Y-%m-%d %H:%M:%S%.6f"),
        sign,
        absolute / 60,
        absolute % 60
    );
    Ok(Some(Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(Expr::Value(SqlValue::SingleQuotedString(rendered).into())),
        data_type,
        format: None,
        array: false,
    }))
}

use crate::catalog::parse_time_nanos;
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
    let mut values = Vec::with_capacity(entries.len() * 2);
    for (index, entry) in entries.iter().enumerate() {
        let scalar = to_scalar(entry)?;
        let position = index + 1;
        values.push((position.to_string(), scalar.clone()));
        values.push((positional_placeholder_name(position), scalar));
    }
    Ok(ParamValues::from(values))
}

pub fn named_params(entries: &[(String, BindEntry)]) -> Result<ParamValues, EmulatorError> {
    let values = entries
        .iter()
        .map(|(name, entry)| Ok((name.clone(), to_scalar(entry)?)))
        .collect::<Result<Vec<_>, EmulatorError>>()?;
    Ok(ParamValues::from(values))
}

/// Re-encode positional bind entries in the wire shape the request used, so a
/// rewrite that consumed some entries can hand the rest to the next planner.
pub fn encode_positional_bindings(entries: &[BindEntry]) -> Value {
    let mut bindings = serde_json::Map::new();
    for (index, entry) in entries.iter().enumerate() {
        bindings.insert(
            (index + 1).to_string(),
            serde_json::json!({ "type": entry.type_name, "value": entry.value }),
        );
    }
    Value::Object(bindings)
}

fn to_scalar(entry: &BindEntry) -> Result<ScalarValue, EmulatorError> {
    if entry.value.is_null() {
        return Ok(ScalarValue::Null);
    }
    match entry.type_name.as_str() {
        "FIXED" | "NUMBER" | "DECIMAL" => fixed_scalar(&entry.value),
        "DECFLOAT" => Err(EmulatorError::Unsupported(
            crate::model::types::DECFLOAT_UNSUPPORTED.to_string(),
        )),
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

/// Break a decimal string into its unscaled value, precision and scale.
///
/// Handles the plain and exponent spellings a SQL API FIXED bind can carry,
/// keeping trailing fractional zeros in the scale the way a written numeric
/// literal does (`123.450` keeps scale 3). Snowflake's NUMBER precision and
/// scale cap at 38 and 37; a value outside that falls back to text until the
/// typed-value error pass rejects it.
fn decimal_parts(text: &str) -> Option<(i128, u8, i8)> {
    let text = text.trim();
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(index) => (&text[..index], text[index + 1..].parse::<i32>().ok()?),
        None => (text, 0),
    };
    let (negative, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, mantissa.strip_prefix('+').unwrap_or(mantissa)),
    };
    let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (integer.is_empty() && fraction.is_empty())
        || !integer.chars().all(|character| character.is_ascii_digit())
        || !fraction.chars().all(|character| character.is_ascii_digit())
    {
        return None;
    }
    let mut digits = format!("{integer}{fraction}");
    let mut scale = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
    if scale < 0 {
        digits.extend(std::iter::repeat_n('0', usize::try_from(-scale).ok()?));
        scale = 0;
    }
    let digits = digits.trim_start_matches('0');
    if digits.len() > 38 {
        return None;
    }
    let scale = u8::try_from(scale).ok()?;
    if scale > 37 {
        return None;
    }
    let unscaled = if digits.is_empty() {
        0
    } else {
        let value = digits.parse::<i128>().ok()?;
        if negative { -value } else { value }
    };
    let precision = u8::try_from(digits.len().max(usize::from(scale)).max(1)).ok()?;
    Some((unscaled, precision, scale as i8))
}

fn fixed_scalar(value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    if let Ok(number) = text.parse::<i64>() {
        return Ok(ScalarValue::Int64(Some(number)));
    }
    if let Ok(number) = text.parse::<i128>() {
        return Ok(ScalarValue::Decimal128(Some(number), 38, 0));
    }
    if let Some((number, precision, scale)) = decimal_parts(&text) {
        return Ok(ScalarValue::Decimal128(Some(number), precision, scale));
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

/// A typed time bind value: an integer of nanoseconds, or `HH:MM:SS[.fff]` text.
/// The text half is [`parse_time_nanos`], which is also what a statement literal
/// and a stored text value go through - one parser, so a fix lands once.
fn time_scalar(value: &Value) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    if let Ok(nanoseconds) = text.parse::<i64>() {
        return Ok(ScalarValue::Time64Nanosecond(Some(nanoseconds)));
    }
    if let Some(nanoseconds) = parse_time_nanos(&text) {
        return Ok(ScalarValue::Time64Nanosecond(Some(nanoseconds)));
    }
    Ok(ScalarValue::Utf8(Some(text)))
}

fn timestamp_scalar(value: &Value, with_timezone: bool) -> Result<ScalarValue, EmulatorError> {
    let text = value_as_string(value);
    if let Ok(nanoseconds) = text.parse::<i64>() {
        let micros = nanoseconds.div_euclid(1_000);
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
            Some(nanoseconds.div_euclid(1_000)),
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
        if character == '$'
            && let Some((content_start, delimiter)) = dollar_quote_start(&characters, index)
        {
            output.extend(&characters[index..content_start]);
            let mut cursor = content_start;
            while cursor < characters.len() {
                if cursor + delimiter.len() <= characters.len()
                    && characters[cursor..cursor + delimiter.len()] == delimiter[..]
                {
                    output.extend(&characters[cursor..cursor + delimiter.len()]);
                    cursor += delimiter.len();
                    break;
                }
                output.push(characters[cursor]);
                cursor += 1;
            }
            index = cursor;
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

/// The delimiter and content start of a dollar-quoted literal at `index`
/// (`$$…$$` or `$tag$…$tag$`), if the characters there start one.
///
/// The bind rewriter must copy the whole literal untouched: a `?` or `:name`
/// inside string data is data, not a placeholder. The tag grammar matches
/// `sqlparser`/Snowflake: an empty tag (`$$`) or `[A-Za-z0-9_]+`.
fn dollar_quote_start(characters: &[char], index: usize) -> Option<(usize, Vec<char>)> {
    if characters.get(index) != Some(&'$') {
        return None;
    }
    let mut end = index + 1;
    if characters.get(end) == Some(&'$') {
        return Some((end + 1, characters[index..=end].to_vec()));
    }
    while end < characters.len() && (characters[end].is_alphanumeric() || characters[end] == '_') {
        end += 1;
    }
    if end == index + 1 || characters.get(end) != Some(&'$') {
        return None;
    }
    Some((end + 1, characters[index..=end].to_vec()))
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
    use super::{ScalarValue, Value, time_scalar};

    fn time_of(value: Value) -> ScalarValue {
        time_scalar(&value).expect("a bind value always converts")
    }

    #[test]
    fn a_time_bind_value_takes_nine_fraction_characters() {
        assert_eq!(
            time_of("12:00:00.5".into()),
            ScalarValue::Time64Nanosecond(Some(12 * 3600 * 1_000_000_000 + 500_000_000))
        );
        assert_eq!(
            time_of("00:00:01.123456789123".into()),
            ScalarValue::Time64Nanosecond(Some(1_000_000_000 + 123_456_789)),
            "only the first nine digits are nanoseconds"
        );
        // A bind value is arbitrary text: a multibyte fraction is not a time, and
        // must not panic the request on a byte slice at index 9.
        for not_a_time in ["12:00:00.ééééé", "12:00:00.é", "é:00:00"] {
            assert_eq!(
                time_of(not_a_time.into()),
                ScalarValue::Utf8(Some(not_a_time.to_string())),
                "{not_a_time}"
            );
        }
    }
}
