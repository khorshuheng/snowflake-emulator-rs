//! Canonical handling of semi-structured (`VARIANT` / `OBJECT` / `ARRAY`)
//! values.
//!
//! Semi-structured columns are stored as Arrow `Utf8` holding compact JSON
//! text. Every value that enters storage goes through [`canonical`], which
//! guarantees:
//!
//! * compact separators (no spaces),
//! * object keys sorted ascending (`serde_json`'s `Map` is a `BTreeMap` without
//!   `preserve_order`), so equal documents compare equal as text,
//! * no duplicate object keys (matching `PARSE_JSON`'s default behaviour).
//!
//! Fidelity limits: `serde_json::Number` is integer/`f64` backed, so values
//! with more than ~17 significant digits, or numbers that do not round-trip
//! through `f64`, lose precision. Snowflake would keep them decimal-exact.

use std::collections::BTreeSet;
use std::fmt;

use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::Value;

use crate::error::EmulatorError;

/// One step of a semi-structured path, e.g. `v:a.b[0]` → `Key("a")`,
/// `Key("b")`, `Index(0)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathSegment {
    Key(String),
    Index(usize),
}

/// The storage class Snowflake reports through `TYPEOF` for a JSON number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumberKind {
    Integer,
    Decimal,
    Double,
}

/// Maximum size of one semi-structured value (128 MB, per Snowflake's
/// `VARIANT`/`OBJECT`/`ARRAY` limit).
pub const MAX_DOCUMENT_BYTES: usize = 134_217_728;

/// The non-JSON type carried by a typed VARIANT scalar.
///
/// A VARIANT stores canonical JSON text, which has no spelling for a DATE,
/// TIME, TIMESTAMP or BINARY value. `to_variant` therefore tags those values
/// as a JSON string with a private prefix, and the tag is removed at every
/// display boundary, so a client still sees the ordinary JSON string. The tag
/// is derived from the Arrow type of the wrapped value; `TIMESTAMP_LTZ` and
/// `TIMESTAMP_TZ` share one Arrow type here, so both encode as `TimestampTz`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VariantTag {
    Date,
    Time,
    TimestampNtz,
    TimestampTz,
    Binary,
}

impl VariantTag {
    pub fn name(self) -> &'static str {
        match self {
            Self::Date => "DATE",
            Self::Time => "TIME",
            Self::TimestampNtz => "TIMESTAMP_NTZ",
            Self::TimestampTz => "TIMESTAMP_TZ",
            Self::Binary => "BINARY",
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "DATE" => Self::Date,
            "TIME" => Self::Time,
            "TIMESTAMP_NTZ" => Self::TimestampNtz,
            "TIMESTAMP_TZ" => Self::TimestampTz,
            "BINARY" => Self::Binary,
            _ => return None,
        })
    }
}

const VARIANT_TAG_PREFIX: &str = "\u{1}sf-variant:";
const VARIANT_TAG_SEPARATOR: char = '\u{2}';

/// The stored string content of a tagged VARIANT scalar.
pub fn tagged_string(tag: VariantTag, payload: &str) -> String {
    format!(
        "{VARIANT_TAG_PREFIX}{}{VARIANT_TAG_SEPARATOR}{payload}",
        tag.name()
    )
}

/// Split a stored tag off a VARIANT scalar's text, if it carries one.
pub fn split_tagged(text: &str) -> Option<(VariantTag, &str)> {
    let rest = text.strip_prefix(VARIANT_TAG_PREFIX)?;
    let (name, payload) = rest.split_once(VARIANT_TAG_SEPARATOR)?;
    Some((VariantTag::from_name(name)?, payload))
}

/// Escape a user-originated string that begins with the internal marker
/// character, so it cannot pose as a tagged scalar. The stored form prefixes a
/// second marker character; `unescape_user_string` reverses it on read.
pub fn escape_user_string(text: &str) -> String {
    if text.starts_with('\u{1}') {
        format!("\u{1}{text}")
    } else {
        text.to_string()
    }
}

pub fn unescape_user_string(text: &str) -> String {
    match text.strip_prefix("\u{1}\u{1}") {
        Some(rest) => format!("\u{1}{rest}"),
        None => text.to_string(),
    }
}

/// Escape every string value in a user-supplied document.
pub fn escape_user_value(value: &Value) -> Value {
    match value {
        Value::String(text) => Value::String(escape_user_string(text)),
        Value::Array(items) => Value::Array(items.iter().map(escape_user_value).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| (key.clone(), escape_user_value(value)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The text a typed variant displays with Snowflake's default output formats:
/// a TIME drops its fractional part under `HH24:MI:SS`, and timestamps carry a
/// three-digit fraction (`FF3`); DATE and BINARY keep their payload.
fn render_tag_payload(tag: VariantTag, payload: &str) -> String {
    match tag {
        VariantTag::Date | VariantTag::Binary => payload.to_string(),
        VariantTag::Time => payload
            .split_once('.')
            .map_or_else(|| payload.to_string(), |(seconds, _)| seconds.to_string()),
        VariantTag::TimestampNtz | VariantTag::TimestampTz => {
            let (base, fraction) = payload.split_once('.').unwrap_or((payload, ""));
            let mut fraction = fraction.chars().take(3).collect::<String>();
            while fraction.len() < 3 {
                fraction.push('0');
            }
            format!("{base}.{fraction}")
        }
    }
}

/// Drop every tag from a parsed document, replacing a tagged scalar with its
/// plain JSON string so display and `TO_JSON` see the value Snowflake shows.
pub fn untag(value: &Value) -> Value {
    match value {
        Value::String(text) => match split_tagged(text) {
            Some((tag, payload)) => Value::String(render_tag_payload(tag, payload)),
            None => Value::String(unescape_user_string(text)),
        },
        Value::Array(items) => Value::Array(items.iter().map(untag).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| (key.clone(), untag(value)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Canonical JSON text with internal type tags removed, for a value leaving the
/// engine (wire response, Arrow encoding, or an engine-level test read).
///
/// A scalar keeps the compact canonical spelling, while a whole document (an
/// object or array) is indented the way Snowflake prints one in a result
/// column. The stored form stays compact; only this rendering differs.
pub fn display_text(text: &str) -> String {
    // Ordinary variant text has no marker and is already canonical; a scalar
    // needs no parse, while a whole document still gets the indented rendering.
    if !text.contains("\\u0001") {
        if !(text.starts_with('{') || text.starts_with('[')) {
            return text.to_string();
        }
        return match serde_json::from_str::<Value>(text) {
            Ok(value) => pretty(&value),
            Err(_) => text.to_string(),
        };
    }
    match serde_json::from_str::<Value>(text) {
        Ok(value) => {
            let value = untag(&value);
            if value.is_object() || value.is_array() {
                pretty(&value)
            } else {
                canonical(&value)
            }
        }
        Err(_) => match split_tagged(text) {
            Some((tag, payload)) => render_tag_payload(tag, payload),
            None => unescape_user_string(text),
        },
    }
}

/// A document rendered with two-space indentation and Snowflake's canonical
/// number spelling, matching what a live account prints for a document cell.
fn pretty(value: &Value) -> String {
    let text = serde_json::to_string_pretty(value).unwrap_or_else(|_| "null".to_string());
    match canonicalise_numbers(&text) {
        std::borrow::Cow::Borrowed(_) => text,
        std::borrow::Cow::Owned(rewritten) => rewritten,
    }
}

/// Parse JSON text into a value, rejecting duplicate object keys.
pub fn parse(text: &str) -> Result<Value, EmulatorError> {
    reject_duplicate_keys(text)?;
    serde_json::from_str(text).map_err(|error| json_error(&error.to_string()))
}

/// Parse JSON text, returning `None` when it is not valid JSON.
pub fn try_parse(text: &str) -> Option<Value> {
    parse(text).ok()
}

/// Parse JSON text allowing duplicate object keys, keeping the last value of
/// each duplicated key. This is `PARSE_JSON(…, 'd')`; the default (`'s'`) is
/// [`parse`] [docs: `functions/parse_json#arguments`].
pub fn parse_last_wins(text: &str) -> Result<Value, EmulatorError> {
    serde_json::from_str(text).map_err(|error| json_error(&error.to_string()))
}

/// Canonical text form: compact, sorted keys, and Snowflake's number spelling.
pub fn canonical(value: &Value) -> String {
    let text = serde_json::to_string(value).unwrap_or_else(|_| "null".to_string());
    // Most documents hold plain integers and decimals already in canonical form;
    // only pay for a second buffer when a number actually changes.
    match canonicalise_numbers(&text) {
        std::borrow::Cow::Borrowed(_) => text,
        std::borrow::Cow::Owned(rewritten) => rewritten,
    }
}

/// Rewrite every JSON number to Snowflake's canonical spelling.
///
/// A live account prints `1.0` as `1`, `123.4500` as `123.45` and `1.2300e2` as
/// `123`, so numbers are held in their shortest plain-decimal form: no exponent,
/// no trailing fractional zeros, `-0` folded to `0`. String contents are left
/// untouched (an escape can look like a number), so the scan tracks whether it is
/// inside a string literal.
///
/// Borrows the input when no number needs rewriting, which is the common case for
/// a semi-structured value read back from storage.
pub fn canonicalise_numbers(text: &str) -> std::borrow::Cow<'_, str> {
    let mut output: Option<String> = None;
    let mut copied = 0usize;
    let mut inside_string = false;
    let mut escaped = false;
    let mut characters = text.char_indices().peekable();
    while let Some((index, character)) = characters.next() {
        if inside_string {
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                inside_string = false;
            }
            continue;
        }
        if character == '"' {
            inside_string = true;
            continue;
        }
        if character == '-' || character.is_ascii_digit() {
            let start = index;
            while let Some((_, next)) = characters.peek() {
                if next.is_ascii_digit() || matches!(next, '.' | 'e' | 'E' | '+' | '-') {
                    characters.next();
                } else {
                    break;
                }
            }
            let end = characters.peek().map_or(text.len(), |(index, _)| *index);
            let token = &text[start..end];
            if number_needs_rewrite(token) {
                let normalised = normalise_number(token);
                if normalised != token {
                    let buffer =
                        output.get_or_insert_with(|| String::with_capacity(text.len() + 8));
                    buffer.push_str(&text[copied..start]);
                    buffer.push_str(&normalised);
                    copied = end;
                }
            }
        }
    }
    match output {
        None => std::borrow::Cow::Borrowed(text),
        Some(mut buffer) => {
            buffer.push_str(&text[copied..]);
            std::borrow::Cow::Owned(buffer)
        }
    }
}

/// Whether a JSON number token can differ from its canonical spelling, so the
/// scan can skip the allocation for the ordinary `42` / `0.15` case.
fn number_needs_rewrite(token: &str) -> bool {
    if token.contains(['e', 'E']) {
        return true;
    }
    // `-0`, `-0.0`, `-0.000`: the sign of a zero is dropped.
    if let Some(body) = token.strip_prefix('-')
        && body.bytes().all(|byte| byte == b'0' || byte == b'.')
    {
        return true;
    }
    match token.split_once('.') {
        // `1.` cannot appear in valid JSON, but an empty fraction still means a
        // rewrite if it does.
        Some((_, fraction)) => fraction.is_empty() || fraction.ends_with('0'),
        // A plain integer is already canonical (`serde_json` cannot produce a
        // leading zero, which JSON forbids).
        None => false,
    }
}

/// `-1.2300e2` → `-123`, `0.000` → `0`, `1e0` → `1`.
///
/// Every step is a slice or a scan, never a repeated removal from the middle of a
/// buffer: a zero-padded number (`0.` followed by a million zeros) is ordinary
/// JSON, and stripping it must stay linear.
fn normalise_number(token: &str) -> String {
    let (negative, body) = match token.strip_prefix('-') {
        Some(body) => (true, body),
        None => (false, token),
    };
    let (mantissa, exponent) = match body.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().unwrap_or(0)),
        None => (body, 0),
    };
    let (integer, fraction) = match mantissa.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (mantissa, ""),
    };
    let spelled = format!("{integer}{fraction}");
    // Leading zeros carry no value.
    let digits = spelled.trim_start_matches('0');
    if digits.is_empty() {
        return "0".to_string();
    }
    let leading_zeros = spelled.len() - digits.len();
    let position = integer.len() as i32 + exponent - leading_zeros as i32;
    // Trailing zeros move into the exponent.
    let digits = digits.trim_end_matches('0');
    // A hostile exponent (`1e999999999`) must not be materialised: such a value
    // is outside Snowflake's number range anyway, so the token is left as
    // written and the size limit rejects it if it is genuinely too large. The
    // measure is the *added* width, not the total: a zero-padded fraction is
    // already as long as its canonical form, so it needs no guard. This runs
    // before the output buffer exists, so nothing large is allocated first.
    const MAX_ADDED_DIGITS: i64 = 4096;
    let added = if position <= 0 {
        -i64::from(position) - leading_zeros as i64
    } else if position as usize > digits.len() {
        i64::from(position) - digits.len() as i64
    } else {
        0
    };
    if added > MAX_ADDED_DIGITS {
        return token.to_string();
    }
    let mut output = String::with_capacity(
        usize::from(negative) + digits.len() + position.unsigned_abs() as usize + 2,
    );
    if negative {
        output.push('-');
    }
    if position <= 0 {
        output.push_str("0.");
        for _ in position..0 {
            output.push('0');
        }
        output.push_str(digits);
    } else if position as usize >= digits.len() {
        output.push_str(digits);
        for _ in digits.len()..position as usize {
            output.push('0');
        }
    } else {
        let split = position as usize;
        output.push_str(&digits[..split]);
        output.push('.');
        output.push_str(&digits[split..]);
    }
    output
}

/// Canonical text form, enforcing Snowflake's per-value size limit.
pub fn canonical_checked(value: &Value) -> Result<String, EmulatorError> {
    canonical_with_limit(value, MAX_DOCUMENT_BYTES)
}

fn canonical_with_limit(value: &Value, limit: usize) -> Result<String, EmulatorError> {
    let text = canonical(value);
    if text.len() > limit {
        return Err(EmulatorError::Sql(format!(
            "VARIANT value exceeds the maximum size of {} bytes",
            MAX_DOCUMENT_BYTES
        )));
    }
    Ok(text)
}

/// Canonicalise a JSON document held in a string. Returns `Ok(None)` for SQL
/// NULL-equivalent input: an empty or whitespace-only string, or SQL `NULL`.
pub fn canonical_document(text: &str) -> Result<Option<String>, EmulatorError> {
    if text.trim().is_empty() {
        return Ok(None);
    }
    let value = parse(text)?;
    Ok(Some(canonical(&value)))
}

/// Storage class of a JSON number: a fraction is a DECIMAL, otherwise INTEGER.
///
/// A live account classifies `1e0`/`1.912e2` as `DOUBLE` because it keeps the
/// binary-double representation; this store keeps the *canonical decimal* text
/// (`1`, `191.2`), so the class follows that shape and `DOUBLE` is never
/// reported. See `docs/semi-structured-types.md`, "Remaining deviations".
pub fn number_kind(value: &Value) -> Option<NumberKind> {
    let Value::Number(number) = value else {
        return None;
    };
    // The canonical spelling, so `1.0` (which renders as `1`) is INTEGER and
    // `1.5e-3` (which renders as `0.0015`) is DECIMAL.
    let text = normalise_number(&number.to_string());
    if text.contains('.') {
        return Some(NumberKind::Decimal);
    }
    Some(NumberKind::Integer)
}

/// Snowflake's `TYPEOF` spelling for a JSON value.
pub fn type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "NULL_VALUE",
        Value::Bool(_) => "BOOLEAN",
        Value::Number(_) => match number_kind(value) {
            Some(NumberKind::Integer) => "INTEGER",
            Some(NumberKind::Decimal) => "DECIMAL",
            Some(NumberKind::Double) => "DOUBLE",
            None => "VARCHAR",
        },
        Value::String(text) => match split_tagged(text) {
            Some((tag, _)) => tag.name(),
            None => "VARCHAR",
        },
        Value::Array(_) => "ARRAY",
        Value::Object(_) => "OBJECT",
    }
}

/// Text form of a value when Snowflake converts it to VARCHAR: a JSON string
/// loses its quotes, everything else keeps the canonical document text.
pub fn text_value(value: &Value) -> String {
    match value {
        Value::String(text) => match split_tagged(text) {
            Some((tag, payload)) => render_tag_payload(tag, payload),
            None => unescape_user_string(text),
        },
        other => canonical(other),
    }
}

/// Resolve a path against a JSON value. Missing keys and out-of-range indexes
/// return `None`; a JSON `null` value is returned as `Some(Value::Null)` so
/// callers can distinguish it from an absent element.
pub fn resolve<'a>(value: &'a Value, path: &[PathSegment]) -> Option<&'a Value> {
    let mut current = value;
    for segment in path {
        current = match (current, segment) {
            (Value::Object(map), PathSegment::Key(key)) => map.get(key)?,
            (Value::Array(items), PathSegment::Index(index)) => items.get(*index)?,
            _ => return None,
        };
    }
    Some(current)
}

/// Parse the canonical path grammar produced by the SQL rewriter:
/// `key.sub[0]['quoted key']`.
pub fn parse_path(text: &str) -> Result<Vec<PathSegment>, EmulatorError> {
    let characters = text.chars().collect::<Vec<_>>();
    let mut segments = Vec::new();
    let mut index = 0;
    let mut expect_key = true;
    while index < characters.len() {
        match characters[index] {
            // `GET_PATH` accepts `:` wherever `.` is allowed: the docs' own path
            // grammar example is `vehicle[0]:make` [docs:
            // `functions/get_path#usage-notes`].
            '.' | ':' if !expect_key => {
                expect_key = true;
                index += 1;
            }
            '[' => {
                index += 1;
                if characters.get(index) == Some(&'\'') || characters.get(index) == Some(&'"') {
                    let quote = characters[index];
                    index += 1;
                    let mut key = String::new();
                    while index < characters.len() {
                        let character = characters[index];
                        if character == '\\' && index + 1 < characters.len() {
                            key.push(characters[index + 1]);
                            index += 2;
                            continue;
                        }
                        if character == quote {
                            index += 1;
                            break;
                        }
                        key.push(character);
                        index += 1;
                    }
                    if characters.get(index) != Some(&']') {
                        return Err(EmulatorError::Sql(format!(
                            "invalid semi-structured path '{text}'"
                        )));
                    }
                    index += 1;
                    segments.push(PathSegment::Key(key));
                } else {
                    let mut digits = String::new();
                    while index < characters.len() && characters[index] != ']' {
                        digits.push(characters[index]);
                        index += 1;
                    }
                    if characters.get(index) != Some(&']') {
                        return Err(EmulatorError::Sql(format!(
                            "invalid semi-structured path '{text}'"
                        )));
                    }
                    index += 1;
                    let value = digits.trim().parse::<usize>().map_err(|_| {
                        EmulatorError::Sql(format!("invalid semi-structured path '{text}'"))
                    })?;
                    segments.push(PathSegment::Index(value));
                }
                expect_key = false;
            }
            _ if expect_key => {
                let mut key = String::new();
                while index < characters.len()
                    && characters[index] != '.'
                    && characters[index] != ':'
                    && characters[index] != '['
                {
                    key.push(characters[index]);
                    index += 1;
                }
                if key.is_empty() {
                    return Err(EmulatorError::Sql(format!(
                        "invalid semi-structured path '{text}'"
                    )));
                }
                segments.push(PathSegment::Key(key));
                expect_key = false;
            }
            _ => {
                return Err(EmulatorError::Sql(format!(
                    "invalid semi-structured path '{text}'"
                )));
            }
        }
    }
    Ok(segments)
}

pub fn json_error(message: &str) -> EmulatorError {
    EmulatorError::Sql(format!("Error parsing JSON: {message}"))
}

fn reject_duplicate_keys(text: &str) -> Result<(), EmulatorError> {
    serde_json::from_str::<NoDuplicateKeys>(text)
        .map(|_| ())
        .map_err(|error| json_error(&error.to_string()))
}

struct NoDuplicateKeys;

impl<'de> Deserialize<'de> for NoDuplicateKeys {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(NoDuplicateKeysVisitor)
    }
}

struct NoDuplicateKeysVisitor;

impl<'de> Visitor<'de> for NoDuplicateKeysVisitor {
    type Value = NoDuplicateKeys;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("any JSON value without duplicate object keys")
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(NoDuplicateKeys)
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(NoDuplicateKeys)
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(NoDuplicateKeys)
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(NoDuplicateKeys)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(NoDuplicateKeys)
    }

    fn visit_string<E: de::Error>(self, _: String) -> Result<Self::Value, E> {
        Ok(NoDuplicateKeys)
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(NoDuplicateKeys)
    }

    fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(NoDuplicateKeys)
    }

    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(NoDuplicateKeysVisitor)
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        while sequence.next_element::<NoDuplicateKeys>()?.is_some() {}
        Ok(NoDuplicateKeys)
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut seen = BTreeSet::new();
        while let Some(key) = map.next_key::<String>()? {
            // `serde_json`'s `arbitrary_precision` support transports numbers as
            // a map with a single magic key.
            if key == "$serde_json::private::Number" {
                map.next_value::<de::IgnoredAny>()?;
                return Ok(NoDuplicateKeys);
            }
            if !seen.insert(key.clone()) {
                return Err(de::Error::custom(format!(
                    "duplicate object attribute \"{key}\""
                )));
            }
            map.next_value::<NoDuplicateKeys>()?;
        }
        Ok(NoDuplicateKeys)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_sorts_keys_and_drops_whitespace() {
        let value = parse("{ \"b\": 1, \"a\": [1, 2] }").expect("valid json");
        assert_eq!(canonical(&value), "{\"a\":[1,2],\"b\":1}");
    }

    #[test]
    fn duplicate_keys_are_rejected() {
        let error = parse("{\"a\":1,\"a\":2}").expect_err("duplicate key");
        assert!(error.to_string().contains("duplicate object attribute"));
    }

    #[test]
    fn last_wins_allows_duplicate_keys() {
        // `PARSE_JSON(…, 'd')` keeps the last value of a duplicated key
        // [docs: `functions/parse_json#arguments`].
        let value = parse_last_wins("{\"a\":1,\"a\":2}").expect("valid json");
        assert_eq!(canonical(&value), "{\"a\":2}");
    }

    #[test]
    fn empty_document_is_sql_null() {
        assert_eq!(canonical_document("   ").expect("ok"), None);
        assert_eq!(
            canonical_document("  {\"a\": 1} ").expect("ok"),
            Some("{\"a\":1}".to_string())
        );
    }

    #[test]
    fn resolves_dotted_and_indexed_paths() {
        let value = parse("{\"a\":{\"b\":[10,{\"c\":\"x\"}]}}").expect("valid json");
        let path = parse_path("a.b[1].c").expect("path");
        assert_eq!(
            resolve(&value, &path),
            Some(&Value::String("x".to_string()))
        );
        assert_eq!(resolve(&value, &parse_path("a.b[4]").expect("path")), None);
    }

    #[test]
    fn quoted_path_keys_keep_special_characters() {
        let value = parse("{\"company name\":{\"a.b\":7}}").expect("valid json");
        let path = parse_path("['company name']['a.b']").expect("path");
        assert_eq!(resolve(&value, &path), Some(&Value::from(7)));
    }

    #[test]
    fn paths_accept_colon_separators() {
        // The docs' `GET_PATH` grammar example is `vehicle[0]:make`
        // [docs: `functions/get_path#usage-notes`].
        let value = parse("{\"a\":[{\"b\":1}],\"c\":{\"d\":2}}").expect("valid json");
        assert_eq!(
            resolve(&value, &parse_path("a[0]:b").expect("path")),
            Some(&Value::from(1))
        );
        assert_eq!(
            resolve(&value, &parse_path("c:d").expect("path")),
            Some(&Value::from(2))
        );
        // A quoted key keeps a literal colon.
        let value = parse("{\"a:b\":3}").expect("valid json");
        assert_eq!(
            resolve(&value, &parse_path("['a:b']").expect("path")),
            Some(&Value::from(3))
        );
    }

    #[test]
    fn json_null_is_distinct_from_absent() {
        let value = parse("{\"a\":null}").expect("valid json");
        assert_eq!(
            resolve(&value, &parse_path("a").expect("path")),
            Some(&Value::Null)
        );
        assert_eq!(resolve(&value, &parse_path("b").expect("path")), None);
    }

    #[test]
    fn type_names_follow_snowflake_spelling() {
        assert_eq!(type_name(&parse("null").unwrap()), "NULL_VALUE");
        assert_eq!(type_name(&parse("true").unwrap()), "BOOLEAN");
        assert_eq!(type_name(&parse("-17").unwrap()), "INTEGER");
        assert_eq!(type_name(&parse("123.12").unwrap()), "DECIMAL");
        // An exponent spelling is resolved to its canonical decimal (live keeps
        // a binary double and therefore reports DOUBLE — documented deviation).
        assert_eq!(type_name(&parse("1.912e2").unwrap()), "DECIMAL");
        assert_eq!(type_name(&parse("1.0").unwrap()), "INTEGER");
        assert_eq!(type_name(&parse("\"x\"").unwrap()), "VARCHAR");
        assert_eq!(type_name(&parse("[]").unwrap()), "ARRAY");
        assert_eq!(type_name(&parse("{}").unwrap()), "OBJECT");
    }

    #[test]
    fn oversized_documents_are_rejected() {
        let value = parse("{\"a\": \"0123456789\"}").expect("valid json");
        assert!(canonical_with_limit(&value, 10).is_err());
        assert!(canonical_with_limit(&value, 1024).is_ok());
    }

    #[test]
    fn text_value_strips_string_quotes() {
        assert_eq!(text_value(&parse("\"hello\"").unwrap()), "hello");
        assert_eq!(text_value(&parse("{\"a\":1}").unwrap()), "{\"a\":1}");
    }

    /// The canonical number spelling, which is what a live account prints
    /// (`TO_VARCHAR(PARSE_JSON('1.0'))` is `1`).
    #[test]
    fn numbers_take_snowflake_canonical_form() {
        for (input, canonical) in [
            ("1.0", "1"),
            ("1.00", "1"),
            ("-0.0", "0"),
            ("-0", "0"),
            ("123.4500", "123.45"),
            ("1e0", "1"),
            ("1e2", "100"),
            ("1.2300e2", "123"),
            ("1.5e-3", "0.0015"),
            ("0.0015", "0.0015"),
            (
                "123456789012345678901234567890",
                "123456789012345678901234567890",
            ),
        ] {
            assert_eq!(canonicalise_numbers(input), canonical, "{input}");
        }
        // A string keeps its contents, whatever they look like.
        assert_eq!(
            canonicalise_numbers(r#"{"a":"1.0","b":[1.0]}"#),
            r#"{"a":"1.0","b":[1]}"#
        );
        // Nothing to rewrite borrows the input.
        assert!(matches!(
            canonicalise_numbers(r#"{"a":1,"b":[0.15,"x"]}"#),
            std::borrow::Cow::Borrowed(_)
        ));
        // A hostile exponent is left as written rather than materialised.
        assert_eq!(canonicalise_numbers("1e999999999"), "1e999999999");
    }

    /// Stripping leading zeros must stay linear: a zero-padded number is ordinary
    /// JSON, and removing each zero from the front of a buffer makes a
    /// 20 000-digit one take a second per pass.
    #[test]
    fn zero_padded_numbers_are_canonicalised_in_linear_time() {
        let zeros = "0".repeat(20_000);
        let input = format!("0.{zeros}1");
        let started = std::time::Instant::now();
        let canonical = canonicalise_numbers(&input);
        assert_eq!(canonical, input, "already canonical");
        assert!(
            started.elapsed() < std::time::Duration::from_millis(500),
            "canonicalising 20 000 zeros took {:?}",
            started.elapsed()
        );
        // With a trailing zero the value does change, and still fits the guard.
        let input = format!("0.{zeros}10");
        assert_eq!(canonicalise_numbers(&input), format!("0.{zeros}1"));
    }

    #[test]
    fn typed_variant_tags_round_trip_and_display_unwraps() {
        let tagged = tagged_string(VariantTag::Date, "2024-10-10");
        assert_eq!(
            split_tagged(&tagged),
            Some((VariantTag::Date, "2024-10-10"))
        );
        assert_eq!(split_tagged("2024-10-10"), None);
        let value = Value::Object(
            [("d".to_string(), Value::String(tagged))]
                .into_iter()
                .collect(),
        );
        assert_eq!(
            type_name(&Value::String(tagged_string(VariantTag::Time, "12:00:00"))),
            "TIME"
        );
        assert_eq!(
            display_text(&canonical(&value)),
            "{\n  \"d\": \"2024-10-10\"\n}"
        );
        assert_eq!(text_value(&value["d"]), "2024-10-10");
    }

    #[test]
    fn escaped_user_strings_do_not_pose_as_tags_and_display_uses_default_formats() {
        let marker = tagged_string(VariantTag::Date, "2020-01-01");
        let escaped = escape_user_string(&marker);
        assert_ne!(escaped, marker);
        assert_eq!(split_tagged(&escaped), None);
        assert_eq!(type_name(&Value::String(escaped.clone())), "VARCHAR");
        assert_eq!(text_value(&Value::String(escaped.clone())), marker);
        assert_eq!(untag(&Value::String(escaped)), Value::String(marker));

        let time = Value::String(tagged_string(VariantTag::Time, "20:57:01.123456789"));
        assert_eq!(text_value(&time), "20:57:01");
        let timestamp = Value::String(tagged_string(
            VariantTag::TimestampNtz,
            "2024-10-10 12:34:56",
        ));
        assert_eq!(text_value(&timestamp), "2024-10-10 12:34:56.000");
    }
}
