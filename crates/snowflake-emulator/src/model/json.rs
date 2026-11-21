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

/// Canonical text form: compact, sorted keys.
pub fn canonical(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".to_string())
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

/// Storage class of a JSON number, following Snowflake's rules: scientific
/// notation is a DOUBLE, a fractional part is a DECIMAL, otherwise INTEGER.
pub fn number_kind(value: &Value) -> Option<NumberKind> {
    let Value::Number(number) = value else {
        return None;
    };
    let text = number.to_string();
    let has_exponent = text.contains('e') || text.contains('E');
    if has_exponent {
        return Some(NumberKind::Double);
    }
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
        Value::String(_) => "VARCHAR",
        Value::Array(_) => "ARRAY",
        Value::Object(_) => "OBJECT",
    }
}

/// Text form of a value when Snowflake converts it to VARCHAR: a JSON string
/// loses its quotes, everything else keeps the canonical document text.
pub fn text_value(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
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
        assert_eq!(type_name(&parse("1.912e2").unwrap()), "DOUBLE");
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
}
