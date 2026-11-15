//! Snowflake identifier naming.
//!
//! Snowflake folds unquoted identifiers to upper case and keeps quoted
//! identifiers exactly as written. The emulator stores tables and columns under
//! a lower-cased *key* (so `MixedCase`, `MIXEDCASE`, and `"MixedCase"` all reach
//! the same object) and keeps the Snowflake-visible *display* name alongside it.

use datafusion::sql::sqlparser::ast::{Ident, ObjectName, ObjectNamePart};

/// Snowflake-visible form of an identifier: quoted identifiers keep their case,
/// unquoted identifiers are upper-cased.
pub fn display_ident(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_uppercase(),
    }
}

/// Storage key for an identifier: always lower case.
pub fn key_ident(ident: &Ident) -> String {
    ident.value.to_lowercase()
}

pub fn idents(name: &ObjectName) -> Vec<&Ident> {
    name.0.iter().filter_map(ObjectNamePart::as_ident).collect()
}

/// Snowflake-visible form of a possibly qualified name.
pub fn display_object_name(name: &ObjectName) -> String {
    idents(name)
        .into_iter()
        .map(display_ident)
        .collect::<Vec<_>>()
        .join(".")
}

/// Snowflake-visible form of the last part of a qualified name.
pub fn display_object_last(name: &ObjectName) -> String {
    idents(name)
        .last()
        .map(|ident| display_ident(ident))
        .unwrap_or_default()
}
