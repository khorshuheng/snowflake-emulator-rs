//! `SHOW PARAMETERS` (`sql-reference/sql/show-parameters`).
//!
//! Lists the session parameters this emulator honours, with the columns a live
//! account sends: `key`, `value`, `default`, `level`, `description`, `type` —
//! all TEXT. `level` is empty when the session value is the default and
//! `SESSION` once it differs, which is how a live account reports where the
//! effective value came from.
//!
//! `sqlparser` keeps `SHOW PARAMETERS` and `SHOW PARAMETERS LIKE 'x'` as the same
//! shape (the pattern is dropped), so a single-statement request is recognised
//! from its text. Inside a batch the filter cannot be recovered; that case is
//! refused rather than answered with the wrong rows.

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use std::sync::Arc;
use uuid::Uuid;

use crate::engine::dt_format::DateTimeSettings;
use crate::engine::session::{DEFAULT_LOCK_TIMEOUT, Session};
use crate::engine::variables;
use crate::model::result::{QueryResult, StatementKind};
use crate::model::types::ResultColumn;

/// One parameter row.
struct Spec {
    key: &'static str,
    value: String,
    default: String,
    kind: &'static str,
    description: &'static str,
}

/// The `LIKE` pattern of a `SHOW PARAMETERS` statement, when `sql` is one.
///
/// `Some(None)` is a plain `SHOW PARAMETERS`; `None` means the statement is
/// something else (or has a shape this emulator does not answer from the text).
///
/// The statement text reaches this function before the parser sees it, so it must
/// tolerate any UTF-8 at any offset; the keyword strip goes through
/// [`variables::strip_keyword`], which compares bytes rather than slicing the
/// string at a fixed index.
pub fn pattern(sql: &str) -> Option<Option<String>> {
    const LEAD: &str = "SHOW PARAMETERS";
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let rest = variables::strip_keyword(trimmed, LEAD)?;
    if rest.is_empty() {
        return Some(None);
    }
    let rest = variables::strip_keyword(rest, "LIKE")?;
    let mut characters = rest.trim_start().chars();
    if characters.next() != Some('\'') {
        return None;
    }
    let mut value = String::new();
    loop {
        match characters.next()? {
            '\'' if characters.clone().next() == Some('\'') => {
                characters.next();
                value.push('\'');
            }
            '\'' => break,
            character => value.push(character),
        }
    }
    // Anything after the literal (an `IN SESSION` clause, say) is not answered
    // here, so the statement falls through to the parser.
    if !characters.as_str().trim().is_empty() {
        return None;
    }
    Some(Some(value))
}

/// The `SHOW PARAMETERS` result, filtered by a `LIKE` pattern when one is given.
pub fn result(session: &Session, pattern: Option<&str>) -> QueryResult {
    let specs = specs(session);
    let rows: Vec<[String; 6]> = specs
        .into_iter()
        .filter(|spec| pattern.is_none_or(|pattern| matches(spec.key, pattern)))
        .map(|spec| {
            let level = if spec.value == spec.default {
                String::new()
            } else {
                "SESSION".to_string()
            };
            [
                spec.key.to_string(),
                spec.value,
                spec.default,
                level,
                spec.description.to_string(),
                spec.kind.to_string(),
            ]
        })
        .collect();

    let names = ["key", "value", "default", "level", "description", "type"];
    let columns = names
        .iter()
        .map(|name| ResultColumn::from_arrow_verbatim(name, &DataType::Utf8, true))
        .collect::<Vec<_>>();
    let batches = if rows.is_empty() {
        Vec::new()
    } else {
        let arrays: Vec<ArrayRef> = (0..names.len())
            .map(|column| {
                Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|row| row[column].as_str()),
                )) as ArrayRef
            })
            .collect();
        let fields = names
            .iter()
            .zip(arrays.iter())
            .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
            .collect::<Vec<_>>();
        vec![
            RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
                .expect("show parameters batch is valid"),
        ]
    };
    QueryResult::new(
        Uuid::new_v4().to_string(),
        StatementKind::Show,
        columns,
        batches,
    )
}

/// The parameters this emulator models, in the order a live account lists them.
fn specs(session: &Session) -> Vec<Spec> {
    let defaults = DateTimeSettings::default();
    let boolean = |value: bool| if value { "true" } else { "false" };
    let spec = |key: &'static str,
                value: String,
                default: String,
                kind: &'static str,
                description: &'static str| Spec {
        key,
        value,
        default,
        kind,
        description,
    };
    vec![
        spec(
            "AUTOCOMMIT",
            boolean(session.autocommit).to_string(),
            "true".to_string(),
            "BOOLEAN",
            "Specifies whether autocommit is enabled for the session.",
        ),
        spec(
            "DATE_INPUT_FORMAT",
            session.date_time.date_input.clone(),
            defaults.date_input.clone(),
            "STRING",
            "Specifies the format used to parse a DATE value that has none.",
        ),
        spec(
            "DATE_OUTPUT_FORMAT",
            session.date_time.date_output.clone(),
            defaults.date_output.clone(),
            "STRING",
            "Specifies the format used to display a DATE value.",
        ),
        spec(
            "ERROR_ON_NONDETERMINISTIC_MERGE",
            boolean(session.error_on_nondeterministic_merge).to_string(),
            "true".to_string(),
            "BOOLEAN",
            "Specifies whether a MERGE that would update or delete one target row from several \
             source rows is an error.",
        ),
        spec(
            "ERROR_ON_NONDETERMINISTIC_UPDATE",
            boolean(session.error_on_nondeterministic_update).to_string(),
            "false".to_string(),
            "BOOLEAN",
            "Specifies whether an UPDATE … FROM that matches more than one source row is an error.",
        ),
        spec(
            "LOCK_TIMEOUT",
            session.lock_timeout.to_string(),
            DEFAULT_LOCK_TIMEOUT.to_string(),
            "NUMBER",
            "Number of seconds to wait while trying to lock a resource, before timing out and \
             aborting the statement.",
        ),
        spec(
            "TIMEZONE",
            session.timezone.clone(),
            session.default_timezone.clone(),
            "STRING",
            "Specifies the time zone for the session.",
        ),
        spec(
            "TIMESTAMP_TYPE_MAPPING",
            session.timestamp_type_mapping.as_str().to_string(),
            session.default_timestamp_type_mapping.as_str().to_string(),
            "STRING",
            "Specifies which TIMESTAMP type an unqualified TIMESTAMP means.",
        ),
        spec(
            "TIME_INPUT_FORMAT",
            session.date_time.time_input.clone(),
            defaults.time_input.clone(),
            "STRING",
            "Specifies the format used to parse a TIME value that has none.",
        ),
        spec(
            "TIME_OUTPUT_FORMAT",
            session.date_time.time_output.clone(),
            defaults.time_output.clone(),
            "STRING",
            "Specifies the format used to display a TIME value.",
        ),
        spec(
            "TIMESTAMP_INPUT_FORMAT",
            session.date_time.timestamp_input.clone(),
            defaults.timestamp_input.clone(),
            "STRING",
            "Specifies the format used to parse a TIMESTAMP value that has none.",
        ),
        spec(
            "TIMESTAMP_OUTPUT_FORMAT",
            session.date_time.timestamp_output.clone(),
            defaults.timestamp_output.clone(),
            "STRING",
            "Specifies the format used to display a TIMESTAMP value.",
        ),
        spec(
            "TRANSACTION_ABORT_ON_ERROR",
            boolean(session.transaction_abort_on_error).to_string(),
            "false".to_string(),
            "BOOLEAN",
            "Specifies whether a statement error inside a transaction aborts the transaction.",
        ),
        spec(
            "TWO_DIGIT_CENTURY_START",
            session.date_time.two_digit_century_start.to_string(),
            defaults.two_digit_century_start.to_string(),
            "NUMBER",
            "Specifies the start of the century used for two-digit years.",
        ),
        spec(
            "WEEK_OF_YEAR_POLICY",
            session.week_of_year_policy.to_string(),
            "0".to_string(),
            "NUMBER",
            "Specifies how the week of the year is computed.",
        ),
        spec(
            "WEEK_START",
            session.week_start.to_string(),
            "0".to_string(),
            "NUMBER",
            "Specifies which day of the week starts a week.",
        ),
    ]
}

/// SQL `LIKE`: `%` matches any run, `_` one character, case-insensitively.
fn matches(key: &str, pattern: &str) -> bool {
    let key: Vec<char> = key.to_uppercase().chars().collect();
    let pattern: Vec<char> = pattern.to_uppercase().chars().collect();
    let (mut k, mut p) = (0, 0);
    // The last `%` seen, and the key position it was matched against.
    let mut star: Option<(usize, usize)> = None;
    while k < key.len() {
        if p < pattern.len() && (pattern[p] == '_' || pattern[p] == key[k]) {
            k += 1;
            p += 1;
        } else if p < pattern.len() && pattern[p] == '%' {
            star = Some((p, k));
            p += 1;
        } else if let Some((star_p, star_k)) = star {
            p = star_p + 1;
            k = star_k + 1;
            star = Some((star_p, star_k + 1));
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == '%' {
        p += 1;
    }
    p == pattern.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bare_statement_and_a_like_filter_are_recognised() {
        assert_eq!(pattern("SHOW PARAMETERS"), Some(None));
        assert_eq!(pattern("  show parameters ; "), Some(None));
        assert_eq!(
            pattern("SHOW PARAMETERS LIKE 'AUTO%'"),
            Some(Some("AUTO%".to_string()))
        );
        assert_eq!(
            pattern("show parameters like 'a''b'"),
            Some(Some("a'b".to_string()))
        );
        for sql in [
            "SHOW PARAMETERS IN SESSION",
            "SHOW LOCKS",
            "SELECT 1",
            "SHOW PARAMETERS LIKE",
            "SHOW PARAMETERS LIKE 'x' IN SESSION",
        ] {
            assert_eq!(pattern(sql), None, "{sql}");
        }
    }

    /// The scanners run on every statement, so non-ASCII text is ordinary input,
    /// not an error case: it must answer `None`, never panic.
    #[test]
    fn non_ascii_statement_text_is_not_this_statement() {
        for sql in [
            "SELECT 'ééééé'",
            "SHOé",
            "SHOW PARAMETERé",
            "SHOW PARAMETERSé",
            "\u{feff}SHOW PARAMETERS",
            "SELECT 'SHOW PARAMETERS LIKE \'é\''",
        ] {
            assert_eq!(pattern(sql), None, "{sql}");
        }
        assert_eq!(
            pattern("SHOW PARAMETERS LIKE 'é%'"),
            Some(Some("é%".to_string()))
        );
    }

    #[test]
    fn like_wildcards_match_case_insensitively() {
        assert!(matches("AUTOCOMMIT", "AUTO%"));
        assert!(matches("AUTOCOMMIT", "%COMMIT"));
        assert!(matches("LOCK_TIMEOUT", "LOCK_TIMEOUT"));
        // `_` is one character, so it matches the literal underscore of the key
        // and nothing longer.
        assert!(matches("LOCK_TIMEOUT", "LOCK_TIMEOUT%"));
        assert!(!matches("LOCK_TIMEOUT", "LOCK_TIMEOUT_"));
        assert!(matches("AB", "A_"));
        assert!(matches("WEEK_START", "WEEK%T"));
        assert!(!matches("WEEK_START", "WEEK%X"));
        assert!(!matches("AUTOCOMMIT", "auto"));
        assert!(matches("AUTOCOMMIT", "auto%"));
        // One `_` is exactly one character.
        assert!(matches("AUTOCOMMIT", "_UTOCOMMIT"));
        assert!(!matches("AUTOCOMMIT", "_UTOCOMMIT_"));
        assert!(!matches("AUTOCOMMIT", "__UTOCOMMIT"));
        assert!(matches("AUTOCOMMIT", "%"));
    }
}
