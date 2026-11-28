//! Snowflake transaction grammar that the shared parser rejects.
//!
//! Two statements of the transaction surface have no shape in `sqlparser`:
//!
//! * `BEGIN [ WORK | TRANSACTION ] NAME <name>` (`sql-reference/sql/begin`);
//! * `DESCRIBE TRANSACTION <transaction_id>` (`sql-reference/sql/desc-transaction`).
//!
//! The `NAME` clause does not change what the statement does, so it is removed
//! from the text here and (once transactions are tracked) carried alongside it;
//! a name Snowflake would reject is rejected at the same place, with the same
//! `001003 (42000)` code a live account answers.
//!
//! `DESCRIBE TRANSACTION` is recognised for the same reason: with no transaction
//! registry the only possible answer is Snowflake's "Invalid transaction <id>",
//! and letting the parser see the statement turns it into a syntax error at the
//! wrong position instead.

use crate::engine::text_scan::{Cursor, first_token, syntax_error};
use crate::error::EmulatorError;

/// A statement whose Snowflake-only `NAME` clause was removed, with the name.
#[derive(Debug)]
pub struct NamedTransaction {
    /// The statement to parse, without the `NAME` clause.
    pub sql: String,
    /// The name Snowflake would report, already normalised.
    pub name: String,
}

/// Strip a `BEGIN`'s `NAME` clause.
///
/// Returns `None` when the statement is not a `BEGIN`/`START TRANSACTION` with a
/// name, so the caller can keep the original text.
pub fn strip_transaction_name(sql: &str) -> Result<Option<NamedTransaction>, EmulatorError> {
    let mut scan = Cursor::new(sql);
    scan.skip_trivia();
    let Some((_, first)) = scan.keyword() else {
        return Ok(None);
    };
    match first.as_str() {
        // `BEGIN [ WORK | TRANSACTION ]`; the optional keyword is not required
        // for the clause that follows it to be a `NAME`.
        "BEGIN" => {
            let after_begin = scan.at;
            scan.skip_trivia();
            match scan.keyword() {
                Some((_, second)) if second == "WORK" || second == "TRANSACTION" => {}
                _ => scan.at = after_begin,
            }
        }
        "START" => {
            scan.skip_trivia();
            match scan.keyword() {
                Some((_, second)) if second == "TRANSACTION" => {}
                _ => return Ok(None),
            }
        }
        _ => return Ok(None),
    }
    scan.skip_trivia();
    let Some((clause_start, clause)) = scan.keyword() else {
        return Ok(None);
    };
    if clause != "NAME" {
        return Ok(None);
    }
    scan.skip_trivia();
    let name = scan.name()?;
    let name_end = scan.at;
    scan.skip_trivia();
    if !scan.at_end() && scan.rest().trim() != ";" {
        return Err(syntax_error(scan.at, &first_token(scan.rest())));
    }
    // `BEGIN NAME foo;` becomes `BEGIN;`: the terminator is kept, the clause is
    // not part of the statement any more.
    Ok(Some(NamedTransaction {
        sql: format!(
            "{}{}",
            sql[..clause_start].trim_end(),
            sql[name_end..].trim_start()
        ),
        name,
    }))
}

/// The transaction id of a `DESCRIBE TRANSACTION <id>` statement.
///
/// Returns `None` for anything else — including `DESCRIBE TRANSACTION` without
/// an id, which Snowflake parses as `DESCRIBE TABLE TRANSACTION`.
pub fn describe_transaction(sql: &str) -> Option<&str> {
    let mut scan = Cursor::new(sql);
    scan.skip_trivia();
    let (_, first) = scan.keyword()?;
    if !first.eq_ignore_ascii_case("DESCRIBE") && !first.eq_ignore_ascii_case("DESC") {
        return None;
    }
    scan.skip_trivia();
    let (_, second) = scan.keyword()?;
    if second != "TRANSACTION" {
        return None;
    }
    scan.skip_trivia();
    let start = scan.at;
    let digits = scan.rest().bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 {
        return None;
    }
    scan.at += digits;
    scan.skip_trivia();
    if !scan.at_end() && scan.rest().trim() != ";" {
        return None;
    }
    Some(&sql[start..start + digits])
}

/// Whether the statement `sql` starts with `COMMIT` or `ROLLBACK`.
///
/// An aborted transaction accepts only those two, and the decision has to be
/// made before the text is parsed — the request may be one of the statements
/// handled from its text alone. A first word of `COMMIT`/`ROLLBACK` cannot be
/// anything else: both are reserved words.
pub fn ends_transaction(sql: &str) -> bool {
    let mut scan = Cursor::new(sql);
    scan.skip_trivia();
    match scan.keyword() {
        Some((_, keyword)) => {
            keyword.eq_ignore_ascii_case("COMMIT") || keyword.eq_ignore_ascii_case("ROLLBACK")
        }
        None => false,
    }
}

/// Snowflake's `001003 (42000)` for an id it does not know.
///
/// A live account answers the same text for an id that has never existed, and
/// `DESCRIBE TRANSACTION` of a finished transaction keeps answering it until the
/// transaction ages out.
pub fn invalid_transaction(id: &str) -> EmulatorError {
    EmulatorError::Sql(format!("SQL compilation error:\nInvalid transaction {id}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_clause_is_removed_and_the_terminator_kept() {
        for (sql, expected, name) in [
            ("BEGIN NAME foo", "BEGIN", "FOO"),
            ("BEGIN NAME foo;", "BEGIN;", "FOO"),
            ("BEGIN WORK NAME foo", "BEGIN WORK", "FOO"),
            ("BEGIN TRANSACTION NAME foo", "BEGIN TRANSACTION", "FOO"),
            ("START TRANSACTION NAME foo", "START TRANSACTION", "FOO"),
            ("begin name \"Qux Quux\"", "begin", "Qux Quux"),
        ] {
            let rewritten = strip_transaction_name(sql).unwrap().expect(sql);
            assert_eq!(rewritten.sql, expected, "{sql}");
            assert_eq!(rewritten.name, name, "{sql}");
        }
    }

    #[test]
    fn an_unquoted_name_is_upper_cased_and_a_quoted_one_kept() {
        let unquoted = strip_transaction_name("BEGIN NAME foo").unwrap().unwrap();
        assert_eq!(unquoted.name, "FOO");
        let quoted = strip_transaction_name("BEGIN NAME \"Qux Quux\"")
            .unwrap()
            .unwrap();
        assert_eq!(quoted.name, "Qux Quux");
        let escaped = strip_transaction_name("BEGIN NAME \"a\"\"b\"")
            .unwrap()
            .unwrap();
        assert_eq!(escaped.name, "a\"b");
    }

    #[test]
    fn statements_without_a_name_clause_are_left_alone() {
        for sql in [
            "BEGIN",
            "BEGIN WORK",
            "START TRANSACTION",
            "SELECT 1",
            "COMMIT",
            "DESCRIBE TABLE t",
        ] {
            assert!(strip_transaction_name(sql).unwrap().is_none(), "{sql}");
        }
    }

    #[test]
    fn a_string_literal_name_is_a_syntax_error_at_the_literal() {
        let error = strip_transaction_name("BEGIN NAME 'bar baz'").unwrap_err();
        assert_eq!(error.code(), "001003");
        assert_eq!(
            error.to_string(),
            "SQL compilation error:\nsyntax error line 1 at position 11 unexpected ''bar baz''."
        );
    }

    #[test]
    fn a_missing_or_numeric_name_is_a_syntax_error() {
        assert!(strip_transaction_name("BEGIN NAME").is_err());
        let error = strip_transaction_name("BEGIN NAME 123").unwrap_err();
        assert_eq!(
            error.to_string(),
            "SQL compilation error:\nsyntax error line 1 at position 11 unexpected '123'."
        );
    }

    #[test]
    fn only_commit_and_rollback_end_a_transaction() {
        assert!(ends_transaction("COMMIT"));
        assert!(ends_transaction("  rollback work;"));
        assert!(ends_transaction("/* done */ COMMIT"));
        for sql in ["SELECT 1", "BEGIN", "DESCRIBE TRANSACTION 1", "", "COMMITS"] {
            assert!(!ends_transaction(sql), "{sql}");
        }
    }

    #[test]
    fn describe_transaction_recognises_a_numeric_id_only() {
        assert_eq!(
            describe_transaction("DESCRIBE TRANSACTION 123"),
            Some("123")
        );
        assert_eq!(describe_transaction("DESC TRANSACTION 9;"), Some("9"));
        assert_eq!(describe_transaction("DESCRIBE TRANSACTION"), None);
        assert_eq!(describe_transaction("DESCRIBE TRANSACTION abc"), None);
        assert_eq!(describe_transaction("DESCRIBE TABLE t"), None);
    }
}
