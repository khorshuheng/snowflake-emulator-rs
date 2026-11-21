//! Rewrite `CREATE TRANSIENT SCHEMA` into a form the SQL parser accepts.
//!
//! `sqlparser` models `CREATE TRANSIENT DATABASE` (the AST has a `transient`
//! flag) but not `CREATE TRANSIENT SCHEMA`, so the keyword is blanked out before
//! parsing and the schema names that were declared transient are returned to the
//! engine, which records the flag on the schema.

use std::collections::HashSet;

/// Remove the `TRANSIENT` keyword from `CREATE [OR REPLACE] TRANSIENT SCHEMA`
/// statements and return the names that were marked transient.
///
/// The keyword is replaced by spaces so byte offsets and the statement count are
/// preserved for the parser. Names are lowercased, and a `database.schema` form
/// contributes both the qualified and the bare name, which is all the engine
/// needs to attach the flag to the schema it resolves from the statement.
pub fn strip_transient_schema(sql: &str) -> (String, HashSet<String>) {
    let mut output = String::with_capacity(sql.len());
    let mut transient = HashSet::new();
    for statement in split_statements(sql) {
        match transient_schema_name(statement) {
            Some((start, end, name)) => {
                output.push_str(&statement[..start]);
                output.push_str(&" ".repeat(end - start));
                output.push_str(&statement[end..]);
                transient.insert(name.to_lowercase());
                if let Some((_, bare)) = name.split_once('.') {
                    transient.insert(bare.to_lowercase());
                }
            }
            None => output.push_str(statement),
        }
    }
    (output, transient)
}

/// Split on top-level `;`, keeping the separators so the SQL round-trips.
fn split_statements(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0;
    let mut index = 0;
    let mut in_string = false;
    let mut in_quoted_identifier = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if in_string {
            if byte == b'\'' {
                if bytes.get(index + 1) == Some(&b'\'') {
                    index += 1;
                } else {
                    in_string = false;
                }
            }
        } else if in_quoted_identifier {
            if byte == b'"' {
                in_quoted_identifier = false;
            }
        } else {
            match byte {
                b'\'' => in_string = true,
                b'"' => in_quoted_identifier = true,
                b';' => {
                    statements.push(&sql[start..=index]);
                    start = index + 1;
                }
                _ => {}
            }
        }
        index += 1;
    }
    if start < sql.len() {
        statements.push(&sql[start..]);
    }
    statements
}

/// Locate the `TRANSIENT` keyword and the schema name of a
/// `CREATE [OR REPLACE] TRANSIENT SCHEMA <name>` statement.
fn transient_schema_name(statement: &str) -> Option<(usize, usize, &str)> {
    let words = leading_words(statement);
    let mut index = 0;
    if !words.get(index)?.2.eq_ignore_ascii_case("CREATE") {
        return None;
    }
    index += 1;
    if words.get(index)?.2.eq_ignore_ascii_case("OR")
        && words.get(index + 1)?.2.eq_ignore_ascii_case("REPLACE")
    {
        index += 2;
    }
    let (start, end, _) = *words.get(index)?;
    if !statement[start..end].eq_ignore_ascii_case("TRANSIENT") {
        return None;
    }
    if !words.get(index + 1)?.2.eq_ignore_ascii_case("SCHEMA") {
        return None;
    }
    index += 2;
    if words.get(index)?.2.eq_ignore_ascii_case("IF")
        && words.get(index + 1)?.2.eq_ignore_ascii_case("NOT")
        && words.get(index + 2)?.2.eq_ignore_ascii_case("EXISTS")
    {
        index += 3;
    }
    let (_, _, name) = *words.get(index)?;
    let name = name.trim_end_matches(';');
    if name.is_empty() {
        return None;
    }
    Some((start, end, name))
}

/// Whitespace separated words of a statement with their byte offsets.
fn leading_words(statement: &str) -> Vec<(usize, usize, &str)> {
    let mut words = Vec::new();
    let mut offset = 0;
    for token in statement.split_whitespace() {
        let Some(relative) = statement[offset..].find(token) else {
            break;
        };
        let start = offset + relative;
        let end = start + token.len();
        words.push((start, end, token));
        offset = end;
    }
    words
}
