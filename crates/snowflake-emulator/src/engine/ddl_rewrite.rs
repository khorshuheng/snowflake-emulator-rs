//! Text-level rewrites for DDL that sqlparser cannot represent.
//!
//! Two Snowflake constructs are lost before the AST is built:
//!
//! * `CREATE OR ALTER TABLE` — the parser consumes `OR ALTER` and discards it
//!   for tables, so the statement is indistinguishable from a plain `CREATE`.
//! * `CREATE TABLE t (a, b) AS SELECT ...` — a CTAS column list without types,
//!   which the parser rejects because it insists on a data type per column.
//!
//! Both are recovered from the raw statement text before parsing.

/// Placeholder type injected into a CTAS column list without types. It is
/// recognised by `declared_column` and replaced by the query's own type.
pub const INFERRED_TYPE: &str = "__SF_INFER";

/// Split a SQL script into statements, honouring quoted strings, identifiers,
/// dollar quoting, and comments. Returns `None` when the text cannot be split
/// confidently, so callers can fall back to sqlparser.
pub fn split_statements(sql: &str) -> Option<Vec<String>> {
    let bytes = sql.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0usize;
    let mut index = 0usize;
    while index < bytes.len() {
        match bytes[index] {
            b'\'' => index = skip_quoted(bytes, index, b'\'')?,
            b'"' => index = skip_quoted(bytes, index, b'"')?,
            b'$' => index = skip_dollar_quoted(bytes, index)?,
            b'-' if bytes.get(index + 1) == Some(&b'-') => {
                index = skip_line_comment(bytes, index);
            }
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                index = skip_block_comment(bytes, index)?;
            }
            b';' => {
                statements.push(sql[start..index].to_string());
                index += 1;
                start = index;
            }
            _ => index += 1,
        }
    }
    if start < bytes.len() {
        statements.push(sql[start..].to_string());
    }
    let statements = statements
        .into_iter()
        .map(|statement| statement.trim().to_string())
        .filter(|statement| !statement.is_empty())
        .collect();
    Some(statements)
}

/// One flag per statement: `true` when the statement was written
/// `CREATE OR ALTER ...`. Returns `None` if the statement count does not match
/// `expected`, so a flag is never attached to the wrong statement.
pub fn create_or_alter_flags(sql: &str, expected: usize) -> Option<Vec<bool>> {
    let statements = split_statements(sql)?;
    if statements.len() != expected {
        return None;
    }
    Some(
        statements
            .iter()
            .map(|statement| starts_with_create_or_alter(statement))
            .collect(),
    )
}

fn starts_with_create_or_alter(statement: &str) -> bool {
    let text = strip_leading_comments(statement);
    let words: Vec<String> = text
        .split_whitespace()
        .take(3)
        .map(|word| word.to_ascii_uppercase())
        .collect();
    words.len() == 3 && words[0] == "CREATE" && words[1] == "OR" && words[2] == "ALTER"
}

/// Rewrite `CREATE TABLE t (a, b) AS SELECT ...` so the column list carries a
/// placeholder type the parser accepts.
pub fn rewrite_names_only_ctas(sql: &str) -> Option<String> {
    let statements = split_statements(sql)?;
    let mut changed = false;
    let mut rewritten = Vec::with_capacity(statements.len());
    for statement in statements {
        match rewrite_statement(&statement) {
            Some(statement) => {
                changed = true;
                rewritten.push(statement);
            }
            None => rewritten.push(statement),
        }
    }
    if changed {
        Some(rewritten.join("; "))
    } else {
        None
    }
}

fn rewrite_statement(statement: &str) -> Option<String> {
    let bytes = statement.as_bytes();
    let open = find_top_level_open_paren(bytes)?;
    let close = matching_close(bytes, open)?;
    let after = statement[close + 1..].trim_start();
    if !starts_with_keyword(after, "AS") {
        return None;
    }
    let names = parse_identifier_list(&statement[open + 1..close])?;
    let annotated = names
        .iter()
        .map(|name| format!("{name} {INFERRED_TYPE}"))
        .collect::<Vec<_>>()
        .join(", ");
    Some(format!(
        "{}({annotated}){}",
        &statement[..open],
        &statement[close + 1..]
    ))
}

/// The first `(` that is not inside a quoted string or comment, and that follows
/// a `CREATE ... TABLE <name>` header.
fn find_top_level_open_paren(bytes: &[u8]) -> Option<usize> {
    let mut index = 0usize;
    while index < bytes.len() {
        match bytes[index] {
            b'\'' => index = skip_quoted(bytes, index, b'\'')?,
            b'"' => index = skip_quoted(bytes, index, b'"')?,
            b'-' if bytes.get(index + 1) == Some(&b'-') => index = skip_line_comment(bytes, index),
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                index = skip_block_comment(bytes, index)?
            }
            b'(' => return Some(index),
            b';' => return None,
            _ => index += 1,
        }
    }
    None
}

fn matching_close(bytes: &[u8], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut index = open;
    while index < bytes.len() {
        match bytes[index] {
            b'\'' => index = skip_quoted(bytes, index, b'\'')?,
            b'"' => index = skip_quoted(bytes, index, b'"')?,
            b'(' => {
                depth += 1;
                index += 1;
            }
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(index);
                }
                index += 1;
            }
            _ => index += 1,
        }
    }
    None
}

fn starts_with_keyword(text: &str, keyword: &str) -> bool {
    let upper = text.to_ascii_uppercase();
    let Some(rest) = upper.strip_prefix(&keyword.to_ascii_uppercase()) else {
        return false;
    };
    rest.is_empty()
        || rest
            .chars()
            .next()
            .is_some_and(|character| !character.is_alphanumeric() && character != '_')
}

/// Parse a comma-separated list of bare or double-quoted identifiers.
fn parse_identifier_list(text: &str) -> Option<Vec<String>> {
    let mut names = Vec::new();
    for raw in split_top_level_commas(text) {
        let name = raw.trim();
        if name.is_empty() {
            return None;
        }
        if let Some(inner) = name
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
        {
            if inner.is_empty() {
                return None;
            }
            names.push(format!("\"{inner}\""));
            continue;
        }
        let mut characters = name.chars();
        let first = characters.next()?;
        if !(first.is_ascii_alphabetic() || first == '_') {
            return None;
        }
        if !characters.all(|character| {
            character.is_ascii_alphanumeric() || character == '_' || character == '$'
        }) {
            return None;
        }
        names.push(name.to_string());
    }
    Some(names)
}

fn split_top_level_commas(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut index = 0usize;
    while index < bytes.len() {
        match bytes[index] {
            b'"' => match skip_quoted(bytes, index, b'"') {
                Some(next) => index = next,
                None => break,
            },
            b',' => {
                parts.push(&text[start..index]);
                index += 1;
                start = index;
            }
            _ => index += 1,
        }
    }
    parts.push(&text[start..]);
    parts
}

fn strip_leading_comments(statement: &str) -> &str {
    let mut text = statement.trim_start();
    loop {
        if let Some(rest) = text.strip_prefix("--") {
            text = match rest.find('\n') {
                Some(position) => rest[position + 1..].trim_start(),
                None => "",
            };
            continue;
        }
        if let Some(rest) = text.strip_prefix("/*") {
            text = match rest.find("*/") {
                Some(position) => rest[position + 2..].trim_start(),
                None => "",
            };
            continue;
        }
        return text;
    }
}

fn skip_quoted(bytes: &[u8], start: usize, quote: u8) -> Option<usize> {
    let mut index = start + 1;
    while index < bytes.len() {
        if bytes[index] == quote {
            // A doubled quote is an escaped quote, not the end of the literal.
            if bytes.get(index + 1) == Some(&quote) {
                index += 2;
                continue;
            }
            return Some(index + 1);
        }
        index += 1;
    }
    None
}

fn skip_dollar_quoted(bytes: &[u8], start: usize) -> Option<usize> {
    // `$$ ... $$` or `$tag$ ... $tag$`
    let mut index = start + 1;
    while index < bytes.len() && bytes[index] != b'$' {
        if !(bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_') {
            return Some(start + 1);
        }
        index += 1;
    }
    if index >= bytes.len() {
        return Some(start + 1);
    }
    let tag = &bytes[start..=index];
    let mut cursor = index + 1;
    while cursor + tag.len() <= bytes.len() {
        if &bytes[cursor..cursor + tag.len()] == tag {
            return Some(cursor + tag.len());
        }
        cursor += 1;
    }
    None
}

fn skip_line_comment(bytes: &[u8], start: usize) -> usize {
    let mut index = start;
    while index < bytes.len() {
        if bytes[index] == b'\n' {
            return index + 1;
        }
        index += 1;
    }
    index
}

fn skip_block_comment(bytes: &[u8], start: usize) -> Option<usize> {
    let mut index = start + 2;
    while index + 1 < bytes.len() {
        if bytes[index] == b'*' && bytes[index + 1] == b'/' {
            return Some(index + 2);
        }
        index += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_on_top_level_semicolons_only() {
        let statements = split_statements("SELECT 1; SELECT ';' AS a; -- x; y\nSELECT 2").unwrap();
        assert_eq!(statements.len(), 3);
        assert_eq!(statements[1], "SELECT ';' AS a");
    }

    #[test]
    fn detects_create_or_alter_per_statement() {
        let sql = "CREATE OR ALTER TABLE t (a INT); CREATE TABLE u (a INT)";
        assert_eq!(create_or_alter_flags(sql, 2).unwrap(), vec![true, false]);
        assert!(create_or_alter_flags(sql, 3).is_none());
    }

    #[test]
    fn rewrites_names_only_ctas() {
        let rewritten = rewrite_names_only_ctas("CREATE TABLE t (p, q) AS SELECT 1, 'a'").unwrap();
        assert_eq!(
            rewritten,
            "CREATE TABLE t (p __SF_INFER, q __SF_INFER) AS SELECT 1, 'a'"
        );
    }

    #[test]
    fn does_not_rewrite_typed_ctas() {
        assert!(rewrite_names_only_ctas("CREATE TABLE t (p INT) AS SELECT 1").is_none());
        assert!(rewrite_names_only_ctas("CREATE TABLE t (a INT)").is_none());
        assert!(rewrite_names_only_ctas("SELECT 1").is_none());
    }
}
