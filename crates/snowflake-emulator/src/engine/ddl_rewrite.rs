//! Text-level rewrites for DDL that sqlparser cannot represent.
//!
//! Three Snowflake constructs are lost before the AST is built:
//!
//! * `CREATE OR ALTER TABLE` — the parser consumes `OR ALTER` and discards it
//!   for tables, so the statement is indistinguishable from a plain `CREATE`.
//! * `CREATE TABLE t (a, b) AS SELECT ...` — a CTAS column list without types,
//!   which the parser rejects because it insists on a data type per column.
//! * `CREATE RECURSIVE VIEW` — the parser has no grammar for the `RECURSIVE`
//!   keyword, and the statement is a self-referencing view, i.e. a recursive CTE.
//!
//! Each is recovered from the raw statement text before parsing.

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

/// The `AT | BEFORE (...)` clause of a `CREATE ... CLONE` statement, one entry
/// per statement.
///
/// `sqlparser` keeps the clone source but drops the optional Time Travel
/// clause, so it is recovered from the raw statement text. `None` is returned
/// when the statements cannot be identified one-to-one, so a clause is never
/// attached to the wrong statement.
pub fn clone_time_travel_clauses(sql: &str, expected: usize) -> Option<Vec<Option<String>>> {
    let statements = split_statements(sql)?;
    if statements.len() != expected {
        return None;
    }
    Some(
        statements
            .iter()
            .map(|statement| clone_clause(statement))
            .collect(),
    )
}

fn clone_clause(statement: &str) -> Option<String> {
    let bytes = statement.as_bytes();
    let mut index = 0usize;
    let mut seen_clone = false;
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
            byte if byte.is_ascii_alphabetic() || byte == b'_' => {
                let start = index;
                while index < bytes.len()
                    && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_')
                {
                    index += 1;
                }
                let word = statement[start..index].to_ascii_uppercase();
                if word == "CLONE" {
                    seen_clone = true;
                } else if seen_clone && (word == "AT" || word == "BEFORE") {
                    let mut cursor = index;
                    while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
                        cursor += 1;
                    }
                    if bytes.get(cursor) == Some(&b'(') {
                        let close = matching_close(bytes, cursor)?;
                        return Some(statement[start..=close].to_string());
                    }
                }
            }
            _ => index += 1,
        }
    }
    None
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

/// The header words that may stand between `CREATE` and `RECURSIVE`.
const RECURSIVE_VIEW_HEADER_WORDS: &[&str] = &[
    "OR",
    "REPLACE",
    "SECURE",
    "TEMPORARY",
    "TEMP",
    "VOLATILE",
    "LOCAL",
    "GLOBAL",
];

/// Rewrite `CREATE [OR REPLACE] [SECURE] RECURSIVE VIEW …` into the same statement
/// without the keyword, which is all `sqlparser` needs to parse it.
///
/// The statement is documented (`sql-reference/sql/create-view`, "Recursive
/// views") and means a view whose body may name the view itself, i.e. a
/// recursive CTE over the view's name. The wrapper is built from the AST in
/// `select_rewrite::recursive_view_body`; here only the keyword goes.
///
/// ```sql
/// CREATE RECURSIVE VIEW v (a, b) AS (anchor UNION ALL recursive);
/// -- parses as
/// CREATE VIEW v (a, b) AS (anchor UNION ALL recursive);
/// ```
pub fn rewrite_create_recursive_view(sql: &str) -> Option<String> {
    let text = crate::engine::variables::strip_comments(sql);
    let text = text.trim();
    let (recursive_start, after_recursive) = recursive_view_header(text)?;
    Some(format!(
        "{} {}",
        text[..recursive_start].trim_end(),
        text[after_recursive..].trim_start()
    ))
}

/// One flag per statement: `true` when the statement was written
/// `CREATE … RECURSIVE VIEW`. [`rewrite_create_recursive_view`] removes the
/// keyword before parsing, so the flag has to be carried separately. Returns
/// `None` if the statement count does not match `expected`, so a flag is never
/// attached to the wrong statement.
pub fn create_recursive_view_flags(sql: &str, expected: usize) -> Option<Vec<bool>> {
    let statements = split_statements(sql)?;
    if statements.len() != expected {
        return None;
    }
    Some(
        statements
            .iter()
            .map(|statement| {
                let text = crate::engine::variables::strip_comments(statement);
                recursive_view_header(text.trim()).is_some()
            })
            .collect(),
    )
}

/// The byte ranges of `CREATE … RECURSIVE`, when the word after the keyword is
/// `VIEW`: the start of the keyword, and the offset just past it.
fn recursive_view_header(text: &str) -> Option<(usize, usize)> {
    let (word, mut index) = read_word(text, 0)?;
    if !word.eq_ignore_ascii_case("CREATE") {
        return None;
    }
    loop {
        let start = skip_spaces(text, index);
        let (word, next) = read_word(text, start)?;
        let upper = word.to_ascii_uppercase();
        if upper == "RECURSIVE" {
            let after = skip_spaces(text, next);
            let (keyword, _) = read_word(text, after)?;
            return keyword
                .eq_ignore_ascii_case("VIEW")
                .then_some((start, next));
        }
        if !RECURSIVE_VIEW_HEADER_WORDS.contains(&upper.as_str()) {
            return None;
        }
        index = next;
    }
}

/// The offset of the first non-whitespace character at or after `index`.
fn skip_spaces(text: &str, index: usize) -> usize {
    let bytes = text.as_bytes();
    let mut index = index;
    while index < bytes.len() && bytes[index].is_ascii_whitespace() {
        index += 1;
    }
    index
}

/// Rewrite `DESC[RIBE] VIEW <name>` into the `DESCRIBE TABLE` spelling.
///
/// `DESC[RIBE] VIEW <name>` is documented (`sql-reference/sql/desc-view`) and
/// describes exactly what `DESCRIBE TABLE <name>` describes - the sidecar decides
/// whether the object is a table or a view - but `sqlparser` has no grammar for
/// the `VIEW` keyword there, so the statement is rewritten before it is parsed.
pub fn rewrite_describe_view(sql: &str) -> Option<String> {
    let text = crate::engine::variables::strip_comments(sql);
    let trimmed = text.trim_start();
    let rest = crate::engine::variables::strip_keyword(trimmed, "DESCRIBE")
        .or_else(|| crate::engine::variables::strip_keyword(trimmed, "DESC"))?;
    let rest = crate::engine::variables::strip_keyword(rest, "VIEW")?;
    if rest.is_empty() {
        return None;
    }
    // Everything after the keyword is the object name, kept as written (quoted
    // names must survive verbatim).
    let name = trimmed
        .len()
        .checked_sub(rest.len())
        .map(|offset| &trimmed[offset..])
        .unwrap_or(rest)
        .trim();
    Some(format!("DESCRIBE TABLE {name}"))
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

/// Split a comma-separated identifier list.
///
/// Deliberately not [`super::text_scan::split_top_level_commas`]: that one trims
/// and drops empty items, which is what an argument list needs (`f()`) and what
/// an identifier list must *not* do — `DROP COLUMN a,,b` has to keep its empty
/// item so [`parse_identifier_list`] can reject it.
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

/// `ALTER TABLE ... ADD [COLUMN] IF NOT EXISTS <col> <type>` is valid Snowflake
/// but `sqlparser` only reads the clause for other dialects. The words are
/// blanked out here and the column names are returned per statement, so
/// `ALTER TABLE` can treat those columns as "add if absent".
#[allow(
    clippy::type_complexity,
    reason = "the return is the documented (rewritten SQL, per-statement added columns) shape"
)]
pub fn rewrite_alter_add_column_if_not_exists(sql: &str) -> Option<(String, Vec<Vec<String>>)> {
    let statements = split_statements(sql)?;
    let mut changed = false;
    let mut rewritten = Vec::with_capacity(statements.len());
    let mut flags = Vec::with_capacity(statements.len());
    for statement in statements {
        match blank_add_column_if_not_exists(&statement) {
            Some((statement, names)) => {
                changed = true;
                rewritten.push(statement);
                flags.push(names);
            }
            None => {
                rewritten.push(statement);
                flags.push(Vec::new());
            }
        }
    }
    changed.then(|| (rewritten.join("; "), flags))
}

fn blank_add_column_if_not_exists(statement: &str) -> Option<(String, Vec<String>)> {
    if !starts_with_alter_table(statement) {
        return None;
    }
    let bytes = statement.as_bytes();
    let mut output = String::with_capacity(statement.len());
    let mut copied = 0usize;
    let mut index = 0usize;
    let mut names = Vec::new();
    while index < bytes.len() {
        match bytes[index] {
            b'\'' => index = skip_quoted(bytes, index, b'\'')?,
            b'"' => index = skip_quoted(bytes, index, b'"')?,
            b'-' if bytes.get(index + 1) == Some(&b'-') => {
                index = skip_line_comment(bytes, index);
            }
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                index = skip_block_comment(bytes, index)?;
            }
            byte if byte.is_ascii_alphabetic() || byte == b'_' => {
                let (word, end) = read_word(statement, index)?;
                if word.eq_ignore_ascii_case("IF") {
                    let mut cursor = end;
                    skip_whitespace(bytes, &mut cursor);
                    let Some((not_word, after_not)) = read_word(statement, cursor) else {
                        index = end;
                        continue;
                    };
                    if !not_word.eq_ignore_ascii_case("NOT") {
                        index = end;
                        continue;
                    }
                    cursor = after_not;
                    skip_whitespace(bytes, &mut cursor);
                    let Some((exists_word, after_exists)) = read_word(statement, cursor) else {
                        index = end;
                        continue;
                    };
                    if !exists_word.eq_ignore_ascii_case("EXISTS") {
                        index = end;
                        continue;
                    }
                    let mut column = after_exists;
                    skip_whitespace(bytes, &mut column);
                    let Some((name, after_name)) = read_identifier(statement, column) else {
                        index = end;
                        continue;
                    };
                    output.push_str(&statement[copied..index]);
                    output.push(' ');
                    copied = column;
                    index = after_name;
                    names.push(name);
                    continue;
                }
                index = end;
            }
            _ => index += 1,
        }
    }
    if names.is_empty() {
        return None;
    }
    output.push_str(&statement[copied..]);
    Some((output, names))
}

fn starts_with_alter_table(statement: &str) -> bool {
    let text = strip_leading_comments(statement);
    let words = text
        .split_whitespace()
        .take(2)
        .map(|word| word.to_ascii_uppercase())
        .collect::<Vec<_>>();
    words.len() == 2 && words[0] == "ALTER" && words[1] == "TABLE"
}

fn read_word(text: &str, start: usize) -> Option<(String, usize)> {
    let rest = text.get(start..)?;
    let mut characters = rest.char_indices();
    let (_, first) = characters.next()?;
    if !(first.is_alphabetic() || first == '_') {
        return None;
    }
    let mut end = start + first.len_utf8();
    for (offset, character) in characters {
        if character.is_alphanumeric() || character == '_' || character == '$' {
            end = start + offset + character.len_utf8();
        } else {
            break;
        }
    }
    Some((text[start..end].to_string(), end))
}

/// Iterate whitespace, `--` and `/* */` comments.
fn skip_whitespace(bytes: &[u8], index: &mut usize) {
    loop {
        while *index < bytes.len() && bytes[*index].is_ascii_whitespace() {
            *index += 1;
        }
        if bytes.get(*index) == Some(&b'-') && bytes.get(*index + 1) == Some(&b'-') {
            *index = skip_line_comment(bytes, *index);
            continue;
        }
        if bytes.get(*index) == Some(&b'/')
            && bytes.get(*index + 1) == Some(&b'*')
            && let Some(next) = skip_block_comment(bytes, *index)
        {
            *index = next;
            continue;
        }
        break;
    }
}

/// Read a bare or double-quoted identifier. Returns the spelling the statement
/// wrote: unquoted folded to upper case, quoted exact (the same rule the column
/// catalog compares stored display names under).
fn read_identifier(text: &str, start: usize) -> Option<(String, usize)> {
    let bytes = text.as_bytes();
    if bytes.get(start) == Some(&b'"') {
        let end = skip_quoted(bytes, start, b'"')?;
        let inner = text.get(start + 1..end.saturating_sub(1))?;
        return Some((inner.replace("\"\"", "\""), end));
    }
    match bytes.get(start) {
        Some(byte) if byte.is_ascii_alphabetic() || *byte == b'_' => {
            let (word, end) = read_word(text, start)?;
            Some((word.to_uppercase(), end))
        }
        _ => None,
    }
}

/// Rewrite the `ALTER TABLE` clauses `sqlparser` cannot parse (Snowflake's
/// `SET`/`UNSET` properties and column `COMMENT`) into `SET TBLPROPERTIES`
/// markers the engine interprets.
pub fn rewrite_alter_set(sql: &str) -> Option<String> {
    let statements = split_statements(sql)?;
    let mut changed = false;
    let mut rewritten = Vec::with_capacity(statements.len());
    for statement in statements {
        match rewrite_alter_set_statement(&statement) {
            Some(statement) => {
                changed = true;
                rewritten.push(statement);
            }
            None => rewritten.push(statement),
        }
    }
    changed.then(|| rewritten.join("; "))
}

#[derive(Debug, Clone, PartialEq)]
enum AlterToken {
    Word(String),
    Quoted(String),
    Literal(String),
    Number(String),
    Equal,
    Comma,
    Dot,
    Other(char),
}

impl AlterToken {
    fn text(&self) -> String {
        match self {
            Self::Word(word) => word.clone(),
            Self::Quoted(ident) => format!("\"{}\"", ident.replace('"', "\"\"")),
            Self::Literal(value) => format!("'{}'", value.replace('\'', "''")),
            Self::Number(number) => number.clone(),
            Self::Equal => "=".to_string(),
            Self::Comma => ",".to_string(),
            Self::Dot => ".".to_string(),
            Self::Other(character) => character.to_string(),
        }
    }
}

fn tokenize_alter(statement: &str) -> Vec<AlterToken> {
    let bytes = statement.as_bytes();
    let mut tokens = Vec::new();
    let mut index = 0usize;
    while index < bytes.len() {
        match bytes[index] {
            byte if byte.is_ascii_whitespace() => index += 1,
            b'-' if bytes.get(index + 1) == Some(&b'-') => {
                index = skip_line_comment(bytes, index);
            }
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                index = skip_block_comment(bytes, index).unwrap_or(bytes.len());
            }
            b'\'' => {
                let end = skip_quoted(bytes, index, b'\'').unwrap_or(bytes.len());
                let inner_end = end.saturating_sub(1).max(index + 1);
                let text = statement
                    .get(index + 1..inner_end)
                    .unwrap_or_default()
                    .replace("''", "'");
                tokens.push(AlterToken::Literal(text));
                index = end;
            }
            b'"' => {
                let end = skip_quoted(bytes, index, b'"').unwrap_or(bytes.len());
                let raw = &statement[index + 1..end.saturating_sub(1)];
                tokens.push(AlterToken::Quoted(raw.replace("\"\"", "\"")));
                index = end;
            }
            b'=' => {
                tokens.push(AlterToken::Equal);
                index += 1;
            }
            b',' => {
                tokens.push(AlterToken::Comma);
                index += 1;
            }
            b'.' => {
                tokens.push(AlterToken::Dot);
                index += 1;
            }
            byte if byte.is_ascii_digit() => {
                let start = index;
                while index < bytes.len()
                    && (bytes[index].is_ascii_alphanumeric()
                        || bytes[index] == b'.'
                        || bytes[index] == b'-'
                        || bytes[index] == b'+')
                {
                    index += 1;
                }
                tokens.push(AlterToken::Number(statement[start..index].to_string()));
            }
            byte if byte.is_ascii_alphabetic() || byte == b'_' => {
                let (word, end) = read_word(statement, index).unwrap_or_default();
                tokens.push(AlterToken::Word(word));
                index = end;
            }
            other => {
                tokens.push(AlterToken::Other(other as char));
                index += 1;
            }
        }
    }
    tokens
}

fn rewrite_alter_set_statement(statement: &str) -> Option<String> {
    if !starts_with_alter_table(statement) {
        return None;
    }
    let tokens = tokenize_alter(statement);
    let mut cursor = 2usize;
    let word_at = |cursor: usize| match tokens.get(cursor) {
        Some(AlterToken::Word(word)) => Some(word.to_ascii_uppercase()),
        _ => None,
    };
    if word_at(0).as_deref() != Some("ALTER") || word_at(1).as_deref() != Some("TABLE") {
        return None;
    }
    let mut if_exists = false;
    if word_at(cursor).as_deref() == Some("IF") && word_at(cursor + 1).as_deref() == Some("EXISTS")
    {
        if_exists = true;
        cursor += 2;
    }
    // Object name: identifier ( . identifier )*
    let mut name = Vec::new();
    loop {
        match tokens.get(cursor)? {
            AlterToken::Word(_) | AlterToken::Quoted(_) => {
                name.push(tokens[cursor].text());
                cursor += 1;
            }
            _ => return None,
        }
        if tokens.get(cursor) == Some(&AlterToken::Dot) {
            cursor += 1;
            continue;
        }
        break;
    }
    let mut markers: Vec<(String, String)> = Vec::new();
    while cursor < tokens.len() {
        match word_at(cursor).as_deref() {
            Some("SET") => {
                cursor += 1;
                if word_at(cursor).as_deref() == Some("TBLPROPERTIES") {
                    return None;
                }
                loop {
                    let key = match tokens.get(cursor)? {
                        AlterToken::Word(key) | AlterToken::Quoted(key) => key.clone(),
                        _ => return None,
                    };
                    cursor += 1;
                    if tokens.get(cursor) != Some(&AlterToken::Equal) {
                        return None;
                    }
                    cursor += 1;
                    let value = match tokens.get(cursor)? {
                        AlterToken::Word(value)
                        | AlterToken::Quoted(value)
                        | AlterToken::Literal(value)
                        | AlterToken::Number(value) => value.clone(),
                        _ => return None,
                    };
                    cursor += 1;
                    markers.push((format!("__sf_set_{}", key.to_lowercase()), value));
                    if tokens.get(cursor) == Some(&AlterToken::Comma) {
                        cursor += 1;
                        continue;
                    }
                    // Another `key = value` without a comma.
                    let next_is_pair = matches!(
                        (tokens.get(cursor), tokens.get(cursor + 1)),
                        (
                            Some(AlterToken::Word(_)) | Some(AlterToken::Quoted(_)),
                            Some(AlterToken::Equal)
                        )
                    );
                    if next_is_pair {
                        continue;
                    }
                    break;
                }
            }
            Some("UNSET") => {
                cursor += 1;
                loop {
                    let key = match tokens.get(cursor)? {
                        AlterToken::Word(key) | AlterToken::Quoted(key) => key.clone(),
                        _ => return None,
                    };
                    cursor += 1;
                    markers.push((
                        format!("__sf_unset_{}", key.to_lowercase()),
                        "1".to_string(),
                    ));
                    if tokens.get(cursor) == Some(&AlterToken::Comma) {
                        cursor += 1;
                        continue;
                    }
                    break;
                }
            }
            Some("RENAME") => {
                cursor += 1;
                if word_at(cursor).as_deref() != Some("CONSTRAINT") {
                    // `RENAME TO` / `RENAME COLUMN` are handled by sqlparser.
                    return None;
                }
                cursor += 1;
                let old = match tokens.get(cursor)? {
                    AlterToken::Word(name) | AlterToken::Quoted(name) => name.clone(),
                    _ => return None,
                };
                cursor += 1;
                if word_at(cursor).as_deref() != Some("TO") {
                    return None;
                }
                cursor += 1;
                let new = match tokens.get(cursor)? {
                    AlterToken::Word(name) => name.to_uppercase(),
                    AlterToken::Quoted(name) => name.clone(),
                    _ => return None,
                };
                cursor += 1;
                markers.push((
                    format!("__sf_rename_constraint_{}", old.to_lowercase()),
                    new,
                ));
            }
            Some("ALTER") | Some("MODIFY") => {
                cursor += 1;
                if word_at(cursor).as_deref() == Some("COLUMN") {
                    cursor += 1;
                }
                // Carry the spelling the statement wrote, not the folded key: a
                // column is reached by the spelling it was created under, so
                // `ALTER COLUMN b COMMENT` is a different column from `"b"`.
                let column = match tokens.get(cursor)? {
                    AlterToken::Word(column) => column.to_uppercase(),
                    AlterToken::Quoted(column) => column.clone(),
                    _ => return None,
                };
                cursor += 1;
                match word_at(cursor).as_deref() {
                    Some("COMMENT") => {
                        cursor += 1;
                        let AlterToken::Literal(text) = tokens.get(cursor)? else {
                            return None;
                        };
                        markers.push((format!("__sf_col_comment_{column}"), text.clone()));
                        cursor += 1;
                    }
                    Some("UNSET") => {
                        cursor += 1;
                        if word_at(cursor).as_deref() != Some("COMMENT") {
                            return None;
                        }
                        cursor += 1;
                        markers.push((format!("__sf_col_comment_unset_{column}"), "1".to_string()));
                    }
                    _ => return None,
                }
            }
            _ => return None,
        }
        if tokens.get(cursor) == Some(&AlterToken::Comma) {
            cursor += 1;
        }
    }
    if markers.is_empty() {
        return None;
    }
    let mut sql = String::from("ALTER TABLE ");
    if if_exists {
        sql.push_str("IF EXISTS ");
    }
    sql.push_str(&name.join("."));
    sql.push_str(" SET TBLPROPERTIES (");
    sql.push_str(
        &markers
            .iter()
            .map(|(key, value)| {
                format!(
                    "'{}' = '{}'",
                    key.replace('\'', "''"),
                    value.replace('\'', "''")
                )
            })
            .collect::<Vec<_>>()
            .join(", "),
    );
    sql.push(')');
    Some(sql)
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
    fn blanks_add_column_if_not_exists_and_reports_the_names() {
        let (sql, flags) = rewrite_alter_add_column_if_not_exists(
            "ALTER TABLE t ADD COLUMN IF NOT EXISTS a INT; \
             ALTER TABLE t ADD a INT",
        )
        .unwrap();
        assert!(sql.to_uppercase().contains("ADD COLUMN  A INT"), "{sql}");
        assert!(!sql.to_uppercase().contains("IF NOT EXISTS"));
        assert_eq!(flags, vec![vec!["A".to_string()], vec![]]);
        assert!(rewrite_alter_add_column_if_not_exists("CREATE TABLE t (a INT)").is_none());
    }

    #[test]
    fn rewrites_set_unset_and_column_comments_into_markers() {
        let sql = rewrite_alter_set(
            "ALTER TABLE t SET COMMENT = 'hi' DATA_RETENTION_TIME_IN_DAYS = 2 \
             CHANGE_TRACKING = TRUE",
        )
        .unwrap();
        assert!(sql.contains("SET TBLPROPERTIES"), "{sql}");
        assert!(sql.contains("'__sf_set_comment' = 'hi'"), "{sql}");
        assert!(
            sql.contains("'__sf_set_data_retention_time_in_days' = '2'"),
            "{sql}"
        );
        assert!(sql.contains("'__sf_set_change_tracking' = 'TRUE'"), "{sql}");

        let sql = rewrite_alter_set("ALTER TABLE t UNSET COMMENT").unwrap();
        assert!(sql.contains("'__sf_unset_comment' = '1'"), "{sql}");

        let sql = rewrite_alter_set("ALTER TABLE t ALTER COLUMN a COMMENT 'note'").unwrap();
        assert!(sql.contains("'__sf_col_comment_A' = 'note'"), "{sql}");

        let sql = rewrite_alter_set("ALTER TABLE t MODIFY COLUMN a UNSET COMMENT").unwrap();
        assert!(sql.contains("'__sf_col_comment_unset_A' = '1'"), "{sql}");

        let sql = rewrite_alter_set("ALTER TABLE t RENAME CONSTRAINT old TO new").unwrap();
        assert!(
            sql.contains("'__sf_rename_constraint_old' = 'NEW'"),
            "{sql}"
        );

        // Parsed normally.
        assert!(rewrite_alter_set("ALTER TABLE t ADD COLUMN a INT").is_none());
        assert!(rewrite_alter_set("ALTER TABLE t ALTER COLUMN a SET DEFAULT 1").is_none());
        assert!(rewrite_alter_set("SELECT 1").is_none());
    }

    #[test]
    fn drops_the_recursive_view_keyword_and_recovers_the_flag() {
        assert_eq!(
            rewrite_create_recursive_view(
                "CREATE RECURSIVE VIEW v (a, b) AS (SELECT 1 UNION ALL SELECT a FROM v)"
            )
            .as_deref(),
            Some("CREATE VIEW v (a, b) AS (SELECT 1 UNION ALL SELECT a FROM v)")
        );
        assert_eq!(
            rewrite_create_recursive_view(
                "create or replace secure recursive view \"My View\" (a) as (select 1)"
            )
            .as_deref(),
            Some("create or replace secure view \"My View\" (a) as (select 1)")
        );
        // Everything else is left alone.
        assert!(rewrite_create_recursive_view("CREATE VIEW v AS SELECT 1").is_none());
        assert!(
            rewrite_create_recursive_view("CREATE RECURSIVE TABLE t (a INT)").is_none(),
            "RECURSIVE without VIEW is not a recursive view"
        );
        assert!(rewrite_create_recursive_view("SELECT 1").is_none());

        assert_eq!(
            create_recursive_view_flags(
                "CREATE RECURSIVE VIEW v (a) AS (SELECT 1); CREATE VIEW w AS SELECT 1",
                2
            ),
            Some(vec![true, false])
        );
        // A flag is never attached to the wrong statement.
        assert!(
            create_recursive_view_flags("CREATE RECURSIVE VIEW v (a) AS (SELECT 1)", 2).is_none()
        );
    }

    #[test]
    fn recovers_the_clone_time_travel_clause() {
        let clauses = clone_time_travel_clauses(
            "CREATE TABLE c CLONE src AT (OFFSET => -60); \
             CREATE TABLE d CLONE src",
            2,
        )
        .unwrap();
        assert_eq!(clauses[0].as_deref(), Some("AT (OFFSET => -60)"));
        assert!(clauses[1].is_none());
        assert!(
            clone_time_travel_clauses("CREATE TABLE c CLONE src AT (OFFSET => -60)", 2).is_none()
        );
    }

    #[test]
    fn does_not_rewrite_typed_ctas() {
        assert!(rewrite_names_only_ctas("CREATE TABLE t (p INT) AS SELECT 1").is_none());
        assert!(rewrite_names_only_ctas("CREATE TABLE t (a INT)").is_none());
        assert!(rewrite_names_only_ctas("SELECT 1").is_none());
    }
}
