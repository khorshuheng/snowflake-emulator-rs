//! Parsing of Snowflake file-format options into [`StageFileFormat`].
//!
//! The same option set appears on `CREATE STAGE`, on `COPY INTO ... FILE_FORMAT`,
//! and inline on a stage reference in a query (`FROM @stage (FILE_FORMAT =>
//! (TYPE=CSV))`), so every entry point funnels through [`apply_option_pairs`].

use datafusion::sql::sqlparser::ast::helpers::key_value_options::{
    KeyValueOptionKind, KeyValueOptions,
};
use std::path::PathBuf;
use std::sync::Arc;

use super::text_scan::matching_paren;
use crate::catalog::{CatalogStore, ResolvedStage, StageFileFormat, StageFileType};
use crate::engine::session::Session;
use crate::engine::sql_value_string;
use crate::error::EmulatorError;

/// One `NAME = value` option of a file format clause, with the value as written
/// (never unescaped, never type-checked: the table decides both).
pub(crate) type OptionPair = (String, String);

/// Whether a key names a file format instead of one of its options.
pub(crate) fn is_file_format_key(name: &str) -> bool {
    name.trim().eq_ignore_ascii_case("FILE_FORMAT")
        || name.trim().eq_ignore_ascii_case("FORMAT_NAME")
}

/// Whether a key states the format's `TYPE`.
pub(crate) fn is_type_key(name: &str) -> bool {
    let name = name.trim();
    name.eq_ignore_ascii_case("TYPE") || name.eq_ignore_ascii_case("FORMAT_TYPE")
}

/// Split `FILE_FORMAT => 'name'` / `FORMAT_NAME = 'name'` from the options that
/// override it.
///
/// A `COPY INTO` and a stage reference both reach this shape: the option list
/// carries the name, and every other key in it is an inline override. Naming two
/// different formats in one clause is rejected rather than resolved by order.
pub(crate) fn take_named_format(
    pairs: Vec<OptionPair>,
) -> Result<(Option<String>, Vec<OptionPair>), EmulatorError> {
    let mut named: Option<String> = None;
    let mut inline = Vec::with_capacity(pairs.len());
    for (name, value) in pairs {
        if !is_file_format_key(&name) {
            inline.push((name, value));
            continue;
        }
        let candidate = value.trim().trim_matches('\'').to_string();
        match &named {
            Some(existing) if !existing.eq_ignore_ascii_case(&candidate) => {
                return Err(EmulatorError::Sql(format!(
                    "Conflicting file format names '{existing}' and '{candidate}' in one clause"
                )));
            }
            Some(_) => {}
            None => named = Some(candidate),
        }
    }
    Ok((named, inline))
}

/// Flatten `FILE_FORMAT (...)` into `(NAME, value)` pairs, keeping repeated
/// options (`NULL_IF`) intact.
pub(crate) fn option_pairs(
    options: &KeyValueOptions,
) -> Result<Vec<(String, String)>, EmulatorError> {
    let mut pairs = Vec::with_capacity(options.options.len());
    for option in &options.options {
        let name = option.option_name.to_uppercase();
        match &option.option_value {
            KeyValueOptionKind::Single(value) => {
                pairs.push((name, sql_value_string(&value.value)));
            }
            KeyValueOptionKind::Multi(values) => {
                for value in values {
                    pairs.push((name.clone(), sql_value_string(&value.value)));
                }
            }
            KeyValueOptionKind::KeyValueOptions(nested) => {
                return Err(EmulatorError::Unsupported(format!(
                    "nested file format option {name}: {nested}"
                )));
            }
        }
    }
    Ok(pairs)
}

/// The `(NAME, value)` pairs of the positional `(TYPE=CSV, SKIP_HEADER=1)`
/// argument of a stage reference such as `FROM @stage (FILE_FORMAT => (...))`.
pub(crate) fn option_pairs_from_expression(
    expression: &datafusion::sql::sqlparser::ast::Expr,
) -> Result<Vec<OptionPair>, EmulatorError> {
    use datafusion::sql::sqlparser::ast::{BinaryOperator, Expr};

    // sqlparser parses `(A=1, B=2)` as a tuple and `(A=1)` as a nested
    // comparison, so both shapes have to be unwrapped.
    let items: Vec<&Expr> = match expression {
        Expr::Tuple(items) => items.iter().collect(),
        Expr::Nested(inner) => vec![inner.as_ref()],
        Expr::BinaryOp { .. } => vec![expression],
        other => {
            return Err(EmulatorError::Unsupported(format!(
                "stage FILE_FORMAT argument {other}; inline the file format options or name a stored format"
            )));
        }
    };
    let mut pairs = Vec::with_capacity(items.len());
    for item in items {
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = item
        else {
            return Err(EmulatorError::Sql(format!(
                "stage FILE_FORMAT argument {item} must be NAME=value"
            )));
        };
        let name = match left.as_ref() {
            Expr::Identifier(name) => name,
            Expr::CompoundIdentifier(parts) if !parts.is_empty() => parts.last().unwrap(),
            _ => {
                return Err(EmulatorError::Sql(format!(
                    "stage FILE_FORMAT argument {item} must be NAME=value"
                )));
            }
        };
        pairs.push((name.value.to_uppercase(), sql_value_text(right)?));
    }
    Ok(pairs)
}

fn sql_value_text(
    expression: &datafusion::sql::sqlparser::ast::Expr,
) -> Result<String, EmulatorError> {
    use datafusion::sql::sqlparser::ast::{Expr, Value};

    match expression {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text)
            | Value::DoubleQuotedString(text)
            | Value::EscapedStringLiteral(text)
            | Value::SingleQuotedRawStringLiteral(text)
            | Value::DoubleQuotedRawStringLiteral(text) => Ok(text.clone()),
            Value::Number(text, _) => Ok(text.clone()),
            Value::Boolean(flag) => Ok(flag.to_string()),
            Value::Null => Ok("NULL".to_string()),
            other => Err(EmulatorError::Unsupported(format!(
                "stage file format value {other}"
            ))),
        },
        Expr::Identifier(identifier) => Ok(identifier.value.clone()),
        Expr::Nested(inner) => sql_value_text(inner),
        other => Err(EmulatorError::Unsupported(format!(
            "stage file format value {other}"
        ))),
    }
}

/// Apply `(NAME, value)` option pairs, where values are the raw SQL literal
/// text (already unquoted).
pub(crate) fn apply_option_pairs(
    base: &StageFileFormat,
    pairs: &[(String, String)],
) -> Result<StageFileFormat, EmulatorError> {
    let mut format = base.clone();
    for (name, raw) in pairs {
        let name = name.trim().to_uppercase();
        let value = unescape_option_value(raw);
        match name.as_str() {
            "TYPE" | "FORMAT_TYPE" => format.file_type = parse_file_type(&value)?,
            "SKIP_HEADER" => {
                // The value is a `NUMBER`, and every surface that reports it
                // (DESCRIBE STAGE, `INFORMATION_SCHEMA.FILE_FORMATS`) is an
                // Int64, so a larger one would be stored and then reported as
                // NULL. It is rejected where it is read instead.
                let skip = value.trim().parse::<u64>().map_err(|_| {
                    EmulatorError::Sql(format!("invalid SKIP_HEADER value '{value}'"))
                })?;
                if skip > i64::MAX as u64 {
                    return Err(EmulatorError::Sql(format!(
                        "invalid SKIP_HEADER value '{value}'"
                    )));
                }
                format.skip_header = skip;
            }
            "FIELD_DELIMITER" => format.field_delimiter = Some(value),
            "RECORD_DELIMITER" => format.record_delimiter = Some(value),
            "FIELD_OPTIONALLY_ENCLOSED_BY" => format.field_optionally_enclosed_by = Some(value),
            "ESCAPE" => format.escape = Some(value),
            "ESCAPE_UNENCLOSED_FIELD" => format.escape_unenclosed_field = Some(value),
            "NULL_IF" => format.null_if.push(value),
            "COMPRESSION" => format.compression = Some(value),
            "TRIM_SPACE" => format.trim_space = parse_bool(&name, &value)?,
            "EMPTY_FIELD_AS_NULL" => format.empty_field_as_null = parse_bool(&name, &value)?,
            "SKIP_BLANK_LINES" => format.skip_blank_lines = parse_bool(&name, &value)?,
            "ERROR_ON_COLUMN_COUNT_MISMATCH" => {
                format.error_on_column_count_mismatch = parse_bool(&name, &value)?;
            }
            "BINARY_FORMAT" => format.binary_format = Some(value.to_uppercase()),
            "DATE_FORMAT" => format.date_format = Some(value),
            "TIME_FORMAT" => format.time_format = Some(value),
            "TIMESTAMP_FORMAT" => format.timestamp_format = Some(value),
            "ENCODING" => format.encoding = Some(value.to_uppercase()),
            "FILE_EXTENSION" => format.file_extension = Some(value),
            "MULTI_LINE" => format.multi_line = parse_bool(&name, &value)?,
            "STRIP_OUTER_ARRAY" => format.strip_outer_array = parse_bool(&name, &value)?,
            "STRIP_NULL_VALUES" => format.strip_null_values = parse_bool(&name, &value)?,
            "REPLACE_INVALID_CHARACTERS" => {
                format.replace_invalid_characters = parse_bool(&name, &value)?;
            }
            "VALIDATE_UTF8" => format.validate_utf8 = parse_bool(&name, &value)?,
            other => {
                return Err(EmulatorError::Unsupported(format!(
                    "file format option {other}"
                )));
            }
        }
    }
    Ok(format)
}

fn parse_file_type(value: &str) -> Result<StageFileType, EmulatorError> {
    StageFileType::parse(value).ok_or_else(|| {
        EmulatorError::Unsupported(format!("file format TYPE={}", value.trim().to_uppercase()))
    })
}

/// The format a read of a stage uses, after the documented resolution order.
#[derive(Debug, Clone)]
pub(crate) struct StageReadFormat {
    pub format: StageFileFormat,
    /// The named format whose `TYPE` the read uses, when one did. Kept so a file
    /// that the named format cannot read is reported against the object name
    /// instead of surfacing as a parser error from the file reader.
    pub named_type: Option<String>,
    /// Whether any level stated a `TYPE`. When none did, the staged files'
    /// extensions decide (see [`infer_file_type`]).
    pub type_stated: bool,
}

/// Resolve the file format of a read, in the documented order: inline options,
/// then the named format, then the stage's own default.
///
/// The fourth step - a file's extension deciding - only applies when none of the
/// three stated a `TYPE`; the caller runs [`infer_file_type`] once it has the
/// files. A named format always pins a type: its `TYPE` defaults to `CSV`, as
/// `CREATE FILE FORMAT` documents, so it is a statement about the data even when
/// the clause was omitted.
///
/// `base` and `type_stated` describe the level below the inline clause: the stage's
/// stored default for a read, or [`StageFileFormat::default`] for a `CREATE STAGE`
/// that is about to store the result.
pub(crate) async fn read_format(
    catalog: &Arc<CatalogStore>,
    session: &Session,
    base: &StageFileFormat,
    base_type_stated: bool,
    named: Option<&str>,
    inline: &[OptionPair],
) -> Result<StageReadFormat, EmulatorError> {
    let mut type_stated = base_type_stated || inline.iter().any(|(name, _)| is_type_key(name));
    let (base, named_type) = match named {
        Some(name) => {
            let (database, schema, format_name) = resolve_file_format_name(name, session)?;
            let definition = catalog
                .file_format_definition(&database, &schema, &format_name)
                .await
                .ok_or_else(|| {
                    EmulatorError::Sql(format!(
                        "File format '{database}.{schema}.{format_name}' does not exist or not \
                         authorized."
                    ))
                })?;
            type_stated = true;
            (definition.format, Some(format_name))
        }
        None => (base.clone(), None),
    };
    Ok(StageReadFormat {
        format: apply_option_pairs(&base, inline)?,
        named_type,
        type_stated,
    })
}

/// Split `db.schema.name` / `schema.name` / `name` and fold the unquoted parts
/// the way Snowflake folds identifiers.
fn resolve_file_format_name(
    name: &str,
    session: &Session,
) -> Result<(String, String, String), EmulatorError> {
    let parts = name
        .split('.')
        .map(|part| part.trim().trim_matches('"'))
        .collect::<Vec<_>>();
    let (database, schema, format_name) = match parts.as_slice() {
        [name] => (
            session.database.clone(),
            session.schema.clone(),
            name.to_string(),
        ),
        [schema, name] => (
            session.database.clone(),
            schema.to_string(),
            name.to_string(),
        ),
        [database, schema, name] => (database.to_string(), schema.to_string(), name.to_string()),
        _ => {
            return Err(EmulatorError::InvalidIdentifier(format!(
                "file format name '{name}'"
            )));
        }
    };
    if format_name.is_empty() {
        return Err(EmulatorError::InvalidIdentifier(format!(
            "file format name '{name}'"
        )));
    }
    Ok((
        database.to_uppercase(),
        schema.to_uppercase(),
        format_name.to_uppercase(),
    ))
}

/// Whether a staged file belongs to `format`'s type, honouring `FILE_EXTENSION`.
pub(crate) fn format_matches_file(format: &StageFileFormat, name: &str) -> bool {
    match format
        .file_extension
        .as_deref()
        .map(|value| value.trim().to_lowercase())
    {
        Some(extension) => name.to_lowercase().ends_with(&format!(".{extension}")),
        None => format.file_type.matches_file(name),
    }
}

/// Decide the file type from the staged files' extensions.
///
/// This is the last step of the resolution order, reached only when neither the
/// inline clause, the named format, nor the stage itself stated a `TYPE`. A
/// location holding several formats cannot be read as one relation (a JSON record
/// exposes `$1` while CSV exposes `$1`..`$n`), so it is an error that names the
/// types found rather than a silent pick.
pub(crate) fn infer_file_type(
    stage: &ResolvedStage,
    candidates: &[(String, PathBuf)],
) -> Result<Option<StageFileType>, EmulatorError> {
    let mut found: Vec<StageFileType> = Vec::new();
    for (name, _) in candidates {
        let file_type = StageFileType::ALL
            .into_iter()
            .find(|file_type| file_type.matches_file(name))
            // An unknown extension reads as CSV, which is also the default a
            // stage file format carries.
            .unwrap_or(StageFileType::Csv);
        if !found.contains(&file_type) {
            found.push(file_type);
        }
    }
    match found.len() {
        0 => Ok(None),
        1 => Ok(Some(found[0])),
        _ => Err(EmulatorError::Sql(format!(
            "Staged location '{}' mixes file formats ({}); read it with an explicit \
             FILE_FORMAT => (TYPE = …) clause.",
            stage.reference.display_name(),
            found
                .iter()
                .map(|file_type| file_type.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ))),
    }
}

/// Reject a named format whose `TYPE` cannot read the files it was pointed at.
///
/// A `COPY INTO` that names a `PARQUET` format and then reads `.csv` files loads
/// nothing (or fails inside the reader with a message about the file bytes).
/// Snowflake reports the mismatch, and so does this check. A location that holds
/// no files at all is still a successful no-op load, as everywhere else, and an
/// inline `TYPE` that overrides the named format is the caller's decision.
pub(crate) fn check_named_format_files(
    stage: &ResolvedStage,
    read: &StageReadFormat,
    candidates: &[(String, PathBuf)],
    targets: &[(String, PathBuf)],
) -> Result<(), EmulatorError> {
    let Some(name) = &read.named_type else {
        return Ok(());
    };
    let file_type = read.format.file_type;
    for (file, _) in targets {
        if !file_type.matches_file(file) {
            return Err(EmulatorError::Sql(format!(
                "File '{file}' is not a {} file; file format '{name}' is TYPE = {}.",
                file_type.as_str(),
                file_type.as_str()
            )));
        }
    }
    // The empty-load case is only the wrong-TYPE case when a file's own
    // extension disagrees with the format; `FILE_EXTENSION` narrowing the
    // selection is the caller's decision and keeps the documented empty load.
    if targets.is_empty()
        && candidates
            .iter()
            .any(|(file, _)| !file_type.matches_file(file))
    {
        return Err(EmulatorError::Sql(format!(
            "Staged location '{}' holds no {} files; file format '{name}' is TYPE = {}.",
            stage.reference.display_name(),
            file_type.as_str(),
            file_type.as_str()
        )));
    }
    Ok(())
}

fn parse_bool(name: &str, value: &str) -> Result<bool, EmulatorError> {
    match value.trim().to_uppercase().as_str() {
        "TRUE" | "T" | "YES" | "Y" | "1" => Ok(true),
        "FALSE" | "F" | "NO" | "N" | "0" => Ok(false),
        other => Err(EmulatorError::Sql(format!(
            "invalid {name} value '{other}'"
        ))),
    }
}

/// Snowflake string options accept C-style escapes (`'\t'`, `'\\'`).
pub(crate) fn unescape_option_value(raw: &str) -> String {
    if !raw.contains('\\') {
        return raw.to_string();
    }
    let characters: Vec<char> = raw.chars().collect();
    let mut output = String::with_capacity(raw.len());
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        if character != '\\' || index + 1 >= characters.len() {
            output.push(character);
            index += 1;
            continue;
        }
        let next = characters[index + 1];
        index += 2;
        match next {
            'n' => output.push('\n'),
            't' => output.push('\t'),
            'r' => output.push('\r'),
            '0' => output.push('\0'),
            '\\' => output.push('\\'),
            '\'' => output.push('\''),
            '"' => output.push('"'),
            'x' => {
                let hex: String = characters[index..(index + 2).min(characters.len())]
                    .iter()
                    .collect();
                if let Ok(byte) = u8::from_str_radix(&hex, 16) {
                    output.push(byte as char);
                    index += 2;
                } else {
                    output.push('x');
                }
            }
            other => {
                output.push('\\');
                output.push(other);
            }
        }
    }
    output
}

/// Rewrite the `=>` form of a `COPY INTO` file-format clause as the `=` form.
///
/// Snowflake accepts `COPY INTO t FROM @s FILE_FORMAT => 'name'`, but `sqlparser`
/// parses the clause as `FILE_FORMAT = (…)` only and rejects the arrow there. A
/// stage reference is the opposite case - `FROM @s (FILE_FORMAT => …)` is the
/// documented spelling and its `=>` belongs to the table-function grammar - so
/// only a `FILE_FORMAT` outside every parenthesis is rewritten. A bare value
/// becomes `(FORMAT_NAME = <value>)`, which is the same object reference.
pub(crate) fn normalize_file_format_arrow(sql: &str) -> String {
    // A case-insensitive scan without copying the statement: this pass runs on
    // every request, and the uppercase copy it would otherwise make is an
    // allocation the other pre-parse passes already pay for.
    let needle = b"FILE_FORMAT";
    if !sql
        .as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
    {
        return sql.to_string();
    }
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
    let mut depth = 0usize;
    while index < characters.len() {
        if let Some(length) = literal_or_comment_length(&characters, index) {
            output.extend(characters[index..index + length].iter());
            index += length;
            continue;
        }
        match characters[index] {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ => {}
        }
        if depth == 0 && starts_with_word(&characters, index, "FILE_FORMAT") {
            let mut cursor = skip_space(&characters, index + "FILE_FORMAT".len());
            if characters.get(cursor) == Some(&'=') {
                cursor = skip_space(&characters, cursor + 1);
                if characters.get(cursor) == Some(&'>') {
                    cursor = skip_space(&characters, cursor + 1);
                    if characters.get(cursor) == Some(&'(') {
                        // `FILE_FORMAT => (TYPE=CSV …)` is the inline group.
                        output.push_str("FILE_FORMAT = ");
                        index = cursor;
                        continue;
                    }
                    let end = value_end(&characters, cursor);
                    let value: String = characters[cursor..end].iter().collect();
                    output.push_str(&format!("FILE_FORMAT = (FORMAT_NAME = {value})"));
                    index = end;
                    continue;
                }
            }
        }
        output.push(characters[index]);
        index += 1;
    }
    output
}

/// Index just past one option value: a quoted run, or a bare `word.word` token.
fn value_end(characters: &[char], start: usize) -> usize {
    let mut index = start;
    if let Some(quote) = characters
        .get(index)
        .copied()
        .filter(|c| *c == '\'' || *c == '"')
    {
        index += 1;
        while index < characters.len() {
            if characters[index] == quote {
                if characters.get(index + 1) == Some(&quote) {
                    index += 2;
                    continue;
                }
                return index + 1;
            }
            index += 1;
        }
        return characters.len();
    }
    while characters.get(index).is_some_and(|character| {
        character.is_alphanumeric() || matches!(*character, '_' | '$' | '.' | '-')
    }) {
        index += 1;
    }
    index
}

/// Insert the commas Snowflake makes optional in inline stage options.
///
/// `FROM @stage (FILE_FORMAT => (TYPE=CSV SKIP_HEADER=1))` is valid Snowflake,
/// but sqlparser reads the parenthesised options as an expression tuple and
/// requires them comma separated. Options already separated by commas are left
/// untouched, and every other part of the statement is copied verbatim.
pub(crate) fn normalize_inline_options(sql: &str) -> String {
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
    while index < characters.len() {
        // String literals and comments are copied verbatim: options inside them
        // are data, not syntax.
        if let Some(length) = literal_or_comment_length(&characters, index) {
            output.extend(characters[index..index + length].iter());
            index += length;
            continue;
        }
        if starts_with_word(&characters, index, "FILE_FORMAT") {
            let mut cursor = index + "FILE_FORMAT".len();
            cursor = skip_space(&characters, cursor);
            let arrow = characters.get(cursor) == Some(&'=');
            if arrow {
                cursor += 1;
                if characters.get(cursor) == Some(&'>') {
                    cursor += 1;
                }
                cursor = skip_space(&characters, cursor);
                if characters.get(cursor) == Some(&'(')
                    && let Some(close) = matching_paren(&characters, cursor)
                {
                    let region: String = characters[cursor + 1..close].iter().collect();
                    let normalized = join_option_pairs(&region);
                    let head: String = characters[index..cursor + 1].iter().collect();
                    output.push_str(&head);
                    output.push_str(&normalized);
                    output.push(')');
                    index = close + 1;
                    continue;
                }
            }
        }
        output.push(characters[index]);
        index += 1;
    }
    output
}

/// Length of a string literal, quoted identifier, or comment starting at
/// `index`, or `None` when the character starts an ordinary token.
fn literal_or_comment_length(characters: &[char], index: usize) -> Option<usize> {
    let quote = match characters[index] {
        '\'' => '\'',
        '"' => '"',
        '-' if characters.get(index + 1) == Some(&'-') => {
            let mut cursor = index + 2;
            while cursor < characters.len() && characters[cursor] != '\n' {
                cursor += 1;
            }
            return Some(cursor - index);
        }
        '/' if characters.get(index + 1) == Some(&'*') => {
            let mut cursor = index + 2;
            while cursor + 1 < characters.len() {
                if characters[cursor] == '*' && characters[cursor + 1] == '/' {
                    return Some(cursor + 2 - index);
                }
                cursor += 1;
            }
            return Some(characters.len() - index);
        }
        _ => return None,
    };
    let mut cursor = index + 1;
    while cursor < characters.len() {
        if characters[cursor] == quote {
            if characters.get(cursor + 1) == Some(&quote) {
                cursor += 2;
                continue;
            }
            return Some(cursor + 1 - index);
        }
        cursor += 1;
    }
    Some(characters.len() - index)
}

fn starts_with_word(characters: &[char], index: usize, word: &str) -> bool {
    if index + word.len() > characters.len() {
        return false;
    }
    if index > 0 && (characters[index - 1].is_alphanumeric() || characters[index - 1] == '_') {
        return false;
    }
    characters[index..index + word.len()]
        .iter()
        .collect::<String>()
        .eq_ignore_ascii_case(word)
}

fn skip_space(characters: &[char], mut index: usize) -> usize {
    while characters
        .get(index)
        .is_some_and(|character| character.is_whitespace())
    {
        index += 1;
    }
    index
}

/// Rewrite `A=1 B=2` as `A=1, B=2` when the options are space separated.
fn join_option_pairs(region: &str) -> String {
    let characters: Vec<char> = region.chars().collect();
    let mut starts = Vec::new();
    let mut depth = 0usize;
    let mut single = false;
    let mut double = false;
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        if single {
            if character == '\'' {
                if characters.get(index + 1) == Some(&'\'') {
                    index += 2;
                    continue;
                }
                single = false;
            }
            index += 1;
            continue;
        }
        if double {
            if character == '"' {
                double = false;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' => single = true,
            '"' => double = true,
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => return region.trim().to_string(),
            _ => {}
        }
        if depth == 0 && (character.is_alphabetic() || character == '_') {
            let start = index;
            while characters
                .get(index)
                .is_some_and(|character| character.is_alphanumeric() || *character == '_')
            {
                index += 1;
            }
            let after_word = skip_space(&characters, index);
            if characters.get(after_word) == Some(&'=') {
                starts.push(start);
            }
            continue;
        }
        index += 1;
    }
    if starts.len() < 2 {
        return region.trim().to_string();
    }
    starts.push(characters.len());
    let mut pairs = Vec::with_capacity(starts.len() - 1);
    for window in starts.windows(2) {
        let text: String = characters[window[0]..window[1]].iter().collect();
        let text = text.trim().trim_end_matches(',').trim().to_string();
        if !text.is_empty() {
            pairs.push(text);
        }
    }
    pairs.join(", ")
}

/// Translate a Snowflake date/time picture (`YYYY-MM-DD HH24:MI:SS.FF3`) into a
/// `chrono` format string.
pub(crate) fn snowflake_picture_to_chrono(picture: &str) -> Result<String, EmulatorError> {
    let characters: Vec<char> = picture.chars().collect();
    let mut output = String::with_capacity(picture.len() + 8);
    let mut index = 0;
    while index < characters.len() {
        let remaining = &characters[index..];
        let upper = |count: usize| -> String {
            remaining
                .iter()
                .take(count)
                .collect::<String>()
                .to_uppercase()
        };
        if remaining.len() >= 4 && upper(4) == "YYYY" {
            output.push_str("%Y");
            index += 4;
        } else if remaining.len() >= 2 && upper(2) == "YY" {
            output.push_str("%y");
            index += 2;
        } else if remaining.len() >= 4 && upper(4) == "HH24" {
            output.push_str("%H");
            index += 4;
        } else if remaining.len() >= 4 && upper(4) == "HH12" {
            output.push_str("%I");
            index += 4;
        } else if remaining.len() >= 3 && upper(3) == "MON" {
            output.push_str("%b");
            index += 3;
        } else if remaining.len() >= 4 && upper(4) == "MONTH" {
            output.push_str("%B");
            index += 4;
        } else if remaining.len() >= 2 && upper(2) == "MM" {
            output.push_str("%m");
            index += 2;
        } else if remaining.len() >= 2 && upper(2) == "DD" {
            output.push_str("%d");
            index += 2;
        } else if remaining.len() >= 2 && upper(2) == "HH" {
            output.push_str("%H");
            index += 2;
        } else if remaining.len() >= 2 && upper(2) == "MI" {
            output.push_str("%M");
            index += 2;
        } else if remaining.len() >= 2 && upper(2) == "SS" {
            output.push_str("%S");
            index += 2;
        } else if remaining.len() >= 4 && upper(4) == "FFTS" {
            output.push_str("%.f");
            index += 4;
        } else if remaining.len() >= 3 && upper(2) == "FF" && remaining[2].is_ascii_digit() {
            let digits = remaining[2].to_digit(10).unwrap_or(9).clamp(1, 9);
            output.push_str(&format!("%.{digits}f"));
            index += 3;
        } else if remaining.len() >= 2 && upper(2) == "FF" {
            output.push_str("%.f");
            index += 2;
        } else if remaining.len() >= 7 && upper(7) == "TZH:TZM" {
            // Snowflake `TZH:TZM` is `+08:00`; `chrono` accepts either form for
            // `%z`, so both pictures map to the same specifier.
            output.push_str("%z");
            index += 7;
        } else if remaining.len() >= 6 && upper(6) == "TZHTZM" {
            output.push_str("%z");
            index += 6;
        } else if remaining.len() >= 3 && upper(3) == "TZH" {
            return Err(EmulatorError::Unsupported(
                "date format element TZH without TZM".to_string(),
            ));
        } else if remaining.len() >= 3 && upper(3) == "TZM" {
            return Err(EmulatorError::Unsupported(
                "date format element TZM without TZH".to_string(),
            ));
        } else if remaining.len() >= 2 && (upper(2) == "AM" || upper(2) == "PM") {
            output.push_str("%p");
            index += 2;
        } else if remaining.len() >= 3 && upper(3) == "DY" {
            output.push_str("%a");
            index += 3;
        } else if remaining.len() >= 4 && upper(4) == "DAY" {
            output.push_str("%A");
            index += 4;
        } else if remaining.len() >= 3 && upper(3) == "DDD" {
            output.push_str("%j");
            index += 3;
        } else if remaining.len() >= 2 && upper(2) == "Q" {
            return Err(EmulatorError::Unsupported(
                "date format element Q".to_string(),
            ));
        } else if remaining.len() >= 3 && remaining[0] == '.' && upper(3).starts_with(".FF") {
            // `chrono`'s `%.Nf` already emits the decimal point.
            index += 1;
        } else {
            let character = characters[index];
            if character == '%' {
                output.push_str("%%");
            } else {
                output.push(character);
            }
            index += 1;
        }
    }
    Ok(output)
}

/// Whether a Snowflake picture describes a value with a UTC offset.
pub(crate) fn snowflake_picture_has_offset(picture: &str) -> bool {
    picture.to_uppercase().contains("TZH")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unescapes_c_style_option_values() {
        assert_eq!(unescape_option_value("\\t"), "\t");
        assert_eq!(unescape_option_value("\\\\N"), "\\N");
        assert_eq!(unescape_option_value("|"), "|");
    }

    #[test]
    fn translates_snowflake_pictures() {
        assert_eq!(
            snowflake_picture_to_chrono("YYYY-MM-DD").unwrap(),
            "%Y-%m-%d"
        );
        assert_eq!(
            snowflake_picture_to_chrono("YYYY-MM-DD HH24:MI:SS.FF3").unwrap(),
            "%Y-%m-%d %H:%M:%S%.3f"
        );
        assert_eq!(
            snowflake_picture_to_chrono("MM/DD/YYYY HH12:MI AM").unwrap(),
            "%m/%d/%Y %I:%M %p"
        );
        assert_eq!(
            snowflake_picture_to_chrono("DD/MM/YYYY").unwrap(),
            "%d/%m/%Y"
        );
    }

    #[test]
    fn applies_common_options() {
        let format = apply_option_pairs(
            &StageFileFormat::default(),
            &[
                ("TYPE".to_string(), "CSV".to_string()),
                ("SKIP_HEADER".to_string(), "2".to_string()),
                ("NULL_IF".to_string(), "".to_string()),
                ("NULL_IF".to_string(), "NA".to_string()),
                ("TRIM_SPACE".to_string(), "TRUE".to_string()),
                (
                    "FIELD_OPTIONALLY_ENCLOSED_BY".to_string(),
                    "NONE".to_string(),
                ),
            ],
        )
        .unwrap();
        assert_eq!(format.skip_header, 2);
        assert_eq!(format.null_if, vec!["".to_string(), "NA".to_string()]);
        assert!(format.trim_space);
        assert_eq!(format.enclosure(), None);
        assert!(format.has_header());
    }

    #[test]
    fn inline_options_are_normalised_but_literals_are_not() {
        // Space-separated options gain the commas sqlparser needs.
        assert_eq!(
            normalize_inline_options("SELECT * FROM @s (FILE_FORMAT => (TYPE=CSV SKIP_HEADER=1))"),
            "SELECT * FROM @s (FILE_FORMAT => (TYPE=CSV, SKIP_HEADER=1))"
        );
        // Text inside literals and comments is data and must not change.
        assert_eq!(
            normalize_inline_options("SELECT 'FILE_FORMAT = (A=1 B=2)' AS note"),
            "SELECT 'FILE_FORMAT = (A=1 B=2)' AS note"
        );
        assert_eq!(
            normalize_inline_options("SELECT 1 /* FILE_FORMAT = (A=1 B=2) */"),
            "SELECT 1 /* FILE_FORMAT = (A=1 B=2) */"
        );
        assert_eq!(
            normalize_inline_options("SELECT \"FILE_FORMAT = (A=1 B=2)\""),
            "SELECT \"FILE_FORMAT = (A=1 B=2)\""
        );
    }

    #[test]
    fn translates_timezone_pictures() {
        assert_eq!(
            snowflake_picture_to_chrono("YYYY-MM-DD HH24:MI:SS TZHTZM").unwrap(),
            "%Y-%m-%d %H:%M:%S %z"
        );
        assert_eq!(
            snowflake_picture_to_chrono("YYYY-MM-DD HH24:MI:SS TZH:TZM").unwrap(),
            "%Y-%m-%d %H:%M:%S %z"
        );
        assert!(snowflake_picture_to_chrono("HH24 TZH").is_err());
        assert!(snowflake_picture_has_offset("YYYY-MM-DD HH24:MI:SS TZHTZM"));
        assert!(!snowflake_picture_has_offset("YYYY-MM-DD"));
    }

    #[test]
    fn rejects_unknown_options_and_types() {
        let unknown = apply_option_pairs(
            &StageFileFormat::default(),
            &[("RECORD_FORMAT".to_string(), "x".to_string())],
        );
        assert!(unknown.unwrap_err().to_string().contains("RECORD_FORMAT"));

        let unsupported = apply_option_pairs(
            &StageFileFormat::default(),
            &[("TYPE".to_string(), "AVRO".to_string())],
        );
        assert!(unsupported.unwrap_err().to_string().contains("AVRO"));
    }
}
