//! The scanners that rewrite a statement's *text* before it is parsed.
//!
//! The engine plans from text: a statement is rendered with `to_string()` and
//! handed back to the parser. A rewrite that has to happen before that parse --
//! a `DATE_PART(part FROM x)` form the parser rejects, a `v:'a'` JSON path, a
//! `TIMESTAMP_TZ` literal whose offset would otherwise be dropped, the
//! `NVL(`/`COALESCE(` substitution -- therefore works on characters, not on the
//! AST.
//!
//! Every scanner here is quote-aware: `''` doubling, backslash escapes, `$$` and
//! `$tag$` quoting, `--` and `/* */` comments. A scanner that skips that is how
//! `SELECT $$ DATE_PART(year FROM x) $$` gets corrupted, so a new scanner either
//! uses these helpers or does not ship.

use super::*;

/// Snowflake allows a single-quoted variant key directly after `:`
/// (`v:'a'`), but the bundled sqlparser build only accepts an identifier or a
/// double-quoted key there. Normalize the form to `v:['a']` before parsing.
/// The SQL-text normalisations the date/time layer needs before parsing.
///
/// `sqlparser` has no `DATE_PART(<part> FROM <expr>)` form (only `EXTRACT`),
/// although Snowflake documents both, so that call is rewritten into the
/// parenthesised shape here.
pub(crate) fn normalize_date_time_sql(sql: &str) -> String {
    let normalized = normalize_timestamp_tz_literals(sql);
    let normalized = normalize_json_path_quotes(&normalized);
    normalize_date_part_from(&normalized)
}

/// Every text normalisation a statement needs before it is parsed.
///
/// The engine applies this to each statement's text, and the `CREATE TABLE AS`
/// path re-applies it to the text it hands back for planning, so both parse the
/// same shape.
pub(crate) fn normalize_statement_sql(sql: &str) -> String {
    normalize_reserved_word_names(&normalize_nchar_varying_sql(&normalize_date_time_sql(sql)))
}

/// A `HASH(qualifier.* ILIKE/EXCLUDE …)` call prepared for parsing.
///
/// sqlparser's function-wildcard argument has no place for both a qualifier and
/// the wildcard options, so the qualifier and its dot are replaced by spaces of
/// the same character count (keeping every token's line/column in place) and the
/// qualifier is reattached to the HASH call after parsing.
pub(crate) struct QualifiedHashWildcards {
    pub sql: String,
    pub qualifiers: std::collections::HashMap<(u64, u64), String>,
}

pub(crate) fn rewrite_qualified_hash_wildcards(sql: &str) -> Option<QualifiedHashWildcards> {
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
    let tokens = Tokenizer::new(&SnowflakeDialect {}, sql)
        .tokenize_with_location()
        .ok()?;
    let line_starts = crate::model::ident::line_starts(sql);
    let mut qualifiers = std::collections::HashMap::new();
    let mut replacements = Vec::new();
    for index in 0..tokens.len() {
        let Token::Word(word) = &tokens[index].token else {
            continue;
        };
        if word.quote_style.is_some() || !word.value.eq_ignore_ascii_case("HASH") {
            continue;
        }
        if previous_significant(&tokens, index)
            .is_some_and(|previous| matches!(tokens[previous].token, Token::Period))
        {
            continue;
        }
        let Some(open) = next_significant(&tokens, index + 1) else {
            continue;
        };
        if !matches!(tokens[open].token, Token::LParen) {
            continue;
        }
        let Some(first) = next_significant(&tokens, open + 1) else {
            continue;
        };
        let Some((qualifier, start, end, wildcard)) = qualified_wildcard_tokens(&tokens, first)
        else {
            continue;
        };
        let Some(option) = next_significant(&tokens, wildcard + 1) else {
            continue;
        };
        let Token::Word(option_word) = &tokens[option].token else {
            continue;
        };
        if option_word.quote_style.is_some()
            || !(option_word.value.eq_ignore_ascii_case("ILIKE")
                || option_word.value.eq_ignore_ascii_case("EXCLUDE"))
        {
            continue;
        }
        let start_byte = crate::model::ident::byte_offset(sql, &line_starts, start)?;
        let end_byte = crate::model::ident::byte_offset(sql, &line_starts, end)?;
        replacements.push((start_byte, end_byte));
        qualifiers.insert(
            (
                tokens[index].span.start.line,
                tokens[index].span.start.column,
            ),
            qualifier,
        );
    }
    if qualifiers.is_empty() {
        return None;
    }
    let mut characters: Vec<char> = sql.chars().collect();
    for (start, end) in replacements {
        let start_char = sql.get(..start)?.chars().count();
        let end_char = sql.get(..end)?.chars().count();
        for character in characters.get_mut(start_char..end_char)? {
            if *character != '\n' && *character != '\r' {
                *character = ' ';
            }
        }
    }
    Some(QualifiedHashWildcards {
        sql: characters.into_iter().collect(),
        qualifiers,
    })
}

fn next_significant(
    tokens: &[datafusion::sql::sqlparser::tokenizer::TokenWithSpan],
    index: usize,
) -> Option<usize> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    tokens
        .get(index..)?
        .iter()
        .position(|token| !matches!(token.token, Token::Whitespace(_)))
        .map(|offset| index + offset)
}

fn previous_significant(
    tokens: &[datafusion::sql::sqlparser::tokenizer::TokenWithSpan],
    index: usize,
) -> Option<usize> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    tokens
        .get(..index)?
        .iter()
        .rposition(|token| !matches!(token.token, Token::Whitespace(_)))
}

fn qualified_wildcard_tokens(
    tokens: &[datafusion::sql::sqlparser::tokenizer::TokenWithSpan],
    first: usize,
) -> Option<(
    String,
    datafusion::sql::sqlparser::tokenizer::Location,
    datafusion::sql::sqlparser::tokenizer::Location,
    usize,
)> {
    use datafusion::sql::sqlparser::tokenizer::{Location, Token};
    let Token::Word(word) = &tokens[first].token else {
        return None;
    };
    let mut qualifier = word.value.clone();
    let start: Location = tokens[first].span.start;
    let mut cursor = first;
    loop {
        let dot = next_significant(tokens, cursor + 1)?;
        if !matches!(tokens[dot].token, Token::Period) {
            return None;
        }
        let next = next_significant(tokens, dot + 1)?;
        if matches!(tokens[next].token, Token::Mul) {
            return Some((qualifier, start, tokens[dot].span.end, next));
        }
        let Token::Word(word) = &tokens[next].token else {
            return None;
        };
        qualifier = word.value.clone();
        cursor = next;
    }
}

/// Put the qualifier recorded by [`rewrite_qualified_hash_wildcards`] back on
/// the matching HASH wildcard as a leading marker argument, which
/// `select_rewrite` expands and removes.
pub(crate) fn attach_qualified_hash_wildcards(
    statements: &mut [Statement],
    qualifiers: &std::collections::HashMap<(u64, u64), String>,
) {
    use datafusion::sql::sqlparser::ast::{
        Expr, FunctionArg, FunctionArgExpr, FunctionArguments, visit_expressions_mut,
    };
    for statement in statements {
        let _ = visit_expressions_mut(statement, |expression| -> std::ops::ControlFlow<()> {
            let Expr::Function(function) = expression else {
                return std::ops::ControlFlow::Continue(());
            };
            let Some(identifier) = function.name.0.last().and_then(|part| part.as_ident()) else {
                return std::ops::ControlFlow::Continue(());
            };
            if !identifier.value.eq_ignore_ascii_case("HASH") {
                return std::ops::ControlFlow::Continue(());
            }
            let Some(qualifier) =
                qualifiers.get(&(identifier.span.start.line, identifier.span.start.column))
            else {
                return std::ops::ControlFlow::Continue(());
            };
            let FunctionArguments::List(list) = &mut function.args else {
                return std::ops::ControlFlow::Continue(());
            };
            let position = list.args.iter().position(|argument| {
                matches!(
                    argument,
                    FunctionArg::Unnamed(
                        FunctionArgExpr::WildcardWithOptions(_) | FunctionArgExpr::Wildcard
                    )
                )
            });
            if let Some(position) = position {
                let marker = super::ast_helpers::function_expr(
                    "sf_hash_qualified_wildcard",
                    vec![Expr::Value(
                        datafusion::sql::sqlparser::ast::Value::SingleQuotedString(
                            qualifier.clone(),
                        )
                        .into(),
                    )],
                );
                list.args.insert(
                    position,
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(marker)),
                );
            }
            std::ops::ControlFlow::Continue(())
        });
    }
}

/// `NCHAR VARYING` is a documented synonym of `VARCHAR`, but the bundled
/// sqlparser reads `NCHAR` as a custom type name and refuses the `VARYING`
/// token that follows. Rewrite the pair to `VARCHAR` before parsing, copying
/// quoted runs and comments verbatim like the other text scanners here.
fn normalize_nchar_varying_sql(sql: &str) -> String {
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        if character == '-' && characters.get(index + 1) == Some(&'-') {
            while index < characters.len() && characters[index] != '\n' {
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        if character == '/' && characters.get(index + 1) == Some(&'*') {
            output.push_str("/*");
            index += 2;
            while index < characters.len() {
                if characters[index] == '*' && characters.get(index + 1) == Some(&'/') {
                    output.push_str("*/");
                    index += 2;
                    break;
                }
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        if character == '\'' || character == '"' {
            index = copy_quoted(&characters, index, character, &mut output);
            continue;
        }
        if character == '$'
            && let Some(tag_length) = dollar_tag_length(&characters, index)
        {
            index = copy_dollar_quoted(&characters, index, tag_length, &mut output);
            continue;
        }
        let at_name_start = index == 0
            || !characters
                .get(index.wrapping_sub(1))
                .is_some_and(|previous| is_name_char(*previous));
        if at_name_start && word_at(&characters, index, "NCHAR") {
            let mut next = index + "NCHAR".len();
            let whitespace_start = next;
            while characters
                .get(next)
                .is_some_and(|character| character.is_whitespace())
            {
                next += 1;
            }
            if next > whitespace_start
                && word_at(&characters, next, "VARYING")
                && nchar_varying_is_type(&characters, next + "VARYING".len())
            {
                output.push_str("VARCHAR");
                index = next + "VARYING".len();
                continue;
            }
        }
        output.push(character);
        index += 1;
    }
    output
}

/// Whether `NCHAR VARYING` at this position is followed by the rest of a type
/// rather than a column alias: `(` for a length, `)` closing `CAST(... AS ...)`
/// or a column definition, or a column-option keyword. `SELECT nchar varying
/// FROM t` is an identifier and alias, not a type, and must stay untouched.
fn nchar_varying_is_type(characters: &[char], after_varying: usize) -> bool {
    let mut next = after_varying;
    while characters
        .get(next)
        .is_some_and(|character| character.is_whitespace())
    {
        next += 1;
    }
    match characters.get(next) {
        Some('(' | ')') => true,
        Some(character) if character.is_ascii_alphabetic() => {
            let mut end = next;
            while characters
                .get(end)
                .is_some_and(|character| is_name_char(*character))
            {
                end += 1;
            }
            let word: String = characters[next..end].iter().collect();
            matches!(
                word.to_ascii_uppercase().as_str(),
                "NOT"
                    | "NULL"
                    | "DEFAULT"
                    | "AUTOINCREMENT"
                    | "IDENTITY"
                    | "COMMENT"
                    | "PRIMARY"
                    | "UNIQUE"
                    | "CHECK"
                    | "REFERENCES"
                    | "CONSTRAINT"
                    | "COLLATE"
                    | "MASKING"
                    | "TAG"
                    | "WITH"
                    | "AS"
                    | "RETURNS"
            )
        }
        _ => false,
    }
}

/// The words whose plain-name meaning the parser overwrites with syntax.
///
/// None of the four is a reserved word (`sql-reference/reserved-keywords`), and a
/// live account takes every one of them as a column, a table name and an
/// `UPDATE` target. Each is syntax only when a particular shape follows:
///
/// | word | syntax | otherwise |
/// |---|---|---|
/// | `IDENTIFIER` | `IDENTIFIER('t')` | any object or column name |
/// | `TRIM` | `TRIM(s)` | a column |
/// | `TOP` | `TOP <n>`, leading the projection | a column |
/// | `INTERVAL` | `INTERVAL '1' DAY`, or the datatype | a column |
///
/// `sqlparser`'s Snowflake dialect decides from the word instead: a name part
/// spelled `IDENTIFIER` becomes `IDENTIFIER(…)` and demands its parenthesis, a
/// `TRIM` that is not a call is refused, `TOP` is read as the row limit wherever
/// it leads a projection, and `SELECT interval FROM t` parses as
/// `SELECT INTERVAL FROM AS t`. Quoting the word where its syntax is absent
/// keeps it a name, and quoting renames nothing: this engine reports a quoted
/// identifier as written and folds an unquoted one to upper case, so `"TRIM"`
/// is the column `trim` under the name `TRIM` it already had.
fn normalize_reserved_word_names(sql: &str) -> String {
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len() + 8);
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        // Comments and quoted runs are copied verbatim, as in every scanner here.
        if character == '-' && characters.get(index + 1) == Some(&'-') {
            while index < characters.len() && characters[index] != '\n' {
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        if character == '/' && characters.get(index + 1) == Some(&'*') {
            output.push_str("/*");
            index += 2;
            while index < characters.len() {
                if characters[index] == '*' && characters.get(index + 1) == Some(&'/') {
                    output.push_str("*/");
                    index += 2;
                    break;
                }
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        if character == '\'' || character == '"' {
            index = copy_quoted(&characters, index, character, &mut output);
            continue;
        }
        if character == '$'
            && let Some(tag_length) = dollar_tag_length(&characters, index)
        {
            index = copy_dollar_quoted(&characters, index, tag_length, &mut output);
            continue;
        }
        // A stage path is not SQL: the directory in `COPY INTO @stage/identifier`
        // is a path component, not a name.
        let in_path = index > 0 && matches!(characters[index - 1], '/' | '@');
        if !in_path
            && !characters
                .get(index.wrapping_sub(1))
                .is_some_and(|previous| is_name_char(*previous))
            && let Some(word) = name_word_at(&characters, index)
            && !is_syntax_form(&characters, index + word.len(), word)
        {
            output.push('"');
            output.push_str(word);
            output.push('"');
            index += word.len();
            continue;
        }
        output.push(character);
        index += 1;
    }
    output
}

const NAME_WORDS: [&str; 4] = ["IDENTIFIER", "INTERVAL", "TOP", "TRIM"];

/// The units that make `INTERVAL` a datatype (`INTERVAL DAY TO SECOND`).
const INTERVAL_UNITS: [&str; 10] = [
    "YEAR",
    "QUARTER",
    "MONTH",
    "WEEK",
    "DAY",
    "HOUR",
    "MINUTE",
    "SECOND",
    "MILLISECOND",
    "MICROSECOND",
];

/// One of [`NAME_WORDS`] at `index`, as its canonical upper-case spelling.
fn name_word_at(characters: &[char], index: usize) -> Option<&'static str> {
    NAME_WORDS
        .into_iter()
        .find(|word| word_at(characters, index, word))
}

/// `word` at `index`, followed by something that cannot continue a name.
fn word_at(characters: &[char], index: usize, word: &str) -> bool {
    matches_word(characters, index, word)
        && !characters
            .get(index + word.len())
            .is_some_and(|character| is_name_char(*character))
}

fn is_name_char(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_' || character == '$'
}

/// Whether the shape that makes `word` syntax rather than a name follows it.
fn is_syntax_form(characters: &[char], index: usize, word: &str) -> bool {
    let index = skip_whitespace(characters, index);
    let Some(next) = characters.get(index).copied() else {
        return false;
    };
    match word {
        // `IDENTIFIER(<name argument>)`. The parenthesis alone does not say so:
        // `CREATE TABLE identifier (i INT)` opens a column list, and reading
        // that as a call is what the dialect does wrongly. Only a sigil inside
        // the parenthesis makes it the name syntax.
        "IDENTIFIER" => {
            next == '('
                && matches!(
                    characters.get(skip_whitespace(characters, index + 1)),
                    Some('\'' | '$' | '?' | ':')
                )
        }
        // `TRIM(s)` has no form without the parenthesis.
        "TRIM" => next == '(',
        // The row limit is `TOP <n>` or `TOP (<n>)`.
        "TOP" => next == '(' || next.is_ascii_digit(),
        // A literal operand (`INTERVAL '1' DAY`, `INTERVAL 1 DAY`, `$` for the
        // dollar-quoted form), a signed one (`INTERVAL -1 DAY`), or the
        // datatype's unit. A bare `+` is arithmetic on a column named
        // `interval`, so a sign counts only when an operand follows it.
        _ => {
            matches!(next, '(' | '\'' | '$')
                || next.is_ascii_digit()
                || (matches!(next, '+' | '-')
                    && matches!(
                        characters.get(skip_whitespace(characters, index + 1)),
                        Some('\'' | '$' | '(' | '0'..='9')
                    ))
                || INTERVAL_UNITS
                    .into_iter()
                    .any(|unit| word_at(characters, index, unit))
        }
    }
}

fn skip_whitespace(characters: &[char], mut index: usize) -> usize {
    while characters
        .get(index)
        .is_some_and(|character| character.is_whitespace())
    {
        index += 1;
    }
    index
}

/// `DATE_PART(<part> FROM <expr>)` → `DATE_PART(<part>, <expr>)`.
///
/// The scan understands the lexical contexts a `FROM` can hide in — line and
/// block comments, single-quoted strings, double-quoted identifiers, and dollar
/// quoting (`$$…$$`, `$tag$…$tag$`) — so it neither rewrites text inside a
/// literal nor loses the rewrite after a comment that contains an apostrophe.
fn normalize_date_part_from(sql: &str) -> String {
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        // Comments and quoted runs are copied verbatim.
        if character == '-' && characters.get(index + 1) == Some(&'-') {
            while index < characters.len() && characters[index] != '\n' {
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        if character == '/' && characters.get(index + 1) == Some(&'*') {
            output.push_str("/*");
            index += 2;
            while index < characters.len() {
                if characters[index] == '*' && characters.get(index + 1) == Some(&'/') {
                    output.push_str("*/");
                    index += 2;
                    break;
                }
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        if character == '\'' || character == '"' {
            index = copy_quoted(&characters, index, character, &mut output);
            continue;
        }
        if character == '$'
            && let Some(tag_length) = dollar_tag_length(&characters, index)
        {
            index = copy_dollar_quoted(&characters, index, tag_length, &mut output);
            continue;
        }
        if matches_word(&characters, index, "DATE_PART")
            && !is_word_char(characters.get(index.wrapping_sub(1)))
        {
            output.extend(characters[index..index + 9].iter());
            index += 9;
            index = rewrite_part_from(&characters, index, &mut output);
            continue;
        }
        output.push(character);
        index += 1;
    }
    output
}

fn is_word_char(character: Option<&char>) -> bool {
    character.is_some_and(|character| character.is_alphanumeric() || *character == '_')
}

/// Case-insensitive word match at `index` without allocating.
fn matches_word(characters: &[char], index: usize, word: &str) -> bool {
    let mut expected = word.chars();
    let mut position = index;
    loop {
        match expected.next() {
            Some(character) => match characters.get(position) {
                Some(actual) if actual.eq_ignore_ascii_case(&character) => position += 1,
                _ => return false,
            },
            None => return true,
        }
    }
}

/// Copy a `'…'` string or `"…"` identifier, doubled quotes included.
fn copy_quoted(characters: &[char], start: usize, quote: char, output: &mut String) -> usize {
    let mut index = start;
    output.push(quote);
    index += 1;
    while index < characters.len() {
        output.push(characters[index]);
        if characters[index] == quote {
            if characters.get(index + 1) == Some(&quote) {
                output.push(quote);
                index += 2;
                continue;
            }
            index += 1;
            break;
        }
        index += 1;
    }
    index
}

/// Length of a dollar-quote tag starting at `start` (`$$`, `$tag$`), if any.
fn dollar_tag_length(characters: &[char], start: usize) -> Option<usize> {
    let mut position = start + 1;
    while let Some(character) = characters.get(position) {
        if *character == '$' {
            return Some(position + 1 - start);
        }
        if !character.is_alphanumeric() && *character != '_' {
            return None;
        }
        position += 1;
    }
    None
}

fn copy_dollar_quoted(
    characters: &[char],
    start: usize,
    tag_length: usize,
    output: &mut String,
) -> usize {
    let tag: Vec<char> = characters[start..start + tag_length].to_vec();
    output.extend(tag.iter());
    let mut index = start + tag_length;
    while index < characters.len() {
        if characters[index..].starts_with(&tag) {
            output.extend(tag.iter());
            return index + tag_length;
        }
        output.push(characters[index]);
        index += 1;
    }
    index
}

/// Rewrite the first top-level `FROM` inside a `DATE_PART(…)` argument list.
fn rewrite_part_from(characters: &[char], mut index: usize, output: &mut String) -> usize {
    let mut depth = 0usize;
    while index < characters.len() {
        let current = characters[index];
        if current == '(' {
            depth += 1;
        } else if current == ')' {
            if depth == 0 {
                return index;
            }
            depth -= 1;
        } else if depth == 1
            && matches_word(characters, index, "FROM")
            && !is_word_char(characters.get(index.wrapping_sub(1)))
            && !is_word_char(characters.get(index + 4))
        {
            output.push(',');
            return index + 4;
        }
        output.push(current);
        index += 1;
    }
    index
}

fn normalize_json_path_quotes(sql: &str) -> String {
    // A `{…}` OBJECT constant separates its keys from their values with a
    // colon too, and `{'a': 'x'}` must not become `{'a': ['x']}`. Track which
    // colon is an object separator (`expecting_key` true at the top level of a
    // brace) so only a JSON path's `v:'a'` is wrapped. Parentheses, brackets
    // and nested braces push a frame of their own so their commas and colons
    // cannot change the outer object's state.
    enum Frame {
        Object { expecting_key: bool },
        Other,
    }
    let characters = sql.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(sql.len() + 8);
    let mut frames: Vec<Frame> = Vec::new();
    let mut index = 0;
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
            '{' => {
                frames.push(Frame::Object {
                    expecting_key: true,
                });
                output.push(character);
                index += 1;
            }
            '(' | '[' => {
                frames.push(Frame::Other);
                output.push(character);
                index += 1;
            }
            '}' | ')' | ']' => {
                frames.pop();
                output.push(character);
                index += 1;
            }
            ',' => {
                if let Some(Frame::Object { expecting_key }) = frames.last_mut() {
                    *expecting_key = true;
                }
                output.push(character);
                index += 1;
            }
            ':' if next != Some(':') => {
                if let Some(Frame::Object { expecting_key }) = frames.last_mut()
                    && *expecting_key
                {
                    *expecting_key = false;
                    output.push(character);
                    index += 1;
                    continue;
                }
                let mut cursor = index + 1;
                while characters
                    .get(cursor)
                    .map(|character| character.is_whitespace())
                    .unwrap_or(false)
                {
                    cursor += 1;
                }
                if characters.get(cursor) == Some(&'\'') {
                    output.push(':');
                    output.push('[');
                    output.push('\'');
                    cursor += 1;
                    while cursor < characters.len() {
                        let character = characters[cursor];
                        output.push(character);
                        if character == '\'' {
                            if characters.get(cursor + 1) == Some(&'\'') {
                                output.push('\'');
                                cursor += 2;
                                continue;
                            }
                            cursor += 1;
                            break;
                        }
                        cursor += 1;
                    }
                    output.push(']');
                    index = cursor;
                    continue;
                }
                output.push(character);
                index += 1;
            }
            _ => {
                output.push(character);
                index += 1;
            }
        }
    }
    output
}

/// Snowflake accepts `TIMESTAMP_TZ '...'` typed literals, but the bundled
/// sqlparser build only recognizes built-in typed literals. Normalize the form
/// to a cast before parsing.
fn normalize_timestamp_tz_literals(sql: &str) -> String {
    let characters = sql.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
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
            _ => {
                let identifier = "TIMESTAMP_TZ";
                if matches_word_at(&characters, index, identifier)
                    && (index == 0 || !is_identifier_part(characters[index - 1]))
                {
                    let mut cursor = index + identifier.len();
                    if characters.get(cursor) == Some(&'(') {
                        while cursor < characters.len() && characters[cursor] != ')' {
                            cursor += 1;
                        }
                        if cursor < characters.len() {
                            cursor += 1;
                        }
                    }
                    let mut literal_start = cursor;
                    while characters
                        .get(literal_start)
                        .map(|character| character.is_whitespace())
                        .unwrap_or(false)
                    {
                        literal_start += 1;
                    }
                    if characters.get(literal_start) == Some(&'\'') {
                        let mut end = literal_start + 1;
                        while end < characters.len() {
                            if characters[end] == '\'' {
                                if characters.get(end + 1) == Some(&'\'') {
                                    end += 2;
                                    continue;
                                }
                                break;
                            }
                            end += 1;
                        }
                        if end < characters.len() {
                            let literal = characters[literal_start + 1..end]
                                .iter()
                                .collect::<String>();
                            output.push_str("CAST('");
                            output.push_str(&literal);
                            output.push_str("' AS TIMESTAMP_TZ)");
                            index = end + 1;
                            continue;
                        }
                    }
                }
                output.push(character);
                index += 1;
            }
        }
    }
    output
}

fn matches_word_at(characters: &[char], index: usize, word: &str) -> bool {
    let word = word.chars().collect::<Vec<_>>();
    if index + word.len() > characters.len() {
        return false;
    }
    characters[index..index + word.len()]
        .iter()
        .zip(word.iter())
        .all(|(left, right)| left.eq_ignore_ascii_case(right))
}

fn is_identifier_part(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

/// The session functions that are planned as a literal of the session's value.
///
/// A scan rather than a search: `replace` over the raw text also rewrites a
/// needle that sits inside a string literal or a quoted identifier
/// (`SELECT 'NVL(x)'` came back as `'COALESCE(x)'`, and `SELECT 'CURRENT_SCHEMA()'`
/// stopped parsing once the session's schema was substituted into the quotes), so
/// this walks the characters and copies every quoted run verbatim.
pub(crate) fn rewrite_session_functions(sql: &str, session: &Session) -> String {
    let replacements = [
        ("CURRENT_DATABASE()", quote_literal(&session.database)),
        ("CURRENT_SCHEMA()", quote_literal(&session.schema)),
        ("CURRENT_USER()", quote_literal(&session.user)),
        ("CURRENT_ROLE()", quote_literal(&session.role)),
        ("CURRENT_WAREHOUSE()", quote_literal(&session.warehouse)),
        ("NVL(", "COALESCE(".to_string()),
    ];
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len());
    let mut index = 0;
    while index < characters.len() {
        let current = characters[index];
        let next = characters.get(index + 1).copied();
        if current == '\'' || current == '"' {
            index = copy_quoted(&characters, index, current, &mut output);
            continue;
        }
        if current == '$'
            && let Some(tag_length) = dollar_tag_length(&characters, index)
        {
            index = copy_dollar_quoted(&characters, index, tag_length, &mut output);
            continue;
        }
        if current == '-' && next == Some('-') {
            while index < characters.len() && characters[index] != '\n' {
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        if current == '/' && next == Some('*') {
            output.push('/');
            output.push('*');
            index += 2;
            while index < characters.len() {
                if characters[index] == '*' && characters.get(index + 1) == Some(&'/') {
                    output.push('*');
                    output.push('/');
                    index += 2;
                    break;
                }
                output.push(characters[index]);
                index += 1;
            }
            continue;
        }
        // A call that is part of a longer name or a qualified reference is a
        // different function (`my_current_schema()`), so the character before it
        // decides.
        let at_name_start = index == 0
            || !(is_identifier_part(characters[index - 1]) || characters[index - 1] == '.');
        if at_name_start
            && let Some((needle, replacement)) = replacements
                .iter()
                .find(|(needle, _)| matches_word_at(&characters, index, needle))
        {
            output.push_str(replacement);
            index += needle.chars().count();
            continue;
        }
        output.push(current);
        index += 1;
    }
    output
}

/// A string value written back as Snowflake SQL: the quote doubled and the
/// backslash escaped, which is what a live account writes for a `COMMENT` holding
/// either (`a\b` and `it's` come back as `'a\\b'` and `'it''s'`).
pub(crate) fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}
