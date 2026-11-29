//! Re-encoding string literals for the AST → SQL text round trip.
//!
//! The engine plans SQL through text: a `Statement` is rendered with
//! `to_string()` and handed back to DataFusion's SQL parser. The bundled
//! `SnowflakeDialect` enables backslash escapes in single-quoted literals, but
//! `Display` for a string value only doubles quotes — it leaves backslashes
//! raw. Re-parsing that text therefore decodes escapes a **second** time and
//! changes the value:
//!
//! ```text
//! input           'a\\b'   (value: a, backslash, b)
//! Display        'a\b'
//! re-parse        a, U+0008   -- the 'b' was eaten by the \b escape
//! ```
//!
//! Same class of loss for `\x41`, `\101`, `\u…`, and anything else where the
//! second pass sees a different escape than the first. [`escape_quoted`]
//! restores the invariant by doubling every backslash inside a single-quoted
//! literal, so exactly one unescape happens per value.
//!
//! `sqlparser`'s `EscapeQuotedString` also assumes a quote may already be
//! escaped: it writes one once — instead of doubling it — when the previous
//! character is a backslash, and when the next character is another quote. Both
//! readings collide with the text of a *different* value, so the rendered form
//! loses information:
//!
//! ```text
//! value     a, backslash, quote, b      C, :, backslash     a, quote, quote, b
//! Display   'a\'b'                      'C:\'               'a''b'
//! read back a, quote, b                 unterminated         a, quote, b
//! ```
//!
//! [`escape_quoted`] can only repair the middle one (doubling the backslash keeps
//! `C:\` a closed literal), and the text of the other two is not recoverable from
//! the text alone. [`render`] therefore writes a value holding either shape as a
//! **dollar-quoted** literal, which holds its text raw — no escapes, no quote
//! doubling — before [`escape_quoted`] reads it. By the time that pass runs, `\'`
//! only ever means a trailing backslash and `''` only ever means one quote.
//!
//! A rewrite may put either shape in a value — [`render`] covers it — but
//! `json_rewrite`'s path builder still picks the segment quote the key does not
//! hold, because the path is also read as text.
//!
//! This is the outbound counterpart of the inbound passes in `engine::mod`
//! (`normalize_timestamp_tz_literals`, `normalize_json_path_quotes`): all three
//! are quote- and comment-aware text scanners and must stay that way.
//!
//! Double-quoted identifiers cross the same boundary and `Display` applies the
//! same convention to them (`escape_double_quote_string` skips doubling a quote
//! that follows a backslash). An identifier decodes no escapes at all — only `""`
//! doubling — so there the pair is simply lost: `SELECT $$a\"b$$` names its
//! column `$$a\"b$$`, and the identifier written that way ends at the quote and
//! takes the rest of the statement with it. [`escape_quoted`] doubles that quote,
//! which is the whole identifier-side rule; a rendered identifier cannot end in a
//! backslash, so there is no trailing-quote reading to weigh against it.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{DollarQuotedString, Expr, Value, VisitMut, VisitorMut};

/// Render an AST node as text the planner can parse.
///
/// Every text boundary takes both steps: [`Literals`] first, so a literal
/// `Display` would write ambiguously is re-encoded before the text is read,
/// then [`escape_quoted`] for the backslashes `Display` leaves in place. A
/// caller that collects a node's `to_string()` instead gets the planner's parse
/// decoding each backslash a second time.
pub fn render<T>(node: &mut T) -> String
where
    T: VisitMut + std::fmt::Display,
{
    let _ = node.visit(&mut Literals);
    escape_quoted(&node.to_string())
}

/// Re-encode the string literals whose `Display` form cannot be read back.
///
/// A dollar-quoted literal holds its text raw — no escapes and no quote doubling —
/// so a value `Display` writes ambiguously is written that way instead. The two
/// shapes are the pairs the formatter leaves unescaped because it assumes they
/// already are (`EscapeQuotedString`): a quote after a backslash (`'a\'b'`, which
/// is also a value ending in a backslash plus the closing quote) and a quote
/// followed by another quote (`'a''b'`, which reads back as one quote).
struct Literals;

impl VisitorMut for Literals {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let Expr::Value(value) = expr else {
            return ControlFlow::Continue(());
        };
        let Value::SingleQuotedString(text) = &value.value else {
            return ControlFlow::Continue(());
        };
        if !display_leaves_a_quote_unescaped(text) {
            return ControlFlow::Continue(());
        }
        if let Some(tag) = free_tag(text) {
            value.value = Value::DollarQuotedString(DollarQuotedString {
                value: text.clone(),
                tag,
            });
        }
        ControlFlow::Continue(())
    }
}

/// Whether `Display` leaves a quote in this value single, so the text it writes
/// reads back as a different value.
///
/// `EscapeQuotedString` keeps a quote as written when the previous character is a
/// backslash or the next one is a quote, taking it for an escape that is already
/// there. A value that holds either pair is therefore written `\'` or `''` where
/// the parser expects the doubling, and one quote is lost or the literal ends
/// early.
fn display_leaves_a_quote_unescaped(text: &str) -> bool {
    let mut characters = text.chars().peekable();
    let mut backslash = false;
    while let Some(character) = characters.next() {
        if character == '\'' && (backslash || characters.peek() == Some(&'\'')) {
            return true;
        }
        backslash = character == '\\';
    }
    false
}

/// A dollar-quote tag the value does not contain: `None` for `$$…$$`, then
/// `$sfN$`. `None` when every candidate occurs in the value, which leaves the
/// literal as written rather than producing one that ends early.
fn free_tag(text: &str) -> Option<Option<String>> {
    let candidates = std::iter::once(None).chain((0..16).map(|index| Some(format!("sf{index}"))));
    for tag in candidates {
        let delimiter = match &tag {
            Some(tag) => format!("${tag}$"),
            None => "$$".to_string(),
        };
        if !text.contains(&delimiter) {
            return Some(tag);
        }
    }
    None
}

/// Re-encode the quoted runs `Display` writes, so the text can be parsed again
/// without changing any name or value.
///
/// Single-quoted literal: every backslash is doubled, so one unescape happens per
/// value instead of two, and a quote `Display` left single after a backslash stays
/// a character of the value rather than becoming the literal's end.
///
/// Double-quoted identifier: a quote directly after a backslash is doubled. An
/// identifier decodes no escapes, so the single quote would end the name.
pub fn escape_quoted(sql: &str) -> String {
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len() + 16);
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
        if double_quote {
            match character {
                '\\' => {
                    output.push('\\');
                    index += 1;
                    // `Display` skipped doubling the quote that follows a
                    // backslash, and an identifier decodes no escapes, so double
                    // it here or it ends the name.
                    if characters.get(index) == Some(&'"') {
                        output.push('"');
                        output.push('"');
                        index += 1;
                    }
                }
                '"' => {
                    output.push('"');
                    if next == Some('"') {
                        output.push('"');
                        index += 2;
                        continue;
                    }
                    double_quote = false;
                    index += 1;
                }
                _ => {
                    output.push(character);
                    index += 1;
                }
            }
            continue;
        }
        if single_quote {
            match character {
                '\\' => {
                    // The whole point: keep one backslash in the value.
                    output.push('\\');
                    output.push('\\');
                    index += 1;
                }
                '\'' => {
                    output.push('\'');
                    if next == Some('\'') {
                        output.push('\'');
                        index += 2;
                        continue;
                    }
                    single_quote = false;
                    index += 1;
                }
                _ => {
                    output.push(character);
                    index += 1;
                }
            }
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
            '$' => match dollar_quote_end(&characters, index) {
                Some(end) => {
                    // `$$…$$` / `$tag$…$tag$`: the body is opaque, and it may
                    // contain quotes or backslashes that must not be touched.
                    output.extend(&characters[index..=end]);
                    index = end + 1;
                }
                None => {
                    // `$1` placeholder or a lone `$`.
                    output.push(character);
                    index += 1;
                }
            },
            _ => {
                output.push(character);
                index += 1;
            }
        }
    }

    output
}

/// End index (inclusive) of a dollar-quoted string that starts at `start`, if
/// one does.
fn dollar_quote_end(characters: &[char], start: usize) -> Option<usize> {
    debug_assert_eq!(characters[start], '$');
    let mut cursor = start + 1;
    while cursor < characters.len() {
        match characters[cursor] {
            '$' => break,
            character if character.is_ascii_alphanumeric() || character == '_' => cursor += 1,
            _ => return None,
        }
    }
    if cursor >= characters.len() {
        return None;
    }
    let tag: Vec<char> = characters[start..=cursor].to_vec();
    // Look for the same delimiter again.
    let mut scan = cursor + 1;
    while scan + tag.len() <= characters.len() {
        if characters[scan..scan + tag.len()] == tag[..] {
            return Some(scan + tag.len() - 1);
        }
        scan += 1;
    }
    None
}

/// Decode Snowflake's backslash escapes in every single-quoted literal, then
/// re-emit each literal canonically: only `\\` for a backslash and `''` for a
/// quote, everything else as a raw character.
///
/// The bundled parser decodes `\b \f \n \r \t \0` but not `\xhh`, `\ooo`,
/// `\u…` or `\U…` (`functions/literals`, "escape sequences"), so this pass owns
/// the full table rather than inheriting a subset. Re-emitting canonically also
/// makes the pass idempotent, which matters because already-rendered SQL flows
/// through it again.
pub fn decode_literals(sql: &str) -> String {
    let characters: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len() + 16);
    let mut index = 0;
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
                match decode_literal(&characters, index) {
                    Some((value, rest)) => {
                        push_canonical(&mut output, &value);
                        index = rest;
                    }
                    None => {
                        // Unterminated: copy verbatim so the parser reports the
                        // error instead of this pass silently closing the quote.
                        output.extend(&characters[index..]);
                        index = characters.len();
                    }
                }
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
            '$' => match dollar_quote_end(&characters, index) {
                Some(end) => {
                    output.extend(&characters[index..=end]);
                    index = end + 1;
                }
                None => {
                    output.push(character);
                    index += 1;
                }
            },
            _ => {
                output.push(character);
                index += 1;
            }
        }
    }

    output
}

/// Write `value` as a literal the tokenizer decodes back to itself.
fn push_canonical(output: &mut String, value: &str) {
    output.push('\'');
    for character in value.chars() {
        match character {
            '\'' => output.push_str("''"),
            '\\' => output.push_str("\\\\"),
            other => output.push(other),
        }
    }
    output.push('\'');
}

/// Decode one single-quoted literal starting at `start`; returns the value and
/// the index just past the closing quote, or `None` when the literal is
/// unterminated.
fn decode_literal(characters: &[char], start: usize) -> Option<(String, usize)> {
    let mut value = String::new();
    let mut index = start + 1;
    while index < characters.len() {
        match characters[index] {
            '\'' => {
                if characters.get(index + 1) == Some(&'\'') {
                    value.push('\'');
                    index += 2;
                    continue;
                }
                return Some((value, index + 1));
            }
            '\\' => {
                let (character, next) = decode_escape(characters, index + 1);
                value.push(character);
                index = next;
            }
            character => {
                value.push(character);
                index += 1;
            }
        }
    }
    None
}

/// Decode the escape whose body starts at `start` (just past the backslash).
fn decode_escape(characters: &[char], start: usize) -> (char, usize) {
    let Some(&escape) = characters.get(start) else {
        return ('\\', start);
    };
    match escape {
        'b' => ('\u{0008}', start + 1),
        'f' => ('\u{000C}', start + 1),
        'n' => ('\n', start + 1),
        'r' => ('\r', start + 1),
        't' => ('\t', start + 1),
        'x' | 'u' | 'U' => {
            let maximum = match escape {
                'x' => 2,
                'u' => 4,
                _ => 8,
            };
            let (text, next) = take_digits(characters, start + 1, 16, maximum);
            decode_code_point(&text, 16, next).unwrap_or((escape, start + 1))
        }
        // `\0`–`\777`: an octal code point, 1 to 3 digits.
        '0'..='7' => {
            let (text, next) = take_digits(characters, start, 8, 3);
            decode_code_point(&text, 8, next).unwrap_or((escape, start + 1))
        }
        // Snowflake drops the backslash for an unrecognised escape.
        other => (other, start + 1),
    }
}

fn take_digits(characters: &[char], from: usize, radix: u32, maximum: usize) -> (String, usize) {
    let end = characters[from..]
        .iter()
        .take(maximum)
        .take_while(|character| character.is_digit(radix))
        .count()
        + from;
    (characters[from..end].iter().collect(), end)
}

/// `\xhh` / `\ooo` are documented as *byte* values; code points above 127 are
/// read as that code point rather than as a raw byte, which keeps the value
/// valid UTF-8 (deviation 26 in `docs/string-functions.md`).
fn decode_code_point(text: &str, radix: u32, next: usize) -> Option<(char, usize)> {
    if text.is_empty() {
        return None;
    }
    let value = u32::from_str_radix(text, radix).ok()?;
    char::from_u32(value).map(|character| (character, next))
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::ast::{Ident, Statement, Value};

    use super::*;

    /// The literal `Display` writes for `value`: the real one, not a model, so a
    /// change in `sqlparser`'s escaping shows up here rather than in a plan.
    fn display(value: &str) -> String {
        Value::SingleQuotedString(value.to_string()).to_string()
    }

    #[test]
    fn display_leaves_a_quote_after_a_backslash_single() {
        // The exception the module note describes: the quote is not doubled, so
        // the pair is a value's two characters, not an escape.
        assert_eq!(display("a\\'b"), "'a\\'b'");
    }

    #[test]
    fn a_trailing_backslash_is_displayed_like_a_backslash_before_a_quote() {
        // The text that makes the pair unrecoverable: `'C:\'` is a value that
        // ends in a backslash, and `\\'` is all this pass sees of it too.
        assert_eq!(display("C:\\"), "'C:\\'");
        // Doubling is what closes that literal — the closing quote would
        // otherwise read as an escaped quote and the value would run on.
        assert_eq!(escape_quoted(&display("C:\\")), "'C:\\\\'");
        assert_eq!(round_trip("C:\\"), "C:\\");
    }

    fn round_trip(value: &str) -> String {
        decode(&escape_quoted(&display(value)))
    }

    /// A statement whose one projection is `value`. Built from the AST rather than
    /// from `display(value)`, which is the text that loses the pair.
    fn value_statement(value: &str) -> Statement {
        use datafusion::sql::sqlparser::ast::{Expr, SelectItem, SetExpr};
        use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
        use datafusion::sql::sqlparser::parser::Parser;

        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, "SELECT 1").expect("parses");
        let Some(Statement::Query(query)) = statements.pop() else {
            panic!("a query")
        };
        let mut query = *query;
        let SetExpr::Select(select) = query.body.as_mut() else {
            panic!("a select")
        };
        select.projection = vec![SelectItem::UnnamedExpr(Expr::Value(
            Value::SingleQuotedString(value.to_string()).into(),
        ))];
        Statement::Query(Box::new(query))
    }

    /// [`render`] for a one-value statement.
    fn render_value(value: &str) -> String {
        let mut statement = value_statement(value);
        render(&mut statement)
    }

    /// The literal value in the text `render_value` wrote, read back by the real
    /// parser.
    fn parsed_value(sql: &str) -> String {
        use datafusion::sql::sqlparser::ast::{Expr, SelectItem, SetExpr};
        use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
        use datafusion::sql::sqlparser::parser::Parser;

        let mut statements = Parser::parse_sql(&SnowflakeDialect {}, sql).expect("renders to SQL");
        let Some(Statement::Query(query)) = statements.pop() else {
            panic!("a query")
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("a select")
        };
        let SelectItem::UnnamedExpr(Expr::Value(value)) = &select.projection[0] else {
            panic!("a literal projection")
        };
        match &value.value {
            Value::SingleQuotedString(text)
            | Value::DollarQuotedString(DollarQuotedString { value: text, .. }) => text.clone(),
            other => panic!("not a string literal: {other}"),
        }
    }

    /// A literal holding a backslash immediately before a quote is written
    /// dollar-quoted, because `Display`'s form for it is also the text of a value
    /// that ends in a backslash and cannot be read back.
    #[test]
    fn a_literal_holding_a_quote_after_a_backslash_is_dollar_quoted() {
        for value in ["a\\'b", "\\'", "a\\'b\\'c", "['a\\'b']", "a\\\\'b"] {
            let text = render_value(value);
            assert!(text.contains("$$"), "{value:?} rendered as {text}");
            assert_eq!(parsed_value(&text), value, "{value:?} rendered as {text}");
        }
    }

    /// A value that already holds the `$$` delimiter takes a tag `$$` cannot end.
    #[test]
    fn a_value_holding_the_dollar_delimiter_takes_a_tag() {
        let text = render_value("a\\'b$$c");
        assert!(text.contains("$sf0$"), "{text}");
        assert_eq!(parsed_value(&text), "a\\'b$$c");
    }

    /// A value holding two adjacent quotes is written the way `Display` would
    /// write one quote, so it is dollar-quoted as well.
    #[test]
    fn a_literal_holding_two_adjacent_quotes_is_dollar_quoted() {
        for value in ["a''b", "''", "a'''b", "a''''b", "''x''", "it''s"] {
            let text = render_value(value);
            assert!(text.contains("$$"), "{value:?} rendered as {text}");
            assert_eq!(parsed_value(&text), value, "{value:?} rendered as {text}");
        }
    }

    /// A single quote is doubled by `Display` and survives as written.
    #[test]
    fn one_quote_keeps_the_single_quoted_form() {
        for value in ["it's", "a'b'c", "'", "a'", "'a"] {
            let text = render_value(value);
            assert!(!text.contains('$'), "{value:?} rendered as {text}");
            assert_eq!(parsed_value(&text), value, "{value:?} rendered as {text}");
        }
    }

    /// A value that *ends* in a backslash renders as the ambiguous-looking pair
    /// too, and there doubling the backslash is the right reading: it keeps its
    /// single-quoted form.
    #[test]
    fn a_trailing_backslash_keeps_its_single_quotes() {
        let text = render_value("C:\\");
        assert_eq!(text, "SELECT 'C:\\\\'");
        assert_eq!(parsed_value(&text), "C:\\");
    }

    /// Nothing else changes shape.
    #[test]
    fn an_ordinary_literal_is_left_as_written() {
        for value in ["", "abc", "it's", "a\\\\b", "a'b'c"] {
            let text = render_value(value);
            assert!(text.starts_with("SELECT '"), "{value:?} rendered as {text}");
            assert!(!text.contains('$'), "{value:?} rendered as {text}");
            assert_eq!(parsed_value(&text), value, "{value:?} rendered as {text}");
        }
    }

    /// The quoted identifier `Display` writes for `name`, and the name the real
    /// tokenizer reads back from it.
    fn display_identifier(name: &str) -> String {
        Ident::with_quote('"', name).to_string()
    }

    fn read_identifier(text: &str) -> String {
        use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
        use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer, Word};

        let tokens = Tokenizer::new(&SnowflakeDialect {}, text)
            .tokenize()
            .expect("tokenizes");
        match tokens.as_slice() {
            [
                Token::Word(Word {
                    value,
                    quote_style: Some('"'),
                    ..
                }),
            ] => value.clone(),
            other => panic!("not one quoted identifier: {other:?}"),
        }
    }

    /// Minimal model of `SnowflakeDialect`'s literal unescaping.
    fn decode(sql: &str) -> String {
        let characters: Vec<char> = sql.chars().collect();
        assert_eq!(characters[0], '\'');
        let mut output = String::new();
        let mut index = 1;
        while index < characters.len() {
            match characters[index] {
                '\'' => {
                    if characters.get(index + 1) == Some(&'\'') {
                        output.push('\'');
                        index += 2;
                        continue;
                    }
                    break;
                }
                '\\' => {
                    let next = characters[index + 1];
                    output.push(match next {
                        'b' => '\u{0008}',
                        'f' => '\u{000C}',
                        'n' => '\n',
                        'r' => '\r',
                        't' => '\t',
                        other => other,
                    });
                    index += 2;
                }
                character => {
                    output.push(character);
                    index += 1;
                }
            }
        }
        output
    }

    #[test]
    fn backslashes_survive_a_round_trip() {
        assert_eq!(round_trip("a\\b"), "a\\b");
        assert_eq!(round_trip("a\\\\b"), "a\\\\b");
        assert_eq!(round_trip("\\n"), "\\n");
    }

    #[test]
    fn quotes_survive_a_round_trip() {
        assert_eq!(round_trip("it's"), "it's");
        assert_eq!(round_trip("a'b'c"), "a'b'c");
        assert_eq!(round_trip(""), "");
    }

    #[test]
    fn an_identifier_holding_a_backslash_before_a_quote_survives_the_round_trip() {
        // `Display` writes the pair single and an identifier decodes no escapes
        // (only `""` doubles), so the quote has to be doubled for the name to
        // come back. Two quotes in a row after a backslash stay broken: nothing
        // renders one today, since a generated alias ends with the expression's
        // own terminator.
        for name in ["a\\\"b", "x\\\"\\\"y", "\\\"", "a\"b", "a b", "a'b"] {
            assert_eq!(
                read_identifier(&escape_quoted(&display_identifier(name))),
                name,
                "identifier {name:?} did not come back"
            );
        }
    }

    #[test]
    fn display_leaves_a_quote_after_a_backslash_single_in_an_identifier() {
        // The identifier side of the same convention.
        assert_eq!(display_identifier("a\\\"b"), "\"a\\\"b\"");
        assert_eq!(escape_quoted(&display_identifier("a\\\"b")), "\"a\\\"\"b\"");
    }

    #[test]
    fn control_characters_are_left_alone() {
        assert_eq!(round_trip("a\nb"), "a\nb");
        assert_eq!(round_trip("a\u{0000}b"), "a\u{0000}b");
        assert_eq!(round_trip("a\u{0008}b"), "a\u{0008}b");
    }

    #[test]
    fn doubled_backslash_is_the_only_change() {
        assert_eq!(escape_quoted("SELECT 'a\\b'"), "SELECT 'a\\\\b'");
        assert_eq!(escape_quoted("SELECT 'a''b'"), "SELECT 'a''b'");
        assert_eq!(escape_quoted("SELECT 1"), "SELECT 1");
    }

    #[test]
    fn identifiers_and_comments_are_not_touched() {
        let sql = "SELECT \"weird\\name\" FROM t -- a 'quote \\ here\n/* and 'more\\ */";
        assert_eq!(escape_quoted(sql), sql);
    }

    #[test]
    fn dollar_quoted_bodies_are_opaque() {
        let sql = "SELECT $$a'b\\c$$, $tag$x'y\\z$tag$, $1";
        assert_eq!(escape_quoted(sql), sql);
    }

    #[test]
    fn snowflake_escapes_are_decoded() {
        assert_eq!(decode_literals("'a\\nb'"), "'a\nb'");
        assert_eq!(decode_literals("'a\\tb'"), "'a\tb'");
        assert_eq!(decode_literals("'a\\\\b'"), "'a\\\\b'");
        assert_eq!(decode_literals("'a\\'b'"), "'a''b'");
        assert_eq!(decode_literals("'a\\x41b'"), "'aAb'");
        assert_eq!(decode_literals("'a\\101b'"), "'aAb'");
        assert_eq!(decode_literals("'a\\u0041b'"), "'aAb'");
        assert_eq!(decode_literals("'a\\qb'"), "'aqb'");
        assert_eq!(decode_literals("'a\\0b'"), "'a\u{0}b'");
    }

    #[test]
    fn decoding_is_idempotent_on_canonical_text() {
        for sql in ["'a\\nb'", "'a\\\\b'", "'it''s'", "'a\tb'"] {
            let once = decode_literals(sql);
            assert_eq!(decode_literals(&once), once, "not idempotent for {sql}");
        }
    }

    #[test]
    fn decoding_leaves_identifiers_comments_and_dollar_quotes_alone() {
        let sql = "SELECT \"a\\nb\", $$c\\nd$$ FROM t -- e\\nf";
        assert_eq!(decode_literals(sql), sql);
    }

    #[test]
    fn unterminated_literals_are_left_for_the_parser() {
        assert_eq!(decode_literals("SELECT 'abc"), "SELECT 'abc");
        assert_eq!(decode_literals("SELECT 'a\\'"), "SELECT 'a\\'");
        assert_eq!(escape_quoted("SELECT 'abc"), "SELECT 'abc");
    }

    #[test]
    fn a_quote_inside_a_literal_is_not_a_dollar_quote() {
        assert_eq!(decode_literals("SELECT '$1'"), "SELECT '$1'");
        assert_eq!(decode_literals("SELECT 'a--b'"), "SELECT 'a--b'");
        assert_eq!(decode_literals("SELECT 'a/*b*/c'"), "SELECT 'a/*b*/c'");
    }

    #[test]
    fn placeholders_are_not_mistaken_for_dollar_quotes() {
        assert_eq!(escape_quoted("SELECT $1, $2"), "SELECT $1, $2");
    }
}
