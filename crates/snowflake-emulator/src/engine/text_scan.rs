//! Text scanning that more than one parser needs.
//!
//! Several clauses are parsed out of raw SQL text before the AST exists —
//! `RESAMPLE`, `COPY INTO`, the stage file format, the semantic-view body — and
//! each has to find a closing parenthesis without being fooled by one inside a
//! quoted literal or a quoted identifier. Four copies of that scan had been
//! written, and they had drifted: the `RESAMPLE` one did not treat `''` inside a
//! literal as an escaped quote, so `RESAMPLE (… 'it''s' …)` ended the block at
//! the wrong place. There is one scan now, with the quoting rules Snowflake
//! documents.
//!
//! [`Cursor`] is the other shape: a byte cursor over the statement text that
//! steps over whitespace, `--` lines and `/* */` blocks without rewriting the
//! text it reads. Statement heads are recognised before the parser sees them,
//! so a head scan that copied the statement would copy every request twice
//! over — the cursor leaves the text untouched, which also keeps a literal's
//! contents intact for the parse that follows.

use crate::error::EmulatorError;

/// Index of the `)` that closes the `(` at `open`.
///
/// Text inside `'…'` and `"…"` is skipped, and both accept a doubled quote
/// (`''`, `""`) as an escaped one, which is how Snowflake spells a quote inside
/// a string literal or an identifier. Returns `None` when the input ends before
/// the depth returns to zero.
pub(crate) fn matching_paren(characters: &[char], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut single = false;
    let mut double = false;
    let mut index = open;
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
                if characters.get(index + 1) == Some(&'"') {
                    index += 2;
                    continue;
                }
                double = false;
            }
            index += 1;
            continue;
        }
        match character {
            '\'' => single = true,
            '"' => double = true,
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(index);
                }
            }
            _ => {}
        }
        index += 1;
    }
    None
}

/// Byte offset of the character at `index`, for slicing the `&str` the character
/// slice was made from.
pub(crate) fn byte_offset(characters: &[char], index: usize) -> usize {
    characters[..index]
        .iter()
        .map(|character| character.len_utf8())
        .sum()
}

/// Split on the commas that separate items of a parenthesised list.
///
/// Commas inside a nested parenthesis (an argument type such as
/// `NUMBER(38,2)`) and inside a literal (`'a,b'`, `'it''s, ok'`, `$$a,b$$`) do
/// not separate items. Items are trimmed and empty ones are dropped, so an empty
/// list (`f()`) yields nothing rather than one blank item.
pub(crate) fn split_top_level_commas(text: &str) -> Vec<&str> {
    let characters: Vec<char> = text.chars().collect();
    let mut items = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    let mut index = 0usize;
    while index < characters.len() {
        match characters[index] {
            '\'' | '"' => index = skip_quoted(&characters, index),
            '$' => index = skip_dollar_quoted(&characters, index),
            '(' => {
                depth += 1;
                index += 1;
            }
            ')' => {
                depth = depth.saturating_sub(1);
                index += 1;
            }
            ',' if depth == 0 => {
                items.push(slice(text, &characters, start, index));
                index += 1;
                start = index;
            }
            _ => index += 1,
        }
    }
    items.push(slice(text, &characters, start, characters.len()));
    items.into_iter().filter(|item| !item.is_empty()).collect()
}

fn slice<'a>(text: &'a str, characters: &[char], start: usize, end: usize) -> &'a str {
    text[byte_offset(characters, start)..byte_offset(characters, end)].trim()
}

/// Index just past the quoted run that opens at `start`, honouring `''`.
fn skip_quoted(characters: &[char], start: usize) -> usize {
    let quote = characters[start];
    let mut index = start + 1;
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
    characters.len()
}

/// Index just past `$$…$$` or `$tag$…$tag$`, or `start + 1` when the `$` is part
/// of an identifier (`a$b`) rather than a fence.
fn skip_dollar_quoted(characters: &[char], start: usize) -> usize {
    if start > 0
        && (characters[start - 1].is_alphanumeric()
            || characters[start - 1] == '_'
            || characters[start - 1] == '$')
    {
        return start + 1;
    }
    let mut index = start + 1;
    while characters
        .get(index)
        .is_some_and(|character| character.is_ascii_alphanumeric() || *character == '_')
    {
        index += 1;
    }
    if characters.get(index) != Some(&'$') {
        return start + 1;
    }
    let fence: Vec<char> = characters[start..=index].to_vec();
    index += 1;
    while index + fence.len() <= characters.len() {
        if characters[index..index + fence.len()] == fence[..] {
            return index + fence.len();
        }
        index += 1;
    }
    characters.len()
}

/// A byte cursor over one statement's text.
///
/// `at` always lands on a `char` boundary, so [`Cursor::rest`] can slice the
/// original `&str`. Recognising a statement head therefore costs no allocation
/// and no copy: `--` and `/* */` are stepped over in place rather than removed,
/// which also leaves a literal's contents exactly as written for the parse that
/// follows.
pub(crate) struct Cursor<'a> {
    text: &'a str,
    pub(crate) at: usize,
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(text: &'a str) -> Self {
        Self { text, at: 0 }
    }

    /// The unconsumed text.
    pub(crate) fn rest(&self) -> &'a str {
        self.text.get(self.at..).unwrap_or("")
    }

    pub(crate) fn at_end(&self) -> bool {
        self.rest().trim().is_empty()
    }

    /// Skip whitespace, `-- …` lines, and `/* … */` blocks.
    pub(crate) fn skip_trivia(&mut self) {
        loop {
            let rest = self.rest();
            let trimmed = rest.trim_start();
            if trimmed.len() != rest.len() {
                self.at += rest.len() - trimmed.len();
                continue;
            }
            if let Some(comment) = rest.strip_prefix("--") {
                self.at += 2 + comment
                    .find('\n')
                    .map(|index| index + 1)
                    .unwrap_or(comment.len());
                continue;
            }
            if let Some(comment) = rest.strip_prefix("/*") {
                self.at += 2 + comment
                    .find("*/")
                    .map(|index| index + 2)
                    .unwrap_or(comment.len());
                continue;
            }
            return;
        }
    }

    /// Read an unquoted word (`[A-Za-z_][A-Za-z0-9_$]*`), upper-cased.
    pub(crate) fn keyword(&mut self) -> Option<(usize, String)> {
        let start = self.at;
        let rest = self.rest();
        let mut characters = rest.char_indices();
        let (_, first) = characters.next()?;
        if !(first.is_ascii_alphabetic() || first == '_') {
            return None;
        }
        let mut end = first.len_utf8();
        for (index, character) in characters {
            if character.is_ascii_alphanumeric() || character == '_' || character == '$' {
                end = index + character.len_utf8();
            } else {
                break;
            }
        }
        self.at = start + end;
        Some((start, rest[..end].to_ascii_uppercase()))
    }

    /// The `NAME` argument: an identifier or a quoted identifier.
    ///
    /// Snowflake upper-cases an unquoted name and keeps a double-quoted one as
    /// written; a string literal and anything else is a syntax error.
    pub(crate) fn name(&mut self) -> Result<String, EmulatorError> {
        let start = self.at;
        let rest = self.rest();
        let Some(first) = rest.chars().next() else {
            return Err(syntax_error(start, "<EOF>"));
        };
        match first {
            '\'' => Err(syntax_error(start, &first_token(rest))),
            '"' => self.quoted_identifier(),
            character if character.is_ascii_alphabetic() || character == '_' => {
                let (_, word) = self.keyword().expect("a leading identifier character");
                Ok(word)
            }
            _ => Err(syntax_error(start, &first_token(rest))),
        }
    }

    /// Step over a `'…'` literal or a `"…"` identifier whole, where a doubled
    /// quote is an escaped one. `false` (and no movement) when the next character
    /// opens neither.
    pub(crate) fn skip_quoted(&mut self) -> bool {
        let rest = self.rest();
        let Some(first) = rest.chars().next() else {
            return false;
        };
        if first != '\'' && first != '"' {
            return false;
        }
        let mut characters = rest.char_indices().skip(1).peekable();
        while let Some((index, character)) = characters.next() {
            if character != first {
                continue;
            }
            if characters.peek().map(|(_, next)| *next) == Some(first) {
                characters.next();
                continue;
            }
            self.at += index + 1;
            return true;
        }
        // An unterminated literal runs to the end of the statement, where the
        // parse that follows reports it.
        self.at += rest.len();
        true
    }

    /// Read `"…"`, where `""` is an escaped quote.
    fn quoted_identifier(&mut self) -> Result<String, EmulatorError> {
        let start = self.at;
        let rest = self.rest();
        let mut value = String::new();
        let mut characters = rest.char_indices().skip(1).peekable();
        while let Some((index, character)) = characters.next() {
            if character == '"' {
                if let Some((_, '"')) = characters.peek() {
                    value.push('"');
                    characters.next();
                    continue;
                }
                self.at = start + index + 1;
                return Ok(value);
            }
            value.push(character);
        }
        Err(syntax_error(start, &first_token(rest)))
    }
}

/// Snowflake reports a rejected statement as a position and the offending token.
pub(crate) fn syntax_error(position: usize, token: &str) -> EmulatorError {
    EmulatorError::Sql(format!(
        "SQL compilation error:\nsyntax error line 1 at position {position} unexpected '{token}'."
    ))
}

/// The token a parser would echo back, from the start of `rest`.
///
/// A quoted token is echoed whole — Snowflake reports `BEGIN NAME 'bar baz'` as
/// `unexpected ''bar baz''` — while an unquoted one stops at whitespace.
pub(crate) fn first_token(rest: &str) -> String {
    let Some(first) = rest.chars().next() else {
        return "<EOF>".to_string();
    };
    if first == '\'' || first == '"' {
        let mut characters = rest.char_indices().skip(1).peekable();
        while let Some((index, character)) = characters.next() {
            if character == first {
                if characters.peek().map(|(_, next)| *next) == Some(first) {
                    characters.next();
                    continue;
                }
                return rest[..index + 1].to_string();
            }
        }
        return rest.to_string();
    }
    let token: String = rest
        .chars()
        .take_while(|character| !character.is_whitespace() && *character != ';')
        .collect();
    if token.is_empty() {
        "<EOF>".to_string()
    } else {
        token
    }
}

#[cfg(test)]
mod tests {
    use super::{byte_offset, matching_paren, split_top_level_commas};
    fn chars(text: &str) -> Vec<char> {
        text.chars().collect()
    }

    fn close(text: &str, open: usize) -> Option<String> {
        let characters = chars(text);
        matching_paren(&characters, open).map(|index| {
            text[byte_offset(&characters, open + 1)..byte_offset(&characters, index)].to_string()
        })
    }

    #[test]
    fn finds_the_closing_paren_of_a_balanced_block() {
        assert_eq!(close("f (a, b)", 2).as_deref(), Some("a, b"));
        assert_eq!(close("((a)(b))", 0).as_deref(), Some("(a)(b)"));
    }

    #[test]
    fn an_unterminated_block_has_no_close() {
        assert_eq!(close("f (a, b", 2), None);
        assert_eq!(close("f (", 2), None);
    }

    #[test]
    fn parentheses_inside_a_quoted_literal_do_not_count() {
        assert_eq!(close("f ('(' , ')')", 2).as_deref(), Some("'(' , ')'"));
        assert_eq!(close("f (\"(\")", 2).as_deref(), Some("\"(\""));
    }

    #[test]
    fn a_doubled_quote_is_an_escaped_quote_not_the_end_of_the_literal() {
        // `'it''s (ok)'`: the literal only ends at its last quote, so the `)`
        // inside it must not close the block.
        assert_eq!(
            close("f ('it''s (ok)')", 2).as_deref(),
            Some("'it''s (ok)'")
        );
        assert_eq!(close("f (\"a\"\"b)\")", 2).as_deref(), Some("\"a\"\"b)\""));
    }

    #[test]
    fn byte_offset_counts_utf8_width() {
        let characters = chars("héllo).");
        assert_eq!(byte_offset(&characters, 0), 0);
        assert_eq!(byte_offset(&characters, 2), 3);
        assert_eq!(byte_offset(&characters, 6), 7);
    }

    #[test]
    fn splits_top_level_commas() {
        assert_eq!(split_top_level_commas("a, b"), vec!["a", "b"]);
        assert!(split_top_level_commas("").is_empty());
        assert!(split_top_level_commas("  ").is_empty());
        assert_eq!(split_top_level_commas("a"), vec!["a"]);
    }

    #[test]
    fn a_nested_parenthesis_hides_its_commas() {
        assert_eq!(
            split_top_level_commas("a NUMBER(38,2), b VARCHAR"),
            vec!["a NUMBER(38,2)", "b VARCHAR"]
        );
    }

    #[test]
    fn a_literal_hides_its_commas() {
        assert_eq!(
            split_top_level_commas("a VARCHAR DEFAULT 'x,y', b INT"),
            vec!["a VARCHAR DEFAULT 'x,y'", "b INT"]
        );
        // A doubled quote is an escaped quote, not the end of the literal.
        assert_eq!(
            split_top_level_commas("a VARCHAR DEFAULT 'it''s, ok', b INT"),
            vec!["a VARCHAR DEFAULT 'it''s, ok'", "b INT"]
        );
        assert_eq!(
            split_top_level_commas("a VARCHAR DEFAULT $$x,y$$, b INT"),
            vec!["a VARCHAR DEFAULT $$x,y$$", "b INT"]
        );
    }

    #[test]
    fn a_dollar_sign_inside_an_identifier_is_not_a_fence() {
        assert_eq!(
            split_top_level_commas("a$b INT, c INT"),
            vec!["a$b INT", "c INT"]
        );
    }
}
