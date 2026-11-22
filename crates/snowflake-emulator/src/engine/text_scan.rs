//! Character-slice scanning that more than one parser needs.
//!
//! Several clauses are parsed out of raw SQL text before the AST exists —
//! `RESAMPLE`, `COPY INTO`, the stage file format, the semantic-view body — and
//! each has to find a closing parenthesis without being fooled by one inside a
//! quoted literal or a quoted identifier. Four copies of that scan had been
//! written, and they had drifted: the `RESAMPLE` one did not treat `''` inside a
//! literal as an escaped quote, so `RESAMPLE (… 'it''s' …)` ended the block at
//! the wrong place. There is one scan now, with the quoting rules Snowflake
//! documents.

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
