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

#[cfg(test)]
mod tests {
    use super::{byte_offset, matching_paren};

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
}
