//! Snowflake string semantics, in one place.
//!
//! Snowflake's divergences from PostgreSQL are not per-function quirks; they
//! collapse into four rules. Every UDF and rewrite in this crate is supposed to
//! ask this module instead of re-deriving an index or a delimiter rule:
//!
//! - **R1 indexing** — positions are 1-based, `0` is read as `1`, a negative
//!   position counts back from the end of the string, and a negative *length*
//!   yields the empty value rather than an error (`functions/substr`,
//!   `functions/left`, `functions/right`).
//! - **R2 empty string is a value** — `''` flows through as data and never
//!   becomes NULL; NULL never becomes `''`.
//! - **R3 search returns `0`** — `POSITION`/`CHARINDEX`/`REGEXP_INSTR` answer
//!   `0` for "not found" and `1` for an empty needle (`functions/charindex`).
//! - **R4 POSIX ERE with positional knobs** — `parameters` (`c i m s e`, never
//!   `g`), `occurrence` (`0` means *all*), `group_num` (`functions-regexp`).
//!
//! R1 lives here today; the other three arrive with the phases that need them.

/// Characters (Unicode scalar values) in `s`.
///
/// Snowflake counts characters for `VARCHAR` and bytes for `BINARY`; callers
/// that operate on bytes must not use this.
pub fn char_count(s: &str) -> i64 {
    s.chars().count() as i64
}

/// Resolve a Snowflake 1-based position to a 1-based index inside a string of
/// `len` characters, or `None` when it falls outside the string.
///
/// `0` is read as `1`; a negative value counts back from the end
/// (`functions/substr`: "the negative value is computed as that many characters
/// from the end of the string"). Out-of-range positions are *not* clamped: the
/// docs say an empty value is returned, so callers get `None`.
pub fn resolve_position(position: i64, len: i64) -> Option<i64> {
    let resolved = match position {
        0 => 1,
        p if p < 0 => len.saturating_add(p).saturating_add(1),
        p => p,
    };
    (1..=len).contains(&resolved).then_some(resolved)
}

/// `SUBSTR`/`SUBSTRING` bounds as a half-open character range.
///
/// Returns `(0, 0)` for every empty outcome: a negative length, a start position
/// outside the string, or an empty input. `length = None` means "to the end".
pub fn substr_range(start: i64, length: Option<i64>, len: i64) -> (usize, usize) {
    if matches!(length, Some(length) if length < 0) {
        return (0, 0);
    }
    let Some(position) = resolve_position(start, len) else {
        return (0, 0);
    };
    let begin = (position - 1) as usize;
    let end = match length {
        Some(length) => (position - 1).saturating_add(length).min(len).max(0) as usize,
        None => len as usize,
    };
    (begin, end.min(len as usize))
}

/// `LEFT(s, n)`: the first `n` characters. A negative `n` returns an empty
/// string — Snowflake does **not** follow the PostgreSQL "all but the last `n`"
/// rule here (`functions/left`).
pub fn left_chars(s: &str, n: i64) -> &str {
    if n <= 0 {
        return "";
    }
    match s.char_indices().nth(n as usize) {
        Some((offset, _)) => &s[..offset],
        None => s,
    }
}

/// `RIGHT(s, n)`: the last `n` characters; a negative `n` returns `""`
/// (`functions/right`).
pub fn right_chars(s: &str, n: i64) -> &str {
    if n <= 0 {
        return "";
    }
    let len = char_count(s);
    if n >= len {
        return s;
    }
    match s.char_indices().nth((len - n) as usize) {
        Some((offset, _)) => &s[offset..],
        None => "",
    }
}

/// `INSERT(base, pos, len, insert)`.
///
/// `pos` is 1-based and valid in `1 ..= char_count(base) + 1`; `len` is a count
/// of characters to replace, valid in `0 ..= remaining`. Anything else is out of
/// contract: `functions/insert` documents the ranges but not the out-of-range
/// result, so this reports an error rather than guessing
/// (see `docs/string-functions.md` §12).
pub fn insert_replace(base: &str, pos: i64, len: i64, insert: &str) -> Result<String, String> {
    let total = char_count(base);
    if pos < 1 || pos > total + 1 {
        return Err(format!(
            "INSERT position {pos} is out of range for a string of {total} characters"
        ));
    }
    if len < 0 || len > total - (pos - 1) {
        return Err(format!(
            "INSERT length {len} is out of range at position {pos} of a string of {total} characters"
        ));
    }
    let suffix_start = pos - 1 + len;
    let head = slice_chars(base, 0, pos - 1);
    let tail = slice_chars(base, suffix_start, total);
    Ok(format!("{head}{insert}{tail}"))
}

/// Substring by character range, saturating at the string bounds.
pub fn slice_chars(s: &str, from: i64, to: i64) -> &str {
    let len = char_count(s);
    let from = from.clamp(0, len) as usize;
    let to = to.clamp(from as i64, len) as usize;
    let start = char_offset(s, from);
    let end = char_offset(s, to);
    &s[start..end]
}

/// Byte offset of character index `index` (or the string length past the end).
fn char_offset(s: &str, index: usize) -> usize {
    s.char_indices()
        .nth(index)
        .map_or(s.len(), |(offset, _)| offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn position_treats_zero_as_one() {
        assert_eq!(resolve_position(0, 5), Some(1));
        assert_eq!(resolve_position(1, 5), Some(1));
        assert_eq!(resolve_position(5, 5), Some(5));
    }

    #[test]
    fn position_counts_negative_from_the_end() {
        // 'abcdef': -1 is 'f', -6 is 'a', -7 is outside.
        assert_eq!(resolve_position(-1, 6), Some(6));
        assert_eq!(resolve_position(-6, 6), Some(1));
        assert_eq!(resolve_position(-7, 6), None);
        assert_eq!(resolve_position(-1, 0), None);
    }

    #[test]
    fn position_rejects_past_the_end() {
        assert_eq!(resolve_position(6, 5), None);
        assert_eq!(resolve_position(1, 0), None);
    }

    #[test]
    fn substr_negative_start_counts_back() {
        assert_eq!(substr_range(-2, Some(3), 6), (4, 6));
        assert_eq!(slice_chars("abcdef", 4, 6), "ef");
        assert_eq!(substr_range(-2, None, 6), (4, 6));
    }

    #[test]
    fn substr_negative_length_is_empty_not_an_error() {
        assert_eq!(substr_range(1, Some(-1), 3), (0, 0));
    }

    #[test]
    fn substr_start_zero_is_one() {
        assert_eq!(substr_range(0, Some(2), 3), (0, 2));
    }

    #[test]
    fn substr_length_past_the_end_clamps() {
        assert_eq!(substr_range(2, Some(100), 5), (1, 5));
        assert_eq!(substr_range(6, Some(2), 5), (0, 0));
    }

    #[test]
    fn substr_counts_characters_not_bytes() {
        // Every character here is multi-byte.
        let s = "héllo🌏";
        assert_eq!(char_count(s), 6);
        assert_eq!(substr_range(2, Some(2), char_count(s)), (1, 3));
        assert_eq!(slice_chars(s, 1, 3), "él");
        assert_eq!(slice_chars(s, 5, 6), "🌏");
    }

    #[test]
    fn left_and_right_negative_lengths_are_empty() {
        assert_eq!(left_chars("abcde", -2), "");
        assert_eq!(right_chars("abcde", -2), "");
        assert_eq!(left_chars("abcde", 0), "");
        assert_eq!(right_chars("abcde", 0), "");
    }

    #[test]
    fn left_and_right_clamp_to_the_string() {
        assert_eq!(left_chars("abc", 10), "abc");
        assert_eq!(right_chars("abc", 10), "abc");
        assert_eq!(left_chars("abc", 2), "ab");
        assert_eq!(right_chars("abc", 2), "bc");
        assert_eq!(right_chars("héllo", 2), "lo");
    }

    #[test]
    fn right_handles_multibyte_suffixes() {
        assert_eq!(right_chars("héllo🌏", 1), "🌏");
        assert_eq!(right_chars("héllo🌏", 2), "o🌏");
    }

    #[test]
    fn insert_replaces_within_the_string() {
        assert_eq!(insert_replace("abcdef", 2, 3, "XY",).unwrap(), "aXYef");
        assert_eq!(insert_replace("abcdef", 1, 0, "XY").unwrap(), "XYabcdef");
        assert_eq!(insert_replace("abcdef", 7, 0, "XY").unwrap(), "abcdefXY");
        assert_eq!(insert_replace("abcdef", 1, 6, "").unwrap(), "");
    }

    #[test]
    fn insert_rejects_out_of_range_arguments() {
        assert!(insert_replace("abcdef", 0, 0, "x").is_err());
        assert!(insert_replace("abcdef", 8, 0, "x").is_err());
        assert!(insert_replace("abcdef", 1, -1, "x").is_err());
        assert!(insert_replace("abcdef", 5, 3, "x").is_err());
    }

    #[test]
    fn insert_counts_characters_not_bytes() {
        assert_eq!(insert_replace("héllo", 2, 1, "e").unwrap(), "hello");
    }
}
