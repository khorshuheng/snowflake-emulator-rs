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
//! R1, R3 and R4 live here; R2 is a property of every UDF (nothing converts an
//! empty string to NULL).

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
/// `INSERT(base, pos, len, insert)`, with Snowflake's clamping rather than
/// errors (probed: `INSERT('abc', 0, 1, 'X')` is `'Xabc'`, `INSERT('abc', 2, 5,
/// 'X')` is `'aX'`, `INSERT('abc', 2, -1, 'X')` is `'aXabc'`):
///
/// - a position at or before the first character prepends and deletes nothing;
/// - otherwise the replaced range is `[pos-1, pos-1+len)`, clamped to the string,
///   so a length past the end stops there and a negative length removes nothing
///   before the insertion point.
pub fn insert_replace(base: &str, pos: i64, len: i64, insert: &str) -> String {
    let total = char_count(base);
    if pos <= 0 {
        return format!("{insert}{base}");
    }
    let start = (pos - 1).min(total);
    let end = start.saturating_add(len).clamp(0, total);
    let head = slice_chars(base, 0, start);
    let tail = slice_chars(base, end, total);
    format!("{head}{insert}{tail}")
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

/// Regex behaviour knobs carried by Snowflake's `parameters` argument.
///
/// The documented set is `c i m s e` (`functions-regexp`, "parameters argument").
/// `g` is **not** a Snowflake flag — DataFusion's own `regexp_*` functions use it
/// for global matching, which is exactly the trap: `occurrence = 0` means *all*
/// occurrences in Snowflake.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct RegexOptions {
    pub case_insensitive: bool,
    pub multiline: bool,
    pub dotall: bool,
    pub extract: bool,
}

impl RegexOptions {
    /// Inline flags for the `regex` crate.
    fn inline_flags(self) -> &'static str {
        match (self.case_insensitive, self.multiline, self.dotall) {
            (false, false, false) => "",
            (true, false, false) => "(?i)",
            (false, true, false) => "(?m)",
            (false, false, true) => "(?s)",
            (true, true, false) => "(?im)",
            (true, false, true) => "(?is)",
            (false, true, true) => "(?ms)",
            (true, true, true) => "(?ims)",
        }
    }
}

/// Parse Snowflake's `parameters` string. An empty string means the default
/// (`c`, case-sensitive). Unknown letters — including `g` — are an error.
pub fn parse_regex_parameters(parameters: &str) -> Result<RegexOptions, String> {
    let mut options = RegexOptions::default();
    for character in parameters.chars() {
        match character {
            'c' => options.case_insensitive = false,
            'i' => options.case_insensitive = true,
            'm' => options.multiline = true,
            's' => options.dotall = true,
            'e' => options.extract = true,
            other => {
                return Err(format!(
                    "'{other}' is not a valid regular expression parameter; expected c, i, m, s or e"
                ));
            }
        }
    }
    Ok(options)
}

/// Compile a Snowflake pattern with its `parameters`.
pub fn compile_regex(pattern: &str, options: RegexOptions) -> Result<regex::Regex, String> {
    let flags = options.inline_flags();
    let source = if flags.is_empty() {
        pattern.to_string()
    } else {
        format!("{flags}{pattern}")
    };
    regex::Regex::new(&source).map_err(|error| format!("invalid regular expression: {error}"))
}

/// `RLIKE`/`REGEXP_LIKE`/`REGEXP` anchor the pattern at both ends
/// (`functions/rlike`, "Usage notes"); `REGEXP_INSTR`/`SUBSTR`/`COUNT`/`REPLACE`
/// do not.
pub fn anchor_pattern(pattern: &str) -> String {
    format!("^(?:{pattern})$")
}

/// SQL `LIKE` / `ILIKE`, with Snowflake's rules: `%` matches any sequence
/// (including newlines), `_` matches exactly one character, and there is **no
/// default escape character** (`functions/like`, "Usage notes").
pub fn like_match(value: &str, pattern: &str, escape: Option<char>, ignore_case: bool) -> bool {
    let pattern: Vec<char> = if ignore_case {
        pattern.to_lowercase().chars().collect()
    } else {
        pattern.chars().collect()
    };
    let value: Vec<char> = if ignore_case {
        value.to_lowercase().chars().collect()
    } else {
        value.chars().collect()
    };
    like_match_chars(&value, &pattern, escape)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LikeToken {
    /// `%`
    AnySequence,
    /// `_`
    AnyChar,
    Literal(char),
    End,
}

/// One pattern token and how many pattern characters it consumed.
fn like_token(pattern: &[char], index: usize, escape: Option<char>) -> (LikeToken, usize) {
    let Some(&character) = pattern.get(index) else {
        return (LikeToken::End, 1);
    };
    if Some(character) == escape {
        return match pattern.get(index + 1) {
            Some(&literal) => (LikeToken::Literal(literal), 2),
            // A trailing escape character is itself.
            None => (LikeToken::Literal(character), 1),
        };
    }
    match character {
        '%' => (LikeToken::AnySequence, 1),
        '_' => (LikeToken::AnyChar, 1),
        other => (LikeToken::Literal(other), 1),
    }
}

fn like_match_chars(value: &[char], pattern: &[char], escape: Option<char>) -> bool {
    let (mut value_index, mut pattern_index) = (0usize, 0usize);
    // Where the last `%` was, and the value position to resume from when a
    // later token mismatches.
    let mut star: Option<(usize, usize)> = None;

    while value_index < value.len() {
        let (token, width) = like_token(pattern, pattern_index, escape);
        match token {
            LikeToken::AnySequence => {
                star = Some((pattern_index + width, value_index));
                pattern_index += width;
            }
            LikeToken::AnyChar => {
                pattern_index += width;
                value_index += 1;
            }
            LikeToken::Literal(literal) if value[value_index] == literal => {
                pattern_index += width;
                value_index += 1;
            }
            LikeToken::Literal(_) | LikeToken::End => match star {
                Some((resume_pattern, resume_value)) => {
                    pattern_index = resume_pattern;
                    value_index = resume_value + 1;
                    star = Some((resume_pattern, resume_value + 1));
                }
                None => return false,
            },
        }
    }

    // Only trailing `%` may remain.
    while let (LikeToken::AnySequence, width) = like_token(pattern, pattern_index, escape) {
        pattern_index += width;
    }
    matches!(like_token(pattern, pattern_index, escape).0, LikeToken::End)
}

/// `SPLIT(s, delimiter)`: every part, empty ones included.
///
/// `functions/split`: a delimiter at the start or end of the subject yields an
/// empty part, and an **empty** delimiter leaves the subject unsplit.
pub fn split_all<'a>(s: &'a str, delimiter: &str) -> Vec<&'a str> {
    if delimiter.is_empty() {
        return vec![s];
    }
    s.split(delimiter).collect()
}

/// `SPLIT_PART(s, delimiter, n)`: the 1-based `n`-th part, negative counting
/// from the end, `None` when out of range (the caller renders `''`).
///
/// The whole delimiter string is one delimiter, unlike [`strtok_all`].
pub fn split_part_nth<'a>(s: &'a str, delimiter: &str, n: i64) -> Option<&'a str> {
    let parts = split_all(s, delimiter);
    if n == 0 {
        return None;
    }
    let index = if n > 0 {
        (n - 1) as usize
    } else {
        let from_end = n.unsigned_abs() as usize;
        if from_end > parts.len() {
            return None;
        }
        parts.len() - from_end
    };
    parts.get(index).copied()
}

/// `STRTOK_TO_ARRAY`-style tokenisation: each character of `delimiters` is a
/// delimiter, and empty tokens are dropped.
pub fn strtok_all<'a>(s: &'a str, delimiters: &str) -> Vec<&'a str> {
    if delimiters.is_empty() {
        return if s.is_empty() { Vec::new() } else { vec![s] };
    }
    s.split(|character| delimiters.contains(character))
        .filter(|part| !part.is_empty())
        .collect()
}

/// `STRTOK(s, delimiters, n)`: the 1-based `n`-th token, `None` when out of
/// range. `functions/strtok`: an empty delimiter set with a non-empty subject
/// returns the whole subject, and both empty returns NULL.
pub fn strtok_nth<'a>(s: &'a str, delimiters: &str, n: i64) -> Option<&'a str> {
    if n < 1 {
        return None;
    }
    strtok_all(s, delimiters).get((n - 1) as usize).copied()
}

/// 1-based character position of `needle` in `haystack`, starting the search at
/// 1-based `start`; `0` for "not found" (R3). An empty needle is found at
/// `start`, which is what `CHARINDEX` documents ("returns 1").
pub fn position_of(haystack: &str, needle: &str, start: i64) -> Result<i64, String> {
    if start < 1 {
        return Err(format!("position {start} must be a positive integer"));
    }
    let start = start as usize;
    let characters: Vec<char> = haystack.chars().collect();
    if start > characters.len() + 1 {
        return Ok(0);
    }
    if needle.is_empty() {
        return Ok(start as i64);
    }
    let needle: Vec<char> = needle.chars().collect();
    let offset = start - 1;
    characters[offset..]
        .windows(needle.len())
        .position(|window| window == needle.as_slice())
        .map_or(Ok(0), |found| Ok((offset + found + 1) as i64))
}

/// Byte offset of 1-based character position `position`, allowing `len + 1`.
pub fn char_to_byte(s: &str, position: i64) -> Option<usize> {
    if position < 1 {
        return None;
    }
    let mut index = 0i64;
    for (offset, _) in s.char_indices() {
        index += 1;
        if index == position {
            return Some(offset);
        }
    }
    (index + 1 == position).then_some(s.len())
}

/// Character count of the first `byte` bytes of `s`.
pub fn byte_to_char(s: &str, byte: usize) -> i64 {
    s[..byte].chars().count() as i64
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
        assert_eq!(insert_replace("abcdef", 2, 3, "XY"), "aXYef");
        assert_eq!(insert_replace("abcdef", 1, 0, "XY"), "XYabcdef");
        assert_eq!(insert_replace("abcdef", 7, 0, "XY"), "abcdefXY");
        assert_eq!(insert_replace("abcdef", 1, 6, ""), "");
    }

    /// Snowflake clamps rather than failing; these are the live answers.
    #[test]
    fn insert_clamps_out_of_range_arguments() {
        assert_eq!(insert_replace("abc", 0, 1, "X"), "Xabc");
        assert_eq!(insert_replace("abc", -1, 1, "X"), "Xabc");
        assert_eq!(insert_replace("abc", 4, 1, "X"), "abcX");
        assert_eq!(insert_replace("abc", 5, 0, "X"), "abcX");
        assert_eq!(insert_replace("abc", 2, 5, "X"), "aX");
        assert_eq!(insert_replace("abc", 2, -1, "X"), "aXabc");
    }

    #[test]
    fn insert_counts_characters_not_bytes() {
        assert_eq!(insert_replace("héllo", 2, 1, "e"), "hello");
    }

    #[test]
    fn regex_parameters_accept_only_snowflake_letters() {
        let options = parse_regex_parameters("ims").unwrap();
        assert!(options.case_insensitive && options.multiline && options.dotall);
        assert!(!options.extract);
        // `g` is DataFusion's global flag, not a Snowflake parameter.
        assert!(parse_regex_parameters("g").is_err());
        assert!(parse_regex_parameters("x").is_err());
        // `c` re-selects the default.
        let options = parse_regex_parameters("ic").unwrap();
        assert!(!options.case_insensitive);
        // The empty string means the default.
        assert_eq!(parse_regex_parameters("").unwrap(), RegexOptions::default());
    }

    #[test]
    fn rlike_anchoring_is_explicit_in_the_pattern() {
        assert_eq!(anchor_pattern("ABC"), "^(?:ABC)$");
        assert_eq!(anchor_pattern(""), "^(?:)$");
        let anchored = compile_regex(&anchor_pattern("ABC"), RegexOptions::default()).unwrap();
        assert!(anchored.is_match("ABC"));
        assert!(!anchored.is_match("xABCx"));
    }

    #[test]
    fn like_wildcards_match_per_snowflake() {
        // `%` matches any sequence, including newlines.
        assert!(like_match("abc", "a%", None, false));
        assert!(like_match("a\nb", "%b", None, false));
        assert!(like_match("", "%", None, false));
        // `_` matches exactly one character.
        assert!(like_match("abc", "a_c", None, false));
        assert!(!like_match("ac", "a_c", None, false));
        assert!(like_match("é", "_", None, false));
        assert!(!like_match("abc", "abc_", None, false));
    }

    #[test]
    fn like_has_no_default_escape_character() {
        // Without ESCAPE, a backslash is an ordinary character.
        assert!(like_match("a\\%c", "a\\%c", None, false));
        assert!(!like_match("a%c", "a\\%c", None, false));
        // With ESCAPE, the wildcard becomes a literal.
        assert!(like_match("a%c", "a!%c", Some('!'), false));
        assert!(!like_match("abc", "a!%c", Some('!'), false));
        // The escape also escapes itself.
        assert!(like_match("a!c", "a!!c", Some('!'), false));
    }

    #[test]
    fn like_can_be_case_insensitive() {
        assert!(!like_match("ABC", "abc", None, false));
        assert!(like_match("ABC", "abc", None, true));
        assert!(like_match("ABC", "a%", None, true));
    }

    #[test]
    fn like_backtracks_across_a_star() {
        assert!(like_match("aXbXc", "a%b%c", None, false));
        assert!(!like_match("aXbXc", "a%b%d", None, false));
        assert!(like_match("aaa", "%a%a%", None, false));
        assert!(like_match("abc", "%%%", None, false));
    }

    #[test]
    fn position_counts_characters_and_returns_zero() {
        assert_eq!(position_of("abc", "b", 1).unwrap(), 2);
        assert_eq!(position_of("abc", "z", 1).unwrap(), 0);
        assert_eq!(position_of("abc", "b", 3).unwrap(), 0);
        assert_eq!(position_of("héllo", "l", 1).unwrap(), 3);
        assert_eq!(position_of("abc", "", 1).unwrap(), 1);
        assert_eq!(position_of("abc", "", 3).unwrap(), 3);
        // A non-positive start is out of contract.
        assert!(position_of("abc", "b", 0).is_err());
    }

    #[test]
    fn char_and_byte_positions_round_trip() {
        let text = "héllo🌏";
        assert_eq!(char_to_byte(text, 1), Some(0));
        assert_eq!(char_to_byte(text, 2), Some(1));
        assert_eq!(char_to_byte(text, 6), Some(text.len() - 4));
        assert_eq!(char_to_byte(text, 7), Some(text.len()));
        assert_eq!(char_to_byte(text, 8), None);
        assert_eq!(byte_to_char(text, 0), 0);
        assert_eq!(byte_to_char(text, text.len()), 6);
    }

    #[test]
    fn split_keeps_empty_parts_and_ignores_an_empty_delimiter() {
        assert_eq!(split_all("127.0.0.1", "."), vec!["127", "0", "0", "1"]);
        assert_eq!(split_all(",a,", ","), vec!["", "a", ""]);
        assert_eq!(split_all("abc", ""), vec!["abc"]);
        assert_eq!(split_all("", ","), vec![""]);
        assert_eq!(split_all("a::b", "::"), vec!["a", "b"]);
    }

    #[test]
    fn split_part_counts_from_either_end() {
        assert_eq!(split_part_nth("a,b,c", ",", 1), Some("a"));
        assert_eq!(split_part_nth("a,b,c", ",", -1), Some("c"));
        assert_eq!(split_part_nth("a,b,c", ",", -3), Some("a"));
        // Out of range is an empty string, and 0 has no part.
        assert_eq!(split_part_nth("a,b,c", ",", 4), None);
        assert_eq!(split_part_nth("a,b,c", ",", -4), None);
        assert_eq!(split_part_nth("a,b,c", ",", 0), None);
    }

    #[test]
    fn strtok_uses_a_delimiter_set_and_drops_empty_tokens() {
        assert_eq!(strtok_all("a,,b", ","), vec!["a", "b"]);
        assert_eq!(strtok_all("a@b.c", "@."), vec!["a", "b", "c"]);
        assert_eq!(strtok_all("  a  b ", " "), vec!["a", "b"]);
        // An empty delimiter set leaves a non-empty subject whole.
        assert_eq!(strtok_all("a b", ""), vec!["a b"]);
        assert!(strtok_all("", "").is_empty());
    }

    #[test]
    fn strtok_nth_is_one_based_and_null_past_the_end() {
        assert_eq!(strtok_nth("a b c", " ", 1), Some("a"));
        assert_eq!(strtok_nth("a b c", " ", 3), Some("c"));
        assert_eq!(strtok_nth("a b c", " ", 4), None);
        assert_eq!(strtok_nth("a b c", " ", 0), None);
        assert_eq!(strtok_nth("a b c", " ", -1), None);
    }
}
