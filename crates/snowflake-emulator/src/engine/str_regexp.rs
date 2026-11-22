//! Regular-expression string functions.
//!
//! Split out of `str_udf`: pattern compilation, the `occurrence`/`parameters`
//! arguments and match enumeration share machinery no other string function
//! needs. [`super::str_udf`] delegates here; the tests still drive the public
//! `sf_str_*` dispatch, so coverage did not move with the code.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array, StringArray};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::ColumnarValue;

use super::str_semantics;
use super::str_udf::{
    MAX_TEXT_BYTES, TextColumn, opt_int_column, opt_text_column, optional_value, text_column,
};

/// Cache of compiled patterns for one UDF invocation: a scan can evaluate the
/// same pattern on every row, and POSIX compilation is the expensive part.
#[derive(Default)]
struct RegexCache {
    cache: HashMap<(String, str_semantics::RegexOptions), regex::Regex>,
}

/// Bound on the number of matches `REGEXP_SUBSTR_ALL` will materialise.
const MAX_REGEXP_MATCHES: usize = 1_000_000;

/// A scan over a *pattern column* can present as many distinct patterns as
/// rows, so the cache is capped; hitting the cap drops it rather than growing.
const REGEX_CACHE_LIMIT: usize = 64;

impl RegexCache {
    fn get(
        &mut self,
        pattern: &str,
        options: str_semantics::RegexOptions,
    ) -> Result<&regex::Regex> {
        let key = (pattern.to_string(), options);
        if !self.cache.contains_key(&key) {
            if self.cache.len() >= REGEX_CACHE_LIMIT {
                self.cache.clear();
            }
            let compiled = str_semantics::compile_regex(pattern, options)
                .map_err(DataFusionError::Execution)?;
            self.cache.insert(key.clone(), compiled);
        }
        Ok(self.cache.get(&key).expect("just inserted"))
    }
}

/// `regex_parameters` for one row: `None` when the argument is NULL.
fn regex_options(
    parameters: &Option<TextColumn<'_>>,
    row: usize,
) -> Result<Option<str_semantics::RegexOptions>> {
    match optional_value(parameters, row) {
        Some(None) => Ok(None),
        Some(Some(text)) => str_semantics::parse_regex_parameters(text)
            .map(Some)
            .map_err(DataFusionError::Execution),
        None => Ok(Some(str_semantics::RegexOptions::default())),
    }
}

/// `RLIKE` / `REGEXP_LIKE` / `REGEXP`: the pattern is anchored at both ends.
pub(crate) fn rlike(arrays: &[ArrayRef], length: usize) -> Result<ColumnarValue> {
    let subjects = text_column(&arrays[0])?;
    let patterns = text_column(&arrays[1])?;
    let parameters = opt_text_column(arrays, 2)?;
    let mut cache = RegexCache::default();
    let mut output = Vec::with_capacity(length);
    for row in 0..length {
        let options = match regex_options(&parameters, row)? {
            Some(options) => options,
            None => {
                output.push(None);
                continue;
            }
        };
        output.push(match (subjects.value(row), patterns.value(row)) {
            (Some(subject), Some(pattern)) => {
                // RLIKE/REGEXP_LIKE/REGEXP anchor both ends.
                let pattern = str_semantics::anchor_pattern(pattern);
                let regex = cache.get(&pattern, options)?;
                Some(regex.is_match(subject))
            }
            _ => None,
        });
    }
    Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(output))))
}

/// `REGEXP_COUNT`.
pub(crate) fn regexp_count(arrays: &[ArrayRef], length: usize) -> Result<ColumnarValue> {
    let subjects = text_column(&arrays[0])?;
    let patterns = text_column(&arrays[1])?;
    let positions = opt_int_column(arrays, 2)?;
    let parameters = opt_text_column(arrays, 3)?;
    let mut cache = RegexCache::default();
    let mut output = Vec::with_capacity(length);
    for row in 0..length {
        let options = match regex_options(&parameters, row)? {
            Some(options) => options,
            None => {
                output.push(None);
                continue;
            }
        };
        output.push(match (subjects.value(row), patterns.value(row)) {
            (Some(subject), Some(pattern)) => {
                let regex = cache.get(pattern, options)?;
                let position = optional_value(&positions, row)
                    .unwrap_or(Some(1))
                    .unwrap_or(1);
                Some(count_matches(regex, subject, position))
            }
            _ => None,
        });
    }
    Ok(ColumnarValue::Array(Arc::new(Int64Array::from(output))))
}

/// `REGEXP_INSTR`.
pub(crate) fn regexp_instr(arrays: &[ArrayRef], length: usize) -> Result<ColumnarValue> {
    let subjects = text_column(&arrays[0])?;
    let patterns = text_column(&arrays[1])?;
    let positions = opt_int_column(arrays, 2)?;
    let occurrences = opt_int_column(arrays, 3)?;
    let options_arg = opt_int_column(arrays, 4)?;
    let parameters = opt_text_column(arrays, 5)?;
    let groups = opt_int_column(arrays, 6)?;
    let mut cache = RegexCache::default();
    let mut output = Vec::with_capacity(length);
    for row in 0..length {
        let flags = match regex_options(&parameters, row)? {
            Some(flags) => flags,
            None => {
                output.push(None);
                continue;
            }
        };
        output.push(match (subjects.value(row), patterns.value(row)) {
            (Some(subject), Some(pattern)) => {
                let regex = cache.get(pattern, flags)?;
                let position = optional_value(&positions, row)
                    .unwrap_or(Some(1))
                    .unwrap_or(1);
                let occurrence = optional_value(&occurrences, row)
                    .unwrap_or(Some(1))
                    .unwrap_or(1);
                let after = optional_value(&options_arg, row)
                    .unwrap_or(Some(0))
                    .unwrap_or(0)
                    == 1;
                let group = optional_value(&groups, row).unwrap_or(None);
                let span = nth_match(regex, subject, position, occurrence, group, flags);
                // Both options report a 1-based character offset:
                // the first character of the match, or the first
                // character after it (`functions/regexp_instr`).
                Some(span.map_or(0, |(begin, end)| {
                    let byte = if after { end } else { begin };
                    str_semantics::byte_to_char(subject, byte) + 1
                }))
            }
            _ => None,
        });
    }
    Ok(ColumnarValue::Array(Arc::new(Int64Array::from(output))))
}

/// `REGEXP_SUBSTR` (`all = false`) and `REGEXP_SUBSTR_ALL` (`all = true`).
pub(crate) fn regexp_substr(
    arrays: &[ArrayRef],
    length: usize,
    all: bool,
) -> Result<ColumnarValue> {
    let subjects = text_column(&arrays[0])?;
    let patterns = text_column(&arrays[1])?;
    let positions = opt_int_column(arrays, 2)?;
    let occurrences = opt_int_column(arrays, 3)?;
    let parameters = opt_text_column(arrays, 4)?;
    let groups = opt_int_column(arrays, 5)?;
    let mut cache = RegexCache::default();
    let mut output = Vec::with_capacity(length);
    for row in 0..length {
        let flags = match regex_options(&parameters, row)? {
            Some(flags) => flags,
            None => {
                output.push(None);
                continue;
            }
        };
        output.push(match (subjects.value(row), patterns.value(row)) {
            (Some(subject), Some(pattern)) => {
                let regex = cache.get(pattern, flags)?;
                let position = optional_value(&positions, row)
                    .unwrap_or(Some(1))
                    .unwrap_or(1);
                let occurrence = optional_value(&occurrences, row)
                    .unwrap_or(Some(1))
                    .unwrap_or(1);
                let group = optional_value(&groups, row).unwrap_or(None);
                if !all {
                    nth_match(regex, subject, position, occurrence, group, flags)
                        .map(|(begin, end)| subject[begin..end].to_string())
                } else {
                    // SUBSTR_ALL returns every match from `occurrence`
                    // onward as an ARRAY (canonical JSON here).
                    let mut values = Vec::new();
                    let skip = (occurrence.max(1) - 1) as usize;
                    let mut seen = 0usize;
                    for_each_capture(regex, subject, position, |captures| {
                        if seen < skip {
                            seen += 1;
                            return true;
                        }
                        if let Some((begin, end)) = extraction_span(captures, group, flags) {
                            values.push(serde_json::Value::String(subject[begin..end].to_string()));
                        }
                        true
                    });
                    if values.len() > MAX_REGEXP_MATCHES {
                        return Err(DataFusionError::Execution(format!(
                            "REGEXP_SUBSTR_ALL produced more than {MAX_REGEXP_MATCHES} matches"
                        )));
                    }
                    Some(crate::model::json::canonical(&serde_json::Value::Array(
                        values,
                    )))
                }
            }
            _ => None,
        });
    }
    Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
}

/// `REGEXP_REPLACE`; `occurrence = 0` replaces every match.
pub(crate) fn regexp_replace(arrays: &[ArrayRef], length: usize) -> Result<ColumnarValue> {
    let subjects = text_column(&arrays[0])?;
    let patterns = text_column(&arrays[1])?;
    let replacements = opt_text_column(arrays, 2)?;
    let positions = opt_int_column(arrays, 3)?;
    let occurrences = opt_int_column(arrays, 4)?;
    let parameters = opt_text_column(arrays, 5)?;
    let mut cache = RegexCache::default();
    let mut output = Vec::with_capacity(length);
    for row in 0..length {
        let flags = match regex_options(&parameters, row)? {
            Some(flags) => flags,
            None => {
                output.push(None);
                continue;
            }
        };
        let replacement = optional_value(&replacements, row).unwrap_or(Some(""));
        output.push(
            match (subjects.value(row), patterns.value(row), replacement) {
                (Some(subject), Some(pattern), Some(replacement)) => {
                    let regex = cache.get(pattern, flags)?;
                    let position = optional_value(&positions, row)
                        .unwrap_or(Some(1))
                        .unwrap_or(1);
                    // `occurrence` defaults to 0, which means *all*.
                    let occurrence = optional_value(&occurrences, row)
                        .unwrap_or(Some(0))
                        .unwrap_or(0);
                    Some(
                        replace_matches(regex, subject, replacement, position, occurrence)
                            .map_err(DataFusionError::Execution)?,
                    )
                }
                _ => None,
            },
        );
    }
    Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
}

/// One match, with byte offsets relative to the *whole* subject.
///
/// Snowflake's `position` argument moves the anchor: `REGEXP_INSTR('abc','^b',2)`
/// is 2, so `^` matches at `position` rather than at the start of the subject.
/// The engine therefore searches the slice from `position` and shifts the
/// offsets back, which is why the captures cannot be handed out directly.
struct Match<'t> {
    captures: regex::Captures<'t>,
    offset: usize,
}

impl Match<'_> {
    fn get(&self, index: usize) -> Option<(usize, usize)> {
        self.captures
            .get(index)
            .map(|matched| (matched.start() + self.offset, matched.end() + self.offset))
    }

    fn expand(&self, template: &str, output: &mut String) {
        self.captures.expand(template, output);
    }
}

/// Walk every match of `regex` at or after 1-based `position`, calling `visit`
/// with each match; returning `false` stops early. Streaming keeps
/// `REGEXP_COUNT` from allocating one `Captures` per character.
fn for_each_capture(
    regex: &regex::Regex,
    subject: &str,
    position: i64,
    mut visit: impl FnMut(&Match<'_>) -> bool,
) {
    let Some(start) = str_semantics::char_to_byte(subject, position) else {
        return;
    };
    // Searching the slice is what makes `^` anchor at `position`.
    let slice = &subject[start..];
    let mut at = 0;
    while at <= slice.len() {
        let Some(captures) = regex.captures_at(slice, at) else {
            return;
        };
        let Some(whole) = captures.get(0) else {
            return;
        };
        // A zero-width match would loop forever; step one character.
        let next = if whole.end() == whole.start() {
            match slice[whole.end()..].chars().next() {
                Some(character) => whole.end() + character.len_utf8(),
                None => {
                    visit(&Match {
                        captures,
                        offset: start,
                    });
                    return;
                }
            }
        } else {
            whole.end()
        };
        if !visit(&Match {
            captures,
            offset: start,
        }) {
            return;
        }
        at = next;
    }
}

/// Count the matches at or after `position`.
fn count_matches(regex: &regex::Regex, subject: &str, position: i64) -> i64 {
    let mut count = 0i64;
    for_each_capture(regex, subject, position, |_| {
        count += 1;
        true
    });
    count
}

/// Byte span of the `occurrence`-th match (1-based) at or after `position`.
fn nth_match(
    regex: &regex::Regex,
    subject: &str,
    position: i64,
    occurrence: i64,
    group: Option<i64>,
    options: str_semantics::RegexOptions,
) -> Option<(usize, usize)> {
    if occurrence < 1 {
        return None;
    }
    let wanted = (occurrence - 1) as usize;
    let mut span = None;
    let mut seen = 0usize;
    for_each_capture(regex, subject, position, |matched| {
        if seen == wanted {
            span = extraction_span(matched, group, options);
            return false;
        }
        seen += 1;
        true
    });
    span
}

/// Byte span of the part of a match the caller asked for: an explicit
/// `group_num`, else the first group when `e` is set, else the whole match.
fn extraction_span(
    matched: &Match<'_>,
    group: Option<i64>,
    options: str_semantics::RegexOptions,
) -> Option<(usize, usize)> {
    if let Some(group) = group.filter(|group| *group >= 1) {
        return matched.get(group as usize);
    }
    if options.extract
        && let Some(first) = matched.get(1)
    {
        return Some(first);
    }
    matched.get(0)
}

/// Translate Snowflake replacement back-references (`\\1`, `\1`) into the
/// form the regex crate expands, and neutralise a literal `$`.
fn expand_replacement(replacement: &str) -> String {
    let characters: Vec<char> = replacement.chars().collect();
    let mut output = String::with_capacity(replacement.len());
    let mut index = 0;
    while index < characters.len() {
        match characters[index] {
            '$' => {
                output.push_str("$$");
                index += 1;
            }
            '\\' => match characters.get(index + 1) {
                Some(next) if next.is_ascii_digit() => {
                    output.push_str("${");
                    output.push(*next);
                    output.push('}');
                    index += 2;
                }
                Some(next) => {
                    // Includes `\\`: the escaped character stands alone.
                    output.push(*next);
                    index += 2;
                }
                None => {
                    index += 1;
                }
            },
            character => {
                output.push(character);
                index += 1;
            }
        }
    }
    output
}

/// `REGEXP_REPLACE`: `occurrence = 0` replaces every match
/// (`functions/regexp_replace`); any other value replaces one occurrence.
fn replace_matches(
    regex: &regex::Regex,
    subject: &str,
    replacement: &str,
    position: i64,
    occurrence: i64,
) -> Result<String, String> {
    let expanded = expand_replacement(replacement);
    let start = str_semantics::char_to_byte(subject, position).unwrap_or(subject.len());
    let mut output = String::with_capacity(subject.len() + replacement.len());
    output.push_str(&subject[..start]);
    let mut last = start;
    let mut index = 0i64;
    for_each_capture(regex, subject, position, |matched| {
        let Some((whole_start, whole_end)) = matched.get(0) else {
            return false;
        };
        let replace = occurrence == 0 || index + 1 == occurrence;
        if replace {
            output.push_str(&subject[last..whole_start]);
            matched.expand(&expanded, &mut output);
            last = whole_end;
            if output.len() as u64 > MAX_TEXT_BYTES {
                return false;
            }
        }
        index += 1;
        // With a fixed occurrence, nothing after it can match.
        occurrence == 0 || index < occurrence
    });
    if output.len() as u64 > MAX_TEXT_BYTES {
        return Err(format!(
            "REGEXP_REPLACE result exceeds the {MAX_TEXT_BYTES}-byte limit"
        ));
    }
    output.push_str(&subject[last..]);
    Ok(output)
}
