//! The numeric subset of Snowflake's SQL format models, for `TO_NUMBER`.
//!
//! The full format-model language is large (hexadecimal `X`, exponent `EE…`,
//! roman `RN`, currency `C`/`L`, `%`, `D`/`G` separators, exact `FX` mode,
//! quoted literals). This module implements the elements that actually appear
//! in numeric conversion code — `9`, `0`, `.`, `,`, `$`, `S`, `MI`, the `FM`
//! modifier and `TM9` — and rejects everything else at rewrite time, so an
//! unsupported mask is a clear error rather than a silently different number.
//!
//! Parsing follows Snowflake's default *lax* mode: spaces are padding (so they
//! are stripped), digit-group separators are optional, `MI` also matches `+`,
//! and a `0` element still requires a digit in that position.

use std::borrow::Cow;

use crate::error::EmulatorError;

/// A parsed numeric mask, encoded compactly so it can travel to the UDF as a
/// scalar string argument (the rewrite decides the mask, the UDF applies it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NumberMask {
    /// `,` present: group separators are optional in the input (lax mode).
    pub group: bool,
    /// `$` present before the digits: a currency symbol may appear there.
    pub currency: bool,
    /// `S`/`MI` appears after the last digit, so a trailing sign is accepted.
    pub trailing_sign: bool,
    /// `TM9`: text-minimal, a plain number with no fixed digit positions.
    pub tm9: bool,
    /// Number of `0` elements in the integer part: that many digits are required.
    pub integer_zeros: u8,
    /// Number of `0` elements in the fraction part.
    pub fraction_zeros: u8,
    /// Digits between group separators, *right to left* (`999,999` -> `[3, 3]`).
    pub group_sizes: Vec<u8>,
}

impl NumberMask {
    pub(crate) fn encode(&self) -> String {
        let mut flags = String::new();
        if self.group {
            flags.push('g');
        }
        if self.currency {
            flags.push('c');
        }
        if self.trailing_sign {
            flags.push('t');
        }
        if self.tm9 {
            flags.push('m');
        }
        let sizes = self
            .group_sizes
            .iter()
            .map(u8::to_string)
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "{flags}|{}|{}|{sizes}",
            self.integer_zeros, self.fraction_zeros
        )
    }

    pub(crate) fn decode(encoded: &str) -> Option<Self> {
        let mut parts = encoded.split('|');
        let flags = parts.next()?;
        let integer_zeros = parts.next()?.parse().ok()?;
        let fraction_zeros = parts.next()?.parse().ok()?;
        let sizes = parts.next()?;
        if parts.next().is_some() {
            return None;
        }
        let group_sizes = sizes
            .split(',')
            .filter(|size| !size.is_empty())
            .map(|size| size.parse().ok())
            .collect::<Option<Vec<u8>>>()?;
        Some(Self {
            group: flags.contains('g'),
            currency: flags.contains('c'),
            trailing_sign: flags.contains('t'),
            tm9: flags.contains('m'),
            integer_zeros,
            fraction_zeros,
            group_sizes,
        })
    }
}

fn unsupported(mask: &str, element: &str) -> EmulatorError {
    EmulatorError::Unsupported(format!(
        "TO_NUMBER format model '{mask}': element '{element}' is not supported \
         (supported: 9, 0, ., ,, D, G, $, S, MI, FM, TM9)"
    ))
}

/// Parse and validate a numeric mask.
pub(crate) fn parse_mask(mask: &str) -> Result<NumberMask, EmulatorError> {
    let characters: Vec<char> = mask.chars().collect();
    let mut parsed = NumberMask {
        group: false,
        currency: false,
        trailing_sign: false,
        tm9: false,
        integer_zeros: 0,
        fraction_zeros: 0,
        group_sizes: Vec::new(),
    };
    let mut seen_digit = false;
    let mut after_decimal = false;
    let mut decimal_seen = false;
    let mut currency_seen = false;
    let mut digit_positions: Vec<usize> = Vec::new();
    let mut sign_position: Option<usize> = None;
    let mut digits_since_separator: u8 = 0;
    let mut separators = 0usize;
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        if character.is_ascii_alphabetic() {
            let start = index;
            while index < characters.len() && characters[index].is_ascii_alphabetic() {
                index += 1;
            }
            let run: String = characters[start..index].iter().collect();
            match run.to_ascii_uppercase().as_str() {
                "FM" => {}
                "TM" => {
                    // `TM9` splits into the letters `TM` and the digit `9`.
                    if characters.get(index) == Some(&'9') {
                        index += 1;
                        parsed.tm9 = true;
                    } else {
                        return Err(unsupported(mask, &run));
                    }
                }
                // `D`/`G` are the locale decimal and group separators. This
                // emulator has no locale setting, so they mean Snowflake's
                // default `.` and `,`.
                "D" => {
                    if decimal_seen {
                        return Err(unsupported(mask, &run));
                    }
                    decimal_seen = true;
                    after_decimal = true;
                }
                "G" => {
                    if !seen_digit || after_decimal || digits_since_separator == 0 {
                        return Err(unsupported(mask, &run));
                    }
                    parsed.group = true;
                    parsed.group_sizes.push(digits_since_separator);
                    digits_since_separator = 0;
                    separators += 1;
                }
                "S" | "MI" => {
                    if sign_position.is_some() {
                        return Err(unsupported(mask, &run));
                    }
                    sign_position = Some(start);
                }
                other => return Err(unsupported(mask, other)),
            }
            continue;
        }
        index += 1;
        match character {
            '9' | '0' => {
                seen_digit = true;
                digit_positions.push(index - 1);
                if !after_decimal {
                    digits_since_separator = digits_since_separator.saturating_add(1);
                }
                if character == '0' {
                    if after_decimal {
                        parsed.fraction_zeros = parsed.fraction_zeros.saturating_add(1);
                    } else {
                        parsed.integer_zeros = parsed.integer_zeros.saturating_add(1);
                    }
                }
            }
            '.' => {
                if decimal_seen {
                    return Err(unsupported(mask, "."));
                }
                decimal_seen = true;
                after_decimal = true;
            }
            ',' => {
                if !seen_digit || after_decimal || digits_since_separator == 0 {
                    // A group separator only makes sense between integer digits.
                    return Err(unsupported(mask, ","));
                }
                parsed.group = true;
                // Recorded left to right, then reversed for right-aligned checks.
                parsed.group_sizes.push(digits_since_separator);
                digits_since_separator = 0;
                separators += 1;
            }
            '$' => {
                // Snowflake prints the currency symbol before the digits; a `$`
                // after them would be a literal in the middle of the number.
                if currency_seen || seen_digit {
                    return Err(unsupported(mask, "$"));
                }
                currency_seen = true;
                parsed.currency = true;
            }
            other => return Err(unsupported(mask, &other.to_string())),
        }
    }
    if !seen_digit && !parsed.tm9 {
        return Err(EmulatorError::Unsupported(format!(
            "TO_NUMBER format model '{mask}' has no digit element"
        )));
    }
    if parsed.tm9 && seen_digit {
        return Err(EmulatorError::Unsupported(format!(
            "TO_NUMBER format model '{mask}' combines TM9 with fixed digit positions"
        )));
    }
    // A trailing separator has no digits after it.
    if separators > 0 && digits_since_separator == 0 {
        return Err(unsupported(mask, ","));
    }
    // The leftmost group (the digits before the first separator) is the last one
    // recorded; append it and reverse to right-to-left order.
    if separators > 0 {
        parsed.group_sizes.push(digits_since_separator);
        parsed.group_sizes.reverse();
    }
    if let Some(sign) = sign_position {
        let before = digit_positions.iter().any(|position| *position < sign);
        let after = digit_positions.iter().any(|position| *position > sign);
        // A sign placeholder is only valid at the start or the end.
        if before && after {
            return Err(EmulatorError::Unsupported(format!(
                "TO_NUMBER format model '{mask}': a sign element must be leading or trailing"
            )));
        }
        if let Some(last) = digit_positions.last() {
            parsed.trailing_sign = sign > *last;
        }
    }
    Ok(parsed)
}

/// Turn an input string into a plain numeric literal, or `None` when it does not
/// match the mask. `None` becomes an error for `TO_NUMBER` and NULL for
/// `TRY_TO_NUMBER`.
pub(crate) fn clean_input<'a>(mask: &NumberMask, text: &'a str) -> Option<Cow<'a, str>> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    if !mask.currency && trimmed.contains('$') {
        return None;
    }
    if mask.currency
        && let Some(currency) = trimmed.find('$')
    {
        // The symbol belongs before the first digit, and never twice.
        let first_digit = trimmed.find(|character: char| character.is_ascii_digit())?;
        if currency > first_digit || trimmed[currency + 1..].contains('$') {
            return None;
        }
    }
    // No mask in the supported subset has an exponent element, so exponent
    // notation never matches a mask.
    if trimmed.contains(['e', 'E']) {
        return None;
    }
    // A leading sign is part of the literal (`parse_decimal` handles it), so it
    // is only taken apart when the mask puts the sign *after* the digits.
    let mut negative = false;
    let mut core = trimmed;
    if mask.trailing_sign {
        if let Some(rest) = core.strip_prefix('-') {
            negative = true;
            core = rest;
        } else if let Some(rest) = core.strip_prefix('+') {
            core = rest;
        }
        if let Some(rest) = core.strip_suffix('-') {
            negative = !negative;
            core = rest;
        } else if let Some(rest) = core.strip_suffix('+') {
            core = rest;
        }
    }
    // Group separators are optional, but where they appear their digit counts
    // must match the mask, and they never appear in the fraction.
    if core.contains(',') {
        if !mask.group {
            return None;
        }
        let (integer, fraction) = match core.split_once('.') {
            Some((integer, fraction)) => (integer, fraction),
            None => (core, ""),
        };
        if fraction.contains(',') || !group_matches(mask, integer) {
            return None;
        }
    }
    let needs_cleanup = core
        .chars()
        .any(|character| character.is_whitespace() || character == '$' || character == ',');
    let body: Cow<'a, str> = if needs_cleanup {
        Cow::Owned(
            core.chars()
                .filter(|character| {
                    !character.is_whitespace() && *character != '$' && *character != ','
                })
                .collect(),
        )
    } else {
        Cow::Borrowed(core)
    };
    if body.is_empty() || !body.chars().any(|character| character.is_ascii_digit()) {
        return None;
    }
    // A `0` element requires a digit in that position (lax mode keeps this rule).
    let (integer, fraction) = match body.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (body.as_ref(), ""),
    };
    let integers = integer.chars().filter(char::is_ascii_digit).count();
    let fractions = fraction.chars().filter(char::is_ascii_digit).count();
    if integers < usize::from(mask.integer_zeros) || fractions < usize::from(mask.fraction_zeros) {
        return None;
    }
    Some(if negative {
        Cow::Owned(format!("-{body}"))
    } else {
        body
    })
}

/// Whether the integer part's separators match the mask's group sizes. Compared
/// from the right, so `999,999` accepts `1,234` and `123` but not `12,34`.
fn group_matches(mask: &NumberMask, integer: &str) -> bool {
    let integer = integer.trim_start_matches(['+', '-']);
    let groups: Vec<&str> = integer.split(',').collect();
    if groups.len() == 1 {
        // Separators are optional in lax mode.
        return true;
    }
    if mask.group_sizes.is_empty() || groups.len() > mask.group_sizes.len() {
        return false;
    }
    for (offset, group) in groups.iter().rev().enumerate() {
        if group.is_empty() || !group.chars().all(|character| character.is_ascii_digit()) {
            return false;
        }
        let expected = usize::from(mask.group_sizes[offset]);
        let length = group.chars().count();
        let leftmost = offset + 1 == groups.len();
        if leftmost {
            // The leading group may be shorter than the mask's, never longer.
            if length > expected {
                return false;
            }
        } else if length != expected {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mask(text: &str) -> NumberMask {
        parse_mask(text).expect("mask")
    }

    fn clean(text_mask: &str, input: &str) -> Option<String> {
        clean_input(&mask(text_mask), input).map(|value| value.into_owned())
    }

    #[test]
    fn supported_elements_round_trip() {
        assert_eq!(clean("999.99", "-1234.56"), Some("-1234.56".into()));
        assert_eq!(clean("999,999.99", "1,234.56"), Some("1234.56".into()));
        // Group separators are optional in lax mode.
        assert_eq!(clean("999,999.99", "1234.56"), Some("1234.56".into()));
        assert_eq!(clean("$999.99", "$1234.56"), Some("1234.56".into()));
        // Space padding and spaces after the sign.
        assert_eq!(clean("FM999.9", "  12.5"), Some("12.5".into()));
        assert_eq!(clean("999.9", "- 12.5"), Some("-12.5".into()));
        // Trailing sign elements.
        assert_eq!(clean("999.9MI", "12.5-"), Some("-12.5".into()));
        assert_eq!(clean("999.9S", "12.5+"), Some("12.5".into()));
        // TM9 is a plain number.
        assert_eq!(clean("TM9", "1.5"), Some("1.5".into()));
        assert_eq!(mask("TM9").encode(), "m|0|0|");
    }

    #[test]
    fn no_allocation_for_a_plain_input() {
        let parsed = mask("TM9");
        assert!(matches!(
            clean_input(&parsed, "12.5"),
            Some(Cow::Borrowed("12.5"))
        ));
        // A leading minus is already part of the literal.
        assert!(matches!(
            clean_input(&parsed, "-12.5"),
            Some(Cow::Borrowed("-12.5"))
        ));
        // Trimming a borrowed slice needs no allocation.
        assert!(matches!(
            clean_input(&parsed, " 12.5"),
            Some(Cow::Borrowed("12.5"))
        ));
        // An interior space has to be filtered out, so this one is owned.
        assert!(matches!(
            clean_input(&parsed, "1 2.5"),
            Some(Cow::Owned(_))
        ));
    }

    #[test]
    fn group_separator_positions_must_match() {
        // Right-aligned comparison against `[3, 3]`.
        assert_eq!(clean("9,999.99", "1,234.56"), Some("1234.56".into()));
        assert_eq!(clean("99,999.99", "12,345.67"), Some("12345.67".into()));
        // More integer digits than the mask has positions does not match.
        assert_eq!(clean("9,999.99", "12,345.67"), None);
        // The leading group may be shorter, the others must match.
        assert_eq!(clean("999,999.99", "1,234.56"), Some("1234.56".into()));
        assert_eq!(clean("999,999.99", "123.45"), Some("123.45".into()));
        // Mismatched groups are rejected instead of concatenated.
        assert_eq!(clean("9,999.99", "12,34.56"), None);
        assert_eq!(clean("9,999.99", "1234,56"), None);
        assert_eq!(clean("999,999.99", "1,2345.56"), None);
        // More separators than the mask allows.
        assert_eq!(clean("9,999", "1,234,567"), None);
        // A separator in the fraction is never valid.
        assert_eq!(clean("999,999.99", "1234.5,6"), None);
    }

    #[test]
    fn currency_must_sit_before_the_digits() {
        assert_eq!(clean("$99", "$12"), Some("12".into()));
        assert_eq!(clean("$99", "-$12"), Some("-12".into()));
        assert_eq!(clean("$99", "1$2"), None);
        assert_eq!(clean("$99", "$1$2"), None);
    }

    #[test]
    fn locale_separators_d_and_g_match_the_default_locale() {
        // `D`/`G` are `.`/`,` in Snowflake's default locale.
        assert_eq!(clean("999G999D99", "1,234.56"), Some("1234.56".into()));
        assert_eq!(clean("9G999D99", "1,234.56"), Some("1234.56".into()));
        assert_eq!(clean("999D99", "1234.56"), Some("1234.56".into()));
        // Mixed with the literal forms.
        assert_eq!(clean("999,999D99", "1,234.56"), Some("1234.56".into()));
        // A separator must follow a digit element.
        assert!(parse_mask("G999").is_err());
        assert!(parse_mask("D99").is_ok());
        assert!(parse_mask("99DD").is_err());
        assert!(parse_mask("DG").is_err());
        // Two decimal separators are invalid.
        assert!(parse_mask("999D99D99").is_err());
    }

    #[test]
    fn zero_elements_require_digits() {
        assert_eq!(clean("0000", " 12"), None);
        assert_eq!(clean("0000", "0012"), Some("0012".into()));
        assert_eq!(clean("9.00", "1.5"), None);
        assert_eq!(clean("9.00", "1.50"), Some("1.50".into()));
    }

    #[test]
    fn inputs_that_do_not_match_the_mask_are_rejected() {
        // Currency only when the mask allows it.
        assert_eq!(clean("999.99", "$1.50"), None);
        // Group separators only when the mask allows them.
        assert_eq!(clean("999.99", "1,234.56"), None);
        // Exponent notation never matches a mask.
        assert_eq!(clean("999.99", "1e3"), None);
        assert_eq!(clean("TM9", "1.5e3"), None);
        // Nothing numeric at all.
        assert_eq!(clean("999.99", "abc"), None);
        assert_eq!(clean("999.99", ""), None);
    }

    #[test]
    fn unsupported_elements_are_rejected_at_parse_time() {
        // `D`/`G` are supported (default-locale separators); these are not.
        for mask in ["0X", "EEEE", "RN", "%", "B", "999FX", "\"x\"999"] {
            let error = parse_mask(mask).expect_err(mask);
            assert!(
                error.to_string().contains("not supported"),
                "{mask} -> {error}"
            );
        }
        // A mask with no digit element is invalid.
        assert!(parse_mask("$").is_err());
        assert!(parse_mask(".").is_err());
    }

    #[test]
    fn malformed_masks_are_rejected() {
        // A sign element belongs at the start or the end.
        assert!(parse_mask("99S99").is_err());
        assert!(parse_mask("9S9").is_err());
        // A separator needs digits on both sides.
        assert!(parse_mask("9,").is_err());
        assert!(parse_mask(",9").is_err());
        assert!(parse_mask("9,,9").is_err());
        // TM9 is text-minimal, not a fixed-position model.
        assert!(parse_mask("TM999.99").is_err());
        // The currency symbol belongs before the digits.
        assert!(parse_mask("99$").is_err());
        assert!(parse_mask("$9$").is_err());
    }

    #[test]
    fn mask_encoding_round_trips() {
        for text in [
            "999",
            "0000",
            "999.99",
            "999,999.99",
            "$9.9MI",
            "FM999",
            "TM9",
            "9,999,999",
        ] {
            let parsed = mask(text);
            assert_eq!(NumberMask::decode(&parsed.encode()), Some(parsed), "{text}");
        }
        assert_eq!(NumberMask::decode("garbage"), None);
        assert_eq!(NumberMask::decode("g|0|0"), None);
    }
}
