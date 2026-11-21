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

use crate::error::EmulatorError;

/// A parsed numeric mask, encoded compactly so it can travel to the UDF as a
/// scalar string argument (the rewrite decides the mask, the UDF applies it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NumberMask {
    /// `,` present: group separators are optional in the input (lax mode).
    pub group: bool,
    /// `$` present: a currency symbol may appear in the input.
    pub currency: bool,
    /// `S`/`MI` appears after the last digit, so a trailing sign is accepted.
    pub trailing_sign: bool,
    /// An exponent element is present, so exponent notation is accepted.
    pub exponent: bool,
    /// `TM9`: text-minimal, a plain number with no fixed digit positions.
    pub tm9: bool,
    /// Number of `0` elements in the integer part: that many digits are required.
    pub integer_zeros: u8,
    /// Number of `0` elements in the fraction part.
    pub fraction_zeros: u8,
}

impl NumberMask {
    pub(crate) fn encode(self) -> String {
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
        if self.exponent {
            flags.push('e');
        }
        if self.tm9 {
            flags.push('m');
        }
        format!("{flags}|{}|{}", self.integer_zeros, self.fraction_zeros)
    }

    pub(crate) fn decode(encoded: &str) -> Option<Self> {
        let mut parts = encoded.split('|');
        let flags = parts.next()?;
        let integer_zeros = parts.next()?.parse().ok()?;
        let fraction_zeros = parts.next()?.parse().ok()?;
        if parts.next().is_some() {
            return None;
        }
        Some(Self {
            group: flags.contains('g'),
            currency: flags.contains('c'),
            trailing_sign: flags.contains('t'),
            exponent: flags.contains('e'),
            tm9: flags.contains('m'),
            integer_zeros,
            fraction_zeros,
        })
    }
}

fn unsupported(mask: &str, element: &str) -> EmulatorError {
    EmulatorError::Unsupported(format!(
        "TO_NUMBER format model '{mask}': element '{element}' is not supported \
         (supported: 9, 0, ., ,, $, S, MI, FM, TM9)"
    ))
}

/// Parse and validate a numeric mask.
pub(crate) fn parse_mask(mask: &str) -> Result<NumberMask, EmulatorError> {
    let characters: Vec<char> = mask.chars().collect();
    let mut parsed = NumberMask {
        group: false,
        currency: false,
        trailing_sign: false,
        exponent: false,
        tm9: false,
        integer_zeros: 0,
        fraction_zeros: 0,
    };
    let mut seen_digit = false;
    let mut after_decimal = false;
    let mut decimal_seen = false;
    let mut digit_positions: Vec<usize> = Vec::new();
    let mut sign_position: Option<usize> = None;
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
                if !seen_digit || after_decimal {
                    // A group separator only makes sense between integer digits.
                    return Err(unsupported(mask, ","));
                }
                parsed.group = true;
            }
            '$' => parsed.currency = true,
            other => return Err(unsupported(mask, &other.to_string())),
        }
    }
    if !seen_digit && !parsed.tm9 {
        return Err(EmulatorError::Unsupported(format!(
            "TO_NUMBER format model '{mask}' has no digit element"
        )));
    }
    if let (Some(sign), Some(last)) = (sign_position, digit_positions.last()) {
        parsed.trailing_sign = sign > *last;
    }
    Ok(parsed)
}

/// Turn an input string into a plain numeric literal, or `None` when it does not
/// match the mask. `None` becomes an error for `TO_NUMBER` and NULL for
/// `TRY_TO_NUMBER`.
pub(crate) fn clean_input(mask: &NumberMask, text: &str) -> Option<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    if !mask.currency && trimmed.contains('$') {
        return None;
    }
    // Spaces are padding in a fixed-position model and are allowed between the
    // sign and the digits in lax mode.
    let mut body: String = trimmed
        .chars()
        .filter(|character| !character.is_whitespace() && *character != '$')
        .collect();
    if !mask.exponent && body.contains(['e', 'E']) {
        return None;
    }
    if mask.group {
        body.retain(|character| character != ',');
    } else if body.contains(',') {
        return None;
    }
    let mut negative = false;
    if let Some(rest) = body.strip_prefix('-') {
        negative = true;
        body = rest.to_string();
    } else if let Some(rest) = body.strip_prefix('+') {
        body = rest.to_string();
    }
    if mask.trailing_sign {
        if let Some(rest) = body.strip_suffix('-') {
            negative = !negative;
            body = rest.to_string();
        } else if let Some(rest) = body.strip_suffix('+') {
            body = rest.to_string();
        }
    }
    if body.is_empty() || !body.chars().any(|character| character.is_ascii_digit()) {
        return None;
    }
    // A `0` element requires a digit in that position (lax mode keeps this rule).
    let (integer, fraction) = match body.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (body.as_str(), ""),
    };
    let integers = integer.chars().filter(char::is_ascii_digit).count();
    let fractions = fraction.chars().filter(char::is_ascii_digit).count();
    if integers < usize::from(mask.integer_zeros) || fractions < usize::from(mask.fraction_zeros) {
        return None;
    }
    Some(if negative { format!("-{body}") } else { body })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mask(text: &str) -> NumberMask {
        parse_mask(text).expect("mask")
    }

    fn clean(text_mask: &str, input: &str) -> Option<String> {
        clean_input(&mask(text_mask), input)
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
        assert_eq!(mask("TM9").encode(), "m|0|0");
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
        // Exponent only when the mask has an exponent element.
        assert_eq!(clean("999.99", "1e3"), None);
        // Nothing numeric at all.
        assert_eq!(clean("999.99", "abc"), None);
        assert_eq!(clean("999.99", ""), None);
    }

    #[test]
    fn unsupported_elements_are_rejected_at_parse_time() {
        for mask in ["0X", "EEEE", "RN", "%", "D", "G", "B", "999FX", "\"x\"999"] {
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
    fn mask_encoding_round_trips() {
        for text in ["999", "0000", "999.99", "999,999.99", "$9.9MI", "FM999", "TM9"] {
            let parsed = mask(text);
            assert_eq!(NumberMask::decode(&parsed.encode()), Some(parsed), "{text}");
        }
        assert_eq!(NumberMask::decode("garbage"), None);
    }
}
