//! Snowflake's BOOLEAN value rules: which text and numbers are TRUE.
//!
//! Two text accept lists exist and are kept apart on purpose, because the pages
//! define them separately:
//!
//! * **explicit** conversion — `TO_BOOLEAN`, `TRY_TO_BOOLEAN`,
//!   `CAST(x AS BOOLEAN)` and the `BOOL*_AGG` functions — accepts
//!   `true`/`t`/`yes`/`y`/`on`/`1` and `false`/`f`/`no`/`n`/`off`/`0`
//!   (`functions/to_boolean`, "Usage notes"), case-insensitively;
//! * **implicit** coercion — an operand of `AND`/`OR`/`NOT`, or the non-BOOLEAN
//!   side of a comparison — accepts only the words `true` and `false`
//!   (`data-types-logical`, "Implicit conversion"). `yes` is therefore TRUE
//!   through `TO_BOOLEAN('yes')` and an error through `'yes' AND TRUE`.
//!
//! Numbers are TRUE when they are not zero, for both lists
//! (`data-types-logical`). The `BOOL*` *functions* are the exception: their
//! pages say they "round floating-point numbers", so `BOOLAND(2, 0.3)` is FALSE
//! while `2 AND 0.3` is TRUE — the pages recommend the operator as the
//! workaround, which only works if the two rules really differ.
//!
//! A non-finite FLOAT (`NaN`, `INF`) is an error rather than TRUE:
//! "When converting from the FLOAT data type, non-numeric values, such as NaN
//! (not a number) and INF (infinity), return an error"
//! (`functions/to_boolean`, "Usage notes").

use crate::error::EmulatorError;

/// The text spellings the explicit accept list maps to TRUE.
const EXPLICIT_TRUE: [&str; 6] = ["t", "true", "y", "yes", "on", "1"];
/// The text spellings the explicit accept list maps to FALSE.
const EXPLICIT_FALSE: [&str; 6] = ["f", "false", "n", "no", "off", "0"];

/// Explicit conversion: the `TO_BOOLEAN` accept list, trimmed and
/// case-insensitive. `None` means "not in the list", which is an error for
/// `TO_BOOLEAN` and NULL for `TRY_TO_BOOLEAN`.
pub(crate) fn explicit_text(value: &str) -> Option<bool> {
    accepted(value, &EXPLICIT_TRUE, &EXPLICIT_FALSE)
}

/// Implicit coercion: only the words `true` and `false` are convertible.
pub(crate) fn implicit_text(value: &str) -> Option<bool> {
    accepted(value, &["true"], &["false"])
}

fn accepted(value: &str, truthy: &[&str], falsy: &[&str]) -> Option<bool> {
    let folded = value.trim().to_ascii_lowercase();
    if truthy.contains(&folded.as_str()) {
        return Some(true);
    }
    if falsy.contains(&folded.as_str()) {
        return Some(false);
    }
    None
}

/// A number is TRUE when it is not zero; `NaN` and the infinities are an error.
pub(crate) fn number(value: f64) -> Result<bool, EmulatorError> {
    if !value.is_finite() {
        return Err(EmulatorError::InvalidBoolean(value.to_string()));
    }
    Ok(value != 0.0)
}

/// `BOOLNOT` and friends round first (`functions/boolnot`), so `-0.4` is zero.
pub(crate) fn rounded_number(value: f64) -> Result<bool, EmulatorError> {
    if !value.is_finite() {
        return Err(EmulatorError::InvalidBoolean(value.to_string()));
    }
    Ok(value.round() != 0.0)
}

/// The same rounding for a decimal held as an unscaled integer and a scale.
///
/// Rounding is half away from zero, which is what `ROUND` does in Snowflake;
/// only the zero test matters here, so the sign never has to be rebuilt.
pub(crate) fn rounded_decimal(unscaled: i128, scale: i8) -> bool {
    if scale <= 0 {
        return unscaled != 0;
    }
    let digits = u32::try_from(scale).unwrap_or(0);
    let Some(factor) = 10i128.checked_pow(digits) else {
        // A scale past `10^38` cannot be represented; treat the value as-is.
        return unscaled != 0;
    };
    let half = factor / 2;
    let magnitude = unscaled.unsigned_abs();
    let rounded = (magnitude + half as u128) / factor as u128;
    rounded != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_list_is_the_documented_one() {
        for text in ["true", "t", "yes", "y", "on", "1"] {
            assert_eq!(explicit_text(text), Some(true), "{text}");
        }
        for text in ["false", "f", "no", "n", "off", "0"] {
            assert_eq!(explicit_text(text), Some(false), "{text}");
        }
        // Case-insensitive, and padded text is trimmed.
        assert_eq!(explicit_text("TRUE"), Some(true));
        assert_eq!(explicit_text("Yes"), Some(true));
        assert_eq!(explicit_text(" oFF "), Some(false));
        // Not on the list, even though it parses as a number: the page says
        // "All other strings return an error", and numbers reach the numeric
        // rule only by keeping their numeric type.
        assert_eq!(explicit_text("1.0"), None);
        assert_eq!(explicit_text("-1"), None);
        assert_eq!(explicit_text("maybe"), None);
        assert_eq!(explicit_text(""), None);
    }

    #[test]
    fn implicit_list_is_only_the_words() {
        assert_eq!(implicit_text("true"), Some(true));
        assert_eq!(implicit_text("FALSE"), Some(false));
        for text in ["yes", "t", "1", "on", "maybe"] {
            assert_eq!(implicit_text(text), None, "{text}");
        }
    }

    #[test]
    fn numbers_are_true_when_non_zero() {
        assert!(!number(0.0).unwrap());
        assert!(number(-1.5).unwrap());
        assert!(number(f64::NAN).is_err());
        assert!(number(f64::INFINITY).is_err());
    }

    #[test]
    fn the_bool_functions_round_before_testing() {
        // `functions/booland`: BOOLAND(2, 0.3) is False because 0.3 rounds to 0.
        assert!(!rounded_number(0.3).unwrap());
        assert!(!rounded_number(-0.4).unwrap());
        assert!(rounded_number(0.5).unwrap());
        assert!(rounded_number(-0.5).unwrap());
        // `2 AND 0.3` is the documented workaround, and 0.3 is non-zero.
        assert!(number(0.3).unwrap());
    }

    #[test]
    fn decimals_round_at_their_own_scale() {
        assert!(!rounded_decimal(3, 1)); // 0.3
        assert!(!rounded_decimal(-4, 1)); // -0.4
        assert!(rounded_decimal(5, 1)); // 0.5
        assert!(rounded_decimal(15, 1)); // 1.5
        assert!(rounded_decimal(1, 0)); // 1
        assert!(!rounded_decimal(0, 38)); // 0.000…0
    }
}
