//! Snowflake's BOOLEAN value rules: which text and numbers are TRUE.
//!
//! There is **one** text accept list, used both by explicit conversion
//! (`TO_BOOLEAN`, `TRY_TO_BOOLEAN`, `CAST(x AS BOOLEAN)`) and by the implicit
//! coercion of an operand (`AND`/`OR`/`NOT`, the non-BOOLEAN side of a
//! comparison): `true`/`t`/`yes`/`y`/`on`/`1` and
//! `false`/`f`/`no`/`n`/`off`/`0`, trimmed and case-insensitive
//! (`functions/to_boolean`, "Usage notes"). Text is matched against this list
//! only — a numeric *string* is not on it, so `TO_BOOLEAN('1.0')` is an error
//! (`100037`) even though `TO_BOOLEAN(1.0)` is TRUE.
//!
//! `data-types-logical` says the *implicit* conversion accepts "`'true'`" and
//! `'false'`" only. A live probe of a Snowflake account contradicts that:
//! `NOT 'yes'`, `NOT 'on'`, `NOT '1'` and `TRUE AND 'yes'` all convert
//! (`docs/logical-types.md` §2). The narrower reading is therefore not
//! implemented.
//!
//! Numbers are TRUE when they are not zero. The `BOOL*` *functions* are the
//! exception: their pages say they "round floating-point numbers", so
//! `BOOLAND(2, 0.3)` is FALSE while `2 AND 0.3` is TRUE — the pages recommend
//! the operator as the workaround, which only works if the two rules differ.
//! Their text arguments are read as **numbers** first (a live probe: `'yes'` is
//! `100038 Numeric value 'yes' is not recognized`, `'0.3'` rounds to FALSE).
//!
//! `FLOAT`/`DOUBLE` is not convertible to BOOLEAN at all (`001007`), so the
//! `NaN`/`INF` note in `functions/to_boolean` never gets a chance to apply;
//! [`number`] still rejects non-finite values for the operator and `BOOL*`
//! paths.

use crate::error::EmulatorError;

/// The text spellings that map to TRUE.
const TRUE_TEXTS: [&str; 6] = ["t", "true", "y", "yes", "on", "1"];
/// The text spellings that map to FALSE.
const FALSE_TEXTS: [&str; 6] = ["f", "false", "n", "no", "off", "0"];

/// The one accept list, trimmed and case-insensitive. `None` means "not in the
/// list": an error for `TO_BOOLEAN`, NULL for `TRY_TO_BOOLEAN`.
pub(crate) fn text(value: &str) -> Option<bool> {
    accepted(value, &TRUE_TEXTS, &FALSE_TEXTS)
}

/// A number written as text, for the `BOOL*` functions.
///
/// `functions/booland` takes "a numeric expression", and Snowflake reads text
/// through the numeric conversion: `BOOLAND('1', 1)` is TRUE, `BOOLAND('0.3',
/// 1)` is FALSE (it rounds), and `BOOLAND('yes', 1)` raises
/// `100038 Numeric value 'yes' is not recognized`.
pub(crate) fn number_text(value: &str) -> Option<f64> {
    let number: f64 = value.trim().parse().ok()?;
    number.is_finite().then_some(number)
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
    fn the_accept_list_is_the_documented_one() {
        for value in ["true", "t", "yes", "y", "on", "1"] {
            assert_eq!(text(value), Some(true), "{value}");
        }
        for value in ["false", "f", "no", "n", "off", "0"] {
            assert_eq!(text(value), Some(false), "{value}");
        }
        // Case-insensitive, and padded text is trimmed.
        assert_eq!(text("TRUE"), Some(true));
        assert_eq!(text("Yes"), Some(true));
        assert_eq!(text(" oFF "), Some(false));
        // Not on the list, even though it parses as a number: the page says
        // "All other strings return an error", and numbers reach the numeric
        // rule only by keeping their numeric type.
        assert_eq!(text("1.0"), None);
        assert_eq!(text("-1"), None);
        assert_eq!(text("maybe"), None);
        assert_eq!(text(""), None);
    }

    #[test]
    fn the_same_list_serves_implicit_coercion() {
        // Probed against Snowflake: `NOT 'yes'`, `NOT 'on'`, `NOT '1'` and
        // `TRUE AND 'yes'` all convert, so there is no narrower implicit list.
        for value in ["yes", "t", "1", "on", "y", "TRUE"] {
            assert_eq!(text(value), Some(true), "{value}");
        }
        for value in ["no", "off", "0", "n"] {
            assert_eq!(text(value), Some(false), "{value}");
        }
        assert_eq!(text("maybe"), None);
    }

    #[test]
    fn bool_function_text_is_read_as_a_number() {
        assert_eq!(number_text("1"), Some(1.0));
        assert_eq!(number_text(" 0.3 "), Some(0.3));
        assert_eq!(number_text("-1"), Some(-1.0));
        for value in ["yes", "true", "NaN", "inf", ""] {
            assert_eq!(number_text(value), None, "{value}");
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
