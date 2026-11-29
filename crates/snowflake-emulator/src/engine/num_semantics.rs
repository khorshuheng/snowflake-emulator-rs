//! Numeric rules that Snowflake applies uniformly, independent of any single
//! function: the arithmetic precision/scale table, the scale-argument rules and
//! numeric literal typing.
//!
//! Keeping them here (rather than inside each UDF) is what makes the numeric
//! surface tractable: there is exactly one implementation of each rule, it is
//! pure, and it is unit-tested on its own. See `docs/number-functions.md` §3.

use datafusion::common::ScalarValue;

use crate::model::types::{MAX_PRECISION, MAX_SCALE};

/// A Snowflake arithmetic operator whose result type is derived from its
/// operands' precision and scale.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NumOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

/// `(precision, scale)` of a `NUMBER` value.
pub(crate) type PrecisionScale = (u8, u8);

/// Snowflake's result `(precision, scale)` for `left <op> right`.
///
/// From `operators-arithmetic` §Scale and precision in arithmetic operations,
/// with `L = precision - scale` (leading digits) per operand:
///
/// | operation | leading digits | scale |
/// |---|---|---|
/// | `a * b` | `L1 + L2` | `min(S1+S2, max(S1, S2, 12))` |
/// | `a / b` | `L1 + S2` | `max(S1, min(S1+6, 12))` |
/// | `a ± b` | `max(L1, L2) + 1` | `max(S1, S2)` |
/// | `a % b` | `max(L1, L2)` | `max(S1, S2)` |
///
/// The result precision is capped at [`MAX_PRECISION`], and the scale is capped
/// at [`MAX_SCALE`] and by the precision.
pub(crate) fn binary_result(
    op: NumOp,
    left: PrecisionScale,
    right: PrecisionScale,
) -> PrecisionScale {
    let (p1, s1) = (i64::from(left.0), i64::from(left.1));
    let (p2, s2) = (i64::from(right.0), i64::from(right.1));
    let l1 = p1 - s1;
    let l2 = p2 - s2;

    let (leading, scale) = match op {
        NumOp::Mul => (l1 + l2, (s1 + s2).min(s1.max(s2).max(12))),
        NumOp::Div => (l1 + s2, s1.max((s1 + 6).min(12))),
        NumOp::Add | NumOp::Sub => (l1.max(l2) + 1, s1.max(s2)),
        NumOp::Mod => (l1.max(l2), s1.max(s2)),
    };

    cap(leading, scale)
}

/// Clamp a computed `(leading digits, scale)` pair into the representable
/// `NUMBER` range.
fn cap(leading: i64, scale: i64) -> PrecisionScale {
    let max_precision = i64::from(MAX_PRECISION);
    let max_scale = i64::from(MAX_SCALE);
    let precision = (leading + scale).clamp(1, max_precision);
    let scale = scale.clamp(0, precision.min(max_scale));
    (precision as u8, scale as u8)
}

/// Snowflake's output `(precision, scale)` for `ROUND`/`CEIL`/`FLOOR`/`TRUNC`.
///
/// Live Snowflake adds one precision digit for the carry *when rounding can
/// produce one* — that is, when the requested scale is below the input scale —
/// and otherwise returns the input type unchanged:
///
/// | input | call | output |
/// |---|---|---|
/// | `NUMBER(10,2)` | `ROUND(x)` | `NUMBER(11,0)` |
/// | `NUMBER(10,2)` | `ROUND(x,1)` | `NUMBER(11,1)` |
/// | `NUMBER(10,2)` | `ROUND(x,4)` | `NUMBER(10,2)` (no-op, no carry) |
/// | `NUMBER(10,2)` | `ROUND(x,-2)` | `NUMBER(11,0)` |
/// | `NUMBER(10,0)` | `ROUND(x,0)` | `NUMBER(10,0)` |
///
/// The same rule covers all four functions; `ROUND` is not special.
pub(crate) fn rounding_output_type(
    input_precision: u8,
    input_scale: u8,
    scale_argument: Option<i64>,
) -> PrecisionScale {
    let argument = scale_argument.unwrap_or(0);
    if argument >= i64::from(input_scale) {
        return (input_precision, input_scale);
    }
    let scale = argument.clamp(0, i64::from(input_scale)) as u8;
    let precision = input_precision
        .saturating_add(1)
        .min(crate::model::types::MAX_PRECISION);
    (precision.max(scale), scale)
}

/// `(precision, scale)` of a positional numeric literal, e.g. `"1000"` →
/// `(4, 0)`, `"12.3"` → `(3, 1)`, `"0.0000000000001"` → `(13, 13)`.
///
/// Snowflake reports exactly this through `SYSTEM$TYPEOF`: `1` is
/// `NUMBER(1,0)`, `10000` is `NUMBER(5,0)`, `12.3` is `NUMBER(3,1)`. Leading
/// zeros are not significant *and a trailing zero in the fraction is dropped*, so
/// `1.0` is `NUMBER(1,0)`, `2.50` is `NUMBER(2,1)` and `1000.00` is
/// `NUMBER(4,0)` — the digits a literal was written with, minus the padding that
/// says nothing about its type. Returns `None` for anything that is not a plain
/// positional number or that needs more than [`MAX_PRECISION`] digits.
pub(crate) fn literal_precision_scale(text: &str) -> Option<PrecisionScale> {
    let body = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (integer, fraction) = match body.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (body, ""),
    };
    if integer.is_empty() && fraction.is_empty() {
        return None;
    }
    if !integer.bytes().all(|b| b.is_ascii_digit()) || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }

    let significant_integer = integer.trim_start_matches('0').len() as u64;
    let fraction = fraction.trim_end_matches('0');
    let scale = fraction.len() as u64;
    // Snowflake counts the integer digit even when it is zero: `0.5` is
    // `NUMBER(2,1)` and `0.0000000000001` is `NUMBER(14,13)`.
    let precision = significant_integer.max(1) + scale;
    if precision > u64::from(MAX_PRECISION) || scale > u64::from(MAX_SCALE) {
        return None;
    }
    let precision = precision.max(1);
    Some((precision as u8, scale as u8))
}

/// The `(precision, scale)` a *string* constant gets when it is read as a
/// number, or `None` when it is not a numeric literal.
///
/// A numeric string argument that is not a constant becomes `NUMBER(18,5)`
/// (`sql-reference/data-type-conversion`, "When implicit conversion converts a
/// non-numeric value to a numeric value"); a constant is typed by the number it
/// spells, which is why `COALESCE('17', 1)` returns the `NUMBER` `17` with that
/// page's own example. The distinction is measured too: `'1.5'` becomes
/// `NUMBER(2,1)`, `'-1'` `NUMBER(1,0)`, `'007'` `NUMBER(1,0)` (leading zeros are
/// not significant), while `' 1'` — a space Snowflake would have to trim at run
/// time — falls back to the non-constant rule.
///
/// A literal whose positional form needs more than [`MAX_PRECISION`] digits
/// answers `NUMBER(38,0)`, which is what a live account reports for `'1e40'`
/// (and then refuses to convert the value).
pub(crate) fn text_number_scale(text: &str) -> Option<PrecisionScale> {
    if text != text.trim() || !is_numeric_literal(text) {
        return None;
    }
    let positional = match positional_number(text) {
        PositionalNumber::NotExponent => text.to_string(),
        PositionalNumber::Value(value) => value,
        PositionalNumber::Float => return Some((MAX_PRECISION, 0)),
    };
    Some(literal_precision_scale(&positional).unwrap_or((MAX_PRECISION, 0)))
}

/// `(precision, scale)` a numeric literal *value* has, by the digits it stores.
///
/// The same rule [`literal_precision_scale`] applies to text, read off the
/// planner's `ScalarValue` instead: an integer counts its digits, and a decimal
/// drops the trailing zeros the parser kept (`1.0` arrives as `10` at scale 1 and
/// is `NUMBER(1,0)`). `None` for anything that is not a fixed-point scalar.
pub(crate) fn literal_scalar_scale(value: &ScalarValue) -> Option<PrecisionScale> {
    let digits = |value: i128| -> u8 {
        u8::try_from(
            value
                .unsigned_abs()
                .checked_ilog10()
                .map_or(1, |exponent| exponent + 1),
        )
        .unwrap_or(MAX_PRECISION)
        .min(MAX_PRECISION)
    };
    match value {
        ScalarValue::Int8(Some(item)) => Some((digits(i128::from(*item)), 0)),
        ScalarValue::Int16(Some(item)) => Some((digits(i128::from(*item)), 0)),
        ScalarValue::Int32(Some(item)) => Some((digits(i128::from(*item)), 0)),
        ScalarValue::Int64(Some(item)) => Some((digits(i128::from(*item)), 0)),
        ScalarValue::UInt8(Some(item)) => Some((digits(i128::from(*item)), 0)),
        ScalarValue::UInt16(Some(item)) => Some((digits(i128::from(*item)), 0)),
        ScalarValue::UInt32(Some(item)) => Some((digits(i128::from(*item)), 0)),
        ScalarValue::UInt64(Some(item)) => Some((digits(i128::from(*item)), 0)),
        ScalarValue::Decimal128(unscaled, _, scale) => {
            let mut unscaled = unscaled.map(i128::unsigned_abs).unwrap_or(0);
            let mut scale = u8::try_from((*scale).max(0)).unwrap_or(0);
            while scale > 0 && unscaled % 10 == 0 {
                unscaled /= 10;
                scale -= 1;
            }
            let written = digits(unscaled.try_into().unwrap_or(0));
            let precision = written.saturating_sub(scale).max(1) + scale;
            Some((precision.min(MAX_PRECISION), scale))
        }
        _ => None,
    }
}

/// Outcome of trying to normalise a numeric literal for Snowflake typing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PositionalNumber {
    /// The literal is not written with an exponent; leave it alone.
    NotExponent,
    /// It is an exponent literal whose positional form is a text string.
    Value(String),
    /// It is an exponent literal that no `NUMBER` can hold, so Snowflake types
    /// it as `FLOAT` (`1e40`, `1e308`, `1.2e-39` all report `FLOAT`).
    Float,
}

/// Whether `text` is a plain decimal literal: optional sign, digits, optional
/// fraction and exponent. It separates "malformed" from "too large" before a
/// literal reaches the positional rewrite.
pub(crate) fn is_numeric_literal(text: &str) -> bool {
    let digits_only = |value: &str| value.chars().all(|character| character.is_ascii_digit());
    let body = text.trim().trim_start_matches(['+', '-']);
    let (mantissa, exponent) = match body.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, Some(exponent)),
        None => (body, None),
    };
    if let Some(exponent) = exponent {
        let exponent = exponent.trim_start_matches(['+', '-']);
        if exponent.is_empty() || !digits_only(exponent) {
            return false;
        }
    }
    let mut parts = mantissa.split('.');
    let integer = parts.next().unwrap_or("");
    let fraction = parts.next();
    if parts.next().is_some() || !digits_only(integer) {
        return false;
    }
    match fraction {
        Some(fraction) => digits_only(fraction) && (!integer.is_empty() || !fraction.is_empty()),
        None => !integer.is_empty(),
    }
}

/// Rewrite a numeric literal that uses an exponent into positional notation, so
/// the planner derives the same `NUMBER(p,s)` Snowflake does.
///
/// `"1e3"` → `"1000"`, `"1.5e3"` → `"1500"`, `"1.35e-10"` →
/// `"0.000000000135"`. Expansions beyond [`MAX_PRECISION`] digits are reported
/// as [`PositionalNumber::TooLarge`] instead of being materialised, so a hostile
/// `1e999999` cannot force a large allocation.
pub(crate) fn positional_number(text: &str) -> PositionalNumber {
    let Some((mantissa, exponent)) = text.split_once(['e', 'E']) else {
        return PositionalNumber::NotExponent;
    };
    let Some(exponent) = exponent_after_sign(exponent) else {
        return PositionalNumber::Float;
    };
    let negative = mantissa.starts_with('-');

    let body = mantissa.strip_prefix(['+', '-']).unwrap_or(mantissa);
    let (integer, fraction) = match body.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (body, ""),
    };
    if integer.is_empty() && fraction.is_empty() {
        return PositionalNumber::Float;
    }
    if !integer.bytes().all(|b| b.is_ascii_digit()) || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return PositionalNumber::Float;
    }

    let digits = format!("{integer}{fraction}");
    let digits = digits.trim_start_matches('0');
    let digits = if digits.is_empty() { "0" } else { digits };
    // `value = digits * 10^(exponent - fraction.len())`
    let scale = fraction.len() as i32 - exponent;
    let significant = digits.len() as i32;
    let precision = if scale <= 0 {
        significant + -scale
    } else {
        significant.max(scale)
    };
    let max_precision = i32::from(MAX_PRECISION);
    let max_scale = i32::from(MAX_SCALE);
    if precision > max_precision || scale > max_scale {
        return PositionalNumber::Float;
    }

    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if scale <= 0 {
        out.push_str(digits);
        out.extend(std::iter::repeat_n(
            '0',
            usize::try_from(-scale).unwrap_or(0),
        ));
    } else {
        let scale = usize::try_from(scale).unwrap_or(0);
        if digits.len() > scale {
            let split = digits.len() - scale;
            out.push_str(&digits[..split]);
            out.push('.');
            out.push_str(&digits[split..]);
        } else {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', scale - digits.len()));
            out.push_str(digits);
        }
    }
    PositionalNumber::Value(out)
}

/// Parse the exponent part of a numeric literal, bounding it so a hostile
/// literal cannot force a huge allocation.
fn exponent_after_sign(exponent: &str) -> Option<i32> {
    if exponent.is_empty() {
        return None;
    }
    let parsed = exponent.parse::<i32>().ok()?;
    if parsed.unsigned_abs() > 4096 {
        return None;
    }
    Some(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    // The worked examples from `operators-arithmetic` and `docs/number-functions.md` §4.1.
    #[test]
    fn division_follows_snowflake_scale() {
        // 10.1 / 2.1 -> NUMBER(10,7), value 4.8095238
        assert_eq!(binary_result(NumOp::Div, (3, 1), (2, 1)), (10, 7));
        // 10.001 / 0.001 -> NUMBER(14,9)
        assert_eq!(binary_result(NumOp::Div, (5, 3), (3, 3)), (14, 9));
        // 0.1 / 0.0000000000001 -> L = 0 + 13, S = max(1, min(7,12)) = 7
        assert_eq!(binary_result(NumOp::Div, (1, 1), (13, 13)), (20, 7));
        // 1 / 2 -> NUMBER(7,6): L = 1 + 0, S = 6
        assert_eq!(binary_result(NumOp::Div, (1, 0), (1, 0)), (7, 6));
        // NUMBER(10,2) / NUMBER(38,0) -> scale 8
        assert_eq!(binary_result(NumOp::Div, (10, 2), (38, 0)).1, 8);
    }

    #[test]
    fn multiplication_follows_snowflake_scale() {
        // 10.01 * 1.1 -> NUMBER(6,3)
        assert_eq!(binary_result(NumOp::Mul, (4, 2), (2, 1)), (6, 3));
        // 10.001 * 0.001 -> NUMBER(8,6)
        assert_eq!(binary_result(NumOp::Mul, (5, 3), (3, 3)), (8, 6));
        // 0.1 * 0.0000000000001 -> NUMBER(13,13): the larger input scale wins
        assert_eq!(binary_result(NumOp::Mul, (1, 1), (13, 13)), (13, 13));
        // NUMBER(10,2) * NUMBER(38,0) -> precision capped at 38, scale kept
        assert_eq!(binary_result(NumOp::Mul, (10, 2), (38, 0)), (38, 2));
    }

    #[test]
    fn addition_and_modulo_follow_snowflake_scale() {
        // 1.5 + 2.25 -> NUMBER(4,2)
        assert_eq!(binary_result(NumOp::Add, (2, 1), (3, 2)), (4, 2));
        // NUMBER(10,2) + NUMBER(38,0) -> NUMBER(38,2)
        assert_eq!(binary_result(NumOp::Add, (10, 2), (38, 0)), (38, 2));
        // 12.5 % 0.5 -> NUMBER(3,1)
        assert_eq!(binary_result(NumOp::Mod, (3, 1), (1, 1)), (3, 1));
    }

    #[test]
    fn result_is_capped_at_number_38() {
        let (precision, scale) = binary_result(NumOp::Mul, (38, 0), (38, 0));
        assert_eq!(precision, MAX_PRECISION);
        assert_eq!(scale, 0);
        let (precision, scale) = binary_result(NumOp::Div, (38, 37), (38, 37));
        assert!(precision <= MAX_PRECISION);
        assert!(scale <= MAX_SCALE);
        assert!(scale <= precision);
    }

    #[test]
    fn rounding_output_type_matches_live_snowflake() {
        // NUMBER(10,2), measured with SYSTEM$TYPEOF on a live account.
        assert_eq!(rounding_output_type(10, 2, None), (11, 0));
        assert_eq!(rounding_output_type(10, 2, Some(1)), (11, 1));
        assert_eq!(rounding_output_type(10, 2, Some(4)), (10, 2));
        assert_eq!(rounding_output_type(10, 2, Some(-2)), (11, 0));
        // NUMBER(10,0): no carry is possible at the input scale.
        assert_eq!(rounding_output_type(10, 0, Some(0)), (10, 0));
        assert_eq!(rounding_output_type(10, 0, Some(-1)), (11, 0));
        // NUMBER(10,5) with a scale-2 argument.
        assert_eq!(rounding_output_type(10, 5, Some(2)), (11, 2));
        // The precision stays capped.
        assert_eq!(rounding_output_type(38, 2, Some(0)), (38, 0));
    }

    #[test]
    fn literal_types_match_system_typeof_examples() {
        // Quoted from sql-reference/functions/system_typeof and data-type-conversion.
        assert_eq!(literal_precision_scale("1"), Some((1, 0)));
        assert_eq!(literal_precision_scale("10000"), Some((5, 0)));
        assert_eq!(literal_precision_scale("12.3"), Some((3, 1)));
        // A trailing zero in the fraction is padding, not a digit of the type.
        assert_eq!(literal_precision_scale("1.0"), Some((1, 0)));
        assert_eq!(literal_precision_scale("2.50"), Some((2, 1)));
        assert_eq!(literal_precision_scale("1000.00"), Some((4, 0)));
        assert_eq!(literal_precision_scale("0.0"), Some((1, 0)));
        assert_eq!(literal_precision_scale("0.0000000000001"), Some((14, 13)));
        assert_eq!(literal_precision_scale("0.5"), Some((2, 1)));
        assert_eq!(literal_precision_scale("0"), Some((1, 0)));
        assert_eq!(literal_precision_scale("-9.6"), Some((2, 1)));
        assert_eq!(literal_precision_scale("007"), Some((1, 0)));
        assert_eq!(literal_precision_scale("1e3"), None);
    }

    #[test]
    fn exponent_literals_become_positional() {
        let value = |text: &str| positional_number(text);
        assert_eq!(value("1e3"), PositionalNumber::Value("1000".into()));
        assert_eq!(value("1E2"), PositionalNumber::Value("100".into()));
        assert_eq!(value("1.5e3"), PositionalNumber::Value("1500".into()));
        assert_eq!(
            value("1.35e-10"),
            PositionalNumber::Value("0.000000000135".into())
        );
        assert_eq!(value("1e-3"), PositionalNumber::Value("0.001".into()));
        assert_eq!(value("1e10"), PositionalNumber::Value("10000000000".into()));
        assert_eq!(value("12.5e1"), PositionalNumber::Value("125".into()));
        assert_eq!(value("-1.5e0"), PositionalNumber::Value("-1.5".into()));
        assert_eq!(value("12345"), PositionalNumber::NotExponent);
    }

    #[test]
    fn exponent_literals_beyond_number_38_become_floats() {
        // Live Snowflake types each of these as FLOAT rather than failing:
        // 41 digits, 309 digits, an absurd exponent, and a scale past 37.
        assert_eq!(positional_number("1e40"), PositionalNumber::Float);
        assert_eq!(positional_number("1e308"), PositionalNumber::Float);
        assert_eq!(positional_number("1e999999"), PositionalNumber::Float);
        assert_eq!(positional_number("1e-39"), PositionalNumber::Float);
        // 38 digits still fits.
        assert_eq!(
            positional_number("1e37"),
            PositionalNumber::Value(format!("1{}", "0".repeat(37)))
        );
    }
}
