//! Snowflake's common type for two values of different types.
//!
//! `sql-reference/data-type-conversion` gives the pair table (`%cm%` =
//! coercible):
//!
//! | pair | result |
//! |---|---|
//! | `NULL` + any | the other type |
//! | fixed-point + fixed-point | `NUMBER(max integer digits + max scale)` |
//! | fixed-point + floating | `FLOAT` |
//! | `VARCHAR` + fixed-point | fixed-point, the text side read as `NUMBER(18,5)` |
//! | `VARCHAR` + floating | `FLOAT` |
//! | `VARCHAR` + `DATE`/`TIMESTAMP` | the temporal type |
//! | `DATE` + `TIMESTAMP` | the timestamp type |
//! | `TIMESTAMP_NTZ` + `TIMESTAMP_LTZ`/`_TZ` | the offset-bearing timestamp type |
//!
//! Pairs Snowflake does not coerce stay an error; the docs list e.g.
//! `BOOLEAN` → `NUMBER` as "explicit cast only".
//!
//! Every position that has to pick one type for several expressions uses this
//! rule: the `UNION` branches and `INTERSECT`/`EXCEPT` keys
//! (`set_operations`), and the result branches of `CASE`/`IFF` (`case_types`).

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Expr;

use super::num_semantics;
use super::scalars::is_text;

/// Snowflake's maximum `NUMBER` precision.
pub(crate) const MAX_PRECISION: u8 = 38;

/// The type a value read *as a number* takes when the source is not itself a
/// number: `sql-reference/data-type-conversion` states that "when implicit
/// conversion converts a non-numeric value to a numeric value, the result is a
/// value of type NUMBER(18,5)". A numeric string *constant* keeps the type of
/// the number it spells instead (`num_semantics::text_number_scale`), which is a
/// question only an expression-level rule can answer.
pub(crate) const TEXT_AS_NUMBER: DataType = DataType::Decimal128(18, 5);

/// The type a *literal* expression contributes to a position that has to pick one
/// type for several expressions: the `NUMBER` whose digits it spells.
///
/// A numeric literal is typed by its digits rather than by the width the planner
/// stored it in (`1` is `Int64` there and `NUMBER(1,0)` in Snowflake), and a
/// string *constant* that spells a number is the number it spells — the second
/// half of the rule `sql-reference/data-type-conversion` states when it says the
/// `NUMBER(18,5)` default is for "numeric string arguments that aren't
/// constants". `None` for anything that is not one, which includes a string value
/// that is not a numeric literal (`'abc'`, `' 1'`).
pub(crate) fn literal_type(expression: &Expr) -> Option<DataType> {
    let bare = match expression {
        Expr::Alias(alias) => alias.expr.as_ref(),
        other => other,
    };
    if let Expr::Literal(value, _) = bare
        && let Some((precision, scale)) = num_semantics::literal_scalar_scale(value)
    {
        return Some(DataType::Decimal128(precision, scale as i8));
    }
    let text = string_literal(expression)?;
    num_semantics::text_number_scale(text)
        .map(|(precision, scale)| DataType::Decimal128(precision, scale as i8))
}

/// The text of a string constant, for the typing rule above and for a rewrite
/// that has to write it positionally.
///
/// A projection wraps each of its expressions in an `Alias`, so the alias is
/// looked through: `SELECT '42' UNION ALL SELECT 1` offers
/// `Utf8("42") AS '42'`, not a bare literal.
pub(crate) fn string_literal(expression: &Expr) -> Option<&str> {
    let expression = match expression {
        Expr::Alias(alias) => alias.expr.as_ref(),
        other => other,
    };
    let Expr::Literal(scalar, _) = expression else {
        return None;
    };
    match scalar {
        ScalarValue::Utf8(Some(text))
        | ScalarValue::Utf8View(Some(text))
        | ScalarValue::LargeUtf8(Some(text)) => Some(text),
        _ => None,
    }
}

/// The type a column takes when its expressions produce `left` and `right`, or
/// `None` when Snowflake refuses the combination.
pub(crate) fn common_type(left: &DataType, right: &DataType) -> Option<DataType> {
    use DataType::*;
    if left == right {
        return Some(left.clone());
    }
    match (left, right) {
        (Null, other) | (other, Null) => return Some(other.clone()),
        _ => {}
    }
    if is_fixed_point(left) && is_fixed_point(right) {
        return Some(merge_fixed_point(left, right));
    }
    if is_numeric(left) && is_numeric(right) {
        // `FLOAT` wins over any fixed-point type; two float widths pick the wide one.
        return Some(Float64);
    }
    // `VARCHAR → NUMBER[(p,s)]` and `VARCHAR → FLOAT` are both coercions in the
    // documented table, so text follows the numeric branch — read as
    // `NUMBER(18,5)`, then merged the way two fixed-point branches are.
    if is_text(left) && is_fixed_point(right) {
        return Some(merge_fixed_point(right, &TEXT_AS_NUMBER));
    }
    if is_fixed_point(left) && is_text(right) {
        return Some(merge_fixed_point(left, &TEXT_AS_NUMBER));
    }
    if is_float(left) && is_text(right) {
        return Some(left.clone());
    }
    if is_text(left) && is_float(right) {
        return Some(right.clone());
    }
    // A text branch next to a temporal one is converted to the temporal type,
    // in either order: a live `CASE WHEN b THEN 'a' ELSE d END` is `DATE`, and
    // the value that is not a date fails the conversion (`100040`).
    if is_text(left) && is_temporal(right) {
        return Some(right.clone());
    }
    if is_temporal(left) && is_text(right) {
        return Some(left.clone());
    }
    match (left, right) {
        (Date32 | Date64, Timestamp(unit, tz)) | (Timestamp(unit, tz), Date32 | Date64) => {
            Some(Timestamp(*unit, tz.clone()))
        }
        (Timestamp(left_unit, left_tz), Timestamp(right_unit, right_tz)) => Some(Timestamp(
            finer_unit(*left_unit, *right_unit),
            left_tz.clone().or_else(|| right_tz.clone()),
        )),
        _ => None,
    }
}

pub(crate) fn is_numeric(data_type: &DataType) -> bool {
    is_fixed_point(data_type) || is_float(data_type)
}

fn is_fixed_point(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

fn is_temporal(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
    )
}

fn is_float(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Float16 | DataType::Float32 | DataType::Float64
    )
}

/// `NUMBER` form of a fixed-point type. Integers are `NUMBER(38,0)`, which is
/// how the engine already declares an integer column.
fn fixed_point(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Decimal128(precision, scale) => DataType::Decimal128(*precision, *scale),
        DataType::Decimal256(precision, scale) => DataType::Decimal128(
            (*precision).min(MAX_PRECISION),
            (*scale).clamp(0, MAX_PRECISION as i8),
        ),
        _ => DataType::Decimal128(MAX_PRECISION, 0),
    }
}

/// `NUMBER(p, s)` for two fixed-point branches: the wider integer part and the
/// larger scale both have to survive, capped at Snowflake's 38 digits.
fn merge_fixed_point(left: &DataType, right: &DataType) -> DataType {
    let DataType::Decimal128(left_precision, left_scale) = fixed_point(left) else {
        unreachable!("fixed_point always yields DECIMAL128");
    };
    let DataType::Decimal128(right_precision, right_scale) = fixed_point(right) else {
        unreachable!("fixed_point always yields DECIMAL128");
    };
    let integer_digits = (i32::from(left_precision) - i32::from(left_scale))
        .max(i32::from(right_precision) - i32::from(right_scale));
    let scale = left_scale.max(right_scale);
    let precision = (integer_digits + i32::from(scale)).min(i32::from(MAX_PRECISION)) as u8;
    DataType::Decimal128(precision, scale)
}

fn finer_unit(left: TimeUnit, right: TimeUnit) -> TimeUnit {
    fn rank(unit: TimeUnit) -> u8 {
        match unit {
            TimeUnit::Second => 0,
            TimeUnit::Millisecond => 1,
            TimeUnit::Microsecond => 2,
            TimeUnit::Nanosecond => 3,
        }
    }
    if rank(right) > rank(left) {
        right
    } else {
        left
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn merged(left: DataType, right: DataType) -> DataType {
        common_type(&left, &right).expect("types merge")
    }

    #[test]
    fn fixed_point_keeps_scale_and_widens_precision() {
        assert_eq!(
            merged(DataType::Decimal128(5, 2), DataType::Decimal128(10, 2)),
            DataType::Decimal128(10, 2)
        );
        assert_eq!(
            merged(DataType::Decimal128(2, 1), DataType::Decimal128(3, 2)),
            DataType::Decimal128(3, 2)
        );
        assert_eq!(
            merged(DataType::Int64, DataType::Decimal128(2, 1)),
            DataType::Decimal128(MAX_PRECISION, 1)
        );
        // Precision is capped at 38; the integer part gives way before the scale.
        assert_eq!(
            merged(DataType::Decimal128(38, 0), DataType::Decimal128(2, 1)),
            DataType::Decimal128(MAX_PRECISION, 1)
        );
    }

    #[test]
    fn null_takes_the_other_branch_type() {
        assert_eq!(merged(DataType::Null, DataType::Int64), DataType::Int64);
        assert_eq!(merged(DataType::Utf8, DataType::Null), DataType::Utf8);
    }

    #[test]
    fn text_is_read_as_number_18_5() {
        // `data-type-conversion`: a non-numeric value converted to a number is
        // `NUMBER(18,5)`, which then merges with the numeric side.
        assert_eq!(
            merged(DataType::Utf8, DataType::Decimal128(10, 2)),
            DataType::Decimal128(18, 5)
        );
        // 16 integer digits leave no room for `NUMBER(18,5)`'s five: the
        // numeric side's integer part is what grows.
        assert_eq!(
            merged(DataType::Utf8, DataType::Decimal128(20, 4)),
            DataType::Decimal128(21, 5)
        );
        // Text is read as `NUMBER(18,5)`; an integer is `NUMBER(38,0)` here, so
        // the merged type keeps that integer part and the text scale.
        assert_eq!(
            merged(DataType::Int64, DataType::Utf8),
            DataType::Decimal128(MAX_PRECISION, 5)
        );
        assert_eq!(
            merged(DataType::Decimal128(2, 1), DataType::Utf8),
            DataType::Decimal128(18, 5)
        );
        assert_eq!(merged(DataType::Utf8, DataType::Float64), DataType::Float64);
    }

    #[test]
    fn text_follows_the_temporal_branch() {
        assert_eq!(merged(DataType::Utf8, DataType::Date32), DataType::Date32);
        assert_eq!(
            merged(
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                DataType::Utf8
            ),
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
    }

    #[test]
    fn date_and_timestamp_combine() {
        assert_eq!(
            merged(
                DataType::Date32,
                DataType::Timestamp(TimeUnit::Nanosecond, None)
            ),
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
        assert_eq!(
            merged(
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            ),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
        );
    }

    #[test]
    fn non_coercible_pairs_stay_errors() {
        // `BOOLEAN → NUMBER` is "explicit cast only" in the conversion table.
        assert!(common_type(&DataType::Boolean, &DataType::Int64).is_none());
        assert!(common_type(&DataType::Binary, &DataType::Int64).is_none());
        assert!(common_type(&DataType::Date32, &DataType::Int64).is_none());
    }
}
