//! Turning `ScalarValue`s back into Arrow columns.
//!
//! Two rewrites rebuild a result from per-row scalars — the `RESAMPLE` series
//! and `MATCH_RECOGNIZE`'s running state — and both had grown the same two
//! helpers, plus a third copy of "is this one of Arrow's string layouts?" in the
//! set-operation and JSON paths. The empty-input rule is the part worth keeping
//! in one place: an empty column still has to carry its declared type, or the
//! batch it joins loses its schema.

use datafusion::arrow::array::{ArrayRef, new_empty_array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;

use crate::error::EmulatorError;

/// The value at `row` of `array`, as a `ScalarValue`.
pub(crate) fn value_at(array: &ArrayRef, row: usize) -> Result<ScalarValue, EmulatorError> {
    Ok(ScalarValue::try_from_array(array, row)?)
}

/// A column holding `values` as `data_type`.
///
/// Empty input still produces a typed array, so a batch built from it keeps the
/// schema its caller declared.
pub(crate) fn column_from_scalars(
    values: &[ScalarValue],
    data_type: &DataType,
) -> Result<ArrayRef, EmulatorError> {
    if values.is_empty() {
        return Ok(new_empty_array(data_type));
    }
    Ok(ScalarValue::iter_to_array(values.to_vec())?)
}

/// Whether `data_type` is one of Arrow's three string layouts.
pub(crate) fn is_text(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

#[cfg(test)]
mod tests {
    use super::{column_from_scalars, is_text, value_at};
    use datafusion::arrow::array::{Array, ArrayRef, Int32Array, Int64Array};
    use datafusion::arrow::datatypes::DataType;
    use datafusion::common::ScalarValue;
    use std::sync::Arc;

    #[test]
    fn a_value_is_read_at_its_row() {
        let array: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));
        assert_eq!(
            value_at(&array, 1).expect("row 1"),
            ScalarValue::Int64(Some(20))
        );
    }

    #[test]
    fn a_column_is_rebuilt_with_its_rows_in_order() {
        let values = [
            ScalarValue::Int32(Some(1)),
            ScalarValue::Int32(None),
            ScalarValue::Int32(Some(3)),
        ];
        let column = column_from_scalars(&values, &DataType::Int32).expect("column");
        let typed = column.as_any().downcast_ref::<Int32Array>().expect("int32");
        assert_eq!(typed.len(), 3);
        assert!(typed.is_null(1));
        assert_eq!(typed.value(2), 3);
    }

    #[test]
    fn an_empty_column_still_carries_its_type() {
        let column = column_from_scalars(&[], &DataType::Utf8View).expect("column");
        assert_eq!(column.len(), 0);
        assert_eq!(column.data_type(), &DataType::Utf8View);
    }

    #[test]
    fn only_the_three_string_layouts_are_text() {
        for text in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            assert!(is_text(&text), "{text:?}");
        }
        for other in [DataType::Int64, DataType::Binary, DataType::Boolean] {
            assert!(!is_text(&other), "{other:?}");
        }
    }
}
