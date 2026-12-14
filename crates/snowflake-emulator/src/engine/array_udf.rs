//! Array functions (`ARRAY_*`, `ARRAYS_*`, `BITMAP_TO_ARRAY`).
//!
//! An `ARRAY` value is canonical compact JSON text in a `Utf8` cell — the
//! representation `ARRAY_CONSTRUCT`, `SPLIT`, and `FLATTEN` already use. Every
//! function here reads that text, works on `serde_json::Value`s, and emits
//! canonical text again, so array results chain into `FLATTEN`, `ARRAY_SIZE`,
//! and the semi-structured cast functions.
//!
//! Conventions, all inherited from [`super::json_udf`]:
//!
//! * A `NULL` array argument yields `NULL`.
//! * An argument that is not an array (or not valid JSON) yields `NULL` rather
//!   than an error — the convention `ARRAY_APPEND` and `ARRAY_SIZE` follow.
//!   The documented exceptions raise: `ARRAY_FLATTEN` on a non-array element,
//!   `ARRAY_GENERATE_RANGE` with a zero step or non-integer bound,
//!   `ARRAYS_TO_OBJECT` with a non-string key or mismatched lengths, and
//!   `ARRAY_SUM` with mismatched lengths or non-numeric elements.
//! * Structured ARRAYs (`ARRAY(INTEGER)`, `MAP`) are not modelled, so
//!   `ARRAY_CONSTRUCT_STRUCTURED` builds a semi-structured array with mixed
//!   element types and `ARRAY_SUM` accepts any array of numbers.
//! * Snowflake's `undefined` has no JSON form, so an element that Snowflake
//!   stores as `undefined` (a SQL `NULL` inside `ARRAY_CONSTRUCT`) is stored as
//!   JSON `null`. Functions documented to skip *SQL NULL* elements therefore
//!   also skip JSON nulls, and `ARRAY_MIN`/`ARRAY_MAX` — which do compare JSON
//!   nulls — ignore them.

use std::cmp::Ordering;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, StringArray};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use serde_json::{Map, Value};

use crate::model::types::SnowflakeType;

use super::json_udf::{canonical_argument, emit, json_argument, json_equal, parse_argument};

static IMMUTABLE: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

/// Upper bound on the number of elements a function will materialise from an
/// argument (`ARRAY_GENERATE_RANGE`, `ARRAY_REPEAT`, `ARRAY_INSERT` padding).
///
/// Snowflake caps a single ARRAY value at 128 MB, but the cap has to apply
/// *before* the elements are built: at 32 bytes per `serde_json::Value`, a
/// larger count exhausts memory long before `emit` can reject the value — which
/// is an allocation failure (process abort), not a SQL error.
const MAX_ELEMENTS: usize = 10_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArrayFunction {
    ArrayConstruct,
    ArrayConstructCompact,
    ArrayConstructStructured,
    ArraySize,
    ArrayAppend,
    ArrayPrepend,
    ArrayCat,
    ArrayCompact,
    ArrayContains,
    ArrayDistinct,
    ArrayUnique,
    ArrayExcept,
    ArrayFlatten,
    ArrayGenerateRange,
    ArrayInsert,
    ArrayIntersection,
    ArrayMax,
    ArrayMin,
    ArrayPosition,
    ArrayRemove,
    ArrayRemoveAt,
    ArrayRepeat,
    ArrayReverse,
    ArraySlice,
    ArraySort,
    ArraysOverlap,
    ArraysToObject,
    ArraysZip,
    BitmapToArray,
}

impl ArrayFunction {
    /// Every function, in discriminant order, which is the order signatures follow.
    const ALL: [ArrayFunction; 29] = [
        Self::ArrayConstruct,
        Self::ArrayConstructCompact,
        Self::ArrayConstructStructured,
        Self::ArraySize,
        Self::ArrayAppend,
        Self::ArrayPrepend,
        Self::ArrayCat,
        Self::ArrayCompact,
        Self::ArrayContains,
        Self::ArrayDistinct,
        Self::ArrayUnique,
        Self::ArrayExcept,
        Self::ArrayFlatten,
        Self::ArrayGenerateRange,
        Self::ArrayInsert,
        Self::ArrayIntersection,
        Self::ArrayMax,
        Self::ArrayMin,
        Self::ArrayPosition,
        Self::ArrayRemove,
        Self::ArrayRemoveAt,
        Self::ArrayRepeat,
        Self::ArrayReverse,
        Self::ArraySlice,
        Self::ArraySort,
        Self::ArraysOverlap,
        Self::ArraysToObject,
        Self::ArraysZip,
        Self::BitmapToArray,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::ArrayConstruct => "array_construct",
            Self::ArrayConstructCompact => "array_construct_compact",
            Self::ArrayConstructStructured => "array_construct_structured",
            Self::ArraySize => "array_size",
            Self::ArrayAppend => "array_append",
            Self::ArrayPrepend => "array_prepend",
            Self::ArrayCat => "array_cat",
            Self::ArrayCompact => "array_compact",
            Self::ArrayContains => "array_contains",
            Self::ArrayDistinct => "array_distinct",
            Self::ArrayUnique => "array_unique",
            Self::ArrayExcept => "array_except",
            Self::ArrayFlatten => "array_flatten",
            Self::ArrayGenerateRange => "array_generate_range",
            Self::ArrayInsert => "array_insert",
            Self::ArrayIntersection => "array_intersection",
            Self::ArrayMax => "array_max",
            Self::ArrayMin => "array_min",
            Self::ArrayPosition => "array_position",
            Self::ArrayRemove => "array_remove",
            Self::ArrayRemoveAt => "array_remove_at",
            Self::ArrayRepeat => "array_repeat",
            Self::ArrayReverse => "array_reverse",
            Self::ArraySlice => "array_slice",
            Self::ArraySort => "array_sort",
            Self::ArraysOverlap => "arrays_overlap",
            Self::ArraysToObject => "arrays_to_object",
            Self::ArraysZip => "arrays_zip",
            Self::BitmapToArray => "bitmap_to_array",
        }
    }

    /// Accepted argument counts, `(min, max)`. `None` means variadic.
    fn arity(self) -> (usize, Option<usize>) {
        match self {
            Self::ArrayConstruct | Self::ArrayConstructCompact => (0, None),
            Self::ArrayConstructStructured => (1, None),
            Self::ArraySize
            | Self::ArrayCompact
            | Self::ArrayDistinct
            | Self::ArrayUnique
            | Self::ArrayMax
            | Self::ArrayMin
            | Self::ArrayReverse => (1, Some(1)),
            Self::ArrayFlatten => (1, Some(2)),
            Self::ArrayGenerateRange | Self::ArraySort => (1, Some(3)),
            // `ARRAYS_ZIP` is variadic but needs at least one array;
            // `BITMAP_TO_ARRAY` takes an optional bucket number.
            Self::ArraysZip => (1, None),
            Self::BitmapToArray => (1, Some(2)),
            Self::ArrayAppend
            | Self::ArrayPrepend
            | Self::ArrayCat
            | Self::ArrayContains
            | Self::ArrayExcept
            | Self::ArrayIntersection
            | Self::ArrayPosition
            | Self::ArrayRemove
            | Self::ArrayRemoveAt
            | Self::ArrayRepeat
            | Self::ArraysOverlap
            | Self::ArraysToObject => (2, Some(2)),
            Self::ArrayInsert | Self::ArraySlice => (3, Some(3)),
        }
    }

    fn build_signature(self) -> Signature {
        let volatility = Volatility::Immutable;
        match self.arity() {
            // `ARRAY_CONSTRUCT()` is legal and returns `[]`.
            (0, None) => Signature::one_of(
                vec![TypeSignature::Nullary, TypeSignature::VariadicAny],
                volatility,
            ),
            (min, None) => Signature::one_of(
                vec![TypeSignature::Any(min), TypeSignature::VariadicAny],
                volatility,
            ),
            (min, Some(max)) if min == max => Signature::any(min, volatility),
            // Optional trailing arguments: array_sort(a[, asc[, nulls_first]]),
            // array_generate_range(start, stop[, step]), bitmap_to_array(b[, n]).
            (min, Some(max)) => {
                Signature::one_of((min..=max).map(TypeSignature::Any).collect(), volatility)
            }
        }
    }

    /// The signature is derived from [`Self::arity`], so the accepted argument
    /// counts have exactly one source of truth.
    fn signature(self) -> &'static Signature {
        &SIGNATURES[self as usize]
    }
}

static SIGNATURES: LazyLock<Vec<Signature>> = LazyLock::new(|| {
    ArrayFunction::ALL
        .iter()
        .copied()
        .map(ArrayFunction::build_signature)
        .collect()
});

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ArrayUdf {
    pub function: ArrayFunction,
}

impl ScalarUDFImpl for ArrayUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        self.function.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function {
            ArrayFunction::ArraySize | ArrayFunction::ArrayPosition => DataType::Int64,
            ArrayFunction::ArrayContains | ArrayFunction::ArraysOverlap => DataType::Boolean,
            _ => DataType::Utf8,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let flatten_depth = if self.function == ArrayFunction::ArrayFlatten && args.args.len() > 1 {
            Some(constant_depth(&args.args[1])?)
        } else {
            None
        };
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let length = args.number_rows;
        let (min, max) = self.function.arity();
        if arrays.len() < min || max.is_some_and(|max| arrays.len() > max) {
            return Err(DataFusionError::Execution(format!(
                "{} takes {} argument(s), got {}",
                self.function.name(),
                match max {
                    Some(max) if max == min => min.to_string(),
                    Some(max) => format!("{min} to {max}"),
                    None => format!("at least {min}"),
                },
                arrays.len()
            )));
        }
        match self.function {
            ArrayFunction::BitmapToArray => {
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(bitmap_to_array_row(&arrays, row)?);
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
            ArrayFunction::ArraySize | ArrayFunction::ArrayPosition => {
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(self.function.int_row(&arrays, row)?);
                }
                Ok(ColumnarValue::Array(Arc::new(Int64Array::from(output))))
            }
            ArrayFunction::ArrayContains | ArrayFunction::ArraysOverlap => {
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(self.function.bool_row(&arrays, row)?);
                }
                Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(output))))
            }
            _ => {
                let mut output = Vec::with_capacity(length);
                for row in 0..length {
                    output.push(self.function.text_row(&arrays, row, flatten_depth)?);
                }
                Ok(ColumnarValue::Array(Arc::new(StringArray::from(output))))
            }
        }
    }
}

impl ArrayFunction {
    /// `ARRAY_SIZE`, `ARRAY_POSITION`.
    fn int_row(self, arrays: &[ArrayRef], row: usize) -> Result<Option<i64>> {
        Ok(match self {
            Self::ArraySize => array_items(&arrays[0], row).map(|items| items.len() as i64),
            Self::ArrayPosition => {
                let Some(items) = array_items(&arrays[1], row) else {
                    return Ok(None);
                };
                // Read the search value once: doing it inside the closure
                // re-parsed the same cell for every element.
                let value = element_value(&arrays[0], row);
                // A NULL search value finds the first JSON null, mirroring
                // Snowflake's "position of the first NULL".
                items
                    .iter()
                    .position(|item| match &value {
                        Some(value) => json_equal(item, value),
                        None => item.is_null(),
                    })
                    .map(|index| index as i64)
            }
            _ => unreachable!("{self:?} does not return an integer"),
        })
    }

    /// `ARRAY_CONTAINS`, `ARRAYS_OVERLAP`.
    fn bool_row(self, arrays: &[ArrayRef], row: usize) -> Result<Option<bool>> {
        Ok(match self {
            Self::ArrayContains => {
                let Some(items) = array_items(&arrays[1], row) else {
                    return Ok(None);
                };
                match element_value(&arrays[0], row) {
                    // A NULL search value matches a NULL element, and is
                    // otherwise NULL rather than FALSE.
                    None => items.iter().any(Value::is_null).then_some(true),
                    Some(value) => Some(items.iter().any(|item| json_equal(item, &value))),
                }
            }
            Self::ArraysOverlap => {
                let (Some(left), Some(right)) =
                    (array_items(&arrays[0], row), array_items(&arrays[1], row))
                else {
                    return Ok(None);
                };
                Some(
                    left.iter()
                        .any(|item| right.iter().any(|other| json_equal(item, other))),
                )
            }
            _ => unreachable!("{self:?} does not return a boolean"),
        })
    }

    /// Functions whose row value is canonical JSON text.
    fn text_row(
        self,
        arrays: &[ArrayRef],
        row: usize,
        flatten_depth: Option<usize>,
    ) -> Result<Option<String>> {
        Ok(match self {
            Self::ArrayConstruct | Self::ArrayConstructStructured => {
                Some(emit(&Value::Array(construct(arrays, row, false)))?)
            }
            Self::ArrayConstructCompact => Some(emit(&Value::Array(construct(arrays, row, true)))?),
            Self::ArrayAppend => {
                let Some(mut items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                items.push(element(&arrays[1], row));
                Some(emit(&Value::Array(items))?)
            }
            Self::ArrayPrepend => {
                let Some(mut items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                items.insert(0, element(&arrays[1], row));
                Some(emit(&Value::Array(items))?)
            }
            Self::ArrayCat => {
                let (Some(mut left), Some(right)) =
                    (array_items(&arrays[0], row), array_items(&arrays[1], row))
                else {
                    return Ok(None);
                };
                left.extend(right);
                Some(emit(&Value::Array(left))?)
            }
            Self::ArrayCompact => {
                let Some(items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                Some(emit(&Value::Array(
                    items.into_iter().filter(|item| !item.is_null()).collect(),
                ))?)
            }
            Self::ArrayDistinct | Self::ArrayUnique => {
                let Some(items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                Some(emit(&Value::Array(distinct(items)))?)
            }
            Self::ArrayExcept => {
                let (Some(left), Some(right)) =
                    (array_items(&arrays[0], row), array_items(&arrays[1], row))
                else {
                    return Ok(None);
                };
                Some(emit(&Value::Array(except(left, &right)))?)
            }
            Self::ArrayIntersection => {
                let (Some(left), Some(right)) =
                    (array_items(&arrays[0], row), array_items(&arrays[1], row))
                else {
                    return Ok(None);
                };
                Some(emit(&Value::Array(intersection(left, &right)))?)
            }
            Self::ArrayFlatten => {
                let Some(items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                match flatten_depth {
                    None => {
                        // The documented one-argument form: one level, a NULL element yields
                        // NULL, and a non-ARRAY element is an error.
                        let mut flattened = Vec::new();
                        for item in items {
                            match item {
                                Value::Array(inner) => flattened.extend(inner),
                                // Snowflake returns NULL when an element is NULL.
                                Value::Null => return Ok(None),
                                other => return Err(flatten_element_error(&other)),
                            }
                        }
                        Some(emit(&Value::Array(flattened))?)
                    }
                    Some(levels) => {
                        let Some(flattened) = flatten_legacy(items, levels)? else {
                            return Ok(None);
                        };
                        Some(emit(&Value::Array(flattened))?)
                    }
                }
            }
            Self::ArrayGenerateRange => {
                let Some(start) = int_argument(&arrays[0], row)? else {
                    return Ok(None);
                };
                let Some(stop) = int_argument(&arrays[1], row)? else {
                    return Ok(None);
                };
                let step = match arrays.get(2) {
                    Some(array) => match int_argument(array, row)? {
                        Some(step) => step,
                        None => return Ok(None),
                    },
                    None => 1,
                };
                Some(emit(&Value::Array(generate_range(start, stop, step)?))?)
            }
            Self::ArrayInsert => {
                let Some(items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                let Some(position) = int_argument(&arrays[1], row)? else {
                    return Ok(None);
                };
                Some(emit(&Value::Array(insert(
                    items,
                    position,
                    element(&arrays[2], row),
                )?))?)
            }
            Self::ArrayMax | Self::ArrayMin => {
                let Some(items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                let want_greater = self == Self::ArrayMax;
                let mut best: Option<Value> = None;
                for item in items {
                    // SQL NULL elements are skipped; JSON nulls are stored as
                    // the same value (see the module notes).
                    if item.is_null() {
                        continue;
                    }
                    best = Some(match best {
                        None => item,
                        Some(current) => {
                            let ordering = compare_values(&item, &current);
                            let replace = if want_greater {
                                ordering == Ordering::Greater
                            } else {
                                ordering == Ordering::Less
                            };
                            if replace { item } else { current }
                        }
                    });
                }
                best.map(|value| emit(&value)).transpose()?
            }
            Self::ArrayRemove => {
                let Some(items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                // Unlike ARRAY_CONTAINS, a NULL value returns NULL rather than
                // removing the NULL elements.
                let Some(value) = element_value(&arrays[1], row) else {
                    return Ok(None);
                };
                Some(emit(&Value::Array(
                    items
                        .into_iter()
                        .filter(|item| !json_equal(item, &value))
                        .collect(),
                ))?)
            }
            Self::ArrayRemoveAt => {
                let Some(mut items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                let Some(position) = int_argument(&arrays[1], row)? else {
                    return Ok(None);
                };
                if let Some(index) = normalize_position(position, items.len()) {
                    items.remove(index);
                }
                Some(emit(&Value::Array(items))?)
            }
            Self::ArrayRepeat => {
                let Some(count) = int_argument(&arrays[1], row)? else {
                    return Ok(None);
                };
                // `count` is user input: bound it before allocating, otherwise a
                // large value aborts the process instead of raising a SQL error.
                let count = usize::try_from(count).unwrap_or(0);
                if count >= MAX_ELEMENTS {
                    return Err(DataFusionError::Execution(format!(
                        "ARRAY_REPEAT would produce {count} elements; the emulator caps array \
                         results at {MAX_ELEMENTS}"
                    )));
                }
                let value = element(&arrays[0], row);
                Some(emit(&Value::Array(vec![value; count]))?)
            }
            Self::ArrayReverse => {
                let Some(mut items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                items.reverse();
                Some(emit(&Value::Array(items))?)
            }
            Self::ArraySlice => {
                let Some(items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                let (Some(from), Some(to)) = (
                    int_argument(&arrays[1], row)?,
                    int_argument(&arrays[2], row)?,
                ) else {
                    return Ok(None);
                };
                Some(emit(&Value::Array(slice(items, from, to)))?)
            }
            Self::ArraySort => {
                let Some(items) = array_items(&arrays[0], row) else {
                    return Ok(None);
                };
                let ascending = match arrays.get(1) {
                    Some(array) => bool_argument(array, row)?.unwrap_or(true),
                    None => true,
                };
                let nulls_first = match arrays.get(2) {
                    Some(array) => bool_argument(array, row)?.unwrap_or(!ascending),
                    None => !ascending,
                };
                Some(emit(&Value::Array(sort(items, ascending, nulls_first)))?)
            }
            Self::ArraysToObject => {
                let (Some(keys), Some(values)) =
                    (array_items(&arrays[0], row), array_items(&arrays[1], row))
                else {
                    return Ok(None);
                };
                Some(emit(&Value::Object(arrays_to_object(keys, values)?))?)
            }
            Self::ArraysZip => {
                let mut inputs = Vec::with_capacity(arrays.len());
                for array in arrays {
                    let Some(items) = array_items(array, row) else {
                        return Ok(None);
                    };
                    inputs.push(items);
                }
                Some(emit(&Value::Array(arrays_zip(inputs)))?)
            }
            Self::ArraySize
            | Self::ArrayPosition
            | Self::ArrayContains
            | Self::ArraysOverlap
            | Self::BitmapToArray => {
                unreachable!("{self:?} is not a text-returning function")
            }
        })
    }
}

/// `BITMAP_TO_ARRAY(<bitmap>[, <bucket_number>])`: the set bits as absolute
/// positions (`functions/bitmap_to_array`). The bucket defaults to 1, and the doc
/// example turns bucket 2's bit 0 into the value 32769.
fn bitmap_to_array_row(arrays: &[ArrayRef], row: usize) -> Result<Option<String>> {
    use crate::engine::bitmap::{absolute_position, bitmap_bytes, decode_positions, integer_at};

    let Some(array) = arrays.first() else {
        return Ok(None);
    };
    let Some(bytes) = bitmap_bytes(array, row)? else {
        return Ok(None);
    };
    let bucket = match arrays.get(1) {
        Some(array) => match integer_at(array, row)? {
            Some(value) => value,
            None => return Ok(None),
        },
        None => 1,
    };
    let values = decode_positions(&bytes)?
        .iter()
        .map(|position| serde_json::Value::from(absolute_position(bucket, *position as i128)))
        .collect::<Vec<_>>();
    Ok(Some(crate::model::json::canonical(
        &serde_json::Value::Array(values),
    )))
}

/// One `ARRAY_CONSTRUCT` row. SQL NULL arguments become JSON null because JSON
/// has no `undefined` (`compact` drops them instead, per
/// `ARRAY_CONSTRUCT_COMPACT`).
fn construct(arrays: &[ArrayRef], row: usize, compact: bool) -> Vec<Value> {
    let mut items = Vec::with_capacity(arrays.len());
    for array in arrays {
        match element_value(array, row) {
            Some(value) => items.push(value),
            None if compact => {}
            None => items.push(Value::Null),
        }
    }
    items
}

/// An element argument: `ARRAY_APPEND`/`ARRAY_INSERT`/… store a SQL NULL element
/// as JSON null (Snowflake's `undefined`).
fn element(array: &ArrayRef, row: usize) -> Value {
    element_value(array, row).unwrap_or(Value::Null)
}

/// Read an element argument as a JSON value: [`canonical_argument`] is the rule
/// both the array and object functions use for arguments the rewrite wrapped in
/// `to_variant`.
fn element_value(array: &ArrayRef, row: usize) -> Option<Value> {
    canonical_argument(array, row)
}

/// The legacy `ARRAY_FLATTEN(arr, depth)` depth: a constant integer between 1
/// and 10. A column or computed expression is refused instead of being read
/// per row, and the bound is not clamped.
fn constant_depth(argument: &ColumnarValue) -> Result<usize> {
    let message = "ARRAY_FLATTEN depth must be a constant between 1 and 10".to_string();
    let ColumnarValue::Scalar(scalar) = argument else {
        return Err(DataFusionError::Execution(message));
    };
    let array = scalar.to_array_of_size(1)?;
    let Ok(Some(depth)) = int_argument(&array, 0) else {
        return Err(DataFusionError::Execution(message));
    };
    if !(1..=10).contains(&depth) {
        return Err(DataFusionError::Execution(format!(
            "ARRAY_FLATTEN depth must be between 1 and 10, got {depth}"
        )));
    }
    Ok(depth as usize)
}

/// `ARRAY_FLATTEN(arr, depth)` removes up to `levels` levels and stops when the
/// elements are no longer arrays; a NULL array or element yields NULL, as the
/// documented one-argument form does. The depth has already been validated by
/// [`constant_depth`].
fn flatten_legacy(mut items: Vec<Value>, levels: usize) -> Result<Option<Vec<Value>>> {
    for _ in 0..levels {
        if items.iter().any(Value::is_null) {
            return Ok(None);
        }
        if !items.iter().all(Value::is_array) {
            break;
        }
        items = items
            .into_iter()
            .flat_map(|item| match item {
                Value::Array(inner) => inner,
                _ => Vec::new(),
            })
            .collect();
    }
    Ok(Some(items))
}

fn flatten_element_error(value: &Value) -> DataFusionError {
    DataFusionError::Execution(format!(
        "ARRAY_FLATTEN requires an ARRAY of ARRAYs; found an element of type {}",
        crate::model::json::type_name(value)
    ))
}

/// Parse one array argument. Non-arrays, invalid JSON, and SQL NULL all yield
/// `None`, which the callers turn into a NULL result.
fn array_items(array: &ArrayRef, row: usize) -> Option<Vec<Value>> {
    match parse_argument(array, row) {
        Some(Value::Array(items)) => Some(items),
        _ => None,
    }
}

fn int_argument(array: &ArrayRef, row: usize) -> Result<Option<i64>> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Ok(None);
    }
    let text = datafusion::arrow::util::display::array_value_to_string(array, row)
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    match text.trim().parse::<i64>() {
        Ok(value) => Ok(Some(value)),
        Err(_) => Err(DataFusionError::Execution(format!(
            "expected an INTEGER argument, got '{text}'"
        ))),
    }
}

fn bool_argument(array: &ArrayRef, row: usize) -> Result<Option<bool>> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Ok(None);
    }
    if let Some(values) = array.as_any().downcast_ref::<BooleanArray>() {
        return Ok(Some(values.value(row)));
    }
    let text = datafusion::arrow::util::display::array_value_to_string(array, row)
        .map_err(|error| DataFusionError::Execution(error.to_string()))?;
    match text.trim().to_ascii_uppercase().as_str() {
        "TRUE" | "1" => Ok(Some(true)),
        "FALSE" | "0" => Ok(Some(false)),
        _ => Err(DataFusionError::Execution(format!(
            "expected a BOOLEAN argument, got '{text}'"
        ))),
    }
}

/// Remove duplicates, keeping the first occurrence. JSON null counts as a value
/// (Snowflake: "NULL is not a duplicate of any other value X besides NULL").
fn distinct(items: Vec<Value>) -> Vec<Value> {
    let mut bag = JsonBag::default();
    for item in items {
        bag.increment(item);
    }
    bag.into_values()
}

/// Multiset difference: each copy in `exclude` removes one copy from `source`.
fn except(source: Vec<Value>, exclude: &[Value]) -> Vec<Value> {
    let mut remaining = JsonBag::default();
    for item in exclude {
        remaining.increment(item.clone());
    }
    let mut output = Vec::with_capacity(source.len());
    for item in source {
        if !remaining.take_one(&item) {
            output.push(item);
        }
    }
    output
}

/// Multiset intersection: a value appears `min(count lhs, count rhs)` times.
fn intersection(left: Vec<Value>, right: &[Value]) -> Vec<Value> {
    let mut remaining = JsonBag::default();
    for item in right {
        remaining.increment(item.clone());
    }
    let mut output = Vec::with_capacity(left.len());
    for item in left {
        if remaining.take_one(&item) {
            output.push(item);
        }
    }
    output
}

/// A multiset of JSON values with a bucket index, so the set operations are
/// linear in the array length instead of comparing every pair.
///
/// The bucket key must agree with [`json_equal`]: a value that compares equal has
/// to land in the same bucket, or a match would be missed. Numbers therefore use
/// a normalised key (`5`, `5.0` and `1e2` agree), and containers are keyed by
/// canonical text of their *normalised* contents so that `[1]` and `[1.0]` share
/// a bucket. Candidates are still re-checked with `json_equal`, so a bucket can
/// hold unequal values without producing a wrong answer.
#[derive(Debug, Default)]
struct JsonBag {
    /// Distinct values in first-seen order, with their multiplicities.
    entries: Vec<(Value, u64)>,
    buckets: std::collections::HashMap<String, Vec<usize>>,
}

impl JsonBag {
    fn find(&self, value: &Value) -> Option<usize> {
        self.buckets
            .get(&json_key(value))?
            .iter()
            .copied()
            .find(|index| json_equal(&self.entries[*index].0, value))
    }

    /// Add one copy, creating the entry if needed.
    fn increment(&mut self, value: Value) {
        match self.find(&value) {
            Some(index) => self.entries[index].1 += 1,
            None => self.insert(value, 1),
        }
    }

    /// Keep the larger of the current and the given multiplicity
    /// (`ARRAY_UNION_AGG`'s multiset union).
    fn raise(&mut self, value: Value, count: u64) {
        match self.find(&value) {
            Some(index) => self.entries[index].1 = self.entries[index].1.max(count),
            None => self.insert(value, count),
        }
    }

    /// Remove one copy if present; `true` when a copy was removed.
    fn take_one(&mut self, value: &Value) -> bool {
        // Emptied entries stay in `entries` so the bucket indices remain valid,
        // so a match with no copies left is not a hit.
        match self.find(value).filter(|index| self.entries[*index].1 > 0) {
            Some(index) => {
                self.entries[index].1 -= 1;
                true
            }
            None => false,
        }
    }

    fn insert(&mut self, value: Value, count: u64) {
        let key = json_key(&value);
        self.buckets
            .entry(key)
            .or_default()
            .push(self.entries.len());
        self.entries.push((value, count));
    }

    /// Distinct values in first-seen order, with `count` copies each.
    fn repeated_values(&self) -> Vec<Value> {
        self.entries
            .iter()
            .flat_map(|(value, count)| std::iter::repeat_n(value.clone(), *count as usize))
            .collect()
    }

    fn into_values(self) -> Vec<Value> {
        self.entries.into_iter().map(|(value, _)| value).collect()
    }
}

/// The bucket key for a value: canonical JSON with every number normalised the
/// way [`crate::engine::json_udf::json_equal`] compares them.
fn json_key(value: &Value) -> String {
    crate::model::json::canonical(&normalise_numbers(value))
}

fn normalise_numbers(value: &Value) -> Value {
    match value {
        Value::Number(number) => {
            let text = number.to_string();
            if let Ok(integer) = text.parse::<i128>() {
                return Value::Number(integer.into());
            }
            match text.parse::<f64>() {
                // `5.0`, `5.00` and `1e2` compare equal to an integer. The cast
                // saturates, so values outside the `i128` range share a bucket
                // and are told apart by `json_equal` afterwards.
                Ok(float) if float.fract() == 0.0 && float.is_finite() => {
                    Value::Number((float as i128).into())
                }
                Ok(float) => serde_json::Number::from_f64(float)
                    .map(Value::Number)
                    .unwrap_or(Value::String(text)),
                Err(_) => Value::String(text),
            }
        }
        Value::Array(items) => Value::Array(items.iter().map(normalise_numbers).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| (key.clone(), normalise_numbers(value)))
                .collect(),
        ),
        other => other.clone(),
    }
}

fn generate_range(start: i64, stop: i64, step: i64) -> Result<Vec<Value>> {
    if step == 0 {
        return Err(DataFusionError::Execution(
            "ARRAY_GENERATE_RANGE step cannot be 0".to_string(),
        ));
    }
    // The span of the whole `i64` range does not fit in an `i64`, and
    // `i64::MIN / -1` overflows: both the count and the values are computed in
    // `i128` and converted back only once a value is known to be in range.
    let span = i128::from(stop) - i128::from(start);
    let step = i128::from(step);
    let count = if (step > 0 && span <= 0) || (step < 0 && span >= 0) {
        0
    } else {
        // Number of steps that land strictly on the `start` side of `stop`.
        span / step + i128::from(span % step != 0)
    };
    // `count` is non-negative here, so the cast cannot truncate.
    let count = usize::try_from(count).unwrap_or(usize::MAX);
    if count >= MAX_ELEMENTS {
        return Err(DataFusionError::Execution(format!(
            "ARRAY_GENERATE_RANGE would produce {count} elements; the emulator caps array \
             results at {MAX_ELEMENTS}"
        )));
    }
    let mut items = Vec::with_capacity(count);
    let mut value = i128::from(start);
    for _ in 0..count {
        // Every value lies strictly between `start` and `stop`, so it is a
        // valid `i64`; the conversion makes that explicit instead of wrapping.
        let number = i64::try_from(value).map_err(|_| {
            DataFusionError::Execution(
                "ARRAY_GENERATE_RANGE generated a value outside the INTEGER range".to_string(),
            )
        })?;
        items.push(Value::Number(number.into()));
        value += step;
    }
    Ok(items)
}

/// Insert at a zero-based position, negative counted from the back. A position
/// past the end pads with JSON nulls (Snowflake pads with `undefined`).
///
/// The position comes straight from the query, so the padded length is bounded
/// by [`MAX_ELEMENTS`] *before* any element is pushed: `ARRAY_INSERT([], 2^63-1,
/// x)` must raise, not exhaust memory.
fn insert(mut items: Vec<Value>, position: i64, value: Value) -> Result<Vec<Value>> {
    let index = if position < 0 {
        (items.len() as i64 + position).max(0)
    } else {
        position
    };
    let index = usize::try_from(index).map_err(|_| {
        DataFusionError::Execution(format!("ARRAY_INSERT position {position} is out of range"))
    })?;
    if index >= MAX_ELEMENTS {
        return Err(DataFusionError::Execution(format!(
            "ARRAY_INSERT would pad to {index} elements; the emulator caps array results at \
             {MAX_ELEMENTS}"
        )));
    }
    while items.len() < index {
        items.push(Value::Null);
    }
    items.insert(index, value);
    Ok(items)
}

/// Zero-based index of an element, negative counted from the back; `None` when
/// the position falls outside the array.
fn normalize_position(position: i64, length: usize) -> Option<usize> {
    let index = if position < 0 {
        length as i64 + position
    } else {
        position
    };
    usize::try_from(index).ok().filter(|index| *index < length)
}

/// Python-style slice: `to` is exclusive and negative indexes count from the
/// back.
fn slice(items: Vec<Value>, from: i64, to: i64) -> Vec<Value> {
    let length = items.len() as i64;
    let bound = |index: i64| {
        let index = if index < 0 { length + index } else { index };
        index.clamp(0, length) as usize
    };
    let (from, to) = (bound(from), bound(to));
    if from >= to {
        return Vec::new();
    }
    items.into_iter().skip(from).take(to - from).collect()
}

/// `ARRAY_SORT`: `nulls_first` places JSON nulls at the front (see the module
/// notes on SQL NULL versus JSON null).
fn sort(items: Vec<Value>, ascending: bool, nulls_first: bool) -> Vec<Value> {
    let (mut nulls, mut values): (Vec<Value>, Vec<Value>) =
        items.into_iter().partition(Value::is_null);
    values.sort_by(compare_values);
    if !ascending {
        values.reverse();
    }
    if nulls_first {
        nulls.append(&mut values);
        nulls
    } else {
        values.append(&mut nulls);
        values
    }
}

fn arrays_to_object(keys: Vec<Value>, values: Vec<Value>) -> Result<Map<String, Value>> {
    if keys.len() != values.len() {
        return Err(DataFusionError::Execution(format!(
            "Key array and value array had unequal lengths in ARRAYS_TO_OBJECT ({} keys, {} values)",
            keys.len(),
            values.len()
        )));
    }
    let mut map = Map::new();
    for (key, value) in keys.into_iter().zip(values) {
        match key {
            // A NULL key drops the pair entirely.
            Value::Null => continue,
            Value::String(key) => {
                map.insert(key, value);
            }
            other => {
                return Err(DataFusionError::Execution(format!(
                    "Key supplied for ARRAYS_TO_OBJECT does not have string type ({})",
                    crate::model::json::type_name(&other)
                )));
            }
        }
    }
    Ok(map)
}

/// `ARRAYS_ZIP`: one object per index, keys `$1`…`$n`, JSON null where a shorter
/// input array has no element.
fn arrays_zip(inputs: Vec<Vec<Value>>) -> Vec<Value> {
    let length = inputs.iter().map(Vec::len).max().unwrap_or(0);
    (0..length)
        .map(|index| {
            let mut map = Map::new();
            for (position, items) in inputs.iter().enumerate() {
                let value = items.get(index).cloned().unwrap_or(Value::Null);
                map.insert(format!("${}", position + 1), value);
            }
            Value::Object(map)
        })
        .collect()
}

/// Which arguments of a semi-structured function are *values* rather than SQL
/// scalars. [`super::json_rewrite`] wraps those in `to_variant` so the function
/// receives canonical JSON and can tell `'5'` (a string) from `5`.
pub enum ElementArgs {
    /// Every argument, as in the `ARRAY_CONSTRUCT` family.
    All,
    /// Zero-based positions, in no particular order.
    Positions(&'static [usize]),
}

pub fn element_args(name: &str) -> Option<ElementArgs> {
    Some(match name.to_ascii_lowercase().as_str() {
        "array_construct" | "array_construct_compact" | "array_construct_structured" => {
            ElementArgs::All
        }
        // ARRAY_CONTAINS(<value>, <array>), ARRAY_POSITION(<value>, <array>)
        "array_contains" | "array_position" => ElementArgs::Positions(&[0]),
        // ARRAY_APPEND(<array>, <element>), ARRAY_PREPEND(<array>, <element>),
        // ARRAY_REMOVE(<array>, <value>)
        "array_append" | "array_prepend" | "array_remove" => ElementArgs::Positions(&[1]),
        // ARRAY_INSERT(<array>, <pos>, <element>)
        "array_insert" => ElementArgs::Positions(&[2]),
        // ARRAY_REPEAT(<element>, <count>)
        "array_repeat" => ElementArgs::Positions(&[0]),
        // OBJECT_AGG(<key>, <value>): both halves of the pair are values, like
        // OBJECT_CONSTRUCT's.
        "object_agg" => ElementArgs::All,
        // OBJECT_CONSTRUCT(<key>, <value>, …) and its _KEEP_NULL variant: both
        // halves of the pair are values. A key has to be wrapped as well,
        // otherwise a VARCHAR key that spells JSON (`'null'`) is read as that
        // JSON value instead of as the key.
        "object_construct" | "object_construct_keep_null" => ElementArgs::All,
        // OBJECT_INSERT(<object>, <key>, <value>[, <updateFlag>])
        "object_insert" => ElementArgs::Positions(&[1, 2]),
        // The `AS_*` casts and `CHECK_JSON` take a *value*: wrapping a SQL
        // argument keeps a VARCHAR that spells JSON a string, so
        // `AS_OBJECT('{"a":1}')` is NULL and `CHECK_JSON('{"a":}')` reports
        // the error inside the string.
        "as_object" | "as_array" | "as_varchar" | "as_char" | "as_boolean" | "as_integer"
        | "as_double" | "as_real" | "as_date" | "as_time" | "as_timestamp_ntz"
        | "as_timestamp_ltz" | "as_timestamp_tz" | "as_binary" | "check_json" => ElementArgs::All,
        _ => return None,
    })
}

pub fn udfs() -> Vec<ScalarUDF> {
    ArrayFunction::ALL
        .iter()
        .copied()
        .map(|function| ScalarUDF::new_from_impl(ArrayUdf { function }))
        .collect()
}

/// The Snowflake shape an array function's result has, used for result-column
/// type provenance (`ARRAY`/`BOOLEAN`/`INTEGER` rather than Arrow's shape).
pub fn function_type(name: &str) -> Option<SnowflakeType> {
    Some(match name.to_ascii_lowercase().as_str() {
        "array_construct"
        | "array_construct_compact"
        | "array_construct_structured"
        | "array_append"
        | "array_prepend"
        | "array_cat"
        | "array_compact"
        | "array_distinct"
        | "array_unique"
        | "array_except"
        | "array_flatten"
        | "array_generate_range"
        | "array_insert"
        | "array_intersection"
        | "array_remove"
        | "array_remove_at"
        | "array_repeat"
        | "array_reverse"
        | "array_slice"
        | "array_sort"
        | "arrays_zip"
        | "bitmap_to_array" => SnowflakeType::Array,
        "arrays_to_object" => SnowflakeType::Object,
        "array_contains" | "arrays_overlap" => SnowflakeType::Boolean,
        "array_position" | "array_size" => SnowflakeType::Integer,
        "array_max" | "array_min" => SnowflakeType::Variant,
        _ => return None,
    })
}

// ---------------------------------------------------------------------------
// Aggregates
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(
    clippy::enum_variant_names,
    reason = "the variants are named for the Snowflake aggregates they implement"
)]
pub enum ArrayAggregate {
    ArrayAgg,
    ArrayUniqueAgg,
    ArrayUnionAgg,
    ArraySum,
}

impl ArrayAggregate {
    const ALL: [ArrayAggregate; 4] = [
        Self::ArrayAgg,
        Self::ArrayUniqueAgg,
        Self::ArrayUnionAgg,
        Self::ArraySum,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::ArrayAgg => "array_agg",
            Self::ArrayUniqueAgg => "array_unique_agg",
            Self::ArrayUnionAgg => "array_union_agg",
            Self::ArraySum => "array_sum",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ArrayUdaf {
    pub function: ArrayAggregate,
}

impl AggregateUDFImpl for ArrayUdaf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &IMMUTABLE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    /// A sliding frame that is empty for a row reaches DataFusion's
    /// `default_value` instead of `evaluate`; the array aggregates answer the
    /// empty array there (live: `ARRAY_AGG` over an empty frame is `[]`), except
    /// `ARRAY_SUM`, whose empty state is NULL.
    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        match self.function {
            ArrayAggregate::ArraySum => ScalarValue::try_from(data_type),
            _ => Ok(ScalarValue::Utf8(Some("[]".to_string()))),
        }
    }

    /// `ARRAY_AGG` is the only one Snowflake lets you order:
    /// `ARRAY_AGG(x) WITHIN GROUP (ORDER BY y)`. Opting in makes DataFusion
    /// prepend the ordering expression to the argument list and report it
    /// through [`AccumulatorArgs::order_bys`]; the accumulator sorts the pairs
    /// itself, so it does not need DataFusion to pre-sort the input.
    fn supports_within_group_clause(&self) -> bool {
        self.function == ArrayAggregate::ArrayAgg
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "array"),
            DataType::Utf8,
            true,
        ))])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        // The planner permits at most one ordering expression.
        let sort = match args.order_bys {
            [] => None,
            [ordering, ..] => Some(ordering.options),
        };
        let sort = if self.function == ArrayAggregate::ArrayAgg {
            sort
        } else {
            None
        };
        Ok(Box::new(ArrayAccumulator {
            function: self.function,
            distinct: args.is_distinct,
            sort,
            pairs: Vec::new(),
            counts: JsonBag::default(),
            sums: None,
            touched: Vec::new(),
        }))
    }
}

pub fn udafs() -> Vec<AggregateUDF> {
    ArrayAggregate::ALL
        .iter()
        .copied()
        .map(|function| AggregateUDF::new_from_impl(ArrayUdaf { function }))
        .collect()
}

/// The Snowflake shape an array aggregate returns.
pub fn aggregate_type(name: &str) -> Option<SnowflakeType> {
    ArrayAggregate::ALL
        .iter()
        .find(|aggregate| aggregate.name() == name.to_ascii_lowercase())
        .map(|_| SnowflakeType::Array)
}

#[derive(Debug)]
struct ArrayAccumulator {
    function: ArrayAggregate,
    /// `ARRAY_AGG(DISTINCT …)`; DataFusion deduplicates the input, but a merged
    /// multi-partition state can introduce the same value twice.
    distinct: bool,
    /// Ordered `ARRAY_AGG`: the sort direction and null placement.
    sort: Option<SortOptions>,
    /// `ARRAY_AGG` values, as `(sort key, value)`. Unordered calls store a JSON
    /// null key.
    pairs: Vec<(Value, Value)>,
    /// `ARRAY_UNION_AGG`: distinct value and the largest number of copies seen
    /// in one input array (Snowflake's multiset semantics).
    counts: JsonBag,
    /// `ARRAY_SUM`: the running element-wise sum.
    sums: Option<Vec<f64>>,
    /// `ARRAY_SUM`: positions that have seen at least one non-NULL value.
    touched: Vec<bool>,
}

impl ArrayAccumulator {
    /// The value column: the ordering expression is prepended as argument 0
    /// when `WITHIN GROUP`/`ORDER BY` is present.
    fn value_index(&self) -> usize {
        usize::from(self.sort.is_some())
    }

    fn push_value(&mut self, value: &Value, key: Value) {
        match self.function {
            ArrayAggregate::ArrayAgg => self.pairs.push((key, value.clone())),
            ArrayAggregate::ArrayUniqueAgg => self.pairs.push((Value::Null, value.clone())),
            ArrayAggregate::ArrayUnionAgg => {
                // One input array per row: count how often each of its elements
                // appears (ignoring NULL elements) and keep the largest count,
                // which is Snowflake's multiset semantics.
                let Value::Array(items) = value else {
                    return;
                };
                let mut occurrences = JsonBag::default();
                for item in items.iter().filter(|item| !item.is_null()) {
                    occurrences.increment(item.clone());
                }
                self.union_max(occurrences);
            }
            ArrayAggregate::ArraySum => {}
        }
    }

    fn union_max(&mut self, occurrences: JsonBag) {
        for (value, count) in occurrences.entries {
            self.counts.raise(value, count);
        }
    }

    fn add_sum(&mut self, items: &[Value]) -> Result<()> {
        // An empty array contributes nothing. It must not pin the expected
        // length either: a partition that only saw NULL arrays serialises an
        // empty state, and treating that as a zero-length array reported
        // "mismatched lengths" for a perfectly valid `ARRAY_SUM`.
        if items.is_empty() {
            return Ok(());
        }
        if let Some(sums) = &self.sums
            && sums.len() != items.len()
        {
            return Err(DataFusionError::Execution(format!(
                "Input to ARRAY_SUM has mismatched lengths: expected {} but got {}",
                sums.len(),
                items.len()
            )));
        }
        if self.sums.is_none() {
            self.sums = Some(vec![0.0; items.len()]);
            self.touched = vec![false; items.len()];
        }
        let sums = self.sums.as_mut().expect("initialised above");
        for (index, item) in items.iter().enumerate() {
            match item {
                Value::Null => {}
                Value::Number(number) => {
                    let Some(value) = number.as_f64() else {
                        return Err(DataFusionError::Execution(format!(
                            "ARRAY_SUM cannot represent the number {number}"
                        )));
                    };
                    sums[index] += value;
                    self.touched[index] = true;
                }
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "ARRAY_SUM requires numeric elements, got {}",
                        crate::model::json::type_name(other)
                    )));
                }
            }
        }
        Ok(())
    }

    /// Serialised intermediate state: a JSON array of values, or of
    /// `[key, value]` pairs for an ordered `ARRAY_AGG`.
    fn state_text(&self) -> String {
        let array = match self.function {
            ArrayAggregate::ArrayAgg if self.sort.is_some() => Value::Array(
                self.pairs
                    .iter()
                    .map(|(key, value)| Value::Array(vec![key.clone(), value.clone()]))
                    .collect(),
            ),
            ArrayAggregate::ArrayAgg | ArrayAggregate::ArrayUniqueAgg => {
                Value::Array(self.pairs.iter().map(|(_, value)| value.clone()).collect())
            }
            ArrayAggregate::ArrayUnionAgg => Value::Array(self.counts.repeated_values()),
            ArrayAggregate::ArraySum => Value::Array(
                self.sums
                    .iter()
                    .flatten()
                    .enumerate()
                    .map(|(index, sum)| {
                        if self.touched.get(index).copied().unwrap_or(false) {
                            serde_json::Number::from_f64(*sum)
                                .map(Value::Number)
                                .unwrap_or(Value::Null)
                        } else {
                            Value::Null
                        }
                    })
                    .collect(),
            ),
        };
        crate::model::json::canonical(&array)
    }

    /// Rebuild state from one serialised partial state.
    fn merge_state(&mut self, text: &str) -> Result<()> {
        let Some(Value::Array(items)) = crate::model::json::try_parse(text) else {
            return Ok(());
        };
        match self.function {
            ArrayAggregate::ArrayAgg if self.sort.is_some() => {
                for item in items {
                    if let Value::Array(pair) = item
                        && let [key, value] = pair.as_slice()
                    {
                        self.pairs.push((key.clone(), value.clone()));
                    }
                }
            }
            ArrayAggregate::ArrayAgg | ArrayAggregate::ArrayUniqueAgg => {
                for value in items {
                    self.pairs.push((Value::Null, value));
                }
            }
            ArrayAggregate::ArrayUnionAgg => {
                let mut occurrences = JsonBag::default();
                for value in items {
                    occurrences.increment(value);
                }
                self.union_max(occurrences);
            }
            ArrayAggregate::ArraySum => self.add_sum(&items)?,
        }
        Ok(())
    }
}

impl Accumulator for ArrayAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        let index = self.value_index();
        if values.len() <= index {
            return Ok(());
        }
        let value_array = &values[index];
        let keys = self.sort.is_some().then(|| &values[0]);
        for row in 0..value_array.len() {
            // Snowflake omits NULL values from every array aggregate.
            let Some(value) = json_argument(value_array, row) else {
                continue;
            };
            if self.function == ArrayAggregate::ArraySum {
                if let Value::Array(items) = &value {
                    self.add_sum(items)?;
                }
                continue;
            }
            let key = keys
                .and_then(|keys| json_argument(keys, row))
                .unwrap_or(Value::Null);
            self.push_value(&value, key);
        }
        Ok(())
    }

    /// A sliding frame retracts the rows that left the window. `ARRAY_AGG` is
    /// the only array aggregate live lets use a moving frame (`ARRAY_UNIQUE_AGG`,
    /// `ARRAY_UNION_AGG` and `ARRAY_SUM` answer `002303` before planning); its
    /// state is the multiset of frame rows in arrival order, so removing one
    /// matching `(key, value)` pair restores the frame's exact contents.
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if self.function != ArrayAggregate::ArrayAgg {
            return Err(DataFusionError::NotImplemented(format!(
                "{} does not support a sliding window frame",
                self.function.name()
            )));
        }
        if values.is_empty() {
            return Ok(());
        }
        let index = self.value_index();
        if values.len() <= index {
            return Ok(());
        }
        let value_array = &values[index];
        let keys = self.sort.is_some().then(|| &values[0]);
        for row in 0..value_array.len() {
            let Some(value) = json_argument(value_array, row) else {
                continue;
            };
            let key = keys
                .and_then(|keys| json_argument(keys, row))
                .unwrap_or(Value::Null);
            let Some(position) = self.pairs.iter().position(|(candidate_key, candidate)| {
                json_equal(candidate, &value) && json_equal(candidate_key, &key)
            }) else {
                return Err(DataFusionError::Execution(format!(
                    "ARRAY_AGG retracted a value not present in the window: {}",
                    crate::model::json::canonical(&value)
                )));
            };
            self.pairs.remove(position);
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        self.function == ArrayAggregate::ArrayAgg
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(state) = states.first() else {
            return Ok(());
        };
        for row in 0..state.len() {
            if state.is_null(row) {
                continue;
            }
            let text = datafusion::arrow::util::display::array_value_to_string(state, row)
                .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            self.merge_state(&text)?;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Utf8(Some(self.state_text()))])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let value = match self.function {
            ArrayAggregate::ArrayAgg => {
                // `evaluate` must not consume the state: window functions call
                // it once per frame.
                let mut pairs = self.pairs.clone();
                if let Some(options) = self.sort {
                    pairs.sort_by(|left, right| compare_keys(&left.0, &right.0, options));
                }
                let mut values: Vec<Value> = pairs.into_iter().map(|(_, value)| value).collect();
                if self.distinct {
                    values = distinct(values);
                }
                Value::Array(values)
            }
            ArrayAggregate::ArrayUniqueAgg => Value::Array(distinct(
                self.pairs.iter().map(|(_, value)| value.clone()).collect(),
            )),
            ArrayAggregate::ArrayUnionAgg => Value::Array(self.counts.repeated_values()),
            ArrayAggregate::ArraySum => {
                let Some(sums) = &self.sums else {
                    return Ok(ScalarValue::Utf8(None));
                };
                Value::Array(
                    sums.iter()
                        .enumerate()
                        .map(|(index, sum)| {
                            if self.touched.get(index).copied().unwrap_or(false) {
                                serde_json::Number::from_f64(*sum)
                                    .map(Value::Number)
                                    .unwrap_or(Value::Null)
                            } else {
                                Value::Null
                            }
                        })
                        .collect(),
                )
            }
        };
        Ok(ScalarValue::Utf8(Some(emit(&value)?)))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.pairs.capacity() * std::mem::size_of::<(Value, Value)>()
            + self.counts.entries.capacity() * std::mem::size_of::<(Value, u64)>()
            + self.sums.as_ref().map_or(0, |sums| sums.capacity() * 8)
            + self.touched.capacity()
    }
}

fn compare_keys(left: &Value, right: &Value, options: SortOptions) -> Ordering {
    let ordering = match (left.is_null(), right.is_null()) {
        (true, true) => return Ordering::Equal,
        (true, false) => {
            return if options.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        (false, true) => {
            return if options.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            };
        }
        (false, false) => compare_values(left, right),
    };
    if options.descending {
        ordering.reverse()
    } else {
        ordering
    }
}

/// Snowflake's `VARIANT` ordering: `NULL` < `BOOLEAN` < `NUMBER` < `VARCHAR` <
/// `ARRAY` < `OBJECT`, with numbers compared numerically.
///
/// `serde_json::Value` has no `PartialOrd` with the `arbitrary_precision`
/// feature the emulator enables, so comparisons go through here.
fn compare_values(left: &Value, right: &Value) -> Ordering {
    fn rank(value: &Value) -> u8 {
        match value {
            Value::Null => 0,
            Value::Bool(_) => 1,
            Value::Number(_) => 2,
            Value::String(_) => 3,
            Value::Array(_) => 4,
            Value::Object(_) => 5,
        }
    }
    let (left_rank, right_rank) = (rank(left), rank(right));
    if left_rank != right_rank {
        return left_rank.cmp(&right_rank);
    }
    match (left, right) {
        (Value::Bool(left), Value::Bool(right)) => left.cmp(right),
        (Value::Number(left), Value::Number(right)) => compare_numbers(left, right),
        (Value::String(left), Value::String(right)) => left.cmp(right),
        (Value::Array(left), Value::Array(right)) => left
            .iter()
            .zip(right)
            .map(|(left, right)| compare_values(left, right))
            .find(|ordering| ordering.is_ne())
            .unwrap_or_else(|| left.len().cmp(&right.len())),
        // Objects have no Snowflake ordering beyond equality; compare their
        // canonical text so the sort is deterministic.
        (Value::Object(_), Value::Object(_)) => {
            crate::model::json::canonical(left).cmp(&crate::model::json::canonical(right))
        }
        _ => Ordering::Equal,
    }
}

fn compare_numbers(left: &serde_json::Number, right: &serde_json::Number) -> Ordering {
    let (left, right) = (left.to_string(), right.to_string());
    if let (Ok(left), Ok(right)) = (left.parse::<i128>(), right.parse::<i128>()) {
        return left.cmp(&right);
    }
    match (left.parse::<f64>(), right.parse::<f64>()) {
        (Ok(left), Ok(right)) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
        _ => left.cmp(&right),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::StringArray;

    fn invoke(function: ArrayFunction, args: Vec<ColumnarValue>) -> ColumnarValue {
        let number_rows = match args.first() {
            Some(ColumnarValue::Array(array)) => array.len(),
            _ => 1,
        };
        let arg_fields = args
            .iter()
            .map(|argument| Arc::new(Field::new("arg", argument.data_type(), true)))
            .collect::<Vec<_>>();
        ArrayUdf { function }
            .invoke_with_args(ScalarFunctionArgs {
                args,
                arg_fields,
                number_rows,
                return_field: Arc::new(Field::new("out", DataType::Utf8, true)),
                config_options: Arc::new(Default::default()),
            })
            .expect("udf invocation")
    }

    fn error(function: ArrayFunction, args: Vec<ColumnarValue>) -> String {
        let number_rows = match args.first() {
            Some(ColumnarValue::Array(array)) => array.len(),
            _ => 1,
        };
        let arg_fields = args
            .iter()
            .map(|argument| Arc::new(Field::new("arg", argument.data_type(), true)))
            .collect::<Vec<_>>();
        ArrayUdf { function }
            .invoke_with_args(ScalarFunctionArgs {
                args,
                arg_fields,
                number_rows,
                return_field: Arc::new(Field::new("out", DataType::Utf8, true)),
                config_options: Arc::new(Default::default()),
            })
            .expect_err("invocation must fail")
            .to_string()
    }

    fn text(values: Vec<Option<&str>>) -> ColumnarValue {
        ColumnarValue::Array(Arc::new(StringArray::from(values)))
    }

    fn ints(values: Vec<Option<i64>>) -> ColumnarValue {
        ColumnarValue::Array(Arc::new(Int64Array::from(values)))
    }

    fn strings(value: ColumnarValue) -> Vec<Option<String>> {
        let ColumnarValue::Array(array) = value else {
            panic!("expected array");
        };
        let values = array
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string array");
        (0..values.len())
            .map(|index| {
                values
                    .is_valid(index)
                    .then(|| values.value(index).to_string())
            })
            .collect()
    }

    fn one(function: ArrayFunction, args: Vec<ColumnarValue>) -> Option<String> {
        strings(invoke(function, args)).remove(0)
    }

    fn flag(function: ArrayFunction, args: Vec<ColumnarValue>) -> Option<bool> {
        let ColumnarValue::Array(array) = invoke(function, args) else {
            panic!("expected array");
        };
        let values = array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("boolean array");
        values.is_valid(0).then(|| values.value(0))
    }

    #[test]
    fn construct_builds_arrays_including_the_empty_one() {
        assert_eq!(
            one(ArrayFunction::ArrayConstruct, vec![]).as_deref(),
            Some("[]")
        );
        assert_eq!(
            one(ArrayFunction::ArrayConstruct, vec![ints(vec![Some(1)])]).as_deref(),
            Some("[1]")
        );
        assert_eq!(
            strings(invoke(
                ArrayFunction::ArrayConstruct,
                vec![text(vec![Some("a"), None]), ints(vec![Some(1), Some(1)]),]
            )),
            vec![Some("[\"a\",1]".to_string()), Some("[null,1]".to_string())]
        );
    }

    #[test]
    fn construct_compact_skips_null_arguments() {
        assert_eq!(
            one(
                ArrayFunction::ArrayConstructCompact,
                vec![
                    ColumnarValue::Scalar(ScalarValue::Utf8(None)),
                    text(vec![Some("x")]),
                ]
            )
            .as_deref(),
            Some("[\"x\"]")
        );
    }

    #[test]
    fn size_and_append_match_the_documented_shapes() {
        assert_eq!(
            strings(invoke(
                ArrayFunction::ArrayAppend,
                vec![
                    text(vec![Some("[1,2]"), None]),
                    ints(vec![Some(3), Some(3)])
                ]
            )),
            vec![Some("[1,2,3]".to_string()), None]
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayPrepend,
                vec![text(vec![Some("[1,2]")]), ints(vec![Some(0)])]
            )
            .as_deref(),
            Some("[0,1,2]")
        );
    }

    #[test]
    fn cat_concatenates_and_propagates_null() {
        assert_eq!(
            strings(invoke(
                ArrayFunction::ArrayCat,
                vec![
                    text(vec![Some("[1,2]"), None, Some("not json")]),
                    text(vec![Some("[3]"), Some("[3]"), Some("[3]")]),
                ]
            )),
            vec![Some("[1,2,3]".to_string()), None, None,]
        );
    }

    #[test]
    fn compact_drops_null_elements() {
        assert_eq!(
            one(
                ArrayFunction::ArrayCompact,
                vec![text(vec![Some("[10,null,30]")])]
            )
            .as_deref(),
            Some("[10,30]")
        );
    }

    #[test]
    fn contains_follows_the_null_rules() {
        let contains = |value: ColumnarValue, array: &str| {
            let ColumnarValue::Array(array_values) = invoke(
                ArrayFunction::ArrayContains,
                vec![value, text(vec![Some(array)])],
            ) else {
                panic!("expected array");
            };
            let values = array_values
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("boolean array");
            values.is_valid(0).then(|| values.value(0))
        };
        assert_eq!(contains(ints(vec![Some(2)]), "[1,2,3]"), Some(true));
        assert_eq!(contains(ints(vec![Some(9)]), "[1,2,3]"), Some(false));
        // NULL value plus a NULL element is TRUE, without one it is NULL.
        assert_eq!(
            contains(ColumnarValue::Scalar(ScalarValue::Utf8(None)), "[1,null]"),
            Some(true)
        );
        assert_eq!(
            contains(ColumnarValue::Scalar(ScalarValue::Utf8(None)), "[1,2]"),
            None
        );
        // JSON null matches a JSON null.
        assert_eq!(contains(text(vec![Some("null")]), "[null]"), Some(true));
        // Numbers compare across representations, quoted strings do not.
        assert_eq!(contains(text(vec![Some("\"5\"")]), "[5.0]"), Some(false));
        assert_eq!(contains(ints(vec![Some(5)]), "[5.00]"), Some(true));
    }

    #[test]
    fn distinct_keeps_null_as_a_value() {
        assert_eq!(
            one(
                ArrayFunction::ArrayDistinct,
                vec![text(vec![Some("[\"A\",\"A\",\"B\",null,null]")])]
            )
            .as_deref(),
            Some("[\"A\",\"B\",null]")
        );
    }

    /// The bucket key has to agree with `json_equal` exactly; a mismatch would
    /// silently lose a match (a value that compares equal but hashes
    /// differently). These are the cases where the two could drift: numbers in
    /// different spellings, and numbers nested inside containers.
    #[test]
    fn set_operations_agree_with_json_equality() {
        for (sql_array, expected) in [
            ("[1,1.0,1.00]", "[1]"),
            ("[[1],[1.0],[1.00]]", "[[1]]"),
            ("[{\"a\":1},{\"a\":1.0}]", "[{\"a\":1}]"),
            ("[\"1\",1]", "[\"1\",1]"),
            ("[null,null]", "[null]"),
            ("[true,true]", "[true]"),
        ] {
            assert_eq!(
                one(
                    ArrayFunction::ArrayDistinct,
                    vec![text(vec![Some(sql_array)])]
                )
                .as_deref(),
                Some(expected),
                "ARRAY_DISTINCT({sql_array})"
            );
        }
        // Scientific notation is the same value: one element survives, and the
        // first spelling seen is the one reported.
        let exponent = one(
            ArrayFunction::ArrayDistinct,
            vec![text(vec![Some("[1e2,100.0,100]")])],
        )
        .expect("distinct result");
        assert_eq!(exponent.matches(',').count() + 1, 1, "{exponent}");

        // A number and its other spelling cancel in a multiset difference.
        assert_eq!(
            one(
                ArrayFunction::ArrayExcept,
                vec![text(vec![Some("[1,1.0,2]")]), text(vec![Some("[1.00]")]),]
            )
            .as_deref(),
            // Numbers render canonically (`1.0` prints `1`), so the survivor is
            // spelled the way live spells it.
            Some("[1,2]")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayIntersection,
                vec![text(vec![Some("[[1],[2]]")]), text(vec![Some("[[1.0]]")]),]
            )
            .as_deref(),
            Some("[[1]]")
        );
    }

    /// The set operations are quadratic if every pair is compared, which at this
    /// size is the point of the test: the bucket index keeps the path linear, so the
    /// assertions are really "this finishes".
    #[test]
    fn set_operations_are_linear_in_the_array_length() {
        let count = 20_000usize;
        let joined = |repeat: usize| {
            (0..count * repeat)
                .map(|index| (index % count).to_string())
                .collect::<Vec<_>>()
                .join(",")
        };
        // Every value twice, and every value once.
        let duplicated = format!("[{}]", joined(2));
        let single = format!("[{}]", joined(1));
        let excluded = single.clone();

        let elements = |json: String| json.matches(',').count() + 1;

        let distinct = one(
            ArrayFunction::ArrayDistinct,
            vec![text(vec![Some(&duplicated)])],
        )
        .expect("distinct result");
        assert_eq!(elements(distinct), count);

        // One copy of each value is excluded, so one copy of each remains.
        let except = one(
            ArrayFunction::ArrayExcept,
            vec![text(vec![Some(&duplicated)]), text(vec![Some(&excluded)])],
        )
        .expect("except result");
        assert_eq!(elements(except), count);
        let except = one(
            ArrayFunction::ArrayExcept,
            vec![text(vec![Some(&single)]), text(vec![Some(&excluded)])],
        )
        .expect("except result");
        assert_eq!(except, "[]");

        // min(2 copies, 1 copy) = 1 copy per value.
        let intersection = one(
            ArrayFunction::ArrayIntersection,
            vec![text(vec![Some(&duplicated)]), text(vec![Some(&excluded)])],
        )
        .expect("intersection result");
        assert_eq!(elements(intersection), count);
    }

    #[test]
    fn except_and_intersection_use_multiset_semantics() {
        assert_eq!(
            one(
                ArrayFunction::ArrayExcept,
                vec![
                    text(vec![Some("[\"A\",\"A\",\"A\",\"A\",\"A\",\"B\"]")]),
                    text(vec![Some("[\"A\",\"A\"]")]),
                ]
            )
            .as_deref(),
            Some("[\"A\",\"A\",\"A\",\"B\"]")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayIntersection,
                vec![text(vec![Some("[1,1,1,1]")]), text(vec![Some("[1,1]")]),]
            )
            .as_deref(),
            Some("[1,1]")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayExcept,
                vec![text(vec![Some("[1]")]), text(vec![Some("[1]")])]
            )
            .as_deref(),
            Some("[]")
        );
    }

    #[test]
    fn flatten_removes_one_level_and_rejects_scalars() {
        assert_eq!(
            one(
                ArrayFunction::ArrayFlatten,
                vec![text(vec![Some("[[[1,2],[3]],[[4],[5]]]")])]
            )
            .as_deref(),
            Some("[[1,2],[3],[4],[5]]")
        );
        // A NULL element (rather than a nested array) makes the result NULL.
        assert_eq!(
            one(
                ArrayFunction::ArrayFlatten,
                vec![text(vec![Some("[[1],null]")])]
            ),
            None
        );
        assert!(
            error(ArrayFunction::ArrayFlatten, vec![text(vec![Some("[1,2]")])])
                .contains("requires an ARRAY of ARRAYs")
        );
    }

    #[test]
    fn generate_range_steps_and_validates() {
        assert_eq!(
            one(
                ArrayFunction::ArrayGenerateRange,
                vec![ints(vec![Some(0)]), ints(vec![Some(5)])]
            )
            .as_deref(),
            Some("[0,1,2,3,4]")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayGenerateRange,
                vec![
                    ints(vec![Some(0)]),
                    ints(vec![Some(16)]),
                    ints(vec![Some(5)]),
                ]
            )
            .as_deref(),
            Some("[0,5,10,15]")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayGenerateRange,
                vec![
                    ints(vec![Some(0)]),
                    ints(vec![Some(-16)]),
                    ints(vec![Some(-5)]),
                ]
            )
            .as_deref(),
            Some("[0,-5,-10,-15]")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayGenerateRange,
                vec![ints(vec![Some(3)]), ints(vec![Some(1)])]
            )
            .as_deref(),
            Some("[]")
        );
        assert!(
            error(
                ArrayFunction::ArrayGenerateRange,
                vec![
                    ints(vec![Some(0)]),
                    ints(vec![Some(5)]),
                    ints(vec![Some(0)]),
                ]
            )
            .contains("step cannot be 0")
        );
    }

    #[test]
    fn insert_handles_negative_and_out_of_range_positions() {
        assert_eq!(
            one(
                ArrayFunction::ArrayInsert,
                vec![
                    text(vec![Some("[0,1,2,3]")]),
                    ints(vec![Some(2)]),
                    text(vec![Some("hello")]),
                ]
            )
            .as_deref(),
            Some("[0,1,\"hello\",2,3]")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayInsert,
                vec![
                    text(vec![Some("[0,1,2,3]")]),
                    ints(vec![Some(-1)]),
                    text(vec![Some("hello")]),
                ]
            )
            .as_deref(),
            Some("[0,1,2,\"hello\",3]")
        );
        // Past the end pads with nulls where Snowflake pads with `undefined`.
        assert_eq!(
            one(
                ArrayFunction::ArrayInsert,
                vec![
                    text(vec![Some("[0,1,2,3]")]),
                    ints(vec![Some(5)]),
                    text(vec![Some("hello")]),
                ]
            )
            .as_deref(),
            Some("[0,1,2,3,null,\"hello\"]")
        );
    }

    #[test]
    fn max_and_min_skip_null_elements() {
        assert_eq!(
            one(
                ArrayFunction::ArrayMax,
                vec![text(vec![Some("[20,0,null,10,null]")])]
            )
            .as_deref(),
            Some("20")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayMin,
                vec![text(vec![Some("[20,0,null,10,null]")])]
            )
            .as_deref(),
            Some("0")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayMax,
                vec![text(vec![Some("[null,null]")])]
            ),
            None
        );
    }

    #[test]
    fn position_is_zero_based_and_finds_null() {
        let position = |value: ColumnarValue, array: &str| {
            let ColumnarValue::Array(values) = invoke(
                ArrayFunction::ArrayPosition,
                vec![value, text(vec![Some(array)])],
            ) else {
                panic!("expected array");
            };
            let values = values
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int array");
            values.is_valid(0).then(|| values.value(0))
        };
        assert_eq!(position(ints(vec![Some(2)]), "[1,2,3]"), Some(1));
        assert_eq!(position(ints(vec![Some(9)]), "[1,2,3]"), None);
        assert_eq!(
            position(ColumnarValue::Scalar(ScalarValue::Utf8(None)), "[1,null]"),
            Some(1)
        );
    }

    #[test]
    fn remove_and_remove_at_follow_the_documented_rules() {
        assert_eq!(
            one(
                ArrayFunction::ArrayRemove,
                vec![
                    text(vec![Some("[1,5,5.0,5.00,\"5\",5,null]")]),
                    ints(vec![Some(5)])
                ]
            )
            .as_deref(),
            Some("[1,\"5\",null]")
        );
        // A NULL value returns NULL rather than removing NULL elements.
        assert_eq!(
            one(
                ArrayFunction::ArrayRemove,
                vec![
                    text(vec![Some("[1,null]")]),
                    ColumnarValue::Scalar(ScalarValue::Utf8(None)),
                ]
            ),
            None
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayRemoveAt,
                vec![text(vec![Some("[2,5,7]")]), ints(vec![Some(-1)])]
            )
            .as_deref(),
            Some("[2,5]")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayRemoveAt,
                vec![text(vec![Some("[2,5,7]")]), ints(vec![Some(9)])]
            )
            .as_deref(),
            Some("[2,5,7]")
        );
    }

    #[test]
    fn repeat_builds_count_copies() {
        assert_eq!(
            one(
                ArrayFunction::ArrayRepeat,
                vec![text(vec![Some("x")]), ints(vec![Some(3)])]
            )
            .as_deref(),
            Some("[\"x\",\"x\",\"x\"]")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayRepeat,
                vec![text(vec![Some("x")]), ints(vec![Some(-2)])]
            )
            .as_deref(),
            Some("[]")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayRepeat,
                vec![
                    ColumnarValue::Scalar(ScalarValue::Utf8(None)),
                    ints(vec![Some(2)]),
                ]
            )
            .as_deref(),
            Some("[null,null]")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayRepeat,
                vec![text(vec![Some("x")]), ints(vec![None])]
            ),
            None
        );
    }

    #[test]
    fn slice_uses_python_style_bounds() {
        let slice = |from: i64, to: i64| {
            one(
                ArrayFunction::ArraySlice,
                vec![
                    text(vec![Some("[0,1,2,3,4,5,6]")]),
                    ints(vec![Some(from)]),
                    ints(vec![Some(to)]),
                ],
            )
        };
        assert_eq!(slice(0, 2).as_deref(), Some("[0,1]"));
        assert_eq!(slice(3, 7).as_deref(), Some("[3,4,5,6]"));
        assert_eq!(slice(-2, 7).as_deref(), Some("[5,6]"));
        assert_eq!(slice(0, -1).as_deref(), Some("[0,1,2,3,4,5]"));
        assert_eq!(slice(9, 12).as_deref(), Some("[]"));
    }

    #[test]
    fn sort_honours_direction_and_null_placement() {
        let sorted = |asc: Option<bool>, nulls_first: Option<bool>| {
            let mut args = vec![text(vec![Some("[3,null,1,2]")])];
            if let Some(asc) = asc {
                args.push(ColumnarValue::Scalar(ScalarValue::Boolean(Some(asc))));
            }
            if let Some(nulls_first) = nulls_first {
                args.push(ColumnarValue::Scalar(ScalarValue::Boolean(Some(
                    nulls_first,
                ))));
            }
            one(ArrayFunction::ArraySort, args)
        };
        assert_eq!(sorted(None, None).as_deref(), Some("[1,2,3,null]"));
        assert_eq!(sorted(Some(false), None).as_deref(), Some("[null,3,2,1]"));
        assert_eq!(
            sorted(Some(true), Some(true)).as_deref(),
            Some("[null,1,2,3]")
        );
        assert_eq!(
            sorted(Some(false), Some(false)).as_deref(),
            Some("[3,2,1,null]")
        );
    }

    #[test]
    fn overlap_is_true_for_identical_objects_only() {
        assert_eq!(
            flag(
                ArrayFunction::ArraysOverlap,
                vec![
                    text(vec![Some("[\"hello\",\"aloha\"]")]),
                    text(vec![Some("[\"hello\",\"hi\"]")]),
                ]
            ),
            Some(true)
        );
        // Objects must be identical, not merely share a key and value.
        assert_eq!(
            flag(
                ArrayFunction::ArraysOverlap,
                vec![
                    text(vec![Some("[{\"a\":1,\"b\":2},1]")]),
                    text(vec![Some("[{\"b\":2,\"c\":3},3]")]),
                ]
            ),
            Some(false)
        );
    }

    #[test]
    fn arrays_to_object_validates_keys_and_lengths() {
        assert_eq!(
            one(
                ArrayFunction::ArraysToObject,
                vec![
                    text(vec![Some("[\"a\",\"b\"]")]),
                    text(vec![Some("[1,null]")]),
                ]
            )
            .as_deref(),
            Some("{\"a\":1,\"b\":null}")
        );
        // A NULL key drops the pair.
        assert_eq!(
            one(
                ArrayFunction::ArraysToObject,
                vec![text(vec![Some("[\"a\",null]")]), text(vec![Some("[1,2]")]),]
            )
            .as_deref(),
            Some("{\"a\":1}")
        );
        assert!(
            error(
                ArrayFunction::ArraysToObject,
                vec![text(vec![Some("[\"a\"]")]), text(vec![Some("[1,2]")]),]
            )
            .contains("unequal lengths")
        );
        assert!(
            error(
                ArrayFunction::ArraysToObject,
                vec![text(vec![Some("[1]")]), text(vec![Some("[2]")])]
            )
            .contains("does not have string type")
        );
    }

    #[test]
    fn arrays_zip_pads_shorter_inputs_with_json_null() {
        assert_eq!(
            one(
                ArrayFunction::ArraysZip,
                vec![
                    text(vec![Some("[1,2,3]")]),
                    text(vec![Some("[\"one\"]")]),
                    text(vec![Some("[\"I\",\"II\"]")]),
                ]
            )
            .as_deref(),
            Some(
                "[{\"$1\":1,\"$2\":\"one\",\"$3\":\"I\"},\
                  {\"$1\":2,\"$2\":null,\"$3\":\"II\"},\
                  {\"$1\":3,\"$2\":null,\"$3\":null}]"
            )
        );
    }

    #[test]
    fn bitmap_to_array_rejects_a_value_that_is_not_a_bitmap() {
        assert!(
            error(ArrayFunction::BitmapToArray, vec![text(vec![Some("abc")])])
                .contains("must be a BINARY value")
        );
    }

    /// The signature table is indexed by discriminant, so `ALL` must stay in
    /// declaration order — otherwise a function silently accepts the next one's
    /// argument counts.
    #[test]
    fn signature_table_is_indexed_by_discriminant() {
        for (index, function) in ArrayFunction::ALL.iter().enumerate() {
            assert_eq!(*function as usize, index, "{function:?} is out of order");
            assert!(std::ptr::eq(function.signature(), &SIGNATURES[index]));
        }
    }

    #[test]
    fn element_budget_rejects_oversized_insert_and_repeat() {
        // Both must refuse before allocating: the allocation failure aborts the
        // process rather than raising.
        assert!(
            error(
                ArrayFunction::ArrayInsert,
                vec![
                    text(vec![Some("[]")]),
                    ints(vec![Some(i64::MAX)]),
                    ints(vec![Some(1)]),
                ]
            )
            .contains("ARRAY_INSERT would pad to")
        );
        assert!(
            error(
                ArrayFunction::ArrayRepeat,
                vec![text(vec![Some("x")]), ints(vec![Some(i64::MAX)])]
            )
            .contains("ARRAY_REPEAT would produce")
        );
        // The boundary itself is rejected before anything is allocated, and a
        // small padding still works.
        assert!(insert(Vec::new(), MAX_ELEMENTS as i64, Value::Null).is_err());
        assert_eq!(insert(Vec::new(), 2, Value::Null).expect("fits").len(), 3);
        assert_eq!(
            one(
                ArrayFunction::ArrayInsert,
                vec![
                    text(vec![Some("[1]")]),
                    ints(vec![Some(2)]),
                    ints(vec![Some(9)]),
                ]
            )
            .as_deref(),
            Some("[1,null,9]")
        );
    }

    #[test]
    fn generate_range_survives_the_i64_edges() {
        // These two panicked: `span / step` overflow and `value += step` overflow.
        assert!(
            error(
                ArrayFunction::ArrayGenerateRange,
                vec![
                    ints(vec![Some(i64::MAX)]),
                    ints(vec![Some(i64::MIN)]),
                    ints(vec![Some(-1)]),
                ]
            )
            .contains("caps array results")
        );
        assert_eq!(
            one(
                ArrayFunction::ArrayGenerateRange,
                vec![
                    ints(vec![Some(0)]),
                    ints(vec![Some(i64::MAX)]),
                    ints(vec![Some(4_611_686_018_427_387_904)]),
                ]
            )
            .as_deref(),
            // Two elements, both in range; the loop no longer adds past the stop.
            Some("[0,4611686018427387904]")
        );
    }

    #[test]
    fn array_sum_ignores_an_empty_partial_state() {
        // A partition that saw only NULL arrays serialises as `[]`; merging it must
        // keep the length it found rather than pinning it to 0.
        let mut accumulator = ArrayAccumulator {
            function: ArrayAggregate::ArraySum,
            distinct: false,
            sort: None,
            pairs: Vec::new(),
            counts: JsonBag::default(),
            sums: None,
            touched: Vec::new(),
        };
        accumulator.merge_state("[]").expect("empty state merges");
        accumulator.merge_state("[1.0,2.0]").expect("values merge");
        let value = accumulator.evaluate().expect("evaluates");
        assert_eq!(value, ScalarValue::Utf8(Some("[1,2]".to_string())));
    }

    #[test]
    fn arrays_zip_requires_at_least_one_array() {
        assert_eq!(ArrayFunction::ArraysZip.arity(), (1, None));
        assert_eq!(ArrayFunction::BitmapToArray.arity(), (1, Some(2)));
    }

    #[test]
    fn function_types_cover_every_array_result() {
        for function in ArrayFunction::ALL {
            assert!(
                function_type(function.name()).is_some(),
                "{} has no declared type",
                function.name()
            );
        }
        assert_eq!(function_type("array_sort"), Some(SnowflakeType::Array));
        assert_eq!(function_type("array_max"), Some(SnowflakeType::Variant));
        assert_eq!(aggregate_type("array_agg"), Some(SnowflakeType::Array));
        assert_eq!(aggregate_type("array_sum"), Some(SnowflakeType::Array));
        assert_eq!(aggregate_type("sum"), None);
    }
}
