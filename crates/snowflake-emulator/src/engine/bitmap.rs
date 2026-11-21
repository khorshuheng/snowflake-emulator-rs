//! Snowflake's bitmap functions (`BITMAP_*`).
//!
//! A bitmap represents a set of distinct non-negative integers, bucketized: the
//! value `v` lives in bucket `floor((v - 1) / 32768) + 1` at bit
//! `(v - 1) mod 32768` (`user-guide/querying-bitmaps-for-distinct-counts`).
//!
//! The `BINARY` payload is Snowflake's *physical* representation, which that page
//! says outright "is not necessarily the actual bitmap" and may be an index
//! vector or a real bitmap, so only the round trip through these functions is
//! observable. This module writes:
//!
//! - **index vector** — `[u16 big-endian count][count × u16 little-endian
//!   positions]`, zero-padded to 10 bytes, while the vector fits the documented
//!   10..4108-byte range (up to 2048 distinct positions). These bytes match the
//!   page's own examples (`00010000000000000000` for one set bit).
//! - **bitset** — `[0xFF][4096 bytes]` once there are more positions than the
//!   index vector can hold, which keeps the payload within the same documented
//!   size range.
//!
//! Everything else here is exact: `BITMAP_COUNT` counts the set bits and
//! `BITMAP_AND`/`BITMAP_OR` are set operations, so the only deviation is the byte
//! layout of the payload (see `docs/aggregate-functions.md`).

use std::collections::BTreeSet;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{Array, ArrayRef, BinaryArray, Int64Array, LargeBinaryArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};

static IMMUTABLE: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

/// Bits per bitmap (documented default size: 32,768 bits = 4 KiB).
pub const BITS_PER_BITMAP: i128 = 32_768;

/// Marker for the bitset form. The index-vector form starts with a big-endian
/// count, whose first byte is at most `0x08` (2048), so `0xFF` is unambiguous.
const BITSET_MARKER: u8 = 0xFF;

/// Positions the index-vector form can hold before the payload would leave the
/// documented 10..4108-byte range.
const MAX_INDEX_POSITIONS: usize = 2048;

/// `[u16 BE count][count × u16 LE positions]`, padded to at least 10 bytes.
fn encode_positions(positions: &BTreeSet<u16>) -> Vec<u8> {
    if positions.len() > MAX_INDEX_POSITIONS {
        let mut bytes = vec![0u8; 1 + BITS_PER_BITMAP as usize / 8];
        bytes[0] = BITSET_MARKER;
        for position in positions {
            let index = *position as usize;
            bytes[1 + index / 8] |= 1 << (index % 8);
        }
        return bytes;
    }
    let count = positions.len() as u16;
    let mut bytes = Vec::with_capacity(2 + positions.len() * 2);
    bytes.extend_from_slice(&count.to_be_bytes());
    for position in positions {
        bytes.extend_from_slice(&position.to_le_bytes());
    }
    bytes.resize(bytes.len().max(10), 0);
    bytes
}

pub(crate) fn decode_positions(bytes: &[u8]) -> Result<BTreeSet<u16>> {
    let malformed = || {
        DataFusionError::Execution(
            "100038: the argument is not a valid bitmap (it was not produced by \
             BITMAP_CONSTRUCT_AGG or BITMAP_OR_AGG)"
                .to_string(),
        )
    };
    if bytes.first() == Some(&BITSET_MARKER) {
        if bytes.len() != 1 + BITS_PER_BITMAP as usize / 8 {
            return Err(malformed());
        }
        let mut positions = BTreeSet::new();
        for index in 0..BITS_PER_BITMAP as usize {
            if bytes[1 + index / 8] & (1 << (index % 8)) != 0 {
                positions.insert(index as u16);
            }
        }
        return Ok(positions);
    }
    let Some(header) = bytes.get(0..2) else {
        return Err(malformed());
    };
    let count = u16::from_be_bytes([header[0], header[1]]) as usize;
    if count > MAX_INDEX_POSITIONS || bytes.len() < 2 + count * 2 {
        return Err(malformed());
    }
    let mut positions = BTreeSet::new();
    for index in 0..count {
        let offset = 2 + index * 2;
        positions.insert(u16::from_le_bytes([bytes[offset], bytes[offset + 1]]));
    }
    Ok(positions)
}

/// Read one `BINARY` cell of a bitmap argument.
pub(crate) fn bitmap_bytes(array: &ArrayRef, row: usize) -> Result<Option<Vec<u8>>> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Binary => {
            let values = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(bad_bitmap)?;
            Ok(Some(values.value(row).to_vec()))
        }
        DataType::LargeBinary => {
            let values = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(bad_bitmap)?;
            Ok(Some(values.value(row).to_vec()))
        }
        _ => Err(bad_bitmap()),
    }
}

fn bad_bitmap() -> DataFusionError {
    DataFusionError::Execution(
        "100038: a bitmap argument must be a BINARY value returned by \
         BITMAP_CONSTRUCT_AGG or BITMAP_OR_AGG"
            .to_string(),
    )
}

/// Read a numeric cell as an integer, rounding the way `BITMAP_*` does ("a value
/// of a data type that can be cast to NUMBER").
pub(crate) fn integer_at(array: &ArrayRef, row: usize) -> Result<Option<i128>> {
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Ok(None);
    }
    let value = ScalarValue::try_from_array(array, row)?;
    let integer = match value {
        ScalarValue::Decimal128(Some(value), _, scale) => {
            if scale <= 0 {
                value
            } else {
                let factor = 10i128.pow(scale as u32);
                let half = factor / 2;
                if value < 0 {
                    (value - half) / factor
                } else {
                    (value + half) / factor
                }
            }
        }
        ScalarValue::Int8(Some(value)) => value as i128,
        ScalarValue::Int16(Some(value)) => value as i128,
        ScalarValue::Int32(Some(value)) => value as i128,
        ScalarValue::Int64(Some(value)) => value as i128,
        ScalarValue::UInt8(Some(value)) => value as i128,
        ScalarValue::UInt16(Some(value)) => value as i128,
        ScalarValue::UInt32(Some(value)) => value as i128,
        ScalarValue::UInt64(Some(value)) => value as i128,
        other => match other.cast_to(&DataType::Float64)? {
            ScalarValue::Float64(Some(value)) if value.is_finite() => value.round() as i128,
            _ => return Ok(None),
        },
    };
    Ok(Some(integer))
}

/// The bucket a value belongs to: `floor((v - 1) / 32768) + 1`.
///
/// The page only shows positive values; this floor division also places `0` and
/// negatives (bucket `0` and below), and
/// [`absolute_position`] inverts it exactly.
pub fn bucket_number(value: i128) -> i128 {
    (value - 1).div_euclid(BITS_PER_BITMAP) + 1
}

/// The zero-based bit position of a value inside its bucket.
pub fn bit_position(value: i128) -> i128 {
    (value - 1).rem_euclid(BITS_PER_BITMAP)
}

/// The value a `(bucket, position)` pair represents.
pub fn absolute_position(bucket: i128, position: i128) -> i128 {
    (bucket - 1) * BITS_PER_BITMAP + position + 1
}

// ---------------------------------------------------------------------------
// Scalar functions
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BitmapFunction {
    BucketNumber,
    BitPosition,
    AbsolutePosition,
    Count,
    And,
    Or,
}

impl BitmapFunction {
    const ALL: [BitmapFunction; 6] = [
        Self::BucketNumber,
        Self::BitPosition,
        Self::AbsolutePosition,
        Self::Count,
        Self::And,
        Self::Or,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::BucketNumber => "bitmap_bucket_number",
            Self::BitPosition => "bitmap_bit_position",
            Self::AbsolutePosition => "bitmap_absolute_position",
            Self::Count => "bitmap_count",
            Self::And => "bitmap_and",
            Self::Or => "bitmap_or",
        }
    }

    fn arity(self) -> usize {
        match self {
            Self::AbsolutePosition | Self::And | Self::Or => 2,
            _ => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BitmapUdf {
    pub function: BitmapFunction,
}

impl ScalarUDFImpl for BitmapUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &IMMUTABLE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function {
            BitmapFunction::And | BitmapFunction::Or => DataType::Binary,
            _ => DataType::Int64,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        if arrays.len() != self.function.arity() {
            return Err(DataFusionError::Execution(format!(
                "{} takes {} argument(s), got {}",
                self.function.name(),
                self.function.arity(),
                arrays.len()
            )));
        }
        let length = args.number_rows;
        if matches!(self.function, BitmapFunction::And | BitmapFunction::Or) {
            let mut output: Vec<Option<Vec<u8>>> = Vec::with_capacity(length);
            for row in 0..length {
                output.push(
                    match (
                        bitmap_bytes(&arrays[0], row)?,
                        bitmap_bytes(&arrays[1], row)?,
                    ) {
                        (Some(left), Some(right)) => {
                            let left = decode_positions(&left)?;
                            let right = decode_positions(&right)?;
                            let combined: BTreeSet<u16> = if self.function == BitmapFunction::And {
                                left.intersection(&right).copied().collect()
                            } else {
                                left.union(&right).copied().collect()
                            };
                            Some(encode_positions(&combined))
                        }
                        _ => None,
                    },
                );
            }
            let values: Vec<Option<&[u8]>> = output.iter().map(|value| value.as_deref()).collect();
            return Ok(ColumnarValue::Array(Arc::new(BinaryArray::from(values))));
        }
        let mut output: Vec<Option<i64>> = Vec::with_capacity(length);
        for row in 0..length {
            output.push(match self.function {
                BitmapFunction::BucketNumber => {
                    integer_at(&arrays[0], row)?.map(|value| bucket_number(value) as i64)
                }
                BitmapFunction::BitPosition => {
                    integer_at(&arrays[0], row)?.map(|value| bit_position(value) as i64)
                }
                BitmapFunction::AbsolutePosition => {
                    match (integer_at(&arrays[0], row)?, integer_at(&arrays[1], row)?) {
                        (Some(bucket), Some(position)) => {
                            Some(absolute_position(bucket, position) as i64)
                        }
                        _ => None,
                    }
                }
                BitmapFunction::Count => match bitmap_bytes(&arrays[0], row)? {
                    Some(bytes) => Some(decode_positions(&bytes)?.len() as i64),
                    None => None,
                },
                BitmapFunction::And | BitmapFunction::Or => unreachable!("handled above"),
            });
        }
        Ok(ColumnarValue::Array(Arc::new(Int64Array::from(output))))
    }
}

pub fn udfs() -> Vec<ScalarUDF> {
    BitmapFunction::ALL
        .iter()
        .copied()
        .map(|function| ScalarUDF::new_from_impl(BitmapUdf { function }))
        .collect()
}

// ---------------------------------------------------------------------------
// Aggregates
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BitmapAggregate {
    Construct,
    Or,
    And,
}

impl BitmapAggregate {
    const ALL: [BitmapAggregate; 3] = [Self::Construct, Self::Or, Self::And];

    pub fn name(self) -> &'static str {
        match self {
            Self::Construct => "bitmap_construct_agg",
            Self::Or => "bitmap_or_agg",
            Self::And => "bitmap_and_agg",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BitmapUdaf {
    pub function: BitmapAggregate,
}

impl AggregateUDFImpl for BitmapUdaf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &IMMUTABLE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "bitmap"),
            DataType::Binary,
            true,
        ))])
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(BitmapAccumulator {
            function: self.function,
            positions: BTreeSet::new(),
            saw_row: false,
        }))
    }
}

#[derive(Debug)]
struct BitmapAccumulator {
    function: BitmapAggregate,
    positions: BTreeSet<u16>,
    saw_row: bool,
}

impl BitmapAccumulator {
    fn absorb(&mut self, bytes: &[u8]) -> Result<()> {
        let incoming = decode_positions(bytes)?;
        if !self.saw_row {
            self.positions = incoming;
            self.saw_row = true;
            return Ok(());
        }
        self.positions = if self.function == BitmapAggregate::And {
            self.positions.intersection(&incoming).copied().collect()
        } else {
            self.positions.union(&incoming).copied().collect()
        };
        Ok(())
    }
}

impl Accumulator for BitmapAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(column) = values.first() else {
            return Ok(());
        };
        for row in 0..column.len() {
            match self.function {
                BitmapAggregate::Construct => {
                    let Some(position) = integer_at(column, row)? else {
                        continue;
                    };
                    if !(0..BITS_PER_BITMAP).contains(&position) {
                        return Err(DataFusionError::Execution(format!(
                            "100038: BITMAP_CONSTRUCT_AGG expects a bit position between 0 and \
                             {}, got {position}",
                            BITS_PER_BITMAP - 1
                        )));
                    }
                    self.positions.insert(position as u16);
                    self.saw_row = true;
                }
                BitmapAggregate::Or | BitmapAggregate::And => {
                    let Some(bytes) = bitmap_bytes(column, row)? else {
                        continue;
                    };
                    self.absorb(&bytes)?;
                }
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if !self.saw_row {
            return Ok(ScalarValue::Binary(None));
        }
        Ok(ScalarValue::Binary(Some(encode_positions(&self.positions))))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.positions.len() * std::mem::size_of::<u16>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(array) = states.first() else {
            return Ok(());
        };
        for row in 0..array.len() {
            let Some(bytes) = bitmap_bytes(array, row)? else {
                continue;
            };
            self.absorb(&bytes)?;
        }
        Ok(())
    }
}

pub fn udafs() -> Vec<AggregateUDF> {
    BitmapAggregate::ALL
        .iter()
        .copied()
        .map(|function| AggregateUDF::new_from_impl(BitmapUdaf { function }))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_and_position_follow_the_documented_examples() {
        // `user-guide/querying-bitmaps-for-distinct-counts` and the
        // `functions/bitmap_absolute_position` example table.
        assert_eq!((bucket_number(1), bit_position(1)), (1, 0));
        assert_eq!((bucket_number(32_768), bit_position(32_768)), (1, 32_767));
        assert_eq!((bucket_number(32_769), bit_position(32_769)), (2, 0));
        assert_eq!((bucket_number(123), bit_position(123)), (1, 122));
        assert_eq!((bucket_number(123_456), bit_position(123_456)), (4, 25_151));
        assert_eq!(
            (bucket_number(1_234_567), bit_position(1_234_567)),
            (38, 22_150)
        );
        for value in [0, 1, 2, 32_768, 32_769, 123_456, 1_234_567, -1, -32_768] {
            let bucket = bucket_number(value);
            let position = bit_position(value);
            assert_eq!(
                absolute_position(bucket, position),
                value,
                "value {value} did not round-trip"
            );
        }
    }

    #[test]
    fn the_index_vector_matches_the_document_page() {
        // The page prints `00010000000000000000` for a bitmap holding bit 0 and
        // `00040000010002000300` for bits 0..3.
        let mut positions = BTreeSet::new();
        positions.insert(0);
        assert_eq!(hex(&encode_positions(&positions)), "00010000000000000000");
        for position in 0..4 {
            positions.insert(position);
        }
        assert_eq!(hex(&encode_positions(&positions)), "00040000010002000300");
    }

    #[test]
    fn positions_round_trip_in_both_forms() {
        for count in [0usize, 1, 2, 5, 2048, 2049, 32768] {
            let positions: BTreeSet<u16> = (0..count).map(|index| index as u16).collect();
            let encoded = encode_positions(&positions);
            assert!(encoded.len() >= 10 && encoded.len() <= 4108, "{count}");
            assert_eq!(decode_positions(&encoded).unwrap(), positions, "{count}");
        }
        let malformed = decode_positions(&[0x00, 0x09, 0x00, 0x00]);
        assert!(malformed.is_err());
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}
