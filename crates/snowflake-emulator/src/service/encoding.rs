use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine as _;
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, StringArray, StringViewArray, StructArray, Time32MillisecondArray,
    Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt64Array,
};
use datafusion::arrow::compute::{cast, concat_batches};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use datafusion::arrow::ipc::writer::StreamWriter;
use serde_json::{Value, json};

use crate::catalog::parse_time_nanos;
use crate::error::EmulatorError;
use chrono::Offset as _;

use crate::engine::dt_format::{BinaryOutput, DateTimeSettings, Format};
use crate::model::json;
use crate::model::result::QueryResult;
use crate::model::types::ResultColumn;

pub fn encode_arrow(result: &QueryResult) -> Result<String, EmulatorError> {
    // Statements with no columns at all (`USE`, `CREATE`, `SET`, …) carry no
    // reader payload; anything with columns does, even when it matched no rows.
    // An empty body from a 0-row `SHOW TABLES` makes the connector's arrow reader
    // fail with "must either specify a row count or at least
    // one column".
    if result.columns.is_empty() {
        return Ok(String::new());
    }
    check_supported_columns(&result.columns)?;
    let source_schema = match result.batches.first() {
        Some(batch) => batch.schema(),
        None => declared_schema(&result.columns),
    };
    let batch = if result.batches.is_empty() {
        empty_batch(&result.columns, &source_schema)?
    } else if result.batches.len() == 1 {
        result.batches[0].clone()
    } else {
        concat_batches(&source_schema, &result.batches)?
    };

    let mut fields = Vec::with_capacity(result.columns.len());
    let mut arrays = Vec::with_capacity(result.columns.len());
    for (index, column) in result.columns.iter().enumerate() {
        let source = batch.column(index).clone();
        let shape = arrow_shape(column, source, result.tz_offsets.get(&index))?;
        check_declared_shape(column, &shape)?;
        fields.push(
            Field::new(&column.name, shape.data_type().clone(), true)
                .with_metadata(field_metadata(column)),
        );
        arrays.push(shape);
    }

    let schema = Arc::new(Schema::new(fields));
    let batch = datafusion::arrow::array::RecordBatch::try_new(schema.clone(), arrays)?;
    let mut buffer = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut buffer, &schema)?;
        // A zero-row result ships the schema message and the end-of-stream marker
        // but no record-batch message. A zero-row batch carries nothing, yet the
        // connector's nanoarrow reader (snowflake-connector-python 4.x) answers it
        // with one row of uninitialised memory -- a date or timestamp column then
        // reads past the end of its array and takes the client process down. The
        // schema cannot be dropped to dodge that: a body without one fails with
        // "must either specify a row count or at least one column".
        if batch.num_rows() > 0 {
            writer.write(&batch)?;
        }
        writer.finish()?;
    }
    Ok(base64::engine::general_purpose::STANDARD.encode(buffer))
}

/// Schema of a result that produced no batches, from the declared columns.
fn declared_schema(columns: &[ResultColumn]) -> Arc<Schema> {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|column| {
                Field::new(&column.name, column.arrow_type.clone(), true)
                    .with_metadata(field_metadata(column))
            })
            .collect::<Vec<_>>(),
    ))
}

/// A zero-row batch with the result's columns.
///
/// `encode_arrow` takes every field's array from the batch, so a result that
/// produced no batches still needs one to shape its columns. It is not written
/// to the stream; see the write in `encode_arrow`.
fn empty_batch(
    columns: &[ResultColumn],
    schema: &Arc<Schema>,
) -> Result<datafusion::arrow::array::RecordBatch, EmulatorError> {
    let arrays = columns
        .iter()
        .map(|column| datafusion::arrow::array::new_empty_array(&column.arrow_type))
        .collect::<Vec<_>>();
    Ok(datafusion::arrow::array::RecordBatch::try_new(
        Arc::clone(schema),
        arrays,
    )?)
}

/// Wire-type metadata every field carries; the connector reads it back.
fn field_metadata(column: &ResultColumn) -> HashMap<String, String> {
    let logical_type = match column.wire_type.as_str() {
        "geography" | "geometry" => "TEXT".to_string(),
        _ => column.wire_type.to_uppercase(),
    };
    HashMap::from([
        ("logicalType".to_string(), logical_type),
        (
            "precision".to_string(),
            column.precision.unwrap_or(38).to_string(),
        ),
        ("scale".to_string(), column.scale.to_string()),
        (
            "charLength".to_string(),
            column.length.unwrap_or(0).to_string(),
        ),
    ])
}

/// Reject a result column whose declared wire type disagrees with the array it
/// ships.
///
/// The IPC field type comes from the array while `logicalType` comes from the
/// column metadata, so a mismatch produces a payload that *looks* valid and
/// lies about its type -- the Snowflake connector's arrow reader then faults
/// while decoding it instead of reporting an error. A wrong `function_type`
/// entry for a UDF is enough to reach this, so the check belongs here rather
/// than in a reviewer's head.
fn check_declared_shape(column: &ResultColumn, shape: &ArrayRef) -> Result<(), EmulatorError> {
    use datafusion::arrow::datatypes::DataType;
    let data_type = shape.data_type();
    let matches = match column.wire_type.as_str() {
        "text" | "variant" | "object" | "array" => matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ),
        "fixed" => matches!(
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
        ),
        "real" => matches!(data_type, DataType::Float32 | DataType::Float64),
        "boolean" => matches!(data_type, DataType::Boolean),
        "binary" => matches!(data_type, DataType::Binary | DataType::LargeBinary),
        // Date/time encoders own their own representation (`timestamp_to_arrow`
        // legitimately emits `Timestamp`, `Int64` or a struct depending on the
        // offset plumbing), so they are not re-checked here.
        _ => true,
    };
    if matches {
        return Ok(());
    }
    Err(EmulatorError::Sql(format!(
        "result column '{}' declares wire type {} but carries an Arrow {} value",
        column.name, column.wire_type, data_type
    )))
}

fn arrow_shape(
    column: &ResultColumn,
    array: ArrayRef,
    offset: Option<&ArrayRef>,
) -> Result<ArrayRef, EmulatorError> {
    match column.wire_type.as_str() {
        "timestamp_ntz" | "timestamp_ltz" | "timestamp_tz" => {
            timestamp_to_arrow(column, array, offset)
        }
        "time" => time_to_int64(column, array),
        "fixed" => fixed_shape(column, array),
        "binary" => cast_to_binary(array),
        "text" => cast_to_utf8(array),
        "variant" | "object" | "array" => variant_array_to_utf8(array),
        _ => Ok(array),
    }
}

fn cast_to_utf8(array: ArrayRef) -> Result<ArrayRef, EmulatorError> {
    match array.data_type() {
        DataType::Utf8 => Ok(array),
        DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
            Ok(cast(&array, &DataType::Utf8)?)
        }
        // A non-text array under a `text` column has no Snowflake rendering;
        // Arrow's cast would turn an `Interval`/`Duration` into `PT86400S` or
        // `1 hours`.
        other => Err(crate::model::types::unsupported_arrow_type(other)),
    }
}

/// Refuse a result whose column carries an Arrow type with no Snowflake value,
/// naming the type instead of letting Arrow cast it to text.
fn check_supported_columns(columns: &[ResultColumn]) -> Result<(), EmulatorError> {
    for column in columns {
        if crate::model::types::snowflake_type_for_arrow(&column.arrow_type).is_none() {
            return Err(crate::model::types::unsupported_arrow_type(
                &column.arrow_type,
            ));
        }
    }
    Ok(())
}

/// Variant storage carries internal type tags on typed scalars (see
/// `model::json::VariantTag`); the Arrow payload a client reads must show the
/// plain JSON string, so every variant-shaped column is decoded here.
fn variant_array_to_utf8(array: ArrayRef) -> Result<ArrayRef, EmulatorError> {
    let array = cast_to_utf8(array)?;
    let Some(values) = array.as_any().downcast_ref::<StringArray>() else {
        return Ok(array);
    };
    let decoded: StringArray = (0..values.len())
        .map(|row| (!values.is_null(row)).then(|| json::display_text(values.value(row))))
        .collect();
    Ok(Arc::new(decoded))
}

/// Decode the variant-shaped columns of a batch before a non-HTTP consumer
/// (unloading to a stage) writes it out, so the internal type tags never reach
/// an exported file.
pub(crate) fn decode_variant_batch(
    batch: &datafusion::arrow::array::RecordBatch,
    columns: &[ResultColumn],
) -> Result<datafusion::arrow::array::RecordBatch, EmulatorError> {
    check_supported_columns(columns)?;
    let mut arrays = Vec::with_capacity(batch.num_columns());
    for (index, array) in batch.columns().iter().enumerate() {
        let variant = columns.get(index).is_some_and(|column| {
            matches!(column.wire_type.as_str(), "variant" | "object" | "array")
        });
        if variant {
            arrays.push(variant_array_to_utf8(array.clone())?);
        } else {
            arrays.push(array.clone());
        }
    }
    datafusion::arrow::array::RecordBatch::try_new(batch.schema(), arrays)
        .map_err(|error| EmulatorError::Sql(error.to_string()))
}

fn cast_to_binary(array: ArrayRef) -> Result<ArrayRef, EmulatorError> {
    match array.data_type() {
        DataType::Binary => Ok(array),
        _ => Ok(cast(&array, &DataType::Binary)?),
    }
}

/// Give a fixed-point column a signed Arrow shape the driver can read.
///
/// `UInt64` reaches this only from a plan that keeps the value wide — a bare
/// integer literal above `i64::MAX` is one (`SELECT 9223372036854775808` plans
/// `UInt64`). Casting that to `Int64` overflows and Arrow turns the row into
/// NULL, so a value that does not fit keeps the declared `NUMBER(p,0)` instead.
fn fixed_shape(column: &ResultColumn, array: ArrayRef) -> Result<ArrayRef, EmulatorError> {
    match array.data_type() {
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => {
            Ok(cast(&array, &DataType::Int64)?)
        }
        DataType::UInt64 => {
            let fits = array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .is_none_or(|values| {
                    (0..values.len())
                        .all(|row| values.is_null(row) || values.value(row) <= i64::MAX as u64)
                });
            if fits {
                return Ok(cast(&array, &DataType::Int64)?);
            }
            let target = match &column.arrow_type {
                DataType::Decimal128(..) | DataType::Decimal256(..) => column.arrow_type.clone(),
                _ => DataType::Decimal128(20, 0),
            };
            Ok(cast(&array, &target)?)
        }
        _ => Ok(array),
    }
}

fn timestamp_to_arrow(
    column: &ResultColumn,
    array: ArrayRef,
    offset: Option<&ArrayRef>,
) -> Result<ArrayRef, EmulatorError> {
    if matches!(column.wire_type.as_str(), "timestamp_ntz" | "timestamp_ltz") && column.scale <= 6 {
        return timestamp_to_int64(column, array);
    }
    let length = array.len();
    let nulls = array.nulls().cloned();
    let mut epochs = Vec::with_capacity(length);
    let mut fractions = Vec::with_capacity(length);
    for row in 0..length {
        match timestamp_nanoseconds(&array, row)? {
            Some(nanos) => {
                // The wire carries the instant as whole seconds plus the
                // nanoseconds inside that second, which is the same 16-byte
                // split live's `SB16` timestamp storage uses. A year-1 value is
                // about -6.2e19 nanoseconds, so the total is computed in `i128`
                // and only the two halves have to fit their own types.
                epochs.push((nanos.div_euclid(1_000_000_000)) as i64);
                fractions.push(nanos.rem_euclid(1_000_000_000) as i32);
            }
            None => {
                epochs.push(0);
                fractions.push(0);
            }
        }
    }
    let epochs = Int64Array::from(epochs);
    let fractions = Int32Array::from(fractions);

    if column.wire_type == "timestamp_tz" {
        let timezone = match offset {
            Some(offset) if offset.len() == length => {
                let offset = cast(offset, &DataType::Int32)?;
                let offset = offset
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| {
                        EmulatorError::Unsupported(
                            "timestamp_tz offset is not an Int32 array".to_string(),
                        )
                    })?;
                Arc::new(Int32Array::from(
                    offset
                        .iter()
                        .map(|value| value.map(|value| value + 1440))
                        .collect::<Vec<_>>(),
                )) as ArrayRef
            }
            _ => Arc::new(Int32Array::from(vec![1440; length])) as ArrayRef,
        };
        let fields = Fields::from(vec![
            Field::new("epoch", DataType::Int64, false),
            Field::new("fraction", DataType::Int32, false),
            Field::new("timezone", DataType::Int32, false),
        ]);
        Ok(Arc::new(StructArray::new(
            fields,
            vec![Arc::new(epochs), Arc::new(fractions), timezone],
            nulls,
        )))
    } else {
        let fields = Fields::from(vec![
            Field::new("epoch", DataType::Int64, false),
            Field::new("fraction", DataType::Int32, false),
        ]);
        Ok(Arc::new(StructArray::new(
            fields,
            vec![Arc::new(epochs), Arc::new(fractions)],
            nulls,
        )))
    }
}

/// The nanoseconds an instant in `array` carries, scaled to `i128`.
///
/// The array's own unit is what the value holds; scaling to nanoseconds in a
/// wider integer keeps a year-1 value exact, where the `i64` a nanosecond
/// timestamp is built from cannot. A microsecond array therefore reports the
/// value it has, with the seventh to ninth digits zero.
fn timestamp_nanoseconds(array: &ArrayRef, row: usize) -> Result<Option<i128>, EmulatorError> {
    if array.is_null(row) {
        return Ok(None);
    }
    let scale: i128 = match array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => 1_000_000_000,
        DataType::Timestamp(TimeUnit::Millisecond, _) => 1_000_000,
        DataType::Timestamp(TimeUnit::Microsecond, _) => 1_000,
        DataType::Timestamp(TimeUnit::Nanosecond, _) => 1,
        other => {
            return Err(EmulatorError::Unsupported(format!(
                "timestamp value could not be converted: {other}"
            )));
        }
    };
    let unsupported =
        || EmulatorError::Unsupported("timestamp value could not be converted".to_string());
    let raw = match array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => array
            .as_any()
            .downcast_ref::<TimestampSecondArray>()
            .ok_or_else(unsupported)?
            .value(row),
        DataType::Timestamp(TimeUnit::Millisecond, _) => array
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .ok_or_else(unsupported)?
            .value(row),
        DataType::Timestamp(TimeUnit::Microsecond, _) => array
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(unsupported)?
            .value(row),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => array
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .ok_or_else(unsupported)?
            .value(row),
        other => {
            return Err(EmulatorError::Unsupported(format!(
                "timestamp value could not be converted: {other}"
            )));
        }
    };
    Ok(Some(i128::from(raw) * scale))
}

/// A timestamp column whose wire form is an integer count of `10^scale` units.
fn timestamp_to_int64(column: &ResultColumn, array: ArrayRef) -> Result<ArrayRef, EmulatorError> {
    let units = 10_i128.pow(column.scale as u32);
    let mut output: Vec<Option<i64>> = Vec::with_capacity(array.len());
    for row in 0..array.len() {
        output.push(
            timestamp_nanoseconds(&array, row)?.map(|nanos| (nanos * units / 1_000_000_000) as i64),
        );
    }
    Ok(Arc::new(Int64Array::from(output)))
}

fn time_to_int64(column: &ResultColumn, array: ArrayRef) -> Result<ArrayRef, EmulatorError> {
    let units = 10_i128.pow(column.scale as u32);
    let convert = |nanos: i64| -> i64 { (nanos as i128 * units / 1_000_000_000) as i64 };
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        let mut output: Vec<Option<i64>> = Vec::with_capacity(values.len());
        for index in 0..values.len() {
            if values.is_null(index) {
                output.push(None);
            } else {
                output.push(parse_time_nanos(values.value(index)).map(convert));
            }
        }
        return Ok(Arc::new(Int64Array::from(output)));
    }
    if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        let mut output: Vec<Option<i64>> = Vec::with_capacity(values.len());
        for index in 0..values.len() {
            if values.is_null(index) {
                output.push(None);
            } else {
                output.push(parse_time_nanos(values.value(index)).map(convert));
            }
        }
        return Ok(Arc::new(Int64Array::from(output)));
    }
    // `values()` reads the raw buffer and ignores the null bitmap, which turns a
    // NULL time into midnight. Every branch below has to respect it.
    if let Some(values) = array.as_any().downcast_ref::<Time64MicrosecondArray>() {
        let mut output: Vec<Option<i64>> = Vec::with_capacity(values.len());
        for index in 0..values.len() {
            output.push((!values.is_null(index)).then(|| convert(values.value(index) * 1_000)));
        }
        return Ok(Arc::new(Int64Array::from(output)));
    }
    if let Some(values) = array.as_any().downcast_ref::<Time64NanosecondArray>() {
        let mut output: Vec<Option<i64>> = Vec::with_capacity(values.len());
        for index in 0..values.len() {
            output.push((!values.is_null(index)).then(|| convert(values.value(index))));
        }
        return Ok(Arc::new(Int64Array::from(output)));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        let mut output: Vec<Option<i64>> = Vec::with_capacity(values.len());
        for index in 0..values.len() {
            output.push((!values.is_null(index)).then(|| convert(values.value(index))));
        }
        return Ok(Arc::new(Int64Array::from(output)));
    }
    Ok(cast(&array, &DataType::Int64)?)
}

pub fn wire_rowset(result: &QueryResult) -> Result<Vec<Vec<Value>>, EmulatorError> {
    check_supported_columns(&result.columns)?;
    let mut rows = Vec::with_capacity(result.num_rows());
    for batch in &result.batches {
        for row in 0..batch.num_rows() {
            let mut values = Vec::with_capacity(result.columns.len());
            for (index, column) in result.columns.iter().enumerate() {
                values.push(wire_cell(batch.column(index), row, column));
            }
            rows.push(values);
        }
    }
    Ok(rows)
}

fn wire_cell(array: &ArrayRef, row: usize, column: &ResultColumn) -> Value {
    // A `Null`-typed column (`SELECT NULL`, or a user-defined function whose
    // body is `NULL`) is every row NULL; its `ResultColumn` is `text`, so the
    // text branch below would otherwise stringify the array itself.
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Value::Null;
    }
    match column.wire_type.as_str() {
        "fixed" => json!(fixed_text(array, row, column.scale)),
        "real" => json!(real_text(array, row)),
        "boolean" => {
            json!(if boolean_value(array, row) { "1" } else { "0" })
        }
        "date" => json!(date_days(array, row).to_string()),
        "time" => json!(time_seconds(array, row)),
        "timestamp_ntz" => json!(timestamp_wire(array, row, false)),
        "timestamp_tz" | "timestamp_ltz" => json!(timestamp_wire(array, row, true)),
        "binary" => json!(binary_hex(array, row)),
        "variant" | "object" | "array" => json!(json::display_text(&string_value(array, row))),
        _ => json!(string_value(array, row)),
    }
}

fn fixed_text(array: &ArrayRef, row: usize, scale: u8) -> String {
    if let Some(values) = array.as_any().downcast_ref::<Decimal128Array>() {
        let value = values.value(row);
        return if scale == 0 {
            value.to_string()
        } else {
            format_decimal(value, scale)
        };
    }
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        return values.value(row).to_string();
    }
    if let Some(values) = array.as_any().downcast_ref::<UInt64Array>() {
        return values.value(row).to_string();
    }
    if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
        return values.value(row).to_string();
    }
    if let Some(values) = array.as_any().downcast_ref::<Int16Array>() {
        return values.value(row).to_string();
    }
    if let Some(values) = array.as_any().downcast_ref::<Int8Array>() {
        return values.value(row).to_string();
    }
    string_value(array, row)
}

fn format_decimal(value: i128, scale: u8) -> String {
    let negative = value < 0;
    let absolute = value.unsigned_abs().to_string();
    let scale = scale as usize;
    let mut digits = absolute;
    if digits.len() <= scale {
        digits = format!("{}{}", "0".repeat(scale - digits.len() + 1), digits);
    }
    let split = digits.len() - scale;
    let formatted = format!("{}.{}", &digits[..split], &digits[split..]);
    if negative {
        format!("-{formatted}")
    } else {
        formatted
    }
}

fn real_text(array: &ArrayRef, row: usize) -> String {
    if let Some(values) = array.as_any().downcast_ref::<Float64Array>() {
        return format!("{}", values.value(row));
    }
    if let Some(values) = array.as_any().downcast_ref::<Float32Array>() {
        return format!("{}", values.value(row));
    }
    string_value(array, row)
}

fn boolean_value(array: &ArrayRef, row: usize) -> bool {
    array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .map(|values| values.value(row))
        .unwrap_or(false)
}

fn date_days(array: &ArrayRef, row: usize) -> i64 {
    if let Some(values) = array.as_any().downcast_ref::<Date32Array>() {
        return values.value(row) as i64;
    }
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        return values.value(row);
    }
    string_value(array, row).parse::<i64>().unwrap_or(0)
}

fn time_nanos(array: &ArrayRef, row: usize) -> Option<i64> {
    if let Some(values) = array.as_any().downcast_ref::<Time64NanosecondArray>() {
        return Some(values.value(row));
    }
    if let Some(values) = array.as_any().downcast_ref::<Time64MicrosecondArray>() {
        return Some(values.value(row).saturating_mul(1_000));
    }
    if let Some(values) = array.as_any().downcast_ref::<Time32SecondArray>() {
        return Some((values.value(row) as i64).saturating_mul(1_000_000_000));
    }
    if let Some(values) = array.as_any().downcast_ref::<Time32MillisecondArray>() {
        return Some((values.value(row) as i64).saturating_mul(1_000_000));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        return Some(values.value(row));
    }
    string_opt(array, row).and_then(parse_time_nanos)
}

fn time_seconds(array: &ArrayRef, row: usize) -> String {
    if let Some(nanos) = time_nanos(array, row) {
        return nanos.div_euclid(1_000_000_000).to_string();
    }
    string_value(array, row)
}

fn timestamp_wire(array: &ArrayRef, row: usize, with_timezone: bool) -> String {
    if let Some(values) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        return format_timestamp_micros(values.value(row), with_timezone);
    }
    if let Some(values) = array.as_any().downcast_ref::<TimestampNanosecondArray>() {
        return format_timestamp_micros(values.value(row) / 1_000, with_timezone);
    }
    if let Some(values) = array.as_any().downcast_ref::<TimestampMillisecondArray>() {
        return format_timestamp_micros(values.value(row) * 1_000, with_timezone);
    }
    if let Some(values) = array.as_any().downcast_ref::<TimestampSecondArray>() {
        return format_timestamp_micros(values.value(row) * 1_000_000, with_timezone);
    }
    string_value(array, row)
}

fn format_timestamp_micros(micros: i64, with_timezone: bool) -> String {
    let seconds = micros.div_euclid(1_000_000);
    let fraction = micros.rem_euclid(1_000_000);
    if with_timezone {
        format!("{seconds}.{fraction:06} 1440")
    } else {
        format!("{seconds}.{fraction:06}")
    }
}

fn string_opt(array: &ArrayRef, row: usize) -> Option<&str> {
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        return Some(values.value(row));
    }
    if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        return Some(values.value(row));
    }
    if let Some(values) = array.as_any().downcast_ref::<LargeStringArray>() {
        return Some(values.value(row));
    }
    None
}

fn binary_hex(array: &ArrayRef, row: usize) -> String {
    binary_text(array, row, BinaryOutput::Hex)
}

/// A binary cell in the text rowset, in the requested `BINARY_OUTPUT_FORMAT`.
///
/// `HEX` and `BASE64` are the only documented values; a column that is not a
/// binary array falls back to its text rendering, as `HEX` always did.
fn binary_text(array: &ArrayRef, row: usize, format: BinaryOutput) -> String {
    let bytes = if let Some(values) = array.as_any().downcast_ref::<BinaryArray>() {
        values.value(row)
    } else if let Some(values) = array.as_any().downcast_ref::<BinaryViewArray>() {
        values.value(row)
    } else if let Some(values) = array.as_any().downcast_ref::<LargeBinaryArray>() {
        values.value(row)
    } else {
        return string_value(array, row);
    };
    format.encode(bytes)
}

fn string_value(array: &ArrayRef, row: usize) -> String {
    if matches!(array.data_type(), DataType::Null) {
        return String::new();
    }
    if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
        return values.value(row).to_string();
    }
    if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
        return values.value(row).to_string();
    }
    if let Some(values) = array.as_any().downcast_ref::<LargeStringArray>() {
        return values.value(row).to_string();
    }
    format!("{array:?}")
}

/// The output formats a result renders with, parsed once per query.
struct RenderFormats {
    date: Format,
    time: Format,
    timestamp_ntz: Format,
    timestamp_ltz: Format,
    timestamp_tz: Format,
    binary: BinaryOutput,
}

impl RenderFormats {
    fn resolve(settings: Option<&DateTimeSettings>) -> Self {
        let defaults = DateTimeSettings::default();
        let settings = settings.unwrap_or(&defaults);
        let parse = |text: &str, fallback: &str| {
            Format::parse(text).unwrap_or_else(|_| {
                Format::parse(fallback).expect("the built-in default formats parse")
            })
        };
        Self {
            date: parse(
                &settings.date_output,
                crate::engine::dt_format::DATE_OUTPUT_FORMAT,
            ),
            time: parse(
                &settings.time_output,
                crate::engine::dt_format::TIME_OUTPUT_FORMAT,
            ),
            timestamp_ntz: parse(
                settings.timestamp_output("timestamp_ntz"),
                crate::engine::dt_format::TIMESTAMP_NTZ_OUTPUT_FORMAT,
            ),
            timestamp_ltz: parse(
                settings.timestamp_output("timestamp_ltz"),
                crate::engine::dt_format::TIMESTAMP_OUTPUT_FORMAT,
            ),
            timestamp_tz: parse(
                settings.timestamp_output("timestamp_tz"),
                crate::engine::dt_format::TIMESTAMP_OUTPUT_FORMAT,
            ),
            binary: settings.binary_output,
        }
    }

    fn for_wire_type(&self, wire_type: &str) -> &Format {
        match wire_type {
            "timestamp_ltz" => &self.timestamp_ltz,
            "timestamp_tz" => &self.timestamp_tz,
            _ => &self.timestamp_ntz,
        }
    }
}

pub fn sql_api_data(result: &QueryResult) -> Result<Vec<Vec<Value>>, EmulatorError> {
    check_supported_columns(&result.columns)?;
    let formats = RenderFormats::resolve(result.date_time.as_ref());
    let mut rows = Vec::with_capacity(result.num_rows());
    for batch in &result.batches {
        for row in 0..batch.num_rows() {
            let mut values = Vec::with_capacity(result.columns.len());
            for (index, column) in result.columns.iter().enumerate() {
                values.push(sql_api_cell(
                    batch.column(index),
                    row,
                    column,
                    result.tz_offsets.get(&index),
                    result.timezone.as_deref(),
                    &formats,
                ));
            }
            rows.push(values);
        }
    }
    Ok(rows)
}

fn sql_api_cell(
    array: &ArrayRef,
    row: usize,
    column: &ResultColumn,
    offset: Option<&ArrayRef>,
    session_timezone: Option<&str>,
    formats: &RenderFormats,
) -> Value {
    // A `Null`-typed column is all NULL (`SELECT NULL`, or a user-defined
    // function whose body is `NULL`); its ResultColumn is `text`, so without
    // this the text branch would stringify the array itself.
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        return Value::Null;
    }
    match column.wire_type.as_str() {
        "fixed" => {
            if column.scale == 0 {
                if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
                    return json!(values.value(row));
                }
                if let Some(values) = array.as_any().downcast_ref::<UInt64Array>() {
                    return json!(values.value(row));
                }
                if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
                    return json!(values.value(row));
                }
                if let Some(values) = array.as_any().downcast_ref::<Decimal128Array>() {
                    let value = values.value(row);
                    if let Ok(value) = i64::try_from(value) {
                        return json!(value);
                    }
                }
            }
            json!(fixed_text(array, row, column.scale))
        }
        "real" => json!(real_text(array, row).parse::<f64>().unwrap_or(0.0)),
        "boolean" => json!(boolean_value(array, row)),
        "date" => json!(date_iso(array, row, &formats.date)),
        "time" => json!(time_iso(array, row, &formats.time)),
        "timestamp_ntz" | "timestamp_tz" | "timestamp_ltz" => {
            json!(timestamp_iso(
                array,
                row,
                &column.wire_type,
                offset,
                session_timezone,
                formats.for_wire_type(&column.wire_type)
            ))
        }
        "binary" => json!(binary_text(array, row, formats.binary)),
        "variant" | "object" | "array" => {
            let text = json::display_text(&string_value(array, row));
            serde_json::from_str(&text).unwrap_or(Value::String(text))
        }
        _ => json!(string_value(array, row)),
    }
}

fn date_iso(array: &ArrayRef, row: usize, format: &Format) -> String {
    let days = date_days(array, row);
    let date = chrono::DateTime::from_timestamp(days * 86_400, 0)
        .map(|value| value.date_naive())
        .unwrap_or_default();
    format.render(Some(date), None, None)
}

fn time_iso(array: &ArrayRef, row: usize, format: &Format) -> String {
    if string_opt(array, row).is_some() {
        return string_value(array, row);
    }
    let nanos = time_nanos(array, row).unwrap_or(0);
    let seconds = u32::try_from(nanos.div_euclid(1_000_000_000)).unwrap_or(0);
    let nanos_of_second = u32::try_from(nanos.rem_euclid(1_000_000_000)).unwrap_or(0);
    let time = chrono::NaiveTime::from_num_seconds_from_midnight_opt(seconds, nanos_of_second)
        .unwrap_or_default();
    format.render(None, Some(time), None)
}

fn timestamp_iso(
    array: &ArrayRef,
    row: usize,
    wire_type: &str,
    offset: Option<&ArrayRef>,
    session_timezone: Option<&str>,
    format: &Format,
) -> String {
    let micros = if let Some(values) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        values.value(row)
    } else if let Some(values) = array.as_any().downcast_ref::<TimestampNanosecondArray>() {
        values.value(row) / 1_000
    } else if let Some(values) = array.as_any().downcast_ref::<TimestampMillisecondArray>() {
        values.value(row) * 1_000
    } else if let Some(values) = array.as_any().downcast_ref::<TimestampSecondArray>() {
        values.value(row) * 1_000_000
    } else {
        return string_value(array, row);
    };
    let instant = chrono::DateTime::from_timestamp(
        micros.div_euclid(1_000_000),
        (micros.rem_euclid(1_000_000) * 1_000) as u32,
    )
    .unwrap_or_default();
    // The wallclock each wire type shows, plus the offset its format may render.
    let (local, display_offset) = match wire_type {
        "timestamp_tz" => {
            let minutes = offset
                .and_then(|offset| offset_minutes(offset, row))
                .unwrap_or(0);
            (
                (instant + chrono::Duration::minutes(i64::from(minutes))).naive_utc(),
                Some(minutes),
            )
        }
        "timestamp_ltz" => {
            let zone = session_timezone
                .and_then(|zone| zone.parse::<chrono_tz::Tz>().ok())
                .unwrap_or(chrono_tz::UTC);
            let local = instant.with_timezone(&zone);
            (
                local.naive_local(),
                Some(local.offset().fix().local_minus_utc() / 60),
            )
        }
        _ => (instant.naive_utc(), None),
    };
    format.render(Some(local.date()), Some(local.time()), display_offset)
}

fn offset_minutes(offset: &ArrayRef, row: usize) -> Option<i32> {
    if let Some(values) = offset.as_any().downcast_ref::<Int32Array>() {
        return (!values.is_null(row)).then(|| values.value(row));
    }
    if let Some(values) = offset.as_any().downcast_ref::<Int64Array>() {
        return (!values.is_null(row)).then(|| values.value(row) as i32);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{NullArray, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    /// A `NULL`-typed column is every row NULL. Its wire type is `text`, so the
    /// text branch must not stringify the array itself: a client would receive the
    /// literal `NullArray(1)` for `SELECT NULL`.
    #[test]
    fn a_null_typed_column_ships_json_nulls() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Null, true)]));
        let array: ArrayRef = Arc::new(NullArray::new(2));
        let batch = RecordBatch::try_new(schema, vec![array]).expect("a valid batch");
        let columns = vec![ResultColumn::from_arrow("v", &DataType::Null, true)];
        let result = QueryResult::new(
            "handle".to_string(),
            crate::model::result::StatementKind::Select,
            columns,
            vec![batch],
        );
        let rows = sql_api_data(&result).expect("the result encodes");
        assert_eq!(
            rows,
            vec![vec![serde_json::Value::Null], vec![serde_json::Value::Null]]
        );
    }

    /// A zero-row result must still ship its schema: the connector's arrow reader
    /// builds the result schema from this stream, and an empty body fails with
    /// "must either specify a row count or at least one column" (an empty body
    /// from a 0-row `SHOW TABLES` breaks every client).
    #[test]
    fn empty_result_still_carries_its_schema() {
        let names = ["name", "database_name", "schema_name"];
        let fields = names
            .iter()
            .map(|name| Field::new(*name, DataType::Utf8, true))
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(fields));
        let arrays = names
            .iter()
            .map(|_| Arc::new(StringArray::from(Vec::<String>::new())) as ArrayRef)
            .collect::<Vec<_>>();
        let batch = datafusion::arrow::array::RecordBatch::try_new(Arc::clone(&schema), arrays)
            .expect("empty batch");
        let columns = names
            .iter()
            .map(|name| ResultColumn::from_arrow(name, &DataType::Utf8, true))
            .collect();
        let result = QueryResult::new(
            "handle".to_string(),
            crate::model::result::StatementKind::Show,
            columns,
            vec![batch],
        );

        let encoded = encode_arrow(&result).expect("a zero-row result encodes");
        assert!(!encoded.is_empty(), "the stream must carry the schema");

        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .expect("base64");
        let reader = datafusion::arrow::ipc::reader::StreamReader::try_new(
            std::io::Cursor::new(bytes),
            None,
        )
        .expect("valid ipc stream");
        assert_eq!(reader.schema().fields().len(), names.len());
        assert_eq!(
            reader
                .schema()
                .field(0)
                .metadata()
                .get("logicalType")
                .map(String::as_str),
            Some("TEXT")
        );
    }

    #[test]
    fn geospatial_arrow_columns_carry_the_text_logical_type() {
        // The row type stays GEOGRAPHY/GEOMETRY, while the Arrow field uses the
        // text logical type: the connector's nanoarrow reader decodes the
        // geospatial cell through its text path and otherwise aborts on a row.
        for (wire, name) in [("geography", "g"), ("geometry", "h")] {
            let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Utf8, true)]));
            let array: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>]));
            let batch = RecordBatch::try_new(schema, vec![array]).expect("a valid batch");
            let mut column = ResultColumn::from_arrow(name, &DataType::Utf8, true);
            column.wire_type = wire.to_string();
            let result = QueryResult::new(
                "handle".to_string(),
                crate::model::result::StatementKind::Select,
                vec![column],
                vec![batch],
            );
            let encoded = encode_arrow(&result).expect("a geospatial result encodes");
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .expect("base64");
            let reader = datafusion::arrow::ipc::reader::StreamReader::try_new(
                std::io::Cursor::new(bytes),
                None,
            )
            .expect("valid ipc stream");
            assert_eq!(
                reader
                    .schema()
                    .field(0)
                    .metadata()
                    .get("logicalType")
                    .map(String::as_str),
                Some("TEXT"),
                "{wire}"
            );
        }
    }

    #[test]
    fn variant_wire_and_arrow_drop_the_internal_type_tag() {
        let tagged =
            crate::model::json::tagged_string(crate::model::json::VariantTag::Date, "2024-10-10");
        let array: ArrayRef = Arc::new(StringArray::from(vec![
            serde_json::to_string(&tagged).expect("json string"),
            "\"plain\"".to_string(),
        ]));
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(schema, vec![array]).expect("a valid batch");
        let mut column = ResultColumn::from_arrow("v", &DataType::Utf8, true);
        column.wire_type = "variant".to_string();
        let result = QueryResult::new(
            "handle".to_string(),
            crate::model::result::StatementKind::Select,
            vec![column],
            vec![batch],
        );
        let rows = sql_api_data(&result).expect("the result encodes");
        assert_eq!(rows, vec![vec![json!("2024-10-10")], vec![json!("plain")],]);
        let classic = wire_rowset(&result).expect("classic rows");
        assert_eq!(
            classic,
            vec![vec![json!("\"2024-10-10\"")], vec![json!("\"plain\"")],]
        );
        let encoded = encode_arrow(&result).expect("encodes");
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .expect("base64");
        let mut reader = datafusion::arrow::ipc::reader::StreamReader::try_new(
            std::io::Cursor::new(bytes),
            None,
        )
        .expect("valid ipc stream");
        let batch = reader.next().expect("a batch").expect("readable");
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string column");
        assert_eq!(values.value(0), "\"2024-10-10\"");
        assert_eq!(values.value(1), "\"plain\"");
    }

    #[test]
    fn result_without_batches_still_carries_its_schema() {
        let columns = vec![ResultColumn::from_arrow("x", &DataType::Utf8, true)];
        let result = QueryResult::new(
            "handle".to_string(),
            crate::model::result::StatementKind::Select,
            columns,
            Vec::new(),
        );
        let encoded = encode_arrow(&result).expect("encodes");
        assert!(!encoded.is_empty());
    }

    /// An Arrow type with no Snowflake value is refused by name; it must not
    /// reach a text column, where Arrow's cast renders it as `PT86400S`.
    #[test]
    fn an_unmapped_arrow_column_is_refused_by_name() {
        let duration = DataType::Duration(TimeUnit::Microsecond);
        let array: ArrayRef = Arc::new(datafusion::arrow::array::DurationMicrosecondArray::from(
            vec![Some(86_400_000_000_i64)],
        ));
        let schema = Arc::new(Schema::new(vec![Field::new("v", duration.clone(), true)]));
        let batch = RecordBatch::try_new(schema, vec![array.clone()]).expect("a valid batch");
        let column = ResultColumn::from_arrow("v", &duration, true);
        assert_eq!(column.wire_type, "unsupported");
        let result = QueryResult::new(
            "handle".to_string(),
            crate::model::result::StatementKind::Select,
            vec![column],
            vec![batch],
        );
        for error in [
            encode_arrow(&result).expect_err("arrow encoding refuses Duration"),
            wire_rowset(&result).expect_err("rowset refuses Duration"),
            sql_api_data(&result).expect_err("SQL API refuses Duration"),
        ] {
            assert!(error.to_string().contains("Duration"), "{error}");
        }
        let error = cast_to_utf8(array).expect_err("a Duration is not text");
        assert!(error.to_string().contains("Duration"), "{error}");
    }
}
