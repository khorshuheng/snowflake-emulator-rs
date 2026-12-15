use std::sync::LazyLock;

use super::ast_helpers::function_expr;
use chrono::{Datelike, Days, Duration, Months, Offset, TimeZone, Timelike, Utc};
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, Date32Array, Int32Array, Int64Array, StringArray,
    StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TzFunction {
    Extract,
    TimezoneHour,
    TimezoneMinute,
    ToNtz,
    /// Wallclock → UTC instant: the inverse of [`Self::ToNtz`].
    ToInstant,
    ToDate,
    DateTrunc,
    DateAdd,
    DateDiff,
    ToChar,
    FromParts,
    NtzOffset,
    BinaryFromHex,
}

impl TzFunction {
    pub fn name(self) -> &'static str {
        match self {
            Self::Extract => "sf_tz_extract",
            Self::TimezoneHour => "sf_tz_timezone_hour",
            Self::TimezoneMinute => "sf_tz_timezone_minute",
            Self::ToNtz => "sf_tz_to_ntz",
            Self::ToInstant => "sf_tz_to_instant",
            Self::ToDate => "sf_tz_to_date",
            Self::DateTrunc => "sf_tz_date_trunc",
            Self::DateAdd => "sf_tz_dateadd",
            Self::DateDiff => "sf_tz_datediff",
            Self::ToChar => "sf_tz_to_char",
            Self::FromParts => "sf_tz_from_parts",
            Self::NtzOffset => "sf_tz_ntz_offset",
            Self::BinaryFromHex => "sf_binary_from_hex",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TzUdf {
    pub function: TzFunction,
}

impl ScalarUDFImpl for TzUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(match self.function {
            TzFunction::Extract
            | TzFunction::TimezoneHour
            | TzFunction::TimezoneMinute
            | TzFunction::DateDiff
            | TzFunction::NtzOffset => DataType::Int64,
            TzFunction::ToNtz => DataType::Timestamp(TimeUnit::Microsecond, None),
            TzFunction::ToInstant => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            TzFunction::ToDate => DataType::Date32,
            TzFunction::DateTrunc | TzFunction::DateAdd | TzFunction::FromParts => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            TzFunction::ToChar => DataType::Utf8,
            TzFunction::BinaryFromHex => DataType::Binary,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let length = args.number_rows;
        match self.function {
            TzFunction::Extract => {
                let instants = timestamp_micros(&arrays[0])?;
                let offsets = int_values(&arrays[1])?;
                let parts = string_values(&arrays[2])?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(
                        match (instants[index], offsets[index], parts[index].as_deref()) {
                            (Some(instant), Some(offset), Some(part)) => {
                                Some(extract_part(instant, offset, part))
                            }
                            _ => None,
                        },
                    );
                }
                Ok(ColumnarValue::Array(std::sync::Arc::new(Int64Array::from(
                    output,
                ))))
            }
            TzFunction::TimezoneHour => {
                let offsets = int_values(&arrays[0])?;
                Ok(ColumnarValue::Array(std::sync::Arc::new(Int64Array::from(
                    offsets
                        .iter()
                        .map(|value| value.map(|value| value / 60))
                        .collect::<Vec<_>>(),
                ))))
            }
            TzFunction::TimezoneMinute => {
                let offsets = int_values(&arrays[0])?;
                Ok(ColumnarValue::Array(std::sync::Arc::new(Int64Array::from(
                    offsets
                        .iter()
                        .map(|value| value.map(|value| value % 60))
                        .collect::<Vec<_>>(),
                ))))
            }
            TzFunction::ToInstant => {
                let wallclocks = timestamp_micros(&arrays[0])?;
                let offsets = int_values(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(match (wallclocks[index], offsets[index]) {
                        (Some(wallclock), Some(offset)) => {
                            // `timestamp_micros` reads a naive timestamp as UTC.
                            Some(wallclock.saturating_sub(offset.saturating_mul(60_000_000)))
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(std::sync::Arc::new(
                    TimestampMicrosecondArray::from(output).with_timezone("UTC"),
                )))
            }
            TzFunction::ToNtz => {
                let instants = timestamp_micros(&arrays[0])?;
                let offsets = int_values(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(match (instants[index], offsets[index]) {
                        (Some(instant), Some(offset)) => Some(local_micros(instant, offset)),
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(std::sync::Arc::new(
                    TimestampMicrosecondArray::from(output),
                )))
            }
            TzFunction::ToDate => {
                let instants = timestamp_micros(&arrays[0])?;
                let offsets = int_values(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(match (instants[index], offsets[index]) {
                        (Some(instant), Some(offset)) => {
                            Some((local_micros(instant, offset).div_euclid(86_400_000_000)) as i32)
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(std::sync::Arc::new(
                    Date32Array::from(output),
                )))
            }
            TzFunction::DateTrunc => {
                let instants = timestamp_micros(&arrays[0])?;
                let offsets = int_values(&arrays[1])?;
                let parts = string_values(&arrays[2])?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(
                        match (instants[index], offsets[index], parts[index].as_deref()) {
                            (Some(instant), Some(offset), Some(part)) => {
                                Some(truncate_part(instant, offset, part))
                            }
                            _ => None,
                        },
                    );
                }
                Ok(timestamp_micros_array(output))
            }
            TzFunction::DateAdd => {
                let instants = timestamp_micros(&arrays[0])?;
                let offsets = int_values(&arrays[1])?;
                let parts = string_values(&arrays[2])?;
                let amounts = int64_values(&arrays[3])?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(
                        match (
                            instants[index],
                            offsets[index],
                            parts[index].as_deref(),
                            amounts[index],
                        ) {
                            (Some(instant), Some(offset), Some(part), Some(amount)) => {
                                Some(add_part(instant, offset, part, amount))
                            }
                            _ => None,
                        },
                    );
                }
                Ok(timestamp_micros_array(output))
            }
            TzFunction::DateDiff => {
                let parts = string_values(&arrays[0])?;
                let instants1 = timestamp_micros(&arrays[1])?;
                let offsets1 = int_values(&arrays[2])?;
                let instants2 = timestamp_micros(&arrays[3])?;
                let offsets2 = int_values(&arrays[4])?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(
                        match (
                            parts[index].as_deref(),
                            instants1[index],
                            offsets1[index],
                            instants2[index],
                            offsets2[index],
                        ) {
                            (
                                Some(part),
                                Some(instant1),
                                Some(offset1),
                                Some(instant2),
                                Some(offset2),
                            ) => Some(diff_part(part, instant1, offset1, instant2, offset2)),
                            _ => None,
                        },
                    );
                }
                Ok(ColumnarValue::Array(std::sync::Arc::new(Int64Array::from(
                    output,
                ))))
            }
            TzFunction::ToChar => {
                let instants = timestamp_micros(&arrays[0])?;
                let offsets = int_values(&arrays[1])?;
                let formats = string_values(&arrays[2])?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(match (instants[index], offsets[index]) {
                        (Some(instant), Some(offset)) => {
                            Some(format_timestamp(instant, offset, formats[index].as_deref()))
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(std::sync::Arc::new(
                    StringArray::from(output),
                )))
            }
            TzFunction::FromParts => {
                let instants = timestamp_micros(&arrays[0])?;
                Ok(timestamp_micros_array(instants))
            }
            TzFunction::BinaryFromHex => {
                // A value that is already binary is written as it is; a text
                // value is the hex spelling (`BINARY_INPUT_FORMAT` default), so
                // the cast can wrap every value written to a `BINARY` column.
                if matches!(
                    arrays[0].data_type(),
                    DataType::Binary | DataType::LargeBinary | DataType::BinaryView
                ) {
                    let values = datafusion::arrow::compute::cast(&arrays[0], &DataType::Binary)?;
                    return Ok(ColumnarValue::Array(values));
                }
                let values = string_values(&arrays[0])?;
                let mut output = Vec::with_capacity(length);
                for value in values {
                    output.push(match value {
                        Some(text) => Some(hex::decode(&text).map_err(|error| {
                            DataFusionError::Execution(format!(
                                "not a legal hex-encoded value: '{text}' ({error})"
                            ))
                        })?),
                        None => None,
                    });
                }
                let values = output
                    .iter()
                    .map(|value| value.as_deref())
                    .collect::<Vec<Option<&[u8]>>>();
                Ok(ColumnarValue::Array(std::sync::Arc::new(
                    BinaryArray::from(values),
                )))
            }
            TzFunction::NtzOffset => {
                let instants = timestamp_micros(&arrays[0])?;
                let zones = string_values(&arrays[1])?;
                let mut output = Vec::with_capacity(length);
                for index in 0..length {
                    output.push(match (instants[index], zones[index].as_deref()) {
                        (Some(instant), Some(zone)) => {
                            chrono::DateTime::from_timestamp_micros(instant).and_then(|instant| {
                                zone.parse::<chrono_tz::Tz>().ok().map(|zone| {
                                    instant
                                        .with_timezone(&zone)
                                        .offset()
                                        .fix()
                                        .local_minus_utc()
                                        as i64
                                        / 60
                                })
                            })
                        }
                        _ => None,
                    });
                }
                Ok(ColumnarValue::Array(std::sync::Arc::new(Int64Array::from(
                    output,
                ))))
            }
        }
    }
}

fn timestamp_micros_array(values: Vec<Option<i64>>) -> ColumnarValue {
    ColumnarValue::Array(std::sync::Arc::new(
        TimestampMicrosecondArray::from(values).with_timezone("UTC"),
    ))
}

/// The UTC instant each row of a timestamp array holds, in microseconds.
///
/// Microseconds, not nanoseconds: an `i64` nanosecond count spans 1677-09-21 to
/// 2262-04-11, and a `TIMESTAMP_TZ`/`TIMESTAMP_LTZ` value has to reach year 1.
fn timestamp_micros(array: &ArrayRef) -> Result<Vec<Option<i64>>> {
    match array.data_type() {
        DataType::Timestamp(unit, _) => {
            let mut values = Vec::with_capacity(array.len());
            match unit {
                TimeUnit::Second => {
                    let array = array
                        .as_any()
                        .downcast_ref::<TimestampSecondArray>()
                        .ok_or_else(|| cast_error("timestamp second"))?;
                    for index in 0..array.len() {
                        values.push(
                            (!array.is_null(index))
                                .then(|| array.value(index).saturating_mul(1_000_000)),
                        );
                    }
                }
                TimeUnit::Millisecond => {
                    let array = array
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .ok_or_else(|| cast_error("timestamp millisecond"))?;
                    for index in 0..array.len() {
                        values.push(
                            (!array.is_null(index))
                                .then(|| array.value(index).saturating_mul(1_000)),
                        );
                    }
                }
                TimeUnit::Microsecond => {
                    let array = array
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .ok_or_else(|| cast_error("timestamp microsecond"))?;
                    for index in 0..array.len() {
                        values.push((!array.is_null(index)).then(|| array.value(index)));
                    }
                }
                TimeUnit::Nanosecond => {
                    let array = array
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .ok_or_else(|| cast_error("timestamp nanosecond"))?;
                    for index in 0..array.len() {
                        values.push(
                            (!array.is_null(index)).then(|| array.value(index).div_euclid(1_000)),
                        );
                    }
                }
            }
            Ok(values)
        }
        other => Err(DataFusionError::Plan(format!(
            "expected a timestamp argument, got {other}"
        ))),
    }
}

fn int_values(array: &ArrayRef) -> Result<Vec<Option<i64>>> {
    if let Some(array) = array.as_any().downcast_ref::<Int32Array>() {
        return Ok((0..array.len())
            .map(|index| (!array.is_null(index)).then(|| array.value(index) as i64))
            .collect());
    }
    if let Some(array) = array.as_any().downcast_ref::<Int64Array>() {
        return Ok((0..array.len())
            .map(|index| (!array.is_null(index)).then(|| array.value(index)))
            .collect());
    }
    Err(cast_error("integer offset"))
}

fn int64_values(array: &ArrayRef) -> Result<Vec<Option<i64>>> {
    let array = array
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| cast_error("int64 argument"))?;
    Ok((0..array.len())
        .map(|index| (!array.is_null(index)).then(|| array.value(index)))
        .collect())
}

fn string_values(array: &ArrayRef) -> Result<Vec<Option<String>>> {
    if array.data_type() == &DataType::Null {
        return Ok(vec![None; array.len()]);
    }
    if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
        return Ok((0..array.len())
            .map(|index| (!array.is_null(index)).then(|| array.value(index).to_string()))
            .collect());
    }
    if let Some(array) = array.as_any().downcast_ref::<StringViewArray>() {
        return Ok((0..array.len())
            .map(|index| (!array.is_null(index)).then(|| array.value(index).to_string()))
            .collect());
    }
    Err(cast_error("string argument"))
}

fn cast_error(name: &str) -> DataFusionError {
    DataFusionError::Plan(format!("could not read {name} argument"))
}

fn local_micros(instant_micros: i64, offset_minutes: i64) -> i64 {
    instant_micros.saturating_add(offset_minutes.saturating_mul(60_000_000))
}

fn extract_part(instant_micros: i64, offset_minutes: i64, part: &str) -> i64 {
    let Some(local) =
        chrono::DateTime::from_timestamp_micros(local_micros(instant_micros, offset_minutes))
    else {
        return 0;
    };
    match part.to_ascii_lowercase().as_str() {
        "year" | "yyyy" | "yy" => local.year() as i64,
        "quarter" | "q" => ((local.month0() / 3) + 1) as i64,
        "month" | "mm" => local.month() as i64,
        "week" | "weekofyear" => local.iso_week().week() as i64,
        "day" | "dd" => local.day() as i64,
        "dayofweek" | "dow" => local.weekday().num_days_from_sunday() as i64,
        "dayofyear" | "doy" => local.ordinal() as i64,
        "hour" | "hh" | "hh24" => local.hour() as i64,
        "minute" | "mi" => local.minute() as i64,
        "second" | "ss" => local.second() as i64,
        "millisecond" | "ms" => (local.nanosecond() / 1_000_000) as i64,
        "microsecond" | "us" => (local.nanosecond() / 1_000) as i64,
        "nanosecond" | "ns" => local.nanosecond() as i64,
        "epoch" | "epoch_second" => instant_micros.div_euclid(1_000_000),
        "timezone_hour" | "tzh" => offset_minutes / 60,
        "timezone_minute" | "tzm" => offset_minutes % 60,
        _ => 0,
    }
}

fn truncate_part(instant_micros: i64, offset_minutes: i64, part: &str) -> i64 {
    let Some(local) =
        chrono::DateTime::from_timestamp_micros(local_micros(instant_micros, offset_minutes))
    else {
        return instant_micros;
    };
    let truncated = match part.to_ascii_lowercase().as_str() {
        "year" => Utc
            .with_ymd_and_hms(local.year(), 1, 1, 0, 0, 0)
            .single()
            .unwrap_or(local),
        "quarter" => Utc
            .with_ymd_and_hms(local.year(), ((local.month0() / 3) * 3) + 1, 1, 0, 0, 0)
            .single()
            .unwrap_or(local),
        "month" => Utc
            .with_ymd_and_hms(local.year(), local.month(), 1, 0, 0, 0)
            .single()
            .unwrap_or(local),
        "week" => {
            let days = local.weekday().num_days_from_monday();
            let day = local
                .date_naive()
                .checked_sub_days(Days::new(days as u64))
                .unwrap_or(local.date_naive());
            day.and_hms_opt(0, 0, 0)
                .map(|value| value.and_utc())
                .unwrap_or(local)
        }
        "day" => local
            .date_naive()
            .and_hms_opt(0, 0, 0)
            .map(|value| value.and_utc())
            .unwrap_or(local),
        "hour" => local
            .date_naive()
            .and_hms_opt(local.hour(), 0, 0)
            .map(|value| value.and_utc())
            .unwrap_or(local),
        "minute" => local
            .date_naive()
            .and_hms_opt(local.hour(), local.minute(), 0)
            .map(|value| value.and_utc())
            .unwrap_or(local),
        "second" => local
            .date_naive()
            .and_hms_opt(local.hour(), local.minute(), local.second())
            .map(|value| value.and_utc())
            .unwrap_or(local),
        _ => local,
    };
    truncated
        .timestamp_micros()
        .saturating_sub(offset_minutes.saturating_mul(60_000_000))
}

fn add_part(instant_micros: i64, offset_minutes: i64, part: &str, amount: i64) -> i64 {
    let Some(local) =
        chrono::DateTime::from_timestamp_micros(local_micros(instant_micros, offset_minutes))
    else {
        return instant_micros;
    };
    let result = match part.to_ascii_lowercase().as_str() {
        "year" => amount
            .checked_mul(12)
            .and_then(|months| shift_months(local, months)),
        "quarter" => amount
            .checked_mul(3)
            .and_then(|months| shift_months(local, months)),
        "month" => shift_months(local, amount),
        "week" => amount
            .checked_mul(7)
            .and_then(|days| shift_days(local, days)),
        "day" => shift_days(local, amount),
        "hour" => Duration::try_hours(amount).and_then(|d| local.checked_add_signed(d)),
        "minute" => Duration::try_minutes(amount).and_then(|d| local.checked_add_signed(d)),
        "second" => Duration::try_seconds(amount).and_then(|d| local.checked_add_signed(d)),
        "millisecond" => {
            Duration::try_milliseconds(amount).and_then(|d| local.checked_add_signed(d))
        }
        "microsecond" => local.checked_add_signed(Duration::microseconds(amount)),
        "nanosecond" => local.checked_add_signed(Duration::nanoseconds(amount)),
        _ => Some(local),
    };
    result
        .map(|value| value.timestamp_micros())
        .unwrap_or(instant_micros)
        .saturating_sub(offset_minutes.saturating_mul(60_000_000))
}

fn shift_months(local: chrono::DateTime<Utc>, months: i64) -> Option<chrono::DateTime<Utc>> {
    let magnitude = u32::try_from(months.unsigned_abs()).ok()?;
    let delta = Months::new(magnitude);
    if months >= 0 {
        local.checked_add_months(delta)
    } else {
        local.checked_sub_months(delta)
    }
}

fn shift_days(local: chrono::DateTime<Utc>, days: i64) -> Option<chrono::DateTime<Utc>> {
    let magnitude = Days::new(days.unsigned_abs());
    if days >= 0 {
        local.checked_add_days(magnitude)
    } else {
        local.checked_sub_days(magnitude)
    }
}

fn diff_part(part: &str, instant1: i64, offset1: i64, instant2: i64, offset2: i64) -> i64 {
    let (Some(local1), Some(local2)) = (
        chrono::DateTime::from_timestamp_micros(local_micros(instant1, offset1)),
        chrono::DateTime::from_timestamp_micros(local_micros(instant2, offset2)),
    ) else {
        return 0;
    };
    match part.to_ascii_lowercase().as_str() {
        "year" => (local2.year() - local1.year()) as i64,
        "quarter" => {
            (((local2.year() * 4) + ((local2.month0() / 3) as i32))
                - ((local1.year() * 4) + ((local1.month0() / 3) as i32))) as i64
        }
        "month" => {
            (((local2.year() * 12) + local2.month() as i32)
                - ((local1.year() * 12) + local1.month() as i32)) as i64
        }
        "week" => (local2.date_naive() - local1.date_naive()).num_days() / 7,
        "day" => (local2.date_naive() - local1.date_naive()).num_days(),
        "hour" => (local2 - local1).num_hours(),
        "minute" => (local2 - local1).num_minutes(),
        "second" => (local2 - local1).num_seconds(),
        "millisecond" => (local2 - local1).num_milliseconds(),
        "microsecond" => (local2 - local1).num_microseconds().unwrap_or(0),
        "nanosecond" => (local2 - local1).num_nanoseconds().unwrap_or(0),
        _ => 0,
    }
}

pub(crate) fn format_timestamp(
    instant_micros: i64,
    offset_minutes: i64,
    format: Option<&str>,
) -> String {
    let local =
        chrono::DateTime::from_timestamp_micros(local_micros(instant_micros, offset_minutes))
            .unwrap_or_default();
    let offset = offset_string(offset_minutes);
    match format {
        None | Some("") => format!("{} {}", local.format("%Y-%m-%d %H:%M:%S%.3f"), offset),
        Some(format) => {
            let mut pattern = format.to_string();
            for (token, replacement) in [
                ("YYYY", "%Y"),
                ("HH24", "%H"),
                ("TZHTZM", "\u{1}"),
                ("FF3", "%.3f"),
                ("MM", "%m"),
                ("DD", "%d"),
                ("MI", "%M"),
                ("SS", "%S"),
            ] {
                pattern = pattern.replace(token, replacement);
            }
            local.format(&pattern).to_string().replace('\u{1}', &offset)
        }
    }
}

fn offset_string(offset_minutes: i64) -> String {
    let sign = if offset_minutes < 0 { '-' } else { '+' };
    let absolute = offset_minutes.abs();
    format!("{sign}{:02}{:02}", absolute / 60, absolute % 60)
}

pub fn udfs() -> Vec<ScalarUDF> {
    [
        TzFunction::Extract,
        TzFunction::TimezoneHour,
        TzFunction::TimezoneMinute,
        TzFunction::ToNtz,
        TzFunction::ToInstant,
        TzFunction::ToDate,
        TzFunction::DateTrunc,
        TzFunction::DateAdd,
        TzFunction::DateDiff,
        TzFunction::ToChar,
        TzFunction::FromParts,
        TzFunction::NtzOffset,
        TzFunction::BinaryFromHex,
    ]
    .into_iter()
    .map(|function| ScalarUDF::new_from_impl(TzUdf { function }))
    .collect()
}

pub fn tz_extract_expr(
    instant: datafusion::sql::sqlparser::ast::Expr,
    offset: datafusion::sql::sqlparser::ast::Expr,
    part: &str,
) -> datafusion::sql::sqlparser::ast::Expr {
    function_expr(
        "sf_tz_extract",
        vec![
            instant,
            offset,
            datafusion::sql::sqlparser::ast::Expr::Value(
                datafusion::sql::sqlparser::ast::Value::SingleQuotedString(part.to_string()).into(),
            ),
        ],
    )
}
