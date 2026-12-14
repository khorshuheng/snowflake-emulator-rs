//! Snowflake date/time function implementations.
//!
//! Each function is a `ScalarUDF` named `sf_dt_*`; [`super::dt_rewrite`] maps
//! the Snowflake name (and argument order) onto these, and
//! [`super::dt_semantics`] holds the rules themselves. The split mirrors
//! [`super::tz_udf`]/[`super::tz_rewrite`], which keep doing the offset-aware
//! work for `TIMESTAMP_TZ` columns.
//!
//! Conventions every UDF in this module follows:
//!
//! - The **last argument is the session time zone**, appended by the rewriter.
//!   `TIMESTAMP_LTZ` is stored as a UTC instant, so rendering its wallclock
//!   needs it; `DATE`/`TIME`/`TIMESTAMP_NTZ` ignore it, and a `TIMESTAMP_TZ`
//!   value that reaches this module (rather than `tz_rewrite`) has no offset
//!   column to consult, so it is read as UTC.
//! - Arguments may be scalars or arrays; every UDF materialises them and always
//!   returns an array of the batch's row count.
//! - A NULL in any argument yields NULL, never an error.

use std::sync::LazyLock;

use chrono::{
    DateTime, Datelike, Days, Duration, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone,
    Timelike, Utc,
};
use chrono_tz::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array,
    Int64Array, StringArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, new_null_array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::Result;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use super::dt_format::{self, Century, DateTimeSettings, Format, InputFamily};
use super::dt_semantics::{
    self, EpochUnit, Part, WeekPolicy, day_of_year, last_day_of_month, months_between, quarter,
};
use crate::error::EmulatorError;

/// How many session arguments the rewriter appends to every `sf_dt_*` call:
/// the session zone, `WEEK_START`, `WEEK_OF_YEAR_POLICY`, the three input
/// formats, and `TWO_DIGIT_CENTURY_START`.
pub const SESSION_ARGS: usize = 7;

static VARIADIC: LazyLock<Signature> =
    LazyLock::new(|| Signature::variadic_any(Volatility::Immutable));

/// Which storage class an arrow date/time type belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Date,
    Time,
    /// `TIMESTAMP_NTZ`: the stored value is the wallclock.
    Ntz,
    /// `TIMESTAMP_LTZ`: the stored value is a UTC instant.
    Ltz,
    /// `TIMESTAMP_TZ`: a UTC instant whose offset lives in a hidden column.
    Tz,
}

fn kind_of(data_type: &DataType) -> Option<Kind> {
    match data_type {
        DataType::Date32 | DataType::Date64 => Some(Kind::Date),
        DataType::Time32(_) | DataType::Time64(_) => Some(Kind::Time),
        DataType::Timestamp(_, timezone) => Some(match timezone {
            None => Kind::Ntz,
            // The emulator has no way to say "LTZ" in arrow, so both LTZ and TZ
            // arrive as `Timestamp(_, Some(tz))`. The rewriter's declared type
            // (`function_type`) is what distinguishes them on the wire.
            Some(_) => Kind::Ltz,
        }),
        _ => None,
    }
}

fn is_text(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Utf8 | DataType::Utf8View)
}

/// The storage class a date/time argument stands for, reading a VARCHAR as
/// `TIMESTAMP_NTZ` for the functions live casts one for.
fn argument_kind(function: DtFunction, data_type: &DataType) -> Option<Kind> {
    kind_of(data_type)
        .or_else(|| (function.reads_text() && is_text(data_type)).then_some(Kind::Ntz))
}

/// A date/time value reduced to what the semantics module needs.
#[derive(Debug, Clone, Copy)]
struct Temporal {
    kind: Kind,
    /// The wallclock the value shows in the session time zone.
    wallclock: NaiveDateTime,
    /// The UTC instant, for epoch arithmetic.
    instant: DateTime<Utc>,
}

fn resolve(kind: Kind, naive: NaiveDateTime, tz: Tz) -> Temporal {
    let instant = match kind {
        Kind::Ntz | Kind::Date | Kind::Time => naive.and_utc(),
        Kind::Ltz | Kind::Tz => {
            // `naive` is the UTC instant already.
            naive.and_utc()
        }
    };
    let wallclock = match kind {
        Kind::Ntz | Kind::Date | Kind::Time => naive,
        Kind::Ltz | Kind::Tz => instant.with_timezone(&tz).naive_local(),
    };
    Temporal {
        kind,
        wallclock,
        instant,
    }
}

/// Whether `array` holds NULL at `row`.
///
/// `Array::is_null` answers *false* for a `DataType::Null` array — that type is
/// implicitly null and carries no validity bitmap — so a bare `NULL` argument
/// would otherwise be read as a zero. Every value reader goes through here.
fn is_null_value(array: &ArrayRef, row: usize) -> bool {
    matches!(array.data_type(), DataType::Null) || array.is_null(row)
}

/// Read one temporal value out of `array` at `row`.
fn temporal_at(array: &ArrayRef, row: usize, tz: Tz) -> Result<Option<Temporal>> {
    if is_null_value(array, row) {
        return Ok(None);
    }
    let Some(kind) = kind_of(array.data_type()) else {
        return Err(DataFusionError::Execution(format!(
            "expected a date, time, or timestamp, got {}",
            array.data_type()
        )));
    };
    let value = match kind {
        Kind::Date => {
            let array = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| unsupported(array, row))?;
            let days = i64::from(array.value(row));
            let date = if days >= 0 {
                epoch_date().checked_add_days(Days::new(days.unsigned_abs()))
            } else {
                epoch_date().checked_sub_days(Days::new(days.unsigned_abs()))
            };
            date.and_then(|date| date.and_hms_opt(0, 0, 0))
        }
        Kind::Time => {
            let nanos = time_nanos(array, row)?;
            let seconds = nanos.div_euclid(1_000_000_000);
            NaiveTime::from_num_seconds_from_midnight_opt(
                u32::try_from(seconds).unwrap_or(0) % 86_400,
                u32::try_from(nanos.rem_euclid(1_000_000_000)).unwrap_or(0),
            )
            .map(|time| NaiveDate::from_ymd_opt(1970, 1, 1).unwrap().and_time(time))
        }
        Kind::Ntz | Kind::Ltz | Kind::Tz => timestamp_at(array, row)?,
    };
    Ok(value.map(|naive| resolve(kind, naive, tz)))
}

/// Read one temporal argument, with the VARCHAR coercion live applies.
///
/// Only the functions in [`DtFunction::reads_text`] reach this reader: the rest
/// refuse a VARCHAR before execution, in [`DtUdf::return_type`]. The text goes
/// through the same reader `TO_TIMESTAMP_NTZ` uses, which is what the implicit
/// cast is: a digit string is an epoch value whose unit the magnitude selects
/// (`DATEADD(day, 0, '1700000000')` is `2023-11-14 22:13:20`), and an offset is
/// dropped rather than applied (`'2024-01-31 00:00:00 +05:00'` keeps its
/// wallclock).
///
/// No explicit format argument is passed, so `TIMESTAMP_INPUT_FORMAT` applies, as
/// it does live: under `TIMESTAMP_INPUT_FORMAT = 'YYYY/MM/DD HH24:MI:SS'`,
/// `ADD_MONTHS('2024/02/01 00:00:00', 0)` is read and the date-only spelling is
/// refused, because the format's time element has nothing to match.
/// `DATE_INPUT_FORMAT` does not reach this read (measured), and the session
/// parameter that applies is the timestamp family's, which is why the family is
/// named here rather than taken from the value.
///
/// The picture is resolved once per call rather than once per row: `formats`
/// comes from [`DtUdf::invoke_with_args`], because resolving it here re-parsed the
/// session format for every value in a text scan.
fn temporal_arg(
    array: &ArrayRef,
    row: usize,
    session_tz: Tz,
    settings: &DateTimeSettings,
    formats: &FormatArgument,
) -> Result<Option<Temporal>> {
    if !is_text(array.data_type()) {
        return temporal_at(array, row, session_tz);
    }
    let converted = convert_to_timestamp(array, row, session_tz, None, settings, Some(formats))?;
    Ok(converted.map(|converted| match converted {
        Converted::Wall { wallclock, .. } => resolve(Kind::Ntz, wallclock, session_tz),
        Converted::Instant(instant) => resolve(Kind::Ntz, instant.naive_utc(), session_tz),
    }))
}

fn unsupported(array: &ArrayRef, row: usize) -> DataFusionError {
    DataFusionError::Execution(format!(
        "unsupported array layout {} for value {row}",
        array.data_type()
    ))
}

fn time_nanos(array: &ArrayRef, row: usize) -> Result<i64> {
    let nanos = match array.data_type() {
        DataType::Time64(TimeUnit::Nanosecond) => array
            .as_any()
            .downcast_ref::<Time64NanosecondArray>()
            .ok_or_else(|| unsupported(array, row))?
            .value(row),
        DataType::Time64(TimeUnit::Microsecond) => {
            array
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .ok_or_else(|| unsupported(array, row))?
                .value(row)
                * 1_000
        }
        other => {
            return Err(DataFusionError::Execution(format!(
                "unsupported time layout {other}"
            )));
        }
    };
    Ok(nanos)
}

fn timestamp_at(array: &ArrayRef, row: usize) -> Result<Option<NaiveDateTime>> {
    // Read in the array's own unit: scaling a year-1 microsecond value up to
    // nanoseconds overflows the `i64` holdable range (about -6.2e19 ns).
    macro_rules! read {
        ($array:ty) => {{
            array
                .as_any()
                .downcast_ref::<$array>()
                .ok_or_else(|| unsupported(array, row))?
                .value(row)
        }};
    }
    let value = match array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => {
            DateTime::from_timestamp(read!(TimestampSecondArray), 0)
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            DateTime::from_timestamp_millis(read!(TimestampMillisecondArray))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            DateTime::from_timestamp_micros(read!(TimestampMicrosecondArray))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Some(DateTime::from_timestamp_nanos(
            read!(TimestampNanosecondArray),
        )),
        other => {
            return Err(DataFusionError::Execution(format!(
                "unsupported timestamp layout {other}"
            )));
        }
    };
    Ok(value.map(|value| value.naive_utc()))
}

/// Snowflake's function surface for date/time values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DtFunction {
    DateFromParts,
    TimeFromParts,
    TimestampFromPartsNtz,
    TimestampFromPartsLtz,
    TimestampFromPartsTz,
    Extract,
    DateAdd,
    /// `DATEADD` with a part smaller than a day, which promotes a DATE result
    /// to TIMESTAMP_NTZ. Split from [`Self::DateAdd`] because the SQL planner
    /// promises a return type from the argument *types* alone, and those cannot
    /// tell the two apart.
    DateAddSubDay,
    DateDiff,
    DateTrunc,
    AddMonths,
    MonthsBetween,
    LastDay,
    NextDay,
    PreviousDay,
    DayName,
    MonthName,
    TimeSlice,
    ToDate,
    TryToDate,
    ToTime,
    TryToTime,
    ToTimestampNtz,
    TryToTimestampNtz,
    ToTimestampLtz,
    TryToTimestampLtz,
    ToTimestampTz,
    TryToTimestampTz,
    ConvertTimezoneNtz,
    /// 2-argument `CONVERT_TIMEZONE`: the UTC instant of a TZ result. The
    /// display offset comes from [`Self::TzOffset`] in a hidden column.
    TzConvertInstant,
    /// The offset (seconds east of UTC) a TZ value should display.
    TzOffset,
    NowNtz,
    NowLtz,
}

impl DtFunction {
    /// Whether live reads a VARCHAR argument as `TIMESTAMP_NTZ`.
    ///
    /// Measured on a live account, and the split is by function rather than by
    /// argument shape: these accept a string literal and a string column alike.
    /// The input-derived functions let their result follow the cast —
    /// `ADD_MONTHS('2024-01-31', 1)` is `2024-02-29 00:00:00`, a
    /// `TIMESTAMP_NTZ`, while `ADD_MONTHS('2024-01-31'::DATE, 1)` keeps its
    /// DATE — and `CONVERT_TIMEZONE` keeps its fixed NTZ/TZ result type. A
    /// `TIME` is never reached this way: `DATEADD(hour, 1, '12:00:00')` fails
    /// on the timestamp read.
    fn reads_text(self) -> bool {
        matches!(
            self,
            Self::DateAdd
                | Self::DateAddSubDay
                | Self::DateDiff
                | Self::AddMonths
                | Self::NextDay
                | Self::PreviousDay
                | Self::DayName
                | Self::MonthName
                | Self::ConvertTimezoneNtz
                | Self::TzConvertInstant
        )
    }

    /// The function name live's `002016` refusal uses, and the argument
    /// positions holding the temporal value, for the functions that take none of
    /// a VARCHAR.
    ///
    /// `MONTHS_BETWEEN` answers under `EXTRACT`: live reads both of its
    /// arguments through that function, so that is the name in the message.
    fn text_refusal(self) -> Option<(&'static str, &'static [usize])> {
        match self {
            Self::Extract => Some(("EXTRACT", &[1])),
            Self::LastDay => Some(("LAST_DAY", &[0])),
            Self::DateTrunc => Some(("DATE_TRUNC", &[1])),
            Self::TimeSlice => Some(("TIME_SLICE", &[0])),
            Self::MonthsBetween => Some(("EXTRACT", &[0, 1])),
            _ => None,
        }
    }

    /// Whether the untyped NULL is refused as well as a VARCHAR.
    ///
    /// Only `MONTHS_BETWEEN`, which answers `002016 (22000) Function EXTRACT does
    /// not support NULL argument type` where the other four answer NULL; live
    /// reads its arguments through `EXTRACT`, and that function's typing rejects
    /// an untyped NULL.
    fn refuses_null(self) -> bool {
        self == Self::MonthsBetween
    }

    /// Whether an untyped NULL argument makes the result a NULL.
    ///
    /// Measured on a live account: these answer the NULL type rather than their
    /// own, because live derives the result from the argument —
    /// `SYSTEM$TYPEOF(DATEADD(day, 1, NULL))` and `SYSTEM$TYPEOF(DATE_TRUNC(month,
    /// NULL))` are `NULL[LOB]`. The functions that build a value of a fixed type
    /// keep it (`TO_DATE(NULL)` is a DATE, `NEXT_DAY(NULL, 'mo')` a DATE,
    /// `DAYNAME(NULL)` a VARCHAR), and a *typed* NULL follows its own type
    /// (`DATEADD(day, 1, NULL::DATE)` is a DATE).
    fn answers_null_argument(self) -> bool {
        matches!(
            self,
            Self::Extract
                | Self::DateAdd
                | Self::DateAddSubDay
                | Self::DateDiff
                | Self::DateTrunc
                | Self::AddMonths
                | Self::LastDay
                | Self::TimeSlice
        )
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::DateFromParts => "sf_dt_date_from_parts",
            Self::TimeFromParts => "sf_dt_time_from_parts",
            Self::TimestampFromPartsNtz => "sf_dt_timestamp_ntz_from_parts",
            Self::TimestampFromPartsLtz => "sf_dt_timestamp_ltz_from_parts",
            Self::TimestampFromPartsTz => "sf_dt_timestamp_tz_from_parts",
            Self::Extract => "sf_dt_extract",
            Self::DateAdd => "sf_dt_dateadd",
            Self::DateAddSubDay => "sf_dt_dateadd_subday",
            Self::DateDiff => "sf_dt_datediff",
            Self::DateTrunc => "sf_dt_date_trunc",
            Self::AddMonths => "sf_dt_add_months",
            Self::MonthsBetween => "sf_dt_months_between",
            Self::LastDay => "sf_dt_last_day",
            Self::NextDay => "sf_dt_next_day",
            Self::PreviousDay => "sf_dt_previous_day",
            Self::DayName => "sf_dt_dayname",
            Self::MonthName => "sf_dt_monthname",
            Self::TimeSlice => "sf_dt_time_slice",
            Self::ToDate => "sf_dt_to_date",
            Self::TryToDate => "sf_dt_try_to_date",
            Self::ToTime => "sf_dt_to_time",
            Self::TryToTime => "sf_dt_try_to_time",
            Self::ToTimestampNtz => "sf_dt_to_timestamp_ntz",
            Self::TryToTimestampNtz => "sf_dt_try_to_timestamp_ntz",
            Self::ToTimestampLtz => "sf_dt_to_timestamp_ltz",
            Self::TryToTimestampLtz => "sf_dt_try_to_timestamp_ltz",
            Self::ToTimestampTz => "sf_dt_to_timestamp_tz",
            Self::TryToTimestampTz => "sf_dt_try_to_timestamp_tz",
            Self::ConvertTimezoneNtz => "sf_dt_convert_timezone_ntz",
            Self::TzConvertInstant => "sf_dt_tz_convert",
            Self::TzOffset => "sf_dt_tz_offset",
            Self::NowNtz => "sf_dt_now_ntz",
            Self::NowLtz => "sf_dt_now_ltz",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DtUdf {
    pub function: DtFunction,
}

impl ScalarUDFImpl for DtUdf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &VARIADIC
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        // The value argument, which is not always the first one: `DATEADD` and
        // `DATE_TRUNC` take the part first, `TO_TIMESTAMP_TZ` may take a zone.
        let value = |index: usize| arg_types.get(index).cloned();
        // An untyped NULL argument is the answer for the functions that derive
        // their result from the argument, whatever the *other* arguments hold:
        // live answers NULL for `LAST_DAY('abc', NULL)` and `TRUNC('abc', NULL)`,
        // so this has to come before the VARCHAR refusal below.
        if self.function.answers_null_argument() && arg_types.contains(&DataType::Null) {
            return Ok(DataType::Null);
        }
        // The other temporal functions resolve their value argument against DATE,
        // TIME and TIMESTAMP only. Live answers `002016 (22000)` for
        // `LAST_DAY('2024-02-10')` at compile time, not a parse failure at run
        // time, so the refusal belongs here. Live's message carries the argument's
        // declared width (`VARCHAR(10)`); arrow keeps no width, so the spelling is
        // bare.
        if let Some((function, positions)) = self.function.text_refusal() {
            for &index in positions {
                let Some(data_type) = arg_types.get(index) else {
                    continue;
                };
                let spelling = if is_text(data_type) {
                    "VARCHAR"
                } else if *data_type == DataType::Null && self.function.refuses_null() {
                    "NULL"
                } else {
                    continue;
                };
                return Err(EmulatorError::Compile {
                    code: "002016",
                    sql_state: "22000",
                    message: format!(
                        "Function {function} does not support {spelling} argument type"
                    ),
                }
                .into());
            }
        }
        Ok(match self.function {
            DtFunction::DateFromParts
            | DtFunction::LastDay
            | DtFunction::NextDay
            | DtFunction::PreviousDay
            | DtFunction::ToDate
            | DtFunction::TryToDate => DataType::Date32,
            DtFunction::TimeFromParts | DtFunction::ToTime | DtFunction::TryToTime => {
                DataType::Time64(TimeUnit::Nanosecond)
            }
            // Every timestamp result is a microsecond array: see
            // [`STORAGE_TIME_UNIT`](crate::model::types::STORAGE_TIME_UNIT) for
            // why a nanosecond array cannot hold the documented year range.
            DtFunction::TimestampFromPartsNtz
            | DtFunction::ToTimestampNtz
            | DtFunction::TryToTimestampNtz
            | DtFunction::ConvertTimezoneNtz
            | DtFunction::NowNtz => DataType::Timestamp(TimeUnit::Microsecond, None),
            DtFunction::TimestampFromPartsLtz
            | DtFunction::ToTimestampLtz
            | DtFunction::TryToTimestampLtz
            | DtFunction::NowLtz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            DtFunction::TimestampFromPartsTz
            | DtFunction::ToTimestampTz
            | DtFunction::TryToTimestampTz
            | DtFunction::TzConvertInstant => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            // `NUMBER(38,0)`: an `epoch_nanosecond` component or a `nanosecond`
            // `DATEDIFF` at year 1 does not fit an `i64` (live answers in full).
            DtFunction::Extract | DtFunction::DateDiff => DataType::Decimal128(38, 0),
            DtFunction::TzOffset => DataType::Int64,
            DtFunction::MonthsBetween => DataType::Float64,
            DtFunction::DayName | DtFunction::MonthName => DataType::Utf8,
            // These follow their input: `DATEADD(day, …)` on a DATE is a DATE,
            // on a TIME a TIME, on a TIMESTAMP the same timestamp type. A VARCHAR
            // input was cast to TIMESTAMP_NTZ, so it answers a timestamp.
            DtFunction::DateAdd => match value(2) {
                Some(other) if is_text(&other) => DataType::Timestamp(TimeUnit::Microsecond, None),
                Some(other) => other,
                None => DataType::Date32,
            },
            DtFunction::DateAddSubDay => match value(2) {
                // A sub-day part promotes a DATE to TIMESTAMP_NTZ, and a VARCHAR
                // argument is read as one.
                Some(DataType::Date32) | Some(DataType::Date64) => {
                    DataType::Timestamp(TimeUnit::Microsecond, None)
                }
                Some(other) if is_text(&other) => DataType::Timestamp(TimeUnit::Microsecond, None),
                Some(other) => other,
                None => DataType::Timestamp(TimeUnit::Microsecond, None),
            },
            DtFunction::DateTrunc => value(1).unwrap_or(DataType::Date32),
            DtFunction::AddMonths => match value(0) {
                Some(other) if is_text(&other) => DataType::Timestamp(TimeUnit::Microsecond, None),
                Some(other) => other,
                None => DataType::Date32,
            },
            DtFunction::TimeSlice => value(0).unwrap_or(DataType::Date32),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // The rewriter appends the session arguments last (zone, the two week
        // parameters, the three input formats, the century start). They stay out
        // of the payload so each function's own argument positions are stable.
        let mut all = args.args;
        if all.len() < SESSION_ARGS {
            return Err(DataFusionError::Execution(format!(
                "{} is missing its session arguments",
                self.function.name()
            )));
        }
        let session = all.split_off(all.len() - SESSION_ARGS);
        let session_tz = session_value(&session[0])
            .and_then(|name| name.parse::<Tz>().ok())
            .unwrap_or(Tz::UTC);
        let policy = WeekPolicy::new(
            session_value(&session[1])
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
            session_value(&session[2])
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
        );
        let settings = DateTimeSettings {
            date_input: session_value(&session[3]).unwrap_or_else(|| "AUTO".to_string()),
            time_input: session_value(&session[4]).unwrap_or_else(|| "AUTO".to_string()),
            timestamp_input: session_value(&session[5]).unwrap_or_else(|| "AUTO".to_string()),
            two_digit_century_start: session_value(&session[6])
                .and_then(|value| value.parse().ok())
                .unwrap_or(1970),
            ..DateTimeSettings::default()
        };
        // The session's timestamp picture, resolved once for the batch: the
        // VARCHAR cast reads through it, and doing that per row re-parsed the
        // format for every value in a text scan.
        let text_formats = FormatArgument::new(None, &settings, InputFamily::Timestamp);
        let rows = all
            .iter()
            .map(|value| match value {
                ColumnarValue::Array(array) => array.len(),
                ColumnarValue::Scalar(_) => 1,
            })
            .max()
            .unwrap_or(1);
        let arrays = all
            .iter()
            .map(|value| materialize(value, rows))
            .collect::<Result<Vec<_>>>()?;
        // An untyped NULL argument is the NULL type's value, which `return_type`
        // has already promised.
        if self.function.answers_null_argument()
            && arrays
                .iter()
                .any(|array| array.data_type() == &DataType::Null)
        {
            return Ok(ColumnarValue::Array(new_null_array(&DataType::Null, rows)));
        }
        let output = match self.function {
            DtFunction::DateFromParts => date_from_parts(&arrays, rows)?,
            DtFunction::TimeFromParts => time_from_parts(&arrays, rows)?,
            DtFunction::TimestampFromPartsNtz
            | DtFunction::TimestampFromPartsLtz
            | DtFunction::TimestampFromPartsTz => {
                timestamp_from_parts(self.function, &arrays, rows, session_tz)?
            }
            DtFunction::Extract => extract(&arrays, rows, session_tz, policy)?,
            DtFunction::DateAdd | DtFunction::DateAddSubDay => date_add(
                self.function,
                &arrays,
                rows,
                session_tz,
                policy,
                &settings,
                &text_formats,
            )?,
            DtFunction::DateDiff => {
                date_diff(&arrays, rows, session_tz, policy, &settings, &text_formats)?
            }
            DtFunction::DateTrunc => date_trunc(&arrays, rows, session_tz, policy)?,
            DtFunction::AddMonths => {
                add_months_udf(&arrays, rows, session_tz, &settings, &text_formats)?
            }
            DtFunction::MonthsBetween => months_between_udf(&arrays, rows, session_tz)?,
            DtFunction::LastDay => last_day(&arrays, rows, session_tz, policy)?,
            DtFunction::NextDay | DtFunction::PreviousDay => adjacent_day(
                self.function,
                &arrays,
                rows,
                session_tz,
                &settings,
                &text_formats,
            )?,
            DtFunction::DayName => {
                day_name(&arrays, rows, session_tz, policy, &settings, &text_formats)?
            }
            DtFunction::MonthName => {
                month_name(&arrays, rows, session_tz, &settings, &text_formats)?
            }
            DtFunction::TimeSlice => time_slice(&arrays, rows, session_tz, policy)?,
            DtFunction::ToDate | DtFunction::TryToDate => {
                to_date(self.function, &arrays, rows, session_tz, &settings)?
            }
            DtFunction::ToTime | DtFunction::TryToTime => {
                to_time(self.function, &arrays, rows, session_tz, &settings)?
            }
            DtFunction::ToTimestampNtz
            | DtFunction::TryToTimestampNtz
            | DtFunction::ToTimestampLtz
            | DtFunction::TryToTimestampLtz
            | DtFunction::ToTimestampTz
            | DtFunction::TryToTimestampTz => {
                to_timestamp(self.function, &arrays, rows, session_tz, &settings)?
            }
            DtFunction::ConvertTimezoneNtz => {
                convert_timezone_ntz(&arrays, rows, session_tz, &settings, &text_formats)?
            }
            DtFunction::TzConvertInstant => {
                tz_convert_instant(&arrays, rows, session_tz, &settings, &text_formats)?
            }
            DtFunction::TzOffset => tz_offset(&arrays, rows, session_tz, &settings, &text_formats)?,
            DtFunction::NowNtz => now_ntz(rows),
            DtFunction::NowLtz => now_ltz(rows),
        };
        // The planner promises `return_type`, which for the input-preserving
        // functions is the argument's own arrow type (every timestamp precision
        // is a microsecond array).
        let expected = self.return_type(
            &arrays
                .iter()
                .map(|array| array.data_type().clone())
                .collect::<Vec<_>>(),
        )?;
        let output = if output.data_type() == &expected {
            output
        } else {
            cast(&output, &expected)?
        };
        Ok(ColumnarValue::Array(output))
    }
}

fn materialize(value: &ColumnarValue, rows: usize) -> Result<ArrayRef> {
    match value {
        ColumnarValue::Array(array) => Ok(array.clone()),
        ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(rows),
    }
}

/// Read a session argument, which the rewriter always emits as a literal.
fn session_value(value: &ColumnarValue) -> Option<String> {
    match value {
        ColumnarValue::Scalar(scalar) => match scalar {
            datafusion::common::ScalarValue::Utf8(Some(text)) => Some(text.clone()),
            datafusion::common::ScalarValue::Utf8View(Some(text)) => Some(text.to_string()),
            datafusion::common::ScalarValue::Int64(Some(value)) => Some(value.to_string()),
            datafusion::common::ScalarValue::UInt64(Some(value)) => Some(value.to_string()),
            datafusion::common::ScalarValue::Int32(Some(value)) => Some(value.to_string()),
            _ => None,
        },
        ColumnarValue::Array(_) => None,
    }
}

/// Read an optional format argument, when it applies to this row.
fn format_at(array: Option<&ArrayRef>, row: usize) -> Result<Option<Format>> {
    let Some(text) = array.and_then(|array| text_at(array, row)) else {
        return Ok(None);
    };
    if text.trim().eq_ignore_ascii_case("auto") || text.trim().is_empty() {
        return Ok(None);
    }
    Format::parse(&text)
        .map(Some)
        .map_err(|error| DataFusionError::Execution(format!("invalid format '{text}': {error}")))
}

/// Read an optional time-zone argument.
///
/// A name that does not parse is an error: `functions/convert_timezone` says
/// abbreviations are not supported, so silently substituting the session zone
/// would answer a different question than the one asked.
fn zone_argument(array: Option<&ArrayRef>, row: usize) -> Result<Option<Tz>> {
    let Some(name) = array.and_then(|array| text_at(array, row)) else {
        return Ok(None);
    };
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    match trimmed.parse::<Tz>() {
        Ok(zone) => Ok(Some(zone)),
        Err(_) => Err(DataFusionError::Execution(format!(
            "invalid time zone '{trimmed}'; use an IANA name such as 'America/Los_Angeles' \
             (abbreviations are not supported)"
        ))),
    }
}

/// Whether an arrow type is a numeric argument type.
fn is_numeric_type(data_type: &DataType) -> bool {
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
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

fn bool_at(array: Option<&ArrayRef>, row: usize) -> bool {
    let Some(array) = array else {
        return false;
    };
    if row >= array.len() {
        return false;
    }
    match array.data_type() {
        DataType::Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .is_some_and(|array| !array.is_null(row) && array.value(row)),
        _ => false,
    }
}

fn text_at(array: &ArrayRef, row: usize) -> Option<String> {
    if is_null_value(array, row) {
        return None;
    }
    match array.data_type() {
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|array| array.value(row).to_string()),
        DataType::Utf8View => array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringViewArray>()
            .map(|array| array.value(row).to_string()),
        _ => None,
    }
}

/// Read a numeric argument at `row`.
///
/// The concrete arrow types are matched instead of casting the array to
/// `Float64`, because this is called once per row: casting per row made every
/// numeric argument quadratic in the row count.
fn number_at(array: &ArrayRef, row: usize) -> Result<Option<f64>> {
    use datafusion::arrow::array::{
        Decimal128Array, Decimal256Array, Float32Array, Int8Array, Int16Array, UInt8Array,
        UInt16Array, UInt32Array, UInt64Array,
    };
    if is_null_value(array, row) {
        return Ok(None);
    }
    macro_rules! read {
        ($type:ty, $convert:expr) => {
            array
                .as_any()
                .downcast_ref::<$type>()
                .map(|values| Some($convert(values.value(row))))
        };
    }
    let value = read!(Float64Array, |value: f64| value)
        .or_else(|| read!(Float32Array, |value: f32| f64::from(value)))
        .or_else(|| read!(Int64Array, |value: i64| value as f64))
        .or_else(|| read!(Int32Array, |value: i32| f64::from(value)))
        .or_else(|| read!(Int16Array, |value: i16| f64::from(value)))
        .or_else(|| read!(Int8Array, |value: i8| f64::from(value)))
        .or_else(|| read!(UInt64Array, |value: u64| value as f64))
        .or_else(|| read!(UInt32Array, |value: u32| f64::from(value)))
        .or_else(|| read!(UInt16Array, |value: u16| f64::from(value)))
        .or_else(|| read!(UInt8Array, |value: u8| f64::from(value)));
    if let Some(value) = value {
        return Ok(value);
    }
    if let Some(values) = array.as_any().downcast_ref::<Decimal128Array>() {
        let scale = match array.data_type() {
            DataType::Decimal128(_, scale) => *scale,
            _ => 0,
        };
        return Ok(Some(
            values.value(row) as f64 / 10_f64.powi(i32::from(scale)),
        ));
    }
    if let Some(values) = array.as_any().downcast_ref::<Decimal256Array>() {
        let scale = match array.data_type() {
            DataType::Decimal256(_, scale) => *scale,
            _ => 0,
        };
        let value = values.value(row);
        let as_string = value.to_string();
        return Ok(as_string
            .parse::<f64>()
            .ok()
            .map(|value| value / 10_f64.powi(i32::from(scale))));
    }
    // Anything else (a string, say) still gets one cast; it is not a path any
    // arithmetic argument takes in practice.
    let casted = cast(array, &DataType::Float64)?;
    let values = casted
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| unsupported(array, row))?;
    if values.is_null(row) {
        return Ok(None);
    }
    Ok(Some(values.value(row)))
}

fn integer_at(array: &ArrayRef, row: usize) -> Result<Option<i64>> {
    if is_null_value(array, row) {
        return Ok(None);
    }
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        return Ok(Some(values.value(row)));
    }
    if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
        return Ok(Some(i64::from(values.value(row))));
    }
    Ok(number_at(array, row)?.map(|value| value.round() as i64))
}

fn part_at(array: Option<&ArrayRef>, row: usize) -> Option<Part> {
    array
        .and_then(|array| text_at(array, row))
        .and_then(|text| Part::parse(&text))
}

fn string_array(values: Vec<Option<String>>) -> ArrayRef {
    std::sync::Arc::new(StringArray::from(values))
}

fn date_array(values: Vec<Option<NaiveDate>>) -> ArrayRef {
    std::sync::Arc::new(Date32Array::from(
        values
            .iter()
            .map(|value| value.map(|date| (date - epoch_date()).num_days() as i32))
            .collect::<Vec<_>>(),
    ))
}

fn epoch_date() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()
}

fn time_array(values: Vec<Option<NaiveTime>>) -> ArrayRef {
    std::sync::Arc::new(Time64NanosecondArray::from(
        values
            .iter()
            .map(|value| value.map(time_nanos_of))
            .collect::<Vec<_>>(),
    ))
}

fn time_nanos_of(time: NaiveTime) -> i64 {
    i64::from(time.num_seconds_from_midnight()) * 1_000_000_000 + i64::from(time.nanosecond())
}

/// A timestamp array in microseconds.
///
/// Every precision is stored as microseconds (`STORAGE_TIME_UNIT`): an `i64`
/// nanosecond count spans 1677-09-21 to 2262-04-11, so a nanosecond array turns
/// the documented 0001-01-01 to 9999-12-31 range into NULLs. Microseconds span
/// about ±292 000 years, which covers every `NaiveDateTime` chrono can build
/// (about ±262 000 years), so a conversion here cannot lose a value it was
/// handed: the seventh to ninth fractional digits are the only casualty.
fn timestamp_array(kind: Kind, values: Vec<Option<NaiveDateTime>>, tz: Tz) -> ArrayRef {
    let micros = values
        .iter()
        .map(|value| {
            value.and_then(|naive| match kind {
                Kind::Ltz | Kind::Tz => {
                    let instant = tz
                        .from_local_datetime(&naive)
                        .single()
                        .map(|value| value.with_timezone(&Utc))
                        .unwrap_or_else(|| naive.and_utc());
                    Some(instant.timestamp_micros())
                }
                _ => Some(naive.and_utc().timestamp_micros()),
            })
        })
        .collect::<Vec<_>>();
    match kind {
        Kind::Ltz | Kind::Tz => {
            std::sync::Arc::new(TimestampMicrosecondArray::from(micros).with_timezone("UTC"))
        }
        _ => std::sync::Arc::new(TimestampMicrosecondArray::from(micros)),
    }
}

/// Build a timestamp array from values that are already UTC instants.
///
/// [`timestamp_array`] takes wallclocks and localises them; this one is for the
/// results of zone conversion, where the instant is the answer.
fn timestamp_array_utc(kind: Kind, values: Vec<Option<NaiveDateTime>>) -> ArrayRef {
    let micros = values
        .iter()
        .map(|value| value.and_then(|naive| Some(naive.and_utc().timestamp_micros())))
        .collect::<Vec<_>>();
    match kind {
        Kind::Ltz | Kind::Tz => {
            std::sync::Arc::new(TimestampMicrosecondArray::from(micros).with_timezone("UTC"))
        }
        _ => std::sync::Arc::new(TimestampMicrosecondArray::from(micros)),
    }
}

fn int_array(values: Vec<Option<i64>>) -> ArrayRef {
    std::sync::Arc::new(Int64Array::from(values))
}

/// A `NUMBER(38,0)` column, for a component or difference that can leave `i64`.
///
/// Live reports `DATE_PART` and `DATEDIFF` as `NUMBER(38,0)` and prints a
/// nanosecond answer at year 1 in full (about -6.2e19), so the values are kept
/// in a decimal rather than narrowed to the arrow `Int64` the same column
/// reports on the wire.
fn wide_int_array(values: Vec<Option<i128>>) -> ArrayRef {
    std::sync::Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(38, 0)
            .expect("38 digits holds every i128 this builder produces"),
    )
}

fn float_array(values: Vec<Option<f64>>) -> ArrayRef {
    std::sync::Arc::new(Float64Array::from(values))
}

fn date_from_parts(args: &[ArrayRef], rows: usize) -> Result<ArrayRef> {
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let (Some(year), Some(month), Some(day)) = (
            integer_at(&args[0], row)?,
            integer_at(&args[1], row)?,
            integer_at(&args[2], row)?,
        ) else {
            out.push(None);
            continue;
        };
        out.push(parts_to_date(year, month, day));
    }
    Ok(date_array(out))
}

/// `DATE_FROM_PARTS` normalisation: months and days are 1-based with signed
/// offsets, so month `0` is the month *before* January and day `0` the day
/// before the 1st.
fn parts_to_date(year: i64, month: i64, day: i64) -> Option<NaiveDate> {
    let months = year.checked_mul(12)?.checked_add(month - 1)?;
    let target_year = months.div_euclid(12);
    let target_month = months.rem_euclid(12) + 1;
    let year = i32::try_from(target_year).ok()?;
    let month = u32::try_from(target_month).ok()?;
    let first = NaiveDate::from_ymd_opt(year, month, 1)?;
    let offset = day.checked_sub(1)?;
    let magnitude = offset.unsigned_abs();
    if offset >= 0 {
        first.checked_add_days(Days::new(magnitude))
    } else {
        first.checked_sub_days(Days::new(magnitude))
    }
}

fn time_from_parts(args: &[ArrayRef], rows: usize) -> Result<ArrayRef> {
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let (Some(hour), Some(minute), Some(second)) = (
            integer_at(&args[0], row)?,
            integer_at(&args[1], row)?,
            integer_at(&args[2], row)?,
        ) else {
            out.push(None);
            continue;
        };
        let nanos = match args.get(3) {
            Some(array) => integer_at(array, row)?,
            None => Some(0),
        };
        let Some(nanos) = nanos else {
            out.push(None);
            continue;
        };
        out.push(parts_to_time(hour, minute, second, nanos));
    }
    Ok(time_array(out))
}

/// Time components carry into each other and wrap inside the day, which is the
/// only representation a TIME has.
fn parts_to_time(hour: i64, minute: i64, second: i64, nanos: i64) -> Option<NaiveTime> {
    let total = hour
        .checked_mul(3_600)?
        .checked_add(minute.checked_mul(60)?)?
        .checked_add(second)?;
    let seconds_of_day = total.rem_euclid(86_400);
    let nanos = nanos.rem_euclid(1_000_000_000);
    NaiveTime::from_num_seconds_from_midnight_opt(
        u32::try_from(seconds_of_day).ok()?,
        u32::try_from(nanos).ok()?,
    )
}

fn timestamp_from_parts(
    function: DtFunction,
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
) -> Result<ArrayRef> {
    let kind = match function {
        DtFunction::TimestampFromPartsNtz => Kind::Ntz,
        DtFunction::TimestampFromPartsLtz => Kind::Ltz,
        _ => Kind::Tz,
    };
    // The two-argument form takes a DATE and a TIME.
    let date_and_time = args.len() >= 2
        && matches!(
            kind_of(args[0].data_type()),
            Some(Kind::Date) | Some(Kind::Ntz) | Some(Kind::Ltz) | Some(Kind::Tz)
        )
        && matches!(
            kind_of(args[1].data_type()),
            Some(Kind::Time) | Some(Kind::Ntz)
        );
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        if date_and_time {
            let date = temporal_at(&args[0], row, session_tz)?;
            let time = temporal_at(&args[1], row, session_tz)?;
            match (date, time) {
                (Some(date), Some(time)) => {
                    out.push(Some(date.wallclock.date().and_time(time.wallclock.time())))
                }
                _ => out.push(None),
            }
            continue;
        }
        let Some(values) = (0..6)
            .map(|index| integer_at(&args[index], row))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .collect::<Option<Vec<_>>>()
        else {
            out.push(None);
            continue;
        };
        // Argument 7 is the nanoseconds when it is numeric, and the time zone
        // when it is text: `TIMESTAMP_TZ_FROM_PARTS(…, s, 'America/New_York')`
        // and `(…, s, 0, 'America/New_York')` are both documented.
        let nanos = match args.get(6) {
            Some(array) if is_numeric_type(array.data_type()) => integer_at(array, row)?,
            Some(array) if is_null_value(array, row) => None,
            _ => Some(0),
        };
        let Some(nanos) = nanos else {
            out.push(None);
            continue;
        };
        // A trailing string argument is a time zone name (`*_TZ_FROM_PARTS`).
        let zone = args
            .get(7)
            .and_then(|array| text_at(array, row))
            .or_else(|| {
                args.get(6)
                    .filter(|array| !is_numeric_type(array.data_type()))
                    .and_then(|array| text_at(array, row))
            })
            .and_then(|name| name.parse::<Tz>().ok());
        let Some(mut wallclock) = timestamp_from_components(&values, nanos) else {
            out.push(None);
            continue;
        };
        if let Some(zone) = zone
            && kind == Kind::Tz
        {
            wallclock = shift_into_session(wallclock, zone, session_tz);
        }
        out.push(Some(wallclock));
    }
    Ok(timestamp_array(kind, out, session_tz))
}

fn timestamp_from_components(values: &[i64], nanos: i64) -> Option<NaiveDateTime> {
    let date = parts_to_date(values[0], values[1], values[2])?;
    // Hour/minute/second/nanosecond overflow carries within the day, then into
    // the date, matching the documented `-3600` seconds example.
    let seconds = values[3]
        .checked_mul(3_600)?
        .checked_add(values[4].checked_mul(60)?)?
        .checked_add(values[5])?;
    let extra_nanos = nanos;
    let total_nanos = seconds
        .checked_mul(1_000_000_000)?
        .checked_add(extra_nanos)?;
    let base = date.and_hms_opt(0, 0, 0)?;
    base.checked_add_signed(Duration::nanoseconds(total_nanos))
}

/// Re-anchor a wallclock from `from` to `to`: same instant, different wallclock.
fn shift_into_session(wallclock: NaiveDateTime, from: Tz, to: Tz) -> NaiveDateTime {
    let instant = from
        .from_local_datetime(&wallclock)
        .single()
        .or_else(|| from.from_local_datetime(&wallclock).earliest())
        .map(|value| value.with_timezone(&Utc));
    match instant {
        Some(instant) => instant.with_timezone(&to).naive_local(),
        None => wallclock,
    }
}

/// Minutes east of UTC: the unit the hidden-offset column carries.
fn instant_offset(instant: DateTime<Utc>, tz: Tz) -> i64 {
    i64::from(instant.with_timezone(&tz).offset().fix().local_minus_utc()) / 60
}

/// The UTC instant of a value, reading a `TIMESTAMP_NTZ` wallclock in the
/// session zone. `Temporal::instant` treats NTZ as UTC, which is right for epoch
/// parts and wrong for zone conversion.
fn utc_instant(value: Temporal, session_tz: Tz) -> DateTime<Utc> {
    match value.kind {
        Kind::Ntz | Kind::Date | Kind::Time => localize(value.wallclock, session_tz),
        Kind::Ltz | Kind::Tz => value.instant,
    }
}

fn localize(wallclock: NaiveDateTime, tz: Tz) -> DateTime<Utc> {
    match tz.from_local_datetime(&wallclock) {
        chrono::LocalResult::Single(value) | chrono::LocalResult::Ambiguous(value, _) => {
            value.with_timezone(&Utc)
        }
        chrono::LocalResult::None => wallclock.and_utc(),
    }
}

fn extract(args: &[ArrayRef], rows: usize, session_tz: Tz, policy: WeekPolicy) -> Result<ArrayRef> {
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let Some(part) = part_at(args.first(), row) else {
            out.push(None);
            continue;
        };
        let Some(value) = temporal_at(&args[1], row, session_tz)? else {
            out.push(None);
            continue;
        };
        if value.kind == Kind::Time && !part.is_time_part() {
            return Err(DataFusionError::Execution(format!(
                "date part '{}' is not supported for TIME values",
                part_name(part).to_uppercase()
            )));
        }
        out.push(extract_part(part, value, session_tz, policy));
    }
    Ok(wide_int_array(out))
}

/// One extracted component, as a wide integer.
///
/// `DATE_PART(epoch_nanosecond, …)` at year 1 is about -6.2e19, which no `i64`
/// holds; live answers a `NUMBER(38,0)`, so the parts are computed in `i128` and
/// the column is a decimal. Every other part is far inside `i64`.
fn extract_part(part: Part, value: Temporal, session_tz: Tz, policy: WeekPolicy) -> Option<i128> {
    let wallclock = value.wallclock;
    let date = wallclock.date();
    let time = wallclock.time();
    // A TIME value has no date components to extract.
    if value.kind == Kind::Time && !part.is_time_part() {
        return None;
    }
    let epoch_nanos = i128::from(value.instant.timestamp()) * 1_000_000_000
        + i128::from(value.instant.timestamp_subsec_nanos());
    Some(match part {
        Part::Year => i128::from(date.year()),
        Part::Month => i128::from(date.month()),
        Part::Day => i128::from(date.day()),
        Part::Quarter => i128::from(quarter(date)),
        Part::DayOfYear => i128::from(day_of_year(date)),
        Part::DayOfWeek => i128::from(policy.day_of_week(date)),
        Part::DayOfWeekIso => i128::from(date.weekday().number_from_monday()),
        Part::Week => i128::from(policy.week_of_year(date).1),
        Part::WeekIso => i128::from(date.iso_week().week()),
        Part::YearOfWeek => i128::from(policy.week_of_year(date).0),
        Part::YearOfWeekIso => i128::from(date.iso_week().year()),
        Part::Hour => i128::from(time.hour()),
        Part::Minute => i128::from(time.minute()),
        Part::Second => i128::from(time.second()),
        Part::Millisecond => i128::from(time.nanosecond() / 1_000_000),
        Part::Microsecond => i128::from(time.nanosecond() / 1_000),
        Part::Nanosecond => i128::from(time.nanosecond()),
        Part::EpochSecond => i128::from(value.instant.timestamp()),
        Part::EpochMillisecond => i128::from(value.instant.timestamp_millis()),
        Part::EpochMicrosecond => i128::from(value.instant.timestamp_micros()),
        Part::EpochNanosecond => epoch_nanos,
        Part::TimezoneHour => match value.kind {
            Kind::Ltz => i128::from(instant_offset(value.instant, session_tz) / 3_600),
            _ => 0,
        },
        Part::TimezoneMinute => match value.kind {
            Kind::Ltz => i128::from((instant_offset(value.instant, session_tz) % 3_600) / 60),
            _ => 0,
        },
    })
}

fn date_add(
    function: DtFunction,
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    policy: WeekPolicy,
    settings: &DateTimeSettings,
    formats: &FormatArgument,
) -> Result<ArrayRef> {
    let _ = policy;
    let target = args[2].data_type().clone();
    let Some(kind) = argument_kind(function, &target) else {
        return Err(DataFusionError::Execution(format!(
            "DATEADD expects a date, time, or timestamp, got {target}"
        )));
    };
    let mut dates = Vec::with_capacity(rows);
    let mut times = Vec::with_capacity(rows);
    let mut stamps = Vec::with_capacity(rows);
    for row in 0..rows {
        let Some(part) = part_at(args.first(), row) else {
            push_none(kind, &mut dates, &mut times, &mut stamps);
            continue;
        };
        let Some(amount) = number_at(&args[1], row)? else {
            push_none(kind, &mut dates, &mut times, &mut stamps);
            continue;
        };
        let Some(value) = temporal_arg(&args[2], row, session_tz, settings, formats)? else {
            push_none(kind, &mut dates, &mut times, &mut stamps);
            continue;
        };
        debug_assert_eq!(
            function == DtFunction::DateAddSubDay,
            part.is_time_part(),
            "the sub-day variant is selected by the part alone"
        );
        match kind {
            Kind::Date => {
                if part.is_time_part() {
                    // A sub-day part promotes a DATE to TIMESTAMP_NTZ starting
                    // at midnight.
                    let shifted = sub_day_duration(part, amount)
                        .zip(value.wallclock.date().and_hms_opt(0, 0, 0))
                        .and_then(|(shift, base)| base.checked_add_signed(shift));
                    stamps.push(shifted);
                } else {
                    dates.push(date_add_date(value.wallclock.date(), part, amount));
                }
            }
            Kind::Time => {
                times.push(date_add_time(value.wallclock.time(), part, amount)?);
            }
            _ => {
                let shifted = date_add_timestamp(value, part, amount, session_tz);
                stamps.push(shifted);
            }
        }
    }
    Ok(match kind {
        Kind::Date => {
            if !stamps.is_empty() {
                timestamp_array(Kind::Ntz, stamps, session_tz)
            } else {
                date_array(dates)
            }
        }
        Kind::Time => time_array(times),
        Kind::Ntz => timestamp_array(Kind::Ntz, stamps, session_tz),
        _ => timestamp_array(Kind::Ltz, stamps, session_tz),
    })
}

fn push_none(
    kind: Kind,
    dates: &mut Vec<Option<NaiveDate>>,
    times: &mut Vec<Option<NaiveTime>>,
    stamps: &mut Vec<Option<NaiveDateTime>>,
) {
    match kind {
        Kind::Date => dates.push(None),
        Kind::Time => times.push(None),
        _ => stamps.push(None),
    }
}

fn date_add_date(date: NaiveDate, part: Part, amount: f64) -> Option<NaiveDate> {
    let whole = amount.round() as i64;
    Some(match part {
        Part::Year => dt_semantics::add_months(date, whole.checked_mul(12)?, false)?,
        Part::Quarter => dt_semantics::add_months(date, whole.checked_mul(3)?, false)?,
        Part::Month => dt_semantics::add_months(date, whole, false)?,
        Part::Week | Part::WeekIso => shift_days(date, whole.checked_mul(7)?)?,
        Part::Day => shift_days(date, whole)?,
        // Sub-day parts promote to TIMESTAMP_NTZ; the caller handles that, and
        // the wallclock addition happens on the promoted value.
        _ => date,
    })
}

/// Move `date` by a signed number of days.
fn shift_days(date: NaiveDate, days: i64) -> Option<NaiveDate> {
    let magnitude = days.unsigned_abs();
    if days >= 0 {
        date.checked_add_days(Days::new(magnitude))
    } else {
        date.checked_sub_days(Days::new(magnitude))
    }
}

fn date_add_time(time: NaiveTime, part: Part, amount: f64) -> Result<Option<NaiveTime>> {
    if !part.is_time_part() {
        return Err(DataFusionError::Execution(format!(
            "DATEADD with part '{}' is not supported for TIME values",
            part_name(part)
        )));
    }
    // A TIME wraps inside the day, so the displacement is reduced before it is
    // turned back into a time of day; `i128` nanoseconds hold any amount without
    // the `i64` cast saturating.
    let nanos = (amount * nanos_per_part(part) as f64).round();
    if !nanos.is_finite() {
        return Ok(None);
    }
    let shifted = i128::from(time_nanos_of(time)) + nanos as i128;
    Ok(NaiveTime::from_num_seconds_from_midnight_opt(
        u32::try_from(shifted.div_euclid(1_000_000_000).rem_euclid(86_400)).unwrap_or(0),
        u32::try_from(shifted.rem_euclid(1_000_000_000)).unwrap_or(0),
    ))
}

fn nanos_per_part(part: Part) -> i64 {
    match part {
        Part::Hour => 3_600 * 1_000_000_000,
        Part::Minute => 60 * 1_000_000_000,
        Part::Second => 1_000_000_000,
        Part::Millisecond => 1_000_000,
        Part::Microsecond => 1_000,
        _ => 1,
    }
}

/// The displacement a sub-day part and amount stand for.
///
/// The nanosecond spelling saturated: `DATEADD(second, 100000000000, DATE …)`
/// answered 2316 where live answers 5192, because `amount * 1e9` leaves `i64` and
/// the cast wraps down to its maximum (~292 years from the epoch). Microseconds
/// are the storage unit and hold the whole timestamp range, so a shift that still
/// does not fit has no answer rather than a wrong one.
fn sub_day_duration(part: Part, amount: f64) -> Option<Duration> {
    let micros = amount * (nanos_per_part(part) as f64) / 1_000.0;
    if !micros.is_finite() {
        return None;
    }
    let micros = micros.round();
    if micros < i64::MIN as f64 || micros > i64::MAX as f64 {
        return None;
    }
    Some(Duration::microseconds(micros as i64))
}

fn date_add_timestamp(
    value: Temporal,
    part: Part,
    amount: f64,
    session_tz: Tz,
) -> Option<NaiveDateTime> {
    // Calendar parts move the wallclock; sub-day parts move the instant.
    let calendar = matches!(
        part,
        Part::Year | Part::Quarter | Part::Month | Part::Week | Part::WeekIso | Part::Day
    );
    if calendar {
        let wallclock = value.wallclock;
        let date = wallclock.date();
        let whole = amount.round() as i64;
        let shifted_date = match part {
            Part::Year => dt_semantics::add_months(date, whole * 12, false)?,
            Part::Quarter => dt_semantics::add_months(date, whole * 3, false)?,
            Part::Month => dt_semantics::add_months(date, whole, false)?,
            Part::Week | Part::WeekIso => shift_days(date, whole.checked_mul(7)?)?,
            _ => shift_days(date, whole)?,
        };
        let _ = session_tz;
        Some(shifted_date.and_time(wallclock.time()))
    } else {
        // Sub-day parts move the instant; the wallclock follows in the session
        // zone for LTZ/TZ and is the transformed value for NTZ.
        let instant = value
            .instant
            .checked_add_signed(sub_day_duration(part, amount)?)?;
        Some(match value.kind {
            Kind::Ntz => instant.naive_utc(),
            _ => instant.with_timezone(&session_tz).naive_local(),
        })
    }
}

fn part_name(part: Part) -> &'static str {
    match part {
        Part::Year => "year",
        Part::Month => "month",
        Part::Day => "day",
        Part::DayOfWeek => "dayofweek",
        Part::DayOfWeekIso => "dayofweek_iso",
        Part::DayOfYear => "dayofyear",
        Part::Week => "week",
        Part::WeekIso => "week_iso",
        Part::Quarter => "quarter",
        Part::YearOfWeek => "yearofweek",
        Part::YearOfWeekIso => "yearofweekiso",
        Part::Hour => "hour",
        Part::Minute => "minute",
        Part::Second => "second",
        Part::Millisecond => "millisecond",
        Part::Microsecond => "microsecond",
        Part::Nanosecond => "nanosecond",
        Part::EpochSecond => "epoch_second",
        Part::EpochMillisecond => "epoch_millisecond",
        Part::EpochMicrosecond => "epoch_microsecond",
        Part::EpochNanosecond => "epoch_nanosecond",
        Part::TimezoneHour => "timezone_hour",
        Part::TimezoneMinute => "timezone_minute",
    }
}

fn date_diff(
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    policy: WeekPolicy,
    settings: &DateTimeSettings,
    formats: &FormatArgument,
) -> Result<ArrayRef> {
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let Some(part) = part_at(args.first(), row) else {
            out.push(None);
            continue;
        };
        let (Some(left), Some(right)) = (
            temporal_arg(&args[1], row, session_tz, settings, formats)?,
            temporal_arg(&args[2], row, session_tz, settings, formats)?,
        ) else {
            out.push(None);
            continue;
        };
        out.push(Some(date_diff_part(part, left, right, policy)));
    }
    Ok(wide_int_array(out))
}

/// Component-wise difference: the unit is what is compared, so nothing is
/// rounded (`DATEDIFF(month, '2021-01-01', '2021-02-28')` is 1).
fn date_diff_part(part: Part, left: Temporal, right: Temporal, policy: WeekPolicy) -> i128 {
    let a = left.wallclock;
    let b = right.wallclock;
    let (da, db) = (a.date(), b.date());
    match part {
        Part::Year => i128::from(db.year()) - i128::from(da.year()),
        Part::Quarter => {
            (i128::from(db.year()) * 4 + i128::from(quarter(db)))
                - (i128::from(da.year()) * 4 + i128::from(quarter(da)))
        }
        Part::Month => {
            (i128::from(db.year()) * 12 + i128::from(db.month()))
                - (i128::from(da.year()) * 12 + i128::from(da.month()))
        }
        Part::Week => i128::from(policy.week_diff(da, db)),
        Part::WeekIso => {
            i128::from((WeekPolicy::trunc_iso_week(db) - WeekPolicy::trunc_iso_week(da)).num_days())
                / 7
        }
        Part::Day => i128::from((db - da).num_days()),
        Part::Hour => scalar_in_units(b, Part::Hour) - scalar_in_units(a, Part::Hour),
        Part::Minute => scalar_in_units(b, Part::Minute) - scalar_in_units(a, Part::Minute),
        Part::Second => scalar_in_units(b, Part::Second) - scalar_in_units(a, Part::Second),
        Part::Millisecond => {
            scalar_in_units(b, Part::Millisecond) - scalar_in_units(a, Part::Millisecond)
        }
        Part::Microsecond => {
            scalar_in_units(b, Part::Microsecond) - scalar_in_units(a, Part::Microsecond)
        }
        Part::Nanosecond => {
            scalar_in_units(b, Part::Nanosecond) - scalar_in_units(a, Part::Nanosecond)
        }
        // Extraction-only parts never reach DATEDIFF; the rewriter rejects them.
        _ => 0,
    }
}

fn scalar_in_units(value: NaiveDateTime, part: Part) -> i128 {
    let date = value.date();
    let time = value.time();
    let days = i128::from((date - epoch_date()).num_days());
    let nanos = i128::from(time.nanosecond());
    let seconds = days * 86_400 + i128::from(time.num_seconds_from_midnight());
    match part {
        Part::Hour => days * 24 + i128::from(time.hour()),
        Part::Minute => (days * 24 + i128::from(time.hour())) * 60 + i128::from(time.minute()),
        Part::Second => seconds,
        Part::Millisecond => seconds * 1_000 + nanos / 1_000_000,
        Part::Microsecond => seconds * 1_000_000 + nanos / 1_000,
        _ => seconds * 1_000_000_000 + nanos,
    }
}

fn date_trunc(
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    policy: WeekPolicy,
) -> Result<ArrayRef> {
    let Some(kind) = kind_of(args[1].data_type()) else {
        return Err(DataFusionError::Execution(format!(
            "DATE_TRUNC expects a date, time, or timestamp, got {}",
            args[1].data_type()
        )));
    };
    let mut dates = Vec::with_capacity(rows);
    let mut times = Vec::with_capacity(rows);
    let mut stamps = Vec::with_capacity(rows);
    for row in 0..rows {
        let Some(part) = part_at(args.first(), row) else {
            push_none(kind, &mut dates, &mut times, &mut stamps);
            continue;
        };
        let Some(value) = temporal_at(&args[1], row, session_tz)? else {
            push_none(kind, &mut dates, &mut times, &mut stamps);
            continue;
        };
        match kind {
            Kind::Date => dates.push(trunc_date(value.wallclock.date(), part, policy)),
            Kind::Time => {
                if !part.is_time_part() {
                    return Err(DataFusionError::Execution(format!(
                        "DATE_TRUNC with part '{}' is not supported for TIME values",
                        part_name(part)
                    )));
                }
                times.push(trunc_time(value.wallclock.time(), part));
            }
            Kind::Ntz => stamps.push(trunc_stamp(value.wallclock, part, policy)),
            _ => stamps.push(trunc_stamp(value.wallclock, part, policy)),
        }
    }
    Ok(match kind {
        Kind::Date => date_array(dates),
        Kind::Time => time_array(times),
        Kind::Ntz => timestamp_array(Kind::Ntz, stamps, session_tz),
        _ => timestamp_array(Kind::Ltz, stamps, session_tz),
    })
}

fn trunc_date(date: NaiveDate, part: Part, policy: WeekPolicy) -> Option<NaiveDate> {
    Some(match part {
        Part::Year => NaiveDate::from_ymd_opt(date.year(), 1, 1)?,
        Part::Quarter => {
            NaiveDate::from_ymd_opt(date.year(), (quarter(date) as u32 - 1) * 3 + 1, 1)?
        }
        Part::Month => NaiveDate::from_ymd_opt(date.year(), date.month(), 1)?,
        Part::Week => policy.trunc_week(date),
        Part::WeekIso => WeekPolicy::trunc_iso_week(date),
        // A DATE has no smaller components, so a sub-day truncation is a no-op.
        _ => date,
    })
}

fn trunc_time(time: NaiveTime, part: Part) -> Option<NaiveTime> {
    Some(match part {
        Part::Hour => NaiveTime::from_hms_opt(time.hour(), 0, 0)?,
        Part::Minute => NaiveTime::from_hms_opt(time.hour(), time.minute(), 0)?,
        Part::Second => NaiveTime::from_hms_opt(time.hour(), time.minute(), time.second())?,
        Part::Millisecond => NaiveTime::from_hms_nano_opt(
            time.hour(),
            time.minute(),
            time.second(),
            time.nanosecond() / 1_000_000 * 1_000_000,
        )?,
        Part::Microsecond => NaiveTime::from_hms_nano_opt(
            time.hour(),
            time.minute(),
            time.second(),
            time.nanosecond() / 1_000 * 1_000,
        )?,
        _ => time,
    })
}

fn trunc_stamp(value: NaiveDateTime, part: Part, policy: WeekPolicy) -> Option<NaiveDateTime> {
    if part.is_time_part() {
        return Some(value.date().and_time(trunc_time(value.time(), part)?));
    }
    trunc_date(value.date(), part, policy)?.and_hms_opt(0, 0, 0)
}

fn add_months_udf(
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    settings: &DateTimeSettings,
    formats: &FormatArgument,
) -> Result<ArrayRef> {
    let Some(kind) = argument_kind(DtFunction::AddMonths, args[0].data_type()) else {
        return Err(DataFusionError::Execution(format!(
            "ADD_MONTHS expects a date or timestamp, got {}",
            args[0].data_type()
        )));
    };
    let mut dates = Vec::with_capacity(rows);
    let mut stamps = Vec::with_capacity(rows);
    for row in 0..rows {
        let months = number_at(&args[1], row)?;
        let value = temporal_arg(&args[0], row, session_tz, settings, formats)?;
        match (months, value) {
            (Some(months), Some(value)) => {
                let shifted =
                    dt_semantics::add_months(value.wallclock.date(), months.round() as i64, true)
                        .map(|date| date.and_time(value.wallclock.time()));
                match kind {
                    Kind::Date => dates.push(shifted.map(|value| value.date())),
                    _ => stamps.push(shifted),
                }
            }
            _ => match kind {
                Kind::Date => dates.push(None),
                _ => stamps.push(None),
            },
        }
    }
    Ok(match kind {
        Kind::Date => date_array(dates),
        Kind::Ntz => timestamp_array(Kind::Ntz, stamps, session_tz),
        _ => timestamp_array(Kind::Ltz, stamps, session_tz),
    })
}

fn months_between_udf(args: &[ArrayRef], rows: usize, session_tz: Tz) -> Result<ArrayRef> {
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let (Some(left), Some(right)) = (
            temporal_at(&args[0], row, session_tz)?,
            temporal_at(&args[1], row, session_tz)?,
        ) else {
            out.push(None);
            continue;
        };
        out.push(Some(months_between(left.wallclock, right.wallclock)));
    }
    Ok(float_array(out))
}

fn last_day(
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    policy: WeekPolicy,
) -> Result<ArrayRef> {
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        // The rewriter always passes a part, defaulting to `month`; a NULL here
        // is one the caller wrote, which live answers with NULL.
        let part = match part_at(args.get(1), row) {
            Some(part) => Some(part),
            None if args.get(1).is_some_and(|part| is_null_value(part, row)) => None,
            None => Some(Part::Month),
        };
        let (Some(part), Some(value)) = (part, temporal_at(&args[0], row, session_tz)?) else {
            out.push(None);
            continue;
        };
        let date = value.wallclock.date();
        let last = (|| -> Option<NaiveDate> {
            Some(match part {
                Part::Year => NaiveDate::from_ymd_opt(date.year(), 12, 31)?,
                Part::Quarter => {
                    let end_month = (quarter(date) as u32 - 1) * 3 + 3;
                    last_day_of_month(NaiveDate::from_ymd_opt(date.year(), end_month, 1)?)
                }
                Part::Week => policy.last_day_of_week(date),
                Part::WeekIso => WeekPolicy::trunc_iso_week(date) + Days::new(6),
                _ => last_day_of_month(date),
            })
        })();
        out.push(last);
    }
    Ok(date_array(out))
}

fn adjacent_day(
    function: DtFunction,
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    settings: &DateTimeSettings,
    formats: &FormatArgument,
) -> Result<ArrayRef> {
    let forward = function == DtFunction::NextDay;
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let Some(target) = args.get(1).and_then(|array| text_at(array, row)) else {
            out.push(None);
            continue;
        };
        let Some(weekday) = parse_day_of_week(&target) else {
            return Err(DataFusionError::Execution(format!(
                "invalid day of week '{target}'; expected a day name such as 'Monday' or 'mo'"
            )));
        };
        let Some(value) = temporal_arg(&args[0], row, session_tz, settings, formats)? else {
            out.push(None);
            continue;
        };
        let date = value.wallclock.date();
        let current = i64::from(date.weekday().num_days_from_monday());
        let target = i64::from(weekday.num_days_from_monday());
        let delta = if forward {
            let delta = (target - current).rem_euclid(7);
            if delta == 0 { 7 } else { delta }
        } else {
            let delta = (current - target).rem_euclid(7);
            if delta == 0 { -7 } else { -delta }
        };
        out.push(date.checked_add_signed(Duration::days(delta)));
    }
    Ok(date_array(out))
}

/// Snowflake matches the first two characters of the day name,
/// case-insensitively, ignoring leading spaces and trailing characters.
fn parse_day_of_week(text: &str) -> Option<chrono::Weekday> {
    use chrono::Weekday;
    let trimmed = text.trim_start();
    let prefix = trimmed.get(..2)?.to_ascii_lowercase();
    Some(match prefix.as_str() {
        "su" => Weekday::Sun,
        "mo" => Weekday::Mon,
        "tu" => Weekday::Tue,
        "we" => Weekday::Wed,
        "th" => Weekday::Thu,
        "fr" => Weekday::Fri,
        "sa" => Weekday::Sat,
        _ => return None,
    })
}

fn day_name(
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    _policy: WeekPolicy,
    settings: &DateTimeSettings,
    formats: &FormatArgument,
) -> Result<ArrayRef> {
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let Some(value) = temporal_arg(&args[0], row, session_tz, settings, formats)? else {
            out.push(None);
            continue;
        };
        let name = match value.wallclock.date().weekday() {
            chrono::Weekday::Mon => "Mon",
            chrono::Weekday::Tue => "Tue",
            chrono::Weekday::Wed => "Wed",
            chrono::Weekday::Thu => "Thu",
            chrono::Weekday::Fri => "Fri",
            chrono::Weekday::Sat => "Sat",
            chrono::Weekday::Sun => "Sun",
        };
        out.push(Some(name.to_string()));
    }
    Ok(string_array(out))
}

fn month_name(
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    settings: &DateTimeSettings,
    formats: &FormatArgument,
) -> Result<ArrayRef> {
    const NAMES: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let Some(value) = temporal_arg(&args[0], row, session_tz, settings, formats)? else {
            out.push(None);
            continue;
        };
        out.push(Some(NAMES[value.wallclock.month0() as usize].to_string()));
    }
    Ok(string_array(out))
}

fn time_slice(
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    policy: WeekPolicy,
) -> Result<ArrayRef> {
    let Some(kind) = kind_of(args[0].data_type()) else {
        return Err(DataFusionError::Execution(format!(
            "TIME_SLICE expects a date or TIMESTAMP_NTZ, got {}",
            args[0].data_type()
        )));
    };
    let mut dates = Vec::with_capacity(rows);
    let mut stamps = Vec::with_capacity(rows);
    for row in 0..rows {
        let length = integer_at(&args[1], row)?;
        let part = part_at(args.get(2), row);
        let end = args
            .get(3)
            .and_then(|array| text_at(array, row))
            .map(|text| text.trim().eq_ignore_ascii_case("end"))
            .unwrap_or(false);
        let value = temporal_at(&args[0], row, session_tz)?;
        let (Some(length), Some(part), Some(value)) = (length, part, value) else {
            match kind {
                Kind::Date => dates.push(None),
                _ => stamps.push(None),
            }
            continue;
        };
        if !(1..=dt_semantics::MAX_SLICE_LENGTH).contains(&length) {
            return Err(DataFusionError::Execution(format!(
                "TIME_SLICE slice_length must be between 1 and {}, got {length}",
                dt_semantics::MAX_SLICE_LENGTH
            )));
        }
        let start = dt_semantics::time_slice_start(value.wallclock, length, part, policy);
        let result = match start {
            Some(start) if end => slice_advance(start, length, part),
            other => other,
        };
        match kind {
            Kind::Date => dates.push(result.map(|value| value.date())),
            _ => stamps.push(result),
        }
    }
    Ok(match kind {
        Kind::Date => date_array(dates),
        _ => timestamp_array(Kind::Ntz, stamps, session_tz),
    })
}

/// The end of a slice is the start of the next one, not the last value in it.
fn slice_advance(start: NaiveDateTime, length: i64, part: Part) -> Option<NaiveDateTime> {
    match part {
        Part::Year => dt_semantics::add_months(start.date(), length.checked_mul(12)?, false)
            .and_then(|date| date.and_hms_opt(0, 0, 0)),
        Part::Quarter => dt_semantics::add_months(start.date(), length.checked_mul(3)?, false)
            .and_then(|date| date.and_hms_opt(0, 0, 0)),
        Part::Month => dt_semantics::add_months(start.date(), length, false)
            .and_then(|date| date.and_hms_opt(0, 0, 0)),
        Part::Week | Part::WeekIso => start.checked_add_signed(Duration::try_weeks(length)?),
        Part::Day => start.checked_add_signed(Duration::try_days(length)?),
        Part::Hour => start.checked_add_signed(Duration::try_hours(length)?),
        Part::Minute => start.checked_add_signed(Duration::try_minutes(length)?),
        Part::Second => start.checked_add_signed(Duration::try_seconds(length)?),
        _ => Some(start),
    }
}

fn to_date(
    function: DtFunction,
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    settings: &DateTimeSettings,
) -> Result<ArrayRef> {
    let strict = function == DtFunction::ToDate;
    let formats = FormatArgument::new(args.get(1), settings, InputFamily::Date);
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let converted = convert_to_date(
            &args[0],
            row,
            session_tz,
            settings,
            InputFamily::Date,
            &formats,
        );
        match converted {
            Ok(value) => out.push(value),
            Err(error) if strict => return Err(error),
            Err(_) => out.push(None),
        }
    }
    Ok(date_array(out))
}

fn convert_to_date(
    array: &ArrayRef,
    row: usize,
    session_tz: Tz,
    settings: &DateTimeSettings,
    family: InputFamily,
    formats: &FormatArgument,
) -> Result<Option<NaiveDate>> {
    if is_null_value(array, row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Utf8 | DataType::Utf8View => {
            let Some(text) = text_at(array, row) else {
                return Ok(None);
            };
            if let Some(format) = formats.resolve(row, settings, family)? {
                let parsed = format
                    .parse_text(&text, settings.century())
                    .map_err(|error| {
                        DataFusionError::Execution(format!(
                            "cannot parse '{text}' as DATE with format '{}': {error}",
                            format_source(formats.array.as_ref(), settings, family)
                        ))
                    })?;
                return Ok(Some(parsed.wallclock.date()));
            }
            auto_date(&text)
                .map(Some)
                .ok_or_else(|| conversion_error(&text, "DATE"))
        }
        DataType::Int64
        | DataType::Int32
        | DataType::Float64
        | DataType::Float32
        | DataType::Decimal128(_, _) => {
            let Some(number) = number_at(array, row)? else {
                return Ok(None);
            };
            let unit = EpochUnit::from_magnitude(number as i64);
            let (seconds, nanos) = unit.split(number as i64);
            Ok(DateTime::from_timestamp(seconds, nanos as u32)
                .map(|value| value.naive_utc().date()))
        }
        _ => match kind_of(array.data_type()) {
            // `functions/to_date`: a TIME has no date, and "for all other
            // values, a conversion error is generated".
            Some(Kind::Time) => Err(DataFusionError::Execution(
                "cannot convert TIME to DATE".to_string(),
            )),
            Some(_) => Ok(temporal_at(array, row, session_tz)?.map(|value| value.wallclock.date())),
            None => Err(DataFusionError::Execution(format!(
                "cannot convert {} to DATE",
                array.data_type()
            ))),
        },
    }
}

fn to_time(
    function: DtFunction,
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    settings: &DateTimeSettings,
) -> Result<ArrayRef> {
    let strict = function == DtFunction::ToTime;
    let formats = FormatArgument::new(args.get(1), settings, InputFamily::Time);
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let precision = cast_precision(args, row)?;
        match convert_to_time(&args[0], row, session_tz, settings, &formats) {
            Ok(value) => out.push(value.map(|time| match precision {
                Some(precision) => truncate_time_to_precision(time, precision),
                None => time,
            })),
            Err(error) if strict => return Err(error),
            Err(_) => out.push(None),
        }
    }
    Ok(time_array(out))
}

fn convert_to_time(
    array: &ArrayRef,
    row: usize,
    session_tz: Tz,
    settings: &DateTimeSettings,
    formats: &FormatArgument,
) -> Result<Option<NaiveTime>> {
    if is_null_value(array, row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Utf8 | DataType::Utf8View => {
            let Some(text) = text_at(array, row) else {
                return Ok(None);
            };
            if let Some(format) = formats.resolve(row, settings, InputFamily::Time)? {
                let parsed = format
                    .parse_text(&text, settings.century())
                    .map_err(|error| {
                        DataFusionError::Execution(format!(
                            "cannot parse '{text}' as TIME with format '{}': {error}",
                            format_source(formats.array.as_ref(), settings, InputFamily::Time)
                        ))
                    })?;
                return Ok(Some(parsed.wallclock.time()));
            }
            if let Ok(integer) = text.trim().parse::<i64>() {
                let unit = EpochUnit::from_magnitude(integer);
                let (seconds, nanos) = unit.split(integer);
                // The integer's instant is reduced modulo one day: its time of
                // day, not its date, is what a TIME keeps.
                let seconds_of_day = seconds.rem_euclid(86_400);
                return Ok(NaiveTime::from_num_seconds_from_midnight_opt(
                    seconds_of_day as u32,
                    nanos as u32,
                ));
            }
            if let Some(time) = parse_time_text(&text) {
                return Ok(Some(time));
            }
            if let Some((value, _)) = parse_timestamp(&text) {
                return Ok(Some(value.time()));
            }
            // A text that is neither a time nor a timestamp is an error, which
            // `TRY_TO_TIME` turns into NULL on the way out.
            Err(conversion_error(&text, "TIME"))
        }
        DataType::Int64 | DataType::Int32 | DataType::Float64 | DataType::Float32 => {
            let Some(number) = number_at(array, row)? else {
                return Ok(None);
            };
            let unit = EpochUnit::from_magnitude(number as i64);
            let (seconds, nanos) = unit.split(number as i64);
            Ok(NaiveTime::from_num_seconds_from_midnight_opt(
                seconds.rem_euclid(86_400) as u32,
                nanos as u32,
            ))
        }
        _ => match kind_of(array.data_type()) {
            Some(_) => Ok(temporal_at(array, row, session_tz)?.map(|value| value.wallclock.time())),
            None => Err(DataFusionError::Execution(format!(
                "cannot convert {} to TIME",
                array.data_type()
            ))),
        },
    }
}

fn to_timestamp(
    function: DtFunction,
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    settings: &DateTimeSettings,
) -> Result<ArrayRef> {
    let strict = !matches!(
        function,
        DtFunction::TryToTimestampNtz
            | DtFunction::TryToTimestampLtz
            | DtFunction::TryToTimestampTz
    );
    let kind = match function {
        DtFunction::ToTimestampNtz | DtFunction::TryToTimestampNtz => Kind::Ntz,
        DtFunction::ToTimestampLtz | DtFunction::TryToTimestampLtz => Kind::Ltz,
        _ => Kind::Tz,
    };
    // The second argument is a zone or a format. A constant one is classified
    // once, outside the loop: a zone name is not a format and must not be handed
    // to the format cache, which would report it as a bad format.
    let constant_second = args
        .get(1)
        .filter(|array| array.len() <= 1 || matches!(array.data_type(), DataType::Null))
        .and_then(|array| text_at(array, 0));
    let constant_is_zone = constant_second
        .as_deref()
        .is_some_and(|text| text.trim().parse::<Tz>().is_ok());
    let format_source = if constant_is_zone { None } else { args.get(1) };
    let formats = FormatArgument::new(format_source, settings, InputFamily::Timestamp);
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        // The second argument of a `TIMESTAMP_TZ` conversion is a time zone or a
        // format: an IANA name is a zone, anything else is a format.
        let second = args.get(1).and_then(|array| text_at(array, row));
        let second_is_zone = second
            .as_deref()
            .is_some_and(|text| text.trim().parse::<Tz>().is_ok());
        let zone = if second_is_zone {
            second
                .as_deref()
                .and_then(|text| text.trim().parse::<Tz>().ok())
        } else {
            None
        };
        // The second argument is documented as a time zone for the `_TZ`
        // variants and as a format for the `timestampFunction(<string>, <format>)`
        // shape; when it is neither, say so instead of reporting a parse miss
        // against a format that was meant to be a zone (or vice versa).
        if let Some(text) = second
            .as_deref()
            .map(str::trim)
            .filter(|text| !text.is_empty())
            && !second_is_zone
            && !Format::parse(text).is_ok_and(|format| format.has_tokens())
        {
            return Err(DataFusionError::Execution(format!(
                "invalid time zone or format '{text}'; use an IANA name such as \
                 'America/Los_Angeles' or a format such as 'YYYY-MM-DD'"
            )));
        }
        let converted = match convert_to_timestamp(
            &args[0],
            row,
            session_tz,
            zone,
            settings,
            (!second_is_zone).then_some(&formats),
        ) {
            Ok(value) => value,
            Err(error) if strict => return Err(error),
            Err(_) => {
                out.push(None);
                continue;
            }
        };
        // NTZ keeps the wallclock (or the UTC one when the input was an
        // instant); LTZ/TZ store the instant, and `timestamp_array` re-anchors
        // the session wallclock it is handed.
        let precision = cast_precision(args, row)?;
        out.push(
            converted
                .map(|converted| match (kind, converted) {
                    // NTZ has no zone: it keeps the wallclock as written, dropping any
                    // offset (functions/to_timestamp: "the time zone information is
                    // lost").
                    (Kind::Ntz, Converted::Instant(instant)) => instant.naive_utc(),
                    (Kind::Ntz, Converted::Wall { wallclock, .. }) => wallclock,
                    (_, Converted::Instant(instant)) => {
                        instant.with_timezone(&session_tz).naive_local()
                    }
                    // An offset already fixes the instant; without one the wallclock
                    // belongs to the requested zone (or the session zone).
                    (_, Converted::Wall { wallclock, offset }) => match offset {
                        Some(minutes) => (wallclock.and_utc()
                            - Duration::minutes(i64::from(minutes)))
                        .with_timezone(&session_tz)
                        .naive_local(),
                        None => localize(wallclock, zone.unwrap_or(session_tz))
                            .with_timezone(&session_tz)
                            .naive_local(),
                    },
                })
                // A cast to a precision narrows the value itself.
                .map(|wallclock| match precision {
                    Some(precision) => truncate_to_precision(wallclock, precision),
                    None => wallclock,
                }),
        );
    }
    Ok(timestamp_array(kind, out, session_tz))
}

/// Narrow a wallclock to `precision` fractional digits, truncating (Snowflake's
/// docs are silent on rounding; truncation matches what the format model does).
fn truncate_to_precision(value: NaiveDateTime, precision: u8) -> NaiveDateTime {
    if precision >= 9 {
        return value;
    }
    let keep = 10_u32.pow(u32::from(precision));
    let nanos = (value.and_utc().timestamp_subsec_nanos() / (1_000_000_000 / keep))
        * (1_000_000_000 / keep);
    value.with_nanosecond(nanos).unwrap_or(value)
}

/// Narrow a time of day to `precision` fractional digits, truncating.
fn truncate_time_to_precision(time: NaiveTime, precision: u8) -> NaiveTime {
    if precision >= 9 {
        return time;
    }
    let unit = 10_u32.pow(9 - u32::from(precision));
    let nanos = (time.nanosecond() / unit) * unit;
    NaiveTime::from_hms_nano_opt(time.hour(), time.minute(), time.second(), nanos).unwrap_or(time)
}

/// The cast precision a conversion was given, if any.
///
/// The second payload argument is a zone or a format for the SQL spellings, and
/// a number only when a cast carries its precision.
fn cast_precision(args: &[ArrayRef], row: usize) -> Result<Option<u8>> {
    let Some(array) = args.get(1) else {
        return Ok(None);
    };
    if !is_numeric_type(array.data_type()) {
        return Ok(None);
    }
    Ok(integer_at(array, row)?.and_then(|value| u8::try_from(value).ok()))
}

/// What a conversion produced.
enum Converted {
    /// A wallclock, plus the offset written next to it if there was one.
    Wall {
        wallclock: NaiveDateTime,
        offset: Option<i32>,
    },
    /// An instant, from a numeric epoch argument.
    Instant(DateTime<Utc>),
}

fn convert_to_timestamp(
    array: &ArrayRef,
    row: usize,
    session_tz: Tz,
    _zone: Option<Tz>,
    settings: &DateTimeSettings,
    formats: Option<&FormatArgument>,
) -> Result<Option<Converted>> {
    if is_null_value(array, row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Utf8 | DataType::Utf8View => {
            let Some(text) = text_at(array, row) else {
                return Ok(None);
            };
            let format = formats
                .map(|formats| formats.resolve(row, settings, InputFamily::Timestamp))
                .transpose()?
                .flatten();
            if let Some(format) = format {
                let parsed = format
                    .parse_text(&text, settings.century())
                    .map_err(|error| {
                        DataFusionError::Execution(format!(
                            "cannot parse '{text}' as TIMESTAMP with format '{}': {error}",
                            format_source(
                                formats.and_then(|formats| formats.array.as_ref()),
                                settings,
                                InputFamily::Timestamp,
                            )
                        ))
                    })?;
                return Ok(Some(Converted::Wall {
                    wallclock: parsed.wallclock,
                    offset: parsed.offset_minutes,
                }));
            }
            if let Ok(integer) = text.trim().parse::<i64>() {
                let unit = EpochUnit::from_magnitude(integer);
                let (seconds, nanos) = unit.split(integer);
                return Ok(DateTime::from_timestamp(seconds, nanos as u32).map(Converted::Instant));
            }
            let (wallclock, offset) =
                parse_timestamp(&text).ok_or_else(|| conversion_error(&text, "TIMESTAMP"))?;
            Ok(Some(Converted::Wall { wallclock, offset }))
        }
        DataType::Int64 | DataType::Int32 | DataType::Float64 | DataType::Float32 => {
            let Some(number) = number_at(array, row)? else {
                return Ok(None);
            };
            let unit = EpochUnit::from_magnitude(number as i64);
            let (seconds, nanos) = unit.split(number as i64);
            Ok(DateTime::from_timestamp(seconds, nanos as u32).map(Converted::Instant))
        }
        _ => match kind_of(array.data_type()) {
            // A DATE is midnight wallclock in the target mapping's zone.
            Some(Kind::Date) => {
                Ok(
                    temporal_at(array, row, session_tz)?.map(|value| Converted::Wall {
                        wallclock: value.wallclock.date().and_hms_opt(0, 0, 0).unwrap(),
                        offset: None,
                    }),
                )
            }
            Some(_) => Ok(
                temporal_at(array, row, session_tz)?.map(|value| Converted::Wall {
                    wallclock: value.wallclock,
                    offset: None,
                }),
            ),
            None => Err(DataFusionError::Execution(format!(
                "cannot convert {} to TIMESTAMP",
                array.data_type()
            ))),
        },
    }
}

/// A format argument that is constant for the whole batch, parsed once.
///
/// The explicit argument is usually a literal or NULL; only a per-row format
/// column needs a parse per row, so the common case is hoisted out of the loop.
struct FormatArgument {
    constant: Option<Option<Format>>,
    /// A constant argument that does not parse: reported for every row rather
    /// than silently falling back to AUTO.
    error: Option<String>,
    array: Option<ArrayRef>,
}

impl FormatArgument {
    fn new(array: Option<&ArrayRef>, settings: &DateTimeSettings, family: InputFamily) -> Self {
        let mut error = None;
        let mut parse = |explicit: Option<&str>| {
            let text = dt_format::resolve_input_format(explicit, settings.input_format(family))?;
            match Format::parse(text) {
                Ok(format) => Some(format),
                Err(message) => {
                    error = Some(format!("invalid {family:?} format '{text}': {message}"));
                    None
                }
            }
        };
        // A constant argument, or none at all. No argument means the session
        // picture describes the whole batch, so it is resolved once: resolving it
        // per row re-parsed it for every value in a text scan.
        let constant = match array {
            None => Some(parse(None)),
            Some(array) if array.len() <= 1 || matches!(array.data_type(), DataType::Null) => {
                Some(parse(text_at(array, 0).as_deref()))
            }
            Some(_) => None,
        };
        Self {
            constant,
            error,
            array: array.cloned(),
        }
    }

    fn resolve(
        &self,
        row: usize,
        settings: &DateTimeSettings,
        family: InputFamily,
    ) -> Result<Option<Format>> {
        if let Some(error) = &self.error {
            return Err(DataFusionError::Execution(error.clone()));
        }
        if let Some(constant) = &self.constant {
            return Ok(constant.clone());
        }
        input_format(self.array.as_ref(), row, settings, family)
    }
}

/// The input format for this row: the explicit argument, else the session
/// parameter, else `None` (AUTO).
fn input_format(
    format_argument: Option<&ArrayRef>,
    row: usize,
    settings: &DateTimeSettings,
    family: InputFamily,
) -> Result<Option<Format>> {
    let explicit = format_argument.and_then(|array| text_at(array, row));
    let Some(text) =
        dt_format::resolve_input_format(explicit.as_deref(), settings.input_format(family))
    else {
        return Ok(None);
    };
    let format = Format::parse(text).map_err(|error| {
        DataFusionError::Execution(format!("invalid {family:?} format '{text}': {error}"))
    })?;
    if !format.has_tokens() {
        return Err(DataFusionError::Execution(format!(
            "invalid {family:?} input format '{text}': no date/time format elements"
        )));
    }
    Ok(Some(format))
}

/// The format string an error message should quote.
fn format_source(
    format_argument: Option<&ArrayRef>,
    settings: &DateTimeSettings,
    family: InputFamily,
) -> String {
    format_argument
        .and_then(|array| text_at(array, 0))
        .filter(|text| !text.trim().eq_ignore_ascii_case("auto"))
        .unwrap_or_else(|| settings.input_format(family).to_string())
}

/// The error a temporal text that does not parse raises.
///
/// Snowflake names the type it read and the text as written — `Time '25:00:00'
/// is not recognized` — under one code per type, so an unreadable value is a
/// data error the client can classify rather than a generic execution failure.
fn conversion_error(text: &str, target: &str) -> DataFusionError {
    let target = match target {
        "DATE" => "Date",
        "TIME" => "Time",
        _ => "Timestamp",
    };
    EmulatorError::TemporalNotRecognized {
        target,
        text: text.to_string(),
    }
    .into()
}

/// AUTO date parsing for a string, which is what `TO_DATE` applies to a VARCHAR
/// and, through the string conversion, to the string inside a VARIANT.
///
/// A timestamp string keeps its date part: "The TO_DATE function accepts
/// TIMESTAMP values and strings in TIMESTAMP format, but discards the time
/// information" [docs: `functions/to_date`]. A string holding an integer is an
/// epoch reading whose unit the magnitude selects [docs:
/// `functions/to_date#usage-notes`].
pub(super) fn auto_date(text: &str) -> Option<NaiveDate> {
    if let Ok(integer) = text.trim().parse::<i64>() {
        let unit = EpochUnit::from_magnitude(integer);
        let (seconds, _) = unit.split(integer);
        return DateTime::from_timestamp(seconds, 0).map(|value| value.naive_utc().date());
    }
    parse_date(text).or_else(|| parse_timestamp(text).map(|(value, _)| value.date()))
}

/// Remove a trailing `Z` or `±HH:MM` / `±HHMM` zone from a time string.
fn strip_time_offset(text: &str) -> Option<&str> {
    let trimmed = text.trim_end();
    if let Some(base) = trimmed
        .strip_suffix('Z')
        .or_else(|| trimmed.strip_suffix('z'))
    {
        return Some(base.trim_end());
    }
    let bytes = trimmed.as_bytes();
    for (index, character) in trimmed.char_indices().rev() {
        if !matches!(character, '+' | '-') {
            continue;
        }
        let body = &trimmed[index + character.len_utf8()..];
        let digits: String = match body.char_indices().count() {
            4 => body.chars().collect(),
            5 if body.as_bytes().get(2) == Some(&b':') => body.replace(':', ""),
            _ => continue,
        };
        if digits.len() != 4 || !digits.chars().all(|value| value.is_ascii_digit()) {
            continue;
        }
        // An offset sign follows the time, either directly or after a space;
        // a leading sign (the numeric epoch string `'-1'`) is not an offset.
        if index == 0
            || !(bytes[index - 1].is_ascii_digit() || bytes[index - 1].is_ascii_whitespace())
        {
            continue;
        }
        let hours: u32 = digits[..2].parse().ok()?;
        let minutes: u32 = digits[2..].parse().ok()?;
        if hours > 18 || minutes > 59 {
            continue;
        }
        return Some(trimmed[..index].trim_end());
    }
    None
}

/// The `H:M[:S[.f]]` a TIME accepts, with each component inside the documented
/// range.
///
/// `NaiveTime` reads `12:00:60` as a leap second and reports the next second,
/// where live answers `100108`; taking the fields here keeps `60` out.
/// `AM`/`PM` is honoured the way live reads it (`'12:00:00 PM'` is noon).
fn parse_time_text(text: &str) -> Option<NaiveTime> {
    let text = text.trim();
    // ISO time formats allow a trailing zone offset (`12:00:00 +02:00`, `…Z`);
    // a TIME keeps the wallclock and drops the zone.
    let text = strip_time_offset(text).unwrap_or(text);
    let (text, hour_meridiem) = match text.rsplit_once(' ') {
        Some((rest, meridiem)) if meridiem.eq_ignore_ascii_case("am") => {
            (rest.trim_end(), Some(false))
        }
        Some((rest, meridiem)) if meridiem.eq_ignore_ascii_case("pm") => {
            (rest.trim_end(), Some(true))
        }
        _ => (text, None),
    };
    let mut fields = text.split(':');
    let hour: u32 = fields.next()?.trim().parse().ok()?;
    let minute: u32 = fields.next()?.trim().parse().ok()?;
    let (second, nanos) = match fields.next() {
        Some(field) => {
            let (whole, fraction) = field.trim().split_once('.').unwrap_or((field.trim(), ""));
            let second: u32 = whole.parse().ok()?;
            (second, fraction_nanos(fraction)?)
        }
        None => (0, 0),
    };
    if fields.next().is_some() {
        return None;
    }
    let hour = match hour_meridiem {
        Some(false) if (1..=12).contains(&hour) => hour % 12,
        Some(true) if (1..=12).contains(&hour) => hour % 12 + 12,
        Some(_) => return None,
        None => hour,
    };
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    NaiveTime::from_hms_nano_opt(hour, minute, second, nanos)
}

/// The nanoseconds a written fraction stands for, truncated past the ninth
/// digit.
///
/// A TIME keeps nanoseconds, so `'23:59:59.999999999'` is a value and not a
/// rounded microsecond; the driver truncates on read, as it does against live.
fn fraction_nanos(fraction: &str) -> Option<u32> {
    if fraction.is_empty() {
        return Some(0);
    }
    if !fraction.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    fraction
        .chars()
        .chain(std::iter::repeat('0'))
        .take(9)
        .collect::<String>()
        .parse()
        .ok()
}

fn parse_date(text: &str) -> Option<NaiveDate> {
    let text = text.trim();
    for format in ["%Y-%m-%d", "%Y-%m-%d %H:%M:%S%.f", "%m/%d/%Y"] {
        if let Ok(value) = NaiveDate::parse_from_str(text, format) {
            return Some(value);
        }
    }
    NaiveDate::parse_from_str(text, "%Y%m%d")
        .ok()
        .or_else(|| NaiveDate::parse_from_str(text, "%d-%b-%Y").ok())
}

/// AUTO timestamp parsing: ISO-ish forms, optional `T` separator, optional
/// offset suffix.
///
/// The offset is returned rather than applied: a `TIMESTAMP_NTZ` result keeps
/// the wallclock as written and drops the offset, while `TIMESTAMP_LTZ`/`_TZ`
/// results keep the instant.
fn parse_timestamp(text: &str) -> Option<(NaiveDateTime, Option<i32>)> {
    let normalized = text.trim().replace('T', " ");
    if let Some((wallclock, offset)) = split_offset(&normalized) {
        return Some((parse_naive_base(&wallclock)?, offset));
    }
    for format in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M"] {
        if let Ok(value) = NaiveDateTime::parse_from_str(&normalized, format) {
            return Some((value, None));
        }
    }
    parse_date(&normalized).map(|date| (date.and_hms_opt(0, 0, 0).unwrap(), None))
}

/// Split a trailing `Z`, `+HH:MM`, `+HHMM`, or `-HH:MM` off a timestamp.
///
/// The scan is char-based on purpose: slicing the last six *bytes* of a string
/// panics when a multibyte character straddles that boundary, and the text here
/// comes from user data.
fn split_offset(text: &str) -> Option<(String, Option<i32>)> {
    let trimmed = text.trim_end();
    if let Some(base) = trimmed
        .strip_suffix('Z')
        .or_else(|| trimmed.strip_suffix('z'))
    {
        return Some((base.trim_end().to_string(), Some(0)));
    }
    // Take the last offset-looking suffix, so the `-` of `2024-01-01` (whose
    // tail is not an offset) never wins over a real one.
    let mut found = None;
    for (index, character) in trimmed.char_indices() {
        if !matches!(character, '+' | '-') {
            continue;
        }
        let body = &trimmed[index + character.len_utf8()..];
        let Some(minutes) = parse_offset_body(body) else {
            continue;
        };
        let signed = if character == '-' { -minutes } else { minutes };
        found = Some((trimmed[..index].trim_end().to_string(), signed));
    }
    found.map(|(base, minutes)| (base, Some(minutes)))
}

/// `HHMM` or `HH:MM` → minutes, unsigned.
///
/// Strict on purpose: `2024-01-01` also ends in something that looks like an
/// offset after the `-`.
fn parse_offset_body(body: &str) -> Option<i32> {
    let body = body.trim_end();
    let digits: String = match body.char_indices().count() {
        4 => body.chars().collect(),
        5 if body.as_bytes().get(2) == Some(&b':') => body.replace(':', ""),
        _ => return None,
    };
    if digits.len() != 4 || !digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let hours: i32 = digits[..2].parse().ok()?;
    let minutes: i32 = digits[2..].parse().ok()?;
    if hours > 18 || minutes > 59 {
        return None;
    }
    Some(hours * 60 + minutes)
}

fn parse_naive_base(text: &str) -> Option<NaiveDateTime> {
    for format in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M"] {
        if let Ok(value) = NaiveDateTime::parse_from_str(text, format) {
            return Some(value);
        }
    }
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
}

fn convert_timezone_ntz(
    args: &[ArrayRef],
    rows: usize,
    _session_tz: Tz,
    settings: &DateTimeSettings,
    formats: &FormatArgument,
) -> Result<ArrayRef> {
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let source = zone_argument(args.first(), row)?;
        let target = zone_argument(args.get(1), row)?;
        // The value side reads a VARCHAR through the TIMESTAMP_NTZ reader; a
        // typed value keeps the UTC wallclock this form has always used.
        let value = temporal_arg(&args[2], row, Tz::UTC, settings, formats)?;
        match (source, target, value) {
            (Some(source), Some(target), Some(value)) => {
                out.push(Some(shift_into_session(value.wallclock, source, target)));
            }
            _ => out.push(None),
        }
    }
    Ok(timestamp_array(Kind::Ntz, out, Tz::UTC))
}

/// The UTC instant a 2-argument `CONVERT_TIMEZONE` returns.
///
/// The source zone comes from the value: TZ keeps its own instant, LTZ is a UTC
/// instant already, and NTZ/DATE are read as wallclock in the session zone. A
/// VARCHAR is read as TIMESTAMP_NTZ first, as in the three-argument form.
fn tz_convert_instant(
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    settings: &DateTimeSettings,
    formats: &FormatArgument,
) -> Result<ArrayRef> {
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let Some(value) = temporal_arg(&args[0], row, session_tz, settings, formats)? else {
            out.push(None);
            continue;
        };
        out.push(Some(utc_instant(value, session_tz).naive_utc()));
    }
    Ok(timestamp_array_utc(Kind::Tz, out))
}

/// The offset a TZ value displays, in minutes east of UTC.
///
/// For `TO_TIMESTAMP_TZ` an offset written in the value wins (Snowflake stores
/// the offset, not the zone); otherwise the requested zone's offset applies, and
/// with no zone argument the session zone does. For `CONVERT_TIMEZONE` the
/// source is first read as NTZ, so the requested zone's offset at that instant
/// is what the hidden column carries.
fn tz_offset(
    args: &[ArrayRef],
    rows: usize,
    session_tz: Tz,
    settings: &DateTimeSettings,
    formats: &FormatArgument,
) -> Result<ArrayRef> {
    // `CONVERT_TIMEZONE(target_tz, value)` reads a string value as
    // TIMESTAMP_NTZ, so its offset is the target zone's offset at the instant
    // that reader produced — not the offset written in the string. The other
    // callers keep the written offset of a `TO_TIMESTAMP_TZ` string.
    let read_text_as_ntz = bool_at(args.get(3), 0);
    // The format (when one was passed) is nearly always a literal.
    let constant_format = args
        .get(2)
        .filter(|array| array.len() <= 1 || matches!(array.data_type(), DataType::Null))
        .map(|array| format_at(Some(array), 0))
        .transpose()?
        .flatten();
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        let zone = zone_argument(args.get(1), row)?;
        let display_zone = zone.unwrap_or(session_tz);
        if is_null_value(&args[0], row) {
            out.push(None);
            continue;
        }
        if read_text_as_ntz {
            let value = temporal_arg(&args[0], row, session_tz, settings, formats)?;
            out.push(
                value.map(|value| instant_offset(utc_instant(value, session_tz), display_zone)),
            );
            continue;
        }
        if let Some(text) = text_at(&args[0], row) {
            // A digit string is an epoch instant (the same reading the timestamp
            // conversion uses), so its display offset is the session zone's at
            // that instant rather than a parse failure.
            if let Ok(integer) = text.trim().parse::<i64>() {
                let unit = EpochUnit::from_magnitude(integer);
                let (seconds, nanos) = unit.split(integer);
                if let Some(instant) = DateTime::from_timestamp(seconds, nanos as u32) {
                    out.push(Some(instant_offset(instant, display_zone)));
                } else {
                    out.push(None);
                }
                continue;
            }
            // A conversion that was given a format reads the offset with it; the
            // AUTO parser cannot know where the offset sits in a custom layout.
            let format = match &constant_format {
                Some(format) => Some(format.clone()),
                None => format_at(args.get(2), row)?,
            };
            let parsed = format.and_then(|format| {
                format
                    .parse_text(&text, Century::default())
                    .ok()
                    .map(|parsed| (parsed.wallclock, parsed.offset_minutes))
            });
            let parsed = parsed.or_else(|| parse_timestamp(&text));
            let Some((wallclock, offset)) = parsed else {
                out.push(None);
                continue;
            };
            out.push(Some(match offset {
                Some(minutes) => i64::from(minutes),
                None => instant_offset(localize(wallclock, session_tz), display_zone),
            }));
            continue;
        }
        match temporal_at(&args[0], row, session_tz)? {
            Some(value) => out.push(Some(instant_offset(
                utc_instant(value, session_tz),
                display_zone,
            ))),
            None => out.push(None),
        }
    }
    Ok(int_array(out))
}

fn now_ntz(rows: usize) -> ArrayRef {
    let now = Utc::now().naive_utc();
    timestamp_array(Kind::Ntz, vec![Some(now); rows], Tz::UTC)
}

fn now_ltz(rows: usize) -> ArrayRef {
    let now = Utc::now().naive_utc();
    timestamp_array(Kind::Ltz, vec![Some(now); rows], Tz::UTC)
}

pub fn udfs() -> Vec<ScalarUDF> {
    const FUNCTIONS: [DtFunction; 33] = [
        DtFunction::DateFromParts,
        DtFunction::TimeFromParts,
        DtFunction::TimestampFromPartsNtz,
        DtFunction::TimestampFromPartsLtz,
        DtFunction::TimestampFromPartsTz,
        DtFunction::Extract,
        DtFunction::DateAdd,
        DtFunction::DateAddSubDay,
        DtFunction::DateDiff,
        DtFunction::DateTrunc,
        DtFunction::AddMonths,
        DtFunction::MonthsBetween,
        DtFunction::LastDay,
        DtFunction::NextDay,
        DtFunction::PreviousDay,
        DtFunction::DayName,
        DtFunction::MonthName,
        DtFunction::TimeSlice,
        DtFunction::ToDate,
        DtFunction::TryToDate,
        DtFunction::ToTime,
        DtFunction::TryToTime,
        DtFunction::ToTimestampNtz,
        DtFunction::TryToTimestampNtz,
        DtFunction::ToTimestampLtz,
        DtFunction::TryToTimestampLtz,
        DtFunction::ToTimestampTz,
        DtFunction::TryToTimestampTz,
        DtFunction::ConvertTimezoneNtz,
        DtFunction::TzConvertInstant,
        DtFunction::TzOffset,
        DtFunction::NowNtz,
        DtFunction::NowLtz,
    ];
    FUNCTIONS
        .into_iter()
        .map(|function| ScalarUDF::from(DtUdf { function }))
        .collect()
}

/// The Snowflake type a `sf_dt_*` result must be declared as.
///
/// Arrow cannot distinguish `TIMESTAMP_LTZ` from `TIMESTAMP_TZ` (both are
/// `Timestamp(_, Some(tz))`), so the wire type comes from the function name.
/// The argument position whose type a `sf_dt_*` result inherits, for the
/// functions that return their input type.
///
/// Those results cannot be typed from the function name (a `TIMESTAMP_LTZ`
/// input must stay LTZ), so `declared_expression` recurses into this argument
/// instead.
pub fn inherited_argument(name: &str) -> Option<usize> {
    Some(match name.to_ascii_lowercase().as_str() {
        "sf_dt_dateadd" | "sf_dt_dateadd_subday" => 2,
        "sf_dt_date_trunc" => 1,
        "sf_dt_add_months" | "sf_dt_time_slice" => 0,
        _ => return None,
    })
}

/// Whether the function returns TIMESTAMP_NTZ when its value argument is a
/// DATE.
///
/// `DATEADD` with a part smaller than a day promotes a DATE to TIMESTAMP_NTZ
/// (`functions/dateadd`, "Returns"), so inheriting the DATE type would make the
/// encoder reinterpret a timestamp as a date.
pub fn promotes_date_to_timestamp(name: &str) -> bool {
    name.eq_ignore_ascii_case("sf_dt_dateadd_subday")
}

/// Whether a text value argument makes the result a TIMESTAMP_NTZ.
///
/// These functions inherit their input type, but a VARCHAR argument is cast to
/// TIMESTAMP_NTZ first ([`DtFunction::reads_text`]), so the inherited VARCHAR is
/// not what live reports: `SYSTEM$TYPEOF(ADD_MONTHS('2024-01-31', 1))` is
/// `TIMESTAMP_NTZ(9)[SB16]`.
pub fn reads_text_argument(name: &str) -> bool {
    name.eq_ignore_ascii_case("sf_dt_dateadd")
        || promotes_date_to_timestamp(name)
        || name.eq_ignore_ascii_case("sf_dt_add_months")
}

/// Whether an untyped NULL argument is the result's type, keyed by the rewritten
/// name.
///
/// [`DtFunction::answers_null_argument`] is the rule; this is what
/// `declared_expression` needs to know, since it sees the `sf_dt_*` name and not
/// the variant.
pub fn answers_null_argument(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    matches!(
        name.as_str(),
        "sf_dt_extract"
            | "sf_dt_dateadd"
            | "sf_dt_dateadd_subday"
            | "sf_dt_datediff"
            | "sf_dt_date_trunc"
            | "sf_dt_add_months"
            | "sf_dt_last_day"
            | "sf_dt_time_slice"
    )
}

pub fn function_type(name: &str) -> Option<crate::model::types::SnowflakeType> {
    use crate::model::types::SnowflakeType;
    let name = name.to_ascii_lowercase();
    Some(match name.as_str() {
        "sf_dt_timestamp_ltz_from_parts"
        | "sf_dt_to_timestamp_ltz"
        | "sf_dt_try_to_timestamp_ltz"
        | "sf_dt_now_ltz" => SnowflakeType::TimestampLtz { precision: 9 },
        "sf_dt_timestamp_tz_from_parts"
        | "sf_dt_to_timestamp_tz"
        | "sf_dt_try_to_timestamp_tz"
        | "sf_dt_tz_convert" => SnowflakeType::TimestampTz { precision: 9 },
        "sf_dt_timestamp_ntz_from_parts"
        | "sf_dt_to_timestamp_ntz"
        | "sf_dt_try_to_timestamp_ntz"
        | "sf_dt_convert_timezone_ntz"
        | "sf_dt_now_ntz" => SnowflakeType::TimestampNtz { precision: 9 },
        "sf_dt_to_date"
        | "sf_dt_try_to_date"
        | "sf_dt_date_from_parts"
        | "sf_dt_last_day"
        | "sf_dt_next_day"
        | "sf_dt_previous_day" => SnowflakeType::Date,
        "sf_dt_to_time" | "sf_dt_try_to_time" | "sf_dt_time_from_parts" => {
            SnowflakeType::Time { precision: 9 }
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn date_from_parts_documented_cases() {
        assert_eq!(
            parts_to_date(1977, 8, 7).map(|date| date.to_string()),
            Some("1977-08-07".to_string())
        );
        assert_eq!(
            parts_to_date(2010, 1, 100).map(|date| date.to_string()),
            Some("2010-04-10".to_string())
        );
        assert_eq!(
            parts_to_date(2010, 25, 1).map(|date| date.to_string()),
            Some("2012-01-01".to_string())
        );
        assert_eq!(
            parts_to_date(2004, 0, 1).map(|date| date.to_string()),
            Some("2003-12-01".to_string())
        );
        assert_eq!(
            parts_to_date(2004, -1, 1).map(|date| date.to_string()),
            Some("2003-11-01".to_string())
        );
        assert_eq!(
            parts_to_date(2004, 2, 0).map(|date| date.to_string()),
            Some("2004-01-31".to_string())
        );
        assert_eq!(
            parts_to_date(2004, 2, -1).map(|date| date.to_string()),
            Some("2004-01-30".to_string())
        );
        assert_eq!(
            parts_to_date(2004, -1, -1).map(|date| date.to_string()),
            Some("2003-10-30".to_string())
        );
    }

    #[test]
    fn time_from_parts_carries_within_the_day() {
        assert_eq!(
            parts_to_time(0, 100, 0, 0).map(|time| time.to_string()),
            Some("01:40:00".to_string())
        );
        assert_eq!(
            parts_to_time(12, 0, 12_345, 0).map(|time| time.to_string()),
            Some("15:25:45".to_string())
        );
        assert_eq!(
            parts_to_time(12, 34, 56, 987_654_321).map(|time| time.to_string()),
            Some("12:34:56.987654321".to_string())
        );
    }

    #[test]
    fn timestamp_from_parts_handles_negative_seconds() {
        let value = timestamp_from_components(&[2013, 4, 5, 12, 0, -3_600], 0).unwrap();
        assert_eq!(value.to_string(), "2013-04-05 11:00:00");
    }

    #[test]
    fn day_of_week_prefixes_parse() {
        assert_eq!(parse_day_of_week("Friday"), Some(chrono::Weekday::Fri));
        assert_eq!(parse_day_of_week("  sa"), Some(chrono::Weekday::Sat));
        assert_eq!(parse_day_of_week("SU"), Some(chrono::Weekday::Sun));
        assert_eq!(parse_day_of_week("moon"), Some(chrono::Weekday::Mon));
        assert_eq!(parse_day_of_week("x"), None);
    }

    #[test]
    fn auto_timestamp_parsing_separates_wallclock_from_offset() {
        // The offset is reported, not applied: a TIMESTAMP_NTZ result keeps the
        // wallclock and drops it, which is what the DATE_PART epoch example
        // documents.
        let (wallclock, offset) = parse_timestamp("2024-04-08T23:39:20.123-07:00").unwrap();
        assert_eq!(wallclock.to_string(), "2024-04-08 23:39:20.123");
        assert_eq!(offset, Some(-420));
        let (wallclock, offset) = parse_timestamp("2024-04-08 23:39:20.123 +02:00").unwrap();
        assert_eq!(wallclock.to_string(), "2024-04-08 23:39:20.123");
        assert_eq!(offset, Some(120));
        let (wallclock, offset) = parse_timestamp("2024-04-08 23:39:20.123Z").unwrap();
        assert_eq!(wallclock.to_string(), "2024-04-08 23:39:20.123");
        assert_eq!(offset, Some(0));
        // No offset written.
        let (wallclock, offset) = parse_timestamp("2024-04-08 23:39:20.123").unwrap();
        assert_eq!(wallclock.to_string(), "2024-04-08 23:39:20.123");
        assert_eq!(offset, None);
        let (wallclock, offset) = parse_timestamp("2024-04-08").unwrap();
        assert_eq!(wallclock.to_string(), "2024-04-08 00:00:00");
        assert_eq!(offset, None);
        assert!(parse_timestamp("not a timestamp").is_none());
    }

    #[test]
    fn offset_split_is_char_safe_and_strict() {
        // Slicing the last six *bytes* panics on these; the scan must not.
        assert_eq!(split_offset("€ü€ü€"), None);
        assert_eq!(split_offset("2024-01-01 €ü€ü€"), None);
        // Real offsets, both shapes.
        let (base, offset) = split_offset("2024-04-08 23:39:20 +02:00").unwrap();
        assert_eq!(base, "2024-04-08 23:39:20");
        assert_eq!(offset, Some(120));
        assert_eq!(
            split_offset("2024-04-08 23:39:20 -0730").map(|(_, offset)| offset),
            Some(Some(-450))
        );
        assert_eq!(
            split_offset("2024-04-08 23:39:20Z").map(|(_, offset)| offset),
            Some(Some(0))
        );
        // A date is not an offset.
        assert_eq!(split_offset("2024-01-01"), None);
        assert_eq!(split_offset("2024-01-01 10:00:00"), None);
        assert_eq!(split_offset("2024-13-99"), None);
    }

    #[test]
    fn numeric_readers_handle_concrete_and_null_types() {
        use datafusion::arrow::array::{Int32Array, Int64Array, new_null_array};
        use datafusion::common::ScalarValue;
        let ints: ArrayRef = std::sync::Arc::new(Int64Array::from(vec![Some(4), None]));
        assert_eq!(number_at(&ints, 0).unwrap(), Some(4.0));
        assert_eq!(number_at(&ints, 1).unwrap(), None);
        let small: ArrayRef = std::sync::Arc::new(Int32Array::from(vec![Some(-2)]));
        assert_eq!(integer_at(&small, 0).unwrap(), Some(-2));
        // Decimal columns keep their scale.
        let decimal: ArrayRef = std::sync::Arc::new(
            datafusion::arrow::array::Decimal128Array::from(vec![1250_i128])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        assert_eq!(number_at(&decimal, 0).unwrap(), Some(12.5));
        // A bare NULL is `DataType::Null`, whose `is_null` is always false.
        let nulls = new_null_array(&DataType::Null, 1);
        assert!(!nulls.is_null(0), "arrow reports false for NullArray");
        assert_eq!(number_at(&nulls, 0).unwrap(), None);
        assert_eq!(integer_at(&nulls, 0).unwrap(), None);
        // And a NULL scalar materialises to that same representation.
        let materialised = materialize(&ColumnarValue::Scalar(ScalarValue::Null), 2).unwrap();
        assert_eq!(materialised.data_type(), &DataType::Null);
        assert_eq!(number_at(&materialised, 0).unwrap(), None);
    }

    #[test]
    fn timestamp_from_parts_rejects_out_of_range_components_without_panicking() {
        assert_eq!(
            timestamp_from_components(&[2013, 4, 5, 12, 0, 999_999_999_999], 0),
            None
        );
        assert_eq!(
            timestamp_from_components(&[2013, 4, 5, 999_999_999_999, 0, 0], 0),
            None
        );
    }

    #[test]
    fn declared_types_distinguish_ltz_from_tz() {
        use crate::model::types::SnowflakeType;
        assert_eq!(
            function_type("sf_dt_now_ltz"),
            Some(SnowflakeType::TimestampLtz { precision: 9 })
        );
        assert_eq!(
            function_type("sf_dt_to_timestamp_tz"),
            Some(SnowflakeType::TimestampTz { precision: 9 })
        );
        assert_eq!(function_type("sf_dt_dateadd"), None);
    }
}
