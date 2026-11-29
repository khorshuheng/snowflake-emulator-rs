//! Snowflake date/time semantics, in one place.
//!
//! The functions themselves live in [`super::dt_udf`] and the name/shape
//! rewriting in [`super::dt_rewrite`]; everything that decides *what a result
//! means* lives here so it can be unit-tested without a query engine:
//!
//! - **Parts** — Snowflake's part vocabulary (`y`, `qtr`, `dow_iso`, …) and
//!   which functions accept which part (`functions-date-time#supported-date-time-parts`).
//! - **Weeks** — `WEEK_START` / `WEEK_OF_YEAR_POLICY`, including the ISO-like
//!   default (`functions-date-time#calendar-weeks-weekdays`).
//! - **Months** — `DATEADD(month, …)` clamps to the end of the target month
//!   while `ADD_MONTHS` also *preserves* end-of-month, and `MONTHS_BETWEEN`
//!   measures fractions in 31-day months.
//! - **Epochs** — the integer-string magnitude rule shared by all `TO_*`
//!   conversions.

use chrono::{
    Datelike, Days, Duration, Months, NaiveDate, NaiveDateTime, NaiveTime, Timelike, Weekday,
};

/// Upper bound on `TIME_SLICE`'s `slice_length`.
///
/// The documented domain is "an integer greater than or equal to 1" with no
/// upper bound; this bound is what keeps the epoch alignment inside `chrono`'s
/// representable range instead of panicking on a hostile length.
pub const MAX_SLICE_LENGTH: i64 = 1_000_000_000;

/// A Snowflake date or time part.
///
/// `DayOfWeek`/`Week`/`YearOfWeek` are the parameter-controlled variants;
/// `*Iso` variants ignore `WEEK_START` and `WEEK_OF_YEAR_POLICY`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    Year,
    Month,
    Day,
    DayOfWeek,
    DayOfWeekIso,
    DayOfYear,
    Week,
    WeekIso,
    Quarter,
    YearOfWeek,
    YearOfWeekIso,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
    EpochSecond,
    EpochMillisecond,
    EpochMicrosecond,
    EpochNanosecond,
    TimezoneHour,
    TimezoneMinute,
}

impl Part {
    /// Parse a part name, case-insensitively.
    ///
    /// The alias list is the "Abbreviations / variations" column of
    /// `functions-date-time#supported-date-time-parts`.
    pub fn parse(name: &str) -> Option<Part> {
        let name = name.trim().to_ascii_lowercase();
        Some(match name.as_str() {
            "year" | "y" | "yy" | "yyy" | "yyyy" | "yr" | "years" | "yrs" => Part::Year,
            "month" | "mm" | "mon" | "mons" | "months" => Part::Month,
            "day" | "d" | "dd" | "days" | "dayofmonth" => Part::Day,
            "dayofweek" | "weekday" | "dow" | "dw" => Part::DayOfWeek,
            "dayofweek_iso" | "dayofweekiso" | "weekday_iso" | "dow_iso" | "dw_iso" => {
                Part::DayOfWeekIso
            }
            "dayofyear" | "yearday" | "doy" | "dy" => Part::DayOfYear,
            "week" | "w" | "wk" | "weekofyear" | "woy" | "wy" => Part::Week,
            "week_iso" | "weekiso" | "weekofyeariso" | "weekofyear_iso" => Part::WeekIso,
            "quarter" | "q" | "qtr" | "qtrs" | "quarters" => Part::Quarter,
            "yearofweek" => Part::YearOfWeek,
            "yearofweekiso" => Part::YearOfWeekIso,
            "hour" | "h" | "hh" | "hr" | "hours" | "hrs" => Part::Hour,
            "minute" | "m" | "mi" | "min" | "minutes" | "mins" => Part::Minute,
            "second" | "s" | "sec" | "seconds" | "secs" => Part::Second,
            "millisecond" | "ms" | "msec" | "milliseconds" => Part::Millisecond,
            "microsecond" | "us" | "usec" | "microseconds" => Part::Microsecond,
            "nanosecond" | "ns" | "nsec" | "nanosec" | "nsecond" | "nanoseconds" | "nanosecs"
            | "nseconds" => Part::Nanosecond,
            "epoch_second" | "epoch" | "epoch_seconds" => Part::EpochSecond,
            "epoch_millisecond" | "epoch_milliseconds" => Part::EpochMillisecond,
            "epoch_microsecond" | "epoch_microseconds" => Part::EpochMicrosecond,
            "epoch_nanosecond" | "epoch_nanoseconds" => Part::EpochNanosecond,
            "timezone_hour" | "tzh" => Part::TimezoneHour,
            "timezone_minute" | "tzm" => Part::TimezoneMinute,
            _ => return None,
        })
    }

    /// Whether the part is smaller than a day, i.e. only meaningful for TIME.
    pub fn is_time_part(self) -> bool {
        matches!(
            self,
            Part::Hour
                | Part::Minute
                | Part::Second
                | Part::Millisecond
                | Part::Microsecond
                | Part::Nanosecond
        )
    }
}

/// The function a part is being validated for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartUse {
    DateAdd,
    DateDiff,
    DatePart,
    DateTrunc,
    LastDay,
}

impl PartUse {
    pub fn name(self) -> &'static str {
        match self {
            PartUse::DateAdd => "DATEADD",
            PartUse::DateDiff => "DATEDIFF",
            PartUse::DatePart => "DATE_PART",
            PartUse::DateTrunc => "DATE_TRUNC",
            PartUse::LastDay => "LAST_DAY",
        }
    }
}

/// Whether `part` is documented for `use_`.
///
/// The millisecond/microsecond parts are accepted for `DATE_PART` even though
/// the parts table only ticks them for `DATEADD`/`DATEDIFF`/`DATE_TRUNC`:
/// Snowflake extracts them in practice, and rejecting them would be a
/// regression against the documented behaviour of the parts list itself.
pub fn part_allowed(use_: PartUse, part: Part) -> bool {
    use Part::*;
    match use_ {
        PartUse::DateAdd | PartUse::DateDiff => matches!(
            part,
            Year | Month
                | Day
                | Week
                | Quarter
                | Hour
                | Minute
                | Second
                | Millisecond
                | Microsecond
                | Nanosecond
        ),
        // DATE_PART/EXTRACT accept every part in the parts table.
        PartUse::DatePart => true,
        PartUse::DateTrunc => matches!(
            part,
            Year | Month
                | Day
                | Week
                | WeekIso
                | Quarter
                | YearOfWeekIso
                | Hour
                | Minute
                | Second
                | Millisecond
                | Microsecond
                | Nanosecond
        ),
        PartUse::LastDay => matches!(part, Year | Month | Day | Week | WeekIso | Quarter),
    }
}

/// `WEEK_START` (0–7) and `WEEK_OF_YEAR_POLICY` (0–1).
///
/// Both default to `0`, which is Snowflake's legacy/ISO-like behaviour:
/// weeks start on Monday, a week belongs to the year holding at least four of
/// its days, and `DAYOFWEEK` still numbers Sunday as `0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WeekPolicy {
    pub start: u8,
    pub of_year: u8,
}

impl WeekPolicy {
    pub fn new(start: u8, of_year: u8) -> Self {
        Self { start, of_year }
    }

    /// The first day of the week as an ISO weekday number (1 = Monday).
    pub fn first_day(self) -> u32 {
        match self.start {
            0 => 1,
            other => u32::from(other),
        }
    }

    fn first_weekday(self) -> Weekday {
        weekday_from_iso(self.first_day())
    }

    /// Monday of the ISO week containing `date`, ignoring the parameters.
    pub fn trunc_iso_week(date: NaiveDate) -> NaiveDate {
        start_of_week(date, Weekday::Mon)
    }

    /// Start of the calendar week containing `date` under this policy.
    pub fn trunc_week(self, date: NaiveDate) -> NaiveDate {
        start_of_week(date, self.first_weekday())
    }

    /// End of the calendar week containing `date` under this policy.
    pub fn last_day_of_week(self, date: NaiveDate) -> NaiveDate {
        self.trunc_week(date) + Days::new(6)
    }

    /// `DAYOFWEEK`: Sunday is `0` under the legacy default, otherwise the
    /// configured first day is `1`.
    pub fn day_of_week(self, date: NaiveDate) -> i64 {
        if self.start == 0 {
            i64::from(date.weekday().num_days_from_sunday())
        } else {
            i64::from(self.offset_in_week(date)) + 1
        }
    }

    fn offset_in_week(self, date: NaiveDate) -> u32 {
        (date.weekday().num_days_from_monday() + 7 - (self.first_day() - 1)) % 7
    }

    /// `WEEK` / `WEEKOFYEAR`, and the year that week belongs to.
    pub fn week_of_year(self, date: NaiveDate) -> (i64, i64) {
        if self.of_year == 1 {
            // January 1 always starts week 1; weeks never cross years.
            let start = self.trunc_week(date);
            let first = self.trunc_week(NaiveDate::from_ymd_opt(date.year(), 1, 1).unwrap());
            let week = (start - first).num_days() / 7 + 1;
            (i64::from(date.year()), week)
        } else {
            // ISO-like: the week belongs to the year holding its fourth day,
            // so a week is anchored by `start + 3` regardless of the first day.
            let start = self.trunc_week(date);
            let anchor = start + Days::new(3);
            let year = anchor.year();
            let first = self.trunc_week(NaiveDate::from_ymd_opt(year, 1, 4).unwrap());
            let week = (start - first).num_days() / 7 + 1;
            (i64::from(year), week)
        }
    }

    /// `DATEDIFF(week, from, to)`: whole weeks between the two week starts.
    pub fn week_diff(self, from: NaiveDate, to: NaiveDate) -> i64 {
        (self.trunc_week(to) - self.trunc_week(from)).num_days() / 7
    }

    /// Start of the week containing the epoch, used by `TIME_SLICE`.
    pub fn week_zero(self) -> NaiveDate {
        let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        self.trunc_week(epoch)
    }
}

fn start_of_week(date: NaiveDate, first: Weekday) -> NaiveDate {
    let offset = (date.weekday().num_days_from_monday() + 7 - first.num_days_from_monday()) % 7;
    date - Days::new(u64::from(offset))
}

fn weekday_from_iso(day: u32) -> Weekday {
    match day {
        1 => Weekday::Mon,
        2 => Weekday::Tue,
        3 => Weekday::Wed,
        4 => Weekday::Thu,
        5 => Weekday::Fri,
        6 => Weekday::Sat,
        _ => Weekday::Sun,
    }
}

/// Last day of the month containing `date`.
pub fn last_day_of_month(date: NaiveDate) -> NaiveDate {
    let (year, month) = (date.year(), date.month());
    let (year, month) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    // The day before the first of the next month; December of the last year a
    // `NaiveDate` can hold has no successor, and its month ends at the calendar's
    // end.
    NaiveDate::from_ymd_opt(year, month, 1)
        .map_or(NaiveDate::MAX, |first_of_next| first_of_next - Days::new(1))
}

/// `ADD_MONTHS` / `DATEADD(month, …)`.
///
/// `preserve_end_of_month` is the only difference between the two: it is set
/// for `ADD_MONTHS`, whose result is the last day of the target month whenever
/// the input is the last day of its own month. Both clamp a too-large day to
/// the end of the target month.
pub fn add_months(date: NaiveDate, months: i64, preserve_end_of_month: bool) -> Option<NaiveDate> {
    let was_last_day = date == last_day_of_month(date);
    let magnitude = months.unsigned_abs();
    let shifted = if months >= 0 {
        date.checked_add_months(Months::new(u32::try_from(magnitude).ok()?))
    } else {
        date.checked_sub_months(Months::new(u32::try_from(magnitude).ok()?))
    }?;
    if preserve_end_of_month && was_last_day {
        Some(last_day_of_month(shifted))
    } else {
        Some(shifted)
    }
}

/// `MONTHS_BETWEEN(a, b)`.
///
/// Integer part from the year/month components; fraction from the day and time
/// parts with each month treated as 31 days. The fraction is zero when the days
/// of the month match, or when both are the last day of their month, "even if
/// the times differ".
pub fn months_between(a: NaiveDateTime, b: NaiveDateTime) -> f64 {
    let integer = (i64::from(a.year()) * 12 + i64::from(a.month()))
        - (i64::from(b.year()) * 12 + i64::from(b.month()));
    let same_day = a.day() == b.day();
    let both_last =
        a.date() == last_day_of_month(a.date()) && b.date() == last_day_of_month(b.date());
    if same_day || both_last {
        return integer as f64;
    }
    let day_delta = f64::from(a.day()) - f64::from(b.day());
    let time_delta = f64::from(a.time().num_seconds_from_midnight())
        + f64::from(a.time().nanosecond()) / 1e9
        - (f64::from(b.time().num_seconds_from_midnight())
            + f64::from(b.time().nanosecond()) / 1e9);
    let fraction = (day_delta + time_delta / 86_400.0) / 31.0;
    integer as f64 + fraction
}

/// Quarter of the year, 1-based.
pub fn quarter(date: NaiveDate) -> i64 {
    i64::from((date.month() - 1) / 3 + 1)
}

/// Day of the year, 1-based.
pub fn day_of_year(date: NaiveDate) -> i64 {
    i64::from(date.ordinal())
}

/// The unit an integer-stored date/time string is interpreted in, chosen by
/// magnitude from the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EpochUnit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl EpochUnit {
    /// `TO_DATE` / `TO_TIME` / `TO_TIMESTAMP` magnitude rule.
    pub fn from_magnitude(value: i64) -> EpochUnit {
        const YEAR_SECONDS: i64 = 31_536_000_000;
        if value < YEAR_SECONDS {
            EpochUnit::Second
        } else if value < YEAR_SECONDS * 1_000 {
            EpochUnit::Millisecond
        } else if value < YEAR_SECONDS * 1_000_000 {
            EpochUnit::Microsecond
        } else {
            EpochUnit::Nanosecond
        }
    }

    pub fn nanos_per_unit(self) -> i64 {
        match self {
            EpochUnit::Second => 1_000_000_000,
            EpochUnit::Millisecond => 1_000_000,
            EpochUnit::Microsecond => 1_000,
            EpochUnit::Nanosecond => 1,
        }
    }

    /// Split an epoch value into whole seconds and sub-second nanoseconds.
    pub fn split(self, value: i64) -> (i64, i64) {
        let units_per_second = 1_000_000_000 / self.nanos_per_unit();
        let seconds = value.div_euclid(units_per_second);
        let remainder = value.rem_euclid(units_per_second) * self.nanos_per_unit();
        (seconds, remainder)
    }
}

/// `TIME_SLICE` start for a timestamp, aligned to 1970-01-01 (and, for weeks,
/// to the start of the epoch's week under the current policy).
pub fn time_slice_start(
    value: NaiveDateTime,
    length: i64,
    part: Part,
    policy: WeekPolicy,
) -> Option<NaiveDateTime> {
    // A slice is a window on the calendar; the bound keeps every duration and
    // year computation inside chrono's range instead of panicking on a
    // caller-supplied length.
    if !(1..=MAX_SLICE_LENGTH).contains(&length) {
        return None;
    }
    let date = value.date();
    let truncated = match part {
        Part::Year => NaiveDate::from_ymd_opt(date.year(), 1, 1)?.and_time(NaiveTime::MIN),
        Part::Quarter => {
            let months = (i64::from(date.month()) - 1).div_euclid(3) * 3;
            NaiveDate::from_ymd_opt(date.year(), months as u32 + 1, 1)?.and_time(NaiveTime::MIN)
        }
        Part::Month => {
            NaiveDate::from_ymd_opt(date.year(), date.month(), 1)?.and_time(NaiveTime::MIN)
        }
        Part::Week | Part::WeekIso => policy.trunc_week(date).and_time(NaiveTime::MIN),
        Part::Day => date.and_time(NaiveTime::MIN),
        Part::Hour => date.and_time(NaiveTime::from_hms_opt(value.hour(), 0, 0)?),
        Part::Minute => date.and_time(NaiveTime::from_hms_opt(value.hour(), value.minute(), 0)?),
        Part::Second => date.and_time(NaiveTime::from_hms_opt(
            value.hour(),
            value.minute(),
            value.second(),
        )?),
        _ => return None,
    };
    let start = match part {
        Part::Year => shift_years(truncated, length)?,
        Part::Quarter => shift_months(truncated, length.checked_mul(3)?)?,
        Part::Month => shift_months(truncated, length)?,
        Part::Week | Part::WeekIso => {
            let zero = policy.week_zero().and_time(NaiveTime::MIN);
            let window = length.checked_mul(7)?;
            let weeks = (truncated - zero).num_days().div_euclid(window) * length;
            zero + Duration::try_weeks(weeks)?
        }
        Part::Day => slice_by_duration(truncated, Duration::try_days(length)?)?,
        Part::Hour => slice_by_duration(truncated, Duration::try_hours(length)?)?,
        Part::Minute => slice_by_duration(truncated, Duration::try_minutes(length)?)?,
        Part::Second => slice_by_duration(truncated, Duration::try_seconds(length)?)?,
        _ => return None,
    };
    Some(start)
}

fn shift_years(value: NaiveDateTime, length: i64) -> Option<NaiveDateTime> {
    let date = value.date();
    let years = i64::from(date.year()) - 1970;
    let offset = years.div_euclid(length).checked_mul(length)?;
    let year = i32::try_from(1970_i64.checked_add(offset)?).ok()?;
    NaiveDate::from_ymd_opt(year, 1, 1).map(|date| date.and_time(NaiveTime::MIN))
}

fn shift_months(value: NaiveDateTime, length: i64) -> Option<NaiveDateTime> {
    let date = value.date();
    let months = (i64::from(date.year()) - 1970)
        .checked_mul(12)?
        .checked_add(i64::from(date.month()) - 1)?;
    let offset = months.div_euclid(length).checked_mul(length)?;
    let year = i32::try_from(1970_i64.checked_add(offset.div_euclid(12))?).ok()?;
    let month = u32::try_from(offset.rem_euclid(12) + 1).ok()?;
    NaiveDate::from_ymd_opt(year, month, 1).map(|date| date.and_time(NaiveTime::MIN))
}

/// Align `value` to a fixed-width window anchored at the Unix epoch.
///
/// The window arithmetic is in microseconds because a nanosecond count of a
/// year-1 value (about -6.2e19) leaves `i64`; every window `TIME_SLICE` takes
/// here is a whole number of seconds, so the alignment is the same either way.
fn slice_by_duration(value: NaiveDateTime, length: Duration) -> Option<NaiveDateTime> {
    let micros = length.num_microseconds()?;
    if micros <= 0 {
        return None;
    }
    let offset = value
        .and_utc()
        .timestamp_micros()
        .div_euclid(micros)
        .checked_mul(micros)?;
    chrono::DateTime::from_timestamp_micros(offset).map(|value| value.naive_utc())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn date(text: &str) -> NaiveDate {
        NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
    }

    fn stamp(text: &str) -> NaiveDateTime {
        NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").unwrap()
    }

    #[test]
    fn parses_documented_aliases() {
        for (name, part) in [
            ("year", Part::Year),
            ("YYYY", Part::Year),
            ("yrs", Part::Year),
            ("qtr", Part::Quarter),
            ("dow_iso", Part::DayOfWeekIso),
            ("weekofyear", Part::Week),
            ("woy", Part::Week),
            ("week_iso", Part::WeekIso),
            ("yearday", Part::DayOfYear),
            ("nseconds", Part::Nanosecond),
            ("epoch_seconds", Part::EpochSecond),
            ("tzh", Part::TimezoneHour),
            ("tzm", Part::TimezoneMinute),
        ] {
            assert_eq!(Part::parse(name), Some(part), "{name}");
        }
        assert_eq!(Part::parse("fortnight"), None);
    }

    #[test]
    fn part_use_table_matches_the_docs() {
        assert!(part_allowed(PartUse::DateAdd, Part::Week));
        assert!(!part_allowed(PartUse::DateAdd, Part::DayOfWeek));
        assert!(!part_allowed(PartUse::DateAdd, Part::EpochSecond));
        assert!(part_allowed(PartUse::DatePart, Part::DayOfWeek));
        assert!(part_allowed(PartUse::DatePart, Part::TimezoneMinute));
        assert!(!part_allowed(PartUse::DateTrunc, Part::DayOfWeek));
        assert!(part_allowed(PartUse::DateTrunc, Part::WeekIso));
        assert!(part_allowed(PartUse::LastDay, Part::Quarter));
        assert!(!part_allowed(PartUse::LastDay, Part::Hour));
    }

    #[test]
    fn date_from_parts_normalises_zero_and_negative_components() {
        // functions/date_from_parts examples.
        assert_eq!(
            add_months(date("2010-01-01"), 24, false),
            Some(date("2012-01-01"))
        );
        assert_eq!(
            add_months(date("2004-01-01"), -1, false),
            Some(date("2003-12-01"))
        );
        assert_eq!(
            add_months(date("2004-01-01"), -2, false),
            Some(date("2003-11-01"))
        );
    }

    #[test]
    fn add_months_preserves_end_of_month_only_when_asked() {
        assert_eq!(
            add_months(date("2024-01-31"), 1, true),
            Some(date("2024-02-29"))
        );
        assert_eq!(
            add_months(date("2024-01-31"), 1, false),
            Some(date("2024-02-29"))
        );
        assert_eq!(
            add_months(date("2023-02-28"), 1, true),
            Some(date("2023-03-31"))
        );
        assert_eq!(
            add_months(date("2023-02-28"), 1, false),
            Some(date("2023-03-28"))
        );
    }

    #[test]
    fn months_between_uses_31_day_months() {
        assert_eq!(
            months_between(stamp("2020-02-01 00:00:00"), stamp("2020-01-01 00:00:00")),
            1.0
        );
        // Same day of each month: fraction is zero even when times differ.
        assert_eq!(
            months_between(stamp("2019-03-01 02:00:00"), stamp("2019-02-01 13:00:00")),
            1.0
        );
        // Both last day of their month: fraction is zero.
        assert_eq!(
            months_between(stamp("2019-03-31 01:00:00"), stamp("2019-02-28 13:00:00")),
            1.0
        );
        // A day of difference is 1/31 of a month.
        let value = months_between(stamp("2024-02-02 00:00:00"), stamp("2024-02-01 00:00:00"));
        assert!((value - 1.0 / 31.0).abs() < 1e-12, "{value}");
    }

    #[test]
    fn iso_like_weeks_match_the_documented_example() {
        let policy = WeekPolicy::default();
        let cases = [
            ("2016-12-30", 5, 52, 2016),
            ("2016-12-31", 6, 52, 2016),
            ("2017-01-01", 0, 52, 2016),
            ("2017-01-02", 1, 1, 2017),
            ("2017-01-05", 4, 1, 2017),
            ("2017-12-31", 0, 52, 2017),
        ];
        for (text, dow, week, year) in cases {
            let value = date(text);
            assert_eq!(policy.day_of_week(value), dow, "dayofweek {text}");
            assert_eq!(policy.week_of_year(value), (year, week), "week {text}");
            assert_eq!(
                i64::from(value.iso_week().year()),
                year,
                "yearofweekiso {text}"
            );
            assert_eq!(i64::from(value.iso_week().week()), week, "weekiso {text}");
        }
    }

    #[test]
    fn week_start_three_shifts_trunc_and_last_day() {
        // functions-date-time#calendar-weeks-weekdays, WEEK_START = 3 example.
        let policy = WeekPolicy::new(3, 0);
        assert_eq!(policy.trunc_week(date("2017-01-01")), date("2016-12-28"));
        assert_eq!(
            policy.last_day_of_week(date("2017-01-01")),
            date("2017-01-03")
        );
        assert_eq!(policy.day_of_week(date("2017-01-04")), 1);
        assert_eq!(policy.day_of_week(date("2017-01-03")), 7);
    }

    #[test]
    fn week_of_year_policy_one_starts_week_one_on_january_first() {
        let policy = WeekPolicy::new(1, 1);
        assert_eq!(policy.week_of_year(date("2017-01-01")), (2017, 1));
        assert_eq!(policy.week_of_year(date("2016-12-31")), (2016, 53));
    }

    #[test]
    fn epoch_unit_follows_magnitude() {
        assert_eq!(EpochUnit::from_magnitude(1_500_000_000), EpochUnit::Second);
        assert_eq!(
            EpochUnit::from_magnitude(32_000_000_000),
            EpochUnit::Millisecond
        );
        assert_eq!(
            EpochUnit::from_magnitude(32_000_000_000_000),
            EpochUnit::Microsecond
        );
        assert_eq!(
            EpochUnit::from_magnitude(32_000_000_000_000_000),
            EpochUnit::Nanosecond
        );
        // functions/to_time example: '31536002789' is milliseconds.
        let unit = EpochUnit::from_magnitude(31_536_002_789);
        assert_eq!(unit, EpochUnit::Millisecond);
        assert_eq!(unit.split(31_536_002_789), (31_536_002, 789_000_000));
    }

    #[test]
    fn time_slice_length_is_bounded_instead_of_panicking() {
        // `Duration::seconds/days/…` panics past its range; the bound is what
        // keeps the alignment inside chrono.
        for length in [0, -1, i64::MAX, 4_294_967_296] {
            assert_eq!(
                time_slice_start(
                    stamp("2024-01-01 00:00:00"),
                    length,
                    Part::Second,
                    WeekPolicy::default()
                ),
                None,
                "{length}"
            );
        }
        assert!(
            time_slice_start(
                stamp("2024-01-01 00:00:00"),
                1_000_000_000,
                Part::Second,
                WeekPolicy::default()
            )
            .is_some()
        );
    }

    #[test]
    fn time_slice_aligns_to_the_epoch() {
        let policy = WeekPolicy::default();
        // functions/time_slice examples.
        assert_eq!(
            time_slice_start(stamp("2019-02-28 00:00:00"), 4, Part::Month, policy),
            Some(stamp("2019-01-01 00:00:00"))
        );
        assert_eq!(
            time_slice_start(stamp("2019-02-28 01:23:45"), 8, Part::Hour, policy),
            Some(stamp("2019-02-28 00:00:00"))
        );
        assert_eq!(
            time_slice_start(stamp("2019-02-28 12:34:56"), 8, Part::Hour, policy),
            Some(stamp("2019-02-28 08:00:00"))
        );
        // Two-week slices start on Mondays (2018-07-23, 2018-08-06).
        assert_eq!(
            time_slice_start(stamp("2018-07-31 00:00:00"), 2, Part::Week, policy),
            Some(stamp("2018-07-23 00:00:00"))
        );
        assert_eq!(
            time_slice_start(stamp("2018-08-25 00:00:00"), 2, Part::Week, policy),
            Some(stamp("2018-08-20 00:00:00"))
        );
    }
}
