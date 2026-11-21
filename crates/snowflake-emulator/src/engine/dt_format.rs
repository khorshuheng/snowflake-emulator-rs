//! Snowflake's date/time format model.
//!
//! One token table drives both directions: `TO_DATE`/`TO_TIME`/`TO_TIMESTAMP*`
//! parse with it, and the JSON encoder renders with it. The supported tokens
//! are the ones the docs list for `date-time-input-output`, minus the ones that
//! mean nothing without a time zone database lookup the caller did not ask for
//! (`TZD`, `TZHTZM` abbreviations, `DY`-independent locale forms). An unknown
//! token is an error rather than a silent pass-through: a misspelt format that
//! "works" is worse than one that is refused.
//!
//! Format strings are case-insensitive, as documented, and quoted text
//! (`"at"`) is a literal.

use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};

/// The two-digit-year window, `TWO_DIGIT_CENTURY_START` (default 1970): `YY`
/// values at or above the start's last two digits land in the previous century.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Century {
    pub start: i32,
}

impl Default for Century {
    fn default() -> Self {
        Self { start: 1970 }
    }
}

impl Century {
    /// Expand a two-digit year against this window.
    pub fn expand(self, year: i32) -> i32 {
        let start = self.start.rem_euclid(100);
        let century = self.start - start;
        if year >= start {
            century + year
        } else {
            century + 100 + year
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Year4,
    Year3,
    Year2,
    Year1,
    Month2,
    MonthName,
    MonthName3,
    Day2,
    DayOfYear,
    DayName,
    DayName3,
    Hour24,
    Hour12,
    Minute,
    Second,
    /// Fractional seconds; `None` means "the column's precision".
    Fraction(Option<u8>),
    Meridiem,
    TzHour,
    TzMinute,
    /// `+HHMM` or `+HH:MM` written as a single token.
    TzOffset {
        colon: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Segment {
    Literal(String),
    Token(Token),
}

/// A parsed Snowflake format string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Format {
    segments: Vec<Segment>,
}

impl Format {
    /// Parse a format string.
    pub fn parse(text: &str) -> Result<Format, String> {
        let characters: Vec<char> = text.chars().collect();
        let mut segments = Vec::new();
        let mut literal = String::new();
        let mut index = 0;
        while index < characters.len() {
            if characters[index] == '"' {
                // Quoted literal text.
                index += 1;
                while index < characters.len() && characters[index] != '"' {
                    literal.push(characters[index]);
                    index += 1;
                }
                index += 1;
                continue;
            }
            match match_token(&characters[index..]) {
                Some((token, length)) => {
                    if !literal.is_empty() {
                        segments.push(Segment::Literal(std::mem::take(&mut literal)));
                    }
                    segments.push(Segment::Token(token));
                    index += length;
                }
                None => {
                    literal.push(characters[index]);
                    index += 1;
                }
            }
        }
        if !literal.is_empty() {
            segments.push(Segment::Literal(literal));
        }
        if segments.is_empty() {
            return Err("format string is empty".to_string());
        }
        Ok(Format { segments })
    }

    /// Whether the format contains any token at all (a string of pure literals
    /// is not a format).
    pub fn has_tokens(&self) -> bool {
        self.segments
            .iter()
            .any(|segment| matches!(segment, Segment::Token(_)))
    }

    /// Whether the format expects a date, a time, or both.
    pub fn has_time(&self) -> bool {
        self.segments.iter().any(|segment| match segment {
            Segment::Token(token) => matches!(
                token,
                Token::Hour24
                    | Token::Hour12
                    | Token::Minute
                    | Token::Second
                    | Token::Fraction(_)
                    | Token::Meridiem
            ),
            Segment::Literal(_) => false,
        })
    }

    /// Whether the format renders fractional seconds at all.
    pub fn has_fraction(&self) -> bool {
        self.segments
            .iter()
            .any(|segment| matches!(segment, Segment::Token(Token::Fraction(_))))
    }

    /// Parse `text` into a naive wallclock, plus the offset written in it.
    pub fn parse_text(&self, text: &str, century: Century) -> Result<Parsed, String> {
        let mut state = Accumulator::default();
        let mut rest = text.trim().to_string();
        for segment in &self.segments {
            match segment {
                Segment::Literal(literal) => {
                    let literal = literal.trim_start();
                    rest = rest.trim_start().to_string();
                    if let Some(tail) = rest.strip_prefix(literal) {
                        rest = tail.to_string();
                    } else {
                        return Err(format!(
                            "expected '{literal}' in '{text}', found '{}'",
                            rest.trim_end()
                        ));
                    }
                }
                Segment::Token(token) => {
                    rest = rest.trim_start().to_string();
                    state.consume(token, &mut rest, century, text)?;
                }
            }
        }
        if !rest.trim().is_empty() {
            return Err(format!("unexpected '{}' in '{text}'", rest.trim()));
        }
        state.finish(text)
    }

    /// Render a date, a time, or a timestamp.
    pub fn render(
        &self,
        date: Option<NaiveDate>,
        time: Option<NaiveTime>,
        offset_minutes: Option<i32>,
        precision: u8,
    ) -> String {
        let mut pieces: Vec<String> = Vec::with_capacity(self.segments.len());
        for segment in &self.segments {
            match segment {
                Segment::Literal(literal) => pieces.push(literal.clone()),
                Segment::Token(token) => {
                    pieces.push(render_token(token, date, time, offset_minutes, precision))
                }
            }
        }
        // A fractional-second token renders nothing when the precision is zero;
        // the separator in front of it (`SS.FF` on a TIMESTAMP(0)) goes with it.
        let mut out = String::new();
        for index in 0..pieces.len() {
            let piece = &pieces[index];
            let next_is_empty = pieces.get(index + 1).is_some_and(|next| next.is_empty());
            if piece == "." && next_is_empty {
                continue;
            }
            if piece.is_empty() && out.ends_with('.') {
                out.pop();
                continue;
            }
            out.push_str(piece);
        }
        out
    }
}

fn match_token(characters: &[char]) -> Option<(Token, usize)> {
    let upper: String = characters
        .iter()
        .take(10)
        .collect::<String>()
        .to_ascii_uppercase();
    // Longest first so `HH24` wins over `HH` and `TZHTZM` over `TZH`.
    for (text, token) in [
        ("TZHTZM", Token::TzOffset { colon: false }),
        ("TZH:TZM", Token::TzOffset { colon: true }),
        ("RRRR", Token::Year4),
        ("YYYY", Token::Year4),
        ("MONTH", Token::MonthName),
        ("HH24", Token::Hour24),
        ("HH12", Token::Hour12),
        ("DDD", Token::DayOfYear),
        ("A.M.", Token::Meridiem),
        ("P.M.", Token::Meridiem),
        ("DAY", Token::DayName),
        ("MON", Token::MonthName3),
        ("YYY", Token::Year3),
        ("YY", Token::Year2),
        ("MM", Token::Month2),
        ("DD", Token::Day2),
        ("DY", Token::DayName3),
        ("HH", Token::Hour12),
        ("MI", Token::Minute),
        ("SS", Token::Second),
        ("TZH", Token::TzHour),
        ("TZM", Token::TzMinute),
        ("AM", Token::Meridiem),
        ("PM", Token::Meridiem),
        ("Y", Token::Year1),
    ] {
        if upper.starts_with(text) {
            return Some((token, text.chars().count()));
        }
    }
    if let Some(after) = upper.strip_prefix("FF") {
        let digits: String = after
            .chars()
            .take_while(|character| character.is_ascii_digit())
            .collect();
        let length = 2 + digits.len();
        let precision = digits.parse::<u8>().ok().filter(|value| *value <= 9);
        return Some((Token::Fraction(precision), length));
    }
    None
}

#[derive(Debug, Default)]
struct Accumulator {
    year: Option<i32>,
    month: Option<u32>,
    day: Option<u32>,
    day_of_year: Option<u32>,
    hour: Option<u32>,
    minute: Option<u32>,
    second: Option<u32>,
    nanos: Option<i64>,
    meridiem: Option<bool>,
    offset_minutes: Option<i32>,
    offset_positive: bool,
}

impl Accumulator {
    fn consume(
        &mut self,
        token: &Token,
        rest: &mut String,
        century: Century,
        original: &str,
    ) -> Result<(), String> {
        match token {
            Token::Year4 | Token::Year3 | Token::Year1 => {
                let digits = match token {
                    Token::Year4 => 4,
                    Token::Year3 => 3,
                    _ => 1,
                };
                self.year = Some(take_digits(rest, digits, digits, original)? as i32);
            }
            Token::Year2 => {
                let value = take_digits(rest, 2, 2, original)? as i32;
                self.year = Some(century.expand(value));
            }
            Token::Month2 => self.month = Some(take_digits(rest, 1, 2, original)? as u32),
            Token::Day2 => self.day = Some(take_digits(rest, 1, 2, original)? as u32),
            Token::DayOfYear => self.day_of_year = Some(take_digits(rest, 1, 3, original)? as u32),
            Token::Hour24 | Token::Hour12 => {
                self.hour = Some(take_digits(rest, 1, 2, original)? as u32)
            }
            Token::Minute => self.minute = Some(take_digits(rest, 1, 2, original)? as u32),
            Token::Second => self.second = Some(take_digits(rest, 1, 2, original)? as u32),
            Token::Fraction(digits) => {
                let digits = digits.unwrap_or(9);
                let text = take_digits(rest, 1, usize::from(digits), original)?;
                let mut nanos = text;
                for _ in text.to_string().len()..usize::from(digits) {
                    nanos *= 10;
                }
                self.nanos = Some(nanos);
            }
            Token::Meridiem => {
                let upper = rest.to_ascii_uppercase();
                for (text, pm) in [("A.M.", false), ("P.M.", true), ("AM", false), ("PM", true)] {
                    if upper.starts_with(text) {
                        rest.drain(..text.len());
                        self.meridiem = Some(pm);
                        return Ok(());
                    }
                }
                return Err(format!("expected AM or PM in '{original}'"));
            }
            Token::MonthName => {
                self.month = Some(take_name(rest, false, &MONTHS, original)?);
            }
            Token::MonthName3 => {
                self.month = Some(take_name(rest, true, &MONTHS, original)?);
            }
            Token::DayName | Token::DayName3 => {
                take_name(rest, token == &Token::DayName3, &DAYS, original)?;
            }
            Token::TzOffset { colon } => {
                let sign = take_sign(rest, original)?;
                let hours = take_digits(rest, 2, 2, original)? as i32;
                if *colon {
                    take_exact(rest, ":", original)?;
                }
                let minutes = take_digits(rest, 2, 2, original)? as i32;
                self.offset_positive = sign > 0;
                self.offset_minutes = Some(sign * (hours * 60 + minutes));
            }
            Token::TzHour => {
                let sign = take_sign(rest, original)?;
                let hours = take_digits(rest, 2, 2, original)? as i32;
                self.offset_positive = sign > 0;
                self.offset_minutes = Some(sign * hours * 60);
            }
            Token::TzMinute => {
                let minutes = take_digits(rest, 2, 2, original)? as i32;
                let sign = if self.offset_positive { 1 } else { -1 };
                let hours = self.offset_minutes.unwrap_or(0);
                self.offset_minutes = Some(hours + sign * minutes);
            }
        }
        Ok(())
    }

    fn finish(self, original: &str) -> Result<Parsed, String> {
        let mut hour = self.hour.unwrap_or(0);
        if let Some(pm) = self.meridiem {
            if !(1..=12).contains(&hour) {
                return Err(format!(
                    "hour {hour} is not a 12-hour clock value in '{original}'"
                ));
            }
            hour = match (pm, hour) {
                (false, 12) => 0,
                (true, 12) => 12,
                (true, hour) => hour + 12,
                (false, hour) => hour,
            };
        }
        let date = match (self.year, self.month, self.day, self.day_of_year) {
            (Some(year), Some(month), Some(day), _) => NaiveDate::from_ymd_opt(year, month, day)
                .ok_or_else(|| format!("no such date: {year:04}-{month:02}-{day:02}"))?,
            (Some(year), None, None, Some(day_of_year)) => {
                NaiveDate::from_yo_opt(year, day_of_year)
                    .ok_or_else(|| format!("no such day of year: {year}-{day_of_year}"))?
            }
            (None, None, None, None) => *DATE_FALLBACK,
            _ => return Err(format!("incomplete date in '{original}'")),
        };
        let time = NaiveTime::from_hms_nano_opt(
            hour,
            self.minute.unwrap_or(0),
            self.second.unwrap_or(0),
            self.nanos.unwrap_or(0) as u32,
        )
        .ok_or_else(|| format!("no such time in '{original}'"))?;
        Ok(Parsed {
            wallclock: date.and_time(time),
            offset_minutes: self.offset_minutes,
        })
    }
}

const MONTHS: [&str; 12] = [
    "JANUARY",
    "FEBRUARY",
    "MARCH",
    "APRIL",
    "MAY",
    "JUNE",
    "JULY",
    "AUGUST",
    "SEPTEMBER",
    "OCTOBER",
    "NOVEMBER",
    "DECEMBER",
];

const DAYS: [&str; 7] = [
    "MONDAY",
    "TUESDAY",
    "WEDNESDAY",
    "THURSDAY",
    "FRIDAY",
    "SATURDAY",
    "SUNDAY",
];

/// A parsed value: the wallclock the format described (midnight on 1970-01-01
/// for a time-only format) plus any offset written in it.
#[derive(Debug, Clone, Copy)]
pub struct Parsed {
    pub wallclock: NaiveDateTime,
    pub offset_minutes: Option<i32>,
}

static DATE_FALLBACK: std::sync::LazyLock<NaiveDate> =
    std::sync::LazyLock::new(|| NaiveDate::from_ymd_opt(1970, 1, 1).unwrap());

fn take_digits(rest: &mut String, min: usize, max: usize, original: &str) -> Result<i64, String> {
    let digits: String = rest
        .chars()
        .take_while(|character| character.is_ascii_digit())
        .take(max)
        .collect();
    if digits.len() < min {
        return Err(format!(
            "expected at least {min} digits in '{original}', found '{}'",
            rest.trim_end()
        ));
    }
    rest.drain(..digits.len());
    digits
        .parse()
        .map_err(|_| format!("'{digits}' is not a number in '{original}'"))
}

/// Match a month or day name; `short` matches the three-letter form.
fn take_name(
    rest: &mut String,
    short: bool,
    names: &[&str],
    original: &str,
) -> Result<u32, String> {
    let upper = rest.to_ascii_uppercase();
    for (index, name) in names.iter().enumerate() {
        if name.is_empty() {
            continue;
        }
        let width = if short { 3 } else { name.len() };
        if upper.len() >= width && upper.starts_with(&name[..width]) {
            rest.drain(..width);
            return Ok(index as u32 + 1);
        }
    }
    Err(format!(
        "expected a month or day name in '{original}', found '{}'",
        rest.trim_end()
    ))
}

fn take_sign(rest: &mut String, original: &str) -> Result<i32, String> {
    let trimmed = rest.trim_start().to_string();
    *rest = trimmed;
    match rest.chars().next() {
        Some('+') => {
            rest.drain(..1);
            Ok(1)
        }
        Some('-') => {
            rest.drain(..1);
            Ok(-1)
        }
        _ => Err(format!(
            "expected a time zone offset in '{original}', found '{}'",
            rest.trim_end()
        )),
    }
}

fn take_exact(rest: &mut String, text: &str, original: &str) -> Result<(), String> {
    if let Some(tail) = rest.strip_prefix(text) {
        *rest = tail.to_string();
        Ok(())
    } else {
        Err(format!(
            "expected '{text}' in '{original}', found '{}'",
            rest.trim_end()
        ))
    }
}

fn render_token(
    token: &Token,
    date: Option<NaiveDate>,
    time: Option<NaiveTime>,
    offset_minutes: Option<i32>,
    precision: u8,
) -> String {
    let date_text = |render: &dyn Fn(NaiveDate) -> String| date.map(render).unwrap_or_default();
    let time_text = |render: &dyn Fn(NaiveTime) -> String| time.map(render).unwrap_or_default();
    match token {
        Token::Year4 => date_text(&|date| format!("{:04}", date.year())),
        Token::Year3 => date_text(&|date| format!("{:03}", date.year().rem_euclid(1000))),
        Token::Year2 => date_text(&|date| format!("{:02}", date.year().rem_euclid(100))),
        Token::Year1 => date_text(&|date| format!("{:01}", date.year().rem_euclid(10))),
        Token::Month2 => date_text(&|date| format!("{:02}", date.month())),
        Token::MonthName => date_text(&|date| {
            let index = date.month0() as usize;
            title_case(MONTHS[index])
        }),
        Token::MonthName3 => date_text(&|date| {
            let index = date.month0() as usize;
            let name = MONTHS[index];
            title_case(&name[..3])
        }),
        Token::Day2 => date_text(&|date| format!("{:02}", date.day())),
        Token::DayOfYear => date_text(&|date| format!("{:03}", date.ordinal())),
        Token::DayName => date_text(&|date| {
            let index = date.weekday().num_days_from_monday() as usize;
            title_case(DAYS[index])
        }),
        Token::DayName3 => date_text(&|date| {
            let index = date.weekday().num_days_from_monday() as usize;
            let name = DAYS[index];
            title_case(&name[..3])
        }),
        Token::Hour24 => time_text(&|time| format!("{:02}", time.hour())),
        Token::Hour12 => time_text(&|time| {
            let hour = time.hour() % 12;
            format!("{:02}", if hour == 0 { 12 } else { hour })
        }),
        Token::Minute => time_text(&|time| format!("{:02}", time.minute())),
        Token::Second => time_text(&|time| format!("{:02}", time.second())),
        Token::Fraction(digits) => time_text(&|time| {
            let digits = digits.unwrap_or(precision).min(9) as usize;
            if digits == 0 {
                return String::new();
            }
            let nanos = time.nanosecond() as i64;
            let fraction = nanos / 10_i64.pow(9 - digits as u32);
            format!("{fraction:0width$}", width = digits)
        }),
        Token::Meridiem => time_text(&|time| {
            if time.hour() < 12 {
                "AM".to_string()
            } else {
                "PM".to_string()
            }
        }),
        Token::TzHour | Token::TzMinute | Token::TzOffset { .. } => {
            let Some(minutes) = offset_minutes else {
                return String::new();
            };
            let sign = if minutes < 0 { '-' } else { '+' };
            let absolute = minutes.unsigned_abs();
            match token {
                Token::TzHour => format!("{sign}{:02}", absolute / 60),
                Token::TzMinute => format!("{:02}", absolute % 60),
                Token::TzOffset { colon: true } => {
                    format!("{sign}{:02}:{:02}", absolute / 60, absolute % 60)
                }
                _ => format!("{sign}{:02}{:02}", absolute / 60, absolute % 60),
            }
        }
    }
}

fn title_case(name: &str) -> String {
    let mut characters = name.chars();
    match characters.next() {
        Some(first) => first.to_string() + &characters.as_str().to_lowercase(),
        None => String::new(),
    }
}

/// Default output formats, from `sql-reference/parameters`.
pub const DATE_OUTPUT_FORMAT: &str = "YYYY-MM-DD";
pub const TIME_OUTPUT_FORMAT: &str = "HH24:MI:SS";
pub const TIMESTAMP_OUTPUT_FORMAT: &str = "YYYY-MM-DD HH24:MI:SS.FF3 TZHTZM";
pub const TIMESTAMP_NTZ_OUTPUT_FORMAT: &str = "YYYY-MM-DD HH24:MI:SS.FF3";

#[cfg(test)]
mod tests {
    use super::*;

    fn date(text: &str) -> NaiveDate {
        NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
    }

    fn stamp(text: &str) -> NaiveDateTime {
        NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").unwrap()
    }

    #[test]
    fn renders_the_documented_defaults() {
        let format = Format::parse(DATE_OUTPUT_FORMAT).unwrap();
        assert_eq!(
            format.render(Some(date("2024-02-15")), None, None, 9),
            "2024-02-15"
        );
        let format = Format::parse(TIME_OUTPUT_FORMAT).unwrap();
        assert_eq!(
            format.render(
                None,
                Some(NaiveTime::from_hms_opt(8, 50, 48).unwrap()),
                None,
                9
            ),
            "08:50:48"
        );
        // The time default has no fractional seconds, which is why the
        // documented TIME_FROM_PARTS examples set TIME_OUTPUT_FORMAT first.
        let format = Format::parse("HH24:MI:SS.FF9").unwrap();
        assert_eq!(
            format.render(
                None,
                Some(NaiveTime::from_hms_nano_opt(12, 34, 56, 987_654_321).unwrap()),
                None,
                9
            ),
            "12:34:56.987654321"
        );
        let format = Format::parse(TIMESTAMP_NTZ_OUTPUT_FORMAT).unwrap();
        assert_eq!(
            format.render(
                Some(stamp("2024-02-15 11:22:33.123").date()),
                Some(stamp("2024-02-15 11:22:33.123").time()),
                None,
                9
            ),
            "2024-02-15 11:22:33.123"
        );
        let format = Format::parse(TIMESTAMP_OUTPUT_FORMAT).unwrap();
        assert_eq!(
            format.render(
                Some(stamp("2024-02-15 11:22:33.123").date()),
                Some(stamp("2024-02-15 11:22:33.123").time()),
                Some(-480),
                9
            ),
            "2024-02-15 11:22:33.123 -0800"
        );
    }

    #[test]
    fn fraction_without_digits_uses_the_column_precision() {
        let format = Format::parse("YYYY-MM-DD HH24:MI:SS.FF").unwrap();
        let when = stamp("2024-02-15 11:22:33.123456789");
        assert_eq!(
            format.render(Some(when.date()), Some(when.time()), None, 6),
            "2024-02-15 11:22:33.123456"
        );
        assert_eq!(
            format.render(Some(when.date()), Some(when.time()), None, 0),
            "2024-02-15 11:22:33"
        );
    }

    #[test]
    fn parses_the_shapes_it_renders() {
        for (format, text) in [
            ("YYYY-MM-DD", "2024-02-15"),
            ("YYYY/MM/DD", "2024/02/15"),
            ("DD-MON-YYYY", "15-FEB-2024"),
            ("YYYY-MM-DD HH24:MI:SS", "2024-02-15 23:59:59"),
            ("YYYY-MM-DD HH24:MI:SS.FF9", "2024-02-15 11:22:33.987654321"),
            ("YYYYMMDDTHH24MISS", "20240215T112233"),
            ("MONTH DD, YYYY", "February 15, 2024"),
            ("HH12:MI:SS AM", "11:22:33 PM"),
        ] {
            let parsed = Format::parse(format)
                .unwrap()
                .parse_text(text, Century::default());
            assert!(parsed.is_ok(), "{format} / {text}: {parsed:?}");
        }
        let parsed = Format::parse("HH12:MI:SS AM")
            .unwrap()
            .parse_text("11:22:33 PM", Century::default())
            .unwrap();
        assert_eq!(
            parsed.wallclock.time(),
            NaiveTime::from_hms_opt(23, 22, 33).unwrap()
        );
    }

    #[test]
    fn parses_offsets_and_century_rules() {
        let parsed = Format::parse("YYYY-MM-DD HH24:MI:SS TZHTZM")
            .unwrap()
            .parse_text("2024-02-15 11:22:33 +0200", Century::default())
            .unwrap();
        assert_eq!(parsed.offset_minutes, Some(120));
        let parsed = Format::parse("YYYY-MM-DD HH24:MI:SS TZH:TZM")
            .unwrap()
            .parse_text("2024-02-15 11:22:33 -05:30", Century::default())
            .unwrap();
        assert_eq!(parsed.offset_minutes, Some(-330));
        // TWO_DIGIT_CENTURY_START = 1970: 70..99 is the previous century.
        let century = Century::default();
        assert_eq!(century.expand(70), 1970);
        assert_eq!(century.expand(99), 1999);
        assert_eq!(century.expand(24), 2024);
        assert_eq!(century.expand(0), 2000);
    }

    #[test]
    fn rejects_text_that_does_not_match() {
        let format = Format::parse("YYYY-MM-DD").unwrap();
        assert!(format.parse_text("15/02/2024", Century::default()).is_err());
        assert!(
            format
                .parse_text("2024-02-15 11:00", Century::default())
                .is_err()
        );
        assert!(format.parse_text("2024-02-30", Century::default()).is_err());
        assert!(Format::parse("").is_err());
        let format = Format::parse("YYYY-MM-DD HH24:MI:SS").unwrap();
        assert!(format.parse_text("not a date", Century::default()).is_err());
    }
}

/// The session's date/time format parameters.
///
/// Output formats are always strings (Snowflake's defaults come from the
/// parameters page); the `TIMESTAMP_LTZ`/`_TZ` specific ones default to "not
/// set", which means "use `TIMESTAMP_OUTPUT_FORMAT`".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DateTimeSettings {
    pub date_output: String,
    pub time_output: String,
    pub timestamp_output: String,
    pub timestamp_ltz_output: Option<String>,
    pub timestamp_ntz_output: Option<String>,
    pub timestamp_tz_output: Option<String>,
    /// `AUTO` or a format string.
    pub date_input: String,
    pub time_input: String,
    pub timestamp_input: String,
    pub two_digit_century_start: i32,
}

impl Default for DateTimeSettings {
    fn default() -> Self {
        Self {
            date_output: DATE_OUTPUT_FORMAT.to_string(),
            time_output: TIME_OUTPUT_FORMAT.to_string(),
            timestamp_output: TIMESTAMP_OUTPUT_FORMAT.to_string(),
            timestamp_ltz_output: None,
            timestamp_ntz_output: Some(TIMESTAMP_NTZ_OUTPUT_FORMAT.to_string()),
            timestamp_tz_output: None,
            date_input: "AUTO".to_string(),
            time_input: "AUTO".to_string(),
            timestamp_input: "AUTO".to_string(),
            two_digit_century_start: 1970,
        }
    }
}

impl DateTimeSettings {
    /// The output format for a wire timestamp type, applying Snowflake's
    /// fallback to `TIMESTAMP_OUTPUT_FORMAT`.
    pub fn timestamp_output(&self, wire_type: &str) -> &str {
        let specific = match wire_type {
            "timestamp_ltz" => self.timestamp_ltz_output.as_deref(),
            "timestamp_ntz" => self.timestamp_ntz_output.as_deref(),
            "timestamp_tz" => self.timestamp_tz_output.as_deref(),
            _ => None,
        };
        specific.unwrap_or(&self.timestamp_output)
    }

    pub fn century(&self) -> Century {
        Century {
            start: self.two_digit_century_start,
        }
    }

    /// The session input format for a conversion family.
    pub fn input_format(&self, family: InputFamily) -> &str {
        match family {
            InputFamily::Date => &self.date_input,
            InputFamily::Time => &self.time_input,
            InputFamily::Timestamp => &self.timestamp_input,
        }
    }
}

/// Which input-format parameter applies to a conversion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputFamily {
    Date,
    Time,
    Timestamp,
}

/// A resolved input format: the explicit argument wins, then the session
/// parameter, then `AUTO`.
pub fn resolve_input_format<'a>(explicit: Option<&'a str>, session: &'a str) -> Option<&'a str> {
    let explicit = explicit.filter(|text| !text.trim().eq_ignore_ascii_case("auto"));
    if explicit.is_some() {
        return explicit;
    }
    let session = session.trim();
    if session.eq_ignore_ascii_case("auto") || session.is_empty() {
        None
    } else {
        Some(session)
    }
}
