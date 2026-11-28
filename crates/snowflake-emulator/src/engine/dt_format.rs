//! Snowflake's date/time format model.
//!
//! One token table drives both directions: `TO_DATE`/`TO_TIME`/`TO_TIMESTAMP*`
//! parse with it, and the JSON encoder renders with it. The element list is the
//! one in `date-time-input-output#about-the-elements`; an *unquoted* run of
//! letters that is not an element is an error, because a misspelt format that
//! "works" is worse than one that is refused. Single letters stay legal
//! separators (`…"T"…` is documented as optional to quote), and double quotes
//! mark literal text.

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
    /// `YYYY`
    Year4,
    /// `YYYY` written as `RRRR` by older Snowflake docs.
    Year3,
    /// `YY`, expanded through [`Century`].
    Year2,
    /// `Y`: one or two digits, expanded through [`Century`].
    Year1Or2,
    /// `UUUU`: ISO year.
    IsoYear,
    /// `MM`
    Month2,
    /// `MO`: one or two digits, no leading zero.
    Month1Or2,
    /// `MON`: abbreviated name (parsing accepts the full name too).
    MonthName3,
    /// `MMMM`: full name (parsing accepts the abbreviation too).
    MonthName,
    /// `DD`
    Day2,
    /// `D`: one or two digits, no leading zero.
    Day1Or2,
    /// `DY`: abbreviated day name (parsing accepts the full name too).
    DayName3,
    /// `HH24` and its synonym `HH`.
    Hour24,
    /// `H24` and its synonym `H`: one or two digits.
    Hour24NoPad,
    /// `HH12`
    Hour12,
    /// `H12`: one or two digits.
    Hour12NoPad,
    Minute,
    MinuteNoPad,
    Second,
    SecondNoPad,
    /// `FF[n]`; bare `FF` is `FF9`.
    Fraction(u8),
    /// `AM`/`PM`, and the single-letter `P`.
    Meridiem {
        letter: bool,
    },
    TzHour,
    TzMinute,
    /// `+HHMM`
    TzOffset,
    /// `+HH:MM`
    TzOffsetColon,
}

impl Token {
    fn is_date(&self) -> bool {
        matches!(
            self,
            Token::Year4
                | Token::Year3
                | Token::Year2
                | Token::Year1Or2
                | Token::IsoYear
                | Token::Month2
                | Token::Month1Or2
                | Token::MonthName3
                | Token::MonthName
                | Token::Day2
                | Token::Day1Or2
                | Token::DayName3
        )
    }

    fn is_time(&self) -> bool {
        matches!(
            self,
            Token::Hour24
                | Token::Hour24NoPad
                | Token::Hour12
                | Token::Hour12NoPad
                | Token::Minute
                | Token::MinuteNoPad
                | Token::Second
                | Token::SecondNoPad
                | Token::Fraction(_)
                | Token::Meridiem { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Segment {
    Literal { text: String, quoted: bool },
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
                // Quoted literal text: never mistaken for an element.
                if !literal.is_empty() {
                    segments.push(Segment::Literal {
                        text: std::mem::take(&mut literal),
                        quoted: false,
                    });
                }
                index += 1;
                let mut quoted = String::new();
                while index < characters.len() && characters[index] != '"' {
                    quoted.push(characters[index]);
                    index += 1;
                }
                index += 1;
                segments.push(Segment::Literal {
                    text: quoted,
                    quoted: true,
                });
                continue;
            }
            match match_token(&characters[index..]) {
                Some((token, length)) => {
                    if !literal.is_empty() {
                        segments.push(Segment::Literal {
                            text: std::mem::take(&mut literal),
                            quoted: false,
                        });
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
            segments.push(Segment::Literal {
                text: literal,
                quoted: false,
            });
        }
        if segments.is_empty() {
            return Err("format string is empty".to_string());
        }
        // An unquoted word is not a separator: it is either a misspelt element or
        // literal text that should be quoted.
        for segment in &segments {
            if let Segment::Literal {
                text,
                quoted: false,
            } = segment
            {
                let word: String = text
                    .chars()
                    .filter(|character| character.is_ascii_alphabetic())
                    .collect();
                if word.chars().count() > 1 {
                    return Err(format!(
                        "'{word}' is not a date/time format element; quote literal text as \"{word}\""
                    ));
                }
            }
        }
        Ok(Format { segments })
    }

    /// Whether the format contains any element at all.
    pub fn has_tokens(&self) -> bool {
        self.segments
            .iter()
            .any(|segment| matches!(segment, Segment::Token(_)))
    }

    /// Whether the segment after `index` is a fractional-seconds element.
    fn fraction_follows(&self, index: usize) -> bool {
        matches!(
            self.segments.get(index + 1),
            Some(Segment::Token(Token::Fraction(_)))
        )
    }

    /// Whether the format renders a date part.
    pub fn has_date(&self) -> bool {
        self.segments.iter().any(|segment| match segment {
            Segment::Token(token) => token.is_date(),
            Segment::Literal { .. } => false,
        })
    }

    /// Whether the format renders a time part.
    pub fn has_time(&self) -> bool {
        self.segments.iter().any(|segment| match segment {
            Segment::Token(token) => token.is_time(),
            Segment::Literal { .. } => false,
        })
    }

    /// Parse `text` into a naive wallclock, plus any offset written in it.
    pub fn parse_text(&self, text: &str, century: Century) -> Result<Parsed, String> {
        let mut state = Accumulator::default();
        let mut rest = text.trim().to_string();
        let mut index = 0;
        while index < self.segments.len() {
            match &self.segments[index] {
                Segment::Literal { text: literal, .. } => {
                    let literal = literal.trim_start();
                    rest = rest.trim_start().to_string();
                    if let Some(tail) = rest.strip_prefix(literal) {
                        rest = tail.to_string();
                    } else if literal == "." && self.fraction_follows(index) {
                        // A value without fractional seconds may omit the
                        // separator too: `SS.FF3` accepts `11:22:33`.
                    } else {
                        return Err(format!(
                            "expected '{literal}' in '{text}', found '{}'",
                            rest.trim_end()
                        ));
                    }
                }
                // Fractional seconds are optional on input.
                Segment::Token(Token::Fraction(digits)) => {
                    rest = rest.trim_start().to_string();
                    state.nanos = Some(take_optional_fraction(&mut rest, *digits));
                }
                Segment::Token(token) => {
                    rest = rest.trim_start().to_string();
                    state.consume(token, &mut rest, century, text)?;
                }
            }
            index += 1;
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
    ) -> String {
        let mut pieces: Vec<String> = Vec::with_capacity(self.segments.len());
        for segment in &self.segments {
            match segment {
                Segment::Literal { text, .. } => pieces.push(text.clone()),
                Segment::Token(token) => {
                    pieces.push(render_token(token, date, time, offset_minutes))
                }
            }
        }
        // A zero-precision fraction renders nothing; the separator in front of it
        // (`SS.FF0`) goes with it.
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
    // Longest first, so `HH24` wins over `HH` and `MMMM` over `MM`.
    for (text, token) in [
        ("TZHTZM", Token::TzOffset),
        ("TZH:TZM", Token::TzOffsetColon),
        ("A.M.", Token::Meridiem { letter: false }),
        ("P.M.", Token::Meridiem { letter: false }),
        ("MMMM", Token::MonthName),
        ("MONTH", Token::MonthName),
        ("RRRR", Token::Year4),
        ("YYYY", Token::Year4),
        ("UUUU", Token::IsoYear),
        ("HH24", Token::Hour24),
        ("HH12", Token::Hour12),
        ("H24", Token::Hour24NoPad),
        ("H12", Token::Hour12NoPad),
        ("MON", Token::MonthName3),
        ("YYY", Token::Year3),
        ("YY", Token::Year2),
        ("MM", Token::Month2),
        ("MO", Token::Month1Or2),
        ("DD", Token::Day2),
        ("DY", Token::DayName3),
        ("DAY", Token::DayName3),
        ("HH", Token::Hour24),
        ("MI", Token::Minute),
        ("ME", Token::MinuteNoPad),
        ("SS", Token::Second),
        ("TZH", Token::TzHour),
        ("TZM", Token::TzMinute),
        ("AM", Token::Meridiem { letter: false }),
        ("PM", Token::Meridiem { letter: false }),
        ("Y", Token::Year1Or2),
        ("D", Token::Day1Or2),
        ("H", Token::Hour24NoPad),
        ("S", Token::SecondNoPad),
        ("A", Token::Meridiem { letter: true }),
        ("P", Token::Meridiem { letter: true }),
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
        // A bare `FF` is `FF9`.
        let precision = digits.parse::<u8>().ok().unwrap_or(9).min(9);
        return Some((Token::Fraction(precision), length));
    }
    None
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

#[derive(Debug, Default)]
struct Accumulator {
    year: Option<i32>,
    month: Option<u32>,
    day: Option<u32>,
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
            Token::Year4 => self.year = Some(take_digits(rest, 4, 4, original)? as i32),
            Token::Year3 => self.year = Some(take_digits(rest, 1, 3, original)? as i32),
            Token::Year2 => {
                let value = take_digits(rest, 2, 2, original)? as i32;
                self.year = Some(century.expand(value));
            }
            Token::Year1Or2 => {
                let value = take_digits(rest, 1, 2, original)? as i32;
                self.year = Some(century.expand(value));
            }
            Token::IsoYear => self.year = Some(take_digits(rest, 4, 4, original)? as i32),
            Token::Month2 | Token::Month1Or2 => {
                self.month = Some(take_digits(rest, 1, 2, original)? as u32)
            }
            Token::Day2 | Token::Day1Or2 => {
                self.day = Some(take_digits(rest, 1, 2, original)? as u32)
            }
            Token::Hour24 | Token::Hour24NoPad | Token::Hour12 | Token::Hour12NoPad => {
                self.hour = Some(take_digits(rest, 1, 2, original)? as u32)
            }
            Token::Minute | Token::MinuteNoPad => {
                self.minute = Some(take_digits(rest, 1, 2, original)? as u32)
            }
            Token::Second | Token::SecondNoPad => {
                self.second = Some(take_digits(rest, 1, 2, original)? as u32)
            }
            Token::Fraction(_) => {
                // Handled by `parse_text`, which makes fractional seconds optional.
            }
            Token::Meridiem { letter } => {
                let upper = rest.to_ascii_uppercase();
                let candidates: &[(&str, bool)] = if *letter {
                    &[("A", false), ("P", true)]
                } else {
                    &[("A.M.", false), ("P.M.", true), ("AM", false), ("PM", true)]
                };
                let mut matched = false;
                for (text, pm) in candidates {
                    if upper.starts_with(text) {
                        rest.drain(..text.len());
                        self.meridiem = Some(*pm);
                        matched = true;
                        break;
                    }
                }
                if !matched {
                    return Err(format!("expected AM or PM in '{original}'"));
                }
            }
            Token::MonthName3 | Token::MonthName => {
                self.month = Some(take_name(rest, &MONTHS, original)?);
            }
            Token::DayName3 => {
                take_name(rest, &DAYS, original)?;
            }
            Token::TzOffset | Token::TzOffsetColon => {
                let sign = take_sign(rest, original)?;
                let hours = take_digits(rest, 2, 2, original)? as i32;
                if matches!(token, Token::TzOffsetColon) {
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
                self.offset_minutes = Some(self.offset_minutes.unwrap_or(0) + sign * minutes);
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
        let date = match (self.year, self.month, self.day) {
            (Some(year), Some(month), Some(day)) => NaiveDate::from_ymd_opt(year, month, day)
                .ok_or_else(|| format!("no such date: {year:04}-{month:02}-{day:02}"))?,
            (None, None, None) => *DATE_FALLBACK,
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

/// Consume up to `digits` fractional digits (none is legal).
///
/// The digits are a fraction of a second, so their scale comes from how many
/// digits were *actually consumed*: `.123` under `FF3` is 123 ms, and `.1` under
/// `FF3` is 100 ms (Snowflake pads on the right).
fn take_optional_fraction(rest: &mut String, digits: u8) -> i64 {
    if digits == 0 {
        return 0;
    }
    // Consume every digit; only the first `digits` are used, so extra precision
    // is truncated rather than rejected.
    let all: String = rest
        .chars()
        .take_while(|character| character.is_ascii_digit())
        .collect();
    rest.drain(..all.len());
    let used = &all[..all.len().min(usize::from(digits))];
    if used.is_empty() {
        return 0;
    }
    let value: i64 = used.parse().unwrap_or(0);
    let consumed = used.len() as u32;
    value.saturating_mul(10_i64.pow(9 - consumed))
}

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

/// Match a month or day name: the full name or its three-letter abbreviation,
/// whichever the input uses (the docs promise both are accepted).
fn take_name(rest: &mut String, names: &[&str], original: &str) -> Result<u32, String> {
    let upper = rest.to_ascii_uppercase();
    for (index, name) in names.iter().enumerate() {
        for width in [name.len(), 3] {
            if upper.len() >= width && upper.starts_with(&name[..width]) {
                rest.drain(..width);
                return Ok(index as u32 + 1);
            }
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
) -> String {
    let date_text = |render: &dyn Fn(NaiveDate) -> String| date.map(render).unwrap_or_default();
    let time_text = |render: &dyn Fn(NaiveTime) -> String| time.map(render).unwrap_or_default();
    match token {
        Token::Year4 | Token::Year3 => date_text(&|date| format!("{:04}", date.year())),
        Token::Year2 => date_text(&|date| format!("{:02}", date.year().rem_euclid(100))),
        Token::Year1Or2 => date_text(&|date| format!("{}", date.year())),
        Token::IsoYear => date_text(&|date| format!("{:04}", date.iso_week().year())),
        Token::Month2 => date_text(&|date| format!("{:02}", date.month())),
        Token::Month1Or2 => date_text(&|date| format!("{}", date.month())),
        Token::MonthName => date_text(&|date| title_case(MONTHS[date.month0() as usize])),
        Token::MonthName3 => date_text(&|date| {
            let name = MONTHS[date.month0() as usize];
            title_case(&name[..3])
        }),
        Token::Day2 => date_text(&|date| format!("{:02}", date.day())),
        Token::Day1Or2 => date_text(&|date| format!("{}", date.day())),
        Token::DayName3 => date_text(&|date| {
            let name = DAYS[date.weekday().num_days_from_monday() as usize];
            title_case(&name[..3])
        }),
        Token::Hour24 => time_text(&|time| format!("{:02}", time.hour())),
        Token::Hour24NoPad => time_text(&|time| format!("{}", time.hour())),
        Token::Hour12 => time_text(&|time| format!("{:02}", hour12(time))),
        Token::Hour12NoPad => time_text(&|time| format!("{}", hour12(time))),
        Token::Minute => time_text(&|time| format!("{:02}", time.minute())),
        Token::MinuteNoPad => time_text(&|time| format!("{}", time.minute())),
        Token::Second => time_text(&|time| format!("{:02}", time.second())),
        Token::SecondNoPad => time_text(&|time| format!("{}", time.second())),
        Token::Fraction(digits) => time_text(&|time| {
            if *digits == 0 {
                return String::new();
            }
            let fraction = i64::from(time.nanosecond()) / 10_i64.pow(9 - u32::from(*digits));
            format!("{fraction:0width$}", width = usize::from(*digits))
        }),
        Token::Meridiem { letter } => time_text(&|time| {
            let ante = time.hour() < 12;
            match (letter, ante) {
                (true, true) => "AM",
                (true, false) => "PM",
                (false, true) => "AM",
                (false, false) => "PM",
            }
            .to_string()
        }),
        Token::TzHour | Token::TzMinute | Token::TzOffset | Token::TzOffsetColon => {
            let Some(minutes) = offset_minutes else {
                return String::new();
            };
            let sign = if minutes < 0 { '-' } else { '+' };
            let absolute = minutes.unsigned_abs();
            match token {
                Token::TzHour => format!("{sign}{:02}", absolute / 60),
                Token::TzMinute => format!("{:02}", absolute % 60),
                Token::TzOffsetColon => format!("{sign}{:02}:{:02}", absolute / 60, absolute % 60),
                _ => format!("{sign}{:02}{:02}", absolute / 60, absolute % 60),
            }
        }
    }
}

fn hour12(time: NaiveTime) -> u32 {
    let hour = time.hour() % 12;
    if hour == 0 { 12 } else { hour }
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
pub const BINARY_OUTPUT_FORMAT: &str = "HEX";

/// How a BINARY value is rendered in the text rowset.
///
/// `sql-reference/parameters` lists exactly two values - `HEX` and `BASE64` -
/// with `HEX` as the default. (`UTF-8` belongs to `BINARY_INPUT_FORMAT`, not to
/// this parameter.)
///
/// The SQL API renders binary cells through this; the driver wire keeps its own
/// hexadecimal rendering, because a driver reads typed values and never the text
/// rowset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BinaryOutput {
    #[default]
    Hex,
    Base64,
}

impl BinaryOutput {
    /// Parse a `BINARY_OUTPUT_FORMAT` value; `None` is an unsupported setting.
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_uppercase().as_str() {
            "HEX" => Some(Self::Hex),
            "BASE64" => Some(Self::Base64),
            _ => None,
        }
    }

    /// Parse the format argument of `TO_VARCHAR`/`TO_CHAR` on a binary value.
    ///
    /// Same two encodings as the parameter, but the reason a value is refused is
    /// worth naming: `UTF-8` is a conversion *into* BINARY only, because not
    /// every BINARY value is a valid UTF-8 string
    /// (`sql-reference/binary-input-output`).
    pub fn parse_argument(format: &str) -> Result<Self, String> {
        if matches!(
            format.trim().to_ascii_uppercase().as_str(),
            "UTF-8" | "UTF8"
        ) {
            return Err(format!(
                "'{format}' is not a supported binary output format: UTF-8 converts text to \
                 BINARY, and not every BINARY value is a valid UTF-8 string; expected HEX or \
                 BASE64"
            ));
        }
        Self::parse(format).ok_or_else(|| {
            format!("'{format}' is not a supported binary output format; expected HEX or BASE64")
        })
    }

    /// The text form of one BINARY value, in this format.
    ///
    /// Both renderers of a binary value go through here: the SQL API's text
    /// rowset and `TO_VARCHAR`'s explicit format argument, so the two cannot
    /// drift on case or padding.
    pub fn encode(self, bytes: &[u8]) -> String {
        match self {
            Self::Hex => hex::encode_upper(bytes),
            Self::Base64 => {
                use base64::Engine as _;
                base64::engine::general_purpose::STANDARD.encode(bytes)
            }
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hex => "HEX",
            Self::Base64 => "BASE64",
        }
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
    /// `BINARY_OUTPUT_FORMAT`, which the SQL API sets per request. It travels
    /// with the rest of the render settings because a result renders once, from
    /// one snapshot of this struct.
    pub binary_output: BinaryOutput,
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
            binary_output: BinaryOutput::default(),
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

#[cfg(test)]
mod tests {
    use super::*;

    fn date(text: &str) -> NaiveDate {
        NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
    }

    fn stamp(text: &str) -> NaiveDateTime {
        NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").unwrap()
    }

    fn render(
        settings: &str,
        date: Option<NaiveDate>,
        time: Option<NaiveTime>,
        offset: Option<i32>,
    ) -> String {
        Format::parse(settings).unwrap().render(date, time, offset)
    }

    #[test]
    fn renders_the_documented_defaults() {
        assert_eq!(
            render(DATE_OUTPUT_FORMAT, Some(date("2024-02-15")), None, None),
            "2024-02-15"
        );
        assert_eq!(
            render(
                TIME_OUTPUT_FORMAT,
                None,
                Some(NaiveTime::from_hms_opt(8, 50, 48).unwrap()),
                None
            ),
            "08:50:48"
        );
        // The time default has no fractional seconds; the docs' own examples
        // set `HH24:MI:SS.FF9` first for that reason.
        assert_eq!(
            render(
                "HH24:MI:SS.FF9",
                None,
                Some(NaiveTime::from_hms_nano_opt(12, 34, 56, 987_654_321).unwrap()),
                None
            ),
            "12:34:56.987654321"
        );
        let when = stamp("2024-02-15 11:22:33.123");
        assert_eq!(
            render(
                TIMESTAMP_NTZ_OUTPUT_FORMAT,
                Some(when.date()),
                Some(when.time()),
                None
            ),
            "2024-02-15 11:22:33.123"
        );
        assert_eq!(
            render(
                TIMESTAMP_OUTPUT_FORMAT,
                Some(when.date()),
                Some(when.time()),
                Some(-480)
            ),
            "2024-02-15 11:22:33.123 -0800"
        );
    }

    #[test]
    fn renders_every_documented_element() {
        let when = stamp("2024-02-15 23:05:07.123456");
        let (day, time) = (Some(when.date()), Some(when.time()));
        // MO, D, MMMM, HH24/H24, ME, S, UUUU, TZH:TZM and the lowercase forms.
        assert_eq!(render("YYYY-MO-D", day, None, None), "2024-2-15");
        assert_eq!(render("MMMM", day, None, None), "February");
        assert_eq!(render("MON", day, None, None), "Feb");
        assert_eq!(render("DY", day, None, None), "Thu");
        assert_eq!(render("YYYY UUUU", day, None, None), "2024 2024");
        assert_eq!(render("HH24:MI:SS", None, time, None), "23:05:07");
        assert_eq!(render("H24:ME:S", None, time, None), "23:5:7");
        assert_eq!(render("HH12:MI:SS AM", None, time, None), "11:05:07 PM");
        assert_eq!(render("H12:MI:SS P", None, time, None), "11:05:07 PM");
        assert_eq!(render("HH:MI:SS", None, time, None), "23:05:07");
        assert_eq!(render("H:MI:SS", None, time, None), "23:05:07");
        assert_eq!(render("TZH:TZM", None, time, Some(330)), "+05:30");
        assert_eq!(render("TZHTZM", None, time, Some(-450)), "-0730");
        // Quoted literal text is punctuation; a bare `T` is allowed as a separator.
        assert_eq!(
            render("YYYY-MM-DD\"T\"HH24:MI:SS", day, time, None),
            "2024-02-15T23:05:07"
        );
        assert_eq!(
            render("YYYY-MM-DDTHH24:MI:SS", day, time, None),
            "2024-02-15T23:05:07"
        );
    }

    #[test]
    fn bare_ff_is_ff9_and_ff0_is_seconds() {
        // The element table says "Specifying FF is equivalent to FF9".
        let when = stamp("2024-02-15 11:22:33.123456789");
        assert_eq!(
            render("HH24:MI:SS.FF", None, Some(when.time()), None),
            "11:22:33.123456789"
        );
        assert_eq!(
            render("HH24:MI:SS.FF3", None, Some(when.time()), None),
            "11:22:33.123"
        );
        assert_eq!(
            render("HH24:MI:SS.FF0", None, Some(when.time()), None),
            "11:22:33"
        );
        // And parsing accepts a value with no fractional seconds for FF0.
        let parsed = Format::parse("HH24:MI:SS.FF0")
            .unwrap()
            .parse_text("11:22:33", Century::default())
            .unwrap();
        assert_eq!(
            parsed.wallclock.time(),
            NaiveTime::from_hms_opt(11, 22, 33).unwrap()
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
            ("MMMM DD, YYYY", "February 15, 2024"),
            ("HH12:MI:SS AM", "11:22:33 PM"),
            ("YYYY-MO-D", "2024-2-15"),
            ("H24:ME:S", "23:5:7"),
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
    fn fractional_seconds_scale_from_the_digits_consumed() {
        let cases = [
            ("HH24:MI:SS.FF3", "11:22:33.123", 123_000_000),
            ("HH24:MI:SS.FF3", "11:22:33.1", 100_000_000),
            ("HH24:MI:SS.FF9", "11:22:33.123456789", 123_456_789),
            ("HH24:MI:SS.FF", "11:22:33.5", 500_000_000),
            ("HH24:MI:SS.FF3", "11:22:33", 0),
            ("HH24:MI:SS.FF3", "11:22:33.123456", 123_000_000),
        ];
        for (format, text, expected) in cases {
            let parsed = Format::parse(format)
                .unwrap()
                .parse_text(text, Century::default())
                .unwrap_or_else(|error| panic!("{format} / {text}: {error}"));
            assert_eq!(
                parsed.wallclock.time().nanosecond(),
                expected,
                "{format} / {text}"
            );
        }
    }

    #[test]
    fn month_and_day_names_accept_both_forms() {
        // The element table's footnote: MON and the full-name element accept
        // either the abbreviation or the full name when parsing.
        for (format, text) in [
            ("DD-MON-YYYY", "15-February-2024"),
            ("DD-MON-YYYY", "15-Feb-2024"),
            ("DD-MMMM-YYYY", "15-Feb-2024"),
            ("DD-MMMM-YYYY", "15-February-2024"),
        ] {
            let parsed = Format::parse(format)
                .unwrap()
                .parse_text(text, Century::default())
                .unwrap_or_else(|error| panic!("{format} / {text}: {error}"));
            assert_eq!(
                parsed.wallclock.date(),
                date("2024-02-15"),
                "{format} / {text}"
            );
        }
    }

    #[test]
    fn hh_is_a_synonym_for_hh24() {
        // The element table: `HH` is a synonym for `HH24`, not `HH12`.
        let time = NaiveTime::from_hms_opt(23, 45, 0).unwrap();
        assert_eq!(render("HH:MI:SS", None, Some(time), None), "23:45:00");
        let parsed = Format::parse("HH:MI:SS")
            .unwrap()
            .parse_text("23:45:00", Century::default())
            .unwrap();
        assert_eq!(parsed.wallclock.time(), time);
    }

    #[test]
    fn unknown_elements_are_refused() {
        // An unquoted word is not a separator: it is a typo or an element this
        // model does not implement, and either way it must not render as text.
        for format in ["YYYY WW", "TZD", "YYYY-MM-DD Hour"] {
            assert!(Format::parse(format).is_err(), "{format}");
        }
        // A single letter is separator text (`T` is documented as one, quoted or
        // not), so `Q` — which is not in Snowflake's element table — is literal.
        assert_eq!(
            render("YYYY-Q", Some(date("2024-02-15")), None, None),
            "2024-Q"
        );
        assert_eq!(
            render("YYYY\"-Q\"", Some(date("2024-02-15")), None, None),
            "2024-Q"
        );
        assert_eq!(
            render(
                "YYYY-MM-DDTFF3",
                Some(date("2024-02-15")),
                Some(NaiveTime::from_hms_nano_opt(1, 2, 3, 123_000_000).unwrap()),
                None
            ),
            "2024-02-15T123"
        );
        assert!(Format::parse("").is_err());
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
        let format = Format::parse("YYYY-MM-DD HH24:MI:SS").unwrap();
        assert!(format.parse_text("not a date", Century::default()).is_err());
    }

    #[test]
    fn reports_which_parts_a_format_carries() {
        let date_only = Format::parse("YYYY-MM-DD").unwrap();
        assert!(date_only.has_tokens());
        assert!(date_only.has_date());
        assert!(!date_only.has_time());
        let time_only = Format::parse("HH24:MI:SS").unwrap();
        assert!(!time_only.has_date());
        assert!(time_only.has_time());
        let both = Format::parse(TIMESTAMP_NTZ_OUTPUT_FORMAT).unwrap();
        assert!(both.has_date() && both.has_time());
    }
}
