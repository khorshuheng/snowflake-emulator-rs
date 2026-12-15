//! AST rewrite for Snowflake date/time functions.
//!
//! The functions live in [`super::dt_udf`]; this layer covers the calls whose
//! *shape* is not a plain function call, and the ones whose name changes what
//! the result type is:
//!
//! - `EXTRACT(part FROM x)` and `DATE_PART(part FROM x)` arrive as
//!   `Expr::Extract`, never as `Expr::Function`.
//! - `CAST(x AS TIMESTAMP_NTZ)` / `AS TIMESTAMP_LTZ` are rejected by the
//!   DataFusion planner, so they become `sf_dt_to_timestamp_*` calls.
//! - `TO_TIMESTAMP` and `TIMESTAMP_FROM_PARTS` map to a concrete
//!   `_NTZ`/`_LTZ`/`_TZ` variant from `TIMESTAMP_TYPE_MAPPING`, because the
//!   result type is otherwise not recoverable from the arrow type.
//! - `TRUNC`/`TRUNCATE` is overloaded: the date form is `DATE_TRUNC` with the
//!   arguments reversed, the numeric form stays DataFusion's.
//!
//! `TIMESTAMP_TZ` is deliberately *not* rewritten here: [`super::tz_rewrite`]
//! already decomposes TZ expressions into an instant plus a hidden offset
//! column, and routing those calls through a plain UDF would drop the offset.
//! The single exception is 2-argument `CONVERT_TIMEZONE`, which *produces* a
//! TZ value and is handed to `tz_rewrite` as an instant/offset pair.

use super::ast_helpers;
use super::query_names::ProjectionNamer;
use std::ops::ControlFlow;

use chrono_tz::Tz;
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, CastKind, DataType as SqlDataType, DateTimeField, Expr, Function, FunctionArg,
    FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, Interval, Query, SelectItem, SetExpr,
    Statement, TypedString, Value, VisitMut, VisitorMut,
};

use super::dt_semantics::{Part, PartUse, part_allowed};
use super::dt_udf::DtFunction;
use super::num_udf;
use crate::error::EmulatorError;
use crate::model::types::HIDDEN_OFFSET_PREFIX;
use crate::model::types::TimestampTypeMapping;

/// The session arguments every rewritten `sf_dt_*` call carries; the count lives
/// next to the UDFs that split it back off.
use super::dt_udf::SESSION_ARGS;

#[derive(Debug, Clone)]
pub struct DtContext {
    pub session_timezone: Tz,
    pub timestamp_type_mapping: TimestampTypeMapping,
    pub week_start: u8,
    pub week_of_year_policy: u8,
    pub date_time: super::dt_format::DateTimeSettings,
}

impl DtContext {
    /// The session state the rewriter needs.
    pub fn from_session(session: &super::session::Session) -> Self {
        Self {
            session_timezone: session.timezone.parse::<Tz>().unwrap_or(chrono_tz::UTC),
            timestamp_type_mapping: session.timestamp_type_mapping,
            week_start: session.week_start,
            week_of_year_policy: session.week_of_year_policy,
            date_time: session.date_time.clone(),
        }
    }

    /// The three trailing arguments every `sf_dt_*` call carries.
    pub(crate) fn session_args(&self) -> Vec<Expr> {
        vec![
            string_literal(self.session_timezone.name()),
            Expr::Value(Value::Number(self.week_start.to_string(), false).into()),
            Expr::Value(Value::Number(self.week_of_year_policy.to_string(), false).into()),
            string_literal(&self.date_time.date_input),
            string_literal(&self.date_time.time_input),
            string_literal(&self.date_time.timestamp_input),
            Expr::Value(
                Value::Number(self.date_time.two_digit_century_start.to_string(), false).into(),
            ),
        ]
    }
}

pub fn rewrite_statement(
    statement: &mut Statement,
    context: &DtContext,
) -> Result<(), EmulatorError> {
    let mut visitor = DtVisitor {
        context,
        names: ProjectionNamer::default(),
        error: None,
        // `INSERT … SELECT` gets its hidden offset columns from the insert
        // rewrite, which names them after the target columns; adding one here
        // would not line up with the insert target list.
        append_offsets: !matches!(statement, Statement::Insert(_)),
    };
    let _ = statement.visit(&mut visitor);
    match visitor.error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

struct DtVisitor<'a> {
    context: &'a DtContext,
    append_offsets: bool,
    /// Original text of each unnamed projection, so a rewritten expression can
    /// keep the column name Snowflake would have shown.
    names: ProjectionNamer,
    error: Option<EmulatorError>,
}

impl VisitorMut for DtVisitor<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.enter(&query.body);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.names.leave(query.body.as_mut());
        if self.append_offsets {
            append_tz_offsets(query.body.as_mut());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.error.is_some() {
            return ControlFlow::Break(());
        }
        // `EXTRACT(part FROM interval)`: live's own typing refuses it.
        if let Expr::Extract { expr: inner, .. } = expr
            && matches!(inner.as_ref(), Expr::Interval(_))
        {
            self.error = Some(extract_refusal());
            return ControlFlow::Break(());
        }
        if let Expr::Function(function) = expr
            && let Some(error) = function_interval_refusal(function)
        {
            self.error = Some(error);
            return ControlFlow::Break(());
        }
        let Expr::BinaryOp { left, op, right } = expr else {
            // An interval literal that is still reached here is one no
            // arithmetic claimed, which live refuses rather than answering.
            if let Expr::Interval(_) = expr {
                self.error = Some(interval_value_refusal());
                return ControlFlow::Break(());
            }
            return ControlFlow::Continue(());
        };
        // Any operator other than `+`/`-` with an interval on the right resolves
        // no overload in live (`INTERVAL = INTERVAL` is `001044`).
        if !matches!(op, BinaryOperator::Plus | BinaryOperator::Minus) {
            if matches!(left.as_ref(), Expr::Interval(_))
                || matches!(right.as_ref(), Expr::Interval(_))
            {
                self.error = Some(operator_refusal(op, left, right));
                return ControlFlow::Break(());
            }
            return ControlFlow::Continue(());
        }
        match (left.as_ref(), right.as_ref()) {
            // `<interval> + x`: live resolves no overload for that order.
            (Expr::Interval(_), _) => {
                self.error = Some(operator_refusal(op, left, right));
                ControlFlow::Break(())
            }
            (_, Expr::Interval(interval)) => {
                // A literal on the other side is already a type error in live
                // (`'2024-01-01' + INTERVAL '1 day'` is `001044`), which the call
                // the composition builds would only report from inside the UDF.
                if let Some(label) = literal_label(left) {
                    self.error = Some(EmulatorError::InvalidArgumentTypes {
                        function: op.to_string(),
                        types: format!("({label}, INTERVAL)"),
                    });
                    return ControlFlow::Break(());
                }
                // Rewritten here, in pre-order, so the calls it builds are the
                // children this same pass converts below.
                match interval_arithmetic(left, op, interval) {
                    Ok(Some(rewritten)) => {
                        *expr = rewritten;
                        ControlFlow::Continue(())
                    }
                    Ok(None) => ControlFlow::Continue(()),
                    Err(error) => {
                        self.error = Some(error);
                        ControlFlow::Break(())
                    }
                }
            }
            _ => ControlFlow::Continue(()),
        }
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if self.error.is_some() {
            return ControlFlow::Break(());
        }
        match rewrite_expr(expr, self.context) {
            Ok(Some(rewritten)) => *expr = rewritten,
            Ok(None) => {}
            Err(error) => self.error = Some(error),
        }
        ControlFlow::Continue(())
    }
}

/// Rewrite one expression, for callers that need the rewritten form before the
/// statement-level pass runs (the `TIMESTAMP_TZ` hidden-offset plumbing does).
pub fn rewrite_expression(expr: &Expr, context: &DtContext) -> Option<Expr> {
    rewrite_expr(expr, context).ok().flatten()
}

/// The instant and offset of a `TIMESTAMP_TZ`-producing date/time call, whether
/// it is still written as Snowflake SQL or already rewritten.
///
/// The `INSERT`/`UPDATE` rewrites run before the statement-level pass, so they
/// see the Snowflake names; they hand the expression here to get the same
/// two-column decomposition.
pub fn tz_parts_from_snowflake(expr: &Expr, context: &DtContext) -> Option<(Expr, Expr)> {
    if let Some(parts) = tz_parts(expr) {
        return Some(parts);
    }
    let rewritten = rewrite_expression(expr, context)?;
    tz_parts(&rewritten)
}

fn rewrite_expr(expr: &Expr, context: &DtContext) -> Result<Option<Expr>, EmulatorError> {
    match expr {
        Expr::Extract {
            field, expr: inner, ..
        } => extract_call(&field.to_string(), inner, context),
        Expr::Cast {
            kind:
                kind @ (CastKind::Cast | CastKind::DoubleColon | CastKind::TryCast | CastKind::SafeCast),
            expr: inner,
            data_type,
            ..
        } => cast_call(inner, data_type, kind, context),
        Expr::TypedString(typed) => Ok(time_literal(typed, context)),
        Expr::Function(function) => rewrite_function(function, context),
        _ => Ok(None),
    }
}

/// `EXTRACT(part FROM x)` / `DATE_PART(part FROM x)`.
fn extract_call(
    part: &str,
    inner: &Expr,
    context: &DtContext,
) -> Result<Option<Expr>, EmulatorError> {
    let Some(part) = Part::parse(part) else {
        return Err(EmulatorError::Unsupported(format!(
            "unknown date part '{part}'"
        )));
    };
    let mut args = vec![string_literal(&part_name(part)), inner.clone()];
    args.extend(context.session_args());
    Ok(Some(function_expr(DtFunction::Extract, args)))
}

/// `TIME '…'` is read by the TIME conversion, not by Arrow's cast.
///
/// Arrow's own parser disagrees with live on four shapes the conversion already
/// answers: `'12:00:60'` (a leap second, which live refuses), `'120000'` (an epoch
/// value, which Arrow reads as a fraction), `' 12:00:00 '` (trimmed) and
/// `'0:0:0'` (one-digit fields). A typed `DATE` is left to the planner: its
/// failures are mapped to Snowflake's `100040` and its accepted spellings already
/// agree.
fn time_literal(typed: &TypedString, context: &DtContext) -> Option<Expr> {
    let SqlDataType::Time(precision, _) = typed.data_type else {
        return None;
    };
    let Value::SingleQuotedString(text) = &typed.value.value else {
        return None;
    };
    let mut args = vec![string_literal(text)];
    if let Some(precision) = precision {
        args.push(integer_literal(i64::try_from(precision).ok()?));
    }
    args.extend(context.session_args());
    Some(function_expr(DtFunction::ToTime, args))
}

/// `CAST(x AS DATE/TIME/TIMESTAMP_NTZ/…)` and their `TRY_CAST` spellings.
///
/// `TIMESTAMP_TZ` is deliberately reached here only for `TRY_CAST`: the strict
/// cast is already decomposed by `tz_rewrite` from the written literal, while a
/// tolerant cast needs the `sf_dt_try_to_timestamp_tz` call whose instant and
/// offset `tz_parts` can read back.
fn cast_call(
    inner: &Expr,
    data_type: &SqlDataType,
    kind: &CastKind,
    context: &DtContext,
) -> Result<Option<Expr>, EmulatorError> {
    let try_cast = matches!(kind, CastKind::TryCast | CastKind::SafeCast);
    let timestamp = |strict: DtFunction, lenient: DtFunction| {
        if try_cast { lenient } else { strict }
    };
    let (function, precision, label) = match data_type {
        // A strict DATE cast is left to the existing text/variant/offset
        // paths; a tolerant cast still needs the date reader.
        SqlDataType::Date if try_cast => (DtFunction::ToDate, None, None),
        SqlDataType::TimestampNtz(precision) => (
            timestamp(DtFunction::ToTimestampNtz, DtFunction::TryToTimestampNtz),
            *precision,
            Some("TIMESTAMP_NTZ"),
        ),
        // `DATETIME` is documented as a synonym of TIMESTAMP_NTZ.
        SqlDataType::Datetime(precision) => (
            timestamp(DtFunction::ToTimestampNtz, DtFunction::TryToTimestampNtz),
            *precision,
            Some("DATETIME"),
        ),
        // `TIMESTAMP` follows `TIMESTAMP_TYPE_MAPPING`; the typed spellings pick
        // their own family.
        SqlDataType::Timestamp(precision, timezone) => {
            let mapped = match (timezone, context.timestamp_type_mapping) {
                (
                    datafusion::sql::sqlparser::ast::TimezoneInfo::WithTimeZone
                    | datafusion::sql::sqlparser::ast::TimezoneInfo::Tz,
                    _,
                ) => (DtFunction::ToTimestampTz, DtFunction::TryToTimestampTz),
                (_, crate::model::types::TimestampTypeMapping::Ntz) => {
                    (DtFunction::ToTimestampNtz, DtFunction::TryToTimestampNtz)
                }
                (_, crate::model::types::TimestampTypeMapping::Ltz) => {
                    (DtFunction::ToTimestampLtz, DtFunction::TryToTimestampLtz)
                }
                (_, crate::model::types::TimestampTypeMapping::Tz) => {
                    (DtFunction::ToTimestampTz, DtFunction::TryToTimestampTz)
                }
            };
            (timestamp(mapped.0, mapped.1), *precision, Some("TIMESTAMP"))
        }
        // `TIME`/`TIME(p)` has no DataFusion equivalent either.
        SqlDataType::Time(precision, datafusion::sql::sqlparser::ast::TimezoneInfo::None) => (
            timestamp(DtFunction::ToTime, DtFunction::TryToTime),
            *precision,
            Some("TIME"),
        ),
        SqlDataType::Custom(name, arguments) => {
            let canonical = name.to_string().to_uppercase();
            let precision = arguments.first().and_then(|value| value.parse().ok());
            let function = match canonical.as_str() {
                "TIMESTAMP_LTZ" => {
                    crate::model::types::parse_temporal_precision(precision, "TIMESTAMP_LTZ")?;
                    timestamp(DtFunction::ToTimestampLtz, DtFunction::TryToTimestampLtz)
                }
                "TIMESTAMP_NTZ" => {
                    crate::model::types::parse_temporal_precision(precision, "TIMESTAMP_NTZ")?;
                    timestamp(DtFunction::ToTimestampNtz, DtFunction::TryToTimestampNtz)
                }
                "TIMESTAMP_TZ" => {
                    crate::model::types::parse_temporal_precision(precision, "TIMESTAMP_TZ")?;
                    if try_cast {
                        timestamp(DtFunction::ToTimestampTz, DtFunction::TryToTimestampTz)
                    } else {
                        return Ok(None);
                    }
                }
                _ => return Ok(None),
            };
            // Keep the existing custom-type call shape (no precision argument
            // passed through) while still rejecting an out-of-range parameter.
            (function, None, None)
        }
        _ => return Ok(None),
    };
    if let Some(label) = label {
        crate::model::types::parse_temporal_precision(precision, label)?;
    }
    let mut args = vec![inner.clone()];
    // A cast to a precision also narrows the value, not just its rendering: the
    // precision rides along as a numeric second argument (the conversions take a
    // zone or a format there, which is always text).
    if let Some(precision) = precision {
        args.push(Expr::Value(
            Value::Number(precision.to_string(), false).into(),
        ));
    }
    args.extend(context.session_args());
    Ok(Some(function_expr(function, args)))
}

/// The `TIMESTAMP_TZ` conversion a `CAST`/`TRY_CAST(... AS TIMESTAMP_TZ)`
/// becomes while the timezone layer still needs its instant/offset parts.
pub(crate) fn timestamp_tz_call(inner: Expr, context: &DtContext, try_cast: bool) -> Expr {
    let function = if try_cast {
        DtFunction::TryToTimestampTz
    } else {
        DtFunction::ToTimestampTz
    };
    let mut args = vec![inner, Expr::Value(Value::Null.into())];
    args.extend(context.session_args());
    function_expr(function, args)
}

fn rewrite_function(
    function: &Function,
    context: &DtContext,
) -> Result<Option<Expr>, EmulatorError> {
    let name = function.name.to_string().to_ascii_uppercase();
    // `sf_tz_*` calls are produced by the timezone layer and already carry
    // their offsets; never re-enter them.
    if name.starts_with("SF_") {
        return Ok(None);
    }
    let Some(args) = plain_args(function) else {
        return Ok(None);
    };
    // A part that Snowflake knows but this function does not take is an error,
    // not a silently unrewritten call: `DATEADD(dayofweek, …)` would otherwise
    // surface as "Invalid function 'dateadd'".
    validate_part(&name, &args)?;
    let converted: Option<Expr> = (|| {
        Some(match name.as_str() {
            "DATEADD" | "TIMEADD" | "TIMESTAMPADD" => date_add(&args, context)?,
            "DATEDIFF" | "TIMEDIFF" | "TIMESTAMPDIFF" => date_diff(&args, context)?,
            "DATE_PART" => extract_two_arg(&args, context)?,
            "DATE_TRUNC" => date_trunc(&args, context)?,
            "ADD_MONTHS" => add_months(&args, context)?,
            "MONTHS_BETWEEN" => months_between(&args, context)?,
            "LAST_DAY" => last_day(&args, context)?,
            "NEXT_DAY" => adjacent_day(DtFunction::NextDay, &args, context)?,
            "PREVIOUS_DAY" => adjacent_day(DtFunction::PreviousDay, &args, context)?,
            "DAYNAME" => simple(DtFunction::DayName, &args, context)?,
            "MONTHNAME" => simple(DtFunction::MonthName, &args, context)?,
            "TIME_SLICE" => time_slice(&args, context)?,
            "YEAR" => named_part(&args, Part::Year, context)?,
            "YEAROFWEEK" => named_part(&args, Part::YearOfWeek, context)?,
            "YEAROFWEEKISO" => named_part(&args, Part::YearOfWeekIso, context)?,
            "MONTH" => named_part(&args, Part::Month, context)?,
            "DAY" | "DAYOFMONTH" => named_part(&args, Part::Day, context)?,
            "DAYOFWEEK" => named_part(&args, Part::DayOfWeek, context)?,
            "DAYOFWEEKISO" => named_part(&args, Part::DayOfWeekIso, context)?,
            "DAYOFYEAR" => named_part(&args, Part::DayOfYear, context)?,
            "WEEK" | "WEEKOFYEAR" => named_part(&args, Part::Week, context)?,
            "WEEKISO" => named_part(&args, Part::WeekIso, context)?,
            "QUARTER" => named_part(&args, Part::Quarter, context)?,
            "HOUR" => named_part(&args, Part::Hour, context)?,
            "MINUTE" => named_part(&args, Part::Minute, context)?,
            "SECOND" => named_part(&args, Part::Second, context)?,
            "TO_DATE" | "DATE" => to_date(DtFunction::ToDate, &args, context)?,
            "TRY_TO_DATE" => to_date(DtFunction::TryToDate, &args, context)?,
            "TO_TIME" | "TIME" => to_time(DtFunction::ToTime, &args, context)?,
            "TRY_TO_TIME" => to_time(DtFunction::TryToTime, &args, context)?,
            "TO_TIMESTAMP" | "TRY_TO_TIMESTAMP" => {
                let try_ = name.starts_with("TRY_");
                let function = match (context.timestamp_type_mapping, try_) {
                    (TimestampTypeMapping::Ntz, false) => DtFunction::ToTimestampNtz,
                    (TimestampTypeMapping::Ltz, false) => DtFunction::ToTimestampLtz,
                    (TimestampTypeMapping::Tz, false) => DtFunction::ToTimestampTz,
                    (TimestampTypeMapping::Ntz, true) => DtFunction::TryToTimestampNtz,
                    (TimestampTypeMapping::Ltz, true) => DtFunction::TryToTimestampLtz,
                    (TimestampTypeMapping::Tz, true) => DtFunction::TryToTimestampTz,
                };
                to_timestamp(function, &args, context)?
            }
            "TO_TIMESTAMP_NTZ" => to_timestamp(DtFunction::ToTimestampNtz, &args, context)?,
            "TRY_TO_TIMESTAMP_NTZ" => to_timestamp(DtFunction::TryToTimestampNtz, &args, context)?,
            "TO_TIMESTAMP_LTZ" => to_timestamp(DtFunction::ToTimestampLtz, &args, context)?,
            "TRY_TO_TIMESTAMP_LTZ" => to_timestamp(DtFunction::TryToTimestampLtz, &args, context)?,
            "TO_TIMESTAMP_TZ" => to_timestamp(DtFunction::ToTimestampTz, &args, context)?,
            "TRY_TO_TIMESTAMP_TZ" => to_timestamp(DtFunction::TryToTimestampTz, &args, context)?,
            "TIMESTAMP_FROM_PARTS" => timestamp_from_parts(None, &args, context)?,
            "TIMESTAMP_NTZ_FROM_PARTS" => {
                timestamp_from_parts(Some(DtFunction::TimestampFromPartsNtz), &args, context)?
            }
            "TIMESTAMP_LTZ_FROM_PARTS" => {
                timestamp_from_parts(Some(DtFunction::TimestampFromPartsLtz), &args, context)?
            }
            "TIMESTAMP_TZ_FROM_PARTS" => {
                timestamp_from_parts(Some(DtFunction::TimestampFromPartsTz), &args, context)?
            }
            "DATE_FROM_PARTS" | "DATEFROMPARTS" => {
                simple(DtFunction::DateFromParts, &args, context)?
            }
            "TIME_FROM_PARTS" | "TIMEFROMPARTS" => {
                simple(DtFunction::TimeFromParts, &args, context)?
            }
            "CONVERT_TIMEZONE" => convert_timezone(&args, context)?,
            "CURRENT_TIMESTAMP" | "LOCALTIMESTAMP" | "GETDATE" | "SYSTIMESTAMP" => {
                now(DtFunction::NowLtz, &args, context)?
            }
            "SYSDATE" => now(DtFunction::NowNtz, &args, context)?,
            "TRUNC" | "TRUNCATE" => trunc(&args, context)?,
            _ => return None,
        })
    })();
    Ok(converted)
}

/// Reject a recognised part used with a function that does not accept it.
fn validate_part(name: &str, args: &[Expr]) -> Result<(), EmulatorError> {
    let use_ = match name {
        "DATEADD" | "TIMEADD" | "TIMESTAMPADD" => PartUse::DateAdd,
        "DATEDIFF" | "TIMEDIFF" | "TIMESTAMPDIFF" => PartUse::DateDiff,
        "DATE_PART" => PartUse::DatePart,
        "DATE_TRUNC" => PartUse::DateTrunc,
        "LAST_DAY" => PartUse::LastDay,
        // `TRUNC(value, part)` keeps the part second.
        "TRUNC" | "TRUNCATE" => PartUse::DateTrunc,
        _ => return Ok(()),
    };
    // `TRUNC(value, part)` and `LAST_DAY(value[, part])` carry the part second.
    let argument = if matches!(name, "TRUNC" | "TRUNCATE" | "LAST_DAY") {
        args.get(1)
    } else {
        args.first()
    };
    let Some(argument) = argument else {
        return Ok(());
    };
    let Some(part) = part_argument(argument) else {
        // A NULL part is answered with NULL rather than rejected; the rewrite
        // passes it through and [`part_expression`] carries it into the call.
        return Ok(());
    };
    if part_allowed(use_, part) {
        return Ok(());
    }
    Err(EmulatorError::Unsupported(format!(
        "{} does not support the '{}' date part",
        use_.name(),
        part_name(part)
    )))
}

fn part_name(part: Part) -> String {
    let name = match part {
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
    };
    name.to_string()
}

/// Read a part argument, which Snowflake accepts quoted (`'day'`) or bare
/// (`day`).
fn part_argument(expr: &Expr) -> Option<Part> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) => Part::parse(text),
            Value::DoubleQuotedString(text) => Part::parse(text),
            _ => None,
        },
        Expr::Identifier(ident) => Part::parse(&ident.value),
        Expr::CompoundIdentifier(parts) => parts.last().and_then(|ident| Part::parse(&ident.value)),
        _ => None,
    }
}

fn checked_part(expr: &Expr, use_: PartUse) -> Option<Part> {
    let part = part_argument(expr)?;
    if !part_allowed(use_, part) {
        return None;
    }
    Some(part)
}

fn is_null_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Value(value) if matches!(value.value, Value::Null))
}

/// The argument a rewritten call carries in its part position.
///
/// A recognised part becomes its canonical name; a NULL part is passed through as
/// it is, because live answers NULL rather than a compile error
/// (`DATEADD(NULL, 1, d)`, `DATE_TRUNC(NULL, d)` and `LAST_DAY(d, NULL)` are all
/// NULL). Leaving the call unrewritten would surface the internal function name.
fn part_expression(expr: &Expr, use_: Option<PartUse>) -> Option<Expr> {
    if is_null_literal(expr) {
        return Some(expr.clone());
    }
    let part = part_argument(expr)?;
    if let Some(use_) = use_
        && !part_allowed(use_, part)
    {
        return None;
    }
    Some(string_literal(&part_name(part)))
}

fn date_add(args: &[Expr], context: &DtContext) -> Option<Expr> {
    let part = part_expression(args.first()?, Some(PartUse::DateAdd))?;
    // A sub-day part promotes a DATE result to TIMESTAMP_NTZ, which the plain
    // `DATEADD` return type cannot express from argument types alone. A NULL part
    // answers NULL from either variant.
    let function = match checked_part(args.first()?, PartUse::DateAdd) {
        Some(part) if part.is_time_part() => DtFunction::DateAddSubDay,
        _ => DtFunction::DateAdd,
    };
    let mut call = vec![part, args.get(1)?.clone(), args.get(2)?.clone()];
    call.extend(context.session_args());
    Some(function_expr(function, call))
}

fn date_diff(args: &[Expr], context: &DtContext) -> Option<Expr> {
    let part = part_expression(args.first()?, Some(PartUse::DateDiff))?;
    let mut call = vec![part, args.get(1)?.clone(), args.get(2)?.clone()];
    call.extend(context.session_args());
    Some(function_expr(DtFunction::DateDiff, call))
}

/// `DATE_PART(part, x)` — the `FROM` form is `Expr::Extract`, handled above.
fn extract_two_arg(args: &[Expr], context: &DtContext) -> Option<Expr> {
    let part = part_expression(args.first()?, Some(PartUse::DatePart))?;
    let mut call = vec![part, args.get(1)?.clone()];
    call.extend(context.session_args());
    Some(function_expr(DtFunction::Extract, call))
}

fn named_part(args: &[Expr], part: Part, context: &DtContext) -> Option<Expr> {
    let mut call = vec![string_literal(&part_name(part)), args.first()?.clone()];
    call.extend(context.session_args());
    Some(function_expr(DtFunction::Extract, call))
}

fn date_trunc(args: &[Expr], context: &DtContext) -> Option<Expr> {
    let part = part_expression(args.first()?, Some(PartUse::DateTrunc))?;
    let mut call = vec![part, args.get(1)?.clone()];
    call.extend(context.session_args());
    Some(function_expr(DtFunction::DateTrunc, call))
}

/// `TRUNC(value, part)` — the date/time overload, argument-reversed relative to
/// `DATE_TRUNC`. A numeric second argument leaves the call to DataFusion.
fn trunc(args: &[Expr], context: &DtContext) -> Option<Expr> {
    let part = part_expression(args.get(1)?, Some(PartUse::DateTrunc))?;
    let mut call = vec![part, args.first()?.clone()];
    call.extend(context.session_args());
    Some(function_expr(DtFunction::DateTrunc, call))
}

fn add_months(args: &[Expr], context: &DtContext) -> Option<Expr> {
    let mut call = vec![args.first()?.clone(), args.get(1)?.clone()];
    call.extend(context.session_args());
    Some(function_expr(DtFunction::AddMonths, call))
}

fn months_between(args: &[Expr], context: &DtContext) -> Option<Expr> {
    let mut call = vec![args.first()?.clone(), args.get(1)?.clone()];
    call.extend(context.session_args());
    Some(function_expr(DtFunction::MonthsBetween, call))
}

fn last_day(args: &[Expr], context: &DtContext) -> Option<Expr> {
    let mut call = vec![args.first()?.clone()];
    match args.get(1) {
        Some(expr) => call.push(part_expression(expr, Some(PartUse::LastDay))?),
        // The default is the rewriter's, not the UDF's: `LAST_DAY(x)` and
        // `LAST_DAY(x, NULL)` differ in the answer (the month's last day against
        // NULL), and only the call's text still tells them apart.
        None => call.push(string_literal(&part_name(Part::Month))),
    }
    call.extend(context.session_args());
    Some(function_expr(DtFunction::LastDay, call))
}

fn adjacent_day(function: DtFunction, args: &[Expr], context: &DtContext) -> Option<Expr> {
    let mut call = vec![args.first()?.clone(), args.get(1)?.clone()];
    call.extend(context.session_args());
    Some(function_expr(function, call))
}

fn simple(function: DtFunction, args: &[Expr], context: &DtContext) -> Option<Expr> {
    let mut call = args.to_vec();
    call.extend(context.session_args());
    Some(function_expr(function, call))
}

fn time_slice(args: &[Expr], context: &DtContext) -> Option<Expr> {
    let length = args.get(1)?.clone();
    let part = part_expression(args.get(2)?, None)?;
    let start_or_end = match args.get(3) {
        Some(expr) => expr.clone(),
        None => string_literal("START"),
    };
    let mut call = vec![args.first()?.clone(), length, part, start_or_end];
    call.extend(context.session_args());
    Some(function_expr(DtFunction::TimeSlice, call))
}

fn to_date(function: DtFunction, args: &[Expr], context: &DtContext) -> Option<Expr> {
    let mut call = vec![
        args.first()?.clone(),
        args.get(1).cloned().unwrap_or_else(null_value),
    ];
    call.extend(context.session_args());
    Some(function_expr(function, call))
}

fn to_time(function: DtFunction, args: &[Expr], context: &DtContext) -> Option<Expr> {
    let mut call = vec![
        args.first()?.clone(),
        args.get(1).cloned().unwrap_or_else(null_value),
    ];
    call.extend(context.session_args());
    Some(function_expr(function, call))
}

fn null_value() -> Expr {
    Expr::Value(Value::Null.into())
}

fn to_timestamp(function: DtFunction, args: &[Expr], context: &DtContext) -> Option<Expr> {
    // The second argument of a `TIMESTAMP_TZ` conversion is either a time zone
    // or a format; the UDF decides at run time (an IANA name parses as a zone,
    // anything else is treated as a format).
    let mut call = vec![
        args.first()?.clone(),
        args.get(1).cloned().unwrap_or_else(null_value),
    ];
    call.extend(context.session_args());
    Some(function_expr(function, call))
}

fn timestamp_from_parts(
    explicit: Option<DtFunction>,
    args: &[Expr],
    context: &DtContext,
) -> Option<Expr> {
    let function = match explicit {
        Some(function) => function,
        None => match context.timestamp_type_mapping {
            TimestampTypeMapping::Ntz => DtFunction::TimestampFromPartsNtz,
            TimestampTypeMapping::Ltz => DtFunction::TimestampFromPartsLtz,
            TimestampTypeMapping::Tz => DtFunction::TimestampFromPartsTz,
        },
    };
    let mut call = args.to_vec();
    call.extend(context.session_args());
    Some(function_expr(function, call))
}

fn now(function: DtFunction, args: &[Expr], context: &DtContext) -> Option<Expr> {
    // The documented optional argument is fractional-second precision, which
    // the wire type already carries as TIME(9)/TIMESTAMP(9); it is accepted and
    // ignored rather than rejected.
    if args.len() > 1 {
        return None;
    }
    let mut call = Vec::new();
    call.extend(context.session_args());
    Some(function_expr(function, call))
}

/// `CONVERT_TIMEZONE`.
///
/// The 3-argument form returns TIMESTAMP_NTZ and is a plain UDF. The 2-argument
/// form returns TIMESTAMP_TZ, whose offset lives in a hidden column, so it is
/// left for [`super::tz_rewrite`] — but only when it is not a bare UDF call;
/// this rewrite returns `None` in that case and `tz_rewrite` recognises the
/// original function.
fn convert_timezone(args: &[Expr], context: &DtContext) -> Option<Expr> {
    if args.len() >= 3 {
        let mut call = vec![args[0].clone(), args[1].clone(), args[2].clone()];
        call.extend(context.session_args());
        return Some(function_expr(DtFunction::ConvertTimezoneNtz, call));
    }
    // Two arguments: the result is TIMESTAMP_TZ, so the instant goes through
    // the UDF and the display offset is appended by `append_tz_offsets`.
    let mut call = vec![args[1].clone(), args[0].clone()];
    call.extend(context.session_args());
    Some(function_expr(DtFunction::TzConvertInstant, call))
}

/// `TIMESTAMP_TZ` results carry their offset in a hidden column (the same
/// convention [`super::tz_rewrite`] uses). A projection holding a TZ-producing
/// date/time call therefore becomes two columns: the instant it already
/// computes, plus `__sf_offset_#<index>`.
fn append_tz_offsets(body: &mut SetExpr) {
    let SetExpr::Select(select) = body else {
        if let SetExpr::SetOperation { left, right, .. } = body {
            append_tz_offsets(left);
            append_tz_offsets(right);
        }
        return;
    };
    let mut additions = Vec::new();
    for (index, item) in select.projection.iter().enumerate() {
        let expr = match item {
            SelectItem::UnnamedExpr(expr) => expr,
            SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => continue,
        };
        let Some((_, offset)) = tz_parts(expr) else {
            continue;
        };
        // Idempotent: the `INSERT`/`UPDATE` paths rewrite the same statement
        // twice, and appending the same offset twice would change the column
        // count of an `INSERT … SELECT`.
        let already = select.projection.iter().any(|item| match item {
            SelectItem::ExprWithAlias { expr, alias } => {
                alias.value.starts_with(HIDDEN_OFFSET_PREFIX) && *expr == offset
            }
            _ => false,
        });
        if already {
            continue;
        }
        additions.push((format!("{HIDDEN_OFFSET_PREFIX}#{index}"), offset));
    }
    if additions.is_empty() {
        return;
    }
    // `DISTINCT` has to become a grouping query: the hidden offset is an
    // aggregate once the projection is grouped.
    let distinct = matches!(
        select.distinct,
        Some(datafusion::sql::sqlparser::ast::Distinct::Distinct)
    );
    let mut grouped = false;
    if distinct {
        grouped = convert_distinct_to_group_by(select);
    }
    let already_grouped = matches!(
        select.distinct,
        Some(datafusion::sql::sqlparser::ast::Distinct::Distinct)
            | Some(datafusion::sql::sqlparser::ast::Distinct::On(_))
    ) || !matches!(
        &select.group_by,
        GroupByExpr::Expressions(expressions, _) if expressions.is_empty()
    );
    for (alias, offset) in additions {
        let offset = if grouped || already_grouped {
            aggregate_expr("MIN", offset)
        } else {
            offset
        };
        select.projection.push(SelectItem::ExprWithAlias {
            expr: offset,
            alias: Ident::with_quote('"', alias),
        });
    }
}

/// `DISTINCT` → `GROUP BY` over the projection, the same trade
/// [`super::tz_rewrite`] makes when it needs a per-group offset.
fn convert_distinct_to_group_by(select: &mut datafusion::sql::sqlparser::ast::Select) -> bool {
    let Some(expressions) = select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(expr) => Some(expr.clone()),
            SelectItem::ExprWithAlias { expr, .. } => Some(expr.clone()),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    select.group_by = GroupByExpr::Expressions(expressions, Vec::new());
    select.distinct = None;
    true
}

/// The instant and offset expressions of a `TIMESTAMP_TZ`-producing date/time
/// call.
///
/// This is the single recogniser for both this module's own projections and the
/// `INSERT`/`UPDATE` hidden-offset plumbing in [`super::tz_rewrite`]. The call
/// itself is the instant; the offset is recovered from the same arguments by
/// [`DtFunction::TzOffset`], which reads a written offset from a string value
/// and otherwise takes the requested zone's offset (or the session's).
pub fn tz_parts(expr: &Expr) -> Option<(Expr, Expr)> {
    let Expr::Function(function) = strip_alias(expr) else {
        return None;
    };
    let name = function.name.to_string().to_ascii_lowercase();
    let args = plain_args(function)?;
    let payload = args.len().saturating_sub(SESSION_ARGS);
    // The offset is read from the *source* expression, not from the instant: a
    // `TO_TIMESTAMP_TZ` string keeps the offset it was written with, and the
    // conversion has already produced the instant by the time this runs. The
    // fourth payload argument tells the offset UDF when the value came from
    // `CONVERT_TIMEZONE`, whose string input is read as TIMESTAMP_NTZ instead.
    let (source, zone, read_text_as_ntz) = match name.as_str() {
        // `CONVERT_TIMEZONE(target_tz, value)` → the target zone, which the
        // offset UDF validates (its second argument is always a zone).
        "sf_dt_tz_convert" => (
            args.first()?.clone(),
            (payload >= 2).then(|| args.get(1)).flatten().cloned(),
            true,
        ),
        // `TO_TIMESTAMP_TZ(value[, zone | format])`: a literal that is not a
        // zone is a format, so the offset is read from the value with that
        // format instead of the AUTO parser.
        "sf_dt_to_timestamp_tz" | "sf_dt_try_to_timestamp_tz" => {
            let second = (payload >= 2).then(|| args.get(1)).flatten().cloned();
            let zone = second.clone().and_then(zone_literal);
            let format = if zone.is_some() { None } else { second };
            let mut offset_args = vec![
                args.first()?.clone(),
                zone.unwrap_or_else(|| Expr::Value(Value::Null.into())),
            ];
            offset_args.push(format.unwrap_or_else(|| Expr::Value(Value::Null.into())));
            offset_args.push(Expr::Value(Value::Boolean(false).into()));
            offset_args.extend(args.iter().skip(payload).cloned());
            return Some((
                Expr::Function(function.clone()),
                function_expr(DtFunction::TzOffset, offset_args),
            ));
        }
        // `TIMESTAMP_TZ_FROM_PARTS(y, m, d, h, mi, s[, ns][, zone])` has no
        // single source value: the instant it computes is the source, and the
        // last argument is the zone in the 8-argument form, or is either the
        // nanoseconds or the zone in the 7-argument form. Passing a numeric
        // argument here is harmless — the offset UDF only reads text.
        "sf_dt_timestamp_tz_from_parts" => (
            Expr::Function(function.clone()),
            match payload {
                8 => args.get(7).cloned(),
                // The 7th argument is either the nanoseconds or the zone; a
                // literal is checked here so a number never reads as a zone.
                7 => args.get(6).cloned().and_then(zone_literal),
                _ => None,
            },
            false,
        ),
        _ => return None,
    };
    let mut offset_args = vec![
        source,
        zone.unwrap_or_else(|| Expr::Value(Value::Null.into())),
        Expr::Value(Value::Null.into()),
        Expr::Value(Value::Boolean(read_text_as_ntz).into()),
    ];
    // The session arguments the instant call already carries ride along.
    offset_args.extend(args.iter().skip(payload).cloned());
    Some((
        Expr::Function(function.clone()),
        function_expr(DtFunction::TzOffset, offset_args),
    ))
}

/// Pass through a zone argument that can be one.
///
/// A string literal is checked against the zone database here, because the
/// same position can hold a format (`TO_TIMESTAMP_TZ(x, '<format>')`); a
/// non-literal is left for the UDF to resolve.
fn zone_literal(expr: Expr) -> Option<Expr> {
    let text = match &expr {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) => text.clone(),
            Value::Null => return None,
            _ => return Some(expr),
        },
        _ => return Some(expr),
    };
    text.trim().parse::<chrono_tz::Tz>().ok().map(|_| expr)
}

fn strip_alias(expr: &Expr) -> &Expr {
    match expr {
        Expr::Nested(inner) => strip_alias(inner),
        _ => expr,
    }
}

fn aggregate_expr(name: &str, expr: Expr) -> Expr {
    let mut function = match function_expr(DtFunction::Extract, vec![expr]) {
        Expr::Function(function) => function,
        other => return other,
    };
    function.name = datafusion::sql::sqlparser::ast::ObjectName::from(vec![Ident::new(name)]);
    Expr::Function(function)
}

fn plain_args(function: &Function) -> Option<Vec<Expr>> {
    // A bare `CURRENT_TIMESTAMP`/`LOCALTIMESTAMP` is a call with no argument list
    // at all, not a call with none; the names here are niladic apart from the
    // ones whose arguments are validated below.
    let FunctionArguments::List(list) = &function.args else {
        return match function.args {
            FunctionArguments::None => Some(Vec::new()),
            _ => None,
        };
    };
    if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
        return None;
    }
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr.clone()),
            _ => None,
        })
        .collect()
}

/// `DtFunction`-typed convenience over [`ast_helpers::function_expr`]; the
/// construction itself lives in one place.
fn function_expr(function: DtFunction, args: Vec<Expr>) -> Expr {
    ast_helpers::function_expr(function.name(), args)
}

/// The components a written interval literal stands for, in live's units.
#[derive(Default)]
pub(crate) struct IntervalParts {
    pub(crate) months: i64,
    pub(crate) days: i64,
    /// Seconds carry a fraction: a range literal's last field keeps it
    /// (`INTERVAL '1 02:03:04.5' DAY TO SECOND` is half a second past 04).
    pub(crate) seconds: f64,
    /// The leading-field form (`INTERVAL '1' DAY`) answers a TIMESTAMP_NTZ for a
    /// DATE operand even when the amount is a whole day, which the multi-unit
    /// form does not.
    pub(crate) promote: bool,
}

/// A literal that names no interval at all. Live's parser rejects the statement,
/// so the code is the syntax error's rather than an interval-specific one.
fn interval_value_refusal() -> EmulatorError {
    EmulatorError::Compile {
        code: "002132",
        sql_state: "42601",
        message: "interval literal is not supported in this form.".to_string(),
    }
}

/// `EXTRACT`-family typing refuses an interval argument where it rejects text.
fn extract_refusal() -> EmulatorError {
    EmulatorError::Compile {
        code: "002016",
        sql_state: "22000",
        message: "Function EXTRACT does not support INTERVAL argument type".to_string(),
    }
}

/// Any other operator position: live resolves no overload, and names it.
fn operator_refusal(op: &BinaryOperator, left: &Expr, right: &Expr) -> EmulatorError {
    let other = if matches!(left, Expr::Interval(_)) {
        right
    } else {
        left
    };
    EmulatorError::InvalidArgumentTypes {
        function: op.to_string(),
        types: format!("(INTERVAL, {})", operand_label(other)),
    }
}

/// Whether a function call hands an interval to something that is not date
/// arithmetic. Live names the function it could not resolve, or `EXTRACT` when
/// the argument is read through it.
fn function_interval_refusal(function: &Function) -> Option<EmulatorError> {
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    let has_interval = list.args.iter().any(|arg| match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => contains_interval(expr),
        _ => false,
    });
    if !has_interval {
        return None;
    }
    let name = function.name.to_string().to_ascii_uppercase();
    // A rewritten internal name is not what the caller wrote, and live answers
    // its own code for those (`TO_VARCHAR(INTERVAL …)` is `001007`); leaving the
    // literal to the value refusal keeps an internal name out of the message.
    if name.starts_with("SF_") {
        return None;
    }
    if EXTRACT_FAMILY.contains(&name.as_str()) {
        return Some(extract_refusal());
    }
    Some(EmulatorError::InvalidArgumentTypes {
        function: name,
        types: "(INTERVAL, …)".to_string(),
    })
}

/// The functions live evaluates through `EXTRACT`, which report an interval
/// argument under that name.
const EXTRACT_FAMILY: &[&str] = &[
    "DATE_PART",
    "YEAR",
    "YEAROFWEEK",
    "YEAROFWEEKISO",
    "MONTH",
    "DAY",
    "DAYOFMONTH",
    "DAYOFWEEK",
    "DAYOFWEEKISO",
    "DAYOFYEAR",
    "WEEK",
    "WEEKOFYEAR",
    "WEEKISO",
    "QUARTER",
    "HOUR",
    "MINUTE",
    "SECOND",
];

fn contains_interval(expr: &Expr) -> bool {
    match expr {
        Expr::Interval(_) => true,
        Expr::Nested(inner) => contains_interval(inner),
        _ => false,
    }
}

/// The `out of representable range` refusal live answers for an amount that
/// cannot be scaled into its field.
fn out_of_range(amount: f64) -> EmulatorError {
    EmulatorError::NumberOutOfRange(format!(
        "type FIXED[SB4](9,0){{not null}}, value {amount:e}"
    ))
}

/// The syntax error a literal this layer cannot read stands for. Live's parser
/// rejects the statement (`'1 day 2 hours'` and `'1 day,'` are both errors), so
/// executing it as if it meant something would be the wrong answer.
fn unreadable_literal() -> EmulatorError {
    EmulatorError::Sql("Syntax error: invalid interval literal".to_string())
}

fn checked_scale(amount: i64, factor: i64) -> Result<i64, EmulatorError> {
    amount
        .checked_mul(factor)
        .ok_or_else(|| out_of_range(amount as f64))
}

/// `x ± INTERVAL '<literal>'` as the calls live's arithmetic answers with.
///
/// The components apply in one order whatever order the literal wrote them in:
/// months (clamped, which is `ADD_MONTHS` and not `DATEADD(month, …)`), then whole
/// days, then the sub-day seconds. A sub-day component promotes a DATE to a
/// TIMESTAMP_NTZ, which is `DATEADD`'s own rule, so the composition needs no type
/// check of its own.
fn interval_arithmetic(
    left: &Expr,
    op: &BinaryOperator,
    interval: &Interval,
) -> Result<Option<Expr>, EmulatorError> {
    let parts = interval_shift(interval, matches!(op, BinaryOperator::Minus))?;
    let mut value = left.clone();
    if parts.months != 0 {
        value = num_udf::call_expr("ADD_MONTHS", vec![value, integer_literal(parts.months)]);
    }
    if parts.days != 0 {
        value = num_udf::call_expr(
            "DATEADD",
            vec![string_literal("day"), integer_literal(parts.days), value],
        );
    }
    if parts.seconds != 0.0 {
        value = num_udf::call_expr(
            "DATEADD",
            vec![
                string_literal("second"),
                number_literal(parts.seconds),
                value,
            ],
        );
    }
    if parts.promote {
        value = num_udf::call_expr("TO_TIMESTAMP_NTZ", vec![value]);
    }
    Ok(Some(value))
}

/// Parse an interval literal and sign every component for a `+` or `-` operator.
///
/// Both the generic date/time rewrite and the `TIMESTAMP_TZ` rewrite build their
/// calls from this one set of components, so the two paths cannot drift apart on
/// which units a literal carries or how a displacement is bounded.
pub(crate) fn interval_shift(
    interval: &Interval,
    negative: bool,
) -> Result<IntervalParts, EmulatorError> {
    let Some(parts) = parse_interval(interval)? else {
        return Err(unreadable_literal());
    };
    let months = if negative {
        parts
            .months
            .checked_neg()
            .ok_or_else(|| out_of_range(parts.months as f64))?
    } else {
        parts.months
    };
    let days = if negative {
        parts
            .days
            .checked_neg()
            .ok_or_else(|| out_of_range(parts.days as f64))?
    } else {
        parts.days
    };
    let seconds = if negative {
        -parts.seconds
    } else {
        parts.seconds
    };
    // A displacement outside the timestamp storage range has no answer at all,
    // which is `100046 (22003)`; letting it reach `DATEADD` would answer NULL.
    // The month conversion is a bound, not a value: a month is at most 31 days.
    let micros = (months as f64) * 31.0 * 86_400.0 * 1_000_000.0
        + (days as f64) * 86_400.0 * 1_000_000.0
        + seconds * 1_000_000.0;
    if !micros.is_finite() || micros.abs() > i64::MAX as f64 {
        return Err(out_of_range(micros));
    }
    Ok(IntervalParts {
        months,
        days,
        seconds,
        promote: parts.promote,
    })
}

fn parse_interval(interval: &Interval) -> Result<Option<IntervalParts>, EmulatorError> {
    if let Some(leading) = &interval.leading_field {
        if let Some(last) = &interval.last_field {
            let Some(text) = interval_text(interval.value.as_ref()) else {
                return Ok(None);
            };
            return parse_range(&text, leading, last);
        }
        let Some(amount) = interval_amount(interval.value.as_ref())? else {
            return Ok(None);
        };
        let mut parts = IntervalParts::default();
        match leading {
            DateTimeField::Year | DateTimeField::Years => {
                parts.months = checked_scale(amount, 12)?;
            }
            DateTimeField::Month | DateTimeField::Months => parts.months = amount,
            DateTimeField::Day | DateTimeField::Days => {
                parts.days = amount;
                parts.promote = true;
            }
            DateTimeField::Hour | DateTimeField::Hours => {
                parts.seconds = checked_scale(amount, 3_600)? as f64;
                parts.promote = true;
            }
            DateTimeField::Minute | DateTimeField::Minutes => {
                parts.seconds = checked_scale(amount, 60)? as f64;
                parts.promote = true;
            }
            DateTimeField::Second | DateTimeField::Seconds => {
                parts.seconds = amount as f64;
                parts.promote = true;
            }
            _ => return Ok(None),
        }
        return Ok(Some(parts));
    }
    let Some(text) = interval_text(interval.value.as_ref()) else {
        return Ok(None);
    };
    parse_interval_text(&text).map(Some)
}

fn interval_text(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) => Some(text.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// A field's position in `YEAR, MONTH, DAY, HOUR, MINUTE, SECOND`.
fn field_rank(field: &DateTimeField) -> Option<u8> {
    Some(match field {
        DateTimeField::Year | DateTimeField::Years => 0,
        DateTimeField::Month | DateTimeField::Months => 1,
        DateTimeField::Day | DateTimeField::Days => 2,
        DateTimeField::Hour | DateTimeField::Hours => 3,
        DateTimeField::Minute | DateTimeField::Minutes => 4,
        DateTimeField::Second | DateTimeField::Seconds => 5,
        _ => return None,
    })
}

/// `'1-2' YEAR TO MONTH`, `'1 02:03:04.5' DAY TO SECOND`, `'1:2' HOUR TO MINUTE`.
///
/// The date part is separated from the time part by a space, the fields of the
/// date part by `-`, and the fields of the time part by `:`. The last field keeps
/// its fraction, which is why `seconds` is not an integer.
fn parse_range(
    text: &str,
    leading: &DateTimeField,
    last: &DateTimeField,
) -> Result<Option<IntervalParts>, EmulatorError> {
    let (Some(start), Some(end)) = (field_rank(leading), field_rank(last)) else {
        return Ok(None);
    };
    if end <= start {
        return Ok(None);
    }
    let trimmed = text.trim();
    let negative = trimmed.starts_with('-');
    let body = trimmed.trim_start_matches('-').trim();
    let sign = if negative { -1.0 } else { 1.0 };
    let mut parts = IntervalParts::default();
    if start == 0 {
        // YEAR TO MONTH is the only range that starts at YEAR.
        if end != 1 {
            return Ok(None);
        }
        let (years, months) = body.split_once('-').unwrap_or((body, "0"));
        let years = parse_scaled_field(years, sign)?;
        let months = parse_scaled_field(months, sign)?;
        parts.months = checked_scale(years, 12)?;
        parts.months = parts
            .months
            .checked_add(months)
            .ok_or_else(|| out_of_range(months as f64))?;
        return Ok(Some(parts));
    }
    // A DAY-leading range carries the days before the time part.
    let (days, time) = if start == 2 {
        body.split_once(' ').unwrap_or((body, "0"))
    } else {
        ("0", body)
    };
    parts.days = parse_scaled_field(days, sign)?;
    parts.seconds = parse_time_part(time, sign, start, end)?;
    Ok(Some(parts))
}

/// One whole-unit field of a range literal, rounded to its own unit as live does.
fn parse_scaled_field(text: &str, sign: f64) -> Result<i64, EmulatorError> {
    let text = text.trim();
    if text.is_empty() {
        return Ok(0);
    }
    let amount: f64 = text.parse().map_err(|_| unreadable_literal())?;
    let amount = amount * sign;
    if !amount.is_finite() || amount < i64::MIN as f64 || amount > i64::MAX as f64 {
        return Err(out_of_range(amount));
    }
    Ok(amount.round() as i64)
}

/// The `h:m:s` part of a range literal, in seconds, keeping the last field's
/// fraction.
fn parse_time_part(text: &str, sign: f64, start: u8, end: u8) -> Result<f64, EmulatorError> {
    let mut fields = text.trim().split(':');
    let mut seconds = 0.0;
    for rank in start.max(3)..=end {
        let raw = fields.next().unwrap_or("0").trim();
        let fraction: f64 = if raw.is_empty() {
            0.0
        } else {
            raw.parse().map_err(|_| unreadable_literal())?
        };
        let fraction = fraction * sign;
        // Only the last field keeps its fraction; the others round to their own
        // unit, which is what `INTERVAL '1.5 hours'` answers.
        let factor = match rank {
            3 => 3_600.0,
            4 => 60.0,
            _ => 1.0,
        };
        let amount = if rank == end {
            fraction * factor
        } else {
            fraction.round() * factor
        };
        if !amount.is_finite() {
            return Err(out_of_range(amount));
        }
        seconds += amount;
    }
    if fields.next().is_some() {
        return Err(unreadable_literal());
    }
    Ok(seconds)
}

/// `'1 year, 2 months, 3 days, 4 hours, 5 minutes, 6 seconds'`.
///
/// Each amount is rounded to its own unit before the units are combined, which is
/// what live does (`INTERVAL '1.5 days'` is two days, `'1.5 hours'` two hours).
/// The space-separated form (`'1 day 2 hours'`) is a syntax error in live, and an
/// empty entry (`'1 day,'`) is rejected rather than skipped.
fn parse_interval_text(text: &str) -> Result<IntervalParts, EmulatorError> {
    let mut parts = IntervalParts::default();
    let mut seen = false;
    for entry in text.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            return Err(unreadable_literal());
        }
        let mut tokens = entry.split_whitespace();
        let Some(amount) = tokens.next() else {
            return Err(unreadable_literal());
        };
        let Some(unit) = tokens.next() else {
            return Err(unreadable_literal());
        };
        if tokens.next().is_some() {
            return Err(unreadable_literal());
        }
        let amount: f64 = amount.trim().parse().map_err(|_| unreadable_literal())?;
        if !amount.is_finite() {
            return Err(out_of_range(amount));
        }
        let unit = unit.to_ascii_lowercase();
        let whole = amount.round();
        if whole < i64::MIN as f64 || whole > i64::MAX as f64 {
            return Err(out_of_range(amount));
        }
        let whole = whole as i64;
        match unit.trim_end_matches('s') {
            "year" => {
                parts.months = parts
                    .months
                    .checked_add(checked_scale(whole, 12)?)
                    .ok_or_else(|| out_of_range(amount))?;
            }
            "month" => {
                parts.months = parts
                    .months
                    .checked_add(whole)
                    .ok_or_else(|| out_of_range(amount))?;
            }
            "day" => {
                parts.days = parts
                    .days
                    .checked_add(whole)
                    .ok_or_else(|| out_of_range(amount))?;
            }
            "hour" => parts.seconds += checked_scale(whole, 3_600)? as f64,
            "minute" => parts.seconds += checked_scale(whole, 60)? as f64,
            "second" => parts.seconds += whole as f64,
            _ => return Err(unreadable_literal()),
        }
        seen = true;
    }
    if !seen {
        return Err(unreadable_literal());
    }
    Ok(parts)
}

/// The amount of a leading-field interval, which may be written as a number or a
/// quoted string.
fn interval_amount(expr: &Expr) -> Result<Option<i64>, EmulatorError> {
    let amount = match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(number, _) => number.parse::<f64>().map_err(|_| unreadable_literal())?,
            Value::SingleQuotedString(number) => number
                .trim()
                .parse::<f64>()
                .map_err(|_| unreadable_literal())?,
            _ => return Ok(None),
        },
        Expr::UnaryOp {
            op: datafusion::sql::sqlparser::ast::UnaryOperator::Minus,
            expr,
        } => match interval_amount(expr)? {
            Some(amount) => amount as f64,
            None => return Ok(None),
        },
        _ => return Ok(None),
    };
    if !amount.is_finite() {
        return Err(out_of_range(amount));
    }
    let rounded = amount.round();
    if rounded < i64::MIN as f64 || rounded > i64::MAX as f64 {
        return Err(out_of_range(amount));
    }
    Ok(Some(rounded as i64))
}

fn string_literal(value: &str) -> Expr {
    Expr::Value(Value::SingleQuotedString(value.to_string()).into())
}

fn integer_literal(value: i64) -> Expr {
    Expr::Value(Value::Number(value.to_string(), false).into())
}

/// A numeric literal that keeps a fraction when it has one.
fn number_literal(value: f64) -> Expr {
    let text = if value.fract() == 0.0 && value.abs() < 9.0e15 {
        format!("{}", value as i64)
    } else {
        format!("{value}")
    };
    Expr::Value(Value::Number(text, false).into())
}

/// The type name a non-temporal literal carries in an `Invalid argument types`
/// message, `None` for anything the AST cannot type.
fn literal_label(expr: &Expr) -> Option<&'static str> {
    match expr {
        Expr::Value(value) => match &value.value {
            Value::Number(..) => Some("NUMBER"),
            Value::SingleQuotedString(_) => Some("VARCHAR"),
            _ => None,
        },
        Expr::Nested(inner) => literal_label(inner),
        _ => None,
    }
}

/// The type name an `Invalid argument types` message carries for an operand the
/// AST can still recognise, `…` for one only the planner could type.
fn operand_label(expr: &Expr) -> &'static str {
    match expr {
        Expr::TypedString(typed) => match typed.data_type {
            SqlDataType::Date => "DATE",
            SqlDataType::Time(..) => "TIME",
            SqlDataType::Timestamp(..) | SqlDataType::Datetime(_) => "TIMESTAMP_NTZ",
            _ => "…",
        },
        Expr::Value(value) => match &value.value {
            Value::Number(..) => "NUMBER",
            Value::SingleQuotedString(_) => "VARCHAR",
            Value::Null => "NULL",
            _ => "…",
        },
        Expr::Interval(_) => "INTERVAL",
        Expr::Nested(inner) => operand_label(inner),
        _ => "…",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn context() -> DtContext {
        DtContext {
            session_timezone: "America/Los_Angeles".parse().unwrap(),
            timestamp_type_mapping: TimestampTypeMapping::Ntz,
            week_start: 0,
            week_of_year_policy: 0,
            date_time: super::super::dt_format::DateTimeSettings::default(),
        }
    }

    fn rewrite(sql: &str) -> String {
        let dialect = SnowflakeDialect {};
        let mut statements = Parser::parse_sql(&dialect, sql).unwrap();
        rewrite_statement(&mut statements[0], &context()).unwrap();
        statements[0].to_string()
    }

    #[test]
    fn rewrites_bare_and_quoted_parts() {
        assert!(rewrite("SELECT DATEADD(day, 1, d)").contains("sf_dt_dateadd('day', 1, d"));
        assert!(
            rewrite("SELECT DATEADD(hour, 1, d)").contains("sf_dt_dateadd_subday('hour', 1, d")
        );
        assert!(rewrite("SELECT DATEADD('day', 1, d)").contains("sf_dt_dateadd('day', 1, d"));
        assert!(rewrite("SELECT DATEADD(mons, 1, d)").contains("sf_dt_dateadd('month', 1, d"));
    }

    #[test]
    fn rewrites_extract_and_date_part_forms() {
        assert!(rewrite("SELECT EXTRACT(year FROM d)").contains("sf_dt_extract('year', d"));
        assert!(rewrite("SELECT DATE_PART(quarter, d)").contains("sf_dt_extract('quarter', d"));
        // `DATE_PART(… FROM …)` is documented but `sqlparser` refuses it, so
        // the parenthesised form is the one that has to work.
        assert!(rewrite("SELECT DATE_PART('week_iso', d)").contains("sf_dt_extract('week_iso', d"));
    }

    #[test]
    fn rewrites_ntz_and_ltz_casts() {
        assert!(rewrite("SELECT x::TIMESTAMP_NTZ").contains("sf_dt_to_timestamp_ntz(x"));
        assert!(rewrite("SELECT CAST(x AS TIMESTAMP_LTZ)").contains("sf_dt_to_timestamp_ltz(x"));
        // TZ stays a plain cast: its offset is recovered elsewhere.
        assert!(rewrite("SELECT x::TIMESTAMP_TZ").contains("TIMESTAMP_TZ"));
    }

    #[test]
    fn maps_to_timestamp_through_the_session_mapping() {
        let mut context = context();
        context.timestamp_type_mapping = TimestampTypeMapping::Ltz;
        let dialect = SnowflakeDialect {};
        let mut statements = Parser::parse_sql(&dialect, "SELECT TO_TIMESTAMP(x)").unwrap();
        rewrite_statement(&mut statements[0], &context).unwrap();
        assert!(
            statements[0]
                .to_string()
                .contains("sf_dt_to_timestamp_ltz(x")
        );
    }

    #[test]
    fn leaves_unknown_parts_and_numeric_trunc_alone() {
        assert_eq!(rewrite("SELECT TRUNC(3.14, 1)"), "SELECT TRUNC(3.14, 1)");
        assert_eq!(rewrite("SELECT FOO(day, 1)"), "SELECT FOO(day, 1)");
    }

    #[test]
    fn keeps_the_output_column_name() {
        assert!(
            rewrite("SELECT DATE_TRUNC('month', d) FROM t")
                .contains("AS \"DATE_TRUNC('month', d)\"")
        );
    }
}
