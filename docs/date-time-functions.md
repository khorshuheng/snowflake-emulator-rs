# Date and time functions

Research + implementation plan for Snowflake's date/time surface: the 25 pages
under `sql-reference/functions-date-time`, plus the conversion functions they
depend on (`TO_DATE`, `TO_TIME`, `TO_TIMESTAMP_*`, the `TRY_` variants, and the
`DATE()`/`TIME()` constructors).

Evidence markers used throughout:

- **[code]** — verified by reading this repository (file:line given).
- **[docs]** — verified on `docs.snowflake.com` (page given).
- **[backed]** — verified against a running build of this emulator (query + the
  result it actually returned).
- **[inferred]** — reading off doc examples/implications, not a stated rule.
- **[open]** — not settled by the docs; needs a decision or a live probe.
- **[conflict]** — two doc statements disagree.

Docs were read through the repo's `snowflake-docs` skill
(`.pi/skills/snowflake-docs`, `sf-doc`/`sf-index`); every page below was read as
markdown, never scraped from the HTML shell.

Locked product decisions (see [§7](#7-locked-decisions)):

1. Snowflake's **default** week semantics (`WEEK_START = 0`,
   `WEEK_OF_YEAR_POLICY = 0`) are what implement today, and both parameters
   become settable session parameters.
2. `TIMESTAMP_NTZ` / `TIMESTAMP_LTZ` **casts work** (`::TIMESTAMP_NTZ`,
   `CAST(x AS TIMESTAMP_LTZ)`); today they are a planner error.
3. Output **format parameters** (`DATE_OUTPUT_FORMAT`, `TIME_OUTPUT_FORMAT`,
   `TIMESTAMP_*_OUTPUT_FORMAT`) stay out of scope for this pass.

---

## 1. Where the emulator stands today

Already implemented [code] [backed]:

| Piece | Location |
|---|---|
| `SnowflakeType::{Date, Time, TimestampNtz, TimestampLtz, TimestampTz}` with precision | `crates/snowflake-emulator/src/model/types.rs:43-60` |
| SQL → Snowflake type for `DATE`/`TIME`/`DATETIME`/`TIMESTAMP*` | `types.rs:113-135`, `types.rs:192-222` |
| Arrow representation (`Date32`, `Time64(ns)`, `Timestamp(unit, None|UTC)`) | `types.rs:290-312` |
| Wire type names (`date`, `time`, `timestamp_ntz`, `timestamp_ltz`, `timestamp_tz`) | `types.rs:326-334` |
| `DESCRIBE` type strings (`TIMESTAMP_NTZ(9)`, …) | `types.rs:352-360` |
| `TIMESTAMP_TYPE_MAPPING` and `TIMEZONE` as session parameters | `engine/mod.rs:318-332`, `engine/mod.rs:343-355` |
| Default `TIMEZONE` / `TIMESTAMP_TYPE_MAPPING` | `config/mod.rs:16-17`, `config/mod.rs:57-69` |
| Hidden-offset representation for `TIMESTAMP_TZ` (instant + offset columns) | `engine/tz_rewrite.rs:20-45`, `engine/tz_udf.rs` |
| Timezone-aware `DATEADD`/`DATEDIFF`/`DATE_TRUNC`/`DATE_PART`/`EXTRACT`/`TO_CHAR` **only for `TIMESTAMP_TZ` columns** | `engine/tz_rewrite.rs:377-465` |
| UDF registration point | `engine/session.rs:158-166` |
| Declared-type recovery for UDF results (`function_type(name)`) | `engine/mod.rs:1030-1052` |

Everything else in the family is missing or wrong at the planning stage
[backed]. The 2026-11-21 baseline, taken on `feat/string-functions` + this
branch (build `target/debug/snowflake-emulator`, `TIMESTAMP_NTZ` mapping,
`TIMEZONE = America/Los_Angeles`):

| Query | Result today | Snowflake | Verdict |
|---|---|---|---|
| `DATEADD(day, 1, '2024-01-01'::DATE)` | `Invalid function 'dateadd'` | `2024-01-02` (DATE) | missing |
| `DATEDIFF(day, a, b)` | `Invalid function 'datediff'` | integer | missing |
| `DATE_PART(year, x)` (unquoted part) | `Schema error: No field named year` | `2024` | missing |
| `DATE_PART('year', x)` (quoted part) | `2024` | `2024` | works |
| `EXTRACT(year FROM x)` | `2024` | `2024` | works |
| `EXTRACT(dayofweek FROM x)` | `Date part 'DAYOFWEEK' not supported` | `0`–`6` | missing |
| `EXTRACT(week FROM x)` | `7` | week number per `WEEK_*` | works only for ISO-ish default |
| `EXTRACT(epoch FROM x)` | `1707955200.0` (`real`) | integer `1707955200` | wrong type |
| `YEAR/MONTH/DAYOFWEEK/WEEK/WEEKISO/QUARTER/DAYOFYEAR(x)` | `Invalid function` | NUMBER | missing |
| `ADD_MONTHS`, `LAST_DAY`, `NEXT_DAY`, `PREVIOUS_DAY`, `MONTHS_BETWEEN`, `DAYNAME`, `MONTHNAME` | `Invalid function` | — | missing |
| `DATE_FROM_PARTS`, `TIME_FROM_PARTS`, `TIMESTAMP_FROM_PARTS` | `Invalid function` | — | missing |
| `TIMEADD`/`TIMEDIFF`/`TIMESTAMPADD`/`TIMESTAMPDIFF` | `Invalid function` | alias of DATEADD/DATEDIFF | missing |
| `TIME_SLICE` | `Invalid function` | — | missing |
| `DATE_TRUNC('month', '2024-02-15'::DATE)` | `2024-02-01 00:00:00.000` as `timestamp_ntz` | `2024-02-01` as DATE | wrong type |
| `DATE_TRUNC('week', '2024-02-15'::DATE)` | `2024-02-12` (Monday) | Monday under default policy | works by accident |
| `TRUNC('2024-02-15'::DATE, 'month')` | `Function 'trunc' requires Decimal` | `2024-02-01` | missing |
| `TRUNC('2024-02-15 11:22:33'::TIMESTAMP_NTZ, 'month')` | `Unsupported SQL type TIMESTAMP_NTZ` | `2024-02-01 00:00:00` | missing (cast) |
| `TO_TIMESTAMP('2024-02-15 11:22:33')` | `timestamp_tz`, `… +0000` | `timestamp_ntz` (default mapping) | wrong type |
| `TO_TIMESTAMP_NTZ` / `_LTZ` / `_TZ` | `Invalid function` | — | missing |
| `TO_DATE('15000000')` | `Unable to cast to Date32 for converting from i64` | `1970-06-23` | wrong |
| `TO_TIME('11:22:33')` | `11:22:33.000000000` (`time`) | `11:22:33` | works |
| `DATE()` / `TIME()` constructors | `Invalid function` | alias of TO_DATE / TO_TIME | missing |
| `TRY_TO_DATE` / `TRY_TO_TIME` / `TRY_TO_TIMESTAMP*` | `Invalid function` | NULL on failure | missing |
| `GETDATE()`, `SYSDATE()`, `SYSTIMESTAMP()`, `LOCALTIMESTAMP()` | `Invalid function` | — | missing |
| `CURRENT_TIMESTAMP()` | `timestamp_tz`, `… +0000` | `timestamp_ltz` | wrong type |
| `CURRENT_DATE`, `CURRENT_TIME()` | correct value in session tz | — | works |
| `CONVERT_TIMEZONE(...)` | `Invalid function` | — | missing |
| `'2024-02-15 11:22:33'::TIMESTAMP_NTZ` / `AS TIMESTAMP_LTZ` | `Unsupported SQL type TIMESTAMP_NTZ` / `TIMESTAMP_LTZ` | cast | missing |
| `'2024-02-15 11:22:33'::TIMESTAMP` / `::TIMESTAMP_TZ` | works (`timestamp_ntz` / `timestamp_tz`) | — | works |

Two structural consequences:

- **The gap is a name/typing gap, not an arithmetic gap.** DataFusion already
  has correct calendar arithmetic underneath (`date_part`, `date_trunc`,
  `to_timestamp`, `date_bin`, chrono); what is missing is Snowflake's names,
  Snowflake's argument order, Snowflake's *return types*, and the parts and
  week rules Snowflake documents.
- **`TIMESTAMP_NTZ`/`TIMESTAMP_LTZ` casts are blocked in the SQL planner.**
  `sqlparser` parses `TIMESTAMP_NTZ` into `DataType::TimestampNtz`
  (`sqlparser-0.62.0/src/parser/mod.rs:12527`) and `TIMESTAMP_LTZ` into
  `DataType::Custom`; DataFusion's planner rejects both. DDL and bind paths
  already map these names (`types.rs:192-222`), so only the *expression* cast
  path is missing — and it blocks every date/time literal in a probe query.

---

## 2. The functions, and what the docs actually pin down

### 2.1 Construction

**`DATE_FROM_PARTS(year, month, day)`** (`functions/date_from_parts`) — alias
`DATEFROMPARTS`. Returns DATE. Out-of-range components are *normalised*, not
rejected, and the zero/negative cases are documented explicitly [docs]:

| Call | Result | Rule |
|---|---|---|
| `DATE_FROM_PARTS(2010, 1, 100)` | `2010-04-10` | day counts on from day 1 of the month |
| `DATE_FROM_PARTS(2010, 25, 1)` | `2012-01-01` | month 25 = year+2, month 1 |
| `DATE_FROM_PARTS(2004, 0, 1)` | `2003-12-01` | month 0 is *one month before* January 2004 |
| `DATE_FROM_PARTS(2004, -1, 1)` | `2003-11-01` | month −1 is *two* months before |
| `DATE_FROM_PARTS(2004, 2, 0)` | `2004-01-31` | day 0 is the day before the 1st |
| `DATE_FROM_PARTS(2004, -1, -1)` | `2003-10-30` | components are applied independently |

So months and days are **1-based with signed offsets**: `month = 1 + k` means
"k months after January", and `month = 1 - k` means "k months before January".
Internally: `year' = year + (month-1).div_euclid(12)`,
`month' = (month-1).rem_euclid(12) + 1`, then day offset from the 1st of that
month is `day - 1` days (chrono handles the month rollover).

**`TIME_FROM_PARTS(hour, minute, second[, nanoseconds])`** — alias
`TIMEFROMPARTS`. Returns TIME(9). Out-of-range values carry, e.g.
`TIME_FROM_PARTS(0, 100, 0)` = `01:40:00` and `TIME_FROM_PARTS(12, 0, 12345)` =
`15:25:45` [docs]. What happens when the result leaves `00:00:00`–
`23:59:59.999999999` is **not stated** [open] — see §7.

**`TIMESTAMP_FROM_PARTS(...)`** — aliases `TIMESTAMPFROMPARTS`,
`TIMESTAMP_NTZ_FROM_PARTS`, `TIMESTAMP_LTZ_FROM_PARTS`,
`TIMESTAMP_TZ_FROM_PARTS`. Two shapes: `(year, month, day, hour, minute,
second[, nanosecond][, time_zone])` and `(date_expr, time_expr)`; the latter is
only valid for NTZ [docs]. The bare name follows `TIMESTAMP_TYPE_MAPPING`
[code] (`Session::timestamp_type_mapping`). Out-of-range components carry:
`TIMESTAMP_FROM_PARTS(2013, 4, 5, 12, 0, -3600)` = `2013-04-05 11:00:00`
[docs]. The optional `time_zone` argument applies only to `*_TZ` variants.

### 2.2 Extraction

**`DATE_PART(part, expr)` / `DATE_PART(part FROM expr)`** and
**`EXTRACT(part FROM expr)`** are the same function [docs]; both accept the
full part list of §2.9. Return type is NUMBER for all parts, including the
fractional-second and epoch parts.

- `EXTRACT(epoch FROM date)` is a NUMBER, not a float [backed]: DataFusion
  returns `1707955200.0` today.
- Fractional parts (`millisecond`, `microsecond`, `nanosecond`) are *not*
  listed for `DATE_PART` in the parts table (they are listed for `DATEADD`,
  `DATEDIFF`, `DATE_TRUNC` only) [docs]. Snowflake still accepts
  `DATE_PART(millisecond, …)` in practice; the table omitting them is a doc
  gap, so accepting them everywhere is the safer read [inferred].
- `epoch_second`/`epoch_millisecond`/`epoch_microsecond`/`epoch_nanosecond` are
  `DATE_PART`-only; `epoch_*` beyond `epoch_second` is rejected for DATE input
  [docs].
- `timezone_hour`/`timezone_minute` are `DATE_PART`-only and only meaningful
  for TZ values [docs].
- `DATE_PART(dayofweek …)`/`yearofweek` follow `WEEK_START` and
  `WEEK_OF_YEAR_POLICY`; `*_ISO` parts ignore both [docs] (§2.10).

**Named part functions** — `YEAR`, `YEAROFWEEK`, `YEAROFWEEKISO`, `DAY`,
`DAYOFMONTH`, `DAYOFWEEK`, `DAYOFWEEKISO`, `DAYOFYEAR`, `WEEK`, `WEEKOFYEAR`,
`WEEKISO`, `MONTH`, `QUARTER`, `HOUR`, `MINUTE`, `SECOND` [docs]. They are
1:1 with `DATE_PART(part, x)`; `DAY` and `HOUR/MINUTE/SECOND` additionally
accept an INTERVAL argument (out of scope — the emulator has no interval type
[code]).

**`DAYNAME(x)`** returns the three-letter English day name (`'Thu'`) [docs];
**`MONTHNAME(x)`** the three-letter month name (`'Feb'`) [docs]. Both accept
DATE or TIMESTAMP and are *not* affected by any session parameter.

**`LAST_DAY(x[, part])`** returns DATE (even for TIMESTAMP input) [docs].
`part` is `year`, `quarter`, `month`, `week` (default `month`); `week` follows
`WEEK_START` — under the default it returns the **Sunday** of the week [docs].

**`NEXT_DAY(x, dow)`** / **`PREVIOUS_DAY(x, dow)`** return DATE (even for
TIMESTAMP input). `dow` is a string: the first two characters,
case-insensitively (`'su'`, `'mo'`, …), with leading spaces and trailing
characters ignored [docs]. `NEXT_DAY` returns the first matching day
*strictly after* the input (`NEXT_DAY('2025-05-06', 'Friday')` = `2025-05-09`)
[docs]; `PREVIOUS_DAY` symmetrically strictly before. Both ignore `WEEK_START`.

### 2.3 Addition / subtraction

**`DATEADD(part, value, expr)`** — aliases `TIMEADD` (documented as an alias)
and `TIMESTAMPADD`. Rules [docs]:

- Return type follows the *input*: TIME → TIME, TIMESTAMP → TIMESTAMP.
- DATE input: a `day`-or-larger part returns DATE; an `hour`-or-smaller part
  returns TIMESTAMP_NTZ anchored at `00:00:00`.
- TIME input requires an `hour`-or-smaller part; larger parts are an error.
- `year`/`quarter`/`month` clamp to the end of the target month:
  `DATEADD(month, 1, '2023-01-31'::DATE)` = `2023-02-28` [docs].
- `value` may be negative. Nothing is said about a *fractional* `value`
  [open] — `ADD_MONTHS` explicitly rounds, `DATEADD` does not say.

**`DATEDIFF(part, a, b)`** — aliases `TIMEDIFF`, `TIMESTAMPDIFF`; returns
`b - a` in whole `part` units, with **truncation toward zero, never rounding**:
`DATEDIFF(month, '2021-01-01', '2021-02-28')` = 1 [docs]. `week` follows
`WEEK_START` (default: Monday-based). Per-type rules [docs]:
DATE `year`/`month`/`day` use those components only; TIME `hour`…`nanosecond`
build up from the finer components *without rounding* (`21:18:41.0000` →
`21:18:42.1239` is `1.123` s, not `1.124`).

**`ADD_MONTHS(expr, n)`** differs from `DATEADD(month, …)` in exactly one
way: **if the input day is the last day of its month, the result is the last
day of the target month**; `DATEADD` only clamps when the target month is too
short [docs]. `n` is rounded to the nearest integer when fractional, and the
return type equals the input type [docs].

**`MONTHS_BETWEEN(a, b)`** returns a FLOAT [docs]:
integer part from year/month components; fractional part from day and time
parts with **every month treated as 31 days**; the fraction is zero when both
days-of-month are equal (even if times differ) or when both are last-day-of-month.
`MONTHS_BETWEEN(d1, d2) = -MONTHS_BETWEEN(d2, d1)`.

**Date ± integer** (`date_expr + 1`, `date_expr - 4`) is a documented
DATE-only shorthand for adding days; "TIME and TIMESTAMP values don't yet
support simple arithmetic" [docs]. Whether it survives in the emulator depends
on DataFusion's `Date32 ± Int` support [open → verified in §5].

### 2.4 Truncation

**`DATE_TRUNC(part, expr)`** returns *the same type as the input* [docs] —
this is the concrete defect in today's build, where a DATE input comes back as
`timestamp_ntz`. Parts: the full `DATE_TRUNC` column of §2.9. `week` follows
`WEEK_START` (default Monday) [docs]. Truncating a TIME to `day` or larger is
an error [docs].

**`TRUNCATE(x[, scale])` / `TRUNC`** is overloaded: the two-numeric-argument
form is numeric rounding (already DataFusion's `trunc`), and the
date/time form is `TRUNC(date_or_time, part)` — an *argument-reversed*
`DATE_TRUNC` [docs] (`functions/trunc2`). Part names and types match
`DATE_TRUNC`.

**`TIME_SLICE(expr, length, part[, 'START'|'END'])`** returns the input's type
(DATE or TIMESTAMP_NTZ only) [docs]:

- slices are aligned to `1970-01-01 00:00:00`, except week slices, which are
  aligned to the start of the week containing 1970-01-01 (a Thursday) under
  `WEEK_START` [docs];
- `date_or_time_part` ∈ {YEAR, QUARTER, MONTH, WEEK, DAY} for DATE, plus
  {HOUR, MINUTE, SECOND} for TIMESTAMP_NTZ [docs];
- `length ≥ 1`; `START` is the default; the END boundary *excludes* the next
  slice (`2 months` starting `2019-01-01` ends `2019-03-01`) [docs];
- `TIME_SLICE('2019-02-28'::DATE, 4, 'MONTH')` = `2019-01-01` — quarters of
  four months are counted from January 1970, not from the year start
  [docs, example].

### 2.5 Conversion

The `format` argument is implemented for every conversion (see
[§3.5](#35-format-parameters) for the supported tokens). Precedence is:
explicit argument → the session input-format parameter → `AUTO`, and a format
argument wins over the integer-string epoch rule (a digit string parsed with
`'YYYYMMDD'` is a date, not an epoch value).

**`TO_DATE(x[, format])` / `DATE(x[, format])`** → DATE [docs]:

- string: parsed (default `DATE_INPUT_FORMAT = AUTO`);
- timestamp: date portion;
- `VARIANT`: string / date / JSON null (VARIANT support is the JSON layer's,
  out of scope here [code]);
- string that *contains an integer*: interpreted by **magnitude** as
  seconds `< 31536000000`, milliseconds `≥ 31536000000`, microseconds
  `≥ 31536000000000`, nanoseconds `≥ 31536000000000000`, each measured from the
  Unix epoch, and **per row** when a column is involved [docs];
- NULL → NULL; anything else is a conversion error.

**`TO_TIME(x[, format])` / `TIME(x)`** → TIME(9) [docs]. Same magnitude rule,
but the resulting instant is reduced `% 86400` seconds to a time of day
(`'31536002789'` → milliseconds → `00:00:02`). `TIME` does **not** accept the
`format` argument.

**`TO_TIMESTAMP[(x)][, format]` / `TO_TIMESTAMP_{NTZ,LTZ,TZ}`** [docs]:

- the bare name maps through `TIMESTAMP_TYPE_MAPPING` (default NTZ) [code];
- numeric input: seconds since the epoch, `scale` (0/3/6/9) selects the unit;
  a non-integer decimal inherits its scale;
- DATE input: midnight, per the target mapping's semantics;
- string input: `TIMESTAMP_INPUT_FORMAT` (default AUTO);
- `TRY_TO_*` variants return NULL instead of raising [docs].

**`TRY_TO_DATE` / `TRY_TO_TIME` / `TRY_TO_TIMESTAMP*`** — identical arguments,
NULL on any conversion failure [docs].

### 2.6 Current date/time

| Function | Returns | Notes |
|---|---|---|
| `CURRENT_DATE` / `CURRENT_DATE()` | DATE | session-timezone date [docs] |
| `CURRENT_TIME([precision])` / `CURRENT_TIME` | TIME | alias `LOCALTIME` [docs] |
| `CURRENT_TIMESTAMP([precision])` / bare | **TIMESTAMP_LTZ** | ignores `TIMESTAMP_TYPE_MAPPING` [docs] |
| `LOCALTIMESTAMP([precision])` / bare | TIMESTAMP_LTZ | ANSI alias of the above [docs] |
| `GETDATE()`, `SYSTIMESTAMP()` | TIMESTAMP_LTZ | must have parentheses, no precision argument [docs] |
| `SYSDATE()` | **TIMESTAMP_NTZ** in UTC | "despite the name, not a DATE" [docs] |

Today: `CURRENT_DATE`/`CURRENT_TIME` are correct; `CURRENT_TIMESTAMP()` returns
`timestamp_tz` (wrong — should be LTZ); `GETDATE`/`SYSDATE`/`SYSTIMESTAMP`/
`LOCALTIMESTAMP` do not exist [backed]. `CURRENT_*` without parentheses works
because `sqlparser` parses them into `Expr::Function` with no arguments [code].

### 2.7 `CONVERT_TIMEZONE`

Two signatures [docs]:

```
CONVERT_TIMEZONE(source_tz, target_tz, source_timestamp_ntz)  -- returns TIMESTAMP_NTZ
CONVERT_TIMEZONE(target_tz, source_timestamp)                 -- returns TIMESTAMP_TZ
```

- 3-arg: same instant, wallclock re-rendered in `target_tz`, returned as NTZ.
- 2-arg: the source zone comes from the value: TZ → its own offset; LTZ →
  session timezone; NTZ → session timezone (the value is read as wallclock
  there); DATE → cast to NTZ midnight first.
- Zone names are IANA, **case-sensitive**, and must be quoted; abbreviations
  (`PDT`, `EST`) are not supported [docs].

The 2-arg form returns a *TZ* value, which in this emulator means two physical
columns (instant + offset) [code]; that is the one place the new layer must
cooperate with `tz_rewrite`'s hidden-offset machinery rather than just
registering a UDF (§4).

### 2.8 Parts, aliases and which functions take them

From `functions-date-time#supported-date-time-parts` [docs]:

| Part | Aliases (case-insensitive) | DATEADD | DATEDIFF | DATE_PART/EXTRACT | DATE_TRUNC | LAST_DAY |
|---|---|---|---|---|---|---|
| `year` | `y, yy, yyy, yyyy, yr, years, yrs` | ✓ | ✓ | ✓ | ✓ | ✓ |
| `month` | `mm, mon, mons, months` | ✓ | ✓ | ✓ | ✓ | ✓ |
| `day` | `d, dd, days, dayofmonth` | ✓ | ✓ | ✓ | ✓ | ✓ |
| `dayofweek` | `weekday, dow, dw` | | | ✓ | | |
| `dayofweek_iso` | `dayofweekiso, weekday_iso, dow_iso, dw_iso` | | | ✓ | | |
| `dayofyear` | `yearday, doy, dy` | | | ✓ | | |
| `week` | `w, wk, weekofyear, woy, wy` | ✓ | ✓ | ✓ | ✓ | ✓ |
| `week_iso` | `weekiso, weekofyeariso, weekofyear_iso` | | | ✓ | ✓ | ✓ |
| `quarter` | `q, qtr, qtrs, quarters` | ✓ | ✓ | ✓ | ✓ | ✓ |
| `yearofweek` | | | | ✓ | | |
| `yearofweekiso` | | | | ✓ | ✓ | |
| `hour` | `h, hh, hr, hours, hrs` | ✓ | ✓ | ✓ | ✓ | |
| `minute` | `m, mi, min, minutes, mins` | ✓ | ✓ | ✓ | ✓ | |
| `second` | `s, sec, seconds, secs` | ✓ | ✓ | ✓ | ✓ | |
| `millisecond` | `ms, msec, milliseconds` | ✓ | ✓ | (gap) | ✓ | |
| `microsecond` | `us, usec, microseconds` | ✓ | ✓ | (gap) | ✓ | |
| `nanosecond` | `ns, nsec, nanosec, nsecond, nanoseconds, nanosecs, nseconds` | ✓ | ✓ | ✓ | ✓ | |
| `epoch_second` | `epoch, epoch_seconds` | | | ✓ | | |
| `epoch_millisecond` | `epoch_milliseconds` | | | ✓ | | |
| `epoch_microsecond` | `epoch_microseconds` | | | ✓ | | |
| `epoch_nanosecond` | `epoch_nanoseconds` | | | ✓ | | |
| `timezone_hour` | `tzh` | | | ✓ | | |
| `timezone_minute` | `tzm` | | | ✓ | | |

Parts may be passed **unquoted** (`DATEADD(day, 1, x)`) or quoted
(`DATEADD('day', 1, x)`) [docs]; today's `tz_rewrite` only accepts the quoted
form [code], which is why `DATE_PART(year, x)` fails with
`No field named year` [backed].

### 2.9 Week semantics

Two session parameters, **both defaulting to `0`** [docs]:

- `WEEK_START`: `0` = legacy (Monday-first, ISO-like); `1`–`7` = Monday…Sunday.
- `WEEK_OF_YEAR_POLICY`: `0` = ISO-like, a week belongs to the year holding at
  least four of its days; `1` = January 1 always starts week 1, and the first
  and last weeks may be short.

Under the defaults, the documented behaviour is [docs, tables + examples]:

| Function | `WEEK_START = 0` | `WEEK_START = 1..7` |
|---|---|---|
| `DAYOFWEEK` | `0` (Sun) … `6` (Sat) | `1` (first day) … `7` |
| `DATE_TRUNC('week', x)` | Monday | configured first day |
| `LAST_DAY(x, 'week')` | Sunday | configured last day |
| `DATEDIFF(week, a, b)` | Monday-based weeks | configured first day |

and week numbering under `WEEK_OF_YEAR_POLICY = 0`, `WEEK_START = 0` **is ISO**
(`WEEK(d) = WEEKISO(d)`, `YEAROFWEEK(d) = YEAROFWEEKISO(d)`) [docs, example].
`DAYOFWEEKISO` is `1` (Mon) … `7` (Sun) and ignores both parameters [docs].

**[conflict]** The `EXTRACT` page's DECODE example labels the `dayofweek` part
as `1 = Monday … 7 = Sunday`, which contradicts the parts/calendar tables
(`0`–`6`, Sunday = 0 under the default). The calendar table is explicit about
the parameters, so that is what gets implemented; the example page is treated
as stale.

The emulator today accepts neither parameter: `ALTER SESSION SET WEEK_START`
fails with `SET statement is not supported` [code] (`engine/mod.rs:344-357`
lists only `TIMEZONE` and `TIMESTAMP_TYPE_MAPPING`).

---

## 3. Design

Three new modules, mirroring the string layer, plus a small refactor of the
projection-naming helper the string layer introduced:

```
engine/dt_semantics.rs   part parsing + calendar/week rules + month arithmetic (pure, unit-tested)
engine/dt_udf.rs         ScalarUDFs, named sf_dt_*
engine/dt_rewrite.rs     Snowflake name/shape → sf_dt_* call, incl. CAST(TIMESTAMP_NTZ|LTZ)
engine/query_names.rs    (extracted from str_rewrite) keep the SQL the user wrote as the output column name
```

`dt_rewrite` runs **after** `tz_rewrite` (`engine/mod.rs:1210-1215` order), so
`TIMESTAMP_TZ` column arithmetic keeps going through the offset-aware
`sf_tz_*` layer and only the remaining calls are rewritten. Every UDF is
registered in `engine/session.rs` next to `tz_udf`/`str_udf`
(`session.rs:158-166`).

### 3.1 `dt_semantics.rs`

- `Part` enum covering every row of §2.8, with `Part::parse(&str)`.
- `allowed_parts(function, part)` — the boolean table of §2.8, so an
  unsupported part is a rewrite-time error naming the function (Snowflake's own
  error is at planning time, but a clear message beats a UDF panic).
- Week helpers under explicit `WeekPolicy { start, of_year_policy }`:
  `day_of_week`, `week_of_year`, `year_of_week`, `trunc_to_week`,
  `last_day_of_week`, `week_diff`.
- Month helpers: `add_months(date, n, preserve_end_of_month)`,
  `months_between(a, b)` with the 31-day rule.
- `epoch` conversions shared by `epoch_*` parts and the integer-string
  magnitude rule of §2.5 (`unit_from_magnitude`).

### 3.2 `dt_udf.rs`

One `ScalarUDFImpl` over a `DtFunction` enum, exactly like `TzUdf`
(`tz_udf.rs:24-70`). Return types are computed from argument types where
Snowflake's result type follows the input:

| UDF | Return type |
|---|---|
| `sf_dt_date_from_parts` | `Date32` |
| `sf_dt_time_from_parts` | `Time64(ns)` |
| `sf_dt_timestamp_{ntz,ltz,tz}_from_parts` | matching `Timestamp(µs, …)` |
| `sf_dt_extract` | `Int64` |
| `sf_dt_dateadd` | argument type (DATE → DATE, TIME → TIME, TIMESTAMP → TIMESTAMP) |
| `sf_dt_datediff` | `Int64` |
| `sf_dt_date_trunc`, `sf_dt_time_slice` | argument type |
| `sf_dt_add_months` | argument type |
| `sf_dt_months_between` | `Float64` |
| `sf_dt_last_day`, `sf_dt_next_day`, `sf_dt_previous_day` | `Date32` |
| `sf_dt_dayname`, `sf_dt_monthname` | `Utf8` |
| `sf_dt_to_date`, `sf_dt_try_to_date` | `Date32` |
| `sf_dt_to_time`, `sf_dt_try_to_time` | `Time64(ns)` |
| `sf_dt_to_timestamp_{ntz,ltz,tz}` (+ `try_`) | matching timestamp type |
| `sf_dt_convert_timezone_ntz` | `Timestamp(µs, None)` |
| `sf_dt_tz_convert` (2-arg `CONVERT_TIMEZONE`) | `Timestamp(µs, UTC)` |
| `sf_dt_tz_offset` | `Int64` (minutes east of UTC; feeds the hidden offset column) |
| `sf_dt_now_ntz` (`SYSDATE`) | `Timestamp(µs, None)` |

`CURRENT_TIMESTAMP`/`GETDATE`/`SYSTIMESTAMP`/`LOCALTIMESTAMP` keep
DataFusion's `now()`-based expression, but are rewritten to a distinct UDF name
so `declared_expression` (`engine/mod.rs:1030-1052`) can declare
`SnowflakeType::TimestampLtz`; the arrow type alone cannot distinguish LTZ from
TZ [code] (`types.rs:306-312`).

### 3.3 `dt_rewrite.rs`

- Bare `Expr::Extract` → `sf_dt_extract(part, expr)`; validates parts.
- `Expr::Function` name dispatch for the whole family, accepting the part as
  either an identifier or a string literal.
- `TO_TIMESTAMP` → the concrete `_NTZ`/`_LTZ`/`_TZ` name from
  `TIMESTAMP_TYPE_MAPPING`; `TIMESTAMP_FROM_PARTS` likewise.
- `CAST(x AS TIMESTAMP_NTZ)` → `sf_dt_to_timestamp_ntz(x)` and
  `CAST(x AS TIMESTAMP_LTZ)` → `sf_dt_to_timestamp_ltz(x)`. This unblocks every
  `'…'::TIMESTAMP_NTZ` probe (§1). `CAST(x AS TIMESTAMP_TZ)` is deliberately
  left alone: it already works, and `tz_rewrite` recovers the offset from the
  literal cast form, which a rewritten UDF call would hide.
- Anything that returns `TIMESTAMP_TZ` — 2-argument `CONVERT_TIMEZONE` and
  `TO_TIMESTAMP_TZ` — cannot be a plain UDF, because a TZ value is an instant
  *plus* an offset. The projection becomes two columns: the instant through
  `sf_dt_tz_convert` / `sf_dt_to_timestamp_tz`, and a hidden
  `__sf_offset_#<index>` column holding `sf_dt_tz_offset(...)` in minutes east
  of UTC — exactly the convention `tz_rewrite` uses for TZ columns, which the
  engine's `strip_hidden_columns` already consumes. `DISTINCT` and `GROUP BY`
  aggregate the offset with `MIN`, as the timezone layer does.
- One fix landed in `tz_rewrite` itself: its part argument only accepted a
  quoted string (`DATEADD('day', …)`), so `DATEADD(day, …)` on a `TIMESTAMP_TZ`
  column fell through to the new layer and lost the value's offset. Bare part
  identifiers are now accepted there too.
- Output column names are preserved through the shared `query_names` helper, so
  `SELECT DATE_TRUNC('month', d)` still names its column
  `DATE_TRUNC('month', d)`.

### 3.4 Session parameters added

`WEEK_START` (0–7) and `WEEK_OF_YEAR_POLICY` (0–1) on `Session`
(`engine/session.rs`), applied through `apply_session_parameter` /
`reset_session_parameter` (`engine/mod.rs`), and threaded into `dt_semantics`
through a `WeekPolicy` the rewriter passes down — the same shape
`tz_rewrite` uses for `session_timezone`.

`TWO_DIGIT_CENTURY_START` (1900–2100, default 1970) is stored with them and
threaded to the format parser.

### 3.5 Format parameters

`engine/dt_format.rs` holds one token model used in both directions:

| Direction | Entry point | Parameters |
|---|---|---|
| input | `TO_DATE`/`TO_TIME`/`TO_TIMESTAMP*` | explicit `format` argument, else `DATE_INPUT_FORMAT` / `TIME_INPUT_FORMAT` / `TIMESTAMP_INPUT_FORMAT` (default `AUTO`) |
| output | JSON result rendering | `DATE_OUTPUT_FORMAT`, `TIME_OUTPUT_FORMAT`, `TIMESTAMP_OUTPUT_FORMAT`, and the `TIMESTAMP_{LTZ,NTZ,TZ}_OUTPUT_FORMAT` overrides |

Supported elements are the ones in the docs' element table: `YYYY`, `YY`, `Y`,
`UUUU`, `MM`, `MO`, `MON`, `MMMM`, `DD`, `D`, `DY`, `HH24`, `HH12`, `H24`,
`H12`, `HH` (synonym for `HH24`), `H` (synonym for `H24`), `MI`, `ME`, `SS`,
`S`, `FF[0-9]` (bare `FF` **is** `FF9`; `FF0` means whole seconds), `AM`/`PM`,
`A`/`P`, `TZH`, `TZM`, `TZHTZM`, `TZH:TZM`, plus quoted literal text. `MON` and
`MMMM` both accept the abbreviation *or* the full name when parsing, and
fractional seconds are optional in an input value. `RRRR` and `MONTH` are
accepted as aliases.

Two deliberate deviations from "anything goes":

- **An unquoted word is refused** (`'YYYY WW'`, `'NOT-A-FORMAT'`) rather than
  rendered as literal text: a misspelt format that appears to work is silent
  corruption. Quoted text (`"T"`, `"-Q"`) is literal, and a *single* unquoted
  letter stays legal because the docs show `YYYY-MM-DDTHH24:MI:SS` with an
  unquoted `T`.
- **A parameter must describe its value**: `TIME_*` needs a time element,
  `DATE_*` a date element, and `TIMESTAMP_*` both. `TIME_OUTPUT_FORMAT='YYYY'`
  is refused instead of rendering an empty string for every `TIME` in the
  session.

The documented defaults are exactly the parameters page's: `YYYY-MM-DD`,
`HH24:MI:SS`, `YYYY-MM-DD HH24:MI:SS.FF3` for NTZ and
`YYYY-MM-DD HH24:MI:SS.FF3 TZHTZM` for LTZ/TZ (the type-specific parameters are
unset by default and fall back to the generic one).

Consequences worth knowing:

- **The rendering applies to the JSON API.** `snowflake-connector-python` v5
  fetches typed Arrow values, so it never sees these strings — the fractional
  seconds of a `TIME` reach the driver even though the default display format
  has no `FF` element. That matches Snowflake, where the client formats typed
  values with the session parameters it cached at login.
- The documented `TIME_OUTPUT_FORMAT` default (`HH24:MI:SS`) has **no**
  fractional seconds, so a `TIME` renders as `08:50:48`; the docs' own
  `TIME_FROM_PARTS` examples set `HH24:MI:SS.FF9` first for exactly this
  reason.
- Token-less format strings (`'NOPE'`) are rejected when a parameter is set,
  and a format that only matches literally is refused at parse time.

---

## 4. What this pass does not do

- INTERVAL data types and interval constants (`INTERVAL '3' DAY`,
  `date + INTERVAL`): the emulator has no interval type; `DATEADD` covers the
  arithmetic that matters.
- `VARIANT` inputs to `TO_DATE`/`TO_TIME`/`TO_TIMESTAMP` (the JSON layer owns
  VARIANT representation; a VARIANT-to-timestamp conversion is a separate
  boundary).
- Output formats (§3.4).
- `LAST_SUCCESSFUL_SCHEDULED_TIME` / `SCHEDULED_TIME` (task-scheduling context
  functions; there are no tasks in the emulator).
- Non-default `WEEK_START` for `TIME_SLICE` week alignment beyond what the
  parameter already implies.

---

## 5. Verification plan

1. Rust unit tests in `dt_semantics.rs` for: part aliases, `DATE_FROM_PARTS`
   zero/negative normalisation (`2004, 0, 1` → `2003-12-01`), `MONTHS_BETWEEN`
   exceptions, ISO week boundaries around 2016-12-30/2017-01-02, and
   `TIME_SLICE` alignment.
2. Connector-level tests in `tests/connector/test_date_time_functions.py`
   mirroring the documented examples (a table per family member, exact values
   and exact wire types), run against a live emulator.
3. A `SELECT`-only probe pass re-running the §1 baseline table and recording
   the post-change results in §6.

---

## 6. Baseline → post-change

Every row of the §1 table now answers correctly, with the documented *type*
[backed] (build of this branch, `TIMESTAMP_NTZ` mapping,
`TIMEZONE = America/Los_Angeles`):

| Query | Before | After |
|---|---|---|
| `DATEADD(day, 1, '2024-01-01'::DATE)` | `Invalid function` | `2024-01-02` (DATE) |
| `DATEADD(hour, 2, '2022-04-05'::DATE)` | `Invalid function` | `2022-04-05 02:00:00` (TIMESTAMP_NTZ) |
| `DATEADD(week, 2, …)` / `(quarter, 1, …)` | `Invalid function` | `+14 days` / clamped month |
| `DATEADD(hour, 3, TO_TIME('05:00:00'))` | `Invalid function` | `08:00:00` (TIME) |
| `DATEDIFF(day, …)` / `(month, …)` / `(millisecond, …)` | `Invalid function` | `60` / `1` / `1123` |
| `DATE_PART(year, x)` (bare part) | `No field named year` | `2024` |
| `EXTRACT(dayofweek FROM x)` | `Date part not supported` | `4` (NUMBER) |
| `EXTRACT(epoch FROM x)` | `1707955200.0` (real) | `1707955200` (NUMBER) |
| `YEAR/MONTH/DAYOFWEEK/WEEK/WEEKISO/QUARTER/DAYOFYEAR` | `Invalid function` | values per §2.8/§2.9 |
| `ADD_MONTHS`, `LAST_DAY`, `NEXT_DAY`, `PREVIOUS_DAY`, `MONTHS_BETWEEN`, `DAYNAME`, `MONTHNAME` | `Invalid function` | documented values |
| `DATE_FROM_PARTS` / `TIME_FROM_PARTS` / `TIMESTAMP_FROM_PARTS` | `Invalid function` | documented values, incl. negative components |
| `TIMEADD`/`TIMEDIFF`/`TIMESTAMPADD`/`TIMESTAMPDIFF` | `Invalid function` | aliases work |
| `TIME_SLICE` | `Invalid function` | epoch-aligned slices, START/END |
| `DATE_TRUNC('month', DATE)` | `timestamp_ntz` | `2024-02-01` (DATE) |
| `TRUNC(date, 'month')` / `TRUNC(timestamp, 'month')` | `requires Decimal` / `Unsupported SQL type` | `2024-02-01` |
| `TO_TIMESTAMP('…')` | `timestamp_tz` | `timestamp_ntz` (per mapping) |
| `TO_TIMESTAMP_NTZ` / `_LTZ` / `_TZ`, `TRY_TO_*` | `Invalid function` | documented values and types |
| `TO_DATE('15000000')` | cast error | `1970-06-23` (magnitude rule) |
| `DATE()`, `TIME()` | `Invalid function` | aliases of `TO_DATE`/`TO_TIME` |
| `GETDATE()`, `SYSDATE()`, `SYSTIMESTAMP()`, `LOCALTIMESTAMP()` | `Invalid function` | counted types (LTZ, and NTZ for `SYSDATE`) |
| `CURRENT_TIMESTAMP()` | `timestamp_tz` | `timestamp_ltz` |
| `CONVERT_TIMEZONE(...)` (3-arg) | `Invalid function` | same instant in the target zone, NTZ |
| `CONVERT_TIMEZONE(...)` (2-arg) | `Invalid function` | `timestamp_tz` with the target offset |
| `'…'::TIMESTAMP_NTZ`, `CAST(… AS TIMESTAMP_LTZ)` | `Unsupported SQL type` | casts |
| `ALTER SESSION SET WEEK_START/WEEK_OF_YEAR_POLICY` | `SET statement is not supported` | applied to every week function |

`TIMESTAMP_TZ` columns keep their offset through the whole family: with
`'2024-01-31 23:59:59 +0200'`, `DATEADD(day, 1, ts)` is
`2024-02-01 23:59:59 +0200`, `DATE_PART(hour, ts)` is `23`, and
`DATE_TRUNC('day', ts)` is `2024-01-31 00:00:00 +0200` [backed].

Test coverage added: 9 unit tests in `dt_semantics`/`dt_udf`/`dt_rewrite` and 48
connector tests in `tests/connector/test_date_time_functions.py`, run against a
live emulator.

---

## 7. Locked decisions

1. **Week parameters are settable, formats are not.** `WEEK_START` and
   `WEEK_OF_YEAR_POLICY` change *values*, so without them half the family is
   wrong; `*_OUTPUT_FORMAT` changes only the rendered string, and the drivers
   already receive typed values, so those stay out of scope.
2. **`TO_TIMESTAMP_NTZ` drops a written offset** instead of converting to UTC.
   That is the only reading consistent with the `DATE_PART` epoch example
   (`…T23:39:20.123-07:00` → wallclock `23:39:20.123`, epoch `1712619560`).
3. **`TIME_FROM_PARTS` and `DATEADD` on TIME wrap inside the day.** The docs
   require TIME to stay in `00:00:00`–`23:59:59.999999999` but never say what
   happens on overflow [open]; wrapping keeps the value representable, which is
   the only alternative to an error.
4. **A fractional `DATEADD` value rounds.** `ADD_MONTHS` documents rounding and
   `DATEADD` is silent [open]; rounding both keeps the two consistent.
5. **`DAYOFWEEK` numbers Sunday as `0` under the default**, per the calendar
   tables and their worked examples, not the `EXTRACT` page's DECODE example
   [conflict].
6. **A bare `dayofweek`-style part in `DATEADD` is an error, not a fallthrough.**
   Snowflake knows the part but `DATEADD` does not accept it, so the rewrite
   reports `DATEADD does not support the 'dayofweek' date part` instead of
   leaking DataFusion's `Invalid function 'dateadd'`.

---

## 7b. Second phase: `DATE_PART(part FROM x)`, `DATETIME`, formats

Three fidelity gaps from the first cut are closed:

| Item | Before | After |
|---|---|---|
| `DATE_PART(<part> FROM <expr>)` | `sqlparser` rejected it (`Expected: ), found: FROM`) | a SQL-text normaliser rewrites it to `DATE_PART(<part>, <expr>)` before parsing; it understands `'…'`, `"…"`, `$$…$$`/`$tag$…$tag$`, `--` and `/* */` |
| `CAST(x AS DATETIME)` / `'…'::DATETIME` | planner error (`Unsupported SQL type DATETIME`) | mapped to `TIMESTAMP_NTZ`, as the docs' synonym rule says |
| `CAST(x AS TIME(p))` | planner error | mapped to `TO_TIME` |
| conversion `format` arguments | refused by design | implemented, with the session input-format parameters |
| output formats | not applied; timestamps hardcoded to 3 fractional digits | `DATE/TIME/TIMESTAMP*_OUTPUT_FORMAT` applied to JSON rendering, `FF` without a digit count following the column's precision |

A cast whose second argument is ambiguous is resolved in one place: for
`TO_TIMESTAMP_TZ(<string>, <second>)`, a second argument that parses as an IANA
zone is a zone, otherwise it is a format; when it is neither, the error names
both possibilities. The hidden offset column takes the same resolution (the
format is passed to the offset UDF, which is the only way to find the offset in
a custom layout).

## 8. Defects found in review, and what changed

A correctness/performance review of the first cut of this layer found thirteen
defects that the test suite did not catch. All are fixed here, each with a
regression test in `tests/connector/test_date_time_functions.py` and a
constructed-input reproduction below.

| # | Defect | Cause | Fix |
|---|---|---|---|
| 1 | `TO_TIMESTAMP`/`TO_DATE`/`TO_TIME` on text whose last six *bytes* split a multibyte character killed the request (worker panic, no SQL error) | `str::split_at(len - 6)` in the offset scan | scan the string on char boundaries; strict `HHMM` / `HH:MM` body check |
| 2 | `TIME_SLICE(date, <huge>, 'SECOND')` panicked (`TimeDelta::seconds out of bounds`) | caller-supplied length fed straight into `chrono::Duration` | `slice_length` bounded to `1..=1_000_000_000`, every duration built with `Duration::try_*` and added with `checked_add_signed` |
| 3 | `DATEADD(hour, 2, date_column)` answered `1970-01-01` typed DATE | the declared type was inherited from the DATE argument although the result is TIMESTAMP_NTZ | `promotes_date_to_timestamp` promotes the inherited DATE for the sub-day variant |
| 4 | `UPDATE tz_col = TO_TIMESTAMP_TZ(…)` stored the right instant with the row's **previous** offset | `insert_rewrite::is_offset_bearing` did not recognise the new conversions, so the stale hidden offset was reused | `dt_rewrite::tz_parts_from_snowflake` is consulted by the update/insert rewrites |
| 5 | `SELECT DISTINCT <col>, TO_TIMESTAMP_TZ(…)` failed to plan | the hidden offset was appended as `MIN(offset)` to a still-`DISTINCT` projection | `DISTINCT` is converted to `GROUP BY` first (as the timezone layer does) |
| 6 | bare `NULL` arguments were treated as **zero** (`DATEADD(day, NULL, x)` returned `x`), and `NULL` temporal arguments raised an internal error | Arrow's `NullArray::is_null(row)` is always `false` (the type is implicitly null), so every `is_null` guard missed `DataType::Null` | one `is_null_value` predicate used by every reader; `NULL` now propagates in all argument positions |
| 7 | `DATEADD(day, 1, d)` over N rows was O(N²): 1.07 s at 6.5k rows | `number_at` cast the whole argument array *inside* the per-row loop | concrete-type readers (integers, floats, decimals), cast only as a last resort |
| 8 | `TIMESTAMP_TZ_FROM_PARTS(…, '<zone>')` displayed `+0000` | the offset projection was emitted for only two of the three TZ-producing functions | `tz_parts` covers `sf_dt_timestamp_tz_from_parts` too |
| 9 | `CONVERT_TIMEZONE('PDT', …)` silently used the session zone | an unparseable zone fell back to `session_tz` | an invalid zone is an error naming the zone |
| 10 | `INSERT INTO tz_table SELECT <tz conversion>` was rejected | the offset column was named `__sf_offset_#<index>` rather than after the target | `rewrite_select_for_insert` decomposes the conversion to the target's hidden column |
| 11 | `TIME_SLICE(x, 0|−1, …)` returned NULL | out-of-range length only produced `None` | bounded length is an error, like Snowflake's "greater than or equal to 1" |
| 12 | `TO_DATE(TIME)` returned `1970-01-01`; `DATE_PART(year, TIME)` returned `1970` | a TIME was read as a wallclock on the epoch date | both are conversion/part errors |
| 13 | `DATEADD(NULL, 1, x)` leaked `Invalid function 'dateadd'` | a NULL part left the call unrewritten | the rewrite reports "requires a date part, not NULL" |

Two ordering constraints fell out of the fixes and are worth keeping in mind:

- `INSERT`/`UPDATE` run their hidden-offset rewrites **before** the statement
  level date/time rewrite. They must therefore recognise the Snowflake
  spellings (`TO_TIMESTAMP_TZ`, `TIMESTAMP_TZ_FROM_PARTS`, …) themselves, via
  `dt_rewrite::tz_parts_from_snowflake`. Running the date/time rewrite first
  instead is wrong: a `DATEADD(…, tz_column)` source has to stay visible to the
  timezone layer, which is the only one that can read the column's offset.
- `dt_rewrite` never appends its own hidden offset inside an `INSERT`, because
  the insert rewrite owns that column and names it after the target.

Known remaining gaps (deliberate, each with the reason):

- **Timestamp precision on a cast** — `CAST(x AS TIMESTAMP_NTZ(3))` keeps
  microsecond storage and the *rendering* truncates to the format's digits.
  The docs do not say whether a cast to a lower precision rounds or truncates
  [open]; truncation is what the format model does, and the value is never
  rounded up.
- **A TZ value nested inside a larger expression** (not a direct argument of a
  supported function, e.g. `CASE … THEN tz_col END`) still renders in the
  session zone: the offset column is added for a top-level projection and for a
  TZ argument of the family, not for a value buried in arbitrary arithmetic.
- **`INTERVAL` values** and `date + INTERVAL '1' DAY`: the emulator has no
  interval type [code]. `DATE ± integer` works.
- **Output formats** §7.1.


---

## 9. Second review pass: what it found and changed

A review of the previous section's commit (constructed inputs first, suite
second) found nine more defects; all are fixed with regression tests.

| # | Defect | Cause | Fix |
|---|---|---|---|
| 1 | `$$…$$` string literals were rewritten (`SELECT $$ DATE_PART(year FROM x) $$` came back as `… year , x …`) — silent corruption of a literal | the DATE_PART normaliser skipped quotes but not dollar quoting | the normaliser understands `$$…$$` / `$tag$…$tag$`, `--` and `/* */`, and copies all of them verbatim |
| 2 | an apostrophe in a *comment* disabled the `DATE_PART(part FROM x)` rewrite, so valid SQL failed with `Expected: ), found: FROM` | the `'` in `-- don't` opened a “string” that swallowed the real call | comments are lexical contexts now |
| 3 | an unquoted word in a format rendered as text (`MMMM` → `1111`, `MO` → `MO`) | every unrecognised character became a literal | `MMMM`, `MO`, `D`, `H24`, `H12`, `H`, `P`, `ME`, `S`, `UUUU` are implemented; any other unquoted *word* is an error, quoted text is literal, single letters stay legal |
| 4 | `FF` used the column precision instead of meaning `FF9`, and an input value without a fraction was rejected | bare `FF` defaulted to `digits.unwrap_or(precision)` and parsing required ≥1 digit | `FF` ≡ `FF9`; `FF0` is whole seconds; fractional seconds are optional on input (the separator goes with them) |
| 5 | `HH` behaved as `HH12` (23:45 rendered `11:45`) | wrong entry in the token table | `HH` is a synonym for `HH24`, `H` for `H24`, per the element table |
| 6 | `MON` rejected a full month name and `MMMM` rejected the abbreviation | fixed match width per token | names accept either form, longest match first |
| 7 | a format parameter with no element for its type produced `""`/`"::"` for every value in the session | validation only checked that *some* element existed | per-family validation (`has_date`/`has_time`) at `ALTER SESSION` |
| 8 | an invalid *explicit* format argument silently fell back to `AUTO` (`TO_DATE('2024-02-15','NOT-A-FORMAT')` succeeded) | the hoisted format cache used `.ok()` and dropped the error | the cache carries the error and reports it for every row |
| 9 | the output format was parsed per cell, and an input format per row | `RenderFormats`/`FormatArgument` were introduced in this pass | formats are parsed once per result (encoder) and once per call (UDFs, with a per-row fallback for a format *column*); 19,683 dates: custom format 0.05 s (was 0.11 s), `TO_DATE` with a session format 0.09 s (was 0.20 s) |

Also collapsed the duplicated session-argument count into one
`dt_udf::SESSION_ARGS`, and the normaliser no longer allocates a `String` per
input character.


---

## 10. Third phase: integration, and offsets for the whole family

### Merging `main`

`main` had moved to the stage/COPY INTO work (8 commits). The merge is
mechanical apart from two shared shapes — the statement pipeline (stage option
normalisation, then the date/time text normalisations, then the transient
rewrite) and `QueryResult` (both `date_time` and `extra`). It exposed one real
defect that arrived with stages: `stage::parse_text_command` tokenises *every*
statement before dispatch, and its tokenizer is not a SQL lexer, so a `'` inside
a comment (or a `$$…$$` literal) produced `unterminated quoted string in stage
command` for perfectly valid SQL. The detector now only tokenises a statement
whose first word is `PUT`/`GET`/`DESC`/`DESCRIBE`, and the tokenizer skips
comment runs while treating `file:///tmp/*.csv` as a path rather than a block
comment.

### `TIMESTAMP_TZ` through the rest of the family

Previously only `DATEADD`, `DATEDIFF`, `DATE_TRUNC`, `DATE_PART`/`EXTRACT`,
`TIMEZONE_HOUR/MINUTE` and `TO_CHAR` saw a TZ value's own offset; everything
else read the UTC instant. The timezone layer now substitutes each TZ argument
with `sf_tz_to_ntz(instant, offset)` (the wallclock in the value's zone) and,
for a function that returns the same kind, converts the result back with
`sf_tz_to_instant` and re-attaches the offset through `sf_tz_from_parts`:

| Function | Result |
|---|---|
| `ADD_MONTHS` | wallclock arithmetic, original offset kept |
| `LAST_DAY`, `NEXT_DAY`, `PREVIOUS_DAY` | DATE from the value's wallclock |
| `DAYNAME`, `MONTHNAME`, `MONTHS_BETWEEN` | from the value's wallclock |
| `TO_DATE`, `TO_TIME`, `TO_TIMESTAMP_NTZ` | the value's wallclock |
| `TO_TIMESTAMP_TZ` | the value itself (instant + offset) |

`TO_TIMESTAMP_LTZ` keeps the instant by definition, and the bare
`TO_TIMESTAMP` is left to the date/time layer, which resolves it through
`TIMESTAMP_TYPE_MAPPING`.

### Arrow: what a `TIMESTAMP_TZ` column looks like on the wire

Verified with `snowflake-connector-python` 5.2:

- `fetchall`/`fetchone` keep **each value's own offset** (`+02:00`, `+05:00`).
- `fetch_pandas_all` folds them into the session zone, because Arrow has one
  time zone per column. The payload itself is Snowflake's struct layout
  (`epoch`, `fraction`, `timezone` = offset minutes + 1440), so the offsets do
  reach the client; the driver's pandas conversion drops them.
- Shipping the column as Arrow *text* (which would keep the offsets in pandas)
  is **not viable**: the connector fails with `InterfaceError 252005: Failed to
  convert rows` when a field declares `logicalType=TIMESTAMP_TZ` but carries
  `Utf8`. The struct layout stays.


---

## 11. Fourth phase: merging the string layer, and one format model

`feat/string-functions` had moved 16 commits ahead and grown a second, chrono
based conversion layer (`sf_conv_to_date/to_time/try_to_timestamp`, its own
`chrono_format` translator, and a `TO_CHAR` that rendered dates with chrono
directives). Merging it left two implementations of the same functions; the
decision taken was that **this layer owns temporal conversion**, so:

- `str_convert` keeps `TO_BOOLEAN`/`TRY_TO_BOOLEAN` and `FORMAT_STRING_TEMPLATE`;
  its temporal conversions, `chrono_format`, `parse_date`, `parse_time` and
  `parse_timestamp_nanos` are gone, and `str_rewrite` no longer maps
  `TO_DATE`/`DATE`/`TO_TIME`/`TIME`/`TRY_TO_*` (they fall through to
  `dt_rewrite`, which owns the documented element set, the session input
  formats, the epoch-integer rule and the TZ offsets).
- `TO_CHAR`/`TO_VARCHAR` on a DATE, TIME or TIMESTAMP renders through
  `dt_format` with the Snowflake picture the caller wrote, and falls back to the
  documented default for the value's type. Numbers keep the string layer's
  dispatch (a numeric picture is still rejected rather than ignored).
- The merge also brought two behaviours worth keeping: literal escape decoding
  runs before every text-level normalisation (`str_lex::decode_literals`), and
  `str_lex::escape_literals` re-escapes backslashes at every `to_string()` →
  parse boundary.

The merge caught a genuine bug in this layer that its own tests had missed:
`FF<n>` parsing never scaled the digits to nanoseconds, so
`TRY_TO_TIMESTAMP('…00.123', '…SS.FF3')` produced 123 *nanoseconds* instead of
123 ms. Fractional parsing now scales by the digits actually consumed (`.1`
under `FF3` is 100 ms), truncates extra precision, and is pinned by a unit test.


---

## 12. Fifth phase: merging the numeric layer, and the cast boundary

`main` then absorbed `feat/number-functions`, which had also claimed part of the
cast path (`num_rewrite::normalize_temporal_type`: `TIMESTAMP_NTZ`/`DATETIME`
→ a plain `TIMESTAMP` cast, and a hard *"CAST to TIMESTAMP_LTZ is not
supported"* error). With this branch, that turned `CAST(… AS TIMESTAMP_LTZ)`
into a regression and gave `TIMESTAMP_NTZ` two different semantics.

The boundary is now explicit and enforced by a test:

| Cast | Owner | Behaviour |
|---|---|---|
| `TIMESTAMP_NTZ[(p)]`, `DATETIME[(p)]` | date/time layer | conversion with the session zone and epoch rules; `p` narrows the value, not just the rendering |
| `TIMESTAMP_LTZ` | date/time layer | conversion; the wallclock is read in the session zone |
| `TIMESTAMP_TZ` | `tz_rewrite` | keeps the hidden offset column |
| `TIME[(p)]` | date/time layer | conversion; `p` narrows the value |
| `NUMBER`/`NUMERIC`/`DECIMAL`, integer and float spellings | numeric layer | type normalisation and numeric semantics |

`num_rewrite` keeps only the numeric spellings; its unit test now asserts that
temporal casts pass through untouched and that a numeric cast still names the
numeric type.

Applying the cast precision to the *value* closed the last fidelity gap this
merge exposed: `CAST('…10:20:30.123456' AS TIMESTAMP_NTZ(3))` used to keep
microseconds in the typed (Arrow) fetch while the JSON rendering showed `.123`,
so the two fetch paths disagreed. The precision now travels with the cast as a
numeric second argument and truncates the value (the docs are silent on rounding
[open]; truncation matches what the format model does).
