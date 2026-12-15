# Date and time functions

What this emulator answers for Snowflake's date/time surface — the 25 pages
under `sql-reference/functions-date-time`, plus the conversion functions they
depend on (`TO_DATE`, `TO_TIME`, `TO_TIMESTAMP_*`, the `TRY_` variants and the
`DATE()`/`TIME()` constructors) — and why each answer is where it is.

Citations name their source:

- `[docs]` — read on `docs.snowflake.com`, page named. Pages are read as
  markdown through the repo's `snowflake-docs` skill (`.pi/skills/snowflake-docs`,
  `sf-doc`/`sf-index`), never scraped from the HTML shell.
- `[inferred]` — read off doc examples and implications, not a stated rule.
- `[open]` — not settled by the docs; needs a decision or a live probe.
- `[conflict]` — two doc statements disagree.

Docs were read through the repo's `snowflake-docs` skill
(`.pi/skills/snowflake-docs`, `sf-doc`/`sf-index`); every page below was read as
markdown, never scraped from the HTML shell.

Three product decisions shape the layer; §5 records each with its consequence:

1. Snowflake's **default** week semantics (`WEEK_START = 0`,
   `WEEK_OF_YEAR_POLICY = 0`) are what the emulator implements, and both are
   settable session parameters.
2. `TIMESTAMP_NTZ` / `TIMESTAMP_LTZ` **casts work** (`::TIMESTAMP_NTZ`,
   `CAST(x AS TIMESTAMP_LTZ)`).
3. Output **format parameters** (`DATE_OUTPUT_FORMAT`, `TIME_OUTPUT_FORMAT`,
   `TIMESTAMP_*_OUTPUT_FORMAT`) are out of scope; the picture comes from the
   caller or the documented default for the type.

---

## 1. The functions, and what the docs pin down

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
`23:59:59.999999999` is **not stated** [open] — see §5.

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
full part list of §1.9. Return type is NUMBER for all parts, including the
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
  `WEEK_OF_YEAR_POLICY`; `*_ISO` parts ignore both [docs] (§1.10).

**Named part functions** — `YEAR`, `YEAROFWEEK`, `YEAROFWEEKISO`, `DAY`,
`DAYOFMONTH`, `DAYOFWEEK`, `DAYOFWEEKISO`, `DAYOFYEAR`, `WEEK`, `WEEKOFYEAR`,
`WEEKISO`, `MONTH`, `QUARTER`, `HOUR`, `MINUTE`, `SECOND` [docs]. They are
1:1 with `DATE_PART(part, x)`. An INTERVAL argument there is refused, under
`002016 (22000) Function EXTRACT does not support INTERVAL argument type`,
because an interval exists only inside `date ± interval` arithmetic (§2.3).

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

**`DATE`/`TIMESTAMP`/`TIME` ± `INTERVAL`.** The literal is composed into the
same units live uses, and the components apply in one order whatever order the
literal wrote them in: months (clamped, which is `ADD_MONTHS` and not
`DATEADD(month, …)`), then whole days, then the sub-day seconds. A sub-day
component makes the answer a `TIMESTAMP_NTZ`, so `DATE '2024-01-01' + INTERVAL
'1 hour'` is `2024-01-01 01:00` and `… + INTERVAL '1 day'` stays a DATE. Each
amount rounds to its own unit before the units combine (`'1.5 days'` is two days,
`'1.5 hours'` two hours). The leading-field form is the exception: `INTERVAL '1'
day` promotes a DATE where `INTERVAL '1 day'` does not. Three literal spellings
are read: the comma-separated multi-unit form (`'1 year, 2 months'`), the
leading-field form (`INTERVAL '1' DAY`), and the range form (`'1-2' YEAR TO
MONTH`, `'1 02:03:04.5' DAY TO SECOND`, `'1:2' HOUR TO MINUTE`), where a range's
last field keeps its fraction. A space-separated multi-unit literal (`'1 day 2
hours'`) and an empty entry (`'1 day,'`) are syntax errors in live and are
`001003 (42000)` here. There is no interval *value* in Snowflake — no column
type, no comparison, no interval arithmetic — so the refusals are live's: a
standalone literal is `002132 (42601)`, an interval in any other operand
position (a comparison, a non-temporal addend, a date function's argument) is
`001044 (42P13)` naming the operator or function, the `EXTRACT` family takes
`002016 (22000)`, and a displacement beyond the timestamp range is
`100046 (22003)`. The docs state the literal grammar; the composition order, the
promotion, the range spellings and every refusal are measured on a live account.

**Date ± integer** (`date_expr + 1`, `date_expr - 4`) is a documented
DATE-only shorthand for adding days; "TIME and TIMESTAMP values don't yet
support simple arithmetic" [docs]. Whether it survives in the emulator depends
on DataFusion's `Date32 ± Int` support [open → verified in §4].

### 2.4 Truncation

**`DATE_TRUNC(part, expr)`** returns *the same type as the input* [docs] —
this is the concrete defect in today's build, where a DATE input comes back as
`timestamp_ntz`. Parts: the full `DATE_TRUNC` column of §1.9. `week` follows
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

**A `VARCHAR` where a date or timestamp is expected** is read as a
`TIMESTAMP_NTZ`: `ADD_MONTHS`, `DATEADD` (with its `TIMEADD`/`TIMESTAMPADD`
aliases), `DATEDIFF` (with `TIMEDIFF`/`TIMESTAMPDIFF`), `NEXT_DAY`,
`PREVIOUS_DAY`, `DAYNAME`, `MONTHNAME` and `CONVERT_TIMEZONE` (both forms)
accept one, and the result follows that cast — `ADD_MONTHS('2024-01-31', 1)` is
`2024-02-29 00:00:00` and `SYSTEM$TYPEOF` says `TIMESTAMP_NTZ(9)`, while
`ADD_MONTHS(DATE '2024-01-31', 1)` stays a DATE; `NEXT_DAY`/`PREVIOUS_DAY`
return DATE for any input. Nothing in
the docs states the cast; a live account is where it was read, and it decides
both the accept list and the result type. The reader is the one `TO_TIMESTAMP`
uses below, so a digit string is an epoch value whose unit the magnitude
selects (`DATEADD(day, 0, '1700000000')` is `2023-11-14 22:13:20`), an offset is
dropped rather than applied, and a string that does not parse is a conversion
error rather than NULL. The read follows `TIMESTAMP_INPUT_FORMAT` — under
`TIMESTAMP_INPUT_FORMAT = 'YYYY/MM/DD HH24:MI:SS'`,
`ADD_MONTHS('2024/02/01 00:00:00', 0)` is read and the date-only spelling is
refused, because the picture's time element has nothing to match — while
`DATE_INPUT_FORMAT` does not reach it. A `TIME` is never reached this way:
`DATEADD(hour, 1, '12:00:00')` fails on the timestamp read.

`LAST_DAY`, `DATE_TRUNC`, `EXTRACT` (and `DATE_PART`, `YEAR`, `MONTH`, `DAY`,
`DAYOFWEEK`, `WEEKOFYEAR`), `TIME_SLICE` and `MONTHS_BETWEEN` take DATE, TIME and
TIMESTAMP only. A `VARCHAR` there is `002016 (22000)`: "Function LAST_DAY does
not support VARCHAR(10) argument type". The emulator answers the same code and
SQL state at compile time, with a bare `VARCHAR` — arrow keeps no declared
width — and names the function live names, which is `EXTRACT` for
`MONTHS_BETWEEN` because that is what live reads its arguments through.

**An untyped `NULL` argument** is the result for the functions whose type comes
from their input: `DATEADD`, `ADD_MONTHS`, `DATEDIFF`, `DATE_TRUNC`, `LAST_DAY`,
`EXTRACT`/`DATE_PART` and `TIME_SLICE` answer the NULL type —
`SYSTEM$TYPEOF(DATEADD(day, 1, NULL))` is `NULL[LOB]` — and so does a NULL *part*
(`DATEADD(NULL, 1, d)`, `DATE_TRUNC(NULL, d)`, `LAST_DAY(d, NULL)`,
`TRUNC(d, NULL)`, `TIME_SLICE(d, 1, NULL)`). The functions that build a value of a
fixed type keep it: `TO_DATE(NULL)` is a DATE, `NEXT_DAY(NULL, 'mo')` a DATE,
`DAYNAME(NULL)` a VARCHAR. A *typed* NULL follows its own type, so
`DATEADD(day, 1, NULL::DATE)` is a DATE. `MONTHS_BETWEEN` is the exception again
— an untyped NULL there is `002016 (22000) Function EXTRACT does not support NULL
argument type`, which is live's own answer. The docs are silent on all of this;
a live account is where it was read.

The `format` argument is implemented for every conversion (see
[§2.5](#35-format-parameters) for the supported tokens). Precedence is:
explicit argument → the session input-format parameter → `AUTO`, and a format
argument wins over the integer-string epoch rule (a digit string parsed with
`'YYYYMMDD'` is a date, not an epoch value).

**`TO_DATE(x[, format])` / `DATE(x[, format])`** → DATE [docs]:

- string: parsed (default `DATE_INPUT_FORMAT = AUTO`), and a string in timestamp
  format keeps its date part — "The TO_DATE function accepts TIMESTAMP values
  and strings in TIMESTAMP format, but discards the time information" [docs];
- timestamp: date portion;
- string that *contains an integer*: interpreted by **magnitude** as
  seconds `< 31536000000`, milliseconds `≥ 31536000000`, microseconds
  `≥ 31536000000000`, nanoseconds `≥ 31536000000000000`, each measured from the
  Unix epoch, and **per row** when a column is involved [docs];
- NULL → NULL; anything else is a conversion error.

A variant source follows a different rule for each spelling (read off a live
account):

- `TO_DATE(variant)` and `CAST(variant AS DATE)` are the variant cast. A VARIANT
  holding a string "is a string conversion" [docs] and follows the VARCHAR rules
  above; one holding a DATE preserves it; a JSON null → NULL; a JSON number,
  boolean or container raises `100071 (22000)` `Failed to cast variant value … to
  DATE`, as does a VARIANT holding a TIME or TIMESTAMP — "Although TO_DATE
  accepts a TIMESTAMP value, it does not accept a TIMESTAMP value inside a
  VARIANT" [docs]. Only the one-argument spelling exists: `TO_DATE(variant,
  format)` is `000939 (22023)` `too many arguments for function … expected 1,
  got 2`.
- `DATE(variant[, format])` converts the variant's *text* as a VARCHAR: a JSON
  string loses its quotes, a JSON number is its digits (so `1` is the epoch
  string and answers `1970-01-01`), a JSON null → NULL, and a typed variant
  renders with its default type format. Unreadable text raises `100040 (22007)`
  `Date '…' is not recognized`; an explicit format that does not match raises
  `100097 (22007)` `Can't parse '…' as date with format '…'`.
- `TRY_TO_DATE(variant)` and `TRY_TO_DATE(variant, format)` are refused at
  compile time with `001065 (22023)` `Function TRY_CAST cannot be used with
  arguments of types VARIANT and DATE`, the same rule as `TRY_CAST`; cast the
  variant to `VARCHAR` first for the lenient string conversion.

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

**A text that does not parse** answers Snowflake's own error, naming the type it
read and the text as written: `100108 (22007) Time '25:00:00' is not
recognized`, `100040` for a DATE and `100035` for a TIMESTAMP — whether the text
arrives as a typed literal, a cast, a `TO_*` call or the implicit cast a date
function applies. A value that does not match an explicit format answers a
similar per-type error — `100097` for a date, `100136` for a time, `100096` for a
timestamp — `Can't parse '…' as date/time/timestamp with format '…'`. The TIME
grammar is `H:M[:S[.f]]`, trimmed, with `AM`/`PM`
honoured, a fraction truncated past the ninth digit, and a component outside
`00..=23`/`00..=59`/`00..=59` refused rather than renormalised; an all-digit text
is the epoch rule above. A typed `TIME '…'` is read by this conversion and not by
the planner's cast, which disagrees on `'12:00:60'`, `'120000'`, `' 12:00:00 '`
and `'0:0:0'`.

**`TRY_TO_DATE` / `TRY_TO_TIME` / `TRY_TO_TIMESTAMP*`** — identical arguments,
NULL on any conversion failure [docs]. `TRY_CAST(<string> AS DATE/TIME/TIMESTAMP*)`
uses the same readers and the same NULL-on-failure rule [docs:
`functions/try_cast`]: `'05-Mar-2016'`, `'1/2/2020'`, digit-string epoch values
and offset-bearing text read the same way, while invalid components such as
`'23:59:60'` and unreadable text answer NULL.

### 2.6 Current date/time

| Function | Returns | Notes |
|---|---|---|
| `CURRENT_DATE` / `CURRENT_DATE()` | DATE | session-timezone date [docs] |
| `CURRENT_TIME` / `CURRENT_TIME()` | TIME | alias `LOCALTIME`; no precision argument [backed] |
| `CURRENT_TIMESTAMP([precision])` / bare | **TIMESTAMP_LTZ** | ignores `TIMESTAMP_TYPE_MAPPING` [docs] |
| `LOCALTIMESTAMP([precision])` / bare | TIMESTAMP_LTZ | ANSI alias of the above [docs] |
| `GETDATE()`, `SYSTIMESTAMP()` | TIMESTAMP_LTZ | must have parentheses, no precision argument [backed] |
| `SYSDATE()` | **TIMESTAMP_NTZ** in UTC | "despite the name, not a DATE" [docs] |

Six context functions may be written without parentheses
(`sql-reference/functions-context`): `CURRENT_DATE`, `CURRENT_TIME`,
`CURRENT_TIMESTAMP`, `CURRENT_USER`, `LOCALTIME`, `LOCALTIMESTAMP`. Every other
one — `CURRENT_ROLE`, `CURRENT_DATABASE`, `GETDATE`, `SYSDATE`, … — is an
ordinary identifier there, so `SELECT CURRENT_ROLE` is `invalid identifier
'CURRENT_ROLE'` [docs]. This emulator answers the same six bare [backed]:
`sqlparser` already reads `CURRENT_DATE`/`CURRENT_TIME`/`CURRENT_TIMESTAMP` and
`LOCALTIME`/`LOCALTIMESTAMP` as niladic calls, and `engine/context_rewrite.rs`
turns the one word that does not — `CURRENT_USER` — into the call it stands for,
keeping the written spelling as the output column name. `LOCALTIME` becomes
`CURRENT_TIME`, so `LOCALTIME(3)` is refused exactly where `CURRENT_TIME(3)` is.
A quoted or qualified name is still the column: `"CURRENT_USER"` and
`t.CURRENT_USER` read it. The remaining names fail with the planner's wording
(`Schema error: No field named current_role`) rather than Snowflake's
`invalid identifier`.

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
- A VARCHAR `source_timestamp` in either form is read as `TIMESTAMP_NTZ`
  through the same reader as the other date/time functions (§2.5), so a
  written offset is dropped, a digit string is an epoch value, and
  `TIMESTAMP_INPUT_FORMAT` applies. The 2-arg form still produces its hidden
  offset column, taken from `target_tz` at the resulting instant.
- Zone names are IANA, **case-sensitive**, and must be quoted; abbreviations
  (`PDT`, `EST`) are not supported [docs].

The 2-arg form returns a *TZ* value, which in this emulator means two physical
columns (instant + offset) [code]; that is the one place the new layer must
cooperate with `tz_rewrite`'s hidden-offset machinery rather than just
registering a UDF (§3).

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
fails with `SET statement is not supported` [code] (
lists only `TIMEZONE` and `TIMESTAMP_TYPE_MAPPING`).

---

## 2. Design

Three new modules, mirroring the string layer, plus a small refactor of the
projection-naming helper the string layer introduced:

```
engine/dt_semantics.rs   part parsing + calendar/week rules + month arithmetic (pure, unit-tested)
engine/dt_udf.rs         ScalarUDFs, named sf_dt_*
engine/dt_rewrite.rs     Snowflake name/shape → sf_dt_* call, incl. CAST(TIMESTAMP_NTZ|LTZ)
engine/query_names.rs    (extracted from str_rewrite) keep the SQL the user wrote as the output column name
```

`dt_rewrite` runs **after** `tz_rewrite` ( order), so
`TIMESTAMP_TZ` column arithmetic keeps going through the offset-aware
`sf_tz_*` layer and only the remaining calls are rewritten. Every UDF is
registered in `engine/session.rs` next to `tz_udf`/`str_udf`.

### 3.1 `dt_semantics.rs`

- `Part` enum covering every row of §1.8, with `Part::parse(&str)`.
- `allowed_parts(function, part)` — the boolean table of §1.8, so an
  unsupported part is a rewrite-time error naming the function (Snowflake's own
  error is at planning time, but a clear message beats a UDF panic).
- Week helpers under explicit `WeekPolicy { start, of_year_policy }`:
  `day_of_week`, `week_of_year`, `year_of_week`, `trunc_to_week`,
  `last_day_of_week`, `week_diff`.
- Month helpers: `add_months(date, n, preserve_end_of_month)`,
  `months_between(a, b)` with the 31-day rule.
- `epoch` conversions shared by `epoch_*` parts and the integer-string
  magnitude rule of §1.5 (`unit_from_magnitude`).

### 3.2 `dt_udf.rs`

One `ScalarUDFImpl` over a `DtFunction` enum, exactly like `TzUdf`. Return types are computed from argument types where
Snowflake's result type follows the input:

| UDF | Return type |
|---|---|
| `sf_dt_date_from_parts` | `Date32` |
| `sf_dt_time_from_parts` | `Time64(ns)` |
| `sf_dt_timestamp_{ntz,ltz,tz}_from_parts` | matching `Timestamp(ns, …)` |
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
| `sf_dt_to_timestamp_{ntz,ltz,tz}` (+ `try_`) | matching timestamp type, in nanoseconds |
| `sf_dt_convert_timezone_ntz` | `Timestamp(ns, None)` |
| `sf_dt_tz_convert` (2-arg `CONVERT_TIMEZONE`) | `Timestamp(ns, UTC)` |
| `sf_dt_tz_offset` | `Int64` (minutes east of UTC; feeds the hidden offset column) |
| `sf_dt_now_ntz` (`SYSDATE`) | `Timestamp(ns, None)` |

`CURRENT_TIMESTAMP`/`GETDATE`/`SYSTIMESTAMP`/`LOCALTIMESTAMP` keep
DataFusion's `now()`-based expression, but are rewritten to a distinct UDF name
so `declared_expression` can declare
`SnowflakeType::TimestampLtz`; the arrow type alone cannot distinguish LTZ from
TZ [code].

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
- A text-to-`DATE` cast reads `DATE_INPUT_FORMAT`'s AUTO grammar: `json_rewrite`
  emits `TO_DATE` for a text literal or a text-typed column, which this pass
  turns into `sf_dt_to_date`. That accepts a one-digit component where Arrow's
  string-to-date cast does not. A variant operand of `DATE(…)` is rewritten to
  its text (`sf_json_text`) first, while the `TO_DATE(variant)` variant cast
  keeps the JSON cast, and a timestamp operand keeps its own path —
  `CAST(TIMESTAMP_TZ AS DATE)` still takes the date of the value's own offset.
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

## 3. What this layer does not do

- An INTERVAL **value**: Snowflake has no interval data type either (a column
  cannot hold one), so `INTERVAL '…'` is only ever the right-hand operand of
  date/time arithmetic. See §2.3 for what that arithmetic answers — it is
  implemented, but the literal itself is refused.
- `VARIANT` inputs to `TO_TIME`/`TO_TIMESTAMP` (the JSON layer owns VARIANT
  representation; a VARIANT-to-timestamp conversion is a separate boundary).
  The DATE conversions are covered in §2.5.
- Output formats (§5).
- `LAST_SUCCESSFUL_SCHEDULED_TIME` / `SCHEDULED_TIME` (task-scheduling context
  functions; there are no tasks in the emulator).
- Non-default `WEEK_START` for `TIME_SLICE` week alignment beyond what the
  parameter already implies.

---

## 4. Test coverage

Three layers, and each catches a different defect:

1. **`dt_semantics` unit tests** — part aliases, `DATE_FROM_PARTS` zero/negative
   normalisation (`2004, 0, 1` → `2003-12-01`), `MONTHS_BETWEEN` exceptions, ISO
   week boundaries around 2016-12-30 and 2017-01-02, `TIME_SLICE` alignment.
2. **`tests/connector/test_date_time_functions.py`** — the documented examples
   with their exact values *and* exact wire types, against a live emulator. This
   is the only layer that sees what `cursor.description` declares.
3. **`tests/it/functions.rs`** — a one-line table entry for a behaviour that
   needs no wire assertion.

---

## 5. Locked decisions

1. **Week parameters are settable, formats are not.** `WEEK_START` and
   `WEEK_OF_YEAR_POLICY` change *values*, so without them half the family is
   wrong; `*_OUTPUT_FORMAT` changes only the rendered string, and the drivers
   already receive typed values, so those stay out of scope.
2. **`TO_TIMESTAMP_NTZ` drops a written offset** instead of converting to UTC.
   That is the only reading consistent with the `DATE_PART` epoch example
   (`…T23:39:20.123-07:00` → wallclock `23:39:20.123`, epoch `1712619560`). A
   write converts the same way: a value stored into a `TIMESTAMP_NTZ` column goes
   through this conversion rather than the planner's own string-to-timestamp
   cast, which would apply the offset. A `TIMESTAMP_TZ` **value** keeps the
   wallclock of its own offset on every write path (`INSERT`, `UPDATE`, `MERGE`),
   through the same `sf_tz_to_ntz` pair the query path uses — with the one
   limitation the tz layer already has for reads: the offset is only found for a
   relation the statement reads alone, so a `TIMESTAMP_TZ` column of a **joined**
   relation renders in the session zone (the same joined `CAST`/`TO_TIMESTAMP_NTZ`
   in a `SELECT` does too).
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
7. **Every timestamp precision is stored as microseconds.** `DATE` and
   `TIMESTAMP` accept years 0001–9999 (the range `sql-reference/data-types-datetime`
   recommends; a live account also answers years outside it), and an `i64`
   nanosecond count only spans 1677-09-21 to 2262-04-11 — the range arrow's
   `Timestamp(Nanosecond, _)` is defined by. Microseconds span about ±292 000
   years, so the documented range fits at every precision,
   `TIMESTAMP_NTZ`/`TIMESTAMP_LTZ`/`TIMESTAMP_TZ` alike. The cost is the seventh
   to ninth fractional digits: they are stored as zero where live keeps them
   (`TO_VARCHAR(…, '…FF9')` prints `.123456000` for `.123456789`). The
   *declared* precision is untouched, so `DESCRIBE` and `cursor.description`
   still report `TIMESTAMP_NTZ(9)`, `SYSTEM$TYPEOF` still answers
   `TIMESTAMP_NTZ(9)[SB16]` (and `[SB8]` up to 7), and the wire still carries
   `(epoch, fraction)` — the same 16-byte split live's `SB16` uses, which is why
   a nanosecond-precision column still reaches a driver as `timestamp[ns]`.
   `TIME` is a time of day, not an instant, so it stays a nanosecond column and
   keeps all nine digits.

---



## 6. Boundaries with the other layers

Three layers touch temporal values, and which one owns a given shape is a
decision, not an accident. A shape that two layers both claim is where the
regressions come from.

### 8.1 Cast ownership

| Cast | Owner | Behaviour |
|---|---|---|
| `TIMESTAMP_NTZ[(p)]`, `DATETIME[(p)]` | this layer | conversion with the session zone and epoch rules; `p` narrows the value, not just the rendering |
| `TIMESTAMP_LTZ` | this layer | conversion; the wallclock is read in the session zone |
| `TIMESTAMP_TZ` | `tz_rewrite` | keeps the hidden offset column |
| `TIME[(p)]` | this layer | conversion; `p` narrows the value |
| `NUMBER`/`NUMERIC`/`DECIMAL`, integer and float spellings | numeric layer | type normalisation and numeric semantics |

`num_rewrite` keeps only the numeric spellings, and asserts in a unit test that
temporal casts pass through untouched.

### 8.2 Conversion and formatting

This layer owns temporal conversion: the documented element set, the session
input formats, the epoch-integer rule and the TZ offsets. `str_convert` keeps
`TO_BOOLEAN`/`TRY_TO_BOOLEAN` and `FORMAT_STRING_TEMPLATE`, and does not map
`TO_DATE`/`DATE`/`TO_TIME`/`TIME`/`TRY_TO_*`. `TO_CHAR`/`TO_VARCHAR` on a DATE,
TIME or TIMESTAMP renders through `dt_format` with the picture the caller wrote,
falling back to the documented default for the value's type; a *numeric* picture
is rejected rather than ignored.

Two invariants hold across the text boundary, and both come from `str_lex`:
literal escape decoding runs before every text-level normalisation, and
`escape_quoted` re-escapes backslashes at every `to_string()` → parse boundary.

### 8.3 `TIMESTAMP_TZ` through the rest of the family

Only `DATEADD`, `DATEDIFF`, `DATE_TRUNC`, `DATE_PART`/`EXTRACT`,
`TIMEZONE_HOUR`/`MINUTE` and `TO_CHAR` can read a TZ value's own offset. For the
rest, `tz_rewrite` substitutes each TZ argument with `sf_tz_to_ntz(instant,
offset)` — the wallclock in the value's own zone — and, when the function returns
the same kind, converts the result back with `sf_tz_to_instant` and re-attaches
the offset through `sf_tz_from_parts`:

| Function | Result |
|---|---|
| `ADD_MONTHS` | wallclock arithmetic, original offset kept |
| `LAST_DAY`, `NEXT_DAY`, `PREVIOUS_DAY` | DATE from the value's wallclock |
| `DAYNAME`, `MONTHNAME`, `MONTHS_BETWEEN` | from the value's wallclock |
| `TO_DATE`, `TO_TIME`, `TO_TIMESTAMP_NTZ` | the value's wallclock |
| `TO_TIMESTAMP_TZ` | the value itself (instant + offset) |

`TO_TIMESTAMP_LTZ` keeps the instant by definition, and a bare `TO_TIMESTAMP` is
resolved through `TIMESTAMP_TYPE_MAPPING`.

### 8.4 What a `TIMESTAMP_TZ` column looks like on the wire

- `fetchall`/`fetchone` keep **each value's own offset**.
- `fetch_pandas_all` folds them into the session zone, because Arrow has one
  time zone per column. The payload is Snowflake's struct layout (`epoch`,
  `fraction`, `timezone` = offset minutes + 1440), so the offsets do reach the
  client; the driver's pandas conversion drops them.
- Shipping the column as Arrow *text* to keep the offsets in pandas is not
  viable: the connector fails with `InterfaceError 252005: Failed to convert
  rows` when a field declares `logicalType=TIMESTAMP_TZ` and carries `Utf8`. The
  struct layout stays.

### 8.5 Integration constraints

- `INSERT`/`UPDATE` run their hidden-offset rewrites **before** the statement
  level date/time rewrite, so they must recognise the Snowflake spellings
  (`TO_TIMESTAMP_TZ`, `TIMESTAMP_TZ_FROM_PARTS`, …) themselves through
  `dt_rewrite::tz_parts_from_snowflake`. Running the date/time rewrite first is
  wrong: a `DATEADD(…, tz_column)` source has to stay visible to the timezone
  layer, the only one that can read the column's offset.
- `dt_rewrite` never appends its own hidden offset inside an `INSERT`, because
  the insert rewrite owns that column and names it after the target.

### 8.6 Known gaps

- **Timestamp precision on a cast** — `CAST(x AS TIMESTAMP_NTZ(3))` truncates to
  the format's digits. The docs do not say whether a cast to a lower precision
  rounds or truncates, and truncation is what the format model does; a value is
  never rounded up.
- **A TZ value nested inside a larger expression** (not a direct argument of a
  supported function, e.g. `CASE … THEN tz_col END`) renders in the session zone:
  the offset column is added for a top-level projection and for a TZ argument of
  the family, not for a value buried in arbitrary arithmetic.
- **An interval outside date arithmetic keeps the value refusal.** Handed to a
  function outside the date/time and `EXTRACT` families
  (`TO_VARCHAR(INTERVAL '1 day')`) it answers `002132` where live answers
  `001007 (22023)`, and a refusal raised by a rewritten call names the rewritten
  function — `TRUNC('abc', 'year')` reports `DATE_TRUNC`. A leading-field
  year-month overflow answers `100046 (22003)` where live has its own
  `260011 (2200U)`, and `INTERVAL '1' day` applied to a `TIME` answers a promoted
  value where live refuses with `001044`.
- **Timestamp/time subtraction is refused by name.** `timestamp - timestamp`
  and `time - time` plan to an Arrow `Duration` / `Interval`, which has no
  Snowflake representation here, so they answer `001001 (0A000) Unsupported
  feature: Arrow type … has no Snowflake representation` instead of rendering
  `PT86400S`. Snowflake's interval value type is not modelled.
- **`DATEADD(hour, 2147483648, …)` answers `252005`.** Live refuses the amount
  itself with `100039 (22003)`; this engine computes the shift and the encoder
  then rejects the resulting year. The interval spelling of the same amount is
  `100046` on both.
- **A year past 9999 is produced but not parsed back.** `DATEADD(year, 1, DATE
  '9999-12-31')` is `10000-12-31`, but the AUTO input format reads four-digit
  years, so `TO_TIMESTAMP_NTZ('10000-01-01')` fails where live converts it.
  Reading a five-or-more-digit year is a parser change, not a storage one.
- **An Arrow result degrades to `timestamp[us]` when a value leaves the
  nanosecond range.** A driver builds `timestamp[ns]` from a nanosecond-precision
  column, and `fetch_arrow_all` of a column holding year 1 comes back as
  `timestamp[us]` — the same downgrade live's driver makes, and lossless here
  because the value has no sub-microsecond digit to lose. Live *errors* in that
  case instead ("the total number of nanoseconds … overflows int64 range") only
  when the value does carry one, which this storage cannot.
- **`epoch_nanosecond` and a `nanosecond` `DATEDIFF` are `NUMBER(38,0)`.** A
  year-1 nanosecond count (about -6.2e19) leaves `i64`, and live answers it in
  full; the component and difference functions return an arrow `Decimal128`
  rather than a narrowed integer. `DATE_PART(epoch_nanosecond, …)` on a value
  with a sub-microsecond digit differs in that digit, because the value lost it.
- **A text operand compared with a date or timestamp is read by this layer.**
  `ts > '1500-01-01'`, `BETWEEN` and `IN (…)` become an explicit cast to the
  column's own type, which `dt_rewrite` then converts; arrow's own coercion would
  build a nanosecond literal, which cannot represent 1500. Only a text *literal*
  is converted, and only when the other side's column type resolves — a text
  *column* compared with a timestamp keeps arrow's coercion, as does a bare
  column name that two joined relations spell with different types.
- **`TO_VARCHAR` of a `TIMESTAMP_LTZ` renders the stored instant**, not the
  wallclock in the session zone, so `TO_TIMESTAMP_LTZ('0001-01-01 00:00:00')` at
  `TIMEZONE = 'America/Los_Angeles'` prints `0001-01-01 07:52:58` where live
  prints `0001-01-01 00:00:00.000 -0752`. The *value* is right (the same instant,
  and the local-mean-time offset live uses); the rendering ignores the zone.
