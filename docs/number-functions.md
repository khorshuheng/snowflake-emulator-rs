# Number functions: the full Snowflake numeric surface

Research + implementation plan for making this emulator answer Snowflake's
numeric functions, numeric literals and numeric operators correctly.

Sources and evidence markers used throughout:

- **[code]** — verified by reading this repository (file:line given), at
  `main` @ `a28f529`.
- **[df]** — verified by reading the vendored DataFusion 55.2.0 /
  arrow 59.3.2 sources (`~/.cargo/registry/src/*/datafusion-functions-55.2.0/src`
  and `arrow-array-59.3.2/src`).
- **[docs]** — verified on `docs.snowflake.com` (page named; every page cited
  was fetched with `.pi/skills/snowflake-docs/scripts/sf-doc` and read, not
  recalled).
- **[docs-archive]** — verified on a `web.archive.org` snapshot of the same
  page, dated in the citation. Snowflake has quietly *removed* statements from
  its docs (`LN`'s domain error, the exact `ROUND`/`CEIL`/`FLOOR`/`TRUNC`
  return types), so the archived page is the only place the rule still exists.
- **[typedoc]** — a type quoted from a doc example that prints
  `SYSTEM$TYPEOF(...)`. The docs almost never state a function's return type in
  prose; the `SYSTEM$TYPEOF` examples (`sql-reference/functions/system_typeof`,
  `sql-reference/data-type-conversion`, `sql-reference/data-types-user-defined`)
  are the only place they state a literal's or an expression's type, so every
  such value below is quoted from one of those examples.
- **[probe]** — observed by running this repository's
  `target/debug/snowflake-emulator` and querying it over the wire protocol with
  `snowflake-connector-python`; the exact SQL and result is quoted.
- **[inferred]** — read off doc examples/implications, not a stated rule.
- **[open]** — not settled by the docs; needs a decision or a live probe.

Scope. The whole `functions-numeric` category is in scope (**35 rows / 37
callable names**), plus everything the category silently depends on: the
arithmetic-operator precision/scale model (`operators-arithmetic`), numeric
literal typing (`data-types-numeric` §Numeric constants), FLOAT special values
(`'NaN'`/`'inf'`) and the `DECFLOAT` type. Neighbouring surfaces that a numeric
layer must own are listed in §2.3 but planned separately (§9 phases 6–7):
`TO_NUMBER`/`TO_DECIMAL`/`TO_DECFLOAT`, `IS_INTEGER`/`IS_DECIMAL`/`IS_NUMERIC`,
aggregate result typing, `NORMAL`/`UNIFORM`, and the bitwise expression
functions.

The headline finding, and the reason this document leads with the literal and
operator layer rather than a function list:

| implementation strategy | names | share |
|---|---|---|
| maps straight onto a DataFusion built-in | 26 | 70% |
| **maps onto a built-in but with different semantics** | 4 | 11% |
| needs a custom UDF | 6 | 16% |
| needs an AST rewrite / planner work-around | 1 (`TRUNCATE`) + 4 arity forms | — |
| **out-of-scope name** | 0 | 0% |

73% of the *names* are already wired. That number is misleading in the same way
it is misleading for strings: the built-ins sit on top of an arithmetic layer
whose typing, scale propagation and overflow behaviour are DataFusion's, not
Snowflake's, and every one of those 27 names inherits the difference. Section 4
is therefore longer than section 5.

The emulator is pre-release with no deployed data, so — exactly as with
`semi-structured-types.md` and the sibling `docs/string-functions.md` plan
(branch `feat/string-functions`) — Snowflake fidelity is the only criterion. No
compatibility constraint applies to choosing names, error behaviour, or which
built-ins get overridden.

---

## 1. Where the emulator stands today

### 1.1 Existing pieces [code]

| Piece | Location |
|---|---|
| Session config, incl. `parse_float_as_decimal = true` | `engine/session.rs:146-159` (`:154`) |
| UDF registration (only two modules today: `tz_udf`, `json_udf`) | `engine/session.rs:175-180` |
| `SnowflakeType::Integer` → `Decimal128(38,0)`; `Number{p,s}` → `Decimal128(p,s)` | `model/types.rs:290-297` |
| DDL-side SQL type parsing (handles `NUMBER(p,s)` from the parser's `Custom` node) | `model/types.rs:63`, `:148`, `:468` |
| `ResultColumn::from_arrow` — Arrow type → wire type, precision, scale | `model/types.rs:693-745` |
| `ResultColumn::from_declared_named` — declared type → wire type | `model/types.rs:761-800`, `precision_scale` at `:412` |
| `Engine::result_columns` — the only place metadata is decided | `engine/mod.rs:1011-1040` |
| `declared_expression` — consults `json_udf::function_type` only | `engine/mod.rs:1089-1111` |
| AST visitors already wired (JSON, FLATTEN, TZ) | `engine/mod.rs:1198-1302`, `:1720` |
| Name-keyed AST function dispatch (closest analogue for numeric rewrites) | `engine/tz_rewrite.rs:377-461` |
| Temporal `DATE_TRUNC` implementation | `engine/tz_rewrite.rs:399-415`, `engine/tz_udf.rs:43` |
| Late, unquoted SQL-text rewrite pass (**do not extend**) | `engine/mod.rs:3335` |
| End-to-end pytest over the real wire protocol | `tests/connector/conftest.py:76-140` |

### 1.2 Behavioural baseline today [probe]

A case-insensitive grep of the crate for `DIV0 ROUND TRUNC CEIL FLOOR MOD SIGN
WIDTH_BUCKET FACTORIAL` finds **no numeric layer**: the only hit outside
`DATE_TRUNC` is the unrelated `"TRUNCATE on a non-Delta table"` message
(`engine/mod.rs:198`). Every numeric call is whatever DataFusion's builtin registry
resolves the name to, and every numeric *operator* is DataFusion's decimal
kernel.

| Operation | Current outcome | Snowflake |
|---|---|---|
| `SELECT 1/2` | `0` (integer division; reports `NUMBER(38,0)`, Snowflake `NUMBER(7,6)`) | `0.500000` |
| `SELECT 7/2` | `3` | `3.500000` |
| `SELECT 1/0` | error `100132 / 42000` "Arrow error: Divide by zero error" | error `100051 / 22012` "Division by zero" |
| `SELECT 10.1/2.1` | `4.80952` (`NUMBER(8,5)`) | `4.8095238` (`NUMBER(?,7)`) |
| `SELECT 10.001/0.001` | `10001.0000000` (s7) | `10001.000000000` (s9) |
| `SELECT 0.1/0.0000000000001` | s5 | s7 |
| `SELECT 0.1*0.0000000000001` | `1E-14` (s14) | `0.0000000000000` (s13) |
| `SELECT 3.14::DECIMAL(10,2) * 2` | `6.28` (`NUMBER(31,2)`) | `NUMBER(38,2)` |
| `SELECT ROUND(135.135)` | `135`, p6 | scale 0, precision "large enough" |
| `SELECT ROUND(33.33, -1)` | `30`, s0 | `30`, s0 — **same** |
| `SELECT ROUND(2.5, 0, 'HALF_TO_EVEN')` | **arity error** (round takes 2) | `2` |
| `SELECT ROUND(EXPR => 2.5, SCALE => 0)` | "does not support named arguments" | `3` |
| `SELECT TRUNC(-9.6)` | `-9.0` (`NUMBER(2,1)`) | `-9` (`NUMBER(2,0)`) |
| `SELECT TRUNC(135.135, -2)` | `100.000` (s3) | `100` (s0) |
| `SELECT TRUNC('2024-01-15'::DATE, 'MONTH')` | **signature mismatch** | works (temporal overload) |
| `SELECT TRUNCATE(3.14, 1)` | "Invalid function 'truncate'" | `3.1` |
| `SELECT CEIL(135.135, 1)` | "CEIL with scale is not supported" | `135.2` |
| `SELECT FLOOR(135.135, -2)` | coercion failure | `100` |
| `SELECT MOD(3,2)` | "Invalid function 'mod'" | `1`; `5 % 2` → `1` — **operator works** |
| `SELECT -3 % 2` | `-1` | `-1` — **same** |
| `SELECT 4.5 % 1.2` | `0.9` (s1) | `0.9` — **same** |
| `SELECT SIGN(5)` | "Invalid function 'sign'" (`signum` exists, returns Float64) | `1` |
| `SELECT SQUARE(3.15)` | "Invalid function 'square'" | `9.9225` (FLOAT) |
| `SELECT DIV0(1,0)` / `DIV0NULL(1,NULL)` | "Invalid function" | `0.000000` |
| `SELECT WIDTH_BUCKET(290000, 200000, 600000, 4)` | "Invalid function" | `2` |
| `SELECT FACTORIAL(20)` | `2432902008176640000` | same |
| `SELECT FACTORIAL(21)` | **i64 overflow error** | `51090942171709440000` |
| `SELECT LOG(2,8)` | `3.0` | `3` — **same** |
| `SELECT LOG(10)` | `1.0` | **error** — `LOG` requires two arguments |
| `SELECT LOG(1,10)` | `inf` | **error** ("base is 1 or ≤ 0") |
| `SELECT LOG(-2,10)` | `nan` | **error** (base ≤ 0) |
| `SELECT SQRT(-1)` | error "cannot take square root of a negative number" | error (docs: "non-negative") |
| `SELECT LN(0)` / `LN(-1)` | `-inf` / `nan` | **error** [docs-archive: `functions/ln`, 2020] |
| `SELECT ACOS(2)` / `ASIN(2)` / `ATANH(1)` / `COT(0)` | `nan`/`nan`/`inf`/`inf` | undocumented **[open]** |
| `SELECT CBRT(-10)`, `EXP(1)`, `POW(2,3)`, `SQRT(2)`, `PI()`, all 17 trig | correct values, wire type `real` | FLOAT — **same** |
| `SELECT ABS(-2)` | `2` (`NUMBER(38,0)`) | same type as input ⇒ `NUMBER(1,0)` **[inferred]** |
| `SELECT ABS(-9223372036854775808)` | **i64 overflow error** | `9223372036854775808` (`NUMBER(19,0)`) |
| `SELECT 1e3` | **`1`** (`Decimal128(1000,1,-3)`) | `1000`, `NUMBER(4,0)` [typedoc rule] |
| `SELECT 1e10` | **`1`** | `10000000000`, `NUMBER(11,0)` [typedoc] |
| `SELECT 1.5e3` / `1E2` | `15` / `1` | `1500` / `100` |
| `SELECT 1e308` | planner error "Decimal scale -308 exceeds the minimum supported scale: -128" | `1e308` (FLOAT) |
| `SELECT 1::NUMBER(3,2)` / `CAST(1 AS NUMBER(3,2))` | "Unsupported SQL type NUMBER(3, 2)" | `1.00` |
| `SELECT 999999999999999999999999999999999999999` (39 digits) | `Decimal256`, wire type **`text`** | error, "Number out of representable range" |
| `SELECT 'NaN'::FLOAT = 'NaN'::FLOAT` | `TRUE` | `TRUE` — **correct value** (§4.8) |
| `SELECT 'NaN'::FLOAT > 1.0::FLOAT` / `ACOS(2) > 1.0::FLOAT` | `TRUE` | `TRUE` — **correct value** (§4.8) |
| `SELECT LN(-1) > 1.0::FLOAT` | **`FALSE`** (`LN(-1)` is a *negative* NaN) | `TRUE` — every NaN is greatest |
| `SELECT CAST('abc' AS FLOAT)` | `100132` "Optimizer rule 'simplify_expressions' failed" | conversion error |
| `SELECT SUM(a)` on `NUMBER(10,2)` | `NUMBER(20,2)` | `NUMBER(38,2)` |
| `SELECT AVG(b)` on `NUMBER(38,0)` | `2.5000` (s4) | `2.500000` (6 dp) **[inferred]** |

### 1.3 Structural findings that constrain the design [code]

1. **Integer literals are `Int64`; Snowflake types them `NUMBER(digits, 0)`.**
   The docs state literal types only through `SYSTEM$TYPEOF`: `1` is
   `NUMBER(1,0)`, `10000` is `NUMBER(5,0)`, `12.3` is `NUMBER(3,1)`, and
   `1e10` is `NUMBER(11,0)` [typedoc: `functions/system_typeof`,
   `data-type-conversion`]. A table column of type `INT` is `NUMBER(38,0)`
   (`SnowflakeType::Integer` → `Decimal128(38,0)`, `model/types.rs:290`), but a
   *literal* carries only as much precision as its digits. The emulator types
   the literal `Int64` and then reports precision 38, so it is wrong twice:
   every integer expression is limited to ±2^63 and `/` is integer division,
   and `SELECT 1` reports `NUMBER(38,0)` where Snowflake reports `NUMBER(1,0)`.
   This single mismatch explains `SELECT 1/2`, `SELECT 7/2`,
   `ABS(-9223372036854775808)` and the `SELECT 1` metadata; two neighbouring
   failures (`FACTORIAL(21)`, `1e308`) come from the same literal/typing layer
   and are fixed in the same phase. It is the highest-value fix in the whole
   plan and also the most invasive (§9 phase 1).
2. **`CEIL`/`FLOOR` with a scale never reach the function registry.**
   `CEIL(x, 1)` parses to `SQLExpr::Ceil { field: Scale(_) }`, and the SQL
   planner rejects it before function resolution
   (`datafusion-sql-55.2.0/src/expr/mod.rs:598-620`). Registering a UDF named
   `ceil` cannot fix this: the failure is upstream. A rewrite is required.
3. **Named function arguments are rejected.** `ROUND(EXPR => …, SCALE => …)`
   fails in `sql_function_to_expr` ("does not support named arguments"), which
   is why the documented 3-argument and named forms of `ROUND` are unreachable.
   Rewrite to positional before planning.
4. **`NUMBER(p,s)` in a *cast* is rejected by DataFusion's planner.** The
   Snowflake dialect yields `DataType::Custom` for `NUMBER`, and
   `convert_data_type_to_field` only maps `Decimal`/`Numeric`/`Dec`
   (`datafusion-sql-55.2.0/src/planner.rs:787-800`). `SnowflakeType::from_custom`
   (`model/types.rs:148`) handles it for DDL, which is why
   `CREATE TABLE t (x NUMBER(3,2))` works and `x::NUMBER(3,2)` does not. Until
   this is rewritten, numeric tests cannot even name a typed operand.
5. **`TRUNC` is overloaded and the numeric form must not swallow the temporal
   one.** `DATE_TRUNC(part, ts)` is implemented (`tz_rewrite.rs:399-415`), but
   `TRUNC(date)` / `TRUNC(date, 'MONTH')` is not, and today it fails with a
   DataFusion signature error. The documented numeric form has one required and
   one optional argument; the temporal form has two required arguments, so
   arity alone is ambiguous at two arguments — the rewrite must dispatch on
   argument type (or on whether argument 2 is a string literal).
6. **`register_udf` overwrites, so shadowing is possible but useless here.**
   `datafusion-55.2.0/src/execution/context/mod.rs:1634` discards the previous
   registration. Shadowing `round`/`trunc` would still not reach the
   `Ceil`/`Floor`/named-argument paths (findings 2 and 3), so the shadowing
   option buys inconsistency, not coverage. Same conclusion as the string plan.
7. **`rewrite_session_functions` is a trap.** `engine/mod.rs:3335` is a raw,
   non-quote-aware substring replace. Any numeric rewrite added there inherits
   that bug. Use the AST layer.
8. **Result metadata has no numeric arm.** `declared_expression`
   (`engine/mod.rs:1089-1111`) consults `json_udf::function_type` and nothing
   else, so every numeric expression falls back to
   `ResultColumn::from_arrow`, which trusts Arrow's precision/scale
   (`model/types.rs:693-745`). See §7.
9. **`parse_float_as_decimal = true`** (`engine/session.rs:154`) is right for
   `1.0` (Snowflake: `NUMBER(2,1)`) and wrong for `1e3`, which becomes
   `Decimal128(precision 1, scale -3)` — a type Arrow cannot represent, hence
   the wrong value and the `1e308` planner error. See §4.4.
10. **No decimal range enforcement exists.** `validate_text_length`
    (`model/types.rs:446`) and `validate_binary_length` (`:457`) exist;
    `parse_number_type` (`:468`) validates only the *declaration*. Nothing
    rejects a value that overflows `NUMBER(p,s)` on insert or cast.

---

## 2. The surface

### 2.1 `functions-numeric` [docs]

Counted from the category page's six sub-tables.

| Subcategory | rows | names | notes |
|---|---|---|---|
| Arithmetic | 2 | 2 | `DIV0`, `DIV0NULL` |
| Rounding and Truncation | 7 | **8** | `TRUNCATE` and `TRUNC` are one row, two names |
| Exponent and Root | 6 | **7** | `POW` and `POWER` are one row, two names |
| Logarithmic | 2 | 2 | `LN`, `LOG` |
| Trigonometric | 17 | 17 | |
| Other | 1 | 1 | `WIDTH_BUCKET` |
| **total** | **35** | **37** | |

Alias collapses: `TRUNCATE`→`TRUNC` ("The TRUNCATE and TRUNC functions are
synonymous") and `POW`→`POWER`. Neither alias has a page of its own
[docs: `functions/trunc`, `functions/pow`].

### 2.2 Dependencies the category does not list

These are not rows in the numeric index, yet most of the 37 names are undefined
without them:

| Dependency | Why it is in scope | Page |
|---|---|---|
| Arithmetic operators `+ - * / %` and their precision/scale rules | every function's input type comes from here | `operators-arithmetic` |
| Integer/decimal/exponent literal typing | `1/2`, `FACTORIAL(21)`, `1e308` | `data-types-numeric#label-numeric-constants` |
| `NUMBER(p,s)` — 38/37 caps, overflow | `ROUND`/`TRUNC`/`CEIL`/`FLOOR` return types | `data-types-numeric#label-data-type-number` |
| FLOAT `'NaN'`/`'inf'`/`'-inf'` and their comparison semantics | `ROUND`/`SIGN`/`COT`/`LN` edge cases | `data-types-numeric#label-data-type-float-special-values` |
| `DECFLOAT` | every "Returns" section now branches on it | `data-types-numeric#label-data-type-decfloat` |
| Division-by-zero error identity (`100051`, `22012`) | `DIV0`/`DIV0NULL` exist only because `/` raises | `functions/div0` |

### 2.3 Neighbouring surfaces (planned, not in the 37)

`TO_NUMBER`/`TO_DECIMAL`/`TO_NUMERIC` and their `TRY_` forms,
`TO_DECFLOAT`/`TRY_TO_DECFLOAT`, `AS_NUMBER`, `IS_INTEGER`/`IS_DECIMAL`/
`IS_NUMERIC`, numeric `TO_CHAR` format models, `NORMAL`/`UNIFORM`/`RANDOM`,
`BITAND`/`BITOR`/`BITXOR`/`BITNOT`/`BITSHIFTLEFT`/`BITSHIFTRIGHT`/`BIN`,
numeric aggregate result typing (`SUM`, `AVG`, `MEDIAN`, `STDDEV`, …), and the
`& | ^ ~ << >>` operators. Today `TO_NUMBER`, `IS_INTEGER`, `NORMAL`, `UNIFORM`,
`BIN`, `~`, `<<` and `>>` are all absent (`Invalid function` / `Unsupported SQL
unary operator BitwiseNot` / parser error) [probe].

---

## 3. The five mechanical rules

Snowflake's numeric divergences from Postgres/DataFusion are not 37 independent
quirks; they are five rules applied consistently. Implementing them once in a
shared module is what makes 37 names tractable [docs].

**R1 — an integer literal is `NUMBER(digits, 0)`, an `INT` column is
`NUMBER(38,0)`, and `/` never truncates.** Precision for a literal is its digit
count, not 38: `1` → `NUMBER(1,0)`, `10000` → `NUMBER(5,0)`, `12.3` →
`NUMBER(3,1)`, `1e10` → `NUMBER(11,0)` [typedoc: `functions/system_typeof`,
`data-type-conversion`]. The *type* `INT`/`INTEGER`/`BIGINT` is `NUMBER(38,0)`
[docs: `data-types-numeric` ("INT … always defaults to NUMBER(38,0)")].
Division is always exact-decimal division: `SELECT 1/2` is `0.500000`, not `0`
[docs: `functions/div0` examples]. `%` and `MOD` truncate the *quotient* toward
zero, so the sign of the result follows the dividend [docs: `functions/mod`].

**R2 — result precision/scale come from the operator table, capped at 38.**
Given `L = precision − scale` (leading digits) for each input
[docs: `operators-arithmetic` §Scale and precision]:

| operation | output leading digits | output scale |
|---|---|---|
| `a * b` | `L1 + L2` | `min(S1+S2, max(S1, S2, 12))` |
| `a / b` | `L1 + S2` | `max(S1, min(S1+6, 12))` |
| `a ± b` | `max(L1, L2) + 1` | `max(S1, S2)` |
| `a % b`, n-ary | `max(L1, L2, …)` | `max(S1, S2, …)` |

`P = L + S`, capped at 38. Division rounds (does not truncate) when the result
exceeds the output scale. These are *maximum* digits: the actual value may need
fewer.

**R3 — division by zero is an error, not NULL and not a special value.**
`1/0` raises `100051 (22012) Division by zero`; `DIV0(a,b)` returns `0` instead,
and `DIV0NULL(a,b)` returns `0` for a zero **or NULL** divisor
[docs: `functions/div0`, `functions/div0null`]. Note the returned zero carries
the division result type: `DIV0(1,0)` is `0.000000`, not integer `0`.

**R4 — scale arguments are signed, bounded and relative to the scale.**
The optional `scale_expr` is the number of digits **after** the decimal point
and must evaluate to an integer in `[−38, +38]` [docs-archive:
`functions/round`, `ceil`, 2023; the current pages only say `TRUNC` clamps out-of-range
scales]. A negative value adjusts digits to the left (`scale = −2` ⇒ multiple of
100); a scale larger than the input scale has no effect; for an input expression
with a negative scale the output scale is 0 [docs: `functions/round`,
`functions/ceil`, `functions/floor`, `functions/trunc` §Usage notes].

**R5 — special values are ordered, not IEEE.** `'NaN'` is equal to itself and
greater than every non-NaN FLOAT, including `inf`, whatever the NaN's sign;
`'inf'`/`'-inf'` are ordinary extremes [docs: `data-types-numeric` §Special
values]. `SQRT` of a negative number errors; `LOG` errors for `base ≤ 0`,
`base = 1` or `expr ≤ 0` [docs: `functions/log` §Usage notes]. Other domain
errors are undocumented (§12). Arrow's `totalOrder` gets the positive-NaN case
right and the negative-NaN case wrong (§4.8).

---

## 4. Semantics that bite

Everything below was verified on at least two of: the Snowflake page, the
DataFusion/arrow source, and a live emulator probe.

### 4.1 Arithmetic and scale

*The "emulator" column below is the pre-phase-2 baseline; §13 records what
changed when the `sf_num_*` operators landed.*

The operator table in R2 is the single most consequential rule in this document,
because it decides the **type** of every numeric expression, and the type is on
the wire. DataFusion uses SQL-standard wide rules, which differ in both
directions:

| expression | emulator (probe) | Snowflake (R2) |
|---|---|---|
| `10.1 / 2.1` | `4.80952`, s5 | `4.8095238`, s7 |
| `10.001 / 0.001` | s7 | s9 |
| `0.1 / 0.0000000000001` | s5 | s7 |
| `1::DECIMAL(10,0) / 3::DECIMAL(10,0)` | `0.3333`, s4 | `0.333333`, s6 |
| `NUMBER(10,2) / NUMBER(38,0)` | s6 | s8 |
| `0.1 * 0.0000000000001` | s14 | s13 |
| `10.001 * 0.001` | p9 | p8 |
| `3.14::DECIMAL(10,2) * 2` | p31 | p38 |
| `NUMBER(10,2) * NUMBER(38,0)` | p38, s2 | p38, s2 — **same** |
| `1.5 + 2.25` | p4, s2 | p4, s2 — **same** |
| `12.5 % 0.5` | p1, s1 | p2, s1 |
| `1e3` | `1` (broken literal) | `1000` |

Two consequences:

- **Values are wrong** wherever the output scale is too small. `10.1/2.1`
  loses two significant digits relative to Snowflake; a client that formats to
  Snowflake's scale prints different numbers.
- **Metadata is wrong** even where the value is right, because
  `ResultColumn::from_arrow` reports Arrow's `(p, s)`.

The fix is not a cast on the result: division must be performed at Snowflake's
scale, or the extra digits do not exist to be cast. That is why §6 routes
`+ - * / %` through `sf_num_*` UDFs instead of post-processing.

### 4.2 Division by zero

Three separate behaviours, all currently collapsed into one Arrow error:

1. `/` and `%` must raise Snowflake's `100051 (22012) Division by zero`
   [docs: `functions/div0`]. The emulator raises `100132 (42000) "Arrow error:
   Divide by zero error"`, which any client distinguishing the two will
   mis-handle.
2. `DIV0(a, 0)` returns `0`, typed as the quotient would have been
   (`0.000000` for `1/0`).
3. `DIV0NULL(a, 0)` and `DIV0NULL(a, NULL)` both return `0`; `DIV0(a, NULL)`
   returns NULL like `/`.

`DIV0`/`DIV0NULL` cannot be expressed as `IFF(b = 0, 0, a/b)` naively, because
that would raise while evaluating the false branch under DataFusion's strict
evaluation. They belong in the UDF, where the divisor can be inspected first.

### 4.3 Rounding and truncation

`ROUND`, `CEIL`, `FLOOR` and `TRUNC` share the negative-scale rule (R4) and
differ only in direction; `ROUND` additionally has a third argument:

| function | arity | missing form | rounding mode |
|---|---|---|---|
| `ROUND` | 1, 2, **3** | 3-arg and all named forms | `HALF_AWAY_FROM_ZERO` (default) / `HALF_TO_EVEN` |
| `CEIL` | 1, **2** | 2-arg blocked by the planner | up (toward +∞) |
| `FLOOR` | 1, **2** | 2-arg blocked by the planner | down (toward −∞) |
| `TRUNC`/`TRUNCATE` | 1, 2 | `TRUNCATE` missing; `TRUNC(date, part)` missing | toward zero |

Verified details:

- **Half-away-from-zero is already right** for floats and decimals:
  `ROUND(2.5)` → `3`, `ROUND(-2.5)` → `-3` [probe]. `HALF_TO_EVEN` is not
  reachable at all (arity).
- **Output scale is the scale argument, clamped to `[0, input scale]`**, and 0
  when the input scale is negative: `ROUND(135.135, 1)` → scale 1,
  `ROUND(135.135)` → 0, `ROUND(33.33, -1)` → 0, and `ROUND(135.135, 50)` → 3
  (no effect) [docs example table; probe agrees for `ROUND`].
- **Output precision is the *input* precision for `ROUND` and *input precision +
  1* for `CEIL`/`FLOOR`/`TRUNC`** — the extra digit absorbs the carry (`9.9` →
  `10`). The archived pages state exact types where the current ones only say
  "large enough":

  | call (2023 docs) | returned type |
  |---|---|
  | `ROUND(3.14::NUMBER(4,1), 1)` | `NUMBER(4,1)` = input |
  | `ROUND(3.14::NUMBER(4,0), 0)` | `NUMBER(4,0)` = input |
  | `CEIL(3.14, 1)` | `NUMBER(4,1)` = input p3 + 1 |
  | `CEIL(3.14, 0)` | `NUMBER(4,0)` |
  | `CEIL(33.33, -1)` | `NUMBER(5,0)` = input p4 + 1 |
  | `FLOOR(…)`, `TRUNCATE(…)` | identical to `CEIL` |

  [docs-archive: `functions/round`, `ceil`, `floor`, `trunc`, 2023]

  Consequences for the emulator: **`ROUND`'s 1–2-arg metadata is already
  right** (DataFusion carries the input precision and reduces the scale; probe:
  `ROUND(135.135)` → `NUMBER(6,0)`, which is `NUMBER(input precision, 0)`);
  **`CEIL`/`FLOOR`/`TRUNC` are wrong on both counts** (probe: `CEIL(-1.9)` →
  `NUMBER(2,1)`, `TRUNC(-9.6)` → `NUMBER(2,1)`; Snowflake returns scale 0 and
  precision + 1).
- **`TRUNC` must *not* preserve the input scale when the requested scale is
  lower**, and it needs the same `+1` precision: `TRUNC(-9.6)` → `-9` as
  `NUMBER(3,0)`, `TRUNC(135.135, -2)` → `100` as `NUMBER(7,0)`. The emulator
  returns `-9.0` and `100.000` — same value, wrong type.
- **A scale larger than the input scale is a no-op**: `ROUND(135.135, 50)` →
  `135.135` [docs: `functions/round` example table].
- **`ROUND` may move the number out of range**: docs say "an error is returned"
  when rounding overflows the type, e.g. `ROUND(99, -1)` → `100` in
  `NUMBER(2,0)`.
- **`TRUNC` is overloaded** (§1.3 finding 5); the temporal form takes
  `(date, part)` and is currently unimplemented.

### 4.4 Literals

Three literal classes: integer, decimal, exponent. Decimals are already right;
integers are right in *value* and wrong in both *range* and *precision*;
exponent literals are broken; and a literal's type is the one thing the docs
state explicitly, through `SYSTEM$TYPEOF` [typedoc]:

| literal | emulator | Snowflake (`SYSTEM$TYPEOF`) | verdict |
|---|---|---|---|
| `1` | `Int64`, reported `NUMBER(38,0)` | `NUMBER(1,0)` (quoted) | **precision wrong**; range ±2^63 |
| `10000` | `Int64`, p38 | `NUMBER(5,0)` (quoted) | precision wrong |
| `9223372036854775807` | `Int64`, p38 | `NUMBER(19,0)` [inferred from the digit rule] | precision wrong |
| `99999999999999999999` (20 digits) | `Decimal128(20,0)` | `NUMBER(20,0)` [inferred] | **same** |
| `999…9` (39 digits) | `Decimal256`, wire **`text`** | error, value out of range (100039/100046) | **wrong** |
| `1.0` | `Decimal128(2,1)` | `NUMBER(2,1)` [inferred] | same |
| `12.3` | `Decimal128(3,1)` | `NUMBER(3,1)` (quoted) | **same** |
| `0.0000000000001` | `Decimal128(13,13)` | `NUMBER(13,13)` [inferred] | same |
| `1e10` | `Decimal128(prec 1, scale −10)`, value **1** | `NUMBER(11,0)` (quoted) = `10000000000` | **value + type wrong** |
| `1e3` | value **1** | `NUMBER(4,0)` [inferred] = `1000` | **value + type wrong** |
| `1.5e3` / `1E2` | `15` / `1` | `1500` (`NUMBER(4,0)`) / `100` (`NUMBER(3,0)`) [inferred] | value wrong |
| `1.35e-10` | `Decimal128(12,12)` | `NUMBER(12,12)` [inferred] | same value, type |
| `1e308` | planner error (scale −308 < −128) | **undocumented [open]** (precision 309 > 38) | error |

The docs define the grammar — `[+-][digits][.digits][e[+-]digits]`
[docs: `data-types-numeric#label-numeric-constants`] — and the `SYSTEM$TYPEOF`
examples settle the type: **an exponent literal is normalised to positional
`NUMBER`**, not FLOAT. `1e10` is `NUMBER(11,0)`; the rule is therefore
"write the value out positionally, then precision = its significant integer
digits plus its fraction digits, scale = fraction digits". That makes `1e3`
`NUMBER(4,0)` = `1000`. The current `Decimal128(precision 1, scale −3)` is not a
representable Arrow decimal and its value is garbage.

What happens when the positional form needs more than 38 digits (`1e308`, or
`1.2e-39` from the docs' own example) is **not stated**. The docs only say such
a value "can't be represented without losing some digits of precision"
[docs: `data-types-numeric`], which is compatible with rounding, with widening
to FLOAT, or with an error. §12 keeps it open.

### 4.5 Precision/scale metadata

`cursor.description` exposes `precision`, `scale` and `type_code`, and Snowflake
clients branch on them (Arrow/pandas, `NUMBER` vs `FLOAT` formatting,
`DESCRIBE`). Today the values come from `ResultColumn::from_arrow`
(`model/types.rs:693-745`), i.e. from whatever Arrow type DataFusion produced:

| query | emulator | Snowflake |
|---|---|---|
| `SELECT 1` | p38 s0 | `NUMBER(1,0)` [typedoc] — **different** |
| `SELECT 9223372036854775807` | p38 s0 | `NUMBER(19,0)` [inferred] |
| `SELECT 1e10` | p1 s-10, value 1 | `NUMBER(11,0)` [typedoc] |
| `SELECT 1.0` | p2 s1 | p2 s1 — **same** |
| `SUM(a)` on `NUMBER(10,2)` | `NUMBER(20,2)` | `NUMBER(38,2)` (SUM of NUMBER is NUMBER(38,S)) |
| `AVG(b)` on `NUMBER(38,0)` | s4 | s6 **[inferred]** |
| `ROUND(x, 1)` on `NUMBER(10,2)` | p10 s1 | `NUMBER(10,1)` — **matches** (input precision carried) [docs-archive] |
| `CEIL`/`FLOOR`/`TRUNC(x, 1)` on `NUMBER(10,2)` | p10 s1 | `NUMBER(11,1)` — precision + 1 [docs-archive] |
| `SIGN(5)` (once implemented) | n/a | number **[open]** |
| `SQUARE(3.15)` | n/a | FLOAT |

The aggregate rows are the ones a client is most likely to assert on, and the
docs for `SUM`/`AVG` do not state numeric result types at all
[docs: `functions/sum`, `functions/avg`] — see §12.

### 4.6 Overflow and range

Snowflake raises an error when a value leaves the representable range of its
type; it never truncates and never silently widens:

- `NUMBER(p,s)` on write: precision caps the digits (error on overflow).
- `ROUND`/`CEIL`/`FLOOR` "If rounding … brings the number outside of the range
  of values of the data type, then an error is returned" [docs:
  `functions/round`, `functions/ceil`, `functions/floor`].
- A 39-digit literal is out of range (max is 38) — the emulator widens to
  `Decimal256` and then reports it as **text** on the wire.
- `FACTORIAL` accepts `0 … 33` [docs: `functions/factorial`]; `33!` ≈ 8.68e36
  fits any 38-digit `NUMBER`, but DataFusion's `factorial` is `Int64`-backed and
  overflows at 21.

Error identity matters here as much as the error itself. The docs quote two
distinct codes, and the emulator emits neither (it reports Arrow's message
under `100132 / 42000`):

- `100039 (22003): Numeric value '115898.73' is out of range` — an input value
  that does not fit its column's type [docs: `constructs/values`].
- `100046 (22003): Number out of representable range: type NUMBER(1,1){nullable},
  value 1` — an *expression result* that does not fit the computed type
  [docs: `release-notes/bcr-bundles/2026_07/bcr-2383`].

That second message is the one `sf_num_*` will need for `ROUND(99,-1)` in
`NUMBER(2,0)`, for the 39-digit literal, and for any operator whose computed
`(p,s)` cannot hold the value.

A client that catches Snowflake's numeric-range error code will not catch
DataFusion's `Decimal overflow` string.

### 4.7 Logarithms and roots

`LOG` and `SQRT` are the only two of the six with documented domain behaviour,
and the emulator violates `LOG`'s:

| call | emulator | Snowflake |
|---|---|---|
| `LOG(2, 8)` | `3.0` | `3` — **same** |
| `LOG(10)` | `1.0` (log10) | **error**: two arguments required |
| `LOG(1, 10)` | `inf` | **error**: base 1 |
| `LOG(0, 10)` | `-0.0` | **error**: base ≤ 0 |
| `LOG(-2, 10)` | `nan` | **error**: base ≤ 0 |
| `LOG(2, 0)` | `-inf` | **error**: expr ≤ 0 |
| `SQRT(-1)` | error (already) | error — **same** |
| `CBRT(-10)`, `EXP(1)`, `POW(2,3)`, `POW(2,0.5)` | correct | FLOAT — **same** |

`LN(0)`→`-inf`, `LN(-1)`→`nan`, `ACOS(2)`→`nan`, `ASIN(2)`→`nan`,
`ATANH(1)`→`inf`, `TANH(1000)`→`1.0`, `COT(0)`→`inf`: of these, **`LN`'s is
actually documented** — an archived snapshot of the `ln` page says "If the input
expression is less than or equal to 0, an error is returned" and "Always returns
a floating point number, even if the input expression is of type integer"
[docs-archive: `functions/ln`, 2020; the current page dropped both sentences].
So `LN(0)` and `LN(-1)` are **wrong today**. The remaining ones are undocumented:
the old `acos` page constrains the argument to `[-1.0, +1.0]` but never states
what happens outside it [docs-archive: `functions/acos`, 2020].

### 4.8 FLOAT special values and NaN ordering

Close, but not correct. Arrow's comparison kernels are documented to use the
IEEE 754 `totalOrder` predicate for floats —
`arrow-ord-59.3.2/src/cmp.rs:66-119` (`eq`, `neq`, `lt`, `gt`), implemented on
`f32::total_cmp`/`f64::total_cmp` — so `NaN = NaN` is TRUE and a *positive*
NaN is greater than every non-NaN value, including `inf`. Probes confirm
`'NaN'::FLOAT = 'NaN'::FLOAT` → TRUE, `'NaN'::FLOAT > 1.0::FLOAT` → TRUE, and
`ACOS(2) > 1.0::FLOAT` → TRUE. `ORDER BY` uses the same total order, so a
positive NaN sorts last.

Three caveats, one of them a live bug:

- **Negative NaN breaks the rule.** `total_cmp` places `-NaN` *below* `-inf`,
  and Snowflake treats every NaN as greater than everything. `LN(-1)` already
  produces a negative NaN [probe]: `LN(-1) > 1.0::FLOAT` → **FALSE** and
  `LN(-1) < 1.0::FLOAT` → **TRUE**, while `LN(-1) = 'NaN'::FLOAT` → **FALSE**.
  `ACOS(2)` produces a positive NaN and behaves correctly. **Closed in phase 3:**
  `LN` now raises for `expr ≤ 0`, which was the only path that produced a
  negative NaN; no `sf_num_*` UDF can return NaN (`/` and `%` by zero raise), so
  there is nothing left to canonicalise. A future NaN-producing UDF must
  canonicalise on output.
- **Signed zero is a contract mismatch.** The same doc comment says totalOrder
  "treats positive and negative zeros as different", i.e. `-0.0 = 0.0` is
  FALSE, while IEEE/Snowflake treat them as equal. Observed:
  `'-0.0'::FLOAT = '0.0'::FLOAT` → TRUE, which suggests the cast is simplified
  away before the kernel runs — the answer is right for a reason we do not
  control. Pin it with a test once the cast path is fixed (phase 1).
- **String→FLOAT conversion is broken for non-numeric input.** `CAST('abc' AS
  FLOAT)` and `CAST('NaN' AS FLOAT) = 1.0` both fail with
  `Optimizer rule 'simplify_expressions' failed` rather than a conversion error
  [probe]. `'NaN'`, `'inf'`, `'-inf'` and `'1e308'` do cast correctly, so the
  bug is on the error path only — but it is the path tests will hit.

### 4.9 DECFLOAT

`DECFLOAT` is Snowflake's exact decimal-float type and it now appears in most
"Returns" sections of this category [docs: `data-types-numeric#label-data-type-decfloat`]:

| property | value |
|---|---|
| precision | up to 38 significant digits, `DECFLOAT(38)` by default |
| exponent | −16383 … 16384, dynamic (variable) scale |
| special values | **none** — no `NaN`, `inf`, `-inf` |
| rounding | half-up when a result exceeds 38 digits |
| coercion | DECFLOAT wins when mixed with NUMBER or FLOAT |
| literals | `DECFLOAT '…'`; `TO_DECFLOAT(expr [, 'format'])`, `TRY_TO_DECFLOAT` |
| storage | a legal column type (`DESCRIBE` reports `DECFLOAT(38)`) |
| exclusions | Iceberg/hybrid tables, clustering keys, Snowpark, non-SQL UDF bodies, differential privacy |

The emulator has no such type: `SnowflakeType` is
`{Integer, Number, Float, …}` (`model/types.rs:43-60`), and `Float` is
`Float64`. Consequences:

- A `Returns` rule of the form "DECFLOAT in ⇒ DECFLOAT out" cannot be
  expressed.
- Arrow's widest decimal, `Decimal256`, is 76 digits with an `i8` scale
  (−128 … 127), so the *exponent range* cannot be represented as an Arrow
  decimal at all. The cheapest faithful representation is a normalized string
  plus `bigdecimal`-style arithmetic (not currently a dependency —
  `crates/snowflake-emulator/Cargo.toml` has no arbitrary-precision decimal),
  mirroring the existing Utf8-backed `Variant`/`Geography` approach.
- `TO_DECFLOAT` must reject `'NaN'`/`'inf'`/`'-inf'` explicitly.

This is the one part of the numeric surface that is a *new type*, not a
function. It is planned last (§9 phase 7) and can be excluded explicitly the way
`SEARCH` was excluded from the string plan — but the exclusion must be
documented, because the docs now reference DECFLOAT in the `Returns` section of
`ABS`-adjacent functions.

---

## 5. Implementation strategy per function

`ok` = maps cleanly onto a DataFusion builtin. `differs` = builtin exists but
semantics differ. `udf` = custom scalar UDF. `rewrite` = AST rewrite needed
because the planner blocks the call shape.

### 5.1 Arithmetic (2)

| Function | Strategy | Note |
|---|---|---|
| `DIV0` | `udf` | returns 0 for a 0 divisor, typed as the quotient; NULL divisor ⇒ NULL |
| `DIV0NULL` | `udf` | 0 for a 0 **or NULL** divisor |

### 5.2 Rounding and truncation (7 rows / 8 names)

| Function | Strategy | Note |
|---|---|---|
| `ABS` | `ok` | the `−2^63` overflow is a *literal-typing* bug (phase 1), not an `ABS` bug |
| `CEIL` | `ok`(1-arg) + `rewrite`(2-arg) | `Ceil{Scale(n)}` never reaches the registry; the 1-arg result also needs a cast because the output is `(p+1, 0)` not `(p, s)` |
| `FLOOR` | `ok`(1-arg) + `rewrite`(2-arg) | same |
| `MOD` | `udf` | alias of `%`; must not duplicate the sign rule |
| `ROUND` | `differs`(3-arg only) + `rewrite`(3-arg/named) | 1–2-arg `(p,s)` already right; 3rd rounding-mode argument and named forms missing |
| `SIGN` | `udf` | `signum` exists but is a different name and returns `Float64` |
| `TRUNCATE` / `TRUNC` | `differs` + `rewrite` | alias; output `(p+1, s_arg)`; temporal overload must be dispatched by type |

### 5.3 Exponent and root (6 rows / 7 names)

| Function | Strategy | Note |
|---|---|---|
| `CBRT` | `ok` | FLOAT out |
| `EXP` | `ok` | FLOAT out |
| `FACTORIAL` | `differs` | widen to `Decimal128(38,0)`; 0…33; negative ⇒ error. Reported result type **[open]** |
| `POW`, `POWER` | `ok` | FLOAT out |
| `SQRT` | `ok` | negative ⇒ error (already) |
| `SQUARE` | `udf` | `x*x` would produce the wrong type — docs say FLOAT |

### 5.4 Logarithmic (2)

| Function | Strategy | Note |
|---|---|---|
| `LN` | `differs` | must error when `expr ≤ 0` [docs-archive: `functions/ln`, 2020]; always returns FLOAT |
| `LOG` | `differs` | 2 required args only; domain errors for base ≤0/=1 and expr ≤0 |

### 5.5 Trigonometric (17)

All 17 map onto DataFusion builtins with the right value and the right FLOAT
return type: `ACOS ACOSH ASIN ASINH ATAN ATAN2 ATANH COS COSH COT DEGREES PI
RADIANS SIN SINH TAN TANH`. The only open question is out-of-domain input:
the old `acos` page constrains the argument to `[-1.0, +1.0]` but no page states
what happens outside it (§12). `DEGREES`/`RADIANS` are `differs` in the narrow
sense that Snowflake documents "the data type must be FLOAT" while the
built-ins coerce NUMBER — which is what users actually write, and what
Snowflake does in practice [inferred].

### 5.6 Other (1)

| Function | Strategy | Note |
|---|---|---|
| `WIDTH_BUCKET` | `udf` | 4 args; integer result; documented range limits: `abs(value) ≤ 2^53−1`, `max ≠ min`, `abs(max−min) < 2^53`, `num_buckets ≥ 1`; `0` below range, `n+1` at/above |

### 5.7 Operator and literal layer (not function rows)

| Surface | Strategy | Note |
|---|---|---|
| `+ − * / %` | `rewrite` → `sf_num_*` | R2; division by zero; division rounding |
| Integer literals | `rewrite` (or a literal pass) | R1; type as `NUMBER(digits,0)`, not 38; removes the ±2^63 limit |
| Exponent literals | literal pass | normalise positionally, like Snowflake (`1e10` → `NUMBER(11,0)`); currently evaluates to `1` |
| `NUMBER(p,s)` cast | `rewrite` | `DataType::Custom` → `DataType::Numeric` |
| `'NaN'`/`'inf'` ordering | `differs` | Arrow `totalOrder` gets `NaN = NaN` and `+NaN` right; `LN(-1)` yields a *negative* NaN that sorts below `-inf`. Canonicalise NaN at the UDF boundary |
| `DECFLOAT` | new type (§4.9) | excluded or deferred |

---

## 6. Architecture

### 6.1 Layer map

```
SQL text
  │  engine/num_lit.rs        ← integer literal → DECIMAL(digits,0) (Snowflake typing)
  │                             exponent literal → positional DECIMAL(p,s)
  │                             (same quote-aware pre-parse style as
  │                              normalize_timestamp_tz_literals, engine/mod.rs:2512)
  ▼
sqlparser AST
  │  engine/num_rewrite.rs    ← VisitorMut, uppercase-name dispatch
  │     BinaryOp + - * / %    → sf_num_{add,sub,mul,div,mod}
  │     Ceil/Floor{Scale(n)}  → sf_num_{ceil,floor}(x, n)
  │     ROUND(_,_,mode)/named → sf_num_round(x, s, mode)
  │     TRUNC(date, part)     → sf_tz_date_trunc (existing, tz_rewrite.rs:403)
  │     MOD/TRUNCATE/SIGN/DIV0/DIV0NULL/WIDTH_BUCKET/SQUARE arity normalisation
  │     DataType::Custom(NUMBER, [p,s]) → DataType::Numeric(PrecisionAndScale(p,s))
  │     FACTORIAL → sf_num_factorial (wide)
  ▼
session context
  │  engine/num_udf.rs        ← NumFunction enum + NumUdf: ScalarUDFImpl
  │                             udfs() registered in engine/session.rs:175-180
  │                             function_type(name, args) → SnowflakeType
  │  engine/num_semantics.rs  ← R1–R5 as pure functions, unit-tested alone:
  │                             binary_result(op, p1,s1, p2,s2) → (p,s)
  │                             scale_arg resolution, rounding modes,
  │                             bucket computation, domain checks, overflow
  ▼
DataFusion builtins (abs, ceil, floor, round, trunc, sqrt, exp, ln, log,
                     factorial, cbrt, power, the 17 trig functions, pi)
  ▼
Engine::result_columns → ResultColumn → service/encoding.rs (type_code, precision, scale)
```

`engine/num_semantics.rs` is what makes 37 names tractable: the operator table,
the scale rules, the rounding modes and the domain checks are pure functions
with their own tests, and each UDF is then a thin wrapper. This mirrors the role
`str_semantics.rs` plays in the string plan.

### 6.2 Naming: `sf_num_*`, never shadowing builtins

The same trade-off as the string layer:

| Option | Consequence |
|---|---|
| Register UDFs named `round`, `ceil`, `trunc`, `abs`, `sign` | `register_udf` silently replaces (`datafusion-55.2.0/src/execution/context/mod.rs:1634`), changing every query in the session; and it still cannot reach `Ceil{Scale}`, named arguments or the `%` operator, so the override is partial and therefore inconsistent. |
| Register `sf_num_*` and rewrite call sites | One rewriter arm per affected name; no global side effects; operator forms covered; `EXPLAIN` output stays unambiguous. |

**Take the second**, for the same reason as the string plan: the cases that
motivate the override cannot all be reached through the registry anyway.

Rule: a name is a **UDF** if Snowflake's call shape is expressible as
`name(args…)`; it is a **rewrite** if the planner blocks the shape (CEIL/FLOOR
scale, ROUND 3-arg, named arguments), the surface is an operator (`+ − * / %`),
the surface is a literal, or the call is overloaded by argument type (`TRUNC`).
Anything already correct is left alone.

### 6.3 Where not to hook

- **Not** in `rewrite_session_functions` (`engine/mod.rs:3335`) — quote-unaware,
  operates on `statement.to_string()`, duplicated across call sites.
- **Not** by shadowing the builtin name (§6.2).
- **Not** by casting results in `result_columns` — metadata can be fixed there,
  but a scale that was never computed cannot be recovered by a cast (§4.1).

### 6.4 Wiring the visitor

There are five places a statement/expression can enter, and a numeric rewrite
must be applied to all of them or the same SQL behaves differently depending on
context (the string plan's pitfall P-5):

| Entry | Location |
|---|---|
| `SELECT` execution | `engine/mod.rs:1266-1302` (where `tz_rewrite::rewrite_select` runs) |
| `INSERT … VALUES` / `INSERT … SELECT` | `engine/mod.rs:1720` + `engine/insert_rewrite.rs` |
| `UPDATE … SET` | `engine/mod.rs:1635-1691` |
| `CREATE TABLE … AS SELECT` | the CTAS path that reuses the select rewrite |
| binds / prepared statements | `engine/bindings.rs` (values, not AST) |

---

## 7. Result metadata

Three gaps, all visible in `cursor.description` (and one in DML).

**Metadata.** `declared_expression` (`engine/mod.rs:1089-1111`) knows only
`json_udf::function_type`, so numeric expressions fall through to
`ResultColumn::from_arrow` (`model/types.rs:693-745`). Fix: add
`num_udf::function_type(name, arg_types) -> Option<SnowflakeType>` next to the
existing call, in the same shape the string plan proposes for `str_udf`. That
one hook fixes `SQUARE`/`SIGN`/`DIV0`/`WIDTH_BUCKET`/`FACTORIAL` at once.

**Operator and aggregate types.** UDF metadata does not help an operator:
`a / b` and `SUM(a)` produce no `ScalarFunction` node. These need a
`declare_result(p1, s1, p2, s2, op)` pass over `LogicalExpr::BinaryExpr`
(and `AggregateFunction` for `SUM`/`AVG`/`MEDIAN`) in `declared_expression`, or
a `DataType`-carrying rewrite whose `return_type` reports the computed `(p,s)`.
The former is less invasive; the latter guarantees the physical value is
computed at the right scale.

**Range enforcement.** Nothing rejects an out-of-range `NUMBER(p,s)` value
today (§1.3 finding 10). Enforcement belongs where `NUMBER(p,s)` columns are
already written — the insert rewriter and the cast path — alongside the existing
`Text`/`BINARY` length checks (`model/types.rs:446-466`), not in the UDFs.

---

## 8. Locked decisions

D1–D2 follow from the repo's pre-release stance (same reasoning as
`semi-structured-types.md` §8). D3–D7 are the choices this plan depends on and
should be confirmed before phase 1 coding starts.

| # | Decision | Consequence |
|---|---|---|
| D1 | **Snowflake parity is the only criterion.** | Justifies replacing integer division, DataFusion's decimal scale rules and its `%`/sign behaviour even though nothing depends on them. |
| D2 | **Built-ins are never shadowed.** Every Snowflake-specific implementation is `sf_num_*`, reached through an AST rewrite. | Costs one rewriter arm per name; buys coverage of `Ceil{Scale}`, named args and operators, and no session-wide silent change. |
| D3 | **`num_semantics` is a separate module** holding R1–R5 with its own unit tests; UDFs contain no scale arithmetic. | The operator table exists exactly once. |
| D4 | **Integer literals become `DECIMAL(digits, 0)`**, i.e. `NUMBER(digit count, 0)` as Snowflake types them, not `NUMBER(38,0)`; exponent literals are normalised positionally first. | Fixes `/`, `ABS(min)`, `FACTORIAL`, `1e10`, the `SELECT 1` metadata and 39-digit literals in one change. Requires an explicit exemption list for contexts that need an integer (`LIMIT`, `OFFSET`, interval amounts, `scale_expr` positions, `WIDTH_BUCKET` arg 4). |
| D5 | **Aliases are one implementation.** `TRUNCATE`→`TRUNC`, `POW`↔`POWER`, `MOD`↔`%`, `SIGN` implements the same rule as `signum`. | Behaviour can never drift between alias pairs. |
| D6 | **`TRUNC` dispatches on argument type**, numeric form only when argument 2 is absent or numeric; a string literal in second position is the temporal form. | Prevents the numeric rewrite from swallowing `TRUNC(date,'MONTH')`. |
| D7 | **DECFLOAT is either excluded or implemented as a Utf8-backed exact type**, never approximated with `Float64`. **Exercised: excluded**, with one explicit error message at every point it is offered (`CREATE TABLE`, `::DECFLOAT`, `TO_DECFLOAT`/`TRY_TO_DECFLOAT`). | Half-support (a DECFLOAT name that returns FLOAT) is worse than an explicit exclusion. The full type needs its own storage, ordering and 38-digit arithmetic, which is a separate workstream. |

---

## 9. Implementation plan

Ordered risk-first: the items whose failure silently corrupts other tests come
before the items that are merely absent.

### Phase 0 — Scaffolding (½ d)

`engine/num_semantics.rs` (R1–R5 + unit tests), `engine/num_udf.rs`
(`NumFunction`, `NumUdf`, `udfs()`, `function_type()`, `function_expr()`),
`engine/num_rewrite.rs` (empty visitor wired into all five entry points of
§6.4), registration in `engine/session.rs:175-180`, and the alias table from D5.

Exit: `SELECT sf_num_identity(1)` works end to end and `num_semantics` has a
test per rule.

### Phase 1 — Literals and casts (1–2 d, gates everything)

D4 (integer literals → `DECIMAL(digits,0)` with the exemption list), exponent
literals normalised positionally (`1e3` must be `1000` as `NUMBER(4,0)`),
`NUMBER(p,s)` cast rewrite (§1.3 finding 4), and the 39-digit-literal range
error. Without this phase no numeric test can be written with a realistic
operand.

Exit: `SELECT 1` → `NUMBER(1,0)`; `SELECT 1/2` → `0.5` (`NUMBER(7,6)`);
`SELECT 1e3` → `1000` (`NUMBER(4,0)`); `SELECT 1::NUMBER(3,2)` → `1.00`;
`SELECT 1e308` → whatever §12 decides.

### Phase 2 — Arithmetic operators (2–3 d)

`sf_num_{add,sub,mul,div,mod}` with the R2 table, division rounding, the
`100051 (22012)` error identity, `%`/`MOD` sign rule, and overflow errors
(`Number out of representable range`).

Exit: every row of §4.1 that shows a divergence is green, including the
`(p,s)` pairs; `SELECT 1/0` raises the right code.

### Phase 3 — Missing and differing functions (1–1.5 d)

`MOD`, `SIGN`, `SQUARE`, `DIV0`, `DIV0NULL`, `WIDTH_BUCKET`, wide `FACTORIAL`,
the `TRUNCATE`→`TRUNC` alias, and the domain checks that differ from the
builtins: `LOG` (2 required args; error for base ≤0/=1 and expr ≤0) and `LN`
(error for expr ≤0). No cross-cutting semantics left by this point, so this is
the most testable phase per hour.

### Phase 4 — Scale-aware rounding (1–1.5 d)

`Ceil{Scale}`/`Floor{Scale}` rewrite, `ROUND` 3-arg + named-argument
normalisation + `HALF_TO_EVEN`, `TRUNC` temporal dispatch, and the result cast
that gives `CEIL`/`FLOOR`/`TRUNC` their Snowflake `(input precision + 1,
scale_arg)` type (see §4.3).

### Phase 5 — Metadata and range (1 d)

`num_udf::function_type`, the operator/aggregate `declare_result` pass, and
`NUMBER(p,s)` overflow enforcement on insert/cast.

### Phase 6 — Conversions, predicates, data generation, bitwise (2 d)

`TO_NUMBER`/`TO_DECIMAL`/`TRY_TO_*`/`AS_NUMBER`, `IS_INTEGER`/`IS_DECIMAL`/
`IS_NUMERIC`, `NORMAL`/`UNIFORM` (with a determinism decision),
`BITAND`/`BITOR`/`BITXOR`/`BITNOT`/`BITSHIFTLEFT`/`BITSHIFTRIGHT`/`BIN`,
`~`, `<<`, `>>`.

### Phase 7 — DECFLOAT (2 d+ or an explicit exclusion)

**Taken as an explicit exclusion** (D7). `CREATE TABLE … DECFLOAT[(p)]`,
`expr::DECFLOAT`, `CAST(… AS DECFLOAT)` and `TO_DECFLOAT`/`TRY_TO_DECFLOAT`
all raise one message: "DECFLOAT is not supported by the emulator (a
deliberate exclusion; see docs/number-functions.md)". Nothing is approximated
with `Float64`, and no query silently returns a wrong number.

The literal form `DECFLOAT '1e1000'` cannot be intercepted: sqlparser does not
know the type keyword, so it parses as an identifier aliased to the string and
fails as an unknown column.

If it is ever implemented, the shape is: `SnowflakeType::DecFloat { precision }`,
an order-preserving text encoding (or a struct), exact 38-significant-digit
arithmetic with half-up rounding, `TO_DECFLOAT`/`TRY_TO_DECFLOAT`, the
"DECFLOAT wins" coercion rule, and the documented platform exclusions
(Iceberg/hybrid tables, clustering keys, Snowpark, non-SQL UDF bodies).

### Phase 8 — NaN and FLOAT edge cases (½ d)

Canonicalise NaN on every numeric UDF's output (a defence: once `LN(-1)` errors
per §4.7 no documented path yields a negative NaN, but an undocumented one
might), decide signed-zero handling, fix the `CAST('abc' AS FLOAT)` error path
(§4.8), and pin `'NaN' = 'NaN'`, `'NaN' > 'inf'` and `LN(-1)`-is-an-error with
tests so the dependence on Arrow's `totalOrder` is explicit.

---

## 10. Test matrix

There is currently no numeric-function test anywhere: `tests/connector/` holds
`test_core_compat.py`, `test_create_table.py`, `test_semistructured.py`,
`test_table_kinds.py`, and the numeric assertions in `test_core_compat.py` are
about *storage* (`NUMBER(38,0)` round-trip, `DESCRIBE`) not about functions or
scale [code].

Three layers, because they catch different defects:

| Layer | Location | Covers | Rationale |
|---|---|---|---|
| Unit | `#[cfg(test)]` in `engine/num_semantics.rs` | the R2 operator table, scale clamping, rounding modes, bucket maths, domain checks | These are pure functions; testing them once removes 37× repetition |
| Unit | `#[cfg(test)]` in `engine/num_rewrite.rs` | AST shape: `+ − * / %` → UDF, `Ceil{Scale}` → call, `NUMBER(p,s)` → `Numeric`, `TRUNC` dispatch | Follows the existing `json_rewrite`/`tz_rewrite` inline-test precedent |
| End-to-end | `tests/connector/test_number_functions.py` (new) | `cursor.fetchall()` **and** `cursor.description` (`type_code`, `precision`, `scale`) | The wire is where `Int64`-vs-`NUMBER(p,0)`, scale and `type_code` regressions actually show |

Table-driven rows, one per documented behaviour:

```
(sql, expected value, wire type_code, precision, scale, note)
SELECT 1,                        1,         fixed,  1,  0,  R1 literal typing
SELECT 1/2,                      0.500000,  fixed,  7,  6,  R1 integer division
SELECT 7/2*2,                    7.000000,  fixed,  8,  6,  R1 associativity
SELECT 1/0,                      ERROR 100051/22012,      R3
SELECT DIV0(1,0),                0.000000, fixed,  7,  6,  R3 typed zero
SELECT DIV0NULL(1,NULL),         0.000000, fixed,  7,  6,  R3 NULL divisor
SELECT 10.1/2.1,                 4.8095238, fixed, 10, 7,  R2 division scale
SELECT 10.001/0.001,             10001.000000000, fixed, 14, 9, R2
SELECT 0.1*0.0000000000001,      0.0000000000000, fixed, 13, 13, R2 multiplication
SELECT 12.5 % 0.5,               0.0,       fixed,  3,  1,  R2 n-ary rule
SELECT 1e3,                      1000,      fixed,  4,  0,  R1 exponent literal
SELECT 1e10,                     10000000000, fixed, 11, 0, R1 exponent literal (docs)
SELECT 1e308,                    TBD by §12,               literal typing [open]
SELECT 1::NUMBER(3,2),           1.00,      fixed,  3,  2,  NUMBER cast
SELECT TRUNC(-9.6),              -9,        fixed,  3,  0,  R4 output scale (+1 precision)
SELECT TRUNC(135.135,-2),        100,       fixed,  7,  0,  R4 negative scale
SELECT TRUNCATE(3.14,1),         3.1,       fixed,  4,  1,  alias (docs state NUMBER(4,1))
SELECT ROUND(2.5,0,'HALF_TO_EVEN'), 2,      fixed,  2,  0,  rounding mode
SELECT ROUND(EXPR=>-2.5, SCALE=>0), -3,     fixed,  2,  0,  named args
SELECT CEIL(135.135,1),          135.2,     fixed,  7,  1,  Ceil{Scale} rewrite
SELECT FLOOR(135.135,-2),        100,       fixed,  7,  0,  Floor{Scale} rewrite
SELECT LN(0),                    ERROR,                   LN domain
SELECT LN(-1),                   ERROR,                   LN domain
SELECT SIGN(-1.35e-10),          -1,        fixed,  ?,  0,  SIGN
SELECT SQUARE(3.15),             9.9225,    real,   -,  0,  FLOAT out
SELECT FACTORIAL(33),            8683317618811886495518194401280000000, fixed, 38, 0, wide
SELECT FACTORIAL(34),            ERROR,                   range
SELECT MOD(-3,2),                -1,        fixed,  1,  0,  sign follows dividend
SELECT WIDTH_BUCKET(290000,200000,600000,4), 1, fixed, 38, 0, buckets
SELECT LOG(10),                  ERROR,                   arity
SELECT LOG(1,10),                ERROR,                   base = 1
SELECT 1 = 1.0,                  TRUE,      boolean,      numeric coercion
SELECT 1 = 1.5,                  FALSE,     boolean,      numeric coercion
SELECT 'NaN'::FLOAT = 'NaN'::FLOAT, TRUE,   boolean,      R5
SELECT 'NaN'::FLOAT > 'inf'::FLOAT, TRUE,   boolean,      R5
SELECT SUM(a) FROM t(a NUMBER(10,2)), <sum>, fixed, 38, 2, aggregate typing [inferred]
```

Each new test must fail before its phase lands; assertions on *current* wrong
behaviour are forbidden. A failure should name the rule it violates (the `note`
column doubles as the test id).

---

## 11. Correctness pitfalls

| # | Pitfall | Why it bites | Mitigation |
|---|---|---|---|
| P-1 | Wiring `TRUNC`/`ROUND` to the builtin "because the value is right" | Scale and `type_code` are wrong in `cursor.description`; clients that format to the declared scale print different numbers | §4.1, §4.3; assert `(p,s)`, not just the value |
| P-2 | Casting `a/b` to the right scale after the fact | Division produced at DataFusion's scale already lost the digits | Compute at Snowflake's scale inside `sf_num_div` |
| P-3 | Shadowing `round`/`ceil` with a UDF | Changes every query in the session and still misses `Ceil{Scale}` and named args | D2 |
| P-4 | Adding the rewrite to `rewrite_session_functions` | Quote-unaware substring replace, already corrupts literals | §6.3 |
| P-5 | Wiring only `SELECT` | `INSERT … SELECT` and `UPDATE … SET` behave differently from `SELECT` | §6.4: five entry points |
| P-6 | Converting *every* integer literal to DECIMAL | `LIMIT 10`, `OFFSET`, interval amounts, `SUBSTR(s,1,2)`, `ROUND(x,1)` scale arguments stop coercing | D4's exemption list, with a test per context |
| P-7 | Numeric `TRUNC` swallowing `TRUNC(date,'MONTH')` | Temporal truncation silently becomes numeric and errors, or worse, coerces | D6; dispatch on argument 2's type |
| P-8 | Treating `MOD` and `%` as two implementations | The sign rule and the `(p,s)` rule drift apart | D5 |
| P-9 | `DIV0` implemented as `IFF(b=0,0,a/b)` | The false branch still divides by zero under strict evaluation | Implement in the UDF |
| P-10 | Returning `0` (integer) from `DIV0` where the quotient is decimal | Wire type is `fixed` but scale 0; Snowflake returns `0.000000` | R3 test with exactly six decimals |
| P-11 | Leaving `FACTORIAL` on `Int64` | Silent overflow at 21 while Snowflake accepts 33 | Widen to `Decimal128(38,0)` |
| P-12 | Assuming Arrow's `totalOrder` makes R5 work | It gets `NaN = NaN` and positive NaN right but sorts `-NaN` below `-inf`, so `LN(-1) > 1.0` is FALSE today | §4.8; canonicalise NaN; test `LN(-1)` |
| P-13 | Half-implementing DECFLOAT as `Float64` | Wrong exactness, and `TO_DECFLOAT` accepts `NaN` | D7 |
| P-14 | Trusting `Decimal256` for large literals | 39-digit literal silently becomes a `text` column | Phase 1 range error |
| P-15 | Fixing metadata without fixing values | `precision`/`scale` claim digits the value does not have | P-2 |

---

## 12. Remaining open questions

Status after the doc passes (current pages + `web.archive.org` snapshots from
2020 to 2025): **Q1, Q2, the `LN` half of Q4 and Q8 are answered from
documentation**; Q3 and Q5 are not stated in any snapshot in that range and
need one `SYSTEM$TYPEOF` probe each:

```sql
SELECT SYSTEM$TYPEOF(ROUND(1.2345, 2)),       -- Q2
       SYSTEM$TYPEOF(SIGN(5)),                -- Q3
       SYSTEM$TYPEOF(AVG(x)),                 -- Q5
       SYSTEM$TYPEOF(SUM(x)) FROM t;
```

1. **Exponent literals beyond 38 digits — RESOLVED in principle, open at the
   edge.** Exponent literals are normalised to positional `NUMBER`
   (`1e10` → `NUMBER(11,0)`) [typedoc: `functions/system_typeof`]. What happens
   when the positional form needs precision > 38 (`1e308`) or scale > 37
   (`1.2e-39`, the docs' own example) is **not stated**; the docs only say such
   a value "can't be represented without losing some digits of precision"
   [docs: `data-types-numeric`]. Decision (phase 1): raise `100046 (22003)`
   rather than round or widen, because the docs' own wording says the value
   "can't be represented". Implemented in `engine/num_rewrite.rs`; a live probe
   can still refine the message text. (The earlier "1e308 is FLOAT" reading was
   wrong in kind: it is a positional NUMBER that no longer fits.)
2. **`ROUND`/`CEIL`/`FLOOR`/`TRUNC` output precision — ANSWERED from an archived
   page, with one caveat.** The 2023 snapshots give exact types: `ROUND`
   returns the *input* precision; `CEIL`/`FLOOR`/`TRUNCATE` return *input
   precision + 1*; in all cases the scale is the scale argument clamped to
   `[0, input scale]` (full table in §4.3) [docs-archive: `functions/round`,
   `ceil`, `floor`, `trunc`, 2023]. The current pages replaced those examples
   with "precision large enough to encompass any possible result", which is
   vaguer but not contradictory. Take the archived rule as the target; one
   `SYSTEM$TYPEOF` probe (`ROUND(1.2345, 2)`, `CEIL(1.2345, 2)`) would confirm
   it has not drifted since 2023.
3. **`SIGN` return type — implemented as `NUMBER(38,0)`, still worth a probe.**
   The page has no `Returns` section in the 2020, 2023 or 2025 snapshots
   [docs-archive: `functions/sign`, 2020, 2023], and the documented output is
   displayed as `1` / `-1` / `0`. "Same type as the input" cannot be right for
   every input: `SIGN(-1.35e-10)` is `NUMBER(12,12)` and `1` at scale 12 needs
   13 digits. Phase 3 therefore returns an integer `NUMBER(38,0)`; one
   `SYSTEM$TYPEOF(SIGN(1.5))` probe would confirm it.
4. **`LN` domain — ANSWERED; out-of-domain trig still open.** An archived `ln`
   page states "If the input expression is less than or equal to 0, an error is
   returned", so `LN(0)` and `LN(-1)` must **error**, not return `-inf`/`nan`
   [docs-archive: `functions/ln`, 2020]. For `ACOS(2)`, `ASIN(2)`, `ATANH(1)`,
   `COT(0)` no page (current or archived) states the behaviour; `acos` only
   constrains the argument to `[-1.0, +1.0]` [docs-archive: `functions/acos`,
   2020]. Proposal for those: keep NaN/±inf, document the choice.
5. **`SUM`/`AVG` result types — RESOLVED from the docs' example tables.** The
   prose never states a type, but the outputs do: `SUM(DECIMAL(10,5))` prints
   `22.30000` (five decimals) and `AVG(DECIMAL(10,5))` prints `5.85000000000`
   (eleven), while `AVG(INT)` prints `1.800000` (six) [docs: `functions/sum`,
   `functions/avg` example tables]. So:
   - `SUM(NUMBER(p,s))` → `NUMBER(38, s)` — **landed** for column arguments.
   - `AVG(NUMBER(p,s))` → `NUMBER(38, s + 6)` — **landed**, with the batch
     rescaled to the declared scale (`AVG(INT)` → `2.000000`, `AVG(NUMBER(10,5))`
     → `4.43333333300`).
   - `AVG` over an **expression** (`AVG(d + 0)`) is now declared too: the
     argument's type comes from the planner (`ExprSchemable::get_type`), so it
     is `NUMBER(38, s+6)` and the batch is rescaled to match.
   - `MEDIAN` remains unverified: the docs example prints `MEDIAN(DECIMAL(10,2))`
     as `20.00000` (five decimals), which does not follow from either rule, so it
     keeps the argument's own type. That rounds an even-count median to the
     input scale — `MEDIAN(1.25, 2.50)` at `NUMBER(10,2)` is `1.87`, not
     `1.87500` — so the deviation is a value-precision one, not just metadata.
6. **NaN sign and signed zero.** `LN(-1)` produces a negative NaN that sorts
   below `-inf`, violating R5; `-0.0 = 0.0` is FALSE under `totalOrder` while
   IEEE/Snowflake treat the two as equal (the docs only show `-0.0::FLOAT` as a
   syntax example, they never state the comparison result). Proposal:
   canonicalise NaN to positive on every numeric output, and normalise `-0.0` to
   `0.0` on FLOAT ingest and output. Both need a test that fails before the fix.
7. **DECFLOAT — DECIDED: excluded.** See §9 phase 7 and D7. `DECFLOAT` as a
   type, a cast target, or through `TO_DECFLOAT` raises one explicit message;
   the `DECFLOAT '…'` literal form cannot be intercepted (parser limitation) and
   fails as an unknown column. Revisit only if a user needs it: it is a
   storage/ordering/arithmetic subsystem, not a rewrite.
8. **`NORMAL`/`UNIFORM` determinism — RESOLVED.** The docs state that the
   optional third argument is a seed that "allows random sequences to be
   repeated", and that `NORMAL(0,1,1234)` / `UNIFORM(1,10,1234)` reproduce their
   sequences [docs: `functions/normal`, `functions/uniform`]. So determinism is
   required; the generator *algorithm* is not documented, so reproduce
   determinism per seed, not Snowflake's exact values. Also documented:
   `UNIFORM` returns an integer when `min` and `max` are both integers, and
   `RANDOM([seed])` is a 64-bit integer [docs: `functions/random`].

---

## 13. Implementation status

### What landed: phases 0–6

| File | Change |
|---|---|
| `engine/num_semantics.rs` (new) | R2 operator table (`binary_result`) with the 38/37 caps, scale-argument clamping (`scale_arg_output`), the `ROUND` vs `CEIL`/`FLOOR`/`TRUNC` output-precision helpers, literal typing (`literal_precision_scale`) and exponent normalisation (`positional_number`). Pure functions, 9 unit tests. |
| `engine/num_rewrite.rs` (new) | Context-free AST pass: `NUMBER`/`DECIMAL`/`NUMERIC`/`DEC` cast targets → `DataType::Numeric` (bare `NUMBER`/`DECIMAL` and the `(p)` form become scale 0, i.e. `(38,0)`/`(p,0)` — Snowflake's default, *not* DataFusion's `(38,10)`, so all four spellings agree); precision/scale validated with the same `parse_number_type` rule as DDL, so `NUMBER(39,0)` is an error instead of a `Decimal256` that the wire reports as text; exponent literals → positional, including numeric *string* literals in a numeric cast (`'1e3'::NUMBER(10,2)`); literals outside `NUMBER(38,37)` → `100046 (22003)`. 11 unit tests. |
| `engine/mod.rs` | declares both modules and applies the pass once to every parsed statement, so `SELECT`, `INSERT`, `UPDATE`, CTAS and `DESCRIBE` all see it. |
| `engine/json_rewrite.rs` | new `numeric_type_parts` helper so variant casts still route to `sf_cast_decimal` after `num_rewrite` has normalised the type — the two rewrites now commute. |
| `engine/num_udf.rs` (new) | `sf_num_{add,sub,mul,div,mod}`, the five Snowflake arithmetic operators as UDFs. Each reports Snowflake's `(precision, scale)` from the operand types at plan time (`return_type`, so `cursor.description` is right) and computes at that scale in `i256`: exact division with half-away-from-zero rounding, division/`%` by zero → `100051 (22012)`, range-checked against the computed precision → `100046 (22003)`. `FLOAT` on either side short-circuits to `FLOAT`, and integer operands are `NUMBER(38,0)`.
| `engine/num_rewrite.rs` | `* / %` always become `sf_num_*`; `+`/`-` only when both operands are *statically* numeric, because `DATE ± INTEGER` and `DATE ± INTERVAL` are valid and a context-free rewrite cannot see column types. Integer-literal operands are wrapped in `CAST(… AS DECIMAL(p,0))` so the literal's digit count feeds the result type (`1 + 1` is `NUMBER(2,0)`).
| `engine/num_udf.rs` | `sf_num_sign`, `sf_num_square`, `sf_num_factorial`, `sf_num_div0`, `sf_num_div0null`, `sf_num_width_bucket`, `sf_num_ln`, `sf_num_log` — the phase-3 function surface, including the `LOG`/`LN` domains and `WIDTH_BUCKET`'s documented range checks.
| `engine/num_rewrite.rs` | name dispatch for those functions (with literal wrapping and `MOD` → `sf_num_mod`), `LOG` arity enforcement, and `TRUNCATE` → `TRUNC`.
| `engine/num_udf.rs` | `sf_num_round`, `sf_num_ceil`, `sf_num_floor`, `sf_num_trunc`: output `(precision, scale)` from the input type and the *constant* scale argument (`return_field_from_args`), with `ROUND` keeping the input precision and the other three adding one carry digit. Values are rounded at the requested position (negative scales included) with half-away-from-zero, half-to-even, ceil, floor and truncation modes; `FLOAT` in ⇒ `FLOAT` out.
| `engine/num_rewrite.rs` | `Expr::Ceil`/`Expr::Floor` (including the 1-argument `… TO NoDateTime` form), `ROUND` (1–3 arguments and Snowflake's `EXPR => / SCALE => / ROUNDING_MODE =>` named form), numeric `TRUNC`/`TRUNCATE`, and the temporal overload `TRUNC(date, 'MONTH')` → `DATE_TRUNC('MONTH', date)`.
| `engine/num_udf.rs` | `sf_num_to_number` / `sf_num_try_to_number`: the `TO_NUMBER`/`TO_DECIMAL`/`TO_NUMERIC` family and its `TRY_` forms, plus `AS_NUMBER`. Snowflake's 38/0 defaults, precision/scale from constant arguments, an optional encoded format mask as a fourth argument, half-up rounding when the scale shrinks, exponent notation, whitespace after a sign, VARIANT text (quoted strings, `true`/`false`, JSON `null` → NULL), FLOAT/BOOL/INTEGER inputs; `100039 (22003)` out of range, `100038 (22018)` unparseable or not matching the mask, NULL for the `TRY_` forms.
| `engine/num_format.rs` (new) | The numeric subset of Snowflake's SQL format models, for `TO_NUMBER`: `9`, `0`, `.`, `,`, `$`, `S`, `MI`, the `FM` modifier, `TM9`, and the locale separators `D`/`G` (Snowflake's default locale: `.` and `,`; there is no locale setting, and the docs' rule for other locales is to swap the characters in the input first), parsed in Snowflake's default *lax* mode — group separators are optional but, where present, their digit counts must match the mask right-aligned (a separator in the fraction never matches); spaces are padding; `MI` matches `+`; a `0` element requires a digit; the currency symbol must precede the digits. Unsupported elements — `X`, `EE…`, `RN`, `%`, `D`/`G`, `B`, `FX`, quoted literals — and malformed masks (a sign element between digits, a trailing separator, `TM9` combined with digit positions, `$` after the digits) are rejected at rewrite time with one explicit message, so no mask is silently misread. `clean_input` borrows the input when it needs no cleaning. 9 unit tests.
| `engine/num_rewrite.rs` (temporal casts) | `CAST(x AS TIMESTAMP_NTZ[(p)])` and its `DATETIME` alias → `TIMESTAMP(p)`, which is the node DataFusion plans; a precision inside a storage unit is normalised to that unit (so `TIMESTAMP_NTZ(1)` reports precision 3). `TIMESTAMP_TZ` casts are left untouched for `tz_rewrite` (which produces the hidden offset column, so they work); `TIMESTAMP_LTZ` casts are rejected by name with the reason (see §13 outstanding).
| `engine/num_rewrite.rs` | name dispatch for that family; a mask is validated and encoded at rewrite time (an empty string is dropped, an unsupported element errors), and non-constant precision/scale is left unrewritten. Also labels every projection this pass rewrites with the SQL text the user wrote, so `cursor.description` reports `TO_NUMBER('1', '99.9')` rather than the internal `sf_num_to_number(…)` call.
| `engine/num_udf.rs` | `sf_num_bitand/bitor/bitxor/bitnot/bitshiftleft/bitshiftright/bin` (64-bit, negative shift reverses direction); `sf_num_is_integer/is_decimal/is_double` on VARIANT text; `sf_num_normal/uniform` seeded by `gen` (deterministic per seed and row, splitmix64; `UNIFORM` returns an integer when both bounds are integers).
| `engine/mod.rs` | aggregate result typing: `declared_from_plan` now resolves a projection column back to the aggregate output (`SUM(d) AS total` included) and declares `SUM(NUMBER(p,s))` as `NUMBER(38,s)` — Snowflake's type, where DataFusion reports the widened precision. `AVG` is not declared yet: its scale is `s + 6`, so metadata and value must move together (§13).
| `engine/session.rs` | registers the six `sf_num_*` UDF sets.
| `error.rs` | `NumberOutOfRange` → `100046 (22003)`, `DivisionByZero` → `100051 (22012)`; `From<DataFusionError>` unwraps emulator errors carried out of a UDF via `DataFusionError::External`, and `From<EmulatorError> for DataFusionError` wraps them. It also flattens `DataFusionError::Context`, so a wrapped failure reports its cause — `CAST('not a timestamp' AS TIMESTAMP_NTZ)` now says "Error parsing timestamp from 'not a timestamp'" instead of only "Optimizer rule 'simplify_expressions' failed", while an emulator error wrapped in a context keeps its Snowflake code. |

Verified behaviour [probe, `target/debug/snowflake-emulator`]:

- `1e3` → `1000`, `1E2` → `100`, `1.5e3` → `1500`, `1e10` → `10000000000`,
  `1.35e-10` → `NUMBER(12,12)`.
- `1e40`, `1e308`, `1e-39` and a 39-digit integer raise `100046 (22003)`; a
  38-digit integer still round-trips.
- `1::NUMBER` → `NUMBER(38,0)`, `1::NUMBER(3,2)` → `1.00` `NUMBER(3,2)`,
  `CAST(1 AS NUMBER(3,2))` → same, `1::NUMBER(10)` → `NUMBER(10,0)`.
- Variant regression: `PARSE_JSON('{"n": 1.005}'):n::NUMBER(3,2)` → `1.01`.
- All four spellings agree: `1.5::NUMBER`, `1.5::DECIMAL`, `1.5::NUMERIC` and
  `1.5::DEC` all return `2` (`NUMBER(38,0)`), while `::DECIMAL(10,2)` is `1.50`.
- Cast specs are validated like DDL: `NUMBER(39,0)`, `NUMBER(0,0)`, `NUMBER(3,5)`,
  `NUMBER(10,38)` and a scale too large for `i64` all raise
  `001001 Unsupported feature: NUMBER …`, the same message a table definition
  gets, instead of a `Decimal256`/text column or a wrapped value.
- `'1e3'::NUMBER(10,2)` → `1000.00`, `'1.35e-10'::NUMBER(30,12)` →
  `NUMBER(30,12)`, `CAST('1e3' AS NUMBER)` → `1000`; `'abc'::NUMBER(10,2)` still
  errors, and `'1e40'::NUMBER(38,0)` returns `100046`.
- Review pass: the AST pass was exercised against `VALUES`, `LIMIT`, `DEFAULT`,
  `INSERT`, `UPDATE`, CTAS, `TRY_CAST`, `WHERE`, and the `.5e1`/`5.e1`/`0e0`/
  `-1e3` literal forms; `tests/connector` is 121 passed / 1 pre-existing
  environment failure (the connector removed `PARAMETER_TIMEZONE`).
- `cargo test --lib`: 62 passed. `cargo clippy --all-targets`: clean.

Phase 1b/2 operators [probe]:

| expression | result | `NUMBER(p,s)` |
|---|---|---|
| `1/2` | `0.500000` | `(7,6)` |
| `7/2*2` | `7.000000` | `(8,6)` |
| `1+1` | `2` | `(2,0)` |
| `1.5+2.25` | `3.75` | `(4,2)` |
| `10.1/2.1` | `4.8095238` | `(10,7)` |
| `10.001/0.001` | `10001.000000000` | `(14,9)` |
| `0.1*0.0000000000001` | `0E-13` | `(13,13)` |
| `12.5 % 0.5` | `0.0` | `(3,1)` |
| `-3 % 2` | `-1` | `(1,0)` |
| `1/0`, `5 % 0`, `1.0/0.0` | error `100051 (22012)` | — |
| `1.0::FLOAT/2` | `0.5` | FLOAT |
| `SUM(x)/COUNT(*)` over `(1),(2)` | `1.500000` | `(38,6)` |
| `DATE + 1`, `DATE - DATE`, `DATE - INTERVAL` | unchanged | — |

Phase 3 functions [probe]:

| expression | result |
|---|---|
| `MOD(3,2)` / `MOD(-3,2)` / `MOD(4.5,1.2)` | `1` / `-1` / `0.9` (`NUMBER(2,1)`); `MOD(5,0)` → `100051 (22012)` |
| `SIGN(5)` / `SIGN(-1.35e-10)` / `SIGN(0)` / `SIGN(-2.5)` | `1` / `-1` / `0` / `-1`, all `NUMBER(38,0)` |
| `SQUARE(3.15)` / `SQUARE(2)` | `9.9225` / `4.0`, wire type `real` |
| `FACTORIAL(0/20/33)` | `1` / `2432902008176640000` / `8683317618811886495518194401280000000`, `NUMBER(38,0)`; `34` and `-1` error |
| `DIV0(1,0)` / `DIV0(1,2)` / `DIV0NULL(1,NULL)` / `DIV0(1,NULL)` | `0.000000` / `0.500000` / `0.000000` / NULL, `NUMBER(7,6)` |
| `WIDTH_BUCKET(290000,200000,600000,4)` / `(199999,…)` / `(600000,…)` | `1` / `0` / `5` |
| `LN(10)` / `LN(0)` / `LN(-1)` | `2.302585093` / error / error |
| `LOG(2,8)` / `LOG(10)` / `LOG(1,10)` / `LOG(2,0)` | `3` / arity error / base error / argument error |
| `TRUNCATE(3.14,1)` | `3.10` (values right; the `NUMBER(4,1)` output type is phase 4) |

Phase 4 rounding [probe] — the archived return-type examples now hold exactly:

| expression | result | `NUMBER(p,s)` |
|---|---|---|
| `ROUND(135.135)` | `135` | `(6,0)` = input precision |
| `ROUND(33.33,-1)` | `30` | `(4,0)` |
| `ROUND(135.135,1)` | `135.1` | `(6,1)` |
| `ROUND(2.5,0)` / `ROUND(-2.5,0)` | `3` / `-3` | `(2,0)` |
| `ROUND(2.5,0,'HALF_TO_EVEN')` / `ROUND(-2.5,0,'HALF_TO_EVEN')` | `2` / `-2` | `(2,0)` |
| `ROUND(EXPR=>-2.5, SCALE=>0, ROUNDING_MODE=>'HALF_TO_EVEN')` | `-2` | `(2,0)` |
| `CEIL(135.135)` | `136` | `(7,0)` = input precision + 1 |
| `CEIL(33.33,-1)` | `40` | `(5,0)` |
| `CEIL(135.135,1)` | `135.2` | `(7,1)` |
| `FLOOR(-975.975)` / `FLOOR(135.135,-2)` | `-976` / `100` | `(7,0)` |
| `TRUNC(-9.6)` / `TRUNC(135.135,-2)` | `-9` / `100` | `(3,0)` / `(7,0)` |
| `TRUNCATE(3.14,1)` | `3.1` | `(4,1)` |
| `TRUNC(DATE '2024-01-15', 'MONTH')` / `TRUNC(ts_col, 'HOUR')` | `2024-01-01` / `13:00` | temporal overload |
| `ROUND(3.14159::FLOAT,2)`, `CEIL(1.5::FLOAT)`, `TRUNC(1.9::FLOAT)` | `3.14`, `2.0`, `1.0` | FLOAT |
| `ROUND(1::NUMBER(10,2),1)` / `TRUNC(1::NUMBER(10,2),1)` | `1.0` / `1.0` | `(10,1)` / `(11,1)` |

### Remaining deviations

- Outside an arithmetic operand, an integer literal is still `Int64`, so
  `SELECT 1` reports `NUMBER(38,0)` (Snowflake: `NUMBER(1,0)`). D4's global
  literal typing is not landed; only operator operands get the digit-count cast.
- `+`/`-` are only rewritten when both operands are statically numeric, so
  `column + 1` and `column + column` keep DataFusion's precision (values are
  correct). A typed planner hook would be needed to do better without breaking
  `DATE ± INTEGER`.
- An integer operand that reaches a `sf_num_*` call without the cast (for example
  a `COUNT(*)`) is typed `NUMBER(38,0)`, which matches Snowflake for aggregates
  but not for a bare unary literal such as `-1 / 2`'s dividend.
- A non-constant scale argument makes `return_field_from_args` fall back to the
  input scale, which is the documented rule, but the value is then computed per
  row — fine, just not exercised by a connector test yet.
- `CAST(x AS TIMESTAMP_NTZ)` still fails with "Unsupported SQL type
  TIMESTAMP_NTZ": the planner does not map that custom type in a cast. That is
  a temporal-cast gap (pre-existing, outside this plan); `TRUNC(ts_col, part)`
  and `DATE_TRUNC` work when the value already has a timestamp type.
- `SIGN` returns `NUMBER(38,0)` here. That is the only type consistent with the
  documented `-1 / 1 / 0` display, but the page has no `Returns` section, so it
  is still worth one `SYSTEM$TYPEOF(SIGN(1.5))` probe.
- `WIDTH_BUCKET` computes in `f64`, so values beyond 2^53 are not rejected even
  though the docs bound them; the bucket arithmetic itself is exact within that
  range.
- A **VARCHAR column** cast to `NUMBER` still goes through Arrow's string
  cast, which rejects exponent notation: `s::NUMBER(10,2)` on `'1e3'` fails
  where a *string literal* now succeeds. Fixing that needs a conversion UDF
  (phase 6, same place as `TO_NUMBER`), not a context-free rewrite.
- `'abc'::NUMBER(10,2)` errors inside the optimizer (`simplify_expressions`)
  rather than with a conversion error. Snowflake errors too, so the behaviour
  matches; the message is the remaining gap.

Phase 6a conversions [probe] — matches the docs' own example table:

| expression | result |
|---|---|
| `TO_NUMBER('12.3456')` / `TO_NUMBER('98.76546')` | `12` / `99` |
| `TO_NUMBER('12.3456',10,1)` / `('98.76546',10,1)` | `12.3` / `98.8` |
| `TO_NUMBER('12.3456',10,8)` | `12.34560000` `NUMBER(10,8)` |
| `TO_NUMBER('12.3456',10,9)` | error `100039 (22003)` |
| `TO_NUMBER('- 0.1',9,5)` | `-0.10000` |
| `TO_NUMBER('1e3')` / `('1', '')` | `1000` / `1` |
| `TO_NUMBER('abc')` / `TRY_TO_NUMBER('abc')` | error `100038 (22018)` / NULL |
| `AS_NUMBER(1.5)`, `TO_NUMBER(TRUE)`, `TO_NUMBER(1.5::FLOAT)` | `2`, `1`, `2` |
| `TO_NUMBER(varchar_col, 10, 2)` on `'12.3456'` | `12.35` — closes the string-column case F2 left open |
| `TO_NUMBER('1,234.56','999,999.99',10,2)` / `('1234.56', same)` | `1234.56` / `1234.56` (grouping optional in lax mode) |
| `TO_NUMBER('$1,234.56','$999,999.99',10,2)` | `1234.56`; `'$…'` against a mask without `$` errors |
| `TO_NUMBER('12.5-','999.9MI',10,1)` / `('12.5+','999.9S',10,1)` | `-12.5` / `12.5` |
| `TO_NUMBER(' 12','0000',10,0)` / `('0012','0000',10,0)` | error / `12` (a `0` element needs its digit) |
| `TO_NUMBER('1.5','TM9',10,2)` | `1.50` |
| `TO_NUMBER('1','0X')` / `('1','EEEE')` / `('1','RN')` | one `001001` message naming the unsupported element |
| `TO_NUMBER('1,234.56','999G999D99',10,2)` | `1234.56` (default locale: `G`=`,`, `D`=`.`); `'12,34.56'` rejected by the group rule |
| `CAST('2024-01-15 13:45:00' AS TIMESTAMP_NTZ)` / `(…(3))` / `(AS DATETIME)` | timestamp, `timestamp_ntz` precision 9 / 3 / 9; CTAS round-trips as `TIMESTAMP_NTZ(9)` |
| `TO_NUMBER(PARSE_JSON('123.45'),10,2)`, `TO_NUMBER(PARSE_JSON('"1e3"'))` | `123.45`, `1000` |

Phase 6b [probe]:

| expression | result |
|---|---|
| `BITAND(6,3)` / `BITOR(6,3)` / `BITXOR(6,3)` / `BITNOT(6)` | `2` / `7` / `5` / `-7`, `NUMBER(38,0)` |
| `BITSHIFTLEFT(1,4)` / `BITSHIFTRIGHT(16,2)` / `BITSHIFTLEFT(4,-2)` | `16` / `4` / `1` |
| `BIN(6)` / `BIN(0)` | `'110'` / `'0'`, VARCHAR |
| `IS_INTEGER(PARSE_JSON('-17'))` / `(PARSE_JSON('123.12'))` / `(PARSE_JSON('"abc"'))` | TRUE / FALSE / FALSE |
| `IS_DECIMAL(PARSE_JSON('123.12'))` / `(PARSE_JSON('-17'))` | TRUE / TRUE |
| `IS_DOUBLE(PARSE_JSON('1.912e2'))` / `(PARSE_JSON('123.12'))` | TRUE / FALSE |
| `IS_INTEGER(NULL)` | NULL |
| `UNIFORM(1,10,42)` twice / `UNIFORM(1.5,2.5,7)` | `3`, `3` (integer) / a FLOAT, repeatable |
| `NORMAL(0,1,1234)` twice | identical FLOAT, repeatable |

### Phase 8 status: closed by construction

- `LN(-1)` now raises `001003 Invalid argument to LN: -1`, so the negative-NaN
  source is gone; `LN(-1) > 1.0::FLOAT` is an error rather than FALSE.
- `'-0.0'::FLOAT = '0.0'::FLOAT` → TRUE, `1.0::FLOAT / '-0.0'::FLOAT` →
  `100051 (22012)`, `ACOS(2) > 1.0::FLOAT` → TRUE, `'NaN' = 'NaN'` → TRUE.
- Remaining in this area: an unparseable string cast (`'abc'::NUMBER(10,2)`)
  still fails inside the optimizer's `simplify_expressions` rather than with a
  conversion error. That is conversion-surface work (phase 6), not NaN work.

### Outstanding

The numeric surface is complete for everything the docs specify, except the
items below. Each is either an explicit, tested rejection or a documented
deviation — there are no silent gaps:

| Item | State | Why it is not done |
|---|---|---|
| `TO_NUMBER` format models outside the numeric subset | supported: `9`, `0`, `.`, `,`, `D`, `G`, `$`, `S`, `MI`, `FM`, `TM9`, with group positions, currency position and the `0`-digit rule enforced; everything else (`X`, `EE…`, `RN`, `%`, `B`, `FX`, quoted literals) rejected explicitly | the remaining elements are output-oriented or hexadecimal forms; a wrong guess would silently misparse |
| `MEDIAN` type and value precision | DataFusion's (the argument's own type), so an even-count median is rounded to the input scale | the docs only say "FLOAT or DECIMAL depending upon the input", and their example prints `MEDIAN(NUMBER(10,2))` as `20.00000` (five decimals), which follows no rule that also fits `SUM`/`AVG`. The deviation is not metadata-only: `MEDIAN` over `(1.25, 2.50)` at `NUMBER(10,2)` returns `1.87`, where Snowflake keeps five decimals (`1.87500`). Fixing it means declaring `NUMBER(38,?)` *and* rescaling the batch, and the `?` needs one `SYSTEM$TYPEOF(MEDIAN(x))` probe. |
| `+`/`-` on non-statically-numeric operands | correct values, DataFusion's precision | a context-free rewrite cannot tell `date_col + 1` from `n + 1` |
| `NORMAL`/`UNIFORM` values | deterministic per seed, not Snowflake's sequence | the PRNG is undocumented |
| full `DECFLOAT` | excluded (D7), one explicit message | storage/ordering/arithmetic subsystem (§9 sketches the shape) |
| `CAST(x AS TIMESTAMP_LTZ)` | explicit `001001` message naming the reason | `TIMESTAMP_LTZ` is displayed in the session timezone, which this engine only tracks for a column (via `tz_rewrite`), not for a scalar cast. `TIMESTAMP_TZ` casts *are* supported by that layer, hidden offset column included; assigning into a `TIMESTAMP_LTZ` column also works |
| `CAST('not a timestamp' AS TIMESTAMP_NTZ)` | errors with the cause surfaced (`100132`, "Error parsing timestamp from 'not a timestamp'"), still under DataFusion's "Optimizer rule … failed" prefix | the pre-existing constant-fold path for an unparseable string cast; the message is actionable now, though neither Snowflake's exact text nor its code |

---

## Appendix A — source pointers

- Snowflake docs, all read during this research (starting point
  `sql-reference/functions-numeric`, plus the per-function pages for all 37
  names): `functions-numeric`, `data-types-numeric` (§Numeric constants,
  §Special values, §DECFLOAT), `operators-arithmetic`
  (§Scale and precision in arithmetic operations), `functions/abs`, `ceil`,
  `floor`, `mod`, `round`, `sign`, `trunc`, `cbrt`, `exp`, `factorial`, `pow`,
  `sqrt`, `square`, `ln`, `log`, `acos`, `asin`, `atan`, `atan2`, `atanh`,
  `cos`, `cosh`, `cot`, `degrees`, `pi`, `radians`, `sin`, `sinh`, `tan`,
  `tanh`, `div0`, `div0null`, `width_bucket`, `to_decfloat`,
  `try_to_decfloat`, `sum`, `avg`, `median`, `normal`, `uniform`, `random`,
  `system_typeof`, `typeof`, `cast`, `data-type-conversion` (the
  `SYSTEM$TYPEOF(IFNULL(12.3, 0))` example: literal types), `data-types-user-defined`
  (the `age = NUMBER(3,0)` addition example: `a+b` → `NUMBER(4,0)`, which
  confirms R2), `constructs/values` (error `100039`),
  `release-notes/bcr-bundles/2026_07/bcr-2383` (error `100046`),
  `functions/normal`, `functions/uniform`, `functions/random`.
- `web.archive.org` snapshots (fetched through the CDX API
  `web.archive.org/cdx/search/cdx?url=…`), used where Snowflake has since
  removed a rule: `functions/round` 2023-03-29, `functions/ceil` 2023-03-29,
  `functions/floor` 2023-03-29, `functions/trunc` 2023-03-29 (exact return
  types); `functions/ln.html` 2020-09-23 (domain error, always-FLOAT);
  `functions/sign.html` 2020-09-25 and `functions/sign` 2023-03-29 (absence of a
  `Returns` section); `functions/acos.html` 2020-09-18 (argument range);
  `functions/avg.html`, `functions/sum.html` 2020 (absence of result types).
- DataFusion 55.2.0 / arrow 59.3.2:
  `datafusion-functions-55.2.0/src/math/{mod,abs,ceil,floor,round,trunc,log,
  power,factorial,decimal,signum}.rs`,
  `datafusion-sql-55.2.0/src/planner.rs:787-800` (type conversion),
  `datafusion-sql-55.2.0/src/expr/mod.rs:598-620` (`Ceil`/`Floor` scale),
  `datafusion-55.2.0/src/execution/context/mod.rs:1634` (`register_udf`
  overwrite), `arrow-ord-59.3.2/src/cmp.rs:66-119` (float comparisons use
  IEEE `totalOrder`).
- This repo: `engine/session.rs` (config + registration),
  `engine/mod.rs:1011` (`result_columns`), `:1089` (`declared_expression`),
  `:1198-1302` and `:1720` (rewrite call sites), `:3335`
  (`rewrite_session_functions`), `engine/tz_rewrite.rs:377-461` (name dispatch
  template) and `:399-415` (`DATE_TRUNC`), `engine/json_udf.rs:128`/`:1306`
  (`function_type`/`udfs`), `engine/tz_udf.rs:563`/`:600`, `model/types.rs:290`
  (`arrow_type`), `:412` (`precision_scale`), `:446-490` (validation),
  `:693` (`from_arrow`), `tests/connector/conftest.py`.
