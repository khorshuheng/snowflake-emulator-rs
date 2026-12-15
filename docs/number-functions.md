# Number functions

What this emulator answers for Snowflake's numeric surface — functions, literals
and the arithmetic operators — and where it deliberately differs. Every statement
is either read off `docs.snowflake.com` (the page is named) or enforced by a test.

Citations name their source, because here the source is the point:

- `[docs]` — read on `docs.snowflake.com`, page named.
- `[docs-archive]` — read on a `web.archive.org` snapshot, dated in the citation.
  Snowflake has quietly *removed* statements from its docs (`LN`'s domain error,
  the exact `ROUND`/`CEIL`/`FLOOR`/`TRUNC` return types), so the archived page is
  the only place the rule still exists.
- `[typedoc]` — a type quoted from a doc example that prints `SYSTEM$TYPEOF(...)`.
  The docs almost never state a return type in prose; those examples
  (`sql-reference/functions/system_typeof`, `sql-reference/data-type-conversion`,
  `sql-reference/data-types-user-defined`) are the only place they state a
  literal's or an expression's type.
- `[probe]` — the SQL and its result, quoted. Where the two differ it says
  whether the account or this engine answered.
- `[live]` — observed on a live Snowflake account (key-pair auth, `PUBLIC` role,
  `COMPUTE_WH`): the statement and its `SYSTEM$TYPEOF` or
  `cursor.description`, quoted.

Scope. The whole `functions-numeric` category is in scope (**35 rows / 37
callable names**), plus everything the category silently depends on: the
arithmetic-operator precision/scale model (`operators-arithmetic`), numeric
literal typing (`data-types-numeric` §Numeric constants), FLOAT special values
(`'NaN'`/`'inf'`) and the `DECFLOAT` type. Neighbouring surfaces that a numeric
layer must own are listed in §2.3 but planned separately (§9 phases 6–7):
`TO_NUMBER`/`TO_DECIMAL`/`TO_DECFLOAT`, `IS_INTEGER`/`IS_DECIMAL`/`IS_NUMERIC`,
aggregate result typing, `NORMAL`/`UNIFORM`/`RANDOM`, and the bitwise expression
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

The emulator is pre-release with no deployed data, so — exactly as for
`semi-structured-types.md` and `string-functions.md` — Snowflake fidelity is the
only criterion. No compatibility constraint applies to choosing names, error
behaviour, or which built-ins get overridden.

## 1. How the layer is built

### 6.1 Layer map

```
SQL text
  │  engine/num_lit.rs        ← integer literal → DECIMAL(digits,0) (Snowflake typing)
  │                             exponent literal → positional DECIMAL(p,s)
  │                             (same quote-aware pre-parse style as
  │                              `normalize_timestamp_tz_literals`)
  ▼
sqlparser AST
  │  engine/num_rewrite.rs    ← VisitorMut, uppercase-name dispatch
  │     BinaryOp + - * / %    → sf_num_{add,sub,mul,div,mod}
  │     Ceil/Floor{Scale(n)}  → sf_num_{ceil,floor}(x, n)
  │     ROUND(_,_,mode)/named → sf_num_round(x, s, mode)
  │     TRUNC(date, part)     → `sf_tz_date_trunc` (existing)
  │     MOD/TRUNCATE/SIGN/DIV0/DIV0NULL/WIDTH_BUCKET/SQUARE arity normalisation
  │     DataType::Custom(NUMBER, [p,s]) → DataType::Numeric(PrecisionAndScale(p,s))
  │     FACTORIAL → sf_num_factorial (wide)
  ▼
session context
  │  engine/num_udf.rs        ← NumFunction enum + NumUdf: ScalarUDFImpl
  │                             udfs() registered in the session, beside tz_udf/json_udf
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
`str_semantics.rs` plays in the string layer.

### 6.2 Naming: `sf_num_*`, never shadowing builtins

The same trade-off as the string layer:

| Option | Consequence |
|---|---|
| Register UDFs named `round`, `ceil`, `trunc`, `abs`, `sign` | `register_udf` silently replaces, changing every query in the session; and it still cannot reach `Ceil{Scale}`, named arguments or the `%` operator, so the override is partial and therefore inconsistent. |
| Register `sf_num_*` and rewrite call sites | One rewriter arm per affected name; no global side effects; operator forms covered; `EXPLAIN` output stays unambiguous. |

**Take the second**, for the same reason as the string layer: the cases that
motivate the override cannot all be reached through the registry anyway.

Rule: a name is a **UDF** if Snowflake's call shape is expressible as
`name(args…)`; it is a **rewrite** if the planner blocks the shape (CEIL/FLOOR
scale, ROUND 3-arg, named arguments), the surface is an operator (`+ − * / %`),
the surface is a literal, or the call is overloaded by argument type (`TRUNC`).
Anything already correct is left alone.

### 6.3 Where not to hook

- **Not** in `rewrite_session_functions` — quote-unaware,
  operates on `statement.to_string()`, duplicated across call sites.
- **Not** by shadowing the builtin name (§6.2).
- **Not** by casting results in `result_columns` — metadata can be fixed there,
  but a scale that was never computed cannot be recovered by a cast (§4.1).

### 6.4 Wiring the visitor

There are five places a statement/expression can enter, and a numeric rewrite
must be applied to all of them or the same SQL behaves differently depending on
context (the same trap the string layer records):

| Entry | Location |
|---|---|
| `SELECT` execution |  (where `tz_rewrite::rewrite_select` runs) |
| `INSERT … VALUES` / `INSERT … SELECT` |  + `engine/insert_rewrite.rs` |
| `UPDATE … SET` |  |
| `CREATE TABLE … AS SELECT` | the CTAS path that reuses the select rewrite |
| binds / prepared statements | `engine/bindings.rs` (values, not AST) |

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

### 2.3 Neighbouring surfaces (outside the 37)

`TO_NUMBER`/`TO_DECIMAL`/`TO_NUMERIC` and their `TRY_` forms,
`TO_DECFLOAT`/`TRY_TO_DECFLOAT`, `AS_NUMBER`, `IS_INTEGER`/`IS_DECIMAL`/
`IS_NUMERIC`, numeric `TO_CHAR` format models, `NORMAL`/`UNIFORM`/`RANDOM`,
`BITAND`/`BITOR`/`BITXOR`/`BITNOT`/`BITSHIFTLEFT`/`BITSHIFTRIGHT`/`BIN`,
numeric aggregate result typing (`SUM`, `AVG`, `MEDIAN`, `STDDEV`, …), and the
`& | ^ ~ << >>` operators. All of these are implemented except
`TO_DECFLOAT`/`TRY_TO_DECFLOAT` (an explicit rejection, §4.9), the format-model
subsets noted under Known limits, and `IS_NUMERIC`, which does not exist in
Snowflake's reference.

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

*The "emulator" column is what this engine answers; the "Snowflake" column is
what a live account answers.*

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

Three literal classes: integer, decimal, exponent. All three are typed by the
digits written: precision is the significant integer digits plus the fraction
digits, scale is the fraction digits, with two details a live account settles
(`SYSTEM$TYPEOF` does not print them for the padded forms) — **a trailing zero in
the fraction is padding** (`1.0` is `NUMBER(1,0)`, `2.50` is `NUMBER(2,1)`) and
**the `0` before the point counts** (`0.1` is `NUMBER(2,1)`), and a literal whose
positional form no `NUMBER` can hold is a `FLOAT`. A literal's type is the one
thing the docs also state with examples, through `SYSTEM$TYPEOF` [typedoc]:

| literal | emulator (`SYSTEM$TYPEOF`) | Snowflake [live] |
|---|---|---|
| `1` | `NUMBER(1,0)` | `NUMBER(1,0)` (quoted) |
| `10000` | `NUMBER(5,0)` | `NUMBER(5,0)` (quoted) |
| `9223372036854775807` | `NUMBER(19,0)` | `NUMBER(19,0)` |
| `9223372036854775808` | `NUMBER(19,0)` | `NUMBER(19,0)` |
| `99999999999999999999` (20 digits) | `NUMBER(20,0)` | `NUMBER(20,0)` |
| `999…9` (39 digits) | `001067` out of representable range | `001067` |
| `1.0` | `NUMBER(1,0)` | `NUMBER(1,0)` |
| `2.50` | `NUMBER(2,1)` | `NUMBER(2,1)` |
| `1000.00` | `NUMBER(4,0)` | `NUMBER(4,0)` |
| `12.3` | `NUMBER(3,1)` | `NUMBER(3,1)` (quoted) |
| `0.0000000000001` | `NUMBER(14,13)` | `NUMBER(14,13)` |
| `1e3` / `1e10` | `NUMBER(4,0)` / `NUMBER(11,0)` = `1000` / `10000000000` | same (quoted for `1e10`) |
| `1.5e3` / `1.35e-10` | `NUMBER(4,0)` / `NUMBER(13,12)` | same |
| `1e38` / `1e40` / `0.000…1` (39 decimals) | `FLOAT` | `FLOAT` |

The docs define the grammar — `[+-][digits][.digits][e[+-]digits]`
[docs: `data-types-numeric#label-numeric-constants`] — and the `SYSTEM$TYPEOF`
examples settle the type: **an exponent literal is normalised to positional
`NUMBER`**, not FLOAT. `1e10` is `NUMBER(11,0)`, so the rule is "write the value
out positionally, then precision = its significant integer digits plus its
fraction digits, scale = fraction digits". A positional form that needs more than
38 integer digits or more than 37 fraction digits is a `FLOAT` [live]: `1e38`,
`1e39` and `1e308` (39 or more integer digits), and `1e-38`, `1e-39` and
`1.2e-39` (a scale past 37), all report `FLOAT` — the "losing digits" case the
docs describe [docs: `data-types-numeric`]. Only an *integer* literal beyond 38
digits is an error.

Two consequences of the type being the digits:

- The value is stored at the declared type, so the digits survive: `2.50 * 2` is
  `NUMBER(3,1)` and `1.0 + 1` is `NUMBER(2,0)`. `num_semantics::literal_precision_scale`
  is the single owner of the rule; the declared type of a projection literal and
  the `CAST` an arithmetic operand gets both read it.
- An integer literal above `i64::MAX` is still a `NUMBER`. The plan keeps it as
  `UInt64`, and the wire encoder widens a value that does not fit `Int64` to the
  declared `NUMBER(p,0)` instead of letting Arrow turn the row into NULL.

### 4.4a Text to `NUMBER`

A string cast to a fixed-point type — `'1e3'::NUMBER(10,2)`,
`CAST('1.6' AS INT)`, `TO_NUMBER(x, p, s)` — is read by `parse_decimal_outcome`,
not by Arrow's decimal cast, because Snowflake's grammar is its own:

- Surrounding whitespace is trimmed (`' 1e10 '` is `10000000000`); a space
  *inside* the number is not allowed (`'- 1e10'` errors).
- A missing mantissa or exponent reads as 0 — `'E'`, `'e5'`, `'.e5'`, `'1e'`,
  `'1e-'` are 0 or 1 — which `functions/to_decimal` states as "omitting the
  mantissa or exponent is allowed and is interpreted as 0". A dot with no digits
  (`'.'`) is also 0; `'-'`, `''` and `' '` are not numbers.
- A zero mantissa stays zero whatever the exponent says (`'0e999999999'`).
- Rounding is half away from zero into the target scale (`'9e-38'` at scale 37
  is `1e-37`, `'4e-38'` is `0`, `'2.5'::NUMBER(2,0)` is `3`).
- The two failure codes split on the 39-digit accumulator: a value that fits it
  but not the declared precision is `100039 (22003) … is out of range`
  (`'1e10'::NUMBER(5,0)`, `'1e38'::NUMBER(38,0)`), while one that overflows it is
  `100038 (22018) … is not recognized` (`'1e39'`, `'99e37'`, and
  `'1e38'::NUMBER(38,5)`). Undocumented; measured.
- Snowflake's integer family is `NUMBER(38,0)`, so a string cast to `INT` rounds
  and range-checks identically (`'1.6'::INT` is 2). A numeric, column or
  variant cast to any integer alias (`INT`, `INTEGER`, `BIGINT`, `SMALLINT`,
  `TINYINT`, `BYTEINT`) is that same 38-digit fixed-point conversion, so
  `1.5::INT` is 2 and `-2.5::INT` is -3.

A text value **written** to a fixed-point column is read the same way, because
the write path knows the column's declared type: `INSERT INTO t (n) VALUES
('0e-10')`, `INSERT INTO t (n) SELECT s FROM src` over a `VARCHAR` source and
`UPDATE t SET n = s` all store 0, and `'1.6'` written to an `INTEGER` column
stores 2 (`docs/dml.md`). A text *expression* the write pass cannot type — a
`CAST(… AS VARCHAR)` in the source, whose type only planning knows — still
reaches Arrow's cast.

### 4.4b `FLOAT` text

`FLOAT` is IEEE 754 double precision whatever the spelling — `FLOAT`, `FLOAT4`,
`FLOAT8`, `REAL`, `DOUBLE PRECISION` — per [docs:
`data-types-numeric#label-data-type-float`]. `CAST(f AS VARCHAR)` does not use
Arrow's formatter: it renders with Snowflake's own rule, measured against a live
account:

| magnitude | rule | example |
|---|---|---|
| `< 1` | 10 significant digits; scientific below `1e-4` | `0.1234567890123456` → `0.123456789`, `1e-5` → `1e-05` |
| `>= 1` | at most 9 decimals *and* 15 significant digits | `12345.678901234567` → `12345.678901235`, `1234567890123.4567` → `1234567890123.46` |
| `>= 1e15` | scientific, 15 significant digits | `1e16` → `1e+16`, `1e10` → `10000000000` |
| zero | signed | `-0.0` → `-0` |
| special | Snowflake's spellings | `inf`, `-inf`, `NaN` |

The exponent always carries a sign and at least two digits. `TO_VARCHAR(f)` with
no format uses the same rendering. `TO_CHAR`/`TO_VARCHAR` accept the text-minimal
models `TM`, `TM9` and `TME` [docs: `sql-reference/sql-format-models`]:

- `TM9` prints positionally. A fixed-point value keeps its declared scale
  (`1.50::NUMBER(10,2)` → `1.50`); a double prints from its shortest round-trip
  digits, switches to the exponent form past 39 integer digits (`1e39` → `1E39`)
  and prints `0` below `1e-38`.
- `TME` prints `d.ddd E±n` with one integer digit, trailing zeros dropped
  (`1e10::FLOAT` → `1E10`, `0.5::FLOAT` → `5E-1`, `0::NUMBER(10,2)` → `0E0`).
- `TM` uses the exponent form from 18 digits out (`1e17` positional, `1e18` →
  `1E18`), which is where a live account switches.

Fixed-position numeric pictures use the same element subset as `TO_NUMBER`:
`9`/`0` digit positions, `.` and `D` for the decimal point, `,` and `G` for the
group separator, `$` leading or trailing, `S`/`MI` leading or trailing, and `FM`
toggling fill and compact modes [probe]:

- In fill mode (the default), unused `9` positions and unused group separators
  are spaces; `0` elements zero-pad the integer from the leftmost `0` onward
  (`TO_CHAR(1.2, '9,000.00')` → `   001.20`) and preserve fractional zeros up to
  the last fractional `0` (`TO_CHAR(1.2, '9.090')` → ` 1.200`). `FM` drops those
  spaces for the elements after it, so `TO_CHAR(0, 'FM999.99')` → `0.`.
- A default sign reserves one leading position, blank for non-negative values
  and `-` for negatives; `S` prints `+`/`-`, `MI` prints a space/`-`, and `$`
  renders at its model position, so `TO_CHAR(12, '$99')` → ` $12` and
  `TO_CHAR(-7, '99MI')` → ` 7-`.
- Values are rounded half away from zero to the model's fractional width
  (`TO_CHAR(1.005, '9.99')` → ` 1.01`, `TO_CHAR(-2.5, '9')` → `-3`). An integer
  that overflows the model's positions replaces every digit position with `#`
  (`TO_CHAR(1234.5, '999.99')` → ` ###.##`, `TO_CHAR(-12345, '$9,999')` →
  `-$#,###`), and non-finite floats overflow the same way.
- A model has at most 38 digit positions (integer plus fraction); a longer one is
  rejected with `too many digits in numeric format`.

Still rejected by name: hexadecimal `X`, exponent `EE…`, roman `RN`, `%`, `B`,
`FX`, quoted/literal characters (`_`, `|` alternatives, `AUTO`), the `TM9(n,g)`
parameters and text-minimal models combined with `$`/`S`/`MI`, and fixed models
with no integer digit position. Malformed or unsupported output models raise
`100138 (22007)` (`Bad output format model … for FIXED`) rather than a silently
different picture.

### 4.5 Precision/scale metadata

`cursor.description` exposes `precision`, `scale` and `type_code`, and Snowflake
clients branch on them (Arrow/pandas, `NUMBER` vs `FLOAT` formatting,
`DESCRIBE`). Today the values come from `ResultColumn::from_arrow`, i.e. from whatever Arrow type DataFusion produced:

| query | emulator | Snowflake |
|---|---|---|
| `SELECT 1` | p1 s0 | `NUMBER(1,0)` [typedoc] — **same** |
| `SELECT 9223372036854775807` | p19 s0 | `NUMBER(19,0)` [live] — **same** |
| `SELECT 1e10` | p11 s0, value 10000000000 | `NUMBER(11,0)` [typedoc] — **same** |
| `SELECT 1.0` | p1 s0 | `NUMBER(1,0)` [live] — **same**: a trailing zero is padding |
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
 (`eq`, `neq`, `lt`, `gt`), implemented on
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
  `ACOS(2)` produces a positive NaN and behaves correctly.
  `LN` now raises for `expr ≤ 0`, which was the only path that produced a
  negative NaN; no `sf_num_*` UDF can return NaN (`/` and `%` by zero raise), so
  there is nothing left to canonicalise. A future NaN-producing UDF must
  canonicalise on output.
- **Signed zero is a contract mismatch.** The same doc comment says totalOrder
  "treats positive and negative zeros as different", i.e. `-0.0 = 0.0` is
  FALSE, while IEEE/Snowflake treat them as equal. Observed:
  `'-0.0'::FLOAT = '0.0'::FLOAT` → TRUE, which suggests the cast is simplified
  away before the kernel runs — the answer is right for a reason we do not
  control. Pin it with a test when the cast path changes.
- **String→FLOAT rejects text it cannot read with a conversion error.**
  `CAST('abc' AS FLOAT)` is `100038 (22018) Numeric value 'abc' is not
  recognized`, the code a live account returns; `'NaN'`, `'inf'`, `'-inf'`,
  `'1e308'` and `' .5e1 '` convert. `TO_DOUBLE` is the same conversion under its
  documented name, and `TRY_TO_DOUBLE` answers NULL instead of raising.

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
`{Integer, Number, Float, …}`, and `Float` is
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
function. It is excluded explicitly, the way `SEARCH` is excluded from the string
surface, and the exclusion must be
documented, because the docs now reference DECFLOAT in the `Returns` section of
`ABS`-adjacent functions.

### 4.10 `CASE`/`IFF` result branches

A `CASE` whose `THEN`/`ELSE` branches are of different types has one type in
Snowflake, and every branch is converted to it, so a value is printed at the
resolved scale [live]. Neither page states the rule — `functions/case` has no
returns section at all and `functions/iff` only says "can return a value of any
type" — so it is the pair rules of `sql-reference/data-type-conversion`, plus
the `NUMBER(18,5)` default stated on that page, confirmed one pair at a time:

| branches | result | conversion of the other side |
|---|---|---|
| `NUMBER` + `NUMBER` | `NUMBER(max integer digits, max scale)` | exact |
| `NUMBER` + `FLOAT` | `FLOAT` | exact |
| `NUMBER` + `BOOLEAN` | `BOOLEAN` | `0` → FALSE, anything else → TRUE |
| `NUMBER` + `VARCHAR` | the number, the text read as `NUMBER(18,5)` | text → number, `100038` |
| `NUMBER` + `DATE`/`TIMESTAMP` | the temporal type | text → date |
| `BOOLEAN` + `VARCHAR` | whichever comes **first** | text → `BOOLEAN` on the accept list (`100037`), or BOOLEAN → `'true'`/`'false'` |
| `NULL` + anything | the other type | — |

| expression | emulator | Snowflake [live] |
|---|---|---|
| `IFF(TRUE, 1, 2.5)` | `1.0`, `NUMBER(38,1)` | `1.0`, `NUMBER(2,1)` |
| `IFF(b, 1, c)` on `c NUMBER(5,2)` | `1.00` / `7.00`, `NUMBER(38,2)` | `1.00` / `7.00`, `NUMBER(5,2)` |
| `IFF(TRUE, 1, TRUE)` | `TRUE`, `BOOLEAN` | `TRUE`, `BOOLEAN` |
| `IFF(TRUE, 'true', TRUE)` | `'true'`, `VARCHAR` | `'true'`, `VARCHAR` |
| `IFF(TRUE, TRUE, 'a')` | `TRUE`, `BOOLEAN` | `TRUE`, `BOOLEAN` |
| `CASE WHEN b THEN 1 ELSE s END` on `s VARCHAR` | `1.00000` / `9.50000`, `NUMBER(38,5)` | `1.00000` / `9.50000`, `NUMBER(18,5)` |
| `CASE WHEN b THEN d ELSE '2020-03-04' END` | `DATE` | `DATE` |

Three details are measured rather than reasoned, and a fold over the branch types
gets all three wrong:

- **Order decides when `BOOLEAN` and text meet.** `IFF(TRUE, 'true', TRUE)` is
  the *text*, `IFF(TRUE, TRUE, 'a')` is the *boolean*. A three-branch mix follows
  the first branch the same way: `THEN 'a' … ELSE TRUE` is `VARCHAR` while the
  same three types with the number first are `BOOLEAN`.
- **A `NULL` branch takes no part**, so `THEN NULL WHEN … THEN 'a' ELSE TRUE` is
  decided by `'a'`.
- **A numeric string *constant* keeps its own type.** `data-type-conversion` says
  the `NUMBER(18,5)` default is for "numeric string arguments that aren't
  constants", and the difference is visible: `IFF(TRUE, '1', 2)` is `NUMBER(1,0)`
  in Snowflake, `IFF(TRUE, '1.5', 2)` is `NUMBER(2,1)`, and `IFF(TRUE, ' 1', 2)`
  — a space Snowflake would have to trim at run time — falls back to
  `NUMBER(18,5)`. `num_semantics::text_number_scale` owns that decision.

`IFF` needs no rule of its own: `str_rewrite` turns it into
`CASE WHEN c THEN a ELSE b END` before planning, so one implementation covers
both spellings, nesting included. `engine/case_types.rs` writes the conversion
into the plan — each branch is converted to the resolved type — because DataFusion
declares a `CASE` column as its first `THEN` branch's type while its executor
converts the branches; the conversion is what keeps the declared type and the
data in agreement. The pair table itself is `engine/common_types.rs`, shared with
the set-operation rewrite, and `common_types::literal_type` is what reads a string
constant as the number it spells — for a `UNION` branch as well.

A branch that is a literal carries the digits it was written with (§4.4), which
is what makes the resolved precision Snowflake's: `THEN 1 … ELSE 2.5` is
`NUMBER(2,1)`, not the `NUMBER(38,1)` an integer's storage width would give. A
branch that is a *column* contributes its declared type, so a `NUMBER(5,2)`
beside an integer is still `NUMBER(5,2)`.

### 4.11 `GREATEST`/`LEAST` and the `_IGNORE_NULLS` forms

`GREATEST` and `LEAST` return `NULL` when any argument is `NULL`, while
`GREATEST_IGNORE_NULLS` and `LEAST_IGNORE_NULLS` skip `NULL` arguments and
return `NULL` only when every argument is `NULL`. They are Snowflake UDFs
(`engine/conditional_udf.rs`), not DataFusion's built-ins, whose NULL sorts
smallest and is therefore skipped. Call shapes the rewrite does not accept (a
`DISTINCT`, `IGNORE NULLS`/`RESPECT NULLS`, window frame or filter) are rejected
rather than falling back to the built-in.

The first non-`NULL` argument determines the result type. A numeric first
argument widens across every numeric argument: `FLOAT` wins over fixed point and
fixed-point precision/scale merge, so `GREATEST(1, 3.5)` is `NUMBER(2,1)`,
`GREATEST(1, 3::INTEGER)` is `NUMBER(38,0)` and `GREATEST(1, 2.5::FLOAT)` is
`FLOAT`. A non-numeric first argument keeps its own type and converts the
others, so `GREATEST('b', 3)` is the text `b` and `LEAST('b', 3)` is the text
`3`; a text result reports the widest argument length (`GREATEST('a', 'long')` is
`VARCHAR(4)`). `SYSTEM$TYPEOF` reports the declared result accordingly, and an
incompatible pair such as `GREATEST(1, TRUE)` or `GREATEST(DATE '2024-01-01',
TRUE)` is rejected at plan time with `001044`, even over a zero-row input.
Conversion of a value that cannot be read as the result type raises Snowflake's
error (`100038` for `GREATEST(1, 'abc')`, `100037` for `GREATEST(TRUE, 'maybe')`,
`100040` for a bad date) instead of becoming `NULL`.

A semi-structured first non-`NULL` argument switches the call to the `VARIANT`
path, which keeps that argument's semi-structured type (`VARIANT`, `OBJECT` or
`ARRAY`), wraps SQL arguments as JSON, and compares JSON values in Snowflake's
VARIANT order (`docs/semi-structured-types.md` §6): numbers numerically, and
types by the rank `BOOLEAN < NUMBER < VARCHAR < OBJECT < ARRAY < NULL_VALUE`.
When the first argument is SQL-typed, later semi-structured arguments are
converted to its type instead, so `GREATEST(10, PARSE_JSON('2'))` is
`NUMBER(2,0)` and `GREATEST('a', PARSE_JSON('"z"'))` is the text `z`.

---


## 5. Where each function is implemented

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
| `ABS` | `ok` | a `−2^63` overflow is a *literal-typing* question, not an `ABS` bug |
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


## 6. Result metadata

Three gaps, all visible in `cursor.description` (and one in DML).

**Metadata.** `declared_expression` knows only
`json_udf::function_type`, so numeric expressions fall through to
`ResultColumn::from_arrow`. Fix: add
`num_udf::function_type(name, arg_types) -> Option<SnowflakeType>` next to the
existing call, in the same shape `str_udf::function_type` uses. That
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
`Text`/`BINARY` length checks, not in the UDFs.

---


## 7. Deviations from Snowflake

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

1. **Exponent literals beyond 38 digits — ANSWERED by a live probe.** An
   exponent literal with a positional form wider than `NUMBER` becomes a
   `FLOAT`: `TYPEOF(1e38)`, `TYPEOF(1e39)` and `TYPEOF(1e308)` all answer
   `DOUBLE`, and `1e-38`/`1e-39` do too (scale past 37). Nothing in the docs
   states this. See §4.4.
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
   13 digits. `ROUND` therefore returns an integer `NUMBER(38,0)`; one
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
   - `SUM(NUMBER(p,s))` → `NUMBER(38, s)`, for column arguments.
   - `AVG(NUMBER(p,s))` → `NUMBER(38, s + 6)`, with the batch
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
7. **DECFLOAT — excluded.** See D7. `DECFLOAT` as a
   type, a cast target, or through `TO_DECFLOAT` raises one explicit message;
   the `DECFLOAT '…'` literal form cannot be intercepted (parser limitation) and
   fails as an unknown column. Revisit only if a user needs it: it is a
   storage/ordering/arithmetic subsystem, not a rewrite.
8. **`NORMAL`/`UNIFORM`/`RANDOM` determinism — RESOLVED.** The docs state that
the optional third argument is a seed that "allows random sequences to be
repeated", and that `NORMAL(0,1,1234)` / `UNIFORM(1,10,1234)` reproduce their
sequences [docs: `functions/normal`, `functions/uniform`]. So determinism is
required; the generator *algorithm* is not documented, so reproduce
determinism per seed, not Snowflake's exact values. Also documented:
`UNIFORM` returns an integer when `min` and `max` are both integers, and
`RANDOM([seed])` is a 64-bit integer [docs: `functions/random`]. A live account
accepts a numeric seed or numeric text, rounds a fractional seed half away from
zero, repeats a seeded value within one row, varies it across rows, and refuses
`RANDOM(NULL)` with `100050 (22023)`.

---


## 8. Locked decisions

D1–D2 follow from the repo's pre-release stance (same reasoning as
`semi-structured-types.md` §8). D3–D7 are the choices the layer rests on.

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


## 9. Outstanding gaps and open questions

- A *bare* integer literal is still an `Int64` in the plan even though it is
  reported — and now stored — as the `NUMBER` its digits give (§4.4). The type is
  right on the wire and the value survives past `i64::MAX`, but an arithmetic
  shape this layer does not rewrite (`column + 1`, a `DATE ± INTEGER` argument)
  still sees `Int64`, so its precision is DataFusion's rather than the digit
  count's. `1.0`-style literals are unaffected: their type *is* the digits.
- A branch that is never taken is still converted when its operand is a
  constant: `IFF(TRUE, 1, 'a')` is `100038` here where Snowflake answers
  `1.00000`, because the engine folds constants before execution and Snowflake
  converts only the value it returns. The same is true of an explicit
  `'a'::NUMBER` in a dead branch, so this is the constant-folding layer rather
  than the branch rule.
- `BOOLEAN` beside a temporal branch has no rule: Snowflake rejects the
  statement (`001038`) while the planner here answers the temporal type
  (`CASE WHEN b THEN d ELSE TRUE END` is `DATE`).
- An unparseable value converted into a temporal branch reports the explicit
  cast's `100132` (Arrow's cast message) where Snowflake answers `100040` with
  the value quoted; the type and the accepted values match.
- `SYSTEM$TYPEOF`'s `[SBn]` annotation follows the value for a literal (§4.4) but
  not for a constant expression Snowflake evaluates while defining the statement:
  there the class is the folded value's, and here the narrowest class, because the
  value is only known while running.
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
  a temporal-cast gap (pre-existing, outside this layer); `TRUNC(ts_col, part)`
  and `DATE_TRUNC` work when the value already has a timestamp type.
- `SIGN` returns `NUMBER(38,0)` here. That is the only type consistent with the
  documented `-1 / 1 / 0` display, but the page has no `Returns` section, so it
  is still worth one `SYSTEM$TYPEOF(SIGN(1.5))` probe.
- `WIDTH_BUCKET` computes in `f64`, so values beyond 2^53 are not rejected even
  though the docs bound them; the bucket arithmetic itself is exact within that
  range.
- **`TYPEOF` of a `NUMBER` cast** follows the folded value, not the declared
  scale: `TYPEOF(1.0::NUMBER(10,1))` answers `INTEGER` where a live account
  answers `DECIMAL`. A literal answers by value on a live account too
  (`TYPEOF(1.0)` is `INTEGER`), so the fix needs the pre-folding expression.
- **`TO_DOUBLE(x, format)` is rejected** rather than applied: the documented
  format model is not implemented for the double conversion.
- **`IF` a `VARCHAR` reaches a VARIANT-only function it is not rejected.**
  `AS_DOUBLE('1e10')` returns NULL where a live account raises
  `001044 Invalid argument types for function 'AS_DOUBLE'`.
- **`cursor.description` reports scale 0** for `FLOAT` and `VARCHAR` columns
  where a live account reports NULL; the type code and precision agree.

Conversions, as the emulator answers them [probe] — matching the docs' own
example table:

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

Bitwise and predicate forms [probe]:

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
| `RANDOM(42), RANDOM(42)` / `RANDOM(42)` over 3 rows | same 64-bit integer per row / three different integers |
| `RANDOM()`, `RANDOM()` over 3 rows | different per row and per call |
| `RANDOM('42') = RANDOM(42)`, `RANDOM(1.5) = RANDOM(2)` | TRUE (numeric seed coercion; half away from zero) |
| `RANDSTR(3, RANDOM())` / `NORMAL(0,1,RANDOM())` / `UNIFORM(0,1,RANDOM())` | length-3 text / FLOAT / integer 0 or 1 |

### Known limits


The numeric surface is complete for everything the docs specify, except the
items below. Each is either an explicit, tested rejection or a documented
deviation — there are no silent gaps:

| Item | State | Why it is not done |
|---|---|---|
| `TO_NUMBER` format models outside the numeric subset | supported: `9`, `0`, `.`, `,`, `D`, `G`, `$`, `S`, `MI`, `FM`, `TM9`, with group positions, currency position and the `0`-digit rule enforced; everything else (`X`, `EE…`, `RN`, `%`, `B`, `FX`, quoted literals) rejected explicitly | the remaining elements are output-oriented or hexadecimal forms; a wrong guess would silently misparse |
| `TO_CHAR` format models outside the fixed-position subset | supported: `9`, `0`, `.`, `,`, `D`, `G`, `$`, `S`, `MI`, `FM`, with fill/compact mode, per-element layout, half-away-from-zero rounding, `#` overflow, the leftmost-`0`/fractional-`0` rules and a 38-digit cap; remaining: `X`, `EE…`, `RN`, `%`, `B`, `FX`, quoted literals, `TM9(n,g)` parameters, text-minimal models combined with sign/currency, and models with no integer digit position | the remaining elements are exponent, hexadecimal or literal forms, and a fixed picture with no integer digit position has no natural reading |
| `MEDIAN` type and value precision | DataFusion's (the argument's own type), so an even-count median is rounded to the input scale | the docs only say "FLOAT or DECIMAL depending upon the input", and their example prints `MEDIAN(NUMBER(10,2))` as `20.00000` (five decimals), which follows no rule that also fits `SUM`/`AVG`. The deviation is not metadata-only: `MEDIAN` over `(1.25, 2.50)` at `NUMBER(10,2)` returns `1.87`, where Snowflake keeps five decimals (`1.87500`). Fixing it means declaring `NUMBER(38,?)` *and* rescaling the batch, and the `?` needs one `SYSTEM$TYPEOF(MEDIAN(x))` probe. |
| `+`/`-` on non-statically-numeric operands | correct values, DataFusion's precision | a context-free rewrite cannot tell `date_col + 1` from `n + 1` |
| `NORMAL`/`UNIFORM`/`RANDOM` values | deterministic per seed and row, not Snowflake's sequence | the PRNG algorithm is undocumented |
| full `DECFLOAT` | excluded (D7), one explicit message | storage/ordering/arithmetic subsystem (§9 sketches the shape) |
| `CAST(x AS TIMESTAMP_LTZ)` | explicit `001001` message naming the reason | `TIMESTAMP_LTZ` is displayed in the session timezone, which this engine only tracks for a column (via `tz_rewrite`), not for a scalar cast. `TIMESTAMP_TZ` casts *are* supported by that layer, hidden offset column included; assigning into a `TIMESTAMP_LTZ` column also works |
| `CAST('not a timestamp' AS TIMESTAMP_NTZ)` | errors with the cause surfaced (`100132`, "Error parsing timestamp from 'not a timestamp'"), still under DataFusion's "Optimizer rule … failed" prefix | the pre-existing constant-fold path for an unparseable string cast; the message is actionable now, though neither Snowflake's exact text nor its code |

---


## 10. Test coverage

There is currently no numeric-function test anywhere: `tests/connector/` holds
`test_core_compat.py`, `test_create_table.py`, `test_semistructured.py`,
`test_table_kinds.py`, and the numeric assertions in `test_core_compat.py` are
about *storage* (`NUMBER(38,0)` round-trip, `DESCRIBE`) not about functions or
scale [code]. The one exception is the `CASE`/`IFF` branch rule of §4.10, which
is covered by `tests/it/conditional_types.rs` (values and declared type) and by
one wire case in `test_core_compat.py` (`cursor.description` precision and
scale for a mixed pair).

Three layers, because they catch different defects:

| Layer | Location | Covers | Rationale |
|---|---|---|---|
| Unit | `#[cfg(test)]` in `engine/num_semantics.rs` | the R2 operator table, scale clamping, rounding modes, bucket maths, domain checks | Pure functions; testing them once avoids 37 copies of the same check |
| Unit | `#[cfg(test)]` in `engine/num_rewrite.rs` | AST shape: `+ − * / %` → UDF, `Ceil{Scale}` → call, `NUMBER(p,s)` → `Numeric`, `TRUNC` dispatch | Follows the existing `json_rewrite`/`tz_rewrite` inline-test precedent |
| End-to-end | `tests/connector/test_core_compat.py` | `cursor.fetchall()` **and** `cursor.description` (`type_code`, `precision`, `scale`) | The wire is where `Int64`-vs-`NUMBER(p,0)`, scale and `type_code` regressions actually show |
| End-to-end | `tests/it/conditional_types.rs` | the resolved value and declared type of a `CASE`/`IFF` whose branches differ (§4.10) | One rule, two spellings, and a nested `CASE`; in-process because the answer is a value and a `SYSTEM$TYPEOF` |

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

Each new test must fail before the behaviour it covers lands; an assertion that
pins *current* wrong behaviour is forbidden. A failure should name the rule it violates (the `note`
column doubles as the test id).

---


## 11. Pitfalls a change here must not repeat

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
| P-12 | Assuming Arrow's `totalOrder` makes R5 work | It gets `NaN = NaN` and positive NaN right but sorts `-NaN` below `-inf`, so `LN(-1) > 1.0` would be FALSE | §4.8; canonicalise NaN; test `LN(-1)` |
| P-13 | Half-implementing DECFLOAT as `Float64` | Wrong exactness, and `TO_DECFLOAT` accepts `NaN` | D7 |
| P-14 | Trusting `Decimal256` for large literals | 39-digit literal silently becomes a `text` column | D4's range error |
| P-15 | Fixing metadata without fixing values | `precision`/`scale` claim digits the value does not have | P-2 |

---

