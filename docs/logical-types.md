# Logical data types: BOOLEAN and its functions

What this emulator answers for `BOOLEAN`, why the answers land where they do, and
what is deliberately still different.

Sources and evidence markers:

- **[code]** — verified by reading this repository (file given).
- **[docs]** — verified on `docs.snowflake.com` (page named; every page cited was
  fetched with `.pi/skills/snowflake-docs/scripts/sf-doc` and read).
- **[probe]** — observed by running a statement through the engine in
  `crates/snowflake-emulator/tests/logical_types.rs`, which is the regression
  test for the claim.
- **[open]** — not settled by the docs; needs a decision or a live probe.

## 1. Scope

`BOOLEAN` is Snowflake's only logical type, and the surface is small: the type,
the coercion rules, and eleven functions.

| Page | Function | Status |
|---|---|---|
| `functions/to_boolean` | `TO_BOOLEAN` | answers text, numbers and BOOLEAN |
| `functions/try_to_boolean` | `TRY_TO_BOOLEAN` | same, NULL per failing row |
| `functions/as_boolean` | `AS_BOOLEAN` | VARIANT strict cast (already present) |
| `functions/is_boolean` | `IS_BOOLEAN` | VARIANT type predicate (already present) |
| `functions/booland` | `BOOLAND` | added here |
| `functions/boolor` | `BOOLOR` | added here |
| `functions/boolxor` | `BOOLXOR` | added here |
| `functions/boolnot` | `BOOLNOT` | added here |
| `functions/booland_agg` | `BOOLAND_AGG` | already present (`docs/aggregate-functions.md`) |
| `functions/boolor_agg` | `BOOLOR_AGG` | already present |
| `functions/boolxor_agg` | `BOOLXOR_AGG` | already present |
| `functions/system_typeof` | `SYSTEM$TYPEOF` | added here, because this type's pages use it to print their results |

Plus the two rules that are not functions at all: the three-valued truth tables
(`sql-reference/ternary-logic`) and the conversion matrix
(`sql-reference/data-type-conversion`).

Headline: the *values* were almost all reachable through DataFusion, but every
conversion rule was DataFusion's rather than Snowflake's, so the surface looked
implemented and answered differently. `TO_BOOLEAN(1)` was an error,
`BOOLAND`/`BOOLOR`/`BOOLXOR`/`BOOLNOT` did not exist, `CAST(TRUE AS NUMBER)` was
an internal DataFusion error, and `'A' || (0 = 1)` silently returned `Afalse`
where Snowflake raises `001044`.

## 2. Two accept lists, kept apart

The pages define two text lists, and they are not interchangeable:

| | accepted | page |
|---|---|---|
| **explicit** — `TO_BOOLEAN`, `TRY_TO_BOOLEAN`, `CAST(x AS BOOLEAN)`, `BOOL*_AGG` | `true` `t` `yes` `y` `on` `1` / `false` `f` `no` `n` `off` `0` | `functions/to_boolean`, "Usage notes" |
| **implicit** — an operand of `AND`/`OR`/`NOT`, the non-BOOLEAN side of a comparison | `true` / `false` only | `data-types-logical`, "Implicit conversion" |

Both are case-insensitive, and both apply `TRIM` before matching [code:
`bool_semantics::accepted`]. `'yes' AND TRUE` therefore raises while
`TO_BOOLEAN('yes')` is `TRUE` — that is the documented split, not an accident, so
the two lists live in one module (`bool_semantics.rs`) with separate entry points
rather than one "parse a boolean" helper with a flag.

Numbers are the same for both lists: `0` is `FALSE` and any non-zero value is
`TRUE`. A non-finite `FLOAT` is an error:

> When converting from the FLOAT data type, non-numeric values, such as NaN (not
> a number) and INF (infinity), return an error.
> — `functions/to_boolean`, "Usage notes"

so `'NaN'::FLOAT::BOOLEAN` raises `100037 (22018): Boolean value 'NaN' is not
recognized` instead of returning `TRUE` [probe:
`casts_use_the_conversion_function_rules`].

The accept list is exact — a numeric *string* is not on it:
`TO_BOOLEAN('1.0')` is an error even though `TO_BOOLEAN(1.0)` is `TRUE`
[probe]. Before this change the text path fell back to `str::parse::<f64>()`, so
`'1.0'` and `'-1'` were accepted; that is gone, and `CAST('1.0' AS BOOLEAN)`
(which used Arrow's parser and always rejected it) now agrees with
`TO_BOOLEAN`, as the conversion page requires:

> The usage notes for each conversion function apply when the function is called
> indirectly by using a cast, and also when the function is called directly.
> — `sql-reference/data-type-conversion`

## 3. `BOOLAND`/`BOOLOR`/`BOOLXOR`/`BOOLNOT` round; `AND`/`OR`/`NOT` do not

The four scalar functions take *numeric* expressions and round fractions before
the zero test, which the pages spell out and then use as the reason to avoid the
functions:

> This function rounds floating-point numbers. Therefore, it might return
> unexpected results when it rounds non-zero floating-point numbers to zero.
> — `functions/booland` (same note on `boolor`, `boolxor`, `boolnot`)

| SQL | result | why |
|---|---|---|
| `BOOLAND(2, 0.3)` | `FALSE` | 0.3 rounds to 0 |
| `BOOLAND(-0.4, 5)` | `FALSE` | −0.4 rounds to 0 |
| `BOOLOR(0.4, 0.3)` | `FALSE` | both round to 0 |
| `BOOLNOT(-0.4)` | `TRUE` | −0.4 rounds to 0 |
| `BOOLXOR(2, 0.3)` | `TRUE` | one side rounds to 0 |
| `SELECT 2 AND 0.3` | `TRUE` | the documented workaround: the operator does **not** round |
| `SELECT NOT -0.4` | `FALSE` | idem |

Rounding is half away from zero (Snowflake's `ROUND`), applied to the unscaled
integer of a `DECIMAL` rather than through `f64`, so a 38-digit value cannot lose
its zero test to a conversion [code: `bool_semantics::rounded_decimal`].

The NULL rules are the truth tables on the same pages, and they are *not* the
SQL operators' rules — `BOOLAND(0, NULL)` is `FALSE` (a FALSE operand decides),
where `FALSE AND NULL` is also `FALSE` but `BOOLAND(NULL, 3)` is `NULL`:

| call | result |
|---|---|
| `BOOLAND(1, -2)` | `TRUE` |
| `BOOLAND(0, 0)` | `FALSE` |
| `BOOLAND(0, NULL)` | `FALSE` |
| `BOOLAND(NULL, 3)` | `NULL` |
| `BOOLAND(NULL, NULL)` | `NULL` |
| `BOOLOR(3, NULL)` | `TRUE` |
| `BOOLOR(NULL, 0)` | `NULL` |
| `BOOLXOR(NULL, 3)` / `BOOLXOR(NULL, 0)` | `NULL` / `NULL` |
| `BOOLNOT(0)` / `BOOLNOT(10)` / `BOOLNOT(NULL)` | `TRUE` / `FALSE` / `NULL` |

`BOOLAND_AGG` and friends are the same rule over a group. Their page adds one
thing the scalar functions' pages do not: text is allowed and read through
`TO_BOOLEAN`'s **explicit** list, which is why `BOOLAND_AGG('yes')` is `TRUE`
while `BOOLAND('yes', 1)` is a compile error (`BOOLAND requires numeric
expressions`) [probe: `aggregates.rs`, `logical_types.rs`].

The three-valued logic of the *operators* is already DataFusion's, and every row
of `sql-reference/ternary-logic`'s tables is exercised in
`tests/logical_types.rs`: `TRUE AND NULL` → NULL, `FALSE AND NULL` → FALSE,
`TRUE OR NULL` → TRUE, `FALSE OR NULL` → NULL, `NOT (C OR NULL)` → FALSE/TRUE/NULL
for TRUE/FALSE/NULL, and `IFF(NULL, …)` → the else branch.

## 4. Implicit conversion into BOOLEAN

`data-types-logical` states the rule without saying where it applies. Where it
provably applies is operand position, because the `BOOL*` pages use the operator
form as their own workaround with non-BOOLEAN operands. This emulator converts
`AND`/`OR`/`NOT` operands and the non-BOOLEAN side of a comparison:

```sql
SELECT 2 AND 0.3;      -- TRUE   (the functions/booland workaround)
SELECT 0.4 OR 0.3;     -- TRUE   (functions/boolor)
SELECT NOT -0.4;       -- FALSE  (functions/boolnot)
SELECT NOT 'true';     -- FALSE  (implicit text list)
SELECT TRUE = 1;       -- TRUE   (NUMBER → BOOLEAN is coercible)
SELECT TRUE = 'yes';   -- 100037: 'yes' is not on the *implicit* list
```

Two things make this work, and both are documented here because they are the
fragile parts:

- **The rewrite needs types.** `bool_rewrite.rs` asks the catalog for the
  declared type of every column the statement mentions; `TRUE = 1` needs only
  syntax, but `b AND 1` and `'A' || b` need to know what `b` is. Expressions
  whose type cannot be established syntactically are left alone, so the planner
  reports its own error rather than this layer guessing. The catalog read is
  shared with the semi-structured rewriter (`Engine::column_context`), so this
  costs one pass over the statement's relations, not two.
- **Only the six conversions are inserted.** The wrapper is a UDF,
  `sf_bool_coerce`, because the two accept lists differ and a plan-level cast
  cannot express "implicit list only".

Left alone on purpose:

- `WHERE`/`HAVING`/`ON` conditions and `CASE WHEN` conditions. `CASE` already
  coerces through Arrow (so `CASE WHEN 'true'` works); `WHERE 'true'` is still
  the planner's error. The pages document the conversion for *operands*, and
  turning every predicate into a boolean conversion would hide genuine type
  mistakes (`WHERE 1`) that Snowflake also rejects. [open: no page settles
  whether `WHERE 1` is legal.]
- Bind parameters. Their type is known only after the driver sends values, so a
  `?` in `AND`/`OR`/`NOT` keeps DataFusion's behaviour.

## 5. Conversion out of BOOLEAN

The matrix on `sql-reference/data-type-conversion`:

| target | castable | coercible | function | here |
|---|---|---|---|---|
| `NUMBER` | yes | **no** | `TO_NUMBER` | `CAST(TRUE AS NUMBER)` → `1`, `FALSE` → `0` |
| `VARCHAR` | yes | yes | `TO_VARCHAR` | `TRUE::VARCHAR` → `'true'` |
| `DECFLOAT` | yes | yes | `TO_DECFLOAT` | excluded: DECFLOAT is unsupported (`docs/number-functions.md`) |
| `VARIANT` | yes | yes | `TO_VARIANT` | `TO_VARIANT(TRUE)` |

`CAST(TRUE AS NUMBER)` used to fail inside DataFusion's optimizer with
`Unsupported CAST from Boolean to Decimal128(38,0)` — the cast is now spelled as
`CAST(sf_bool_to_integer(x) AS <target>)`, so the target's precision/scale is
whatever the user declared and the BOOLEAN contributes `1`/`0` [code:
`bool_rewrite::boolean_to_number`]. `TO_NUMBER(TRUE)` and `TO_NUMBER(b)` take the
same path, because `cast_rewrite` turns them into casts only *after* the boolean
layer has seen the argument.

Numeric → BOOLEAN is the other direction and needed the same treatment:
`CAST(2.5 AS BOOLEAN)` was an "Unsupported CAST" error, and `CAST(x AS BOOLEAN)`
in general now becomes `TO_BOOLEAN(x)` so that one implementation owns the accept
list, the numeric rule and the NaN rule. `TRY_CAST(x AS BOOLEAN)` becomes
`TRY_TO_BOOLEAN(x)`, which NULLs only the failing rows:

```sql
SELECT TRY_TO_BOOLEAN(w) FROM words;   -- 'yes' → true, 'maybe' → NULL, 'no' → false
```

### `||` and the computed-expression rule

> Implicit conversion to a text string works for BOOLEAN literals and BOOLEAN
> columns. A computed BOOLEAN expression, such as a comparison like `(0 = 1)`,
> isn't implicitly converted when you use it directly with the concatenation
> operator (`||`), so the query returns an error.
> — `data-types-logical`

So three cases, split by syntax rather than by type:

| SQL | result |
|---|---|
| `'Text for ' \|\| TRUE` | `Text for true` (literal) |
| `'b=' \|\| b` | `b=true` (column) |
| `'A' \|\| (0 = 1)` | `001044 (42P13): Invalid argument types for function '\|\|': (VARCHAR, BOOLEAN)` |

The error text approximates the page's, which also prints operand lengths and a
source position (`(VARCHAR(1), BOOLEAN)`); this layer knows the type names, not
the lengths, and the emulator's errors carry no position anywhere.

`CONCAT('A', TRUE)` still returns `Atrue` — the page's rule is about `||`.

## 6. `SYSTEM$TYPEOF`

The boolean pages print their results as types (`BOOLEAN[SB1]`), so the system
function had to exist to reproduce their examples. It is implemented with a
rewrite for literals (where the declared precision is still visible) and a UDF
for everything else:

| SQL | result |
|---|---|
| `SYSTEM$TYPEOF(NULL)` | `NULL[LOB]` |
| `SYSTEM$TYPEOF(1)` | `NUMBER(1,0)[SB1]` |
| `SYSTEM$TYPEOF(10000)` | `NUMBER(5,0)[SB2]` |
| `SYSTEM$TYPEOF(1e10)` | `NUMBER(11,0)[SB8]` |
| `SYSTEM$TYPEOF('something')` | `VARCHAR(9)[LOB]` |
| `SYSTEM$TYPEOF(TRUE)` / `SYSTEM$TYPEOF(TO_BOOLEAN('yes'))` | `BOOLEAN[SB1]` |
| `SYSTEM$TYPEOF(n)` for `n NUMBER(5,0)` | `NUMBER(5,0)[SB2]` |

The `SB` suffix is Snowflake's internal storage class; the only rules the page
pins are `1` → `SB1`, `10000` → `SB2`, `1e10` → `SB8`, which a precision
threshold reproduces (≤3 digits → `SB1`, ≤5 → `SB2`, ≤10 → `SB4`, else `SB8`).
`BOOLEAN[SB1]`, `NULL[LOB]` and `VARCHAR(n)[LOB]` are quoted from
`functions/system_typeof` and `data-types-logical`.

Deliberately partial: `SYSTEM$TYPEOF` of a `VARCHAR` **column** reports the
longest value in the result rather than the declared length (the UDF sees an
Arrow `Utf8`, not `VARCHAR(n)`); `DATE`, `TIME`, the `TIMESTAMP` family,
`BINARY`, `VARIANT`, `OBJECT`, `ARRAY` and the geospatial types raise
`Unsupported feature: SYSTEM$TYPEOF of <arrow type>` instead of inventing a
suffix the page does not show.

## 7. Error codes

| situation | code | SQLSTATE | text |
|---|---|---|---|
| a value is not on the accept list | `100037` | `22018` | `Boolean value '<value>' is not recognized` |
| a computed BOOLEAN in `\|\|` | `001044` | `42P13` | `Invalid argument types for function '\|\|': (…)` |

Both come out of `EmulatorError` (`InvalidBoolean`, `InvalidArgumentTypes`), so
the wire carries Snowflake's `code`/`sqlState` and the connector sees
`errno 100037` — pinned by
`tests/connector/test_string_functions.py::test_to_boolean_reads_numbers_and_reports_snowflakes_error_code`.
The `BOOL*_AGG` path also prefixes the message with `100037 (22018): `, which is
pre-existing behaviour of that accumulator (see `docs/aggregate-functions.md`);
the code and SQLSTATE are the same either way.

## 8. Still different

- **`INSERT` into a BOOLEAN column** goes through Arrow's writer, so the
  *explicit* list applies implicitly: `INSERT INTO t(b) VALUES ('yes')` stores
  `TRUE`. The implicit list on the type page admits only `'true'`/`'false'`. [open:
  whether Snowflake rejects `'yes'` on insert is not stated by any page read; the
  fix, if wanted, belongs in `insert_rewrite`, next to the VARCHAR-to-number
  coercion.]
- **`WHERE`/`HAVING`/`ON`** — see §4.
- **Column names of untouched boolean expressions** are still DataFusion's
  (`SELECT TRUE AND NULL` reports `Boolean(true) AND NULL`). That is the
  documented `query_names.rs` boundary, not a boolean-specific choice; a
  projection the boolean layer rewrites *is* renamed back to its source text
  (`SELECT 2 AND 0.3` reports `2 AND 0.3`).
- **`SUM(b)`/`AVG(b)`** are rejected (they are rejected by Snowflake too, which
  has no implicit BOOLEAN-to-number coercion), but the message is DataFusion's
  planner dump rather than Snowflake's `Function SUM does not support BOOLEAN`.
- **`SNOWFLAKE.CORE.TO_BOOLEAN(1)`** is `Invalid function`: schema-qualified
  built-ins are unsupported for every function, not just this one.
- **`TO_BOOLEAN(' true ')`** trims and accepts. The page lists the strings
  without saying whether padding is allowed.
- **`BOOLAND(TRUE, 1)`** is accepted (the page asks for numeric arguments); a
  BOOLEAN operand is treated as itself rather than as `1`/`0`.

## 9. Where the code lives

| file | what |
|---|---|
| `engine/bool_semantics.rs` | the two accept lists, the numeric and rounding rules, the decimal rounding — one place, unit-tested |
| `engine/bool_udf.rs` | `sf_bool_and`/`_or`/`_xor`/`_not`, `sf_bool_coerce` (implicit), `sf_bool_text`, `sf_bool_to_integer`, and the array-level `truth_values` shared with `TO_BOOLEAN` |
| `engine/bool_rewrite.rs` | the AST layer: name mapping, operand coercion, comparisons, casts, the `\|\|` rule, and the column-type context |
| `engine/str_convert.rs` | `TO_BOOLEAN`/`TRY_TO_BOOLEAN` now route through `truth_values`; `parse_boolean` remains for the `BOOL*_AGG` accumulators |
| `engine/str_misc.rs` | `SYSTEM$TYPEOF` for non-literals |
| `engine/str_rewrite.rs` | `SYSTEM$TYPEOF` of a literal, where the precision is still visible |
| `error.rs` | `InvalidBoolean` (100037/22018) and `InvalidArgumentTypes` (001044/42P13) |

## 10. Tests

- `crates/snowflake-emulator/tests/logical_types.rs` — the pages' examples as
  tables: truth tables, rounding, both accept lists, casts, `||`, `SYSTEM$TYPEOF`.
- `crates/snowflake-emulator/src/engine/bool_semantics.rs` and `bool_udf.rs` —
  unit tests for the value rules, including the decimal rounding and the
  per-row tolerance of `TRY_*`.
- `crates/snowflake-emulator/tests/aggregates.rs` — `BOOL*_AGG`, unchanged.
- `tests/connector/test_string_functions.py` — the numeric `TO_BOOLEAN` inputs,
  the `||` compile error, and the `errno`/`sqlstate` of the boolean errors, which
  only the driver's decoding can observe.
