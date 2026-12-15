# Logical data types: BOOLEAN and its functions

What this emulator answers for `BOOLEAN`, why the answers land where they do, and
what is deliberately still different.

Sources and evidence markers:

- **[code]** — verified by reading this repository (file given).
- **[docs]** — verified on `docs.snowflake.com` (page named; every page cited was
  fetched with `.pi/skills/snowflake-docs/scripts/sf-doc` and read).
- **[probe]** — observed by running a statement through the engine in
  `crates/snowflake-emulator/tests/it/logical_types.rs`, which is the regression
  test for the claim.
- **[live]** — observed on a live Snowflake account (key-pair auth, `PUBLIC`
  role, `COMPUTE_WH`), by running the same statements the tests run and diffing
  the two result sets: **all 122 statements agree on value and code**; what
  remains different is message text only (source positions, the `FLOAT` message,
  parser wording), listed in §8. Where a
  page and this run disagree, the run wins and the page is called out.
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

## 2. One accept list, applied explicitly and implicitly

`functions/to_boolean` gives the list, and there is only one of them:

| | accepted |
|---|---|
| text | `true` `t` `yes` `y` `on` `1` / `false` `f` `no` `n` `off` `0`, trimmed, case-insensitive |
| numbers | `0` is `FALSE`, any other value is `TRUE` |

It applies to explicit conversion (`TO_BOOLEAN`, `TRY_TO_BOOLEAN`,
`CAST(x AS BOOLEAN)`) **and** to implicit coercion (an operand of
`AND`/`OR`/`NOT`, the non-BOOLEAN side of a comparison). [live] The narrow
reading of `data-types-logical`, which says the implicit conversion accepts only
`'true'` and `'false'`, is wrong:

```sql
SELECT NOT 'yes';        -- FALSE  (page's narrower list would reject it)
SELECT NOT 'on';         -- FALSE
SELECT NOT '1';          -- FALSE
SELECT TRUE AND 'yes';   -- TRUE
SELECT TRUE = 'n';       -- FALSE
```

Text is matched against this list only — a numeric *string* is not on it, so
[probe] `TO_BOOLEAN('1.0')` and `TO_BOOLEAN('-1')` raise `100037`, while
`TO_BOOLEAN(1.0)` is `TRUE`. The same holds for `CAST`, as the conversion page
requires ("the usage notes for each conversion function apply … when the
function is called indirectly by using a cast") [live]:
`CAST('1.0' AS BOOLEAN)` → `100037`, `CAST('yes' AS BOOLEAN)` → `TRUE`.

`FLOAT`/`DOUBLE` never reaches a value rule: it is not convertible to BOOLEAN at
all [live], so the page's "NaN and INF return an error" note is moot here —

```sql
SELECT 'NaN'::FLOAT::BOOLEAN;   -- 001007 invalid type […] for parameter 'TO_BOOLEAN'
SELECT CAST(1.5::FLOAT AS BOOLEAN);  -- same
```

`TRY_` is narrower still: every numeric input is a compile error [live],
even where `CAST` works; more generally the page says `TRY_CAST` "only works for
string expressions" [docs: `functions/try_cast`], and live refuses a cross-type
non-string source at compile time [live].

```sql
SELECT TRY_TO_BOOLEAN(1);          -- 001065 Function TRY_CAST cannot be used with …
SELECT TRY_CAST(2.5 AS BOOLEAN);   -- 001065
SELECT TRY_CAST(123 AS VARCHAR);   -- 001065 NUMBER(3,0) and VARCHAR(134217728)
SELECT TRY_CAST(1 AS DATE);        -- 001007 invalid type [TRY_CAST(1)] for parameter 'TO_DATE'
SELECT TRY_CAST(TRUE AS BOOLEAN);  -- TRUE (same-type identity)
SELECT TRY_CAST(NULL AS NUMBER);   -- NULL
SELECT TRY_TO_BOOLEAN('maybe');    -- NULL
```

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

The arguments are numeric, and [live] that is literal in both directions:

```sql
SELECT BOOLAND(TRUE, TRUE);   -- 001044 Invalid argument types …: (BOOLEAN, BOOLEAN)
SELECT BOOLAND('yes', 1);     -- 100038 Numeric value 'yes' is not recognized
SELECT BOOLAND('1', 1);       -- TRUE
SELECT BOOLAND('0.3', 1);     -- FALSE  (text → number → round)
```

So text is read as a **number** first (`functions/booland` says "a numeric
expression"), not through `TO_BOOLEAN`'s list — `'true'` is `100038`, not TRUE.
`BOOLAND_AGG` is different again: its page accepts text through `TO_BOOLEAN`'s
list, so `BOOLAND_AGG('yes')` is `TRUE` (`docs/aggregate-functions.md`).

The three-valued logic of the *operators* is already DataFusion's, and every row
of `sql-reference/ternary-logic`'s tables is exercised in
`tests/it/logical_types.rs`: `TRUE AND NULL` → NULL, `FALSE AND NULL` → FALSE,
`TRUE OR NULL` → TRUE, `FALSE OR NULL` → NULL, `NOT (C OR NULL)` → FALSE/TRUE/NULL
for TRUE/FALSE/NULL, and `IFF(NULL, …)` → the else branch.

## 4. Implicit conversion into BOOLEAN — and where it stops

`data-types-logical` states the rule without saying where it applies. [live] It
applies to **operand position only**: an operand of `AND`/`OR`/`NOT`, and the
non-BOOLEAN side of a comparison. A predicate, a `CASE WHEN` condition and a
function argument are *not* coercion sites, and the probe says so with three
different codes. The *result* branches of a `CASE` are a different position: they
are converted to one common type, so a `NUMBER` branch beside a `BOOLEAN` one is
read as `BOOLEAN` (`docs/number-functions.md` §4.10):

```sql
SELECT 2 AND 0.3;      -- TRUE   (the functions/booland workaround)
SELECT 0.4 OR 0.3;     -- TRUE   (functions/boolor)
SELECT NOT -0.4;       -- FALSE  (functions/boolnot)
SELECT NOT 'true';     -- FALSE  (implicit text list)
SELECT TRUE = 1;       -- TRUE   (NUMBER → BOOLEAN is coercible)
SELECT TRUE = 'yes';   -- 100037: 'yes' is not on the *implicit* list
```

and the positions that reject it:

| SQL | result |
|---|---|
| `SELECT 1 WHERE 1` | `002034 (22000): Invalid data type [NUMBER(1,0)] for predicate [1]` |
| `SELECT 1 WHERE 'true'` | `002034 (22000): Invalid data type [VARCHAR(4)] for predicate ['true']` |
| `SELECT CASE WHEN 1 THEN 'a' END` | `001038 (22023): Can not convert parameter '1' of type [NUMBER(1,0)] into expected type [BOOLEAN]` |
| `SELECT CASE WHEN 'true' THEN 'a' END` | `001038`: `… ''true'' of type [VARCHAR(4)] …` |
| `SELECT IFF(1, 1, 2)` | `001044 (42P13): Invalid argument types for function 'IFF': (NUMBER(1,0), NUMBER(1,0), NUMBER(1,0))` |
| `SELECT SUM(TRUE)` | `001044`: `Invalid argument types for function 'SUM': (BOOLEAN)` |

`IN` lists and `BETWEEN` bounds are comparisons, not new contexts, and convert
the same way [live]:

| SQL | result |
|---|---|
| `TRUE IN (TRUE, 1)` | `TRUE` |
| `TRUE IN (1, 0)` | `TRUE` — both numbers become booleans |
| `'true' IN (TRUE, FALSE)` | `TRUE` — the text side becomes BOOLEAN |
| `TRUE BETWEEN FALSE AND 1` | `TRUE` |

`functions/ternary-logic` gives the reason for `IN`: it "is syntactically
equivalent to `(c1 = c2 OR c1 = c3 OR …)`"; `BETWEEN` is `expr >= low AND
expr <= high`.

`COUNT`, `MIN`, `MAX` and `ANY_VALUE` accept BOOLEAN and keep working [live].
`WHERE TRUE` and `WHERE 1 = 1` work; only a bare non-predicate is rejected. The
same check covers `UPDATE … WHERE` and `DELETE … WHERE`, which carry their
predicate outside any `Query` node.

A *simple* `CASE` (`CASE <value> WHEN <value> THEN …`) is left alone: its `WHEN`
parts are comparison values, not predicates, so `CASE n WHEN 1 THEN …` and
`CASE b WHEN TRUE THEN …` work [probe]. Only a searched `CASE WHEN <condition>`
is checked.

A *simple* `CASE` (`CASE <value> WHEN <value> THEN …`) is not touched: its
`WHEN` parts are comparison values, not predicates, so `CASE n WHEN 1 THEN …`
and `CASE b WHEN TRUE THEN …` both work [probe].

Two things make the operand rule work, and both are documented here because they
are the fragile parts:

- **The rewrite needs types.** `bool_rewrite.rs` asks the catalog for the
  declared type of every column the statement mentions; `TRUE = 1` needs only
  syntax, but `b AND 1` and `'A' || b` need to know what `b` is. Expressions
  whose type cannot be established syntactically are left alone, so the planner
  reports its own error rather than this layer guessing. The catalog read is
  shared with the semi-structured rewriter (`Engine::column_context`), so this
  costs one pass over the statement's relations, not two.
- **Only the documented positions are converted.** The wrapper is a UDF,
  `sf_bool_coerce`, so the conversion applies where an operand is required and
  nowhere else — a plan-level cast cannot express that boundary.

Left alone on purpose:

- Bind parameters. Their type is known only after the driver sends values, so a
  `?` in `AND`/`OR`/`NOT` keeps DataFusion's behaviour.
- Predicates and `CASE` conditions whose type cannot be established
  syntactically (a column from a CTE, say) are left to the planner instead of
  being guessed at.

## 5. Conversion out of BOOLEAN

The matrix on `sql-reference/data-type-conversion`:

| target | castable | coercible | function | here |
|---|---|---|---|---|
| `NUMBER` | yes | **no** | `TO_NUMBER` | `CAST(TRUE AS NUMBER)` → `1`, `FALSE` → `0` [live] |
| `VARCHAR` | yes | yes | `TO_VARCHAR` | `TRUE::VARCHAR` → `'true'` [live] |
| `FLOAT`/`DOUBLE` | **no** | no | — | `001007`, a live finding the page does not state |
| `DECFLOAT` | yes | yes | `TO_DECFLOAT` | excluded: DECFLOAT is unsupported (`docs/number-functions.md`) |
| `VARIANT` | yes | yes | `TO_VARIANT` | `TO_VARIANT(TRUE)` |

`CAST(TRUE AS NUMBER)` cannot be planned by DataFusion on its own; it answers
`Unsupported CAST from Boolean to Decimal128(38,0)`. The cast is spelled as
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

A view body is validated with the same chain as a top-level `SELECT`, so
`CREATE VIEW … WHERE 1` is `002034` and `CREATE VIEW … CASE WHEN 1 …` is
`001038` — as `CTAS` already was. The stored definition is still the text the
user wrote.

`NOT` binds **looser** than `||` in Snowflake, and it may not be an operand of
it [live]:

| SQL | result |
|---|---|
| `'A' \|\| (NOT TRUE)` | `Afalse` — parenthesised, so it is a value |
| `(NOT TRUE) \|\| 'A'` | `falseA` |
| `'A' \|\| NOT TRUE` | `001003 (42000): syntax error … unexpected 'NOT'` |
| `'A' \|\| NOT (TRUE)` | same syntax error |
| `NOT TRUE \|\| 'A'` | `100037: Boolean value 'trueA' is not recognized` — it is `NOT (TRUE \|\| 'A')` |

The last row is why `a \|\| b` counts as text where an operand must be a
predicate: the concatenation is what `NOT` converts.

`CONCAT('A', TRUE)` still returns `Atrue` — the page's rule is about `||`.

## 6. `SYSTEM$TYPEOF`

The boolean pages print their results as types (`BOOLEAN[SB1]`), so the system
function has to reproduce their examples. `engine/type_rewrite.rs` owns it: the
AST renames the call to `sf_system_typeof`, the plan-time resolver answers from
the engine's declared types (so a `VARCHAR(5)` column reports its length), and a
registered UDF is the fallback for placements the plan pass does not reach.

| SQL | result |
|---|---|
| `SYSTEM$TYPEOF(NULL)` | `NULL[LOB]` |
| `SYSTEM$TYPEOF(1)` | `NUMBER(1,0)[SB1]` |
| `SYSTEM$TYPEOF(10000)` | `NUMBER(5,0)[SB2]` |
| `SYSTEM$TYPEOF(1e10)` | `NUMBER(11,0)[SB8]` |
| `SYSTEM$TYPEOF('something')` | `VARCHAR(9)[LOB]` |
| `SYSTEM$TYPEOF(TRUE)` / `SYSTEM$TYPEOF(TO_BOOLEAN('yes'))` | `BOOLEAN[SB1]` |
| `SYSTEM$TYPEOF(n)` for `n NUMBER(5,0)` | `NUMBER(5,0)[SB1]` |

The `SB` suffix is Snowflake's internal storage width, and it follows the
**value**, not the declared type. Measured on a live account:

| value | result |
|---|---|
| `SYSTEM$TYPEOF(127)` / `(-128)` | `NUMBER(3,0)[SB1]` |
| `SYSTEM$TYPEOF(128)` / `(-129)` | `NUMBER(3,0)[SB2]` |
| `SYSTEM$TYPEOF(32768)` / `(-32768)` | `NUMBER(5,0)[SB4]` / `NUMBER(5,0)[SB2]` |
| `SYSTEM$TYPEOF(2147483648)` | `NUMBER(10,0)[SB8]` |
| `SYSTEM$TYPEOF(1.25::NUMBER(38,10))` | `NUMBER(38,10)[SB8]` (1.25 at scale 10 is 12500000000) |
| `SYSTEM$TYPEOF(n)` for a `NUMBER(5,0)` **column** holding 1 | `NUMBER(5,0)[SB1]` |

So the class is the smallest signed width (`SB1` = i8 … `SB16` = i128) that holds
the *scaled* value, and a precision threshold only looked like the rule because
the page's examples (`10000` → `SB2`, `1e10` → `SB8`) are literals whose digits
happen to match their byte width. The emulator applies the width rule to a
literal (the value is known) and reports `SB1` for a column, which is what live
answers for the ordinary case; a wide value in a narrow-precision column
(`NUMBER(38,10)` holding 1.25) reports `SB1` here where live says `SB8`. That
last case is a per-value physical detail no client can depend on.

The temporal class follows the *fractional precision*, also measured live:

| type | suffix |
|---|---|
| `DATE` | `[SB4]` |
| `TIME(p)` for `p ≤ 4` / `p ≥ 5` | `[SB4]` / `[SB8]` |
| `TIMESTAMP_*` for `p ≤ 7` / `p ≥ 8` | `[SB8]` / `[SB16]` |
| `BINARY(n)` / `VARCHAR(n)` | `[LOB]` |
| `FLOAT` | `[DOUBLE]` |
| `BOOLEAN` | `[SB1]` |
| `OBJECT` / `ARRAY` | `[LOB]` — `OBJECT[LOB]` / `ARRAY[LOB]` [docs: `sql-reference/data-types-structured`] |
| `VARIANT` / `GEOGRAPHY` / `GEOMETRY` | `[LOB]` — live reports a geospatial *value* as `VARIANT[LOB]` |
| a bare `NULL` literal | `NULL[LOB]` |

An aggregate's output is a derived column, so `SYSTEM$TYPEOF(COUNT(*))`,
`(COUNT_IF(...))`, `(SUM(x))` and `(AVG(x))` resolve through the aggregate's own
rule (`NUMBER(18,0)`, `NUMBER(13,0)`, `NUMBER(22,2)`, `NUMBER(28,8)` for the
columns used in `tests/it/logical_types.rs`). Their `SB` class is the accumulator's
width in live (`SB8`/`SB16`), which the emulator reports as `SB1` — same
limitation as a column read.

The fallback path (the UDF, when the plan resolver cannot type the argument)
answers from the Arrow type alone, so a text column there reports the longest
value rather than the declared length. Its `FLOAT[DOUBLE]`, `DATE[SB4]`,
`TIME(p)[SB4|SB8]` and `TIMESTAMP_*(p)[SB8|SB16]` spellings are the ones in the
table above.

## 7. Error codes

| situation | code | SQLSTATE | text |
|---|---|---|---|
| a value is not on the accept list | `100037` | `22018` | `Boolean value '<value>' is not recognized` |
| text where `BOOL*` wants a number | `100038` | `22018` | `Numeric value '<value>' is not recognized` |
| a non-predicate in `WHERE`/`HAVING`/`ON` | `002034` | `22000` | `Invalid data type [NUMBER(1,0)] for predicate [1]` |
| a non-BOOLEAN `CASE WHEN` condition | `001038` | `22023` | `Can not convert parameter … into expected type [BOOLEAN]` |
| a BOOLEAN in `\|\|`, or a wrong argument type (`IFF`, `BOOLAND`, `SUM`) | `001044` | `42P13` | `Invalid argument types for function …: (…)` |
| `FLOAT`↔`BOOLEAN` cast | `001007` | `22023` | `invalid type […] for parameter 'TO_BOOLEAN'`/`'TO_DOUBLE'` |
| `TRY_` of a numeric to BOOLEAN | `001065` | `22023` | `Function TRY_CAST cannot be used with arguments of types …` |

Snowflake's own rendering puts the code and SQLSTATE in front of the message
(`002034 (22000): SQL compilation error: …`) and, for some errors, an
`error line 1 at position N` marker. The emulator keeps message and code
separate — the connector renders the prefix itself — and does not track source
positions.

Every one of those comes out of a typed `EmulatorError` variant
(`InvalidBoolean`, `InvalidNumber`, `InvalidPredicate`, `CannotConvertParameter`,
`InvalidArgumentTypes`, `InvalidTypeForParameter`, `UnsupportedTryCast`), so the
wire carries Snowflake's `code`/`sqlState` next to the plain message — the
connector renders the `code (sqlstate): ` prefix itself. `errno`/`sqlstate` are
pinned by
`tests/connector/test_string_functions.py::test_to_boolean_reads_numbers_and_reports_snowflakes_error_code`.
The `BOOL*_AGG` accumulator raises the typed error like every other boolean
conversion, rather than baking `100037 (22018): ` into its message.

## 8. Still different

All of these are message-level or parser-level; the values and codes agree with
the live run.

- **Source positions.** Snowflake's `001044`/`001003` messages carry
  `error line 1 at position N`; the emulator does not track positions, so the
  marker is absent.
- **`FLOAT` message text.** `CAST(1.5::FLOAT AS BOOLEAN)` reports
  `invalid type [CAST(FLOAT AS BOOLEAN)]`, where Snowflake prints the rewritten
  expression (`[CAST(TO_DOUBLE(1.5) AS BOOLEAN)]`). The UDF sees only the Arrow
  type at that point. Same for `TO_BOOLEAN(1.5::FLOAT)`.
- **A predicate's type is only known when it is a literal, a column, or a
  projection this layer can infer** — a literal or cast (keeping its
  precision/length), a column's declared type, or a `CASE` folded to one of the
  coercible kinds — forwarded through derived tables, CTEs, column alias lists
  and `VALUES` sources (whose default names are `COLUMN1`, …). An expression
  whose type cannot be inferred (`WHERE <function call>` in a projected column,
  say) falls through to DataFusion's own error rather than `002034`; the
  rewrite deliberately does not guess. A name declared with conflicting types
  is coerced only when every declaration is BOOLEAN or convertible to it;
  otherwise it stays unknown.
- **`INSERT … VALUES ('yes')` into a BOOLEAN column** is coerced by Arrow's
  writer. With one accept list (probed) this is at least consistent with the
  implicit conversion, but the write path was not probed against Snowflake. If
  it turns out to reject, the fix belongs in `insert_rewrite`.
- **Two unaliased projections that are textually identical**
  (`SELECT b, b FROM flags`) still hit DataFusion's "projections require unique
  expression names": Snowflake returns two columns with the same name, and the
  planner cannot. Casts are the exception that was fixed — a cast projection is
  now named after its own text, so `CAST(TRUE AS VARCHAR)` and `TRUE::VARCHAR`
  plan as two differently-named columns (§5). A projection that merely *contains*
  a cast (`CAST(n AS INTEGER) + 1`) keeps DataFusion's name.
- **Cast column names keep the text as parsed**, so a boolean literal prints in
  lower case (`CAST(true AS VARCHAR)`) where Snowflake's header shows
  `CAST(TRUE AS VARCHAR)`.
- **`TO_DOUBLE(x)` is unimplemented** for non-BOOLEAN arguments (it is not
  registered at all); only the `BOOLEAN`-argument error is produced here.
- **`MERGE … WHEN MATCHED AND 1`** reports `001038 … parameter '(1)'`, because
  the MERGE rewrite turns that `AND` into a `CASE` before the predicate rules
  see it. Snowflake's code for a non-predicate in a MERGE clause was not
  probed (it needs a live MERGE), and the value reads `'(1)'` rather than `'1'`.
- **Column names of untouched boolean expressions** are still DataFusion's
  (`SELECT TRUE AND NULL` reports `Boolean(true) AND NULL`). That is the
  documented `query_names.rs` boundary; a projection the boolean layer rewrites
  *is* renamed back to its source text (`SELECT 2 AND 0.3` reports `2 AND 0.3`).
- **`SNOWFLAKE.CORE.TO_BOOLEAN(1)`** is `Invalid function`: schema-qualified
  built-ins are unsupported for every function, not just this one.
- **`SYSTEM$TYPEOF`** — see §6 (column text length, unsupported types).

## 9. Where the code lives

| file | what |
|---|---|
| `engine/bool_semantics.rs` | the one accept list, the numeric and rounding rules, the decimal rounding, and the text-as-number parse `BOOL*` uses — one place, unit-tested |
| `engine/bool_udf.rs` | `sf_bool_and`/`_or`/`_xor`/`_not`, `sf_bool_coerce` (implicit), `sf_bool_text`, `sf_bool_to_integer`, and the array-level `truth_values` shared with `TO_BOOLEAN` |
| `engine/bool_rewrite.rs` | the AST layer: name mapping, operand coercion, comparisons, casts, the `\|\|` rule, and the column-type context |
| `engine/str_convert.rs` | `TO_BOOLEAN`/`TRY_TO_BOOLEAN` now route through `truth_values`; `parse_boolean` remains for the `BOOL*_AGG` accumulators |
| `engine/type_rewrite.rs` | `SYSTEM$TYPEOF`: the AST rename, the plan-time answer and the Arrow fallback |
| `model/types.rs` | `SnowflakeType::system_typeof()` (the `[SB…]`/`[LOB]` spelling) and the `SB` class by precision |
| `error.rs` | `InvalidBoolean` (100037), `InvalidNumber` (100038), `InvalidPredicate` (002034), `CannotConvertParameter` (001038), `InvalidArgumentTypes` (001044), `InvalidTypeForParameter` (001007), `UnsupportedTryCast` (001065) |

## 10. Tests

- `crates/snowflake-emulator/tests/it/logical_types.rs` — the pages' examples and
  the live run's rows as tables: truth tables, rounding, the accept list applied
  both ways, the rejected positions (`WHERE`, `CASE`, `IFF`, `SUM`, `BOOL*` with
  BOOLEAN), casts in both directions, the `||` predicate/value split, and
  `SYSTEM$TYPEOF`.
- `crates/snowflake-emulator/src/engine/bool_semantics.rs` and `bool_udf.rs` —
  unit tests for the value rules, including the decimal rounding and the
  per-row tolerance of `TRY_*`.
- `crates/snowflake-emulator/tests/it/aggregates.rs` — `BOOL*_AGG`, unchanged.
- `tests/connector/test_string_functions.py` — the numeric `TO_BOOLEAN` inputs,
  the `||` compile error, and the `errno`/`sqlstate` of the boolean errors, which
  only the driver's decoding can observe.
