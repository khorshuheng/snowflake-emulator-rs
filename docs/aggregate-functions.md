# Aggregate functions: the full Snowflake aggregate surface

Every page listed by `sql-reference/functions-aggregation` on
`docs.snowflake.com` — **88 function pages** — answers a query in this emulator,
except the ones excluded below. This document records what was implemented,
which doc statement each behaviour comes from, and where the emulator
deliberately differs.

Evidence markers, as in `docs/string-functions.md`:

- **[docs]** — read on `docs.snowflake.com` (page named).
- **[code]** — read in this repository (`file:line`).
- **[inferred]** — read off a doc *example* rather than a stated rule.
- **[open]** — not settled by the docs; the choice is stated here.

---

## 1. Coverage

| Sub-category | Functions | Status |
|---|---|---|
| General | `ANY_VALUE` `AVG` `CORR` `COUNT` `COUNT_IF` `COVAR_POP` `COVAR_SAMP` `LISTAGG` `MAX` `MAX_BY` `MEDIAN` `MIN` `MIN_BY` `MODE` `PERCENTILE_CONT` `PERCENTILE_DISC` `STDDEV`/`STDDEV_SAMP` `STDDEV_POP` `SUM` `VAR_POP` `VAR_SAMP` `VARIANCE`/`VARIANCE_SAMP` `VARIANCE_POP` | all |
| Bitwise | `BITAND_AGG` `BITOR_AGG` `BITXOR_AGG` | all |
| Boolean | `BOOLAND_AGG` `BOOLOR_AGG` `BOOLXOR_AGG` | all |
| Hash | `HASH_AGG` | yes, with a new implementation (§4.6) |
| Semi-structured | `ARRAY_AGG` `ARRAY_SUM` `OBJECT_AGG` | already existed |
| Linear regression | `REGR_AVGX` `REGR_AVGY` `REGR_COUNT` `REGR_INTERCEPT` `REGR_R2` `REGR_SLOPE` `REGR_SXX` `REGR_SXY` `REGR_SYY` | already existed |
| Statistics | `KURTOSIS` `SKEW` | added |
| Counting distinct | `ARRAY_UNION_AGG` `ARRAY_UNIQUE_AGG`, `BITMAP_ABSOLUTE_POSITION` `BITMAP_AND` `BITMAP_AND_AGG` `BITMAP_BIT_POSITION` `BITMAP_BUCKET_NUMBER` `BITMAP_COUNT` `BITMAP_CONSTRUCT_AGG` `BITMAP_OR` `BITMAP_OR_AGG` `BITMAP_TO_ARRAY` | all |
| Cardinality estimation | `APPROX_COUNT_DISTINCT` `HLL` `HLL_ACCUMULATE` `HLL_COMBINE` `HLL_ESTIMATE` `HLL_EXPORT` `HLL_IMPORT` `DATASKETCHES_HLL` `DATASKETCHES_HLL_ACCUMULATE` `DATASKETCHES_HLL_COMBINE` `DATASKETCHES_HLL_ESTIMATE` | all |
| Similarity estimation | `APPROXIMATE_SIMILARITY` `APPROXIMATE_JACCARD_INDEX` `MINHASH` `MINHASH_COMBINE` | all |
| Frequency estimation | `APPROX_TOP_K` `APPROX_TOP_K_ACCUMULATE` `APPROX_TOP_K_COMBINE` `APPROX_TOP_K_ESTIMATE` | all |
| Percentile estimation | `APPROX_PERCENTILE` `APPROX_PERCENTILE_ACCUMULATE` `APPROX_PERCENTILE_COMBINE` `APPROX_PERCENTILE_ESTIMATE` | all |
| Aggregation utilities | `GROUPING` `GROUPING_ID` | `GROUPING_ID` is an alias page |
| Semantic views | `AGG` | added (§4.8) |
| AI | `AI_AGG` `AI_SUMMARIZE_AGG` | **out of scope** (§5) |
| Vector | `VECTOR_AVG` `VECTOR_MAX` `VECTOR_MIN` `VECTOR_SUM` | **out of scope** (§5) |

---

## 2. Where the code is

| Piece | Location |
|---|---|
| Snowflake spelling → implementation, alias pages, forbidden syntax | `engine/agg_rewrite.rs` |
| `COUNT_IF`, `MAX_BY`, `MIN_BY`, `MODE`, `PERCENTILE_DISC`, `KURTOSIS`, `SKEW`, `BOOL*_AGG`, `BIT*_AGG`, `LISTAGG`, and the implicit-cast wrapper | `engine/agg_udf.rs` |
| `HLL*`, `DATASKETCHES_HLL*`, `MINHASH*`, `APPROX_*` and their scalar state readers | `engine/agg_sketch.rs` |
| `BITMAP_*` | `engine/bitmap.rs` (`BITMAP_TO_ARRAY` stays in `engine/array_udf.rs`, where its slot already was) |
| `HLL(*)`, `MINHASH(k, *)`, `HASH_AGG(*)`, `APPROXIMATE_SIMILARITY(*)` | `engine/agg_wildcard.rs` |
| `AGG(<metric>)` over a semantic view | `engine/semantic_view.rs::rewrite_metric_aggregates` |
| `WITHIN GROUP (…) OVER (…)` lowering, and the whole-window default frame of `FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE` | `engine/window_rewrite.rs` |
| Declared types (`s + 3` for the statistics, `ARRAY`, `OBJECT`, `BINARY`) | `engine/mod.rs::declared_from_plan`, `align_declared_numerics` |
| Tests | `crates/snowflake-emulator/tests/it/aggregates.rs` |

Two implementation layers are in play. A call whose *shape* DataFusion cannot
plan is changed at rewrite time (`agg_rewrite`, the same `VisitorMut` pattern as
`str_rewrite`); a call whose *behaviour* is missing is a `ScalarUDF` or
`AggregateUDF`. A rewritten projection keeps the text the user wrote, so
`cursor.description` reports `COUNT_IF(X > 1)` rather than `sf_agg_count_if`.

---

## 3. Semantics that were already right

Kept as they were, verified against the pages: `SUM`/`AVG` scales (AVG of a
fixed-point argument is `s + 6`); `COUNT(*)`/`COUNT(expr)`/`COUNT(a, b)`; NULL
group behaviour for every numeric aggregate; `STDDEV`/`VAR_SAMP` returning NULL
for a single row and `STDDEV_POP`/`VAR_POP` returning 0; `CORR`/`COVAR_*`/`REGR_*`
returning NULL for fewer than two pairs and `REGR_COUNT` returning 0;
`ARRAY_AGG` (empty input `[]`, NULLs omitted, `DISTINCT`, `WITHIN GROUP`);
`ARRAY_SUM`; `OBJECT_AGG`'s duplicate-key error; `GROUPING` with one or several
arguments over `ROLLUP`/`CUBE`.

---

## 4. Fixes to what already answered

### 4.1 `LISTAGG(DISTINCT …)` was rejected

`functions/listagg` has `LISTAGG( [ DISTINCT ] … )` in its syntax and states that
`DISTINCT` and `WITHIN GROUP` "must refer to the same column". The old rewrite
went through `string_agg`, which cannot express either rule: its `DISTINCT` +
`ORDER BY` path compares the ordering expression against the *cast* value and so
rejects every non-text argument.

`LISTAGG` is now its own aggregate (`sf_agg_listagg`), which owns:

- the default empty-string delimiter;
- "If all input expressions evaluate to NULL, the output is an empty string",
  while a group with no rows at all keeps the aggregate's NULL (see §6.3) —
  the previous `CASE WHEN COUNT(1) > 0` wrapper handled only the second case;
- `DISTINCT`, deduplicated on the aggregated value;
- `WITHIN GROUP (ORDER BY …)`, sorted on the accumulated key.

The "same column" rule is checked in `json_rewrite::distinct_order_error`, which
now covers `LISTAGG` as well as `ARRAY_AGG`.
[code: `engine/str_rewrite.rs::listagg_expr`, `engine/agg_udf.rs`]

### 4.2 `MEDIAN` and `PERCENTILE_CONT` declared the wrong type

`functions/median` prints `20.00000` for a `DECIMAL(10,2)` argument and
`functions/percentile_cont` prints `10.00000`, i.e. fixed-point with scale
`s + 3` — not the input scale (what DataFusion's median returns) and not a double
(what its percentile returns). Both now declare `NUMBER(38, s + 3)`, and
`align_declared_numerics` casts the batch column to the declared scale, which is
the same mechanism `AVG` already used. [inferred from the doc examples; neither
page states the rule]

### 4.3 The implicit VARCHAR cast of the numeric aggregates

`functions/avg`, `functions/sum` and `functions/stddev` say: "When passed a
VARCHAR expression, this function implicitly casts the input to floating point
values. If the cast cannot be performed, an error is returned." DataFusion
rejects text for all of them, and for `MEDIAN`, `CORR`, `COVAR_*` and `REGR_*` as
well.

`agg_rewrite` wraps those arguments in `sf_agg_numeric`, a no-op for every
non-text type (its return type is the argument's own type, so the arithmetic
types the emulator already had are unchanged) and a float parse for text. An
unparsable value reports Snowflake's `100038 (22018): Numeric value '…' is not
recognized`.

### 4.4 `COUNT_IF`, `MODE`, `MAX_BY`/`MIN_BY`, `PERCENTILE_DISC`, `KURTOSIS`, `SKEW`

All new, from their pages:

- `COUNT_IF` counts rows whose condition is TRUE; NULL and FALSE do not count.
- `MAX_BY`/`MIN_BY` ignore NULL `by` values, return NULL when every `by` value is
  NULL, keep the returned column's value (which may itself be NULL), and with a
  third argument return an ARRAY sorted by the `by` column.
- `MODE` ignores NULLs ("Even if NULL is the most frequent value, the function
  does not return NULL") and returns one of the tied values — this
  implementation returns the first one seen.
- `PERCENTILE_DISC` picks rank `ceil(p · n)`, which is what the page's own
  example requires (`0.25` of `(0, 10, 20, 30, 40)` is `10.00`, and of
  `(10, 20, 25, 30)` also `10.00`; interpolating would give `17.50`).
- `KURTOSIS` and `SKEW` use the formulas printed on their pages, from one pass of
  raw power sums.

### 4.5 Bitwise and boolean aggregates, and the alias pages

`BOOL*_AGG` convert numbers to TRUE when non-zero, read text through
`TO_BOOLEAN`'s accept list, and take a BOOLEAN argument directly
(`BOOLAND_AGG(TRUE)` is TRUE) — unlike the scalar `BOOLAND`, which rejects
BOOLEAN and reads text as a number (`docs/logical-types.md` §3); `BIT*_AGG` round their
input to the nearest integer and return `NUMBER(38, 0)`
(`functions/bitand_agg`). `VARIANCE`/`VARIANCE_SAMP` → `VAR_SAMP`,
`VARIANCE_POP` → `VAR_POP`, and `GROUPING_ID` → `GROUPING` are pure alias pages.

### 4.6 `HASH_AGG` only ever hashed its first column, and only accepted text

Three defects, all visible on `functions/hash_agg`:

- it hashed argument 0 only, so `HASH_AGG(a, b)` ignored `b`, while the page
  says "Returns an aggregated hash value over all columns for all records";
- it went through the string codec's VARCHAR-only reader, so every INTEGER,
  DECIMAL, DATE and BOOLEAN column failed with "string function requires a
  VARCHAR or integer argument" — the page allows "any Snowflake data type, except
  GEOGRAPHY and GEOMETRY";
- `HASH_AGG(*)` reached the planner unexpanded.

It now hashes every argument with a type tag, keeps NULL rows (the page says the
hash never returns NULL), handles `DISTINCT` itself, and `HASH_AGG(*)` expands to
the visible columns.

### 4.7 Syntax and window frames the pages forbid are now rejected

Compile errors, matching the pages and live:

| Syntax | Pages |
|---|---|
| `DISTINCT` | `CORR` `COVAR_POP` `COVAR_SAMP` `MEDIAN` `MODE` `PERCENTILE_CONT` `PERCENTILE_DISC` `REGR_*` |
| `OVER` at all | `MAX_BY` `MIN_BY` `SKEW` (no window form on their pages) |

Messages are shaped like the emulator's other compile errors:
`SQL compilation error: MEDIAN does not support DISTINCT`.

Window frames are checked per function against live's answers rather than the
page's "does not support an ORDER BY clause within the OVER clause" bullet,
because live accepts an `ORDER BY` whenever the frame is the whole partition:

| Frame rule | Code |
|---|---|
| Explicit frame with no `ORDER BY` | `002305 (42601) Window frame requires an ORDER BY clause.` |
| Invalid bounds, including `UNBOUNDED FOLLOWING` as the start bound, an end before the start, or a non-integer `ROWS` offset | `002309 (42601) Invalid window frame` |
| `DISTINCT` with an order or a frame other than the whole-partition `ROWS` frame | `002336 (42601) distinct cannot be used with a window frame or an order.` |
| Cumulative or sliding frame over a whole-frame-only aggregate | `002303 (0A000) Cumulative/Sliding window frame unsupported for function X` |
| `WITHIN GROUP` alongside an `OVER (ORDER BY …)` on a frame-supporting aggregate, unless the frame is the whole-partition `ROWS` frame | `010059 (0A000) WITHIN GROUP clause is not supported when the OVER clause contains an ORDER BY clause.` |

`ARRAY_AGG` and `COUNT_IF` are the emulator aggregates live lets use a moving
frame; both implement `Accumulator::retract_batch`, the first as a multiset
removal of the rows leaving the frame and the second as a SUM-like decrement.
An empty frame keeps the aggregate's empty value, so `ARRAY_AGG` answers `[]`
rather than `NULL` (the default-value hook), while `COUNT_IF` matches live.
The whole-frame-only family is the old page list (`ANY_VALUE`,
`APPROX_COUNT_DISTINCT`, `APPROX_PERCENTILE`, `APPROX_TOP_K`, `BIT*_AGG`,
`BOOL*_AGG`, `CORR`, `COVAR_*`, `DATASKETCHES_HLL`, `HASH_AGG`, `HLL`,
`KURTOSIS`, `LISTAGG`, `MEDIAN`, `MODE`, `OBJECT_AGG`, `PERCENTILE_*`,
`REGR_*`) plus `ARRAY_UNIQUE_AGG`, `ARRAY_UNION_AGG`, `ARRAY_SUM`, the sketch
accumulators (`APPROXIMATE_SIMILARITY`, `MINHASH` and their combine/estimate
forms) and the `BITMAP_*_AGG` aggregates. `RATIO_TO_REPORT` keeps its
syntax-only `ORDER BY` and accepts the explicit `RANGE` form of the default
frame, but refuses other explicit frames with the same `002303` message. A
whole-partition frame stays on DataFusion's single-pass accumulator; only a
bounded frame reaches the retracting accumulator.

The frame rule is keyed on the *documented* name rather than the one the
planner will see: `str_rewrite` runs first and installs `sf_agg_listagg` and
`sf_codec_hash_agg`, so `agg_rewrite::documented_name` maps the two back for
both the check and its `002303` message.

Snowflake has no named-window syntax (`WINDOW w AS (...)` or `OVER w`), so those
forms are refused with `001003 (42000)` as syntax errors instead of reaching the
planner (where a named sliding window would otherwise leak DataFusion's
`retract_batch` error).

### 4.8 The window forms of the ordered-set aggregates

`ARRAY_AGG`, `LISTAGG`, `PERCENTILE_CONT` and `PERCENTILE_DISC` each document a
window form whose ordering stays in `WITHIN GROUP` and whose `OVER` takes only
`PARTITION BY` (`functions/array_agg`, `functions/listagg`,
`functions/percentile_cont`, `functions/percentile_disc`). DataFusion rejects the
combination outright — "OVER and WITHIN GROUP clause cannot be used together" —
so `engine/window_rewrite.rs` lowers it:
`WITHIN GROUP (ORDER BY o) OVER (PARTITION BY g)` becomes
`OVER (PARTITION BY g ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED
FOLLOWING)`. The whole-partition frame is what the pages describe, and it is also
what makes the ordering visible to the accumulator, which sees rows in frame
order. Live gives that `WITHIN GROUP` ordering precedence over an `OVER` order
and accepts the combination when the explicit frame is the whole-partition `ROWS`
frame; otherwise it answers `010059 (0A000)`.

- The percentiles read their ordering expression as the *value* argument
  (`PERCENTILE_CONT(v, 0.5)`), which is the shape DataFusion's own `WITHIN GROUP`
  lowering produces for the aggregate form.
- A descending `WITHIN GROUP` becomes `1 - p` for the percentiles — the same
  inversion both accumulators apply — so the window and aggregate forms agree.
- `LISTAGG`'s and `ARRAY_AGG`'s window forms are the only place several ordering
  keys are accepted; the aggregate form still goes through DataFusion's
  single-expression rule.
- The window form declares the aggregate form's type (`s + 3` for a fixed-point
  `PERCENTILE_CONT`, the argument's type for `PERCENTILE_DISC`), so the two forms
  describe their columns identically.

`FIRST_VALUE`, `LAST_VALUE` and `NTH_VALUE` are not aggregates, but they carry
the same kind of Snowflake-vs-ANSI difference: their default frame is *the whole
window* ("this behavior does not comply with the ANSI standard",
`functions-window-syntax`), where DataFusion applies `UNBOUNDED PRECEDING …
CURRENT ROW` and turns `LAST_VALUE` into the current row's value. The same module
writes the frame out.

The same module lowers `RATIO_TO_REPORT(x) OVER (…)` to the internal
`RatioToReport` window UDF (`functions/ratio_to_report`), so `x` is evaluated
once per row even when it is volatile. The page says an `ORDER BY` inside `OVER`
is allowed but "does not affect the calculation", so it is dropped from the
window; a whole-partition frame (and the explicit `RANGE` form of the default)
is accepted and cleared the same way, another frame is refused with `002303`,
and a partition summing to zero becomes NULL instead of raising a
division-by-zero error.

### 4.9 `AGG` in a semantic view query

`functions/agg` returns a metric of a semantic view. The view expansion already
aggregates each requested metric, so `AGG(<metric>)` names its column;
`rewrite_metric_aggregates` does that, and only when the row source is a
`SEMANTIC_VIEW`. Outside one, `AGG` stays unregistered and reports
`Invalid function 'agg'`.

---

## 5. Excluded

- **`AI_AGG`, `AI_SUMMARIZE_AGG`** ([docs: both pages]) call Snowflake Cortex.
  There is no model behind the emulator, and inventing a summary would be a wrong
  answer rather than a missing one.
- **`VECTOR_AVG`, `VECTOR_MAX`, `VECTOR_MIN`, `VECTOR_SUM`** ([docs: all four])
  take and return `VECTOR(FLOAT, N)`. The emulator has no VECTOR type, and
  accepting a semi-structured ARRAY instead would answer under a signature
  Snowflake rejects. `ARRAY_SUM` already covers the array case.

Both groups report `Invalid function '…'`, as any unregistered function does.

---

## 6. Deliberate deviations

### 6.1 Sketch states hold exact values

`HLL`, `DATASKETCHES_HLL`, `MINHASH`, `APPROX_TOP_K` and `APPROX_PERCENTILE`
return an approximation over an opaque state — "The state is a binary of at most
4096 Bytes" (`functions/hll_accumulate`), "the internal representation of the
t-Digest state (as a JSON object)" (`functions/approx_percentile_accumulate`),
DataSketches-compatible binary (`functions/datasketches_hll_accumulate`).

The emulator stores the **exact** distinct values / values / counts instead of
emulating a sketch format that only Snowflake and the Apache DataSketches library
can read. Consequences:

- Estimates are exact. `HLL(x) = HLL_ESTIMATE(HLL_ACCUMULATE(x))` and the
  `HLL_ESTIMATE(HLL_IMPORT(HLL_EXPORT(HLL_ACCUMULATE(x))))` identity on
  `functions/hll_export` hold exactly, and `APPROXIMATE_SIMILARITY` is the true
  Jaccard index rather than a `1/√k` estimate.
- State size grows with cardinality instead of staying at a few kilobytes, and
  the binary payloads are not readable by DataSketches. State *shapes* follow the
  pages: `MINHASH` emits `{"state": […k hashes…], "type": "minhash", "version": 1}`,
  `APPROX_TOP_K` an ARRAY of `[value, count]` pairs, `HLL_EXPORT` an OBJECT that
  `HLL_IMPORT` reads back.
- `MINHASH`'s `k` still selects the length of the documented hash array, and
  `APPROXIMATE_SIMILARITY` prefers the exact ratio; the documented estimator (the
  fraction of agreeing positions) is used only for a hand-written state that
  carries no values.
- `APPROX_TOP_K`'s `counters` argument is validated (1..100000) but nothing is
  evicted.

### 6.2 Bitmap payload

`BITMAP_CONSTRUCT_AGG`/`BITMAP_OR_AGG`/`BITMAP_AND_AGG` return a BINARY payload
whose layout is Snowflake's *physical* representation — the bitmap user guide
says it "is not necessarily the actual bitmap" and that the size "can vary from
10 bytes to 4108 bytes". The emulator writes the index vector that guide's own
examples print (`00010000000000000000` for bit 0) as
`[u16 big-endian count][count × u16 little-endian positions]`, padded to 10
bytes, for up to 2048 positions; beyond that it writes a 4096-byte bitset behind
a `0xFF` marker. Bucket and bit arithmetic match the documented examples exactly.

### 6.3 Smaller choices

Everything in this table was settled against a live Snowflake account rather than
the pages alone; where the two disagreed the account won.

| Behaviour | Emulator (= live) | Notes |
|---|---|---|
| `COUNT_IF` with rows but no match | `0` | `functions/count_if` says "or NULL if no records satisfy the condition"; live answers `0`, so COUNT semantics are used. |
| `KURTOSIS` for fixed-point input | `NUMBER(38,12)` | Live: `NUMBER(38,12)` for both INTEGER and `DECIMAL(10,2)` input; `FLOAT` input gives `FLOAT`. |
| `SKEW` | `FLOAT` | Live answers `FLOAT[DOUBLE]`; the value is the formula's own, and the page's example rounds its last digits. |
| `BITAND_AGG`/`BITOR_AGG`/`BITXOR_AGG` | `NUMBER(p - s, 0)` of the input (`INT` → 38) | Live: `NUMBER(10,0)`→(10,0), `NUMBER(2,0)`→(2,0), `NUMBER(10,2)`→(8,0) — the input's integer width, not the page's "NUMBER(38,0)". |
| `HASH_AGG` | a deterministic signed 64-bit hash of the type-tagged values; `NUMBER(19,0)` | Live declares `NUMBER(19,0)` (and a signed value); the specific hash is not reproducible, which the page allows. |
| `OBJECT_AGG` key type | a non-VARCHAR key is coerced to its text | `functions/object_agg`: "key must be a VARCHAR". |
| `MINHASH(k, DISTINCT expr)` | parse error | The syntax allows a leading `DISTINCT` inside the argument list; sqlparser cannot read it there, and the page says it has no effect, so `MINHASH(k, expr)` is equivalent. |
| `MAX_BY`/`MIN_BY` state | the `(by, value)` pairs as text, so a merge can compare them | Affects only a multi-partition merge, which the engine does not run (`target_partitions = 1`). |
| `LISTAGG` with a zero-row group | `''` | Live answers `''` for both the all-NULL group and the group with no rows, matching "If the input is empty, an empty string is returned". |

---

## 7. Tests

`crates/snowflake-emulator/tests/it/aggregates.rs` holds every aggregate case: 33
tests, table-driven where the expectation is one value (`check`) and explicit
where the wire type matters. Semantics only — the Rust suite cannot see
`cursor.description`, so the `ARRAY`/`OBJECT`/`BINARY` declarations are asserted
through `TYPEOF` and `column.wire_type` where they are readable, and
`tests/connector` remains the place to pin the driver's decoding.
