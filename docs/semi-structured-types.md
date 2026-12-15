# Semi-structured types: `VARIANT` / `OBJECT` / `ARRAY`

What this emulator answers for Snowflake's semi-structured types, how they are
stored, and where it deliberately differs. Every statement is either read off
`docs.snowflake.com` (the page is named) or enforced by a test.

Citations name their source:

- `[docs]` — read on `docs.snowflake.com`, page named.
- `[inferred]` — read off doc examples and implications, not a stated rule.
- `[probe]` — the SQL and its result, quoted, from a live account.

The emulator is pre-release with no deployed data or existing users, so no
backwards-compatibility constraint applies: type representation, storage format
and error behaviour can be chosen purely on Snowflake fidelity, and existing
`VARIANT` columns in local Delta directories may need to be recreated rather
than migrated.

Three decisions shape everything below, recorded with their consequences in
§8:

1. Implicit `VARCHAR → VARIANT` on `INSERT` is **parse-or-error**.
2. Canonical object keys are **sorted ascending**.
3. `FLATTEN` **supports correlated `LATERAL`**, not just literal input.

---

## 1. The Snowflake type model

[docs: `sql-reference/data-types-semistructured`]

- `VARIANT` can contain a value of any type. `OBJECT` holds VARCHAR keys and
  `VARIANT` values. `ARRAY` holds `VARIANT` elements. Docs: "Strictly speaking,
  OBJECT is the only one of these data types that, by itself, has all of the
  characteristics of a true semi-structured data type."
- Therefore `OBJECT`/`ARRAY` are **restricted VARIANTs**, not separate value
  domains — but they are distinct *column* types, distinct wire types, and
  `TYPEOF` distinguishes them (see §6).
- Typed structured types (`ARRAY(INTEGER)`, `OBJECT(city VARCHAR)`,
  `MAP(...)`) are a **different** family and explicitly out of scope.
- OBJECT constraints: no empty-string key, neither key nor value may be SQL
  NULL, max size 128 MB.
- ARRAY: no fixed size; may contain both SQL NULL and JSON null elements;
  `undefined` (missing slot) is distinct from `null`.
- A `VARIANT` column is *not* required to store objects/arrays — `OBJECT` and
  `ARRAY` columns can be declared directly.
- Retrieving a VARCHAR/DATE/TIME/TIMESTAMP out of a VARIANT wraps it in double
  quotes: `SELECT 'Sample'::VARIANT` → `"Sample"`, and `::VARCHAR` strips them.

### Size limit [docs: `user-guide/data-load-considerations-prepare#size-limits-for-database-objects`]

VARIANT / OBJECT / ARRAY are **128 MB** each. The widely-quoted 16 MB number is
the pre-BCR-1942 limit (`release-notes/bcr-bundles/2025_03/bcr-1942`); the
change landed in 9.17 (June 2025). Do not encode 16 MB as the cap. Note the
asymmetry: `TO_JSON` returns `VARCHAR`, still 16 MB by default, so a near-limit
VARIANT cannot round-trip through `TO_JSON` without a sized VARCHAR.

### SQL NULL vs JSON null [docs: `user-guide/semistructured-considerations#label-variant-null`]

- SQL NULL = value missing/unknown.
- JSON null = a real value, stored internally as the text `null`, and
  **compares as equal to itself** (unlike SQL NULL).
- Canonical discriminator from the docs:

```sql
SELECT PARSE_JSON(NULL)                 AS "SQL NULL",
       PARSE_JSON('null')               AS "JSON NULL",
       PARSE_JSON('[ null ]')           AS "JSON NULL",
       PARSE_JSON('{ "a": null }'):a    AS "JSON NULL",
       PARSE_JSON('{ "a": null }'):b    AS "ABSENT VALUE";
-- NULL | null | [null] | null | NULL
```

---

## 2. Ingestion and conversion

| Function | Returns | NULL behaviour | Source |
|---|---|---|---|
| `PARSE_JSON(expr[, 's'\|'d'])` | `VARIANT` | SQL NULL → NULL; `''`/whitespace → NULL; `'null'` → JSON null | [docs: `functions/parse_json`] |
| `TRY_PARSE_JSON(expr)` | `VARIANT` | NULL on NULL **or parse error** | [docs: `functions/try_parse_json`] |
| `TO_VARIANT(expr)` | `VARIANT` | NULL on NULL | [docs: `functions/to_variant`] |
| `TO_JSON(expr)` | **`VARCHAR`** | NULL on NULL; JSON null → the 4-char text `null` | [docs: `functions/to_json`] |
| `TO_ARRAY(expr)` | `ARRAY` | NULL or JSON null → NULL; scalar → 1-element array | [docs: `functions/to_array`] |
| `TO_OBJECT(expr)` | `OBJECT` | NULL; errors on other types | [docs: `functions/to_object`] |
| `AS_ARRAY / AS_OBJECT / AS_VARCHAR` | strict cast | wrong type → **NULL**, not an error | [docs: `functions/as`, `functions/as_char-varchar`] |
| `STRIP_NULL_VALUE(v)` | `VARIANT` | JSON null → SQL NULL, else unchanged | [docs: `functions/strip_null_value`] |

Notes that matter:

- `TO_JSON_STRING` **does not exist** in Snowflake. Use `TO_JSON` [docs-inferred:
  absent from `functions-semistructured` index and site search].
- `PARSE_JSON` duplicate keys: default parameter `'s'` errors with
  `100069 (22P02): Error parsing JSON: duplicate object attribute "a"`;
  `'d'` keeps the last value. [docs: `functions/parse_json#arguments`]
- `PARSE_JSON` number typing: `123.45` is `NUMBER(5,2)`, not DOUBLE; scientific
  notation (`1.2345e+02`) and values that cannot be fixed-point become DOUBLE.
  [docs: `functions/parse_json#usage-notes`]
- `PARSE_JSON` is **not** equivalent to `TO_VARIANT`: `PARSE_JSON('{"PI":3.14}')`
  is `OBJECT`, `TO_VARIANT('{"PI":3.14}')` is `VARCHAR`, and they do not compare
  equal. [docs: `functions/parse_json#comparing-parse_json-and-to_variant`]
- `TO_VARIANT` "cannot be used directly in an `INSERT` statement"; use
  `INSERT … SELECT`. [docs: `functions/to_variant#usage-notes`]
- `TO_JSON` key order is explicitly "not predictable" and is only *almost*
  reciprocal with `PARSE_JSON`. [docs: `functions/to_json#usage-notes`]
- An OBJECT constant (`{'k': v, …}`) is an `OBJECT` value built through the
  `OBJECT_CONSTRUCT` rules: keys are strings, values are wrapped like array
  elements (a `'x'` stays the JSON string `"x"`), and `{}` is the empty object.
  A colon between an object key and its value is not a JSON path.
  [docs: `sql-reference/data-types-semistructured#label-object-constant`]

### Writing a semi-structured value to a typed column [probe]

A write converts the value to the column's type instead of storing the JSON
text, on all three write paths (`INSERT … SELECT`, `UPDATE`/`UPDATE … FROM`, and
both `MERGE` arms):

| Source | `VARCHAR` | `NUMBER` | `DATE`/`TIME`/`TIMESTAMP_NTZ` |
|---|---|---|---|
| `{"a":"Bob"}`:`a` | `Bob` | variant string parsed | variant string parsed |
| `{"a":{"x":1}}`:`a` | `{"x":1}` | error | error |
| `{"a":null}`:`a` | SQL NULL | SQL NULL | SQL NULL |

This is the `::` cast's conversion: `sql-reference/data-type-conversion` lists
`VARIANT` as coercible to `BOOLEAN`, `DATE`, `FLOAT`, `NUMBER`, `TIME`,
`TIMESTAMP` and `VARCHAR` through the type's `TO_*` function, and
`sql-reference/sql/insert` states that an inserted value is coerced to the
column's data type. `functions/to_char` gives the text rule (a string stored in
`VARIANT` is "preserved as is", a document renders as JSON), and
`functions/to_decimal` the numeric one (a variant boolean is `0`/`1`, a JSON null
is `NULL`). A live probe confirmed each row of the table above.

`OBJECT` and `ARRAY` are **not** coercible to a SQL type, and `VARIANT` is not
coercible to `BINARY`: live refuses those with
`002023 (22000) Expression type does not match column data type, expecting
VARCHAR(16777216) but got OBJECT for column C` rather than converting. The
type is the *declared* one, so a `VARIANT` column holding an object still
converts, while an `OBJECT`-typed column or `OBJECT_CONSTRUCT(…)` does not.

A value the target type cannot read is `100071 (22000) Failed to cast variant
value "abc" to FIXED` — live's own spelling of the target (`FIXED` for
NUMBER/INTEGER, `REAL` for DOUBLE, otherwise the type name) — and the statement
writes nothing. A JSON null converts to SQL NULL instead. A variant boolean is
`1`/`0` into a numeric column and a JSON number into a timestamp is an epoch
reading; both match `functions/to_decimal` and `functions/to_timestamp`.

An offset-bearing target keeps the offset: a `TIMESTAMP_TZ` column stores the
`+02:00` a variant string was written with, and the session's zone when it has
none, while `TIMESTAMP_LTZ` stores the instant.

The emulator applies the same conversion in `json_rewrite::coerce_write_value`,
which builds the cast the `::` form would have produced; see
`docs/dml.md` for the value-rule table and §10 for what is left out.

### A `CASE` over a semi-structured branch [probe]

`CASE` — and `COALESCE`, `NVL`, `IFNULL` and `IFF`, which are written as a `CASE`
before the JSON pass (`engine/conditional_rewrite.rs`) — resolves one type for its
result branches. The pairs that involve a semi-structured value, as a live account
answers them:

| branches | result | the structured branch's value |
|---|---|---|
| `VARIANT` + `VARCHAR` | `VARCHAR` | the text the JSON string holds (`a`, not `"a"`) |
| `VARIANT` + `BOOLEAN`, boolean first | `BOOLEAN` | read as a boolean |
| `VARIANT` + `BOOLEAN` (variant first), number, `NULL`, another `VARIANT`, `OBJECT` | `VARIANT` | its JSON text |

The resolution folds from the rightmost branch leftwards, so a three-branch mix
applies the pairwise rule twice: `CASE WHEN id = 1 THEN v:num WHEN id = 2 THEN 7
ELSE 'x' END` is `VARIANT` (the number keeps the text out), while
`COALESCE(v:flag, TRUE, 'x')` is `VARIANT` as well but
`CASE WHEN id = 1 THEN v:flag WHEN id = 2 THEN 'x' ELSE TRUE END` is `VARCHAR`.
The branch that does not belong to the resolved type is converted in the plan
(`to_variant` wraps a SQL value as its JSON counterpart, `sf_json_text` unwraps a
JSON string), and `stmt_columns` declares the result from the branches, because
the arrow type is `Utf8` either way — `SYSTEM$TYPEOF` reports the resolved type.

`COALESCE`'s other type pairs are `case_types`' own (`sql-reference/data-type-conversion`):
`COALESCE(text_col, TRUE)` is `VARCHAR`, `COALESCE(int_col, FALSE)` is `BOOLEAN`,
and `COALESCE('foo', 1)` fails `100038` because the text cannot become a number.

---

## 3. Traversal and extraction

Primary pages: `user-guide/querying-semistructured`, `functions/get_path`,
`functions/get`.

### The one rule that shapes the rewrite

> "Regardless of which notation you use, the column name is case-insensitive but
> element names are case-sensitive."
> [docs: `user-guide/querying-semistructured#label-traversing-semi-structured-data`]

Unquoted path elements are **not** upper-folded like SQL identifiers. `SRC:Salesperson.Name`
≠ `src:salesperson.name`. The uppercase `V:FOOD` in result headers is display-only.

### Forms

- Dot/colon: `v:l1.l2`, optionally quoted: `v:"l1"."l2"`, required when the key
  is not a legal identifier (`src:"company name"`, `m[:'94987']`).
- Bracket: `v['l1']['l2']` — single quotes. The rewrite quotes a key that holds
  a `'` with `"` instead of a backslash escape (`v['a''b']` becomes
  `sf_json_get(v, '["a''b"]')`): a backslash immediately before a quote in a
  literal value cannot be read back, so a path segment never carries that pair
  (`escape_quoted`, and pitfall 6 in `docs/string-functions.md`).
- Array: 0-based `v:customer[0].name`, `v[0][0]`; slices only via
  `ARRAY_SLICE(arr, from, to)` (to-exclusive), no `[a:b]` syntax.
- `:` and subsequent `.`/`[]` **always return VARIANT** — "the VARIANT values are
  not strings; the VARIANT values contain strings."
- Missing key / out-of-range index → **SQL NULL** (not JSON null).
  [docs: `functions/get_path#usage-notes`, `functions/get#arguments`]
- `GET` is case-sensitive on `field_name` (`GET_IGNORE_CASE` for otherwise);
  VARIANT + VARCHAR arg → NULL if not an object; VARIANT + INTEGER → NULL if not
  an array; empty `field_name` is illegal.
- `GET_PATH` path grammar: JavaScript-ish, `:` also works as a separator inside
  the string, `[]` accepts integers or quoted strings:
  `GET_PATH(v,'array2[0].id3')`, `GET_PATH(src,'vehicle[0]:make')`.

### Casting on extraction

`src:vehicle[0].price::NUMBER * 0.10` works. `::VARCHAR` on a string variant
strips the quotes. `::VARCHAR/::NUMBER/::BOOLEAN/::DATE/::TIMESTAMP` are ordinary
`CAST`s, not special path operators: each target reads the value inside the
variant by its own conversion rule. `::DATE` converts a variant *string* the way
`TO_DATE` converts a VARCHAR — a timestamp string keeps its date part, an
integer string is an epoch reading — while a JSON number or a container is a
conversion error, which is live's own split (`functions/to_date`: a VARIANT
string "is a string conversion", and a TIMESTAMP inside a VARIANT is not
accepted).

`TO_DATE(<variant>)`, `DATE(<variant>)` and `TRY_TO_DATE(<variant>)` are that
same conversion rather than a parse of the document text; they are rewritten into
it. `TRY_TO_*` answers an unconvertible value with NULL where the strict spelling
raises, on every target, not just DATE. `TRY_CAST` is not a variant conversion:
`functions/try_cast` limits it to string expressions, and live refuses every
VARIANT source with `001065 Function TRY_CAST cannot be used with arguments of
types VARIANT and …` (including ARRAY/OBJECT/VARIANT targets), before any
conversion runs.

Casts *to* a semi-structured type are shape checks, not conversions:

| Form | Rewritten to | Meaning |
|---|---|---|
| `x::ARRAY` / `CAST(x AS ARRAY)` | `sf_json_array(x)` | must be an array, else raise |
| `x::OBJECT` / `CAST(x AS OBJECT)` | `sf_json_object(x)` | must be object, else raise |
| `x::VARIANT` / `x::JSON` / `CAST(… AS VARIANT)` | `to_variant(x)`, or `x` unchanged when the operand is already a variant expression | **wrap**, never parse |

`VARIANT` is sqlparser's `Custom` type and `JSON` its `JSON`, neither of which
DataFusion can plan, so the rewrite is what makes the cast runnable at all.
`x::VARIANT` is the `::` spelling of `TO_VARIANT`:
`'[1,2]'::VARIANT` is the VARCHAR `"[1,2]"`, while `PARSE_JSON('[1,2]')` is an
ARRAY and the two do not compare equal
[docs: `functions/parse_json#comparing_parse_json-and-to_variant`]. A variant
operand keeps its type, so `TO_VARIANT(54)::VARIANT` is still `INTEGER`.

Equivalent forms the emulator should all accept:

```sql
SELECT v:array2[0].id3          FROM get_path_demo;
SELECT v:"array2"[0]."id3"      FROM get_path_demo;
SELECT GET_PATH(v,'array2[0].id3') FROM get_path_demo;
SELECT src['salesperson']['name']  FROM car_sales;
```

---

## 4. Functions

| Function | Shape | Semantics |
|---|---|---|
| `OBJECT_CONSTRUCT([k, v, …])` | → `OBJECT` | SQL-NULL key **or** value → pair omitted; JSON-null value is kept. Key order not preserved. Value arguments are wrapped like array elements (a VARCHAR `'[1]'` stays the string), and a variant expression keeps its value. Keys are read as values too: a variant string key loses its JSON quotes (`v:k` → `role`), a non-string key is coerced to its text, a JSON-null key drops the pair. `(*)` / `(* ILIKE '<pattern>')` / `(* EXCLUDE …)` expand the row source's own columns into key/value pairs: the key is the column's Snowflake-visible spelling (a quoted name keeps its case, an unquoted one folds upper), and `ILIKE` / `EXCLUDE` filter the keys with the same rules and refusals as `SELECT *`. A source whose columns cannot be enumerated is an error rather than an empty object, and hidden columns are never keys. A SQL-NULL column value drops its pair at run time; a JSON null in a variant keeps it [docs: `functions/object_construct`]. |
| `OBJECT_CONSTRUCT_KEEP_NULL` | → `OBJECT` | SQL-NULL value is kept as JSON null [docs: `functions/object_construct_keep_null#usage-notes`]; SQL-NULL key still omitted. Value typing as above; `(*)` with `ILIKE` / `EXCLUDE` expands the row source's columns as for `OBJECT_CONSTRUCT`. |
| `ARRAY_CONSTRUCT([e, …])` | → `ARRAY` | N args → N elements; SQL NULL becomes `undefined`, `PARSE_JSON('null')` becomes `null`; `ARRAY_CONSTRUCT()` → `[]`. |
| `ARRAY_AGG([DISTINCT] e) [WITHIN GROUP (ORDER BY …)]` | → `ARRAY` | 128 MB cap per call; empty input → `[]`; without `WITHIN GROUP` the order is unpredictable. |
| `OBJECT_KEYS(obj)` | → `ARRAY` | Top level only. |
| `ARRAY_SIZE(arr)` | → `INTEGER` | Largest index + 1 (undefined slots counted); NULL → NULL; non-array VARIANT → NULL. |
| `TYPEOF(e)` | → `VARCHAR` | Native type name (§6). |
| `OBJECT_INSERT(obj, k, v[, updateFlag])` | → `OBJECT` | SQL-NULL key/value → pair omitted; duplicate key with `updateFlag=FALSE` → error. The value argument is wrapped like the constructors' values. |
| `OBJECT_DELETE(obj, k [, k …])` | → `OBJECT` | Removes the given keys; a key that is absent is ignored. Only the separate-argument form is accepted — the docs define the `ARRAY`-of-keys form for `OBJECT_PICK` alone. |
| `OBJECT_PICK(obj, k [, k …])` / `OBJECT_PICK(obj, arr)` | → `OBJECT` | Keeps the given keys, as separate arguments or as one `ARRAY`; absent keys are ignored [docs: `functions/object_pick`]. |
| `OBJECT_AGG(k, v)` | → `OBJECT` | One object per group; a SQL-NULL key **or** value ignores the tuple; a duplicate key raises `Duplicate field key '…'`; an empty group gives `{}` (see the decision in §11). Both halves of the pair are wrapped like the constructors' values. |
| `CHECK_JSON(expr)` | → `VARCHAR` | NULL for a valid document and for SQL NULL, otherwise the parser's message. A VARIANT that holds a *string* is checked by content, which is what the docs' example table shows [docs: `functions/check_json`]. |
| `GET_IGNORE_CASE(obj, field_name)` | → `VARIANT` | Case-insensitive `GET` on an object; an empty `field_name` raises. |
| `AS_BOOLEAN` / `AS_INTEGER` / `AS_DOUBLE` / `AS_REAL` | strict cast | The VARIANT must already hold that type — an INTEGER is *not* a DOUBLE (`IS_*` widens, `AS_*` does not) — so a mismatch returns NULL rather than an error [docs: `functions/as`]. `AS_INTEGER` is `NUMBER(38,0)` and raises past 38 digits, because a JSON integer can hold all of them. |
| `AS_OBJECT` / `AS_ARRAY` / `AS_VARCHAR` / `AS_CHAR` | strict cast | Only a value of the matching type converts: `AS_VARCHAR`/`AS_CHAR` accept the VARCHAR type alone (a JSON null, number, container or tagged typed scalar yields NULL), and a VARCHAR argument stays a string, so `AS_OBJECT('{"a":1}')` is NULL. |
| `AS_DATE` / `AS_TIME` / `AS_TIMESTAMP_NTZ` / `AS_TIMESTAMP_LTZ` / `AS_TIMESTAMP_TZ` / `AS_BINARY` | strict cast | Only the matching tagged VARIANT scalar converts; a mismatch or SQL NULL yields NULL [docs: `functions/as_date`, `functions/as_time`, `functions/as_timestamp`, `functions/as_binary`]. `AS_TIMESTAMP_LTZ` and `AS_TIMESTAMP_TZ` share one tag. |
| `IS_DATE` / `IS_DATE_VALUE` / `IS_TIME` / `IS_TIMESTAMP_NTZ` / `IS_TIMESTAMP_LTZ` / `IS_TIMESTAMP_TZ` / `IS_BINARY` / `IS_CHAR` | predicate | TRUE only for the matching stored tag (or the JSON type for the untyped predicates); SQL NULL yields NULL and a JSON null yields FALSE [docs: `functions/is_date-value`, `functions/is_time`, `functions/is_timestamp`, `functions/is_binary`]. |
| `ARRAY_APPEND(arr, e)` | → `ARRAY` | NULL array → NULL; element may be a different type (semi-structured only). |
| `GREATEST` / `LEAST` (+ `_IGNORE_NULLS`) | → first semi-structured type | With a semi-structured first non-NULL argument, SQL arguments are wrapped as JSON and the values are compared in Snowflake's VARIANT order (§6), keeping the first argument's `VARIANT`/`OBJECT`/`ARRAY` type; a SQL-typed first argument converts later variant arguments to its type. The plain names return NULL when any argument is SQL NULL, the `_IGNORE_NULLS` names skip it and return NULL only when all are SQL NULL. JSON null is a value, not SQL NULL. Numeric/SQL-typed calls and their result-type rule are in `docs/number-functions.md` §4.11. |

### Array functions (`engine/array_udf.rs`)

Every documented `ARRAY_*`/`ARRAYS_*` function is implemented as a JSON-text
UDF. `BITMAP_TO_ARRAY` decodes the payload the `BITMAP_*` aggregates produce; the
bitmap family itself lives in `engine/bitmap.rs` (see
`docs/aggregate-functions.md`).

| Function | Shape | Semantics implemented |
|---|---|---|
| `ARRAY_CONSTRUCT([e, …])` | → `ARRAY` | `()` → `[]`; SQL NULL element → JSON `null` (`undefined` has no JSON form). |
| `ARRAY_CONSTRUCT_COMPACT` | → `ARRAY` | SQL NULL arguments skipped. |
| `ARRAY_CONSTRUCT_STRUCTURED` | → `ARRAY` | Structured element types are not modelled, so this builds the same mixed-type array as `ARRAY_CONSTRUCT`; still requires ≥1 argument. |
| `ARRAY_APPEND` / `ARRAY_PREPEND` | → `ARRAY` | NULL array → NULL. |
| `ARRAY_CAT` | → `ARRAY` | Either argument NULL → NULL. |
| `ARRAY_COMPACT` | → `ARRAY` | JSON `null` elements dropped (the only null an array can hold here). |
| `ARRAY_CONTAINS(v, arr)` | → `BOOLEAN` | NULL value → TRUE iff a NULL element exists, else NULL; JSON null matches JSON null; numbers compare across representations (`5` = `5.00`), strings do not. |
| `ARRAY_DISTINCT` | → `ARRAY` | First occurrence kept; NULL is a value like any other. |
| `ARRAY_UNIQUE` | → `ARRAY` | Legacy alias of `ARRAY_DISTINCT`: same first-occurrence dedupe and NULL handling. |
| `ARRAY_EXCEPT` / `ARRAY_INTERSECTION` | → `ARRAY` | Multiset ("bag") semantics — one copy removed/kept per copy in the other array. |
| `ARRAY_FLATTEN` / `ARRAY_FLATTEN(arr, depth)` | → `ARRAY` | One level (the documented form): a NULL element → NULL, a non-array element → error. The legacy constant depth (1–10) removes up to `depth` levels and stops when the elements are no longer arrays; a computed depth is rejected. |
| `ARRAY_GENERATE_RANGE(start, stop[, step])` | → `ARRAY` | Exclusive `stop`, negative steps, `step` 0 rejected, 10 M-element cap. |
| `ARRAY_INSERT(arr, pos, e)` | → `ARRAY` | Negative `pos` counts from the back; past-the-end pads with JSON null (`undefined` has no JSON form). |
| `ARRAY_MAX` / `ARRAY_MIN` | → `VARIANT` | NULL elements skipped; Snowflake's VARIANT ordering (§6). |
| `ARRAY_POSITION(v, arr)` | → `INTEGER` | 0-based; NULL value finds the first NULL; missing → NULL. |
| `ARRAY_REMOVE` | → `ARRAY` | All equal copies removed; a NULL value returns NULL (unlike `ARRAY_CONTAINS`). |
| `ARRAY_REMOVE_AT(arr, pos)` | → `ARRAY` | Negative `pos` counts from the back; out of range leaves the array unchanged. |
| `ARRAY_REPEAT(e, count)` | → `ARRAY` | `count ≤ 0` → `[]`; NULL count → NULL. |
| `ARRAY_REVERSE` / `ARRAY_SLICE` | → `ARRAY` | Python-style bounds; `to` exclusive, negatives from the end. |
| `ARRAY_SORT(arr[, asc[, nulls_first]])` | → `ARRAY` | Defaults `asc=TRUE`, `nulls_first=!asc`; VARIANT ordering. |
| `ARRAYS_OVERLAP(a, b)` | → `BOOLEAN` | Either NULL → NULL; objects must be identical to match. |
| `ARRAYS_TO_OBJECT(keys, values)` | → `OBJECT` | NULL key drops the pair, NULL value kept; non-string key / unequal lengths raise. |
| `ARRAYS_ZIP([arr, …])` | → `ARRAY` | One object per index with keys `$1`…`$n`; shorter inputs padded with JSON null. |
| `BITMAP_TO_ARRAY` | → `ARRAY` | Set bits as absolute positions; the optional second argument converts bucket-relative positions back to values. |

Aggregates (`array_agg`, `array_unique_agg`, `array_union_agg`, `array_sum`) are
`AggregateUDF`s returning canonical JSON text:

| Function | Semantics implemented |
|---|---|
| `ARRAY_AGG([DISTINCT] e)` | NULL values omitted, empty input → `[]`. `WITHIN GROUP (ORDER BY …)` (and the inline `ORDER BY` form) is honoured by sorting the accumulated `(key, value)` pairs, so it needs no pre-sorted input; directions and `NULLS FIRST/LAST` follow the sort options. |
| `ARRAY_UNIQUE_AGG(e)` | NULLs omitted, first occurrence kept, empty → `[]`. |
| `ARRAY_UNION_AGG(e)` | Multiset union: a value appears as often as its largest count in any one input array; NULLs (rows and elements) ignored; empty → `[]`. |
| `ARRAY_SUM(arr)` | Element-wise sum across rows; mismatched lengths raise; an all-NULL position stays NULL; empty group → NULL. |
| `ARRAY_UNIQUE_AGG(x) OVER (…)` etc. | Work as window functions; the result column is still declared `ARRAY`. |

Arguments that Snowflake types as `VARIANT` (`ARRAY_CONTAINS(v, arr)`,
`ARRAY_APPEND(arr, e)`, `ARRAY_CONSTRUCT(e, …)`, …) are wrapped in `to_variant`
by `json_rewrite` when the argument is SQL-typed. That is what makes the
difference between `'5'` (a JSON string) and `5` (a number) survive into the
function, and what keeps `PARSE_JSON('null')` a JSON null instead of the string
`"null"`.

Sources: [docs: `functions/array_*`, `functions/arrays_*`,
`functions/bitmap_to_array`].

---

## 5. `FLATTEN`

[docs: `functions/flatten`]

```sql
FLATTEN( INPUT => <expr> [ , PATH => <constant_expr> ]
                         [ , OUTER => TRUE | FALSE ]
                         [ , RECURSIVE => TRUE | FALSE ]
                         [ , MODE => 'OBJECT' | 'ARRAY' | 'BOTH' ] )
```

- `INPUT` required; must be VARIANT/OBJECT/ARRAY.
- `PATH` defaults to `''` (flatten the outermost element).
- `OUTER=FALSE` (default) drops rows that cannot be expanded; `OUTER=TRUE`
  produces **exactly one** row for a zero-row expansion, with NULL in
  `KEY`/`INDEX`/`VALUE`.
- `RECURSIVE=FALSE` (default) expands only the element at `PATH`.
- `MODE` defaults to `'BOTH'`; `'OBJECT'` suppresses array-element rows.
- Output columns: `SEQ` (input-record sequence, not gap-free), `KEY`, `PATH`,
  `INDEX` (NULL for objects), `VALUE`, `THIS` (the element being flattened).
  Exact SQL types are **not documented** [open]; examples render LIKE
  `KEY`/`PATH` VARCHAR, `INDEX`/`SEQ` INTEGER, `VALUE`/`THIS` VARIANT.
- `LATERAL` is required to chain FLATTENs (each can reference the previous one's
  output). For single-level arrays `TABLE(FLATTEN(…))` and `LATERAL FLATTEN(…)`
  are equivalent.
- Sparse arrays: `[1, ,77]` yields only index 0 and 2.
- Empty array with default `OUTER` → zero rows; with `OUTER=TRUE` → one row
  `SEQ=1, KEY=NULL, PATH='', INDEX=NULL, VALUE=NULL, THIS=[]`.

Canonical examples the test suite should mirror:

```sql
SELECT * FROM TABLE(FLATTEN(INPUT => PARSE_JSON('[1, ,77]'))) f;

SELECT * FROM TABLE(FLATTEN(INPUT => PARSE_JSON('{"a":1, "b":[77,88]}'), OUTER => TRUE)) f;
SELECT * FROM TABLE(FLATTEN(INPUT => PARSE_JSON('{"a":1, "b":[77,88]}'), PATH => 'b')) f;

SELECT * FROM TABLE(FLATTEN(INPUT => PARSE_JSON('{"a":1, "b":[77,88], "c": {"d":"X"}}'),
                            RECURSIVE => TRUE)) f;

SELECT id AS "ID", f.value AS "Contact", f1.value:type AS "Type", f1.value:content AS "Details"
  FROM persons p,
       LATERAL FLATTEN(INPUT => p.c, PATH => 'contact') f,
       LATERAL FLATTEN(INPUT => f.value:business) f1;
```

Docs contradictions to resolve in code [open]: NULL `INPUT` behaviour is
undocumented; and the empty-object `OUTER` case is self-contradictory (`THIS`
NULL per the parameter text, `THIS = []` per the empty-array example).

---

## 6. Semantics that bite

### Key ordering

Docs promise non-determinism ("does not necessarily preserve the original order",
"order … is not predictable"), yet **every** doc example renders sorted
ascending: `OBJECT_CONSTRUCT('Ukraine','Kyiv','France','Paris')` →
`{"France": "Paris", "Ukraine": "Kyiv"}`; `TO_JSON(PARSE_JSON('{"b":1,"a":2}'))` →
`{"a":2,"b":1}`; `OBJECT_KEYS` examples are sorted. → **Decision: canonicalise to
sorted keys** (§8).

### Duplicates

`PARSE_JSON` strict by default (error `100069`), `'d'` = last wins.
`OBJECT_INSERT` on an existing key without `updateFlag=TRUE` errors. Duplicate
keys via `OBJECT_CONSTRUCT` are undocumented [open].

### Comparison / ordering

- `v1 = v2` works and is **type-sensitive**: `PARSE_JSON('{"PI":3.14}') =
  TO_VARIANT('{"PI":3.14}')` is `False`.
- JSON null compares equal to itself.
- `ORDER BY` on a VARIANT expression is used throughout the docs.
- `GROUP BY` / `DISTINCT` / `<` / `>` on VARIANT: a live account compares
  *values*. `1`, `1.0` and `1e0` are one value while `"1"` and `true` are
  others, and ordering is by type rank — `BOOLEAN < NUMBER < VARCHAR < OBJECT <
  ARRAY < NULL_VALUE` — then numerically inside `NUMBER` (`1.5 < 2 < 10`) and by
  code point inside `VARCHAR`; arrays compare element by element, so `[1] <
  [1,2]`. Equality/grouping follow the canonical number spelling (§6 numbers)
  and `ORDER BY`/`<`/`>` go through `sf_json_sort_key`. `ARRAY_MAX`/`ARRAY_MIN`
  rank mixed element types the same way (live answers
  `ARRAY_MAX(ARRAY_CONSTRUCT(1,'a'))` with `"a"`), as do `GREATEST`/`LEAST` (and
  their `_IGNORE_NULLS` spellings) when the first non-NULL argument is
  semi-structured: SQL arguments are wrapped as JSON and the first argument's
  semi-structured type is the result type.

### `TYPEOF` strings [docs: `functions/typeof#examples`]

`NULL_VALUE` (JSON null), `NULL` (SQL null), `BOOLEAN`, `INTEGER`, `DECIMAL`,
`DOUBLE`, `VARCHAR`, `ARRAY`, `OBJECT`, `TIMESTAMP_NTZ`, and the tagged types
`DATE`, `TIME`, `TIMESTAMP_TZ`, `BINARY` (see §10).

Number rendering inside a VARIANT: DOUBLEs print scientifically
(`1.230000000000000e+00`), DECIMAL/INTEGER print plainly (`3.14`, `4`, `-17`).

### Catalog surface

- `DESCRIBE TABLE` reports the **declared distinct name** —
  `VAR | VARIANT`, `ARR | ARRAY`, `OBJ | OBJECT`
  [docs: `data-types-semistructured#examples`]. Already correct here [code:
  ].
- `INFORMATION_SCHEMA.COLUMNS.DATA_TYPE` is the "standard Snowflake data type";
  no doc example for these types, but by that definition it should be
  `VARIANT`/`OBJECT`/`ARRAY` [docs-inferred]. Also correct here [code:
  ].
- `SHOW COLUMNS.data_type` is a JSON object and documents only
  `TEXT`/`FIXED`/`REAL`/… — the shape for semi-structured is undocumented [open].

### Wire format

[snowflake-connector-python source, verified for 4.7.2]

- **There is no client-side VARIANT decoder.** `_VARIANT_to_python`,
  `_OBJECT_to_python`, `_ARRAY_to_python` all return `None` ("skip conv"), unlike
  `_VECTOR_to_python` which does `json.loads`. Whatever JSON the server sent is
  what the user gets — i.e. **a `str` containing JSON text**. That is the
  contract to implement against.
- Chunk bodies are consumed as `json.loads("[" + data + "]")`: rows must be
  newline-separated JSON *without* an enclosing bracket.
- Type codes are **positional**: VARIANT=5, OBJECT=9, ARRAY=10, TEXT=2.
  Reporting a VARIANT as TEXT "works" but silently degrades
  `cursor.description` and the Arrow path.
- Arrow path: VARIANT → `pa.string()`; OBJECT/ARRAY → struct/list only when
  `metadata.fields` is present, otherwise `pa.string()`. So `fetchall()` and
  `fetch_pandas_all()` can legitimately differ.

Consequences for this repo [code]:  (`cast_to_utf8`),
 (`logicalType`) and  (inline JSON in
`rowset`) are **already correct**. Storage is compact (no-space) canonical JSON;
a whole document leaving the engine is rendered with two-space indentation like
a live account, while a JSON scalar keeps the compact canonical spelling. The
`unwrap_or(Value::String(text))` fallback is unreachable via write-time
canonicalisation.

---

## 7. Representation decision

**Keep plain `Utf8` JSON text.** Rejected alternatives, with evidence from the
locked versions (DataFusion 55.2 / arrow 59.3 / sqlparser 0.62 / deltalake 1.1):

| Candidate | Verdict |
|---|---|
| `Utf8` JSON text | Already the storage type; Delta `STRING`; IPC-safe; the only representation that can hold heterogeneous values per row. Cost: a runtime parse per operation and no pushdown. |
| Arrow `Struct`/`List`/`Map` | Not storable — `delta_data_type` has no arm for them and errors. VARIANT is dynamically typed, so no static type fits. |
| DataFusion 55 JSON/variant support | None exists: no `parse_json`/`json_get` in `datafusion-functions` 55.2; `Operator::Colon` plans but the physical planner rejects it. |
| `arrow.json` extension type | Just `Utf8|LargeUtf8|Utf8View` + metadata; usable as an internal provenance marker only (DataFusion 55 strips extension metadata on casts, ). |
| Delta `Variant` column type | Arrow form is `Struct{metadata: Binary, value: Binary}` (Spark binary encoding), auto-enables the `variantType` table feature, and DataFusion cannot read/write it as JSON. |

Optional refinement: stamp `ARROW:extension:name = "arrow.json"` on the planner
schema fields for semi-structured columns as a hint, but
never rely on it alone.

---

## 8. Locked decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Implicit `VARCHAR → VARIANT` on `INSERT` is **parse-or-error** | `INSERT INTO t VALUES ('hello')` errors with a JSON-parse error; `PARSE_JSON('"hello"')` / `TO_VARIANT('hello')` are the explicit forms. |
| D2 | Canonical object keys are **sorted ascending** | One canonicaliser, applied at write time and in every encoder, so `{"b":1,"a":2}` and `{"a":2,"b":1}` are equal and `DISTINCT`/`GROUP BY` behave. Matches all doc examples. |
| D3 | `FLATTEN` must support **correlated `LATERAL`** | Rules out the cheap "literal input only" scope; the query-level rewrite becomes mandatory, not optional. |

---

## 9. Correctness pitfalls

| # | Pitfall | Mitigation |
|---|---|---|
| P-1 | `v:a` silently becomes `v$a` through the bind rewriter | AST-level placeholder renaming, not a text pass |
| P-2 | DataFusion plans `:` but cannot execute it | never let `Operator::Colon` reach the physical planner |
| P-3 | `v:'a'` does not parse | pre-parse normalisation to `v:['a']` |
| P-4 | `[]` on `Utf8` is planned as Arrow array indexing | rewrite subscripts too — a `:`-only test set passes while this fails |
| P-5 | Key order differs by path: binds and `sql_api_cell` sort (`BTreeMap`), literals keep document order | fold every write path through the canonicaliser (D2) |
| P-6 | Number precision: an f64-backed `serde_json::Number` loses lexemes | `arbitrary_precision`; keep a >17-significant-digit test |
| P-7 | `wire_type` loses variant-ness for aliases, subqueries and CTAS | classify the result column from the expression, not the Arrow type |
| P-8 | `v:a` on `{"a":null}` must be SQL NULL, but `IS_NULL_VALUE` must still see the JSON null | `sf_json_get` returns SQL NULL for JSON null; a separate raw accessor keeps the JSON null |
| P-9 | `::VARCHAR` strips quotes; `TO_JSON`/`TO_CHAR` keep the document text | separate `sf_json_text` from `sf_json_document` |
| P-10 | Comparison/`ORDER BY`/`DISTINCT`/joins degrade to text comparison | canonicalise at write time (D2), and record the limitation here |
| P-11 | A VARCHAR `CAST(x AS DATE)` is DataFusion's parser, not Snowflake's AUTO guessing — `CAST('17-DEC-2030' AS DATE)` fails where `TO_DATE` accepts it | the variant cast and `TO_DATE` use the engine's own parsing; the plain VARCHAR cast is the remaining gap |
| P-12 | `FLATTEN` is not a scalar function, and DataFusion table functions cannot take correlated `LATERAL` arguments | query-level rewrite, in scope per D3 |
| P-13 | Extension metadata is stripped by casts | classify from the expression, never from metadata alone |
| P-14 | A lost type declaration downgrades a variant column to `VARCHAR` | the declared types live in the Delta table properties (`sfemu.column_types`) and are read before Arrow inference |

---

## 10. Deviations from Snowflake

1. **Numbers are held in Snowflake's canonical spelling**, so `1.0` renders `1`
   and `123.4500` renders `123.45` (live-matched), but an exponent spelling is
   resolved too: live keeps a binary double for `1e0`/`1.912e2`, reports
   `DOUBLE` and renders `1.000000000000000e+00`, while this store keeps the exact
   decimal (`1`, `191.2`) and therefore reports `INTEGER`/`DECIMAL`. `IS_DOUBLE`
   stays true for those (the predicates widen), `IS_DECIMAL` says true where live
   says false, and `TO_VARCHAR` gives the canonical decimal. A text-only store
   cannot carry both the value and the double-ness bit.
2. A `VARIANT` **object compared with another object** orders by its canonical
   text here; live's intra-rank object order does not follow the keys.
3. `ORDER BY` of a **derived** variant expression (a `FLATTEN`/`SPLIT_TO_TABLE`
   column, or a subquery alias) keeps text order — the sort key is applied where
   the column's declared type is visible. A window's and `WITHIN GROUP`'s
   ordering, and `<`/`>` between two variant expressions, do take the key.
4. `ARRAY_CONSTRUCT(NULL)` stores JSON `null`; Snowflake's `undefined` element
   has no JSON form. The difference is only observable in the rendered array
   text, and representing it would require a non-JSON storage form for every
   array value, so it is deliberately not modelled. Consequences: `ARRAY_MIN`/
   `ARRAY_MAX`/`ARRAY_SUM` ignore JSON null elements (Snowflake compares JSON
   nulls), and `ARRAY_INSERT` pads with JSON null where Snowflake uses
   `undefined`.
5. `FLATTEN` with SQL NULL input yields no rows — the docs do not specify it.
6. A select list may repeat a name (`SELECT 1, 1`) and a reference to a repeated
   name is `002028 ambiguous column name`, whether it names a select-list alias or
   a row source's column. A repeated column is keyed by its own name, so
   `SELECT v, t.v FROM t` reports `V`, `V`.
7. Structured types (`ARRAY(INTEGER)`, `MAP`) are not modelled, so
   `ARRAY_CONSTRUCT_STRUCTURED` returns a semi-structured array and `ARRAY_SUM`
   accepts any numeric array rather than requiring `ARRAY(FLOAT)`.
8. `BITMAP_TO_ARRAY`/`BITMAP_COUNT`/`BITMAP_AND`/`BITMAP_OR` read a payload whose
   layout is an implementation detail of the bitmap functions
   (`docs/aggregate-functions.md`), not Snowflake's internal bytes.
9. Array results are bounded at 10 M elements (`MAX_ELEMENTS` in
   `engine/array_udf.rs`). `ARRAY_REPEAT`, `ARRAY_INSERT` padding and
   `ARRAY_GENERATE_RANGE` raise rather than build more: the 128 MB value check
   happens on the finished value, which is too late — the allocation failure
   aborts the process instead of returning a SQL error. `ARRAY_SUM` over a group
   whose arrays are all empty returns NULL, and `ARRAY_GENERATE_RANGE` values are
   computed in `i128` so `i64` edges cannot overflow.
10. `CREATE TABLE AS SELECT` re-enters the planner from text; it runs the same
   rewrite chain as `SELECT` (row sources, semi-structured, string, date/time,
   casts), so array literals, `to_variant` wrapping, `::VARIANT` and `v:name`
   behave the same there. The hidden `TIMESTAMP_TZ` offset columns it re-attaches
   are placed directly after their column, which is the storage order
   `DeclaredColumn::storage_fields` defines and the order the positional write
   path expects.
11. The write-time conversion of a semi-structured value (§2) resolves the
    columns of a catalog table, stage, view, CTE, derived table and `FLATTEN` row
    (`engine/query_types.rs`), recursing through a wildcard and a nested subquery.
    What it does not resolve is a relation whose columns come from a *result*
    rather than a definition — `RESULT_SCAN`, `CHANGES`, and a user table function.
    A `SPLIT_TO_TABLE` row contributes nothing because its `VALUE` is `VARCHAR`,
    which costs nothing.
12. A `TIMESTAMP_NTZ` target reads a variant string and keeps the wallclock it was
    written with, dropping an offset suffix (`'… 03:04:05 +02:00'` → `03:04:05`
    writes the same as live). `TIMESTAMP_LTZ`/`TIMESTAMP_TZ` go through
    `TO_TIMESTAMP_LTZ`/`TO_TIMESTAMP_TZ`, so the timezone layer keeps the offset
    the text carries and falls back to the session's when it carries none — which
    is what live does. `DATE` and `TIME` read a variant *string*: a JSON number
    is a cast error, as live's is (`1::DATE`), and the string converts by the
    DATE rules — a timestamp keeps its date part and an integer string is an
    epoch reading.
13. A typed scalar inside a `VARIANT` is stored as a JSON string carrying an
    internal tag (`model::json::VariantTag`), derived from the wrapped value's
    Arrow type: `DATE`, `TIME`, `TIMESTAMP_NTZ`, `TIMESTAMP_TZ` or `BINARY`.
    The tag is removed on every output path (wire, Arrow, `COPY INTO @stage`
    unload and `SHOW VARIABLES`), so a client sees the ordinary JSON string
    (`"2024-10-10"`), and an untagged JSON string is always `VARCHAR`. A user
    string that starts with the private marker character is escaped at the
    entry boundary, so it cannot pose as a tagged scalar. Display uses
    Snowflake's default temporal formats (a `TIME` drops its fractional part
    and a timestamp carries `FF3`). `TIMESTAMP_LTZ` and `TIMESTAMP_TZ` collapse onto the one
    zone-bearing Arrow timestamp type, so both encode as `TIMESTAMP_TZ`: both
    `IS_TIMESTAMP_LTZ`/`IS_TIMESTAMP_TZ` predicates answer alike, both
    `AS_TIMESTAMP_LTZ`/`AS_TIMESTAMP_TZ` casts match, `TYPEOF` reports
    `TIMESTAMP_TZ` for either, and the variant tag does not keep the per-row
    offset a `TIMESTAMP_TZ` column has. Existing untagged `VARIANT` columns
    must be recreated; the representation note at the top permits that. The
    untyped predicates widen as before, while the typed `AS_*` family follows
    the strict matching-tag rule.

## 11. Open questions, as answered by a live probe

Every item below was open when this document was written; each is now settled by
probing a live Snowflake account, not by reading the pages.

1. **`SHOW COLUMNS.data_type`** — `{"type":"VARIANT","nullable":true}` (and the
   same shape for `OBJECT`/`ARRAY`), with `SHOW COLUMNS`' 13-column payload and
   lower-case names. Implemented; see `docs/logical-types.md` §5 for the
   sibling `SYSTEM$TYPEOF` spellings.
2. **`FLATTEN(NULL)`** — zero rows. Implemented.
3. **`THIS` for an empty object** — zero rows, like an empty array. Implemented.
4. **`SEQ/KEY/PATH/INDEX/VALUE/THIS` types** — `NUMBER(38,0)`, `VARCHAR`,
   `VARCHAR`, `NUMBER(38,0)`, `VARIANT`, `VARIANT`. Implemented.
5. **`GROUP BY`/`DISTINCT`/`<`/`>` on VARIANT** — *value* comparison, not text:
   `1`, `1.0` and `1e0` are one value, `"1"` and `true` are others, ordering is by
   type rank `BOOLEAN < NUMBER < VARCHAR < OBJECT < ARRAY < NULL_VALUE` and then
   numerically inside `NUMBER` (`1.5 < 2 < 10`). Implemented through `json::
   canonical`'s number spelling (equality/grouping) and the `sf_json_sort_key`
   comparison key (`ORDER BY`, `<`/`>`; the key applies where the column's
   variant-ness is known — a table or stage column, not an arbitrary derived
   expression).
6. **Duplicate keys in `OBJECT_CONSTRUCT`** — an error, `100103 (22000) Duplicate
   field key 'a'`, not last-wins (that is only `PARSE_JSON(…, 'd')`).
7. **`TO_VARIANT` inside `INSERT … VALUES`** — rejected: `002014 (22000) Invalid
   expression […] in VALUES clause`, as are `PARSE_JSON` and (for a
   semi-structured target) `OBJECT_CONSTRUCT`/`ARRAY_CONSTRUCT`; the
   `INSERT … SELECT` form is the documented way in.

Two more behaviours the same probes settled, which the pages leave implicit:
`OBJECT_CONSTRUCT` takes `VARCHAR` keys only (`002270` for a number or a variant
key, rather than coercing), and a semi-structured value is not a predicate
(`002034`), while a bare `NULL` still is.

---

## 12. Test coverage

| Layer | Case |
|---|---|
| Rust unit | canonicalise: whitespace, duplicate keys (error + `'d'`), number fidelity, unicode, nesting; path parse/format; `get_path` on object/array/scalar/missing |
| Rust unit | `SnowflakeType::from_sql` for `VARIANT`/`OBJECT`/`ARRAY`/`JSON`; `sql_type`/`wire_type` round-trip |
| pytest | DDL + `DESCRIBE TABLE` + `INFORMATION_SCHEMA.COLUMNS.DATA_TYPE` for all three types |
| pytest | INSERT literal / int / bool / NULL / dict bind round-trip; assert `cursor.description[i].type_code` is VARIANT/OBJECT/ARRAY, not TEXT |
| pytest | `INSERT 'hello'` into VARIANT errors (D1) while `PARSE_JSON('"hello"')` works |
| pytest | Traversal matrix: `v:a`, `v:"a"`, `v:['a']`, `v:'a'`, `v:a.b`, `v:a[0]`, on object/array/scalar/NULL/absent key |
| pytest | Casts: `::NUMBER`, `::VARCHAR` (quote stripping), `::BOOLEAN`, `::DATE`, `::DOUBLE` |
| pytest | Functions: `OBJECT_CONSTRUCT` (+`_KEEP_NULL`), `ARRAY_CONSTRUCT`, `PARSE_JSON`, `TRY_PARSE_JSON`, `TO_JSON`, `OBJECT_KEYS`, `ARRAY_SIZE`, `TYPEOF`, `STRIP_NULL_VALUE` |
| pytest | Key-order regression: `{"b":1,"a":2}` written via literal, bind and `OBJECT_CONSTRUCT` all read back `{"a":2,"b":1}` (D2) |
| pytest | Alias / subquery / CTE / `UNION ALL` / CTAS keep `description.type_code` = VARIANT |
| pytest | Traversal inside `INSERT … SELECT`, `UPDATE … SET`, and `WHERE v:a = 1` (proves non-Query coverage) |
| pytest | Named binds (`:name`, `paramstyle="pyformat"`) still work **and** `v:a` is not corrupted |
| pytest | Arrow path: `fetch_arrow_all()` yields JSON text for all three types |
| pytest | `FLATTEN` : `LATERAL FLATTEN(input => t.obj)`, `OUTER => TRUE`, `PATH => 'a'`, chained two-level flatten |
| Rust (`array_functions.rs`) | Write-time conversion of a semi-structured value into `VARCHAR`/`NUMBER`/`INTEGER`/`DOUBLE`/`BOOLEAN`/`DATE`/`TIME`/`TIMESTAMP_NTZ`, the JSON-null and document cases, the `100078` length guard, and the `002023` refusal of `OBJECT`/`ARRAY`/`BINARY` targets |
| Rust (`array_functions.rs`) | The same conversion through `UPDATE`, `UPDATE … FROM` and both `MERGE` arms |
| Rust (`array_functions.rs`) | Typed VARIANT tags: `IS_DATE`/`IS_DATE_VALUE`/`IS_TIME`/`IS_TIMESTAMP_*`/`IS_BINARY`, strict `AS_*` casts and `AS_CHAR`, `TYPEOF`, SQL NULL, mismatch NULL, nested tags and a table round trip |
| Rust (`array_functions.rs`) | The conversion through a derived table, a CTE (with a renamed column list), a view's output column, a wildcard and a `FLATTEN` row (both spellings), and a qualifier deciding a same-named column of two relations |
| Rust (`array_functions.rs`) | `100071 (22000)` for every target type a variant cannot be read as, the JSON-null and boolean/epoch cases, and the offset a `TIMESTAMP_TZ`/`TIMESTAMP_LTZ` write keeps |
| Rust (`functions.rs`) | A variant string to DATE through `::DATE`, `TO_DATE`/`DATE` and `TRY_TO_DATE`, including a timestamp string, an integer string, a JSON number and a JSON null, and the `001065` refusal of a variant-source `TRY_CAST` |
| Rust unit (`json_rewrite`) | `coerce_write_value` builds the cast the `::` form would have produced, and the offset-bearing targets the `TO_TIMESTAMP_*` call |
| CLI | `cargo test --all-targets --locked`, `cargo clippy --all-targets --locked -- -D warnings`, `make test-python PYTHON=…` |

---
