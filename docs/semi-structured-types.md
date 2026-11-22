# Semi-structured types: `VARIANT` / `OBJECT` / `ARRAY`

Research + implementation plan for adding first-class support for Snowflake's
semi-structured data types to this emulator.

Sources and evidence markers used throughout:

- **[code]** — verified by reading this repository (file:line given).
- **[docs]** — verified on `docs.snowflake.com` (page given).
- **[inferred]** — reading off doc examples/implications, not a stated rule.
- **[open]** — not settled by the docs; needs a decision or a live probe.

The emulator is pre-release with no deployed data or existing users, so no
backwards-compatibility constraint applies: type representation, storage format
and error behaviour can be chosen purely on Snowflake fidelity, and existing
`VARIANT` columns in local Delta directories may need to be recreated rather
than migrated.

Locked product decisions (see [§8](#8-locked-decisions)):

1. Implicit `VARCHAR → VARIANT` on `INSERT` is **parse-or-error**.
2. Canonical object keys are **sorted ascending**.
3. `FLATTEN` **must support correlated `LATERAL`** (not just literal input).

---

## 1. Where the emulator stands today

Already implemented [code]:

| Piece | Location |
|---|---|
| `SnowflakeType::{Variant, Object, Array}` (+ `Geography`, `Geometry`) | `crates/snowflake-emulator/src/model/types.rs:43-60` |
| `VARIANT`/`OBJECT`/`ARRAY` in DDL via `from_custom` | `types.rs:220-222` |
| Arrow representation: `DataType::Utf8` for all three | `types.rs:250-252`, `types.rs:256-261` |
| Snowflake type name for `DESCRIBE`/`INFORMATION_SCHEMA`: `VARIANT`/`OBJECT`/`ARRAY` | `types.rs:300-302` |
| Wire name: `"variant"` / `"object"` / `"array"` | `types.rs:275-278` |
| Delta storage: `Utf8 → DeltaDataType::STRING` | `catalog/mod.rs:612` |
| Type survives restart through the `.sfemu_schema.json` sidecar | `catalog/mod.rs:173-205`, `catalog/mod.rs:685-698` |
| Binds already exempt these types from `executemany` batch detection | `engine/bindings.rs:6`, `engine/bindings.rs:104-106` |
| SQL API rowset already inlines real JSON for these types | `service/encoding.rs:562-565` |
| Arrow encoder stamps `logicalType: VARIANT` etc. and casts to `Utf8` | `service/encoding.rs:40-58`, `service/encoding.rs:82` |

So the type *plumbing* exists; what is missing is SQL surface and typing
provenance.

Behavioural baseline today [code]:

| Operation | Current outcome | Cause |
|---|---|---|
| `CREATE TABLE t (v VARIANT, o OBJECT, a ARRAY)` | works, `DESCRIBE` shows the distinct names | `types.rs:220-222`, `types.rs:300-302` |
| `INSERT INTO t VALUES ('{"a":1}')` | stores the raw text verbatim | `Utf8 → Utf8`, no canonicalisation |
| `SELECT v FROM t` | returns JSON text with `logicalType=VARIANT` | `types.rs:559-580`, `encoding.rs:82` |
| `SELECT v:a FROM t` | parse/plan error | `bindings.rs:346-357` rewrites it to `v$a` |
| `SELECT PARSE_JSON('{}')` | `Unsupported` function | no UDF registry entry |
| `SELECT a[0] FROM t` | fails | Arrow array-index access on a `Utf8` column |
| `CREATE TABLE x AS SELECT PARSE_JSON(…)` | column downgraded to `VARCHAR` | `engine/mod.rs:450-456` |
| `SELECT v AS x` / subquery over `v` | `wire_type` becomes `text` | `types.rs:519`, qualifier lookup `engine/mod.rs:618-680` |

---

## 2. The Snowflake type model

[docs: `sql-reference/data-types-semistructured`]

- `VARIANT` can contain a value of any type. `OBJECT` holds VARCHAR keys and
  `VARIANT` values. `ARRAY` holds `VARIANT` elements. Docs: "Strictly speaking,
  OBJECT is the only one of these data types that, by itself, has all of the
  characteristics of a true semi-structured data type."
- Therefore `OBJECT`/`ARRAY` are **restricted VARIANTs**, not separate value
  domains — but they are distinct *column* types, distinct wire types, and
  `TYPEOF` distinguishes them (see §7).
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

## 3. Ingestion and conversion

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

---

## 4. Traversal and extraction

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
- Bracket: `v['l1']['l2']` — single quotes.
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
`CAST`s, not special path operators — the JSON text must be parseable by the
target type.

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

## 5. Functions

| Function | Shape | Semantics |
|---|---|---|
| `OBJECT_CONSTRUCT([k, v, …])` | → `OBJECT` | SQL-NULL key **or** value → pair omitted; JSON-null value is kept. Key order not preserved. Value arguments are wrapped like array elements (a VARCHAR `'[1]'` stays the string), and a variant expression keeps its value. Keys are read as values too: a variant string key loses its JSON quotes (`v:k` → `role`), a non-string key is coerced to its text, a JSON-null key drops the pair. `(*)` / `(* ILIKE …)` / `(* EXCLUDE …)` are **not** implemented. |
| `OBJECT_CONSTRUCT_KEEP_NULL` | → `OBJECT` | SQL-NULL value is kept as JSON null [docs: `functions/object_construct_keep_null#usage-notes`]; SQL-NULL key still omitted. Value typing as above. |
| `ARRAY_CONSTRUCT([e, …])` | → `ARRAY` | N args → N elements; SQL NULL becomes `undefined`, `PARSE_JSON('null')` becomes `null`; `ARRAY_CONSTRUCT()` → `[]`. |
| `ARRAY_AGG([DISTINCT] e) [WITHIN GROUP (ORDER BY …)]` | → `ARRAY` | 128 MB cap per call; empty input → `[]`; without `WITHIN GROUP` the order is unpredictable. |
| `OBJECT_KEYS(obj)` | → `ARRAY` | Top level only. |
| `ARRAY_SIZE(arr)` | → `INTEGER` | Largest index + 1 (undefined slots counted); NULL → NULL; non-array VARIANT → NULL. |
| `TYPEOF(e)` | → `VARCHAR` | Native type name (§7). |
| `OBJECT_INSERT(obj, k, v[, updateFlag])` | → `OBJECT` | SQL-NULL key/value → pair omitted; duplicate key with `updateFlag=FALSE` → error. The value argument is wrapped like the constructors' values. |
| `OBJECT_DELETE(obj, k [, k …])` | → `OBJECT` | Removes the given keys; a key that is absent is ignored. Only the separate-argument form is accepted — the docs define the `ARRAY`-of-keys form for `OBJECT_PICK` alone. |
| `OBJECT_PICK(obj, k [, k …])` / `OBJECT_PICK(obj, arr)` | → `OBJECT` | Keeps the given keys, as separate arguments or as one `ARRAY`; absent keys are ignored [docs: `functions/object_pick`]. |
| `OBJECT_AGG(k, v)` | → `OBJECT` | One object per group; a SQL-NULL key **or** value ignores the tuple; a duplicate key raises `Duplicate field key '…'`; an empty group gives `{}` (see the decision in §14). Both halves of the pair are wrapped like the constructors' values. |
| `CHECK_JSON(expr)` | → `VARCHAR` | NULL for a valid document and for SQL NULL, otherwise the parser's message. A VARIANT that holds a *string* is checked by content, which is what the docs' example table shows [docs: `functions/check_json`]. |
| `GET_IGNORE_CASE(obj, field_name)` | → `VARIANT` | Case-insensitive `GET` on an object; an empty `field_name` raises. |
| `AS_BOOLEAN` / `AS_INTEGER` / `AS_DOUBLE` / `AS_REAL` | strict cast | The VARIANT must already hold that type — an INTEGER is *not* a DOUBLE (`IS_*` widens, `AS_*` does not) — so a mismatch returns NULL rather than an error [docs: `functions/as`]. `AS_INTEGER` is `NUMBER(38,0)` and raises past 38 digits, because a JSON integer can hold all of them. |
| `AS_OBJECT` / `AS_ARRAY` / `AS_VARCHAR` | strict cast | Only a value of the matching type converts: `AS_VARCHAR` accepts the VARCHAR type alone (a JSON null, number or container yields NULL), and a VARCHAR argument stays a string, so `AS_OBJECT('{"a":1}')` is NULL. |
| `ARRAY_APPEND(arr, e)` | → `ARRAY` | NULL array → NULL; element may be a different type (semi-structured only). |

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
| `ARRAY_EXCEPT` / `ARRAY_INTERSECTION` | → `ARRAY` | Multiset ("bag") semantics — one copy removed/kept per copy in the other array. |
| `ARRAY_FLATTEN` | → `ARRAY` | One level; a NULL element (or element that is not an array) → NULL / error. |
| `ARRAY_GENERATE_RANGE(start, stop[, step])` | → `ARRAY` | Exclusive `stop`, negative steps, `step` 0 rejected, 10 M-element cap. |
| `ARRAY_INSERT(arr, pos, e)` | → `ARRAY` | Negative `pos` counts from the back; past-the-end pads with JSON null (`undefined` has no JSON form). |
| `ARRAY_MAX` / `ARRAY_MIN` | → `VARIANT` | NULL elements skipped; Snowflake's VARIANT ordering (§7). |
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

## 6. `FLATTEN`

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

## 7. Semantics that bite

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
  [1,2]`. Equality/grouping follow the canonical number spelling (§7 numbers)
  and `ORDER BY`/`<`/`>` go through `sf_json_sort_key`. `ARRAY_MAX`/`ARRAY_MIN`
  rank mixed element types the same way (live answers
  `ARRAY_MAX(ARRAY_CONSTRUCT(1,'a'))` with `"a"`).

### `TYPEOF` strings [docs: `functions/typeof#examples`]

`NULL_VALUE` (JSON null), `NULL` (SQL null), `BOOLEAN`, `INTEGER`, `DECIMAL`,
`DOUBLE`, `VARCHAR`, `ARRAY`, `OBJECT`, `TIMESTAMP_NTZ`.

Number rendering inside a VARIANT: DOUBLEs print scientifically
(`1.230000000000000e+00`), DECIMAL/INTEGER print plainly (`3.14`, `4`, `-17`).

### Catalog surface

- `DESCRIBE TABLE` reports the **declared distinct name** —
  `VAR | VARIANT`, `ARR | ARRAY`, `OBJ | OBJECT`
  [docs: `data-types-semistructured#examples`]. Already correct here [code:
  `engine/mod.rs:1155-1210`].
- `INFORMATION_SCHEMA.COLUMNS.DATA_TYPE` is the "standard Snowflake data type";
  no doc example for these types, but by that definition it should be
  `VARIANT`/`OBJECT`/`ARRAY` [docs-inferred]. Also correct here [code:
  `catalog/information_schema.rs:551-620`].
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

Consequences for this repo [code]: `encoding.rs:82` (`cast_to_utf8`),
`encoding.rs:43` (`logicalType`) and `encoding.rs:562-565` (inline JSON in
`rowset`) are **already correct**; the only additions are compact (no-space)
serialisation and making the `unwrap_or(Value::String(text))` fallback
unreachable via write-time canonicalisation.

---

## 8. Locked decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Implicit `VARCHAR → VARIANT` on `INSERT` is **parse-or-error** | `INSERT INTO t VALUES ('hello')` errors with a JSON-parse error; `PARSE_JSON('"hello"')` / `TO_VARIANT('hello')` are the explicit forms. |
| D2 | Canonical object keys are **sorted ascending** | One canonicaliser, applied at write time and in every encoder, so `{"b":1,"a":2}` and `{"a":2,"b":1}` are equal and `DISTINCT`/`GROUP BY` behave. Matches all doc examples. |
| D3 | `FLATTEN` must support **correlated `LATERAL`** | Rules out the cheap "literal input only" scope; the query-level rewrite becomes mandatory, not optional. |

---

## 9. Representation decision

**Keep plain `Utf8` JSON text.** Rejected alternatives, with evidence from the
locked versions (DataFusion 55.2 / arrow 59.3 / sqlparser 0.62 / deltalake 1.1):

| Candidate | Verdict |
|---|---|
| `Utf8` JSON text | Already the storage type; Delta `STRING`; IPC-safe; the only representation that can hold heterogeneous values per row. Cost: a runtime parse per operation and no pushdown. |
| Arrow `Struct`/`List`/`Map` | Not storable — `delta_data_type` has no arm for them and errors (`catalog/mod.rs:640-646`). VARIANT is dynamically typed, so no static type fits. |
| DataFusion 55 JSON/variant support | None exists: no `parse_json`/`json_get` in `datafusion-functions` 55.2; `Operator::Colon` plans but the physical planner rejects it (`datafusion-physical-expr-55.2.0/src/expressions/binary.rs:1125-1132`). |
| `arrow.json` extension type | Just `Utf8|LargeUtf8|Utf8View` + metadata; usable as an internal provenance marker only (DataFusion 55 strips extension metadata on casts, `datafusion-expr-55.2.0/src/expr_schema.rs:1370-1420`). |
| Delta `Variant` column type | Arrow form is `Struct{metadata: Binary, value: Binary}` (Spark binary encoding), auto-enables the `variantType` table feature, and DataFusion cannot read/write it as JSON. |

Optional refinement: stamp `ARROW:extension:name = "arrow.json"` on the planner
schema fields for semi-structured columns (`catalog/table.rs:130`) as a hint, but
never rely on it alone.

---

## 10. Implementation plan

### Phase 0 — Spike (0.5 d)

Throwaway test proving: (i) what `fetchall()` returns for a `Utf8` column
carrying `logicalType: "VARIANT"` (expect JSON text per §7); (ii) whether `Utf8`
+ extension metadata survives `scan → ProjectionExec → frame.logical_plan()`;
(iii) whether `ExprPlanner::plan_binary_op` is reached for `Operator::Colon`
(`SessionStateBuilder::with_expr_planners`) — if it is, the traversal rewrite can
live in the planner instead of an AST visitor.

### Phase 1 — Canonical JSON value (0.5–1 d)

New `crates/snowflake-emulator/src/model/json.rs`:

- `parse(text) -> Result<JsonValue>` (strict; duplicate keys → error `100069`).
- `canonical_text() -> String` — compact separators, **sorted keys** (D2),
  number fidelity preserved (either `serde_json/arbitrary_precision` or raw-text
  round-trip; `serde_json::Number` is f64-backed otherwise).
- `is_object/is_array/scalar`, `get_path(&[PathSeg]) -> Option<&JsonValue>`,
  and a raw accessor that distinguishes JSON null from absent.
- First `#[cfg(test)]` tests in the crate (there are currently none).
- Register `pub mod json;` in `src/model/mod.rs`.

### Phase 2 — JSON UDFs (1–1.5 d)

New `src/engine/json_udf.rs`, modelled on `engine/tz_udf.rs` (`ScalarUDFImpl`
enum, `Signature::variadic_any`, `invoke_with_args` over `StringArray` /
`StringViewArray`), registered next to the TZ loop in `engine/session.rs:130-134`.

`sf_parse_json`, `sf_try_parse_json`, `sf_to_variant`, `sf_json_get` (value +
path), `sf_json_text` (cast semantics: strips quotes), `sf_json_document`
(`TO_JSON`/`TO_CHAR` semantics), `sf_object_construct`,
`sf_object_construct_keep_null`, `sf_array_construct`, `sf_object_keys`,
`sf_array_size`, `sf_typeof`, `sf_is_object`, `sf_is_array`,
`sf_is_null_value`, `sf_strip_null_value`, `sf_object_insert`,
`sf_array_append`, `sf_as_object`, `sf_as_array`, `sf_as_varchar`.

Add a static `udf_name → SnowflakeType` table here for the Phase 4 classifier.

### Phase 3 — Traversal rewrite (1–1.5 d)

New `src/engine/json_rewrite.rs`, modelled on `engine/tz_rewrite.rs`
(`VisitorMut::post_visit_expr`):

| Input | Rewrite |
|---|---|
| `Expr::JsonAccess { value, path }` | `sf_json_get(value, '<path>')` |
| `Expr::CompoundFieldAccess` / subscript with an integer index on a variant operand | `sf_json_get(...)` — `[]` is otherwise planned as Arrow array indexing and fails |
| `CAST(x AS VARCHAR|TEXT)` over a variant expression | `sf_json_text(x)` |
| `CAST(x AS NUMBER|BOOLEAN|DATE|TIMESTAMP|…)` over a variant | leave as a normal cast (DataFusion parses the text) |

- Apply to `Statement::Query`, `Statement::Insert`, `Statement::Update` **and**
  `describe_statement` — unlike `rewrite_tz_projection`, which is Query-only
  (`engine/mod.rs:721-760`, `engine/mod.rs:906-1000`, `engine/mod.rs:680-712`).
- **Fix the `:` collision.** `rewrite_parameters` currently turns any `:` +
  identifier into `$name` (`engine/bindings.rs:346-357`) and runs on serialised
  SQL (`engine/mod.rs:692`, `:702`, `:916`), so `v:name` → `v$name`. Robust fix:
  move placeholder renaming onto the AST (`SqlExpr::Value(Placeholder)` walk) so
  `JsonAccess` is structurally immune. Stopgap: skip the rewrite when the
  previous non-space char is an identifier char / `)` / `]` / quote.
- **Pre-parse normalisation** for `v:'a'`, which sqlparser 0.62 rejects
  (`parse_json_path_object_key` accepts only Word/DoubleQuotedString):
  rewrite to `v:['a']` in the style of `normalize_timestamp_tz_literals`
  (`engine/mod.rs:1286+`).

### Phase 4 — Type provenance (0.5–1 d)

`wire_type` degrades to `"text"` for anything that is not a bare declared column
(`types.rs:519`, `engine/mod.rs:618-680`), and CTAS downgrades to `VARCHAR`
(`engine/mod.rs:450-456`). Fix inside `engine/mod.rs::result_columns` by
classifying each projection expression against `frame.logical_plan()`:

- `Column` → existing declared-column lookup;
- `Alias(inner)` → recurse;
- `Cast` to Utf8 over a variant operand → keep the type;
- `ScalarFunction(udf)` → the Phase 2 `udf_name → SnowflakeType` table;
- otherwise → today's `from_arrow` fallback.

Reuse the same classification for CTAS (needs `DeclaredColumn::from_result_column`
or `SnowflakeType::from_wire_type`). ~120 lines, no DataFusion internals risk,
and it fixes alias/subquery/CTAS in one go.

### Phase 5 — Write-time canonicalisation + schema persistence (0.5–1 d)

- `INSERT` (a small semi-structured sibling of `rewrite_insert_tz` in
  `engine/insert_rewrite.rs`, or a value-level wrapper): parse → canonical text
  (D1: parse-or-error).
- Binds (`engine/bindings.rs:124`): same funnel, including dict/list binds.
- Enforce container shape: `OBJECT` rejects non-object JSON, `ARRAY` rejects
  non-array JSON, `VARIANT` accepts anything.
- Enforce the 128 MB per-value cap, not 16 MB.

#### Phase 5b — Drop the sidecar dependency (was pitfall P-14)

Today the only record of a column being `VARIANT` rather than `VARCHAR` is
`.sfemu_schema.json`; if it is lost, `discover_tables` falls back to
`snowflake_type_for_arrow` (`catalog/mod.rs:145-160`, `types.rs:589-628`) and the
column silently degrades. With no deployed data there is nothing to migrate, so
fix it properly instead of documenting it:

- **Write** the declared Snowflake types into the Delta table properties at
  `create_table` (`catalog/mod.rs:411-450`):
  `CreateBuilder::with_configuration([("sfemu.column_types", Some(json))])`
  (available in deltalake-core 1.1.4, `src/operations/create.rs:223-236`).
  Serialise the same `[{name, sql_type}]` payload the sidecar already uses, so
  one encoder serves both.
- **Read** it back in `discover_tables` before falling back to Arrow inference.
  The kernel keeps `Metadata.configuration` private but `Metadata` derives
  `Serialize` as camelCase (`buoyant_kernel-0.28.1/src/actions/mod.rs:323-342`),
  so a `serde_json` round-trip of `snapshot.metadata()` exposes it;
  `TableProperties::unknown_properties`
  (`buoyant_kernel/src/table_properties/mod.rs:245`) is the typed alternative.
- Since there is no deployed data, the sidecar can be **deleted outright** rather
  than kept as a compatibility fallback: drop `read_sidecar`/`write_sidecar`
  (`catalog/mod.rs:173-205`) once the Delta-property path is in, and let Arrow
  inference remain only as the last resort for non-emulator Delta tables.
  `create_table_from_batches` goes through `create_table`, so it inherits both.

### Phase 6 — `FLATTEN` with correlated `LATERAL` (2–4 d)

sqlparser parses `LATERAL FLATTEN(input => t.arr)` as
`TableFactor::Function { lateral: true, … }`. DataFusion table functions cannot
evaluate correlated arguments, so this needs a query-level rewrite (unnest-style
expansion, or a custom `TableProvider` fed by the outer row batch). Per **D3**
this is in scope; it is still the last phase so everything before it lands
independently.

### Phase 7 — Docs and tests (0.5–1 d)

- `README.md:38` still lists `OBJECT_CONSTRUCT` as not implemented; the type list
  at `README.md:26-27` claims semi-structured support with no explanation. Add a
  "Semi-structured types" section next to "Types and precision"
  (`README.md:120-215`) documenting the representation, sorted canonical keys,
  and traversal limitations.

**Total MVP (Phases 1–5b + 7): ~5–7 dev-days. `FLATTEN`: +2–4 dev-days.**

### File-by-file summary

| File | Phase | Change |
|---|---|---|
| `src/model/json.rs` (new) | 1 | Canonical value type, path parsing, unit tests |
| `src/model/mod.rs` | 1 | `pub mod json;` |
| `src/engine/json_udf.rs` (new) | 2 | JSON `ScalarUDF`s + type table |
| `src/engine/session.rs` | 2 | Register the UDFs |
| `src/engine/json_rewrite.rs` (new) | 3 | `JsonAccess`/subscript/cast visitor |
| `src/engine/mod.rs` | 3, 4 | Run the rewrite for all statement kinds; provenance classifier; CTAS mapping |
| `src/engine/bindings.rs` | 3, 5 | AST-level placeholder renaming; canonicalise binds |
| `src/engine/insert_rewrite.rs` | 5 | Canonicalise INSERT values |
| `src/catalog/mod.rs` | 5b | Persist declared Snowflake types in Delta table properties; delete the sidecar |
| `src/error.rs` | 2, 5 | JSON parse error variant with Snowflake code 100069 |
| `src/model/types.rs` | 4 | `from_wire_type` / `DeclaredColumn::from_result_column` |
| `src/engine/flatten.rs` (new) | 6 | `FLATTEN` expansion + LATERAL rewrite |
| `tests/connector/test_semistructured.py` (new) | 7 | End-to-end matrix |
| `README.md` | 7 | Document the feature |

---

## 11. Test matrix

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
| pytest | `FLATTEN` (Phase 6): `LATERAL FLATTEN(input => t.obj)`, `OUTER => TRUE`, `PATH => 'a'`, chained two-level flatten |
| CLI | `cargo test --all-targets --locked`, `cargo clippy --all-targets --locked -- -D warnings`, `make test-python PYTHON=…` |

---

## 12. Correctness pitfalls

| # | Pitfall | Evidence | Mitigation |
|---|---|---|---|
| P-1 | `v:a` silently becomes `v$a` in every path | `engine/bindings.rs:346-357` + `engine/mod.rs:692,702,916` | AST-level placeholder renaming (Phase 3) |
| P-2 | DataFusion plans `:` but cannot execute it | `datafusion-physical-expr-55.2.0/src/expressions/binary.rs:1125-1132` | never let `Operator::Colon` reach the physical planner |
| P-3 | `v:'a'` does not parse | sqlparser 0.62 `parse_json_path_object_key` | pre-parse normalisation to `v:['a']` |
| P-4 | `[]` on Utf8 is planned as Arrow array indexing | DataFusion `expr/mod.rs` subscript planning | rewrite subscripts too — `:`-only tests will pass while this fails |
| P-5 | Key order differs by path: binds and `sql_api_cell` sort (BTreeMap), literals keep document order | `bindings.rs:243-250`, `encoding.rs:562-565`, `Cargo.lock` (no `preserve_order`) | fold every path through the Phase 1 canonicaliser (D2) |
| P-6 | Number precision: f64-backed `serde_json::Number` | `serde_json` default features | `arbitrary_precision` or raw-text retention; add a >17-significant-digit test |
| P-7 | `wire_type` loses variant-ness for aliases/subqueries/CTAS | `types.rs:519`, `engine/mod.rs:450-456` | Phase 4 classifier |
| P-8 | `v:a` on `{"a":null}` must be SQL NULL, but `IS_NULL_VALUE` must still see the JSON null | §2 | `sf_json_get` returns SQL NULL for JSON null; separate raw accessor |
| P-9 | `::VARCHAR` strips quotes; `TO_JSON`/`TO_CHAR` keep the document text | §2, §3 | separate `sf_json_text` vs `sf_json_document` |
| P-10 | Comparison/`ORDER BY`/`DISTINCT`/joins degrade to text comparison | storage is `Utf8` | canonicalise at write time (D2); document the limitation |
| P-11 | `TIMESTAMP`/`DATE` casts of variant text use DataFusion's parsing, not Snowflake's format guessing | DataFusion cast kernels | explicit tests; `TO_DATE`-style UDFs where it bites |
| P-12 | `FLATTEN` is not a scalar function; correlated `LATERAL` args are unsupported by DataFusion table functions | sqlparser `ast/query.rs` `TableFactor::Function { lateral }` | Phase 6 query-level rewrite (in scope per D3) |
| P-13 | Extension metadata is stripped by casts | `datafusion-expr-55.2.0/src/expr_schema.rs:1370-1420` | use Phase 4 classification, not metadata alone |
| P-14 | Losing `.sfemu_schema.json` downgrades a variant column to `VARCHAR` | `catalog/mod.rs:157-170`, `types.rs:589-628` | **Fixed in Phase 5b**: declare the types in Delta table properties and read them back before Arrow inference. |

---

## 13. Open questions, as answered by a live account

Every item below was open when this document was written; each is now settled by
probing a live Snowflake account, not by reading the pages.

1. **`SHOW COLUMNS.data_type`** — `{"type":"VARIANT","nullable":true}` (and the
   same shape for `OBJECT`/`ARRAY`), with `SHOW COLUMNS`' 13-column payload and
   lower-case names. Implemented; see `docs/logical-types.md` §6 for the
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

## 14. Implementation status

All phases are implemented, including Phase 6 (`FLATTEN`).

### What landed

| File | Change |
|---|---|
| `crates/snowflake-emulator/src/model/json.rs` | New: canonical JSON layer — strict parse with duplicate-key rejection, sorted compact canonicalisation, path parsing/resolution, Snowflake `TYPEOF` names, 8 unit tests. |
| `crates/snowflake-emulator/src/engine/json_udf.rs` | New: 28 scalar UDFs registered under their Snowflake names (`parse_json`, `object_construct`, `object_keys`, `array_size`, `typeof`, `is_null_value`, `strip_null_value`, `object_insert`, `array_append`, `as_*`, `to_*`, `get`, `get_path`) plus internal helpers (`sf_json_get`, `sf_json_text`, `sf_json_canon`, `sf_json_object`, `sf_json_array`). |
| `crates/snowflake-emulator/src/engine/json_rewrite.rs` | New: `JsonAccess`/subscript → `sf_json_get`, `CAST … AS VARCHAR` → `sf_json_text`, Snowflake type names in casts translated to Arrow-planable types, variant-vs-string-literal comparisons wrapped in `to_variant`. 7 unit tests. |
| `crates/snowflake-emulator/src/engine/mod.rs` | Rewrite applied to `SELECT`, `INSERT`, `UPDATE`, `describeOnly`, and CTAS; result-column provenance now walks projections, aliases, casts and set operations; `v:'key'` pre-parse normalisation. |
| `crates/snowflake-emulator/src/engine/bindings.rs` | `v:a` is no longer mistaken for a named bind (`v$a`). |
| `crates/snowflake-emulator/src/engine/insert_rewrite.rs` | Insert/update values for semi-structured targets routed through the JSON canonicaliser with `OBJECT`/`ARRAY` shape enforcement. |
| `crates/snowflake-emulator/src/catalog/mod.rs` | Declared types persisted in the Delta property `sfemu.column_types`; sidecar write removed, legacy sidecar still readable. |
| `crates/snowflake-emulator/src/catalog/table.rs` | Scan casts physical `Utf8View` back to the planner type — fixes pre-existing `WHERE <varchar> = 'literal'` failures. |
| `crates/snowflake-emulator/Cargo.toml` | `serde_json` gains `arbitrary_precision` so number lexemes and `TYPEOF` classes survive. |
| `crates/snowflake-emulator/src/engine/flatten_rewrite.rs` | New: `FLATTEN` rewriter — `LATERAL FLATTEN`/`TABLE(FLATTEN(...))` become nested `UNNEST(sf_flatten_list(...))` derived tables, with `f.value`/`f.key`/… mapped to `sf_flat_*` accessors, `*` expansion, and `ORDER BY` rewriting. 5 unit tests. |
| `crates/snowflake-emulator/src/engine/json_udf.rs` (extended) | `sf_flatten_list` (List<Struct> of SEQ/KEY/PATH/INDEX/VALUE/THIS), six `sf_flat_*` accessors, and per-type cast functions (`sf_cast_number/double/integer/boolean/date/timestamp`) that keep Snowflake type names out of DataFusion's planner and keep projections uniquely named. |
| `tests/connector/test_semistructured.py` | New: 26 end-to-end tests (DDL, `DESCRIBE`, `INFORMATION_SCHEMA`, canonicalisation, duplicate keys, shape enforcement, NULL vs JSON null, traversal matrix, casts, functions, binds, named binds, aliases/subquery/union/CTAS provenance, arrows, `ALTER TABLE`). |

### Verified behaviour

- Canonical storage: `{"b":1,"a":2}` and `{"a":2,"b":1}` store identically; `WHERE v = '…'` matches both.
- `INSERT` of invalid JSON raises `100132 … Error parsing JSON` (decision **D1**).
- `DESCRIBE`/`INFORMATION_SCHEMA` report `VARIANT`/`OBJECT`/`ARRAY` distinctly, and survive a restart through the Delta property.
- `cursor.description.type_code` is 5/9/10; `fetch_arrow_all()` yields JSON text, matching the connector's "no client-side conversion" contract.
- `v:a` / `v['a']` / `v:"a"` / `v:a.b[0]` / `v:'a'` / `GET_PATH` all resolve; missing keys are SQL NULL; JSON null is distinguishable via `IS_NULL_VALUE`.
- Aliasing, subqueries, `UNION ALL`, and CTAS keep the semi-structured type instead of degrading to `text`/`VARCHAR`.

### Verified behaviour (FLATTEN)

- `TABLE(FLATTEN(...))` and `FROM t, LATERAL FLATTEN(INPUT => t.v) f` both expand.
- `INPUT`/`PATH`/`OUTER`/`RECURSIVE`/`MODE` are honored, named or positional.
- Output columns are `SEQ`, `KEY`, `PATH`, `INDEX`, `VALUE`, `THIS`; `*` expands to
  the source columns followed by those six; `f.value`, `f.key`, … map to the
  `sf_flat_*` accessors so no struct-field SQL syntax is required.
- Chained flattens nest one derived table per level, so a later `FLATTEN` can
  reference an earlier `f.value:path`.
- `MODE` gates each row type independently of `RECURSIVE`: `OBJECT` emits only
  key rows (`a`, `b`, `c`, `c.d`), `ARRAY` only element rows (`b[0]`, `b[1]`),
  `BOTH` (default) both.
- `OUTER => TRUE` yields exactly one all-NULL row when the target expands to
  nothing (empty object/array or a scalar), and SQL NULL input yields no rows.

### Fidelity pass over the remaining documented surface

Added after the array layer landed, so the documented function list is complete
except the families listed under *Remaining deviations*:

| Function family | Notes |
|---|---|
| `CHECK_JSON`, `GET_IGNORE_CASE`, `OBJECT_DELETE`, `OBJECT_PICK`, `OBJECT_AGG` | new UDFs; `OBJECT_AGG` is an `AggregateUDF` and also works as a window function |
| `AS_BOOLEAN`, `AS_INTEGER`, `AS_DOUBLE`/`AS_REAL` | strict type match; `AS_INTEGER` returns `NUMBER(38,0)` |
| `AS_OBJECT`/`AS_ARRAY`/`AS_VARCHAR` | now read their argument as a *value* (`to_variant`-wrapped), so a VARCHAR argument stays a string and a JSON null is not a VARCHAR |
| `PARSE_JSON(expr, 'd')` | last value of a duplicated key wins; `'s'` stays the default and an unknown parameter raises |
| `GET_PATH` `:` separator | `parse_path` treats `:` like `.`; `is_bare_key` therefore quotes a key that contains one, so `v:"a:b"` stays a literal key |
| `OBJECT_CONSTRUCT()` / `OBJECT_CONSTRUCT_KEEP_NULL()` | zero arguments give `{}` (a `Nullary` signature, like `ARRAY_CONSTRUCT()`) |
| Return types | `GET`/`GET_PATH`/`GET_IGNORE_CASE` → `VARIANT`, `TO_ARRAY` → `ARRAY`, `TO_OBJECT`/`OBJECT_DELETE`/`OBJECT_PICK`/`OBJECT_AGG` → `OBJECT`, including through a window function |
| `IS_DECIMAL`/`IS_DOUBLE` | widen towards the general numeric type, matching the docs' example table row for row |

Two cases the docs leave open, decided here and pinned by tests:

- `OBJECT_AGG` over a group with no rows returns `{}`, the choice `ARRAY_AGG`
  makes here for `[]`; `GROUP BY` over no rows returns no rows.
- `CHECK_JSON` reports the JSON parser's message (`EOF while parsing …`) rather
  than Snowflake's wording (`misplaced }, pos 32`); the documented *shape* — NULL
  when valid, a message when not — is preserved. An empty string counts as “no
  document” (`NULL`), consistent with `PARSE_JSON`.

### Remaining deviations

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
6. DataFusion requires unique projection expression names, so the same expression
   cannot be selected twice without aliases (this also applies to `SELECT 1, 1`).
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

### Review findings and their fixes

A code review of this implementation produced the following defects; all are
fixed and covered by tests.

| Finding | Fix |
| --- | --- |
| `NUMBER(p,s)` padding was unbounded in the exponent (a `1e999999999` literal allocated gigabytes) | `parse_decimal` rejects exponents that cannot fit the precision and short-circuits zero mantissas |
| Comparison coercion only wrapped bare string literals, so `v:a = <column>`, `= CAST(...)`, `IN (...)`, `LIKE` silently returned false | equality, `IN`, and `LIKE`/`ILIKE` are rewritten to `sf_json_eq` / `sf_json_text`, which compare the SQL operand as JSON |
| `FLATTEN` was rewritten only for `Statement::Query`, so `INSERT ... SELECT ... FLATTEN` failed | the rewriter is now a statement-level visitor, covering insert sources, unions, and nested subqueries |
| Non-literal bracket keys (`v["a"]`, `v[$1]`) were not rewritten and leaked a DataFusion `Colon` error | identifiers are treated as key names and dynamic keys dispatch to `get(value, key)` |
| `PARSE_JSON('null')::VARCHAR` returned the text `null` | `sf_json_text` maps JSON null to SQL NULL, and traversal now returns JSON null as a value (`TYPEOF` `NULL_VALUE`, `IS NULL` false) |
| The 128 MB per-value limit was documented but unenforced | enforced in `PARSE_JSON` and every constructor that emits a document |
| `SHOW COLUMNS IN TABLE <missing>` returned an empty result | explicit tables are resolved eagerly and raise `ObjectNotFound` |
| Every Delta table was opened twice at startup | discovery opens each table once and reuses its schema for `SnowflakeTable` |
| Invalid `MODE` silently defaulted to `BOTH`; `PATH => NULL` flattened the whole document | unknown modes raise an error; a NULL path matches nothing |
| `GET(v, -1)` clamped to index 0 | negative indexes are out of range and return NULL |
| `is_json_null_text` was dead code; integer casts saturated; `sf_cast_decimal` accepted non-constant precision | removed; out-of-range integer casts raise; precision/scale must be constants |
| `SHOW COLUMNS` ignored `LIMIT ... FROM` and emitted `null?` as text | sorted, `LIMIT ... FROM` honored, `null?` is BOOLEAN |

### Limits that were closed

- `FLATTEN` / `LATERAL FLATTEN` — implemented (Phase 6).
- Cast-name collisions — bare Snowflake casts compile to per-type functions
  (`sf_cast_number`, `sf_cast_double`, `sf_cast_integer`, `sf_cast_boolean`,
  `sf_cast_date`, `sf_cast_timestamp`), so `SELECT v:n::NUMBER, v:n::DOUBLE`
  works without aliases.
- JSON number fidelity — `serde_json`'s `arbitrary_precision` keeps the source
  lexeme, so a 30-digit integer survives storage, `TYPEOF`, and `::NUMBER`;
  `NUMBER(p,s)` casts scale the decimal text as an `i128` (`sf_cast_decimal`),
  rounding half away from zero.
- `SHOW COLUMNS` — implemented with the documented 12-column output and the
  `data_type` JSON payload (`{"type":"VARIANT","nullable":true}`, `FIXED` with
  precision/scale, `TEXT` with length/byteLength/fixed).
- `FLATTEN` with `TIMESTAMP_TZ` columns — the TZ context now looks through the
  derived levels introduced by the flatten rewrite, so per-row offsets survive.
