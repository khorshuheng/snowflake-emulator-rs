# String functions

What this emulator answers for Snowflake's `functions-string` surface, how the
layer is put together, and where it deliberately still differs. Every statement
here is either read off `docs.snowflake.com` (the page is named) or enforced by a
test; nothing is recalled.

Scope is the whole `functions-string` category — **85 rows / 84 functions / 91
callable names** — plus the neighbouring rows that produce or consume strings
(`TO_CHAR`, `TO_BINARY`, `LISTAGG`, `ARRAY_TO_STRING`, `EQUAL_NULL`, `RANDSTR`,
`PARSE_JSON`, …) and the 12 syntax/operator constructs, ≈131 callable names.
`SEARCH` and `SEARCH_IP` are excluded (they need analyzer and full-text-index
infrastructure, which is not a string problem) and `MD5_NUMBER` because Snowflake
documents it as obsoleted.

The emulator is pre-release with no deployed data, so Snowflake fidelity is the
only criterion: no compatibility with DataFusion's string semantics is preserved
where the two conflict.

## 1. How the layer is built

Three layers, and the split between them is the rule that keeps the layer honest:
a UDF never derives an index, and a rewrite never implements a function.

```
SQL text
  │  str_lex          re-encodes string literals for the AST → SQL text round trip
  ▼
sqlparser AST (SnowflakeDialect)
  │  str_rewrite      VisitorMut, dispatch on the uppercased name
  │     || / CONCAT        → sf_str_concat            (NULL poisoning)
  │     CHARINDEX          → POSITION
  │     LIKE/ILIKE/ANY|ALL → sf_str_like / OR-AND chains
  │     REGEXP_*           → arity normalised → sf_str_regexp_*
  │     SPLIT_TO_TABLE     → derived table (UNNEST), like FLATTEN
  │     EQUAL_NULL         → IS NOT DISTINCT FROM
  ▼
session context
  │  str_udf / str_codec / str_convert / str_misc / str_split / str_regexp
  │                        ScalarUDFImpl per function, registered as `sf_str_*`
  │                        function_type(name) → SnowflakeType   (§5)
  │  str_semantics         R1–R4 as pure functions, unit-tested on their own (§3)
  ▼
DataFusion builtins (UPPER, LOWER, TRIM, LPAD, RPAD, SPLIT_PART, REPLACE, …)
  ▼
Engine::result_columns → ResultColumn → service/encoding.rs (logicalType, charLength)
```

`str_semantics` is what makes 84 functions tractable instead of 84 special cases:
index resolution (R1), the parameter-string parser (R4), the delimiter-set
tokeniser. Each is a small pure function with its own unit tests, so every UDF is
a thin wrapper. A UDF that re-derives an index is a bug even when its index is
right today.

### 1.1 Naming: `sf_str_*`, never shadowing a builtin

| Option | Consequence |
|---|---|
| Register a UDF named `concat` that overwrites the builtin | One line, session-wide effect. Registration silently replaces, so it changes queries nobody reviewed. Some string behaviour never reaches the registry at all (`regexp_like` becomes a `RegexpMatch` operator; `\|\|` is a binary op), so the override would be partial and therefore inconsistent. |
| Register `sf_str_concat` and rewrite call sites in the AST | Precise, reviewable, no global effect, works for operator forms too. Costs one rewriter arm per affected function. |

The second is what the layer does. The `sf_` prefix also keeps our names visibly
distinct from `tz_udf`/`json_udf` in `EXPLAIN` output.

A function is written as a **UDF** when its call shape and semantics are
`name(args…)`; it is a **rewrite** when the problem is an operator, a reserved
word (`INSERT`), an arity the parser or planner rejects, a table-function shape,
or the NULL rule only `||`/`CONCAT` need. Anything already correct is left alone.

### 1.2 Where not to hook

Not `rewrite_session_functions`. It is quote-unaware (it corrupts
`SELECT 'NVL(' AS s`), it runs after `statement.to_string()` so every rewrite must
be re-parseable as raw text, and it is duplicated across call sites including the
insert path. New string rewrites go in the AST layer, where they are visited as
expressions.

## 2. The surface

Counted from the `functions-string` index table and its subcategory pages.

| Subcategory | rows | names | functions | notes |
|---|---|---|---|---|
| General manipulation | 30 | 32 | 30 | `CHAR`→`CHR`, `LEN`→`LENGTH` |
| Full-text search | 2 | 2 | 2 | out of scope |
| Case conversion | 3 | 3 | 3 | |
| Regular expression matching | 9 | 9 | **6** | `REGEXP_LIKE`/`REGEXP` alias `RLIKE`; `REGEXP_EXTRACT_ALL` aliases `REGEXP_SUBSTR_ALL` |
| Other matching / comparison | 16 | 17 | **15** | `SUBSTRING`→`SUBSTR`; `CHARINDEX`≡`POSITION` |
| Compression / decompression | 3 | 3 | 3 | |
| Encoding / decoding | 10 | 10 | 10 | |
| Cryptographic / checksum | 8 | 11 | 11 | incl. obsoleted `MD5_NUMBER` |
| Non-cryptographic hash | 2 | 2 | 2 | |
| Collation | 2 | 2 | 2 | |
| **in-scope total** | **85** | **91** | **84** | |
| AI / Cortex (excluded) | 31 | 31 | 31 | |

Alias collapses that create the row/name/function gaps:
`CHAR`→`CHR`, `LEN`→`LENGTH`, `SUBSTRING`→`SUBSTR`, `MD5_HEX`→`MD5`,
`SHA1_HEX`→`SHA1`, `SHA2_HEX`→`SHA2`, `REGEXP_EXTRACT_ALL`→`REGEXP_SUBSTR_ALL`,
`REGEXP_LIKE`→`RLIKE`, `REGEXP`→`RLIKE`, `CHARINDEX`→`POSITION`. Aliases are one
implementation with one test set, so 91 names collapse to 84 implementations and
alias behaviour cannot drift.

Neighbouring rows the layer owns because nothing else will: `TO_CHAR`,
`TO_VARCHAR`, `TO_BINARY`, `TRY_TO_BINARY`, `CAST`, `TRY_CAST`, `PARSE_JSON`,
`TRY_PARSE_JSON`, `PARSE_XML`, `TO_BOOLEAN`, `TRY_TO_BOOLEAN`, the
`TO_*`/`TRY_TO_*` date/time/numeric converters, `LISTAGG`, `ARRAY_TO_STRING`,
`EQUAL_NULL`, `RANDSTR`, `AS_CHAR`/`AS_VARCHAR`, `AS_BINARY`,
`IS_CHAR`/`IS_VARCHAR`/`IS_BINARY`, `DECODE`, `IFF`, `NVL2`, `NULLIF`,
`ZEROIFNULL`, `NULLIFZERO`, `FORMAT_STRING_TEMPLATE`. `COALESCE`, `NVL` and
`IFNULL` are the same call, and `engine/conditional_rewrite.rs` turns them into
the `CASE` chain they mean before this layer runs, because their result type is
resolved from the branches.

`ZEROIFNULL(x)` and `NULLIFZERO(x)` are written as the same `CASE`
(`CASE WHEN x IS NULL THEN 0 ELSE x END`, and `CASE WHEN x = 0 THEN NULL ELSE x
END`), which is what makes the answer keep the argument's own type: `ZEROIFNULL`
of a `NUMBER(5,2)` is a `NUMBER(5,2)` — the literal `0` is converted to it — and
of a `DOUBLE` a `DOUBLE`, as a live account reports
[`functions/zeroifnull`, `functions/nullifzero`]. It also inherits the planner's
refusal of a text or boolean argument, where a UDF would have to re-derive the
numeric type; the refusal is the planner's message rather than Snowflake's
`001044`, the same as every other name in this family.

Syntax and operator constructs with no function row: `''` doubling, backslash
escapes, `$$…$$` dollar quoting, `VARCHAR(n)`/`CHAR(1)` defaults and the 128 MB /
64 MB caps, `||`, `[NOT] LIKE|ILIKE|RLIKE|REGEXP … ESCAPE`, `LIKE ANY|ALL`,
`ILIKE ANY`, `COLLATE '<spec>'`, `POSITION(x IN y)`, `HASH(*)` wildcard with
`ILIKE`/`EXCLUDE`, and `expr::type`.

## 3. The four mechanical rules

Snowflake's divergences from Postgres are not 84 independent quirks; they are four
rules applied consistently, and they live in `str_semantics` so they exist exactly
once.

**R1 — indexing.** Positions are 1-based. `0` is coerced to `1`. A negative
position counts *back from the end* (`functions/substr`). A negative *length*
returns the empty value — not an error, and not "everything but the last N"
[`functions/substr`, `functions/left`, `functions/right`, `functions/split_part`].

**R2 — `''` is a value, not NULL.** Empty-string inputs flow through and produce
empty-string results; they do not become NULL, and NULL does not become `''`.
Some functions still have a defined answer for the empty case (§4.7).

**R3 — search functions return `0`, not NULL.** `POSITION`, `CHARINDEX`,
`REGEXP_INSTR` and friends return `0` for "not found" and `1` for an empty needle;
only the extraction functions (`REGEXP_SUBSTR`) return NULL
[`functions/charindex`: "If the string or binary value is not found, the function
returns `0`" / "If the first argument is empty … returns `1`"].

**R4 — POSIX ERE with positional knobs.** Patterns are POSIX extended regular
expressions: no non-greedy quantifiers, no backreferences *in patterns*. Behaviour
is steered by the `parameters` string (`c i m s e` — **`g` is not a Snowflake
flag**), by `occurrence` (`0` means *all*), and by `group_num`
[`functions-regexp`, `functions/regexp_replace`, `functions/rlike`].
`RLIKE`/`REGEXP_LIKE`/`REGEXP` additionally anchor at both ends;
`REGEXP_INSTR`/`REGEXP_SUBSTR` do not [`functions/rlike` §Usage notes].

## 4. Semantics that bite

The dangerous band is not the missing function; it is the call where wiring up the
builtin *works* and returns a wrong answer silently.

| # | Behaviour | Builtin, where one exists | Snowflake |
|---|---|---|---|
| 1 | `SUBSTR(s, -2, 3)` | postgres rule: `start-1` clamped to 0 → `''` | counts back from end → `'ef…'` |
| 2 | `SUBSTR(s, 1, -1)` | exec error `negative count not allowed` | `''` |
| 3 | `SUBSTR(s, 0, k)` | `start-1 = -1` clamped to 0 → same as start 1 | treated as `1` — **same result, different reason** |
| 4 | `LEFT(s, -2)` / `RIGHT(s, -2)` | `'abc'` (all but last 2) | `''` [`functions/left`] |
| 5 | `TRIM(s)` / `LTRIM(s)` / `RTRIM(s)` | ASCII space only | space only — **already correct** [`functions/trim`] |
| 6 | `TRIM(s, chars)` | character *set* | character *set* — **already correct** |
| 7 | `LPAD/RPAD(s, n, fill)` | truncates when `n < len`, cyclic fill, `n<0`/`n=0` → `''`, empty fill → `s` | same [`functions/lpad`]; negative `n` **undocumented (§7)** |
| 8 | `CONCAT('a',NULL,'b')` | `'ab'` — nulls skipped | `NULL` [`functions/concat`] |
| 9 | `CONCAT_WS('-','a',NULL)` | `'a'` | `'a'` — **same** (only a NULL *separator* yields NULL) [`functions/concat_ws`] |
| 10 | `a \|\| b` with NULL | NULL | NULL — **same** |
| 11 | `INITCAP(s)` | every non-alphanumeric is a boundary | 30-character punctuation+whitespace set; `'` and `&` differ [`functions/initcap`] |
| 12 | `INITCAP(s, delims)` | no such form | 2nd arg overrides the set; `''` disables all delimiters |
| 13 | `REGEXP_REPLACE(s,p,r)` | replaces the **first** match unless `flags == "g"` | `occurrence` default `0` = replace **all** [`functions/regexp_replace`] |
| 14 | `REGEXP_REPLACE` arity | 3–4 args | 6: `(s, p, r [, position [, occurrence [, parameters]]])` |
| 15 | `RLIKE('ABC','ABC')` | unanchored `is_match` | anchored `^(?:ABC)$` [`functions/rlike`] |
| 16 | regex `parameters` | `c`/`e` are invalid Rust flags → compile error; `g` rejected for `count`/`instr` | `c i m s e`; `g` is not a Snowflake flag |
| 17 | `REGEXP_INSTR` 5th/7th arg | integer `endoption`, `subexpr` | `option` (`'d'`/`'i'`), `group_num` |
| 18 | `REGEXP_SUBSTR` / `_ALL` | absent | 6 args, `group_num`, NULL resp. `[]` on no match |
| 19 | `POSITION` not found | `0` — **same** | `0` |
| 20 | empty needle to `POSITION`/`CHARINDEX` | `strpos` returns 1 | `1` — **same** [`functions/charindex`] |
| 21 | `CHARINDEX` | not registered | alias of `POSITION` |
| 22 | `STARTSWITH`/`ENDSWITH` | registered as `starts_with`/`ends_with` | no underscore; empty-needle behaviour **undocumented (§7)** |
| 23 | `LIKE` default escape | parser-configured (`\`) | **no default escape character** [`functions/like` §Usage notes] |
| 24 | `LIKE` `%` vs `\n` | `%` matches newline | `%` matches newline — **same** |
| 25 | `SPLIT(s, '')` | (no `split` at all) | returns `[s]`, unsplit [`functions/split`] |
| 26 | `SPLIT_PART(s,d,-1)` | negative index from end (`rsplit_nth`) | same — **already correct** [`functions/split_part`] |
| 27 | `LENGTH`/`POSITION`/`ASCII` return type | `Int32` for `Utf8`, `Int64` for `LargeUtf8` | `NUMBER(38,0)` |
| 28 | `LENGTH`/`BIT_LENGTH`/`OCTET_LENGTH` on BINARY | type-resolution failure (string-only signature) | accepted; counts bytes/bits |
| 29 | `TRANSLATE` `to` longer than `from` | silently truncates | errors — **undocumented (§7)** |
| 30 | `CHR` argument type | `Int64` only | any numeric |
| 31 | `CONTAINS`/`STARTSWITH`/`ENDSWITH` with `''` | `contains` returns true | docs silent (§7) |
| 32 | `HASH` on NULL | absent | never NULL (hash of the NULL type marker) |
| 33 | `LISTAGG` over all-NULL | absent | `''`, not NULL [`functions/listagg`] |
| 34 | UUID | `uuid()` = v4 only | `UUID_STRING()` v4 **and** v5 (`namespace, name`) |
| 35 | `VARCHAR(n)` overflow | no enforcement anywhere | error 100078, never truncation [`sql-reference_data-types-text`] |
| 36 | `CHAR(n)` | treated as `VARCHAR(n)` | **never space-padded** — a documented deviation from the SQL standard |

### 4.1 The substring family

Three traps, all in R1: a negative start counts from the end, `0` becomes `1`, and
a negative length yields `''`. DataFusion's `get_true_start_end` implements the
*Postgres* rule (`substr('abc', -3, 6)` = `'ab'`), which gives the right answer
for `start = 0` and the wrong one for every negative start. `LEFT`/`RIGHT` are a
separate bug: DataFusion drops the last `|n|` characters where Snowflake returns
`''` [`functions/left`: "If the length is a negative number, the function returns
an empty string"].

### 4.2 Padding and trimming

`TRIM`/`LTRIM`/`RTRIM` are Snowflake-correct as builtins: the 1-arg form trims
`' '` only and the 2-arg form treats its second argument as a character *set*.
Snowflake explicitly notes that `' '` does not remove other whitespace and that
`' $.'` removes blanks, `$` and `.` [`functions/trim`]. `LPAD`/`RPAD` are also
correct for truncation, cyclic fill, empty fill and `n <= 0`. The work in this
family is `LEFT`/`RIGHT` with a negative length and `RTRIMMED_LENGTH` — *not* the
trim functions, which an intuitive "fix the whitespace" change would break.

### 4.3 Case conversion

`UPPER`/`LOWER` are builtins and correct. `INITCAP` needs its own implementation:
Snowflake's default separator set is
`<whitespace> ! ? @ " ^ # $ & ~ _ . : ; + - * % / | \ [ ] ( ) { } < >`, the 2-arg
form *overrides* that set, and `INITCAP(s, '')` ignores all delimiters
[`functions/initcap`]. The builtin treats any non-alphanumeric as a boundary, so
`'a-b'` agrees by luck while `"o'neil"` and `'a&b'` do not.

### 4.4 NULL poisoning

`CONCAT` is the one commonly-used function where "just delegate" is actively
wrong, and wrong in the most expensive direction: it looks right in every test
that does not use NULL. Snowflake returns NULL if *any* argument is NULL; the
builtin skips NULL arguments. `CONCAT_WS` and `\|\|` already match. Because `\|\|`
is a binary operator rather than a function call, the fix has to rewrite both
forms.

### 4.5 Regular expressions

Four things separate a working implementation from a correct one:

1. **Anchoring** — `RLIKE`/`REGEXP_LIKE`/`REGEXP` wrap the pattern in `^(?:…)$`;
   `REGEXP_INSTR`/`REGEXP_SUBSTR`/`REGEXP_SUBSTR_ALL`/`REGEXP_COUNT` do not
   [`functions/rlike`, `functions/regexp_like`].
2. **`occurrence`** — `0` (the default) means *all* for `REGEXP_REPLACE`, and
   1-based "which match" for `REGEXP_INSTR`/`_SUBSTR`.
3. **`parameters`** — `c` (case-sensitive, the default), `i`, `m`, `s`, `e`
   (extract), each translated to a Rust regex flag or dropped. `g` is not a
   Snowflake flag and must not be introduced.
4. **`group_num`** — `REGEXP_SUBSTR(..., group_num)` extracts a capture group; an
   invalid group returns NULL.

The builtin `regexp_replace` gets 1 and 2 wrong and takes 3 args instead of 6; its
`regexp_instr` has incompatible 5th/7th arguments; `regexp_substr` does not exist.
The engine stays the `regex` crate (POSIX-ERE compatible enough), but flag
translation and arity normalisation are ours.

### 4.6 The LIKE family

`LIKE` has **no default escape character** in Snowflake [`functions/like`], a
genuine divergence from the Postgres/DataFusion default of backslash; `ESCAPE`
must be explicit. `ILIKE` has no builtin function (only a case-insensitive flag
path). `LIKE ANY (…)`, `LIKE ALL (…)` and `ILIKE ANY (…)` accept a parenthesised
list or a single-row subquery and desugar to `OR`/`AND` chains.

### 4.7 Search predicates and empty needles

R3 says search functions return `0`, not NULL, and `1` for an empty needle
[`functions/charindex`]. Four functions need a documented answer for the empty
case — `CONTAINS('abc','')`, `STARTSWITH('abc','')`, `ENDSWITH('abc','')`,
`POSITION('','abc')` — and the first three are undocumented, so §7 records them
as open.

### 4.8 The split family

Four models coexist and must not be collapsed into one:

| function | delimiter meaning | empty input | empty delimiter |
|---|---|---|---|
| `SPLIT(s, d)` | whole string | `['']` | `[s]` (unsplit) |
| `SPLIT_PART(s, d, n)` | whole string | `''` | postgres-style whole-string |
| `SPLIT_TO_TABLE(s, d)` | whole string | 1 row, `VALUE=''` | — |
| `STRTOK(s [, d [, n]])` | character **set**, default `' '` | NULL | — |
| `STRTOK_TO_ARRAY(s [, d])` | character set | `[]` | — |
| `STRTOK_SPLIT_TO_TABLE` | character set | **0 rows** (differs from `SPLIT_TO_TABLE`) | — |

`STRTOK` never emits empty tokens; `SPLIT` does.

### 4.9 Length and BINARY

`LENGTH`/`CHAR_LENGTH` count characters; `OCTET_LENGTH`/`BIT_LENGTH` count
bytes/bits; all four accept BINARY in Snowflake and count bytes. All four have
string-only signatures in DataFusion, and `character_length` returns `Int32` for
`Utf8`, which the emulator stores because `map_string_types_to_utf8view = false`.
Snowflake reports `NUMBER(38,0)`.

### 4.10 Encoding, hashing, compression

Self-contained, but with framing traps that are easy to get wrong in one direction
only:

- `MD5`/`SHA1`/`SHA2` return **hex VARCHAR** (`MD5_HEX`, `SHA1_HEX`, `SHA2_HEX`
  are aliases); `MD5_BINARY`/`SHA1_BINARY`/`SHA2_BINARY` return raw BINARY. The
  builtin `sha1`/`sha2` return BINARY and `md5` returns lowercase hex.
- `SHA2` takes `digest_size` ∈ {224, 256, 384, 512}, default 256.
- `MD5_NUMBER_LOWER64`/`UPPER64` reinterpret digest bytes as an **unsigned**
  64-bit integer; `MD5_NUMBER` is obsoleted.
- `HASH` is Snowflake's own 64-bit algorithm (type-aware and order-sensitive
  across arguments; `HASH(*)` expands the visible columns in order and accepts
  `ILIKE`/`EXCLUDE` in the SELECT list or GROUP BY), returns `NUMBER(19,0)`, never
  returns NULL, and is documented as unstable across type changes.
- `BASE64_ENCODE(input [, max_line_length [, alphabet]])` — three args with a
  custom alphabet; `to_base64` has one.
- `HEX_ENCODE(input [, case])` where `case` accepts only `0`/`1` and errors
  otherwise; `HEX_DECODE_STRING` returns VARCHAR, `HEX_DECODE_BINARY` returns
  BINARY; the four `TRY_*` variants return NULL instead of raising.
- `COMPRESS(input, method)` with method `SNAPPY|ZLIB|ZSTD|BZ2[ (level)]`, level
  `0` = codec default, case-insensitive; `DECOMPRESS_BINARY` ignores the level;
  `DECOMPRESS_STRING` hex-decodes BINARY input silently.

### 4.11 Conversion and `VARCHAR(n)`

`TO_CHAR`/`TO_VARCHAR` is the largest item in the surface: the `format` argument
means different things for date/time, numeric and binary input, and for VARIANT
input the function serialises the document. The emulator rewrites
`TO_CHAR`/`TO_VARCHAR` to `sf_tz_to_char` when the argument is timestamp-shaped,
with a 9-token format subset, and `json_rewrite` handles the VARIANT case
(`sf_json_text`). A numeric argument without a format model works; fixed-position
numeric pictures use the same element subset as `TO_NUMBER` (see
`docs/number-functions.md` §4.4b), and an unsupported numeric format element is
rejected by name rather than ignored. A binary argument renders
through `dt_format::BinaryOutput` — `HEX` (uppercase, the documented default
when no format is given) or `BASE64` (standard, padded) — the same encoder the
SQL API's text rowset uses, so a `BINARY` column reads the same in a result and
through `TO_VARCHAR`. `UTF-8` is refused by name: it converts text *into*
BINARY, and not every BINARY value is valid UTF-8
[`sql-reference/binary-input-output`]. The default is the documented `HEX`, not
the session's `BINARY_OUTPUT_FORMAT`, for the reason
`docs/date-time-functions.md` §"Format parameters" gives for the date/time
defaults.

`CAST(x AS BINARY)` and `x::VARBINARY` route through the same conversion:
`cast_rewrite` lowers the cast to `sf_str_to_binary` (so `CAST(NULL AS BINARY)`
and an already-binary operand pass through), `HEX` input ignores whitespace and
malformed text answers `100115 (22000)`, and a `BINARY(n)` target adds
`sf_str_check_binary_length`, which keeps the declared length for metadata and
raises `100145 (22000)` when the bytes are longer than `n`.

`VARCHAR(n)` and its synonyms keep their declared length on a cast: `STRING(n)`,
`TEXT(n)`, `VARCHAR2(n)` and `NVARCHAR2(n)` map through the same
`sf_str_check_length` guard, `NCHAR` is `CHAR` (length 1 by default) and
`NCHAR VARYING` is normalized to `VARCHAR` before parsing. A strict cast raises
100078 on overflow and never truncates; `CHAR(n)` is *not* space-padded
[`sql-reference_data-types-text`].

## 5. Result metadata and `VARCHAR(n)`

`cursor.description` and `SYSTEM$TYPEOF` read the declared result type from
`stmt_columns::declared_expression`, which consults the function type tables and
the text-length rules. A declared bare `VARCHAR` column keeps Snowflake's 16 MB
DDL default (`VARCHAR(16777216)`); a text expression whose length is not derived
reports the 128 MB maximum (`VARCHAR(134217728)`), and a bounded `VARCHAR(n)` /
`CAST(x AS VARCHAR(n))` carries its own length. `CHAR(n)` maps to
`Text { length: Some(n) }` and is **not** space-padded.

`SnowflakeType::Text { length }` is preserved through DDL, `DESCRIBE` and
`INFORMATION_SCHEMA`, and writes enforce a declared length with `100078` rather
than truncating. A computed expression's wire maximum does not become a stored
column width: `CREATE TABLE … AS SELECT` and view column declarations keep the
16 MB default unless the query names an explicit `VARCHAR(n)` or the source is
a declared column that carries its own length.

## 6. Deviations from Snowflake

Keeping this list exact is the point of the file: a deviation that is written down
is a decision, and one that is not is a bug waiting to be reported.

1. `BINARY` arguments are rejected by these UDFs; Snowflake accepts them for
   `SUBSTR`, `LEFT`, `RIGHT`, `INSERT`, `LENGTH`, `TRIM`.
2. A non-whole-number `NUMBER`/`DECIMAL` used as a position is an error rather
   than being truncated; a whole-number decimal is a valid position.
3. `INSERT` clamps like a live account for a position at or before the first
   character and for a length past the end, but **not** for a *negative* length
   with `pos ∈ {0,1}`: live answers `'X'` for `INSERT('abc',1,-5,'X')` where this
   returns `'Xabc'`. `pos ≥ 2` matches, and a negative length is not a documented
   input.
4. Tagged dollar quotes (`$tag$…$tag$`) are accepted; Snowflake documents only
   `$$…$$`.
5. A malformed unicode escape (`\u` with fewer than four hex digits) consumes the
   hex digits it finds instead of raising; a surrogate code point falls back to the
   literal letter.
6. Patterns are POSIX-ERE-compatible in practice (the `regex` crate), but patterns
   Snowflake rejects (non-greedy quantifiers) are accepted rather than refused.
7. `LIKE ANY (subquery)` is left unrewritten: the planner rejects it rather than
   this layer expanding a subquery into an `OR` chain.
8. `SPLIT`/`SPLIT_PART` accept a column separator where Snowflake requires a
   constant, and an omitted separator is an error rather than a parse failure.
9. `ARRAY_TO_STRING` reads the emulator's JSON-text ARRAY representation, so it
    cannot see JSON `undefined` elements (the documented `ARRAY_CONSTRUCT(NULL)`
    deviation).
10. `MD5_NUMBER_LOWER64`/`UPPER64` reinterpret the digest as an unsigned 64-bit
    value; above 2^63-1 the emulator's `Int64` carries it negative.
11. `HASH` is self-consistent and follows Snowflake's documented equality
    families (equal NUMBER/FLOAT spellings including scalar values inside a
    VARIANT, equal TIMESTAMP_TZ instants, plus the live BOOLEAN-as-NUMBER and
    VARCHAR/BINARY raw-bytes equalities) and argument order, but is not
    bit-compatible with Snowflake's unpublished algorithm.
12. `RANDSTR` is deterministic per `gen` (xorshift) rather than reproducing
    Snowflake's MT19937-64 sequence.
13. `PARSE_URL.port` is text, and `PARSE_IP` implements the documented key set
    (family, ip_type, host, ip_fields, ranges, `hex_ipv6`) but not
    `entity_analyzer`-based fields.
14. `TO_CHAR` supports fixed-position numeric format models in the element
    subset described by `docs/number-functions.md` §4.4b; an unsupported model
    element is rejected with a clear error rather than silently ignored.
    `CAST(x AS NUMBER(p,s))` is supported through `cast_rewrite`, so a cast
    decimal formats with its scale intact.
15. `LISTAGG` supports `DISTINCT` and `WITHIN GROUP (ORDER BY …)`; `ON OVERFLOW`
    is not modelled.
16. `HASH_AGG` is self-consistent (item 11) and reports `0` for an empty group.
17. `CAST` to a `NUMBER`/`VARCHAR2`-style name maps to the nearest Arrow type;
    Snowflake's precision/scale *limits* are not enforced beyond `DECIMAL`'s.
18. `deltalake` renders its write-path errors as `DeltaTableError::Generic(String)`,
    so a typed error cannot survive `INSERT … SELECT`; the 100078 mapping there
    falls back to Snowflake's own message, pinned by a wire test. Fixing it means
    owning the write execution instead of delegating to the Delta provider.
19. The typed `IS_*`/`AS_*` family over `VARIANT` reads the cast-derived type
    tag and does not convert between tags; `TIMESTAMP_LTZ` and `TIMESTAMP_TZ`
    share one tag (and one Arrow type), so both predicates answer alike and
    `TYPEOF` reports `TIMESTAMP_TZ`. An untagged JSON string is never typed.
    See `docs/semi-structured-types.md`.
20. `FORMAT_STRING_TEMPLATE` supports positional placeholders and escaped braces;
    format specifications (`{:…}`) are rejected rather than ignored.
21. A format model supports `YYYY YY MM DD HH24 HH12 HH MI SS FF3/6/9 MON MONTH
    AM/PM` tokens plus literal separators; an unsupported alphabetic token errors
    by name.
22. Collation is *accepted* only for the binary/case-sensitive specs. Case- or
    accent-insensitive collations raise rather than silently comparing bytes, so a
    query that needs them fails instead of returning wrong results.
23. Numeric format models cover the fixed-position `TO_CHAR` subset and the
    `TO_NUMBER` subset described in `docs/number-functions.md` §4.4b and the
    known-limits table; elements outside those subsets are rejected with a clear
    error.
24. `\xhh` and `\ooo` are read as code points, not bytes: the docs call them
    ASCII byte values, and an escape above 127 here produces U+0080–U+00FF rather
    than a raw byte that would leave the value invalid UTF-8.

## 7. Not yet settled

Each of these is a place where Snowflake's documentation is silent, so the answer
is a decision to take (ideally against a live account) rather than a fact to read.

1. **`LPAD`/`RPAD` with a negative length** — the page says "specify a length
   greater than or equal to zero" without stating the result. The builtin returns
   `''`; the emulator keeps that.
2. **`TRANSLATE` with `to` longer than `from`** — Snowflake is documented to
   error; the builtin truncates. Which one the emulator answers is undecided.
3. **Empty needle** to `CONTAINS`/`STARTSWITH`/`ENDSWITH` — undocumented.
4. **`STARTSWITH`/`ENDSWITH` empty-needle** and the missing underscore in the
   builtin's registration are the same open question.

## 8. Test coverage

The layer is covered at three levels, and a new behaviour belongs at the lowest
one that can observe it:

- **`str_semantics`** — R1–R4 as unit tests, so a rule is tested once rather than
  through each of the 84 functions.
- **`tests/it/functions.rs`** — the SQL-level answers, one table entry per case.
  This is where a new expected value goes.
- **`tests/connector/test_string_functions.py`** — the wire half: `charLength`,
  `logicalType` and the Arrow schema, which an in-process test cannot see.

A literal also crosses the AST → SQL-text boundary on its way to the planner, in
two steps: `render` re-encodes a value `Display` cannot write back — a value holding
a quote directly after a backslash, or two adjacent quotes, is written as a
dollar-quoted literal, because `EscapeQuotedString` leaves both pairs single on the
assumption they are already escaped — and `escape_quoted` doubles the backslashes
`Display` leaves raw. The same boundary carries a double-quoted identifier: a name
holding adjacent quotes is pre-encoded to the run `Display` writes as the doubled
quotes the parser folds back, since an identifier has no dollar-quoted form and
`escape_quoted` only handles the single quote after a backslash. Every boundary
takes all of it, including the ones a builder assembles itself (a view's stored
body, the query `UPDATE … FROM` and `MERGE` plan, a `MATCH_RECOGNIZE` projection),
and generated SQL names go through `ident::quoted_sql` rather than
`quote(name).to_string()`; a site that collects `to_string()` instead hands the
planner text whose escapes decode a second time. `str_lex` pins the re-encoding and
`Display`'s own convention (with the real `Display`, not a model of it),
`json_rewrite` checks that a path segment decodes back to the key it was built
from, and `tests/it/functions.rs` holds the SQL-level shape plus the same statement
through `CREATE TABLE AS`, which crosses that boundary twice.

## 9. Pitfalls a change here must not repeat

1. **Wrapping a correct builtin.** `TRIM`, `LPAD`, `SPLIT_PART` and `CONCAT_WS`
   already match Snowflake. A rewrite that "makes them Snowflake-like" removes
   correct behaviour (see §4.2).
2. **Fixing NULL by shadowing.** A registered UDF named after a builtin changes
   every query in the session and cannot cover `\|\|` at all (§1.1).
3. **Adding to the text layer.** `rewrite_session_functions` is quote-unaware and
   runs on re-parsed text (§1.2).
4. **Re-deriving an index in a UDF.** The rule lives in `str_semantics`; a second
   copy is a bug even when both answers agree today.
5. **Trusting the builtin's return type.** `LENGTH` is `Int32` on the wire where
   Snowflake reports `NUMBER(38,0)` (§4.9).
6. **Rendering an AST node with `to_string()` where the planner will parse it.**
   `EscapeQuotedString` leaves a quote single when it follows a backslash or when
   the next character is another quote, taking both pairs for escapes that are
   already there. So `\'` is also the text of a value ending in a backslash, and
   `''` is also one quote — neither can be told apart from the text, so a literal
   holding either pair must be dollar-quoted before it is rendered. `render` does
   that and then escapes the text, which is why every builder that puts an
   expression into SQL text — a view body, the `UPDATE … FROM` and `MERGE`
   queries, a `MATCH_RECOGNIZE` projection — calls it instead of `to_string()`.
   A rewrite that builds a *value* may put either pair in a literal; a rewrite
   that quotes a key into a path still prefers the character the value does not
   hold (`json_rewrite::push_key` writes `["a'b"]` rather than `['a\'b']`), which
   keeps the path readable without relying on the escape. A quoted *identifier*
   has no dollar-quoted form, so `QuotedIdentifiers` pre-encodes its quote runs
   before `Display` runs and `ident::quoted_sql` does the same for generated SQL;
   `SELECT 1 AS "a""""b"`, a table or column, and a view body keep `a""b`.

