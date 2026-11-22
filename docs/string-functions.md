# String functions: the full Snowflake string surface

Research + implementation plan for making this emulator answer every Snowflake
string-related function correctly.

Sources and evidence markers used throughout:

- **[code]** — verified by reading this repository (file:line given).
- **[df]** — verified by reading the vendored DataFusion 55.2.0 source
  (`~/.cargo/registry/src/*/datafusion-functions-55.2.0/src`, abbreviated `DF/`).
- **[docs]** — verified on `docs.snowflake.com` (page named; every page cited here
  was fetched and read, not recalled).
- **[inferred]** — reading off doc examples/implications, not a stated rule.
- **[open]** — not settled by the docs; needs a decision or a live probe.

Scope. The whole `functions-string` category is in scope (**85 rows / 84 distinct
functions / 91 callable names**), plus the ~20 neighbouring rows that produce or
consume strings (`TO_CHAR`, `TO_BINARY`, `LISTAGG`, `ARRAY_TO_STRING`,
`EQUAL_NULL`, `RANDSTR`, `PARSE_JSON`, …) and the 12 syntax/operator constructs.
That is **≈131 callable names**. Three are deliberately excluded: `SEARCH` and
`SEARCH_IP` (need analyzer + full-text index infrastructure, i.e. not a string
function problem) and `MD5_NUMBER` (documented as obsoleted).

The headline finding, and the reason this document leads with semantics rather
than a function list:

| implementation strategy | count | share |
|---|---|---|
| maps straight onto a DataFusion built-in | 10 | 9.7% |
| **maps onto a built-in but with different semantics** | 22 | 21.4% |
| needs a custom UDF | 54 | 52.4% |
| needs an AST rewrite / aggregate / table function / operator | 14 | 13.6% |
| out of scope | 3 | 2.9% |

Only ~10% of the surface is a one-line mapping. The 21% in the middle column is
the dangerous band: those are the calls where the obvious wiring *works* and
returns a wrong answer, silently, in every downstream test.

The emulator is pre-release with no deployed data, so — exactly as with the
semi-structured types — Snowflake fidelity is the only criterion. No
compatibility constraint applies to choosing names, error behaviour, or which
built-ins get overridden.

---

## 1. Where the emulator stands today

### 1.1 Existing pieces [code]

| Piece | Location |
|---|---|
| Session/context construction, `datafusion.sql_parser.dialect = snowflake` | `crates/snowflake-emulator/src/engine/session.rs:108-144` |
| UDF registration (only two modules today) | `engine/session.rs:136-142` |
| `tz_udf` — 12 scalar UDFs, the tightest `ScalarUDFImpl` template | `engine/tz_udf.rs:1-625` |
| `json_udf` — 43 scalar UDFs + `function_type()` provenance map | `engine/json_udf.rs:127-150`, `:1306-1352` |
| AST rewrite pattern (`VisitorMut::post_visit_expr`) | `engine/json_rewrite.rs:60-79` |
| Name-keyed AST function dispatch (closest analogue for string rewrites) | `engine/tz_rewrite.rs:377-461` |
| Derived-table rewrite (model for `SPLIT_TO_TABLE`) | `engine/flatten_rewrite.rs:104`, `:458-478` |
| Late, unquoted SQL-text rewrite pass | `engine/mod.rs:2283-2315` |
| Pre-parse literal normalisation (quote-aware scanners) | `engine/mod.rs:1729-1853`, `:1855-1987` |
| `SnowflakeType::Text { length }` and `DEFAULT_VARCHAR_LENGTH` | `model/types.rs:5`, `:43-59`, `:104-118` |
| `ResultColumn` wire metadata (`wire_type`, `length`, `charLength`) | `model/types.rs:580-641`, `service/encoding.rs:36-58` |
| End-to-end pytest over the real wire protocol | `tests/connector/conftest.py:28-82` |

### 1.2 Behavioural baseline today [code]

A case-insensitive grep of the whole crate for `UPPER LOWER SUBSTR SUBSTRING TRIM
LPAD RPAD SPLIT REGEXP LIKE CONCAT LENGTH TO_CHAR TO_VARCHAR INITCAP REPLACE LEFT
RIGHT POSITION CHARINDEX SPLIT_PART` returns **four** non-comment hits:
`TO_CHAR`/`TO_VARCHAR` in `engine/tz_rewrite.rs:445`, a `LIKE` in a
`json_rewrite` unit test, and `NVL(`→`COALESCE(` in `engine/mod.rs:2297`.

**There is no string-function layer at all.** Every string call is whatever
DataFusion's builtin registry resolves the name to.

| Operation | Current outcome | Cause |
|---|---|---|
| `SELECT UPPER('a')` | works | `DF/string/upper.rs` |
| `SELECT TRIM(' a ')` | works, and correctly trims **space only** | `DF/string/common.rs:150-165` |
| `SELECT LPAD('ab',5,'xy')` | works, incl. truncation and negative length | `DF/unicode/lpad.rs:380-455` |
| `SELECT SUBSTR('abcdef',-2,3)` | returns `''`; Snowflake returns `'ef'` | `DF/unicode/substr.rs:169-221` |
| `SELECT SUBSTR('abc',1,-1)` | exec error `negative count not allowed` | `DF/unicode/substr.rs:175-179` |
| `SELECT LEFT('abcde',-2)` | `'abc'`; Snowflake returns `''` | `DF/unicode/left.rs:157-165` |
| `SELECT CONCAT('a',NULL,'b')` | `'ab'`; Snowflake returns `NULL` | `DF/string/concat.rs:136-160` |
| `SELECT REGEXP_REPLACE('aaa','a','b')` | `'baa'`; Snowflake returns `'bbb'` | `DF/regex/regexpreplace.rs:533-540` |
| `SELECT RLIKE('ABC','ABC')` | unanchored match; Snowflake anchors both ends | `DF/regex/regexplike.rs:211-226` |
| `SELECT STARTSWITH('abc','a')` | `No function matches 'startswith'` | registered as `starts_with` |
| `SELECT CHARINDEX('b','abc')` | `No function matches 'charindex'` | no registration |
| `SELECT SPLIT('a,b',',')` | `No function matches 'split'` | no registration (DF has `split_part` only) |
| `SELECT REGEXP_SUBSTR(...)` | `No function matches` | no registration |
| `SELECT INITCAP('o''neil')` | `'O'neil'` by accident of the boundary rule; `INITCAP('a-b')` gives `'A-B'` | `DF/unicode/initcap.rs:279-305` |
| `SELECT LENGTH('abc')` | `Int32` on the wire; Snowflake reports `NUMBER(38,0)` | `DF/utils.rs:74-75`, `types.rs:591-641` |
| `SELECT UPPER('a')` metadata | `charLength: 0` in the Arrow field metadata; Snowflake reports `16777216` | `service/encoding.rs:51`, §7 |

### 1.3 Structural findings that constrain the design [code]

1. **`register_udf` overwrites.** `datafusion-55.2.0/src/execution/context/mod.rs:1634-1637`
   discards the previous registration, so registering a UDF named `concat` or
   `substr` silently shadows the built-in for the whole session. That is the
   cheapest route to Snowflake semantics and also the most dangerous, because it
   changes every query at once and some string behaviour never reaches the UDF
   registry at all (`regexp_like` is simplified to a `RegexpMatch` binary
   operator at `DF/regex/regexplike.rs:211-226`; `||` is a binary op).
2. **The AST-rewrite layer already exists and is the right shape.**
   `tz_rewrite::rewrite_function` (`engine/tz_rewrite.rs:377-461`) dispatches on
   the uppercased function name and returns `Option<Expr>`; `json_rewrite` and
   `flatten_rewrite` use the same `VisitorMut` skeleton.
3. **`rewrite_session_functions` is a trap.** `engine/mod.rs:2283-2315` is a raw,
   non-quote-aware substring replace duplicated across three call sites. It
   already corrupts `SELECT 'NVL(' AS s`. Any new string rewrite added there
   inherits that bug; use the AST layer instead.
4. **Result metadata has no string arm.** `declared_expression`
   (`engine/mod.rs:716-741`) consults only `json_udf::function_type`, so string
   function output always falls back to `ResultColumn::from_arrow` →
   `wire_type = "text"`, `length = None`. See §7.

---

## 2. The surface

Counted from the `functions-string` index table and its subcategory pages [docs].

| Subcategory | rows | distinct names | distinct functions | notes |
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
`REGEXP_LIKE`→`RLIKE`, `REGEXP`→`RLIKE`, `CHARINDEX`→`POSITION` [docs].

Neighbouring rows (~20, ~40 names) that a string layer must own because nothing
else will: `TO_CHAR`, `TO_VARCHAR`, `TO_BINARY`, `TRY_TO_BINARY`, `CAST`,
`TRY_CAST`, `PARSE_JSON`, `TRY_PARSE_JSON`, `PARSE_XML`, `TO_BOOLEAN`,
`TRY_TO_BOOLEAN`, the `TO_*`/`TRY_TO_*` date/time/numeric converters,
`LISTAGG`, `ARRAY_TO_STRING`, `EQUAL_NULL`, `RANDSTR`, `AS_CHAR`/`AS_VARCHAR`,
`AS_BINARY`, `IS_CHAR`/`IS_VARCHAR`/`IS_BINARY`, `DECODE`, `IFF`, `NVL`, `NVL2`,
`IFNULL`, `NULLIF`, `COALESCE`, `FORMAT_STRING_TEMPLATE`.

Syntax/operator constructs with no function row: `''` doubling, backslash
escapes, `$$…$$` dollar quoting, `VARCHAR(n)`/`CHAR(1)` defaults and the 128 MB /
64 MB caps, `||`, `[NOT] LIKE|ILIKE|RLIKE|REGEXP … ESCAPE`, `LIKE ANY|ALL`,
`ILIKE ANY`, `COLLATE '<spec>'`, `POSITION(x IN y)`, `HASH(*)` wildcard with
`ILIKE`/`EXCLUDE`, and `expr::type`.

---

## 3. The four mechanical rules

Snowflake's divergences from Postgres are not 84 independent quirks; they are
four rules applied consistently. Implementing them as shared helpers in one
place is what makes 84 functions tractable instead of 84 special cases [docs].

**R1 — indexing.** Positions are 1-based. `0` is coerced to `1`. A negative
position counts from the end of the string (`start_expr` characters *back from
the end*, per `functions/substr`). A negative *length* returns the empty value
(not an error, and not "everything but the last N") [docs: `functions/substr`,
`functions/left`, `functions/right`, `functions/split_part`].

**R2 — `''` is a value, not NULL.** Empty string inputs flow through and produce
empty-string results; they do not become NULL and NULL does not become `''`.
Snowflake distinguishes the two everywhere; some functions nonetheless have
defined behaviour for the empty case (see §4.7) [docs].

**R3 — search functions return `0`, not NULL.** `POSITION`, `CHARINDEX`,
`REGEXP_INSTR` and friends return `0` for "not found" and `1` for an empty
needle; only the extraction functions (`REGEXP_SUBSTR`) return NULL
[docs: `functions/charindex` "If the string or binary value is not found, the
function returns `0`" / "If the first argument is empty … returns `1`"].

**R4 — POSIX ERE with positional knobs.** Patterns are POSIX extended regular
expressions; no non-greedy quantifiers, no backreferences *in patterns*.
Behaviour is steered by the `parameters` string (`c i m s e` — **`g` is not a
Snowflake flag**), by `occurrence` (with `0` meaning *all*), and by `group_num`
[docs: `functions-regexp`, `functions/regexp_replace`, `functions/rlike`].
`RLIKE`/`REGEXP_LIKE`/`REGEXP` additionally **anchor the pattern at both ends**,
`REGEXP_INSTR`/`REGEXP_SUBSTR` do not [docs: `functions/rlike` §Usage notes].

---

## 4. Semantics that bite

Everything in this table was verified on both sides — Snowflake's page and
DataFusion's source — unless marked otherwise.

| # | Behaviour | DataFusion 55.2 (verified) | Snowflake |
|---|---|---|---|
| 1 | `SUBSTR(s, -2, 3)` | postgres rule: `start-1` clamped to 0 → `''` | counts back from end → `'ef…'` |
| 2 | `SUBSTR(s, 1, -1)` | **exec error** `negative count not allowed` | `''` |
| 3 | `SUBSTR(s, 0, k)` | `start-1 = -1` clamped to 0 → same as start 1 | treated as `1` — **same result, different reason** |
| 4 | `LEFT(s, -2)` / `RIGHT(s, -2)` | `'abc'` (all but last 2) | `''` [docs: `functions/left`] |
| 5 | `TRIM(s)` / `LTRIM(s)` / `RTRIM(s)` | ASCII space only | space only — **already correct** [docs: `functions/trim`] |
| 6 | `TRIM(s, chars)` | character *set* | character *set* — **already correct** |
| 7 | `LPAD/RPAD(s, n, fill)` | truncates when `n < len`, cyclic fill, `n<0`/`n=0` → `''`, empty fill → `s` | same [docs: `functions/lpad`]; negative `n` **undocumented [open]** |
| 8 | `CONCAT('a',NULL,'b')` | `'ab'` — nulls skipped | `NULL` [docs: `functions/concat`] |
| 9 | `CONCAT_WS('-','a',NULL)` | `'a'` | `'a'` — **same** (only a NULL *separator* yields NULL) [docs: `functions/concat_ws`] |
| 10 | `a \|\| b` with NULL | NULL | NULL — **same** |
| 11 | `INITCAP(s)` | every non-alphanumeric is a boundary | 30-character punctuation+whitespace set; `'` and `&` differ [docs: `functions/initcap`] |
| 12 | `INITCAP(s, delims)` | no such form | 2nd arg overrides the set; `''` disables all delimiters [docs] |
| 13 | `REGEXP_REPLACE(s,p,r)` | replaces the **first** match unless `flags == "g"` | `occurrence` default `0` = replace **all** [docs: `functions/regexp_replace`] |
| 14 | `REGEXP_REPLACE` arity | 3–4 args | 6: `(s, p, r [, position [, occurrence [, parameters]]])` [docs] |
| 15 | `RLIKE('ABC','ABC')` | unanchored `is_match` | anchored `^(?:ABC)$` [docs: `functions/rlike`] |
| 16 | regex `parameters` | `c`/`e` are invalid Rust flags → compile error; `g` rejected for `count`/`instr` (`DF/regex/mod.rs:165-182`) | `c i m s e`; `g` is not a Snowflake flag |
| 17 | `REGEXP_INSTR` 5th/7th arg | integer `endoption`, `subexpr` | `option` (`'d'`/`'i'`), `group_num` [docs] |
| 18 | `REGEXP_SUBSTR` / `_ALL` | absent | 6 args, `group_num`, NULL resp. `[]` on no match [docs] |
| 19 | `POSITION` not found | `0` — **same** | `0` |
| 20 | empty needle to `POSITION`/`CHARINDEX` | `strpos` returns 1 | `1` — **same** [docs: `functions/charindex`] |
| 21 | `CHARINDEX` | not registered | alias of `POSITION` [docs] |
| 22 | `STARTSWITH`/`ENDSWITH` | registered as `starts_with`/`ends_with` | no underscore; empty-needle behaviour **[open]** |
| 23 | `LIKE` default escape | parser-configured (`\`) | **no default escape character** [docs: `functions/like` §Usage notes] |
| 24 | `LIKE` `%` vs `\n` | `%` matches newline | `%` matches newline — **same** [docs] |
| 25 | `SPLIT(s, '')` | (no `split` at all) | returns `[s]`, unsplit [docs: `functions/split`] |
| 26 | `SPLIT_PART(s,d,-1)` | negative index from end (`rsplit_nth`) | same — **already correct** [docs: `functions/split_part`] |
| 27 | `LENGTH`/`POSITION`/`ASCII` return type | `Int32` for `Utf8`, `Int64` for `LargeUtf8` | `NUMBER(38,0)` |
| 28 | `LENGTH`/`BIT_LENGTH`/`OCTET_LENGTH` on BINARY | type-resolution failure (string-only signature) | accepted; counts bytes/bits [docs] |
| 29 | `TRANSLATE` `to` longer than `from` | silently truncates | errors [docs] **[open]** — doc page silent, needs decision |
| 30 | `CHR` argument type | `Int64` only | any numeric |
| 31 | `CONTAINS`/`STARTSWITH`/`ENDSWITH` with `''` | `contains` returns true | docs silent **[open]** |
| 32 | `HASH` on NULL | absent | never NULL (hash of the NULL type marker) [docs] |
| 33 | `LISTAGG` over all-NULL | absent | `''`, not NULL [docs: `functions/listagg`] |
| 34 | UUID | `uuid()` = v4 only | `UUID_STRING()` v4 **and** v5 (`namespace, name`) [docs] |
| 35 | `VARCHAR(n)` overflow | no enforcement anywhere | error 100078, never truncation [docs: `sql-reference_data-types-text`] |
| 36 | `CHAR(n)` | treated as `VARCHAR(n)` | **never space-padded** — a documented deviation from the SQL standard [docs] |

### 4.1 The substring family

Three independent traps, all in R1: negative start counts from the end, `0`
becomes `1`, negative length yields `''`. DataFusion's `get_true_start_end`
implements the *Postgres* rule (`DF/unicode/substr.rs:169-221`, doc comment
`substr('abc', -3, 6)` = `'ab'`), which coincidentally gives the right answer for
`start = 0` and the wrong answer for every negative start. `LEFT`/`RIGHT` are a
separate bug: DataFusion drops the last `|n|` characters, Snowflake returns `''`
[docs: `functions/left`: "If the length is a negative number, the function returns
an empty string"].

### 4.2 Padding and trimming

`TRIM`/`LTRIM`/`RTRIM` are already Snowflake-correct: the 1-arg form trims
`b' '` only (`DF/string/common.rs:150-165`), and the 2-arg form treats the second
argument as a character *set* (`str::trim_start_matches(&[char])`), which is what
Snowflake does; Snowflake explicitly notes that `' '` does not remove other
whitespace and that `' $.'` removes blanks, `$` and `.` [docs: `functions/trim`].
`LPAD`/`RPAD` are also already correct for truncation, cyclic fill, empty fill
and `n <= 0` (`DF/unicode/lpad.rs:380-455`).

So the padding/trimming work is: **`LEFT`/`RIGHT` negative length, and
`RTRIMMED_LENGTH`** — not the trim functions themselves. This is worth stating
loudly, because the intuitive plan ("wrap TRIM to fix whitespace") would break
correct behaviour.

### 4.3 Case conversion

`UPPER`/`LOWER` are fine. `INITCAP` needs a real implementation: Snowflake's
default separator set is
`<whitespace> ! ? @ " ^ # $ & ~ _ , . : ; + - * % / | \ [ ] ( ) { } < >`, the
2-arg form *overrides* that set, and `INITCAP(s, '')` ignores all delimiters
[docs: `functions/initcap`]. DataFusion treats any non-alphanumeric as a
boundary, so `'a-b'` agrees by luck while `"o'neil"` and `'a&b'` do not.

### 4.4 NULL poisoning

`CONCAT` is the only commonly-used function where "just delegate" is actively
wrong, and it is wrong in the most expensive direction: it looks right in every
test that doesn't use NULL. Snowflake returns NULL if *any* argument is NULL;
DataFusion skips NULL literals (`DF/string/concat.rs:136-160`).
`CONCAT_WS` and `||` already match. Because `||` is a binary operator, not a
function call, the fix has to be a rewrite of both forms (§6).

### 4.5 Regular expressions

Four things separate a working implementation from a correct one:

1. **Anchoring** — `RLIKE`/`REGEXP_LIKE`/`REGEXP` wrap the pattern in `^(?:…)$`;
   `REGEXP_INSTR`/`REGEXP_SUBSTR`/`REGEXP_SUBSTR_ALL`/`REGEXP_COUNT` do not
   [docs: `functions/rlike`, `functions-regexp_like`].
2. **`occurrence`** — `0` (the default) means *all* occurrences for
   `REGEXP_REPLACE`, and 1-based "which match" for `REGEXP_INSTR`/`_SUBSTR`.
3. **`parameters`** — `c` (case-sensitive, the default), `i`, `m`, `s`, `e`
   (extract); each must be translated to a Rust regex flag or dropped. `g` is not
   a Snowflake flag and must not be introduced.
4. **`group_num`** — `REGEXP_SUBSTR(..., group_num)` extracts a capture group;
   an invalid group returns NULL.

DataFusion's `regexp_replace` fails 1 and 2 and has 3 args instead of 6; its
`regexp_instr` has incompatible 5th/7th arguments; `regexp_substr` does not
exist. The regex engine itself can stay `regex` (it is POSIX-ERE compatible
enough), but the flag translation and arity normalisation are ours.

### 4.6 The LIKE family

`LIKE` has **no default escape character** in Snowflake [docs: `functions/like`],
which is a genuine divergence from the Postgres/DataFusion default of backslash;
`ESCAPE` must be explicit. `ILIKE` is absent in DataFusion (it has `LIKE` with a
case-insensitive flag path, not a function). `LIKE ANY (…)`, `LIKE ALL (…)` and
`ILIKE ANY (…)` accept either a parenthesised list or a single-row subquery and
desugar to `OR`/`AND` chains.

### 4.7 Search predicates and empty needles

R3 says search functions return `0`, not NULL, and `1` for an empty needle
[docs: `functions/charindex`]. The four functions that need a documented answer
for the empty case — `CONTAINS('abc','')`, `STARTSWITH('abc','')`,
`ENDSWITH('abc','')`, `POSITION('','abc')` — have the first three
undocumented **[open]**; §12 records the decision to take.

### 4.8 The split family

Four different models coexist and must not be collapsed into one [docs]:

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
bytes/bits; all four accept BINARY in Snowflake and count bytes [docs]. In
DataFusion all four have string-only signatures, and `character_length` returns
`Int32` for `Utf8` — which the emulator stores because
`map_string_types_to_utf8view = false` (`engine/session.rs:121`). Snowflake
reports `NUMBER(38,0)`.

### 4.10 Encoding, hashing, compression

Self-contained but with framing traps that are easy to get wrong in one direction
only:

- `MD5`/`SHA1`/`SHA2` return **hex VARCHAR** (`MD5_HEX`, `SHA1_HEX`, `SHA2_HEX`
  are aliases); `MD5_BINARY`/`SHA1_BINARY`/`SHA2_BINARY` return raw BINARY.
  DataFusion's `sha1`/`sha2` return BINARY, `md5` returns lowercase hex.
- `SHA2` takes `digest_size` ∈ {224, 256, 384, 512}, default 256.
- `MD5_NUMBER_LOWER64`/`UPPER64` reinterpret digest bytes as an **unsigned**
  64-bit integer; `MD5_NUMBER` is obsoleted.
- `HASH` is Snowflake's own 64-bit algorithm ("order-insensitive, type-aware"),
  never returns NULL, and is documented as unstable across type changes.
- `BASE64_ENCODE(input [, max_line_length [, alphabet]])` — three args, custom
  alphabet; DataFusion's `to_base64` has one.
- `HEX_ENCODE(input [, case])` where `case` accepts only `0`/`1` and errors
  otherwise; `HEX_DECODE_STRING` returns VARCHAR, `HEX_DECODE_BINARY` returns
  BINARY; the four `TRY_*` variants return NULL instead of raising.
- `COMPRESS(input, method)` with method `SNAPPY|ZLIB|ZSTD|BZ2[ (level)]`,
  level `0` = codec default, case-insensitive; `DECOMPRESS_BINARY` ignores the
  level; `DECOMPRESS_STRING` hex-decodes BINARY input silently.

### 4.11 Conversion and `VARCHAR(n)`

`TO_CHAR`/`TO_VARCHAR` is one of the largest items in the whole plan, because the
`format` argument means different things for date/time, numeric and binary input,
and for VARIANT input the function serialises the document. Today the emulator
rewrites `TO_CHAR`/`TO_VARCHAR` to `sf_tz_to_char` but **only** when the argument
is timestamp-shaped (`engine/tz_rewrite.rs:445-458`, gate at `:464-542`), with a
9-token format subset; everything else fails with "No function matches".

`VARCHAR(n)` is retained as metadata but never enforced
(`model/types.rs:442-451` only rejects `n > 134_217_728`). Snowflake raises
error 100078 on overflow — never truncates — and `CHAR(n)` is *not* space-padded
[docs: `sql-reference_data-types-text`].

---

## 5. Implementation strategy per function

`ok` = maps cleanly onto a DataFusion builtin. `differs` = builtin exists but
semantics differ (never delegate silently). `udf` = custom scalar UDF.
`rewrite` = AST rewrite. `agg`/`tvf`/`syntax` = aggregate / table function /
operator or literal-level handling.

### 5.1 General manipulation (30)

| Function | Strategy | Note |
|---|---|---|
| `ASCII`, `UNICODE` | `udf` | `''` → 0 / NULL; DF `ascii` errors on multi-byte in some paths |
| `BIT_LENGTH`, `OCTET_LENGTH` | `differs` | accept BINARY |
| `CHR`/`CHAR` | `udf` | any numeric arg; DF is Int64-only |
| `CONCAT`, `\|\|` | `rewrite` | NULL poisoning (§4.4) |
| `CONCAT_WS` | `ok` | verified identical |
| `INSERT(s, pos, len, new)` | `udf` | DF `overlay` is different syntax, `INSERT` is a reserved word |
| `LENGTH`/`LEN` | `differs` | `Int32` → `NUMBER(38,0)`; BINARY |
| `LPAD`, `RPAD` | `ok` | verified identical (negative `n` **[open]**) |
| `LTRIM`, `RTRIM`, `TRIM` | `ok` | verified identical |
| `RTRIMMED_LENGTH` | `udf` | ODBC semantics, not `LENGTH` |
| `PARSE_IP`, `PARSE_URL` | `udf` | fixed-key OBJECT results |
| `REPEAT` | `udf` | 16 MiB cap enforced before allocating |
| `REVERSE` | `ok` | |
| `SOUNDEX`, `SOUNDEX_P123` | `udf` | classic algorithm, no DF equivalent |
| `SPACE` | `udf` | trivial |
| `SPLIT`, `SPLIT_PART`, `STRTOK`, `STRTOK_TO_ARRAY` | `udf` | §4.8; `SPLIT_PART` already matches |
| `SPLIT_TO_TABLE`, `STRTOK_SPLIT_TO_TABLE` | `tvf` | derived-table rewrite, reuse `flatten_rewrite` machinery |
| `TRANSLATE` | `differs` | `to` longer than `from` must error **[open]** |
| `UUID_STRING` | `udf` | v4 + v5 |
| `INITCAP` | `udf` | §4.3 |
| `LOWER`, `UPPER` | `ok` | |

### 5.2 Regex (8 names / 6 implementations)

| Function | Strategy | Note |
|---|---|---|
| `RLIKE` / `REGEXP_LIKE` / `[NOT] REGEXP` | `udf` | anchoring; predicate form needs a rewrite |
| `REGEXP_COUNT` | `udf` | `position` arg + parameter string |
| `REGEXP_INSTR` | `udf` | 7 positional args; `0` on no match |
| `REGEXP_SUBSTR` | `udf` | 6 args; NULL on no match |
| `REGEXP_SUBSTR_ALL` / `REGEXP_EXTRACT_ALL` | `udf` | → ARRAY; `[]` on no match |
| `REGEXP_REPLACE` | `udf` | `occurrence=0`, `position`, `\0`–`\9` refs |

### 5.3 Other matching / comparison (16), compression (3), encoding (10), crypto (10), hash (2), collation (2)

| Function | Strategy | Note |
|---|---|---|
| `CHARINDEX` | `rewrite` | alias of `POSITION` — do not duplicate |
| `CONTAINS`, `STARTSWITH`, `ENDSWITH` | `ok` | register the no-underscore names; empty-needle **[open]** |
| `EDITDISTANCE` | `differs` | DF `levenshtein` lacks `max_distance` clamp |
| `JAROWINKLER_SIMILARITY` | `udf` | 0–100 scale |
| `LEFT`, `RIGHT` | `differs` | negative length |
| `[NOT] LIKE`, `[NOT] ILIKE` | `rewrite` | no default escape; `ILIKE` has no DF function |
| `LIKE ANY|ALL`, `ILIKE ANY` | `rewrite` | desugar to `OR`/`AND` |
| `POSITION`, `SUBSTR`, `SUBSTRING` | `differs` | R1; `start_pos` argument for `POSITION` |
| `REPLACE` | `ok` | |
| `COMPRESS`, `DECOMPRESS_BINARY`, `DECOMPRESS_STRING` | `udf` | 4 codecs incl. BZ2; level parsing |
| `BASE64_*` (5), `HEX_*` (5) | `udf` | 3-arg encode, custom alphabet, TRY variants |
| `MD5*`, `SHA1*`, `SHA2*` | `udf` | hex vs binary vs numeric framings |
| `HASH` | `udf` | Snowflake-specific |
| `HASH_AGG` | `agg` | order-insensitive, NULL-participating |
| `COLLATE`, `COLLATION` | `syntax` | see §9 phase 6 |

### 5.4 Neighbouring and syntax items

`TO_CHAR`/`TO_VARCHAR`/`TO_BINARY`/`TRY_TO_*` → `udf` behind a type-dispatching
rewrite. `CAST`/`::`/`TRY_CAST` → `syntax` (length enforcement). `PARSE_JSON` &
friends → already implemented in `json_udf`. `EQUAL_NULL` → `rewrite` to
`IS NOT DISTINCT FROM`. `LISTAGG` → `agg`. `ARRAY_TO_STRING`, `RANDSTR`,
`FORMAT_STRING_TEMPLATE`, `AS_*`/`IS_*` → `udf`. `DECODE`/`IFF`/`NVL`/`NVL2`/
`IFNULL`/`NULLIF`/`COALESCE` → `rewrite` (and note the existing raw-text
`NVL(`→`COALESCE(` replace should be retired in favour of it).

---

## 6. Architecture

### 6.1 Layer map

```
SQL text
  │  engine/str_lex.rs        ← '' doubling, backslash escapes, $$ quoting   (§9 P1)
  │  (existing) normalize_timestamp_tz_literals / normalize_json_path_quotes
  ▼
sqlparser AST (SnowflakeDialect)
  │  engine/str_rewrite.rs    ← VisitorMut, uppercase-name dispatch
  │     || / CONCAT → sf_str_concat           (NULL poisoning)
  │     CHARINDEX   → POSITION
  │     LIKE/ILIKE/LIKE ANY|ALL → sf_str_like / OR-AND chains
  │     REGEXP_*    → normalised arity → sf_str_regexp_*
  │     SPLIT_TO_TABLE → derived table (UNNEST), like FLATTEN
  │     EQUAL_NULL  → IS NOT DISTINCT FROM
  ▼
session context
  │  engine/str_udf.rs        ← StrFunction enum + StrUdf: ScalarUDFImpl
  │     udfs() registered in engine/session.rs alongside tz_udf/json_udf
  │     function_type(name) → SnowflakeType   (metadata, §7)
  │     function_expr(name, args) → ast::Expr (for the rewriter)
  │  engine/str_semantics.rs  ← R1–R4 as pure functions, unit-tested alone
  ▼
DataFusion builtins (UPPER, LOWER, TRIM, LPAD, RPAD, SPLIT_PART, REPLACE, …)
  ▼
Engine::result_columns → ResultColumn → service/encoding.rs (logicalType, charLength)
```

`engine/str_semantics.rs` is the part that makes this tractable: index
resolution (§3 R1), the parameter-string parser (R4), a 3-valued LIKE matcher
(R2/R3), and a delimiter-set tokeniser. Each is a small pure function with its own
unit tests, and every UDF in `str_udf.rs` is then a thin wrapper.

### 6.2 Naming: `sf_str_*`, never shadowing builtins

Two ways to fix `CONCAT`'s NULL behaviour:

| Option | Consequence |
|---|---|
| Register a UDF named `concat` that overwrites the builtin | One-line change, session-wide effect. `register_udf` silently replaces (`datafusion-55.2.0/src/execution/context/mod.rs:1634`), so it also silently changes queries nobody reviewed. Some string behaviour never reaches the registry at all (`regexp_like` → `RegexpMatch` operator; `\|\|` is a binary op), so the override would be partial and therefore inconsistent. |
| Register `sf_str_concat` and rewrite call sites in the AST | Precise, reviewable, no global side effects, works for operator forms too. Costs one rewriter arm per affected function. |

**Take the second.** The `sf_` prefix also keeps our functions visibly separate
from the `tz_udf`/`json_udf` namespaces in `EXPLAIN` output.

Rule: a function is written as a **UDF** if its call shape and semantics can be
expressed as `name(args…)`; it is a **rewrite** if the problem is an operator, a
reserved word (`INSERT`), an arity DataFusion's parser/planner rejects, a
table-function shape, or a NULL rule that only `||`/`CONCAT` need. Anything
already correct is left alone.

### 6.3 Where not to hook

Do **not** add entries to `rewrite_session_functions` (`engine/mod.rs:2283`). It
is quote-unaware (it already corrupts `SELECT 'NVL(' AS s`), it is duplicated
across three call sites (`:1125`, `:1266`, and the insert path), and it operates
after `statement.to_string()` so every rewrite must be re-parseable as raw text.

---

## 7. Result metadata and `VARCHAR(n)`

Two independent gaps, both observable through `cursor.description`.

**Metadata.** `declared_expression` (`engine/mod.rs:716-741`) knows only
`json_udf::function_type`, so any string expression loses its Snowflake type and
`ResultColumn::from_arrow` sets `wire_type = "text"`, `length = None`
(`model/types.rs:616-618`); the encoder then emits `charLength: 0`
(`service/encoding.rs:51`) where Snowflake reports `16777216` for a bare
`VARCHAR`. Fix: `str_udf::function_type(name) -> Option<SnowflakeType>` consulted
next to the existing `json_udf` call, so `UPPER`, `INITCAP`, the `_HEX` hashes and
the rest report `TEXT` with the right length in one place.

**Length enforcement.** `SnowflakeType::Text { length }` survives DDL
(`model/types.rs:109-118`), `DESCRIBE` and `INFORMATION_SCHEMA`
(`:338-406`), but `arrow_type()` discards it (`:302`) and nothing checks it on
write: `validate_text_length` (`:442-451`) only rejects
`n > 134_217_728`. Snowflake raises **error 100078** ("String '…' is too long and
would be truncated") on insert/cast overflow. Enforcement belongs at the same
points that already enforce `NUMBER(p,s)` and `OBJECT`/`ARRAY` shape — the insert
rewriter and the cast path — not in the UDFs.

Note that `CHAR(n)` must map to `Text { length: Some(n) }` but must **not**
space-pad, and the parser's `CHAR` handling does not currently distinguish.

---

## 8. Locked decisions

D1 and D2 follow from the repo's pre-release stance (same reasoning as
`semi-structured-types.md` §8). D3–D6 are the choices this plan depends on and
should be confirmed before phase 0 coding starts.

| # | Decision | Consequence |
|---|---|---|
| D1 | **Snowflake parity is the only criterion.** No compatibility with DataFusion's string semantics is preserved where it conflicts. | Justifies wrapping `SUBSTR`, `CONCAT`, `REGEXP_REPLACE`, `LEFT`/`RIGHT` even though that "breaks" DataFusion behaviour nobody depends on. |
| D2 | **Built-ins are never shadowed.** Every Snowflake-specific implementation is registered as `sf_str_*` and reached through an AST rewrite. | Costs one rewriter arm per function; buys reviewability, operator coverage (`\|\|`), and no silent session-wide change. |
| D3 | **`str_semantics` is a separate module** holding R1–R4, with its own unit tests, and the UDFs contain no indexing/flag logic of their own. | The four rules exist exactly once. Every UDF test can assume correct index resolution. |
| D4 | **Rewrite layer, not text layer.** New string rewrites go into `engine/str_rewrite.rs`; `rewrite_session_functions` is not extended. | Avoids inheriting the quote-unaware substring bug; keeps rewrites in the AST where they can be reviewed. |
| D5 | **Aliases are one implementation.** `CHAR`→`CHR`, `LEN`→`LENGTH`, `SUBSTRING`→`SUBSTR`, `REGEXP*`→`RLIKE`, `CHARINDEX`→`POSITION`, `MD5_HEX`→`MD5`, `REGEXP_EXTRACT_ALL`→`REGEXP_SUBSTR_ALL` share code and tests. | 91 callable names collapse to 84 implementations; alias behaviour can never drift. |
| D6 | **`SEARCH`/`SEARCH_IP`/`MD5_NUMBER` are out of scope**, and the exclusion is documented rather than silently missing. | Removes the only two functions that need infrastructure outside a string layer. |

---

## 9. Implementation plan

Ordered by risk-first: the items whose failure silently corrupts other tests come
before the items that are merely absent.

### Phase 0 — Scaffolding (½ d)

`engine/str_semantics.rs` (R1–R4 helpers + unit tests), `engine/str_udf.rs`
(`StrFunction` enum, `StrUdf`, `udfs()`, `function_type()`, `function_expr()`),
`engine/str_rewrite.rs` (empty visitor wired into `execute_query`,
`execute_query_data` and the insert/update paths), registration in
`engine/session.rs:136-142`, and the alias table from D5.

Exit: `SELECT sf_str_identity('a')` works end to end and `str_semantics` has
tests for every R1–R4 rule.

### Phase 1 — Lexer and literal fidelity (1 d)

`''` doubling, backslash escapes (`\' \" \\ \b \f \n \r \t \0 \ooo \xhh \uhhhh`,
and "unknown escape drops the backslash"), `$$…$$` dollar quoting. These are
pre-parse text passes in the same quote-aware style as
`normalize_timestamp_tz_literals` (`engine/mod.rs:1855-1987`). Without them a
`LIKE '%\\%%' ESCAPE '\\'` test cannot even be written, so this phase gates the
LIKE family.

Exit: a literal-escaping test table in `tests/connector/test_string_functions.py`.

### Phase 2 — High-damage semantics (2–3 d)

`SUBSTR`/`SUBSTRING`, `LEFT`, `RIGHT`, `INSERT`, `CONCAT`/`||` NULL poisoning,
`INITCAP` (both forms), `TRANSLATE` error case, `LENGTH`/`OCTET_LENGTH`/
`BIT_LENGTH` return types and BINARY inputs, `ASCII`/`UNICODE`/`CHR`/`SPACE`.

Exit: every row of §4 with a number ≤ 12 has a test that fails on the current
build and passes after.

### Phase 3 — Regex and LIKE (3–4 d)

The six regex implementations with anchoring, `occurrence`, `parameters`
translation and `group_num`; `[NOT] RLIKE|REGEXP|REGEXP_LIKE` predicate forms;
`LIKE`/`ILIKE` with explicit-escape-only semantics; `LIKE ANY`/`LIKE ALL`/
`ILIKE ANY` desugaring.

Exit: a matrix test per function over `{match at start, match at end, match in
middle, no match, empty subject, empty pattern, NULL subject}`.

### Phase 4 — Split family and table functions (2–3 d)

`SPLIT`, `SPLIT_PART` (wrap for the empty-delimiter rule), `STRTOK`,
`STRTOK_TO_ARRAY`, then `SPLIT_TO_TABLE` and `STRTOK_SPLIT_TO_TABLE` as derived
tables with `SEQ`/`INDEX`/`VALUE`, reusing the `flatten_rewrite` machinery
(`engine/flatten_rewrite.rs:458-478`).

### Phase 5 — Self-contained bulk (3–4 d)

Encoders (`BASE64_*`, `HEX_*`, incl. all `TRY_*`), digests (`MD5*`, `SHA1*`,
`SHA2*`), `HASH`, `COMPRESS`/`DECOMPRESS_*`, `UUID_STRING`, `RANDSTR`,
`SOUNDEX`/`SOUNDEX_P123`, `PARSE_URL`/`PARSE_IP`,
`EDITDISTANCE`/`JAROWINKLER_SIMILARITY`, `REPEAT` cap, `RTRIMMED_LENGTH`,
`CONTAINS`/`STARTSWITH`/`ENDSWITH` name registration.

~40 functions, no cross-cutting semantics; the most testable phase per day of
work. `RANDSTR` and `HASH` need a determinism decision (seed, and type-stability)
so tests can assert values rather than shapes.

### Phase 6 — Conversion surface (5 d+, largest)

Type-dispatched `TO_CHAR`/`TO_VARCHAR` (date/time, numeric and VARIANT domains),
`TO_BINARY`/`TRY_TO_BINARY` with `HEX` default ordering, `VARCHAR(n)` overflow
error 100078 and `CHAR(n)` non-padding, `LISTAGG` (`WITHIN GROUP`, all-NULL → `''`),
`HASH_AGG`, `ARRAY_TO_STRING`, `EQUAL_NULL`, `AS_*`/`IS_*`, `FORMAT_STRING_TEMPLATE`.

This is where the bulk of the remaining effort lives, and it is a *conversion
and format-model* subsystem that happens to be reached through string functions.

### Phase 7 — Collation (deferred, 5 d+ if ever)

`COLLATE '<spec>'` and `COLLATION(expr)`. Snowflake itself supports collation only
partially: the index marks functions with partial support, and many functions
raise on a collated argument. The cheapest faithful behaviour is
**accept-and-error-by-default**: parse `COLLATE`, attach a spec that makes
functions without collation support raise, and support only the documented subset
(the comparison operators plus `CONTAINS`/`STARTSWITH`/`ENDSWITH`/`POSITION`/
`SUBSTR`/`SPLIT`). Full ICU-backed collation is not worth it before there is a
user who needs a non-default collation.

---

## 10. Test matrix

There is currently no Rust integration-test directory and no string-function test
anywhere (`tests/connector/` has `test_core_compat.py`, `test_semistructured.py`
only; the 35 inline Rust tests cover `json`, `json_rewrite`, `json_udf` and
`flatten_rewrite` — nothing for `tz_udf`, `types`, or string functions) [code].

Two layers, because they catch different defects:

| Layer | Location | Covers | Rationale |
|---|---|---|---|
| Unit | `#[cfg(test)]` in `engine/str_semantics.rs` | R1–R4 helpers: index resolution, parameter-string parsing, LIKE matching, tokenisation | The four rules are pure functions; testing them once removes 84× repetition |
| Unit | `#[cfg(test)]` in `engine/str_rewrite.rs` | AST shape: `||` and `CONCAT` → NULL-poisoning call, `CHARINDEX`→`POSITION`, `LIKE ANY` desugaring, `SPLIT_TO_TABLE` derived table | Follows the existing `json_rewrite`/`flatten_rewrite` inline-test precedent |
| End-to-end | `tests/connector/test_string_functions.py` (new) | `cursor.fetchall()` values **and** `cursor.description` metadata (`type_code`, `internal_size`, `charLength`) | The wire protocol is where `Int32`-vs-`NUMBER(38,0)` and `charLength: 0` regressions actually show up |

Table-driven cases per function, one row per documented behaviour:

```
(signature, args, expected value, expected type, note)
SUBSTR,  ('abcdef', -2, 3), 'ef',  text,     R1 negative start
SUBSTR,  ('abc', 1, -1),   '',     text,     R1 negative length
SUBSTR,  ('abc', 0, 2),    'ab',   text,     R1 zero start
LEFT,    ('abcde', -2),    '',     text,     negative length
CONCAT,  ('a', NULL, 'b'), NULL,   text,     NULL poisoning
INITCAP, ("o'neil"),       "O'neil", text,   delimiter set
...
```

Named pytest tests decode the row id, so a failure names the rule it violates.
Assertions on the *current* wrong behaviour are forbidden: each new test must
fail before its phase lands.

Also worth an explicit test: `SELECT 'NVL(' AS s` and `SELECT 'CURRENT_DATABASE()'`
must return the literal — they do not today, because of the raw-text rewrite at
`engine/mod.rs:2283-2315`. That is a separate pre-existing bug, but a string
test suite is the natural place to pin it.

---

## 11. Correctness pitfalls

| # | Pitfall | Why it bites | Mitigation |
|---|---|---|---|
| P-1 | A `differs` function wired to the builtin "because it works" | Returns plausible wrong answers forever; nothing fails loudly | §5 classifies every function; `differs` rows must never be left to DataFusion |
| P-2 | Overriding `TRIM`/`LPAD`/`SPLIT_PART` out of caution | Breaks behaviour that is already correct | §4.2, §4.8: those three already match |
| P-3 | `register_udf` shadowing a builtin | Changes every query at once, partially (operators bypass the registry) | D2: `sf_str_*` + rewrite |
| P-4 | Adding a rewrite to `rewrite_session_functions` | Quote-unaware substring replace; already corrupts string literals | D4 |
| P-5 | One rewriter arm that forgets `execute_query_data` / the insert path | The same SQL behaves differently in `INSERT … SELECT` | `engine/mod.rs:1125` and `:1266` are separate call sites; wire both |
| P-6 | `REGEXP_REPLACE` delegating to DataFusion | First-match instead of replace-all — the single most common regex mistake | Its own phase-3 test with 3 occurrences |
| P-7 | Treating `RLIKE` and `REGEXP_INSTR` as the same function | One anchors, the other does not | §4.5; test both against `'ABC'` vs `'xABCx'` |
| P-8 | Returning NULL where Snowflake returns `0` | Silent false-negatives in every "find position" query | R3; empty-needle tests |
| P-9 | Passing the Snowflake `parameters` string through to the regex crate | `c`/`e` raise a compile error; `g` changes meaning | R4 parser, tested with `c`, `i`, `e`, `ci`, `''` and the invalid `g` |
| P-10 | Forgetting `charLength` / wire type for new UDFs | Metadata regressions invisible in `fetchall()` assertions | §7 `function_type` hook; assert `cursor.description` |
| P-11 | `VARCHAR(n)` silently accepting oversized values | Data corruption that looks like success | error 100078 at the insert/cast boundary |
| P-12 | BINARY inputs to `LENGTH`/`OCTET_LENGTH`/`TRIM` | DataFusion's string-only signatures fail type resolution | Snowflake accepts BINARY on 8 functions; test each |
| P-13 | String functions on VARIANT input | `json_udf` owns VARIANT; a string UDF receiving `Utf8` JSON text would operate on the document text | route through `sf_json_text` first; test `TO_VARCHAR(v)` vs `TO_CHAR(v)` |

---

## 12. Remaining open questions

1. **`LPAD`/`RPAD` with negative length** — undocumented; the doc page says
   "specify a length greater than or equal to zero" without stating the result.
   DataFusion returns `''`. Proposal: keep `''` and document it.
2. **`TRANSLATE` with `to` longer than `from`** — the page does not state the rule
   even though it is the classic difference from `REPLACE`. DataFusion truncates
   silently. Proposal: error, matching the "too many substitution characters"
   behaviour most engines document.
3. **Empty needle for `CONTAINS`/`STARTSWITH`/`ENDSWITH`** — undocumented.
   Proposal: `true` for all three (consistent with `POSITION('','x') = 1` under
   R3), and document it.
4. **`HASH` reproducibility** — Snowflake documents that the value can change
   with type changes and is not stable across versions. Decide whether `HASH`
   must match Snowflake bit-for-bit (needs the exact algorithm) or only be
   self-consistent (order-insensitive, never NULL). Proposal: self-consistent and
   documented, since no client can depend on the numeric value.
5. **`RANDSTR` determinism** — Snowflake's `gen` argument makes the result
   deterministic for a given generator. Decide whether to reproduce the generator
   sequence or accept any valid random string per `gen`. Proposal: accept any,
   with a fixed seed per `gen` so tests can be written.
6. **Regex engine** — the `regex` crate is not POSIX ERE (it lacks backreferences
   and is leftmost-first, not leftmost-longest). Decide whether to document that
   limitation or switch to a POSIX engine. Proposal: keep `regex`, document, and
   reject unsupported constructs with a clear error rather than a wrong answer.
7. **`CHAR(n)`** — must not space-pad, but the parser currently maps `CHAR(5)` and
   `VARCHAR(5)` to the same `SnowflakeType::Text { length: Some(5) }`. Add a
   padding flag to the type, or make `CHAR` an alias with a documented deviation?
8. **Collation scope** — accept-and-error (phase 7 proposal) versus ICU-backed.
   Needs a real user requirement before spending the week.

---

## 13. Implementation status

### What landed — phase 0 (scanffolding + substring / case / character codes)

| File | Change |
|---|---|
| `engine/str_semantics.rs` | New: rule R1 (1-based positions, `0` → `1`, negatives count from the end, negative length ⇒ empty) plus `INSERT` bounds. Unit-tested in isolation; no UDF re-derives an index. |
| `engine/str_udf.rs` | New: `StrFunction`/`StrUdf` with `SUBSTR`, `LEFT`, `RIGHT`, `INSERT`, `INITCAP`, `CONCAT`, `ASCII`, `UNICODE`, `CHR`/`CHAR`, `SPACE`, registered as `sf_str_*`; `function_type` for result metadata. |
| `engine/str_rewrite.rs` | New: `Expr::Substring` → `sf_str_substr`, `||`/`CONCAT` → NULL-poisoning `sf_str_concat`, name-only rewrites for the rest; rewritten projections keep the SQL text as their column name. |
| `engine/mod.rs` | Rewrite wired into `execute_query`, `describe_statement`, and (via parse + normalise) `execute_query_data`; `declared_expression` consults `str_udf::function_type`. |
| `engine/session.rs` | `str_udf::udfs()` registered next to `tz_udf`/`json_udf`. |
| `service/encoding.rs` | `check_declared_shape`: a declared wire type that disagrees with the shipped array is now an error instead of a payload the connector's arrow reader faults on. |
| `tests/connector/test_string_functions.py` | New: 41 wire-level tests across SELECT, CTAS, UPDATE, `INSERT … VALUES` and `INSERT … SELECT`. |

### Verified behaviour

- `SUBSTR`/`SUBSTRING` with negative start, `0` start, negative length, and
  out-of-range start all match `functions/substr`; characters, not bytes.
- `LEFT`/`RIGHT` return `''` for a negative length (PostgreSQL drops trailing
  characters instead — this is the divergence that matters).
- `CONCAT` and `||` return NULL when any operand is NULL (DataFusion skips NULLs).
- `INITCAP` uses Snowflake's separator set, honours an explicit list, and treats
  `''` as "no delimiters".
- Unaliased projections are named after the SQL text (`SUBSTR('abcdef', 1, 2)`),
  not after the rewritten expression, including inside set operations.
- Result metadata no longer claims `FIXED` for text: the connector used to
  segfault decoding that payload.

### What landed — phase 1 (string literals)

| File | Change |
|---|---|
| `engine/str_lex.rs` | New: `decode_literals` owns Snowflake's full escape table (`\b \f \n \r \t \0 \ooo \xhh \uhhhh \Uhhhhhhhh`, unknown escape drops the backslash) and re-emits each literal canonically; `escape_literals` re-escapes backslashes after an AST is rendered to text. |
| `engine/mod.rs` | The inbound pass runs in `Engine::execute` before the other normalisers; the outbound pass runs at every `to_string()` → parse boundary (`execute_query`, `describe_statement`, CTAS, `execute_query_data`). |

Before this phase, the engine decoded escapes **twice** — once from the user's
SQL, once after rendering the AST back to text — so `'a\\b'` became `a` + U+0008
(the `b` eaten by `\b`) and `LENGTH('a\\b')` returned 2 instead of 3.

### What landed — phase 2 (regex, LIKE, position)

| File | Change |
|---|---|
| `engine/str_semantics.rs` | R3/R4: `RegexOptions` + `parse_regex_parameters` (rejects `g`), `compile_regex`, `anchor_pattern`, `like_match`, `position_of`, `char_to_byte`/`byte_to_char`. |
| `engine/str_udf.rs` | `POSITION`/`CHARINDEX`, `RLIKE`/`REGEXP_LIKE`/`REGEXP`, `REGEXP_COUNT`, `REGEXP_INSTR`, `REGEXP_SUBSTR`, `REGEXP_SUBSTR_ALL`, `REGEXP_REPLACE`, `LIKE`, `ILIKE`. Compiled patterns are cached per invocation (bounded), matches are streamed rather than collected, and replacement/array results are size-capped. |
| `engine/str_rewrite.rs` | `Expr::Like`/`ILike`/`RLike`/`Position` nodes rewritten (they never arrive as function calls), `LIKE ANY`/`LIKE ALL` expanded to `OR`/`AND` chains inside `Expr::Nested`, `CHARINDEX` folded into `POSITION`. |

Two defects were found by these tests before they shipped: an expanded
`LIKE ANY` chain rendered without parentheses (so `a LIKE ANY (…) AND b` became
`A OR B AND b`, a different result), and the optional-argument paths treated an
*omitted* argument as NULL.

### What landed — phase 3a (split family, scalar)

| File | Change |
|---|---|
| `engine/str_semantics.rs` | `split_all` (keeps empty parts, empty separator does not split), `split_part_nth` (negative counts from the end, `0` and out-of-range are empty), `strtok_all`/`strtok_nth` (character-set delimiters, empties dropped, `''` set leaves a non-empty subject whole). |
| `engine/str_udf.rs` | `SPLIT`, `SPLIT_PART`, `STRTOK`, `STRTOK_TO_ARRAY`, `ARRAY_TO_STRING`. ARRAY results are canonical JSON text, so `ARRAY_TO_STRING(SPLIT(…), …)` round-trips through the same representation `FLATTEN` reads. |

`STRTOK_SPLIT_TO_TABLE` / `SPLIT_TO_TABLE` are **not** in this phase: they are a
row-source rewrite (the `FLATTEN` machinery in `engine/flatten_rewrite.rs`), not
a scalar function, and land as phase 3b.

### What landed — phase 3b (split table functions)

`flatten_rewrite.rs` is now a general **row-source** rewriter: a `RowSourceKind`
describes a row-generating table function (names, output columns, and a
`RowShape` that says how its struct fields map to those columns), and the
rewriter instantiates one derived `UNNEST` level per factor.

`SPLIT_TO_TABLE` and `STRTOK_SPLIT_TO_TABLE` are `RowShape::Split`: they unnest
the ARRAY that `SPLIT` / `STRTOK_TO_ARRAY` already produce, so there is still one
`UNNEST` generator (`sf_flatten_list`) and one accessor family in the engine. Two
field adjustments make the shape correct: `INDEX` is the 0-based unnest index + 1,
and `VALUE` is `sf_json_text(...)` so the token text comes back rather than its
JSON encoding.

The whole statement gate (`mentions_row_source`) was previously the literal
`flatten`, so `SPLIT_TO_TABLE` never reached the rewriter; it now matches any
registered row source. Bare `value`/`index`/`seq` resolve to the row source when
it is the only one and the base relation has no column of that name.

### What landed — phase 4 (codecs, digests, compression, generators, similarity)

| File | Change |
|---|---|
| `engine/str_codec.rs` | New: `BASE64_*` (3-arg encode with `max_line_length` and a custom alphabet, `TRY_*` variants), `HEX_*` (case argument), `MD5`/`MD5_BINARY`/`MD5_NUMBER_*`, `SHA1`/`SHA2` (+`_BINARY`, `_HEX` aliases, `digest_size`), `COMPRESS`/`DECOMPRESS_BINARY`/`DECOMPRESS_STRING` over SNAPPY/ZLIB/ZSTD/BZ2, `UUID_STRING` (v4 and v5), `RANDSTR`, `HASH`. |
| `engine/str_misc.rs` | New: `EDITDISTANCE` (with `max_distance` and the negative→0 rule), `JAROWINKLER_SIMILARITY`, `RTRIMMED_LENGTH`, `SOUNDEX`/`SOUNDEX_P123`, `PARSE_URL`, `PARSE_IP`. |
| `engine/str_rewrite.rs` | Name dispatch for the above, and `STARTSWITH`/`ENDSWITH` mapped onto DataFusion's `starts_with`/`ends_with` (the documented spelling has no underscore). |

Defects caught in this phase by its own tests: `UUID_STRING()` failed because
`variadic_any` rejects a zero-argument call (now a dedicated signature, marked
volatile so a random UUID is not constant-folded); `HASH` was order-sensitive
until the per-argument hashes were combined commutatively; `SOUNDEX_P123` was
indistinguishable from `SOUNDEX` until the "keep the second letter's code" rule
was implemented.

### What landed — phase 5a (conversion and conditionals)

| File | Change |
|---|---|
| `engine/str_udf.rs` | `TO_CHAR`/`TO_VARCHAR` dispatching on the runtime type (VARCHAR pass-through, BOOLEAN → `true`/`false`, numbers → decimal text, DATE/`TIMESTAMP_NTZ` through the shared formatter), `TO_BINARY`/`TRY_TO_BINARY` (HEX default, BASE64, UTF-8), and the internal `sf_str_check_length` guard. |
| `engine/str_rewrite.rs` | `EQUAL_NULL` → `IS NOT DISTINCT FROM`, `IFF`/`NVL2`/`DECODE` → `CASE` (`DECODE` compares with `IS NOT DISTINCT FROM` so NULL matches NULL), `IFNULL` → `COALESCE`, `TO_CHAR`/`TO_VARCHAR`/`TO_BINARY`/`TRY_TO_BINARY` dispatch. |
| `catalog/mod.rs`, `engine/mod.rs`, `error.rs` | `VARCHAR(n)` is enforced on write with Snowflake's error 100078 (`String '…' is too long and would be truncated`, SQLSTATE 22001). `INSERT` bypasses `catalog::write_batches` (DataFusion writes through the Delta provider), so the limit is also guarded on the insert value expressions; CTAS and other writes are caught in `write_batches`. |

`VARCHAR(n)` is enforced by **character** count, never truncating, and only for an
explicit length below the 16 MB default — `VARCHAR` without a length is not
scanned on every write.

### What landed — phase 5b (aggregates and collation)

| File | Change |
|---|---|
| `engine/str_rewrite.rs` | `LISTAGG` → `string_agg` with Snowflake's default delimiter and its all-NULL rule; `HASH_AGG` → the registered UDAF; `COLLATE` accepted for the binary/case-sensitive specs and rejected otherwise; `COLLATION(expr)` → NULL. |
| `engine/str_codec.rs` | `HASH_AGG` implemented as an `AggregateUDFImpl` + `Accumulator` (the first UDAF in the emulator): order-insensitive, NULL-participating, `0` for an empty group. |
| `engine/str_udf.rs` | `sf_str_collate_unsupported`, which raises at evaluation time with a clear message instead of leaving an AST node the planner rejects. |

`LISTAGG` is rewritten to `CASE WHEN COUNT(1) > 0 THEN COALESCE(string_agg(…), '')
ELSE NULL END` so the two Snowflake rules that differ from `string_agg` both
hold: an **all-NULL group returns `''`**, while a **group with no rows returns
NULL**. `COLLATE` is honoured only where the emulator already matches Snowflake
(`utf8`, `en-cs`, `binary`); a spec that would change comparison results
(`en-ci`, any UTF-8 collation) raises instead of silently comparing byte-wise.

### What landed — phase 5c (error typing and cast targets)

| File | Change |
|---|---|
| `error.rs` | `TextTooLong` is now recovered **by type**: the guard returns `DataFusionError::External(EmulatorError::TextTooLong)`, and `EmulatorError::code`/`sql_state` walk the `source()` chain for the variant. The message match is kept only as a fallback for `deltalake`, which stringifies some write-path errors. |
| `engine/cast_rewrite.rs` | New: casts whose target is a `DataType::Custom` — `NUMBER`/`NUMBER(p[,s])`, `BYTEINT`, `VARCHAR2(n)`, `NVARCHAR2(n)` — and `TO_NUMBER`/`TO_DECIMAL`/`TO_NUMERIC` become planable types. `NUMBER` maps to `DECIMAL(38,0)`, `NUMBER(p)` to `DECIMAL(p,0)`. Names the parser already knows (`STRING`, `INT`, `DOUBLE`, `NUMERIC`, `DATETIME`, …) are left alone. |

So `TO_CHAR(CAST(123.45 AS NUMBER(5,2)))` — the case that motivated the phase —
now returns `123.45`, and `INSERT` into a `VARCHAR(n)` reports
`100078 (22001)` on both the `VALUES` and `INSERT … SELECT` paths.

### What landed — phase 6 (review fixes)

Five defects found by a review pass over the whole branch (constructed inputs,
not the suite):

| # | Sev | Finding | Fix |
|---|---|---|---|
| R1 | high | `LISTAGG(…) OVER (…)` and `HASH_AGG(…) OVER (…)` dropped the window spec, turning a windowed aggregate into a plain one — the query then failed with a misleading "must be in GROUP BY" error. | `over` is preserved; a windowed `LISTAGG` skips the `COUNT(1)` wrapper, which cannot coexist with a window. |
| R2 | high | A bare `value` in `ORDER BY` was resolved to the row source even when the base table had a `value` column, silently reordering the result. The `ORDER BY` visitor never received the base column list. | `FlattenContext` carries `base_columns`; the visitor is given them (a base column always wins). |
| R3 | high | `DECOMPRESS_*` with `ZSTD` used `decode_all`, allocating the whole output **before** the 16 MiB check — a small highly-compressible payload was a memory bomb. | Streams through `Decoder` + `take(MAX + 1)`, like the ZLIB/BZ2 paths. |
| R4 | medium | `*_DECODE_STRING` replaced invalid UTF-8 with U+FFFD, silently corrupting the value. | Raises (and returns NULL for `TRY_*`); `*_DECODE_BINARY` is unaffected. The old unit test had enshrined the lossy behaviour. |
| R5 | high | `REPEAT` delegated to DataFusion, which only bounds at `i32::MAX` — `REPEAT('x', 20000000)` returned 20 MB, past Snowflake's 16 MiB VARCHAR limit. | `sf_str_repeat` enforces the cap before allocating; negative counts return `''`. |

### What landed — phase 7 (structural follow-ups)

| File | Change |
|---|---|
| `engine/str_regexp.rs` | New (466 lines): the regex family's implementation — five public functions, the bounded pattern cache, streaming match enumeration, `occurrence`/`group_num` extraction and replacement expansion. `str_udf` dispatches to it in one line per function. |
| `engine/str_split.rs` | New (145 lines): `SPLIT`/`STRTOK_TO_ARRAY` (shared, one `tokenize` flag), `SPLIT_PART`, `STRTOK`, `ARRAY_TO_STRING`. |
| `engine/str_udf.rs` | 2 373 → 1 853 lines; keeps the enum, arity/return-type tables, dispatch, the column helpers and the remaining families. |
| `error.rs` | `is_too_long` is now provably text-independent on the typed path, tested with an error whose `Display` does **not** contain Snowflake's phrase; the fallback is documented as specific to `deltalake`'s `DeltaTableError::Generic(String)`. |

The tests did not move with the code: they drive the public `sf_str_*`
dispatch, so they cover the split without being duplicated.

### What landed — phase 8 (conversion completeness)

| File | Change |
|---|---|
| `engine/str_convert.rs` | New: `TO_BOOLEAN`/`TRY_TO_BOOLEAN` (Snowflake's fixed accept list; non-zero numerics true, `NaN`/`INF` rejected — the value rules moved to `bool_semantics` when the boolean functions landed, see `docs/logical-types.md`), `TO_DATE`/`DATE`/`TRY_TO_DATE` (format tokens, timestamp strings keep their date, magnitude-based integer epochs), `TO_TIME`/`TIME`/`TRY_TO_TIME`, `TRY_TO_TIMESTAMP` (+`_LTZ`/`_NTZ`/`_TZ` aliases), `FORMAT_STRING_TEMPLATE` (`{}`/`{N}`, `{{`/`}}` escapes). |
| `engine/json_udf.rs` | `IS_VARCHAR`, `IS_NUMBER`, `IS_INTEGER`, `IS_DECIMAL`, `IS_DOUBLE`, `IS_BOOLEAN` alongside the existing `IS_OBJECT`/`IS_ARRAY`/`IS_NULL_VALUE`. |
| `engine/str_udf.rs` | `any_text_values`, so `FORMAT_STRING_TEMPLATE` formats numeric and boolean arguments instead of requiring text. |
| `service/encoding.rs` | **Pre-existing bug found by this phase:** the `TIME` encoder read the Arrow value buffer with `values()`, ignoring the null bitmap, so every NULL `TIME` reached the client as `00:00:00`. Now null-aware in all three time branches. |

With this, every callable name in the researched surface either works or is a
deliberate, documented exclusion (`SEARCH`, `SEARCH_IP`, `MD5_NUMBER`).

### What landed — phase 9 (review of the delta)

Five defects found by reviewing `a94e868..fcf4efe` with constructed inputs:

| # | Sev | Finding | Fix |
|---|---|---|---|
| S1 | high | `FORMAT_STRING_TEMPLATE('{}', 'a', 'b')` returned `'a'` — an extra value was silently dropped, contradicting `functions/format_string_template` ("if the number of placeholders does not match the number of provided values, the function returns an error"). | Placeholder positions are tracked and both under- and over-count are errors. |
| S2 | high | `.FF3` in a format model mapped to `%.3f`, which *includes* a leading dot: `SS.FF3` became `%S.%.3f`, so fractional-second formats never parsed (`TRY_` returned NULL). | `.FFn` maps to chrono's `%.f`, which consumes the dot itself. |
| S3 | medium | Any non-token *character* in a format model was rejected, so `'YYYY,MM,DD'` failed even though Snowflake treats separators as literals. | Separators pass through as literals; an unrecognised alphabetic run is still rejected by name (`'QQQQ'`). |
| S4 | medium | Bare `HH` (HH12) was rejected. | Added, along with `MON`/`MONTH`, `FF`. |
| S5 | medium | `FORMAT_STRING_TEMPLATE` could not render DATE/TIME/TIMESTAMP arguments, and the first attempt at the DATE branch passed **nanoseconds to `from_timestamp`** (which takes seconds) and swallowed the failure as `''`. | Date/time rendering added with range errors propagated, not defaulted. |

### Remaining deviations

1. `BINARY` arguments are rejected by these UDFs; Snowflake accepts them for
   `SUBSTR`, `LEFT`, `RIGHT`, `INSERT`, `LENGTH`, `TRIM`.
2. ~~`NUMBER`/`DECIMAL` arguments are rejected~~ — fixed: a whole-number decimal
   is a valid position, a fractional one is an error (not truncated).
3. Computed text columns still report `charLength: 0` (§7); only table columns
   carry a declared length.
4. ~~`ASCII` of a non-ASCII character returns the code point~~ — fixed: live
   answers the first *byte*'s code (`ASCII('é')` is 195), which is what this
   returns; `UNICODE` keeps the code point (233).
5. `INSERT` clamps like live for a position at or before the first character and
   for a length past the end (measured matrix), but **not** for a *negative*
   length with `pos ∈ {0,1}`: live answers `'X'` for
   `INSERT('abc',1,-5,'X')` where this returns `'Xabc'`. `pos ≥ 2` matches, and a
   negative length is not a documented input.
6. ~~`CONCAT`/`||` reject non-string operands~~ — fixed: both cast their operands,
   so `CONCAT('a',1)` is `'a1'` (live).
7. Tagged dollar quotes (`$tag$…$tag$`) are accepted; Snowflake documents only
   `$$…$$`.
8. A malformed unicode escape (`\u` with fewer than four hex digits) consumes
   the hex digits it finds instead of raising; a surrogate code point falls back
   to the literal letter.
9. Regex patterns are POSIX-ERE-compatible in practice (the `regex` crate), but
   patterns Snowflake rejects (non-greedy quantifiers) are accepted rather than
   refused.
10. `LIKE ANY (subquery)` is left unrewritten — the planner rejects it rather
    than this layer expanding a subquery into an `OR` chain.
11. ~~`^` anchors to the beginning of the subject~~ — fixed: live anchors it at
    the `position` argument (`REGEXP_INSTR('abc','^b',2)` is 2), so the search now
    runs over the slice from `position`.
12. `SPLIT`/`SPLIT_PART` require a constant separator in Snowflake; this
    implementation accepts a column separator too, and an omitted one is an error
    rather than a parse failure.
13. `ARRAY_TO_STRING` reads the emulator's JSON-text ARRAY representation, so it
    cannot see JSON `undefined` elements (the documented `ARRAY_CONSTRUCT(NULL)`
    deviation).
14. ~~`SPLIT_TO_TABLE.SEQ` is constant `1`~~ — fixed: the rewrite adds a
    `ROW_NUMBER() OVER ()` beside the unnest, so `SEQ` is the 1-based input
    record's number (live: `1,1,2,2,2`).
15. `SPLIT_TO_TABLE` requires its delimiter like Snowflake does; the rewriter
    leaves a call without one to the planner to reject.
16. `MD5_NUMBER_LOWER64`/`UPPER64` reinterpret the digest as an unsigned 64-bit
    value; above 2^63-1 the emulator's `Int64` carries it negative.
17. `HASH` is self-consistent and order-insensitive, but not bit-compatible with
    Snowflake's unpublished algorithm.
18. `RANDSTR` is deterministic per `gen` (xorshift) rather than reproducing
    Snowflake's MT19937-64 sequence.
19. `PARSE_URL.port` is text and `PARSE_IP` implements the documented key set
    (family, ip_type, host, ip_fields, ranges, `hex_ipv6`) but not
    `entity_analyzer`-based fields.
20. `LIKE ANY (subquery)`/`REGEXP_*` `position` follow the emulator's own
    scanning rules where Snowflake's docs are silent.
21. `TO_CHAR` supports numeric values only *without* a format model; a numeric
    format string (`'999,990.00'`) is rejected with a clear error rather than
    silently ignored. `TO_CHAR` of a `VARIANT` is handled by `json_rewrite`
    (`sf_json_text`), not here. `CAST(x AS NUMBER(p,s))` is supported through
    `cast_rewrite`, so a cast decimal formats with its scale intact.
22. `LISTAGG` supports `DISTINCT` and `WITHIN GROUP (ORDER BY …)`; the
    `ON OVERFLOW` clause is not modelled.
23. `HASH_AGG` is self-consistent (see deviation 17) and reports `0` for an empty
    group.
24. `CAST` to a `NUMBER`/`VARCHAR2`-style name maps to the nearest Arrow type;
    Snowflake's own precision/scale *limits* are not enforced beyond `DECIMAL`'s.
25. `CAST(x AS VARCHAR(n))` does not truncate: the length is carried as
    metadata and enforced on `INSERT`, but a cast returns the full value. The
    docs are ambiguous about CAST, so this needs a live probe before changing.
26. `deltalake` renders its write-path errors as `DeltaTableError::Generic(String)`,
    so a typed error cannot survive `INSERT … SELECT`; the 100078 mapping there
    falls back to Snowflake's own message, pinned by a wire test. Fixing it
    properly means owning the write execution instead of delegating to the Delta
    provider.
27. `IS_DATE`/`IS_TIME`/`IS_TIMESTAMP_*` are not implemented: a value stored in a
    `VARIANT` is JSON text here, so the SQL type it arrived with is not
    recoverable. The `IS_*` family covers the shapes JSON can represent.
28. `FORMAT_STRING_TEMPLATE` supports positional placeholders and escaped braces;
    format specifications (`{:…}`) are rejected rather than ignored.
29. A format model supports `YYYY YY MM DD HH24 HH12 HH MI SS FF3/6/9 MON MONTH
    AM/PM TZH`-free tokens plus literal separators; unsupported alphabetic tokens
    error by name.
30. Collation is *accepted* only for the binary/case-sensitive specs.
31. Numeric format models (`TO_CHAR(n, '999,990.00')`, `TO_NUMBER` with a format)
    remain unimplemented and are rejected with a clear error; they are a
    subsystem of their own and nothing else in the surface depends on them. Case- or
    accent-insensitive collations raise rather than silently comparing bytes, so
    a query that needs them must fail rather than return wrong results.

---

## Appendix A — source pointers

- Snowflake docs, all read during this research (starting point
  `sql-reference/functions-string`, plus every subcategory page and the
  per-function pages for the functions cited above):
  `functions-string`, `functions-regexp`, `functions_substr`,
  `functions-aggregation`, `functions-conversion`, `functions-table`,
  `functions-semistructured`, `functions-hash-scalar`,
  `functions-data-generation`, `data-types-text`, `collation`,
  `intro-summary-operators-functions`, `operators`, and the repo dump collected
  under `/tmp/sf-string-research/fn/`.
- DataFusion 55.2.0: `datafusion-functions-55.2.0/src/{string,unicode,regex,core}/`,
  `datafusion-functions-55.2.0/src/utils.rs`,
  `datafusion-execution-55.2.0/src/task.rs:236-250` (aliases),
  `datafusion-55.2.0/src/execution/session_state_defaults.rs:86-102` (expr planners
  that make `SUBSTRING`/`POSITION`/`TRIM` plan at all).
- This repo: `engine/session.rs`, `engine/tz_udf.rs` + `engine/tz_rewrite.rs`
  (the template), `engine/json_udf.rs` + `engine/json_rewrite.rs`,
  `engine/flatten_rewrite.rs`, `engine/mod.rs` (`declared_expression`,
  `rewrite_session_functions`), `model/types.rs`, `service/encoding.rs`,
  `tests/connector/conftest.py`.
