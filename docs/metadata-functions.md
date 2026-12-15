# Metadata functions

The `functions-metadata` category answers questions about the objects in the
catalog. This emulator answers one of them, `GET_DDL`, and reports the rest as
unknown functions.

Citations name their source, as elsewhere:

- `[docs]` — read on `docs.snowflake.com`, page named.
- `[live]` — observed on a live Snowflake account (key-pair auth, `PUBLIC` role,
  `COMPUTE_WH`). The account's own personal database refuses `CREATE TABLE`
  (`060119`) and a shared database refuses `GET_DDL` (`001131`), so every capture
  below was taken in `SNOWFLAKE_LEARNING_DB`, which the `PUBLIC` role inherits
  `SNOWFLAKE_LEARNING_ROLE` on.

## GET_DDL

`GET_DDL('<object_type>', '<name>' [, <use_fully_qualified_names>])` returns one
row with one column holding the `CREATE` statement that recreates the object
[`functions/get_ddl`]. The column is named after the call, and the value is a
`VARCHAR`.

The statement is **rendered from the catalog** on every call, not stored when the
object was created, so a table altered, cloned or created by `CTAS` reports the
shape it has now.

### The shape [live]

For

```sql
CREATE OR REPLACE TABLE smoke (
  id INTEGER NOT NULL PRIMARY KEY,
  name VARCHAR(10) DEFAULT 'x' COMMENT 'the name',
  amount NUMBER(10,2),
  created TIMESTAMP_NTZ
) COMMENT = 'demo table'
```

`SELECT GET_DDL('TABLE', 'smoke')` answers, exactly (tabs shown as `\t`):

```text
create or replace TABLE SMOKE (
\tID NUMBER(38,0) NOT NULL,
\tNAME VARCHAR(10) DEFAULT 'x' COMMENT 'the name',
\tAMOUNT NUMBER(10,2),
\tCREATED TIMESTAMP_NTZ(9),
\tprimary key (ID)
)COMMENT='demo table'
;
```

The details that are easy to get wrong, each measured:

| Element | Live's rendering |
| --- | --- |
| statement prefix | `create or replace` lower case |
| object type | `TABLE` upper case for a table, `TRANSIENT TABLE`, `TEMPORARY TABLE`; `view` lower case, `secure view` |
| object name | the resolved spelling, unqualified unless the third argument is true; `"Mixed"` keeps its quotes, `SMOKE` does not |
| `cluster by` | `TABLE CL cluster by (a, b)(` — between the name and the column list, one `, ` per key, with no space before the `(`, and each key echoed as written |
| columns | one per line, tab-indented, `,` separated, no comma after the last element |
| closing | `\n)` — a newline before the parenthesis closes |
| table `COMMENT` | `)COMMENT='demo table'` — glued to the `)`, with no space, followed by a newline and the `;` |
| no table `COMMENT` | `\n);` — the `;` follows the `)` |
| column modifiers | `NOT NULL`, `COLLATE '<spec>'`, `autoincrement start <n> increment <n> noorder`, `DEFAULT <expr>`, `COMMENT '<c>'`, in that order |
| constraints | after the columns: `primary key (ID)`, `unique (A)`, `constraint PK1 primary key (A)`, `foreign key (B) references DB.S.T(ID)`, `check (b > 0)` — keywords lower case, column names as resolved |
| a `UNIQUE` the key covers | dropped, name and all: `CONSTRAINT U1 UNIQUE (x)` beside `CONSTRAINT P1 PRIMARY KEY (x)` prints only the key. The comparison is the column *list*, so `UNIQUE (y, x)` beside `PRIMARY KEY (x, y)` keeps both lines, and a `UNIQUE` on a column a composite key merely includes is kept |
| `INTEGER` | `NUMBER(38,0)`; an unbounded `VARCHAR` is `VARCHAR(16777216)`; `DOUBLE` is `FLOAT`; a bare `TIMESTAMP_NTZ` is `TIMESTAMP_NTZ(9)` |
| a string in the statement | escaped the way live writes it: `'it''s'`, and a backslash doubled to `'a\\b'` |

A view is rendered from its stored definition: live forces `OR REPLACE`, adds
`SECURE` when the view is secure, generates the column list, and keeps the body
exactly as it was written — `select  1  +  1` comes back with its own spaces
[`functions/get_ddl`]:

```text
create or replace view SMOKE_VIEW(
\tID,
\tNAME
) as SELECT id, name FROM smoke WHERE id > 1;
```

The column is named after the call with its text folded: `GET_DDL('table',
'smoke')` reports `GET_DDL('TABLE', 'SMOKE')`, a third argument folds with it
(`'yes'` reports `'YES'`, `TRUE` reports `TRUE`), and a name argument is therefore
reported upper case even when the object was created quoted.

### Which object types answer [live]

`TABLE` and `VIEW` are interchangeable, and `ICEBERG_TABLE` and `DYNAMIC_TABLE`
answer a base table's DDL too. Every other documented type is looked up and
reported as absent, with the label live gives it:

| argument | answer |
| --- | --- |
| `TABLE`, `VIEW`, `ICEBERG_TABLE`, `DYNAMIC_TABLE` | the object's `CREATE` statement |
| `SEQUENCE`, `STAGE`, `FILE_FORMAT`, `PIPE`, `STREAM`, `TASK`, `TAG`, `ALERT`, `POLICY`, `TYPE`, `NOTEBOOK`, `CONTACT`, `DBT_PROJECT`, `CORTEX_AGENT`, `CORTEX_SEARCH_SERVICE`, `MCP_SERVER`, `SEMANTIC_VIEW`, `DATA_MOVEMENT_RULE` | `002003 (02000)`, `<label> '<name>' does not exist or not authorized.` |
| `FUNCTION`, `PROCEDURE` | `002001 (02000)`, `Object '<name>' does not exist or not authorized.` |
| `DATABASE`, `SCHEMA`, `INTEGRATION`, `WAREHOUSE`, `FAILOVER_GROUP`, `REPLICATION_GROUP` | `002043 (02000)`, `Object does not exist, or operation cannot be performed.` |
| `EVENT_TABLE` | `000002 (0A000)`, `Unsupported feature 'EVENT_TABLE'.` |
| anything else, including an empty string | `002030 (42601)`, `Invalid object type: '<as written>'` |

A `_` and a space are interchangeable in the type name (`SEMANTIC_VIEW` and
`SEMANTIC VIEW` are both accepted), and the argument is case-insensitive.

The emulator renders `GET_DDL` only for tables and views. Stages, file formats
and sequences are stored objects here, so for an existing one of those types the
not-found sentence is a divergence from live: an emulator `GET_DDL('SEQUENCE',
'x')` answers as absent even after `CREATE SEQUENCE x`, while a live account
returns its `CREATE` statement. On an object that does not exist the two agree.

### Where it diverges

| Case | Live | Here | Why |
| --- | --- | --- | --- |
| a constant *expression* as an argument (`GET_DDL(UPPER('table'), 't')`, `'db.' \|\| 'smoke'`) | folded at compile time and read | `001046 (22023)` `constant arguments expected` | the reader takes literals; live also folds expressions of literals |
| `GET_DDL('TABLE', t.name)` | `001046`, naming the expression internally | `001046`, the same sentence without the internal name | the internal spelling (`"values".COL`) is not reproducible |

Out of scope, because the emulator stores no such object: the recursive
database/schema form, and the types in the table above beyond tables and views.

### How it is wired

The catalog read is `async` and a scalar UDF cannot make one, so the call is
**rewritten to the string literal it answers** before planning
(`engine/get_ddl.rs`, from `Engine::rewrite_ddl_functions`). The rewrite runs
after the passes that expand views and user-defined functions — a call written
inside a body is seen there — and before the projection names are fixed, so a
projection that held the call keeps the call's text as its name. Every call in
the statement is answered at that point, so a `GET_DDL` read inside a `WHERE`
clause or an `IN` list is a constant too.

The statement is built by `table_ddl` (from the declared columns and
`TableProperties`), `column_ddl`, `constraint_ddl` and `view_ddl`, which are pure
functions of catalog data; `GET_DDL`'s own value cases and its error matrix are
asserted in `tests/it/functions.rs`.
