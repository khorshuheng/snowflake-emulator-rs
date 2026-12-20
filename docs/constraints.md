# Constraint metadata

What the emulator answers for table constraints, what it reads from where, and
where it differs from a live Snowflake account. The surfaces are `SHOW … KEYS`,
`INFORMATION_SCHEMA`'s constraint views, `DESCRIBE TABLE` and `GET_DDL`.

## One sidecar

Every surface reads `TableProperties::constraints` (or the per-column flags
derived by `TableProperties::derived_constraints` for a table written before
constraint definitions were recorded) — see `TableProperties::effective_constraints`.
`DESCRIBE TABLE` prints the per-column flags, `GET_DDL` prints the recorded
constraints, and the `SHOW`/`INFORMATION_SCHEMA` key surfaces iterate the same
list, so a constraint added, renamed or dropped by `ALTER TABLE` appears once in
all of them.

The sidecar records for each constraint its kind (`PRIMARY KEY`, `UNIQUE`,
`FOREIGN KEY`, `CHECK`), its columns in declaration order, its explicit name
(generated names are `SYS_CONSTRAINT_<TABLE>_<KIND>_<N>`), and for a check its
expression. A foreign key also records its rendered target (`TABLE(COL, ...)`),
its `MATCH` option and its `ON UPDATE`/`ON DELETE` rules. A foreign key whose
column count differs from its reference column list is refused at DDL, as a
live account answers; an empty reference list stays legal and takes the
parent's primary key. Constraint comments are
not recorded, so every `COMMENT` is `NULL` in the views and in `SHOW`.

## `SHOW … KEYS`

`SHOW [TERSE] {PRIMARY|UNIQUE|IMPORTED} KEYS [ IN … ]` accepts the
documented `IN` scope of `sql-reference/sql/show-primary-keys`:
`ACCOUNT`, `DATABASE [<db>]`, `SCHEMA [<schema>] | [<db>.<schema>]`,
`TABLE [<table>]`, and a bare table name. `TERSE` has no effect. An unsupported
clause (including `IN VIEW` or `IN APPLICATION`) is refused by name rather than
ignored, and a missing namespace answers `002043` the way the other `SHOW`
listings do. `SHOW FOREIGN KEYS` is not answered: live rejects it as a syntax
error, and the emulator falls through to the ordinary parser the same way.

The column shapes below were verified against a live account (10.44.108). The
published `show-primary-keys` page is stale against live: it lists eight
columns without `rely` and with `comment` before `constraint_name`.

| Statement | Columns |
| --- | --- |
| `SHOW PRIMARY KEYS`, `SHOW UNIQUE KEYS` | `created_on`, `database_name`, `schema_name`, `table_name`, `column_name`, `key_sequence`, `constraint_name`, `rely`, `comment` |
| `SHOW IMPORTED KEYS` | `created_on`, `pk_database_name`, `pk_schema_name`, `pk_table_name`, `pk_column_name`, `fk_database_name`, `fk_schema_name`, `fk_table_name`, `fk_column_name`, `key_sequence`, `update_rule`, `delete_rule`, `fk_name`, `pk_name`, `deferrability`, `rely`, `comment` |

- One row per key column, in the constraint's declaration order: `key_sequence`
  is 1-based, and a composite key yields one row per column. A table with no key
  of the requested kind contributes no rows but keeps the full header.
- The referenced side is resolved from the parent table's own sidecar: its
  `database`/`schema`/`table` are reported under their created spelling, its
  `pk_column_name` and `pk_name` come from the matching primary or unique key,
  and a reference without a column list takes the parent's primary key. A key
  matches only when the reference's column list equals it exactly and in
  declaration order and covers the foreign key's columns one for one, so a
  reordered list or a column no key covers leaves `pk_name` NULL. A temporary
  parent resolves and shadows a permanent namesake, as the session sees it. A
  reference whose target no longer exists keeps the names written in the
  statement and reports `pk_name` as NULL rather than failing the listing.
- `update_rule` and `delete_rule` report the recorded rules, defaulting to
  `NO ACTION`; `deferrability` is `NOT DEFERRABLE`; `rely` reports `false` or
  `true` as live does; `comment` is NULL because the emulator records no
  constraint comments.
- Live accepts a foreign key whose referential actions are not the defaults
  (`ON DELETE CASCADE`, `ON UPDATE SET NULL`, `MATCH SIMPLE`, `MATCH PARTIAL`,
  inline or out-of-line) but records no constraint for it — it is absent from
  `SHOW IMPORTED KEYS` and every INFORMATION_SCHEMA view. The emulator
  replicates this: only a foreign key whose actions are all `NO ACTION` and
  whose match option is `FULL` (or absent) is recorded. `ENFORCED` and
  `NOT ENFORCED` are accepted and recorded as `ENFORCED` = `NO`, as live
  answers on standard tables.
- A table scope naming a view or a missing table answers an
  `ObjectNotFound` error naming the object; a namespace scope lists tables only.

## `INFORMATION_SCHEMA` views

| View | Columns |
| --- | --- |
| `TABLE_CONSTRAINTS` | `CONSTRAINT_CATALOG`, `CONSTRAINT_SCHEMA`, `CONSTRAINT_NAME`, `TABLE_CATALOG`, `TABLE_SCHEMA`, `TABLE_NAME`, `CONSTRAINT_TYPE`, `IS_DEFERRABLE`, `INITIALLY_DEFERRED`, `ENFORCED`, `COMMENT`, `CREATED`, `LAST_ALTERED`, `RELY` |
| `KEY_COLUMN_USAGE` | `CONSTRAINT_CATALOG`, `CONSTRAINT_SCHEMA`, `CONSTRAINT_NAME`, `TABLE_CATALOG`, `TABLE_SCHEMA`, `TABLE_NAME`, `COLUMN_NAME`, `ORDINAL_POSITION`, `POSITION_IN_UNIQUE_CONSTRAINT` |
| `CONSTRAINT_COLUMN_USAGE` | `CONSTRAINT_CATALOG`, `CONSTRAINT_SCHEMA`, `CONSTRAINT_NAME`, `TABLE_CATALOG`, `TABLE_SCHEMA`, `TABLE_NAME`, `COLUMN_NAME` |
| `REFERENTIAL_CONSTRAINTS` | `CONSTRAINT_CATALOG`, `CONSTRAINT_SCHEMA`, `CONSTRAINT_NAME`, `UNIQUE_CONSTRAINT_CATALOG`, `UNIQUE_CONSTRAINT_SCHEMA`, `UNIQUE_CONSTRAINT_NAME`, `MATCH_OPTION`, `UPDATE_RULE`, `DELETE_RULE`, `COMMENT`, `CREATED`, `LAST_ALTERED` |
| `CHECK_CONSTRAINTS` | `CONSTRAINT_CATALOG`, `CONSTRAINT_SCHEMA`, `CONSTRAINT_TABLE`, `CONSTRAINT_NAME`, `CHECK_CLAUSE` |

- `TABLE_CONSTRAINTS` covers `PRIMARY KEY`, `UNIQUE` and `FOREIGN KEY`, as its
  `sql-reference/info-schema/table_constraints` page states; `CHECK` has its own
  `CHECK_CONSTRAINTS` view.
- `IS_DEFERRABLE` is `NO`; `INITIALLY_DEFERRED` is `YES` — live 10.44 reports
  that combination even for non-deferrable constraints, and the emulator
  mirrors the observed value; `ENFORCED` is `NO` for the key constraints this
  view lists (standard tables do not enforce them, and live reports `NO` even
  when the clause `ENFORCED` is written); `RELY` is `NO` or `YES`.
- `KEY_COLUMN_USAGE.ORDINAL_POSITION` is the key sequence.
  `POSITION_IN_UNIQUE_CONSTRAINT` is the referenced column's 1-based position
  within the primary or unique key the reference matched, and NULL for a
  primary or unique key and for a foreign key whose reference matches no key
  under the rule above.
- `REFERENTIAL_CONSTRAINTS` reports the parent's constraint name in
  `UNIQUE_CONSTRAINT_NAME` under the same matching rule, resolving a temporary
  parent and its shadowing of a permanent namesake as `SHOW … KEYS` does.
  `MATCH_OPTION`, `UPDATE_RULE` and `DELETE_RULE` report the recorded
  property with the documented defaults `FULL` and `NO ACTION`.
- `CONSTRAINT_COLUMN_USAGE` includes every constraint kind, checks included;
  `KEY_COLUMN_USAGE` covers key constraints only.
- `CREATED` and `LAST_ALTERED` come from the table's Delta statistics, because
  constraints recorded by `ALTER TABLE ADD CONSTRAINT` do not carry their own
  creation time.

## Where it differs

| Case | Here | Live / documented |
| --- | --- | --- |
| constraint comments | not recorded: the parser accepts the `COMMENT` clause on a constraint and drops it, so `COMMENT` is `NULL` in the views and in `SHOW` | live accepts and records constraint comments |
| `RELY` clause | refused: the DDL parser rejects `... RELY` with a parse error, so `rely` is always `false` in `SHOW` and `NO` in `TABLE_CONSTRAINTS` | live accepts `RELY` on primary, unique and foreign keys and records it (`true` / `YES`) |
| `ENFORCED` on keys | `NO` | hybrid tables enforce keys and report `YES`; the emulator has no hybrid tables |
| unqualified foreign key target | resolved against the referencing table's schema | resolved against the session's current schema when the DDL ran, which the sidecar does not record |
| foreign key target staged by an open transaction | `INFORMATION_SCHEMA` resolves the catalog and the session's temporary tables | `SHOW … KEYS` also sees the tables the open transaction has staged |
| `SHOW PRIMARY KEYS` / `SHOW UNIQUE KEYS` column list | the nine-column shape above, verified against live 10.44.108 | the published `show-primary-keys` page lists an older eight-column shape without `rely`; live answers the nine-column shape |
| `KEY_COLUMN_USAGE`, `CONSTRAINT_COLUMN_USAGE` | the SQL-standard shapes above | not listed in Snowflake's current `sql-reference/info-schema` index and absent from a live account (verified 10.44.108); provided for clients that read them |
| `SHOW EXPORTED KEYS` | refused as an unknown statement | lists the foreign keys pointing at a table |
