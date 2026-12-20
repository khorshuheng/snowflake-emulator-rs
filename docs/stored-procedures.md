# Stored Procedures

The emulator supports a subset of Snowflake stored procedures: SQL-language
procedures with single-statement bodies and scalar return values.

## Supported

- `CREATE PROCEDURE` with `OR REPLACE`, `IF NOT EXISTS`, `TEMP`/`TEMPORARY`,
  argument defaults, and qualified names
- `DROP PROCEDURE` with `IF EXISTS`
- `SHOW PROCEDURES` with `LIKE` and `IN SCHEMA`/`IN DATABASE`/`IN ACCOUNT`
- `DESCRIBE PROCEDURE` (signature, returns, language, execute as, body)
- `CALL` with positional or named arguments
- Overloads (same name, different argument counts)
- Temporary procedures (session-scoped)
- `INFORMATION_SCHEMA.PROCEDURES`

## Not supported

- Snowflake Scripting (`BEGIN … END` blocks, `DECLARE`, variables, `IF`/`CASE`,
  loops, cursors, `RESULTSET`, exception handling, `EXECUTE IMMEDIATE`)
- `RETURNS TABLE`
- OUT parameters
- `ALTER PROCEDURE`, `COMMENT ON PROCEDURE`
- Non-SQL languages (Java, Python, JavaScript, Scala)
- Nested procedure calls (a body cannot be a `CALL` statement)
- Bind parameters in `CALL` arguments

## Example

```sql
CREATE PROCEDURE addone(x NUMBER) RETURNS NUMBER
  LANGUAGE SQL AS 'SELECT x + 1';

CALL addone(41);  -- returns 42
```

The body executes in the procedure's defining database and schema, not the
caller's. `CURRENT_DATABASE()` and `CURRENT_SCHEMA()` inside the body report
the procedure's namespace.
