# Remaining tasks

Only the `TIMESTAMP_TZ` parity work that is still outstanding.

1. **`INSERT ... SELECT` into a `TIMESTAMP_TZ` target**
   - Rewrite the source projection to include hidden offset columns.
   - Support direct TZ source columns and offset-bearing literals.
   - Reject or document computed TZ sources that cannot provide an offset.

2. **`DISTINCT` / `GROUP BY` / `MIN` / `MAX` offset selection**
   - Define the deterministic offset rule (for example `MIN(offset)` or the offset of the first row).
   - Exclude hidden offsets from grouping keys.
   - Add parity tests for grouped TZ results.

3. **`TIMESTAMP_TZ` casts in `SELECT` expressions**
   - Support `'2024-01-01 10:00:00 +0100'::TIMESTAMP_TZ` and `TIMESTAMP_TZ '...'`.
   - Rewrite the cast to an instant literal plus a hidden offset projection.
   - Preserve naive-literal handling through the session timezone.

4. **Complex nested TZ expressions**
   - Extend the AST rewriter beyond direct TZ columns and the currently supported
     `EXTRACT`, `CAST`, `DATE_TRUNC`, `DATEADD`, `DATEDIFF`, `TO_CHAR`, and
     `+ INTERVAL` forms.
   - Cover `CASE`, `COALESCE`, `UNION`, and nested TZ-returning functions.

5. **Connector bind limitation**
   - `snowflake-connector-python` sends aware Python `datetime` values as
     `TIMESTAMP_NTZ`, so the original offset is not transmitted.
   - Document the string-literal / string-bind workaround, or add a client-facing
     note in the README.

## Current state

Storage, display, INSERT ... VALUES offset capture, UPDATE offset changes,
offset-sensitive function rewrites, and 28 connector tests are complete and
passing.
