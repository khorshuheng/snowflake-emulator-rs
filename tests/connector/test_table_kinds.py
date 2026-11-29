"""Snowflake parity for ``TRANSIENT`` and ``TEMPORARY`` tables.

Temporary tables are session scoped: they are invisible to other sessions, they
shadow a permanent table with the same name, and they are purged when the
session ends. Transient tables are durable but are reported as transient by
``SHOW TABLES`` and ``INFORMATION_SCHEMA``.

The permanent-table half of the kind reporting (``SHOW TABLES.kind``, the
``CREATE TABLE ... LIKE``/``CLONE`` behaviour on temporary tables and column
defaults) is covered by ``test_create_table.py``; these tests cover the session
scoping and the metadata views.
"""

import time

import pytest
import snowflake.connector


def _table_kind(cursor, name):
    cursor.execute(
        "SELECT table_type, is_transient, is_temporary FROM information_schema.tables "
        "WHERE table_schema = CURRENT_SCHEMA() AND table_name = '%s'" % name.upper()
    )
    return cursor.fetchall()


def _show_kind(cursor, name):
    # Columns are addressed by name: `SHOW TABLES` starts with `created_on` and
    # puts `kind` after `schema_name`, the way a live account's shape does.
    cursor.execute("SHOW TABLES")
    columns = [column.name for column in cursor.description]
    for row in cursor.fetchall():
        record = dict(zip(columns, row))
        if record["name"] == name.upper():
            return record["kind"]
    return None


def test_transient_table_reported_as_transient(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TRANSIENT TABLE transient_flag (a INT)")
    assert _table_kind(cursor, "transient_flag") == [("BASE TABLE", "YES", "NO")]
    assert _show_kind(cursor, "transient_flag") == "TRANSIENT"


def test_permanent_table_reported_as_permanent(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE permanent_flag (a INT)")
    assert _table_kind(cursor, "permanent_flag") == [("BASE TABLE", "NO", "NO")]
    assert _show_kind(cursor, "permanent_flag") == "TABLE"


def test_second_create_of_transient_table_fails(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TRANSIENT TABLE transient_twice (a INT)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as error:
        cursor.execute("CREATE TRANSIENT TABLE transient_twice (a INT)")
    assert error.value.errno == 2002
    assert error.value.sqlstate == "42710"
    # `OR REPLACE` and `IF NOT EXISTS` keep working as in Snowflake.
    cursor.execute("CREATE OR REPLACE TRANSIENT TABLE transient_twice (a INT, b INT)")
    cursor.execute("CREATE TRANSIENT TABLE IF NOT EXISTS transient_twice (a INT)")
    cursor.execute("DESCRIBE TABLE transient_twice")
    assert [row[0] for row in cursor.fetchall()] == ["A", "B"]


def test_transient_table_is_visible_to_other_sessions(connector_factory):
    creator = connector_factory()
    creator_cursor = creator.cursor()
    creator_cursor.execute("CREATE OR REPLACE TRANSIENT TABLE transient_shared (a INT)")
    creator_cursor.execute("INSERT INTO transient_shared VALUES (1)")

    cursor = connector_factory().cursor()
    cursor.execute("SELECT * FROM transient_shared")
    assert cursor.fetchall() == [(1,)]
    assert _table_kind(cursor, "transient_shared") == [("BASE TABLE", "YES", "NO")]


def test_temporary_table_is_invisible_to_other_sessions(connector_factory):
    cursor = connector_factory().cursor()
    cursor.execute("CREATE TEMPORARY TABLE session_private (a INT)")
    cursor.execute("INSERT INTO session_private VALUES (1)")
    cursor.execute("SELECT * FROM session_private")
    assert cursor.fetchall() == [(1,)]
    assert _table_kind(cursor, "session_private") == [("TEMPORARY TABLE", "NO", "YES")]
    assert _show_kind(cursor, "session_private") == "TEMPORARY"

    other_cursor = connector_factory().cursor()
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        other_cursor.execute("SELECT * FROM session_private")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as error:
        other_cursor.execute("DROP TABLE session_private")
    assert error.value.errno == 2003
    # The other session's metadata views never list the temporary table.
    assert _table_kind(other_cursor, "session_private") == []


def test_temporary_table_purged_when_session_ends(connector_factory, emulator_storage):
    cursor = connector_factory().cursor()
    cursor.execute("CREATE TEMPORARY TABLE session_purge (a INT)")
    cursor.execute("INSERT INTO session_purge VALUES (1)")

    sessions = emulator_storage / ".sf_temp"
    assert sessions.is_dir()
    before = {path.name for path in sessions.iterdir()}
    assert before

    cursor.connection.close()
    deadline = time.time() + 10
    while time.time() < deadline:
        after = {path.name for path in sessions.iterdir()} if sessions.is_dir() else set()
        if before - after:
            break
        time.sleep(0.05)
    assert before - after


def test_temporary_table_shadows_permanent_table(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE shadowed (a INT)")
    cursor.execute("INSERT INTO shadowed VALUES (7)")

    cursor.execute("CREATE TEMPORARY TABLE shadowed (b INT)")
    cursor.execute("INSERT INTO shadowed (b) VALUES (42)")
    cursor.execute("SELECT * FROM shadowed")
    assert cursor.fetchall() == [(42,)]
    # Only the visible (temporary) table is reported for this session.
    assert _table_kind(cursor, "shadowed") == [("TEMPORARY TABLE", "NO", "YES")]

    cursor.execute("DROP TABLE shadowed")
    cursor.execute("SELECT * FROM shadowed")
    assert cursor.fetchall() == [(7,)]
    assert _table_kind(cursor, "shadowed") == [("BASE TABLE", "NO", "NO")]


def test_create_or_replace_temporary_does_not_drop_permanent_table(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE survivor (a INT, b INT)")
    cursor.execute("INSERT INTO survivor VALUES (1, 2)")

    cursor.execute("CREATE OR REPLACE TEMPORARY TABLE survivor (c INT)")
    cursor.execute("DROP TABLE survivor")

    cursor.execute("SELECT * FROM survivor")
    assert cursor.fetchall() == [(1, 2)]


def test_temporary_table_dml_and_qualified_name(connector_factory):
    connection = connector_factory()
    cursor = connection.cursor()
    cursor.execute("CREATE TEMPORARY TABLE temp_dml (id INT, name VARCHAR)")
    cursor.execute("INSERT INTO temp_dml VALUES (1, 'a'), (2, 'b')")
    database = cursor.execute("SELECT CURRENT_DATABASE()").fetchone()[0]
    cursor.execute(f"SELECT * FROM {database}.PUBLIC.temp_dml ORDER BY id")
    assert cursor.fetchall() == [(1, "a"), (2, "b")]

    cursor.execute("UPDATE temp_dml SET name = 'z' WHERE id = 1")
    assert cursor.rowcount == 1
    cursor.execute("DELETE FROM temp_dml WHERE id = 2")
    assert cursor.rowcount == 1
    cursor.execute("ALTER TABLE temp_dml ADD COLUMN extra INT")
    cursor.execute("DESCRIBE TABLE temp_dml")
    assert [row[0] for row in cursor.fetchall()] == ["ID", "NAME", "EXTRA"]
    cursor.execute("TRUNCATE TABLE temp_dml")
    cursor.execute("SELECT COUNT(*) FROM temp_dml")
    assert cursor.fetchall() == [(0,)]


def test_create_table_as_select_with_temporary_and_transient(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE TEMPORARY TABLE temp_ctas AS SELECT 1 AS x, 'y' AS s")
    cursor.execute("SELECT * FROM temp_ctas")
    assert cursor.fetchall() == [(1, "y")]
    assert _table_kind(cursor, "temp_ctas") == [("TEMPORARY TABLE", "NO", "YES")]

    cursor.execute("CREATE OR REPLACE TRANSIENT TABLE transient_ctas AS SELECT 2 AS y")
    cursor.execute("SELECT * FROM transient_ctas")
    assert cursor.fetchall() == [(2,)]
    assert _table_kind(cursor, "transient_ctas") == [("BASE TABLE", "YES", "NO")]


def test_volatile_is_a_temporary_synonym(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE VOLATILE TABLE volatile_t (a INT)")
    assert _table_kind(cursor, "volatile_t") == [("TEMPORARY TABLE", "NO", "YES")]


def test_temporary_table_if_not_exists_ignores_permanent_table(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE ifne_perm (a INT)")
    # The temporary namespace is separate, so this creates a temporary table
    # instead of reporting that the permanent table already exists.
    cursor.execute("CREATE TEMPORARY TABLE IF NOT EXISTS ifne_perm (b INT)")
    assert _table_kind(cursor, "ifne_perm") == [("TEMPORARY TABLE", "NO", "YES")]
    cursor.execute("DROP TABLE ifne_perm")
    assert _table_kind(cursor, "ifne_perm") == [("BASE TABLE", "NO", "NO")]


def test_temporary_tables_only_live_in_their_session(connector_factory):
    first = connector_factory()
    second = connector_factory()
    first.cursor().execute("CREATE TEMPORARY TABLE per_session (a INT)")
    second.cursor().execute("CREATE TEMPORARY TABLE per_session (b VARCHAR)")
    second.cursor().execute("INSERT INTO per_session VALUES ('second')")

    first_cursor = first.cursor()
    first_cursor.execute("INSERT INTO per_session VALUES (1)")
    first_cursor.execute("SELECT * FROM per_session")
    assert first_cursor.fetchall() == [(1,)]
    second_cursor = second.cursor()
    second_cursor.execute("SELECT * FROM per_session")
    assert second_cursor.fetchall() == [("second",)]


def test_transient_schema_and_database(connector_factory):
    connection = connector_factory()
    cursor = connection.cursor()
    cursor.execute("DROP SCHEMA IF EXISTS transient_schema_t")
    cursor.execute("CREATE TRANSIENT SCHEMA transient_schema_t")
    cursor.execute(
        "SELECT is_transient FROM information_schema.schemata "
        "WHERE schema_name = 'TRANSIENT_SCHEMA_T'"
    )
    assert cursor.fetchall() == [("YES",)]

    cursor.execute("DROP SCHEMA IF EXISTS permanent_schema_t")
    cursor.execute("CREATE SCHEMA permanent_schema_t")
    cursor.execute(
        "SELECT is_transient FROM information_schema.schemata "
        "WHERE schema_name = 'PERMANENT_SCHEMA_T'"
    )
    assert cursor.fetchall() == [("NO",)]

    database = cursor.execute("SELECT CURRENT_DATABASE()").fetchone()[0]
    cursor.execute("DROP DATABASE IF EXISTS transient_db_t")
    cursor.execute("CREATE TRANSIENT DATABASE transient_db_t")
    cursor.execute(
        f"SELECT is_transient FROM {database}.INFORMATION_SCHEMA.DATABASES "
        "WHERE database_name = 'TRANSIENT_DB_T'"
    )
    assert cursor.fetchall() == [("YES",)]


def test_drop_namespace_drops_session_temporary_tables(connector_factory):
    connection = connector_factory()
    cursor = connection.cursor()
    database = cursor.execute("SELECT CURRENT_DATABASE()").fetchone()[0]

    cursor.execute("CREATE SCHEMA temp_target")
    cursor.execute("CREATE TEMPORARY TABLE temp_target.gone (a INT)")
    cursor.execute("INSERT INTO temp_target.gone VALUES (1)")
    cursor.execute("DROP SCHEMA temp_target")
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cursor.execute("SELECT * FROM temp_target.gone")

    cursor.execute("CREATE DATABASE temp_db_target")
    cursor.execute(f"CREATE TEMPORARY TABLE temp_db_target.PUBLIC.gone (a INT)")
    cursor.execute("DROP DATABASE temp_db_target")
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cursor.execute("SELECT * FROM temp_db_target.PUBLIC.gone")
    del database
