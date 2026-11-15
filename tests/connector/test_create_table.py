"""CREATE TABLE parity tests: column metadata, LIKE/CLONE, CTAS, identifiers."""

import snowflake.connector
import pytest


def connect(port):
    return snowflake.connector.connect(
        user="test_user",
        password="test_password",
        account="test_account",
        host="127.0.0.1",
        port=port,
        protocol="http",
        disable_ocsp_checks=True,
        login_timeout=10,
        network_timeout=10,
    )


def describe(cursor, table):
    cursor.execute(f'DESCRIBE TABLE "{table}"')
    return {row[0]: row for row in cursor.fetchall()}


def show_tables(cursor):
    cursor.execute("SHOW TABLES")
    rows = cursor.fetchall()
    names = [column.name.lower() for column in cursor.description]
    return [dict(zip(names, row)) for row in rows]


def test_column_metadata_roundtrip(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE meta_t ("
        "  id INT NOT NULL,"
        "  qty INT DEFAULT 5,"
        "  label VARCHAR COMMENT 'the label',"
        "  seq INT AUTOINCREMENT START 10 INCREMENT 2"
        ")"
    )
    columns = describe(cursor, "meta_t")
    assert columns["ID"][3] == "N"  # null?
    assert columns["QTY"][4] == "5"  # default
    assert columns["LABEL"][9] == "the label"  # comment
    assert columns["SEQ"][4].startswith("AUTOINCREMENT START 10 INCREMENT 2")

    # AUTOINCREMENT sequences are not implemented, so omitting the column fails
    # with an explicit error instead of silently writing NULL.
    with pytest.raises(snowflake.connector.errors.Error) as error:
        cursor.execute("INSERT INTO meta_t (id) VALUES (1)")
    assert "AUTOINCREMENT" in str(error.value)


def test_column_defaults_are_applied(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE default_t (id INT, qty INT DEFAULT 5, tag VARCHAR DEFAULT 'none')")
    cursor.execute("INSERT INTO default_t (id) VALUES (1)")
    cursor.execute("INSERT INTO default_t (id, tag) VALUES (2, 'x')")
    cursor.execute("SELECT * FROM default_t ORDER BY id")
    assert cursor.fetchall() == [(1, 5, "none"), (2, 5, "x")]


def test_not_null_is_enforced(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE nn_t (id INT NOT NULL, name VARCHAR)")
    with pytest.raises(snowflake.connector.errors.Error) as error:
        cursor.execute("INSERT INTO nn_t (id) VALUES (NULL)")
    assert "non-nullable column" in str(error.value).lower()


def test_primary_key_is_reported(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE pk_t (a INT, b INT, CONSTRAINT pk_t_pk PRIMARY KEY (a))"
    )
    columns = describe(cursor, "pk_t")
    assert columns["A"][5] == "Y"  # primary key
    assert columns["A"][3] == "N"  # primary keys are NOT NULL
    assert columns["B"][5] == "N"


def test_create_table_like_copies_schema_not_rows(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE like_src (a INT NOT NULL DEFAULT 7, b VARCHAR)")
    cursor.execute("INSERT INTO like_src (b) VALUES ('x')")
    cursor.execute("CREATE OR REPLACE TABLE like_dst LIKE like_src")
    cursor.execute("SELECT * FROM like_dst")
    assert cursor.fetchall() == []
    columns = describe(cursor, "like_dst")
    assert columns["A"][4] == "7"
    assert columns["A"][3] == "N"


def test_create_table_clone_copies_rows(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE clone_src (a INT, b VARCHAR)")
    cursor.execute("INSERT INTO clone_src VALUES (1, 'x'), (2, 'y')")
    cursor.execute("CREATE OR REPLACE TABLE clone_dst CLONE clone_src")
    cursor.execute("SELECT * FROM clone_dst ORDER BY a")
    assert cursor.fetchall() == [(1, "x"), (2, "y")]
    cursor.execute("INSERT INTO clone_dst VALUES (3, 'z')")
    cursor.execute("SELECT count(*) FROM clone_src")
    assert cursor.fetchall() == [(2,)]


def test_table_properties_are_reported(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TRANSIENT TABLE transient_t (a INT) "
        "CLUSTER BY (a) COMMENT = 'clustered' DATA_RETENTION_TIME_IN_DAYS = 1"
    )
    row = next(row for row in show_tables(cursor) if row["name"] == "TRANSIENT_T")
    assert (row["kind"], row["comment"], row["cluster_by"], row["retention_time"]) == (
        "TRANSIENT",
        "clustered",
        "LINEAR(a)",
        "1",
    )


@pytest.mark.parametrize(
    "definition",
    [
        "CREATE OR REPLACE TABLE rejected_t (a INT) WITH ROW ACCESS POLICY p ON (a)",
        "CREATE OR REPLACE TABLE rejected_t (a INT) WITH TAG (k = 'v')",
        "CREATE OR REPLACE TABLE rejected_t (a INT) COPY GRANTS",
        "CREATE OR REPLACE TABLE rejected_t (a INT WITH MASKING POLICY p)",
    ],
)
def test_unsupported_properties_are_rejected(connection, definition):
    cursor = connection.cursor()
    with pytest.raises(snowflake.connector.errors.Error) as error:
        cursor.execute(definition)
    assert "not implemented" in str(error.value)


def test_temporary_tables_are_session_scoped(emulator_port):
    owner = connect(emulator_port)
    other = connect(emulator_port)
    try:
        owner_cursor = owner.cursor()
        other_cursor = other.cursor()
        owner_cursor.execute("CREATE OR REPLACE TEMPORARY TABLE temp_t (a INT)")
        owner_cursor.execute("INSERT INTO temp_t VALUES (1)")
        owner_cursor.execute("SELECT * FROM temp_t")
        assert owner_cursor.fetchall() == [(1,)]
        row = next(
            row for row in show_tables(owner_cursor) if row["name"] == "TEMP_T"
        )
        assert row["kind"] == "TEMPORARY"

        with pytest.raises(snowflake.connector.errors.Error):
            other_cursor.execute("SELECT * FROM temp_t")

        owner_cursor.execute("DROP TABLE temp_t")
        with pytest.raises(snowflake.connector.errors.Error):
            owner_cursor.execute("SELECT * FROM temp_t")
    finally:
        owner.close()
        other.close()


def test_ctas_empty_result_creates_table(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE empty_t AS SELECT 1 AS x WHERE 1 = 0")
    cursor.execute("SELECT * FROM empty_t")
    assert cursor.fetchall() == []
    assert describe(cursor, "empty_t")["X"][1] == "NUMBER(38,0)"


def test_ctas_unaliased_expression(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE unaliased_t AS SELECT 1")
    cursor.execute("SELECT * FROM unaliased_t")
    assert cursor.fetchall() == [(1,)]


def test_ctas_timestamp_tz(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE tz_ctas AS "
        "SELECT CAST('2024-01-01 00:00:00 +02:00' AS TIMESTAMP_TZ) AS ts"
    )
    cursor.execute("SELECT TO_VARCHAR(ts) FROM tz_ctas")
    assert cursor.fetchall() == [("2024-01-01 00:00:00.000 +0200",)]


def test_ctas_respects_if_not_exists(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE ine_t AS SELECT 1 AS x")
    cursor.execute("CREATE TABLE IF NOT EXISTS ine_t AS SELECT 2 AS x")
    cursor.execute("SELECT * FROM ine_t")
    assert cursor.fetchall() == [(1,)]


def test_or_replace_is_mutually_exclusive_with_if_not_exists(connection):
    cursor = connection.cursor()
    with pytest.raises(snowflake.connector.errors.Error) as error:
        cursor.execute("CREATE OR REPLACE TABLE both_t (a INT) IF NOT EXISTS")
    assert "mutually exclusive" in str(error.value)


def test_or_replace_does_not_replace_a_view(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE VIEW replace_view AS SELECT 1 AS a")
    with pytest.raises(snowflake.connector.errors.Error) as error:
        cursor.execute("CREATE OR REPLACE TABLE replace_view (a INT)")
    assert "already exists as VIEW" in str(error.value)
    cursor.execute("SELECT * FROM replace_view")
    assert cursor.fetchall() == [(1,)]


def test_quoted_identifiers_keep_their_case(connection):
    cursor = connection.cursor()
    cursor.execute('CREATE OR REPLACE TABLE "MixedCase" ("ColA" INT, "order id" VARCHAR)')
    cursor.execute('INSERT INTO "MixedCase" VALUES (1, \'x\')')
    cursor.execute('SELECT "ColA" FROM "MixedCase"')
    assert cursor.fetchall() == [(1,)]
    columns = describe(cursor, "MixedCase")
    assert list(columns) == ["ColA", "order id"]
    assert any(row["name"] == "MixedCase" for row in show_tables(cursor))


def test_failed_ctas_leaves_no_table(connection):
    cursor = connection.cursor()
    with pytest.raises(snowflake.connector.errors.Error):
        cursor.execute("CREATE OR REPLACE TABLE broken_ctas (only_one INT) AS SELECT 1, 2")
    with pytest.raises(snowflake.connector.errors.Error):
        cursor.execute("SELECT * FROM broken_ctas")


def test_create_table_status_message(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE status_t (a INT)")
    assert cursor.fetchall() == [("Table STATUS_T successfully created.",)]


def test_byteint_precision(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE byteint_t (a BYTEINT)")
    columns = describe(cursor, "byteint_t")
    assert columns["A"][1] == "NUMBER(3,0)"


def test_temporary_table_metadata(emulator_port):
    connection = connect(emulator_port)
    try:
        cursor = connection.cursor()
        cursor.execute("CREATE OR REPLACE TEMPORARY TABLE temp_meta (x INT DEFAULT 4, y VARCHAR)")
        cursor.execute("INSERT INTO temp_meta (y) VALUES ('q')")
        cursor.execute("SELECT * FROM temp_meta")
        assert cursor.fetchall() == [(4, "q")]

        cursor.execute("CREATE OR REPLACE TEMPORARY TABLE temp_like LIKE temp_meta")
        columns = describe(cursor, "temp_like")
        assert columns["X"][4] == "4"

        cursor.execute("CREATE OR REPLACE TEMPORARY TABLE temp_clone CLONE temp_meta")
        cursor.execute("SELECT * FROM temp_clone")
        assert cursor.fetchall() == [(4, "q")]

        cursor.execute("CREATE OR REPLACE TABLE perm_clone CLONE temp_meta")
        cursor.execute("SELECT * FROM perm_clone")
        assert cursor.fetchall() == [(4, "q")]
    finally:
        connection.close()
