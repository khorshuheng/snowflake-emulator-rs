"""CREATE TABLE parity tests: column metadata, LIKE/CLONE, CTAS, identifiers."""

import threading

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
    """Describe a table, naming it the way it was created.

    `table` is the SQL reference, so a quoted name arrives with its quotes: a
    table created as `meta_t` is stored `META_T` and only that spelling (or
    `meta_t`, which folds to it) resolves — `"meta_t"` is a different name, as on
    a live account.
    """
    cursor.execute(f"DESCRIBE TABLE {table}")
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
        "  seq INT AUTOINCREMENT START 10 INCREMENT 2,"
        "  query_col INT"
        ")"
    )
    columns = describe(cursor, "meta_t")
    assert columns["ID"][3] == "N"  # null?
    assert columns["QTY"][4] == "5"  # default
    assert columns["LABEL"][9] == "the label"  # comment
    # Live Snowflake renders the identity clause as IDENTITY … [NO]ORDER.
    assert columns["SEQ"][4] == "IDENTITY START 10 INCREMENT 2 NOORDER"

    # Omitting an AUTOINCREMENT column generates the next sequence value.
    cursor.execute("INSERT INTO meta_t (id) VALUES (1), (2)")
    cursor.execute("SELECT id, seq FROM meta_t ORDER BY id")
    assert cursor.fetchall() == [(1, 10), (2, 12)]




def test_not_null_is_enforced(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE nn_t (id INT NOT NULL, name VARCHAR)")
    with pytest.raises(snowflake.connector.errors.Error) as error:
        cursor.execute("INSERT INTO nn_t (id) VALUES (NULL)")
    assert "non-nullable column" in str(error.value).lower()
    assert error.value.errno == 100072, error.value
    assert error.value.sqlstate == "22000", error.value
    cursor.execute("DROP TABLE IF EXISTS nn_t")


def test_check_constraint_is_enforced_with_snowflake_error(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE check_t (a INT CHECK (a > 0))")
    try:
        # NULL passes; only FALSE violates the constraint.
        cursor.execute("INSERT INTO check_t VALUES (NULL)")
        for sql in [
            "INSERT INTO check_t VALUES (-1)",
            "UPDATE check_t SET a = -1 WHERE a IS NULL",
        ]:
            with pytest.raises(snowflake.connector.errors.Error) as error:
                cursor.execute(sql)
            assert error.value.errno == 100069, error.value
            assert error.value.sqlstate == "22000", error.value
            assert "CHECK constraint" in str(error.value)
    finally:
        cursor.execute("DROP TABLE IF EXISTS check_t")


def test_alter_column_type_reaches_cursor_description(connection):
    """An ALTER that rewrites the table must still report the new wire type."""
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE alter_desc (a INT, b VARCHAR(5))")
    try:
        cursor.execute("ALTER TABLE alter_desc ALTER COLUMN a SET DATA TYPE NUMBER(10,2)")
        cursor.execute("ALTER TABLE alter_desc RENAME COLUMN b TO c")
        cursor.execute("SELECT a, c FROM alter_desc")
        columns = {column.name: column for column in cursor.description}
        assert columns["A"].precision == 10
        assert columns["A"].scale == 2
        assert "C" in columns
    finally:
        cursor.execute("DROP TABLE IF EXISTS alter_desc")


def test_describe_absent_fields_are_null_and_present_ones_are_text(connection):
    """A field a column does not have is SQL NULL, not an empty string.

    The docs example prints `NULL` for `default`, `check`, `expression`,
    `comment` and the three policy/evolution columns
    [docs: sql-reference/sql/desc-table]. The driver distinguishes `None` from
    `""`, so a client can tell "no default" from "empty default".
    """
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE desc_null_t (a INT, b VARCHAR(5) DEFAULT 'x' COMMENT 'label')"
    )
    try:
        columns = describe(cursor, "desc_null_t")
        missing = columns["A"]
        assert missing[4] is None  # default
        assert missing[7] is None  # check
        assert missing[8] is None  # expression
        assert missing[9] is None  # comment
        assert missing[10:] == (None, None, None)  # policy name, privacy domain, evolution
        present = columns["B"]
        assert present[4] == "'x'"
        assert present[9] == "label"
    finally:
        cursor.execute("DROP TABLE IF EXISTS desc_null_t")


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
    assert describe(cursor, "empty_t")["X"][1] == "NUMBER(1,0)"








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
    # A name held by the other kind in the table/view namespace, as a live
    # account reports it: `001998 (42710)` and the kind it found.
    assert error.value.errno == 1998
    assert error.value.sqlstate == "42710"
    assert "already exists as VIEW" in str(error.value)
    cursor.execute("SELECT * FROM replace_view")
    assert cursor.fetchall() == [(1,)]


def test_quoted_identifiers_keep_their_case(connection):
    cursor = connection.cursor()
    cursor.execute('CREATE OR REPLACE TABLE "MixedCase" ("ColA" INT, "order id" VARCHAR)')
    cursor.execute('INSERT INTO "MixedCase" VALUES (1, \'x\')')
    cursor.execute('SELECT "ColA" FROM "MixedCase"')
    assert cursor.fetchall() == [(1,)]
    columns = describe(cursor, '"MixedCase"')
    assert list(columns) == ["ColA", "order id"]
    assert any(row["name"] == "MixedCase" for row in show_tables(cursor))


def test_a_wrong_identifier_spelling_is_refused(connection):
    """A reference resolves against the stored spelling of the object it names.

    Measured on a live account: `CREATE TABLE meta_probe (id INT)` then
    `DESCRIBE TABLE "meta_probe"` answers `002003 (42S02) Table '"meta_probe"'
    does not exist or not authorized.`, and `SELECT * FROM "meta_probe"` answers
    the same sentence under `Object`. The quoted lower-case name is a different
    object from the one the unquoted `CREATE` made, so the driver sees a Snowflake
    error rather than a silent hit.
    """
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE spell_t (a INT)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as error:
        cursor.execute('DESCRIBE TABLE "spell_t"')
    assert error.value.errno == 2003, error.value
    assert error.value.sqlstate == "42S02", error.value
    assert 'Table \'"spell_t"\' does not exist' in str(error.value), error.value
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as error:
        cursor.execute('SELECT * FROM "spell_t"')
    assert error.value.errno == 2003, error.value
    assert 'Object \'"spell_t"\' does not exist' in str(error.value), error.value
    # The stored spelling resolves, unquoted and quoted.
    cursor.execute("SELECT * FROM SPELL_T")
    cursor.execute('SELECT * FROM "SPELL_T"')


def test_failed_ctas_leaves_no_table(connection):
    cursor = connection.cursor()
    with pytest.raises(snowflake.connector.errors.Error):
        cursor.execute("CREATE OR REPLACE TABLE broken_ctas (only_one INT) AS SELECT 1, 2")
    with pytest.raises(snowflake.connector.errors.Error):
        cursor.execute("SELECT * FROM broken_ctas")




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




def test_autoincrement_requires_a_number_column(connection):
    cursor = connection.cursor()
    with pytest.raises(snowflake.connector.errors.Error) as error:
        cursor.execute("CREATE OR REPLACE TABLE seq_bad (id VARCHAR AUTOINCREMENT)")
    assert "Autoincrement/Identity is not supported on non-numeric column" in str(
        error.value
    )
    assert error.value.errno == 2261
    assert error.value.sqlstate == "0A000"


def test_autoincrement_is_unique_across_sessions(emulator_port, connection):
    setup = connect(emulator_port)
    setup.cursor().execute("CREATE OR REPLACE TABLE seq_conc (id INT AUTOINCREMENT, v VARCHAR)")
    setup.close()

    errors = []

    def worker(name):
        session = connect(emulator_port)
        try:
            cursor = session.cursor()
            for index in range(5):
                cursor.execute(f"INSERT INTO seq_conc (v) VALUES ('{name}-{index}')")
        except Exception as error:  # pragma: no cover - reported below
            errors.append(str(error))
        finally:
            session.close()

    threads = [threading.Thread(target=worker, args=(f"w{n}",)) for n in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    cursor = connection.cursor()
    cursor.execute("SELECT COUNT(*), COUNT(DISTINCT id) FROM seq_conc")
    assert cursor.fetchall() == [(10, 10)]


def test_create_or_alter_table(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE TABLE oa_t (a INT)")
    cursor.execute("CREATE OR ALTER TABLE oa_t (a INT, b VARCHAR DEFAULT 'x')")
    assert list(describe(cursor, "oa_t")) == ["A", "B"]
    cursor.execute("INSERT INTO oa_t (a) VALUES (1)")
    cursor.execute("SELECT * FROM oa_t")
    assert cursor.fetchall() == [(1, "x")]

    # A string literal that happens to spell the clause must not steal the flag.
    cursor.execute("SELECT 'CREATE OR ALTER TABLE stolen (a INT)'")
    cursor.execute("CREATE TABLE stolen (a INT)")
    with pytest.raises(snowflake.connector.errors.Error):
        cursor.execute("CREATE TABLE stolen (a INT)")


def test_ctas_column_list_without_types(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE TABLE ctas_names (p, q) AS SELECT 1, 'abc'")
    columns = describe(cursor, "ctas_names")
    assert list(columns) == ["P", "Q"]
    # A CTAS takes each column's type from the query, and a literal is typed by
    # its own digits (live Snowflake: `NUMBER(1,0)` and `VARCHAR(3)`).
    assert columns["P"][1] == "NUMBER(1,0)"
    assert columns["Q"][1] == "VARCHAR(3)"
    cursor.execute("SELECT * FROM ctas_names")
    assert cursor.fetchall() == [(1, "abc")]


def test_create_table_requires_an_existing_namespace(connection):
    cursor = connection.cursor()
    with pytest.raises(snowflake.connector.errors.Error) as error:
        cursor.execute("CREATE TABLE no_such_db.no_such_schema.t (a INT)")
    assert "does not exist" in str(error.value)

    cursor.execute("CREATE OR REPLACE DATABASE ns_db")
    cursor.execute("CREATE TABLE ns_db.public.t (a INT)")
    with pytest.raises(snowflake.connector.errors.Error) as error:
        cursor.execute("CREATE TABLE ns_db.missing_schema.t (a INT)")
    assert "does not exist" in str(error.value)
    with pytest.raises(snowflake.connector.errors.Error) as error:
        cursor.execute("USE DATABASE no_such_db")
    assert "does not exist" in str(error.value)
