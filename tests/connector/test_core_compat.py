import datetime
import decimal
import json
import urllib.request

import pytest
import snowflake.connector


def test_connect_and_select_literal(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT 1 AS x")
    assert cursor.fetchall() == [(1,)]
    assert cursor.description[0].name == "X"


def test_current_version_is_numeric_snowflake_version(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT CURRENT_VERSION()")
    assert cursor.fetchall() == [("8.23.1",)]
    assert connection.snowflake_version == "8.23.1"


def test_ddl_dml_and_typed_roundtrip(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE typed (a INT, b VARCHAR, c DOUBLE, d BOOLEAN, e DATE, f TIMESTAMP)"
    )
    cursor.execute(
        "INSERT INTO typed VALUES (1, 'hello', 3.14, TRUE, '2024-01-01', '2024-01-01 10:20:30.123456')"
    )
    cursor.execute("SELECT * FROM typed")
    assert cursor.fetchall() == [
        (
            1,
            "hello",
            3.14,
            True,
            datetime.date(2024, 1, 1),
            datetime.datetime(2024, 1, 1, 10, 20, 30, 123456),
        )
    ]


def test_dml_rowcount(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE dml_rc (id INT, v INT)")
    cursor.execute("INSERT INTO dml_rc VALUES (1, 10), (2, 20), (3, 30)")
    assert cursor.rowcount == 3
    cursor.execute("UPDATE dml_rc SET v = v + 1 WHERE id < 3")
    assert cursor.rowcount == 2
    cursor.execute("DELETE FROM dml_rc WHERE id = 3")
    assert cursor.rowcount == 1


def test_describe_table_returns_snowflake_types(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE desc_t (a INT, b VARCHAR, c TIMESTAMP)")
    cursor.execute("DESCRIBE TABLE desc_t")
    rows = cursor.fetchall()
    assert [row[0] for row in rows] == ["A", "B", "C"]
    assert rows[0][1] == "NUMBER(38,0)"
    assert rows[1][1] == "VARCHAR(16777216)"
    assert rows[2][1] == "TIMESTAMP_NTZ(9)"


def test_bind_shapes_roundtrip(emulator_port):
    con = snowflake.connector.connect(
        user="test_user",
        password="test_password",
        account="test_account",
        host="127.0.0.1",
        port=emulator_port,
        protocol="http",
        disable_ocsp_checks=True,
        paramstyle="qmark",
    )
    try:
        cursor = con.cursor()
        cursor.execute("CREATE OR REPLACE TABLE bound (a INT, b VARCHAR)")
        cursor.execute("INSERT INTO bound VALUES (?, ?)", (42, "world"))
        cursor.execute("SELECT * FROM bound WHERE a = ?", (42,))
        assert cursor.fetchall() == [(42, "world")]

        cursor.execute("CREATE OR REPLACE TABLE batch_t (a INT, b VARCHAR)")
        cursor.executemany("INSERT INTO batch_t VALUES (?, ?)", [(1, "x"), (2, "y"), (3, "z")])
        assert cursor.rowcount == 3
        cursor.execute("SELECT * FROM batch_t ORDER BY a")
        assert cursor.fetchall() == [(1, "x"), (2, "y"), (3, "z")]

        cursor.execute("CREATE OR REPLACE TABLE ts_bind (ts TIMESTAMP_NTZ)")
        cursor.execute(
            "INSERT INTO ts_bind VALUES (?)",
            (datetime.datetime(2024, 1, 1, 10, 20, 30),),
        )
        cursor.execute("SELECT ts FROM ts_bind")
        assert cursor.fetchall() == [(datetime.datetime(2024, 1, 1, 10, 20, 30),)]

        cursor.execute("SELECT ? + 1", (decimal.Decimal("123.45"),))
        assert cursor.fetchall() == [(decimal.Decimal("124.45"),)]
    finally:
        con.close()


def test_arrow_roundtrip(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE arrow_t (a INT, b VARCHAR, c DOUBLE)")
    cursor.execute("INSERT INTO arrow_t VALUES (1, 'x', 1.5), (2, 'y', 2.5)")
    cursor.execute("SELECT * FROM arrow_t ORDER BY a")
    table = cursor.fetch_arrow_all()
    assert table is not None
    assert table.to_pylist() == [
        {"A": 1, "B": "x", "C": 1.5},
        {"A": 2, "B": "y", "C": 2.5},
    ]


def test_arrow_empty_result(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE arrow_empty (a INT, b VARCHAR)")
    cursor.execute("SELECT * FROM arrow_empty")
    assert cursor.fetch_arrow_all() is None


def test_wide_number_arrow_keeps_precision(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE wide (n NUMBER(38,0))")
    cursor.execute(f"INSERT INTO wide VALUES ({'9' * 38})")
    cursor.execute("SELECT n FROM wide")
    table = cursor.fetch_arrow_all()
    assert table is not None
    assert table.schema.field("N").type == pytest.importorskip("pyarrow").decimal128(38, 0)
    assert table.column("N")[0].as_py() == decimal.Decimal("9" * 38)




def test_a_cast_to_text_declares_text(connection):
    """`CAST(<non-text> AS VARCHAR)` reports TEXT, not the argument's type.

    The declared type is what the driver parses the value string with, so
    inheriting the argument's `NUMBER` declared a `fixed` column that carried
    text — the result was rejected instead of returned (`CAST(1 AS VARCHAR)` and
    `CAST(1.5 AS VARCHAR)` both failed).
    """
    cursor = connection.cursor()
    for sql in ("SELECT CAST(1 AS VARCHAR)", "SELECT CAST(1.5 AS VARCHAR)"):
        cursor.execute(sql)
        assert cursor.fetchall() == [("1" if "1.5" not in sql else "1.5",)], sql
        assert cursor.description[0][1] == 2, sql  # TEXT
    # A bounded cast keeps its declared length.
    cursor.execute("SELECT CAST(1 AS VARCHAR(5))")
    assert cursor.fetchall() == [("1",)]
    assert cursor.description[0][1] == 2
    assert cursor.description[0][3] == 5


def test_duplicate_projection_names_reach_the_client(connection):
    """A select list may repeat a name, and every copy reaches the client.

    The name is on the wire twice — in `rowtype` and in the arrow stream's schema
    — so the query is not a plan-time error, and a client that addresses a column
    by name sees the same label on both.
    """
    cursor = connection.cursor()
    cursor.execute("SELECT 1, 1")
    assert [column.name for column in cursor.description] == ["1", "1"]
    assert cursor.fetchall() == [(1, 1)]

    cursor.execute("SELECT 1 AS a, 2 AS a")
    assert [column.name for column in cursor.description] == ["A", "A"]
    assert cursor.fetchall() == [(1, 2)]

    # The arrow path rebuilds its schema from those names.
    cursor.execute("SELECT 1 AS a, 2 AS a")
    table = cursor.fetch_arrow_all()
    assert table is not None
    assert table.column_names == ["A", "A"]
    # By position: a dict row cannot hold both columns under one key.
    assert [table.column(i).to_pylist() for i in range(2)] == [[1], [2]]

    # A repeated name in an `INSERT … SELECT` is a positional write.
    cursor.execute("CREATE OR REPLACE TABLE dup_insert (a BOOLEAN, b BOOLEAN, c INT, d INT)")
    cursor.execute("INSERT INTO dup_insert SELECT FALSE, FALSE, 1, 2")
    cursor.execute("SELECT * FROM dup_insert")
    assert cursor.fetchall() == [(False, False, 1, 2)]


def test_invalid_sql_raises_programming_error(connection):
    cursor = connection.cursor()
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cursor.execute("SELEKT * FROM nowhere")


def test_dict_cursor(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE dict_t (a INT, b VARCHAR)")
    cursor.execute("INSERT INTO dict_t VALUES (1, 'x')")
    dict_cursor = connection.cursor(snowflake.connector.DictCursor)
    dict_cursor.execute("SELECT * FROM dict_t")
    assert dict_cursor.fetchall() == [{"A": 1, "B": "x"}]


def test_information_schema_tables_and_columns(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE info_t (a INT, b VARCHAR, c NUMBER(10,2), d TIMESTAMP_NTZ)"
    )
    cursor.execute("INSERT INTO info_t VALUES (1, 'x', 1.25, '2024-01-01 00:00:00')")
    cursor.execute(
        "SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, ROW_COUNT, BYTES "
        "FROM INFORMATION_SCHEMA.TABLES "
        "WHERE TABLE_SCHEMA = 'PUBLIC' AND TABLE_NAME = 'INFO_T'"
    )
    rows = cursor.fetchall()
    assert rows == [("EMULATOR_DB", "PUBLIC", "INFO_T", "BASE TABLE", 1, rows[0][5])]
    assert rows[0][5] > 0

    cursor.execute(
        "SELECT COLUMN_NAME, ORDINAL_POSITION, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE "
        "FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'INFO_T' ORDER BY ORDINAL_POSITION"
    )
    assert cursor.fetchall() == [
        ("A", 1, "NUMBER(38,0)", 38, 0),
        ("B", 2, "VARCHAR(16777216)", None, 0),
        ("C", 3, "NUMBER(10,2)", 10, 2),
        ("D", 4, "TIMESTAMP_NTZ(9)", None, 0),
    ]




def test_a_null_literal_arrives_as_null(connection):
    """`SELECT NULL` is a Null-typed column; the JSON encoder used to stringify
    the Arrow array and the client received the literal "NullArray(1)"."""
    cursor = connection.cursor()
    cursor.execute("SELECT NULL AS v, 1 AS w")
    assert cursor.fetchall() == [(None, 1)]
    cursor.execute("CREATE OR REPLACE FUNCTION null_body() RETURNS NUMBER AS 'NULL'")
    cursor.execute("SELECT null_body() AS v")
    assert cursor.fetchall() == [(None,)]


def test_information_schema_is_self_describing(connection):
    cursor = connection.cursor()
    cursor.execute(
        "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY SCHEMA_NAME"
    )
    assert [row[0] for row in cursor.fetchall()] == ["INFORMATION_SCHEMA", "PUBLIC"]
    cursor.execute(
        "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.VIEWS ORDER BY TABLE_NAME"
    )
    assert [row[0] for row in cursor.fetchall()] == [
        "COLUMNS",
        "DATABASES",
        "FILE_FORMATS",
        "FUNCTIONS",
        "SCHEMATA",
        "SEQUENCES",
        "STAGES",
        "TABLES",
        "VIEWS",
    ]


def test_show_sequences_cursor_description(connection):
    """`SHOW SEQUENCES` reaches the driver with Snowflake's ten columns."""
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE SEQUENCE SHOW_SEQ START = 10 INCREMENT = 5 ORDER")
    cursor.execute("SELECT SHOW_SEQ.NEXTVAL")
    assert cursor.fetchall() == [(10,)]
    cursor.execute("SHOW SEQUENCES LIKE 'SHOW_SEQ'")
    assert [column.name for column in cursor.description] == [
        "name",
        "database_name",
        "schema_name",
        "next_value",
        "interval",
        "created_on",
        "owner",
        "comment",
        "owner_role_type",
        "ordered",
    ]
    assert [column.type_code for column in cursor.description] == [2] * 10
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == "SHOW_SEQ"
    assert row[1:5] == ("EMULATOR_DB", "PUBLIC", "15", "5")
    assert row[5]
    assert row[6:] == ("ACCOUNTADMIN", "", "ROLE", "Y")


def test_sequences_work_in_a_multi_statement_request(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT 1; CREATE OR REPLACE SEQUENCE WIRE_MULTI_SEQ", num_statements=2)
    cursor.execute("SELECT 2; SHOW SEQUENCES LIKE 'WIRE_MULTI_SEQ'", num_statements=2)
    assert [row[0] for row in cursor.fetchall()] == ["WIRE_MULTI_SEQ"]
    cursor.execute("SELECT WIRE_MULTI_SEQ.NEXTVAL; DROP SEQUENCE WIRE_MULTI_SEQ", num_statements=2)


def test_information_schema_is_read_only(connection):
    cursor = connection.cursor()
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cursor.execute("INSERT INTO INFORMATION_SCHEMA.TABLES (TABLE_NAME) VALUES ('x')")


def test_numeric_precision_and_scale(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE nums ("
        "a NUMBER(38,0), b NUMBER(28,10), c NUMBER(10), "
        "d NUMBER(38,37), e NUMBER(5,5))"
    )
    cursor.execute(
        "INSERT INTO nums VALUES (1, 1.25, 2, "
        "0.0000000000000000000000000000000000001, 0.12345)"
    )
    cursor.execute("SELECT * FROM nums")
    assert [(d.name, d.precision, d.scale) for d in cursor.description] == [
        ("A", 38, 0),
        ("B", 28, 10),
        ("C", 10, 0),
        ("D", 38, 37),
        ("E", 5, 5),
    ]
    row = cursor.fetchone()
    assert row == (
        1,
        decimal.Decimal("1.2500000000"),
        2,
        decimal.Decimal("1E-37"),
        decimal.Decimal("0.12345"),
    )
    cursor.execute("DESCRIBE TABLE nums")
    assert [r[1] for r in cursor.fetchall()] == [
        "NUMBER(38,0)",
        "NUMBER(28,10)",
        "NUMBER(10,0)",
        "NUMBER(38,37)",
        "NUMBER(5,5)",
    ]


def test_case_mixing_an_integer_and_a_decimal_is_one_number(connection):
    """`CASE`/`IFF` branches of different numeric types resolve to one `NUMBER`.

    The driver parses each value against the declared type, so the resolved scale
    has to reach the wire: `THEN 1` next to `ELSE 2.5` prints `1.0`. Snowflake
    declares `NUMBER(2,1)` here; the wider precision is the integer-literal gap
    (a bare `1` is `NUMBER(38,0)`), not the branch rule.
    """
    cursor = connection.cursor()
    cursor.execute("SELECT IFF(TRUE, 1, 2.5) AS A")
    assert [
        (d.type_code, d.precision, d.scale) for d in cursor.description
    ] == [(0, 2, 1)]
    assert cursor.fetchall() == [(decimal.Decimal("1.0"),)]

    cursor.execute("CREATE OR REPLACE TABLE mixed_branches (b BOOLEAN, n NUMBER(5,2))")
    cursor.execute("INSERT INTO mixed_branches VALUES (TRUE, 2.5), (FALSE, 7.0)")
    cursor.execute("SELECT IFF(b, 1, n) AS A FROM mixed_branches ORDER BY b")
    assert [(d.precision, d.scale) for d in cursor.description] == [(5, 2)]
    assert cursor.fetchall() == [
        (decimal.Decimal("7.00"),),
        (decimal.Decimal("1.00"),),
    ]


def test_case_with_boolean_or_text_branches_keeps_its_wire_type(connection):
    """The branch rule decides `type_code`, which the driver dispatches on.

    A numeric branch beside a `BOOLEAN` becomes `BOOLEAN`; text beside a
    `BOOLEAN` keeps whichever kind comes first. A text *value* beside a number is
    read as `NUMBER(18,5)`, so its scale reaches the wire too.
    """
    cursor = connection.cursor()
    cursor.execute(
        "SELECT IFF(TRUE, 1, TRUE) AS A, IFF(TRUE, 'true', TRUE) AS B, "
        "IFF(TRUE, TRUE, 'a') AS C"
    )
    assert [(d.name, d.type_code) for d in cursor.description] == [
        ("A", 13),
        ("B", 2),
        ("C", 13),
    ]
    assert cursor.fetchall() == [(True, "true", True)]

    cursor.execute("CREATE OR REPLACE TABLE mixed_kinds (b BOOLEAN, s VARCHAR)")
    cursor.execute("INSERT INTO mixed_kinds VALUES (TRUE, '7'), (FALSE, '9.5')")
    cursor.execute("SELECT CASE WHEN b THEN 1 ELSE s END AS A FROM mixed_kinds ORDER BY b")
    assert [(d.type_code, d.precision, d.scale) for d in cursor.description] == [(0, 18, 5)]
    assert cursor.fetchall() == [
        (decimal.Decimal("9.50000"),),
        (decimal.Decimal("1.00000"),),
    ]


def test_numeric_literal_typing(connection):
    """`cursor.description` reports the digits a literal was written with.

    Snowflake types a numeric constant by the digits it spells: a trailing zero
    in the fraction is padding (`1.0` is `NUMBER(1,0)`, `2.50` is `NUMBER(2,1)`),
    and a literal no `NUMBER` can hold is a `FLOAT`.
    """
    cases = [
        ("1", 1, 0, 1),
        ("10000", 5, 0, 10000),
        ("1.0", 1, 0, 1),
        ("2.50", 2, 1, decimal.Decimal("2.5")),
        ("1000.00", 4, 0, 1000),
        ("0.1", 2, 1, decimal.Decimal("0.1")),
        ("0.01", 3, 2, decimal.Decimal("0.01")),
        ("0.0000000000001", 14, 13, decimal.Decimal("1E-13")),
        ("1e3", 4, 0, 1000),
        ("1.5e3", 4, 0, 1500),
    ]
    cursor = connection.cursor()
    for literal, precision, scale, value in cases:
        cursor.execute(f"SELECT {literal}")
        assert (cursor.description[0].precision, cursor.description[0].scale) == (
            precision,
            scale,
        ), literal
        assert cursor.fetchall() == [(value,)], literal
    cursor.execute("SELECT 1e40")
    assert cursor.description[0].type_code == 1
    assert cursor.fetchall() == [(1e40,)]


def test_random_is_a_fixed_19_0_integer_on_the_wire(connection):
    """Live's `RANDOM()` is `fixed`, precision 19, scale 0, decoded as an int.

    A seeded call repeats within one row; an unseeded call is still an int in
    the signed 64-bit range rather than DataFusion's `[0,1)` FLOAT.
    """
    cursor = connection.cursor()
    cursor.execute("SELECT RANDOM(), RANDOM(42), RANDOM(42)")
    assert [(d.type_code, d.precision, d.scale) for d in cursor.description] == [
        (0, 19, 0)
    ] * 3
    value, seeded, repeated = cursor.fetchall()[0]
    assert all(isinstance(item, int) for item in (value, seeded, repeated))
    assert -(2**63) <= value < 2**63
    assert seeded == repeated


def test_invalid_numeric_precision_rejected(connection):
    cursor = connection.cursor()
    for sql in (
        "CREATE TABLE bad_n1 (n NUMBER(5,10))",
        "CREATE TABLE bad_n2 (n NUMBER(38,38))",
        "CREATE TABLE bad_n3 (n NUMBER(0,0))",
        "CREATE TABLE bad_n4 (n NUMBER(39,0))",
        "CREATE TABLE bad_n5 (n INT(5))",
    ):
        with pytest.raises(snowflake.connector.errors.ProgrammingError):
            cursor.execute(sql)


def test_temporal_precision_roundtrip(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE temporal ("
        "ts0 TIMESTAMP(0), ts3 TIMESTAMP(3), ts6 TIMESTAMP(6), ts9 TIMESTAMP(9), "
        "ntz3 TIMESTAMP_NTZ(3), ltz6 TIMESTAMP_LTZ(6), tz6 TIMESTAMP_TZ(6), "
        "t6 TIME(6), dt6 DATETIME(6))"
    )
    cursor.execute(
        "INSERT INTO temporal VALUES ("
        "'2024-01-01 10:20:30.123456789', '2024-01-01 10:20:30.123456789', "
        "'2024-01-01 10:20:30.123456789', '2024-01-01 10:20:30.123456789', "
        "'2024-01-01 10:20:30.123456789', '2024-01-01 10:20:30.123456789', "
        "'2024-01-01 10:20:30.123456789', '10:20:30.123456789', "
        "'2024-01-01 10:20:30.123456789')"
    )
    cursor.execute("DESCRIBE TABLE temporal")
    assert [r[1] for r in cursor.fetchall()] == [
        "TIMESTAMP_NTZ(0)",
        "TIMESTAMP_NTZ(3)",
        "TIMESTAMP_NTZ(6)",
        "TIMESTAMP_NTZ(9)",
        "TIMESTAMP_NTZ(3)",
        "TIMESTAMP_LTZ(6)",
        "TIMESTAMP_TZ(6)",
        "TIME(6)",
        "TIMESTAMP_NTZ(6)",
    ]
    cursor.execute(
        "SELECT COLUMN_NAME, DATETIME_PRECISION FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_NAME = 'TEMPORAL' ORDER BY ORDINAL_POSITION"
    )
    assert cursor.fetchall() == [
        ("TS0", 0),
        ("TS3", 3),
        ("TS6", 6),
        ("TS9", 9),
        ("NTZ3", 3),
        ("LTZ6", 6),
        ("TZ6", 6),
        ("T6", 6),
        ("DT6", 6),
    ]
    cursor.execute("SELECT * FROM temporal")
    assert [(d.name, d.scale) for d in cursor.description] == [
        ("TS0", 0),
        ("TS3", 3),
        ("TS6", 6),
        ("TS9", 9),
        ("NTZ3", 3),
        ("LTZ6", 6),
        ("TZ6", 6),
        ("T6", 6),
        ("DT6", 6),
    ]
    row = cursor.fetchone()
    assert row[0] == datetime.datetime(2024, 1, 1, 10, 20, 30)
    assert row[1] == datetime.datetime(2024, 1, 1, 10, 20, 30, 123000)
    assert row[2] == datetime.datetime(2024, 1, 1, 10, 20, 30, 123456)
    assert row[3] == datetime.datetime(2024, 1, 1, 10, 20, 30, 123456)
    assert row[7] == datetime.time(10, 20, 30, 123456)


def test_temporal_arrow_units_and_nanoseconds(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE temporal_arrow ("
        "ts0 TIMESTAMP(0), ts3 TIMESTAMP(3), ts6 TIMESTAMP(6), ts9 TIMESTAMP(9), "
        "t6 TIME(6))"
    )
    cursor.execute(
        "INSERT INTO temporal_arrow VALUES ("
        "'2024-01-01 10:20:30.123456789', '2024-01-01 10:20:30.123456789', "
        "'2024-01-01 10:20:30.123456789', '2024-01-01 10:20:30.123456789', "
        "'10:20:30.123456789')"
    )
    cursor.execute("SELECT * FROM temporal_arrow")
    table = cursor.fetch_arrow_all()
    assert table is not None
    assert str(table.schema.field("TS0").type) == "timestamp[s]"
    assert str(table.schema.field("TS3").type) == "timestamp[ms]"
    assert str(table.schema.field("TS6").type) == "timestamp[us]"
    assert str(table.schema.field("TS9").type) == "timestamp[ns]"
    # The unit is nanoseconds — that is the declared precision, and live sends the
    # same shape — but the value stops at microseconds: every timestamp column is
    # stored as an `i64` microsecond count, because a nanosecond count cannot span
    # the documented 0001..9999 range (`docs/date-time-functions.md`). Live keeps
    # the trailing 789.
    assert table.column("TS9")[0].value == 1_704_104_430_123_456_000
    assert table.column("T6")[0].as_py() == datetime.time(10, 20, 30, 123456)


def test_timestamp_range_through_the_driver(connection):
    """The documented year range, fetched the way a client fetches it.

    An `i64` nanosecond count spans 1677-09-21 to 2262-04-11, so a
    nanosecond-stored `TIMESTAMP_NTZ(9)` turned year 1 into NULL. Live answers
    both ends; the emulator stores microseconds, so it can too — with the
    fractional digits stopping at six. Measured on a live account: the same
    query returns `0001-01-01 00:00:00.000` and `9999-12-31 23:59:59.999`.
    """
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE wide_years (v TIMESTAMP_NTZ(9))")
    cursor.execute(
        "INSERT INTO wide_years VALUES "
        "('0001-01-01 00:00:00.123456'), ('9999-12-31 23:59:59.999999')"
    )
    cursor.execute("SELECT v FROM wide_years ORDER BY v")
    assert [r[0] for r in cursor.fetchall()] == [
        datetime.datetime(1, 1, 1, 0, 0, 0, 123456),
        datetime.datetime(9999, 12, 31, 23, 59, 59, 999999),
    ]
    # The declared precision is unchanged, so a driver still reads nine digits.
    assert [(d.name, d.scale) for d in cursor.description] == [("V", 9)]
    cursor.execute(
        "SELECT TO_VARCHAR(v, 'YYYY-MM-DD HH24:MI:SS.FF9') FROM wide_years ORDER BY v"
    )
    assert [r[0] for r in cursor.fetchall()] == [
        "0001-01-01 00:00:00.123456000",
        "9999-12-31 23:59:59.999999000",
    ]
    # A comparison against a bare string literal is a timestamp comparison, not a
    # nanosecond cast of the literal (which cannot hold `1500-01-01`).
    cursor.execute("SELECT COUNT(*) FROM wide_years WHERE v > '1500-01-01'")
    assert cursor.fetchone()[0] == 1
    # Arrow cannot encode these values as an `i64` nanosecond count, so the driver
    # falls back to microseconds — the downgrade live's driver makes when the
    # value has no sub-microsecond digit to lose.
    cursor.execute("SELECT v FROM wide_years ORDER BY v")
    table = cursor.fetch_arrow_all()
    assert table is not None
    assert str(table.schema.field("V").type) == "timestamp[us]"
    assert table.column("V")[0].as_py() == datetime.datetime(1, 1, 1, 0, 0, 0, 123456)


def test_char_default_and_explicit_lengths(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE lengths ("
        "c CHAR, c5 CHAR(5), v VARCHAR(20), b BINARY(16))"
    )
    cursor.execute("DESCRIBE TABLE lengths")
    assert [r[1] for r in cursor.fetchall()] == [
        "VARCHAR(1)",
        "VARCHAR(5)",
        "VARCHAR(20)",
        "BINARY(16)",
    ]
    cursor.execute(
        "SELECT COLUMN_NAME, CHARACTER_MAXIMUM_LENGTH FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_NAME = 'LENGTHS' ORDER BY ORDINAL_POSITION"
    )
    assert cursor.fetchall() == [
        ("C", 1),
        ("C5", 5),
        ("V", 20),
        ("B", 16),
    ]


def test_native_time_storage_update_delete(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE time_native (id INT, t TIME(6))")
    cursor.execute(
        "INSERT INTO time_native VALUES "
        "(1, '10:20:30.123456'), (2, '11:22:33.654321')"
    )
    cursor.execute("UPDATE time_native SET t = '12:00:00.111111' WHERE id = 1")
    cursor.execute("SELECT t FROM time_native WHERE id = 1")
    assert cursor.fetchone() == (datetime.time(12, 0, 0, 111111),)
    cursor.execute("DELETE FROM time_native WHERE t = '11:22:33.654321'")
    cursor.execute("SELECT COUNT(*) FROM time_native")
    assert cursor.fetchone() == (1,)


def test_session_timezone_and_timestamp_type_mapping(connection):
    # The parameter name is the literal `TIMEZONE`; the connector's
    # `PARAMETER_TIMEZONE` constant does not exist in 5.2.0, and importing it
    # made this test fail for a reason unrelated to the emulator.
    assert connection._session_parameters["TIMEZONE"] == "America/Los_Angeles"
    cursor = connection.cursor()
    cursor.execute("ALTER SESSION SET TIMEZONE = 'UTC'")
    cursor.execute("ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = 'TIMESTAMP_LTZ'")
    cursor.execute("CREATE OR REPLACE TABLE mapped_ltz (a TIMESTAMP)")
    cursor.execute("DESCRIBE TABLE mapped_ltz")
    assert cursor.fetchall()[0][1] == "TIMESTAMP_LTZ(9)"

    cursor.execute("ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = 'TIMESTAMP_TZ'")
    cursor.execute("CREATE OR REPLACE TABLE mapped_tz (a TIMESTAMP)")
    cursor.execute("DESCRIBE TABLE mapped_tz")
    assert cursor.fetchall()[0][1] == "TIMESTAMP_TZ(9)"

    cursor.execute("ALTER SESSION UNSET TIMESTAMP_TYPE_MAPPING")
    cursor.execute("CREATE OR REPLACE TABLE mapped_ntz (a TIMESTAMP)")
    cursor.execute("DESCRIBE TABLE mapped_ntz")
    assert cursor.fetchall()[0][1] == "TIMESTAMP_NTZ(9)"

    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cursor.execute("ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = 'NOPE'")


def test_type_max_lengths(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE TABLE max_varchar (v VARCHAR(134217728))")
    cursor.execute("CREATE TABLE max_binary (b BINARY(67108864))")
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cursor.execute("CREATE TABLE too_long_varchar (v VARCHAR(134217729))")
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cursor.execute("CREATE TABLE too_long_binary (b BINARY(67108865))")


def test_timestamp_tz_offset_display(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE tz_show (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute(
        "INSERT INTO tz_show VALUES (1, '2024-01-01 10:00:00.123456 +0100')"
    )
    cursor.execute("INSERT INTO tz_show VALUES (2, '2024-01-01 10:00:00.123456')")
    cursor.execute("INSERT INTO tz_show VALUES (%s, %s)", (3, "2024-01-01 10:00:00 +0200"))

    cursor.execute("SELECT * FROM tz_show ORDER BY id")
    rows = cursor.fetchall()
    assert rows[0][1].utcoffset() == datetime.timedelta(hours=1)
    assert rows[0][1].replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 10, 0, 0, 123456)
    assert rows[1][1].utcoffset() == datetime.timedelta(hours=-8)
    assert rows[1][1].replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 10, 0, 0, 123456)
    assert rows[2][1].utcoffset() == datetime.timedelta(hours=2)

    cursor.execute("SELECT ts AS x FROM tz_show WHERE id = 1")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=1)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 10, 0, 0, 123456)


def test_timestamp_tz_extract_and_casts(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE tz_funcs (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute("INSERT INTO tz_funcs VALUES (1, '2024-01-01 00:30:00.123456 +0100')")
    cursor.execute("INSERT INTO tz_funcs VALUES (2, '2024-01-01 23:30:00.654321 +0100')")
    cursor.execute("INSERT INTO tz_funcs VALUES (3, '2024-01-01 00:30:00.123456 -0530')")

    cursor.execute("SELECT id, EXTRACT(HOUR FROM ts) FROM tz_funcs ORDER BY id")
    assert [r[1] for r in cursor.fetchall()] == [0, 23, 0]
    cursor.execute("SELECT id, DATE_PART('hour', ts) FROM tz_funcs ORDER BY id")
    assert [r[1] for r in cursor.fetchall()] == [0, 23, 0]
    cursor.execute(
        "SELECT id, TIMEZONE_HOUR(ts), TIMEZONE_MINUTE(ts) FROM tz_funcs ORDER BY id"
    )
    assert cursor.fetchall() == [(1, 1, 0), (2, 1, 0), (3, -5, -30)]
    cursor.execute("SELECT id, CAST(ts AS TIMESTAMP_NTZ) FROM tz_funcs ORDER BY id")
    assert cursor.fetchall() == [
        (1, datetime.datetime(2024, 1, 1, 0, 30, 0, 123456)),
        (2, datetime.datetime(2024, 1, 1, 23, 30, 0, 654321)),
        (3, datetime.datetime(2024, 1, 1, 0, 30, 0, 123456)),
    ]
    cursor.execute("SELECT id, CAST(ts AS DATE) FROM tz_funcs ORDER BY id")
    assert [r[1] for r in cursor.fetchall()] == [
        datetime.date(2024, 1, 1),
        datetime.date(2024, 1, 1),
        datetime.date(2024, 1, 1),
    ]


def test_timestamp_tz_date_functions_and_formatting(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE tz_dates (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute("INSERT INTO tz_dates VALUES (1, '2024-01-01 00:30:00.123456 +0100')")

    cursor.execute("SELECT DATE_TRUNC('day', ts) AS d FROM tz_dates")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=1)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 1, 1)

    cursor.execute("SELECT DATEADD('day', 1, ts) AS d FROM tz_dates")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=1)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 1, 2, 0, 30, 0, 123456)

    cursor.execute("SELECT ts + INTERVAL '1 day' AS d FROM tz_dates")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=1)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 1, 2, 0, 30, 0, 123456)

    cursor.execute("SELECT DATEDIFF('hour', ts, ts) AS d FROM tz_dates")
    assert cursor.fetchone()[0] == 0

    cursor.execute("SELECT TO_CHAR(ts) AS d FROM tz_dates")
    assert cursor.fetchone()[0] == "2024-01-01 00:30:00.123 +0100"
    cursor.execute("SELECT CAST(ts AS VARCHAR) AS d FROM tz_dates")
    assert cursor.fetchone()[0] == "2024-01-01 00:30:00.123 +0100"


def test_timestamp_tz_update_offsets(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE tz_updates (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute("INSERT INTO tz_updates VALUES (1, '2024-01-01 00:30:00 +0100')")
    cursor.execute("INSERT INTO tz_updates VALUES (2, '2024-01-01 23:30:00 +0100')")

    cursor.execute(
        "UPDATE tz_updates SET ts = '2024-02-01 12:00:00.123456 +0200' WHERE id = 1"
    )
    cursor.execute("SELECT ts FROM tz_updates WHERE id = 1")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=2)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 2, 1, 12, 0, 0, 123456)

    cursor.execute("UPDATE tz_updates SET ts = ts + INTERVAL '1 day' WHERE id = 2")
    cursor.execute("SELECT ts FROM tz_updates WHERE id = 2")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=1)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 1, 2, 23, 30)

    cursor.execute(
        "UPDATE tz_updates SET ts = '2024-03-01 01:00:00 -0500' "
        "WHERE EXTRACT(HOUR FROM ts) = 23"
    )
    cursor.execute("SELECT ts FROM tz_updates WHERE id = 2")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=-5)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 3, 1, 1, 0)


def test_timestamp_tz_insert_select_sources(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE tz_src (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute(
        "INSERT INTO tz_src VALUES "
        "(1, '2024-01-01 10:00:00.123456 +0100'), "
        "(2, '2024-01-01 11:00:00.654321 +0200')"
    )

    cursor.execute("CREATE OR REPLACE TABLE tz_copy (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute("INSERT INTO tz_copy SELECT id, ts FROM tz_src")
    cursor.execute("SELECT id, ts FROM tz_copy ORDER BY id")
    rows = cursor.fetchall()
    assert rows[0][1].utcoffset() == datetime.timedelta(hours=1)
    assert rows[1][1].utcoffset() == datetime.timedelta(hours=2)
    assert rows[0][1].replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 10, 0, 0, 123456)

    cursor.execute(
        "INSERT INTO tz_copy SELECT id, '2024-02-02 01:00:00 -0530'::TIMESTAMP_TZ "
        "FROM tz_src WHERE id = 1"
    )
    cursor.execute("SELECT ts FROM tz_copy WHERE id = 1 ORDER BY ts DESC")
    value = cursor.fetchall()[0][0]
    assert value.utcoffset() == datetime.timedelta(hours=-5, minutes=-30)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 2, 2, 1, 0)

    cursor.execute("CREATE OR REPLACE TABLE tz_reordered (ts TIMESTAMP_TZ(6), id INT)")
    cursor.execute("INSERT INTO tz_reordered (ts, id) SELECT ts, id FROM tz_src WHERE id = 2")
    cursor.execute("SELECT ts, id FROM tz_reordered")
    assert cursor.fetchone()[0].utcoffset() == datetime.timedelta(hours=2)

    cursor.execute("CREATE OR REPLACE TABLE tz_derived (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute(
        "INSERT INTO tz_derived SELECT id, DATEADD('day', 1, ts) FROM tz_src WHERE id = 1"
    )
    cursor.execute("SELECT ts FROM tz_derived")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=1)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 1, 2, 10, 0, 0, 123456)

    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cursor.execute("INSERT INTO tz_derived SELECT id, CURRENT_TIMESTAMP() FROM tz_src")


def test_timestamp_tz_grouping_offset_selection(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE tz_group (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute(
        "INSERT INTO tz_group VALUES "
        "(1, '2024-01-01 10:00:00 +0100'), "
        "(2, '2024-01-01 11:00:00 +0200'), "
        "(3, '2024-01-01 04:00:00 -0500'), "
        "(4, '2024-01-01 12:00:00 +0300')"
    )

    cursor.execute("SELECT DISTINCT ts FROM tz_group")
    rows = cursor.fetchall()
    assert len(rows) == 1
    assert rows[0][0].utcoffset() == datetime.timedelta(hours=-5)
    assert rows[0][0].replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 4, 0)

    cursor.execute("SELECT ts, COUNT(*) FROM tz_group GROUP BY ts")
    rows = cursor.fetchall()
    assert len(rows) == 1
    assert rows[0][0].utcoffset() == datetime.timedelta(hours=-5)
    assert rows[0][1] == 4

    cursor.execute("SELECT MIN(ts) AS mn, MAX(ts) AS mx FROM tz_group")
    minimum, maximum = cursor.fetchone()
    assert minimum.utcoffset() == datetime.timedelta(hours=-5)
    assert maximum.utcoffset() == datetime.timedelta(hours=-5)
    assert minimum.replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 4, 0)
    assert maximum.replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 4, 0)

    cursor.execute("SELECT DISTINCT id, ts FROM tz_group ORDER BY id")
    rows = cursor.fetchall()
    assert [row[0] for row in rows] == [1, 2, 3, 4]
    assert [row[1].utcoffset() for row in rows] == [
        datetime.timedelta(hours=1),
        datetime.timedelta(hours=2),
        datetime.timedelta(hours=-5),
        datetime.timedelta(hours=3),
    ]

    cursor.execute("SELECT ts FROM tz_group UNION SELECT ts FROM tz_group")
    rows = cursor.fetchall()
    assert len(rows) == 1
    assert rows[0][0].utcoffset() == datetime.timedelta(hours=-5)

    cursor.execute("SELECT ts FROM tz_group UNION ALL SELECT ts FROM tz_group")
    assert len(cursor.fetchall()) == 8


def test_timestamp_tz_select_casts(connection):
    cursor = connection.cursor()
    cursor.execute(
        "SELECT '2024-01-01 10:00:00 +0100'::TIMESTAMP_TZ AS double_colon, "
        "TIMESTAMP_TZ '2024-01-01 10:00:00 -0530' AS typed_literal, "
        "CAST('2024-01-01 10:00:00 +0200' AS TIMESTAMP_TZ) AS cast_col"
    )
    row = cursor.fetchone()
    assert row[0].utcoffset() == datetime.timedelta(hours=1)
    assert row[1].utcoffset() == datetime.timedelta(hours=-5, minutes=-30)
    assert row[2].utcoffset() == datetime.timedelta(hours=2)
    assert [value.replace(tzinfo=None) for value in row] == [
        datetime.datetime(2024, 1, 1, 10, 0),
        datetime.datetime(2024, 1, 1, 10, 0),
        datetime.datetime(2024, 1, 1, 10, 0),
    ]

    cursor.execute("SELECT '2024-01-01 10:00:00'::TIMESTAMP_TZ")
    assert cursor.fetchone()[0].utcoffset() == datetime.timedelta(hours=-8)
    cursor.execute("SELECT CAST(TIMESTAMP '2024-01-01 10:00:00' AS TIMESTAMP_TZ)")
    assert cursor.fetchone()[0].utcoffset() == datetime.timedelta(hours=-8)

    cursor.execute("ALTER SESSION SET TIMEZONE = 'UTC'")
    cursor.execute("SELECT '2024-01-01 10:00:00'::TIMESTAMP_TZ")
    assert cursor.fetchone()[0].utcoffset() == datetime.timedelta(0)
    cursor.execute("SELECT '2024-01-01 10:00:00 +0100'::TIMESTAMP_TZ")
    assert cursor.fetchone()[0].utcoffset() == datetime.timedelta(hours=1)

    cursor.execute("SELECT DATEADD('day', 1, '2024-01-01 10:00:00 +0100'::TIMESTAMP_TZ)")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=1)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 1, 2, 10, 0)
    cursor.execute("SELECT EXTRACT(HOUR FROM '2024-01-01 10:00:00 +0100'::TIMESTAMP_TZ)")
    assert cursor.fetchone()[0] == 10


def test_timestamp_tz_nested_expressions(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE tz_nested (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute(
        "INSERT INTO tz_nested VALUES "
        "(1, '2024-01-01 10:00:00.123456 +0100'), "
        "(2, '2024-01-01 11:00:00.654321 +0200')"
    )

    cursor.execute(
        "SELECT id, EXTRACT(HOUR FROM CASE WHEN id = 1 THEN ts ELSE DATEADD('hour', 2, ts) END) "
        "FROM tz_nested ORDER BY id"
    )
    assert cursor.fetchall() == [(1, 10), (2, 13)]

    cursor.execute(
        "SELECT DATEADD('day', 1, CASE WHEN id = 1 THEN ts ELSE DATEADD('hour', 2, ts) END) "
        "FROM tz_nested ORDER BY id"
    )
    values = [row[0] for row in cursor.fetchall()]
    assert values[0].utcoffset() == datetime.timedelta(hours=1)
    assert values[1].utcoffset() == datetime.timedelta(hours=2)
    assert values[1].replace(tzinfo=None) == datetime.datetime(2024, 1, 2, 13, 0, 0, 654321)

    cursor.execute(
        "SELECT DATEADD('hour', 1, COALESCE(ts, DATEADD('day', 9, ts))) "
        "FROM tz_nested ORDER BY id"
    )
    values = [row[0] for row in cursor.fetchall()]
    assert [value.utcoffset() for value in values] == [
        datetime.timedelta(hours=1),
        datetime.timedelta(hours=2),
    ]

    cursor.execute(
        "SELECT TO_CHAR(DATEADD('hour', 2, CASE WHEN id = 1 THEN ts ELSE ts END)) "
        "FROM tz_nested ORDER BY 1"
    )
    assert [row[0] for row in cursor.fetchall()] == [
        "2024-01-01 12:00:00.123 +0100",
        "2024-01-01 13:00:00.654 +0200",
    ]

    cursor.execute("CREATE OR REPLACE TABLE tz_nested2 (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute("INSERT INTO tz_nested2 VALUES (3, '2024-01-01 10:00:00 -0500')")
    # `ORDER BY` is required: a positional assertion over an unordered
    # `UNION ALL` depends on scan order and failed intermittently.
    cursor.execute(
        "SELECT ts FROM tz_nested UNION ALL SELECT ts FROM tz_nested2 ORDER BY 1"
    )
    offsets = [row[0].utcoffset() for row in cursor.fetchall()]
    assert offsets == [
        datetime.timedelta(hours=1),
        datetime.timedelta(hours=2),
        datetime.timedelta(hours=-5),
    ]


def test_wildcard_queries_do_not_break_offset_rewrites(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT * FROM (SELECT 1 AS x) s")
    assert cursor.fetchall() == [(1,)]

    cursor.execute("CREATE OR REPLACE TABLE wildcard_tz (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute("INSERT INTO wildcard_tz VALUES (1, '2024-01-01 10:00:00 +0100')")
    cursor.execute("SELECT * FROM wildcard_tz a JOIN wildcard_tz b ON a.id = b.id")
    row = cursor.fetchone()
    assert row[0] == 1
    assert row[2] == 1
    assert row[1].replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 10, 0)

    cursor.execute("SELECT * EXCLUDE (id) FROM wildcard_tz")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=1)


def test_timestamp_tz_window_min_max_offsets(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE tz_window (id INT, ts TIMESTAMP_TZ(6))")
    cursor.execute(
        "INSERT INTO tz_window VALUES "
        "(1, '2024-01-01 10:00:00 +0100'), "
        "(1, '2024-01-01 11:00:00 +0200'), "
        "(2, '2024-01-01 12:00:00 +0300')"
    )

    cursor.execute(
        "SELECT id, MIN(ts) OVER (PARTITION BY id) AS m FROM tz_window ORDER BY id, m"
    )
    rows = cursor.fetchall()
    assert [row[0] for row in rows] == [1, 1, 2]
    assert rows[0][1].utcoffset() == datetime.timedelta(hours=1)
    assert rows[1][1].utcoffset() == datetime.timedelta(hours=1)
    assert rows[2][1].utcoffset() == datetime.timedelta(hours=3)
    assert rows[0][1].replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 10, 0)

    cursor.execute("SELECT MAX(ts) OVER () AS m FROM tz_window")
    values = [row[0] for row in cursor.fetchall()]
    assert all(value.utcoffset() == datetime.timedelta(hours=1) for value in values)
    assert all(
        value.replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 10, 0)
        for value in values
    )


def test_timestamp_tz_insert_select_keeps_bindings(emulator_port):
    con = snowflake.connector.connect(
        user="test_user",
        password="test_password",
        account="test_account",
        host="127.0.0.1",
        port=emulator_port,
        protocol="http",
        disable_ocsp_checks=True,
        paramstyle="qmark",
    )
    try:
        cursor = con.cursor()
        cursor.execute("CREATE OR REPLACE TABLE tz_bind_src (id INT, ts TIMESTAMP_TZ(6))")
        cursor.execute(
            "INSERT INTO tz_bind_src VALUES (1, '2024-01-01 10:00:00 +0100'), "
            "(2, '2024-01-01 11:00:00 +0200')"
        )
        cursor.execute("CREATE OR REPLACE TABLE tz_bind_copy (id INT, ts TIMESTAMP_TZ(6))")
        cursor.execute(
            "INSERT INTO tz_bind_copy (id, ts) SELECT ?, ts FROM tz_bind_src WHERE id = ?",
            (7, 1),
        )
        cursor.execute("INSERT INTO tz_bind_copy SELECT id + 10, ts FROM tz_bind_src WHERE id = ?", (2,))
        cursor.execute("SELECT id, ts FROM tz_bind_copy ORDER BY id")
        rows = cursor.fetchall()
        assert [row[0] for row in rows] == [7, 12]
        assert rows[0][1].utcoffset() == datetime.timedelta(hours=1)
        assert rows[1][1].utcoffset() == datetime.timedelta(hours=2)
    finally:
        con.close()


def test_union_reports_the_widened_decimal_type(connection):
    # The branches are converted to a common type, and the driver parses each
    # value against the declared scale, so the scale has to follow the widened
    # type rather than the first branch's.
    cursor = connection.cursor()
    cursor.execute("SELECT 1 UNION ALL SELECT 2.5")
    assert sorted(cursor.fetchall()) == [
        (decimal.Decimal("1.0"),),
        (decimal.Decimal("2.5"),),
    ]
    assert cursor.description[0][5] == 1


def test_timestamp_tz_insert_select_union_distinct(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE tz_union_src (ts TIMESTAMP_TZ(6))")
    cursor.execute(
        "INSERT INTO tz_union_src VALUES "
        "('2024-01-01 10:00:00 +0100'), "
        "('2024-01-01 11:00:00 +0200'), "
        "('2024-01-01 04:00:00 -0500')"
    )
    cursor.execute("CREATE OR REPLACE TABLE tz_union_dst (ts TIMESTAMP_TZ(6))")
    cursor.execute(
        "INSERT INTO tz_union_dst SELECT ts FROM tz_union_src UNION SELECT ts FROM tz_union_src"
    )
    cursor.execute("SELECT COUNT(*) FROM tz_union_dst")
    assert cursor.fetchone()[0] == 1
    cursor.execute("SELECT ts FROM tz_union_dst")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=-5)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 4, 0)



def test_sql_api_time_binary_and_timezone_rendering(emulator_port):
    connection = snowflake.connector.connect(
        user="test_user",
        password="test_password",
        account="test_account",
        host="127.0.0.1",
        port=emulator_port,
        protocol="http",
        disable_ocsp_checks=True,
    )
    try:
        cursor = connection.cursor()
        cursor.execute(
            "CREATE OR REPLACE TABLE api_types "
            "(t TIME(6), bin BINARY(8), tz TIMESTAMP_TZ(6), ltz TIMESTAMP_LTZ(6))"
        )
        cursor.execute(
            "INSERT INTO api_types VALUES "
            "('10:20:30.123456', '0A0B', '2024-01-01 10:00:00 +0100', "
            "'2024-01-01 10:00:00 +0100')"
        )
    finally:
        connection.close()

    request = urllib.request.Request(
        f"http://127.0.0.1:{emulator_port}/api/v2/statements",
        data=json.dumps({"statement": "SELECT t, bin, tz, ltz FROM api_types"}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request) as response:
        payload = json.load(response)
    row = payload["data"][0]
    # `TIME_OUTPUT_FORMAT` defaults to `HH24:MI:SS` (Snowflake's own default),
    # so the fractional part is not rendered; the value still round-trips
    # through the connector (see `test_time_output_format_adds_fraction`).
    assert row[0] == "10:20:30"
    assert row[1] == "0A0B"
    assert row[2] == "2024-01-01 10:00:00.000 +0100"
    # LTZ renders through TIMESTAMP_OUTPUT_FORMAT, whose default ends in
    # `TZHTZM`; the value is the session zone (America/Los_Angeles) wallclock.
    assert row[3] == "2024-01-01 01:00:00.000 -0800"


def test_time_and_binary_bind_paths(emulator_port):
    con = snowflake.connector.connect(
        user="test_user",
        password="test_password",
        account="test_account",
        host="127.0.0.1",
        port=emulator_port,
        protocol="http",
        disable_ocsp_checks=True,
        paramstyle="qmark",
    )
    try:
        cursor = con.cursor()
        cursor.execute("CREATE OR REPLACE TABLE bind_types (id INT, t TIME(6), b BINARY(8))")
        cursor.execute(
            "INSERT INTO bind_types VALUES (?, ?, ?)",
            (1, "11:22:33.654321", "0A0B"),
        )
        cursor.execute(
            "INSERT INTO bind_types VALUES (?, ?, ?)",
            (2, datetime.time(12, 0, 0, 111111), b"\xab\xcd"),
        )
        cursor.execute("SELECT * FROM bind_types ORDER BY id")
        rows = cursor.fetchall()
        assert rows[0] == (1, datetime.time(11, 22, 33, 654321), bytearray(b"\x0a\x0b"))
        assert rows[1] == (2, datetime.time(12, 0, 0, 111111), bytearray(b"\xab\xcd"))

        cursor.execute("UPDATE bind_types SET t = ? WHERE id = ?", ("13:14:15.222222", 1))
        cursor.execute("SELECT t FROM bind_types WHERE id = 1")
        assert cursor.fetchone()[0] == datetime.time(13, 14, 15, 222222)
    finally:
        con.close()


def test_alter_table_temporal_columns(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE alter_types (id INT)")
    cursor.execute("ALTER TABLE alter_types ADD COLUMN ts TIMESTAMP_TZ(6)")
    cursor.execute("ALTER TABLE alter_types ADD COLUMN t TIME(6)")
    cursor.execute(
        "INSERT INTO alter_types VALUES "
        "(1, '2024-01-01 10:00:00 +0100', '10:20:30.123456')"
    )
    cursor.execute("SELECT * FROM alter_types")
    row = cursor.fetchone()
    assert row[1].utcoffset() == datetime.timedelta(hours=1)
    assert row[1].replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 10, 0)
    assert row[2] == datetime.time(10, 20, 30, 123456)

    cursor.execute("DESCRIBE TABLE alter_types")
    assert [row[1] for row in cursor.fetchall()] == [
        "NUMBER(38,0)",
        "TIMESTAMP_TZ(6)",
        "TIME(6)",
    ]


def test_ctas_preserves_declared_types_and_tz_offsets(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE ctas_source "
        "(t TIME(6), bin BINARY(8), v VARIANT, ts TIMESTAMP_TZ(6))"
    )
    cursor.execute(
        "INSERT INTO ctas_source VALUES "
        "('10:20:30.123456', '0A0B', '{\"a\":1}', '2024-01-01 10:00:00 +0100')"
    )
    cursor.execute("CREATE OR REPLACE TABLE ctas_copy AS SELECT t, bin, v, ts FROM ctas_source")
    cursor.execute("DESCRIBE TABLE ctas_copy")
    assert [row[1] for row in cursor.fetchall()] == [
        "TIME(6)",
        "BINARY(8)",
        "VARIANT",
        "TIMESTAMP_TZ(6)",
    ]
    cursor.execute("SELECT t, bin, v, ts FROM ctas_copy")
    row = cursor.fetchone()
    assert row[0] == datetime.time(10, 20, 30, 123456)
    assert row[1] == bytearray(b"\x0a\x0b")
    assert row[3].utcoffset() == datetime.timedelta(hours=1)


def test_int_supports_full_number_38_0_range(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE int_range (i INT, n NUMBER(38,0))")
    cursor.execute(
        "INSERT INTO int_range VALUES (10000000000000000000, 10000000000000000000)"
    )
    cursor.execute("SELECT i, n FROM int_range")
    assert cursor.fetchone() == (10_000_000_000_000_000_000, 10_000_000_000_000_000_000)


def test_empty_results_still_describe_their_columns(connection):
    """A result with no rows still has to carry its schema.

    The driver builds the result schema from the arrow stream, so an empty body
    for a 0-row result used to fail with "must either specify a row count or at
    least one column" — an empty `SHOW TABLES` broke every client.
    """
    cursor = connection.cursor()

    cursor.execute("SELECT 1 AS x WHERE 1 = 0")
    assert [column.name for column in cursor.description] == ["X"]
    assert cursor.fetchall() == []

    cursor.execute("CREATE SCHEMA IF NOT EXISTS empty_schema")
    cursor.execute("USE SCHEMA empty_schema")
    assert cursor.fetchall() == [("Statement executed successfully.",)]

    cursor.execute("SHOW TABLES")
    assert cursor.fetchall() == []
    # Snowflake's `SHOW` results use lower-case column names, and the shape opens
    # with `created_on` — the same three the statement is addressed by follow.
    assert [column.name for column in cursor.description][:4] == [
        "created_on",
        "name",
        "database_name",
        "schema_name",
    ]

    # `USE` reports a status row, and the remaining statements with no columns
    # advertise no arrow payload rather than an empty one.
    cursor.execute("USE SCHEMA emulator_db.public")
    assert cursor.fetchall() == [("Statement executed successfully.",)]


def test_quoted_alias_and_show_filter_reach_the_client(connection):
    """A quoted alias is reported as written, and `SHOW … LIKE` filters.

    Both are name-addressed by clients: a `DictCursor` key or a pandas label has
    to match what Snowflake reports, and a filter that returns everything is
    indistinguishable from "no filter" until someone counts the rows.
    """
    import snowflake.connector

    cursor = connection.cursor()
    cursor.execute('SELECT 1 AS "Mixed Case", 2 AS plain')
    assert [column.name for column in cursor.description] == ["Mixed Case", "PLAIN"]
    dict_cursor = connection.cursor(snowflake.connector.DictCursor)
    dict_cursor.execute('SELECT 1 AS "Mixed Case"')
    assert list(dict_cursor.fetchone()) == ["Mixed Case"]

    cursor.execute("CREATE OR REPLACE TABLE like_filter_t (i INT)")
    try:
        cursor.execute("SHOW TABLES LIKE 'LIKE_FILTER_T'")
        # `name` is column 1: `created_on` leads the shape.
        assert [row[1] for row in cursor.fetchall()] == ["LIKE_FILTER_T"]
        cursor.execute("SHOW TABLES LIKE 'LIKE_FILTER_NOPE'")
        assert cursor.fetchall() == []
    finally:
        cursor.execute("DROP TABLE IF EXISTS like_filter_t")


def test_update_from_keeps_unassigned_columns_and_offsets(connection):
    """`UPDATE … FROM` applies one update per matched row, so the columns it does
    not assign — including a TIMESTAMP_TZ value's own offset — survive."""
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE uf_target "
        "(id INT, label VARCHAR, ts TIMESTAMP_TZ(6))"
    )
    cursor.execute(
        "INSERT INTO uf_target VALUES "
        "(1, 'old', '2024-01-01 10:00:00.123456 +0100'), "
        "(2, 'keep', '2024-01-01 10:00:00.654321 +0200')"
    )
    cursor.execute("CREATE OR REPLACE TABLE uf_source (id INT, label VARCHAR)")
    cursor.execute("INSERT INTO uf_source VALUES (1, 'new')")

    cursor.execute(
        "UPDATE uf_target SET label = uf_source.label FROM uf_source "
        "WHERE uf_target.id = uf_source.id"
    )
    assert cursor.rowcount in (None, -1, 1)

    cursor.execute("SELECT id, label, ts FROM uf_target ORDER BY id")
    rows = cursor.fetchall()
    assert [row[1] for row in rows] == ["new", "keep"]
    assert rows[0][2].utcoffset() == datetime.timedelta(hours=1)
    assert rows[1][2].utcoffset() == datetime.timedelta(hours=2)
    assert rows[0][2].replace(tzinfo=None) == datetime.datetime(2024, 1, 1, 10, 0, 0, 123456)


def test_update_from_reports_multi_joined_rows(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE mj_target (k INT, v INT)")
    cursor.execute("INSERT INTO mj_target VALUES (0, 10)")
    cursor.execute("CREATE OR REPLACE TABLE mj_source (k INT, v INT)")
    cursor.execute("INSERT INTO mj_source VALUES (0, 11), (0, 12)")

    cursor.execute(
        "UPDATE mj_target SET v = mj_source.v FROM mj_source "
        "WHERE mj_target.k = mj_source.k"
    )
    # The query result is decoded by the driver: both counts are integers.
    assert cursor.fetchall() == [(1, 1)]

    cursor.execute("ALTER SESSION SET ERROR_ON_NONDETERMINISTIC_UPDATE = TRUE")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as failure:
        cursor.execute(
            "UPDATE mj_target SET v = mj_source.v FROM mj_source "
            "WHERE mj_target.k = mj_source.k"
        )
    assert "Duplicate DML row" in str(failure.value)
    cursor.execute("ALTER SESSION SET ERROR_ON_NONDETERMINISTIC_UPDATE = FALSE")


def test_update_from_moves_the_timestamp_tz_offset_with_the_instant(connection):
    """Assigning a TIMESTAMP_TZ column from a joined table writes the source
    row's offset into the hidden column, not the target row's old one."""
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE uft_target (id INT, ts TIMESTAMP_TZ(6))"
    )
    cursor.execute("INSERT INTO uft_target VALUES (1, '2024-01-01 10:00:00 +0100')")
    cursor.execute(
        "CREATE OR REPLACE TABLE uft_source (id INT, ts TIMESTAMP_TZ(6))"
    )
    cursor.execute("INSERT INTO uft_source VALUES (1, '2024-06-01 10:00:00 +0300')")

    cursor.execute(
        "UPDATE uft_target SET ts = uft_source.ts FROM uft_source "
        "WHERE uft_target.id = uft_source.id"
    )
    cursor.execute("SELECT ts FROM uft_target")
    value = cursor.fetchone()[0]
    assert value.utcoffset() == datetime.timedelta(hours=3)
    assert value.replace(tzinfo=None) == datetime.datetime(2024, 6, 1, 10, 0)


def test_a_computed_text_expression_reports_the_maximum_length(connection):
    """A text expression whose length is unknown is `VARCHAR(134217728)`.

    Bare `VARCHAR` columns keep Snowflake's 16 MB DDL default; a computed text
    expression such as `UPPER(s)` or a rewritten `CASE`/`COALESCE` reports the
    128 MB maximum in `cursor.description` and `SYSTEM$TYPEOF`.
    """
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE text_lengths (v VARIANT, s VARCHAR, b BOOLEAN)"
    )
    cursor.execute(
        "INSERT INTO text_lengths SELECT PARSE_JSON('{\"name\":\"a\"}'), 'text', TRUE"
    )
    cursor.execute(
        "SELECT UPPER(s), CASE WHEN TRUE THEN v:name ELSE 'x' END, "
        "COALESCE(s, TRUE), s FROM text_lengths"
    )
    assert [column[3] for column in cursor.description] == [
        134217728,
        134217728,
        134217728,
        16777216,
    ]
    cursor.execute(
        "SELECT SYSTEM$TYPEOF(UPPER(s)), "
        "SYSTEM$TYPEOF(CASE WHEN TRUE THEN v:name ELSE 'x' END), "
        "SYSTEM$TYPEOF(COALESCE(s, TRUE)), SYSTEM$TYPEOF(s) FROM text_lengths"
    )
    assert cursor.fetchall() == [
        (
            "VARCHAR(134217728)[LOB]",
            "VARCHAR(134217728)[LOB]",
            "VARCHAR(134217728)[LOB]",
            "VARCHAR(16777216)[LOB]",
        )
    ]
    cursor.execute(
        "CREATE OR REPLACE TABLE ctas_lengths AS SELECT UPPER(s) AS u, s, "
        "CAST(1 AS VARCHAR(134217728)) AS m FROM text_lengths"
    )
    cursor.execute("DESCRIBE TABLE ctas_lengths")
    assert [(row[0], row[1]) for row in cursor.fetchall()] == [
        ("U", "VARCHAR(16777216)"),
        ("S", "VARCHAR(16777216)"),
        ("M", "VARCHAR(134217728)"),
    ]
