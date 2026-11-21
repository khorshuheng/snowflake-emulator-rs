"""Snowflake semi-structured data types: VARIANT, OBJECT, ARRAY.

The emulator stores these as compact canonical JSON text (sorted object keys)
and exposes them through the Snowflake SQL surface: DDL types, `:`/`[]`
traversal, `::` casts, the JSON scalar functions, and `FLATTEN`-free
constructors. `snowflake-connector-python` performs no client-side conversion
for these types, so `fetchall()` returns the JSON text verbatim and
`cursor.description` carries the Snowflake type code.
"""

import datetime
import decimal
import json

import pytest
import snowflake.connector

VARIANT, OBJECT, ARRAY = 5, 9, 10


def test_ddl_and_describe_report_distinct_types(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi (v VARIANT, o OBJECT, a ARRAY)")
    cursor.execute("DESCRIBE TABLE semi")
    rows = cursor.fetchall()
    assert [(row[0], row[1]) for row in rows] == [
        ("V", "VARIANT"),
        ("O", "OBJECT"),
        ("A", "ARRAY"),
    ]




def test_description_type_codes(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_codes (v VARIANT, o OBJECT, a ARRAY)")
    cursor.execute("INSERT INTO semi_codes VALUES ('{\"a\": 1}', '{\"b\": 2}', '[1, 2]')")
    cursor.execute("SELECT v, o, a FROM semi_codes")
    assert [column.type_code for column in cursor.description] == [VARIANT, OBJECT, ARRAY]


def test_insert_canonicalises_documents(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_canon (v VARIANT)")
    cursor.execute("INSERT INTO semi_canon VALUES (' { \"b\" : 1 , \"a\" : [ 3, 2 ] } ')")
    cursor.execute("SELECT v FROM semi_canon")
    rows = cursor.fetchall()
    # Compact separators and ascending keys make equal documents compare equal.
    assert rows == [('{"a":[3,2],"b":1}',)]
    assert json.loads(rows[0][0]) == {"a": [3, 2], "b": 1}

    # A differently ordered document canonicalises to the same text, so an
    # equality filter finds both rows.
    cursor.execute("INSERT INTO semi_canon VALUES ('{\"a\": [3, 2], \"b\": 1}')")
    cursor.execute("SELECT v FROM semi_canon WHERE v = '{\"a\": [3, 2], \"b\": 1}'")
    assert cursor.fetchall() == [('{"a":[3,2],"b":1}',), ('{"a":[3,2],"b":1}',)]


def test_insert_rejects_invalid_json(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_invalid (v VARIANT)")
    with pytest.raises(snowflake.connector.ProgrammingError) as error:
        cursor.execute("INSERT INTO semi_invalid VALUES ('not json')")
    assert "Error parsing JSON" in str(error.value)

    # A JSON string must be quoted inside the document.
    cursor.execute("INSERT INTO semi_invalid VALUES ('\"plain text\"')")
    cursor.execute("SELECT v FROM semi_invalid")
    assert cursor.fetchall() == [('"plain text"',)]


def test_insert_rejects_duplicate_keys(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_dup (v VARIANT)")
    with pytest.raises(snowflake.connector.ProgrammingError):
        cursor.execute("INSERT INTO semi_dup VALUES ('{\"a\": 1, \"a\": 2}')")


def test_object_and_array_columns_enforce_shape(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_shape (o OBJECT, a ARRAY)")
    with pytest.raises(snowflake.connector.ProgrammingError):
        cursor.execute("INSERT INTO semi_shape (o) VALUES ('[1, 2]')")
    with pytest.raises(snowflake.connector.ProgrammingError):
        cursor.execute("INSERT INTO semi_shape (a) VALUES ('{\"a\": 1}')")

    cursor.execute("INSERT INTO semi_shape (o, a) VALUES ('{\"a\": 1}', '[1, 2]')")
    cursor.execute("SELECT o, a FROM semi_shape")
    assert cursor.fetchall() == [('{"a":1}', "[1,2]")]






def test_casts_on_variant_expressions(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_cast (v VARIANT)")
    cursor.execute("""INSERT INTO semi_cast VALUES ('{"n": 42, "s": "text", "b": true, "d": "2024-01-02"}')""")
    # DataFusion requires unique projection names, so distinct casts of the same
    # expression need aliases (a pre-existing planner constraint).
    cursor.execute(
        "SELECT v:n::NUMBER AS n, v:n::DOUBLE AS d, v:s::VARCHAR AS s, "
        "v:b::BOOLEAN AS b, v:d::DATE AS dt FROM semi_cast"
    )
    assert cursor.fetchall() == [(42, 42.0, "text", True, __import__("datetime").date(2024, 1, 2))]




def test_object_insert_and_array_append(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT OBJECT_INSERT(OBJECT_CONSTRUCT('a', 1), 'b', 2)")
    assert cursor.fetchall() == [('{"a":1,"b":2}',)]
    cursor.execute("SELECT ARRAY_APPEND(ARRAY_CONSTRUCT(1), 2)")
    assert cursor.fetchall() == [("[1,2]",)]
    cursor.execute("SELECT OBJECT_INSERT(OBJECT_CONSTRUCT('a', 1), 'a', 9, TRUE)")
    assert cursor.fetchall() == [('{"a":9}',)]
    with pytest.raises(snowflake.connector.ProgrammingError):
        cursor.execute("SELECT OBJECT_INSERT(OBJECT_CONSTRUCT('a', 1), 'a', 9)")


def test_alias_subquery_and_ctas_keep_variant_type(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_prov (v VARIANT, o OBJECT)")
    cursor.execute("INSERT INTO semi_prov VALUES ('{\"a\": 1}', '{\"b\": 2}')")

    cursor.execute("SELECT v AS renamed FROM semi_prov")
    assert cursor.description[0].type_code == VARIANT

    cursor.execute("SELECT * FROM (SELECT v FROM semi_prov)")
    assert cursor.description[0].type_code == VARIANT

    cursor.execute("SELECT v FROM semi_prov UNION ALL SELECT v FROM semi_prov")
    assert cursor.description[0].type_code == VARIANT

    cursor.execute("CREATE OR REPLACE TABLE semi_ctas AS SELECT v, o FROM semi_prov")
    cursor.execute("DESCRIBE TABLE semi_ctas")
    assert [(row[0], row[1]) for row in cursor.fetchall()] == [("V", "VARIANT"), ("O", "OBJECT")]


def test_update_and_where_on_variant(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_update (id INT, v VARIANT)")
    cursor.execute("INSERT INTO semi_update VALUES (1, '{\"state\": \"new\"}')")
    cursor.execute("UPDATE semi_update SET v = '{\"state\": \"done\"}' WHERE v:state = 'new'")
    assert cursor.rowcount == 1
    cursor.execute("SELECT v FROM semi_update")
    assert cursor.fetchall() == [('{"state":"done"}',)]


def test_variant_binds(connection, emulator_port):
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
        cursor.execute("CREATE OR REPLACE TABLE semi_bind (v VARIANT)")
        cursor.execute("INSERT INTO semi_bind VALUES (?)", ('{"b": 1, "a": 2}',))
        cursor.execute("SELECT v:a, v FROM semi_bind")
        assert cursor.fetchall() == [("2", '{"a":2,"b":1}')]

        cursor.execute("INSERT INTO semi_bind VALUES (?)", ('{"nested": [1, 2]}',))
        cursor.execute("SELECT ARRAY_SIZE(v:nested) FROM semi_bind")
        rows = sorted(cursor.fetchall(), key=lambda row: (row[0] is None, row[0] or 0))
        assert rows == [(2,), (None,)]
    finally:
        con.close()


def test_named_binds_do_not_collide_with_traversal(connection, emulator_port):
    con = snowflake.connector.connect(
        user="test_user",
        password="test_password",
        account="test_account",
        host="127.0.0.1",
        port=emulator_port,
        protocol="http",
        disable_ocsp_checks=True,
        paramstyle="pyformat",
    )
    try:
        cursor = con.cursor()
        cursor.execute("CREATE OR REPLACE TABLE semi_named (v VARIANT)")
        cursor.execute("INSERT INTO semi_named VALUES (%(doc)s)", {"doc": '{"k": "v", "n": 5}'})
        cursor.execute("SELECT v:n FROM semi_named WHERE v:k = %(key)s", {"key": "v"})
        assert cursor.fetchall() == [("5",)]
        cursor.execute("SELECT v:n FROM semi_named")
        assert cursor.fetchall() == [("5",)]
    finally:
        con.close()


def test_arrow_path_returns_json_text(connection):
    pytest.importorskip("pyarrow")
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_arrow (id INT, v VARIANT, o OBJECT, a ARRAY)")
    cursor.execute("INSERT INTO semi_arrow VALUES (1, '{\"a\": 1}', '{\"b\": 2}', '[1, 2]')")
    cursor.execute("SELECT id, v, o, a FROM semi_arrow")
    table = cursor.fetch_arrow_all()
    assert table is not None
    assert table.to_pylist() == [
        {"ID": 1, "V": '{"a":1}', "O": '{"b":2}', "A": "[1,2]"}
    ]


def test_alter_table_add_semi_structured_column(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_alter (id INT)")
    cursor.execute("ALTER TABLE semi_alter ADD COLUMN v VARIANT")
    cursor.execute("INSERT INTO semi_alter (id, v) VALUES (1, '{\"a\": 1}')")
    cursor.execute("SELECT id, v FROM semi_alter")
    assert cursor.fetchall() == [(1, '{"a":1}')]
    cursor.execute("DESCRIBE TABLE semi_alter")
    assert [(row[0], row[1]) for row in cursor.fetchall()] == [("ID", "NUMBER(38,0)"), ("V", "VARIANT")]


def test_flatten_object_and_array(connection):
    cursor = connection.cursor()
    cursor.execute(
        "SELECT f.seq, f.key, f.path, f.index, f.value, f.this "
        "FROM TABLE(FLATTEN(INPUT => PARSE_JSON('{\"a\": 1, \"b\": [77, 88]}'))) f"
    )
    rows = cursor.fetchall()
    assert rows == [
        (1, "a", "a", None, "1", '{"a":1,"b":[77,88]}'),
        (1, "b", "b", None, "[77,88]", '{"a":1,"b":[77,88]}'),
    ]
    assert [column.name for column in cursor.description] == [
        "SEQ",
        "KEY",
        "PATH",
        "INDEX",
        "VALUE",
        "THIS",
    ]

    cursor.execute(
        "SELECT f.index, f.value, f.this "
        "FROM TABLE(FLATTEN(INPUT => PARSE_JSON('{\"a\": 1, \"b\": [77, 88]}'), PATH => 'b')) f"
    )
    assert cursor.fetchall() == [
        (0, "77", "[77,88]"),
        (1, "88", "[77,88]"),
    ]


def test_flatten_outer_and_recursive(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT * FROM TABLE(FLATTEN(INPUT => PARSE_JSON('[]'))) f")
    assert cursor.fetchall() == []

    cursor.execute("SELECT * FROM TABLE(FLATTEN(INPUT => PARSE_JSON('[]'), OUTER => TRUE)) f")
    assert cursor.fetchall() == [(1, None, "", None, None, "[]")]

    cursor.execute(
        "SELECT f.key, f.path FROM TABLE(FLATTEN(INPUT => "
        "PARSE_JSON('{\"a\":1, \"b\":[77,88], \"c\": {\"d\":\"X\"}}'), RECURSIVE => TRUE)) f"
    )
    rows = {row[1]: row[0] for row in cursor.fetchall()}
    assert rows["a"] == "a"
    assert rows["b[0]"] is None
    assert rows["c.d"] == "d"

    # MODE decides which entries produce rows, independently of RECURSIVE.
    cursor.execute(
        "SELECT f.key, f.path FROM TABLE(FLATTEN(INPUT => "
        "PARSE_JSON('{\"a\":1, \"b\":[77,88], \"c\": {\"d\":\"X\"}}'), "
        "RECURSIVE => TRUE, MODE => 'OBJECT')) f"
    )
    paths = [row[1] for row in cursor.fetchall()]
    assert paths == ["a", "b", "c", "c.d"]

    cursor.execute(
        "SELECT f.key, f.path FROM TABLE(FLATTEN(INPUT => "
        "PARSE_JSON('{\"a\":1, \"b\":[77,88]}'), RECURSIVE => TRUE, MODE => 'ARRAY')) f"
    )
    assert [row[1] for row in cursor.fetchall()] == ["b[0]", "b[1]"]


def test_flatten_wildcard_expands_columns(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE flat_wild (id INT, v VARIANT)")
    cursor.execute("INSERT INTO flat_wild VALUES (1, '{\"a\": 1}')")
    cursor.execute("SELECT * FROM flat_wild, LATERAL FLATTEN(INPUT => v) f")
    assert [column.name for column in cursor.description] == [
        "ID",
        "V",
        "SEQ",
        "KEY",
        "PATH",
        "INDEX",
        "VALUE",
        "THIS",
    ]
    assert cursor.fetchall() == [(1, '{"a":1}', 1, "a", "a", None, "1", '{"a":1}')]

    cursor.execute("SELECT f.* FROM flat_wild, LATERAL FLATTEN(INPUT => v) f")
    assert [column.name for column in cursor.description] == [
        "SEQ",
        "KEY",
        "PATH",
        "INDEX",
        "VALUE",
        "THIS",
    ]






def test_flatten_on_a_variant_column_without_path(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE flat_rows (id INT, v VARIANT)")
    cursor.execute("INSERT INTO flat_rows VALUES (1, '[10, 20]')")
    cursor.execute(
        "SELECT f.index, f.value::NUMBER AS value FROM flat_rows, "
        "LATERAL FLATTEN(INPUT => v) f ORDER BY f.index"
    )
    assert cursor.fetchall() == [(0, 10), (1, 20)]
    assert [column.name for column in cursor.description] == ["INDEX", "VALUE"]


def test_variant_cast_types(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE cast_t (v VARIANT)")
    cursor.execute(
        """INSERT INTO cast_t VALUES ('{"n": 42, "s": "text", "b": true, "d": "2024-01-02",
        "ts": "2024-01-02 03:04:05"}')"""
    )
    # Distinct casts of the same expression in one projection work without aliases.
    cursor.execute("SELECT v:n::NUMBER, v:n::DOUBLE, v:n::INT FROM cast_t")
    assert cursor.fetchall() == [(42, 42.0, 42)]
    cursor.execute(
        "SELECT v:s::VARCHAR, v:b::BOOLEAN, v:d::DATE, v:ts::TIMESTAMP_NTZ FROM cast_t"
    )
    assert cursor.fetchall() == [
        (
            "text",
            True,
            __import__("datetime").date(2024, 1, 2),
            __import__("datetime").datetime(2024, 1, 2, 3, 4, 5),
        )
    ]


def test_wide_variant_numbers_keep_precision(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE wide_variant (v VARIANT)")
    digits = "123456789012345678901234567890"
    cursor.execute(f"INSERT INTO wide_variant VALUES ('{{\"n\": {digits}}}')")
    cursor.execute("SELECT v:n, v:n::NUMBER FROM wide_variant")
    assert cursor.fetchall() == [(digits, int(digits))]


def test_show_columns_reports_semi_structured_types(connection):
    cursor = connection.cursor()
    cursor.execute(
        "CREATE OR REPLACE TABLE show_semi (n NUMBER(10,2), s VARCHAR(20), v VARIANT, o OBJECT, a ARRAY)"
    )
    cursor.execute("SHOW COLUMNS IN TABLE show_semi")
    rows = cursor.fetchall()
    assert [column.name for column in cursor.description] == [
        "TABLE_NAME",
        "SCHEMA_NAME",
        "COLUMN_NAME",
        "DATA_TYPE",
        "NULL?",
        "DEFAULT",
        "KIND",
        "EXPRESSION",
        "COMMENT",
        "DATABASE_NAME",
        "AUTOINCREMENT",
        "SCHEMA_EVOLUTION_RECORD",
    ]
    data_types = {row[2]: json.loads(row[3]) for row in rows}
    assert data_types["V"] == {"type": "VARIANT", "nullable": True}
    assert data_types["O"] == {"type": "OBJECT", "nullable": True}
    assert data_types["A"] == {"type": "ARRAY", "nullable": True}
    assert data_types["N"] == {
        "type": "FIXED",
        "precision": 10,
        "scale": 2,
        "nullable": True,
    }
    assert data_types["S"] == {
        "type": "TEXT",
        "length": 20,
        "byteLength": 20,
        "nullable": True,
        "fixed": False,
    }

    cursor.execute("SHOW COLUMNS LIKE 'SHOW_SE%' IN SCHEMA PUBLIC")
    assert {row[0] for row in cursor.fetchall()} == {"SHOW_SEMI"}
    cursor.execute("SHOW COLUMNS LIKE 'NOPE%' IN SCHEMA PUBLIC")
    assert cursor.fetchall() == []


def test_explicit_number_cast_is_exact(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE exact_num (v VARIANT)")
    digits = "123456789012345678901234567890"
    cursor.execute(f"INSERT INTO exact_num VALUES ('{{\"n\": {digits}, \"f\": 1.005}}')")
    cursor.execute("SELECT v:n::NUMBER(38,0), v:f::NUMBER(3,2) FROM exact_num")
    assert cursor.fetchall() == [(int(digits), decimal.Decimal("1.01"))]


def test_flatten_preserves_timestamp_tz_offsets(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE flat_tz (id INT, ts TIMESTAMP_TZ, v VARIANT)")
    cursor.execute(
        "INSERT INTO flat_tz VALUES (1, '2024-01-01 10:00:00 +0100', '{\"a\": 1, \"b\": 2}')"
    )
    cursor.execute("SELECT id, ts, f.key FROM flat_tz, LATERAL FLATTEN(INPUT => v) f")
    rows = cursor.fetchall()
    assert len(rows) == 2
    for row in rows:
        assert row[1].utcoffset() == datetime.timedelta(hours=1)
        assert row[1].hour == 10
    cursor.execute(
        "SELECT TO_CHAR(ts) FROM flat_tz, LATERAL FLATTEN(INPUT => v) f WHERE f.key = 'a'"
    )
    assert cursor.fetchall() == [("2024-01-01 10:00:00.000 +0100",)]











def test_flatten_rejects_invalid_mode_and_null_path(connection):
    cursor = connection.cursor()
    with pytest.raises(snowflake.connector.ProgrammingError) as error:
        cursor.execute(
            "SELECT f.key FROM TABLE(FLATTEN(INPUT => PARSE_JSON('{\"a\": 1}'), "
            "MODE => 'BOGUS')) f"
        )
    assert "invalid FLATTEN MODE" in str(error.value)

    cursor.execute(
        "SELECT f.key FROM TABLE(FLATTEN(INPUT => PARSE_JSON('{\"a\": 1}'), PATH => NULL)) f"
    )
    assert cursor.fetchall() == []




def test_number_cast_rejects_out_of_range(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE range_t (v VARIANT)")
    cursor.execute("""INSERT INTO range_t VALUES ('{"a": 1e30}')""")
    with pytest.raises(snowflake.connector.ProgrammingError) as error:
        cursor.execute("SELECT v:a::INTEGER FROM range_t")
    assert "out of range" in str(error.value)

    # A huge exponent must be rejected, not padded out to gigabytes.
    cursor.execute("SELECT SF_CAST_DECIMAL('1e999999999', 38, 0)")
    assert cursor.fetchall() == [(None,)]


def test_show_columns_missing_table_and_boolean_null(connection):
    cursor = connection.cursor()
    with pytest.raises(snowflake.connector.ProgrammingError) as error:
        cursor.execute("SHOW COLUMNS IN TABLE no_such_table")
    assert "does not exist" in str(error.value)

    cursor.execute("CREATE OR REPLACE TABLE show_bool (v VARIANT)")
    cursor.execute("SHOW COLUMNS IN TABLE show_bool")
    assert cursor.description[4].name == "NULL?"
    assert cursor.fetchall()[0][4] is True
