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


def json_rows(cursor):
    return [json.loads(row[0]) if row[0] is not None else None for row in cursor.fetchall()]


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


def test_information_schema_reports_declared_types(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_schema (v VARIANT, o OBJECT, a ARRAY)")
    cursor.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_name = 'SEMI_SCHEMA' ORDER BY ordinal_position"
    )
    assert cursor.fetchall() == [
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


def test_null_and_json_null_are_distinct(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_null (id INT, v VARIANT)")
    cursor.execute("INSERT INTO semi_null VALUES (1, NULL), (2, 'null')")
    cursor.execute("SELECT id, v, v IS NULL, IS_NULL_VALUE(v) FROM semi_null ORDER BY id")
    # IS_NULL_VALUE is NULL (not FALSE) for a SQL NULL input.
    assert cursor.fetchall() == [
        (1, None, True, None),
        (2, "null", False, True),
    ]


def test_traversal_forms(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE semi_trav (v VARIANT)")
    cursor.execute(
        """INSERT INTO semi_trav VALUES ('{
            "salesperson": {"name": "Alice"},
            "customer": [{"name": "Bob", "zip": "94987"}],
            "company name": {"#perSquareInch": 12}
        }')"""
    )
    cursor.execute(
        "SELECT v:salesperson.name AS a, v:'salesperson'.name AS b, "
        "v['salesperson']['name'] AS c, v[\"salesperson\"][\"name\"] AS d, "
        "v:customer[0].name AS e, v:\"company name\":\"#perSquareInch\" AS f FROM semi_trav"
    )
    assert cursor.fetchall() == [(
        '"Alice"',
        '"Alice"',
        '"Alice"',
        '"Alice"',
        '"Bob"',
        "12",
    )]

    # Element names are case sensitive; missing keys are SQL NULL.
    cursor.execute("SELECT v:Salesperson FROM semi_trav")
    assert cursor.fetchall() == [(None,)]
    cursor.execute("SELECT v:missing, v:customer[9] FROM semi_trav")
    assert cursor.fetchall() == [(None, None)]

    # Keys that need quoting in the canonical path survive a round trip.
    cursor.execute("SELECT GET_PATH(v, 'customer[0].zip') FROM semi_trav")
    assert cursor.fetchall() == [('"94987"',)]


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


def test_constructors_and_accessors(connection):
    cursor = connection.cursor()
    cursor.execute(
        "SELECT OBJECT_CONSTRUCT('b', 1, 'a', 2), "
        "OBJECT_CONSTRUCT_KEEP_NULL('a', NULL, 'b', 1), "
        "ARRAY_CONSTRUCT(1, 'two'), "
        "OBJECT_KEYS(OBJECT_CONSTRUCT('b', 1, 'a', 2)), "
        "ARRAY_SIZE(ARRAY_CONSTRUCT(1, 2, 3))"
    )
    # OBJECT_CONSTRUCT_KEEP_NULL keeps a SQL-NULL value as a JSON null
    # [docs: `functions/object_construct_keep_null#usage-notes`]; the plain
    # constructor drops the pair.
    assert cursor.fetchall() == [
        ('{"a":2,"b":1}', '{"a":null,"b":1}', '[1,"two"]', '["a","b"]', 3)
    ]

    cursor.execute(
        "SELECT TYPEOF(PARSE_JSON('{\"a\":1}')), TYPEOF(PARSE_JSON('123.45')), "
        "TYPEOF(PARSE_JSON('1e2')), TYPEOF(PARSE_JSON('-7')), TYPEOF(PARSE_JSON('null'))"
    )
    assert cursor.fetchall() == [("OBJECT", "DECIMAL", "DOUBLE", "INTEGER", "NULL_VALUE")]

    cursor.execute("SELECT STRIP_NULL_VALUE(PARSE_JSON('null')), IS_OBJECT(PARSE_JSON('{}'))")
    assert cursor.fetchall() == [(None, True)]

    # Value arguments are wrapped, not parsed: a VARCHAR that looks like a
    # document stays a string, and a variant expression keeps its value.
    cursor.execute(
        "SELECT OBJECT_CONSTRUCT('k', '[1]'), "
        "OBJECT_CONSTRUCT('k', PARSE_JSON('[1]'))"
    )
    assert cursor.fetchall() == [('{"k":"[1]"}', '{"k":[1]}')]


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


def test_left_lateral_flatten_and_predicates(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE flat_lateral (id INT, v VARIANT)")
    cursor.execute(
        "INSERT INTO flat_lateral VALUES "
        "(1, '{\"name\": {\"first\": \"John\"}, \"tags\": [\"a\", \"b\"]}'), "
        "(2, '{\"name\": {\"first\": \"Jane\"}, \"tags\": []}')"
    )
    cursor.execute(
        "SELECT id, f.value::VARCHAR AS first "
        "FROM flat_lateral, LATERAL FLATTEN(INPUT => v, PATH => 'name') f ORDER BY id"
    )
    assert cursor.fetchall() == [(1, "John"), (2, "Jane")]

    cursor.execute(
        "SELECT id, f.value FROM flat_lateral, LATERAL FLATTEN(INPUT => v, PATH => 'tags') f "
        "WHERE f.value = 'b'"
    )
    assert cursor.fetchall() == [(1, '"b"')]

    # OUTER keeps a row for the input whose array expands to nothing.
    cursor.execute(
        "SELECT id, COUNT(*) FROM flat_lateral, "
        "LATERAL FLATTEN(INPUT => v, PATH => 'tags', OUTER => TRUE) f GROUP BY id ORDER BY id"
    )
    assert cursor.fetchall() == [(1, 2), (2, 1)]


def test_flatten_chained_levels(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE flat_chain (id INT, v VARIANT)")
    cursor.execute(
        "INSERT INTO flat_chain VALUES (1, '{\"contact\": [{\"business\": "
        "[{\"type\": \"phone\", \"content\": \"555-1234\"}, "
        "{\"type\": \"email\", \"content\": \"j@example.com\"}]}]}')"
    )
    cursor.execute(
        "SELECT id, f1.value:type AS kind, f1.value:content::VARCHAR AS detail "
        "FROM flat_chain c, LATERAL FLATTEN(INPUT => c.v, PATH => 'contact') f, "
        "LATERAL FLATTEN(INPUT => f.value:business) f1 ORDER BY kind"
    )
    assert cursor.fetchall() == [
        (1, '"email"', "j@example.com"),
        (1, '"phone"', "555-1234"),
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


def test_comparisons_are_json_aware(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE cmp_t (v VARIANT, s VARCHAR)")
    cursor.execute("""INSERT INTO cmp_t VALUES ('{"a": "x", "n": 1}', 'x')""")
    # A VARCHAR operand is compared as a JSON string, and a JSON number is not
    # equal to a string that looks like the same number.
    cursor.execute(
        "SELECT v:a = s AS by_column, v:a = CAST('x' AS VARCHAR) AS by_cast, "
        "v:a = 'x' AS by_literal, v:a IN ('x', 'y') AS in_list, "
        "v:a NOT IN ('y') AS not_in, v:a LIKE 'x%' AS like_pattern, "
        "v:n = 1 AS number_eq, v:n = '1' AS number_vs_text, v:a <> s AS ne "
        "FROM cmp_t"
    )
    assert cursor.fetchall() == [(True, True, True, True, True, True, True, False, False)]


def test_json_null_is_a_value_not_sql_null(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE json_null_t (v VARIANT)")
    cursor.execute("""INSERT INTO json_null_t VALUES ('{"a": null, "b": 1}')""")
    cursor.execute(
        "SELECT v:a IS NULL, TYPEOF(v:a), v:a::VARCHAR, v:missing IS NULL FROM json_null_t"
    )
    assert cursor.fetchall() == [(False, "NULL_VALUE", None, True)]
    cursor.execute("SELECT PARSE_JSON('null')::VARCHAR, PARSE_JSON('null') IS NULL")
    assert cursor.fetchall() == [(None, False)]


def test_dynamic_and_double_quoted_bracket_keys(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE dyn_keys (v VARIANT)")
    cursor.execute("""INSERT INTO dyn_keys VALUES ('{"a b": 1, "x": [10, 20]}')""")
    cursor.execute('SELECT v["a b"] AS dq, v[\'a b\'] AS sq, v["x"][1] AS ix FROM dyn_keys')
    assert cursor.fetchall() == [("1", "1", "20")]



def test_flatten_inside_insert_select_and_subquery(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE flat_src (id INT, v VARIANT)")
    cursor.execute("""INSERT INTO flat_src VALUES (1, '{"a": 1, "b": 2}')""")
    cursor.execute("CREATE OR REPLACE TABLE flat_dst (k VARCHAR, val VARIANT)")
    cursor.execute(
        "INSERT INTO flat_dst SELECT f.key, f.value "
        "FROM flat_src, LATERAL FLATTEN(INPUT => v) f"
    )
    cursor.execute("SELECT * FROM flat_dst ORDER BY k")
    assert cursor.fetchall() == [("a", "1"), ("b", "2")]

    cursor.execute(
        "SELECT x.k FROM (SELECT f.key AS k FROM flat_src, "
        "LATERAL FLATTEN(INPUT => v) f) x ORDER BY x.k"
    )
    assert cursor.fetchall() == [("a",), ("b",)]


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


def test_get_rejects_negative_index(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT GET(PARSE_JSON('[10, 20]'), -1), GET(PARSE_JSON('[10, 20]'), 1)")
    assert cursor.fetchall() == [(None, "20")]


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


def test_array_functions_and_literals(connection):
    cursor = connection.cursor()
    BOOLEAN, NUMBER = 13, 0
    cursor.execute(
        "SELECT [1,2,3], ARRAY_SORT([3,1,2]), ARRAY_DISTINCT(['A','A','B']), "
        "ARRAYS_TO_OBJECT(['a','b'], [1,2]), ARRAY_CONTAINS(2, [1,2]), "
        "ARRAY_POSITION(9, [1,9]), ARRAY_MAX([1,NULL,3])"
    )
    assert cursor.fetchall() == [
        # ARRAY_MAX is a VARIANT, so its value arrives as JSON text.
        ("[1,2,3]", "[1,2,3]", '["A","B"]', '{"a":1,"b":2}', True, 1, "3")
    ]
    # Array results report ARRAY (OBJECT for ARRAYS_TO_OBJECT, VARIANT for
    # ARRAY_MAX, a plain NUMBER for ARRAY_POSITION).
    assert [column.type_code for column in cursor.description] == [
        ARRAY,
        ARRAY,
        ARRAY,
        OBJECT,
        BOOLEAN,
        NUMBER,
        VARIANT,
    ]
    # A bare `ARRAY` cast validates the document instead of failing in the
    # planner ("Arrays with unspecified type is not supported").
    cursor.execute("SELECT '[1,2]'::ARRAY")
    assert cursor.fetchall() == [("[1,2]",)]
    with pytest.raises(snowflake.connector.ProgrammingError):
        cursor.execute("SELECT '{\"a\":1}'::ARRAY")


def test_array_aggregates(connection):
    cursor = connection.cursor()
    cursor.execute(
        "SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY x DESC), "
        "ARRAY_SORT(ARRAY_UNIQUE_AGG(x)), "
        "ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY x), "
        "ARRAY_SUM(ARRAY_CONSTRUCT(x, 2.0)) "
        "FROM (SELECT 1 x UNION ALL SELECT 2 UNION ALL SELECT 1)"
    )
    assert cursor.fetchall() == [("[2,1,1]", "[1,2]", "[1,2]", "[4.0,6.0]")]
    assert cursor.description[0].type_code == ARRAY
    cursor.execute("SELECT ARRAY_AGG(x) FROM (SELECT 1 x WHERE 1 = 0)")
    assert cursor.fetchall() == [("[]",)]
    # `VALUE` is a VARIANT, so the connector hands back the JSON text.
    cursor.execute(
        "SELECT f.value FROM (SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY x) a "
        "FROM (SELECT 1 x UNION ALL SELECT 2)), LATERAL FLATTEN(INPUT => a) f"
    )
    assert cursor.fetchall() == [("1",), ("2",)]


def test_variant_cast_is_a_wrap_not_a_parse(connection):
    cursor = connection.cursor()
    cursor.execute(
        "SELECT 'abc'::VARIANT, 54::VARIANT, '[1,2]'::VARIANT, "
        "PARSE_JSON('[1,2]'), '[1,2]'::VARIANT = PARSE_JSON('[1,2]')"
    )
    assert cursor.fetchall() == [
        ('"abc"', "54", '"[1,2]"', "[1,2]", False)
    ]
    assert cursor.description[0].type_code == VARIANT

    # The documented idiom for a VARIANT-typed element argument.
    cursor.execute(
        "SELECT ARRAY_CONTAINS('role_a'::VARIANT, ARRAY_CONSTRUCT('role_a'))"
    )
    assert cursor.fetchall() == [(True,)]
