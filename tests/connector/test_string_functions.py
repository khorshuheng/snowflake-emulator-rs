"""String-function behaviour over the wire.

Every expectation here comes from `docs.snowflake.com` (page named in the test)
and is deliberately *different* from what DataFusion's built-ins do, so these
tests fail if the string layer is missing or if a `sf_str_*` call is bypassed.
"""

import pytest

TEXT_TYPE_CODE = 2


def one(connection, sql):
    cursor = connection.cursor()
    cursor.execute(sql)
    rows = cursor.fetchall()
    assert len(rows) == 1 and len(rows[0]) == 1, rows
    return rows[0][0]


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/substr: 0 is read as 1, negative counts from the end.
        ("SELECT SUBSTR('abcdef', -2, 3)", "ef"),
        ("SELECT SUBSTR('abcdef', -2)", "ef"),
        ("SELECT SUBSTR('abcdef', 0, 2)", "ab"),
        ("SELECT SUBSTR('abcdef', 2, 3)", "bcd"),
        # functions/substr: a negative length returns an empty value, not an error.
        ("SELECT SUBSTR('abc', 1, -1)", ""),
        # functions/substr: a start position outside the string is empty.
        ("SELECT SUBSTR('abc', -10, 2)", ""),
        ("SELECT SUBSTR('abc', 10, 2)", ""),
        # The FROM/FOR spelling parses to a different AST node than the comma form.
        ("SELECT SUBSTRING('abcdef' FROM 2 FOR 3)", "bcd"),
        ("SELECT SUBSTRING('abcdef' FROM 2)", "bcdef"),
        # Characters, not bytes.
        ("SELECT SUBSTR('héllo🌏', 2, 3)", "éll"),
    ],
)
def test_substr_semantics(connection, sql, expected):
    assert one(connection, sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/left and functions/right: a negative length is the empty
        # string (not the PostgreSQL "all but the last n" rule).
        ("SELECT LEFT('abcde', -2)", ""),
        ("SELECT RIGHT('abcde', -2)", ""),
        ("SELECT LEFT('abcde', 2)", "ab"),
        ("SELECT RIGHT('abcde', 2)", "de"),
        ("SELECT LEFT('abcde', 99)", "abcde"),
        ("SELECT RIGHT('abcde', 0)", ""),
        ("SELECT RIGHT('héllo', 2)", "lo"),
    ],
)
def test_left_right_semantics(connection, sql, expected):
    assert one(connection, sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/concat: any NULL argument makes the result NULL. DataFusion's
        # concat skips NULLs, so this is the canary for the rewrite.
        ("SELECT CONCAT('a', NULL, 'b')", None),
        ("SELECT CONCAT('a', 'b')", "ab"),
        ("SELECT 'a' || NULL", None),
        ("SELECT 'a' || 'b' || 'c'", "abc"),
    ],
)
def test_concat_null_rule(connection, sql, expected):
    assert one(connection, sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/initcap: the default separator set is whitespace plus a
        # specific punctuation list -- an apostrophe is not in it, '&' is.
        ("SELECT INITCAP('hello world')", "Hello World"),
        ("SELECT INITCAP('hello  WORLD')", "Hello  World"),
        ("SELECT INITCAP('o''neil')", "O'neil"),
        ("SELECT INITCAP('a&b')", "A&B"),
        # An explicit delimiter list replaces the default set entirely.
        ("SELECT INITCAP('a-b_c', '-')", "A-B_c"),
        # An empty list disables every delimiter, whitespace included.
        ("SELECT INITCAP('hello world', '')", "Hello world"),
    ],
)
def test_initcap_delimiters(connection, sql, expected):
    assert one(connection, sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/insert: 1-based position, replaces `len` characters.
        ("SELECT INSERT('abcdef', 2, 3, 'XY')", "aXYef"),
        ("SELECT INSERT('abcdef', 1, 0, 'XY')", "XYabcdef"),
        ("SELECT INSERT('abcdef', 7, 0, 'XY')", "abcdefXY"),
        ("SELECT INSERT('abcdef', 1, 6, '')", ""),
    ],
)
def test_insert_semantics(connection, sql, expected):
    assert one(connection, sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/ascii, functions/unicode, functions/chr, functions/space
        ("SELECT ASCII('A')", 65),
        ("SELECT ASCII('')", 0),
        ("SELECT UNICODE('A')", 65),
        ("SELECT UNICODE('é')", 233),
        ("SELECT CHAR(233)", "é"),
        ("SELECT SPACE(3)", "   "),
        ("SELECT SPACE(0)", ""),
    ],
)
def test_character_code_functions(connection, sql, expected):
    assert one(connection, sql) == expected


def test_null_inputs_propagate(connection):
    assert one(connection, "SELECT SUBSTR(NULL, 1, 2)") is None
    assert one(connection, "SELECT LEFT(NULL, 2)") is None
    assert one(connection, "SELECT INITCAP(NULL)") is None
    assert one(connection, "SELECT ASCII(NULL)") is None


def test_result_metadata_stays_text(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT SUBSTR('abcdef', 1, 3) AS s, ASCII('A') AS code")
    assert cursor.fetchall() == [("abc", 65)]
    described = {column.name: column for column in cursor.description}
    assert described["S"].type_code == TEXT_TYPE_CODE
    assert described["CODE"].type_code == 0, "numeric functions report NUMBER(38,0)"


def test_string_functions_work_inside_ctas(connection):
    """`execute_query_data` takes raw SQL; the rewrite must reach it too."""
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE str_ctas AS SELECT SUBSTR('abcdef', -2, 3) AS s")
    try:
        cursor.execute("SELECT s FROM str_ctas")
        assert cursor.fetchall() == [("ef",)]
    finally:
        cursor.execute("DROP TABLE IF EXISTS str_ctas")


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/literals: escape sequences in single-quoted strings.
        ("SELECT 'it''s'", "it's"),
        ("SELECT 'a\\nb'", "a\nb"),
        ("SELECT 'a\\tb'", "a\tb"),
        ("SELECT 'a\\rb'", "a\rb"),
        ("SELECT 'a\\\\b'", "a\\b"),
        ("SELECT 'a\\'b'", "a'b"),
        ('SELECT \'a\\"b\'', 'a"b'),
        # Unrecognised escapes drop the backslash.
        ("SELECT 'a\\qb'", "aqb"),
        # Hex, octal and unicode escapes: not decoded by the bundled parser.
        ("SELECT 'a\\x41b'", "aAb"),
        ("SELECT 'a\\101b'", "aAb"),
        ("SELECT 'a\\u0041b'", "aAb"),
        # `$$…$$` is literal: no escape processing at all.
        ("SELECT $$a'b$$", "a'b"),
        ("SELECT $$a\\nb$$", "a\\nb"),
    ],
)
def test_string_escape_sequences(connection, sql, expected):
    assert one(connection, sql) == expected


def test_escaped_literals_survive_a_table_round_trip(connection):
    """The AST→SQL round trip must not decode escapes a second time."""
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE str_escapes (v VARCHAR)")
    try:
        cursor.execute("INSERT INTO str_escapes VALUES ('a\\\\b'), ('c\\nd'), ('e\\x41f')")
        cursor.execute("SELECT v, LENGTH(v) FROM str_escapes ORDER BY v")
        rows = cursor.fetchall()
        assert [row[0] for row in rows] == ["a\\b", "c\nd", "eAf"]
        assert [row[1] for row in rows] == [3, 3, 3]
    finally:
        cursor.execute("DROP TABLE IF EXISTS str_escapes")


def test_nul_character_is_preserved(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT LENGTH('a\\0b') AS l")
    assert cursor.fetchone()[0] == 3
