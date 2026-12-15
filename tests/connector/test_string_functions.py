"""String-function behaviour over the wire.

Every expectation here comes from `docs.snowflake.com` (page named in the test)
and is deliberately *different* from what DataFusion's built-ins do, so these
tests fail if the string layer is missing or if a `sf_str_*` call is bypassed.
"""

import datetime
import json

import pytest

TEXT_TYPE_CODE = 2
ARRAY_TYPE_CODE = 10
BINARY_TYPE_CODE = 11


def one(connection, sql):
    cursor = connection.cursor()
    cursor.execute(sql)
    rows = cursor.fetchall()
    assert len(rows) == 1 and len(rows[0]) == 1, rows
    return rows[0][0]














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








def test_regexp_substr_all_returns_an_array(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT REGEXP_SUBSTR_ALL('a1b22c', '[0-9]+') AS matches")
    value = cursor.fetchone()[0]
    assert json.loads(value) == ["1", "22"]
    # ARRAY columns report the array wire type, like other semi-structured values.
    assert cursor.description[0].type_code == ARRAY_TYPE_CODE








@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/split: empty parts are kept; an empty separator does not split.
        ("SELECT SPLIT('127.0.0.1', '.')", ["127", "0", "0", "1"]),
        ("SELECT SPLIT(',a,', ',')", ["", "a", ""]),
        ("SELECT SPLIT('abc', '')", ["abc"]),
        ("SELECT SPLIT('', ',')", [""]),
    ],
)
def test_split(connection, sql, expected):
    assert json.loads(one(connection, sql)) == expected






def test_strtok_to_array(connection):
    assert json.loads(one(connection, "SELECT STRTOK_TO_ARRAY('a@b.c', '@.')")) == [
        "a",
        "b",
        "c",
    ]
    # The default delimiter is a space, and empty tokens are dropped.
    assert json.loads(one(connection, "SELECT STRTOK_TO_ARRAY('a  b')")) == ["a", "b"]




def test_split_family_metadata(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT SPLIT('a,b', ',') AS parts, SPLIT_PART('a,b', ',', 1) AS first")
    assert json.loads(cursor.fetchone()[0]) == ["a", "b"]
    described = {column.name: column for column in cursor.description}
    assert described["PARTS"].type_code == ARRAY_TYPE_CODE
    assert described["FIRST"].type_code == TEXT_TYPE_CODE


def test_split_to_table_columns(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT * FROM TABLE(SPLIT_TO_TABLE('a,b,c', ','))")
    assert cursor.fetchall() == [(1, 1, "a"), (1, 2, "b"), (1, 3, "c")]
    assert [column.name for column in cursor.description] == ["SEQ", "INDEX", "VALUE"]


def test_split_to_table_keeps_empty_tokens(connection):
    """`SPLIT_TO_TABLE` keeps the empty part that `SPLIT` produces."""
    cursor = connection.cursor()
    cursor.execute("SELECT index, value FROM TABLE(SPLIT_TO_TABLE('a,,c', ','))")
    assert cursor.fetchall() == [(1, "a"), (2, ""), (3, "c")]


def test_strtok_split_to_table_drops_empty_tokens(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT value FROM TABLE(STRTOK_SPLIT_TO_TABLE('a@b.c', '@.'))")
    assert [row[0] for row in cursor.fetchall()] == ["a", "b", "c"]
    # An empty subject produces no rows at all, unlike SPLIT_TO_TABLE.
    cursor.execute("SELECT * FROM TABLE(STRTOK_SPLIT_TO_TABLE('', '@.'))")
    assert cursor.fetchall() == []


def test_split_to_table_lateral_join(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE str_split_src (id INT, s VARCHAR)")
    try:
        cursor.execute("INSERT INTO str_split_src VALUES (1, 'a,b'), (2, 'c,d,e')")
        cursor.execute(
            "SELECT id, value FROM str_split_src, LATERAL SPLIT_TO_TABLE(s, ',') x "
            "ORDER BY id, index"
        )
        assert cursor.fetchall() == [
            (1, "a"),
            (1, "b"),
            (2, "c"),
            (2, "d"),
            (2, "e"),
        ]
        # A predicate on the unnested rows keeps the row count honest.
        cursor.execute(
            "SELECT COUNT(*) FROM str_split_src, LATERAL SPLIT_TO_TABLE(s, ',') x "
            "WHERE x.index > 1"
        )
        assert cursor.fetchone()[0] == 3
    finally:
        cursor.execute("DROP TABLE IF EXISTS str_split_src")






def test_digest_binary_variants_return_bytes(connection):
    """`MD5_BINARY` emits raw digest bytes; `MD5` emits 32 hex characters."""
    cursor = connection.cursor()
    cursor.execute("SELECT MD5_BINARY('abc') AS b, MD5('abc') AS h")
    binary, text = cursor.fetchone()
    # The connector hands BINARY back as bytes-like.
    assert bytes(binary) == bytes.fromhex("900150983cd24fb0d6963f7d28e17f72")
    assert len(text) == 32
    described = {column.name: column for column in cursor.description}
    assert described["B"].type_code == BINARY_TYPE_CODE


@pytest.mark.parametrize("method", ["SNAPPY", "ZLIB", "ZLIB(9)", "ZSTD", "ZSTD(3)", "BZ2", "bz2"])
def test_compression_round_trip(connection, method):
    sql = (
        "SELECT DECOMPRESS_STRING(COMPRESS('the quick brown fox', "
        f"'{method}'), '{method}')"
    )
    assert one(connection, sql) == "the quick brown fox"


def test_unknown_compression_method_fails(connection):
    with pytest.raises(Exception):
        one(connection, "SELECT COMPRESS('x', 'LZ4')")


def test_uuid_string_versions(connection):
    value = one(connection, "SELECT UUID_STRING()")
    assert len(value) == 36 and value[14] == "4"
    named = one(
        connection,
        "SELECT UUID_STRING('00000000-0000-0000-0000-000000000000', 'abc')",
    )
    assert named[14] == "5"
    # Version 5 is a pure function of namespace and name.
    again = one(
        connection,
        "SELECT UUID_STRING('00000000-0000-0000-0000-000000000000', 'abc')",
    )
    assert named == again


def test_randstr_is_deterministic_per_generator(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT RANDSTR(10, 7) AS a, RANDSTR(10, 7) AS b, RANDSTR(10, 8) AS c")
    first, second, other = cursor.fetchone()
    assert first == second
    assert first != other
    assert len(first) == 10


def test_hash_is_order_sensitive_and_never_null(connection):
    cursor = connection.cursor()
    cursor.execute(
        "SELECT HASH('a', NULL) = HASH(NULL, 'a') AS same, "
        "HASH('a') = HASH('b') AS diff, "
        "HASH(10) = HASH(10::NUMBER(5,3)) AS number"
    )
    assert cursor.fetchone() == (False, False, True)
    cursor.execute("SELECT HASH(NULL) IS NOT NULL")
    assert cursor.fetchone()[0] is True




def test_jaro_winkler_similarity(connection):
    score = one(connection, "SELECT JAROWINKLER_SIMILARITY('martha', 'marhta')")
    assert 95.5 < score < 96.5, score




def test_parse_url_object(connection):
    cursor = connection.cursor()
    cursor.execute(
        "SELECT PARSE_URL('https://example.com:8080/a/b?x=1&y=2#frag') AS u"
    )
    parsed = json.loads(cursor.fetchone()[0])
    assert parsed == {
        "fragment": "frag",
        "host": "example.com",
        "parameters": {"x": "1", "y": "2"},
        "path": "/a/b",
        "port": "8080",
        "query": "x=1&y=2",
        "scheme": "https",
    }
    # Traversal works because the result is a real OBJECT value.
    assert json.loads(one(connection, "SELECT PARSE_URL('https://example.com/a?b=1'):host")) == "example.com"


def test_parse_ip_object(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT PARSE_IP('10.0.0.0/8') AS ip")
    parsed = json.loads(cursor.fetchone()[0])
    assert parsed["family"] == 4
    assert parsed["ip_type"] == "cidr"
    assert parsed["network_prefix_length"] == 8
    assert parsed["ipv4_range_start"] == 167772160
    assert parsed["ipv4_range_end"] == 184549375
    cursor.execute("SELECT PARSE_IP('2001:db8::1') AS ip")
    v6 = json.loads(cursor.fetchone()[0])
    assert v6["family"] == 6
    assert v6["hex_ipv6"] == "20010db8000000000000000000000001"






def test_to_char_applies_numeric_format_models(connection):
    assert one(connection, "SELECT TO_CHAR(42, '999')") == "  42"
    assert one(connection, "SELECT TO_CHAR(-7, '99.99MI')") == " 7.  -"






def test_varchar_length_is_enforced_on_insert(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE str_len (a VARCHAR(3), b VARCHAR)")
    try:
        cursor.execute("INSERT INTO str_len VALUES ('abc', 'anything')")
        # Characters, not bytes: 'héé' is three characters.
        cursor.execute("INSERT INTO str_len VALUES ('héé', 'x')")
        with pytest.raises(Exception) as overflow:
            cursor.execute("INSERT INTO str_len VALUES ('abcd', 'x')")
        assert "too long" in str(overflow.value)
        with pytest.raises(Exception):
            cursor.execute("INSERT INTO str_len SELECT 'abcdef', 'x'")
    finally:
        cursor.execute("DROP TABLE IF EXISTS str_len")


def test_listagg(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE str_listagg (g INT, v VARCHAR)")
    try:
        cursor.execute(
            "INSERT INTO str_listagg VALUES (1, 'a'), (1, 'b'), (2, NULL), (2, NULL)"
        )
        # The delimiter defaults to the empty string.
        cursor.execute("SELECT LISTAGG(v) FROM str_listagg WHERE g = 1")
        assert cursor.fetchone()[0] == "ab"
        cursor.execute("SELECT LISTAGG(v, ',') FROM str_listagg WHERE g = 1")
        assert cursor.fetchone()[0] == "a,b"
        # WITHIN GROUP (ORDER BY …) orders the concatenation.
        cursor.execute(
            "SELECT LISTAGG(v, '-') WITHIN GROUP (ORDER BY v DESC) "
            "FROM str_listagg WHERE g = 1"
        )
        assert cursor.fetchone()[0] == "b-a"
        # Per group: an all-NULL group is '' (not NULL) …
        cursor.execute("SELECT g, LISTAGG(v, ',') FROM str_listagg GROUP BY g ORDER BY g")
        assert cursor.fetchall() == [(1, "a,b"), (2, "")]
        # … and a group with no rows is the empty string too (live).
        cursor.execute("SELECT LISTAGG(v, ',') FROM str_listagg WHERE g = 99")
        assert cursor.fetchone()[0] == ""
    finally:
        cursor.execute("DROP TABLE IF EXISTS str_listagg")


def test_hash_agg(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE str_hash_agg (g INT, v VARCHAR)")
    try:
        cursor.execute("INSERT INTO str_hash_agg VALUES (1, 'a'), (1, 'b'), (2, NULL)")
        # Never NULL, deterministic, and 0 for a group with no rows.
        cursor.execute("SELECT HASH_AGG(v) FROM str_hash_agg WHERE g = 99")
        assert cursor.fetchone()[0] == 0
        cursor.execute("SELECT HASH_AGG(v) FROM str_hash_agg WHERE g = 1")
        first = cursor.fetchone()[0]
        cursor.execute("SELECT HASH_AGG(v) FROM str_hash_agg WHERE g = 1")
        assert cursor.fetchone()[0] == first
        # A NULL value participates rather than being skipped.
        cursor.execute("SELECT HASH_AGG(v) FROM str_hash_agg WHERE g = 2")
        assert cursor.fetchone()[0] is not None
    finally:
        cursor.execute("DROP TABLE IF EXISTS str_hash_agg")


def test_collation_is_honoured_only_for_binary_specs(connection):
    assert one(connection, "SELECT COLLATION('abc')") is None
    # A spec that would change comparison results fails loudly.
    with pytest.raises(Exception) as unsupported:
        one(connection, "SELECT 'ABC' COLLATE 'en-ci'")
    assert "not supported" in str(unsupported.value)


def test_varchar_overflow_reports_snowflake_error_code(connection):
    """The guard runs inside a UDF; the wire code must still be Snowflake's."""
    import snowflake.connector

    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE str_len_code (a VARCHAR(2))")
    # The UPDATE guard runs as a value expression, so a row has to exist for it
    # to be evaluated.
    cursor.execute("INSERT INTO str_len_code VALUES ('ab')")
    try:
        for sql in [
            "INSERT INTO str_len_code VALUES ('abcd')",
            "INSERT INTO str_len_code SELECT 'abcdef'",
            # The same limit on the UPDATE path, which writes through the Delta
            # provider's `update` instead of `catalog::write_batches`.
            "UPDATE str_len_code SET a = 'abcdef'",
        ]:
            with pytest.raises(snowflake.connector.errors.ProgrammingError) as failure:
                cursor.execute(sql)
            assert failure.value.errno == 100078, failure.value
            assert failure.value.sqlstate == "22000", failure.value
            assert "too long and would be truncated" in str(failure.value)
    finally:
        cursor.execute("DROP TABLE IF EXISTS str_len_code")






def test_repeat_is_capped_at_the_varchar_limit(connection):
    # Snowflake caps a VARCHAR at 16 MiB; the plan asked for this guard.
    with pytest.raises(Exception) as overflow:
        one(connection, "SELECT REPEAT('x', 20000000)")
    assert "limit" in str(overflow.value)


def test_window_aggregates_keep_their_over_clause(connection):
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE str_window (g INT, v VARCHAR)")
    try:
        cursor.execute("INSERT INTO str_window VALUES (1, 'b'), (1, 'a'), (2, 'c')")
        # A dropped OVER would turn these into plain aggregates and error out.
        cursor.execute(
            "SELECT g, LISTAGG(v, ',') OVER (PARTITION BY g) FROM str_window ORDER BY g"
        )
        rows = cursor.fetchall()
        assert rows[0] == (1, "b,a") and rows[1] == (1, "b,a")
        cursor.execute("SELECT HASH_AGG(v) OVER (PARTITION BY g) FROM str_window")
        assert len(cursor.fetchall()) == 3
    finally:
        cursor.execute("DROP TABLE IF EXISTS str_window")


def test_decode_string_rejects_invalid_utf8(connection):
    with pytest.raises(Exception) as invalid:
        one(connection, "SELECT HEX_DECODE_STRING('ff')")
    assert "UTF-8" in str(invalid.value)
    # The BINARY form accepts any byte sequence.
    cursor = connection.cursor()
    cursor.execute("SELECT HEX_DECODE_BINARY('ff')")
    assert bytes(cursor.fetchone()[0]) == b"\xff"




def test_to_boolean_reads_numbers_and_reports_snowflakes_error_code(connection):
    # `functions/to_boolean`: a numeric expression converts too.
    assert one(connection, "SELECT TO_BOOLEAN(0)") is False
    assert one(connection, "SELECT TO_BOOLEAN(-1)") is True
    assert one(connection, "SELECT TO_BOOLEAN(0.5)") is True
    # The accept list is exact, and the failure carries Snowflake's
    # "Boolean value … is not recognized" code and SQLSTATE.
    with pytest.raises(Exception) as invalid:
        one(connection, "SELECT TO_BOOLEAN('maybe')")
    assert invalid.value.errno == 100037, invalid.value
    assert invalid.value.sqlstate == "22018", invalid.value
    assert "Boolean value 'maybe' is not recognized" in str(invalid.value)


def test_boolean_concat_of_a_computed_expression_is_a_compile_error(connection):
    # `sql-reference/data-types-logical`: a computed BOOLEAN is not implicitly
    # converted by `||`, a literal or a column is.
    assert one(connection, "SELECT 'Text for ' || TRUE") == "Text for true"
    with pytest.raises(Exception) as invalid:
        one(connection, "SELECT 'A' || (0 = 1)")
    assert invalid.value.sqlstate == "42P13", invalid.value
    assert "Invalid argument types for function '||'" in str(invalid.value)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT TO_DATE('2024-01-02')", datetime.date(2024, 1, 2)),
        # A format model, in Snowflake's token spelling.
        ("SELECT TO_DATE('05.03.2024', 'DD.MM.YYYY')", datetime.date(2024, 3, 5)),
        # A timestamp string keeps its date part.
        ("SELECT TO_DATE('2024-03-05 10:11:12')", datetime.date(2024, 3, 5)),
        ("SELECT TRY_TO_DATE('not a date')", None),
        ("SELECT TO_TIME('01:02:03')", datetime.time(1, 2, 3)),
        ("SELECT TRY_TO_TIME('nope')", None),
    ],
)
def test_date_and_time_conversions(connection, sql, expected):
    assert one(connection, sql) == expected


def test_unsupported_date_format_token_raises(connection):
    # `TO_DATE` belongs to the date/time layer, whose message names the token.
    with pytest.raises(Exception) as unsupported:
        one(connection, "SELECT TO_DATE('2024', 'QQQQ')")
    assert "not a date/time format element" in str(unsupported.value)


def test_try_to_timestamp(connection):
    value = one(connection, "SELECT TRY_TO_TIMESTAMP('2024-03-05 00:00:00')")
    assert value.year == 2024 and value.month == 3 and value.day == 5
    assert one(connection, "SELECT TRY_TO_TIMESTAMP('bad')") is None




def test_format_string_template_rejects_unsupported_specs(connection):
    with pytest.raises(Exception) as unsupported:
        one(connection, "SELECT FORMAT_STRING_TEMPLATE('{:L}', 'x')")
    assert "not supported" in str(unsupported.value)




def test_null_time_survives_the_wire(connection):
    """A NULL TIME must stay NULL; `values()` on the Arrow buffer would make it midnight."""
    cursor = connection.cursor()
    cursor.execute("CREATE OR REPLACE TABLE str_time (t TIME, d DATE)")
    try:
        cursor.execute("INSERT INTO str_time VALUES ('01:02:03', NULL), (NULL, '2024-01-02')")
        # Address the rows by predicate: `ORDER BY` with NULLs is a separate
        # contract and would make this test about the wrong thing.
        cursor.execute("SELECT t, d FROM str_time WHERE t IS NOT NULL")
        assert cursor.fetchall() == [(datetime.time(1, 2, 3), None)]
        cursor.execute("SELECT t, d FROM str_time WHERE d IS NOT NULL")
        assert cursor.fetchall() == [(None, datetime.date(2024, 1, 2))]
    finally:
        cursor.execute("DROP TABLE IF EXISTS str_time")


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # Separators are literals in a format model, not errors.
        ("SELECT TO_DATE('2024,01,02', 'YYYY,MM,DD')", datetime.date(2024, 1, 2)),
        ("SELECT TO_DATE('2024/01/02', 'YYYY/MM/DD')", datetime.date(2024, 1, 2)),
        # A full timestamp format still yields a date.
        (
            "SELECT TO_DATE('2024-01-02 10:11:12', 'YYYY-MM-DD HH24:MI:SS')",
            datetime.date(2024, 1, 2),
        ),
    ],
)
def test_date_format_models(connection, sql, expected):
    assert one(connection, sql) == expected


def test_fractional_seconds_in_a_format_model(connection):
    """`.FF3` must consume its own dot; a double dot silently parsed as NULL."""
    value = one(
        connection,
        "SELECT TRY_TO_TIMESTAMP('2024-01-02 00:00:00.123', "
        "'YYYY-MM-DD HH24:MI:SS.FF3')",
    )
    assert value is not None and value.microsecond == 123000


def test_format_template_counts_must_match(connection):
    # An extra value is an error, not silently dropped.
    with pytest.raises(Exception) as too_many:
        one(connection, "SELECT FORMAT_STRING_TEMPLATE('{}', 'a', 'b')")
    assert "placeholder" in str(too_many.value)
    with pytest.raises(Exception):
        one(connection, "SELECT FORMAT_STRING_TEMPLATE('{}{}', 'a')")






def test_fractional_position_is_rejected(connection):
    with pytest.raises(Exception) as fractional:
        one(connection, "SELECT SUBSTR('abcdef', 2.5, 3)")
    assert "integer" in str(fractional.value)
