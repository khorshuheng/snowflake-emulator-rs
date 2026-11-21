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


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/rlike: the pattern is anchored at both ends.
        ("SELECT RLIKE('ABC', 'ABC')", True),
        ("SELECT RLIKE('xABCx', 'ABC')", False),
        # ... and `parameters` selects case sensitivity.
        ("SELECT REGEXP_LIKE('abc', 'ABC')", False),
        ("SELECT REGEXP_LIKE('abc', 'ABC', 'i')", True),
        ("SELECT 'xABCx' REGEXP 'ABC'", False),
        ("SELECT 'ABC' NOT REGEXP 'ABC'", False),
    ],
)
def test_rlike_semantics(connection, sql, expected):
    assert one(connection, sql) is expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT REGEXP_COUNT('aXbXc', 'X')", 2),
        ("SELECT REGEXP_COUNT('aXbXc', 'X', 2)", 2),
        # option 0 = first character of the match, 1 = first character after it.
        ("SELECT REGEXP_INSTR('aXbXc', 'X')", 2),
        ("SELECT REGEXP_INSTR('aXbXc', 'X', 1, 2)", 4),
        ("SELECT REGEXP_INSTR('aXbXc', 'X', 1, 1, 1)", 3),
        ("SELECT REGEXP_INSTR('abc', 'z')", 0),
    ],
)
def test_regexp_count_and_instr(connection, sql, expected):
    assert one(connection, sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT REGEXP_SUBSTR('a1b22c', '[0-9]+')", "1"),
        ("SELECT REGEXP_SUBSTR('a1b22c', '[0-9]+', 1, 2)", "22"),
        # `e` extracts group 1; an explicit group_num implies it.
        ("SELECT REGEXP_SUBSTR('abc', '(a)(b)', 1, 1, 'e')", "a"),
        ("SELECT REGEXP_SUBSTR('abc', '(a)(b)', 1, 1, 'ce', 2)", "b"),
        ("SELECT REGEXP_SUBSTR('abc', 'z')", None),
    ],
)
def test_regexp_substr(connection, sql, expected):
    assert one(connection, sql) == expected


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
        # occurrence defaults to 0, which replaces *every* match.
        ("SELECT REGEXP_REPLACE('aaa', 'a', 'b')", "bbb"),
        ("SELECT REGEXP_REPLACE('aaa', 'a', 'b', 1, 2)", "aba"),
        ("SELECT REGEXP_REPLACE('abc', '(b)', '[\\\\1]')", "a[b]c"),
        ("SELECT REGEXP_REPLACE('abc', 'z', 'y')", "abc"),
    ],
)
def test_regexp_replace(connection, sql, expected):
    assert one(connection, sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT 'abc' LIKE 'a%'", True),
        ("SELECT 'abc' LIKE 'a_c'", True),
        ("SELECT 'ac' LIKE 'a_c'", False),
        ("SELECT 'ABC' ILIKE 'abc'", True),
        ("SELECT 'abc' NOT LIKE 'x%'", True),
        # There is no default escape character: the backslash is literal.
        ("SELECT 'a%c' LIKE 'a\\\\%c'", False),
        # An explicit ESCAPE makes the wildcard literal.
        ("SELECT 'a%c' LIKE 'a!%c' ESCAPE '!'", True),
        # `%` matches a newline.
        ("SELECT 'a\\nb' LIKE '%b'", True),
        # ANY needs one pattern to match, ALL needs every pattern to match.
        ("SELECT 'abc' LIKE ANY ('x%', 'a%')", True),
        ("SELECT 'abc' LIKE ALL ('a%', '%c')", True),
        ("SELECT 'abc' LIKE ALL ('a%', 'x%')", False),
        # Precedence: the expansion must stay parenthesised.
        ("SELECT 1 WHERE 'abc' LIKE ANY ('a%', 'x%') AND 1 = 1", 1),
    ],
)
def test_like_family(connection, sql, expected):
    value = one(connection, sql)
    if isinstance(expected, bool):
        assert value is expected
    else:
        assert value == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT POSITION('b', 'abc')", 2),
        ("SELECT POSITION('b' IN 'abc')", 2),
        ("SELECT CHARINDEX('b', 'abc')", 2),
        # Not found is 0, not NULL; an empty needle is found immediately.
        ("SELECT POSITION('z', 'abc')", 0),
        ("SELECT CHARINDEX('', 'abc')", 1),
        ("SELECT POSITION('b', 'abc', 3)", 0),
    ],
)
def test_position_family(connection, sql, expected):
    assert one(connection, sql) == expected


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


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT SPLIT_PART('a,b,c', ',', 1)", "a"),
        ("SELECT SPLIT_PART('a,b,c', ',', -1)", "c"),
        # Out of range is an empty string, and 0 has no part.
        ("SELECT SPLIT_PART('a,b,c', ',', 9)", ""),
        ("SELECT SPLIT_PART('a,b,c', ',', 0)", ""),
        # The whole delimiter string is one delimiter.
        ("SELECT SPLIT_PART('a::b', '::', 2)", "b"),
    ],
)
def test_split_part(connection, sql, expected):
    assert one(connection, sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/strtok: each character of the delimiter set splits.
        ("SELECT STRTOK('a@b.c', '@.')", "a"),
        ("SELECT STRTOK('a@b.c', '@.', 2)", "b"),
        ("SELECT STRTOK('a b c')", "a"),
        # Out of range is NULL.
        ("SELECT STRTOK('a b c', ' ', 9)", None),
        # An empty delimiter set leaves a non-empty subject whole.
        ("SELECT STRTOK('a b', '')", "a b"),
    ],
)
def test_strtok(connection, sql, expected):
    assert one(connection, sql) == expected


def test_strtok_to_array(connection):
    assert json.loads(one(connection, "SELECT STRTOK_TO_ARRAY('a@b.c', '@.')")) == [
        "a",
        "b",
        "c",
    ]
    # The default delimiter is a space, and empty tokens are dropped.
    assert json.loads(one(connection, "SELECT STRTOK_TO_ARRAY('a  b')")) == ["a", "b"]


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT ARRAY_TO_STRING(SPLIT('a,b,c', ','), '-')", "a-b-c"),
        # A NULL element becomes an empty string; scalars render as JSON text.
        ("SELECT ARRAY_TO_STRING(PARSE_JSON('[1, true]'), '|')", "1|true"),
        ("SELECT ARRAY_TO_STRING(PARSE_JSON('[]'), ',')", ""),
        ("SELECT ARRAY_TO_STRING(NULL, ',')", None),
    ],
)
def test_array_to_string(connection, sql, expected):
    assert one(connection, sql) == expected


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


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT BASE64_ENCODE('hello')", "aGVsbG8="),
        ("SELECT BASE64_DECODE_STRING('aGVsbG8=')", "hello"),
        # A custom alphabet replaces the last two symbols and the padding.
        ("SELECT BASE64_DECODE_STRING('aGVsbG8.', '-_.')", "hello"),
        # TRY_* returns NULL instead of raising.
        ("SELECT TRY_BASE64_DECODE_STRING('!!not base64!!')", None),
        ("SELECT HEX_ENCODE('\u00af')", "C2AF"),
        ("SELECT HEX_ENCODE('\u00af', 0)", "c2af"),
        ("SELECT HEX_DECODE_STRING('616263')", "abc"),
        ("SELECT TRY_HEX_DECODE_STRING('zz')", None),
    ],
)
def test_base64_and_hex(connection, sql, expected):
    assert one(connection, sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/md5, functions/sha1, functions/sha2: hex VARCHAR output.
        ("SELECT MD5('abc')", "900150983cd24fb0d6963f7d28e17f72"),
        ("SELECT MD5_HEX('abc')", "900150983cd24fb0d6963f7d28e17f72"),
        ("SELECT SHA1('abc')", "a9993e364706816aba3e25717850c26c9cd0d89d"),
        (
            "SELECT SHA2('abc', 256)",
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        ),
        ("SELECT SHA2_HEX('abc')", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
    ],
)
def test_digests(connection, sql, expected):
    assert one(connection, sql) == expected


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


def test_hash_is_order_insensitive_and_never_null(connection):
    cursor = connection.cursor()
    cursor.execute("SELECT HASH('a', NULL) = HASH(NULL, 'a') AS same, HASH('a') = HASH('b') AS diff")
    assert cursor.fetchone() == (True, False)
    cursor.execute("SELECT HASH(NULL) IS NOT NULL")
    assert cursor.fetchone()[0] is True


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/editdistance: Levenshtein, optionally capped.
        ("SELECT EDITDISTANCE('kitten', 'sitting')", 3),
        ("SELECT EDITDISTANCE('kitten', 'sitting', 2)", 2),
        ("SELECT EDITDISTANCE('abc', 'abc')", 0),
        ("SELECT RTRIMMED_LENGTH('abc   ')", 3),
    ],
)
def test_distance_and_trimmed_length(connection, sql, expected):
    assert one(connection, sql) == expected


def test_jaro_winkler_similarity(connection):
    score = one(connection, "SELECT JAROWINKLER_SIMILARITY('martha', 'marhta')")
    assert 95.5 < score < 96.5, score
    assert one(connection, "SELECT JAROWINKLER_SIMILARITY('same', 'same')") == 100.0


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/soundex: a letter plus three digits.
        ("SELECT SOUNDEX('Robert')", "R163"),
        ("SELECT SOUNDEX('Rupert')", "R163"),
        # A vowel resets the previous code, so both C and Z count.
        ("SELECT SOUNDEX('Tymczak')", "T522"),
        # SOUNDEX_P123 is the variant that keeps the second letter's code.
        ("SELECT SOUNDEX_P123('Pfister')", "P123"),
    ],
)
def test_soundex(connection, sql, expected):
    assert one(connection, sql) == expected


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
    assert one(connection, "SELECT TYPEOF(PARSE_URL('https://example.com'))") == "OBJECT"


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


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/startswith and functions/endswith are spelled without underscores.
        ("SELECT STARTSWITH('abc', 'a')", True),
        ("SELECT STARTSWITH('abc', 'b')", False),
        ("SELECT ENDSWITH('abc', 'c')", True),
        ("SELECT CONTAINS('abc', 'b')", True),
    ],
)
def test_prefix_predicates(connection, sql, expected):
    assert one(connection, sql) is expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/to_char dispatches on the value's type.
        ("SELECT TO_CHAR(TRUE)", "true"),
        ("SELECT TO_VARCHAR(FALSE)", "false"),
        ("SELECT TO_CHAR(42)", "42"),
        ("SELECT TO_CHAR(-7)", "-7"),
        ("SELECT TO_CHAR(TO_DATE('2024-03-05'))", "2024-03-05"),
        ("SELECT TO_CHAR(TO_DATE('2024-03-05'), 'YYYY/MM/DD')", "2024/03/05"),
    ],
)
def test_to_char(connection, sql, expected):
    assert one(connection, sql) == expected


def test_to_char_rejects_numeric_format_models(connection):
    with pytest.raises(Exception):
        one(connection, "SELECT TO_CHAR(42, '999')")


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # HEX is Snowflake's default binary input format.
        ("SELECT HEX_ENCODE(TO_BINARY('414243'))", "414243"),
        ("SELECT HEX_ENCODE(TO_BINARY('QUJD', 'BASE64'))", "414243"),
        ("SELECT HEX_ENCODE(TO_BINARY('abc', 'UTF-8'))", "616263"),
        # TRY_ returns NULL instead of raising.
        ("SELECT TRY_TO_BINARY('zz', 'HEX')", None),
    ],
)
def test_to_binary(connection, sql, expected):
    assert one(connection, sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/equal_null: NULL is equal to NULL here.
        ("SELECT EQUAL_NULL(NULL, NULL)", True),
        ("SELECT EQUAL_NULL(1, NULL)", False),
        ("SELECT EQUAL_NULL(1, 1)", True),
        # functions/iff, nvl2, ifnull.
        ("SELECT IFF(1 > 0, 'yes', 'no')", "yes"),
        ("SELECT NVL2(NULL, 'a', 'b')", "b"),
        ("SELECT NVL2(1, 'a', 'b')", "a"),
        ("SELECT IFNULL(NULL, 'x')", "x"),
        # functions/decode matches NULL against NULL.
        ("SELECT DECODE(NULL, NULL, 'matched', 'other')", "matched"),
        ("SELECT DECODE(2, 1, 'one', 2, 'two', 'other')", "two"),
        ("SELECT DECODE(9, 1, 'one', 'other')", "other"),
    ],
)
def test_conditional_functions(connection, sql, expected):
    value = one(connection, sql)
    assert value is expected if isinstance(expected, bool) else value == expected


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
        # … while a group with no rows is NULL.
        cursor.execute("SELECT LISTAGG(v, ',') FROM str_listagg WHERE g = 99")
        assert cursor.fetchone()[0] is None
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
    # The binary/case-sensitive defaults are what the emulator already does.
    assert one(connection, "SELECT 'abc' COLLATE 'utf8'") == "abc"
    assert one(connection, "SELECT 'abc' COLLATE 'en-cs'") == "abc"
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
    try:
        for sql in [
            "INSERT INTO str_len_code VALUES ('abcd')",
            "INSERT INTO str_len_code SELECT 'abcdef'",
        ]:
            with pytest.raises(snowflake.connector.errors.ProgrammingError) as failure:
                cursor.execute(sql)
            assert failure.value.errno == 100078, failure.value
            assert failure.value.sqlstate == "22001", failure.value
            assert "too long and would be truncated" in str(failure.value)
    finally:
        cursor.execute("DROP TABLE IF EXISTS str_len_code")


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # NUMBER(p,s) is not a type the planner knows; it maps to DECIMAL(p,s).
        ("SELECT CAST(123.456 AS NUMBER(6,2))", 123.46),
        ("SELECT CAST('123.456' AS NUMBER(6,2))", 123.46),
        ("SELECT TO_NUMBER('1.5', 6, 2)", 1.5),
        # Bare NUMBER is NUMBER(38, 0), which rounds.
        ("SELECT CAST(2.5 AS NUMBER(38))", 3),
        ("SELECT CAST(1 AS BYTEINT)", 1),
    ],
)
def test_number_casts(connection, sql, expected):
    value = one(connection, sql)
    assert float(value) == expected


def test_to_char_of_a_cast_decimal(connection):
    """A decimal produced by CAST goes through TO_CHAR with its scale intact."""
    assert one(connection, "SELECT TO_CHAR(CAST(123.45 AS NUMBER(5,2)))") == "123.45"
    assert one(connection, "SELECT TO_CHAR(TO_NUMBER('1.5', 6, 2))") == "1.50"


def test_repeat_is_capped_at_the_varchar_limit(connection):
    assert one(connection, "SELECT REPEAT('ab', 2)") == "abab"
    assert one(connection, "SELECT REPEAT('ab', 0)") == ""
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
    assert one(connection, "SELECT HEX_DECODE_STRING('c3a9')") == "é"


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/to_boolean: a fixed accept list, case-insensitive.
        ("SELECT TO_BOOLEAN('true')", True),
        ("SELECT TO_BOOLEAN('T')", True),
        ("SELECT TO_BOOLEAN('yes')", True),
        ("SELECT TO_BOOLEAN('on')", True),
        ("SELECT TO_BOOLEAN('0')", False),
        ("SELECT TO_BOOLEAN('off')", False),
        # Anything else raises; TRY_ returns NULL.
        ("SELECT TRY_TO_BOOLEAN('maybe')", None),
    ],
)
def test_to_boolean(connection, sql, expected):
    value = one(connection, sql)
    assert value is expected


def test_to_boolean_rejects_unknown_strings(connection):
    with pytest.raises(Exception):
        one(connection, "SELECT TO_BOOLEAN('maybe')")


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


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/format_string_template: positional placeholders.
        ("SELECT FORMAT_STRING_TEMPLATE('a={} b={}', 1, 2)", "a=1 b=2"),
        ("SELECT FORMAT_STRING_TEMPLATE('{1}-{0}', 'x', 'y')", "y-x"),
        ("SELECT FORMAT_STRING_TEMPLATE('{{}}')", "{}"),
        ("SELECT FORMAT_STRING_TEMPLATE('no placeholders')", "no placeholders"),
    ],
)
def test_format_string_template(connection, sql, expected):
    assert one(connection, sql) == expected


def test_format_string_template_rejects_unsupported_specs(connection):
    with pytest.raises(Exception) as unsupported:
        one(connection, "SELECT FORMAT_STRING_TEMPLATE('{:L}', 'x')")
    assert "not supported" in str(unsupported.value)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # functions/is_varchar and friends inspect the VARIANT value's type.
        ("SELECT IS_VARCHAR(PARSE_JSON('\"x\"'))", True),
        ("SELECT IS_VARCHAR(PARSE_JSON('1'))", False),
        ("SELECT IS_NUMBER(PARSE_JSON('1'))", True),
        ("SELECT IS_INTEGER(PARSE_JSON('1'))", True),
        ("SELECT IS_INTEGER(PARSE_JSON('1.5'))", False),
        ("SELECT IS_DOUBLE(PARSE_JSON('1.5e-3'))", True),
        ("SELECT IS_BOOLEAN(PARSE_JSON('true'))", True),
        ("SELECT IS_OBJECT(PARSE_JSON('{\"a\":1}'))", True),
        ("SELECT IS_ARRAY(PARSE_JSON('[1]'))", True),
    ],
)
def test_is_type_family(connection, sql, expected):
    assert one(connection, sql) is expected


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


def test_format_template_renders_dates(connection):
    assert (
        one(connection, "SELECT FORMAT_STRING_TEMPLATE('{}', TO_DATE('2024-01-02'))")
        == "2024-01-02"
    )


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # A NUMERIC/DECIMAL argument with no fractional part is a valid position.
        ("SELECT SUBSTR('abcdef', TO_NUMBER('2'), 3)", "bcd"),
        ("SELECT LEFT('abcdef', TO_NUMBER('2'))", "ab"),
    ],
)
def test_decimal_position_arguments(connection, sql, expected):
    assert one(connection, sql) == expected


def test_fractional_position_is_rejected(connection):
    with pytest.raises(Exception) as fractional:
        one(connection, "SELECT SUBSTR('abcdef', 2.5, 3)")
    assert "integer" in str(fractional.value)
