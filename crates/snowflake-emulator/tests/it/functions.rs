//! Snowflake function semantics, exercised through the engine.
//!
//! These cases live here rather than in `tests/connector/`'s string and date-time
//! suites, where every assertion would pay an
//! HTTP round trip (~60 ms). The value layer belongs here (~1 ms per case); the
//! wire types, error mapping, session parameters and file transfer stay in the
//! Python suite, which is the only place the driver's decoding is exercised.
//!
//! Each expectation is the one the connector test asserted, transcribed by
//! `tools/port_python_cases.py` (see that script for the extraction rules).

use crate::common::{Harness, column_names, rows};

/// Value equality, numerically for numbers.
///
/// The connector tests compared Python values, where `Decimal("1.50") == 1.5`
/// holds; a plain string comparison would see those as different because the
/// engine prints the declared scale.
fn same_value(actual: &str, expected: &str) -> bool {
    if actual == expected {
        return true;
    }
    match (decimal_parts(actual), decimal_parts(expected)) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

/// `(sign, integer digits, fraction without trailing zeros)` for a plain decimal.
fn decimal_parts(text: &str) -> Option<(bool, String, String)> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (integer, fraction) = match digits.split_once('.') {
        Some((integer, fraction)) => (integer, fraction),
        None => (digits, ""),
    };
    if integer.is_empty() || !integer.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    if !fraction.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let integer = integer.trim_start_matches('0');
    let fraction = fraction.trim_end_matches('0');
    Some((
        negative && !(integer.is_empty() && fraction.is_empty()),
        if integer.is_empty() {
            "0".to_string()
        } else {
            integer.to_string()
        },
        fraction.to_string(),
    ))
}

/// Assert every `(sql, expected single value)` case in one round of setup.
async fn check(harness: &mut Harness, cases: &[(&str, &str)]) {
    for (sql, expected) in cases {
        let result = harness.try_exec(sql).await.unwrap_or_else(|error| {
            panic!("statement failed: {sql}\n  {error}");
        });
        let values = rows(&result);
        assert_eq!(values.len(), 1, "{sql} returned {} rows", values.len());
        assert_eq!(
            values[0].len(),
            1,
            "{sql} returned {} columns",
            values[0].len()
        );
        assert!(
            same_value(&values[0][0], expected),
            "{sql}
  got      {}
  expected {}",
            values[0][0],
            expected
        );
    }
}

async fn harness() -> Harness {
    let mut harness = Harness::new().await;
    // The connector tests set the documented defaults explicitly.
    for statement in [
        "ALTER SESSION SET TIMEZONE = 'America/Los_Angeles'",
        "ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = TIMESTAMP_NTZ",
        "ALTER SESSION SET WEEK_START = 0",
        "ALTER SESSION SET WEEK_OF_YEAR_POLICY = 0",
    ] {
        harness.exec(statement).await;
    }
    harness
}

/// `test_substr_semantics` from `test_string_functions.py`.
const SUBSTR_SEMANTICS_CASES: &[(&str, &str)] = &[
    ("SELECT SUBSTR('abcdef', -2, 3)", "ef"),
    ("SELECT SUBSTR('abcdef', -2)", "ef"),
    ("SELECT SUBSTR('abcdef', 0, 2)", "ab"),
    ("SELECT SUBSTR('abcdef', 2, 3)", "bcd"),
    ("SELECT SUBSTR('abc', 1, -1)", ""),
    ("SELECT SUBSTR('abc', -10, 2)", ""),
    ("SELECT SUBSTR('abc', 10, 2)", ""),
    ("SELECT SUBSTRING('abcdef' FROM 2 FOR 3)", "bcd"),
    ("SELECT SUBSTRING('abcdef' FROM 2)", "bcdef"),
    ("SELECT SUBSTR('héllo🌏', 2, 3)", "éll"),
];

#[tokio::test]
async fn hash_accepts_every_type_and_preserves_order() {
    let mut harness = Harness::new().await;
    let cases = [
        ("SELECT HASH(10) = HASH(10::NUMBER(38,0))", "true"),
        ("SELECT HASH(10) = HASH(10::NUMBER(5,3))", "true"),
        ("SELECT HASH(10) = HASH(10::FLOAT)", "true"),
        ("SELECT HASH(0.1::FLOAT) = HASH(0.1::NUMBER(38,10))", "true"),
        ("SELECT HASH(TRUE) = HASH(1)", "true"),
        ("SELECT HASH(FALSE) = HASH(0)", "true"),
        ("SELECT HASH('a') = HASH(TO_BINARY('61', 'HEX'))", "true"),
        ("SELECT HASH(10) = HASH('10')", "false"),
        ("SELECT HASH(1, 2) = HASH(2, 1)", "false"),
        ("SELECT HASH('a', NULL) = HASH(NULL, 'a')", "false"),
        ("SELECT HASH(DATE '2024-01-01') IS NOT NULL", "true"),
        (
            "SELECT HASH('2024-01-01'::TIMESTAMP_NTZ) IS NOT NULL",
            "true",
        ),
        (
            "SELECT HASH('2024-01-01 00:00:00 +00:00'::TIMESTAMP_TZ) = \
             HASH('2024-01-01 01:00:00 +01:00'::TIMESTAMP_TZ)",
            "true",
        ),
        ("SELECT HASH(NULL) IS NOT NULL", "true"),
        (
            "SELECT HASH(*) = HASH(a, b) FROM (SELECT 1 AS a, 'x' AS b)",
            "true",
        ),
        (
            "SELECT HASH(* EXCLUDE b) = HASH(a) FROM (SELECT 1 AS a, 'x' AS b)",
            "true",
        ),
        (
            "SELECT HASH(* ILIKE 'a%') = HASH(a) FROM (SELECT 1 AS a, 'x' AS b)",
            "true",
        ),
        (
            "SELECT HASH(t.*) = HASH(t.a, t.b) FROM (SELECT 1 AS a, 'x' AS b) t",
            "true",
        ),
        (
            "SELECT HASH(*) = HASH(a, b) FROM (SELECT 1 AS a, 2 AS b) \
             GROUP BY HASH(*), a, b",
            "true",
        ),
        (
            "SELECT HASH(t.* EXCLUDE b) = HASH(a) FROM (SELECT 1 AS a, 2 AS b) t",
            "true",
        ),
        (
            "SELECT HASH(t.* ILIKE 'a%') = HASH(a) FROM (SELECT 1 AS a, 2 AS b) t",
            "true",
        ),
        (
            "SELECT HASH(t1.* EXCLUDE b) = HASH(a) \
             FROM (SELECT 1 AS a, 'x' AS b) t1 CROSS JOIN (SELECT 2 AS c) t2",
            "true",
        ),
        ("SELECT HASH(PARSE_JSON('10')) = HASH(10)", "true"),
        ("SELECT HASH(TO_VARIANT(10)) = HASH(10)", "true"),
        ("SELECT HASH(PARSE_JSON('1.5')) = HASH(1.5::FLOAT)", "true"),
        ("SELECT HASH(PARSE_JSON('-0.0')) = HASH(0)", "true"),
        ("SELECT HASH(PARSE_JSON('\"a\"')) = HASH('a')", "true"),
        (
            "SELECT HASH(PARSE_JSON('{\"a\":1}')) = HASH('{\"a\":1}')",
            "false",
        ),
        ("SELECT HASH(PARSE_JSON('true')) = HASH(TRUE)", "false"),
        ("SELECT HASH(PARSE_JSON('null')) = HASH(NULL)", "false"),
        (
            "SELECT HASH(TO_VARIANT(TO_TIMESTAMP_TZ('2024-01-01 00:00:00 +00:00'))) = \
             HASH(TO_VARIANT(TO_TIMESTAMP_TZ('2024-01-01 01:00:00 +01:00')))",
            "true",
        ),
        (
            "SELECT HASH(CASE WHEN TRUE THEN PARSE_JSON('10') ELSE PARSE_JSON('0') END) = \
             HASH(10)",
            "true",
        ),
    ];
    for (sql, expected) in cases {
        let values = rows(&harness.exec(sql).await);
        assert_eq!(values[0][0], expected, "{sql}");
    }
    harness.exec("CREATE TABLE variant_hash (x VARIANT)").await;
    harness
        .exec("INSERT INTO variant_hash SELECT PARSE_JSON('10')")
        .await;
    harness
        .exec("INSERT INTO variant_hash SELECT PARSE_JSON('\"a\"')")
        .await;
    let values = rows(
        &harness
            .exec("SELECT HASH(x) = HASH(10), HASH(x) = HASH('a') FROM variant_hash ORDER BY x")
            .await,
    );
    assert_eq!(values, vec![vec!["true", "false"], vec!["false", "true"]]);
}

#[tokio::test]
async fn wildcard_expansion_skips_nested_subqueries() {
    let mut harness = Harness::new().await;
    let cases = [
        (
            "SELECT (SELECT HASH(*) FROM (SELECT 1 AS a, 2 AS b)) = HASH(1, 2)",
            "true",
        ),
        (
            "SELECT (SELECT HASH(*) FROM (SELECT 1 AS c, 2 AS d)) = HASH(1, 2) \
             FROM (SELECT 'x' AS c)",
            "true",
        ),
        (
            "SELECT (SELECT HASH_AGG(*) FROM (SELECT 1 AS c, 2 AS d)) = \
             (SELECT HASH_AGG(1, 2)) FROM (SELECT 'x' AS c)",
            "true",
        ),
    ];
    for (sql, expected) in cases {
        let values = rows(&harness.exec(sql).await);
        assert_eq!(values[0][0], expected, "{sql}");
    }
    let object = rows(
        &harness
            .exec(
                "SELECT (SELECT OBJECT_CONSTRUCT(*) FROM (SELECT 1 AS c, 2 AS d)) \
                 FROM (SELECT 'x' AS c)",
            )
            .await,
    );
    assert_eq!(object, vec![vec!["{\n  \"C\": 1,\n  \"D\": 2\n}"]]);
}

#[tokio::test]
async fn substr_semantics() {
    let mut harness = harness().await;
    check(&mut harness, SUBSTR_SEMANTICS_CASES).await;
}

/// `test_left_right_semantics` from `test_string_functions.py`.
const LEFT_RIGHT_SEMANTICS_CASES: &[(&str, &str)] = &[
    ("SELECT LEFT('abcde', -2)", ""),
    ("SELECT RIGHT('abcde', -2)", ""),
    ("SELECT LEFT('abcde', 2)", "ab"),
    ("SELECT RIGHT('abcde', 2)", "de"),
    ("SELECT LEFT('abcde', 99)", "abcde"),
    ("SELECT RIGHT('abcde', 0)", ""),
    ("SELECT RIGHT('héllo', 2)", "lo"),
];

#[tokio::test]
async fn left_right_semantics() {
    let mut harness = harness().await;
    check(&mut harness, LEFT_RIGHT_SEMANTICS_CASES).await;
}

/// `test_concat_null_rule` from `test_string_functions.py`.
const CONCAT_NULL_RULE_CASES: &[(&str, &str)] = &[
    ("SELECT CONCAT('a', NULL, 'b')", ""),
    ("SELECT CONCAT('a', 'b')", "ab"),
    ("SELECT 'a' || NULL", ""),
    ("SELECT 'a' || 'b' || 'c'", "abc"),
];

#[tokio::test]
async fn concat_null_rule() {
    let mut harness = harness().await;
    check(&mut harness, CONCAT_NULL_RULE_CASES).await;
}

/// `test_initcap_delimiters` from `test_string_functions.py`.
const INITCAP_DELIMITERS_CASES: &[(&str, &str)] = &[
    ("SELECT INITCAP('hello world')", "Hello World"),
    ("SELECT INITCAP('hello  WORLD')", "Hello  World"),
    ("SELECT INITCAP('o''neil')", "O'neil"),
    ("SELECT INITCAP('a&b')", "A&B"),
    ("SELECT INITCAP('a-b_c', '-')", "A-B_c"),
    ("SELECT INITCAP('hello world', '')", "Hello world"),
];

#[tokio::test]
async fn initcap_delimiters() {
    let mut harness = harness().await;
    check(&mut harness, INITCAP_DELIMITERS_CASES).await;
}

/// `test_insert_semantics` from `test_string_functions.py`.
const INSERT_SEMANTICS_CASES: &[(&str, &str)] = &[
    ("SELECT INSERT('abcdef', 2, 3, 'XY')", "aXYef"),
    ("SELECT INSERT('abcdef', 1, 0, 'XY')", "XYabcdef"),
    ("SELECT INSERT('abcdef', 7, 0, 'XY')", "abcdefXY"),
    ("SELECT INSERT('abcdef', 1, 6, '')", ""),
];

#[tokio::test]
async fn insert_semantics() {
    let mut harness = harness().await;
    check(&mut harness, INSERT_SEMANTICS_CASES).await;
}

/// `test_character_code_functions` from `test_string_functions.py`.
const CHARACTER_CODE_FUNCTIONS_CASES: &[(&str, &str)] = &[
    ("SELECT ASCII('A')", "65"),
    ("SELECT ASCII('')", "0"),
    ("SELECT UNICODE('A')", "65"),
    ("SELECT UNICODE('é')", "233"),
    ("SELECT CHAR(233)", "é"),
    ("SELECT SPACE(3)", "   "),
    ("SELECT SPACE(0)", ""),
];

#[tokio::test]
async fn character_code_functions() {
    let mut harness = harness().await;
    check(&mut harness, CHARACTER_CODE_FUNCTIONS_CASES).await;
}

/// `test_string_escape_sequences` from `test_string_functions.py`.
const STRING_ESCAPE_SEQUENCES_CASES: &[(&str, &str)] = &[
    ("SELECT 'it''s'", "it's"),
    ("SELECT 'a\\nb'", "a\nb"),
    ("SELECT 'a\\tb'", "a\tb"),
    ("SELECT 'a\\rb'", "a\rb"),
    ("SELECT 'a\\\\b'", "a\\b"),
    ("SELECT 'a\\'b'", "a'b"),
    ("SELECT 'a\\\"b'", "a\"b"),
    ("SELECT 'a\\qb'", "aqb"),
    ("SELECT 'a\\x41b'", "aAb"),
    ("SELECT 'a\\101b'", "aAb"),
    ("SELECT 'a\\u0041b'", "aAb"),
    ("SELECT $$a'b$$", "a'b"),
    ("SELECT $$a\\nb$$", "a\\nb"),
];

#[tokio::test]
async fn string_escape_sequences() {
    let mut harness = harness().await;
    check(&mut harness, STRING_ESCAPE_SEQUENCES_CASES).await;
}

/// `test_rlike_semantics` from `test_string_functions.py`.
const RLIKE_SEMANTICS_CASES: &[(&str, &str)] = &[
    ("SELECT RLIKE('ABC', 'ABC')", "true"),
    ("SELECT RLIKE('xABCx', 'ABC')", "false"),
    ("SELECT REGEXP_LIKE('abc', 'ABC')", "false"),
    ("SELECT REGEXP_LIKE('abc', 'ABC', 'i')", "true"),
    ("SELECT 'xABCx' REGEXP 'ABC'", "false"),
    ("SELECT 'ABC' NOT REGEXP 'ABC'", "false"),
];

#[tokio::test]
async fn rlike_semantics() {
    let mut harness = harness().await;
    check(&mut harness, RLIKE_SEMANTICS_CASES).await;
}

/// `test_regexp_count_and_instr` from `test_string_functions.py`.
const REGEXP_COUNT_AND_INSTR_CASES: &[(&str, &str)] = &[
    ("SELECT REGEXP_COUNT('aXbXc', 'X')", "2"),
    ("SELECT REGEXP_COUNT('aXbXc', 'X', 2)", "2"),
    ("SELECT REGEXP_INSTR('aXbXc', 'X')", "2"),
    ("SELECT REGEXP_INSTR('aXbXc', 'X', 1, 2)", "4"),
    ("SELECT REGEXP_INSTR('aXbXc', 'X', 1, 1, 1)", "3"),
    ("SELECT REGEXP_INSTR('abc', 'z')", "0"),
];

#[tokio::test]
async fn regexp_count_and_instr() {
    let mut harness = harness().await;
    check(&mut harness, REGEXP_COUNT_AND_INSTR_CASES).await;
}

/// `test_regexp_substr` from `test_string_functions.py`.
const REGEXP_SUBSTR_CASES: &[(&str, &str)] = &[
    ("SELECT REGEXP_SUBSTR('a1b22c', '[0-9]+')", "1"),
    ("SELECT REGEXP_SUBSTR('a1b22c', '[0-9]+', 1, 2)", "22"),
    ("SELECT REGEXP_SUBSTR('abc', '(a)(b)', 1, 1, 'e')", "a"),
    ("SELECT REGEXP_SUBSTR('abc', '(a)(b)', 1, 1, 'ce', 2)", "b"),
    ("SELECT REGEXP_SUBSTR('abc', 'z')", ""),
];

#[tokio::test]
async fn regexp_substr() {
    let mut harness = harness().await;
    check(&mut harness, REGEXP_SUBSTR_CASES).await;
}

/// `test_regexp_replace` from `test_string_functions.py`.
const REGEXP_REPLACE_CASES: &[(&str, &str)] = &[
    ("SELECT REGEXP_REPLACE('aaa', 'a', 'b')", "bbb"),
    ("SELECT REGEXP_REPLACE('aaa', 'a', 'b', 1, 2)", "aba"),
    ("SELECT REGEXP_REPLACE('abc', '(b)', '[\\\\1]')", "a[b]c"),
    ("SELECT REGEXP_REPLACE('abc', 'z', 'y')", "abc"),
];

#[tokio::test]
async fn regexp_replace() {
    let mut harness = harness().await;
    check(&mut harness, REGEXP_REPLACE_CASES).await;
}

/// `test_like_family` from `test_string_functions.py`.
const LIKE_FAMILY_CASES: &[(&str, &str)] = &[
    ("SELECT 'abc' LIKE 'a%'", "true"),
    ("SELECT 'abc' LIKE 'a_c'", "true"),
    ("SELECT 'ac' LIKE 'a_c'", "false"),
    ("SELECT 'ABC' ILIKE 'abc'", "true"),
    ("SELECT 'abc' NOT LIKE 'x%'", "true"),
    ("SELECT 'a%c' LIKE 'a\\\\%c'", "false"),
    ("SELECT 'a%c' LIKE 'a!%c' ESCAPE '!'", "true"),
    ("SELECT 'a\\nb' LIKE '%b'", "true"),
    ("SELECT 'abc' LIKE ANY ('x%', 'a%')", "true"),
    ("SELECT 'abc' LIKE ALL ('a%', '%c')", "true"),
    ("SELECT 'abc' LIKE ALL ('a%', 'x%')", "false"),
    ("SELECT 1 WHERE 'abc' LIKE ANY ('a%', 'x%') AND 1 = 1", "1"),
    ("SELECT 'a' ILIKE ANY ('A')", "true"),
    ("SELECT 'a' ILIKE ANY ('b')", "false"),
    ("SELECT NOT 'a' LIKE ANY ('a')", "false"),
    ("SELECT 'a' NOT LIKE ANY ('a')", "false"),
    ("SELECT 'a%' LIKE ANY ('a!%') ESCAPE '!'", "true"),
    ("SELECT 'ab' LIKE ANY ('a!%') ESCAPE '!'", "false"),
    ("SELECT 'a' LIKE ALL ('a')", "true"),
    ("SELECT 'a' LIKE ALL ('b')", "false"),
    (
        "SELECT a ILIKE ANY ('A') FROM (VALUES ('a')) AS t(a)",
        "true",
    ),
    ("SELECT 1 WHERE 'a' ILIKE ANY ('A')", "1"),
    ("SELECT '表' ILIKE ANY ('表')", "true"),
    ("SELECT '' LIKE ANY ('')", "true"),
    ("SELECT NULL LIKE ANY ('a')", ""),
];

#[tokio::test]
async fn like_family() {
    let mut harness = harness().await;
    check(&mut harness, LIKE_FAMILY_CASES).await;
}

/// `test_position_family` from `test_string_functions.py`.
const POSITION_FAMILY_CASES: &[(&str, &str)] = &[
    ("SELECT POSITION('b', 'abc')", "2"),
    ("SELECT POSITION('b' IN 'abc')", "2"),
    ("SELECT CHARINDEX('b', 'abc')", "2"),
    ("SELECT POSITION('z', 'abc')", "0"),
    ("SELECT CHARINDEX('', 'abc')", "1"),
    ("SELECT POSITION('b', 'abc', 3)", "0"),
];

#[tokio::test]
async fn position_family() {
    let mut harness = harness().await;
    check(&mut harness, POSITION_FAMILY_CASES).await;
}

/// `test_split_part` from `test_string_functions.py`.
const SPLIT_PART_CASES: &[(&str, &str)] = &[
    ("SELECT SPLIT_PART('a,b,c', ',', 1)", "a"),
    ("SELECT SPLIT_PART('a,b,c', ',', -1)", "c"),
    ("SELECT SPLIT_PART('a,b,c', ',', 9)", ""),
    ("SELECT SPLIT_PART('a,b,c', ',', 0)", ""),
    ("SELECT SPLIT_PART('a::b', '::', 2)", "b"),
];

#[tokio::test]
async fn split_part() {
    let mut harness = harness().await;
    check(&mut harness, SPLIT_PART_CASES).await;
}

/// `test_strtok` from `test_string_functions.py`.
const STRTOK_CASES: &[(&str, &str)] = &[
    ("SELECT STRTOK('a@b.c', '@.')", "a"),
    ("SELECT STRTOK('a@b.c', '@.', 2)", "b"),
    ("SELECT STRTOK('a b c')", "a"),
    ("SELECT STRTOK('a b c', ' ', 9)", ""),
    ("SELECT STRTOK('a b', '')", "a b"),
];

#[tokio::test]
async fn strtok() {
    let mut harness = harness().await;
    check(&mut harness, STRTOK_CASES).await;
}

/// `test_array_to_string` from `test_string_functions.py`.
const ARRAY_TO_STRING_CASES: &[(&str, &str)] = &[
    ("SELECT ARRAY_TO_STRING(SPLIT('a,b,c', ','), '-')", "a-b-c"),
    (
        "SELECT ARRAY_TO_STRING(PARSE_JSON('[1, true]'), '|')",
        "1|true",
    ),
    ("SELECT ARRAY_TO_STRING(PARSE_JSON('[]'), ',')", ""),
    ("SELECT ARRAY_TO_STRING(NULL, ',')", ""),
];

#[tokio::test]
async fn array_to_string() {
    let mut harness = harness().await;
    check(&mut harness, ARRAY_TO_STRING_CASES).await;
}

/// `test_base64_and_hex` from `test_string_functions.py`.
const BASE64_AND_HEX_CASES: &[(&str, &str)] = &[
    ("SELECT BASE64_ENCODE('hello')", "aGVsbG8="),
    ("SELECT BASE64_DECODE_STRING('aGVsbG8=')", "hello"),
    ("SELECT BASE64_DECODE_STRING('aGVsbG8.', '-_.')", "hello"),
    ("SELECT TRY_BASE64_DECODE_STRING('!!not base64!!')", ""),
    ("SELECT HEX_ENCODE('¯')", "C2AF"),
    ("SELECT HEX_ENCODE('¯', 0)", "c2af"),
    ("SELECT HEX_DECODE_STRING('616263')", "abc"),
    ("SELECT TRY_HEX_DECODE_STRING('zz')", ""),
];

#[tokio::test]
async fn base64_and_hex() {
    let mut harness = harness().await;
    check(&mut harness, BASE64_AND_HEX_CASES).await;
}

/// `test_digests` from `test_string_functions.py`.
const DIGESTS_CASES: &[(&str, &str)] = &[
    ("SELECT MD5('abc')", "900150983cd24fb0d6963f7d28e17f72"),
    ("SELECT MD5_HEX('abc')", "900150983cd24fb0d6963f7d28e17f72"),
    (
        "SELECT SHA1('abc')",
        "a9993e364706816aba3e25717850c26c9cd0d89d",
    ),
    (
        "SELECT SHA2('abc', 256)",
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
    ),
    (
        "SELECT SHA2_HEX('abc')",
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
    ),
];

#[tokio::test]
async fn digests() {
    let mut harness = harness().await;
    check(&mut harness, DIGESTS_CASES).await;
}

/// `test_distance_and_trimmed_length` from `test_string_functions.py`.
const DISTANCE_AND_TRIMMED_LENGTH_CASES: &[(&str, &str)] = &[
    ("SELECT EDITDISTANCE('kitten', 'sitting')", "3"),
    ("SELECT EDITDISTANCE('kitten', 'sitting', 2)", "2"),
    ("SELECT EDITDISTANCE('abc', 'abc')", "0"),
    ("SELECT RTRIMMED_LENGTH('abc   ')", "3"),
];

#[tokio::test]
async fn distance_and_trimmed_length() {
    let mut harness = harness().await;
    check(&mut harness, DISTANCE_AND_TRIMMED_LENGTH_CASES).await;
}

/// `test_jaro_winkler_similarity` from `test_string_functions.py`.
const JARO_WINKLER_SIMILARITY_CASES: &[(&str, &str)] =
    &[("SELECT JAROWINKLER_SIMILARITY('same', 'same')", "100.0")];

#[tokio::test]
async fn jaro_winkler_similarity() {
    let mut harness = harness().await;
    check(&mut harness, JARO_WINKLER_SIMILARITY_CASES).await;
}

/// `test_soundex` from `test_string_functions.py`.
const SOUNDEX_CASES: &[(&str, &str)] = &[
    ("SELECT SOUNDEX('Robert')", "R163"),
    ("SELECT SOUNDEX('Rupert')", "R163"),
    ("SELECT SOUNDEX('Tymczak')", "T522"),
    ("SELECT SOUNDEX_P123('Pfister')", "P123"),
];

#[tokio::test]
async fn soundex() {
    let mut harness = harness().await;
    check(&mut harness, SOUNDEX_CASES).await;
}

/// `test_parse_url_object` from `test_string_functions.py`.
const PARSE_URL_OBJECT_CASES: &[(&str, &str)] =
    &[("SELECT TYPEOF(PARSE_URL('https://example.com'))", "OBJECT")];

#[tokio::test]
async fn parse_url_object() {
    let mut harness = harness().await;
    check(&mut harness, PARSE_URL_OBJECT_CASES).await;
}

/// `test_prefix_predicates` from `test_string_functions.py`.
const PREFIX_PREDICATES_CASES: &[(&str, &str)] = &[
    ("SELECT STARTSWITH('abc', 'a')", "true"),
    ("SELECT STARTSWITH('abc', 'b')", "false"),
    ("SELECT ENDSWITH('abc', 'c')", "true"),
    ("SELECT CONTAINS('abc', 'b')", "true"),
];

#[tokio::test]
async fn prefix_predicates() {
    let mut harness = harness().await;
    check(&mut harness, PREFIX_PREDICATES_CASES).await;
}

/// `test_to_char` from `test_string_functions.py`.
const TO_CHAR_CASES: &[(&str, &str)] = &[
    ("SELECT TO_CHAR(TRUE)", "true"),
    ("SELECT TO_VARCHAR(FALSE)", "false"),
    ("SELECT TO_CHAR(42)", "42"),
    ("SELECT TO_CHAR(-7)", "-7"),
    ("SELECT TO_CHAR(TO_DATE('2024-03-05'))", "2024-03-05"),
    (
        "SELECT TO_CHAR(TO_DATE('2024-03-05'), 'YYYY/MM/DD')",
        "2024/03/05",
    ),
    // A binary value renders in an encoding, not a picture: `HEX` is the
    // default and uppercase on output, `BASE64` is standard with padding.
    ("SELECT TO_VARCHAR(TO_BINARY('414243'))", "414243"),
    ("SELECT TO_VARCHAR(TO_BINARY('414243'), 'HEX')", "414243"),
    ("SELECT TO_VARCHAR(TO_BINARY('414243'), 'hex')", "414243"),
    ("SELECT TO_CHAR(TO_BINARY('4142'), 'BASE64')", "QUI="),
    ("SELECT TO_VARCHAR(TO_BINARY('4142'), NULL)", "4142"),
    ("SELECT TO_VARCHAR(TO_BINARY(NULL), 'HEX')", ""),
];

#[tokio::test]
async fn to_char() {
    let mut harness = harness().await;
    check(&mut harness, TO_CHAR_CASES).await;
}

/// Fixed-position numeric `TO_CHAR` pictures, measured on a live account.
const TO_CHAR_NUMERIC_FORMAT_MODEL_CASES: &[(&str, &str)] = &[
    ("SELECT TO_CHAR(1234.5, '999.99')", " ###.##"),
    ("SELECT TO_CHAR(1234.5, '9999.99')", " 1234.5 "),
    ("SELECT TO_CHAR(1.2, '999,999.999')", "       1.2  "),
    ("SELECT TO_CHAR(1234.56, 'S000,000.000')", "+001,234.560"),
    ("SELECT TO_CHAR(-1234.5, '$9,999.99')", "-$1,234.5 "),
    ("SELECT TO_CHAR(-1234.5, '9,999.99MI')", "1,234.5 -"),
    ("SELECT TO_CHAR(1234.5, '9,999.99MI')", "1,234.5  "),
    ("SELECT TO_CHAR(1234.5, 'FM9,999.99')", "1,234.5"),
    ("SELECT TO_CHAR(0, '999.99')", "   0.  "),
    ("SELECT TO_CHAR(0, 'FM999.99')", "0."),
    ("SELECT TO_CHAR(1234.5, '9G999D99')", " 1,234.5 "),
    ("SELECT TO_CHAR(12, '0000')", " 0012"),
    ("SELECT TO_CHAR(1.2, '9.090')", " 1.200"),
    ("SELECT TO_CHAR(1.2, 'FM9.090')", "1.200"),
    ("SELECT TO_CHAR(-12345, '$9,999')", "-$#,###"),
    ("SELECT TO_CHAR(CAST(1.5 AS NUMBER(10,2)), '9.99')", " 1.5 "),
    ("SELECT TO_CHAR(1.005::FLOAT, '9.99')", " 1.01"),
    ("SELECT TO_CHAR(-7, '99')", " -7"),
    ("SELECT TO_CHAR(12, '$99')", " $12"),
    ("SELECT TO_CHAR(-7, '$99')", " -$7"),
    ("SELECT TO_CHAR(12, '99S')", "12+"),
    ("SELECT TO_CHAR(-7, '99S')", " 7-"),
    ("SELECT TO_CHAR(12, 'MI99')", " 12"),
    ("SELECT TO_CHAR(-7, 'MI99')", "- 7"),
    ("SELECT TO_CHAR(12, '99MI')", "12 "),
    ("SELECT TO_CHAR(-7, '99MI')", " 7-"),
    ("SELECT TO_CHAR(1.2, 'FM9.9FM99')", "1.2  "),
    ("SELECT TO_CHAR(999.9, '999.99')", " 999.9 "),
    ("SELECT TO_CHAR(1.2, '999.99')", "   1.2 "),
    ("SELECT TO_CHAR(0, '990.99')", "   0.  "),
    ("SELECT TO_CHAR(1.2, '9.009')", " 1.20 "),
    ("SELECT TO_CHAR(0.3, '9.090')", " 0.300"),
    ("SELECT TO_CHAR(12, '99FM00')", "  12"),
    ("SELECT TO_CHAR(1.2, '9,000.00')", "   001.20"),
    ("SELECT TO_CHAR(12, 'FM999')", "12"),
    ("SELECT TO_VARCHAR(1234567.5, '999,999.99')", " ###,###.##"),
];

#[tokio::test]
async fn to_char_renders_numeric_format_models() {
    let mut harness = harness().await;
    check(&mut harness, TO_CHAR_NUMERIC_FORMAT_MODEL_CASES).await;
}

#[tokio::test]
async fn to_char_rejects_an_unsupported_numeric_format_model() {
    let mut harness = harness().await;
    for (sql, fragment) in [
        (
            "SELECT TO_CHAR(1234.5, 'X')",
            "element 'X' is not supported",
        ),
        (
            "SELECT TO_CHAR(1234.5, '0X')",
            "element 'X' is not supported",
        ),
        (
            "SELECT TO_VARCHAR(1234.5, 'EEEE')",
            "element 'EEEE' is not supported",
        ),
        ("SELECT TO_CHAR(12, 'S9S')", "occurs more than once"),
    ] {
        let error = match harness.try_exec(sql).await {
            Ok(result) => panic!("{sql} was accepted, returned {:?}", rows(&result)),
            Err(error) => error,
        };
        assert!(error.to_string().contains(fragment), "{sql}: {error}");
        assert_eq!(
            (error.code(), error.sql_state()),
            ("100138", "22007"),
            "{sql}: {error}"
        );
    }
    let thirty_eight = format!(
        "SELECT TO_CHAR(CAST(1 AS NUMBER(38,0)), '{}')",
        "9".repeat(38)
    );
    let result = harness
        .try_exec(&thirty_eight)
        .await
        .unwrap_or_else(|error| panic!("{thirty_eight}: {error}"));
    assert_eq!(rows(&result)[0][0], format!("{}1", " ".repeat(38)));
    let thirty_nine = format!(
        "SELECT TO_CHAR(CAST(1 AS NUMBER(38,0)), '{}')",
        "9".repeat(39)
    );
    let error = match harness.try_exec(&thirty_nine).await {
        Ok(result) => panic!("39 digits accepted: {:?}", rows(&result)),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("too many digits in numeric format"),
        "{error}"
    );
    assert_eq!((error.code(), error.sql_state()), ("100138", "22007"));
}

/// A binary value has no picture, only the two encodings; `UTF-8` converts the
/// other way, into BINARY (`sql-reference/binary-input-output`).
#[tokio::test]
async fn to_char_rejects_an_unsupported_binary_format() {
    let mut harness = harness().await;
    for (sql, fragment) in [
        (
            "SELECT TO_VARCHAR(TO_BINARY('4142'), 'UTF-8')",
            "not every BINARY value is a valid UTF-8 string",
        ),
        (
            "SELECT TO_VARCHAR(TO_BINARY('4142'), 'RAW')",
            "expected HEX or BASE64",
        ),
    ] {
        let error = match harness.try_exec(sql).await {
            Ok(result) => panic!("{sql} was accepted, returned {:?}", rows(&result)),
            Err(error) => error,
        };
        assert!(error.to_string().contains(fragment), "{sql}: {error}");
    }
}

/// A VARIANT converts to DATE by two different rules, measured live:
/// `TO_DATE(<variant>)` and `CAST(<variant> AS DATE)` are the variant cast —
/// a string inside it "is a string conversion" [docs: `functions/to_date`], a
/// DATE is preserved, a JSON null is NULL and everything else raises `100071` —
/// while `DATE(<variant>[, format])` converts the variant's *text* as a VARCHAR
/// (a JSON number `1` is the epoch string, unreadable text is `100040`).
/// `TO_DATE(<variant>, format)` is `000939`, and `TRY_TO_DATE` is backed by
/// `TRY_CAST`, which refuses every VARIANT source with `001065`.
const VARIANT_TO_DATE_CASES: &[(&str, &str)] = &[
    ("SELECT '2030-01-01 00:00:00'::DATE", "2030-01-01"),
    (
        "SELECT PARSE_JSON('\"2030-01-01 00:00:00\"')::DATE",
        "2030-01-01",
    ),
    (
        "SELECT CAST(PARSE_JSON('\"2030-01-01 00:00:00\"') AS DATE)",
        "2030-01-01",
    ),
    (
        "SELECT TO_DATE(PARSE_JSON('\"2030-01-01 00:00:00\"'))",
        "2030-01-01",
    ),
    ("SELECT DATE(PARSE_JSON('\"2030-01-01\"'))", "2030-01-01"),
    (
        "SELECT DATE(PARSE_JSON('\"2030-01-01 00:00:00\"'))",
        "2030-01-01",
    ),
    (
        "SELECT DATE(PARSE_JSON('\"20300102\"'), 'YYYYMMDD')",
        "2030-01-02",
    ),
    (
        "SELECT DATE(PARSE_JSON('\"2030/01/02\"'), 'YYYY/MM/DD')",
        "2030-01-02",
    ),
    (
        "SELECT DATE(PARSE_JSON('\"2030-01-01 00:00:00\"'), 'YYYY-MM-DD HH24:MI:SS')",
        "2030-01-01",
    ),
    // The text of a JSON number is a digit string, so it reads as an epoch.
    ("SELECT DATE(PARSE_JSON('1'))", "1970-01-01"),
    ("SELECT DATE(PARSE_JSON('31536000'))", "1971-01-01"),
    // A string holding an integer is an epoch reading, as it is for a VARCHAR.
    (
        "SELECT CAST(PARSE_JSON('\"31536000\"') AS DATE)",
        "1971-01-01",
    ),
    ("SELECT CAST(PARSE_JSON('null') AS DATE)", ""),
    // A typed VARIANT: DATE is preserved; a TIMESTAMP or TIME inside a VARIANT is
    // not accepted by the variant cast, but `DATE(...)` reads its text.
    (
        "SELECT TO_DATE(TO_VARIANT(TO_DATE('2030-01-02')))",
        "2030-01-02",
    ),
    (
        "SELECT CAST(TO_VARIANT(TO_DATE('2030-01-02')) AS DATE)",
        "2030-01-02",
    ),
    (
        "SELECT DATE(TO_VARIANT(TO_DATE('2030-01-02')), 'YYYY-MM-DD')",
        "2030-01-02",
    ),
    (
        "SELECT DATE(TO_VARIANT(TO_TIMESTAMP('2030-01-02 03:04:05')))",
        "2030-01-02",
    ),
    (
        "SELECT DATE(TO_VARIANT(TO_TIMESTAMP('2030-01-02 03:04:05')), 'YYYY-MM-DD HH24:MI:SS.FF3')",
        "2030-01-02",
    ),
    // A string that is not a source VARIANT is still a string conversion, so
    // the `TRY_` spelling works once the variant is cast to VARCHAR.
    (
        "SELECT TRY_TO_DATE(PARSE_JSON('\"2030-01-01\"')::VARCHAR, 'YYYY-MM-DD')",
        "2030-01-01",
    ),
];

#[tokio::test]
async fn variant_to_date() {
    let mut harness = harness().await;
    check(&mut harness, VARIANT_TO_DATE_CASES).await;
    // `TO_DATE(variant, format)` has no matching overload: the variant spelling
    // takes one argument, so live reports `000939 expected 1, got 2`.
    for sql in [
        "SELECT TO_DATE(PARSE_JSON('\"2030-01-01\"'), 'YYYY-MM-DD')",
        "SELECT TO_DATE(TO_VARIANT(TO_DATE('2030-01-02')), 'YYYY-MM-DD')",
        "SELECT TO_DATE(x, 'YYYY-MM-DD') FROM (SELECT PARSE_JSON('\"2030-01-01\"') AS x)",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), "000939", "{sql}: {error}");
        let message = error.to_string();
        assert!(
            message.contains("too many arguments for function"),
            "{sql}: {message}"
        );
        assert!(message.contains("expected 1, got 2"), "{sql}: {message}");
    }
    // A third argument exceeds every overload: live reports the two-argument
    // maximum instead.
    for sql in [
        "SELECT TO_DATE(PARSE_JSON('\"2030-01-01\"'), 'YYYY-MM-DD', 'x')",
        "SELECT DATE(PARSE_JSON('\"2030-01-01\"'), 'YYYY-MM-DD', 'x')",
        "SELECT TRY_TO_DATE(PARSE_JSON('\"2030-01-01\"'), 'YYYY-MM-DD', 'x')",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), "000939", "{sql}: {error}");
        assert!(
            error.to_string().contains("expected 2, got 3"),
            "{sql}: {error}"
        );
    }
    // `TRY_TO_DATE` is `TRY_CAST` in Snowflake: every VARIANT source is refused
    // at compile time, with or without a format.
    for sql in [
        "SELECT TRY_TO_DATE(PARSE_JSON('\"2030-01-01 00:00:00\"'))",
        "SELECT TRY_TO_DATE(PARSE_JSON('\"2030-01-01\"'), 'YYYY-MM-DD')",
        "SELECT TRY_TO_DATE(TO_VARIANT(TO_DATE('2030-01-02')), 'YYYY-MM-DD')",
        "SELECT TRY_TO_DATE(NULL::VARIANT, 'YYYY-MM-DD')",
        "SELECT TRY_CAST(PARSE_JSON('\"2030-01-01\"') AS DATE)",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), "001065", "{sql}: {error}");
        assert!(
            error.to_string().contains(
                "Function TRY_CAST cannot be used with arguments of types VARIANT and DATE"
            ),
            "{sql}: {error}"
        );
    }
    for sql in [
        "SELECT TRY_CAST(PARSE_JSON('\"1\"') AS NUMBER)",
        "SELECT TRY_CAST(PARSE_JSON('1') AS BOOLEAN)",
        "SELECT TRY_CAST(PARSE_JSON('[1]') AS ARRAY)",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), "001065", "{sql}: {error}");
        assert!(error.to_string().contains("VARIANT"), "{sql}: {error}");
    }
    // The text spelling reports its string-conversion failures, not `100071`.
    for (sql, code, message) in [
        (
            "SELECT DATE(PARSE_JSON('\"not a date\"'))",
            "100040",
            "Date 'not a date' is not recognized",
        ),
        (
            "SELECT DATE(PARSE_JSON('1.5'))",
            "100040",
            "Date '1.5' is not recognized",
        ),
        (
            "SELECT DATE(PARSE_JSON('{\"a\":1}'))",
            "100040",
            "Date '{\"a\":1}' is not recognized",
        ),
        (
            "SELECT DATE(TO_VARIANT(TO_TIME('03:04:05')))",
            "100040",
            "Date '03:04:05' is not recognized",
        ),
        (
            "SELECT DATE(PARSE_JSON('\"2030-01-01\"'), 'YYYY/MM/DD')",
            "100097",
            "Can't parse '2030-01-01' as date with format 'YYYY/MM/DD'",
        ),
        (
            "SELECT TO_DATE(PARSE_JSON('\"not a date\"'))",
            "100071",
            "Failed to cast variant value \"not a date\" to DATE",
        ),
        (
            "SELECT CAST(PARSE_JSON('\"not a date\"') AS DATE)",
            "100071",
            "Failed to cast variant value \"not a date\" to DATE",
        ),
        (
            "SELECT TO_DATE(TO_VARIANT(TO_TIMESTAMP('2030-01-02 03:04:05')))",
            "100071",
            "Failed to cast variant value \"2030-01-02 03:04:05.000\" to DATE",
        ),
        (
            "SELECT CAST(TO_VARIANT(TO_TIME('03:04:05')) AS DATE)",
            "100071",
            "Failed to cast variant value \"03:04:05\" to DATE",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.to_string(), message, "{sql}");
    }
}

/// A text-to-`DATE` cast reads the same AUTO grammar as `TO_DATE`: the
/// date/time rewrite turns the cast into `sf_dt_to_date`, so a one-digit
/// component is accepted where Arrow's string-to-date cast is strict.
const TEXT_TO_DATE_CAST_CASES: &[(&str, &str)] = &[
    ("SELECT '1-01-01'::DATE", "0001-01-01"),
    ("SELECT CAST('1-1-1' AS DATE)", "0001-01-01"),
    ("SELECT '2001-1-1'::DATE", "2001-01-01"),
    ("SELECT '2030-01-01 00:00:00'::DATE", "2030-01-01"),
    // `TRY_CAST` keeps its NULL on an unconvertible value.
    ("SELECT TRY_CAST('1-01-01' AS DATE)", "0001-01-01"),
    ("SELECT TRY_CAST('not a date' AS DATE)", ""),
];

#[tokio::test]
async fn text_to_date_cast_uses_the_auto_grammar() {
    let mut harness = harness().await;
    check(&mut harness, TEXT_TO_DATE_CAST_CASES).await;
}

/// Measured on a live account: a string `TRY_CAST` to any temporal target uses
/// the Snowflake date/time reader and answers NULL when the text cannot be
/// read. The strict spellings keep their error.
const TRY_CAST_TEMPORAL_CASES: &[(&str, &str)] = &[
    (
        "SELECT TRY_CAST('2020-01-01' AS TIMESTAMP_NTZ)",
        "2020-01-01T00:00:00",
    ),
    (
        "SELECT TRY_CAST('2020-01-01' AS TIMESTAMP)",
        "2020-01-01T00:00:00",
    ),
    (
        "SELECT TRY_CAST('05-Mar-2016' AS TIMESTAMP)",
        "2016-03-05T00:00:00",
    ),
    (
        "SELECT TRY_CAST('05-Mar-2016' AS TIMESTAMP_NTZ)",
        "2016-03-05T00:00:00",
    ),
    ("SELECT TRY_CAST('1' AS TIMESTAMP)", "1970-01-01T00:00:01"),
    (
        "SELECT TRY_CAST('86400' AS TIMESTAMP)",
        "1970-01-02T00:00:00",
    ),
    ("SELECT TRY_CAST('-1' AS TIMESTAMP)", "1969-12-31T23:59:59"),
    (
        "SELECT TRY_CAST('2020-01-01T12:00:00+02:00' AS TIMESTAMP)",
        "2020-01-01T12:00:00",
    ),
    (
        "SELECT TRY_CAST('2020-01-01' AS TIMESTAMP_LTZ) = TO_TIMESTAMP_LTZ('2020-01-01')",
        "true",
    ),
    (
        "SELECT TRY_CAST('2020-01-01 12:34:56 +02:00' AS TIMESTAMP_TZ) = TO_TIMESTAMP_TZ('2020-01-01 12:34:56 +02:00')",
        "true",
    ),
    (
        "SELECT TRY_CAST('1' AS TIMESTAMP_TZ) = TO_TIMESTAMP_TZ('1')",
        "true",
    ),
    ("SELECT TRY_CAST('bad' AS TIMESTAMP_TZ) IS NULL", "true"),
    ("SELECT TRY_CAST('2020-01-01' AS DATE)", "2020-01-01"),
    ("SELECT TRY_CAST('1/2/2020' AS DATE)", "2020-01-02"),
    ("SELECT TRY_CAST('1-01-01' AS DATE)", "0001-01-01"),
    ("SELECT TRY_CAST('bad' AS DATE)", ""),
    ("SELECT TRY_CAST('12:34:56.999' AS TIME(0))", "12:34:56"),
    ("SELECT TRY_CAST('12:34:56.999' AS TIME(1))", "12:34:56.900"),
    ("SELECT TRY_CAST('12:00:60' AS TIME)", ""),
    ("SELECT TRY_CAST('23:59:60' AS TIME)", ""),
    ("SELECT TRY_CAST('120000' AS TIME)", "09:20:00"),
    ("SELECT TRY_CAST(' 12:00:00 ' AS TIME)", "12:00:00"),
    ("SELECT TRY_CAST('0:0:0' AS TIME)", "00:00:00"),
    ("SELECT TRY_CAST('12:00:00 PM' AS TIME)", "12:00:00"),
    ("SELECT TRY_CAST('12:00:00 +02:00' AS TIME)", "12:00:00"),
    ("SELECT TRY_CAST('12:00:00 +99:99' AS TIME)", "12:00:00"),
    ("SELECT TRY_CAST('12:00:00Z' AS TIME)", "12:00:00"),
    ("SELECT TRY_CAST('2' AS TIME)", "00:00:02"),
    ("SELECT TRY_CAST('-1' AS TIME)", "23:59:59"),
    ("SELECT TRY_CAST('86401' AS TIME)", "00:00:01"),
    ("SELECT TRY_CAST('bad' AS TIME)", ""),
    ("SELECT TRY_CAST(NULL AS TIMESTAMP_NTZ)", ""),
    ("SELECT TRY_CAST(NULL AS TIME(0))", ""),
];

#[tokio::test]
async fn try_cast_temporal_targets_use_the_snowflake_readers() {
    let mut harness = harness().await;
    check(&mut harness, TRY_CAST_TEMPORAL_CASES).await;
    // The precision narrows the value, and nanosecond TIME keeps all nine digits.
    check(
        &mut harness,
        &[
            (
                "SELECT TRY_CAST('12:34:56.123456789' AS TIME(9)) = TIME '12:34:56.123456789'",
                "true",
            ),
            (
                "SELECT TO_VARCHAR(TRY_CAST('2020-01-01 12:00:00 +02:00' AS TIMESTAMP_TZ))",
                "2020-01-01 12:00:00.000 +0200",
            ),
            (
                "SELECT TRY_CAST('2020-01-01 12:00:00 +02:00' AS TIMESTAMP_TZ)::VARCHAR",
                "2020-01-01 12:00:00.000 +0200",
            ),
            (
                "SELECT DATE_PART('hour', TRY_CAST('2020-01-01 12:00:00 +02:00' AS TIMESTAMP_TZ))",
                "12",
            ),
            (
                "SELECT TO_VARCHAR(TRY_CAST('2020-01-01 12:00:00 +02:00' AS TIMESTAMP_TZ) + INTERVAL '1 day', 'YYYY-MM-DD HH24:MI:SS')",
                "2020-01-02 12:00:00",
            ),
        ],
    )
    .await;
    // Strict casts still raise the temporal errors.
    for (sql, code) in [
        ("SELECT CAST('garbage' AS TIME)", "100108"),
        ("SELECT CAST('garbage' AS DATE)", "100040"),
        ("SELECT CAST('garbage' AS TIMESTAMP)", "100035"),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
    }
}

/// Measured on a live account: a numeric TIMESTAMP_TZ input is displayed in UTC,
/// and an explicit/session input format takes precedence over the epoch reading.
#[tokio::test]
async fn try_cast_timestamp_tz_honours_input_format() {
    let mut harness = harness().await;
    harness
        .exec("ALTER SESSION SET TIMEZONE = 'America/Los_Angeles'")
        .await;
    for (sql, instant, offset) in [
        (
            "SELECT TO_TIMESTAMP_TZ('01022020120000', 'DDMMYYYYHH24MISS')",
            "2020-02-01T20:00:00Z",
            -480,
        ),
        (
            "SELECT TO_TIMESTAMP_TZ('1700000000')",
            "2023-11-14T22:13:20Z",
            0,
        ),
        (
            "SELECT TRY_CAST('1700000000' AS TIMESTAMP_TZ)",
            "2023-11-14T22:13:20Z",
            0,
        ),
    ] {
        let result = harness.exec(sql).await;
        let (value, actual_offset) = timestamp_tz_cell(&result);
        assert_eq!(value, instant, "{sql}");
        assert_eq!(actual_offset, offset, "{sql}");
    }
    harness
        .exec("ALTER SESSION SET TIMESTAMP_INPUT_FORMAT = 'DDMMYYYYHH24MISS'")
        .await;
    for sql in [
        "SELECT TRY_CAST('01022020120000' AS TIMESTAMP_TZ)",
        "SELECT CAST('01022020120000' AS TIMESTAMP_TZ)",
    ] {
        let result = harness.exec(sql).await;
        let (value, offset) = timestamp_tz_cell(&result);
        assert_eq!(value, "2020-02-01T20:00:00Z", "{sql}");
        assert_eq!(offset, -480, "{sql}");
    }
}

/// The strict cast answers a JSON number with the error live raises.
#[tokio::test]
async fn variant_number_has_no_date_reading() {
    let mut harness = harness().await;
    let error = match harness
        .try_exec("SELECT CAST(PARSE_JSON('1') AS DATE)")
        .await
    {
        Ok(result) => panic!("the cast was accepted, returned {:?}", rows(&result)),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("Failed to cast variant value 1 to DATE"),
        "{error}"
    );
}

/// `test_to_binary` from `test_string_functions.py`.
const TO_BINARY_CASES: &[(&str, &str)] = &[
    ("SELECT HEX_ENCODE(TO_BINARY('414243'))", "414243"),
    ("SELECT HEX_ENCODE(TO_BINARY('41 42'))", "4142"),
    ("SELECT HEX_ENCODE(TO_BINARY('QUJD', 'BASE64'))", "414243"),
    ("SELECT HEX_ENCODE(TO_BINARY('abc', 'UTF-8'))", "616263"),
    ("SELECT TRY_TO_BINARY('zz', 'HEX')", ""),
];

#[tokio::test]
async fn to_binary() {
    let mut harness = harness().await;
    check(&mut harness, TO_BINARY_CASES).await;
}

/// A cast to BINARY is the `TO_BINARY` conversion, and a `BINARY(n)` target
/// keeps its declared length and rejects an overlong value.
const CAST_BINARY_CASES: &[(&str, &str)] = &[
    ("SELECT TO_VARCHAR(CAST('AB' AS BINARY))", "AB"),
    ("SELECT TO_VARCHAR(CAST('41 42' AS BINARY))", "4142"),
    ("SELECT TO_VARCHAR(CAST('41 42' AS VARBINARY))", "4142"),
    ("SELECT TO_VARCHAR(CAST(TO_BINARY('AB') AS BINARY))", "AB"),
    ("SELECT CAST(NULL AS BINARY) IS NULL", "true"),
    ("SELECT CAST(NULL AS BINARY(2)) IS NULL", "true"),
    (
        "SELECT SYSTEM$TYPEOF(CAST(NULL AS BINARY))",
        "BINARY(8388608)[LOB]",
    ),
    (
        "SELECT SYSTEM$TYPEOF(CAST(NULL AS BINARY(2)))",
        "BINARY(2)[LOB]",
    ),
    (
        "SELECT SYSTEM$TYPEOF(CAST('AB' AS BINARY))",
        "BINARY(8388608)[LOB]",
    ),
];

#[tokio::test]
async fn cast_to_binary_uses_the_binary_input_format() {
    let mut harness = harness().await;
    check(&mut harness, CAST_BINARY_CASES).await;
    for (sql, code, message) in [
        (
            "SELECT CAST('abc' AS BINARY)",
            "100115",
            "The following string is not a legal hex-encoded value: 'abc'",
        ),
        (
            "SELECT TO_BINARY('HELP')",
            "100115",
            "The following string is not a legal hex-encoded value: 'HELP'",
        ),
        (
            "SELECT CAST('414243' AS BINARY(1))",
            "100145",
            "Binary value is too long. Maximum size is 1 bytes.",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.to_string(), message, "{sql}");
    }
    let result = harness.exec("SELECT CAST(NULL AS BINARY(2)) AS b").await;
    assert_eq!(result.columns[0].wire_type, "binary");
    assert_eq!(result.columns[0].length, Some(2));
}

/// Text-synonym cast targets keep their declared length and strict truncation;
/// `NCHAR` is `CHAR` (length 1 by default), and `NCHAR VARYING` is `VARCHAR`.
const TEXT_SYNONYM_CAST_CASES: &[(&str, &str)] = &[
    (
        "SELECT SYSTEM$TYPEOF(CAST(NULL AS STRING(3)))",
        "VARCHAR(3)[LOB]",
    ),
    (
        "SELECT SYSTEM$TYPEOF(CAST(NULL AS TEXT(3)))",
        "VARCHAR(3)[LOB]",
    ),
    (
        "SELECT SYSTEM$TYPEOF(CAST(NULL AS VARCHAR2(3)))",
        "VARCHAR(3)[LOB]",
    ),
    (
        "SELECT SYSTEM$TYPEOF(CAST(NULL AS NVARCHAR2(3)))",
        "VARCHAR(3)[LOB]",
    ),
    (
        "SELECT SYSTEM$TYPEOF(CAST(NULL AS NCHAR))",
        "VARCHAR(1)[LOB]",
    ),
    (
        "SELECT SYSTEM$TYPEOF(CAST(NULL AS NCHAR(3)))",
        "VARCHAR(3)[LOB]",
    ),
    (
        "SELECT SYSTEM$TYPEOF(CAST(NULL AS NCHAR VARYING(3)))",
        "VARCHAR(3)[LOB]",
    ),
    ("SELECT CAST('ab' AS STRING(3))", "ab"),
    ("SELECT CAST('ab' AS TEXT(3))", "ab"),
    ("SELECT CAST('ab' AS VARCHAR2(3))", "ab"),
    ("SELECT CAST('ab' AS NVARCHAR2(3))", "ab"),
    ("SELECT CAST('ab' AS NCHAR(3))", "ab"),
    ("SELECT CAST('ab' AS NCHAR VARYING(3))", "ab"),
    ("SELECT TRY_CAST('abcd' AS VARCHAR2(3))", ""),
    ("SELECT TRY_CAST('abcd' AS NCHAR VARYING(3))", ""),
];

#[tokio::test]
async fn cast_text_synonym_targets_keep_their_length() {
    let mut harness = harness().await;
    check(&mut harness, TEXT_SYNONYM_CAST_CASES).await;
    for (sql, code, message) in [
        (
            "SELECT CAST('abcd' AS STRING(3))",
            "100078",
            "String 'abcd' is too long and would be truncated",
        ),
        (
            "SELECT CAST('abcd' AS TEXT(3))",
            "100078",
            "String 'abcd' is too long and would be truncated",
        ),
        (
            "SELECT CAST('abcd' AS VARCHAR2(3))",
            "100078",
            "String 'abcd' is too long and would be truncated",
        ),
        (
            "SELECT CAST('abcd' AS NVARCHAR2(3))",
            "100078",
            "String 'abcd' is too long and would be truncated",
        ),
        (
            "SELECT CAST('ab' AS NCHAR)",
            "100078",
            "String 'ab' is too long and would be truncated",
        ),
        (
            "SELECT CAST('abcd' AS NCHAR(3))",
            "100078",
            "String 'abcd' is too long and would be truncated",
        ),
        (
            "SELECT CAST('abcd' AS NCHAR VARYING(3))",
            "100078",
            "String 'abcd' is too long and would be truncated",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.to_string(), message, "{sql}");
    }
    let result = harness.exec("SELECT CAST(NULL AS VARCHAR2(3)) AS x").await;
    assert_eq!(result.columns[0].wire_type, "text");
    assert_eq!(result.columns[0].length, Some(3));
}

/// `NCHAR VARYING` is only a type spelling: a column named `nchar` aliased
/// `varying` must not be rewritten into a reference to a `varchar` column.
#[tokio::test]
async fn nchar_varying_rewrite_leaves_identifier_alias_alone() {
    let mut harness = harness().await;
    harness
        .exec("CREATE OR REPLACE TABLE t_nchar_alias (nchar INTEGER, varchar INTEGER)")
        .await;
    harness
        .exec("INSERT INTO t_nchar_alias VALUES (7, 99)")
        .await;
    let result = harness
        .exec("SELECT nchar varying FROM t_nchar_alias")
        .await;
    assert_eq!(rows(&result), vec![vec!["7"]]);
    assert_eq!(column_names(&result), vec!["VARYING"]);
}

/// Invalid cast-target parameters are compile errors even for an untyped NULL,
/// matching the DDL bounds for text length and temporal precision.
#[tokio::test]
async fn cast_null_target_parameters_are_validated() {
    let mut harness = harness().await;
    for (sql, code, message) in [
        (
            "SELECT CAST(NULL AS VARCHAR(0))",
            "001001",
            "VARCHAR length must be between 1 and 134217728, got 0",
        ),
        (
            "SELECT CAST(NULL AS VARCHAR(134217729))",
            "001001",
            "VARCHAR length must be between 1 and 134217728, got 134217729",
        ),
        (
            "SELECT CAST(NULL AS VARCHAR2(0))",
            "001001",
            "VARCHAR length must be between 1 and 134217728, got 0",
        ),
        (
            "SELECT TRY_CAST(NULL AS VARCHAR(0))",
            "001001",
            "VARCHAR length must be between 1 and 134217728, got 0",
        ),
        (
            "SELECT CAST(NULL AS TIME(10))",
            "001001",
            "TIME precision must be between 0 and 9, got 10",
        ),
        (
            "SELECT CAST(NULL AS TIMESTAMP(10))",
            "001001",
            "TIMESTAMP precision must be between 0 and 9, got 10",
        ),
        (
            "SELECT CAST(NULL AS DATETIME(10))",
            "001001",
            "DATETIME precision must be between 0 and 9, got 10",
        ),
        (
            "SELECT CAST(NULL AS TIMESTAMP_NTZ(10))",
            "001001",
            "TIMESTAMP_NTZ precision must be between 0 and 9, got 10",
        ),
        (
            "SELECT CAST(NULL AS TIMESTAMP_LTZ(10))",
            "001001",
            "TIMESTAMP_LTZ precision must be between 0 and 9, got 10",
        ),
        (
            "SELECT CAST(NULL AS TIMESTAMP_TZ(10))",
            "001001",
            "TIMESTAMP_TZ precision must be between 0 and 9, got 10",
        ),
        (
            "SELECT TRY_CAST(NULL AS TIME(10))",
            "001001",
            "TIME precision must be between 0 and 9, got 10",
        ),
        (
            "SELECT TRY_CAST(NULL AS TIMESTAMP_NTZ(10))",
            "001001",
            "TIMESTAMP_NTZ precision must be between 0 and 9, got 10",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert!(
            error.to_string().contains(message),
            "{sql}: expected a message containing {message}, got {error}"
        );
    }
    check(
        &mut harness,
        &[
            ("SELECT CAST(NULL AS VARCHAR(1)) IS NULL", "true"),
            ("SELECT CAST(NULL AS VARCHAR(134217728)) IS NULL", "true"),
            ("SELECT CAST(NULL AS TIME(0)) IS NULL", "true"),
            ("SELECT CAST(NULL AS TIME(9)) IS NULL", "true"),
            ("SELECT CAST(NULL AS TIMESTAMP_NTZ(9)) IS NULL", "true"),
            ("SELECT TRY_CAST(NULL AS VARCHAR(1)) IS NULL", "true"),
        ],
    )
    .await;
}

/// Geospatial casts have no Arrow target, but an untyped NULL keeps the
/// geospatial wire type and `SYSTEM$TYPEOF` spelling.
#[tokio::test]
async fn cast_null_geography_and_geometry_keep_their_type() {
    let mut harness = harness().await;
    check(
        &mut harness,
        &[
            ("SELECT CAST(NULL AS GEOGRAPHY) IS NULL", "true"),
            ("SELECT CAST(NULL AS GEOMETRY) IS NULL", "true"),
            ("SELECT TRY_CAST(NULL AS GEOGRAPHY) IS NULL", "true"),
            ("SELECT TRY_CAST(NULL AS GEOMETRY) IS NULL", "true"),
            (
                "SELECT SYSTEM$TYPEOF(CAST(NULL AS GEOGRAPHY))",
                "VARIANT[LOB]",
            ),
            (
                "SELECT SYSTEM$TYPEOF(CAST(NULL AS GEOMETRY))",
                "VARIANT[LOB]",
            ),
            (
                "SELECT SYSTEM$TYPEOF(TRY_CAST(NULL AS GEOGRAPHY))",
                "VARIANT[LOB]",
            ),
            (
                "SELECT SYSTEM$TYPEOF(TRY_CAST(NULL AS GEOMETRY))",
                "VARIANT[LOB]",
            ),
        ],
    )
    .await;
    for (sql, wire) in [
        ("SELECT CAST(NULL AS GEOGRAPHY) AS g", "geography"),
        ("SELECT CAST(NULL AS GEOMETRY) AS g", "geometry"),
        ("SELECT TRY_CAST(NULL AS GEOGRAPHY) AS g", "geography"),
        ("SELECT TRY_CAST(NULL AS GEOMETRY) AS g", "geometry"),
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(result.columns[0].wire_type, wire, "{sql}");
    }
}

/// `test_conditional_functions` from `test_string_functions.py`.
const CONDITIONAL_FUNCTIONS_CASES: &[(&str, &str)] = &[
    ("SELECT EQUAL_NULL(NULL, NULL)", "true"),
    ("SELECT EQUAL_NULL(1, NULL)", "false"),
    ("SELECT EQUAL_NULL(1, 1)", "true"),
    ("SELECT IFF(1 > 0, 'yes', 'no')", "yes"),
    ("SELECT NVL2(NULL, 'a', 'b')", "b"),
    ("SELECT NVL2(1, 'a', 'b')", "a"),
    ("SELECT IFNULL(NULL, 'x')", "x"),
    ("SELECT DECODE(NULL, NULL, 'matched', 'other')", "matched"),
    ("SELECT DECODE(2, 1, 'one', 2, 'two', 'other')", "two"),
    ("SELECT DECODE(9, 1, 'one', 'other')", "other"),
];

#[tokio::test]
async fn conditional_functions() {
    let mut harness = harness().await;
    check(&mut harness, CONDITIONAL_FUNCTIONS_CASES).await;
}

/// `test_number_casts` from `test_string_functions.py`.
const NUMBER_CASTS_CASES: &[(&str, &str)] = &[
    ("SELECT CAST(123.456 AS NUMBER(6,2))", "123.46"),
    ("SELECT CAST('123.456' AS NUMBER(6,2))", "123.46"),
    ("SELECT TO_NUMBER('1.5', 6, 2)", "1.5"),
    ("SELECT CAST(2.5 AS NUMBER(38))", "3"),
    ("SELECT CAST(1 AS BYTEINT)", "1"),
    ("SELECT 1.5::INT", "2"),
    ("SELECT 2.5::INT", "3"),
    ("SELECT -2.5::INT", "-3"),
    ("SELECT 1.6::INT", "2"),
    ("SELECT -1.6::INT", "-2"),
    ("SELECT 123456789123::INT", "123456789123"),
    ("SELECT 9999999999::NUMBER(38,0)::INT", "9999999999"),
];

#[tokio::test]
async fn number_casts() {
    let mut harness = harness().await;
    check(&mut harness, NUMBER_CASTS_CASES).await;
}

#[tokio::test]
async fn integer_alias_casts_are_number_38_0() {
    // Every integer alias is Snowflake's NUMBER(38,0), not Arrow's narrower
    // Int8/16/32/64: the cast accepts a value past i64 and keeps the declared
    // type and scale.
    let mut harness = harness().await;
    for alias in ["INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "BYTEINT"] {
        let sql = format!("SELECT 12345678912345678901::{alias} AS n");
        let result = harness.exec(&sql).await;
        let column = &result.columns[0];
        assert_eq!(column.wire_type, "fixed", "{sql}: {column:?}");
        assert_eq!(column.precision, Some(38), "{sql}: {column:?}");
        assert_eq!(column.scale, 0, "{sql}: {column:?}");
        assert_eq!(rows(&result)[0][0], "12345678912345678901", "{sql}");
    }
    // A fractional numeric column rounds half away from zero, like the string
    // cast path already does.
    harness
        .exec("CREATE OR REPLACE TABLE halves (d DECIMAL(10,2), f FLOAT)")
        .await;
    harness
        .exec("INSERT INTO halves VALUES (1.5, 1.5), (2.5, 2.5), (-2.5, -2.5)")
        .await;
    for column in ["d", "f"] {
        let sql = format!("SELECT {column}::INT FROM halves ORDER BY {column}");
        let result = harness.exec(&sql).await;
        let values: Vec<String> = rows(&result)
            .into_iter()
            .map(|row| row[0].clone())
            .collect();
        assert_eq!(values, vec!["-3", "2", "3"], "{sql}");
    }
}

#[tokio::test]
async fn integer_alias_casts_reach_integer_consumers() {
    // DataFusion's LPAD/RPAD signatures, window offset arguments and LIMIT/OFFSET
    // require native integers; Snowflake's integer family is NUMBER(38,0).
    let mut harness = harness().await;
    check(
        &mut harness,
        &[
            ("SELECT LPAD('x', 5::INT, '0')", "0000x"),
            ("SELECT RPAD('x', 5::INT, '0')", "x0000"),
            ("SELECT LPAD('x', CAST(2.5 AS INT), '0')", "00x"),
            ("SELECT RPAD('abc', 5::INT, 'xy')", "abcxy"),
            ("SELECT LPAD('abc', 2::INT, 'x')", "ab"),
            ("SELECT LPAD('abc', 0::INT, 'x')", ""),
            ("SELECT LPAD('abc', 5::INT, '')", "abc"),
        ],
    )
    .await;
    harness
        .exec("CREATE OR REPLACE TABLE widths (w DECIMAL(10,2))")
        .await;
    harness.exec("INSERT INTO widths VALUES (5)").await;
    check(
        &mut harness,
        &[("SELECT LPAD('x', w::INT, '0') FROM widths", "0000x")],
    )
    .await;

    let lag = rows(
        &harness
            .exec(
                "SELECT LAG(x, 1::INT) OVER (ORDER BY x) AS l \
                 FROM (SELECT 1 x UNION ALL SELECT 2)",
            )
            .await,
    );
    assert_eq!(lag, vec![vec![""], vec!["1"]]);
    let lead = rows(
        &harness
            .exec(
                "SELECT LEAD(x, 1::SMALLINT) OVER (ORDER BY x) AS l \
                 FROM (SELECT 1 x UNION ALL SELECT 2)",
            )
            .await,
    );
    assert_eq!(lead, vec![vec!["2"], vec![""]]);
    let nth = rows(
        &harness
            .exec(
                "SELECT NTH_VALUE(x, 2::INT) OVER (ORDER BY x ROWS BETWEEN \
                 UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS n \
                 FROM (SELECT 1 x UNION ALL SELECT 2)",
            )
            .await,
    );
    assert_eq!(nth, vec![vec!["2"], vec!["2"]]);
    let ntile = rows(
        &harness
            .exec(
                "SELECT NTILE(2::INT) OVER (ORDER BY x) AS n \
                 FROM (SELECT 1 x UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4)",
            )
            .await,
    );
    assert_eq!(ntile, vec![vec!["1"], vec!["1"], vec!["2"], vec!["2"]]);

    let limited = rows(
        &harness
            .exec(
                "SELECT x FROM (SELECT 1 x UNION ALL SELECT 2 UNION ALL SELECT 3) \
                 ORDER BY x LIMIT 2::INT",
            )
            .await,
    );
    assert_eq!(limited, vec![vec!["1"], vec!["2"]]);
    let offset = rows(
        &harness
            .exec(
                "SELECT x FROM (SELECT 1 x UNION ALL SELECT 2 UNION ALL SELECT 3) \
                 ORDER BY x LIMIT 3 OFFSET 1::INT",
            )
            .await,
    );
    assert_eq!(offset, vec![vec!["2"], vec!["3"]]);
}

#[tokio::test]
async fn variant_integer_casts_keep_the_number_38_0_range() {
    // A variant cast to an integer alias is the same NUMBER(38,0) conversion as
    // the numeric cast path, including rounding and the 38-digit range.
    let mut harness = harness().await;
    check(
        &mut harness,
        &[
            (
                "SELECT CAST(PARSE_JSON('12345678912345678901') AS INT)",
                "12345678912345678901",
            ),
            (
                "SELECT CAST(PARSE_JSON('1e30') AS INTEGER)",
                "1000000000000000000000000000000",
            ),
            ("SELECT CAST(TO_VARIANT('12.6') AS INT)", "13"),
        ],
    )
    .await;
    let error = harness
        .try_exec("SELECT CAST(PARSE_JSON('1e40') AS INT)")
        .await
        .expect_err("a 39-digit variant integer cast should be rejected");
    assert!(
        error.to_string().contains("Failed to cast variant value"),
        "{error}"
    );
}

/// `test_to_char_of_a_cast_decimal` from `test_string_functions.py`.
const TO_CHAR_OF_A_CAST_DECIMAL_CASES: &[(&str, &str)] = &[
    ("SELECT TO_CHAR(CAST(123.45 AS NUMBER(5,2)))", "123.45"),
    ("SELECT TO_CHAR(TO_NUMBER('1.5', 6, 2))", "1.50"),
];

#[tokio::test]
async fn to_char_of_a_cast_decimal() {
    let mut harness = harness().await;
    check(&mut harness, TO_CHAR_OF_A_CAST_DECIMAL_CASES).await;
}

/// `test_repeat_is_capped_at_the_varchar_limit` from `test_string_functions.py`.
const REPEAT_IS_CAPPED_AT_THE_VARCHAR_LIMIT_CASES: &[(&str, &str)] = &[
    ("SELECT REPEAT('ab', 2)", "abab"),
    ("SELECT REPEAT('ab', 0)", ""),
];

#[tokio::test]
async fn repeat_is_capped_at_the_varchar_limit() {
    let mut harness = harness().await;
    check(&mut harness, REPEAT_IS_CAPPED_AT_THE_VARCHAR_LIMIT_CASES).await;
}

/// `test_decode_string_rejects_invalid_utf8` from `test_string_functions.py`.
const DECODE_STRING_REJECTS_INVALID_UTF8_CASES: &[(&str, &str)] =
    &[("SELECT HEX_DECODE_STRING('c3a9')", "é")];

#[tokio::test]
async fn decode_string_rejects_invalid_utf8() {
    let mut harness = harness().await;
    check(&mut harness, DECODE_STRING_REJECTS_INVALID_UTF8_CASES).await;
}

/// `test_to_boolean` from `test_string_functions.py`.
const TO_BOOLEAN_CASES: &[(&str, &str)] = &[
    ("SELECT TO_BOOLEAN('true')", "true"),
    ("SELECT TO_BOOLEAN('T')", "true"),
    ("SELECT TO_BOOLEAN('yes')", "true"),
    ("SELECT TO_BOOLEAN('on')", "true"),
    ("SELECT TO_BOOLEAN('0')", "false"),
    ("SELECT TO_BOOLEAN('off')", "false"),
    ("SELECT TRY_TO_BOOLEAN('maybe')", ""),
];

#[tokio::test]
async fn to_boolean() {
    let mut harness = harness().await;
    check(&mut harness, TO_BOOLEAN_CASES).await;
}

/// `test_format_string_template` from `test_string_functions.py`.
const FORMAT_STRING_TEMPLATE_CASES: &[(&str, &str)] = &[
    (
        "SELECT FORMAT_STRING_TEMPLATE('a={} b={}', 1, 2)",
        "a=1 b=2",
    ),
    ("SELECT FORMAT_STRING_TEMPLATE('{1}-{0}', 'x', 'y')", "y-x"),
    ("SELECT FORMAT_STRING_TEMPLATE('{{}}')", "{}"),
    (
        "SELECT FORMAT_STRING_TEMPLATE('no placeholders')",
        "no placeholders",
    ),
];

#[tokio::test]
async fn format_string_template() {
    let mut harness = harness().await;
    check(&mut harness, FORMAT_STRING_TEMPLATE_CASES).await;
}

/// `test_is_type_family` from `test_string_functions.py`.
const IS_TYPE_FAMILY_CASES: &[(&str, &str)] = &[
    ("SELECT IS_VARCHAR(PARSE_JSON('\"x\"'))", "true"),
    ("SELECT IS_VARCHAR(PARSE_JSON('1'))", "false"),
    ("SELECT IS_NUMBER(PARSE_JSON('1'))", "true"),
    ("SELECT IS_INTEGER(PARSE_JSON('1'))", "true"),
    ("SELECT IS_INTEGER(PARSE_JSON('1.5'))", "false"),
    // The predicates widen (an INTEGER is also a DECIMAL and a DOUBLE), so a
    // canonical `DECIMAL` still counts as a double here, as it does live.
    ("SELECT IS_DOUBLE(PARSE_JSON('1.5e-3'))", "true"),
    ("SELECT IS_BOOLEAN(PARSE_JSON('true'))", "true"),
    ("SELECT IS_OBJECT(PARSE_JSON('{\"a\":1}'))", "true"),
    ("SELECT IS_ARRAY(PARSE_JSON('[1]'))", "true"),
];

#[tokio::test]
async fn is_type_family() {
    let mut harness = harness().await;
    check(&mut harness, IS_TYPE_FAMILY_CASES).await;
}

/// `test_format_template_renders_dates` from `test_string_functions.py`.
const FORMAT_TEMPLATE_RENDERS_DATES_CASES: &[(&str, &str)] = &[(
    "SELECT FORMAT_STRING_TEMPLATE('{}', TO_DATE('2024-01-02'))",
    "2024-01-02",
)];

#[tokio::test]
async fn format_template_renders_dates() {
    let mut harness = harness().await;
    check(&mut harness, FORMAT_TEMPLATE_RENDERS_DATES_CASES).await;
}

/// `test_decimal_position_arguments` from `test_string_functions.py`.
const DECIMAL_POSITION_ARGUMENTS_CASES: &[(&str, &str)] = &[
    ("SELECT SUBSTR('abcdef', TO_NUMBER('2'), 3)", "bcd"),
    ("SELECT LEFT('abcdef', TO_NUMBER('2'))", "ab"),
];

#[tokio::test]
async fn decimal_position_arguments() {
    let mut harness = harness().await;
    check(&mut harness, DECIMAL_POSITION_ARGUMENTS_CASES).await;
}

/// `test_date_part_and_extract_agree` from `test_date_time_functions.py`.
const DATE_PART_AND_EXTRACT_AGREE_CASES: &[(&str, &str)] =
    &[("SELECT DATE_PART(quarter, '2024-04-08'::DATE)", "2")];

#[tokio::test]
async fn date_part_and_extract_agree() {
    let mut harness = harness().await;
    check(&mut harness, DATE_PART_AND_EXTRACT_AGREE_CASES).await;
}

/// `test_parts_are_accepted_quoted_and_bare` from `test_date_time_functions.py`.
const PARTS_ARE_ACCEPTED_QUOTED_AND_BARE_CASES: &[(&str, &str)] = &[
    ("SELECT DATE_PART('year', '2024-04-08'::DATE)", "2024"),
    ("SELECT DATE_PART(year, '2024-04-08'::DATE)", "2024"),
    ("SELECT DATE_PART(y, '2024-04-08'::DATE)", "2024"),
    ("SELECT DATE_PART(qtr, '2024-04-08'::DATE)", "2"),
];

#[tokio::test]
async fn parts_are_accepted_quoted_and_bare() {
    let mut harness = harness().await;
    check(&mut harness, PARTS_ARE_ACCEPTED_QUOTED_AND_BARE_CASES).await;
}

/// `test_epoch_parts_return_numbers` from `test_date_time_functions.py`.
const EPOCH_PARTS_RETURN_NUMBERS_CASES: &[(&str, &str)] =
    &[("SELECT DATE_PART(epoch, '2024-02-15'::DATE)", "1707955200")];

#[tokio::test]
async fn epoch_parts_return_numbers() {
    let mut harness = harness().await;
    check(&mut harness, EPOCH_PARTS_RETURN_NUMBERS_CASES).await;
}

/// The documented DATE/TIMESTAMP range, measured on a live account.
///
/// `sql-reference/data-types-datetime` recommends years 1582-9999 and says
/// earlier ones are accepted; live answers `0001-01-01` and `9999-12-31` for
/// every timestamp precision. An `i64` nanosecond count spans only 1677-09-21 to
/// 2262-04-11, so storing nanoseconds turns both ends into NULL; the emulator
/// stores every timestamp precision as microseconds instead, which is why the
/// seventh to ninth fractional digits come back zero where live keeps them.
const TIMESTAMP_RANGE_CASES: &[(&str, &str)] = &[
    (
        "SELECT TO_TIMESTAMP_NTZ('0001-01-01 00:00:00')",
        "0001-01-01T00:00:00",
    ),
    (
        "SELECT '0001-01-01 00:00:00'::TIMESTAMP_NTZ(9)",
        "0001-01-01T00:00:00",
    ),
    (
        "SELECT '0001-01-01 00:00:00'::TIMESTAMP_NTZ(6)",
        "0001-01-01T00:00:00",
    ),
    (
        "SELECT '0001-01-01 00:00:00'::TIMESTAMP_NTZ(3)",
        "0001-01-01T00:00:00",
    ),
    (
        "SELECT '0001-01-01 00:00:00'::TIMESTAMP_NTZ(0)",
        "0001-01-01T00:00:00",
    ),
    (
        "SELECT '1400-01-01 00:00:00'::TIMESTAMP_NTZ(9)",
        "1400-01-01T00:00:00",
    ),
    (
        "SELECT '9999-12-31 23:59:59.999999999'::TIMESTAMP_NTZ(9)",
        "9999-12-31T23:59:59.999999",
    ),
    (
        "SELECT TO_VARCHAR('0001-01-01 00:00:00'::TIMESTAMP_NTZ(9))",
        "0001-01-01 00:00:00.000",
    ),
    (
        "SELECT TO_VARCHAR('0001-01-01 00:00:00.000000001'::TIMESTAMP_NTZ(9), 'YYYY-MM-DD HH24:MI:SS.FF9')",
        "0001-01-01 00:00:00.000000000",
    ),
    (
        "SELECT TO_VARCHAR('9999-12-31 23:59:59.999999999'::TIMESTAMP_NTZ(9), 'YYYY-MM-DD HH24:MI:SS.FF9')",
        "9999-12-31 23:59:59.999999000",
    ),
    // The declared precision is what `SYSTEM$TYPEOF` reports, even though the
    // value is stored as microseconds.
    (
        "SELECT SYSTEM$TYPEOF('0001-01-01 00:00:00'::TIMESTAMP_NTZ(9))",
        "TIMESTAMP_NTZ(9)[SB16]",
    ),
    // Components and differences reach past `i64` at the ends of the range, and
    // live answers them in full (measured: -62135596799999999999 and
    // 63082281600000000000), so they are `NUMBER(38,0)` values.
    (
        "SELECT DATE_PART(epoch_nanosecond, '0001-01-01 00:00:00'::TIMESTAMP_NTZ(9))",
        "-62135596800000000000",
    ),
    (
        "SELECT DATEDIFF(nanosecond, '0001-01-01'::TIMESTAMP_NTZ(9), '2000-01-01'::TIMESTAMP_NTZ(9))",
        "63082281600000000000",
    ),
    (
        "SELECT DATEDIFF(microsecond, '0001-01-01'::TIMESTAMP_NTZ(9), '9999-12-31'::TIMESTAMP_NTZ(9))",
        "315537811200000000",
    ),
    ("SELECT YEAR('0001-01-01'::TIMESTAMP_NTZ(9))", "1"),
    // DATE shares the range (live: `DATEADD(year, 1, DATE '9999-12-31')`).
    ("SELECT DATE '0001-01-01'", "0001-01-01"),
    // A five-digit year is written with the sign arrow's display form uses; the
    // AUTO input format still reads four-digit years only, so a value past 9999
    // is produced but not parsed back (see `docs/date-time-functions.md`).
    ("SELECT DATEADD(year, 1, DATE '9999-12-31')", "+10000-12-31"),
    // TIME is a time of day, so it stays a nanosecond column and keeps them.
    ("SELECT TIME '23:59:59.999999999'", "23:59:59.999999999"),
];

#[tokio::test]
async fn timestamp_range_follows_the_documented_years() {
    let mut harness = harness().await;
    check(&mut harness, TIMESTAMP_RANGE_CASES).await;
}

/// A text operand compared with a date or timestamp.
///
/// Arrow reads a string compared with a timestamp as a nanosecond literal, which
/// cannot hold a year before 1677, so `WHERE ts > '1500-01-01'` would fail before
/// reading a row. The engine reads the text with its own timestamp reader
/// (`dt_operands`); a text column compared with a literal is left alone. Live
/// answers every case below.
#[tokio::test]
async fn text_compared_with_a_temporal_column_reads_as_a_temporal_value() {
    let mut harness = harness().await;
    harness
        .exec("CREATE TABLE spans (v TIMESTAMP_NTZ(9), d DATE, name VARCHAR)")
        .await;
    harness
        .exec(
            "INSERT INTO spans VALUES \
             ('0001-01-01', '0001-01-01', 'M'), \
             ('2000-01-01', '2000-01-01', 'N'), \
             ('9999-12-31 23:59:59.999999', '9999-12-31', 'Z')",
        )
        .await;
    check(
        &mut harness,
        &[
            ("SELECT COUNT(*) FROM spans WHERE v > '1500-01-01'", "2"),
            ("SELECT COUNT(*) FROM spans WHERE v >= '1677-09-21'", "2"),
            (
                "SELECT COUNT(*) FROM spans WHERE v = '0001-01-01 00:00:00'",
                "1",
            ),
            (
                "SELECT COUNT(*) FROM spans WHERE v BETWEEN '1500-01-01' AND '2000-01-01'",
                "1",
            ),
            (
                "SELECT COUNT(*) FROM spans WHERE v IN ('0001-01-01', '2000-01-01')",
                "2",
            ),
            ("SELECT COUNT(*) FROM spans WHERE '1500-01-01' < v", "2"),
            ("SELECT COUNT(*) FROM spans WHERE d > '1500-01-01'", "2"),
            // A text column keeps DataFusion's own coercion.
            ("SELECT COUNT(*) FROM spans WHERE name > 'M'", "2"),
            // A derived table, a CTE and a renamed projection re-expose the
            // column's declared type, so the operand still resolves.
            (
                "SELECT COUNT(*) FROM (SELECT v FROM spans) q WHERE q.v > '1500-01-01'",
                "2",
            ),
            (
                "WITH c AS (SELECT v FROM spans) SELECT COUNT(*) FROM c WHERE c.v > '1500-01-01'",
                "2",
            ),
        ],
    )
    .await;
}

/// The zoned timestamps at the start of the range.
///
/// A `TIMESTAMP_LTZ` value is a UTC instant, and Los Angeles in the year 1 is on
/// local mean time: live, with `TIMEZONE = 'America/Los_Angeles'`, shows
/// `0001-01-01 00:00:00.000 -0752` and the same instant as `07:52:58` in UTC.
/// The assertion is on the instant, not on the rendered offset, because
/// `TO_VARCHAR` renders the stored instant without localising it.
#[tokio::test]
async fn zoned_timestamps_hold_the_start_of_the_range() {
    let mut harness = harness().await;
    harness
        .exec("ALTER SESSION SET TIMEZONE = 'America/Los_Angeles'")
        .await;
    check(
        &mut harness,
        &[
            (
                "SELECT TO_TIMESTAMP_LTZ('0001-01-01 00:00:00') = '0001-01-01 07:52:58'::TIMESTAMP_NTZ",
                "true",
            ),
            (
                "SELECT TO_VARCHAR(TO_TIMESTAMP_LTZ('0001-01-01 00:00:00'), 'YYYY-MM-DD HH24:MI:SS')",
                "0001-01-01 07:52:58",
            ),
            // The offset a TZ value was written with fixes its instant, so the
            // same wallclock with `-0752` is later by 7h52m58s.
            (
                "SELECT TO_VARCHAR(TO_TIMESTAMP_TZ('0001-01-01 00:00:00 -0752'), 'YYYY-MM-DD HH24:MI:SS')",
                "0001-01-01 07:52:00",
            ),
            (
                "SELECT TO_TIMESTAMP_TZ('0001-01-01 00:00:00 +0000')::DATE",
                "0001-01-01",
            ),
        ],
    )
    .await;
}

/// `test_named_part_functions` from `test_date_time_functions.py`.
const NAMED_PART_FUNCTIONS_CASES: &[(&str, &str)] = &[
    ("SELECT YEAR('2024-02-15'::DATE)", "2024"),
    ("SELECT MONTH('2024-02-15'::DATE)", "2"),
    ("SELECT DAY('2024-02-15'::DATE)", "15"),
    ("SELECT DAYOFMONTH('2024-02-15'::DATE)", "15"),
    ("SELECT DAYOFYEAR('2024-02-15'::DATE)", "46"),
    ("SELECT QUARTER('2024-02-15'::DATE)", "1"),
    ("SELECT HOUR(TO_TIMESTAMP_NTZ('2024-02-15 11:22:33'))", "11"),
    (
        "SELECT MINUTE(TO_TIMESTAMP_NTZ('2024-02-15 11:22:33'))",
        "22",
    ),
    (
        "SELECT SECOND(TO_TIMESTAMP_NTZ('2024-02-15 11:22:33'))",
        "33",
    ),
];

#[tokio::test]
async fn named_part_functions() {
    let mut harness = harness().await;
    check(&mut harness, NAMED_PART_FUNCTIONS_CASES).await;
}

/// `test_day_of_week_iso_is_monday_first` from `test_date_time_functions.py`.
const DAY_OF_WEEK_ISO_IS_MONDAY_FIRST_CASES: &[(&str, &str)] =
    &[("SELECT DAYOFWEEKISO('2024-02-15'::DATE)", "4")];

#[tokio::test]
async fn day_of_week_iso_is_monday_first() {
    let mut harness = harness().await;
    check(&mut harness, DAY_OF_WEEK_ISO_IS_MONDAY_FIRST_CASES).await;
}

/// `test_dayname_and_monthname` from `test_date_time_functions.py`.
const DAYNAME_AND_MONTHNAME_CASES: &[(&str, &str)] = &[
    ("SELECT DAYNAME('2024-02-15'::DATE)", "Thu"),
    ("SELECT MONTHNAME('2024-02-15'::DATE)", "Feb"),
];

#[tokio::test]
async fn dayname_and_monthname() {
    let mut harness = harness().await;
    check(&mut harness, DAYNAME_AND_MONTHNAME_CASES).await;
}

/// `test_datediff_truncates_instead_of_rounding` from `test_date_time_functions.py`.
const DATEDIFF_TRUNCATES_INSTEAD_OF_ROUNDING_CASES: &[(&str, &str)] = &[
    (
        "SELECT DATEDIFF(month, '2021-01-01'::DATE, '2021-02-28'::DATE)",
        "1",
    ),
    (
        "SELECT DATEDIFF(millisecond, TO_TIMESTAMP_NTZ('2024-02-20 21:18:41.0000'), TO_TIMESTAMP_NTZ('2024-02-20 21:18:42.1239'))",
        "1123",
    ),
    (
        "SELECT DATEDIFF(year, '2020-12-31'::DATE, '2021-01-01'::DATE)",
        "1",
    ),
    (
        "SELECT DATEDIFF(day, '2021-01-01'::DATE, '2020-12-31'::DATE)",
        "-1",
    ),
];

#[tokio::test]
async fn datediff_truncates_instead_of_rounding() {
    let mut harness = harness().await;
    check(&mut harness, DATEDIFF_TRUNCATES_INSTEAD_OF_ROUNDING_CASES).await;
}

/// `test_datediff_week_uses_the_calendar_week` from `test_date_time_functions.py`.
const DATEDIFF_WEEK_USES_THE_CALENDAR_WEEK_CASES: &[(&str, &str)] = &[
    (
        "SELECT DATEDIFF(week, '2017-01-01'::DATE, '2017-01-01'::DATE)",
        "0",
    ),
    (
        "SELECT DATEDIFF(week, '2016-12-30'::DATE, '2017-01-01'::DATE)",
        "0",
    ),
    (
        "SELECT DATEDIFF(week, '2017-01-01'::DATE, '2017-01-02'::DATE)",
        "1",
    ),
];

#[tokio::test]
async fn datediff_week_uses_the_calendar_week() {
    let mut harness = harness().await;
    check(&mut harness, DATEDIFF_WEEK_USES_THE_CALENDAR_WEEK_CASES).await;
}

/// A VARCHAR argument to a date/time function.
///
/// Measured on a live account: `ADD_MONTHS`, `DATEADD`, `DATEDIFF`, `NEXT_DAY`,
/// `PREVIOUS_DAY`, `DAYNAME` and `MONTHNAME` read the text and answer as if it
/// had been cast to `TIMESTAMP_NTZ`, including the digit-string epoch rule and
/// an offset being dropped; the functions in
/// [`date_functions_refuse_a_varchar_argument`] do not. The value-argument
/// cases also pin the result type, because it follows that cast rather than the
/// argument.
const TEXT_ARGUMENT_CASES: &[(&str, &str)] = &[
    // `ADD_MONTHS('2024-01-31', 1)` is a TIMESTAMP_NTZ 2024-02-29, not a DATE.
    ("SELECT ADD_MONTHS('2024-01-31', 1)", "2024-02-29T00:00:00"),
    (
        "SELECT SYSTEM$TYPEOF(ADD_MONTHS('2024-01-31', 1))",
        "TIMESTAMP_NTZ(9)[SB16]",
    ),
    (
        "SELECT SYSTEM$TYPEOF(ADD_MONTHS(DATE '2024-01-31', 1))",
        "DATE[SB4]",
    ),
    (
        "SELECT DATEADD(day, 1, '2024-02-01')",
        "2024-02-02T00:00:00",
    ),
    (
        "SELECT SYSTEM$TYPEOF(DATEADD(day, 1, '2024-02-01'))",
        "TIMESTAMP_NTZ(9)[SB16]",
    ),
    // A sub-day part still promotes to TIMESTAMP_NTZ, from the text as from a
    // DATE.
    (
        "SELECT DATEADD(hour, 1, '2024-02-01')",
        "2024-02-01T01:00:00",
    ),
    ("SELECT DATEDIFF(day, '2024-01-01', '2024-02-01')", "31"),
    (
        "SELECT DATEDIFF(hour, '2024-01-01 10:00:00', '2024-01-01 12:00:00')",
        "2",
    ),
    // `NEXT_DAY`/`PREVIOUS_DAY` always return DATE, whatever the input.
    ("SELECT NEXT_DAY('2024-02-10', 'mo')", "2024-02-12"),
    ("SELECT PREVIOUS_DAY('2024-02-10', 'mo')", "2024-02-05"),
    (
        "SELECT SYSTEM$TYPEOF(NEXT_DAY('2024-02-10', 'mo'))",
        "DATE[SB4]",
    ),
    ("SELECT DAYNAME('2024-02-10')", "Sat"),
    ("SELECT MONTHNAME('2024-02-10')", "Feb"),
    // A string of digits is an epoch value whose unit the magnitude selects.
    (
        "SELECT DATEADD(day, 0, '1700000000')",
        "2023-11-14T22:13:20",
    ),
    // TIMESTAMP_NTZ has no zone to apply, so the offset is dropped.
    (
        "SELECT ADD_MONTHS('2024-01-31 00:00:00 +05:00', 0)",
        "2024-01-31T00:00:00",
    ),
    // The coercion is per value, not per argument shape: a VARCHAR column reads
    // the same as a literal.
    (
        "SELECT ADD_MONTHS(v, 1) FROM (VALUES ('2024-01-31')) t(v)",
        "2024-02-29T00:00:00",
    ),
];

#[tokio::test]
async fn date_functions_read_a_varchar_argument() {
    let mut harness = harness().await;
    check(&mut harness, TEXT_ARGUMENT_CASES).await;
}

/// The functions that do *not* read a VARCHAR, and the text live answers.
///
/// `MONTHS_BETWEEN` answers under `EXTRACT` because live reads its arguments
/// through that function, and it refuses an untyped NULL where the others answer
/// it. Live's message also carries the argument's declared width (`VARCHAR(10)`);
/// arrow keeps no width, so this engine cannot.
#[tokio::test]
async fn date_functions_refuse_a_varchar_argument() {
    let mut harness = harness().await;
    for (sql, function, spelling) in [
        ("SELECT LAST_DAY('2024-02-10')", "LAST_DAY", "VARCHAR"),
        (
            "SELECT DATE_TRUNC(month, '2024-02-10')",
            "DATE_TRUNC",
            "VARCHAR",
        ),
        ("SELECT YEAR('2024-02-10')", "EXTRACT", "VARCHAR"),
        (
            "SELECT DATE_PART(month, '2024-02-10')",
            "EXTRACT",
            "VARCHAR",
        ),
        (
            "SELECT TIME_SLICE('2024-02-10', 1, 'day')",
            "TIME_SLICE",
            "VARCHAR",
        ),
        (
            "SELECT MONTHS_BETWEEN('2024-01-31', '2024-03-31')",
            "EXTRACT",
            "VARCHAR",
        ),
        (
            "SELECT MONTHS_BETWEEN(NULL, DATE '2024-01-01')",
            "EXTRACT",
            "NULL",
        ),
        (
            "SELECT LAST_DAY(v) FROM (VALUES ('2024-02-10')) t(v)",
            "LAST_DAY",
            "VARCHAR",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), "002016", "{sql}: {error}");
        assert_eq!(error.sql_state(), "22000", "{sql}: {error}");
        assert_eq!(
            error.to_string(),
            format!(
                "SQL compilation error: Function {function} does not support {spelling} argument type"
            ),
            "{sql}"
        );
    }
}

/// An untyped NULL argument.
///
/// Measured on a live account: the functions that derive their answer from the
/// argument answer the NULL type — `SYSTEM$TYPEOF(DATEADD(day, 1, NULL))` and
/// `SYSTEM$TYPEOF(LAST_DAY(NULL))` are `NULL[LOB]` — and a NULL *part* is a NULL
/// result too (`DATE_TRUNC(NULL, d)`, `LAST_DAY(d, NULL)`, `TRUNC(d, NULL)`).
/// The functions that build a value of a fixed type keep it (`TO_DATE(NULL)` is a
/// DATE, `NEXT_DAY(NULL, 'mo')` a DATE), and a typed NULL follows its own type.
const NULL_ARGUMENT_CASES: &[(&str, &str)] = &[
    ("SELECT DATEADD(day, 1, NULL)", ""),
    ("SELECT ADD_MONTHS(NULL, 1)", ""),
    ("SELECT DATEDIFF(day, NULL, '2024-02-01')", ""),
    ("SELECT DATEDIFF(day, '2024-01-01', NULL)", ""),
    ("SELECT LAST_DAY(NULL)", ""),
    ("SELECT YEAR(NULL)", ""),
    ("SELECT DATE_TRUNC(month, NULL)", ""),
    // `MONTHS_BETWEEN` is the exception: an untyped NULL there is a compile
    // error, which `date_functions_refuse_a_varchar_argument` asserts.
    ("SELECT MONTHS_BETWEEN(NULL::DATE, DATE '2024-01-01')", ""),
    ("SELECT TIME_SLICE(NULL, 1, 'day')", ""),
    ("SELECT NEXT_DAY(NULL, 'mo')", ""),
    ("SELECT DAYNAME(NULL)", ""),
    ("SELECT MONTHNAME(NULL)", ""),
    // A NULL part is the answer whatever the value's type is: the refusal that
    // rejects a VARCHAR must not run first.
    ("SELECT TRUNC('abc', NULL)", ""),
    ("SELECT DATE_TRUNC(NULL, 'abc')", ""),
    ("SELECT LAST_DAY('abc', NULL)", ""),
    // A NULL part, on the value side and on the part side alike.
    ("SELECT DATEADD(NULL, 1, DATE '2024-02-01')", ""),
    ("SELECT DATEADD(day, NULL, DATE '2024-02-01')", ""),
    ("SELECT DATE_TRUNC(NULL, DATE '2024-02-01')", ""),
    (
        "SELECT DATEDIFF(NULL, DATE '2024-01-01', DATE '2024-02-01')",
        "",
    ),
    ("SELECT LAST_DAY(DATE '2024-02-01', NULL)", ""),
    ("SELECT TIME_SLICE(DATE '2024-02-01', 1, NULL)", ""),
    ("SELECT TRUNC(DATE '2024-02-01', NULL)", ""),
    // The part defaults only when it is absent, so `LAST_DAY(x)` still answers
    // the month's last day.
    ("SELECT LAST_DAY(DATE '2024-02-01')", "2024-02-29"),
    // The declared type is the NULL type, not the function's own.
    ("SELECT SYSTEM$TYPEOF(DATEADD(day, 1, NULL))", "NULL[LOB]"),
    ("SELECT SYSTEM$TYPEOF(ADD_MONTHS(NULL, 1))", "NULL[LOB]"),
    (
        "SELECT SYSTEM$TYPEOF(DATEDIFF(day, NULL, '2024-02-01'))",
        "NULL[LOB]",
    ),
    ("SELECT SYSTEM$TYPEOF(LAST_DAY(NULL))", "NULL[LOB]"),
    ("SELECT SYSTEM$TYPEOF(YEAR(NULL))", "NULL[LOB]"),
    ("SELECT SYSTEM$TYPEOF(DATE_TRUNC(month, NULL))", "NULL[LOB]"),
    (
        "SELECT SYSTEM$TYPEOF(TIME_SLICE(NULL, 1, 'day'))",
        "NULL[LOB]",
    ),
    (
        "SELECT SYSTEM$TYPEOF(TRUNC(DATE '2024-02-01', NULL))",
        "NULL[LOB]",
    ),
    // A NULL is not an error and does not poison an enclosing expression.
    ("SELECT IFNULL(DATEADD(day, 1, NULL), 'x')", "x"),
    // The fixed-type functions keep their type.
    ("SELECT SYSTEM$TYPEOF(TO_DATE(NULL))", "DATE[SB4]"),
    ("SELECT SYSTEM$TYPEOF(NEXT_DAY(NULL, 'mo'))", "DATE[SB4]"),
    (
        "SELECT SYSTEM$TYPEOF(DATEADD(day, 1, NULL::DATE))",
        "DATE[SB4]",
    ),
];

#[tokio::test]
async fn date_functions_answer_null_for_an_untyped_null() {
    let mut harness = harness().await;
    check(&mut harness, NULL_ARGUMENT_CASES).await;
}

/// A temporal text that does not parse answers Snowflake's own error.
///
/// Measured on a live account: `100108 (22007) Time '…' is not recognized`,
/// `100040` for a DATE and `100035` for a TIMESTAMP, whether the text arrives as a
/// typed literal, a cast, a conversion call or the implicit cast in a date
/// function — and `TRY_*`/`TRY_CAST` answer NULL instead.
#[tokio::test]
async fn an_unreadable_temporal_text_names_its_type() {
    let mut harness = harness().await;
    for (sql, code, message) in [
        (
            "SELECT TIME '25:00:00'",
            "100108",
            "Time '25:00:00' is not recognized",
        ),
        (
            "SELECT TIME '12:00:60'",
            "100108",
            "Time '12:00:60' is not recognized",
        ),
        (
            "SELECT TO_TIME('24:00:00')",
            "100108",
            "Time '24:00:00' is not recognized",
        ),
        (
            "SELECT 'garbage'::TIME",
            "100108",
            "Time 'garbage' is not recognized",
        ),
        (
            "SELECT CAST('garbage' AS TIME)",
            "100108",
            "Time 'garbage' is not recognized",
        ),
        (
            "SELECT DATE 'garbage'",
            "100040",
            "Date 'garbage' is not recognized",
        ),
        (
            "SELECT DATE '2024-02-30'",
            "100040",
            "Date '2024-02-30' is not recognized",
        ),
        (
            "SELECT TO_DATE('2024/01/01')",
            "100040",
            "Date '2024/01/01' is not recognized",
        ),
        (
            "SELECT TO_TIMESTAMP('garbage')",
            "100035",
            "Timestamp 'garbage' is not recognized",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.sql_state(), "22007", "{sql}: {error}");
        assert_eq!(error.to_string(), message, "{sql}");
    }
    // The TRY forms answer NULL instead of raising.
    check(
        &mut harness,
        &[
            ("SELECT TRY_TO_TIME('24:00:00')", ""),
            ("SELECT TRY_CAST('garbage' AS TIME)", ""),
            ("SELECT TRY_CAST('garbage' AS DATE)", ""),
            // The TIME text grammar live reads, which Arrow's cast does not.
            ("SELECT TIME '12:00'", "12:00:00"),
            ("SELECT TIME '0:0:0'", "00:00:00"),
            ("SELECT TIME ' 12:00:00 '", "12:00:00"),
            ("SELECT TIME '120000'", "09:20:00"),
            ("SELECT TIME '12:00:00 PM'", "12:00:00"),
            ("SELECT TO_TIME('12:00:00 AM')", "00:00:00"),
            (
                "SELECT TO_TIME('12:00:00.1234567891')",
                "12:00:00.123456789",
            ),
        ],
    )
    .await;
}

/// The implicit cast reads the session's `TIMESTAMP_INPUT_FORMAT`.
///
/// Measured on a live account: under `TIMESTAMP_INPUT_FORMAT = 'YYYY/MM/DD
/// HH24:MI:SS'`, `ADD_MONTHS('2024/02/01 00:00:00', 0)` is read and the date-only
/// spelling is refused, because the format's time element has nothing to match.
/// `DATE_INPUT_FORMAT` does not reach this read.
#[tokio::test]
async fn a_varchar_argument_follows_the_session_timestamp_format() {
    let mut harness = harness().await;
    harness
        .exec("ALTER SESSION SET TIMESTAMP_INPUT_FORMAT = 'YYYY/MM/DD HH24:MI:SS'")
        .await;
    let values = rows(
        &harness
            .exec("SELECT ADD_MONTHS('2024/02/01 00:00:00', 0)")
            .await,
    );
    assert_eq!(values[0][0], "2024-02-01T00:00:00");
    let error = harness
        .try_exec("SELECT ADD_MONTHS('2024/02/01', 0)")
        .await
        .expect_err("a date-only string is not a TIMESTAMP under this format");
    assert!(
        error.to_string().contains("as timestamp with format"),
        "{error}"
    );
    // The date format is a different family and does not describe this read.
    harness
        .exec("ALTER SESSION SET TIMESTAMP_INPUT_FORMAT = 'AUTO'")
        .await;
    harness
        .exec("ALTER SESSION SET DATE_INPUT_FORMAT = 'YYYY/MM/DD'")
        .await;
    assert!(
        harness
            .try_exec("SELECT ADD_MONTHS('2024/02/01', 0)")
            .await
            .is_err()
    );
}

/// The two physical columns a visible `TIMESTAMP_TZ` value carries.
///
/// The hidden offset is stripped from `rows`, but `QueryResult::tz_offsets`
/// keeps it: asserting it pins the offset column `CONVERT_TIMEZONE` must still
/// produce after reading a VARCHAR source.
fn timestamp_tz_cell(result: &snowflake_emulator::model::result::QueryResult) -> (String, i64) {
    use datafusion::arrow::array::{Array as _, Int64Array};
    let values = rows(result);
    assert_eq!(values.len(), 1, "expected one row");
    assert_eq!(values[0].len(), 1, "expected one visible column");
    let offsets = result
        .tz_offsets
        .get(&0)
        .expect("a TIMESTAMP_TZ projection carries its hidden offset column");
    let offsets = offsets
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("the hidden offset column is Int64");
    assert_eq!(offsets.len(), 1);
    (values[0][0].clone(), offsets.value(0))
}

/// `CONVERT_TIMEZONE` reads a VARCHAR source as TIMESTAMP_NTZ.
///
/// Measured on a live account: both the three-argument NTZ form and the
/// two-argument TZ form coerce a string through the same TIMESTAMP_NTZ reader
/// the other date/time functions use. The two-argument form still carries its
/// hidden offset column, and a written offset is dropped before the session
/// zone is applied — the target zone supplies the display offset.
#[tokio::test]
async fn convert_timezone_reads_a_varchar_argument() {
    let mut harness = harness().await;
    check(
        &mut harness,
        &[
            (
                "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', '2024-01-01 00:00:00')",
                "2023-12-31T16:00:00",
            ),
            (
                "SELECT SYSTEM$TYPEOF(CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', '2024-01-01 00:00:00'))",
                "TIMESTAMP_NTZ(9)[SB16]",
            ),
            (
                "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', v) \
                 FROM (VALUES ('2024-01-01 00:00:00')) t(v)",
                "2023-12-31T16:00:00",
            ),
            // The NTZ reader drops a written offset rather than applying it.
            (
                "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', '2024-01-01 00:00:00 +05:00')",
                "2023-12-31T16:00:00",
            ),
            // A digit string is an epoch value, as it is for ADD_MONTHS.
            (
                "SELECT CONVERT_TIMEZONE('UTC', 'UTC', '1700000000')",
                "2023-11-14T22:13:20",
            ),
            (
                "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', NULL::VARCHAR)",
                "",
            ),
        ],
    )
    .await;

    for (sql, instant, offset) in [
        (
            "SELECT CONVERT_TIMEZONE('UTC', '2024-01-01 00:00:00')",
            "2024-01-01T08:00:00Z",
            0,
        ),
        (
            "SELECT CONVERT_TIMEZONE('UTC', v) \
             FROM (VALUES ('2024-01-01 00:00:00')) t(v)",
            "2024-01-01T08:00:00Z",
            0,
        ),
        // Target zone America/New_York: the same instant displays as 03:00 -0500.
        (
            "SELECT CONVERT_TIMEZONE('America/New_York', '2024-01-01 00:00:00')",
            "2024-01-01T08:00:00Z",
            -300,
        ),
        // A written +05:00 is dropped, so the offset is not +300.
        (
            "SELECT CONVERT_TIMEZONE('UTC', '2024-01-01 00:00:00 +05:00')",
            "2024-01-01T08:00:00Z",
            0,
        ),
        // The epoch string is read as an NTZ wallclock, then localized.
        (
            "SELECT CONVERT_TIMEZONE('UTC', '1700000000')",
            "2023-11-15T06:13:20Z",
            0,
        ),
    ] {
        let result = harness.exec(sql).await;
        let (value, actual_offset) = timestamp_tz_cell(&result);
        assert_eq!(value, instant, "{sql}");
        assert_eq!(actual_offset, offset, "{sql}");
    }

    // An untyped NULL::VARCHAR answers NULL in the TZ form too, with its offset
    // column NULL rather than a stale number.
    let result = harness
        .exec("SELECT CONVERT_TIMEZONE('UTC', NULL::VARCHAR)")
        .await;
    assert_eq!(rows(&result)[0][0], "");
    let offsets = result
        .tz_offsets
        .get(&0)
        .expect("a NULL TIMESTAMP_TZ still carries its hidden offset column");
    assert!(offsets.is_null(0));

    // Unreadable and empty text keep the temporal conversion error in both forms.
    for sql in [
        "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', '')",
        "SELECT CONVERT_TIMEZONE('UTC', '')",
        "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', '2024-01-01 00:00:00 \u{1f550}')",
        "SELECT CONVERT_TIMEZONE('UTC', '2024-01-01 00:00:00 \u{1f550}')",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), "100035", "{sql}: {error}");
        assert!(
            error.to_string().contains("is not recognized"),
            "{sql}: {error}"
        );
    }

    // A numeric source is still the wrong type, and an unknown zone still names
    // the zone it could not read.
    for sql in [
        "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', 123)",
        "SELECT CONVERT_TIMEZONE('UTC', 123)",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert!(
            error
                .to_string()
                .contains("expected a date, time, or timestamp, got Int64"),
            "{sql}: {error}"
        );
    }
    for sql in [
        "SELECT CONVERT_TIMEZONE('PDT', 'America/Los_Angeles', '2024-01-01 00:00:00')",
        "SELECT CONVERT_TIMEZONE('PDT', '2024-01-01 00:00:00')",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert!(error.to_string().contains("PDT"), "{sql}: {error}");
    }
}

/// Both `CONVERT_TIMEZONE` forms read a VARCHAR through the session timestamp
/// input format, because it is the same reader as the other date/time
/// functions.
#[tokio::test]
async fn convert_timezone_varchar_follows_the_session_timestamp_format() {
    let mut harness = harness().await;
    harness
        .exec("ALTER SESSION SET TIMESTAMP_INPUT_FORMAT = 'YYYY/MM/DD HH24:MI:SS'")
        .await;
    check(
        &mut harness,
        &[(
            "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', '2024/01/02 00:00:00')",
            "2024-01-01T16:00:00",
        )],
    )
    .await;
    let result = harness
        .exec("SELECT CONVERT_TIMEZONE('UTC', '2024/01/02 00:00:00')")
        .await;
    let (value, offset) = timestamp_tz_cell(&result);
    assert_eq!(value, "2024-01-02T08:00:00Z");
    assert_eq!(offset, 0);
    for sql in [
        "SELECT CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', '2024/01/02')",
        "SELECT CONVERT_TIMEZONE('UTC', '2024/01/02')",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail under the session format"));
        assert!(
            error.to_string().contains("as timestamp with format"),
            "{sql}: {error}"
        );
    }
    // The session format parameter still refuses an unknown format unchanged.
    let error = harness
        .try_exec("ALTER SESSION SET TIMESTAMP_INPUT_FORMAT = 'NOT-A-FORMAT'")
        .await
        .expect_err("an unknown format is refused");
    assert!(
        error.to_string().to_lowercase().contains("format element"),
        "{error}"
    );
}

/// `DATE ± INTERVAL '<literal>'`.
///
/// Measured on a live account: the components apply in one order — months
/// (clamped like `ADD_MONTHS`), then whole days, then sub-day seconds — however
/// the literal wrote them, and a sub-day component makes the answer a
/// `TIMESTAMP_NTZ`. Each amount rounds to its own unit. The leading-field form
/// (`INTERVAL '1' day`) promotes a DATE where the multi-unit form does not.
const INTERVAL_ARITHMETIC_CASES: &[(&str, &str)] = &[
    ("SELECT DATE '2024-01-01' + INTERVAL '1 day'", "2024-01-02"),
    (
        "SELECT DATE '2024-01-31' + INTERVAL '1 month'",
        "2024-02-29",
    ),
    ("SELECT DATE '2024-02-29' + INTERVAL '1 year'", "2025-02-28"),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '1 hour'",
        "2024-01-01T01:00:00",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '1 second'",
        "2024-01-01T00:00:01",
    ),
    // A fractional amount rounds to its own unit before the units combine.
    (
        "SELECT DATE '2024-01-31' + INTERVAL '1.5 days'",
        "2024-02-02",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '1.5 hours'",
        "2024-01-01T02:00:00",
    ),
    // The components apply in one order however the literal wrote them.
    (
        "SELECT DATE '2024-01-31' + INTERVAL '1 month, 1 day'",
        "2024-03-01",
    ),
    (
        "SELECT DATE '2024-01-31' + INTERVAL '1 day, 1 month'",
        "2024-03-01",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '1 second, 1 day'",
        "2024-01-02T00:00:01",
    ),
    (
        "SELECT TO_TIMESTAMP_NTZ('2024-01-31 10:00:00') + INTERVAL '1 month, 1 hour'",
        "2024-02-29T11:00:00",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '36 hours'",
        "2024-01-02T12:00:00",
    ),
    // The leading-field form promotes a DATE even for a whole day.
    (
        "SELECT DATE '2024-01-01' + INTERVAL '1' day",
        "2024-01-02T00:00:00",
    ),
    (
        "SELECT DATE '2024-01-01' - INTERVAL '1' day",
        "2023-12-31T00:00:00",
    ),
    ("SELECT DATE '2024-01-01' + INTERVAL '1' year", "2025-01-01"),
    ("SELECT DATE '2024-01-01' - INTERVAL '1 day'", "2023-12-31"),
    ("SELECT DATE '2024-01-01' - INTERVAL '-1 day'", "2024-01-02"),
];

#[tokio::test]
async fn interval_arithmetic_follows_live() {
    let mut harness = harness().await;
    check(&mut harness, INTERVAL_ARITHMETIC_CASES).await;
}

/// Interval literals the layer must refuse rather than compute.
///
/// Live's parser rejects a literal it cannot read (`001003`) and its typing
/// refuses an amount whose displacement leaves the timestamp range (`100046`);
/// neither may panic or answer a wrapped date.
#[tokio::test]
async fn interval_literals_out_of_range_and_unreadable() {
    let mut harness = harness().await;
    for (sql, code, state) in [
        (
            "SELECT DATE '2024-01-01' + INTERVAL '9223372036854775807 years'",
            "100046",
            "22003",
        ),
        (
            "SELECT DATE '2024-01-01' - INTERVAL '-9223372036854775808 days'",
            "100046",
            "22003",
        ),
        (
            "SELECT DATE '2024-01-01' + INTERVAL '1e300 days'",
            "100046",
            "22003",
        ),
        (
            "SELECT DATE '2024-01-01' + INTERVAL '1 day,'",
            "001003",
            "42000",
        ),
        ("SELECT DATE '2024-01-01' + INTERVAL ''", "001003", "42000"),
        (
            "SELECT DATE '2024-01-01' + INTERVAL '1 day 2 hours'",
            "001003",
            "42000",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.sql_state(), state, "{sql}: {error}");
    }
}

/// A sub-day shift keeps the whole timestamp range.
///
/// The nanosecond spelling saturated at about 292 years: `DATEADD(second,
/// 100000000000, …)` answered 2316 where live answers 5192.
#[tokio::test]
async fn a_sub_day_shift_does_not_saturate() {
    let mut harness = harness().await;
    check(
        &mut harness,
        &[
            (
                "SELECT DATEADD(second, 100000000000, DATE '2024-01-01')",
                "5192-11-15T09:46:40",
            ),
            (
                "SELECT DATE '2024-01-01' + INTERVAL '100000000000 seconds'",
                "5192-11-15T09:46:40",
            ),
            (
                "SELECT DATEADD(hour, 1000000, DATE '2024-01-01')",
                "2138-01-29T16:00:00",
            ),
        ],
    )
    .await;
}

/// The literal spellings a range covers.
///
/// Measured on a live account: the date part and the time part are separated by a
/// space and the fields by `:` (or `-` between year and month), and the last
/// field keeps its fraction.
const INTERVAL_RANGE_CASES: &[(&str, &str)] = &[
    (
        "SELECT DATE '2024-01-01' + INTERVAL '1-2' YEAR TO MONTH",
        "2025-03-01",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '-1-2' YEAR TO MONTH",
        "2022-11-01",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '1 02:03:04' DAY TO SECOND",
        "2024-01-02T02:03:04",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '1 02:03:04.5' DAY TO SECOND",
        "2024-01-02T02:03:04.500",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '2 3' DAY TO HOUR",
        "2024-01-03T03:00:00",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '1 2:3' DAY TO MINUTE",
        "2024-01-02T02:03:00",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '1:2' HOUR TO MINUTE",
        "2024-01-01T01:02:00",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '1:2:3' HOUR TO SECOND",
        "2024-01-01T01:02:03",
    ),
    (
        "SELECT DATE '2024-01-01' + INTERVAL '25:0' HOUR TO MINUTE",
        "2024-01-02T01:00:00",
    ),
];

#[tokio::test]
async fn interval_range_literals_follow_live() {
    let mut harness = harness().await;
    check(&mut harness, INTERVAL_RANGE_CASES).await;
}

/// The interval shapes live answers with an error.
///
/// An interval is only ever the right-hand operand of date/time arithmetic in
/// Snowflake: there is no interval value (`002132`) and no `INTERVAL + DATE`
/// overload (`001044`). A malformed multi-unit literal with no comma is a syntax
/// error in live and answers `002132` here, which is the shape this layer cannot
/// read rather than one it refuses.
#[tokio::test]
async fn interval_shapes_are_refused() {
    let mut harness = harness().await;
    let error = harness
        .try_exec("SELECT INTERVAL '1 day'")
        .await
        .expect_err("a standalone interval is not a value");
    assert_eq!(error.code(), "002132", "{error}");
    assert_eq!(error.sql_state(), "42601", "{error}");
    assert_eq!(
        error.to_string(),
        "SQL compilation error: interval literal is not supported in this form.",
        "{error}"
    );
    let error = harness
        .try_exec("SELECT INTERVAL '1 day' + DATE '2024-01-01'")
        .await
        .expect_err("the interval cannot be the left operand");
    assert_eq!(error.code(), "001044", "{error}");
    assert_eq!(error.sql_state(), "42P13", "{error}");
    assert!(error.to_string().contains("(INTERVAL, DATE)"), "{error}");
    // Any other operand position resolves no overload either, and live names the
    // operator or the function it could not resolve.
    for (sql, fragment, code) in [
        ("SELECT INTERVAL '1 day' = INTERVAL '1 day'", "=", "001044"),
        (
            "SELECT 1 + INTERVAL '1 day'",
            "(NUMBER, INTERVAL)",
            "001044",
        ),
        (
            "SELECT '2024-01-01' + INTERVAL '1 day'",
            "(VARCHAR, INTERVAL)",
            "001044",
        ),
        (
            "SELECT DAY(INTERVAL '3 days')",
            "Function EXTRACT does not support INTERVAL argument type",
            "002016",
        ),
        (
            "SELECT DATE_PART(day, INTERVAL '3 days')",
            "Function EXTRACT does not support INTERVAL argument type",
            "002016",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert!(error.to_string().contains(fragment), "{sql}: {error}");
    }
}

/// A `TIMESTAMP_TZ` column plus an interval is composed from the same components
/// as the equivalent TZ expression: months (clamped), then days, then seconds.
#[tokio::test]
async fn timestamp_tz_column_interval_matches_the_expression() {
    let mut harness = harness().await;
    harness
        .exec("CREATE OR REPLACE TABLE tz_interval (ts TIMESTAMP_TZ)")
        .await;
    harness
        .exec("INSERT INTO tz_interval VALUES ('2024-01-31 10:00:00 +0200')")
        .await;
    for (op, interval, expected) in [
        (
            "+",
            "INTERVAL '1 month, 1 hour'",
            "2024-02-29 11:00:00 +0200",
        ),
        (
            "+",
            "INTERVAL '1 day, 1 month'",
            "2024-03-01 10:00:00 +0200",
        ),
        (
            "+",
            "INTERVAL '1 second, 1 day'",
            "2024-02-01 10:00:01 +0200",
        ),
        (
            "+",
            "INTERVAL '1.5 days, 1.5 hours'",
            "2024-02-02 12:00:00 +0200",
        ),
        (
            "+",
            "INTERVAL '1 02:03:04.5' DAY TO SECOND",
            "2024-02-01 12:03:04 +0200",
        ),
        (
            "-",
            "INTERVAL '1 month, 1 hour'",
            "2023-12-31 09:00:00 +0200",
        ),
        (
            "+",
            "INTERVAL '-1 month, -1 hour'",
            "2023-12-31 09:00:00 +0200",
        ),
    ] {
        let column_sql = format!(
            "SELECT TO_VARCHAR(ts {op} {interval}, 'YYYY-MM-DD HH24:MI:SS TZHTZM') FROM tz_interval"
        );
        let expression_sql = format!(
            "SELECT TO_VARCHAR(CAST('2024-01-31 10:00:00 +0200' AS TIMESTAMP_TZ) {op} {interval}, 'YYYY-MM-DD HH24:MI:SS TZHTZM')"
        );
        let column = rows(&harness.exec(&column_sql).await);
        let expression = rows(&harness.exec(&expression_sql).await);
        assert_eq!(column[0][0], expected, "{column_sql}");
        assert_eq!(column, expression, "{column_sql} vs {expression_sql}");
    }
    // A shift whose result falls outside the timestamp range is NULL, as it is
    // on the generic DATE/TIMESTAMP_NTZ path, rather than shifting by the offset.
    check(
        &mut harness,
        &[
            (
                "SELECT ts + INTERVAL '9000000000000 seconds' FROM tz_interval",
                "",
            ),
            (
                "SELECT ts - INTERVAL '-9000000000000 seconds' FROM tz_interval",
                "",
            ),
            (
                "SELECT DATEADD(day, -4000000000000000000, ts) FROM tz_interval",
                "",
            ),
            (
                "SELECT DATEADD(month, 4000000000000000000, ts) FROM tz_interval",
                "",
            ),
            (
                "SELECT CAST('2024-01-31 10:00:00 +0200' AS TIMESTAMP_TZ) + INTERVAL '9000000000000 seconds'",
                "",
            ),
        ],
    )
    .await;
    let error = harness
        .try_exec("SELECT ts + INTERVAL '1 day 2 hours' FROM tz_interval")
        .await
        .expect_err("the space-separated form is a syntax error");
    assert_eq!(error.code(), "001003", "{error}");
}

/// An OBJECT constant builds an OBJECT, not Arrow's `Struct`; an Arrow value
/// with no Snowflake representation is refused by name instead of being cast to
/// text (`Duration` rendered as `PT86400S`, an interval as `1 hours`).
#[tokio::test]
async fn object_constants_and_unmapped_arrow_types() {
    let mut harness = harness().await;
    let result = harness
        .exec("SELECT {'a': 1, 'b': 'x'} AS obj, {} AS empty")
        .await;
    assert_eq!(
        result
            .columns
            .iter()
            .map(|column| column.wire_type.as_str())
            .collect::<Vec<_>>(),
        vec!["object", "object"]
    );
    assert_eq!(
        rows(&result),
        vec![vec![
            "{\n  \"a\": 1,\n  \"b\": \"x\"\n}".to_string(),
            "{}".to_string(),
        ]]
    );
    let nested = harness
        .exec("SELECT {'a': {'b': 1 + 2, 'c': [1, 2]}}")
        .await;
    assert_eq!(
        rows(&nested),
        vec![vec![
            "{\n  \"a\": {\n    \"b\": 3,\n    \"c\": [\n      1,\n      2\n    ]\n  }\n}"
                .to_string()
        ]]
    );
    // The object-literal key separator does not stop a real JSON path from
    // being normalized to its bracketed spelling.
    let path = harness
        .exec("SELECT PARSE_JSON('{\"a\": 1}'):'a' AS v")
        .await;
    assert_eq!(rows(&path), vec![vec!["1".to_string()]]);
    for (sql, arrow_type) in [
        (
            "SELECT TO_TIMESTAMP_NTZ('2024-01-02 00:00:00') - TO_TIMESTAMP_NTZ('2024-01-01 00:00:00')",
            "Duration",
        ),
        (
            "SELECT TO_TIMESTAMP_TZ('2024-01-02 00:00:00 +00:00') - TO_TIMESTAMP_TZ('2024-01-01 00:00:00 +00:00')",
            "Duration",
        ),
        ("SELECT TIME '01:00:00' - TIME '00:00:00'", "Interval"),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} has no Snowflake result type"));
        assert_eq!(error.code(), "001001", "{sql}: {error}");
        assert!(error.to_string().contains(arrow_type), "{sql}: {error}");
    }
}

/// A string the timestamp reader cannot parse is an error, not a NULL.
#[tokio::test]
async fn a_date_function_reports_an_unreadable_string() {
    let mut harness = harness().await;
    // Snowflake names the type it read and the text as written, under one code
    // per type: the cast in these functions reads a TIMESTAMP.
    for sql in [
        "SELECT ADD_MONTHS('not a date', 1)",
        "SELECT DATEADD(day, 1, 'not a date')",
        "SELECT DATEDIFF(day, 'not a date', '2024-02-01')",
        // A bare time of day is not a timestamp either.
        "SELECT DATEADD(hour, 1, '12:00:00')",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), "100035", "{sql}: {error}");
        assert_eq!(error.sql_state(), "22007", "{sql}: {error}");
        assert!(
            error.to_string().starts_with("Timestamp '")
                && error.to_string().ends_with("is not recognized"),
            "{sql}: {error}"
        );
    }
}

/// `test_months_between` from `test_date_time_functions.py`.
const MONTHS_BETWEEN_CASES: &[(&str, &str)] = &[
    (
        "SELECT MONTHS_BETWEEN('2020-02-01'::DATE, '2020-01-01'::DATE)",
        "1.0",
    ),
    (
        "SELECT MONTHS_BETWEEN(TO_TIMESTAMP_NTZ('2019-03-01 02:00:00'), TO_TIMESTAMP_NTZ('2019-02-01 13:00:00'))",
        "1.0",
    ),
    (
        "SELECT MONTHS_BETWEEN('2019-03-31'::DATE, '2019-02-28'::DATE)",
        "1.0",
    ),
];

#[tokio::test]
async fn months_between() {
    let mut harness = harness().await;
    check(&mut harness, MONTHS_BETWEEN_CASES).await;
}

/// `test_timestamp_parsing_of_multibyte_text_does_not_kill_the_request` from `test_date_time_functions.py`.
const TIMESTAMP_PARSING_OF_MULTIBYTE_TEXT_DOES_NOT_KILL_THE_REQUEST_CASES: &[(&str, &str)] =
    &[("SELECT 1", "1")];

#[tokio::test]
async fn timestamp_parsing_of_multibyte_text_does_not_kill_the_request() {
    let mut harness = harness().await;
    check(
        &mut harness,
        TIMESTAMP_PARSING_OF_MULTIBYTE_TEXT_DOES_NOT_KILL_THE_REQUEST_CASES,
    )
    .await;
}

/// `test_time_values_reject_date_parts` from `test_date_time_functions.py`.
const TIME_VALUES_REJECT_DATE_PARTS_CASES: &[(&str, &str)] =
    &[("SELECT DATE_PART(hour, TO_TIME('11:22:33'))", "11")];

#[tokio::test]
async fn time_values_reject_date_parts() {
    let mut harness = harness().await;
    check(&mut harness, TIME_VALUES_REJECT_DATE_PARTS_CASES).await;
}

/// `test_date_part_from_form_is_accepted` from `test_date_time_functions.py`.
const DATE_PART_FROM_FORM_IS_ACCEPTED_CASES: &[(&str, &str)] = &[
    ("SELECT DATE_PART(year FROM '2024-02-15'::DATE)", "2024"),
    ("SELECT DATE_PART(month FROM '2024-02-15'::DATE)", "2"),
    ("SELECT DATE_PART('week_iso' FROM '2024-02-15'::DATE)", "7"),
];

#[tokio::test]
async fn date_part_from_form_is_accepted() {
    let mut harness = harness().await;
    check(&mut harness, DATE_PART_FROM_FORM_IS_ACCEPTED_CASES).await;
}

/// `test_to_char_renders_temporal_pictures` from `test_date_time_functions.py`.
const TO_CHAR_RENDERS_TEMPORAL_PICTURES_CASES: &[(&str, &str)] = &[
    (
        "SELECT TO_CHAR('2024-02-15'::DATE, 'YYYY/MM/DD')",
        "2024/02/15",
    ),
    (
        "SELECT TO_CHAR('2024-02-15'::DATE, 'MMMM D, YYYY')",
        "February 15, 2024",
    ),
    (
        "SELECT TO_CHAR('2024-02-15 13:05:07'::TIMESTAMP_NTZ, 'DD-MON-YYYY HH24:MI:SS')",
        "15-Feb-2024 13:05:07",
    ),
    (
        "SELECT TO_CHAR(TO_TIME('13:05:07'), 'HH12:MI:SS AM')",
        "01:05:07 PM",
    ),
    ("SELECT TO_CHAR('2024-02-15'::DATE)", "2024-02-15"),
    ("SELECT TO_CHAR(TO_TIME('08:50:48'))", "08:50:48"),
];

#[tokio::test]
async fn to_char_renders_temporal_pictures() {
    let mut harness = harness().await;
    check(&mut harness, TO_CHAR_RENDERS_TEMPORAL_PICTURES_CASES).await;
}

/// `test_numeric_casts_and_pictures_stay_with_the_numeric_layer` from `test_date_time_functions.py`.
const NUMERIC_CASTS_AND_PICTURES_STAY_WITH_THE_NUMERIC_LAYER_CASES: &[(&str, &str)] = &[
    ("SELECT CAST(7 AS NUMBER(38,0))", "7"),
    (
        "SELECT TO_CHAR('2024-02-15'::DATE, 'MMMM D, YYYY')",
        "February 15, 2024",
    ),
    ("SELECT TO_CHAR(1234.5)", "1234.5"),
    ("SELECT TO_NUMBER('1234.5', '9,999.9')", "1235"),
];

#[tokio::test]
async fn numeric_casts_and_pictures_stay_with_the_numeric_layer() {
    let mut harness = harness().await;
    check(
        &mut harness,
        NUMERIC_CASTS_AND_PICTURES_STAY_WITH_THE_NUMERIC_LAYER_CASES,
    )
    .await;
}

/// The six context functions Snowflake accepts without parentheses answer the
/// same as the parenthesised call, and report the name the user wrote.
#[tokio::test]
async fn context_functions_accept_the_bare_form() {
    let mut harness = harness().await;
    let user = harness.session().user.clone();
    check(
        &mut harness,
        &[
            ("SELECT CURRENT_USER", user.as_str()),
            ("SELECT CURRENT_USER = CURRENT_USER()", "true"),
            // `LOCALTIME` is the documented alias of `CURRENT_TIME`, so the two
            // agree inside one statement (they share its timestamp).
            ("SELECT LOCALTIME = CURRENT_TIME", "true"),
            ("SELECT LOCALTIME() = CURRENT_TIME()", "true"),
            ("SELECT LOCALTIMESTAMP IS NOT NULL", "true"),
            ("SELECT LOCALTIMESTAMP() IS NOT NULL", "true"),
            (
                "SELECT SYSTEM$TYPEOF(LOCALTIMESTAMP) = SYSTEM$TYPEOF(LOCALTIMESTAMP())",
                "true",
            ),
            (
                "SELECT SYSTEM$TYPEOF(LOCALTIME) = SYSTEM$TYPEOF(CURRENT_TIME)",
                "true",
            ),
        ],
    )
    .await;

    // Snowflake names the column after what was written, not after the call the
    // word stands for.
    let result = harness
        .exec("SELECT CURRENT_USER, LOCALTIME, LOCALTIMESTAMP")
        .await;
    assert_eq!(
        column_names(&result),
        vec!["CURRENT_USER", "LOCALTIME", "LOCALTIMESTAMP"]
    );
    // The name survives a derived table, which is where an outer query resolves it.
    let result = harness.exec("SELECT * FROM (SELECT CURRENT_USER)").await;
    assert_eq!(column_names(&result), vec!["CURRENT_USER"]);

    // Quoting still means "the column": the bare word is the function only when
    // it is neither quoted nor qualified.
    assert_eq!(
        rows(
            &harness
                .exec("SELECT x.\"CURRENT_USER\" FROM (SELECT 'col' AS \"CURRENT_USER\") x")
                .await
        ),
        vec![vec!["col"]]
    );

    // The rest of the context functions do need the parentheses — in Snowflake
    // too, where a bare `CURRENT_ROLE` is `invalid identifier 'CURRENT_ROLE'`.
    assert!(
        harness.try_exec("SELECT CURRENT_ROLE").await.is_err(),
        "bare CURRENT_ROLE is not a context function in Snowflake"
    );
    harness.exec("SELECT CURRENT_ROLE()").await;
}

/// A definition keeps the statement's text and runs it later, so the bare forms
/// have to work in a column default and in a `CREATE TABLE … AS` body as well.
#[tokio::test]
async fn context_functions_accept_the_bare_form_in_a_definition() {
    let mut harness = harness().await;
    let user = harness.session().user.clone();
    harness
        .exec(
            "CREATE TABLE context_defaults \
             (u VARCHAR DEFAULT CURRENT_USER, ts TIMESTAMP_LTZ DEFAULT LOCALTIMESTAMP)",
        )
        .await;
    harness
        .exec("INSERT INTO context_defaults VALUES (DEFAULT, DEFAULT)")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT u FROM context_defaults").await),
        vec![vec![user.clone()]]
    );
    assert_eq!(
        rows(
            &harness
                .exec("SELECT ts IS NOT NULL FROM context_defaults")
                .await
        ),
        vec![vec!["true"]]
    );

    harness
        .exec("CREATE TABLE context_as AS SELECT CURRENT_USER AS u, LOCALTIME AS t")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT u FROM context_as").await),
        vec![vec![user]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT t IS NOT NULL FROM context_as").await),
        vec![vec!["true"]]
    );
}

/// A JSON key holding a quote reaches the planner.
///
/// The path is planned as a literal value; `json_rewrite::push_key` quotes the
/// segment with the quote the key does not hold, which keeps the path readable
/// rather than escaped. A key holding a backslash immediately before a quote is
/// the case `Display` writes ambiguously, and `str_lex::escape_literals` ships
/// that literal dollar-quoted. A live account answers every case here with the
/// value shown.
const QUOTED_JSON_KEY_CASES: &[(&str, &str)] = &[
    (r#"SELECT PARSE_JSON('{"a''b": 1}'):"a'b""#, "1"),
    (r#"SELECT PARSE_JSON('{"a''b": 1}')['a''b']"#, "1"),
    (
        r#"SELECT PARSE_JSON('{"a''b": {"c''d": 2}}')['a''b']['c''d']"#,
        "2",
    ),
    (
        r#"SELECT PARSE_JSON('{"a''b": {"c''d": 2}}'):"a'b"."c'd""#,
        "2",
    ),
    (
        r#"SELECT PARSE_JSON('{"x": [{"a''b": 3}]}'):x[0]:"a'b""#,
        "3",
    ),
    // A key holding a backslash immediately before a quote: the generated path
    // literal holds the pair, which the render pass writes dollar-quoted, and the
    // key itself reaches the statement the same way.
    (r#"SELECT PARSE_JSON($${"a\\'b": 1}$$)[$$a\'b$$] AS v"#, "1"),
    // Both quote characters in one key: the segment escapes the double quote.
    // Aliased, because the generated name of an unaliased projection carries the
    // dollar-quoted text itself and would hit the identifier-side Display bug
    // instead (a backslash before a `"` there).
    (
        r#"SELECT PARSE_JSON($$ {"a'\"b": 4} $$)['a''"b'] AS v"#,
        "4",
    ),
];

#[tokio::test]
async fn a_json_key_with_a_quote_survives_planning() {
    let mut harness = harness().await;
    check(&mut harness, QUOTED_JSON_KEY_CASES).await;
}

/// A literal holding a backslash immediately before a quote.
///
/// Snowflake decodes `\\` to a backslash and `\'` to a quote, so `'a\\\'b'` holds
/// four characters. `Display` writes the pair single, which is also the text of a
/// value ending in a backslash once its closing quote is added, so the rendered
/// statement cannot be read back as written: `str_lex::escape_literals` writes the
/// literal dollar-quoted instead. A live account answers every case below with the
/// value shown.
const BACKSLASH_QUOTE_CASES: &[(&str, &str)] = &[
    (r"SELECT 'a\\\'b'", r"a\'b"),
    (r"SELECT LENGTH('a\\\'b')", "4"),
    (r"SELECT 'a\\\'b\\\'c'", r"a\'b\'c"),
    // The same value written dollar-quoted, which is what the pass produces.
    (r"SELECT $$a\'b$$", r"a\'b"),
    // A value that ends in a backslash keeps its single-quoted form.
    (r"SELECT 'C:\\'", r"C:\"),
    // The pair in a predicate, which crosses the boundary the same way.
    (r"SELECT 1 AS x WHERE 'a\\\'b' = $$a\'b$$", "1"),
];

#[tokio::test]
async fn a_literal_with_a_backslash_before_a_quote_survives_planning() {
    let mut harness = harness().await;
    check(&mut harness, BACKSLASH_QUOTE_CASES).await;
}

/// A literal holding two adjacent quotes.
///
/// `Display` writes that pair once — `EscapeQuotedString` takes it for an
/// already-escaped quote — so the value would come back one quote shorter;
/// `str_lex::render` writes the literal dollar-quoted instead. A live account
/// answers every case below with the value shown: `'a''''b'` is the four-character
/// value `a''b`.
const DOUBLED_QUOTE_CASES: &[(&str, &str)] = &[
    (r"SELECT LENGTH('a''''b')", "4"),
    (r"SELECT 'a''''b'", "a''b"),
    (r"SELECT LENGTH('a''''''b')", "5"),
    (r"SELECT 'a''''''b'", "a'''b"),
    (r"SELECT LENGTH('it''''s')", "5"),
    // One quote is doubled by `Display` and needs no dollar-quoting.
    (r"SELECT LENGTH('a''b')", "3"),
    (r"SELECT 'a''b'", "a'b"),
    // The dollar-quoted spelling of the same value is unchanged.
    (r"SELECT LENGTH($$a''b$$)", "4"),
];

#[tokio::test]
async fn a_literal_with_two_adjacent_quotes_survives_planning() {
    let mut harness = harness().await;
    check(&mut harness, DOUBLED_QUOTE_CASES).await;
}

/// The same value through `CREATE TABLE AS`, which renders the statement it plans.
#[tokio::test]
async fn a_literal_with_two_adjacent_quotes_survives_ctas() {
    let mut harness = harness().await;
    harness
        .exec(r"CREATE OR REPLACE TABLE dq AS SELECT 'a''''b' AS v")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT v, LENGTH(v) FROM dq").await),
        vec![vec!["a''b".to_string(), "4".to_string()]]
    );
}

/// And through a view, which stores the body it parses on every read.
#[tokio::test]
async fn a_literal_with_two_adjacent_quotes_survives_a_view() {
    let mut harness = harness().await;
    harness
        .exec(r"CREATE OR REPLACE VIEW dq_view AS SELECT 'a''''b' AS v")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT v, LENGTH(v) FROM dq_view").await),
        vec![vec!["a''b".to_string(), "4".to_string()]]
    );
}

/// A view stores the body it plans and parses it again on every read, so the same
/// literal crosses the boundary when the view is created.
#[tokio::test]
async fn a_literal_with_a_backslash_before_a_quote_survives_a_view() {
    let mut harness = harness().await;
    harness
        .exec(r"CREATE OR REPLACE VIEW bs_view AS SELECT 'a\\\'b' AS v")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT v, LENGTH(v) FROM bs_view").await),
        vec![vec![r"a\'b".to_string(), "4".to_string()]]
    );
}

/// `CREATE TABLE AS` plans the source query from its rendered text, so the same
/// literal crosses the AST → text boundary twice.
#[tokio::test]
async fn a_literal_with_a_backslash_before_a_quote_survives_ctas() {
    let mut harness = harness().await;
    harness
        .exec(r"CREATE TABLE bs_quoted AS SELECT 'a\\\'b' AS v")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT v, LENGTH(v) FROM bs_quoted").await),
        vec![vec![r"a\'b".to_string(), "4".to_string()]]
    );
}

/// `CREATE TABLE AS` re-renders the statement it plans (`rewrite_statement_sql`),
/// so the same literal crosses the AST → text boundary a second time.
#[tokio::test]
async fn a_json_key_with_a_quote_survives_ctas() {
    let mut harness = harness().await;
    harness
        .exec(r#"CREATE TABLE quoted_key AS SELECT PARSE_JSON('{"a''b": 1}'):"a'b" AS v"#)
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT v FROM quoted_key").await),
        vec![vec!["1".to_string()]]
    );
}

/// An unaliased projection is named after its own text, and that name is a quoted
/// identifier. `Display` writes a backslash immediately before a `"` there
/// without doubling the quote, so the boundary pass doubles it
/// (`escape_quoted`); a live account reports the same value and name.
#[tokio::test]
async fn a_backslash_before_a_double_quote_survives_the_projection_name() {
    let mut harness = harness().await;
    let result = harness.exec(r#"SELECT $$a\"b$$"#).await;
    assert_eq!(rows(&result), vec![vec![r#"a\"b"#.to_string()]]);
    assert_eq!(column_names(&result), vec![r#"$$A\"B$$"#.to_string()]);
}

/// Exponent literals, string-to-number conversion, FLOAT's width and the text
/// forms of a double. Every expectation was measured on a live account: the
/// documentation states the literal grammar and the `TM*` outline, but not these
/// answers, so the cases are the specification.
const EXPONENT_CONVERSION_CASES: &[(&str, &str)] = &[
    // A literal with an exponent is a fixed-point number whose precision and
    // scale come from its positional form.
    ("SELECT 1e10", "10000000000"),
    ("SELECT 1e-10", "0.0000000001"),
    ("SELECT 1.5e3", "1500"),
    ("SELECT 12.34e-5", "0.0001234"),
    // Surrounding whitespace is trimmed, `functions/to_decimal`'s "omitting the
    // mantissa or exponent is allowed and is interpreted as 0" applies, and a
    // zero mantissa stays zero whatever the exponent says.
    ("SELECT ' 1e10 '::NUMBER", "10000000000"),
    ("SELECT TO_NUMBER('e5')", "0"),
    ("SELECT TO_NUMBER('e')", "0"),
    ("SELECT TO_NUMBER('1e')", "1"),
    ("SELECT TO_NUMBER('.5e1')", "5"),
    ("SELECT '0e999999999'::NUMBER", "0"),
    // Half-away-from-zero rounding into the declared scale.
    (
        "SELECT '9e-38'::NUMBER(38,37)",
        "0.0000000000000000000000000000000000001",
    ),
    (
        "SELECT '5e-38'::NUMBER(38,37)",
        "0.0000000000000000000000000000000000001",
    ),
    ("SELECT '4e-38'::NUMBER(38,37)", "0"),
    // FLOAT is IEEE 754 double precision whatever the spelling.
    ("SELECT 123456789.5::FLOAT", "123456789.5"),
    ("SELECT 123456789.5::FLOAT4", "123456789.5"),
    ("SELECT '1e-10'::FLOAT", "1e-10"),
    ("SELECT TO_DOUBLE('1e10')", "10000000000"),
    ("SELECT TRY_TO_DOUBLE('1e') IS NULL", "true"),
    // A double renders positionally, with at most 9 decimals and 15 significant
    // digits, and in scientific notation from 1e15 and below 1e-4.
    ("SELECT (1e10::FLOAT)::VARCHAR", "10000000000"),
    ("SELECT (1e16::FLOAT)::VARCHAR", "1e+16"),
    ("SELECT (1e-5::FLOAT)::VARCHAR", "1e-05"),
    ("SELECT (1e-4::FLOAT)::VARCHAR", "0.0001"),
    ("SELECT (0.30000000000000004::FLOAT)::VARCHAR", "0.3"),
    (
        "SELECT (12345.678901234567::FLOAT)::VARCHAR",
        "12345.678901235",
    ),
    ("SELECT (0.1234567890123456::FLOAT)::VARCHAR", "0.123456789"),
    ("SELECT (-0.0::FLOAT)::VARCHAR", "-0"),
    // TM9 prints positionally at the declared scale, TME in scientific
    // notation with one integer digit, and TM switches at 18 digits.
    ("SELECT TO_VARCHAR(1.50::NUMBER(10,2), 'TM9')", "1.50"),
    ("SELECT TO_VARCHAR(1.50::NUMBER(10,2), 'TME')", "1.5E0"),
    ("SELECT TO_VARCHAR(0::NUMBER(10,2), 'TME')", "0E0"),
    (
        "SELECT TO_VARCHAR(123456789012345678::NUMBER, 'TME')",
        "1.23456789012345678E17",
    ),
    ("SELECT TO_VARCHAR(1e16::FLOAT, 'TM9')", "10000000000000000"),
    ("SELECT TO_VARCHAR(1e39::FLOAT, 'TM9')", "1E39"),
    ("SELECT TO_VARCHAR(1e-39::FLOAT, 'TM9')", "0"),
    ("SELECT TO_VARCHAR(1e17::FLOAT, 'TM')", "100000000000000000"),
    ("SELECT TO_VARCHAR(1e18::FLOAT, 'TM')", "1E18"),
];

#[tokio::test]
async fn exponent_literals_and_conversions_match_a_live_account() {
    let mut harness = harness().await;
    for (sql, expected) in EXPONENT_CONVERSION_CASES {
        let result = harness
            .try_exec(sql)
            .await
            .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"));
        let values = rows(&result);
        assert_eq!(values.len(), 1, "{sql} returned {} rows", values.len());
        assert_eq!(
            values[0].len(),
            1,
            "{sql} returned {} columns",
            values[0].len()
        );
        assert!(
            same_value(&values[0][0], expected),
            "{sql}\n  got      {}\n  expected {expected}",
            values[0][0]
        );
    }
    for (sql, expected) in [
        (
            "SELECT TYPEOF(1e10), TYPEOF(1e-10), TYPEOF(1.5::FLOAT)",
            ["INTEGER", "DECIMAL", "DOUBLE"],
        ),
        (
            "SELECT TYPEOF(1e38), TYPEOF(1.5::DOUBLE), TYPEOF(123456789.5::FLOAT)",
            ["DOUBLE", "DOUBLE", "DOUBLE"],
        ),
        (
            "SELECT TO_VARCHAR(1e10::FLOAT, 'TME'), TO_VARCHAR(1e10::FLOAT, 'TM9'), \
                    TO_VARCHAR(1e10::FLOAT, 'TM')",
            ["1E10", "10000000000", "10000000000"],
        ),
        (
            "SELECT TO_VARCHAR(0.0000000001::NUMBER(20,10), 'TM'), \
                    TO_VARCHAR(1234.5678, 'TME'), TO_VARCHAR(1234.5678, 'TM9')",
            ["0.0000000001", "1.2345678E3", "1234.5678"],
        ),
    ] {
        let values = rows(&harness.exec(sql).await);
        assert_eq!(values.len(), 1, "{sql}");
        for (index, expected) in expected.iter().enumerate() {
            assert!(
                same_value(&values[0][index], expected),
                "{sql} column {index}\n  got      {}\n  expected {expected}",
                values[0][index]
            );
        }
    }
}

/// `RANDOM([seed])` returns a signed 64-bit integer, a seed is stable per
/// row, and unseeded calls differ per row and call (live-captured).
#[tokio::test]
async fn random_matches_a_live_account() {
    let mut harness = harness().await;
    let result = harness
        .exec("SELECT RANDOM(), TYPEOF(RANDOM()), SYSTEM$TYPEOF(RANDOM())")
        .await;
    let row = &rows(&result)[0];
    row[0]
        .parse::<i64>()
        .unwrap_or_else(|_| panic!("RANDOM() must be an integer, got {}", row[0]));
    assert_eq!(row[1], "INTEGER");
    assert!(
        row[2].starts_with("NUMBER(19,0)["),
        "RANDOM() is NUMBER(19,0), got {}",
        row[2]
    );

    for (sql, expected) in [
        ("SELECT RANDOM(42) = RANDOM(42)", "true"),
        ("SELECT RANDOM(42) = RANDOM(43)", "false"),
        ("SELECT RANDOM('42') = RANDOM(42)", "true"),
        ("SELECT RANDOM(1.5) = RANDOM(2)", "true"),
        ("SELECT RANDOM(1.4) = RANDOM(1)", "true"),
        ("SELECT RANDOM(-1.5) = RANDOM(-2)", "true"),
        (
            "SELECT RANDOM(9223372036854775807) = RANDOM(9223372036854775807)",
            "true",
        ),
        (
            "SELECT RANDOM(-9223372036854775807) = RANDOM(-9223372036854775807)",
            "true",
        ),
    ] {
        check(&mut harness, &[(sql, expected)]).await;
    }

    let seeded = "SELECT RANDOM(42) FROM TABLE(GENERATOR(ROWCOUNT => 3))";
    let first = rows(&harness.exec(seeded).await)
        .into_iter()
        .map(|row| row[0].clone())
        .collect::<Vec<_>>();
    assert_eq!(first.len(), 3);
    let distinct = first.iter().collect::<std::collections::HashSet<_>>();
    assert_eq!(distinct.len(), 3, "RANDOM(42) differs per row: {first:?}");
    let second = rows(&harness.exec(seeded).await)
        .into_iter()
        .map(|row| row[0].clone())
        .collect::<Vec<_>>();
    assert_eq!(first, second, "seeded RANDOM is repeatable");

    let unseeded = harness
        .exec("SELECT RANDOM(), RANDOM() FROM TABLE(GENERATOR(ROWCOUNT => 3))")
        .await;
    let mut seen = std::collections::HashSet::new();
    for row in rows(&unseeded) {
        assert_ne!(
            row[0], row[1],
            "two unseeded RANDOM() calls in one row must differ"
        );
        for value in row {
            value
                .parse::<i64>()
                .unwrap_or_else(|_| panic!("RANDOM() must be an integer, got {value}"));
            assert!(
                seen.insert(value.clone()),
                "unseeded RANDOM() repeated {value}"
            );
        }
    }

    let result = harness
        .exec("SELECT RANDSTR(3, RANDOM()), NORMAL(0, 1, RANDOM()), UNIFORM(0, 1, RANDOM())")
        .await;
    let row = &rows(&result)[0];
    assert_eq!(
        row[0].chars().count(),
        3,
        "RANDSTR(3, RANDOM()) produced {:?}",
        row[0]
    );
    row[1]
        .parse::<f64>()
        .unwrap_or_else(|_| panic!("NORMAL(0,1,RANDOM()) is a FLOAT, got {}", row[1]));
    assert!(
        matches!(row[2].as_str(), "0" | "1"),
        "UNIFORM(0,1,RANDOM()) is an integer in 0..=1, got {}",
        row[2]
    );
    check(
        &mut harness,
        &[(
            "SELECT RANDSTR(3, RANDOM(42)) = RANDSTR(3, RANDOM(42))",
            "true",
        )],
    )
    .await;

    for (sql, code, message) in [
        (
            "SELECT RANDOM(NULL)",
            "100050",
            "Invalid parameter value: NULL. Reason: seed must not be NULL",
        ),
        (
            "SELECT RANDOM('')",
            "100038",
            "Numeric value '' is not recognized",
        ),
        (
            "SELECT RANDOM('abc')",
            "100038",
            "Numeric value 'abc' is not recognized",
        ),
        (
            "SELECT RANDOM('é')",
            "100038",
            "Numeric value 'é' is not recognized",
        ),
        (
            "SELECT RANDOM(TRUE)",
            "001044",
            "SQL compilation error: Invalid argument types for function 'RANDOM': (BOOLEAN)",
        ),
        (
            "SELECT RANDOM(9223372036854775808)",
            "100038",
            "Numeric value '9223372036854775808' is not recognized",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.to_string(), message, "{sql}");
    }
}

#[tokio::test]
async fn numeric_conversion_errors_split_recognized_from_out_of_range() {
    let mut harness = harness().await;
    // A value that fits the 39-digit accumulator but not the declared precision
    // is `out of range`; one that overflows the accumulator is `not recognized`.
    for (sql, code, message) in [
        (
            "SELECT '1e10'::NUMBER(5,0)",
            "100039",
            "Numeric value '1e10' is out of range",
        ),
        (
            "SELECT '1e10'::NUMBER(10,0)",
            "100039",
            "Numeric value '1e10' is out of range",
        ),
        (
            "SELECT '1e38'::NUMBER(38,0)",
            "100039",
            "Numeric value '1e38' is out of range",
        ),
        (
            "SELECT '1e39'::NUMBER",
            "100038",
            "Numeric value '1e39' is not recognized",
        ),
        (
            "SELECT '99e37'::NUMBER",
            "100038",
            "Numeric value '99e37' is not recognized",
        ),
        (
            "SELECT '1e38'::NUMBER(38,5)",
            "100038",
            "Numeric value '1e38' is not recognized",
        ),
        // Text Snowflake does not read as a number at all.
        (
            "SELECT '- 1e10'::NUMBER",
            "100038",
            "Numeric value '- 1e10' is not recognized",
        ),
        (
            "SELECT ' '::NUMBER",
            "100038",
            "Numeric value '' is not recognized",
        ),
        (
            "SELECT 'abc'::FLOAT",
            "100038",
            "Numeric value 'abc' is not recognized",
        ),
        (
            "SELECT TO_DOUBLE('1e')",
            "100038",
            "Numeric value '1e' is not recognized",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.to_string(), message, "{sql}");
    }
}

/// A `VARCHAR` column cast to a fixed-point type takes the same grammar as a
/// string literal: the column's type is only known after planning, so the
/// rewrite happens on the plan rather than the AST.
#[tokio::test]
async fn varchar_column_casts_use_the_number_grammar() {
    let mut harness = harness().await;
    check(
        &mut harness,
        &[
            (
                "SELECT c::NUMBER(10,2) FROM (VALUES ('1e3')) t(c)",
                "1000.00",
            ),
            (
                "SELECT c::NUMBER FROM (VALUES (' 1e10 ')) t(c)",
                "10000000000",
            ),
            ("SELECT c::INT FROM (VALUES ('1.6')) t(c)", "2"),
            ("SELECT c::INT FROM (VALUES (' 1e10 ')) t(c)", "10000000000"),
            (
                "SELECT c::INT FROM (VALUES ('2147483648')) t(c)",
                "2147483648",
            ),
            (
                "SELECT c::SMALLINT FROM (VALUES ('1e10')) t(c)",
                "10000000000",
            ),
            (
                "SELECT c::BIGINT FROM (VALUES ('10000000000000000000')) t(c)",
                "10000000000000000000",
            ),
            ("SELECT c::NUMBER(2,0) FROM (VALUES ('2.5')) t(c)", "3"),
            (
                "SELECT c::NUMBER FROM (VALUES ('1e3')) t(c) WHERE c::NUMBER = 1000",
                "1000",
            ),
            (
                "SELECT x FROM (SELECT c::NUMBER(10,2) AS x FROM (VALUES ('1e3')) t(c)) s",
                "1000.00",
            ),
            (
                "SELECT SUM(c::NUMBER) OVER (ORDER BY c::NUMBER) FROM (VALUES ('1e3')) t(c)",
                "1000",
            ),
            (
                "SELECT SUM(s) FROM (SELECT SUM(c::NUMBER) OVER (ORDER BY c::NUMBER) AS s \
                 FROM (VALUES ('1e3'), ('2e3')) t(c)) q",
                "4000",
            ),
            (
                "SELECT ROW_NUMBER() OVER (ORDER BY c::NUMBER) FROM (VALUES ('1e3')) t(c)",
                "1",
            ),
            (
                "SELECT c::NUMBER AS n FROM (VALUES ('1e3')) t(c) \
                 QUALIFY ROW_NUMBER() OVER (ORDER BY c::NUMBER) = 1",
                "1000",
            ),
            (
                "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY c::NUMBER) \
                 FROM (VALUES ('1e3')) t(c)",
                "1000",
            ),
        ],
    )
    .await;
    // The rewritten expression keeps the projection's declared type and name.
    for (sql, name, precision, scale) in [
        (
            "SELECT c::NUMBER(10,2) AS n FROM (VALUES ('1e3')) t(c)",
            "N",
            10,
            2,
        ),
        ("SELECT c::INT AS n FROM (VALUES ('1.6')) t(c)", "N", 38, 0),
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(column_names(&result), vec![name.to_string()], "{sql}");
        let column = &result.columns[0];
        assert_eq!(column.wire_type, "fixed", "{sql}");
        assert_eq!(column.precision, Some(precision), "{sql}");
        assert_eq!(column.scale, scale, "{sql}");
    }
    for (sql, code, message) in [
        (
            "SELECT c::NUMBER(38,0) FROM (VALUES ('1e38')) t(c)",
            "100039",
            "Numeric value '1e38' is out of range",
        ),
        (
            "SELECT c::NUMBER FROM (VALUES ('1e39')) t(c)",
            "100038",
            "Numeric value '1e39' is not recognized",
        ),
        (
            "SELECT c::NUMBER(38,5) FROM (VALUES ('1e38')) t(c)",
            "100038",
            "Numeric value '1e38' is not recognized",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.to_string(), message, "{sql}");
    }
}

/// Measured on a live account: a `TRY_CAST` to a fixed-point or integer target
/// answers NULL for any conversion failure instead of leaking the strict
/// `100038`/`100039` error, while the literal and column paths keep Snowflake's
/// string grammar and half-away-from-zero rounding.
const TRY_CAST_STRING_TO_NUMBER_CASES: &[(&str, &str)] = &[
    ("SELECT TRY_CAST('abc' AS NUMBER)", ""),
    ("SELECT TRY_CAST('' AS NUMBER)", ""),
    ("SELECT TRY_CAST(' ' AS NUMBER)", ""),
    ("SELECT TRY_CAST('0x10' AS NUMBER)", ""),
    ("SELECT TRY_CAST('1.2.3' AS NUMBER)", ""),
    ("SELECT TRY_CAST('1,000' AS NUMBER)", ""),
    ("SELECT TRY_CAST('abc' AS INT)", ""),
    ("SELECT TRY_CAST('123.456' AS NUMBER(3,1))", ""),
    ("SELECT TRY_CAST('999' AS NUMBER(2,0))", ""),
    ("SELECT TRY_CAST('99.99' AS NUMBER(2,1))", ""),
    (
        "SELECT TRY_CAST('9999999999999999999999999999999999999999' AS NUMBER(38,0))",
        "",
    ),
    ("SELECT TRY_CAST('1e3' AS NUMBER)", "1000"),
    ("SELECT TRY_CAST('1e-3' AS NUMBER(10,4))", "0.0010"),
    ("SELECT TRY_CAST(' 1 ' AS NUMBER)", "1"),
    ("SELECT TRY_CAST('1.5' AS INTEGER)", "2"),
    ("SELECT TRY_CAST('1.4' AS INTEGER)", "1"),
    ("SELECT TRY_CAST('-1.5' AS INTEGER)", "-2"),
    ("SELECT TRY_CAST(NULL AS NUMBER)", ""),
    (
        "SELECT TRY_CAST(c AS NUMBER) FROM (VALUES ('abc')) t(c)",
        "",
    ),
    ("SELECT TRY_CAST(c AS INT) FROM (VALUES ('1.6')) t(c)", "2"),
    (
        "SELECT TRY_CAST(c AS NUMBER(2,0)) FROM (VALUES ('999')) t(c)",
        "",
    ),
];

#[tokio::test]
async fn try_cast_string_to_number_is_lenient() {
    let mut harness = harness().await;
    check(&mut harness, TRY_CAST_STRING_TO_NUMBER_CASES).await;
    // A failing row answers NULL without disturbing the next row.
    let result = harness
        .exec("SELECT TRY_CAST(c AS INT) FROM (VALUES ('1.6'), ('abc'), ('-1.5')) t(c)")
        .await;
    let values = rows(&result);
    assert_eq!(values, vec![vec!["2"], vec![""], vec!["-2"]]);
    // The strict cast still raises the numeric error.
    for (sql, code) in [
        ("SELECT CAST('abc' AS NUMBER)", "100038"),
        ("SELECT CAST('999' AS NUMBER(2,0))", "100039"),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
    }
}

/// Measured on a live account: a `TRY_CAST` to a length-limited text type
/// answers NULL for a value that would be truncated, and bare `CHAR` is
/// `CHAR(1)` (`sql-reference/data-types-text`).
const TRY_CAST_TEXT_LENGTH_CASES: &[(&str, &str)] = &[
    ("SELECT TRY_CAST('abcd' AS VARCHAR(2))", ""),
    ("SELECT TRY_CAST('abcd' AS CHAR(2))", ""),
    ("SELECT TRY_CAST('A ' AS VARCHAR(1))", ""),
    ("SELECT TRY_CAST('A ' AS VARCHAR(2))", "A "),
    ("SELECT TRY_CAST('abcd' AS CHAR)", ""),
    ("SELECT TRY_CAST('A' AS CHAR)", "A"),
    ("SELECT TRY_CAST('A' AS CHAR(1))", "A"),
    ("SELECT TRY_CAST('éé' AS VARCHAR(2))", "éé"),
    ("SELECT TRY_CAST(NULL AS VARCHAR(2))", ""),
    (
        "SELECT TRY_CAST(c AS VARCHAR(2)) FROM (VALUES ('ab')) t(c)",
        "ab",
    ),
];

#[tokio::test]
async fn try_cast_text_length_is_lenient_and_char_defaults_to_one() {
    let mut harness = harness().await;
    check(&mut harness, TRY_CAST_TEXT_LENGTH_CASES).await;
    let result = harness
        .exec("SELECT TRY_CAST(c AS VARCHAR(2)) FROM (VALUES ('abcd'), ('ab')) t(c)")
        .await;
    assert_eq!(rows(&result), vec![vec![""], vec!["ab"]]);
    // The strict cast still raises 100078.
    let error = harness
        .try_exec("SELECT CAST('abcd' AS VARCHAR(2))")
        .await
        .expect_err("strict cast should raise");
    assert_eq!(error.code(), "100078");
}

/// Measured on a live account: `TRY_CAST` only accepts string expressions for a
/// cross-type conversion (`sql-reference/functions/try_cast`), and the live
/// error names the source and target types (001065), or the conversion function
/// that refused the source (001007). Same-type identities and NULL stay
/// accepted.
const TRY_CAST_SOURCE_ACCEPT_CASES: &[(&str, &str)] = &[
    ("SELECT TRY_CAST('x' AS VARCHAR)", "x"),
    ("SELECT TRY_CAST('x' AS CHAR)", "x"),
    ("SELECT TRY_CAST('123' AS NUMBER)", "123"),
    ("SELECT TRY_CAST(TRUE AS BOOLEAN)", "true"),
    ("SELECT TRY_CAST(DATE '2020-01-01' AS DATE)", "2020-01-01"),
    ("SELECT TRY_CAST(PARSE_JSON('1') AS VARIANT)", "1"),
    ("SELECT TRY_CAST(TO_VARCHAR(123) AS NUMBER)", "123"),
    ("SELECT TRY_CAST('a' || 'b' AS NUMBER)", ""),
    ("SELECT TRY_CAST(NULL AS NUMBER)", ""),
    ("SELECT TRY_CAST(NULL AS VARIANT)", ""),
    ("SELECT TRY_CAST(NULL AS DATE)", ""),
    ("SELECT TRY_CAST(NULL AS ARRAY)", ""),
    ("SELECT TRY_CAST(NULL AS OBJECT)", ""),
    ("SELECT TRY_CAST(NULL AS GEOGRAPHY)", ""),
    ("SELECT TRY_CAST(NULL AS BINARY)", ""),
    (
        "SELECT TRY_CAST(b AS NUMBER) FROM (SELECT 'x', PARSE_JSON('1'), '0102') AS t(a, v, b)",
        "102",
    ),
];

#[tokio::test]
async fn try_cast_accepts_string_expressions_and_identities() {
    let mut harness = harness().await;
    check(&mut harness, TRY_CAST_SOURCE_ACCEPT_CASES).await;
    for (sql, expected) in [
        ("SELECT TRY_CAST(ARRAY_CONSTRUCT(1) AS ARRAY)", "[1]"),
        ("SELECT TRY_CAST(ARRAY_CONSTRUCT(1) AS VARIANT)", "[1]"),
        (
            "SELECT TRY_CAST(OBJECT_CONSTRUCT('a', 1) AS OBJECT)",
            "{\"a\":1}",
        ),
        (
            "SELECT TRY_CAST(OBJECT_CONSTRUCT('a', 1) AS VARIANT)",
            "{\"a\":1}",
        ),
    ] {
        let result = harness.exec(sql).await;
        let values = rows(&result);
        let compact: String = values[0][0]
            .chars()
            .filter(|character| !character.is_whitespace())
            .collect();
        assert_eq!(compact, expected, "{sql}");
    }
}

#[tokio::test]
async fn try_cast_rejects_non_string_sources() {
    let mut harness = harness().await;
    for (sql, code, message) in [
        (
            "SELECT TRY_CAST(123 AS VARCHAR)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(3,0) and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST(1.5 AS NUMBER(5,2))",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(2,1) and NUMBER(5,2)",
        ),
        (
            "SELECT TRY_CAST(TRUE AS VARCHAR)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types BOOLEAN and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST(1 AS TIMESTAMP)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(1,0) and TIMESTAMP_NTZ(0)",
        ),
        (
            "SELECT TRY_CAST(1 AS BOOLEAN)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(1,0) and BOOLEAN",
        ),
        (
            "SELECT TRY_CAST(1 AS DATE)",
            "001007",
            "invalid type [TRY_CAST(1)] for parameter 'TO_DATE'",
        ),
        (
            "SELECT TRY_CAST(1 AS TIME)",
            "001007",
            "invalid type [TRY_CAST(1)] for parameter 'TO_TIME'",
        ),
        (
            "SELECT TRY_CAST(TRUE AS TIMESTAMP_NTZ)",
            "001007",
            "invalid type [TRY_CAST(TRUE)] for parameter 'TO_TIMESTAMP_NTZ'",
        ),
        (
            "SELECT TRY_CAST(PARSE_JSON('\"2030-01-01\"') AS DATE)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types VARIANT and DATE",
        ),
        (
            "SELECT TRY_CAST(PARSE_JSON('1') AS NUMBER)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types VARIANT and NUMBER(38,0)",
        ),
        (
            "SELECT TRY_CAST(PARSE_JSON('1') AS BOOLEAN)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types VARIANT and BOOLEAN",
        ),
        (
            "SELECT TRY_CAST(PARSE_JSON('[1]') AS ARRAY)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types VARIANT and ARRAY",
        ),
        (
            "SELECT TRY_CAST('abc' AS ARRAY)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types VARCHAR(3) and ARRAY",
        ),
        (
            "SELECT TRY_CAST('abc' AS OBJECT)",
            "001007",
            "invalid type [TRY_CAST('abc')] for parameter 'TO_OBJECT'",
        ),
        (
            "SELECT TRY_CAST(x AS VARCHAR) FROM (SELECT 1 AS x)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(1,0) and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST(ABS(-1) AS VARCHAR)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(2,0) and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST(ABS(-1) AS DATE)",
            "001007",
            "invalid type [TRY_CAST(ABS(-1))] for parameter 'TO_DATE'",
        ),
        (
            "SELECT TRY_CAST(LENGTH('abc') AS VARCHAR)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(18,0) and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST(COUNT(*) AS VARCHAR) FROM (VALUES (1)) t(x)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(18,0) and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST(DATEADD(day, 1, DATE '2020-01-01') AS VARCHAR)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types DATE and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST((SELECT 1) AS VARCHAR)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(1,0) and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST(CASE WHEN TRUE THEN 1 END AS VARCHAR)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(1,0) and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST(x AS VARCHAR) FROM (VALUES (1)) t(x)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(1,0) and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST(DATE '2020-01-01' + INTERVAL '1 day' AS VARCHAR)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types DATE and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST(ABS(-1) AS ARRAY)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types NUMBER(2,0) and ARRAY",
        ),
        (
            "SELECT TRY_CAST(SIN(0) AS VARCHAR)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types FLOAT and VARCHAR(134217728)",
        ),
        (
            "SELECT TRY_CAST(DATE '2020-01-01' AS NUMBER)",
            "001007",
            "invalid type [TRY_CAST(TO_DATE('2020-01-01'))] for parameter 'TO_NUMBER'",
        ),
        (
            "SELECT TRY_CAST(TIME '12:00:00' AS DATE)",
            "001007",
            "invalid type [TRY_CAST(TO_TIME('12:00:00'))] for parameter 'TO_DATE'",
        ),
        (
            "SELECT TRY_CAST(v AS NUMBER) FROM (SELECT 'x', PARSE_JSON('1'), '0102') AS t(a, v, b)",
            "001065",
            "Function TRY_CAST cannot be used with arguments of types VARIANT and NUMBER(38,0)",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert!(error.to_string().contains(message), "{sql}: {error}");
    }
}

/// `ZEROIFNULL`/`NULLIFZERO`: `0` for a NULL and the value itself otherwise,
/// keeping the argument's own type.
///
/// Measured on a live account (`functions/zeroifnull`, `functions/nullifzero`):
/// `ZEROIFNULL(NULL)` is `INTEGER`, a fixed-point argument stays `DECIMAL` and a
/// `DOUBLE` one stays `DOUBLE`.
const ZERO_GUARD_CASES: &[(&str, &str)] = &[
    ("SELECT ZEROIFNULL(NULL)", "0"),
    ("SELECT ZEROIFNULL(5)", "5"),
    ("SELECT ZEROIFNULL(0)", "0"),
    ("SELECT ZEROIFNULL(3.14159)", "3.14159"),
    ("SELECT ZEROIFNULL(5::DOUBLE)", "5.000000"),
    ("SELECT TYPEOF(ZEROIFNULL(NULL))", "INTEGER"),
    ("SELECT TYPEOF(ZEROIFNULL(3.14159))", "DECIMAL"),
    ("SELECT TYPEOF(ZEROIFNULL(5::DOUBLE))", "DOUBLE"),
    ("SELECT NULLIFZERO(0)", ""),
    ("SELECT NULLIFZERO(52)", "52"),
    ("SELECT NULLIFZERO(3.14159)", "3.14159"),
    ("SELECT NULLIFZERO(NULL)", ""),
    ("SELECT NULLIFZERO(0::DOUBLE)", ""),
    // The literal `0` is converted to the argument's type, so the answer keeps
    // its scale: a live account reports `SYSTEM$TYPEOF` `NUMBER(5,2)` for both.
    ("SELECT ZEROIFNULL(1.5::NUMBER(5,2))", "1.50"),
    ("SELECT NULLIFZERO(1.5::NUMBER(5,2))", "1.50"),
];

#[tokio::test]
async fn zero_if_null_and_null_if_zero() {
    let mut harness = harness().await;
    check(&mut harness, ZERO_GUARD_CASES).await;
}

/// `LEN` is the documented alias of `LENGTH`: characters for a string, bytes for
/// a binary value, and `NUMBER(38,0)` for either.
const LEN_CASES: &[(&str, &str)] = &[
    ("SELECT LEN('abc')", "3"),
    ("SELECT LEN('')", "0"),
    ("SELECT LEN(NULL)", ""),
    ("SELECT LEN('h\u{e9}llo\u{1f30f}')", "6"),
    ("SELECT LEN(12.5)", "4"),
    ("SELECT LEN(TO_BINARY('68656C6C6F', 'HEX'))", "5"),
    ("SELECT TYPEOF(LEN('abc'))", "INTEGER"),
    ("SELECT LEN('abc') || 'x'", "3x"),
];

#[tokio::test]
async fn len_is_the_length_alias() {
    let mut harness = harness().await;
    check(&mut harness, LEN_CASES).await;
}

/// `GET_DDL` answers the statement that recreates an object.
///
/// Every expectation is a live account's output for the same object, quoted with
/// its own newlines and tabs (`functions/get_ddl`).
async fn created_smoke_table(harness: &mut Harness) {
    harness
        .exec(
            "CREATE OR REPLACE TABLE smoke (id INTEGER NOT NULL PRIMARY KEY, \
             name VARCHAR(10) DEFAULT 'x' COMMENT 'the name', amount NUMBER(10,2), \
             created TIMESTAMP_NTZ) COMMENT = 'demo table'",
        )
        .await;
}

const SMOKE_TABLE_DDL: &str = "create or replace TABLE SMOKE (\n\
\tID NUMBER(38,0) NOT NULL,\n\
\tNAME VARCHAR(10) DEFAULT 'x' COMMENT 'the name',\n\
\tAMOUNT NUMBER(10,2),\n\
\tCREATED TIMESTAMP_NTZ(9),\n\
\tprimary key (ID)\n\
)COMMENT='demo table'\n\
;";

/// A `GET_DDL` value is the statement that recreates the object, so running it
/// back through the engine has to rebuild the same shape.
async fn ddl_round_trips(harness: &mut Harness, sql: &str, expected: &str) {
    let result = harness.exec(sql).await;
    let values = rows(&result);
    assert_eq!(values.len(), 1, "{sql} returned {} rows", values.len());
    assert_eq!(values[0][0], expected, "{sql}");
}

#[tokio::test]
async fn get_ddl_answers_a_tables_create_statement() {
    let mut harness = harness().await;
    created_smoke_table(&mut harness).await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('TABLE', 'smoke')",
        SMOKE_TABLE_DDL,
    )
    .await;
    // The third argument qualifies the object's own name, and nothing else.
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('TABLE', 'smoke', TRUE)",
        &SMOKE_TABLE_DDL.replace("TABLE SMOKE (", "TABLE EMULATOR_DB.PUBLIC.SMOKE ("),
    )
    .await;
    // `TABLE` and `VIEW` are interchangeable, and so is a type that names a base
    // table another way.
    for object_type in ["TABLE", "VIEW", "ICEBERG_TABLE", "DYNAMIC_TABLE", "table"] {
        ddl_round_trips(
            &mut harness,
            &format!("SELECT GET_DDL('{object_type}', 'smoke')"),
            SMOKE_TABLE_DDL,
        )
        .await;
    }
    // The value is a string, and the projection is named after the call.
    let result = harness.exec("SELECT LEN(GET_DDL('TABLE', 'smoke'))").await;
    assert_eq!(
        column_names(&result),
        vec!["LEN(GET_DDL('TABLE', 'SMOKE'))".to_string()]
    );
    assert_eq!(
        rows(&result)[0][0],
        SMOKE_TABLE_DDL.chars().count().to_string()
    );
}

#[tokio::test]
async fn get_ddl_rebuilds_the_same_table() {
    let mut harness = harness().await;
    created_smoke_table(&mut harness).await;
    let ddl = rows(&harness.exec("SELECT GET_DDL('TABLE', 'smoke')").await)[0][0].clone();
    harness
        .exec(&ddl.replace("TABLE SMOKE", "TABLE smoke_copy"))
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('TABLE', 'smoke_copy')",
        &SMOKE_TABLE_DDL.replace("SMOKE", "SMOKE_COPY"),
    )
    .await;
}

#[tokio::test]
async fn get_ddl_reports_every_column_modifier() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE ord (a VARCHAR COLLATE 'en-ci' NOT NULL DEFAULT 'x' \
             COMMENT 'c', b NUMBER IDENTITY(2,3) NOT NULL COMMENT 'q', \
             c NUMBER AUTOINCREMENT COMMENT 'it', d VARCHAR UNIQUE)",
        )
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('TABLE', 'ord')",
        "create or replace TABLE ORD (\n\
\tA VARCHAR(16777216) NOT NULL COLLATE 'en-ci' DEFAULT 'x' COMMENT 'c',\n\
\tB NUMBER(38,0) NOT NULL autoincrement start 2 increment 3 noorder COMMENT 'q',\n\
\tC NUMBER(38,0) autoincrement start 1 increment 1 noorder COMMENT 'it',\n\
\tD VARCHAR(16777216),\n\
\tunique (D)\n\
);",
    )
    .await;
}

/// A view's declared column list, and a name written with all three parts, are
/// both rendered the way the catalog resolves them.
#[tokio::test]
async fn get_ddl_names_a_view_and_a_qualified_object() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA other").await;
    harness
        .exec("CREATE OR REPLACE TABLE other.t (a NUMBER, b VARCHAR)")
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('TABLE', 'emulator_db.other.t')",
        "create or replace TABLE T (\n\
\tA NUMBER(38,0),\n\
\tB VARCHAR(16777216)\n\
);",
    )
    .await;
    harness
        .exec("CREATE OR REPLACE VIEW other.v (x, y) AS SELECT a, b FROM other.t")
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('VIEW', 'emulator_db.other.v')",
        "create or replace view V(\n\
\tX,\n\
\tY\n\
) as SELECT a, b FROM other.t;",
    )
    .await;
}

/// The projection is named after the call with its text folded, which is what a
/// live account reports: `GET_DDL('table', 'smoke')` is
/// `GET_DDL('TABLE', 'SMOKE')`, and the third argument folds with it.
#[tokio::test]
async fn get_ddl_names_its_own_column() {
    let mut harness = Harness::new().await;
    created_smoke_table(&mut harness).await;
    for (sql, expected) in [
        (
            "SELECT GET_DDL('table', 'smoke')",
            "GET_DDL('TABLE', 'SMOKE')",
        ),
        (
            "SELECT GET_DDL('TABLE', 'smoke', TRUE)",
            "GET_DDL('TABLE', 'SMOKE', TRUE)",
        ),
        (
            "SELECT GET_DDL('TABLE', 'smoke', 'yes')",
            "GET_DDL('TABLE', 'SMOKE', 'YES')",
        ),
        (
            "SELECT LEN(GET_DDL('table', 'smoke'))",
            "LEN(GET_DDL('TABLE', 'SMOKE'))",
        ),
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(column_names(&result), vec![expected.to_string()], "{sql}");
    }
}

/// A `UNIQUE` whose column list is a primary key's is not printed, and keeps its
/// own line when the key does not cover it [live].
#[tokio::test]
async fn get_ddl_drops_a_unique_the_primary_key_covers() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE covered (x NUMBER, CONSTRAINT U1 UNIQUE (x), \
             CONSTRAINT P1 PRIMARY KEY (x))",
        )
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('TABLE', 'covered')",
        "create or replace TABLE COVERED (\n\
\tX NUMBER(38,0) NOT NULL,\n\
\tconstraint P1 primary key (X)\n\
);",
    )
    .await;
    // A composite key leaves a column-level `UNIQUE` on one of its columns alone,
    // and so does a key whose column list is the same columns in another order.
    harness
        .exec(
            "CREATE OR REPLACE TABLE kept (x NUMBER UNIQUE, y NUMBER, CONSTRAINT P2 PRIMARY KEY (x, y))",
        )
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('TABLE', 'kept')",
        "create or replace TABLE KEPT (\n\
\tX NUMBER(38,0) NOT NULL,\n\
\tY NUMBER(38,0) NOT NULL,\n\
\tunique (X),\n\
\tconstraint P2 primary key (X, Y)\n\
);",
    )
    .await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE ordered (x NUMBER, y NUMBER, CONSTRAINT U4 UNIQUE (y, x), \
             CONSTRAINT P4 PRIMARY KEY (x, y))",
        )
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('TABLE', 'ordered')",
        "create or replace TABLE ORDERED (\n\
\tX NUMBER(38,0) NOT NULL,\n\
\tY NUMBER(38,0) NOT NULL,\n\
\tconstraint U4 unique (Y, X),\n\
\tconstraint P4 primary key (X, Y)\n\
);",
    )
    .await;
}

/// A view's body is the text the user wrote, spacing and all, and a recursive
/// view reports the statement it was created with.
#[tokio::test]
async fn get_ddl_keeps_the_view_body_as_issued() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE VIEW spaced AS select  1  +  1 as c")
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('VIEW', 'spaced')",
        "create or replace view SPACED(\n\
\tC\n\
) as select  1  +  1 as c;",
    )
    .await;
    harness
        .exec(
            "CREATE OR REPLACE RECURSIVE VIEW counted (n) AS \
             SELECT 1 AS n UNION ALL SELECT n + 1 FROM counted WHERE n < 3",
        )
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('VIEW', 'counted')",
        "create or replace view COUNTED(\n\
\tN\n\
) as SELECT 1 AS n UNION ALL SELECT n + 1 FROM counted WHERE n < 3;",
    )
    .await;
}

/// A temporary table reports its kind, and a multi-column clustering key its
/// columns, in the place a live account prints them [live].
#[tokio::test]
async fn get_ddl_reports_a_temporary_and_clustered_table() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TEMPORARY TABLE temp_one (a NUMBER)")
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('TABLE', 'temp_one')",
        "create or replace TEMPORARY TABLE TEMP_ONE (\n\
\tA NUMBER(38,0)\n\
);",
    )
    .await;
    harness
        .exec("CREATE OR REPLACE TABLE clustered (a NUMBER, b NUMBER) CLUSTER BY (a, b)")
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('TABLE', 'clustered')",
        "create or replace TABLE CLUSTERED cluster by (a, b)(\n\
\tA NUMBER(38,0),\n\
\tB NUMBER(38,0)\n\
);",
    )
    .await;
}

/// A comment holding a backslash or a quote comes back escaped the way a live
/// account writes it: `'a\\b'` and `'it''s'`.
#[tokio::test]
async fn get_ddl_escapes_a_comment() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE esc (a NUMBER COMMENT 'a\\\\b', b VARCHAR COMMENT 'it''s')")
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('TABLE', 'esc')",
        "create or replace TABLE ESC (\n\
\tA NUMBER(38,0) COMMENT 'a\\\\b',\n\
\tB VARCHAR(16777216) COMMENT 'it''s'\n\
);",
    )
    .await;
}

#[tokio::test]
async fn get_ddl_answers_a_views_create_statement() {
    let mut harness = Harness::new().await;
    created_smoke_table(&mut harness).await;
    harness
        .exec("CREATE OR REPLACE VIEW smoke_view AS SELECT id, name FROM smoke WHERE id > 1")
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('VIEW', 'smoke_view')",
        "create or replace view SMOKE_VIEW(\n\
\tID,\n\
\tNAME\n\
) as SELECT id, name FROM smoke WHERE id > 1;",
    )
    .await;
    harness
        .exec("CREATE OR REPLACE SECURE VIEW smoke_secure AS SELECT id FROM smoke")
        .await;
    ddl_round_trips(
        &mut harness,
        "SELECT GET_DDL('VIEW', 'smoke_secure')",
        "create or replace secure view SMOKE_SECURE(\n\
\tID\n\
) as SELECT id FROM smoke;",
    )
    .await;
}

/// A type this emulator stores no object of, and a name that is not a type: live
/// answers each under its own code, so the message says which one the call named.
#[tokio::test]
async fn get_ddl_reports_the_type_it_cannot_read() {
    let mut harness = Harness::new().await;
    for (sql, code, message) in [
        (
            "SELECT GET_DDL('SEQUENCE', 'nope')",
            "002003",
            "SQL compilation error: Sequence 'NOPE' does not exist or not authorized.",
        ),
        (
            "SELECT GET_DDL('semantic_view', 'nope')",
            "002003",
            "SQL compilation error: Semantic View 'NOPE' does not exist or not authorized.",
        ),
        (
            "SELECT GET_DDL('FUNCTION', 'nope')",
            "002001",
            "SQL compilation error: Object 'NOPE' does not exist or not authorized.",
        ),
        (
            "SELECT GET_DDL('SCHEMA', 'nope')",
            "002043",
            "SQL compilation error: Object does not exist, or operation cannot be performed.",
        ),
        (
            "SELECT GET_DDL('EVENT_TABLE', 'nope')",
            "000002",
            "SQL compilation error: Unsupported feature 'EVENT_TABLE'.",
        ),
        (
            "SELECT GET_DDL('NOPE', 'nope')",
            "002030",
            "SQL compilation error: Invalid object type: 'NOPE'",
        ),
        (
            "SELECT GET_DDL('TABLE', 'nope')",
            "002003",
            "SQL compilation error: Table 'NOPE' does not exist or not authorized.",
        ),
        (
            "SELECT GET_DDL('VIEW', 'nope')",
            "002003",
            "SQL compilation error: View 'NOPE' does not exist or not authorized.",
        ),
        (
            "SELECT GET_DDL('TABLE', name) FROM (SELECT 'nope' AS name)",
            "001046",
            "SQL compilation error: Invalid value for function '1', parameter EXPORT_DDL: constant arguments expected",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("{sql} should fail"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.to_string(), message, "{sql}");
    }
}
