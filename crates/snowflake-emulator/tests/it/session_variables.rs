//! Session (SQL) variables: `SET`, `UNSET`, `SHOW VARIABLES`, `$name`,
//! `IDENTIFIER()`/`TABLE()`, and `GETVARIABLE`.
//!
//! <https://docs.snowflake.com/en/sql-reference/session-variables>
//!
//! Everything here is engine-level behaviour. The wire shape (`SHOW VARIABLES`
//! column types, a variable surviving in one connection and not another, login
//! `session_parameters`) is in `tests/connector/test_session_variables.py`.

use crate::common::{Harness, column_names, rows};

/// The `value` of the single cell a query returns.
async fn value(harness: &mut Harness, sql: &str) -> String {
    let result = harness.exec(sql).await;
    let rows = rows(&result);
    assert_eq!(rows.len(), 1, "{sql} should return one row");
    assert_eq!(rows[0].len(), 1, "{sql} should return one column");
    rows[0][0].clone()
}

/// The error text of a statement that must fail.
async fn error(harness: &mut Harness, sql: &str) -> String {
    harness
        .try_exec(sql)
        .await
        .err()
        .unwrap_or_else(|| panic!("{sql} should fail"))
        .to_string()
}

#[tokio::test]
async fn a_variable_keeps_the_type_of_its_expression() {
    let mut harness = Harness::new().await;
    // "The data type of the variable is derived from the data type of the result
    // of the evaluated expression" (`sql-reference/sql/set`).
    harness.exec("SET fixed_variable = 10").await;
    assert_eq!(value(&mut harness, "SELECT $fixed_variable").await, "10");
    // Arithmetic on `$name` is arithmetic on the value, not on text.
    assert_eq!(
        value(&mut harness, "SELECT $fixed_variable + 1").await,
        "11"
    );
    assert_eq!(
        value(&mut harness, "SELECT $fixed_variable * 2").await,
        "20"
    );

    harness.exec("SET text_variable = 'example'").await;
    assert_eq!(
        value(&mut harness, "SELECT $text_variable").await,
        "example"
    );
    assert_eq!(
        value(&mut harness, "SELECT LENGTH($text_variable)").await,
        "7"
    );

    harness.exec("SET boolean_variable = TRUE").await;
    assert_eq!(
        value(&mut harness, "SELECT $boolean_variable AND FALSE").await,
        "false"
    );

    harness.exec("SET date_variable = '2024-01-02'::DATE").await;
    assert_eq!(
        value(&mut harness, "SELECT TO_VARCHAR($date_variable)").await,
        "2024-01-02"
    );
    // A DATE variable stays a date, so date arithmetic applies.
    assert_eq!(
        value(&mut harness, "SELECT TO_VARCHAR($date_variable + 1)").await,
        "2024-01-03"
    );
}

#[tokio::test]
async fn a_variable_is_referenced_with_a_dollar_and_is_case_insensitive() {
    let mut harness = Harness::new().await;
    harness.exec("SET My_Variable = 7").await;
    // "Variables are globally identified using case-insensitive names", and the
    // `$` notation "works with either uppercase or lowercase variable names".
    assert_eq!(value(&mut harness, "SELECT $my_variable").await, "7");
    assert_eq!(value(&mut harness, "SELECT $MY_VARIABLE").await, "7");
    // The name is an identifier: `SHOW VARIABLES` reports it upper-cased.
    let shown = rows(&harness.exec("SHOW VARIABLES").await);
    assert_eq!(shown[0][3], "MY_VARIABLE");
    assert_eq!(shown[0][4], "7");
    assert_eq!(shown[0][5], "fixed");
}

#[tokio::test]
async fn a_numeric_dollar_reference_is_still_a_column_position() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE position_table (a INTEGER, b INTEGER)")
        .await;
    harness
        .exec("INSERT INTO position_table VALUES (1, 2)")
        .await;
    // `$1` is the first column of the FROM clause, not variable `1`.
    assert_eq!(
        rows(&harness.exec("SELECT $2, $1 FROM position_table").await),
        vec![vec!["2".to_string(), "1".to_string()]]
    );
}

#[tokio::test]
async fn an_undefined_variable_is_an_error() {
    let mut harness = Harness::new().await;
    assert_eq!(
        error(&mut harness, "SELECT $missing").await,
        "Session variable '$missing' does not exist."
    );
}

#[tokio::test]
async fn multiple_variables_are_evaluated_before_any_is_assigned() {
    let mut harness = Harness::new().await;
    harness.exec("SET (lo, hi) = (40, 70)").await;
    assert_eq!(value(&mut harness, "SELECT $lo").await, "40");
    assert_eq!(value(&mut harness, "SELECT $hi").await, "70");

    // The documented example: `max` is set from the *old* value of `min`.
    harness.exec("SET (lo, hi) = (50, 2 * $lo)").await;
    assert_eq!(value(&mut harness, "SELECT $lo").await, "50");
    assert_eq!(value(&mut harness, "SELECT $hi").await, "80");

    // A value can be a query (`SET n = (SELECT …)`).
    harness
        .exec("SET counted = (SELECT COUNT(*) FROM (SELECT 1 UNION ALL SELECT 2))")
        .await;
    assert_eq!(value(&mut harness, "SELECT $counted").await, "2");
}

#[tokio::test]
async fn a_mismatched_assignment_lists_are_rejected() {
    let mut harness = Harness::new().await;
    // "The number of expressions must match the number of variables to
    // initialize" (`sql-reference/sql/set`).
    assert_eq!(
        error(&mut harness, "SET (one, two) = (1)").await,
        "SET defines 2 variable(s) but 1 value(s) were given"
    );
}

#[tokio::test]
async fn unset_drops_the_variable() {
    let mut harness = Harness::new().await;
    harness.exec("SET first = 1").await;
    harness.exec("SET second = 2").await;
    harness.exec("UNSET first, second").await;
    assert!(rows(&harness.exec("SHOW VARIABLES").await).is_empty());
    assert_eq!(
        error(&mut harness, "SELECT $first").await,
        "Session variable '$first' does not exist."
    );
    // Dropping a name that is not set changes nothing.
    harness.exec("UNSET never_set").await;
    assert_eq!(
        error(&mut harness, "UNSET (bad name)").await,
        "UNSET expects a comma-separated list of variable names, found '(bad name)'"
    );
}

#[tokio::test]
async fn show_variables_filters_case_insensitively_and_lists_by_name() {
    let mut harness = Harness::new().await;
    harness.exec("SET zebra = 1").await;
    harness.exec("SET alpha = 'a'").await;
    harness.exec("SET beta = TRUE").await;

    let all = harness.exec("SHOW VARIABLES").await;
    assert_eq!(
        column_names(&all),
        // Snowflake's own labels, lower-case: "the output column names for SHOW
        // commands are in lowercase", which is why the doc example is
        // `SELECT "value"` (`sql-reference/sql/show-variables`).
        vec![
            "session_id",
            "created_on",
            "updated_on",
            "name",
            "value",
            "type",
            "comment",
        ]
    );
    // The rows are in name order, as Snowflake's output is.
    let names = rows(&all)
        .into_iter()
        .map(|row| row[3].clone())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["ALPHA", "BETA", "ZEBRA"]);

    let filtered = rows(&harness.exec("SHOW VARIABLES LIKE 'B%'").await);
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0][3], "BETA");
    // "The filter uses case-insensitive pattern matching".
    let lowercase = rows(&harness.exec("SHOW VARIABLES LIKE 'b%'").await);
    assert_eq!(lowercase.len(), 1);
    assert_eq!(lowercase[0][3], "BETA");
    // `comment` is empty for a SQL variable.
    assert_eq!(filtered[0][6], "");
}

#[tokio::test]
async fn identifier_and_table_take_a_literal_or_a_variable() {
    let mut harness = Harness::new().await;
    harness.exec("SET table_name = 'identified_table'").await;
    harness
        .exec("CREATE TABLE IDENTIFIER($table_name) (i INTEGER)")
        .await;
    harness
        .exec("INSERT INTO IDENTIFIER($table_name) (i) VALUES (42)")
        .await;
    assert_eq!(
        value(&mut harness, "SELECT i FROM IDENTIFIER($table_name)").await,
        "42"
    );
    // `TABLE(x)` is documented as a synonym in a FROM clause.
    assert_eq!(
        value(&mut harness, "SELECT i FROM TABLE($table_name)").await,
        "42"
    );
    harness.exec("DROP TABLE IDENTIFIER($table_name)").await;
    assert!(
        harness
            .try_exec("SELECT * FROM identified_table")
            .await
            .is_err()
    );

    // The argument can be a fully-qualified name, or a quoted one.
    harness
        .exec("CREATE OR REPLACE TABLE quote_target (i INTEGER)")
        .await;
    assert_eq!(
        value(
            &mut harness,
            "SELECT COUNT(*) FROM IDENTIFIER('emulator_db.public.quote_target')"
        )
        .await,
        "0"
    );
    assert_eq!(
        value(
            &mut harness,
            "SELECT COUNT(*) FROM IDENTIFIER('\"quote_target\"')"
        )
        .await,
        "0"
    );
}

#[tokio::test]
async fn getvariable_reads_verbatim_and_returns_null_on_a_miss() {
    let mut harness = Harness::new().await;
    harness.exec("SET var_artist_name = 'Jackson Browne'").await;
    // "You must specify the name in uppercase letters": the lowercase spelling is
    // a miss, and a miss is NULL.
    assert_eq!(
        value(&mut harness, "SELECT GETVARIABLE('VAR_ARTIST_NAME')").await,
        "Jackson Browne"
    );
    // A miss is NULL, which the harness renders as the empty string.
    assert_eq!(
        value(&mut harness, "SELECT GETVARIABLE('var_artist_name')").await,
        ""
    );
    // The return type is VARCHAR, so a number comes back as text.
    harness.exec("SET countable = 40").await;
    assert_eq!(
        value(&mut harness, "SELECT GETVARIABLE('COUNTABLE')").await,
        "40"
    );
    assert_eq!(
        error(&mut harness, "SELECT GETVARIABLE(1)").await,
        "GETVARIABLE expects a string literal variable name"
    );
}

#[tokio::test]
async fn set_also_spells_a_session_parameter() {
    let mut harness = Harness::new().await;
    // `SET TIMEZONE = …` is the short form the docs use for
    // `ALTER SESSION SET TIMEZONE = …`; it sets the parameter, not a variable.
    harness.exec("SET TIMEZONE = 'UTC'").await;
    assert!(rows(&harness.exec("SHOW VARIABLES").await).is_empty());
    assert_eq!(
        value(
            &mut harness,
            "SELECT TO_VARCHAR('2024-01-02 03:04:05'::TIMESTAMP_NTZ)"
        )
        .await,
        "2024-01-02 03:04:05.000"
    );
}

#[tokio::test]
async fn an_unimplemented_session_parameter_is_reported() {
    let mut harness = Harness::new().await;
    // Silence would be worse than an error: the client would believe the
    // parameter took effect.
    assert_eq!(
        error(
            &mut harness,
            "ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 60"
        )
        .await,
        "Unsupported feature: the session parameter STATEMENT_TIMEOUT_IN_SECONDS is not implemented"
    );
    assert_eq!(
        error(&mut harness, "ALTER SESSION UNSET QUERY_TAG").await,
        "Unsupported feature: the session parameter QUERY_TAG is not implemented"
    );
    // The implemented ones still work, and `UNSET` restores the default.
    harness
        .exec("ALTER SESSION SET WEEK_OF_YEAR_POLICY = 1")
        .await;
    harness
        .exec("ALTER SESSION UNSET WEEK_OF_YEAR_POLICY")
        .await;
    assert_eq!(
        value(&mut harness, "SELECT WEEKOFYEAR('2024-01-01'::DATE)").await,
        "1"
    );
}

/// `ALTER SESSION UNSET` restores a date/time format parameter to `AUTO`.
///
/// Live resets it and reads the default spellings again; the input formats reset
/// to `AUTO`, which is not a format picture and must not be validated as one.
#[tokio::test]
async fn unsetting_a_format_parameter_restores_auto() {
    let mut harness = Harness::new().await;
    harness
        .exec("ALTER SESSION SET TIMESTAMP_INPUT_FORMAT = 'YYYY/MM/DD HH24:MI:SS'")
        .await;
    assert!(
        harness
            .try_exec("SELECT TO_TIMESTAMP_NTZ('2024-01-01 00:00:00')")
            .await
            .is_err(),
        "the format should still be in force"
    );
    harness
        .exec("ALTER SESSION UNSET TIMESTAMP_INPUT_FORMAT")
        .await;
    assert_eq!(
        value(
            &mut harness,
            "SELECT TO_VARCHAR(TO_TIMESTAMP_NTZ('2024-01-01 00:00:00'))"
        )
        .await,
        "2024-01-01 00:00:00.000"
    );
    // An output format resets to the documented default picture as well.
    harness
        .exec("ALTER SESSION SET DATE_OUTPUT_FORMAT = 'DD-MON-YYYY'")
        .await;
    harness.exec("ALTER SESSION UNSET DATE_OUTPUT_FORMAT").await;
    assert_eq!(
        value(&mut harness, "SELECT TO_VARCHAR('2024-01-31'::DATE)").await,
        "2024-01-31"
    );
}

#[tokio::test]
async fn schema_variables_are_not_implemented() {
    let mut harness = Harness::new().await;
    assert_eq!(
        error(&mut harness, "SET emulator_db.public.name = 1").await,
        "Unsupported feature: schema variables (`emulator_db.public.name`) are not implemented"
    );
}

#[tokio::test]
async fn variables_do_not_leak_between_statements_text_rewrites() {
    let mut harness = Harness::new().await;
    // The value is substituted after parsing, so a value that looks like syntax
    // is still a value: this must not comment out the rest of the statement.
    harness.exec("SET comment = '-- not a comment'").await;
    assert_eq!(
        value(&mut harness, "SELECT $comment").await,
        "-- not a comment"
    );
    harness.exec("SET quoted = 'O''Brien'").await;
    assert_eq!(value(&mut harness, "SELECT $quoted").await, "O'Brien");
}

#[tokio::test]
async fn a_null_variable_is_null_not_an_empty_string() {
    let mut harness = Harness::new().await;
    harness.exec("SET null_variable = NULL").await;
    assert_eq!(
        value(&mut harness, "SELECT $null_variable IS NULL").await,
        "true"
    );
    harness.exec("SET typed_null = CAST(NULL AS INTEGER)").await;
    assert_eq!(
        value(&mut harness, "SELECT $typed_null IS NULL").await,
        "true"
    );
}

#[tokio::test]
async fn a_semi_structured_variable_stays_semi_structured() {
    let mut harness = Harness::new().await;
    harness
        .exec("SET document = PARSE_JSON('{\"a\": 1, \"b\": [2, 3]}')")
        .await;
    assert_eq!(value(&mut harness, "SELECT $document:a").await, "1");
    assert_eq!(value(&mut harness, "SELECT $document:b[1]").await, "3");
    let shown = rows(&harness.exec("SHOW VARIABLES").await);
    assert_eq!(shown[0][5], "variant");
    // Anything the emulator cannot rebuild as a literal is reported, not silently
    // turned into its text.
    assert_eq!(
        error(
            &mut harness,
            "SET document = TO_ARRAY(PARSE_JSON('[1, 2]'))"
        )
        .await,
        "Unsupported feature: a session variable of type array is not supported"
    );
}

#[tokio::test]
async fn a_typed_variant_variable_round_trips_and_shows_plain_json() {
    let mut harness = Harness::new().await;
    harness
        .exec("SET dated = TO_VARIANT(TO_DATE('2024-10-24'))")
        .await;
    assert_eq!(value(&mut harness, "SELECT IS_DATE($dated)").await, "true");
    assert_eq!(
        value(&mut harness, "SELECT AS_DATE($dated)").await,
        "2024-10-24"
    );
    assert_eq!(value(&mut harness, "SELECT TYPEOF($dated)").await, "DATE");
    assert_eq!(
        value(&mut harness, "SELECT TO_VARCHAR($dated)").await,
        "2024-10-24"
    );
    let shown = rows(&harness.exec("SHOW VARIABLES").await);
    let row = shown
        .iter()
        .find(|row| row[3] == "DATED")
        .expect("the typed variant variable is listed");
    assert_eq!(row[4], "\"2024-10-24\"");
    assert_eq!(row[5], "variant");

    harness
        .exec("SET text = TO_VARIANT(CHR(1) || 'sf-variant:DATE' || CHR(2) || '2020-01-01')")
        .await;
    assert_eq!(value(&mut harness, "SELECT IS_DATE($text)").await, "false");
    assert_eq!(
        value(&mut harness, "SELECT TO_VARCHAR($text)").await,
        "\u{1}sf-variant:DATE\u{2}2020-01-01"
    );
}

#[tokio::test]
async fn unset_of_a_qualified_name_is_rejected_like_the_assignment() {
    let mut harness = Harness::new().await;
    assert_eq!(
        error(&mut harness, "UNSET emulator_db.public.name").await,
        "Unsupported feature: schema variables (`emulator_db.public.name`) are not implemented"
    );
}

#[tokio::test]
async fn a_quoted_variable_name_is_accepted_when_folding_cannot_lose_it() {
    let mut harness = Harness::new().await;
    // `$<name>` folds the name it reads, so an upper-case quoted name is
    // reachable and accepted; a spelling folding would change is refused.
    harness.exec("SET \"IDENTIFIER\" = 7").await;
    assert_eq!(value(&mut harness, "SELECT $identifier").await, "7");
    harness.exec("UNSET identifier").await;
    assert_eq!(
        error(&mut harness, "SET \"Mixed Case\" = 1").await,
        "Unsupported feature: quoted session variable names are not implemented: `\"Mixed Case\"` could not be referenced"
    );
}

#[tokio::test]
async fn identifier_text_is_a_name_and_never_syntax() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE ident_target (i INTEGER)").await;
    harness
        .exec("INSERT INTO ident_target VALUES (1), (2)")
        .await;
    harness.exec("SET hostile = 'ident_target --'").await;
    // `IDENTIFIER()` text is a *name*. Before quoting it was re-serialised as
    // part of the statement, so the comment marker swallowed the `WHERE` and the
    // query returned both rows instead of failing on a table that does not exist.
    let text = error(
        &mut harness,
        "SELECT COUNT(*) FROM IDENTIFIER($hostile) WHERE i = 1",
    )
    .await;
    assert!(text.contains("ident_target --"), "{text}");
    // The literal spelling has the same rule.
    assert!(
        harness
            .try_exec("SELECT COUNT(*) FROM IDENTIFIER('ident_target --') WHERE i = 1")
            .await
            .is_err()
    );
    // A filtered DELETE must not become an unfiltered one.
    assert!(
        harness
            .try_exec("DELETE FROM IDENTIFIER($hostile) WHERE i = 1")
            .await
            .is_err()
    );
    assert_eq!(
        value(&mut harness, "SELECT COUNT(*) FROM ident_target").await,
        "2"
    );
    // Quoting does not change resolution: a plain name, a qualified name and a
    // case-sensitive quoted name all still reach their object.
    harness.exec("SET plain = 'IDENT_TARGET'").await;
    assert_eq!(
        value(&mut harness, "SELECT COUNT(*) FROM IDENTIFIER($plain)").await,
        "2"
    );
    assert_eq!(
        value(
            &mut harness,
            "SELECT COUNT(*) FROM IDENTIFIER('emulator_db.public.ident_target')"
        )
        .await,
        "2"
    );
}

#[tokio::test]
async fn a_variable_set_earlier_in_the_request_is_visible_to_later_statements() {
    let mut harness = Harness::new().await;
    // A variable defined by an earlier statement of the *same* request has to be
    // substitutable: the rewrite runs per statement, not once for the request.
    let result = harness.exec("SET earlier = 41; SELECT $earlier + 1").await;
    assert_eq!(rows(&result), vec![vec!["42".to_string()]]);
    // A reference before the definition is still the documented error.
    assert_eq!(
        error(&mut harness, "SELECT $later + 1; SET later = 1").await,
        "Session variable '$later' does not exist."
    );
}

#[tokio::test]
async fn alter_session_validates_the_whole_list_before_applying_any_of_it() {
    let mut harness = Harness::new().await;
    // `WEEK_START = 3` (Wednesday-first) moves 2024-01-01 into the previous week,
    // so it is distinguishable from the default — unlike `WEEK_START = 1`, which
    // happens to give the same week number as the default here.
    let before = value(&mut harness, "SELECT WEEKOFYEAR('2024-01-01'::DATE)").await;
    assert_eq!(before, "1");
    let with_wednesday = "SELECT WEEKOFYEAR('2024-01-01'::DATE)";
    assert_eq!(
        error(
            &mut harness,
            "ALTER SESSION SET WEEK_START = 3, STATEMENT_TIMEOUT_IN_SECONDS = 60"
        )
        .await,
        "Unsupported feature: the session parameter STATEMENT_TIMEOUT_IN_SECONDS is not implemented"
    );
    assert_eq!(value(&mut harness, with_wednesday).await, "1");
    // An invalid value later in the list is the same.
    assert!(
        harness
            .try_exec("ALTER SESSION SET WEEK_START = 3, TWO_DIGIT_CENTURY_START = 1")
            .await
            .is_err()
    );
    assert_eq!(value(&mut harness, with_wednesday).await, "1");
    // `UNSET` is validated the same way.
    harness.exec("ALTER SESSION SET WEEK_START = 3").await;
    assert_eq!(value(&mut harness, with_wednesday).await, "52");
    assert!(
        harness
            .try_exec("ALTER SESSION UNSET WEEK_START, STATEMENT_TIMEOUT_IN_SECONDS")
            .await
            .is_err()
    );
    assert_eq!(value(&mut harness, with_wednesday).await, "52");
}

#[tokio::test]
async fn a_comment_does_not_hide_unset_or_show_variables() {
    let mut harness = Harness::new().await;
    harness.exec("SET commented = 1").await;
    // Both statements are recognised from the text, so a client that prefixes a
    // comment must still be recognised rather than falling through to the parser.
    let shown = rows(
        &harness
            .exec("/* app */ SHOW VARIABLES LIKE 'COMMENT%'")
            .await,
    );
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0][3], "COMMENTED");
    let shown = rows(
        &harness
            .exec("SHOW VARIABLES LIKE 'COMMENT%' -- trailing")
            .await,
    );
    assert_eq!(shown.len(), 1);
    harness.exec("/* app */ UNSET commented -- trailing").await;
    assert!(rows(&harness.exec("SHOW VARIABLES").await).is_empty());
}

#[tokio::test]
async fn a_quoted_variable_name_is_rejected_because_it_could_not_be_read() {
    let mut harness = Harness::new().await;
    // `$<name>` has no quoted form, so storing `MIXED CASE` would define a
    // variable nothing can reference.
    assert_eq!(
        error(&mut harness, "SET \"Mixed Case\" = 5").await,
        "Unsupported feature: quoted session variable names are not implemented: `\"Mixed Case\"` could not be referenced"
    );
    assert!(harness.try_exec("UNSET \"Mixed Case\"").await.is_err());
}

#[tokio::test]
async fn the_comma_separated_set_points_at_the_documented_form() {
    let mut harness = Harness::new().await;
    assert_eq!(
        error(&mut harness, "SET first = 1, second = 2").await,
        "SET assigns one value per variable; use SET (a, b) = (1, 2) to assign several at once"
    );
}

#[tokio::test]
async fn documented_variable_limits_are_enforced() {
    let mut harness = Harness::new().await;
    // "The size of string or binary variables is limited to 16KB"
    // (`sql-reference/sql/set`); this engine counts the UTF-8 bytes.
    let big = "x".repeat(16 * 1024 + 1);
    let text = error(&mut harness, &format!("SET big_value = '{big}'")).await;
    assert!(text.contains("the limit is 16384"), "{text}");
    let fits = "x".repeat(16 * 1024);
    harness.exec(&format!("SET fits_value = '{fits}'")).await;
    // "Variable names such as CURRENT or PUBLIC are reserved for future use by
    // Snowflake and cannot be used."
    assert_eq!(
        error(&mut harness, "SET CURRENT = 1").await,
        "Invalid variable name 'CURRENT': reserved for future use by Snowflake"
    );
    assert_eq!(
        error(&mut harness, "SET PUBLIC = 1").await,
        "Invalid variable name 'PUBLIC': reserved for future use by Snowflake"
    );
}
