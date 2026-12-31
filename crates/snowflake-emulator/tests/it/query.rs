//! Snowflake query-syntax parity: projection, ranking, ordering and the query
//! clauses that are rewritten before planning.
//!
//! These tests drive the engine directly, so a case costs a millisecond. The
//! wire-level behaviour lives in `tests/connector/`.

fn rows_of(result: &snowflake_emulator::model::result::QueryResult, index: usize) -> Vec<String> {
    rows(result)
        .into_iter()
        .map(|row| row[index].clone())
        .collect()
}

use crate::common::{Harness, column_names, exec_on, now_rfc3339, rows, tick};

#[tokio::test]
async fn select_star_over_an_aliased_derived_table_uses_its_own_columns() {
    let mut harness = Harness::new().await;
    harness.setup_employee().await;

    // Aliasing the derived table must not expand `*` to the base table's columns.
    let result = harness
        .exec("SELECT * FROM (SELECT employee_id, last_name FROM employee_table) q")
        .await;
    assert_eq!(column_names(&result), vec!["EMPLOYEE_ID", "LAST_NAME"]);
    assert_eq!(rows(&result).len(), 3);

    let result = harness
        .exec("SELECT q.* FROM (SELECT employee_id AS id FROM employee_table) q")
        .await;
    assert_eq!(column_names(&result), vec!["ID"]);

    let result = harness
        .exec("SELECT * FROM (SELECT * FROM employee_table) q")
        .await;
    assert_eq!(rows(&result).len(), 3);

    // Renamed-projection derived tables in a join keep working.
    let result = harness
        .exec(
            "SELECT q.employee_id, d.department_id FROM \
             (SELECT employee_id, department_id FROM employee_table) q \
             JOIN (SELECT department_id FROM employee_table) d ON q.department_id = d.department_id",
        )
        .await;
    assert_eq!(
        rows(&result).len(),
        5,
        "employee 102 and 103 match the two department rows"
    );
}

#[tokio::test]
async fn select_star_rename_expands_the_documented_way() {
    let mut harness = Harness::new().await;
    harness.setup_employee().await;

    let result = harness
        .exec("SELECT * RENAME department_id AS department FROM employee_table")
        .await;
    assert_eq!(
        column_names(&result),
        vec!["EMPLOYEE_ID", "LAST_NAME", "FIRST_NAME", "DEPARTMENT"]
    );

    let result = harness
        .exec(
            "SELECT * EXCLUDE first_name RENAME (department_id AS department, employee_id AS id) \
             FROM employee_table",
        )
        .await;
    assert_eq!(column_names(&result), vec!["ID", "LAST_NAME", "DEPARTMENT"]);

    let result = harness
        .exec(
            "SELECT * ILIKE '%id%' REPLACE ('DEPT-' || department_id AS department_id) \
             RENAME department_id AS department FROM employee_table",
        )
        .await;
    assert_eq!(
        column_names(&result),
        vec!["EMPLOYEE_ID", "DEPARTMENT"],
        "ILIKE, REPLACE and RENAME must compose"
    );
    assert_eq!(rows(&result)[0][1], "DEPT-1");

    let result = harness
        .exec("SELECT q.* RENAME employee_id AS id FROM (SELECT employee_id FROM employee_table) q")
        .await;
    assert_eq!(column_names(&result), vec!["ID"]);
}

#[tokio::test]
async fn select_star_rename_rejects_unknown_columns() {
    let mut harness = Harness::new().await;
    harness.setup_employee().await;

    let error = harness
        .try_exec("SELECT * EXCLUDE missing FROM employee_table")
        .await
        .expect_err("EXCLUDE of an unknown column must fail");
    assert!(
        error.to_string().contains("missing"),
        "unexpected error: {error}"
    );

    let error = harness
        .try_exec("SELECT * ILIKE '%nothing%' FROM employee_table")
        .await
        .expect_err("an ILIKE that matches nothing must fail");
    assert!(
        error.to_string().contains("SELECT with no columns"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn top_n_and_fetch_become_limits() {
    let mut harness = Harness::new().await;
    harness.setup_employee().await;

    let result = harness
        .exec("SELECT TOP 1 employee_id FROM employee_table ORDER BY employee_id")
        .await;
    assert_eq!(rows(&result), vec![vec!["101"]]);

    let result = harness
        .exec("SELECT employee_id FROM employee_table ORDER BY employee_id FETCH FIRST 2 ROWS ONLY")
        .await;
    assert_eq!(rows(&result), vec![vec!["101"], vec!["102"]]);

    let result = harness
        .exec(
            "SELECT employee_id FROM employee_table ORDER BY employee_id \
             OFFSET 1 ROW FETCH NEXT 1 ROWS ONLY",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["102"]]);

    let result = harness
        .exec("SELECT TOP 10 PERCENT employee_id FROM employee_table ORDER BY employee_id")
        .await;
    assert_eq!(rows(&result).len(), 1, "10% of 3 rows rounds up to one row");

    let nested = harness
        .exec("SELECT * FROM (SELECT TOP 1 employee_id FROM employee_table ORDER BY employee_id) q")
        .await;
    assert_eq!(rows(&nested), vec![vec!["101"]]);
}

#[tokio::test]
async fn top_with_ties_keeps_every_tied_row() {
    let mut harness = Harness::new().await;
    harness.setup_employee().await;

    let result = harness
        .exec(
            "SELECT TOP 1 WITH TIES employee_id, department_id FROM employee_table \
             ORDER BY department_id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["101", "1"]],
        "only one row has the smallest department"
    );

    // Both department 2 rows tie at rank 1 when ordering descending from one row.
    let result = harness
        .exec(
            "SELECT TOP 2 WITH TIES employee_id FROM employee_table \
             ORDER BY department_id DESC",
        )
        .await;
    assert_eq!(
        rows(&result).len(),
        2,
        "the two department 2 rows tie at rank 1; department 1 is rank 3"
    );
}

#[tokio::test]
async fn minus_is_a_synonym_of_except() {
    let mut harness = Harness::new().await;
    let result = harness.exec("SELECT 1 AS n MINUS SELECT 2 AS n").await;
    assert_eq!(rows(&result), vec![vec!["1"]]);
}

#[tokio::test]
async fn order_by_all_expands_to_the_select_list() {
    let mut harness = Harness::new().await;
    harness.setup_employee().await;

    let result = harness
        .exec("SELECT department_id, employee_id FROM employee_table ORDER BY ALL DESC")
        .await;
    assert_eq!(
        rows(&result)
            .into_iter()
            .map(|row| row[1].clone())
            .collect::<Vec<_>>(),
        vec!["103", "102", "101"]
    );

    // Snowflake rejects ORDER BY ALL once the select list aggregates.
    let error = harness
        .try_exec("SELECT COUNT(*) FROM employee_table ORDER BY ALL")
        .await
        .expect_err("ORDER BY ALL with an aggregate must fail");
    assert!(
        error.to_string().contains("ORDER BY ALL"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn a_qualified_order_by_reads_the_source_column_under_a_shadowing_alias() {
    let mut harness = Harness::new().await;

    // Snowflake binds a qualified sort key to the source column, while the
    // unqualified name stays the select-list alias.
    let result = harness
        .exec("SELECT -a AS a FROM (VALUES (1), (2), (3)) AS t(a) ORDER BY t.a")
        .await;
    assert_eq!(column_names(&result), vec!["A"]);
    assert_eq!(rows_of(&result, 0), vec!["-1", "-2", "-3"]);
    for (sql, expected) in [
        (
            "SELECT -a AS a FROM (VALUES (1), (2), (3)) AS t(a) ORDER BY t.a DESC",
            vec!["-3", "-2", "-1"],
        ),
        (
            "SELECT -a AS a FROM (VALUES (1), (2), (3)) AS t(a) ORDER BY a",
            vec!["-3", "-2", "-1"],
        ),
        (
            "SELECT -a AS a FROM (VALUES (10), (20), (30)) AS t(a) ORDER BY t.a + 0",
            vec!["-10", "-20", "-30"],
        ),
        (
            "SELECT -a AS a FROM (VALUES (10), (20), (30)) AS t(a) ORDER BY t.a * -1",
            vec!["-30", "-20", "-10"],
        ),
        (
            "SELECT -a AS a FROM (VALUES (10), (20), (30)) AS t(a) \
             ORDER BY t.a + a * 10 DESC",
            vec!["-10", "-20", "-30"],
        ),
        (
            "SELECT -a AS a FROM (VALUES (1), (2), (3)) AS t(a) \
             GROUP BY t.a ORDER BY t.a",
            vec!["-1", "-2", "-3"],
        ),
        (
            "SELECT -a AS a FROM (VALUES (1), (2), (3)) AS t(a) \
             ORDER BY t.a FETCH FIRST 2 ROWS ONLY",
            vec!["-1", "-2"],
        ),
        (
            "SELECT TOP 1 -a AS a FROM (VALUES (1), (2), (3)) AS t(a) \
             ORDER BY t.a DESC",
            vec!["-3"],
        ),
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(column_names(&result), vec!["A"], "{sql}");
        assert_eq!(rows_of(&result, 0), expected, "{sql}");
    }

    // A bare column aliased to its own name keeps working.
    let result = harness
        .exec("SELECT a AS a FROM (VALUES (1), (2), (3)) AS t(a) ORDER BY t.a")
        .await;
    assert_eq!(rows_of(&result, 0), vec!["1", "2", "3"]);

    // The row-limit wrappers copy the sort key themselves.
    harness.exec("CREATE TABLE shadow_order (a INTEGER)").await;
    harness
        .exec("INSERT INTO shadow_order VALUES (1), (1), (2)")
        .await;
    for (sql, expected) in [
        (
            "SELECT TOP 1 WITH TIES -a AS a FROM shadow_order ORDER BY shadow_order.a DESC",
            vec!["-2"],
        ),
        (
            "SELECT TOP 50 PERCENT -a AS a FROM shadow_order ORDER BY shadow_order.a",
            vec!["-1", "-1"],
        ),
        (
            "SELECT -a AS a FROM shadow_order ORDER BY shadow_order.a \
             FETCH FIRST 2 ROWS WITH TIES",
            vec!["-1", "-1"],
        ),
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(column_names(&result), vec!["A"], "{sql}");
        assert_eq!(rows_of(&result, 0), expected, "{sql}");
    }

    // The hidden sort copy is not a column of a derived table or a CTE.
    let result = harness
        .exec(
            "SELECT * FROM (SELECT -a AS a FROM (VALUES (1), (2), (3)) AS t(a) \
             ORDER BY t.a) q",
        )
        .await;
    assert_eq!(column_names(&result), vec!["A"]);
    assert_eq!(rows_of(&result, 0), vec!["-1", "-2", "-3"]);
    let result = harness
        .exec(
            "WITH c AS (SELECT -a AS a FROM (VALUES (1), (2), (3)) AS t(a) \
             ORDER BY t.a) SELECT * FROM c",
        )
        .await;
    assert_eq!(column_names(&result), vec!["A"]);
    assert_eq!(rows_of(&result, 0), vec!["-1", "-2", "-3"]);

    // The sort copy stays out of subquery and set-operation output widths and
    // out of an INSERT's target width.
    let result = harness
        .exec(
            "SELECT (SELECT -a AS a FROM (VALUES (1), (2)) AS t(a) \
             ORDER BY t.a LIMIT 1) AS v",
        )
        .await;
    assert_eq!(column_names(&result), vec!["V"]);
    assert_eq!(rows_of(&result, 0), vec!["-1"]);
    let result = harness
        .exec(
            "SELECT a FROM (VALUES (-1), (0)) AS t(a) WHERE a IN \
             (SELECT 1 - a AS a FROM (VALUES (1), (2)) AS u(a) ORDER BY u.a) \
             ORDER BY a",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["-1", "0"]);
    let result = harness
        .exec(
            "(SELECT -a AS a FROM (VALUES (1), (2)) AS t(a) ORDER BY t.a LIMIT 1) \
             UNION ALL SELECT -a AS a FROM (VALUES (1), (2)) AS t(a)",
        )
        .await;
    assert_eq!(column_names(&result), vec!["A"]);
    assert_eq!(rows_of(&result, 0), vec!["-1", "-1", "-2"]);

    harness.exec("CREATE TABLE shadow_write (a INTEGER)").await;
    harness
        .exec(
            "INSERT INTO shadow_write SELECT -a AS a \
             FROM (VALUES (1), (1), (2)) AS t(a) ORDER BY t.a",
        )
        .await;
    let result = harness.exec("SELECT a FROM shadow_write ORDER BY a").await;
    assert_eq!(rows_of(&result, 0), vec!["-2", "-1", "-1"]);

    // Grouping keeps Snowflake's rule: the sort key must be grouped, while an
    // aggregate with no grouping key still answers its single row.
    for sql in [
        "SELECT -a AS a FROM (VALUES (1), (1), (2)) AS t(a) \
         GROUP BY ALL ORDER BY t.a",
        "SELECT DISTINCT -a AS a FROM (VALUES (1), (1), (2)) AS t(a) ORDER BY t.a",
        "SELECT -MAX(a) AS a FROM (VALUES (1, 10), (2, 20)) AS t(a, b) \
         GROUP BY b ORDER BY t.a",
    ] {
        let error = harness.try_exec(sql).await.expect_err(sql);
        assert_eq!(error.code(), "002024", "{sql}: {error}");
        assert!(
            error
                .to_string()
                .contains("is not a valid order by expression"),
            "{sql}: {error}"
        );
    }
    let result = harness
        .exec(
            "SELECT COUNT(*) AS a FROM (VALUES (1), (1), (2)) AS t(a) \
             GROUP BY ALL ORDER BY t.a",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["3"]);
    let result = harness
        .exec(
            "SELECT -MAX(a) AS a FROM (VALUES (1), (2), (3)) AS t(a) \
             ORDER BY t.a",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["-3"]);
}

#[tokio::test]
async fn distinct_qualified_order_by_resolves_against_the_select_list() {
    let mut harness = Harness::new().await;
    let t = "(VALUES (1, 10), (1, 20), (2, 5), (3, 7)) AS t(a, b)";

    // Live binds a qualified sort key by source column and accepts it under
    // DISTINCT when the select list supplies that expression, even when the
    // alias repeats the column name.
    let accepted: Vec<(String, Vec<&str>)> = vec![
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY t.a"),
            vec!["1", "2", "3"],
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY t.a DESC"),
            vec!["3", "2", "1"],
        ),
        (
            format!("SELECT DISTINCT t.a AS a FROM {t} ORDER BY t.a"),
            vec!["1", "2", "3"],
        ),
        (
            format!("SELECT DISTINCT a AS x FROM {t} ORDER BY t.a"),
            vec!["1", "2", "3"],
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY t.a + 0"),
            vec!["1", "2", "3"],
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY t.a * 2"),
            vec!["1", "2", "3"],
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY -t.a"),
            vec!["3", "2", "1"],
        ),
        (
            format!("SELECT DISTINCT -a AS a FROM {t} ORDER BY -t.a"),
            vec!["-3", "-2", "-1"],
        ),
        // The bare alias in an ORDER BY expression resolves before the source,
        // so `-a` is the negation of the output alias here.
        (
            format!("SELECT DISTINCT -a AS a FROM {t} ORDER BY -a"),
            vec!["-1", "-2", "-3"],
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY a"),
            vec!["1", "2", "3"],
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY t.a LIMIT 2"),
            vec!["1", "2"],
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY t.a FETCH FIRST 2 ROWS ONLY"),
            vec!["1", "2"],
        ),
        (
            format!("SELECT DISTINCT TOP 2 a AS a FROM {t} ORDER BY t.a"),
            vec!["1", "2"],
        ),
        (
            format!("SELECT DISTINCT TOP 2 a AS a FROM {t} ORDER BY t.a DESC"),
            vec!["3", "2"],
        ),
        (
            format!("SELECT DISTINCT a + 1 AS a FROM {t} ORDER BY t.a + 1"),
            vec!["2", "3", "4"],
        ),
        (
            format!("SELECT DISTINCT a + 1 AS x FROM {t} ORDER BY a + 1"),
            vec!["2", "3", "4"],
        ),
        (
            format!("SELECT DISTINCT a + 1 AS x FROM {t} ORDER BY t.a + 1"),
            vec!["2", "3", "4"],
        ),
        (
            format!("SELECT DISTINCT a * 2 AS x FROM {t} ORDER BY a * 2"),
            vec!["2", "4", "6"],
        ),
        (
            format!("SELECT DISTINCT a * 2 AS x FROM {t} ORDER BY t.a * 2"),
            vec!["2", "4", "6"],
        ),
        (
            format!("SELECT DISTINCT a * 2 AS x FROM {t} ORDER BY a * 2 + 1"),
            vec!["2", "4", "6"],
        ),
        (
            format!("SELECT DISTINCT a + 1 FROM {t} ORDER BY t.a + 1"),
            vec!["2", "3", "4"],
        ),
        (
            format!(
                "SELECT DISTINCT CAST(a AS VARCHAR) AS a FROM {t} ORDER BY CAST(t.a AS VARCHAR)"
            ),
            vec!["1", "2", "3"],
        ),
        (
            format!(
                "SELECT DISTINCT UPPER(TO_VARCHAR(a)) AS a FROM {t} \
                 ORDER BY UPPER(TO_VARCHAR(t.a))"
            ),
            vec!["1", "2", "3"],
        ),
        (
            format!("SELECT DISTINCT a AS x FROM {t} ORDER BY t.a + x"),
            vec!["1", "2", "3"],
        ),
        (
            format!("SELECT DISTINCT a AS a, b FROM {t} ORDER BY t.a + 0"),
            vec!["1", "1", "2", "3"],
        ),
        (
            format!("SELECT DISTINCT a AS a FROM (SELECT a, b FROM {t}) AS u ORDER BY u.a"),
            vec!["1", "2", "3"],
        ),
        (
            format!("WITH c AS (SELECT * FROM {t}) SELECT DISTINCT a AS a FROM c ORDER BY c.a"),
            vec!["1", "2", "3"],
        ),
        (
            format!(
                "WITH c(a, b) AS (SELECT * FROM {t}) \
                 SELECT DISTINCT a AS a FROM c ORDER BY c.a"
            ),
            vec!["1", "2", "3"],
        ),
        (
            format!("SELECT DISTINCT -MAX(a) AS a FROM {t} ORDER BY t.a"),
            vec!["-3"],
        ),
        (
            format!("SELECT DISTINCT MAX(a) AS a FROM {t} GROUP BY ALL ORDER BY t.a"),
            vec!["3"],
        ),
    ];
    for (sql, expected) in accepted {
        let result = harness.exec(&sql).await;
        assert_eq!(rows_of(&result, 0), expected, "{sql}");
    }

    // A wildcard carries every source column, so the qualified key stays valid
    // even beside an alias repeating its name.
    let result = harness
        .exec(&format!("SELECT DISTINCT *, -a AS a FROM {t} ORDER BY t.a"))
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "10", "-1"],
            vec!["1", "20", "-1"],
            vec!["2", "5", "-2"],
            vec!["3", "7", "-3"],
        ]
    );

    // The sort key must be an expression the select list supplies; live names
    // the first offending source reference, folded and qualified.
    let rejected: Vec<(String, &str)> = vec![
        (
            format!("SELECT DISTINCT -a AS a FROM {t} ORDER BY t.a"),
            "T.A",
        ),
        (
            format!("SELECT DISTINCT a + 1 AS a FROM {t} ORDER BY t.a"),
            "T.A",
        ),
        (
            format!("SELECT DISTINCT CAST(a AS VARCHAR) AS a FROM {t} ORDER BY t.a"),
            "T.A",
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY t.b"),
            "T.B",
        ),
        (format!("SELECT DISTINCT a FROM {t} ORDER BY t.b"), "T.B"),
        (format!("SELECT DISTINCT a AS a FROM {t} ORDER BY b"), "T.B"),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY b + 0"),
            "T.B",
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY t.a + t.b"),
            "T.B",
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY t.a, t.b"),
            "T.B",
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY t.a, b"),
            "T.B",
        ),
        (
            format!("SELECT DISTINCT a AS a FROM {t} ORDER BY a + b"),
            "T.B",
        ),
        (
            format!("SELECT DISTINCT a + 1 AS x FROM {t} ORDER BY t.a"),
            "T.A",
        ),
        (
            format!("SELECT DISTINCT a + 1 AS x FROM {t} ORDER BY t.a * 2"),
            "T.A",
        ),
        (
            format!("SELECT DISTINCT a + 1 FROM {t} ORDER BY t.a"),
            "T.A",
        ),
        (
            format!("SELECT MAX(a) AS m FROM {t} GROUP BY b ORDER BY t.a"),
            "T.A",
        ),
        (
            format!("SELECT b AS x FROM {t} GROUP BY b ORDER BY t.a"),
            "T.A",
        ),
        (
            format!("SELECT b AS b FROM {t} GROUP BY b ORDER BY t.a"),
            "T.A",
        ),
    ];
    for (sql, expression) in rejected {
        let error = harness.try_exec(&sql).await.expect_err(&sql);
        assert_eq!(error.code(), "002024", "{sql}: {error}");
        assert_eq!(
            error.to_string(),
            format!("SQL compilation error: [{expression}] is not a valid order by expression"),
            "{sql}"
        );
    }

    // A window function is only a valid DISTINCT sort key when it is projected.
    let sql = format!("SELECT DISTINCT a AS a FROM {t} ORDER BY ROW_NUMBER() OVER (ORDER BY a)");
    let error = harness.try_exec(&sql).await.expect_err(&sql);
    assert_eq!(error.code(), "002024", "{sql}: {error}");
    assert!(
        error.to_string().contains("ROW_NUMBER() OVER"),
        "{sql}: {error}"
    );

    // A different source qualifier names a different column.
    let two = "(VALUES (1, 10), (2, 20)) AS t(a, b), \
               (VALUES (2, 5), (3, 7)) AS u(a, b)";
    let result = harness
        .exec(&format!("SELECT DISTINCT t.a AS a FROM {two} ORDER BY t.a"))
        .await;
    assert_eq!(rows_of(&result, 0), vec!["1", "2"]);
    for (sql, expression) in [
        (
            format!("SELECT DISTINCT t.a AS a FROM {two} ORDER BY u.a"),
            "U.A",
        ),
        (
            format!("SELECT MAX(t.a) AS m FROM {two} GROUP BY u.a ORDER BY t.a"),
            "T.A",
        ),
    ] {
        let error = harness.try_exec(&sql).await.expect_err(&sql);
        assert_eq!(error.code(), "002024", "{sql}: {error}");
        assert_eq!(
            error.to_string(),
            format!("SQL compilation error: [{expression}] is not a valid order by expression"),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_set_operation_order_by_cannot_name_a_branch_source() {
    let mut harness = Harness::new().await;
    let prefix = "SELECT -a AS a FROM (VALUES (1), (2)) AS t(a) \
                  UNION ALL SELECT -a AS a FROM (VALUES (3)) AS t(a) ORDER BY ";
    // Live resolves a set operation's sort key against its output columns only,
    // so a qualified reference is `000904 invalid identifier` even when a branch
    // source carries that name.
    for (suffix, echo) in [
        ("t.a", "T.A"),
        ("COALESCE(t.a, 0)", "T.A"),
        ("z.a", "Z.A"),
        ("db.public.t.a", "DB.PUBLIC.T.A"),
        ("\"t\".\"a\"", "\"t\".\"a\""),
    ] {
        let sql = format!("{prefix}{suffix}");
        let error = harness.try_exec(&sql).await.expect_err(&sql);
        assert_eq!(error.code(), "000904", "{sql}: {error}");
        assert!(
            error
                .to_string()
                .contains(&format!("invalid identifier '{echo}'")),
            "{sql}: {error}"
        );
    }
    let result = harness.exec(&format!("{prefix}a")).await;
    assert_eq!(rows_of(&result, 0), vec!["-3", "-2", "-1"]);
    // A subquery in the sort expression still resolves its own row source.
    let result = harness
        .exec(&format!(
            "{prefix}(SELECT MAX(u.x) FROM (VALUES (1), (2)) AS u(x))"
        ))
        .await;
    assert_eq!(column_names(&result), vec!["A"]);
    assert_eq!(rows(&result).len(), 3);
}

#[tokio::test]
async fn column_position_reads_the_from_columns() {
    let mut harness = Harness::new().await;
    harness.setup_employee().await;

    let result = harness
        .exec("SELECT $2 FROM employee_table ORDER BY $2")
        .await;
    // Live reports the positional reference as written; the value is still the
    // column it resolves to.
    assert_eq!(column_names(&result), vec!["$2"]);
    assert_eq!(
        rows(&result)
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        vec!["Comstock", "Levine", "Montgomery"]
    );
}

#[tokio::test]
async fn column_positions_read_a_values_literal() {
    let mut harness = Harness::new().await;

    // A `FROM` clause's `VALUES` list names its columns `COLUMN1`…`COLUMNn`, and
    // `$n` is the same column by position
    // (<https://docs.snowflake.com/en/sql-reference/constructs/values>).
    let result = harness
        .exec("SELECT $2 FROM (VALUES (1, 'one'), (2, 'two')) ORDER BY $2")
        .await;
    assert_eq!(column_names(&result), vec!["$2"]);
    assert_eq!(rows_of(&result, 0), vec!["one", "two"]);

    // Qualified, the position counts within that row source's own columns — the
    // page's join example, where both sides have a `$2`.
    let result = harness
        .exec(
            "SELECT v1.$2, v2.$2 FROM (VALUES (1, 'one'), (2, 'two')) AS v1 \
             INNER JOIN (VALUES (1, 'One'), (3, 'three')) AS v2 WHERE v2.$1 = v1.$1",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["one".to_string(), "One".to_string()]]
    );

    // A declared column list renames the columns, so the position reads those.
    assert_eq!(
        rows_of(
            &harness
                .exec("SELECT v.$1 FROM (VALUES (1, 'one')) AS v (c1, c2)")
                .await,
            0
        ),
        vec!["1"]
    );

    // A quoted `\"$1\"` is an ordinary identifier — a column called `$1` — and not
    // a position, so it resolves to that column rather than the first one.
    assert_eq!(
        rows_of(
            &harness
                .exec("SELECT \"$2\" FROM (VALUES (1, 2)) AS v (\"$1\", \"$2\")")
                .await,
            0
        ),
        vec!["2"]
    );
}

#[tokio::test]
async fn a_column_position_past_a_values_literal_is_an_error() {
    let mut harness = Harness::new().await;
    // Reported as a position that does not exist, not as a bind placeholder.
    let error = harness
        .try_exec("SELECT $3 FROM (VALUES (1, 2))")
        .await
        .expect_err("a position past the row source must fail");
    assert!(
        error.to_string().contains("invalid column position: $3"),
        "unexpected error: {error}"
    );
    let error = harness
        .try_exec("SELECT v.$3 FROM (VALUES (1, 2)) v")
        .await
        .expect_err("a qualified position past the row source must fail");
    assert!(
        error.to_string().contains("invalid column position: v.$3"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn select_into_is_rejected_with_a_scripting_message() {
    let mut harness = Harness::new().await;
    let error = harness
        .try_exec("SELECT 1 INTO :x")
        .await
        .expect_err("SELECT INTO is Snowflake Scripting only");
    assert!(
        error.to_string().contains("Snowflake Scripting"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn sample_returns_a_deterministic_subset_for_a_seed() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE big (id INTEGER)")
        .await;
    harness
        .exec(
            "INSERT INTO big WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 1000) \
             SELECT n FROM r",
        )
        .await;

    let first = harness
        .exec("SELECT COUNT(*) FROM big SAMPLE (10) SEED (42)")
        .await;
    let second = harness
        .exec("SELECT COUNT(*) FROM big SAMPLE (10) SEED (42)")
        .await;
    assert_eq!(rows(&first), rows(&second), "a seed makes SAMPLE stable");
    let sampled: i64 = rows(&first)[0][0].parse().unwrap();
    assert!(
        (50..=150).contains(&sampled),
        "10% of 1000 rows should be near 100, got {sampled}"
    );

    let all = harness
        .exec("SELECT COUNT(*) FROM big SAMPLE (100) SEED (1)")
        .await;
    assert_eq!(rows(&all), vec![vec!["1000"]]);
    let none = harness
        .exec("SELECT COUNT(*) FROM big SAMPLE (0) SEED (1)")
        .await;
    assert_eq!(rows(&none), vec![vec!["0"]]);

    let exactly = harness
        .exec("SELECT COUNT(*) FROM big SAMPLE ROW (5 ROWS)")
        .await;
    assert_eq!(rows(&exactly), vec![vec!["5"]]);

    // Block sampling is documented as row sampling in this emulator.
    let block = harness
        .exec("SELECT COUNT(*) FROM big TABLESAMPLE SYSTEM (50) SEED (7)")
        .await;
    let count: i64 = rows(&block)[0][0].parse().unwrap();
    assert!((400..=600).contains(&count), "got {count}");
}

#[tokio::test]
async fn connect_by_walks_the_hierarchy() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE employees (employee_id INTEGER, manager_id INTEGER, title VARCHAR)")
        .await;
    harness
        .exec(
            "INSERT INTO employees VALUES (1, NULL, 'President'), (10, 1, 'VP Eng'), \
             (20, 1, 'VP HR'), (100, 10, 'Eng 1'), (101, 10, 'Eng 2')",
        )
        .await;

    let result = harness
        .exec(
            "SELECT employee_id, LEVEL FROM employees \
             START WITH manager_id IS NULL CONNECT BY PRIOR employee_id = manager_id \
             ORDER BY LEVEL, employee_id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "1"],
            vec!["10", "2"],
            vec!["20", "2"],
            vec!["100", "3"],
            vec!["101", "3"],
        ]
    );

    // A subtree, with the root of that subtree at level 1.
    let result = harness
        .exec(
            "SELECT employee_id, LEVEL FROM employees START WITH employee_id = 10 \
             CONNECT BY PRIOR employee_id = manager_id ORDER BY employee_id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["10", "1"], vec!["100", "2"], vec!["101", "2"]]
    );

    // WHERE filters the hierarchy, not the input (documented).
    let result = harness
        .exec(
            "SELECT COUNT(*) FROM employees WHERE LEVEL > 1 \
             START WITH manager_id IS NULL CONNECT BY PRIOR employee_id = manager_id",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["4"]]);

    let result = harness
        .exec(
            "SELECT employee_id, SYS_CONNECT_BY_PATH(title, ' -> ') AS path, \
             CONNECT_BY_ROOT(title) AS root FROM employees \
             START WITH manager_id IS NULL CONNECT BY PRIOR employee_id = manager_id \
             ORDER BY employee_id",
        )
        .await;
    assert_eq!(
        rows(&result)[2],
        vec!["20", "President -> VP HR", "President"]
    );
}

#[tokio::test]
async fn pivot_and_unpivot_reshape_rows() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE sales (emp INTEGER, month VARCHAR, amount INTEGER)")
        .await;
    harness
        .exec(
            "INSERT INTO sales VALUES (1, 'JAN', 10), (1, 'FEB', 20), (2, 'JAN', 30), (2, 'FEB', 40)",
        )
        .await;

    let result = harness
        .exec("SELECT * FROM sales PIVOT (SUM(amount) FOR month IN ('JAN', 'FEB')) ORDER BY emp")
        .await;
    assert_eq!(column_names(&result), vec!["EMP", "JAN", "FEB"]);
    assert_eq!(
        rows(&result),
        vec![vec!["1", "10", "20"], vec!["2", "30", "40"]]
    );

    // An aggregate alias is appended to the pivot value, as documented.
    let result = harness
        .exec(
            "SELECT * FROM sales PIVOT (SUM(amount) AS total FOR month IN ('JAN' AS jan)) \
             ORDER BY emp",
        )
        .await;
    assert_eq!(column_names(&result), vec!["EMP", "JAN_TOTAL"]);
    assert_eq!(rows(&result), vec![vec!["1", "10"], vec!["2", "30"]]);

    harness
        .exec("CREATE OR REPLACE TABLE wide (id INTEGER, a INTEGER, b INTEGER)")
        .await;
    harness
        .exec("INSERT INTO wide VALUES (1, 10, 100), (2, NULL, 200)")
        .await;

    // EXCLUDE NULLS is the default. Live puts the name column before the
    // value column and labels each row with the resolved column name.
    let result = harness
        .exec("SELECT * FROM wide UNPIVOT (val FOR col IN (a, b)) ORDER BY id, col")
        .await;
    assert_eq!(column_names(&result), vec!["ID", "COL", "VAL"]);
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "A", "10"],
            vec!["1", "B", "100"],
            vec!["2", "B", "200"],
        ]
    );

    let result = harness
        .exec("SELECT * FROM wide UNPIVOT INCLUDE NULLS (val FOR col IN (a, b)) ORDER BY id, col")
        .await;
    assert_eq!(rows(&result).len(), 4);

    // An explicit alias labels the row with the alias's own spelling.
    let result = harness
        .exec(
            "SELECT * FROM wide UNPIVOT (val FOR col IN (a AS alpha, b AS beta)) ORDER BY id, col",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "ALPHA", "10"],
            vec!["1", "BETA", "100"],
            vec!["2", "BETA", "200"],
        ]
    );

    // A quoted value-column name contributes its value, not its Display
    // text: no output column may carry literal quote characters.
    let result = harness
        .exec("SELECT * FROM wide UNPIVOT (\"Val\" FOR col IN (a, b)) ORDER BY id, col")
        .await;
    for name in column_names(&result) {
        assert!(!name.contains('"'), "column name carries quotes: {name}");
    }
}

#[tokio::test]
async fn unpivot_matches_the_documented_example() {
    // The worked example of `sql-reference/constructs/unpivot`: the header
    // puts the name column before the value column, and the rows are labelled
    // with the resolved column names rather than the text as written.
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE monthly_sales \
             (empid INT, dept VARCHAR, jan INT, feb INT, mar INT, apr INT)",
        )
        .await;
    harness
        .exec(
            "INSERT INTO monthly_sales VALUES \
             (1, 'electronics', 100, 200, 300, 100), \
             (2, 'clothes', 100, 300, 150, 200)",
        )
        .await;

    let result = harness
        .exec(
            "SELECT * FROM monthly_sales UNPIVOT (sales FOR month IN (jan, feb, mar, apr)) \
             ORDER BY empid, month",
        )
        .await;
    assert_eq!(
        column_names(&result),
        vec!["EMPID", "DEPT", "MONTH", "SALES"]
    );
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "electronics", "APR", "100"],
            vec!["1", "electronics", "FEB", "200"],
            vec!["1", "electronics", "JAN", "100"],
            vec!["1", "electronics", "MAR", "300"],
            vec!["2", "clothes", "APR", "200"],
            vec!["2", "clothes", "FEB", "300"],
            vec!["2", "clothes", "JAN", "100"],
            vec!["2", "clothes", "MAR", "150"],
        ]
    );

    // The doc's alias form labels the rows with the alias spelling.
    let result = harness
        .exec(
            "SELECT * FROM monthly_sales \
             UNPIVOT (sales FOR month IN (jan AS january, feb AS february, mar AS march, apr AS april)) \
             ORDER BY empid, month",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "electronics", "APRIL", "100"],
            vec!["1", "electronics", "FEBRUARY", "200"],
            vec!["1", "electronics", "JANUARY", "100"],
            vec!["1", "electronics", "MARCH", "300"],
            vec!["2", "clothes", "APRIL", "200"],
            vec!["2", "clothes", "FEBRUARY", "300"],
            vec!["2", "clothes", "JANUARY", "100"],
            vec!["2", "clothes", "MARCH", "150"],
        ]
    );
}

#[tokio::test]
async fn unpivot_over_a_union_source_keeps_the_other_columns() {
    // A set operation answers its leftmost branch's columns however deep the
    // UNION ALL chain nests, so the non-IN-list columns survive UNPIVOT over
    // a union source, and a strict wildcard reads the rewritten union's
    // columns.
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE base (x INT, y INT)")
        .await;
    harness
        .exec("INSERT INTO base VALUES (1, 10), (2, 20)")
        .await;

    let result = harness
        .exec(
            "WITH c AS (\
               SELECT x, y FROM base WHERE x = 1 \
               UNION ALL SELECT x, y FROM base WHERE x = 2 \
               UNION ALL SELECT 3, 30) \
             SELECT * FROM c UNPIVOT (v FOR n IN (x)) ORDER BY v",
        )
        .await;
    assert_eq!(column_names(&result), vec!["Y", "N", "V"]);
    assert_eq!(
        rows(&result),
        vec![
            vec!["10", "X", "1"],
            vec!["20", "X", "2"],
            vec!["30", "X", "3"],
        ]
    );

    // The same over a derived table, and a strict wildcard over a
    // three-column UNPIVOT, which reads the rewritten union's columns.
    let result = harness
        .exec(
            "SELECT * FROM (\
               SELECT 1 AS x, 10 AS y \
               UNION ALL SELECT 2, 20 \
               UNION ALL SELECT 3, 30) \
             UNPIVOT (v FOR n IN (x)) ORDER BY v",
        )
        .await;
    assert_eq!(column_names(&result), vec!["Y", "N", "V"]);

    harness
        .exec("CREATE OR REPLACE TABLE wide3 (id INT, a INT, b INT, c INT)")
        .await;
    harness
        .exec("INSERT INTO wide3 VALUES (1, 10, 100, 1000)")
        .await;
    let result = harness
        .exec("SELECT * EXCLUDE (id) FROM wide3 UNPIVOT (val FOR col IN (a, b, c)) ORDER BY col")
        .await;
    assert_eq!(column_names(&result), vec!["COL", "VAL"]);
    assert_eq!(
        rows(&result),
        vec![
            vec!["A", "10"],
            vec!["B", "100"],
            vec!["C", "1000"],
        ]
    );
}

#[tokio::test]
async fn unpivot_resolves_in_list_spellings_like_a_bare_reference() {
    // The casing pass skips UNPIVOT's column list, so the rewrite resolves
    // the IN-list identifiers itself, with the rule a bare reference gets
    // (`sql-reference/identifiers-syntax`): an exact display match reads that
    // column, and any other spelling is `000904` rather than a resolution.
    let mut harness = Harness::new().await;
    // Two columns whose spellings fold onto one key: `X` and `x`.
    harness
        .exec("CREATE OR REPLACE TABLE t (x INT, \"x\" INT)")
        .await;
    harness.exec("INSERT INTO t VALUES (1, 2)").await;

    // The quoted spelling reads the quoted column's own values and keeps the
    // unquoted column as an other column: label and value name the same
    // column.
    let result = harness
        .exec("SELECT * FROM t UNPIVOT (v FOR n IN (\"x\"))")
        .await;
    assert_eq!(column_names(&result), vec!["X", "N", "V"]);
    assert_eq!(rows(&result), vec![vec!["1", "x", "2"]]);

    // The unquoted spelling reads the unquoted column.
    let result = harness
        .exec("SELECT * FROM t UNPIVOT (v FOR n IN (x))")
        .await;
    assert_eq!(rows(&result), vec![vec!["2", "X", "1"]]);

    // Against a quoted-created column, the unquoted spelling folds onto the
    // display without matching it: `000904`, as a bare reference answers.
    harness
        .exec("CREATE OR REPLACE TABLE q (\"Jan\" INT, other INT)")
        .await;
    harness.exec("INSERT INTO q VALUES (100, 1)").await;
    let error = harness
        .try_exec("SELECT * FROM q UNPIVOT (v FOR n IN (Jan))")
        .await
        .expect_err("unquoted Jan against quoted-created \"Jan\"");
    assert_eq!(error.code(), "000904");
    assert!(
        error.to_string().contains("invalid identifier"),
        "{error}"
    );

    // The exact quoted spelling still resolves, label and value alike.
    let result = harness
        .exec("SELECT * FROM q UNPIVOT (v FOR n IN (\"Jan\"))")
        .await;
    assert_eq!(rows(&result), vec![vec!["1", "Jan", "100"]]);
}

#[tokio::test]
async fn asof_join_takes_the_closest_preceding_row() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE quotes (sym VARCHAR, ts INTEGER, px INTEGER)")
        .await;
    harness
        .exec("INSERT INTO quotes VALUES ('A', 1, 10), ('A', 3, 30), ('B', 2, 20)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE trades (sym VARCHAR, ts INTEGER)")
        .await;
    harness
        .exec("INSERT INTO trades VALUES ('A', 2), ('A', 3), ('B', 1)")
        .await;

    let result = harness
        .exec(
            "SELECT t.sym, t.ts, q.px FROM trades t \
             ASOF JOIN quotes q MATCH_CONDITION (t.ts >= q.ts) ON t.sym = q.sym \
             ORDER BY t.sym, t.ts",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["A", "2", "10"],
            vec!["A", "3", "30"],
            vec!["B", "1", ""],
        ],
        "unmatched rows keep their null right-hand columns"
    );
}

#[tokio::test]
async fn generator_and_identifier_are_queryable() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE gen_target (id INTEGER)")
        .await;
    harness.exec("INSERT INTO gen_target VALUES (1), (2)").await;

    let result = harness
        .exec("SELECT SEQ4() FROM TABLE(GENERATOR(ROWCOUNT => 3))")
        .await;
    // Live names the generator function by its call text.
    assert_eq!(column_names(&result), vec!["SEQ4()"]);
    assert_eq!(rows(&result), vec![vec!["0"], vec!["1"], vec!["2"]]);

    let result = harness
        .exec("SELECT id FROM IDENTIFIER('gen_target') ORDER BY id")
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["2"]]);

    // The generator also works as an INSERT source.
    harness
        .exec("INSERT INTO gen_target SELECT SEQ4() + 10 FROM TABLE(GENERATOR(ROWCOUNT => 2))")
        .await;
    let result = harness.exec("SELECT COUNT(*) FROM gen_target").await;
    assert_eq!(rows(&result), vec![vec!["4"]]);
}

/// `IDENTIFIER`, `TRIM`, `TOP` and `INTERVAL` are none of them reserved words
/// (`sql-reference/reserved-keywords`), so a column may carry any of those names
/// wherever an expression is read, and each stays syntax in its own shape only:
/// `IDENTIFIER('t')`, `TRIM(s)`, `TOP <n>`, `INTERVAL '1' DAY`.
#[tokio::test]
async fn syntax_shaped_words_are_column_names() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE TABLE named_words (identifier INTEGER, trim INTEGER, top INTEGER, interval INTEGER)",
        )
        .await;
    harness
        .exec("INSERT INTO named_words VALUES (1, 2, 3, 4)")
        .await;

    let result = harness
        .exec("SELECT identifier, trim, top, interval FROM named_words")
        .await;
    assert_eq!(
        column_names(&result),
        vec!["IDENTIFIER", "TRIM", "TOP", "INTERVAL"]
    );
    assert_eq!(rows(&result), vec![vec!["1", "2", "3", "4"]]);

    // Every expression position reads the word as the column it names.
    let result = harness
        .exec(
            "SELECT MAX(trim), MAX(interval) FROM named_words \
             WHERE trim > 1 GROUP BY top ORDER BY top",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["2", "4"]]);

    let result = harness
        .exec("SELECT identifier + trim + top + interval FROM named_words")
        .await;
    assert_eq!(rows(&result), vec![vec!["10"]]);

    let result = harness
        .exec("SELECT a.trim FROM (SELECT 1 AS trim) a")
        .await;
    assert_eq!(rows(&result), vec![vec!["1"]]);

    // The syntax each word also spells is untouched.
    let result = harness.exec("SELECT TRIM('  x  ')").await;
    assert_eq!(rows(&result), vec![vec!["x"]]);
    // So is a literal that merely spells them.
    let result = harness.exec("SELECT 'trim interval top identifier'").await;
    assert_eq!(rows(&result), vec![vec!["trim interval top identifier"]]);
    let result = harness
        .exec("SELECT TOP 1 identifier FROM named_words ORDER BY identifier DESC")
        .await;
    assert_eq!(rows(&result), vec![vec!["1"]]);
    // An interval literal is not a value in live, so outside arithmetic the word
    // is only ever the column it names.
    assert!(
        harness.try_exec("SELECT INTERVAL '1 DAY'").await.is_err(),
        "a standalone interval literal is refused"
    );
}

/// A table may be named `identifier`, and `IDENTIFIER('…')` still names it.
#[tokio::test]
async fn a_table_named_identifier_is_a_name() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE identifier (i INTEGER)").await;
    harness.exec("INSERT INTO identifier VALUES (5)").await;

    let result = harness.exec("SELECT * FROM identifier").await;
    assert_eq!(column_names(&result), vec!["I"]);
    assert_eq!(rows(&result), vec![vec!["5"]]);

    let result = harness.exec("SELECT * FROM IDENTIFIER('identifier')").await;
    assert_eq!(rows(&result), vec![vec!["5"]]);
}

#[tokio::test]
async fn join_lateral_flatten_is_a_row_source() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE docs (id INTEGER, tags ARRAY)")
        .await;
    harness
        .exec("INSERT INTO docs SELECT 1, PARSE_JSON('[\"a\",\"b\"]')")
        .await;

    let result = harness
        .exec("SELECT d.id, f.value FROM docs d JOIN LATERAL FLATTEN(INPUT => d.tags) f ORDER BY f.value")
        .await;
    assert_eq!(rows(&result), vec![vec!["1", "\"a\""], vec!["1", "\"b\""]]);
}

#[tokio::test]
async fn set_operation_columns_take_a_common_type() {
    let mut harness = Harness::new().await;
    // `sql-reference/data-type-conversion` lists `VARCHAR → NUMBER` and
    // `DATE → TIMESTAMP` as coercions; the docs' own UNION example is accepted
    // and only fails while converting a value.
    for (sql, expected) in [
        (
            "SELECT 1 UNION ALL SELECT 2.5",
            vec![vec!["1.0"], vec!["2.5"]],
        ),
        // Duplicate elimination compares the converted values; `1.0` is
        // `NUMBER(1,0)`, so the two branches are the same row.
        ("SELECT 1 UNION SELECT 1.0", vec![vec!["1"]]),
        (
            "SELECT '42' UNION ALL SELECT 1",
            vec![vec!["42"], vec!["1"]],
        ),
        ("SELECT NULL UNION ALL SELECT 1", vec![vec![""], vec!["1"]]),
        (
            "SELECT '2024-01-01'::DATE UNION ALL SELECT '2024-01-02 03:04:05'::TIMESTAMP_NTZ",
            vec![vec!["2024-01-01T00:00:00"], vec!["2024-01-02T03:04:05"]],
        ),
        // A union inside an expression subquery is converted as well.
        ("SELECT (SELECT 1 UNION SELECT 1.0)", vec![vec!["1"]]),
        // `INTERSECT` and `EXCEPT` compare converted values too.
        ("SELECT 1 INTERSECT SELECT '1'", vec![vec!["1"]]),
        ("SELECT '1' INTERSECT SELECT 1", vec![vec!["1"]]),
        ("SELECT '42' INTERSECT SELECT 1", vec![]),
        ("SELECT '42' EXCEPT SELECT 1", vec![vec!["42"]]),
        ("SELECT 1 EXCEPT SELECT '1'", vec![]),
        ("SELECT 1.5 INTERSECT SELECT 1.50", vec![vec!["1.5"]]),
        ("SELECT NULL EXCEPT SELECT 1", vec![vec![""]]),
        // The left side is deduplicated after conversion, so the two spellings
        // of 42 collapse instead of both matching. Both branches here are text,
        // so the column stays text and the *comparison* with 42 is what becomes
        // `NUMBER(18,5)` — the documented default for a string read as a number.
        (
            "SELECT a FROM (SELECT '42' a UNION ALL SELECT '42.0') INTERSECT SELECT 42",
            vec![vec!["42.00000"]],
        ),
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(rows(&result), expected, "{sql}");
    }

    // Two `NUMBER` columns of different precision and scale: the wider integer
    // part and the larger scale both survive.
    harness
        .exec("CREATE OR REPLACE TABLE narrow (v NUMBER(5,2))")
        .await;
    harness.exec("INSERT INTO narrow VALUES (2.50)").await;
    harness
        .exec("CREATE OR REPLACE TABLE wide (v NUMBER(10,2))")
        .await;
    harness.exec("INSERT INTO wide VALUES (4.25)").await;
    let result = harness
        .exec("SELECT v FROM narrow UNION SELECT v FROM wide ORDER BY 1")
        .await;
    assert_eq!(rows(&result), vec![vec!["2.50"], vec!["4.25"]]);
    assert_eq!(
        (result.columns[0].precision, result.columns[0].scale),
        (Some(10), 2)
    );

    // Null-filling unmatched names still works for `UNION BY NAME`.
    let result = harness
        .exec("SELECT 1 AS x UNION BY NAME SELECT 2 AS y")
        .await;
    assert_eq!(column_names(&result), vec!["X", "Y"]);
    assert_eq!(rows(&result), vec![vec!["1", ""], vec!["", "2"]]);
}

#[tokio::test]
async fn non_coercible_set_operation_types_are_rejected() {
    let mut harness = Harness::new().await;
    // `BOOLEAN → NUMBER` is "explicit cast only" in the conversion table.
    for sql in [
        "SELECT TRUE UNION SELECT 1",
        "SELECT 1 UNION ALL SELECT TRUE",
        "SELECT TRUE a UNION BY NAME SELECT 1 a",
        "SELECT TRUE INTERSECT SELECT 1",
        "SELECT 1 EXCEPT SELECT TRUE",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("boolean and number do not share a set-operation type");
        assert!(
            error.to_string().contains("incompatible types"),
            "{sql}: unexpected error {error}"
        );
    }

    // A text branch is converted to the numeric type, so a value that is not a
    // number fails during conversion rather than at compile time.
    harness
        .exec("CREATE OR REPLACE TABLE mixed (i INTEGER, s VARCHAR)")
        .await;
    harness.exec("INSERT INTO mixed VALUES (1, 'a')").await;
    let error = harness
        .try_exec("SELECT i FROM mixed UNION SELECT s FROM mixed")
        .await
        .expect_err("'a' does not convert to a number");
    // Live reports the conversion failure with the numeric-conversion error, not
    // a cast message: `100038 (22018) Numeric value 'a' is not recognized`.
    assert_eq!(error.code(), "100038", "{error}");
    assert_eq!(
        error.to_string(),
        "Numeric value 'a' is not recognized",
        "{error}"
    );
    assert!(!error.to_string().contains("incompatible types"), "{error}");
}

#[tokio::test]
async fn intersect_and_except_take_no_quantifier() {
    let mut harness = Harness::new().await;
    // The syntax block on `sql-reference/operators-query` gives `UNION` an
    // optional quantifier and `BY NAME`; `INTERSECT` and `MINUS`/`EXCEPT` take
    // neither, so these are syntax errors rather than set operations.
    for sql in [
        "SELECT 1 INTERSECT ALL SELECT 1",
        "SELECT 1 INTERSECT DISTINCT SELECT 1",
        "SELECT 1 INTERSECT BY NAME SELECT 1",
        "SELECT 1 EXCEPT ALL SELECT 1",
        "SELECT 1 MINUS ALL SELECT 1",
        "SELECT 1 EXCEPT BY NAME SELECT 1",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("the quantifier is not part of the grammar");
        assert!(
            error.to_string().contains("syntax error"),
            "{sql}: unexpected error {error}"
        );
    }

    // `UNION` still accepts them.
    let result = harness.exec("SELECT 1 UNION ALL SELECT 1").await;
    assert_eq!(rows(&result).len(), 2);
}

#[tokio::test]
async fn timestamp_tz_set_operations_compare_utc_times() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE tz (ts TIMESTAMP_TZ(6))")
        .await;
    harness
        .exec("INSERT INTO tz VALUES ('2024-01-01 10:00:00 +0100'), ('2024-01-01 11:00:00 +0200')")
        .await;

    // Both rows are the same UTC time with different offsets, and Snowflake
    // compares `TIMESTAMP_TZ` values by their UTC time
    // (`sql-reference/data-types-datetime`), so every distinct form collapses.
    for sql in [
        "SELECT ts FROM tz UNION SELECT ts FROM tz",
        "(SELECT ts FROM tz) UNION (SELECT ts FROM tz)",
        "SELECT ts AS t FROM tz UNION BY NAME SELECT ts AS t FROM tz",
        "SELECT ts AS t FROM tz UNION DISTINCT BY NAME SELECT ts AS t FROM tz",
        "SELECT ts FROM tz INTERSECT SELECT ts FROM tz",
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(rows(&result).len(), 1, "{sql}");
    }
    let result = harness
        .exec("SELECT ts FROM tz EXCEPT SELECT ts FROM tz")
        .await;
    assert!(rows(&result).is_empty());

    // `UNION ALL` keeps every row.
    let result = harness
        .exec("SELECT ts FROM tz UNION ALL SELECT ts FROM tz")
        .await;
    assert_eq!(rows(&result).len(), 4);

    // `UNION BY NAME` matches the column even when it sits at a different
    // position in each branch, so the offsets do not land on another column.
    let result = harness
        .exec("SELECT ts, 1 x FROM tz UNION BY NAME SELECT 2 y, ts FROM tz")
        .await;
    assert_eq!(column_names(&result), vec!["TS", "X", "Y"]);
    // A set operation has no row order of its own, so compare the multiset.
    assert_eq!(
        sorted(rows(&result)),
        sorted(vec![
            vec!["2024-01-01T09:00:00Z", "1", ""],
            vec!["2024-01-01T09:00:00Z", "", "2"]
        ])
    );

    // A union that carries offsets and also widens a column keeps both.
    for (sql, expected) in [
        (
            "SELECT 1 a, ts FROM tz UNION SELECT 2.5, ts FROM tz",
            vec![
                vec!["1.0", "2024-01-01T09:00:00Z"],
                vec!["2.5", "2024-01-01T09:00:00Z"],
            ],
        ),
        (
            "SELECT ts AS t, 1 a FROM tz UNION BY NAME SELECT ts AS t, 2.5 AS a FROM tz",
            vec![
                vec!["2024-01-01T09:00:00Z", "1.0"],
                vec!["2024-01-01T09:00:00Z", "2.5"],
            ],
        ),
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(sorted(rows(&result)), sorted(expected), "{sql}");
    }
}

/// `UNION`/`INTERSECT`/`EXCEPT` return their rows in no particular order, so a
/// test that pins their content must compare a multiset. An assertion that
/// depends on the planner's dedup order fails intermittently.
fn sorted<I, R>(rows: I) -> Vec<Vec<String>>
where
    I: IntoIterator<Item = R>,
    R: IntoIterator,
    R::Item: Into<String>,
{
    let mut rows = rows
        .into_iter()
        .map(|row| row.into_iter().map(Into::into).collect::<Vec<String>>())
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

#[tokio::test]
async fn time_travel_reads_previous_versions() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE tt (id INTEGER, v VARCHAR)")
        .await;
    harness.exec("INSERT INTO tt VALUES (1, 'a')").await;
    tick().await;
    let after_insert = now_rfc3339();

    harness.exec("UPDATE tt SET v = 'b' WHERE id = 1").await;
    tick().await;
    let after_update = now_rfc3339();

    harness.exec("DELETE FROM tt WHERE id = 1").await;
    tick().await;

    let at_insert = harness
        .exec(&format!(
            "SELECT * FROM tt AT(TIMESTAMP => '{after_insert}'::TIMESTAMP_TZ)"
        ))
        .await;
    assert_eq!(rows(&at_insert), vec![vec!["1", "a"]]);

    let at_update = harness
        .exec(&format!(
            "SELECT * FROM tt AT(TIMESTAMP => '{after_update}'::TIMESTAMP_TZ)"
        ))
        .await;
    assert_eq!(rows(&at_update), vec![vec!["1", "b"]]);

    let before_update = harness
        .exec(&format!(
            "SELECT * FROM tt BEFORE(TIMESTAMP => '{after_update}'::TIMESTAMP_TZ)"
        ))
        .await;
    assert_eq!(rows(&before_update), vec![vec!["1", "a"]]);

    // Existing rows are untouched by Time Travel.
    let current = harness.exec("SELECT COUNT(*) FROM tt").await;
    assert_eq!(rows(&current), vec![vec!["0"]]);

    // A column added later is absent from the historical schema.
    harness
        .exec("ALTER TABLE tt ADD COLUMN extra INTEGER")
        .await;
    let historical = harness
        .exec(&format!(
            "SELECT * FROM tt AT(TIMESTAMP => '{after_update}'::TIMESTAMP_TZ)"
        ))
        .await;
    assert_eq!(column_names(&historical), vec!["ID", "V"]);
}

#[tokio::test]
async fn time_travel_offset_counts_seconds_back() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE ofs (id INTEGER, v VARCHAR)")
        .await;
    harness.exec("INSERT INTO ofs VALUES (1, 'a')").await;
    // The only timing-sensitive test: `OFFSET` is a number of seconds, so "one
    // second ago" needs a real second between the insert and the update.
    tokio::time::sleep(std::time::Duration::from_millis(1050)).await;
    harness.exec("UPDATE ofs SET v = 'b' WHERE id = 1").await;
    tick().await;

    let past = harness.exec("SELECT * FROM ofs AT(OFFSET => -1)").await;
    assert_eq!(rows(&past), vec![vec!["1", "a"]]);

    let now = harness.exec("SELECT * FROM ofs AT(OFFSET => 0)").await;
    assert_eq!(rows(&now), vec![vec!["1", "b"]]);
}

#[tokio::test]
async fn time_travel_by_statement_id() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE st (id INTEGER)")
        .await;
    harness.exec("INSERT INTO st VALUES (1)").await;
    // `AT/BEFORE(STATEMENT => …)` resolves through the statement's completion
    // time, so it needs no clock gap between the two inserts.
    let update = harness.exec("INSERT INTO st VALUES (2)").await;

    let after = harness
        .exec(&format!(
            "SELECT COUNT(*) FROM st AT(STATEMENT => '{}')",
            update.handle
        ))
        .await;
    assert_eq!(rows(&after), vec![vec!["2"]]);

    let before = harness
        .exec(&format!(
            "SELECT COUNT(*) FROM st BEFORE(STATEMENT => '{}')",
            update.handle
        ))
        .await;
    assert_eq!(rows(&before), vec![vec!["1"]]);

    let error = harness
        .try_exec("SELECT * FROM st AT(STATEMENT => 'missing')")
        .await
        .expect_err("an unknown statement id must be rejected");
    assert!(error.to_string().contains("not found"), "{error}");
}

#[tokio::test]
async fn changes_reports_row_level_cdc() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE cdc (id INTEGER, v VARCHAR)")
        .await;
    harness.exec("INSERT INTO cdc VALUES (1, 'a')").await;
    tick().await;
    let start = now_rfc3339();
    harness.exec("UPDATE cdc SET v = 'b' WHERE id = 1").await;
    tick().await;
    let end = now_rfc3339();

    let result = harness
        .exec(&format!(
            "SELECT * FROM cdc CHANGES(INFORMATION => DEFAULT) \
             AT(TIMESTAMP => '{start}'::TIMESTAMP_TZ) END(TIMESTAMP => '{end}'::TIMESTAMP_TZ)"
        ))
        .await;
    assert_eq!(
        column_names(&result),
        vec![
            "ID",
            "V",
            "_METADATA$ACTION",
            "_METADATA$ISUPDATE",
            "_METADATA$ROW_ID"
        ]
    );
    let rows = rows(&result);
    assert_eq!(rows.len(), 2, "one delete and one insert: {rows:?}");
    assert!(rows.iter().any(|row| row[2] == "DELETE" && row[1] == "a"));
    assert!(rows.iter().any(|row| row[2] == "INSERT" && row[1] == "b"));
    assert!(rows.iter().all(|row| row[3] == "false"));
}

#[tokio::test]
async fn result_scan_reads_a_previous_result() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE rs (id INTEGER)")
        .await;
    harness.exec("INSERT INTO rs VALUES (1), (2)").await;

    let first = harness.exec("SELECT id FROM rs ORDER BY id").await;
    let handle = first.handle.clone();

    let scanned = harness
        .exec(&format!("SELECT * FROM TABLE(RESULT_SCAN('{handle}'))"))
        .await;
    assert_eq!(rows(&scanned), vec![vec!["1"], vec!["2"]]);

    let last = harness
        .exec("SELECT * FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))")
        .await;
    assert_eq!(rows(&last), vec![vec!["1"], vec!["2"]]);

    let error = harness
        .try_exec("SELECT * FROM TABLE(RESULT_SCAN('missing'))")
        .await
        .expect_err("an unknown statement id must be rejected");
    assert!(error.to_string().contains("not found"), "{error}");
}

#[tokio::test]
async fn temporary_tables_have_no_time_travel() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TEMPORARY TABLE tmp (id INTEGER)")
        .await;
    harness.exec("INSERT INTO tmp VALUES (1)").await;
    tick().await;

    let error = harness
        .try_exec(&format!(
            "SELECT * FROM tmp AT(TIMESTAMP => '{}'::TIMESTAMP_TZ)",
            now_rfc3339()
        ))
        .await
        .expect_err("temporary tables have a 0-day retention window");
    assert!(error.to_string().contains("retention"), "{error}");
}

#[tokio::test]
async fn time_travel_before_the_first_version_is_an_error() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE early (id INTEGER)")
        .await;
    harness.exec("INSERT INTO early VALUES (1)").await;
    tick().await;

    // Delta would resolve this to the first version; Snowflake fails it.
    let error = harness
        .try_exec("SELECT * FROM early AT(TIMESTAMP => '2000-01-01 00:00:00'::TIMESTAMP_TZ)")
        .await
        .expect_err("a timestamp before the table existed must be rejected");
    assert_eq!(error.code(), "000707", "{error}");
    assert!(
        error
            .to_string()
            .contains("Time travel data is not available"),
        "{error}"
    );
}

#[tokio::test]
async fn match_recognize_finds_patterns() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE stock (sym VARCHAR, ts INTEGER, price INTEGER)")
        .await;
    harness
        .exec(
            "INSERT INTO stock VALUES \
             ('ACME', 1, 100), ('ACME', 2, 90), ('ACME', 3, 80), ('ACME', 4, 95), \
             ('ACME', 5, 100), ('ACME', 6, 85), ('ACME', 7, 75), ('ACME', 8, 90)",
        )
        .await;

    // ONE ROW PER MATCH returns the partition columns and the measures only.
    let result = harness
        .exec(
            "SELECT * FROM stock MATCH_RECOGNIZE (\
               PARTITION BY sym ORDER BY ts \
               MEASURES FIRST(price) AS first_price, LAST(price) AS last_price, \
                        MATCH_NUMBER() AS n \
               ONE ROW PER MATCH PATTERN (DOWN+ UP+) \
               DEFINE DOWN AS price < 90, UP AS price >= 90)",
        )
        .await;
    assert_eq!(
        column_names(&result),
        vec!["SYM", "FIRST_PRICE", "LAST_PRICE", "N"]
    );
    // `UP+` is greedy, so the first match also swallows the 100 that follows.
    assert_eq!(
        rows(&result),
        vec![
            vec!["ACME", "80", "100", "1"],
            vec!["ACME", "85", "90", "2"],
        ]
    );

    // ALL ROWS PER MATCH returns every row of the match plus the measures.
    let result = harness
        .exec(
            "SELECT * FROM stock MATCH_RECOGNIZE (\
               PARTITION BY sym ORDER BY ts \
               MEASURES CLASSIFIER() AS c, MATCH_NUMBER() AS n \
               ALL ROWS PER MATCH PATTERN (DOWN UP) \
               DEFINE DOWN AS price < 90, UP AS price >= 90) \
             ORDER BY ts",
        )
        .await;
    assert_eq!(column_names(&result), vec!["SYM", "TS", "PRICE", "C", "N"]);
    assert_eq!(
        rows(&result),
        vec![
            vec!["ACME", "3", "80", "DOWN", "1"],
            vec!["ACME", "4", "95", "UP", "1"],
            vec!["ACME", "7", "75", "DOWN", "2"],
            vec!["ACME", "8", "90", "UP", "2"],
        ]
    );

    // Aggregates in MEASURES are computed over the rows of each match.
    let result = harness
        .exec(
            "SELECT * FROM stock MATCH_RECOGNIZE (\
               PARTITION BY sym ORDER BY ts \
               MEASURES COUNT(*) AS n, SUM(price) AS total, MIN(price) AS lo, MAX(price) AS hi \
               ONE ROW PER MATCH PATTERN (A{2}) DEFINE A AS price > 0)",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["ACME", "2", "190", "90", "100"],
            vec!["ACME", "2", "175", "80", "95"],
            vec!["ACME", "2", "185", "85", "100"],
            vec!["ACME", "2", "165", "75", "90"],
        ]
    );

    // A pattern that never matches still has its column layout.
    let result = harness
        .exec(
            "SELECT * FROM stock MATCH_RECOGNIZE (\
               PARTITION BY sym ORDER BY ts MEASURES FIRST(price) AS p \
               PATTERN (A B) DEFINE A AS price < 0, B AS price > 0)",
        )
        .await;
    assert_eq!(column_names(&result), vec!["SYM", "P"]);
    assert!(rows(&result).is_empty());
}

#[tokio::test]
async fn match_recognize_rejects_unsupported_patterns() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE OR REPLACE TABLE mr (n INTEGER)").await;
    harness.exec("INSERT INTO mr VALUES (1)").await;

    for (sql, expected) in [
        (
            "SELECT * FROM mr MATCH_RECOGNIZE (ORDER BY n PATTERN (PERMUTE(A, B)) \
             DEFINE A AS n = 1, B AS n = 1)",
            "PERMUTE",
        ),
        (
            "SELECT * FROM mr MATCH_RECOGNIZE (ORDER BY n PATTERN (^ A) DEFINE A AS n = 1)",
            "boundary symbol",
        ),
        (
            "SELECT * FROM mr MATCH_RECOGNIZE (ORDER BY n MEASURES count(*) AS c \
             ALL ROWS PER MATCH WITH UNMATCHED ROWS PATTERN (A) DEFINE A AS n = 1)",
            "WITH UNMATCHED ROWS",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("the pattern must be rejected instead of guessed");
        assert!(
            error.to_string().contains(expected),
            "{sql}: unexpected error {error}"
        );
    }
}

#[tokio::test]
async fn resample_fills_missing_points() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE sensor (device VARCHAR, unixtime INTEGER, temp NUMBER(6,4))")
        .await;
    harness
        .exec(
            "INSERT INTO sensor VALUES ('D3', 100, 36.11), ('D3', 101, 35.29), \
             ('D3', 102, 40.00), ('D3', 104, 38.04)",
        )
        .await;

    // Input rows keep their own values; the missing 103 becomes a generated row.
    let result = harness
        .exec("SELECT * FROM sensor RESAMPLE(USING unixtime INCREMENT BY 1) ORDER BY unixtime")
        .await;
    assert_eq!(column_names(&result), vec!["DEVICE", "UNIXTIME", "TEMP"]);
    assert_eq!(
        rows(&result),
        vec![
            vec!["D3", "100", "36.1100"],
            vec!["D3", "101", "35.2900"],
            vec!["D3", "102", "40.0000"],
            vec!["", "103", ""],
            vec!["D3", "104", "38.0400"],
        ]
    );

    // Metadata columns mark generated rows and expose the bucket start.
    let result = harness
        .exec(
            "SELECT * FROM sensor RESAMPLE(USING unixtime INCREMENT BY 2 \
             METADATA_COLUMNS IS_GENERATED() AS gen, BUCKET_START()) ORDER BY unixtime",
        )
        .await;
    assert_eq!(
        column_names(&result),
        vec!["DEVICE", "UNIXTIME", "TEMP", "GEN", "BUCKET_START"]
    );
    let rows = rows(&result);
    assert_eq!(
        rows.len(),
        4,
        "two rows share bucket 100, then 102 and 104: {rows:?}"
    );
    assert_eq!(rows[0], vec!["D3", "100", "36.1100", "false", "100"]);
    assert_eq!(rows[1], vec!["D3", "101", "35.2900", "false", "100"]);
    assert_eq!(rows[2], vec!["D3", "102", "40.0000", "false", "102"]);
    assert_eq!(rows[3], vec!["D3", "104", "38.0400", "false", "104"]);
}

#[tokio::test]
async fn resample_over_timestamps_fills_each_partition() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE temps (city VARCHAR, observed TIMESTAMP_NTZ, deg INTEGER)")
        .await;
    harness
        .exec(
            "INSERT INTO temps VALUES \
             ('Big Bear', '2024-01-01 00:00:00', 10), ('Big Bear', '2024-01-01 00:15:00', 12), \
             ('Atlanta', '2024-01-01 00:05:00', 20)",
        )
        .await;

    let result = harness
        .exec(
            "SELECT * FROM temps RESAMPLE(USING observed INCREMENT BY INTERVAL '5 minutes' \
             PARTITION BY city) ORDER BY city, observed",
        )
        .await;
    let rows = rows(&result);
    assert_eq!(
        rows.len(),
        5,
        "one Atlanta row, four Big Bear buckets: {rows:?}"
    );
    // Generated rows keep the partition value and the bucket start, with NULLs
    // everywhere else.
    assert_eq!(rows[0], vec!["Atlanta", "2024-01-01T00:05:00", "20"]);
    assert_eq!(rows[1], vec!["Big Bear", "2024-01-01T00:00:00", "10"]);
    assert_eq!(rows[2], vec!["Big Bear", "2024-01-01T00:05:00", ""]);
    assert_eq!(rows[3], vec!["Big Bear", "2024-01-01T00:10:00", ""]);
    assert_eq!(rows[4], vec!["Big Bear", "2024-01-01T00:15:00", "12"]);
}

#[tokio::test]
async fn resample_rejects_invalid_clauses() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE res (n INTEGER, observed TIMESTAMP_NTZ)")
        .await;
    harness
        .exec("INSERT INTO res VALUES (1, '2024-01-01 00:00:00')")
        .await;

    for (sql, expected) in [
        (
            "SELECT * FROM res RESAMPLE(USING missing INCREMENT BY 1)",
            "missing",
        ),
        (
            "SELECT * FROM res RESAMPLE(USING n INCREMENT BY 0)",
            "positive",
        ),
        (
            "SELECT * FROM res RESAMPLE(USING n INCREMENT BY INTERVAL '1 day')",
            "date/time",
        ),
        (
            "SELECT * FROM res RESAMPLE(USING observed INCREMENT BY INTERVAL '1 month')",
            "not supported",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("the clause must be rejected instead of guessed");
        assert!(
            error.to_string().contains(expected),
            "{sql}: unexpected error {error}"
        );
    }
}

#[tokio::test]
async fn views_query_and_nest() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE base (id INTEGER, name VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO base VALUES (1, 'a'), (2, 'b')")
        .await;
    harness
        .exec("CREATE OR REPLACE VIEW v AS SELECT id, name FROM base WHERE id > 0")
        .await;

    let result = harness.exec("SELECT * FROM v ORDER BY id").await;
    assert_eq!(rows(&result), vec![vec!["1", "a"], vec!["2", "b"]]);

    // Views nest, and column resolution sees through them.
    harness
        .exec("CREATE OR REPLACE VIEW v2 AS SELECT * FROM v WHERE id > 1")
        .await;
    let result = harness.exec("SELECT * FROM v2").await;
    assert_eq!(rows(&result), vec![vec!["2", "b"]]);

    let result = harness
        .exec("SELECT * RENAME name AS label FROM v ORDER BY id")
        .await;
    assert_eq!(column_names(&result), vec!["ID", "LABEL"]);
}

#[tokio::test]
async fn views_are_late_bound() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE bound (id INTEGER, name VARCHAR)")
        .await;
    harness.exec("INSERT INTO bound VALUES (1, 'a')").await;
    harness
        .exec("CREATE OR REPLACE VIEW bound_view AS SELECT id, name FROM bound")
        .await;

    // Replacing the base table is reflected by the next query.
    harness
        .exec("CREATE OR REPLACE TABLE bound (id INTEGER, name VARCHAR)")
        .await;
    harness.exec("INSERT INTO bound VALUES (7, 'z')").await;
    let result = harness.exec("SELECT * FROM bound_view").await;
    assert_eq!(rows(&result), vec![vec!["7", "z"]]);
}

#[tokio::test]
async fn view_metadata_and_drop() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE meta (id INTEGER)")
        .await;
    harness
        .exec("CREATE OR REPLACE VIEW meta_view AS SELECT id FROM meta")
        .await;

    // `SHOW TABLES` is tables only (`sql-reference/sql/show-tables`); a view is
    // listed by `SHOW OBJECTS` (with `kind = 'VIEW'`) and by `SHOW VIEWS`.
    let tables = rows(&harness.exec("SHOW TABLES").await);
    assert!(
        tables.iter().all(|row| row[1] != "META_VIEW"),
        "a view leaked into SHOW TABLES: {tables:?}"
    );
    let objects = harness.exec("SHOW OBJECTS").await;
    let view_row = rows(&objects)
        .into_iter()
        .find(|row| row[1] == "META_VIEW")
        .expect("the view is listed by SHOW OBJECTS");
    assert_eq!(view_row[4], "VIEW");

    let definitions = harness
        .exec(
            "SELECT table_name, view_definition FROM information_schema.views \
             ORDER BY table_name",
        )
        .await;
    let definitions = rows(&definitions);
    assert!(
        definitions
            .iter()
            .any(|row| row[0] == "META_VIEW" && row[1].to_lowercase().contains("meta")),
        "{definitions:?}"
    );

    harness.exec("DROP VIEW meta_view").await;
    let error = harness
        .try_exec("SELECT * FROM meta_view")
        .await
        .expect_err("the view is gone");
    assert!(error.to_string().contains("not found"), "{error}");
}

#[tokio::test]
async fn view_definitions_are_validated() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE vt (id INTEGER)")
        .await;
    harness
        .exec("CREATE OR REPLACE VIEW vv AS SELECT id FROM vt")
        .await;

    for (sql, expected) in [
        ("CREATE VIEW vv AS SELECT 1", "already exists"),
        ("CREATE MATERIALIZED VIEW mv AS SELECT 1", "materialized"),
        ("CREATE VIEW missing_ref AS SELECT * FROM nope", "nope"),
        (
            "CREATE VIEW mismatch (a, b) AS SELECT id FROM vt",
            "columns",
        ),
        ("DROP VIEW absent", "does not exist"),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("the definition must be rejected");
        assert!(
            error.to_string().contains(expected),
            "{sql}: unexpected error {error}"
        );
    }
}

#[tokio::test]
async fn a_view_body_can_define_and_read_a_cte() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE sales (region VARCHAR, amount INTEGER)")
        .await;
    harness
        .exec("INSERT INTO sales VALUES ('n', 1), ('n', 2), ('s', 10)")
        .await;

    // The CTE is read with `*`, which is the documented shape
    // (`sql-reference/sql/create-view`: "Create a view using a recursive CTE,
    // and then query the view"): the create statement has to derive the view's
    // columns from the CTE, not from a base table of the same name.
    harness
        .exec(
            "CREATE OR REPLACE VIEW totals AS \
             WITH per_region AS (SELECT region, SUM(amount) AS total FROM sales GROUP BY region) \
             SELECT * FROM per_region",
        )
        .await;
    let result = harness.exec("SELECT * FROM totals ORDER BY region").await;
    assert_eq!(column_names(&result), vec!["REGION", "TOTAL"]);
    assert_eq!(
        rows(&result),
        vec![vec!["n", "3"], vec!["s", "10"]],
        "a CTE in the view body resolves against the view's own tables"
    );

    // Late binding holds through the CTE.
    harness.exec("INSERT INTO sales VALUES ('e', 100)").await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM totals ORDER BY region").await),
        vec![vec!["e", "100"], vec!["n", "3"], vec!["s", "10"]]
    );

    // A CTE in a derived table, and a CTE read from another CTE.
    harness
        .exec(
            "CREATE OR REPLACE VIEW nested AS \
             WITH first AS (SELECT region, amount FROM sales), \
                  second AS (SELECT region FROM first WHERE amount > 2) \
             SELECT * FROM (SELECT region FROM second) q",
        )
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM nested ORDER BY region").await),
        vec![vec!["e"], vec!["s"]]
    );

    // A qualified reference is never a binding: `db.sch.v` is the view even when
    // the query also binds `v`.
    harness
        .exec("CREATE OR REPLACE VIEW real_view AS SELECT region FROM sales")
        .await;
    let result = harness
        .exec(
            "WITH real_view AS (SELECT 'x' AS region) \
             SELECT * FROM emulator_db.public.real_view ORDER BY region",
        )
        .await;
    assert_eq!(
        rows(&result),
        // Every `sales` row, including the second `n`.
        vec![vec!["e"], vec!["n"], vec!["n"], vec!["s"]],
        "a qualified name must not be read as the CTE"
    );
    // The unqualified one is the CTE, as in Snowflake.
    let result = harness
        .exec("WITH real_view AS (SELECT 'x' AS region) SELECT * FROM real_view")
        .await;
    assert_eq!(rows(&result), vec![vec!["x"]]);

    // A CTE whose name is also a table's: the binding wins, in the view body and
    // in a plain query alike (`sql-reference/constructs/with`).
    harness
        .exec(
            "CREATE OR REPLACE VIEW shadows AS WITH sales AS (SELECT 42 AS x) SELECT * FROM sales",
        )
        .await;
    let result = harness.exec("SELECT * FROM shadows").await;
    assert_eq!(column_names(&result), vec!["X"]);
    assert_eq!(rows(&result), vec![vec!["42"]]);
    let result = harness
        .exec("WITH sales AS (SELECT 42 AS x) SELECT * FROM sales")
        .await;
    assert_eq!(rows(&result), vec![vec!["42"]]);
}

#[tokio::test]
async fn recursive_views_are_recursive_ctes() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE OR REPLACE TABLE employees (title VARCHAR, employee_id INTEGER, manager_id INTEGER)",
        )
        .await;
    harness
        .exec(
            "INSERT INTO employees VALUES \
             ('President', 1, NULL), ('VP Engineering', 10, 1), \
             ('Programmer', 100, 10)",
        )
        .await;

    // The documented example: the recursive clause names the view itself
    // (`sql-reference/sql/create-view`, "Recursive views"). The anchor's NULL is
    // cast because the planner types the column from the anchor alone.
    harness
        .exec(
            "CREATE RECURSIVE VIEW hierarchy (title, employee_id, manager_id, mgr_id) AS (\n  \
             SELECT title, employee_id, manager_id, CAST(NULL AS INTEGER) \
             FROM employees WHERE manager_id IS NULL\n  \
             UNION ALL\n  \
             SELECT e.title, e.employee_id, e.manager_id, h.employee_id \
             FROM employees e INNER JOIN hierarchy h ON h.employee_id = e.manager_id\n)",
        )
        .await;
    assert_eq!(
        rows(
            &harness
                .exec("SELECT * FROM hierarchy ORDER BY employee_id")
                .await
        ),
        vec![
            vec!["President", "1", "", ""],
            vec!["VP Engineering", "10", "1", "1"],
            vec!["Programmer", "100", "10", "10"],
        ]
    );

    // The same statement with the flags Snowflake documents around it.
    harness
        .exec(
            "CREATE OR REPLACE SECURE RECURSIVE VIEW IF NOT EXISTS chain (n) AS \
             (SELECT 1 UNION ALL SELECT n + 1 FROM chain WHERE n < 3)",
        )
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM chain ORDER BY n").await),
        vec![vec!["1"], vec!["2"], vec!["3"]]
    );

    // The documented example verbatim (`sql-reference/sql/create-view`, "Recursive
    // views"): the anchor's `NULL` takes the type the recursive branch produces, so
    // the rows below it carry a manager instead of NULL (`recursive_typing`).
    harness
        .exec(
            "CREATE VIEW doc_hierarchy \
             (title, employee_id, manager_id, mgr_employee_id, mgr_title) AS (\n  \
             WITH RECURSIVE h \
             (title, employee_id, manager_id, mgr_employee_id, mgr_title) AS (\n    \
               SELECT title, employee_id, manager_id, NULL, 'President' \
               FROM employees WHERE manager_id IS NULL\n    \
               UNION ALL\n    \
               SELECT e.title, e.employee_id, e.manager_id, h.employee_id, h.title \
               FROM employees e INNER JOIN h ON h.employee_id = e.manager_id\n  \
             )\n  \
             SELECT * FROM h\n)",
        )
        .await;
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT title, mgr_employee_id, mgr_title FROM doc_hierarchy \
                     ORDER BY employee_id"
                )
                .await
        ),
        vec![
            vec!["President", "", "President"],
            vec!["VP Engineering", "1", "President"],
            vec!["Programmer", "10", "VP Engineering"],
        ]
    );
    // The inferred type is written into the body the view expands to, once, at
    // creation, so reading the view plans its body once (`recursive_typing`).
    let stored = harness
        .catalog()
        .view_definition("emulator_db", "public", "doc_hierarchy")
        .await
        .expect("the view is in the catalog");
    assert!(
        stored.sql.contains("CAST(NULL AS"),
        "the body the view expands to keeps the anchor's inferred type: {}",
        stored.sql
    );
    // What is *reported* is the statement as issued — its own spacing, and none
    // of the qualification or typing the body carries.
    let reported = rows(
        &harness
            .exec(
                "SELECT view_definition FROM information_schema.views \
                 WHERE table_name = 'DOC_HIERARCHY'",
            )
            .await,
    );
    assert!(
        reported[0][0].starts_with("CREATE VIEW doc_hierarchy (title, employee_id"),
        "the reported definition is the statement as issued: {}",
        reported[0][0]
    );
    assert!(
        !reported[0][0].contains("CAST(NULL AS"),
        "the reported definition is not the rewritten body: {}",
        reported[0][0]
    );

    // No column list: the view takes the anchor branch's names.
    harness
        .exec(
            "CREATE RECURSIVE VIEW unnamed AS \
             (SELECT 1 AS n UNION ALL SELECT n + 1 FROM unnamed WHERE n < 2)",
        )
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM unnamed ORDER BY n").await),
        vec![vec!["1"], vec!["2"]]
    );
    assert_eq!(
        column_names(&harness.exec("SELECT * FROM unnamed").await),
        vec!["N"]
    );
    // The anchor's spelling is the one `DESCRIBE` reports, as it is for a plain
    // view's unquoted alias.
    assert_eq!(
        rows(&harness.exec("DESCRIBE VIEW unnamed").await)[0][0],
        "N"
    );

    // A `WITH` of the view's own moves out of the recursive CTE, which the planner
    // would not bind, and the flag is recovered per statement, so a batch works.
    harness
        .exec(
            "CREATE TABLE batch_base (n INTEGER); \
             CREATE RECURSIVE VIEW batch_chain (n) AS (\
               WITH seed AS (SELECT 1 AS n) SELECT n FROM seed \
               UNION ALL SELECT n + 1 FROM batch_chain WHERE n < 2)",
        )
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM batch_chain ORDER BY n").await),
        vec![vec!["1"], vec!["2"]]
    );

    // A name that needs quoting survives: the stored definition is re-parsed on
    // every read, so both the view's name and the CTE's column names are quoted.
    harness
        .exec(
            "CREATE RECURSIVE VIEW \"My View\" (\"N\") AS \
             (SELECT 1 UNION ALL SELECT \"N\" + 1 FROM \"My View\" WHERE \"N\" < 2)",
        )
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM \"My View\" ORDER BY 1").await),
        vec![vec!["1"], vec!["2"]]
    );

    // A column no branch can type is reported, not answered as NULL: here the
    // recursive branch only re-emits the anchor's `NULL`, so there is nothing to
    // infer from. The check looks through the parentheses the branches are in.
    let error = harness
        .try_exec(
            "CREATE RECURSIVE VIEW paren_null (n, m) AS \
             ((SELECT 1, NULL) UNION ALL SELECT n + 1, m FROM paren_null WHERE n < 2)",
        )
        .await
        .expect_err("a column neither branch types must be reported");
    assert!(
        error
            .to_string()
            .contains("cannot infer the type of column 1"),
        "unexpected error: {error}"
    );

    // The view is replaced like any other, and a column list that disagrees with
    // the body is still rejected at creation.
    harness
        .exec(
            "CREATE OR REPLACE RECURSIVE VIEW chain (n) AS \
             (SELECT 1 UNION ALL SELECT n + 1 FROM chain WHERE n < 2)",
        )
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM chain ORDER BY n").await),
        vec![vec!["1"], vec!["2"]]
    );
    let error = harness
        .try_exec(
            "CREATE RECURSIVE VIEW broken (a, b) AS \
             (SELECT 1 UNION ALL SELECT n + 1 FROM broken WHERE n < 2)",
        )
        .await
        .expect_err("a mismatched column list must be rejected");
    assert!(error.to_string().contains("columns"), "{error}");
}

/// A recursive CTE's column takes its type from both branches, as in Snowflake: a
/// bare `NULL` in the anchor takes the type the recursive branch produces
/// (`engine/recursive_typing`). The planner types it from the anchor alone, which
/// would answer NULL for every row below it.
#[tokio::test]
async fn recursive_anchor_nulls_take_the_branch_type() {
    let mut harness = Harness::new().await;

    for (sql, expected) in [
        (
            // The aliases are the planner's: two unaliased `NULL`s collide on
            // their expression name, in any projection.
            "WITH RECURSIVE r (n, label, flag) AS (\
               SELECT 1, NULL AS label, NULL AS flag \
               UNION ALL SELECT n + 1, 'x', n > 1 FROM r WHERE n < 2) \
             SELECT * FROM r ORDER BY n",
            vec![vec!["1", "", ""], vec!["2", "x", "false"]],
        ),
        (
            "WITH RECURSIVE r (n, f) AS (\
               SELECT 1, NULL \
               UNION ALL SELECT n + 1, n / 2.0 FROM r WHERE n < 2) \
             SELECT * FROM r ORDER BY n",
            vec![vec!["1", ""], vec!["2", "0.500000"]],
        ),
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(rows(&result), expected, "{sql}");
    }

    // A declared timestamp column is inferred too.
    harness
        .exec("CREATE OR REPLACE TABLE stamps (id INTEGER, at TIMESTAMP_NTZ)")
        .await;
    harness
        .exec("INSERT INTO stamps VALUES (1, '2024-01-01 00:00:00'), (2, '2024-01-02 00:00:00')")
        .await;
    let result = harness
        .exec(
            "WITH RECURSIVE r (n, at) AS (\
               SELECT MIN(id), NULL FROM stamps \
               UNION ALL SELECT e.id, e.at FROM stamps e INNER JOIN r p ON e.id > p.n \
               WHERE p.n < 2) \
             SELECT * FROM r ORDER BY n",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["1", ""], vec!["2", "2024-01-02T00:00:00"],]
    );

    // A column neither branch types is reported instead of answered as NULL.
    let error = harness
        .try_exec(
            "WITH RECURSIVE r (n, m) AS (\
               SELECT 1, NULL UNION ALL SELECT n + 1, m FROM r WHERE n < 2) \
             SELECT * FROM r",
        )
        .await
        .expect_err("a column with no type must be reported");
    assert!(
        error
            .to_string()
            .contains("cannot infer the type of column 1"),
        "unexpected error: {error}"
    );
}

/// The anchor typing reaches every shape a statement can take, not just a
/// top-level `SELECT`: a CTAS body, an `UPDATE`'s scalar subquery, a `VALUES`
/// anchor, and a query inside an expression.
#[tokio::test]
async fn recursive_anchor_typing_reaches_every_statement_shape() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE sink (label VARCHAR)")
        .await;
    harness.exec("INSERT INTO sink VALUES ('old')").await;

    // `CREATE TABLE AS` hands its body to the planner as text, so it types the
    // anchor itself.
    harness
        .exec(
            "CREATE TABLE ctas AS WITH RECURSIVE r (n, m) AS (\
               SELECT 1, NULL UNION ALL SELECT n + 1, 'x' FROM r WHERE n < 2) \
             SELECT * FROM r",
        )
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM ctas ORDER BY n").await),
        vec![vec!["1", ""], vec!["2", "x"]]
    );

    // A recursive CTE inside a scalar subquery of an `UPDATE`.
    harness
        .exec(
            "UPDATE sink SET label = (\
               WITH RECURSIVE r (n, m) AS (\
                 SELECT 1, NULL UNION ALL SELECT n + 1, 'y' FROM r WHERE n < 2) \
               SELECT m FROM r WHERE n = 2)",
        )
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT label FROM sink").await),
        vec![vec!["y"]]
    );

    // A `VALUES` anchor, whose NULL columns are the ones every row leaves NULL.
    assert_eq!(
        rows(
            &harness
                .exec(
                    "WITH RECURSIVE r (n, m) AS (VALUES (1, NULL) \
                     UNION ALL SELECT n + 1, 'z' FROM r WHERE n < 2) \
                     SELECT * FROM r ORDER BY n"
                )
                .await
        ),
        vec![vec!["1", ""], vec!["2", "z"]]
    );

    // A recursive CTE held by an expression rather than a `FROM` clause.
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT (SELECT m FROM (WITH RECURSIVE r (n, m) AS (\
                       SELECT 1, NULL UNION ALL SELECT n + 1, 'w' FROM r WHERE n < 2) \
                       SELECT * FROM r) q WHERE n = 2)"
                )
                .await
        ),
        vec![vec!["w"]]
    );
}

/// The anchor's type is spelled for the planner when it can be, and reported when
/// it cannot — never answered as NULL.
#[tokio::test]
async fn recursive_anchor_type_is_spelled_or_reported() {
    let mut harness = Harness::new().await;

    // `TIME` has a planable target; the branch's value survives.
    assert_eq!(
        rows(
            &harness
                .exec(
                    "WITH RECURSIVE r (n, t) AS (SELECT 1, NULL \
                     UNION ALL SELECT n + 1, TO_TIME('10:11:12') FROM r WHERE n < 2) \
                     SELECT * FROM r ORDER BY n"
                )
                .await
        ),
        vec![vec!["1", ""], vec!["2", "10:11:12"]]
    );

    // A binary column has no cast target this engine plans, and an offset
    // timestamp keeps its offset beside the value: both are reported.
    for projection in ["TO_BINARY('ab')", "'2024-01-01 00:00:00'::TIMESTAMP_LTZ"] {
        let sql = format!(
            "WITH RECURSIVE r (n, v) AS (SELECT 1, NULL \
             UNION ALL SELECT n + 1, {projection} FROM r WHERE n < 2) SELECT * FROM r"
        );
        let error = harness
            .try_exec(&sql)
            .await
            .expect_err("a column with no cast target must be reported");
        assert!(
            error
                .to_string()
                .contains("cannot infer the type of column 1"),
            "{projection}: unexpected error: {error}"
        );
    }
}

#[tokio::test]
async fn views_survive_a_restart() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE restart_base (id INTEGER)")
        .await;
    harness.exec("INSERT INTO restart_base VALUES (1)").await;
    harness
        .exec("CREATE OR REPLACE VIEW restart_view AS SELECT id FROM restart_base")
        .await;

    let mut restarted = harness.restart().await;
    let result = restarted.exec("SELECT * FROM restart_view").await;
    assert_eq!(rows(&result), vec![vec!["1"]]);
}

#[tokio::test]
async fn semantic_views_aggregate_named_metrics() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE orders (id INTEGER, customer_id INTEGER, region VARCHAR, amount NUMBER(10,2))")
        .await;
    harness
        .exec(
            "INSERT INTO orders VALUES (1, 1, 'west', 10), (2, 1, 'west', 20), (3, 2, 'east', 30)",
        )
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE customers (id INTEGER, name VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO customers VALUES (1, 'a'), (2, 'b')")
        .await;
    harness
        .exec(
            "CREATE OR REPLACE SEMANTIC VIEW sales_view \
               TABLES (o AS orders PRIMARY KEY (id), c AS customers PRIMARY KEY (id)) \
               RELATIONSHIPS (o (customer_id) REFERENCES c (id)) \
               FACTS (o.amount AS o.amount) \
               DIMENSIONS (o.region AS o.region, c.name AS c.name) \
               METRICS (o.revenue AS SUM(o.amount), o.total_orders AS COUNT(*))",
        )
        .await;

    // Metrics aggregate over the joined tables, grouped by the dimensions.
    let result = harness
        .exec(
            "SELECT * FROM SEMANTIC_VIEW(sales_view METRICS revenue, total_orders \
             DIMENSIONS region) ORDER BY region",
        )
        .await;
    assert_eq!(
        column_names(&result),
        vec!["REVENUE", "TOTAL_ORDERS", "REGION"]
    );
    assert_eq!(
        rows(&result),
        vec![vec!["30.00", "1", "east"], vec!["30.00", "2", "west"]]
    );

    // A dimension reached through the relationship joins the other table.
    let result = harness
        .exec(
            "SELECT * FROM SEMANTIC_VIEW(sales_view METRICS revenue DIMENSIONS name) ORDER BY name",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["30.00", "a"], vec!["30.00", "b"]]);

    // Facts are not aggregated, and the predicate uses the semantic names.
    let result = harness
        .exec("SELECT * FROM SEMANTIC_VIEW(sales_view FACTS amount DIMENSIONS region) ORDER BY amount")
        .await;
    assert_eq!(rows(&result).len(), 3);
    let result = harness
        .exec("SELECT * FROM SEMANTIC_VIEW(sales_view METRICS revenue WHERE region = 'west')")
        .await;
    assert_eq!(rows(&result), vec![vec!["30.00"]]);
}

#[tokio::test]
async fn semantic_view_definitions_are_validated() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE sv_orders (id INTEGER)")
        .await;
    harness
        .exec("CREATE OR REPLACE SEMANTIC VIEW sv AS TABLES (o AS sv_orders) METRICS (o.n AS COUNT(*))")
        .await;

    for (sql, expected) in [
        ("SELECT * FROM SEMANTIC_VIEW(sv METRICS missing)", "missing"),
        (
            "SELECT * FROM SEMANTIC_VIEW(absent METRICS n)",
            "does not exist",
        ),
        (
            "CREATE SEMANTIC VIEW sv TABLES (o AS sv_orders)",
            "already exists",
        ),
        (
            "CREATE SEMANTIC VIEW bad TABLES (o AS sv_orders) DIMENSIONS (x.y AS 1)",
            "undeclared",
        ),
        (
            "CREATE SEMANTIC VIEW no_tables DIMENSIONS (o.x AS 1)",
            "TABLES",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("the definition must be rejected");
        assert!(
            error.to_string().contains(expected),
            "{sql}: unexpected error {error}"
        );
    }

    harness.exec("DROP SEMANTIC VIEW sv").await;
    let error = harness
        .try_exec("SELECT * FROM SEMANTIC_VIEW(sv METRICS n)")
        .await
        .expect_err("the semantic view is gone");
    assert!(error.to_string().contains("does not exist"), "{error}");
}

/// The statement is classified from its head, token by token. Matching the words
/// anywhere in the text would claim `CREATE OR REPLACE VIEW` (whose body can name
/// a `semantic_*` object or hold the words in a literal), and would read a
/// `COMMENT = 'or replace'` as the modifier.
#[tokio::test]
async fn semantic_view_detection_reads_only_the_statement_head() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE sv_head_orders (id INTEGER)")
        .await;

    // `semantic_orders` puts the word "semantic" in a plain view's name.
    harness
        .exec("CREATE OR REPLACE VIEW semantic_orders AS SELECT 1 AS id")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT * FROM semantic_orders").await),
        vec![vec!["1"]]
    );

    // Both words in a literal, in a statement that creates a table.
    harness
        .exec("CREATE OR REPLACE TABLE sv_head_text AS SELECT 'semantic view' AS note")
        .await;
    assert_eq!(
        rows(&harness.exec("SELECT note FROM sv_head_text").await),
        vec![vec!["semantic view"]]
    );

    // The comment is part of the body, so it does not make the statement a
    // replacement: an existing view still blocks a plain `CREATE`.
    harness
        .exec("CREATE SEMANTIC VIEW sv_head_base TABLES (o AS sv_head_orders)")
        .await;
    let error = harness
        .try_exec(
            "CREATE SEMANTIC VIEW sv_head_base TABLES (o AS sv_head_orders) \
             COMMENT = 'or replace'",
        )
        .await
        .expect_err("the view exists and the statement has no OR REPLACE");
    assert!(error.to_string().contains("already exists"), "{error}");

    // A quoted name that spells `if exists` is a name, not the modifier.
    let error = harness
        .try_exec("DROP SEMANTIC VIEW \"if exists\"")
        .await
        .expect_err("the view does not exist and IF EXISTS was not written");
    assert!(error.to_string().contains("does not exist"), "{error}");

    // `IF EXISTS` still suppresses the missing-object error.
    harness
        .exec("DROP SEMANTIC VIEW IF EXISTS absent_view")
        .await;

    // Trivia before the head is skipped, not treated as a statement of its own.
    harness
        .exec("/* app */ CREATE SEMANTIC VIEW sv_head_prefixed TABLES (o AS sv_head_orders)")
        .await;
    harness
        .exec("-- app\nDROP SEMANTIC VIEW sv_head_prefixed")
        .await;
}

/// The definition is read from the statement as written. A literal that happens
/// to contain a comment marker must not truncate the clauses after it: stripping
/// comments first would end the statement at the `--` inside `'a "--" b'`.
#[tokio::test]
async fn semantic_view_body_survives_a_literal_that_looks_like_a_comment() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE sv_body (id INTEGER)")
        .await;
    harness
        .exec(
            "CREATE SEMANTIC VIEW sv_marker TABLES (b AS sv_body) \
             COMMENT = 'a \"--\" b' METRICS (b.n AS COUNT(*))",
        )
        .await;

    // The metric after the comment is part of the definition, so it resolves and
    // the aggregate answers one row.
    let result = harness
        .exec("SELECT * FROM SEMANTIC_VIEW(sv_marker METRICS n)")
        .await;
    assert_eq!(rows(&result), vec![vec!["0"]]);
}

// ---------------------------------------------------------------------------
// Correlated scalar subqueries
// ---------------------------------------------------------------------------

/// A correlated scalar subquery is evaluated once per outer row
/// (<https://docs.snowflake.com/en/user-guide/querying-subqueries>), which is a
/// position DataFusion only decorrelates in a projection and a filter. The rest
/// are lifted into a hidden column of the row source; every expected value here
/// was read off a live account.
async fn correlated_scalar_setup(harness: &mut Harness) {
    harness
        .exec("CREATE OR REPLACE TABLE corr_customers (id INTEGER, thr INTEGER)")
        .await;
    harness
        .exec("CREATE OR REPLACE TABLE corr_orders (id INTEGER, cid INTEGER, amt INTEGER)")
        .await;
    harness
        .exec("INSERT INTO corr_customers VALUES (1, 5), (2, 50), (3, 0)")
        .await;
    harness
        .exec("INSERT INTO corr_orders VALUES (10, 1, 10), (11, 1, 30), (12, 2, 20), (13, 2, NULL)")
        .await;
}

#[tokio::test]
async fn a_correlated_subquery_runs_once_per_row_inside_an_aggregate() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    // The aggregate argument is per row of `corr_customers`, and the group with
    // no matching order answers NULL, not 0.
    let result = harness
        .exec(
            "SELECT c.id, SUM((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id)) AS s \
             FROM corr_customers c GROUP BY c.id ORDER BY c.id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "30".to_string()],
            vec!["2".to_string(), "20".to_string()],
            vec!["3".to_string(), String::new()],
        ]
    );

    // No GROUP BY: the argument is summed over every outer row.
    let result = harness
        .exec("SELECT SUM((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id)) AS s FROM corr_customers c")
        .await;
    assert_eq!(rows(&result), vec![vec!["50"]]);

    // A window function's argument is per row as well.
    let result = harness
        .exec(
            "SELECT c.id, SUM((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id)) OVER () AS s \
             FROM corr_customers c ORDER BY c.id",
        )
        .await;
    assert_eq!(rows_of(&result, 1), vec!["50", "50", "50"]);

    // An uncorrelated subquery in the same position keeps its own answer, and a
    // subquery nested inside the lifted one belongs to the inner level's pass.
    let result = harness
        .exec("SELECT SUM((SELECT MAX(amt) FROM corr_orders)) AS s FROM corr_customers c")
        .await;
    assert_eq!(rows(&result), vec![vec!["90"]]);
    let result = harness
        .exec(
            "SELECT SUM((SELECT (SELECT MAX(amt) FROM corr_orders) FROM (SELECT 1 AS z) w)) AS s FROM corr_customers c",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["90"]]);
}

#[tokio::test]
async fn a_correlated_subquery_groups_and_takes_a_quoted_alias() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    // `GROUP BY <alias>` reads the projection expression, so the subquery has to
    // be in place before the grouping.
    let result = harness
        .exec(
            "SELECT (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id) AS m, COUNT(*) AS n \
             FROM corr_customers c GROUP BY m ORDER BY m",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["20".to_string(), "1".to_string()],
            vec!["30".to_string(), "1".to_string()],
            vec![String::new(), "1".to_string()],
        ]
    );

    // The position reads the projection item, which now holds the hidden column.
    let result = harness
        .exec(
            "SELECT (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id) AS m, COUNT(*) AS n FROM corr_customers c GROUP BY 1 ORDER BY 1",
        )
        .await;
    assert_eq!(rows_of(&result, 1), vec!["1", "1", "1"]);

    // The expression itself as the group key, named the way the user wrote it.
    let result = harness
        .exec(
            "SELECT (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id), COUNT(*) \
             FROM corr_customers c \
             GROUP BY (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id) ORDER BY 1",
        )
        .await;
    assert_eq!(column_names(&result).len(), 2);
    assert!(
        column_names(&result)[0].contains("CORR_ORDERS"),
        "{:?}",
        column_names(&result)
    );
    assert_eq!(rows_of(&result, 1), vec!["1", "1", "1"]);

    // The row source's own alias is what the wrapper reuses, quoted or not.
    let result = harness
        .exec(
            "SELECT \"Cust\".id, SUM((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = \"Cust\".id)) AS s \
             FROM corr_customers AS \"Cust\" GROUP BY \"Cust\".id ORDER BY 1",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "30".to_string()],
            vec!["2".to_string(), "20".to_string()],
            vec!["3".to_string(), String::new()],
        ]
    );
}

#[tokio::test]
async fn the_lifted_column_stays_out_of_the_result() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    // `*` reads the wrapped row source, whose hidden column must not surface.
    let result = harness
        .exec(
            "SELECT *, SUM((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id)) AS s \
             FROM corr_customers c GROUP BY c.id, c.thr ORDER BY c.id",
        )
        .await;
    assert_eq!(
        column_names(&result),
        vec!["ID", "THR", "S"],
        "the hidden column is stripped"
    );
    assert_eq!(
        rows_of(&result, 2),
        vec!["30".to_string(), "20".to_string(), String::new()]
    );

    // The shapes that already worked keep working, and a projection item that is
    // the subquery itself keeps the expression as its column name.
    let result = harness
        .exec("SELECT (SELECT MAX(o.amt) FROM corr_orders o) FROM corr_customers c ORDER BY 1")
        .await;
    assert_eq!(rows_of(&result, 0), vec!["30", "30", "30"]);
    assert!(
        column_names(&result)[0].contains("SELECT MAX"),
        "{:?}",
        column_names(&result)
    );
    let result = harness
        .exec(
            "SELECT c.id, (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id) AS s \
             FROM corr_customers c ORDER BY c.id",
        )
        .await;
    assert_eq!(
        rows_of(&result, 1),
        vec!["40".to_string(), "20".to_string(), String::new()]
    );
}

#[tokio::test]
async fn a_correlated_subquery_sorts_the_rows() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    // A sort key is lifted into the row source, so the projection keeps the
    // columns the user asked for. Ordering by 20, 40 and NULL, with NULL last
    // ascending: live answers 2, 1, 3.
    let result = harness
        .exec(
            "SELECT c.id FROM corr_customers c ORDER BY (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id), c.id",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["2", "1", "3"]);

    let result = harness
        .exec(
            "SELECT c.id FROM corr_customers c ORDER BY (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id) DESC, c.id",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["3", "1", "2"]);

    // An expression around the key, and a row limit after the sort.
    let result = harness
        .exec(
            "SELECT c.id FROM corr_customers c ORDER BY (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id) + 1, c.id",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["2", "1", "3"]);

    let result = harness
        .exec(
            "SELECT c.id FROM corr_customers c ORDER BY (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id), c.id LIMIT 2",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["2", "1"]);

    // The projection is untouched: one column, and its alias.
    let result = harness
        .exec(
            "SELECT c.id AS k FROM corr_customers c ORDER BY (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id), k",
        )
        .await;
    assert_eq!(column_names(&result), vec!["K"]);
    assert_eq!(rows_of(&result, 0), vec!["2", "1", "3"]);

    // A window query keeps its window column.
    let result = harness
        .exec(
            "SELECT c.id, ROW_NUMBER() OVER (ORDER BY c.id) AS rn FROM corr_customers c ORDER BY (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id), c.id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["2".to_string(), "2".to_string()],
            vec!["1".to_string(), "1".to_string()],
            vec!["3".to_string(), "3".to_string()],
        ]
    );

    // The shapes live refuses (`002024`, "is not a valid order by expression")
    // stay refused: a DISTINCT query and one that aggregates.
    harness
        .try_exec(
            "SELECT DISTINCT c.id FROM corr_customers c ORDER BY (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id), c.id",
        )
        .await
        .expect_err("a DISTINCT query cannot sort by it");
    harness
        .try_exec(
            "SELECT c.id, COUNT(*) AS n FROM corr_customers c GROUP BY c.id ORDER BY (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id), c.id",
        )
        .await
        .expect_err("an aggregate query cannot sort by it");
}

/// Live refuses the shapes it cannot evaluate with `002031 (42601)` "Unsupported
/// subquery type cannot be evaluated" (`user-guide/querying-subqueries`: a
/// correlated scalar is supported only when it can be shown to return one row,
/// and the measured account refuses a `LIMIT` inside a *correlated* set subquery
/// while answering the uncorrelated one). A `DISTINCT` query and one that
/// aggregates refuse the sort key as `002024 (42601)` instead.
#[tokio::test]
async fn a_correlated_subquery_live_refuses_reports_live_error() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    let unsupported = [
        // A scalar subquery that can return more than one row.
        "SELECT c.id, (SELECT o.amt FROM corr_orders o WHERE o.cid = c.id) FROM corr_customers c",
        // A correlated scalar with a row limit.
        "SELECT c.id, (SELECT o.amt FROM corr_orders o WHERE o.cid = c.id ORDER BY o.amt LIMIT 1) FROM corr_customers c",
        // A grouped correlated scalar can return one row per group, even when
        // the group key is the correlated column.
        "SELECT c.id, (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id GROUP BY o.cid) FROM corr_customers c",
        "SELECT c.id, (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id GROUP BY o.amt) FROM corr_customers c",
        "SELECT c.id, (SELECT o.amt FROM corr_orders o WHERE o.cid = c.id GROUP BY ALL) FROM corr_customers c",
        "SELECT c.id, (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id GROUP BY o.cid HAVING SUM(o.amt) > 0) FROM corr_customers c",
        // A bare HAVING predicate is not a global aggregate.
        "SELECT c.id, (SELECT o.amt FROM corr_orders o WHERE o.cid = c.id HAVING 1=0) FROM corr_customers c",
        // The same scalar inside CASE and COALESCE.
        "SELECT c.id, CASE WHEN c.id=1 THEN (SELECT o.amt FROM corr_orders o WHERE o.cid = c.id) ELSE 0 END AS x FROM corr_customers c",
        "SELECT c.id, COALESCE((SELECT o.amt FROM corr_orders o WHERE o.cid = c.id), -1) AS x FROM corr_customers c",
        // A correlated scalar with a row limit inside CASE.
        "SELECT c.id, CASE WHEN c.id=1 THEN (SELECT o.amt FROM corr_orders o WHERE o.cid = c.id ORDER BY o.amt LIMIT 1) ELSE 0 END AS x FROM corr_customers c",
        // A correlated set subquery with a row limit.
        "SELECT c.id FROM corr_customers c WHERE EXISTS (SELECT 1 FROM corr_orders o WHERE o.cid = c.id LIMIT 1)",
        "SELECT c.id FROM corr_customers c WHERE c.id IN (SELECT o.cid FROM corr_orders o WHERE o.amt > c.thr LIMIT 2)",
    ];
    for sql in unsupported {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("live refuses this shape: {sql}"));
        assert_eq!(
            (error.code(), error.sql_state()),
            ("002031", "42601"),
            "{sql}"
        );
        assert!(
            error
                .to_string()
                .contains("Unsupported subquery type cannot be evaluated"),
            "{sql}: {error}"
        );
    }

    for sql in [
        "SELECT DISTINCT c.id FROM corr_customers c ORDER BY (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id), c.id",
        "SELECT c.id, COUNT(*) AS n FROM corr_customers c GROUP BY c.id ORDER BY (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id), c.id",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err(&format!("live refuses this sort key: {sql}"));
        assert_eq!(
            (error.code(), error.sql_state()),
            ("002024", "42601"),
            "{sql}"
        );
        assert!(
            error
                .to_string()
                .contains("is not a valid order by expression"),
            "{sql}: {error}"
        );
    }

    // The uncorrelated forms of the same shapes are answered, and an ordering
    // inside `EXISTS`/`IN` is dropped because it cannot be observed.
    let result = harness
        .exec("SELECT c.id FROM corr_customers c WHERE c.id IN (SELECT o.cid FROM corr_orders o LIMIT 2)")
        .await;
    assert_eq!(rows_of(&result, 0), vec!["1"]);
    let result = harness
        .exec(
            "SELECT c.id FROM corr_customers c WHERE EXISTS (SELECT 1 FROM corr_orders o LIMIT 1)",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["1", "2", "3"]);
    let result = harness
        .exec(
            "SELECT c.id FROM corr_customers c WHERE EXISTS (SELECT 1 FROM corr_orders o WHERE o.cid = c.id ORDER BY o.amt)",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["1", "2"]);
    let result = harness
        .exec(
            "SELECT c.id FROM corr_customers c WHERE c.id IN (SELECT o.cid FROM corr_orders o WHERE o.amt > c.thr ORDER BY o.cid)",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["1"]);

    // A limit makes the ordering observable, so it is kept: live picks the top
    // two by the subquery's own order (customer 2 for `cid DESC LIMIT 2`).
    let result = harness
        .exec(
            "SELECT c.id FROM corr_customers c WHERE c.id IN (SELECT o.cid FROM corr_orders o ORDER BY o.cid DESC LIMIT 2)",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["2"]);

    // A global aggregate with HAVING, and `GROUP BY ALL` over only aggregate
    // projections, both still answer one row per outer row.
    let result = harness
        .exec(
            "SELECT c.id, (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id HAVING SUM(o.amt) > 0) AS x \
             FROM corr_customers c ORDER BY c.id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "40".to_string()],
            vec!["2".to_string(), "20".to_string()],
            vec!["3".to_string(), String::new()],
        ]
    );
    let result = harness
        .exec(
            "SELECT c.id, (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id GROUP BY ALL) AS x \
             FROM corr_customers c ORDER BY c.id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "30".to_string()],
            vec!["2".to_string(), "20".to_string()],
            vec!["3".to_string(), String::new()],
        ]
    );
}

/// A correlated scalar subquery in a `JOIN … ON` condition, or in a projection
/// over a join, is computed by the row source it reads: the factor that the
/// correlation names is the one that carries the value. Live's answers for those
/// shapes, and for the shape that names both sides of a join, which it refuses.
#[tokio::test]
async fn a_correlated_subquery_in_a_join_reads_its_own_side() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;
    harness
        .exec("CREATE OR REPLACE TABLE corr_limits (id INTEGER, lim INTEGER)")
        .await;
    harness
        .exec("INSERT INTO corr_limits VALUES (1, 15), (2, 1), (3, 99)")
        .await;

    // The ON condition reads the left side of a LEFT JOIN: customer 1 keeps its
    // order above the average, 2 and 3 keep no match.
    let result = harness
        .exec(
            "SELECT c.id, o.id FROM corr_customers c LEFT JOIN corr_orders o ON o.cid = c.id AND o.amt > (SELECT AVG(o2.amt) FROM corr_orders o2 WHERE o2.cid = c.id) ORDER BY c.id, o.id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "11".to_string()],
            vec!["2".to_string(), String::new()],
            vec!["3".to_string(), String::new()],
        ]
    );

    // An inner join whose condition reads the left side, and one that reads the
    // right side of the same join.
    let result = harness
        .exec(
            "SELECT c.id, d.id FROM corr_customers c JOIN corr_limits d ON d.id = c.id AND d.lim < (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id) ORDER BY c.id, d.id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "1".to_string()],
            vec!["2".to_string(), "2".to_string()],
        ]
    );
    let result = harness
        .exec(
            "SELECT c.id, o.id FROM corr_customers c JOIN corr_orders o ON c.id = o.cid AND o.amt = (SELECT MAX(x.amt) FROM corr_orders x WHERE x.cid = o.cid) ORDER BY c.id, o.id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "11".to_string()],
            vec!["2".to_string(), "12".to_string()],
        ]
    );

    // A projection and an aggregate argument over a join take the same path.
    let result = harness
        .exec(
            "SELECT c.id, COUNT(*) AS n, SUM((SELECT MAX(x.amt) FROM corr_orders x WHERE x.cid = c.id)) AS s FROM corr_customers c JOIN corr_orders o ON o.cid = c.id GROUP BY c.id ORDER BY c.id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "2".to_string(), "60".to_string()],
            vec!["2".to_string(), "2".to_string(), "40".to_string()],
        ]
    );

    // A subquery that names both sides of the join has no single row to be
    // computed against, which is what live refuses as well.
    let error = harness
        .try_exec(
            "SELECT c.id, o.id FROM corr_customers c LEFT JOIN corr_orders o ON o.cid = c.id AND o.amt > (SELECT MIN(x.amt) FROM corr_orders x WHERE x.cid = c.id OR x.cid = o.cid)",
        )
        .await
        .expect_err("a correlation to both sides has no single row to read");
    assert_eq!(error.code(), "002031", "{error}");
}

#[tokio::test]
async fn the_lift_keeps_the_column_list_a_consumer_asks_for() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    // A CTAS takes its columns from the query, `SELECT *` included: the lifted
    // column must not become one.
    harness
        .exec(
            "CREATE OR REPLACE TABLE corr_ctas AS SELECT *, SUM((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id)) AS s FROM corr_customers c GROUP BY c.id, c.thr",
        )
        .await;
    let result = harness.exec("SELECT * FROM corr_ctas ORDER BY id").await;
    assert_eq!(column_names(&result), vec!["ID", "THR", "S"]);
    assert_eq!(
        rows_of(&result, 2),
        vec!["30".to_string(), "20".to_string(), String::new()]
    );

    // The same for a CTAS that only sorts by it.
    harness
        .exec(
            "CREATE OR REPLACE TABLE corr_sorted AS SELECT * FROM corr_customers c ORDER BY (SELECT SUM(o.amt) FROM corr_orders o WHERE o.cid = c.id)",
        )
        .await;
    let result = harness.exec("SELECT * FROM corr_sorted ORDER BY id").await;
    assert_eq!(column_names(&result), vec!["ID", "THR"]);
    assert_eq!(rows(&result).len(), 3);

    // An INSERT's source: the target's columns decide the list, the values are
    // the lifted ones.
    harness
        .exec("CREATE OR REPLACE TABLE corr_copy (id INTEGER, s INTEGER)")
        .await;
    harness
        .exec(
            "INSERT INTO corr_copy SELECT c.id, SUM((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id)) FROM corr_customers c GROUP BY c.id",
        )
        .await;
    let result = harness.exec("SELECT * FROM corr_copy ORDER BY id").await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "30".to_string()],
            vec!["2".to_string(), "20".to_string()],
            vec!["3".to_string(), String::new()],
        ]
    );
}

#[tokio::test]
async fn a_set_subquery_outside_a_filter_is_answered() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE set_emp (id INTEGER, manager_id INTEGER, dept_id INTEGER)")
        .await;
    harness
        .exec(
            "INSERT INTO set_emp VALUES (1, NULL, 10), (2, 1, 10), (3, 1, 20), (4, 2, 10), (5, 2, NULL)",
        )
        .await;

    // A set subquery in a projection item, a sort key or a `GROUP BY` key is
    // answered, correlated or not. Every expected row here was read off a live
    // account (`10.42.104`): the clause the expression sits in is not what live
    // restricts, and an unknown answer prints as an empty cell.
    let cases: &[(&str, &[&[&str]])] = &[
        (
            "SELECT e.id, CASE WHEN EXISTS (SELECT 1 FROM set_emp m WHERE m.manager_id = e.id) \
             THEN TRUE ELSE FALSE END AS has_previous FROM set_emp e ORDER BY e.id",
            &[
                &["1", "true"],
                &["2", "true"],
                &["3", "false"],
                &["4", "false"],
                &["5", "false"],
            ],
        ),
        (
            "SELECT e.id, EXISTS (SELECT 1 FROM set_emp m WHERE m.manager_id = e.id) AS hp \
             FROM set_emp e ORDER BY e.id",
            &[
                &["1", "true"],
                &["2", "true"],
                &["3", "false"],
                &["4", "false"],
                &["5", "false"],
            ],
        ),
        // Uncorrelated: the set is read once, and an empty one answers FALSE.
        (
            "SELECT id, EXISTS (SELECT 1 FROM set_emp WHERE dept_id = 20) AS hp \
             FROM set_emp ORDER BY id",
            &[
                &["1", "true"],
                &["2", "true"],
                &["3", "true"],
                &["4", "true"],
                &["5", "true"],
            ],
        ),
        (
            "SELECT id, EXISTS (SELECT 1 FROM set_emp WHERE dept_id = 999) AS hp \
             FROM set_emp ORDER BY id",
            &[
                &["1", "false"],
                &["2", "false"],
                &["3", "false"],
                &["4", "false"],
                &["5", "false"],
            ],
        ),
        // `IN`: a correlated set with a qualified operand, and an uncorrelated one
        // whose bare operand has to keep naming the outer column.
        (
            "SELECT e.id, e.dept_id IN (SELECT m.dept_id FROM set_emp m WHERE m.manager_id = e.id) \
             AS x FROM set_emp e ORDER BY e.id",
            &[
                &["1", "true"],
                &["2", "true"],
                &["3", "false"],
                &["4", "false"],
                &["5", "false"],
            ],
        ),
        (
            "SELECT id, dept_id IN (SELECT dept_id FROM set_emp WHERE id = 3) AS x \
             FROM set_emp ORDER BY id",
            &[
                &["1", "false"],
                &["2", "false"],
                &["3", "true"],
                &["4", "false"],
                &["5", ""],
            ],
        ),
        (
            "SELECT e.id, NOT EXISTS (SELECT 1 FROM set_emp m WHERE m.manager_id = e.id) AS hp \
             FROM set_emp e ORDER BY e.id",
            &[
                &["1", "false"],
                &["2", "false"],
                &["3", "true"],
                &["4", "true"],
                &["5", "true"],
            ],
        ),
        // A function that takes a boolean expression, an aggregate argument and a
        // window's argument are value positions too.
        (
            "SELECT e.id, IFF(EXISTS (SELECT 1 FROM set_emp m WHERE m.manager_id = e.id), 'y', 'n') \
             AS f FROM set_emp e ORDER BY e.id",
            &[
                &["1", "y"],
                &["2", "y"],
                &["3", "n"],
                &["4", "n"],
                &["5", "n"],
            ],
        ),
        (
            "SELECT SUM(CASE WHEN EXISTS (SELECT 1 FROM set_emp m WHERE m.manager_id = e.id) \
             THEN 1 ELSE 0 END) AS n FROM set_emp e",
            &[&["2"]],
        ),
        // The item's alias, a `GROUP BY` key and a sort key all read the answer.
        (
            "SELECT EXISTS (SELECT 1 FROM set_emp m WHERE m.manager_id = e.id) AS hp, COUNT(*) AS n \
             FROM set_emp e GROUP BY hp ORDER BY hp",
            &[&["false", "3"], &["true", "2"]],
        ),
        (
            "SELECT id FROM set_emp ORDER BY CASE WHEN EXISTS (SELECT 1 FROM set_emp WHERE dept_id = 20) \
             THEN -id ELSE id END",
            &[&["5"], &["4"], &["3"], &["2"], &["1"]],
        ),
        // Three-valued `IN`, which the rewrite keeps: an unknown answer is a NULL,
        // and an empty set is FALSE whether or not the operand is known.
        (
            "SELECT 5 IN (SELECT 7 AS v WHERE 1 = 0) AS x",
            &[&["false"]],
        ),
        (
            "SELECT 5 IN (SELECT CAST(NULL AS INTEGER) AS v) AS x",
            &[&[""]],
        ),
        ("SELECT NULL IN (SELECT 5 AS v WHERE 1 = 0) AS x", &[&[""]]),
        (
            "SELECT 5 NOT IN (SELECT 7 AS v WHERE 1 = 0) AS x",
            &[&["true"]],
        ),
    ];
    for (sql, expected) in cases {
        let result = harness.exec(sql).await;
        let expected = expected
            .iter()
            .map(|row| {
                row.iter()
                    .map(|value| value.to_string())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(rows(&result), expected, "{sql}");
    }

    // The conversion is internal: the client sees the name the user wrote, and the
    // column is a BOOLEAN.
    let result = harness
        .exec("SELECT EXISTS (SELECT 1 FROM set_emp) FROM set_emp LIMIT 1")
        .await;
    assert_eq!(
        column_names(&result),
        vec!["EXISTS (SELECT 1 FROM SET_EMP)"]
    );
    assert_eq!(result.columns[0].wire_type, "boolean");

    // A row limit on a correlated set subquery is `002031`, as live answers it.
    let error = harness
        .try_exec(
            "SELECT e.id, EXISTS (SELECT 1 FROM set_emp m WHERE m.manager_id = e.id LIMIT 1) \
             AS hp FROM set_emp e",
        )
        .await
        .expect_err("a correlated subquery with a limit");
    assert_eq!(error.code(), "002031", "{error}");
}

#[tokio::test]
async fn a_correlated_scalar_answers_inside_case_and_coalesce() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    let cases: &[(&str, &[&[&str]])] = &[
        (
            "SELECT c.id, CASE WHEN c.id = 1 THEN (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id) ELSE 0 END AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "30"], &["2", "0"], &["3", "0"]],
        ),
        (
            "SELECT c.id, CASE WHEN (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id) > 10 \
             THEN 'hi' ELSE 'lo' END AS x FROM corr_customers c ORDER BY c.id",
            &[&["1", "hi"], &["2", "hi"], &["3", "lo"]],
        ),
        (
            "SELECT c.id, COALESCE((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id), -1) AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "30"], &["2", "20"], &["3", "-1"]],
        ),
        (
            "SELECT c.id, COALESCE(c.thr, (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id)) AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "5"], &["2", "50"], &["3", "0"]],
        ),
        (
            "SELECT c.id, NVL((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id), -1) AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "30"], &["2", "20"], &["3", "-1"]],
        ),
        (
            "SELECT c.id, IFNULL((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id), -1) AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "30"], &["2", "20"], &["3", "-1"]],
        ),
        (
            "SELECT c.id, ZEROIFNULL((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id)) AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "30"], &["2", "20"], &["3", "0"]],
        ),
        (
            "SELECT c.id, COALESCE(CASE WHEN c.id = 1 \
             THEN (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id) END, -1) AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "30"], &["2", "-1"], &["3", "-1"]],
        ),
        (
            "SELECT SUM(CASE WHEN c.id = 1 \
             THEN (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id) ELSE 0 END) AS s \
             FROM corr_customers c",
            &[&["30"]],
        ),
        (
            "SELECT SUM(COALESCE((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id), 0)) AS s \
             FROM corr_customers c",
            &[&["50"]],
        ),
        (
            "SELECT c.id FROM corr_customers c WHERE COALESCE((SELECT MAX(o.amt) \
             FROM corr_orders o WHERE o.cid = c.id), -1) > 10 ORDER BY c.id",
            &[&["1"], &["2"]],
        ),
        (
            "SELECT c.id FROM corr_customers c GROUP BY c.id \
             HAVING COALESCE((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id), -1) > 10 \
             ORDER BY c.id",
            &[&["1"], &["2"]],
        ),
        (
            "SELECT c.id FROM corr_customers c ORDER BY COALESCE((SELECT MAX(o.amt) \
             FROM corr_orders o WHERE o.cid = c.id), -1), c.id",
            &[&["3"], &["2"], &["1"]],
        ),
        (
            "SELECT CASE WHEN c.id = 1 THEN (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id) \
             ELSE 0 END AS x, COUNT(*) AS n FROM corr_customers c GROUP BY x ORDER BY x",
            &[&["0", "2"], &["30", "1"]],
        ),
    ];
    for (sql, expected) in cases {
        let result = harness.exec(sql).await;
        let expected = expected
            .iter()
            .map(|row| row.iter().map(|v| v.to_string()).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        assert_eq!(rows(&result), expected, "{sql}");
    }
}

#[tokio::test]
async fn a_function_wrapped_correlation_is_exposed_as_a_hidden_key() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    let cases: &[(&str, &[&[&str]])] = &[
        (
            "SELECT c.id, (SELECT MAX(o.amt) FROM corr_orders o WHERE ABS(o.cid) = ABS(c.id)) AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "30"], &["2", "20"], &["3", ""]],
        ),
        (
            "SELECT c.id, (SELECT MAX(o.amt) FROM corr_orders o \
             WHERE COALESCE(o.cid, 0) = COALESCE(c.id, 0)) AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "30"], &["2", "20"], &["3", ""]],
        ),
        (
            "SELECT c.id, (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid + 1 = c.id + 1) AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "30"], &["2", "20"], &["3", ""]],
        ),
        (
            "SELECT c.id, (SELECT MAX(o.amt) FROM corr_orders o \
             WHERE CASE WHEN o.amt > 0 THEN o.cid END = CASE WHEN c.id > 0 THEN c.id END) AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "30"], &["2", "20"], &["3", ""]],
        ),
        (
            "SELECT c.id, COALESCE(\
             (SELECT MAX(o.amt) FROM corr_orders o WHERE ABS(o.cid) = ABS(c.id)), \
             (SELECT MIN(o.amt) FROM corr_orders o WHERE o.cid + 1 = c.id + 1), -1) AS x \
             FROM corr_customers c ORDER BY c.id",
            &[&["1", "30"], &["2", "20"], &["3", "-1"]],
        ),
    ];
    for (sql, expected) in cases {
        let result = harness.exec(sql).await;
        let expected = expected
            .iter()
            .map(|row| row.iter().map(|v| v.to_string()).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        assert_eq!(rows(&result), expected, "{sql}");
    }

    let result = harness
        .exec("SELECT SUM((SELECT MAX(o.amt) FROM corr_orders o WHERE ABS(o.cid) = ABS(c.id))) AS s FROM corr_customers c")
        .await;
    assert_eq!(rows(&result), vec![vec!["50"]]);

    let result = harness
        .exec(
            "SELECT c.id FROM corr_customers c \
             WHERE (SELECT MAX(o.amt) FROM corr_orders o WHERE ABS(o.cid) = ABS(c.id)) > 10 \
             ORDER BY c.id",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["1", "2"]);

    let result = harness
        .exec(
            "SELECT c.id FROM corr_customers c \
             ORDER BY COALESCE((SELECT MAX(o.amt) FROM corr_orders o WHERE ABS(o.cid) = ABS(c.id)), -1), c.id",
        )
        .await;
    assert_eq!(rows_of(&result, 0), vec!["3", "2", "1"]);

    let result = harness
        .exec("SELECT (SELECT MAX(o.amt) FROM corr_orders o WHERE ABS(o.cid) = ABS(c.id)) FROM corr_customers c ORDER BY 1")
        .await;
    assert!(
        column_names(&result)[0].contains("SELECT MAX"),
        "{:?}",
        column_names(&result)
    );
    assert_eq!(rows_of(&result, 0), vec!["20", "30", ""]);
}

#[tokio::test]
async fn a_case_else_reads_a_later_left_joined_subquery() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    let result = harness
        .exec(
            "SELECT c.id, (SELECT MAX(CASE WHEN o.amt > 10 THEN o.amt ELSE l.total END) \
             FROM corr_orders o \
             LEFT JOIN (SELECT cid, MAX(amt) AS total FROM corr_orders GROUP BY cid) l \
               ON l.cid = o.cid \
             WHERE o.cid = c.id) AS x \
             FROM corr_customers c ORDER BY c.id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "30".to_string()],
            vec!["2".to_string(), "20".to_string()],
            vec!["3".to_string(), String::new()],
        ]
    );

    let result = harness
        .exec(
            "SELECT c.id, CASE WHEN c.id = 1 THEN 0 ELSE l.amt END AS x \
             FROM corr_customers c \
             LEFT JOIN (SELECT cid, MAX(amt) AS amt FROM corr_orders GROUP BY cid) l \
               ON l.cid = c.id ORDER BY c.id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "0".to_string()],
            vec!["2".to_string(), "20".to_string()],
            vec!["3".to_string(), String::new()],
        ]
    );
}

#[tokio::test]
async fn a_correlated_scalar_groups_by_the_outer_key_that_determines_it() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    for (sql, expected) in [
        (
            "SELECT c.id, CASE WHEN c.id = 1 \
             THEN (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id) ELSE 0 END AS x \
             FROM corr_customers c GROUP BY c.id ORDER BY c.id",
            vec![
                vec!["1".to_string(), "30".to_string()],
                vec!["2".to_string(), "0".to_string()],
                vec!["3".to_string(), "0".to_string()],
            ],
        ),
        (
            "SELECT c.id, (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id) AS x \
             FROM corr_customers c GROUP BY c.id ORDER BY c.id",
            vec![
                vec!["1".to_string(), "30".to_string()],
                vec!["2".to_string(), "20".to_string()],
                vec!["3".to_string(), String::new()],
            ],
        ),
        (
            "SELECT c.id, COALESCE((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = c.id), -1) AS x \
             FROM corr_customers c GROUP BY c.id ORDER BY c.id",
            vec![
                vec!["1".to_string(), "30".to_string()],
                vec!["2".to_string(), "20".to_string()],
                vec!["3".to_string(), "-1".to_string()],
            ],
        ),
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(rows(&result), expected, "{sql}");
    }
}

#[tokio::test]
async fn a_bare_outer_reference_is_qualified_before_the_lift() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    let result = harness
        .exec("SELECT SUM((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = thr + 1)) AS s FROM corr_customers c")
        .await;
    assert_eq!(rows(&result), vec![vec!["30"]]);

    let result = harness
        .exec("SELECT c.id FROM corr_customers c ORDER BY (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = thr + 1), c.id")
        .await;
    assert_eq!(rows_of(&result, 0), vec!["3", "1", "2"]);

    let result = harness
        .exec("SELECT (SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = thr + 1) AS m, COUNT(*) AS n FROM corr_customers c GROUP BY m ORDER BY m")
        .await;
    assert_eq!(
        rows_of(&result, 1),
        vec!["1", "2"],
        "30 groups one row and NULL groups the other two"
    );
    assert_eq!(rows_of(&result, 0), vec!["30", ""]);

    // A bare name an inner relation owns resolves there, not to the outer row
    // source: `id` is the order's id, so no order has `cid = id`.
    let result = harness
        .exec("SELECT c.id, COALESCE((SELECT MAX(o.amt) FROM corr_orders o WHERE o.cid = id), -1) AS x FROM corr_customers c ORDER BY c.id")
        .await;
    assert_eq!(rows_of(&result, 1), vec!["-1", "-1", "-1"]);
}

#[tokio::test]
async fn a_correlation_two_levels_deep_is_lifted_through_a_single_row_query() {
    let mut harness = Harness::new().await;
    correlated_scalar_setup(&mut harness).await;

    let result = harness
        .exec("SELECT c.id, (SELECT (SELECT MAX(x.amt) FROM corr_orders x WHERE x.cid = c.id) FROM (SELECT 1 AS y) v) AS z FROM corr_customers c ORDER BY c.id")
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1".to_string(), "30".to_string()],
            vec!["2".to_string(), "20".to_string()],
            vec!["3".to_string(), String::new()],
        ]
    );
}

#[tokio::test]
async fn a_correlated_scalar_that_can_return_many_rows_is_refused_on_a_union_source() {
    let mut harness = Harness::new().await;
    let error = harness
        .try_exec(
            "WITH cust(id, thr) AS (SELECT 1, 5 UNION ALL SELECT 2, 50 UNION ALL SELECT 3, 0), \
             ord(id, cid, amt) AS (SELECT 10, 1, 10 UNION ALL SELECT 11, 1, 30 \
             UNION ALL SELECT 12, 2, 20 UNION ALL SELECT 13, 2, NULL) \
             SELECT c.id, (SELECT o.amt FROM ord o WHERE o.cid = c.id) AS x \
             FROM cust c ORDER BY c.id",
        )
        .await
        .expect_err("a correlated scalar with several rows is refused");
    assert_eq!(
        (error.code(), error.sql_state()),
        ("002031", "42601"),
        "{error}"
    );
}

/// Live needs no alias on the inline view: `sql-reference/constructs/join-lateral`
/// writes the syntax as `FROM <left>, LATERAL ( <inline_view> )`. The columns keep
/// the inline view's own names, so nothing generated by the rewrite reaches the
/// wire, and the unaliased view is reachable only positionally.
#[tokio::test]
async fn lateral_inline_view_needs_no_alias() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    let result = harness
        .exec("SELECT * FROM lat_customers c, LATERAL (SELECT c.id) ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["ID", "NAME", "ID"]);
    assert_eq!(rows(&result).len(), 3);

    // An unaliased expression keeps the name live gives it.
    let result = harness
        .exec("SELECT * FROM lat_customers c, LATERAL (SELECT c.id + 1) ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["ID", "NAME", "C.ID + 1"]);
    let result = harness
        .exec("SELECT * FROM lat_customers c, LATERAL (SELECT c.id AS k, c.name, 7) ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["ID", "NAME", "K", "NAME", "7"]);

    // A name the aliased view supplies is the only thing an alias adds.
    let result = harness
        .exec("SELECT * FROM lat_customers c, LATERAL (SELECT c.id) lv ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["ID", "NAME", "ID"]);
    let result = harness
        .exec("SELECT * FROM lat_customers c, LATERAL (SELECT c.id) lv(k) ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["ID", "NAME", "K"]);
    let result = harness
        .exec("SELECT lv.k FROM lat_customers c, LATERAL (SELECT c.id) lv(k) ORDER BY 1")
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["2"], vec!["3"]]);

    // A bare name only the inline view carries resolves to it, and one both carry
    // is ambiguous, as live answers `002028 ambiguous column name`.
    let result = harness
        .exec("SELECT k FROM lat_customers c, LATERAL (SELECT c.id AS k) ORDER BY 1")
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["2"], vec!["3"]]);
    let error = harness
        .try_exec("SELECT id FROM lat_customers c, LATERAL (SELECT c.id)")
        .await
        .expect_err("a name both row sources carry");
    assert_eq!(error.code(), "002028", "{error}");
    assert!(error.to_string().contains("'ID'"), "{error}");

    // The name the statement wrote for a propagated column is the output name.
    let result = harness
        .exec("SELECT lv.id FROM lat_customers c, LATERAL (SELECT c.id) lv ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["ID"]);
    assert_eq!(rows(&result), vec![vec!["1"], vec!["2"], vec!["3"]]);

    // A projection of the outer row cannot be named unless the statement named it.
    // Live answers `000904 invalid identifier`; an unknown qualifier is the engine's
    // general `100132 schema error`, which the lateral is not the only path into.
    harness
        .try_exec("SELECT nope.id FROM lat_customers c, LATERAL (SELECT c.id)")
        .await
        .expect_err("an unaliased view has no name");

    // `lv.*` names the inline view's columns, which are also what follows `*`.
    let result = harness
        .exec("SELECT lv.* FROM lat_customers c, LATERAL (SELECT c.id AS k) lv ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["K"]);
    let result = harness
        .exec("SELECT c.*, lv.* FROM lat_customers c, LATERAL (SELECT c.id AS k) lv ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["ID", "NAME", "K"]);
}

/// Every spelling without an `ON` clause is the comma form to live: the rows are
/// the inline view's own, so an outer row it does not match is dropped.
#[tokio::test]
async fn lateral_correlated_projection_joined_spellings() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    let expected = vec![
        vec!["1", "10"],
        vec!["1", "20"],
        vec!["1", "30"],
        vec!["2", "5"],
    ];
    let inner = "SELECT o.amount FROM lat_orders o WHERE o.customer_id = c.id";
    for sql in [
        format!("SELECT c.id, lv.amount FROM lat_customers c, LATERAL ({inner}) lv ORDER BY 1, 2"),
        format!(
            "SELECT c.id, lv.amount FROM lat_customers c JOIN LATERAL ({inner}) lv ORDER BY 1, 2"
        ),
        format!(
            "SELECT c.id, lv.amount FROM lat_customers c INNER JOIN LATERAL ({inner}) lv \
             ORDER BY 1, 2"
        ),
        format!(
            "SELECT c.id, lv.amount FROM lat_customers c LEFT JOIN LATERAL ({inner}) lv \
             ORDER BY 1, 2"
        ),
        format!(
            "SELECT c.id, lv.amount FROM lat_customers c CROSS JOIN LATERAL ({inner}) lv \
             ORDER BY 1, 2"
        ),
    ] {
        let result = harness.exec(&sql).await;
        assert_eq!(rows(&result), expected, "{sql}");
    }
}

/// The `ON`-carrying spellings are live's own defects — its page calls
/// `INNER JOIN LATERAL` equivalent to the comma form — so each cell answers what
/// live answers rather than what the syntax promises.
#[tokio::test]
async fn lateral_on_carrying_spellings_mirror_live() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    let projection = "SELECT o.amount FROM lat_orders o WHERE o.customer_id = c.id";
    let aggregate = "SELECT COUNT(*) AS n FROM lat_orders o WHERE o.customer_id = c.id";

    // `INNER JOIN … ON` cannot execute a correlated projection, with or without an
    // alias on the inline view.
    for sql in [
        format!("SELECT * FROM lat_customers c INNER JOIN LATERAL ({projection}) lv ON TRUE"),
        format!("SELECT * FROM lat_customers c INNER JOIN LATERAL ({projection}) ON TRUE"),
        format!("SELECT * FROM lat_customers c JOIN LATERAL ({projection}) ON 1 = 1"),
    ] {
        let error = harness
            .try_exec(&sql)
            .await
            .expect_err("live answers 000603");
        assert_eq!(error.code(), "000603", "{sql}: {error}");
    }

    // …and it executes the aggregate, which is the one correlated shape it does.
    let result = harness
        .exec(&format!(
            "SELECT c.id, lv.n FROM lat_customers c INNER JOIN LATERAL ({aggregate}) lv \
             ON lv.n >= 0 ORDER BY 1"
        ))
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["1", "3"], vec!["2", "1"], vec!["3", "0"]]
    );

    // `LEFT JOIN … ON` executes the correlated projection and keeps the unmatched
    // outer row NULL-filled.
    let result = harness
        .exec(&format!(
            "SELECT c.id, lv.amount FROM lat_customers c LEFT JOIN LATERAL ({projection}) lv \
             ON TRUE ORDER BY 1, 2"
        ))
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "10"],
            vec!["1", "20"],
            vec!["1", "30"],
            vec!["2", "5"],
            vec!["3", ""],
        ]
    );
    // It refuses the outer-row projection, the uncorrelated view, and the aggregate.
    for (sql, code) in [
        (
            "SELECT * FROM lat_customers c LEFT JOIN LATERAL (SELECT c.id) lv ON TRUE",
            "002031",
        ),
        (
            "SELECT * FROM lat_customers c LEFT JOIN LATERAL (SELECT 1 AS one) lv ON TRUE",
            "002031",
        ),
        (
            "SELECT * FROM lat_customers c LEFT JOIN LATERAL \
             (SELECT COUNT(*) AS n FROM lat_orders o WHERE o.customer_id = c.id) lv ON TRUE",
            "000603",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("live refuses this cell");
        assert_eq!(error.code(), code, "{sql}: {error}");
    }

    // An uncorrelated inline view is a plain derived table under `INNER JOIN … ON`.
    let result = harness
        .exec(
            "SELECT c.id, lv.one FROM lat_customers c \
             INNER JOIN LATERAL (SELECT 1 AS one) lv ON lv.one = 1 ORDER BY 1",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["1", "1"], vec!["2", "1"], vec!["3", "1"]]
    );
}

/// `LIMIT`/`FETCH` under correlation is `002031` in every spelling live accepts the
/// shape in, and `ORDER BY` alone is accepted: a derived table carries no order, so
/// it changes nothing but the rows' sequence.
#[tokio::test]
async fn lateral_correlated_limit_is_refused() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    let limited = "SELECT o.amount FROM lat_orders o WHERE o.customer_id = c.id \
                   ORDER BY o.amount DESC LIMIT 1";
    for sql in [
        format!("SELECT * FROM lat_customers c, LATERAL ({limited}) lv"),
        format!("SELECT * FROM lat_customers c CROSS JOIN LATERAL ({limited}) lv"),
        format!("SELECT * FROM lat_customers c JOIN LATERAL ({limited}) lv"),
        format!("SELECT * FROM lat_customers c LEFT JOIN LATERAL ({limited}) lv"),
        format!("SELECT * FROM lat_customers c INNER JOIN LATERAL ({limited}) lv"),
    ] {
        let error = harness
            .try_exec(&sql)
            .await
            .expect_err("live answers 002031");
        assert_eq!(error.code(), "002031", "{sql}: {error}");
    }
    let error = harness
        .try_exec(&format!(
            "SELECT * FROM lat_customers c INNER JOIN LATERAL ({limited}) lv ON TRUE"
        ))
        .await
        .expect_err("the ON-carrying cell answers 000603");
    assert_eq!(error.code(), "000603", "{error}");

    // `ORDER BY` without a limit changes nothing but the row order, which a
    // derived table does not carry.
    let result = harness
        .exec(
            "SELECT c.id, lv.amount FROM lat_customers c, LATERAL (\
             SELECT o.amount FROM lat_orders o WHERE o.customer_id = c.id \
             ORDER BY o.amount DESC) lv ORDER BY 1, 2",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "10"],
            vec!["1", "20"],
            vec!["1", "30"],
            vec!["2", "5"],
        ]
    );
}

/// An aggregate over no rows yields one row, so the outer row survives and its
/// count reads `0` — under every spelling that accepts the shape — and the column
/// keeps live's name rather than the coalesce that produces the value.
#[tokio::test]
async fn lateral_correlated_aggregate_counts_zero() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    let inner = "SELECT COUNT(*) AS n FROM lat_orders o WHERE o.customer_id = c.id";
    for sql in [
        format!("SELECT c.id, lv.n FROM lat_customers c, LATERAL ({inner}) lv ORDER BY 1"),
        format!("SELECT c.id, lv.n FROM lat_customers c JOIN LATERAL ({inner}) lv ORDER BY 1"),
        format!(
            "SELECT c.id, lv.n FROM lat_customers c INNER JOIN LATERAL ({inner}) lv ORDER BY 1"
        ),
        format!("SELECT c.id, lv.n FROM lat_customers c LEFT JOIN LATERAL ({inner}) lv ORDER BY 1"),
        format!(
            "SELECT c.id, lv.n FROM lat_customers c INNER JOIN LATERAL ({inner}) lv \
             ON lv.n >= 0 ORDER BY 1"
        ),
    ] {
        let result = harness.exec(&sql).await;
        assert_eq!(column_names(&result), vec!["ID", "N"], "{sql}");
        assert_eq!(
            rows(&result),
            vec![vec!["1", "3"], vec!["2", "1"], vec!["3", "0"]],
            "{sql}"
        );
    }

    // `SELECT *` reaches the count through the wildcard, so the coalesce has to
    // apply after the expansion as well.
    let result = harness
        .exec(&format!(
            "SELECT * FROM lat_customers c, LATERAL ({inner}) lv ORDER BY 1"
        ))
        .await;
    assert_eq!(column_names(&result), vec!["ID", "NAME", "N"]);
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "a", "3"],
            vec!["2", "b", "1"],
            vec!["3", "c", "0"],
        ]
    );
}

/// A shape outside the ones live evaluates keeps a clear error rather than a guess.
/// A nested subquery is a scope of its own: the inline view's names are not in
/// scope inside it, so its references resolve against its own row sources.
#[tokio::test]
async fn lateral_columns_are_not_substituted_inside_a_nested_subquery() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    // `x` is the subquery's own column, not the inline view's.
    let result = harness
        .exec(
            "SELECT (SELECT x FROM (SELECT 5 AS x) q) AS five \
             FROM lat_customers c, LATERAL (SELECT c.id AS x) ORDER BY 1",
        )
        .await;
    assert_eq!(column_names(&result), vec!["FIVE"]);
    assert_eq!(rows(&result), vec![vec!["5"], vec!["5"], vec!["5"]]);

    // A bare name the subquery's own row source shadows stays its own.
    let result = harness
        .exec(
            "SELECT (SELECT COUNT(*) FROM (SELECT 1 AS id) q WHERE id = 1) AS n \
             FROM lat_customers c, LATERAL (SELECT c.id AS id) ORDER BY 1",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["1"], vec!["1"]]);

    // An aggregate over the subquery's own table reads that table.
    let result = harness
        .exec(
            "SELECT (SELECT MAX(o.amount) FROM lat_orders o) AS top \
             FROM lat_customers c, LATERAL (SELECT c.id AS amount) ORDER BY 1",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["30"], vec!["30"], vec!["30"]]);
}

/// A bare name the inline view carries cannot be resolved against a row source
/// whose columns are unknown before planning (a table function): it is refused
/// rather than silently meaning the inline view's column.
#[tokio::test]
async fn lateral_bare_name_against_an_unknown_row_source_is_refused() {
    let mut harness = Harness::new().await;

    // A row-generating table function's columns are its declared outputs, so a bare
    // name it carries is ambiguous exactly as live answers it.
    let error = harness
        .try_exec(
            "SELECT value FROM TABLE(SPLIT_TO_TABLE('a,b', ',')) s, \
             LATERAL (SELECT s.index AS value)",
        )
        .await
        .expect_err("a bare name the table function may also carry");
    assert_eq!(error.code(), "002028", "{error}");

    // A bare name only the source carries is the source's: `SEQ` numbers the input
    // row, so both tokens of one input row read 1.
    let result = harness
        .exec(
            "SELECT seq FROM TABLE(SPLIT_TO_TABLE('a,b', ',')) s, \
             LATERAL (SELECT s.index AS q) ORDER BY 1",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["1"]]);
    // …and one only the inline view carries is the inline view's.
    let result = harness
        .exec(
            "SELECT q FROM TABLE(SPLIT_TO_TABLE('a,b', ',')) s, \
             LATERAL (SELECT s.index AS q) ORDER BY 1",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["2"]]);

    // A qualified reference is unambiguous and keeps working.
    let result = harness
        .exec(
            "SELECT s.index FROM TABLE(SPLIT_TO_TABLE('a,b', ',')) s, \
             LATERAL (SELECT s.value AS q) ORDER BY 1",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["2"]]);

    // A user-defined table function declares its columns the same way.
    harness
        .exec("CREATE FUNCTION one_row() RETURNS TABLE (i NUMBER) AS 'SELECT 1 AS i'")
        .await;
    let error = harness
        .try_exec("SELECT i FROM one_row() r, LATERAL (SELECT r.i AS i)")
        .await
        .expect_err("the declared column and the inline view's have one name");
    assert_eq!(error.code(), "002028", "{error}");
    let result = harness
        .exec("SELECT q FROM one_row() r, LATERAL (SELECT r.i AS q) ORDER BY 1")
        .await;
    assert_eq!(rows(&result), vec![vec!["1"]]);
}

/// An aggregate with a grouping key produces one row per group, so an outer row
/// without a group is dropped — the join rewrite, not the inline one.
#[tokio::test]
async fn lateral_aggregate_with_a_grouping_key_reads_one_row_per_group() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    let result = harness
        .exec(
            "SELECT c.id, lv.customer_id, lv.n FROM lat_customers c, LATERAL (\
             SELECT customer_id, COUNT(*) AS n FROM lat_orders o \
             WHERE o.customer_id = c.id GROUP BY customer_id) lv ORDER BY 1",
        )
        .await;
    assert_eq!(column_names(&result), vec!["ID", "CUSTOMER_ID", "N"]);
    assert_eq!(
        rows(&result),
        vec![vec!["1", "1", "3"], vec!["2", "2", "1"]]
    );
}

/// A `HAVING` that rejects the group leaves the inline view with no row, so the
/// outer row goes too — where the aggregate over no rows still answers one row.
#[tokio::test]
async fn lateral_aggregate_having_drops_the_outer_row() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    let result = harness
        .exec(
            "SELECT c.id, lv.n FROM lat_customers c, LATERAL (\
             SELECT COUNT(*) AS n FROM lat_orders o WHERE o.customer_id = c.id \
             HAVING COUNT(*) > 1) lv ORDER BY 1",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["1", "3"]]);
}

/// A chained lateral reads the one before it, in both spellings.
#[tokio::test]
async fn lateral_chains_on_the_previous_lateral() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    let result = harness
        .exec(
            "SELECT c.id, l.amount, d.d FROM lat_customers c, LATERAL (\
             SELECT o.amount FROM lat_orders o WHERE o.customer_id = c.id) l, \
             LATERAL (SELECT l.amount * 2 AS d) d ORDER BY 1, 2",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "10", "20"],
            vec!["1", "20", "40"],
            vec!["1", "30", "60"],
            vec!["2", "5", "10"],
        ]
    );

    // The `ON`-carrying left join keeps the unmatched outer row, and the lateral
    // that reads it reads the NULLs live reads.
    let result = harness
        .exec(
            "SELECT c.id, l.amount, d.d FROM lat_customers c LEFT JOIN LATERAL (\
             SELECT o.amount FROM lat_orders o WHERE o.customer_id = c.id) l ON TRUE \
             CROSS JOIN LATERAL (SELECT l.amount * 2 AS d) d ORDER BY 1, 2",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "10", "20"],
            vec!["1", "20", "40"],
            vec!["1", "30", "60"],
            vec!["2", "5", "10"],
            vec!["3", "", ""],
        ]
    );
}

/// The rewrite's key column carries a generated name, so a statement that names a
/// column the same way plans instead of colliding with it.
#[tokio::test]
async fn lateral_key_column_name_does_not_collide() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    let result = harness
        .exec(
            "SELECT c.id, lv.amount FROM lat_customers c, LATERAL (\
             SELECT o.customer_id AS __sf_hidden_lateral_key, o.amount \
             FROM lat_orders o WHERE o.customer_id = c.id) lv ORDER BY 1, 2",
        )
        .await;
    assert_eq!(column_names(&result), vec!["ID", "AMOUNT"]);
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "10"],
            vec!["1", "20"],
            vec!["1", "30"],
            vec!["2", "5"],
        ]
    );
}

/// The shapes live evaluates beside a single correlation: an outer column read in
/// the inline view's projection, a predicate that reads the outer row, several
/// correlations, and an inline view carrying its own join.
#[tokio::test]
async fn lateral_reads_the_outer_row_beside_its_own() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    // An outer column in the projection, next to the inline view's own.
    let result = harness
        .exec(
            "SELECT c.id, lv.k, lv.amount FROM lat_customers c, LATERAL (\
             SELECT c.id AS k, o.amount FROM lat_orders o WHERE o.customer_id = c.id) lv \
             ORDER BY 1, 3",
        )
        .await;
    assert_eq!(column_names(&result), vec!["ID", "K", "AMOUNT"]);
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "1", "10"],
            vec!["1", "1", "20"],
            vec!["1", "1", "30"],
            vec!["2", "2", "5"],
        ]
    );

    // The same with `SELECT *`, whose column order live keeps.
    let result = harness
        .exec(
            "SELECT * FROM lat_customers c, LATERAL (\
             SELECT c.id AS k, o.amount FROM lat_orders o WHERE o.customer_id = c.id) lv \
             ORDER BY 1, 4",
        )
        .await;
    assert_eq!(column_names(&result), vec!["ID", "NAME", "K", "AMOUNT"]);
    assert_eq!(rows(&result).len(), 4);

    // A predicate that reads the outer row beside the correlation.
    let result = harness
        .exec(
            "SELECT c.id, lv.amount FROM lat_customers c, LATERAL (\
             SELECT o.amount FROM lat_orders o \
             WHERE o.customer_id = c.id AND o.amount > c.id * 10) lv ORDER BY 1, 2",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["1", "20"], vec!["1", "30"]]);

    // Two correlations: both are join keys.
    let result = harness
        .exec(
            "SELECT c.id, lv.amount FROM lat_customers c, LATERAL (\
             SELECT o.amount FROM lat_orders o \
             WHERE o.customer_id = c.id AND o.id = c.id) lv ORDER BY 1, 2",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["1", "10"]]);

    // An inline view with a join of its own.
    let result = harness
        .exec(
            "SELECT c.id, lv.amount FROM lat_customers c, LATERAL (\
             SELECT o.amount FROM lat_orders o JOIN lat_customers x ON x.id = o.id \
             WHERE o.customer_id = c.id) lv ORDER BY 1, 2",
        )
        .await;
    // Only orders whose id a customer has survive the inline view's own join.
    assert_eq!(
        rows(&result),
        vec![vec!["1", "10"], vec!["1", "20"], vec!["1", "30"]]
    );

    // An outer column no correlation covers is still refused rather than guessed.
    let error = harness
        .try_exec(
            "SELECT * FROM lat_customers c, LATERAL (\
             SELECT c.name AS n, o.amount FROM lat_orders o WHERE o.customer_id = c.id) lv",
        )
        .await
        .expect_err("an outer column no equality covers");
    assert!(error.to_string().contains("LATERAL"), "{error}");
}

/// A wildcard over a view that is being inlined takes its options with it: the
/// columns it names are the inline view's, not a row source that is gone.
#[tokio::test]
async fn lateral_wildcard_options_apply_to_the_inlined_columns() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    let result = harness
        .exec("SELECT lv.* EXCLUDE (k) FROM lat_customers c, LATERAL (SELECT c.id AS k, c.name) lv ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["NAME"]);
    assert_eq!(rows(&result), vec![vec!["a"], vec!["b"], vec!["c"]]);

    let result = harness
        .exec("SELECT lv.* RENAME (k AS id_copy) FROM lat_customers c, LATERAL (SELECT c.id AS k, c.name) lv ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["ID_COPY", "NAME"]);

    let result = harness
        .exec("SELECT lv.* REPLACE (k * 10 AS k) FROM lat_customers c, LATERAL (SELECT c.id AS k, c.name) lv ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["K", "NAME"]);
    assert_eq!(rows(&result)[0], vec!["10", "a"]);

    // The unqualified `*` keeps taking every column, options or not.
    let result = harness
        .exec("SELECT * FROM lat_customers c, LATERAL (SELECT c.id AS k) lv ORDER BY 1")
        .await;
    assert_eq!(column_names(&result), vec!["ID", "NAME", "K"]);
}

/// A correlated inline view whose body or clause live cannot evaluate answers
/// live's `002031`, and an uncorrelated body stays a plain derived table.
#[tokio::test]
async fn lateral_correlated_bodies_and_clauses_answer_live() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    for (sql, why) in [
        (
            "SELECT * FROM lat_customers c, LATERAL (\
             SELECT o.amount FROM lat_orders o WHERE o.customer_id = c.id \
             UNION ALL SELECT c.id) lv",
            "a correlated set operation",
        ),
        (
            "SELECT * FROM lat_customers c, LATERAL (\
             SELECT o.amount FROM lat_orders o WHERE o.customer_id = c.id \
             ORDER BY o.amount + c.id) lv",
            "an outer reference in the inline view's ORDER BY",
        ),
        (
            "SELECT * FROM lat_customers c, LATERAL (\
             SELECT o.amount FROM lat_orders o WHERE o.customer_id = c.id \
             QUALIFY ROW_NUMBER() OVER (ORDER BY o.amount) = 1) lv",
            "a correlated inline view carrying QUALIFY",
        ),
    ] {
        let error = harness.try_exec(sql).await.expect_err(why);
        assert_eq!(error.code(), "002031", "{why}: {error}");
    }

    // An uncorrelated set-operation body is an ordinary derived table.
    let result = harness
        .exec(
            "SELECT c.id, lv.amount FROM lat_customers c, LATERAL (\
             SELECT amount FROM lat_orders o UNION ALL SELECT 99) lv ORDER BY 1, 2",
        )
        .await;
    assert_eq!(rows(&result).len(), 15);
}

/// A scalar subquery is declared as its own single projection declares it, so the
/// aggregate it wraps keeps live's type: `COUNT(*)` is `NUMBER(18,0)` whether it is
/// the projection itself or wrapped in a subquery (the Arrow type of a subquery is
/// a bare integer).
#[tokio::test]
async fn a_scalar_subquery_is_typed_like_the_aggregate_it_wraps() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    let result = harness
        .exec("SELECT (SELECT COUNT(*) FROM lat_orders) AS n FROM lat_customers LIMIT 1")
        .await;
    assert_eq!(result.columns[0].name, "N");
    assert_eq!(result.columns[0].precision, Some(18));
    assert_eq!(result.columns[0].scale, 0);

    let result = harness
        .exec("SELECT (SELECT COUNT_IF(o.amount > 0) FROM lat_orders o) AS n FROM lat_customers LIMIT 1")
        .await;
    assert_eq!(result.columns[0].precision, Some(13));

    // The lateral inlining path reaches the same declaration.
    let result = harness
        .exec(
            "SELECT lv.n FROM lat_customers c, LATERAL (\
               SELECT COUNT(*) AS n FROM lat_orders o WHERE o.customer_id = c.id) lv LIMIT 1",
        )
        .await;
    assert_eq!(result.columns[0].precision, Some(18));
}

/// A table function is a row source, not a join partner: live answers a join
/// predicate on one with `000002`, and evaluates the joined spelling that has none.
#[tokio::test]
async fn lateral_table_function_joins_answer_live() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    for sql in [
        "SELECT * FROM lat_customers c \
         INNER JOIN LATERAL SPLIT_TO_TABLE(c.name, ',') f ON TRUE",
        "SELECT * FROM lat_customers c \
         INNER JOIN LATERAL FLATTEN(input => ARRAY_CONSTRUCT(c.id)) f ON TRUE",
        "SELECT * FROM lat_customers c \
         LEFT JOIN LATERAL FLATTEN(input => ARRAY_CONSTRUCT(c.id)) f ON TRUE",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("an ON clause on a table function");
        assert_eq!(error.code(), "000002", "{sql}: {error}");
    }

    // Without the `ON`, every joined spelling is the comma form.
    for sql in [
        "SELECT c.id, f.value FROM lat_customers c \
         CROSS JOIN LATERAL SPLIT_TO_TABLE(c.name, ',') f ORDER BY 1, 2",
        "SELECT c.id, f.value FROM lat_customers c \
         JOIN LATERAL SPLIT_TO_TABLE(c.name, ',') f ORDER BY 1, 2",
        "SELECT c.id, f.value FROM lat_customers c \
         LEFT JOIN LATERAL SPLIT_TO_TABLE(c.name, ',') f ORDER BY 1, 2",
    ] {
        let result = harness.exec(sql).await;
        assert_eq!(
            rows(&result),
            vec![vec!["1", "a"], vec!["2", "b"], vec!["3", "c"]],
            "{sql}"
        );
    }
}

/// A subquery carried by an *expression* is rewritten like any other: the
/// `FROM`/set-operation walk does not reach it, so its own pass does — a `LATERAL`,
/// a `TOP` or a wildcard inside one behaves as it does at the top level.
#[tokio::test]
async fn lateral_inside_an_expression_subquery_is_rewritten() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    // A scalar subquery in the select list.
    let result = harness
        .exec("SELECT (SELECT MAX(l.k) FROM lat_customers t2, LATERAL (SELECT t2.id AS k) l) AS m")
        .await;
    assert_eq!(column_names(&result), vec!["M"]);
    assert_eq!(rows(&result), vec![vec!["3"]]);

    // …in a predicate.
    let result = harness
        .exec(
            "SELECT c.id FROM lat_customers c WHERE \
             (SELECT MAX(l.k) FROM lat_customers t2, LATERAL (SELECT t2.id AS k) l) >= c.id \
             ORDER BY 1",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["2"], vec!["3"]]);

    // …and in `EXISTS` / `IN`, which carry their subquery as an expression too.
    let result = harness
        .exec(
            "SELECT c.id FROM lat_customers c WHERE EXISTS (\
             SELECT 1 FROM lat_orders o, LATERAL (SELECT o.customer_id AS k) \
             WHERE o.customer_id = c.id) ORDER BY 1",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["2"]]);
    let result = harness
        .exec(
            "SELECT c.id FROM lat_customers c WHERE c.id IN (\
             SELECT l.k FROM lat_customers t2, LATERAL (SELECT t2.id AS k) l) ORDER BY 1",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["2"], vec!["3"]]);

    // The whole rewrite applies inside such a subquery, not only the lateral.
    let result = harness
        .exec("SELECT (SELECT COUNT(*) FROM (SELECT * FROM lat_orders) q) AS n")
        .await;
    assert_eq!(rows(&result), vec![vec!["4"]]);
}

/// A user-defined table function whose argument reads the outer row is what
/// `LATERAL` is for: the expanded body becomes a lateral inline view and is
/// evaluated once per outer row.
#[tokio::test]
async fn lateral_user_defined_table_function_reads_the_outer_row() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;
    for sql in [
        "CREATE FUNCTION one_row(n INTEGER) RETURNS TABLE (i INTEGER) AS 'SELECT 1 AS i'",
        "CREATE FUNCTION filtered(n INTEGER) RETURNS TABLE (i INTEGER) AS \
         'SELECT i FROM (SELECT 1 AS i UNION ALL SELECT 2 UNION ALL SELECT 3) q WHERE i <= n'",
        "CREATE FUNCTION mirror(n INTEGER) RETURNS TABLE (i INTEGER) AS 'SELECT n AS i'",
    ] {
        harness.exec(sql).await;
    }

    // An argument the body ignores.
    let result = harness
        .exec("SELECT c.id, f.i FROM lat_customers c, LATERAL one_row(c.id) f ORDER BY 1")
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["1", "1"], vec!["2", "1"], vec!["3", "1"]]
    );

    // An argument the body filters with: the predicate reads the outer row, so it
    // becomes a join predicate.
    let result = harness
        .exec("SELECT c.id, f.i FROM lat_customers c, LATERAL filtered(c.id) f ORDER BY 1, 2")
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "1"],
            vec!["2", "1"],
            vec!["2", "2"],
            vec!["3", "1"],
            vec!["3", "2"],
            vec!["3", "3"],
        ]
    );

    // An argument the body projects.
    let result = harness
        .exec("SELECT c.id, f.i FROM lat_customers c, LATERAL mirror(c.id) f ORDER BY 1")
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["1", "1"], vec!["2", "2"], vec!["3", "3"]]
    );

    // A constant argument still expands to a plain derived table, one row set for
    // every outer row.
    let result = harness
        .exec("SELECT c.id, f.i FROM lat_customers c, LATERAL filtered(2) f ORDER BY 1, 2")
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "1"],
            vec!["1", "2"],
            vec!["2", "1"],
            vec!["2", "2"],
            vec!["3", "1"],
            vec!["3", "2"],
        ]
    );
}

/// A `USING` list names columns the join can read, and the lateral view is not in
/// scope for it — live answers `002004`, where dropping the list would silently join
/// on the correlation alone.
#[tokio::test]
async fn lateral_join_using_answers_live() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    for sql in [
        "SELECT * FROM lat_customers c INNER JOIN LATERAL (\
         SELECT o.customer_id, o.amount FROM lat_orders o WHERE o.customer_id = c.id) lv \
         USING (amount)",
        "SELECT * FROM lat_customers c INNER JOIN LATERAL (\
         SELECT o.amount FROM lat_orders o WHERE o.customer_id = c.id) lv USING (id)",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("a USING list over a lateral view");
        assert_eq!(error.code(), "002004", "{sql}: {error}");
    }
}

/// A time range the table does not keep answers live's `000707 (02000)`, with its two
/// sentences.
#[tokio::test]
async fn time_travel_outside_the_retention_is_000707() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE travel_target (a INTEGER)").await;
    harness.exec("INSERT INTO travel_target VALUES (1)").await;

    for sql in [
        "SELECT * FROM travel_target AT(OFFSET => -3600)",
        "SELECT * FROM travel_target BEFORE(TIMESTAMP => '2020-01-01'::TIMESTAMP_NTZ)",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("a time the table does not have");
        assert_eq!(error.code(), "000707", "{sql}: {error}");
        assert_eq!(error.sql_state(), "02000", "{sql}: {error}");
        assert!(
            error
                .to_string()
                .contains("Time travel data is not available"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn lateral_outside_the_measured_shapes_is_an_error() {
    let mut harness = Harness::new().await;
    harness.setup_lateral_fixture().await;

    // An outer reference in a clause the rewrite does not move is refused.
    let error = harness
        .try_exec(
            "SELECT * FROM lat_customers c, LATERAL (\
             SELECT o.id FROM lat_orders o WHERE o.customer_id = c.id \
             GROUP BY o.id, c.name) lv",
        )
        .await
        .expect_err("an outer reference in GROUP BY");
    assert_eq!(error.code(), "002031", "{error}");

    // An aggregate with no correlation is an uncorrelated inline view, which is a
    // one-row derived table: every outer row gets the same count, as live answers.
    let result = harness
        .exec(
            "SELECT c.id, lv.n FROM lat_customers c, \
             LATERAL (SELECT COUNT(*) AS n FROM lat_orders o) lv ORDER BY 1",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["1", "4"], vec!["2", "4"], vec!["3", "4"]]
    );
}

#[tokio::test]
async fn rewrites_cope_with_empty_inputs() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE hollow (id INTEGER, ts TIMESTAMP_NTZ)")
        .await;

    // MATCH_RECOGNIZE and RESAMPLE need the source's schema even with no rows.
    let result = harness
        .exec(
            "SELECT * FROM hollow MATCH_RECOGNIZE (ORDER BY id MEASURES MATCH_NUMBER() AS m \
             PATTERN (A) DEFINE A AS id > 0)",
        )
        .await;
    assert!(rows(&result).is_empty());
    assert_eq!(column_names(&result), vec!["M"]);

    let result = harness
        .exec("SELECT * FROM hollow RESAMPLE(USING id INCREMENT BY 1)")
        .await;
    assert!(rows(&result).is_empty());

    // FETCH … PERCENT is a wrapper, not a LIMIT; it must not be undone.
    harness
        .exec("INSERT INTO hollow VALUES (1, NULL), (2, NULL), (3, NULL), (4, NULL)")
        .await;
    let result = harness
        .exec("SELECT id FROM hollow ORDER BY id FETCH FIRST 50 PERCENT ROWS ONLY")
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["2"]]);

    // ORDER BY ALL orders by the row source's columns when the projection is `*`.
    let result = harness.exec("SELECT * FROM hollow ORDER BY ALL DESC").await;
    assert_eq!(rows(&result)[0][0], "4");
}

#[tokio::test]
async fn time_travel_on_a_view_is_rejected() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE tv (id INTEGER)")
        .await;
    harness
        .exec("CREATE OR REPLACE VIEW tv_view AS SELECT id FROM tv")
        .await;

    let error = harness
        .try_exec("SELECT * FROM tv_view AT(TIMESTAMP => '2024-01-01'::TIMESTAMP_TZ)")
        .await
        .expect_err("Time Travel on a view must say so, not ignore the clause");
    assert!(error.to_string().contains("view"), "{error}");
}

#[tokio::test]
async fn semantic_definitions_cannot_reference_semantic_names() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE OR REPLACE TABLE sd (v INTEGER)").await;
    let error = harness
        .try_exec(
            "CREATE SEMANTIC VIEW sd_view TABLES (o AS sd) \
             METRICS (o.a AS SUM(o.v), o.b AS o.a)",
        )
        .await
        .expect_err("metric-on-metric is not implemented, and must not be guessed");
    assert!(error.to_string().contains("semantic name"), "{error}");
}

#[tokio::test]
async fn ranking_window_functions_default_to_the_whole_window() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE ranked (id INTEGER, g VARCHAR, o INTEGER, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO ranked VALUES (1,'A',1,10),(2,'A',2,20),(3,'A',3,30),(4,'B',1,40)")
        .await;

    // `functions-window-syntax`: for FIRST_VALUE, LAST_VALUE and NTH_VALUE "the
    // default is the entire window … this behavior does not comply with the ANSI
    // standard", so LAST_VALUE is the last row of the partition rather than the
    // current one, and NTH_VALUE sees rows the current-row frame has not reached.
    let result = harness
        .exec("SELECT id, LAST_VALUE(v) OVER (PARTITION BY g ORDER BY o) FROM ranked ORDER BY id")
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "30"],
            vec!["2", "30"],
            vec!["3", "30"],
            vec!["4", "40"],
        ]
    );

    let result = harness
        .exec("SELECT id, NTH_VALUE(v, 2) OVER (PARTITION BY g ORDER BY o) FROM ranked ORDER BY id")
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "20"],
            vec!["2", "20"],
            vec!["3", "20"],
            vec!["4", ""],
        ],
        "the partition with a single row has no second value"
    );

    // FIRST_VALUE is the same under either default, and an explicit frame still
    // wins.
    let result = harness
        .exec("SELECT id, FIRST_VALUE(v) OVER (PARTITION BY g ORDER BY o) FROM ranked ORDER BY id")
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "10"],
            vec!["2", "10"],
            vec!["3", "10"],
            vec!["4", "40"],
        ]
    );

    let result = harness
        .exec(
            "SELECT id, LAST_VALUE(v) OVER (PARTITION BY g ORDER BY o \
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM ranked ORDER BY id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "10"],
            vec!["2", "20"],
            vec!["3", "30"],
            vec!["4", "40"],
        ],
        "an explicit frame is not replaced by the default"
    );

    // A window projection reports the text the user wrote, whether this pass
    // rewrote it (the default frame above) or left it alone (the explicit frame,
    // and `MIN` below, which no rewrite pass touches). The alternative is
    // DataFusion's plan string, `min(ranked.v) PARTITION BY [ranked.g] ROWS
    // BETWEEN UNBOUNDED PRECEDING AND …`.
    let result = harness
        .exec("SELECT id, LAST_VALUE(v) OVER (PARTITION BY g ORDER BY o) FROM ranked ORDER BY id")
        .await;
    assert_eq!(
        column_names(&result),
        vec!["ID", "LAST_VALUE(V) OVER (PARTITION BY G ORDER BY O)"]
    );
    let result = harness
        .exec("SELECT MIN(v) OVER (PARTITION BY g ORDER BY o) FROM ranked")
        .await;
    assert_eq!(
        column_names(&result),
        vec!["MIN(V) OVER (PARTITION BY G ORDER BY O)"]
    );
    // An explicit alias still wins, and lowering does not disturb it.
    let result = harness
        .exec("SELECT MIN(v) OVER (PARTITION BY g) AS smallest FROM ranked")
        .await;
    assert_eq!(column_names(&result), vec!["SMALLEST"]);
}

#[tokio::test]
async fn ordered_set_aggregates_have_a_window_form() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE grouped (id INTEGER, g VARCHAR, v INTEGER)")
        .await;
    // Deliberately out of `id` order, so a missing WITHIN GROUP ordering shows.
    harness
        .exec("INSERT INTO grouped VALUES (3,'A',30),(1,'A',10),(2,'A',10),(4,'B',40)")
        .await;

    // LISTAGG's window form is `WITHIN GROUP (ORDER BY …) OVER ( [PARTITION BY] )`
    // (`functions/listagg`); the ordering decides the element order.
    let result = harness
        .exec(
            "SELECT id, LISTAGG(v, ',') WITHIN GROUP (ORDER BY id) \
             OVER (PARTITION BY g) FROM grouped ORDER BY id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "10,10,30"],
            vec!["2", "10,10,30"],
            vec!["3", "10,10,30"],
            vec!["4", "40"],
        ]
    );

    let result = harness
        .exec(
            "SELECT id, LISTAGG(v, '-') WITHIN GROUP (ORDER BY id DESC) \
             OVER (PARTITION BY g) FROM grouped ORDER BY id",
        )
        .await;
    assert_eq!(
        rows(&result)[0],
        vec!["1", "30-10-10"],
        "a descending WITHIN GROUP reverses the element order"
    );

    // Live refuses the cumulative and sliding frames over LISTAGG with
    // `002303`; an explicit frame also needs an `ORDER BY` (`002305`).
    for (sql, expected) in [
        (
            "SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY id) OVER (PARTITION BY g ORDER BY id) FROM grouped",
            "Cumulative window frame unsupported for function LISTAGG",
        ),
        (
            "SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY id) \
             OVER (PARTITION BY g ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM grouped",
            "Window frame requires an ORDER BY clause.",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("the window form takes PARTITION BY only");
        assert!(error.to_string().contains(expected), "{sql}: {error}");
    }
}

#[tokio::test]
async fn percentile_window_forms_match_the_aggregate_form() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE spread (id INTEGER, g VARCHAR, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO spread VALUES (1,'A',10),(2,'A',20),(3,'A',30),(4,'B',40)")
        .await;

    // `PERCENTILE_CONT( <p> ) WITHIN GROUP (ORDER BY …) OVER ( [PARTITION BY] )`
    // (`functions/percentile_cont`), linear interpolation between neighbours.
    let result = harness
        .exec(
            "SELECT id, PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY v) OVER (PARTITION BY g) \
             FROM spread ORDER BY id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "15.000"],
            vec!["2", "15.000"],
            vec!["3", "15.000"],
            vec!["4", "40.000"],
        ]
    );
    // Both forms declare `s + 3` for a fixed-point argument
    // (`functions/median`), so the window form must not fall back to DOUBLE.
    let column = &result.columns[1];
    assert_eq!(column.wire_type, "fixed");
    assert_eq!(
        (column.precision, column.scale),
        (Some(38), 3),
        "{column:?}"
    );

    // The lowered call reports the Snowflake text, not the plan expression it
    // became (`percentile_cont(v, Decimal128(0.25,1,1)) PARTITION BY [g] ...`).
    assert_eq!(
        column_names(&result)[1],
        "PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY V) OVER (PARTITION BY G)"
    );

    // A descending ordering counts the percentile from the other end.
    let result = harness
        .exec(
            "SELECT id, PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY v DESC) \
             OVER (PARTITION BY g) FROM spread ORDER BY id",
        )
        .await;
    assert_eq!(rows(&result)[0], vec!["1", "25.000"]);

    // `PERCENTILE_DISC` returns the value at rank `ceil(p * n)`, and keeps the
    // argument's type.
    let result = harness
        .exec(
            "SELECT id, PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY v) \
             OVER (PARTITION BY g) FROM spread ORDER BY id",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![
            vec!["1", "10"],
            vec!["2", "10"],
            vec!["3", "10"],
            vec!["4", "40"],
        ]
    );
    assert_eq!(result.columns[1].wire_type, "fixed");

    // The range is checked on the value the user wrote, before it is reversed
    // for a descending ordering.
    let error = harness
        .try_exec(
            "SELECT PERCENTILE_CONT(1.5) WITHIN GROUP (ORDER BY v DESC) \
             OVER (PARTITION BY g) FROM spread",
        )
        .await
        .expect_err("the percentile is out of range");
    assert!(
        error.to_string().contains("1.5"),
        "the message must name the written value: {error}"
    );

    // The plain aggregate form is unchanged.
    let result = harness
        .exec("SELECT g, MEDIAN(v) FROM spread GROUP BY g ORDER BY g")
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["A", "20.000"], vec!["B", "40.000"]]
    );
}

#[tokio::test]
async fn qualify_filters_after_window_functions() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE qt (i INTEGER, p VARCHAR, o INTEGER)")
        .await;
    harness
        .exec("INSERT INTO qt (i, p, o) VALUES (1,'A',1),(2,'A',2),(3,'B',1),(4,'B',2)")
        .await;

    // The `constructs/qualify` examples: filtering on a window function, and the
    // same result by nesting.
    let result = harness
        .exec("SELECT i, p, o FROM qt QUALIFY ROW_NUMBER() OVER (PARTITION BY p ORDER BY o) = 1")
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["1", "A", "1"], vec!["3", "B", "1"]]
    );

    // "Expressions in the SELECT list, including window functions, can be
    // referred to by the column alias defined in the SELECT list."
    let result = harness
        .exec(
            "SELECT i, p, o, ROW_NUMBER() OVER (PARTITION BY p ORDER BY o) AS row_num \
             FROM qt QUALIFY row_num = 1",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["1", "A", "1", "1"], vec!["3", "B", "1", "1"],]
    );

    // A window function in the select list is enough on its own: the predicate
    // does not have to repeat it.
    let result = harness
        .exec(
            "SELECT i, ROW_NUMBER() OVER (PARTITION BY p ORDER BY o) AS row_num \
             FROM qt QUALIFY i > 1 ORDER BY i",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["2", "2"], vec!["3", "1"], vec!["4", "2"],]
    );

    // QUALIFY is evaluated before DISTINCT and before ORDER BY.
    let result = harness
        .exec(
            "SELECT DISTINCT p, ROW_NUMBER() OVER (PARTITION BY p ORDER BY o) AS row_num \
             FROM qt QUALIFY o = 1 ORDER BY p",
        )
        .await;
    assert_eq!(
        rows(&result),
        vec![vec!["A", "1"], vec!["B", "1"]],
        "the duplicate partition labels collapse after the filter"
    );

    // "QUALIFY supports aggregates and subqueries in the predicate."
    let result = harness
        .exec(
            "SELECT p, SUM(o) OVER (PARTITION BY p) AS r FROM qt WHERE o < 4 \
             GROUP BY p, o HAVING SUM(i) > 3 \
             QUALIFY r IN (SELECT MIN(i) FROM qt GROUP BY p HAVING MIN(i) > 3)",
        )
        .await;
    assert!(
        rows(&result).is_empty(),
        "the subquery has no row above the HAVING threshold"
    );

    // The clause requires a window function in one of the two places, and
    // QUALIFY is a reserved word — in every alias position.
    for sql in [
        "SELECT i FROM qt QUALIFY i > 1",
        "SELECT 1 AS qualify",
        "SELECT 1 qualify",
        "SELECT * FROM qt AS qualify",
        "SELECT qt.i FROM qt JOIN qt AS qualify ON qt.i = qualify.i",
        "SELECT * FROM (SELECT i FROM qt) AS q(qualify)",
        "SELECT * FROM (qt JOIN qt AS u ON qt.i = u.i) AS qualify",
    ] {
        let error = harness.try_exec(sql).await.expect_err("rejected");
        assert!(
            error.to_string().to_lowercase().contains("qualify"),
            "{sql}: {error}"
        );
    }
    // Quoting makes it an ordinary identifier again. (What the wire makes of a
    // quoted alias's case is `snowflake_name`'s business, not this test's.)
    let result = harness
        .exec("SELECT i AS \"qualify\" FROM qt ORDER BY i")
        .await;
    assert_eq!(rows(&result).len(), 4);
    assert_eq!(column_names(&result)[0].to_lowercase(), "qualify");
}

/// `WHERE` resolves a bare name against the row sources first and the select
/// list's aliases second. The alias form is what
/// `user-guide/snowflake-cortex/vector-embeddings` asks for — the similarity is
/// aliased in the `SELECT` list and filtered on in the predicate — and the
/// precedence is the other half of that page's advice: `sql-reference/sql/select`
/// says not to alias a column with the name of another column the query
/// references.
#[tokio::test]
async fn where_reads_the_select_list_as_lateral_aliases() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE wq (a INTEGER, b INTEGER)")
        .await;
    harness
        .exec("INSERT INTO wq VALUES (1, 10), (2, 20), (3, 30)")
        .await;

    // The alias stands for its expression, in every position of the predicate.
    let result = harness
        .exec("SELECT a * b AS total FROM wq WHERE total > 20 ORDER BY a")
        .await;
    assert_eq!(rows(&result), vec![vec!["40"], vec!["90"]]);

    // The expression goes in as one operand: `c * 2` is `(a + 1) * 2`, not
    // `a + 1 * 2`.
    let result = harness
        .exec("SELECT a + 1 AS c FROM wq WHERE c * 2 > 6 ORDER BY a")
        .await;
    assert_eq!(rows(&result), vec![vec!["4"]]);

    // A row source's own column wins over an alias of the same name: `b` is the
    // table's column, so the filters are 20 and 30 and not every row (which is
    // what `a * 100 > 10` would select).
    let result = harness
        .exec("SELECT a * 100 AS b FROM wq WHERE b > 10 ORDER BY a")
        .await;
    assert_eq!(rows(&result), vec![vec!["200"], vec!["300"]]);

    // A boolean alias is a predicate, as a boolean column would be.
    let result = harness
        .exec("SELECT a, a > 1 AS big FROM wq WHERE big ORDER BY a")
        .await;
    assert_eq!(rows(&result), vec![vec!["2", "true"], vec!["3", "true"]]);

    // An alias may be written out of a row source the pass has to ask the
    // `FLATTEN` rewrite about, because the derived table does not exist yet.
    harness
        .exec("CREATE OR REPLACE TABLE wq_v (id INT, v VARIANT)")
        .await;
    harness
        .exec(
            "INSERT INTO wq_v VALUES (1, '{\"tags\": [\"a\", \"b\"]}'), \
             (2, '{\"tags\": [\"b\"]}')",
        )
        .await;
    let result = harness
        .exec(
            "SELECT id, f.value::VARCHAR AS tag FROM wq_v, LATERAL FLATTEN(INPUT => v, PATH => 'tags') f \
             WHERE tag = 'b' ORDER BY id",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["1", "b"], vec!["2", "b"]]);

    // An alias over a row source the pass cannot plan yet: `SPLIT_TO_TABLE` is a
    // derived table only after its own rewrite, which is what answers for the
    // columns it will expose.
    harness
        .exec("CREATE OR REPLACE TABLE wq_s (s VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO wq_s VALUES ('a,b'), ('b,c')")
        .await;
    let result = harness
        .exec(
            "SELECT x.value AS token FROM wq_s, LATERAL SPLIT_TO_TABLE(s, ',') x \
             WHERE token = 'b' ORDER BY x.index",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["b"], vec!["b"]]);

    // A CTE's columns are in scope before the body is rewritten, so a name it
    // exposes is a column and not an alias.
    let result = harness
        .exec(
            "WITH c AS (SELECT a, b FROM wq) \
             SELECT a * b AS total FROM c WHERE total > 20 ORDER BY a",
        )
        .await;
    assert_eq!(rows(&result), vec![vec!["40"], vec!["90"]]);

    // A name inside a subquery belongs to the subquery: the inner `b` is the
    // table's column, not the outer alias `a + 1` (which would select nothing).
    let result = harness
        .exec("SELECT a + 1 AS b FROM wq WHERE a IN (SELECT a FROM wq WHERE b = 30)")
        .await;
    assert_eq!(rows(&result), vec![vec!["4"]]);

    // A derived table's own `SELECT` resolves its own aliases, and only its own:
    // the inner `c` is the inner list's, whatever the outer query aliases.
    let result = harness
        .exec("SELECT q.c FROM (SELECT a * b AS c FROM wq WHERE c > 20) q ORDER BY q.c")
        .await;
    assert_eq!(rows(&result), vec![vec!["40"], vec!["90"]]);

    // Only a bare name reads the select list; a qualified one still names a row
    // source's column, and there is no `wq.c`.
    let error = harness
        .try_exec("SELECT a + 1 AS c FROM wq WHERE wq.c > 1")
        .await
        .expect_err("a qualified reference names a row source");
    assert!(error.to_string().contains("c"), "{error}");
}

#[tokio::test]
async fn order_by_inside_over_is_rejected_for_the_renamed_aggregates() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE reversed (id INTEGER, g VARCHAR, v INTEGER)")
        .await;
    harness
        .exec("INSERT INTO reversed VALUES (1,'A',10),(2,'A',20)")
        .await;

    // Both names are replaced before the aggregate rules run; the frame rule
    // has to see through the internal names and answer live's cumulative-frame
    // refusal with the documented function name.
    for (sql, name) in [
        (
            "SELECT LISTAGG(v, ',') OVER (PARTITION BY g ORDER BY id) FROM reversed",
            "LISTAGG",
        ),
        (
            "SELECT HASH_AGG(v) OVER (PARTITION BY g ORDER BY id) FROM reversed",
            "HASH_AGG",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("ORDER BY implies the cumulative default frame");
        assert!(
            error.to_string().contains(&format!(
                "Cumulative window frame unsupported for function {name}"
            )),
            "{sql}: {error}"
        );
    }

    // Without the clause both still answer.
    let result = harness
        .exec("SELECT DISTINCT LISTAGG(v, ',') OVER (PARTITION BY g) FROM reversed")
        .await;
    assert_eq!(rows(&result), vec![vec!["10,20"]]);
    let result = harness
        .exec("SELECT DISTINCT HASH_AGG(v) OVER (PARTITION BY g) FROM reversed")
        .await;
    assert_eq!(rows(&result).len(), 1);
}

#[tokio::test]
async fn derived_tables_and_views_name_an_expression() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE src (v INTEGER, g VARCHAR)")
        .await;
    harness.exec("INSERT INTO src VALUES (1,'A'),(2,'A')").await;

    // A derived table, a CTE and a view body are row sources whose output names
    // are needed before planning. Without an alias the wildcard expansion guessed
    // `upper` while the plan named the field `upper(src.g)`, so reading any of
    // these failed with "No field named upper".
    let result = harness
        .exec("SELECT * FROM (SELECT UPPER(g) FROM src) q")
        .await;
    assert_eq!(rows(&result), vec![vec!["A"], vec!["A"]]);
    assert_eq!(column_names(&result), vec!["UPPER(G)"]);

    let result = harness
        .exec("SELECT * FROM (SELECT v + 1 FROM src) q")
        .await;
    assert_eq!(column_names(&result), vec!["V + 1"]);

    let result = harness
        .exec("WITH c AS (SELECT MIN(v) OVER (PARTITION BY g) FROM src) SELECT * FROM c")
        .await;
    assert_eq!(column_names(&result), vec!["MIN(V) OVER (PARTITION BY G)"]);

    // A view stores one column per name, so live refuses an unaliased expression
    // in its body (`002022 Missing column specification`).
    let error = harness
        .try_exec(
            "CREATE OR REPLACE VIEW unnamed AS \
             SELECT g, UPPER(g), MIN(v) OVER (PARTITION BY g) FROM src",
        )
        .await
        .expect_err("a view's expression column needs a name");
    assert!(
        error.to_string().contains("Missing column specification"),
        "{error}"
    );

    harness
        .exec(
            "CREATE OR REPLACE VIEW named AS \
             SELECT g, UPPER(g) AS u, MIN(v) OVER (PARTITION BY g) AS m FROM src",
        )
        .await;
    let result = harness.exec("SELECT * FROM named ORDER BY g").await;
    assert_eq!(column_names(&result), vec!["G", "U", "M"]);
    assert_eq!(
        rows(&result),
        vec![vec!["A", "A", "1"], vec!["A", "A", "1"]]
    );
    // Reading the view twice must not stack aliases on top of each other.
    let again = harness.exec("SELECT * FROM named ORDER BY g").await;
    assert_eq!(rows(&again), rows(&result));

    // A bare column reference keeps the column's own name, not `SRC.V`.
    let result = harness
        .exec("SELECT * FROM (SELECT src.v FROM src) q")
        .await;
    assert_eq!(column_names(&result), vec!["V"]);

    // `CREATE TABLE AS` reaches the planner through a text path of its own, so it
    // is the third place the same names have to agree.
    harness
        .exec("CREATE OR REPLACE TABLE named_ctas AS SELECT * FROM (SELECT UPPER(g) FROM src) q")
        .await;
    let result = harness.exec("SELECT * FROM named_ctas").await;
    assert_eq!(column_names(&result), vec!["UPPER(G)"]);
    assert_eq!(rows(&result), vec![vec!["A"], vec!["A"]]);
}

#[tokio::test]
async fn a_projection_may_repeat_a_name() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE repeated (a INTEGER)")
        .await;
    harness.exec("INSERT INTO repeated VALUES (1)").await;

    // Snowflake accepts a repeated name and reports it twice; the plan carries an
    // internal name instead, because DataFusion rejects a projection whose
    // expressions collide.
    let cases: [(&str, &[&str], &[&str]); 7] = [
        ("SELECT 1, 1", &["1", "1"], &["1", "1"]),
        ("SELECT 'x', 'x'", &["'X'", "'X'"], &["x", "x"]),
        ("SELECT 1 AS a, 2 AS a", &["A", "A"], &["1", "2"]),
        ("SELECT a, a FROM repeated", &["A", "A"], &["1", "1"]),
        // The same column spelled two ways is one output name, as live reports it.
        (
            "SELECT a, repeated.a FROM repeated",
            &["A", "A"],
            &["1", "1"],
        ),
        (
            "SELECT COUNT(*), COUNT(*)",
            &["COUNT(*)", "COUNT(*)"],
            &["1", "1"],
        ),
        (
            // `ROW_NUMBER` rejects an empty window in Snowflake, so the spec
            // carries the `ORDER BY` one copy needs to be legal at all.
            "SELECT ROW_NUMBER() OVER (ORDER BY 1), ROW_NUMBER() OVER (ORDER BY 1)",
            &[
                "ROW_NUMBER() OVER (ORDER BY 1)",
                "ROW_NUMBER() OVER (ORDER BY 1)",
            ],
            &["1", "1"],
        ),
    ];
    for (sql, expected_names, expected_values) in cases {
        let result = harness
            .try_exec(sql)
            .await
            .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"));
        assert_eq!(column_names(&result), expected_names, "{sql}");
        assert_eq!(rows(&result), vec![expected_values], "{sql}");
    }

    // A quoted alias keeps its spelling on both copies.
    let result = harness
        .exec("SELECT 1 AS \"Mixed Case\", 2 AS \"Mixed Case\"")
        .await;
    assert_eq!(
        column_names(&result),
        vec!["Mixed Case", "Mixed Case"],
        "quoted alias"
    );

    // A set operation names its columns after the first branch.
    let result = harness.exec("SELECT 1, 1 UNION ALL SELECT 2, 3").await;
    assert_eq!(column_names(&result), vec!["1", "1"]);
    assert_eq!(rows(&result), vec![vec!["1", "1"], vec!["2", "3"]]);
}

#[tokio::test]
async fn an_insert_select_may_repeat_a_projection_name() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE ins (a BOOLEAN, b BOOLEAN, c NUMBER, d NUMBER)")
        .await;
    // The values are taken by position, so only the *names* ever collided.
    harness
        .exec("INSERT INTO ins SELECT FALSE, FALSE, 1, 2")
        .await;
    harness
        .exec("INSERT INTO ins SELECT TRUE, FALSE, 7, 7")
        .await;
    harness
        .exec("INSERT INTO ins SELECT FALSE AS A, FALSE AS B, 1 AS C, 1 AS D")
        .await;
    let result = harness.exec("SELECT * FROM ins").await;
    // A table's row order is its storage order, so the three inserts are compared
    // as a set.
    let mut stored = rows(&result);
    stored.sort();
    assert_eq!(
        stored,
        vec![
            vec!["false", "false", "1", "1"],
            vec!["false", "false", "1", "2"],
            vec!["true", "false", "7", "7"],
        ]
    );
}

#[tokio::test]
async fn a_top_level_expression_is_named_after_its_text() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE named (v INTEGER, g VARCHAR)")
        .await;
    harness.exec("INSERT INTO named VALUES (1, 'a')").await;

    // An unaliased expression is named after the text the user wrote, upper-cased
    // whole, rather than after the planned expression (`T.V`, `Int64(1)`,
    // `1 + 1`). Verified against a live account, which reports `UPPER('A')` for
    // `SELECT UPPER('a')`, `'HELLO WORLD'` for `SELECT 'hello world'` and
    // `IFF(1=1, 'A', 'B')` for `SELECT IFF(1=1, 'a', 'b')` — the fold takes the
    // literals with it. The doc output blocks that print `ARRAY_REPEAT('hello', 2)`
    // are stale.
    let cases: [(&str, &[&str]); 8] = [
        ("SELECT v + 1 FROM named", &["V + 1"]),
        ("SELECT UPPER(g) FROM named", &["UPPER(G)"]),
        ("SELECT 1", &["1"]),
        ("SELECT 'x'", &["'X'"]),
        ("SELECT 'hello world'", &["'HELLO WORLD'"]),
        ("SELECT UPPER('a')", &["UPPER('A')"]),
        (
            "SELECT COALESCE(g, 'none') FROM named",
            &["COALESCE(G, 'NONE')"],
        ),
        (
            "SELECT CAST(v AS INTEGER) FROM named",
            &["CAST(V AS INTEGER)"],
        ),
    ];
    for (sql, expected) in cases {
        let result = harness
            .try_exec(sql)
            .await
            .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"));
        assert_eq!(column_names(&result), expected, "{sql}");
    }

    // The whitespace is the source's, as live keeps it: `SELECT 1+1` reports
    // `1+1`, and what was written between the operands stays written.
    let result = harness.exec("SELECT   1   +   1").await;
    assert_eq!(column_names(&result), vec!["1   +   1"]);
    let result = harness.exec("SELECT 1+1").await;
    assert_eq!(column_names(&result), vec!["1+1"]);
    // A row source keeps the source's spacing as well.
    let result = harness
        .exec("SELECT * FROM (SELECT v  +  1 FROM named) q")
        .await;
    assert_eq!(column_names(&result), vec!["V  +  1"]);
}

/// A derived name folds its whole text, and a session function keeps its own name
/// rather than the literal it is planned as.
///
/// Verified against a live account: `SELECT "MiXeD" + 1` reports `"MIXED" + 1` and
/// `SELECT UPPER('a')` reports `UPPER('A')` — the fold takes literals and quoted
/// identifiers with it. Only a *bare* column keeps its own spelling. The session
/// functions are the one shape where the planned expression is a literal of the
/// session's value, so a name taken after the rewrite would report the value.
#[tokio::test]
async fn a_derived_name_folds_its_literals_and_a_session_function_keeps_its_name() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE spelled (\"MiXeD\" INTEGER, g VARCHAR)")
        .await;
    harness.exec("INSERT INTO spelled VALUES (1, 'a')").await;

    let cases: [(&str, &str); 6] = [
        ("SELECT \"MiXeD\" + 1 FROM spelled", "\"MIXED\" + 1"),
        (
            "SELECT COALESCE(\"MiXeD\", 0) FROM spelled",
            "COALESCE(\"MIXED\", 0)",
        ),
        ("SELECT CURRENT_SCHEMA()", "CURRENT_SCHEMA()"),
        ("SELECT CURRENT_DATABASE()", "CURRENT_DATABASE()"),
        ("SELECT CURRENT_USER()", "CURRENT_USER()"),
        ("SELECT CURRENT_WAREHOUSE()", "CURRENT_WAREHOUSE()"),
    ];
    for (sql, expected) in cases {
        let result = harness
            .try_exec(sql)
            .await
            .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"));
        assert_eq!(column_names(&result), vec![expected], "{sql}");
    }

    // A bare column keeps its own name, quoting and all.
    let bare = harness.exec("SELECT \"MiXeD\" FROM spelled").await;
    assert_eq!(column_names(&bare), vec!["MiXeD"]);

    // `NVL` is planned as `COALESCE`, but the name is still the user's text.
    let result = harness.exec("SELECT NVL(\"MiXeD\", 0) FROM spelled").await;
    // Live reports `NVL("MIXED", 0)` here too — the fold takes the quoted
    // identifier with it.
    assert_eq!(column_names(&result), vec!["NVL(\"MIXED\", 0)"]);
}

/// The session-function substitution is a text rewrite, so it has to leave a
/// literal that merely spells the call alone — `sql_text`'s own rule for every
/// scanner in it.
///
/// Before the scan was quote-aware, `SELECT 'NVL(x)'` came back as `COALESCE(x)`
/// and `SELECT 'CURRENT_SCHEMA()'` did not parse once the session's schema was
/// substituted into the surrounding quotes.
#[tokio::test]
async fn the_session_function_rewrite_leaves_literals_alone() {
    let mut harness = Harness::new().await;
    // The last two are the shapes a quote scanner gets wrong: the text arrives
    // with literals escaped (`escape_quoted` doubles a backslash) and a doubled
    // quote is one character of the value, not the end of the literal.
    let cases: [(&str, &str); 6] = [
        ("SELECT 'NVL(x)'", "NVL(x)"),
        ("SELECT 'CURRENT_SCHEMA()'", "CURRENT_SCHEMA()"),
        ("SELECT 'current_database()'", "current_database()"),
        ("SELECT 'NVL(' || 'x)'", "NVL(x)"),
        ("SELECT 'it''s NVL(x)'", "it's NVL(x)"),
        ("SELECT 'a\\'NVL(x)'", "a'NVL(x)"),
    ];
    for (sql, expected) in cases {
        let result = harness
            .try_exec(sql)
            .await
            .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"));
        assert_eq!(rows(&result), vec![vec![expected.to_string()]], "{sql}");
    }

    // The call itself still resolves, including inside a larger expression.
    let result = harness.exec("SELECT CURRENT_SCHEMA() || 'x'").await;
    assert_eq!(rows(&result), vec![vec!["PUBLICx".to_string()]]);
    // A name that merely ends in the call is a different function.
    let result = harness.exec("SELECT NVL(NULL, 7)").await;
    assert_eq!(rows(&result), vec![vec!["7".to_string()]]);
}

#[tokio::test]
async fn a_derived_table_may_repeat_a_column_name() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE repeated_src (a INTEGER, g VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO repeated_src VALUES (1, 'x')")
        .await;

    // A row source's column names are only resolved by an outer query, so live
    // accepts the repeat there: `SELECT * FROM (SELECT 1, 1)` is two columns
    // named `1`.
    let cases: [(&str, &[&str]); 4] = [
        ("SELECT * FROM (SELECT 1, 1)", &["1", "1"]),
        ("SELECT * FROM (SELECT a, a FROM repeated_src)", &["A", "A"]),
        (
            "SELECT * FROM (SELECT a AS x, g AS x FROM repeated_src) q",
            &["X", "X"],
        ),
        ("WITH c AS (SELECT 1, 1) SELECT * FROM c", &["1", "1"]),
    ];
    for (sql, expected) in cases {
        let result = harness
            .try_exec(sql)
            .await
            .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"));
        assert_eq!(column_names(&result), expected, "{sql}");
    }

    // A repeated name inside a row source is still not addressable by name.
    let error = harness
        .try_exec(
            "CREATE OR REPLACE VIEW dup_derived AS SELECT * FROM (SELECT a, a FROM repeated_src)",
        )
        .await
        .expect_err("a view over a repeated column name was created");
    assert_eq!(error.code(), "002025", "{error}");
    assert!(
        error.to_string().contains("duplicate column name 'A'"),
        "{error}"
    );
    let error = harness
        .try_exec("CREATE OR REPLACE TABLE dup_derived AS SELECT * FROM (SELECT 1, 1)")
        .await
        .expect_err("a CTAS over a repeated column name was created");
    assert!(
        error.to_string().contains("duplicate column name '1'"),
        "{error}"
    );
}

#[tokio::test]
async fn a_reference_into_a_repeated_row_source_is_ambiguous() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE ref_src (a INTEGER, g VARCHAR)")
        .await;
    harness.exec("INSERT INTO ref_src VALUES (1, 'x')").await;
    harness
        .exec("CREATE OR REPLACE TABLE ref_other (x INTEGER)")
        .await;
    harness.exec("INSERT INTO ref_other VALUES (9)").await;

    // A row source's repeated name is legal until something addresses it, which
    // live reports the same way for a qualified and an unqualified reference.
    for (sql, name) in [
        (
            "SELECT q.x FROM (SELECT a AS x, g AS x FROM ref_src) q",
            "X",
        ),
        ("SELECT x FROM (SELECT a AS x, g AS x FROM ref_src) q", "X"),
        (
            "SELECT q.x FROM (SELECT a AS x, g AS x FROM ref_src) q WHERE q.x > 0",
            "X",
        ),
        (
            "SELECT 1 FROM (SELECT a AS x, g AS x FROM ref_src) q WHERE q.x > 0",
            "X",
        ),
        (
            "SELECT q.x FROM (SELECT a AS x, g AS x FROM ref_src) q ORDER BY q.x",
            "X",
        ),
        (
            "WITH c AS (SELECT a AS x, g AS x FROM ref_src) SELECT c.x FROM c",
            "X",
        ),
        (
            "SELECT * FROM ref_src JOIN (SELECT a AS x, g AS x FROM ref_src) q \
             ON q.x = ref_src.a",
            "X",
        ),
        ("SELECT q.a FROM (SELECT a, a FROM ref_src) q", "A"),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("a reference to a repeated name was accepted");
        assert_eq!(error.code(), "002028", "{sql}: {error}");
        assert!(
            error
                .to_string()
                .contains(&format!("ambiguous column name '{name}'")),
            "{sql}\n  got {error}"
        );
    }

    // Neither wildcard names a column, one copy is not ambiguous, and another
    // source's repeated name does not taint this one's reference.
    for sql in [
        "SELECT * FROM (SELECT a AS x, g AS x FROM ref_src) q",
        "SELECT q.* FROM (SELECT a AS x, g AS x FROM ref_src) q",
        "SELECT q.x FROM (SELECT a AS x FROM ref_src) q",
        "SELECT * FROM (SELECT a AS x, g AS x FROM ref_src) q, (SELECT x FROM ref_other) r",
    ] {
        harness
            .try_exec(sql)
            .await
            .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"));
    }
    // A bare reference that both sources can answer is ambiguous, as live says.
    let error = harness
        .try_exec(
            "SELECT x FROM (SELECT x FROM ref_other) r, (SELECT a AS x, g AS x FROM ref_src) q",
        )
        .await
        .expect_err("an ambiguous cross-source reference was accepted");
    assert_eq!(error.code(), "002028", "{error}");
}

#[tokio::test]
async fn a_reference_to_a_repeated_name_is_ambiguous() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE ambiguous_src (a INTEGER, g VARCHAR)")
        .await;
    harness
        .exec("INSERT INTO ambiguous_src VALUES (1, 'x')")
        .await;

    // A repeated name is legal until something names it: live reports `002028
    // (42601) ambiguous column name`.
    for (sql, name) in [
        ("SELECT 1 AS a, 2 AS a ORDER BY a", "A"),
        ("SELECT 1 AS a, 2 AS a HAVING a > 0", "A"),
        ("SELECT a, a FROM ambiguous_src ORDER BY a", "A"),
        ("SELECT a AS x, g AS x FROM ambiguous_src GROUP BY x", "X"),
        (
            "SELECT g AS x, a AS x FROM ambiguous_src QUALIFY x > 0",
            "X",
        ),
        ("SELECT 1 AS a, 2 AS a ORDER BY a + 1", "A"),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("an ambiguous reference was accepted");
        assert_eq!(error.code(), "002028", "{sql}: {error}");
        assert!(
            error
                .to_string()
                .contains(&format!("ambiguous column name '{name}'")),
            "{sql}\n  got {error}"
        );
    }

    // `ORDER BY ALL` and a positional `ORDER BY` name no column.
    for sql in [
        "SELECT a, a FROM ambiguous_src ORDER BY ALL",
        "SELECT 1 AS a, 2 AS a ORDER BY 1",
        "SELECT 1 AS a, 2 AS a",
    ] {
        harness
            .try_exec(sql)
            .await
            .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"));
    }
}

#[tokio::test]
async fn ctas_and_views_require_named_unique_columns() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE src (a INTEGER, g VARCHAR)")
        .await;
    // A table's or a view's column list is keyed by name, so live wants one name
    // per column: an unaliased expression is `002022 Missing column
    // specification`, a repeated name is `002025 duplicate column name`.
    for (sql, code, message) in [
        (
            "CREATE OR REPLACE TABLE dup AS SELECT 1, 1",
            "002022",
            "Missing column specification",
        ),
        (
            "CREATE OR REPLACE TABLE dup AS SELECT 1",
            "002022",
            "Missing column specification",
        ),
        (
            "CREATE OR REPLACE TABLE dup AS SELECT a + 1 FROM src",
            "002022",
            "Missing column specification",
        ),
        (
            "CREATE OR REPLACE VIEW dup_view AS SELECT a + 1 FROM src",
            "002022",
            "Missing column specification",
        ),
        (
            "CREATE OR REPLACE TABLE dup AS SELECT 1 AS a, 2 AS a",
            "002025",
            "duplicate column name 'A'",
        ),
        (
            "CREATE OR REPLACE TABLE dup AS SELECT a, a FROM src",
            "002025",
            "duplicate column name 'A'",
        ),
        (
            "CREATE OR REPLACE VIEW dup_view (a, a) AS SELECT 1, 2",
            "002025",
            "duplicate column name 'A'",
        ),
        (
            "CREATE OR REPLACE TABLE dup (a, a) AS SELECT 1, 2",
            "002025",
            "duplicate column name 'A'",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("the definition was accepted");
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert!(error.to_string().contains(message), "{sql}\n  got {error}");
    }
    // A named, unique list still creates the object: the declared list supplies
    // the names when the select list does not.
    harness
        .exec("CREATE OR REPLACE TABLE named_ok (p, q) AS SELECT 1, 2")
        .await;
    let result = harness.exec("SELECT * FROM named_ok").await;
    assert_eq!(column_names(&result), vec!["P", "Q"]);

    harness
        .exec("CREATE OR REPLACE VIEW named_ok_view (p, q) AS SELECT 1, 2")
        .await;
    let result = harness.exec("SELECT * FROM named_ok_view").await;
    assert_eq!(column_names(&result), vec!["P", "Q"]);
}

#[tokio::test]
async fn qualify_is_rejected_in_a_row_source_alias() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE OR REPLACE TABLE docs (v VARIANT)")
        .await;
    harness
        .exec("INSERT INTO docs SELECT PARSE_JSON('[1,2]')")
        .await;

    // The alias positions a table function can take, which `flatten_rewrite`
    // consumes before the window pass would see them.
    for sql in [
        "SELECT f.value FROM docs, LATERAL FLATTEN(INPUT => v) AS qualify",
        "SELECT qualify.value FROM docs, TABLE(FLATTEN(INPUT => v)) AS qualify",
        "SELECT * FROM docs, TABLE(FLATTEN(INPUT => v)) AS t2(qualify)",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .expect_err("QUALIFY is reserved in every alias position");
        assert!(error.to_string().contains("QUALIFY"), "{sql}: {error}");
    }

    // The same statements with an ordinary alias still answer.
    let result = harness
        .exec("SELECT f.value FROM docs, LATERAL FLATTEN(INPUT => v) AS f ORDER BY f.value")
        .await;
    assert_eq!(rows(&result), vec![vec!["1"], vec!["2"]]);
    let result = harness
        .exec("SELECT \"qualify\".value FROM docs, LATERAL FLATTEN(INPUT => v) AS \"qualify\"")
        .await;
    assert_eq!(rows(&result).len(), 2);
}

/// Snowflake's own labels are lower-case; a column the user names keeps
/// identifier casing.
///
/// The first rule is why `sql-reference/sql/show-variables` says to post-process a
/// `SHOW` result with `SELECT "value"` — a quoted, lower-case name. Reporting
/// `VALUE` instead breaks every client that addresses the column by name
/// (`DictCursor` keys, pandas labels, `description[i].name`), while positional
/// access hides the difference.
#[tokio::test]
async fn system_labels_are_lower_case_and_user_aliases_are_not() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE label_probe (i INTEGER)").await;
    harness.exec("INSERT INTO label_probe VALUES (1)").await;

    // Every label of every metadata result, not just the first column.
    for sql in [
        "SHOW TABLES",
        "SHOW DATABASES",
        "SHOW SCHEMAS",
        "SHOW STAGES",
        "DESCRIBE TABLE label_probe",
    ] {
        let names = column_names(&harness.exec(sql).await);
        assert!(
            names.iter().all(|name| name == &name.to_lowercase()),
            "{sql}: {names:?} must be Snowflake's lower-case labels"
        );
    }
    assert_eq!(
        column_names(&harness.exec("SHOW DATABASES").await),
        vec![
            "created_on",
            "name",
            "is_default",
            "is_current",
            "origin",
            "owner",
            "comment",
            "options",
            "retention_time",
            "kind",
            "owner_role_type",
            "object_visibility",
            "data_quality_monitoring_settings",
            "resharing_settings",
        ]
    );
    // The documented 13-column set (`sql-reference/sql/desc-table`): this
    // emulator has no policy model or schema evolution, so the last three are
    // empty — but they are part of the output, as they are in Snowflake.
    assert_eq!(
        column_names(&harness.exec("DESCRIBE TABLE label_probe").await),
        vec![
            "name",
            "type",
            "kind",
            "null?",
            "default",
            "primary key",
            "unique key",
            "check",
            "expression",
            "comment",
            "policy name",
            "privacy domain",
            "write default",
        ]
    );
    // The statement-status row and the DML counts are labels too.
    assert_eq!(
        column_names(
            &harness
                .exec("CREATE OR REPLACE TABLE label_status (i INTEGER)")
                .await
        ),
        vec!["status"]
    );
    assert_eq!(
        column_names(&harness.exec("INSERT INTO label_probe VALUES (2)").await),
        vec!["number of rows inserted"]
    );

    // A column the user names is an identifier, so an unquoted alias is
    // upper-cased exactly as Snowflake reports `SELECT 1 AS x` as `X`.
    assert_eq!(
        column_names(&harness.exec("SELECT i AS mixed FROM label_probe").await),
        vec!["MIXED"]
    );
    // An Information Schema column is a real, upper-case column name — the
    // opposite side of the rule, and the reason this change touches only the
    // engine's own labels.
    assert_eq!(
        column_names(
            &harness
                .exec("SELECT table_name FROM information_schema.tables")
                .await
        ),
        vec!["TABLE_NAME"]
    );
}

/// A field a column does not have is SQL NULL in `DESCRIBE TABLE`, not `''`.
///
/// The docs' example prints `NULL` in `default`/`check`/`expression`/`comment`
/// and in the three policy/evolution columns (`sql-reference/sql/desc-table`). A
/// driver distinguishes NULL from the empty string, and `DESC STAGE` — the other
/// metadata result that reports unset fields — prints a *blank* cell, so the two
/// conventions are deliberately different.
#[tokio::test]
async fn describe_reports_absent_fields_as_null_not_an_empty_string() {
    let mut harness = Harness::new().await;
    harness
        .exec(
            "CREATE TABLE desc_nulls (a INT PRIMARY KEY, b VARCHAR(5) DEFAULT 'x' COMMENT 'label')",
        )
        .await;
    let result = harness.exec("DESCRIBE TABLE desc_nulls").await;
    let batch = &result.batches[0];
    let nulls = |name: &str| {
        batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("no {name} column"))
            .null_count()
    };
    // `a` has no default and no comment; neither row has an expression, a check
    // on `a`... both rows share the all-NULL columns.
    assert_eq!(nulls("default"), 1, "only `a` has no default");
    assert_eq!(nulls("comment"), 1, "only `a` has no comment");
    assert_eq!(nulls("expression"), 2);
    for name in ["policy name", "privacy domain", "write default"] {
        assert_eq!(nulls(name), 2, "{name}");
    }
    // Values that are present still come through as text.
    for name in ["name", "type", "kind", "null?", "primary key", "unique key"] {
        assert_eq!(nulls(name), 0, "{name}");
    }
    let rows = rows(&result);
    assert_eq!(rows[1][4], "'x'");
    assert_eq!(rows[1][9], "label");
    assert_eq!(rows[0][3], "N");
}

/// A quoted alias keeps its spelling; an unquoted one is upper-cased.
///
/// Snowflake folds an unquoted identifier (`SELECT 1 AS x` → `X`) and reports a
/// quoted one as written (`SELECT 1 AS "Mixed Case"` → `Mixed Case`). `SELECT *`
/// keeps the table's own display spelling, and `CREATE TABLE … AS` carries the
/// alias into the new table.
#[tokio::test]
async fn quoted_aliases_keep_their_spelling() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE alias_source (loop_col INT, \"QuotedCol\" INT)")
        .await;

    for (sql, expected) in [
        ("SELECT 1 AS mixed", "MIXED"),
        ("SELECT 1 AS \"mixed\"", "mixed"),
        ("SELECT 1 AS \"Mixed Case\"", "Mixed Case"),
        (
            "SELECT 1 AS \"Mixed Case\" UNION ALL SELECT 2",
            "Mixed Case",
        ),
        ("SELECT loop_col FROM alias_source", "LOOP_COL"),
        ("SELECT \"QuotedCol\" FROM alias_source", "QuotedCol"),
        // A wildcard reports the table's own spelling, not the plan's key.
        ("SELECT * FROM alias_source", "LOOP_COL"),
    ] {
        let names = column_names(&harness.exec(sql).await);
        assert_eq!(names[0], expected, "{sql}");
    }
    assert_eq!(
        column_names(&harness.exec("SELECT * FROM alias_source").await),
        vec!["LOOP_COL", "QuotedCol"]
    );

    // The spelling survives into a created table.
    harness
        .exec("CREATE TABLE alias_ctas AS SELECT 1 AS \"Mixed Case\", 2 AS upper_me")
        .await;
    let described = harness.exec("DESCRIBE TABLE alias_ctas").await;
    assert_eq!(
        rows(&described)
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        vec!["Mixed Case", "UPPER_ME"]
    );
    assert_eq!(
        column_names(&harness.exec("SELECT * FROM alias_ctas").await),
        vec!["Mixed Case", "UPPER_ME"]
    );
}

/// `SHOW … LIKE` filters the command's identifying name column, and a filter this
/// emulator does not implement is an error rather than a silent "everything".
#[tokio::test]
async fn show_like_filters_by_name() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE show_filter_a (i INT, other INT)")
        .await;
    harness.exec("CREATE TABLE show_filter_b (j INT)").await;
    harness.exec("CREATE SCHEMA show_filter_schema").await;

    let names = |result: &snowflake_emulator::model::result::QueryResult, index: usize| {
        rows(result)
            .into_iter()
            .map(|row| row[index].clone())
            .collect::<Vec<_>>()
    };

    // Case-insensitive, `%`/`_` wildcards, matched against `SHOW TABLES.name`.
    assert_eq!(
        names(&harness.exec("SHOW TABLES LIKE 'SHOW_FILTER_A'").await, 1),
        vec!["SHOW_FILTER_A"]
    );
    assert_eq!(
        names(&harness.exec("SHOW TABLES LIKE 'show_filter%'").await, 1),
        vec!["SHOW_FILTER_A", "SHOW_FILTER_B"]
    );
    assert!(names(&harness.exec("SHOW TABLES LIKE 'nope%'").await, 1).is_empty());
    assert!(
        names(&harness.exec("SHOW TABLES LIKE 'SHOW_FILTER_'").await, 1).is_empty(),
        "_ matches exactly one character"
    );
    assert_eq!(
        names(&harness.exec("SHOW SCHEMAS LIKE 'SHOW_FILTER%'").await, 1),
        vec!["SHOW_FILTER_SCHEMA"]
    );
    // `SHOW COLUMNS` filters `column_name`; the table comes from `IN TABLE`.
    assert_eq!(
        names(
            &harness
                .exec("SHOW COLUMNS LIKE 'oth%' IN TABLE show_filter_a")
                .await,
            2
        ),
        vec!["OTHER"]
    );
    assert!(
        names(
            &harness
                .exec("SHOW COLUMNS LIKE 'nope%' IN TABLE show_filter_a")
                .await,
            2
        )
        .is_empty()
    );
    // `SHOW STAGES` has no AST node, so its filter is read from the statement text.
    harness.exec("CREATE STAGE show_filter_stage").await;
    harness.exec("CREATE STAGE other_stage_name").await;
    assert_eq!(
        names(&harness.exec("SHOW STAGES LIKE 'SHOW_FILTER%'").await, 1),
        vec!["SHOW_FILTER_STAGE"]
    );
    assert_eq!(
        names(
            &harness.exec("/* app */ SHOW STAGES LIKE 'other%'").await,
            1
        ),
        vec!["OTHER_STAGE_NAME"]
    );

    // `STARTS WITH` is a case-sensitive prefix (`show-tables`, parameters), so
    // the upper-case prefix matches and the lower-case one does not.
    assert_eq!(
        names(&harness.exec("SHOW TABLES STARTS WITH 'SHOW'").await, 1),
        vec!["SHOW_FILTER_A", "SHOW_FILTER_B"]
    );
    assert!(
        names(&harness.exec("SHOW TABLES STARTS WITH 'show'").await, 1).is_empty(),
        "STARTS WITH is case sensitive"
    );

    // A filter that would be dropped must not return everything instead.
    for (sql, expected) in [(
        "SHOW TABLES WHERE name = 'SHOW_FILTER_A'",
        "Unsupported feature: SHOW TABLES WHERE name = 'SHOW_FILTER_A' is not implemented",
    )] {
        let text = harness
            .try_exec(sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("{sql} should be rejected"))
            .to_string();
        assert_eq!(text, expected, "{sql}");
    }
}

/// A view's own output columns keep their Snowflake-visible spelling.
///
/// The view is expanded into a derived table, whose planned fields carry the
/// storage (lower-cased) form, so the spelling is restored from the view's record:
/// an alias is reported as written (`"out col"` → `out col`, `out_col` →
/// `OUT_COL`), an unaliased column keeps its source's spelling (`QuotedCol`), and a
/// declared column list (`CREATE VIEW v (a, b)`) renames the body's columns.
#[tokio::test]
async fn view_output_columns_keep_their_spelling() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE view_src (loop_col INT, \"QuotedCol\" INT)")
        .await;
    for definition in [
        "CREATE VIEW v_quoted AS SELECT 1 AS \"Mixed Case\"",
        "CREATE VIEW v_alias AS SELECT loop_col AS \"out col\" FROM view_src",
        "CREATE VIEW v_plain AS SELECT loop_col AS out_col FROM view_src",
        "CREATE VIEW v_source AS SELECT \"QuotedCol\" FROM view_src",
        "CREATE VIEW v_star AS SELECT * FROM view_src",
        "CREATE VIEW v_list (a, b) AS SELECT loop_col, loop_col + 1 FROM view_src",
        "CREATE VIEW v_quoted_list (\"explicit q\") AS SELECT 1",
    ] {
        harness.exec(definition).await;
    }
    for (sql, expected) in [
        ("SELECT * FROM v_quoted", vec!["Mixed Case"]),
        ("SELECT * FROM v_alias", vec!["out col"]),
        ("SELECT * FROM v_plain", vec!["OUT_COL"]),
        ("SELECT * FROM v_source", vec!["QuotedCol"]),
        ("SELECT * FROM v_star", vec!["LOOP_COL", "QuotedCol"]),
        ("SELECT * FROM v_list", vec!["A", "B"]),
        ("SELECT * FROM v_quoted_list", vec!["explicit q"]),
        // The spelled name is also the one that resolves.
        ("SELECT \"out col\" FROM v_alias", vec!["out col"]),
    ] {
        assert_eq!(column_names(&harness.exec(sql).await), expected, "{sql}");
    }
}

/// Statement text is arbitrary UTF-8, so the pre-parse scanners must not slice it
/// at a fixed byte index: `show_parameters::pattern` at byte 15 ("SHOW PARAMETERS")
/// and `variables::strip_keyword` at byte 4 ("SHOW"). A multibyte character that
/// straddled either offset panicked the request instead of answering.
#[tokio::test]
async fn a_multibyte_character_at_a_scanner_offset_does_not_panic() {
    let mut harness = Harness::new().await;

    // Byte 15 falls inside the fourth 'é': the SHOW PARAMETERS probe runs on
    // every statement, so a plain SELECT must not reach it.
    let result = harness.exec("SELECT 'ééééé' AS s").await;
    assert_eq!(rows(&result), vec![vec!["ééééé".to_string()]]);

    // Byte 4 falls inside the 'é' of `SHOé`: the SHOW STAGES / SHOW VARIABLES
    // scanners run on every statement too.
    let error = harness.try_exec("SHOé").await.expect_err("not a statement");
    assert!(
        error.to_string().to_lowercase().contains("statement")
            || error.to_string().contains("001003"),
        "{error}"
    );

    // A character that ends exactly on the boundary does not panic. What the
    // parser then makes of `SHOWé TABLES` is a separate defect (it answers a
    // database list instead of rejecting the statement); this test only pins the
    // panic, so the call's result is deliberately not asserted here.
    let _ = harness.try_exec("SHOWé TABLES").await;

    // A zero-width no-break space (BOM) in front of a keyword is not a keyword.
    assert!(harness.try_exec("\u{feff}SHOW PARAMETERS").await.is_err());

    // The keyword itself still works, and a unicode LIKE pattern filters nothing
    // instead of panicking or widening.
    let result = harness.exec("SHOW PARAMETERS").await;
    assert!(rows(&result).len() > 3);
    let result = harness.exec("SHOW PARAMETERS LIKE 'é%'").await;
    assert!(rows(&result).is_empty());
    let result = harness.exec("SHOW VARIABLES LIKE 'é%'").await;
    assert!(rows(&result).is_empty());
}

/// `SHOW … IN` must list the namespace it names. Answering the session schema's
/// rows with a success status is a failure a client cannot tell from the right
/// right answer; a *missing* namespace is an error, while an existing empty one
/// is the full header with zero rows.
#[tokio::test]
async fn show_in_resolves_the_named_scope() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE public_t (a INT)").await;
    harness.exec("CREATE SCHEMA other").await;
    harness.exec("CREATE TABLE other.other_t (a INT)").await;
    harness.exec("CREATE SCHEMA empty_s").await;

    let names = |result: &snowflake_emulator::model::result::QueryResult, index: usize| {
        rows(result)
            .into_iter()
            .map(|row| row[index].clone())
            .collect::<Vec<_>>()
    };

    // `IN SCHEMA` names that schema, not the session's.
    let scoped = harness.exec("SHOW TABLES IN SCHEMA other").await;
    assert_eq!(names(&scoped, 1), vec!["OTHER_T"]);
    assert_eq!(
        names(&scoped, 3),
        vec!["OTHER"],
        "schema_name reports the scope"
    );
    assert_eq!(
        names(&scoped, 2),
        vec!["EMULATOR_DB"],
        "database_name reports the database"
    );

    // A bare name is the documented shorthand for TABLES (`show-tables`).
    assert_eq!(
        names(&harness.exec("SHOW TABLES IN other").await, 1),
        vec!["OTHER_T"]
    );

    // An existing empty schema answers the full header with no rows, which is how
    // a caller distinguishes it from the error below.
    let empty = harness.exec("SHOW TABLES IN SCHEMA empty_s").await;
    assert!(rows(&empty).is_empty());
    assert_eq!(
        column_names(&empty),
        column_names(&harness.exec("SHOW TABLES").await)
    );

    // A namespace that does not exist is an error, not "nothing there", and the
    // codes are live's: a listing answers the payload-free `002043 (02000)`,
    // `SHOW COLUMNS` names the namespace kind it could not resolve (`002003`).
    for (sql, code, state, fragment) in [
        (
            "SHOW TABLES IN SCHEMA EMULATOR_DB.nosuch",
            "002043",
            "02000",
            "Object does not exist, or operation cannot be performed.",
        ),
        (
            "SHOW TABLES IN DATABASE nosuch",
            "002043",
            "02000",
            "Object does not exist, or operation cannot be performed.",
        ),
        (
            "SHOW SCHEMAS IN DATABASE nosuch",
            "002043",
            "02000",
            "Object does not exist, or operation cannot be performed.",
        ),
        (
            "SHOW VIEWS IN SCHEMA EMULATOR_DB.nosuch",
            "002043",
            "02000",
            "Object does not exist, or operation cannot be performed.",
        ),
        (
            "SHOW COLUMNS IN SCHEMA EMULATOR_DB.nosuch",
            "002003",
            "02000",
            "Schema 'EMULATOR_DB.NOSUCH' does not exist or not authorized.",
        ),
        (
            "SHOW COLUMNS IN DATABASE nosuch",
            "002003",
            "02000",
            "Database 'NOSUCH' does not exist or not authorized.",
        ),
        (
            "USE DATABASE nosuch",
            "002043",
            "02000",
            "Object does not exist, or operation cannot be performed.",
        ),
        (
            "USE SCHEMA nosuch",
            "002043",
            "02000",
            "Object does not exist, or operation cannot be performed.",
        ),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("{sql} should be rejected"));
        assert_eq!(error.code(), code, "{sql}: {error}");
        assert_eq!(error.sql_state(), state, "{sql}: {error}");
        assert!(error.to_string().contains(fragment), "{sql}: {error}");
    }

    // `SHOW SCHEMAS` defaults to the database, and `IN DATABASE` spans its schemas.
    let schemas = harness.exec("SHOW SCHEMAS IN DATABASE EMULATOR_DB").await;
    let listed = rows_of(&schemas, 1);
    for schema in ["PUBLIC", "OTHER", "EMPTY_S"] {
        assert!(
            listed.iter().any(|name| name == schema),
            "{schema}: {listed:?}"
        );
    }
}

/// `LIMIT n [ FROM '<cursor>' ]` pages the lexicographically ordered rows; the
/// cursor compares against the object name and is case sensitive.
#[tokio::test]
async fn show_limit_and_from_page_lexicographically() {
    let mut harness = Harness::new().await;
    for name in ["page_a", "page_b", "page_c"] {
        harness.exec(&format!("CREATE TABLE {name} (i INT)")).await;
    }
    let names = |result: &snowflake_emulator::model::result::QueryResult| {
        rows(result)
            .into_iter()
            .map(|row| row[1].clone())
            .collect::<Vec<_>>()
    };

    assert_eq!(
        names(&harness.exec("SHOW TABLES LIKE 'PAGE_%' LIMIT 2").await),
        vec!["PAGE_A", "PAGE_B"]
    );
    assert_eq!(
        names(
            &harness
                .exec("SHOW TABLES LIKE 'PAGE_%' LIMIT 5 FROM 'PAGE_A'")
                .await
        ),
        vec!["PAGE_B", "PAGE_C"]
    );
    // `STARTS WITH 'PAGE_A' … FROM 'PAGE_B'` cannot match anything: the prefix
    // ends before the cursor does.
    assert!(
        names(
            &harness
                .exec("SHOW TABLES STARTS WITH 'PAGE_A' LIMIT 5 FROM 'PAGE_B'")
                .await
        )
        .is_empty()
    );
    assert_eq!(
        rows_of(&harness.exec("SHOW DATABASES LIMIT 1").await, 1).len(),
        1
    );
    // A LIMIT that is not a literal integer is an error, not a dropped clause.
    assert!(harness.try_exec("SHOW TABLES LIMIT -1").await.is_err());
}

/// A flag the emulator cannot honour is rejected by name. Answering the full
/// shape for `SHOW TERSE` is the silent divergence this replaces.
#[tokio::test]
async fn show_output_flags_are_rejected_by_name() {
    let mut harness = Harness::new().await;
    for sql in [
        "SHOW EXTENDED TABLES",
        "SHOW FULL TABLES",
        "SHOW FULL COLUMNS",
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("{sql} should be rejected"))
            .to_string();
        assert!(
            error.contains("not implemented") || error.contains("not supported"),
            "{sql}: {error}"
        );
    }
    // The listed-object statements have a `TERSE` shape, so they answer the
    // documented subset instead of being rejected.
    for sql in [
        "SHOW TERSE TABLES",
        "SHOW TERSE VIEWS",
        "SHOW TERSE OBJECTS",
        "SHOW TERSE SCHEMAS",
        "SHOW TERSE DATABASES",
    ] {
        assert_eq!(
            column_names(&harness.exec(sql).await),
            vec!["created_on", "name", "kind", "database_name", "schema_name"],
            "{sql}"
        );
    }
    // `HISTORY` adds nothing (no dropped object is retained) and is accepted.
    assert!(harness.try_exec("SHOW TABLES HISTORY").await.is_ok());
    // `SHOW DATABASES` accepts `IN ACCOUNT` and refuses every other scope: a live
    // account answers `Cannot show objects of type DATABASE in DATABASE` (2041).
    assert!(harness.try_exec("SHOW DATABASES IN ACCOUNT").await.is_ok());
    assert!(
        harness
            .try_exec("SHOW DATABASES IN DATABASE EMULATOR_DB")
            .await
            .is_err()
    );
}

/// A resolved scope still hides another session's temporary tables.
#[tokio::test]
async fn show_in_schema_hides_another_sessions_temporary_table() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE visible_t (a INT)").await;

    let engine = harness.engine();
    let mut other = harness.second_session();
    exec_on(&engine, &mut other, "CREATE TEMP TABLE hidden_t (a INT)").await;

    let listed = rows(&harness.exec("SHOW TABLES IN SCHEMA PUBLIC").await)
        .into_iter()
        .map(|row| row[1].clone())
        .collect::<Vec<_>>();
    assert!(listed.iter().any(|name| name == "VISIBLE_T"), "{listed:?}");
    assert!(
        !listed.iter().any(|name| name == "HIDDEN_T"),
        "another session's temporary table leaked into the listing: {listed:?}"
    );
}

/// `SHOW COLUMNS` describes a view. A view has no catalog column records, so its
/// columns come from planning the view, as `DESCRIBE` does; answering "Object …
/// does not exist" for an object `SHOW VIEWS` lists is the failure to avoid.
#[tokio::test]
async fn show_columns_describes_a_view() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE v_src (a INT, b INT)").await;
    harness
        .exec("CREATE VIEW v_show AS SELECT a AS id, CAST(b AS VARCHAR(7)) AS label, 'x' AS \"Mixed\" FROM v_src")
        .await;

    let columns = |result: &snowflake_emulator::model::result::QueryResult| {
        rows(result)
            .into_iter()
            .map(|row| (row[2].clone(), row[3].clone()))
            .collect::<Vec<_>>()
    };

    let described = harness.exec("SHOW COLUMNS IN VIEW v_show").await;
    assert_eq!(
        columns(&described),
        vec![
            ("ID".to_string(), "NUMBER(38,0)".to_string()),
            ("LABEL".to_string(), "VARCHAR(7)".to_string()),
            ("Mixed".to_string(), "VARCHAR(1)".to_string()),
        ],
        "the view's own output columns, spelling and types"
    );
    // The row's identity is the view, and the table_name column says so.
    assert_eq!(rows(&described)[0][0], "V_SHOW");
    assert_eq!(rows(&described)[0][1], "PUBLIC");

    // `LIKE` filters the column name, exactly as for a table.
    assert_eq!(
        columns(
            &harness
                .exec("SHOW COLUMNS LIKE 'LAB%' IN VIEW v_show")
                .await
        ),
        vec![("LABEL".to_string(), "VARCHAR(7)".to_string())]
    );

    // A view that does not exist is still an object error, not an empty answer.
    let error = harness
        .try_exec("SHOW COLUMNS IN VIEW nosuch")
        .await
        .expect_err("missing view")
        .to_string();
    assert!(error.contains("does not exist"), "{error}");
}

/// `SHOW VIEWS` is the first statement of the family to list view definitions:
/// the shape is a live account's twelve columns — no `kind`, which sits where
/// `SHOW TABLES` puts it and is not part of this shape — the scope and filters are
/// the ones `SHOW TABLES` uses, and `text` is the definition as issued.
#[tokio::test]
async fn show_views_lists_definitions() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE views_src (a INT)").await;
    harness
        .exec("CREATE VIEW view_one AS SELECT a AS id FROM views_src")
        .await;
    harness
        .exec("CREATE SECURE VIEW \"ViewTwo\" AS SELECT a FROM views_src")
        .await;

    let result = harness.exec("SHOW VIEWS").await;
    assert_eq!(
        column_names(&result),
        vec![
            "created_on",
            "name",
            "reserved",
            "database_name",
            "schema_name",
            "owner",
            "comment",
            "text",
            "is_secure",
            "is_materialized",
            "owner_role_type",
            "change_tracking",
        ]
    );
    let names = rows(&result)
        .into_iter()
        .map(|row| row[1].clone())
        .collect::<Vec<_>>();
    // Rows are ordered by name. An unquoted name is upper-cased and a quoted one
    // keeps its spelling, so a view created as `"ViewTwo"` is reported that way
    // (`sql-reference/identifiers-syntax`).
    assert_eq!(names, vec!["VIEW_ONE", "ViewTwo"]);

    let two = rows(&result)
        .into_iter()
        .find(|row| row[1] == "ViewTwo")
        .expect("ViewTwo");
    assert_eq!(
        two[8], "true",
        "a SECURE view reports is_secure = true, as a live account spells it"
    );
    assert_eq!(two[9], "false", "is_materialized");
    assert_eq!(
        two[7], "CREATE SECURE VIEW \"ViewTwo\" AS SELECT a FROM views_src",
        "text is the statement as issued"
    );

    // The scope and the filters are the ones SHOW TABLES already had.
    assert_eq!(
        rows(&harness.exec("SHOW VIEWS LIKE 'view_o%'").await).len(),
        1
    );
    assert_eq!(
        rows(
            &harness
                .exec("SHOW VIEWS IN SCHEMA PUBLIC STARTS WITH 'VIEW_O'")
                .await
        )
        .len(),
        1
    );
    assert!(
        rows(&harness.exec("SHOW VIEWS STARTS WITH 'view_o'").await).is_empty(),
        "STARTS WITH is case sensitive"
    );
    assert_eq!(rows(&harness.exec("SHOW VIEWS LIMIT 1").await).len(), 1);
    // `TERSE` reports the five-column subset, with `kind` = `VIEW` — the column
    // this shape otherwise does not have.
    let terse = harness.exec("SHOW TERSE VIEWS").await;
    assert_eq!(
        column_names(&terse),
        vec!["created_on", "name", "kind", "database_name", "schema_name"]
    );
    let terse_two = rows(&terse)
        .into_iter()
        .find(|row| row[1] == "ViewTwo")
        .expect("ViewTwo in the TERSE shape");
    assert_eq!(terse_two[2], "VIEW");
}

/// The review of the SHOW metadata delta (`fedcaa9`) found these five: a quoted
/// view name split by the statement the column path builds, a comment hiding the
/// pagination cursor from the guard, a planner message leaking out of an invalid
/// view, `created_on` without a timezone, and the statements being undocumented.
#[tokio::test]
async fn show_metadata_survives_quoted_names_and_comments() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE base_t (a INT)").await;

    // 1. A view name that needs quoting reaches the parser as one identifier.
    harness.exec("CREATE VIEW \"a b\" AS SELECT 1 AS x").await;
    let described = harness.exec("SHOW COLUMNS IN VIEW \"a b\"").await;
    assert_eq!(column_names(&described)[2], "column_name");
    assert_eq!(rows(&described)[0][2], "X");
    // The view's stored name, as `SHOW VIEWS` reports it: an unquoted identifier
    // is stored upper-cased and a quoted one as written, so `"a b"` stays `a b`.
    assert_eq!(rows(&described)[0][0], "a b");

    // 2. A comment in front of the statement keeps the LIMIT cursor.
    for name in ["page_a", "page_b", "page_c"] {
        harness.exec(&format!("CREATE TABLE {name} (i INT)")).await;
    }
    let names = |result: &snowflake_emulator::model::result::QueryResult| {
        rows(result)
            .into_iter()
            .map(|row| row[1].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        names(
            &harness
                .exec("/* app */ SHOW TABLES STARTS WITH 'PAGE_' LIMIT 5 FROM 'PAGE_B'")
                .await
        ),
        vec!["PAGE_C"],
        "the cursor must survive a leading comment"
    );

    // 3. A view whose body no longer resolves is invalid, not a planner error.
    harness
        .exec("CREATE VIEW broken_v AS SELECT a FROM base_t")
        .await;
    harness.exec("DROP TABLE base_t").await;
    let error = harness
        .try_exec("SHOW COLUMNS IN VIEW broken_v")
        .await
        .expect_err("invalid view")
        .to_string();
    assert!(error.contains("is invalid"), "{error}");
    assert!(!error.contains("Error during planning"), "{error}");

    // 4. `created_on` carries the session timezone offset, like every SHOW timestamp.
    let views = harness.exec("SHOW VIEWS LIKE 'broken%'").await;
    let created_on = &rows(&views)[0][0];
    assert!(
        created_on.len() > 5 && (created_on.ends_with(" -0800") || created_on.ends_with(" -0700")),
        "created_on should end with the session offset: {created_on}"
    );
}

/// `INFORMATION_SCHEMA.STAGES` and `DESCRIBE TABLE <view>` complete the metadata
/// family: the stage view reads the same sidecars `SHOW STAGES` reads, and a view
/// is describable through its planned body.
#[tokio::test]
async fn information_schema_stages_and_describe_view() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE d_src (a INT, b INT)").await;
    harness
        .exec("CREATE STAGE stage_one COMMENT = 'first'")
        .await;
    harness.exec("CREATE SCHEMA other_s").await;
    harness.exec("CREATE STAGE other_s.stage_two").await;

    let stages = harness
        .exec("SELECT stage_name, stage_schema, stage_type, comment FROM information_schema.stages ORDER BY stage_name")
        .await;
    assert_eq!(
        rows(&stages),
        vec![
            vec![
                "STAGE_ONE".to_string(),
                "PUBLIC".to_string(),
                "Internal Named".to_string(),
                "first".to_string()
            ],
            vec![
                "STAGE_TWO".to_string(),
                "OTHER_S".to_string(),
                "Internal Named".to_string(),
                String::new()
            ],
        ]
    );
    // The same rows `SHOW STAGES` reports for the session schema.
    assert_eq!(
        rows(&harness.exec("SHOW STAGES").await)
            .into_iter()
            .map(|row| row[1].clone())
            .collect::<Vec<_>>(),
        vec!["STAGE_ONE"]
    );

    // A view is describable: the documented 13 columns, kind COLUMN.
    harness
        .exec("CREATE VIEW d_view (first, second) AS SELECT a, b FROM d_src")
        .await;
    let described = harness.exec("DESCRIBE TABLE d_view").await;
    assert_eq!(
        column_names(&described),
        vec![
            "name",
            "type",
            "kind",
            "null?",
            "default",
            "primary key",
            "unique key",
            "check",
            "expression",
            "comment",
            "policy name",
            "privacy domain",
            "write default",
        ]
    );
    let rows = rows(&described);
    assert_eq!(
        rows.iter().map(|row| row[0].clone()).collect::<Vec<_>>(),
        vec!["FIRST", "SECOND"]
    );
    assert_eq!(rows[0][1], "NUMBER(38,0)");
    assert_eq!(rows[0][2], "COLUMN");
    // An invalid view is still reported as invalid, not as a planner message.
    harness.exec("DROP TABLE d_src").await;
    let error = harness
        .try_exec("DESCRIBE TABLE d_view")
        .await
        .expect_err("invalid view")
        .to_string();
    assert!(error.contains("is invalid"), "{error}");
}

/// The metadata family now agrees on view columns: `INFORMATION_SCHEMA.COLUMNS`
/// covers views (it documents "tables and views"), `DESCRIBE VIEW` works like
/// `DESCRIBE TABLE`, and both report the declared column list's spelling.
#[tokio::test]
async fn information_schema_columns_and_describe_view() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE m_src (a INT, b INT)").await;
    harness
        .exec("CREATE VIEW m_view (first, second) AS SELECT a, CAST(b AS VARCHAR(7)) FROM m_src")
        .await;

    // INFORMATION_SCHEMA.COLUMNS: the view's columns, with types from the sidecar.
    let columns = harness
        .exec(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 'M_VIEW' ORDER BY ordinal_position",
        )
        .await;
    assert_eq!(
        rows(&columns),
        vec![
            vec!["FIRST".to_string(), "NUMBER(38,0)".to_string()],
            vec!["SECOND".to_string(), "VARCHAR(7)".to_string()],
        ]
    );

    // `DESCRIBE VIEW` is the documented spelling and describes the same object.
    let described = harness.exec("DESCRIBE VIEW m_view").await;
    assert_eq!(
        rows(&described)
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        vec!["FIRST", "SECOND"]
    );
    // A quoted view name reaches the same path.
    harness
        .exec("CREATE VIEW \"m w\" AS SELECT a FROM m_src")
        .await;
    assert_eq!(
        rows(&harness.exec("DESCRIBE VIEW \"m w\"").await)[0][0],
        "A"
    );
    // And a table is still described by the table path.
    assert_eq!(rows(&harness.exec("DESCRIBE VIEW m_src").await)[0][0], "A");
}

/// `SHOW OBJECTS` lists tables and views — the views `SHOW VIEWS` reports and the
/// tables `SHOW TABLES` reports — in the documented sixteen columns, and
/// deduplicates by name when no `IN` clause pins the scope.
#[tokio::test]
async fn show_objects_lists_tables_and_views() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE obj_table (a INT)").await;
    harness
        .exec("CREATE VIEW obj_view AS SELECT a FROM obj_table")
        .await;
    harness.exec("CREATE SCHEMA obj_other").await;
    harness
        .exec("CREATE TABLE obj_other.same_name (a INT)")
        .await;
    harness.exec("CREATE TABLE same_name (a INT)").await;

    let objects = harness.exec("SHOW OBJECTS").await;
    assert_eq!(
        column_names(&objects),
        vec![
            "created_on",
            "name",
            "database_name",
            "schema_name",
            "kind",
            "comment",
            "cluster_by",
            "rows",
            "bytes",
            "owner",
            "retention_time",
            "owner_role_type",
            "is_hybrid",
            "is_dynamic",
            "is_iceberg",
            "is_interactive",
        ]
    );
    let object_rows = rows(&objects);
    let kind_of = |name: &str| {
        object_rows
            .iter()
            .find(|row| row[1] == name)
            .map(|row| row[4].clone())
            .unwrap_or_default()
    };
    assert_eq!(kind_of("OBJ_TABLE"), "TABLE");
    assert_eq!(kind_of("OBJ_VIEW"), "VIEW");
    // With no `IN` clause the session schema is the scope, so the PUBLIC
    // `same_name` appears once and `obj_other`'s copy does not.
    let same: Vec<&Vec<String>> = object_rows
        .iter()
        .filter(|row| row[1] == "SAME_NAME")
        .collect();
    assert_eq!(same.len(), 1, "{same:?}");
    assert_eq!(same[0][3], "PUBLIC");
    // `created_on` is a TIMESTAMP_LTZ, and `owner`/`owner_role_type` are constant.
    let table = object_rows
        .iter()
        .find(|row| row[1] == "OBJ_TABLE")
        .expect("OBJ_TABLE");
    assert!(
        table[0].ends_with(" -0800") || table[0].ends_with(" -0700"),
        "{table:?}"
    );
    assert_eq!(table[9], "EMULATOR_USER");
    assert_eq!(table[11], "ROLE");

    // `IN ACCOUNT` widens the scope, and then both same-named tables appear -
    // the documented dedup applies only without an `IN` clause.
    let account = harness.exec("SHOW OBJECTS IN ACCOUNT").await;
    let same_named = rows(&account)
        .into_iter()
        .filter(|row| row[1] == "SAME_NAME")
        .map(|row| row[3].clone())
        .collect::<Vec<_>>();
    assert_eq!(same_named.len(), 2, "{same_named:?}");
    // Filters share SHOW TABLES' clauses.
    assert_eq!(
        rows_of(&harness.exec("SHOW OBJECTS LIKE 'obj_%'").await, 1).len(),
        2
    );
    assert_eq!(
        rows_of(&harness.exec("SHOW OBJECTS LIMIT 1").await, 1).len(),
        1
    );
}

/// `SHOW WAREHOUSES` answers from the static warehouse model in the documented
/// columns; `LIKE` filters the one row.
#[tokio::test]
async fn show_warehouses_reports_the_configured_warehouse() {
    let mut harness = Harness::new().await;
    let result = harness.exec("SHOW WAREHOUSES").await;
    assert_eq!(
        column_names(&result),
        vec![
            "name",
            "state",
            "type",
            "size",
            "min_cluster_count",
            "max_cluster_count",
            "started_clusters",
            "running",
            "queued",
            "is_default",
            "is_current",
            "auto_suspend",
            "auto_resume",
            "available",
            "provisioning",
            "quiescing",
            "other",
            "created_on",
            "resumed_on",
            "updated_on",
            "owner",
            "comment",
            "enable_query_acceleration",
            "query_acceleration_max_scale_factor",
            "resource_monitor",
            "actives",
            "pendings",
            "failed",
            "suspended",
            "uuid",
            "scaling_policy",
            "owner_role_type",
            "resource_constraint",
            "generation",
        ]
    );
    let warehouse = rows(&result);
    assert_eq!(warehouse.len(), 1);
    assert_eq!(warehouse[0][0], "EMULATOR_WH");
    assert_eq!(warehouse[0][1], "STARTED");
    assert_eq!(warehouse[0][10], "Y", "is_current");
    assert_eq!(warehouse[0][20], "EMULATOR_USER", "owner");
    // `LIKE` filters the name; a pattern that cannot match yields no rows.
    assert_eq!(
        rows(&harness.exec("SHOW WAREHOUSES LIKE 'EMULATOR%'").await).len(),
        1
    );
    assert!(rows(&harness.exec("SHOW WAREHOUSES LIKE 'nope%'").await).is_empty());

    // Only `LIKE` is documented: a clause the statement does not have is named,
    // not accepted with the clause dropped.
    for (sql, clause) in [
        (
            "SHOW WAREHOUSES WITH PRIVILEGES MONITOR",
            "WITH PRIVILEGES MONITOR",
        ),
        ("SHOW WAREHOUSES IN ACCOUNT", "IN ACCOUNT"),
    ] {
        let error = harness
            .try_exec(sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("{sql} should be rejected"))
            .to_string();
        assert!(
            error.contains(clause) && error.contains("not documented"),
            "{sql}: {error}"
        );
    }
}

/// A quoted object name is reported the same way by every surface.
///
/// `SHOW TABLES` reports the spelling the object was created with, while
/// `INFORMATION_SCHEMA` re-upper-cased the folded storage key: a table created as
/// `"MixedCase"` was `MixedCase` in one and `MIXEDCASE` in the other, and a client
/// that looked it up by the name it had just created found no row. Snowflake
/// reports the created spelling in both (`sql-reference/identifiers-syntax`).
#[tokio::test]
async fn information_schema_reports_the_same_spelling_as_show() {
    let mut harness = Harness::new().await;
    let cases: [(&str, &str, &str); 3] = [
        (
            "CREATE TABLE \"MixedCase\" (\"MiXeD\" INTEGER)",
            "MixedCase",
            "MiXeD",
        ),
        ("CREATE TABLE plain_name (col INTEGER)", "PLAIN_NAME", "COL"),
        (
            "CREATE TABLE \"with space\" (col INTEGER)",
            "with space",
            "COL",
        ),
    ];
    for (sql, table, column) in cases {
        harness.exec(sql).await;
        assert_eq!(
            shown_table(&mut harness, table).await,
            table,
            "SHOW TABLES: {sql}"
        );
        // Equality, not a fold: this is the lookup a client does with the name it
        // just created.
        assert_eq!(
            rows(
                &harness
                    .exec(&format!(
                        "SELECT table_name FROM information_schema.tables \
                         WHERE table_name = '{table}'"
                    ))
                    .await
            ),
            vec![vec![table.to_string()]],
            "INFORMATION_SCHEMA.TABLES: {sql}"
        );
        assert_eq!(
            rows(
                &harness
                    .exec(&format!(
                        "SELECT DISTINCT table_name, column_name \
                         FROM information_schema.columns WHERE table_name = '{table}'"
                    ))
                    .await
            ),
            vec![vec![table.to_string(), column.to_string()]],
            "INFORMATION_SCHEMA.COLUMNS: {sql}"
        );
    }

    // A view is reported the same way by the three surfaces that list it.
    harness
        .exec("CREATE VIEW \"MixedView\" AS SELECT 1 AS i")
        .await;
    let shown = harness.exec("SHOW VIEWS").await;
    let names = column_names(&shown);
    let index = names
        .iter()
        .position(|name| name == "name")
        .expect("SHOW VIEWS has a name column");
    assert!(
        rows(&shown)
            .into_iter()
            .any(|row| row[index] == "MixedView"),
        "SHOW VIEWS must report the created spelling"
    );
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT table_name FROM information_schema.views \
                     WHERE table_name = 'MixedView'"
                )
                .await
        ),
        vec![vec!["MixedView".to_string()]],
        "INFORMATION_SCHEMA.VIEWS must agree with SHOW VIEWS"
    );
}

/// The reported name follows the object: a rename, a `LIKE` copy or a `CLONE`
/// reports the name *that* object has, never the source's.
///
/// `display_name` lives in `TableProperties`, which a `LIKE`/`CLONE` copies
/// wholesale, so the copy path has to overwrite it — otherwise a copy of
/// `renamed` would be listed as `RENAMED`.
#[tokio::test]
async fn a_copied_table_reports_its_own_name() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE orig (a INTEGER)").await;
    harness.exec("ALTER TABLE orig RENAME TO renamed").await;
    harness.exec("CREATE TABLE liked LIKE renamed").await;
    harness.exec("CREATE TABLE cloned CLONE renamed").await;
    harness
        .exec("ALTER TABLE cloned RENAME TO \"Mixed Copy\"")
        .await;

    // `cloned` was renamed, so it answers to `Mixed Copy` only.
    for expected in ["RENAMED", "LIKED", "Mixed Copy"] {
        assert_eq!(
            shown_table(&mut harness, expected).await,
            expected,
            "SHOW TABLES must report the object's own name"
        );
        assert_eq!(
            rows(
                &harness
                    .exec(&format!(
                        "SELECT table_name FROM information_schema.tables \
                         WHERE table_name = '{expected}'"
                    ))
                    .await
            ),
            vec![vec![expected.to_string()]],
            "INFORMATION_SCHEMA.TABLES must agree"
        );
    }
}

/// The `name` `SHOW TABLES` reports for the table that `expected` names.
async fn shown_table(harness: &mut Harness, expected: &str) -> String {
    let result = harness.exec("SHOW TABLES").await;
    let names = column_names(&result);
    let index = names
        .iter()
        .position(|name| name == "name")
        .expect("SHOW TABLES has a name column");
    rows(&result)
        .into_iter()
        .map(|row| row[index].clone())
        .find(|name| name.eq_ignore_ascii_case(expected) || name == expected)
        .unwrap_or_else(|| panic!("no table reported as {expected}"))
}

/// `SHOW COLUMNS` reports the column name that is stored.
///
/// `sql-reference/sql/show-columns`, Usage notes: "the values in the `column_name`
/// column reflect the column name that is stored. For example, if a column name is
/// added without being enclosed in double quotes ... the column name is stored in
/// uppercase and appears as `MYCOLUMN`". A quoted mixed-case column is stored as
/// written, so it is reported that way.
#[tokio::test]
async fn show_columns_reports_the_stored_column_name() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE \"MixedCase\" (\"MiXeD\" INTEGER, plain INTEGER)")
        .await;

    let result = harness.exec("SHOW COLUMNS IN TABLE \"MixedCase\"").await;
    let names = column_names(&result);
    let index = names
        .iter()
        .position(|name| name == "column_name")
        .expect("SHOW COLUMNS has a column_name column");
    let reported = rows(&result)
        .into_iter()
        .map(|row| row[index].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        reported,
        vec!["MiXeD".to_string(), "PLAIN".to_string()],
        "a quoted column reports its stored spelling, an unquoted one its upper-cased form"
    );

    // The object's own name is reported the same way: a quoted table keeps its
    // spelling, so `SHOW COLUMNS` agrees with `SHOW TABLES` and
    // `INFORMATION_SCHEMA.TABLES` for the same object.
    let table_of = |result: &snowflake_emulator::model::result::QueryResult| {
        let names = column_names(result);
        let index = names
            .iter()
            .position(|name| name == "table_name")
            .expect("SHOW COLUMNS has a table_name column");
        rows(result)
            .into_iter()
            .map(|row| row[index].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(table_of(&result), vec!["MixedCase".to_string(); 2]);
    assert_eq!(
        shown_table(&mut harness, "MixedCase").await,
        "MixedCase",
        "SHOW TABLES must report the same spelling"
    );

    let view = harness
        .exec("CREATE VIEW \"QuotedView\" AS SELECT 1 AS \"OutCol\"")
        .await;
    drop(view);
    let columns = harness.exec("SHOW COLUMNS IN VIEW \"QuotedView\"").await;
    assert_eq!(table_of(&columns), vec!["QuotedView".to_string()]);
}

/// `INFORMATION_SCHEMA.TABLES` is a row per table *and view*.
///
/// `sql-reference/info-schema/tables`: "displays a row for each table and view in
/// the specified (or current) database", with `TABLE_TYPE` one of `BASE TABLE`,
/// `TEMPORARY TABLE`, `EXTERNAL TABLE`, `EVENT TABLE`, `VIEW` or
/// `MATERIALIZED VIEW`. A client that enumerates `TABLES` to find both kinds saw
/// only the tables.
#[tokio::test]
async fn information_schema_tables_lists_views_with_their_type() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE \"MixedTable\" (a INTEGER)")
        .await;
    harness
        .exec("CREATE VIEW \"MixedView\" AS SELECT a FROM \"MixedTable\"")
        .await;
    harness
        .exec("CREATE TEMPORARY TABLE temp_t (b INTEGER)")
        .await;

    let reported = rows(
        &harness
            .exec(
                "SELECT table_name, table_type FROM information_schema.tables \
                 WHERE table_schema = 'PUBLIC' ORDER BY table_name",
            )
            .await,
    );
    assert_eq!(
        reported,
        vec![
            vec!["MixedTable".to_string(), "BASE TABLE".to_string()],
            vec!["MixedView".to_string(), "VIEW".to_string()],
            vec!["TEMP_T".to_string(), "TEMPORARY TABLE".to_string()],
        ],
        "both kinds are listed, each under its stored name and documented type"
    );

    // The same view still answers from `VIEWS`, with the same spelling.
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT table_name FROM information_schema.views WHERE table_schema = 'PUBLIC'"
                )
                .await
        ),
        vec![vec!["MixedView".to_string()]]
    );
}

/// A namespace is reported under the name it was created with.
///
/// An unquoted identifier is stored upper-cased and a quoted one as written, and
/// that stored spelling is what every surface reports. `SHOW SCHEMAS` and
/// `INFORMATION_SCHEMA.SCHEMATA` derived it by upper-casing the folded key, so
/// `CREATE SCHEMA "MixedSchema"` was reported `MIXEDSCHEMA` — and the same fold
/// named the schema in `TABLES`, `COLUMNS` and `SHOW COLUMNS`.
#[tokio::test]
async fn a_namespace_is_reported_under_the_name_it_was_created_with() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE \"MixedDb\"").await;
    harness
        .exec("CREATE SCHEMA \"MixedDb\".\"MixedSchema\"")
        .await;
    harness.exec("CREATE SCHEMA \"MixedDb\".plain_schema").await;
    harness
        .exec("CREATE TABLE \"MixedDb\".\"MixedSchema\".t (a INTEGER)")
        .await;

    let reported = rows(&harness.exec("SHOW SCHEMAS IN DATABASE \"MixedDb\"").await);
    let mut names = reported
        .into_iter()
        .map(|row| row[1].clone())
        .filter(|name| name != "INFORMATION_SCHEMA")
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, vec!["MixedSchema", "PLAIN_SCHEMA", "PUBLIC"]);

    let schemata = rows(
        &harness
            .exec("SELECT catalog_name, schema_name FROM \"MixedDb\".information_schema.schemata")
            .await,
    );
    let mut schemata = schemata
        .into_iter()
        .map(|row| (row[0].clone(), row[1].clone()))
        .filter(|(_, schema)| schema != "INFORMATION_SCHEMA")
        .collect::<Vec<_>>();
    schemata.sort();
    assert_eq!(
        schemata,
        vec![
            ("MixedDb".to_string(), "MixedSchema".to_string()),
            ("MixedDb".to_string(), "PLAIN_SCHEMA".to_string()),
            ("MixedDb".to_string(), "PUBLIC".to_string()),
        ],
        "SCHEMATA reports the stored name of the schema and the database"
    );

    // The same spelling through the other relations that name the schema.
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT table_catalog, table_schema, table_name \
                     FROM \"MixedDb\".information_schema.tables WHERE table_name = 'T'"
                )
                .await
        ),
        vec![vec![
            "MixedDb".to_string(),
            "MixedSchema".to_string(),
            "T".to_string()
        ]]
    );
    assert_eq!(
        rows(
            &harness
                .exec(
                    "SELECT table_schema, table_name FROM \"MixedDb\".information_schema.columns \
                     WHERE table_name = 'T'"
                )
                .await
        ),
        vec![vec!["MixedSchema".to_string(), "T".to_string()]]
    );

    // And it survives a restart, because the name lives in a sidecar.
    let mut harness = harness.restart().await;
    let after = rows(&harness.exec("SHOW SCHEMAS IN DATABASE \"MixedDb\"").await);
    assert!(
        after.iter().any(|row| row[1] == "MixedSchema"),
        "the stored schema name must survive a reopen"
    );
}

/// `SHOW SCHEMAS` answers a live account's shape: fifteen columns, in the order a
/// live account reports them, with the session's schema marked and a real NULL
/// wherever the emulator has no value rather than a guessed one.
#[tokio::test]
async fn show_schemas_reports_the_live_column_set() {
    let mut harness = Harness::new().await;
    let result = harness.exec("SHOW SCHEMAS").await;
    assert_eq!(
        column_names(&result),
        vec![
            "created_on",
            "name",
            "is_default",
            "is_current",
            "database_name",
            "owner",
            "comment",
            "options",
            "retention_time",
            "owner_role_type",
            "classification_profile_database",
            "classification_profile_schema",
            "classification_profile",
            "object_visibility",
            "is_nested",
        ]
    );
    let cells = rows(&result);
    let public = cells
        .iter()
        .find(|row| row[1] == "PUBLIC")
        .expect("the session schema");
    assert!(!public[0].is_empty(), "{public:?}: created_on is reported");
    assert_eq!(public[2], "N", "is_default");
    assert_eq!(public[3], "Y", "the session schema is the current one");
    assert_eq!(public[4], "EMULATOR_DB", "database_name");
    assert_eq!(public[5], "EMULATOR_USER", "owner");
    assert_eq!(public[8], "1", "retention_time");
    assert_eq!(public[9], "ROLE", "owner_role_type");
    assert_eq!(
        public[14], "false",
        "is_nested is a string, as on a live account"
    );
    let info = cells
        .iter()
        .find(|row| row[1] == "INFORMATION_SCHEMA")
        .expect("the information schema");
    assert_eq!(
        info[6], "Views describing the contents of schemas in this database",
        "comment"
    );

    // The facets that are NULL on a live account are NULL here too: a driver
    // distinguishes NULL from `""`, and a guessed value would be worse than none.
    let batch = &result.batches[0];
    assert_eq!(result.batches.len(), 1);
    for index in 10..=13 {
        for row in 0..batch.num_rows() {
            assert!(
                batch.column(index).is_null(row),
                "column {index} must be NULL"
            );
        }
    }
    assert!(!batch.column(1).is_null(0), "a schema always has a name");

    // `STARTS WITH` and `LIMIT … FROM` compare the row's `name` cell, which this
    // shape puts at index 1.
    harness.exec("CREATE SCHEMA page_a").await;
    harness.exec("CREATE SCHEMA page_b").await;
    let first = rows(
        &harness
            .exec("SHOW SCHEMAS STARTS WITH 'PAGE' LIMIT 1")
            .await,
    );
    assert_eq!(first.len(), 1);
    assert_eq!(first[0][1], "PAGE_A");
    let paged = rows(
        &harness
            .exec("SHOW SCHEMAS STARTS WITH 'PAGE' LIMIT 1 FROM 'PAGE_A'")
            .await,
    );
    assert_eq!(paged.len(), 1);
    assert_eq!(paged[0][1], "PAGE_B", "the cursor skips the rows up to it");
}

/// `is_current` follows the session, not the scope: the same schema is marked in
/// `IN DATABASE` and unmarked in another database's listing.
#[tokio::test]
async fn show_schemas_marks_the_session_schema_only_in_its_own_database() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE current_db").await;
    harness.exec("CREATE SCHEMA current_db.current_s").await;
    harness.exec("USE SCHEMA current_db.current_s").await;

    let flag = |result: &snowflake_emulator::model::result::QueryResult, schema: &str| {
        rows(result)
            .into_iter()
            .find(|row| row[1] == schema)
            .map(|row| row[3].clone())
            .unwrap_or_default()
    };

    let current_database = harness.exec("SHOW SCHEMAS").await;
    assert_eq!(flag(&current_database, "CURRENT_S"), "Y");
    assert_eq!(flag(&current_database, "PUBLIC"), "N");
    assert_eq!(
        flag(
            &harness.exec("SHOW SCHEMAS IN DATABASE current_db").await,
            "CURRENT_S"
        ),
        "Y",
        "IN DATABASE keeps the session marker"
    );
    assert_eq!(
        flag(
            &harness.exec("SHOW SCHEMAS IN DATABASE emulator_db").await,
            "PUBLIC"
        ),
        "N",
        "another database's schemas are not current"
    );

    harness.exec("USE SCHEMA current_db.public").await;
    let moved = harness.exec("SHOW SCHEMAS").await;
    assert_eq!(flag(&moved, "PUBLIC"), "Y");
    assert_eq!(flag(&moved, "CURRENT_S"), "N");
}

/// `SHOW TERSE SCHEMAS` is the documented five-column subset, with `kind` and
/// `schema_name` NULL because they do not apply to a schema
/// (`sql-reference/sql/show-schemas`, `TERSE`).
#[tokio::test]
async fn show_terse_schemas_reports_the_five_column_shape() {
    let mut harness = Harness::new().await;
    let result = harness.exec("SHOW TERSE SCHEMAS").await;
    assert_eq!(
        column_names(&result),
        vec!["created_on", "name", "kind", "database_name", "schema_name"]
    );
    assert_eq!(result.batches.len(), 1);
    let batch = &result.batches[0];
    for row in 0..batch.num_rows() {
        assert!(batch.column(2).is_null(row), "kind is NULL");
        assert!(batch.column(4).is_null(row), "schema_name is NULL");
        assert!(!batch.column(1).is_null(row), "every schema has a name");
        assert!(!batch.column(3).is_null(row), "every schema has a database");
    }
    // `HISTORY` adds no column to the TERSE shape, as on a live account.
    assert_eq!(
        column_names(&harness.exec("SHOW TERSE SCHEMAS HISTORY").await),
        column_names(&result)
    );
}

/// `HISTORY` widens the shape by a `dropped_on` column after `retention_time` and
/// adds no rows: the emulator retains no dropped schema version.
#[tokio::test]
async fn show_schemas_history_reports_a_null_dropped_on() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA history_s").await;
    harness.exec("DROP SCHEMA history_s").await;
    let result = harness.exec("SHOW SCHEMAS HISTORY").await;
    let names = column_names(&result);
    assert_eq!(
        names.len(),
        column_names(&harness.exec("SHOW SCHEMAS").await).len() + 1
    );
    assert_eq!(names[9], "dropped_on", "{names:?}");
    assert_eq!(result.batches.len(), 1);
    for row in 0..result.batches[0].num_rows() {
        assert!(
            result.batches[0].column(9).is_null(row),
            "an active schema has no dropped_on"
        );
    }
    assert!(
        rows(&result).iter().all(|row| row[1] != "HISTORY_S"),
        "a dropped schema is not part of the active rows"
    );
}

/// `IN [ DATABASE ] <db_name>`: the keyword is optional (`show-schemas`), so a
/// bare name is a database here — unlike `SHOW TABLES IN <name>`, where it names
/// a schema.
#[tokio::test]
async fn show_schemas_reads_a_bare_name_as_a_database() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE bare_db").await;
    harness.exec("CREATE SCHEMA bare_db.bare_s").await;
    let bare = rows(&harness.exec("SHOW SCHEMAS IN bare_db").await);
    assert_eq!(
        bare,
        rows(&harness.exec("SHOW SCHEMAS IN DATABASE bare_db").await),
        "the bare form is the documented shorthand"
    );
    assert!(bare.iter().any(|row| row[1] == "BARE_S"), "{bare:?}");
    let error = harness
        .try_exec("SHOW SCHEMAS IN nosuch_db")
        .await
        .err()
        .unwrap_or_else(|| panic!("a bare name must be validated"))
        .to_string();
    assert!(error.contains("does not exist"), "{error}");
}

/// A schema's creation time is read back from its sidecar, so it does not move
/// when the storage is reopened.
#[tokio::test]
async fn a_schema_creation_time_survives_a_restart() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE SCHEMA stamped_s").await;
    async fn created_on(harness: &mut Harness) -> String {
        rows(&harness.exec("SHOW SCHEMAS").await)
            .into_iter()
            .find(|row| row[1] == "STAMPED_S")
            .map(|row| row[0].clone())
            .unwrap_or_default()
    }
    let before = created_on(&mut harness).await;
    assert!(!before.is_empty(), "CREATE SCHEMA records created_on");
    let mut harness = harness.restart().await;
    assert_eq!(
        created_on(&mut harness).await,
        before,
        "created_on is read back, not re-stamped"
    );
}

/// A view's definition is reported the way it was issued.
///
/// Measured on a live account: `create view vw_unq as select  1  +  1 as c` is
/// reported by `SHOW VIEWS`' `text` and by
/// `INFORMATION_SCHEMA.VIEWS.VIEW_DEFINITION` exactly like that — the statement's
/// own spacing, its own identifier case, and no schema qualification. What the
/// view *expands to* is a different string: qualified to the view's schema and
/// carrying the rewrites' own spelling.
#[tokio::test]
async fn a_view_definition_is_reported_as_issued() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE base_tbl (a INT)").await;
    let statements = [
        "create view vw_unq as select  1  +  1 as c",
        "create view \"VwQ\" as select a as \"ColA\" from base_tbl",
    ];
    for statement in statements {
        harness.exec(statement).await;
    }
    let shown = harness.exec("SHOW VIEWS").await;
    let texts = rows(&shown)
        .into_iter()
        .map(|row| (row[1].clone(), row[7].clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        texts,
        vec![
            ("VW_UNQ".to_string(), statements[0].to_string()),
            ("VwQ".to_string(), statements[1].to_string()),
        ],
        "SHOW VIEWS text"
    );

    let definitions = rows(
        &harness
            .exec(
                "SELECT table_name, view_definition FROM information_schema.views \
                 WHERE table_schema = 'PUBLIC'",
            )
            .await,
    );
    assert_eq!(
        definitions,
        vec![
            vec!["VW_UNQ".to_string(), statements[0].to_string()],
            vec!["VwQ".to_string(), statements[1].to_string()],
        ],
        "INFORMATION_SCHEMA.VIEWS.VIEW_DEFINITION"
    );

    // The definition the planner expands is still qualified to the view's own
    // schema, so an unqualified reference resolves against the schema that holds
    // the view rather than the caller's.
    let stored = harness
        .catalog()
        .view_definition("emulator_db", "public", "vwq")
        .await
        .expect("the view is in the catalog");
    assert!(
        stored
            .sql
            .to_lowercase()
            .contains(r#""emulator_db"."public".base_tbl"#),
        "the expanded body is qualified: {}",
        stored.sql
    );
}

/// A dollar-quoted literal is kept exactly and only its derived name folds, and
/// the fold survives characters whose upper case is a different string.
///
/// Measured on a live account, one statement per line — name, then value:
///
/// ```text
/// SELECT $$Hello$$   $$HELLO$$   Hello
/// SELECT $$ﬀ$$       $$FF$$      ﬀ        (U+FB00 uppercases to two characters)
/// SELECT 'ﬀ'         'FF'        ﬀ
/// SELECT $$ß$$       $$SS$$      ß
/// SELECT $$İ$$       $$İ$$       İ
/// $$
/// ```
///
/// So the fold runs over the *slice* of source text and never over an offset: a
/// character whose upper case changes its length leaves the value untouched and
/// the name correct.
#[tokio::test]
async fn a_dollar_quoted_literal_is_kept_and_its_name_folds() {
    let mut harness = Harness::new().await;
    let cases: [(&str, &str, &str); 5] = [
        ("SELECT $$Hello$$", "$$HELLO$$", "Hello"),
        ("SELECT $$ﬀ$$", "$$FF$$", "ﬀ"),
        ("SELECT 'ﬀ'", "'FF'", "ﬀ"),
        ("SELECT $$ß$$", "$$SS$$", "ß"),
        ("SELECT $$İ$$", "$$İ$$", "İ"),
    ];
    for (sql, name, value) in cases {
        let result = harness.exec(sql).await;
        assert_eq!(column_names(&result), vec![name], "{sql}");
        assert_eq!(rows(&result), vec![vec![value.to_string()]], "{sql}");
    }
    // The tag form is an emulator extension, and `$$` closes at the next `$$`:
    // `$` alone is content.
    assert_eq!(
        rows(&harness.exec("SELECT $tag$hi$tag$").await),
        vec![vec!["hi".to_string()]]
    );
    assert_eq!(
        rows(&harness.exec("SELECT $$a$b$$").await),
        vec![vec!["a$b".to_string()]]
    );
}

/// The reported definition is the text the client sent, in the shapes where a
/// text pass or the parse would otherwise rewrite it.
///
/// A `CREATE RECURSIVE VIEW` is rewritten into the recursive CTE it stands for
/// before it is parsed and loses its comments on the way, so the text has to come
/// from the request; a multi-statement request gives each view its own statement;
/// `CREATE OR REPLACE` replaces the reported definition with the new one; and the
/// text survives a restart, because it lives in the view's sidecar.
#[tokio::test]
async fn a_view_definition_is_the_text_the_client_sent() {
    let mut harness = Harness::new().await;
    // Rewritten before parsing: the keyword and the comment must both survive.
    let recursive = "CREATE RECURSIVE VIEW chain (n) AS -- the anchor\n\
                     (SELECT 1 UNION ALL SELECT n + 1 FROM chain WHERE n < 3)";
    harness.exec(recursive).await;
    // Two statements in one request, each with its own text.
    harness
        .exec("CREATE VIEW first AS SELECT 1 AS a; CREATE VIEW second AS SELECT 2 AS b")
        .await;
    harness
        .exec("CREATE OR REPLACE VIEW first AS SELECT 3 AS a")
        .await;

    async fn definitions(harness: &mut Harness) -> Vec<Vec<String>> {
        rows(
            &harness
                .exec(
                    "SELECT table_name, view_definition FROM information_schema.views \
                     WHERE table_schema = 'PUBLIC' ORDER BY table_name",
                )
                .await,
        )
    }
    assert_eq!(
        definitions(&mut harness).await,
        vec![
            vec!["CHAIN".to_string(), recursive.trim().to_string()],
            vec![
                "FIRST".to_string(),
                "CREATE OR REPLACE VIEW first AS SELECT 3 AS a".to_string()
            ],
            vec![
                "SECOND".to_string(),
                "CREATE VIEW second AS SELECT 2 AS b".to_string()
            ],
        ]
    );

    // The sidecar keeps it: the text is not derived from anything at read time.
    let mut harness = harness.restart().await;
    assert_eq!(
        definitions(&mut harness).await[0],
        vec!["CHAIN".to_string(), recursive.trim().to_string()]
    );
}

/// `SHOW DATABASES` answers a live account's shape: fourteen columns, the
/// session's database marked, and a real NULL wherever the emulator has no value
/// rather than a guessed one.
#[tokio::test]
async fn show_databases_reports_the_live_column_set() {
    let mut harness = Harness::new().await;
    let result = harness.exec("SHOW DATABASES").await;
    assert_eq!(
        column_names(&result),
        vec![
            "created_on",
            "name",
            "is_default",
            "is_current",
            "origin",
            "owner",
            "comment",
            "options",
            "retention_time",
            "kind",
            "owner_role_type",
            "object_visibility",
            "data_quality_monitoring_settings",
            "resharing_settings",
        ]
    );
    let cells = rows(&result);
    let emulator_db = cells
        .iter()
        .find(|row| row[1] == "EMULATOR_DB")
        .expect("the session database");
    assert!(
        !emulator_db[0].is_empty(),
        "{emulator_db:?}: created_on is reported"
    );
    assert_eq!(emulator_db[2], "N", "is_default");
    assert_eq!(
        emulator_db[3], "Y",
        "the session database is the current one"
    );
    assert_eq!(emulator_db[4], "", "origin: no database came from a share");
    assert_eq!(emulator_db[5], "EMULATOR_USER", "owner");
    assert_eq!(emulator_db[6], "", "comment");
    assert_eq!(emulator_db[7], "", "options");
    assert_eq!(emulator_db[8], "1", "retention_time");
    assert_eq!(emulator_db[9], "STANDARD", "kind");
    assert_eq!(emulator_db[10], "ROLE", "owner_role_type");

    // `object_visibility`, `data_quality_monitoring_settings` and
    // `resharing_settings` are NULL on a live account's local databases.
    assert_eq!(result.batches.len(), 1);
    for index in 11..=13 {
        for row in 0..result.batches[0].num_rows() {
            assert!(
                result.batches[0].column(index).is_null(row),
                "column {index} must be NULL"
            );
        }
    }

    // A transient database is still `STANDARD`: a live account's `kind` has no
    // `TRANSIENT` value (`sql-reference/sql/show-databases`, usage notes).
    harness.exec("CREATE TRANSIENT DATABASE transient_db").await;
    let transient = rows(&harness.exec("SHOW DATABASES LIKE 'TRANSIENT_DB'").await);
    assert_eq!(transient[0][9], "STANDARD");
}

/// A database is reported under the name it was created with, the rule `SHOW
/// SCHEMAS` already follows: the directory is the folded key, which cannot say
/// whether `"MixedDb"` or `mixeddb` created it.
#[tokio::test]
async fn show_databases_reports_the_stored_name() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE \"MixedDb\"").await;
    harness.exec("CREATE DATABASE plain_db").await;
    let names = rows_of(&harness.exec("SHOW DATABASES").await, 1);
    assert!(names.contains(&"MixedDb".to_string()), "{names:?}");
    assert!(names.contains(&"PLAIN_DB".to_string()), "{names:?}");
}

/// `SHOW TERSE DATABASES` is the documented five-column subset, with `kind`
/// populated — unlike `TERSE SCHEMAS`, where it is NULL — and
/// `database_name`/`schema_name` NULL.
#[tokio::test]
async fn show_terse_databases_reports_kind() {
    let mut harness = Harness::new().await;
    let result = harness.exec("SHOW TERSE DATABASES").await;
    assert_eq!(
        column_names(&result),
        vec!["created_on", "name", "kind", "database_name", "schema_name"]
    );
    assert_eq!(result.batches.len(), 1);
    for row in 0..result.batches[0].num_rows() {
        assert!(
            !result.batches[0].column(2).is_null(row),
            "kind is reported"
        );
        assert!(result.batches[0].column(3).is_null(row), "database_name");
        assert!(result.batches[0].column(4).is_null(row), "schema_name");
    }
    // `HISTORY` adds no column to the TERSE shape, as on a live account.
    assert_eq!(
        column_names(&harness.exec("SHOW TERSE DATABASES HISTORY").await),
        column_names(&result)
    );
}

/// `HISTORY` widens the shape by a `dropped_on` column after `retention_time` and
/// adds no rows: the emulator retains no dropped database version.
#[tokio::test]
async fn show_databases_history_reports_a_null_dropped_on() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE history_db").await;
    harness.exec("DROP DATABASE history_db").await;
    let result = harness.exec("SHOW DATABASES HISTORY").await;
    let names = column_names(&result);
    assert_eq!(names[9], "dropped_on", "{names:?}");
    assert_eq!(names.len(), 15);
    assert_eq!(result.batches.len(), 1);
    for row in 0..result.batches[0].num_rows() {
        assert!(
            result.batches[0].column(9).is_null(row),
            "an active database has no dropped_on"
        );
    }
    assert!(!rows_of(&result, 1).contains(&"HISTORY_DB".to_string()));
}

/// `IN ACCOUNT` is the one scope a live account accepts for `SHOW DATABASES`,
/// although the page's syntax block omits `IN` entirely.
#[tokio::test]
async fn show_databases_in_account_lists_the_whole_account() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE account_db").await;
    assert_eq!(
        rows(&harness.exec("SHOW DATABASES IN ACCOUNT").await),
        rows(&harness.exec("SHOW DATABASES").await),
        "IN ACCOUNT is the plain listing"
    );
    let error = harness
        .try_exec("SHOW DATABASES IN DATABASE account_db")
        .await
        .err()
        .unwrap_or_else(|| panic!("only ACCOUNT is a documented scope"))
        .to_string();
    assert!(error.contains("not documented"), "{error}");
}

/// `WITH PRIVILEGES <p>` is a trailing filter with no grant model behind it: the
/// clause parses and the rows are the unfiltered listing.
#[tokio::test]
async fn show_databases_with_privileges_parses_and_does_not_filter() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE granted_db").await;
    let plain = rows(&harness.exec("SHOW DATABASES").await);
    for sql in [
        "SHOW DATABASES WITH PRIVILEGES USAGE",
        "SHOW DATABASES WITH PRIVILEGES USAGE, MODIFY",
        "SHOW DATABASES WITH PRIVILEGES CREATE SCHEMA",
    ] {
        assert_eq!(
            rows(&harness.exec(sql).await),
            plain,
            "{sql}: every database is visible to the session, so none is filtered"
        );
    }
    assert_eq!(
        column_names(
            &harness
                .exec("SHOW TERSE DATABASES WITH PRIVILEGES USAGE")
                .await
        ),
        vec!["created_on", "name", "kind", "database_name", "schema_name"],
        "the clause combines with TERSE"
    );

    // A `LIKE` pattern that contains the clause's words is a pattern, not a
    // clause: the filter is kept and matches nothing.
    assert!(
        rows(
            &harness
                .exec("SHOW DATABASES LIKE '%WITH PRIVILEGES%'")
                .await
        )
        .is_empty(),
        "the pattern must not be mistaken for the clause"
    );

    // The combinations a live account refuses.
    for sql in [
        "SHOW DATABASES WITH PRIVILEGES",
        "SHOW DATABASES WITH PRIVILEGES USAGE LIMIT 2",
        "SHOW DATABASES HISTORY WITH PRIVILEGES USAGE",
    ] {
        assert!(
            harness.try_exec(sql).await.is_err(),
            "{sql} must be refused"
        );
    }
}

/// A database's creation time is read back from its sidecar, and
/// `INFORMATION_SCHEMA.DATABASES` reports the same value.
#[tokio::test]
async fn a_database_creation_time_survives_a_restart() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE DATABASE stamped_db").await;
    async fn created_on(harness: &mut Harness) -> String {
        rows(&harness.exec("SHOW DATABASES").await)
            .into_iter()
            .find(|row| row[1] == "STAMPED_DB")
            .map(|row| row[0].clone())
            .unwrap_or_default()
    }
    let before = created_on(&mut harness).await;
    assert!(!before.is_empty(), "CREATE DATABASE records created_on");
    let reported = rows(
        &harness
            .exec("SELECT created FROM emulator_db.information_schema.databases WHERE database_name = 'STAMPED_DB'")
            .await,
    );
    assert!(!reported[0][0].is_empty(), "INFORMATION_SCHEMA agrees");
    let mut harness = harness.restart().await;
    assert_eq!(
        created_on(&mut harness).await,
        before,
        "created_on is read back, not re-stamped"
    );
}

/// `SHOW TABLES` answers a live account's twenty-seven columns, with the facets
/// the emulator does not model at the value a live account gives a plain table
/// and `automatic_clustering` following the one it does model — the clustering
/// key.
#[tokio::test]
async fn show_tables_reports_the_live_column_set() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE plain_t (a INT)").await;
    harness
        .exec("CREATE TABLE clustered_t (a INT) CLUSTER BY (a)")
        .await;
    let result = harness.exec("SHOW TABLES").await;
    assert_eq!(
        column_names(&result),
        vec![
            "created_on",
            "name",
            "database_name",
            "schema_name",
            "kind",
            "comment",
            "cluster_by",
            "rows",
            "bytes",
            "owner",
            "retention_time",
            "automatic_clustering",
            "change_tracking",
            "search_optimization",
            "search_optimization_progress",
            "search_optimization_bytes",
            "is_external",
            "enable_schema_evolution",
            "owner_role_type",
            "is_event",
            "is_hybrid",
            "is_iceberg",
            "is_dynamic",
            "is_immutable",
            "is_interactive",
            "row_timestamp",
            "error_logging",
        ]
    );
    let cells = rows(&result);
    let plain = cells
        .iter()
        .find(|row| row[1] == "PLAIN_T")
        .expect("PLAIN_T");
    assert_eq!(plain[4], "TABLE", "kind");
    assert_eq!(plain[9], "EMULATOR_USER", "owner");
    assert_eq!(
        plain[10], "1",
        "an unset retention is the documented one day"
    );
    assert_eq!(
        plain[11], "OFF",
        "no clustering key, no automatic clustering"
    );
    for index in [12, 13, 25, 26] {
        assert_eq!(plain[index], "OFF", "column {index}");
    }
    for index in [16, 17, 19, 20, 21, 22, 23, 24] {
        assert_eq!(plain[index], "N", "column {index}");
    }
    assert_eq!(plain[18], "ROLE", "owner_role_type");
    let clustered = cells
        .iter()
        .find(|row| row[1] == "CLUSTERED_T")
        .expect("CLUSTERED_T");
    assert_eq!(clustered[11], "ON", "a clustering key enables it");

    // The two search-optimization metrics are NULL, not `""`.
    assert_eq!(result.batches.len(), 1);
    for row in 0..result.batches[0].num_rows() {
        for index in [14, 15] {
            assert!(
                result.batches[0].column(index).is_null(row),
                "column {index} must be NULL"
            );
        }
    }

    // `TERSE` reports the five-column subset with the object's own kind.
    let terse = harness.exec("SHOW TERSE TABLES").await;
    assert_eq!(
        column_names(&terse),
        vec!["created_on", "name", "kind", "database_name", "schema_name"]
    );
    assert_eq!(
        rows(&terse)
            .into_iter()
            .map(|row| (row[1].clone(), row[2].clone()))
            .collect::<Vec<_>>(),
        vec![
            ("CLUSTERED_T".to_string(), "TABLE".to_string()),
            ("PLAIN_T".to_string(), "TABLE".to_string()),
        ]
    );
}
