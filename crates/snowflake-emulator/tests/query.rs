//! Snowflake query-syntax parity: projection, ranking and ordering clauses.

use std::sync::Arc;

use snowflake_emulator::catalog::CatalogStore;
use snowflake_emulator::config::SnowflakeConfig;
use snowflake_emulator::engine::session::Session;
use snowflake_emulator::engine::{Engine, ExecuteRequest};
use snowflake_emulator::error::EmulatorError;
use snowflake_emulator::model::result::QueryResult;
use tempfile::TempDir;

struct Harness {
    _dir: TempDir,
    engine: Arc<Engine>,
    session: Session,
}

impl Harness {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(CatalogStore::open(dir.path().join("data")).await.unwrap());
        catalog.ensure_database("emulator_db").await.unwrap();
        catalog
            .ensure_schema("emulator_db", "public")
            .await
            .unwrap();
        catalog.install_information_schema().await.unwrap();
        let engine = Arc::new(Engine::new(Arc::clone(&catalog)));
        let session = Session::new(
            "token".to_string(),
            Arc::clone(&catalog),
            &SnowflakeConfig::default(),
        )
        .unwrap();
        let mut harness = Self {
            _dir: dir,
            engine,
            session,
        };
        harness.exec("USE SCHEMA emulator_db.public").await;
        harness
    }

    async fn exec(&mut self, sql: &str) -> QueryResult {
        self.try_exec(sql).await.unwrap_or_else(|error| {
            panic!("statement failed: {sql}\n  {error}");
        })
    }

    async fn try_exec(&mut self, sql: &str) -> Result<QueryResult, EmulatorError> {
        self.engine
            .execute(
                &mut self.session,
                ExecuteRequest {
                    sql,
                    bindings: None,
                    describe_only: false,
                    multi_statement_count: None,
                    timezone: None,
                },
            )
            .await
    }

    async fn setup_employee(&mut self) {
        self.exec(
            "CREATE OR REPLACE TABLE employee_table (\
               employee_id INTEGER, last_name VARCHAR, first_name VARCHAR, department_id INTEGER)",
        )
        .await;
        self.exec(
            "INSERT INTO employee_table VALUES \
             (101, 'Montgomery', 'Pat', 1), (102, 'Levine', 'Terry', 2), (103, 'Comstock', 'Dana', 2)",
        )
        .await;
    }
}

fn rows(result: &QueryResult) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for batch in &result.batches {
        for row in 0..batch.num_rows() {
            let mut values = Vec::with_capacity(batch.num_columns());
            for column in 0..batch.num_columns() {
                values.push(
                    datafusion::arrow::util::display::array_value_to_string(
                        batch.column(column),
                        row,
                    )
                    .unwrap_or_default(),
                );
            }
            rows.push(values);
        }
    }
    rows
}

fn column_names(result: &QueryResult) -> Vec<String> {
    result
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect()
}

#[tokio::test]
async fn select_star_over_an_aliased_derived_table_uses_its_own_columns() {
    let mut harness = Harness::new().await;
    harness.setup_employee().await;

    // Aliasing the derived table used to expand `*` to the base table's columns.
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
    assert_eq!(
        column_names(&result),
        vec!["ID", "LAST_NAME", "DEPARTMENT"]
    );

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
    let result = harness
        .exec("SELECT 1 AS n MINUS SELECT 2 AS n")
        .await;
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
async fn column_position_reads_the_from_columns() {
    let mut harness = Harness::new().await;
    harness.setup_employee().await;

    let result = harness
        .exec("SELECT $2 FROM employee_table ORDER BY $2")
        .await;
    assert_eq!(column_names(&result), vec!["LAST_NAME"]);
    assert_eq!(
        rows(&result)
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        vec!["Comstock", "Levine", "Montgomery"]
    );
}

#[tokio::test]
async fn collate_is_accepted_and_ignored() {
    let mut harness = Harness::new().await;
    harness.setup_employee().await;

    let result = harness
        .exec("SELECT last_name FROM employee_table ORDER BY last_name COLLATE 'en-ci'")
        .await;
    assert_eq!(rows(&result).len(), 3);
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
    harness.exec("CREATE OR REPLACE TABLE big (id INTEGER)").await;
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
