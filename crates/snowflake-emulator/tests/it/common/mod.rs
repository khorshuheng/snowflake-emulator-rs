//! Shared harness for the engine-level integration tests.
//!
//! The tests drive `Engine` directly: no HTTP layer, so a case costs about a
//! millisecond. Wire behaviour (types, error mapping, sessions, file transfer)
//! lives in `tests/connector/` instead.

// The suite is one binary, so every helper here is compiled by every run, and
// the topic modules use different subsets of it.
#![allow(
    dead_code,
    reason = "the topic modules share this module and use different subsets"
)]

use std::sync::Arc;

use snowflake_emulator::catalog::CatalogStore;
use snowflake_emulator::config::SnowflakeConfig;
use snowflake_emulator::engine::session::Session;
use snowflake_emulator::engine::{Engine, ExecuteRequest};
use snowflake_emulator::error::EmulatorError;
use snowflake_emulator::model::result::QueryResult;
use tempfile::TempDir;

pub struct Harness {
    _dir: TempDir,
    engine: Arc<Engine>,
    session: Session,
}

impl Harness {
    pub async fn new() -> Self {
        Self::with_dir(tempfile::tempdir().unwrap()).await
    }

    /// Re-open the catalog from the same storage root, as a restart would.
    pub async fn restart(self) -> Self {
        Self::with_dir(self._dir).await
    }

    async fn with_dir(dir: TempDir) -> Self {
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

    /// The shared catalog, for tests that inspect storage or table locks.
    pub fn catalog(&self) -> Arc<CatalogStore> {
        Arc::clone(self.engine.catalog())
    }

    /// The session under test, for state a statement can set but not report.
    pub fn session(&self) -> &Session {
        &self.session
    }

    /// The engine, for a test that drives a second session itself.
    pub fn engine(&self) -> Arc<Engine> {
        Arc::clone(&self.engine)
    }

    /// A second session on the same storage, as another connection would be.
    pub fn second_session(&self) -> Session {
        Session::new(
            "second_token".to_string(),
            self.catalog(),
            &SnowflakeConfig::default(),
        )
        .expect("a second session")
    }

    pub async fn exec(&mut self, sql: &str) -> QueryResult {
        self.try_exec(sql).await.unwrap_or_else(|error| {
            panic!("statement failed: {sql}\n  {error}");
        })
    }

    /// Run a statement with bind parameters, in the shape the wire sends.
    pub async fn try_exec_bound(
        &mut self,
        sql: &str,
        bindings: &serde_json::Value,
    ) -> Result<QueryResult, EmulatorError> {
        self.engine
            .execute(
                &mut self.session,
                ExecuteRequest {
                    sql,
                    bindings: Some(bindings),
                    describe_only: false,
                    multi_statement_count: None,
                    timezone: None,
                },
            )
            .await
    }

    pub async fn try_exec(&mut self, sql: &str) -> Result<QueryResult, EmulatorError> {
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

    /// Two tables for the `LATERAL` cases: three customers, and orders for two of
    /// them, so an outer row with no match is part of the fixture.
    pub async fn setup_lateral_fixture(&mut self) {
        self.exec("CREATE OR REPLACE TABLE lat_customers (id INTEGER, name VARCHAR)")
            .await;
        self.exec("INSERT INTO lat_customers VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            .await;
        self.exec(
            "CREATE OR REPLACE TABLE lat_orders (id INTEGER, customer_id INTEGER, amount INTEGER)",
        )
        .await;
        self.exec("INSERT INTO lat_orders VALUES (1, 1, 10), (2, 1, 30), (3, 1, 20), (4, 2, 5)")
            .await;
    }

    pub async fn setup_employee(&mut self) {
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

pub fn rows(result: &QueryResult) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for batch in &result.batches {
        for row in 0..batch.num_rows() {
            let mut values = Vec::with_capacity(batch.num_columns());
            for column in 0..batch.num_columns() {
                let mut text = datafusion::arrow::util::display::array_value_to_string(
                    batch.column(column),
                    row,
                )
                .unwrap_or_default();
                // The in-process harness reads the engine's Arrow batch
                // directly, while a client reads the wire encoding; both show
                // the variant value without its internal type tag.
                if matches!(
                    result
                        .columns
                        .get(column)
                        .map(|column| column.wire_type.as_str()),
                    Some("variant" | "object" | "array")
                ) {
                    text = snowflake_emulator::model::json::display_text(&text);
                }
                values.push(text);
            }
            rows.push(values);
        }
    }
    rows
}

/// Run a statement on a session this module did not build, such as the second
/// session an isolation test needs.
pub async fn exec_on(engine: &Engine, session: &mut Session, sql: &str) -> QueryResult {
    try_exec_on(engine, session, sql)
        .await
        .unwrap_or_else(|error| panic!("statement failed: {sql}\n  {error}"))
}

/// [`exec_on`] for a statement that is expected to fail.
pub async fn try_exec_on(
    engine: &Engine,
    session: &mut Session,
    sql: &str,
) -> Result<QueryResult, EmulatorError> {
    engine
        .execute(
            session,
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

pub fn column_names(result: &QueryResult) -> Vec<String> {
    result
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect()
}

pub fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

pub async fn tick() {
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
}
