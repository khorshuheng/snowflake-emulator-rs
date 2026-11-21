//! End-to-end stage tests driving the engine directly (no HTTP layer).
//!
//! `PUT`/`GET` are verified at the protocol level: the engine answers with the
//! same `stageInfo` payload `snowflake-connector-python` consumes, and the test
//! plays the part of the driver by copying bytes into/out of the advertised
//! directory.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use snowflake_emulator::catalog::CatalogStore;
use snowflake_emulator::config::SnowflakeConfig;
use snowflake_emulator::engine::session::Session;
use snowflake_emulator::engine::{Engine, ExecuteRequest};
use snowflake_emulator::error::EmulatorError;
use snowflake_emulator::model::result::QueryResult;
use tempfile::TempDir;

struct Harness {
    dir: TempDir,
    catalog: Arc<CatalogStore>,
    engine: Arc<Engine>,
    session: Session,
}

impl Harness {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        Self::with_dir(dir).await
    }

    async fn with_dir(dir: TempDir) -> Self {
        let catalog = Arc::new(CatalogStore::open(dir.path().join("data")).await.unwrap());
        catalog.ensure_database("emulator_db").await.unwrap();
        catalog.ensure_schema("emulator_db", "public").await.unwrap();
        catalog.install_information_schema().await.unwrap();
        let engine = Arc::new(Engine::new(Arc::clone(&catalog)));
        let session = Session::new(
            "token".to_string(),
            Arc::clone(&catalog),
            &SnowflakeConfig::default(),
        )
        .unwrap();
        Self {
            dir,
            catalog,
            engine,
            session,
        }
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

    /// Re-open the catalog from the same storage root, as a restart would.
    async fn restart(self) -> Self {
        Self::with_dir(self.dir).await
    }

    fn stage_dir(&self, name: &str) -> PathBuf {
        self.dir
            .path()
            .join("data")
            .join("emulator_db")
            .join("public")
            .join(name)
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

fn file_list(result: &QueryResult) -> Vec<String> {
    rows(result)
        .into_iter()
        .map(|row| row.first().cloned().unwrap_or_default())
        .collect()
}

fn extra(result: &QueryResult) -> &serde_json::Value {
    result
        .extra
        .as_ref()
        .expect("statement should carry file transfer metadata")
}

fn location(result: &QueryResult) -> PathBuf {
    PathBuf::from(
        extra(result)["stageInfo"]["location"]
            .as_str()
            .expect("stageInfo.location"),
    )
}

fn write_csv(path: &Path, contents: &str) {
    std::fs::write(path, contents).unwrap();
}

#[tokio::test]
async fn put_list_copy_get_remove_roundtrip() {
    let mut harness = Harness::new().await;
    let source_dir = harness.dir.path().join("incoming");
    std::fs::create_dir_all(&source_dir).unwrap();
    write_csv(
        &source_dir.join("people.csv"),
        "id,name,amount\n1,alpha,12.50\n2,beta,3.25\n",
    );
    write_csv(&source_dir.join("ignored.txt"), "not a csv\n");

    harness
        .exec("CREATE TABLE people (id NUMBER(38,0), name VARCHAR(20), amount NUMBER(10,2))")
        .await;
    harness
        .exec("CREATE STAGE people_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1)")
        .await;

    // PUT: the payload is what the connector needs to upload the files itself.
    let put = harness
        .exec(&format!(
            "PUT file://{}/*.csv @people_stage AUTO_COMPRESS=FALSE",
            source_dir.display()
        ))
        .await;
    let payload = extra(&put);
    assert_eq!(payload["command"], "UPLOAD");
    assert_eq!(payload["stageInfo"]["locationType"], "LOCAL_FS");
    assert_eq!(payload["autoCompress"], false);
    assert_eq!(payload["sourceCompression"], "AUTO_DETECT");
    let sources = payload["src_locations"].as_array().unwrap();
    assert_eq!(
        sources.len(),
        1,
        "only the .csv file should match: {sources:?}"
    );
    let source = PathBuf::from(sources[0].as_str().unwrap());
    assert_eq!(source.file_name().unwrap(), "people.csv");
    let stage_location = location(&put);
    assert!(stage_location.ends_with("public/people_stage"));
    assert!(stage_location.is_dir());

    // The driver copies the bytes into `stageInfo.location` itself.
    std::fs::copy(&source, stage_location.join("people.csv")).unwrap();

    let list = harness.exec("LIST @people_stage").await;
    assert_eq!(
        column_names(&list),
        vec!["NAME", "SIZE", "MD5", "LAST_MODIFIED"]
    );
    let listed = rows(&list);
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0][0], "PEOPLE_STAGE/people.csv");
    assert_eq!(
        listed[0][1],
        std::fs::metadata(stage_location.join("people.csv"))
            .unwrap()
            .len()
            .to_string()
    );

    let copy = harness.exec("COPY INTO people FROM @people_stage").await;
    assert_eq!(
        column_names(&copy),
        vec![
            "FILE",
            "STATUS",
            "ROWS_PARSED",
            "ROWS_LOADED",
            "ERROR_LIMIT",
            "ERRORS_SEEN",
            "FIRST_ERROR",
            "FIRST_ERROR_LINE",
            "FIRST_ERROR_COLUMN_NAME",
        ]
    );
    let copied = rows(&copy);
    assert_eq!(copied.len(), 1);
    assert_eq!(copied[0][0], "PEOPLE_STAGE/people.csv");
    assert_eq!(copied[0][1], "LOADED");
    assert_eq!(copied[0][2], "2");
    assert_eq!(copied[0][3], "2");

    let select = harness
        .exec("SELECT id, name, amount FROM people ORDER BY id")
        .await;
    assert_eq!(
        rows(&select),
        vec![
            vec!["1".to_string(), "alpha".to_string(), "12.50".to_string()],
            vec!["2".to_string(), "beta".to_string(), "3.25".to_string()],
        ]
    );

    // A second COPY INTO of the same stage appends again.
    harness.exec("COPY INTO people FROM @people_stage").await;
    let counted = harness.exec("SELECT COUNT(*) AS c FROM people").await;
    assert_eq!(rows(&counted), vec![vec!["4".to_string()]]);

    // GET: sources are relative to `stageInfo.location`, which is how the
    // connector's local storage client joins them.
    let out_dir = harness.dir.path().join("outgoing");
    let get = harness
        .exec(&format!("GET @people_stage file://{}", out_dir.display()))
        .await;
    let payload = extra(&get);
    assert_eq!(payload["command"], "DOWNLOAD");
    assert_eq!(
        payload["stageInfo"]["location"],
        stage_location.to_string_lossy().as_ref()
    );
    let sources = payload["src_locations"].as_array().unwrap();
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0], "people.csv");
    assert!(out_dir.is_dir());

    let removed = harness.exec("REMOVE @people_stage").await;
    assert_eq!(
        column_names(&removed),
        vec!["NAME", "SIZE", "MD5", "LAST_MODIFIED", "RESULT"]
    );
    let removed = rows(&removed);
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0][4], "removed");
    assert!(!stage_location.join("people.csv").exists());

    // The table survives the file removal.
    let counted = harness.exec("SELECT COUNT(*) AS c FROM people").await;
    assert_eq!(rows(&counted), vec![vec!["4".to_string()]]);
}

#[tokio::test]
async fn copy_into_parquet_matches_columns_by_name() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE metrics (name VARCHAR(20), value NUMBER(38,0))")
        .await;
    harness
        .exec("CREATE STAGE parquet_stage FILE_FORMAT=(TYPE=PARQUET)")
        .await;

    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![7, 9])) as ArrayRef,
            Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
        ],
    )
    .unwrap();
    let stage_dir = harness.stage_dir("parquet_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_parquet(&stage_dir.join("metrics.parquet"), &schema, &batch);

    let copy = harness.exec("COPY INTO metrics FROM @parquet_stage").await;
    let copied = rows(&copy);
    assert_eq!(copied[0][1], "LOADED");
    assert_eq!(copied[0][3], "2");

    let select = harness
        .exec("SELECT name, value FROM metrics ORDER BY name")
        .await;
    assert_eq!(
        rows(&select),
        vec![
            vec!["a".to_string(), "7".to_string()],
            vec!["b".to_string(), "9".to_string()],
        ]
    );
}

fn write_parquet(path: &Path, schema: &Arc<Schema>, batch: &RecordBatch) {
    let file = std::fs::File::create(path).unwrap();
    let mut writer =
        deltalake::parquet::arrow::ArrowWriter::try_new(file, Arc::clone(schema), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

#[tokio::test]
async fn copy_into_honours_into_columns_and_files() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE pairs (a VARCHAR(20), b VARCHAR(20))")
        .await;
    harness.exec("CREATE STAGE pairs_stage").await;
    let stage_dir = harness.stage_dir("pairs_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("one.csv"), "x,y\n");
    write_csv(&stage_dir.join("two.csv"), "z,w\n");

    // FILES names are resolved relative to the stage path in the statement.
    let error = harness
        .try_exec("COPY INTO pairs (b, a) FROM @pairs_stage/ap FILES=('one.csv')")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("does not exist"),
        "unexpected: {error}"
    );

    let copy = harness
        .exec("COPY INTO pairs (b, a) FROM @pairs_stage FILES=('one.csv')")
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");

    let select = harness.exec("SELECT a, b FROM pairs").await;
    assert_eq!(rows(&select), vec![vec!["y".to_string(), "x".to_string()]]);

    // PATTERN selects the remaining file.
    let copy = harness
        .exec("COPY INTO pairs FROM @pairs_stage PATTERN='.*two.*'")
        .await;
    assert_eq!(rows(&copy)[0][0], "PAIRS_STAGE/two.csv");
    let counted = harness.exec("SELECT COUNT(*) AS c FROM pairs").await;
    assert_eq!(rows(&counted), vec![vec!["2".to_string()]]);
}

#[tokio::test]
async fn copy_into_reports_missing_and_skips_with_on_error() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE numbers (n NUMBER(38,0))").await;
    harness.exec("CREATE STAGE numbers_stage").await;
    let stage_dir = harness.stage_dir("numbers_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("good.csv"), "1\n2\n");
    write_csv(&stage_dir.join("bad.csv"), "not-a-number\n");

    let error = harness
        .try_exec("COPY INTO numbers FROM @numbers_stage FILES=('missing.csv')")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("does not exist"),
        "unexpected error: {error}"
    );

    let copy = harness
        .exec("COPY INTO numbers FROM @numbers_stage ON_ERROR='CONTINUE'")
        .await;
    let copied = rows(&copy);
    assert_eq!(copied.len(), 2);
    let failed = copied
        .iter()
        .find(|row| row[0] == "NUMBERS_STAGE/bad.csv")
        .expect("bad file row");
    assert_eq!(failed[1], "LOAD_FAILED");
    let loaded = copied
        .iter()
        .find(|row| row[0] == "NUMBERS_STAGE/good.csv")
        .expect("good file row");
    assert_eq!(loaded[1], "LOADED");
    let counted = harness.exec("SELECT COUNT(*) AS c FROM numbers").await;
    assert_eq!(rows(&counted), vec![vec!["2".to_string()]]);

    // Without ON_ERROR=CONTINUE the whole statement aborts.
    let error = harness
        .try_exec("COPY INTO numbers FROM @numbers_stage")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("cannot convert staged value"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn stages_are_persisted_and_shown() {
    let harness = Harness::new().await;
    let mut harness = harness;
    harness
        .exec("CREATE STAGE persisted_stage FILE_FORMAT=(TYPE=CSV SKIP_HEADER=1) COMMENT='kept'")
        .await;
    let shown = harness.exec("SHOW STAGES").await;
    assert_eq!(
        column_names(&shown),
        vec![
            "CREATED_ON",
            "NAME",
            "DATABASE_NAME",
            "SCHEMA_NAME",
            "URL",
            "TYPE",
            "OWNER",
            "COMMENT",
            "DIRECTION",
            "CREDENTIALS",
            "ENCRYPTION",
            "REGION",
            "STORAGE_INTEGRATION",
        ]
    );
    let shown = rows(&shown);
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0][1], "PERSISTED_STAGE");
    assert_eq!(shown[0][3], "PUBLIC");
    assert_eq!(shown[0][7], "kept");

    let mut harness = harness.restart().await;
    // The stage, including its file format, survives a restart.
    harness
        .exec("CREATE TABLE after_restart (a VARCHAR(20), b VARCHAR(20))")
        .await;
    let stage_dir = harness.stage_dir("persisted_stage");
    assert!(stage_dir.is_dir());
    write_csv(
        &stage_dir.join("restored.csv"),
        "first,second\nvalue,other\n",
    );
    let copy = harness
        .exec("COPY INTO after_restart FROM @persisted_stage")
        .await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    let select = harness.exec("SELECT a, b FROM after_restart").await;
    assert_eq!(
        rows(&select),
        vec![vec!["value".to_string(), "other".to_string()]]
    );

    harness.exec("DROP STAGE persisted_stage").await;
    let shown = harness.exec("SHOW STAGES").await;
    assert!(rows(&shown).is_empty());
    assert!(!stage_dir.exists());
}

#[tokio::test]
async fn stage_and_table_names_share_a_namespace() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE TABLE shared (a VARCHAR(10))").await;
    let error = harness.try_exec("CREATE STAGE shared").await.unwrap_err();
    assert!(
        error.to_string().contains("table with the same name"),
        "unexpected error: {error}"
    );

    harness.exec("CREATE STAGE only_stage").await;
    let error = harness
        .try_exec("CREATE TABLE only_stage (a VARCHAR(10))")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("stage with the same name"),
        "unexpected error: {error}"
    );

    let error = harness
        .try_exec("CREATE STAGE only_stage")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("already exists"),
        "unexpected error: {error}"
    );
    harness
        .exec("CREATE OR REPLACE STAGE only_stage FILE_FORMAT=(TYPE=PARQUET)")
        .await;
    harness.exec("CREATE STAGE IF NOT EXISTS only_stage").await;
}

#[tokio::test]
async fn put_failures_and_unsupported_sources() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE STAGE files_stage").await;
    let error = harness
        .try_exec("PUT file:///nonexistent/*.csv @files_stage")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("File doesn't exist"),
        "unexpected error: {error}"
    );

    let error = harness
        .try_exec("PUT s3://bucket/file.csv @files_stage")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("local file://"),
        "unexpected error: {error}"
    );

    let error = harness
        .try_exec("COPY INTO missing_table FROM @files_stage")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("does not exist"),
        "unexpected error: {error}"
    );

    harness
        .exec("CREATE TABLE empty_target (a VARCHAR(10))")
        .await;
    let error = harness
        .try_exec("COPY INTO empty_target FROM @files_stage")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("No files found"),
        "unexpected error: {error}"
    );

    let missing = harness.try_exec("LIST @no_such_stage").await.unwrap_err();
    assert!(
        missing.to_string().contains("does not exist"),
        "unexpected error: {missing}"
    );
}

#[tokio::test]
async fn table_stages_and_user_stages_live_outside_the_catalog() {
    let mut harness = Harness::new().await;
    let error = harness
        .try_exec("PUT file:///tmp/whatever.csv @%nope")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("does not exist"),
        "unexpected error: {error}"
    );

    harness.exec("CREATE TABLE staged (a VARCHAR(10))").await;
    let user_stage = harness.catalog.user_stage_dir(&harness.session.user);
    let short = PathBuf::from(&user_stage);
    let source = harness.dir.path().join("user.csv");
    write_csv(&source, "hello\n");
    std::fs::create_dir_all(&short).unwrap();
    let put = harness
        .exec(&format!("PUT file://{} @~", source.display()))
        .await;
    assert_eq!(location(&put), user_stage);
    std::fs::copy(&source, user_stage.join("user.csv")).unwrap();

    let list = harness.exec("LIST @~").await;
    assert_eq!(file_list(&list), vec!["~/user.csv".to_string()]);

    // Table stage: files live under the table's directory, outside Delta.
    let table_stage = harness
        .catalog
        .table_stage_dir("EMULATOR_DB", "PUBLIC", "staged");
    std::fs::create_dir_all(&table_stage).unwrap();
    write_csv(&table_stage.join("in.csv"), "value\n");
    let copy = harness.exec("COPY INTO staged FROM @%staged").await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    let select = harness.exec("SELECT a FROM staged").await;
    assert_eq!(rows(&select), vec![vec!["value".to_string()]]);
}

#[tokio::test]
async fn select_from_stage_is_reported_as_unsupported() {
    let mut harness = Harness::new().await;
    harness.exec("CREATE STAGE query_stage").await;
    let error = harness
        .try_exec("SELECT * FROM @query_stage")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("SELECT from stage"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn timestamp_tz_copy_uses_the_session_timezone() {
    let mut harness = Harness::new().await;
    harness
        .exec("CREATE TABLE events (at TIMESTAMP_TZ(6))")
        .await;
    harness.exec("CREATE STAGE events_stage").await;
    harness.exec("ALTER SESSION SET TIMEZONE = 'UTC'").await;
    let stage_dir = harness.stage_dir("events_stage");
    std::fs::create_dir_all(&stage_dir).unwrap();
    write_csv(&stage_dir.join("events.csv"), "2024-01-01 10:00:00\n");

    let copy = harness.exec("COPY INTO events FROM @events_stage").await;
    assert_eq!(rows(&copy)[0][1], "LOADED");
    let select = harness
        .exec("SELECT TO_CHAR(at) AS rendered FROM events")
        .await;
    assert_eq!(
        rows(&select),
        vec![vec!["2024-01-01 10:00:00.000 +0000".to_string()]]
    );

    // The stored offset follows the session time zone of the load.
    let offset = harness
        .exec("SELECT TIMEZONE_HOUR(at) AS hours FROM events")
        .await;
    assert_eq!(rows(&offset), vec![vec!["0".to_string()]]);
}
